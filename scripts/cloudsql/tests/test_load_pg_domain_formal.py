#!/usr/bin/env python3
"""Offline tests for load_pg_domain.py formal-target mode + empty AUTOINCREMENT sequence floor rule.

No network: gcloud (`subprocess.run`) and `psycopg.connect` are mocked with an in-memory fake PG.
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import types
import unittest
import urllib.parse
from pathlib import Path
from typing import Any
from unittest import mock

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import load_pg_domain as lpd  # noqa: E402

FAKE_REMOTE_HOST = "10.123.45.67"
FORMAL_PROXY_PORT = 15432
# scheme 拆開寫，避免 P12 secret scan 把假 DSN 當成真的
PG_SCHEME = "postgresql"
FAKE_PASS = "Fake-S3cret/P@ss word!"
FORMAL_ARGS = [
    "--formal-target",
    "--formal-instance",
    "stockvision-pg-formal",
    "--formal-db",
    "stockvision",
    "--formal-proxy-port",
    str(FORMAL_PROXY_PORT),
]
_IDENT_PAIR_RE = re.compile(r'"([^"]+)"\."([^"]+)"')


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
def _table(name: str, extra_col: str, extra_type: str) -> dict[str, Any]:
    return {
        "name": name,
        "without_rowid": False,
        "rowid_alias": "id",
        "autoincrement": True,
        "columns": [
            {"name": "id", "decl_type": "INTEGER", "pk_pos": 1, "notnull": True},
            {"name": extra_col, "decl_type": extra_type, "pk_pos": 0, "notnull": False},
        ],
    }


def _logical(sqlite_sequence: Any = None) -> dict[str, Any]:
    return {
        "schema_version": lpd.REQUIRED_LOGICAL_SCHEMA_VERSION,
        "domain": "market",
        "source": "prod@20261219",
        "tables": [_table("prices", "val", "REAL"), _table("empty_ai", "note", "TEXT")],
        "sqlite_sequence": [] if sqlite_sequence is None else sqlite_sequence,
    }


_UNSET = object()


def _write_export(
    data_dir: Path,
    table_rows: dict[str, list[dict[str, Any]]],
    *,
    live_seq: Any = _UNSET,
) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    tables_meta: dict[str, Any] = {}
    for tname, rows in table_rows.items():
        raw = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode("utf-8")
        (data_dir / f"{tname}.jsonl").write_bytes(raw)
        tables_meta[tname] = {
            "rows": len(rows),
            "jsonl_bytes": len(raw),
            "jsonl_sha256": hashlib.sha256(raw).hexdigest(),
            "done": True,
        }
    manifest: dict[str, Any] = {"schema": "stockvision-cloudsql-export-watermarks-v2", "domain": "market", "tables": tables_meta}
    if live_seq is not _UNSET:
        manifest["live_sqlite_sequence"] = live_seq
    (data_dir / "watermarks.json").write_text(json.dumps(manifest), encoding="utf-8")


def _write_ddl(ddl_dir: Path) -> None:
    ddl_dir.mkdir(parents=True, exist_ok=True)
    (ddl_dir / "00_schema_compat.sql").write_text('CREATE SCHEMA IF NOT EXISTS "market";\n', encoding="utf-8")
    (ddl_dir / "10_tables.sql").write_text('CREATE TABLE "market"."prices" (id BIGINT);\n', encoding="utf-8")


PRICE_ROWS = [{"id": 1, "val": 1.5}, {"id": 2, "val": 2.5}]


# ---------------------------------------------------------------------------
# In-memory fake PG
# ---------------------------------------------------------------------------
class FakeDB:
    COLUMNS = {
        "prices": [("id", "bigint", "NO"), ("val", "double precision", "YES")],
        "empty_ai": [("id", "bigint", "NO"), ("note", "text", "YES")],
    }

    def __init__(self, *, schema_exists: bool = False, existing: dict[str, list[dict]] | None = None, db_name: str = "stockvision") -> None:
        self.schema_exists = schema_exists
        self.existing = {k: list(v) for k, v in (existing or {}).items()}
        self.rows: dict[str, list[dict]] = {k: list(v) for k, v in self.existing.items()}
        self.db_name = db_name
        self.statements: list[str] = []
        self.seq_state: dict[str, tuple[int, bool]] = {}
        self.connect_calls: list[tuple[tuple, dict]] = []
        self.committed = False

    def connect(self, *args: Any, **kwargs: Any) -> "FakeConn":
        self.connect_calls.append((args, kwargs))
        return FakeConn(self)

    def executed(self, pattern: str) -> bool:
        return any(re.search(pattern, s, flags=re.IGNORECASE) for s in self.statements)


class FakeCopy:
    def __init__(self, db: FakeDB, table: str, cols: list[str]) -> None:
        self.db, self.table, self.cols = db, table, cols

    def __enter__(self) -> "FakeCopy":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def write_row(self, row: tuple) -> None:
        self.db.rows.setdefault(self.table, []).append(dict(zip(self.cols, row)))


class FakeCursor:
    def __init__(self, db: FakeDB) -> None:
        self.db = db
        self._one: Any = None
        self._all: list = []

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def _tbl(self, sql: str) -> str:
        m = _IDENT_PAIR_RE.search(sql)
        assert m, sql
        return m.group(2)

    def execute(self, sql: str, params: Any = None) -> None:
        norm = " ".join(str(sql).split())
        self.db.statements.append(norm)
        self._one, self._all = None, []
        if norm == "SELECT current_database()":
            self._one = (self.db.db_name,)
        elif "information_schema.schemata" in norm:
            self._one = (1,) if self.db.schema_exists else None
        elif "FROM pg_class c JOIN pg_namespace n" in norm and "relkind" in norm:
            self._all = [(t,) for t in sorted(self.db.existing)]
        elif norm.startswith("SELECT EXISTS (SELECT 1 FROM"):
            self._one = (bool(self.db.rows.get(self._tbl(norm))),)
        elif "FROM pg_trigger" in norm or "FROM pg_constraint" in norm:
            self._all = []
        elif "SELECT column_name, data_type, is_nullable" in norm:
            self._all = list(FakeDB.COLUMNS.get(params[1], []))
        elif norm.startswith("SELECT pg_get_serial_sequence"):
            self._one = (f"market.{_IDENT_PAIR_RE.search(params[0]).group(2)}_{params[1]}_seq",)
        elif norm.startswith("SELECT MAX("):
            col = re.search(r'MAX\("([^"]+)"\)', norm).group(1)
            vals = [r[col] for r in self.db.rows.get(self._tbl(norm), []) if r.get(col) is not None]
            self._one = (max(vals) if vals else None,)
        elif norm.startswith("SELECT setval"):
            self.db.seq_state[params[0]] = (int(params[1]), bool(params[2]))
            self._one = (params[1],)
        elif norm.startswith("ANALYZE"):
            pass
        elif norm.startswith("SELECT COUNT(*)"):
            self._one = (len(self.db.rows.get(self._tbl(norm), [])),)
        elif "COALESCE(SUM(" in norm:
            col = re.search(r'SUM\("([^"]+)"', norm).group(1)
            self._one = (sum(float(r[col]) for r in self.db.rows.get(self._tbl(norm), []) if r.get(col) is not None),)
        elif norm.startswith("SELECT nextval"):
            val, called = self.db.seq_state.get(params[0], (1, False))
            self._one = (val + 1 if called else val,)
        # DDL / DROP / TRUNCATE / CREATE: recorded only

    def fetchone(self) -> Any:
        return self._one

    def fetchall(self) -> list:
        return self._all

    def copy(self, sql: str) -> FakeCopy:
        self.db.statements.append(" ".join(sql.split()))
        cols = re.findall(r'"([^"]+)"', sql.split("(", 1)[1].split(")", 1)[0])
        return FakeCopy(self.db, self._tbl(sql), cols)


class FakeConn:
    def __init__(self, db: FakeDB) -> None:
        self.db = db

    def __enter__(self) -> "FakeConn":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.db)

    def commit(self) -> None:
        self.db.committed = True

    def rollback(self) -> None:
        return None


def _fake_psycopg(connect: Any) -> types.ModuleType:
    mod = types.ModuleType("psycopg")
    mod.connect = connect  # type: ignore[attr-defined]
    return mod


class FakeGcloud:
    """Mock for subprocess.run used by _run_gcloud_capture."""

    def __init__(self, *, password: str = FAKE_PASS, fail: str | None = None) -> None:
        self.password, self.fail = password, fail
        self.calls: list[dict[str, Any]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> Any:
        self.calls.append({"argv": list(argv), **kwargs})
        res = types.SimpleNamespace(returncode=0, stdout="", stderr="")
        if argv[1:4] == ["sql", "instances", "describe"]:
            raise AssertionError("gcloud sql instances describe must NEVER be called in formal proxy mode")
        if self.fail and self.fail in argv:
            res.returncode = 1
            res.stderr = f"ERROR: project leaked-project-777 host {FAKE_REMOTE_HOST} denied"
            return res
        if argv[1:4] == ["secrets", "versions", "access"]:
            res.stdout = f"{self.password}\n"
        else:  # pragma: no cover
            res.returncode = 2
        return res


def _clean_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k not in lpd.FORMAL_FORBIDDEN_ENV}


def _secret_variants() -> list[str]:
    return [FAKE_REMOTE_HOST, FAKE_PASS, urllib.parse.quote(FAKE_PASS, safe=""), urllib.parse.quote_plus(FAKE_PASS)]


class _Base(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.root = Path(self._td.name)
        self.ddl = self.root / "ddl"
        self.data = self.root / "data"
        self.out = self.root / "out" / "report.json"
        self.schema_path = self.root / "logical.json"
        _write_ddl(self.ddl)

    def tearDown(self) -> None:
        self._td.cleanup()

    def _prep(self, *, logical: dict | None = None, rows: dict | None = None, live_seq: Any = _UNSET) -> None:
        self.schema_path.write_text(json.dumps(logical or _logical()), encoding="utf-8")
        _write_export(
            self.data,
            rows if rows is not None else {"prices": PRICE_ROWS, "empty_ai": []},
            live_seq={"prices": 7} if live_seq is _UNSET else live_seq,
        )

    def _main(self, extra: list[str], *, db: FakeDB, gcloud: FakeGcloud, env: dict[str, str] | None = None) -> tuple[int, str, str]:
        argv = [
            "--logical-schema", str(self.schema_path),
            "--ddl-dir", str(self.ddl),
            "--data-dir", str(self.data),
            "--out", str(self.out),
            *extra,
        ]
        so, se = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env if env is not None else _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": _fake_psycopg(db.connect)}), \
                mock.patch.object(lpd.subprocess, "run", gcloud), \
                contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
            rc = lpd.main(argv)
        return rc, so.getvalue(), se.getvalue()

    def _report(self) -> dict:
        return json.loads(self.out.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Formal target mode
# ---------------------------------------------------------------------------
class TestFormalTargetGuards(_Base):
    def test_allowlist_mismatch_refused_before_gcloud(self) -> None:
        self._prep()
        cases = [
            ["--formal-target", "--formal-instance", "stockvision-pg-test", "--formal-db", "stockvision", "--formal-proxy-port", "15432"],
            ["--formal-target", "--formal-instance", "stockvision-pg-formal", "--formal-db", "stockvision_test", "--formal-proxy-port", "15432"],
            ["--formal-target", "--formal-instance", "stockvision-pg-formal ", "--formal-db", "stockvision", "--formal-proxy-port", "15432"],
            ["--formal-target", "--formal-db", "stockvision", "--formal-proxy-port", "15432"],
            ["--formal-target", "--formal-instance", "stockvision-pg-formal", "--formal-proxy-port", "15432"],
            ["--formal-target", "--formal-instance", "stockvision-pg-formal", "--formal-db", "stockvision"],
            ["--formal-target"],
        ]
        for extra in cases:
            with self.subTest(extra=extra):
                db, gc = FakeDB(), FakeGcloud()
                rc, _, err = self._main(extra, db=db, gcloud=gc)
                self.assertEqual(rc, 2)
                self.assertIn("REFUSED", err)
                self.assertEqual(gc.calls, [])
                self.assertEqual(db.connect_calls, [])

    def test_missing_or_invalid_formal_proxy_port_refused_before_gcloud(self) -> None:
        self._prep()
        base = ["--formal-target", "--formal-instance", "stockvision-pg-formal", "--formal-db", "stockvision"]
        for extra in (
            base,
            [*base, "--formal-proxy-port", "0"],
            [*base, "--formal-proxy-port", "-1"],
            [*base, "--formal-proxy-port", "65536"],
            [*base, "--formal-proxy-port", "99999"],
        ):
            with self.subTest(extra=extra):
                db, gc = FakeDB(), FakeGcloud()
                rc, _, err = self._main(extra, db=db, gcloud=gc)
                self.assertEqual(rc, 2)
                self.assertIn("REFUSED", err)
                self.assertIn("--formal-proxy-port", err)
                self.assertEqual(gc.calls, [])
                self.assertEqual(db.connect_calls, [])
        # Non-integer port rejected by argparse (exit 2) before gcloud/connect
        db, gc = FakeDB(), FakeGcloud()
        with self.assertRaises(SystemExit) as sysex:
            self._main([*base, "--formal-proxy-port", "not-a-port"], db=db, gcloud=gc)
        self.assertEqual(sysex.exception.code, 2)
        self.assertEqual(gc.calls, [])
        self.assertEqual(db.connect_calls, [])
        # Direct helper / resolver validation rejects None, bool, out-of-range, non-int
        for bad_port in (None, False, True, 0, -5, 65536, "15432"):
            with self.subTest(bad_port=bad_port):
                with self.assertRaisesRegex(RuntimeError, "REFUSED.*--formal-proxy-port"):
                    lpd.resolve_formal_connection("stockvision-pg-formal", "stockvision", bad_port)  # type: ignore[arg-type]

    def test_formal_flags_without_formal_target_refused(self) -> None:
        self._prep()
        for extra in (
            ["--formal-instance", "stockvision-pg-formal"],
            ["--formal-db", "stockvision"],
            ["--formal-proxy-port", "15432"],
        ):
            with self.subTest(extra=extra):
                db, gc = FakeDB(), FakeGcloud()
                env = {**_clean_env(), "PG_DSN": "host=localhost dbname=sv_test"}
                rc, _, err = self._main(extra, db=db, gcloud=gc, env=env)
                self.assertEqual(rc, 2)
                self.assertIn("REFUSED", err)
                self.assertEqual(db.connect_calls, [])

    def test_mixing_with_dsn_or_libpq_env_refused(self) -> None:
        self._prep()
        for key in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN", "PGHOSTADDR", "PGSERVICE", "PGPASSWORD", "PGSSLMODE"):
            for val in ("host=localhost dbname=sv_test", ""):
                with self.subTest(key=key, val=val):
                    db, gc = FakeDB(), FakeGcloud()
                    rc, _, err = self._main(FORMAL_ARGS, db=db, gcloud=gc, env={**_clean_env(), key: val})
                    self.assertEqual(rc, 2)
                    self.assertIn("REFUSED", err)
                    self.assertIn(key, err)
                    self.assertEqual(gc.calls, [])
                    self.assertEqual(db.connect_calls, [])

    def test_recreate_schema_refused_in_main_before_gcloud(self) -> None:
        self._prep()
        db, gc = FakeDB(schema_exists=True), FakeGcloud()
        rc, _, err = self._main([*FORMAL_ARGS, "--recreate-schema"], db=db, gcloud=gc)
        self.assertEqual(rc, 2)
        self.assertIn("REFUSED", err)
        self.assertIn("--recreate-schema", err)
        self.assertEqual(gc.calls, [])
        self.assertFalse(db.executed(r"DROP SCHEMA"))

    def test_partial_load_flags_refused_in_formal_mode(self) -> None:
        # CR M2: partial formal loads would commit and leave the formal DB unrecoverable.
        for extra in (["--tables", "prices"], ["--max-rows-per-table", "200"]):
            with self.subTest(extra=extra):
                self._prep()
                db, gc = FakeDB(), FakeGcloud()
                rc, _, err = self._main([*FORMAL_ARGS, *extra], db=db, gcloud=gc)
                self.assertEqual(rc, 2)
                self.assertIn("--tables/--max-rows-per-table are forbidden", err)
                self.assertEqual(gc.calls, [])
        with self.assertRaisesRegex(lpd.LoadValidationError, "max-rows-per-table are forbidden"):
            lpd.load_domain_to_pg(dsn="", logical_schema=_logical(), ddl_dir=self.ddl, data_dir=self.data,
                                  max_rows_per_table=200, target_mode="formal",
                                  connect_kwargs={"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": "p", "dbname": lpd.FORMAL_DB_ALLOWLIST})

    def test_test_mode_refuses_remote_or_non_test_dsn(self) -> None:
        # CR M1: assert_safe_test_dsn must actually guard test mode (main and load_domain_to_pg).
        for bad in ("postgresql://u@db.example.net:5432/stockvision_test",
                    "postgresql://u@127.0.0.1:5432/stockvision"):
            with self.subTest(dsn=bad):
                self._prep()
                db, gc = FakeDB(schema_exists=True), FakeGcloud()
                env = dict(_clean_env(), PG_DSN=bad)
                rc, out, err = self._main(["--recreate-schema"], db=db, gcloud=gc, env=env)
                self.assertEqual(rc, 2)
                self.assertNotIn("PG DSN loaded", out)  # main-level guard fires before load
                self.assertIn("REFUSED", err)
                self.assertFalse(db.executed(r"DROP SCHEMA"))
                with self.assertRaisesRegex(RuntimeError, "REFUSED"):
                    lpd.load_domain_to_pg(dsn=bad, logical_schema=_logical(), ddl_dir=self.ddl, data_dir=self.data)

    def test_allow_repo_schema_refused_in_main_before_gcloud(self) -> None:
        self._prep()
        db, gc = FakeDB(), FakeGcloud()
        rc, _, err = self._main([*FORMAL_ARGS, "--allow-repo-schema"], db=db, gcloud=gc)
        self.assertEqual(rc, 2)
        self.assertIn("--allow-repo-schema", err)
        self.assertEqual(gc.calls, [])

    def _direct(self, db: FakeDB, *, env: dict[str, str] | None = None, **kw: Any) -> dict:
        self._prep()
        base = dict(
            dsn="",
            logical_schema=_logical(),
            ddl_dir=self.ddl,
            data_dir=self.data,
            target_mode="formal",
            connect_kwargs={
                "host": "127.0.0.1",
                "port": FORMAL_PROXY_PORT,
                "password": FAKE_PASS,
                "dbname": "stockvision",
            },
        )
        base.update(kw)
        with mock.patch.dict(os.environ, env if env is not None else _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": _fake_psycopg(db.connect)}):
            return lpd.load_domain_to_pg(**base)

    def test_load_level_refuses_recreate_repo_schema_dsn_and_non_proxy_kwargs(self) -> None:
        for kw, needle in (
            ({"recreate_schema": True}, "--recreate-schema"),
            ({"allow_repo_schema": True}, "--allow-repo-schema"),
            ({"dsn": "host=localhost dbname=sv_test"}, "DSN"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "postgres"}}, "allowlisted"),
            ({"connect_kwargs": None}, "allowlisted"),
            # Host MUST be 127.0.0.1 only (never public IP / localhost / ::1 / socket)
            ({"connect_kwargs": {"host": FAKE_REMOTE_HOST, "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision"}}, "127.0.0.1"),
            ({"connect_kwargs": {"host": "localhost", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision"}}, "127.0.0.1"),
            ({"connect_kwargs": {"host": "::1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision"}}, "127.0.0.1"),
            ({"connect_kwargs": {"host": "/tmp", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision"}}, "127.0.0.1"),
            # Direct sslmode / hostaddr / service keys forbidden
            ({"connect_kwargs": {"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision", "sslmode": "require"}}, "sslmode"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision", "hostaddr": FAKE_REMOTE_HOST}}, "hostaddr"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision", "service": "prod"}}, "service"),
            # Missing or invalid port rejected
            ({"connect_kwargs": {"host": "127.0.0.1", "password": FAKE_PASS, "dbname": "stockvision"}}, "--formal-proxy-port"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": 0, "password": FAKE_PASS, "dbname": "stockvision"}}, "--formal-proxy-port"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": 65536, "password": FAKE_PASS, "dbname": "stockvision"}}, "--formal-proxy-port"),
            ({"connect_kwargs": {"host": "127.0.0.1", "port": True, "password": FAKE_PASS, "dbname": "stockvision"}}, "--formal-proxy-port"),
        ):
            with self.subTest(kw=kw):
                db = FakeDB(schema_exists=True)
                with self.assertRaises(lpd.LoadValidationError) as ctx:
                    self._direct(db, **kw)
                self.assertIn("REFUSED", str(ctx.exception))
                self.assertIn(needle, str(ctx.exception))
                self.assertEqual(db.connect_calls, [])
                self.assertFalse(db.executed(r"DROP SCHEMA"))

    def test_load_level_refuses_dirty_env_in_formal_mode(self) -> None:
        db = FakeDB()
        with self.assertRaises(lpd.LoadValidationError) as ctx:
            self._direct(db, env={**_clean_env(), "PGSSLMODE": "require"})
        self.assertIn("REFUSED", str(ctx.exception))
        self.assertIn("PGSSLMODE", str(ctx.exception))
        self.assertEqual(db.connect_calls, [])

    def test_load_level_formal_guards_run_without_psycopg(self) -> None:
        """Guards must fire before importing psycopg (matching CI without psycopg)."""
        self._prep()
        with mock.patch.dict(os.environ, _clean_env(), clear=True), \
                mock.patch.dict(sys.modules, {"psycopg": None}):
            for bad_ck, needle in (
                ({"host": FAKE_REMOTE_HOST, "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision"}, "127.0.0.1"),
                ({"host": "127.0.0.1", "port": FORMAL_PROXY_PORT, "password": FAKE_PASS, "dbname": "stockvision", "sslmode": "require"}, "sslmode"),
                ({"host": "127.0.0.1", "password": FAKE_PASS, "dbname": "stockvision"}, "--formal-proxy-port"),
            ):
                with self.subTest(needle=needle):
                    with self.assertRaises(lpd.LoadValidationError) as ctx:
                        lpd.load_domain_to_pg(
                            dsn="",
                            logical_schema=_logical(),
                            ddl_dir=self.ddl,
                            data_dir=self.data,
                            target_mode="formal",
                            connect_kwargs=bad_ck,
                        )
                    self.assertIn("REFUSED", str(ctx.exception))
                    self.assertIn(needle, str(ctx.exception))

    def test_test_mode_rejects_connect_kwargs(self) -> None:
        db = FakeDB()
        with self.assertRaises(lpd.LoadValidationError):
            self._direct(db, target_mode="test", dsn="host=localhost dbname=sv_test")
        self.assertEqual(db.connect_calls, [])

    def test_non_empty_existing_table_refused_without_mutation(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True, existing={"empty_ai": [], "prices": [{"id": 9, "val": 1.0}]})
        rc, _, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertIn("REFUSED", err)
        self.assertIn("non-empty", err)
        self.assertIn("prices", err)
        self.assertFalse(self.out.exists())
        self.assertFalse(db.committed)
        for pat in (r"^DROP", r"^CREATE", r"^TRUNCATE", r"^COPY", r"^ALTER"):
            self.assertFalse(db.executed(pat), pat)

    def test_non_empty_unrelated_table_in_schema_also_refused(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True, existing={"legacy_other": [{"id": 1}]})
        rc, _, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertIn("legacy_other", err)
        self.assertFalse(db.executed(r"^COPY"))

    def test_connected_database_mismatch_refused(self) -> None:
        self._prep()
        db = FakeDB(db_name="postgres")
        rc, _, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertIn("REFUSED", err)
        self.assertFalse(db.executed(r"^CREATE"))

    def test_formal_success_connect_kwargs_report_and_no_secret_leak(self) -> None:
        self._prep()
        db, gc = FakeDB(), FakeGcloud()
        env = {**_clean_env(), "CLOUDSDK_PYTHON": "/opt/fake/python3.12"}
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=gc, env=env)
        self.assertEqual(rc, 0, err)
        self.assertIn("LOAD_READBACK_OK", out)

        # Connection: local cloud-sql-proxy on 127.0.0.1:<port>, kwargs only, NO sslmode=require, timeout=15
        self.assertEqual(len(db.connect_calls), 1)
        args, kwargs = db.connect_calls[0]
        self.assertEqual(args, ())
        self.assertEqual(
            kwargs,
            {
                "host": "127.0.0.1",
                "port": FORMAL_PROXY_PORT,
                "user": "postgres",
                "password": FAKE_PASS,
                "dbname": "stockvision",
                "connect_timeout": 15,
            },
        )
        self.assertEqual(kwargs["host"], "127.0.0.1")
        self.assertNotIn("sslmode", kwargs)
        # gcloud: ONLY secrets versions access (NEVER sql instances describe), password never in argv
        self.assertEqual(
            [c["argv"] for c in gc.calls],
            [
                ["gcloud", "secrets", "versions", "access", "latest",
                 "--secret=stockvision-pg-formal-admin-pass", "--verbosity=error"],
            ],
        )
        for c in gc.calls:
            self.assertEqual(c["env"].get("CLOUDSDK_PYTHON"), "/opt/fake/python3.12")
            self.assertTrue(c["capture_output"])
            self.assertNotIn(FAKE_PASS, " ".join(c["argv"]))

        rep = self._report()
        self.assertEqual(rep["target_mode"], "formal")
        self.assertEqual(rep["readback_status"], "LOAD_READBACK_OK")
        self.assertEqual(rep["sequence_floor_zero_empty_tables"], ["empty_ai"])
        self.assertEqual(rep["tables"]["prices"]["actual_rows"], 2)
        self.assertTrue(db.committed)
        self.assertFalse(db.executed(r"^TRUNCATE"))
        self.assertFalse(db.executed(r"^DROP"))
        blob = self.out.read_text(encoding="utf-8") + out + err
        for s in _secret_variants():
            self.assertNotIn(s, blob)

    def test_module_docstring_and_constants_reflect_local_proxy_only(self) -> None:
        doc = lpd.__doc__ or ""
        self.assertIn("--formal-proxy-port", doc)
        self.assertIn("127.0.0.1", doc)
        self.assertIn("cloud-sql-proxy", doc)
        self.assertNotIn("gcloud sql instances describe", doc)
        self.assertNotIn("sslmode=require", doc)
        self.assertEqual(lpd.FORMAL_PROXY_HOST, "127.0.0.1")
        self.assertFalse(hasattr(lpd, "FORMAL_SSLMODE"))
        self.assertFalse(hasattr(lpd, "FORMAL_PG_PORT"))
        src = Path(lpd.__file__).read_text(encoding="utf-8")
        self.assertNotIn("instances\", \"describe\"", src)
        self.assertNotIn("sslmode=require", src)

    def test_formal_existing_schema_with_only_empty_tables_allowed(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True, existing={"leftover_empty": []})
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 0, err)
        self.assertEqual(self._report()["target_mode"], "formal")
        self.assertFalse(db.executed(r"^DROP"))

    def test_formal_no_ddl_into_empty_tables_never_truncates(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True, existing={"prices": [], "empty_ai": []})
        rc, out, err = self._main([*FORMAL_ARGS, "--no-ddl"], db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 0, err)
        self.assertFalse(db.executed(r"^TRUNCATE"))
        self.assertTrue(db.executed(r'^COPY "market"\."prices"'))

    def test_secret_masking_on_connect_exception(self) -> None:
        self._prep()
        q1 = urllib.parse.quote(FAKE_PASS, safe="")
        q2 = urllib.parse.quote_plus(FAKE_PASS)
        db = FakeDB()

        def _boom(*a: Any, **k: Any) -> Any:
            db.connect_calls.append((a, k))
            raise RuntimeError(
                f'connection to server at "{FAKE_REMOTE_HOST}", port {FORMAL_PROXY_PORT} failed: password={FAKE_PASS} '
                f"uri={PG_SCHEME}://postgres:{q1}@{FAKE_REMOTE_HOST}:{FORMAL_PROXY_PORT}/stockvision plus={q2}"
            )

        db.connect = _boom  # type: ignore[assignment]
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertIn("LOAD_READBACK_STOP", err)
        self.assertIn("<redacted", err)
        self.assertFalse(self.out.exists())
        for s in _secret_variants():
            self.assertNotIn(s, err)
            self.assertNotIn(s, out)

    def test_secret_masking_on_non_ip_host_text_in_exception(self) -> None:
        """Literal replacement must cover the password even when regex passes would not match it."""
        self._prep()
        db = FakeDB()

        def _boom(*a: Any, **k: Any) -> Any:
            raise RuntimeError(f"auth failed for secret {FAKE_PASS}")

        db.connect = _boom  # type: ignore[assignment]
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertNotIn(FAKE_PASS, err + out)

    def test_secret_masking_on_structured_pg_error(self) -> None:
        self._prep()
        db = FakeDB()

        class _Diag:
            constraint_name = None
            table_name = None
            column_name = None

        class _PgErr(Exception):
            sqlstate = "28P01"
            diag = _Diag()

        def _boom(*a: Any, **k: Any) -> Any:
            raise _PgErr(f"password authentication failed host={FAKE_REMOTE_HOST} pw={FAKE_PASS}")

        db.connect = _boom  # type: ignore[assignment]
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        self.assertIn("sqlstate=28P01", err)
        for s in _secret_variants():
            self.assertNotIn(s, err + out)

    def test_gcloud_failure_suppresses_stderr_and_never_connects(self) -> None:
        self._prep()
        db, gc = FakeDB(), FakeGcloud(fail="access")
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=gc)
        self.assertEqual(rc, 2)
        self.assertIn("LOAD_READBACK_STOP", err)
        self.assertNotIn("leaked-project-777", err + out)
        self.assertNotIn(FAKE_REMOTE_HOST, err + out)
        self.assertEqual(db.connect_calls, [])

    def test_gcloud_empty_password_refused(self) -> None:
        self._prep()
        db, gc = FakeDB(), FakeGcloud(password="")
        rc, out, err = self._main(FORMAL_ARGS, db=db, gcloud=gc)
        self.assertEqual(rc, 2)
        self.assertIn("LOAD_READBACK_STOP", err)
        self.assertEqual(db.connect_calls, [])

    def test_load_layer_masks_secrets_on_its_own(self) -> None:
        """load_domain_to_pg must scrub password and IPs itself (not rely on main's second pass)."""
        db = FakeDB()

        def _boom(*a: Any, **k: Any) -> Any:
            raise RuntimeError(f"cannot reach host={FAKE_REMOTE_HOST} password={FAKE_PASS}")

        db.connect = _boom  # type: ignore[assignment]
        with self.assertRaises(lpd.LoadValidationError) as ctx:
            self._direct(db)
        for s in _secret_variants():
            self.assertNotIn(s, str(ctx.exception))

    def test_main_layer_masks_secrets_on_its_own(self) -> None:
        """main must scrub secrets even if an unexpected exception escapes load_domain_to_pg unscrubbed."""
        self._prep()

        def _raw(**kw: Any) -> Any:
            ck = kw["connect_kwargs"]
            raise RuntimeError(f"leak host={FAKE_REMOTE_HOST} pw={ck['password']}")

        with mock.patch.object(lpd, "load_domain_to_pg", _raw):
            rc, out, err = self._main(FORMAL_ARGS, db=FakeDB(), gcloud=FakeGcloud())
        self.assertEqual(rc, 2)
        for s in _secret_variants():
            self.assertNotIn(s, err + out)

    def test_structured_pg_error_branch_masks_secrets(self) -> None:
        class _Diag:
            constraint_name = None
            table_name = None
            column_name = None

        class _PgErr(Exception):
            sqlstate = "23505"
            diag = _Diag()

        out = lpd.format_safe_pg_error(_PgErr("x"), table_name="prices", pk_repr=f"{FAKE_PASS}", secrets=(FAKE_PASS,))
        self.assertIn("sqlstate=23505", out)
        self.assertNotIn(FAKE_PASS, out)
        # test mode (no secrets) output stays byte-identical to the pre-change structured format
        self.assertEqual(
            lpd.format_safe_pg_error(_PgErr("x"), table_name="t", jsonl_line=3, pk_repr=42, dsn="host=localhost dbname=a_test"),
            "pg_error_class=_PgErr sqlstate=23505 table=t jsonl_line=3 pk=42",
        )

    def test_sanitize_error_text_secrets_unit(self) -> None:
        txt = f"h={FAKE_REMOTE_HOST} p={FAKE_PASS} q={urllib.parse.quote(FAKE_PASS, safe='')}"
        out = lpd.sanitize_error_text(txt, "", (FAKE_PASS,))
        for s in _secret_variants():
            self.assertNotIn(s, out)


class TestTestModeStillWorks(_Base):
    def test_test_mode_report_target_mode_and_uses_dsn(self) -> None:
        self._prep()
        db, gc = FakeDB(), FakeGcloud()
        dsn = "host=localhost dbname=stockvision_s05_test"
        rc, out, err = self._main([], db=db, gcloud=gc, env={**_clean_env(), "PG_DSN": dsn})
        self.assertEqual(rc, 0, err)
        self.assertEqual(db.connect_calls, [((dsn,), {})])
        self.assertEqual(gc.calls, [])
        rep = self._report()
        self.assertEqual(rep["target_mode"], "test")
        self.assertEqual(rep["sequence_floor_zero_empty_tables"], ["empty_ai"])

    def test_test_mode_recreate_schema_still_drops(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True, existing={"prices": [{"id": 1, "val": 9.0}]})
        db.rows = {}  # DROP SCHEMA CASCADE semantics
        rc, out, err = self._main(
            ["--recreate-schema"], db=db, gcloud=FakeGcloud(), env={**_clean_env(), "PG_DSN": "host=localhost dbname=sv_test"}
        )
        self.assertEqual(rc, 0, err)
        self.assertTrue(db.executed(r'^DROP SCHEMA IF EXISTS "market" CASCADE'))

    def test_test_mode_existing_schema_without_recreate_still_refused(self) -> None:
        self._prep()
        db = FakeDB(schema_exists=True)
        rc, out, err = self._main([], db=db, gcloud=FakeGcloud(), env={**_clean_env(), "PG_DSN": "host=localhost dbname=sv_test"})
        self.assertEqual(rc, 2)
        self.assertIn("already exists", err)


# ---------------------------------------------------------------------------
# Empty AUTOINCREMENT sequence floor = 0 rule
# ---------------------------------------------------------------------------
class TestSequenceFloorZeroEmptyTables(_Base):
    DSN_ENV = {"PG_DSN": "host=localhost dbname=stockvision_s05_test"}

    def _run(self, **prep: Any) -> tuple[int, str, FakeDB]:
        self._prep(**prep)
        db = FakeDB()
        rc, out, err = self._main([], db=db, gcloud=FakeGcloud(), env={**_clean_env(), **self.DSN_ENV})
        return rc, err, db

    def test_empty_table_with_live_captured_passes(self) -> None:
        rc, err, db = self._run(live_seq={"prices": 7})
        self.assertEqual(rc, 0, err)
        rep = self._report()
        self.assertEqual(rep["sequence_floor_zero_empty_tables"], ["empty_ai"])
        chk = {c["table"]: c for c in rep["sequence_checks"]}
        self.assertEqual(chk["empty_ai"]["floor"], 0)
        self.assertEqual(chk["prices"]["floor"], 7)

    def test_table_with_rows_but_missing_seq_refused(self) -> None:
        # live captured (another table present), prices has rows but no seq entry anywhere
        rc, err, db = self._run(live_seq={"empty_ai_unrelated": 3})
        self.assertEqual(rc, 2)
        self.assertIn("missing sqlite_sequence floor", err)
        self.assertIn("prices", err)
        self.assertEqual(db.connect_calls, [])

    def test_live_not_captured_refused(self) -> None:
        for live in (_UNSET, {}, None, []):
            with self.subTest(live=live):
                rows = {"prices": PRICE_ROWS, "empty_ai": []}
                logical = _logical(sqlite_sequence=[{"name": "prices", "seq": 7}])
                self.schema_path.write_text(json.dumps(logical), encoding="utf-8")
                _write_export(self.data, rows, live_seq=live) if live is not _UNSET else _write_export(self.data, rows)
                db = FakeDB()
                rc, _, err = self._main([], db=db, gcloud=FakeGcloud(), env={**_clean_env(), **self.DSN_ENV})
                self.assertEqual(rc, 2)
                self.assertIn("missing sqlite_sequence floor", err)
                self.assertIn("empty_ai", err)
                self.assertEqual(db.connect_calls, [])

    def test_entry_present_but_null_refused(self) -> None:
        # live has a key for empty_ai with null seq -> not "both sides absent" -> fail closed
        rc, err, _ = self._run(live_seq={"prices": 7, "empty_ai": None})
        self.assertEqual(rc, 2)
        self.assertIn("empty_ai", err)
        rc, err, _ = self._run(
            logical=_logical(sqlite_sequence=[{"name": "empty_ai", "seq": None}]), live_seq={"prices": 7}
        )
        self.assertEqual(rc, 2)
        self.assertIn("empty_ai", err)

    def test_eligibility_helper_unit(self) -> None:
        lg = _logical()
        man = {"live_sqlite_sequence": {"prices": 7}, "tables": {"empty_ai": {"rows": 0}, "prices": {"rows": 2}}}
        self.assertTrue(lpd.sequence_floor_zero_eligible("empty_ai", lg, man))
        self.assertFalse(lpd.sequence_floor_zero_eligible("prices", lg, {**man, "live_sqlite_sequence": {"x": 1}}))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, {**man, "live_sqlite_sequence": {}}))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, {"tables": man["tables"]}))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, None))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, {**man, "tables": {"empty_ai": {"rows": "0"}}}))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, {**man, "tables": {"empty_ai": {"rows": False}}}))
        self.assertFalse(lpd.sequence_floor_zero_eligible("empty_ai", lg, {**man, "tables": {}}))
        self.assertFalse(
            lpd.sequence_floor_zero_eligible("empty_ai", _logical(sqlite_sequence={"empty_ai": None}), man)
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main(verbosity=2)
