#!/usr/bin/env python3
"""Offline tests for the 12/19 #581 D1 REST transport in export_d1_domain.py (no network)."""
from __future__ import annotations

import http.client
import io
import json
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import export_d1_domain as exp  # noqa: E402

ACCT = "a" * 32
DBID = "11111111-2222-3333-4444-555555555555"
TOKEN = "tok-SECRET-value-123"


class _Resp:
    def __init__(self, body: bytes, content_length: int | None = None) -> None:
        self._b = io.BytesIO(body)
        self.headers = {"Content-Length": str(content_length)} if content_length is not None else {}

    def read(self, n: int = -1) -> bytes:
        return self._b.read(n)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _client(td: Path, opener, *, env_token: str | None = TOKEN) -> exp.RestD1Client:
    toml = td / "wrangler.toml"
    toml.write_text(
        '[[d1_databases]]\nbinding = "MARKET_DB"\ndatabase_name = "stockvision-market-db"\n'
        f'database_id = "{DBID}"\n',
        encoding="utf-8",
    )
    env = {"CLOUDFLARE_API_TOKEN": env_token} if env_token else {}
    with mock.patch.dict("os.environ", env, clear=False):
        if not env_token:
            import os
            os.environ.pop("CLOUDFLARE_API_TOKEN", None)
        return exp.RestD1Client(db_name="stockvision-market-db", account_id=ACCT, wrangler_cwd=td, opener=opener)


def _ok(rows, rows_read=None):
    return json.dumps(
        {"success": True, "errors": [], "result": [{"success": True, "results": rows, "meta": {"rows_read": rows_read if rows_read is not None else len(rows)}}]}
    ).encode()


class RestTransportTests(unittest.TestCase):
    def test_success_parses_rows_rows_read_and_sends_bearer_to_db_url(self) -> None:
        seen = {}

        def opener(req, timeout):
            seen["url"] = req.full_url
            seen["auth"] = req.get_header("Authorization")
            seen["body"] = json.loads(req.data)
            return _Resp(_ok([{"__d1_rowid": 1, "x": 2}], rows_read=7))

        with tempfile.TemporaryDirectory() as td:
            c = _client(Path(td), opener)
            raw, rows, rr = c.query("SELECT 1;")
        self.assertEqual(rows, [{"__d1_rowid": 1, "x": 2}])
        self.assertEqual(rr, 7)
        self.assertIn(f"/accounts/{ACCT}/d1/database/{DBID}/query", seen["url"])
        self.assertEqual(seen["auth"], "Bearer " + TOKEN)
        self.assertEqual(seen["body"], {"sql": "SELECT 1;"})

    def test_7429_in_error_envelope_is_overload_exit2_and_token_not_leaked(self) -> None:
        body = json.dumps({"success": False, "result": [], "errors": [{"code": 7429, "message": f"D1 DB is overloaded. Too many resources consumed {TOKEN}"}]}).encode()

        def opener(req, timeout):
            raise urllib.error.HTTPError(req.full_url, 429, "x", {}, io.BytesIO(body))

        with tempfile.TemporaryDirectory() as td:
            c = _client(Path(td), opener)
            with self.assertRaises(exp.TimeoutOrOverloadError) as cm:
                c.query("SELECT 1;")
        self.assertNotIn(TOKEN, str(cm.exception))
        self.assertNotIn(DBID, str(cm.exception))

    def test_7429_with_http_200_success_false_is_overload(self) -> None:
        body = json.dumps({"success": False, "result": [], "errors": [{"code": 7429, "message": "Too many resources consumed within a 10 second window"}]}).encode()
        with tempfile.TemporaryDirectory() as td:
            c = _client(Path(td), lambda req, timeout: _Resp(body))
            with self.assertRaises(exp.TimeoutOrOverloadError):
                c.query("SELECT 1;")

    def test_5xx_is_overload_and_4xx_auth_is_export_error(self) -> None:
        for code, err in ((503, exp.TimeoutOrOverloadError), (401, exp.ExportError)):
            def opener(req, timeout, code=code):
                raise urllib.error.HTTPError(req.full_url, code, "x", {}, io.BytesIO(b'{"errors":[{"code":10000,"message":"Authentication error"}]}'))
            with tempfile.TemporaryDirectory() as td:
                c = _client(Path(td), opener)
                with self.assertRaises(err):
                    c.query("SELECT 1;")
        # 401 must not be classified as overload (would wrongly arm the 15-min resume cooldown)
        def opener401(req, timeout):
            raise urllib.error.HTTPError(req.full_url, 401, "x", {}, io.BytesIO(b'{"errors":[{"code":10000}]}'))
        with tempfile.TemporaryDirectory() as td:
            c = _client(Path(td), opener401)
            try:
                c.query("SELECT 1;")
            except exp.TimeoutOrOverloadError:
                self.fail("401 classified as overload")
            except exp.ExportError:
                pass

    def test_timeout_is_overload_zero_retries(self) -> None:
        calls = []

        def opener(req, timeout):
            calls.append(1)
            raise TimeoutError("timed out")

        with tempfile.TemporaryDirectory() as td:
            c = _client(Path(td), opener)
            with self.assertRaises(exp.TimeoutOrOverloadError):
                c.query("SELECT 1;")
        self.assertEqual(len(calls), 1)

    def test_oversized_response_fails_closed(self) -> None:
        with mock.patch.object(exp, "REST_MAX_RESPONSE_BYTES", 100):
            with tempfile.TemporaryDirectory() as td:
                c = _client(Path(td), lambda req, timeout: _Resp(_ok([{"x": "y" * 500}])))
                with self.assertRaises(exp.ExportError) as cm:
                    c.query("SELECT 1;")
        self.assertIn("exceeds", str(cm.exception))

    def test_unknown_database_and_bad_account_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            (Path(td) / "wrangler.toml").write_text("", encoding="utf-8")
            with self.assertRaises(exp.ExportError):
                exp.RestD1Client(db_name="nope", account_id=ACCT, wrangler_cwd=Path(td), opener=lambda *a, **k: None)
            with self.assertRaises(exp.ExportError):
                exp.RestD1Client(db_name="nope", account_id="bad", wrangler_cwd=Path(td), opener=lambda *a, **k: None)

    def test_oauth_refresh_waits_past_expiry_like_wrangler_then_uses_new_token(self) -> None:
        """CR F1: wrangler only refreshes when now >= expiry; we must wait past expiry before `whoami`."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            cfg = tdp / ".wrangler" / "config" / "default.toml"
            cfg.parent.mkdir(parents=True)
            cfg.write_text('oauth_token = "old"\nexpiration_time = "2026-12-19T02:00:00.000Z"\n', encoding="utf-8")
            exp_ts = 1797645600.0  # 2026-12-19T02:00:00Z
            now = {"t": exp_ts - 10}
            slept = []

            def fake_whoami(self_):
                # Real wrangler behaviour: no refresh unless already expired.
                if now["t"] >= exp_ts:
                    cfg.write_text('oauth_token = "new"\nexpiration_time = "2026-12-19T03:00:00.000Z"\n', encoding="utf-8")

            c = _client(tdp, lambda req, timeout: _Resp(_ok([])), env_token=None)
            c._clock = lambda: now["t"]
            c._sleep = lambda sec: (slept.append(sec), now.__setitem__("t", now["t"] + sec))
            with mock.patch.dict("os.environ", {"XDG_CONFIG_HOME": str(tdp)}), \
                 mock.patch.object(exp.RestD1Client, "_refresh_via_wrangler", fake_whoami):
                self.assertEqual(c.token(), "new")
                self.assertEqual(len(slept), 1)
                self.assertGreaterEqual(now["t"], exp_ts)
                # Fresh token: no further sleeps / refreshes
                self.assertEqual(c.token(), "new")
                self.assertEqual(len(slept), 1)

    def test_oauth_not_refreshed_when_far_from_expiry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            cfg = tdp / ".wrangler" / "config" / "default.toml"
            cfg.parent.mkdir(parents=True)
            cfg.write_text('oauth_token = "cur"\nexpiration_time = "2026-12-19T02:00:00.000Z"\n', encoding="utf-8")
            c = _client(tdp, lambda req, timeout: _Resp(_ok([])), env_token=None)
            c._clock = lambda: 1797645600.0 - 600
            calls = []
            with mock.patch.dict("os.environ", {"XDG_CONFIG_HOME": str(tdp)}), \
                 mock.patch.object(exp.RestD1Client, "_refresh_via_wrangler", lambda self_: calls.append(1)):
                self.assertEqual(c.token(), "cur")
            self.assertEqual(calls, [])

    def test_cr_f3_transport_failures_are_exit2(self) -> None:
        class _BadBody(io.BytesIO):
            def read(self, n=-1):
                raise TimeoutError("body read timed out")

        cases = {
            "http_error_body_read_fails": lambda req, timeout: (_ for _ in ()).throw(
                urllib.error.HTTPError(req.full_url, 503, "x", {}, _BadBody())),
            "incomplete_read": lambda req, timeout: (_ for _ in ()).throw(http.client.IncompleteRead(b"x", 10)),
            "bad_status_line": lambda req, timeout: (_ for _ in ()).throw(http.client.BadStatusLine("")),
            "truncated_content_length": lambda req, timeout: _Resp(_ok([{"x": 1}])[:20], content_length=len(_ok([{"x": 1}]))),
            "garbled_json": lambda req, timeout: _Resp(b'{"success": true, "result": [', content_length=None),
        }
        for label, opener in cases.items():
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory() as td:
                    c = _client(Path(td), opener)
                    with self.assertRaises(exp.TimeoutOrOverloadError):
                        c.query("SELECT 1;")

    def test_page_cap_rest_allows_5000_on_wide_tables_wrangler_keeps_1000(self) -> None:
        wide = {"name": "t", "without_rowid": False, "columns": [{"name": "payload_json", "decl_type": "TEXT"}]}
        self.assertEqual(exp.validate_page_size(wide, 5000, max_page_size=exp.REST_MAX_PAGE_SIZE), 5000)
        with self.assertRaises(ValueError):
            exp.validate_page_size(wide, 5001, max_page_size=exp.REST_MAX_PAGE_SIZE)
        with self.assertRaises(ValueError):
            exp.validate_page_size(wide, 5000)
        sql = exp.build_keyset_sql(wide, last_rowid=10, limit=5000, max_page_size=exp.REST_MAX_PAGE_SIZE)
        self.assertIn("WHERE rowid > 10", sql)
        self.assertIn("LIMIT 5000", sql)

    def test_rest_rejects_local_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(ValueError):
                exp.export_domain(
                    logical_schema={"domain": "market", "tables": []},
                    db_name="x",
                    out_dir=Path(td),
                    exclusions={},
                    local_mode=True,
                    transport="rest",
                )


if __name__ == "__main__":
    unittest.main()
