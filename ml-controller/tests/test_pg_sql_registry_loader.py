"""Card #988 W2 unit tests for `ml-controller/services/pg_sql_registry_loader.py`."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CTRL_DIR = REPO_ROOT / "ml-controller"
if str(ML_CTRL_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CTRL_DIR))

from services import pg_sql_registry_loader as loader  # noqa: E402


class TestPgSqlRegistryLoader(unittest.TestCase):
    def setUp(self) -> None:
        loader.reset_default_registry_cache()
        self.registry = loader.get_default_registry()
        self.raw_json = json.loads(loader.DEFAULT_REGISTRY_JSON.read_text(encoding="utf-8"))

    def test_all_committed_static_entries_resolve_with_whitespace_variants(self) -> None:
        self.assertEqual(self.registry.static_count, len(self.raw_json["static"]))
        self.assertGreaterEqual(self.registry.static_count, 79)
        for entry in self.raw_json["static"]:
            domain = entry["domain"]
            d1_sql = entry["d1_sql"]
            # Exact lookup
            hit1 = loader.lookup_pg_sql(domain, d1_sql)
            self.assertEqual(hit1.pg_sql, entry["pg_sql"])
            self.assertEqual(hit1.d1_sha8, entry["d1_sha8"])
            # Leading/trailing whitespace + newline variant lookup (PR #955 CR note)
            padded = f"\n  \t {d1_sql.strip()} \r\n  "
            hit2 = loader.lookup_pg_sql(domain, padded)
            self.assertEqual(hit2.pg_sql, entry["pg_sql"])
            self.assertEqual(hit2.d1_sha8, entry["d1_sha8"])

    def test_all_committed_templates_resolve_arity_1_2_250_500(self) -> None:
        import re as _re

        self.assertEqual(self.registry.template_count, len(self.raw_json["templates"]))
        self.assertGreaterEqual(self.registry.template_count, 6)
        slot_re = _re.compile(r"IN \(\?\*\)|VALUES \(\?tuple:(\d+)\*\)")
        for tpl in self.raw_json["templates"]:
            domain = tpl["domain"]
            pattern = tpl["d1_pattern"]
            min_arity = int(tpl.get("min_arity", 1))
            max_arity = int(tpl.get("max_arity", 500))
            slot_matches = list(slot_re.finditer(pattern))
            self.assertGreaterEqual(len(slot_matches), 1, f"Template missing dynamic slots: {pattern}")
            for arity in (1, 2, 250, 500):
                if arity < min_arity or arity > max_arity:
                    continue
                def _expand(m: _re.Match[str], _a: int = arity) -> str:
                    if m.group(1) is not None:
                        cols = int(m.group(1))
                        tup = "(" + ", ".join("?" for _ in range(cols)) + ")"
                        return "VALUES " + ", ".join(tup for _ in range(_a))
                    return "IN (" + ", ".join("?" for _ in range(_a)) + ")"
                d1_sql = slot_re.sub(_expand, pattern)
                hit = self.registry.lookup(domain, d1_sql)
                self.assertEqual(hit.kind, "template")
                self.assertEqual(hit.arities, tuple(arity for _ in slot_matches))
                self.assertIn(f"${arity}", hit.pg_sql)

    def test_unregistered_sql_throws_pg_sql_missing_with_zero_leakage(self) -> None:
        secret_sql = "SELECT secret_balance FROM super_secret_table WHERE api_token = ?"
        secret_param = "sk-live-SUPER-SECRET-TOKEN-99999"
        expected_sha8 = loader.d1_sql_sha8(secret_sql)
        with self.assertRaises(loader.PgSqlMissingError) as ctx:
            self.registry.lookup("execution", secret_sql, [secret_param])
        err_msg = str(ctx.exception)
        self.assertEqual(err_msg, f"pg_sql_missing:{expected_sha8}")
        self.assertEqual(ctx.exception.code, "pg_sql_missing")
        self.assertEqual(ctx.exception.domain, "execution")
        self.assertEqual(ctx.exception.d1_sha8, expected_sha8)
        self.assertNotIn("secret_balance", err_msg)
        self.assertNotIn("super_secret_table", err_msg)
        self.assertNotIn(secret_param, err_msg)

    def test_param_count_mismatch_fails_closed_without_leakage(self) -> None:
        entry = next(e for e in self.raw_json["static"] if e["expected_params"] >= 1)
        secret_param = "PRIVATE_ACCOUNT_NUMBER_12345"
        wrong_params = [secret_param] * (entry["expected_params"] + 3)
        with self.assertRaises(loader.PgSqlRegistryError) as ctx:
            self.registry.lookup(entry["domain"], entry["d1_sql"], wrong_params)
        self.assertEqual(ctx.exception.code, "pg_sql_param_count_mismatch")
        self.assertNotIn(secret_param, str(ctx.exception))
        self.assertNotIn(entry["d1_sql"][:20], str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
