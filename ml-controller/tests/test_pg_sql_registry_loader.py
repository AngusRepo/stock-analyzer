"""Card #988 W2 unit tests for `ml-controller/services/pg_sql_registry_loader.py`."""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CTRL_DIR = REPO_ROOT / "ml-controller"
if str(ML_CTRL_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CTRL_DIR))

from services import pg_sql_registry_loader as loader  # noqa: E402

_DYNAMIC_SLOT_TOKEN_RE = re.compile(r"IN \(\?\*\)|VALUES \(\?tuple:(\d+)\*\)")
_PG_PARAM_RE = re.compile(r"\$(\d+)")


def _instantiate_d1_pattern(pattern: str, arities: tuple[int, ...]) -> str:
    idx = 0

    def _repl(match: re.Match[str]) -> str:
        nonlocal idx
        arity = arities[idx]
        idx += 1
        if match.group(1) is not None:
            cols = int(match.group(1))
            row = "(" + ", ".join("?" for _ in range(cols)) + ")"
            return "VALUES " + ", ".join(row for _ in range(arity))
        return "IN (" + ", ".join("?" for _ in range(arity)) + ")"

    rendered = _DYNAMIC_SLOT_TOKEN_RE.sub(_repl, pattern)
    if idx != len(arities):
        raise AssertionError(f"Expected {len(arities)} dynamic slots, replaced {idx}")
    return rendered


def _expected_slot_start(tpl: dict, arities: tuple[int, ...], slot_idx: int) -> int:
    base_start = int(tpl["slot_base_starts"][slot_idx])
    shift = sum(
        (arities[i] - int(tpl["sample_arities"][i])) * int(tpl["slot_cols"][i])
        for i in range(len(arities))
        if int(tpl["slot_base_starts"][i]) < base_start
    )
    return base_start + shift


def _expected_total_params(tpl: dict, arities: tuple[int, ...]) -> int:
    return int(tpl["sample_total_d1"]) + sum(
        (arities[i] - int(tpl["sample_arities"][i])) * int(tpl["slot_cols"][i])
        for i in range(len(arities))
    )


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
        self.assertEqual(self.registry.template_count, len(self.raw_json["templates"]))
        self.assertGreaterEqual(self.registry.template_count, 6)
        for tpl in self.raw_json["templates"]:
            domain = tpl["domain"]
            pattern = tpl["d1_pattern"]
            slot_count = len(_DYNAMIC_SLOT_TOKEN_RE.findall(pattern))
            self.assertGreaterEqual(slot_count, 1, tpl["template_id"])
            self.assertEqual(slot_count, len(tpl["slot_kinds"]), tpl["template_id"])
            min_arity, max_arity = int(tpl.get("min_arity", 1)), int(tpl.get("max_arity", 500))
            for arity in (1, 2, 250, 500):
                if arity < min_arity or arity > max_arity:
                    continue
                expected_arities = (arity,) * slot_count
                d1_sql = _instantiate_d1_pattern(pattern, expected_arities)
                expected_total = _expected_total_params(tpl, expected_arities)
                params = [f"p_{i}" for i in range(1, expected_total + 1)]
                hit = self.registry.lookup(domain, d1_sql, params)
                self.assertEqual(hit.kind, "template", tpl["template_id"])
                self.assertEqual(hit.arities, expected_arities, tpl["template_id"])
                self.assertEqual(hit.expected_params, expected_total, tpl["template_id"])
                self.assertEqual(hit.params, tuple(params), tpl["template_id"])
                nums = [int(n) for n in _PG_PARAM_RE.findall(hit.pg_sql)]
                self.assertEqual(nums, list(range(1, expected_total + 1)), tpl["template_id"])

    def test_multi_in_templates_unequal_arities_preserve_placeholders_and_param_order(self) -> None:
        multi_in = [
            tpl
            for tpl in self.raw_json["templates"]
            if list(tpl["slot_kinds"]) == ["in", "in"]
        ]
        self.assertGreaterEqual(len(multi_in), 5)

        unequal_cases = ((1, 3), (3, 1), (250, 2), (2, 250))
        for tpl in multi_in:
            tid = tpl["template_id"]
            domain = tpl["domain"]
            pattern = tpl["d1_pattern"]
            for arities in unequal_cases:
                d1_sql = _instantiate_d1_pattern(pattern, arities)
                expected_total = _expected_total_params(tpl, arities)
                params = [f"v_{i}" for i in range(1, expected_total + 1)]
                hit = self.registry.lookup(domain, d1_sql, params)
                self.assertEqual(hit.kind, "template", f"{tid} {arities}")
                self.assertEqual(hit.arities, arities, f"{tid} {arities}")
                self.assertEqual(hit.expected_params, expected_total, f"{tid} {arities}")
                self.assertEqual(hit.params, tuple(params), f"{tid} {arities}")
                nums = [int(n) for n in _PG_PARAM_RE.findall(hit.pg_sql)]
                self.assertEqual(nums, list(range(1, expected_total + 1)), f"{tid} {arities}")
                for slot_idx, slot_arity in enumerate(arities):
                    start = _expected_slot_start(tpl, arities, slot_idx)
                    expected_in = ", ".join(f"${start + j}" for j in range(slot_arity))
                    self.assertIn(f"IN ({expected_in})", hit.pg_sql, f"{tid} slot={slot_idx} {arities}")

        # Explicit interleaved-scalar anchor on market:tpl:38e406fd (two IN lists with scalars between & after)
        anchor = next(t for t in multi_in if t["template_id"] == "market:tpl:38e406fd")
        for a0, a1 in unequal_cases:
            d1_sql = _instantiate_d1_pattern(anchor["d1_pattern"], (a0, a1))
            slot0_vals = [f"rev_date_{i}" for i in range(a0)]
            slot1_vals = [f"hist_date_{i}" for i in range(a1)]
            params = [*slot0_vals, "rev_comp", "rev_rec", *slot1_vals, "hist_comp", "hist_pers"]
            hit = self.registry.lookup("market", d1_sql, params)
            self.assertEqual(hit.arities, (a0, a1))
            self.assertEqual(hit.expected_params, a0 + a1 + 4)
            self.assertEqual(hit.params, tuple(params))

            in0 = ", ".join(f"${i}" for i in range(1, a0 + 1))
            c1, r1 = a0 + 1, a0 + 2
            in1 = ", ".join(f"${a0 + 3 + j}" for j in range(a1))
            c2, p2 = a0 + a1 + 3, a0 + a1 + 4
            self.assertIn(
                f"WHERE run_date IN ({in0}) AND sv_compat.julianday(computed_at) <= sv_compat.julianday(${c1}) AND sv_compat.julianday(recorded_at) <= sv_compat.julianday(${r1})",
                hit.pg_sql,
            )
            self.assertIn(
                f"WHERE run_date IN ({in1}) AND sv_compat.julianday(computed_at) <= sv_compat.julianday(${c2}) AND sv_compat.julianday(persisted_at) <= sv_compat.julianday(${p2})",
                hit.pg_sql,
            )
            # Verify parameter positions match exact $k numbers
            self.assertEqual(hit.params[:a0], tuple(slot0_vals))
            self.assertEqual(hit.params[c1 - 1], "rev_comp")
            self.assertEqual(hit.params[r1 - 1], "rev_rec")
            self.assertEqual(hit.params[a0 + 2 : a0 + 2 + a1], tuple(slot1_vals))
            self.assertEqual(hit.params[c2 - 1], "hist_comp")
            self.assertEqual(hit.params[p2 - 1], "hist_pers")

        # Fail-closed when either slot exceeds max_arity (500)
        for bad_arities in ((501, 1), (1, 501)):
            bad_sql = _instantiate_d1_pattern(anchor["d1_pattern"], bad_arities)
            with self.assertRaises(loader.PgSqlRegistryError) as ctx:
                self.registry.lookup("market", bad_sql)
            self.assertEqual(ctx.exception.code, "pg_sql_template_arity_out_of_range")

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
