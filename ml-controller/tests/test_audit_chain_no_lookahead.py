from __future__ import annotations

from scripts.audit_chain_no_lookahead import CHECKS, run_audit


def test_chain_no_lookahead_audit_passes_only_when_every_check_is_zero():
    seen = []

    def query(sql, params=None, timeout=60.0):
        seen.append((sql, params, timeout))
        return [{"violations": 0}]

    result = run_audit(query)

    assert result["decision"] == "PASS"
    assert len(result["checks"]) == len(CHECKS)
    assert {row["name"] for row in result["checks"]} >= {
        "active8_oof", "l4_oof", "allocator_oof", "fundamental_pit"
    }
    assert "s12_outcome_known" not in {row["name"] for row in result["checks"]}
    assert not any("s12_replay_trade_outcomes" in sql for sql, _, _ in seen)
    assert all(timeout == 120.0 for _, _, timeout in seen)


def test_chain_no_lookahead_audit_fails_closed_on_any_violation():
    def query(sql, params=None, timeout=60.0):
        return [{"violations": 1 if "l4_oof_predictions" in sql else 0}]

    result = run_audit(query)

    assert result["decision"] == "FAIL"
    assert result["failed_checks"] == ["l4_oof"]

def test_chain_no_lookahead_audit_treats_query_error_as_failure():
    result = run_audit(lambda sql, params=None, timeout=60.0: [])

    assert result["decision"] == "FAIL"
    assert result["failed_checks"] == [name for name, _, _ in CHECKS]
    assert all(row["status"] == "ERROR" for row in result["checks"])