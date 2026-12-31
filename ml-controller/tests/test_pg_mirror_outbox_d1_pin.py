"""Card #1044 SA #1: controller pg_mirror outbox stays pinned to OPS D1 even under ops=pg_only."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from pg_mirror import outbox  # noqa: E402
from services import d1_client, d1_domain_client, pg_d1_adapter  # noqa: E402


def test_controller_outbox_default_executor_stays_pinned_to_ops_d1_when_ops_is_pg_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", "ops,learning")
    monkeypatch.setenv("MULTI_D1_STRICT", "true")
    monkeypatch.setenv("CF_D1_OPS_DB_ID", "ops-d1-id-sa1")
    monkeypatch.setenv("CF_D1_LEARNING_DB_ID", "learning-d1-id-sa1")
    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", False)

    pg_calls: list[tuple[str, str]] = []

    def _forbid_pg_query(domain: str, sql: str, *args: Any, **kwargs: Any) -> Any:
        pg_calls.append(("query", domain))
        raise AssertionError(f"PG query must NOT be called for pg_mirror_outbox_v1 (domain={domain})")

    def _forbid_pg_execute(domain: str, sql: str, *args: Any, **kwargs: Any) -> Any:
        pg_calls.append(("execute", domain))
        raise AssertionError(f"PG execute must NOT be called for pg_mirror_outbox_v1 (domain={domain})")

    monkeypatch.setattr(pg_d1_adapter, "pg_query", _forbid_pg_query)
    monkeypatch.setattr(pg_d1_adapter, "pg_execute", _forbid_pg_execute)

    d1_posts: list[tuple[str, str]] = []

    def _fake_d1_post(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None) -> dict[str, Any]:
        d1_posts.append((str(database_id), str(body.get("sql") or "")))
        return {"result": [{"results": [], "meta": {"changes": 1}}]}

    monkeypatch.setattr(d1_client, "_post", _fake_d1_post)

    kv_values = {
        "db:routing:strict": "true",
        "db:routing:v1:core": json.dumps({"mode": "d1_only"}),
        "db:routing:v1:market": json.dumps({"mode": "d1_only"}),
        "db:routing:v1:learning": json.dumps({"mode": "dual_write_read_d1"}),
        "db:routing:v1:ops": json.dumps({"mode": "pg_only"}),
        "db:routing:v1:execution": json.dumps({"mode": "d1_only"}),
        "db:routing:v1:paper": json.dumps({"mode": "d1_only"}),
        "db:routing:v1:research": json.dumps({"mode": "d1_only"}),
    }

    try:
        with pg_d1_adapter.controller_db_routing_scope(
            "test:sa1-outbox-d1-pin",
            kv_reader=lambda key: kv_values.get(key),
        ):
            # Sanity check: regular client_for_domain('ops') DOES route to PG under ops=pg_only
            with pytest.raises(AssertionError, match="PG query must NOT be called"):
                d1_domain_client.client_for_domain("ops").query("SELECT 1")
            pg_calls.clear()

            executor = outbox._default_ops_d1_executor()
            assert getattr(executor, "pin_d1", False) is True
            executor.execute(
                "INSERT OR IGNORE INTO pg_mirror_outbox_v1 (flush_id) VALUES (?)",
                ["flush:controller:20261230:sa1pin01"],
            )
            rows = executor.query("SELECT flush_id FROM pg_mirror_outbox_v1 WHERE state = ?", ["pending"])
            assert rows == []
    finally:
        pg_d1_adapter.reset_db_routing_scope_missing_counts()

    assert pg_calls == []
    assert len(d1_posts) == 2
    assert all(db_id == "ops-d1-id-sa1" for db_id, _ in d1_posts)
