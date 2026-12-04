"""MK-2: taxonomy membership rows are stored only when a tag_type's content changes."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from services import pit_residual_shadow_service, sector_flow_service
from services.sector_flow_pit_history import load_frozen_memberships

SCHEMA = Path(__file__).resolve().parents[2] / "worker/domain-schemas/market.sql"
SOURCE = "finlab.security_categories"


class LocalMarket:
    def __init__(self) -> None:
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA.read_text(encoding="utf-8"))

    def query(self, sql, params=None, **_kwargs):
        return [dict(row) for row in self.db.execute(sql, params or [])]

    def execute(self, sql, params=None, **_kwargs):
        self.db.execute(sql, params or [])
        return {"success": True}

    def batch_execute(self, statements, **_kwargs):
        for sql, params in statements:
            self.db.execute(sql, params)
        return {"total": len(statements)}


@pytest.fixture
def market(monkeypatch):
    client = LocalMarket()
    for name in ("query", "execute", "batch_execute"):
        monkeypatch.setattr(sector_flow_service.MARKET_D1_CLIENT, name, getattr(client, name))
    return client


def _rows(members: dict[str, str], as_of: str = "2026-09-02") -> list[dict]:
    return [
        {"tag": tag, "symbol": symbol, "source": SOURCE, "source_as_of_date": as_of,
         "lineage_json": '{"owner":"finlab"}'}
        for symbol, tag in members.items()
    ]


def _persist(date: str, members: dict[str, str], as_of: str = "2026-09-02") -> tuple[str, str]:
    by_tag: dict[str, list[str]] = {}
    for symbol, tag in members.items():
        by_tag.setdefault(tag, []).append(symbol)
    return sector_flow_service._persist_taxonomy_snapshot("industry", date, _rows(members, as_of), by_tag)


def _stored_dates(market: LocalMarket) -> list[str]:
    return [row["snapshot_date"] for row in market.query(
        "SELECT DISTINCT snapshot_date FROM sector_taxonomy_membership_snapshots_v1 ORDER BY snapshot_date")]


def _run(market: LocalMarket, date: str) -> dict:
    return market.query(
        "SELECT * FROM sector_taxonomy_snapshot_runs_v1 WHERE snapshot_date=? AND tag_type='industry'", [date])[0]


A = {"2330": "半導體業", "2317": "電子零組件業", "2454": "半導體業"}
B = {**A, "3718": "光電業"}


def test_unchanged_membership_writes_a_ready_receipt_without_rows(market):
    first_id, checksum = _persist("2026-11-27", A)
    second_id, second_checksum = _persist("2026-11-30", A)

    assert second_checksum == checksum and second_id != first_id
    assert _stored_dates(market) == ["2026-11-27"]
    receipt = _run(market, "2026-11-30")
    assert receipt["status"] == "ready"
    assert receipt["snapshot_id"] == second_id
    assert receipt["expected_row_count"] == receipt["persisted_row_count"] == 3
    assert receipt["completed_at"]
    # Readers of the receipt date see the same membership as before deduplication.
    assert sector_flow_service._load_persisted_taxonomy_snapshot("industry", "2026-11-30") == {
        "半導體業": ["2330", "2454"], "電子零組件業": ["2317"],
    }
    assert sector_flow_service._load_taxonomy_memberships(
        "industry", "2026-11-30", reconstruction_mode="historical_reconstruction",
    ) == sector_flow_service._load_persisted_taxonomy_snapshot("industry", "2026-11-27")
    # Retrying a ready receipt is a no-op.
    assert _persist("2026-11-30", A) == (second_id, second_checksum)
    assert _stored_dates(market) == ["2026-11-27"]


def test_changed_returning_or_relabelled_membership_is_written_in_full(market):
    _persist("2026-11-27", A)
    _persist("2026-11-30", A)
    _persist("2026-12-01", B)  # content changed
    _persist("2026-12-02", B)  # receipt of 12-01
    _persist("2026-12-03", A)  # back to A after B: compared with the previous run, not with 11-27
    _persist("2026-12-04", A, as_of="2026-12-04")  # same membership, new source_as_of_date

    assert _stored_dates(market) == ["2026-11-27", "2026-12-01", "2026-12-03", "2026-12-04"]
    assert sector_flow_service._load_persisted_taxonomy_snapshot("industry", "2026-12-02")["光電業"] == ["3718"]
    assert "光電業" not in sector_flow_service._load_persisted_taxonomy_snapshot("industry", "2026-12-03")


def test_partial_rows_from_a_failed_attempt_are_completed_not_receipted(market):
    _persist("2026-11-27", A)
    snapshot_id, checksum = sector_flow_service._taxonomy_snapshot_identity(
        "industry", "2026-11-30", {"半導體業": ["2330", "2454"], "電子零組件業": ["2317"]})
    market.execute(
        "INSERT INTO sector_taxonomy_snapshot_runs_v1 (snapshot_date, tag_type, snapshot_id, membership_checksum,"
        " expected_row_count, persisted_row_count, status) VALUES ('2026-11-30','industry',?,?,3,0,'failed')",
        [snapshot_id, checksum])
    market.execute(
        "INSERT INTO sector_taxonomy_membership_snapshots_v1 (snapshot_date, snapshot_id, tag_type, tag, symbol,"
        " source, source_as_of_date, source_lineage_json, membership_checksum)"
        " VALUES ('2026-11-30',?,'industry','半導體業','2330',?,'2026-09-02','{\"owner\":\"finlab\"}',?)",
        [snapshot_id, SOURCE, checksum])

    _persist("2026-11-30", A)

    assert _run(market, "2026-11-30")["status"] == "ready"
    assert market.query(
        "SELECT COUNT(*) n FROM sector_taxonomy_membership_snapshots_v1 WHERE snapshot_date='2026-11-30'")[0]["n"] == 3


def test_receipt_without_stored_rows_fails_closed(market):
    _persist("2026-11-27", A)
    _persist("2026-11-30", A)
    market.execute("DELETE FROM sector_taxonomy_membership_snapshots_v1 WHERE snapshot_date='2026-11-27'")

    with pytest.raises(RuntimeError, match="sector_taxonomy_snapshot_integrity_failed:2026-11-30:industry"):
        sector_flow_service._load_persisted_taxonomy_snapshot("industry", "2026-11-30")


def test_flows_and_generations_reference_the_stored_snapshot(market):
    """sector_flow rows and PIT generations carry the id whose rows exist, so the pinned
    load_frozen_memberships reads receipt dates by id without change."""
    snapshot_ids, flow_rows = {}, []
    by_tag = {"半導體業": ["2330", "2454"], "電子零組件業": ["2317"]}
    for tag_type in ("industry", "industry_theme", "subindustry"):
        source = sector_flow_service.FINLAB_TAXONOMY_SOURCES[tag_type]
        rows = [{**row, "source": source} for row in _rows(A)]
        stored_id, _ = sector_flow_service._persist_taxonomy_snapshot(tag_type, "2026-11-27", rows, by_tag)
        receipt_id, checksum = sector_flow_service._persist_taxonomy_snapshot(tag_type, "2026-11-30", rows, by_tag)
        assert receipt_id != stored_id
        assert sector_flow_service._stored_taxonomy_snapshot_identity(tag_type, "2026-11-27", by_tag) == (stored_id, checksum)
        flow_id, flow_checksum = sector_flow_service._stored_taxonomy_snapshot_identity(tag_type, "2026-11-30", by_tag)
        assert (flow_id, flow_checksum) == (stored_id, checksum)
        snapshot_ids[tag_type] = flow_id
        flow_rows.append({"classification": tag_type, "taxonomy_snapshot_id": flow_id,
                          "taxonomy_membership_checksum": flow_checksum})
    assert _stored_dates(market) == ["2026-11-27"]

    members = load_frozen_memberships(
        market.query, snapshot_ids=snapshot_ids, rows=flow_rows,
        available_at="2099-01-01T00:00:00+00:00", symbols=["2330"],
    )

    assert sorted((row["tag_type"], row["tag"]) for row in members) == [
        ("industry", "半導體業"), ("industry_theme", "半導體業"), ("subindustry", "半導體業"),
    ]


def test_pit_residual_membership_reads_receipt_date(market, monkeypatch):
    _persist("2026-11-27", A)
    _persist("2026-11-30", A)
    monkeypatch.setattr(pit_residual_shadow_service, "market_d1", market)

    membership, taxonomy = pit_residual_shadow_service._load_pit_membership("2026-12-01")

    assert membership == A
    assert taxonomy["snapshot_date"] == "2026-11-30"
    assert taxonomy["membership_checksum"] == _run(market, "2026-11-30")["membership_checksum"]
