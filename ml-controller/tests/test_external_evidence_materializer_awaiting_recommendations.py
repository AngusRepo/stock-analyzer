from __future__ import annotations

import importlib.util
import re
from pathlib import Path
from typing import Any

# By file path: on the CI PYTHONPATH ml-service's regular `tests` package shadows this namespace `tests`.
_spec = importlib.util.spec_from_file_location(
    "external_evidence_materializer_batching_helpers",
    Path(__file__).with_name("test_external_evidence_materializer_batching.py"),
)
assert _spec and _spec.loader
_helpers = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_helpers)
_receipt_database = _helpers._receipt_database
load_materializer = _helpers.load_materializer


RUN = "2026-11-26T15:15:05.000000+00:00"


def _quality_rows(conn) -> None:
    for source in ("official_rss", "company_ir_rss", "gdelt_events"):
        conn.execute("INSERT INTO source_quality_metrics VALUES (?, 'd', '2026-11-26')", (source,))


def _sqlite_d1(conn):
    def query(sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        cur = conn.execute(sql, params or [])
        return [dict(zip([c[0] for c in cur.description], row)) for row in cur.fetchall()]

    return query


def test_receipt_with_zero_recommendations_is_not_ready(monkeypatch) -> None:
    module = load_materializer(monkeypatch)
    conn = _receipt_database()
    conn.execute("INSERT INTO theme_signals VALUES ('2026-11-26', 'twse_disposition', 'official_rss', 1, ?)", (RUN,))
    _quality_rows(conn)
    monkeypatch.setattr(module, "d1", _sqlite_d1(conn))
    module.TARGET_DATE = module.AS_OF_DATE = "2026-11-26"
    module.GENERATED_AT = RUN

    receipt = module.build_materialization_receipt(
        1, 0, theme_dates=["2026-11-26"], feature_dates=[], recommendation_symbols=0,
    )
    assert receipt["status"] == "awaiting_recommendations"
    assert receipt["recommendation_symbols"] == 0

    ready = module.build_materialization_receipt(
        1, 0, theme_dates=["2026-11-26"], feature_dates=[], recommendation_symbols=80,
    )
    assert ready["status"] == "ready"

    incomplete = module.build_materialization_receipt(
        2, 0, theme_dates=["2026-11-26"], feature_dates=[], recommendation_symbols=0,
    )
    assert incomplete["status"] == "incomplete"


def test_main_before_recommendations_writes_evidence_but_reports_awaiting(monkeypatch) -> None:
    """11/26-27: the 23:15 TW run read the date before daily_recommendations existed."""
    module = load_materializer(monkeypatch)
    writes: list[str] = []

    def d1(sql: str, params: list[Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        text = " ".join(sql.split())
        if text.startswith("SELECT symbol, name, market_segment, score FROM daily_recommendations"):
            return []
        if "AS quality_rows" in text:
            return [{"quality_rows": 3}]
        if text.startswith("SELECT COUNT(*) AS n FROM theme_signals"):
            return [{"n": 1}]  # official twse_disposition only (GDELT failure status is accepted=0, not a theme signal)
        writes.extend(re.findall(r"INSERT INTO (\w+)", text))
        return []

    official = [{
        "source_id": "official_rss", "provider": "TWSE", "title": "TWSE official twse_disposition: 1234 x",
        "url": "https://www.twse.com.tw/x#stockNo=1234", "published_at": "2026-11-26", "symbols": ["1234"],
        "themes": ["twse_disposition"], "language": "zh", "region": "tw", "source_quality_score": 0.95,
        "entity_linking_confidence": 0.96, "spam_filter_status": "clean", "domain_allowlist_match": True,
    }]
    monkeypatch.setattr(module, "d1", d1)
    monkeypatch.setattr(module, "build_official_items", lambda _tags: official)
    monkeypatch.setattr(module, "build_gdelt_items", lambda _recs, _tags: ([], "fetch_failed"))
    module.TARGET_DATE = module.AS_OF_DATE = "2026-11-26"
    module.GENERATED_AT = RUN

    result = module.main()

    assert result["recommendation_symbols"] == 0
    assert result["stock_theme_features_upserted"] == 0
    assert result["materialization_receipt"]["status"] == "awaiting_recommendations"
    assert result["status"] == "awaiting_recommendations"
    # Official evidence and source quality still land: the next screener reads them independently.
    assert "external_evidence_items" in writes
    assert "source_quality_metrics" in writes
    assert "stock_theme_features" not in writes
