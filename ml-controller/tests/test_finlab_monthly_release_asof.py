"""HL1-1#B2: monthly revenue release entry (as-of index date, coverage and idempotency gates)."""
from __future__ import annotations

import ast
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import finlab_revenue_monthly_release as entry  # noqa: E402

rb = entry.rb
LISTED_FIELDS = {"當月營收": "revenue", "上月營收": "previous_month_revenue", "去年當月營收": "last_year_month_revenue",
                 "上月比較增減(%)": "mom", "去年同月增減(%)": "yoy", "當月累計營收": "cumulative_revenue",
                 "去年累計營收": "last_year_cumulative_revenue", "前期比較增減(%)": "previous_comparison_pct"}


def revenue_frame(rows: dict[str, int]) -> pd.DataFrame:
    """FinLab wide frame: one row per index date, `count` stocks with values (the rest NaN)."""
    stocks = [str(1000 + i) for i in range(max(rows.values(), default=0) or 1)]
    data = {stock: [float(i + 1) if i < count else float("nan") for count in rows.values()]
            for i, stock in enumerate(stocks)}
    return pd.DataFrame(data, index=pd.to_datetime(list(rows)))


class Harness:
    def __init__(self, monkeypatch, tmp_path, *, listed: dict[str, int], rotc: dict[str, int] | None = None,
                 generated_at: str = "2026-12-10T10:40:00+00:00", d1_rows=None, d1_error: Exception | None = None,
                 stub_apply: bool = True):
        self.tmp_path = tmp_path
        self.d1_queries: list[tuple[str, list]] = []
        self.apply_calls: list[dict] = []
        frames = {"monthly_revenue": revenue_frame(listed), "rotc_monthly_revenue": revenue_frame(rotc or listed)}

        def fake_get(key: str):
            dataset, _, _field = key.partition(":")
            if dataset not in frames:
                pytest.fail(f"unexpected FinLab key {key}")
            return frames[dataset].copy()

        def fake_d1(sql, params):
            self.d1_queries.append((sql, list(params)))
            if d1_error:
                raise d1_error
            return list(d1_rows or [])

        def fake_apply(manifest, **kwargs):
            self.apply_calls.append(kwargs)
            return {"status": "ready", "row_counts": {"canonical_revenue_monthly": 1}, "statement_count": 1,
                    "apply_result": {"total": 1, "success_count": 1, "error_count": 0, "changes_total": 1},
                    "materialized_datasets": ["canonical_revenue_monthly"], "blocked_datasets": [], "failed_datasets": []}

        monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SimpleNamespace(get=fake_get), login=lambda: None))
        monkeypatch.setattr(rb, "login_finlab_sdk", lambda login: None)
        monkeypatch.setattr(rb, "d1_counts", lambda start, keys=None: pytest.fail("the release never counts StockVision tables"))
        monkeypatch.setattr(rb, "utc_now", lambda: generated_at)
        monkeypatch.setattr(rb, "market_d1_query", fake_d1)
        if stub_apply:
            monkeypatch.setattr(rb, "materialize_canonical_plan_to_d1", fake_apply)
        monkeypatch.setenv("FINLAB_API_KEY", "test")
        monkeypatch.setenv("FINLAB_CONTROLLER_D1_QUERY_URL", "https://controller.invalid/finlab/backfill/d1/query")
        monkeypatch.setenv("FINLAB_CONTROLLER_TOKEN", "test")

    def run(self, end_date: str, *extra: str, source_start: str | None = None) -> tuple[int, dict]:
        previous_start, _ = entry.month_window(end_date)
        argv = ["--run-id", f"finlab-revenue-{end_date.replace('-', '')}-s1-d1", "--output-dir", str(self.tmp_path),
                "--apply-canonical-d1", "--lanes", "revenue,emerging_revenue_diversity",
                "--canonical-datasets", "canonical_revenue_monthly",
                "--source-start-date", source_start or previous_start, "--source-end-date", end_date, *extra]
        code = entry.main(argv)
        manifest = json.loads((self.tmp_path / argv[1] / "manifest.json").read_text())
        return code, manifest


NOV = {"2026-11-10": 100}
DEC_FULL = {"2026-11-10": 100, "2026-12-10": 100}
PREV_D1 = [{"revenue_month": "2026-11-10", "source": "finlab.monthly_revenue", "n": 100},
           {"revenue_month": "2026-11-10", "source": "finlab.rotc_monthly_revenue", "n": 100}]


def test_month_window_crosses_the_year():
    assert entry.month_window("2026-12-10") == ("2026-11-01", "2026-12-01")
    assert entry.month_window("2027-01-11") == ("2026-12-01", "2027-01-01")
    with pytest.raises(ValueError, match="source_end_date_invalid"):
        entry.month_window("2026-12-1")


def test_index_day_resolves_the_index_and_writes_only_that_date(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=PREV_D1)
    code, manifest = h.run("2026-12-10")
    release = manifest["monthly_release"]
    assert code == 0 and manifest["backfill_status"] == "ready"
    assert release["resolved_index"] == "2026-12-10" and release["previous_index"] == "2026-11-10"
    assert release["status"] == "materialized" and release["blocker"] is None
    assert [(c["start_date"], c["end_date"], c["datasets"], c["dry_run"]) for c in h.apply_calls] == [
        ("2026-12-10", "2026-12-10", ["canonical_revenue_monthly"], False)]
    # The run date's missing_target_date blocker of the shared tool is not carried over.
    assert manifest["source_key_blockers"] == []
    assert manifest["source_start_date"] == "2026-11-01" and manifest["source_end_date"] == "2026-12-10"
    assert h.d1_queries == [(entry.D1_GATE_SQL, ["2026-11-10", "2026-12-10"])]
    assert manifest["canonical_d1_apply"]["monthly_release"]["lanes"]["revenue"]["coverage"] == 1.0


def test_a_later_run_date_in_the_month_resolves_back_to_the_index(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=PREV_D1,
                generated_at="2026-12-11T10:40:00+00:00")
    code, manifest = h.run("2026-12-11")
    assert code == 0 and manifest["monthly_release"]["resolved_index"] == "2026-12-10"
    assert h.apply_calls[0]["start_date"] == h.apply_calls[0]["end_date"] == "2026-12-10"


@pytest.mark.parametrize("end_date", ["2026-12-09", "2026-12-01"], ids=["day_before_publication", "first_of_month"])
def test_before_publication_is_not_published_and_writes_nothing(monkeypatch, tmp_path, end_date):
    # The previous month's 11-10 row is in the fetch window but never counts as this month's release.
    h = Harness(monkeypatch, tmp_path, listed=NOV, d1_rows=PREV_D1, generated_at=f"{end_date}T10:40:00+00:00")
    code, manifest = h.run(end_date)
    release = manifest["monthly_release"]
    assert code == 2 and manifest["backfill_status"] == "partial_failed"
    assert release["blocker"] == entry.BLOCKER_NOT_PUBLISHED and release["resolved_index"] is None
    assert release["unpublished_lanes"] == ["emerging_revenue_diversity", "revenue"]
    assert h.apply_calls == [] and h.d1_queries == []
    canonical = manifest["canonical_d1_apply"]
    assert canonical["status"] == "materializer_blocked" and canonical["statement_count"] == 0
    assert canonical["per_dataset"]["canonical_revenue_monthly"]["reason"] == entry.BLOCKER_NOT_PUBLISHED


def test_index_on_the_window_edges_counts(monkeypatch, tmp_path):
    # 1st of the month and the run date itself are inside [month_start, end_date].
    h = Harness(monkeypatch, tmp_path, listed={"2026-11-10": 100, "2026-12-01": 100}, d1_rows=PREV_D1,
                generated_at="2026-12-01T10:40:00+00:00")
    code, manifest = h.run("2026-12-01")
    assert code == 0 and manifest["monthly_release"]["resolved_index"] == "2026-12-01"


def test_january_resolves_against_the_december_baseline(monkeypatch, tmp_path):
    rows = [{"revenue_month": "2026-12-10", "source": source, "n": 100}
            for source in ("finlab.monthly_revenue", "finlab.rotc_monthly_revenue")]
    h = Harness(monkeypatch, tmp_path, listed={"2026-12-10": 100, "2027-01-11": 99}, d1_rows=rows,
                generated_at="2027-01-11T10:40:00+00:00")
    code, manifest = h.run("2027-01-11")
    release = manifest["monthly_release"]
    assert code == 0 and (release["resolved_index"], release["previous_index"]) == ("2027-01-11", "2026-12-10")
    assert release["window"] == {"previous_month_start": "2026-12-01", "month_start": "2027-01-01", "end_date": "2027-01-11"}


def test_typhoon_shifted_index_needs_no_holiday_calendar(monkeypatch, tmp_path):
    # 2026-07-10 was a typhoon closure: FinLab indexed June revenue 07-13. The data decides, not the calendar.
    rows = [{"revenue_month": "2026-06-10", "source": source, "n": 100}
            for source in ("finlab.monthly_revenue", "finlab.rotc_monthly_revenue")]
    h = Harness(monkeypatch, tmp_path, listed={"2026-06-10": 100, "2026-07-13": 100}, d1_rows=rows,
                generated_at="2026-07-13T10:40:00+00:00")
    code, manifest = h.run("2026-07-13")
    assert code == 0 and manifest["monthly_release"]["resolved_index"] == "2026-07-13"


def test_lanes_on_different_dates_block_as_mismatch(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, rotc={"2026-11-10": 100, "2026-12-11": 100}, d1_rows=PREV_D1,
                generated_at="2026-12-11T10:40:00+00:00")
    code, manifest = h.run("2026-12-11")
    assert code == 2 and manifest["monthly_release"]["blocker"] == entry.BLOCKER_INDEX_MISMATCH
    assert h.apply_calls == []


def test_one_lane_late_waits_as_not_published(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, rotc=NOV, d1_rows=PREV_D1)
    code, manifest = h.run("2026-12-10")
    release = manifest["monthly_release"]
    assert code == 2 and release["blocker"] == entry.BLOCKER_NOT_PUBLISHED
    assert release["unpublished_lanes"] == ["emerging_revenue_diversity"]


def test_missing_previous_index_blocks_because_coverage_is_unknown(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed={"2026-12-10": 100}, d1_rows=PREV_D1)
    code, manifest = h.run("2026-12-10")
    assert code == 2 and manifest["monthly_release"]["blocker"] == entry.BLOCKER_PREVIOUS_MISSING


@pytest.mark.parametrize("current, blocked", [(97, False), (96, True)], ids=["0.97_passes", "0.96_blocks"])
def test_coverage_gate_boundary(monkeypatch, tmp_path, current, blocked):
    h = Harness(monkeypatch, tmp_path, listed={"2026-11-10": 100, "2026-12-10": current}, rotc=DEC_FULL, d1_rows=PREV_D1)
    code, manifest = h.run("2026-12-10")
    release = manifest["monthly_release"]
    assert release["lanes"]["revenue"]["rows"] == current and release["lanes"]["revenue"]["previous_rows"] == 100
    if blocked:
        assert code == 2 and release["blocker"] == entry.BLOCKER_COVERAGE_LOW
        assert release["low_coverage_lanes"] == ["revenue"] and h.apply_calls == [] and h.d1_queries == []
    else:
        assert code == 0 and release["blocker"] is None and len(h.apply_calls) == 1


def test_meets_coverage_is_exact_at_the_boundary():
    assert entry.meets_coverage(1930, 1989) is True    # 97.03%
    assert entry.meets_coverage(1929, 1989) is False   # 96.98%
    assert entry.meets_coverage(97, 100) is True and entry.meets_coverage(96, 100) is False


def test_already_materialized_month_is_never_rewritten(monkeypatch, tmp_path):
    # Every row FinLab has for the index date is in D1 (more is fine: a stock FinLab later drops).
    rows = PREV_D1 + [{"revenue_month": "2026-12-10", "source": "finlab.monthly_revenue", "n": 100},
                      {"revenue_month": "2026-12-10", "source": "finlab.rotc_monthly_revenue", "n": 101}]
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=rows)
    code, manifest = h.run("2026-12-10")
    release = manifest["monthly_release"]
    assert code == 2 and release["blocker"] == entry.BLOCKER_ALREADY_MATERIALIZED and h.apply_calls == []
    assert release["lanes"]["revenue"]["d1_rows"] == 100 and release["lanes"]["revenue"]["d1_previous_rows"] == 100


def test_partial_d1_write_above_coverage_threshold_is_still_completed(monkeypatch, tmp_path):
    # An apply that failed on its last chunk can leave >= 97% of the previous month; the missing rows are
    # written on the next run instead of being left out for good.
    rows = PREV_D1 + [{"revenue_month": "2026-12-10", "source": "finlab.monthly_revenue", "n": 100},
                      {"revenue_month": "2026-12-10", "source": "finlab.rotc_monthly_revenue", "n": 99}]
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=rows)
    code, manifest = h.run("2026-12-10")
    release = manifest["monthly_release"]
    assert code == 0 and release["blocker"] is None and len(h.apply_calls) == 1
    assert release["lanes"]["emerging_revenue_diversity"]["d1_rows"] == 99


def test_partial_d1_write_below_threshold_may_be_completed(monkeypatch, tmp_path):
    rows = PREV_D1 + [{"revenue_month": "2026-12-10", "source": "finlab.monthly_revenue", "n": 50}]
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=rows)
    code, manifest = h.run("2026-12-10")
    assert code == 0 and manifest["monthly_release"]["blocker"] is None and len(h.apply_calls) == 1


def test_canonical_dry_run_reports_already_materialized_as_a_warning(monkeypatch, tmp_path):
    rows = PREV_D1 + [{"revenue_month": "2026-12-10", "source": s, "n": 100}
                      for s in ("finlab.monthly_revenue", "finlab.rotc_monthly_revenue")]
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=rows)
    code, manifest = h.run("2026-12-10", "--canonical-dry-run")
    release = manifest["monthly_release"]
    assert code == 0 and release["blocker"] is None and release["status"] == "dry_run_ready"
    assert release["warnings"] == [entry.BLOCKER_ALREADY_MATERIALIZED]
    assert h.apply_calls[0]["dry_run"] is True


def test_unreadable_d1_gate_fails_closed(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_error=RuntimeError("proxy 503"))
    code, manifest = h.run("2026-12-10")
    assert code == 2 and manifest["monthly_release"]["blocker"] == entry.BLOCKER_D1_GATE_UNAVAILABLE
    assert h.apply_calls == []


def test_utc_as_of_before_the_index_blocks_a_write_and_warns_in_a_dry_run(monkeypatch, tmp_path):
    # TW 2026-12-10 07:00 is UTC 12-09: build_revenue_rows would stamp as_of_date 12-09 on 12-10 rows.
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=PREV_D1, generated_at="2026-12-09T23:00:00+00:00")
    code, manifest = h.run("2026-12-10")
    assert code == 2 and manifest["monthly_release"]["blocker"] == entry.BLOCKER_AS_OF_BEFORE_INDEX
    assert h.apply_calls == [] and h.d1_queries == []
    h2 = Harness(monkeypatch, tmp_path / "dry", listed=DEC_FULL, d1_rows=PREV_D1, generated_at="2026-12-09T23:00:00+00:00")
    code, manifest = h2.run("2026-12-10", "--canonical-dry-run")
    assert code == 0 and manifest["monthly_release"]["warnings"] == [entry.BLOCKER_AS_OF_BEFORE_INDEX]


@pytest.mark.parametrize("extra, error", [
    (["--write-d1"], "refused_options:write_d1"),
    (["--daily-refresh"], "refused_options:daily_refresh"),
    (["--canonical-start-date", "2026-12-10"], "refused_options:canonical_start_date"),
    (["--canonical-end-date", "2026-12-10"], "refused_options:canonical_end_date"),
    (["--key-scope-json", "{}"], "refused_options:key_scope_json"),
    (["--lanes", "revenue"], "lanes_must_be"),
    (["--lanes", "revenue,emerging_revenue_diversity,daily_price"], "lanes_must_be"),
    (["--canonical-datasets", "canonical_revenue_monthly,canonical_market_daily"], "datasets_must_be"),
])
def test_other_argv_fails_closed_before_any_fetch(monkeypatch, tmp_path, extra, error):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL)
    monkeypatch.setattr(rb, "materialize_specs", lambda **_: pytest.fail("no fetch after a refused argv"))
    with pytest.raises(ValueError, match=error):
        h.run("2026-12-10", *extra)


def test_source_start_must_be_the_previous_month(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL)
    with pytest.raises(ValueError, match="source_start_must_be:2026-11-01"):
        h.run("2026-12-10", source_start="2026-12-01")


def test_apply_canonical_flag_is_required(monkeypatch, tmp_path):
    Harness(monkeypatch, tmp_path, listed=DEC_FULL)
    with pytest.raises(ValueError, match="requires_apply_canonical_d1"):
        entry.main(["--run-id", "r", "--output-dir", str(tmp_path), "--source-start-date", "2026-11-01",
                    "--source-end-date", "2026-12-10"])


def test_fetch_failure_blocker_is_kept(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, d1_rows=PREV_D1)
    real = rb.materialize_specs

    def with_quota_blocker(**kwargs):
        summaries, diffs, reports, blockers = real(**kwargs)
        return summaries, diffs, reports, blockers + [{"lane": "revenue", "reason": "required_wide_field_incomplete",
                                                       "errors": ["revenue=missing"]}]

    monkeypatch.setattr(rb, "materialize_specs", with_quota_blocker)
    code, manifest = h.run("2026-12-10")
    assert code == 2 and h.apply_calls == []
    assert manifest["source_key_blockers"] == [{"lane": "revenue", "reason": "required_wide_field_incomplete",
                                                "errors": ["revenue=missing"]}]
    assert manifest["canonical_d1_apply"]["per_dataset"]["canonical_revenue_monthly"]["reason"] == "source_key_blockers"


def test_real_canonical_dry_run_materializes_only_the_index_date(monkeypatch, tmp_path):
    h = Harness(monkeypatch, tmp_path, listed=DEC_FULL, rotc={"2026-11-10": 40, "2026-12-10": 39}, d1_rows=PREV_D1[:1] + [
        {"revenue_month": "2026-11-10", "source": "finlab.rotc_monthly_revenue", "n": 40}], stub_apply=False)
    code, manifest = h.run("2026-12-10", "--canonical-dry-run")
    canonical = manifest["canonical_d1_apply"]
    assert code == 0 and canonical["status"] == "ready" and canonical["start_date"] == canonical["end_date"] == "2026-12-10"
    # 100 listed + 39 ROTC rows of 12-10 only; the November rows used as the baseline are not written.
    assert canonical["row_counts"]["canonical_revenue_monthly"] == 139
    assert canonical["apply_result"]["success_count"] == 0 and canonical["apply_result"]["dry_run"] is True


# ---- the capture, daily and archive paths stay untouched ----

def _function_source(path: Path, name: str) -> str:
    source = path.read_text(encoding="utf-8")
    node = next(n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.FunctionDef) and n.name == name)
    return ast.get_source_segment(source, node) or ""


def test_training_capture_never_reaches_the_release_entry():
    modal_app = ROOT / "ml-service" / "modal_app.py"
    capture = _function_source(modal_app, "finlab_v4_training_capture")
    assert "finlab_v4_remote_backfill.main()" in capture
    assert "monthly_release" not in capture and "finlab_revenue_monthly_release" not in capture
    capture_argv = (ROOT / "ml-service" / "app" / "finlab_training_capture.py").read_text(encoding="utf-8")
    assert "monthly_release" not in capture_argv
    tool = (ROOT / "tools" / "finlab_v4_remote_backfill.py").read_text(encoding="utf-8")
    assert "monthly_release_asof" not in tool and "finlab_revenue_monthly_release" not in tool


def test_modal_backfill_selects_the_release_entry_only_on_the_payload_flag():
    backfill = _function_source(ROOT / "ml-service" / "modal_app.py", "finlab_v4_backfill")
    branch = backfill[backfill.index('if payload.get("monthly_release_asof") is True:'):backfill.index("output = stdout.getvalue()")]
    release, daily = branch.split("else:", 1)
    assert "from tools import finlab_revenue_monthly_release" in release
    assert "exit_code = finlab_revenue_monthly_release.main()" in release
    assert "exit_code = finlab_v4_remote_backfill.main()" in daily and "monthly_release" not in daily
    assert backfill.count("finlab_revenue_monthly_release") == 2, "imported and run only under the flag"
    # Both entries run after the GCS preflight.
    assert backfill.index("verify_capture_upload(") < backfill.index('if payload.get("monthly_release_asof") is True:')


def test_controller_forwards_the_flag_only_when_set(monkeypatch):
    from routers.finlab import FinLabBackfillRunRequest, build_finlab_backfill_modal_payload

    for name in ("STOCKVISION_WORKER_URL", "STOCKVISION_AUTH_TOKEN", "CF_D1_MARKET_DB_ID", "CF_D1_CORE_DB_ID", "MULTI_D1_ACTIVE_DOMAINS"):
        monkeypatch.delenv(name, raising=False)
    release = build_finlab_backfill_modal_payload(FinLabBackfillRunRequest(
        run_id="finlab-revenue-20261210-s1-d1", run_date="2026-12-10", write_d1=False, monthly_release_asof=True,
        capture_deadline_seconds=1500, lanes="revenue,emerging_revenue_diversity",
        canonical_datasets="canonical_revenue_monthly", callback_task="finlab-revenue-monthly",
        source_start_date="2026-11-01", source_end_date="2026-12-10"))
    assert release["monthly_release_asof"] is True and release["capture_deadline_seconds"] == 1500
    assert release["write_d1"] is False and release["callback_task"] == "finlab-revenue-monthly"
    daily = build_finlab_backfill_modal_payload(FinLabBackfillRunRequest(run_id="finlab-v4-daily-20261210-1"))
    # The daily/archive payload keeps exactly its previous keys.
    assert "monthly_release_asof" not in daily and "capture_deadline_seconds" not in daily



def test_release_entry_parses_every_flag_the_modal_backfill_argv_can_carry():
    """Modal builds one argv for both entries; an unknown flag would be an argparse exit in production."""
    import re

    backfill = _function_source(ROOT / "ml-service" / "modal_app.py", "finlab_v4_backfill")
    argv_block = backfill[backfill.index("argv = ["):backfill.index("old_argv = sys.argv")]
    flags = set(re.findall(r'"(--[a-z0-9-]+)"', argv_block))
    assert {"--write-d1", "--apply-canonical-d1", "--source-end-date", "--canonical-dry-run"} <= flags
    known = {option for action in entry.build_parser()._actions for option in action.option_strings}
    assert flags <= known, sorted(flags - known)
    # What the Worker sends for a release (write_d1=false, apply on, no canonical dates) parses and validates.
    args = entry.build_parser().parse_args([
        "--years", "3", "--run-id", "finlab-revenue-20261210-s1-d1", "--output-dir", "/tmp/x",
        "--gcs-prefix", "finlab/v4/backfill", "--canonical-window-days", "7", "--canonical-d1-chunk-size", "250",
        "--gcs-bucket", "b", "--apply-canonical-d1", "--source-start-date", "2026-11-01",
        "--source-end-date", "2026-12-10", "--canonical-datasets", "canonical_revenue_monthly",
        "--lanes", "revenue,emerging_revenue_diversity"])
    assert entry.validate_args(args) == {"previous_month_start": "2026-11-01", "month_start": "2026-12-01",
                                         "end_date": "2026-12-10"}
