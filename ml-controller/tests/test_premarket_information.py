from copy import deepcopy
import pytest
from services.premarket_information import build_information_delta

def record(key="sox", value=.01, observed="2026-10-01T05:00:00+08:00", version="v1"):
    return dict(source_key=key,version=version,session="2026-09-30-US",observed_at=observed,
                available_at=observed,payload={"return":value,"symbols":["2330","2303"]})

def base():
    return dict(signal_date="2026-10-01",available_at="2026-10-01T22:00:00+08:00",
                l3_snapshot_id="frozen-l3",sources=[record()])

def run(current, **kwargs):
    return build_information_delta(baseline=base(),current_records=current,
        cutoff="2026-10-02T07:00:00+08:00",trade_date="2026-10-02",**kwargs)

def test_changed_session_not_stock_loop():
    current=record(value=-.03,observed="2026-10-02T05:00:00+08:00")
    current["session"]="2026-10-01-US"
    result=run([current,current])
    assert len(result["changes"])==1
    assert result["changes"][0]["baseline"]["payload"]["return"]==.01
    assert result["changes"][0]["current"]["payload"]["return"]==-.03
    assert not result["scores_modified"] and not result["training_dispatched"]

def test_refresh_not_new_news():
    current=record(observed="2026-10-02T06:00:00+08:00")
    assert run([current])["changes"]==[]
    assert run([current])["unchanged"]==["sox"]

def test_future_and_naive_rejected():
    with pytest.raises(ValueError,match="future_information"):
        run([record(observed="2026-10-02T08:00:00+08:00")])
    with pytest.raises(ValueError,match="timezone_required"):
        run([record(observed="2026-10-02T06:00:00")])

def test_missing_and_stale_are_not_neutral():
    with pytest.raises(ValueError,match="required_sources_missing"):
        run([],required_sources=["sox"])
    assert run([])["missing"]==["sox"]
    with pytest.raises(ValueError,match="source_stale"):
        run([record()],max_age_seconds={"sox":3600})

def test_conflicting_duplicate_and_nan_rejected():
    with pytest.raises(ValueError,match="conflicting_source"):
        run([record(),record(value=.03)])
    with pytest.raises(ValueError):
        run([record(value=float("nan"))])

def test_baseline_not_mutated_and_deterministic():
    baseline=base(); saved=deepcopy(baseline)
    args=dict(baseline=baseline,current_records=[record()],cutoff="2026-10-02T07:00:00+08:00",trade_date="2026-10-02")
    assert build_information_delta(**args)==build_information_delta(**args)
    assert baseline==saved

def test_payload_is_detached_and_age_limit_must_be_finite():
    current=record(value=.02)
    result=run([current])
    current["payload"]["return"]=999
    assert result["changes"][0]["current"]["payload"]["return"]==.02
    with pytest.raises(ValueError,match="source_stale"):
        run([record()],max_age_seconds={"sox":float("nan")})
    with pytest.raises(ValueError,match="cutoff_trade_date_mismatch"):
        build_information_delta(baseline=base(),current_records=[],cutoff="2026-10-01T23:00:00+08:00",trade_date="2026-10-02")


def test_optional_sources_all_present_identical_to_required():
    """SPEC §G.9: when all 3 optional sources are valid and present, delta & checksum match required_sources byte-for-byte."""
    sources = ("us-leading", "news", "taifex-night")
    records = [
        record(key="us-leading", value=0.02, observed="2026-10-02T05:00:00+08:00"),
        record(key="news", value=0.0, observed="2026-10-02T06:30:00+08:00"),
        record(key="taifex-night", value=-0.01, observed="2026-10-02T05:00:00+08:00"),
    ]
    baseline = dict(signal_date="2026-10-01", available_at="2026-10-01T22:00:00+08:00",
                    l3_snapshot_id="frozen-l3", sources=[])
    req = build_information_delta(baseline=baseline, current_records=records,
        cutoff="2026-10-02T07:00:00+08:00", trade_date="2026-10-02",
        required_sources=sources, max_age_seconds={"us-leading": 96*3600, "news": 24*3600, "taifex-night": 96*3600})
    opt = build_information_delta(baseline=baseline, current_records=records,
        cutoff="2026-10-02T07:00:00+08:00", trade_date="2026-10-02",
        optional_sources=sources, max_age_seconds={"us-leading": 96*3600, "news": 24*3600, "taifex-night": 96*3600})
    assert opt == req
    assert "degraded_sources" not in opt


@pytest.mark.parametrize("absent_key", ["us-leading", "news", "taifex-night"])
def test_optional_sources_single_missing_and_all_missing_degrade_without_substitution(absent_key):
    """SPEC §G.3/G.4/G.9: missing optional sources are recorded in missing/degraded_sources without substituting prior data."""
    sources = ("us-leading", "news", "taifex-night")
    prior = [record(key=k, value=0.01, observed="2026-10-01T05:00:00+08:00") for k in sources]
    baseline = dict(signal_date="2026-10-01", available_at="2026-10-01T22:00:00+08:00",
                    l3_snapshot_id="frozen-l3", sources=prior)
    present = [record(key=k, value=0.02, observed="2026-10-02T05:00:00+08:00") for k in sources if k != absent_key]
    res = build_information_delta(baseline=baseline, current_records=present,
        cutoff="2026-10-02T08:05:00+08:00", trade_date="2026-10-02", optional_sources=sources)
    assert res["missing"] == [absent_key]
    assert res["degraded_sources"] == {absent_key: "missing"}
    assert absent_key not in res["source_age_seconds"]
    assert all(ch["source_key"] != absent_key for ch in res["changes"])
    assert absent_key not in res["unchanged"]

    # All 3 missing still produces a valid delta with zero substitutions.
    all_missing = build_information_delta(baseline=baseline, current_records=[],
        cutoff="2026-10-02T08:05:00+08:00", trade_date="2026-10-02", optional_sources=sources)
    assert all_missing["missing"] == sorted(sources)
    assert all_missing["degraded_sources"] == {k: "missing" for k in sources}
    assert all_missing["changes"] == [] and all_missing["unchanged"] == [] and all_missing["source_age_seconds"] == {}


def test_optional_sources_stale_regressed_malformed_future_never_substitute_old_data():
    """SPEC §G.3/G.9: stale, regressed, malformed/NaN, and future optional sources are dropped & recorded, never raising or substituting."""
    sources = ("us-leading", "news", "taifex-night")
    prior = [
        record(key="us-leading", value=0.01, observed="2026-10-01T20:00:00+08:00"),
        record(key="news", value=0.01, observed="2026-10-01T20:00:00+08:00"),
        record(key="taifex-night", value=0.01, observed="2026-10-01T20:00:00+08:00"),
    ]
    baseline = dict(signal_date="2026-10-01", available_at="2026-10-01T22:00:00+08:00",
                    l3_snapshot_id="frozen-l3", sources=prior)
    # 1) stale + regressed + malformed(NaN)
    stale_us = record(key="us-leading", value=0.05, observed="2026-09-25T05:00:00+08:00")
    regressed_news = record(key="news", value=0.05, observed="2026-10-01T18:00:00+08:00")
    nan_night = record(key="taifex-night", value=float("nan"), observed="2026-10-02T05:00:00+08:00")
    res = build_information_delta(
        baseline=baseline,
        current_records=[stale_us, regressed_news, nan_night],
        cutoff="2026-10-02T08:05:00+08:00",
        trade_date="2026-10-02",
        optional_sources=sources,
        max_age_seconds={"us-leading": 96 * 3600, "news": 24 * 3600, "taifex-night": 96 * 3600},
    )
    assert res["degraded_sources"] == {"news": "regressed", "taifex-night": "malformed", "us-leading": "stale"}
    assert res["missing"] == ["news", "taifex-night", "us-leading"]
    assert res["changes"] == [] and res["unchanged"] == [] and res["source_age_seconds"] == {}

    # 2) future optional + malformed contract optional
    future_us = record(key="us-leading", value=0.02, observed="2026-10-02T09:00:00+08:00")
    bad_night = {"source_key": "taifex-night", "version": None, "payload": None}
    good_news = record(key="news", value=0.03, observed="2026-10-02T07:30:00+08:00")
    res2 = build_information_delta(
        baseline=baseline,
        current_records=[future_us, bad_night, good_news],
        cutoff="2026-10-02T08:05:00+08:00",
        trade_date="2026-10-02",
        optional_sources=sources,
    )
    assert res2["degraded_sources"] == {"taifex-night": "malformed", "us-leading": "future"}
    assert res2["missing"] == ["taifex-night", "us-leading"]
    assert [c["source_key"] for c in res2["changes"]] == ["news"]

    # 3) Non-optional / required source STILL raises strictly (SPEC §G.5).
    with pytest.raises(ValueError, match="premarket_required_sources_missing:l3-required"):
        build_information_delta(
            baseline=baseline,
            current_records=[good_news],
            cutoff="2026-10-02T08:05:00+08:00",
            trade_date="2026-10-02",
            required_sources=("l3-required",),
            optional_sources=sources,
        )

