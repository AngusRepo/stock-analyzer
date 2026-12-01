"""OOM-1106: lower controller prep memory without changing a single sent byte."""
import gzip
import hashlib
import copy
import json
import math
import pickle
import struct
from copy import deepcopy
from datetime import date

import polars as pl
import pytest

from services.pipeline_input_events import encoded
from services.prep_compact_rows import (CompactRows, CompactRowsMap, compact_mapping,
                                        materialize_prep_payload, rows_for_payload)
from services.training_price_capture import frame_json_sha256


def _bits(value):
    return struct.pack("<d", value)


def test_compact_rows_round_trip_is_exact():
    rows = [{"date": "2026-09-28", "close": 101.25, "nan": float("nan"), "neg_zero": -0.0, "tiny": 5e-324,
             "volume": 1000, "flag": True, "none": None, "big": 2 ** 70},
            {"z": 1.0, "a": [1, 2.5, None], "nested": {"k": "v"}}]
    out = CompactRows(rows).expand()
    assert out[1] == rows[1] and {k: v for k, v in out[0].items() if k != "nan"} == {
        k: v for k, v in rows[0].items() if k != "nan"}
    assert [list(r) for r in out] == [list(r) for r in rows]  # key order kept
    for key in ("close", "nan", "neg_zero", "tiny"):
        assert _bits(out[0][key]) == _bits(rows[0][key])
    assert type(out[0]["volume"]) is int and type(out[0]["flag"]) is bool and type(out[0]["big"]) is int
    assert CompactRows(rows).expand() is not CompactRows(rows).expand()


def test_compact_rows_keeps_types_marshal_cannot_hold():
    rows = [{"date": date(2026, 9, 28), "close": 1.5}]
    assert CompactRows(rows).expand() == rows


def test_unexpanded_rows_never_serialize_silently():
    packed = CompactRows([{"close": 1.0}])
    with pytest.raises(TypeError, match="compact_rows_not_expanded"):
        str(packed)
    with pytest.raises(TypeError, match="compact_rows_not_expanded"):
        encoded({"payloads": [{"prices": packed}]})  # encoded() uses default=str
    with pytest.raises(TypeError, match="compact_rows_not_expanded"):
        pickle.dumps(packed)


_REFUSALS = {
    "str": str,
    "format": lambda obj: f"{obj}",
    "percent_s": lambda obj: "%s" % (obj,),
    "encoded_default_str": lambda obj: encoded({"x": obj}),
    "json_default_str": lambda obj: json.dumps({"x": obj}, default=str),
    "pickle": pickle.dumps,
    "copy": copy.copy,
    "deepcopy": copy.deepcopy,
}


@pytest.mark.parametrize("how", sorted(_REFUSALS))
@pytest.mark.parametrize("make", ["rows", "map"])
def test_packed_objects_never_serialize_or_copy_silently(make, how):
    if make == "rows":
        obj = CompactRows([{"close": 1.0}])
    else:
        obj = CompactRowsMap()
        obj.put(1, [{"close": 1.0}])
    with pytest.raises(TypeError, match="compact_rows_not_expanded"):
        _REFUSALS[how](obj)
    assert "close" not in repr(obj)  # repr stays usable for tracebacks and holds no rows


@pytest.mark.parametrize("value", [[], {}, [{}], [{"close": 1.0}], {"d": {"eps": 1.0}}])
def test_compact_rows_truthiness_matches_expanded_value(value):
    assert bool(CompactRows(value)) is bool(value)


def test_compact_map_truthiness_follows_key_count():
    mapping = CompactRowsMap()
    assert not mapping
    mapping.put(1, [])
    assert mapping and len(mapping) == 1 and not mapping.packed(1) and mapping[1] == []


def test_compact_map_reads_are_fresh_copies_and_source_is_released():
    source = {1: [{"date": "d1", "close": 1.0}], 2: []}
    mapping = compact_mapping(source)
    assert source == {} and list(mapping) == [1, 2] and len(mapping) == 2 and 1 in mapping
    first = mapping.get(1)
    first[0]["close"] = 99.0
    assert mapping[1] == [{"date": "d1", "close": 1.0}]
    assert mapping.get(3, []) == [] and rows_for_payload(mapping, 3) == []
    assert rows_for_payload({1: "plain"}, 1) == "plain"
    assert dict(mapping.items()) == {1: [{"date": "d1", "close": 1.0}], 2: []}


def test_materialized_payload_encodes_to_the_same_bytes():
    stock = {"stock_id": 1, "symbol": "3004", "prices": [{"date": "d", "close": 1.1, "volume": 3}],
             "indicators": [{"date": "d", "ma5": None, "rsi14": 55.123456789}],
             "chips": [{"date": "d", "foreign_net": -2.0}], "sentiment_scores": [],
             "market_env": {"us_vix": 18.0}, "stock_meta": {"sector_encoded": 3}}
    plain = {"payloads": [stock], "per_stock_ts_map": {"1": {"d": {"eps": 1.5, "pe": None}}},
             "batch_index": 0, "shared_market_history": {"x": [1, 2]}}
    packed_stock = {**stock, **{k: CompactRows(stock[k]) for k in ("prices", "indicators", "chips")}}
    packed = {**plain, "payloads": [packed_stock], "per_stock_ts_map": {"1": CompactRows(plain["per_stock_ts_map"]["1"])}}
    raw = encoded(materialize_prep_payload(packed))
    assert raw == encoded(plain)
    assert gzip.compress(raw, mtime=0) == gzip.compress(encoded(plain), mtime=0)
    # Plain payloads pass through unchanged.
    assert encoded(materialize_prep_payload(plain)) == encoded(plain)


@pytest.mark.parametrize("rows,chunk", [(0, 3), (1, 3), (3, 3), (7, 3), (10, 1), (250, 64)])
def test_streamed_frame_json_hash_equals_whole_frame_hash(rows, chunk):
    frame = pl.DataFrame({"symbol": [f"{i:04d}" for i in range(rows)],
                          "date": ["2026-09-28"] * rows,
                          "close": [None if i % 5 == 0 else (math.nan if i % 7 == 0 else i / 3) for i in range(rows)],
                          "count": [i if i % 4 else None for i in range(rows)]},
                         schema={"symbol": pl.String, "date": pl.String, "close": pl.Float64, "count": pl.Int64})
    assert frame_json_sha256(frame, chunk_rows=chunk) == hashlib.sha256(frame.write_json().encode()).hexdigest()


def test_price_capture_packed_output_equals_plain_output():
    from test_training_price_capture import fixture, load_training_price_capture
    kwargs = dict(sequence_gcs_prefix="seq", stock_rows=[{"id": 1, "symbol": "3004"}], prices_lookback=100,
                  run_date="2026-09-29", prior_prices={1: [{"date": "2026-09-29"}]}, prior_indicators={})
    prices, indicators, proof = load_training_price_capture(fixture(), **kwargs)
    cprices, cindicators, cproof = load_training_price_capture(fixture(), compact=True, **kwargs)
    assert isinstance(cprices, CompactRowsMap) and isinstance(cindicators, CompactRowsMap)
    assert dict(cprices.items()) == prices and dict(cindicators.items()) == indicators and cproof == proof


def test_indicator_rebuild_packed_equals_plain(monkeypatch):
    from test_training_indicator_capture import bars
    prices = {sid: bars(40 + sid) for sid in range(1, 6)}
    plain, proof = rebuild_capture_indicators_with(prices, compact=False)
    packed_prices = CompactRowsMap()
    for sid, rows in prices.items():
        packed_prices.put(sid, rows)
    packed, packed_proof = rebuild_capture_indicators_with(packed_prices, compact=True)
    assert isinstance(packed, CompactRowsMap) and dict(packed.items()) == plain and packed_proof == proof


def rebuild_capture_indicators_with(prices, compact):
    from services.training_indicator_capture import rebuild_capture_indicators
    return rebuild_capture_indicators(prices, compact=compact)


def test_stage_updates_in_place_equal_copies():
    from services.training_price_capture import load_training_market_cap_capture
    from services.training_auxiliary_capture import load_training_auxiliary_capture
    from services.training_long_sources import bind_long_sources
    from test_training_market_cap_capture import setup
    from test_training_auxiliary_capture import attach
    from test_training_long_sources import attach_long
    bucket, prices, price = setup()
    attach(bucket, price)
    attach_long(bucket, price)
    stocks = [{"id": 1, "symbol": "3004"}]
    ts = {1: {"2026-09-27": {"market_cap_proxy": 9.0, "eps": 3.0, "short_ratio": 2.0},
              "2026-09-29": {"market_cap_proxy": 9.0, "pe": 4.0, "retail_pct": 1.0}}}
    chips = {"3004": [{"date": "2026-09-28", "dealer_net": 1.0, "margin_balance": 999.0, "broker_net_shares": 7.0}],
             "9999": [{"date": "2026-09-28", "short_balance": 5.0}]}

    def chain(in_place):
        dated, cap = load_training_market_cap_capture(bucket, price_capture=price, stock_rows=stocks,
                                                      prices_map=prices, prior_ts=deepcopy(ts), in_place=in_place)
        dated, chip_rows, aux = load_training_auxiliary_capture(bucket, price_capture=price, stock_rows=stocks,
            prices_map=prices, prior_ts=dated, prior_chips=deepcopy(chips), run_date="2026-09-29", in_place=in_place)
        dated, chip_rows, long = bind_long_sources(bucket, price_capture=price, stock_rows=stocks, prices_map=prices,
            prior_ts=dated, prior_chips=chip_rows, run_date="2026-09-29", historical_broker=True, in_place=in_place)
        return json.dumps([dated, chip_rows, cap, aux, long], sort_keys=True, default=str)

    assert chain(True) == chain(False)


def test_prep_snapshot_keeps_only_price_dates_and_still_reads_indicators(monkeypatch):
    from routers import retrain_trigger as rt
    from services import dataset_snapshots
    read = []

    def rows(name):
        read.append(name)
        return iter({
            "prices": [{"stock_id": 1, "date": "d1", "close": 10.0, "open": 9.0},
                       {"stock_id": 1, "date": "d2", "close": None},
                       {"stock_id": 1, "date": "d3", "close": 11.0}],
            "indicators": [{"stock_id": 1, "date": "d3", "ma5": 1.0}],
            "chips": [{"symbol": "T", "date": "d1", "foreign_net": 3}],
        }[name])

    monkeypatch.setattr(dataset_snapshots, "latest_dataset_snapshot", lambda **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(rt, "_snapshot_component_uris", lambda snapshot: {k: k for k in ("prices", "indicators", "chips")})
    monkeypatch.setattr(rt, "_read_gcs_parquet_rows", rows)
    full = rt._load_training_maps_from_snapshot(stock_ids=[1], symbols=["T"], prices_lookback=10)
    read.clear()
    prep = rt._load_training_maps_from_snapshot(stock_ids=[1], symbols=["T"], prices_lookback=10,
                                                capture_replaces_prices=True)
    assert "indicators" in read  # the component is still read (integrity check), just not expanded
    assert prep[0] == {1: [{"date": r["date"]} for r in full[0][1]]} == {1: [{"date": "d1"}, {"date": "d3"}]}
    assert prep[1] == {1: []} and full[1][1][0]["ma5"] == 1.0
    assert prep[2] == full[2] and prep[3:5] == full[3:5]


def test_in_place_default_leaves_inputs_untouched():
    from services.training_price_capture import load_training_market_cap_capture
    from test_training_market_cap_capture import setup
    bucket, prices, price = setup()
    prior = {1: {"2026-09-27": {"market_cap_proxy": 9.0, "eps": 3.0}}}
    before = deepcopy(prior)
    load_training_market_cap_capture(bucket, price_capture=price, stock_rows=[{"id": 1, "symbol": "3004"}],
                                     prices_map=prices, prior_ts=prior)
    assert prior == before
