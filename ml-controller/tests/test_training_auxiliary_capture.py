import hashlib,io,json
from copy import deepcopy
import polars as pl
import pytest
from services.training_auxiliary_capture import FIELDS,load_training_auxiliary_capture
from test_training_market_cap_capture import setup

def attach(bucket,price):
    root=price["capture_manifest_path"].rsplit("/daily_price_full_vintage/",1)[0]+"/training_auxiliary_full_vintage"
    manifest={"schema_version":"finlab-training-auxiliary-single-capture-v1","capture_id":price["capture_id"],"end_date":"2026-09-29","fields":{}}
    for field in FIELDS:
        f=pl.DataFrame({"date":["2026-09-28","2026-09-29"],"3004":[10.,None]})
        b=io.BytesIO();f.write_parquet(b);raw=b.getvalue();bucket.data[root+"/"+field+".parquet"]=raw
        manifest["fields"][field]={"sha256":hashlib.sha256(raw).hexdigest(),"rows":2,"columns":["3004"],"availability":"vendor_date_index"}
    raw=json.dumps(manifest).encode();bucket.data[root+"/manifest.json"]=raw
    return {"schema_version":"training-auxiliary-capture-binding-v1","capture_id":price["capture_id"],"capture_manifest_path":root+"/manifest.json","capture_manifest_sha256":hashlib.sha256(raw).hexdigest(),"fields":manifest["fields"]}

def run(bucket,prices,price):
    return load_training_auxiliary_capture(bucket,price_capture=price,stock_rows=[{"id":1,"symbol":"3004"}],prices_map=prices,
        prior_ts={1:{"2026-09-29":{"eps":999.,"short_ratio":999.,"market_cap_proxy":123.}}},
        prior_chips={"3004":[{"date":"2026-09-28","dealer_net":4.,"margin_balance":999.}]},run_date="2026-09-29")

def test_raw_null_zero_history_and_ratio():
    bucket,prices,price=setup();attach(bucket,price)
    rows,chips,proof=run(bucket,prices,price)
    assert rows[1]["2026-09-28"]["short_ratio"]==1.
    assert rows[1]["2026-09-29"]["eps"] is None and rows[1]["2026-09-29"]["short_ratio"] is None
    assert rows[1]["2026-09-29"]["market_cap_proxy"]==123.
    assert chips["3004"][0]["margin_balance"]==10. and chips["3004"][0]["dealer_net"]==4.
    assert set(proof["fields"])==set(FIELDS)

@pytest.mark.parametrize("fault",["missing","tamper","gap","identity"])
def test_rejects_auxiliary_source_faults(fault):
    bucket,prices,price=setup();proof=attach(bucket,price);path=proof["capture_manifest_path"];manifest=json.loads(bucket.data[path]);root=path.rsplit("/",1)[0]
    if fault=="missing":manifest["fields"].pop("eps")
    elif fault=="identity":manifest["capture_id"]="another"
    elif fault=="tamper":bucket.data[root+"/eps.parquet"]+=b"tamper"
    elif fault=="gap":
        f=pl.DataFrame({"date":["2026-09-28"],"3004":[10.]});b=io.BytesIO();f.write_parquet(b);raw=b.getvalue()
        bucket.data[root+"/margin_balance.parquet"]=raw;manifest["fields"]["margin_balance"].update(sha256=hashlib.sha256(raw).hexdigest(),rows=1)
    bucket.data[path]=json.dumps(manifest).encode()
    with pytest.raises(ValueError,match="root_auxiliary_"):run(bucket,prices,price)

def test_capture_tool_prefixed_revision_events_digest_is_accepted():
    # tools/finlab_v4_remote_backfill.file_sha256 writes "sha256:<hex>"; the 2026-11-05 R33
    # capture carries that form, and the loader rejected it as missing (11/7 sh5z6).
    # Lives here, not in T5: the PIT contract pins test_pit_revision_fixture.py by sha256.
    from services.training_auxiliary_capture import _mask_revised_quarters
    from test_pit_revision_fixture import _capture, _events, _values
    mask = {"sha256": "m" * 64, "cells": frozenset({("A", "2026-Q1"), ("A", "2025-Q3")})}
    bucket, capture = _capture(_events())
    proof = capture["meta"]["availability_proof"]
    bare = proof["events_sha256"]
    expected, _ = _mask_revised_quarters(bucket, _values(), capture, mask)
    proof["events_sha256"] = "sha256:" + bare
    out, info = _mask_revised_quarters(bucket, _values(), capture, mask)
    assert out.equals(expected) and info["masked_rows"] == 2 and info["events_sha256"] == bare
    # The prefix does not loosen the checks: a wrong digest or a non-hex body still fails closed.
    proof["events_sha256"] = "sha256:" + "f" * 64
    with pytest.raises(ValueError, match="root_auxiliary_revision_events_checksum_mismatch"):
        _mask_revised_quarters(bucket, _values(), capture, mask)
    for bad in ("sha256:" + "z" * 64, "sha256:"):
        proof["events_sha256"] = bad
        with pytest.raises(ValueError, match="root_auxiliary_revision_events_missing"):
            _mask_revised_quarters(bucket, _values(), capture, mask)


def test_pe_carry_in_cannot_outlive_a_later_valuation_observation():
    # 12/4 val_ep skew: a loss-making issuer has pe NULL (pb still published) for years. The
    # carry-in keeps each field's own last non-null value, so pe's predates pb's; the feature
    # join must read the later pb-only valuation row as pe not meaningful, not carry 2021's pe.
    import sys
    from datetime import date
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ml-service"))
    from app.feature_data_quality import join_available_history
    bucket,prices,price=setup();proof=attach(bucket,price);path=proof["capture_manifest_path"];manifest=json.loads(bucket.data[path]);root=path.rsplit("/",1)[0]
    frames={"pe":[8.,None,None,None],"pb":[1.,.9,.9,.9]}
    for field,values in frames.items():
        f=pl.DataFrame({"date":["2021-03-01","2025-12-31","2026-09-28","2026-09-29"],"3004":values})
        b=io.BytesIO();f.write_parquet(b);raw=b.getvalue();bucket.data[root+"/"+field+".parquet"]=raw
        manifest["fields"][field].update(sha256=hashlib.sha256(raw).hexdigest(),rows=4)
    bucket.data[path]=json.dumps(manifest).encode()
    rows,_,_=run(bucket,prices,price)
    assert rows[1]["2021-03-01"]["pe"]==8. and "pe" not in rows[1]["2025-12-31"]
    assert rows[1]["2026-09-28"]["pe"] is None and rows[1]["2026-09-28"]["pb"]==.9
    joined=join_available_history(pl.DataFrame({"date":[date(2026,9,28),date(2026,9,29)]}),rows[1])
    assert joined["pe"].to_list()==[0.,0.] and joined["pb"].to_list()==[.9,.9]
