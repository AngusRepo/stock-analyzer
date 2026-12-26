import copy
import hashlib
import json
from pathlib import Path

import pytest
from services import training_price_venue_scope as scope
from test_training_price_venue_scope import scope_fixture


def daily_manifest():
    return {"schema_version":"finlab-adjusted-price-single-capture-v1",
            "capture_id":"daily-20261012", "end_date":"2026-10-12",
            "checksums":{"close":"a"*64,"adj_close":"b"*64}}


def test_registry_is_exact_reviewed_announcements_bound_to_each_capture():
    m=daily_manifest(); before=copy.deepcopy(m)
    entries,sha=scope.resolve_scope(m)
    assert set(entries)=={"7855","7814","7825","6947","7689","2237"}
    assert entries["7855"]["listed_from"]=="2026-08-11"
    assert m==before  # Existing immutable manifest is never patched.
    for key,value in (("capture_id","next"),("end_date","2026-10-13"),("checksums",{"close":"c"*64})):
        changed={**m,key:value}
        assert scope.resolve_scope(changed)[1]!=sha
    assert scope.resolve_scope({**m,"end_date":"2026-10-08"})==({},None)


def test_registry_cannot_hide_post_listing_loss_or_wrong_market():
    entry=scope.resolve_scope(daily_manifest())[0]["7855"]
    old=[{"date":"2026-08-10"},{"date":"2026-08-11"},{"date":"2026-08-12"}]
    rows=old[1:]
    count,proof=scope.compare_prior_scope(entry,symbol="7855",market="TWSE",previous=old,rows=rows)
    assert count==2 and proof["pre_listing_rows_excluded_from_comparison"]==1
    with pytest.raises(ValueError,match="lost_post_listing"):
        scope.compare_prior_scope(entry,symbol="7855",market="TWSE",previous=old,rows=rows[:1])
    with pytest.raises(ValueError,match="owner_mismatch"):
        scope.compare_prior_scope(entry,symbol="7855",market="OTC",previous=old,rows=rows)


def test_producer_seals_same_scope_as_existing_daily_reader(tmp_path):
    m=daily_manifest();path=tmp_path/"raw/daily_price_full_vintage/manifest.json"
    path.parent.mkdir(parents=True);path.write_text(json.dumps(m))
    expected=scope.resolve_scope(m)
    scope.seal_daily_scope(tmp_path)
    raw=path.read_bytes();sealed=json.loads(raw)
    assert sealed["checksums"]==m["checksums"]
    assert scope.scope_from_manifest(sealed)==expected
    scope.seal_daily_scope(tmp_path)
    assert path.read_bytes()==raw


def test_corrupt_sealed_scope_does_not_fall_back_to_registry():
    _,m,s,_=scope_fixture()
    m["prior_venue_scope_sha256"]="0"*64
    with pytest.raises(ValueError,match="manifest_mismatch"):scope.resolve_scope(m)


def test_registry_checksum_mismatch_rejected(monkeypatch):
    monkeypatch.setattr(scope,"REGISTRY_SHA256","0"*64)
    with pytest.raises(ValueError,match="registry_checksum"):scope.resolve_scope(daily_manifest())


def test_explicit_scope_is_not_replaced():
    _,m,s,_=scope_fixture()
    assert scope.resolve_scope(m)==scope.scope_from_manifest(m)


def test_actual_daily_materializer_automatically_seals_registry(monkeypatch,tmp_path):
    import pandas as pd
    import services.finlab_sealed_raw as sealed
    from test_finlab_remote_backfill_tool_contract import _load_tool_module
    tool=_load_tool_module()
    source=pd.DataFrame({str(s):[100.,101.] for s in range(3000,3100)},index=pd.to_datetime(['2026-10-08','2026-10-12']))
    class Source:
        binding={'test_only':'synthetic daily source; no SDK or cloud calls'}
        def __init__(self,*a,**kw):pass
        def get(self,key):return source.copy()
    monkeypatch.setattr(sealed,'SealedDailySource',Source)
    monkeypatch.setattr(tool,'d1_counts',lambda start,keys=None:{})
    monkeypatch.setattr(tool,'start_date_for_years',lambda years:'2026-09-01')
    monkeypatch.setattr(tool,'write_official_training_calendar',lambda **kw:None)
    monkeypatch.setattr(tool,'write_training_breadth_capture',lambda **kw:None)
    monkeypatch.setattr(tool.time,'sleep',lambda seconds:None)
    run=tmp_path/'daily'
    tool.materialize_specs(years=4,run_dir=run,lanes=['daily_price'],source_start_date='2026-10-08',source_end_date='2026-10-12',
        sealed_raw_root='synthetic',sealed_raw_receipt_sha256='a'*64,daily_refresh=True)
    m=json.loads((run/'raw/daily_price_full_vintage/manifest.json').read_bytes())
    entries,sha=scope.scope_from_manifest(m)
    assert '7855' in entries and sha
    assert m['prior_venue_scope']['capture_id']=='daily'
    assert m['prior_venue_scope']['price_checksums']==m['checksums']


def test_supplement_binds_only_captures_ending_on_or_after_it():
    m=daily_manifest()
    assert set(scope.resolve_scope(m)[0])=={"7855","7814","7825","6947","7689","2237"}
    later={**m,"capture_id":"daily-20261123","end_date":"2026-11-23"}
    entries,_=scope.resolve_scope(later)
    assert {"6467","2249","6898","6938","7848"}<=set(entries) and len(entries)==19
    assert "7848" not in scope.resolve_scope({**later,"end_date":"2026-11-13"})[0]  # before its own listing


def test_supplement_extends_sealed_scope_without_touching_older_captures(tmp_path):
    m={**daily_manifest(),"capture_id":"daily-20261120","end_date":"2026-11-20"}
    path=tmp_path/"raw/daily_price_full_vintage/manifest.json";path.parent.mkdir(parents=True)
    registry=scope._registry()
    sealed={"schema":"price-prior-venue-scope-v1","capture_id":m["capture_id"],"end_date":m["end_date"],
            "price_checksums":m["checksums"],"entries":registry["entries"]}
    older={**m,"prior_venue_scope":sealed,"prior_venue_scope_sha256":scope.digest(sealed)}
    assert scope.resolve_scope(older)[1]==scope.digest(sealed)  # supplement effective 11/23
    tonight={**older,"end_date":"2026-11-23","prior_venue_scope":{**sealed,"end_date":"2026-11-23"}}
    tonight["prior_venue_scope_sha256"]=scope.digest(tonight["prior_venue_scope"])
    entries,sha=scope.resolve_scope(tonight)
    assert len(entries)==19 and sha!=tonight["prior_venue_scope_sha256"]
    assert scope.resolve_scope(tonight)==(entries,sha)  # deterministic for the preflight re-check


def test_supplement_conflicting_with_sealed_entry_rejected():
    registry=scope._registry();sup=copy.deepcopy(registry["supplements"][0]["entries"][0])
    sup["evidence"]["url"]+="&copy=sealed"  # still valid evidence, but not the reviewed entry
    m={**daily_manifest(),"capture_id":"daily-20261123","end_date":"2026-11-23"}
    sealed={"schema":"price-prior-venue-scope-v1","capture_id":m["capture_id"],"end_date":m["end_date"],
            "price_checksums":m["checksums"],"entries":[sup]}
    m={**m,"prior_venue_scope":sealed,"prior_venue_scope_sha256":scope.digest(sealed)}
    with pytest.raises(ValueError,match="supplement_conflicts"):scope.resolve_scope(m)


def test_listing_on_market_holiday_opens_on_next_session():
    entries,_=scope.resolve_scope({**daily_manifest(),"capture_id":"daily-20261123","end_date":"2026-11-23"})
    entry=entries["6938"];assert entry["listed_from"]=="2026-10-23"
    sessions={"2026-10-22","2026-10-27","2026-10-28"}  # 10/23 typhoon, 10/26 make-up holiday
    old=[{"date":"2026-10-01"},{"date":"2026-10-27"},{"date":"2026-10-28"}]
    rows=[{"date":"2026-10-27"},{"date":"2026-10-28"}]
    count,_=scope.compare_prior_scope(entry,symbol="6938",market="OTC",previous=old,rows=rows,sessions=sessions)
    assert count==2
    with pytest.raises(ValueError,match="bar_dates_invalid"):  # a gap after the first session stays a loss
        scope.compare_prior_scope(entry,symbol="6938",market="OTC",previous=old,rows=rows[1:],sessions=sessions)
    with pytest.raises(ValueError,match="bar_dates_invalid"):  # no calendar keeps the exact-date rule
        scope.compare_prior_scope(entry,symbol="6938",market="OTC",previous=old,rows=rows)


def test_otc_bulletin_with_ascii_colon_is_accepted():
    entries,_=scope.resolve_scope({**daily_manifest(),"capture_id":"daily-20261123","end_date":"2026-11-23"})
    assert "上櫃股票開始買賣日期:115年10月22日" in json.loads(entries["2249"]["evidence"]["raw_utf8"])["data"]["content"]


EXPECTED_9_LISTINGS = {
    "8058": ("TWSE", "2026-12-17"),
    "7843": ("TWSE", "2026-12-18"),
    "7861": ("TWSE", "2026-12-18"),
    "7901": ("TWSE", "2026-12-18"),
    "7869": ("OTC", "2026-11-26"),
    "7889": ("OTC", "2026-12-01"),
    "4565": ("OTC", "2026-12-18"),
    "7801": ("OTC", "2026-12-18"),
    "7872": ("OTC", "2026-12-18"),
}


def test_old_registry_entries_and_prior_capture_scope_shas_are_unchanged():
    reg = scope._registry()
    assert scope.digest(reg["entries"]) == "d83f186845f9353b2a6b715f6adc7c4df3a4468da097c3f4afc98454d333b58a"
    assert scope.digest(reg["supplements"][0]) == "ac36992f4735ac3f92f1ba807832769de42447c3bb4e2acd8fa0b617a86c754a"
    for cid, end_date, expected_count, expected_sha in (
        ("daily-20261012", "2026-10-12", 6, "aafc0a6f9461d68e43581fa9a8eb1c7c9b28122f72cfd34b4318b0260819375b"),
        ("daily-20261123", "2026-11-23", 19, "60c894214f799c489bbf2a27ab950b3e7fab6e5197e30626a485bd5044990191"),
        ("daily-20261229", "2026-12-29", 19, "a6397134530a185e7aaaf08b35b1140d38d2fd45cca9f60a07f106e21c1ff8fd"),
    ):
        m = {**daily_manifest(), "capture_id": cid, "end_date": end_date}
        entries, sha = scope.resolve_scope(m)
        assert len(entries) == expected_count
        assert sha == expected_sha
        assert set(EXPECTED_9_LISTINGS).isdisjoint(entries)


def test_20261230_supplement_registers_all_9_finlab_listings():
    m = {**daily_manifest(), "capture_id": "daily-20261230", "end_date": "2026-12-30"}
    entries, sha = scope.resolve_scope(m)
    assert len(entries) == 28 and sha
    for sym, (market, listed_from) in EXPECTED_9_LISTINGS.items():
        e = entries[sym]
        assert e["market"] == market
        assert e["listed_from"] == listed_from
        assert e["evidence"]["schema"] == scope.FINLAB_EVIDENCE_SCHEMA
        assert e["evidence"]["first_price_date"] == listed_from
        assert e["evidence"]["listing_date"] == listed_from
        assert "raw_utf8" not in e["evidence"]
    # Standalone registered_venue_entries() exposes all 28 verified entries.
    assert set(scope.registered_venue_entries()) == set(entries)


def test_synthetic_capture_with_9_newly_listed_symbols_runs_prep_without_stopping():
    import io
    from datetime import date, timedelta
    import polars as pl
    from services.price_history_contract import MIN_PRICE_ROWS
    from services.training_price_capture import PRICE_FIELDS, load_training_price_capture

    # Build trading weekdays from 2026-09-15 through 2026-12-30 (skipping 2026-12-25 holiday) -> >70 sessions.
    sessions = []
    cur = date(2026, 9, 15)
    while cur <= date(2026, 12, 30):
        if cur.weekday() < 5 and cur != date(2026, 12, 25):
            sessions.append(cur.isoformat())
        cur += timedelta(days=1)
    assert len(sessions) >= 70

    established = [("2330", "TWSE"), ("2317", "TWSE")]
    all_stocks = [
        *[{"id": i + 1, "symbol": sym, "market": mkt} for i, (sym, mkt) in enumerate(established)],
        *[{"id": 100 + i, "symbol": sym, "market": mkt}
          for i, (sym, (mkt, _)) in enumerate(sorted(EXPECTED_9_LISTINGS.items()))],
    ]

    def _build_bucket(end_date: str):
        day_slice = [d for d in sessions if d <= end_date]
        blobs = {}
        checksums = {}
        for field in PRICE_FIELDS:
            cols = {"date": day_slice}
            for row in all_stocks:
                sym = row["symbol"]
                if sym in EXPECTED_9_LISTINGS:
                    listed_from = EXPECTED_9_LISTINGS[sym][1]
                    cols[sym] = [
                        (100000.0 if field in ("volume", "value") else 50.0) if d >= listed_from else None
                        for d in day_slice
                    ]
                else:
                    cols[sym] = [100000.0 if field in ("volume", "value") else 100.0 + idx * 0.1
                                 for idx, _ in enumerate(day_slice)]
            buf = io.BytesIO()
            pl.DataFrame(cols).write_parquet(buf)
            raw = buf.getvalue()
            blobs[f"capture/raw/daily_price_full_vintage/{field}.parquet"] = raw
            checksums[field] = hashlib.sha256(raw).hexdigest()
        manifest = {
            "schema_version": "finlab-adjusted-price-single-capture-v1",
            "capture_id": f"daily-{end_date.replace('-', '')}",
            "end_date": end_date,
            "checksums": checksums,
        }
        blobs["capture/raw/daily_price_full_vintage/manifest.json"] = json.dumps(manifest).encode("utf-8")
        seq_body = {
            "status": "ready",
            "output_gcs_prefix": "seq",
            "lane_reports": [{
                "lane": "daily_price",
                "source_uri": {
                    "capture_id": manifest["capture_id"],
                    "close": "gs://test-bucket/capture/raw/daily_price_full_vintage/close.parquet",
                    "checksums": {"adj_close": checksums["adj_close"], "adj_open": checksums["adj_open"]},
                },
            }],
        }
        seq = {
            **seq_body,
            "manifest_checksum": hashlib.sha256(
                json.dumps(seq_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest(),
        }
        blobs["seq/prep/sequence_manifest.json"] = json.dumps(seq).encode("utf-8")

        class _Blob:
            def __init__(self, data):
                self._data = data
            def exists(self):
                return True
            def download_as_bytes(self):
                return self._data
            def download_as_text(self):
                return self._data.decode("utf-8")

        class _Bucket:
            name = "test-bucket"
            def blob(self, path):
                return _Blob(blobs[path])

        return _Bucket(), day_slice

    # Prior D1 prices: all 9 symbols had >=60 pre-listing ROTC bars PLUS post-listing bars.
    pre_dates = [str(date(2026, 6, 1) + timedelta(days=i)) for i in range(60)]
    prior_prices = {}
    for row in all_stocks:
        sym = row["symbol"]
        if sym in EXPECTED_9_LISTINGS:
            listed_from = EXPECTED_9_LISTINGS[sym][1]
            post = [{"date": d, "close": 50.0} for d in sessions if listed_from <= d <= "2026-12-29"]
            prior_prices[row["id"]] = [{"date": d, "close": 10.0} for d in pre_dates] + post
        else:
            prior_prices[row["id"]] = [{"date": d, "close": 100.0} for d in sessions[:-1]]

    # Before effective_from (2026-12-29), the 9 symbols are NOT in scope -> would fail closed!
    bucket_pre, _ = _build_bucket("2026-12-29")
    with pytest.raises(ValueError, match="root_price_capture_lost_eligible_symbol"):
        load_training_price_capture(
            bucket_pre,
            sequence_gcs_prefix="seq",
            stock_rows=all_stocks,
            prices_lookback=200,
            run_date="2026-12-29",
            prior_prices=prior_prices,
            prior_indicators={},
        )

    # On effective_from (2026-12-30), all 9 symbols resolve via finlab-listing-evidence-v1 and pass capture + prep!
    bucket_post, _ = _build_bucket("2026-12-30")
    prices, indicators, proof = load_training_price_capture(
        bucket_post,
        sequence_gcs_prefix="seq",
        stock_rows=all_stocks,
        prices_lookback=200,
        run_date="2026-12-30",
        prior_prices=prior_prices,
        prior_indicators={},
    )
    compared = {c["symbol"]: c for c in proof["prior_venue_comparisons"]}
    assert set(compared) == set(EXPECTED_9_LISTINGS)
    for sym, (market, listed_from) in EXPECTED_9_LISTINGS.items():
        assert compared[sym]["market"] == market
        assert compared[sym]["listed_from"] == listed_from
        assert compared[sym]["pre_listing_rows_excluded_from_comparison"] == 60

    # Simulate controller + modal prep MIN_PRICE_ROWS gate: the 9 short-history symbols are skipped cleanly, never stop.
    admitted_symbols = []
    skipped_symbols = []
    for row in all_stocks:
        px = prices[row["id"]]
        if len(px) < MIN_PRICE_ROWS:
            skipped_symbols.append(row["symbol"])
        else:
            admitted_symbols.append(row["symbol"])
    assert sorted(admitted_symbols) == ["2317", "2330"]
    assert sorted(skipped_symbols) == sorted(EXPECTED_9_LISTINGS)
    assert all(row["id"] in indicators for row in all_stocks)
