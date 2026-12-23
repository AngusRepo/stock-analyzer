"""N13 pre-seal precheck (Wei 2026-11-29: whole release blocks + precheck before select_roster).

Facts only: can each servable challenger's arm build its blocks from the release prep and cover every
full-fit date? Missing data fails the alias; nothing here reads OOF performance."""
import copy
import json

import pytest

from app import market_conditioner as mc
from app import market_conditioner_release as release
# The precheck covers the market aliases only: a data variant (LightGBM_NOETF) has no block (Wei 12/06).
from app.alpha_model_roster import R33_MARKET_CHALLENGER_MODELS as R33_CHALLENGER_MODELS
from tests.test_market_conditioner import credit_block
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_release import _ManifestBucket, _blocks, _manifest, small_market  # noqa: F401

MKT0 = {a for a in R33_CHALLENGER_MODELS if a.endswith("_MKT0")}
MKT9 = {a for a in R33_CHALLENGER_MODELS if a.endswith("_MKT9")}
MKT16 = {a for a in R33_CHALLENGER_MODELS if a.endswith("_MKT16")}


def _official_flow_block(days):
    cols = ["foreign_net_5d_market_official", "foreign_consecutive_sell_official"]
    vals = {d: [float(i - 5), float(-1 if i % 2 else 1)] for i, d in enumerate(days)}
    return mc.seal_block("official_flow", cols, vals)


@pytest.fixture(scope="module")
def built():
    mc.BULL_MIN_ELIGIBLE, old = 20, mc.BULL_MIN_ELIGIBLE
    try:
        blocks, days = _blocks(sessions(130))
    finally:
        mc.BULL_MIN_ELIGIBLE = old
    days = [str(day)[:10] for day in days]
    # ExtraTrees_MKT18 (Wei 12/06) + ExtraTrees_MKT16O/18O (Card #801 PR-2a)
    return {**blocks, "us_credit": credit_block(days), "official_flow": _official_flow_block(days)}, days


def _prep(days, **extra):
    return {"signal_date_min": days[0], "signal_date_max": days[-1], "dates": len(days), **extra}


def _bound(days):
    """A release prep manifest carrying the capture fields the block builders index."""
    price = {"capture_id": "c", "capture_manifest_path": "cap/price/manifest.json", "capture_manifest_sha256": "m" * 64,
             "checksums": {"close": "c" * 64}}
    institutional = {"capture_id": "c", "capture_manifest_path": "cap/chip/manifest.json", "checksums": {"foreign_net": "f" * 64}}
    return _manifest(**_prep(days), price_capture=price, institutional_capture=institutional)


def _reseal(block, values):
    return {**block, "values": values, "block_sha256": mc._block_sha(block["columns"], values)}


def _sessions_of(built):
    return built[1]


def _codes(results):
    return {alias: None if reason is None else reason.split(":")[0] for alias, reason in results.items()}


def test_every_alias_passes_when_its_blocks_cover_the_full_fit(built):
    blocks, days = built
    assert release.precheck_from_blocks(blocks, _prep(days), through=days[-1], sessions=days) == dict.fromkeys(R33_CHALLENGER_MODELS)
    # A full-fit that stops before the prep's last date (the mature watermark) passes too.
    assert set(release.precheck_from_blocks(blocks, _prep(days), through=days[-20], sessions=days).values()) == {None}


def test_mkt0_needs_no_block_so_a_broken_capture_fails_only_the_block_arms(built):
    blocks, days = built
    broken = {**blocks, "capture_extra": {"error": "OSError:gone"}}
    codes = _codes(release.precheck_from_blocks(broken, _prep(days), through=days[-1], sessions=days))
    assert {codes[a] for a in MKT0} == {None} and {codes[a] for a in MKT9} == {None}
    assert {codes[a] for a in MKT16} == {"market_challenger_precheck_block_unavailable"}
    reason = release.precheck_from_blocks(broken, _prep(days), through=days[-1], sessions=days)["ExtraTrees_MKT16"]
    assert reason.endswith("market_conditioner_block_unavailable:capture_extra:OSError:gone")
    gone = release.precheck_from_blocks({"error": "invalid"}, _prep(days), through=days[-1], sessions=days)
    assert {gone[a] for a in MKT0} == {None} and all(gone[a] for a in MKT9 | MKT16)


@pytest.mark.parametrize("cut, detail", [
    (lambda days: days[:1], "history:start="),           # the prep's first date is missing
    (lambda days: days[-1:], "history:end="),            # `through` is missing
    (lambda days: days[60:61], "history:count=129/130"),  # a gap inside the range
])
def test_a_block_that_misses_a_full_fit_date_fails_its_arms(built, cut, detail):
    blocks, days = built
    values = {day: row for day, row in blocks["history"]["values"].items() if day not in cut(days)}
    results = release.precheck_from_blocks({**blocks, "history": _reseal(blocks["history"], values)}, _prep(days),
                                           through=days[-1], sessions=days)
    assert {results[a] for a in MKT0} == {None}
    for alias in MKT9 | MKT16:
        assert results[alias].startswith("market_challenger_precheck_dates_uncovered:" + detail.split("=")[0])
    assert detail in results["ExtraTrees_MKT9"]


def test_a_null_row_is_not_coverage(built):
    blocks, days = built
    values = {**blocks["history"]["values"], days[0]: None}
    results = release.precheck_from_blocks({**blocks, "history": _reseal(blocks["history"], values)}, _prep(days),
                                           through=days[-1], sessions=days)
    assert results["ExtraTrees_MKT9"] == f"market_challenger_precheck_dates_uncovered:history:start={days[0]}"


def test_a_tampered_or_foreign_block_fails_its_checksum(built):
    blocks, days = built
    tampered = copy.deepcopy(blocks["capture_extra"])
    first = next(iter(tampered["values"]))
    tampered["values"][first] = [None if v is None else v + 1.0 for v in tampered["values"][first]]
    results = release.precheck_from_blocks({**blocks, "capture_extra": tampered}, _prep(days), through=days[-1], sessions=days)
    assert results["ExtraTrees_MKT16"] == "market_challenger_precheck_block_checksum_mismatch:capture_extra:sha256"
    assert results["ExtraTrees_MKT9"] is None
    foreign = {**blocks, "history": {**blocks["history"], "schema_version": "other"}}
    assert release.precheck_from_blocks(foreign, _prep(days), through=days[-1], sessions=days)["TabM_MKT9"] == \
        "market_challenger_precheck_block_checksum_mismatch:history:schema"


@pytest.mark.parametrize("prep, through", [
    ({"signal_date_max": "2026-05-10", "dates": 130}, "2026-05-10"),   # no start
    ({"signal_date_min": "2026-01-01", "dates": 130}, "2026-05-10"),   # no end
    ({"signal_date_min": "2026-01-01", "signal_date_max": "2026-05-10"}, "2026-05-10"),  # no dates count
    ({"signal_date_min": "2026-01-01", "signal_date_max": "2026-05-10", "dates": 130}, ""),  # no `through`
    ({"signal_date_min": "2026-01-01", "signal_date_max": "2026-05-10", "dates": 130}, "2026-06-01"),  # past the prep
])
def test_an_unknown_training_range_fails_the_block_arms(built, prep, through):
    blocks, _days = built
    codes = _codes(release.precheck_from_blocks(blocks, prep, through=through, sessions=_sessions_of(built)))
    assert {codes[a] for a in MKT9 | MKT16} == {"market_challenger_precheck_training_range_missing"}
    assert {codes[a] for a in MKT0} == {None}


def test_an_unknown_alias_is_never_passed(built):
    blocks, days = built
    results = release.precheck_from_blocks(blocks, _prep(days), through=days[-1], sessions=days, aliases=["LightGBM", "TabM_MKT1"])
    assert results == dict.fromkeys(["LightGBM", "TabM_MKT1"], "market_challenger_precheck_not_servable")


def _builders(blocks, seen=None):
    def builder(name):
        def build(bucket, prep):
            if seen is not None:
                seen.append((name, prep))
            return blocks[name]
        return build
    return {name: builder(name) for name in blocks}


FAKE_BUCKET = "fake-bucket-test"  # never a real bucket name in tests


class _NamedBucket(_ManifestBucket):
    name = FAKE_BUCKET


def _run(manifest, snapshot, days, **kw):
    kw.setdefault("block_builders", None)
    kw.setdefault("sessions_fn", lambda bucket, prep: days)
    return release.market_challenger_block_precheck(kw.pop("bucket", None) or _NamedBucket(json.dumps(manifest)),
                                                    snapshot, through=days[-1], **kw)


def test_receipt_reads_the_release_prep_and_reports_its_data_faults(built):
    blocks, days = built
    manifest, checksum = _bound(days)
    snapshot = {"manifest_path": "p/prep/manifest.json", "manifest_checksum": checksum}
    seen = []
    receipt = _run(manifest, snapshot, days, block_builders=_builders(blocks, seen))
    # This prep binds no global_capture breadth receipt, so the us_credit block (ExtraTrees_MKT18, ExtraTrees_MKT18O) is a data fault.
    credit = ("market_challenger_precheck_block_unavailable:market_conditioner_block_unavailable:us_credit:"
              "ValueError:market_conditioner_prep_field_missing:global_capture.breadth_manifest_sha256")
    assert receipt == {"schema_version": release.PRECHECK_SCHEMA, "gcs_bucket": FAKE_BUCKET, "through": days[-1],
                       "prep_manifest_checksum": checksum,
                       "results": {**dict.fromkeys(R33_CHALLENGER_MODELS), "ExtraTrees_MKT18": credit, "ExtraTrees_MKT18O": credit}}
    # the snapshot-bound, checksum-verified prep, as the release reads it; each needed block once
    assert seen == [("capture_extra", manifest), ("history", manifest), ("official_flow", manifest)]
    for bad, code in (({}, "market_challenger_release_prep_binding_missing"),
                      ({**snapshot, "manifest_checksum": "0" * 64}, "market_challenger_release_prep_checksum_mismatch")):
        unreadable = _run(manifest, bad, days, block_builders=_builders(blocks))
        # mkt0 too: the release reads this prep for every challenger, so an unreadable one passes none.
        assert unreadable["results"] == dict.fromkeys(
            R33_CHALLENGER_MODELS, f"market_challenger_precheck_prep_unreadable:ValueError:{code}")


class _RaisingBucket:
    name = FAKE_BUCKET

    def __init__(self, exc):
        self.exc = exc

    def blob(self, _name):
        exc = self.exc

        class Blob:
            def download_as_text(self):
                raise exc
            download_as_bytes = download_as_text
        return Blob()


def _transient():
    from google.api_core import exceptions as gexc
    return [ConnectionError("reset"), TimeoutError("slow"), OSError("io"), gexc.ServiceUnavailable("503"),
            gexc.Forbidden("403 no access"), gexc.DeadlineExceeded("deadline"),
            gexc.NotFound("404 The specified bucket does not exist."),
            gexc.NotFound("Request failed with status code 404"),  # an empty body: not proven absence
            KeyError("bug"), RuntimeError("bug")]


@pytest.mark.parametrize("exc", _transient(), ids=lambda e: f"{type(e).__name__}:{str(e)[:12]}")
def test_a_transient_or_unexpected_error_raises_and_never_becomes_a_code(built, exc):
    blocks, days = built
    manifest, checksum = _bound(days)
    snapshot = {"manifest_path": "p/prep/manifest.json", "manifest_checksum": checksum}

    def raising(bucket, prep):
        raise exc
    with pytest.raises(release.PrecheckUnavailable, match="prep_read_failed"):
        _run(manifest, snapshot, days, bucket=_RaisingBucket(exc), block_builders=_builders(blocks))
    with pytest.raises(release.PrecheckUnavailable, match="block_read_failed:capture_extra"):
        _run(manifest, snapshot, days, block_builders={**_builders(blocks), "capture_extra": raising})
    with pytest.raises(release.PrecheckUnavailable, match="sessions_read_failed"):
        _run(manifest, snapshot, days, block_builders=_builders(blocks), sessions_fn=raising)


def test_a_bug_in_the_measurement_itself_raises(built, monkeypatch):
    blocks, days = built
    manifest, checksum = _bound(days)
    monkeypatch.setattr(release, "precheck_from_blocks", lambda *a, **k: (_ for _ in ()).throw(TypeError("bug")))
    with pytest.raises(TypeError, match="bug"):
        _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days, block_builders=_builders(blocks))


def test_definite_faults_read_off_the_prep_are_codes(built):
    from google.api_core import exceptions as gexc
    blocks, days = built
    manifest, checksum = _bound(days)
    snapshot = {"manifest_path": "p/prep/manifest.json", "manifest_checksum": checksum}
    absent = gexc.NotFound("404 GET .../o/x: No such object: fake-bucket-test/p/prep/manifest.json")
    gone = _run(manifest, snapshot, days, bucket=_RaisingBucket(absent), block_builders=_builders(blocks))
    assert {r.split(":")[0] for r in gone["results"].values()} == {"market_challenger_precheck_prep_unreadable"}
    assert gone["results"]["LightGBM_MKT0"].startswith("market_challenger_precheck_prep_unreadable:NotFound:404")

    def data_fault(bucket, prep):
        raise ValueError("market_conditioner_constant_column:adl_value")
    faulty = _run(manifest, snapshot, days, block_builders={**_builders(blocks), "capture_extra": data_fault})
    assert {faulty["results"][a] for a in MKT16} == {
        "market_challenger_precheck_block_unavailable:market_conditioner_block_unavailable:capture_extra:"
        "ValueError:market_conditioner_constant_column:adl_value"}
    assert {faulty["results"][a] for a in MKT9 | MKT0} == {None}
    missing_file = _run(manifest, snapshot, days, block_builders={
        **_builders(blocks), "history": lambda b, p: (_ for _ in ()).throw(gexc.NotFound("No such object: h"))})
    assert {missing_file["results"][a].split(":")[0] for a in MKT9 | MKT16} == {
        "market_challenger_precheck_block_unavailable"}

    def bad_calendar(bucket, prep):
        raise ValueError("market_conditioner_capture_checksum_mismatch:close")
    calendar = _run(manifest, snapshot, days, block_builders=_builders(blocks), sessions_fn=bad_calendar)
    assert {calendar["results"][a] for a in MKT9 | MKT16} == {
        "market_challenger_precheck_sessions_unreadable:ValueError:market_conditioner_capture_checksum_mismatch:close"}
    assert {calendar["results"][a] for a in MKT0} == {None}
    # A ValueError that is not one of the readers' own codes is not a measured fact: it raises.
    with pytest.raises(release.PrecheckUnavailable):
        _run(manifest, snapshot, days, block_builders=_builders(blocks),
             sessions_fn=lambda b, p: (_ for _ in ()).throw(ValueError("could not convert")))


def test_every_emitted_reason_is_a_declared_code(built):
    blocks, days = built
    emitted = set()
    for prep_blocks, prep, through in ((blocks, _prep(days), days[-1]), ({"error": "x"}, _prep(days), days[-1]),
                                       (blocks, {}, days[-1]),
                                       ({**blocks, "history": {**blocks["history"], "block_sha256": "0"}}, _prep(days), days[-1])):
        emitted |= {r.split(":")[0] for r in release.precheck_from_blocks(prep_blocks, prep, through=through, sessions=days).values() if r}
    assert emitted and emitted <= set(release.PRECHECK_REASON_CODES)
    with pytest.raises(ValueError, match="precheck_reason_unknown"):
        release._precheck_reason("market_challenger_precheck_made_up")


def test_a_gap_before_an_early_through_is_caught_by_the_capture_sessions(built):
    """`through` (the mature watermark) before the prep's last date: the dates count cannot judge the
    range, the session calendar does."""
    blocks, days = built
    values = {day: row for day, row in blocks["history"]["values"].items() if day != days[40]}
    results = release.precheck_from_blocks({**blocks, "history": _reseal(blocks["history"], values)}, _prep(days),
                                           through=days[-20], sessions=days)
    assert results["ExtraTrees_MKT9"] == f"market_challenger_precheck_dates_uncovered:history:session={days[40]}:missing=1"
    assert {results[a] for a in MKT0} == {None}
    # A gap after `through` is not a tree full-fit date (universal_training masks before apply_block), but
    # TabM conditions the whole prep before its row mask (tabm_training): the gap fails TabM only.
    late = {day: row for day, row in blocks["history"]["values"].items() if day != days[-5]}
    results = release.precheck_from_blocks({**blocks, "history": _reseal(blocks["history"], late)}, _prep(days),
                                           through=days[-20], sessions=days)
    assert {results[a] for a in MKT9 | MKT16 if not a.startswith("TabM")} == {None}
    assert results["TabM_MKT9"] == "market_challenger_precheck_dates_uncovered:history:count=129/130"
    assert {results[a] for a in MKT0} == {None}


def test_tabm_coverage_is_what_its_full_fit_applies(built):
    """The precheck's TabM range is tabm_training's: apply_block over every prep date, then the row mask."""
    blocks, days = built
    late = {day: row for day, row in blocks["history"]["values"].items() if day != days[-5]}
    history = _reseal(blocks["history"], late)
    conditioner, reason = mc.conditioner_for_arm("mkt9", {**blocks, "history": history})
    assert reason is None
    import numpy as np
    from app.formal_feature_contract import FEATURES131
    X = np.zeros((len(days), len(FEATURES131)), dtype=np.float32)
    with pytest.raises(ValueError, match="dates_uncovered"):  # TabM: the block meets every prep date
        mc.apply_block(X, np.asarray(days), list(FEATURES131), conditioner)
    mask = np.asarray(days) <= days[-20]  # trees: the scope mask first
    mc.apply_block(X[mask], np.asarray(days)[mask], list(FEATURES131), conditioner)


@pytest.mark.parametrize("sessions", [None, [], "OSError:gone"])
def test_an_unreadable_session_calendar_fails_the_block_arms(built, sessions):
    blocks, days = built
    results = release.precheck_from_blocks(blocks, _prep(days), through=days[-20], sessions=sessions)
    assert {results[a] for a in MKT0} == {None}
    assert {results[a].split(":")[0] for a in MKT9 | MKT16} == {"market_challenger_precheck_sessions_unreadable"}
    if isinstance(sessions, str):
        assert results["TabM_MKT9"] == "market_challenger_precheck_sessions_unreadable:OSError:gone"


def test_capture_sessions_are_the_checksum_bound_training_calendar():
    from tests.test_market_conditioner_extra import capture
    bucket, prep, cut = capture()
    # price_session_dates: a close date with under 100 priced symbols is not a session (the fixture's
    # 100 symbols lose one each on days 10 and 70), as verify_training_calendar counts the prep's sessions.
    assert release.capture_sessions(bucket, prep) == [str(day)[:10] for i, day in enumerate(cut) if i not in (10, 70)]
    with pytest.raises(ValueError, match="capture_checksum_mismatch:close"):
        release.capture_sessions(bucket, {**prep, "price_capture": {**prep["price_capture"], "checksums": {"close": "0"}}})
    with pytest.raises(ValueError, match="price_manifest_missing"):
        release.capture_sessions(bucket, {})


def test_the_lifecycle_never_seals_a_transient_failure_and_seals_a_data_fault(built):
    """Integration with the controller's challenger_block_precheck (roster-owner): a raise is
    r33_block_precheck_unavailable (nothing sealed, rerun); a data fault is an ok receipt."""
    import asyncio
    from services import r33_monthly_lifecycle as lifecycle
    blocks, days = built
    manifest, checksum = _bound(days)
    cohort = {"prep_gcs_prefix": "p", "prep_manifest": {"manifest_checksum": checksum}}

    def call_with(bucket, **kw):
        async def call(payload):
            assert payload["dataset_snapshot"] == {"manifest_path": "p/prep/manifest.json", "manifest_checksum": checksum}
            return release.market_challenger_block_precheck(bucket, payload["dataset_snapshot"], through=payload["through"],
                                                            aliases=payload["aliases"], **kw)
        return call
    old = lifecycle.BLOCK_PRECHECK_CALL
    try:
        lifecycle.BLOCK_PRECHECK_CALL = call_with(_RaisingBucket(ConnectionError("reset")))
        down = asyncio.run(lifecycle.challenger_block_precheck(cohort, through=days[-1], bucket_name=FAKE_BUCKET))
        assert down["status"] == "unavailable" and down["reason"] == "r33_block_precheck_unavailable"
        assert down["detail"] == "call_failed:PrecheckUnavailable" and "results" not in down
        lifecycle.BLOCK_PRECHECK_CALL = call_with(
            _NamedBucket(json.dumps(manifest)), block_builders={
                **_builders(blocks), "history": lambda b, p: (_ for _ in ()).throw(ValueError("market_conditioner_x"))},
            sessions_fn=lambda b, p: days)
        up = asyncio.run(lifecycle.challenger_block_precheck(cohort, through=days[-1], bucket_name=FAKE_BUCKET))
        assert up["status"] == "ok" and {up["results"][a] for a in MKT0} == {None}
        # the same answer from another bucket than the controller's is a call failure, never sealed
        other = asyncio.run(lifecycle.challenger_block_precheck(cohort, through=days[-1], bucket_name="fake-bucket-other"))
        assert other["status"] == "unavailable" and other["detail"] == "receipt_invalid:bucket_echo" and "results" not in other
        assert {up["results"][a].split(":")[0] for a in MKT9 | MKT16} == {"market_challenger_precheck_block_unavailable"}
    finally:
        lifecycle.BLOCK_PRECHECK_CALL = old


def test_only_the_requested_arms_blocks_are_read(built):
    blocks, days = built
    manifest, checksum = _bound(days)

    def down(bucket, prep):
        raise ConnectionError("reset")
    receipt = _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days, aliases=["ExtraTrees_MKT9"],
                   block_builders={**_builders(blocks), "capture_extra": down})
    assert receipt["results"] == {"ExtraTrees_MKT9": None}


def test_only_a_plain_valueerror_with_a_reader_code_is_a_data_fault(built):
    blocks, days = built
    manifest, checksum = _bound(days)

    class Decoded(ValueError):  # e.g. a JSON decode error: not one of the readers' measured codes
        pass

    def odd(bucket, prep):
        raise Decoded("market_conditioner_looks_like_a_code")
    with pytest.raises(release.PrecheckUnavailable, match="block_read_failed:history:Decoded"):
        _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days,
             block_builders={**_builders(blocks), "history": odd})


@pytest.mark.parametrize("code", [
    "training_calendar_official_required", "training_calendar_session_gap:TWSE:{}",
    "training_global_breadth_window_gap", "training_global_index_checksum_mismatch",
    "training_breadth_count_invalid", "training_us_quote_date_gap", "daily_history_snapshot_checksum",
])
def test_the_capture_readers_codes_under_the_real_history_builder_are_data(built, monkeypatch, code):
    """build_history_block -> services.training_global_capture.read_market_history and the readers it
    calls raise their own content codes: a fact of the prep (sealed), never a rerun."""
    from services import training_global_capture
    blocks, days = built
    manifest, checksum = _bound(days)

    def reader(bucket, **kw):
        raise ValueError(code)
    monkeypatch.setattr(training_global_capture, "read_market_history", reader)
    receipt = _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days,
                   block_builders={**_builders(blocks), "history": mc.build_history_block})
    assert {receipt["results"][a] for a in MKT9 | MKT16} == {
        f"market_challenger_precheck_block_unavailable:market_conditioner_block_unavailable:history:ValueError:{code}"[:500]}
    assert {receipt["results"][a] for a in MKT0} == {None}


@pytest.mark.parametrize("path, blocks_hit", [
    (("price_capture", "capture_manifest_path"), {"history", "capture_extra"}),
    (("price_capture", "capture_id"), {"history"}),
    (("institutional_capture", "capture_manifest_path"), {"capture_extra"}),
    (("institutional_capture", "checksums"), {"capture_extra"}),
])
def test_a_prep_without_a_field_its_builders_index_is_a_data_fault(built, path, blocks_hit):
    """The builders index these prep fields with []: absent, a KeyError would rerun the lifecycle forever."""
    blocks, days = built
    manifest, _ = _bound(days)
    body = copy.deepcopy({k: v for k, v in manifest.items() if k != "manifest_checksum"})
    body[path[0]].pop(path[1])
    manifest, checksum = _manifest(**body)
    seen = []
    receipt = _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days,
                   block_builders=_builders(blocks, seen))
    assert {name for name, _ in seen} == {"history", "capture_extra", "official_flow"} - blocks_hit
    for alias in MKT9 | MKT16:
        arm_blocks = set(release.arm_blocks(release.challenger_base(alias)[1]))
        if arm_blocks & blocks_hit:
            assert receipt["results"][alias].startswith(
                "market_challenger_precheck_block_unavailable:market_conditioner_block_unavailable:")
            assert "market_conditioner_prep_field_missing:" + ".".join(path) in receipt["results"][alias]
        else:
            assert receipt["results"][alias] is None
    assert {receipt["results"][a] for a in MKT0} == {None}


def test_an_empty_prep_field_is_missing_too(built):
    blocks, days = built
    manifest, _ = _bound(days)
    body = copy.deepcopy({k: v for k, v in manifest.items() if k != "manifest_checksum"})
    body["institutional_capture"]["capture_manifest_path"] = ""
    manifest, checksum = _manifest(**body)
    receipt = _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days, block_builders=_builders(blocks))
    assert {receipt["results"][a].rsplit(":", 1)[-1] for a in MKT16} == {"institutional_capture.capture_manifest_path"}
    assert {receipt["results"][a] for a in MKT9 | MKT0} == {None}


@pytest.mark.parametrize("body, absent", [
    ("No such object: models/p/prep/manifest.json", True),   # GCS's object-absent body
    ("The specified bucket does not exist.", False), ("", False),
])
def test_the_real_gcs_client_404_is_absence_only_for_no_such_object(body, absent):
    """Pins _object_not_found to the message google-cloud-storage builds from the 404 body (offline)."""
    requests = pytest.importorskip("requests")
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import storage

    class Session(requests.Session):
        is_mtls = False

        def request(self, method, url, **kw):
            response = requests.Response()
            response.status_code, response._content, response.url = 404, body.encode(), url
            response.request = requests.Request(method, url).prepare()
            response.headers["content-type"] = "text/html; charset=UTF-8"
            return response
    client = storage.Client(project="x", credentials=AnonymousCredentials(), _http=Session())
    for read in ("download_as_bytes", "download_as_text"):
        with pytest.raises(Exception) as caught:
            getattr(client.bucket("models").blob("p/prep/manifest.json"), read)()
        assert release._object_not_found(caught.value) is absent


def test_the_receipt_echoes_the_bucket_it_read_on_every_answer(built):
    """v2: the controller compares gcs_bucket with its own bucket; a misconfigured but existing bucket
    answers "No such object" for everything, which is not a fact about the prep (roster-owner:
    receipt_invalid:bucket_echo, unavailable, nothing sealed)."""
    from google.api_core import exceptions as gexc
    blocks, days = built
    manifest, checksum = _bound(days)
    snapshot = {"manifest_path": "p/prep/manifest.json", "manifest_checksum": checksum}
    assert release.PRECHECK_SCHEMA == "market-challenger-block-precheck-v2"
    ok = _run(manifest, snapshot, days, block_builders=_builders(blocks))
    absent = _run(manifest, snapshot, days, block_builders=_builders(blocks), bucket=_RaisingBucket(
        gexc.NotFound(f"404 GET .../o/x: No such object: {FAKE_BUCKET}/p/prep/manifest.json")))
    faulty = _run(manifest, snapshot, days, block_builders={
        **_builders(blocks), "history": lambda b, p: (_ for _ in ()).throw(gexc.NotFound(f"No such object: {FAKE_BUCKET}/h"))})
    for receipt in (ok, absent, faulty):
        assert receipt["gcs_bucket"] == FAKE_BUCKET and receipt["schema_version"] == release.PRECHECK_SCHEMA
        # details reach logs and dashboards: the bucket's name never appears in a reason
        assert not any(FAKE_BUCKET in (reason or "") for reason in receipt["results"].values())
    assert absent["results"]["LightGBM_MKT0"] == (
        "market_challenger_precheck_prep_unreadable:NotFound:404 404 GET .../o/x: No such object: <bucket>/p/prep/manifest.json")
    assert faulty["results"]["ExtraTrees_MKT9"].endswith("NotFound:404 No such object: <bucket>/h")
    # a bucket object without a name echoes None, which can never equal the controller's bucket
    nameless = release.market_challenger_block_precheck(_ManifestBucket(json.dumps(manifest)), snapshot, through=days[-1],
                                                        block_builders=_builders(blocks), sessions_fn=lambda b, p: days)
    assert nameless["gcs_bucket"] is None


def test_the_sessions_fault_redacts_the_bucket_too(built):
    from google.api_core import exceptions as gexc
    blocks, days = built
    manifest, checksum = _bound(days)
    receipt = _run(manifest, {"manifest_path": "p", "manifest_checksum": checksum}, days, block_builders=_builders(blocks),
                   sessions_fn=lambda b, p: (_ for _ in ()).throw(gexc.NotFound(f"No such object: {FAKE_BUCKET}/close")))
    assert receipt["results"]["TabM_MKT9"] == "market_challenger_precheck_sessions_unreadable:NotFound:404 No such object: <bucket>/close"
