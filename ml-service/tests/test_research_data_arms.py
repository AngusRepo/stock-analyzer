"""C28-11 data-side research arms: transforms, and the tree trainer hook's isolation from formal runs."""
import io
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import research_arms as ra
from app import research_data_arms as rda
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131

DAYS = [str(date(2026, 1, 1) + timedelta(days=i)) for i in range(60)]
# Three ETF codes ("00" prefix) among ordinary shares.
SYMBOLS = ["0050", "0056", "00878"] + [str(1100 + i) for i in range(27)]


def _arrays(symbols, days):
    n = len(symbols)
    return {"X": np.arange(n * 3, dtype=float).reshape(n, 3), "target_returns": np.linspace(-0.1, 0.1, n),
            "dates": np.asarray(days, dtype=object), "symbols": np.asarray(symbols, dtype=object),
            "markets": np.asarray(["LISTED"] * n, dtype=object), "label_known_dates": np.asarray(days, dtype=object)}


def test_registry_has_the_data_arms_and_their_transforms():
    arms = ra.validate_registry()
    data_arms = {alias: arm for alias, arm in arms.items() if arm.owner == "data"}
    # NEW-53 (exclude_etf) is the servable data variant LightGBM_NOETF since 12/06 (app.variant_challengers);
    # its transform stays registered here for it.
    assert {a: arm.data_transform for a, arm in data_arms.items()} == {
        "LightGBM_SUSPLABEL": "suspension_label", "LightGBM_ADJTECH": "adjusted_technicals"}
    assert "exclude_etf" in ra.DATA_TRANSFORMS and "LightGBM_NOETF" not in arms
    with pytest.raises(ValueError, match="research_arm_alias_invalid:LightGBM_NOETF"):
        ra.validate_registry({"LightGBM_NOETF": ra.ResearchArm("LightGBM_NOETF", "LightGBM", "x", "y",
                                                               data_transform="exclude_etf", owner="data")})
    assert set(rda.TRANSFORMS) <= set(ra.DATA_TRANSFORMS)
    assert all(arm.modal_function == ra.CPU_FUNCTION and arm.paired_with == "LightGBM" for arm in data_arms.values())
    # No data arm is on by default (NOETF, the only one Wei kept on 12/05, is a servable variant since 12/06);
    # the payload switch turns every arm off.
    assert set(ra.enabled_arms({})) & set(data_arms) == set()
    assert ra.enabled_arms({"research_arms_disabled": True}) == []


def test_exclude_etf_drops_only_00_codes():
    data = _arrays(["0050", "2330", "00878", "1101", "006208"], ["2026-01-02"] * 5)
    out, receipt = rda.exclude_etf(data)
    assert out["symbols"].tolist() == ["2330", "1101"]
    assert out["X"].tolist() == [[3.0, 4.0, 5.0], [9.0, 10.0, 11.0]]
    assert receipt["rows_in"] == 5 and receipt["rows_out"] == 2 and receipt["rows_dropped"] == 3
    assert data["symbols"].tolist()[0] == "0050"  # input untouched


def test_misaligned_rows_rejected():
    data = _arrays(["2330", "1101"], ["2026-01-02"] * 2)
    data["target_returns"] = data["target_returns"][:1]
    with pytest.raises(ValueError, match="rows_misaligned"):
        rda.exclude_etf(data)


def _record(symbol, days, missing=()):
    kept = [d for d in days if d not in missing]
    return {"symbol": symbol, "dates": kept, "open": [10.0 + i for i, _ in enumerate(kept)],
            "close": [10.5 + i for i, _ in enumerate(kept)]}


def test_suspension_targets_normal_matches_formal_rule_and_resumes_after_suspension():
    days = DAYS[:14]
    records = [_record("1101", days), _record("2330", days, missing=(days[3], days[9]))]
    lookup, counts, bars = rda.suspension_targets(records, cost=0.0018)
    full = lookup["1101"]
    # normal: open at calendar[t+1], close at calendar[t+5]
    assert full[days[0]][2] == rda.NORMAL
    assert full[days[0]][0] == pytest.approx((10.5 + 5) / (10.0 + 1) - 1 - 0.0018)
    b = lookup["2330"]
    kept = [d for d in days if d not in (days[3], days[9])]
    o = {d: 10.0 + i for i, d in enumerate(kept)}
    c = {d: 10.5 + i for i, d in enumerate(kept)}
    # entry day days[3] suspended -> first bar after (days[4]) at its open; exit days[7] close.
    assert b[days[2]][2] == "entry_resumed"
    assert b[days[2]][0] == pytest.approx(c[days[7]] / o[days[4]] - 1 - 0.0018)
    # exit day days[9] suspended -> first bar after it (days[10]) at its open; one session late.
    assert b[days[4]][2] == "exit_resumed" and b[days[4]][3] == 1
    assert b[days[4]][0] == pytest.approx(o[days[10]] / o[days[5]] - 1 - 0.0018)
    assert b[days[4]][1] == days[10]
    # a suspended decision day has no bar and no signal row
    assert days[3] not in b and days[3] not in bars["2330"]
    assert counts["entry_resumed"] >= 1 and counts["exit_resumed"] >= 1


def test_suspension_whole_window_takes_entry_close_and_unresumed_is_counted():
    days = DAYS[:16]
    gap = tuple(days[2:9])  # days[2]..days[8] suspended
    records = [_record("1101", days), _record("1102", days), _record("2330", days, missing=gap)]
    lookup, counts, _ = rda.suspension_targets(records, cost=0.0)
    kept = [d for d in days if d not in gap]
    o = {d: 10.0 + i for i, d in enumerate(kept)}
    c = {d: 10.5 + i for i, d in enumerate(kept)}
    hit = lookup["2330"][days[1]]  # entry days[2] .. exit days[6] all suspended
    assert hit[2] == "entry_and_exit_resumed"
    assert hit[0] == pytest.approx(c[days[9]] / o[days[9]] - 1)
    tail = [_record("1101", days), _record("1102", days), _record("2330", days[:10])]
    tail_lookup, tail_counts, _ = rda.suspension_targets(tail, cost=0.0)
    # Trading stops after days[9]: signals days[5..9] never reach a bar after their exit session.
    assert tail_counts["unresumed"] == 5
    assert sorted(tail_lookup["2330"]) == days[:5]
    short = [_record("1101", days), _record("1102", days), _record("2330", days[:8] + days[13:14])]
    short_lookup, short_counts, _ = rda.suspension_targets(short, cost=0.0)
    assert short_lookup["2330"][days[7]][2] != rda.NORMAL
    assert short_counts["unresumed"] == 0


def test_adjusted_rows_scale_high_low_and_vwap_by_the_close_factor():
    rows = [{"date": "2026-01-02", "open": 100.0, "high": 110.0, "low": 90.0, "close": 100.0, "adj_open": 50.0,
             "adj_close": 50.0, "volume": 1000.0, "value": 100000.0, "avg_price": 100.0}]
    out = rda.adjusted_rows(rows)[0]
    assert (out["open"], out["high"], out["low"], out["close"], out["avg_price"]) == (50.0, 55.0, 45.0, 50.0, 50.0)
    assert out["volume"] == 1000.0 and out["value"] == 100000.0
    assert rows[0]["close"] == 100.0


def test_adjusted_rows_carry_the_last_factor_over_a_missing_adjusted_price():
    base = {"high": 22.0, "low": 18.0, "volume": 1.0, "value": 20.0, "avg_price": 20.0}
    rows = [{**base, "date": "d0", "open": 20.0, "close": 20.0, "adj_open": 10.0, "adj_close": 10.0},
            {**base, "date": "d1", "open": 20.0, "close": 20.0, "adj_open": None, "adj_close": None},
            {**base, "date": "d2", "open": 20.0, "close": 20.0, "adj_open": float("nan"), "adj_close": 20.0}]
    out = rda.adjusted_rows(rows)
    assert [(r["open"], r["close"], r["high"]) for r in out] == [(10.0, 10.0, 11.0), (10.0, 10.0, 11.0),
                                                                 (20.0, 20.0, 22.0)]
    first = rda.adjusted_rows([{**rows[1]}])[0]
    assert (first["open"], first["close"]) == (20.0, 20.0)  # no factor yet: raw scale


def test_adj_columns_are_declared_scale_free_features():
    assert len(rda.ADJ_TECH_COLUMNS) == len(set(rda.ADJ_TECH_COLUMNS)) > 0
    assert set(rda.ADJ_TECH_COLUMNS) <= set(FEATURES131)
    excluded = {"tech_atr_14", "tech_emv_14", "vol_money_flow_5d", "liq_amihud_21d", "l1_macdHist",
                "mom_macd_trend_10", "tech_adx_14", "tech_sar", "l1_diTrend", "tech_limit_up_streak_10",
                "tech_locked_open_up_10"}
    assert not excluded & set(rda.ADJ_TECH_COLUMNS)


class _NamesBucket:
    def __init__(self, names):
        self.names = names

    def blob(self, path):
        names = self.names

        class Blob:
            def download_as_bytes(self):
                return json.dumps(names).encode()
        return Blob()


def _adj_fixture(monkeypatch, raw_matches=True):
    import polars as pl
    names = ["a", "b", "c"]
    data = _arrays(["2330", "2330", "1101"], ["2026-01-02", "2026-01-05", "2026-01-02"])
    monkeypatch.setattr(rda, "prep_manifest", lambda bucket, prefix: {"pit_contract_version": "v"})
    monkeypatch.setattr(rda, "price_bars", lambda bucket, manifest: pl.DataFrame(
        {"symbol": ["2330", "1101"], "date": ["2026-01-02", "2026-01-02"]}))
    X0 = data["X"].copy()

    def frames(job):
        columns, version, chunk, sample = job
        out = {}
        for symbol, _ in chunk:
            if symbol == "2330":
                raw = X0[[0, 1]][:, [1]] if raw_matches else X0[[0, 1]][:, [1]] + 1
                out[symbol] = (["2026-01-02", "2026-01-05"], np.asarray([[100.0], [np.nan]]), raw)
            else:
                out[symbol] = (["2026-01-02"], np.asarray([[200.0]]), X0[[2]][:, [1]])
        return out
    monkeypatch.setattr(rda, "_technical_frames", frames)
    return data, names, X0


def test_adjusted_technicals_replaces_only_its_columns_in_place(monkeypatch):
    data, names, X0 = _adj_fixture(monkeypatch)
    X = data["X"]
    out, receipt = rda.adjusted_technicals(data, ctx={"bucket": _NamesBucket(names), "prep_prefix": "p"},
                                           columns=("b",), workers=1)
    assert out["X"] is X
    assert X[:, 1].tolist() == [100.0, X0[1, 1], 200.0]  # non-finite adjusted value keeps the prep's
    assert (X[:, [0, 2]] == X0[:, [0, 2]]).all()
    assert receipt["cells_changed"] == {"b": 2} and receipt["cells_kept_nonfinite"] == {"b": 1}
    assert receipt["raw_parity"] == {"b": 1.0} and receipt["rows_out"] == 3


def test_adjusted_technicals_fails_when_raw_rebuild_disagrees_with_the_prep(monkeypatch):
    data, names, _ = _adj_fixture(monkeypatch, raw_matches=False)
    with pytest.raises(ValueError, match="adj_parity_failed:b"):
        rda.adjusted_technicals(data, ctx={"bucket": _NamesBucket(names), "prep_prefix": "p"},
                                columns=("b",), workers=1)


def test_adjusted_technicals_rejects_unknown_columns(monkeypatch):
    data, names, _ = _adj_fixture(monkeypatch)
    with pytest.raises(ValueError, match="adj_columns_invalid"):
        rda.adjusted_technicals(data, ctx={"bucket": _NamesBucket(names), "prep_prefix": "p"},
                                columns=("zz",), workers=1)


# ── tree trainer hook ───────────────────────────────────────────────────────────────────────────
class Bucket:
    def __init__(self):
        self.values = {}

    def blob(self, name):
        owner = self

        class Blob:
            def exists(self, **kw):
                return name in owner.values

            def download_as_bytes(self, **kw):
                return owner.values[name]

            def download_as_text(self, **kw):
                return owner.values[name].decode()

            def upload_from_string(self, value, **kw):
                owner.values[name] = value.encode() if isinstance(value, str) else value

            def upload_from_file(self, stream, **kw):
                owner.values[name] = stream.read()
        return Blob()


def _panel(seed=7):
    rng = np.random.default_rng(seed)
    n = len(DAYS) * len(SYMBOLS)
    known = np.repeat([str(date.fromisoformat(d) + timedelta(days=5)) for d in DAYS], len(SYMBOLS))
    X = rng.normal(size=(n, len(FEATURES131))).astype(np.float32)
    target = (X[:, 0] * 0.02 + rng.normal(scale=0.02, size=n)).astype(np.float32)
    return dict(X=X, y=rng.random(n).astype(np.float32), target_returns=target, dates=np.repeat(DAYS, len(SYMBOLS)),
                label_known_dates=known, symbols=np.tile(SYMBOLS, len(DAYS)), markets=np.repeat("LISTED", n))


SPEC = {"schema_version": ra.SCHEMA, "alias": "ExtraTrees_NOETF", "base_model": "ExtraTrees",
        "compare_to": "ExtraTrees", "item": "test", "data_transform": "exclude_etf", "output_prefix": "research_ab/c"}


def _run(monkeypatch, bucket, *, research_arm=None, models=("ExtraTrees",), **overrides):
    from app import universal_training as ut
    data = _panel()
    raw = io.BytesIO()
    np.savez(raw, **data, missingness_rates=np.zeros(131))
    bucket.values["universal/prep/feature_names.json"] = json.dumps(list(FEATURES131)).encode()
    monkeypatch.setattr(ut, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(ut, "download_existing_blobs", lambda *a, **k: [("universal/prep/batch_0.npz", raw.getvalue())])
    monkeypatch.setattr(ut, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "f" * 40)
    version = "c-w1-research-extratrees_noetf" if research_arm else "c-w1"
    fields = dict(
        feature_semantic_version=FEATURE131_SEMANTIC, batch_count=1, models_filter=list(models), skip_feature_pool=True,
        feature_release_mode="approved_full131_v1", train_start=DAYS[0], train_end=DAYS[39], test_start=DAYS[45],
        test_end=DAYS[59], gcs_prefix="universal", window_id=1, skip_weekly_backup=True, generation_mode="purged_oof",
        cohort_id="c", fold_id="w1", output_model_version=version, fold_model_cpcv="outer_test_date_panel",
        disable_stale_prep_guard=True)
    fields.update(overrides)
    return ut.train_universal_from_gcs(ut.UniversalTrainRequest(**fields),
                                       **({"research_arm": research_arm} if research_arm else {}))


def _oof(raw):
    npz = np.load(io.BytesIO(raw), allow_pickle=True)
    return npz, json.loads(str(npz["metadata"]))


def _stable(raw):
    """OOF bytes minus wall-clock fields: the scores, rows and contract checksum."""
    npz, meta = _oof(raw)
    return meta["contract_checksum"], np.round(npz["raw_scores"], 8).tobytes(), npz["symbols"].tolist()


def test_formal_run_writes_the_same_objects_with_and_without_a_research_arm_in_the_bucket(monkeypatch):
    formal = Bucket()
    _run(monkeypatch, formal)
    shared = Bucket()
    _run(monkeypatch, shared)
    formal_keys = set(shared.values)
    _run(monkeypatch, shared, research_arm=SPEC)
    # The arm adds objects only under its research prefix and never rewrites a formal object.
    added = set(shared.values) - formal_keys
    assert added and all(key.startswith("research_ab/c/") for key in added)
    assert set(formal.values) == formal_keys
    for key in formal_keys:
        if key.startswith("universal/oof/") and key.endswith(".npz"):
            assert _stable(shared.values[key]) == _stable(formal.values[key])
    oof_key = "universal/oof/c/w1/extratrees.npz"
    assert _stable(shared.values[oof_key]) == _stable(formal.values[oof_key])


def test_research_arm_oof_is_aliased_transformed_and_research_prefixed(monkeypatch):
    formal = Bucket()
    _run(monkeypatch, formal)
    bucket = Bucket()
    _run(monkeypatch, bucket, research_arm=SPEC)
    keys = set(bucket.values) - {"universal/prep/feature_names.json"}
    assert keys and all(key.startswith("research_ab/c/") for key in keys)
    arm_npz, meta = _oof(bucket.values["research_ab/c/oof/c/w1/extratrees_noetf.npz"])
    base_npz, _ = _oof(formal.values["universal/oof/c/w1/extratrees.npz"])
    assert meta["model_name"] == "ExtraTrees_NOETF"
    receipt = meta["split_metadata"]["research_arm"]
    assert receipt["compare_to"] == "ExtraTrees" and receipt["data_transform"]["transform"] == "exclude_etf"
    arm_symbols = set(arm_npz["symbols"].astype(str).tolist())
    assert not any(s.startswith("00") for s in arm_symbols)
    base_symbols = base_npz["symbols"].astype(str)
    assert len(arm_npz["symbols"]) == int((~np.char.startswith(base_symbols, "00")).sum())
    assert any(key.startswith("research_ab/c/models/extratrees_noetf/") for key in keys)


@pytest.mark.parametrize("override", [{"models_filter": ["ExtraTrees", "RandomForest"]}, {"test_end": None},
                                      {"followup_webhook_url": "https://example.invalid/hook"}])
def test_research_arm_refuses_anything_but_a_one_model_walk_forward_fold(monkeypatch, override):
    with pytest.raises(ValueError, match="research_arm_requires_one_model_walk_forward_fold"):
        _run(monkeypatch, Bucket(), research_arm=SPEC, **override)


def test_research_arm_spec_outside_the_research_prefix_is_rejected(monkeypatch):
    with pytest.raises(ValueError, match="research_arm_spec_invalid"):
        _run(monkeypatch, Bucket(), research_arm={**SPEC, "output_prefix": "universal"})


def test_regime_split_reports_own_and_paired_rows_per_regime():
    rng = np.random.default_rng(3)
    days = DAYS[:6]
    syms = [str(1100 + i) for i in range(10)]
    dates = np.repeat(days, len(syms))
    symbols = np.tile(syms, len(days))
    targets = rng.normal(size=len(dates))
    control = {"raw_scores": targets, "targets": targets, "dates": dates, "symbols": symbols}
    keep = symbols != "1100"
    arm = {"raw_scores": -targets[keep], "targets": targets[keep], "dates": dates[keep], "symbols": symbols[keep]}
    out = rda.regime_split_metrics(arm, control, {days[0]: "bull", days[1]: "bull", days[2]: "bear"})
    assert out["rows"] == {"arm": 54, "control": 60, "paired": 54}
    table = out["by_regime"]
    assert set(table) == {"bull", "bear", rda.UNLABELED}
    assert table["bull"]["control_paired"] == {"days": 2, "mean_ic": pytest.approx(1.0)}
    assert table["bull"]["arm_paired"]["mean_ic"] == pytest.approx(-1.0)
    assert table[rda.UNLABELED]["arm_own"]["days"] == 3


def test_regime_split_constant_scores_have_no_ic():
    dates = np.repeat(DAYS[:2], 50)
    symbols = np.tile([str(1100 + i) for i in range(50)], 2)
    targets = np.tile(np.arange(50.0), 2)
    constant = {"raw_scores": np.ones(100), "targets": targets, "dates": dates, "symbols": symbols}
    tied = {"raw_scores": np.tile(np.repeat([0.0, 1.0], 25), 2), "targets": targets, "dates": dates,
            "symbols": symbols}
    table = rda.regime_split_metrics(constant, tied, {})["by_regime"][rda.UNLABELED]
    assert table["arm_own"] == {"days": 0, "mean_ic": None}
    assert table["control_own"]["mean_ic"] == pytest.approx(12.5 / np.sqrt((50 ** 2 - 1) / 12), abs=1e-9)
