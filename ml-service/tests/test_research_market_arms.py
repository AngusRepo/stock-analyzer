"""C28-11 market research arms (GNN / TimeXer / iTransformer): the W4(a) contract's blocks, joined by date with
no look-ahead, reach only a research arm's own inputs; the formal trainers never see them."""
from __future__ import annotations

import asyncio
import json
from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pytest

from app import market_conditioner as mc
from app import research_ab_runner as rr
from app import research_arms as ra
from app import research_market_arms as rma
from app.formal_feature_contract import FEATURE131_SEMANTIC, FEATURES131

MARKET_ARMS = {"GNN_MKT0": ("GNN", "mkt0"), "GNN_MKT9": ("GNN", "mkt9"), "GNN_MKT16": ("GNN", "mkt16"),
               "iTransformer_MKT9": ("iTransformer", "mkt9"), "iTransformer_MKT16": ("iTransformer", "mkt16"),
               "TimeXer_MKT9": ("TimeXer", "mkt9"), "TimeXer_MKT16": ("TimeXer", "mkt16")}


def _days(n=80, start="2026-01-01"):
    first = date.fromisoformat(start)
    return [str(first + timedelta(days=i)) for i in range(n)]


def _declared_columns(block):
    declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
    return [name for name, row in declared.items() if row.get("status") == "available" and row.get("block") == block
            and name not in FEATURES131]


def blocks(days, *, seed=0, leading_nulls=3, gap=(20, 23)):
    """Sealed synthetic blocks over `days`: history, capture_extra (null_fill-null columns get leading nulls and a
    gap, like the capture's warm-up and low-coverage days) and the formal history block."""
    rng = np.random.default_rng(seed)
    out = {}
    for name in ("history", "capture_extra"):
        columns = _declared_columns(name)
        values = {day: [float(v) for v in rng.normal(size=len(columns))] for day in days}
        if name == "capture_extra":
            declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
            for j, column in enumerate(columns):
                if declared[column].get("null_fill", 0.0) is None:
                    for i, day in enumerate(days):
                        if i < leading_nulls or gap[0] <= i < gap[1]:
                            values[day][j] = None
        out[name] = mc.seal_block(name, columns, values)
    formal = rma.formal_market_columns()
    out[rma.FORMAL_HISTORY_BLOCK] = mc.seal_block(
        rma.FORMAL_HISTORY_BLOCK, formal, {day: [float(v) for v in rng.normal(size=len(formal))] for day in days})
    return out


# ------------------------------------------------------------------------------------------------ registry
def test_market_arms_registered_on_their_own_family_and_function():
    arms = ra.validate_registry()
    for alias, (base, arm) in MARKET_ARMS.items():
        assert arms[alias].base_model == base and arms[alias].market_arm == arm
        assert arms[alias].paired_with == base  # compared with its own formal family
        assert arms[alias].data_transform is None and not arms[alias].payload_config
    assert arms["TimeXer_MKT9"].modal_function == ra.TIMEXER_FUNCTION
    assert ra.function_timeout_s(ra.TIMEXER_FUNCTION) == 10800 > ra.function_timeout_s(ra.GPU_FUNCTION)
    assert arms["GNN_MKT9"].modal_function == arms["iTransformer_MKT9"].modal_function == ra.GPU_FUNCTION
    assert not any(arm.base_model == "PatchTST" and arm.market_arm for arm in arms.values())


@pytest.mark.parametrize("base,arm,why", [("iTransformer", "mkt0", "research_market_arm_is_formal"),
                                          ("PatchTST", "mkt9", "research_market_base_unsupported"),
                                          ("TabM", "mkt9", "research_market_base_unsupported"),
                                          ("GNN", "mkt99", "market_conditioner_arm_unknown")])
def test_market_arm_on_a_family_where_it_means_nothing_is_rejected(base, arm, why):
    entry = ra.ResearchArm("X_RMKT", base, "x", "x", market_arm=arm)
    with pytest.raises(ValueError, match=why):
        ra.validate_registry({"X_RMKT": entry})


def test_market_arm_cannot_combine_with_a_transform_or_a_challenger_key():
    for entry in (ra.ResearchArm("X_RMKT", "GNN", "x", "x", market_arm="mkt9", data_transform="exclude_etf"),
                  ra.ResearchArm("X_RMKT", "GNN", "x", "x", market_arm="mkt9",
                                 payload_config={"market_conditioner_arm": "mkt9"})):
        with pytest.raises(ValueError, match="research_arm_market_combined"):
            ra.validate_registry({"X_RMKT": entry})
    entry = ra.ResearchArm("X_RMKT", "GNN", "x", "x", payload_config={ra.MARKET_PAYLOAD_KEY: {}})
    with pytest.raises(ValueError, match="payload_key_reserved"):
        ra.validate_registry({"X_RMKT": entry})


def test_spec_names_the_market_arm_only_for_a_market_arm():
    assert ra.research_arm_spec("GNN_MKT16", cohort_id="c")["market_arm"] == "mkt16"
    assert "market_arm" not in ra.research_arm_spec("GNN_LEAKY", cohort_id="c")


def test_conditioner_only_reaches_a_market_arm_payload():
    fold = {"cohort_id": "c", "output_model_version": "c-w0"}
    conditioner, _ = rma.conditioner_for("GNN", "mkt9", blocks(_days()))
    arm = ra.arm_payload(fold, "GNN_MKT9", family_payload={})
    assert ra.market_conditioner({**arm, ra.MARKET_PAYLOAD_KEY: conditioner}) is conditioner
    assert ra.market_conditioner(fold) is None
    with pytest.raises(ValueError, match="outside_market_arm"):  # a formal payload never carries one
        ra.market_conditioner({**fold, ra.MARKET_PAYLOAD_KEY: conditioner})
    with pytest.raises(ValueError, match="outside_market_arm"):  # nor does another research arm
        ra.market_conditioner({**ra.arm_payload(fold, "GNN_LEAKY", family_payload={}), ra.MARKET_PAYLOAD_KEY: conditioner})
    with pytest.raises(ValueError, match="research_market_conditioner_missing"):
        ra.market_conditioner(arm)
    with pytest.raises(ValueError, match="research_market_conditioner_missing"):  # another arm's conditioner
        ra.market_conditioner({**ra.arm_payload(fold, "GNN_MKT16", family_payload={}), ra.MARKET_PAYLOAD_KEY: conditioner})


# ------------------------------------------------------------------------------------------- PIT and values
def test_variates_are_the_arms_market_columns():
    assert rma.variate_columns("mkt9") == [*rma.formal_market_columns(), *mc.arm_columns("mkt9")[0]]
    assert set(rma.formal_market_columns()) == {"advance_ratio", "us_sentiment_score"}
    assert len(rma.variate_columns("mkt9")) == 9 and len(rma.variate_columns("mkt16")) == 16
    assert len(mc.arm_feature_names("mkt9")) == 138 and len(mc.arm_feature_names("mkt0")) == 129


def test_a_null_cell_takes_only_an_earlier_value():
    days = _days()
    b = blocks(days)
    conditioner, _ = rma.conditioner_for("TimeXer", "mkt16", b)
    name = "foreign_net_5d_market"
    daily, receipt = rma.filled_daily(conditioner, [name])
    position = b["capture_extra"]["columns"].index(name)
    raw = [b["capture_extra"]["values"][day][position] for day in days]
    assert [daily[name][day] for day in days[:3]] == [0.0, 0.0, 0.0]  # before the first value
    assert all(daily[name][days[i]] == raw[19] for i in range(20, 23))  # the gap keeps the last earlier value
    assert receipt["null_cells_filled"][name] == {"forward": 3, "zero": 3}
    # No look-ahead: changing every value after day k leaves every filled value up to k unchanged.
    for k in (2, 21, 40):
        later = json.loads(json.dumps(b))
        for day in days[k + 1:]:
            later["capture_extra"]["values"][day] = [None if v is None else v + 100.0
                                                    for v in later["capture_extra"]["values"][day]]
        later["capture_extra"] = mc.seal_block("capture_extra", later["capture_extra"]["columns"],
                                               later["capture_extra"]["values"])
        moved, _ = rma.conditioner_for("TimeXer", "mkt16", later)
        again, _ = rma.filled_daily(moved, [name])
        assert [again[name][d] for d in days[:k + 1]] == [daily[name][d] for d in days[:k + 1]]


@pytest.mark.parametrize("arm,width", [("mkt0", 129), ("mkt9", 138), ("mkt16", 145)])
def test_timexer_exogenous_is_the_formal_matrix_plus_the_block_by_date(arm, width):
    days = _days()
    b = blocks(days)
    conditioner, _ = rma.conditioner_for("TimeXer", arm, b)
    rng = np.random.default_rng(3)
    row_days = np.asarray([days[i] for i in rng.integers(0, len(days), 300)])
    X = rng.normal(size=(300, 131)).astype(np.float32)
    out, names, receipt = rma.apply_sequence_exogenous(X, row_days, conditioner)
    assert out.shape == (300, width) and names == mc.arm_feature_names(arm) and np.isfinite(out).all()
    add, drop = mc.arm_columns(arm)
    keep = [i for i, n in enumerate(FEATURES131) if n not in drop]
    np.testing.assert_array_equal(out[:, :len(keep)], X[:, keep])
    daily, _ = rma.filled_daily(conditioner, add)
    for j, name in enumerate(add):
        expected = np.asarray([daily[name][d] for d in row_days], dtype=np.float32)
        np.testing.assert_array_equal(out[:, len(keep) + j], expected)
    assert receipt["feature_count"] == width


def test_itransformer_variates_align_to_the_calendar_and_never_fill_an_uncovered_date():
    days = _days()
    conditioner, why = rma.conditioner_for("iTransformer", "mkt16", blocks(days))
    assert why is None and rma.FORMAL_HISTORY_BLOCK in conditioner["blocks"]
    series, receipt = rma.variate_series(conditioner, days[10:30])
    assert len(series) == 16 and all(len(v) == 20 for v in series.values())
    assert all(rma.is_market_variate(uid) for uid in series)
    position = conditioner["blocks"]["history"]["columns"].index("us_vix")
    assert series["__mkt__us_vix"] == [conditioner["blocks"]["history"]["values"][d][position] for d in days[10:30]]
    with pytest.raises(ValueError, match="market_conditioner_dates_uncovered"):
        rma.variate_series(conditioner, [*days[-3:], "2027-01-01"])
    assert receipt["variates"] == rma.variate_columns("mkt16")


def test_an_unbuildable_block_refuses_only_the_arms_that_need_it():
    b = blocks(_days())
    assert rma.conditioner_for("iTransformer", "mkt9", {k: v for k, v in b.items() if k != rma.FORMAL_HISTORY_BLOCK})[1]
    assert rma.conditioner_for("GNN", "mkt16", {**b, "capture_extra": {"error": "x"}})[1].startswith(
        "market_conditioner_block_unavailable:capture_extra")
    assert rma.conditioner_for("GNN", "mkt9", {**b, "capture_extra": {"error": "x"}})[1] is None
    assert rma.conditioner_for("GNN", "mkt0", {"error": "down"})[0]["blocks"] == {}  # nothing to join


# ------------------------------------------------------------------------------------------------ TimeXer
def _timexer_inputs(tmp_path, days):
    from app.timexer_runtime import ARCHITECTURE, OFFICIAL_COMMIT
    rng = np.random.default_rng(11)
    records, symbols, rows = [], [], []
    for symbol in ("1101", "2330"):
        close = (100 * np.exp(np.cumsum(rng.normal(0, 0.02, len(days))))).astype(np.float32)
        opening = (close * (1 + rng.normal(0, 0.005, len(days)))).astype(np.float32)
        records.append({"symbol": symbol, "dates": list(days), "close": close.tolist(), "open": opening.tolist()})
        symbols += [symbol] * len(days)
        rows.append(rng.random((len(days), 131), dtype=np.float32))
    (tmp_path / "features-ready/prep").mkdir(parents=True)
    np.savez(tmp_path / "features-ready/prep/batch_0.npz", symbols=np.array(symbols),
             dates=np.asarray(list(days) * 2), X=np.concatenate(rows))
    (tmp_path / "sequence/prep").mkdir(parents=True)
    np.savez(tmp_path / "sequence/prep/batch_0.npz", sequence_records=np.array(records, dtype=object))
    (tmp_path / "canonical/prep").mkdir(parents=True)
    (tmp_path / "canonical/prep/symbol_market.json").write_text(json.dumps({"1101": "TWSE", "2330": "TWSE"}))
    settings = dict(ARCHITECTURE, official_commit=OFFICIAL_COMMIT, feature_history_schema=FEATURE131_SEMANTIC)
    return {"settings": settings, "exogenous": True, "train_start": days[0], "test_end": days[-1]}


def test_timexer_windows_are_the_formal_windows_with_the_block_in_x(tmp_path):
    pytest.importorskip("torch")
    from app import timexer_training as tt
    days = _days(200)
    job = _timexer_inputs(tmp_path, days)
    formal_series, formal_rows, formal_cov = tt.load_windows(tmp_path, dict(job))
    conditioner, _ = rma.conditioner_for("TimeXer", "mkt16", blocks(days))
    arm_job = {**job, "market_conditioner": conditioner}
    series, rows, coverage = tt.load_windows(tmp_path, arm_job)
    assert rows == formal_rows and coverage == formal_cov  # same windows, same labels
    assert all(s["X"].shape[1] == 145 for s in series) and arm_job["exogenous_names"] == mc.arm_feature_names("mkt16")
    for formal, arm in zip(formal_series, series):
        np.testing.assert_array_equal(arm["X"][:, :131], formal["X"])
        np.testing.assert_array_equal(arm["feature_indices"], formal["feature_indices"])
    report = tt.market_report(arm_job)
    assert report["arm"] == "mkt16" and report["feature_count"] == 145
    with pytest.raises(ValueError, match="timexer_market_arm_requires_exo131"):
        tt.load_windows(tmp_path, {**arm_job, "exogenous": False})


def test_timexer_model_takes_the_arm_width_and_the_formal_default_is_unchanged():
    torch = pytest.importorskip("torch")
    from app.timexer_runtime import ARCHITECTURE, OFFICIAL_COMMIT, official_model
    settings = dict(ARCHITECTURE, official_commit=OFFICIAL_COMMIT, feature_history_schema=FEATURE131_SEMANTIC)
    torch.manual_seed(0)
    formal = official_model(settings, True)
    torch.manual_seed(0)
    same = official_model(settings, True, exogenous_count=None)
    assert all(torch.equal(a, b) for a, b in zip(formal.state_dict().values(), same.state_dict().values()))
    arm = official_model(settings, True, exogenous_count=145).eval()
    with torch.no_grad():
        assert arm(torch.zeros(2, 168, 146), None, None, None).shape[0] == 2
    with pytest.raises(ValueError, match="exogenous_count_without_exogenous"):
        official_model(settings, False, exogenous_count=145)


# ------------------------------------------------------------------------------------------------ iTransformer
class _Blob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def exists(self):
        return self.name in self.store

    def download_as_text(self):
        return self.store[self.name].decode()

    def download_as_bytes(self):
        return self.store[self.name]

    def upload_from_string(self, body, content_type=None, if_generation_match=None):
        self.store[self.name] = body if isinstance(body, bytes) else body.encode()


class _Bucket:
    def __init__(self, store):
        self.store = store

    def blob(self, name):
        return _Blob(self.store, name)


def _nf_case(monkeypatch, payload, days, n=12):
    from app import neuralforecast_sequence_runtime as nfr, nf_artifact_safe
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "a" * 40)
    monkeypatch.setattr(nf_artifact_safe, "serialize_nf_safetensors_zip", lambda nf: b"fake-nf-safetensors-zip")
    rng = np.random.default_rng(5)
    records = []
    for i in range(n):
        close = (50 * np.exp(np.cumsum(rng.normal(0, 0.02, len(days))))).tolist()
        records.append({"symbol": f"{1101 + i}", "dates": list(days), "close": close,
                        "open": [c * 1.001 for c in close], "market": "LISTED"})
    store = {"prep/x/prep/symbol_market.json": json.dumps({r["symbol"]: "LISTED" for r in records}).encode()}
    seen = {"train": None, "context": []}

    def fake_train(rows, **kw):
        seen["train"] = (list(rows), kw["n_series"])
        return SimpleNamespace(save=lambda path, **k: __import__("pathlib").Path(path).mkdir(parents=True)), None

    def fake_predict(nf, df, horizon_idx, model_name=None):
        seen["context"].append(df.copy())
        return {str(uid): float(g["y"].iloc[-1]) * 1.01 for uid, g in df.groupby("unique_id")}, model_name
    monkeypatch.setattr(nfr, "_train_nf", fake_train)
    monkeypatch.setattr(nfr, "_predict_horizon_by_id_with_column", fake_predict)
    options = nfr._resolve_nf_training_options({"oof_training_history_mode": "full_pit_history"}, "iTransformer")
    out = nfr._train_dense_purged_oof(payload, model_name="iTransformer", cfg=nfr.MODEL_CONFIG["iTransformer"],
                                      bucket=_Bucket(store), records=records, version="v", seq_len=8, pred_len=5,
                                      max_steps=1, batch_size=4, seed=1, max_series=0, gcs_prefix="prep/x",
                                      training_options=options)
    return out, seen, store


def test_itransformer_market_tokens_join_training_and_every_context_but_are_never_scored(monkeypatch):
    days = _days(80)
    fold = {"cohort_id": "c", "fold_id": "w0", "window_id": 0, "output_model_version": "c-w0",
            "train_start": days[10], "train_end": days[50], "test_start": days[56], "test_end": days[70],
            "generation_mode": "purged_oof", "feature_semantic_version": FEATURE131_SEMANTIC}
    formal, formal_seen, formal_store = _nf_case(monkeypatch, dict(fold), days)
    conditioner, _ = rma.conditioner_for("iTransformer", "mkt9", blocks(days))
    payload = {**ra.arm_payload(fold, "iTransformer_MKT9", family_payload={}), ra.MARKET_PAYLOAD_KEY: conditioner}
    out, seen, store = _nf_case(monkeypatch, payload, days)
    stock_rows = [r for r in seen["train"][0] if not rma.is_market_variate(r["unique_id"])]
    market_rows = [r for r in seen["train"][0] if rma.is_market_variate(r["unique_id"])]
    assert stock_rows == formal_seen["train"][0]  # the stock panel is the formal one
    assert seen["train"][1] == formal_seen["train"][1] + 9
    calendar = out["research_market"]["train_calendar"]
    train_days = days[days.index(calendar[0]):days.index(calendar[1]) + 1]
    series, _ = rma.variate_series(conditioner, train_days, train_dates=train_days)
    assert sorted({r["unique_id"] for r in market_rows}) == sorted(series)
    assert [r["y"] for r in market_rows if r["unique_id"] == "__mkt__us_vix"] == series["__mkt__us_vix"]
    assert max(calendar[:2]) <= fold["train_end"]  # training never sees a test-period market value
    for formal_df, df in zip(formal_seen["context"], seen["context"]):
        mkt = df["unique_id"].str.startswith(rma.SEQUENCE_VARIATE_PREFIX)
        assert df[~mkt].reset_index(drop=True).equals(formal_df.reset_index(drop=True))
        assert df[mkt]["unique_id"].nunique() == 9 and (df[mkt].groupby("unique_id").size() == 8).all()
    oof = np.load(__import__("io").BytesIO(store[out["oof_artifact"]["path"]]), allow_pickle=True)
    assert not any(rma.is_market_variate(s) for s in oof["symbols"])
    assert out["oof_artifact"]["path"].startswith("research_ab/c/oof/c/w0/itransformer_mkt9")
    assert all(not k.startswith("research_ab/") for k in formal_store if k != "prep/x/prep/symbol_market.json")
    assert "research_market" not in formal


def test_itransformer_context_market_window_ends_on_the_signal_date(monkeypatch):
    days = _days(80)
    fold = {"cohort_id": "c", "fold_id": "w0", "window_id": 0, "output_model_version": "c-w0",
            "train_start": days[10], "train_end": days[50], "test_start": days[56], "test_end": days[70],
            "generation_mode": "purged_oof", "feature_semantic_version": FEATURE131_SEMANTIC}
    conditioner, _ = rma.conditioner_for("iTransformer", "mkt9", blocks(days))
    payload = {**ra.arm_payload(fold, "iTransformer_MKT9", family_payload={}), ra.MARKET_PAYLOAD_KEY: conditioner}
    out, seen, _ = _nf_case(monkeypatch, payload, days)
    test_days = [d for d in days if fold["test_start"] <= d <= fold["test_end"]]
    position = conditioner["blocks"]["history"]["columns"].index("us_vix")
    stats = out["research_market"]["variate_scaling_stats"]["us_vix"]  # train-date stats, applied unchanged
    assert out["research_market"]["variate_scaling_train_range"][1] <= fold["train_end"]
    for signal_date, df in zip(test_days, seen["context"]):
        vix = df[df["unique_id"] == "__mkt__us_vix"].sort_values("ds")["y"].tolist()
        i = days.index(signal_date)
        raw = [conditioner["blocks"]["history"]["values"][d][position] for d in days[i - 7:i + 1]]
        assert vix == pytest.approx([(v - stats["mean"]) / stats["std"] for v in raw], abs=1e-12)


def test_itransformer_variate_scaling_reads_the_train_dates_only():
    days = _days(60)
    sealed = blocks(days)
    conditioner, _ = rma.conditioner_for("iTransformer", "mkt9", sealed)
    series, receipt = rma.variate_series(conditioner, days, train_dates=days[:40])
    changed = {}
    for name, block in sealed.items():  # the post-train values change: the scaling and train inputs do not
        values = {day: (row if day <= days[39] else [None if v is None else v * 7 + 3 for v in row])
                  for day, row in block["values"].items()}
        changed[name] = mc.seal_block(name, block["columns"], values)
    later, _ = rma.conditioner_for("iTransformer", "mkt9", changed)
    later2, receipt2 = rma.variate_series(later, days, train_dates=days[:40])
    assert receipt2["variate_scaling_stats"] == receipt["variate_scaling_stats"]
    assert any(later2[uid][40:] != series[uid][40:] for uid in series)
    for uid in series:
        assert later2[uid][:40] == series[uid][:40]
        train = np.asarray(series[uid][:40])
        assert abs(train.mean()) < 1e-9 and (train.std() == 0 or abs(train.std() - 1) < 1e-9)


# ------------------------------------------------------------------------------------------------ GNN
def _gnn_panel(days, n=20, seed=2):
    rng = np.random.default_rng(seed)
    rows = len(days) * n
    return SimpleNamespace(
        X=rng.normal(size=(rows, 131)).astype(np.float32), y=rng.random(rows).astype(np.float32),
        target_returns=rng.normal(size=rows).astype(np.float32), dates=np.repeat(days, n),
        label_known_dates=np.repeat([str(date.fromisoformat(d) + timedelta(days=5)) for d in days], n),
        sectors=np.tile(["A", "B"], rows // 2), symbols=np.tile([str(1101 + i) for i in range(n)], len(days)),
        markets=np.repeat("LISTED", rows))


def _gnn_run(monkeypatch, payload, data):
    pytest.importorskip("torch_geometric")
    import torch
    torch.set_num_threads(2)
    from app import gnn_training as gnn
    from app import oof_lineage
    saved = {}
    monkeypatch.setattr(gnn, "_get_bucket", lambda: object())
    monkeypatch.setattr(gnn, "collect_prep_lineage", lambda *a, **k: {})
    monkeypatch.setattr(gnn, "_load_npz_batches", lambda *a, **k: (
        data.X, data.y, data.target_returns, data.dates, data.sectors, data.symbols, data.markets,
        data.label_known_dates, {"prep_objects": 0, "prep_bytes": 0}))
    monkeypatch.setattr(gnn, "_load_feature_names", lambda *a, **k: list(FEATURES131))
    real_graphs = getattr(gnn._build_graph_snapshots, "real", gnn._build_graph_snapshots)

    def graphs(groups, *, x, **kw):
        snapshots, report = real_graphs(groups, x=x, **kw)
        saved.setdefault("edges", []).append([e.tolist() for _, e in snapshots])
        return snapshots, report
    graphs.real = real_graphs
    monkeypatch.setattr(gnn, "_build_graph_snapshots", graphs)

    def save(*, models_by_seed, metadata, folder, **kw):
        assert len(models_by_seed) == 3
        saved.update(folder=folder, metadata=metadata)
        return {"artifact_path": folder + "/m.pt", "metadata_path": folder + "/m.json", "checksum": "x",
                "metadata": metadata}
    monkeypatch.setattr(gnn, "_save_artifact", save)
    monkeypatch.setattr(oof_lineage, "save_oof_prediction_artifact",
                        lambda **kw: saved.update(oof=kw) or {"path": kw["gcs_prefix"] + "/oof.npz"})
    return gnn.train_graphsage_universal(payload), saved


@pytest.mark.parametrize("alias,width", [("GNN_MKT0", 129), ("GNN_MKT9", 138), ("GNN_MKT16", 145)])
def test_gnn_market_arm_changes_node_features_only(monkeypatch, alias, width):
    days = _days(70)
    data = _gnn_panel(days)
    fold = {"cohort_id": "c", "fold_id": "w0", "output_model_version": "c-w0", "gcs_prefix": "prep/x",
            "generation_mode": "purged_oof", "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_release_mode": "approved_full131_v1", "epochs": 1, "seed": 42}
    formal, formal_saved = _gnn_run(monkeypatch, dict(fold), data)
    conditioner, _ = rma.conditioner_for("GNN", ra.RESEARCH_ARMS[alias].market_arm, blocks(days))
    payload = {**ra.arm_payload(fold, alias, family_payload={}), ra.MARKET_PAYLOAD_KEY: conditioner}
    arm, arm_saved = _gnn_run(monkeypatch, payload, data)
    assert arm_saved["edges"] == formal_saved["edges"]  # the formal date graphs
    assert arm_saved["metadata"]["architecture"]["n_features"] == width
    assert formal_saved["metadata"]["architecture"]["n_features"] == 131
    assert arm_saved["metadata"]["feature_names"] == mc.arm_feature_names(ra.RESEARCH_ARMS[alias].market_arm)
    assert formal_saved["metadata"]["feature_policy"]["feature_policy_type"] == "formal131_full_tabular"
    assert arm_saved["metadata"]["feature_policy"]["feature_policy_type"] == "market_conditioner_ablation_tabular"
    assert arm_saved["folder"] == "research_ab/c/models/" + alias.lower()
    assert arm_saved["oof"]["gcs_prefix"] == "research_ab/c" and arm_saved["oof"]["model_name"] == alias
    assert formal_saved["oof"]["gcs_prefix"] == "prep/x" and formal_saved["oof"]["model_name"] == "GNN"
    assert formal_saved["folder"] == "universal/gnn" and "research_market" not in formal
    assert arm["research_market"]["graph_edges"] == "formal131_standardized_columns"
    # The formal medians/scales of the kept columns are the arm's.
    keep = [i for i, n in enumerate(FEATURES131) if n not in mc.arm_columns(ra.RESEARCH_ARMS[alias].market_arm)[1]]
    fs, as_ = formal_saved["metadata"]["feature_standardization"], arm_saved["metadata"]["feature_standardization"]
    assert as_["medians"][:len(keep)] == [fs["medians"][i] for i in keep]


# ------------------------------------------------------------------------------------------------ runner
def test_cohort_blocks_come_only_from_the_prep_manifest_the_folds_read(monkeypatch):
    from app import research_data_arms
    built = []
    monkeypatch.setattr(research_data_arms, "prep_manifest",
                        lambda bucket, prefix: {"manifest_checksum": "now", "prefix": prefix})
    monkeypatch.setattr(rma, "build_blocks", lambda bucket, manifest, *, with_formal_history:
                        built.append((manifest["prefix"], with_formal_history)) or {"history": {}})
    request = {"fold_payloads": [{"prep_gcs_prefix": "prep/x"}]}
    for expected in (None, "then"):  # missing or rebuilt since the folds read it: no block is built
        with pytest.raises(ValueError, match="research_market_prep_manifest_not_the_cohorts"):
            rma.cohort_blocks(object(), {**request, **({"prep_manifest_checksum": expected} if expected else {})},
                              ["GNN"])
    assert not built
    assert rma.cohort_blocks(object(), {**request, "prep_manifest_checksum": "now"}, ["GNN", "iTransformer"])
    assert built == [("prep/x", True)]


def _bucket(values=None):
    from tests.test_research_ab_runner import Bucket
    return Bucket(values)


def _request(arms, folds=("w0",)):
    fold_payloads = [{"cohort_id": "c", "fold_id": f, "window_id": int(f[1:]), "output_model_version": f"c-{f}",
                      "prep_gcs_prefix": "prep/x"} for f in folds]
    return {"cohort_id": "c", "manifest_path": "m.json", "manifest_checksum": "x", "arms": list(arms),
            "fold_payloads": fold_payloads, "family_payloads": {}}


def _go(req, bucket, *, market_blocks, seconds=10.0):
    from tests.test_research_ab_runner import Clock, family_loader, launcher
    clock = Clock()
    launch, calls, _ = launcher(bucket, clock, seconds=seconds)
    out = asyncio.run(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                             load_family_oof=family_loader(), market_blocks=market_blocks))
    return out, calls


def test_runner_builds_the_blocks_once_after_the_gate_and_hands_each_market_arm_its_conditioner():
    bucket = _bucket({"r33/monthly_candidates/c/bundle.json": b"{}"})
    asked = []

    async def market_blocks(bases):
        asked.append(bases)
        return blocks(_days())
    out, calls = _go(_request(["GNN_LEAKY", "GNN_MKT9", "iTransformer_MKT16", "TimeXer_MKT9"]), bucket,
                     market_blocks=market_blocks)
    assert asked == [["GNN", "TimeXer", "iTransformer"]]
    assert out["receipt_status"] == {"ready": 4}
    by_alias = {c[1]: c for c in calls}
    assert ra.MARKET_PAYLOAD_KEY not in by_alias["GNN_LEAKY"][3]
    for alias in ("GNN_MKT9", "iTransformer_MKT16", "TimeXer_MKT9"):
        conditioner = by_alias[alias][3][ra.MARKET_PAYLOAD_KEY]
        assert ra.market_conditioner(by_alias[alias][3]) is conditioner
    assert by_alias["TimeXer_MKT9"][0] == ra.TIMEXER_FUNCTION
    stored = json.loads(bucket.values["research_ab/c/request.json"])
    assert ra.MARKET_PAYLOAD_KEY not in json.dumps(stored)  # a rerun rebuilds it from the sealed capture
    receipt = json.loads(bucket.values[rr.receipt_path("c", "GNN_MKT9", "w0")])
    assert receipt["market_arm"] == "mkt9" and receipt["compare_to"] == "GNN"
    run = json.loads(bucket.values[rr.run_path("c")])
    assert run["market_blocks"]["history"]["block_sha256"] == blocks(_days())["history"]["block_sha256"]


def test_unbuildable_blocks_fail_only_the_market_arms_and_never_launch_them():
    bucket = _bucket({"r33/monthly_candidates/c/bundle.json": b"{}"})

    async def market_blocks(bases):
        raise RuntimeError("capture unreadable")
    out, calls = _go(_request(["GNN_LEAKY", "GNN_MKT9", "GNN_MKT0"]), bucket, market_blocks=market_blocks)
    assert [c[1] for c in calls] == ["GNN_LEAKY", "GNN_MKT0"]  # mkt0 joins no block
    receipt = json.loads(bucket.values[rr.receipt_path("c", "GNN_MKT9", "w0")])
    assert receipt["status"] == "failed" and "capture unreadable" in receipt["error"]
    assert out["receipt_status"] == {"ready": 2, "failed": 1}


def test_no_market_arm_or_an_unsettled_formal_run_builds_nothing():
    asked = []

    async def market_blocks(bases):
        asked.append(bases)
        return {}
    _go(_request(["GNN_LEAKY"]), _bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), market_blocks=market_blocks)
    req = {**_request(["GNN_MKT9"]), "research_arms_max_wait_s": 1}
    out, calls = _go(req, _bucket(), market_blocks=market_blocks)
    assert asked == [] and calls == [] and out["receipt_status"] == {"skipped_formal_not_settled": 1}


def test_a_timexer_fold_starts_only_when_its_three_hour_timeout_fits():
    from tests.test_research_ab_runner import Clock, family_loader, launcher
    bucket = _bucket({"r33/monthly_candidates/c/bundle.json": b"{}"})
    clock = Clock()
    fits_gpu = ra.function_timeout_s(ra.GPU_FUNCTION) + rr.LAUNCH_MARGIN_S + 60
    deadline = rr.datetime.fromtimestamp(clock.t + fits_gpu, tz=rr.timezone.utc).isoformat()
    launch, calls, _ = launcher(bucket, clock, seconds=10)

    async def market_blocks(bases):
        return blocks(_days())
    req = {**_request(["GNN_MKT9", "TimeXer_MKT9"]), "research_arms_deadline_utc": deadline}
    asyncio.run(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                       load_family_oof=family_loader(), market_blocks=market_blocks))
    assert [c[1] for c in calls] == ["GNN_MKT9"]
    receipt = json.loads(bucket.values[rr.receipt_path("c", "TimeXer_MKT9", "w0")])
    assert receipt["status"] == "skipped_deadline"


def test_block_sha_is_bound_into_every_conditioner():
    b = blocks(_days())
    tampered = json.loads(json.dumps(b))
    tampered["history"]["values"][_days()[5]][0] += 1.0
    conditioner, _ = rma.conditioner_for("TimeXer", "mkt9", tampered)
    with pytest.raises(ValueError, match="block_checksum_mismatch"):
        rma.apply_sequence_exogenous(np.zeros((2, 131), np.float32), np.asarray(_days()[:2]), conditioner)
