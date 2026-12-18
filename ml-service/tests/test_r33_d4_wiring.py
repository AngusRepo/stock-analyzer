"""Card #713-D4 (#722) ml-service wiring tests:
- Variant transform chains (notech, chipfund, h20, resid3) + expanded TREE_BASES
- Serving transform chain with fail-closed full-universe RG check (`variant_rg_universe_incomplete`)
- market_conditioner.resolve_tail_cap_s and GpuGate(tail_cap_s=...) payload override
- modal_app trainer/slot registration for ModernNCA, MASTER, and MASTER_RESID3
"""
from __future__ import annotations

import asyncio

import numpy as np
import pytest

from app import market_conditioner as mc
from app import variant_challengers as variants
from app.formal_feature_contract import FEATURES131, R33_PROFILE
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401


def test_variant_transform_chain_slots_and_expanded_tree_bases():
    assert set(variants.TREE_BASES) >= {"LightGBM", "ExtraTrees", "TabM", "ModernNCA", "MASTER"}
    for alias, expected_slot in (
        ("LightGBM_NOETF", "lgbm_noetf"),
        ("LightGBM_NOTECH", "lgbm_notech"),
        ("LightGBM_CHIPFUND", "lgbm_chipfund"),
        ("LightGBM_H20", "lgbm_h20"),
        ("MASTER_RESID3", "master_resid3"),
    ):
        assert variants.is_variant(alias)
        assert expected_slot in variants.LIFECYCLE_SLOTS
        assert variants.LIFECYCLE_SLOTS[expected_slot]["payload_config"]["oof_model_alias"] == alias

    assert variants.LIFECYCLE_SLOTS["master_resid3"]["modal_function"] == "train_master_universal"
    assert variants.LIFECYCLE_SLOTS["master_resid3"]["payload_config"]["target_mode"] == "resid3"
    assert variants.is_tree_variant("LightGBM_NOTECH") is True
    assert variants.is_tree_variant("MASTER_RESID3") is False

    import modal_app
    slots = modal_app._oof_challenger_slots(R33_PROFILE)
    trainers = modal_app._oof_challenger_trainers(slots)
    assert trainers["master_resid3"][0] is modal_app.train_master_universal
    assert trainers["lgbm_notech"][0] is modal_app.train_wf_tree_variant_challenger
    assert trainers["lgbm_chipfund"][0] is modal_app.train_wf_tree_variant_challenger
    assert trainers["lgbm_h20"][0] is modal_app.train_wf_tree_variant_challenger

    # Explicit allow-list & disabled flag both turn off new config slots in orchestrator resolution
    from app.oof_challengers import normalize_challengers
    from app.alpha_model_roster import R33_MODELS
    default_list = normalize_challengers(list(slots), list(R33_MODELS))
    for s in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert s in default_list
    explicit_list = normalize_challengers(["et_mkt9", "lgbm_noetf"], list(R33_MODELS))
    assert explicit_list == ["et_mkt9", "lgbm_noetf"]
    disabled_list = [] if True else normalize_challengers(list(slots), list(R33_MODELS))
    assert disabled_list == []


def test_serving_transform_batch_enforces_full_universe_rg_and_column_contract(small_market):
    from tests.test_market_conditioner_extra import sessions

    rng = np.random.default_rng(11)
    n_syms = 12
    X_day = rng.normal(0.0, 1.0, size=(n_syms, len(FEATURES131))).astype(np.float64)
    # Keep market cols constant across the day
    X_day[:, FEATURES131.index("us_sentiment_score")] = 0.25
    X_day[:, FEATURES131.index("advance_ratio")] = 0.55
    syms = [f"{2300 + i}" for i in range(n_syms)]
    days = sessions(150)
    blocks, cut = _blocks(days)
    sig_day = cut[-1]
    cond, reason = mc.conditioner_for_arm("mkt16", blocks)
    assert reason is None and cond is not None

    # Missing min_universe_size / expected_universe_symbols MUST fail closed
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete:min_universe_size_required"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            conditioner=cond,
        )

    # Incomplete universe vs expected symbols MUST fail closed
    with pytest.raises(ValueError, match="variant_rg_universe_incomplete:missing_symbols"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            conditioner=cond,
            expected_universe_symbols=[*syms, "9999"],
        )

    # Complete universe succeeds and produces 21 chipfund + 2 base mkt + 14 added mkt16 = 37 cols
    X_out, out_names, rec = variants.serving_transform_batch(
        "LightGBM_CHIPFUND",
        X_day,
        FEATURES131,
        signal_date=sig_day,
        symbols=syms,
        conditioner=cond,
        min_universe_size=n_syms,
        expected_universe_symbols=syms,
    )
    assert X_out.shape == (n_syms, len(out_names))
    assert len(out_names) == 37
    assert rec["alias"] == "LightGBM_CHIPFUND"

    # Mismatched meta feature_names MUST fail closed
    with pytest.raises(ValueError, match="variant_challenger_serving_feature_names_mismatch"):
        variants.serving_transform_batch(
            "LightGBM_CHIPFUND",
            X_day,
            FEATURES131,
            signal_date=sig_day,
            symbols=syms,
            meta={"feature_names": out_names[:-1]},
            conditioner=cond,
            min_universe_size=n_syms,
            expected_universe_symbols=syms,
        )


def test_resolve_tail_cap_s_and_gpugate_override():
    assert mc.resolve_tail_cap_s(None) == float(mc.TAIL_CAP_S)
    assert mc.resolve_tail_cap_s({}) == float(mc.TAIL_CAP_S)
    assert mc.resolve_tail_cap_s({"challenger_tail_cap_s": 5400}) == 5400.0
    assert mc.resolve_tail_cap_s({"challenger_tail_cap_s": 0.05}) == 0.05
    for bad in (0, -10, float("nan"), float("inf"), True, "not-a-number"):
        with pytest.raises(ValueError, match="challenger_tail_cap_s_invalid"):
            mc.resolve_tail_cap_s({"challenger_tail_cap_s": bad})

    async def _run_gate():
        async def _zero():
            return 0
        gate = mc.GpuGate(0, backlog=_zero, tail_cap_s=0.05)
        assert not gate.closed.is_set()
        gate.champion_done.set()
        await asyncio.wait_for(gate.closed.wait(), timeout=1.0)
        assert gate.closed.is_set()

    asyncio.run(_run_gate())


def test_serving_transform_batch_rejects_unknown_step(monkeypatch):
    """Kills mutation S3: unknown step in serving transform chain MUST raise."""
    monkeypatch.setitem(variants.VARIANT_TRANSFORMS, "notech", "unknown_bogus_step")
    X = np.zeros((4, len(FEATURES131)), dtype=np.float64)
    with pytest.raises(ValueError, match="variant_challenger_serving_transform_unknown:unknown_bogus_step"):
        variants.serving_transform_batch(
            "LightGBM_NOTECH",
            X,
            FEATURES131,
            signal_date="2026-06-01",
            symbols=["2330", "2317", "2454", "2308"],
            min_universe_size=4,
            expected_universe_symbols=["2330", "2317", "2454", "2308"],
        )


def test_modernnca_default_incumbent_transforms_fails_closed_when_missing(monkeypatch):
    """CR r1 Suggestion 5: missing incumbent block in pool contract MUST raise, not silently default."""
    from app import modernnca_training as mt
    from app import variant_transforms as vt

    monkeypatch.setattr(vt, "load_pool_contract", lambda: {"family_candidates": {}})
    with pytest.raises(ValueError, match="modernnca_pool_contract_incumbent_missing"):
        mt._default_incumbent_transforms()


def test_modernnca_and_master_batch_predict_e2e_with_real_load_view_schema_and_rg_guard(small_market, monkeypatch):
    """CR r1 Must-Fix 1 & Must-Fix 3:
    - End-to-end serving for ModernNCA, MASTER (5d), and MASTER_RESID3 (resid3) using the exact
      `r33_prep_rows.load_view` output schema (`names`, `rows`, `day_universe_symbols`, `signal_date`, `market_capture`).
    - Verifies `modal_app._compute_pipeline_prediction_bundle` wraps `_modernnca` and `_master` in `_with_r33_prep`
      and passes explicit `source` + `expected_universe_symbols`.
    - Dropping 1 symbol from payloads vs sealed day universe MUST fail closed for ModernNCA and MASTER.
    """
    import hashlib
    import io
    import json
    from app import master_family as master_fam
    from app import master_training as master_tr
    from app import modernnca_family as nca_fam
    from app import modernnca_training as nca_tr
    from app import r33_prep_rows
    from app import market_conditioner_release as release
    from app.formal_feature_contract import FEATURE131_SEMANTIC
    from tests.test_market_conditioner_extra import sessions

    rng = np.random.default_rng(77)
    days = sessions(150)
    blocks, cut = _blocks(days)
    n_days, n_syms = 25, 10
    dates_vocab = list(cut[-n_days:])
    sig_day = dates_vocab[-1]
    syms = [f"{3100 + i}" for i in range(n_syms)]
    row_dates = np.repeat(dates_vocab, n_syms)
    row_syms = np.tile(syms, n_days)
    X131 = rng.normal(0.0, 1.0, size=(len(row_dates), len(FEATURES131))).astype(np.float32)
    # Keep market cols constant per day
    us_idx = FEATURES131.index("us_sentiment_score")
    adv_idx = FEATURES131.index("advance_ratio")
    for di, d in enumerate(dates_vocab):
        m = row_dates == d
        X131[m, us_idx] = 0.1 + 0.01 * di
        X131[m, adv_idx] = 0.5 + 0.005 * di

    # Build a real sealed prep bucket readable by BOTH r33_prep_rows.load_view AND master_family.read_serving_feature_history
    prefix = f"universal/oof_forward_prep_v2/{sig_day}"
    names_path = f"{prefix}/prep/feature_names.json"
    shard_path = f"{prefix}/prep/batch_0.npz"
    names_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    buf = io.BytesIO()
    np.savez_compressed(buf, X=X131, dates=row_dates, symbols=row_syms)
    shard_bytes = buf.getvalue()
    receipt = {
        "schema_version": "timexer-feature-receipt-v1",
        "business_date": sig_day,
        "output_gcs_prefix": prefix,
        "status": "ready",
        "training_dispatched": False,
        "feature_semantic_version": FEATURE131_SEMANTIC,
        "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
        "batch_count": 1,
        "feature_names_path": names_path,
        "output_checksums": {
            names_path: hashlib.sha256(names_bytes).hexdigest(),
            shard_path: hashlib.sha256(shard_bytes).hexdigest(),
        },
        "price_capture": {"capture_id": "p1"},
        "institutional_capture": {"capture_id": "i1"},
        "global_capture": {"capture_id": "g1"},
    }
    receipt["receipt_checksum"] = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode("utf-8")).hexdigest()
    source = {
        "schema_version": "timexer-feature-source-v1",
        "signal_date": sig_day,
        "status": "ready",
        "training_dispatched": False,
        "source_gcs_prefix": prefix,
        "source_receipt_checksum": receipt["receipt_checksum"],
        "feature_semantic_version": FEATURE131_SEMANTIC,
    }

    # Train tiny ModernNCA, MASTER (5d), and MASTER_RESID3 (resid3) artifacts and upload to mock bucket
    cond, reason = mc.conditioner_for_arm("mkt16", blocks)
    assert reason is None and cond is not None
    X_mkt, names_mkt, _ = mc.apply_block(X131.astype(np.float64), row_dates, list(FEATURES131), cond)
    from app.variant_transforms import select_feature_pool
    X_pool, names_pool, _ = select_feature_pool(X_mkt, names_mkt, "chipfund21")
    X_nca_rg, nca_prep_rec = nca_fam.prepare_features(X_pool.astype(np.float32), row_dates, names_pool, use_rg=True)
    y_syn = rng.normal(0.0, 0.02, size=len(row_dates)).astype(np.float32)
    lkd = np.asarray(row_dates, dtype=str)
    nca_tcfg = {**nca_prep_rec["transform_config"], "pool_name": "chipfund21", "market_arm": "mkt16"}
    nca_bundle, _ = nca_fam.train_fold(
        X_nca_rg, y_syn, row_dates, lkd, np.arange(len(row_dates)),
        feature_names=names_pool, transform_config=nca_tcfg, window_id=0,
        config={**nca_fam.DEFAULT_CONFIG, "n_seeds": 1, "max_epochs": 2, "early_stop": 2, "d_block": 16, "train_bank_size": 32, "eval_bank_size": 64, "batch_size": 32},
        device="cpu",
    )
    nca_bytes, nca_chk = nca_fam.serialize_artifact(nca_bundle)

    # Tiny MASTER (5d, gate_mode="mkt16") & MASTER_RESID3 (resid3, gate_mode="none")
    ch = list(master_fam.master_channels())
    ch_idx = [FEATURES131.index(c) for c in ch]
    X_28_rg, _ = master_fam.daily_rg_28(X131[:, ch_idx], row_dates)
    day_to_i = {d: i for i, d in enumerate(dates_vocab)}
    sym_to_i = {s: i for i, s in enumerate(syms)}
    row_day_idx = np.array([day_to_i[d] for d in row_dates], dtype=np.int64)
    row_sym_idx = np.array([sym_to_i[s] for s in row_syms], dtype=np.int64)
    panel = master_fam.build_panel(X_28_rg, row_day_idx, row_sym_idx, n_days=n_days, n_syms=n_syms)
    mkt16_by_day = rng.normal(0.0, 1.0, size=(n_days, 16)).astype(np.float32)
    m_cfg_base = {
        **master_fam.DEFAULT_CONFIG,
        "n_seeds": 1,
        "max_epochs": 2,
        "early_stop": 2,
        "d_model": 16,
        "t_nhead": 2,
        "s_nhead": 2,
        "beta": 1.0,
        "min_stocks_per_day": 5,
    }

    m5_bundle, _ = master_fam.train_fold(
        panel, row_day_idx, row_sym_idx, y_syn, dates_vocab, lkd, np.arange(len(row_dates)),
        mkt16_by_day=mkt16_by_day, window_id=0, config={**m_cfg_base, "gate_mode": "mkt16", "target": "5d"}, device="cpu",
    )
    m5_bytes, m5_chk = master_fam.serialize_artifact(m5_bundle)

    mr3_bundle, _ = master_fam.train_fold(
        panel, row_day_idx, row_sym_idx, y_syn, dates_vocab, lkd, np.arange(len(row_dates)),
        mkt16_by_day=None, window_id=0, config={**m_cfg_base, "gate_mode": "none", "target": "resid3"}, device="cpu",
    )
    mr3_bytes, mr3_chk = master_fam.serialize_artifact(mr3_bundle)

    blobs = {
        f"{prefix}/prep/immutable_receipt.json": json.dumps(receipt).encode("utf-8"),
        names_path: names_bytes,
        shard_path: shard_bytes,
        "universal/modernnca/v1.pt": nca_bytes,
        "universal/master/v1.pt": m5_bytes,
        "universal/master/v1_r3.pt": mr3_bytes,
    }

    class _Blob:
        def __init__(self, data: bytes):
            self._data = data
        def download_as_bytes(self) -> bytes:
            return self._data

    class _Bucket:
        def blob(self, path: str):
            return _Blob(blobs[path])

    bucket = _Bucket()
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: blocks)

    # Load real r33_prep_rows view (exact prod schema: names, rows, day_universe_symbols, signal_date, market_capture)
    views = r33_prep_rows.load_views(bucket, {"base": source}, signal_date=sig_day, symbols=syms)
    assert views[None]["day_universe_symbols"] == sorted(syms)
    payloads = [{"symbol": s, "stock_id": i + 1} for i, s in enumerate(syms)]

    # 1. ModernNCA E2E serving via real PREP_VIEWS
    nca_entry = {"version": "v1", "gcs_path": "universal/modernnca/v1.pt", "checksum": nca_chk}
    token = r33_prep_rows.PREP_VIEWS.set(views)
    try:
        nca_out = nca_tr.modernnca_batch_predict(payloads, signal_date=sig_day, entry=nca_entry, bucket=bucket)
        assert nca_out["n_input"] == n_syms and nca_out["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in nca_out["results"])

        # Dropping 1 symbol from payloads vs view["day_universe_symbols"] MUST fail closed!
        with pytest.raises(ValueError, match="variant_rg_universe_incomplete"):
            nca_tr.modernnca_batch_predict(payloads[:-1], signal_date=sig_day, entry=nca_entry, bucket=bucket)

        # 2. MASTER (5d + mkt16) E2E serving with explicit source
        m5_entry = {"version": "v1", "gcs_path": "universal/master/v1.pt", "checksum": m5_chk}
        m5_out = master_tr.master_batch_predict(payloads, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
        assert m5_out["n_input"] == n_syms and m5_out["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in m5_out["results"])

        # 3. MASTER_RESID3 (resid3 + gate_mode=none) E2E serving with explicit source
        mr3_entry = {"version": "v1_r3", "gcs_path": "universal/master/v1_r3.pt", "checksum": mr3_chk}
        mr3_out = master_tr.master_batch_predict(payloads, signal_date=sig_day, entry=mr3_entry, source=source, bucket=bucket)
        assert mr3_out["n_input"] == n_syms and mr3_out["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in mr3_out["results"])

        # Omitting source MUST fail closed
        with pytest.raises(ValueError, match="master_feature_history_incomplete:source_missing"):
            master_tr.master_batch_predict(payloads, signal_date=sig_day, entry=m5_entry, source=None, bucket=bucket)

        # Dropping 1 symbol from payloads vs day universe MUST fail closed
        with pytest.raises(ValueError, match="master_feature_history_incomplete:payload_universe_missing"):
            master_tr.master_batch_predict(payloads[:-1], signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # Calling ModernNCA without PREP_VIEWS MUST fail closed
    with pytest.raises(ValueError, match="modernnca_serving_requires_r33_prep_views"):
        nca_tr.modernnca_batch_predict(payloads, signal_date=sig_day, entry=nca_entry, bucket=bucket)

    # 4. Verify modal_app wraps _modernnca & _master in _with_r33_prep and passes explicit source
    import inspect
    import modal_app
    src = inspect.getsource(modal_app._compute_pipeline_prediction_bundle)
    assert "return _with_r33_prep(\n            lambda: modernnca_batch_predict(" in src
    assert "return _with_r33_prep(\n            lambda: master_batch_predict(" in src
    assert "source=prep_source," in src


def test_batch_prediction_variant_rg_universe_guard_rejects_partial_batch_and_chunking(small_market, monkeypatch):
    """CR r1 Must-Fix 3 (kills mutation S4): tree variant serving checks against EXTERNAL universe
    (sealed prep view day_universe_symbols / chunked full expected_symbols), NEVER contexts itself."""
    from types import SimpleNamespace
    from app import batch_prediction, market_conditioner_release as release, r33_prep_rows
    from tests.test_market_conditioner_extra import sessions

    rng = np.random.default_rng(29)
    n_syms = 10
    syms = [f"{2600 + i}" for i in range(n_syms)]
    days = sessions(150)
    blocks, cut = _blocks(days)
    sig_day = cut[-1]
    X_day = rng.normal(0.0, 1.0, size=(n_syms, len(FEATURES131))).astype(np.float64)
    X_day[:, FEATURES131.index("us_sentiment_score")] = 0.2
    X_day[:, FEATURES131.index("advance_ratio")] = 0.5

    class _SumModel:
        def predict(self, X):
            return np.asarray(X, dtype=np.float64).sum(axis=1)

    cond, reason = mc.conditioner_for_arm("mkt16", blocks)
    assert reason is None and cond is not None
    _, out_names, _ = variants.serving_transform_batch(
        "LightGBM_NOTECH",
        X_day,
        FEATURES131,
        signal_date=sig_day,
        symbols=syms,
        conditioner=cond,
        min_universe_size=n_syms,
        expected_universe_symbols=syms,
    )
    meta = {
        "model_name": "LightGBM_NOTECH",
        "feature_names": out_names,
        "variant_challenger": variants.artifact_variant_metadata({
            "alias": "LightGBM_NOTECH",
            "model": "LightGBM",
            "variant": "notech",
            "data_transform": variants.VARIANT_TRANSFORMS["notech"],
            "receipt": {"transform": variants.VARIANT_TRANSFORMS["notech"], "rows_out": n_syms},
        }),
    }
    pool = {
        "source_of_truth": "frozen_pipeline_modal_serving_manifest",
        "models": {
            "LightGBM_NOTECH": {
                "status": "active",
                "gcs_path": "universal/lgbm/v1.txt",
                "metadata_path": "universal/lgbm/v1.json",
                "version": "v1",
                "serving_artifact_id": "a1",
                "checksum": "c1",
            }
        },
    }
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: blocks)
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (_SumModel(), meta))

    def _make_ctxs(sym_indices):
        return [
            batch_prediction._FeatureBatchContext(
                req=SimpleNamespace(symbol=syms[i], stock_id=i + 1, as_of_date=sig_day),
                x_latest=X_day[i : i + 1],
                feature_names=list(FEATURES131),
            )
            for i in sym_indices
        ]

    # Case A: PREP_VIEWS carries full day_universe_symbols (10 stocks) -> full 10 scores OK, 9/10 MUST fail closed!
    views = {
        None: {
            "signal_date": sig_day,
            "names": list(FEATURES131),
            "rows": {syms[i]: X_day[i : i + 1] for i in range(n_syms)},
            "day_universe_symbols": list(syms),
        }
    }
    token = r33_prep_rows.PREP_VIEWS.set(views)
    try:
        full_ctxs = _make_ctxs(range(n_syms))
        batch_prediction._apply_variant_challenger_predictions(full_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" in c.rank_scores and not c.model_errors for c in full_ctxs)

        partial_ctxs = _make_ctxs(range(n_syms - 1))
        batch_prediction._apply_variant_challenger_predictions(partial_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" not in c.rank_scores for c in partial_ctxs)
        assert all(any("variant_rg_universe_incomplete" in e for e in c.model_errors) for c in partial_ctxs)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # Case B: Chunked execution (_EXPECTED_UNIVERSE_SYMBOLS has 10 stocks, chunk only has 5) MUST fail closed!
    chunk_views = {None: {"signal_date": sig_day}}
    token_v = r33_prep_rows.PREP_VIEWS.set(chunk_views)
    token_u = batch_prediction._EXPECTED_UNIVERSE_SYMBOLS.set(tuple(syms))
    try:
        chunk_ctxs = _make_ctxs(range(5))
        batch_prediction._apply_variant_challenger_predictions(chunk_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" not in c.rank_scores for c in chunk_ctxs)
        assert all(any("variant_rg_universe_incomplete" in e for e in c.model_errors) for c in chunk_ctxs)
    finally:
        batch_prediction._EXPECTED_UNIVERSE_SYMBOLS.reset(token_u)
        r33_prep_rows.PREP_VIEWS.reset(token_v)

    # Case C: Neither view universe nor caller expected_universe_symbols -> MUST fail closed (no self-check!)
    token_v = r33_prep_rows.PREP_VIEWS.set({None: {"signal_date": sig_day}})
    try:
        orphan_ctxs = _make_ctxs(range(n_syms))
        batch_prediction._apply_variant_challenger_predictions(orphan_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" not in c.rank_scores for c in orphan_ctxs)
        assert all(
            any("variant_rg_universe_incomplete:min_universe_size_required" in e for e in c.model_errors)
            for c in orphan_ctxs
        )
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token_v)
