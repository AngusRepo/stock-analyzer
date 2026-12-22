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
    assert normalize_challengers([], list(R33_MODELS)) == []

    # CR r3 Should 6: lock third copy of transform chains (family_feature_pools_v1.json == VARIANT_TRANSFORMS)
    from app import variant_transforms as vt
    contract = vt.load_pool_contract()
    for fam_key in ("LightGBM", "LightGBM_H20"):
        for entry in contract["family_candidates"][fam_key].get("mode_b_new_variants") or []:
            _base, var_key, _canon = variants.variant_base(entry["alias"])
            assert "+".join(entry["transforms"]) == variants.VARIANT_TRANSFORMS[var_key]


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
    """CR r1 Must-Fix 1 & CR r2 Must-Fix 1 + Suggestion 1:
    - End-to-end serving for ModernNCA, MASTER (5d), and MASTER_RESID3 (resid3) using the exact
      `r33_prep_rows.load_view` output schema (`names`, `rows`, `day_universe_symbols`, `day_matrix`,
      `signal_date`, `market_capture`).
    - Slate subset invariance (prod L1.5 slate ⊂ sealed full-market prep): 6-stock slate vs 10-stock
      full day produces bit-identical `raw_score` for all 6 symbols across ModernNCA, MASTER, MASTER_RESID3.
    - Per-symbol missing from prep (`9999`) isolates cleanly to that symbol without failing valid symbols.
    - Fail-closed guards retained: missing `source`, missing `PREP_VIEWS`, failed PIT view error string
      (never falls back to base `None` view), invalid `day_matrix` shape, receipt `batch_rows` mismatch.
    """
    import copy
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
    # Use n_syms=24 (>= prod min_stocks_per_day=20) and drop syms[-1] from the first 15 sessions
    # to simulate an IPO / suspended stock within the 20-day window (CR r3 Must-Fix 2).
    n_days, n_syms = 25, 24
    dates_vocab = list(cut[-n_days:])
    sig_day = dates_vocab[-1]
    syms = [f"{3100 + i}" for i in range(n_syms)]
    ipo_sym = syms[-1]
    ipo_first_day = dates_vocab[-5]  # present only in the last 5 of 20 sessions
    row_dates_full = np.repeat(dates_vocab, n_syms)
    row_syms_full = np.tile(syms, n_days)
    keep_rows = ~((row_syms_full == ipo_sym) & (row_dates_full < ipo_first_day))
    row_dates = row_dates_full[keep_rows]
    row_syms = row_syms_full[keep_rows]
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
        "batch_rows": [int(len(row_dates))],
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
        "min_stocks_per_day": 20,
    }

    m5_bundle, _ = master_fam.train_fold(
        panel, row_day_idx, row_sym_idx, y_syn, dates_vocab, lkd, np.arange(len(row_dates)),
        mkt16_by_day=mkt16_by_day, window_id=0, config={**m_cfg_base, "gate_mode": "mkt16", "target": "5d"}, device="cpu",
    )
    m5_bytes, m5_chk = master_fam.serialize_artifact(m5_bundle)

    mr3_bundle, _ = master_fam.train_fold(
        panel, row_day_idx, row_sym_idx, y_syn, dates_vocab, lkd, np.arange(len(row_dates)),
        mkt16_by_day=mkt16_by_day, window_id=0, config={**m_cfg_base, "gate_mode": "mkt16", "target": "resid3"}, device="cpu",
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
    shard_downloads = []

    class _Blob:
        def __init__(self, path: str, data: bytes):
            self._path = path
            self._data = data
        def download_as_bytes(self) -> bytes:
            if self._path == shard_path:
                shard_downloads.append(self._path)
            return self._data

    class _Bucket:
        def __init__(self, store):
            self._store = store
        def blob(self, path: str):
            return _Blob(path, self._store[path])

    bucket = _Bucket(blobs)
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: blocks)

    # Verify receipt batch_rows mismatch fails closed in r33_prep_rows.load_view
    bad_receipt = {k: v for k, v in receipt.items() if k != "receipt_checksum"}
    bad_receipt["batch_rows"] = [int(len(row_dates)) - 1]
    bad_receipt["receipt_checksum"] = hashlib.sha256(json.dumps(bad_receipt, sort_keys=True).encode("utf-8")).hexdigest()
    bad_blobs = {**blobs, f"{prefix}/prep/immutable_receipt.json": json.dumps(bad_receipt).encode("utf-8")}
    bad_source = {**source, "source_receipt_checksum": bad_receipt["receipt_checksum"]}
    with pytest.raises(ValueError, match="r33_prep_shard_rows_mismatch"):
        r33_prep_rows.load_view(_Bucket(bad_blobs), bad_source, signal_date=sig_day, symbols=syms)

    # Load real r33_prep_rows views for FULL 10-stock day AND 6-stock L1.5 slate subset
    views_full = r33_prep_rows.load_views(bucket, {"base": source}, signal_date=sig_day, symbols=syms)
    assert views_full[None]["day_universe_symbols"] == sorted(syms)
    assert views_full[None]["day_matrix"].shape == (n_syms, len(FEATURES131))
    payloads_full = [{"symbol": s, "stock_id": i + 1} for i, s in enumerate(syms)]

    slate_syms = syms[:6]
    views_slate = r33_prep_rows.load_views(bucket, {"base": source}, signal_date=sig_day, symbols=slate_syms)
    # Prod invariant: rows only contains requested slate (6), while day_universe_symbols & day_matrix hold full market (10)
    assert sorted(views_slate[None]["rows"].keys()) == sorted(slate_syms)
    assert views_slate[None]["day_universe_symbols"] == sorted(syms)
    assert views_slate[None]["day_matrix"].shape == (n_syms, len(FEATURES131))
    payloads_slate = payloads_full[:6]

    nca_entry = {"version": "v1", "gcs_path": "universal/modernnca/v1.pt", "checksum": nca_chk}
    m5_entry = {"model_name": "MASTER", "version": "v1", "gcs_path": "universal/master/v1.pt", "checksum": m5_chk}
    mr3_entry = {"model_name": "MASTER_RESID3", "version": "v1_r3", "gcs_path": "universal/master/v1_r3.pt", "checksum": mr3_chk}

    # 1. Full 24-stock day run (including IPO stock missing first 15 sessions -> CR r3 Must-Fix 2!)
    shard_downloads.clear()
    token = r33_prep_rows.PREP_VIEWS.set(views_full)
    try:
        nca_full = nca_tr.modernnca_batch_predict(payloads_full, signal_date=sig_day, entry=nca_entry, bucket=bucket)
        assert nca_full["n_input"] == n_syms and nca_full["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in nca_full["results"])

        m5_full = master_tr.master_batch_predict(payloads_full, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
        assert m5_full["n_input"] == n_syms and m5_full["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in m5_full["results"])

        mr3_full = master_tr.master_batch_predict(payloads_full, signal_date=sig_day, entry=mr3_entry, source=source, bucket=bucket)
        assert mr3_full["n_input"] == n_syms and mr3_full["n_success"] == n_syms
        assert all(np.isfinite(r["raw_score"]) and np.isfinite(r["rank_score"]) for r in mr3_full["results"])

        # CR r3 Nit 9: MASTER and MASTER_RESID3 share ONE 20-session GCS read via view cache!
        assert len(shard_downloads) == 1

        # CR r3 Must-Fix 2 train == serve check on IPO stock (missing first 15 of 20 sessions):
        # Compute directly via training build_panel + predict_panel_days on the exact same 20-session window!
        sig_day_idx = day_to_i[sig_day]
        sig_row_idx = np.flatnonzero(row_day_idx == sig_day_idx)
        base_mkt2_all = np.zeros((n_days, 2), dtype=np.float32)
        for di, d in enumerate(dates_vocab):
            m = row_dates == d
            base_mkt2_all[di, 0] = float(np.nanmedian(X131[m, us_idx]))
            base_mkt2_all[di, 1] = float(np.nanmedian(X131[m, adv_idx]))
        mkt16_real, _, _ = master_fam.extract_mkt16_by_day(dates_vocab, base_mkt2_by_day=base_mkt2_all, blocks=blocks)
        pred_idx, train_preds = master_fam.predict_panel_days(
            m5_bundle, panel, row_day_idx, row_sym_idx, sig_row_idx, dates_vocab=dates_vocab, mkt16_by_day=mkt16_real, device="cpu"
        )
        train_by_sym = {syms[int(row_sym_idx[r])]: float(p) for r, p in zip(pred_idx, train_preds)}
        serve_by_sym = {r["symbol"]: float(r["raw_score"]) for r in m5_full["results"]}
        assert ipo_sym in serve_by_sym and ipo_sym in train_by_sym
        for sym in syms:
            assert serve_by_sym[sym] == pytest.approx(train_by_sym[sym], abs=1e-6), f"train!=serve for {sym}"

        # CR r3 Should 3: alias -> (gate_mode, target) mismatch MUST fail closed on serving & training
        with pytest.raises(ValueError, match="master_alias_config_mismatch"):
            master_tr.master_batch_predict(
                payloads_full, signal_date=sig_day, entry={**m5_entry, "model_name": "MASTER_RESID3"}, source=source, bucket=bucket
            )
        with pytest.raises(ValueError, match="master_alias_config_mismatch"):
            master_tr.train_master_universal(
                {"generation_mode": "oof_full_fit_release", "oof_model_alias": "MASTER", "target_mode": "resid3", "gate_mode": "mkt16"},
                bucket=bucket,
            )
        with pytest.raises(ValueError, match="master_alias_config_mismatch"):
            master_tr.train_master_universal(
                {"generation_mode": "oof_full_fit_release", "oof_model_alias": "MASTER_RESID3", "target_mode": "5d", "gate_mode": "mkt16"},
                bucket=bucket,
            )
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 2. 6-stock slate subset run (train == serve: raw_score MUST be bit-identical to full 10-stock day!)
    token = r33_prep_rows.PREP_VIEWS.set(views_slate)
    try:
        nca_sub = nca_tr.modernnca_batch_predict(payloads_slate, signal_date=sig_day, entry=nca_entry, bucket=bucket)
        m5_sub = master_tr.master_batch_predict(payloads_slate, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
        mr3_sub = master_tr.master_batch_predict(payloads_slate, signal_date=sig_day, entry=mr3_entry, source=source, bucket=bucket)

        for label, full_out, sub_out in (
            ("ModernNCA", nca_full, nca_sub),
            ("MASTER", m5_full, m5_sub),
            ("MASTER_RESID3", mr3_full, mr3_sub),
        ):
            assert sub_out["n_input"] == 6 and sub_out["n_success"] == 6, label
            full_map = {r["symbol"]: r["raw_score"] for r in full_out["results"]}
            sub_map = {r["symbol"]: r["raw_score"] for r in sub_out["results"]}
            assert list(sub_map.keys()) == slate_syms, label
            for sym in slate_syms:
                assert sub_map[sym] == full_map[sym], f"{label} raw_score drifted for {sym}"

        # 3. Per-symbol missing from prep (`9999`) isolates to `9999` only; valid symbols stay bit-identical
        payloads_with_missing = payloads_slate[:3] + [{"symbol": "9999", "stock_id": 9999}]
        nca_miss = nca_tr.modernnca_batch_predict(payloads_with_missing, signal_date=sig_day, entry=nca_entry, bucket=bucket)
        assert nca_miss["n_input"] == 4 and nca_miss["n_success"] == 3
        assert nca_miss["results"][-1]["symbol"] == "9999"
        assert nca_miss["results"][-1]["available"] is False
        assert "modernnca_symbol_missing_from_prep:9999" in nca_miss["results"][-1]["error"]
        for r in nca_miss["results"][:3]:
            assert r["raw_score"] == next(x["raw_score"] for x in nca_full["results"] if x["symbol"] == r["symbol"])

        m5_miss = master_tr.master_batch_predict(payloads_with_missing, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
        assert m5_miss["n_input"] == 4 and m5_miss["n_success"] == 3
        assert m5_miss["results"][-1]["symbol"] == "9999"
        assert m5_miss["results"][-1]["available"] is False
        assert "master_symbol_missing_from_prep:9999" in m5_miss["results"][-1]["error"]
        for r in m5_miss["results"][:3]:
            assert r["raw_score"] == next(x["raw_score"] for x in m5_full["results"] if x["symbol"] == r["symbol"])

        # 4. Omitting source for MASTER MUST fail closed
        with pytest.raises(ValueError, match="master_feature_history_incomplete:source_missing"):
            master_tr.master_batch_predict(payloads_slate, signal_date=sig_day, entry=m5_entry, source=None, bucket=bucket)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 5. Calling without PREP_VIEWS MUST fail closed for both ModernNCA and MASTER
    with pytest.raises(ValueError, match="modernnca_serving_requires_r33_prep_views"):
        nca_tr.modernnca_batch_predict(payloads_slate, signal_date=sig_day, entry=nca_entry, bucket=bucket)
    with pytest.raises(ValueError, match="master_feature_history_incomplete:r33_prep_views_missing"):
        master_tr.master_batch_predict(payloads_slate, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)

    # 6. CR r2 Suggestion 1: failed PIT view error string MUST fail closed (never fall back to base None view)
    pit_err_views = {None: copy.deepcopy(views_slate[None]), "pit-v1": "r33_prep_view_failed:pit-v1:ValueError:corrupt"}
    token = r33_prep_rows.PREP_VIEWS.set(pit_err_views)
    try:
        with pytest.raises(ValueError, match="modernnca_serving_prep_view_failed"):
            nca_tr.modernnca_batch_predict(
                payloads_slate, signal_date=sig_day, entry={**nca_entry, "pit_contract_version": "pit-v1"}, bucket=bucket
            )
        with pytest.raises(ValueError, match="master_feature_history_incomplete:prep_view_failed"):
            master_tr.master_batch_predict(
                payloads_slate, signal_date=sig_day, entry={**m5_entry, "pit_contract_version": "pit-v1"}, source=source, bucket=bucket
            )
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 7. Corrupt day_matrix shape AND CR r3 Should 4 (no slate `rows` fallback when day_matrix/day_universe missing)
    bad_mat_views = {None: {**views_slate[None], "day_matrix": np.zeros((2, len(FEATURES131)), dtype=np.float64)}}
    token = r33_prep_rows.PREP_VIEWS.set(bad_mat_views)
    try:
        with pytest.raises(ValueError, match="variant_rg_universe_incomplete:day_matrix_invalid"):
            nca_tr.modernnca_batch_predict(payloads_slate, signal_date=sig_day, entry=nca_entry, bucket=bucket)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    rows_only_view = {None: {"signal_date": sig_day, "names": list(FEATURES131), "rows": views_slate[None]["rows"]}}
    token = r33_prep_rows.PREP_VIEWS.set(rows_only_view)
    try:
        with pytest.raises(ValueError, match="variant_rg_universe_incomplete:day_universe_missing"):
            nca_tr.modernnca_batch_predict(payloads_slate, signal_date=sig_day, entry=nca_entry, bucket=bucket)
        with pytest.raises(ValueError, match="master_feature_history_incomplete:day_universe_missing"):
            master_tr.master_batch_predict(payloads_slate, signal_date=sig_day, entry=m5_entry, source=source, bucket=bucket)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 8. Verify modal_app wraps _modernnca & _master in _with_r33_prep and passes explicit source
    import inspect
    import modal_app
    src = inspect.getsource(modal_app._compute_pipeline_prediction_bundle)
    assert "return _with_r33_prep(\n            lambda: modernnca_batch_predict(" in src
    assert "return _with_r33_prep(\n            lambda: master_batch_predict(" in src
    assert "source=prep_source," in src


def test_batch_prediction_variant_full_day_serving_chunk_and_slate_invariance(small_market, monkeypatch):
    """CR r2 Must-Fix 1 + Suggestion 1:
    - Tree variant serving computes RG + predict ONCE per day on the full sealed prep day matrix (`day_matrix`),
      caches scores on the view, and slices outputs per chunk/slate.
    - Verifies:
      1. Chunk invariance (`chunk_size=3` vs `chunk_size=10`): bit-identical scores & single transform/predict call.
      2. End-to-end `predict_stock_v2_chunked_with_metrics` (`chunk_size=3` vs `chunk_size=10`) bit-identical.
      3. Slate subset invariance (6-stock slate vs 10-stock full day): bit-identical scores for all 6 symbols.
      4. Per-symbol missing from prep (`9999`) isolates to that symbol.
      5. Fail-closed guards: missing PREP_VIEWS, missing day matrix/universe, and failed PIT view error string
         (never falls back to base None view).
    """
    from types import SimpleNamespace
    from app import batch_prediction, market_conditioner_release as release, r33_prep_rows
    from app.prediction_runtime import _BATCH_FEATURE_RANK_SCORES_KEY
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

    # Non-uniform weights guarantee any RG cross-section shift changes every stock's score
    weights = np.linspace(0.5, 2.5, len(out_names), dtype=np.float64)

    class _WeightedModel:
        def __init__(self):
            self.calls = 0
        def predict(self, X):
            self.calls += 1
            return np.asarray(X, dtype=np.float64) @ weights

    model = _WeightedModel()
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
    from app.alpha_model_roster import SERVABLE_MODELS
    pool = {
        "source_of_truth": "frozen_pipeline_modal_serving_manifest",
        "active8_ensemble": {"kind": "r33_roster_isotonic"},
        "l2_feature_sidecars": {"TimesFM": {"status": "retired"}},
        "models": {
            **{name: {"status": "retired"} for name in SERVABLE_MODELS if name != "DLinear"},
            "LightGBM_NOTECH": {
                "status": "active",
                "gcs_path": "universal/lgbm/v1.txt",
                "metadata_path": "universal/lgbm/v1.json",
                "version": "v1",
                "serving_artifact_id": "a1",
                "checksum": "c1",
            },
        },
    }
    monkeypatch.setattr(release, "serving_blocks", lambda views, bucket_factory: blocks)
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (model, meta))

    transform_calls = []
    real_transform = variants.serving_transform_batch

    def _counting_transform(*args, **kwargs):
        transform_calls.append(len(kwargs.get("symbols") or []))
        return real_transform(*args, **kwargs)

    monkeypatch.setattr(variants, "serving_transform_batch", _counting_transform)

    def _make_views(row_indices):
        return {
            None: {
                "signal_date": sig_day,
                "names": list(FEATURES131),
                "rows": {syms[i]: X_day[i : i + 1] for i in row_indices},
                "day_universe_symbols": list(syms),
                "day_matrix": X_day.copy(),
            }
        }

    def _make_ctxs(sym_list):
        out = []
        for idx, sym in enumerate(sym_list):
            row = X_day[syms.index(sym) : syms.index(sym) + 1] if sym in syms else np.zeros((1, len(FEATURES131)))
            out.append(
                batch_prediction._FeatureBatchContext(
                    req=SimpleNamespace(symbol=sym, stock_id=idx + 1, as_of_date=sig_day),
                    x_latest=row,
                    feature_names=list(FEATURES131),
                )
            )
        return out

    # 1. Chunk invariance: chunk_size=10 (1 chunk) vs chunk_size=3 (4 chunks) -> bit-identical + single full-day compute
    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(n_syms)))
    try:
        full_ctxs = _make_ctxs(syms)
        batch_prediction._apply_variant_challenger_predictions(full_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" in c.rank_scores and not c.model_errors for c in full_ctxs)
        full_scores = {c.req.symbol: c.rank_scores["LightGBM_NOTECH"] for c in full_ctxs}
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    transform_calls.clear()
    model.calls = 0
    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(n_syms)))
    try:
        chunked_scores = {}
        for start in range(0, n_syms, 3):
            ctxs = _make_ctxs(syms[start : start + 3])
            batch_prediction._apply_variant_challenger_predictions(ctxs, pool, {"LightGBM_NOTECH": "active"})
            for c in ctxs:
                assert not c.model_errors
                chunked_scores[c.req.symbol] = c.rank_scores["LightGBM_NOTECH"]
        assert chunked_scores == full_scores
        # Full-day cache hit across all 4 chunks: transform & predict each invoked ONCE on all 10 stocks!
        assert transform_calls == [n_syms]
        assert model.calls == 1
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 2. Slate subset invariance: 6-stock slate (rows has 6, day_matrix has all 10) -> bit-identical to full 10-stock day
    slate_syms = syms[:6]
    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(6)))
    try:
        slate_ctxs = _make_ctxs(slate_syms)
        batch_prediction._apply_variant_challenger_predictions(slate_ctxs, pool, {"LightGBM_NOTECH": "active"})
        for c in slate_ctxs:
            assert not c.model_errors
            assert c.rank_scores["LightGBM_NOTECH"] == full_scores[c.req.symbol]
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 3. End-to-end predict_stock_v2_chunked_with_metrics (chunk_size=3 vs chunk_size=10)
    class _FakeReq:
        def __init__(self, symbol, stock_id=0, as_of_date=sig_day, pit_contract_version=None, runtime_options=None):
            self.symbol = symbol
            self.stock_id = stock_id
            self.as_of_date = as_of_date
            self.pit_contract_version = pit_contract_version
            self.runtime_options = dict(runtime_options or {})
        def model_copy(self, *, update=None):
            data = {
                "symbol": self.symbol,
                "stock_id": self.stock_id,
                "as_of_date": self.as_of_date,
                "pit_contract_version": self.pit_contract_version,
                "runtime_options": self.runtime_options,
            }
            if update:
                data.update(update)
            return _FakeReq(**data)

    monkeypatch.setattr(batch_prediction, "preload_batch_artifacts", lambda *a, **k: {})
    monkeypatch.setattr(batch_prediction, "_is_real_runtime", lambda *a, **k: True)
    monkeypatch.setattr(
        batch_prediction,
        "_runtime",
        lambda: (
            _FakeReq,
            lambda req: {
                "symbol": req.symbol,
                "rank_scores": dict(req.runtime_options.get(_BATCH_FEATURE_RANK_SCORES_KEY) or {}),
            },
        ),
    )
    payloads = [{"symbol": s, "stock_id": i + 1, "as_of_date": sig_day} for i, s in enumerate(syms)]

    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(n_syms)))
    try:
        out_one = batch_prediction.predict_stock_v2_chunked_with_metrics(payloads, chunk_size=10, pool_snapshot=pool)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    transform_calls.clear()
    model.calls = 0
    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(n_syms)))
    try:
        out_chunked = batch_prediction.predict_stock_v2_chunked_with_metrics(payloads, chunk_size=3, pool_snapshot=pool)
        assert out_one["n_error"] == 0 and out_chunked["n_error"] == 0
        assert out_chunked["chunk_count"] == 4
        scores_one = {r["symbol"]: r["rank_scores"]["LightGBM_NOTECH"] for r in out_one["results"]}
        scores_chunked = {r["symbol"]: r["rank_scores"]["LightGBM_NOTECH"] for r in out_chunked["results"]}
        assert scores_chunked == scores_one == full_scores
        assert transform_calls == [n_syms] and model.calls == 1
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 4. Per-symbol missing from prep (`9999`) isolates to that symbol only
    token = r33_prep_rows.PREP_VIEWS.set(_make_views(range(n_syms)))
    try:
        miss_ctxs = _make_ctxs([syms[0], "9999", syms[1]])
        batch_prediction._apply_variant_challenger_predictions(miss_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert miss_ctxs[0].rank_scores["LightGBM_NOTECH"] == full_scores[syms[0]]
        assert miss_ctxs[2].rank_scores["LightGBM_NOTECH"] == full_scores[syms[1]]
        assert "LightGBM_NOTECH" not in miss_ctxs[1].rank_scores
        assert any("variant_challenger_symbol_missing_from_prep:9999" in e for e in miss_ctxs[1].model_errors)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    # 5. Fail-closed guards: missing PREP_VIEWS, missing day matrix, and CR r2 Suggestion 1 failed PIT view error string
    no_view_ctxs = _make_ctxs(syms[:2])
    batch_prediction._apply_variant_challenger_predictions(no_view_ctxs, pool, {"LightGBM_NOTECH": "active"})
    assert all(any("variant_challenger_requires_r33_prep_views" in e for e in c.model_errors) for c in no_view_ctxs)

    token = r33_prep_rows.PREP_VIEWS.set({None: {"signal_date": sig_day, "names": list(FEATURES131)}})
    try:
        orphan_ctxs = _make_ctxs(syms[:2])
        batch_prediction._apply_variant_challenger_predictions(orphan_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" not in c.rank_scores for c in orphan_ctxs)
        assert all(any("variant_rg_universe_incomplete:day_universe_missing" in e for e in c.model_errors) for c in orphan_ctxs)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)

    pit_meta = {**meta, "pit_contract_version": "pit-v1"}
    monkeypatch.setattr(batch_prediction, "_load_feature_artifact", lambda alias, **kw: (model, pit_meta))
    pit_views = {
        **_make_views(range(n_syms)),
        "pit-v1": "r33_prep_view_failed:pit-v1:ValueError:corrupt",
    }
    token = r33_prep_rows.PREP_VIEWS.set(pit_views)
    try:
        pit_ctxs = _make_ctxs(syms[:2])
        batch_prediction._apply_variant_challenger_predictions(pit_ctxs, pool, {"LightGBM_NOTECH": "active"})
        assert all("LightGBM_NOTECH" not in c.rank_scores for c in pit_ctxs)
        assert all(any("variant_challenger_prep_view_failed" in e for e in c.model_errors) for c in pit_ctxs)
    finally:
        r33_prep_rows.PREP_VIEWS.reset(token)


def test_train_master_universal_fold_and_release_full_fit_attestation_e2e(monkeypatch):
    """CR r4 Must-Fix 1: execute real `train_master_universal` over in-memory sealed prep
    (MASTER fold, MASTER release full-fit, MASTER_RESID3 release full-fit) with real controller
    `build_release_training_contract` payload_config, asserting attestation and `master_metadata_blocker`."""
    import hashlib
    import io
    import json
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "ml-controller"))
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", "b" * 40)

    from app import market_conditioner as mc
    from app import master_training as mt
    from app import training_policy as tp
    from app import training_reproducibility as trp
    from app import variant_challengers as vc
    from app.formal_feature_contract import FEATURES131, R33_PROFILE
    from services import active8_release_model_profiles as prof
    from services.active8_release_training_contract import (
        build_release_training_contract,
        release_model_payload_from_contract,
    )
    from tests.test_market_conditioner_extra import sessions
    from tests.test_market_conditioner_release import _blocks

    monkeypatch.setattr(mc, "BULL_MIN_ELIGIBLE", 20)
    rng = np.random.default_rng(7)
    blocks, cut = _blocks(sessions(150))
    days = list(cut[-90:])
    syms = [f"{1000 + i}" for i in range(30)]
    dates = [d for d in days for _ in syms]
    symbols = [s for _ in days for s in syms]
    n = len(dates)

    X = rng.normal(size=(n, len(FEATURES131))).astype(np.float32)
    fi = {c: i for i, c in enumerate(FEATURES131)}
    for c in ("us_sentiment_score", "advance_ratio"):
        if c in fi:
            X[:, fi[c]] = 0.5
    markets = np.array(["TWSE"] * n)
    tr = rng.normal(0.0, 0.02, size=n)
    d_arr = np.array(dates)
    lkd = np.array([str(np.busday_offset(np.datetime64(d), 6, roll="forward")) for d in dates])

    prefix = "universal/synthetic"
    names_b = json.dumps(list(FEATURES131)).encode("utf-8")
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        X=X,
        dates=d_arr,
        symbols=np.array(symbols),
        markets=markets,
        target_returns=tr,
        label_known_dates=lkd,
    )
    shard = buf.getvalue()
    man = {
        "status": "ready",
        "batch_rows": [n],
        "output_checksums": {
            f"{prefix}/prep/feature_names.json": hashlib.sha256(names_b).hexdigest(),
            f"{prefix}/prep/batch_0.npz": hashlib.sha256(shard).hexdigest(),
        },
    }
    man["manifest_checksum"] = hashlib.sha256(json.dumps(man, sort_keys=True).encode("utf-8")).hexdigest()
    blobs = {
        f"{prefix}/prep/manifest.json": json.dumps(man).encode("utf-8"),
        f"{prefix}/prep/feature_names.json": names_b,
        f"{prefix}/prep/batch_0.npz": shard,
    }
    rb = lambda p: blobs[p]

    # 1. MASTER fold mode (real train_fold + predict_panel_days + OOF output)
    fold_payload = {
        "gcs_prefix": prefix,
        "generation_mode": "purged_oof",
        "train_start": days[0],
        "train_end": days[64],
        "test_start": days[72],
        "test_end": days[-1],
        "window_id": 1,
        "max_epochs": 1,
        "early_stop": 1,
        "n_seeds": 1,
        "gate_mode": "mkt16",
        "target_mode": "5d",
        "market_conditioner_blocks": blocks,
    }
    fold_out = mt.train_master_universal(fold_payload, read_bytes=rb, save=False, research_device="cpu")
    assert fold_out["status"] == "ok"
    assert fold_out["model"] == "MASTER"
    assert fold_out["oof"] is not None and len(fold_out["oof"]["raw_scores"]) > 0
    assert prof.master_metadata_blocker(fold_out["metadata"], expected_model_name="MASTER") is None

    # 2. MASTER & MASTER_RESID3 release full-fit against real controller release contract
    # On CPU-only hosts, normalize only the hardware device/reproducibility profile strings for CUDA-only contract check.
    snapshot = {
        "business_date": "2026-12-19",
        "snapshot_id": "snap-20261219",
        "prep_manifest_checksum": man["manifest_checksum"],
    }
    fold_vals = [1, 1, 1, 1, 1, 1, 1]
    dep_epochs = {
        alias: {
            "fold_values": list(fold_vals),
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": 1,
        }
        for alias in ("ModernNCA", "MASTER", "MASTER_RESID3")
    }
    contract = build_release_training_contract(
        run_date="2026-12-19",
        dataset_snapshot=snapshot,
        producer_source_sha="b" * 40,
        model_profile_schema_version=R33_PROFILE,
        models=["LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"],
        deployment_epochs=dep_epochs,
    )
    monkeypatch.setattr(trp, "configure_training_reproducibility", lambda seed: {**prof._CUDA_REPRODUCIBILITY, "seed": seed})
    orig_attest = tp.build_model_training_config_attestation

    def _attest_cuda_on_cpu(name, payload, cfg, *a, **kw):
        return orig_attest(name, payload, {**cfg, "device": "cuda"}, *a, **kw)

    monkeypatch.setattr(tp, "build_model_training_config_attestation", _attest_cuda_on_cpu)
    # Keep release training fast on CPU without altering contract-pinned fields (1 seed only; epochs come formally from contract)
    orig_train_full = mt.fam.train_full

    def _fast_train_full(*a, **kw):
        cfg = {**(kw.get("config") or {}), "n_seeds": 1}
        kw = {**kw, "config": cfg}
        return orig_train_full(*a, **kw)

    monkeypatch.setattr(mt.fam, "train_full", _fast_train_full)

    base_rel = {
        "release_training_contract": contract,
        "dataset_snapshot": snapshot,
        "gcs_prefix": prefix,
        "device": "cpu",
        "generation_mode": "oof_full_fit_release",
        "candidate_type": "oof_full_fit_release",
        "as_of_date": "2030-01-02",
        "market_conditioner_blocks": blocks,
    }

    m5_model_payload = release_model_payload_from_contract(contract, "MASTER")
    assert "full_fit_epochs" not in m5_model_payload
    assert m5_model_payload["fold_early_stop_epochs"] == fold_vals
    m5_payload = {**base_rel, **m5_model_payload}
    m5_out = mt.train_master_universal(m5_payload, read_bytes=rb, save=False, research_device="cpu")
    assert m5_out["status"] == "ok"
    m5_meta = m5_out["metadata"]
    assert m5_meta["deployment_fit"]["epochs"] == 1
    assert m5_meta["fit_report"]["fold_early_stop_epochs"] == fold_vals
    assert m5_meta.get("model_training_config_attestation") is not None
    assert m5_meta["model_training_config_attestation"]["model_name"] == "MASTER"
    assert prof.master_metadata_blocker(m5_meta, expected_model_name="MASTER") is None

    mr3_model_payload = release_model_payload_from_contract(contract, "MASTER_RESID3")
    assert "full_fit_epochs" not in mr3_model_payload
    assert mr3_model_payload["fold_early_stop_epochs"] == fold_vals
    mr3_payload = vc.release_request(
        base_rel,
        "MASTER_RESID3",
        mr3_model_payload,
    )
    mr3_out = mt.train_master_universal(mr3_payload, read_bytes=rb, save=False, research_device="cpu")
    assert mr3_out["status"] == "ok"
    mr3_meta = mr3_out["metadata"]
    assert mr3_meta["deployment_fit"]["epochs"] == 1
    assert mr3_meta["fit_report"]["fold_early_stop_epochs"] == fold_vals
    assert mr3_meta.get("model_training_config_attestation") is not None
    assert mr3_meta["model_training_config_attestation"]["model_name"] == "MASTER_RESID3"
    assert mr3_meta["model_training_config_attestation"]["effective_config"]["data_transform"] == "label_resid3"
    assert mr3_meta["variant_challenger"]["alias"] == "MASTER_RESID3"
    assert prof.master_metadata_blocker(mr3_meta, expected_model_name="MASTER_RESID3") is None
