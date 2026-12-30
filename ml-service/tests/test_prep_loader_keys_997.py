"""Card #997 regression tests for `modernnca_training.load_prep_matrix` (shared by ModernNCA & MASTER).

Formal Modal `prep/batch_*.npz` shards written by `universal_training.prep_universal_batch` include
non-string object arrays `series_close` (elements are `list`) and `sequence_records` (elements are
`dict`). Calling `load_oof_npz(raw, legacy=True)` without `keys=ROW_KEYS` fails with
`oof_npz_legacy_non_str_element:series_close:list`, breaking all 6 ModernNCA / MASTER models.

Verifies:
1. Formal-schema prep batches containing `series_close` (list elements) and `sequence_records`
   (dict elements) load cleanly in `load_prep_matrix`, `train_modernnca_universal`, and
   `train_master_universal`.
2. Dropping `keys` turns tests red (`oof_npz_legacy_non_str_element`) for both ModernNCA and MASTER
   as well as direct `load_oof_npz(raw, legacy=True)`.
3. Missing ANY required key in `ROW_KEYS` fails closed (`oof_npz_missing_keys:<key>`).
4. `load_oof_npz` security guarantees are NOT relaxed (non-str element or pickle gadget inside a
   required key is rejected without executing `__reduce__`; unread key gadget is never executed).
"""
from __future__ import annotations

import hashlib
import io
import json
import pickle

import numpy as np
import pytest

from app import master_family as master_fam
from app import master_training as master_tr
from app import modernnca_family as nca_fam
from app import modernnca_training as nca_tr
from app import oof_npz_safe
from app.formal_feature_contract import FEATURES131
from tests.test_market_conditioner_extra import sessions
from tests.test_market_conditioner_release import _blocks, small_market  # noqa: F401


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _make_object_array(items: list) -> np.ndarray:
    arr = np.empty(len(items), dtype=object)
    for idx, item in enumerate(items):
        arr[idx] = item
    return arr


def _build_formal_prep_store(
    days: list[str],
    *,
    prefix: str = "universal/test997",
    n_syms: int = 24,
    n_batches: int = 2,
    omit_key: str | None = None,
    override_batch0_arrays: dict[str, np.ndarray] | None = None,
    seed: int = 997,
) -> tuple[dict[str, bytes], dict, list[str]]:
    """Build an in-memory formal-schema prep archive (`manifest.json`, `feature_names.json`,
    and `batch_{i}.npz`) including `series_close` (list elements) and `sequence_records`
    (dict elements), matching `universal_training.prep_universal_batch`."""
    rng = np.random.default_rng(seed)
    n_days = len(days)
    syms = [f"{2300 + i}" for i in range(n_syms)]
    last_dt = np.datetime64(days[-1])
    extra_days = [str(np.busday_offset(last_dt, k, roll="forward")) for k in range(1, 8)]
    full_cal = list(days) + extra_days

    row_dates = np.repeat(np.asarray(days), n_syms)
    row_syms = np.tile(np.asarray(syms), n_days)
    n_total = len(row_dates)
    X_all = rng.normal(0.0, 1.0, size=(n_total, len(FEATURES131))).astype(np.float32)
    us_idx = FEATURES131.index("us_sentiment_score")
    adv_idx = FEATURES131.index("advance_ratio")
    for di, d in enumerate(days):
        m = row_dates == d
        X_all[m, us_idx] = 0.1 + 0.005 * di
        X_all[m, adv_idx] = 0.5 + 0.002 * (di % 10)

    target_all = rng.normal(0.0, 0.02, size=n_total).astype(np.float64)
    y_all = np.clip(0.5 + target_all, 0.0, 1.0).astype(np.float64)
    markets_all = np.full(n_total, "TWSE", dtype="<U8")
    sectors_all = np.full(n_total, "tech", dtype="<U8")
    lkd_all = np.repeat(np.asarray(full_cal[5 : n_days + 5]), n_syms)

    # Split rows across n_batches shards
    splits = np.array_split(np.arange(n_total), n_batches)
    store: dict[str, bytes] = {}
    output_checksums: dict[str, str] = {}
    batch_rows: list[int] = []

    fn_path = f"{prefix}/prep/feature_names.json"
    fn_bytes = json.dumps(list(FEATURES131)).encode("utf-8")
    store[fn_path] = fn_bytes
    output_checksums[fn_path] = _sha(fn_bytes)

    for b_idx, idx in enumerate(splits):
        batch_rows.append(int(len(idx)))
        batch_syms = sorted(set(row_syms[idx].tolist()))
        series_close = _make_object_array(
            [[100.0 + float(j), 101.5 + float(j), 102.25 + float(j)] for j in range(len(batch_syms))]
        )
        sequence_records = _make_object_array(
            [
                {
                    "symbol": s,
                    "dates": list(days[:5]),
                    "open": [100.0, 100.5, 101.0, 101.5, 102.0],
                    "close": [100.5, 101.0, 101.5, 102.0, 102.5],
                }
                for s in batch_syms
            ]
        )
        arrays: dict[str, np.ndarray] = {
            "X": X_all[idx],
            "y": y_all[idx],
            "target_returns": target_all[idx],
            # Object-typed string arrays match legacy Modal prep shards
            "dates": np.asarray(row_dates[idx].tolist(), dtype=object),
            "symbols": np.asarray(row_syms[idx].tolist(), dtype=object),
            "markets": np.asarray(markets_all[idx].tolist(), dtype=object),
            "label_known_dates": np.asarray(lkd_all[idx].tolist(), dtype=object),
            "sectors": np.asarray(sectors_all[idx].tolist(), dtype=object),
            "missingness_rates": np.zeros(len(FEATURES131), dtype=np.float64),
            "series_close": series_close,
            "sequence_records": sequence_records,
        }
        if b_idx == 0 and override_batch0_arrays:
            arrays.update(override_batch0_arrays)
        if b_idx == 0 and omit_key is not None:
            arrays.pop(omit_key, None)

        buf = io.BytesIO()
        np.savez_compressed(buf, **arrays)
        raw = buf.getvalue()
        b_path = f"{prefix}/prep/batch_{b_idx}.npz"
        store[b_path] = raw
        output_checksums[b_path] = _sha(raw)

    manifest = {
        "status": "ready",
        "batch_count": n_batches,
        "batch_rows": batch_rows,
        "output_checksums": output_checksums,
    }
    manifest["manifest_checksum"] = _sha(json.dumps(manifest, sort_keys=True).encode("utf-8"))
    store[f"{prefix}/prep/manifest.json"] = json.dumps(manifest, sort_keys=True).encode("utf-8")
    return store, manifest, syms


def test_load_prep_matrix_reads_formal_schema_with_series_close_and_sequence_records(monkeypatch):
    days = [str(d)[:10] for d in sessions(20)]
    prefix = "universal/test997_load"
    store, manifest, _ = _build_formal_prep_store(days, prefix=prefix, n_syms=10, n_batches=2)

    # 1. Verify raw batch_0 genuinely fails without `keys` (reproduces Card #997 production failure)
    batch0_raw = store[f"{prefix}/prep/batch_0.npz"]
    with pytest.raises(ValueError, match=r"oof_npz_legacy_non_str_element:(series_close:list|sequence_records:dict)"):
        oof_npz_safe.load_oof_npz(batch0_raw, legacy=True)

    # Also verify each non-str column independently trips `load_oof_npz(..., legacy=True)` without `keys`
    for col_name, elem, expected_type in (
        ("series_close", [100.0, 101.0], "list"),
        ("sequence_records", {"symbol": "2330", "close": [100.0]}, "dict"),
    ):
        buf = io.BytesIO()
        np.savez_compressed(
            buf,
            X=np.zeros((2, 3), dtype=np.float32),
            **{col_name: _make_object_array([elem])},
        )
        with pytest.raises(ValueError, match=rf"oof_npz_legacy_non_str_element:{col_name}:{expected_type}"):
            oof_npz_safe.load_oof_npz(buf.getvalue(), legacy=True)

    # 2. Verify `load_prep_matrix` passes `keys=ROW_KEYS` and reads both shards cleanly
    seen_keys: list[tuple[str, ...] | None] = []
    orig_loader = oof_npz_safe.load_oof_npz

    def _spy_loader(raw_or_path, *, legacy=False, keys=None):
        seen_keys.append(tuple(keys) if keys is not None else None)
        return orig_loader(raw_or_path, legacy=legacy, keys=keys)

    monkeypatch.setattr(oof_npz_safe, "load_oof_npz", _spy_loader)

    rows, feature_names, loaded_manifest, _chk = nca_tr.load_prep_matrix(store.__getitem__, prefix, batch_count=2)
    assert len(seen_keys) == 2
    assert all(k is not None and set(k) == set(nca_tr.ROW_KEYS) for k in seen_keys)
    assert set(rows.keys()) == set(nca_tr.ROW_KEYS)
    assert rows["X"].shape == (len(days) * 10, len(FEATURES131))
    assert rows["X"].dtype == np.float32
    assert rows["target_returns"].dtype == np.float64
    assert feature_names == list(FEATURES131)
    assert loaded_manifest["batch_rows"] == manifest["batch_rows"]

    # 3. Mutation kill: stripping `keys` MUST turn `load_prep_matrix` red
    monkeypatch.setattr(
        oof_npz_safe,
        "load_oof_npz",
        lambda raw_or_path, *, legacy=False, keys=None: orig_loader(raw_or_path, legacy=legacy, keys=None),
    )
    with pytest.raises(ValueError, match=r"oof_npz_legacy_non_str_element:(series_close:list|sequence_records:dict)"):
        nca_tr.load_prep_matrix(store.__getitem__, prefix, batch_count=2)


def test_modernnca_and_master_train_read_formal_prep_batches_and_fail_without_keys(monkeypatch, small_market):
    """End-to-end check on both ModernNCA and MASTER trainers using formal-schema prep batches
    with `series_close` (list) and `sequence_records` (dict)."""
    pytest.importorskip("torch")
    blocks, cut = _blocks(sessions(150))
    days = [str(d)[:10] for d in cut[-55:]]
    prefix = "universal/test997_e2e"
    store, _manifest, _syms = _build_formal_prep_store(days, prefix=prefix, n_syms=24, n_batches=2)

    # Keep CPU run fast while exercising real load_prep_matrix -> transform -> train_fold -> predict
    monkeypatch.setattr(
        nca_fam,
        "DEFAULT_CONFIG",
        {
            **nca_fam.DEFAULT_CONFIG,
            "d_embed": 16,
            "d_hidden": 32,
            "n_freq": 4,
            "batch_size": 64,
            "train_bank_size": 32,
            "eval_bank_size": 64,
            "steps_per_epoch_min": 1,
            "steps_per_epoch_max": 2,
        },
    )
    monkeypatch.setattr(
        master_fam,
        "DEFAULT_CONFIG",
        {
            **master_fam.DEFAULT_CONFIG,
            "d_model": 16,
            "nhead": 4,
            "min_stocks_per_day": 6,
        },
    )

    common_payload = {
        "gcs_prefix": prefix,
        "batch_count": 2,
        "generation_mode": "purged_oof",
        "train_start": days[0],
        "train_end": days[34],
        "test_start": days[42],
        "test_end": days[-1],
        "label_horizon_days": 5,
        "window_id": 0,
        "device": "cpu",
        "max_epochs": 2,
        "early_stop": 1,
        "n_seeds": 1,
        "market_conditioner_blocks": blocks,
    }

    nca_res = nca_tr.train_modernnca_universal(
        {**common_payload},
        read_bytes=store.__getitem__,
        save=False,
        research_device="cpu",
    )
    assert nca_res["status"] == "ok"
    assert nca_res["model"] == "ModernNCA"
    assert nca_res["oof"] is not None
    assert len(nca_res["oof"]["raw_scores"]) > 0
    assert np.isfinite(nca_res["oof"]["raw_scores"]).all()

    master_res = master_tr.train_master_universal(
        {**common_payload},
        read_bytes=store.__getitem__,
        save=False,
        research_device="cpu",
    )
    assert master_res["status"] == "ok"
    assert master_res["model"] == "MASTER"
    assert master_res["oof"] is not None
    assert len(master_res["oof"]["raw_scores"]) > 0
    assert np.isfinite(master_res["oof"]["raw_scores"]).all()

    # Mutation kill: dropping `keys` in `load_oof_npz` MUST make BOTH ModernNCA and MASTER fail
    orig_loader = oof_npz_safe.load_oof_npz
    monkeypatch.setattr(
        oof_npz_safe,
        "load_oof_npz",
        lambda raw_or_path, *, legacy=False, keys=None: orig_loader(raw_or_path, legacy=legacy, keys=None),
    )
    with pytest.raises(ValueError, match=r"oof_npz_legacy_non_str_element:(series_close:list|sequence_records:dict)"):
        nca_tr.train_modernnca_universal(
            {**common_payload},
            read_bytes=store.__getitem__,
            save=False,
            research_device="cpu",
        )
    with pytest.raises(ValueError, match=r"oof_npz_legacy_non_str_element:(series_close:list|sequence_records:dict)"):
        master_tr.train_master_universal(
            {**common_payload},
            read_bytes=store.__getitem__,
            save=False,
            research_device="cpu",
        )


@pytest.mark.parametrize("missing_key", nca_tr.ROW_KEYS)
def test_load_prep_matrix_fails_closed_when_any_required_row_key_missing(missing_key: str):
    days = [str(d)[:10] for d in sessions(6)]
    prefix = f"universal/test997_missing_{missing_key}"
    store, _manifest, _syms = _build_formal_prep_store(
        days,
        prefix=prefix,
        n_syms=4,
        n_batches=1,
        omit_key=missing_key,
    )
    with pytest.raises(ValueError, match=rf"oof_npz_missing_keys:.*{missing_key}"):
        nca_tr.load_prep_matrix(store.__getitem__, prefix, batch_count=1)


_POISON_HITS: list[str] = []


def _record_poison(tag: str) -> str:
    _POISON_HITS.append(tag)
    return tag


class _PoisonGadget:
    def __init__(self, tag: str):
        self.tag = tag

    def __reduce__(self):
        return (_record_poison, (self.tag,))


def test_load_prep_matrix_preserves_safe_reader_security_no_relaxation():
    """Confirm `load_oof_npz` itself was NOT relaxed: non-str elements or pickle gadgets in any
    required key fail closed without executing `__reduce__`, while unread keys are never unpickled."""
    days = [str(d)[:10] for d in sessions(4)]
    n_syms = 4
    n_rows = len(days) * n_syms

    # 1. Non-str (list) inside required key `dates` MUST still be rejected
    bad_dates = _make_object_array([["2026-01-01"]] + [days[0]] * (n_rows - 1))
    prefix_bad = "universal/test997_bad_dates"
    store_bad, _, _ = _build_formal_prep_store(
        days,
        prefix=prefix_bad,
        n_syms=n_syms,
        n_batches=1,
        override_batch0_arrays={"dates": bad_dates},
    )
    with pytest.raises(ValueError, match=r"oof_npz_legacy_non_str_element:dates:list"):
        nca_tr.load_prep_matrix(store_bad.__getitem__, prefix_bad, batch_count=1)

    # 2. Pickle gadget inside required key `dates` MUST fail closed and NEVER execute
    _POISON_HITS.clear()
    poison_dates = _make_object_array([_PoisonGadget("read_key")] + [days[0]] * (n_rows - 1))
    prefix_poison = "universal/test997_poison_dates"
    store_poison, _, _ = _build_formal_prep_store(
        days,
        prefix=prefix_poison,
        n_syms=n_syms,
        n_batches=1,
        override_batch0_arrays={"dates": poison_dates},
    )
    with pytest.raises((ValueError, pickle.UnpicklingError), match=r"forbidden_global|non_str|forbidden"):
        nca_tr.load_prep_matrix(store_poison.__getitem__, prefix_poison, batch_count=1)
    assert _POISON_HITS == []

    # 3. Pickle gadget inside unread `sequence_records` is never unpickled or executed
    _POISON_HITS.clear()
    poison_seq = _make_object_array([_PoisonGadget("unread_key")])
    prefix_unread = "universal/test997_poison_unread"
    store_unread, _, _ = _build_formal_prep_store(
        days,
        prefix=prefix_unread,
        n_syms=n_syms,
        n_batches=1,
        override_batch0_arrays={"sequence_records": poison_seq},
    )
    rows, _, _, _ = nca_tr.load_prep_matrix(store_unread.__getitem__, prefix_unread, batch_count=1)
    assert rows["X"].shape == (n_rows, len(FEATURES131))
    assert _POISON_HITS == []
