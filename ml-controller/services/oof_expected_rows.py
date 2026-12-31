"""Deterministic derivation of expected OOF rows per fold from canonical prep & sequence bundles.

Single source of truth shared by:
- ``ml-controller/routers/walk_forward.py`` (auto-populates ``expected_rows_per_family`` and
  ``expected_rows_per_fold`` in controller-generated ``oof_request.json``)
- ``scripts/r33_colab/verify_publish/oof_verifier.py`` (exact row-for-row verification for
  BOTH full-pool families AND sequence-bundle families ``TimeXer``, ``PatchTST``, ``iTransformer``)

Origin of the 34–42 extra rows per fold in sequence families vs canonical prep:
- ``canonical_adjusted_prep.py`` filters rows using per-row ``batch["markets"]`` (dropping rows
  whose venue on that date is ``"UNKNOWN"``).
- ``TimeXer`` (``timexer_job.py`` / ``timexer_training.py``) and ``PatchTST`` / ``iTransformer``
  (``neuralforecast_sequence_runtime.py``) filter using symbol-level modal market from
  ``prep/symbol_market.json`` (or canonical prep unique ``(symbol, market)``) and read price bars
  from ``sequence_records_v3``. Consequently, rows where a valid ``LISTED``/``OTC``/``EMERGING``
  symbol had per-row ``markets == "UNKNOWN"`` in ``oof_forward_prep_v2`` appear in the sequence
  families' OOF output but not in canonical prep. Because both inputs are sealed, the exact
  ``(prediction_date, symbol)`` key set for every fold of all 3 sequence families is 100%
  deterministically derivable.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter
import json
import pickle
from typing import Any, Iterable, Mapping, Sequence

import numpy as np

from services.oof_npz_safe import load_oof_npz, load_sequence_records_npz


class SequenceBundleReadError(ValueError):
    """Raised when sealed sequence bundle files exist/are declared yet fail to read or parse."""

SEQUENCE_BUNDLE_OOF_MODELS: frozenset[str] = frozenset({"TimeXer", "PatchTST", "iTransformer"})
RANKED_MARKETS: frozenset[str] = frozenset({"LISTED", "OTC", "EMERGING"})
DEFAULT_TIMEXER_SEQ_LEN = 168
DEFAULT_TIMEXER_MAX_STALE = 1
DEFAULT_NF_SEQ_LEN = 512
DEFAULT_NF_PRED_LEN = 5
DEFAULT_NF_MIN_OBSERVED_RATIO = 0.95
NF_MIN_LABELS_PER_DATE = 10


def resolve_sequence_min_coverage(*, stage: str = "lifecycle") -> float:
    """Read sequence-family minimum coverage dynamically from ``model_validation_policy.py``."""
    from services.model_validation_policy import _coverage_policy

    policy = _coverage_policy("learned_sequence", stage, "sequence_window")
    return float(policy["min_coverage"])


def _blob_exists(bucket: Any, path: str) -> bool:
    if bucket is None:
        return False
    try:
        blob = bucket.blob(path)
        return bool(blob.exists())
    except Exception:
        return False


def _blob_read_bytes(bucket: Any, path: str) -> bytes | None:
    if bucket is None:
        return None
    try:
        blob = bucket.blob(path)
        if not blob.exists():
            return None
        return bytes(blob.download_as_bytes())
    except Exception:
        return None


def _blob_read_bytes_strict(bucket: Any, path: str) -> bytes | None:
    """Return None if blob does not exist; raise SequenceBundleReadError if it exists but download fails."""
    if bucket is None:
        return None
    try:
        blob = bucket.blob(path)
        exists = bool(blob.exists())
    except Exception as exc:
        raise SequenceBundleReadError(
            f"sequence_blob_exists_failed:{path}:{type(exc).__name__}:{exc}"
        ) from exc
    if not exists:
        return None
    try:
        return bytes(blob.download_as_bytes())
    except Exception as exc:
        raise SequenceBundleReadError(
            f"sequence_blob_download_failed:{path}:{type(exc).__name__}:{exc}"
        ) from exc


def _blob_read_json(bucket: Any, path: str) -> dict[str, Any] | None:
    raw = _blob_read_bytes(bucket, path)
    if raw is None:
        return None
    try:
        doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def _normalize_windows(windows: Sequence[Mapping[str, Any]]) -> list[tuple[int, str, str, str]]:
    """Return sorted list of ``(window_id, fold_id, test_start, test_end)``."""
    parsed: list[tuple[int, str, str, str]] = []
    for entry in windows:
        if not isinstance(entry, Mapping) or entry.get("window_id") is None:
            continue
        wid = int(entry["window_id"])
        fold_id = f"w{wid}"
        test_start = str(entry.get("test_start") or "").strip()[:10]
        test_end = str(entry.get("test_end") or "").strip()[:10]
        if (not test_start or not test_end) and isinstance(entry.get("test_range"), (list, tuple)):
            tr = entry["test_range"]
            if len(tr) == 2:
                test_start = test_start or str(tr[0] or "").strip()[:10]
                test_end = test_end or str(tr[1] or "").strip()[:10]
        if not test_start or not test_end:
            continue
        parsed.append((wid, fold_id, test_start, test_end))
    parsed.sort(key=lambda item: item[0])
    return parsed


def _resolve_batch_paths(
    bucket: Any,
    *,
    prefix: str,
    manifest_path: str,
    batch_count: int | None = None,
) -> list[str]:
    norm_prefix = str(prefix or "").strip().rstrip("/")
    if not norm_prefix:
        return []
    manifest = _blob_read_json(bucket, manifest_path)
    if isinstance(manifest, dict):
        checksums = manifest.get("output_checksums")
        if isinstance(checksums, Mapping):
            npz_paths = sorted(
                str(p) for p in checksums.keys() if str(p).endswith(".npz")
            )
            if npz_paths:
                return npz_paths
        brows = manifest.get("batch_rows")
        if isinstance(brows, list) and brows:
            return [f"{norm_prefix}/prep/batch_{i}.npz" for i in range(len(brows))]
        bcount = int(manifest.get("batch_count") or 0)
        if bcount > 0:
            return [f"{norm_prefix}/prep/batch_{i}.npz" for i in range(bcount)]
    if batch_count is not None and int(batch_count) > 0:
        return [f"{norm_prefix}/prep/batch_{i}.npz" for i in range(int(batch_count))]
    # Fallback probe sequential batch_0.npz, batch_1.npz, ...
    found: list[str] = []
    idx = 0
    while True:
        cand = f"{norm_prefix}/prep/batch_{idx}.npz"
        if not _blob_exists(bucket, cand):
            break
        found.append(cand)
        idx += 1
    return found


def derive_prep_expected_row_counts(
    bucket: Any,
    *,
    prep_gcs_prefix: str,
    windows: Sequence[Mapping[str, Any]],
    batch_count: int | None = None,
) -> tuple[int, dict[str, int]] | None:
    """Fast count-only derivation of canonical prep rows per fold (for controller request creation).

    Reads ONLY the ``dates`` array from each prep shard. Returns ``None`` if prep shards are
    unavailable in ``bucket`` (e.g. minimal mock buckets without ``batch_*.npz``).
    """
    norm_windows = _normalize_windows(windows)
    if not norm_windows or bucket is None:
        return None
    norm_prefix = str(prep_gcs_prefix or "").strip().rstrip("/")
    if not norm_prefix:
        return None
    batch_paths = _resolve_batch_paths(
        bucket,
        prefix=norm_prefix,
        manifest_path=f"{norm_prefix}/prep/manifest.json",
        batch_count=batch_count,
    )
    if not batch_paths:
        return None

    min_te = min(w[2] for w in norm_windows)
    max_te = max(w[3] for w in norm_windows)
    counts: dict[str, int] = {fold_id: 0 for _, fold_id, _, _ in norm_windows}
    loaded_batches = 0

    for bpath in batch_paths:
        raw = _blob_read_bytes(bucket, bpath)
        if raw is None:
            return None
        loaded_batches += 1
        data = load_oof_npz(raw, legacy=True, keys=("dates",))
        if data:
            dates_10 = np.asarray(data["dates"]).astype(str).astype("U10")
            if dates_10.size == 0:
                continue
            # Normalize to YYYY-MM-DD for safe lexicographic comparisons.
            in_any = (dates_10 >= min_te) & (dates_10 <= max_te)
            if not np.any(in_any):
                continue
            sub = dates_10[in_any]
            for _, fold_id, te_s, te_e in norm_windows:
                counts[fold_id] += int(np.sum((sub >= te_s) & (sub <= te_e)))

    if loaded_batches != len(batch_paths):
        return None
    total = sum(counts.values())
    if total <= 0:
        return None
    return total, counts


def derive_prep_expected_keys_by_fold(
    bucket: Any,
    *,
    prep_gcs_prefix: str,
    windows: Sequence[Mapping[str, Any]],
    batch_count: int | None = None,
) -> tuple[dict[str, int], dict[str, set[tuple[str, str]]]] | None:
    """Derive exact ``(prediction_date, symbol)`` sets per fold from canonical prep shards."""
    norm_windows = _normalize_windows(windows)
    if not norm_windows or bucket is None:
        return None
    norm_prefix = str(prep_gcs_prefix or "").strip().rstrip("/")
    if not norm_prefix:
        return None
    batch_paths = _resolve_batch_paths(
        bucket,
        prefix=norm_prefix,
        manifest_path=f"{norm_prefix}/prep/manifest.json",
        batch_count=batch_count,
    )
    if not batch_paths:
        return None

    min_te = min(w[2] for w in norm_windows)
    max_te = max(w[3] for w in norm_windows)
    keys_by_fold: dict[str, set[tuple[str, str]]] = {fold_id: set() for _, fold_id, _, _ in norm_windows}
    loaded_batches = 0

    for bpath in batch_paths:
        raw = _blob_read_bytes(bucket, bpath)
        if raw is None:
            return None
        loaded_batches += 1
        data = load_oof_npz(raw, legacy=True, keys=("dates", "symbols"))
        if data:
            dates = np.asarray(data["dates"]).astype(str).astype("U10")
            in_any = (dates >= min_te) & (dates <= max_te)
            if not np.any(in_any):
                continue
            ds_m = dates[in_any]
            ss_m = np.asarray(data["symbols"])[in_any].astype(str)
            for _, fold_id, te_s, te_e in norm_windows:
                wm = (ds_m >= te_s) & (ds_m <= te_e)
                if np.any(wm):
                    keys_by_fold[fold_id].update(zip(ds_m[wm].tolist(), ss_m[wm].tolist()))

    if loaded_batches != len(batch_paths):
        return None
    counts = {fold_id: len(kset) for fold_id, kset in keys_by_fold.items()}
    if sum(counts.values()) <= 0:
        return None
    return counts, keys_by_fold


def _canonical_session_calendar(records: Sequence[Mapping[str, Any]]) -> list[str]:
    """Exact mirror of ``ml-service/app/sequence_training.py:canonical_session_calendar``."""
    counts: Counter[str] = Counter()
    for record in records or ():
        counts.update({str(value)[:10] for value in (record.get("dates") or ()) if value})
    if not counts:
        return []
    max_coverage = max(counts.values())
    minimum_observations = 1 if len(records) < 10 else 10
    threshold = max(minimum_observations, int(max_coverage * 0.20))
    return sorted(day for day, count in counts.items() if count >= threshold)


def _resolve_profile_sequence_params(
    profile_schema_version: str | None,
) -> dict[str, dict[str, int]]:
    """Read sequence window params from ``active8_release_model_profiles`` when available."""
    params: dict[str, dict[str, int]] = {
        "TimeXer": {
            "seq_len": DEFAULT_TIMEXER_SEQ_LEN,
            "max_stale": DEFAULT_TIMEXER_MAX_STALE,
            "pred_len": 5,
        },
        "PatchTST": {
            "seq_len": DEFAULT_NF_SEQ_LEN,
            "pred_len": DEFAULT_NF_PRED_LEN,
        },
        "iTransformer": {
            "seq_len": DEFAULT_NF_SEQ_LEN,
            "pred_len": DEFAULT_NF_PRED_LEN,
        },
    }
    if not profile_schema_version:
        return params
    try:
        from services.active8_release_model_profiles import model_profiles

        profs = model_profiles(schema_version=str(profile_schema_version).strip())
        if isinstance(profs, Mapping):
            tx_cfg = (profs.get("TimeXer") or {}).get("payload_config") or {}
            tx_set = tx_cfg.get("settings") if isinstance(tx_cfg, Mapping) else {}
            if isinstance(tx_set, Mapping):
                if tx_set.get("seq_len"):
                    params["TimeXer"]["seq_len"] = int(tx_set["seq_len"])
                if tx_set.get("max_exogenous_staleness_sessions") is not None:
                    params["TimeXer"]["max_stale"] = int(tx_set["max_exogenous_staleness_sessions"])
                if tx_set.get("pred_len"):
                    params["TimeXer"]["pred_len"] = int(tx_set["pred_len"])
            for nf_name in ("PatchTST", "iTransformer"):
                nf_cfg = (profs.get(nf_name) or {}).get("payload_config") or {}
                if isinstance(nf_cfg, Mapping):
                    if nf_cfg.get("seq_len"):
                        params[nf_name]["seq_len"] = int(nf_cfg["seq_len"])
                    if nf_cfg.get("pred_len"):
                        params[nf_name]["pred_len"] = int(nf_cfg["pred_len"])
    except Exception:
        pass
    return params


def _derive_nf_keys_by_fold(
    nf_records: Sequence[Mapping[str, Any]],
    *,
    norm_windows: Sequence[tuple[int, str, str, str]],
    seq_len: int,
    pred_len: int,
    min_observed_ratio: float = DEFAULT_NF_MIN_OBSERVED_RATIO,
    legacy_unaligned: bool = False,
) -> dict[str, set[tuple[str, str]]]:
    """Vectorized exact mirror of ``neuralforecast_sequence_runtime._dense_oof_eval_panel``."""
    nf_cal = _canonical_session_calendar(nf_records)
    nf_cal_idx = {d: i for i, d in enumerate(nf_cal)}
    n_cal = len(nf_cal)
    min_te = min(w[2] for w in norm_windows)
    max_te = max(w[3] for w in norm_windows)
    test_idxs = [nf_cal_idx[d] for d in nf_cal if min_te <= d <= max_te]

    per_date: dict[str, set[str]] = {}
    for rec in nf_records:
        sym = str(rec.get("symbol") or "").strip()
        if not sym:
            continue
        raw_dates = rec.get("dates") or ()
        raw_close = rec.get("close") or ()
        raw_open = rec.get("open") or ()
        if not raw_dates or len(raw_dates) != len(raw_close) or len(raw_dates) != len(raw_open):
            continue
        s_dates = [str(v)[:10] for v in raw_dates]
        if any(s_dates[i] < s_dates[i - 1] for i in range(1, len(s_dates))):
            continue
        if legacy_unaligned:
            dset = set(s_dates)
            for si in test_idxs:
                if si < seq_len - 1 or si + pred_len >= n_cal:
                    continue
                sd = nf_cal[si]
                if sd not in dset or nf_cal[si + 1] not in dset or nf_cal[si + pred_len] not in dset:
                    continue
                end = bisect_right(s_dates, sd)
                if end < seq_len or s_dates[end - 1] != sd:
                    continue
                per_date.setdefault(sd, set()).add(sym)
        else:
            first_d = s_dates[0]
            present = np.zeros(n_cal, dtype=np.int32)
            for d in s_dates:
                idx = nf_cal_idx.get(d)
                if idx is not None:
                    present[idx] = 1
            pref = np.r_[0, np.cumsum(present)]
            for si in test_idxs:
                if si < seq_len - 1 or si + pred_len >= n_cal:
                    continue
                if not present[si] or not present[si + 1] or not present[si + pred_len]:
                    continue
                if first_d > nf_cal[si - seq_len + 1]:
                    continue
                obs = int(pref[si + 1] - pref[si - seq_len + 1])
                if obs / seq_len < float(min_observed_ratio):
                    continue
                per_date.setdefault(nf_cal[si], set()).add(sym)

    out: dict[str, set[tuple[str, str]]] = {fold_id: set() for _, fold_id, _, _ in norm_windows}
    for _, fold_id, te_s, te_e in norm_windows:
        for d, syms in per_date.items():
            if te_s <= d <= te_e and len(syms) >= NF_MIN_LABELS_PER_DATE:
                for s in syms:
                    out[fold_id].add((d, s))
    return out


def _derive_timexer_keys_by_fold(
    seq_records: Sequence[Mapping[str, Any]],
    *,
    src_dates_by_sym: Mapping[str, np.ndarray],
    symbol_market: Mapping[str, str],
    norm_windows: Sequence[tuple[int, str, str, str]],
    seq_len: int = DEFAULT_TIMEXER_SEQ_LEN,
    max_stale: int = DEFAULT_TIMEXER_MAX_STALE,
    pred_len: int = 5,
) -> dict[str, set[tuple[str, str]]]:
    """Exact mirror of ``ml-service/app/timexer_training.py:load_windows`` test-row selection."""
    tx_cal = _canonical_session_calendar(seq_records)
    tx_cal_arr = np.asarray(tx_cal)
    min_te = min(w[2] for w in norm_windows)
    max_te = max(w[3] for w in norm_windows)

    out: dict[str, set[tuple[str, str]]] = {fold_id: set() for _, fold_id, _, _ in norm_windows}
    seen_symbols: set[str] = set()
    for rec in seq_records:
        sym = str(rec.get("symbol") or "").strip()
        if not sym or sym in seen_symbols:
            continue
        seen_symbols.add(sym)
        if sym not in src_dates_by_sym or sym not in symbol_market:
            continue
        f_dates = src_dates_by_sym[sym]
        dates = np.asarray([str(v)[:10] for v in (rec.get("dates") or ())], dtype="U10")
        if dates.size < seq_len + pred_len:
            continue
        indices = np.searchsorted(f_dates, dates, side="right") - 1
        safe_idx = np.maximum(indices, 0)
        observed = f_dates[safe_idx]
        age = (
            np.searchsorted(tx_cal_arr, dates, side="right")
            - np.searchsorted(tx_cal_arr, observed, side="right")
        )
        invalid = (indices < 0) | (observed > dates) | (age > max_stale)
        invalid_prefix = np.r_[0, np.cumsum(invalid)]
        ends = np.arange(seq_len - 1, len(dates) - pred_len)
        if ends.size == 0:
            continue
        sig_days = dates[ends]
        keep = (sig_days >= min_te) & (sig_days <= max_te)
        ends, sig_days = ends[keep], sig_days[keep]
        if ends.size == 0:
            continue
        ci = np.searchsorted(tx_cal_arr, sig_days)
        in_cal = (ci < len(tx_cal_arr)) & (tx_cal_arr[np.minimum(ci, len(tx_cal_arr) - 1)] == sig_days)
        ends, sig_days, ci = ends[in_cal], sig_days[in_cal], ci[in_cal]
        if ends.size == 0:
            continue
        session = ci + pred_len < len(tx_cal_arr)
        session[session] = (
            (dates[ends[session] + 1] == tx_cal_arr[ci[session] + 1])
            & (dates[ends[session] + pred_len] == tx_cal_arr[ci[session] + pred_len])
        )
        ends, sig_days = ends[session], sig_days[session]
        if ends.size == 0:
            continue
        aligned = (observed[ends] == sig_days) & (
            invalid_prefix[ends + 1] == invalid_prefix[ends - seq_len + 1]
        )
        sig_days = sig_days[aligned]
        for sd in sig_days.tolist():
            for _, fold_id, te_s, te_e in norm_windows:
                if te_s <= sd <= te_e:
                    out[fold_id].add((sd, sym))
    return out


def derive_sequence_expected_keys(
    bucket: Any,
    *,
    prep_gcs_prefix: str,
    sequence_gcs_prefix: str | None,
    windows: Sequence[Mapping[str, Any]],
    models: Iterable[str],
    sequence_batch_count: int | None = None,
    profile_schema_version: str | None = None,
    legacy_nf_unaligned: bool = False,
) -> dict[str, dict[str, set[tuple[str, str]]]]:
    """Derive exact expected ``(prediction_date, symbol)`` sets per ``(model_name, fold_id)``.

    Returns a mapping ``{model_name: {fold_id: set((date, symbol))}}`` for every requested
    sequence-bundle model whose required sealed inputs exist in ``bucket``. Models whose
    inputs are absent from ``bucket`` are omitted from the returned dict.
    """
    target_models = [m for m in models if m in SEQUENCE_BUNDLE_OOF_MODELS]
    if not target_models or bucket is None:
        return {}
    norm_windows = _normalize_windows(windows)
    if not norm_windows:
        return {}

    norm_prep = str(prep_gcs_prefix or "").strip().rstrip("/")
    prep_manifest = _blob_read_json(bucket, f"{norm_prep}/prep/manifest.json") if norm_prep else None
    eff_seq_prefix = str(
        sequence_gcs_prefix
        or (prep_manifest.get("sequence_gcs_prefix") if isinstance(prep_manifest, dict) else "")
        or ""
    ).strip().rstrip("/")
    if not eff_seq_prefix:
        return {}

    seq_manifest_path = f"{eff_seq_prefix}/prep/sequence_manifest.json"
    seq_manifest: dict[str, Any] | None = None
    manifest_declared_shards = False
    if _blob_exists(bucket, seq_manifest_path):
        raw_seq_manifest = _blob_read_bytes_strict(bucket, seq_manifest_path)
        if raw_seq_manifest is None:
            raise SequenceBundleReadError(f"sequence_manifest_unreadable:{seq_manifest_path}")
        try:
            parsed_sm = json.loads(raw_seq_manifest.decode("utf-8").lstrip("\ufeff"))
        except Exception as exc:
            raise SequenceBundleReadError(
                f"sequence_manifest_invalid_json:{seq_manifest_path}:{exc}"
            ) from exc
        if not isinstance(parsed_sm, dict):
            raise SequenceBundleReadError(f"sequence_manifest_not_object:{seq_manifest_path}")
        seq_manifest = parsed_sm
        sm_checksums = seq_manifest.get("output_checksums")
        sm_brows = seq_manifest.get("batch_rows")
        if (
            (isinstance(sm_checksums, Mapping) and any(str(p).endswith(".npz") for p in sm_checksums))
            or (isinstance(sm_brows, list) and bool(sm_brows))
        ):
            manifest_declared_shards = True

    seq_batch_paths = _resolve_batch_paths(
        bucket,
        prefix=eff_seq_prefix,
        manifest_path=seq_manifest_path,
        batch_count=sequence_batch_count,
    )
    if not seq_batch_paths:
        return {}
    any_shard_exists = any(_blob_exists(bucket, sp) for sp in seq_batch_paths)
    if not manifest_declared_shards and not any_shard_exists:
        return {}

    # Sequence bundle files exist or are explicitly declared in sequence_manifest.json:
    # fail explicitly on ANY read/parse error — never silently fall back to coverage threshold!
    symbol_market_path = f"{norm_prep}/prep/symbol_market.json" if norm_prep else ""
    raw_symbol_market = _blob_read_bytes_strict(bucket, symbol_market_path) if symbol_market_path else None
    if raw_symbol_market is None:
        raise SequenceBundleReadError(f"sequence_symbol_market_missing:{symbol_market_path}")
    try:
        symbol_market = json.loads(raw_symbol_market.decode("utf-8").lstrip("\ufeff"))
    except Exception as exc:
        raise SequenceBundleReadError(
            f"sequence_symbol_market_unreadable:{symbol_market_path}:{exc}"
        ) from exc
    if not isinstance(symbol_market, dict) or not symbol_market:
        raise SequenceBundleReadError(f"sequence_symbol_market_empty:{symbol_market_path}")

    seq_records: list[dict[str, Any]] = []
    for spath in seq_batch_paths:
        raw = _blob_read_bytes_strict(bucket, spath)
        if raw is None:
            raise SequenceBundleReadError(f"sequence_shard_missing:{spath}")
        try:
            rows = load_sequence_records_npz(raw)
        except (ValueError, pickle.UnpicklingError, OSError) as exc:
            raise SequenceBundleReadError(f"sequence_shard_unreadable:{spath}:{exc}") from exc
        for row in rows:
            if row.get("close"):
                seq_records.append(row)
    if not seq_records:
        raise SequenceBundleReadError(f"sequence_records_empty:{eff_seq_prefix}")

    params = _resolve_profile_sequence_params(profile_schema_version)
    derived: dict[str, dict[str, set[tuple[str, str]]]] = {}

    nf_models = [m for m in target_models if m in {"PatchTST", "iTransformer"}]
    if nf_models:
        nf_records = [
            rec
            for rec in seq_records
            if str(symbol_market.get(str(rec.get("symbol") or "")) or "") in RANKED_MARKETS
        ]
        if nf_records:
            cache_by_cfg: dict[tuple[int, int], dict[str, set[tuple[str, str]]]] = {}
            for nf_name in nf_models:
                cfg_key = (params[nf_name]["seq_len"], params[nf_name]["pred_len"])
                if cfg_key not in cache_by_cfg:
                    cache_by_cfg[cfg_key] = _derive_nf_keys_by_fold(
                        nf_records,
                        norm_windows=norm_windows,
                        seq_len=cfg_key[0],
                        pred_len=cfg_key[1],
                        legacy_unaligned=legacy_nf_unaligned,
                    )
                derived[nf_name] = cache_by_cfg[cfg_key]

    if "TimeXer" in target_models and isinstance(prep_manifest, dict):
        src_prefix = str(prep_manifest.get("source_gcs_prefix") or "").strip().rstrip("/")
        if src_prefix:
            src_checksums = prep_manifest.get("source_checksums")
            src_declared = isinstance(src_checksums, Mapping) and any(
                str(p).endswith(".npz") for p in src_checksums.keys()
            )
            if isinstance(src_checksums, Mapping):
                src_paths = sorted(str(p) for p in src_checksums.keys() if str(p).endswith(".npz"))
            else:
                src_paths = _resolve_batch_paths(
                    bucket,
                    prefix=src_prefix,
                    manifest_path=f"{src_prefix}/prep/immutable_receipt.json",
                )
            if src_paths and (src_declared or any(_blob_exists(bucket, p) for p in src_paths)):
                src_dates_by_sym: dict[str, np.ndarray] = {}
                for spath in src_paths:
                    raw = _blob_read_bytes_strict(bucket, spath)
                    if raw is None:
                        raise SequenceBundleReadError(f"sequence_source_shard_missing:{spath}")
                    try:
                        data = load_oof_npz(raw, legacy=True, keys=("dates", "symbols"))
                    except (ValueError, pickle.UnpicklingError, OSError) as exc:
                        raise SequenceBundleReadError(
                            f"sequence_source_shard_unreadable:{spath}:{exc}"
                        ) from exc
                    if data:
                        ds = np.asarray(data["dates"]).astype(str).astype("U10")
                        ss = np.asarray(data["symbols"]).astype(str)
                        order = np.lexsort((ds, ss))
                        ss_o = ss[order]
                        ds_o = ds[order].astype("U10")
                        bounds = np.flatnonzero(np.r_[True, ss_o[1:] != ss_o[:-1], True])
                        for a, b in zip(bounds[:-1], bounds[1:]):
                            src_dates_by_sym[str(ss_o[a])] = ds_o[a:b]
                if not src_dates_by_sym:
                    raise SequenceBundleReadError(f"sequence_source_dates_empty:{src_prefix}")
                derived["TimeXer"] = _derive_timexer_keys_by_fold(
                    seq_records,
                    src_dates_by_sym=src_dates_by_sym,
                    symbol_market=symbol_market,
                    norm_windows=norm_windows,
                    seq_len=params["TimeXer"]["seq_len"],
                    max_stale=params["TimeXer"]["max_stale"],
                    pred_len=params["TimeXer"]["pred_len"],
                )

    return derived
