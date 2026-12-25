"""Single-owner resolver for ModernNCA / MASTER family 7-fold median full-fit epochs.

Wei 2026-12-15 rule (SPEC output/nn-full-fit-epochs-20261222/SPEC.md):
- Applies to every alias whose base family is ModernNCA or MASTER (derived generically from
  `alpha_model_roster.R33_CHALLENGER_BASE`; never hardcodes an alias list). ALSTM stays fixed at 2.
- Reads every fold window's metadata (`metadata_path`) from the cohort manifest, extracts
  `metrics.median_best_epochs_trained`, verifies model/variant identity, producer SHA, `mode=fold`,
  and `1 <= value <= profile.max_epochs` (from `active8_release_model_profiles`, never hardcoded).
- Computes `epochs = max(1, int(round(median(fold_values))))`, identical to
  `modernnca_family.median_full_fit_epochs` and `master_family.median_full_fit_epochs`.
- Fails closed (no default fallback, no env override) on any missing window, duplicate window,
  identity mismatch, or invalid value; transient storage errors propagate so lifecycle retries.
"""
from __future__ import annotations

import hashlib
import json
import math
import statistics
from typing import Any, Callable, Iterable, Sequence

from .active8_release_model_profiles import model_profile
from .alpha_model_roster import (
    R33_CHALLENGER_BASE,
    R33_CHALLENGER_SLOTS,
    R33_VARIANT_CHALLENGER_BASE,
)
from .formal_feature_contract import R33_PROFILE


MEDIAN_EPOCH_FULL_FIT_FAMILIES: tuple[str, ...] = ("ModernNCA", "MASTER")
DEFAULT_MIN_FOLDS: int = 7
DEPLOYMENT_EPOCHS_ENTRY_KEYS: frozenset[str] = frozenset({
    "fold_values",
    "window_ids",
    "metadata_sha256",
    "epochs",
})


class FullFitEpochsError(ValueError):
    """Fail-closed error carrying exact alias/window gaps for unsealed lifecycle reporting."""

    def __init__(self, message: str, *, gaps: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.gaps: dict[str, Any] = dict(gaps or {})


def _default_min_folds(schema_version: str = R33_PROFILE) -> int:
    try:
        from routers.walk_forward import OOF_PROMOTION_MIN_FOLDS, _oof_training_min_folds
        return max(int(OOF_PROMOTION_MIN_FOLDS), int(_oof_training_min_folds(schema_version)))
    except Exception:
        return DEFAULT_MIN_FOLDS


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_hex(value: Any, length: int) -> bool:
    s = str(value or "").strip().lower()
    return len(s) == length and all(c in "0123456789abcdef" for c in s)


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        return "nonfinite:nan" if math.isnan(value) else ("nonfinite:inf" if value > 0 else "nonfinite:-inf")
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def canonical_metadata_sha256(metadata: dict[str, Any]) -> str:
    raw = json.dumps(
        _json_safe(metadata),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def base_family_of(alias: str) -> str:
    """Resolve any family or challenger alias to its base family via the canonical roster."""
    name = str(alias or "").strip()
    base = R33_CHALLENGER_BASE.get(name)
    return base[0] if base is not None else name


def requires_fold_early_stop_epochs(alias: str) -> bool:
    """True iff `alias` belongs to a ModernNCA / MASTER family requiring 7-fold median epochs."""
    return base_family_of(alias) in MEDIAN_EPOCH_FULL_FIT_FAMILIES


def applicable_aliases(models: Iterable[str] | None) -> tuple[str, ...]:
    """Return the models in `models` requiring fold early-stop median epochs, preserving order."""
    out: list[str] = []
    seen: set[str] = set()
    for raw in models or ():
        name = str(raw or "").strip()
        if name and name not in seen and requires_fold_early_stop_epochs(name):
            seen.add(name)
            out.append(name)
    return tuple(out)


def median_full_fit_epochs(fold_early_stop_epochs: Sequence[int]) -> int:
    """Wei 2026-12-15 rule: deployment full-fit epochs = max(1, int(round(median(fold_values)))).

    Matches `ml-service/app/modernnca_family.py:median_full_fit_epochs` and
    `ml-service/app/master_family.py:median_full_fit_epochs` exactly (Python round-half-to-even).
    """
    if not isinstance(fold_early_stop_epochs, Sequence) or isinstance(fold_early_stop_epochs, (str, bytes)):
        raise ValueError("r33_full_fit_epochs_invalid")
    vals: list[int] = []
    for raw in fold_early_stop_epochs:
        if not _is_strict_int(raw) or raw < 1:
            raise ValueError("r33_full_fit_epochs_invalid")
        vals.append(int(raw))
    if not vals:
        raise ValueError("r33_full_fit_epochs_invalid")
    return max(1, int(round(float(statistics.median(vals)))))


def max_epochs_for_alias(
    alias: str,
    *,
    execution_profile: str | None = None,
    schema_version: str = R33_PROFILE,
    profile: dict[str, Any] | None = None,
) -> int:
    """Read the family's upper bound `max_epochs` from its release profile (never hardcoded)."""
    resolved = profile if isinstance(profile, dict) and profile else model_profile(
        alias,
        execution_profile=execution_profile,
        schema_version=schema_version,
    )
    payload_cfg = resolved.get("payload_config") if isinstance(resolved.get("payload_config"), dict) else {}
    max_ep = payload_cfg.get("max_epochs")
    if not _is_strict_int(max_ep) or max_ep < 1:
        raise ValueError(f"r33_full_fit_max_epochs_missing:{alias}")
    return int(max_ep)


def _challenger_slot_of(alias: str) -> str | None:
    slots = [slot for slot, mapped in R33_CHALLENGER_SLOTS.items() if mapped == alias]
    return slots[0] if len(slots) == 1 else None


def _is_gcs_object_not_found(exc: BaseException) -> bool:
    try:
        from google.api_core import exceptions as gexc
    except ImportError:
        return False
    return isinstance(exc, gexc.NotFound) and "no such object" in str(exc).lower()


def bucket_json_reader(bucket: Any) -> Callable[[str], dict[str, Any]]:
    """Read JSON object from GCS bucket; missing object raises FileNotFoundError, transport errors propagate."""
    def _read(path: str) -> dict[str, Any]:
        blob = bucket.blob(path)
        if not blob.exists():
            raise FileNotFoundError(path)
        raw = blob.download_as_bytes()
        data = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
        if not isinstance(data, dict):
            raise ValueError("metadata_json_not_object")
        return data
    return _read


def _parse_read_result(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        parsed = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    elif isinstance(raw, str):
        parsed = json.loads(raw.lstrip("\ufeff"))
    else:
        raise ValueError("metadata_not_object")
    if not isinstance(parsed, dict):
        raise ValueError("metadata_not_object")
    return parsed


def validate_deployment_epochs_entry(
    alias: str,
    entry: Any,
    *,
    max_epochs: int,
    min_folds: int | None = None,
    schema_version: str = R33_PROFILE,
) -> dict[str, Any]:
    """Validate one `contract['deployment_epochs'][alias]` entry and return its canonical copy."""
    required_min = _default_min_folds(schema_version) if min_folds is None else int(min_folds)
    if not isinstance(entry, dict) or set(entry.keys()) != DEPLOYMENT_EPOCHS_ENTRY_KEYS:
        raise ValueError(f"release_training_contract_deployment_epochs_schema_invalid:{alias}")

    raw_values = entry.get("fold_values")
    raw_wids = entry.get("window_ids")
    raw_shas = entry.get("metadata_sha256")
    raw_epochs = entry.get("epochs")

    if (
        not isinstance(raw_values, list)
        or not isinstance(raw_wids, list)
        or not isinstance(raw_shas, list)
        or not _is_strict_int(raw_epochs)
    ):
        raise ValueError(f"release_training_contract_deployment_epochs_type_invalid:{alias}")

    if len(raw_values) < required_min:
        raise ValueError(f"release_training_contract_deployment_epochs_too_few_folds:{alias}")
    if not (len(raw_values) == len(raw_wids) == len(raw_shas)):
        raise ValueError(f"release_training_contract_deployment_epochs_length_mismatch:{alias}")

    fold_values: list[int] = []
    for val in raw_values:
        if not _is_strict_int(val) or val < 1 or val > max_epochs:
            raise ValueError(f"release_training_contract_deployment_epochs_value_out_of_range:{alias}")
        fold_values.append(int(val))

    window_ids: list[int] = []
    seen_wids: set[int] = set()
    for wid in raw_wids:
        if not _is_strict_int(wid) or wid in seen_wids:
            raise ValueError(f"release_training_contract_deployment_epochs_window_ids_invalid:{alias}")
        seen_wids.add(int(wid))
        window_ids.append(int(wid))

    metadata_sha256: list[str] = []
    for sha in raw_shas:
        if not isinstance(sha, str) or not _is_hex(sha, 64) or sha != sha.lower():
            raise ValueError(f"release_training_contract_deployment_epochs_sha_invalid:{alias}")
        metadata_sha256.append(sha)

    expected_epochs = median_full_fit_epochs(fold_values)
    if int(raw_epochs) != expected_epochs:
        raise ValueError(
            f"release_training_contract_deployment_epochs_mismatch:{alias}:"
            f"declared={raw_epochs}:expected={expected_epochs}"
        )

    return {
        "fold_values": fold_values,
        "window_ids": window_ids,
        "metadata_sha256": metadata_sha256,
        "epochs": expected_epochs,
    }


def _window_metadata_path(window: dict[str, Any], alias: str) -> tuple[str | None, str | None]:
    """Locate fold metadata_path for `alias` in one manifest window. Returns (path, error_reason)."""
    if alias in R33_CHALLENGER_BASE:
        slot = _challenger_slot_of(alias)
        if slot is None:
            return None, "challenger_slot_missing"
        row = (window.get("challenger_metrics") or {}).get(slot)
        if not isinstance(row, dict):
            return None, "challenger_fold_missing"
        if row.get("status") != "ready":
            return None, f"challenger_fold_not_ready:{row.get('status')}"
        if row.get("model") not in (None, alias):
            return None, f"challenger_model_mismatch:{row.get('model')}"
        path = str(row.get("metadata_path") or "").strip()
        if not path:
            return None, "metadata_path_missing"
        return path, None

    metric = (window.get("model_metrics") or {}).get(alias)
    if not isinstance(metric, dict):
        return None, "family_fold_missing"
    if metric.get("status") != "ready":
        return None, f"family_fold_not_ready:{metric.get('status')}"
    metric_path = str(metric.get("metadata_path") or "").strip()
    result_obj = window.get(f"{alias}_result")
    result_path = str(result_obj.get("metadata_path") or "").strip() if isinstance(result_obj, dict) else ""
    if metric_path and result_path and metric_path != result_path:
        return None, "metadata_path_mismatch"
    path = metric_path or result_path
    if not path:
        return None, "metadata_path_missing"
    return path, None


def _expected_window_producer_sha(manifest: dict[str, Any], window: dict[str, Any]) -> str:
    win_sha = str(window.get("source_producer_source_sha") or "").strip().lower()
    if win_sha:
        return win_sha
    prep = manifest.get("prep_manifest") if isinstance(manifest.get("prep_manifest"), dict) else {}
    return str(prep.get("producer_source_sha") or "").strip().lower()


def _validate_fold_metadata(
    meta: dict[str, Any],
    *,
    alias: str,
    window_id: int,
    expected_sha: str,
    max_epochs: int,
) -> tuple[int | None, str | None]:
    """Validate one fold metadata dict; returns (epoch_value, error_reason)."""
    base_family = base_family_of(alias)
    if str(meta.get("model_name") or "").strip() != alias:
        return None, f"model_name_mismatch:{meta.get('model_name')}"

    if alias in R33_CHALLENGER_BASE:
        if alias in R33_VARIANT_CHALLENGER_BASE:
            vc = meta.get("variant_challenger")
            if not isinstance(vc, dict) or vc.get("alias") != alias or vc.get("base_model") != base_family:
                return None, "variant_alias_mismatch"
        else:
            mc = meta.get("market_conditioner")
            vc = meta.get("variant_challenger")
            if isinstance(mc, dict):
                if mc.get("alias") != alias or mc.get("base_model") != base_family:
                    return None, "challenger_alias_mismatch"
            if isinstance(vc, dict):
                if vc.get("alias") != alias or vc.get("base_model") != base_family:
                    return None, "variant_alias_mismatch"
    else:
        for block_key in ("variant_challenger", "market_conditioner"):
            blk = meta.get(block_key)
            if isinstance(blk, dict) and blk.get("alias") not in (None, alias):
                return None, f"unexpected_{block_key}_alias:{blk.get('alias')}"

    if not _is_hex(expected_sha, 40):
        return None, "manifest_producer_sha_missing"
    actual_sha = str(meta.get("producer_source_sha") or "").strip().lower()
    if actual_sha != expected_sha:
        return None, f"producer_sha_mismatch:{actual_sha or 'missing'}"

    fit_report = meta.get("fit_report")
    if not isinstance(fit_report, dict) or fit_report.get("mode") != "fold":
        return None, f"mode_not_fold:{fit_report.get('mode') if isinstance(fit_report, dict) else 'missing'}"
    if meta.get("deployment_fit") is not None:
        return None, "deployment_fit_present_in_fold_metadata"
    if fit_report.get("window_id") is not None:
        if not _is_strict_int(fit_report["window_id"]) or int(fit_report["window_id"]) != window_id:
            return None, f"window_id_mismatch:{fit_report.get('window_id')}"

    metrics = meta.get("metrics")
    if not isinstance(metrics, dict) or "median_best_epochs_trained" not in metrics:
        return None, "median_best_epochs_trained_missing"
    val = metrics.get("median_best_epochs_trained")
    if not _is_strict_int(val):
        return None, f"epoch_not_int:{val!r}"
    if val < 1 or val > max_epochs:
        return None, f"epoch_out_of_range:{val}:max={max_epochs}"

    fr_val = fit_report.get("median_best_epochs_trained")
    if fr_val is not None and (not _is_strict_int(fr_val) or int(fr_val) != int(val)):
        return None, f"fit_report_epoch_mismatch:{fr_val}!={val}"

    return int(val), None


def resolve_fold_early_stop_epochs(
    manifest: dict[str, Any],
    models: Iterable[str],
    read_json: Callable[[str], Any],
    *,
    min_folds: int | None = None,
    schema_version: str | None = None,
    execution_profile: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Resolve 7-fold median full-fit epochs for all ModernNCA/MASTER aliases in `models`.

    Returns `{}` when `models` contains no ModernNCA/MASTER alias (zero metadata reads).
    Raises `FullFitEpochsError` (a `ValueError` subclass with `.gaps`) on any missing or invalid
    window/metadata/value; propagates transient storage errors from `read_json`.
    """
    targets = applicable_aliases(models)
    if not targets:
        return {}

    profile_schema = str(schema_version or (manifest.get("model_profile_schema_version") if isinstance(manifest, dict) else None) or R33_PROFILE)
    required_min = _default_min_folds(profile_schema) if min_folds is None else int(min_folds)
    if not isinstance(manifest, dict):
        raise FullFitEpochsError("r33_full_fit_epochs_missing:manifest_invalid", gaps={"__manifest__": "manifest_invalid"})

    raw_windows = manifest.get("windows")
    if not isinstance(raw_windows, list) or not raw_windows:
        raise FullFitEpochsError(
            "r33_full_fit_epochs_missing:windows_empty",
            gaps={"__manifest__": "windows_empty"},
        )

    parsed_windows: list[tuple[int, dict[str, Any]]] = []
    seen_wids: set[int] = set()
    for idx, window in enumerate(raw_windows):
        if not isinstance(window, dict):
            raise FullFitEpochsError(
                f"r33_full_fit_epochs_missing:window_invalid:{idx}",
                gaps={"__manifest__": f"window_not_object:{idx}"},
            )
        wid = window.get("window_id")
        if not _is_strict_int(wid):
            raise FullFitEpochsError(
                f"r33_full_fit_epochs_missing:window_id_invalid:{idx}",
                gaps={"__manifest__": f"window_id_invalid:{wid!r}"},
            )
        if wid in seen_wids:
            raise FullFitEpochsError(
                f"r33_full_fit_epochs_missing:duplicate_window_id:w{wid}",
                gaps={"__manifest__": f"duplicate_window_id:w{wid}"},
            )
        seen_wids.add(int(wid))
        parsed_windows.append((int(wid), window))

    parsed_windows.sort(key=lambda item: item[0])

    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    n_windows_total = aggregate.get("n_windows_total")
    oof_ready_folds = aggregate.get("oof_ready_folds")
    expected_counts: list[int] = []
    for key, raw_count in (("n_windows_total", n_windows_total), ("oof_ready_folds", oof_ready_folds)):
        if raw_count is not None:
            if not _is_strict_int(raw_count) or raw_count < 1:
                raise FullFitEpochsError(
                    f"r33_full_fit_epochs_missing:{key}_invalid:{raw_count!r}",
                    gaps={"__manifest__": f"{key}_invalid:{raw_count!r}"},
                )
            if int(raw_count) != len(parsed_windows):
                raise FullFitEpochsError(
                    f"r33_full_fit_epochs_missing:window_count_mismatch:{len(parsed_windows)}!={raw_count}({key})",
                    gaps={"__manifest__": f"window_count_mismatch:{len(parsed_windows)}!={raw_count}({key})"},
                )
            expected_counts.append(int(raw_count))

    if len(parsed_windows) < required_min:
        raise FullFitEpochsError(
            f"r33_full_fit_epochs_missing:window_count_below_min:{len(parsed_windows)}<{required_min}",
            gaps={"__manifest__": f"window_count_below_min:{len(parsed_windows)}<{required_min}"},
        )

    resolved: dict[str, dict[str, Any]] = {}
    gaps: dict[str, dict[str, str]] = {}

    for alias in targets:
        try:
            max_ep = max_epochs_for_alias(
                alias,
                execution_profile=execution_profile,
                schema_version=profile_schema,
            )
        except ValueError as exc:
            gaps.setdefault(alias, {})["__profile__"] = str(exc)
            continue

        fold_values: list[int] = []
        window_ids: list[int] = []
        metadata_sha256: list[str] = []

        for wid, window in parsed_windows:
            fold_key = f"w{wid}"
            meta_path, path_err = _window_metadata_path(window, alias)
            if path_err is not None or not meta_path:
                gaps.setdefault(alias, {})[fold_key] = path_err or "metadata_path_missing"
                continue

            try:
                raw_meta = read_json(meta_path)
            except (FileNotFoundError, KeyError):
                gaps.setdefault(alias, {})[fold_key] = f"metadata_missing:{meta_path}"
                continue
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                gaps.setdefault(alias, {})[fold_key] = f"metadata_unreadable:{type(exc).__name__}"
                continue
            except Exception as exc:
                if _is_gcs_object_not_found(exc):
                    gaps.setdefault(alias, {})[fold_key] = f"metadata_missing:{meta_path}"
                    continue
                raise

            try:
                meta = _parse_read_result(raw_meta)
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                gaps.setdefault(alias, {})[fold_key] = f"metadata_unreadable:{type(exc).__name__}"
                continue

            expected_sha = _expected_window_producer_sha(manifest, window)
            val, meta_err = _validate_fold_metadata(
                meta,
                alias=alias,
                window_id=wid,
                expected_sha=expected_sha,
                max_epochs=max_ep,
            )
            if meta_err is not None or val is None:
                gaps.setdefault(alias, {})[fold_key] = meta_err or "metadata_invalid"
                continue

            fold_values.append(val)
            window_ids.append(wid)
            metadata_sha256.append(canonical_metadata_sha256(meta))

        if alias not in gaps:
            epochs = median_full_fit_epochs(fold_values)
            resolved[alias] = {
                "fold_values": fold_values,
                "window_ids": window_ids,
                "metadata_sha256": metadata_sha256,
                "epochs": epochs,
            }

    if gaps:
        parts = [
            f"{alias}({','.join(f'{w}:{r}' for w, r in sorted(wmap.items()))})"
            for alias, wmap in sorted(gaps.items())
        ]
        raise FullFitEpochsError(
            f"r33_full_fit_epochs_missing:{';'.join(parts)}",
            gaps=gaps,
        )

    return resolved
