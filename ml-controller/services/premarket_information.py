"""Pure batch preparation of *available* overnight information; never alters model scores.

Versioned payloads can be consumed by a separately validated L4 recipe. This module
does not fetch data, call LLMs, refit models, or mutate the immutable L3 snapshot.

WARNING (Card #1018 SPEC §G.10 — Mandatory Re-coupling Guard):
Currently `us-leading`, `news`, and `taifex-night` are treated as optional past the
configured premarket deadline (default 08:00 TW) ONLY because they do NOT alter L3
model scores, E-hat, or L4 portfolio weights (`scores_modified=False`).
Note on downstream Worker effects (outside L3/L4 weights): `taifex-night` can adjust
morning entry prices for some stocks (without OHLCV entry plans), and bearish `news`
raises the morning buy confidence threshold.
Any future code that uses `us-leading`, `news`, or `taifex-night` to alter L3 model
scores, expected returns (E-hat), or L4 portfolio weights MUST revert those sources
back to `required_sources` (fail-closed) before shipping!
"""
from datetime import datetime, timezone, timedelta
from copy import deepcopy
from math import isfinite
from hashlib import sha256
import json


def _ts(value):
    instant = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if instant.tzinfo is None:
        raise ValueError("premarket_timezone_required")
    return instant.astimezone(timezone.utc)


def _digest(value):
    return sha256(json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


def _index(records, cutoff, *, optional_keys=()):
    optional = set(optional_keys)
    indexed = {}
    degraded = {}
    for record in records:
        if not isinstance(record, dict):
            raise ValueError("premarket_source_contract_invalid")
        key = record.get("source_key")
        if not isinstance(key, str) or not key:
            raise ValueError("premarket_source_contract_invalid")
        is_optional = key in optional
        if not record.get("version") or not isinstance(record.get("payload"), dict):
            if is_optional:
                indexed.pop(key, None)
                degraded[key] = "malformed"
                continue
            raise ValueError("premarket_source_contract_invalid")
        try:
            observed, available = _ts(record["observed_at"]), _ts(record["available_at"])
        except Exception:
            if is_optional:
                indexed.pop(key, None)
                degraded[key] = "malformed"
                continue
            raise
        if observed > available or available > cutoff:
            if is_optional:
                indexed.pop(key, None)
                degraded[key] = "future"
                continue
            raise ValueError("premarket_future_information:" + key)
        item = {"source_key": key, "version": record["version"], "session": record.get("session"),
                "observed_at": observed.isoformat(), "available_at": available.isoformat(), "payload": deepcopy(record["payload"])}
        try:
            _digest(item)  # rejects non-JSON/NaN evidence, including nested values
        except Exception:
            if is_optional:
                indexed.pop(key, None)
                degraded[key] = "malformed"
                continue
            raise
        if key in indexed and indexed[key] != item:
            if is_optional:
                indexed.pop(key, None)
                degraded[key] = "malformed"
                continue
            raise ValueError("premarket_conflicting_source:" + key)
        if key not in degraded:
            indexed[key] = item
    return indexed, degraded


def build_information_delta(*, baseline, current_records, cutoff, trade_date, required_sources=(), optional_sources=(), max_age_seconds=None):
    """One global source comparison; stock/sector joins happen downstream in batches.

    source_key identifies the economic source/event, not a per-stock duplicate.
    For prices include the original market session in each receipt. payload deltas
    are NOT blindly subtracted; the trained consumer controls feature semantics.

    SPEC §G.10: `optional_sources` may ONLY contain sources that do not alter L3 model
    scores or L4 portfolio weights (`scores_modified=False`). Downstream in the Worker,
    `taifex-night` can adjust morning entry prices for some stocks and bearish `news`
    raises the morning buy confidence threshold. Any future consumer using an optional
    source to alter L3 scores or L4 weights MUST move it back to `required_sources`.
    """
    now, prior_time = _ts(cutoff), _ts(baseline["available_at"])
    if now.astimezone(timezone(timedelta(hours=8))).date().isoformat() != trade_date:
        raise ValueError("premarket_cutoff_trade_date_mismatch")
    if prior_time > now or not baseline.get("l3_snapshot_id") or baseline.get("signal_date", trade_date) >= trade_date:
        raise ValueError("premarket_baseline_identity_invalid")
    required = set(required_sources)
    optional = set(optional_sources) - required
    prior, _ = _index(baseline["sources"], prior_time, optional_keys=optional)
    current, degraded = _index(current_records, now, optional_keys=optional)
    absent = sorted(required - set(current))
    if absent:
        raise ValueError("premarket_required_sources_missing:" + ",".join(absent))
    changed, unchanged = [], []
    ages = {}
    for key, item in sorted(list(current.items())):
        age = (now - _ts(item["observed_at"])).total_seconds()
        limit = (max_age_seconds or {}).get(key)
        if limit is not None and (not isinstance(limit, (int, float)) or not isfinite(limit) or limit < 0 or age > limit):
            if key in optional:
                current.pop(key, None)
                degraded[key] = "stale"
                continue
            raise ValueError("premarket_source_stale:" + key)
        previous = prior.get(key)
        if previous and _ts(item["observed_at"]) < _ts(previous["observed_at"]):
            if key in optional:
                current.pop(key, None)
                degraded[key] = "regressed"
                continue
            raise ValueError("premarket_source_regressed:" + key)
        ages[key] = age
        # Receipt refresh alone is not new economic information.
        signature = lambda row: _digest({k: row[k] for k in ("version", "session", "payload")})
        if previous and signature(previous) == signature(item):
            unchanged.append(key)
        else:
            changed.append({"source_key": key, "kind": "updated" if previous else "new",
                            "baseline": previous, "current": item})
    for key in sorted(optional):
        if key not in current and key not in degraded:
            degraded[key] = "missing"
    missing = sorted((set(prior) - set(current)) | set(degraded))
    body = {"schema_version": "premarket-information-delta-v1", "trade_date": trade_date,
            "signal_date": baseline["signal_date"], "l3_snapshot_id": baseline["l3_snapshot_id"],
            "baseline_checksum": _digest(baseline), "cutoff": now.isoformat(),
            "changes": changed, "unchanged": unchanged, "missing": missing, "source_age_seconds": ages,
            "scores_modified": False, "training_dispatched": False}
    # SPEC §G.9: when all optional sources are present & valid (degraded is empty),
    # omit `degraded_sources` so output and checksum are byte-for-byte identical to main.
    if degraded:
        body["degraded_sources"] = {k: degraded[k] for k in sorted(degraded)}
    return {**body, "checksum": _digest(body)}
