"""Compact `predictions.forecast_data` rows with one shared contract per run (D1 ten-year M2).

The writer serializes every row exactly as before. Then, per run, each maximal run of
consecutive `"key": value` pairs (inside any object) whose pair text occurs at least twice
in the run moves into one content-addressed R2 object when the run is >= MIN_SHARED_BYTES.
The row keeps one splice pair `"$rcN": "<sha256(fragment)[:24]>"` in its place plus a
trailing `"$rc_artifact": {"artifact_id": ..., "checksum": ...}` key.

Hydration is text substitution, so every reader gets the original row bytes back.
Paths read by SQL json_extract / LIKE or by Worker code that does not hydrate are
pinned and never move (PINNED_PATHS, LIKE_TOKENS). Nothing here feeds a decision:
the in-memory predictions are untouched and the pipeline's own readback hydrates.

Writer activation is the Worker's KV gate (default off), asked before any compaction: when
the gate is off nothing is compacted or uploaded. When the gate is off, the endpoint is
missing or anything fails, the run is written with full rows.

Minimum rollback version (`MIN_READER_COMMIT = "a2432ae3"`, PR #451 merge commit):
once the KV gate has ever been enabled, rolling back Worker, controller, or execution gateway
to any commit earlier than `a2432ae3` requires first running
`ml-controller/scripts/decompact_predictions_run_contract.py --apply` for every compacted
prediction_date and verifying zero rows remain with `instr(forecast_data, '"$rc_artifact"')>0`.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import logging
import re
import threading
import time
from collections import Counter, OrderedDict
from typing import Any, Callable, Iterable

logger = logging.getLogger(__name__)

CONTRACT_SCHEMA = "predictions-run-contract-v1"
CONTRACT_DOMAIN = "predictions_run_contract"
CODEC = "predictions-forecast-splice-v1"
MIN_READER_COMMIT = "a2432ae3"
WRITE_PATH = "/api/internal/evidence-artifacts/predictions-run-contract/write"
READ_PATH = "/api/internal/evidence-artifacts/predictions-run-contract/read"
GATE_PATH = "/api/internal/evidence-artifacts/predictions-run-contract/gate"
REF_KEY = "$rc_artifact"
SENTINEL_KEY = "$rc"
REF_MARKER = ', "' + REF_KEY + '": '
SENTINEL_RE = re.compile(r'"\$rc[0-9]+": "([0-9a-f]{24})"')
# Storage-only thresholds & transport retry bounds (not trading-relevant). A splice pair is ~36 bytes.
MIN_SHARED_BYTES = 64
MAX_CONTRACT_BYTES = 4 * 1024 * 1024
CACHE_ENTRIES = 64
READ_ATTEMPTS = 3
READ_BACKOFF_S = (1.0, 3.0)
READ_TIMEOUT_S = 10.0
_READ_RETRY_STATUS = frozenset({429, 502, 503, 504})
_READ_PERMANENT_ERROR_TOKENS = (
    "manifest_missing",
    "object_missing",
    "checksum_mismatch",
    "byte_limit",
    "artifact_identity_invalid",
    "identity_mismatch",
)

# Paths (row-relative) that SQL json_extract/json_type readers, LIKE readers or
# non-hydrating Worker/ml-service code read. A pinned path and its descendants never
# move; its ancestors stay inline as objects whose other (free) pairs may still move.
# Sources: git grep json_extract on forecast_data (ml-controller/worker/ml-service) and
# the Worker reader audit (pendingBuyOrchestrator VOTE/MSWP, p7Streak, observabilityEvents,
# dailyReport, metaLearningRewardLedger, adaptiveMetaPolicyReplayRunner, runtimeTeacherEvidence,
# ml-service optuna_signal / adaptive_meta_policy_replay).
PINNED_PATHS: tuple[str, ...] = (
    "signal", "models", "forecasts", "alpha_context", "rank_score", "forecast_pct",
    "meta_learner_used", "arf_correction", "active_model_contract", "model_ic", "coverage",
    "core_family_vote", "coreFamilyVote", "artifact_id", "model_signal", "missingness",
    "availability_status", "stock_meta.market_segment",
    "model_score_lineage.target_semantic_version",
    "nav_inference_execution.receipt.execution_checksum",
    "nav_inference_execution.receipt.artifact_checksum",
    "nav_inference_execution.receipt.publication_receipt_checksum",
    *(f"ensemble_v2.{key}" for key in (
        "artifact_id", "cohort_id", "artifact_checksum", "base_artifact_set_checksum",
        "forecast_horizon_bars", "semantic_version", "schema_version", "target_semantic_version",
        "avg_rank", "signal", "reason", "forecast_pct", "model_order", "weights",
        "contributing_models", "ic_weight_diagnostics", "ic_weight_scope", "score_signal_thresholds",
        "rank_signal_thresholds", "forecast_calibration_method", "forecast_pct_source",
        "forecast_calibration_sample_count", "forecast_calibration_bin_samples",
        "forecast_calibration_bin", "allocator_learning_ledger", "family_vote", "signal_policy",
        "ml_threshold_policy", "validation", "model_set_signature", "generation_mode",
        "artifact_versions",
        # Worker P7 (riskChecks/p7Streak.ts, FG-11c) reads the R33 pool role and Ê in SQL.
        "r33.role", "forecast_return_5bar")),
)
# Substrings that SQL LIKE readers test on the whole blob; a value containing one stays inline.
LIKE_TOKENS: tuple[str, ...] = (
    "alpha_context", "structure_detail", '"s12_trade_ev"', "markov_switching", '"timesfm_sidecar"',
)

_PINNED = tuple(tuple(path.split(".")) for path in PINNED_PATHS)


def _dumps(value: Any) -> str:
    # Must equal the writer's json.dumps(payload, ensure_ascii=False) for every sub-value.
    return json.dumps(value, ensure_ascii=False)


def value_key(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]


def _pair_text(key: str, value: Any) -> str:
    return _dumps({key: value})[1:-1]


def _pin_state(path: tuple[str, ...]) -> str:
    ancestor = False
    for pinned in _PINNED:
        if path[: len(pinned)] == pinned:
            return "pinned"
        if pinned[: len(path)] == path:
            ancestor = True
    return "ancestor" if ancestor else "free"


def _count_pairs(obj: dict, path: tuple[str, ...], counts: Counter) -> None:
    for key, value in obj.items():
        child = (*path, str(key))
        state = _pin_state(child)
        if state == "pinned":
            continue
        if state == "free":
            counts[_pair_text(key, value)] += 1
        if isinstance(value, dict):
            _count_pairs(value, child, counts)


def _shareable(text: str, counts: Counter) -> bool:
    return counts[text] >= 2 and not any(token in text for token in LIKE_TOKENS)


def _compact_one(payload: dict, counts: Counter, used: dict[str, str]) -> dict:
    """Replace each maximal run of shared, unpinned key/value pairs by one splice key."""
    serial = [0]

    def splice(run: list[str], out: dict) -> None:
        fragment = ", ".join(run)
        if len(run) and len(fragment.encode("utf-8")) >= MIN_SHARED_BYTES:
            digest = value_key(fragment)
            if used.setdefault(digest, fragment) != fragment:
                raise ValueError("predictions_run_contract_key_collision")
            out[f"{SENTINEL_KEY}{serial[0]}"] = digest
            serial[0] += 1
            return
        for pair in run:
            out.update(json.loads("{" + pair + "}"))

    def transform(obj: dict, path: tuple[str, ...]) -> dict:
        out: dict = {}
        run: list[str] = []
        for key, value in obj.items():
            child = (*path, str(key))
            state = _pin_state(child)
            if state == "free":
                pair = _pair_text(key, value)
                if _shareable(pair, counts):
                    run.append(pair)
                    continue
            splice(run, out)
            run = []
            out[key] = transform(value, child) if state != "pinned" and isinstance(value, dict) else value
        splice(run, out)
        return out
    return transform(payload, ())


def hydrate_text(text: str, values: dict[str, str]) -> str:
    """Exact original row text from a compact row and its contract fragments."""
    cut = text.rfind(REF_MARKER)
    if cut < 0 or not text.endswith("}"):
        raise ValueError("predictions_run_contract_ref_missing")
    body = text[:cut] + "}"

    def replace(match: re.Match) -> str:
        found = values.get(match.group(1))
        if found is None:
            raise ValueError("predictions_run_contract_value_missing")
        return found
    return SENTINEL_RE.sub(replace, body)


def row_ref(text: str) -> dict | None:
    if not isinstance(text, str) or REF_MARKER not in text:
        return None
    cut = text.rfind(REF_MARKER)
    ref = json.loads(text[cut + len(REF_MARKER):-1])
    if (not isinstance(ref, dict) or set(ref) != {"artifact_id", "checksum"}
            or not str(ref["artifact_id"]).startswith(f"artifact:{CONTRACT_DOMAIN}:")
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(ref["checksum"]))):
        raise ValueError("predictions_run_contract_ref_invalid")
    return ref


def _reserved(text: str) -> bool:
    return '"' + SENTINEL_KEY in text


def compact_run(texts: list[str]) -> tuple[list[str], dict[str, str]]:
    """Return (compact texts without ref, used fragments). Texts are unchanged when nothing is shared."""
    payloads = [json.loads(text) for text in texts]
    counts: Counter = Counter()
    for text, payload in zip(texts, payloads):
        if isinstance(payload, dict) and not _reserved(text):
            _count_pairs(payload, (), counts)
    used: dict[str, str] = {}
    compact = [
        _dumps(_compact_one(payload, counts, used)) if isinstance(payload, dict) and not _reserved(text) else text
        for text, payload in zip(texts, payloads)
    ]
    return compact, used


def contract_payload(run_date: str, values: dict[str, str]) -> dict:
    return {"schema_version": CONTRACT_SCHEMA, "codec": CODEC, "run_date": run_date,
            "values": dict(sorted(values.items()))}


def _verify_contract_body(body: str, ref: dict) -> dict[str, str]:
    if "sha256:" + hashlib.sha256(body.encode("utf-8")).hexdigest() != ref["checksum"]:
        raise ValueError("predictions_run_contract_checksum_mismatch")
    archive = json.loads(body)
    payload = archive.get("payload") if isinstance(archive, dict) else None
    if (archive.get("domain") != CONTRACT_DOMAIN or archive.get("schema_version") != CONTRACT_SCHEMA
            or not isinstance(payload, dict) or payload.get("schema_version") != CONTRACT_SCHEMA
            or payload.get("codec") != CODEC or not isinstance(payload.get("values"), dict)):
        raise ValueError("predictions_run_contract_identity_mismatch")
    values = payload["values"]
    if any(not isinstance(text, str) or value_key(text) != key for key, text in values.items()):
        raise ValueError("predictions_run_contract_value_checksum_mismatch")
    return values


# ── Worker transport ──────────────────────────────────────────────────────────

def _worker_post(path: str, payload: dict, *, timeout=20.0) -> tuple[int, dict]:
    # Same env as services.worker_config_client, read here: d1_domain_client imports this module, and
    # worker_config_client's own imports would pull opb_nav_control into the execution gateway image.
    import os
    import httpx
    url = (os.environ.get("STOCKVISION_WORKER_URL") or "").strip().rstrip("/")
    if not url:
        raise RuntimeError("STOCKVISION_WORKER_URL not set")
    headers = {"Authorization": f"Bearer {os.environ.get('STOCKVISION_AUTH_TOKEN', '')}",
               "Content-Type": "application/json"}
    response = httpx.post(url + path, headers=headers, json=payload, timeout=timeout)
    try:
        body = response.json()
    except ValueError:
        body = {}
    return response.status_code, body if isinstance(body, dict) else {}


def _is_permanent_read_error(body: dict) -> bool:
    error = str(body.get("error") or "")
    return any(token in error for token in _READ_PERMANENT_ERROR_TOKENS)


def _is_retryable_read_response(status: int, body: dict) -> bool:
    if status in _READ_RETRY_STATUS:
        return True
    if status == 500:
        return not _is_permanent_read_error(body)
    return False


def _call_read_post(sender: Callable, payload: dict) -> tuple[int, dict]:
    try:
        params = inspect.signature(sender).parameters
        accepts_timeout = "timeout" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
    except (TypeError, ValueError):
        accepts_timeout = False
    if accepts_timeout:
        return sender(READ_PATH, payload, timeout=READ_TIMEOUT_S)
    return sender(READ_PATH, payload)


_CACHE: "OrderedDict[str, dict[str, str]]" = OrderedDict()
_CACHE_LOCK = threading.Lock()


def fetch_contract_values(
    ref: dict,
    *,
    post: Callable[..., tuple[int, dict]] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, str]:
    """Checksum-verified values of one immutable contract, cached per process.

    Applies bounded retries (READ_ATTEMPTS / READ_BACKOFF_S / READ_TIMEOUT_S) to
    READ_PATH transient failures only; 4xx, permanent 500 errors, and checksum
    mismatches fail immediately without retry.
    """
    import httpx

    key = ref["artifact_id"] + "|" + ref["checksum"]
    with _CACHE_LOCK:
        if key in _CACHE:
            _CACHE.move_to_end(key)
            return _CACHE[key]

    sender = post or _worker_post
    req_payload = {"artifact_id": ref["artifact_id"]}
    artifact_prefix = str(ref["artifact_id"])[:40]
    status: int | None = None
    body: dict = {}

    for attempt in range(READ_ATTEMPTS):
        last = attempt == READ_ATTEMPTS - 1
        try:
            status, body = _call_read_post(sender, req_payload)
        except httpx.TransportError as exc:
            if last:
                raise RuntimeError(
                    f"predictions_run_contract_read_failed:transport:{type(exc).__name__}"
                ) from exc
            logger.warning(
                "[predictions_run_contract] read retry attempt=%d/%d status=%s artifact_id=%s",
                attempt + 1,
                READ_ATTEMPTS,
                type(exc).__name__,
                artifact_prefix,
            )
            sleep(READ_BACKOFF_S[attempt])
            continue

        if status == 200 and body.get("ok") is True and isinstance(body.get("body"), str):
            break
        if _is_retryable_read_response(status, body) and not last:
            logger.warning(
                "[predictions_run_contract] read retry attempt=%d/%d status=http_%d artifact_id=%s",
                attempt + 1,
                READ_ATTEMPTS,
                status,
                artifact_prefix,
            )
            sleep(READ_BACKOFF_S[attempt])
            continue
        raise RuntimeError(f"predictions_run_contract_read_failed:http_{status}")

    values = _verify_contract_body(body["body"], ref)
    with _CACHE_LOCK:
        _CACHE[key] = values
        while len(_CACHE) > CACHE_ENTRIES:
            _CACHE.popitem(last=False)
    return values


def hydrate_value(text: Any, *, post=None) -> Any:
    ref = row_ref(text) if isinstance(text, str) else None
    if ref is None:
        return text
    return hydrate_text(text, fetch_contract_values(ref, post=post))


def hydrate_rows(rows: list[dict], *, post=None) -> list[dict]:
    """Return rows with every compact forecast_data-like column hydrated (new dicts only)."""
    if not rows:
        return rows
    out = None
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        changed = None
        for column, value in row.items():
            if isinstance(value, str) and REF_MARKER in value:
                changed = changed or dict(row)
                changed[column] = hydrate_value(value, post=post)
        if changed is not None:
            out = out or list(rows)
            out[index] = changed
    return out or rows


# ── Writer hook ───────────────────────────────────────────────────────────────

def _publish(run_date: str, values: dict[str, str], post) -> dict | None:
    status, body = post(WRITE_PATH, {"run_date": run_date, "contract": contract_payload(run_date, values)})
    if status == 404:
        return None
    if status != 200 or body.get("ok") is not True:
        raise RuntimeError(f"predictions_run_contract_write_failed:http_{status}")
    if body.get("writer_enabled") is not True:
        return None
    ref = {"artifact_id": body.get("artifact_id"), "checksum": body.get("checksum")}
    row_ref('{"x": 0' + REF_MARKER + _dumps(ref) + "}")  # same shape check as every reader
    return ref


def _writer_enabled(post) -> bool:
    """Ask the Worker's KV gate first, so a gate-off run does no compaction and no upload."""
    status, body = post(GATE_PATH, {})
    if status == 404:  # Worker without the gate route: same as gate off
        return False
    if status != 200 or body.get("ok") is not True:
        raise RuntimeError(f"predictions_run_contract_gate_failed:http_{status}")
    return body.get("writer_enabled") is True


def apply_run_contract(
    statements: list[tuple[str, list[Any]]],
    run_date: str | None,
    *,
    insert_columns: dict[str, int],
    post: Callable[[str, dict], tuple[int, dict]] | None = None,
) -> list[tuple[str, list[Any]]]:
    """Rewrite the forecast_data parameter of predictions INSERTs; never fails the write.

    insert_columns maps an INSERT SQL text to the index of its forecast_data parameter.
    """
    targets = [(i, insert_columns[sql]) for i, (sql, _) in enumerate(statements)
               if sql in insert_columns and isinstance(statements[i][1][insert_columns[sql]], str)]
    if not run_date or len(targets) < 2:
        return statements
    try:
        sender = post or _worker_post
        if not _writer_enabled(sender):
            return statements
        originals = [statements[i][1][col] for i, col in targets]
        compact, used = compact_run(originals)
        if not used or len(_dumps(used).encode("utf-8")) > MAX_CONTRACT_BYTES:
            return statements
        ref = _publish(run_date, used, sender)
        if ref is None:
            return statements
        # Read back through the reader path before any compact row is written.
        values = fetch_contract_values(ref, post=sender)
        suffix = REF_MARKER + _dumps(ref) + "}"
        rewritten = list(statements)
        for (index, column), original, text in zip(targets, originals, compact):
            if text == original:
                continue
            final = text[:-1] + suffix
            if hydrate_text(final, values) != original:
                raise ValueError("predictions_run_contract_roundtrip_mismatch")
            params = list(statements[index][1])
            params[column] = final
            rewritten[index] = (statements[index][0], params)
        return rewritten
    except Exception as exc:  # storage optimisation only: full rows are always valid
        logger.warning("[predictions_run_contract] full rows written for run_date=%s: %s", run_date, exc)
        return statements


def compact_bytes_report(texts: Iterable[str]) -> dict[str, int]:
    texts = list(texts)
    compact, used = compact_run(texts)
    ref = REF_MARKER + _dumps({"artifact_id": f"artifact:{CONTRACT_DOMAIN}:2026-11-16:" + "0" * 24,
                               "checksum": "sha256:" + "0" * 64}) + "}"
    sizes = [len((c[:-1] + ref if c != t else c).encode("utf-8")) for c, t in zip(compact, texts)]
    return {"rows": len(texts), "before_bytes": sum(len(t.encode("utf-8")) for t in texts),
            "after_bytes": sum(sizes), "max_row_bytes": max(sizes, default=0),
            "contract_value_bytes": sum(len(v.encode("utf-8")) for v in used.values())}
