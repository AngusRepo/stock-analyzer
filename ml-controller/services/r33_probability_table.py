"""R33 P(5-session pool-relative excess > round trip | roster score) (NEW-1030-16-FU, Wei 12/2 Q1-B).

A sidecar of one cohort's serving table, never part of it: the E-hat table, the R33 ensemble
object, the switch packet and every field serving, the ML score and L4 read stay as they are.
The fit is a day-weighted isotonic (the serving calibration's own PAVA and minimum block weight)
of the indicator excess > c on the score, over the same pool rows the serving table was built
from; c is the round trip net of the broker rebate (Wei 12/2), read through its single owner
r33_monthly_lifecycle.calibration_round_trip_cost (CALIBRATION_COST_OWNER) at fit and again at
serving; the BUY rule, the OOF gate and L4 keep the full fees. It is written next to the cohort's
bundle as probability_above_cost_table.<serving_table_checksum>.json (write-once, produced during
cutover prepare and uploaded in r33-row) and only feeds the ensemble row's predictions.direction_accuracy.
Serving stores NULL, never fails a prediction, when the table is absent, invalid, bound to
another serving table or cost, or shows no out-of-sample skill (purged leave-one-day-out
Brier skill <= 0, Wei 12/2).
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import posixpath
import re

import numpy as np

from services.alpha_model_roster import is_r33_roster
from services.r33_crossfit_serving import tie_rule_of
from services.r33_isotonic_calibration import PAVA_TIE_RULES, VARIANTS, canonical_json, checksum, pava, predict

logger = logging.getLogger(__name__)

SCHEMA = "r33-roster-probability-above-cost-v1"
TABLE_FILE_PREFIX = "probability_above_cost_table"
TARGET = "daily_pool_centered_excess_return_gt_round_trip_cost"

def cost_owner() -> str:
    from services.r33_monthly_lifecycle import CALIBRATION_COST_OWNER
    return CALIBRATION_COST_OWNER


def current_round_trip_cost() -> float:
    """The owner's value now (trading:config.fees and strategy_ab.FEE_TERMS); raises on a degraded read."""
    from services.r33_monthly_lifecycle import calibration_round_trip_cost
    return float(calibration_round_trip_cost()["round_trip_cost"])
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def _purged_heldout(table: dict, indicator, min_block_weight: float, *, tie_rule: str) -> tuple[np.ndarray, dict]:
    """Purged leave-one-day-out fit (training days at least one horizon away) and its Brier skill."""
    days = sorted(table["day_rows"])
    index, horizon = table["calendar_index"], table["horizon"]
    out = np.full(len(table["score"]), np.nan)
    for day in days:
        train = [d for d in days if abs(index[d] - index[day]) >= horizon]
        if not train:
            continue
        rows = np.concatenate([table["day_rows"][d] for d in train])
        blocks = pava(table["score"][rows], indicator[rows], table["weight"][rows],
                      min_block_weight=min_block_weight, tie_rule=tie_rule)
        held = table["day_rows"][day]
        out[held] = predict(blocks, table["score"][held])
    loss = base = 0.0
    scored_days = 0
    for day in days:
        held = table["day_rows"][day]
        if not np.isfinite(out[held]).all():
            continue
        train = [d for d in days if abs(index[d] - index[day]) >= horizon]
        rows = np.concatenate([table["day_rows"][d] for d in train])
        rate = float(np.sum(table["weight"][rows] * indicator[rows]) / np.sum(table["weight"][rows]))
        loss += float(np.mean((indicator[held] - out[held]) ** 2))
        base += float(np.mean((indicator[held] - rate) ** 2))
        scored_days += 1
    return out, dict(days=scored_days, brier=loss / scored_days if scored_days else None,
                     brier_base_rate=base / scored_days if scored_days else None,
                     brier_skill=(1 - loss / base) if scored_days and base > 0 else None)


def fit_probability_table(*, table: dict, serving_table: dict, round_trip_cost: float) -> dict:
    """`table` is pool_score_table of the bundle's OOF and pool (the rows the serving table was fit on)."""
    if not (isinstance(round_trip_cost, float) and math.isfinite(round_trip_cost) and 0 < round_trip_cost < 1):
        raise ValueError("r33_probability_round_trip_cost_invalid")
    inputs = serving_table.get("inputs") or {}
    min_block_weight = inputs.get("min_block_weight")
    if not isinstance(min_block_weight, (int, float)) or isinstance(min_block_weight, bool) or min_block_weight < 0:
        raise ValueError("r33_probability_min_block_weight_missing")
    if list(table["models"]) != list(serving_table["model_order"]):
        raise ValueError("r33_probability_roster_mismatch")
    tie_rule = tie_rule_of(serving_table)
    rows = np.concatenate([table["day_rows"][d] for d in sorted(table["day_rows"])])
    if not len(rows):
        raise ValueError("r33_probability_no_rows")
    indicator = np.where(np.isfinite(table["excess"]), (table["excess"] > round_trip_cost).astype(float), np.nan)
    blocks = pava(table["score"][rows], indicator[rows], table["weight"][rows],
                  min_block_weight=float(min_block_weight), tie_rule=tie_rule)
    weight = table["weight"][rows]
    diagnostics = dict(rows=int(len(rows)), days=len(table["day_rows"]),
                       base_rate=float(np.sum(weight * indicator[rows]) / np.sum(weight)))
    _, diagnostics["purged_leave_one_day_out"] = _purged_heldout(table, indicator, float(min_block_weight),
                                                                 tie_rule=tie_rule)
    body = dict(schema_version=SCHEMA, target=TARGET, weighting="each_day_equal",
                model_order=list(serving_table["model_order"]), variant=serving_table["variant"],
                horizon_sessions=int(serving_table["horizon_sessions"]),
                round_trip_cost=round_trip_cost, cost_owner=cost_owner(), min_block_weight=float(min_block_weight),
                pava_tie_rule=tie_rule,
                serving_table_checksum=serving_table["payload_checksum"],
                source_calibration_checksum=inputs.get("source_calibration_checksum"),
                blocks=[dict(score_lo=b["score_lo"], score_hi=b["score_hi"], probability=b["mean_excess"],
                             weight=b["weight"], n=b["n"]) for b in blocks],
                diagnostics=diagnostics)
    payload = dict(body, payload_checksum=checksum(body))
    return validate_probability_table(payload)


def validate_probability_table(payload: dict) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("r33_probability_table_invalid")
    body = {k: v for k, v in payload.items() if k != "payload_checksum"}
    if payload.get("schema_version") != SCHEMA or payload.get("payload_checksum") != checksum(body):
        raise ValueError("r33_probability_table_checksum_invalid")
    cost = payload.get("round_trip_cost")
    if (payload.get("target") != TARGET or payload.get("variant") not in VARIANTS
            or payload.get("cost_owner") != cost_owner()
            or not is_r33_roster(payload.get("model_order"))
            or not isinstance(cost, float) or not math.isfinite(cost) or not 0 < cost < 1
            or not all(isinstance(payload.get(k), str) and _SHA256.match(payload[k])
                       for k in ("serving_table_checksum", "source_calibration_checksum"))):
        raise ValueError("r33_probability_table_contract_invalid")
    if "pava_tie_rule" in payload and payload["pava_tie_rule"] not in PAVA_TIE_RULES:
        raise ValueError("r33_calibration_pava_tie_rule_unknown")
    blocks = payload.get("blocks")
    if not isinstance(blocks, list) or not blocks:
        raise ValueError("r33_probability_table_blocks_empty")
    previous = None
    for block in blocks:
        values = (block.get("score_lo"), block.get("score_hi"), block.get("probability"))
        if (not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) for v in values)
                or block["score_lo"] > block["score_hi"] or not 0.0 <= block["probability"] <= 1.0):
            raise ValueError("r33_probability_table_block_invalid")
        if previous is not None and (block["score_lo"] <= previous["score_hi"]
                                     or block["probability"] < previous["probability"]):
            raise ValueError("r33_probability_table_not_monotone")
        previous = block
    return payload


def out_of_sample_skill(payload: dict):
    held = (payload.get("diagnostics") or {}).get("purged_leave_one_day_out") or {}
    skill = held.get("brier_skill")
    return skill if isinstance(skill, (int, float)) and not isinstance(skill, bool) and math.isfinite(skill) else None


def bind_to_ensemble(payload: dict, ensemble: dict, *, current_cost: float) -> dict:
    """The table must belong to the served R33 object's own serving table and roster, at the cost
    owner's current value, and beat the base rate out of sample."""
    validate_probability_table(payload)
    if payload["round_trip_cost"] != current_cost:
        raise ValueError(f"r33_probability_table_cost_mismatch:{payload['round_trip_cost']}!={current_cost}")
    skill = out_of_sample_skill(payload)
    if skill is None or skill <= 0:
        raise ValueError(f"r33_probability_table_no_out_of_sample_skill:{skill}")
    calibration = (ensemble or {}).get("serving_calibration") or {}
    if (payload["serving_table_checksum"] != calibration.get("payload_checksum")
            or payload["model_order"] != list(ensemble.get("model_order") or ())
            or payload["variant"] != ensemble.get("variant")
            or payload["horizon_sessions"] != calibration.get("horizon_sessions")):
        raise ValueError("r33_probability_table_not_bound_to_ensemble")
    return payload


def table_path_for(bundle_path: str, serving_table_checksum: str) -> str:
    """Next to the cohort's sealed bundle (r33/monthly_candidates/<cohort>/), bound to one serving table."""
    if (not isinstance(bundle_path, str) or not bundle_path.endswith("/bundle.json")
            or not isinstance(serving_table_checksum, str) or not _SHA256.match(serving_table_checksum)):
        raise ValueError("r33_probability_table_bundle_path_missing")
    return posixpath.join(posixpath.dirname(bundle_path), f"{TABLE_FILE_PREFIX}.{serving_table_checksum}.json")


def table_path(ensemble: dict) -> str:
    """Next to the cohort's sealed bundle (r33/monthly_candidates/<cohort>/), bound to its serving table."""
    bundle_path = ((ensemble or {}).get("source_bundle") or {}).get("path")
    serving_checksum = ((ensemble or {}).get("serving_calibration") or {}).get("payload_checksum")
    return table_path_for(bundle_path, serving_checksum)


def load_for_ensemble(ensemble, *, read_bytes, current_cost=None) -> dict | None:
    """The served object's probability table, or None (logged with the reason) when it is absent,
    invalid, unbound, at another cost or without skill.

    `read_bytes(path)` returns the object's bytes or None when it does not exist; `current_cost()`
    reads the cost owner. Never raises: a missing table (every cohort before December 2026) or any
    failure stores NULL."""
    from services.r33_ensemble import is_r33
    if not is_r33(ensemble):
        return None
    try:
        path = table_path(ensemble)
        raw = read_bytes(path)
        if raw is None:
            logger.info("[r33_probability] no probability table at %s; direction_accuracy stays NULL", path)
            return None
        return bind_to_ensemble(json.loads(raw), ensemble, current_cost=(current_cost or current_round_trip_cost)())
    except Exception as exc:  # noqa: BLE001 - a diagnostic column must never fail the prediction write
        logger.warning("[r33_probability] probability table unusable (%s); direction_accuracy stays NULL",
                       str(exc)[:200])
        return None


def gcs_reader(bucket):
    def read(path: str):
        blob = bucket.blob(path)
        if not blob.exists():
            return None
        return blob.download_as_bytes()
    return read


def probability_for_view(payload: dict | None, ev2) -> float | None:
    """P(excess > c | score) for one ensemble_v2 R33 view; None unless the view is a scored R33
    row of the table's serving table and the table shows out-of-sample skill. The cost binding is
    load_for_ensemble's (the owner's current value); the view's signal_policy cost is the BUY
    rule's full round trip and is not compared."""
    from services.r33_ensemble import RUNTIME_SCHEMA
    if payload is None or not isinstance(ev2, dict) or ev2.get("schema_version") != RUNTIME_SCHEMA:
        return None
    if ev2.get("signal") == "NO_SIGNAL" or ev2.get("calibration_checksum") != payload["serving_table_checksum"]:
        return None
    skill = out_of_sample_skill(payload)
    if skill is None or skill <= 0:
        return None
    score = (ev2.get("r33") or {}).get("score")
    if not isinstance(score, (int, float)) or isinstance(score, bool) or not math.isfinite(score):
        return None
    value = float(predict([dict(b, mean_excess=b["probability"]) for b in payload["blocks"]], [score])[0])
    return round(value, 6) if 0.0 <= value <= 1.0 else None


def table_bytes(payload: dict) -> bytes:
    return canonical_json(payload).encode("utf-8")


def prepare_probability_table(
    *,
    bundle: dict,
    bundle_path: str,
    serving_table: dict,
    bucket,
    ops_query,
    current_cost=None,
) -> dict:
    """Fit a cutover's probability table from the bundle's sealed OOF and pool inputs.

    Never raises: returns ``{path, payload, skill, serving_usable}`` on success or
    ``{error: <first 200 chars>}`` on failure so a diagnostic column never blocks cutover.
    """
    try:
        from services.r33_calibration_job import pool_score_table
        from services.r33_crossfit_serving import load_bundle_inputs

        path = table_path_for(bundle_path, (serving_table or {}).get("payload_checksum"))
        source, oof, pool = load_bundle_inputs(bundle, bucket=bucket, ops_query=ops_query)
        if ((serving_table or {}).get("inputs") or {}).get("source_calibration_checksum") != source["payload_checksum"]:
            raise ValueError("r33_probability_serving_table_not_from_bundle")
        cost = float((current_cost or current_round_trip_cost)())
        table = pool_score_table(oof, pool, models=source["model_order"], variant=source["variant"])
        payload = fit_probability_table(table=table, serving_table=serving_table, round_trip_cost=cost)
        skill = out_of_sample_skill(payload)
        return {
            "path": path,
            "payload": payload,
            "skill": skill,
            "serving_usable": skill is not None and skill > 0,
        }
    except Exception as exc:  # noqa: BLE001 - diagnostic column must never block cutover
        message = (str(exc) or type(exc).__name__)[:200]
        logger.warning("[r33_probability] prepare fit failed (%s); cutover continues without table", message)
        return {"error": message}


def probability_table_summary(entry: dict | None) -> dict | None:
    """Compact summary of packet['probability_table'] for cutover prepare output and AQ."""
    if not isinstance(entry, dict):
        return None
    if "payload" in entry and isinstance(entry["payload"], dict):
        return {
            "skill": entry.get("skill"),
            "serving_usable": bool(entry.get("serving_usable")),
            "blocks": len(entry["payload"].get("blocks") or ()),
            "path": entry.get("path"),
        }
    return {"error": entry.get("error", "missing"), "serving_usable": False}


def main(argv=None) -> int:
    """Build a cohort's probability table locally from its bundle and serving table. Never writes GCS."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bucket", default="stockvision-models")
    parser.add_argument("--bundle", required=True, help="object path, e.g. r33/monthly_candidates/<cohort>/bundle.json")
    parser.add_argument("--serving-table", required=True, help="local copy of the cohort's serving table")
    parser.add_argument("--out", required=True, help="local file to write the probability table")
    args = parser.parse_args(argv)
    from google.cloud import storage
    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    from services.r33_calibration_job import pool_score_table
    from services.r33_crossfit_serving import load_bundle_inputs, validate_serving

    with open(args.serving_table, "rb") as handle:
        serving_table = validate_serving(json.loads(handle.read()))
    bucket = storage.Client().bucket(args.bucket)
    bundle = json.loads(bucket.blob(args.bundle).download_as_bytes())
    source, oof, pool = load_bundle_inputs(bundle, bucket=bucket,
                                           ops_query=client_proxy_for_domain(D1DataDomain.OPS).query)
    if serving_table["inputs"].get("source_calibration_checksum") != source["payload_checksum"]:
        raise ValueError("r33_probability_serving_table_not_from_bundle")
    cost = current_round_trip_cost()          # the owner serving re-reads (net of the rebate)
    table = pool_score_table(oof, pool, models=source["model_order"], variant=source["variant"])
    payload = fit_probability_table(table=table, serving_table=serving_table, round_trip_cost=cost)
    with open(args.out, "wb") as handle:
        handle.write(table_bytes(payload))
    print(json.dumps({"written": args.out, "object_path": table_path_for(args.bundle, serving_table["payload_checksum"]),
                      "payload_checksum": payload["payload_checksum"], "round_trip_cost": cost,
                      "blocks": len(payload["blocks"]), "diagnostics": payload["diagnostics"],
                      "serving_usable": (out_of_sample_skill(payload) or 0) > 0}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
