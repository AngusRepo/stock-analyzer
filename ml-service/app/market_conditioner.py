"""W4(a) market-conditioner challengers: an OOF-only ablation of market-level columns.

The allow-listed {LightGBM, ExtraTrees, TabM} x arm slots (LIFECYCLE_SLOTS, Wei 2026-12-06) of the arms declared in data/feature_registry/market_conditioner_contract_v1.json
(mkt9 = FEATURES131 + the sealed-capture market columns, mkt0 = FEATURES131 without its two market
columns, mkt16 = mkt9 + seven columns derived from the capture's breadth, close and foreign files, mkt18 = mkt16 + the two HY credit proxy columns). They ride app.oof_challengers: aliased fold OOF in GCS, no manifest model_set entry, no
full-fit, no bundle. FEATURES131, the PIT contract, prep and the release roster are unchanged; the
block joins by date after the trainer's 131-column check.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
from functools import lru_cache
from pathlib import Path

import numpy as np

from .formal_feature_contract import FEATURES131
from .training_policy import MARKET_CONDITIONER_RELEASE_MODE as RELEASE_MODE

CONTRACT_NAME = "market_conditioner_contract_v1.json"
BLOCK_SCHEMA = "market-conditioner-block-v1"
TREE_FUNCTION = "train_wf_tree_market_challenger"
TABM_FUNCTION = "train_tabm_market_challenger"
BLOCK_FUNCTION = "build_market_conditioner_block"
# Budget of a challenger run without a gate; the orchestrator always passes one (TAIL_CAP_S bounds it).
CHALLENGER_BUDGET_S = 10800
ARMS = ("mkt9", "mkt0", "mkt16", "mkt18", "mkt16o", "mkt18o")
FAMILIES = (("lgbm", "LightGBM", TREE_FUNCTION), ("et", "ExtraTrees", TREE_FUNCTION), ("tabm", "TabM", TABM_FUNCTION))


def oof_alias(model: str, arm: str) -> str:
    """Never a roster name, case-insensitively: the fold OOF lands at {alias.lower()}.npz."""
    return f"{model}_{arm.upper()}"


def _lifecycle_slots() -> dict[str, dict]:
    """Wei 2026-12-06: only the allow-listed slots (alpha_model_roster.R33_CHALLENGER_SLOTS) train, never
    FAMILIES x ARMS; a retired slot (R33_RETIRED_CHALLENGER_SLOTS) is not scheduled. Arm-major order."""
    from .alpha_model_roster import R33_CHALLENGER_SLOTS, R33_MARKET_CHALLENGER_MODELS
    slots = {}
    for arm in ARMS:
        for short, model, function in FAMILIES:
            slot, alias = f"{short}_{arm}", oof_alias(model, arm)
            if R33_CHALLENGER_SLOTS.get(slot) == alias and alias in R33_MARKET_CHALLENGER_MODELS:
                slots[slot] = {"modal_function": function,
                               "payload_config": {"market_conditioner_arm": arm, "challenger_model": model,
                                                  "oof_model_alias": alias}}
    return slots


LIFECYCLE_SLOTS = _lifecycle_slots()


def _contract_paths() -> list[Path]:
    here = Path(__file__).resolve()
    return [Path("/root/data/feature_registry") / CONTRACT_NAME, Path("/app/data/feature_registry") / CONTRACT_NAME,
            here.parents[2] / "data" / "feature_registry" / CONTRACT_NAME]


@lru_cache(maxsize=1)
def load_contract() -> dict:
    from .pit_contract import _exists  # a non-root host (CI runner) cannot stat /root: not its copy
    for path in _contract_paths():
        if _exists(path):
            return json.loads(path.read_text(encoding="utf-8"))
    raise FileNotFoundError("market_conditioner_contract_missing")


def _declared() -> dict[str, dict]:
    return {row["feature_id"]: row for row in load_contract()["features"]}


def arm_columns(arm: str) -> tuple[list[str], list[str]]:
    """(added, dropped) for an arm; every added column must be declared available."""
    spec = load_contract()["arms"].get(arm)
    if spec is None or spec.get("base") != "FEATURES131":
        raise ValueError(f"market_conditioner_arm_unknown:{arm}")
    declared = _declared()
    add, drop = list(spec.get("add") or []), list(spec.get("drop") or [])
    if any((declared.get(name) or {}).get("status") != "available" for name in add):
        raise ValueError(f"market_conditioner_arm_column_unavailable:{arm}")
    if set(add) & set(FEATURES131) or set(drop) - set(FEATURES131) or len(set(add)) != len(add):
        raise ValueError(f"market_conditioner_arm_invalid:{arm}")
    return add, drop


def arm_feature_names(arm: str) -> list[str]:
    add, drop = arm_columns(arm)
    names = [name for name in FEATURES131 if name not in drop] + add
    if len(names) != int(load_contract()["arms"][arm]["feature_count"]):
        raise ValueError(f"market_conditioner_arm_count_mismatch:{arm}")
    return names


def _block_sha(columns: list[str], values: dict) -> str:
    return hashlib.sha256(json.dumps({"columns": columns, "values": values}, sort_keys=True,
                                     allow_nan=False).encode()).hexdigest()


def seal_block(source: str, columns: list[str], values: dict, **evidence) -> dict:
    """values: {date: [value per column]}; a declared-available column must vary over the capture."""
    for index, name in enumerate(columns):
        seen = [row[index] for row in values.values() if row[index] is not None]
        if not seen or len(set(seen)) < 2:
            raise ValueError(f"market_conditioner_constant_column:{name}")
        if len(seen) < 0.5 * len(values):
            raise ValueError(f"market_conditioner_mostly_null_column:{name}")
    return {"schema_version": BLOCK_SCHEMA, "source": source, "columns": columns, "values": values,
            "block_sha256": _block_sha(columns, values), **evidence}


def build_history_block(bucket, prep_manifest: dict) -> dict:
    """Columns read from the sealed capture's market history, bound to the prep's history_sha256."""
    from services.training_global_capture import read_market_history
    global_capture = prep_manifest.get("global_capture") or {}
    expected = global_capture.get("history_sha256")
    if not expected or not prep_manifest.get("price_capture"):
        raise ValueError("market_conditioner_history_binding_missing")
    history, proof = read_market_history(bucket, price_capture=prep_manifest["price_capture"],
                                         us_component=global_capture.get("us_component") or {})
    if proof["history_sha256"] != expected:
        raise ValueError("market_conditioner_history_sha_mismatch")
    declared = _declared()
    columns = [name for name, row in declared.items() if row.get("status") == "available"
               and row.get("block") == "history" and name not in FEATURES131]
    values = {}
    for day in sorted(history):
        row = []
        for name in columns:
            value = history[day].get(declared[name].get("history_key") or name)
            if value is None or not math.isfinite(float(value)):
                raise ValueError(f"market_conditioner_history_value_missing:{name}:{day}")
            row.append(float(value))
        values[day] = row
    return seal_block("history", columns, values, history_sha256=expected, capture_id=proof["capture_id"])


LIMIT_DOWN_CELL = re.compile(r"([0-9,]+)\(([0-9,]+)\)")
PLAIN_CELL = re.compile(r"([0-9,]+)(?:\(([0-9,]+)\))?")
BULL_SYMBOL = re.compile(r"[1-9][0-9]{3}")
ADL_SESSIONS, ADL_TREND_THRESHOLD = 5, 50
BULL_SESSIONS, BULL_MIN_ELIGIBLE, BULL_MIN_SHARE = 60, 1000, 0.8
FOREIGN_SESSIONS, FOREIGN_MIN_COVERAGE = 5, 0.90  # ~116 ETF/preferred symbols a day are vendor null
OFFICIAL_FLOW_FOLDER = "institutional_amount_summary_full_vintage"
OFFICIAL_FLOW_SCHEMA = "finlab-institutional-amount-summary-single-capture-v1"
OFFICIAL_FLOW_COLUMNS = (
    "上市外資及陸資(不含外資自營商)",
    "上櫃外資及陸資(不含自營商)",
)
OFFICIAL_FLOW_UNIT = "TWD"
OFFICIAL_FLOW_MAX_POST_WARMUP_NULL_DAYS = 10


def _int(text: str) -> int:
    return int(text.replace(",", ""))


def parse_limit_down(body: dict, day: str) -> dict:
    """Official MI_INDEX stock counts; the decline cell must carry its limit-down count as n(m).

    Any other shape (no parentheses, no flat row) fails the whole block: never a silent zero."""
    tables = [t for t in body.get("tables", []) if t.get("fields") == ["類型", "整體市場", "股票"]]
    if body.get("stat") != "OK" or body.get("date") != day.replace("-", "") or len(tables) != 1:
        raise ValueError(f"market_conditioner_breadth_table_invalid:{day}")
    cells = {}
    for prefix in ("上漲", "下跌", "持平"):
        rows = [r for r in tables[0]["data"] if str(r[0]).startswith(prefix)]
        if len(rows) != 1:
            raise ValueError(f"market_conditioner_breadth_row_missing:{prefix}:{day}")
        cells[prefix] = str(rows[0][2]).strip()
    down = LIMIT_DOWN_CELL.fullmatch(cells["下跌"])
    up, flat = PLAIN_CELL.fullmatch(cells["上漲"]), PLAIN_CELL.fullmatch(cells["持平"])
    if not down or not up or not flat or flat[2] is not None:
        raise ValueError(f"market_conditioner_limit_down_format_unexpected:{day}:{cells['下跌'][:40]}")
    counts = {"advance": _int(up[1]), "decline": _int(down[1]), "flat": _int(flat[1]), "limit_down": _int(down[2])}
    if counts["limit_down"] > counts["decline"]:
        raise ValueError(f"market_conditioner_limit_down_exceeds_decline:{day}")
    return counts


def breadth_columns(counts: dict[str, dict]) -> dict[str, dict]:
    """limit_down_count/pct (official TWSE stocks), adl_value/adl_trend_numeric (Worker marketRisk.ts:259-274)."""
    days = sorted(counts)
    out = {}
    for i, day in enumerate(days):
        c = counts[day]
        total = c["advance"] + c["decline"] + c["flat"]
        row = {"limit_down_count": float(c["limit_down"]),
               "limit_down_pct": c["limit_down"] / total if total > 0 else None,
               "adl_value": None, "adl_trend_numeric": None}
        if i + 1 >= ADL_SESSIONS:
            net = [counts[d]["advance"] - counts[d]["decline"] for d in days[i + 1 - ADL_SESSIONS:i + 1]]
            series = np.cumsum(net)
            diff = series[-1] - series[0]
            row["adl_value"] = float(series[-1])
            row["adl_trend_numeric"] = 1.0 if diff > ADL_TREND_THRESHOLD else (-1.0 if diff < -ADL_TREND_THRESHOLD else 0.0)
        out[day] = row
    return out


def bull_alignment(days: list[str], symbols: list[str], close: np.ndarray) -> dict[str, float | None]:
    """Share of 4-digit stocks with MA5 > MA20 > MA60 over the last 60 capture sessions (Worker marketRisk.ts:281-304)."""
    columns = [i for i, s in enumerate(symbols) if BULL_SYMBOL.fullmatch(str(s))]
    prices = np.asarray(close, dtype=float)[:, columns]
    valid = np.isfinite(prices) & (prices > 0)
    filled = np.where(valid, prices, 0.0)
    zero = np.zeros((1, prices.shape[1]))
    count, total = np.vstack([zero, np.cumsum(valid, axis=0)]), np.vstack([zero, np.cumsum(filled, axis=0)])
    out = {}
    for i, day in enumerate(days):
        universe = int(valid[i].sum())
        if i + 1 < BULL_SESSIONS:
            out[day] = None
            continue
        eligible = (count[i + 1] - count[i + 1 - BULL_SESSIONS]) == BULL_SESSIONS
        n = int(eligible.sum())
        if n < BULL_MIN_ELIGIBLE or universe <= 0 or n / universe < BULL_MIN_SHARE:
            out[day] = None
            continue
        ma5, ma20, ma60 = ((total[i + 1] - total[i + 1 - n]) / n for n in (5, 20, 60))
        out[day] = float(((ma5 > ma20) & (ma20 > ma60) & eligible).sum() / n)
    return out


def _foreign_5d_and_streak(
    days: list[str],
    daily: list[float | None],
    *,
    net_key: str,
    streak_key: str,
) -> dict[str, dict[str, float | None]]:
    """Shared 5-session sum and consecutive-sell streak (Worker marketRisk.ts:183-216)."""
    out = {}
    for i, day in enumerate(days):
        last = daily[max(0, i + 1 - FOREIGN_SESSIONS):i + 1]
        if len(last) < FOREIGN_SESSIONS or any(v is None for v in last):
            out[day] = {net_key: None, streak_key: None}
            continue
        streak = 0
        for net in reversed(last):
            if net < 0:
                streak -= 1
            elif net > 0:
                streak = streak or 1
                break
            else:
                break
        out[day] = {net_key: float(sum(last)), streak_key: float(streak)}
    return out


def foreign_columns(days: list[str], close: np.ndarray, foreign: np.ndarray) -> dict[str, dict]:
    """Proxy of the Worker's foreign 5-day net (100M TWD) and consecutive-sell count (marketRisk.ts:183-216):
    foreign net shares x raw close, summed over the market."""
    prices, shares = np.asarray(close, dtype=float), np.asarray(foreign, dtype=float)
    traded = np.isfinite(prices) & (prices > 0)
    both = traded & np.isfinite(shares)
    daily = []
    for i in range(len(days)):
        coverage = both[i].sum() / traded[i].sum() if traded[i].sum() else 0.0
        daily.append(float(np.sum(np.where(both[i], shares[i] * prices[i], 0.0)) / 1e8)
                     if coverage >= FOREIGN_MIN_COVERAGE else None)
    return _foreign_5d_and_streak(
        days,
        daily,
        net_key="foreign_net_5d_market",
        streak_key="foreign_consecutive_sell",
    )


def _wide(raw: bytes, expected_sha: str, label: str):
    import io
    import polars as pl
    if not expected_sha or hashlib.sha256(raw).hexdigest() != expected_sha:
        raise ValueError(f"market_conditioner_capture_checksum_mismatch:{label}")
    frame = pl.read_parquet(io.BytesIO(raw)).with_columns(pl.col("date").cast(pl.String).str.slice(0, 10)).sort("date")
    if frame["date"].is_duplicated().any() or frame["date"].null_count():
        raise ValueError(f"market_conditioner_capture_dates_invalid:{label}")
    symbols = [c for c in frame.columns if c != "date"]
    values = frame.select([pl.col(c).cast(pl.Float64, strict=False) for c in symbols]).to_numpy()
    return frame["date"].to_list(), symbols, values


def build_extra_block(bucket, prep_manifest: dict) -> dict:
    """Seven columns derived from files the prep manifest already binds by sha (W4a_missing11 §2.2)."""
    from services.daily_history_capture import read_snapshot, unpack
    price, institutional = prep_manifest.get("price_capture") or {}, prep_manifest.get("institutional_capture") or {}
    global_capture = prep_manifest.get("global_capture") or {}
    root = str(price.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    manifest_raw = bucket.blob(price["capture_manifest_path"]).download_as_bytes()
    if hashlib.sha256(manifest_raw).hexdigest() != price.get("capture_manifest_sha256"):
        raise ValueError("market_conditioner_price_manifest_mismatch")
    manifest = json.loads(manifest_raw)
    snapshot = read_snapshot(bucket, root, manifest)
    breadth_raw = bucket.blob(root + "/training_breadth.json").download_as_bytes()
    if hashlib.sha256(breadth_raw).hexdigest() != global_capture.get("breadth_manifest_sha256"):
        raise ValueError("market_conditioner_breadth_manifest_mismatch")
    breadth = json.loads(breadth_raw)
    if breadth.get("capture_id") != price.get("capture_id"):
        raise ValueError("market_conditioner_breadth_identity_mismatch")
    counts = {}
    for item in breadth.get("sources", []):
        day = item["date"]
        data = (unpack(snapshot["breadth"][day]) if snapshot is not None
                else bucket.blob(root + "/official_breadth/" + day + ".json").download_as_bytes())
        if hashlib.sha256(data).hexdigest() != item["sha256"] or day in counts:
            raise ValueError("market_conditioner_breadth_checksum_mismatch")
        counts[day] = parse_limit_down(json.loads(data), day)
    days, symbols, close = _wide(bucket.blob(root + "/close.parquet").download_as_bytes(),
                                 (price.get("checksums") or {}).get("close"), "close")
    chip_manifest_raw = bucket.blob(institutional["capture_manifest_path"]).download_as_bytes()
    if (hashlib.sha256(chip_manifest_raw).hexdigest() != institutional.get("capture_manifest_sha256")
            or institutional.get("capture_id") != price.get("capture_id")):
        raise ValueError("market_conditioner_institutional_manifest_mismatch")
    chip_root = institutional["capture_manifest_path"].rsplit("/", 1)[0]
    fdays, fsymbols, foreign = _wide(bucket.blob(chip_root + "/foreign_net.parquet").download_as_bytes(),
                                     (institutional.get("checksums") or {}).get("foreign_net"), "foreign_net")
    day_index, symbol_index = {d: i for i, d in enumerate(fdays)}, {s: i for i, s in enumerate(fsymbols)}
    aligned = np.full(close.shape, np.nan)
    rows = [(i, day_index[d]) for i, d in enumerate(days) if d in day_index]
    cols = [(j, symbol_index[s]) for j, s in enumerate(symbols) if s in symbol_index]
    if rows and cols:
        r_out, r_in = map(list, zip(*rows))
        c_out, c_in = map(list, zip(*cols))
        aligned[np.ix_(r_out, c_out)] = foreign[np.ix_(r_in, c_in)]
    per_day = breadth_columns(counts)  # the official session days, as in the history block
    bull, chips = bull_alignment(days, symbols, close), foreign_columns(days, close, aligned)
    for day, row in per_day.items():
        row.update(chips.get(day) or {}, bull_alignment_pct=bull.get(day))
    declared = _declared()
    columns = [name for name, row in declared.items() if row.get("status") == "available" and row.get("block") == "capture_extra"]
    values = {day: [per_day[day].get(name) for name in columns] for day in sorted(per_day)}
    return seal_block("capture_extra", columns, values, capture_id=price.get("capture_id"),
                      inputs={"breadth_manifest_sha256": global_capture.get("breadth_manifest_sha256"),
                              "close_sha256": price["checksums"]["close"],
                              "foreign_net_sha256": institutional["checksums"]["foreign_net"]})


def build_us_credit_block(bucket, prep_manifest: dict) -> dict:
    """The HY credit proxy sidecar (training_us_credit_capture) on the official session days of the
    capture's breadth receipt (the history block's days), bound to the price manifest the prep binds."""
    from services.training_us_credit_capture import read_us_credit_history
    price, global_capture = prep_manifest.get("price_capture") or {}, prep_manifest.get("global_capture") or {}
    root = str(price.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    manifest_raw = bucket.blob(price["capture_manifest_path"]).download_as_bytes()
    if hashlib.sha256(manifest_raw).hexdigest() != price.get("capture_manifest_sha256"):
        raise ValueError("market_conditioner_price_manifest_mismatch")
    breadth_raw = bucket.blob(root + "/training_breadth.json").download_as_bytes()
    if hashlib.sha256(breadth_raw).hexdigest() != global_capture.get("breadth_manifest_sha256"):
        raise ValueError("market_conditioner_breadth_manifest_mismatch")
    breadth = json.loads(breadth_raw)
    if breadth.get("capture_id") != price.get("capture_id"):
        raise ValueError("market_conditioner_breadth_identity_mismatch")
    days = sorted({item["date"] for item in breadth.get("sources", [])})
    per_day, proof = read_us_credit_history(bucket, root=root, capture_id=price.get("capture_id"), days=days)
    declared = _declared()
    columns = [name for name, row in declared.items() if row.get("status") == "available" and row.get("block") == "us_credit"]
    values = {day: [per_day[day].get(name) for name in columns] for day in days}
    return seal_block("us_credit", columns, values, capture_id=price.get("capture_id"),
                      inputs={"breadth_manifest_sha256": global_capture.get("breadth_manifest_sha256"),
                              "us_credit_receipt_sha256": proof["receipt_sha256"],
                              "us_credit_sources": proof["sources"]})


def _official_flow_daily_map(raw: bytes, expected_sha: str) -> dict[str, float | None]:
    """Read official TWSE+TPEx net_amount parquet, verify sha256 & exact columns, return {day: 100M TWD | None}."""
    import io
    import polars as pl
    if not isinstance(expected_sha, str) or not expected_sha or hashlib.sha256(raw).hexdigest() != expected_sha:
        raise ValueError("market_conditioner_official_flow_checksum_mismatch")
    try:
        frame = pl.read_parquet(io.BytesIO(raw))
    except Exception as exc:  # noqa: BLE001
        raise ValueError("market_conditioner_official_flow_parquet_unreadable") from exc
    if "date" not in frame.columns:
        raise ValueError("market_conditioner_official_flow_dates_invalid")
    value_cols = [c for c in frame.columns if c != "date"]
    if value_cols != list(OFFICIAL_FLOW_COLUMNS):
        raise ValueError("market_conditioner_official_flow_parquet_columns_mismatch")
    frame = frame.with_columns(pl.col("date").cast(pl.String).str.slice(0, 10)).sort("date")
    if frame["date"].is_duplicated().any() or frame["date"].null_count():
        raise ValueError("market_conditioner_official_flow_dates_invalid")
    listed_col, otc_col = OFFICIAL_FLOW_COLUMNS
    listed_vals = frame.select(pl.col(listed_col).cast(pl.Float64, strict=False)).to_series().to_list()
    otc_vals = frame.select(pl.col(otc_col).cast(pl.Float64, strict=False)).to_series().to_list()
    day_vals = frame["date"].to_list()
    daily_by_day: dict[str, float | None] = {}
    for day, listed, otc in zip(day_vals, listed_vals, otc_vals):
        if listed is None or otc is None:
            daily_by_day[day] = None
            continue
        listed_f, otc_f = float(listed), float(otc)
        if not (math.isfinite(listed_f) and math.isfinite(otc_f)):
            daily_by_day[day] = None
            continue
        daily_by_day[day] = float((listed_f + otc_f) / 1e8)
    return daily_by_day


def build_official_flow_block(bucket, prep_manifest: dict) -> dict:
    """Official TWSE BFI82U + TPEx summary foreign amount block (Card #747 / #801 PR-2a).

    Reads optional capture sidecar raw/institutional_amount_summary_full_vintage/{manifest.json,net_amount.parquet}
    on the official trading days of the capture's breadth receipt. Fails closed with market_conditioner_* ValueError
    so only arms requiring official_flow become unavailable when the sidecar is absent or invalid."""
    price, global_capture = prep_manifest.get("price_capture") or {}, prep_manifest.get("global_capture") or {}
    price_manifest_path = price.get("capture_manifest_path")
    if not isinstance(price_manifest_path, str) or not price_manifest_path:
        raise ValueError("market_conditioner_prep_field_missing:price_capture.capture_manifest_path")
    if not isinstance(price.get("capture_manifest_sha256"), str) or not price.get("capture_manifest_sha256"):
        raise ValueError("market_conditioner_prep_field_missing:price_capture.capture_manifest_sha256")
    if not isinstance(price.get("capture_id"), str) or not price.get("capture_id"):
        raise ValueError("market_conditioner_prep_field_missing:price_capture.capture_id")
    if not isinstance(global_capture.get("breadth_manifest_sha256"), str) or not global_capture.get("breadth_manifest_sha256"):
        raise ValueError("market_conditioner_prep_field_missing:global_capture.breadth_manifest_sha256")

    price_suffix = "daily_price_full_vintage/manifest.json"
    if not price_manifest_path.endswith(price_suffix):
        raise ValueError("market_conditioner_official_flow_price_path_invalid")
    raw_root = price_manifest_path[:-len(price_suffix)].rstrip("/")
    price_root = price_manifest_path.rsplit("/", 1)[0]
    amount_root = f"{raw_root}/{OFFICIAL_FLOW_FOLDER}" if raw_root else OFFICIAL_FLOW_FOLDER

    manifest_raw = bucket.blob(price_manifest_path).download_as_bytes()
    if hashlib.sha256(manifest_raw).hexdigest() != price.get("capture_manifest_sha256"):
        raise ValueError("market_conditioner_price_manifest_mismatch")
    breadth_raw = bucket.blob(price_root + "/training_breadth.json").download_as_bytes()
    if hashlib.sha256(breadth_raw).hexdigest() != global_capture.get("breadth_manifest_sha256"):
        raise ValueError("market_conditioner_breadth_manifest_mismatch")
    breadth = json.loads(breadth_raw)
    if breadth.get("capture_id") != price.get("capture_id"):
        raise ValueError("market_conditioner_breadth_identity_mismatch")
    days = sorted({item["date"] for item in breadth.get("sources", [])})
    if not days:
        raise ValueError("market_conditioner_official_flow_breadth_days_empty")

    amount_manifest_raw = bucket.blob(amount_root + "/manifest.json").download_as_bytes()
    amount_manifest_sha = hashlib.sha256(amount_manifest_raw).hexdigest()
    try:
        amount_manifest = json.loads(amount_manifest_raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("market_conditioner_official_flow_manifest_invalid") from exc
    if not isinstance(amount_manifest, dict):
        raise ValueError("market_conditioner_official_flow_manifest_invalid")
    if amount_manifest.get("schema_version") != OFFICIAL_FLOW_SCHEMA:
        raise ValueError("market_conditioner_official_flow_schema_mismatch")
    if amount_manifest.get("capture_id") != price.get("capture_id"):
        raise ValueError("market_conditioner_official_flow_capture_id_mismatch")
    if amount_manifest.get("columns") != list(OFFICIAL_FLOW_COLUMNS):
        raise ValueError("market_conditioner_official_flow_columns_mismatch")
    if amount_manifest.get("unit") != OFFICIAL_FLOW_UNIT:
        raise ValueError("market_conditioner_official_flow_unit_mismatch")
    checksums = amount_manifest.get("checksums")
    expected_net_sha = checksums.get("net_amount") if isinstance(checksums, dict) else None
    if not isinstance(expected_net_sha, str) or not expected_net_sha:
        raise ValueError("market_conditioner_official_flow_checksum_missing")

    net_raw = bucket.blob(amount_root + "/net_amount.parquet").download_as_bytes()
    daily_by_day = _official_flow_daily_map(net_raw, expected_net_sha)
    daily = [daily_by_day.get(day) for day in days]
    per_day = _foreign_5d_and_streak(
        days,
        daily,
        net_key="foreign_net_5d_market_official",
        streak_key="foreign_consecutive_sell_official",
    )

    post_warmup = days[FOREIGN_SESSIONS - 1:]
    null_days = sum(1 for day in post_warmup if per_day[day]["foreign_net_5d_market_official"] is None)
    if null_days > OFFICIAL_FLOW_MAX_POST_WARMUP_NULL_DAYS:
        raise ValueError(f"market_conditioner_official_flow_null_days_exceeded:{null_days}")
    latest_day = days[-1]
    if (per_day[latest_day]["foreign_net_5d_market_official"] is None
            or per_day[latest_day]["foreign_consecutive_sell_official"] is None):
        raise ValueError(f"market_conditioner_official_flow_latest_missing:{latest_day}")

    declared = _declared()
    columns = [name for name, row in declared.items()
               if row.get("status") == "available" and row.get("block") == "official_flow"]
    values = {day: [per_day[day].get(name) for name in columns] for day in days}
    return seal_block(
        "official_flow",
        columns,
        values,
        capture_id=price.get("capture_id"),
        amount_manifest_sha256=amount_manifest_sha,
        net_amount_sha256=expected_net_sha,
        breadth_manifest_sha256=global_capture.get("breadth_manifest_sha256"),
        inputs={
            "amount_manifest_sha256": amount_manifest_sha,
            "net_amount_sha256": expected_net_sha,
            "breadth_manifest_sha256": global_capture.get("breadth_manifest_sha256"),
        },
    )


BLOCK_BUILDERS = {
    "history": build_history_block,
    "capture_extra": build_extra_block,
    "us_credit": build_us_credit_block,
    "official_flow": build_official_flow_block,
}


# 12/06: the history and capture_extra builders each read the capture's ~1,606 per-day breadth files and the
# 80+80 monthly calendar files one GET at a time (3,469 sequential reads, 164 s locally); on Modal the 900 s
# block function timed out and four challengers of the month got no OOF. The files are fetched once, in
# parallel, and served to both builders. Performance only: every reader still checks each file's sha256
# against the sealed manifest, and a file not in the prefetch (or a failed prefetch) is read as before.
PREFETCH_WORKERS = 32


class _CachedBlob:
    def __init__(self, blob, name: str, cache: dict):
        self._blob, self._name, self._cache = blob, name, cache

    def download_as_bytes(self, *args, **kwargs) -> bytes:
        if self._name not in self._cache:
            self._cache[self._name] = self._blob.download_as_bytes(*args, **kwargs)
        return self._cache[self._name]

    def __getattr__(self, attr):
        return getattr(self._blob, attr)


class _CachedBucket:
    """The bucket the builders see: blob reads come from (and fill) one shared in-memory cache."""

    def __init__(self, bucket, cache: dict):
        self._bucket, self._cache = bucket, cache

    def blob(self, name, *args, **kwargs):
        return _CachedBlob(self._bucket.blob(name, *args, **kwargs), name, self._cache)

    def __getattr__(self, attr):
        return getattr(self._bucket, attr)


def _prefetch_paths(bucket, prep_manifest: dict) -> list[str]:
    """The capture's per-day breadth and per-month calendar files, named by the capture's own receipts."""
    price = prep_manifest.get("price_capture") or {}
    root = str(price.get("capture_manifest_path") or "").rsplit("/", 1)[0]
    if not root:
        return []
    paths = []
    breadth = json.loads(bucket.blob(root + "/training_breadth.json").download_as_bytes())
    paths += [f"{root}/official_breadth/{item['date']}.json" for item in breadth.get("sources", [])]
    calendar = json.loads(bucket.blob(root + "/training_calendar.json").download_as_bytes())
    paths += [f"{root}/official_calendar/{item['market']}-{item['month']}.json" for item in calendar.get("sources", [])]
    return sorted(set(paths))


def _prefetch(bucket, paths: list[str], cache: dict, workers: int = PREFETCH_WORKERS) -> None:
    from concurrent.futures import ThreadPoolExecutor

    def _get(path: str):
        return path, bucket.blob(path).download_as_bytes()
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for path, data in pool.map(_get, paths):
            cache[path] = data


def prefetched_reader(bucket, prep_manifest: dict):
    """A bucket for the block builders with the capture's breadth and calendar files already fetched."""
    cache: dict = {}
    reader = _CachedBucket(bucket, cache)
    try:
        _prefetch(bucket, _prefetch_paths(reader, prep_manifest), cache)
    except Exception as exc:  # noqa: BLE001 - performance only: the builders read what is missing themselves.
        print(f"[MarketConditioner] block prefetch skipped: {type(exc).__name__}: {str(exc)[:200]}")
    return reader


def build_blocks(bucket, prep_manifest: dict) -> dict:
    """Each block fails on its own: an unbuildable block only leaves the arms that need it unsupported."""
    reader = prefetched_reader(bucket, prep_manifest)
    blocks = {}
    for name, builder in BLOCK_BUILDERS.items():
        try:
            blocks[name] = builder(reader, prep_manifest)
        except Exception as exc:  # noqa: BLE001 - reported as the dependent arms' unsupported reason.
            blocks[name] = {"error": f"{type(exc).__name__}:{str(exc)[:300]}"}
    return blocks


def conditioner_for_arm(arm: str, blocks) -> tuple[dict | None, str | None]:
    """The payload a challenger needs for this arm, or the reason it is unsupported."""
    try:
        add, _ = arm_columns(arm)
        declared = _declared()
        needed = sorted({declared[name]["block"] for name in add})
    except Exception as exc:  # noqa: BLE001
        return None, f"market_conditioner_arm_invalid:{exc}"
    blocks = blocks if isinstance(blocks, dict) else {"error": "invalid"}
    for name in needed:
        block = blocks.get(name) if not blocks.get("error") else {"error": blocks["error"]}
        block = block if isinstance(block, dict) else {"error": "missing"}
        if block.get("error"):
            return None, f"market_conditioner_block_unavailable:{name}:{block['error']}"
    return {"arm": arm, "blocks": {name: blocks[name] for name in needed}}, None


def apply_block(X: np.ndarray, dates, feature_names: list[str], conditioner: dict):
    """FEATURES131 matrix -> the arm's matrix (dropped columns removed, added columns joined by date)."""
    if list(feature_names) != list(FEATURES131):
        raise ValueError("market_conditioner_base_not_formal131")
    arm = conditioner["arm"]
    add, drop = arm_columns(arm)
    names = arm_feature_names(arm)
    declared = _declared()
    keep = [index for index, name in enumerate(feature_names) if name not in drop]
    day_keys = np.asarray([str(day)[:10] for day in np.asarray(dates).reshape(-1)])
    unique_days, inverse = np.unique(day_keys, return_inverse=True)
    covered = np.ones(len(unique_days), dtype=bool)
    columns, nulls, block_shas = [], {}, {}
    for name in add:
        source = declared[name]["block"]
        block = conditioner["blocks"][source]
        if block.get("schema_version") != BLOCK_SCHEMA or _block_sha(block["columns"], block["values"]) != block["block_sha256"]:
            raise ValueError(f"market_conditioner_block_checksum_mismatch:{source}")
        block_shas[source] = block["block_sha256"]
        position = block["columns"].index(name)
        fill = declared[name].get("null_fill", 0.0)
        fill = math.nan if fill is None else float(fill)  # null: the trainer's own NaN handling
        rows = [block["values"].get(day) for day in unique_days]
        covered &= np.asarray([row is not None for row in rows], dtype=bool)
        values = [None if row is None else row[position] for row in rows]
        nulls[name] = sum(1 for row, value in zip(rows, values) if row is not None and value is None)
        per_day = np.asarray([fill if value is None else value for value in values], dtype=np.float64)
        columns.append(per_day[inverse])
    uncovered_rows = int((~covered[inverse]).sum()) if add else 0
    if uncovered_rows:  # a date the block does not carry is never filled
        raise ValueError(f"market_conditioner_dates_uncovered:{uncovered_rows}/{len(day_keys)}")
    out = np.asarray(X)[:, keep]
    if columns:
        out = np.column_stack([out, *columns]).astype(np.asarray(X).dtype, copy=False)
    receipt = {"arm": arm, "release_mode": RELEASE_MODE, "added": add, "dropped": drop,
               "feature_count": len(names),
               "feature_names_sha256": hashlib.sha256(json.dumps(names, separators=(",", ":")).encode()).hexdigest(),
               "block_sha256": block_shas, "uncovered_rows": uncovered_rows, "null_filled_days": nulls}
    return out, names, receipt


# Champion GPU families the gate does not wait for (Wei 11/1: TimeXer). The 7 TimeXer folds hold their L4s until
# the end of the cohort; the workspace's remaining L4s serve a TimeXer input Modal reschedules after a
# preemption, since the champion sets no retries. GNN (X-DEC-W4A-FU): its function is pinned to one container and
# its folds run back to back on it (11/9: one every ~9.7 min from 02:43:58 to 03:22:36 UTC, no gap), so one
# challenger L4 cannot delay it, and it is the cohort's last GPU family: waiting for it put the whole TabM tail
# behind champion_done (11/9: gate and champion_done both at 03:22, mkt9 6/7 and mkt0 0/7 at the cap). With it
# running: 7 TimeXer + 1 GNN + 1 challenger = 9 of 10 (R33 core4 roster: 1 + 1). Every other family, including
# one added later, is waited for.
GATE_EXEMPT_GPU_FAMILIES = ("TimeXer", "GNN")
# Re-check interval while a TimeXer input still waits for an L4 (other workspace GPU jobs can hold one).
BACKLOG_POLL_S = 15
# Wei 11/1: the champion results are final first, then the challengers finish on the freed GPUs. The tail
# after champion_done is capped; whatever is still waiting or running then is cancelled.
TAIL_CAP_S = 2700

# Card #1066 (Item 3): Colab single-GPU fold-by-fold per-fold tail-cap formula constants.
# Grounded in Card #726 real A100 w6 measurements:
# - Tree market challengers (7 slots): max observed single fit = 590.4s (ExtraTrees_MKT18) -> 600s cap/slot.
# - GPU market challenger (1 slot: TabM_MKT9): observed 98.5s on A100 -> 600s cap/slot (>6x headroom for L4/A100).
# - Market block build timeout: modal_app.build_market_conditioner_block timeout = 1800s.
# - Retry headroom: CHALLENGER_ATTEMPTS = 2 inside tail_cap_s.
# Formula (per-fold under fold-by-fold execution):
#   challenger_tail_cap_s = max(
#       COLAB_MIN_TAIL_CAP_S,
#       COLAB_MARKET_BLOCKS_TIMEOUT_S
#       + CHALLENGER_ATTEMPTS * (n_tree_market * COLAB_TREE_MARKET_CHALLENGER_MAX_S
#                                + n_gpu_market * COLAB_GPU_MARKET_CHALLENGER_MAX_S),
#   )
# Full R33 30-model roster (7 tree + 1 GPU market challengers):
#   1800 + 2 * (7 * 600 + 1 * 600) = 11400s (190 min = 3.17h per fold).
COLAB_TREE_MARKET_CHALLENGER_MAX_S = 600.0
COLAB_GPU_MARKET_CHALLENGER_MAX_S = 600.0
COLAB_MARKET_BLOCKS_TIMEOUT_S = 1800.0
COLAB_MIN_TAIL_CAP_S = 3600.0


class ChallengerTailCapExceededError(RuntimeError):
    """Fail-closed error raised when a market challenger exceeds `challenger_tail_cap_s` (Card #1066 Item 3)."""


class MarketConditionerBlockUnavailableError(RuntimeError):
    """Fail-closed error raised on Colab fold-by-fold mode when market conditioner blocks fail to build (Card #1066)."""


def is_tail_cap_exceeded_outcome(outcome: object) -> bool:
    """Return True iff a market challenger outcome was cancelled due to `tail_cap` expiration."""
    if not isinstance(outcome, dict):
        return False
    reason = str(outcome.get("reason") or outcome.get("unsupported") or "").strip()
    return reason.startswith("market_challenger_budget_exceeded:") and reason.endswith(":tail_cap")


def compute_colab_challenger_tail_cap_s(n_tree_market: int, n_gpu_market: int) -> float:
    """Compute per-fold Colab `challenger_tail_cap_s` from post-Item-1 fold-by-fold market challenger counts."""
    if isinstance(n_tree_market, bool) or isinstance(n_gpu_market, bool):
        raise ValueError("challenger_counts_invalid")
    tree_n = int(n_tree_market)
    gpu_n = int(n_gpu_market)
    if tree_n < 0 or gpu_n < 0:
        raise ValueError("challenger_counts_invalid")
    if tree_n == 0 and gpu_n == 0:
        return float(COLAB_MIN_TAIL_CAP_S)
    per_fold_serial_s = (
        tree_n * COLAB_TREE_MARKET_CHALLENGER_MAX_S
        + gpu_n * COLAB_GPU_MARKET_CHALLENGER_MAX_S
    )
    return float(
        max(
            COLAB_MIN_TAIL_CAP_S,
            COLAB_MARKET_BLOCKS_TIMEOUT_S + CHALLENGER_ATTEMPTS * per_fold_serial_s,
        )
    )


def resolve_tail_cap_s(payload: dict | None = None) -> float:
    """Resolve challenger tail cap seconds from payload `challenger_tail_cap_s` or default `TAIL_CAP_S` (SPEC §4)."""
    if not isinstance(payload, dict) or payload.get("challenger_tail_cap_s") is None:
        return float(TAIL_CAP_S)
    raw = payload["challenger_tail_cap_s"]
    if isinstance(raw, bool):
        raise ValueError("challenger_tail_cap_s_invalid")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("challenger_tail_cap_s_invalid") from exc
    if not math.isfinite(val) or val <= 0.0:
        raise ValueError("challenger_tail_cap_s_invalid")
    return val
# L4 challenger inputs in flight once the champion is done (its 10 L4s are free); one before that.
TAIL_GPU_PARALLEL = 7
# Wei 11/2: a failed challenger call (exception, preemption, OOM, error result) is sent once more, inside the cap.
CHALLENGER_ATTEMPTS = 2
# Bound on a cancel RPC (modal sets no deadline on one): a hung control plane must not hold the cap open.
CANCEL_TIMEOUT_S = 60


class GpuGate:
    """Cohort-wide gate for market challengers (workspace limit 10 concurrent GPUs; the champion asks for 11).

    gpu_free: every window's champion GPU calls other than GATE_EXEMPT_GPU_FAMILIES are done.
    champion_done: set by the orchestrator once every window has returned, so the champion results are final.
    Before it one L4 challenger input is in flight at a time, after gpu_free and only while no TimeXer input
    waits for an L4 (`backlog` counts them); after it up to TAIL_GPU_PARALLEL. closed: TAIL_CAP_S after
    champion_done; every challenger still waiting or running is cancelled then. Per window is not enough: a
    challenger started after one window's GPU calls would still take an L4 from another window's queued fold."""

    def __init__(self, windows: int, *, backlog, tail_cap_s: float | None = None):
        import asyncio
        self.gpu_free, self.champion_done, self.closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        self._backlog = backlog
        self._tail_cap_s = None if tail_cap_s is None else float(tail_cap_s)
        self._left = windows
        self._tracked: set = set()
        self._tickets: list[tuple] = []
        self._started: set = set()
        self._inflight: set = set()
        self._turn = asyncio.Condition()
        self._watchers: list = [  # strong references: the loop keeps only weak ones to tasks
            asyncio.ensure_future(self._wake_on(self.gpu_free)), asyncio.ensure_future(self._wake_on(self.champion_done)),
            asyncio.ensure_future(self._close_tail())]
        self._settle(0)

    async def _wake_on(self, event) -> None:
        await event.wait()
        async with self._turn:
            self._turn.notify_all()

    async def _close_tail(self) -> None:
        import asyncio
        await self.champion_done.wait()
        cap = TAIL_CAP_S if self._tail_cap_s is None else self._tail_cap_s
        await asyncio.sleep(cap)
        self.closed.set()

    def _settle(self, done: int) -> None:
        self._left -= done
        if self._left <= 0:
            self.gpu_free.set()

    def track(self, window_id, gpu=()) -> None:
        """Once per window: its gated champion GPU futures (none: nothing pending)."""
        import asyncio
        if window_id in self._tracked:
            return
        self._tracked.add(window_id)

        async def _watch(futures: list) -> None:
            await asyncio.gather(*futures, return_exceptions=True)
            self._settle(1)
        self._watchers.append(asyncio.ensure_future(_watch(list(gpu))))

    def ticket(self, rank) -> int:
        """Run order of the L4 challengers: rank (arm, window) so whole arms finish first."""
        self._tickets.append((rank, len(self._tickets)))
        return len(self._tickets) - 1

    def _may_start(self, ticket: int) -> bool:
        if not self.gpu_free.is_set() and not self.champion_done.is_set():
            return False
        free = (TAIL_GPU_PARALLEL if self.champion_done.is_set() else 1) - len(self._inflight)
        return ticket in [i for _, i in sorted(self._tickets) if i not in self._started][:max(0, free)]

    async def admit(self, ticket: int) -> None:
        """Returns once this L4 challenger may spawn; the caller releases the ticket once its input settles."""
        async with self._turn:
            await self._turn.wait_for(lambda: self._may_start(ticket))
            self._started.add(ticket)
            self._inflight.add(ticket)
        await self.ready_to_spawn()

    async def ready_to_spawn(self) -> None:
        """Checked before every spawn (a resend too) while the champion runs."""
        if not self.champion_done.is_set():
            await _first(self.no_backlog(), self.champion_done.wait())

    async def release(self, ticket: int) -> None:
        async with self._turn:
            self._started.add(ticket)
            self._inflight.discard(ticket)
            self._turn.notify_all()

    def _close_watchers(self) -> None:
        """Cancel internal gate watcher tasks once all challengers using this gate have settled."""
        for watcher in self._watchers:
            if not watcher.done():
                watcher.cancel()
        self._watchers.clear()

    def cancel_watchers(self) -> None:
        """Public alias to clean up per-fold GpuGate watcher tasks after a fold finishes."""
        self._close_watchers()

    async def no_backlog(self) -> None:
        """Returns once no TimeXer input waits for an L4; a stats error counts as waiting (the challenger, never
        the champion, is held)."""
        import asyncio
        while True:
            try:
                if await self._backlog() == 0:
                    return
            except Exception as exc:  # noqa: BLE001
                print(f"[MarketChallenger] champion backlog unknown, not spawning: {type(exc).__name__}: {exc}")
            await asyncio.sleep(BACKLOG_POLL_S)


GPU_CHALLENGER_FUNCTIONS = {TABM_FUNCTION}
# Run order of the L4 challengers (Wei 11/1): mkt16 first. 11/9 (core4) on this code: the gate would open with
# the last champion TabM fold (02:39:41 UTC), 43 min before champion_done (03:22:37); one container runs the 21
# folds in ~26 min (11/24 measurement, real mkt16/mkt9/mkt0 blocks: 99 s cold, ~72 s warm, 1537 s), so they finish
# before the tail unless the first L4 takes over ~17 min to arrive (11/9: ~12.5 min; 11/24: 4.6 min). What is
# left runs in the tail, up to 7 at a time.
# mkt18 (X-DEC-HY, 12/2) runs last so it never delays the three existing arms. Since Wei 12/06 the only GPU
# challenger slot is tabm_mkt9 (LIFECYCLE_SLOTS); the order only ranks tickets.
GPU_ARM_ORDER = ("mkt16", "mkt9", "mkt0", "mkt18", "mkt16o", "mkt18o")


async def _first(*awaitables) -> None:
    import asyncio
    tasks = [asyncio.ensure_future(awaitable) for awaitable in awaitables]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            task.cancel()


async def _until(awaitable, closed, deadline):
    """(True, result) if `awaitable` finishes first; (False, None) at the deadline or once `closed` is set.

    Once `closed` is set the awaitable is not started at all, so no spawn RPC is sent after the cap."""
    import asyncio
    if closed is not None and closed.is_set():
        if asyncio.iscoroutine(awaitable):
            awaitable.close()
        elif asyncio.isfuture(awaitable):
            awaitable.cancel()
        return False, None
    loop = asyncio.get_running_loop()
    task = asyncio.ensure_future(awaitable)
    waiters = [asyncio.ensure_future(closed.wait())] if closed is not None else []
    try:
        done, _ = await asyncio.wait([task, *waiters], return_when=asyncio.FIRST_COMPLETED,
                                     timeout=None if deadline is None else max(0.0, deadline - loop.time()))
    finally:
        for waiter in waiters:
            waiter.cancel()
    if task in done:
        return True, task.result()
    task.cancel()
    return False, None


async def _cancel(call) -> None:
    import asyncio
    try:
        await asyncio.wait_for(call.cancel.aio(terminate_containers=True), CANCEL_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 - TimeoutError too: the challenger moves on; reported in the log.
        print(f"[MarketChallenger] cancel failed: {type(exc).__name__}: {exc}")


async def _call_once(trainer, payload: dict, closed, deadline):
    """(True, result) once the call settles, (False, stage) at the deadline or the cap; raises what the call raises.

    A spawn RPC still in flight at the deadline or the cap may already have reached Modal: its handle is awaited
    for up to CANCEL_TIMEOUT_S and that input cancelled (another CANCEL_TIMEOUT_S at most)."""
    import asyncio
    spawn = None

    async def _spawn():
        nonlocal spawn
        spawn = asyncio.ensure_future(trainer.spawn.aio(payload))
        return await asyncio.shield(spawn)
    ok, call = await _until(_spawn(), closed, deadline)
    if not ok:
        if spawn is not None:
            try:
                call = await asyncio.wait_for(asyncio.shield(spawn), CANCEL_TIMEOUT_S)
            except Exception as exc:  # noqa: BLE001 - TimeoutError too: no handle, nothing to cancel.
                spawn.cancel()
                print(f"[MarketChallenger] spawn at the cap left no handle: {type(exc).__name__}: {exc}")
            else:
                await _cancel(call)
        return False, "spawning"
    settled = False
    try:
        ok, result = await _until(call.get.aio(), closed, deadline)
        settled = ok
        return (True, result) if ok else (False, "running")
    finally:
        if not settled:  # also on CancelledError when the orchestrator loop shuts down
            await _cancel(call)


async def run_challenger(trainer, slot_payload: dict, blocks_task, *, budget_s: float | None = CHALLENGER_BUDGET_S,
                         gate: GpuGate | None = None, ticket: int | None = None) -> dict:
    """Wait for the shared block (and, with a ticket, for the gate to admit this L4 challenger), spawn, and
    cancel the remote input at the budget or once the gate closes (TAIL_CAP_S after the champion is done).
    A failed call is sent once more under the same ticket; the result carries the number of calls sent.

    A timed-out .remote() await only drops the local wait; modal 1.6.2 sends FunctionCallCancel
    from FunctionCall.cancel() alone, so a queued or running input would otherwise keep its container."""
    import asyncio
    from .oof_challengers import challenger_metric
    loop = asyncio.get_running_loop()
    deadline = None if budget_s is None else loop.time() + budget_s
    closed = gate.closed if gate is not None else None
    attempts = 0

    def _over(stage: str) -> dict:
        why = "tail_cap" if closed is not None and closed.is_set() else "budget"
        return {"unsupported": f"market_challenger_budget_exceeded:{stage}:{why}", "attempts": attempts}
    try:
        ok, blocks = await _until(asyncio.shield(blocks_task), closed, deadline)
        if not ok:
            return _over("blocks")
        conditioner, reason = conditioner_for_arm(slot_payload["market_conditioner_arm"], blocks)
        if reason:
            return {"unsupported": reason, "attempts": attempts}
        if ticket is not None and not (await _until(gate.admit(ticket), closed, deadline))[0]:
            return _over("waiting_for_gpu")
        payload = {**slot_payload, "market_conditioner": conditioner}
        while True:
            attempts += 1
            try:
                ok, result = await _call_once(trainer, payload, closed, deadline)
            except Exception as exc:  # noqa: BLE001 - a lost input (preemption, OOM): a failure like an error result
                ok, result = True, {"error": str(exc) or type(exc).__name__}
            if not ok:
                return _over(result)
            result = result if isinstance(result, dict) else {}
            if challenger_metric(result)["status"] == "ready" or attempts == CHALLENGER_ATTEMPTS:
                return {**result, "attempts": attempts}
            print(f"[MarketChallenger] {slot_payload.get('oof_model_alias')} w{slot_payload.get('window_id')} "
                  f"failed ({str(result.get('error'))[:200]}); sending it once more")
            if ticket is not None and not (await _until(gate.ready_to_spawn(), closed, deadline))[0]:
                return _over("waiting_for_gpu")
    finally:
        if ticket is not None:  # the next ticket starts only once this input has settled or been cancelled
            await gate.release(ticket)


def challenger_identity(payload: dict) -> dict:
    """Alias, arm and a version that never equals the fold's release version."""
    model, alias, arm = payload.get("challenger_model"), payload.get("oof_model_alias"), payload.get("market_conditioner_arm")
    from .alpha_model_roster import SUPPORTED_MODELS
    roster = {str(name).lower() for name in SUPPORTED_MODELS}
    if alias != oof_alias(str(model), str(arm)) or str(alias).lower() in roster:
        raise ValueError(f"market_conditioner_alias_invalid:{alias}")
    base = str(payload.get("output_model_version") or "")
    if not base or not payload.get("oof_challenger"):
        raise ValueError("market_conditioner_oof_fold_required")
    conditioner = payload.get("market_conditioner") or {}
    if conditioner.get("arm") != arm:
        raise ValueError("market_conditioner_payload_arm_mismatch")
    return {"model": model, "alias": alias, "arm": arm, "version": f"{base}-{alias.lower()}",
            "conditioner": conditioner}


def tree_request_fields(payload: dict, identity: dict) -> dict:
    from .formal_feature_contract import payload_semantic
    return dict(
        feature_semantic_version=payload_semantic(payload), batch_count=payload.get("batch_count", 5),
        models_filter=[identity["model"]], skip_feature_pool=True, feature_release_mode=RELEASE_MODE,
        train_start=payload["train_start"], train_end=payload["train_end"], test_start=payload["test_start"],
        test_end=payload["test_end"], gcs_prefix=str(payload.get("prep_gcs_prefix") or "universal").strip().rstrip("/"),
        window_id=payload["window_id"], skip_weekly_backup=True, generation_mode="purged_oof",
        cohort_id=payload.get("cohort_id"), fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
        output_model_version=identity["version"], fold_model_cpcv="outer_test_date_panel")


def tree_challenger_result(result: dict, identity: dict) -> dict:
    """Shape a one-model tree run into the single oof_artifact app.oof_challengers reads."""
    artifacts = [row for row in ((result.get("oos_artifact") or {}).get("individual_artifacts") or [])
                 if row.get("model_name") == identity["alias"]]
    metrics = (result.get("results") or {}).get(identity["model"]) or {}
    out = {"model": identity["alias"], "arm": identity["arm"], "version": identity["version"],
           "oos_ic": metrics.get("oos_ic"), "market_conditioner": result.get("market_conditioner")}
    if metrics.get("error") or len(artifacts) != 1:
        return {**out, "error": metrics.get("error") or "challenger_oof_artifact_missing"}
    return {**out, "oof_artifact": artifacts[0]}


def tabm_challenger_payload(payload: dict, identity: dict) -> dict:
    fields = {key: value for key, value in payload.items() if key != "market_conditioner"}
    return {**fields, "output_model_version": identity["version"], "version": identity["version"],
            "feature_release_mode": RELEASE_MODE, "generation_mode": "purged_oof"}


def tabm_challenger_result(result: dict, identity: dict) -> dict:
    artifact = result.get("oof_artifact") or {}
    out = {"model": identity["alias"], "arm": identity["arm"], "version": identity["version"],
           "oos_ic": result.get("oos_ic"), "market_conditioner": result.get("market_conditioner")}
    if result.get("error") or artifact.get("model_name") != identity["alias"]:
        return {**out, "error": result.get("error") or "challenger_oof_artifact_missing"}
    return {**out, "oof_artifact": artifact}
