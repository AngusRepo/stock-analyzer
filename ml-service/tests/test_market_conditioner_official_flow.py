"""Card #747 / #801 PR-2a: official market foreign amount block (`official_flow`),
`mkt16o` / `mkt18o` contract arms, shared 5d/streak helper parity, and ExtraTrees_MKT16O/18O wiring."""
from __future__ import annotations

import hashlib
import io
import json
import math
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from app import market_conditioner as mc
from app.alpha_model_roster import (
    R33_CHALLENGER_BASE,
    R33_CHALLENGER_MODELS,
    R33_CHALLENGER_SLOTS,
    R33_MARKET_CHALLENGER_MODELS,
    R33_SLOT_ORDER,
    SERVABLE_MODELS,
)
from app.formal_feature_contract import FEATURES131
from app.model_validation_policy import MODEL_FAMILY_BY_NAME

LISTED_COL, OTC_COL = mc.OFFICIAL_FLOW_COLUMNS


def _trading_days(n: int, start: date = date(2026, 1, 2)) -> list[str]:
    days: list[str] = []
    cur = start
    while len(days) < n:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _parquet_bytes(rows: dict[str, list]) -> bytes:
    buf = io.BytesIO()
    pl.DataFrame(rows).write_parquet(buf)
    return buf.getvalue()


class _MemoryBucket:
    def __init__(self, blobs: dict[str, bytes]):
        self._blobs = dict(blobs)

    def blob(self, name: str):
        blobs = self._blobs

        class _Blob:
            def download_as_bytes(self):
                if name not in blobs:
                    raise FileNotFoundError(f"missing blob: {name}")
                return blobs[name]

            def download_as_text(self):
                return self.download_as_bytes().decode("utf-8")

        return _Blob()


def _official_fixture(
    days: list[str],
    *,
    listed: list[float | None] | None = None,
    otc: list[float | None] | None = None,
    capture_id: str = "cap-official-test",
    manifest_overrides: dict | None = None,
    parquet_columns: tuple[str, str] | None = None,
    raw_parquet_override: bytes | None = None,
    drop_days: set[str] | None = None,
    price_manifest_path: str = "captures/cap-official-test/raw/daily_price_full_vintage/manifest.json",
    tamper_price_sha: bool = False,
    tamper_breadth_sha: bool = False,
    breadth_capture_id: str | None = None,
    tamper_net_sha: bool = False,
    include_amount_sidecar: bool = True,
):
    n = len(days)
    if listed is None:
        listed = [float(((i % 7) - 3) * 1.25e9 + 5e8) for i in range(n)]
    if otc is None:
        otc = [float(((i % 5) - 2) * 3.0e8) for i in range(n)]
    kept_idx = [i for i, d in enumerate(days) if not drop_days or d not in drop_days]
    col0, col1 = parquet_columns or (LISTED_COL, OTC_COL)
    pq_bytes = raw_parquet_override if raw_parquet_override is not None else _parquet_bytes({
        "date": [days[i] for i in kept_idx],
        col0: [listed[i] for i in kept_idx],
        col1: [otc[i] for i in kept_idx],
    })
    net_sha = hashlib.sha256(pq_bytes).hexdigest()
    amount_manifest = {
        "schema_version": mc.OFFICIAL_FLOW_SCHEMA,
        "capture_id": capture_id,
        "start_date": days[0],
        "end_date": days[-1],
        "unit": mc.OFFICIAL_FLOW_UNIT,
        "columns": list(mc.OFFICIAL_FLOW_COLUMNS),
        "checksums": {"net_amount": ("0" * 64) if tamper_net_sha else net_sha},
    }
    if manifest_overrides:
        amount_manifest.update(manifest_overrides)
    amount_manifest_bytes = json.dumps(amount_manifest).encode("utf-8")
    price_manifest_bytes = json.dumps({"capture_id": capture_id}).encode("utf-8")
    breadth_bytes = json.dumps({
        "capture_id": breadth_capture_id or capture_id,
        "sources": [{"date": d, "sha256": "b" * 64} for d in days],
    }).encode("utf-8")

    price_root = price_manifest_path.rsplit("/", 1)[0]
    raw_root = price_manifest_path.removesuffix("daily_price_full_vintage/manifest.json").rstrip("/")
    amount_root = f"{raw_root}/{mc.OFFICIAL_FLOW_FOLDER}" if raw_root else mc.OFFICIAL_FLOW_FOLDER
    blobs = {
        price_manifest_path: price_manifest_bytes,
        f"{price_root}/training_breadth.json": breadth_bytes,
    }
    if include_amount_sidecar:
        blobs[f"{amount_root}/manifest.json"] = amount_manifest_bytes
        blobs[f"{amount_root}/net_amount.parquet"] = pq_bytes

    prep = {
        "price_capture": {
            "capture_id": capture_id,
            "capture_manifest_path": price_manifest_path,
            "capture_manifest_sha256": ("f" * 64) if tamper_price_sha else hashlib.sha256(price_manifest_bytes).hexdigest(),
        },
        "global_capture": {
            "breadth_manifest_sha256": ("e" * 64) if tamper_breadth_sha else hashlib.sha256(breadth_bytes).hexdigest(),
        },
    }
    return _MemoryBucket(blobs), prep, hashlib.sha256(amount_manifest_bytes).hexdigest(), net_sha


# --- T1: Contract & Arm Spec ---

def test_t1_contract_mkt16o_mkt18o_exact_counts_and_positions():
    contract = mc.load_contract()
    assert contract["formal_feature_names_sha256"] == "c5967f08a269cae3be76e29e370bf61fea21d3a84c2897d49ed333dc1499cc37"

    f_mkt16 = mc.arm_feature_names("mkt16")
    f_mkt16o = mc.arm_feature_names("mkt16o")
    f_mkt18 = mc.arm_feature_names("mkt18")
    f_mkt18o = mc.arm_feature_names("mkt18o")

    assert len(f_mkt16o) == 145
    assert len(f_mkt18o) == 147

    diff16 = [(i, a, b) for i, (a, b) in enumerate(zip(f_mkt16, f_mkt16o)) if a != b]
    diff18 = [(i, a, b) for i, (a, b) in enumerate(zip(f_mkt18, f_mkt18o)) if a != b]
    assert diff16 == [
        (143, "foreign_net_5d_market", "foreign_net_5d_market_official"),
        (144, "foreign_consecutive_sell", "foreign_consecutive_sell_official"),
    ]
    assert diff18 == diff16

    declared = {row["feature_id"]: row for row in contract["features"]}
    for fid in ("foreign_net_5d_market_official", "foreign_consecutive_sell_official"):
        row = declared[fid]
        assert row["status"] == "available"
        assert row["block"] == "official_flow"
        assert row["null_fill"] is None
        for key in ("source", "definition", "pit_rule", "universe", "worker_difference"):
            assert row.get(key)


# --- T2: Shared 5d/streak helper bit-for-bit parity on >=300d synthetic matrix ---

def _legacy_foreign_columns(days: list[str], close: np.ndarray, foreign: np.ndarray) -> dict[str, dict]:
    """Exact pre-PR-2a implementation of foreign_columns for parity verification."""
    prices, shares = np.asarray(close, dtype=float), np.asarray(foreign, dtype=float)
    traded = np.isfinite(prices) & (prices > 0)
    both = traded & np.isfinite(shares)
    daily = []
    for i in range(len(days)):
        coverage = both[i].sum() / traded[i].sum() if traded[i].sum() else 0.0
        daily.append(float(np.sum(np.where(both[i], shares[i] * prices[i], 0.0)) / 1e8)
                     if coverage >= mc.FOREIGN_MIN_COVERAGE else None)
    out = {}
    for i, day in enumerate(days):
        last = daily[max(0, i + 1 - mc.FOREIGN_SESSIONS):i + 1]
        if len(last) < mc.FOREIGN_SESSIONS or any(v is None for v in last):
            out[day] = {"foreign_net_5d_market": None, "foreign_consecutive_sell": None}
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
        out[day] = {"foreign_net_5d_market": float(sum(last)), "foreign_consecutive_sell": float(streak)}
    return out


def test_t2_shared_helper_bit_identical_on_320d_matrix():
    rng = np.random.default_rng(747)
    n_days, n_syms = 320, 120
    days = _trading_days(n_days)
    close = rng.uniform(10.0, 500.0, size=(n_days, n_syms))
    foreign = rng.normal(0.0, 2.0e6, size=(n_days, n_syms))
    # Inject low-coverage days (< 0.90), exact zero net days, and multi-day streaks
    foreign[40, :20] = np.nan
    foreign[100, :] = 0.0
    foreign[150:155, :] = -np.abs(foreign[150:155, :]) - 100.0
    foreign[200:205, :] = np.abs(foreign[200:205, :]) + 100.0

    got = mc.foreign_columns(days, close, foreign)
    expected = _legacy_foreign_columns(days, close, foreign)
    assert got == expected

    cols = ["foreign_net_5d_market", "foreign_consecutive_sell"]
    got_vals = {d: [got[d][c] for c in cols] for d in days}
    exp_vals = {d: [expected[d][c] for c in cols] for d in days}
    assert mc._block_sha(cols, got_vals) == mc._block_sha(cols, exp_vals)


# --- T3: Happy path + evidence + apply_block ---

def test_t3_build_official_flow_block_happy_path_and_evidence():
    days = _trading_days(30)
    bucket, prep, amount_manifest_sha, net_sha = _official_fixture(days)
    block = mc.build_official_flow_block(bucket, prep)

    assert block["schema_version"] == mc.BLOCK_SCHEMA
    assert block["source"] == "official_flow"
    assert block["columns"] == ["foreign_net_5d_market_official", "foreign_consecutive_sell_official"]
    assert block["capture_id"] == "cap-official-test"
    assert block["amount_manifest_sha256"] == amount_manifest_sha
    assert block["net_amount_sha256"] == net_sha
    assert block["breadth_manifest_sha256"] == prep["global_capture"]["breadth_manifest_sha256"]
    assert block["inputs"] == {
        "amount_manifest_sha256": amount_manifest_sha,
        "net_amount_sha256": net_sha,
        "breadth_manifest_sha256": prep["global_capture"]["breadth_manifest_sha256"],
    }
    # First 4 warmup days are None; remaining 26 days are finite
    for d in days[:4]:
        assert block["values"][d] == [None, None]
    for d in days[4:]:
        assert all(v is not None and math.isfinite(v) for v in block["values"][d])


def test_t3_streak_rules_match_worker_exactly():
    days = _trading_days(12)
    # Daily nets (in 100M TWD):
    # [0..4]: +1, -1, -2, -3, -4  -> day 4 streak = -4
    # day 5:  +2                  -> day 5 streak = +1 (latest buy -> 1)
    # day 6:   0                  -> day 6 streak = 0  (zero stops immediately)
    # day 7:  -1                  -> day 7 streak = -1 (zero at day 6 stops it)
    # day 8:  -2                  -> day 8 streak = -2
    # day 9:  -3                  -> day 9 streak = -3
    # day 10: -4                  -> day 10 streak = -4
    # day 11: -5                  -> day 11 streak = -5 (capped at 5d window)
    daily_100m = [1.0, -1.0, -2.0, -3.0, -4.0, 2.0, 0.0, -1.0, -2.0, -3.0, -4.0, -5.0]
    listed = [v * 1e8 for v in daily_100m]
    otc = [0.0 for _ in daily_100m]
    bucket, prep, _, _ = _official_fixture(days, listed=listed, otc=otc)
    block = mc.build_official_flow_block(bucket, prep)

    expected_streaks = {
        days[4]: -4.0,
        days[5]: 1.0,
        days[6]: 0.0,
        days[7]: -1.0,
        days[8]: -2.0,
        days[9]: -3.0,
        days[10]: -4.0,
        days[11]: -5.0,
    }
    for d, exp in expected_streaks.items():
        assert block["values"][d][1] == exp


# --- T3: Fail-closed rules (every item in SPEC §3.3) ---

@pytest.mark.parametrize("drop_section, drop_key, expected_msg", [
    ("price_capture", "capture_manifest_path", "market_conditioner_prep_field_missing:price_capture.capture_manifest_path"),
    ("price_capture", "capture_manifest_sha256", "market_conditioner_prep_field_missing:price_capture.capture_manifest_sha256"),
    ("price_capture", "capture_id", "market_conditioner_prep_field_missing:price_capture.capture_id"),
    ("global_capture", "breadth_manifest_sha256", "market_conditioner_prep_field_missing:global_capture.breadth_manifest_sha256"),
])
def test_t3_fail_closed_missing_prep_fields(drop_section, drop_key, expected_msg):
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days)
    prep[drop_section].pop(drop_key)
    with pytest.raises(ValueError, match=expected_msg):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_price_path_invalid():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, price_manifest_path="captures/cap/wrong_folder/manifest.json")
    with pytest.raises(ValueError, match="market_conditioner_official_flow_price_path_invalid"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_price_manifest_sha_mismatch():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, tamper_price_sha=True)
    with pytest.raises(ValueError, match="market_conditioner_price_manifest_mismatch"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_breadth_sha_and_capture_id():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, tamper_breadth_sha=True)
    with pytest.raises(ValueError, match="market_conditioner_breadth_manifest_mismatch"):
        mc.build_official_flow_block(bucket, prep)

    bucket2, prep2, _, _ = _official_fixture(days, breadth_capture_id="other-cap")
    with pytest.raises(ValueError, match="market_conditioner_breadth_identity_mismatch"):
        mc.build_official_flow_block(bucket2, prep2)


@pytest.mark.parametrize("override, match", [
    ({"schema_version": "wrong-schema-v0"}, "market_conditioner_official_flow_schema_mismatch"),
    ({"capture_id": "different-capture"}, "market_conditioner_official_flow_capture_id_mismatch"),
    ({"columns": [LISTED_COL, "上櫃外資及陸資合計"]}, "market_conditioner_official_flow_columns_mismatch"),
    ({"columns": [OTC_COL, LISTED_COL]}, "market_conditioner_official_flow_columns_mismatch"),
    ({"unit": "100M_TWD"}, "market_conditioner_official_flow_unit_mismatch"),
    ({"checksums": {}}, "market_conditioner_official_flow_checksum_missing"),
])
def test_t3_fail_closed_amount_manifest_checks(override, match):
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, manifest_overrides=override)
    with pytest.raises(ValueError, match=match):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_net_amount_sha_mismatch():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, tamper_net_sha=True)
    with pytest.raises(ValueError, match="market_conditioner_official_flow_checksum_mismatch"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_parquet_columns_mismatch():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, parquet_columns=(LISTED_COL, "上櫃外資自營商"))
    with pytest.raises(ValueError, match="market_conditioner_official_flow_parquet_columns_mismatch"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_duplicate_dates():
    days = _trading_days(20)
    dup_pq = _parquet_bytes({
        "date": [days[0], days[0], *days[1:]],
        LISTED_COL: [1e9] * (len(days) + 1),
        OTC_COL: [2e8] * (len(days) + 1),
    })
    bucket, prep, _, _ = _official_fixture(days, raw_parquet_override=dup_pq)
    with pytest.raises(ValueError, match="market_conditioner_official_flow_dates_invalid"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_fail_closed_non_finite_and_missing_day_never_zero():
    days = _trading_days(30)
    listed = [1.0e9 * (((i % 5) - 2) or 1) for i in range(30)]
    otc = [2.0e8 * ((i % 2) + 1) for i in range(30)]
    otc[10] = float("inf")
    bucket, prep, _, _ = _official_fixture(days, listed=listed, otc=otc, drop_days={days[18]})
    block = mc.build_official_flow_block(bucket, prep)

    # Inf on day 10 -> days 10..14 (5 days) must be None; missing day 18 -> days 18..22 (5 days) must be None
    # Total post-warmup None days = 10 (at boundary <= 10, passes!)
    for idx in (*range(10, 15), *range(18, 23)):
        assert block["values"][days[idx]] == [None, None]
    assert block["values"][days[9]][0] is not None
    assert block["values"][days[15]][0] is not None
    assert block["values"][days[17]][0] is not None
    assert block["values"][days[23]][0] is not None


def test_t3_fail_closed_null_days_exceeded_boundary():
    days = _trading_days(40)
    listed = [1.0e9 * ((i % 4) - 1.5) for i in range(40)]
    otc = [3.0e8 for _ in range(40)]
    # 3 isolated NaN days spaced >=5 apart -> 15 post-warmup None days > 10
    otc[8] = None
    otc[16] = None
    otc[24] = None
    bucket, prep, _, _ = _official_fixture(days, listed=listed, otc=otc)
    with pytest.raises(ValueError, match="market_conditioner_official_flow_null_days_exceeded:15"):
        mc.build_official_flow_block(bucket, prep)


@pytest.mark.parametrize("nan_offset", [-1, -4])
def test_t3_fail_closed_latest_day_missing(nan_offset):
    days = _trading_days(25)
    listed = [1.0e9 * ((i % 5) - 2) for i in range(25)]
    otc = [2.0e8 for _ in range(25)]
    otc[nan_offset] = None
    bucket, prep, _, _ = _official_fixture(days, listed=listed, otc=otc)
    with pytest.raises(ValueError, match=f"market_conditioner_official_flow_latest_missing:{days[-1]}"):
        mc.build_official_flow_block(bucket, prep)


def test_t3_missing_sidecar_only_disables_official_arms():
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days, include_amount_sidecar=False)
    blocks = {
        "history": {"schema_version": mc.BLOCK_SCHEMA, "columns": ["x"], "values": {d: [1.0] for d in days}, "block_sha256": "a"},
        "capture_extra": {"schema_version": mc.BLOCK_SCHEMA, "columns": ["y"], "values": {d: [1.0] for d in days}, "block_sha256": "b"},
        "us_credit": {"schema_version": mc.BLOCK_SCHEMA, "columns": ["z"], "values": {d: [1.0] for d in days}, "block_sha256": "c"},
        "official_flow": {"error": "FileNotFoundError:missing"},
    }
    for arm in ("mkt0", "mkt9", "mkt16", "mkt18"):
        cond, reason = mc.conditioner_for_arm(arm, blocks)
        assert cond is not None and reason is None
    for arm in ("mkt16o", "mkt18o"):
        cond, reason = mc.conditioner_for_arm(arm, blocks)
        assert cond is None and reason.startswith("market_conditioner_block_unavailable:official_flow:")
    # Verify actual build_official_flow_block fails on missing sidecar
    with pytest.raises(FileNotFoundError):
        mc.build_official_flow_block(bucket, prep)


# --- T4: Single NaN day -> exactly 5 post-warmup None days & max |Delta| <= 1e-9 ---

def test_t4_single_nan_day_exact_5_nulls_and_hand_calc_precision():
    days = _trading_days(40)
    listed = [float(((i * 17) % 19 - 9) * 1.111111e9) for i in range(40)]
    otc = [float(((i * 11) % 13 - 6) * 2.222222e8) for i in range(40)]
    nan_idx = 15  # mirrors 2023-03-20 single OTC vendor NaN
    otc[nan_idx] = None

    bucket, prep, _, _ = _official_fixture(days, listed=listed, otc=otc)
    block = mc.build_official_flow_block(bucket, prep)

    post_warmup = days[4:]
    null_days = [d for d in post_warmup if block["values"][d][0] is None]
    assert len(null_days) == 5
    assert null_days == days[nan_idx:nan_idx + 5]
    for d in null_days:
        assert block["values"][d] == [None, None]

    max_err = 0.0
    for i in range(4, len(days)):
        if nan_idx <= i < nan_idx + 5:
            continue
        expected_5d = sum((listed[j] + otc[j]) / 1e8 for j in range(i - 4, i + 1))
        actual_5d = block["values"][days[i]][0]
        assert actual_5d is not None
        max_err = max(max_err, abs(actual_5d - expected_5d))
    assert max_err <= 1e-9


# --- T5: Roster, LIFECYCLE_SLOTS, validation policy, and cross-service parity ---

def test_t5_et_mkt16o_mkt18o_roster_slots_and_mirror_parity():
    for alias, arm, slot in (
        ("ExtraTrees_MKT16O", "mkt16o", "et_mkt16o"),
        ("ExtraTrees_MKT18O", "mkt18o", "et_mkt18o"),
    ):
        assert arm in mc.ARMS
        assert alias in R33_MARKET_CHALLENGER_MODELS
        assert alias in R33_CHALLENGER_MODELS
        assert alias in R33_SLOT_ORDER
        assert alias in SERVABLE_MODELS
        assert R33_CHALLENGER_BASE[alias] == ("ExtraTrees", arm)
        assert R33_CHALLENGER_SLOTS[slot] == alias
        assert slot in mc.LIFECYCLE_SLOTS
        assert mc.LIFECYCLE_SLOTS[slot]["payload_config"] == {
            "market_conditioner_arm": arm,
            "challenger_model": "ExtraTrees",
            "oof_model_alias": alias,
        }
        assert MODEL_FAMILY_BY_NAME[alias] == "tree"

    # Both alpha_model_roster.py files must be byte-identical
    repo_root = Path(__file__).resolve().parents[2]
    ctl_roster = (repo_root / "ml-controller/services/alpha_model_roster.py").read_text(encoding="utf-8")
    svc_roster = (repo_root / "ml-service/app/alpha_model_roster.py").read_text(encoding="utf-8")
    assert ctl_roster == svc_roster

    # apply_block end-to-end with official_flow preserves NaN on warmup days
    days = _trading_days(20)
    bucket, prep, _, _ = _official_fixture(days)
    official_block = mc.build_official_flow_block(bucket, prep)
    declared = {row["feature_id"]: row for row in mc.load_contract()["features"]}
    hist_cols = [n for n, r in declared.items() if r.get("status") == "available" and r.get("block") == "history" and n not in FEATURES131]
    extra_cols = [n for n, r in declared.items() if r.get("status") == "available" and r.get("block") == "capture_extra"]
    credit_cols = [n for n, r in declared.items() if r.get("status") == "available" and r.get("block") == "us_credit"]
    blocks = {
        "history": mc.seal_block("history", hist_cols, {d: [float(i + j) for j in range(len(hist_cols))] for i, d in enumerate(days)}),
        "capture_extra": mc.seal_block("capture_extra", extra_cols, {d: [float(i + j) for j in range(len(extra_cols))] for i, d in enumerate(days)}),
        "us_credit": mc.seal_block("us_credit", credit_cols, {d: [float(i + j) for j in range(len(credit_cols))] for i, d in enumerate(days)}),
        "official_flow": official_block,
    }
    X = np.zeros((len(days), len(FEATURES131)), dtype=np.float32)
    for arm, exp_dim in (("mkt16o", 145), ("mkt18o", 147)):
        cond, reason = mc.conditioner_for_arm(arm, blocks)
        assert reason is None
        X_out, names_out, receipt = mc.apply_block(X, days, list(FEATURES131), cond)
        assert X_out.shape == (len(days), exp_dim)
        assert len(names_out) == exp_dim
        assert "official_flow" in receipt["block_sha256"]
        assert np.isnan(X_out[0, 143]) and np.isnan(X_out[0, 144])
        assert np.isfinite(X_out[-1, 143]) and np.isfinite(X_out[-1, 144])


def test_t3_precheck_missing_prep_field_is_data_fault_not_precheck_unavailable():
    """Without modifying market_conditioner_release.py, missing prep fields in build_official_flow_block
    must yield a clean data-fault code (never PrecheckUnavailable)."""
    from app import market_conditioner_release as release
    from tests.test_market_conditioner_release import _manifest

    days = _trading_days(20)
    prep, manifest_sha = _manifest(
        signal_date_min=days[0],
        signal_date_max=days[-1],
        dates=len(days),
        price_capture={
            "capture_id": "cap",
            "capture_manifest_path": "cap/daily_price_full_vintage/manifest.json",
            "capture_manifest_sha256": "a" * 64,
            "checksums": {"close": "b" * 64},
        },
        institutional_capture={
            "capture_id": "cap",
            "capture_manifest_path": "cap/chip_diversity_full_vintage/manifest.json",
            "checksums": {"foreign_net": "c" * 64},
        },
        # Intentionally omit global_capture.breadth_manifest_sha256
    )
    raw_manifest = json.dumps(prep).encode("utf-8")
    bucket = _MemoryBucket({"p/prep/manifest.json": raw_manifest})
    bucket.name = "fake-bucket-test"
    snapshot = {"manifest_path": "p/prep/manifest.json", "manifest_checksum": manifest_sha}
    receipt = release.market_challenger_block_precheck(
        bucket,
        snapshot,
        through=days[-1],
        aliases=["ExtraTrees_MKT16O", "ExtraTrees_MKT18O"],
        block_builders={
            **mc.BLOCK_BUILDERS,
            "history": lambda b, p: mc.seal_block(
                "history",
                [n for n, r in mc._declared().items() if r.get("status") == "available" and r.get("block") == "history" and n not in FEATURES131],
                {d: [float(i + j) for j in range(7)] for i, d in enumerate(days)},
            ),
            "capture_extra": lambda b, p: mc.seal_block(
                "capture_extra",
                [n for n, r in mc._declared().items() if r.get("status") == "available" and r.get("block") == "capture_extra"],
                {d: [float(i + j) for j in range(7)] for i, d in enumerate(days)},
            ),
        },
        sessions_fn=lambda b, p: days,
    )
    for alias in ("ExtraTrees_MKT16O", "ExtraTrees_MKT18O"):
        assert receipt["results"][alias] is not None
        assert "market_conditioner_prep_field_missing:global_capture.breadth_manifest_sha256" in receipt["results"][alias]

