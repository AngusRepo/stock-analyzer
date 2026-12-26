#!/usr/bin/env python3
"""Read-only local replay for Card #649 (TimeXer & ALSTM serving calendar alignment).

Reads ONLY local files (downloaded daily Modal prediction requests and optional local
sealed price-capture parquets / ALSTM checkpoint). Zero network, zero GCS, zero writes
unless --json-out is explicitly passed.

Reports per trading day (e.g. last 10 trading days):
  - dropped_sessions count & dates (both TimeXer & ALSTM)
  - batch_unavailable count & reason (serving_calendar_session_missing / serving_calendar_reference_missing)
  - score_diff_stocks count (stocks whose window/calendar or score differs from old union behavior)
  - go_no_go verdict: GO iff dropped==0, batch_unavailable==0, score_diff_stocks==0 across all days.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np

ML_SERVICE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ML_SERVICE_ROOT.parent
ML_CONTROLLER_ROOT = REPO_ROOT / "ml-controller"
for _p in (ML_SERVICE_ROOT, ML_CONTROLLER_ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from app import alstm_family as alstm_fam  # noqa: E402
from app.sequence_training import (  # noqa: E402
    SERVING_CALENDAR_LOOKBACK_SESSIONS,
    canonical_session_calendar,
    dropped_window_sessions,
    validate_serving_calendar,
)

TIMEXER_SEQ_LEN = 168


def _load_json_file(path: Path) -> dict[str, Any]:
    raw = path.read_bytes()
    if path.suffix == ".gz" or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))


def load_market_sessions_from_capture_dir(capture_dir: Path, *, signal_date: str) -> list[str] | None:
    """Read full-market trading sessions <= signal_date from local close.parquet via
    `training_session_calendar.price_session_dates`, requiring a non-empty
    `official_calendar_sha256` in manifest.json (fail-closed: returns None if absent)."""
    from services.training_session_calendar import price_session_dates

    manifest_path = capture_dir / "manifest.json"
    close_path = capture_dir / "close.parquet"
    if not manifest_path.exists() or not close_path.exists():
        return None
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not str(manifest.get("official_calendar_sha256") or "").strip():
        return None
    raw = close_path.read_bytes()
    expected_close_sha = (manifest.get("checksums") or {}).get("close")
    if expected_close_sha and hashlib.sha256(raw).hexdigest() != expected_close_sha:
        raise ValueError("replay_price_capture_close_checksum_mismatch")
    sessions = [d for d in price_session_dates(raw) if d <= signal_date]
    return sessions or None


def _resolve_capture_dir(price_capture_root: Path | None, signal_date: str) -> Path | None:
    if price_capture_root is None:
        return None
    candidates = [
        price_capture_root / signal_date / "raw" / "daily_price_full_vintage",
        price_capture_root / signal_date / "daily_price_full_vintage",
        price_capture_root / signal_date,
        price_capture_root / "raw" / "daily_price_full_vintage",
        price_capture_root / "daily_price_full_vintage",
        price_capture_root,
    ]
    for candidate in candidates:
        if (candidate / "close.parquet").exists() and (candidate / "manifest.json").exists():
            return candidate
    return None


def _legacy_alstm_panel(payloads: list[dict], *, signal_date: str) -> tuple[np.ndarray, list[str], list[str]]:
    """Old union-calendar ALSTM panel builder (pre-Card #649) for exact old-vs-new comparison."""
    symbols: list[str] = []
    per_symbol: list[dict[str, dict]] = []
    sessions: set[str] = set()
    for payload in payloads:
        symbol = str(payload.get("symbol") or payload.get("stock_id") or "").strip()
        bars: dict[str, dict] = {}
        for row in payload.get("prices") or []:
            if not isinstance(row, dict):
                continue
            day = str(row.get("date") or "")[:10]
            if not day or day > signal_date:
                continue
            if any(name not in row for name in alstm_fam.CAPTURE_FIELDS):
                continue
            bars[day] = row
        symbols.append(symbol)
        per_symbol.append(bars)
        sessions.update(bars)
    calendar = sorted(sessions)
    day_index = {d: i for i, d in enumerate(calendar)}
    fields = {name: np.full((len(calendar), len(symbols)), np.nan, dtype=np.float64) for name in alstm_fam.CAPTURE_FIELDS}
    for j, bars in enumerate(per_symbol):
        for day, row in bars.items():
            i = day_index[day]
            for name in alstm_fam.CAPTURE_FIELDS:
                value = row.get(name)
                try:
                    fields[name][i, j] = float(value) if value is not None else np.nan
                except (TypeError, ValueError):
                    fields[name][i, j] = np.nan
    panel = alstm_fam.build_panel(fields) if calendar else np.full((len(symbols), alstm_fam.PAD, alstm_fam.N_FIELDS), np.nan, dtype=np.float32)
    return panel, calendar, symbols


def _load_alstm_checkpoint(path: Path | None):
    if path is None:
        return None, None
    from app import torch_safe_load

    blob = torch_safe_load.load_torch_checkpoint_safe(path, map_location="cpu")
    arch = blob.get("architecture") or {}
    model = alstm_fam.build_model({k: arch[k] for k in ("hidden_size", "num_layers", "dropout") if k in arch})
    model.load_state_dict(blob["state_dict"])
    model.eval()
    return model, blob["input_normalization"]


def _replay_alstm_day(
    payloads: list[dict],
    *,
    signal_date: str,
    expected_sessions: list[str] | None,
    alstm_model=None,
    alstm_norm: dict | None = None,
) -> dict[str, Any]:
    old_panel, old_calendar, symbols = _legacy_alstm_panel(payloads, signal_date=signal_date)
    new_panel, new_calendar, _, receipt = alstm_fam.serving_panel_from_payloads(payloads, signal_date=signal_date)
    cal_check = validate_serving_calendar(
        calendar=new_calendar,
        expected_sessions=expected_sessions,
        signal_date=signal_date,
        lookback_sessions=alstm_fam.SEQ_LEN,
    )
    batch_unavailable = 0 if cal_check["ok"] else 1
    old_ok = bool(old_calendar and old_calendar[-1] == signal_date)
    new_ok = bool(cal_check["ok"] and new_calendar and new_calendar[-1] == signal_date)

    diff_symbols: list[str] = []
    if old_ok != new_ok:
        old_pos = alstm_fam.PAD + len(old_calendar) - 1 if old_ok else -1
        for j, sym in enumerate(symbols):
            old_scorable = bool(old_ok and math.isfinite(float(old_panel[j, old_pos, 0])) and float(old_panel[j, old_pos, 0]) > 0)
            if old_scorable or new_ok:
                diff_symbols.append(sym)
    elif old_ok and new_ok:
        old_pos = alstm_fam.PAD + len(old_calendar) - 1
        new_pos = alstm_fam.PAD + len(new_calendar) - 1
        old_win = old_panel[:, old_pos - alstm_fam.SEQ_LEN + 1 : old_pos + 1, :]
        new_win = new_panel[:, new_pos - alstm_fam.SEQ_LEN + 1 : new_pos + 1, :]
        if alstm_model is not None and alstm_norm is not None:
            sym_idx = np.arange(len(symbols), dtype=np.int64)
            w_old = alstm_fam.Windows(old_panel, sym_idx, np.full(len(symbols), old_pos, dtype=np.int64))
            w_old.set_norm(alstm_norm["median"], alstm_norm["scale"])
            old_ok_mask = np.isfinite(old_panel[:, old_pos, 0]) & (old_panel[:, old_pos, 0] > 0)
            old_idx = np.flatnonzero(old_ok_mask)
            old_scores = dict(zip(old_idx.tolist(), alstm_fam.predict(alstm_model, w_old, old_idx).tolist()))
            new_results, _ = alstm_fam.predict_payloads(
                alstm_model, alstm_norm, payloads, signal_date=signal_date, expected_sessions=expected_sessions
            )
            for j, (sym, row) in enumerate(zip(symbols, new_results)):
                old_val = old_scores.get(j)
                new_val = row.get("raw_score") if row.get("available") else None
                if old_val != new_val:
                    diff_symbols.append(sym)
        else:
            for j, sym in enumerate(symbols):
                if not np.array_equal(old_win[j], new_win[j], equal_nan=True):
                    diff_symbols.append(sym)

    return {
        "calendar_sessions": len(new_calendar),
        "union_sessions": len(old_calendar),
        "dropped_sessions_count": len(receipt["dropped_sessions"]),
        "dropped_sessions": receipt["dropped_sessions"],
        "missing_sessions_count": len(cal_check["missing_sessions"]),
        "missing_sessions": cal_check["missing_sessions"],
        "batch_unavailable": batch_unavailable,
        "calendar_status": "ok" if cal_check["ok"] else cal_check["reason"],
        "score_diff_stocks": len(diff_symbols),
        "score_diff_sample": diff_symbols[:20],
        "n_symbols": len(symbols),
    }


def _replay_timexer_day(
    series_list: list[dict],
    *,
    signal_date: str,
    expected_sessions: list[str] | None,
) -> dict[str, Any]:
    histories: dict[str, list[str]] = {}
    for row in series_list:
        sym = str(row.get("symbol") or row.get("stock_id") or "").strip()
        dates = [str(d)[:10] for d in (row.get("dates") or []) if d and str(d)[:10] <= signal_date]
        if sym and dates:
            histories[sym] = dates
    union_calendar = sorted({d for dates in histories.values() for d in dates})
    canonical_calendar = canonical_session_calendar([{"dates": dates} for dates in histories.values()])
    dropped_sessions = dropped_window_sessions(
        union_calendar=union_calendar,
        canonical_calendar=canonical_calendar,
        window_sessions=TIMEXER_SEQ_LEN,
    )
    cal_check = validate_serving_calendar(
        calendar=canonical_calendar,
        expected_sessions=expected_sessions,
        signal_date=signal_date,
        lookback_sessions=SERVING_CALENDAR_LOOKBACK_SESSIONS,
    )
    batch_unavailable = 0 if cal_check["ok"] else 1
    canonical_set = set(canonical_calendar)
    non_canonical_symbols: list[str] = []
    calendar_shifted_symbols: list[str] = []
    for sym, dates in sorted(histories.items()):
        if len(dates) < TIMEXER_SEQ_LEN or dates[-1] != signal_date:
            continue
        window_dates = dates[-TIMEXER_SEQ_LEN:]
        if not all(d in canonical_set for d in window_dates):
            non_canonical_symbols.append(sym)
        elif dropped_sessions:
            w_start, w_end = window_dates[0], window_dates[-1]
            if any(w_start <= d <= w_end for d in dropped_sessions):
                calendar_shifted_symbols.append(sym)

    if batch_unavailable:
        scorable = [
            sym for sym, dates in sorted(histories.items())
            if len(dates) >= TIMEXER_SEQ_LEN and dates[-1] == signal_date
        ]
        diff_symbols = scorable
    else:
        diff_symbols = sorted(set(non_canonical_symbols) | set(calendar_shifted_symbols))

    return {
        "calendar_sessions": len(canonical_calendar),
        "union_sessions": len(union_calendar),
        "dropped_sessions_count": len(dropped_sessions),
        "dropped_sessions": dropped_sessions,
        "missing_sessions_count": len(cal_check["missing_sessions"]),
        "missing_sessions": cal_check["missing_sessions"],
        "batch_unavailable": batch_unavailable,
        "calendar_status": "ok" if cal_check["ok"] else cal_check["reason"],
        "non_canonical_window_stocks": len(non_canonical_symbols),
        "score_diff_stocks": len(diff_symbols),
        "score_diff_sample": diff_symbols[:20],
        "n_symbols": len(histories),
    }


def replay_request_file(
    path: Path,
    *,
    price_capture_root: Path | None = None,
    alstm_model=None,
    alstm_norm: dict | None = None,
) -> dict[str, Any]:
    req = _load_json_file(path)
    signal_date = str(req.get("run_date") or req.get("signal_date") or "")[:10]
    expected = req.get("expected_sessions")
    expected_source = "request"
    if expected is None:
        capture_dir = _resolve_capture_dir(price_capture_root, signal_date)
        if capture_dir is not None:
            expected = load_market_sessions_from_capture_dir(capture_dir, signal_date=signal_date)
            expected_source = (
                f"local_capture:{capture_dir}"
                if expected is not None
                else f"local_capture_unverified:{capture_dir}"
            )
        else:
            expected_source = "missing"
    payloads = req.get("payloads") or []
    timexer_series = (
        (req.get("sequence_model_series_by_model") or {}).get("TimeXer")
        or req.get("sequence_series")
        or []
    )
    alstm = _replay_alstm_day(
        payloads,
        signal_date=signal_date,
        expected_sessions=expected,
        alstm_model=alstm_model,
        alstm_norm=alstm_norm,
    )
    timexer = _replay_timexer_day(
        timexer_series,
        signal_date=signal_date,
        expected_sessions=expected,
    )
    return {
        "file": str(path),
        "signal_date": signal_date,
        "expected_sessions_source": expected_source,
        "expected_sessions_count": len(expected) if isinstance(expected, list) else 0,
        "ALSTM": alstm,
        "TimeXer": timexer,
    }


def replay_requests(
    request_paths: list[Path],
    *,
    price_capture_root: Path | None = None,
    alstm_checkpoint: Path | None = None,
) -> dict[str, Any]:
    alstm_model, alstm_norm = _load_alstm_checkpoint(alstm_checkpoint)
    days = [
        replay_request_file(
            path,
            price_capture_root=price_capture_root,
            alstm_model=alstm_model,
            alstm_norm=alstm_norm,
        )
        for path in sorted(request_paths)
    ]
    days.sort(key=lambda r: (r["signal_date"], r["file"]))
    totals = {}
    for model_name in ("ALSTM", "TimeXer"):
        counts = [d[model_name]["n_symbols"] for d in days]
        totals[model_name] = {
            "days": len(days),
            "min_n_symbols": min(counts) if counts else 0,
            "total_dropped_sessions": sum(d[model_name]["dropped_sessions_count"] for d in days),
            "total_missing_sessions": sum(d[model_name]["missing_sessions_count"] for d in days),
            "total_batch_unavailable": sum(d[model_name]["batch_unavailable"] for d in days),
            "total_score_diff_stocks": sum(d[model_name]["score_diff_stocks"] for d in days),
        }
    clean = bool(days) and all(
        totals[m]["total_dropped_sessions"] == 0
        and totals[m]["total_missing_sessions"] == 0
        and totals[m]["total_batch_unavailable"] == 0
        and totals[m]["total_score_diff_stocks"] == 0
        for m in ("ALSTM", "TimeXer")
    )
    return {
        "schema_version": "card-649-serving-calendar-replay-v1",
        "read_only": True,
        "days_replayed": len(days),
        "go_no_go": "GO" if clean else "HOLD_ASK_CLAUDE_WEI",
        "totals": totals,
        "days": days,
    }


def _collect_request_paths(inputs: list[str]) -> list[Path]:
    paths: list[Path] = []
    for raw in inputs:
        p = Path(raw)
        if p.is_dir():
            paths.extend(sorted(p.glob("*.json")))
            paths.extend(sorted(p.glob("*.json.gz")))
        elif p.exists():
            paths.append(p)
        else:
            raise FileNotFoundError(f"request input not found: {raw}")
    return sorted(set(paths))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only local replay for Card #649 (TimeXer & ALSTM serving calendar)."
    )
    parser.add_argument(
        "inputs",
        nargs="+",
        help="Local Modal prediction request .json/.json.gz files or directory containing them.",
    )
    parser.add_argument(
        "--price-capture-dir",
        type=Path,
        default=None,
        help="Optional local directory containing daily_price_full_vintage/{manifest.json,close.parquet} "
        "(either directly or under <signal_date>/...) for verified full-market expected_sessions on pre-#649 requests.",
    )
    parser.add_argument(
        "--alstm-checkpoint",
        type=Path,
        default=None,
        help="Optional local ALSTM .pt checkpoint to verify bit-exact score parity in addition to window parity.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write full JSON summary.",
    )
    args = parser.parse_args(argv)
    request_paths = _collect_request_paths(args.inputs)
    report = replay_requests(
        request_paths,
        price_capture_root=args.price_capture_dir,
        alstm_checkpoint=args.alstm_checkpoint,
    )
    print(f"Card #649 Replay ({report['days_replayed']} day(s)) -> {report['go_no_go']}")
    print("date       | model   | n_sym | dropped | missing | batch_unavail | score_diff | status")
    print("-----------+---------+-------+---------+---------+---------------+------------+-------")
    for day in report["days"]:
        for model_name in ("ALSTM", "TimeXer"):
            m = day[model_name]
            print(
                f"{day['signal_date']:10s} | {model_name:7s} | {m['n_symbols']:5d} | {m['dropped_sessions_count']:7d} | "
                f"{m['missing_sessions_count']:7d} | {m['batch_unavailable']:13d} | "
                f"{m['score_diff_stocks']:10d} | {m['calendar_status']}"
            )
    print("\nTotals:", json.dumps(report["totals"], sort_keys=True))
    if args.json_out is not None:
        args.json_out.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return 0 if report["go_no_go"] == "GO" else 2


if __name__ == "__main__":
    raise SystemExit(main())
