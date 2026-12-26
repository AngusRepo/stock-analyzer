#!/usr/bin/env python3
"""E0 PIT walk-forward replay & Day-0 hysteresis seed generator for HMM v4 shadow (board#733).

Uses `ml-service/app/regime_v4.py` verbatim (same causal features, sticky diag HMM,
semantic mapping, forward-filtered posterior, and hysteresis as production shadow).
Reads ONLY local price files (never touches prod D1/KV/GCS/Modal).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Sequence

import numpy as np

ML_SERVICE_ROOT = Path(__file__).resolve().parents[1]
if str(ML_SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_SERVICE_ROOT))

from app.hmm_input_contract import (  # noqa: E402
    SHADOW_CANDIDATES,
    checksum,
    get_shadow_contract,
    shadow_contract_hash,
)
from app.regime_v4 import (  # noqa: E402
    REGIME_LABELS,
    WARMUP_SESSIONS,
    apply_hysteresis,
    features_v4,
    filter_posterior,
    fit_v4,
)


def run_pit_walk_forward_v4(
    dates: Sequence[str],
    closes: Sequence[float] | np.ndarray,
    candidate: str,
    *,
    start_idx: int = 560,
    refit_cadence: int = 21,
) -> dict[str, Any]:
    """Run strict causal expanding walk-forward PIT replay using `regime_v4` primitives."""
    contract = get_shadow_contract(candidate)
    feats = features_v4(closes, candidate)
    n = len(dates)
    if start_idx < WARMUP_SESSIONS + int(contract["min_sessions"]):
        raise ValueError(f"start_idx={start_idx} < warmup+min_sessions")

    raw_labels: list[str] = []
    eff_labels: list[str] = []
    surfaces: list[dict[str, float]] = []
    refit_flags: list[bool] = []
    pending_label: str | None = None
    confirm_count = 0

    fitted = None
    last_refit = -10**9

    for t in range(start_idx, n):
        is_refit = (fitted is None) or (t - last_refit >= refit_cadence)
        if is_refit:
            X_tr = feats[WARMUP_SESSIONS : t + 1]
            fitted = fit_v4(X_tr, contract)
            last_refit = t

        assert fitted is not None
        surf = filter_posterior(fitted, feats[WARMUP_SESSIONS : t + 1])
        raw_l = max(REGIME_LABELS, key=lambda label: surf[label])
        raw_labels.append(raw_l)
        surfaces.append(surf)
        refit_flags.append(is_refit)

        if not eff_labels:
            eff_labels.append(raw_l)
            pending_label = None
            confirm_count = 0
        else:
            step = apply_hysteresis(
                eff_labels[-1],
                [surf],
                contract,
                prev_pending_label=pending_label,
                prev_confirm_count=confirm_count,
            )
            eff_labels.append(step["effective_label"])
            pending_label = step["pending_label"]
            confirm_count = step["confirm_count"]

    return {
        "candidate": str(contract["candidate"]),
        "shadow_contract_version": str(contract["version"]),
        "shadow_contract_hash": shadow_contract_hash(candidate),
        "dates": list(dates[start_idx:]),
        "raw": raw_labels,
        "eff": eff_labels,
        "surfaces": surfaces,
        "refit_flags": refit_flags,
        "final_pending_label": pending_label,
        "final_confirm_count": confirm_count,
    }


def build_seed_payload(replay: dict[str, Any]) -> dict[str, Any]:
    """Construct verifiable E0 hysteresis seed JSON for the final replayed session."""
    body = {
        "schema_version": "hmm-shadow-v4-seed-v1",
        "candidate": replay["candidate"],
        "shadow_contract_version": replay["shadow_contract_version"],
        "shadow_contract_hash": replay["shadow_contract_hash"],
        "seed_date": replay["dates"][-1],
        "effective_label": replay["eff"][-1],
        "raw_label": replay["raw"][-1],
        "pending_label": replay["final_pending_label"],
        "confirm_count": int(replay["final_confirm_count"]),
        "pit_sessions": len(replay["dates"]),
        "source_implementation": "sa_repro_733_canonical",
    }
    return {**body, "seed_checksum": checksum(body)}


def main() -> int:
    ap = argparse.ArgumentParser(description="Generate HMM v4 shadow E0 hysteresis seed JSONs.")
    ap.add_argument("--prices-json", required=True, help="JSON list of {date, close} sorted ascending")
    ap.add_argument("--out-dir", required=True, help="Output directory for <candidate>/seed.json")
    ap.add_argument("--candidates", default=",".join(SHADOW_CANDIDATES))
    ap.add_argument("--refit-cadence", type=int, default=21)
    ap.add_argument("--start-idx", type=int, default=560)
    args = ap.parse_args()

    rows = json.loads(Path(args.prices_json).read_text(encoding="utf-8"))
    dates = [str(r["date"])[:10] for r in rows]
    closes = np.array([float(r["close"]) for r in rows], dtype=np.float64)
    out_dir = Path(args.out_dir)

    summary = {}
    for cand in [c.strip() for c in args.candidates.split(",") if c.strip()]:
        replay = run_pit_walk_forward_v4(
            dates,
            closes,
            cand,
            start_idx=args.start_idx,
            refit_cadence=args.refit_cadence,
        )
        seed = build_seed_payload(replay)
        dest = out_dir / cand / "seed.json"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(json.dumps(seed, indent=2, sort_keys=True), encoding="utf-8")
        summary[cand] = {
            "seed_date": seed["seed_date"],
            "effective_label": seed["effective_label"],
            "seed_checksum": seed["seed_checksum"],
            "path": str(dest),
        }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
