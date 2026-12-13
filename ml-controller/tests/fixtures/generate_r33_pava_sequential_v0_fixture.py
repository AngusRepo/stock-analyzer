"""Generate the T4 golden legacy (`sequential_v0`) calibration payload fixture.

Generated on unmodified origin/main commit `d1276398` (before r33-pava-tie-aggregate)
so T4 proves `tie_rule="sequential_v0"` reproduces legacy sealed payloads bit-for-bit
even on an OOF table whose exact score ties trigger the sequential PAVA bug.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys

import numpy as np
import polars as pl

GENERATED_FROM_COMMIT = "d1276398"
MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")
DATES = [f"2026-07-{d:02d}" for d in range(1, 26)]  # 25 dates -> 20 OOF days (horizon=5)
SYMBOLS = [f"{3000 + i}" for i in range(12)]
POOL = {d: set(SYMBOLS) for d in DATES}
ROUND_TRIP_COST = 0.0018
INPUTS = {"cohort_id": "tie-bug-golden-v0", "manifest_checksum": "a" * 64}
FIXTURE_PATH = Path(__file__).with_name("r33_pava_sequential_v0_payload.json")


def build_tie_bug_oof() -> pl.DataFrame:
    """Deterministic OOF with discrete score tiers that trigger the sequential tie bug.

    Each day splits the 12 pool stocks into 3 identical rank tiers (4 stocks each) across all
    models, giving exact score ties across every day:
      - tier 0 (low score): positive excess (+0.02)
      - tier 1 (mid score): first half strongly negative (-0.05), second half strongly positive (+0.07)
        -> sequential PAVA merges tier 0 with the negative half of tier 1 before seeing the positive half;
        -> aggregate_v1 aggregates tier 1 first (net +0.01) so tier 0 and tier 1 split differently.
      - tier 2 (high score): +0.04
    """
    rows = []
    # Tier assignments per symbol index 0..11 (4 per tier -> exact average-rank ties)
    tier_raw = [0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 2.0]
    for i, day in enumerate(DATES[:-5]):
        # Slight day variation keeps hinge/crossfit well-conditioned while preserving exact score ties.
        shift = 0.001 * ((i % 3) - 1)
        targets = [
            0.020 + shift, 0.020 + shift, 0.020 + shift, 0.020 + shift,      # tier 0: mean +0.020
            -0.060 + shift, -0.060 + shift, 0.110 + shift, 0.110 + shift,    # tier 1: net +0.025 (first two drag below tier 0!)
            0.050 + shift, 0.050 + shift, 0.050 + shift, 0.050 + shift,      # tier 2: mean +0.050
        ]
        for model in MODELS:
            for j, symbol in enumerate(SYMBOLS):
                rows.append(dict(
                    prediction_date=day,
                    symbol=symbol,
                    model_name=model,
                    raw_score=float(tier_raw[j]),
                    target_return=float(targets[j]),
                    label_known_date=DATES[i + 5],
                    entry_limit_up=False,
                ))
    return pl.DataFrame(rows)


def main() -> None:
    ml_controller = str(Path(__file__).resolve().parents[2])
    if ml_controller not in sys.path:
        sys.path.insert(0, ml_controller)
    from services.r33_calibration_job import MIN_BLOCK_DAYS, fit_calibration

    oof = build_tie_bug_oof()
    payload = fit_calibration(
        oof=oof,
        pool_by_date=POOL,
        round_trip_cost=ROUND_TRIP_COST,
        min_block_weight=MIN_BLOCK_DAYS,
        models=MODELS,
        inputs=dict(INPUTS),
    )
    FIXTURE_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {FIXTURE_PATH} commit={GENERATED_FROM_COMMIT} checksum={payload['payload_checksum']} blocks={len(payload['blocks'])}")
    for b in payload["blocks"]:
        print(" ", b)


if __name__ == "__main__":
    main()
