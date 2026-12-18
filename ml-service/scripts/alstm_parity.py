"""ALSTM production-code parity against the 2026-12-05 research fold OOF (read-only, local files only).

Runs app.alstm_training.train_alstm_universal (save=False) on the December cohort's sealed prep and
price capture copied under --work, with the research fold ranges (sealed manifest window), seed and
thread count, then compares the test scores with the research oof_alstm_w{fold}.npz row by row.

The research w6 run kept epoch 0 (best_epoch 0 of 21), so --n-epochs 1 reproduces it with the same
RNG consumption; pass --n-epochs 200 for the full early-stopped run.

  python scripts/alstm_parity.py --work <seqrank-batchb dir> --sealed <sealed manifest.json> --out <dir>
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", required=True, help="dir holding raw/<prep prefix>, raw/<capture>, oof_alstm_w*.npz")
    ap.add_argument("--sealed", required=True, help="sealed cohort manifest.json (fold ranges)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--fold", type=int, default=6)
    ap.add_argument("--n-epochs", type=int, default=1)
    ap.add_argument("--threads", type=int, default=5)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    work, out = Path(a.work), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    raw_root = work / "raw"
    manifests = glob.glob(str(raw_root / "universal/**/prep/manifest.json"), recursive=True)
    if len(manifests) != 1:
        raise SystemExit(f"expected one local prep manifest, found {len(manifests)}")
    prep_prefix = str(Path(manifests[0]).parent.parent.relative_to(raw_root))
    prep_manifest = json.loads(Path(manifests[0]).read_text())
    window = json.loads(Path(a.sealed).read_text())["windows"][a.fold]

    def read_bytes(path: str) -> bytes:
        return (raw_root / path).read_bytes()

    from app.alstm_training import train_alstm_universal
    payload = {
        "generation_mode": "purged_oof", "gcs_prefix": prep_prefix,
        "batch_count": len(prep_manifest["batch_rows"]),
        "feature_semantic_version": prep_manifest["feature_semantic_version"],
        "train_start": window["train_range"][0], "train_end": window["train_range"][1],
        "test_start": window["test_range"][0], "test_end": window["test_range"][1],
        "label_horizon_days": 5, "cohort_id": "parity", "fold_id": f"w{a.fold}",
        "seed": a.seed, "torch_threads": a.threads, "device": "cpu", "n_epochs": a.n_epochs,
    }
    t0 = time.time()
    result = train_alstm_universal(payload, read_bytes=read_bytes, save=False)
    from app.oof_npz_safe import load_oof_npz

    prod = result["oof"]
    ref = load_oof_npz(work / f"oof_alstm_w{a.fold}.npz", legacy=True)
    ref_meta = json.loads(str(ref["metadata"]))
    key = lambda d, s: np.char.add(np.char.add(np.asarray(d).astype(str), "|"), np.asarray(s).astype(str))
    prod_key, ref_key = key(prod["dates"], prod["symbols"]), key(ref["dates"], ref["symbols"])
    common, pi, ri = np.intersect1d(prod_key, ref_key, return_indices=True)
    p, r = prod["raw_scores"][pi], ref["raw_scores"][ri]
    from scipy.stats import spearmanr
    diff = np.abs(p - r)
    report = {
        "fold": a.fold, "n_epochs": a.n_epochs, "seed": a.seed, "threads": a.threads,
        "research": {"rows": int(len(ref_key)), "best_epoch": ref_meta.get("best_epoch"),
                     "epochs_run": ref_meta.get("epochs_run"), "best_valid_mse": ref_meta.get("best_valid_mse")},
        "prod": {"rows": int(len(prod_key)), "best_epoch": result["metrics"].get("best_epoch"),
                 "epochs_run": result["metrics"].get("epochs_run"),
                 "best_valid_mse": result["metrics"].get("best_valid_mse"),
                 "oos_ic_vs_rank": result["metrics"].get("oos_ic"),
                 "split": (result["metadata"].get("validation_split") or {}).get("early_stop_split")},
        "matched_rows": int(len(common)), "prod_only": int(len(prod_key) - len(common)),
        "research_only": int(len(ref_key) - len(common)),
        "row_order_identical": bool(len(prod_key) == len(ref_key) and (prod_key == ref_key).all()),
        "targets_max_abs_diff": float(np.max(np.abs(prod["targets"][pi] - ref["targets"][ri]))) if len(common) else None,
        "max_abs_diff": float(diff.max()) if len(common) else None,
        "mean_abs_diff": float(diff.mean()) if len(common) else None,
        "exact_equal_rows": int((diff == 0).sum()),
        "spearman": float(spearmanr(p, r)[0]) if len(common) > 2 else None,
        "pearson": float(np.corrcoef(p, r)[0, 1]) if len(common) > 2 else None,
        "elapsed_s": round(time.time() - t0, 1),
    }
    (out / f"alstm_parity_w{a.fold}_e{a.n_epochs}.json").write_text(json.dumps(report, indent=1))
    (out / f"alstm_parity_w{a.fold}_e{a.n_epochs}_log.jsonl").write_text(
        "\n".join(json.dumps(x) for x in result.get("log") or []))
    print(json.dumps(report, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
