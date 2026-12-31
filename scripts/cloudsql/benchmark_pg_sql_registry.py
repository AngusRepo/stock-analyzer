#!/usr/bin/env python3
"""Card #988 W2: Worker Bundle Size & Cold-Start Latency Benchmark (SPEC §3 #5).

Measures:
  1. Worker `worker/src/index.ts` bundled size BEFORE vs AFTER importing `pgSqlRegistry.ts`
     (raw bytes, minified JS bytes, gzipped bytes, delta).
  2. Standalone `worker/src/generated/pgSqlRegistry.ts` raw/minified/gzipped size and
     cold-start ESM import latency (N fresh Node/tsx runs, median & p95 ms vs baseline).
  3. Projected full 6-domain **2,500-statement** registry simulation (realistic statement lengths
     sampled from the live P0 registry across `core`, `market`, `learning`, `ops`, `paper`,
     `research`, `execution`):
       - Single-file mode: raw/minified/gzipped bytes + cold-start import latency.
       - Per-domain lazy-split mode (`--split-by-domain`): router size, per-domain chunk sizes,
         cold-start router import latency, and single-domain lazy-load latency.
       - Automatic 1 MiB threshold check.
"""
from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import tempfile
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_sql_registry as reg  # noqa: E402


def _gzip_len(data: bytes) -> int:
    return len(gzip.compress(data, compresslevel=9))


def _esbuild_bundle(
    esbuild_bin: Path,
    entry_file: Path,
    *,
    cwd: Path,
    splitting: bool = False,
    out_dir: Path | None = None,
) -> dict[str, Any]:
    if splitting:
        assert out_dir is not None
        out_dir.mkdir(parents=True, exist_ok=True)
        cmd = [
            str(esbuild_bin),
            str(entry_file),
            "--bundle",
            "--minify",
            "--format=esm",
            "--target=es2022",
            "--platform=neutral",
            "--main-fields=module,main",
            "--conditions=worker,browser",
            "--splitting",
            f"--outdir={out_dir}",
            "--external:node:*",
            "--external:cloudflare:*",
        ]
        proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, check=True)
        _ = proc
        files: dict[str, dict[str, int]] = {}
        total_raw = 0
        total_gz = 0
        for p in sorted(out_dir.glob("*.js")):
            b = p.read_bytes()
            gz = _gzip_len(b)
            files[p.name] = {"minified_bytes": len(b), "gzip_bytes": gz}
            total_raw += len(b)
            total_gz += gz
        return {"files": files, "total_minified_bytes": total_raw, "total_gzip_bytes": total_gz}

    cmd = [
        str(esbuild_bin),
        str(entry_file),
        "--bundle",
        "--minify",
        "--format=esm",
        "--target=es2022",
        "--platform=neutral",
        "--main-fields=module,main",
        "--conditions=worker,browser",
        "--external:node:*",
        "--external:cloudflare:*",
    ]
    proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, check=True)
    out = proc.stdout
    return {"minified_bytes": len(out), "gzip_bytes": _gzip_len(out)}


def _measure_cold_start_ms(
    node_bin: str,
    js_bundle: Path,
    *,
    runs: int = 12,
    extra_expr: str = "",
) -> dict[str, float]:
    """Measure fresh-process ESM module import latency (ms) excluding Node startup."""
    script = (
        "import { performance } from 'node:perf_hooks';\n"
        f"const target = {json.dumps(js_bundle.resolve().as_uri())};\n"
        "const t0 = performance.now();\n"
        "const mod = await import(target);\n"
        f"{extra_expr}\n"
        "const dt = performance.now() - t0;\n"
        "process.stdout.write(String(dt));\n"
    )
    samples: list[float] = []
    for _ in range(runs):
        proc = subprocess.run(
            [node_bin, "--input-type=module", "-e", script],
            capture_output=True,
            text=True,
            check=True,
        )
        samples.append(float(proc.stdout.strip()))
    samples.sort()
    p95_idx = min(len(samples) - 1, int(len(samples) * 0.95))
    return {
        "runs": runs,
        "min_ms": round(samples[0], 3),
        "median_ms": round(statistics.median(samples), 3),
        "p95_ms": round(samples[p95_idx], 3),
        "max_ms": round(samples[-1], 3),
    }


def _synthesize_2500_registry(base_result: reg.RegistryBuildResult, total_stmts: int = 2500) -> reg.RegistryBuildResult:
    """Synthesize a realistic 2,500-statement 6-domain registry matching real SQL inventory ratios."""
    # Proportional to real all_sql_inventory.json domain counts across 7 domains
    domain_shares = {
        "learning": 880,
        "ops": 575,
        "market": 445,
        "paper": 350,
        "core": 185,
        "research": 40,
        "execution": 25,
    }
    assert sum(domain_shares.values()) == 2500
    if total_stmts != 2500:
        scale = total_stmts / 2500.0
        domain_shares = {k: max(1, int(round(v * scale))) for k, v in domain_shares.items()}

    seed_static = base_result.static_entries
    seed_tpl = base_result.template_entries
    synth_static: list[dict[str, Any]] = []
    synth_tpl: list[dict[str, Any]] = []

    idx = 0
    for dom, count in domain_shares.items():
        tpl_count = max(1, count // 25)  # ~4% dynamic templates
        stat_count = count - tpl_count
        for i in range(stat_count):
            base = seed_static[(idx + i) % len(seed_static)]
            d1_sql = f"/* {dom}_s{i:04d} */ " + base["d1_sql"].replace("WHERE ", f"WHERE '{dom}_{i}' = '{dom}_{i}' AND ", 1)
            pg_sql = f"/* {dom}_s{i:04d} */ " + base["pg_sql"].replace("WHERE ", f"WHERE '{dom}_{i}' = '{dom}_{i}' AND ", 1)
            canon = reg.canonicalize_d1_sql(d1_sql)
            synth_static.append(
                {
                    "d1_sql": d1_sql,
                    "canonical_d1_sql": canon,
                    "d1_sha8": reg.sha8_of_canonical(canon),
                    "pg_sql": pg_sql,
                    "domain": dom,
                    "direction": base["direction"],
                    "expected_params": base["expected_params"],
                    "statement_ids": [f"{dom}.synth.static.{i}"],
                    "inventory_keys": [],
                    "source_files": [f"worker/src/lib/{dom}Synth.ts"],
                    **({"lock": base["lock"]} if base.get("lock") else {}),
                }
            )
        for j in range(tpl_count):
            base_t = seed_tpl[(idx + j) % len(seed_tpl)]
            pat = f"/* {dom}_t{j:03d} */ " + base_t["d1_pattern"]
            segs = [f"/* {dom}_t{j:03d} */ ", *base_t["pg_segments"]]
            synth_tpl.append(
                {
                    **base_t,
                    "template_id": f"{dom}:tpl:synth_{j:03d}",
                    "domain": dom,
                    "d1_pattern": pat,
                    "d1_sha8": reg.sha8_of_canonical(pat),
                    "pg_segments": segs,
                    "statement_ids": [f"{dom}.synth.tpl.{j}"],
                    "inventory_keys": [],
                    "source_files": [f"worker/src/lib/{dom}Synth.ts"],
                }
            )
        idx += count

    return reg.RegistryBuildResult(
        static_entries=synth_static,
        template_entries=synth_tpl,
        optional_where_templates=[],
        loaded_catalogs=["synthetic_2500_6domain_benchmark"],
        exempt_keys={},
        raw_pairs=[],
    )


def run_benchmark(repo_root: Path = REPO_ROOT, runs: int = 12) -> dict[str, Any]:
    worker_dir = repo_root / "worker"
    esbuild_bin = worker_dir / "node_modules" / ".bin" / "esbuild"
    node_bin = shutil.which("node")
    if not esbuild_bin.is_file():
        raise RuntimeError(f"esbuild_not_found:{esbuild_bin}")
    if not node_bin:
        raise RuntimeError("node_not_found")

    base_result = reg.build_registry(repo_root)
    reg_ts_path = worker_dir / "src" / "generated" / "pgSqlRegistry.ts"
    reg_ts_raw = reg_ts_path.read_bytes()

    with tempfile.TemporaryDirectory(prefix="sv_w2_bench_") as tmp_s:
        tmp = Path(tmp_s)

        # 1. Worker index.ts BEFORE vs AFTER importing pgSqlRegistry.ts
        before_worker = _esbuild_bundle(esbuild_bin, worker_dir / "src" / "index.ts", cwd=worker_dir)
        after_entry = tmp / "worker_with_registry.ts"
        after_entry.write_text(
            f"export {{ default, app }} from {json.dumps(str((worker_dir / 'src' / 'index.ts').resolve()))};\n"
            f"export {{ lookupPgSql, loadDomainRegistry, getRegistryMeta }} from {json.dumps(str(reg_ts_path.resolve()))};\n",
            encoding="utf-8",
        )
        after_worker = _esbuild_bundle(esbuild_bin, after_entry, cwd=worker_dir)

        # 2. Standalone current pgSqlRegistry.ts bundle + cold-start import latency
        empty_js = tmp / "empty.mjs"
        empty_js.write_text("export const ok = 1;\n", encoding="utf-8")
        reg_bundle_js = tmp / "pgSqlRegistry.bundle.mjs"
        proc = subprocess.run(
            [
                str(esbuild_bin),
                str(reg_ts_path),
                "--bundle",
                "--minify",
                "--format=esm",
                "--target=es2022",
                "--platform=neutral",
                f"--outfile={reg_bundle_js}",
            ],
            cwd=str(worker_dir),
            capture_output=True,
            text=True,
            check=True,
        )
        _ = proc
        reg_bundle_bytes = reg_bundle_js.read_bytes()

        baseline_cold = _measure_cold_start_ms(node_bin, empty_js, runs=runs)
        current_cold = _measure_cold_start_ms(
            node_bin,
            reg_bundle_js,
            runs=runs,
            extra_expr="const _m = mod.getRegistryMeta(); if (_m.staticCount < 1) throw new Error('bad');",
        )

        # 3. Synthetic 2,500-statement 6-domain simulation (Single-file vs Split-by-domain)
        synth_2500 = _synthesize_2500_registry(base_result, total_stmts=2500)
        synth_single_ts = reg.render_ts_single_file(synth_2500)
        synth_single_path = tmp / "synth2500_single.ts"
        synth_single_path.write_text(
            synth_single_ts.replace("from '../lib/dataDomainRegistry'", f"from {json.dumps(str((worker_dir / 'src' / 'lib' / 'dataDomainRegistry.ts').resolve()))}"),
            encoding="utf-8",
        )
        synth_single_js = tmp / "synth2500_single.bundle.mjs"
        subprocess.run(
            [
                str(esbuild_bin),
                str(synth_single_path),
                "--bundle",
                "--minify",
                "--format=esm",
                "--target=es2022",
                "--platform=neutral",
                f"--outfile={synth_single_js}",
            ],
            cwd=str(worker_dir),
            capture_output=True,
            text=True,
            check=True,
        )
        synth_single_bytes = synth_single_js.read_bytes()
        synth_single_cold = _measure_cold_start_ms(
            node_bin,
            synth_single_js,
            runs=runs,
            extra_expr="const _m = mod.getRegistryMeta(); if (_m.staticCount < 2000) throw new Error('bad');",
        )

        # Split-by-domain simulation
        split_src_dir = tmp / "split_src"
        split_src_dir.mkdir()
        split_files = reg.render_ts_split_files(synth_2500)
        for fname, content in split_files.items():
            patched = content.replace(
                "from '../lib/dataDomainRegistry'",
                f"from {json.dumps(str((worker_dir / 'src' / 'lib' / 'dataDomainRegistry.ts').resolve()))}",
            )
            (split_src_dir / fname).write_text(patched, encoding="utf-8")
        split_out_dir = tmp / "split_dist"
        split_bundle = _esbuild_bundle(
            esbuild_bin,
            split_src_dir / "pgSqlRegistry.ts",
            cwd=worker_dir,
            splitting=True,
            out_dir=split_out_dir,
        )
        split_router_js = split_out_dir / "pgSqlRegistry.js"
        split_router_cold = _measure_cold_start_ms(
            node_bin,
            split_router_js,
            runs=runs,
            extra_expr="const _m = mod.getRegistryMeta(); if (_m.mode !== 'split-by-domain') throw new Error('bad');",
        )
        split_lazy_exec_cold = _measure_cold_start_ms(
            node_bin,
            split_router_js,
            runs=runs,
            extra_expr="await mod.loadDomainRegistry('execution');",
        )
        split_lazy_learning_cold = _measure_cold_start_ms(
            node_bin,
            split_router_js,
            runs=runs,
            extra_expr="await mod.loadDomainRegistry('learning');",
        )

        return {
            "worker_index_bundle": {
                "before": before_worker,
                "after": after_worker,
                "delta_minified_bytes": after_worker["minified_bytes"] - before_worker["minified_bytes"],
                "delta_gzip_bytes": after_worker["gzip_bytes"] - before_worker["gzip_bytes"],
            },
            "current_registry_standalone": {
                "static_entries": len(base_result.static_entries),
                "template_entries": len(base_result.template_entries),
                "raw_ts_bytes": len(reg_ts_raw),
                "raw_ts_gzip_bytes": _gzip_len(reg_ts_raw),
                "minified_js_bytes": len(reg_bundle_bytes),
                "minified_js_gzip_bytes": _gzip_len(reg_bundle_bytes),
                "cold_start_baseline_ms": baseline_cold,
                "cold_start_import_ms": current_cold,
                "cold_start_delta_median_ms": round(
                    current_cold["median_ms"] - baseline_cold["median_ms"], 3
                ),
            },
            "projected_2500_6domain": {
                "total_entries": len(synth_2500.static_entries) + len(synth_2500.template_entries),
                "static_entries": len(synth_2500.static_entries),
                "template_entries": len(synth_2500.template_entries),
                "single_file": {
                    "raw_ts_bytes": len(synth_single_ts.encode("utf-8")),
                    "raw_ts_gzip_bytes": _gzip_len(synth_single_ts.encode("utf-8")),
                    "minified_js_bytes": len(synth_single_bytes),
                    "minified_js_gzip_bytes": _gzip_len(synth_single_bytes),
                    "exceeds_1mb_gzip_threshold": _gzip_len(synth_single_bytes) >= reg.DEFAULT_SPLIT_THRESHOLD_BYTES,
                    "cold_start_import_ms": synth_single_cold,
                    "cold_start_delta_median_ms": round(
                        synth_single_cold["median_ms"] - baseline_cold["median_ms"], 3
                    ),
                },
                "split_by_domain": {
                    "router_minified_bytes": split_bundle["files"]["pgSqlRegistry.js"]["minified_bytes"],
                    "router_gzip_bytes": split_bundle["files"]["pgSqlRegistry.js"]["gzip_bytes"],
                    "total_all_chunks_minified_bytes": split_bundle["total_minified_bytes"],
                    "total_all_chunks_gzip_bytes": split_bundle["total_gzip_bytes"],
                    "chunk_count": len(split_bundle["files"]),
                    "largest_chunk_gzip_bytes": max(v["gzip_bytes"] for v in split_bundle["files"].values()),
                    "cold_start_router_only_ms": split_router_cold,
                    "cold_start_lazy_execution_ms": split_lazy_exec_cold,
                    "cold_start_lazy_learning_ms": split_lazy_learning_cold,
                },
            },
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Benchmark pgSqlRegistry bundle size & cold-start latency")
    parser.add_argument("--runs", type=int, default=12)
    args = parser.parse_args(argv)
    report = run_benchmark(REPO_ROOT, runs=args.runs)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
