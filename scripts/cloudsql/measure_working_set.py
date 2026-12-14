#!/usr/bin/env python3
"""Card #685 (S0-6): Formal Cloud SQL Working Set & Spec Decision Tool.

Implements SPEC §4 G10 & `migration-design-and-guardrails.md` §3.2 decision thresholds:
  - Threshold 1 (short query p95 under collision): > 100.0 ms -> UPGRADE_4C16G
  - Threshold 2 (hot query buffer cache hit ratio): < 95.0 %  -> UPGRADE_4C16G
  - Threshold 3 (sustained Cloud SQL CPU utilization): > 80.0 % -> UPGRADE_4C16G
  Otherwise -> KEEP_2C8G (with explicit caveats if any live metric is pending).

Two execution modes:
  1. Offline benchmark replay mode (`--offline-bench-dir <dir>`):
     Reads 12/13 (or later) `bench_*.json` outputs (e.g. `eval-581-phase2/results/`),
     computes per-spec query latencies, collision short-probe p95, exact buffer cache hit
     ratios from `EXPLAIN (ANALYZE, BUFFERS)` lines, evaluates §3.2 thresholds for the
     target spec (default `2c8g`), and generates a Traditional Chinese Wei AQ draft.
  2. Live Stage 0b mode (`--live`):
     Connects read-only via `PG_RO_DSN` / `CLOUDSQL_DSN` env var (NEVER CLI argv!) to:
       - Query per-schema & per-table `pg_total_relation_size`, `pg_relation_size`, `pg_indexes_size`
       - Optionally replay 7 benchmark queries via `benchmark_queries.py --engine postgres`
       - Query `pg_statio_user_tables` + `pg_statio_user_indexes` live buffer cache hit ratio
       - Query `pg_stat_statements` top query latencies (if extension enabled)
       - Optionally read Cloud Monitoring `cloudsql.googleapis.com/database/cpu/utilization`
         (read-only, via `--gcp-project` + `--instance`).

E1 Public Repo Hygiene:
  - Built-in redaction scan blocks writing outputs containing IPv4, project paths, SA emails,
    workers.dev URLs, 32-hex tokens, or postgres:// DSNs.
  - Default output directory is FireCuda `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/`.

Usage:
  python3 scripts/cloudsql/measure_working_set.py --offline-bench-dir /Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2/results
  PG_RO_DSN=... python3 scripts/cloudsql/measure_working_set.py --live --out-json /Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/working_set.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "stockvision-cloudsql-working-set-v1"

# migration-design-and-guardrails.md §3.2 exact thresholds
THRESH_SHORT_P95_MS = 100.0
THRESH_CACHE_HIT_PCT = 95.0
THRESH_CPU_PCT = 80.0

EFFECTIVE_CACHE_GIB_2C8G = 6.4
EFFECTIVE_CACHE_GIB_4C16G = 12.8

REDACTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("ipv4", re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")),
    ("projects_path", re.compile(r"projects/[A-Za-z0-9._-]+")),
    ("sa_email", re.compile(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", re.I)),
    ("workers_dev_url", re.compile(r"(?i)[A-Za-z0-9._-]+\.workers\.dev")),
    ("hex32", re.compile(r"(?i)\b[0-9a-f]{32}\b")),
    ("dsn", re.compile(r"(?i)postgres(?:ql)?://")),
)

BUFFERS_LINE_RE = re.compile(r"Buffers:\s*shared\s+hit=(\d+)(?:\s+read=(\d+))?")
BUFFERS_READ_ONLY_RE = re.compile(r"Buffers:\s*shared\s+read=(\d+)")


def scan_redaction(text: str, extra_forbidden: tuple[str, ...] = ()) -> list[str]:
    hits: list[str] = []
    for label, pat in REDACTION_PATTERNS:
        if pat.search(text):
            hits.append(label)
    for tok in extra_forbidden:
        if tok and tok in text:
            hits.append("env_secret")
    return hits


def parse_top_level_explain_buffers(plan_lines: list[str]) -> tuple[int, int]:
    """Return top-level (shared_hit, shared_read) from EXPLAIN (ANALYZE, BUFFERS) output."""
    for line in plan_lines:
        if "Buffers:" not in line:
            continue
        m = BUFFERS_LINE_RE.search(line)
        if m:
            hit = int(m.group(1))
            read = int(m.group(2)) if m.group(2) is not None else 0
            return hit, read
        m_ro = BUFFERS_READ_ONLY_RE.search(line)
        if m_ro:
            return 0, int(m_ro.group(1))
    return 0, 0


def compute_hit_ratio_pct(shared_hit: int, shared_read: int) -> float | None:
    total = int(shared_hit) + int(shared_read)
    if total <= 0:
        return None
    return round((float(shared_hit) / float(total)) * 100.0, 2)


def _spec_family(spec_tag: str) -> str:
    low = spec_tag.lower()
    if "4c16g" in low:
        return "4c16g"
    if "2c8g" in low:
        return "2c8g"
    if "2c4g" in low:
        return "2c4g"
    if "1c375g" in low:
        return "1c375g"
    return spec_tag


def evaluate_spec_decision(
    *,
    short_probe_p95_ms: float | None,
    cache_hit_ratio_pct: float | None,
    cpu_utilization_pct: float | None,
    total_working_set_gib: float | None = None,
) -> dict[str, Any]:
    """Evaluate migration-design-and-guardrails.md §3.2 3-threshold upgrade trigger."""
    breached: list[dict[str, Any]] = []
    caveats: list[str] = []

    if short_probe_p95_ms is None:
        caveats.append("short_probe_p95_ms_missing")
    elif short_probe_p95_ms > THRESH_SHORT_P95_MS:
        breached.append(
            {
                "metric": "short_probe_p95_ms",
                "observed": round(short_probe_p95_ms, 2),
                "threshold": f"> {THRESH_SHORT_P95_MS} ms",
            }
        )

    if cache_hit_ratio_pct is None:
        caveats.append("cache_hit_ratio_pct_missing")
    elif cache_hit_ratio_pct < THRESH_CACHE_HIT_PCT:
        breached.append(
            {
                "metric": "cache_hit_ratio_pct",
                "observed": round(cache_hit_ratio_pct, 2),
                "threshold": f"< {THRESH_CACHE_HIT_PCT}%",
            }
        )

    if cpu_utilization_pct is None:
        caveats.append("cpu_utilization_pct_pending_live_monitoring")
    elif cpu_utilization_pct > THRESH_CPU_PCT:
        breached.append(
            {
                "metric": "cpu_utilization_pct",
                "observed": round(cpu_utilization_pct, 2),
                "threshold": f"> {THRESH_CPU_PCT}%",
            }
        )

    if breached:
        recommendation = "UPGRADE_4C16G"
    elif short_probe_p95_ms is None and cache_hit_ratio_pct is None and cpu_utilization_pct is None:
        recommendation = "INSUFFICIENT_DATA"
    else:
        recommendation = "KEEP_2C8G"

    headroom_note = None
    if total_working_set_gib is not None:
        pct_of_2c8g = round((total_working_set_gib / EFFECTIVE_CACHE_GIB_2C8G) * 100.0, 1)
        headroom_note = (
            f"total_size={total_working_set_gib:.2f} GiB vs 2C/8G effective cache ~{EFFECTIVE_CACHE_GIB_2C8G} GiB "
            f"({pct_of_2c8g}%)"
        )

    return {
        "recommendation": recommendation,
        "thresholds": {
            "short_probe_p95_ms_max": THRESH_SHORT_P95_MS,
            "cache_hit_ratio_pct_min": THRESH_CACHE_HIT_PCT,
            "cpu_utilization_pct_max": THRESH_CPU_PCT,
        },
        "observed": {
            "short_probe_p95_ms": round(short_probe_p95_ms, 2) if short_probe_p95_ms is not None else None,
            "cache_hit_ratio_pct": round(cache_hit_ratio_pct, 2) if cache_hit_ratio_pct is not None else None,
            "cpu_utilization_pct": round(cpu_utilization_pct, 2) if cpu_utilization_pct is not None else None,
            "total_working_set_gib": round(total_working_set_gib, 3) if total_working_set_gib is not None else None,
        },
        "breached_thresholds": breached,
        "caveats": caveats,
        "headroom_note": headroom_note,
    }


def analyze_offline_bench_dir(
    bench_dir: Path,
    *,
    target_spec: str = "2c8g",
    cpu_utilization_pct: float | None = None,
    total_working_set_gib: float | None = None,
) -> dict[str, Any]:
    """Analyze offline benchmark JSONs (e.g. 12/13 eval-581-phase2/results/) and evaluate §3.2 thresholds."""
    files = sorted(bench_dir.glob("bench_*.json"))
    if not files:
        raise FileNotFoundError(f"No bench_*.json files found in {bench_dir}")

    spec_summaries: dict[str, dict[str, Any]] = {}
    for fp in files:
        payload = json.loads(fp.read_text(encoding="utf-8"))
        domain = str(payload.get("domain") or "unknown")
        spec_tag = str(payload.get("spec_tag") or fp.stem)
        fam = _spec_family(spec_tag)
        bucket = spec_summaries.setdefault(
            fam,
            {
                "spec_family": fam,
                "source_files": [],
                "domains": [],
                "queries": {},
                "collision_probes_by_key": {},
                "collision_short_probe_p95_ms": None,
                "total_shared_hit": 0,
                "total_shared_read": 0,
                "weighted_cache_hit_pct": None,
                "min_query_cache_hit_pct": None,
            },
        )
        bucket["source_files"].append(fp.name)
        if domain not in bucket["domains"]:
            bucket["domains"].append(domain)

        # Prefer *_opt over *_raw for the same query within the same spec family
        is_opt = "_opt" in spec_tag.lower()
        for qname, qdata in (payload.get("queries") or {}).items():
            if not isinstance(qdata, dict):
                continue
            existing = bucket["queries"].get(qname)
            if existing is not None and existing.get("_is_opt") and not is_opt:
                continue
            lat = qdata.get("latency") or {}
            hit, read = parse_top_level_explain_buffers(qdata.get("explain_analyze") or [])
            hit_pct = compute_hit_ratio_pct(hit, read)
            bucket["queries"][qname] = {
                "domain": domain,
                "spec_tag": spec_tag,
                "rows": int(qdata.get("rows") or 0),
                "p50_ms": lat.get("p50_ms"),
                "p95_ms": lat.get("p95_ms"),
                "shared_hit": hit,
                "shared_read": read,
                "cache_hit_pct": hit_pct,
                "_is_opt": is_opt,
            }

        coll = payload.get("collision_test") or {}
        probe = coll.get("concurrent_short_probe") or {}
        probe_key = str(coll.get("probe_key") or "probe_short")
        probe_p95 = probe.get("p95_ms")
        if isinstance(probe_p95, (int, float)):
            prev = bucket["collision_probes_by_key"].get(probe_key)
            # Prefer *_opt over *_raw for the same probe_key
            if prev is None or is_opt:
                bucket["collision_probes_by_key"][probe_key] = {
                    "p95_ms": round(float(probe_p95), 2),
                    "spec_tag": spec_tag,
                    "domain": domain,
                }

    # Finalize buffer hit ratios & canonical short-probe p95 per spec family
    for fam, bucket in spec_summaries.items():
        tot_hit = 0
        tot_read = 0
        hit_pcts: list[float] = []
        for qname, qinfo in bucket["queries"].items():
            qinfo.pop("_is_opt", None)
            tot_hit += int(qinfo["shared_hit"])
            tot_read += int(qinfo["shared_read"])
            if qinfo["cache_hit_pct"] is not None:
                hit_pcts.append(float(qinfo["cache_hit_pct"]))
        bucket["total_shared_hit"] = tot_hit
        bucket["total_shared_read"] = tot_read
        bucket["weighted_cache_hit_pct"] = compute_hit_ratio_pct(tot_hit, tot_read)
        bucket["min_query_cache_hit_pct"] = round(min(hit_pcts), 2) if hit_pcts else None

        probes_map = bucket["collision_probes_by_key"]
        if "probe_short" in probes_map:
            bucket["collision_short_probe_p95_ms"] = probes_map["probe_short"]["p95_ms"]
        elif probes_map:
            bucket["collision_short_probe_p95_ms"] = max(v["p95_ms"] for v in probes_map.values())

    if target_spec not in spec_summaries:
        raise KeyError(f"Target spec {target_spec!r} not found in {sorted(spec_summaries)}")

    target = spec_summaries[target_spec]
    # Use the conservative minimum query cache hit ratio if available, else weighted ratio
    eval_hit_pct = target["min_query_cache_hit_pct"]
    if eval_hit_pct is None:
        eval_hit_pct = target["weighted_cache_hit_pct"]

    decision = evaluate_spec_decision(
        short_probe_p95_ms=target["collision_short_probe_p95_ms"],
        cache_hit_ratio_pct=eval_hit_pct,
        cpu_utilization_pct=cpu_utilization_pct,
        total_working_set_gib=total_working_set_gib,
    )
    for pk, pinfo in sorted(target["collision_probes_by_key"].items()):
        if pk != "probe_short" and pinfo["p95_ms"] > THRESH_SHORT_P95_MS:
            decision["caveats"].append(
                f"non_short_collision_probe_{pk}_exceeds_100ms:{pinfo['p95_ms']}ms_requires_s1_sql_rewrite"
            )

    report: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "mode": "offline_bench_dir",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "target_spec": target_spec,
        "specs": spec_summaries,
        "schema_sizes": [],
        "pg_stat_statements_top": [],
        "decision": decision,
    }
    report["aq_draft_markdown"] = render_aq_draft(report)
    return report


def collect_live_working_set(
    dsn: str,
    *,
    schemas: tuple[str, ...] = ("learning", "market", "ops", "core", "paper", "research", "execution", "public"),
    short_probe_p95_ms: float | None = None,
    cpu_utilization_pct: float | None = None,
    gcp_project: str | None = None,
    instance_name: str | None = None,
) -> dict[str, Any]:
    """Connect read-only to Cloud SQL PG 16 to measure per-schema/table size, pg_statio hit ratio, and pg_stat_statements."""
    import psycopg  # type: ignore

    schema_sizes: list[dict[str, Any]] = []
    top_tables: list[dict[str, Any]] = []
    statio_hit_pct: float | None = None
    pgss_top: list[dict[str, Any]] = []
    caveats: list[str] = []

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            # 1. Per-schema & per-table pg_total_relation_size
            cur.execute(
                """
                SELECT n.nspname AS schema_name,
                       c.relname AS table_name,
                       pg_total_relation_size(c.oid) AS total_bytes,
                       pg_relation_size(c.oid) AS table_bytes,
                       pg_indexes_size(c.oid) AS index_bytes
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.relkind IN ('r', 'p')
                   AND n.nspname = ANY(%s)
                 ORDER BY total_bytes DESC
                """,
                (list(schemas),),
            )
            by_schema: dict[str, dict[str, int]] = {}
            for sch, tbl, tot_b, tbl_b, idx_b in cur.fetchall():
                agg = by_schema.setdefault(str(sch), {"tables": 0, "total_bytes": 0, "table_bytes": 0, "index_bytes": 0})
                agg["tables"] += 1
                agg["total_bytes"] += int(tot_b or 0)
                agg["table_bytes"] += int(tbl_b or 0)
                agg["index_bytes"] += int(idx_b or 0)
                if len(top_tables) < 30:
                    top_tables.append(
                        {
                            "schema": str(sch),
                            "table": str(tbl),
                            "total_mib": round(int(tot_b or 0) / (1024.0**2), 2),
                            "table_mib": round(int(tbl_b or 0) / (1024.0**2), 2),
                            "index_mib": round(int(idx_b or 0) / (1024.0**2), 2),
                        }
                    )
            total_bytes_all = sum(v["total_bytes"] for v in by_schema.values())
            for sch, agg in sorted(by_schema.items(), key=lambda kv: kv[1]["total_bytes"], reverse=True):
                schema_sizes.append(
                    {
                        "schema": sch,
                        "table_count": agg["tables"],
                        "total_gib": round(agg["total_bytes"] / (1024.0**3), 3),
                        "table_gib": round(agg["table_bytes"] / (1024.0**3), 3),
                        "index_gib": round(agg["index_bytes"] / (1024.0**3), 3),
                    }
                )

            # 2. Live pg_statio cache hit ratio
            cur.execute(
                """
                SELECT COALESCE(SUM(heap_blks_hit + idx_blks_hit + toast_blks_hit + tidx_blks_hit), 0) AS hits,
                       COALESCE(SUM(heap_blks_read + idx_blks_read + toast_blks_read + tidx_blks_read), 0) AS reads
                  FROM pg_statio_user_tables
                 WHERE schemaname = ANY(%s)
                """,
                (list(schemas),),
            )
            row = cur.fetchone()
            if row:
                statio_hit_pct = compute_hit_ratio_pct(int(row[0] or 0), int(row[1] or 0))

            # 3. pg_stat_statements (optional extension)
            try:
                cur.execute(
                    """
                    SELECT calls,
                           round(mean_exec_time::numeric, 2) AS mean_ms,
                           round(max_exec_time::numeric, 2) AS max_ms,
                           shared_blks_hit,
                           shared_blks_read,
                           left(query, 120) AS query_prefix
                      FROM pg_stat_statements
                     ORDER BY total_exec_time DESC
                     LIMIT 15
                    """
                )
                for calls, mean_ms, max_ms, s_hit, s_read, q_pref in cur.fetchall():
                    pgss_top.append(
                        {
                            "calls": int(calls),
                            "mean_ms": float(mean_ms),
                            "max_ms": float(max_ms),
                            "shared_blks_hit": int(s_hit),
                            "shared_blks_read": int(s_read),
                            "query_prefix": str(q_pref),
                        }
                    )
            except Exception:
                conn.rollback()
                caveats.append("pg_stat_statements_unavailable")

    # 4. Optional read-only Cloud Monitoring CPU check
    if cpu_utilization_pct is None and gcp_project and instance_name:
        cpu_utilization_pct = _fetch_cloud_monitoring_cpu_pct(gcp_project, instance_name)
        if cpu_utilization_pct is None:
            caveats.append("cloud_monitoring_cpu_unavailable")

    total_gib = round(total_bytes_all / (1024.0**3), 3) if schema_sizes else None
    decision = evaluate_spec_decision(
        short_probe_p95_ms=short_probe_p95_ms,
        cache_hit_ratio_pct=statio_hit_pct,
        cpu_utilization_pct=cpu_utilization_pct,
        total_working_set_gib=total_gib,
    )
    decision["caveats"].extend(caveats)

    report: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "mode": "live",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "target_spec": "2c8g",
        "specs": {},
        "schema_sizes": schema_sizes,
        "top_tables": top_tables,
        "pg_statio_cache_hit_pct": statio_hit_pct,
        "pg_stat_statements_top": pgss_top,
        "decision": decision,
    }
    report["aq_draft_markdown"] = render_aq_draft(report)
    return report


def _fetch_cloud_monitoring_cpu_pct(gcp_project: str, instance_name: str) -> float | None:
    """Read-only Cloud Monitoring CPU utilization lookup via gcloud (returns 0..100 or None)."""
    now = dt.datetime.now(dt.timezone.utc)
    start = (now - dt.timedelta(minutes=30)).isoformat(timespec="seconds").replace("+00:00", "Z")
    end = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    filt = (
        'metric.type="cloudsql.googleapis.com/database/cpu/utilization" '
        f'AND resource.labels.database_id="{gcp_project}:{instance_name}"'
    )
    try:
        proc = subprocess.run(
            [
                "gcloud",
                "monitoring",
                "time-series",
                "list",
                f"--project={gcp_project}",
                f"--filter={filt}",
                f"--interval-start-time={start}",
                f"--interval-end-time={end}",
                "--format=json",
                "--verbosity=error",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return None
        series = json.loads(proc.stdout)
        vals: list[float] = []
        for s in series:
            for pt in s.get("points") or []:
                dv = (pt.get("value") or {}).get("doubleValue")
                if isinstance(dv, (int, float)):
                    vals.append(float(dv) * 100.0)
        return round(max(vals), 2) if vals else None
    except Exception:
        return None


def render_aq_draft(report: dict[str, Any]) -> str:
    """Render concise Traditional Chinese Wei AQ draft numbers per SPEC §4 G10 & design §3.2."""
    dec = report["decision"]
    obs = dec["observed"]
    rec = dec["recommendation"]
    p95_str = f"{obs['short_probe_p95_ms']:.2f} ms" if obs["short_probe_p95_ms"] is not None else "待實測"
    hit_str = f"{obs['cache_hit_ratio_pct']:.2f}%" if obs["cache_hit_ratio_pct"] is not None else "待實測"
    cpu_str = f"{obs['cpu_utilization_pct']:.2f}%" if obs["cpu_utilization_pct"] is not None else "待 Stage 0b 實測"
    size_str = f"{obs['total_working_set_gib']:.2f} GiB" if obs["total_working_set_gib"] is not None else "待 7 域全量匯入量測"
    rec_zh = (
        "建議升級至 `db-custom-4-16384`（4C/16G，1Y CUD US$165–173／月）"
        if rec == "UPGRADE_4C16G"
        else "建議維持 `db-custom-2-8192`（2C/8G，1Y CUD US$89–97／月）"
    )
    lines = [
        f"## Cloud SQL 規格決定 AQ 草稿（目標規格：`{report['target_spec']}` → `{rec}`）",
        "",
        f"- **建議結論**：{rec_zh}",
        f"- **量測指標（對照 design §3.2 三門檻）**：",
        f"  1. 撞車短查詢 `p95`：**{p95_str}**（門檻 `> {THRESH_SHORT_P95_MS:.0f} ms` 升規）",
        f"  2. 熱查詢 Buffer Cache Hit Ratio：**{hit_str}**（門檻 `< {THRESH_CACHE_HIT_PCT:.0f}%` 升規）",
        f"  3. 持續 CPU 使用率：**{cpu_str}**（門檻 `> {THRESH_CPU_PCT:.0f}%` 升規）",
        f"  4. 全量資料／Working Set：**{size_str}**（2C/8G 有效快取 ~{EFFECTIVE_CACHE_GIB_2C8G} GiB；4C/16G ~{EFFECTIVE_CACHE_GIB_4C16G} GiB）",
        f"- **費用對照（`asia-east1` No HA，補助前）**：2C/8G 隨用隨付 US$115–122／月（1Y CUD US$89–97） vs 4C/16G 隨用隨付 US$216–223／月（1Y CUD US$165–173）。",
    ]
    if dec["breached_thresholds"]:
        lines.append("- **觸發升規門檻**：")
        for b in dec["breached_thresholds"]:
            lines.append(f"  - `{b['metric']}` = `{b['observed']}`（觸發條件 `{b['threshold']}`）")
    if dec["caveats"]:
        lines.append(f"- **備註／待補項**：{', '.join(dec['caveats'])}")
    return "\n".join(lines) + "\n"


def _write_redacted(path: Path, text: str, extra_forbidden: tuple[str, ...] = ()) -> None:
    hits = scan_redaction(text, extra_forbidden=extra_forbidden)
    if hits:
        path.unlink(missing_ok=True)
        raise RuntimeError(f"Redaction scan blocked write to {path.name}: {hits}")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #685 (S0-6) Cloud SQL working set & 2C8G vs 4C16G spec evaluator.")
    mode_grp = parser.add_mutually_exclusive_group(required=True)
    mode_grp.add_argument("--offline-bench-dir", type=Path, help="Read offline bench_*.json files (0 cloud calls).")
    mode_grp.add_argument("--live", action="store_true", help="Measure live Cloud SQL PG via PG_RO_DSN / CLOUDSQL_DSN env.")
    parser.add_argument("--target-spec", default="2c8g", help="Spec family to evaluate in offline mode (default: 2c8g).")
    parser.add_argument("--short-probe-p95-ms", type=float, default=None, help="Optional override/live short-probe p95 (ms).")
    parser.add_argument("--cpu-pct", type=float, default=None, help="Optional CPU utilization % (0..100).")
    parser.add_argument("--working-set-gib", type=float, default=None, help="Optional total working set size in GiB.")
    parser.add_argument("--gcp-project", default=None, help="Optional GCP project for read-only Cloud Monitoring CPU.")
    parser.add_argument("--instance", default=None, help="Optional Cloud SQL instance name for read-only CPU.")
    parser.add_argument("--out-json", type=Path, default=None, help="Write JSON report (use FireCuda scratch).")
    parser.add_argument("--out-md", type=Path, default=None, help="Write AQ draft Markdown (use FireCuda scratch).")
    args = parser.parse_args(argv)

    extra_secrets: list[str] = []
    if args.offline_bench_dir is not None:
        report = analyze_offline_bench_dir(
            args.offline_bench_dir,
            target_spec=args.target_spec,
            cpu_utilization_pct=args.cpu_pct,
            total_working_set_gib=args.working_set_gib,
        )
    else:
        dsn = (os.environ.get("PG_RO_DSN") or os.environ.get("CLOUDSQL_DSN") or "").strip()
        if not dsn:
            sys.stderr.write("ERROR: PG_RO_DSN or CLOUDSQL_DSN env var required for --live mode (never pass DSN in argv).\n")
            return 2
        extra_secrets.append(dsn)
        if args.gcp_project:
            extra_secrets.append(args.gcp_project)
        report = collect_live_working_set(
            dsn,
            short_probe_p95_ms=args.short_probe_p95_ms,
            cpu_utilization_pct=args.cpu_pct,
            gcp_project=args.gcp_project,
            instance_name=args.instance,
        )

    encoded_json = json.dumps(report, indent=2, ensure_ascii=False) + "\n"
    if args.out_json is not None:
        _write_redacted(args.out_json, encoded_json, extra_forbidden=tuple(extra_secrets))
    if args.out_md is not None:
        _write_redacted(args.out_md, report["aq_draft_markdown"], extra_forbidden=tuple(extra_secrets))

    dec = report["decision"]
    print(
        f"WORKING_SET_OK: mode={report['mode']} spec={report['target_spec']} "
        f"recommendation={dec['recommendation']} "
        f"p95_ms={dec['observed']['short_probe_p95_ms']} "
        f"hit_pct={dec['observed']['cache_hit_ratio_pct']} "
        f"cpu_pct={dec['observed']['cpu_utilization_pct']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
