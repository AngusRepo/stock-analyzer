#!/usr/bin/env python3
"""Card #685 (S0-6): Formal Cloud SQL Working Set & Spec Decision Tool (r2).

Implements SPEC §4 G10 & `migration-design-and-guardrails.md` §3.2 decision thresholds:
  - Threshold 1 (short query p95 under collision): > 100.0 ms -> UPGRADE_4C16G
  - Threshold 2 (hot query buffer cache hit ratio): < 95.0 %  -> UPGRADE_4C16G
  - Threshold 3 (sustained Cloud SQL CPU utilization): > 80.0 % -> UPGRADE_4C16G
  - Fail-closed missing-metric rule (F5):
      * If ANY threshold is breached -> UPGRADE_4C16G.
      * If ANY of the 3 metrics is missing -> NEVER recommend KEEP_2C8G!
        Returns PENDING_<METRIC> (or INSUFFICIENT_DATA if all 3 missing) and AQ draft
        explicitly states 「資料不足，暫不建議定案」.
      * ONLY when all 3 metrics are measured and pass -> KEEP_2C8G.

Two execution modes:
  1. Offline benchmark replay mode (`--offline-bench-dir <dir>`):
     Reads `bench_*.json` outputs, computes per-spec query latencies, collision
     short-probe p95, exact buffer cache hit ratios from `EXPLAIN (ANALYZE, BUFFERS)`,
     and evaluates §3.2 thresholds (requires `--cpu-pct` for a KEEP_2C8G verdict).
  2. Live Stage 0b mode (`--live`):
     Connects read-only via Secret Manager (`--use-secret-manager`), stdin JSON
     (`--conn-stdin`), or env (`PG_RO_DSN` / `CLOUDSQL_DSN`) — NEVER CLI argv — to:
       - Query per-schema & per-table `pg_total_relation_size`, `pg_relation_size`, `pg_indexes_size`
       - Snapshot `pg_statio_user_tables` + `pg_statio_user_indexes` BEFORE & AFTER replaying
         benchmark queries (via `--benchmark-script` or consuming `--bench-json`), computing
         hot-query hit ratio strictly from the post-replay delta (never polluted by bulk import!)
       - Query `pg_stat_statements` top query latencies (when extension is enabled)
       - Query Cloud Monitoring API v3 REST (`monitoring.googleapis.com/v3/projects/{project}/timeSeries`)
         with an in-memory bearer token (never CLI argv) or accept `--cpu-pct` + `--cpu-source`.

E1 Public Repo Hygiene:
  - Built-in redaction scan blocks writing outputs containing IPv4, project paths, SA emails,
    workers.dev URLs, 32-hex tokens, or postgres:// DSNs.
  - All database connection/query exceptions are sanitized before printing (0 IP/password leaks).

Usage:
  python3 scripts/cloudsql/measure_working_set.py --offline-bench-dir <results_dir> --cpu-pct 35.0 --cpu-source cloud_monitoring
  python3 scripts/cloudsql/measure_working_set.py --live --use-secret-manager --instance stockvision-pg-formal --bench-json <bench.json> --out-json <scratch>/working_set.json
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

SCHEMA_VERSION = "stockvision-cloudsql-working-set-v3"

# migration-design-and-guardrails.md §3.2 exact thresholds
THRESH_SHORT_P95_MS = 100.0
THRESH_CACHE_HIT_PCT = 95.0
THRESH_CPU_PCT = 80.0
THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN = 3

REQUIRED_BENCH_DOMAINS: tuple[str, ...] = ("learning", "market")
DEFAULT_MAX_BENCH_AGE_MINUTES = 60

EFFECTIVE_CACHE_GIB_2C8G = 6.4
EFFECTIVE_CACHE_GIB_4C16G = 12.8
SCHEMA_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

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


def sanitize_error_text(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Mask IPs, DSNs, project paths, SA emails, and explicit secrets from error strings (F4b)."""
    out = re.sub(r"postgres(?:ql)?://[^\s'\"]+", "<redacted>", text or "", flags=re.I)
    out = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b", "<redacted>", out)
    out = re.sub(r"projects/[A-Za-z0-9._-]+", "<redacted>", out)
    out = re.sub(r"[A-Za-z0-9._-]+@[A-Za-z0-9._-]+\.iam\.gserviceaccount\.com", "<redacted>", out, flags=re.I)
    for secret in extra_secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out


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


def _parse_utc_iso(raw: str | dt.datetime) -> dt.datetime:
    """Parse an ISO-8601 timestamp (Z or offset) into a timezone-aware UTC datetime."""
    if isinstance(raw, dt.datetime):
        if raw.tzinfo is None:
            return raw.replace(tzinfo=dt.timezone.utc)
        return raw.astimezone(dt.timezone.utc)
    text = str(raw or "").strip()
    if not text:
        raise ValueError("Empty UTC timestamp")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def _format_utc_iso(ts: dt.datetime) -> str:
    return _parse_utc_iso(ts).isoformat(timespec="seconds").replace("+00:00", "Z")


def summarize_cpu_points(
    points: list[tuple[dt.datetime, float]],
    *,
    window_start: dt.datetime | None = None,
    window_end: dt.datetime | None = None,
) -> dict[str, Any]:
    """Summarize 1-minute CPU points strictly within [window_start, window_end] for sustained >80% evaluation (N2)."""
    w_start = _parse_utc_iso(window_start) if window_start is not None else None
    w_end = _parse_utc_iso(window_end) if window_end is not None else None

    filtered: list[tuple[dt.datetime, float]] = []
    for raw_ts, val in points:
        ts = _parse_utc_iso(raw_ts)
        if w_start is not None and ts < w_start:
            continue
        if w_end is not None and ts > w_end:
            continue
        filtered.append((ts, float(val)))

    filtered.sort(key=lambda item: item[0])
    if not filtered:
        return {
            "point_count": 0,
            "cpu_avg_pct": None,
            "cpu_sustained_consecutive_max": 0,
            "cpu_max_pct": None,
            "sustained_breach": False,
            "window_start_utc": _format_utc_iso(w_start) if w_start is not None else None,
            "window_end_utc": _format_utc_iso(w_end) if w_end is not None else None,
            "aggregation_method": f"average > {THRESH_CPU_PCT:.0f}% or >= {THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN} consecutive 1m points > {THRESH_CPU_PCT:.0f}%",
        }

    vals = [v for _, v in filtered]
    avg_pct = round(sum(vals) / float(len(vals)), 2)
    max_pct = round(max(vals), 2)
    cur_run = 0
    max_run = 0
    for v in vals:
        if v > THRESH_CPU_PCT:
            cur_run += 1
            if cur_run > max_run:
                max_run = cur_run
        else:
            cur_run = 0

    return {
        "point_count": len(vals),
        "cpu_avg_pct": avg_pct,
        "cpu_sustained_consecutive_max": max_run,
        "cpu_max_pct": max_pct,
        "sustained_breach": bool(avg_pct > THRESH_CPU_PCT or max_run >= THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN),
        "window_start_utc": _format_utc_iso(w_start or filtered[0][0]),
        "window_end_utc": _format_utc_iso(w_end or filtered[-1][0]),
        "aggregation_method": f"average > {THRESH_CPU_PCT:.0f}% or >= {THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN} consecutive 1m points > {THRESH_CPU_PCT:.0f}%",
    }


def evaluate_spec_decision(
    *,
    short_probe_p95_ms: float | None,
    cache_hit_ratio_pct: float | None,
    cpu_utilization_pct: float | None,
    total_working_set_gib: float | None = None,
    cpu_sustained_consecutive_max: int | None = None,
    cpu_max_pct: float | None = None,
    cpu_window_start_utc: str | None = None,
    cpu_window_end_utc: str | None = None,
    missing_bench_domains: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Evaluate migration-design-and-guardrails.md §3.2 3-threshold upgrade trigger (fail-closed on missing data)."""
    breached: list[dict[str, Any]] = []
    caveats: list[str] = []
    missing_tags: list[str] = []

    if missing_bench_domains:
        caveats.append(f"missing_required_bench_domains:{','.join(missing_bench_domains)}")
        missing_tags.append("BENCH_DOMAINS")

    if short_probe_p95_ms is None:
        caveats.append("short_probe_p95_ms_missing")
        missing_tags.append("P95")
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
        missing_tags.append("CACHE_HIT")
    elif cache_hit_ratio_pct < THRESH_CACHE_HIT_PCT:
        breached.append(
            {
                "metric": "cache_hit_ratio_pct",
                "observed": round(cache_hit_ratio_pct, 2),
                "threshold": f"< {THRESH_CACHE_HIT_PCT}%",
            }
        )

    if cpu_utilization_pct is None and cpu_sustained_consecutive_max is None:
        caveats.append("cpu_utilization_pct_pending_live_monitoring")
        missing_tags.append("CPU")
    else:
        avg_breach = cpu_utilization_pct is not None and cpu_utilization_pct > THRESH_CPU_PCT
        consec_breach = (
            cpu_sustained_consecutive_max is not None
            and cpu_sustained_consecutive_max >= THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN
        )
        if avg_breach or consec_breach:
            breached.append(
                {
                    "metric": "cpu_utilization_pct",
                    "observed": round(cpu_utilization_pct, 2) if cpu_utilization_pct is not None else None,
                    "sustained_consecutive_min": cpu_sustained_consecutive_max,
                    "cpu_max_pct_ref": round(cpu_max_pct, 2) if cpu_max_pct is not None else None,
                    "threshold": f"avg > {THRESH_CPU_PCT}% or >= {THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN} consecutive 1m points > {THRESH_CPU_PCT}%",
                }
            )

    # F5(e) & N1 Fail-closed decision: NEVER recommend KEEP_2C8G when ANY required metric/domain is missing!
    core_missing = [t for t in missing_tags if t in ("P95", "CACHE_HIT", "CPU")]
    if breached:
        recommendation = "UPGRADE_4C16G"
    elif len(core_missing) == 3:
        recommendation = "INSUFFICIENT_DATA"
    elif missing_tags:
        recommendation = "PENDING_" + "_AND_".join(missing_tags)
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
        "missing_metrics": missing_tags,
        "thresholds": {
            "short_probe_p95_ms_max": THRESH_SHORT_P95_MS,
            "cache_hit_ratio_pct_min": THRESH_CACHE_HIT_PCT,
            "cpu_utilization_pct_max": THRESH_CPU_PCT,
            "cpu_sustained_consecutive_min": THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN,
        },
        "observed": {
            "short_probe_p95_ms": round(short_probe_p95_ms, 2) if short_probe_p95_ms is not None else None,
            "cache_hit_ratio_pct": round(cache_hit_ratio_pct, 2) if cache_hit_ratio_pct is not None else None,
            "cpu_utilization_pct": round(cpu_utilization_pct, 2) if cpu_utilization_pct is not None else None,
            "cpu_avg_pct": round(cpu_utilization_pct, 2) if cpu_utilization_pct is not None else None,
            "cpu_sustained_consecutive_max": cpu_sustained_consecutive_max,
            "cpu_max_pct_ref": round(cpu_max_pct, 2) if cpu_max_pct is not None else None,
            "cpu_window_start_utc": cpu_window_start_utc,
            "cpu_window_end_utc": cpu_window_end_utc,
            "total_working_set_gib": round(total_working_set_gib, 3) if total_working_set_gib is not None else None,
        },
        "breached_thresholds": breached,
        "caveats": caveats,
        "headroom_note": headroom_note,
    }


def extract_metrics_from_bench_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Extract collision short-probe p95, per-query latencies, and EXPLAIN buffer hit ratio from a bench JSON."""
    queries_out: dict[str, dict[str, Any]] = {}
    tot_hit = 0
    tot_read = 0
    hit_pcts: list[float] = []
    for qname, qdata in (payload.get("queries") or {}).items():
        if not isinstance(qdata, dict):
            continue
        lat = qdata.get("latency") or {}
        hit, read = parse_top_level_explain_buffers(qdata.get("explain_analyze") or [])
        hit_pct = compute_hit_ratio_pct(hit, read)
        tot_hit += hit
        tot_read += read
        if hit_pct is not None:
            hit_pcts.append(hit_pct)
        queries_out[qname] = {
            "rows": int(qdata.get("rows") or 0),
            "p50_ms": lat.get("p50_ms"),
            "p95_ms": lat.get("p95_ms"),
            "shared_hit": hit,
            "shared_read": read,
            "cache_hit_pct": hit_pct,
        }

    coll = payload.get("collision_test") or {}
    probe = coll.get("concurrent_short_probe") or {}
    probe_key = str(coll.get("probe_key") or "probe_short")
    short_p95 = probe.get("p95_ms")
    short_p95_f = round(float(short_p95), 2) if isinstance(short_p95, (int, float)) else None

    min_hit = round(min(hit_pcts), 2) if hit_pcts else None
    weighted_hit = compute_hit_ratio_pct(tot_hit, tot_read)
    return {
        "spec_tag": str(payload.get("spec_tag") or ""),
        "domain": str(payload.get("domain") or "unknown").lower(),
        "queries": queries_out,
        "collision_probe_key": probe_key,
        "collision_probe_p95_ms": short_p95_f,
        "collision_short_probe_p95_ms": short_p95_f if probe_key == "probe_short" else None,
        "min_query_cache_hit_pct": min_hit,
        "weighted_cache_hit_pct": weighted_hit,
        "total_shared_hit": tot_hit,
        "total_shared_read": tot_read,
    }


def aggregate_bench_payloads(
    payloads: list[dict[str, Any]],
    *,
    required_domains: tuple[str, ...] = REQUIRED_BENCH_DOMAINS,
) -> dict[str, Any]:
    """Aggregate benchmark payloads across learning + market domains (N1).

    Rules:
      - p95: max across all `probe_short` collision probes; non-short probes > 100ms become caveats.
      - cache hit ratio: min across all per-query hit ratios across all domains.
      - missing required domains (learning / market) are recorded for fail-closed refusal of KEEP_2C8G.
    """
    domains_seen: list[str] = []
    all_queries: dict[str, dict[str, Any]] = {}
    short_probe_p95s: list[float] = []
    non_short_probes: dict[str, dict[str, Any]] = {}
    caveats: list[str] = []
    hit_pcts: list[float] = []
    tot_hit = 0
    tot_read = 0
    per_domain: dict[str, dict[str, Any]] = {}

    for payload in payloads:
        m = extract_metrics_from_bench_payload(payload)
        dom = m["domain"]
        if dom not in domains_seen:
            domains_seen.append(dom)
        per_domain[dom] = m
        tot_hit += int(m["total_shared_hit"])
        tot_read += int(m["total_shared_read"])
        for qname, qinfo in m["queries"].items():
            all_queries[f"{dom}.{qname}"] = {"domain": dom, **qinfo}
            if qinfo["cache_hit_pct"] is not None:
                hit_pcts.append(float(qinfo["cache_hit_pct"]))

        pk = m["collision_probe_key"]
        p95 = m["collision_probe_p95_ms"]
        if p95 is not None:
            if pk == "probe_short":
                short_probe_p95s.append(float(p95))
            else:
                prev = non_short_probes.get(pk)
                if prev is None or float(p95) > float(prev["p95_ms"]):
                    non_short_probes[pk] = {"p95_ms": round(float(p95), 2), "domain": dom}

    for pk, pinfo in sorted(non_short_probes.items()):
        if float(pinfo["p95_ms"]) > THRESH_SHORT_P95_MS:
            caveats.append(
                f"non_short_collision_probe_{pk}_exceeds_100ms:{pinfo['p95_ms']}ms_requires_s1_sql_rewrite"
            )

    missing_domains = tuple(d for d in required_domains if d not in domains_seen)
    return {
        "domains": sorted(domains_seen),
        "missing_domains": list(missing_domains),
        "per_domain": per_domain,
        "queries": all_queries,
        "collision_short_probe_p95_ms": round(max(short_probe_p95s), 2) if short_probe_p95s else None,
        "non_short_collision_probes": non_short_probes,
        "min_query_cache_hit_pct": round(min(hit_pcts), 2) if hit_pcts else None,
        "weighted_cache_hit_pct": compute_hit_ratio_pct(tot_hit, tot_read),
        "total_shared_hit": tot_hit,
        "total_shared_read": tot_read,
        "caveats": caveats,
    }


def analyze_offline_bench_dir(
    bench_dir: Path,
    *,
    target_spec: str = "2c8g",
    cpu_utilization_pct: float | None = None,
    total_working_set_gib: float | None = None,
) -> dict[str, Any]:
    """Analyze offline benchmark JSONs and evaluate §3.2 thresholds."""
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
            if prev is None or is_opt:
                bucket["collision_probes_by_key"][probe_key] = {
                    "p95_ms": round(float(probe_p95), 2),
                    "spec_tag": spec_tag,
                    "domain": domain,
                }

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
    eval_hit_pct = target["min_query_cache_hit_pct"]
    if eval_hit_pct is None:
        eval_hit_pct = target["weighted_cache_hit_pct"]

    missing_domains = tuple(d for d in REQUIRED_BENCH_DOMAINS if d not in target["domains"])
    decision = evaluate_spec_decision(
        short_probe_p95_ms=target["collision_short_probe_p95_ms"],
        cache_hit_ratio_pct=eval_hit_pct,
        cpu_utilization_pct=cpu_utilization_pct,
        total_working_set_gib=total_working_set_gib,
        missing_bench_domains=missing_domains,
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


def _read_statio_snapshot(cur: Any, schemas: tuple[str, ...]) -> tuple[int, int]:
    """Snapshot cumulative (hits, reads) from pg_statio_user_tables with per-column COALESCE(x, 0).

    pg_statio_user_tables.idx_blks_hit/read already aggregate all index I/O per table (avoiding
    double-counting against pg_statio_user_indexes), and per-column COALESCE prevents NULL
    toast_blks_* / idx_blks_* on fixed-width non-TOAST tables from NULL-poisoning the SUM.
    """
    cur.execute(
        """
        SELECT
          COALESCE(SUM(
            COALESCE(heap_blks_hit, 0)
            + COALESCE(idx_blks_hit, 0)
            + COALESCE(toast_blks_hit, 0)
            + COALESCE(tidx_blks_hit, 0)
          ), 0) AS hits,
          COALESCE(SUM(
            COALESCE(heap_blks_read, 0)
            + COALESCE(idx_blks_read, 0)
            + COALESCE(toast_blks_read, 0)
            + COALESCE(tidx_blks_read, 0)
          ), 0) AS reads
        FROM pg_statio_user_tables
       WHERE schemaname = ANY(%s)
        """,
        (list(schemas),),
    )
    row = cur.fetchone()
    if not row:
        return 0, 0
    return int(row[0] or 0), int(row[1] or 0)


def _conn_spec_to_libpq_conninfo(conn_spec: dict[str, Any] | str) -> str:
    """Convert dict conn_spec (Secret Manager / --conn-stdin) to an in-memory libpq conninfo string for child env only."""
    if isinstance(conn_spec, str):
        return conn_spec
    parts: list[str] = []
    for k in ("host", "port", "user", "password", "dbname", "sslmode", "connect_timeout", "options"):
        v = conn_spec.get(k)
        if v is None or v == "":
            continue
        sv = str(v).replace("\\", "\\\\").replace("'", "\\'")
        parts.append(f"{k}='{sv}'")
    if not parts:
        raise ValueError("Empty connection spec dict")
    return " ".join(parts)


def _with_domain_search_path(conn_spec: dict[str, Any] | str, domain: str) -> str:
    """Return a libpq/URI DSN string with `options='-c search_path=<domain>,public'` for schema-per-domain replay (N1)."""
    if not SCHEMA_IDENT_RE.match(domain):
        raise ValueError(f"Unsafe schema/domain identifier for search_path: {domain!r}")
    sp_opt = f"-c search_path={domain},public"
    if isinstance(conn_spec, dict):
        merged = dict(conn_spec)
        existing = str(merged.get("options") or "").strip()
        merged["options"] = f"{existing} {sp_opt}".strip() if existing else sp_opt
        return _conn_spec_to_libpq_conninfo(merged)
    text = conn_spec.strip()
    if re.match(r"(?i)^postgres(?:ql)?://", text):
        parts = urllib.parse.urlsplit(text)
        q_items = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        existing_opts = [v for k, v in q_items if k == "options"]
        other_items = [(k, v) for k, v in q_items if k != "options"]
        combined_opt = " ".join([*existing_opts, sp_opt]).strip()
        other_items.append(("options", combined_opt))
        new_query = urllib.parse.urlencode(other_items, quote_via=urllib.parse.quote)
        return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))
    # libpq keyword=value string
    escaped = sp_opt.replace("\\", "\\\\").replace("'", "\\'")
    return f"{text} options='{escaped}'"


def _open_pg_connection(conn_spec: dict[str, Any] | str) -> Any:
    import psycopg  # type: ignore

    if isinstance(conn_spec, str):
        return psycopg.connect(conn_spec)
    return psycopg.connect(**conn_spec)


def _resolve_default_gcp_project() -> str | None:
    """Resolve active GCP project via gcloud config (S3: avoids forcing --gcp-project on CLI argv)."""
    try:
        proc = subprocess.run(
            ["gcloud", "config", "get-value", "project", "--verbosity=error"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if proc.returncode != 0:
            return None
        val = proc.stdout.strip()
        if not val or val == "(unset)":
            return None
        return val
    except Exception:
        return None


def _fetch_cloud_monitoring_cpu_stats(
    gcp_project: str,
    instance_name: str,
    *,
    window_start: dt.datetime,
    window_end: dt.datetime,
    access_token: str | None = None,
    api_base: str | None = None,
) -> dict[str, Any] | None:
    """Read-only Cloud Monitoring API v3 REST lookup strictly over [window_start, window_end] (N2)."""
    tok = (access_token or "").strip()
    if not tok:
        try:
            proc = subprocess.run(
                ["gcloud", "auth", "print-access-token", "--verbosity=error"],
                capture_output=True,
                text=True,
                timeout=30,
            )
            if proc.returncode != 0:
                return None
            tok = proc.stdout.strip()
        except Exception:
            return None
    if not tok:
        return None

    w_start = _parse_utc_iso(window_start)
    w_end = _parse_utc_iso(window_end)
    if w_end <= w_start:
        w_end = w_start + dt.timedelta(minutes=1)
    start_s = _format_utc_iso(w_start)
    end_s = _format_utc_iso(w_end)

    filt = (
        'metric.type="cloudsql.googleapis.com/database/cpu/utilization" '
        f'AND resource.labels.database_id="{gcp_project}:{instance_name}"'
    )
    base = (api_base or os.environ.get("CLOUD_MONITORING_API_BASE") or "https://monitoring.googleapis.com").rstrip("/")
    proj_q = urllib.parse.quote(gcp_project, safe="")
    qs = urllib.parse.urlencode(
        {
            "filter": filt,
            "interval.startTime": start_s,
            "interval.endTime": end_s,
            "aggregation.alignmentPeriod": "60s",
            "aggregation.perSeriesAligner": "ALIGN_MEAN",
            "view": "FULL",
        }
    )
    url = f"{base}/v3/projects/{proj_q}/timeSeries?{qs}"
    req = urllib.request.Request(url, method="GET", headers={"Authorization": f"Bearer {tok}"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if getattr(resp, "status", 200) != 200:
                return None
            payload = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
        pts: list[tuple[dt.datetime, float]] = []
        for ts_obj in payload.get("timeSeries") or []:
            for idx, pt in enumerate(ts_obj.get("points") or []):
                dv = (pt.get("value") or {}).get("doubleValue")
                if not isinstance(dv, (int, float)):
                    continue
                interval = pt.get("interval") or {}
                raw_ts = interval.get("endTime") or interval.get("startTime")
                if raw_ts:
                    pt_ts = _parse_utc_iso(str(raw_ts))
                else:
                    # Synthetic fallback when test fixture omits point interval timestamps
                    pt_ts = w_start + dt.timedelta(seconds=idx * 60)
                pts.append((pt_ts, float(dv) * 100.0))
        if not pts:
            return None
        summary = summarize_cpu_points(pts, window_start=w_start, window_end=w_end)
        if summary["point_count"] == 0:
            return None
        return summary
    except Exception:
        return None


def _run_benchmark_script_live(
    benchmark_script: Path,
    *,
    pg_dsn_env: str,
    domain: str = "learning",
    spec_tag: str = "formal_2c8g_live",
) -> dict[str, Any]:
    """Invoke benchmark_queries.py --engine postgres in a subprocess (DSN + search_path via env only)."""
    dsn_with_sp = _with_domain_search_path(pg_dsn_env, domain)
    with tempfile.TemporaryDirectory(prefix="s06-bench-") as td:
        out_dir = Path(td)
        env = {**os.environ, "PG_DSN": dsn_with_sp}
        proc = subprocess.run(
            [
                sys.executable,
                "-B",
                str(benchmark_script),
                "--engine",
                "postgres",
                "--domain",
                domain,
                "--spec-tag",
                spec_tag,
                "--out-dir",
                str(out_dir),
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=600,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"benchmark_script({domain}) exited rc={proc.returncode}")
        files = sorted(out_dir.glob("bench_*.json"))
        if not files:
            raise RuntimeError(f"benchmark_script({domain}) produced no bench_*.json output")
        return json.loads(files[0].read_text(encoding="utf-8"))


def _validate_live_bench_json_freshness(
    payload: dict[str, Any],
    path: Path,
    *,
    reference_utc: dt.datetime,
    max_age_minutes: int = DEFAULT_MAX_BENCH_AGE_MINUTES,
) -> None:
    """Reject undated or stale --bench-json in live mode to prevent 12/13 files yielding a false KEEP (S8)."""
    raw_ts = payload.get("generated_at_utc") or payload.get("generated_at") or payload.get("ended_at_utc")
    if not raw_ts:
        raise ValueError(
            f"Live --bench-json {path.name} is missing generated_at / generated_at_utc timestamp "
            "(refusing undated/potentially stale file)"
        )
    try:
        ts = _parse_utc_iso(str(raw_ts))
    except Exception as exc:
        raise ValueError(f"Live --bench-json {path.name} has invalid timestamp {raw_ts!r}") from exc
    oldest_allowed = _parse_utc_iso(reference_utc) - dt.timedelta(minutes=max_age_minutes)
    if ts < oldest_allowed:
        raise ValueError(
            f"Live --bench-json {path.name} is stale ({_format_utc_iso(ts)} < cutoff {_format_utc_iso(oldest_allowed)})"
        )


def collect_live_working_set(
    conn_spec: dict[str, Any] | str,
    *,
    schemas: tuple[str, ...] = ("learning", "market", "ops", "core", "paper", "research", "execution", "public"),
    short_probe_p95_ms: float | None = None,
    cpu_utilization_pct: float | None = None,
    cpu_source: str | None = None,
    cpu_window_start: dt.datetime | str | None = None,
    cpu_window_end: dt.datetime | str | None = None,
    gcp_project: str | None = None,
    instance_name: str | None = None,
    bench_json_path: Path | None = None,
    bench_json_paths: list[Path] | tuple[Path, ...] | None = None,
    benchmark_script: Path | None = None,
    benchmark_domains: tuple[str, ...] = REQUIRED_BENCH_DOMAINS,
    replay_fn: Callable[[Any], None] | None = None,
    monitoring_api_base: str | None = None,
    monitoring_token: str | None = None,
    max_bench_age_minutes: int = DEFAULT_MAX_BENCH_AGE_MINUTES,
) -> dict[str, Any]:
    """Connect read-only to Cloud SQL PG 16 to measure all 4 SPEC metrics with BEFORE/AFTER statio delta (F5/N1/N2)."""
    measure_started_at = dt.datetime.now(dt.timezone.utc)
    schema_sizes: list[dict[str, Any]] = []
    top_tables: list[dict[str, Any]] = []
    statio_delta_hit_pct: float | None = None
    statio_cumulative_hit_pct: float | None = None
    statio_delta_counts: dict[str, int] | None = None
    pgss_top: list[dict[str, Any]] = []
    bench_metrics: dict[str, Any] | None = None
    caveats: list[str] = []
    replay_started_at: dt.datetime | None = None
    replay_ended_at: dt.datetime | None = None

    resolved_bench_paths: list[Path] = []
    if bench_json_path is not None:
        resolved_bench_paths.append(Path(bench_json_path))
    if bench_json_paths:
        for bp in bench_json_paths:
            p_obj = Path(bp)
            if p_obj not in resolved_bench_paths:
                resolved_bench_paths.append(p_obj)

    with _open_pg_connection(conn_spec) as conn:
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

            # 2. BEFORE snapshot of pg_statio_user_tables (covers both learning + market replays)
            before_hit, before_read = _read_statio_snapshot(cur, schemas)
            statio_cumulative_hit_pct = compute_hit_ratio_pct(before_hit, before_read)

        conn.commit()

        # 2b. Optional live benchmark replay between BEFORE and AFTER statio snapshots (N1: learning + market)
        did_replay = False
        if replay_fn is not None:
            replay_started_at = dt.datetime.now(dt.timezone.utc)
            replay_fn(conn)
            replay_ended_at = dt.datetime.now(dt.timezone.utc)
            did_replay = True
        elif benchmark_script is not None:
            pg_dsn_env = _conn_spec_to_libpq_conninfo(conn_spec)
            replay_started_at = dt.datetime.now(dt.timezone.utc)
            payloads: list[dict[str, Any]] = []
            for dom in benchmark_domains:
                payloads.append(
                    _run_benchmark_script_live(
                        benchmark_script,
                        pg_dsn_env=pg_dsn_env,
                        domain=dom,
                        spec_tag=f"{dom}_formal_2c8g_live",
                    )
                )
            replay_ended_at = dt.datetime.now(dt.timezone.utc)
            bench_metrics = aggregate_bench_payloads(payloads, required_domains=REQUIRED_BENCH_DOMAINS)
            caveats.extend(bench_metrics.get("caveats") or [])
            did_replay = True

        if resolved_bench_paths:
            loaded_payloads: list[dict[str, Any]] = []
            for bp in resolved_bench_paths:
                pl = json.loads(bp.read_text(encoding="utf-8"))
                _validate_live_bench_json_freshness(
                    pl, bp, reference_utc=measure_started_at, max_age_minutes=max_bench_age_minutes
                )
                loaded_payloads.append(pl)
            bench_metrics = aggregate_bench_payloads(loaded_payloads, required_domains=REQUIRED_BENCH_DOMAINS)
            caveats.extend(bench_metrics.get("caveats") or [])

        if did_replay:
            # Force PG16 backend stats flush at commit boundary so pg_statio_user_tables reflects both replays immediately
            with conn.cursor() as fcur:
                fcur.execute("SELECT pg_stat_force_next_flush()")
            conn.commit()

        with conn.cursor() as cur:
            if did_replay:
                # Clear PG transaction stats cache so updated stats are visible
                cur.execute("SELECT pg_stat_clear_snapshot()")
                after_hit, after_read = _read_statio_snapshot(cur, schemas)
                d_hit = max(0, after_hit - before_hit)
                d_read = max(0, after_read - before_read)
                statio_delta_counts = {"delta_hit": d_hit, "delta_read": d_read}
                statio_delta_hit_pct = compute_hit_ratio_pct(d_hit, d_read)

            # 3. pg_stat_statements (diagnostic top queries; extension installed by create-db)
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

    # Resolve p95 & hot-query cache hit ratio strictly from post-replay measurements (never polluted cumulative!)
    eff_p95 = short_probe_p95_ms
    if eff_p95 is None and bench_metrics is not None:
        eff_p95 = bench_metrics.get("collision_short_probe_p95_ms")

    eff_hit = statio_delta_hit_pct
    if eff_hit is None and bench_metrics is not None:
        eff_hit = bench_metrics.get("min_query_cache_hit_pct")
        if eff_hit is None:
            eff_hit = bench_metrics.get("weighted_cache_hit_pct")
    if eff_hit is None:
        caveats.append("hot_query_cache_hit_requires_replay_delta_or_bench_json")

    missing_domains: tuple[str, ...] = ()
    if bench_metrics is not None:
        missing_domains = tuple(bench_metrics.get("missing_domains") or ())

    # 4. Cloud Monitoring API v3 REST CPU utilization strictly over replay window (N2)
    resolved_cpu_source = cpu_source
    cpu_summary: dict[str, Any] | None = None
    eff_w_start = _parse_utc_iso(cpu_window_start) if cpu_window_start is not None else replay_started_at
    eff_w_end = _parse_utc_iso(cpu_window_end) if cpu_window_end is not None else replay_ended_at
    eff_cpu_avg = cpu_utilization_pct
    eff_cpu_consec: int | None = None
    eff_cpu_max_ref: float | None = None

    if eff_cpu_avg is None and gcp_project and instance_name:
        if eff_w_start is not None and eff_w_end is not None:
            cpu_summary = _fetch_cloud_monitoring_cpu_stats(
                gcp_project,
                instance_name,
                window_start=eff_w_start,
                window_end=eff_w_end,
                access_token=monitoring_token,
                api_base=monitoring_api_base,
            )
            if cpu_summary is not None:
                eff_cpu_avg = cpu_summary["cpu_avg_pct"]
                eff_cpu_consec = int(cpu_summary["cpu_sustained_consecutive_max"])
                eff_cpu_max_ref = cpu_summary["cpu_max_pct"]
                resolved_cpu_source = "cloud_monitoring_api_v3_replay_window"
            else:
                caveats.append("cloud_monitoring_cpu_unavailable")
        else:
            caveats.append("cloud_monitoring_cpu_window_missing")

    total_gib = round(total_bytes_all / (1024.0**3), 3) if schema_sizes else None
    w_start_s = _format_utc_iso(eff_w_start) if eff_w_start is not None else None
    w_end_s = _format_utc_iso(eff_w_end) if eff_w_end is not None else None
    decision = evaluate_spec_decision(
        short_probe_p95_ms=eff_p95,
        cache_hit_ratio_pct=eff_hit,
        cpu_utilization_pct=eff_cpu_avg,
        total_working_set_gib=total_gib,
        cpu_sustained_consecutive_max=eff_cpu_consec,
        cpu_max_pct=eff_cpu_max_ref,
        cpu_window_start_utc=w_start_s,
        cpu_window_end_utc=w_end_s,
        missing_bench_domains=missing_domains,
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
        "replay_window_utc": {"start": w_start_s, "end": w_end_s},
        "pg_statio_delta_counts": statio_delta_counts,
        "pg_statio_delta_cache_hit_pct": statio_delta_hit_pct,
        "pg_statio_cumulative_cache_hit_pct": statio_cumulative_hit_pct,
        "benchmark_replay": bench_metrics,
        "cpu_summary": cpu_summary,
        "cpu_source": resolved_cpu_source,
        "pg_stat_statements_top": pgss_top,
        "decision": decision,
    }
    report["aq_draft_markdown"] = render_aq_draft(report)
    return report


def render_aq_draft(report: dict[str, Any]) -> str:
    """Render concise Traditional Chinese Wei AQ draft numbers per SPEC §4 G10 & design §3.2 (fail-closed)."""
    dec = report["decision"]
    obs = dec["observed"]
    rec = dec["recommendation"]
    p95_str = f"{obs['short_probe_p95_ms']:.2f} ms" if obs["short_probe_p95_ms"] is not None else "待實測"
    hit_str = f"{obs['cache_hit_ratio_pct']:.2f}%" if obs["cache_hit_ratio_pct"] is not None else "待重播實測"
    cpu_avg = obs.get("cpu_avg_pct", obs.get("cpu_utilization_pct"))
    cpu_consec = obs.get("cpu_sustained_consecutive_max")
    cpu_max_ref = obs.get("cpu_max_pct_ref")
    w_start = obs.get("cpu_window_start_utc")
    w_end = obs.get("cpu_window_end_utc")
    if cpu_avg is not None:
        cpu_parts = [f"平均 {cpu_avg:.2f}%"]
        if cpu_consec is not None:
            cpu_parts.append(f"最長連續 >80%＝{cpu_consec} 分鐘")
        if cpu_max_ref is not None:
            cpu_parts.append(f"max={cpu_max_ref:.2f}% (reference only)")
        cpu_str = "；".join(cpu_parts)
    else:
        cpu_str = "待 Stage 0b 實測"
    window_note = f"（區間 UTC：{w_start} ~ {w_end}；彙總方式：average > 80% 或連續 ≥ {THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN} 個 1m 點 > 80%）" if (w_start and w_end) else f"（彙總方式：average > 80% 或連續 ≥ {THRESH_CPU_SUSTAINED_CONSECUTIVE_MIN} 個 1m 點 > 80%）"
    size_str = f"{obs['total_working_set_gib']:.2f} GiB" if obs["total_working_set_gib"] is not None else "待 7 域全量匯入量測"

    if rec == "UPGRADE_4C16G":
        rec_zh = "建議升級至 `db-custom-4-16384`（4C/16G，1Y CUD US$165–173／月）"
    elif rec == "KEEP_2C8G":
        rec_zh = "建議維持 `db-custom-2-8192`（2C/8G，1Y CUD US$89–97／月）"
    else:
        missing = ", ".join(dec.get("missing_metrics") or ["metrics"])
        rec_zh = f"資料不足，暫不建議定案（狀態：`{rec}`；缺項：{missing}，補齊全數指標與雙域重播後方可決策）"

    lines = [
        f"## Cloud SQL 規格決定 AQ 草稿（目標規格：`{report['target_spec']}` → `{rec}`）",
        "",
        f"- **建議結論**：{rec_zh}",
        f"- **量測指標（對照 design §3.2 三門檻）**：",
        f"  1. 撞車短查詢 `p95`：**{p95_str}**（門檻 `> {THRESH_SHORT_P95_MS:.0f} ms` 升規）",
        f"  2. 熱查詢 Buffer Cache Hit Ratio：**{hit_str}**（門檻 `< {THRESH_CACHE_HIT_PCT:.0f}%` 升規）",
        f"  3. 持續 CPU 使用率：**{cpu_str}**{window_note}",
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


def _resolve_live_conn_from_secret_manager(instance: str, secret_name: str, dbname: str, user: str) -> tuple[dict[str, Any], list[str]]:
    """Resolve PRIMARY IPv4 (S2: strictly type==PRIMARY, never blind [0]) and credential from Secret Manager."""
    ip_proc = subprocess.run(
        ["gcloud", "sql", "instances", "describe", instance, "--format=json", "--verbosity=error"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if ip_proc.returncode != 0 or not ip_proc.stdout.strip():
        raise RuntimeError(f"Failed to resolve instance metadata for {instance!r}")
    desc = json.loads(ip_proc.stdout)
    primary_ips = [
        str(entry.get("ipAddress") or "").strip()
        for entry in (desc.get("ipAddresses") or [])
        if isinstance(entry, dict) and str(entry.get("type") or "").upper() == "PRIMARY" and entry.get("ipAddress")
    ]
    if not primary_ips:
        raise RuntimeError(f"No PRIMARY ipAddress found for instance {instance!r}")
    host = primary_ips[0]
    pw_proc = subprocess.run(
        ["gcloud", "secrets", "versions", "access", "latest", f"--secret={secret_name}", "--verbosity=error"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    pw = pw_proc.stdout
    if pw_proc.returncode != 0 or not pw:
        raise RuntimeError(f"Failed to load secret {secret_name!r} from Secret Manager")
    conn_dict = {
        "host": host,
        "port": 5432,
        "user": user,
        "password": pw,
        "dbname": dbname,
        "sslmode": "require",
        "connect_timeout": 15,
    }
    return conn_dict, [host, pw]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #685 (S0-6) Cloud SQL working set & 2C8G vs 4C16G spec evaluator.")
    mode_grp = parser.add_mutually_exclusive_group(required=True)
    mode_grp.add_argument("--offline-bench-dir", type=Path, help="Read offline bench_*.json files (0 cloud calls).")
    mode_grp.add_argument("--live", action="store_true", help="Measure live Cloud SQL PG (Secret Manager, --conn-stdin, or PG_RO_DSN).")
    parser.add_argument("--target-spec", default="2c8g", help="Spec family to evaluate in offline mode (default: 2c8g).")
    parser.add_argument(
        "--bench-json",
        action="append",
        type=Path,
        default=None,
        help="Live mode: repeatable benchmark_queries.py JSON output (must cover both learning & market, and be fresh).",
    )
    parser.add_argument("--max-bench-age-minutes", type=int, default=DEFAULT_MAX_BENCH_AGE_MINUTES, help="Max allowed age (minutes) for live --bench-json (S8).")
    parser.add_argument("--benchmark-script", type=Path, default=None, help="Live mode: execute benchmark_queries.py for BOTH learning & market between statio snapshots.")
    parser.add_argument("--short-probe-p95-ms", type=float, default=None, help="Explicit short-probe p95 (ms).")
    parser.add_argument("--cpu-pct", type=float, default=None, help="Explicit sustained CPU utilization avg % (0..100).")
    parser.add_argument("--cpu-source", default=None, help="Provenance note when passing --cpu-pct.")
    parser.add_argument("--cpu-window-start", default=None, help="Optional UTC ISO start for Cloud Monitoring CPU query (N2).")
    parser.add_argument("--cpu-window-end", default=None, help="Optional UTC ISO end for Cloud Monitoring CPU query (N2).")
    parser.add_argument("--working-set-gib", type=float, default=None, help="Optional total working set size in GiB.")
    parser.add_argument("--gcp-project", default=None, help="Optional GCP project override (S3: defaults to gcloud config get-value project).")
    parser.add_argument("--instance", default=None, help="Cloud SQL instance name.")
    parser.add_argument("--use-secret-manager", action="store_true", help="Live mode: fetch host & password via gcloud (0 DSN in env/argv).")
    parser.add_argument("--secret-name", default="stockvision-pg-formal-admin-pass", help="Secret Manager secret for --use-secret-manager.")
    parser.add_argument("--dbname", default="stockvision", help="Database name for --use-secret-manager.")
    parser.add_argument("--user", default="postgres", help="User name for --use-secret-manager.")
    parser.add_argument("--conn-stdin", action="store_true", help="Live mode: read JSON conninfo dict from stdin.")
    parser.add_argument("--out-json", type=Path, default=None, help="Write redacted JSON report.")
    parser.add_argument("--out-md", type=Path, default=None, help="Write redacted AQ draft Markdown.")
    args = parser.parse_args(argv)

    extra_secrets: list[str] = []
    try:
        if args.offline_bench_dir is not None:
            report = analyze_offline_bench_dir(
                args.offline_bench_dir,
                target_spec=args.target_spec,
                cpu_utilization_pct=args.cpu_pct,
                total_working_set_gib=args.working_set_gib,
            )
        else:
            conn_spec: dict[str, Any] | str
            if args.conn_stdin:
                raw_in = sys.stdin.read()
                conn_spec = json.loads(raw_in)
                if isinstance(conn_spec, dict):
                    for k in ("password", "host"):
                        if conn_spec.get(k):
                            extra_secrets.append(str(conn_spec[k]))
            elif args.use_secret_manager:
                if not args.instance:
                    sys.stderr.write("ERROR: --instance is required with --use-secret-manager\n")
                    return 2
                conn_spec, sec_lits = _resolve_live_conn_from_secret_manager(
                    args.instance, args.secret_name, args.dbname, args.user
                )
                extra_secrets.extend(sec_lits)
            else:
                dsn = (os.environ.get("PG_RO_DSN") or os.environ.get("CLOUDSQL_DSN") or "").strip()
                if not dsn:
                    sys.stderr.write(
                        "ERROR: Live mode requires --use-secret-manager, --conn-stdin, or PG_RO_DSN / CLOUDSQL_DSN env var (never pass DSN in argv).\n"
                    )
                    return 2
                conn_spec = dsn
                extra_secrets.append(dsn)

            gcp_project = args.gcp_project
            if not gcp_project and args.instance and args.cpu_pct is None:
                gcp_project = _resolve_default_gcp_project()
            if gcp_project:
                extra_secrets.append(gcp_project)

            report = collect_live_working_set(
                conn_spec,
                short_probe_p95_ms=args.short_probe_p95_ms,
                cpu_utilization_pct=args.cpu_pct,
                cpu_source=args.cpu_source,
                cpu_window_start=args.cpu_window_start,
                cpu_window_end=args.cpu_window_end,
                gcp_project=gcp_project,
                instance_name=args.instance,
                bench_json_paths=args.bench_json,
                benchmark_script=args.benchmark_script,
                max_bench_age_minutes=args.max_bench_age_minutes,
            )

        encoded_json = json.dumps(report, indent=2, ensure_ascii=False) + "\n"
        if args.out_json is not None:
            _write_redacted(args.out_json, encoded_json, extra_forbidden=tuple(extra_secrets))
        if args.out_md is not None:
            _write_redacted(args.out_md, report["aq_draft_markdown"], extra_forbidden=tuple(extra_secrets))
    except Exception as exc:
        sys.stderr.write(f"ERROR: {type(exc).__name__}: {sanitize_error_text(str(exc), tuple(extra_secrets))}\n")
        return 1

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
