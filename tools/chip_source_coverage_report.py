#!/usr/bin/env python3
"""Read-only aggregator for prep `cleaning_report_batch_*.json` chip_source_coverage.

Reads batch cleaning reports via single-stream `gcloud storage cat` (no parallel or
sliced downloads) or from `--local-dir`, merges per-field coverage/age histograms
and `by_date` series, and writes `report.json` and `report.md`.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

REPORT_SCHEMA_VERSION = "chip-source-coverage-report-v1"
SOURCE_SCHEMA_VERSION = "chip-source-coverage-v1"
DEFAULT_BUCKET = "stockvision-models"

CHIP_FIELDS: tuple[str, ...] = (
    "foreign_net",
    "trust_net",
    "dealer_net",
    "margin_balance",
    "short_balance",
    "broker_net_shares",
    "broker_estimated_amount",
    "broker_count",
    "broker_concentration",
)

FILL_MODE: dict[str, str] = {
    "foreign_net": "zero",
    "trust_net": "zero",
    "dealer_net": "zero",
    "margin_balance": "ffill",
    "short_balance": "ffill",
    "broker_net_shares": "ffill",
    "broker_estimated_amount": "ffill",
    "broker_count": "ffill",
    "broker_concentration": "ffill",
}

BY_DATE_FIELDS: tuple[str, ...] = ("foreign_net", "margin_balance")
AGE_BUCKETS: tuple[str, ...] = ("1", "2", "3-5", "6-20", ">20", "never_observed")

_BATCH_RE = re.compile(r"cleaning_report_batch_(\d+)\.json$")


def _batch_sort_key(name: str) -> tuple[int, str]:
    match = _BATCH_RE.search(name)
    return (int(match.group(1)) if match else 10**9, name)


def _normalize_gcs_prefix(prefix: str, bucket: str) -> str:
    cleaned = prefix.strip().rstrip("/")
    if not cleaned:
        raise ValueError("prefix_required")
    if cleaned.startswith("gs://"):
        return cleaned
    bkt = (bucket or DEFAULT_BUCKET).strip().strip("/")
    return f"gs://{bkt}/{cleaned.lstrip('/')}"


def list_gcs_cleaning_reports(prefix: str, *, bucket: str = DEFAULT_BUCKET, timeout: int = 120) -> list[str]:
    """List `cleaning_report_batch_*.json` URIs under a prep prefix via `gcloud storage ls`."""
    base = _normalize_gcs_prefix(prefix, bucket)
    candidates = [f"{base}/cleaning_report_batch_*.json"]
    if not base.endswith("/prep"):
        candidates.insert(0, f"{base}/prep/cleaning_report_batch_*.json")

    for pattern in candidates:
        proc = subprocess.run(
            ["gcloud", "storage", "ls", pattern],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode == 0:
            uris = [line.strip() for line in proc.stdout.splitlines() if line.strip().endswith(".json")]
            if uris:
                return sorted(uris, key=_batch_sort_key)
    raise RuntimeError(f"no_cleaning_reports_found:{candidates[0]}")


def read_gcs_json_single_stream(uri: str, *, timeout: int = 120) -> dict[str, Any]:
    """Download one GCS JSON object through a single `gcloud storage cat` stream."""
    proc = subprocess.run(
        ["gcloud", "storage", "cat", uri],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=True,
    )
    data = json.loads(proc.stdout)
    if not isinstance(data, dict):
        raise ValueError(f"expected_json_object:{uri}")
    return data


def load_local_cleaning_reports(local_dir: Path) -> list[tuple[str, dict[str, Any]]]:
    paths = sorted(local_dir.glob("cleaning_report_batch_*.json"), key=lambda p: _batch_sort_key(p.name))
    if not paths and (local_dir / "prep").is_dir():
        paths = sorted((local_dir / "prep").glob("cleaning_report_batch_*.json"), key=lambda p: _batch_sort_key(p.name))
    if not paths:
        raise RuntimeError(f"no_local_cleaning_reports_found:{local_dir}")
    reports: list[tuple[str, dict[str, Any]]] = []
    for path in paths:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"expected_json_object:{path}")
        reports.append((path.name, data))
    return reports


def load_gcs_cleaning_reports(
    prefix: str,
    *,
    bucket: str = DEFAULT_BUCKET,
    timeout: int = 120,
) -> list[tuple[str, dict[str, Any]]]:
    uris = list_gcs_cleaning_reports(prefix, bucket=bucket, timeout=timeout)
    reports: list[tuple[str, dict[str, Any]]] = []
    for uri in uris:
        reports.append((uri, read_gcs_json_single_stream(uri, timeout=timeout)))
    return reports


def _rate(num: int, den: int) -> float | None:
    if den <= 0:
        return None
    return round(num / den, 6)


def _worst_dates(series: Mapping[str, Sequence[int]], limit: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for d_key, pair in series.items():
        if not isinstance(pair, Sequence) or len(pair) < 2:
            continue
        obs = int(pair[0])
        total = int(pair[1])
        if total <= 0:
            continue
        obs_rate = obs / total
        miss_rate = 1.0 - obs_rate
        rows.append(
            {
                "date": str(d_key),
                "observed_symbols": obs,
                "rows": total,
                "observed_rate": round(obs_rate, 6),
                "missing_rate": round(miss_rate, 6),
                "_missing_rows": total - obs,
            }
        )
    rows.sort(key=lambda r: (-r["missing_rate"], -r["_missing_rows"], r["date"]))
    return [{k: v for k, v in row.items() if k != "_missing_rows"} for row in rows[: max(0, limit)]]


def redact_gcs_bucket(label: str) -> str:
    """Redact bucket name from `gs://<bucket>/...` paths for safe public reporting."""
    return re.sub(r"^gs://[^/]+", "gs://<bucket>", label.strip())


def aggregate_cleaning_reports(
    batch_reports: Iterable[tuple[str, Mapping[str, Any]]],
    *,
    source_label: str,
    worst_n: int = 20,
) -> dict[str, Any]:
    """Merge `cleaning_report_batch_*.json` dicts into one coverage report payload."""
    merged_fields: dict[str, dict[str, Any]] = {
        col: {
            "rows": 0,
            "observed": 0,
            "age_hist": {bucket: 0 for bucket in AGE_BUCKETS},
            "fill_mode": FILL_MODE[col],
            "contract_lag_sessions": 0,
        }
        for col in CHIP_FIELDS
    }
    by_date_acc: dict[str, dict[str, list[int]]] = {col: {} for col in BY_DATE_FIELDS}
    no_chip_market_rows = 0
    errors = 0
    error_types: dict[str, int] = {}
    batch_count = 0
    batches_with_coverage = 0
    batches_missing_coverage: list[str] = []
    pit_versions: set[str] = set()

    for label, report in batch_reports:
        batch_count += 1
        safe_label = redact_gcs_bucket(str(label))
        if not isinstance(report, Mapping):
            batches_missing_coverage.append(safe_label)
            continue
        pit_ver = report.get("pit_contract_version")
        if isinstance(pit_ver, str) and pit_ver.strip():
            pit_versions.add(pit_ver.strip())
        cov = report.get("chip_source_coverage")
        if not isinstance(cov, Mapping) or not cov:
            batches_missing_coverage.append(safe_label)
            continue
        batches_with_coverage += 1
        no_chip_market_rows += int(cov.get("no_chip_market_rows") or 0)
        errors += int(cov.get("errors") or 0)
        src_err_types = cov.get("error_types")
        if isinstance(src_err_types, Mapping):
            for etype, ecnt in src_err_types.items():
                if isinstance(etype, str) and etype.strip() and int(ecnt or 0) > 0:
                    key = etype.strip()
                    error_types[key] = error_types.get(key, 0) + int(ecnt)

        src_fields = cov.get("fields")
        if isinstance(src_fields, Mapping):
            for col in CHIP_FIELDS:
                src = src_fields.get(col)
                if not isinstance(src, Mapping):
                    continue
                dst = merged_fields[col]
                dst["rows"] += int(src.get("rows") or 0)
                dst["observed"] += int(src.get("observed") or 0)
                dst["contract_lag_sessions"] = max(
                    dst["contract_lag_sessions"],
                    int(src.get("contract_lag_sessions") or 0),
                )
                src_hist = src.get("age_hist")
                if isinstance(src_hist, Mapping):
                    for bucket in AGE_BUCKETS:
                        dst["age_hist"][bucket] += int(src_hist.get(bucket) or 0)

        src_by_date = cov.get("by_date")
        if isinstance(src_by_date, Mapping):
            for col in BY_DATE_FIELDS:
                series = src_by_date.get(col)
                if not isinstance(series, Mapping):
                    continue
                target = by_date_acc[col]
                for d_key, pair in series.items():
                    if not isinstance(pair, Sequence) or len(pair) < 2:
                        continue
                    obs_cnt, row_cnt = int(pair[0]), int(pair[1])
                    existing = target.get(d_key)
                    if existing is None:
                        target[d_key] = [obs_cnt, row_cnt]
                    else:
                        existing[0] += obs_cnt
                        existing[1] += row_cnt

    fields_summary: dict[str, dict[str, Any]] = {}
    for col in CHIP_FIELDS:
        item = merged_fields[col]
        rows = item["rows"]
        observed = item["observed"]
        hist = item["age_hist"]
        lag = item["contract_lag_sessions"]
        within_lag = hist["1"] if lag >= 1 else 0
        age_ge_2 = hist["2"] + hist["3-5"] + hist["6-20"] + hist[">20"]
        beyond_contract = max(0, (rows - observed) - within_lag)
        fields_summary[col] = {
            "rows": rows,
            "observed": observed,
            "observed_rate": _rate(observed, rows),
            "missing_rate": _rate(rows - observed, rows),
            "fill_mode": item["fill_mode"],
            "contract_lag_sessions": lag,
            "age_hist": hist,
            "age_hist_rate": {bucket: _rate(hist[bucket], rows) for bucket in AGE_BUCKETS},
            "within_contract_lag_rows": within_lag,
            "within_contract_lag_rate": _rate(within_lag, rows),
            "age_ge_2_rows": age_ge_2,
            "age_ge_2_rate": _rate(age_ge_2, rows),
            "unobserved_beyond_contract_rows": beyond_contract,
            "unobserved_beyond_contract_rate": _rate(beyond_contract, rows),
        }

    return {
        "schema_version": REPORT_SCHEMA_VERSION,
        "source_schema_version": SOURCE_SCHEMA_VERSION,
        "prefix": redact_gcs_bucket(source_label),
        "batch_count": batch_count,
        "batches_with_coverage": batches_with_coverage,
        "batches_missing_coverage": batches_missing_coverage,
        "pit_contract_versions": sorted(pit_versions),
        "no_chip_market_rows": no_chip_market_rows,
        "errors": errors,
        "error_types": {k: error_types[k] for k in sorted(error_types)},
        "fields": fields_summary,
        "worst_dates": {
            col: _worst_dates(by_date_acc[col], worst_n)
            for col in BY_DATE_FIELDS
        },
        "by_date_counts": {col: len(by_date_acc[col]) for col in BY_DATE_FIELDS},
    }


def _fmt_pct(rate: float | None) -> str:
    if rate is None:
        return "n/a"
    return f"{rate * 100:.2f}%"


def render_markdown(report: Mapping[str, Any]) -> str:
    lines: list[str] = [
        "# Chip Source Coverage Report",
        "",
        f"- **Prefix**: `{report['prefix']}`",
        f"- **Batches**: `{report['batches_with_coverage']}/{report['batch_count']}` with `chip_source_coverage`",
        f"- **PIT contract**: `{', '.join(report['pit_contract_versions']) or 'none'}`",
        f"- **No-chip market rows (US/NYSE/NASDAQ, excluded from tables)**: `{report['no_chip_market_rows']}`",
    ]
    missing_batches = report.get("batches_missing_coverage") or []
    if missing_batches:
        lines.append(f"- **Batches missing `chip_source_coverage`**: `{len(missing_batches)}`")
    cov_errors = int(report.get("errors") or 0)
    if cov_errors > 0:
        err_types = report.get("error_types") or {}
        err_detail = ", ".join(f"{k}={v}" for k, v in sorted(err_types.items()))
        suffix = f" ({err_detail})" if err_detail else ""
        lines.append(f"- **Coverage computation errors (non-fatal)**: `{cov_errors}`{suffix}")

    lagged = [
        col
        for col in CHIP_FIELDS
        if int(report["fields"][col]["contract_lag_sessions"]) > 0
    ]
    lines.append("")
    if lagged:
        lines.append(
            "> **Contract lag note**: "
            + ", ".join(
                f"`{col}` (`contract_lag_sessions={report['fields'][col]['contract_lag_sessions']}`)"
                for col in lagged
            )
            + " — `age=1` is within the PIT availability contract lag and is **NOT** missing data. "
            "Use `age>=2` and `beyond_lag` to assess true staleness."
        )
    else:
        lines.append(
            "> **Contract lag note**: `contract_lag_sessions=0` for all fields in this run "
            "(no PIT lag contract applied)."
        )

    lines.extend(
        [
            "",
            "## Per-Field Coverage & Age Distribution",
            "",
            "| Field | Fill | Lag | Rows | Observed | age=1 | age=2 | age 3-5 | age 6-20 | age >20 | Never | age>=2 | Beyond lag |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for col in CHIP_FIELDS:
        f = report["fields"][col]
        rates = f["age_hist_rate"]
        lag = int(f["contract_lag_sessions"])
        age1_str = _fmt_pct(rates["1"]) + ("*" if lag >= 1 else "")
        lines.append(
            f"| `{col}` | `{f['fill_mode']}` | {lag} | {f['rows']} | "
            f"{_fmt_pct(f['observed_rate'])} | {age1_str} | {_fmt_pct(rates['2'])} | "
            f"{_fmt_pct(rates['3-5'])} | {_fmt_pct(rates['6-20'])} | {_fmt_pct(rates['>20'])} | "
            f"{_fmt_pct(rates['never_observed'])} | {_fmt_pct(f['age_ge_2_rate'])} | "
            f"{_fmt_pct(f['unobserved_beyond_contract_rate'])} |"
        )
    if lagged:
        lines.append("")
        lines.append("`*` `age=1` falls inside `contract_lag_sessions=1` (design lag, not missing source data).")

    for col in BY_DATE_FIELDS:
        worst = report["worst_dates"].get(col) or []
        lines.extend(
            [
                "",
                f"## Worst {len(worst)} Dates — `{col}`",
                "",
                "| Date | Observed Symbols | Rows | Observed % | Missing % |",
                "| --- | ---: | ---: | ---: | ---: |",
            ]
        )
        if not worst:
            lines.append("| (none) | 0 | 0 | n/a | n/a |")
        else:
            for item in worst:
                lines.append(
                    f"| `{item['date']}` | {item['observed_symbols']} | {item['rows']} | "
                    f"{_fmt_pct(item['observed_rate'])} | {_fmt_pct(item['missing_rate'])} |"
                )

    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Merge prep cleaning_report_batch_*.json chip_source_coverage into report.json and report.md."
    )
    parser.add_argument("--prefix", help="Prep GCS prefix (gs://bucket/prefix or prefix relative to --bucket).")
    parser.add_argument(
        "--bucket",
        default=os.environ.get("GCS_BUCKET_NAME", DEFAULT_BUCKET),
        help=f"GCS bucket when --prefix omits gs:// (default: env GCS_BUCKET_NAME or {DEFAULT_BUCKET}).",
    )
    parser.add_argument(
        "--local-dir",
        type=Path,
        help="Read cleaning_report_batch_*.json from a local directory instead of GCS.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("."),
        help="Directory to write report.json and report.md (default: current directory).",
    )
    parser.add_argument("--worst-n", type=int, default=20, help="Number of worst dates per by_date series (default: 20).")
    parser.add_argument("--timeout", type=int, default=120, help="Per-object timeout in seconds for gcloud storage calls.")
    args = parser.parse_args(argv)

    if not args.prefix and not args.local_dir:
        parser.error("Either --prefix or --local-dir is required.")

    if args.local_dir is not None:
        source_label = str(args.local_dir)
        batch_reports = load_local_cleaning_reports(args.local_dir)
    else:
        source_label = _normalize_gcs_prefix(args.prefix, args.bucket)
        batch_reports = load_gcs_cleaning_reports(args.prefix, bucket=args.bucket, timeout=args.timeout)

    report = aggregate_cleaning_reports(batch_reports, source_label=source_label, worst_n=args.worst_n)
    markdown = render_markdown(report)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    json_path = args.out_dir / "report.json"
    md_path = args.out_dir / "report.md"
    json_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md_path.write_text(markdown, encoding="utf-8")
    print(f"Wrote {json_path} and {md_path} ({report['batches_with_coverage']}/{report['batch_count']} batches)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
