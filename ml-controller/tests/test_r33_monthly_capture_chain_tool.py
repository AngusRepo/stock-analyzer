"""In-memory fake tests for tools/r33_monthly_capture_chain.py (board #113, no network)."""
from __future__ import annotations

from datetime import date, timedelta
import hashlib
import io
import json
from pathlib import Path
import sys
from typing import Any

import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
for _entry in (str(ROOT / "tools"), str(ROOT / "tools" / "release"), str(ROOT / "ml-controller"), str(ROOT / "ml-service")):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import r33_monthly_capture_chain as chain  # noqa: E402


FAKE_BUCKET = "secret-models-bucket-zz99"
FAKE_PROJECT = "proj-secret-xy887766"
FAKE_CTRL_SECRET = "ctrl-tok-supersecret-1111"
FAKE_WORKER_TOKEN = "worker-tok-supersecret-2222"
FAKE_CF_TOKEN = "cf-tok-supersecret-3333"
FAKE_MODAL_ID = "ak-modal-secret-4444"
FAKE_MODAL_SEC = "as-modal-secret-5555"
FAKE_SHA = "a" * 40


def _make_wide_parquet(dates: list[str], *, n_symbols: int = 105) -> bytes:
    data: dict[str, Any] = {"date": dates}
    for idx in range(n_symbols):
        data[f"{1100 + idx}"] = [100.0] * len(dates)
    buf = io.BytesIO()
    pl.DataFrame(data).write_parquet(buf)
    return buf.getvalue()


OFFICIAL_FOREIGN_AMOUNT_COLS = (
    "上市外資及陸資(不含外資自營商)",
    "上櫃外資及陸資(不含自營商)",
)


def _make_inst_amount_parquet(
    dates: list[str],
    *,
    columns: tuple[str, ...] = OFFICIAL_FOREIGN_AMOUNT_COLS,
    nan_otc_indices: set[int] | None = None,
) -> bytes:
    data: dict[str, Any] = {"date": dates}
    nan_set = set(nan_otc_indices or ())
    for col_idx, col_name in enumerate(columns):
        if col_idx == 1 and nan_set:
            data[col_name] = [float("nan") if i in nan_set else 1.5e9 + i * 1e6 for i in range(len(dates))]
        else:
            data[col_name] = [5.0e9 + i * 1e6 for i in range(len(dates))]
    buf = io.BytesIO()
    pl.DataFrame(data).write_parquet(buf)
    return buf.getvalue()


def _build_session_dates(start: str, end: str, count: int) -> list[str]:
    """Generate `count` strictly ascending dates starting at `start` and ending at `end`."""
    assert count >= 3
    start_dt = date.fromisoformat(start)
    end_dt = date.fromisoformat(end)
    out = [start_dt.isoformat()]
    cur = start_dt + timedelta(days=1)
    while len(out) < count - 1:
        if cur.weekday() < 5 and cur < end_dt:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    out.append(end_dt.isoformat())
    return out


class FakeWorld:
    def __init__(
        self,
        tmp_path: Path,
        *,
        today: str = "2027-01-02",
        end_date: str = "2026-12-31",
        run_id: str | None = None,
        holidays: dict[str, str] | None = None,
        sessions: int = 1540,
        aux_overrides: dict[str, str] | None = None,
        rehearsal_preseed: bool = False,
    ):
        self.tmp_path = tmp_path
        self.state_dir = tmp_path / "state"
        self.today_str = today
        self.end_date = end_date
        self.run_id = run_id or chain.default_run_id(end_date)
        self.holidays = dict(holidays if holidays is not None else {"2027-01-01": "開國紀念日"})
        self.sessions = sessions
        self.aux_overrides = dict(aux_overrides or {})

        self.local_head = FAKE_SHA
        self.controller_sha = FAKE_SHA
        self.dirty_files: list[str] = []
        self.active_cd: list[dict[str, Any]] = []
        self.missing_imports: list[str] = []
        self.free_disk = 50 * 1024 * 1024 * 1024

        self.gcs: dict[str, bytes] = {}
        self.gcs_uploads: list[tuple[str, bytes]] = []
        self.gcs_reads: list[str] = []

        self.modal_spawns: list[dict[str, Any]] = []
        self.modal_waits: list[tuple[str, float]] = []
        self.modal_wait_result: dict[str, Any] | None = None
        self.modal_wait_exc: Exception | None = None
        self.next_fc_id = "fc-capture-001"

        self.http_calls: list[tuple[str, str, Any]] = []
        self.http_timeouts: list[tuple[str, str, float]] = []
        self.subprocess_calls: list[tuple[list[str], Path]] = []
        self.sleeps: list[float] = []
        self.now_mono = 0.0

        self.seq_refresh_response: dict[str, Any] | None = None
        self.seq_refresh_exc: Exception | None = None
        self.seq_manifest_after_polls: int = 1
        self._seq_poll_count = 0
        self.seq_manifest_override: dict[str, Any] | None = None

        self.pit_ctl_rc = 0
        self.pit_svc_rc = 0
        self.pit_certified = True
        self.pit_reasons: list[str] = []
        self.pit_capture_root_override: str | None = None
        self.pit_receipt_bytes: bytes | None = None
        self.rehearsal_inventory_result: dict[str, Any] | None = None

        self.readiness_warnings: list[str] = ["l2_pool"]
        self.readiness_selected_prefix_override: str | None = None
        self.readiness_verdict = "ready"
        self.readiness_blocking: list[str] = []
        self.readiness_sessions_override: int | None = None
        self.readiness_pit_status = "pass"
        self.readiness_pit_reasons: list[str] | None = None
        self.readiness_pit_binding_reasons: list[str] = []
        self.readiness_capture_inventory_check: dict[str, Any] | None = None
        self.readiness_transient_failures_left = 0
        self.readiness_exc_sequence: list[Exception | None] = []

        self.health_transient_failures_left = 0
        self.sha_change_after_s5: str | None = None
        self.trigger_response: dict[str, Any] | None = None
        self.trigger_exc: Exception | None = None

        self.env = {
            "GCS_BUCKET_NAME": FAKE_BUCKET,
            "GCP_PROJECT_ID": FAKE_PROJECT,
            "ML_CONTROLLER_URL": "https://ctrl.example.test",
            "ML_CONTROLLER_SECRET": FAKE_CTRL_SECRET,
            "STOCKVISION_WORKER_URL": "https://worker.example.test",
            "STOCKVISION_AUTH_TOKEN": FAKE_WORKER_TOKEN,
            "CF_API_TOKEN": FAKE_CF_TOKEN,
            "MODAL_TOKEN_ID": FAKE_MODAL_ID,
            "MODAL_TOKEN_SECRET": FAKE_MODAL_SEC,
        }

        if rehearsal_preseed:
            self.seed_capture_on_gcs(self.run_id, self.end_date)
            self.seed_claim_on_gcs(self.run_id, self.next_fc_id, self.controller_sha)
            self.seed_sequence_manifest(self.run_id)
            self.seed_pit_receipt_on_gcs(self.run_id)

    def _capture_root(self, run_id: str) -> str:
        return f"{chain.CAPTURE_GCS_PREFIX}/{run_id}"

    def _seq_prefix(self, run_id: str) -> str:
        return f"{chain.SEQUENCE_RUNS_PREFIX}/{run_id}"

    def seed_claim_on_gcs(
        self,
        run_id: str,
        fc_id: str,
        source_sha: str,
        *,
        lanes: list[str] | str | None = None,
    ) -> None:
        claim_path = f"{chain.CLAIM_PREFIX}/{run_id}.json"
        doc: dict[str, Any] = {
            "schema_version": "stockvision-finlab-training-capture-claim-v1",
            "run_id": run_id,
            "capture_prefix": f"{self._capture_root(run_id)}/",
            "function_call_id": fc_id,
            "source_sha": source_sha,
        }
        if lanes is not None:
            doc["lanes"] = lanes
        self.gcs[claim_path] = json.dumps(doc, sort_keys=True).encode("utf-8")

    def seed_capture_on_gcs(
        self,
        run_id: str,
        end_date: str,
        *,
        sessions: int | None = None,
        price_start: str = "2020-05-04",
        broker_start: str = "2020-05-04",
        upload_skipped: int = 0,
        use_gcs_upload_raw: bool = True,
        missing_lanes: set[str] | None = None,
        requested_lanes: list[str] | None = None,
        omit_requested_lanes: bool = False,
        include_inst_amount_files: bool = True,
        inst_amount_dates: list[str] | None = None,
        inst_amount_columns: tuple[str, ...] = OFFICIAL_FOREIGN_AMOUNT_COLS,
        inst_amount_manifest_columns: list[str] | None = None,
        inst_amount_nan_otc_indices: set[int] | None = None,
        drop_inst_amount_files: set[str] | None = None,
        drop_adj_open: bool = False,
    ) -> None:
        n_sess = sessions if sessions is not None else self.sessions
        root = self._capture_root(run_id)
        raw = f"{root}/raw"
        price_root = f"{raw}/daily_price_full_vintage"
        chip_root = f"{raw}/chip_diversity_full_vintage"
        inst_amount_root = f"{raw}/institutional_amount_summary_full_vintage"
        aux_root = f"{raw}/training_auxiliary_full_vintage"
        long_root = f"{raw}/training_long_full_vintage"

        dates = _build_session_dates(price_start, end_date, n_sess)
        close_parquet = _make_wide_parquet(dates)
        mv_parquet = _make_wide_parquet([price_start, end_date], n_symbols=2)
        foreign_parquet = _make_wide_parquet([price_start, end_date], n_symbols=2)
        inst_dates = inst_amount_dates if inst_amount_dates is not None else dates
        inst_amount_parquet = _make_inst_amount_parquet(
            inst_dates,
            columns=inst_amount_columns,
            nan_otc_indices=inst_amount_nan_otc_indices,
        )

        upload_meta = {
            "bucket": FAKE_BUCKET,
            "prefix": root,
            "objects": 1908,
            "total_objects": 1908,
            "skipped_objects": upload_skipped,
        }
        datasets = [
            {"lane": lane, "finlab_rows": 100, "artifacts": [f"{lane}.parquet"]}
            for lane in chain.CAPTURE_LANES
            if lane not in (missing_lanes or set())
        ]
        manifest: dict[str, Any] = {
            "run_id": run_id,
            "backfill_status": "ready",
            "source_key_blockers": [],
            "datasets": datasets,
        }
        if not omit_requested_lanes:
            manifest["requested_lanes"] = (
                list(requested_lanes)
                if requested_lanes is not None
                else [lane for lane in chain.CAPTURE_LANES if lane not in (missing_lanes or set())]
            )
        if use_gcs_upload_raw:
            manifest["gcs_upload_raw"] = upload_meta
        else:
            manifest["gcs_upload"] = upload_meta

        aux_fields = {
            "margin_balance": {"start_date": self.aux_overrides.get("margin", price_start), "end_date": end_date},
            "short_balance": {"start_date": self.aux_overrides.get("short", price_start), "end_date": end_date},
            "pe": {"start_date": self.aux_overrides.get("pe", price_start), "end_date": end_date},
            "pb": {"start_date": self.aux_overrides.get("pb", price_start), "end_date": end_date},
            "dividend_yield": {"start_date": self.aux_overrides.get("dividend_yield", price_start), "end_date": end_date},
        }

        self.gcs[f"{root}/manifest.json"] = json.dumps(manifest).encode("utf-8")
        self.gcs[f"{price_root}/training_calendar.json"] = json.dumps({"start": price_start, "end": end_date}).encode("utf-8")
        self.gcs[f"{price_root}/close.parquet"] = close_parquet
        self.gcs[f"{price_root}/market_value.parquet"] = mv_parquet
        self.gcs[f"{price_root}/adj_close.parquet"] = b"adj-close"
        if not drop_adj_open:
            self.gcs[f"{price_root}/adj_open.parquet"] = b"adj-open"
        self.gcs[f"{price_root}/manifest.json"] = json.dumps({"schema_version": "finlab-adjusted-price-single-capture-v1"}).encode("utf-8")
        self.gcs[f"{chip_root}/foreign_net.parquet"] = foreign_parquet
        dropped = set(drop_inst_amount_files or ())
        if include_inst_amount_files:
            if "buy_amount.parquet" not in dropped:
                self.gcs[f"{inst_amount_root}/buy_amount.parquet"] = inst_amount_parquet
            if "sell_amount.parquet" not in dropped:
                self.gcs[f"{inst_amount_root}/sell_amount.parquet"] = inst_amount_parquet
            if "net_amount.parquet" not in dropped:
                self.gcs[f"{inst_amount_root}/net_amount.parquet"] = inst_amount_parquet
            if "manifest.json" not in dropped:
                self.gcs[f"{inst_amount_root}/manifest.json"] = json.dumps({
                    "schema_version": "finlab-institutional-amount-summary-single-capture-v1",
                    "columns": (
                        list(inst_amount_manifest_columns)
                        if inst_amount_manifest_columns is not None
                        else list(OFFICIAL_FOREIGN_AMOUNT_COLS)
                    ),
                }).encode("utf-8")
        self.gcs[f"{aux_root}/manifest.json"] = json.dumps({"fields": aux_fields}).encode("utf-8")
        self.gcs[f"{long_root}/broker.json"] = json.dumps({"start": broker_start, "end": end_date, "rows": 1000}).encode("utf-8")
        self.gcs[f"{long_root}/holding.json"] = json.dumps({"start": "2023-12-01", "end": end_date, "rows": 500}).encode("utf-8")

    def seed_sequence_manifest(self, run_id: str, manifest: dict[str, Any] | None = None) -> None:
        seq_prefix = self._seq_prefix(run_id)
        doc = manifest if manifest is not None else {
            "schema_version": chain.SEQUENCE_MANIFEST_SCHEMA,
            "status": "ready",
            "output_gcs_prefix": seq_prefix,
            "source": {"source_gcs_prefixes": [f"gs://{FAKE_BUCKET}/{self._capture_root(run_id)}"]},
        }
        self.gcs[f"{seq_prefix}/prep/sequence_manifest.json"] = json.dumps(doc).encode("utf-8")

    def make_pit_receipt_bytes(self, run_id: str, *, certified: bool = True, nonce: str = "v1") -> bytes:
        doc = {
            "receipt": {
                "point_in_time_vintage_certified": certified,
                "contract_version": "pit-availability-v1",
                "contract_sha256": "c" * 64,
                "capture_run_root": self._capture_root(run_id),
                "sequence_gcs_prefix": self._seq_prefix(run_id),
                "sequence_manifest_checksum": "d" * 64,
                "lane_manifests": {"daily_price": "e" * 64},
                "auxiliary_field_captures": {"pe": "f" * 64},
                "revision_mask_sha256": "1" * 64,
                "nonce": nonce,
            }
        }
        return json.dumps(doc, sort_keys=True).encode("utf-8")

    def seed_pit_receipt_on_gcs(self, run_id: str, raw: bytes | None = None) -> None:
        self.gcs[f"{self._capture_root(run_id)}/pit_certification.json"] = raw or self.make_pit_receipt_bytes(run_id)

    def make_deps(self) -> chain.ChainDeps:
        def read_holiday(key: str) -> str | None:
            return self.holidays.get(key.removeprefix("holiday:"))

        def gcs_exists(bucket: str, blob_path: str, timeout: float = 60.0) -> bool:
            assert bucket == FAKE_BUCKET
            assert timeout > 0
            if blob_path.endswith("/prep/sequence_manifest.json") and blob_path not in self.gcs:
                if self.seq_manifest_override is not None:
                    self.gcs[blob_path] = json.dumps(self.seq_manifest_override).encode("utf-8")
            return blob_path in self.gcs

        def gcs_download(bucket: str, blob_path: str, timeout: float = 60.0) -> bytes:
            assert bucket == FAKE_BUCKET
            assert timeout > 0
            self.gcs_reads.append(blob_path)
            if blob_path not in self.gcs:
                raise FileNotFoundError(f"gs://{bucket}/{blob_path} not found")
            return self.gcs[blob_path]

        def gcs_upload_write_once(bucket: str, blob_path: str, data: bytes,
                                  content_type: str = "application/json", timeout: float = 60.0) -> None:
            assert bucket == FAKE_BUCKET
            if blob_path in self.gcs:
                raise chain.WriteOnceConflictError(f"exists:{blob_path}")
            self.gcs[blob_path] = data
            self.gcs_uploads.append((blob_path, data))

        def modal_spawn(payload: dict[str, Any]) -> str:
            self.modal_spawns.append(dict(payload))
            fc_id = self.next_fc_id
            run_id = payload["run_id"]
            self.seed_claim_on_gcs(run_id, fc_id, self.controller_sha)
            return fc_id

        def modal_wait(fc_id: str, timeout_s: float) -> dict[str, Any]:
            self.modal_waits.append((fc_id, timeout_s))
            if self.modal_wait_exc is not None:
                raise self.modal_wait_exc
            if self.modal_wait_result is not None:
                return dict(self.modal_wait_result)
            # Default: capture succeeds and writes files onto GCS
            run_id = self.modal_spawns[-1]["run_id"] if self.modal_spawns else self.run_id
            end_d = self.modal_spawns[-1]["source_end_date"] if self.modal_spawns else self.end_date
            if f"{self._capture_root(run_id)}/manifest.json" not in self.gcs:
                self.seed_capture_on_gcs(run_id, end_d)
            if f"{chain.CLAIM_PREFIX}/{run_id}.json" not in self.gcs:
                self.seed_claim_on_gcs(run_id, fc_id, self.controller_sha)
            return {
                "status": "success",
                "exit_code": 0,
                "backfill_status": "ready",
                "source_key_blockers": [],
                "claim": {
                    "state": "claimed",
                    "claim": {"run_id": run_id, "function_call_id": fc_id, "source_sha": self.controller_sha},
                },
            }

        def http_request(url: str, *, method: str = "GET", body: Any = None,
                         headers: dict[str, str] | None = None, timeout: float = 60.0) -> dict[str, Any]:
            self.http_calls.append((method, url, body))
            self.http_timeouts.append((method, url, timeout))
            if url.endswith("/health"):
                if self.health_transient_failures_left > 0:
                    self.health_transient_failures_left -= 1
                    return {"http_status": 503, "body": {"error": "temporary"}}
                return {
                    "http_status": 200,
                    "body": {"status": "ok", "provenance": {"sourceSha": self.controller_sha}},
                }
            if url.endswith("/finlab/backfill/sequence-refresh"):
                if self.seq_refresh_exc is not None:
                    raise self.seq_refresh_exc
                if self.seq_refresh_response is not None:
                    return dict(self.seq_refresh_response)
                req_run_id = body["run_id"]
                return {
                    "http_status": 200,
                    "body": {
                        "status": "spawned",
                        "output_gcs_prefix": self._seq_prefix(req_run_id),
                        "source_gcs_prefixes": [f"gs://{FAKE_BUCKET}/{self._capture_root(req_run_id)}"],
                    },
                }
            if url.endswith("/walk_forward/oof/r33-readiness"):
                if self.readiness_exc_sequence:
                    exc = self.readiness_exc_sequence.pop(0)
                    if exc is not None:
                        raise exc
                if self.readiness_transient_failures_left > 0:
                    self.readiness_transient_failures_left -= 1
                    return {"http_status": 502, "body": {"error": "bad gateway"}}
                if self.sha_change_after_s5 is not None:
                    self.controller_sha = self.sha_change_after_s5
                selected_prefix = self.readiness_selected_prefix_override or self._seq_prefix(self.run_id)
                sess = self.readiness_sessions_override if self.readiness_sessions_override is not None else self.sessions
                checks_list: list[dict[str, Any]] = [
                    {
                        "name": "sequence_selection",
                        "status": "pass",
                        "selected_sequence_gcs_prefix": selected_prefix,
                        "selected_price_sessions": sess,
                    },
                    {
                        "name": "pit_certification",
                        "status": self.readiness_pit_status,
                        **({"reasons": list(self.readiness_pit_reasons)} if self.readiness_pit_reasons is not None else {}),
                        **({"binding_reasons": list(self.readiness_pit_binding_reasons)} if self.readiness_pit_reasons is not None else {}),
                    },
                ]
                if self.readiness_capture_inventory_check is not None:
                    checks_list.append(dict(self.readiness_capture_inventory_check))
                return {
                    "http_status": 200,
                    "body": {
                        "verdict": self.readiness_verdict,
                        "blocking_checks": list(self.readiness_blocking),
                        "warnings": list(self.readiness_warnings),
                        "checks": checks_list,
                    },
                }
            if "/api/admin/trigger/active8-oof-monthly" in url:
                if self.trigger_exc is not None:
                    raise self.trigger_exc
                if self.trigger_response is not None:
                    return dict(self.trigger_response)
                return {
                    "http_status": 200,
                    "body": {
                        "success": True,
                        "result": f"active8_oof_lifecycle status=spawned cadence=monthly cohort=none run_date={self.end_date}",
                    },
                }
            raise AssertionError(f"unexpected_http_call:{method}:{url}")

        def sleep_fn(seconds: float) -> None:
            self.sleeps.append(seconds)
            self.now_mono += seconds
            self._seq_poll_count += 1
            if self.seq_manifest_after_polls >= 0 and self._seq_poll_count >= self.seq_manifest_after_polls:
                # Seed ready manifest on GCS if a POST was made
                for _m, u, b in self.http_calls:
                    if u.endswith("/finlab/backfill/sequence-refresh") and isinstance(b, dict):
                        rid = b["run_id"]
                        mpath = f"{self._seq_prefix(rid)}/prep/sequence_manifest.json"
                        if mpath not in self.gcs:
                            self.seed_sequence_manifest(rid, self.seq_manifest_override)

        def run_subprocess(argv: list[str], cwd: Path, env: dict[str, str]) -> tuple[int, str, str]:
            self.subprocess_calls.append((list(argv), cwd))
            if "pytest" in argv:
                assert "-k" not in argv, "S4 pytest must never pass -k"
                for arg in argv:
                    if arg.startswith("--junitxml="):
                        Path(arg.split("=", 1)[1]).write_text("<testsuite tests='2' failures='0'/>", encoding="utf-8")
                if cwd.name == "ml-controller":
                    return self.pit_ctl_rc, "2 passed", ""
                return self.pit_svc_rc, "2 passed", ""
            if "services.pit_certification" in argv:
                out_idx = argv.index("--output") + 1
                seq_idx = argv.index("--sequence-prefix") + 1
                seq_pref = argv[seq_idx]
                rid = seq_pref.rsplit("/", 1)[-1]
                out_path = Path(argv[out_idx])
                raw_bytes = self.pit_receipt_bytes or self.make_pit_receipt_bytes(rid, certified=self.pit_certified)
                out_path.write_bytes(raw_bytes)
                cap_root = self.pit_capture_root_override or self._capture_root(rid)
                cli_out = json.dumps({
                    "point_in_time_vintage_certified": self.pit_certified,
                    "reasons": list(self.pit_reasons),
                    "capture_run_root": cap_root,
                })
                return (0 if self.pit_certified else 1), cli_out, ""
            raise AssertionError(f"unexpected_subprocess:{argv}")

        def inspect_capture_inventory(bucket: str, sequence_gcs_prefix: str, run_date: str) -> dict[str, Any]:
            assert bucket == FAKE_BUCKET
            if self.rehearsal_inventory_result is not None:
                return dict(self.rehearsal_inventory_result)
            return {"status": "inventory_ready", "issues": []}

        return chain.ChainDeps(
            env=dict(self.env),
            repo=ROOT,
            today=lambda: self.today_str,
            clock=lambda: self.now_mono,
            sleep=sleep_fn,
            read_holiday=read_holiday,
            local_head=lambda: self.local_head,
            checkout_changes=lambda: list(self.dirty_files),
            active_cd_runs=lambda: list(self.active_cd),
            check_imports=lambda _mods: list(self.missing_imports),
            free_disk_bytes=lambda _path: self.free_disk,
            http_request=http_request,
            gcs_exists=gcs_exists,
            gcs_download_bytes=gcs_download,
            gcs_upload_write_once=gcs_upload_write_once,
            modal_spawn_capture=modal_spawn,
            modal_wait_call=modal_wait,
            run_subprocess=run_subprocess,
            inspect_capture_inventory=inspect_capture_inventory,
            required_price_sessions=lambda: 1532,
            retry_interval_s=30.0,
            sequence_poll_interval_s=60.0,
            sequence_poll_timeout_s=45 * 60.0,
        )


def test_happy_path_s0_to_s5_without_trigger_and_s6_only_with_flag(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-jan-capture"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 0
    # S6 was NOT called without --through-trigger
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)
    assert "--through-trigger" in out
    # Exact 7-key Modal payload
    assert len(world.modal_spawns) == 1
    assert set(world.modal_spawns[0]) == {
        "run_id", "years", "lanes", "source_start_date",
        "training_capture_start_date", "source_end_date", "fundamental_training_fields_only",
    }
    assert world.modal_spawns[0]["years"] == 3
    assert world.modal_spawns[0]["source_start_date"] == "2020-05-04"
    assert world.modal_spawns[0]["training_capture_start_date"] == "2020-05-04"
    assert world.modal_spawns[0]["source_end_date"] == "2026-12-31"
    assert world.modal_spawns[0]["fundamental_training_fields_only"] is True
    assert world.modal_spawns[0]["lanes"] == ",".join(chain.CAPTURE_LANES)

    state = json.loads((world.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    passed_steps = [e["step"] for e in state["events"] if e["status"] == "passed"]
    assert passed_steps == ["S0", "S1", "S2", "S3", "S4", "S5"]

    # Now run with --through-trigger in a fresh state dir -> S0..S6 all pass
    world2 = FakeWorld(tmp_path / "full")
    rc2 = chain.main(
        ["run", "--state-dir", str(world2.state_dir), "--authorization", "wei-go-20270102-full", "--through-trigger"],
        deps=world2.make_deps(),
    )
    out2 = capsys.readouterr().out
    assert rc2 == 0
    trigger_calls = [(m, u) for m, u, _ in world2.http_calls if "/api/admin/trigger/active8-oof-monthly" in u]
    assert trigger_calls == [("POST", "https://worker.example.test/api/admin/trigger/active8-oof-monthly?sync=1&date=2026-12-31")]
    assert chain.DEFAULT_DEPLOY_FREEZE_NOTICE in out2
    state2 = json.loads((world2.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    assert [e["step"] for e in state2["events"] if e["status"] == "passed"] == ["S0", "S1", "S2", "S3", "S4", "S5", "S6"]


@pytest.mark.parametrize("fail_step, expected_rc", [
    ("S0", 10), ("S1", 11), ("S2", 12), ("S3", 13), ("S4", 14), ("S5", 15), ("S6", 16),
])
def test_every_step_fail_stop_exits_10_plus_n_and_never_calls_later_steps(tmp_path, capsys, fail_step, expected_rc):
    world = FakeWorld(tmp_path / fail_step)
    if fail_step == "S0":
        world.dirty_files = ["ml-controller/services/payload_builder.py"]
    elif fail_step == "S1":
        world.modal_wait_result = {
            "status": "error", "exit_code": 2, "backfill_status": "partial_failed",
            "source_key_blockers": [{"lane": "revenue", "reason": "missing"}],
            "claim": {"state": "claimed", "claim": {"function_call_id": world.next_fc_id, "source_sha": FAKE_SHA}},
        }
    elif fail_step == "S2":
        world.aux_overrides["pe"] = "2020-06-01"
    elif fail_step == "S3":
        world.seq_refresh_response = {"http_status": 200, "body": {"status": "skipped", "reason": "disabled"}}
    elif fail_step == "S4":
        world.pit_certified = False
        world.pit_reasons = ["test_not_passed:T4"]
    elif fail_step == "S5":
        world.readiness_selected_prefix_override = "universal/sequence_long/runs/finlab-v4-3y-r33full-20261101"
    elif fail_step == "S6":
        world.sha_change_after_s5 = "b" * 40

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-failtest", "--through-trigger"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == expected_rc
    assert f"STOPPED at {fail_step}:" in out

    # Strictly verify NO later step's fake was ever called!
    step_idx = chain.STEP_NUM[fail_step]
    if step_idx < 1:
        assert world.modal_spawns == []
    if step_idx < 2:
        assert not any(p.endswith("/manifest.json") for p in world.gcs_reads)
    if step_idx < 3:
        assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)
    if step_idx < 4:
        assert world.subprocess_calls == []
        assert world.gcs_uploads == []
    if step_idx < 5:
        assert not any(u.endswith("/walk_forward/oof/r33-readiness") for _, u, _ in world.http_calls)
    if step_idx < 6:
        assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)


def test_s1_resume_reconnects_existing_call_with_zero_respawn(tmp_path):
    world = FakeWorld(tmp_path)
    # Seed state as if run 1 passed S0, spawned fc-saved-777, and was interrupted before wait completed.
    world.seed_claim_on_gcs(world.run_id, "fc-saved-777", FAKE_SHA)
    world.seed_capture_on_gcs(world.run_id, world.end_date)
    store = chain.ChainStateStore(world.state_dir, env=world.env, bucket_name=FAKE_BUCKET)
    store.init_new(
        run_id=world.run_id,
        end_date=world.end_date,
        authorization="wei-go-20270102-resume",
        rehearsal=False,
        through_trigger=False,
    )
    ev_path = world.state_dir / "s0_preflight.json"
    ev_sha = chain._write_json(ev_path, {"ok": True}, env=world.env, bucket_name=FAKE_BUCKET)
    store.append_event({
        "step": "S0", "run_id": world.run_id, "authorization": "wei-go-20270102-resume",
        "started_at": "2027-01-02T01:00:00Z", "finished_at": "2027-01-02T01:00:01Z",
        "status": "passed", "reason": None,
        "evidence_files": {"s0_preflight.json": ev_sha},
        "details": {"source_sha": FAKE_SHA},
    })
    store.append_event({
        "step": "S1", "run_id": world.run_id, "authorization": "wei-go-20270102-resume",
        "started_at": "2027-01-02T01:00:02Z", "finished_at": "2027-01-02T01:00:02Z",
        "status": "spawned", "reason": None, "evidence_files": {},
        "details": {"function_call_id": "fc-saved-777"},
    })
    world.modal_wait_result = {
        "status": "success", "exit_code": 0, "backfill_status": "ready", "source_key_blockers": [],
        "claim": {
            "state": "reentered",
            "claim": {"run_id": world.run_id, "function_call_id": "fc-saved-777", "source_sha": FAKE_SHA},
        },
    }

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume"],
        deps=world.make_deps(),
    )
    assert rc == 0
    assert world.modal_spawns == []
    assert world.modal_waits == [("fc-saved-777", chain.CAPTURE_WAIT_TIMEOUT_S)]


def test_s1_failed_refuses_same_run_id_and_refuses_new_run_id_without_new_authorization(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    world.modal_wait_result = {
        "status": "error", "exit_code": 2, "backfill_status": "partial_failed",
        "source_key_blockers": [{"lane": "broker_flow_diversity"}],
        "claim": {"state": "claimed", "claim": {"function_call_id": world.next_fc_id, "source_sha": FAKE_SHA}},
    }
    rc1 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-try1"],
        deps=world.make_deps(),
    )
    assert rc1 == 11
    assert len(world.modal_spawns) == 1

    # 1. Resuming same run_id after S1 failure MUST be rejected with 0 new spawns.
    world.modal_wait_result = None
    rc2 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume"],
        deps=world.make_deps(),
    )
    out2 = capsys.readouterr().out
    assert rc2 == 11
    assert "s1_failed_run_id_cannot_be_reused" in out2
    assert len(world.modal_spawns) == 1

    # 2. Switching to new run_id (...b) with SAME authorization MUST be rejected.
    new_run_id = f"{world.run_id}b"
    rc3 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--run-id", new_run_id, "--authorization", "wei-go-20270102-try1"],
        deps=world.make_deps(),
    )
    out3 = capsys.readouterr().out
    assert rc3 == 10
    assert "new_run_id_requires_new_authorization" in out3
    assert len(world.modal_spawns) == 1

    # 3. Switching to new run_id (...b) with NEW authorization succeeds cleanly.
    world.run_id = new_run_id
    world.next_fc_id = "fc-capture-002"
    rc4 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--run-id", new_run_id, "--authorization", "wei-go-20270102-try2"],
        deps=world.make_deps(),
    )
    assert rc4 == 0
    assert len(world.modal_spawns) == 2
    assert world.modal_spawns[-1]["run_id"] == new_run_id


def test_s3_skips_post_when_ready_and_never_reposts_after_timeout_and_stops_on_skipped(tmp_path, capsys):
    # (a) Manifest already ready -> 0 POSTs
    world_ready = FakeWorld(tmp_path / "ready")
    world_ready.seed_sequence_manifest(world_ready.run_id)
    rc_ready = chain.main(
        ["run", "--state-dir", str(world_ready.state_dir), "--authorization", "wei-go-20270102-s3a"],
        deps=world_ready.make_deps(),
    )
    assert rc_ready == 0
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world_ready.http_calls)

    # (b) Timeout on first run -> stops at S3 (exit 13); resume polls without a second POST!
    world_to = FakeWorld(tmp_path / "timeout")
    world_to.seq_manifest_after_polls = -1  # never appears during run 1
    rc_to1 = chain.main(
        ["run", "--state-dir", str(world_to.state_dir), "--authorization", "wei-go-20270102-s3b"],
        deps=world_to.make_deps(),
    )
    out_to1 = capsys.readouterr().out
    assert rc_to1 == 13
    assert "sequence_manifest_timeout" in out_to1
    post_count_1 = sum(1 for _, u, _ in world_to.http_calls if u.endswith("/finlab/backfill/sequence-refresh"))
    assert post_count_1 == 1

    # Manifest arrives during resume polling -> 0 second POST!
    world_to.seq_manifest_after_polls = 1
    world_to._seq_poll_count = 0
    rc_to2 = chain.main(
        ["run", "--state-dir", str(world_to.state_dir), "--resume"],
        deps=world_to.make_deps(),
    )
    assert rc_to2 == 0
    post_count_2 = sum(1 for _, u, _ in world_to.http_calls if u.endswith("/finlab/backfill/sequence-refresh"))
    assert post_count_2 == 1

    # (c) Controller returns skipped -> stops immediately at S3 (exit 13)
    world_skip = FakeWorld(tmp_path / "skip")
    world_skip.seq_refresh_response = {
        "http_status": 200,
        "body": {"status": "skipped", "reason": "tail_daily_price_adjusted_ohlc_label_contract_missing"},
    }
    rc_skip = chain.main(
        ["run", "--state-dir", str(world_skip.state_dir), "--authorization", "wei-go-20270102-s3c"],
        deps=world_skip.make_deps(),
    )
    out_skip = capsys.readouterr().out
    assert rc_skip == 13
    assert "tail_daily_price_adjusted_ohlc_label_contract_missing" in out_skip


def test_s4_write_once_conflict_stops_identical_passes_and_uncertified_stops(tmp_path, capsys):
    # (a) Conflict with DIFFERENT bytes -> stops at S4 (exit 14), existing GCS bytes preserved!
    world_diff = FakeWorld(tmp_path / "diff")
    other_bytes = world_diff.make_pit_receipt_bytes(world_diff.run_id, nonce="existing-other")
    world_diff.seed_pit_receipt_on_gcs(world_diff.run_id, raw=other_bytes)
    world_diff.pit_receipt_bytes = world_diff.make_pit_receipt_bytes(world_diff.run_id, nonce="new-different")
    rc_diff = chain.main(
        ["run", "--state-dir", str(world_diff.state_dir), "--authorization", "wei-go-20270102-s4a"],
        deps=world_diff.make_deps(),
    )
    out_diff = capsys.readouterr().out
    assert rc_diff == 14
    assert "pit_receipt_write_once_conflict" in out_diff
    assert world_diff.gcs[f"{chain.CAPTURE_GCS_PREFIX}/{world_diff.run_id}/pit_certification.json"] == other_bytes

    # (b) Existing object with IDENTICAL bytes -> passes S4
    world_same = FakeWorld(tmp_path / "same")
    same_bytes = world_same.make_pit_receipt_bytes(world_same.run_id, nonce="same")
    world_same.seed_pit_receipt_on_gcs(world_same.run_id, raw=same_bytes)
    world_same.pit_receipt_bytes = same_bytes
    rc_same = chain.main(
        ["run", "--state-dir", str(world_same.state_dir), "--authorization", "wei-go-20270102-s4b"],
        deps=world_same.make_deps(),
    )
    assert rc_same == 0

    # (c) certified=false -> stops at S4 (exit 14), 0 uploads
    world_bad = FakeWorld(tmp_path / "bad")
    world_bad.pit_certified = False
    world_bad.pit_reasons = ["contract_not_approved"]
    rc_bad = chain.main(
        ["run", "--state-dir", str(world_bad.state_dir), "--authorization", "wei-go-20270102-s4c"],
        deps=world_bad.make_deps(),
    )
    assert rc_bad == 14
    assert world_bad.gcs_uploads == []


def test_s5_prefix_mismatch_stops_and_warnings_do_not_block(tmp_path, capsys):
    # Warnings recorded & printed without blocking
    world_warn = FakeWorld(tmp_path / "warn")
    world_warn.readiness_warnings = ["l2_pool"]
    rc_warn = chain.main(
        ["run", "--state-dir", str(world_warn.state_dir), "--authorization", "wei-go-20270102-s5a"],
        deps=world_warn.make_deps(),
    )
    out_warn = capsys.readouterr().out
    assert rc_warn == 0
    assert "l2_pool" in out_warn
    state = json.loads((world_warn.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    s5_ev = [e for e in state["events"] if e["step"] == "S5" and e["status"] == "passed"][-1]
    assert s5_ev["details"]["warnings"] == ["l2_pool"]

    # Selected prefix mismatch -> stops at S5 (exit 15)
    world_bad = FakeWorld(tmp_path / "bad")
    world_bad.readiness_selected_prefix_override = "universal/sequence_long/runs/finlab-v4-3y-r33full-20261204"
    rc_bad = chain.main(
        ["run", "--state-dir", str(world_bad.state_dir), "--authorization", "wei-go-20270102-s5b", "--through-trigger"],
        deps=world_bad.make_deps(),
    )
    assert rc_bad == 15
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world_bad.http_calls)


def test_s6_stops_when_controller_source_sha_changes_before_trigger(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    world.sha_change_after_s5 = "f" * 40
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-s6", "--through-trigger"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 16
    assert "controller_source_sha_changed" in out
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)


def test_end_date_calculation_excludes_weekends_and_kv_holidays():
    holidays_jan = {"holiday:2027-01-01": "開國紀念日"}
    assert chain.resolve_end_date("2027-01-02", read_holiday=holidays_jan.get) == "2026-12-31"

    holidays_dec = {"holiday:2026-12-25": "行憲紀念日"}
    assert chain.resolve_end_date("2026-12-26", read_holiday=holidays_dec.get) == "2026-12-24"


def test_output_and_state_never_leak_bucket_project_or_secrets(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    # Deliberately echo secrets/bucket/project in a warning to verify sanitization catches everything!
    world.readiness_warnings = [
        f"l2_pool bucket={FAKE_BUCKET} proj={FAKE_PROJECT} tok={FAKE_CTRL_SECRET} wtok={FAKE_WORKER_TOKEN}"
    ]
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-redact", "--through-trigger"],
        deps=world.make_deps(),
    )
    captured = capsys.readouterr()
    assert rc == 0

    all_text = [captured.out, captured.err]
    for p in sorted(world.state_dir.rglob("*.json")):
        all_text.append(p.read_text(encoding="utf-8"))
    combined = "\n".join(all_text)

    for forbidden in (
        FAKE_BUCKET,
        FAKE_PROJECT,
        FAKE_CTRL_SECRET,
        FAKE_WORKER_TOKEN,
        FAKE_CF_TOKEN,
        FAKE_MODAL_ID,
        FAKE_MODAL_SEC,
    ):
        assert forbidden not in combined, f"Leaked sensitive token in output/state: {forbidden}"
    assert "<models-bucket>" in combined


def test_rehearsal_mode_zero_writes_and_forbids_through_trigger(tmp_path, capsys):
    world = FakeWorld(
        tmp_path,
        today="2026-12-14",
        end_date=chain.REHEARSAL_END_DATE,
        run_id=chain.REHEARSAL_RUN_ID,
        rehearsal_preseed=True,
    )
    # Combining --rehearsal and --through-trigger MUST be rejected immediately
    rc_bad = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--rehearsal", "--through-trigger"],
        deps=world.make_deps(),
    )
    assert rc_bad == 2
    assert world.http_calls == [] and world.modal_spawns == [] and world.gcs_uploads == []

    # Pure --rehearsal runs S0..S5 with ZERO writes / spawns / trigger calls
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--rehearsal"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert "0 cloud writes" in out
    assert world.modal_spawns == []
    assert world.gcs_uploads == []
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)


def test_plan_read_only_readonly_retries_and_no_skip_or_force_flags(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    world.health_transient_failures_left = 2  # max 2 retries -> 3rd attempt succeeds
    rc_plan = chain.main(["plan", "--state-dir", str(world.state_dir)], deps=world.make_deps())
    out_plan = capsys.readouterr().out
    assert rc_plan == 0
    parsed = json.loads(out_plan)
    assert parsed["read_only"] is True
    assert parsed["end_date"] == "2026-12-31"
    assert parsed["run_id"] == "finlab-v4-3y-r33full-20261231"
    assert "<models-bucket>" in parsed["capture_prefix"]
    assert FAKE_BUCKET not in out_plan
    assert world.sleeps == [30.0, 30.0]
    assert world.modal_spawns == [] and world.gcs_uploads == []

    # --skip and --force must NOT exist on the CLI
    parser = chain.build_parser()
    for forbidden_flag in ("--skip", "--force"):
        with pytest.raises(SystemExit) as exc:
            parser.parse_args(["run", "--state-dir", str(world.state_dir), forbidden_flag])
        assert exc.value.code == 2


def test_resume_reverify_detects_tampered_evidence_and_stops(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    rc1 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-tamper"],
        deps=world.make_deps(),
    )
    assert rc1 == 0
    # Tamper with S0 evidence file before resuming for S6
    (world.state_dir / "s0_preflight.json").write_text('{"tampered": true}\n', encoding="utf-8")
    rc2 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume", "--through-trigger"],
        deps=world.make_deps(),
    )
    out2 = capsys.readouterr().out
    assert rc2 == 10
    assert "resume_evidence_sha_mismatch" in out2
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)


def test_s1_persists_function_call_id_to_state_before_waiting(tmp_path):
    world = FakeWorld(tmp_path)
    deps = world.make_deps()
    orig_wait = deps.modal_wait_call
    seen_in_state_before_wait: list[str] = []

    def verifying_wait(fc_id: str, timeout_s: float) -> dict[str, Any]:
        # Must already be persisted on disk BEFORE wait executes!
        state_now = json.loads((world.state_dir / "chain_state.json").read_text(encoding="utf-8"))
        spawned_ids = [
            (e.get("details") or {}).get("function_call_id")
            for e in state_now["events"]
            if e.get("step") == "S1" and e.get("status") == "spawned"
        ]
        seen_in_state_before_wait.extend(spawned_ids)
        return orig_wait(fc_id, timeout_s)

    deps.modal_wait_call = verifying_wait
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-persist"],
        deps=deps,
    )
    assert rc == 0
    assert seen_in_state_before_wait == [world.next_fc_id]


@pytest.mark.parametrize("bad_case, marker", [
    ("sessions", "sessions_insufficient"),
    ("skipped", "gcs_upload_skipped_nonzero"),
    ("adj_open", "missing_sequence_inputs"),
    ("aux_late", "aux_daily_starts_after_price"),
])
def test_s2_capture_check_failures_stop_at_12_and_list_source_starts(tmp_path, capsys, bad_case, marker):
    world = FakeWorld(tmp_path / bad_case)
    if bad_case == "sessions":
        world.seed_capture_on_gcs(world.run_id, world.end_date, sessions=1500)
    elif bad_case == "skipped":
        world.seed_capture_on_gcs(world.run_id, world.end_date, upload_skipped=1)
    elif bad_case == "adj_open":
        world.seed_capture_on_gcs(world.run_id, world.end_date, drop_adj_open=True)
    elif bad_case == "aux_late":
        world.aux_overrides["pe"] = "2020-07-01"
        world.seed_capture_on_gcs(world.run_id, world.end_date)

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-s2bad"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 12
    assert marker in out
    assert "source_starts=" in out
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)


def test_f1_s6_parses_real_string_and_dict_rejects_malformed_and_blocks_double_post(tmp_path, capsys):
    # (a) Dict result format remains supported alongside real Dec string format
    world_dict = FakeWorld(tmp_path / "dict")
    world_dict.trigger_response = {
        "http_status": 200,
        "body": {"success": True, "result": {"cadence": "monthly", "status": "spawned"}},
    }
    rc_dict = chain.main(
        ["run", "--state-dir", str(world_dict.state_dir), "--authorization", "wei-go-20270102-f1dict", "--through-trigger"],
        deps=world_dict.make_deps(),
    )
    out_dict = capsys.readouterr().out
    assert rc_dict == 0
    assert chain.DEFAULT_DEPLOY_FREEZE_NOTICE in out_dict

    # (b) Malformed string result fails at S6 (exit 16)
    for bad_result in (
        "active8_oof_lifecycle status=spawned cohort=none",
        "active8_oof_lifecycle status=pending cadence=monthly cohort=none",
        "",
    ):
        world_bad = FakeWorld(tmp_path / f"bad_{abs(hash(bad_result))}")
        world_bad.trigger_response = {"http_status": 200, "body": {"success": True, "result": bad_result}}
        rc_bad = chain.main(
            ["run", "--state-dir", str(world_bad.state_dir), "--authorization", "wei-go-20270102-f1bad", "--through-trigger"],
            deps=world_bad.make_deps(),
        )
        assert rc_bad == 16

    # (c) Anti-double-POST: S6 POST times out -> `trigger_attempted` persisted BEFORE POST ->
    #     --resume --through-trigger STOPS at S6 (exit 16) and NEVER sends a 2nd POST!
    world_to = FakeWorld(tmp_path / "timeout")
    world_to.trigger_exc = TimeoutError("worker trigger read timed out")
    rc1 = chain.main(
        ["run", "--state-dir", str(world_to.state_dir), "--authorization", "wei-go-20270102-f1to", "--through-trigger"],
        deps=world_to.make_deps(),
    )
    assert rc1 == 16
    trigger_posts_1 = sum(1 for _, u, _ in world_to.http_calls if "/api/admin/trigger/active8-oof-monthly" in u)
    assert trigger_posts_1 == 1

    world_to.trigger_exc = None
    rc2 = chain.main(
        ["run", "--state-dir", str(world_to.state_dir), "--resume", "--through-trigger"],
        deps=world_to.make_deps(),
    )
    out2 = capsys.readouterr().out
    assert rc2 == 16
    assert "trigger_already_attempted_inspect_scheduler_run_log" in out2
    trigger_posts_2 = sum(1 for _, u, _ in world_to.http_calls if "/api/admin/trigger/active8-oof-monthly" in u)
    assert trigger_posts_2 == 1


def test_f2_s1_wait_connection_error_is_nonterminal_and_resume_reconnects_zero_respawn(tmp_path, capsys):
    world = FakeWorld(tmp_path)
    world.modal_wait_exc = ConnectionError("grpc stream reset")
    rc1 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-f2wait"],
        deps=world.make_deps(),
    )
    out1 = capsys.readouterr().out
    assert rc1 == 11
    assert "STOPPED at S1: modal_wait_interrupted:ConnectionError" in out1
    assert len(world.modal_spawns) == 1

    state1 = json.loads((world.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    s1_statuses = [e["status"] for e in state1["events"] if e["step"] == "S1"]
    assert s1_statuses == ["spawned", "wait_interrupted"]
    assert "failed" not in s1_statuses

    # Resume reconnects via FunctionCall.from_id (modal_wait_call) with 0 new spawns!
    world.modal_wait_exc = None
    rc2 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume"],
        deps=world.make_deps(),
    )
    assert rc2 == 0
    assert len(world.modal_spawns) == 1
    assert world.modal_waits[-1] == (world.next_fc_id, chain.CAPTURE_WAIT_TIMEOUT_S)


def test_f3_s3_post_timeout_records_post_attempted_and_resume_never_reposts(tmp_path):
    world = FakeWorld(tmp_path)
    world.seq_refresh_exc = TimeoutError("sequence-refresh gateway timeout")
    rc1 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-f3to"],
        deps=world.make_deps(),
    )
    assert rc1 == 13
    s3_posts_1 = sum(1 for _, u, _ in world.http_calls if u.endswith("/finlab/backfill/sequence-refresh"))
    assert s3_posts_1 == 1

    state1 = json.loads((world.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    assert any(e["step"] == "S3" and e["status"] == "post_attempted" for e in state1["events"])

    # Server finished spawning despite timeout; manifest arrives during resume polling -> 0 second POST!
    world.seq_refresh_exc = None
    world.seq_manifest_after_polls = 1
    world._seq_poll_count = 0
    rc2 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume"],
        deps=world.make_deps(),
    )
    assert rc2 == 0
    s3_posts_2 = sum(1 for _, u, _ in world.http_calls if u.endswith("/finlab/backfill/sequence-refresh"))
    assert s3_posts_2 == 1


def test_s1_to_s4_cleanups(tmp_path, capsys):
    # S1: no hardcoded GCP project ID literal in tools/r33_monthly_capture_chain.py
    src = (ROOT / "tools" / "r33_monthly_capture_chain.py").read_text(encoding="utf-8")
    assert "gen-lang-client-" not in src

    # S2: ACTIVE_CD_STATUSES covers all GitHub in-flight states
    assert {"in_progress", "waiting", "queued", "requested", "pending"}.issubset(chain.ACTIVE_CD_STATUSES)

    # S3: plan requires --state-dir (never silently checks /tmp)
    parser = chain.build_parser()
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["plan"])
    assert exc.value.code == 2

    # S4: custom --run-id must start with default_run_id(end_date)
    world = FakeWorld(tmp_path)
    rc_bad = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-s4bad",
         "--run-id", "finlab-v4-3y-r33full-20261204"],
        deps=world.make_deps(),
    )
    out_bad = capsys.readouterr().out
    assert rc_bad == 10
    assert "run_id_date_prefix_mismatch" in out_bad

    # Valid suffixed run-id (e.g. ...b) passes S0 prefix check
    world_b = FakeWorld(tmp_path / "suffix", run_id="finlab-v4-3y-r33full-20261231b")
    rc_b = chain.main(
        ["run", "--state-dir", str(world_b.state_dir), "--authorization", "wei-go-20270102-s4ok",
         "--run-id", "finlab-v4-3y-r33full-20261231b"],
        deps=world_b.make_deps(),
    )
    assert rc_b == 0


# ---------------------------------------------------------------------------
# SPEC 附錄「12/23 補」tests (board #113): 12/04 6-lane rehearsal compatibility,
# strict live-mode 7-lane fail-closed, 7th-lane fixtures, S4/S5 boundaries,
# and REQUIRED_IMPORTS completeness.
# ---------------------------------------------------------------------------

LEGACY_SIX_LANES = [
    lane for lane in chain.CAPTURE_LANES if lane != "institutional_amount_summary"
]


def _make_real_schema_pit_receipt(
    run_id: str,
    *,
    end_date: str,
    include_seventh_lane: bool,
    certified: bool,
    daily_price_sha: str = "1" * 64,
) -> bytes:
    """Receipt matching ml-controller/services/pit_certification.py:302-323 schema."""
    root = f"{chain.CAPTURE_GCS_PREFIX}/{run_id}/raw"
    lanes: dict[str, Any] = {
        "daily_price": {"manifests": {f"{root}/daily_price_full_vintage/manifest.json": daily_price_sha}},
        "chip_diversity": {
            "manifests": {f"{root}/chip_diversity_full_vintage/manifest.json": "2" * 64},
            "auxiliary_fields": {
                "margin_balance": {"capture_manifest_sha256": "3" * 64},
                "short_balance": {"capture_manifest_sha256": "3" * 64},
            },
        },
        "revenue": {"auxiliary_fields": {"revenue": {"capture_manifest_sha256": "4" * 64}}},
        "fundamental_factor_diversity": {"auxiliary_fields": {"pe": {"capture_manifest_sha256": "5" * 64}}},
        "training_shareholding": {"manifests": {f"{root}/training_long_full_vintage/holding.json": "6" * 64}},
        "broker_flow_diversity": {"manifests": {f"{root}/training_long_full_vintage/broker.json": "7" * 64}},
    }
    if include_seventh_lane:
        lanes["institutional_amount_summary"] = {"manifests": {}}
    doc = {
        "receipt": {
            "schema_version": "pit-vintage-certification-v1",
            "contract_version": "pit-availability-contract-v1",
            "contract_sha256": "c" * 64,
            "capture": {
                "capture_id": run_id,
                "business_date": end_date,
                "sequence_manifest_checksum": "d" * 64,
                "inventory_status": "blocked" if include_seventh_lane and not certified else "inventory_ready",
                "inventory_issues": 7 if include_seventh_lane and not certified else 0,
            },
            "lanes": lanes,
            "revision_masks": {"eps": {"file": "eps_mask.json", "sha256": "9" * 64, "cells": 1442, "verified": True}},
            "point_in_time_vintage_certified": certified,
            "reasons": (
                ["capture_inventory_not_ready", "lane_manifest_unbound:institutional_amount_summary"]
                if not certified
                else []
            ),
        },
        "receipt_sha256": "0" * 64,
    }
    return json.dumps(doc, sort_keys=True).encode("utf-8")


def _seed_legacy_1204_rehearsal_world(
    tmp_path: Path,
    *,
    claim_lanes: list[str] | str | None = None,
    readiness_blocking: list[str] | None = None,
) -> FakeWorld:
    """Build a realistic offline 2026-12-04 6-lane archive matching live GCS + post-12/17 controller."""
    world = FakeWorld(
        tmp_path,
        today="2026-12-23",
        end_date=chain.REHEARSAL_END_DATE,
        run_id=chain.REHEARSAL_RUN_ID,
        holidays={},
        sessions=1606,
        rehearsal_preseed=False,
    )
    world.seed_capture_on_gcs(
        world.run_id,
        world.end_date,
        sessions=1606,
        missing_lanes={"institutional_amount_summary"},
        requested_lanes=LEGACY_SIX_LANES,
        include_inst_amount_files=False,
    )
    world.seed_claim_on_gcs(world.run_id, world.next_fc_id, world.controller_sha, lanes=claim_lanes)
    world.seed_sequence_manifest(world.run_id)

    # Remote archived 12/04 receipt (certified under 6-lane contract) vs local 7-lane CLI run
    world.seed_pit_receipt_on_gcs(
        world.run_id,
        raw=_make_real_schema_pit_receipt(
            world.run_id,
            end_date=world.end_date,
            include_seventh_lane=False,
            certified=True,
        ),
    )
    world.pit_certified = False
    world.pit_reasons = ["capture_inventory_not_ready", "lane_manifest_unbound:institutional_amount_summary"]
    world.pit_receipt_bytes = _make_real_schema_pit_receipt(
        world.run_id,
        end_date=world.end_date,
        include_seventh_lane=True,
        certified=False,
    )
    seventh_prefix = f"{chain.CAPTURE_GCS_PREFIX}/{world.run_id}/raw/institutional_amount_summary_full_vintage"
    seventh_issues = [
        {"code": "manifest_missing", "path": f"{seventh_prefix}/manifest.json"},
        {"code": "object_missing", "path": f"{seventh_prefix}/buy_amount.parquet"},
        {"code": "object_missing", "path": f"{seventh_prefix}/sell_amount.parquet"},
        {"code": "object_missing", "path": f"{seventh_prefix}/net_amount.parquet"},
    ]
    world.rehearsal_inventory_result = {"status": "blocked", "issues": seventh_issues}

    # Live controller r33-readiness response on 12/04 after commit 44f540850 (#753)
    blocking = list(readiness_blocking) if readiness_blocking is not None else ["pit_certification"]
    world.readiness_verdict = "not_ready"
    world.readiness_blocking = blocking
    world.readiness_warnings = ["capture_inventory", "l2_pool"] if "capture_inventory" not in blocking else ["l2_pool"]
    world.readiness_pit_status = "fail"
    world.readiness_pit_reasons = ["lane_manifest_unbound:institutional_amount_summary", "receipt_flag_not_derived"]
    world.readiness_pit_binding_reasons = []
    world.readiness_capture_inventory_check = {
        "name": "capture_inventory",
        "status": "fail" if "capture_inventory" in blocking else "warn",
        "inventory": {"status": "blocked", "issues": seventh_issues},
    }
    return world


def test_required_imports_include_modal_and_gcs_and_missing_stops_at_s0(tmp_path, capsys):
    for expected in (
        "polars",
        "pytest",
        "torch",
        "neuralforecast",
        "httpx",
        "modal",
        "google.cloud.storage",
        "google.api_core.exceptions",
    ):
        assert expected in chain.REQUIRED_IMPORTS

    for missing_mod in ("modal", "google.cloud.storage", "google.api_core.exceptions", "httpx"):
        world = FakeWorld(tmp_path / missing_mod.replace(".", "_"))
        world.missing_imports = [missing_mod]
        rc = chain.main(
            ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-imp"],
            deps=world.make_deps(),
        )
        out = capsys.readouterr().out
        assert rc == 10
        assert f"STOPPED at S0: missing_python_imports:{missing_mod}" in out
        assert world.modal_spawns == []
        assert world.gcs_reads == []


@pytest.mark.parametrize("claim_lanes, blocking", [
    (None, ["pit_certification"]),
    (None, ["capture_inventory", "pit_certification"]),
    (LEGACY_SIX_LANES, ["pit_certification"]),
    (",".join(LEGACY_SIX_LANES), ["pit_certification"]),
])
def test_rehearsal_1204_six_lane_archive_completes_s0_to_s5_and_prints_unverified_lanes_last_line(
    tmp_path, capsys, claim_lanes, blocking,
):
    world = _seed_legacy_1204_rehearsal_world(
        tmp_path,
        claim_lanes=claim_lanes,
        readiness_blocking=blocking,
    )
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--rehearsal"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert world.modal_spawns == []
    assert world.gcs_uploads == []
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in world.http_calls)

    # Last non-empty line MUST print rehearsal_unverified_lanes=[institutional_amount_summary]
    # and MUST NOT claim full / all-lanes pass.
    lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
    last_line = lines[-1]
    assert "rehearsal_unverified_lanes=[institutional_amount_summary]" in last_line
    assert "partial" in last_line
    assert "rehearsal passed" not in last_line
    assert "全部通過" not in out

    # State & step evidence explicitly record unverified lanes
    state = json.loads((world.state_dir / "chain_state.json").read_text(encoding="utf-8"))
    assert state["rehearsal_unverified_lanes"] == ["institutional_amount_summary"]
    assert [e["step"] for e in state["events"] if e["status"] == "passed"] == ["S0", "S1", "S2", "S3", "S4", "S5"]

    s2_ev = json.loads((world.state_dir / "s2_capture_check.json").read_text(encoding="utf-8"))
    assert s2_ev["rehearsal_unverified_lanes"] == ["institutional_amount_summary"]
    assert s2_ev["institutional_amount_summary_check"]["checked"] is False

    s4_ev = json.loads((world.state_dir / "s4_pit_receipt_summary.json").read_text(encoding="utf-8"))
    assert s4_ev["rehearsal_unverified_lanes"] == ["institutional_amount_summary"]
    assert s4_ev["uploaded"] is False


def test_rehearsal_resume_preserves_unverified_lanes_across_s4_s5_and_final_line(tmp_path, capsys):
    world = _seed_legacy_1204_rehearsal_world(tmp_path)
    world.pit_svc_rc = 1  # fail first run at S4 after S2 passed
    rc1 = chain.main(["run", "--state-dir", str(world.state_dir), "--rehearsal"], deps=world.make_deps())
    assert rc1 == 14
    capsys.readouterr()

    world.pit_svc_rc = 0
    rc2 = chain.main(["run", "--state-dir", str(world.state_dir), "--rehearsal", "--resume"], deps=world.make_deps())
    out2 = capsys.readouterr().out
    assert rc2 == 0
    last_line = [ln.strip() for ln in out2.splitlines() if ln.strip()][-1]
    assert "rehearsal_unverified_lanes=[institutional_amount_summary]" in last_line
    assert "rehearsal passed" not in last_line


def test_rehearsal_stops_at_s2_when_lanes_unregistered_mismatched_unknown_or_missing_produced(tmp_path, capsys):
    # (a) Neither claim nor manifest registers lanes -> MUST stop at S2 (never infer from datasets)
    w_none = _seed_legacy_1204_rehearsal_world(tmp_path / "none")
    w_none.seed_capture_on_gcs(
        w_none.run_id,
        w_none.end_date,
        sessions=1606,
        missing_lanes={"institutional_amount_summary"},
        omit_requested_lanes=True,
        include_inst_amount_files=False,
    )
    rc_none = chain.main(["run", "--state-dir", str(w_none.state_dir), "--rehearsal"], deps=w_none.make_deps())
    out_none = capsys.readouterr().out
    assert rc_none == 12
    assert "rehearsal_registered_lanes_missing" in out_none

    # (b) Claim lanes disagree with manifest requested_lanes -> MUST stop at S2
    w_mis = _seed_legacy_1204_rehearsal_world(
        tmp_path / "mismatch",
        claim_lanes=["daily_price", "chip_diversity"],
    )
    rc_mis = chain.main(["run", "--state-dir", str(w_mis.state_dir), "--rehearsal"], deps=w_mis.make_deps())
    out_mis = capsys.readouterr().out
    assert rc_mis == 12
    assert "rehearsal_registered_lanes_mismatch" in out_mis

    # (c) Unknown lane registered in claim -> MUST stop at S2
    w_unk = _seed_legacy_1204_rehearsal_world(
        tmp_path / "unknown",
        claim_lanes=[*LEGACY_SIX_LANES, "bogus_lane"],
    )
    rc_unk = chain.main(["run", "--state-dir", str(w_unk.state_dir), "--rehearsal"], deps=w_unk.make_deps())
    out_unk = capsys.readouterr().out
    assert rc_unk == 12
    assert "rehearsal_registered_lanes_unknown" in out_unk

    # (d) Registered lane missing from produced datasets -> MUST stop at S2
    w_prod = _seed_legacy_1204_rehearsal_world(tmp_path / "missing_prod")
    w_prod.seed_capture_on_gcs(
        w_prod.run_id,
        w_prod.end_date,
        sessions=1606,
        missing_lanes={"institutional_amount_summary", "revenue"},
        requested_lanes=LEGACY_SIX_LANES,
        include_inst_amount_files=False,
    )
    rc_prod = chain.main(["run", "--state-dir", str(w_prod.state_dir), "--rehearsal"], deps=w_prod.make_deps())
    out_prod = capsys.readouterr().out
    assert rc_prod == 12
    assert "missing_lanes=revenue" in out_prod


def test_live_mode_still_stops_at_s2_on_1204_six_lane_archive(tmp_path, capsys):
    """SPEC 附錄 #3: live (non-rehearsal) mode MUST still fail-closed at S2 on a 12/04 6-lane capture."""
    world = FakeWorld(
        tmp_path,
        today="2026-12-05",
        end_date=chain.REHEARSAL_END_DATE,
        run_id=chain.REHEARSAL_RUN_ID,
        holidays={},
        sessions=1606,
    )
    # Pre-seed the 12/04 6-lane capture output produced when modal_wait returns
    def modal_wait_returns_6_lane(fc_id: str, timeout_s: float) -> dict[str, Any]:
        world.modal_waits.append((fc_id, timeout_s))
        world.seed_capture_on_gcs(
            world.run_id,
            world.end_date,
            sessions=1606,
            missing_lanes={"institutional_amount_summary"},
            requested_lanes=LEGACY_SIX_LANES,
            include_inst_amount_files=False,
        )
        return {
            "status": "success",
            "exit_code": 0,
            "backfill_status": "ready",
            "source_key_blockers": [],
            "claim": {
                "state": "claimed",
                "claim": {"run_id": world.run_id, "function_call_id": fc_id, "source_sha": world.controller_sha},
            },
        }

    deps = world.make_deps()
    deps.modal_wait_call = modal_wait_returns_6_lane

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20261205-live6lane"],
        deps=deps,
    )
    out = capsys.readouterr().out
    assert rc == 12
    assert "STOPPED at S2:" in out
    assert "missing_lanes=institutional_amount_summary" in out
    assert "institutional_amount_summary_missing_files=" in out
    # Must NOT advance to S3+
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)
    assert world.subprocess_calls == []


# SPEC 附錄 #4: 4 fixed-fixture tests for the 7th lane in S2
def test_s2_seventh_lane_normal_fixture_passes(tmp_path):
    world = FakeWorld(tmp_path)
    world.seed_capture_on_gcs(world.run_id, world.end_date)
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-l7ok"],
        deps=world.make_deps(),
    )
    assert rc == 0
    s2_ev = json.loads((world.state_dir / "s2_capture_check.json").read_text(encoding="utf-8"))
    l7 = s2_ev["institutional_amount_summary_check"]
    assert l7["checked"] is True
    assert l7["missing_files"] == []
    assert l7["columns"] == list(OFFICIAL_FOREIGN_AMOUNT_COLS)
    assert l7["start_date"] == "2020-05-04"
    assert l7["end_date"] == "2026-12-31"
    assert l7["covered_sessions"] == 1540


@pytest.mark.parametrize("missing_file", [
    "manifest.json",
    "buy_amount.parquet",
    "sell_amount.parquet",
    "net_amount.parquet",
])
def test_s2_seventh_lane_missing_file_fixture_stops_at_s2(tmp_path, capsys, missing_file):
    world = FakeWorld(tmp_path / missing_file.replace(".", "_"))
    world.seed_capture_on_gcs(
        world.run_id,
        world.end_date,
        drop_inst_amount_files={missing_file},
    )
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-l7miss"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 12
    assert "institutional_amount_summary_missing_files=" in out
    assert missing_file in out
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)


@pytest.mark.parametrize("short_kind, marker", [
    ("late_start", "source_starts_after_expected:institutional_amount_summary"),
    ("short_end", "institutional_amount_summary_end_date_short"),
    ("few_sessions", "institutional_amount_summary_sessions_insufficient"),
])
def test_s2_seventh_lane_insufficient_dates_fixture_stops_at_s2(tmp_path, capsys, short_kind, marker):
    world = FakeWorld(tmp_path / short_kind)
    if short_kind == "late_start":
        # Starts on 2020-06-01 (> 2020-05-04) even with >= 1532 sessions
        short_dates = _build_session_dates("2020-06-01", world.end_date, 1540)
        world.seed_capture_on_gcs(world.run_id, world.end_date, inst_amount_dates=short_dates)
    elif short_kind == "short_end":
        # Ends on 2026-12-20 (< 2026-12-31)
        short_dates = _build_session_dates("2020-05-04", "2026-12-20", 1540)
        world.seed_capture_on_gcs(world.run_id, world.end_date, inst_amount_dates=short_dates)
    else:
        # Start and end dates match, but 30 OTC rows are NaN -> only 1510 finite sessions < 1532
        world.seed_capture_on_gcs(
            world.run_id,
            world.end_date,
            inst_amount_nan_otc_indices=set(range(10, 40)),
        )

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-l7date"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 12
    assert marker in out
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)


@pytest.mark.parametrize("col_case, marker", [
    ("parquet_foreign_dealer", "institutional_amount_summary_columns_mismatch"),
    ("parquet_stock_symbols", "institutional_amount_summary_columns_mismatch"),
    ("manifest_wrong_columns", "institutional_amount_summary_manifest_columns_mismatch"),
])
def test_s2_seventh_lane_wrong_columns_fixture_stops_at_s2(tmp_path, capsys, col_case, marker):
    world = FakeWorld(tmp_path / col_case)
    if col_case == "parquet_foreign_dealer":
        world.seed_capture_on_gcs(
            world.run_id,
            world.end_date,
            inst_amount_columns=(
                "上市外資及陸資(不含外資自營商)",
                "上櫃外資及陸資合計",
            ),
        )
    elif col_case == "parquet_stock_symbols":
        world.seed_capture_on_gcs(
            world.run_id,
            world.end_date,
            inst_amount_columns=("1100", "1101"),
        )
    else:
        world.seed_capture_on_gcs(
            world.run_id,
            world.end_date,
            inst_amount_manifest_columns=[
                "上市外資及陸資(不含外資自營商)",
                "上櫃外資自營商",
            ],
        )

    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-l7col"],
        deps=world.make_deps(),
    )
    out = capsys.readouterr().out
    assert rc == 12
    assert marker in out
    assert not any(u.endswith("/finlab/backfill/sequence-refresh") for _, u, _ in world.http_calls)


def test_rehearsal_s4_and_s5_remain_fail_closed_on_non_unverified_gaps(tmp_path, capsys):
    # (a) S4: extra non-unverified PIT reason (test_not_passed:T4) MUST stop at S4 (exit 14)
    w_s4_reason = _seed_legacy_1204_rehearsal_world(tmp_path / "s4_reason")
    w_s4_reason.pit_reasons = [
        "capture_inventory_not_ready",
        "lane_manifest_unbound:institutional_amount_summary",
        "test_not_passed:T4",
    ]
    assert chain.main(["run", "--state-dir", str(w_s4_reason.state_dir), "--rehearsal"], deps=w_s4_reason.make_deps()) == 14
    capsys.readouterr()

    # (b) S4: inventory issue outside institutional_amount_summary MUST stop at S4 (exit 14)
    w_s4_inv = _seed_legacy_1204_rehearsal_world(tmp_path / "s4_inv")
    w_s4_inv.rehearsal_inventory_result = {
        "status": "blocked",
        "issues": [
            {"code": "manifest_missing", "path": f"{chain.CAPTURE_GCS_PREFIX}/{w_s4_inv.run_id}/raw/institutional_amount_summary_full_vintage/manifest.json"},
            {"code": "field_content_checksum_mismatch", "path": f"{chain.CAPTURE_GCS_PREFIX}/{w_s4_inv.run_id}/raw/daily_price_full_vintage/close.parquet"},
        ],
    }
    rc_s4_inv = chain.main(["run", "--state-dir", str(w_s4_inv.state_dir), "--rehearsal"], deps=w_s4_inv.make_deps())
    out_s4_inv = capsys.readouterr().out
    assert rc_s4_inv == 14
    assert "rehearsal_pit_inventory_issues_outside_unverified_lanes" in out_s4_inv

    # (c) S4: verified lane manifest hash drift between local and remote MUST stop at S4 (exit 14)
    w_s4_drift = _seed_legacy_1204_rehearsal_world(tmp_path / "s4_drift")
    w_s4_drift.pit_receipt_bytes = _make_real_schema_pit_receipt(
        w_s4_drift.run_id,
        end_date=w_s4_drift.end_date,
        include_seventh_lane=True,
        certified=False,
        daily_price_sha="f" * 64,
    )
    rc_s4_drift = chain.main(["run", "--state-dir", str(w_s4_drift.state_dir), "--rehearsal"], deps=w_s4_drift.make_deps())
    out_s4_drift = capsys.readouterr().out
    assert rc_s4_drift == 14
    assert "rehearsal_pit_receipt_binding_mismatch" in out_s4_drift

    # (d) S5: non-unverified blocking check (profile_roster) MUST stop at S5 (exit 15)
    w_s5_blk = _seed_legacy_1204_rehearsal_world(
        tmp_path / "s5_blk",
        readiness_blocking=["profile_roster", "pit_certification"],
    )
    rc_s5_blk = chain.main(["run", "--state-dir", str(w_s5_blk.state_dir), "--rehearsal"], deps=w_s5_blk.make_deps())
    assert rc_s5_blk == 15
    capsys.readouterr()

    # (e) S5: pit_certification has binding_reasons or non-unverified reason MUST stop at S5 (exit 15)
    w_s5_pit = _seed_legacy_1204_rehearsal_world(tmp_path / "s5_pit")
    w_s5_pit.readiness_pit_binding_reasons = ["lane_manifest_changed:daily_price"]
    assert chain.main(["run", "--state-dir", str(w_s5_pit.state_dir), "--rehearsal"], deps=w_s5_pit.make_deps()) == 15
    capsys.readouterr()

    # (f) S5: capture_inventory has issue outside institutional_amount_summary MUST stop at S5 (exit 15)
    w_s5_inv = _seed_legacy_1204_rehearsal_world(
        tmp_path / "s5_inv",
        readiness_blocking=["capture_inventory", "pit_certification"],
    )
    w_s5_inv.readiness_capture_inventory_check = {
        "name": "capture_inventory",
        "status": "fail",
        "inventory": {
            "status": "blocked",
            "issues": [
                {"code": "object_missing", "path": f"{chain.CAPTURE_GCS_PREFIX}/{w_s5_inv.run_id}/raw/chip_diversity_full_vintage/foreign_net.parquet"},
            ],
        },
    }
    rc_s5_inv = chain.main(["run", "--state-dir", str(w_s5_inv.state_dir), "--rehearsal"], deps=w_s5_inv.make_deps())
    out_s5_inv = capsys.readouterr().out
    assert rc_s5_inv == 15
    assert "readiness_capture_inventory_issues_outside_unverified_lanes" in out_s5_inv


def test_rehearsal_real_pit_certification_derive_and_verify_receipt_integration(tmp_path, capsys):
    """Offline integration with REAL services.pit_certification.certify + verify_receipt on 12/04 6-lane receipt."""
    from services import pit_certification as pc
    from pit_certification_fixture import approve, inventory as make_inv, passed_tests

    contract = approve(pc.load_contract())
    run_id = chain.REHEARSAL_RUN_ID
    end_date = chain.REHEARSAL_END_DATE
    cap_root = f"{chain.CAPTURE_GCS_PREFIX}/{run_id}"
    raw_root = f"{cap_root}/raw"

    # Build a 6-lane archived 12/04 receipt (certified BEFORE #753 added institutional_amount_summary)
    inv_7 = make_inv(capture_id=run_id, business_date=end_date, run=cap_root)
    inv_6 = {
        **inv_7,
        "manifest_sha256": {
            k: v
            for k, v in inv_7["manifest_sha256"].items()
            if not k.endswith("/institutional_amount_summary_full_vintage/manifest.json")
        },
        "status": "inventory_ready",
        "issues": [],
    }
    archived_receipt = pc.certify(contract=contract, inventory=inv_6, tests=passed_tests())
    # Simulate 12/05 archive state: remove 7th lane and mark certified as it was sealed on 12/05
    archived_receipt["lanes"].pop("institutional_amount_summary", None)
    archived_receipt["reasons"] = []
    archived_receipt["point_in_time_vintage_certified"] = True
    archived_attached = pc.attach(archived_receipt)

    # Now run REAL post-12/17 verify_receipt (as S5 r33-readiness does on live controller!)
    real_s5_pit = pc.verify_receipt(archived_attached, contract)
    assert real_s5_pit["certified"] is False
    assert real_s5_pit["reasons"] == [
        "lane_manifest_unbound:institutional_amount_summary",
        "receipt_flag_not_derived",
    ]

    # Now run REAL post-12/17 certify on blocked 6-lane inventory (as S4 CLI does on live HEAD!)
    inv_6_blocked = {
        **inv_6,
        "status": "blocked",
        "issues": [
            {"code": "manifest_missing", "path": f"{raw_root}/institutional_amount_summary_full_vintage/manifest.json"},
            {"code": "object_missing", "path": f"{raw_root}/institutional_amount_summary_full_vintage/net_amount.parquet"},
        ],
    }
    real_s4_receipt = pc.certify(contract=contract, inventory=inv_6_blocked, tests=passed_tests())
    assert real_s4_receipt["point_in_time_vintage_certified"] is False
    assert real_s4_receipt["reasons"] == [
        "capture_inventory_not_ready",
        "lane_manifest_unbound:institutional_amount_summary",
    ]
    real_s4_attached = pc.attach(real_s4_receipt)

    world = _seed_legacy_1204_rehearsal_world(tmp_path)
    world.seed_pit_receipt_on_gcs(run_id, raw=json.dumps(archived_attached, sort_keys=True).encode("utf-8"))
    world.pit_certified = real_s4_receipt["point_in_time_vintage_certified"]
    world.pit_reasons = list(real_s4_receipt["reasons"])
    world.pit_receipt_bytes = json.dumps(real_s4_attached, sort_keys=True).encode("utf-8")
    world.rehearsal_inventory_result = inv_6_blocked
    world.readiness_pit_status = "fail"
    world.readiness_pit_reasons = list(real_s5_pit["reasons"])
    world.readiness_pit_binding_reasons = []
    world.readiness_capture_inventory_check = {
        "name": "capture_inventory",
        "status": "warn",
        "inventory": inv_6_blocked,
    }

    rc = chain.main(["run", "--state-dir", str(world.state_dir), "--rehearsal"], deps=world.make_deps())
    out = capsys.readouterr().out
    assert rc == 0
    last_line = [ln.strip() for ln in out.splitlines() if ln.strip()][-1]
    assert "rehearsal_unverified_lanes=[institutional_amount_summary]" in last_line
    assert "partial" in last_line
    assert world.modal_spawns == [] and world.gcs_uploads == []


# ---------------------------------------------------------------------------
# CR r1 fixes: F1 (S5 readiness timeout >= 300s, no retry on timeout),
# S1 (formal-mode S4/S5 fail-closed on 7th-lane PIT gap),
# S2 (S4 upload-then-resume SHA reuse), S3 (SA email redaction).
# ---------------------------------------------------------------------------


def test_f1_s5_readiness_uses_long_timeout_and_does_not_retry_timeout_but_retries_5xx_and_connect(tmp_path, capsys):
    import httpx

    assert chain.READINESS_TIMEOUT_S >= 300.0
    assert chain.HTTP_READ_TIMEOUT_S == 60.0

    # (a) Happy path: S5 passes timeout >= 300s (600s) while /health stays at 60s
    world_ok = FakeWorld(tmp_path / "ok")
    rc_ok = chain.main(
        ["run", "--state-dir", str(world_ok.state_dir), "--authorization", "wei-go-20270102-f1ok"],
        deps=world_ok.make_deps(),
    )
    assert rc_ok == 0
    s5_timeouts = [t for _, u, t in world_ok.http_timeouts if u.endswith("/walk_forward/oof/r33-readiness")]
    health_timeouts = [t for _, u, t in world_ok.http_timeouts if u.endswith("/health")]
    assert s5_timeouts and all(t >= 300.0 for t in s5_timeouts)
    assert s5_timeouts == [chain.READINESS_TIMEOUT_S]
    assert health_timeouts == [chain.HTTP_READ_TIMEOUT_S]

    # (b) Client-side timeout (TimeoutError and httpx.ReadTimeout) MUST NOT retry (attempts == 1, 0 sleeps)
    for tag, timeout_exc in (
        ("builtin_timeout", TimeoutError("readiness timed out")),
        ("httpx_read_timeout", httpx.ReadTimeout("readiness read timed out")),
    ):
        world_to = FakeWorld(tmp_path / tag)
        world_to.seed_sequence_manifest(world_to.run_id)
        world_to.readiness_exc_sequence = [timeout_exc, timeout_exc, timeout_exc]
        rc_to = chain.main(
            ["run", "--state-dir", str(world_to.state_dir), "--authorization", f"wei-go-20270102-{tag[:4]}"],
            deps=world_to.make_deps(),
        )
        out_to = capsys.readouterr().out
        assert rc_to == 15
        assert "readiness_request_failed" in out_to
        s5_attempts = sum(1 for _, u, _ in world_to.http_calls if u.endswith("/walk_forward/oof/r33-readiness"))
        assert s5_attempts == 1
        assert world_to.sleeps == []

    # (c) 5xx and ConnectionError MUST STILL retry and succeed
    world_5xx = FakeWorld(tmp_path / "retry5xx")
    world_5xx.seed_sequence_manifest(world_5xx.run_id)
    world_5xx.readiness_transient_failures_left = 1
    rc_5xx = chain.main(
        ["run", "--state-dir", str(world_5xx.state_dir), "--authorization", "wei-go-20270102-r5xx"],
        deps=world_5xx.make_deps(),
    )
    assert rc_5xx == 0
    assert sum(1 for _, u, _ in world_5xx.http_calls if u.endswith("/walk_forward/oof/r33-readiness")) == 2
    assert world_5xx.sleeps == [30.0]

    world_conn = FakeWorld(tmp_path / "retryconn")
    world_conn.seed_sequence_manifest(world_conn.run_id)
    world_conn.readiness_exc_sequence = [ConnectionError("connection reset")]
    rc_conn = chain.main(
        ["run", "--state-dir", str(world_conn.state_dir), "--authorization", "wei-go-20270102-rcon"],
        deps=world_conn.make_deps(),
    )
    assert rc_conn == 0
    assert sum(1 for _, u, _ in world_conn.http_calls if u.endswith("/walk_forward/oof/r33-readiness")) == 2
    assert world_conn.sleeps == [30.0]


def test_formal_mode_stops_at_s4_and_s5_on_seventh_lane_pit_gap(tmp_path, capsys):
    """CR r1 suggestion #1: formal (non-rehearsal) mode MUST stop at S4 and S5 on 7th-lane PIT gaps."""
    seventh_prefix = f"{chain.CAPTURE_GCS_PREFIX}/finlab-v4-3y-r33full-20261231/raw/institutional_amount_summary_full_vintage"
    seventh_issues = [{"code": "manifest_missing", "path": f"{seventh_prefix}/manifest.json"}]

    # (a) Formal mode S4 receives lane_manifest_unbound:institutional_amount_summary -> MUST stop at S4 (exit 14)
    w_s4 = FakeWorld(tmp_path / "formal_s4")
    w_s4.pit_certified = False
    w_s4.pit_reasons = ["capture_inventory_not_ready", "lane_manifest_unbound:institutional_amount_summary"]
    w_s4.rehearsal_inventory_result = {"status": "blocked", "issues": seventh_issues}
    rc_s4 = chain.main(
        ["run", "--state-dir", str(w_s4.state_dir), "--authorization", "wei-go-20270102-fs4"],
        deps=w_s4.make_deps(),
    )
    out_s4 = capsys.readouterr().out
    assert rc_s4 == 14
    assert "lane_manifest_unbound:institutional_amount_summary" in out_s4
    assert w_s4.gcs_uploads == []

    # (b) Formal mode S5 receives pit_certification fail for 7th lane -> MUST stop at S5 (exit 15)
    w_s5 = FakeWorld(tmp_path / "formal_s5")
    w_s5.readiness_verdict = "not_ready"
    w_s5.readiness_blocking = ["pit_certification"]
    w_s5.readiness_pit_status = "fail"
    w_s5.readiness_pit_reasons = ["lane_manifest_unbound:institutional_amount_summary", "receipt_flag_not_derived"]
    w_s5.readiness_pit_binding_reasons = []
    w_s5.readiness_capture_inventory_check = {
        "name": "capture_inventory",
        "status": "warn",
        "inventory": {"status": "blocked", "issues": seventh_issues},
    }
    rc_s5 = chain.main(
        ["run", "--state-dir", str(w_s5.state_dir), "--authorization", "wei-go-20270102-fs5", "--through-trigger"],
        deps=w_s5.make_deps(),
    )
    assert rc_s5 == 15
    assert not any("/api/admin/trigger/active8-oof-monthly" in u for _, u, _ in w_s5.http_calls)

    # (c) Defense-in-depth: even if context has rehearsal_unverified_lanes populated on a live runner,
    #     _run_s4 and _run_s5 MUST still ignore it and fail closed because self.rehearsal is False!
    w_def = FakeWorld(tmp_path / "formal_defense")
    w_def.pit_certified = False
    w_def.pit_reasons = ["capture_inventory_not_ready", "lane_manifest_unbound:institutional_amount_summary"]
    w_def.rehearsal_inventory_result = {"status": "blocked", "issues": seventh_issues}
    w_def.readiness_verdict = "not_ready"
    w_def.readiness_blocking = ["pit_certification"]
    w_def.readiness_pit_status = "fail"
    w_def.readiness_pit_reasons = ["lane_manifest_unbound:institutional_amount_summary", "receipt_flag_not_derived"]
    w_def.readiness_pit_binding_reasons = []
    w_def.readiness_capture_inventory_check = {
        "name": "capture_inventory",
        "status": "warn",
        "inventory": {"status": "blocked", "issues": seventh_issues},
    }
    runner = chain.MonthlyCaptureChainRunner(
        deps=w_def.make_deps(),
        state_dir=w_def.state_dir,
        authorization="wei-go-20270102-fdef",
        end_date_arg=None,
        run_id_arg=None,
        resume=False,
        rehearsal=False,
        through_trigger=False,
    )
    runner.store.init_new(
        run_id=w_def.run_id,
        end_date=w_def.end_date,
        authorization="wei-go-20270102-fdef",
        rehearsal=False,
        through_trigger=False,
    )
    runner.context["rehearsal_unverified_lanes"] = ["institutional_amount_summary"]
    with pytest.raises(chain.StepStopped) as exc_s4:
        runner._run_s4(end_date=w_def.end_date, run_id=w_def.run_id)
    assert exc_s4.value.step == "S4"
    with pytest.raises(chain.StepStopped) as exc_s5:
        runner._run_s5(end_date=w_def.end_date, run_id=w_def.run_id)
    assert exc_s5.value.step == "S5"


def test_s4_upload_interrupted_before_pass_resume_reuses_prior_upload_despite_new_generated_at(tmp_path):
    """CR r1 suggestion #2: interrupting after S4 upload before pass is recorded must resume cleanly."""
    world = FakeWorld(tmp_path)
    r1_bytes = world.make_pit_receipt_bytes(world.run_id, nonce="gen-t1")
    r2_bytes = world.make_pit_receipt_bytes(world.run_id, nonce="gen-t2")
    assert r1_bytes != r2_bytes
    world.pit_receipt_bytes = r1_bytes

    deps1 = world.make_deps()
    orig_download = deps1.gcs_download_bytes
    fail_once = {"triggered": False}

    def fail_readback_once(bucket: str, blob_path: str, timeout: float = 60.0) -> bytes:
        if blob_path.endswith("/pit_certification.json") and not fail_once["triggered"]:
            fail_once["triggered"] = True
            raise RuntimeError("interrupted_after_upload_before_pass")
        return orig_download(bucket, blob_path, timeout)

    deps1.gcs_download_bytes = fail_readback_once
    rc1 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-s4res"],
        deps=deps1,
    )
    assert rc1 == 14
    assert len(world.gcs_uploads) == 1

    # Resume generates a new receipt with different generated_at (nonce) but identical bindings ->
    # MUST reuse the prior uploaded receipt (matching upload_attempted sha) with 0 new uploads!
    world.pit_receipt_bytes = r2_bytes
    rc2 = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--resume"],
        deps=world.make_deps(),
    )
    assert rc2 == 0
    assert len(world.gcs_uploads) == 1
    s4_summary = json.loads((world.state_dir / "s4_pit_receipt_summary.json").read_text(encoding="utf-8"))
    assert s4_summary["upload_outcome"] == "reused_prior_upload"
    assert s4_summary["local_sha256"] == hashlib.sha256(r1_bytes).hexdigest()


def test_sanitize_redacts_gcp_service_account_emails_in_errors_and_state(tmp_path, capsys):
    """CR r1 suggestion #3: GCS 403 error messages carrying SA emails must never leak to stdout or state."""
    sa_iam = f"capture-runner@{FAKE_PROJECT}.iam.gserviceaccount.com"
    sa_compute = "1234567890-compute@developer.gserviceaccount.com"

    redacted = chain.sanitize_text(
        f"403 GET https://storage.googleapis.com/{FAKE_BUCKET}: {sa_iam} and {sa_compute} lack storage.objects.get",
        env={"GCS_BUCKET_NAME": FAKE_BUCKET, "GCP_PROJECT_ID": FAKE_PROJECT},
        bucket_name=FAKE_BUCKET,
    )
    assert sa_iam not in redacted
    assert sa_compute not in redacted
    assert FAKE_BUCKET not in redacted
    assert FAKE_PROJECT not in redacted
    assert redacted.count("<service-account>") == 2

    world = FakeWorld(tmp_path)
    deps = world.make_deps()

    def gcs_403(bucket: str, blob_path: str, timeout: float = 60.0) -> bytes:
        raise PermissionError(f"403 {sa_iam} does not have storage.objects.get access to {bucket}/{blob_path}")

    deps.gcs_download_bytes = gcs_403
    rc = chain.main(
        ["run", "--state-dir", str(world.state_dir), "--authorization", "wei-go-20270102-sa403"],
        deps=deps,
    )
    captured = capsys.readouterr()
    assert rc == 12
    combined = "\n".join(
        [captured.out, captured.err]
        + [p.read_text(encoding="utf-8") for p in sorted(world.state_dir.rglob("*.json"))]
    )
    assert sa_iam not in combined
    assert FAKE_BUCKET not in combined
    assert "<service-account>" in combined
