"""Comprehensive tests for R33 auto-promotion engine, policy, cutover IO, router, and CLI lock (board#838).

Covers all 8 SPEC §5 P2 acceptance test groups plus snapshot hash parity against Node/Worker,
H1/H2 verification & rollback transitions, mid-way unwind, and FastAPI router contracts.
All external I/O (KV, GCS, Learning/Paper/Ops D1, Worker merged config) is in-memory fakes.
"""
from __future__ import annotations

from argparse import Namespace
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import types

import pytest

ROOT = Path(__file__).resolve().parents[2]
for entry in (str(ROOT / "ml-controller"), str(ROOT / "tools"), str(ROOT / "tools" / "release")):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import r33_cutover_switch as cli_tool  # noqa: E402
from services import r33_auto_promotion as engine  # noqa: E402
from services import r33_cutover_io as cutover_io  # noqa: E402
from services import r33_switch  # noqa: E402
from services.active8_paper_admission import KEY as ADMISSION_KEY, RUNTIME_SCHEMA  # noqa: E402
from services.paired_nav_journal import digest  # noqa: E402
from services.paper_strategy_mode import R33_MODE  # noqa: E402
from services.r33_crossfit_serving import table_bytes  # noqa: E402
from services.r33_monthly_lifecycle import BUNDLE_PREFIX  # noqa: E402
from test_r33_l4_equal7 import _calibration  # noqa: E402
from test_r33_switch import (  # noqa: E402
    NOW,
    OLD,
    RUNTIME_KEY,
    _bundle,
    _inputs,
    _nonregression,
    _oof_checks_report,
    _sanity,
)


# ── In-memory fake GCS / D1 / KV test harness ──


class FakePreconditionFailed(Exception):
    code = 412


class FakeNotFound(Exception):
    code = 404


class FakeBlob:
    def __init__(self, bucket: "FakeBucket", name: str):
        self._bucket = bucket
        self.name = name
        self.generation: int | None = None

    def exists(self) -> bool:
        return self.name in self._bucket.objects

    def reload(self) -> None:
        if self.name not in self._bucket.objects:
            raise FakeNotFound(self.name)
        self.generation = self._bucket.generations[self.name]

    def upload_from_string(self, data: bytes | str, content_type: str | None = None, if_generation_match=None) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        cur_gen = self._bucket.generations.get(self.name, 0)
        if if_generation_match is not None and cur_gen != if_generation_match:
            raise FakePreconditionFailed(f"gen mismatch: {cur_gen} != {if_generation_match}")
        new_gen = self._bucket.next_gen()
        self._bucket.objects[self.name] = raw
        self._bucket.generations[self.name] = new_gen
        self._bucket.write_log.append(self.name)
        self.generation = new_gen

    def download_as_bytes(self) -> bytes:
        if self.name not in self._bucket.objects:
            raise FakeNotFound(self.name)
        if self._bucket.on_read is not None:
            return self._bucket.on_read(self.name, self._bucket.objects[self.name])
        return self._bucket.objects[self.name]

    def download_as_text(self) -> str:
        return self.download_as_bytes().decode("utf-8")

    def delete(self, if_generation_match=None) -> None:
        if self.name not in self._bucket.objects:
            raise FakeNotFound(self.name)
        cur_gen = self._bucket.generations[self.name]
        if if_generation_match is not None and cur_gen != if_generation_match:
            raise FakePreconditionFailed(f"delete gen mismatch: {cur_gen} != {if_generation_match}")
        del self._bucket.objects[self.name]
        del self._bucket.generations[self.name]


class FakeBucket:
    def __init__(self, name: str = "stockvision-models"):
        self.name = name
        self.objects: dict[str, bytes] = {}
        self.generations: dict[str, int] = {}
        self.write_log: list[str] = []
        self._gen = 0
        self.on_read = None

    def next_gen(self) -> int:
        self._gen += 1
        return self._gen

    def blob(self, name: str) -> FakeBlob:
        b = FakeBlob(self, name)
        if name in self.generations:
            b.generation = self.generations[name]
        return b

    def seed_json(self, path: str, obj: dict) -> str:
        raw = json.dumps(obj, sort_keys=True).encode("utf-8")
        self.objects[path] = raw
        self.generations[path] = self.next_gen()
        return hashlib.sha256(raw).hexdigest()

    def seed_bytes(self, path: str, raw: bytes) -> str:
        self.objects[path] = bytes(raw)
        self.generations[path] = self.next_gen()
        return hashlib.sha256(raw).hexdigest()


class FakeLearningD1:
    def __init__(self, *, pointer: dict, selection_rows: list[dict], has_auto_table: bool = True):
        self.pointer = dict(pointer)
        self.ensemble_rows: dict[str, dict] = {}
        self.selection_rows = [dict(r) for r in selection_rows]
        self.auto_rows: dict[str, dict] = {}
        self.has_auto_table = has_auto_table
        self.write_log: list[str] = []

    def query(self, sql: str, params: list) -> list[dict]:
        s = " ".join(sql.split())
        if "sqlite_master" in s:
            if self.has_auto_table and params and params[0] == engine.AUTO_PROMOTION_TABLE:
                return [{"name": engine.AUTO_PROMOTION_TABLE}]
            return []
        if "FROM r33_auto_promotion_v1" in s:
            if not self.has_auto_table:
                raise RuntimeError("no such table: r33_auto_promotion_v1")
            if "WHERE cohort_id=?" in s:
                row = self.auto_rows.get(params[0])
                return [dict(row)] if row else []
            if "WHERE status IN" in s:
                active = [r for r in self.auto_rows.values() if r["status"] in engine.ACTIVE_D1_STATUSES]
                active.sort(key=lambda r: r["updated_at"], reverse=True)
                return [dict(r) for r in active[:1]]
            all_rows = sorted(self.auto_rows.values(), key=lambda r: r["updated_at"], reverse=True)
            return [dict(r) for r in all_rows[:10]]
        if "FROM r33_roster_selection_v1" in s:
            if "WHERE cohort_id = ?" in s:
                rows = [r for r in self.selection_rows if r.get("cohort_id") == params[0]]
                rows.sort(key=lambda r: r.get("created_at", ""), reverse=True)
                return [dict(r) for r in rows[:1]]
            if "WHERE cohort_id != ?" in s:
                rows = [r for r in self.selection_rows if r.get("cohort_id") != params[0]]
                rows.sort(
                    key=lambda r: (r.get("knowledge_cutoff_date", ""), r.get("created_at", "")),
                    reverse=True,
                )
                return [dict(r) for r in rows[:20]]
            rows = sorted(
                self.selection_rows,
                key=lambda r: (r.get("knowledge_cutoff_date", ""), r.get("created_at", "")),
                reverse=True,
            )
            return [dict(r) for r in rows[:1]]
        if "FROM active8_ensemble_pointer_v1" in s:
            return [dict(self.pointer)]
        if "FROM active8_ensemble_artifacts_v1" in s:
            if "WHERE cohort_id IS NOT NULL AND cohort_id != ?" in s:
                rows = [
                    r for r in self.ensemble_rows.values()
                    if r.get("cohort_id") and r.get("cohort_id") != params[0]
                ]
                rows.sort(key=lambda r: r.get("created_at", ""), reverse=True)
                return [dict(r) for r in rows[:20]]
            row = self.ensemble_rows.get(params[0])
            return [dict(row)] if row else []
        raise AssertionError(f"Unexpected learning SQL: {s}")

    def execute(self, sql: str, params: list) -> None:
        s = " ".join(sql.split())
        self.write_log.append(s)
        if "INTO r33_auto_promotion_v1" in s:
            if not self.has_auto_table:
                raise RuntimeError("no such table: r33_auto_promotion_v1")
            cols = [
                "cohort_id",
                "status",
                "decision_checksum",
                "packet_checksum",
                "receipt_checksum",
                "degradation_status",
                "degradation_receipt_checksum",
                "policy_checksum",
                "hold_reason",
                "created_at",
                "updated_at",
            ]
            incoming = dict(zip(cols, params))
            cid = incoming["cohort_id"]
            if cid in self.auto_rows:
                cur = dict(self.auto_rows[cid])
                cur["status"] = incoming["status"]
                for col in (
                    "decision_checksum",
                    "packet_checksum",
                    "receipt_checksum",
                    "degradation_status",
                    "degradation_receipt_checksum",
                    "policy_checksum",
                ):
                    if incoming[col] is not None:
                        cur[col] = incoming[col]
                cur["hold_reason"] = incoming["hold_reason"]
                cur["updated_at"] = incoming["updated_at"]
                self.auto_rows[cid] = cur
            else:
                self.auto_rows[cid] = incoming
            return
        if "INTO active8_ensemble_artifacts_v1" in s:
            columns = [c.strip() for c in s[s.index("(") + 1 : s.index(")")].split(",")[:-2]]
            rec = {**dict(zip(columns, params)), "state": "candidate", "production_effect": 0}
            self.ensemble_rows.setdefault(rec["artifact_id"], rec)
            return
        if "DELETE FROM active8_ensemble_artifacts_v1" in s:
            row = self.ensemble_rows.get(params[0])
            if row and row.get("state") == "candidate" and row.get("production_effect") == 0:
                del self.ensemble_rows[params[0]]
            return
        raise AssertionError(f"Unexpected learning execute SQL: {s}")


class _TestHealthDouble:
    """Minimal test-only P2-H health double used when AP-5 (#776) is not yet merged on origin/main."""

    @staticmethod
    def h0(*, prepare_ok, publisher_dry_run, rebuilt_table_bytes, sealed_table_bytes, step_states):
        reasons = []
        if prepare_ok is not True:
            reasons.append("prepare_not_ok")
        if not isinstance(publisher_dry_run, dict):
            reasons.append("publisher_dry_run_missing")
        else:
            if publisher_dry_run.get("status") != "dry_run":
                reasons.append("publisher_dry_run_status_invalid")
            if publisher_dry_run.get("can_promote") is not True:
                reasons.append("publisher_dry_run_cannot_promote")
        if not isinstance(rebuilt_table_bytes, (bytes, bytearray)) or not isinstance(
            sealed_table_bytes, (bytes, bytearray)
        ) or not rebuilt_table_bytes or not sealed_table_bytes:
            reasons.append("serving_table_bytes_missing")
        elif bytes(rebuilt_table_bytes) != bytes(sealed_table_bytes):
            reasons.append("serving_table_bytes_mismatch")
        if not isinstance(step_states, dict) or set(step_states) != set(r33_switch.STEPS):
            reasons.append("step_states_invalid")
        elif any(step_states[s] != "pending" for s in r33_switch.STEPS):
            reasons.append("step_states_not_all_pending")
        return {"status": "pass" if not reasons else "fail_attributable", "reasons": reasons, "evidence": {"check": "h0"}}

    @staticmethod
    def h1(*, step_states, active_approval, packet, worker_merged_digest, resolver_checks):
        reasons = []
        if not isinstance(step_states, dict) or set(step_states) != set(r33_switch.STEPS) or any(
            step_states[s] != "done" for s in r33_switch.STEPS
        ):
            reasons.append("step_states_not_all_done")
        expected_approval = packet["approval"]
        if not isinstance(active_approval, dict) or digest(active_approval) != digest(expected_approval):
            reasons.append("active_approval_mismatch")
        if worker_merged_digest != digest(expected_approval["configuration"]["trading_config"]):
            reasons.append("worker_merged_digest_mismatch")
        models_map = resolver_checks.get("models", resolver_checks) if isinstance(resolver_checks, dict) else {}
        for model in packet["ensemble"]["model_order"]:
            entry = models_map.get(model)
            base = packet["ensemble"]["base_artifacts"][model]
            if not isinstance(entry, dict) or entry.get("serving_eligible") is not True:
                reasons.append("resolver_model_not_serving_eligible")
                break
            if entry.get("serving_artifact_id", entry.get("artifact_id")) != base.get("artifact_id"):
                reasons.append("resolver_artifact_id_mismatch")
                break
            if str(entry.get("checksum") or "").lower() != str(base.get("checksum") or "").lower():
                reasons.append("resolver_checksum_mismatch")
                break
        return {"status": "pass" if not reasons else "fail_attributable", "reasons": reasons, "evidence": {"check": "h1"}}

    @staticmethod
    def h2(*, coverage_rows, plan_head, packet, is_trading_day, pipeline_status, max_wait_trading_days=None, waited_trading_days=None):
        if is_trading_day is False:
            return {"status": "wait", "reasons": ["non_trading_day"], "evidence": {"check": "h2"}}
        expected_models = list(packet["ensemble"]["model_order"])
        expected_l3 = r33_switch.l3_identity(packet["ensemble"])
        eff = packet["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"]
        cov_meta = None
        for row in coverage_rows or []:
            raw_meta = row.get("meta") if "meta" in row else row
            meta = json.loads(raw_meta) if isinstance(raw_meta, str) else raw_meta
            if isinstance(meta, dict) and meta.get("schema_version") == "r33-serving-coverage-v1":
                if eff is None or str(meta.get("signal_date") or "") >= eff:
                    cov_meta = meta
        ps = pipeline_status if isinstance(pipeline_status, dict) else {"status": pipeline_status}
        ps_status = str(ps.get("status") or "").strip().lower()
        exceeded = (
            max_wait_trading_days is not None
            and waited_trading_days is not None
            and waited_trading_days >= max_wait_trading_days
        )
        if cov_meta is None:
            if ps_status in ("failed", "error", "failure"):
                if ps.get("attributable_to_bundle") is True:
                    return {"status": "fail_attributable", "reasons": ["pipeline_failed_attributable"], "evidence": {"check": "h2"}}
                return {"status": "inconclusive", "reasons": ["pipeline_failed_unrelated"], "evidence": {"check": "h2"}}
            if ps_status in ("", "pending", "waiting", "running", "not_started"):
                return {
                    "status": "inconclusive" if exceeded else "wait",
                    "reasons": ["pipeline_not_completed", "max_wait_trading_days_exceeded"] if exceeded else ["pipeline_not_completed"],
                    "evidence": {"check": "h2"},
                }
            if ps_status == "unknown":
                return {"status": "inconclusive", "reasons": ["pipeline_status_unknown"], "evidence": {"check": "h2"}}
            return {"status": "inconclusive", "reasons": ["coverage_row_missing"], "evidence": {"check": "h2"}}
        reasons = []
        if cov_meta.get("models_fully_missing"):
            reasons.append("models_fully_missing")
        if cov_meta.get("day_aborted") is not False:
            reasons.append("day_aborted")
        if set((cov_meta.get("by_model") or {}).keys()) != set(expected_models):
            reasons.append("by_model_keys_mismatch")
        if set(cov_meta.get("uninformative_models") or []) & set(expected_models):
            reasons.append("uninformative_models_in_roster")
        plan_obj = plan_head
        if isinstance(plan_head, dict) and isinstance(plan_head.get("payload_json"), str):
            plan_obj = {**plan_head, **json.loads(plan_head["payload_json"])}
        if not isinstance(plan_obj, dict) or plan_obj.get("l3_identity") != expected_l3:
            reasons.append("plan_head_l3_identity_mismatch")
        if not reasons and ps_status != "success":
            if ps_status in ("failed", "error", "failure"):
                return {"status": "inconclusive", "reasons": ["pipeline_failed_unrelated"], "evidence": {"check": "h2"}}
            if ps_status in ("", "pending", "waiting", "running"):
                return {"status": "inconclusive" if exceeded else "wait", "reasons": ["pipeline_not_completed"], "evidence": {"check": "h2"}}
            return {"status": "inconclusive", "reasons": ["pipeline_status_unknown"], "evidence": {"check": "h2"}}
        return {"status": "pass" if not reasons else "fail_attributable", "reasons": reasons, "evidence": {"check": "h2"}}


def _make_world(
    *,
    mode: object = "on",
    cohort_id: str = "2027-02",
    knowledge_cutoff: str = "2027-02-05",
    full_fit_max: str = "2027-01-29",
    live_cohort: str = "2027-01",
    live_cutoff: str = "2027-01-02",
    older_prior_cohort: str = "2026-12",
    selection_status: str = "selected",
    warm_start_enabled: bool = True,
    has_auto_table: bool = True,
    nonregression_diffs: dict | None = None,
    as_of: str = "2027-02-08",
    now_utc: datetime | None = None,
):
    """Build a complete self-consistent in-memory StockVision world for auto-promotion tests."""
    base_inputs = _inputs()
    live_pointer_id = {**OLD, "cohort_id": live_cohort}
    # Upgrade merged/raw config to live R33 shape with swing exit rules and OPB cutover_warm_start.
    merged = deepcopy(base_inputs["merged_config"])
    merged["exit"]["swingHardStopPct"] = -0.08
    merged["exit"]["swingMaxHoldSessions"] = 20
    merged["l4Distribution"]["artifact"]["l3_identity"] = deepcopy(live_pointer_id)
    merged["l4Distribution"]["opb"]["cutover_warm_start"] = {
        "enabled": warm_start_enabled,
        "max_observations": 20,
    }
    raw = deepcopy(base_inputs["raw_config"])
    raw["exit"]["swingHardStopPct"] = -0.08
    raw["exit"]["swingMaxHoldSessions"] = 20
    raw["l4Distribution"] = deepcopy(merged["l4Distribution"])
    configuration = deepcopy(base_inputs["prior"]["configuration"])
    configuration["trading_config"] = deepcopy(merged)
    old_admission = {
        "approved_at": "2027-01-04T01:59:00Z",
        "configuration": deepcopy(configuration),
        "strategy_bundle": {"candidate_l3_identity": live_pointer_id},
    }
    prior = {
        "schema_version": RUNTIME_SCHEMA,
        "admission": deepcopy(old_admission),
        "configuration": deepcopy(configuration),
        "scope": "paper",
        "approved": True,
        "maturity_transfer": False,
        "efficacy_status": "unproven",
        "source_reference": "SYNTHETIC_PRIOR",
        "approved_at": "2027-01-04T02:00:00Z",
    }
    prior["approval_checksum"] = digest(prior)

    # Candidate bundle + artifact metadata + sealed oof_checks in FakeBucket.
    bucket = FakeBucket()
    bundle = deepcopy(_bundle())
    bundle["cohort_id"] = cohort_id
    bundle["knowledge_cutoff_date"] = knowledge_cutoff
    bundle["full_fit_signal_date_max"] = full_fit_max
    bundle["oof_checks"]["path"] = f"{BUNDLE_PREFIX}/{cohort_id}/oof_checks.json"
    oof_report = _oof_checks_report()
    oof_sha = bucket.seed_json(bundle["oof_checks"]["path"], oof_report)
    bundle["oof_checks"]["checksum"] = oof_sha

    for name, item in bundle["artifacts"].items():
        meta_path = f"universal/{name.lower()}/metadata_{cohort_id}.json"
        item["metadata_path"] = meta_path
        item["artifact_id"] = f"{name}:{cohort_id}"
        bucket.seed_json(
            meta_path,
            {
                "model_name": name,
                "deployment_fit": {
                    "performed": True,
                    "label_known_date_max": full_fit_max,
                    "input_scope": {
                        "point_in_time_vintage_certified": True,
                        "pit_certification_sha256": bundle["oof_checks"]["pit_certification_sha256"],
                        "label_known_at_max": full_fit_max,
                    },
                },
            },
        )
    bundle_path = f"{BUNDLE_PREFIX}/{cohort_id}/bundle.json"
    bundle_sha = bucket.seed_json(bundle_path, bundle)

    serving_table = deepcopy(_calibration())
    serving_table.setdefault("inputs", {})["source_calibration_checksum"] = bundle["calibration"]["payload_checksum"]
    sanity = _sanity(serving_table, merged["fees"])

    # Seed min_prior_cohorts_retained=2 prior bundles in GCS (live_cohort + older_prior_cohort) for S2.
    if live_cohort != cohort_id:
        bucket.seed_json(f"{BUNDLE_PREFIX}/{live_cohort}/bundle.json", {
            "cohort_id": live_cohort,
            "status": "sealed",
            "knowledge_cutoff_date": live_cutoff,
            "calibration": {"model_order": list(serving_table["model_order"])},
        })
    if older_prior_cohort and older_prior_cohort not in (cohort_id, live_cohort):
        bucket.seed_json(f"{BUNDLE_PREFIX}/{older_prior_cohort}/bundle.json", {"cohort_id": older_prior_cohort, "status": "sealed", "knowledge_cutoff_date": "2026-12-05"})

    selection_row = {
        "cohort_id": cohort_id,
        "manifest_checksum": bundle["manifest_checksum"],
        "knowledge_cutoff_date": knowledge_cutoff,
        "schema_version": "r33-roster-selection-evidence-v1",
        "status": selection_status,
        "selected_json": json.dumps(list(serving_table["model_order"])),
        "evidence_json": json.dumps({"status": selection_status}),
        "receipt_path": f"{BUNDLE_PREFIX}/{cohort_id}/roster_selection.json",
        "receipt_checksum": "e" * 64,
        "created_at": f"{knowledge_cutoff}T12:00:00Z",
    }
    pointer = {**{k: live_pointer_id[k] for k in r33_switch.IDENTITY_KEYS}, "promoted_at": "2027-01-05T00:00:00Z"}
    learning = FakeLearningD1(pointer=pointer, selection_rows=[selection_row], has_auto_table=has_auto_table)
    learning.ensemble_rows[pointer["artifact_id"]] = {
        "artifact_id": pointer["artifact_id"],
        "cohort_id": live_cohort,
        "knowledge_cutoff_date": live_cutoff,
        "payload_checksum": pointer["payload_checksum"],
        "payload_json": json.dumps(
            {
                "artifact_id": pointer["artifact_id"],
                "cohort_id": live_cohort,
                "payload_checksum": pointer["payload_checksum"],
                "model_order": list(serving_table["model_order"]),
                "serving_calibration": serving_table,
            }
        ),
        "state": "production",
        "production_effect": 1,
        "created_at": "2027-01-05T00:00:00Z",
    }
    if older_prior_cohort and older_prior_cohort not in (cohort_id, live_cohort):
        learning.ensemble_rows[f"ens-prior-{older_prior_cohort}"] = {
            "artifact_id": f"ens-prior-{older_prior_cohort}",
            "cohort_id": older_prior_cohort,
            "knowledge_cutoff_date": "2026-12-05",
            "payload_checksum": "d" * 64,
            "payload_json": json.dumps({"cohort_id": older_prior_cohort}),
            "state": "archived",
            "production_effect": 0,
            "created_at": "2026-12-05T00:00:00Z",
        }

    kv_json: dict[str, object] = {
        "trading:config": deepcopy(raw),
        ADMISSION_KEY: deepcopy(old_admission),
        RUNTIME_KEY: deepcopy(prior),
    }
    kv_raw: dict[str, object] = {}
    if mode is not None:
        kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = mode
    kv_writes: list[str] = []
    holidays: dict[str, str] = {}

    def _kv_read(key: str):
        return deepcopy(kv_json.get(key))

    def _kv_read_raw(key: str):
        if key.startswith("holiday:"):
            return holidays.get(key)
        return kv_raw.get(key)

    def _kv_write(key: str, val):
        kv_writes.append(key)
        if val is None:
            kv_json.pop(key, None)
        else:
            kv_json[key] = deepcopy(val)

    def _load_merged():
        # Worker merges raw KV over defaults; mirror raw changes into merged_config.
        cur_raw = kv_json["trading:config"]
        out = deepcopy(merged)
        out["l4Distribution"] = deepcopy(cur_raw["l4Distribution"])
        out["exit"] = {**out.get("exit", {}), **(cur_raw.get("exit") or {})}
        return out

    def _verify_active(admission):
        if admission == kv_json.get(ADMISSION_KEY):
            return deepcopy(kv_json.get(RUNTIME_KEY))
        return None

    paper_state = {"plan_id": "p" * 64, "plan_head": None}
    ops_state = {"coverage_rows": [], "pipeline_status": {"status": "pending", "run_date": as_of}}

    def _paper_query(sql: str, params: list):
        if "l4_portfolio_plans_v1" in sql:
            return [dict(paper_state["plan_head"])] if paper_state["plan_head"] is not None else []
        if "l4_portfolio_head_v1" in sql:
            return [{"plan_id": paper_state["plan_id"]}]
        raise AssertionError(f"Unexpected paper SQL: {sql}")

    def _ops_query(sql: str, params: list):
        if "r33-serving-coverage" in sql:
            return [dict(r) for r in ops_state["coverage_rows"]]
        return []

    promo_state = {
        "precheck": {"status": "dry_run", "can_promote": True, "precheck": True},
        "dry_run": {"status": "dry_run", "can_promote": True},
        "fail_confirm": False,
    }
    worker_serves_state = {"serves_source": True, "kv_config_blocked": False, "live_worker_sha": "a" * 40}

    def _precheck_forward(packet: dict, **kwargs) -> dict:
        return dict(promo_state["precheck"])

    def _check_worker_serves(source_sha: str) -> dict:
        return {**worker_serves_state, "controller_source_sha": source_sha}

    def _promote_forward(packet: dict, confirm: bool) -> dict:
        if not confirm:
            return dict(promo_state["dry_run"])
        if promo_state["fail_confirm"]:
            return {"status": "blocked", "decision": "blocked_by_test"}
        learning.pointer.update({k: packet["ensemble_row"][k] for k in r33_switch.IDENTITY_KEYS})
        row = learning.ensemble_rows.get(packet["ensemble_row"]["artifact_id"])
        if row:
            row["state"] = "production"
            row["production_effect"] = 1
        return {"status": "ok", "readback_verified": True}

    def _promote_reinstate(packet: dict, confirm: bool) -> dict:
        if not confirm:
            return {"status": "dry_run", "can_promote": True}
        learning.pointer.update({k: packet["ensemble_row"][k] for k in r33_switch.IDENTITY_KEYS})
        return {"status": "ok", "readback_verified": True}

    resolver_state = {"override": None}

    def _resolve_pool(models: tuple[str, ...]) -> dict:
        if resolver_state["override"] is not None:
            return deepcopy(resolver_state["override"])
        return {
            "model_order": list(models),
            "models": {
                m: {
                    "serving_eligible": True,
                    "serving_block_reason": None,
                    "status": "active",
                    "serving_artifact_id": bundle["artifacts"][m]["artifact_id"],
                    "version": bundle["artifacts"][m]["version"],
                    "checksum": bundle["artifacts"][m]["checksum"],
                }
                for m in models
            },
        }

    def _degradation_runner(new_cohort, prior_cohort, serving_snapshot, *, gcs, policy, ops_query=None):
        nr_raw, _ = _nonregression(
            cohort_id=new_cohort,
            bundle_sha256=bundle_sha,
            recipe=("LightGBM",),
            diffs=nonregression_diffs,
        )
        series_doc = json.loads(nr_raw.decode("utf-8"))
        nr_cfg = policy["thresholds"]["l3_monthly_nonregression"]
        checked = engine._call_check_nonregression_receipt(
            nr_raw,
            expected_sha256=hashlib.sha256(nr_raw).hexdigest(),
            cohort_id=new_cohort,
            bundle_sha256=bundle_sha,
            roster=sorted(bundle["artifacts"]),
            policy=policy,
        )
        return {
            "new_cohort_id": new_cohort,
            "prev_cohort_id": prior_cohort,
            "serving_models": list(serving_table["model_order"]),
            "series": series_doc,
            "diagnostics": {
                "schema_version": "r33-l3-nonregression-diagnostics-v1",
                "cohort_id": new_cohort,
                "would_block_cutover": checked["would_block_cutover"],
                "blocking_series": checked["blocking"],
                "policy": nr_cfg,
            },
            "would_block_cutover": checked["would_block_cutover"],
            "blocking_series": checked["blocking"],
        }

    # Default clock: TW 20:30 (12:30 UTC), inside the policy 15:05-21:15 execution window.
    clock_state = {"now": now_utc or datetime(2027, 2, 8, 12, 30, 0, tzinfo=timezone.utc)}
    mono_state = {"t": 1000.0}
    run_counter = {"n": 0}

    def _next_run_id() -> str:
        run_counter["n"] += 1
        return f"run-{run_counter['n']:04d}"

    def _mono() -> float:
        mono_state["t"] += 0.01
        return mono_state["t"]

    deps = engine.AutoPromotionDeps(
        kv_read=_kv_read,
        kv_read_raw=_kv_read_raw,
        kv_write=_kv_write,
        snapshot_config=lambda b, a, s: cutover_io.snapshot_config(
            b, a, s, kv_read_fn=_kv_read, kv_write_fn=_kv_write, now_fn=lambda: clock_state["now"]
        ),
        load_merged_config=_load_merged,
        verify_active_approval=_verify_active,
        learning_query=learning.query,
        learning_execute=learning.execute,
        paper_query=_paper_query,
        ops_query=_ops_query,
        bucket=bucket,
        runtime_key=lambda: RUNTIME_KEY,
        promote_forward=_promote_forward,
        promote_reinstate=_promote_reinstate,
        precheck_forward=_precheck_forward,
        check_worker_serves=_check_worker_serves,
        rebuild_serving_table=lambda b, m, est, adm: (deepcopy(serving_table), deepcopy(sanity)),
        resolve_serving_pool=_resolve_pool,
        degradation_runner=_degradation_runner,
        health_module=_TestHealthDouble,
        pipeline_status_reader=lambda d, **kw: ops_state["pipeline_status"],
        now_fn=lambda: clock_state["now"],
        run_id_fn=_next_run_id,
        controller_source_sha=lambda: "a" * 40,
        readback_window_seconds=0.05,
        readback_interval_seconds=0.0,
        monotonic_fn=_mono,
        sleep_fn=lambda _: None,
    )
    return types.SimpleNamespace(
        deps=deps,
        bucket=bucket,
        learning=learning,
        kv_json=kv_json,
        kv_raw=kv_raw,
        kv_writes=kv_writes,
        holidays=holidays,
        paper_state=paper_state,
        ops_state=ops_state,
        promo_state=promo_state,
        worker_serves_state=worker_serves_state,
        resolver_state=resolver_state,
        clock_state=clock_state,
        mono_state=mono_state,
        bundle=bundle,
        bundle_path=bundle_path,
        bundle_sha=bundle_sha,
        serving_table=serving_table,
        sanity=sanity,
        oof_report=oof_report,
        raw=raw,
        merged=merged,
        prior=prior,
        old_admission=old_admission,
        pointer=pointer,
        cohort_id=cohort_id,
        as_of=as_of,
    )


# ── Policy & Snapshot Hash Parity Tests ──


def test_policy_file_schema_and_q3_single_owner_thresholds():
    policy, checksum = engine.load_policy()
    assert policy["schema_version"] == engine.POLICY_SCHEMA
    assert policy["scope"] == "paper"
    assert policy["first_auto_cohort"] == "2027-02"
    assert policy["min_prior_cohorts_retained"] == 2
    assert len(checksum) == 64 and all(c in "0123456789abcdef" for c in checksum)
    assert checksum == digest(policy)
    nr = policy["thresholds"]["l3_monthly_nonregression"]
    assert nr == {
        "hac_level": 0.9,
        "min_upper_bound": 0.0,
        "min_paired_days": 20,
        "recipe_bh_q": 0.1,
        "recipe_net_excess_insufficient": "undetermined",
    }
    ret = policy["thresholds"]["research_retention"]
    assert ret == {"bh_q": 0.1, "hac_level": 0.9, "min_paired_days": 20}
    assert policy["h2"]["max_wait_trading_days"] >= 1
    assert policy["lock"]["lease_seconds"] >= 30


@pytest.mark.parametrize(
    "mutator,match",
    [
        (lambda p: p.update(scope="live"), "scope_must_be_paper"),
        (lambda p: p.update(schema_version="v0"), "schema_invalid"),
        (lambda p: p["thresholds"]["l3_monthly_nonregression"].update(hac_level=1.5), "l3_monthly_nonregression"),
        (lambda p: p["thresholds"]["research_retention"].update(bh_q=0.0), "research_retention"),
        (lambda p: p["h2"].update(max_wait_trading_days=0), "max_wait_trading_days"),
        (lambda p: p.update(min_prior_cohorts_retained=0), "min_prior_cohorts_retained"),
    ],
)
def test_policy_validation_fails_closed(mutator, match):
    policy, _ = engine.load_policy()
    mutator(policy)
    with pytest.raises(ValueError, match=match):
        engine.validate_policy(policy)


def test_pure_python_snapshot_hash_matches_node_worker_canonical_hash():
    """Verify pure-Python snapshot_config_hash matches Worker tradingConfig.ts / activate_l4_policy.py."""
    from activate_l4_policy import SNAPSHOT_HASH_JS

    assert shutil.which("node"), "node binary required for snapshot parity test"
    samples = [
        {"b": 1, "a": 2},
        {
            "fees": {"commission": 0.001425, "tax": 0.003, "zero": 0.0, "whole": 1.0},
            "exit": {"hardStopPct": -0.1, "swingHardStopPct": -0.08, "swingMaxHoldSessions": 20},
            "flags": [True, False, None, "中文", {"z": -0.0, "a": [1.0, 2.5]}],
            "l4Distribution": {
                "scope": "paper",
                "operating_mode": R33_MODE,
                "opb": {"enabled": True, "cutover_warm_start": {"enabled": True, "max_observations": 20}},
            },
        },
        _inputs()["raw_config"],
        _inputs()["merged_config"],
    ]
    node_hashes = subprocess.run(
        ["node", "-e", SNAPSHOT_HASH_JS],
        input=json.dumps(samples),
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    py_hashes = [cutover_io.snapshot_config_hash(s) for s in samples]
    assert py_hashes == node_hashes
    # Key-order invariance (RFC 8785 recursive sort)
    assert cutover_io.snapshot_config_hash({"b": 1, "a": {"y": 2, "x": 3}}) == cutover_io.snapshot_config_hash(
        {"a": {"x": 3, "y": 2}, "b": 1}
    )


def test_snapshot_config_writes_worker_compatible_record_and_index():
    store: dict[str, object] = {}
    fixed_now = datetime(2027, 2, 8, 1, 2, 3, 456000, tzinfo=timezone.utc)
    sid = cutover_io.snapshot_config(
        {"exit": {"hardStopPct": -0.1}},
        {"exit": {"hardStopPct": -0.08}},
        "r33_auto_promotion_test",
        kv_read_fn=lambda k: deepcopy(store.get(k)),
        kv_write_fn=lambda k, v: store.__setitem__(k, deepcopy(v)),
        now_fn=lambda: fixed_now,
    )
    assert sid.startswith("trading:config:snapshot:2027-02-08T01:02:03.456Z:")
    rec = store[sid]
    assert rec["config"] == {"exit": {"hardStopPct": -0.08}}
    assert rec["meta"]["source"] == "r33_auto_promotion_test"
    assert len(rec["meta"]["prev_hash"]) == 8 and len(rec["meta"]["new_hash"]) == 8
    idx = store[cutover_io.SNAPSHOT_INDEX_KEY]
    assert len(idx) == 1 and idx[0]["id"] == sid and idx[0]["hash"] == rec["meta"]["new_hash"]


# ── Group 1: mode off / missing / invalid -> 0 GCS/D1/KV writes ──


@pytest.mark.parametrize("raw_mode", [None, "off", '"off"', "", "   ", "auto", "ON", True, 123, {"mode": "on"}, ["on"]])
def test_group1_mode_off_missing_or_invalid_performs_zero_writes(raw_mode):
    w = _make_world(mode=raw_mode)
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "off"
    assert res["mode"] == "off"
    assert w.bucket.write_log == []
    assert w.learning.write_log == []
    assert w.kv_writes == []


# ── Group 2: dry_run -> dry_run prefix only, 0 fixed-prefix, 0 D1, 0 live KV ──


def test_group2_dry_run_writes_only_dry_run_prefix_and_zero_d1_or_kv():
    w = _make_world(mode="dry_run", has_auto_table=False)
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "dry_run"
    assert res["mode"] == "dry_run"
    assert res["cohort_id"] == w.cohort_id
    assert res["h0"]["status"] == "pass"
    # Every single GCS write MUST stay strictly under r33/auto_promotion/dry_run/
    assert w.bucket.write_log
    assert all(p.startswith(engine.DRY_RUN_PREFIX + "/") for p in w.bucket.write_log)
    assert not any(p.startswith(f"{engine.AUTO_PROMOTION_PREFIX}/{w.cohort_id}/") for p in w.bucket.write_log)
    # Lock was released cleanly
    assert engine.LOCK_PATH_DRY_RUN not in w.bucket.objects
    # ZERO D1 writes and ZERO KV writes
    assert w.learning.write_log == []
    assert w.kv_writes == []
    # Dry-run receipts present and carry policy_checksum
    prefix = res["receipt_prefix"]
    for rel in ("decision.json", "degradation_check.json", "nonregression_series.json", "packet.json", "health/h0.json"):
        doc = json.loads(w.bucket.objects[f"{prefix}/{rel}"].decode("utf-8"))
        if rel != "nonregression_series.json":
            assert doc["policy_checksum"] == res["policy_checksum"]


def test_group2_rehearsal_allowed_in_dry_run_and_rejected_in_on():
    # In dry_run with rehearsal, a pre-first_auto_cohort bundle (e.g. 2026-12) runs the full chain.
    w_dry = _make_world(
        mode="dry_run",
        cohort_id="2026-12",
        knowledge_cutoff="2026-12-05",
        full_fit_max="2026-11-28",
        live_cohort="2026-12",
        live_cutoff="2026-12-05",
        has_auto_table=False,
        as_of="2026-12-08",
    )
    w_dry.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-11/bundle.json", {
        "knowledge_cutoff_date": "2026-11-05",
        "calibration": {"model_order": list(w_dry.serving_table["model_order"])},
    })
    res = engine.run_auto_promotion(
        as_of="2026-12-08",
        rehearsal={"assume_live_cohort": "2026-11"},
        deps=w_dry.deps,
    )
    assert res["status"] == "dry_run"
    decision = json.loads(w_dry.bucket.objects[f"{res['receipt_prefix']}/decision.json"].decode("utf-8"))
    assert decision["before_first_auto_cohort_bypassed_for_rehearsal"] is True
    assert w_dry.learning.write_log == []
    assert w_dry.kv_writes == []

    # In mode=on, passing rehearsal MUST fail with AutoPromotionBadRequest (HTTP 400 in router).
    w_on = _make_world(mode="on")
    with pytest.raises(engine.AutoPromotionBadRequest, match="rehearsal_only_allowed_in_dry_run"):
        engine.run_auto_promotion(
            as_of=w_on.as_of,
            rehearsal={"assume_live_cohort": "2026-11"},
            deps=w_on.deps,
        )
    assert w_on.bucket.write_log == []
    assert w_on.learning.write_log == []
    assert w_on.kv_writes == []


# ── Group 3: All 8 hold reasons ──


def test_group3_hold_1_selection_fail_closed():
    w = _make_world(mode="on", selection_status="fail_closed")
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:selection_fail_closed"
    assert w.kv_writes == []
    assert w.learning.auto_rows[w.cohort_id]["status"] == "held"


def test_group3_hold_2_bundle_sha_mismatch():
    w = _make_world(mode="on")
    # Mutate bundle on second read to trigger readback sha mismatch.
    reads = {"n": 0}

    def _corrupt_second_read(name: str, data: bytes) -> bytes:
        if name == w.bundle_path:
            reads["n"] += 1
            if reads["n"] == 2:
                return data + b" "
        return data

    w.bucket.on_read = _corrupt_second_read
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:bundle_sha_mismatch"
    assert w.kv_writes == []


def test_group3_hold_3_same_cohort_recalibration_requires_wei():
    w = _make_world(mode="on", cohort_id="2027-02", live_cohort="2027-02", live_cutoff="2027-02-05")
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:same_cohort_recalibration_requires_wei"
    assert w.kv_writes == []


def test_group3_hold_4_cohort_not_newer_than_live():
    w = _make_world(
        mode="on",
        cohort_id="2027-02",
        knowledge_cutoff="2027-02-05",
        live_cohort="2027-03",
        live_cutoff="2027-03-05",
    )
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:cohort_not_newer_than_live"
    assert w.kv_writes == []


def test_group3_hold_5_before_first_auto_cohort():
    w = _make_world(
        mode="on",
        cohort_id="2027-01",
        knowledge_cutoff="2027-01-05",
        full_fit_max="2026-12-28",
        live_cohort="2026-12",
        live_cutoff="2026-12-05",
        as_of="2027-01-06",
    )
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:before_first_auto_cohort"
    assert w.kv_writes == []


def test_group3_hold_6_opb_warm_start_disabled():
    w = _make_world(mode="on", warm_start_enabled=False)
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:opb_warm_start_disabled"
    assert w.kv_writes == []


def test_group3_hold_7_degradation_blocking():
    w = _make_world(
        mode="on",
        nonregression_diffs={("composition", None, "net_excess"): [-0.02] * 20},
    )
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:degradation_composition_net_excess"
    assert w.kv_writes == []
    assert w.learning.auto_rows[w.cohort_id]["degradation_status"] == "blocked"


def test_group3_hold_8_d1_table_missing_in_mode_on():
    w = _make_world(mode="on", has_auto_table=False)
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "held"
    assert res["hold_reason"] == "hold:auto_promotion_table_missing"
    assert w.kv_writes == []
    assert w.learning.write_log == []


# ── Group 4: Crash recovery after every step + external drift fail-closed ──


@pytest.mark.parametrize("crash_after_step_idx", [0, 1, 2, 3])
def test_group4_crash_after_each_step_resumes_to_identical_final_state(crash_after_step_idx):
    # Reference single-shot run
    ref = _make_world(mode="on")
    ref_res = engine.run_auto_promotion(as_of=ref.as_of, deps=ref.deps)
    assert ref_res["status"] == "applied_unverified"

    # Crash run: inject kill-switch / crash boundary right after step idx, then resume.
    w = _make_world(mode="on")
    crash_step = r33_switch.STEPS[crash_after_step_idx]
    orig_write = w.deps.kv_write
    orig_exec = w.deps.learning_execute

    crashed = {"done": False}

    def _kv_write_with_crash(key, val):
        orig_write(key, val)
        step_key = {
            "kv-config": "trading:config",
            "admission": ADMISSION_KEY,
            "grant": RUNTIME_KEY,
        }.get(crash_step)
        if not crashed["done"] and key == step_key:
            crashed["done"] = True
            # Simulate hard process crash (lock expires or released on process exit) by flipping mode off
            # OR directly raising a non-caught BaseException after step finishes? Use BaseException!
            raise KeyboardInterrupt("simulated_hard_crash")

    def _exec_with_crash(sql, params):
        orig_exec(sql, params)
        if not crashed["done"] and crash_step == "r33-row" and "active8_ensemble_artifacts_v1" in sql:
            crashed["done"] = True
            raise KeyboardInterrupt("simulated_hard_crash")

    w.deps.kv_write = _kv_write_with_crash
    w.deps.learning_execute = _exec_with_crash
    with pytest.raises(KeyboardInterrupt, match="simulated_hard_crash"):
        engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)

    # Restore healthy I/O and resume
    w.deps.kv_write = orig_write
    w.deps.learning_execute = orig_exec
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applying"

    resumed = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert resumed["status"] == "applied_unverified"
    assert w.kv_json["trading:config"] == ref.kv_json["trading:config"]
    assert w.kv_json[ADMISSION_KEY] == ref.kv_json[ADMISSION_KEY]
    assert w.kv_json[RUNTIME_KEY] == ref.kv_json[RUNTIME_KEY]
    assert w.learning.pointer == ref.learning.pointer
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applied_unverified"


def test_group4_external_drift_fails_closed_with_zero_writes():
    w = _make_world(mode="on")
    # Run first step via kill-switch halt before 'admission'
    orig_write = w.deps.kv_write

    def _halt_after_kv(key, val):
        orig_write(key, val)
        if key == "trading:config":
            w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "off"

    w.deps.kv_write = _halt_after_kv
    r1 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r1["status"] == "halted_by_kill_switch"
    assert r1["halted_before_step"] == "admission"

    # External actor mutates admission key -> drift!
    w.deps.kv_write = orig_write
    w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "on"
    w.kv_json[ADMISSION_KEY] = {"mutated": "externally"}
    writes_before = len(w.kv_writes)
    r2 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r2["status"] == "drift"
    assert "live_state_drift" in r2["reason"]
    assert len(w.kv_writes) == writes_before


# ── Group 5: GCS concurrency lock & lease expiry takeover ──


def test_group5_lock_prevents_concurrent_run_and_expired_lease_allows_takeover():
    w = _make_world(mode="on")
    policy, _ = engine.load_policy()
    lease_sec = policy["lock"]["lease_seconds"]

    # First holder acquires lock
    lock1 = engine.GcsLeaseLock(
        bucket=w.bucket,
        path=engine.LOCK_PATH_ON,
        holder="holder-1",
        mode="on",
        lease_seconds=lease_sec,
        now_fn=w.deps.now_fn,
    )
    ok1, _ = lock1.acquire()
    assert ok1 is True

    # Concurrent run while lease active -> blocked cleanly with status='wait' and reason='lock_held'
    res_blocked = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res_blocked["status"] == "wait"
    assert res_blocked["reason"] == "lock_held"
    assert w.kv_writes == []

    # Advance clock past lease expiry -> second run takes over lock and completes!
    w.clock_state["now"] = w.clock_state["now"] + timedelta(seconds=lease_sec + 10)
    res_takeover = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res_takeover["status"] == "applied_unverified"
    assert engine.LOCK_PATH_ON not in w.bucket.objects


# ── Group 6: Kill switch flipped mid-run stops at step boundary ──


def test_group6_kill_switch_flipped_before_step3_stops_at_step_boundary():
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write

    def _flip_off_after_admission(key, val):
        orig_write(key, val)
        if key == ADMISSION_KEY:
            w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "off"

    w.deps.kv_write = _flip_off_after_admission
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "halted_by_kill_switch"
    assert res["halted_before_step"] == "grant"
    assert res["mode"] == "off"
    assert res["steps_executed"] == ["kv-config", "admission"]
    # Grant was NOT written; pointer unchanged
    assert RUNTIME_KEY not in w.kv_writes
    assert w.learning.pointer["cohort_id"] == "2027-01"
    # Halt receipt exists
    halt_paths = [p for p in w.bucket.objects if "/halt-grant-" in p]
    assert len(halt_paths) == 1
    halt_doc = json.loads(w.bucket.objects[halt_paths[0]].decode("utf-8"))
    assert halt_doc["status"] == "halted_by_kill_switch"
    assert halt_doc["halted_before_step"] == "grant"

    # Turn mode back on -> resumes from 'grant' cleanly
    w.deps.kv_write = orig_write
    w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "on"
    res2 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res2["status"] == "applied_unverified"
    assert res2["steps_executed"] == ["grant", "r33-row", "promotion"]


# ── Group 7: CLI lock in tools/r33_cutover_switch.py ──


@pytest.mark.parametrize("auto_mode", ["on", "dry_run", '"on"', '"dry_run"'])
def test_group7_cli_lock_blocks_prepare_activate_and_rollback_when_mode_not_off(monkeypatch, tmp_path, auto_mode):
    inputs = _inputs()
    policy, _ = engine.load_policy()
    packet = engine._call_r33_switch_prepare(policy, **inputs)
    packet.update(controller_source_sha="s", serving_table_stored=False)
    r33_switch.seal(packet)
    (tmp_path / "packet.json").write_text(json.dumps(packet))

    writes: list[str] = []
    monkeypatch.setattr(cli_tool, "_checkout_changes", lambda: [])
    monkeypatch.setattr(cli_tool, "_local_head", lambda: "s")
    monkeypatch.setitem(sys.modules, "runtime_context", types.SimpleNamespace(load_environment=lambda: {"source_sha": "s"}))
    monkeypatch.setattr(
        cli_tool,
        "_kv_read",
        lambda key: auto_mode if key == cutover_io.AUTO_PROMOTION_MODE_KEY else None,
    )
    monkeypatch.setattr(cli_tool, "_kv_write", lambda k, v: writes.append(k))

    with pytest.raises(SystemExit, match="r33_cutover_cli_locked_by_auto_promotion.*off"):
        cli_tool.prepare(Namespace(out=tmp_path))
    with pytest.raises(SystemExit, match="r33_cutover_cli_locked_by_auto_promotion.*off"):
        cli_tool.activate(Namespace(out=tmp_path, step="kv-config", execute=True), undo=False)
    # F12: rollback MUST also be locked when mode != off.
    with pytest.raises(SystemExit, match="r33_cutover_cli_locked_by_auto_promotion.*off"):
        cli_tool.activate(Namespace(out=tmp_path, step="kv-config", execute=True), undo=True)
    assert writes == []


# ── Group 8: Equivalence with 12/07-shaped manual cutover 5-step before/after ──


def test_group8_equivalence_with_manual_cutover_five_steps_before_and_after():
    """Rebuild 5-step cutover via engine vs manual r33_switch.prepare and compare field-for-field."""
    w = _make_world(mode="dry_run", has_auto_table=False)
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "dry_run"
    auto_packet = json.loads(w.bucket.objects[f"{res['receipt_prefix']}/packet.json"].decode("utf-8"))

    # Build equivalent manual packet with identical live inputs and same business/effective dates
    nr_raw = w.bucket.objects[f"{res['receipt_prefix']}/{r33_switch.NONREGRESSION_NAME}"]
    nr_sha = hashlib.sha256(nr_raw).hexdigest()
    nr_prov_raw = w.bucket.objects[f"{res['receipt_prefix']}/{r33_switch.NONREGRESSION_PROVENANCE_NAME}"]
    live_serving_models = list(json.loads(nr_prov_raw.decode("utf-8"))["serving_models"])
    policy, _ = engine.load_policy()
    manual_packet = engine._call_r33_switch_prepare(
        policy,
        raw_config=deepcopy(w.raw),
        merged_config=deepcopy(w.merged),
        prior=deepcopy(w.prior),
        old_admission=deepcopy(w.old_admission),
        pointer=deepcopy(w.pointer),
        current_plan_id=w.paper_state["plan_id"],
        bundle=deepcopy(w.bundle),
        bundle_path=w.bundle_path,
        bundle_sha256=w.bundle_sha,
        serving_table=deepcopy(w.serving_table),
        training_label_known_max=w.bundle["full_fit_signal_date_max"],
        source_evidence={"evidence_files": {"manual": "1" * 64}},
        exit_rules={"swingHardStopPct": -0.08, "swingMaxHoldSessions": 20},
        business_date=w.as_of,
        effective_signal_date=auto_packet["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"],
        wei_approval={
            "approved": True,
            "scope": "paper",
            "approved_at": "2027-02-07T12:00:00Z",
            "source_reference": "MANUAL_WEI_GO",
        },
        source_reference="MANUAL_WEI_GO",
        approved_at="2027-02-07T12:05:00Z",
        runtime_key=RUNTIME_KEY,
        runtime_before=deepcopy(w.prior),
        archive_uri=f"gs://{w.bucket.name}/{w.bundle_path}",
        serving_sanity=deepcopy(w.sanity),
        oof_checks_report=deepcopy(w.oof_report),
        now=w.clock_state["now"],
        config_changes=None,
        nonregression_receipt=nr_raw,
        nonregression_sha256=nr_sha,
        nonregression_provenance=nr_prov_raw,
        live_serving_models=live_serving_models,
    )

    # Step 1 (kv-config): before identical; after identical field-for-field except source_reference
    # and source_evidence_checksum / validation_receipt_checksum derived from it (SPEC §5 P2 Test 8).
    assert auto_packet["writes"]["kv-config"]["before"] == manual_packet["writes"]["kv-config"]["before"]
    auto_kv = deepcopy(auto_packet["writes"]["kv-config"]["after"])
    man_kv = deepcopy(manual_packet["writes"]["kv-config"]["after"])
    for cfg in (auto_kv, man_kv):
        rel = cfg["l4Distribution"]["artifact"]["release"]
        rel.pop("validation_receipt_checksum", None)
        rel["validation_receipt"].pop("source_evidence_checksum", None)
        rel["validation_receipt"]["experiment_authorization"].pop("source_reference", None)
    assert auto_kv == man_kv

    # Step 2 (admission): before identical; after identical except source_reference, approved_at,
    # source_evidence_checksum (which embeds policy vs manual receipt), and derived checksums/experiment_id.
    assert auto_packet["writes"]["admission"]["before"] == manual_packet["writes"]["admission"]["before"]
    auto_adm = deepcopy(auto_packet["writes"]["admission"]["after"])
    man_adm = deepcopy(manual_packet["writes"]["admission"]["after"])
    for adm in (auto_adm, man_adm):
        for k in ("source_reference", "approved_at", "admission_checksum"):
            adm.pop(k, None)
        for k in ("source_evidence_checksum", "bundle_checksum", "r33_experiment_id"):
            adm["strategy_bundle"].pop(k, None)
        if isinstance(adm["strategy_bundle"].get("strategy_ab"), dict):
            adm["strategy_bundle"]["strategy_ab"].pop("experiment_id", None)
        for cfg in (
            adm["configuration"]["trading_config"],
            adm["strategy_bundle"]["candidate_trading_config"],
        ):
            rel = cfg["l4Distribution"]["artifact"]["release"]
            rel.pop("validation_receipt_checksum", None)
            rel["validation_receipt"].pop("source_evidence_checksum", None)
            rel["validation_receipt"]["experiment_authorization"].pop("source_reference", None)
    assert auto_adm == man_adm

    # Step 3 (grant): before identical; after identical except wei_approval, source_reference, approved_at, checksums.
    assert auto_packet["writes"]["grant"]["before"] == manual_packet["writes"]["grant"]["before"]
    auto_gr = deepcopy(auto_packet["writes"]["grant"]["after"])
    man_gr = deepcopy(manual_packet["writes"]["grant"]["after"])
    for gr in (auto_gr, man_gr):
        for k in ("source_reference", "approved_at", "approval_checksum", "admission"):
            gr.pop(k, None)
        gr["approved_r33_cutover"].pop("wei_approval", None)
        rel = gr["configuration"]["trading_config"]["l4Distribution"]["artifact"]["release"]
        rel.pop("validation_receipt_checksum", None)
        rel["validation_receipt"].pop("source_evidence_checksum", None)
        rel["validation_receipt"]["experiment_authorization"].pop("source_reference", None)
    assert auto_gr == man_gr

    # Step 4 (r33-row) & Step 5 (promotion identity / ensemble / serving_table / roster): identical!
    assert auto_packet["ensemble"] == manual_packet["ensemble"]
    assert auto_packet["ensemble_row"] == manual_packet["ensemble_row"]
    assert auto_packet["serving_table"] == manual_packet["serving_table"]
    assert auto_packet["baseline_pointer"] == manual_packet["baseline_pointer"]
    assert auto_packet["roster"] == manual_packet["roster"]


# ── H2 Transitions (pass / wait / inconclusive / fail_attributable -> rollback) & Unwind ──


def _load_active_pkt(w) -> dict:
    """Load the active mode=on forward packet via current_packet.json (F4 run-scoped paths)."""
    pkt, _, _, _ = engine._load_active_forward_packet(w.bucket, w.cohort_id)
    assert pkt is not None, f"active forward packet missing for {w.cohort_id}"
    return pkt


def test_h2_pass_wait_inconclusive_and_rollback_transitions():
    w = _make_world(mode="on")
    r1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1["status"] == "applied_unverified"
    pkt = _load_active_pkt(w)
    eff_date = pkt["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"]
    assert eff_date == "2027-02-09"

    # 1. Non-trading day (holiday KV) -> wait
    w.holidays["holiday:2027-02-09"] = "holiday"
    r_wait = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_wait["status"] == "wait"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applied_unverified"

    # 2. Trading day, unrelated pipeline failure -> inconclusive (NO rollback!)
    w.holidays.clear()
    w.ops_state["pipeline_status"] = {"status": "failed", "run_date": "2027-02-09", "attributable_to_bundle": False}
    r_inc = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_inc["status"] == "inconclusive"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applied_unverified"

    # 3. Next trading day, clean coverage + matching plan head -> verified!
    w.ops_state["pipeline_status"] = {"status": "success", "run_date": "2027-02-10"}
    w.ops_state["coverage_rows"] = [
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-10T14:00:00Z",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-10",
                    "models_fully_missing": [],
                    "day_aborted": False,
                    "by_model": {m: {"missing": 0, "total": 50} for m in pkt["ensemble"]["model_order"]},
                    "uninformative_models": [],
                    "pool_rows": 50,
                    "pool_scored_rows": 50,
                }
            ),
        }
    ]
    w.paper_state["plan_head"] = {
        "plan_id": "plan-new",
        "signal_date": "2027-02-10",
        "l3_identity": r33_switch.l3_identity(pkt["ensemble"]),
    }
    r_ver = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r_ver["status"] == "verified"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "verified"

    # 4. Subsequent run on already-verified cohort -> noop
    r_noop = engine.run_auto_promotion(as_of="2027-02-11", deps=w.deps)
    assert r_noop["status"] == "noop"
    assert r_noop["reason"] == "already_verified"


def test_h2_fail_attributable_triggers_rollback_and_marks_rolled_back_or_critical(monkeypatch):
    w = _make_world(mode="on")
    r1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1["status"] == "applied_unverified"
    pkt = _load_active_pkt(w)

    # Seed an attributable failure (model missing for whole day)
    w.ops_state["pipeline_status"] = {"status": "success", "run_date": "2027-02-09"}
    w.ops_state["coverage_rows"] = [
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-09T14:00:00Z",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-09",
                    "models_fully_missing": ["TabM"],
                    "day_aborted": True,
                    "by_model": {m: {"missing": 0, "total": 50} for m in pkt["ensemble"]["model_order"]},
                    "uninformative_models": [],
                    "pool_rows": 50,
                    "pool_scored_rows": 50,
                }
            ),
        }
    ]

    # Case A: AP-4 hooks available and succeed -> rolled_back
    rb_calls = []
    monkeypatch.setattr(
        engine,
        "_build_reverse_cutover_packet",
        lambda **kw: {"packet_checksum": "r" * 64, "rollback": True},
    )
    monkeypatch.setattr(
        r33_switch,
        "execute_reverse_cutover",
        lambda packet, **kw: (rb_calls.append(packet) or {"status": "rolled_back", "steps_completed": list(r33_switch.STEPS)}),
        raising=False,
    )
    r_rb = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_rb["status"] == "rolled_back"
    assert len(rb_calls) == 1
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolled_back"

    # Case B: Rollback failure marks rollback_failed + severity='critical' and is resumable on next run
    w.learning.auto_rows[w.cohort_id]["status"] = "applied_unverified"
    monkeypatch.setattr(
        r33_switch,
        "execute_reverse_cutover",
        lambda packet, **kw: {"status": "rollback_failed", "error": "reinstate_denied"},
        raising=False,
    )
    r_fail = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r_fail["status"] == "rollback_failed"
    assert r_fail["severity"] == "critical"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rollback_failed"

    # Next run resumes rollback_failed automatically!
    monkeypatch.setattr(
        r33_switch,
        "execute_reverse_cutover",
        lambda packet, **kw: {"status": "rolled_back", "steps_completed": list(r33_switch.STEPS)},
        raising=False,
    )
    r_resume = engine.run_auto_promotion(as_of="2027-02-11", deps=w.deps)
    assert r_resume["status"] == "rolled_back"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolled_back"


def test_midway_step_failure_unwinds_already_written_steps():
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write
    failed_once = {"flag": False}

    def _fail_on_grant(key, val):
        if key == RUNTIME_KEY and not failed_once["flag"]:
            failed_once["flag"] = True
            raise RuntimeError("kv_write_failed:" + key)
        orig_write(key, val)

    w.deps.kv_write = _fail_on_grant
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    # SPEC §14-13: Transient KV failure cleanly unwound -> retryable error (day 1/3, D1='decided'), NOT terminal rolled_back!
    assert res["status"] == "error"
    assert res["retryable"] is True
    assert res["retry_trading_day"] == 1
    assert res["max_retry_trading_days"] == 3
    assert res["failed_step"] == "grant"
    assert res["unwind"]["unwound"] is True
    assert res["unwind"]["steps_unwound"] == ["grant", "admission", "kv-config"]
    assert w.learning.auto_rows[w.cohort_id]["status"] == "decided"
    # Live KV restored to exact pre-cutover values
    assert w.kv_json["trading:config"] == w.raw
    assert w.kv_json[ADMISSION_KEY] == w.old_admission
    assert w.kv_json[RUNTIME_KEY] == w.prior


# ── FastAPI Router, Auth (F1), and Async Cloud Run Job Dispatch (§14-7) Tests ──


def test_router_registered_on_main_app_enforces_token_and_dispatches_cloud_run_job(monkeypatch):
    from fastapi.testclient import TestClient
    import main as controller_main
    from routers import r33_auto_promotion as route_mod
    from services.cloud_run_jobs_client import JobAlreadyRunningError, JobExecution

    # F1: Use app.openapi()['paths'] (compatible across FastAPI versions in CI!).
    openapi_paths = controller_main.app.openapi()["paths"]
    assert "/r33/auto_promotion/run" in openapi_paths
    assert "/r33/auto_promotion/status" in openapi_paths

    # F1: Real TestClient token enforcement -> 401 without valid X-Controller-Token.
    monkeypatch.setattr(controller_main, "_CONTROLLER_TOKEN", "test-secret-token")
    client = TestClient(controller_main.app)
    assert client.post("/r33/auto_promotion/run", json={"as_of": "2027-02-08"}).status_code == 401
    assert client.get("/r33/auto_promotion/status").status_code == 401

    auth_headers = {"X-Controller-Token": "test-secret-token"}

    # Extra unknown fields rejected (422)
    resp_extra = client.post(
        "/r33/auto_promotion/run",
        json={"as_of": "2027-02-08", "force": True},
        headers=auth_headers,
    )
    assert resp_extra.status_code == 422

    # mode=off -> immediate 200 with ZERO Cloud Run Job dispatch
    dispatched: list[dict] = []

    class _FakeJobs:
        def __init__(self, *, already_running: bool = False):
            self.already_running = already_running

        def run_job(self, env_overrides=None):
            if self.already_running:
                raise JobAlreadyRunningError(
                    JobExecution(execution_name="projects/p/locations/r/jobs/r33-auto-promotion/executions/exec-old", execution_id="exec-old")
                )
            dispatched.append(dict(env_overrides or {}))
            return JobExecution(
                execution_name="projects/p/locations/r/jobs/r33-auto-promotion/executions/exec-123",
                execution_id="exec-123",
            )

    monkeypatch.setattr(route_mod, "_read_mode", lambda: "off")
    monkeypatch.setattr(route_mod, "_jobs_client", lambda: _FakeJobs())
    resp_off = client.post("/r33/auto_promotion/run", json={"as_of": "2027-02-08"}, headers=auth_headers)
    assert resp_off.status_code == 200
    assert resp_off.json()["status"] == "off"
    assert dispatched == []

    # rehearsal in mode=on -> HTTP 400 (SPEC §14-1)
    monkeypatch.setattr(route_mod, "_read_mode", lambda: "on")
    resp_400 = client.post(
        "/r33/auto_promotion/run",
        json={"as_of": "2027-02-08", "rehearsal": {"assume_live_cohort": "2026-11", "cohort_id": "2026-12"}},
        headers=auth_headers,
    )
    assert resp_400.status_code == 400
    assert "rehearsal_only_allowed_in_dry_run" in resp_400.json()["detail"]
    assert dispatched == []

    # mode=dry_run with rehearsal.cohort_id + Worker ticket identity -> HTTP 202 + Cloud Run Job env overrides (§14-1 + §14-7)
    monkeypatch.setattr(route_mod, "_read_mode", lambda: "dry_run")
    resp_202 = client.post(
        "/r33/auto_promotion/run",
        json={
            "as_of": "2027-02-08",
            "run_id": "ticket-run-1",
            "callback_task": "r33-auto-promotion",
            "scheduler_ticket_id": "sched-tkt-1",
            "scheduler_run_id": "sched-run-1",
            "rehearsal": {"assume_live_cohort": "2026-11", "cohort_id": "2026-12"},
        },
        headers=auth_headers,
    )
    assert resp_202.status_code == 202
    body_202 = resp_202.json()
    assert body_202["status"] == "triggered"
    assert body_202["run_id"] == "ticket-run-1"
    assert body_202["execution_id"] == "exec-123"
    assert len(dispatched) == 1
    assert dispatched[0]["R33_AUTO_PROMOTION_AS_OF"] == "2027-02-08"
    assert dispatched[0]["R33_AUTO_PROMOTION_RUN_ID"] == "ticket-run-1"
    assert dispatched[0]["R33_AUTO_PROMOTION_CALLBACK_TASK"] == "r33-auto-promotion"
    assert dispatched[0]["R33_AUTO_PROMOTION_SCHEDULER_TICKET_ID"] == "sched-tkt-1"
    assert dispatched[0]["R33_AUTO_PROMOTION_SCHEDULER_RUN_ID"] == "sched-run-1"
    assert json.loads(dispatched[0]["R33_AUTO_PROMOTION_REHEARSAL_JSON"]) == {
        "assume_live_cohort": "2026-11",
        "cohort_id": "2026-12",
    }

    # Job already running -> status='already_running', no duplicate dispatch (§14-7)
    monkeypatch.setattr(route_mod, "_jobs_client", lambda: _FakeJobs(already_running=True))
    resp_dup = client.post("/r33/auto_promotion/run", json={"as_of": "2027-02-08"}, headers=auth_headers)
    assert resp_dup.status_code == 200
    assert resp_dup.json()["status"] == "already_running"
    assert resp_dup.json()["execution_id"] == "exec-old"

    # GET /status delegates cleanly
    monkeypatch.setattr(
        route_mod,
        "get_auto_promotion_status",
        lambda cohort_id=None: {"mode": "off", "cohort_id": cohort_id, "table_exists": False},
    )
    resp_status = client.get("/r33/auto_promotion/status?cohort_id=2027-02", headers=auth_headers)
    assert resp_status.status_code == 200
    assert resp_status.json() == {"mode": "off", "cohort_id": "2027-02", "table_exists": False}


# ── CR r1 Regression Suite: F2–F13, S1–S5, SPEC §14-1..§14-9 ──


def test_f2_real_sqlite_publisher_precheck_dry_run_and_mode_on_promotion(monkeypatch):
    """F2 / SPEC §14-3: real SQLite + real publisher precheck in H0, real dry-run AFTER r33-row INSERT."""
    from nav_bundle_sqlite import SQLiteBundle
    from services import active8_nav_adoption, active8_paper_admission, model_artifact_registry as registry
    from services import model_serving_resolver

    db = SQLiteBundle()
    db.conn.execute(
        """
        CREATE TABLE IF NOT EXISTS r33_auto_promotion_v1 (
            cohort_id TEXT NOT NULL PRIMARY KEY,
            status TEXT NOT NULL,
            decision_checksum TEXT,
            packet_checksum TEXT,
            receipt_checksum TEXT,
            degradation_status TEXT,
            degradation_receipt_checksum TEXT,
            policy_checksum TEXT,
            hold_reason TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    db.conn.execute(
        """
        CREATE TABLE IF NOT EXISTS r33_roster_selection_v1 (
            cohort_id TEXT NOT NULL PRIMARY KEY,
            manifest_checksum TEXT NOT NULL,
            knowledge_cutoff_date TEXT NOT NULL,
            schema_version TEXT NOT NULL,
            status TEXT NOT NULL,
            selected_json TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            receipt_path TEXT,
            receipt_checksum TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    monkeypatch.setattr(registry, "d1_client", db)
    monkeypatch.setattr(model_serving_resolver, "_artifact_structure_block_reason", lambda *a, **k: None)

    w = _make_world(mode="on")
    # Seed real SQLite tables for live pointer, prior cohort rows, selection row, and candidate base artifacts.
    db.insert("active8_ensemble_artifacts_v1", {
        "artifact_id": w.pointer["artifact_id"],
        "cohort_id": "2027-01",
        "training_run_id": "run-2027-01",
        "knowledge_cutoff_date": "2027-01-02",
        "schema_version": "active8-oof-ensemble-serving-artifact-v1",
        "payload_json": w.learning.ensemble_rows[w.pointer["artifact_id"]]["payload_json"],
        "payload_checksum": w.pointer["payload_checksum"],
        "base_artifact_set_checksum": w.pointer["base_artifact_set_checksum"],
        "validation_decision": "PASS",
        "validation_json": "{}",
        "archive_uri": "gs://stockvision-models/r33/monthly_candidates/2027-01/bundle.json",
        "state": "production",
        "production_effect": 1,
    })
    db.insert("active8_ensemble_artifacts_v1", {
        "artifact_id": "ens-prior-2026-12",
        "cohort_id": "2026-12",
        "training_run_id": "run-2026-12",
        "knowledge_cutoff_date": "2026-12-05",
        "schema_version": "active8-oof-ensemble-serving-artifact-v1",
        "payload_json": json.dumps({"cohort_id": "2026-12"}),
        "payload_checksum": "d" * 64,
        "base_artifact_set_checksum": "d" * 64,
        "validation_decision": "PASS",
        "validation_json": "{}",
        "archive_uri": "gs://stockvision-models/r33/monthly_candidates/2026-12/bundle.json",
        "state": "archived",
        "production_effect": 0,
    })
    db.insert("active8_ensemble_pointer_v1", {
        "singleton_id": 1,
        "artifact_id": w.pointer["artifact_id"],
        "cohort_id": "2027-01",
        "payload_checksum": w.pointer["payload_checksum"],
        "base_artifact_set_checksum": w.pointer["base_artifact_set_checksum"],
        "promotion_reason": "seed_live",
        "promotion_evidence_json": "{}",
    })
    sel = w.learning.selection_rows[0]
    db.insert("r33_roster_selection_v1", sel)

    evidence = {
        "registration": {
            "oof_promotion_evidence": {
                "schema_version": "model-cpcv-evidence-v1",
                "method": "outer_purged_walk_forward_rank_ic",
                "folds": 7,
                "decision": "PASS",
            }
        }
    }
    for name, item in sorted(w.bundle["artifacts"].items()):
        db.insert("model_artifact_registry", {
            "artifact_id": item["artifact_id"],
            "model_name": name,
            "version": item["version"],
            "candidate_type": "oof_full_fit_release",
            "state": "offline_strong_pass",
            "artifact_path": item["artifact_path"],
            "metadata_path": item["metadata_path"],
            "training_run_id": w.bundle["training_run_id"],
            "checksum": item["checksum"],
            "offline_evidence_json": json.dumps(evidence),
        })
        db.insert("model_champion_pointers", {
            "model_name": name,
            "champion_version": f"{name}-2027-01-v1",
            "champion_artifact_id": f"{name}:2027-01",
            "promotion_reason": "seed_live",
            "promotion_evidence_json": "{}",
        })

    # Wire real KV verification & real publisher (NO fake promote_forward / precheck_forward!).
    monkeypatch.setattr(active8_paper_admission, "verify_active_approval", w.deps.verify_active_approval)
    monkeypatch.setattr(
        active8_nav_adoption,
        "verify_current_configuration",
        lambda cfg: deepcopy(cfg),
    )
    monkeypatch.setattr(
        "services.trading_config_loader.load_merged_trading_config_with_contract",
        lambda: types.SimpleNamespace(config=w.deps.load_merged_config()),
    )
    monkeypatch.setattr(
        "services.active8_paper_admission.validate_admission",
        lambda admission, *, artifact, now=None: deepcopy(admission),
    )
    monkeypatch.setattr(
        "services.active8_paper_admission.validate_runtime_approval",
        lambda approval, admission, *, now=None: deepcopy(approval),
    )
    monkeypatch.setattr(
        "services.r33_cutover.verify_serving",
        lambda approval, admission, artifact: None,
    )
    monkeypatch.setattr(
        "services.l4_distribution.validate_bundle",
        lambda *a, **k: None,
    )

    real_calls: list[tuple[str, bool]] = []

    def _real_promote(packet: dict, confirm: bool) -> dict:
        real_calls.append(("promote", confirm))
        row = packet["ensemble_row"]
        reg_rows = db.query(
            "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
            [row["training_run_id"]],
        )
        res = registry.run_active8_ensemble_bundle_promotion_controller(
            training_run_id=row["training_run_id"],
            registry_rows=reg_rows,
            d1_pointers=db.query("SELECT * FROM model_champion_pointers", []),
            ensemble_artifact_id=row["artifact_id"],
            ensemble_payload_checksum=row["payload_checksum"],
            evaluation_business_date=packet["admission"]["business_date"],
            paper_admission=packet["admission"],
            confirm=confirm,
            reason="r33_auto_promotion_real_test",
        )
        res.pop("artifacts", None)
        return res

    def _db_execute(sql: str, params: list):
        db.conn.execute(sql, params)
        db.conn.commit()

    w.deps.learning_query = db.query
    w.deps.learning_execute = _db_execute
    w.deps.precheck_forward = None  # Use real _default_precheck_forward!
    w.deps.promote_forward = _real_promote

    # 1. dry_run succeeds with real precheck BEFORE r33-row exists in DB (0 DB writes)!
    w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "dry_run"
    dry_res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert dry_res["status"] == "dry_run"
    assert dry_res["h0"]["status"] == "pass"
    assert real_calls == []
    assert db.query("SELECT * FROM active8_ensemble_artifacts_v1 WHERE cohort_id='2027-02'", []) == []

    # 2. mode=on runs precheck in H0, inserts r33-row, runs real dry-run (confirm=False), then commits (confirm=True)!
    w.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "on"
    on_res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert on_res["status"] == "applied_unverified", on_res
    assert real_calls == [("promote", False), ("promote", True)]
    live_ptr = db.query("SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", [])[0]
    assert live_ptr["cohort_id"] == "2027-02"


def test_f2_mode_on_unwinds_prior_four_steps_when_publisher_dry_run_blocks():
    """F2: If real publisher dry-run after r33-row fails, all 4 prior steps are unwound cleanly."""
    w = _make_world(mode="on")
    w.promo_state["precheck"] = {"status": "dry_run", "can_promote": True}
    w.promo_state["dry_run"] = {"status": "blocked", "decision": "active8_paper_baseline_changed", "can_promote": False}
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "rolled_back"
    assert res["failed_step"] == "promotion"
    assert res["unwind"]["unwound"] is True
    assert res["unwind"]["steps_unwound"] == ["r33-row", "grant", "admission", "kv-config"]
    assert w.kv_json["trading:config"] == w.raw
    assert w.kv_json[ADMISSION_KEY] == w.old_admission
    assert w.kv_json[RUNTIME_KEY] == w.prior


def test_f3_h2_at_next_day_2030_verifies_first_night_and_surfaces_d1_errors_as_unknown():
    """F3 + Wei 12/22 AQ §14-6b: Cutover D 20:30, evening-chain D 22:10 (SQLite UTC fmt) -> verified on D+1 20:30."""
    w = _make_world(mode="on", as_of="2027-02-08", now_utc=datetime(2027, 2, 8, 12, 30, 0, tzinfo=timezone.utc))
    stage_rows: list[dict] = []
    raise_ops_error = {"flag": False}

    def _real_ops_query(sql: str, params: list):
        if raise_ops_error["flag"]:
            raise RuntimeError("d1_ops_503")
        if "FROM pipeline_stage_runs" in sql:
            target = params[0]
            return [r for r in stage_rows if r["business_date"] == target]
        if "r33-serving-coverage" in sql:
            return [dict(r) for r in w.ops_state["coverage_rows"]]
        return []

    w.deps.ops_query = _real_ops_query
    w.deps.pipeline_status_reader = engine._default_pipeline_status_reader(_real_ops_query, kv_read_fn=w.deps.kv_read)

    # 1. Cutover on 2027-02-08 at TW 20:30 (12:30 UTC).
    r1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1["status"] == "applied_unverified"
    pkt = _load_active_pkt(w)
    # effective_signal_date stays next trading day (2027-02-09) per §14-6b!
    assert pkt["approval"]["approved_r33_cutover"]["first_night"]["effective_signal_date"] == "2027-02-09"

    # Seed pre-cutover coverage on 2027-02-08 morning (10:00 UTC < 12:30 UTC) -> MUST be ignored!
    w.ops_state["coverage_rows"] = [
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-08 10:00:00",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-08",
                    "models_fully_missing": ["TabM"],
                    "day_aborted": True,
                    "by_model": {},
                    "uninformative_models": [],
                }
            ),
        }
    ]
    # Advance to D+1 (2027-02-09) TW 20:30 (12:30 UTC). First test D1 error -> unknown -> inconclusive (never swallowed!).
    w.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    raise_ops_error["flag"] = True
    ps_err = w.deps.pipeline_status_reader("2027-02-08")
    assert ps_err["status"] == "unknown" and "d1_ops_503" in ps_err["error"]
    raise_ops_error["flag"] = False

    # Now seed real first-night evening-chain results written at TW 22:10–22:25 on 2027-02-08 (SQLite UTC format!).
    w.ops_state["coverage_rows"].insert(
        0,
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-08 14:10:00",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-08",
                    "models_fully_missing": [],
                    "day_aborted": False,
                    "by_model": {m: {"missing": 0, "total": 50} for m in pkt["ensemble"]["model_order"]},
                    "uninformative_models": [],
                    "pool_rows": 50,
                    "pool_scored_rows": 50,
                }
            ),
        },
    )
    stage_rows.append(
        {
            "business_date": "2027-02-08",
            "stage": "pipeline_execution",
            "canonical_run_id": "pipe-2027-02-08",
            "status": "success",
            "last_error": None,
            "started_at": "2027-02-08 13:50:00",
            "completed_at": "2027-02-08 14:25:00",
            "updated_at": "2027-02-08 14:25:00",
        }
    )
    w.paper_state["plan_head"] = {
        "plan_id": "plan-first-night",
        "signal_date": "2027-02-08",
        "l3_identity": r33_switch.l3_identity(pkt["ensemble"]),
    }

    r2 = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r2["status"] == "verified", r2
    assert w.learning.auto_rows[w.cohort_id]["status"] == "verified"


@pytest.mark.parametrize(
    "crash_pattern",
    [
        "/degradation_check.json",
        "/packet-",
        "/health/h0-",
        "/decision-",
        "/steps/promotion-",
        "/health/h1-",
    ],
)
def test_f4_crash_after_every_receipt_before_d1_upsert_recovers_cleanly(crash_pattern):
    """F4: Crash right after writing any timestamped receipt (before D1 write) must recover on retry."""
    w = _make_world(mode="on")
    crashed = {"done": False}
    orig_blob = w.bucket.blob

    def _wrapping_blob(name: str):
        b = orig_blob(name)
        orig_upload = b.upload_from_string

        def _upload(data, content_type=None, if_generation_match=None):
            orig_upload(data, content_type=content_type, if_generation_match=if_generation_match)
            if not crashed["done"] and crash_pattern in name:
                crashed["done"] = True
                raise KeyboardInterrupt("simulated_crash_after_" + crash_pattern)

        b.upload_from_string = _upload
        return b

    w.bucket.blob = _wrapping_blob
    with pytest.raises(KeyboardInterrupt, match="simulated_crash_after_"):
        engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)

    # Restore bucket and advance clock by 5 min (so all timestamps differ on replay!).
    w.bucket.blob = orig_blob
    w.clock_state["now"] = w.clock_state["now"] + timedelta(minutes=5)
    resumed = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert resumed["status"] == "applied_unverified", resumed
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applied_unverified"


def test_f5_temporary_reasons_wait_or_retry_and_opb_reevaluates_when_enabled():
    """F5 + SPEC §14-2 + §14-6a: unsealed bundle -> wait; transient 503 -> error; OPB disabled -> re-evaluates!"""
    # 1. Missing/unsealed bundle -> wait (0 D1 writes, 0 fixed-prefix writes), then succeeds once sealed!
    w1 = _make_world(mode="on")
    del w1.bucket.objects[w1.bundle_path]
    r_wait = engine.run_auto_promotion(as_of=w1.as_of, deps=w1.deps)
    assert r_wait["status"] == "wait"
    assert r_wait["reason"] == "bundle_not_sealed"
    assert w1.learning.write_log == []
    assert not any(p.startswith(f"{engine.AUTO_PROMOTION_PREFIX}/{w1.cohort_id}/") for p in w1.bucket.write_log)

    w1.bucket.seed_json(w1.bundle_path, w1.bundle)
    r_ok = engine.run_auto_promotion(as_of=w1.as_of, deps=w1.deps)
    assert r_ok["status"] == "applied_unverified"

    # 2. Transient 503 in degradation check -> status='error', retryable=True, NOT permanent held!
    w2 = _make_world(mode="on")
    orig_deg = w2.deps.degradation_runner
    w2.deps.degradation_runner = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("GCS 503 Service Unavailable"))
    r_err = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert r_err["status"] == "error"
    assert r_err["retryable"] is True
    assert w2.cohort_id not in w2.learning.auto_rows

    w2.deps.degradation_runner = orig_deg
    assert engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)["status"] == "applied_unverified"

    # 3. Wei 12/22 AQ §14-6a: OPB disabled -> held & notifies daily, NO fixed decision.json, auto-promotes once enabled!
    w3 = _make_world(mode="on", warm_start_enabled=False)
    r_opb1 = engine.run_auto_promotion(as_of=w3.as_of, deps=w3.deps)
    assert r_opb1["status"] == "held"
    assert r_opb1["hold_reason"] == "hold:opb_warm_start_disabled"
    assert r_opb1["retryable"] is True
    assert f"{engine.AUTO_PROMOTION_PREFIX}/{w3.cohort_id}/decision.json" not in w3.bucket.objects

    # Next day, still disabled -> still notifies held (NOT noop already_held!)
    r_opb2 = engine.run_auto_promotion(as_of="2027-02-09", deps=w3.deps)
    assert r_opb2["status"] == "held"
    assert r_opb2["hold_reason"] == "hold:opb_warm_start_disabled"

    # Operator enables OPB warm start (updating live config + active grant) -> automatically re-evaluates and promotes!
    w3.kv_json["trading:config"]["l4Distribution"]["opb"]["cutover_warm_start"]["enabled"] = True
    w3.kv_json[ADMISSION_KEY]["configuration"]["trading_config"]["l4Distribution"]["opb"]["cutover_warm_start"]["enabled"] = True
    w3.kv_json[RUNTIME_KEY]["admission"] = deepcopy(w3.kv_json[ADMISSION_KEY])
    w3.kv_json[RUNTIME_KEY]["configuration"]["trading_config"]["l4Distribution"]["opb"]["cutover_warm_start"]["enabled"] = True
    w3.kv_json[RUNTIME_KEY]["approval_checksum"] = digest(
        {k: v for k, v in w3.kv_json[RUNTIME_KEY].items() if k != "approval_checksum"}
    )
    w3.clock_state["now"] = datetime(2027, 2, 10, 12, 30, 0, tzinfo=timezone.utc)
    r_opb3 = engine.run_auto_promotion(as_of="2027-02-10", deps=w3.deps)
    assert r_opb3["status"] == "applied_unverified"


def test_f6_unwind_failure_retries_unwind_and_committed_promotion_recovers_to_h1():
    """F6: pointer==baseline retries unwind (not reverse cutover); pointer==candidate w/o h1 recovers to H1."""
    # Case A: grant write fails AND unwind fails -> rollback_failed while pointer is still baseline.
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write
    fail_kv = {"mode": "fail_grant_and_unwind", "grant_failed": False}

    def _flaky_write(key, val):
        if fail_kv["mode"] == "fail_grant_and_unwind":
            if key == RUNTIME_KEY:
                fail_kv["grant_failed"] = True
                raise RuntimeError("kv_503_grant")
            if key == "trading:config" and fail_kv["grant_failed"]:
                raise RuntimeError("kv_503_unwind")
        orig_write(key, val)

    w.deps.kv_write = _flaky_write
    r1 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r1["status"] == "rollback_failed"
    assert r1["severity"] == "critical"
    assert w.learning.pointer["cohort_id"] == "2027-01"

    # KV recovers -> next run sees pointer==baseline and retries unwind (NOT prepare_reverse_cutover)!
    fail_kv["mode"] = "ok"
    w.deps.kv_write = orig_write
    r2 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r2["status"] == "rolled_back"
    assert r2["unwind"]["unwound"] is True
    assert w.kv_json["trading:config"] == w.raw
    assert w.kv_json[ADMISSION_KEY] == w.old_admission

    # Case B: promotion commits, then writing steps/promotion receipt fails -> stays applying (NO rollback_failed), recovers to H1!
    w2 = _make_world(mode="on")
    orig_blob = w2.bucket.blob
    fail_once = {"flag": True}

    def _fail_promo_receipt(name: str):
        b = orig_blob(name)
        if "/steps/promotion-" in name and fail_once["flag"]:
            def _boom(*a, **k):
                fail_once["flag"] = False
                raise RuntimeError("gcs_503_promotion_receipt")

            b.upload_from_string = _boom
        return b

    w2.bucket.blob = _fail_promo_receipt
    with pytest.raises(RuntimeError, match="gcs_503_promotion_receipt"):
        engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert w2.learning.auto_rows[w2.cohort_id]["status"] == "applying"
    assert w2.learning.pointer["cohort_id"] == "2027-02"

    w2.bucket.blob = orig_blob
    r_ok = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert r_ok["status"] == "applied_unverified"
    assert any(k.startswith(f"{engine.AUTO_PROMOTION_PREFIX}/{w2.cohort_id}/steps/promotion-") for k in w2.bucket.objects)


def test_f7_worker_merged_config_edge_cache_lag_retries_cleanly():
    """F7: Stale Worker merged config for 2 reads after kv-config write succeeds via bounded readback."""
    w = _make_world(mode="on")
    orig_load = w.deps.load_merged_config
    stale_reads = {"left": 2}
    kv_written = {"done": False}
    orig_write = w.deps.kv_write

    def _track_write(k, v):
        orig_write(k, v)
        if k == "trading:config":
            kv_written["done"] = True

    def _laggy_merged():
        if kv_written["done"] and stale_reads["left"] > 0:
            stale_reads["left"] -= 1
            return deepcopy(w.merged)  # pre-write stale config!
        return orig_load()

    w.deps.kv_write = _track_write
    w.deps.load_merged_config = _laggy_merged
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "applied_unverified"
    assert stale_reads["left"] == 0


def test_f8_rollback_rebuilds_fresh_packet_after_clean_unwind(monkeypatch):
    """F8: After rollback attempt 1 unwinds cleanly (unwound=True), attempt 2 discards stale packet & rebuilds."""
    w = _make_world(mode="on")
    assert engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)["status"] == "applied_unverified"
    pkt = _load_active_pkt(w)

    # Trigger H2 attributable failure -> rollback attempt 1 fails and unwinds cleanly.
    w.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    w.ops_state["pipeline_status"] = {"status": "success", "run_date": "2027-02-08"}
    w.ops_state["coverage_rows"] = [
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-08 14:10:00",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-08",
                    "models_fully_missing": ["TabM"],
                    "day_aborted": True,
                    "by_model": {m: {"missing": 0, "total": 50} for m in pkt["ensemble"]["model_order"]},
                    "uninformative_models": [],
                }
            ),
        }
    ]
    built_as_ofs: list[str] = []

    def _fake_build_rb(*, as_of, **kw):
        built_as_ofs.append(as_of)
        return {
            "packet_checksum": f"{len(built_as_ofs)}" * 64,
            "rollback": True,
            "controller_source_sha": "a" * 40,
            "effective_as_of": as_of,
            "writes": {},
            "ensemble_row": {"artifact_id": "old"},
        }

    monkeypatch.setattr(engine, "_build_reverse_cutover_packet", _fake_build_rb)
    monkeypatch.setattr(
        r33_switch,
        "execute_reverse_cutover",
        lambda packet, **kw: {"status": "rollback_failed", "unwound": True, "error": "kv_503"},
        raising=False,
    )
    r1 = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r1["status"] == "rollback_failed"
    assert built_as_ofs == ["2027-02-09"]

    # Next day (2027-02-10): attempt 2 MUST rebuild fresh rollback packet (not reuse 2027-02-09 stale packet)!
    w.clock_state["now"] = datetime(2027, 2, 10, 12, 30, 0, tzinfo=timezone.utc)
    seen_packets: list[dict] = []
    monkeypatch.setattr(
        r33_switch,
        "execute_reverse_cutover",
        lambda packet, **kw: (seen_packets.append(packet) or {"status": "rolled_back", "unwound": False}),
        raising=False,
    )
    r2 = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r2["status"] == "rolled_back"
    assert built_as_ofs == ["2027-02-09", "2027-02-10"]
    assert seen_packets[0]["effective_as_of"] == "2027-02-10"


def test_f9_lock_lost_mid_run_stops_without_unwinding_and_s5_release_error_ignored():
    """F9: Lock generation takeover mid-run stops with status='lock_lost' and does NOT unwind; S5 ignores release err."""
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write
    stolen = {"done": False}

    def _steal_lock_after_kv_config(key, val):
        orig_write(key, val)
        if key == "trading:config" and not stolen["done"]:
            stolen["done"] = True
            # Simulate Runner B taking over expired lock with a brand-new generation.
            w.bucket.seed_json(engine.LOCK_PATH_ON, {"holder": "runner-B", "mode": "on", "expires_at": "2099-01-01T00:00:00Z"})

    w.deps.kv_write = _steal_lock_after_kv_config
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "lock_lost"
    assert res["failed_step"] == "admission"
    # Step 1 (trading:config) MUST NOT have been unwound (Runner B may own it)!
    assert w.kv_json["trading:config"] != w.raw

    # S5: Lock release failure in finally must NOT clobber actual return value.
    w2 = _make_world(mode="dry_run", has_auto_table=False)
    orig_blob = w2.bucket.blob

    def _broken_delete_blob(name: str):
        b = orig_blob(name)
        if name == engine.LOCK_PATH_DRY_RUN:
            b.delete = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("gcs_release_503"))
        return b

    w2.bucket.blob = _broken_delete_blob
    res2 = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert res2["status"] == "dry_run"


def test_f10_sealed_table_absent_checks_determinism_and_source_calibration_checksum():
    """F10: When sealed serving table is absent, H0 verifies 2nd rebuild determinism + calibration checksum."""
    # 1. Deterministic 2nd rebuild + matching calibration checksum -> passes with sealed_table_absent=True.
    w = _make_world(mode="dry_run", has_auto_table=False)
    rebuild_calls = {"n": 0}
    orig_rebuild = w.deps.rebuild_serving_table

    def _counting_rebuild(*a, **k):
        rebuild_calls["n"] += 1
        return orig_rebuild(*a, **k)

    w.deps.rebuild_serving_table = _counting_rebuild
    r_ok = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r_ok["status"] == "dry_run"
    assert rebuild_calls["n"] == 2
    assert r_ok["h0"]["evidence"]["sealed_table_absent"] is True
    assert r_ok["h0"]["evidence"]["deterministic_rebuild_verified"] is True
    assert r_ok["h0"]["evidence"]["source_calibration_checksum_verified"] is True

    # 2. Non-deterministic 2nd rebuild -> H0 fails closed (never compares rebuilt_bytes to itself!).
    w2 = _make_world(mode="dry_run", has_auto_table=False)
    second_calls = {"n": 0}
    orig_rebuild2 = w2.deps.rebuild_serving_table

    def _nondeterministic_rebuild(*a, **k):
        second_calls["n"] += 1
        tbl, san = orig_rebuild2(*a, **k)
        if second_calls["n"] == 2:
            tbl["blocks"] = list(reversed(tbl["blocks"]))
        return tbl, san

    w2.deps.rebuild_serving_table = _nondeterministic_rebuild
    r_bad = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert r_bad["status"] == "held"
    assert r_bad["hold_reason"].startswith("hold:h0_failed:")
    assert r_bad["h0"]["evidence"]["sealed_table_absent"] is True
    assert r_bad["h0"]["evidence"]["deterministic_rebuild_verified"] is False

    # 3. Mismatched source calibration checksum fails closed before any write.
    from services.r33_isotonic_calibration import checksum as cal_checksum

    w3 = _make_world(mode="dry_run", has_auto_table=False)
    bad_table = deepcopy(w3.serving_table)
    bad_table["inputs"]["source_calibration_checksum"] = "0" * 64
    bad_table["payload_checksum"] = cal_checksum({k: v for k, v in bad_table.items() if k != "payload_checksum"})
    w3.deps.rebuild_serving_table = lambda *a, **k: (deepcopy(bad_table), deepcopy(w3.sanity))
    with pytest.raises(ValueError, match="r33_serving_calibration_source_mismatch"):
        engine.run_auto_promotion(as_of=w3.as_of, deps=w3.deps)


def test_f11_source_sha_guard_and_worker_serves_check():
    """F11: Empty/mismatched STOCKVISION_SOURCE_SHA holds; resume SHA change halts; worker mismatch blocks."""
    # 1. Empty source SHA in mode=on -> retryable hold, 0 KV writes.
    w1 = _make_world(mode="on")
    w1.deps.controller_source_sha = lambda: ""
    r1 = engine.run_auto_promotion(as_of=w1.as_of, deps=w1.deps)
    assert r1["status"] == "held"
    assert r1["hold_reason"] == "hold:controller_source_sha_missing"
    assert r1["retryable"] is True
    assert w1.kv_writes == []

    # 2. Worker unit mismatch blocks BEFORE packet and applying writes (F2 / §14-15: retryable hold, 0 KV/D1/packet writes!).
    w2 = _make_world(mode="on")
    w2.worker_serves_state["serves_source"] = False
    w2.worker_serves_state["kv_config_blocked"] = True
    w2.worker_serves_state["live_worker_sha"] = "b" * 40
    r2 = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert r2["status"] == "held"
    assert r2["hold_reason"] == "hold:worker_not_the_deployed_source"
    assert r2["retryable"] is True
    assert w2.kv_writes == []
    assert w2.cohort_id not in w2.learning.auto_rows
    assert not any("/packet" in p for p in w2.bucket.write_log)

    # 3. Source SHA changes mid-cutover (during applying resume) -> halted_by_source_sha_mismatch.
    w3 = _make_world(mode="on")
    orig_write = w3.deps.kv_write

    def _halt_after_kv(k, v):
        orig_write(k, v)
        if k == "trading:config":
            w3.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "off"

    w3.deps.kv_write = _halt_after_kv
    assert engine.run_auto_promotion(as_of=w3.as_of, deps=w3.deps)["status"] == "halted_by_kill_switch"
    w3.deps.kv_write = orig_write
    w3.kv_raw[cutover_io.AUTO_PROMOTION_MODE_KEY] = "on"
    w3.deps.controller_source_sha = lambda: "c" * 40
    writes_before = len(w3.kv_writes)
    r3 = engine.run_auto_promotion(as_of=w3.as_of, deps=w3.deps)
    assert r3["status"] == "halted_by_source_sha_mismatch"
    assert len(w3.kv_writes) == writes_before


@pytest.mark.parametrize(
    "tw_hour,tw_min",
    [
        (10, 0),   # intraday trading
        (21, 50),  # CD / evening-chain
        (22, 30),  # evening-chain
        (0, 5),    # evening-chain tail
    ],
)
def test_f13_execution_window_blocks_outside_tw_window_with_zero_writes(tw_hour, tw_min):
    """F13: Engine itself refuses to write outside policy TW 15:05-21:15 window."""
    tw_dt = datetime(2027, 2, 8, tw_hour, tw_min, 0, tzinfo=timezone(timedelta(hours=8)))
    w = _make_world(mode="on", now_utc=tw_dt.astimezone(timezone.utc))
    res = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert res["status"] == "wait"
    assert res["reason"] == "outside_execution_window"
    assert w.kv_writes == []
    assert w.learning.write_log == []


def test_f13_mid_run_window_close_and_max_run_seconds_stop_at_step_boundary():
    """F13 + §14-7: Window close or max_run_seconds exceeded mid-run stops at step boundary without unwind."""
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write

    def _advance_clock_past_window(k, v):
        orig_write(k, v)
        if k == "trading:config":
            # Jump to TW 21:45 (13:45 UTC) -> outside window before step 2!
            w.clock_state["now"] = datetime(2027, 2, 8, 13, 45, 0, tzinfo=timezone.utc)

    w.deps.kv_write = _advance_clock_past_window
    r_win = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r_win["status"] == "wait"
    assert r_win["reason"] == "halted_outside_execution_window"
    assert r_win["halted_before_step"] == "admission"
    assert w.kv_json["trading:config"] != w.raw  # NOT unwound!

    # max_run_seconds exceeded mid-run
    w2 = _make_world(mode="on")
    orig_write2 = w2.deps.kv_write

    def _burn_budget(k, v):
        orig_write2(k, v)
        if k == "trading:config":
            w2.mono_state["t"] += 2000.0  # > 1500s policy max_run_seconds

    w2.deps.kv_write = _burn_budget
    r_budget = engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert r_budget["status"] == "wait"
    assert r_budget["reason"] == "halted_max_run_seconds_exceeded"
    assert r_budget["halted_before_step"] == "admission"


def test_s1_s2_s3_s4_and_rehearsal_cohort_id(monkeypatch):
    """S1 (no health fallback), S2 (min_prior_cohorts_retained=2), S3 (fail-closed estimator), S4 (LNY Feb), §14-1."""
    # S1 / r2 F1: Missing services.r33_auto_promotion_health fails closed even when already imported in-process.
    import services as _services_pkg

    monkeypatch.setitem(sys.modules, "services.r33_auto_promotion_health", None)
    monkeypatch.delattr(_services_pkg, "r33_auto_promotion_health", raising=False)
    with pytest.raises(RuntimeError, match="health_module_unavailable"):
        engine._resolve_health_module()

    # S2: Missing one of the prior 2 cohort bundles -> permanent hold:min_prior_cohorts_not_retained.
    w_s2 = _make_world(mode="on")
    del w_s2.bucket.objects[f"{BUNDLE_PREFIX}/2026-12/bundle.json"]
    r_s2 = engine.run_auto_promotion(as_of=w_s2.as_of, deps=w_s2.deps)
    assert r_s2["status"] == "held"
    assert r_s2["hold_reason"] == "hold:min_prior_cohorts_not_retained"

    # S3: _extract_live_estimator fails closed when no calibration / path is available.
    with pytest.raises(RuntimeError, match="live_estimator_unknown"):
        engine._extract_live_estimator({}, None)

    # S4: Feb cohort (cohort_id='2027-02') whose knowledge_cutoff_date fell in late Jan (LNY '2027-01-29') passes!
    assert engine._cohort_meets_first_auto(
        cohort_id="2027-02",
        knowledge_cutoff_date="2027-01-29",
        first_auto_cohort="2027-02",
    ) is True

    # §14-1: rehearsal.cohort_id targets a specific historical cohort even when a newer selection row exists.
    w_reh = _make_world(
        mode="dry_run",
        cohort_id="2026-12",
        knowledge_cutoff="2026-12-05",
        full_fit_max="2026-11-28",
        live_cohort="2026-12",
        live_cutoff="2026-12-05",
        has_auto_table=False,
        as_of="2026-12-08",
    )
    w_reh.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-11/bundle.json", {
        "cohort_id": "2026-11",
        "knowledge_cutoff_date": "2026-11-05",
        "calibration": {"model_order": list(w_reh.serving_table["model_order"])},
    })
    # Insert a newer 2027-01 selection row; rehearsal.cohort_id='2026-12' must still pick 2026-12!
    w_reh.learning.selection_rows.append(
        {
            **w_reh.learning.selection_rows[0],
            "cohort_id": "2027-01",
            "knowledge_cutoff_date": "2027-01-05",
            "created_at": "2027-01-05T12:00:00Z",
        }
    )
    r_reh = engine.run_auto_promotion(
        as_of="2026-12-08",
        rehearsal={"assume_live_cohort": "2026-11", "cohort_id": "2026-12"},
        deps=w_reh.deps,
    )
    assert r_reh["status"] == "dry_run"
    assert r_reh["cohort_id"] == "2026-12"


def test_section14_7_job_main_executes_and_posts_scheduler_callback(monkeypatch):
    """SPEC §14-7 & §14-8: r33_auto_promotion_job_main runs engine and POSTs /api/admin/scheduler-callback."""
    import asyncio
    import r33_auto_promotion_job_main as job_main
    from routers import pipeline as pipeline_router

    callbacks: list[dict] = []

    async def _fake_cb(payload: dict):
        callbacks.append(dict(payload))

    monkeypatch.setattr(pipeline_router, "_callback_worker", _fake_cb)
    monkeypatch.setenv("R33_AUTO_PROMOTION_AS_OF", "2027-02-08")
    monkeypatch.setenv("R33_AUTO_PROMOTION_RUN_ID", "job-run-01")
    monkeypatch.setenv("R33_AUTO_PROMOTION_SCHEDULER_TICKET_ID", "sched-tkt-01")
    monkeypatch.setenv("R33_AUTO_PROMOTION_SCHEDULER_RUN_ID", "sched-run-01")
    monkeypatch.setenv("R33_AUTO_PROMOTION_REHEARSAL_JSON", json.dumps({"assume_live_cohort": "2026-11", "cohort_id": "2026-12"}))

    # Case 1: dry_run -> callback status='success', exit code 0, carries ticket identity + metadata.engine_result
    seen_args: list[dict] = []
    monkeypatch.setattr(
        job_main,
        "run_auto_promotion",
        lambda **kw: (seen_args.append(kw) or {"status": "dry_run", "mode": "dry_run", "cohort_id": "2026-12", "policy_checksum": "a" * 64}),
    )
    rc1 = asyncio.run(job_main._run())
    assert rc1 == 0
    assert seen_args[0] == {"as_of": "2027-02-08", "rehearsal": {"assume_live_cohort": "2026-11", "cohort_id": "2026-12"}}
    assert callbacks[-1]["task"] == "r33-auto-promotion"
    assert callbacks[-1]["status"] == "success"
    assert callbacks[-1]["run_id"] == "job-run-01"
    assert callbacks[-1]["scheduler_ticket_id"] == "sched-tkt-01"
    assert callbacks[-1]["scheduler_run_id"] == "sched-run-01"
    assert callbacks[-1]["metadata"]["outcome"] == "dry_run"
    assert callbacks[-1]["metadata"]["engine_result"]["status"] == "dry_run"
    assert callbacks[-1]["metadata"]["engine_result"]["cohort_id"] == "2026-12"

    # Case 2: rollback_failed -> callback status='error', severity='critical', exit code 1 (§14-8)
    monkeypatch.delenv("R33_AUTO_PROMOTION_REHEARSAL_JSON", raising=False)
    monkeypatch.setattr(
        job_main,
        "run_auto_promotion",
        lambda **kw: {"status": "rollback_failed", "severity": "critical", "mode": "on", "cohort_id": "2027-02", "reason": "reinstate_denied"},
    )
    rc2 = asyncio.run(job_main._run())
    assert rc2 == 1
    assert callbacks[-1]["status"] == "error"
    assert callbacks[-1]["severity"] == "critical"
    assert "severity=critical" in callbacks[-1]["summary"]
    assert callbacks[-1]["metadata"]["outcome"] == "rollback_failed"


# ── r3 CR Regression & New Contract Tests (F1-F7, S1-S2, §14-13/14/15, #413 prob table) ──


def test_r3_f2_worker_version_check_build_provenance_retries_unreachable_vs_mismatch_and_dry_run(tmp_path):
    """F2 / SPEC §14-15: Build-time provenance manifest (no git), retries, unreachable vs mismatch, pre-packet, dry_run."""
    ctrl_sha = "a" * 40
    older_compat_sha = "b" * 40
    unlisted_sha = "c" * 40
    prov_path = tmp_path / "r33_worker_unit_provenance.json"
    prov_path.write_text(
        json.dumps(
            {
                "schema_version": "r33-worker-unit-provenance-v1",
                "controller_source_sha": ctrl_sha,
                "worker_unit_compatible_shas": [ctrl_sha, older_compat_sha],
            }
        ),
        encoding="utf-8",
    )

    # 1. Older Worker SHA listed in build-time provenance manifest -> accepted WITHOUT git!
    res_compat = engine._default_check_worker_serves(
        ctrl_sha,
        provenance_path=prov_path,
        fetch_health=lambda _url: {"provenance": {"sourceSha": older_compat_sha}},
        sleep_fn=lambda _s: None,
    )
    assert res_compat["serves_source"] is True
    assert res_compat["unreachable"] is False
    assert res_compat["match_source"] == "build_provenance_manifest"
    assert res_compat["live_worker_sha"] == older_compat_sha

    # 2. Unlisted Worker SHA -> mismatch (unreachable=False, reason=worker_not_the_deployed_source).
    res_mismatch = engine._default_check_worker_serves(
        ctrl_sha,
        provenance_path=prov_path,
        fetch_health=lambda _url: {"provenance": {"sourceSha": unlisted_sha}},
        sleep_fn=lambda _s: None,
    )
    assert res_mismatch["serves_source"] is False
    assert res_mismatch["unreachable"] is False
    assert res_mismatch["reason"] == "worker_not_the_deployed_source"

    # 3. Manifest for a DIFFERENT controller_source_sha -> fail-closed mismatch.
    res_wrong_manifest = engine._default_check_worker_serves(
        "d" * 40,
        provenance_path=prov_path,
        fetch_health=lambda _url: {"provenance": {"sourceSha": older_compat_sha}},
        sleep_fn=lambda _s: None,
    )
    assert res_wrong_manifest["serves_source"] is False
    assert res_wrong_manifest["unreachable"] is False

    # 4. Transient /api/health errors retry and succeed on attempt 3.
    calls = {"n": 0}
    sleeps: list[float] = []

    def _flaky_health(_url):
        calls["n"] += 1
        if calls["n"] < 3:
            raise TimeoutError("worker_timeout")
        return {"provenance": {"sourceSha": older_compat_sha}}

    res_retry_ok = engine._default_check_worker_serves(
        ctrl_sha,
        provenance_path=prov_path,
        fetch_health=_flaky_health,
        sleep_fn=lambda s: sleeps.append(s),
    )
    assert res_retry_ok["serves_source"] is True
    assert res_retry_ok["attempts"] == 3
    assert len(sleeps) == 2

    # 5. All retries fail -> unreachable (distinct from mismatch!).
    res_unreach = engine._default_check_worker_serves(
        ctrl_sha,
        provenance_path=prov_path,
        fetch_health=lambda _url: (_ for _ in ()).throw(ConnectionError("reset_by_peer")),
        sleep_fn=lambda _s: None,
    )
    assert res_unreach["serves_source"] is False
    assert res_unreach["unreachable"] is True
    assert res_unreach["reason"] == "worker_health_unreachable"
    assert res_unreach["attempts"] == 3

    # 6. mode=on: unreachable -> retryable error BEFORE packet & D1 applying; recovers once reachable.
    w_on = _make_world(mode="on")
    w_on.deps.check_worker_serves = lambda sha: {
        "status": "unreachable",
        "live_worker_sha": "unreadable",
        "controller_source_sha": sha,
        "serves_source": False,
        "kv_config_blocked": True,
        "unreachable": True,
        "reason": "worker_health_unreachable",
        "attempts": 3,
    }
    r_unreach = engine.run_auto_promotion(as_of=w_on.as_of, deps=w_on.deps)
    assert r_unreach["status"] == "error"
    assert r_unreach["reason"] == "worker_health_unreachable"
    assert r_unreach["retryable"] is True
    assert w_on.cohort_id not in w_on.learning.auto_rows
    assert not any("/packet" in p for p in w_on.bucket.write_log)

    # Once Worker becomes reachable with compatible SHA, cutover succeeds!
    w_on.deps.check_worker_serves = lambda sha: engine._default_check_worker_serves(
        sha,
        provenance_path=prov_path,
        fetch_health=lambda _u: {"provenance": {"sourceSha": older_compat_sha}},
        sleep_fn=lambda _s: None,
    )
    r_ok = engine.run_auto_promotion(as_of=w_on.as_of, deps=w_on.deps)
    assert r_ok["status"] == "applied_unverified", r_ok

    # 7. mode=dry_run ALSO runs Worker check and writes it into dry_run decision.json (and holds on mismatch).
    w_dry = _make_world(mode="dry_run", has_auto_table=False)
    r_dry = engine.run_auto_promotion(as_of=w_dry.as_of, deps=w_dry.deps)
    assert r_dry["status"] == "dry_run"
    assert r_dry["worker_check"]["serves_source"] is True
    dry_dec = json.loads(w_dry.bucket.objects[f"{r_dry['receipt_prefix']}/decision.json"].decode("utf-8"))
    assert dry_dec["worker_check"]["serves_source"] is True

    w_dry_bad = _make_world(mode="dry_run", has_auto_table=False)
    w_dry_bad.worker_serves_state["serves_source"] = False
    w_dry_bad.worker_serves_state["kv_config_blocked"] = True
    w_dry_bad.worker_serves_state["live_worker_sha"] = unlisted_sha
    r_dry_bad = engine.run_auto_promotion(as_of=w_dry_bad.as_of, deps=w_dry_bad.deps)
    assert r_dry_bad["status"] == "held"
    assert r_dry_bad["hold_reason"] == "hold:worker_not_the_deployed_source"
    bad_dec = json.loads(w_dry_bad.bucket.objects[f"{r_dry_bad['receipt_prefix']}/decision.json"].decode("utf-8"))
    assert bad_dec["worker_check"]["live_worker_sha"] == unlisted_sha


def test_r3_f2_deploy_units_worker_compatible_shas_and_release_build_baking(tmp_path):
    """F2 / SPEC §14-15: tools/deploy_units.worker_compatible_shas tracks Worker unit changes accurately."""
    import subprocess
    import tools.deploy_units as du

    repo = tmp_path / "repo"
    repo.mkdir()

    def _git(*args):
        return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()

    _git("init", "-q", "-b", "main")
    _git("config", "user.email", "t@t")
    _git("config", "user.name", "t")
    (repo / "worker" / "src").mkdir(parents=True)
    (repo / "ml-controller").mkdir(parents=True)
    (repo / "worker" / "src" / "index.ts").write_text("export const v = 1;\n", encoding="utf-8")
    (repo / "ml-controller" / "app.py").write_text("x = 1\n", encoding="utf-8")
    _git("add", "-A")
    _git("commit", "-qm", "c1 worker v1")
    sha1 = _git("rev-parse", "HEAD")

    # Controller-only commit -> sha1 remains Worker-compatible with sha2!
    (repo / "ml-controller" / "app.py").write_text("x = 2\n", encoding="utf-8")
    _git("add", "-A")
    _git("commit", "-qm", "c2 controller only")
    sha2 = _git("rev-parse", "HEAD")

    prov2 = du.build_worker_unit_provenance(sha2, root=repo)
    assert prov2["controller_source_sha"] == sha2
    assert prov2["worker_unit_compatible_shas"] == [sha2, sha1]

    # Worker change -> breaks compatibility with sha1 & sha2; only sha3 is compatible!
    (repo / "worker" / "src" / "index.ts").write_text("export const v = 2;\n", encoding="utf-8")
    _git("add", "-A")
    _git("commit", "-qm", "c3 worker v2")
    sha3 = _git("rev-parse", "HEAD")

    # Another controller-only commit -> sha3 and sha4 compatible, sha1/sha2 NOT compatible!
    (repo / "ml-controller" / "app.py").write_text("x = 3\n", encoding="utf-8")
    _git("add", "-A")
    _git("commit", "-qm", "c4 controller only")
    sha4 = _git("rev-parse", "HEAD")

    prov4 = du.build_worker_unit_provenance(sha4, root=repo)
    assert prov4["worker_unit_compatible_shas"] == [sha4, sha3]
    assert sha2 not in prov4["worker_unit_compatible_shas"]
    assert sha1 not in prov4["worker_unit_compatible_shas"]


def test_r3_f3_first_auto_cohort_uses_sealed_at_tw_month_with_real_cohort_id_format():
    """F3 / SPEC §14-14: Real cohort_id embeds signal end date (2027-01-29); must judge by sealed_at TW month."""
    real_feb_id = "r33-monthly-2026-01-19-2027-01-29-tr60-te21"
    real_jan_id = "r33-monthly-2026-01-19-2026-12-31-tr60-te21"

    # Feb cohort sealed on 2027-02-05 -> PASSES first_auto_cohort='2027-02' even though cohort_id embeds 2027-01-29!
    assert engine._cohort_meets_first_auto(
        cohort_id=real_feb_id,
        knowledge_cutoff_date="2027-01-29",
        first_auto_cohort="2027-02",
        archive_at="2027-02-05T10:00:00Z",
    ) is True

    # UTC Jan 31 18:00Z == TW Feb 1 02:00+08:00 -> PASSES 2027-02!
    assert engine._cohort_meets_first_auto(
        cohort_id=real_feb_id,
        knowledge_cutoff_date="2027-01-29",
        first_auto_cohort="2027-02",
        archive_at="2027-01-31T18:00:00Z",
    ) is True

    # Jan cohort sealed on 2027-01-05 -> BLOCKED by first_auto_cohort='2027-02'.
    assert engine._cohort_meets_first_auto(
        cohort_id=real_jan_id,
        knowledge_cutoff_date="2027-01-05",
        first_auto_cohort="2027-02",
        archive_at="2027-01-05T10:00:00Z",
    ) is False

    # Missing archive_at (when cohort_id != exact target) -> fail-closed False.
    assert engine._cohort_meets_first_auto(
        cohort_id=real_feb_id,
        knowledge_cutoff_date="2027-02-05",
        first_auto_cohort="2027-02",
        archive_at=None,
    ) is False

    # Full engine run with real Feb cohort_id embedding 2027-01-29 and sealed_at in 2027-02 -> promotes cleanly!
    w = _make_world(
        mode="on",
        cohort_id=real_feb_id,
        knowledge_cutoff="2027-02-05",
        full_fit_max="2027-01-29",
        live_cohort="r33-monthly-2026-01-19-2026-12-31-tr60-te21",
        live_cutoff="2027-01-05",
        as_of="2027-02-08",
    )
    w.bundle["sealed_at"] = "2027-02-05T10:00:00Z"
    w.bucket.seed_json(w.bundle_path, w.bundle)
    new_bsha = engine._sha256_bytes(w.bucket.objects[w.bundle_path])
    nr_raw_new, _ = _nonregression(cohort_id=real_feb_id, bundle_sha256=new_bsha, recipe=("LightGBM",))
    orig_deg = w.deps.degradation_runner

    def _deg_with_new_sha(*a, **k):
        res_d = orig_deg(*a, **k)
        res_d["series"] = json.loads(nr_raw_new.decode("utf-8"))
        return res_d

    w.deps.degradation_runner = _deg_with_new_sha
    res = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert res["status"] == "applied_unverified", res
    assert res["cohort_id"] == real_feb_id


def test_r3_f4_pending_packet_rebuilds_fresh_after_overnight_config_change_or_controller_deploy():
    """F4: When all 5 steps are still pending (even if D1='applying'), discard stale packet & rebuild fresh."""
    # Case A: Night 1 writes packet-<run1>.json, then precheck hits transient 503 (0 KV writes).
    # Overnight: runtime-owned trading:config field changes AND controller deploys a new SHA.
    w = _make_world(mode="on")
    fail_precheck = {"flag": True}
    orig_precheck = w.deps.precheck_forward

    def _flaky_precheck(pkt, **kw):
        if fail_precheck["flag"]:
            fail_precheck["flag"] = False
            raise RuntimeError("d1_503_transient")
        return orig_precheck(pkt, **kw)

    w.deps.precheck_forward = _flaky_precheck
    with pytest.raises(RuntimeError, match="d1_503_transient"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert w.kv_writes == []

    # Overnight drift: runtime-owned field in raw trading:config changed + new controller SHA deployed!
    w.kv_json["trading:config"]["alphaFramework"] = {"allocation": {"controller": {"day": 2}}}
    w.deps.controller_source_sha = lambda: "d" * 40
    w.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    r2 = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r2["status"] == "applied_unverified", r2
    assert w.learning.auto_rows[w.cohort_id]["status"] == "applied_unverified"

    # Case B: D1 already marked 'applying', crashed BEFORE kv-config write (all 5 steps still pending).
    # Overnight runtime config + controller SHA change -> MUST rebuild fresh (NOT held/halted)!
    w2 = _make_world(mode="on")
    orig_kv_write = w2.deps.kv_write
    fail_first_kv = {"flag": True}

    def _crash_before_kv(k, v):
        if fail_first_kv["flag"]:
            fail_first_kv["flag"] = False
            raise KeyboardInterrupt("crash_before_first_kv_write")
        orig_kv_write(k, v)

    w2.deps.kv_write = _crash_before_kv
    with pytest.raises(KeyboardInterrupt, match="crash_before_first_kv_write"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w2.deps)
    assert w2.learning.auto_rows[w2.cohort_id]["status"] == "applying"
    assert "trading:config" not in w2.kv_writes

    w2.deps.kv_write = orig_kv_write
    w2.kv_json["trading:config"]["alphaFramework"] = {"allocation": {"controller": {"day": 3}}}
    w2.deps.controller_source_sha = lambda: "e" * 40
    w2.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    r_b = engine.run_auto_promotion(as_of="2027-02-09", deps=w2.deps)
    assert r_b["status"] == "applied_unverified", r_b


def test_r3_f5_min_prior_cohorts_d1_exception_returns_retryable_error_not_terminal_held():
    """F5: D1 overloaded during _verify_min_prior_cohorts_retained must NOT become terminal held."""
    w = _make_world(mode="on")
    orig_query = w.deps.learning_query
    inject_503 = {"flag": True}

    def _flaky_query(sql: str, params: list):
        if inject_503["flag"] and "FROM active8_ensemble_artifacts_v1" in sql and "cohort_id !=" in sql:
            raise RuntimeError("D1 overloaded")
        return orig_query(sql, params)

    w.deps.learning_query = _flaky_query
    r1 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r1["status"] == "error", r1
    assert r1["retryable"] is True
    assert "prior_cohorts_retention_read_error" in r1["reason"]
    assert w.cohort_id not in w.learning.auto_rows  # ZERO terminal held written!

    # Next run after D1 recovers promotes cleanly!
    inject_503["flag"] = False
    r2 = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r2["status"] == "applied_unverified", r2


@pytest.mark.parametrize(
    "crash_target",
    ["current_packet_completed", "result_receipt", "d1_rolled_back"],
)
def test_r3_f6_completed_reverse_cutover_crashed_before_final_recording_recovers_to_rolled_back(monkeypatch, crash_target):
    """F6: Reverse 5 steps succeeded, then crash on any final recording -> next run backfills rolled_back & unblocks next month."""
    w = _make_world(mode="on")
    assert engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)["status"] == "applied_unverified"
    fwd_pkt = _load_active_pkt(w)

    # Seed H2 attributable failure on 2027-02-09.
    w.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    w.ops_state["pipeline_status"] = {"status": "success", "run_date": "2027-02-08"}
    w.ops_state["coverage_rows"] = [
        {
            "cron_name": "r33-serving-coverage",
            "created_at": "2027-02-08 14:10:00",
            "meta": json.dumps(
                {
                    "schema_version": "r33-serving-coverage-v1",
                    "signal_date": "2027-02-08",
                    "models_fully_missing": ["TabM"],
                    "day_aborted": True,
                    "by_model": {m: {"missing": 0, "total": 50} for m in fwd_pkt["ensemble"]["model_order"]},
                    "uninformative_models": [],
                }
            ),
        }
    ]

    # Build a realistic reverse packet whose 5 steps all become 'done' when executed!
    def _fake_prepare_reverse(**kwargs):
        rev_pkt = deepcopy(fwd_pkt)
        rev_pkt["writes"]["kv-config"] = {"key": "trading:config", "before": deepcopy(w.kv_json["trading:config"]), "after": deepcopy(w.raw)}
        rev_pkt["writes"]["admission"] = {"key": ADMISSION_KEY, "before": deepcopy(w.kv_json[ADMISSION_KEY]), "after": deepcopy(w.old_admission)}
        rev_pkt["writes"]["grant"] = {"key": RUNTIME_KEY, "before": deepcopy(w.kv_json[RUNTIME_KEY]), "after": deepcopy(w.prior)}
        rev_pkt["ensemble_row"] = {
            **deepcopy(w.learning.ensemble_rows[w.pointer["artifact_id"]]),
            "artifact_id": w.pointer["artifact_id"],
            "cohort_id": "2027-01",
            "payload_checksum": w.pointer["payload_checksum"],
            "base_artifact_set_checksum": w.pointer["base_artifact_set_checksum"],
        }
        rev_pkt["baseline_pointer"] = deepcopy(w.learning.pointer)
        r33_switch.seal(rev_pkt)
        return rev_pkt

    def _fake_exec_reverse(rev_pkt, **kwargs):
        # Apply all 5 reverse steps to live state (pointer back to 2027-01, KV back to prior, candidate r33-row left in history!).
        w.kv_json["trading:config"] = deepcopy(w.raw)
        w.merged = deepcopy(w.prior["configuration"]["trading_config"])
        w.kv_json[ADMISSION_KEY] = deepcopy(w.old_admission)
        w.kv_json[RUNTIME_KEY] = deepcopy(w.prior)
        w.learning.pointer = deepcopy(w.pointer)
        return {"status": "rolled_back", "steps_executed": list(r33_switch.STEPS), "unwound": True}

    monkeypatch.setattr(engine, "_build_reverse_cutover_packet", _fake_prepare_reverse)
    monkeypatch.setattr(r33_switch, "execute_reverse_cutover", _fake_exec_reverse, raising=False)
    # Keep step_states simple & faithful for our synthetic reverse packet.
    orig_step_states = r33_switch.step_states

    def _rev_step_states(pkt, obs):
        if pkt.get("ensemble_row", {}).get("cohort_id") == "2027-01":
            all_done = (
                obs["pointer"]["cohort_id"] == "2027-01"
                and engine.digest(obs["trading:config"]) == engine.digest(w.raw)
                and engine.digest(obs[ADMISSION_KEY]) == engine.digest(w.old_admission)
                and engine.digest(obs[RUNTIME_KEY]) == engine.digest(w.prior)
                and obs["r33_row"] is not None
            )
            return {s: ("done" if all_done else "pending") for s in r33_switch.STEPS}
        return orig_step_states(pkt, obs)

    monkeypatch.setattr(r33_switch, "step_states", _rev_step_states)

    # Inject crash on the exact target final recording write after reverse 5 steps already committed!
    orig_blob = w.bucket.blob
    orig_exec = w.deps.learning_execute
    crashed = {"done": False}
    cur_pkt_writes = {"n": 0}

    if crash_target in ("current_packet_completed", "result_receipt"):
        def _crash_blob(name: str):
            b = orig_blob(name)
            orig_up = b.upload_from_string

            def _up(data, content_type=None, if_generation_match=None):
                if crash_target == "current_packet_completed" and name.endswith("/rollback/current_packet.json"):
                    cur_pkt_writes["n"] += 1
                    if cur_pkt_writes["n"] == 2 and not crashed["done"]:
                        crashed["done"] = True
                        raise RuntimeError("crash_on_rollback_current_packet_completed")
                if crash_target == "result_receipt" and "/rollback/result-" in name and not crashed["done"]:
                    crashed["done"] = True
                    raise RuntimeError("crash_on_rollback_result_receipt")
                return orig_up(data, content_type=content_type, if_generation_match=if_generation_match)

            b.upload_from_string = _up
            return b

        w.bucket.blob = _crash_blob
    elif crash_target == "d1_rolled_back":
        def _crash_d1(sql: str, params: list):
            if "INSERT INTO r33_auto_promotion_v1" in sql and len(params) >= 2 and params[1] == "rolled_back" and not crashed["done"]:
                crashed["done"] = True
                raise RuntimeError("crash_on_d1_rolled_back")
            return orig_exec(sql, params)

        w.deps.learning_execute = _crash_d1

    with pytest.raises(RuntimeError, match="crash_on_"):
        engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    # D1 is still stuck in 'rolling_back', while live pointer is ALREADY back at 2027-01!
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolling_back"
    assert w.learning.pointer["cohort_id"] == "2027-01"

    # Restore I/O -> next run MUST recover cleanly to rolled_back (NOT rollback_failed:r33_row_not_removed!).
    w.bucket.blob = orig_blob
    w.deps.learning_execute = orig_exec
    w.clock_state["now"] = datetime(2027, 2, 10, 12, 30, 0, tzinfo=timezone.utc)
    r_rec = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r_rec["status"] == "rolled_back", r_rec
    assert r_rec.get("recovered_completed_rollback") is True
    assert r_rec.get("severity") != "critical"
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolled_back"


def test_r3_f7_rehearsal_dec_archived_bundle_while_jan_is_live_with_real_sqlite_publisher(monkeypatch):
    """F7: 1/12-1/14 rehearsal (live=2027-01, target=2026-12 archived, assume_live=2026-11) passes real SQLite precheck."""
    from nav_bundle_sqlite import SQLiteBundle
    from services import active8_nav_adoption, active8_paper_admission, model_artifact_registry as registry
    from services import model_serving_resolver

    db = SQLiteBundle()
    db.conn.execute(
        """
        CREATE TABLE IF NOT EXISTS r33_roster_selection_v1 (
            cohort_id TEXT NOT NULL PRIMARY KEY,
            manifest_checksum TEXT NOT NULL,
            knowledge_cutoff_date TEXT NOT NULL,
            schema_version TEXT NOT NULL,
            status TEXT NOT NULL,
            selected_json TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            receipt_path TEXT,
            receipt_checksum TEXT,
            created_at TEXT NOT NULL
        )
        """
    )
    monkeypatch.setattr(registry, "d1_client", db)
    monkeypatch.setattr(model_serving_resolver, "_artifact_structure_block_reason", lambda *a, **k: None)

    # Build a world targeting Dec (2026-12) assuming Nov (2026-11), then move LIVE state forward to Jan (2027-01)!
    w = _make_world(
        mode="dry_run",
        cohort_id="2026-12",
        knowledge_cutoff="2026-12-05",
        full_fit_max="2026-11-28",
        live_cohort="2026-11",
        live_cutoff="2026-11-05",
        has_auto_table=False,
        as_of="2027-01-12",
    )
    nov_prior = deepcopy(w.prior)
    nov_adm = deepcopy(w.old_admission)
    nov_ptr = deepcopy(w.pointer)
    w.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-11/bundle.json", {
        "cohort_id": "2026-11",
        "knowledge_cutoff_date": "2026-11-05",
        "calibration": {"model_order": list(w.serving_table["model_order"])},
    })
    w.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-10/bundle.json", {"cohort_id": "2026-10", "knowledge_cutoff_date": "2026-10-05"})

    # Nest Jan -> Dec -> Nov in prior_runtime_approval chain, and set live pointer to Jan (2027-01)!
    dec_grant = deepcopy(nov_prior)
    dec_grant["prior_runtime_approval"] = deepcopy(nov_prior)
    dec_grant["admission"]["strategy_bundle"]["candidate_l3_identity"]["cohort_id"] = "2026-12"
    jan_adm = deepcopy(nov_adm)
    jan_adm["strategy_bundle"]["candidate_l3_identity"]["cohort_id"] = "2027-01"
    jan_adm["strategy_bundle"]["candidate_l3_identity"]["artifact_id"] = "ens-live-2027-01"
    jan_grant = deepcopy(nov_prior)
    jan_grant["admission"] = deepcopy(jan_adm)
    jan_grant["prior_runtime_approval"] = dec_grant
    jan_grant["approval_checksum"] = engine.digest({k: v for k, v in jan_grant.items() if k != "approval_checksum"})

    w.kv_json[ADMISSION_KEY] = deepcopy(jan_adm)
    w.kv_json[RUNTIME_KEY] = deepcopy(jan_grant)
    w.kv_json["trading:config"]["l4Distribution"]["artifact"]["l3_identity"]["cohort_id"] = "2027-01"
    w.merged["l4Distribution"]["artifact"]["l3_identity"]["cohort_id"] = "2027-01"

    # Seed real SQLite with:
    # - 2027-01 LIVE pointer & ensemble row (production)
    # - 2026-12 ALREADY EXISTING ensemble row (state='archived', production_effect=0) -> triggers F7!
    # - 2026-12 base artifacts ALSO in state='archived' (as in prod after Jan promotion)!
    jan_ens_payload = json.loads(w.learning.ensemble_rows[nov_ptr["artifact_id"]]["payload_json"])
    jan_ens_payload["cohort_id"] = "2027-01"
    jan_ens_payload["payload_checksum"] = "9" * 64
    db.insert("active8_ensemble_artifacts_v1", {
        "artifact_id": "ens-live-2027-01",
        "cohort_id": "2027-01",
        "training_run_id": "run-2027-01",
        "knowledge_cutoff_date": "2027-01-05",
        "schema_version": "active8-oof-ensemble-serving-artifact-v1",
        "payload_json": json.dumps(jan_ens_payload),
        "payload_checksum": "9" * 64,
        "base_artifact_set_checksum": "8" * 64,
        "validation_decision": "PASS",
        "validation_json": "{}",
        "archive_uri": "gs://stockvision-models/r33/monthly_candidates/2027-01/bundle.json",
        "state": "production",
        "production_effect": 1,
    })
    db.insert("active8_ensemble_pointer_v1", {
        "singleton_id": 1,
        "artifact_id": "ens-live-2027-01",
        "cohort_id": "2027-01",
        "payload_checksum": "9" * 64,
        "base_artifact_set_checksum": "8" * 64,
        "promotion_reason": "seed_jan_live",
        "promotion_evidence_json": "{}",
    })
    # Pre-seed Dec's archived ensemble row with the EXACT artifact_id r33_switch.prepare will generate!
    probe_policy, _ = engine.load_policy()
    probe_deg = w.deps.degradation_runner("2026-12", "2026-11", "prev-bundle", gcs=w.bucket, policy=probe_policy, ops_query=w.deps.ops_query)
    probe_nr_raw = engine._canonical_bytes(probe_deg["series"])
    probe_nr_sha = engine._sha256_bytes(probe_nr_raw)
    probe_serving_models = (
        list(nov_prior["approved_r33_cutover"]["artifacts"].keys())
        if isinstance(nov_prior.get("approved_r33_cutover"), dict)
        and isinstance(nov_prior["approved_r33_cutover"].get("artifacts"), dict)
        else sorted(w.bundle["artifacts"])
    )
    probe_prov_raw = engine._canonical_bytes({
        "schema_version": r33_switch.NONREGRESSION_PROVENANCE_SCHEMA,
        "new_cohort_id": "2026-12",
        "prev_cohort_id": "2026-11",
        "serving_models": probe_serving_models,
        "outputs": {"series_sha256": probe_nr_sha},
    })
    dec_ens_row_probe = engine._call_r33_switch_prepare(
        probe_policy,
        raw_config=deepcopy(w.raw),
        merged_config=deepcopy(nov_prior["configuration"]["trading_config"]),
        prior=nov_prior,
        old_admission=nov_adm,
        pointer=nov_ptr,
        current_plan_id=w.paper_state["plan_id"],
        bundle=w.bundle,
        bundle_path=w.bundle_path,
        bundle_sha256=engine._sha256_bytes(w.bucket.objects[w.bundle_path]),
        serving_table=w.serving_table,
        training_label_known_max="2026-11-28",
        source_evidence={"evidence_files": {"bundle": engine._sha256_bytes(w.bucket.objects[w.bundle_path])}},
        exit_rules=engine._extract_live_exit_rules(nov_prior["configuration"]["trading_config"]),
        business_date="2027-01-12",
        effective_signal_date="2027-01-13",
        wei_approval={"approved": True, "scope": "paper", "approved_at": "2026-12-21T23:00:00Z", "source_reference": "r33_auto_promotion_policy:test"},
        source_reference="r33_auto_promotion_policy:test",
        approved_at="2027-01-12T12:30:00Z",
        runtime_key=RUNTIME_KEY,
        runtime_before=nov_prior,
        archive_uri=f"gs://stockvision-models/{w.bundle_path}",
        serving_sanity=w.sanity,
        oof_checks_report=r33_switch.check_oof_checks_report(w.bucket.objects[w.bundle["oof_checks"]["path"]], w.bundle),
        now=datetime(2027, 1, 12, 12, 30, 0, tzinfo=timezone.utc),
        nonregression_receipt=probe_nr_raw,
        nonregression_sha256=probe_nr_sha,
        nonregression_provenance=probe_prov_raw,
        live_serving_models=probe_serving_models,
    )["ensemble_row"]
    db.insert("active8_ensemble_artifacts_v1", {
        **dec_ens_row_probe,
        "state": "archived",
        "production_effect": 0,
    })
    db.insert("active8_ensemble_artifacts_v1", {
        "artifact_id": nov_ptr["artifact_id"],
        "cohort_id": "2026-11",
        "training_run_id": "run-2026-11",
        "knowledge_cutoff_date": "2026-11-05",
        "schema_version": "active8-oof-ensemble-serving-artifact-v1",
        "payload_json": w.learning.ensemble_rows[nov_ptr["artifact_id"]]["payload_json"],
        "payload_checksum": nov_ptr["payload_checksum"],
        "base_artifact_set_checksum": nov_ptr["base_artifact_set_checksum"],
        "validation_decision": "PASS",
        "validation_json": "{}",
        "archive_uri": "gs://stockvision-models/r33/monthly_candidates/2026-11/bundle.json",
        "state": "archived",
        "production_effect": 0,
    })
    db.insert("r33_roster_selection_v1", w.learning.selection_rows[0])
    evidence = {
        "registration": {
            "oof_promotion_evidence": {
                "schema_version": "model-cpcv-evidence-v1",
                "method": "outer_purged_walk_forward_rank_ic",
                "folds": 7,
                "decision": "PASS",
            }
        }
    }
    for name, item in sorted(w.bundle["artifacts"].items()):
        db.insert("model_artifact_registry", {
            "artifact_id": item["artifact_id"],
            "model_name": name,
            "version": item["version"],
            "candidate_type": "oof_full_fit_release",
            "state": "archived",  # Archived after Jan cutover!
            "artifact_path": item["artifact_path"],
            "metadata_path": item["metadata_path"],
            "training_run_id": w.bundle["training_run_id"],
            "checksum": item["checksum"],
            "offline_evidence_json": json.dumps(evidence),
        })
        db.insert("model_champion_pointers", {
            "model_name": name,
            "champion_version": f"{name}-2027-01-v1",
            "champion_artifact_id": f"{name}:2027-01",
            "promotion_reason": "seed_jan_live",
            "promotion_evidence_json": "{}",
        })

    monkeypatch.setattr(active8_paper_admission, "verify_active_approval", lambda adm: deepcopy(jan_grant))
    monkeypatch.setattr(active8_nav_adoption, "verify_current_configuration", lambda cfg: deepcopy(cfg))
    monkeypatch.setattr(
        "services.active8_paper_admission.validate_admission",
        lambda admission, *, artifact, now=None: deepcopy(admission),
    )
    monkeypatch.setattr(
        "services.active8_paper_admission.validate_runtime_approval",
        lambda approval, admission, *, now=None: deepcopy(approval),
    )
    monkeypatch.setattr(
        "services.r33_cutover.verify_serving",
        lambda approval, admission, artifact: None,
    )
    w.deps.learning_query = db.query
    w.deps.learning_execute = lambda *a, **k: (_ for _ in ()).throw(AssertionError("dry_run_must_not_write_d1"))
    w.deps.verify_active_approval = lambda adm: deepcopy(jan_grant)
    w.deps.precheck_forward = None  # Use REAL _default_precheck_forward + REAL SQLite!

    res = engine.run_auto_promotion(
        as_of="2027-01-12",
        rehearsal={"cohort_id": "2026-12", "assume_live_cohort": "2026-11"},
        deps=w.deps,
    )
    assert res["status"] == "dry_run", res
    assert res["cohort_id"] == "2026-12"
    assert res["h0"]["status"] == "pass"
    assert w.kv_writes == []
    assert not any(not p.startswith(engine.DRY_RUN_PREFIX) for p in w.bucket.write_log)


def test_r3_s14_13_transient_unwind_auto_retries_up_to_3_trading_days_then_terminates():
    """SPEC §14-13 (Wei 12/22 AQ): Transient platform failure cleanly unwound retries up to 3 trading days, then terminal."""
    # 1. Fail 3 consecutive trading days -> Day 1 & Day 2 retryable (D1='decided'), Day 3 terminal rolled_back + manual_cutover_required.
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write
    fail_grant = {"enabled": True}

    def _fail_grant_503(key, val):
        if key == RUNTIME_KEY and fail_grant["enabled"] and val != w.prior:
            raise RuntimeError("kv_write_failed:503_service_unavailable:" + key)
        orig_write(key, val)

    w.deps.kv_write = _fail_grant_503

    # Day 1 (2027-02-08) -> retry 1/3, D1='decided' (NOT rolled_back!).
    r1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1["status"] == "error", r1
    assert r1["retryable"] is True
    assert r1["retry_trading_day"] == 1
    assert r1["max_retry_trading_days"] == 3
    assert "transient_unwind_retry:1/3" in r1["reason"]
    assert w.learning.auto_rows[w.cohort_id]["status"] == "decided"

    # Same trading day re-run -> wait until next trading day!
    r1_same = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1_same["status"] == "wait"
    assert r1_same["reason"] == "transient_unwind_retry_waiting_next_trading_day"

    # Day 2 (2027-02-09) -> retry 2/3, D1='decided'.
    w.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    r2 = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r2["status"] == "error", r2
    assert r2["retryable"] is True
    assert r2["retry_trading_day"] == 2
    assert "transient_unwind_retry:2/3" in r2["reason"]
    assert w.learning.auto_rows[w.cohort_id]["status"] == "decided"

    # Day 3 (2027-02-10) -> exhausted 3/3 -> terminal rolled_back + manual_cutover_required!
    w.clock_state["now"] = datetime(2027, 2, 10, 12, 30, 0, tzinfo=timezone.utc)
    r3 = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r3["status"] == "rolled_back", r3
    assert r3["retryable"] is False
    assert r3["manual_cutover_required"] is True
    assert r3["retry_trading_day"] == 3
    assert "transient_unwind_retry_exhausted:3/3" in r3["reason"]
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolled_back"

    # Day 4 -> terminal noop already_rolled_back!
    w.clock_state["now"] = datetime(2027, 2, 11, 12, 30, 0, tzinfo=timezone.utc)
    r4 = engine.run_auto_promotion(as_of="2027-02-11", deps=w.deps)
    assert r4["status"] == "noop"
    assert r4["reason"] == "already_rolled_back"

    # 2. Recovery on Day 2 succeeds cleanly with fresh packet (no write-once collision on step/h1 receipts!).
    w_rec = _make_world(mode="on")
    orig_w_rec = w_rec.deps.kv_write
    fail_day1 = {"flag": True}

    def _fail_day1_only(key, val):
        if key == RUNTIME_KEY and fail_day1["flag"] and val != w_rec.prior:
            raise TimeoutError("kv_write_timeout")
        orig_w_rec(key, val)

    w_rec.deps.kv_write = _fail_day1_only
    rd1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w_rec.deps)
    assert rd1["status"] == "error" and rd1["retryable"] is True
    fail_day1["flag"] = False
    w_rec.clock_state["now"] = datetime(2027, 2, 9, 12, 30, 0, tzinfo=timezone.utc)
    rd2 = engine.run_auto_promotion(as_of="2027-02-09", deps=w_rec.deps)
    assert rd2["status"] == "applied_unverified", rd2

    # 3. Non-transient cohort/publisher attributable failure -> immediately terminal rolled_back (NO auto-retry!).
    w_attr = _make_world(mode="on")
    w_attr.deps.promote_forward = lambda pkt, confirm: {"status": "blocked", "can_promote": False, "decision": "bad_bundle"}
    r_attr = engine.run_auto_promotion(as_of="2027-02-08", deps=w_attr.deps)
    assert r_attr["status"] == "rolled_back"
    assert w_attr.learning.auto_rows[w_attr.cohort_id]["status"] == "rolled_back"


def test_r3_s2_lock_generation_mismatch_blocks_without_conditional_upload_enforcement():
    """S2: Proves explicit live_gen != self.generation check in GcsLeaseLock.verify_and_renew is load-bearing."""

    class _PermissiveBlob:
        def __init__(self, store, name):
            self._store = store
            self.name = name
            self.generation = None

        def reload(self):
            entry = self._store.get(self.name)
            if entry is None:
                raise FileNotFoundError("not_found")
            self.generation = entry["gen"]

        def upload_from_string(self, data, content_type=None, if_generation_match=None):
            # Intentionally DOES NOT enforce if_generation_match on overwrite (only checks initial 0),
            # so ONLY verify_and_renew's explicit `live_gen != self.generation` check can stop takeover!
            cur = self._store.get(self.name)
            if if_generation_match == 0 and cur is not None:
                exc = RuntimeError("precondition_failed")
                exc.code = 412
                raise exc
            new_gen = (cur["gen"] + 1) if cur else 1
            self._store[self.name] = {"data": data, "gen": new_gen}
            self.generation = new_gen

        def download_as_bytes(self):
            return self._store[self.name]["data"]

        def delete(self, if_generation_match=None):
            self._store.pop(self.name, None)

    class _PermissiveBucket:
        def __init__(self):
            self.store = {}

        def blob(self, name):
            return _PermissiveBlob(self.store, name)

    bucket = _PermissiveBucket()
    now_box = {"t": datetime(2027, 2, 8, 12, 30, 0, tzinfo=timezone.utc)}
    lock_a = engine.GcsLeaseLock(
        bucket=bucket,
        path=engine.LOCK_PATH_ON,
        holder="run-a",
        mode="on",
        lease_seconds=900,
        now_fn=lambda: now_box["t"],
    )
    ok_a, _ = lock_a.acquire()
    assert ok_a is True and lock_a.generation == 1

    # Lease expires; run-b takes over -> generation advances to 2.
    now_box["t"] += timedelta(seconds=901)
    lock_b = engine.GcsLeaseLock(
        bucket=bucket,
        path=engine.LOCK_PATH_ON,
        holder="run-b",
        mode="on",
        lease_seconds=900,
        now_fn=lambda: now_box["t"],
    )
    ok_b, _ = lock_b.acquire()
    assert ok_b is True and lock_b.generation == 2

    # run-a calls verify_and_renew -> MUST return False and NOT overwrite run-b's lock!
    assert lock_a.verify_and_renew() is False
    assert bucket.store[engine.LOCK_PATH_ON]["gen"] == 2
    assert json.loads(bucket.store[engine.LOCK_PATH_ON]["data"].decode("utf-8"))["holder"] == "run-b"


def test_r3_card413_probability_table_produced_uploaded_and_upload_failure_alerts_without_blocking():
    """Board#838 / #413: Auto cutover fits & uploads probability table via shared helper; upload failure alerts without blocking."""
    import r33_auto_promotion_job_main as job_main
    from services import r33_probability_table as prob_mod
    from services.r33_isotonic_calibration import checksum as cal_checksum

    def _make_valid_prob_table(*, bundle, bundle_path, serving_table, bucket, ops_query):
        st_cs = serving_table["payload_checksum"]
        src_cs = (serving_table.get("inputs") or {}).get("source_calibration_checksum") or "5" * 64
        body = {
            "schema_version": prob_mod.SCHEMA,
            "target": prob_mod.TARGET,
            "weighting": "each_day_equal",
            "model_order": list(serving_table["model_order"]),
            "variant": serving_table["variant"],
            "horizon_sessions": int(serving_table["horizon_sessions"]),
            "round_trip_cost": 0.00371,
            "cost_owner": prob_mod.cost_owner(),
            "min_block_weight": float((serving_table.get("inputs") or {}).get("min_block_weight", 0.0)),
            "pava_tie_rule": serving_table.get("pava_tie_rule") or next(iter(sorted(prob_mod.PAVA_TIE_RULES))),
            "serving_table_checksum": st_cs,
            "source_calibration_checksum": src_cs,
            "blocks": [{"score_lo": -1.0, "score_hi": 1.0, "probability": 0.62, "weight": 100.0, "n": 100}],
            "diagnostics": {
                "rows": 100,
                "days": 20,
                "base_rate": 0.5,
                "purged_leave_one_day_out": {"days": 20, "brier": 0.20, "brier_base_rate": 0.25, "brier_skill": 0.20},
            },
        }
        payload = prob_mod.validate_probability_table(dict(body, payload_checksum=cal_checksum(body)))
        path = prob_mod.table_path_for(bundle_path, st_cs)
        return {"path": path, "payload": payload, "skill": 0.20, "serving_usable": True}

    # Case 1: dry_run produces probability_table summary in receipt; mode=on uploads exact bytes to GCS & load_for_ensemble reads it back!
    w_dry = _make_world(mode="dry_run", has_auto_table=False)
    w_dry.deps.prepare_probability_table = _make_valid_prob_table
    r_dry = engine.run_auto_promotion(as_of=w_dry.as_of, deps=w_dry.deps)
    assert r_dry["status"] == "dry_run"
    assert r_dry["probability_table"]["serving_usable"] is True
    assert r_dry["probability_table"]["skill"] == 0.20
    assert r_dry["probability_table"]["path"].endswith(".json")

    w_on = _make_world(mode="on")
    w_on.deps.prepare_probability_table = _make_valid_prob_table
    r_on = engine.run_auto_promotion(as_of=w_on.as_of, deps=w_on.deps)
    assert r_on["status"] == "applied_unverified", r_on
    assert "probability_table_alert" not in r_on
    prob_path = r_dry["probability_table"]["path"]
    assert prob_path in w_on.bucket.objects
    # Verify serving's real load_for_ensemble reads back & binds to the newly cut-over ensemble!
    pkt_on = _load_active_pkt(w_on)
    loaded = prob_mod.load_for_ensemble(
        pkt_on["ensemble"],
        read_bytes=lambda p: w_on.bucket.objects.get(p),
        current_cost=lambda: 0.00371,
    )
    assert loaded is not None
    assert loaded["schema_version"] == prob_mod.SCHEMA
    assert loaded["serving_table_checksum"] == pkt_on["serving_table"]["payload_checksum"]

    # Case 2: Simulated upload failure MUST NOT block cutover, MUST redact bucket/URL, and MUST surface alert!
    w_fail = _make_world(mode="on")
    w_fail.deps.prepare_probability_table = _make_valid_prob_table
    orig_blob = w_fail.bucket.blob

    def _fail_prob_upload(name: str):
        b = orig_blob(name)
        if "probability_above_cost_table." in name:
            def _boom(*a, **k):
                raise RuntimeError("GCS 503 on gs://stockvision-models/secret-path at https://storage.googleapis.com/x")

            b.upload_from_string = _boom
        return b

    w_fail.bucket.blob = _fail_prob_upload
    r_fail = engine.run_auto_promotion(as_of=w_fail.as_of, deps=w_fail.deps)
    assert r_fail["status"] == "applied_unverified", r_fail  # Cutover STILL completed!
    assert w_fail.learning.pointer["cohort_id"] == w_fail.cohort_id
    alert = r_fail.get("probability_table_alert")
    assert isinstance(alert, str) and alert.startswith("probability_table_upload_failed:failed:")
    assert "gs://" not in alert and "https://" not in alert and "stockvision-models" not in alert
    # Job callback preserves alert in metadata & summary while keeping status='success'.
    cb = job_main.classify_auto_promotion_callback(r_fail, as_of=w_fail.as_of, run_id="r-prob", duration_ms=100)
    assert cb["status"] == "success"
    assert cb["metadata"]["probability_table_alert"] == alert
    assert "warning=" in cb["summary"]


def test_r4_f1_rollback_does_not_recheck_worker_before_grant_after_admission_written(monkeypatch):
    """CR r3 F1: Rollback checks Worker ONCE before first KV write; once admission is written,
    a transient Worker health outage MUST NOT abort rollback before grant (all 5 steps complete)."""
    import services.r33_switch as r33_switch

    # Case 1: Worker is reachable before first KV write, then becomes unreachable after admission.
    w = _make_world(mode="on")
    r_fwd = engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)
    assert r_fwd["status"] == "applied_unverified", r_fwd

    state = {"worker_down": False, "worker_check_calls": 0, "steps_run": []}

    def _flaky_worker(sha: str):
        state["worker_check_calls"] += 1
        if state["worker_down"]:
            return {
                "status": "unreachable",
                "live_worker_sha": "unreadable",
                "controller_source_sha": sha,
                "serves_source": False,
                "reason": "worker_health_unreachable:timeout",
                "unreachable": True,
                "attempts": 3,
            }
        return {"status": "ok", "live_worker_sha": sha, "controller_source_sha": sha, "serves_source": True}

    w.deps.check_worker_serves = _flaky_worker

    def _realistic_reverse(pkt, *, check_worker_serves=None, before_step=None, **kw):
        # Matches PR #784: check_worker_serves runs ONCE before step 1 (kv-config), NOT before grant.
        assert check_worker_serves is not None
        check_worker_serves()
        for step in ("kv-config", "admission", "grant", "promotion", "r33-row"):
            before_step(step)
            state["steps_run"].append(step)
            if step == "admission":
                # Simulate Worker health endpoint becoming unreachable mid-rollback!
                state["worker_down"] = True
        return {"status": "rolled_back", "steps_completed": list(state["steps_run"])}

    monkeypatch.setattr(
        engine,
        "_build_reverse_cutover_packet",
        lambda *, as_of, **kw: {
            "packet_checksum": "9" * 64,
            "rollback": True,
            "controller_source_sha": "a" * 40,
            "effective_as_of": as_of,
            "writes": {},
            "ensemble_row": {"artifact_id": "old"},
        },
    )
    monkeypatch.setattr(r33_switch, "execute_reverse_cutover", _realistic_reverse, raising=False)
    w.deps.health_module = types.SimpleNamespace(
        h2=lambda **kw: {"status": "fail_attributable", "reasons": ["models_fully_missing"], "evidence": {}}
    )

    r_rb = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_rb["status"] == "rolled_back", r_rb
    assert state["steps_run"] == ["kv-config", "admission", "grant", "promotion", "r33-row"]
    assert state["worker_check_calls"] == 1

    # Case 2 (control): Worker unreachable BEFORE first KV write still stops cleanly with 0 steps written.
    w2 = _make_world(mode="on")
    assert engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)["status"] == "applied_unverified"
    steps_w2: list[str] = []
    w2.deps.check_worker_serves = lambda sha: {
        "status": "unreachable",
        "live_worker_sha": "unreadable",
        "controller_source_sha": sha,
        "serves_source": False,
        "reason": "worker_health_unreachable:timeout",
        "unreachable": True,
        "attempts": 3,
    }

    def _reverse_pre_kv_check(pkt, *, check_worker_serves=None, **kw):
        assert check_worker_serves is not None
        check_worker_serves()
        steps_w2.append("kv-config")
        return {"status": "rolled_back"}

    monkeypatch.setattr(r33_switch, "execute_reverse_cutover", _reverse_pre_kv_check, raising=False)
    w2.deps.health_module = types.SimpleNamespace(
        h2=lambda **kw: {"status": "fail_attributable", "reasons": ["models_fully_missing"], "evidence": {}}
    )
    with pytest.raises(engine.WorkerHealthUnreachableError):
        engine.run_auto_promotion(as_of="2027-02-09", deps=w2.deps)
    assert steps_w2 == []


def test_r4_f2_job_main_installs_pg_mirror_hook(monkeypatch):
    """CR r3 F2: r33_auto_promotion_job_main.main() installs pg_mirror.hook with source='controller:r33-auto-promotion'."""
    import pg_mirror.hook as pg_hook
    import r33_auto_promotion_job_main as job_main

    events: list[str] = []
    monkeypatch.setattr(pg_hook, "install", lambda *, source, **kw: events.append(f"install:{source}"))

    async def _fake_run() -> int:
        events.append("run")
        return 0

    monkeypatch.setattr(job_main, "_run", _fake_run)
    with pytest.raises(SystemExit) as exc:
        job_main.main()
    assert exc.value.code == 0
    assert events == ["install:controller:r33-auto-promotion", "run"]


def test_r4_s1_h2_consecutive_two_trading_days_single_model_platform_error_escalates():
    """CR r3 S1 (PR #776 S1): Same model + same platform error for 2 consecutive trading days while
    sibling models are normal escalates alert with operator guidance; same-day rerun or all-missing does not."""
    import r33_auto_promotion_job_main as job_main

    w = _make_world(mode="on")
    assert engine.run_auto_promotion(as_of=w.as_of, deps=w.deps)["status"] == "applied_unverified"
    roster_models = list(_load_active_pkt(w)["ensemble"]["model_order"])

    def _single_model_oom_h2(model: str = "tabm", err_code: str = "outofmemoryerror", missing: list[str] | None = None):
        miss = [model] if missing is None else list(missing)
        res = {
            "status": "inconclusive",
            "reasons": [f"platform_model_outage:{err_code}"],
            "evidence": {
                "coverage": {
                    "models_fully_missing": miss,
                    "by_model_keys": list(roster_models),
                    "model_errors_by_model": {m: {err_code: 42} for m in miss},
                    "pure_upstream_outage": False,
                    "platform_outage": {
                        "is_platform_outage": True,
                        "platform_reasons": [err_code],
                    },
                }
            },
        }
        return types.SimpleNamespace(h2=lambda **kw: deepcopy(res))

    # Day 1 (2027-02-09): first occurrence -> normal inconclusive, NOT escalated.
    w.deps.health_module = _single_model_oom_h2("tabm", "outofmemoryerror")
    r_d1 = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_d1["status"] == "inconclusive"
    assert not r_d1.get("escalated_alert")
    assert "operator_warning" not in r_d1

    # Same trading day re-run (2027-02-09): MUST NOT double-count as 2 consecutive days!
    r_d1_again = engine.run_auto_promotion(as_of="2027-02-09", deps=w.deps)
    assert r_d1_again["status"] == "inconclusive"
    assert not r_d1_again.get("escalated_alert")

    # Day 2 (2027-02-10): same model + same error while sibling models normal -> ESCALATED!
    r_d2 = engine.run_auto_promotion(as_of="2027-02-10", deps=w.deps)
    assert r_d2["status"] == "inconclusive"
    assert r_d2.get("escalated_alert") is True
    assert r_d2.get("severity") == "high"
    assert "可能是新名單造成的，請人工判斷要不要回滾" in str(r_d2.get("operator_warning") or "")
    assert r_d2["repeated_model_platform_errors"] == [
        {
            "model": "tabm",
            "error_code": "outofmemoryerror",
            "consecutive_trading_days": 2,
            "trading_days": ["2027-02-09", "2027-02-10"],
        }
    ]
    cb = job_main.classify_auto_promotion_callback(r_d2, as_of="2027-02-10", run_id="r-s1", duration_ms=50)
    assert cb["status"] == "error"
    assert cb["severity"] == "high"
    assert cb["metadata"]["escalated_alert"] is True
    assert "可能是新名單造成的，請人工判斷要不要回滾" in cb["summary"]

    # Day 3 (2027-02-11): all models missing (sibling models NOT normal) -> resets streak, NO escalation.
    w.deps.health_module = _single_model_oom_h2(
        "tabm", "outofmemoryerror", missing=list(roster_models)
    )
    r_d3 = engine.run_auto_promotion(as_of="2027-02-11", deps=w.deps)
    assert r_d3["status"] == "inconclusive"
    assert not r_d3.get("escalated_alert")

    # Day 4 (2027-02-12): tabm OOM again after break -> streak restarted at 1, NO escalation yet!
    w.deps.health_module = _single_model_oom_h2("tabm", "outofmemoryerror")
    r_d4 = engine.run_auto_promotion(as_of="2027-02-12", deps=w.deps)
    assert r_d4["status"] == "inconclusive"
    assert not r_d4.get("escalated_alert")


def test_r4_s3_transient_platform_failure_classifier_rejects_unrelated_substrings():
    """CR r3 S3: Tightened classifier accepts real transient platform errors and rejects unrelated substrings."""
    class _Gcs500Err(Exception):
        code = 500

    for exc in (
        engine.WorkerHealthUnreachableError("worker_health_unreachable:timeout"),
        RuntimeError("kv_write_failed:503_service_unavailable:trading:config"),
        RuntimeError("GCS 503 Service Unavailable"),
        RuntimeError("d1_ops_503"),
        RuntimeError("HTTP 500 Internal Server Error"),
        RuntimeError("network is unreachable"),
        TimeoutError("timed out"),
        _Gcs500Err("500 GET https://storage.googleapis.com/bucket/obj"),
    ):
        assert engine._is_transient_platform_failure(exc) is True, repr(exc)

    for exc in (
        RuntimeError("row 500 invalid in serving table"),
        RuntimeError("cohort_202500_checksum_mismatch"),
        RuntimeError("neural_network_weight_corrupt"),
        RuntimeError("parquet_file_unreadable_schema"),
        RuntimeError("publisher_dry_run_not_promotable:bad_bundle"),
    ):
        assert engine._is_transient_platform_failure(exc) is False, repr(exc)


def test_r4_s4_unwind_without_four_places_reverted_blocks_transient_retry(monkeypatch):
    """CR r3 S4 (mutation gap 1): Even if unwind reports unwound=True on a transient 503,
    if ANY of the 4 live stores was not actually reverted to prior, MUST NOT enter retryable 'decided'."""
    # Subcase A: trading:config KV remains dirty (candidate config instead of prior) after unwind.
    w = _make_world(mode="on")
    orig_write = w.deps.kv_write

    def _fail_grant_503(key, val):
        if key == RUNTIME_KEY and val != w.prior:
            raise RuntimeError("kv_write_failed:503_service_unavailable:" + key)
        orig_write(key, val)

    w.deps.kv_write = _fail_grant_503
    # Simulate an unwind bug that claims rolled_back/unwound=True while leaving trading:config dirty!
    monkeypatch.setattr(
        engine,
        "_unwind_partial_forward",
        lambda pkt, deps, *, failed_step: {"status": "rolled_back", "unwound": True, "failed_step": failed_step},
    )
    r = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r["status"] == "rolled_back", r
    assert not r.get("retryable")
    assert w.learning.auto_rows[w.cohort_id]["status"] == "rolled_back"
    unwind_keys = [k for k in w.bucket.objects if "/rollback/unwind-grant-" in k]
    assert len(unwind_keys) == 1
    unwind_doc = json.loads(w.bucket.objects[unwind_keys[0]].decode("utf-8"))
    assert unwind_doc["transient_platform_failure"] is True
    assert unwind_doc["four_places_verified_reverted"] is False
    assert unwind_doc["eligible_for_transient_retry"] is False

    # Subcase B: KV/admission/grant reverted, but D1 r33_row still lingers -> ALSO blocks retry!
    w2 = _make_world(mode="on")
    orig_write2 = w2.deps.kv_write

    def _fail_promo_503(pkt, confirm):
        raise RuntimeError("d1_503_service_unavailable")

    w2.deps.promote_forward = _fail_promo_503
    # Unwind reverts KV/admission/grant cleanly, but deliberately leaves D1 r33_row behind!
    def _partial_unwind_leaves_r33_row(pkt, deps, *, failed_step):
        for s in ("grant", "admission", "kv-config"):
            w_spec = pkt["writes"][s]
            orig_write2(w_spec["key"], w_spec["before"])
        return {"status": "rolled_back", "unwound": True, "failed_step": failed_step}

    monkeypatch.setattr(engine, "_unwind_partial_forward", _partial_unwind_leaves_r33_row)
    r2 = engine.run_auto_promotion(as_of="2027-02-08", deps=w2.deps)
    assert r2["status"] == "rolled_back", r2
    assert not r2.get("retryable")
    assert w2.learning.auto_rows[w2.cohort_id]["status"] == "rolled_back"
    assert any(
        row.get("cohort_id") == w2.cohort_id for row in w2.learning.ensemble_rows.values()
    )  # r33_row was indeed still present
    unwind_keys2 = [k for k in w2.bucket.objects if "/rollback/unwind-promotion-" in k]
    assert len(unwind_keys2) == 1
    unwind_doc2 = json.loads(w2.bucket.objects[unwind_keys2[0]].decode("utf-8"))
    assert unwind_doc2["four_places_verified_reverted"] is False
    assert unwind_doc2["eligible_for_transient_retry"] is False


# ── CR r5: provenance must state what the comparison actually used ──


def _official_nonregression_objects(w) -> list[str]:
    return [p for p in w.bucket.objects if p.endswith(
        (r33_switch.NONREGRESSION_NAME, r33_switch.NONREGRESSION_PROVENANCE_NAME))]


def _with_comparison_fields(w, **overrides):
    orig = w.deps.degradation_runner

    def _run(*a, **k):
        out = orig(*a, **k)
        for key, val in overrides.items():
            if val is None:
                out.pop(key, None)
            else:
                out[key] = val
        return out

    w.deps.degradation_runner = _run


@pytest.mark.parametrize("mode", ["on", "dry_run"])
@pytest.mark.parametrize("prior_has_cutover", [False, True])
@pytest.mark.parametrize("case", ["other_roster", "missing", "empty", "other_prev_cohort"])
def test_r5_comparison_not_against_live_serving_fails_closed(monkeypatch, mode, prior_has_cutover, case):
    """prior_has_cutover=False is the usual live grant: a release re-pin carries no top-level approved_r33_cutover."""
    monkeypatch.setattr("services.active8_paper_admission.validate_admission",
                        lambda admission, *, artifact, now=None: deepcopy(admission))
    monkeypatch.setattr("services.active8_paper_admission.validate_runtime_approval",
                        lambda approval, admission, *, now=None: deepcopy(approval))
    w = _make_world(mode=mode)
    roster = list(w.serving_table["model_order"])
    if prior_has_cutover:
        w.kv_json[RUNTIME_KEY]["approved_r33_cutover"] = {"artifacts": {m: {} for m in roster}}
    _with_comparison_fields(w, **{
        "other_roster": {"serving_models": roster[:-1]},
        "missing": {"serving_models": None},
        "empty": {"serving_models": []},
        "other_prev_cohort": {"prev_cohort_id": "2026-12"},
    }[case])
    pointer_before = dict(w.learning.pointer)
    with pytest.raises(RuntimeError, match="r33_auto_promotion:nonregression_comparison_"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert w.kv_writes == []
    assert dict(w.learning.pointer) == pointer_before
    # Nothing sealed: a corrected rerun must not hit a write-once conflict.
    assert _official_nonregression_objects(w) == []


def test_r5_live_ensemble_row_differs_from_sealed_live_bundle_fails_closed():
    """Same authority as the manual tool: the live cohort's sealed bundle, not the D1 row the snapshot came from."""
    w = _make_world(mode="on")
    path = f"{BUNDLE_PREFIX}/2027-01/bundle.json"
    live = json.loads(w.bucket.objects[path])
    live["calibration"] = {"model_order": list(w.serving_table["model_order"])[:-1]}
    w.bucket.seed_json(path, live)
    with pytest.raises(RuntimeError, match="nonregression_comparison_serving_models_mismatch"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert w.kv_writes == []
    assert _official_nonregression_objects(w) == []


@pytest.mark.parametrize("mode", ["on", "dry_run"])
def test_r5_provenance_path_and_content(mode):
    w = _make_world(mode=mode)
    res = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert res["status"] in ("applied_unverified", "dry_run"), res
    official = r33_switch.nonregression_provenance_path("2027-02")
    found = [p for p in w.bucket.objects if p.endswith(r33_switch.NONREGRESSION_PROVENANCE_NAME)]
    if mode == "on":
        assert found == [official]
    else:
        assert len(found) == 1 and found[0].startswith(engine.DRY_RUN_PREFIX) and found[0] != official
    doc = json.loads(w.bucket.objects[found[0]])
    assert doc["serving_models"] == list(w.serving_table["model_order"])
    assert doc["prev_cohort_id"] == "2027-01"


def test_r5_transient_classifier_real_gcs_errors_and_custom_codes():
    from google.api_core import exceptions as gexc

    # google.api_core codes are http.HTTPStatus members, not plain ints.
    for cls in (gexc.InternalServerError, gexc.BadGateway, gexc.ServiceUnavailable,
                gexc.GatewayTimeout, gexc.TooManyRequests):
        assert engine._is_transient_platform_failure(cls("GET https://storage/o: backendError")) is True, cls
    for cls in (gexc.Forbidden, gexc.NotFound, gexc.PreconditionFailed, gexc.BadRequest):
        assert engine._is_transient_platform_failure(cls("GET https://storage/o: denied")) is False, cls

    class _AppError(RuntimeError):
        def __init__(self, code):
            super().__init__("application_rejected")
            self.code = code

    for code in (600, 1001, 1101, 7500, True, "503"):
        assert engine._is_transient_platform_failure(_AppError(code)) is False, code


@pytest.mark.parametrize("key,val", [
    ("recipe_bh_q", None), ("recipe_bh_q", 0.0), ("recipe_bh_q", 1.5), ("recipe_bh_q", True),
    ("recipe_net_excess_insufficient", None), ("recipe_net_excess_insufficient", "pass"),
])
def test_r5_policy_v2_nonregression_fields_fail_closed(key, val):
    policy = deepcopy(engine.load_policy()[0])
    policy["thresholds"]["l3_monthly_nonregression"][key] = val
    with pytest.raises(ValueError, match="l3_monthly_nonregression"):
        engine.validate_policy(policy)


def test_r5_live_bundle_calibration_and_artifacts_disagree_fails_closed():
    w = _make_world(mode="on")
    path = f"{BUNDLE_PREFIX}/2027-01/bundle.json"
    live = json.loads(w.bucket.objects[path])
    live["artifacts"] = {m: {} for m in live["calibration"]["model_order"][:-1]}
    w.bucket.seed_json(path, live)
    with pytest.raises(RuntimeError, match="live_bundle_serving_models_mismatch"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert w.kv_writes == [] and _official_nonregression_objects(w) == []


@pytest.mark.parametrize(
    "bad_inputs",
    [
        {"bundle_uri": "gs://stockvision-models/r33/monthly_candidates/2027-02/bundle.json"},
        {"bucket_leak": "stockvision-models/secret"},
    ],
)
def test_r5_s2_provenance_sanitization_rejects_bucket_and_gs_uri(bad_inputs):
    """CR r5 S2: Automatic provenance fails closed via assert_provenance_sanitized before writing."""
    w = _make_world(mode="dry_run", has_auto_table=False)
    _with_comparison_fields(w, inputs=bad_inputs)
    with pytest.raises(ValueError, match="provenance_forbidden_"):
        engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert w.kv_writes == []
    assert not any(p.endswith(r33_switch.NONREGRESSION_PROVENANCE_NAME) for p in w.bucket.objects)
