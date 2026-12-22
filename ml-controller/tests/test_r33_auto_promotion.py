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
        bucket.seed_json(f"{BUNDLE_PREFIX}/{live_cohort}/bundle.json", {"cohort_id": live_cohort, "status": "sealed", "knowledge_cutoff_date": live_cutoff})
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
    assert nr == {"hac_level": 0.9, "min_upper_bound": 0.0, "min_paired_days": 20}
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
    w_dry.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-11/bundle.json", {"knowledge_cutoff_date": "2026-11-05"})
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


def test_h2_pass_wait_inconclusive_and_rollback_transitions():
    w = _make_world(mode="on")
    r1 = engine.run_auto_promotion(as_of="2027-02-08", deps=w.deps)
    assert r1["status"] == "applied_unverified"
    pkt = json.loads(w.bucket.objects[f"{engine.AUTO_PROMOTION_PREFIX}/{w.cohort_id}/packet.json"].decode("utf-8"))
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
    pkt = json.loads(w.bucket.objects[f"{engine.AUTO_PROMOTION_PREFIX}/{w.cohort_id}/packet.json"].decode("utf-8"))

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
    assert res["status"] == "rolled_back"
    assert res["failed_step"] == "grant"
    assert res["unwind"]["unwound"] is True
    assert res["unwind"]["steps_unwound"] == ["grant", "admission", "kv-config"]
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
    pkt = json.loads(w.bucket.objects[f"{engine.AUTO_PROMOTION_PREFIX}/{w.cohort_id}/packet.json"].decode("utf-8"))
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
    "crash_after_receipt",
    [
        "degradation_check.json",
        "packet.json",
        "health/h0.json",
        "decision.json",
        "steps/promotion.json",
        "health/h1.json",
    ],
)
def test_f4_crash_after_every_receipt_before_d1_upsert_recovers_cleanly(crash_after_receipt):
    """F4: Crash right after writing any timestamped receipt (before D1 write) must recover on retry."""
    w = _make_world(mode="on")
    crashed = {"done": False}
    orig_blob = w.bucket.blob

    def _wrapping_blob(name: str):
        b = orig_blob(name)
        orig_upload = b.upload_from_string

        def _upload(data, content_type=None, if_generation_match=None):
            orig_upload(data, content_type=content_type, if_generation_match=if_generation_match)
            if not crashed["done"] and name.endswith("/" + crash_after_receipt):
                crashed["done"] = True
                raise KeyboardInterrupt("simulated_crash_after_" + crash_after_receipt)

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

    # Case B: promotion commits, then writing steps/promotion.json fails -> stays applying (NO rollback_failed), recovers to H1!
    w2 = _make_world(mode="on")
    orig_blob = w2.bucket.blob
    fail_once = {"flag": True}

    def _fail_promo_receipt(name: str):
        b = orig_blob(name)
        if name.endswith("/steps/promotion.json") and fail_once["flag"]:
            orig_up = b.upload_from_string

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
    assert f"{engine.AUTO_PROMOTION_PREFIX}/{w2.cohort_id}/steps/promotion.json" in w2.bucket.objects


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
    pkt = json.loads(w.bucket.objects[f"{engine.AUTO_PROMOTION_PREFIX}/{w.cohort_id}/packet.json"].decode("utf-8"))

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

    # 2. Worker unit mismatch blocks before kv-config write (0 KV writes!).
    w2 = _make_world(mode="on")
    w2.worker_serves_state["serves_source"] = False
    w2.worker_serves_state["kv_config_blocked"] = True
    w2.worker_serves_state["live_worker_sha"] = "b" * 40
    with pytest.raises(RuntimeError, match="worker_not_the_deployed_source"):
        engine.run_auto_promotion(as_of=w2.as_of, deps=w2.deps)
    assert w2.kv_writes == []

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
    # S1: Missing services.r33_auto_promotion_health fails closed (no silent stub).
    monkeypatch.setitem(sys.modules, "services.r33_auto_promotion_health", None)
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
    w_reh.bucket.seed_json(f"{BUNDLE_PREFIX}/2026-11/bundle.json", {"cohort_id": "2026-11", "knowledge_cutoff_date": "2026-11-05"})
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
