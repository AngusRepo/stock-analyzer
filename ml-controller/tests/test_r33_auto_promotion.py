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
            rows = sorted(
                self.selection_rows,
                key=lambda r: (r.get("knowledge_cutoff_date", ""), r.get("created_at", "")),
                reverse=True,
            )
            return [dict(r) for r in rows[:1]]
        if "FROM active8_ensemble_pointer_v1" in s:
            return [dict(self.pointer)]
        if "FROM active8_ensemble_artifacts_v1" in s:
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


def _make_world(
    *,
    mode: object = "on",
    cohort_id: str = "2027-02",
    knowledge_cutoff: str = "2027-02-05",
    full_fit_max: str = "2027-01-29",
    live_cohort: str = "2027-01",
    live_cutoff: str = "2027-01-02",
    selection_status: str = "selected",
    warm_start_enabled: bool = True,
    has_auto_table: bool = True,
    nonregression_diffs: dict | None = None,
    as_of: str = "2027-02-08",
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
    sanity = _sanity(serving_table, merged["fees"])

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

    promo_state = {"dry_run": {"status": "dry_run", "can_promote": True}, "fail_confirm": False}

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

    clock_state = {"now": datetime(2027, 2, 8, 1, 0, 0, tzinfo=timezone.utc)}
    run_counter = {"n": 0}

    def _next_run_id() -> str:
        run_counter["n"] += 1
        return f"run-{run_counter['n']:04d}"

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
        rebuild_serving_table=lambda b, m, est, adm: (deepcopy(serving_table), deepcopy(sanity)),
        resolve_serving_pool=_resolve_pool,
        degradation_runner=_degradation_runner,
        pipeline_status_reader=lambda d: ops_state["pipeline_status"],
        now_fn=lambda: clock_state["now"],
        run_id_fn=_next_run_id,
        controller_source_sha=lambda: "a" * 40,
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
        resolver_state=resolver_state,
        clock_state=clock_state,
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
def test_group7_cli_lock_blocks_prepare_and_activate_when_mode_not_off(monkeypatch, tmp_path, auto_mode):
    inputs = _inputs()
    packet = r33_switch.prepare(**inputs)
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

    with pytest.raises(SystemExit, match="r33_cutover_cli_locked_by_auto_promotion"):
        cli_tool.prepare(Namespace(out=tmp_path))
    with pytest.raises(SystemExit, match="r33_cutover_cli_locked_by_auto_promotion"):
        cli_tool.activate(Namespace(out=tmp_path, step="kv-config", execute=True), undo=False)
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
    manual_packet = r33_switch.prepare(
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
    assert res["unwind"]["steps_unwound"] == ["admission", "kv-config"]
    # Live KV restored to exact pre-cutover values
    assert w.kv_json["trading:config"] == w.raw
    assert w.kv_json[ADMISSION_KEY] == w.old_admission
    assert w.kv_json[RUNTIME_KEY] == w.prior


# ── FastAPI Router & Auth Tests ──


def test_router_registered_on_main_app_and_enforces_schema_and_rehearsal_400(monkeypatch):
    from fastapi.testclient import TestClient
    import main as controller_main
    from routers import r33_auto_promotion as route_mod

    paths = {r.path for r in controller_main.app.routes}
    assert "/r33/auto_promotion/run" in paths
    assert "/r33/auto_promotion/status" in paths

    # Ensure verify_token dependency is mounted on the routes
    for route in controller_main.app.routes:
        if getattr(route, "path", None) in ("/r33/auto_promotion/run", "/r33/auto_promotion/status"):
            dep_calls = [d.call for d in route.dependant.dependencies]
            assert controller_main.verify_token in dep_calls

    client = TestClient(controller_main.app)

    # Extra unknown fields rejected (422)
    resp_extra = client.post("/r33/auto_promotion/run", json={"as_of": "2027-02-08", "force": True})
    assert resp_extra.status_code == 422

    # rehearsal in mode=on -> HTTP 400
    def _raise_bad_req(**kw):
        raise engine.AutoPromotionBadRequest("rehearsal_only_allowed_in_dry_run")

    monkeypatch.setattr(route_mod, "run_auto_promotion", _raise_bad_req)
    resp_400 = client.post(
        "/r33/auto_promotion/run",
        json={"as_of": "2027-02-08", "rehearsal": {"assume_live_cohort": "2026-11"}},
    )
    assert resp_400.status_code == 400
    assert "rehearsal_only_allowed_in_dry_run" in resp_400.json()["detail"]

    # GET /status delegates cleanly
    monkeypatch.setattr(
        route_mod,
        "get_auto_promotion_status",
        lambda cohort_id=None: {"mode": "off", "cohort_id": cohort_id, "table_exists": False},
    )
    resp_status = client.get("/r33/auto_promotion/status?cohort_id=2027-02")
    assert resp_status.status_code == 200
    assert resp_status.json() == {"mode": "off", "cohort_id": "2027-02", "table_exists": False}
