"""research_ab_runner on a fake bucket and fake Modal calls: gate, deadline, isolation, receipts and report."""
import asyncio
import hashlib
import io
import json
from types import SimpleNamespace

import numpy as np
import pytest

from app import research_ab_runner as rr
from app import research_arms


class Blob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def exists(self):
        return self.name in self.store.values

    def download_as_bytes(self):
        return self.store.values[self.name]

    def upload_from_string(self, body, content_type=None, if_generation_match=None):
        if if_generation_match == 0 and self.name in self.store.values:
            raise RuntimeError("precondition failed")
        self.store.values[self.name] = body if isinstance(body, bytes) else body.encode()
        self.store.writes.append(self.name)


class Bucket:
    def __init__(self, values=None):
        self.values, self.writes, self.name = dict(values or {}), [], "b"

    def blob(self, name):
        return Blob(self, name)


def oof_bytes(dates, symbols, scores, targets, model):
    out = io.BytesIO()
    np.savez(out, metadata=np.asarray(json.dumps({"model_name": model})), raw_scores=np.asarray(scores, float),
             targets=np.asarray(targets, float), dates=np.asarray(dates, dtype=object),
             symbols=np.asarray(symbols, dtype=object))
    return out.getvalue()


DAYS = [f"2026-06-{d:02d}" for d in range(1, 11)]
SYMS = [f"{1100 + i}" for i in range(40)]


def synthetic(seed, *, signal, ties=0):
    rng = np.random.default_rng(seed)
    dates, symbols, scores, targets = [], [], [], []
    for day in DAYS:
        y = rng.normal(size=len(SYMS))
        s = signal * y + rng.normal(size=len(SYMS))
        if ties:
            s[:ties] = 0.5
        dates += [day] * len(SYMS)
        symbols += SYMS
        scores += s.tolist()
        targets += y.tolist()
    return dates, symbols, scores, targets


def request(arms=("GNN_LEAKY",), folds=("w0",), **extra):
    fold_payloads = [{"cohort_id": "c", "fold_id": f, "window_id": int(f[1:]), "output_model_version": f"c-{f}"}
                     for f in folds]
    return {"cohort_id": "c", "manifest_path": "m.json", "manifest_checksum": "x", "arms": list(arms),
            "fold_payloads": fold_payloads, "family_payloads": {"GNN": {"epochs": 36}}, **extra}


class Clock:
    def __init__(self, start=1_800_000_000.0):
        self.t = start

    def __call__(self):
        return self.t

    async def sleep(self, seconds):
        self.t += seconds
        await asyncio.sleep(0)


def launcher(bucket, clock, *, outcome=None, seconds=100.0):
    calls, cancels = [], []

    async def launch(name, payload):
        spec = payload[research_arms.PAYLOAD_KEY]
        fold = payload["fold_id"]
        calls.append((name, spec["alias"], fold, payload))

        async def get():
            clock.t += seconds
            kind = (outcome or {}).get((spec["alias"], fold), "ok")
            if kind == "raise":
                raise RuntimeError("preempted")
            if kind == "error":
                return {"error": "CUDA out of memory"}
            if kind == "hang":
                await asyncio.Event().wait()
            path = f"{spec['output_prefix']}/oof/c/{fold}/{spec['alias'].lower()}.npz"
            raw = oof_bytes(*synthetic(7, signal=0.8), model=spec["alias"])
            bucket.values[path] = raw
            return {"oof_artifact": {"path": path, "payload_checksum": hashlib.sha256(raw).hexdigest()},
                    "oos_ic": 0.3, "metadata": {"metrics": {"dead_zone_share": 0.0}}}

        async def cancel(terminate_containers=False):
            cancels.append((spec["alias"], fold, terminate_containers))
        return SimpleNamespace(get=SimpleNamespace(aio=get), cancel=SimpleNamespace(aio=cancel))
    return launch, calls, cancels


def family_loader(signal=0.2, ties=8):
    def load(model, fold):
        d, s, sc, t = synthetic(7, signal=signal, ties=ties)
        return {"dates": d, "symbols": s, "scores": np.asarray(sc), "targets": np.asarray(t), "metadata": {}}
    return load


def go(req, bucket, clock, launch, **kw):
    return asyncio.run(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                              load_family_oof=kw.get("load", family_loader())))


def test_waits_for_the_formal_bundle_then_trains_and_reports_only_under_research_prefix():
    bucket, clock = Bucket(), Clock()
    launch, calls, _ = launcher(bucket, clock)
    seal_at = clock.t + 3 * rr.POLL_S

    async def sleep(seconds):
        clock.t += seconds
        if clock.t >= seal_at:
            bucket.values["r33/monthly_candidates/c/bundle.json"] = b"{}"
    out = asyncio.run(rr.run(request(), bucket=bucket, launch=launch, clock=clock, sleep=sleep,
                             load_family_oof=family_loader()))
    assert out["receipt_status"] == {"ready": 1}
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["formal_gate"]["reason"] == "bundle_sealed"
    assert report["run"]["formal_gate"]["waited_s"] >= 3 * rr.POLL_S
    assert calls and calls[0][0] == research_arms.GPU_FUNCTION
    # Every write lands under research_ab/c/ except the fake trainer's OOF (also there).
    assert all(name.startswith("research_ab/c/") for name in bucket.writes)
    arm = report["arms"]["GNN_LEAKY"]
    assert arm["ready_folds"] == 1 and arm["compare_to"] == "GNN"
    paired = arm["common_rows"]["paired"]
    assert paired["common_days"] == len(DAYS) and paired["ic_diff"]["mean"] > 0
    assert arm["common_rows"]["base"]["tie_flagged_days"] == 0  # 8/40 = 20% ties but < 20 rows
    assert arm["common_rows"]["base"]["tie_max_share_max"] == pytest.approx(8 / 40)
    assert arm["common_rows"]["arm"]["tie_max_share_max"] == pytest.approx(1 / 40)


@pytest.mark.parametrize("artifact,reason", [("selection", "roster_selection_fail_closed"),
                                             ("checks", "oof_checks_failed")])
def test_a_formal_run_that_will_not_full_fit_releases_the_gate(artifact, reason):
    values = {"selection": {"r33/monthly_candidates/c/roster_selection.json": json.dumps({"status": "fail_closed"}).encode()},
              "checks": {"r33/monthly_candidates/c/oof_checks.json": json.dumps(
                  {"result": {"checks": {"leakage": {"passed": True}, "inversion": {"passed": False},
                                         "tail_guard": {"passed": True}}}}).encode()}}[artifact]
    assert rr.full_fit_settled(Bucket(values), "c") == reason
    assert rr.full_fit_settled(Bucket(), "c") is None
    assert rr.full_fit_settled(Bucket({"r33/monthly_candidates/c/roster_selection.json":
                                       json.dumps({"status": "selected"}).encode()}), "c") is None


def test_failures_are_receipts_and_past_the_deadline_nothing_starts():
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()
    deadline = rr.datetime.fromtimestamp(clock.t + 25, tz=rr.timezone.utc).isoformat()
    outcomes = {("GNN_LEAKY", "w0"): "raise", ("GNN_LEAKY", "w1"): "error"}
    launch, calls, cancels = launcher(bucket, clock, outcome=outcomes, seconds=10)
    req = request(folds=("w0", "w1", "w2", "w3", "w4"), research_arms_deadline_utc=deadline, research_arms_gpu_parallel=1)
    out = asyncio.run(asyncio.wait_for(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                                              load_family_oof=family_loader()), 30))
    receipts = {f: json.loads(bucket.values[rr.receipt_path("c", "GNN_LEAKY", f)]) for f in ("w0", "w1", "w2", "w3", "w4")}
    assert receipts["w0"]["status"] == "failed" and "preempted" in receipts["w0"]["error"]
    assert receipts["w1"]["status"] == "failed" and receipts["w1"]["error"] == "CUDA out of memory"
    assert receipts["w2"]["status"] == "ready"  # started at t+20, before the deadline
    assert receipts["w3"]["status"] == receipts["w4"]["status"] == "skipped_deadline"
    assert [c[2] for c in calls] == ["w0", "w1", "w2"] and cancels == []
    assert out["receipt_status"] == {"failed": 2, "ready": 1, "skipped_deadline": 2}
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["partial"] is True and report["arms"]["GNN_LEAKY"]["ready_folds"] == 1


def test_hang_is_cancelled_at_the_deadline(monkeypatch):
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()
    real_wait_for = asyncio.wait_for

    async def short_wait_for(aw, timeout):  # the fake clock does not advance while a call hangs
        return await real_wait_for(aw, min(timeout, 0.05))
    monkeypatch.setattr(rr.asyncio, "wait_for", short_wait_for)
    launch, _, cancels = launcher(bucket, clock, outcome={("GNN_LEAKY", "w0"): "hang"}, seconds=0)
    out = asyncio.run(rr.run(request(), bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                             load_family_oof=family_loader()))
    receipt = json.loads(bucket.values[rr.receipt_path("c", "GNN_LEAKY", "w0")])
    assert receipt["status"] == "timeout_deadline" and cancels == [("GNN_LEAKY", "w0", True)]
    assert out["receipt_status"] == {"timeout_deadline": 1}


def test_ready_receipts_are_reused_and_not_retrained():
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()
    launch, calls, _ = launcher(bucket, clock)
    go(request(), bucket, clock, launch)
    go(request(), bucket, clock, launch)
    assert len(calls) == 1


def test_an_artifact_outside_the_research_prefix_is_not_ready():
    fields = rr.result_receipt_fields({"oof_artifact": {"path": "universal/oof/c/w0/gnn.npz", "payload_checksum": "x"}})
    assert fields["status"] == "failed" and "outside_research_prefix" in fields["error"]


def test_default_deadline_is_the_next_weekday_taiwan_noon():
    def at(iso):
        return rr.datetime.fromisoformat(iso).timestamp()
    noon_mon = at("2026-12-07T04:00:00+00:00")  # Mon 12/7 12:00 TW
    assert rr.default_deadline(at("2026-12-06T12:00:00+00:00")) == noon_mon   # Sun 20:00 TW spawn
    assert rr.default_deadline(at("2026-12-06T08:00:00+00:00")) == noon_mon   # Sun 16:00 TW spawn: 20 h
    assert rr.default_deadline(at("2026-12-06T02:00:00+00:00")) == at("2026-12-07T00:00:00+00:00")  # 22 h cap
    assert rr.default_deadline(at("2026-12-06T23:00:00+00:00")) == noon_mon   # Mon 07:00 TW spawn: 5 h
    assert rr.default_deadline(at("2026-12-07T03:30:00+00:00")) == at("2026-12-08T01:30:00+00:00")  # cap
    assert rr.default_deadline(at("2026-12-04T10:00:00+00:00")) == at("2026-12-05T08:00:00+00:00")  # Fri: cap


def test_a_formal_run_that_never_settles_trains_nothing():
    bucket, clock = Bucket(), Clock()
    deadline = rr.datetime.fromtimestamp(clock.t + 5 * rr.POLL_S, tz=rr.timezone.utc).isoformat()
    launch, calls, _ = launcher(bucket, clock)
    out = go(request(folds=("w0", "w1"), research_arms_deadline_utc=deadline), bucket, clock, launch)
    assert calls == [] and out["receipt_status"] == {"skipped_formal_not_settled": 2}
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["formal_gate"]["status"] == "max_wait_elapsed" and report["run"]["partial"] is True
    assert all(name.startswith("research_ab/c/") for name in bucket.writes)


def test_plan_orders_whole_arms_first_in_registry_order():
    jobs = rr.plan(request(arms=("TabM_SCALEMAD", "GNN_LEAKY"), folds=("w0", "w1"))
                   | {"family_payloads": {"GNN": {}, "TabM": {}}})
    assert [(j["alias"], j["fold_id"]) for j in jobs] == [("GNN_LEAKY", "w0"), ("GNN_LEAKY", "w1"),
                                                         ("TabM_SCALEMAD", "w0"), ("TabM_SCALEMAD", "w1")]
