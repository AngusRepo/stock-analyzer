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
    """GCS-like: every write bumps the object's generation; if_generation_match=0 means "no object yet"."""

    def __init__(self, store, name, generation=None):
        self.store, self.name, self.generation = store, name, generation

    def exists(self):
        return self.name in self.store.values

    def download_as_bytes(self, if_generation_match=None):
        if if_generation_match is not None and if_generation_match != self.store.generation(self.name):
            raise RuntimeError("precondition failed")
        return self.store.values[self.name]

    def upload_from_string(self, body, content_type=None, if_generation_match=None):
        if self.store.before_upload:
            self.store.before_upload(self.name, if_generation_match)
        if if_generation_match is not None and if_generation_match != self.store.generation(self.name):
            raise RuntimeError("precondition failed")
        self.store.generations[self.name] = self.store.generation(self.name) + 1
        self.store.values[self.name] = body if isinstance(body, bytes) else body.encode()
        self.store.writes.append(self.name)


class Bucket:
    def __init__(self, values=None):
        self.values, self.writes, self.name = dict(values or {}), [], "b"
        self.generations, self.before_upload = {}, None

    def generation(self, name):  # objects seeded or written straight into values are generation 1
        return self.generations.get(name, 1) if name in self.values else 0

    def blob(self, name):
        return Blob(self, name)

    def get_blob(self, name):
        return Blob(self, name, self.generation(name)) if name in self.values else None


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


SUNDAY_20_TW = 1796558400.0  # 2026-12-06T12:00:00Z, outside every rollout window; next one Mon 04:00Z


class Clock:
    def __init__(self, start=SUNDAY_20_TW):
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


def test_failures_are_receipts_and_a_fold_whose_timeout_does_not_fit_never_starts():
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()
    fits = research_arms.FUNCTION_TIMEOUT_S + rr.LAUNCH_MARGIN_S
    deadline = rr.datetime.fromtimestamp(clock.t + fits + 25, tz=rr.timezone.utc).isoformat()
    outcomes = {("GNN_LEAKY", "w0"): "raise", ("GNN_LEAKY", "w1"): "error"}
    launch, calls, cancels = launcher(bucket, clock, outcome=outcomes, seconds=10)
    req = request(folds=("w0", "w1", "w2", "w3", "w4"), research_arms_deadline_utc=deadline, research_arms_gpu_parallel=1)
    out = asyncio.run(asyncio.wait_for(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                                              load_family_oof=family_loader()), 30))
    receipts = {f: json.loads(bucket.values[rr.receipt_path("c", "GNN_LEAKY", f)]) for f in ("w0", "w1", "w2", "w3", "w4")}
    assert receipts["w0"]["status"] == "failed" and "preempted" in receipts["w0"]["error"]
    assert receipts["w1"]["status"] == "failed" and receipts["w1"]["error"] == "CUDA out of memory"
    assert receipts["w2"]["status"] == "ready"  # started at t+20: its full timeout still fits
    assert receipts["w3"]["status"] == receipts["w4"]["status"] == "skipped_deadline"
    assert receipts["w3"]["error"] == "function_timeout_does_not_fit_before_deadline"
    assert [c[2] for c in calls] == ["w0", "w1", "w2"] and cancels == []
    assert out["receipt_status"] == {"failed": 2, "ready": 1, "skipped_deadline": 2}
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["partial"] is True and report["arms"]["GNN_LEAKY"]["ready_folds"] == 1


def test_hang_is_cancelled_at_the_deadline(monkeypatch):
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock()
    real_wait_for = asyncio.wait_for

    timeouts = []

    async def short_wait_for(aw, timeout):  # the fake clock does not advance while a call hangs
        timeouts.append(timeout)
        return await real_wait_for(aw, min(timeout, 0.05))
    monkeypatch.setattr(rr.asyncio, "wait_for", short_wait_for)
    launch, _, cancels = launcher(bucket, clock, outcome={("GNN_LEAKY", "w0"): "hang"}, seconds=0)
    out = asyncio.run(rr.run(request(), bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                             load_family_oof=family_loader()))
    # spawn under its own bound; the result wait runs exactly to the deadline (Mon 12:00 TW, 16 h out).
    assert timeouts[:2] == [rr.SPAWN_TIMEOUT_S, 16 * 3600 - rr.CANCEL_TIMEOUT_S]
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


def test_default_deadline_is_the_next_rollout_window_start():
    def at(iso):
        return rr.datetime.fromisoformat(iso).timestamp()
    mon_noon = at("2026-12-07T04:00:00+00:00")  # Mon 12/7 12:00 TW
    assert rr.default_deadline(at("2026-12-06T12:00:00+00:00")) == mon_noon   # Sun 20:00 TW
    assert rr.default_deadline(at("2026-12-06T08:00:00+00:00")) == mon_noon   # Sun 16:00 TW: 20 h
    assert rr.default_deadline(at("2026-12-06T02:00:00+00:00")) == at("2026-12-07T00:00:00+00:00")  # 22 h cap
    assert rr.default_deadline(at("2026-12-06T23:00:00+00:00")) == mon_noon   # Mon 07:00 TW
    # Inside a weekday window (Mon 11:30-23:00 TW): stop at once, never across the post-close rollout.
    for inside in ("2026-12-07T04:00:00+00:00", "2026-12-07T12:21:00+00:00", "2026-12-07T14:59:00+00:00"):
        assert rr.default_deadline(at(inside)) == at(inside)
    # Mon 23:00 TW (window end) runs to Tue 12:00 TW.
    assert rr.default_deadline(at("2026-12-07T15:00:00+00:00")) == at("2026-12-08T04:00:00+00:00")
    # Fri 23:30 TW: the weekend has no window; the 22 h cap stops it Sat 21:30 TW.
    assert rr.default_deadline(at("2026-12-04T15:30:00+00:00")) == at("2026-12-05T13:30:00+00:00")
    assert not rr.in_rollout_window(at("2026-12-05T06:00:00+00:00"))  # Saturday


def test_spawned_inside_a_rollout_window_runs_nothing_and_exits():
    start = rr.datetime.fromisoformat("2026-12-07T06:00:00+00:00").timestamp()  # Mon 14:00 TW
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock(start)
    launch, calls, _ = launcher(bucket, clock)
    out = go(request(folds=("w0", "w1")), bucket, clock, launch)
    assert calls == [] and out["receipt_status"] == {"skipped_deadline": 2} and clock.t == start
    assert json.loads(bucket.values["research_ab/c/request.json"])["arms"] == ["GNN_LEAKY"]


def test_the_deadline_counts_from_the_spawn_not_a_queued_start():
    spawn = rr.datetime.fromisoformat("2026-12-07T03:00:00+00:00").timestamp()  # Mon 11:00 TW
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}"}), Clock(SUNDAY_20_TW + 86400 * 2 + 4 * 3600)
    launch, calls, _ = launcher(bucket, clock)
    go(request(spawned_at=spawn), bucket, clock, launch)  # started Wed 00:00 TW (outside a window), queued since Mon
    assert calls == []
    go(request(), bucket, clock, launch)  # the same start without a spawn time runs to Wed 12:00 TW
    assert len(calls) == 1


def test_the_stored_request_reruns_in_a_window_of_its_own():
    spawn = rr.datetime.fromisoformat("2026-12-07T03:00:00+00:00").timestamp()  # Mon 11:00 TW
    bucket, clock = Bucket(), Clock(spawn)
    launch, calls, _ = launcher(bucket, clock)
    go(request(spawned_at=spawn, research_arms_deadline_utc=None), bucket, clock, launch)  # never settles
    stored = json.loads(bucket.values["research_ab/c/request.json"])
    assert "spawned_at" not in stored and calls == []
    bucket.values["r33/monthly_candidates/c/bundle.json"] = b"{}"
    clock.t = SUNDAY_20_TW + 86400 * 6  # the next Saturday
    out = go(stored, bucket, clock, launch)
    assert out["receipt_status"] == {"ready": 1} and len(calls) == 1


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


# ------------------------------------------------------------------------------------------------ receipt write-once
RECEIPT = rr.receipt_path("c", "GNN_LEAKY", "w0")


def _status(bucket, path=RECEIPT):
    return json.loads(bucket.values[path])["status"]


@pytest.mark.parametrize("stale", ["cancelled", "failed", "timeout_deadline"])
def test_a_ready_receipt_replaces_a_stale_non_ready_one_on_its_generation(stale):
    bucket = Bucket({RECEIPT: json.dumps({"status": stale}).encode()})
    seen = []
    bucket.before_upload = lambda name, match: seen.append(match)
    rr._put(bucket, RECEIPT, {"status": "ready", "run": 2}, once=True)
    assert _status(bucket) == "ready" and seen == [0, 1]  # create refused, then replaced on generation 1


def test_an_existing_ready_receipt_wins_and_is_never_overwritten():
    bucket = Bucket({RECEIPT: json.dumps({"status": "ready", "run": 1}).encode()})
    rr._put(bucket, RECEIPT, {"status": "ready", "run": 2}, once=True)
    assert json.loads(bucket.values[RECEIPT])["run"] == 1 and bucket.writes == []


def test_no_object_creates_the_ready_receipt():
    bucket = Bucket()
    rr._put(bucket, RECEIPT, {"status": "ready"}, once=True)
    assert _status(bucket) == "ready" and bucket.generation(RECEIPT) == 1


def test_non_ready_receipts_keep_the_plain_overwrite():
    bucket = Bucket({RECEIPT: json.dumps({"status": "ready"}).encode()})
    rr._put(bucket, RECEIPT, {"status": "cancelled"})
    assert _status(bucket) == "cancelled"


def _race(bucket, concurrent_status):
    def writer(name, match):
        if match not in (None, 0):  # our conditional replace: a concurrent writer lands first
            bucket.before_upload = None
            bucket.blob(name).upload_from_string(json.dumps({"status": concurrent_status, "run": "other"}))
    bucket.before_upload = writer


def test_a_generation_race_lost_to_a_ready_receipt_keeps_that_receipt():
    bucket = Bucket({RECEIPT: json.dumps({"status": "cancelled"}).encode()})
    _race(bucket, "ready")
    rr._put(bucket, RECEIPT, {"status": "ready", "run": "mine"}, once=True)
    assert json.loads(bucket.values[RECEIPT]) == {"status": "ready", "run": "other"}


def test_a_generation_race_lost_to_a_non_ready_receipt_raises():
    bucket = Bucket({RECEIPT: json.dumps({"status": "cancelled"}).encode()})
    _race(bucket, "failed")
    with pytest.raises(RuntimeError, match="precondition failed"):
        rr._put(bucket, RECEIPT, {"status": "ready", "run": "mine"}, once=True)
    assert json.loads(bucket.values[RECEIPT])["run"] == "other"


def test_a_failed_create_with_no_object_raises():
    bucket = Bucket()

    def down(name, match):
        raise ConnectionError("gcs down")
    bucket.before_upload = down
    with pytest.raises(ConnectionError):
        rr._put(bucket, RECEIPT, {"status": "ready"}, once=True)


def test_a_rerun_replaces_a_cancelled_receipt_and_the_next_run_reuses_it():
    # 12/05: the first run left cancelled receipts; the rerun trained the fold but its ready receipt was dropped.
    bucket = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}",
                     RECEIPT: json.dumps({"status": "cancelled", "error": "runner_cancelled"}).encode()})
    clock = Clock()
    launch, calls, _ = launcher(bucket, clock)
    go(request(), bucket, clock, launch)
    assert _status(bucket) == "ready"
    go(request(), bucket, clock, launch)
    assert len(calls) == 1


def test_a_lost_race_to_a_non_ready_receipt_is_recorded_as_a_receipt_write_error():
    bucket = Bucket({RECEIPT: json.dumps({"status": "cancelled"}).encode()})
    clock = Clock()
    launch, _, _ = launcher(bucket, clock)
    _race(bucket, "failed")
    job = rr.plan(request())[0]
    receipt = asyncio.run(rr._run_job(job, launch=launch, cohort_id="c", bucket=bucket, deadline=clock() + 86400,
                                      clock=clock))
    assert receipt["status"] == "ready" and receipt["receipt_write_error"].startswith("RuntimeError:")
    assert _status(bucket) == "failed"
