"""Research TimeXer arms keep registry order; inside an arm its folds start longest first (LPT) by the same cohort's
formal TimeXer fold elapsed_s; without it for every fold they keep registry order. Payloads, receipts and the report
order do not change."""
import json

from app import research_ab_runner as rr
from app import research_arms
from tests.test_research_ab_runner import Bucket, Clock, go, launcher, request

FOLDS = tuple(f"w{i}" for i in range(7))
# 11/07 formal TimeXer fold elapsed_s (w0..w6)
ELAPSED = {"w0": 5360.0, "w1": 3476.0, "w2": 3513.0, "w3": 4254.0, "w4": 5847.0, "w5": 4431.0, "w6": 6018.0}
ARMS = ("GNN_LEAKY", "TimeXer_MKT9", "TimeXer_MKT16")


def manifest(elapsed):
    return json.dumps({"windows": [{"window_id": int(f[1:]), "TimeXer_result": {"elapsed_s": s}}
                                   for f, s in elapsed.items()]}).encode()


def setup(monkeypatch, values):
    bucket, clock = Bucket({"r33/monthly_candidates/c/bundle.json": b"{}", **values}), Clock()
    monkeypatch.setattr(rr, "market_conditioners", lambda jobs, blocks: {
        job["alias"]: ({"arm": "fake"}, None) for job in jobs if research_arms.RESEARCH_ARMS[job["alias"]].market_arm})
    launch, calls, _ = launcher(bucket, clock, seconds=10)
    req = request(arms=ARMS, folds=FOLDS, family_payloads={"GNN": {"epochs": 36}, "TimeXer": {"run_date": "2026-11-06"}},
                  research_arms_timexer_parallel=1, research_arms_gpu_parallel=1)

    async def blocks(bases):
        return {}
    return bucket, clock, launch, calls, req, blocks


def run(bucket, clock, launch, req, blocks):
    import asyncio
    from tests.test_research_ab_runner import family_loader
    return asyncio.run(rr.run(req, bucket=bucket, launch=launch, clock=clock, sleep=clock.sleep,
                              load_family_oof=family_loader(), market_blocks=blocks))


def timexer_calls(calls):
    return [(alias, fold) for name, alias, fold, _ in calls if name == research_arms.TIMEXER_FUNCTION]


def test_timexer_folds_start_longest_first_by_the_formal_fold_elapsed(monkeypatch):
    bucket, clock, launch, calls, req, blocks = setup(monkeypatch, {"m.json": manifest(ELAPSED)})
    out = run(bucket, clock, launch, req, blocks)
    by_length = sorted(FOLDS, key=lambda f: -ELAPSED[f])  # w6 w4 w0 w5 w3 w2 w1
    # Whole arms first (a deadline still leaves TimeXer_MKT9 complete); LPT only inside each arm.
    assert timexer_calls(calls) == [(arm, f) for arm in ("TimeXer_MKT9", "TimeXer_MKT16") for f in by_length]
    # GNN (its own function and semaphore) keeps registry order.
    assert [(a, f) for n, a, f, _ in calls if n == research_arms.GPU_FUNCTION] == [("GNN_LEAKY", f) for f in FOLDS]
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["timexer_order"]["source"] == "formal_manifest_timexer_elapsed_s"
    assert out["receipt_status"] == {"ready": len(ARMS) * len(FOLDS)}


def test_same_payloads_and_report_receipts_as_registry_order(monkeypatch):
    runs = {}
    for name, values in (("lpt", {"m.json": manifest(ELAPSED)}), ("registry", {})):
        bucket, clock, launch, calls, req, blocks = setup(monkeypatch, values)
        run(bucket, clock, launch, req, blocks)
        report = json.loads(bucket.values[rr.report_path("c")])
        runs[name] = ({(a, f): json.dumps(p, sort_keys=True, default=str) for _, a, f, p in calls},
                      json.dumps({k: v for k, v in report.items() if k != "run"}, sort_keys=True),
                      report["run"]["timexer_order"])
    assert runs["lpt"][0] == runs["registry"][0]  # every (arm, fold) payload identical
    assert runs["lpt"][1] == runs["registry"][1] and "TimeXer_MKT9" in runs["lpt"][1]  # same report (arms, folds)
    assert runs["registry"][2]["source"] == "registry_order"


def test_without_every_fold_elapsed_timexer_keeps_registry_order(monkeypatch):
    partial = {f: s for f, s in ELAPSED.items() if f != "w3"}
    bucket, clock, launch, calls, req, blocks = setup(monkeypatch, {"m.json": manifest(partial)})
    run(bucket, clock, launch, req, blocks)
    assert timexer_calls(calls) == [(arm, f) for arm in ("TimeXer_MKT9", "TimeXer_MKT16") for f in FOLDS]
    report = json.loads(bucket.values[rr.report_path("c")])
    assert report["run"]["timexer_order"] == {"source": "registry_order", "reason": "formal_timexer_elapsed_missing",
                                              "missing_folds": ["w3"]}


def test_launch_order_is_pure_and_tie_keeps_registry_order():
    jobs = [{"alias": a, "fold_id": f, "function": research_arms.TIMEXER_FUNCTION} for a in ("A", "B") for f in ("w0", "w1")]
    m = {"windows": [{"window_id": 0, "TimeXer_result": {"elapsed_s": 10.0}},
                     {"window_id": 1, "TimeXer_result": {"elapsed_s": 10.0}}]}
    order, receipt = rr.timexer_launch_order(jobs, m)
    assert order == [0, 1, 2, 3] and receipt["source"] == "formal_manifest_timexer_elapsed_s"
    assert rr.timexer_launch_order(jobs, None)[0] == [0, 1, 2, 3]
    bad = {"windows": [{"window_id": 0, "TimeXer_result": {"elapsed_s": float("nan")}},
                       {"window_id": 1, "TimeXer_result": {"elapsed_s": 5.0}}]}
    assert rr.timexer_launch_order(jobs, bad)[1]["source"] == "registry_order"


def test_two_arms_never_interleave_even_when_the_second_arm_lists_first_by_length():
    jobs = [{"alias": a, "fold_id": f, "function": research_arms.TIMEXER_FUNCTION} for a in ("A", "B") for f in ("w0", "w1")]
    m = {"windows": [{"window_id": 0, "TimeXer_result": {"elapsed_s": 5.0}},
                     {"window_id": 1, "TimeXer_result": {"elapsed_s": 9.0}}]}
    order, receipt = rr.timexer_launch_order(jobs, m)
    assert order == [1, 0, 3, 2]  # A/w1, A/w0, B/w1, B/w0
    assert receipt["order"] == ["A/w1", "A/w0", "B/w1", "B/w0"]
