"""TimeXer is sent before every other GPU family of the window (and before FS/HMM are awaited), with the
same payload as before; the other families keep their payloads and the manifest is unchanged.

Runs the real walk_forward_orchestrator on the fake Modal functions of test_market_challenger_orchestrator.
"""
import json

from tests.test_market_challenger_orchestrator import CHAMPION_GPU, SEVEN, Clock, champion, install, run, timexer_roster  # noqa: F401

HMM_S = 0.2


def _record_payloads(monkeypatch, clock):
    import modal_app
    sent = {}
    for name in ("train_timexer_universal", *CHAMPION_GPU, "train_wf_tree_window", "train_wf_hmm_window"):
        fake = getattr(modal_app, name)
        inner = fake.remote.aio

        async def aio(payload, _inner=inner, _name=name):
            sent.setdefault(_name, []).append(json.loads(json.dumps(payload, sort_keys=True, default=str)))
            return await _inner(payload)
        fake.remote.aio = aio
    return sent


def test_timexer_is_sent_before_hmm_finishes_and_before_every_other_gpu_family(monkeypatch, timexer_roster):
    import modal_app
    clock = Clock()
    published = install(monkeypatch, clock, windows=SEVEN)
    monkeypatch.setattr(modal_app, "train_wf_hmm_window", champion(clock, "hmm", HMM_S))
    sent = _record_payloads(monkeypatch, clock)
    run(SEVEN, hmm_windows={str(w["window_id"]): {"env": {"w": w["window_id"]}} for w in SEVEN})

    starts = {}
    for name, wid, start, _end in clock.calls:
        starts.setdefault(name, {})[wid] = start
    timexer = starts["train_timexer_universal"]
    assert sorted(timexer) == [w["window_id"] for w in SEVEN]
    other_gpu = [start for name in CHAMPION_GPU for start in starts.get(name, {}).values()]
    assert other_gpu and max(timexer.values()) < min(other_gpu)
    hmm_end = {wid: end for name, wid, _start, end in clock.calls if name == "hmm"}
    assert all(timexer[wid] < hmm_end[wid] for wid in timexer)  # sent before the window's HMM returned

    # The TimeXer payload is the shared fold payload + its profile + run_date/dataset_snapshot, as before.
    by_window = {p["window_id"]: p for p in sent["train_timexer_universal"]}
    tabm = {p["window_id"]: p for p in sent["train_tabm_universal"]}
    assert len(by_window) == len(SEVEN) == len(sent["train_timexer_universal"])
    for wid, payload in by_window.items():
        assert payload["run_date"] and payload["dataset_snapshot"]["manifest_path"] == "universal/prep/manifest.json"
        for key in ("window_id", "train_start", "train_end", "test_start", "test_end", "cohort_id", "fold_id",
                    "version", "output_model_version", "prep_gcs_prefix", "sequence_gcs_prefix", "batch_count"):
            assert payload[key] == tabm[wid][key]
    # Every window still records every champion family's result (TimeXer in its usual place).
    for window in published["manifest"]["windows"]:
        assert "TimeXer" in window["model_metrics"]
