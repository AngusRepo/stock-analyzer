"""Card #1066 Items 1 & 3 controller tests: Colab request wiring, formula parity, and Modal invariance."""
from __future__ import annotations

import asyncio
import json
import sys
import types
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT / "ml-controller") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "ml-controller"))
if str(REPO_ROOT / "ml-service") not in sys.path:
    sys.path.append(str(REPO_ROOT / "ml-service"))

from fastapi import HTTPException
from routers import walk_forward as wf
from services import external_producer as ep
from services.formal_feature_contract import R33_PROFILE


class _FakeBlob:
    def __init__(self, store: dict[str, bytes], path: str) -> None:
        self._store = store
        self.name = path

    def exists(self) -> bool:
        return self.name in self._store

    def download_as_text(self) -> str:
        return self._store[self.name].decode("utf-8")

    def upload_from_string(self, data: str | bytes, content_type: str | None = None, **kwargs: Any) -> None:
        if kwargs.get("if_generation_match") == 0 and self.name in self._store:
            from google.api_core.exceptions import PreconditionFailed

            raise PreconditionFailed(f"already exists: {self.name}")
        self._store[self.name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)


class _FakeBucket:
    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}
        self.name = "fake-controller-bucket"

    def blob(self, path: str) -> _FakeBlob:
        return _FakeBlob(self.store, path)


def _trading_days(count: int = 260) -> list[str]:
    days: list[str] = []
    cur = date(2025, 11, 3)
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def test_colab_tail_cap_formula_cross_module_parity() -> None:
    """Controller and ml-service tail-cap formulas stay in 1:1 parity across all challenger subsets."""
    from app import market_conditioner as mc

    # Full R33 30-model roster (empty challenger_models -> all 8 market challengers: 7 tree + 1 GPU)
    assert ep.compute_colab_challenger_tail_cap_s_for_request(
        model_profile_schema_version=R33_PROFILE,
        challenger_models=[],
        challenger_models_disabled=False,
    ) == mc.compute_colab_challenger_tail_cap_s(7, 1) == 11400.0

    # Explicit subset with slot names + canonical aliases + non-market variant challengers
    assert ep.compute_colab_challenger_tail_cap_s_for_request(
        model_profile_schema_version=R33_PROFILE,
        challenger_models=["LightGBM_MKT0", "et_mkt9", "TabM_MKT9", "LightGBM_NOETF"],
        challenger_models_disabled=False,
    ) == mc.compute_colab_challenger_tail_cap_s(2, 1) == 5400.0

    # Disabled challengers -> floor 3600s
    assert ep.compute_colab_challenger_tail_cap_s_for_request(
        model_profile_schema_version=R33_PROFILE,
        challenger_models=[],
        challenger_models_disabled=True,
    ) == mc.compute_colab_challenger_tail_cap_s(0, 0) == 3600.0

    # Only 1 tree market challenger -> floor 3600s
    assert ep.compute_colab_challenger_tail_cap_s_for_request(
        model_profile_schema_version=R33_PROFILE,
        challenger_models=["et_mkt0"],
        challenger_models_disabled=False,
    ) == mc.compute_colab_challenger_tail_cap_s(1, 0) == 3600.0


def test_controller_colab_sets_fold_by_fold_and_tail_cap_while_modal_stays_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance #4 + Item 3: Colab request carries fold_by_fold=True, concurrent_windows=1, tail_cap=11400s;
    Modal spawn payload stays 100% identical to origin/main (concurrent_windows=7, no Colab keys)."""
    from services import hmm_market_inputs, training_source_preflight, walk_forward_retrain

    days = _trading_days(260)
    cohort_days = days[-207:]
    start_date, end_date = cohort_days[0], cohort_days[-1]
    cohort_id = f"active8-oof-card1066-{start_date}-{end_date}"
    prep_prefix = "universal/canonical_adjusted_v6/card1066"
    seq_prefix = "universal/sequence_long/card1066"
    bucket = _FakeBucket()

    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (5, 5))
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": end_date, "sequence_gcs_prefix": seq_prefix}),
    )
    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", lambda wd, out: None)

    common = dict(
        start_date=start_date,
        end_date=end_date,
        train_window_days=60,
        test_window_days=21,
        model_profile_schema_version=R33_PROFILE,
        confirm=True,
        concurrent_windows=7,
        cohort_id=cohort_id,
        prep_gcs_prefix=prep_prefix,
        sequence_gcs_prefix=seq_prefix,
        knowledge_cutoff_date=end_date,
        challenger_models=[],  # full R33 default (7 tree + 1 GPU market challengers)
        research_arms_disabled=True,
    )

    modal_payloads: list[dict[str, Any]] = []

    class FakeCall:
        object_id = "fc-modal-card1066"

    async def fake_spawn(payload: dict[str, Any]):
        modal_payloads.append(payload)
        return FakeCall()

    import services
    fake_modal_mod = types.ModuleType("services.modal_client")
    fake_modal_mod.spawn_walk_forward_orchestrator = fake_spawn  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "services.modal_client", fake_modal_mod)
    monkeypatch.setattr(services, "modal_client", fake_modal_mod, raising=False)

    modal_res = asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common, oof_producer="modal")))
    assert modal_res["status"] == "spawned", f"Unexpected modal_res: {modal_res}"
    assert len(modal_payloads) == 1
    mp = modal_payloads[0]
    assert mp["concurrent_windows"] == 7
    assert "fold_by_fold" not in mp
    assert "challenger_tail_cap_s" not in mp
    assert "challenger_tail_cap_fail_closed" not in mp

    # Poison-pill modal_client so Colab path can never touch Modal
    poison = types.ModuleType("services.modal_client")

    def _forbid(*a: Any, **k: Any):
        raise AssertionError("modal_client must never be called for oof_producer=colab")

    poison.spawn_walk_forward_orchestrator = _forbid  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "services.modal_client", poison)
    monkeypatch.setattr(services, "modal_client", poison, raising=False)

    resp = asyncio.run(wf.walk_forward_run(wf.WalkForwardRequest(**common, oof_producer="colab")))
    stored = json.loads(bucket.store[resp["request_path"]].decode("utf-8"))
    assert stored["concurrent_windows"] == 1
    assert stored["fold_by_fold"] is True
    assert stored["challenger_tail_cap_s"] == 11400.0
    assert stored["challenger_tail_cap_fail_closed"] is True

    # Invalid challenger_tail_cap_s fails closed with HTTP 400
    for bad in (0, -5, float("nan"), float("inf")):
        with pytest.raises(HTTPException) as exc_info:
            asyncio.run(
                wf.walk_forward_run(
                    wf.WalkForwardRequest(**common, oof_producer="colab", challenger_tail_cap_s=bad)
                )
            )
        assert exc_info.value.status_code == 400
        assert "challenger_tail_cap_s_invalid" in str(exc_info.value.detail)
