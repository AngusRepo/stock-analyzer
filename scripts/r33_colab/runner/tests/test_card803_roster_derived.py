"""Card #803 regression & contract tests: roster-derived runner required lists, slot resolution, and C2/C3 allowlists.

Verifies:
1. Runner required families + challengers are dynamically derived from `alpha_model_roster.py`
   (`R33_MODELS` + `R33_CHALLENGER_BASE` + `R33_VARIANT_CHALLENGER_BASE`, ordered via `r33_slot_order`)
   and match controller's testable candidate family 1:1 — across live repo roster, #729/#736 21-model
   roster, and #801 PR-2b 29-model roster.
2. Challenger slot -> canonical model conversion works dynamically (including `lgbm_notech` ->
   `LightGBM_NOTECH`, `master_resid3` -> `MASTER_RESID3`) and fails closed on unknown/retired slots.
3. Missing ANY single required model (family or challenger) fails closed in `select_oof_resume_artifacts`.
4. Mutation proof: removing a challenger from `alpha_model_roster.py` causes runner-vs-controller
   candidate parity assertion to fail; adding a new family/challenger propagates automatically to all
   3 derived lists (runner required models, shim `DEFAULT_MODEL_SLUGS`, shim `NON_TREE_UNIVERSAL_SLUGS`).
5. Expanded scope (`shim/run_job.py` + C3 `outbox_filter.py`): `MASTER`, `MASTER_RESID3`, `ModernNCA`
   are writable in `LocalGcsStore` (no `PermissionError`) and downloadable in C3 outbox filter (not
   `excluded_outside_allowed_prefix`), while tree challengers remain restricted to `<prep_prefix>/<slug>/`.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import types
from typing import Mapping

import pytest

from scripts.r33_colab.runner.outbox_filter import (
    classify_outbox_path,
    derive_allowed_outbox_prefixes_from_shim,
    filter_outbox_paths,
    should_include_outbox_path,
)
from scripts.r33_colab.runner.runner import (
    CHALLENGER_SLOT_TO_MODEL,
    DEFAULT_REQUIRED_CANDIDATES,
    DEFAULT_REQUIRED_CHALLENGERS,
    DEFAULT_REQUIRED_FAMILIES,
    RunnerConfig,
    derive_challenger_slot_map_from_roster,
    derive_required_candidates_from_roster,
    derive_required_models_from_roster,
    model_slug,
    resolve_challenger_slot_to_model,
    resolve_required_oof_models_from_request,
    select_oof_resume_artifacts,
)
from scripts.r33_colab.shim.gcs_shim.mirror import GcsShimConfig, LocalGcsStore
from scripts.r33_colab.shim.run_job import (
    DEFAULT_MODEL_SLUGS,
    NON_TREE_UNIVERSAL_SLUGS,
    default_writable_prefixes,
    derive_model_slugs_from_roster,
    load_alpha_model_roster,
)

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_ROSTER_PATH = REPO_ROOT / "ml-controller" / "services" / "alpha_model_roster.py"


def _load_module_from_path(path: Path, name: str) -> types.ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _write_synthetic_roster_repo(
    tmp_path: Path,
    *,
    name: str,
    family_additions: tuple[str, ...],
    market_challengers: Mapping[str, tuple[str, str]],
    variant_challengers: Mapping[str, tuple[str, str]],
    challenger_slots: Mapping[str, str],
) -> tuple[Path, types.ModuleType]:
    """Materialize a standalone temp repo with a real executable `alpha_model_roster.py`."""
    repo = tmp_path / name
    roster_path = repo / "ml-controller" / "services" / "alpha_model_roster.py"
    roster_path.parent.mkdir(parents=True, exist_ok=True)
    source = f"""from __future__ import annotations

LEGACY_MODELS = ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN", "DLinear", "PatchTST", "iTransformer")
TIMEXER_MODELS = tuple("TimeXer" if n == "DLinear" else n for n in LEGACY_MODELS)
R33_EXCLUDED_MODELS = ("XGBoost",)
R33_FAMILY_ADDITIONS = {family_additions!r}
R33_SEVEN_FAMILY_MODELS = tuple(n for n in TIMEXER_MODELS if n not in R33_EXCLUDED_MODELS)
R33_MODELS = (*R33_SEVEN_FAMILY_MODELS, *R33_FAMILY_ADDITIONS)
SUPPORTED_MODELS = frozenset((*LEGACY_MODELS, "TimeXer", *R33_FAMILY_ADDITIONS))
NEURALFORECAST_MODELS = ("PatchTST", "iTransformer")
R33_CHALLENGER_BASE = {dict(market_challengers)!r}
R33_MARKET_CHALLENGER_MODELS = tuple(R33_CHALLENGER_BASE)
R33_VARIANT_CHALLENGER_BASE = {dict(variant_challengers)!r}
R33_CHALLENGER_BASE.update(R33_VARIANT_CHALLENGER_BASE)
R33_CHALLENGER_MODELS = tuple(R33_CHALLENGER_BASE)
R33_CHALLENGER_SLOTS = {dict(challenger_slots)!r}
R33_RETIRED_CHALLENGER_SLOTS = {{"lgbm_mkt9": "LightGBM_MKT9"}}
R33_SLOT_ORDER = (*TIMEXER_MODELS, *R33_FAMILY_ADDITIONS, *R33_CHALLENGER_MODELS)
R33_CANDIDATE_MODELS = (*R33_MODELS, *R33_CHALLENGER_MODELS)
SERVABLE_MODELS = SUPPORTED_MODELS | frozenset(R33_CHALLENGER_MODELS)


def r33_slot_order(names) -> tuple[str, ...]:
    names = set(names)
    if not names <= set(R33_SLOT_ORDER):
        raise ValueError("alpha_roster_r33_unknown_model:" + ",".join(sorted(map(str, names - set(R33_SLOT_ORDER)))))
    return tuple(n for n in R33_SLOT_ORDER if n in names)
"""
    roster_path.write_text(source, encoding="utf-8")
    mod = _load_module_from_path(roster_path, f"_test_roster_{name}")
    return repo, mod


def _make_729_736_roster_repo(tmp_path: Path, name: str = "repo_729_736") -> tuple[Path, types.ModuleType]:
    """21-candidate roster matching PR #729/#736 (10 families + 11 challengers)."""
    market = {
        "LightGBM_MKT0": ("LightGBM", "mkt0"),
        "ExtraTrees_MKT0": ("ExtraTrees", "mkt0"),
        "ExtraTrees_MKT9": ("ExtraTrees", "mkt9"),
        "ExtraTrees_MKT16": ("ExtraTrees", "mkt16"),
        "TabM_MKT9": ("TabM", "mkt9"),
        "ExtraTrees_MKT18": ("ExtraTrees", "mkt18"),
    }
    variant = {
        "LightGBM_NOETF": ("LightGBM", "noetf"),
        "LightGBM_NOTECH": ("LightGBM", "notech"),
        "LightGBM_CHIPFUND": ("LightGBM", "chipfund"),
        "LightGBM_H20": ("LightGBM", "h20"),
        "MASTER_RESID3": ("MASTER", "resid3"),
    }
    slots = {
        "lgbm_mkt0": "LightGBM_MKT0",
        "et_mkt0": "ExtraTrees_MKT0",
        "et_mkt9": "ExtraTrees_MKT9",
        "et_mkt16": "ExtraTrees_MKT16",
        "tabm_mkt9": "TabM_MKT9",
        "et_mkt18": "ExtraTrees_MKT18",
        "lgbm_noetf": "LightGBM_NOETF",
        "lgbm_notech": "LightGBM_NOTECH",
        "lgbm_chipfund": "LightGBM_CHIPFUND",
        "lgbm_h20": "LightGBM_H20",
        "master_resid3": "MASTER_RESID3",
    }
    return _write_synthetic_roster_repo(
        tmp_path,
        name=name,
        family_additions=("ALSTM", "ModernNCA", "MASTER"),
        market_challengers=market,
        variant_challengers=variant,
        challenger_slots=slots,
    )


def _make_801_29model_roster_repo(tmp_path: Path, name: str = "repo_801_29") -> tuple[Path, types.ModuleType]:
    """29-candidate roster matching #801 PR-2b (10 families + 19 challengers incl. 8 O-arm slots)."""
    market = {
        "LightGBM_MKT0": ("LightGBM", "mkt0"),
        "ExtraTrees_MKT0": ("ExtraTrees", "mkt0"),
        "ExtraTrees_MKT9": ("ExtraTrees", "mkt9"),
        "ExtraTrees_MKT16": ("ExtraTrees", "mkt16"),
        "TabM_MKT9": ("TabM", "mkt9"),
        "ExtraTrees_MKT18": ("ExtraTrees", "mkt18"),
        "LightGBM_O1": ("LightGBM", "o1"),
        "LightGBM_O2": ("LightGBM", "o2"),
        "ExtraTrees_O1": ("ExtraTrees", "o1"),
        "ExtraTrees_O2": ("ExtraTrees", "o2"),
        "TabM_O1": ("TabM", "o1"),
        "TabM_O2": ("TabM", "o2"),
        "ModernNCA_O1": ("ModernNCA", "o1"),
        "MASTER_O1": ("MASTER", "o1"),
    }
    variant = {
        "LightGBM_NOETF": ("LightGBM", "noetf"),
        "LightGBM_NOTECH": ("LightGBM", "notech"),
        "LightGBM_CHIPFUND": ("LightGBM", "chipfund"),
        "LightGBM_H20": ("LightGBM", "h20"),
        "MASTER_RESID3": ("MASTER", "resid3"),
    }
    slots = {
        "lgbm_mkt0": "LightGBM_MKT0",
        "et_mkt0": "ExtraTrees_MKT0",
        "et_mkt9": "ExtraTrees_MKT9",
        "et_mkt16": "ExtraTrees_MKT16",
        "tabm_mkt9": "TabM_MKT9",
        "et_mkt18": "ExtraTrees_MKT18",
        "lgbm_o1": "LightGBM_O1",
        "lgbm_o2": "LightGBM_O2",
        "et_o1": "ExtraTrees_O1",
        "et_o2": "ExtraTrees_O2",
        "tabm_o1": "TabM_O1",
        "tabm_o2": "TabM_O2",
        "modernnca_o1": "ModernNCA_O1",
        "master_o1": "MASTER_O1",
        "lgbm_noetf": "LightGBM_NOETF",
        "lgbm_notech": "LightGBM_NOTECH",
        "lgbm_chipfund": "LightGBM_CHIPFUND",
        "lgbm_h20": "LightGBM_H20",
        "master_resid3": "MASTER_RESID3",
    }
    return _write_synthetic_roster_repo(
        tmp_path,
        name=name,
        family_additions=("ALSTM", "ModernNCA", "MASTER"),
        market_challengers=market,
        variant_challengers=variant,
        challenger_slots=slots,
    )


def _seed_window_for_models(
    outbox: Path,
    *,
    cohort_id: str,
    wid: int,
    families: tuple[str, ...],
    challengers: tuple[str, ...],
    prep_prefix: str = "universal",
    omit_model: str | None = None,
) -> None:
    fold_id = f"w{wid}"
    version = f"{cohort_id}-{fold_id}"
    oof_dir = outbox / prep_prefix / "oof" / cohort_id / fold_id
    oof_dir.mkdir(parents=True, exist_ok=True)

    for model in (*families, *challengers):
        if model == omit_model:
            continue
        (oof_dir / f"{model_slug(model)}.npz").write_bytes(b"npz-bytes")

    for fam in families:
        slug = model_slug(fam)
        if fam in {"LightGBM", "ExtraTrees", "XGBoost"}:
            meta = outbox / prep_prefix / "frozen_models" / slug / f"metadata_{version}.json"
            meta.parent.mkdir(parents=True, exist_ok=True)
            meta.write_text("{}", encoding="utf-8")
        elif fam == "TimeXer":
            (oof_dir / "timexer.evidence.json").write_text("{}", encoding="utf-8")
        else:
            meta = outbox / "universal" / slug / f"metadata_{version}.json"
            meta.parent.mkdir(parents=True, exist_ok=True)
            meta.write_text("{}", encoding="utf-8")


class TestRunnerMatchesControllerTestableFamily:
    def test_live_repo_runner_required_list_equals_controller_testable_family_1_to_1(self) -> None:
        controller_roster = _load_module_from_path(CONTROLLER_ROSTER_PATH, "_controller_alpha_roster_live")
        controller_testable = tuple(
            controller_roster.r33_slot_order(
                (*controller_roster.R33_MODELS, *controller_roster.R33_CHALLENGER_MODELS)
            )
        )
        assert DEFAULT_REQUIRED_FAMILIES == tuple(controller_roster.r33_slot_order(controller_roster.R33_MODELS))
        assert DEFAULT_REQUIRED_CHALLENGERS == tuple(
            controller_roster.r33_slot_order(
                (*controller_roster.R33_CHALLENGER_BASE.keys(), *controller_roster.R33_VARIANT_CHALLENGER_BASE.keys())
            )
        )
        assert DEFAULT_REQUIRED_CANDIDATES == (*DEFAULT_REQUIRED_FAMILIES, *DEFAULT_REQUIRED_CHALLENGERS)
        assert DEFAULT_REQUIRED_CANDIDATES == controller_testable
        assert DEFAULT_REQUIRED_CANDIDATES == tuple(controller_roster.R33_CANDIDATE_MODELS)
        assert dict(CHALLENGER_SLOT_TO_MODEL) == dict(controller_roster.R33_CHALLENGER_SLOTS)

        # Empty oof_request defaults to the exact roster-derived families + challengers.
        req_fams, req_challs = resolve_required_oof_models_from_request({})
        assert (*req_fams, *req_challs) == controller_testable

    def test_729_736_21_model_and_801_29_model_rosters_match_controller_testable_1_to_1(
        self, tmp_path: Path
    ) -> None:
        # 1. #729/#736: 10 families + 11 challengers = 21 testable candidates.
        repo_21, roster_21 = _make_729_736_roster_repo(tmp_path)
        fams_21, challs_21 = derive_required_models_from_roster(repo_root=repo_21)
        cands_21 = derive_required_candidates_from_roster(repo_root=repo_21)
        controller_21 = tuple(roster_21.r33_slot_order((*roster_21.R33_MODELS, *roster_21.R33_CHALLENGER_MODELS)))
        assert len(fams_21) == 10
        assert len(challs_21) == 11
        assert len(cands_21) == 21
        assert (*fams_21, *challs_21) == cands_21 == controller_21
        assert {"ModernNCA", "MASTER"}.issubset(set(fams_21))
        assert {"LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "MASTER_RESID3"}.issubset(set(challs_21))
        assert resolve_required_oof_models_from_request({}, repo_root=repo_21) == (fams_21, challs_21)

        # 2. #801 PR-2b: 10 families + 19 challengers = 29 testable candidates.
        repo_29, roster_29 = _make_801_29model_roster_repo(tmp_path)
        fams_29, challs_29 = derive_required_models_from_roster(repo_root=repo_29)
        cands_29 = derive_required_candidates_from_roster(repo_root=repo_29)
        controller_29 = tuple(roster_29.r33_slot_order((*roster_29.R33_MODELS, *roster_29.R33_CHALLENGER_MODELS)))
        assert len(fams_29) == 10
        assert len(challs_29) == 19
        assert len(cands_29) == 29
        assert (*fams_29, *challs_29) == cands_29 == controller_29
        assert resolve_required_oof_models_from_request({}, repo_root=repo_29) == (fams_29, challs_29)


class TestChallengerSlotResolutionFailClosed:
    def test_slot_names_resolve_dynamically_including_lgbm_notech_and_master_resid3(
        self, tmp_path: Path
    ) -> None:
        repo_21, _ = _make_729_736_roster_repo(tmp_path)
        assert resolve_challenger_slot_to_model("lgbm_notech", repo_root=repo_21) == "LightGBM_NOTECH"
        assert resolve_challenger_slot_to_model("lgbm_chipfund", repo_root=repo_21) == "LightGBM_CHIPFUND"
        assert resolve_challenger_slot_to_model("lgbm_h20", repo_root=repo_21) == "LightGBM_H20"
        assert resolve_challenger_slot_to_model("master_resid3", repo_root=repo_21) == "MASTER_RESID3"
        assert resolve_challenger_slot_to_model("LightGBM_NOTECH", repo_root=repo_21) == "LightGBM_NOTECH"
        assert resolve_challenger_slot_to_model("lightgbm_notech", repo_root=repo_21) == "LightGBM_NOTECH"

        fams, challs = resolve_required_oof_models_from_request(
            {
                "models": ["LightGBM", "ModernNCA", "MASTER"],
                "challenger_slots": ["lgbm_notech", "master_resid3", "et_mkt9"],
            },
            repo_root=repo_21,
        )
        assert fams == ("LightGBM", "ModernNCA", "MASTER")
        assert challs == ("LightGBM_NOTECH", "MASTER_RESID3", "ExtraTrees_MKT9")

        fams_exp, challs_exp = resolve_required_oof_models_from_request(
            {"expected_models": ["MASTER", "ModernNCA", "lgbm_notech", "master_resid3"]},
            repo_root=repo_21,
        )
        assert fams_exp == ("MASTER", "ModernNCA")
        assert challs_exp == ("LightGBM_NOTECH", "MASTER_RESID3")

    @pytest.mark.parametrize(
        "bad_slot",
        [
            "lgbm_unknown",
            "lgbm_mkt9",  # retired slot must fail closed
            "bogus_slot_123",
            "   ",
        ],
    )
    def test_unmappable_or_retired_slot_fails_closed(self, tmp_path: Path, bad_slot: str) -> None:
        repo_21, _ = _make_729_736_roster_repo(tmp_path)
        with pytest.raises(ValueError):
            resolve_challenger_slot_to_model(bad_slot, repo_root=repo_21)

        if bad_slot.strip():
            with pytest.raises(ValueError, match="unknown_challenger_slot:"):
                resolve_required_oof_models_from_request(
                    {"models": ["LightGBM"], "challenger_slots": [bad_slot]},
                    repo_root=repo_21,
                )
            with pytest.raises(ValueError, match="unknown_oof_model_or_slot:"):
                resolve_required_oof_models_from_request(
                    {"expected_models": ["LightGBM", bad_slot]},
                    repo_root=repo_21,
                )
            with pytest.raises(ValueError, match="unknown_challenger_slot:"):
                select_oof_resume_artifacts(
                    tmp_path / "outbox",
                    cohort_id="c-803",
                    required_families=("LightGBM",),
                    required_challengers=(bad_slot,),
                    window_ids=(0,),
                    repo_root=repo_21,
                )

    def test_unknown_family_in_request_fails_closed(self) -> None:
        with pytest.raises(ValueError, match="unknown_oof_family:FakeModel"):
            resolve_required_oof_models_from_request({"models": ["LightGBM", "FakeModel"]})


class TestMissingAnyModelFailsClosed:
    def test_omitting_any_single_live_model_marks_window_incomplete(self, tmp_path: Path) -> None:
        for omitted in DEFAULT_REQUIRED_CANDIDATES:
            outbox = tmp_path / f"omit_{model_slug(omitted)}"
            _seed_window_for_models(
                outbox,
                cohort_id="c-live",
                wid=0,
                families=DEFAULT_REQUIRED_FAMILIES,
                challengers=DEFAULT_REQUIRED_CHALLENGERS,
                omit_model=omitted,
            )
            plan = select_oof_resume_artifacts(
                outbox,
                cohort_id="c-live",
                prep_prefix="universal",
                required_families=DEFAULT_REQUIRED_FAMILIES,
                required_challengers=DEFAULT_REQUIRED_CHALLENGERS,
                window_ids=(0,),
            )
            assert plan.complete_windows == (), f"Window accepted despite missing {omitted}"
            assert plan.partial_windows_skipped == (0,), f"Window not flagged partial when missing {omitted}"
            assert plan.staged_rel_paths == ()

    def test_omitting_any_single_729_736_model_fails_closed_while_full_21_passes(
        self, tmp_path: Path
    ) -> None:
        repo_21, _ = _make_729_736_roster_repo(tmp_path)
        fams_21, challs_21 = derive_required_models_from_roster(repo_root=repo_21)
        allowed_21 = derive_allowed_outbox_prefixes_from_shim(
            run_mode="oof",
            cohort_id="c-21",
            prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
            window_ids=(0,),
            repo_root=repo_21,
        )

        # Full 21 models present -> window 0 is complete and staged (including ModernNCA, MASTER, MASTER_RESID3).
        full_outbox = tmp_path / "full_21"
        _seed_window_for_models(
            full_outbox,
            cohort_id="c-21",
            wid=0,
            families=fams_21,
            challengers=challs_21,
            prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
        )
        full_plan = select_oof_resume_artifacts(
            full_outbox,
            cohort_id="c-21",
            prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
            required_families=fams_21,
            required_challengers=challs_21,
            window_ids=(0,),
            allowed_outbox_prefixes=allowed_21,
            repo_root=repo_21,
        )
        assert full_plan.complete_windows == (0,)
        assert full_plan.partial_windows_skipped == ()
        assert "universal/master/metadata_c-21-w0.json" in full_plan.staged_rel_paths
        assert "universal/modernnca/metadata_c-21-w0.json" in full_plan.staged_rel_paths

        # Omit ANY ONE of the 21 models -> fail-closed (partial, never staged).
        for omitted in (*fams_21, *challs_21):
            outbox = tmp_path / f"omit21_{model_slug(omitted)}"
            _seed_window_for_models(
                outbox,
                cohort_id="c-21",
                wid=0,
                families=fams_21,
                challengers=challs_21,
                prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
                omit_model=omitted,
            )
            plan = select_oof_resume_artifacts(
                outbox,
                cohort_id="c-21",
                prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
                required_families=fams_21,
                required_challengers=challs_21,
                window_ids=(0,),
                allowed_outbox_prefixes=allowed_21,
                repo_root=repo_21,
            )
            assert plan.complete_windows == (), f"21-model window accepted despite missing {omitted}"
            assert plan.partial_windows_skipped == (0,)
            assert plan.staged_rel_paths == ()


class TestRosterMutationAndShimC3Propagation:
    def test_mutation_deleting_challenger_from_roster_changes_runner_list_and_trips_parity(
        self, tmp_path: Path
    ) -> None:
        """Mutation test (board#803): deleting a challenger from roster MUST make runner list differ from baseline."""
        baseline_roster = load_alpha_model_roster()
        baseline_controller_testable = tuple(
            baseline_roster.r33_slot_order((*baseline_roster.R33_MODELS, *baseline_roster.R33_CHALLENGER_MODELS))
        )

        # Delete `ExtraTrees_MKT18` from a cloned roster.
        mutated_market = {
            k: v
            for k, v in baseline_roster.R33_CHALLENGER_BASE.items()
            if k not in baseline_roster.R33_VARIANT_CHALLENGER_BASE and k != "ExtraTrees_MKT18"
        }
        mutated_variant = dict(baseline_roster.R33_VARIANT_CHALLENGER_BASE)
        mutated_slots = {
            slot: model
            for slot, model in baseline_roster.R33_CHALLENGER_SLOTS.items()
            if model != "ExtraTrees_MKT18"
        }
        mutated_repo, _ = _write_synthetic_roster_repo(
            tmp_path,
            name="mutated_drop_et_mkt18",
            family_additions=tuple(baseline_roster.R33_FAMILY_ADDITIONS),
            market_challengers=mutated_market,
            variant_challengers=mutated_variant,
            challenger_slots=mutated_slots,
        )

        mutated_candidates = derive_required_candidates_from_roster(repo_root=mutated_repo)
        assert "ExtraTrees_MKT18" not in mutated_candidates
        assert len(mutated_candidates) == len(baseline_controller_testable) - 1
        # The parity check against the unmutated controller list MUST fail (turn red).
        with pytest.raises(AssertionError):
            assert mutated_candidates == baseline_controller_testable

        # Also verify slot map and shim slug derivation drop the deleted challenger.
        assert "et_mkt18" not in derive_challenger_slot_map_from_roster(repo_root=mutated_repo)
        mut_default_slugs, _ = derive_model_slugs_from_roster(repo_root=mutated_repo)
        assert "extratrees_mkt18" not in mut_default_slugs

    def test_mutation_adding_mock_family_and_challenger_propagates_to_all_three_lists(
        self, tmp_path: Path
    ) -> None:
        """Adding a new non-tree family + challenger to roster updates runner, shim DEFAULT_MODEL_SLUGS, and NON_TREE_UNIVERSAL_SLUGS."""
        base = load_alpha_model_roster()
        market = {
            k: v
            for k, v in base.R33_CHALLENGER_BASE.items()
            if k not in base.R33_VARIANT_CHALLENGER_BASE
        }
        variant = {
            **base.R33_VARIANT_CHALLENGER_BASE,
            "MockNeuNet_V1": ("MockNeuNet", "v1"),
        }
        slots = {
            **base.R33_CHALLENGER_SLOTS,
            "mockneunet_v1": "MockNeuNet_V1",
        }
        repo, _ = _write_synthetic_roster_repo(
            tmp_path,
            name="mutated_add_mock_family",
            family_additions=(*base.R33_FAMILY_ADDITIONS, "MockNeuNet"),
            market_challengers=market,
            variant_challengers=variant,
            challenger_slots=slots,
        )

        # 1. Runner required families + challengers
        fams, challs = derive_required_models_from_roster(repo_root=repo)
        assert "MockNeuNet" in fams
        assert "MockNeuNet_V1" in challs
        assert resolve_challenger_slot_to_model("mockneunet_v1", repo_root=repo) == "MockNeuNet_V1"

        # 2 & 3. Shim DEFAULT_MODEL_SLUGS & NON_TREE_UNIVERSAL_SLUGS
        default_slugs, non_tree_slugs = derive_model_slugs_from_roster(repo_root=repo)
        assert "mockneunet" in default_slugs and "mockneunet" in non_tree_slugs
        assert "mockneunet_v1" in default_slugs and "mockneunet_v1" in non_tree_slugs

    @pytest.mark.parametrize("run_mode", ["oof", "full_fit"])
    @pytest.mark.parametrize("prep_prefix", ["universal", "universal/canonical_adjusted_v6/2026-12-23"])
    def test_master_master_resid3_modernnca_writable_in_shim_and_downloadable_in_c3(
        self,
        tmp_path: Path,
        run_mode: str,
        prep_prefix: str,
    ) -> None:
        """Expanded scope (board#803): MASTER, MASTER_RESID3, ModernNCA writable in C2 shim and downloadable in C3."""
        repo_21, _ = _make_729_736_roster_repo(tmp_path)
        default_slugs, non_tree_slugs = derive_model_slugs_from_roster(repo_root=repo_21)

        for slug in ("master", "master_resid3", "modernnca"):
            assert slug in default_slugs
            assert slug in non_tree_slugs
        for tree_chall_slug in ("lightgbm_notech", "lightgbm_chipfund", "lightgbm_h20"):
            assert tree_chall_slug in default_slugs
            assert tree_chall_slug not in non_tree_slugs

        ff_release_models = ("MASTER", "MASTER_RESID3", "ModernNCA") if run_mode == "full_fit" else None
        c2_prefixes = default_writable_prefixes(
            run_mode=run_mode,
            cohort_id="r33-2027-01",
            prep_prefix=prep_prefix,
            window_ids=(0, 1),
            release_models=ff_release_models,
            repo_root=repo_21,
        )
        c3_prefixes = derive_allowed_outbox_prefixes_from_shim(
            run_mode=run_mode,
            cohort_id="r33-2027-01",
            prep_prefix=prep_prefix,
            window_ids=(0, 1),
            release_models=ff_release_models,
            repo_root=repo_21,
        )

        # C2 real LocalGcsStore write check (no PermissionError!) + C3 outbox download check.
        store = LocalGcsStore(
            GcsShimConfig(
                staged_dir=tmp_path / f"staged_{run_mode}_{len(prep_prefix)}",
                outbox_dir=tmp_path / f"outbox_{run_mode}_{len(prep_prefix)}",
                writable_prefixes=c2_prefixes,
            )
        )
        new_family_paths: tuple[str, ...] = (
            "universal/master/v1.pt",
            "universal/master/metadata_r33-2027-01-w0.json",
            "universal/master_resid3/v1.pt",
            "universal/master_resid3/metadata_r33-2027-01-w0.json",
            "universal/modernnca/v1.pt",
            "universal/modernnca/metadata_r33-2027-01-w0.json",
        )
        if run_mode == "oof":
            new_family_paths = (
                *new_family_paths,
                f"{prep_prefix}/lightgbm_notech/metadata_r33-2027-01-w0.json",
                f"{prep_prefix}/lightgbm_chipfund/metadata_r33-2027-01-w0.json",
                f"{prep_prefix}/lightgbm_h20/metadata_r33-2027-01-w0.json",
            )
        for rel in new_family_paths:
            store.write_bytes(rel, b"artifact-bytes")
            ok, reason = classify_outbox_path(rel, allowed_prefixes=c3_prefixes)
            assert ok is True and reason is None, f"Path {rel!r} unexpectedly excluded: {reason}"
            assert should_include_outbox_path(rel, allowed_prefixes=c3_prefixes) is True

        filtered = filter_outbox_paths(new_family_paths, allowed_prefixes=c3_prefixes)
        assert set(filtered.included) == set(new_family_paths)
        assert filtered.excluded == {}

        # Under nested prep_prefix (OOF) or when unlisted in release_models (full_fit),
        # tree challengers MUST remain blocked from `universal/<tree_slug>/`.
        if prep_prefix != "universal" or run_mode == "full_fit":
            for blocked_tree in (
                "universal/lightgbm_notech/v1.txt",
                "universal/lightgbm_chipfund/v1.txt",
                "universal/lightgbm_h20/v1.txt",
            ):
                with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
                    store.write_bytes(blocked_tree, b"blocked")
                ok_tree, reason_tree = classify_outbox_path(blocked_tree, allowed_prefixes=c3_prefixes)
                assert ok_tree is False
                assert reason_tree == "excluded_outside_allowed_prefix"

        # Forbidden prod paths remain strictly blocked in both C2 and C3.
        for forbidden in ("universal/serving/master.pt", "universal/registry/active.json", "market_regime/hmm.json"):
            with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes"):
                store.write_bytes(forbidden, b"blocked")
            ok_forb, reason_forb = classify_outbox_path(forbidden, allowed_prefixes=c3_prefixes)
            assert ok_forb is False
            assert reason_forb == "excluded_forbidden_prod_path"

    def test_runner_config_resolved_allowed_outbox_prefixes_uses_repo_roster(self, tmp_path: Path) -> None:
        repo_21, _ = _make_729_736_roster_repo(tmp_path)
        cfg = RunnerConfig(
            run_key="rk-803",
            cohort_id="r33-2027-01",
            run_mode="oof",
            stage="monthly_oof",
            producer_source_sha="a" * 40,
            request_sha256="b" * 64,
            lock_sha256="c" * 64,
            shim_sha256="d" * 64,
            lock_receipt_path=tmp_path / "lock_receipt.json",
            repo_root=repo_21,
            runs_root=tmp_path / "runs",
            prep_prefix="universal/canonical_adjusted_v6/2026-12-23",
            window_ids=(0, 1),
        )
        prefixes = cfg.resolved_allowed_outbox_prefixes
        assert "universal/master/" in prefixes
        assert "universal/master_resid3/" in prefixes
        assert "universal/modernnca/" in prefixes
        assert "universal/lightgbm_notech/" not in prefixes
        assert "universal/canonical_adjusted_v6/2026-12-23/lightgbm_notech/" in prefixes

    def test_live_shim_slugs_match_dynamic_derivation(self) -> None:
        derived_default, derived_non_tree = derive_model_slugs_from_roster()
        assert DEFAULT_MODEL_SLUGS == derived_default
        assert NON_TREE_UNIVERSAL_SLUGS == derived_non_tree

    def test_missing_alpha_model_roster_fails_closed(self, tmp_path: Path) -> None:
        empty_repo = tmp_path / "empty_repo"
        empty_repo.mkdir(parents=True, exist_ok=True)
        with pytest.raises(FileNotFoundError, match="alpha_model_roster_not_found:"):
            load_alpha_model_roster(repo_root=empty_repo)
        with pytest.raises(FileNotFoundError, match="alpha_model_roster_not_found:"):
            derive_model_slugs_from_roster(repo_root=empty_repo)
        with pytest.raises(FileNotFoundError, match="alpha_model_roster_not_found:"):
            derive_required_models_from_roster(repo_root=empty_repo)
