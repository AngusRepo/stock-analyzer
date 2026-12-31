"""Card #704 rehearsal parity fixes tests (100% offline, fake Modal objects, synthetic symbols only).

Covers all five Card #704 items (Claude SA 2026-12-27):
1. Per-model `by_alias` row counts & exact stock lists (4 distinct counts mixed in one run;
   missing / extra / swapped / duplicate stock fail-closed on Colab, Modal, and both — NEVER intersect).
2. Per-alias fixture slicing + ephemeral Modal Volume transport for large payloads (TimeXer ~412 MB class).
3. Merging multiple `modal_load_receipts.json` files (fail-closed on duplicate model, different image_id,
   different live_sha, missing live_sha, per-shard cost mismatch, or combined budget cap exceeded).
4. Cumulative `--prior-spent-usd` budget cap enforcement (hard card caps $1 / $3.30).
5. `--gpu-type` L4 selection & invalid GPU type fail-closed validation.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import shutil
from typing import Any, Sequence

import numpy as np
import pytest

from scripts.r33_colab.rehearsal import check_gc2_d7, modal_ephemeral_loader
from scripts.r33_colab.rehearsal.modal_container_worker import (
    _load_serving_in_modal_container,
    symbols_sha256,
)
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    BUDGET_CAP_704_USD,
    BUDGET_CAP_726_USD,
    CPU_FUNCTION_NAME,
    GPU_FUNCTION_NAME,
    MODAL_L4_GPU_USD_PER_HOUR,
    V3_REQUIRED_ALIASES,
    BudgetCapExceededError,
    compute_modal_cost_usd,
    resolve_modal_gpu_type,
    resolve_verified_image_id,
    run_ephemeral_modal_load,
    slice_fixture_for_alias,
)
from scripts.r33_colab.rehearsal.tests.conftest import (
    DEFAULT_TEST_RUN_KEY,
    REPO_ROOT,
    all_controller_blockers_merged,
    build_gc2_d7_fixture,
    live_head_sha,
    make_valid_v3_receipt_entry,
)


# ---------------------------------------------------------------------------
# Fake Modal harness with ephemeral Volume + batch_upload (ZERO real Modal!)
# ---------------------------------------------------------------------------


class _FakeModalImage:
    def __init__(self, image_id: str) -> None:
        self.image_id = image_id
        self.envs: dict[str, str] = {}
        self.dirs: list[tuple[str, str]] = []

    def env(self, mapping: dict[str, str]) -> "_FakeModalImage":
        self.envs.update(mapping)
        return self

    def add_local_dir(self, local_path: str, *, remote_path: str) -> "_FakeModalImage":
        self.dirs.append((local_path, remote_path))
        return self


class _FakeModalVolume:
    """Offline fake for `modal.Volume.ephemeral()` + `batch_upload().put_file()`."""

    def __init__(self, root_dir: Path) -> None:
        self._root = Path(root_dir)
        self._root.mkdir(parents=True, exist_ok=True)
        self.mount_path = str(self._root)
        self.uploaded_files: list[str] = []
        self.closed = False

    @contextmanager
    def batch_upload(self, *, force: bool = False):
        del force
        vol = self

        class _Batch:
            def put_file(self_b, local_file: Path | str, remote_path: str) -> None:
                rel = str(remote_path).lstrip("/")
                dst = vol._root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(Path(local_file), dst)
                vol.uploaded_files.append(remote_path)

        yield _Batch()


class _FakeModalApp:
    def __init__(
        self,
        name: str,
        *,
        execute_real_fn: bool = True,
        override_return: dict[str, Any] | None = None,
        extra_billed_cost_usd: float | None = None,
    ) -> None:
        self.name = name
        self.execute_real_fn = execute_real_fn
        self.override_return = override_return
        self.extra_billed_cost_usd = extra_billed_cost_usd
        self.run_entered = 0
        self.registered_fn_names: list[str] = []
        self.registered_fn_kwargs: dict[str, dict[str, Any]] = {}
        self.remote_calls: list[dict[str, Any]] = []

    def deploy(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("modal App.deploy() MUST NEVER be called by ephemeral loader")

    @contextmanager
    def run(self):
        self.run_entered += 1
        yield

    def function(self, **kwargs: Any):
        app = self

        def _decorator(fn):
            fn_name = str(kwargs.get("name") or fn.__name__)
            if fn_name in app.registered_fn_names:
                raise RuntimeError(f"function name collision: {fn_name}")
            app.registered_fn_names.append(fn_name)
            app.registered_fn_kwargs[fn_name] = dict(kwargs)

            class _RemoteHandle:
                def remote(self_inner, payload: dict[str, Any]) -> dict[str, Any]:
                    app.remote_calls.append({"fn_name": fn_name, "fn_kwargs": dict(kwargs), "payload": dict(payload)})
                    if app.override_return is not None:
                        return dict(app.override_return)
                    if app.execute_real_fn:
                        res = fn(payload)
                        if app.extra_billed_cost_usd is not None:
                            res["billed_cost_usd"] = app.extra_billed_cost_usd
                        return res
                    raise AssertionError("execute_real_fn=False without override_return")

            return _RemoteHandle()

        return _decorator


class _FakeModalModule:
    def __init__(
        self,
        *,
        volume_root: Path | None = None,
        with_volume: bool = True,
        execute_real_fn: bool = True,
        override_return: dict[str, Any] | None = None,
        extra_billed_cost_usd: float | None = None,
    ) -> None:
        self.execute_real_fn = execute_real_fn
        self.override_return = override_return
        self.extra_billed_cost_usd = extra_billed_cost_usd
        self.apps: list[_FakeModalApp] = []
        self.volumes: list[_FakeModalVolume] = []
        self._volume_root = volume_root
        if with_volume:
            parent = self

            class _VolumeNS:
                @staticmethod
                @contextmanager
                def ephemeral():
                    assert parent._volume_root is not None, "volume_root required when with_volume=True"
                    vol = _FakeModalVolume(parent._volume_root / f"vol_{len(parent.volumes)}")
                    parent.volumes.append(vol)
                    try:
                        yield vol
                    finally:
                        vol.closed = True

            self.Volume = _VolumeNS

    class Image:
        @staticmethod
        def from_id(image_id: str) -> _FakeModalImage:
            return _FakeModalImage(image_id)

    def App(self, name: str) -> _FakeModalApp:
        app = _FakeModalApp(
            name,
            execute_real_fn=self.execute_real_fn,
            override_return=self.override_return,
            extra_billed_cost_usd=self.extra_billed_cost_usd,
        )
        self.apps.append(app)
        return app


def _synthetic_symbols(n: int, *, prefix: str = "SYN") -> list[str]:
    return [f"{prefix}{i:04d}" for i in range(1, n + 1)]


def _make_forward_for_symbols(symbols: Sequence[str], *, seed: int = 0) -> dict[str, Any]:
    n = len(symbols)
    rng = np.random.default_rng(seed)
    raw = rng.normal(0.0, 1.0, size=n).astype(np.float64)
    order = np.argsort(raw)
    rank = np.empty(n, dtype=np.float64)
    rank[order] = np.linspace(0.0, 1.0, n)
    return {
        "dates": ["2026-11-27"] * n,
        "symbols": list(symbols),
        "raw_scores": raw.tolist(),
        "rank_scores": rank.tolist(),
    }


def _build_mixed_row_counts_gc2_dir(
    root: Path,
    *,
    aliases: Sequence[str] = V3_REQUIRED_ALIASES,
    card_id: str = "704",
    per_model_cost: float = 0.02,
    write_serving_fixture_file: bool = True,
) -> tuple[Path, dict[str, list[str]]]:
    """Build a G-C2 fixture with 4 distinct per-model stock lists mirroring prod:
    NOETF (1877 -> 18), PatchTST/iTransformer (1890 -> 20), TimeXer (2015 -> 24), others (2080 -> 28).
    """
    base_dir = build_gc2_d7_fixture(root, aliases=aliases, card_id=card_id, per_model_cost=per_model_cost, n_rows=28)

    syms_2080 = _synthetic_symbols(28, prefix="SYN")
    syms_2015 = syms_2080[:24]
    syms_1890 = syms_2080[:20]
    syms_1877 = [s for idx, s in enumerate(syms_2080) if idx >= 10]  # 18 non-ETF synthetic symbols

    syms_by_alias: dict[str, list[str]] = {}
    for alias in aliases:
        if "NOETF" in alias:
            syms_by_alias[alias] = list(syms_1877)
        elif alias in {"PatchTST", "iTransformer"}:
            syms_by_alias[alias] = list(syms_1890)
        elif alias == "TimeXer":
            syms_by_alias[alias] = list(syms_2015)
        else:
            syms_by_alias[alias] = list(syms_2080)

    # Rewrite serving_fixture.json with per-alias `by_alias` stock lists.
    fx_path = base_dir / "serving_fixture.json"
    if write_serving_fixture_file:
        fx_doc = {
            "as_of": "2026-11-27",
            "symbols": syms_2080,
            "by_alias": {
                alias: {"symbols": syms}
                for alias, syms in syms_by_alias.items()
            },
        }
        fx_path.write_text(json.dumps(fx_doc, sort_keys=True, indent=2), encoding="utf-8")
    elif fx_path.exists():
        fx_path.unlink()

    # Rewrite colab_forward / modal_forward and modal_load_receipts.json with per-model counts & symbols.
    rec_path = base_dir / "modal_load_receipts.json"
    rec_doc = json.loads(rec_path.read_text(encoding="utf-8"))
    rec_doc["serving_fixture_row_count"] = None
    rec_doc["serving_fixture_row_counts"] = {a: len(s) for a, s in syms_by_alias.items()}
    rec_doc["prior_spent_usd"] = 0.0
    rec_doc["cumulative_cost_usd"] = rec_doc["total_cost_usd"]
    rec_doc["gpu_type"] = "L4"

    for idx, alias in enumerate(aliases):
        syms = syms_by_alias[alias]
        payload = _make_forward_for_symbols(syms, seed=500 + idx)
        raw_text = json.dumps(payload, sort_keys=True)
        (base_dir / "colab_forward" / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        (base_dir / "modal_forward" / f"{alias}.json").write_text(raw_text, encoding="utf-8")
        entry = rec_doc["receipts"][alias]
        entry["expected_row_count"] = len(syms)
        entry["expected_symbols"] = list(syms)
        entry["expected_symbols_sha256"] = symbols_sha256(syms)
        entry["live_sha"] = rec_doc["live_sha"]

    rec_path.write_text(json.dumps(rec_doc, sort_keys=True, indent=2), encoding="utf-8")
    return base_dir, syms_by_alias


def _build_two_tree_manifest_with_different_counts(
    root: Path,
    *,
    est_cost: float = 0.03,
    extra_timexer_blob_size: int = 0,
    a100_training_meta: bool = False,
) -> tuple[Path, np.ndarray, np.ndarray, list[str], list[str]]:
    """Create two real ExtraTrees artifacts with DIFFERENT per-model stock lists (14 vs 20 synthetic symbols)."""
    from sklearn.ensemble import ExtraTreesRegressor

    from app.extratrees_npz import save_extratrees_npz

    root.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(704)
    n_et, n_et16, n_feat = 20, 14, 5
    syms_et = _synthetic_symbols(n_et, prefix="SYNA")
    syms_et16 = syms_et[:n_et16]

    x_et = rng.normal(0.0, 1.0, size=(n_et, n_feat)).astype(np.float32)
    y_et = (x_et[:, 0] * 0.6 - x_et[:, 1] * 0.4).astype(np.float64)
    m_et = ExtraTreesRegressor(n_estimators=4, max_depth=3, random_state=42, n_jobs=1).fit(x_et, y_et)
    exp_et = m_et.predict(x_et).astype(np.float64)
    b_et = save_extratrees_npz(m_et)

    x_16 = rng.normal(0.0, 1.0, size=(n_et16, n_feat)).astype(np.float32)
    y_16 = (x_16[:, 0] * 0.3 + x_16[:, 2] * 0.5).astype(np.float64)
    m_16 = ExtraTreesRegressor(n_estimators=3, max_depth=3, random_state=9, n_jobs=1).fit(x_16, y_16)
    exp_16 = m_16.predict(x_16).astype(np.float64)
    b_16 = save_extratrees_npz(m_16)

    art_dir = root / "artifacts"
    art_dir.mkdir(parents=True, exist_ok=True)
    (art_dir / "ExtraTrees.npz").write_bytes(b_et)
    (art_dir / "ExtraTrees_MKT16.npz").write_bytes(b_16)

    meta_et: dict[str, Any] = {
        "model_name": "ExtraTrees",
        "version": "v-704",
        "checksum": "sha256:" + hashlib.sha256(b_et).hexdigest(),
        "feature_names": [f"f{i}" for i in range(n_feat)],
    }
    meta_16: dict[str, Any] = {
        "model_name": "ExtraTrees_MKT16",
        "version": "v-704",
        "checksum": "sha256:" + hashlib.sha256(b_16).hexdigest(),
        "feature_names": [f"f{i}" for i in range(n_feat)],
    }
    if a100_training_meta:
        meta_et["training_gpu"] = "NVIDIA A100-SXM4-40GB"
        meta_16["training_gpu"] = "NVIDIA A100-SXM4-40GB"

    (art_dir / "ExtraTrees.meta.json").write_text(json.dumps(meta_et, sort_keys=True), encoding="utf-8")
    (art_dir / "ExtraTrees_MKT16.meta.json").write_text(json.dumps(meta_16, sort_keys=True), encoding="utf-8")

    by_alias: dict[str, Any] = {
        "ExtraTrees": {
            "symbols": syms_et,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x_et.tolist(),
        },
        "ExtraTrees_MKT16": {
            "symbols": syms_et16,
            "feature_names": [f"f{i}" for i in range(n_feat)],
            "features": x_16.tolist(),
        },
    }
    if extra_timexer_blob_size > 0:
        by_alias["TimeXer"] = {
            "symbols": syms_et[:16],
            "blob_padding": "X" * extra_timexer_blob_size,
        }

    manifest = {
        "live_sha": live_head_sha(),
        "cohort_id": "c-card704-test",
        "run_key": DEFAULT_TEST_RUN_KEY,
        "artifacts": {
            "ExtraTrees": {
                "artifact_path": "artifacts/ExtraTrees.npz",
                "metadata_path": "artifacts/ExtraTrees.meta.json",
                "estimated_cost_usd": est_cost,
            },
            "ExtraTrees_MKT16": {
                "artifact_path": "artifacts/ExtraTrees_MKT16.npz",
                "metadata_path": "artifacts/ExtraTrees_MKT16.meta.json",
                "estimated_cost_usd": est_cost,
            },
        },
        "serving_fixture": {
            "as_of": "2026-11-27",
            "symbols": syms_et,
            "by_alias": by_alias,
        },
    }
    (root / "load_manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return root, exp_et, exp_16, syms_et, syms_et16


# ---------------------------------------------------------------------------
# Item 1: Per-model `by_alias` counts & stock lists (PASS + all fail mutations)
# ---------------------------------------------------------------------------


def test_per_model_by_alias_four_distinct_counts_pass(tmp_path: Path) -> None:
    """Four distinct per-model counts (18 / 20 / 24 / 28 mirroring 1877 / 1890 / 2015 / 2080) pass together."""
    gc2_dir, syms_by_alias = _build_mixed_row_counts_gc2_dir(tmp_path / "mixed_gc2")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
    gate = rep["gates"][0]
    assert gate["metrics"]["forward_contract_error_count"] == 0
    assert gate["metrics"]["grade_E_count"] == len(V3_REQUIRED_ALIASES)
    assert gate["metrics"]["grade_D_count"] == 0
    assert gate["metrics"]["expected_forward_rows"] is None
    assert gate["metrics"]["expected_forward_rows_distinct_count"] == 4
    rows_map = gate["details"]["expected_forward_rows_by_alias"]
    assert rows_map["LightGBM_NOETF"] == 18
    assert rows_map["PatchTST"] == 20
    assert rows_map["iTransformer"] == 20
    assert rows_map["TimeXer"] == 24
    assert rows_map["LightGBM"] == 28
    if all_controller_blockers_merged(V3_REQUIRED_ALIASES):
        assert rep["overall_passed"] is True

    # Also verify receipt-only mode (no serving_fixture.json on disk): reads per-model list from receipt!
    gc2_rec_only, _ = _build_mixed_row_counts_gc2_dir(
        tmp_path / "mixed_receipt_only",
        write_serving_fixture_file=False,
    )
    assert not (gc2_rec_only / "serving_fixture.json").exists()
    rep_ro = check_gc2_d7.check_gc2_d7(gc2_rec_only, gate="G-C2")
    gate_ro = rep_ro["gates"][0]
    assert gate_ro["metrics"]["forward_contract_error_count"] == 0
    assert gate_ro["metrics"]["grade_E_count"] == len(V3_REQUIRED_ALIASES)
    assert gate_ro["metrics"]["expected_forward_rows_distinct_count"] == 4
    assert gate_ro["details"]["expected_forward_rows_by_alias"]["LightGBM_NOETF"] == 18
    assert gate_ro["details"]["expected_forward_rows_by_alias"]["TimeXer"] == 24

    # Loader itself writes per-model expected_row_count & expected_symbols into each model's receipt!
    in_dir, exp_et, exp_16, syms_et, syms_et16 = _build_two_tree_manifest_with_different_counts(tmp_path / "loader_mixed")
    fake_modal = _FakeModalModule(volume_root=tmp_path / "vols")
    rec = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=tmp_path / "loader_mixed_out",
        card_id="704",
        candidates=("ExtraTrees", "ExtraTrees_MKT16"),
        repo_root=REPO_ROOT,
        modal_module=fake_modal,
    )
    assert rec["serving_fixture_row_count"] is None
    assert rec["serving_fixture_row_counts"] == {"ExtraTrees": 20, "ExtraTrees_MKT16": 14}
    assert rec["receipts"]["ExtraTrees"]["expected_row_count"] == 20
    assert rec["receipts"]["ExtraTrees"]["expected_symbols"] == syms_et
    assert rec["receipts"]["ExtraTrees"]["expected_symbols_sha256"] == symbols_sha256(syms_et)
    assert rec["receipts"]["ExtraTrees_MKT16"]["expected_row_count"] == 14
    assert rec["receipts"]["ExtraTrees_MKT16"]["expected_symbols"] == syms_et16
    np.testing.assert_allclose(
        json.loads((tmp_path / "loader_mixed_out" / "modal_forward" / "ExtraTrees.json").read_text())["raw_scores"],
        exp_et,
        rtol=0.0,
        atol=1e-12,
    )
    np.testing.assert_allclose(
        json.loads((tmp_path / "loader_mixed_out" / "modal_forward" / "ExtraTrees_MKT16.json").read_text())["raw_scores"],
        exp_16,
        rtol=0.0,
        atol=1e-12,
    )


@pytest.mark.parametrize("tamper_sides", [("colab",), ("modal",), ("colab", "modal")])
@pytest.mark.parametrize("mutation_kind", ["missing_one", "extra_one", "swapped_one", "duplicate_one"])
def test_per_model_symbol_list_missing_extra_swapped_duplicate_fail_closed(
    tmp_path: Path,
    tamper_sides: tuple[str, ...],
    mutation_kind: str,
) -> None:
    """Missing 1, extra 1, swapped 1, or duplicate 1 stock MUST fail closed on Colab, Modal, and BOTH (no intersection!)."""
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / f"mut_{mutation_kind}_{'_'.join(tamper_sides)}")
    target = "LightGBM_NOETF"

    for side in tamper_sides:
        fp = gc2_dir / f"{side}_forward" / f"{target}.json"
        doc = json.loads(fp.read_text(encoding="utf-8"))
        if mutation_kind == "missing_one":
            for k in ("dates", "symbols", "raw_scores", "rank_scores"):
                doc[k] = doc[k][:-1]
        elif mutation_kind == "extra_one":
            doc["dates"].append("2026-11-27")
            doc["symbols"].append("SYNEXTRA99")
            doc["raw_scores"].append(0.123)
            doc["rank_scores"].append(0.5)
        elif mutation_kind == "swapped_one":
            doc["symbols"][-1] = "SYNSWAP99"
        elif mutation_kind == "duplicate_one":
            doc["symbols"][-1] = doc["symbols"][0]
        fp.write_text(json.dumps(doc, sort_keys=True), encoding="utf-8")

    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
    gate = rep["gates"][0]
    assert rep["overall_passed"] is False
    assert gate["metrics"]["forward_contract_error_count"] >= len(tamper_sides)
    err_text = " ".join(gate["details"]["forward_contract_errors"])
    for side in tamper_sides:
        if mutation_kind in {"missing_one", "extra_one"}:
            assert f"forward_row_count_mismatch:{side}:{target}" in err_text
            assert f"forward_symbol_set_mismatch:{side}:{target}" in err_text
        elif mutation_kind == "swapped_one":
            assert f"forward_symbol_set_mismatch:{side}:{target}:missing=1:extra=1" in err_text
        elif mutation_kind == "duplicate_one":
            assert f"forward_duplicate_symbols:{side}:{target}" in err_text
            assert f"forward_symbol_set_mismatch:{side}:{target}" in err_text


def test_per_model_fixture_vs_receipt_conflict_and_loader_remote_symbol_mismatch_fail_closed(tmp_path: Path) -> None:
    # 1. Disk serving_fixture.json disagrees with receipt's expected_symbols -> FAIL CLOSED!
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "conflict_fx_rec")
    rec_path = gc2_dir / "modal_load_receipts.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    bad_syms = list(rec["receipts"]["TimeXer"]["expected_symbols"])
    bad_syms[-1] = "SYNCONFLICT"
    rec["receipts"]["TimeXer"]["expected_symbols"] = bad_syms
    rec["receipts"]["TimeXer"]["expected_symbols_sha256"] = symbols_sha256(bad_syms)
    rec_path.write_text(json.dumps(rec, sort_keys=True), encoding="utf-8")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
    assert rep["overall_passed"] is False
    assert "receipt_fixture_symbol_set_conflict:TimeXer" in " ".join(rep["gates"][0]["details"]["forward_contract_errors"])

    # 2. Remote Modal container returns swapped symbol list -> loader fails closed before saving!
    in_dir, _, _, syms_et, _ = _build_two_tree_manifest_with_different_counts(tmp_path / "loader_swap")
    swapped_syms = [*syms_et[:-1], "SYNSWAP00"]
    fake_bad_sym = _FakeModalModule(
        volume_root=tmp_path / "vols_swap",
        execute_real_fn=False,
        override_return={
            "alias": "ExtraTrees",
            "loaded_ok": True,
            "elapsed_s": 0.5,
            "forward_output": _make_forward_for_symbols(swapped_syms, seed=1),
        },
    )
    with pytest.raises(ValueError, match="modal_forward_output_symbol_set_mismatch:ExtraTrees"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "loader_swap_out",
            card_id="704",
            candidates=("ExtraTrees",),
            repo_root=REPO_ROOT,
            modal_module=fake_bad_sym,
        )


# ---------------------------------------------------------------------------
# Item 2: Per-alias slicing + Modal Volume large payload transport
# ---------------------------------------------------------------------------


def test_per_alias_fixture_slicing_and_modal_volume_large_payload(tmp_path: Path) -> None:
    """Only the model's own slice is sent; payloads over threshold travel via ephemeral Modal Volume (never RPC)."""
    in_dir, exp_et, exp_16, _, _ = _build_two_tree_manifest_with_different_counts(
        tmp_path / "slice_in",
        extra_timexer_blob_size=250_000,
    )

    # 1. Inline RPC mode (4 MiB default): TimeXer's 250 KB blob MUST NOT appear in ExtraTrees' RPC payload!
    fake_inline = _FakeModalModule(volume_root=tmp_path / "vols_inline")
    rec_inline = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=tmp_path / "out_inline",
        card_id="704",
        candidates=("ExtraTrees", "ExtraTrees_MKT16"),
        repo_root=REPO_ROOT,
        modal_module=fake_inline,
    )
    assert fake_inline.volumes == []
    calls = fake_inline.apps[0].remote_calls
    assert len(calls) == 2
    et_fx = calls[0]["payload"]["fixture_payload"]
    et16_fx = calls[1]["payload"]["fixture_payload"]
    assert set(et_fx["by_alias"].keys()) == {"ExtraTrees"}
    assert "TimeXer" not in et_fx["by_alias"]
    assert "ExtraTrees_MKT16" not in et_fx["by_alias"]
    assert set(et16_fx["by_alias"].keys()) == {"ExtraTrees_MKT16"}
    assert "TimeXer" not in et16_fx["by_alias"]
    assert "ExtraTrees" not in et16_fx["by_alias"]
    assert rec_inline["receipts"]["ExtraTrees"]["fixture_transport"] == "inline_rpc"

    # Also verify slice_fixture_for_alias strips by_alias when an alias uses top-level fixture.
    top_only_slice = slice_fixture_for_alias(
        {
            "as_of": "2026-11-27",
            "symbols": ["SYN0001", "SYN0002"],
            "features": [[1.0], [2.0]],
            "by_alias": {"TimeXer": {"symbols": ["SYN0001", "SYN0002"], "timexer_inputs": ["HUGE"]}},
        },
        "LightGBM",
    )
    assert "by_alias" not in top_only_slice
    assert top_only_slice["symbols"] == ["SYN0001", "SYN0002"]

    # 2. Large payload mode (threshold 512 bytes -> forces Modal Volume transport, just like 412 MB TimeXer > 4 MiB!):
    fake_vol_modal = _FakeModalModule(volume_root=tmp_path / "vols_large")
    rec_vol = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=tmp_path / "out_vol",
        card_id="704",
        candidates=("ExtraTrees", "ExtraTrees_MKT16"),
        rpc_payload_max_bytes=512,
        repo_root=REPO_ROOT,
        modal_module=fake_vol_modal,
    )
    assert len(fake_vol_modal.volumes) == 1
    vol = fake_vol_modal.volumes[0]
    assert vol.closed is True
    assert any(p.startswith("/fixtures/") and p.endswith(".fixture.json.gz") for p in vol.uploaded_files)
    assert "volumes" in fake_vol_modal.apps[0].registered_fn_kwargs[CPU_FUNCTION_NAME]
    assert "volumes" in fake_vol_modal.apps[0].registered_fn_kwargs[GPU_FUNCTION_NAME]

    for call in fake_vol_modal.apps[0].remote_calls:
        payload = call["payload"]
        assert "fixture_payload" not in payload
        assert str(payload.get("fixture_volume_path") or "").endswith(".fixture.json.gz")
        assert len(str(payload.get("fixture_sha256") or "")) == 64

    assert rec_vol["receipts"]["ExtraTrees"]["fixture_transport"] == "modal_volume"
    assert rec_vol["receipts"]["ExtraTrees_MKT16"]["fixture_transport"] == "modal_volume"
    np.testing.assert_allclose(
        json.loads((tmp_path / "out_vol" / "modal_forward" / "ExtraTrees.json").read_text())["raw_scores"],
        exp_et,
        rtol=0.0,
        atol=1e-12,
    )
    np.testing.assert_allclose(
        json.loads((tmp_path / "out_vol" / "modal_forward" / "ExtraTrees_MKT16.json").read_text())["raw_scores"],
        exp_16,
        rtol=0.0,
        atol=1e-12,
    )

    # 3. Large payload when modal module has NO Volume.ephemeral -> FAIL CLOSED before creating app!
    fake_no_vol = _FakeModalModule(with_volume=False)
    with pytest.raises(RuntimeError, match="modal_volume_unavailable_for_large_payload"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_novol",
            card_id="704",
            candidates=("ExtraTrees",),
            rpc_payload_max_bytes=512,
            repo_root=REPO_ROOT,
            modal_module=fake_no_vol,
        )
    assert fake_no_vol.apps == []

    # 4. Corrupted Volume fixture file (SHA-256 mismatch) -> container worker FAILS CLOSED!
    bad_fx_file = tmp_path / "corrupt.fixture.json"
    bad_fx_file.write_text(json.dumps({"as_of": "2026-11-27", "symbols": ["SYN0001", "SYN0002"]}), encoding="utf-8")
    with pytest.raises(RuntimeError, match="fixture_sha256_mismatch_in_container"):
        _load_serving_in_modal_container({
            "alias": "ExtraTrees",
            "artifact_path": str(in_dir / "artifacts" / "ExtraTrees.npz"),
            "metadata_path": str(in_dir / "artifacts" / "ExtraTrees.meta.json"),
            "fixture_volume_path": str(bad_fx_file),
            "fixture_sha256": "0" * 64,
        })


# ---------------------------------------------------------------------------
# Item 3: Multiple `modal_load_receipts.json` merge & fail-closed errors
# ---------------------------------------------------------------------------


def _split_receipts_into_shards(
    gc2_dir: Path,
    groups: Sequence[Sequence[str]],
    *,
    prior_chained: bool = True,
) -> list[Path]:
    master = json.loads((gc2_dir / "modal_load_receipts.json").read_text(encoding="utf-8"))
    shard_paths: list[Path] = []
    running_prior = 0.0
    for idx, group_aliases in enumerate(groups):
        sub_rec = {a: dict(master["receipts"][a]) for a in group_aliases}
        sub_total = round(sum(float(r["cost_usd"]) for r in sub_rec.values()), 6)
        sub_prior = round(running_prior, 6) if prior_chained else 0.0
        sub_cum = round(sub_prior + sub_total, 6)
        shard_doc = {
            **master,
            "prior_spent_usd": sub_prior,
            "total_cost_usd": sub_total,
            "cumulative_cost_usd": sub_cum,
            "serving_fixture_row_counts": {a: int(sub_rec[a]["expected_row_count"]) for a in group_aliases},
            "models_loaded": list(group_aliases),
            "receipts": sub_rec,
        }
        sp = gc2_dir / f"modal_load_receipts_part{idx + 1}.json"
        sp.write_text(json.dumps(shard_doc, sort_keys=True, indent=2), encoding="utf-8")
        shard_paths.append(sp)
        running_prior = sub_cum
    return shard_paths


def test_multi_receipt_merge_pass_and_all_failure_modes(tmp_path: Path) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_ok", per_model_cost=0.02)
    groups = (
        V3_REQUIRED_ALIASES[:6],
        V3_REQUIRED_ALIASES[6:13],
        V3_REQUIRED_ALIASES[13:],
    )
    shards = _split_receipts_into_shards(gc2_dir, groups)
    (gc2_dir / "modal_load_receipts.json").unlink()  # Prove merged shards are used, not default file!

    # 1. Repeatable CLI `--modal-receipts` passes cleanly across all 3 shards!
    out_cli = tmp_path / "merge_cli_out.json"
    check_gc2_d7.main([
        "--input-dir", str(gc2_dir),
        "--gate", "G-C2",
        "--modal-receipts", str(shards[0]),
        "--modal-receipts", str(shards[1]),
        "--modal-receipts", str(shards[2]),
        "--output", str(out_cli),
    ])
    rep = json.loads(out_cli.read_text(encoding="utf-8"))
    gate = rep["gates"][0]
    assert gate["metrics"]["receipt_file_count"] == 3
    assert gate["metrics"]["forward_contract_error_count"] == 0
    assert gate["metrics"]["grade_E_count"] == len(V3_REQUIRED_ALIASES)
    assert gate["metrics"]["total_cost_usd"] == pytest.approx(round(len(V3_REQUIRED_ALIASES) * 0.02, 6))
    assert gate["metrics"]["summed_per_model_cost_usd"] == pytest.approx(gate["metrics"]["total_cost_usd"])
    if all_controller_blockers_merged(V3_REQUIRED_ALIASES):
        assert rep["overall_passed"] is True

    # 2. Comma-separated `--modal-receipts` also works.
    out_csv = tmp_path / "merge_csv_out.json"
    check_gc2_d7.main([
        "--input-dir", str(gc2_dir),
        "--gate", "G-C2",
        "--modal-receipts", ",".join(str(p) for p in shards),
        "--output", str(out_csv),
    ])
    rep_csv = json.loads(out_csv.read_text(encoding="utf-8"))
    assert rep_csv["gates"][0]["metrics"]["receipt_file_count"] == 3
    assert rep_csv["gates"][0]["metrics"]["grade_E_count"] == len(V3_REQUIRED_ALIASES)

    # 3. Duplicate model appearing in two shards -> FAIL CLOSED!
    dup_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_dup")
    dup_shards = _split_receipts_into_shards(
        dup_dir,
        (V3_REQUIRED_ALIASES[:10], (V3_REQUIRED_ALIASES[0], *V3_REQUIRED_ALIASES[10:])),
    )
    rep_dup = check_gc2_d7.check_gc2_d7(dup_dir, gate="G-C2", modal_receipts_paths=dup_shards)
    assert rep_dup["overall_passed"] is False
    assert f"duplicate_model_in_modal_receipts:{V3_REQUIRED_ALIASES[0]}" in rep_dup["gates"][0]["reason"]

    # 4. Different `image_id` between shards -> FAIL CLOSED!
    img_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_img")
    img_shards = _split_receipts_into_shards(img_dir, (V3_REQUIRED_ALIASES[:10], V3_REQUIRED_ALIASES[10:]))
    s2_img = json.loads(img_shards[1].read_text(encoding="utf-8"))
    s2_img["image_id"] = "im-DIFFERENT999"
    img_shards[1].write_text(json.dumps(s2_img, sort_keys=True), encoding="utf-8")
    rep_img = check_gc2_d7.check_gc2_d7(img_dir, gate="G-C2", modal_receipts_paths=img_shards)
    assert rep_img["overall_passed"] is False
    assert "modal_receipts_image_id_mismatch" in rep_img["gates"][0]["reason"]

    # 5. Different `live_sha` (code SHA) between shards -> FAIL CLOSED!
    sha_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_sha")
    sha_shards = _split_receipts_into_shards(sha_dir, (V3_REQUIRED_ALIASES[:10], V3_REQUIRED_ALIASES[10:]))
    s2_sha = json.loads(sha_shards[1].read_text(encoding="utf-8"))
    s2_sha["live_sha"] = "f" * 40
    sha_shards[1].write_text(json.dumps(s2_sha, sort_keys=True), encoding="utf-8")
    rep_sha = check_gc2_d7.check_gc2_d7(sha_dir, gate="G-C2", modal_receipts_paths=sha_shards)
    assert rep_sha["overall_passed"] is False
    assert "modal_receipts_live_sha_mismatch" in rep_sha["gates"][0]["reason"]

    # 6. Missing `live_sha` on shard 2 -> FAIL CLOSED!
    nosha_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_nosha")
    nosha_shards = _split_receipts_into_shards(nosha_dir, (V3_REQUIRED_ALIASES[:10], V3_REQUIRED_ALIASES[10:]))
    s2_nosha = json.loads(nosha_shards[1].read_text(encoding="utf-8"))
    s2_nosha["live_sha"] = None
    nosha_shards[1].write_text(json.dumps(s2_nosha, sort_keys=True), encoding="utf-8")
    rep_nosha = check_gc2_d7.check_gc2_d7(nosha_dir, gate="G-C2", modal_receipts_paths=nosha_shards)
    assert rep_nosha["overall_passed"] is False
    assert "modal_receipts_missing_live_sha" in rep_nosha["gates"][0]["reason"]

    # 7. Combined cost across shards exceeds $1.00 card cap -> FAIL CLOSED!
    over_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "merge_overcap", per_model_cost=0.06)  # 19 * 0.06 = $1.14
    over_shards = _split_receipts_into_shards(over_dir, (V3_REQUIRED_ALIASES[:10], V3_REQUIRED_ALIASES[10:]))
    rep_over = check_gc2_d7.check_gc2_d7(over_dir, gate="G-C2", modal_receipts_paths=over_shards)
    assert rep_over["overall_passed"] is False
    assert "modal_budget_cap_exceeded" in rep_over["gates"][0]["reason"]
    assert "modal_summed_cost_exceeds_cap" in rep_over["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# Item 4: Cumulative `--prior-spent-usd` budget cap (hard caps unchanged!)
# ---------------------------------------------------------------------------


def test_prior_spent_usd_cumulative_budget_cap_loader_and_checker(tmp_path: Path) -> None:
    # Hard caps: #704 unchanged; #726 raised to US$3.30 by Wei on 2026-12-27.
    assert BUDGET_CAP_704_USD == 1.00
    assert BUDGET_CAP_726_USD == 3.30

    in_dir, _, _, _, _ = _build_two_tree_manifest_with_different_counts(tmp_path / "prior_in", est_cost=0.25)
    fake_modal = _FakeModalModule(volume_root=tmp_path / "vols_prior")

    # 1. Pre-flight: prior 0.80 + est 0.25 = 1.05 > 1.00 -> blocked BEFORE creating Modal app!
    with pytest.raises(BudgetCapExceededError, match="estimated_cost_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_preflight",
            card_id="704",
            candidates=("ExtraTrees",),
            prior_spent_usd=0.80,
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert fake_modal.apps == []

    # 2. Prior alone > cap -> blocked immediately!
    with pytest.raises(BudgetCapExceededError, match="prior_spent_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_prior_over",
            card_id="704",
            candidates=("ExtraTrees",),
            prior_spent_usd=1.01,
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert fake_modal.apps == []

    # 3. Negative prior_spent_usd -> blocked immediately!
    with pytest.raises(BudgetCapExceededError, match="invalid_prior_spent_usd"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_prior_neg",
            card_id="704",
            candidates=("ExtraTrees",),
            prior_spent_usd=-0.10,
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )

    # 4. Runtime post-call: prior 0.60 + metered 0.45 = 1.05 > 1.00 -> BudgetCapExceededError!
    expensive_modal = _FakeModalModule(volume_root=tmp_path / "vols_post", extra_billed_cost_usd=0.45)
    with pytest.raises(BudgetCapExceededError, match="post_call_budget_cap_exceeded"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_post_prior",
            card_id="704",
            candidates=("ExtraTrees",),
            prior_spent_usd=0.60,
            repo_root=REPO_ROOT,
            modal_module=expensive_modal,
        )

    # 5. Within cap: prior 0.60 + tiny elapsed cost -> PASS and cumulative_cost_usd recorded!
    ok_modal = _FakeModalModule(volume_root=tmp_path / "vols_ok")
    rec_ok = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=tmp_path / "out_ok_prior",
        card_id="704",
        candidates=("ExtraTrees",),
        prior_spent_usd=0.60,
        repo_root=REPO_ROOT,
        modal_module=ok_modal,
    )
    assert rec_ok["prior_spent_usd"] == pytest.approx(0.60)
    assert rec_ok["cumulative_cost_usd"] == pytest.approx(round(0.60 + rec_ok["total_cost_usd"], 6))
    assert rec_ok["cumulative_cost_usd"] <= BUDGET_CAP_704_USD

    # 6. check_gc2_d7 with --prior-spent-usd pushing cumulative over $1.00 -> FAIL!
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "chk_prior", per_model_cost=0.02)  # 19 * 0.02 = $0.38
    out_chk = tmp_path / "chk_prior_out.json"
    rc = check_gc2_d7.main([
        "--input-dir", str(gc2_dir),
        "--gate", "G-C2",
        "--prior-spent-usd", "0.70",
        "--output", str(out_chk),
    ])
    assert rc == 1
    rep_chk = json.loads(out_chk.read_text(encoding="utf-8"))
    assert rep_chk["overall_passed"] is False
    assert "modal_budget_cap_exceeded" in rep_chk["gates"][0]["reason"]
    assert "modal_summed_cost_exceeds_cap" in rep_chk["gates"][0]["reason"]
    assert rep_chk["gates"][0]["metrics"]["prior_spent_usd"] == pytest.approx(0.70)
    assert rep_chk["gates"][0]["metrics"]["cumulative_cost_usd"] == pytest.approx(1.08)

    # 7. check_gc2_d7 catches a receipt shard whose declared cumulative_cost_usd exceeds cap!
    gc2_shard_over, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "chk_shard_cum", per_model_cost=0.02)
    rp = gc2_shard_over / "modal_load_receipts.json"
    rd = json.loads(rp.read_text(encoding="utf-8"))
    rd["prior_spent_usd"] = 0.70
    rd["cumulative_cost_usd"] = round(0.70 + rd["total_cost_usd"], 6)
    rp.write_text(json.dumps(rd, sort_keys=True), encoding="utf-8")
    rep_sc = check_gc2_d7.check_gc2_d7(gc2_shard_over, gate="G-C2")
    assert rep_sc["overall_passed"] is False
    assert "modal_shard_cumulative_cost_exceeds_cap" in rep_sc["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# Item 5: `--gpu-type` L4 selection & invalid GPU fail-closed validation
# ---------------------------------------------------------------------------


def test_gpu_type_selection_l4_and_invalid_gpu_type_fail_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert resolve_modal_gpu_type(None) == "L4"
    assert resolve_modal_gpu_type("L4") == "L4"
    assert resolve_modal_gpu_type("l4") == "L4"
    assert compute_modal_cost_usd(elapsed_s=3600.0, requires_gpu=True, gpu_type="L4") == pytest.approx(
        MODAL_L4_GPU_USD_PER_HOUR
    )

    in_dir, _, _, _, _ = _build_two_tree_manifest_with_different_counts(
        tmp_path / "gpu_in",
        a100_training_meta=True,
    )

    # 1. Explicit `--gpu-type L4` registers GPU function with `gpu="L4"` and records `gpu_type="L4"`.
    fake_l4 = _FakeModalModule(volume_root=tmp_path / "vols_l4")
    rec_l4 = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=tmp_path / "out_l4",
        card_id="704",
        candidates=("ExtraTrees",),
        gpu_type="L4",
        repo_root=REPO_ROOT,
        modal_module=fake_l4,
    )
    assert fake_l4.apps[0].registered_fn_kwargs[GPU_FUNCTION_NAME]["gpu"] == "L4"
    assert rec_l4["gpu_type"] == "L4"

    # 2. Invalid GPU types MUST fail closed BEFORE touching Modal!
    fake_bad = _FakeModalModule(volume_root=tmp_path / "vols_badgpu")
    for bad_gpu in ("INVALID_GPU", "RTX4090", "H200", "", "   "):
        with pytest.raises(ValueError, match="invalid_gpu_type"):
            run_ephemeral_modal_load(
                input_dir=in_dir,
                output_dir=tmp_path / "out_badgpu",
                card_id="704",
                candidates=("ExtraTrees",),
                gpu_type=bad_gpu,
                repo_root=REPO_ROOT,
                modal_module=fake_bad,
            )
    assert fake_bad.apps == []

    # 3. CLI `--gpu-type` with illegal value returns exit code 1 + invalid_gpu_type on stderr.
    rc = modal_ephemeral_loader.main([
        "--input-dir", str(in_dir),
        "--output-dir", str(tmp_path / "out_cli_badgpu"),
        "--card", "704",
        "--candidates", "ExtraTrees",
        "--gpu-type", "RTX4090",
    ])
    assert rc == 1
    captured = capsys.readouterr()
    assert "invalid_gpu_type" in captured.err
