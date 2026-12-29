"""Fixture-based tests for Card #851 T1: pymoo-only feature registry regen, runtime wiring, and audit guards."""
from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.util
import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ROOT / "tools"
CONTROLLER = ROOT / "ml-controller"
if str(CONTROLLER) not in sys.path:
    sys.path.insert(0, str(CONTROLLER))


@pytest.fixture(autouse=True)
def _freeze_research_routing_d1():
    from services.pg_native_routing import flow_routing_scope, freeze_flow_routing

    ctx = freeze_flow_routing(["research"], kv_reader=lambda _k: '{"mode":"d1_only"}')
    with flow_routing_scope(ctx):
        yield


def _load(path: Path, name: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(rows[0].keys())
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _build_fixture_t0_inputs(tmp_path: Path) -> dict[str, Path]:
    """Create minimal synthetic T0-3 outputs for a clean window <= 2025-08-05."""
    triage_dir = tmp_path / "triage"
    triage_dir.mkdir(parents=True, exist_ok=True)

    # Synthetic strategy95 mapping (includes 0081 + active strategy factors + one drop candidate)
    mapping_path = triage_dir / "strategy95_vs_ml106_full_mapping_20220101_20250805.csv"
    _write_csv(mapping_path, [
        {
            "strategy_factor": "KLOW2",
            "strategy_source": "alphabuilders",
            "strategy_category": "kbar",
            "nearest_ml106_feature": "tech_sma_20_pos",
            "nearest_abs_rank_corr": "0.25",
            "overlap_tier": "low_novel_lt_0_4",
            "strategy_best_sharpe": "1.15",
            "strategy_best_cagr": "0.22",
            "strategy_best_mdd": "-0.14",
            "strategy_mean_ic_5d": "0.025",
            "action": "candidate_add_to_shared_pool",
        },
        {
            "strategy_factor": "l1_volumeExpansion20",
            "strategy_source": "stockvision_l1",
            "strategy_category": "volume",
            "nearest_ml106_feature": "mom_rsi_14",
            "nearest_abs_rank_corr": "0.18",
            "overlap_tier": "low_novel_lt_0_4",
            "strategy_best_sharpe": "1.05",
            "strategy_best_cagr": "0.18",
            "strategy_best_mdd": "-0.16",
            "strategy_mean_ic_5d": "0.021",
            "action": "candidate_add_to_shared_pool",
        },
        {
            "strategy_factor": "weak_noise_factor",
            "strategy_source": "alphabuilders",
            "strategy_category": "noise",
            "nearest_ml106_feature": "mom_rsi_14",
            "nearest_abs_rank_corr": "0.12",
            "overlap_tier": "low_novel_lt_0_4",
            "strategy_best_sharpe": "-0.10",
            "strategy_best_cagr": "-0.02",
            "strategy_best_mdd": "-0.35",
            "strategy_mean_ic_5d": "0.001",
            "action": "watch_or_strategy_only",
        },
    ])

    ml_best_path = triage_dir / "ml106_features_sii_20220101_20250805_top10_bothdir_best.csv"
    _write_csv(ml_best_path, [
        {
            "feature_id": "tech_sma_20_pos",
            "feature_group": "technical",
            "monthly_sharpe": "0.95",
            "cagr": "0.15",
            "max_drawdown": "-0.18",
            "coverage": "0.95",
            "direction_mode": "raw",
        },
        {
            "feature_id": "mom_rsi_14",
            "feature_group": "momentum",
            "monthly_sharpe": "1.10",
            "cagr": "0.20",
            "max_drawdown": "-0.15",
            "coverage": "0.96",
            "direction_mode": "raw",
        },
        {
            "feature_id": "dup_ml_alias",
            "feature_group": "momentum",
            "monthly_sharpe": "0.70",
            "cagr": "0.10",
            "max_drawdown": "-0.22",
            "coverage": "0.95",
            "direction_mode": "raw",
        },
    ])

    overlap_pairs_path = triage_dir / "feature_strategy_overlap_sii_20220101_20250805_pairs_ge_0_6.csv"
    _write_csv(overlap_pairs_path, [
        {
            "strategy_factor": "KLOW2",
            "ml_feature": "dup_ml_alias",
            "abs_rank_corr": "0.86",
        },
    ])

    prune_decision_path = triage_dir / "unified179_feature_prune_decision_20220101_20250805.csv"
    _write_csv(prune_decision_path, [
        {"feature_id": "KLOW2", "recommended_status": "keep_candidate", "reasons": ""},
        {"feature_id": "l1_volumeExpansion20", "recommended_status": "keep_candidate", "reasons": ""},
        {"feature_id": "tech_sma_20_pos", "recommended_status": "watch_not_selector", "reasons": "moderate_ic"},
        {"feature_id": "mom_rsi_14", "recommended_status": "keep_candidate", "reasons": ""},
        {"feature_id": "weak_noise_factor", "recommended_status": "drop_research_candidate", "reasons": "weak_sharpe"},
    ])

    pairwise_summary_path = triage_dir / "unified179_pairwise_similarity_summary_20220101_20250805.json"
    pairwise_summary_path.write_text(
        json.dumps({"missing_features": []}),
        encoding="utf-8",
    )

    pairwise_long_path = triage_dir / "unified179_pairwise_similarity_long_20220101_20250805.csv"
    _write_csv(pairwise_long_path, [
        {"feature_a": "KLOW2", "feature_b": "l1_volumeExpansion20", "rank_corr": "0.21", "abs_rank_corr": "0.21", "n_obs": "12000"},
        {"feature_a": "KLOW2", "feature_b": "tech_sma_20_pos", "rank_corr": "0.25", "abs_rank_corr": "0.25", "n_obs": "12000"},
        {"feature_a": "KLOW2", "feature_b": "mom_rsi_14", "rank_corr": "0.45", "abs_rank_corr": "0.45", "n_obs": "12000"},
        {"feature_a": "l1_volumeExpansion20", "feature_b": "tech_sma_20_pos", "rank_corr": "0.18", "abs_rank_corr": "0.18", "n_obs": "12000"},
        {"feature_a": "l1_volumeExpansion20", "feature_b": "mom_rsi_14", "rank_corr": "0.19", "abs_rank_corr": "0.19", "n_obs": "12000"},
        {"feature_a": "tech_sma_20_pos", "feature_b": "mom_rsi_14", "rank_corr": "0.52", "abs_rank_corr": "0.52", "n_obs": "12000"},
    ])

    backtest_report_path = triage_dir / "unified179_feature_backtest_report_20220101_20250805.csv"
    _write_csv(backtest_report_path, [
        {"feature_id": "KLOW2", "monthly_sharpe": "1.15", "cagr": "0.22", "max_drawdown": "-0.14", "mean_ic_5d": "0.025", "coverage": "0.95"},
        {"feature_id": "l1_volumeExpansion20", "monthly_sharpe": "1.05", "cagr": "0.18", "max_drawdown": "-0.16", "mean_ic_5d": "0.021", "coverage": "0.94"},
        {"feature_id": "tech_sma_20_pos", "monthly_sharpe": "0.95", "cagr": "0.15", "max_drawdown": "-0.18", "mean_ic_5d": "0.014", "coverage": "0.95"},
        {"feature_id": "mom_rsi_14", "monthly_sharpe": "1.10", "cagr": "0.20", "max_drawdown": "-0.15", "mean_ic_5d": "0.022", "coverage": "0.96"},
    ])

    return {
        "mapping": mapping_path,
        "ml_best": ml_best_path,
        "overlap_pairs": overlap_pairs_path,
        "prune_decision": prune_decision_path,
        "pairwise_summary": pairwise_summary_path,
        "pairwise_long": pairwise_long_path,
        "backtest_report": backtest_report_path,
    }


def test_build_registry_and_similarity_refuse_to_overwrite_v1(tmp_path, monkeypatch):
    reg_builder = _load(TOOLS / "build_unified_feature_registry.py", "stockvision_test_reg_builder")
    sim_builder = _load(TOOLS / "build_formal137_similarity_contract.py", "stockvision_test_sim_builder")

    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
        reg_builder.main(["--target", "v1"])

    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_similarity_artifact"):
        sim_builder.main(["--target", "v1"])

    # S1: hardlink, symlink, case-variant (case-insensitive FS), and --output-summary pointing to v1 must all be blocked.
    fake_v1_dir = tmp_path / "v1_guard"
    fake_v1_dir.mkdir(parents=True, exist_ok=True)
    fake_v1 = fake_v1_dir / "unified_feature_registry_v1.json"
    fake_v1.write_text('{"sentinel":"v1"}', encoding="utf-8")
    fake_v1_summary = fake_v1_dir / "unified_feature_registry_v1_summary.json"
    fake_v1_summary.write_text('{"sentinel":"v1_summary"}', encoding="utf-8")
    monkeypatch.setattr(reg_builder, "V1_REGISTRY_PATH", fake_v1)
    monkeypatch.setattr(reg_builder, "V1_SUMMARY_PATH", fake_v1_summary)

    # Hardlink to v1
    hardlink_v1 = fake_v1_dir / "hardlink_to_v1.json"
    os.link(fake_v1, hardlink_v1)
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
        reg_builder._assert_not_overwriting_v1(hardlink_v1, tmp_path / "ok_summary.json", allow_v1_overwrite=False)

    # Symlink to v1
    symlink_v1 = fake_v1_dir / "symlink_to_v1.json"
    symlink_v1.symlink_to(fake_v1)
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
        reg_builder._assert_not_overwriting_v1(symlink_v1, tmp_path / "ok_summary.json", allow_v1_overwrite=False)

    # --output-summary targeting v1 registry or v1 summary
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
        reg_builder._assert_not_overwriting_v1(tmp_path / "ok_reg.json", fake_v1, allow_v1_overwrite=False)
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
        reg_builder._assert_not_overwriting_v1(tmp_path / "ok_reg.json", fake_v1_summary, allow_v1_overwrite=False)

    # Case-variant filename on case-insensitive FS (e.g. macOS APFS)
    upper_v1 = fake_v1_dir / "UNIFIED_FEATURE_REGISTRY_V1.JSON"
    if upper_v1.exists():
        with pytest.raises(ValueError, match="refusing_to_overwrite_v1_feature_registry"):
            reg_builder._assert_not_overwriting_v1(upper_v1, tmp_path / "ok_summary.json", allow_v1_overwrite=False)

    # Similarity contract hardlink + registry protection
    fake_sim_v1 = fake_v1_dir / "formal137_similarity_contract_v1.json"
    fake_sim_v1.write_text('{"sentinel":"sim_v1"}', encoding="utf-8")
    monkeypatch.setattr(sim_builder, "V1_CONTRACT_JSON", fake_sim_v1)
    monkeypatch.setattr(sim_builder, "REGISTRY", fake_v1)
    sim_hardlink = fake_v1_dir / "sim_hardlink.json"
    os.link(fake_sim_v1, sim_hardlink)
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_similarity_artifact"):
        sim_builder._assert_not_overwriting_v1(
            sim_hardlink, tmp_path / "ok.csv", tmp_path / "ok_pairs.csv", allow_v1_overwrite=False
        )
    with pytest.raises(ValueError, match="refusing_to_overwrite_v1_similarity_artifact"):
        sim_builder._assert_not_overwriting_v1(
            tmp_path / "ok.json", tmp_path / "ok.csv", fake_v1, allow_v1_overwrite=False
        )

    merge_tool = _load(TOOLS / "merge_unified179_feature_backtest_report.py", "stockvision_test_merge_tool")
    with pytest.raises(ValueError, match="refusing_to_overwrite_20260617_baseline_with_new_window"):
        merge_tool.main([
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--output-suffix", "20260617",
            "--output-dir", str(tmp_path),
        ])

    prune_tool = _load(TOOLS / "build_unified179_prune_decision_table.py", "stockvision_test_prune_tool")
    with pytest.raises(ValueError, match="refusing_to_overwrite_20260617_baseline_with_new_window"):
        prune_tool.main([
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--output-suffix", "20260617",
            "--output-dir", str(tmp_path),
        ])


def test_f1_missing_or_empty_prune_and_pairwise_artifacts_fail_closed(tmp_path):
    """F1 regression + mutation guard: missing/empty prune decision or pairwise summary MUST fail closed."""
    fx = _build_fixture_t0_inputs(tmp_path)
    reg_builder = _load(TOOLS / "build_unified_feature_registry.py", "stockvision_test_reg_builder")

    out_reg = tmp_path / "out_reg.json"
    out_summary = tmp_path / "out_summary.json"

    # 1. Missing prune decision CSV -> must raise FileNotFoundError (never silently resurrect drops).
    with pytest.raises(FileNotFoundError, match="missing_prune_decision_csv"):
        reg_builder.main([
            "--target", "pymoo",
            "--window-start", "2021-06-01",
            "--window-end", "2025-07-31",
            "--strategy95-mapping", str(fx["mapping"]),
            "--ml106-best", str(fx["ml_best"]),
            "--overlap-pairs", str(fx["overlap_pairs"]),
            "--pairwise-summary", str(fx["pairwise_summary"]),
            "--output-registry", str(out_reg),
            "--output-summary", str(out_summary),
        ])
    assert not out_reg.exists()

    # 2. Header-only (empty) prune decision CSV -> must raise ValueError.
    empty_prune = tmp_path / "empty_prune.csv"
    empty_prune.write_text("feature_id,recommended_status,reasons\n", encoding="utf-8")
    with pytest.raises(ValueError, match="empty_prune_decision_csv"):
        reg_builder.main([
            "--target", "pymoo",
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--strategy95-mapping", str(fx["mapping"]),
            "--ml106-best", str(fx["ml_best"]),
            "--overlap-pairs", str(fx["overlap_pairs"]),
            "--prune-decision", str(empty_prune),
            "--pairwise-summary", str(fx["pairwise_summary"]),
            "--output-registry", str(out_reg),
            "--output-summary", str(out_summary),
        ])

    # 3. Missing pairwise summary JSON -> must raise FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="missing_pairwise_summary_json"):
        reg_builder.main([
            "--target", "pymoo",
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--strategy95-mapping", str(fx["mapping"]),
            "--ml106-best", str(fx["ml_best"]),
            "--overlap-pairs", str(fx["overlap_pairs"]),
            "--prune-decision", str(fx["prune_decision"]),
            "--pairwise-summary", str(tmp_path / "does_not_exist_summary.json"),
            "--output-registry", str(out_reg),
            "--output-summary", str(out_summary),
        ])

    # 4. Empty or malformed pairwise summary JSON -> must raise ValueError.
    empty_pw = tmp_path / "empty_pairwise.json"
    empty_pw.write_text("   ", encoding="utf-8")
    with pytest.raises(ValueError, match="empty_pairwise_summary_json"):
        reg_builder.main([
            "--target", "pymoo",
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--strategy95-mapping", str(fx["mapping"]),
            "--ml106-best", str(fx["ml_best"]),
            "--overlap-pairs", str(fx["overlap_pairs"]),
            "--prune-decision", str(fx["prune_decision"]),
            "--pairwise-summary", str(empty_pw),
            "--output-registry", str(out_reg),
            "--output-summary", str(out_summary),
        ])

    malformed_pw = tmp_path / "malformed_pairwise.json"
    malformed_pw.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid_pairwise_summary_json"):
        reg_builder.main([
            "--target", "pymoo",
            "--window-start", "2022-01-01",
            "--window-end", "2025-08-05",
            "--strategy95-mapping", str(fx["mapping"]),
            "--ml106-best", str(fx["ml_best"]),
            "--overlap-pairs", str(fx["overlap_pairs"]),
            "--prune-decision", str(fx["prune_decision"]),
            "--pairwise-summary", str(malformed_pw),
            "--output-registry", str(out_reg),
            "--output-summary", str(out_summary),
        ])


def test_s3_v1_target_reproduces_committed_v1_byte_identically_and_s4_no_pymoo_double_prefix(tmp_path):
    """S3: --target v1 reproduces unified_feature_registry_v1.json byte-for-byte. S4: no _pymoo_pymoo_ filename."""
    v1_path = ROOT / "data" / "feature_registry" / "unified_feature_registry_v1.json"
    reg_builder = _load(TOOLS / "build_unified_feature_registry.py", "stockvision_test_reg_builder")

    rebuilt_v1 = tmp_path / "rebuilt_v1.json"
    rebuilt_v1_summary = tmp_path / "rebuilt_v1_summary.json"
    assert reg_builder.main([
        "--target", "v1",
        "--output-registry", str(rebuilt_v1),
        "--output-summary", str(rebuilt_v1_summary),
    ]) == 0
    assert hashlib.sha256(rebuilt_v1.read_bytes()).hexdigest() == hashlib.sha256(v1_path.read_bytes()).hexdigest()

    # S4: verify default pymoo similarity CSV filenames do not repeat _pymoo_pymoo_.
    sim_src = (TOOLS / "build_formal137_similarity_contract.py").read_text(encoding="utf-8")
    assert '"pymoo_v1"' not in sim_src
    assert 'csv_suffix = suffix[len("pymoo_"):]' in sim_src


def test_fixture_pymoo_registry_and_similarity_pipeline_end_to_end(tmp_path):
    v1_path = ROOT / "data" / "feature_registry" / "unified_feature_registry_v1.json"
    v1_sha_before = hashlib.sha256(v1_path.read_bytes()).hexdigest()

    fx = _build_fixture_t0_inputs(tmp_path)
    reg_builder = _load(TOOLS / "build_unified_feature_registry.py", "stockvision_test_reg_builder")
    sim_builder = _load(TOOLS / "build_formal137_similarity_contract.py", "stockvision_test_sim_builder")

    out_reg = tmp_path / "data" / "feature_registry" / "unified_feature_registry_pymoo_v1.json"
    out_summary = tmp_path / "output" / "unified_feature_registry_pymoo_v1_summary.json"
    assert reg_builder.main([
        "--target", "pymoo",
        "--window-start", "2022-01-01",
        "--window-end", "2025-08-05",
        "--strategy95-mapping", str(fx["mapping"]),
        "--ml106-best", str(fx["ml_best"]),
        "--overlap-pairs", str(fx["overlap_pairs"]),
        "--prune-decision", str(fx["prune_decision"]),
        "--pairwise-summary", str(fx["pairwise_summary"]),
        "--output-registry", str(out_reg),
        "--output-summary", str(out_summary),
    ]) == 0

    reg = json.loads(out_reg.read_text(encoding="utf-8"))
    assert reg["schema_version"] == "stockvision-unified-feature-registry-pymoo-v1"
    assert reg["policy"]["consumer_scope"] == "pymoo_alpha_mining_only"
    assert reg["policy"]["triage_window"] == {"start": "2022-01-01", "end": "2025-08-05"}
    assert reg["summary"]["formal_candidate_count"] == 4
    assert reg["summary"]["core_prior_count"] == 3
    assert reg["summary"]["evidence_watch_count"] == 1
    assert reg["summary"]["drop_research_candidate_count"] == 1
    assert reg["policy"]["formal_pool"] == "4 = 3 core_prior + 1 evidence_watch"
    # F1 provenance: finlab701 fallback to v1 baseline is explicitly flagged in source_files.
    assert reg["source_files"]["finlab701_audits_provenance"] == "reused_v1_baseline_non_eligible_lineage"
    assert reg["source_files"]["finlab701_triage_provenance"] == "reused_v1_baseline_non_eligible_lineage"

    out_sim_json = tmp_path / "data" / "feature_registry" / "formal137_similarity_contract_pymoo_v1.json"
    out_sim_csv = tmp_path / "output" / "formal137_feature_similarity_contract_pymoo_20220101_20250805.csv"
    out_pairs_csv = tmp_path / "output" / "formal137_pairwise_similarity_long_pymoo_20220101_20250805.csv"
    assert sim_builder.main([
        "--target", "pymoo",
        "--window-start", "2022-01-01",
        "--window-end", "2025-08-05",
        "--registry", str(out_reg),
        "--pairwise", str(fx["pairwise_long"]),
        "--backtest", str(fx["backtest_report"]),
        "--output-json", str(out_sim_json),
        "--output-csv", str(out_sim_csv),
        "--output-pairs-csv", str(out_pairs_csv),
    ]) == 0

    sim = json.loads(out_sim_json.read_text(encoding="utf-8"))
    assert sim["schema_version"] == "stockvision-formal137-similarity-contract-pymoo-v1"
    assert sim["counts"]["formal_features"] == 4
    assert sim["counts"]["pair_rows"] == 6
    assert sim["counts"]["similarity_refresh_required"] == 0
    assert out_pairs_csv.exists()

    # v1 must remain byte-identical.
    assert hashlib.sha256(v1_path.read_bytes()).hexdigest() == v1_sha_before


def test_runtime_consumers_follow_monthly_mining_config_feature_pool_contract(tmp_path, monkeypatch):
    import strategy_mining_job_main as job

    miner = _load(TOOLS / "finlab_alpha_miner_bakeoff.py", "stockvision_test_miner_wiring")
    window_helper = _load(TOOLS / "feature_triage_window.py", "stockvision_test_window_wiring")

    # Build a self-contained fixture repo root under tmp_path.
    pymoo_reg = tmp_path / "data" / "feature_registry" / "unified_feature_registry_pymoo_v1.json"
    pymoo_sim = tmp_path / "data" / "feature_registry" / "formal137_similarity_contract_pymoo_v1.json"
    pymoo_pairs = tmp_path / "output" / "feature_universe_triage" / "formal137_pairwise_similarity_long_pymoo_20220101_20250805.csv"
    pymoo_reg.parent.mkdir(parents=True, exist_ok=True)
    pymoo_pairs.parent.mkdir(parents=True, exist_ok=True)
    pymoo_reg.write_text(json.dumps({
        "schema_version": "stockvision-unified-feature-registry-pymoo-v1",
        "summary": {
            "eligible_counts": {"eligible_for_alpha_mining": 133},
            "core_prior_count": 65,
            "evidence_watch_count": 68,
            "selector_role_counts": {"core_prior": 65, "evidence_watch": 68},
        },
        "features": [],
    }), encoding="utf-8")
    pymoo_sim.write_text(json.dumps({"schema_version": "stockvision-formal137-similarity-contract-pymoo-v1"}), encoding="utf-8")
    pymoo_pairs.write_text("feature_a,feature_b,rank_corr,abs_rank_corr\n", encoding="utf-8")

    cfg = json.loads((ROOT / "data" / "feature_registry" / "pymoo_monthly_mining_config_v1.json").read_text(encoding="utf-8"))
    cfg["feature_pool_contract"]["registry"] = "data/feature_registry/unified_feature_registry_pymoo_v1.json"
    cfg["feature_pool_contract"]["similarity_contract"] = "data/feature_registry/formal137_similarity_contract_pymoo_v1.json"
    cfg["feature_pool_contract"]["similarity_pairs"] = "output/feature_universe_triage/formal137_pairwise_similarity_long_pymoo_20220101_20250805.csv"
    cfg["research_protocol"]["feature_triage_window"] = {"start": "2022-01-01", "end": "2025-08-05"}
    cfg_path = tmp_path / "data" / "feature_registry" / "pymoo_monthly_mining_config_v1.json"
    cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

    # 1. feature_triage_window helper resolves all three paths against root.
    resolved = window_helper.resolve_mining_feature_pool_paths(cfg_path, root=tmp_path)
    assert resolved == {
        "registry": pymoo_reg,
        "similarity_contract": pymoo_sim,
        "similarity_pairs": pymoo_pairs,
    }

    # 2. strategy_mining_job_main resolves config paths for _build_args, _assert_runtime_files, and _insert_run.
    monkeypatch.setattr(job, "ROOT", tmp_path)
    monkeypatch.setattr(job, "MONTHLY_CONFIG", cfg_path)
    monkeypatch.setattr(job, "_load_previous_completed_telemetry", lambda: None)
    monkeypatch.setattr(miner, "ROOT", tmp_path)
    built = job._build_args(miner, run_date="2027-02-06", output_dir=tmp_path / "run_out")
    assert Path(built.feature_registry) == pymoo_reg
    assert Path(built.similarity_contract) == pymoo_sim
    assert Path(built.similarity_pairs) == pymoo_pairs

    # _assert_runtime_files fails closed when configured pymoo pairs CSV is missing.
    pymoo_pairs.unlink()
    with pytest.raises(RuntimeError, match="strategy_mining_runtime_files_missing"):
        job._assert_runtime_files()
    pymoo_pairs.write_text("feature_a,feature_b,rank_corr,abs_rank_corr\n", encoding="utf-8")

    # _insert_run writes the pymoo registry schema_version and counts from registry.summary (not v1 promotion contract).
    executed: list[list[Any]] = []
    monkeypatch.setattr(job, "_existing_run_row", lambda run_id: (None, None))
    monkeypatch.setattr(job._d1_writer, "execute", lambda sql, params, **kw: executed.append(params))
    job._insert_run("run-pymoo-fixture", "2027-02-06", "monthly", built)
    assert len(executed) == 1
    params = executed[0]
    assert params[4] == "stockvision-unified-feature-registry-pymoo-v1"
    assert params[5] == 133
    assert params[6] == 65
    assert params[7] == 68

    # 3. finlab_alpha_miner_bakeoff._apply_monthly_mining_config resolves defaults and respects explicit CLI overrides.
    default_args = argparse.Namespace(
        monthly_mining_config=str(cfg_path),
        disable_monthly_mining_config=False,
        feature_registry=str(miner.UNIFIED_FEATURE_REGISTRY_PATH),
        similarity_contract=str(miner.FORMAL137_SIMILARITY_CONTRACT_PATH),
        similarity_pairs=str(miner.FORMAL137_PAIRWISE_SIMILARITY_PATH),
        **miner.MONTHLY_CONFIGURABLE_DEFAULTS,
    )
    miner._apply_monthly_mining_config(default_args)
    assert Path(default_args.feature_registry) == pymoo_reg
    assert Path(default_args.similarity_contract) == pymoo_sim
    assert Path(default_args.similarity_pairs) == pymoo_pairs

    explicit_reg = tmp_path / "custom_reg.json"
    override_args = argparse.Namespace(
        monthly_mining_config=str(cfg_path),
        disable_monthly_mining_config=False,
        feature_registry=str(explicit_reg),
        similarity_contract=str(miner.FORMAL137_SIMILARITY_CONTRACT_PATH),
        similarity_pairs=str(miner.FORMAL137_PAIRWISE_SIMILARITY_PATH),
        **miner.MONTHLY_CONFIGURABLE_DEFAULTS,
    )
    miner._apply_monthly_mining_config(override_args)
    assert Path(override_args.feature_registry) == explicit_reg

    # 4. modal_strategy_mining_app resolves relative similarity_pairs path and rejects path traversal.
    modal_src = (ROOT / "ml-service" / "modal_strategy_mining_app.py").read_text(encoding="utf-8")
    assert "_resolve_similarity_pairs_relpath" in modal_src
    assert "remote_path=SIMILARITY_PAIRS_REMOTE" in modal_src
    # Execute just the helper via AST/exec without requiring modal daemon.
    ns: dict[str, Any] = {"json": json, "Path": Path, "PurePosixPath": __import__("pathlib").PurePosixPath}
    ns["DEFAULT_SIMILARITY_PAIRS_REL"] = "output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv"
    ns["MONTHLY_MINING_CONFIG"] = cfg_path
    import ast
    tree = ast.parse(modal_src)
    fn_node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_resolve_similarity_pairs_relpath")
    exec(compile(ast.Module(body=[fn_node], type_ignores=[]), "<modal>", "exec"), ns)
    assert ns["_resolve_similarity_pairs_relpath"](cfg_path) == (
        "output/feature_universe_triage/formal137_pairwise_similarity_long_pymoo_20220101_20250805.csv"
    )
    bad_cfg = tmp_path / "bad_cfg.json"
    bad_cfg.write_text(json.dumps({"feature_pool_contract": {"similarity_pairs": "../secret.csv"}}), encoding="utf-8")
    with pytest.raises(ValueError, match="invalid_similarity_pairs_relpath"):
        ns["_resolve_similarity_pairs_relpath"](bad_cfg)


def _build_synthetic_26_active_d1_export(path: Path, feature_ids: list[str]) -> list[str]:
    """Build a synthetic wrangler D1 JSON export of 26 active strategies (each resolving >= 1 factor)."""
    assert len(feature_ids) >= 26
    rows: list[dict[str, Any]] = []
    active_ids: list[str] = []
    for idx in range(26):
        sid = f"active_prod_strategy_{idx + 1:02d}"
        fid = feature_ids[idx]
        active_ids.append(sid)
        rows.append({
            "strategy_id": sid,
            "status": "active",
            "thresholds_json": json.dumps({
                "minPrice": 10,
                "featureRefs": {
                    "weightedScore": {
                        "min": 0.55,
                        "terms": [
                            {"featureRef": fid, "signal": f"factorSignals.{fid}", "weight": 1.0},
                        ],
                    }
                },
            }),
        })
    path.write_text(json.dumps([{"results": rows, "success": True}], indent=2), encoding="utf-8")
    return active_ids


def test_t14_audit_clean_windows_diff_table_and_0081_active_drop_guard(tmp_path):
    audit_mod = _load(TOOLS / "audit_pymoo_triage_registry.py", "stockvision_test_audit_pymoo")
    v1_path = ROOT / "data" / "feature_registry" / "unified_feature_registry_v1.json"
    v1_reg = json.loads(v1_path.read_text(encoding="utf-8"))

    eligible_pool = [
        row["feature_id"]
        for row in v1_reg["features"]
        if row.get("selector_role") == "core_prior"
        and row.get("origin_pool") in {"strategy95", "ml106"}
    ]
    # Build a synthetic 26-active-strategy D1 export (simulating M1-c's prod export).
    active_26_path = tmp_path / "active_26_d1_export.json"
    active_26_ids = _build_synthetic_26_active_d1_export(active_26_path, eligible_pool[:26])
    strategy_26_factor = eligible_pool[25]

    collected = audit_mod.collect_active_and_0081_audit_inputs(
        active_spec_paths=[active_26_path],
        known_feature_ids={row["feature_id"] for row in v1_reg["features"]},
    )
    refs = collected["refs_by_strategy"]
    assert audit_mod.STRATEGY_0081_ID in refs
    assert {"KLOW2", "advance_ratio", "CNTD_20", "KSFT"} <= refs[audit_mod.STRATEGY_0081_ID]
    assert len(collected["observed_active_ids"]) == 26

    all_active_fids = {fid for fids in refs.values() for fid in fids}
    safe_target = next(
        row["feature_id"]
        for row in v1_reg["features"]
        if row.get("selector_role") == "core_prior"
        and row.get("origin_pool") in {"strategy95", "ml106"}
        and row["feature_id"] not in all_active_fids
    )

    pymoo_clean = json.loads(json.dumps(v1_reg))
    pymoo_clean["schema_version"] = "stockvision-unified-feature-registry-pymoo-v1"
    for row in pymoo_clean["features"]:
        if row["feature_id"] == safe_target:
            row["selector_role"] = "evidence_watch"
            row["recommended_status"] = "watch_not_selector"
            row["alpha_mining_prior_weight"] = 0.35

    pymoo_clean_path = tmp_path / "unified_feature_registry_pymoo_v1.json"
    pymoo_clean_path.write_text(json.dumps(pymoo_clean), encoding="utf-8")

    # Fixture T0_windows.json covering both 1/2 and 2/6 runs (train_end ~ 2025-08).
    t0_windows_path = tmp_path / "T0_windows.json"
    t0_windows_path.write_text(json.dumps({
        "runs": [
            {"run_date": "2027-01-02", "train_end": "2025-08-05", "validation_start": "2025-09-12", "holdout_sessions": 39, "holdout_gate_ready": False},
            {"run_date": "2027-02-06", "train_end": "2025-08-19", "validation_start": "2025-09-25", "holdout_sessions": 63, "holdout_gate_ready": True},
        ]
    }), encoding="utf-8")

    cfg = json.loads((ROOT / "data" / "feature_registry" / "pymoo_monthly_mining_config_v1.json").read_text(encoding="utf-8"))
    cfg["research_protocol"]["feature_triage_window"] = {"start": "2022-01-01", "end": "2025-08-05"}
    clean_cfg_path = tmp_path / "clean_config.json"
    clean_cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

    # Clean audit with all 26 active strategies + expected_active_ids -> passed=True.
    report = audit_mod.run_audit(
        v1_registry_path=v1_path,
        new_registry_path=pymoo_clean_path,
        mining_config_path=clean_cfg_path,
        t0_windows_path=t0_windows_path,
        active_spec_paths=[active_26_path],
        expected_active_count=26,
        expected_active_ids=active_26_ids,
    )
    assert report["passed"] is True
    assert report["v1_ml_pin"]["passed"] is True
    assert report["triage_windows_check"]["all_clean"] is True
    assert report["triage_windows_check"]["window_count"] == 2
    assert report["active_and_0081_drop_guard"]["halt_for_claude_review"] is False
    assert report["active_and_0081_drop_guard"]["observed_active_strategy_count"] == 26
    assert report["active_and_0081_drop_guard"]["active_strategies_with_zero_factors"] == []
    assert report["active_and_0081_drop_guard"]["checked_0081_included"] is True
    assert [r["feature_id"] for r in report["diff"]["role_changed"]] == [safe_target]
    assert report["diff"]["transition_counts"] == {"core_prior->evidence_watch": 1}
    md = audit_mod.render_diff_markdown(report)
    assert safe_target in md and "core_prior" in md and "evidence_watch" in md

    # Mutation check 1: contaminated window (end > train_end) MUST fail _feature_triage_check.
    cfg["research_protocol"]["feature_triage_window"] = {"start": "2023-01-01", "end": "2026-06-15"}
    dirty_cfg_path = tmp_path / "dirty_config.json"
    dirty_cfg_path.write_text(json.dumps(cfg), encoding="utf-8")
    dirty_report = audit_mod.run_audit(
        v1_registry_path=v1_path,
        new_registry_path=pymoo_clean_path,
        mining_config_path=dirty_cfg_path,
        t0_windows_path=t0_windows_path,
        active_spec_paths=[active_26_path],
        expected_active_count=26,
    )
    assert dirty_report["passed"] is False
    assert dirty_report["triage_windows_check"]["all_clean"] is False
    assert all(r["status"] == "contaminated_promotion_blocked" for r in dirty_report["triage_windows_check"]["results"])

    # Mutation check 2: dropping a 0081 factor (KLOW2) MUST trigger halt_for_claude_review=True.
    pymoo_drop_0081 = json.loads(json.dumps(pymoo_clean))
    for row in pymoo_drop_0081["features"]:
        if row["feature_id"] == "KLOW2":
            row["selector_role"] = "drop_research_candidate"
            row["active_pool_status"] = "drop_research_candidate"
            row["eligible_for_alpha_mining"] = False
    drop_0081_path = tmp_path / "drop_0081_reg.json"
    drop_0081_path.write_text(json.dumps(pymoo_drop_0081), encoding="utf-8")
    drop_report = audit_mod.run_audit(
        v1_registry_path=v1_path,
        new_registry_path=drop_0081_path,
        mining_config_path=clean_cfg_path,
        t0_windows_path=t0_windows_path,
        active_spec_paths=[active_26_path],
        expected_active_count=26,
    )
    assert drop_report["passed"] is False
    assert drop_report["active_and_0081_drop_guard"]["halt_for_claude_review"] is True
    offenders = drop_report["active_and_0081_drop_guard"]["dropped_active_or_0081_factors"]
    assert any(o["strategy_id"] == audit_mod.STRATEGY_0081_ID and o["feature_id"] == "KLOW2" for o in offenders)

    # Mutation check 3 (F2): dropping the 26th active strategy's factor (absent from June's 12) MUST halt.
    pymoo_drop_26 = json.loads(json.dumps(pymoo_clean))
    for row in pymoo_drop_26["features"]:
        if row["feature_id"] == strategy_26_factor:
            row["selector_role"] = "drop_research_candidate"
            row["active_pool_status"] = "drop_research_candidate"
            row["eligible_for_alpha_mining"] = False
    drop_26_path = tmp_path / "drop_26_reg.json"
    drop_26_path.write_text(json.dumps(pymoo_drop_26), encoding="utf-8")
    drop_26_report = audit_mod.run_audit(
        v1_registry_path=v1_path,
        new_registry_path=drop_26_path,
        mining_config_path=clean_cfg_path,
        t0_windows_path=t0_windows_path,
        active_spec_paths=[active_26_path],
        expected_active_count=26,
    )
    assert drop_26_report["passed"] is False
    assert drop_26_report["active_and_0081_drop_guard"]["halt_for_claude_review"] is True
    assert any(
        o["strategy_id"] == "active_prod_strategy_26" and o["feature_id"] == strategy_26_factor
        for o in drop_26_report["active_and_0081_drop_guard"]["dropped_active_or_0081_factors"]
    )


def test_f2_and_s2_audit_drop_guard_fails_closed_on_missing_specs_undercoverage_zero_factors_and_missing_t0(tmp_path):
    """F2 + S2 regression tests: missing --active-specs raises; <26 active halts; 0-factor active halts; missing --t0-windows fails."""
    audit_mod = _load(TOOLS / "audit_pymoo_triage_registry.py", "stockvision_test_audit_pymoo")
    v1_path = ROOT / "data" / "feature_registry" / "unified_feature_registry_v1.json"
    v1_reg = json.loads(v1_path.read_text(encoding="utf-8"))

    pymoo_path = tmp_path / "pymoo_reg.json"
    pymoo_path.write_text(json.dumps(v1_reg), encoding="utf-8")

    t0_windows_path = tmp_path / "T0_windows.json"
    t0_windows_path.write_text(json.dumps({
        "runs": [
            {"run_date": "2027-01-02", "train_end": "2025-08-05", "validation_start": "2025-09-12"},
        ]
    }), encoding="utf-8")

    cfg = json.loads((ROOT / "data" / "feature_registry" / "pymoo_monthly_mining_config_v1.json").read_text(encoding="utf-8"))
    cfg["research_protocol"]["feature_triage_window"] = {"start": "2022-01-01", "end": "2025-08-05"}
    clean_cfg_path = tmp_path / "clean_config.json"
    clean_cfg_path.write_text(json.dumps(cfg), encoding="utf-8")

    # 1. Non-existent --active-specs MUST raise FileNotFoundError (never silently skip).
    with pytest.raises(FileNotFoundError, match="active_spec_path_not_found"):
        audit_mod.main([
            "--new-registry", str(pymoo_path),
            "--mining-config", str(clean_cfg_path),
            "--t0-windows", str(t0_windows_path),
            "--active-specs", str(tmp_path / "nonexistent_active_specs.json"),
            "--expected-active-count", "26",
        ])

    # 2. Missing --expected-active-count / --expected-active-ids MUST fail closed.
    with pytest.raises(SystemExit) as exc_missing_expected:
        audit_mod.main([
            "--new-registry", str(pymoo_path),
            "--mining-config", str(clean_cfg_path),
            "--t0-windows", str(t0_windows_path),
        ])
    assert exc_missing_expected.value.code != 0

    with pytest.raises(ValueError, match="expected_active_count_or_ids_required"):
        audit_mod.run_audit(
            v1_registry_path=v1_path,
            new_registry_path=pymoo_path,
            mining_config_path=clean_cfg_path,
            t0_windows_path=t0_windows_path,
            active_spec_paths=[ROOT / "data" / "strategy_specs" / "smrc_vwap_reclaim_v1_active.json"],
        )

    # 3. S2: missing --t0-windows MUST fail closed (CLI exits non-zero; API raises ValueError).
    with pytest.raises(SystemExit) as exc_missing_t0:
        audit_mod.main([
            "--new-registry", str(pymoo_path),
            "--mining-config", str(clean_cfg_path),
            "--expected-active-count", "26",
        ])
    assert exc_missing_t0.value.code != 0

    with pytest.raises(ValueError, match="t0_windows_path_required"):
        audit_mod.run_audit(
            v1_registry_path=v1_path,
            new_registry_path=pymoo_path,
            mining_config_path=clean_cfg_path,
            t0_windows_path=None,  # type: ignore[arg-type]
            active_spec_paths=[ROOT / "data" / "strategy_specs" / "smrc_vwap_reclaim_v1_active.json"],
            expected_active_count=1,
        )

    # 4. Default June specs (12 active, including 5 stock_tech_s* with 0 resolved registry factors) vs expected 26 -> MUST halt!
    rc = audit_mod.main([
        "--new-registry", str(pymoo_path),
        "--mining-config", str(clean_cfg_path),
        "--t0-windows", str(t0_windows_path),
        "--expected-active-count", "26",
        "--output-json", str(tmp_path / "june_under_audit.json"),
    ])
    assert rc == 1
    june_report = json.loads((tmp_path / "june_under_audit.json").read_text(encoding="utf-8"))
    assert june_report["passed"] is False
    guard = june_report["active_and_0081_drop_guard"]
    assert guard["halt_for_claude_review"] is True
    assert guard["observed_active_strategy_count"] == 12
    assert guard["expected_active_strategy_count"] == 26
    assert "active_strategy_coverage_mismatch" in guard["halt_reasons"]
    assert "active_strategies_with_zero_factors" in guard["halt_reasons"]
    assert "stock_tech_s01_55d_trend_volume_breakout_v1" in guard["active_strategies_with_zero_factors"]

    # 5. Even when count matches (e.g. 2 == 2), an active strategy resolving 0 factors MUST be listed and halt!
    zero_factor_specs = tmp_path / "two_specs_one_zero.json"
    zero_factor_specs.write_text(json.dumps([
        {
            "id": "active_with_factor",
            "status": "active",
            "thresholds": {"minCloseAboveMa20Pct": 0.01},
        },
        {
            "id": "active_zero_factor_unmapped",
            "status": "active",
            "thresholds": {
                "minPrice": 10,
                "dsl": {"all": [{"signal": "technicalIndicators.unknownCustomScore", "op": ">=", "value": 1}]},
            },
        },
    ]), encoding="utf-8")
    zero_report = audit_mod.run_audit(
        v1_registry_path=v1_path,
        new_registry_path=pymoo_path,
        mining_config_path=clean_cfg_path,
        t0_windows_path=t0_windows_path,
        active_spec_paths=[zero_factor_specs],
        expected_active_ids=["active_with_factor", "active_zero_factor_unmapped"],
    )
    assert zero_report["passed"] is False
    z_guard = zero_report["active_and_0081_drop_guard"]
    assert z_guard["halt_for_claude_review"] is True
    assert z_guard["active_strategies_with_zero_factors"] == ["active_zero_factor_unmapped"]
    assert z_guard["active_strategies_with_zero_factors_details"] == [
        {"strategy_id": "active_zero_factor_unmapped", "unmapped_signals": ["technicalIndicators.unknownCustomScore"]}
    ]
    assert z_guard["halt_reasons"] == ["active_strategies_with_zero_factors"]

    # 6. Expected active IDs file mismatch MUST list missing/unexpected IDs and halt.
    expected_ids_file = tmp_path / "expected_ids.json"
    expected_ids_file.write_text(json.dumps(["active_with_factor", "missing_prod_strategy_99"]), encoding="utf-8")
    one_good_spec = tmp_path / "one_good_spec.json"
    one_good_spec.write_text(json.dumps([
        {
            "id": "active_with_factor",
            "status": "active",
            "thresholds": {"minCloseAboveMa20Pct": 0.01},
        },
    ]), encoding="utf-8")
    rc_mismatch = audit_mod.main([
        "--new-registry", str(pymoo_path),
        "--mining-config", str(clean_cfg_path),
        "--t0-windows", str(t0_windows_path),
        "--active-specs", str(one_good_spec),
        "--expected-active-ids", str(expected_ids_file),
        "--output-json", str(tmp_path / "id_mismatch.json"),
    ])
    assert rc_mismatch == 1
    mismatch_report = json.loads((tmp_path / "id_mismatch.json").read_text(encoding="utf-8"))
    assert mismatch_report["active_and_0081_drop_guard"]["missing_expected_active_ids"] == ["missing_prod_strategy_99"]
    assert mismatch_report["active_and_0081_drop_guard"]["halt_for_claude_review"] is True
