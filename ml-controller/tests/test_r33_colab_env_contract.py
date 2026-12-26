"""#695 (#663-C1) CI contract gate: align `ml-service/modal_app.py` Image.from_id & env vars
with `scripts/r33_colab/env/` and `scripts/r33_colab/runner/runner.py`.

Placed under `ml-controller/tests/` so GitHub CI controller shards execute this contract
on every PR touching `ml-service/modal_app.py` or `scripts/r33_colab/**`.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.r33_colab.env import build_lock, probe  # noqa: E402
from scripts.r33_colab.runner.runner import _render_detached_launcher_script  # noqa: E402

MODAL_APP_PATH = ROOT / "ml-service" / "modal_app.py"
LOCK_DIR = build_lock.DEFAULT_LOCK_DIR
LOCK_FILE = build_lock.DEFAULT_LOCK_FILE
LOCK_SHA_FILE = build_lock.DEFAULT_LOCK_SHA256_FILE
LOCK_RECEIPT_FILE = build_lock.DEFAULT_LOCK_RECEIPT_FILE


def _extract_runner_launcher_static_env() -> dict[str, str]:
    """AST-extract static string env pairs from `runner._render_detached_launcher_script`."""
    launcher_src = _render_detached_launcher_script(
        remote_root="/content/r33_colab",
        run_key="contract-test-run",
        cohort_id="contract-test-cohort",
        run_mode="prod",
        producer_source_sha="0" * 40,
        max_vm_wall_s=3600,
        entrypoint=["/content/r33_colab/venv/bin/python", "-V"],
    )
    outer_tree = ast.parse(launcher_src)
    supervisor_code: str | None = None
    for node in ast.walk(outer_tree):
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "supervisor_code"
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            supervisor_code = node.value.value
            break
    assert supervisor_code is not None, "supervisor_code not found in detached launcher script"

    sup_tree = ast.parse(supervisor_code)
    static_env: dict[str, str] = {}
    found_update = False
    for node in ast.walk(sup_tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "update"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "clean_env"
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Dict)
        ):
            found_update = True
            for k_node, v_node in zip(node.args[0].keys, node.args[0].values):
                if (
                    isinstance(k_node, ast.Constant)
                    and isinstance(k_node.value, str)
                    and isinstance(v_node, ast.Constant)
                    and isinstance(v_node.value, str)
                ):
                    static_env[k_node.value] = v_node.value
    assert found_update, "clean_env.update({...}) not found in detached supervisor script"
    return static_env


def _make_minimal_probe_payload(lock_packages: dict[str, str]) -> dict:
    freeze = sorted(f"{k}=={v}" for k, v in lock_packages.items())
    return {
        "schema_version": "r33-colab-c1-env-probe-v1",
        "probed_at_utc": "2026-12-18T16:00:00Z",
        "session_name": "r33-c1-contract-probe",
        "python": {
            "version": "3.12.10",
            "major_minor": "3.12",
            "full": "3.12.10 (main)",
            "executable": "/content/r33_colab/venv/bin/python",
        },
        "torch": {
            "available": True,
            "version": "2.14.0+cu130",
            "cuda": "13.0",
            "cuda_available": True,
            "device_count": 1,
            "device_name": "NVIDIA L4",
        },
        "cudnn": {"version_int": 92400, "version": "9.24.0"},
        "gpu": {
            "available": True,
            "name": "NVIDIA L4",
            "vram_mb": 23034,
            "count": 1,
            "driver_version": "580.82.07",
            "uuid": "GPU-contract-test",
        },
        "host": {
            "vcpu": 12,
            "ram_mb": 54229,
            "platform": "Linux-x86_64",
            "machine": "x86_64",
            "boot_id": "boot-contract-test",
        },
        "env_vars": dict(build_lock.REQUIRED_MODAL_ENV_VARS),
        "pip_freeze": freeze,
        "pip_freeze_count": len(freeze),
    }


def test_modal_app_image_from_id_and_env_match_lock_receipt() -> None:
    """Test 1: `ml-service/modal_app.py` Image.from_id & .env({...}) == lock_receipt.json & REQUIRED_MODAL_ENV_VARS."""
    res = build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, MODAL_APP_PATH)
    assert res["ok"] is True

    modal_src = MODAL_APP_PATH.read_text(encoding="utf-8")
    modal_img_id, modal_expr = build_lock.extract_modal_app_image_from_id(modal_src)
    modal_env = build_lock.extract_modal_app_env(modal_src)
    receipt = json.loads(LOCK_RECEIPT_FILE.read_text(encoding="utf-8"))

    assert modal_img_id == receipt["image_id"]
    assert modal_expr == receipt["image_from_id_string"]
    assert modal_env == build_lock.REQUIRED_MODAL_ENV_VARS
    assert modal_env == receipt["required_env_vars"]


def test_runner_detached_launcher_env_matches_required_modal_env_vars() -> None:
    """Test 2: `runner.py` detached launcher env vars match `REQUIRED_MODAL_ENV_VARS` & `modal_app.py` exactly."""
    launcher_env = _extract_runner_launcher_static_env()
    modal_env = build_lock.extract_modal_app_env(MODAL_APP_PATH.read_text(encoding="utf-8"))
    assert launcher_env == build_lock.REQUIRED_MODAL_ENV_VARS
    assert launcher_env == modal_env


def test_mutated_modal_app_fails_closed(tmp_path: Path) -> None:
    """Test 3: Negative tests for modified value, deleted key, extra key, non-literal value, and mismatched image id."""
    base_src = MODAL_APP_PATH.read_text(encoding="utf-8")
    assert '"TORCH_FLOAT32_MATMUL_PRECISION": "high"' in base_src
    assert '"PYTHONHASHSEED": "42",' in base_src
    assert 'im-Nc0Ddhj9NuFkAkm3yiDpMa' in base_src

    # (a) Modified env value -> LockError
    mod_val = tmp_path / "modal_app_val.py"
    mod_val.write_text(
        base_src.replace(
            '"TORCH_FLOAT32_MATMUL_PRECISION": "high"',
            '"TORCH_FLOAT32_MATMUL_PRECISION": "highest"',
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_env_vars_mismatch"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_val)

    # (b) Deleted env key -> LockError
    mod_del = tmp_path / "modal_app_del.py"
    mod_del.write_text(
        base_src.replace('        "PYTHONHASHSEED": "42",\n', "", 1),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_env_vars_mismatch"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_del)

    # (c) Extra env key -> LockError
    mod_add = tmp_path / "modal_app_add.py"
    mod_add.write_text(
        base_src.replace(
            '        "PYTHONHASHSEED": "42",\n',
            '        "PYTHONHASHSEED": "42",\n        "EXTRA_KEY": "1",\n',
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_env_vars_mismatch"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_add)

    # (d) Non-literal env value -> LockError
    mod_nonlit = tmp_path / "modal_app_nonlit.py"
    mod_nonlit.write_text(
        base_src.replace(
            '        "PYTHONHASHSEED": "42",\n',
            '        "PYTHONHASHSEED": "42",\n        "FOO": VAR,\n',
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_app_env_non_literal_value"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_nonlit)

    # (e) Mismatched Image.from_id (both arbitrary and previous #694 base id) -> LockError
    for bad_id in ("im-MUTATED99999999999999", "im-TzzLE4tqxokGP5VGtiiDC8"):
        mod_img = tmp_path / f"modal_app_img_{bad_id}.py"
        mod_img.write_text(
            base_src.replace("im-Nc0Ddhj9NuFkAkm3yiDpMa", bad_id, 1),
            encoding="utf-8",
        )
        with pytest.raises(build_lock.LockError, match="modal_image_id_mismatch"):
            build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_img)

    # (f) #779 N1: Extra .env() chained on `image = (dependency_image ...)` -> LockError
    image_tail = '    .add_local_dir(str(_LOCAL_APP_DIR), remote_path="/root/app")  # must be last\n)'
    assert image_tail in base_src
    mod_image_chain_env = tmp_path / "modal_app_image_chain_env.py"
    mod_image_chain_env.write_text(
        base_src.replace(
            image_tail,
            '    .add_local_dir(str(_LOCAL_APP_DIR), remote_path="/root/app")  # must be last\n'
            '    .env({"OMP_NUM_THREADS": "1"})\n'
            ')',
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.extract_modal_app_env(mod_image_chain_env.read_text(encoding="utf-8"))
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_image_chain_env)

    # (g) #779 N1: Smuggling extra key or mutating whitelisted `tabpack_image` .env() -> LockError
    tabpack_env_line = "    .env({'STOCKVISION_TABPACK_ROOT': '/opt/tabpack'})"
    assert tabpack_env_line in base_src
    mod_tabpack_extra = tmp_path / "modal_app_tabpack_extra.py"
    mod_tabpack_extra.write_text(
        base_src.replace(
            tabpack_env_line,
            "    .env({'STOCKVISION_TABPACK_ROOT': '/opt/tabpack', 'OMP_NUM_THREADS': '1'})",
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_app_whitelisted_env_mismatch"):
        build_lock.extract_modal_app_env(mod_tabpack_extra.read_text(encoding="utf-8"))
    with pytest.raises(build_lock.LockError, match="modal_app_whitelisted_env_mismatch"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_tabpack_extra)

    mod_tabpack_dup = tmp_path / "modal_app_tabpack_dup.py"
    mod_tabpack_dup.write_text(
        base_src.replace(
            tabpack_env_line,
            tabpack_env_line + "\n    .env({'OMP_NUM_THREADS': '1'})",
            1,
        ),
        encoding="utf-8",
    )
    with pytest.raises(build_lock.LockError, match="modal_app_duplicate_whitelisted_env_call|modal_app_whitelisted_env_mismatch"):
        build_lock.extract_modal_app_env(mod_tabpack_dup.read_text(encoding="utf-8"))
    with pytest.raises(build_lock.LockError, match="modal_app_duplicate_whitelisted_env_call|modal_app_whitelisted_env_mismatch"):
        build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, mod_tabpack_dup)


def test_probe_rejects_mutated_modal_app_env(tmp_path: Path) -> None:
    """Test 4: `probe.run_probe_and_validate(..., modal_app_path=mutated)` returns ok=False with modal_env_vars_mismatch."""
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    good_probe = _make_minimal_probe_payload(lock_pkgs)
    base_src = MODAL_APP_PATH.read_text(encoding="utf-8")

    # Baseline passes
    ok_res = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=good_probe,
        lock_receipt_path=LOCK_RECEIPT_FILE,
        lock_sha256_path=LOCK_SHA_FILE,
        modal_app_path=MODAL_APP_PATH,
        require_gpu=True,
        require_env_vars=True,
    )
    assert ok_res.ok is True

    image_tail = '    .add_local_dir(str(_LOCAL_APP_DIR), remote_path="/root/app")  # must be last\n)'
    tabpack_env_line = "    .env({'STOCKVISION_TABPACK_ROOT': '/opt/tabpack'})"
    assert image_tail in base_src
    assert tabpack_env_line in base_src

    mutations = {
        "modified_value": base_src.replace(
            '"TORCH_FLOAT32_MATMUL_PRECISION": "high"',
            '"TORCH_FLOAT32_MATMUL_PRECISION": "highest"',
            1,
        ),
        "deleted_key": base_src.replace('        "PYTHONHASHSEED": "42",\n', "", 1),
        "extra_key": base_src.replace(
            '        "PYTHONHASHSEED": "42",\n',
            '        "PYTHONHASHSEED": "42",\n        "EXTRA_KEY": "1",\n',
            1,
        ),
        "image_chain_extra_env": base_src.replace(
            image_tail,
            '    .add_local_dir(str(_LOCAL_APP_DIR), remote_path="/root/app")  # must be last\n'
            '    .env({"OMP_NUM_THREADS": "1"})\n'
            ')',
            1,
        ),
        "tabpack_extra_key": base_src.replace(
            tabpack_env_line,
            "    .env({'STOCKVISION_TABPACK_ROOT': '/opt/tabpack', 'OMP_NUM_THREADS': '1'})",
            1,
        ),
    }

    for name, mutated_src in mutations.items():
        mutated_path = tmp_path / f"modal_app_{name}.py"
        mutated_path.write_text(mutated_src, encoding="utf-8")
        # Both with and without lock_receipt_path must fail closed with modal_env_vars_mismatch
        for receipt_path in (LOCK_RECEIPT_FILE, None):
            res = probe.run_probe_and_validate(
                lock_path=LOCK_FILE,
                probe_data=good_probe,
                lock_receipt_path=receipt_path,
                modal_app_path=mutated_path,
                require_gpu=True,
                require_env_vars=True,
            )
            assert res.ok is False, f"{name} (receipt={receipt_path}) unexpectedly passed"
            assert any("modal_env_vars_mismatch" in e for e in res.errors), (
                f"{name}: expected modal_env_vars_mismatch in {res.errors}"
            )


def test_probe_rejects_mismatched_lock_receipt_env_against_live_modal_app(tmp_path: Path) -> None:
    """Test 5 (#728 r2 N2): mutated `lock_receipt.json` `required_env_vars` fails closed in probe path."""
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    good_probe = _make_minimal_probe_payload(lock_pkgs)
    base_receipt = json.loads(LOCK_RECEIPT_FILE.read_text(encoding="utf-8"))

    bad_receipt = dict(base_receipt)
    bad_receipt["required_env_vars"] = {
        **build_lock.REQUIRED_MODAL_ENV_VARS,
        "OMP_NUM_THREADS": "1",
    }
    bad_receipt_path = tmp_path / "lock_receipt_bad_env.json"
    bad_receipt_path.write_text(json.dumps(bad_receipt), encoding="utf-8")

    res = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=good_probe,
        lock_receipt_path=bad_receipt_path,
        lock_sha256_path=LOCK_SHA_FILE,
        modal_app_path=MODAL_APP_PATH,
        require_gpu=True,
        require_env_vars=True,
    )
    assert res.ok is False
    assert any("modal_env_vars_mismatch" in e and "lock_receipt=" in e for e in res.errors)
