"""Unit tests for M7 Artifact Format Gate (`artifact_gate.py`).

Tests run with ZERO `torch` import and ZERO pickle execution:
- Forbidden extensions (`.joblib`, `.pkl`, `.pickle`, `.ckpt`, `.bin`) rejected.
- `.npz` object dtype rejected; pure numeric / `<U` accepted.
- `.pt` static `pickletools` scanner accepts PyTorch tensor whitelist (proto 2 & proto 4)
  and rejects `os.system`, `posix.system`, `builtins.eval`, `INST`, `EXT1`, non-zip `.pt`.
- NF `.zip` accepts (a) pickle-free `weights.safetensors` + `.json` and (b) transitional
  0-global `.pkl` + torch/`neuralforecast.losses.pytorch.*` `.ckpt`, rejecting poisoned `.pkl`/`.ckpt`.
"""
from __future__ import annotations

import ast
import collections
import importlib.util
import io
import json
import pickle
import zipfile
from pathlib import Path

import numpy as np
import pytest

from scripts.r33_colab.verify_publish import artifact_gate as artifact_gate_mod
from scripts.r33_colab.verify_publish.artifact_gate import (
    _TORCH_EXACT_SAFE_GLOBALS,
    is_allowed_torch_global,
    scan_pickle_globals,
    validate_artifact_extension,
    validate_artifact_file,
    validate_nf_zip_archive,
    validate_pt_archive,
)
from scripts.r33_colab.verify_publish.common import VerificationError, validate_outbox_upload_scope

from .conftest import (
    make_valid_extratrees_npz_bytes,
    make_valid_lgbm_txt_bytes,
    make_valid_nf_zip_safetensors_bytes,
    make_valid_nf_zip_transitional_bytes,
    make_valid_pt_bytes,
)


@pytest.mark.parametrize(
    "rel_path",
    [
        "walk_forward/w0/hmm_detector.joblib",
        "walk_forward/oof_cohorts/c1/hmm_detector.joblib",
        "models/candidates/v1/LightGBM.joblib",
        "models/candidates/v1/ExtraTrees.JOBLIB",
        "models/candidates/v1/model.pkl",
        "models/candidates/v1/model.pickle",
        "models/candidates/v1/model.ckpt",
        "models/candidates/v1/model.bin",
    ],
)
def test_m7_explicitly_rejects_forbidden_extensions(rel_path: str):
    with pytest.raises(VerificationError) as exc_info:
        validate_artifact_extension(rel_path)
    assert exc_info.value.code == "artifact_forbidden_extension"


def test_m7_valid_artifacts_pass_file_gate_and_scope_gate(tmp_path: Path):
    outbox = tmp_path / "outbox"
    prefix = "models/candidates/v-2026-12-04"
    files = {
        f"{prefix}/LightGBM.txt": make_valid_lgbm_txt_bytes("LightGBM", "v1"),
        f"{prefix}/ExtraTrees.npz": make_valid_extratrees_npz_bytes("ExtraTrees", "v1"),
        f"{prefix}/TabM_proto2.pt": make_valid_pt_bytes(protocol=2),
        f"{prefix}/TabM_proto4.pt": make_valid_pt_bytes(protocol=4),
        f"{prefix}/PatchTST_safetensors.zip": make_valid_nf_zip_safetensors_bytes("PatchTST", "v1"),
        f"{prefix}/iTransformer_transitional.zip": make_valid_nf_zip_transitional_bytes("iTransformer"),
        f"{prefix}/meta.json": json.dumps({"ok": True}).encode("utf-8"),
    }
    for rel, raw in files.items():
        path = outbox / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        validate_artifact_file(path, rel)

    validate_outbox_upload_scope(
        files.keys(),
        allowed_prefixes=[prefix],
        referenced_paths=files.keys(),
        outbox_dir=outbox,
    )


def test_m7_pt_rejects_poisoned_globals_across_protocols():
    for proto, bad_global in [
        (2, ("os", "system")),
        (2, ("builtins", "eval")),
        (4, ("posix", "system")),
        (4, ("subprocess", "Popen")),
        (4, ("builtins", "__import__")),
    ]:
        bad_pt = make_valid_pt_bytes(protocol=proto, extra_globals=(bad_global,))
        with pytest.raises(VerificationError) as exc_info:
            validate_pt_archive(bad_pt, label=f"poison_{proto}.pt")
        assert exc_info.value.code == "artifact_pt_forbidden_pickle_global"
        assert f"{bad_global[0]}.{bad_global[1]}" in exc_info.value.details["forbidden_globals"]


def test_m7_pt_rejects_inst_ext_nonzip_and_missing_data_pkl():
    # Non-zip .pt (raw pickle stream) -> rejected!
    with pytest.raises(VerificationError) as exc_nonzip:
        validate_pt_archive(pickle.dumps({"w": [1, 2, 3]}, protocol=2), label="raw.pt")
    assert exc_nonzip.value.code == "artifact_pt_not_zip_archive"

    # Missing data.pkl -> rejected!
    buf_missing = io.BytesIO()
    with zipfile.ZipFile(buf_missing, "w") as zf:
        zf.writestr("archive/version", b"3\n")
    with pytest.raises(VerificationError) as exc_missing:
        validate_pt_archive(buf_missing.getvalue(), label="nodata.pt")
    assert exc_missing.value.code == "artifact_pt_missing_data_pkl"

    # Protocol 0 INST opcode invoking os.system -> rejected!
    inst_pkl = b"(S'id'\nios\nsystem\n."
    buf_inst = io.BytesIO()
    with zipfile.ZipFile(buf_inst, "w") as zf:
        zf.writestr("archive/data.pkl", inst_pkl)
    with pytest.raises(VerificationError) as exc_inst:
        validate_pt_archive(buf_inst.getvalue(), label="inst.pt")
    assert exc_inst.value.code == "artifact_pt_forbidden_pickle_global"

    # EXT1 opcode -> rejected!
    ext_pkl = b"\x80\x02\x82\x01."
    with pytest.raises(VerificationError) as exc_ext:
        scan_pickle_globals(ext_pkl, allow_persid=True, label="ext1.pkl")
    assert exc_ext.value.code == "artifact_pickle_forbidden_opcode"


def test_m7_nf_zip_rejects_poisoned_pkl_and_poisoned_ckpt_and_invalid_layouts():
    # Transitional NF .zip where .pkl contains a GLOBAL (even collections.OrderedDict) -> MUST be 0 globals!
    bad_pkl_zip = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        pkl_payload=collections.OrderedDict([("a", 1)]),
    )
    with pytest.raises(VerificationError) as exc_pkl:
        validate_nf_zip_archive(bad_pkl_zip, label="nf_bad_pkl.zip")
    assert exc_pkl.value.code == "artifact_nf_zip_pkl_globals_forbidden"

    # Transitional NF .zip where .ckpt contains os.system -> rejected!
    bad_ckpt_zip = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        ckpt_extra_globals=(("neuralforecast.losses.pytorch", "MAE"), ("os", "system")),
    )
    with pytest.raises(VerificationError) as exc_ckpt:
        validate_nf_zip_archive(bad_ckpt_zip, label="nf_bad_ckpt.zip")
    assert exc_ckpt.value.code == "artifact_nf_ckpt_forbidden_pickle_global"

    # NF .zip with .json only (missing weights.safetensors and missing .ckpt) -> rejected!
    buf_json_only = io.BytesIO()
    with zipfile.ZipFile(buf_json_only, "w") as zf:
        zf.writestr("configuration.json", json.dumps({"h": 5}))
    with pytest.raises(VerificationError) as exc_layout:
        validate_nf_zip_archive(buf_json_only.getvalue(), label="nf_json_only.zip")
    assert exc_layout.value.code == "artifact_nf_zip_invalid_format"

    # NF .zip sneaking a .joblib inside -> rejected!
    buf_joblib = io.BytesIO()
    with zipfile.ZipFile(buf_joblib, "w") as zf:
        zf.writestr("weights.safetensors", b"x" * 16)
        zf.writestr("configuration.json", "{}")
        zf.writestr("sneaky.joblib", b"nope")
    with pytest.raises(VerificationError) as exc_inner:
        validate_nf_zip_archive(buf_joblib.getvalue(), label="nf_joblib.zip")
    assert exc_inner.value.code == "artifact_nf_zip_disallowed_member"


def test_m7_npz_with_object_dtype_rejected_by_scope_gate(tmp_path: Path):
    outbox = tmp_path / "outbox"
    rel = "models/candidates/v1/ExtraTrees.npz"
    path = outbox / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(path, bad=np.array(["a", "b"], dtype=object))

    with pytest.raises(VerificationError) as exc_info:
        validate_outbox_upload_scope(
            [rel],
            allowed_prefixes=["models/candidates/v1"],
            referenced_paths=[rel],
            outbox_dir=outbox,
        )
    assert exc_info.value.code == "npz_object_dtype_forbidden"


@pytest.mark.parametrize("protocol", [2, 4])
def test_m7_pt_rejects_torch_storage_load_from_bytes_r1(protocol: int):
    """R1 security regression: torch.storage._load_from_bytes calls torch.load(weights_only=False)."""
    assert ("torch.storage", "_load_from_bytes") not in _TORCH_EXACT_SAFE_GLOBALS
    assert not is_allowed_torch_global("torch.storage", "_load_from_bytes")

    poisoned_pt = make_valid_pt_bytes(
        protocol=protocol,
        extra_globals=(("torch.storage", "_load_from_bytes"),),
    )
    with pytest.raises(VerificationError) as exc_info:
        validate_pt_archive(poisoned_pt, label=f"r1_load_from_bytes_p{protocol}.pt")
    assert exc_info.value.code == "artifact_pt_forbidden_pickle_global"
    assert "torch.storage._load_from_bytes" in exc_info.value.details["forbidden_globals"]


def test_m7_nf_ckpt_and_fake_storage_names_rejected():
    """R1 hardening: NF transitional .ckpt rejects _load_from_bytes; unknown *Storage names rejected."""
    poisoned_nf = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        ckpt_extra_globals=(("torch.storage", "_load_from_bytes"),),
    )
    with pytest.raises(VerificationError) as exc_nf:
        validate_nf_zip_archive(poisoned_nf, label="nf_load_from_bytes.zip")
    assert exc_nf.value.code == "artifact_nf_ckpt_forbidden_pickle_global"
    assert "torch.storage._load_from_bytes" in exc_nf.value.details["forbidden_globals"]

    for fake_global in [("torch.storage", "EvilStorage"), ("torch", "FakeStorage")]:
        assert not is_allowed_torch_global(*fake_global)
        bad_pt = make_valid_pt_bytes(protocol=2, extra_globals=(fake_global,))
        with pytest.raises(VerificationError) as exc_fake:
            validate_pt_archive(bad_pt, label="fake_storage.pt")
        assert exc_fake.value.code == "artifact_pt_forbidden_pickle_global"


def test_m7_artifact_gate_never_imports_torch():
    """Mac-side artifact_gate.py MUST NOT import torch (zero torch runtime dependency)."""
    source = Path(artifact_gate_mod.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "torch" and not alias.name.startswith("torch.")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert mod != "torch" and not mod.startswith("torch.")


def test_m7_torch_whitelist_subset_of_pytorch_weights_only_allowed_globals():
    """R1 contract test: 37-entry _TORCH_EXACT_SAFE_GLOBALS must be a strict subset of PyTorch weights_only."""
    assert len(_TORCH_EXACT_SAFE_GLOBALS) == 37
    if importlib.util.find_spec("torch") is None:
        pytest.skip("torch not installed in this venv; contract enforced in ml-service/.venv")

    import torch
    from torch import _weights_only_unpickler as wou

    allowed_globals = set(wou._get_allowed_globals().keys())
    assert "torch.storage._load_from_bytes" not in allowed_globals

    gate_globals = {f"{mod}.{attr}" for mod, attr in _TORCH_EXACT_SAFE_GLOBALS}
    extra = sorted(gate_globals - allowed_globals)
    assert extra == [], f"_TORCH_EXACT_SAFE_GLOBALS contains non-weights_only globals: {extra}"

    # Verify a real torch.save() checkpoint passes validate_pt_archive.
    model = torch.nn.Sequential(torch.nn.Linear(4, 4), torch.nn.LayerNorm(4))
    payload = {
        "state_dict": model.state_dict(),
        "param": torch.nn.Parameter(torch.zeros(2, 2, dtype=torch.float32)),
        "meta": {"epoch": 1, "raw": b"ok", "tags": {"a", "b"}, "shape": torch.Size([4, 4])},
    }
    buf = io.BytesIO()
    torch.save(payload, buf)
    validate_pt_archive(buf.getvalue(), label="real_torch_save.pt")


def test_m7_validate_outbox_upload_scope_requires_outbox_dir_fail_closed():
    """R2 lock: validate_outbox_upload_scope fails closed if outbox_dir is omitted."""
    rel = "models/candidates/v1/LightGBM.txt"
    with pytest.raises(VerificationError) as exc_info:
        validate_outbox_upload_scope(
            [rel],
            allowed_prefixes=["models/candidates/v1"],
            referenced_paths=[rel],
        )
    assert exc_info.value.code == "outbox_dir_required"

    # Explicit unit-test opt-out still enforces extension policy.
    validate_outbox_upload_scope(
        [rel],
        allowed_prefixes=["models/candidates/v1"],
        referenced_paths=[rel],
        allow_extension_only_dry_check=True,
    )
    with pytest.raises(VerificationError) as exc_ext:
        validate_outbox_upload_scope(
            ["models/candidates/v1/bad.joblib"],
            allowed_prefixes=["models/candidates/v1"],
            referenced_paths=["models/candidates/v1/bad.joblib"],
            allow_extension_only_dry_check=True,
        )
    assert exc_ext.value.code == "artifact_forbidden_extension"
