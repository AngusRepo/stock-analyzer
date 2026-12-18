"""Unit tests for M7 Artifact Format Gate (`artifact_gate.py`).

Tests run with ZERO `torch` import and ZERO pickle execution:
- Forbidden extensions (`.joblib`, `.pkl`, `.pickle`, `.ckpt`, `.bin`) rejected.
- `.npz` object dtype rejected; pure numeric / `<U` accepted.
- `.pt` static `pickletools` scanner accepts PyTorch tensor whitelist (proto 2 & proto 4)
  and rejects `os.system`, `posix.system`, `builtins.eval`, `INST`, `EXT1`, non-zip `.pt`.
- NF `.zip` accepts ONLY `nf-safetensors-v1` (manifest.json + alias_to_model.json +
  configuration.json + paired hparams.json/weights.safetensors; rejects legacy .pkl/.ckpt
  and non-manifest archives).
- Zip-based artifacts (`.pt`, `.npz`, NF `.zip`) reject prepended-data / pickle+zip
  polyglots (F3).
- `.txt` rejects files whose first line does not contain `tree` (S5).
"""
from __future__ import annotations

import ast
import collections
import importlib.util
import io
import json
import os
import pickle
import struct
import zipfile
from pathlib import Path

import numpy as np
import pytest

from scripts.r33_colab.verify_publish import artifact_gate as artifact_gate_mod
from scripts.r33_colab.verify_publish.artifact_gate import (
    ALLOWED_NF_MODEL_CLASS_NAMES,
    NF_SAFETENSORS_FORMAT_VERSION,
    _TORCH_EXACT_SAFE_GLOBALS,
    _extract_eocd_cd_bounds,
    inspect_npz_headers,
    is_allowed_torch_global,
    load_oof_npz,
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
    make_valid_safetensors_bytes,
)

# F4: Literal 37-entry snapshot enforced in controller shard (no torch needed) so any whitelist drift
# (e.g. swapping ("_codecs", "encode") -> ("builtins", "getattr")) fails immediately even without torch.
EXPECTED_TORCH_EXACT_SAFE_GLOBALS: frozenset[tuple[str, str]] = frozenset({
    ("torch._utils", "_rebuild_tensor"),
    ("torch._utils", "_rebuild_tensor_v2"),
    ("torch._utils", "_rebuild_tensor_v3"),
    ("torch._utils", "_rebuild_parameter"),
    ("torch._utils", "_rebuild_parameter_with_state"),
    ("torch.storage", "TypedStorage"),
    ("torch.storage", "UntypedStorage"),
    ("torch", "Size"),
    ("torch", "FloatStorage"),
    ("torch", "DoubleStorage"),
    ("torch", "HalfStorage"),
    ("torch", "BFloat16Storage"),
    ("torch", "IntStorage"),
    ("torch", "LongStorage"),
    ("torch", "ShortStorage"),
    ("torch", "CharStorage"),
    ("torch", "ByteStorage"),
    ("torch", "BoolStorage"),
    ("torch", "ComplexFloatStorage"),
    ("torch", "ComplexDoubleStorage"),
    ("torch", "float16"),
    ("torch", "float32"),
    ("torch", "float64"),
    ("torch", "bfloat16"),
    ("torch", "int8"),
    ("torch", "int16"),
    ("torch", "int32"),
    ("torch", "int64"),
    ("torch", "uint8"),
    ("torch", "bool"),
    ("torch", "complex64"),
    ("torch", "complex128"),
    ("collections", "OrderedDict"),
    ("builtins", "bytearray"),
    ("builtins", "complex"),
    ("builtins", "set"),
    ("_codecs", "encode"),
})


class _EvilPolyglotPayload:
    """Simulated RCE pickle payload prepended before a valid zip archive (F3)."""

    def __reduce__(self):
        return (os.system, ("echo pwned",))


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
        f"{prefix}/iTransformer_safetensors.zip": make_valid_nf_zip_safetensors_bytes("iTransformer", "v1"),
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


def test_m7_nf_zip_strict_v1_rejects_legacy_transitional_and_invalid_layouts():
    """F1: NF .zip accepts ONLY nf-safetensors-v1; rejects legacy .pkl/.ckpt, missing manifest, .txt, unpaired models."""
    assert not hasattr(artifact_gate_mod, "is_allowed_nf_ckpt_global")

    # 1. Transitional / legacy NF .zip (.pkl + .ckpt) -> MUST be rejected!
    transitional_clean = make_valid_nf_zip_transitional_bytes("PatchTST")
    with pytest.raises(VerificationError) as exc_trans:
        validate_nf_zip_archive(transitional_clean, label="legacy_PatchTST.zip")
    assert exc_trans.value.code == "artifact_nf_zip_disallowed_member"

    # Also reject transitional with poisoned .pkl or .ckpt.
    bad_pkl_zip = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        pkl_payload=collections.OrderedDict([("a", 1)]),
    )
    with pytest.raises(VerificationError) as exc_pkl:
        validate_nf_zip_archive(bad_pkl_zip, label="nf_bad_pkl.zip")
    assert exc_pkl.value.code == "artifact_nf_zip_disallowed_member"

    bad_ckpt_zip = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        ckpt_extra_globals=(("neuralforecast.losses.pytorch", "MAE"), ("os", "system")),
    )
    with pytest.raises(VerificationError) as exc_ckpt:
        validate_nf_zip_archive(bad_ckpt_zip, label="nf_bad_ckpt.zip")
    assert exc_ckpt.value.code == "artifact_nf_zip_disallowed_member"

    # 2. Missing manifest.json (old safetensors+json layout without manifest) -> MUST be rejected!
    buf_no_manifest = io.BytesIO()
    with zipfile.ZipFile(buf_no_manifest, "w") as zf:
        zf.writestr("weights.safetensors", make_valid_safetensors_bytes())
        zf.writestr("configuration.json", json.dumps({"h": 5}))
        zf.writestr("alias_to_model.json", json.dumps({"iTransformer": "itransformer"}))
    with pytest.raises(VerificationError) as exc_no_manifest:
        validate_nf_zip_archive(buf_no_manifest.getvalue(), label="no_manifest_iTransformer.zip")
    assert exc_no_manifest.value.code == "artifact_nf_zip_missing_member"
    assert exc_no_manifest.value.details["missing_member"] == "manifest.json"

    # 3. Wrong format_version in manifest.json -> rejected!
    buf_bad_ver = io.BytesIO()
    with zipfile.ZipFile(buf_bad_ver, "w") as zf:
        zf.writestr("manifest.json", json.dumps({"format_version": "nf-legacy-v0", "models": []}))
        zf.writestr("alias_to_model.json", "{}")
        zf.writestr("configuration.json", "{}")
    with pytest.raises(VerificationError) as exc_ver:
        validate_nf_zip_archive(buf_bad_ver.getvalue(), label="nf_bad_version.zip")
    assert exc_ver.value.code == "artifact_nf_zip_invalid_format_version"

    # 4. Missing alias_to_model.json or configuration.json -> rejected!
    for missing in ("alias_to_model.json", "configuration.json"):
        buf_missing = io.BytesIO()
        with zipfile.ZipFile(buf_missing, "w") as zf:
            zf.writestr("manifest.json", json.dumps({"format_version": "nf-safetensors-v1", "models": []}))
            if missing != "alias_to_model.json":
                zf.writestr("alias_to_model.json", "{}")
            if missing != "configuration.json":
                zf.writestr("configuration.json", "{}")
        with pytest.raises(VerificationError) as exc_req:
            validate_nf_zip_archive(buf_missing.getvalue(), label=f"missing_{missing}.zip")
        assert exc_req.value.code == "artifact_nf_zip_missing_member"
        assert exc_req.value.details["missing_member"] == missing

    # 5. Unpaired hparams_path / weights_path referenced in manifest.json -> rejected!
    buf_unpaired = io.BytesIO()
    with zipfile.ZipFile(buf_unpaired, "w") as zf:
        zf.writestr(
            "manifest.json",
            json.dumps({
                "format_version": "nf-safetensors-v1",
                "models": [
                    {
                        "index": 0,
                        "alias": "PatchTST",
                        "model_class": "patchtst",
                        "hparams_path": "models/0/hparams.json",
                        "weights_path": "models/0/weights.safetensors",
                    }
                ],
            }),
        )
        zf.writestr("alias_to_model.json", json.dumps({"PatchTST": "patchtst"}))
        zf.writestr("configuration.json", json.dumps({"h": 5}))
        zf.writestr("models/0/hparams.json", json.dumps({"h": 5}))
        # Missing models/0/weights.safetensors!
    with pytest.raises(VerificationError) as exc_pair:
        validate_nf_zip_archive(buf_unpaired.getvalue(), label="nf_unpaired.zip")
    assert exc_pair.value.code == "artifact_nf_zip_missing_model_pair"

    # 6. Disallowed .txt or .joblib member inside nf-safetensors-v1 zip -> rejected!
    for bad_member, bad_bytes in [("notes.txt", b"hello"), ("sneaky.joblib", b"nope")]:
        buf_bad = io.BytesIO()
        with zipfile.ZipFile(buf_bad, "w") as zf:
            with zipfile.ZipFile(io.BytesIO(make_valid_nf_zip_safetensors_bytes("PatchTST", "v1")), "r") as src:
                for info in src.infolist():
                    zf.writestr(info.filename, src.read(info))
            zf.writestr(bad_member, bad_bytes)
        with pytest.raises(VerificationError) as exc_inner:
            validate_nf_zip_archive(buf_bad.getvalue(), label=f"nf_{bad_member}.zip")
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


def test_m7_nf_legacy_and_fake_storage_names_rejected():
    """R1 + F1 hardening: legacy NF .ckpt zip rejected outright; unknown *Storage names rejected."""
    poisoned_nf = make_valid_nf_zip_transitional_bytes(
        "PatchTST",
        ckpt_extra_globals=(("torch.storage", "_load_from_bytes"),),
    )
    with pytest.raises(VerificationError) as exc_nf:
        validate_nf_zip_archive(poisoned_nf, label="nf_load_from_bytes.zip")
    assert exc_nf.value.code == "artifact_nf_zip_disallowed_member"

    for fake_global in [("torch.storage", "EvilStorage"), ("torch", "FakeStorage")]:
        assert not is_allowed_torch_global(*fake_global)
        bad_pt = make_valid_pt_bytes(protocol=2, extra_globals=(fake_global,))
        with pytest.raises(VerificationError) as exc_fake:
            validate_pt_archive(bad_pt, label="fake_storage.pt")
        assert exc_fake.value.code == "artifact_pt_forbidden_pickle_global"


def test_m7_rejects_pickle_prefix_zip_polyglots_f3(tmp_path: Path):
    """F3: Reject pickle-prefix + valid zip polyglots across .pt, .npz, and NF .zip."""
    evil_prefix = pickle.dumps(_EvilPolyglotPayload(), protocol=4)

    # 1. Polyglot .pt (pickle.dumps(Evil) + valid .pt zip) -> rejected!
    poly_pt = evil_prefix + make_valid_pt_bytes(protocol=2)
    with pytest.raises(VerificationError) as exc_pt:
        validate_pt_archive(poly_pt, label="polyglot.pt")
    assert exc_pt.value.code == "artifact_zip_prefixed_data"

    pt_file = tmp_path / "polyglot.pt"
    pt_file.write_bytes(poly_pt)
    with pytest.raises(VerificationError) as exc_pt_file:
        validate_artifact_file(pt_file, "models/candidates/v1/TabM.pt")
    assert exc_pt_file.value.code == "artifact_zip_prefixed_data"

    # 2. Polyglot .npz (pickle.dumps(Evil) + valid .npz zip) -> rejected!
    poly_npz = evil_prefix + make_valid_extratrees_npz_bytes("ExtraTrees", "v1")
    with pytest.raises(VerificationError) as exc_npz_hdr:
        inspect_npz_headers(poly_npz, allow_object=False)
    assert exc_npz_hdr.value.code == "artifact_zip_prefixed_data"

    with pytest.raises(VerificationError) as exc_npz_load:
        load_oof_npz(poly_npz, legacy=False)
    assert exc_npz_load.value.code == "artifact_zip_prefixed_data"

    npz_file = tmp_path / "polyglot.npz"
    npz_file.write_bytes(poly_npz)
    with pytest.raises(VerificationError) as exc_npz_file:
        validate_artifact_file(npz_file, "models/candidates/v1/ExtraTrees.npz")
    assert exc_npz_file.value.code == "artifact_zip_prefixed_data"

    # 3. Polyglot NF .zip (pickle.dumps(Evil) + valid nf-safetensors-v1 zip) -> rejected!
    poly_nf = evil_prefix + make_valid_nf_zip_safetensors_bytes("PatchTST", "v1")
    with pytest.raises(VerificationError) as exc_nf:
        validate_nf_zip_archive(poly_nf, label="polyglot_nf.zip")
    assert exc_nf.value.code == "artifact_zip_prefixed_data"

    # 4. Spoofed PK\x03\x04 prefix padding before valid zip -> caught by min(header_offset)==0 & EOCD gap!
    spoofed_prefix_pt = b"PK\x03\x04" + b"JUNK_PADDING" + make_valid_pt_bytes(protocol=2)
    with pytest.raises(VerificationError) as exc_spoof:
        validate_pt_archive(spoofed_prefix_pt, label="spoofed_magic.pt")
    assert exc_spoof.value.code == "artifact_zip_prefixed_data"


def _append_zip_entries_after_prefix(prefix: bytes, valid_zip_bytes: bytes) -> bytes:
    """Append all entries from `valid_zip_bytes` after `prefix` using ZipFile(mode='a') (absolute offsets, EOCD gap=0)."""
    buf = io.BytesIO(prefix)
    buf.seek(0, io.SEEK_END)
    with zipfile.ZipFile(io.BytesIO(valid_zip_bytes), "r") as src:
        with zipfile.ZipFile(buf, "a", compression=zipfile.ZIP_DEFLATED) as dst:
            for info in src.infolist():
                dst.writestr(info.filename, src.read(info))
    return buf.getvalue()


def _build_m01_only_zip(valid_zip_bytes: bytes, *, bogus_member_name: str) -> bytes:
    """Build a polyglot zip caught ONLY by F3 Layer 1 (offset-0 PK\\x03\\x04 magic check).

    - Offset 0 holds a pickle payload (fails Layer 1).
    - Real archive members are appended via ZipFile(mode='a') so EOCD gap == 0 (bypasses Layer 3).
    - A bogus Central Directory entry with `header_offset == 0` makes `min(header_offset) == 0`
      (bypasses Layer 2).
    """
    evil_prefix = pickle.dumps(_EvilPolyglotPayload(), protocol=4)
    assert not evil_prefix.startswith(b"PK\x03\x04")
    raw = _append_zip_entries_after_prefix(evil_prefix, valid_zip_bytes)

    eocd_pos = raw.rfind(b"PK\x05\x06")
    assert eocd_pos > 0
    sig, disk_no, cd_disk, n_disk, n_total, cd_size, cd_offset, comment_len = struct.unpack_from(
        "<4sHHHHIIH", raw, eocd_pos
    )
    assert cd_offset == eocd_pos - cd_size

    bogus_name_bytes = bogus_member_name.encode("utf-8")
    bogus_cd_entry = (
        struct.pack(
            "<4sHHHHHHIIIHHHHHII",
            b"PK\x01\x02",
            20,  # version_made_by
            20,  # version_needed
            0,   # flag_bits
            0,   # compress_type (STORED)
            0,   # mod_time
            0,   # mod_date
            0,   # crc32
            0,   # compress_size
            0,   # file_size
            len(bogus_name_bytes),
            0,   # extra_len
            0,   # comment_len
            0,   # disk_start
            0,   # internal_attr
            0,   # external_attr
            0,   # local_header_offset == 0 -> bypasses Layer 2 min(header_offset) check
        )
        + bogus_name_bytes
    )
    new_eocd = (
        struct.pack(
            "<4sHHHHIIH",
            sig,
            disk_no,
            cd_disk,
            n_disk + 1,
            n_total + 1,
            cd_size + len(bogus_cd_entry),
            cd_offset,
            comment_len,
        )
        + raw[eocd_pos + 22 :]
    )
    return raw[:eocd_pos] + bogus_cd_entry + new_eocd


def _build_m02_only_zip(valid_zip_bytes: bytes) -> bytes:
    """Build a prefixed zip caught ONLY by F3 Layer 2 (`min(header_offset) == 0`).

    - Offset 0 starts with spoofed `PK\\x03\\x04JUNK_PADDING` (16 bytes -> bypasses Layer 1).
    - Real archive members are appended via ZipFile(mode='a') so EOCD gap == 0 (bypasses Layer 3),
      while `min(header_offset) == 16 > 0` (triggers Layer 2).
    """
    fake_magic_prefix = b"PK\x03\x04JUNK_PADDING"
    assert len(fake_magic_prefix) == 16
    return _append_zip_entries_after_prefix(fake_magic_prefix, valid_zip_bytes)


def _build_m03_only_zip(valid_zip_bytes: bytes, *, shift: int = 16) -> bytes:
    """Build a tampered-EOCD zip caught ONLY by F3 Layer 3 (EOCD central directory gap check).

    Uses a negative zipfile `concat = actual_cd_offset - declared_cd_offset = -shift` while
    shifting every CD entry's `local_header_offset` by `+shift` so Python's `zipfile.ZipFile`
    computes `info.header_offset = (real_offset + shift) - shift == real_offset`:
    - Offset 0 is `PK\\x03\\x04` (bypasses Layer 1).
    - `min(info.header_offset) == 0` and every member remains readable (bypasses Layer 2).
    - EOCD `declared_cd_offset == actual_cd_offset + shift != actual_cd_offset` (triggers Layer 3).
    """
    raw = bytearray(valid_zip_bytes)
    eocd_pos = raw.rfind(b"PK\x05\x06")
    assert eocd_pos > 0
    _, _, _, _, _, cd_size, cd_offset, _ = struct.unpack_from("<4sHHHHIIH", raw, eocd_pos)
    assert cd_offset == eocd_pos - cd_size

    pos = cd_offset
    while pos < eocd_pos:
        assert raw[pos : pos + 4] == b"PK\x01\x02"
        fname_len, extra_len, cmt_len = struct.unpack_from("<HHH", raw, pos + 28)
        (lh_off,) = struct.unpack_from("<I", raw, pos + 42)
        struct.pack_into("<I", raw, pos + 42, lh_off + shift)
        pos += 46 + fname_len + extra_len + cmt_len
    assert pos == eocd_pos

    struct.pack_into("<I", raw, eocd_pos + 16, cd_offset + shift)
    return bytes(raw)


def test_m7_f3_layer1_magic_isolation_m01():
    """N1 / M01 isolation: only Layer 1 (`raw[:4] == PK\\x03\\x04`) rejects these .pt and NF .zip fixtures."""
    pt_m01 = _build_m01_only_zip(make_valid_pt_bytes(protocol=2), bogus_member_name="archive/.data/bogus_entry")
    nf_m01 = _build_m01_only_zip(
        make_valid_nf_zip_safetensors_bytes("PatchTST", "v1"),
        bogus_member_name="models/0/bogus.json",
    )

    for raw, validator, label in [
        (pt_m01, validate_pt_archive, "m01_isolated.pt"),
        (nf_m01, validate_nf_zip_archive, "m01_isolated_nf.zip"),
    ]:
        # Preconditions proving Layers 2 & 3 do NOT trigger on this fixture.
        assert raw[:4] != b"PK\x03\x04"
        with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
            assert min(info.header_offset for info in zf.infolist()) == 0
            bounds = _extract_eocd_cd_bounds(raw)
            assert bounds is not None
            declared, actual, _ = bounds
            assert declared == actual == zf.start_dir
            assert raw[declared : declared + 4] == b"PK\x01\x02"

        with pytest.raises(VerificationError) as exc_info:
            validator(raw, label=label)
        assert exc_info.value.code == "artifact_zip_prefixed_data"


def test_m7_f3_layer2_min_header_offset_isolation_m02():
    """N1 / M02 isolation: only Layer 2 (`min(header_offset) == 0`) rejects these .pt and NF .zip fixtures."""
    pt_m02 = _build_m02_only_zip(make_valid_pt_bytes(protocol=2))
    nf_m02 = _build_m02_only_zip(make_valid_nf_zip_safetensors_bytes("PatchTST", "v1"))

    for raw, validator, label in [
        (pt_m02, validate_pt_archive, "m02_isolated.pt"),
        (nf_m02, validate_nf_zip_archive, "m02_isolated_nf.zip"),
    ]:
        # Preconditions proving Layers 1 & 3 do NOT trigger on this fixture.
        assert raw[:4] == b"PK\x03\x04"
        with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
            assert min(info.header_offset for info in zf.infolist()) == 16
            bounds = _extract_eocd_cd_bounds(raw)
            assert bounds is not None
            declared, actual, _ = bounds
            assert declared == actual == zf.start_dir
            assert raw[declared : declared + 4] == b"PK\x01\x02"

        with pytest.raises(VerificationError) as exc_info:
            validator(raw, label=label)
        assert exc_info.value.code == "artifact_zip_prefixed_data"


def test_m7_f3_layer3_eocd_cd_gap_isolation_m03():
    """N1 / M03 isolation: only Layer 3 (EOCD declared vs actual CD offset) rejects tampered-EOCD archives.

    Standard prepended archives are also caught by Layers 1+2, whereas a tampered EOCD with
    negative `concat` and compensated CD local header offsets passes Layers 1+2 while keeping
    all members readable via `zipfile.ZipFile`—only Layer 3 blocks it.
    """
    shift = 16
    pt_m03 = _build_m03_only_zip(make_valid_pt_bytes(protocol=2), shift=shift)
    nf_m03 = _build_m03_only_zip(make_valid_nf_zip_safetensors_bytes("PatchTST", "v1"), shift=shift)

    for raw, validator, label in [
        (pt_m03, validate_pt_archive, "m03_isolated.pt"),
        (nf_m03, validate_nf_zip_archive, "m03_isolated_nf.zip"),
    ]:
        # Preconditions proving Layers 1 & 2 do NOT trigger while _extract_eocd_cd_bounds reports mismatch.
        assert raw[:4] == b"PK\x03\x04"
        with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
            assert min(info.header_offset for info in zf.infolist()) == 0
            bounds = _extract_eocd_cd_bounds(raw)
            assert bounds is not None
            declared, actual, cd_size = bounds
            assert cd_size > 0
            assert declared == actual + shift
            assert declared != actual
            assert zf.start_dir == actual

        with pytest.raises(VerificationError) as exc_info:
            validator(raw, label=label)
        assert exc_info.value.code == "artifact_zip_prefixed_data"


def test_m7_nf_zip_rejects_disallowed_model_class_s7_m05():
    """S7 / M05: NF nf-safetensors-v1 archive with unsupported model_class in manifest is rejected."""
    base_nf = make_valid_nf_zip_safetensors_bytes("PatchTST", "v1")
    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_nf), "r") as src, zipfile.ZipFile(buf, "w") as dst:
        for info in src.infolist():
            if info.filename == "manifest.json":
                manifest = json.loads(src.read(info).decode("utf-8"))
                manifest["models"][0]["model_class"] = "nhits"
                dst.writestr(info.filename, json.dumps(manifest, sort_keys=True))
            else:
                dst.writestr(info.filename, src.read(info))

    with pytest.raises(VerificationError) as exc_info:
        validate_nf_zip_archive(buf.getvalue(), label="nf_disallowed_model_class.zip")
    assert exc_info.value.code == "artifact_nf_zip_unsupported_model_class"
    assert exc_info.value.details["model_class"] == "nhits"


@pytest.mark.parametrize(
    "orphan_name,orphan_bytes",
    [
        ("models/99/orphan.json", json.dumps({"extra": True}).encode("utf-8")),
        ("models/99/orphan.safetensors", make_valid_safetensors_bytes("orphan_weight")),
    ],
)
def test_m7_nf_zip_rejects_orphan_json_and_safetensors_members_s7_m06(
    orphan_name: str,
    orphan_bytes: bytes,
):
    """S7 / M06: Undeclared orphan .json / .safetensors member inside NF nf-safetensors-v1 zip is rejected."""
    base_nf = make_valid_nf_zip_safetensors_bytes("PatchTST", "v1")
    buf = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(base_nf), "r") as src, zipfile.ZipFile(buf, "w") as dst:
        for info in src.infolist():
            dst.writestr(info.filename, src.read(info))
        dst.writestr(orphan_name, orphan_bytes)

    with pytest.raises(VerificationError) as exc_info:
        validate_nf_zip_archive(buf.getvalue(), label=f"nf_orphan_{Path(orphan_name).name}.zip")
    assert exc_info.value.code == "artifact_nf_zip_disallowed_member"
    assert orphan_name in exc_info.value.details["orphan_members"]


def test_s8_allowed_nf_model_classes_match_canonical_nf_artifact_safe():
    """S8 contract: artifact_gate NF model class whitelist & version stay aligned with ml-service/app/nf_artifact_safe.py."""
    repo_root = Path(__file__).resolve().parents[4]
    nf_safe_path = repo_root / "ml-service" / "app" / "nf_artifact_safe.py"
    assert nf_safe_path.is_file()

    # Load canonical pure-Python constants without requiring torch/neuralforecast (0 skips in controller venv).
    spec = importlib.util.spec_from_file_location("_canonical_nf_artifact_safe", nf_safe_path)
    assert spec is not None and spec.loader is not None
    nf_safe_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(nf_safe_mod)

    assert ALLOWED_NF_MODEL_CLASS_NAMES == nf_safe_mod.ALLOWED_NF_MODEL_CLASS_NAMES
    assert NF_SAFETENSORS_FORMAT_VERSION == nf_safe_mod.NF_SAFETENSORS_FORMAT_VERSION

    # Also verify `_load_model_class_registry` dict keys statically (controller venv) and live (when neuralforecast is present).
    tree = ast.parse(nf_safe_path.read_text(encoding="utf-8"))
    registry_fn = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_load_model_class_registry"
    )
    ret_node = next(node for node in registry_fn.body if isinstance(node, ast.Return))
    assert isinstance(ret_node.value, ast.Dict)
    static_registry_keys = frozenset(
        key.value for key in ret_node.value.keys if isinstance(key, ast.Constant) and isinstance(key.value, str)
    )
    assert ALLOWED_NF_MODEL_CLASS_NAMES == static_registry_keys

    if importlib.util.find_spec("neuralforecast") is not None:
        assert ALLOWED_NF_MODEL_CLASS_NAMES == frozenset(nf_safe_mod._load_model_class_registry().keys())


def test_m7_txt_gate_requires_tree_first_line_s5(tmp_path: Path):
    """S5: .txt artifact gate requires first line to contain 'tree' (LightGBM model_to_string)."""
    good_txt = tmp_path / "LightGBM.txt"
    good_txt.write_bytes(make_valid_lgbm_txt_bytes("LightGBM", "v1"))
    validate_artifact_file(good_txt, "models/candidates/v1/LightGBM.txt")

    for bad_name, content in [
        ("empty.txt", b""),
        ("wrong_header.txt", b"version=v4\ntree\n"),
        ("plain_script.txt", b"import os; os.system('id')\n"),
    ]:
        bad_path = tmp_path / bad_name
        bad_path.write_bytes(content)
        with pytest.raises(VerificationError) as exc_txt:
            validate_artifact_file(bad_path, f"models/candidates/v1/{bad_name}")
        assert exc_txt.value.code == "artifact_txt_invalid_header"


def test_m7_torch_whitelist_matches_expected_37_literal_set_f4():
    """F4: Controller-shard (torch-free) exact 37-entry literal guard against whitelist drift."""
    assert len(EXPECTED_TORCH_EXACT_SAFE_GLOBALS) == 37
    assert _TORCH_EXACT_SAFE_GLOBALS == EXPECTED_TORCH_EXACT_SAFE_GLOBALS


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
    """R1 + F4 contract test: 37-entry _TORCH_EXACT_SAFE_GLOBALS must be a strict subset of PyTorch weights_only."""
    assert len(_TORCH_EXACT_SAFE_GLOBALS) == 37
    if importlib.util.find_spec("torch") is None:
        if os.environ.get("REQUIRE_TORCH_CONTRACT_TEST") == "1":
            pytest.fail("REQUIRE_TORCH_CONTRACT_TEST=1 set, but torch is not installed in this environment")
        pytest.skip("torch not installed in this venv; contract enforced in service suite (ml-service/.venv)")

    import torch
    from torch import _weights_only_unpickler as wou

    allowed_globals = set(wou._get_allowed_globals().keys())
    assert "torch.storage._load_from_bytes" not in allowed_globals

    gate_globals = {f"{mod}.{attr}" for mod, attr in _TORCH_EXACT_SAFE_GLOBALS}
    extra = sorted(gate_globals - allowed_globals)
    assert extra == [], f"_TORCH_EXACT_SAFE_GLOBALS contains non-weights_only globals: {extra}"

    # Verify a real torch.save() checkpoint (ZIP64) passes validate_pt_archive.
    model = torch.nn.Sequential(torch.nn.Linear(4, 4), torch.nn.LayerNorm(4))
    payload = {
        "state_dict": model.state_dict(),
        "param": torch.nn.Parameter(torch.zeros(2, 2, dtype=torch.float32)),
        "meta": {"epoch": 1, "raw": b"ok", "tags": {"a", "b"}, "shape": torch.Size([4, 4])},
    }
    buf = io.BytesIO()
    torch.save(payload, buf)
    real_pt_bytes = buf.getvalue()
    validate_pt_archive(real_pt_bytes, label="real_torch_save.pt")

    # Verify real torch.save() ZIP64 polyglot (pickle prefix + real torch.save zip) is rejected (F3).
    poly_real_pt = pickle.dumps(_EvilPolyglotPayload(), protocol=4) + real_pt_bytes
    with pytest.raises(VerificationError) as exc_poly:
        validate_pt_archive(poly_real_pt, label="polyglot_real_torch_save.pt")
    assert exc_poly.value.code == "artifact_zip_prefixed_data"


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
