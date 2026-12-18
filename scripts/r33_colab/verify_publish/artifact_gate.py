"""M7 Artifact Format Gate (Card #715 SA定案): zero untrusted executable pickle in Colab outbox.

Enforces:
- Explicitly rejects `.joblib`, `.pkl`, `.pickle`, `.ckpt`, `.bin`
  (automatically blocking `hmm_detector.joblib` and legacy pickle model artifacts).
- `.npz`: enforces F3 strict zip container check via `_open_strict_zip` and inspects
  EVERY `.npy` member header via canonical `services.oof_npz_safe.inspect_npz_headers`,
  rejecting any `dtype.hasobject` member.
- `.pt`: statically scans zip `data.pkl` (and all `.pkl` members) with `pickletools.genops`
  WITHOUT importing `torch` or executing any code; allows ONLY the PyTorch tensor
  reconstruction whitelist (`weights_only` equivalent).
- NF `.zip`: accepts ONLY `nf-safetensors-v1` (zero pickle, zero `.ckpt`, zero `.txt`):
  must contain `manifest.json` (`format_version == "nf-safetensors-v1"`),
  `alias_to_model.json`, `configuration.json`, paired `models[*].hparams_path`
  (`.json`) and `models[*].weights_path` (`.safetensors`), and ONLY `.json`/`.safetensors`
  members.
- Strict zip container prefix check (F3): all zip-based artifacts (`.pt`, `.npz`,
  NF `.zip`) must start with `PK\x03\x04` at offset 0, have `min(header_offset) == 0`,
  and have zero offset gap between EOCD central directory offset and actual position.
- `.txt`: valid UTF-8 text without NUL bytes whose first line contains `tree`
  (LightGBM `booster_.model_to_string()`).
- `.json`: valid UTF-8 JSON.
- `.safetensors`: valid safetensors uint64 header length + JSON header.
- `.parquet`: valid `PAR1` header & footer magic bytes.
"""
from __future__ import annotations

import io
import json
import os
import pickle
import pickletools
import struct
import zipfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Iterator

import numpy as np

from .common import VerificationError, ensure_controller_on_sys_path

ensure_controller_on_sys_path()
from services.oof_npz_safe import (  # noqa: E402
    LEGACY_ALLOWED_PICKLE_GLOBALS,
    inspect_npz_headers as _canonical_inspect_npz_headers,
    is_colab_cohort_manifest,
    load_oof_npz as _canonical_load_oof_npz,
    resolve_oof_legacy_mode,
)

FORBIDDEN_ARTIFACT_EXTENSIONS: frozenset[str] = frozenset({
    ".joblib",
    ".pkl",
    ".pickle",
    ".ckpt",
    ".bin",
})

ALLOWED_ARTIFACT_EXTENSIONS: frozenset[str] = frozenset({
    ".json",
    ".txt",
    ".npz",
    ".pt",
    ".zip",
    ".safetensors",
    ".parquet",
})

# Strictly a 37-entry subset of `torch._weights_only_unpickler._get_allowed_globals()` (SPEC r3 §4.3).
# NEVER include `torch.storage._load_from_bytes` (internally calls `torch.load(weights_only=False)`).
_TORCH_EXACT_SAFE_GLOBALS: frozenset[tuple[str, str]] = frozenset({
    # Tensor & parameter rebuild functions (5)
    ("torch._utils", "_rebuild_tensor"),
    ("torch._utils", "_rebuild_tensor_v2"),
    ("torch._utils", "_rebuild_tensor_v3"),
    ("torch._utils", "_rebuild_parameter"),
    ("torch._utils", "_rebuild_parameter_with_state"),
    # torch.storage classes (2)
    ("torch.storage", "TypedStorage"),
    ("torch.storage", "UntypedStorage"),
    # torch metadata, explicit CPU storage classes & dtypes (25; no wildcard regex)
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
    # Non-torch primitives allowed by PyTorch weights_only (5)
    ("collections", "OrderedDict"),
    ("builtins", "bytearray"),
    ("builtins", "complex"),
    ("builtins", "set"),
    ("_codecs", "encode"),
})

NF_SAFETENSORS_FORMAT_VERSION = "nf-safetensors-v1"
ALLOWED_NF_MODEL_CLASS_NAMES: frozenset[str] = frozenset({"patchtst", "itransformer"})
_NF_REQUIRED_ROOT_MEMBERS: tuple[str, ...] = (
    "manifest.json",
    "alias_to_model.json",
    "configuration.json",
)
_ZIP_LOCAL_HEADER_SIG = b"PK\x03\x04"
_ZIP_CENTRAL_DIR_SIG = b"PK\x01\x02"
_ZIP_EOCD_SIG = b"PK\x05\x06"
_ZIP64_EOCD_LOCATOR_SIG = b"PK\x06\x07"
_ZIP64_EOCD_SIG = b"PK\x06\x06"
_EOCD_MIN_SIZE = 22
_EOCD_MAX_COMMENT = 65535
_ZIP64_LOCATOR_SIZE = 20
_ZIP64_EOCD_MIN_SIZE = 56

_DISALLOWED_INNER_ARCHIVE_EXTENSIONS: frozenset[str] = frozenset({
    ".joblib",
    ".pickle",
    ".bin",
    ".py",
    ".pyc",
    ".so",
    ".dylib",
    ".dll",
    ".sh",
    ".exe",
})

_MARK = object()
_UNKNOWN = object()
_STRING_PUSH_OPCODES = frozenset({
    "SHORT_BINUNICODE",
    "BINUNICODE",
    "BINUNICODE8",
    "UNICODE",
    "STRING",
    "SHORT_BINSTRING",
    "BINSTRING",
})


def is_allowed_torch_global(module: str, name: str) -> bool:
    """Return True iff `(module, name)` is in the PyTorch weights_only tensor whitelist.

    Normalizes Python 2's `__builtin__` module alias to `builtins` (matching
    `torch._weights_only_unpickler._read_global_instruction` for protocol-2 pickles).
    """
    mod = str(module)
    if mod == "__builtin__":
        mod = "builtins"
    attr = str(name)
    return (mod, attr) in _TORCH_EXACT_SAFE_GLOBALS


def scan_pickle_globals(
    raw: bytes,
    *,
    allow_persid: bool = False,
    label: str = "<pickle>",
) -> list[tuple[str, str]]:
    """Statically extract all `(module, name)` global references from a pickle byte stream.

    Uses `pickletools.genops` with an exact abstract stack & memo simulator for protocols 0..5.
    Executes ZERO code and fails closed on `EXT*`, unresolved `STACK_GLOBAL`, malformed opcodes,
    or trailing bytes after `STOP`.
    """
    if not raw:
        raise VerificationError(
            "artifact_pickle_empty",
            f"Empty pickle stream in {label!r}",
            details={"label": label},
        )
    stack: list[Any] = []
    memo: dict[int, Any] = {}
    globals_found: list[tuple[str, str]] = []
    saw_stop = False

    try:
        for op, arg, pos in pickletools.genops(raw):
            name = op.name
            if name in ("EXT1", "EXT2", "EXT4"):
                raise VerificationError(
                    "artifact_pickle_forbidden_opcode",
                    f"Forbidden extension registry opcode {name} in {label!r}",
                    details={"label": label, "opcode": name},
                )
            if name in ("PERSID", "BINPERSID"):
                if not allow_persid:
                    raise VerificationError(
                        "artifact_pickle_forbidden_opcode",
                        f"Forbidden persistent id opcode {name} in {label!r}",
                        details={"label": label, "opcode": name},
                    )
                # PERSID has 0 stack_before, 1 stack_after; BINPERSID has 1 stack_before, 1 stack_after.
                for _ in range(len(op.stack_before)):
                    stack.pop()
                for _ in range(len(op.stack_after)):
                    stack.append(_UNKNOWN)
                continue

            if name in _STRING_PUSH_OPCODES:
                stack.append(arg if isinstance(arg, str) else arg.decode("latin1"))
            elif name == "MARK":
                stack.append(_MARK)
            elif name == "MEMOIZE":
                memo[len(memo)] = stack[-1]
            elif name in ("PUT", "BINPUT", "LONG_BINPUT"):
                memo[int(arg)] = stack[-1]
            elif name in ("GET", "BINGET", "LONG_BINGET"):
                stack.append(memo.get(int(arg), _UNKNOWN))
            elif name == "DUP":
                stack.append(stack[-1])
            elif name == "POP":
                stack.pop()
            elif name == "POP_MARK":
                while stack and stack.pop() is not _MARK:
                    pass
            elif name in ("GLOBAL", "INST"):
                parts = str(arg).split(" ", 1)
                if len(parts) != 2 or not parts[0] or not parts[1]:
                    raise VerificationError(
                        "artifact_pickle_malformed",
                        f"Malformed {name} opcode argument in {label!r}",
                        details={"label": label, "opcode": name},
                    )
                globals_found.append((parts[0], parts[1]))
                if name == "INST":
                    while stack and stack.pop() is not _MARK:
                        pass
                stack.append(_UNKNOWN)
            elif name == "STACK_GLOBAL":
                attr = stack.pop()
                mod = stack.pop()
                if type(mod) is not str or type(attr) is not str or not mod or not attr:
                    raise VerificationError(
                        "artifact_pickle_unresolved_stack_global",
                        f"Unresolvable STACK_GLOBAL in {label!r}",
                        details={"label": label},
                    )
                globals_found.append((mod, attr))
                stack.append(_UNKNOWN)
            elif name == "STOP":
                saw_stop = True
                if pos + 1 < len(raw):
                    raise VerificationError(
                        "artifact_pickle_trailing_bytes",
                        f"Trailing bytes after STOP opcode in {label!r}",
                        details={"label": label},
                    )
            else:
                if pickletools.markobject in op.stack_before:
                    mark_idx = op.stack_before.index(pickletools.markobject)
                    while stack and stack.pop() is not _MARK:
                        pass
                    for _ in range(mark_idx):
                        stack.pop()
                else:
                    for _ in range(len(op.stack_before)):
                        stack.pop()
                for _ in range(len(op.stack_after)):
                    stack.append(_UNKNOWN)
    except VerificationError:
        raise
    except Exception as exc:
        raise VerificationError(
            "artifact_pickle_malformed",
            f"Malformed pickle stream in {label!r}: {exc}",
            details={"label": label},
        ) from exc

    if not saw_stop:
        raise VerificationError(
            "artifact_pickle_malformed",
            f"Pickle stream missing STOP opcode in {label!r}",
            details={"label": label},
        )
    return globals_found


def _validate_zip_members_basic(
    zf: zipfile.ZipFile,
    *,
    label: str,
    allow_dirs: bool = True,
) -> list[zipfile.ZipInfo]:
    infos = zf.infolist()
    if not infos:
        raise VerificationError("artifact_zip_empty", f"Zip archive {label!r} is empty", details={"label": label})
    seen: set[str] = set()
    file_infos: list[zipfile.ZipInfo] = []
    for info in infos:
        name = info.filename
        if not name or name.startswith("/") or name.startswith("\\") or "\\" in name:
            raise VerificationError(
                "artifact_zip_unsafe_member_path",
                f"Zip archive {label!r} contains unsafe member path: {name!r}",
                details={"label": label, "member": name},
            )
        parts = PurePosixPath(name).parts
        if any(part in {"", ".", ".."} for part in parts):
            raise VerificationError(
                "artifact_zip_unsafe_member_path",
                f"Zip archive {label!r} contains unsafe member path: {name!r}",
                details={"label": label, "member": name},
            )
        if name in seen:
            raise VerificationError(
                "artifact_zip_duplicate_member",
                f"Zip archive {label!r} contains duplicate member: {name!r}",
                details={"label": label, "member": name},
            )
        seen.add(name)
        if info.is_dir():
            if not allow_dirs:
                raise VerificationError(
                    "artifact_zip_unsafe_member_path",
                    f"Zip archive {label!r} contains disallowed directory entry: {name!r}",
                    details={"label": label, "member": name},
                )
            continue
        file_infos.append(info)
    if not file_infos:
        raise VerificationError("artifact_zip_empty", f"Zip archive {label!r} has no file entries", details={"label": label})
    return file_infos


def validate_safetensors_bytes(raw: bytes, *, label: str = "<safetensors>") -> dict[str, Any]:
    """Validate safetensors binary framing (8-byte LE uint64 header length + UTF-8 JSON dict)."""
    if len(raw) < 10:
        raise VerificationError(
            "artifact_safetensors_invalid",
            f"Safetensors file {label!r} is too short ({len(raw)} bytes)",
            details={"label": label},
        )
    (header_len,) = struct.unpack("<Q", raw[:8])
    if header_len == 0 or 8 + header_len > len(raw):
        raise VerificationError(
            "artifact_safetensors_invalid",
            f"Safetensors header length {header_len} out of bounds for {label!r}",
            details={"label": label, "header_len": header_len, "total_len": len(raw)},
        )
    try:
        header_obj = json.loads(raw[8 : 8 + header_len].decode("utf-8"))
    except Exception as exc:
        raise VerificationError(
            "artifact_safetensors_invalid",
            f"Safetensors header is not valid UTF-8 JSON in {label!r}: {exc}",
            details={"label": label},
        ) from exc
    if not isinstance(header_obj, dict):
        raise VerificationError(
            "artifact_safetensors_invalid",
            f"Safetensors header must be a JSON object in {label!r}",
            details={"label": label},
        )
    return header_obj


def _read_raw_bytes(path_or_bytes: Path | bytes | bytearray | memoryview) -> bytes:
    if isinstance(path_or_bytes, Path):
        return path_or_bytes.read_bytes()
    return bytes(path_or_bytes)


def _extract_eocd_cd_bounds(raw: bytes) -> tuple[int, int, int] | None:
    """Return `(declared_cd_offset, actual_cd_offset, cd_size)` from EOCD / ZIP64 EOCD, or None."""
    if len(raw) < _EOCD_MIN_SIZE:
        return None
    search_start = max(0, len(raw) - _EOCD_MIN_SIZE - _EOCD_MAX_COMMENT)
    eocd_pos = -1
    declared_cd_offset = 0
    declared_cd_size = 0
    cursor = len(raw) - _EOCD_MIN_SIZE
    while cursor >= search_start:
        idx = raw.rfind(_ZIP_EOCD_SIG, search_start, cursor + 4)
        if idx == -1:
            break
        _, _, _, _, _, cd_size, cd_offset, comment_len = struct.unpack_from("<4sHHHHIIH", raw, idx)
        if idx + _EOCD_MIN_SIZE + comment_len == len(raw):
            eocd_pos = idx
            declared_cd_size = cd_size
            declared_cd_offset = cd_offset
            break
        cursor = idx - 1
    if eocd_pos < 0:
        return None

    # Check for ZIP64 EOCD Locator immediately preceding standard EOCD.
    if eocd_pos >= _ZIP64_LOCATOR_SIZE:
        loc_pos = eocd_pos - _ZIP64_LOCATOR_SIZE
        if raw[loc_pos : loc_pos + 4] == _ZIP64_EOCD_LOCATOR_SIG:
            _, _, z64_eocd_offset, _ = struct.unpack_from("<4sIQI", raw, loc_pos)
            if (
                z64_eocd_offset + _ZIP64_EOCD_MIN_SIZE > loc_pos
                or raw[z64_eocd_offset : z64_eocd_offset + 4] != _ZIP64_EOCD_SIG
            ):
                return None
            _, _, _, _, _, _, _, _, z64_cd_size, z64_cd_offset = struct.unpack_from(
                "<4sQHHIIQQQQ",
                raw,
                z64_eocd_offset,
            )
            return z64_cd_offset, z64_eocd_offset - z64_cd_size, z64_cd_size

    return declared_cd_offset, eocd_pos - declared_cd_size, declared_cd_size


def _assert_strict_zip_no_prefix(
    raw: bytes,
    zf: zipfile.ZipFile,
    *,
    label: str,
    empty_error_code: str = "artifact_zip_empty",
) -> None:
    """Reject prepended-data / pickle+zip polyglot archives (F3).

    Enforces all three invariants:
    1. Offset 0 magic is `PK\\x03\\x04` (ZIP Local File Header).
    2. `min(info.header_offset for info in zf.infolist()) == 0`.
    3. EOCD (or ZIP64 EOCD) declared central directory offset matches the actual
       central directory start position and `zf.start_dir` with zero gap.
    """
    infos = zf.infolist()
    if not infos:
        raise VerificationError(empty_error_code, f"Zip archive {label!r} is empty", details={"label": label})

    if raw[:4] != _ZIP_LOCAL_HEADER_SIG:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            f"Zip archive {label!r} does not start with PK\\x03\\x04 at offset 0 (possible polyglot)",
            details={"label": label, "magic_hex": raw[:4].hex()},
        )

    min_header_offset = min(info.header_offset for info in infos)
    if min_header_offset != 0:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            f"Zip archive {label!r} has non-zero first local header offset ({min_header_offset})",
            details={"label": label, "min_header_offset": min_header_offset},
        )

    bounds = _extract_eocd_cd_bounds(raw)
    if bounds is None:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            f"Zip archive {label!r} failed strict EOCD central directory boundary validation",
            details={"label": label},
        )
    declared_cd_offset, actual_cd_offset, _ = bounds
    if (
        declared_cd_offset != actual_cd_offset
        or zf.start_dir != declared_cd_offset
        or raw[declared_cd_offset : declared_cd_offset + 4] != _ZIP_CENTRAL_DIR_SIG
    ):
        raise VerificationError(
            "artifact_zip_prefixed_data",
            (
                f"Zip archive {label!r} has central directory offset gap "
                f"(declared={declared_cd_offset}, actual={actual_cd_offset}, start_dir={zf.start_dir})"
            ),
            details={
                "label": label,
                "declared_cd_offset": declared_cd_offset,
                "actual_cd_offset": actual_cd_offset,
                "start_dir": zf.start_dir,
            },
        )


@contextmanager
def _open_strict_zip(
    path_or_bytes: Path | bytes | bytearray | memoryview,
    *,
    label: str,
    invalid_zip_error_code: str,
    empty_error_code: str = "artifact_zip_empty",
) -> Iterator[zipfile.ZipFile]:
    """Open a zip archive and reject any prepended-data / polyglot framing (F3)."""
    raw = _read_raw_bytes(path_or_bytes)
    try:
        with zipfile.ZipFile(io.BytesIO(raw), "r") as zf:
            _assert_strict_zip_no_prefix(raw, zf, label=label, empty_error_code=empty_error_code)
            yield zf
    except VerificationError:
        raise
    except zipfile.BadZipFile as exc:
        raise VerificationError(
            invalid_zip_error_code,
            f"{label!r} is not a valid zip archive: {exc}",
            details={"label": label},
        ) from exc


def _read_npz_raw_bytes(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
) -> bytes:
    if isinstance(raw_or_path, (os.PathLike, str)):
        return Path(raw_or_path).read_bytes()
    if isinstance(raw_or_path, (bytes, bytearray, memoryview)):
        return bytes(raw_or_path)
    if hasattr(raw_or_path, "read"):
        if hasattr(raw_or_path, "seek"):
            raw_or_path.seek(0)
        return bytes(raw_or_path.read())
    raise VerificationError(
        "npz_invalid_input",
        f"Unsupported npz input type: {type(raw_or_path).__name__}",
    )


def _translate_canonical_oof_npz_error(
    exc: Exception,
    *,
    raw: bytes,
    label: str,
) -> VerificationError:
    """Translate canonical `services.oof_npz_safe` exceptions into stable `VerificationError` codes."""
    if isinstance(exc, VerificationError):
        return exc
    if isinstance(exc, zipfile.BadZipFile):
        return VerificationError(
            "npz_invalid_zip",
            f"Not a valid .npz zip archive ({label}): {exc}",
            details={"label": label},
        )
    msg = str(exc)
    if isinstance(exc, pickle.UnpicklingError):
        if msg.startswith("forbidden_global:"):
            return VerificationError("npz_legacy_forbidden_global", msg, details={"label": label})
        if msg.startswith("forbidden_opcode:") or msg.startswith("forbidden_persistent_load:"):
            return VerificationError("npz_legacy_forbidden_opcode", msg, details={"label": label})
        if msg.startswith("malformed_global:"):
            return VerificationError("npz_legacy_invalid_global", msg, details={"label": label})
        if msg.startswith("unresolved_stack_global"):
            return VerificationError("npz_legacy_unresolved_global", msg, details={"label": label})
        if msg.startswith("trailing_pickle_bytes"):
            return VerificationError("npz_legacy_trailing_pickle_bytes", msg, details={"label": label})
        if msg.startswith("malformed_pickle:") or msg.startswith("missing_stop_opcode:"):
            return VerificationError("npz_legacy_malformed_pickle", msg, details={"label": label})
        return VerificationError("npz_legacy_unpickle_failed", msg, details={"label": label})
    if isinstance(exc, ValueError):
        if msg.startswith("npz_object_dtype_forbidden:"):
            try:
                hdrs = _canonical_inspect_npz_headers(raw, allow_object=True)
                object_members = sorted(f"{k}.npy" for k, (_, _, dt) in hdrs.items() if dt.hasobject)
            except Exception:
                key = msg.split(":", 1)[1].strip()
                object_members = [f"{key}.npy"] if key else []
            return VerificationError(
                "npz_object_dtype_forbidden",
                f"NPZ archive {label!r} contains forbidden dtype=object member(s): {object_members}",
                details={"label": label, "object_members": object_members},
            )
        if msg.startswith("oof_npz_invalid_input:"):
            return VerificationError("npz_invalid_input", msg, details={"label": label})
        if msg.startswith("oof_npz_invalid_zip:"):
            return VerificationError("npz_invalid_zip", msg, details={"label": label})
        if msg == "oof_npz_invalid_member:<empty>":
            return VerificationError("npz_empty", msg, details={"label": label})
        if msg.startswith("oof_npz_invalid_member:duplicate:"):
            member = msg.split(":", 2)[2]
            return VerificationError(
                "npz_duplicate_member",
                msg,
                details={"label": label, "member": member},
            )
        if msg.startswith("oof_npz_invalid_member:"):
            member = msg.split(":", 1)[1]
            return VerificationError(
                "npz_non_npy_member",
                msg,
                details={"label": label, "member": member},
            )
        if msg.startswith("oof_npz_invalid_npy_header:"):
            return VerificationError("npz_invalid_npy_header", msg, details={"label": label})
        if msg.startswith("oof_npz_legacy_header_mismatch:"):
            return VerificationError("npz_legacy_header_mismatch", msg, details={"label": label})
        if msg.startswith("oof_npz_legacy_not_ndarray:"):
            return VerificationError("npz_legacy_not_ndarray", msg, details={"label": label})
        if msg.startswith("oof_npz_legacy_shape_mismatch:"):
            return VerificationError("npz_legacy_shape_mismatch", msg, details={"label": label})
        if msg.startswith("oof_npz_legacy_non_str_element:"):
            return VerificationError("npz_legacy_non_string_element", msg, details={"label": label})
    return VerificationError("npz_read_array_failed", msg, details={"label": label})


def inspect_npz_headers(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
    *,
    allow_object: bool = False,
    label: str = "<npz>",
) -> dict[str, tuple[tuple[int, ...], bool, np.dtype]]:
    """Enforce F3 strict zip framing, then delegate to canonical `services.oof_npz_safe.inspect_npz_headers`."""
    raw = _read_npz_raw_bytes(raw_or_path)
    with _open_strict_zip(
        raw,
        label=label,
        invalid_zip_error_code="npz_invalid_zip",
        empty_error_code="npz_empty",
    ):
        pass
    try:
        return _canonical_inspect_npz_headers(raw, allow_object=allow_object)
    except (ValueError, pickle.UnpicklingError, zipfile.BadZipFile) as exc:
        raise _translate_canonical_oof_npz_error(exc, raw=raw, label=label) from exc


def load_oof_npz(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
    *,
    legacy: bool = False,
    label: str = "<npz>",
) -> dict[str, np.ndarray]:
    """Enforce F3 strict zip framing, then delegate to canonical `services.oof_npz_safe.load_oof_npz`."""
    raw = _read_npz_raw_bytes(raw_or_path)
    with _open_strict_zip(
        raw,
        label=label,
        invalid_zip_error_code="npz_invalid_zip",
        empty_error_code="npz_empty",
    ):
        pass
    try:
        return _canonical_load_oof_npz(raw, legacy=legacy)
    except (ValueError, pickle.UnpicklingError, zipfile.BadZipFile) as exc:
        raise _translate_canonical_oof_npz_error(exc, raw=raw, label=label) from exc


def _strict_json_loads(raw: bytes, *, label: str, member: str) -> Any:
    def _reject_constant(token: str) -> Any:
        raise ValueError(f"non-standard JSON constant {token!r}")

    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except Exception as exc:
        raise VerificationError(
            "artifact_nf_zip_invalid_json",
            f"Invalid JSON member {member!r} inside {label!r}: {exc}",
            details={"label": label, "member": member},
        ) from exc


def validate_pt_archive(
    path_or_bytes: Path | bytes | bytearray | memoryview,
    *,
    label: str = "<pt>",
    global_allowlist_fn: Any = is_allowed_torch_global,
    error_code_prefix: str = "artifact_pt",
) -> None:
    """Statically validate a PyTorch `.pt` zip archive via `pickletools.genops`."""
    with _open_strict_zip(
        path_or_bytes,
        label=label,
        invalid_zip_error_code=f"{error_code_prefix}_not_zip_archive",
    ) as zf:
        file_infos = _validate_zip_members_basic(zf, label=label)
        pkl_infos: list[zipfile.ZipInfo] = []
        saw_data_pkl = False

        for info in file_infos:
            member_name = info.filename
            suffix = Path(member_name).suffix.lower()
            if suffix in _DISALLOWED_INNER_ARCHIVE_EXTENSIONS or suffix == ".ckpt":
                raise VerificationError(
                    f"{error_code_prefix}_disallowed_member",
                    f"Disallowed inner member {member_name!r} inside {label!r}",
                    details={"label": label, "member": member_name},
                )
            if suffix == ".pkl":
                pkl_infos.append(info)
                if Path(member_name).name == "data.pkl":
                    saw_data_pkl = True

        if not saw_data_pkl:
            raise VerificationError(
                f"{error_code_prefix}_missing_data_pkl",
                f"PyTorch zip archive {label!r} missing required data.pkl member",
                details={"label": label},
            )

        for info in pkl_infos:
            member_label = f"{label}:{info.filename}"
            globals_found = scan_pickle_globals(
                zf.read(info),
                allow_persid=True,
                label=member_label,
            )
            forbidden = sorted({
                f"{mod}.{attr}"
                for mod, attr in globals_found
                if not global_allowlist_fn(mod, attr)
            })
            if forbidden:
                raise VerificationError(
                    f"{error_code_prefix}_forbidden_pickle_global",
                    f"Disallowed pickle global(s) in {member_label!r}: {forbidden}",
                    details={"label": label, "member": info.filename, "forbidden_globals": forbidden},
                )


def validate_nf_zip_archive(
    path_or_bytes: Path | bytes | bytearray | memoryview,
    *,
    label: str = "<nf-zip>",
) -> None:
    """Validate a NeuralForecast `.zip` artifact strictly against `nf-safetensors-v1`.

    Aligned with `ml-service/app/nf_artifact_safe.py::_load_v1_safetensors_zip` (SPEC r3 §4.3):
    - Zero `.pkl`, `.ckpt`, `.txt`, or any non-`.json`/non-`.safetensors` member.
    - Must include `manifest.json`, `alias_to_model.json`, and `configuration.json`.
    - `manifest.json` must declare `format_version == "nf-safetensors-v1"` and a non-empty
      `models` list whose entries reference existing, paired `hparams_path` (`.json`)
      and `weights_path` (`.safetensors`).
    """
    with _open_strict_zip(
        path_or_bytes,
        label=label,
        invalid_zip_error_code="artifact_nf_zip_invalid",
    ) as zf:
        file_infos = _validate_zip_members_basic(zf, label=label, allow_dirs=False)
        members: dict[str, zipfile.ZipInfo] = {}
        json_infos: list[zipfile.ZipInfo] = []
        safetensors_infos: list[zipfile.ZipInfo] = []

        for info in file_infos:
            member_name = info.filename
            if not (member_name.endswith(".json") or member_name.endswith(".safetensors")):
                raise VerificationError(
                    "artifact_nf_zip_disallowed_member",
                    f"Disallowed member {member_name!r} inside NF nf-safetensors-v1 archive {label!r}",
                    details={"label": label, "member": member_name},
                )
            members[member_name] = info
            if member_name.endswith(".json"):
                json_infos.append(info)
            else:
                safetensors_infos.append(info)

        for required in _NF_REQUIRED_ROOT_MEMBERS:
            if required not in members:
                raise VerificationError(
                    "artifact_nf_zip_missing_member",
                    f"NF archive {label!r} missing required nf-safetensors-v1 member {required!r}",
                    details={"label": label, "missing_member": required},
                )

        parsed_json: dict[str, Any] = {}
        for info in json_infos:
            parsed_json[info.filename] = _strict_json_loads(
                zf.read(info),
                label=label,
                member=info.filename,
            )

        safetensors_headers: dict[str, dict[str, Any]] = {}
        for info in safetensors_infos:
            safetensors_headers[info.filename] = validate_safetensors_bytes(
                zf.read(info),
                label=f"{label}:{info.filename}",
            )

        manifest = parsed_json["manifest.json"]
        if not isinstance(manifest, dict):
            raise VerificationError(
                "artifact_nf_zip_invalid_manifest",
                f"manifest.json in {label!r} must be a JSON object",
                details={"label": label},
            )
        format_version = manifest.get("format_version")
        if format_version != NF_SAFETENSORS_FORMAT_VERSION:
            raise VerificationError(
                "artifact_nf_zip_invalid_format_version",
                f"NF archive {label!r} format_version must be {NF_SAFETENSORS_FORMAT_VERSION!r}, got {format_version!r}",
                details={"label": label, "format_version": format_version},
            )

        if not isinstance(parsed_json["alias_to_model.json"], dict):
            raise VerificationError(
                "artifact_nf_zip_invalid_json",
                f"alias_to_model.json in {label!r} must be a JSON object",
                details={"label": label, "member": "alias_to_model.json"},
            )
        if not isinstance(parsed_json["configuration.json"], dict):
            raise VerificationError(
                "artifact_nf_zip_invalid_json",
                f"configuration.json in {label!r} must be a JSON object",
                details={"label": label, "member": "configuration.json"},
            )

        model_entries = manifest.get("models")
        if not isinstance(model_entries, list) or not model_entries:
            raise VerificationError(
                "artifact_nf_zip_invalid_manifest",
                f"manifest.json in {label!r} must contain a non-empty 'models' list",
                details={"label": label},
            )

        seen_hparams: set[str] = set()
        seen_weights: set[str] = set()
        for idx, entry in enumerate(model_entries):
            if not isinstance(entry, dict):
                raise VerificationError(
                    "artifact_nf_zip_invalid_manifest",
                    f"manifest.json models[{idx}] in {label!r} must be an object",
                    details={"label": label, "index": idx},
                )
            model_class = str(entry.get("model_class") or "").strip().lower()
            if model_class not in ALLOWED_NF_MODEL_CLASS_NAMES:
                raise VerificationError(
                    "artifact_nf_zip_unsupported_model_class",
                    f"Unsupported model_class {model_class!r} in {label!r} manifest models[{idx}]",
                    details={"label": label, "index": idx, "model_class": model_class},
                )
            hparams_path = entry.get("hparams_path")
            weights_path = entry.get("weights_path")
            if (
                not isinstance(hparams_path, str)
                or not hparams_path.endswith(".json")
                or hparams_path not in members
            ):
                raise VerificationError(
                    "artifact_nf_zip_missing_model_pair",
                    f"manifest.json models[{idx}] hparams_path {hparams_path!r} missing in {label!r}",
                    details={"label": label, "index": idx, "hparams_path": hparams_path},
                )
            if (
                not isinstance(weights_path, str)
                or not weights_path.endswith(".safetensors")
                or weights_path not in members
            ):
                raise VerificationError(
                    "artifact_nf_zip_missing_model_pair",
                    f"manifest.json models[{idx}] weights_path {weights_path!r} missing in {label!r}",
                    details={"label": label, "index": idx, "weights_path": weights_path},
                )
            if hparams_path in seen_hparams or weights_path in seen_weights:
                raise VerificationError(
                    "artifact_nf_zip_invalid_manifest",
                    f"Duplicate hparams_path/weights_path in {label!r} manifest models[{idx}]",
                    details={"label": label, "index": idx, "hparams_path": hparams_path, "weights_path": weights_path},
                )
            if not isinstance(parsed_json[hparams_path], dict):
                raise VerificationError(
                    "artifact_nf_zip_invalid_json",
                    f"Model hparams {hparams_path!r} in {label!r} must be a JSON object",
                    details={"label": label, "member": hparams_path},
                )
            expected_tensors = entry.get("tensor_count")
            if expected_tensors is not None:
                actual_tensors = sum(1 for k in safetensors_headers[weights_path] if k != "__metadata__")
                if actual_tensors != int(expected_tensors):
                    raise VerificationError(
                        "artifact_nf_zip_tensor_count_mismatch",
                        f"Tensor count mismatch for {weights_path!r} in {label!r}: {actual_tensors} != {expected_tensors}",
                        details={"label": label, "member": weights_path, "actual": actual_tensors, "expected": int(expected_tensors)},
                    )
            seen_hparams.add(hparams_path)
            seen_weights.add(weights_path)

        declared_members = set(_NF_REQUIRED_ROOT_MEMBERS) | seen_hparams | seen_weights
        orphan_members = sorted(set(members) - declared_members)
        if orphan_members:
            raise VerificationError(
                "artifact_nf_zip_disallowed_member",
                f"Undeclared orphan member(s) inside NF archive {label!r}: {orphan_members}",
                details={"label": label, "orphan_members": orphan_members},
            )


def validate_artifact_extension(rel_path: str) -> str:
    """Validate file extension against M7 explicit deny-list and allow-list."""
    suffix = Path(rel_path).suffix.lower()
    if suffix in FORBIDDEN_ARTIFACT_EXTENSIONS:
        raise VerificationError(
            "artifact_forbidden_extension",
            f"Forbidden pickle/binary artifact extension {suffix!r} for {rel_path!r}",
            details={"path": rel_path, "extension": suffix},
        )
    if suffix not in ALLOWED_ARTIFACT_EXTENSIONS:
        raise VerificationError(
            "artifact_unsupported_extension",
            f"Unsupported artifact extension {suffix!r} for {rel_path!r}",
            details={"path": rel_path, "extension": suffix},
        )
    return suffix


def validate_artifact_file(file_path: Path, rel_path: str) -> None:
    """Run full M7 Artifact Format Gate on a single on-disk outbox file."""
    suffix = validate_artifact_extension(rel_path)
    path = Path(file_path)
    if not path.is_file():
        raise VerificationError(
            "artifact_file_missing",
            f"Artifact file missing on disk for M7 gate: {rel_path!r}",
            details={"path": rel_path},
        )

    if suffix == ".npz":
        inspect_npz_headers(path, allow_object=False, label=rel_path)
    elif suffix == ".pt":
        validate_pt_archive(path, label=rel_path)
    elif suffix == ".zip":
        validate_nf_zip_archive(path, label=rel_path)
    elif suffix == ".safetensors":
        validate_safetensors_bytes(path.read_bytes(), label=rel_path)
    elif suffix == ".txt":
        raw = path.read_bytes()
        if b"\x00" in raw:
            raise VerificationError(
                "artifact_txt_binary_forbidden",
                f"Text artifact {rel_path!r} contains NUL bytes",
                details={"path": rel_path},
            )
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise VerificationError(
                "artifact_txt_invalid_utf8",
                f"Text artifact {rel_path!r} is not valid UTF-8: {exc}",
                details={"path": rel_path},
            ) from exc
        lines = text.splitlines()
        first_line = lines[0] if lines else ""
        if "tree" not in first_line:
            raise VerificationError(
                "artifact_txt_invalid_header",
                f"Text artifact {rel_path!r} first line must contain 'tree' (LightGBM model_to_string format)",
                details={"path": rel_path, "first_line": first_line[:80]},
            )
    elif suffix == ".json":
        try:
            json.loads(path.read_bytes().decode("utf-8"))
        except Exception as exc:
            raise VerificationError(
                "artifact_json_invalid",
                f"JSON artifact {rel_path!r} is not valid UTF-8 JSON: {exc}",
                details={"path": rel_path},
            ) from exc
    elif suffix == ".parquet":
        raw = path.read_bytes()
        if len(raw) < 12 or raw[:4] != b"PAR1" or raw[-4:] != b"PAR1":
            raise VerificationError(
                "artifact_parquet_invalid",
                f"Parquet artifact {rel_path!r} missing PAR1 magic bytes",
                details={"path": rel_path},
            )


def validate_outbox_artifact_formats(
    outbox_dir: Path,
    rel_paths: Iterable[str],
    *,
    inline_paths: Iterable[str] = (),
) -> None:
    """Run M7 Artifact Format Gate across all files in a local outbox."""
    root = Path(outbox_dir).resolve()
    inline_set = set(inline_paths)
    for rel in sorted(set(rel_paths)):
        validate_artifact_extension(rel)
        candidate = (root / rel).resolve()
        try:
            candidate.relative_to(root)
        except ValueError as exc:
            raise VerificationError("invalid_relative_path", f"Path escapes outbox_dir: {rel}") from exc
        if rel in inline_set and not candidate.is_file():
            continue
        validate_artifact_file(candidate, rel)
