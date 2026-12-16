"""Safe, pickle-free `.npz` reader implementing Card #715 SA Q1 B3 & M6.

- Uses only `allow_pickle=False` for standard array reads; never invokes numpy unpickling.
- Eagerly inspects EVERY `.npy` member header in the zip archive BEFORE loading
  or returning any array (M6: prevents lazy-load bypass when only `metadata` is read).
- Rejects non-`.npy` members, directory entries, empty archives, and duplicate member names.
- Strict mode (`legacy=False`, mandatory for all Colab candidates):
  * Rejects ANY member whose `.npy` header has `dtype.hasobject == True`
    (`npz_object_dtype_forbidden`).
  * Loads all arrays with `np.lib.format.read_array(fp, allow_pickle=False)`.
- Legacy mode (`legacy=True`, strictly for reading historical pre-C13 Modal references):
  * Pre-scans object-array pickle bytes statically with `pickletools.genops`
    (blocking `EXT*`, `PERSID*`, trailing bytes, and any non-whitelisted global).
  * Unpickles via a restricted `pickle.Unpickler` allowing ONLY:
      - `numpy.core.multiarray._reconstruct`
      - `numpy._core.multiarray._reconstruct`
      - `numpy.ndarray`
      - `numpy.dtype`
  * Verifies EVERY element is strictly `str` (`type(el) is str`) and converts the
    resulting array to fixed-width Unicode (`<U`).
"""
from __future__ import annotations

import io
import logging
import pickle
import pickletools
import struct
import zipfile
from pathlib import Path
from typing import Any

import numpy as np
from numpy.lib import format as npy_format

from .common import VerificationError

logger = logging.getLogger(__name__)

_NUMPY_RECONSTRUCT = (
    getattr(getattr(np, "_core", None), "multiarray", None)
    or np.core.multiarray
)._reconstruct

LEGACY_ALLOWED_PICKLE_GLOBALS: dict[tuple[str, str], Any] = {
    ("numpy.core.multiarray", "_reconstruct"): _NUMPY_RECONSTRUCT,
    ("numpy._core.multiarray", "_reconstruct"): _NUMPY_RECONSTRUCT,
    ("numpy", "ndarray"): np.ndarray,
    ("numpy", "dtype"): np.dtype,
}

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


def is_colab_cohort_manifest(manifest: dict[str, Any] | None) -> bool | None:
    """Return True if cohort manifest producer is `'colab'`, False if `'modal'`, else None (R5d)."""
    if not isinstance(manifest, dict):
        return None
    candidates: list[Any] = [manifest.get("producer")]
    dispatch = manifest.get("dispatch")
    if isinstance(dispatch, dict):
        candidates.append(dispatch.get("producer"))
    orchestrator_result = manifest.get("orchestrator_result")
    if isinstance(orchestrator_result, dict):
        candidates.append(orchestrator_result.get("producer"))
    for raw_producer in candidates:
        if raw_producer is None:
            continue
        producer = str(raw_producer).strip().lower()
        if not producer:
            continue
        if producer == "colab":
            return True
        if producer == "modal":
            return False
    return None


def resolve_oof_legacy_mode(manifest: dict[str, Any] | None, *, context: str = "") -> bool:
    """Resolve `legacy` flag for `load_oof_npz` from cohort manifest producer (R5d).

    - `producer == "colab"` -> `legacy=False` (strict)
    - `producer == "modal"` -> `legacy=True` (safe restricted legacy)
    - unknown / missing     -> `legacy=True` + warning (safe fallback; never executes arbitrary code)
    """
    is_colab = is_colab_cohort_manifest(manifest)
    if is_colab is True:
        return False
    if is_colab is False:
        return True
    cohort_id = manifest.get("cohort_id") if isinstance(manifest, dict) else None
    logger.warning(
        "oof_npz_producer_unknown_fallback_legacy context=%s cohort_id=%s",
        context or "unspecified",
        cohort_id,
    )
    return True


_ZIP_LOCAL_HEADER_SIG = b"PK\x03\x04"
_ZIP_CENTRAL_DIR_SIG = b"PK\x01\x02"
_ZIP_EOCD_SIG = b"PK\x05\x06"
_ZIP64_EOCD_LOCATOR_SIG = b"PK\x06\x07"
_ZIP64_EOCD_SIG = b"PK\x06\x06"
_EOCD_MIN_SIZE = 22
_EOCD_MAX_COMMENT = 65535
_ZIP64_LOCATOR_SIZE = 20
_ZIP64_EOCD_MIN_SIZE = 56


def _extract_eocd_cd_bounds(raw: bytes) -> tuple[int, int, int] | None:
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


def _assert_strict_npz_zip_no_prefix(raw: bytes, zf: zipfile.ZipFile) -> None:
    infos = zf.infolist()
    if not infos:
        raise VerificationError("npz_empty", "NPZ archive contains no members")
    if raw[:4] != _ZIP_LOCAL_HEADER_SIG:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            "NPZ archive does not start with PK\\x03\\x04 at offset 0 (possible polyglot)",
            details={"magic_hex": raw[:4].hex()},
        )
    min_header_offset = min(info.header_offset for info in infos)
    if min_header_offset != 0:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            f"NPZ archive has non-zero first local header offset ({min_header_offset})",
            details={"min_header_offset": min_header_offset},
        )
    bounds = _extract_eocd_cd_bounds(raw)
    if bounds is None:
        raise VerificationError(
            "artifact_zip_prefixed_data",
            "NPZ archive failed strict EOCD central directory boundary validation",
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
                f"NPZ archive has central directory offset gap "
                f"(declared={declared_cd_offset}, actual={actual_cd_offset}, start_dir={zf.start_dir})"
            ),
            details={
                "declared_cd_offset": declared_cd_offset,
                "actual_cd_offset": actual_cd_offset,
                "start_dir": zf.start_dir,
            },
        )


def _open_zip_buffer(raw_or_path: bytes | bytearray | memoryview | Path | str | io.IOBase) -> io.BytesIO:
    if isinstance(raw_or_path, (Path, str)):
        return io.BytesIO(Path(raw_or_path).read_bytes())
    if isinstance(raw_or_path, (bytes, bytearray, memoryview)):
        return io.BytesIO(bytes(raw_or_path))
    if hasattr(raw_or_path, "read"):
        if hasattr(raw_or_path, "seek"):
            raw_or_path.seek(0)
        return io.BytesIO(raw_or_path.read())
    raise VerificationError("npz_invalid_input", f"Unsupported npz input type: {type(raw_or_path).__name__}")


def _read_npy_header(fp: Any, *, member_name: str) -> tuple[tuple[int, ...], bool, np.dtype]:
    try:
        version = npy_format.read_magic(fp)
        if version == (1, 0):
            shape, fortran_order, dtype = npy_format.read_array_header_1_0(fp)
        elif version == (2, 0):
            shape, fortran_order, dtype = npy_format.read_array_header_2_0(fp)
        else:
            shape, fortran_order, dtype = npy_format._read_array_header(fp, version)
    except Exception as exc:
        raise VerificationError(
            "npz_invalid_npy_header",
            f"Failed to parse .npy header for member {member_name!r}: {exc}",
            details={"member": member_name},
        ) from exc
    return tuple(int(dim) for dim in shape), bool(fortran_order), np.dtype(dtype)


def _scan_legacy_object_pickle_bytes(raw: bytes, *, member_name: str) -> None:
    """Static `pickletools.genops` guard executed BEFORE restricted unpickling."""
    stack: list[Any] = []
    memo: dict[int, Any] = {}
    saw_stop = False
    try:
        for op, arg, pos in pickletools.genops(raw):
            name = op.name
            if name in ("EXT1", "EXT2", "EXT4"):
                raise VerificationError(
                    "npz_legacy_forbidden_opcode",
                    f"Legacy object array {member_name!r} uses forbidden opcode {name}",
                    details={"member": member_name, "opcode": name},
                )
            if name in ("PERSID", "BINPERSID"):
                raise VerificationError(
                    "npz_legacy_forbidden_opcode",
                    f"Legacy object array {member_name!r} uses forbidden persistent id opcode {name}",
                    details={"member": member_name, "opcode": name},
                )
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
                if len(parts) != 2:
                    raise VerificationError(
                        "npz_legacy_invalid_global",
                        f"Malformed {name} argument in {member_name!r}",
                        details={"member": member_name},
                    )
                mod, attr = parts[0], parts[1]
                if (mod, attr) not in LEGACY_ALLOWED_PICKLE_GLOBALS:
                    raise VerificationError(
                        "npz_legacy_forbidden_global",
                        f"forbidden_global:{mod}.{attr} in {member_name!r}",
                        details={"member": member_name, "global": f"{mod}.{attr}"},
                    )
                if name == "INST":
                    while stack and stack.pop() is not _MARK:
                        pass
                stack.append(_UNKNOWN)
            elif name == "STACK_GLOBAL":
                attr = stack.pop()
                mod = stack.pop()
                if type(mod) is not str or type(attr) is not str:
                    raise VerificationError(
                        "npz_legacy_unresolved_global",
                        f"Unresolved STACK_GLOBAL in {member_name!r}",
                        details={"member": member_name},
                    )
                if (mod, attr) not in LEGACY_ALLOWED_PICKLE_GLOBALS:
                    raise VerificationError(
                        "npz_legacy_forbidden_global",
                        f"forbidden_global:{mod}.{attr} in {member_name!r}",
                        details={"member": member_name, "global": f"{mod}.{attr}"},
                    )
                stack.append(_UNKNOWN)
            elif name == "STOP":
                saw_stop = True
                if pos + 1 < len(raw):
                    raise VerificationError(
                        "npz_legacy_trailing_pickle_bytes",
                        f"Trailing bytes after STOP in legacy object array {member_name!r}",
                        details={"member": member_name},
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
            "npz_legacy_malformed_pickle",
            f"Malformed pickle stream in {member_name!r}: {exc}",
            details={"member": member_name},
        ) from exc

    if not saw_stop:
        raise VerificationError(
            "npz_legacy_malformed_pickle",
            f"Pickle stream missing STOP opcode in {member_name!r}",
            details={"member": member_name},
        )


class _RestrictedStringArrayUnpickler(pickle.Unpickler):
    """Unpickler restricted strictly to numpy object string-array reconstruction."""

    def __init__(self, file_obj: io.BytesIO, *, member_name: str) -> None:
        super().__init__(file_obj)
        self._member_name = member_name

    def find_class(self, module: str, name: str) -> Any:
        key = (str(module), str(name))
        resolved = LEGACY_ALLOWED_PICKLE_GLOBALS.get(key)
        if resolved is None:
            raise VerificationError(
                "npz_legacy_forbidden_global",
                f"forbidden_global:{module}.{name} in {self._member_name!r}",
                details={"member": self._member_name, "global": f"{module}.{name}"},
            )
        return resolved

    def persistent_load(self, pid: Any) -> Any:
        raise VerificationError(
            "npz_legacy_forbidden_opcode",
            f"Persistent ID load disallowed in legacy object array {self._member_name!r}",
            details={"member": self._member_name},
        )


def _load_legacy_string_object_array(
    raw_npy_bytes: bytes,
    *,
    member_name: str,
    expected_shape: tuple[int, ...],
) -> np.ndarray:
    stream = io.BytesIO(raw_npy_bytes)
    header_shape, _, dtype = _read_npy_header(stream, member_name=member_name)
    if not dtype.hasobject or header_shape != expected_shape:
        raise VerificationError(
            "npz_legacy_header_mismatch",
            f"Legacy object array header mismatch for {member_name!r}",
            details={"member": member_name},
        )
    pickle_bytes = stream.read()
    _scan_legacy_object_pickle_bytes(pickle_bytes, member_name=member_name)
    try:
        obj = _RestrictedStringArrayUnpickler(io.BytesIO(pickle_bytes), member_name=member_name).load()
    except VerificationError:
        raise
    except Exception as exc:
        raise VerificationError(
            "npz_legacy_unpickle_failed",
            f"Restricted unpickling failed for {member_name!r}: {exc}",
            details={"member": member_name},
        ) from exc

    if not isinstance(obj, np.ndarray):
        raise VerificationError(
            "npz_legacy_not_ndarray",
            f"Legacy member {member_name!r} did not unpickle to numpy.ndarray",
            details={"member": member_name, "type": type(obj).__name__},
        )
    if tuple(obj.shape) != expected_shape:
        raise VerificationError(
            "npz_legacy_shape_mismatch",
            f"Legacy member {member_name!r} shape {obj.shape} != header shape {expected_shape}",
            details={"member": member_name, "actual_shape": list(obj.shape), "expected_shape": list(expected_shape)},
        )

    for element in obj.flat:
        if type(element) is not str:
            raise VerificationError(
                "npz_legacy_non_string_element",
                f"Legacy object array {member_name!r} contains non-str element ({type(element).__name__})",
                details={"member": member_name, "element_type": type(element).__name__},
            )

    if obj.ndim == 0:
        return np.array(obj.item(), dtype=str)
    if obj.size == 0:
        return np.empty(expected_shape, dtype="<U1")
    return np.asarray(obj.tolist(), dtype=str)


def _inspect_zip_headers(
    zf: zipfile.ZipFile,
    *,
    allow_object: bool,
) -> dict[str, tuple[zipfile.ZipInfo, tuple[int, ...], np.dtype]]:
    infos = zf.infolist()
    if not infos:
        raise VerificationError("npz_empty", "NPZ archive contains no members")

    seen_names: set[str] = set()
    parsed: dict[str, tuple[zipfile.ZipInfo, tuple[int, ...], np.dtype]] = {}
    object_members: list[str] = []

    for info in infos:
        name = info.filename
        if info.is_dir() or not name.endswith(".npy") or "/" in name or "\\" in name or name in {".", "..", ".npy"}:
            raise VerificationError(
                "npz_non_npy_member",
                f"NPZ archive contains disallowed non-.npy member: {name!r}",
                details={"member": name},
            )
        if name in seen_names:
            raise VerificationError(
                "npz_duplicate_member",
                f"NPZ archive contains duplicate member: {name!r}",
                details={"member": name},
            )
        seen_names.add(name)
        with zf.open(info, "r") as fp:
            shape, _, dtype = _read_npy_header(fp, member_name=name)
        if dtype.hasobject:
            object_members.append(name)
        parsed[name] = (info, shape, dtype)

    if object_members and not allow_object:
        raise VerificationError(
            "npz_object_dtype_forbidden",
            f"NPZ archive contains forbidden dtype=object member(s): {sorted(object_members)}",
            details={"object_members": sorted(object_members)},
        )
    return parsed


def inspect_npz_headers(
    raw_or_path: bytes | bytearray | memoryview | Path | str | io.IOBase,
    *,
    allow_object: bool = False,
) -> dict[str, tuple[tuple[int, ...], np.dtype]]:
    """Inspect EVERY `.npy` member header in a `.npz` archive (eager, fail-closed)."""
    buf = _open_zip_buffer(raw_or_path)
    raw = buf.getvalue()
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            _assert_strict_npz_zip_no_prefix(raw, zf)
            parsed = _inspect_zip_headers(zf, allow_object=allow_object)
    except VerificationError:
        raise
    except zipfile.BadZipFile as exc:
        raise VerificationError("npz_invalid_zip", f"Not a valid .npz zip archive: {exc}") from exc
    return {name[:-4]: (shape, dtype) for name, (_, shape, dtype) in parsed.items()}


def load_oof_npz(
    raw_or_path: bytes | bytearray | memoryview | Path | str | io.IOBase,
    *,
    legacy: bool = False,
) -> dict[str, np.ndarray]:
    """Load all arrays from an OOF `.npz` safely (never calls numpy unpickling).

    Inspects EVERY member's `.npy` header first (M6), then eagerly loads every
    member before returning a `dict[str, np.ndarray]`.
    """
    buf = _open_zip_buffer(raw_or_path)
    raw = buf.getvalue()
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            _assert_strict_npz_zip_no_prefix(raw, zf)
            # Phase 1 (M6): Eagerly inspect ALL member headers BEFORE reading any array!
            parsed = _inspect_zip_headers(zf, allow_object=legacy)

            # Phase 2: Load every member safely.
            arrays: dict[str, np.ndarray] = {}
            for member_name, (info, shape, dtype) in parsed.items():
                key = member_name[:-4]
                if dtype.hasobject:
                    raw_member = zf.read(info)
                    arrays[key] = _load_legacy_string_object_array(
                        raw_member,
                        member_name=member_name,
                        expected_shape=shape,
                    )
                else:
                    with zf.open(info, "r") as fp:
                        try:
                            arr = npy_format.read_array(fp, allow_pickle=False)
                        except Exception as exc:
                            raise VerificationError(
                                "npz_read_array_failed",
                                f"Failed to read non-object array {member_name!r}: {exc}",
                                details={"member": member_name},
                            ) from exc
                    if arr.dtype.hasobject:
                        raise VerificationError(
                            "npz_object_dtype_forbidden",
                            f"Array {member_name!r} unexpectedly produced object dtype",
                            details={"member": member_name},
                        )
                    arrays[key] = arr
    except VerificationError:
        raise
    except zipfile.BadZipFile as exc:
        raise VerificationError("npz_invalid_zip", f"Not a valid .npz zip archive: {exc}") from exc
    return arrays
