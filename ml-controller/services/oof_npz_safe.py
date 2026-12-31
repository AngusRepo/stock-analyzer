"""Safe, pickle-free `.npz` reader implementing Card #715 (SPEC r3 Q1 B3 / M6 / R2 / R5d).

Single canonical implementation shared byte-identically between:
  - `ml-controller/services/oof_npz_safe.py` (canonical)
  - `ml-service/app/oof_npz_safe.py` (byte-identical mirror)

Dependencies: Python standard library + `numpy` only.

Security properties:
- Never calls `np.load(..., allow_pickle=True)`.
- Eagerly inspects EVERY `.npy` member header in the zip archive BEFORE loading
  or returning any array (M6: prevents lazy-load bypass when only `metadata` is read).
- Rejects empty archives, directories, path traversal (`/`, `\\`, `..`), non-`.npy`
  members, and duplicate member names.
- Strict mode (`legacy=False`, mandatory for all Colab candidates & new writes):
  * Rejects ANY member whose `.npy` header has `dtype.hasobject == True`
    (`ValueError("npz_object_dtype_forbidden:<key>")`).
  * Loads all arrays with `numpy.lib.format.read_array(fp, allow_pickle=False)`.
- Legacy mode (`legacy=True`, for reading historical pre-C13 Modal OOF `.npz` files):
  * Layer 1: Static `pickletools.genops` pre-scan blocking `EXT1/2/4`, `PERSID/BINPERSID`,
    unresolved `STACK_GLOBAL`, missing `STOP`, trailing bytes after `STOP`, and any
    `GLOBAL`/`INST`/`STACK_GLOBAL` outside the 4-entry NumPy allowlist.
  * Layer 2: Restricted `pickle.Unpickler` allowing ONLY:
      - `numpy.core.multiarray._reconstruct`
      - `numpy._core.multiarray._reconstruct`
      - `numpy.ndarray`
      - `numpy.dtype`
  * Verifies the unpickled object is `np.ndarray` matching the header shape, every
    element satisfies `type(el) is str` (excluding `str` subclasses), and converts
    to fixed-width Unicode (`<U`).
"""
from __future__ import annotations

import io
import logging
import os
import pickle
import pickletools
import zipfile
from pathlib import Path
from typing import Any, Collection

import numpy as np
from numpy.lib import format as npy_format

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

# Strict pickle opcode allowlist for sequence_records_v3 object arrays:
# allows ONLY NumPy ndarray reconstruction (via the 4 allowlisted globals) and plain
# dict / list / tuple / str / bytes / int / float / bool / None construction.
# Explicitly excludes EXT1/2/4, PERSID/BINPERSID, INST, OBJ, NEWOBJ, NEWOBJ_EX, etc.
_SEQUENCE_RECORD_ALLOWED_OPCODES = frozenset({
    "PROTO",
    "FRAME",
    "STOP",
    "MARK",
    "POP",
    "POP_MARK",
    "DUP",
    "GET",
    "BINGET",
    "LONG_BINGET",
    "PUT",
    "BINPUT",
    "LONG_BINPUT",
    "MEMOIZE",
    "NONE",
    "NEWTRUE",
    "NEWFALSE",
    "INT",
    "BININT",
    "BININT1",
    "BININT2",
    "LONG",
    "LONG1",
    "LONG4",
    "FLOAT",
    "BINFLOAT",
    "STRING",
    "BINSTRING",
    "SHORT_BINSTRING",
    "UNICODE",
    "SHORT_BINUNICODE",
    "BINUNICODE",
    "BINUNICODE8",
    "BINBYTES",
    "SHORT_BINBYTES",
    "BINBYTES8",
    "EMPTY_LIST",
    "LIST",
    "APPEND",
    "APPENDS",
    "EMPTY_TUPLE",
    "TUPLE",
    "TUPLE1",
    "TUPLE2",
    "TUPLE3",
    "EMPTY_DICT",
    "DICT",
    "SETITEM",
    "SETITEMS",
    "GLOBAL",
    "STACK_GLOBAL",
    "REDUCE",
    "BUILD",
})
_PLAIN_SEQUENCE_SCALAR_TYPES = (str, int, float, bool, type(None))
_SEQUENCE_MAX_NESTING_DEPTH = 16


def as_unicode_array(values: Any) -> np.ndarray:
    """Convert a 1-D sequence of text-like values to fixed-width Unicode (`<U`), never `dtype=object`."""
    if isinstance(values, np.ndarray):
        flat = values.reshape(-1).tolist()
    else:
        flat = list(values)
    if not flat:
        return np.asarray([], dtype="<U1")
    return np.asarray([str(item) for item in flat], dtype=str)


def is_colab_cohort_manifest(manifest: dict[str, Any] | None) -> bool | None:
    """Return True if top-level manifest `producer` is `'colab'`, False if `'modal'`, else None (R5d).

    R5d single-owner rule: reads ONLY top-level `manifest.get("producer")`; never falls back to
    unsigned nested records such as `dispatch.producer` or `orchestrator_result.producer`.
    """
    if not isinstance(manifest, dict):
        return None
    raw_producer = manifest.get("producer")
    if not isinstance(raw_producer, str):
        return None
    producer = raw_producer.strip().lower()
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


def _open_zip_buffer(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
) -> io.BytesIO:
    if isinstance(raw_or_path, (os.PathLike, str)):
        return io.BytesIO(Path(raw_or_path).read_bytes())
    if isinstance(raw_or_path, (bytes, bytearray, memoryview)):
        return io.BytesIO(bytes(raw_or_path))
    if hasattr(raw_or_path, "read"):
        if hasattr(raw_or_path, "seek"):
            raw_or_path.seek(0)
        return io.BytesIO(raw_or_path.read())
    raise ValueError(f"oof_npz_invalid_input:{type(raw_or_path).__name__}")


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
        raise ValueError(f"oof_npz_invalid_npy_header:{member_name}:{exc}") from exc
    return tuple(int(dim) for dim in shape), bool(fortran_order), np.dtype(dtype)


def _scan_legacy_object_pickle_bytes(
    raw: bytes,
    *,
    member_name: str,
    allowed_opcodes: frozenset[str] | None = None,
) -> None:
    """Static `pickletools.genops` guard executed BEFORE restricted unpickling."""
    stack: list[Any] = []
    memo: dict[int, Any] = {}
    saw_stop = False
    try:
        for op, arg, pos in pickletools.genops(raw):
            name = op.name
            if name in ("EXT1", "EXT2", "EXT4"):
                raise pickle.UnpicklingError(
                    f"forbidden_opcode:{name} in {member_name!r}"
                )
            if name in ("PERSID", "BINPERSID"):
                raise pickle.UnpicklingError(
                    f"forbidden_opcode:{name} in {member_name!r}"
                )
            if allowed_opcodes is not None and name not in allowed_opcodes:
                raise pickle.UnpicklingError(
                    f"forbidden_opcode:{name} in {member_name!r}"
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
                    raise pickle.UnpicklingError(
                        f"malformed_global:{name} in {member_name!r}"
                    )
                mod, attr = parts[0], parts[1]
                if (mod, attr) not in LEGACY_ALLOWED_PICKLE_GLOBALS:
                    raise pickle.UnpicklingError(
                        f"forbidden_global:{mod}.{attr}"
                    )
                if name == "INST":
                    while stack and stack.pop() is not _MARK:
                        pass
                stack.append(_UNKNOWN)
            elif name == "STACK_GLOBAL":
                attr = stack.pop()
                mod = stack.pop()
                if type(mod) is not str or type(attr) is not str:
                    raise pickle.UnpicklingError(
                        f"unresolved_stack_global in {member_name!r}"
                    )
                if (mod, attr) not in LEGACY_ALLOWED_PICKLE_GLOBALS:
                    raise pickle.UnpicklingError(
                        f"forbidden_global:{mod}.{attr}"
                    )
                stack.append(_UNKNOWN)
            elif name == "STOP":
                saw_stop = True
                if pos + 1 < len(raw):
                    raise pickle.UnpicklingError(
                        f"trailing_pickle_bytes in {member_name!r}"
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
    except pickle.UnpicklingError:
        raise
    except Exception as exc:
        raise pickle.UnpicklingError(
            f"malformed_pickle:{member_name}:{exc}"
        ) from exc

    if not saw_stop:
        raise pickle.UnpicklingError(
            f"missing_stop_opcode:{member_name}"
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
            raise pickle.UnpicklingError(f"forbidden_global:{module}.{name}")
        return resolved

    def persistent_load(self, pid: Any) -> Any:
        raise pickle.UnpicklingError(
            f"forbidden_persistent_load:{self._member_name}"
        )


def _load_legacy_string_object_array(
    raw_npy_bytes: bytes,
    *,
    member_name: str,
    expected_shape: tuple[int, ...],
) -> np.ndarray:
    key = member_name[:-4] if member_name.endswith(".npy") else member_name
    stream = io.BytesIO(raw_npy_bytes)
    header_shape, _, dtype = _read_npy_header(stream, member_name=member_name)
    if not dtype.hasobject or header_shape != expected_shape:
        raise ValueError(f"oof_npz_legacy_header_mismatch:{key}")
    pickle_bytes = stream.read()
    _scan_legacy_object_pickle_bytes(pickle_bytes, member_name=member_name)
    obj = _RestrictedStringArrayUnpickler(
        io.BytesIO(pickle_bytes),
        member_name=member_name,
    ).load()

    if not isinstance(obj, np.ndarray):
        raise ValueError(f"oof_npz_legacy_not_ndarray:{key}:{type(obj).__name__}")
    if tuple(obj.shape) != expected_shape:
        raise ValueError(
            f"oof_npz_legacy_shape_mismatch:{key}:{obj.shape}!={expected_shape}"
        )

    for element in obj.flat:
        if type(element) is not str:
            raise ValueError(
                f"oof_npz_legacy_non_str_element:{key}:{type(element).__name__}"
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
) -> dict[str, tuple[zipfile.ZipInfo, tuple[int, ...], bool, np.dtype]]:
    infos = zf.infolist()
    if not infos:
        raise ValueError("oof_npz_invalid_member:<empty>")

    seen_names: set[str] = set()
    parsed: dict[str, tuple[zipfile.ZipInfo, tuple[int, ...], bool, np.dtype]] = {}
    object_keys: list[str] = []

    for info in infos:
        name = info.filename
        if (
            info.is_dir()
            or not name.endswith(".npy")
            or "/" in name
            or "\\" in name
            or ".." in name
            or name in {".", "..", ".npy"}
        ):
            raise ValueError(f"oof_npz_invalid_member:{name}")
        if name in seen_names:
            raise ValueError(f"oof_npz_invalid_member:duplicate:{name}")
        seen_names.add(name)
        with zf.open(info, "r") as fp:
            shape, fortran_order, dtype = _read_npy_header(fp, member_name=name)
        if dtype.hasobject:
            object_keys.append(name[:-4])
        parsed[name] = (info, shape, fortran_order, dtype)

    if object_keys and not allow_object:
        first_key = sorted(object_keys)[0]
        raise ValueError(f"npz_object_dtype_forbidden:{first_key}")
    return parsed


def inspect_npz_headers(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
    *,
    allow_object: bool = False,
) -> dict[str, tuple[tuple[int, ...], bool, np.dtype]]:
    """Inspect EVERY `.npy` member header in a `.npz` archive (eager, fail-closed)."""
    buf = _open_zip_buffer(raw_or_path)
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            parsed = _inspect_zip_headers(zf, allow_object=allow_object)
    except zipfile.BadZipFile as exc:
        raise ValueError(f"oof_npz_invalid_zip:{exc}") from exc
    return {
        name[:-4]: (shape, fortran_order, dtype)
        for name, (_, shape, fortran_order, dtype) in parsed.items()
    }


def load_oof_npz(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
    *,
    legacy: bool = False,
    keys: Collection[str] | None = None,
) -> dict[str, np.ndarray]:
    """Load arrays from an OOF/prep `.npz` safely without calling `np.load(..., allow_pickle=True)`.

    Inspects EVERY member's `.npy` header first (M6), then eagerly loads either
    every member (`keys=None`) or strictly the requested `keys` subset before
    returning a `dict[str, np.ndarray]`.
    """
    wanted_keys: set[str] | None = None
    if keys is not None:
        wanted_keys = {str(k) for k in keys}
        if not wanted_keys:
            raise ValueError("oof_npz_keys_empty")
    buf = _open_zip_buffer(raw_or_path)
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            # Phase 1 (M6): Eagerly inspect ALL member headers BEFORE reading any array.
            parsed = _inspect_zip_headers(zf, allow_object=legacy)
            if wanted_keys is not None:
                available = {member_name[:-4] for member_name in parsed}
                missing = sorted(wanted_keys - available)
                if missing:
                    raise ValueError(f"oof_npz_missing_keys:{','.join(missing)}")

            # Phase 2: Eagerly load selected (or all) members safely.
            arrays: dict[str, np.ndarray] = {}
            for member_name, (info, shape, _fortran_order, dtype) in parsed.items():
                key = member_name[:-4]
                if wanted_keys is not None and key not in wanted_keys:
                    continue
                if dtype.hasobject:
                    raw_member = zf.read(info)
                    arrays[key] = _load_legacy_string_object_array(
                        raw_member,
                        member_name=member_name,
                        expected_shape=shape,
                    )
                else:
                    with zf.open(info, "r") as fp:
                        arr = npy_format.read_array(fp, allow_pickle=False)
                    if arr.dtype.hasobject:
                        raise ValueError(f"npz_object_dtype_forbidden:{key}")
                    arrays[key] = arr
    except zipfile.BadZipFile as exc:
        raise ValueError(f"oof_npz_invalid_zip:{exc}") from exc
    return arrays


def _validate_plain_sequence_value(
    value: Any,
    *,
    member_name: str,
    depth: int = 0,
) -> None:
    """Recursively verify value uses ONLY exact built-in plain dict/list/tuple/str/int/float/bool/None."""
    if depth > _SEQUENCE_MAX_NESTING_DEPTH:
        raise ValueError(f"oof_npz_sequence_nesting_too_deep:{member_name}")
    val_type = type(value)
    if val_type in _PLAIN_SEQUENCE_SCALAR_TYPES:
        return
    if val_type is list or val_type is tuple:
        for item in value:
            _validate_plain_sequence_value(item, member_name=member_name, depth=depth + 1)
        return
    if val_type is dict:
        for k, v in value.items():
            if type(k) is not str:
                raise ValueError(
                    f"oof_npz_sequence_non_str_dict_key:{member_name}:{type(k).__name__}"
                )
            _validate_plain_sequence_value(v, member_name=member_name, depth=depth + 1)
        return
    raise ValueError(f"oof_npz_sequence_forbidden_type:{member_name}:{val_type.__name__}")


def _load_sequence_records_object_array(
    raw_npy_bytes: bytes,
    *,
    member_name: str,
    expected_shape: tuple[int, ...],
) -> list[dict[str, Any]]:
    key = member_name[:-4] if member_name.endswith(".npy") else member_name
    stream = io.BytesIO(raw_npy_bytes)
    header_shape, _, dtype = _read_npy_header(stream, member_name=member_name)
    if not dtype.hasobject or header_shape != expected_shape or len(expected_shape) != 1:
        raise ValueError(f"oof_npz_sequence_header_mismatch:{key}")
    pickle_bytes = stream.read()
    _scan_legacy_object_pickle_bytes(
        pickle_bytes,
        member_name=member_name,
        allowed_opcodes=_SEQUENCE_RECORD_ALLOWED_OPCODES,
    )
    obj = _RestrictedStringArrayUnpickler(
        io.BytesIO(pickle_bytes),
        member_name=member_name,
    ).load()

    if not isinstance(obj, np.ndarray):
        raise ValueError(f"oof_npz_sequence_not_ndarray:{key}:{type(obj).__name__}")
    if tuple(obj.shape) != expected_shape or obj.ndim != 1:
        raise ValueError(
            f"oof_npz_sequence_shape_mismatch:{key}:{obj.shape}!={expected_shape}"
        )

    records: list[dict[str, Any]] = []
    for element in obj.tolist():
        if type(element) is not dict:
            raise ValueError(
                f"oof_npz_sequence_non_dict_element:{key}:{type(element).__name__}"
            )
        _validate_plain_sequence_value(element, member_name=member_name, depth=0)
        records.append(element)
    return records


def load_sequence_records_npz(
    raw_or_path: bytes | bytearray | memoryview | os.PathLike[str] | str | io.IOBase,
    *,
    key: str = "sequence_records",
) -> list[dict[str, Any]]:
    """Load `sequence_records` from a Modal `sequence_records_v3` `.npz` via restricted deserialization.

    Security guarantees:
    - Never calls `np.load(..., allow_pickle=True)`.
    - Eagerly inspects EVERY zip member name & `.npy` header first (M6).
    - Static `pickletools.genops` scan enforces strict opcode allowlist and the 4 NumPy reconstruct globals.
    - Runtime `_RestrictedStringArrayUnpickler` enforces the exact same 4 globals and blocks `persistent_load`.
    - Recursively validates every record is an exact `dict` containing ONLY exact built-in
      `dict` / `list` / `tuple` / `str` / `int` / `float` / `bool` / `None` (no subclasses or callables).
    """
    member_name = f"{key}.npy"
    buf = _open_zip_buffer(raw_or_path)
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            parsed = _inspect_zip_headers(zf, allow_object=True)
            if member_name not in parsed:
                raise ValueError(f"oof_npz_missing_keys:{key}")
            info, shape, _fortran_order, dtype = parsed[member_name]
            if dtype.hasobject:
                raw_member = zf.read(info)
                return _load_sequence_records_object_array(
                    raw_member,
                    member_name=member_name,
                    expected_shape=shape,
                )
            with zf.open(info, "r") as fp:
                arr = npy_format.read_array(fp, allow_pickle=False)
            if arr.size == 0:
                return []
            raise ValueError(f"oof_npz_sequence_invalid_dtype:{key}:{arr.dtype}")
    except zipfile.BadZipFile as exc:
        raise ValueError(f"oof_npz_invalid_zip:{exc}") from exc
