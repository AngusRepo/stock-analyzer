"""M7 Artifact Format Gate (Card #715 SA定案): zero untrusted executable pickle in Colab outbox.

Enforces:
- Explicitly rejects `.joblib`, `.pkl`, `.pickle`, `.ckpt`, `.bin`
  (automatically blocking `hmm_detector.joblib` and legacy pickle model artifacts).
- `.npz`: inspects EVERY `.npy` member header via `oof_npz_safe.inspect_npz_headers`
  and rejects any `dtype.hasobject` member.
- `.pt`: statically scans zip `data.pkl` (and all `.pkl` members) with `pickletools.genops`
  WITHOUT importing `torch` or executing any code; allows ONLY the PyTorch tensor
  reconstruction whitelist (`weights_only` equivalent).
- NF `.zip`: accepts ONLY:
  (a) Pickle-free safetensors format (`weights.safetensors` / `*.safetensors` + `.json`,
      0 `.pkl`/`.ckpt` members), OR
  (b) Transitional verified format (every `.pkl` member has 0 GLOBAL/STACK_GLOBAL/INST
      opcodes; every `.ckpt` zip member's `.pkl` entries contain ONLY PyTorch tensor
      whitelist + `neuralforecast.losses.pytorch.*`).
- `.txt`: valid UTF-8 text without NUL bytes (LightGBM `booster_.model_to_string()`).
- `.json`: valid UTF-8 JSON.
- `.safetensors`: valid safetensors uint64 header length + JSON header.
- `.parquet`: valid `PAR1` header & footer magic bytes.
"""
from __future__ import annotations

import io
import json
import pickletools
import struct
import zipfile
from pathlib import Path
from typing import Any, Iterable

from .common import VerificationError
from .oof_npz_safe import inspect_npz_headers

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

_NF_LOSS_MODULE = "neuralforecast.losses.pytorch"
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


def is_allowed_nf_ckpt_global(module: str, name: str) -> bool:
    """Return True iff `(module, name)` is allowed inside a transitional NeuralForecast `.ckpt`."""
    if is_allowed_torch_global(module, name):
        return True
    mod = str(module)
    attr = str(name)
    return mod == _NF_LOSS_MODULE and attr.isidentifier() and not attr.startswith("_")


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


def _validate_zip_members_basic(zf: zipfile.ZipFile, *, label: str) -> list[zipfile.ZipInfo]:
    infos = zf.infolist()
    if not infos:
        raise VerificationError("artifact_zip_empty", f"Zip archive {label!r} is empty", details={"label": label})
    seen: set[str] = set()
    file_infos: list[zipfile.ZipInfo] = []
    for info in infos:
        name = info.filename
        if name.startswith("/") or "\\" in name or ".." in name.split("/"):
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
        if not info.is_dir():
            file_infos.append(info)
    if not file_infos:
        raise VerificationError("artifact_zip_empty", f"Zip archive {label!r} has no file entries", details={"label": label})
    return file_infos


def validate_safetensors_bytes(raw: bytes, *, label: str = "<safetensors>") -> None:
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


def _as_zip_bytes_io(path_or_bytes: Path | bytes | bytearray | memoryview) -> io.BytesIO:
    if isinstance(path_or_bytes, Path):
        return io.BytesIO(path_or_bytes.read_bytes())
    return io.BytesIO(bytes(path_or_bytes))


def validate_pt_archive(
    path_or_bytes: Path | bytes | bytearray | memoryview,
    *,
    label: str = "<pt>",
    global_allowlist_fn: Any = is_allowed_torch_global,
    error_code_prefix: str = "artifact_pt",
) -> None:
    """Statically validate a PyTorch `.pt` (or `.ckpt`) zip archive via `pickletools.genops`."""
    buf = _as_zip_bytes_io(path_or_bytes)
    try:
        with zipfile.ZipFile(buf, "r") as zf:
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
    except VerificationError:
        raise
    except zipfile.BadZipFile as exc:
        raise VerificationError(
            f"{error_code_prefix}_not_zip_archive",
            f"{label!r} is not a valid PyTorch zip archive: {exc}",
            details={"label": label},
        ) from exc


def validate_nf_zip_archive(
    path_or_bytes: Path | bytes | bytearray | memoryview,
    *,
    label: str = "<nf-zip>",
) -> None:
    """Validate a NeuralForecast `.zip` artifact against both allowed M7 formats.

    Allowed formats:
    (a) Pickle-free format: `*.safetensors` (e.g. `weights.safetensors`) + `.json`,
        with ZERO `.pkl` and ZERO `.ckpt` members.
    (b) Transitional verified format: contains `.ckpt` member(s), every `.pkl` member
        has 0 globals, and every `.ckpt` zip member's `.pkl` entries contain ONLY
        PyTorch tensor whitelist + `neuralforecast.losses.pytorch.*`.
    """
    buf = _as_zip_bytes_io(path_or_bytes)
    try:
        with zipfile.ZipFile(buf, "r") as zf:
            file_infos = _validate_zip_members_basic(zf, label=label)
            pkl_infos: list[zipfile.ZipInfo] = []
            ckpt_infos: list[zipfile.ZipInfo] = []
            safetensors_infos: list[zipfile.ZipInfo] = []
            json_infos: list[zipfile.ZipInfo] = []
            other_suffixes: list[str] = []

            for info in file_infos:
                member_name = info.filename
                suffix = Path(member_name).suffix.lower()
                if suffix in _DISALLOWED_INNER_ARCHIVE_EXTENSIONS:
                    raise VerificationError(
                        "artifact_nf_zip_disallowed_member",
                        f"Disallowed inner member {member_name!r} inside NF archive {label!r}",
                        details={"label": label, "member": member_name},
                    )
                if suffix == ".pkl":
                    pkl_infos.append(info)
                elif suffix == ".ckpt":
                    ckpt_infos.append(info)
                elif suffix == ".safetensors":
                    safetensors_infos.append(info)
                elif suffix == ".json":
                    json_infos.append(info)
                elif suffix == ".txt":
                    other_suffixes.append(member_name)
                else:
                    raise VerificationError(
                        "artifact_nf_zip_disallowed_member",
                        f"Unsupported member {member_name!r} inside NF archive {label!r}",
                        details={"label": label, "member": member_name},
                    )

            # Validate any JSON and safetensors members present.
            for info in json_infos:
                try:
                    json.loads(zf.read(info).decode("utf-8"))
                except Exception as exc:
                    raise VerificationError(
                        "artifact_nf_zip_invalid_json",
                        f"Invalid JSON member {info.filename!r} inside {label!r}: {exc}",
                        details={"label": label, "member": info.filename},
                    ) from exc
            for info in safetensors_infos:
                validate_safetensors_bytes(zf.read(info), label=f"{label}:{info.filename}")

            if not pkl_infos and not ckpt_infos:
                # Format (a): pickle-free safetensors + json format.
                if not safetensors_infos or not json_infos or other_suffixes:
                    raise VerificationError(
                        "artifact_nf_zip_invalid_format",
                        f"Pickle-free NF archive {label!r} must contain .safetensors + .json members only",
                        details={
                            "label": label,
                            "safetensors_count": len(safetensors_infos),
                            "json_count": len(json_infos),
                            "other_members": other_suffixes,
                        },
                    )
                return

            # Format (b): transitional verified format.
            if not ckpt_infos:
                raise VerificationError(
                    "artifact_nf_zip_invalid_format",
                    f"Transitional NF archive {label!r} has .pkl member(s) without any .ckpt member",
                    details={"label": label},
                )
            for info in pkl_infos:
                member_label = f"{label}:{info.filename}"
                globals_found = scan_pickle_globals(
                    zf.read(info),
                    allow_persid=False,
                    label=member_label,
                )
                if globals_found:
                    raise VerificationError(
                        "artifact_nf_zip_pkl_globals_forbidden",
                        f"NF .pkl member {member_label!r} must have 0 GLOBAL opcodes, found {len(globals_found)}",
                        details={
                            "label": label,
                            "member": info.filename,
                            "globals": [f"{m}.{a}" for m, a in globals_found],
                        },
                    )
            for info in ckpt_infos:
                validate_pt_archive(
                    zf.read(info),
                    label=f"{label}:{info.filename}",
                    global_allowlist_fn=is_allowed_nf_ckpt_global,
                    error_code_prefix="artifact_nf_ckpt",
                )
    except VerificationError:
        raise
    except zipfile.BadZipFile as exc:
        raise VerificationError(
            "artifact_nf_zip_invalid",
            f"NF artifact {label!r} is not a valid zip archive: {exc}",
            details={"label": label},
        ) from exc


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
        inspect_npz_headers(path, allow_object=False)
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
            raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise VerificationError(
                "artifact_txt_invalid_utf8",
                f"Text artifact {rel_path!r} is not valid UTF-8: {exc}",
                details={"path": rel_path},
            ) from exc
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
