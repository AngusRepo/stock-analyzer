"""Zero-pickle structured JSON IPC codec & length-prefixed framing (`#663-C2`).

Replaces pickle IPC completely so `scripts/r33_colab/**` satisfies `#683` M4 AST gate
with 0 violations (no `pickle`, no `joblib`, no `np.load` without `allow_pickle=False`).
"""
from __future__ import annotations

import base64
import datetime as _dt
import json
import math
import os
import socket
import struct
import sys
import uuid
from pathlib import Path
from typing import Any, Mapping

from .exceptions import (
    ColabStageMissingError,
    FunctionCancelledError,
    FunctionTimeoutError,
    OutboundNetworkBlockedError,
    RemoteExecutionError,
    SchedulerConfigError,
    ShimError,
    UnsupportedGcsApiError,
    UnsupportedModalApiError,
    VmCredentialLeakError,
)

_TAG_KEY = "__r33_t__"
_HEADER_STRUCT = struct.Struct("!I")
_MAX_FRAME_BYTES = 128 * 1024 * 1024  # 128 MiB guard for local IPC frames

_BUILTIN_EXCEPTION_MAP: dict[str, type[BaseException]] = {
    "AssertionError": AssertionError,
    "AttributeError": AttributeError,
    "ConnectionError": ConnectionError,
    "FileExistsError": FileExistsError,
    "FileNotFoundError": FileNotFoundError,
    "ImportError": ImportError,
    "IndexError": IndexError,
    "KeyError": KeyError,
    "LookupError": LookupError,
    "ModuleNotFoundError": ModuleNotFoundError,
    "NotImplementedError": NotImplementedError,
    "OSError": OSError,
    "PermissionError": PermissionError,
    "RuntimeError": RuntimeError,
    "TimeoutError": TimeoutError,
    "TypeError": TypeError,
    "ValueError": ValueError,
    "ZeroDivisionError": ZeroDivisionError,
}

_SHIM_EXCEPTION_MAP: dict[str, type[BaseException]] = {
    "ColabStageMissingError": ColabStageMissingError,
    "FunctionCancelledError": FunctionCancelledError,
    "FunctionTimeoutError": FunctionTimeoutError,
    "OutboundNetworkBlockedError": OutboundNetworkBlockedError,
    "RemoteExecutionError": RemoteExecutionError,
    "SchedulerConfigError": SchedulerConfigError,
    "ShimError": ShimError,
    "UnsupportedGcsApiError": UnsupportedGcsApiError,
    "UnsupportedModalApiError": UnsupportedModalApiError,
    "VmCredentialLeakError": VmCredentialLeakError,
}


def encode_value(
    obj: Any,
    *,
    blob_dir: Path | None = None,
    blob_prefix: str = "ipc",
) -> Any:
    """Encode Python/NumPy values into strict JSON-safe structures without pickle."""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        if math.isnan(obj):
            return {_TAG_KEY: "float", "v": "nan"}
        if math.isinf(obj):
            return {_TAG_KEY: "float", "v": "inf" if obj > 0 else "-inf"}
        return obj
    if isinstance(obj, bytes):
        return {_TAG_KEY: "bytes", "b64": base64.b64encode(obj).decode("ascii")}
    if isinstance(obj, bytearray):
        return {_TAG_KEY: "bytearray", "b64": base64.b64encode(bytes(obj)).decode("ascii")}
    if isinstance(obj, memoryview):
        return {_TAG_KEY: "bytes", "b64": base64.b64encode(obj.tobytes()).decode("ascii")}
    if isinstance(obj, Path):
        return {_TAG_KEY: "path", "v": str(obj)}
    if isinstance(obj, _dt.datetime):
        return {_TAG_KEY: "datetime", "v": obj.isoformat()}
    if isinstance(obj, _dt.date):
        return {_TAG_KEY: "date", "v": obj.isoformat()}
    if isinstance(obj, list):
        return [encode_value(item, blob_dir=blob_dir, blob_prefix=blob_prefix) for item in obj]
    if isinstance(obj, tuple):
        return {
            _TAG_KEY: "tuple",
            "v": [encode_value(item, blob_dir=blob_dir, blob_prefix=blob_prefix) for item in obj],
        }
    if isinstance(obj, set):
        return {
            _TAG_KEY: "set",
            "v": [encode_value(item, blob_dir=blob_dir, blob_prefix=blob_prefix) for item in obj],
        }
    if isinstance(obj, frozenset):
        return {
            _TAG_KEY: "frozenset",
            "v": [encode_value(item, blob_dir=blob_dir, blob_prefix=blob_prefix) for item in obj],
        }
    if isinstance(obj, dict):
        if all(isinstance(k, str) and k != _TAG_KEY for k in obj):
            return {
                k: encode_value(v, blob_dir=blob_dir, blob_prefix=blob_prefix)
                for k, v in obj.items()
            }
        return {
            _TAG_KEY: "dict",
            "items": [
                [
                    encode_value(k, blob_dir=blob_dir, blob_prefix=blob_prefix),
                    encode_value(v, blob_dir=blob_dir, blob_prefix=blob_prefix),
                ]
                for k, v in obj.items()
            ],
        }

    np_mod = sys.modules.get("numpy")
    if np_mod is not None:
        if isinstance(obj, np_mod.generic):
            return encode_value(obj.item(), blob_dir=blob_dir, blob_prefix=blob_prefix)
        if isinstance(obj, np_mod.ndarray):
            if not obj.dtype.hasobject and blob_dir is not None:
                blob_dir.mkdir(parents=True, exist_ok=True)
                npz_path = blob_dir / f"{blob_prefix}.{uuid.uuid4().hex[:12]}.npz"
                np_mod.savez(str(npz_path), arr=obj)
                return {_TAG_KEY: "ndarray_npz", "path": str(npz_path)}
            return {
                _TAG_KEY: "ndarray_list",
                "dtype": str(obj.dtype),
                "shape": list(obj.shape),
                "data": encode_value(obj.tolist(), blob_dir=blob_dir, blob_prefix=blob_prefix),
            }

    if isinstance(obj, os.PathLike):
        return {_TAG_KEY: "path", "v": os.fspath(obj)}

    raise TypeError(f"ipc_codec_unsupported_type:{type(obj).__module__}.{type(obj).__qualname__}")


def decode_value(data: Any, *, unlink_blobs: bool = True) -> Any:
    """Decode structured JSON produced by `encode_value` without pickle."""
    if data is None or isinstance(data, (bool, int, float, str)):
        return data
    if isinstance(data, list):
        return [decode_value(item, unlink_blobs=unlink_blobs) for item in data]
    if isinstance(data, dict):
        tag = data.get(_TAG_KEY)
        if tag is None:
            return {k: decode_value(v, unlink_blobs=unlink_blobs) for k, v in data.items()}
        if tag == "float":
            v = str(data["v"])
            if v == "nan":
                return float("nan")
            if v == "inf":
                return float("inf")
            if v == "-inf":
                return float("-inf")
            return float(v)
        if tag == "bytes":
            return base64.b64decode(data["b64"].encode("ascii"))
        if tag == "bytearray":
            return bytearray(base64.b64decode(data["b64"].encode("ascii")))
        if tag == "path":
            return Path(str(data["v"]))
        if tag == "datetime":
            return _dt.datetime.fromisoformat(str(data["v"]))
        if tag == "date":
            return _dt.date.fromisoformat(str(data["v"]))
        if tag == "tuple":
            return tuple(decode_value(item, unlink_blobs=unlink_blobs) for item in data["v"])
        if tag == "set":
            return {decode_value(item, unlink_blobs=unlink_blobs) for item in data["v"]}
        if tag == "frozenset":
            return frozenset(decode_value(item, unlink_blobs=unlink_blobs) for item in data["v"])
        if tag == "dict":
            return {
                decode_value(k, unlink_blobs=unlink_blobs): decode_value(v, unlink_blobs=unlink_blobs)
                for k, v in data["items"]
            }
        if tag == "ndarray_npz":
            import numpy as np

            npz_path = Path(str(data["path"]))
            try:
                with np.load(str(npz_path), allow_pickle=False) as loaded:
                    return loaded["arr"].copy()
            finally:
                if unlink_blobs:
                    npz_path.unlink(missing_ok=True)
        if tag == "ndarray_list":
            import numpy as np

            raw = decode_value(data["data"], unlink_blobs=unlink_blobs)
            dtype_str = str(data["dtype"])
            shape = tuple(int(dim) for dim in data["shape"])
            if dtype_str == "object":
                arr = np.empty(shape, dtype=object)
                if shape == ():
                    arr[()] = raw
                else:
                    flat_src = raw
                    arr[:] = flat_src
                return arr
            return np.asarray(raw, dtype=np.dtype(dtype_str)).reshape(shape)
        raise ValueError(f"ipc_codec_unknown_tag:{tag!r}")
    return data


def encode_exception(exc: BaseException) -> dict[str, Any]:
    """Encode an exception into a JSON-safe dictionary without pickle."""
    exc_type = type(exc)
    payload: dict[str, Any] = {
        "type": exc_type.__name__,
        "module": exc_type.__module__,
        "message": str(exc),
    }
    if isinstance(exc, ColabStageMissingError):
        payload["missing_path"] = exc.missing_path
    safe_args: list[Any] = []
    for arg in getattr(exc, "args", ()):
        try:
            safe_args.append(encode_value(arg))
        except TypeError:
            safe_args.append(str(arg))
    payload["args"] = safe_args
    return payload


def decode_exception(payload: Mapping[str, Any]) -> BaseException:
    """Reconstruct known shim, modal, GCS, or builtin exceptions from JSON metadata."""
    type_name = str(payload.get("type") or "RemoteExecutionError")
    message = str(payload.get("message") or "")
    raw_args = payload.get("args")
    decoded_args = tuple(decode_value(raw_args)) if isinstance(raw_args, list) else ()

    if type_name == "ColabStageMissingError":
        missing = str(payload.get("missing_path") or "")
        if not missing and message.startswith("colab_stage_missing:"):
            missing = message[len("colab_stage_missing:"):]
        return ColabStageMissingError(missing)

    shim_cls = _SHIM_EXCEPTION_MAP.get(type_name)
    if shim_cls is not None:
        return shim_cls(message) if not decoded_args else shim_cls(*decoded_args)

    # Check modal_shim & gcs_shim exception classes lazily to avoid circular imports.
    if type_name in {"ExecutionError", "RemoteError", "InputCancellation", "InvalidError", "NotFoundError"}:
        from .modal_shim import api as modal_api

        cls = getattr(modal_api, type_name, None)
        if cls is not None:
            return cls(message) if not decoded_args else cls(*decoded_args)

    if type_name in {"NotFound", "PreconditionFailed"}:
        from .gcs_shim import mirror as gcs_mirror

        cls = getattr(gcs_mirror, type_name, None)
        if cls is not None:
            return cls(message)

    builtin_cls = _BUILTIN_EXCEPTION_MAP.get(type_name)
    if builtin_cls is not None:
        try:
            return builtin_cls(*decoded_args) if decoded_args else builtin_cls(message)
        except Exception:
            return builtin_cls(message)

    return RemoteExecutionError(f"{type_name}:{message}")


def dumps_json(payload: Any) -> str:
    return json.dumps(payload, allow_nan=False, separators=(",", ":"))


def loads_json(raw: str | bytes) -> Any:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw)


def send_json_frame(sock: socket.socket, payload: Mapping[str, Any]) -> None:
    data = dumps_json(payload).encode("utf-8")
    if len(data) > _MAX_FRAME_BYTES:
        raise ValueError(f"ipc_frame_too_large:{len(data)}")
    sock.sendall(_HEADER_STRUCT.pack(len(data)) + data)


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            if not buf:
                return None
            raise EOFError(f"ipc_truncated_frame:expected={n}:got={len(buf)}")
        buf.extend(chunk)
    return bytes(buf)


def recv_json_frame(sock: socket.socket) -> dict[str, Any] | None:
    header = _recv_exact(sock, _HEADER_STRUCT.size)
    if header is None:
        return None
    (length,) = _HEADER_STRUCT.unpack(header)
    if length > _MAX_FRAME_BYTES:
        raise ValueError(f"ipc_frame_too_large:{length}")
    body = _recv_exact(sock, length)
    if body is None:
        return None
    parsed = loads_json(body)
    if not isinstance(parsed, dict):
        raise ValueError("ipc_frame_not_dict")
    return parsed
