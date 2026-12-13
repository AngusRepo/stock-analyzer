"""Packed per-stock prep rows (OOM-1106 B).

The prep payload is per-stock list[dict] JSON. Held as Python dicts for ~2,300 stocks
it took ~10 GiB; one stock's rows packed with marshal + zlib(1) take ~1/14 of that.
marshal round-trips dict/list/str/int/float/bool/None exactly (float bits, key order,
types), so an expanded payload encodes to the same JSON bytes. Rows are expanded one
batch at a time, right before the batch is encoded and sent.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import marshal
import pickle
import time
import zlib
from collections.abc import Mapping

_MARSHAL = b"m"
_PICKLE = b"p"
_IPC_COMPACT_TAG = "__stockvision_compact_rows_ipc_v1__"


class _NeverSerialized:
    """Fail closed: a packed value must be expanded first, never stringified, formatted,
    pickled or copied as an object (json.dumps(default=str) would emit its repr)."""

    __slots__ = ()

    def _refuse(self, *args, **kwargs):
        raise TypeError("compact_rows_not_expanded")

    __str__ = __format__ = __reduce__ = __reduce_ex__ = __copy__ = __deepcopy__ = _refuse


class CompactRows(_NeverSerialized):
    """One packed value. Never serializes by itself: an unexpanded value must not reach
    json.dumps(default=str) or a pickled Modal call as a placeholder. Truthiness matches
    the expanded value, so `if rows:` reads the same packed or not."""

    __slots__ = ("_blob", "_truthy")

    def __init__(self, value):
        try:
            tag, raw = _MARSHAL, marshal.dumps(value)
        except ValueError:
            # A type marshal does not know (none seen in prep rows) keeps its exact object.
            tag, raw = _PICKLE, pickle.dumps(value, protocol=5)
        self._blob = tag + zlib.compress(raw, 1)
        self._truthy = bool(value)

    def expand(self):
        raw = zlib.decompress(memoryview(self._blob)[1:])
        return marshal.loads(raw) if self._blob[:1] == _MARSHAL else pickle.loads(raw)

    @property
    def nbytes(self) -> int:
        return len(self._blob)

    def __bool__(self):
        return self._truthy

    def __repr__(self):
        return f"<CompactRows {len(self._blob)} bytes>"


class CompactRowsMap(_NeverSerialized, Mapping):
    """Read-only mapping of packed values; every lookup returns a fresh expanded copy,
    so a caller can never mutate the stored rows. Like CompactRows it refuses str/format/
    pickle/copy: a Mapping is not a dict to json, so default=str would emit its repr."""

    __slots__ = ("_packed",)

    def __init__(self):
        self._packed: dict = {}

    def put(self, key, value) -> None:
        self._packed[key] = CompactRows(value)

    def packed(self, key, default=None):
        return self._packed.get(key, default)

    def __getitem__(self, key):
        return self._packed[key].expand()

    def __contains__(self, key):
        return key in self._packed

    def __iter__(self):
        return iter(self._packed)

    def __len__(self):
        return len(self._packed)

    @property
    def nbytes(self) -> int:
        return sum(value.nbytes for value in self._packed.values())

    def __repr__(self):
        return f"<CompactRowsMap {len(self._packed)} keys>"


def compact_mapping(source: dict) -> CompactRowsMap:
    """Pack every value, releasing each source value as it is packed."""
    out = CompactRowsMap()
    for key in list(source):
        out.put(key, source.pop(key))
    return out


def rows_for_payload(mapping, key):
    """The payload value for key: packed when the mapping is packed, else the plain rows."""
    if isinstance(mapping, CompactRowsMap):
        return mapping.packed(key, [])
    return mapping.get(key, [])


def _expand(value):
    return value.expand() if isinstance(value, CompactRows) else value


def materialize_prep_payload(payload: dict) -> dict:
    """A prep batch payload with every packed value expanded (a new top-level dict;
    unpacked values are shared, not copied)."""
    out = dict(payload)
    if isinstance(out.get("payloads"), list):
        out["payloads"] = [{key: _expand(value) for key, value in item.items()} if isinstance(item, dict) else item
                           for item in out["payloads"]]
    if isinstance(out.get("per_stock_ts_map"), dict):
        out["per_stock_ts_map"] = {key: _expand(value) for key, value in out["per_stock_ts_map"].items()}
    return out


def _pack_ipc_value(value):
    return (_IPC_COMPACT_TAG, value._blob) if isinstance(value, CompactRows) else value


def _expand_ipc_value(value):
    if isinstance(value, tuple) and len(value) == 2 and value[0] == _IPC_COMPACT_TAG:
        blob = value[1]
        raw = zlib.decompress(memoryview(blob)[1:])
        return marshal.loads(raw) if blob[:1] == _MARSHAL else pickle.loads(raw)
    return _expand(value)


def pack_ipc_prep_payload(payload: dict) -> dict:
    """Explicit opt-in IPC transport form for defer_prep worker processes.

    CompactRows keeps its fail-closed _NeverSerialized guard; only defer_prep extracts
    the raw compressed bytes so spawned workers can materialize and JSON-encode in parallel
    without GIL contention while keeping IPC payloads small.
    """
    out = dict(payload)
    if isinstance(out.get("payloads"), list):
        out["payloads"] = [
            {key: _pack_ipc_value(value) for key, value in item.items()} if isinstance(item, dict) else item
            for item in out["payloads"]
        ]
    if isinstance(out.get("per_stock_ts_map"), dict):
        out["per_stock_ts_map"] = {key: _pack_ipc_value(value) for key, value in out["per_stock_ts_map"].items()}
    return out


def encode_and_gzip_ipc_prep_payload(ipc_payload: dict) -> tuple[bytes, str, dict[str, float]]:
    """Expand, canonical JSON-encode, and gzip(level=9, mtime=0) one prep batch bit-identically."""
    t0 = time.monotonic()
    materialized = dict(ipc_payload)
    if isinstance(materialized.get("payloads"), list):
        materialized["payloads"] = [
            {key: _expand_ipc_value(value) for key, value in item.items()} if isinstance(item, dict) else item
            for item in materialized["payloads"]
        ]
    if isinstance(materialized.get("per_stock_ts_map"), dict):
        materialized["per_stock_ts_map"] = {
            key: _expand_ipc_value(value) for key, value in materialized["per_stock_ts_map"].items()
        }
    t1 = time.monotonic()
    raw = json.dumps(materialized, sort_keys=True, ensure_ascii=False, default=str).encode("utf8")
    del materialized
    t2 = time.monotonic()
    gz = gzip.compress(raw, mtime=0)
    del raw
    t3 = time.monotonic()
    sha = hashlib.sha256(gz).hexdigest()
    return gz, sha, {
        "materialize_s": round(t1 - t0, 3),
        "encode_s": round(t2 - t1, 3),
        "gzip_s": round(t3 - t2, 3),
    }
