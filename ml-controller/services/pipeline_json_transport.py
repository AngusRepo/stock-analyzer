"""C-backed JSON batches: preserve wire bytes without a whole-document buffer.

Batch complete list records, not individual scalar tokens. This retains the C
encoder's throughput while bounding temporary JSON to 32 records. One oversized
record still sets the lower memory bound; this is not a general untrusted-JSON
sandbox. Inputs must remain read-only until synchronous encoding completes.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import zlib
from io import BytesIO
from typing import Any, Iterator


# Match this runtime's gzip header, including Python-version OS-byte behavior.
_GZIP_HEADER = gzip.compress(b"", compresslevel=6, mtime=0)[:10]
# Canonical hashing/packing: subtrees this small are cheaper in one C call than
# a Python generator per key, and stay far below the 3f5def125 OOM payloads.
CANONICAL_INLINE_NODES = 4096


_CONTAINERS = (dict, list, tuple)
# A list/tuple measured above the inline limit (the encoder never descends into lists).
_OVERSIZED = object()
# Nested dicts deeper than this are measured by the encoder's own walk, as before.
_MEASURE_DEPTH = 32


def _node_count(item: Any, limit: int) -> int | None:
    """Node count of the container tree when it is at most `limit`, else None
    (cycles never are). Scalars are counted from their container, not pushed."""
    stack, seen = [item], 0
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            children = node.values()
        elif isinstance(node, (list, tuple)):
            children = node
        else:
            seen += 1
            if seen > limit:
                return None
            continue
        if len(children) > limit:
            return None
        seen += 1
        for child in children:
            if isinstance(child, _CONTAINERS):
                stack.append(child)
            else:
                seen += 1
        if seen > limit:
            return None
    return seen


def _within_nodes(item: Any, limit: int) -> bool:
    """True when the container tree has at most `limit` nodes (cycles never are)."""
    return _node_count(item, limit) is not None


def _measure(value: Any, limit: int, path: set, depth: int):
    """What the encoder needs to know about a dict value it is about to stream:
    int = subtree node count (fits inline); dict = per-key plan of an oversized
    string-keyed dict; _OVERSIZED = oversized list/tuple; None = not measured
    here (cycle, non-string keys, too deep, too wide), so the encoder walks it."""
    if isinstance(value, dict):
        if (id(value) in path or depth > _MEASURE_DEPTH or len(value) > limit
                or not all(isinstance(key, str) for key in value)):
            return None
        plan = _plan(value, limit, path, depth)
        total = 1 + len(value) - len(plan)  # the node itself and its scalar values
        for size in plan.values():
            if type(size) is not int:
                return plan
            total += size
        return total if total <= limit else plan
    if isinstance(value, (list, tuple)):
        size = _node_count(value, limit)
        return _OVERSIZED if size is None else size
    return 1


def _plan(item: dict, limit: int, path: set, depth: int = 0) -> dict:
    """Child-first sizes of an oversized dict's container values (scalars need
    none): each oversized nested dict is measured once from its children instead
    of failing a whole-subtree walk first and then walking its children again.
    Only dicts of at most `limit` keys are planned, so a plan never exceeds the
    inline bound per dict."""
    path.add(id(item))
    try:
        return {key: _measure(value, limit, path, depth + 1)
                for key, value in item.items() if isinstance(value, _CONTAINERS)}
    finally:
        path.discard(id(item))


def iter_json_bytes(value: Any, *, sort_keys: bool = False,
                    allow_nan: bool = True, default=str,
                    inline_nodes: int = 0) -> Iterator[bytes]:
    """`inline_nodes` > 0 C-encodes any subtree of at most that many nodes in one
    piece: same bytes, bounded memory, but not lazy inside the subtree, so byte
    budgets that must stop early (compress_json) keep the default of 0."""
    options = dict(ensure_ascii=False, sort_keys=sort_keys, separators=(",", ":"),
                   allow_nan=allow_nan, default=default)
    active: set[int] = set()

    def encode(item: Any, known=None) -> Iterator[bytes]:
        # known comes from the parent's plan (see _measure); None = not measured.
        if inline_nodes and isinstance(item, (dict, list)) and (
                type(known) is int or known is None and _within_nodes(item, inline_nodes)):
            yield json.dumps(item, **options).encode("utf-8")
        elif isinstance(item, dict) and all(isinstance(key, str) for key in item):
            identity = id(item)
            if identity in active:
                raise ValueError("Circular reference detected")
            plan = known if isinstance(known, dict) else (
                _plan(item, inline_nodes, set(active)) if inline_nodes and len(item) <= inline_nodes else None)
            active.add(identity)
            try:
                yield b"{"
                for index, key in enumerate(sorted(item) if sort_keys else item):
                    if index:
                        yield b","
                    yield json.dumps(key, ensure_ascii=False).encode("utf-8") + b":"
                    yield from encode(item[key], plan.get(key) if plan is not None else None)
                yield b"}"
            finally:
                active.remove(identity)
        elif isinstance(item, list):
            yield b"["
            for start in range(0, len(item), 32):
                if start:
                    yield b","
                # C encoder keeps circular/type checks and numeric formatting.
                yield json.dumps(item[start:start + 32], **options)[1:-1].encode("utf-8")
            yield b"]"
        else:
            # Preserve stdlib key coercion/error behavior for non-string maps.
            yield json.dumps(item, **options).encode("utf-8")

    yield from encode(value)


def compress_json(value: Any, *, sort_keys: bool = False,
                  max_raw_bytes: int | None = None,
                  max_compressed_bytes: int | None = None,
                  error_prefix: str = "pipeline_json") -> tuple[bytes, int, str]:
    compressor = zlib.compressobj(6, zlib.DEFLATED, 31)
    output = BytesIO()
    raw_sha = hashlib.sha256()
    raw_bytes = 0

    def write(data: bytes) -> None:
        output.write(data)
        if max_compressed_bytes is not None and output.tell() > max_compressed_bytes:
            raise ValueError(f"{error_prefix}_compressed_bytes_exceeded:{output.tell()}:{max_compressed_bytes}")

    for chunk in iter_json_bytes(value, sort_keys=sort_keys):
        raw_bytes += len(chunk)
        if max_raw_bytes is not None and raw_bytes > max_raw_bytes:
            raise ValueError(f"{error_prefix}_bytes_exceeded:{raw_bytes}:{max_raw_bytes}")
        raw_sha.update(chunk)
        write(compressor.compress(chunk))
    write(compressor.flush())
    output.seek(0)
    output.write(_GZIP_HEADER)
    return output.getvalue(), raw_bytes, raw_sha.hexdigest()
