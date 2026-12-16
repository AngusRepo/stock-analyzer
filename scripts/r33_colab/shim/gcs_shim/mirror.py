"""Fail-closed local GCS mirror replacing `google.cloud.storage` (`#663-C2`).

Design invariants (SPEC §2.3, SUBCARDS C2):
- Reads serve from `outbox_dir` first (read-your-own-writes), then read-only `staged_dir`.
- Never mutates `staged_dir` (deletes on staged paths record tombstones in sidecar state).
- Any read outside `stage_list` (and not in `outbox_dir` or `writable_prefixes`) raises
  `ColabStageMissingError("colab_stage_missing:<path>")`.
- Writes go atomically to `outbox_dir` (strict path traversal guard), enforcing
  `if_generation_match=0` (create-only -> `PreconditionFailed`) and non-zero generation checks.
- Cross-process & thread-safe generation/tombstone/read-discovery state stored outside `outbox_dir`
  using `fcntl.flock` so `outbox_dir` strictly matches GCS layout.
- `discover_reads=True` records all staged inputs read and emits deterministic `stage_list.json`.
- Unknown attributes/APIs on `storage`, `Client`, `Bucket`, or `Blob` fail closed with
  `UnsupportedGcsApiError`.
"""
from __future__ import annotations

import base64
import contextlib
import dataclasses
import fcntl
import fnmatch
import hashlib
import io
import json
import os
import sys
import tempfile
import threading
import types
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Collection, Iterable, Iterator, Mapping

from ..exceptions import ColabStageMissingError, UnsupportedGcsApiError

try:
    from google.api_core.exceptions import NotFound as _GoogleNotFound
    from google.api_core.exceptions import PreconditionFailed as _GooglePreconditionFailed
except ImportError:  # pragma: no cover - fallback when google-api-core is absent
    class _GoogleNotFound(Exception):
        code = 404

    class _GooglePreconditionFailed(Exception):
        code = 412


NotFound = _GoogleNotFound
PreconditionFailed = _GooglePreconditionFailed

STAGE_LIST_SCHEMA_VERSION = "r33-colab-stage-list-v1"
DEFAULT_MIRROR_BUCKET_NAME = "r33-colab-local-mirror"


def normalize_gcs_path(path: str) -> str:
    """Normalize a GCS-style relative object path and block traversal."""
    cleaned = str(path or "").strip()
    if not cleaned or cleaned.startswith("/") or "\\" in cleaned or "://" in cleaned:
        raise ValueError(f"invalid_gcs_relative_path:{path!r}")
    parts = [part for part in cleaned.split("/") if part]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError(f"gcs_path_traversal_disallowed:{path!r}")
    return "/".join(parts)


def _normalize_prefix_rule(prefix: str) -> tuple[str, bool]:
    """Return `(normalized_rel, is_dir_prefix)` for a writable prefix rule."""
    raw = str(prefix or "").strip()
    is_dir = raw.endswith("/")
    norm = normalize_gcs_path(raw.rstrip("/"))
    return norm, is_dir


def _matches_writable_prefix(rel_path: str, rules: tuple[tuple[str, bool], ...]) -> bool:
    for norm, is_dir in rules:
        if is_dir:
            if rel_path.startswith(norm + "/"):
                return True
        else:
            if rel_path == norm or rel_path.startswith(norm + "/"):
                return True
    return False


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _md5_b64(raw: bytes) -> str:
    return base64.b64encode(hashlib.md5(raw).digest()).decode("ascii")


@dataclasses.dataclass(frozen=True)
class GcsShimConfig:
    """Configuration for the local GCS mirror shim."""

    staged_dir: Path
    outbox_dir: Path
    state_dir: Path | None = None
    stage_list: tuple[str, ...] | None = None
    writable_prefixes: tuple[str, ...] = ()
    discover_reads: bool = False
    strict_exists: bool = True
    bucket_name: str = DEFAULT_MIRROR_BUCKET_NAME

    def to_env_payload(self) -> dict[str, Any]:
        return {
            "staged_dir": str(Path(self.staged_dir).resolve()),
            "outbox_dir": str(Path(self.outbox_dir).resolve()),
            "state_dir": str(self.resolved_state_dir()),
            "stage_list": list(self.stage_list) if self.stage_list is not None else None,
            "writable_prefixes": list(self.writable_prefixes),
            "discover_reads": bool(self.discover_reads),
            "strict_exists": bool(self.strict_exists),
            "bucket_name": str(self.bucket_name),
        }

    @classmethod
    def from_env_payload(cls, data: Mapping[str, Any]) -> GcsShimConfig:
        raw_stage = data.get("stage_list")
        return cls(
            staged_dir=Path(str(data["staged_dir"])),
            outbox_dir=Path(str(data["outbox_dir"])),
            state_dir=Path(str(data["state_dir"])) if data.get("state_dir") else None,
            stage_list=tuple(str(p) for p in raw_stage) if raw_stage is not None else None,
            writable_prefixes=tuple(str(p) for p in (data.get("writable_prefixes") or ())),
            discover_reads=bool(data.get("discover_reads", False)),
            strict_exists=bool(data.get("strict_exists", True)),
            bucket_name=str(data.get("bucket_name") or DEFAULT_MIRROR_BUCKET_NAME),
        )

    def resolved_state_dir(self) -> Path:
        if self.state_dir is not None:
            return Path(self.state_dir).resolve()
        outbox = Path(self.outbox_dir).resolve()
        return (outbox.parent / f".{outbox.name}.gcs_shim_state").resolve()


class LocalGcsStore:
    """Thread-safe and cross-process-safe local backing store for `gcs_shim`."""

    def __init__(self, config: GcsShimConfig) -> None:
        self.config = config
        self.staged_dir = Path(config.staged_dir).resolve()
        self.outbox_dir = Path(config.outbox_dir).resolve()
        self.state_dir = config.resolved_state_dir()
        self.staged_dir.mkdir(parents=True, exist_ok=True)
        self.outbox_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

        self._stage_set: frozenset[str] | None = (
            frozenset(normalize_gcs_path(p) for p in config.stage_list)
            if config.stage_list is not None
            else None
        )
        self._writable_rules: tuple[tuple[str, bool], ...] = tuple(
            _normalize_prefix_rule(p) for p in config.writable_prefixes if str(p or "").strip()
        )
        self._discover_reads = bool(config.discover_reads)
        self._strict_exists = bool(config.strict_exists)
        self._thread_lock = threading.RLock()
        self._lock_path = self.state_dir / "state.lock"
        self._state_path = self.state_dir / "state.json"

    def _safe_child(self, base: Path, rel_path: str) -> Path:
        norm = normalize_gcs_path(rel_path)
        candidate = (base / norm).resolve()
        try:
            candidate.relative_to(base)
        except ValueError as exc:
            raise ValueError(f"gcs_path_escape:{rel_path!r}") from exc
        return candidate

    @contextlib.contextmanager
    def _locked_state(self, *, write: bool = False) -> Iterator[dict[str, Any]]:
        with self._thread_lock:
            self.state_dir.mkdir(parents=True, exist_ok=True)
            with self._lock_path.open("a+b") as lock_fh:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
                try:
                    if self._state_path.is_file():
                        state = json.loads(self._state_path.read_text(encoding="utf-8"))
                    else:
                        state = {
                            "generations": {},
                            "tombstones": [],
                            "discovered_reads": [],
                            "content_types": {},
                            "metadata": {},
                        }
                    yield state
                    if write:
                        tmp = self.state_dir / f".state.{os.getpid()}.{threading.get_ident()}.tmp"
                        tmp.write_text(
                            json.dumps(state, sort_keys=True, separators=(",", ":")),
                            encoding="utf-8",
                        )
                        os.replace(tmp, self._state_path)
                finally:
                    fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def _current_file_locked(self, state: dict[str, Any], rel: str) -> tuple[Path | None, str | None]:
        """Return `(path, source)` where source is `'outbox'` | `'staged'` | `None`."""
        tombstones = set(state.get("tombstones") or ())
        if rel in tombstones:
            return None, None
        outbox_path = self._safe_child(self.outbox_dir, rel)
        if outbox_path.is_file():
            return outbox_path, "outbox"
        staged_path = self._safe_child(self.staged_dir, rel)
        if staged_path.is_file():
            return staged_path, "staged"
        return None, None

    def _generation_for_locked(self, state: dict[str, Any], rel: str, path: Path) -> int:
        gens: dict[str, Any] = state.setdefault("generations", {})
        if rel in gens and int(gens[rel]) > 0:
            return int(gens[rel])
        # Stable positive generation for pre-staged immutable objects.
        gens[rel] = 1
        return 1

    def _check_read_allowed_locked(
        self,
        state: dict[str, Any],
        rel: str,
        *,
        for_exists: bool = False,
    ) -> tuple[Path | None, str | None, bool]:
        """Validate stage_list / discover_reads rules and return `(file_path, source, state_dirty)`."""
        tombstones = set(state.get("tombstones") or ())
        if rel in tombstones:
            return None, None, False

        outbox_path = self._safe_child(self.outbox_dir, rel)
        if outbox_path.is_file():
            return outbox_path, "outbox", False

        staged_path = self._safe_child(self.staged_dir, rel)
        staged_exists = staged_path.is_file()

        if self._discover_reads:
            if staged_exists:
                reads: list[str] = list(state.get("discovered_reads") or ())
                dirty = False
                if rel not in reads:
                    reads.append(rel)
                    reads.sort()
                    state["discovered_reads"] = reads
                    dirty = True
                return staged_path, "staged", dirty
            return None, None, False

        if self._stage_set is not None:
            if rel in self._stage_set:
                if staged_exists:
                    return staged_path, "staged", False
                raise ColabStageMissingError(rel)
            if _matches_writable_prefix(rel, self._writable_rules):
                return None, None, False
            if for_exists and not self._strict_exists:
                return None, None, False
            raise ColabStageMissingError(rel)

        # No explicit stage_list: staged_dir itself is the mirror.
        if staged_exists:
            return staged_path, "staged", False
        if _matches_writable_prefix(rel, self._writable_rules):
            return None, None, False
        if for_exists and not self._strict_exists:
            return None, None, False
        raise ColabStageMissingError(rel)

    def _stat_info_locked(self, state: dict[str, Any], rel: str, path: Path) -> dict[str, Any]:
        st = path.stat()
        gen = self._generation_for_locked(state, rel, path)
        raw = path.read_bytes()
        return {
            "generation": gen,
            "size": len(raw),
            "updated": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc),
            "md5_hash": _md5_b64(raw),
            "etag": f'"{_sha256_bytes(raw)[:16]}"',
            "content_type": (state.get("content_types") or {}).get(rel),
            "metadata": dict((state.get("metadata") or {}).get(rel) or {}),
        }

    def exists(self, rel_path: str) -> bool:
        rel = normalize_gcs_path(rel_path)
        with self._locked_state(write=True) as state:
            path, _, _ = self._check_read_allowed_locked(state, rel, for_exists=True)
            return path is not None

    def stat(self, rel_path: str, *, allow_missing: bool = False) -> dict[str, Any] | None:
        rel = normalize_gcs_path(rel_path)
        with self._locked_state(write=True) as state:
            path, _, _ = self._check_read_allowed_locked(state, rel, for_exists=False)
            if path is None:
                if allow_missing:
                    return None
                raise NotFound(f"404 GET local-gcs://{rel}: No such object")
            return self._stat_info_locked(state, rel, path)

    def read_bytes(
        self,
        rel_path: str,
        *,
        if_generation_match: int | None = None,
    ) -> tuple[bytes, dict[str, Any]]:
        rel = normalize_gcs_path(rel_path)
        with self._locked_state(write=True) as state:
            path, _, _ = self._check_read_allowed_locked(state, rel, for_exists=False)
            if path is None:
                raise NotFound(f"404 GET local-gcs://{rel}: No such object")
            gen = self._generation_for_locked(state, rel, path)
            if if_generation_match is not None and int(if_generation_match) != gen:
                raise PreconditionFailed(
                    f"412 GET local-gcs://{rel}: generation_mismatch:{gen}!={int(if_generation_match)}"
                )
            raw = path.read_bytes()
            st = path.stat()
            info = {
                "generation": gen,
                "size": len(raw),
                "updated": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc),
                "md5_hash": _md5_b64(raw),
                "etag": f'"{_sha256_bytes(raw)[:16]}"',
                "content_type": (state.get("content_types") or {}).get(rel),
                "metadata": dict((state.get("metadata") or {}).get(rel) or {}),
            }
            return raw, info

    def write_bytes(
        self,
        rel_path: str,
        data: bytes,
        *,
        content_type: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        if_generation_match: int | None = None,
    ) -> dict[str, Any]:
        rel = normalize_gcs_path(rel_path)
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(f"Expected bytes-like data, got {type(data).__name__}")
        raw = bytes(data)

        with self._locked_state(write=True) as state:
            existing_path, existing_src = self._current_file_locked(state, rel)
            if existing_path is not None:
                current_gen = self._generation_for_locked(state, rel, existing_path)
            else:
                current_gen = 0

            if if_generation_match is not None:
                want_gen = int(if_generation_match)
                if want_gen == 0 and existing_path is not None:
                    raise PreconditionFailed(
                        f"412 PUT local-gcs://{rel}: object already exists (generation={current_gen}, source={existing_src})"
                    )
                if want_gen != 0 and current_gen != want_gen:
                    raise PreconditionFailed(
                        f"412 PUT local-gcs://{rel}: generation_mismatch:{current_gen}!={want_gen}"
                    )

            dest = self._safe_child(self.outbox_dir, rel)
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp = dest.parent / f".{dest.name}.{os.getpid()}.{threading.get_ident()}.tmp"
            try:
                with tmp.open("wb") as fh:
                    fh.write(raw)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, dest)
            finally:
                if tmp.exists():
                    tmp.unlink(missing_ok=True)

            # Update generation & clear any tombstone.
            gens: dict[str, Any] = state.setdefault("generations", {})
            prev_recorded = int(gens.get(rel) or 0)
            new_gen = max(current_gen, prev_recorded) + 1
            gens[rel] = new_gen
            tombstones = set(state.get("tombstones") or ())
            if rel in tombstones:
                tombstones.discard(rel)
                state["tombstones"] = sorted(tombstones)
            if content_type is not None:
                state.setdefault("content_types", {})[rel] = str(content_type)
            if metadata is not None:
                state.setdefault("metadata", {})[rel] = dict(metadata)

            st = dest.stat()
            return {
                "generation": new_gen,
                "size": len(raw),
                "updated": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc),
                "md5_hash": _md5_b64(raw),
                "etag": f'"{_sha256_bytes(raw)[:16]}"',
                "content_type": (state.get("content_types") or {}).get(rel),
                "metadata": dict((state.get("metadata") or {}).get(rel) or {}),
            }

    def delete(self, rel_path: str, *, if_generation_match: int | None = None) -> None:
        rel = normalize_gcs_path(rel_path)
        with self._locked_state(write=True) as state:
            existing_path, existing_src = self._current_file_locked(state, rel)
            if existing_path is None:
                raise NotFound(f"404 DELETE local-gcs://{rel}: No such object")
            current_gen = self._generation_for_locked(state, rel, existing_path)
            if if_generation_match is not None and int(if_generation_match) != current_gen:
                raise PreconditionFailed(
                    f"412 DELETE local-gcs://{rel}: generation_mismatch:{current_gen}!={int(if_generation_match)}"
                )
            outbox_path = self._safe_child(self.outbox_dir, rel)
            if outbox_path.is_file():
                outbox_path.unlink()
            staged_path = self._safe_child(self.staged_dir, rel)
            if staged_path.is_file() or existing_src == "staged":
                tombstones = set(state.get("tombstones") or ())
                tombstones.add(rel)
                state["tombstones"] = sorted(tombstones)
            state.setdefault("generations", {}).pop(rel, None)
            state.setdefault("content_types", {}).pop(rel, None)
            state.setdefault("metadata", {}).pop(rel, None)

    def list_paths(
        self,
        *,
        prefix: str = "",
        max_results: int | None = None,
        match_glob: str | None = None,
    ) -> list[str]:
        norm_prefix = str(prefix or "").lstrip("/")
        with self._locked_state(write=True) as state:
            tombstones = set(state.get("tombstones") or ())
            found: set[str] = set()
            # Outbox files are always visible.
            for fp in self.outbox_dir.rglob("*"):
                if not fp.is_file() or fp.name.endswith(".tmp"):
                    continue
                rel = normalize_gcs_path(fp.relative_to(self.outbox_dir).as_posix())
                if rel in tombstones:
                    continue
                found.add(rel)
            # Staged files visible if discover_reads, or in stage_list (when provided), or mirror-wide.
            for fp in self.staged_dir.rglob("*"):
                if not fp.is_file() or fp.name.endswith(".tmp"):
                    continue
                rel = normalize_gcs_path(fp.relative_to(self.staged_dir).as_posix())
                if rel in tombstones or rel in found:
                    continue
                if not self._discover_reads and self._stage_set is not None and rel not in self._stage_set:
                    continue
                found.add(rel)

            matched: list[str] = []
            for rel in sorted(found):
                if norm_prefix and not rel.startswith(norm_prefix):
                    continue
                if match_glob is not None and not fnmatch.fnmatchcase(rel, match_glob):
                    continue
                matched.append(rel)
                if max_results is not None and len(matched) >= int(max_results):
                    break

            if self._discover_reads:
                reads = set(state.get("discovered_reads") or ())
                for rel in matched:
                    if not self._safe_child(self.outbox_dir, rel).is_file() and self._safe_child(self.staged_dir, rel).is_file():
                        reads.add(rel)
                state["discovered_reads"] = sorted(reads)
            return matched

    def discovered_reads(self) -> list[str]:
        with self._locked_state(write=False) as state:
            return sorted(set(state.get("discovered_reads") or ()))

    def build_stage_list_document(self) -> dict[str, Any]:
        """Build deterministic `stage_list.json` payload from discovered staged reads."""
        paths = self.discovered_reads()
        entries: list[dict[str, Any]] = []
        for rel in paths:
            fp = self._safe_child(self.staged_dir, rel)
            if not fp.is_file():
                continue
            raw = fp.read_bytes()
            entries.append({
                "path": rel,
                "sha256": _sha256_bytes(raw),
                "size": len(raw),
            })
        return {
            "schema_version": STAGE_LIST_SCHEMA_VERSION,
            "paths": [e["path"] for e in entries],
            "files": entries,
        }

    def write_stage_list(self, output_path: Path) -> dict[str, Any]:
        doc = self.build_stage_list_document()
        dest = Path(output_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.parent / f".{dest.name}.tmp"
        tmp.write_text(json.dumps(doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, dest)
        return doc

    def list_outbox_files(self) -> dict[str, str]:
        """Return deterministic `{rel_path: sha256}` map of all files currently in `outbox_dir`."""
        result: dict[str, str] = {}
        for fp in sorted(self.outbox_dir.rglob("*")):
            if not fp.is_file() or fp.name.endswith(".tmp"):
                continue
            rel = normalize_gcs_path(fp.relative_to(self.outbox_dir).as_posix())
            result[rel] = _sha256_bytes(fp.read_bytes())
        return result


class _BlobWriteStream:
    """File-like writer returned by `LocalGcsBlob.open('w'/'wb')`."""

    def __init__(
        self,
        blob: LocalGcsBlob,
        *,
        binary: bool,
        encoding: str,
        content_type: str | None,
        if_generation_match: int | None,
    ) -> None:
        self._blob = blob
        self._binary = binary
        self._encoding = encoding
        self._content_type = content_type
        self._if_generation_match = if_generation_match
        self._buf: io.BytesIO | io.StringIO = io.BytesIO() if binary else io.StringIO()
        self._closed = False

    def write(self, data: Any) -> int:
        if self._closed:
            raise ValueError("I/O operation on closed file")
        return self._buf.write(data)

    def writelines(self, lines: Iterable[Any]) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        self._buf.flush()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._binary:
            raw = self._buf.getvalue()
        else:
            raw = self._buf.getvalue().encode(self._encoding)
        self._blob.upload_from_string(
            raw,
            content_type=self._content_type,
            if_generation_match=self._if_generation_match,
        )
        self._buf.close()

    def __enter__(self) -> _BlobWriteStream:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is None:
            self.close()
        else:
            self._closed = True
            self._buf.close()


class LocalGcsBlob:
    """Fail-closed `google.cloud.storage.Blob` replacement backed by `LocalGcsStore`."""

    def __init__(
        self,
        bucket: LocalGcsBucket,
        name: str,
        *,
        generation: int | None = None,
    ) -> None:
        self.bucket = bucket
        self.name = normalize_gcs_path(name)
        self.generation: int | None = int(generation) if generation is not None else None
        self.size: int | None = None
        self.updated: datetime | None = None
        self.md5_hash: str | None = None
        self.crc32c: str | None = None
        self.etag: str | None = None
        self.content_type: str | None = None
        self.metadata: dict[str, Any] | None = None

    @property
    def _store(self) -> LocalGcsStore:
        return self.bucket._store

    def _apply_info(self, info: Mapping[str, Any]) -> None:
        self.generation = int(info["generation"])
        self.size = int(info["size"])
        self.updated = info["updated"]
        self.md5_hash = info.get("md5_hash")
        self.etag = info.get("etag")
        self.content_type = info.get("content_type")
        self.metadata = dict(info.get("metadata") or {})

    def exists(self, client: Any = None, timeout: Any = None) -> bool:
        return self._store.exists(self.name)

    def reload(self, client: Any = None, timeout: Any = None, **kwargs: Any) -> None:
        info = self._store.stat(self.name, allow_missing=False)
        assert info is not None
        self._apply_info(info)

    def download_as_bytes(
        self,
        client: Any = None,
        start: int | None = None,
        end: int | None = None,
        raw_download: bool = False,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> bytes:
        eff_gen = if_generation_match if if_generation_match is not None else self.generation
        raw, info = self._store.read_bytes(self.name, if_generation_match=eff_gen)
        self._apply_info(info)
        if start is not None or end is not None:
            s = start or 0
            e = (end + 1) if end is not None else None
            return raw[s:e]
        return raw

    def download_as_text(
        self,
        client: Any = None,
        start: int | None = None,
        end: int | None = None,
        raw_download: bool = False,
        encoding: str | None = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> str:
        raw = self.download_as_bytes(
            client=client,
            start=start,
            end=end,
            raw_download=raw_download,
            if_generation_match=if_generation_match,
            timeout=timeout,
        )
        return raw.decode(encoding or "utf-8")

    def download_to_file(
        self,
        file_obj: Any,
        client: Any = None,
        start: int | None = None,
        end: int | None = None,
        raw_download: bool = False,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        raw = self.download_as_bytes(
            client=client,
            start=start,
            end=end,
            raw_download=raw_download,
            if_generation_match=if_generation_match,
            timeout=timeout,
        )
        file_obj.write(raw)

    def download_to_filename(
        self,
        filename: str | os.PathLike[str],
        client: Any = None,
        start: int | None = None,
        end: int | None = None,
        raw_download: bool = False,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        raw = self.download_as_bytes(
            client=client,
            start=start,
            end=end,
            raw_download=raw_download,
            if_generation_match=if_generation_match,
            timeout=timeout,
        )
        dest = Path(filename)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)

    def upload_from_string(
        self,
        data: bytes | str,
        content_type: str | None = None,
        num_retries: int | None = None,
        client: Any = None,
        predefined_acl: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        info = self._store.write_bytes(
            self.name,
            raw,
            content_type=content_type or self.content_type,
            metadata=self.metadata,
            if_generation_match=if_generation_match,
        )
        self._apply_info(info)

    def upload_from_file(
        self,
        file_obj: Any,
        rewind: bool = False,
        size: int | None = None,
        content_type: str | None = None,
        num_retries: int | None = None,
        client: Any = None,
        predefined_acl: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        if rewind and hasattr(file_obj, "seek"):
            file_obj.seek(0)
        data = file_obj.read() if size is None else file_obj.read(size)
        self.upload_from_string(
            data,
            content_type=content_type,
            if_generation_match=if_generation_match,
        )

    def upload_from_filename(
        self,
        filename: str | os.PathLike[str],
        content_type: str | None = None,
        num_retries: int | None = None,
        client: Any = None,
        predefined_acl: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        raw = Path(filename).read_bytes()
        self.upload_from_string(
            raw,
            content_type=content_type,
            if_generation_match=if_generation_match,
        )

    def open(
        self,
        mode: str = "r",
        *,
        encoding: str | None = None,
        content_type: str | None = None,
        if_generation_match: int | None = None,
        **kwargs: Any,
    ) -> Any:
        if mode in {"r", "rt"}:
            text = self.download_as_text(encoding=encoding or "utf-8", if_generation_match=if_generation_match)
            return io.StringIO(text)
        if mode == "rb":
            raw = self.download_as_bytes(if_generation_match=if_generation_match)
            return io.BytesIO(raw)
        if mode in {"w", "wt"}:
            return _BlobWriteStream(
                self,
                binary=False,
                encoding=encoding or "utf-8",
                content_type=content_type,
                if_generation_match=if_generation_match,
            )
        if mode == "wb":
            return _BlobWriteStream(
                self,
                binary=True,
                encoding=encoding or "utf-8",
                content_type=content_type,
                if_generation_match=if_generation_match,
            )
        raise UnsupportedGcsApiError(f"unsupported_gcs_api:Blob.open(mode={mode!r})")

    def delete(
        self,
        client: Any = None,
        if_generation_match: int | None = None,
        timeout: Any = None,
        **kwargs: Any,
    ) -> None:
        self._store.delete(self.name, if_generation_match=if_generation_match)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedGcsApiError(f"unsupported_gcs_api:Blob.{attr}")


class LocalGcsBucket:
    """Fail-closed `google.cloud.storage.Bucket` replacement backed by `LocalGcsStore`."""

    def __init__(self, store: LocalGcsStore, name: str, *, dynamic: bool = False) -> None:
        self._bound_store = store
        self._dynamic = bool(dynamic)
        self.name = str(name or store.config.bucket_name)

    @property
    def _store(self) -> LocalGcsStore:
        if self._dynamic and _ACTIVE_STORE is not None:
            return _ACTIVE_STORE
        return self._bound_store

    def blob(self, blob_name: str, *, generation: int | None = None, **kwargs: Any) -> LocalGcsBlob:
        return LocalGcsBlob(self, blob_name, generation=generation)

    def get_blob(self, blob_name: str, *, generation: int | None = None, **kwargs: Any) -> LocalGcsBlob | None:
        info = self._store.stat(blob_name, allow_missing=True)
        if info is None:
            return None
        b = LocalGcsBlob(self, blob_name, generation=generation)
        b._apply_info(info)
        return b

    def list_blobs(
        self,
        *,
        prefix: str | None = None,
        max_results: int | None = None,
        match_glob: str | None = None,
        delimiter: str | None = None,
        **kwargs: Any,
    ) -> list[LocalGcsBlob]:
        paths = self._store.list_paths(
            prefix=prefix or "",
            max_results=max_results,
            match_glob=match_glob,
        )
        blobs: list[LocalGcsBlob] = []
        for rel in paths:
            b = LocalGcsBlob(self, rel)
            info = self._store.stat(rel, allow_missing=True)
            if info is not None:
                b._apply_info(info)
            blobs.append(b)
        return blobs

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedGcsApiError(f"unsupported_gcs_api:Bucket.{attr}")


class LocalGcsClient:
    """Fail-closed `google.cloud.storage.Client` replacement backed by `LocalGcsStore`."""

    def __init__(
        self,
        *args: Any,
        store: LocalGcsStore | None = None,
        dynamic: bool = False,
        **kwargs: Any,
    ) -> None:
        resolved = store or _ACTIVE_STORE
        if resolved is None:
            raise RuntimeError("gcs_shim_not_installed")
        self._bound_store = resolved
        self._dynamic = bool(dynamic or store is None)

    @property
    def _store(self) -> LocalGcsStore:
        if self._dynamic and _ACTIVE_STORE is not None:
            return _ACTIVE_STORE
        return self._bound_store

    def bucket(self, bucket_name: str, **kwargs: Any) -> LocalGcsBucket:
        return LocalGcsBucket(self._store, bucket_name, dynamic=self._dynamic)

    def get_bucket(self, bucket_or_name: Any, **kwargs: Any) -> LocalGcsBucket:
        name = getattr(bucket_or_name, "name", bucket_or_name)
        return LocalGcsBucket(self._store, str(name), dynamic=self._dynamic)

    def list_blobs(
        self,
        bucket_or_name: Any,
        *,
        prefix: str | None = None,
        max_results: int | None = None,
        match_glob: str | None = None,
        **kwargs: Any,
    ) -> list[LocalGcsBlob]:
        b = bucket_or_name if isinstance(bucket_or_name, LocalGcsBucket) else self.bucket(str(bucket_or_name))
        return b.list_blobs(prefix=prefix, max_results=max_results, match_glob=match_glob)

    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedGcsApiError(f"unsupported_gcs_api:Client.{attr}")


_INSTALL_LOCK = threading.RLock()
_ACTIVE_STORE: LocalGcsStore | None = None
_SAVED_MODULES: dict[str, Any] = {}
_SAVED_CLOUD_ATTR: tuple[bool, Any] = (False, None)
_INSTALLED = False


class _FailClosedStorageModule(types.ModuleType):
    def __getattr__(self, attr: str) -> Any:
        if attr.startswith("__") and attr.endswith("__"):
            raise AttributeError(attr)
        raise UnsupportedGcsApiError(f"unsupported_gcs_api:google.cloud.storage.{attr}")


def build_storage_module(store: LocalGcsStore | None = None) -> types.ModuleType:
    """Build a fail-closed replacement `google.cloud.storage` module.

    `Client()` resolves the currently active `LocalGcsStore` dynamically (falling back to
    `store` if explicitly passed), so modules that cached `from google.cloud import storage`
    across runtime lifecycles never talk to a stale store.
    """
    mod = _FailClosedStorageModule("google.cloud.storage")
    mod.__file__ = __file__

    class _DynamicClient(LocalGcsClient):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            resolved = _ACTIVE_STORE or store
            super().__init__(*args, store=resolved, dynamic=True, **kwargs)

    mod.Client = _DynamicClient  # type: ignore[attr-defined]
    mod.Bucket = LocalGcsBucket  # type: ignore[attr-defined]
    mod.Blob = LocalGcsBlob  # type: ignore[attr-defined]
    mod._r33_gcs_store = store  # type: ignore[attr-defined]
    return mod


def install_gcs_shim(config_or_store: GcsShimConfig | LocalGcsStore) -> LocalGcsStore:
    """Install the fail-closed local GCS shim into `sys.modules['google.cloud.storage']`."""
    global _ACTIVE_STORE, _INSTALLED, _SAVED_CLOUD_ATTR
    store = config_or_store if isinstance(config_or_store, LocalGcsStore) else LocalGcsStore(config_or_store)
    with _INSTALL_LOCK:
        if not _INSTALLED:
            for name in ("google", "google.cloud", "google.cloud.storage", "google.api_core", "google.api_core.exceptions"):
                _SAVED_MODULES[name] = sys.modules.get(name)
            cloud_mod = sys.modules.get("google.cloud")
            if cloud_mod is not None:
                _SAVED_CLOUD_ATTR = (hasattr(cloud_mod, "storage"), getattr(cloud_mod, "storage", None))
            else:
                _SAVED_CLOUD_ATTR = (False, None)
            _INSTALLED = True

        _ACTIVE_STORE = store
        storage_mod = build_storage_module(store)

        google_pkg = sys.modules.get("google")
        if google_pkg is None:
            google_pkg = types.ModuleType("google")
            google_pkg.__path__ = []  # type: ignore[attr-defined]
            sys.modules["google"] = google_pkg

        cloud_pkg = sys.modules.get("google.cloud")
        if cloud_pkg is None:
            cloud_pkg = types.ModuleType("google.cloud")
            cloud_pkg.__path__ = []  # type: ignore[attr-defined]
            sys.modules["google.cloud"] = cloud_pkg
            setattr(google_pkg, "cloud", cloud_pkg)

        sys.modules["google.cloud.storage"] = storage_mod
        setattr(cloud_pkg, "storage", storage_mod)

        # Ensure google.api_core.exceptions exposes compatible NotFound & PreconditionFailed.
        if "google.api_core.exceptions" not in sys.modules:
            try:
                __import__("google.api_core.exceptions")
            except ImportError:
                api_core_pkg = types.ModuleType("google.api_core")
                api_core_pkg.__path__ = []  # type: ignore[attr-defined]
                exc_mod = types.ModuleType("google.api_core.exceptions")
                exc_mod.NotFound = NotFound  # type: ignore[attr-defined]
                exc_mod.PreconditionFailed = PreconditionFailed  # type: ignore[attr-defined]
                api_core_pkg.exceptions = exc_mod  # type: ignore[attr-defined]
                sys.modules["google.api_core"] = api_core_pkg
                sys.modules["google.api_core.exceptions"] = exc_mod
                setattr(google_pkg, "api_core", api_core_pkg)

        return store


def uninstall_gcs_shim() -> None:
    """Restore original `google.cloud.storage` entries in `sys.modules`."""
    global _ACTIVE_STORE, _INSTALLED, _SAVED_CLOUD_ATTR
    with _INSTALL_LOCK:
        if not _INSTALLED:
            return
        for name, orig in _SAVED_MODULES.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig
        cloud_mod = sys.modules.get("google.cloud")
        if cloud_mod is not None:
            had_attr, orig_attr = _SAVED_CLOUD_ATTR
            if had_attr:
                setattr(cloud_mod, "storage", orig_attr)
            elif hasattr(cloud_mod, "storage"):
                delattr(cloud_mod, "storage")
        _SAVED_MODULES.clear()
        _ACTIVE_STORE = None
        _INSTALLED = False


def get_active_gcs_store() -> LocalGcsStore | None:
    with _INSTALL_LOCK:
        return _ACTIVE_STORE


@contextlib.contextmanager
def gcs_shim_context(config_or_store: GcsShimConfig | LocalGcsStore) -> Iterator[LocalGcsStore]:
    """Context manager installing the local GCS shim and restoring cleanly on exit."""
    store = install_gcs_shim(config_or_store)
    try:
        yield store
    finally:
        uninstall_gcs_shim()
