"""Tests for `gcs_shim`: mirror reads/writes, stage_list enforcement, if_generation_match, discovery, fail-closed."""
from __future__ import annotations

import io
import json
from pathlib import Path

import pytest

from scripts.r33_colab.shim.exceptions import ColabStageMissingError, UnsupportedGcsApiError
from scripts.r33_colab.shim.gcs_shim import (
    GcsShimConfig,
    NotFound,
    PreconditionFailed,
    gcs_shim_context,
)


def test_gcs_mirror_read_write_and_read_your_own_writes(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "universal" / "prep").mkdir(parents=True)
    (staged / "universal" / "prep" / "manifest.json").write_text('{"v":1}', encoding="utf-8")

    cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        stage_list=("universal/prep/manifest.json",),
    )
    with gcs_shim_context(cfg):
        from google.cloud import storage

        bucket = storage.Client().bucket("any-mirror-bucket")
        # Read from staged mirror
        b_in = bucket.blob("universal/prep/manifest.json")
        assert b_in.exists() is True
        b_in.reload()
        assert isinstance(b_in.generation, int) and b_in.generation >= 1
        assert b_in.size == 7
        assert json.loads(b_in.download_as_text()) == {"v": 1}

        # Write to outbox (never touches staged_dir)
        b_out = bucket.blob("walk_forward/oof_cohorts/c1/manifest.json")
        b_out.upload_from_string('{"status":"ready"}', content_type="application/json", if_generation_match=0)
        assert (outbox / "walk_forward/oof_cohorts/c1/manifest.json").is_file()
        assert not (staged / "walk_forward/oof_cohorts/c1/manifest.json").exists()
        # Outbox must not contain shim state files
        outbox_names = [p.name for p in outbox.rglob("*") if p.is_file()]
        assert outbox_names == ["manifest.json"]

        # Read-your-own-writes from outbox works even though not in stage_list
        assert json.loads(bucket.blob("walk_forward/oof_cohorts/c1/manifest.json").download_as_text()) == {
            "status": "ready"
        }


def test_gcs_stage_list_enforced_raises_colab_stage_missing(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "universal" / "prep").mkdir(parents=True)
    (staged / "universal" / "prep" / "allowed.json").write_text("ok", encoding="utf-8")
    (staged / "universal" / "prep" / "unstaged.json").write_text("secret", encoding="utf-8")

    cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        stage_list=("universal/prep/allowed.json",),
    )
    with gcs_shim_context(cfg):
        from google.cloud import storage

        bucket = storage.Client().bucket("mirror")
        assert bucket.blob("universal/prep/allowed.json").download_as_text() == "ok"

        for op_name, fn in (
            ("download_as_bytes", lambda b: b.download_as_bytes()),
            ("download_as_text", lambda b: b.download_as_text()),
            ("download_to_file", lambda b: b.download_to_file(io.BytesIO())),
            ("download_to_filename", lambda b: b.download_to_filename(tmp_path / "dl.txt")),
            ("open_r", lambda b: b.open("r")),
            ("reload", lambda b: b.reload()),
            ("exists", lambda b: b.exists()),
        ):
            blob = bucket.blob("universal/prep/unstaged.json")
            with pytest.raises(ColabStageMissingError) as exc_info:
                fn(blob)
            assert str(exc_info.value) == "colab_stage_missing:universal/prep/unstaged.json", op_name


def test_gcs_if_generation_match_zero_and_nonzero_and_delete(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "existing.txt").parent.mkdir(parents=True, exist_ok=True)
    (staged / "existing.txt").write_text("from-stage", encoding="utf-8")
    (staged / "journal" / "preexisting.json").parent.mkdir(parents=True, exist_ok=True)
    (staged / "journal" / "preexisting.json").write_text('{"pre":1}', encoding="utf-8")

    cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        stage_list=("existing.txt", "journal/preexisting.json"),
        writable_prefixes=("journal/",),
    )
    with gcs_shim_context(cfg):
        from google.api_core.exceptions import NotFound as ApiNotFound
        from google.api_core.exceptions import PreconditionFailed as ApiPreconditionFailed
        from google.cloud import storage

        bucket = storage.Client().bucket("mirror")

        # 1a. S6: Writing or deleting outside writable_prefixes fails closed with PermissionError
        with pytest.raises(PermissionError, match="gcs_write_outside_writable_prefixes:existing.txt"):
            bucket.blob("existing.txt").upload_from_string("overwrite")
        with pytest.raises(PermissionError, match="gcs_delete_outside_writable_prefixes:existing.txt"):
            bucket.blob("existing.txt").delete()

        # 1b. PreconditionFailed when if_generation_match=0 collides with staged object inside writable prefix
        with pytest.raises(ApiPreconditionFailed):
            bucket.blob("journal/preexisting.json").upload_from_string("overwrite", if_generation_match=0)

        # 2. Writable prefix missing object raises NotFound on reload (TrainingCallJournal pattern)
        jblob = bucket.blob("journal/v1/step.json")
        assert jblob.exists() is False
        with pytest.raises(ApiNotFound):
            jblob.reload()

        # 3. Create with if_generation_match=0 succeeds and sets integer generation
        jblob.upload_from_string('{"state":"intent"}', content_type="application/json", if_generation_match=0)
        gen1 = jblob.generation
        assert isinstance(gen1, int) and gen1 >= 1

        # 4. Second create with if_generation_match=0 fails with PreconditionFailed
        with pytest.raises(PreconditionFailed):
            bucket.blob("journal/v1/step.json").upload_from_string('{"state":"dup"}', if_generation_match=0)

        # 5. Update with wrong generation fails, right generation succeeds
        with pytest.raises(PreconditionFailed):
            bucket.blob("journal/v1/step.json").upload_from_string('{"state":"bad"}', if_generation_match=gen1 + 99)
        jblob2 = bucket.blob("journal/v1/step.json")
        jblob2.upload_from_string('{"state":"done"}', if_generation_match=gen1)
        gen2 = jblob2.generation
        assert gen2 > gen1

        # 6. download_as_bytes honors if_generation_match
        with pytest.raises(PreconditionFailed):
            bucket.blob("journal/v1/step.json").download_as_bytes(if_generation_match=gen1)
        assert json.loads(bucket.blob("journal/v1/step.json").download_as_bytes(if_generation_match=gen2)) == {
            "state": "done"
        }

        # 7. delete honors if_generation_match and removes object
        with pytest.raises(PreconditionFailed):
            bucket.blob("journal/v1/step.json").delete(if_generation_match=gen1)
        bucket.blob("journal/v1/step.json").delete(if_generation_match=gen2)
        assert bucket.blob("journal/v1/step.json").exists() is False
        with pytest.raises(NotFound):
            bucket.blob("journal/v1/step.json").delete()


def test_gcs_file_open_upload_download_list_and_path_traversal(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "a").mkdir(parents=True)
    (staged / "a" / "f1.bin").write_bytes(b"\x00\x01\x02")
    (staged / "a" / "f2.txt").write_text("hello", encoding="utf-8")

    cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        stage_list=("a/f1.bin", "a/f2.txt"),
    )
    with gcs_shim_context(cfg):
        from google.cloud import storage

        client = storage.Client()
        bucket = client.bucket("mirror")

        # blob.open write/read
        with bucket.blob("out/stream.txt").open("w") as fh:
            fh.write("line1\nline2")
        with bucket.blob("out/stream.txt").open("r") as fh:
            assert fh.read() == "line1\nline2"

        with bucket.blob("out/stream.bin").open("wb", if_generation_match=0) as fh:
            fh.write(b"abc123")
        with bucket.blob("out/stream.bin").open("rb") as fh:
            assert fh.read() == b"abc123"

        # upload_from_file / upload_from_filename / download_to_file / download_to_filename
        src_file = tmp_path / "upload_src.dat"
        src_file.write_bytes(b"payload-bytes")
        bucket.blob("out/from_filename.dat").upload_from_filename(src_file)
        dst_file = tmp_path / "download_dst.dat"
        bucket.blob("out/from_filename.dat").download_to_filename(dst_file)
        assert dst_file.read_bytes() == b"payload-bytes"

        buf = io.BytesIO(b"from-fileobj")
        bucket.blob("out/from_fileobj.dat").upload_from_file(buf, rewind=True)
        out_buf = io.BytesIO()
        bucket.blob("out/from_fileobj.dat").download_to_file(out_buf)
        assert out_buf.getvalue() == b"from-fileobj"

        # list_blobs + get_blob
        listed = [b.name for b in bucket.list_blobs(prefix="a/")]
        assert listed == ["a/f1.bin", "a/f2.txt"]
        assert [b.name for b in bucket.list_blobs(prefix="a/", max_results=1)] == ["a/f1.bin"]
        assert [b.name for b in client.list_blobs("mirror", prefix="out/", match_glob="*.dat")] == [
            "out/from_filename.dat",
            "out/from_fileobj.dat",
        ]
        gb = bucket.get_blob("a/f2.txt")
        assert gb is not None and gb.size == 5

        # Path traversal strictly rejected
        for bad in ("../escape.txt", "/etc/passwd", "a/../../b", "gs://bucket/a", r"a\b"):
            with pytest.raises(ValueError):
                bucket.blob(bad)


def test_gcs_read_set_discovery_produces_deterministic_stage_list(tmp_path: Path) -> None:
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "prep").mkdir(parents=True)
    (staged / "prep" / "b.npz").write_bytes(b"BBB")
    (staged / "prep" / "a.json").write_text('{"a":1}', encoding="utf-8")
    (staged / "prep" / "unused.npz").write_bytes(b"UNUSED")

    discover_cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        discover_reads=True,
    )
    stage_list_file = tmp_path / "stage_list.json"
    with gcs_shim_context(discover_cfg) as store:
        from google.cloud import storage

        bucket = storage.Client().bucket("mirror")
        assert bucket.blob("prep/b.npz").download_as_bytes() == b"BBB"
        assert bucket.blob("prep/a.json").download_as_text() == '{"a":1}'
        # Writing & reading back an outbox file must NOT pollute discovered staged reads
        bucket.blob("oof/w0.npz").upload_from_string(b"OUT")
        assert bucket.blob("oof/w0.npz").download_as_bytes() == b"OUT"

        doc = store.write_stage_list(stage_list_file)
        assert doc["paths"] == ["prep/a.json", "prep/b.npz"]
        assert len(doc["files"]) == 2

    # Replay with discovered stage_list in strict mode
    loaded = json.loads(stage_list_file.read_text(encoding="utf-8"))
    strict_cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=tmp_path / "outbox2",
        stage_list=tuple(loaded["paths"]),
    )
    with gcs_shim_context(strict_cfg):
        from google.cloud import storage

        bucket = storage.Client().bucket("mirror")
        assert bucket.blob("prep/a.json").download_as_text() == '{"a":1}'
        assert bucket.blob("prep/b.npz").download_as_bytes() == b"BBB"
        with pytest.raises(ColabStageMissingError) as exc_info:
            bucket.blob("prep/unused.npz").download_as_bytes()
        assert str(exc_info.value) == "colab_stage_missing:prep/unused.npz"


def test_gcs_unknown_apis_fail_closed(tmp_path: Path) -> None:
    cfg = GcsShimConfig(staged_dir=tmp_path / "staged", outbox_dir=tmp_path / "outbox")
    with gcs_shim_context(cfg):
        from google.cloud import storage

        with pytest.raises(UnsupportedGcsApiError):
            _ = storage.TransferManager
        client = storage.Client()
        with pytest.raises(UnsupportedGcsApiError):
            client.create_bucket("nope")
        bucket = client.bucket("mirror")
        with pytest.raises(UnsupportedGcsApiError):
            bucket.copy_blob("a", bucket, "b")
        blob = bucket.blob("x.txt")
        with pytest.raises(UnsupportedGcsApiError):
            blob.generate_signed_url()
        with pytest.raises(UnsupportedGcsApiError):
            blob.open("a")


def test_gcs_stat_list_and_reads_avoid_state_rewrites_and_full_file_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S3: stat/list_blobs/exists/read_bytes do not rewrite state.json or load full files on stat."""
    staged = tmp_path / "staged"
    outbox = tmp_path / "outbox"
    (staged / "prep").mkdir(parents=True)
    big_file = staged / "prep" / "batch_0.bin"
    big_file.write_bytes(b"0123456789abcdef" * 1024)

    cfg = GcsShimConfig(
        staged_dir=staged,
        outbox_dir=outbox,
        stage_list=("prep/batch_0.bin",),
    )
    with gcs_shim_context(cfg) as store:
        from google.cloud import storage

        bucket = storage.Client().bucket("mirror")
        state_file = store.state_dir / "state.json"

        # 1. stat / exists / list_blobs / read_bytes must NOT create or rewrite state.json
        assert bucket.blob("prep/batch_0.bin").exists() is True
        blobs = bucket.list_blobs(prefix="prep/")
        assert len(blobs) == 1
        assert blobs[0].size == 16 * 1024
        assert not state_file.exists(), "Read-only ops must not rewrite state.json"

        # 2. stat() / list_blobs() must NOT call Path.read_bytes() on the data file
        orig_read_bytes = Path.read_bytes

        def _forbid_data_read_bytes(self: Path) -> bytes:
            if self.resolve() == big_file.resolve():
                raise AssertionError("stat/list_blobs must not read full file bytes")
            return orig_read_bytes(self)

        monkeypatch.setattr(Path, "read_bytes", _forbid_data_read_bytes)
        listed = bucket.list_blobs(prefix="prep/")
        assert listed[0].size == 16 * 1024
        b = bucket.get_blob("prep/batch_0.bin")
        assert b is not None and b.size == 16 * 1024

        # 3. Lazy md5_hash & etag compute via streaming and cache across accesses
        md5_first = b.md5_hash
        etag_first = b.etag
        assert isinstance(md5_first, str) and len(md5_first) > 0
        assert isinstance(etag_first, str) and etag_first.startswith('"')
        assert b.md5_hash == md5_first
        assert b.etag == etag_first
        assert not state_file.exists()
