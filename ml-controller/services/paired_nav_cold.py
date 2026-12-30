"""Immutable NAV cold payloads with bounded D1 read views.

The original manifest, checksum and prospective clock never change. Full payloads
are gzip objects under a held, content-addressed prefix. A view is explicitly a
projection, never passed off as the original payload checksum.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import time
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

PREFIX = 'paired-nav-cold/v1/'
COLD_DAYS = 3650
VIEW_LIMIT = 2 * 1024 * 1024
TABLE = 'paired_nav_cold_objects_v1'


def available(query):
    return bool(query("SELECT name FROM sqlite_master WHERE type='table' AND name=?", [TABLE]))


def production_store():
    bucket_name = os.environ.get('GCS_BUCKET_NAME', '').strip()
    if not bucket_name:
        return None
    from google.cloud import storage
    return ColdObjects(storage.Client().bucket(bucket_name))


class ColdObjects:
    def __init__(self, bucket):
        self.bucket = bucket

    def put(self, path, checksum):
        from google.api_core.exceptions import PreconditionFailed
        key = PREFIX + checksum + '.json.gz'
        blob = self.bucket.blob(key, chunk_size=8 * 1024 * 1024)
        # Object hold protects this prefix from unrelated bucket lifecycle rules.
        # Release is a separately governed operation after the retention deadline.
        try:
            blob.upload_from_filename(path, content_type='application/gzip', if_generation_match=0)
        except PreconditionFailed:
            pass  # Immutable retry; verify the existing object below.
        blob.reload()
        if blob.temporary_hold is not True:
            # Python Storage uploads omit temporaryHold from writable metadata.
            # Explicitly patch the observed object generation before publication.
            generation, metageneration = blob.generation, blob.metageneration
            blob.temporary_hold = True
            blob.patch(if_generation_match=generation, if_metageneration_match=metageneration)
            blob.reload()
        if blob.temporary_hold is not True:
            raise RuntimeError('paired_nav_cold_object_hold_missing')
        return key

    def download(self, key, path):
        if not key.startswith(PREFIX) or '..' in key:
            raise ValueError('paired_nav_cold_key_invalid')
        self.bucket.blob(key, chunk_size=8 * 1024 * 1024).download_to_filename(path)


def _canonical(value):
    from services.pipeline_json_transport import CANONICAL_INLINE_NODES, iter_json_bytes
    return (piece.decode('utf-8') for piece in
            iter_json_bytes(value, sort_keys=True, allow_nan=False, default=None,
                            inline_nodes=CANONICAL_INLINE_NODES))


@contextmanager
def packed(pieces):
    """Bounded serialization; never construct a second full raw JSON string."""
    with tempfile.TemporaryDirectory(prefix='nav-cold-') as directory:
        path = os.path.join(directory, 'payload.gz')
        hasher, size, chars = hashlib.sha256(), 0, 0
        started = time.monotonic()
        with open(path, 'wb') as output:
            with gzip.GzipFile(fileobj=output, mode='wb', mtime=0) as zipped:
                for piece in pieces:
                    # iterencode can emit a large single string: bound encoding copies.
                    for start in range(0, len(piece), 20000):
                        chunk = piece[start:start + 20000]
                        raw = chunk.encode('utf-8')
                        hasher.update(raw); size += len(raw); chars += len(chunk)
                        zipped.write(raw)
        logging.getLogger(__name__).info("[NavColdSeal] phase=encode_compress seconds=%.3f raw_bytes=%d compressed_bytes=%d", time.monotonic()-started,size,os.path.getsize(path))
        yield path, hasher.hexdigest(), size, max(1, (chars + 19999) // 20000)


@contextmanager
def _downloaded_file(store, key):
    with tempfile.TemporaryDirectory(prefix='nav-read-') as directory:
        path = os.path.join(directory, 'payload.gz')
        started = time.monotonic()
        store.download(key, path)
        logging.getLogger(__name__).info("[NavColdRead] phase=download seconds=%.3f compressed_bytes=%d",time.monotonic()-started,os.path.getsize(path))
        yield path


@contextmanager
def verified_file(store, key, checksum, byte_count):
    with _downloaded_file(store, key) as path:
        started = time.monotonic()
        hasher, size = hashlib.sha256(), 0
        with gzip.open(path, 'rb') as source:
            while raw := source.read(1024 * 1024):
                size += len(raw)
                if size > byte_count:
                    raise RuntimeError('paired_nav_cold_size_mismatch')
                hasher.update(raw)
        if size != byte_count or hasher.hexdigest() != checksum:
            raise RuntimeError('paired_nav_cold_checksum_mismatch')
        logging.getLogger(__name__).info('[NavColdRead] phase=verify_hash seconds=%.3f',time.monotonic()-started)
        yield path


class _VerifiedJsonSource:
    """Hash the parser's actual raw bytes, including BOM and numeric replay.

    The JSON reader rewinds only to byte zero or immediately after its BOM.
    A replay starts a new hash; partial/failed parses never publish a verdict.
    """
    def __init__(self, source, checksum, byte_count):
        self.source, self.checksum, self.limit = source, checksum, byte_count
        self.hasher, self.size = hashlib.sha256(), 0

    def tell(self):
        return self.size

    def read(self, size=-1):
        raw = self.source.read(size)
        self.size += len(raw)
        if self.size > self.limit:
            raise RuntimeError('paired_nav_cold_size_mismatch')
        self.hasher.update(raw)
        return raw

    def readinto(self, target):
        raw = self.read(len(target))
        target[:len(raw)] = raw
        return len(raw)

    def seek(self, offset, whence=0):
        if whence != 0 or offset not in (0, 3, self.size):
            raise ValueError('paired_nav_cold_parser_seek_invalid')
        if offset != self.size:
            self.source.seek(0)
            self.hasher, self.size = hashlib.sha256(), 0
            if offset:
                self.read(offset)
        return self.size

    def verify(self):
        # Explicitly exhaust even if a future decoder returns after its prefix.
        while self.read(1024 * 1024):
            pass
        if self.size != self.limit or self.hasher.hexdigest() != self.checksum:
            raise RuntimeError('paired_nav_cold_checksum_mismatch')


def parse_file(path, *, prefixes=None, checksum=None, byte_count=None):
    """Decode verified bytes with shared keys and exact numeric fallback."""
    from services.streaming_json_reader import load
    from ijson.common import JSONError
    with gzip.open(path, 'rb') as source:
        if checksum is None and byte_count is None:
            return load(source, prefixes=prefixes)
        if checksum is None or byte_count is None:
            raise ValueError('paired_nav_cold_verification_identity_incomplete')
        verified = _VerifiedJsonSource(source, checksum, byte_count)
        try:
            value = load(verified, prefixes=prefixes)
        except (JSONError, StopIteration):
            # Preserve checksum failure precedence for corrupted objects. A
            # valid-hash but invalid JSON object still raises its parser error.
            verified.verify()
            raise
        verified.verify()
        return value


def migration_payload(path, kind):
    """Read only the bounded D1 projection when migrating a large context.

    The packed original was already checksum-verified and is archived unchanged.
    Reconstructing its complete history in Python is unnecessary for this step.
    """
    if kind != 'allocation_context':
        return parse_file(path)
    import ijson
    from decimal import Decimal
    wanted = {'schema_version', 'snapshot_kind', 'signal_date', 'source_run_id'}
    wanted.update('content.' + k for k in ('upstream_allocation_context_snapshot_id',
        'trading_config', 'risk_config', 'formal_baseline_identity', 'opb_control_execution'))
    wanted.update('content.inputs.' + k for k in ('nav_control_context', 'ranking_config', 'ensemble_v2_cfg'))
    wanted.update('content.capture.' + k for k in ('status', 'allocation_contract'))
    wanted.add('content.capture.opb_packet.status')
    wanted.update('content.capture.opb_packet.prior_artifact.' + k for k in
        ('production_control_ready', 'candidate_checksum', 'publication_receipt_checksum'))
    payload, builder, selected, depth = {'content': {}}, None, None, 0
    def assign(key, value):
        parent = payload
        parts = key.split('.')
        for part in parts[:-1]:
            parent = parent.setdefault(part, {})
        parent[parts[-1]] = value
    with gzip.open(path, 'rb') as source:
        for prefix, event, value in ijson.parse(source, use_float=False):
            if isinstance(value, Decimal):
                value = float(value)
            if builder is None and prefix in wanted:
                selected, builder, depth = prefix, ijson.ObjectBuilder(), 0
            if builder is not None:
                builder.event(event, value)
                depth += int(event in ('start_map', 'start_array')) - int(event in ('end_map', 'end_array'))
                if depth == 0:
                    assign(selected, builder.value)
                    builder = None
            elif prefix == 'content.capture.allocation_candidates' and event == 'start_array':
                assign(prefix, [])
            elif prefix == 'content.capture.allocation_candidates.item' and event not in ('end_map', 'end_array'):
                assign('content.capture.allocation_candidates', [None])
    return payload


def view_for(payload):
    kind = payload['snapshot_kind']
    if kind == 'execution_pair':
        return None  # Python execution consumes the full cold object.
    if kind == 'allocation_pair':
        content = payload['content']
        view = {k: content[k] for k in ('owner', 'candidate_checksum',
            'candidate_artifact_id', 'baseline_checksum', 'configuration_checksum', 'pair_id',
            'route_effect') if k in content}
        if 'configuration' in content:
            # The full allocator policy is bound by configuration_checksum and
            # retained in the immutable cold object. Worker proof consumers need
            # the other configuration fields, not this unbounded model payload.
            view['configuration'] = {k: v for k, v in content['configuration'].items()
                if k != 'allocator_policies'}
            bundle = view['configuration'].get('strategy_bundle')
            if isinstance(bundle, dict):
                # Full candidate trading policies can exceed D1's 2 MiB read
                # bound. The held cold object and configuration_checksum bind
                # their exact bytes; Worker proofs need only these compact tags.
                proof_fields = ('schema_version', 'comparison_unit', 'declared_signal_date',
                    'baseline_l3_identity', 'candidate_l3_identity', 'bundle_checksum',
                    'source_evidence_checksum', 'production_effect', 'strategy_ab')
                view['configuration']['strategy_bundle'] = {
                    k: bundle[k] for k in proof_fields if k in bundle}
        tag = ((content.get('configuration') or {}).get('strategy_bundle') or {}).get('strategy_ab') or {}
        if tag.get('role') == 'B' and (tag.get('baseline_primary') or {}).get('role') == 'A':
            view['allocation_preview'] = {role: [
                {key: row[key] for key in ('symbol', 'allocation_weight')}
                for row in (content[arm]['output'])]
                for role, arm in (('A', 'baseline'), ('B', 'candidate'))}
        return {**payload, 'content': view}
    if kind != 'allocation_context':
        return payload  # Allocation plans and fill receipts preserve original bytes.
    content = payload['content']
    inputs, capture = content.get('inputs') or {}, content.get('capture') or {}
    parent = {k: content[k] for k in ('upstream_allocation_context_snapshot_id', 'trading_config',
        'risk_config', 'formal_baseline_identity', 'opb_control_execution') if k in content}
    parent['inputs'] = {k: inputs[k] for k in ('nav_control_context', 'ranking_config', 'ensemble_v2_cfg') if k in inputs}
    parent['capture'] = {k: capture[k] for k in ('status', 'allocation_contract') if k in capture}
    # Only emptiness matters; never turn missing/invalid candidates into an empty pool.
    candidates = capture.get('allocation_candidates')
    if isinstance(candidates, list):
        parent['capture']['allocation_candidates'] = [] if not candidates else [None]
    packet = capture.get('opb_packet') or {}
    parent['capture']['opb_packet'] = {'status': packet.get('status'), 'prior_artifact': {
        k: (packet.get('prior_artifact') or {}).get(k) for k in
        ('production_control_ready', 'candidate_checksum', 'publication_receipt_checksum')}}
    return {**payload, 'content': parent}


def _row(query, snapshot_id):
    rows = query('SELECT * FROM paired_nav_cold_objects_v1 WHERE snapshot_id=?', [snapshot_id])
    return rows[0] if len(rows) == 1 else None


def load_from_locator(*, object_key, checksum, byte_count, snapshot_id, snapshot_kind='allocation_context',
                      store=None, materialize=True, prefixes=None, source_tag='paper_authority'):
    """Load and SHA-256 verify a cold payload directly from GCS using an authoritative locator.

    Never touches Learning D1 (`paired_nav_cold_objects_v1`).
    """
    store = store or production_store()
    if store is None:
        raise RuntimeError('paired_nav_cold_store_unavailable')
    started = time.monotonic()
    from services.paired_nav_read_cache import cached_verified_read, cached_verified_file
    locator_meta = {
        'source_tag': source_tag,
        'snapshot_id': snapshot_id,
        'snapshot_kind': snapshot_kind,
        'object_key': object_key,
        'payload_checksum': checksum,
        'payload_bytes': int(byte_count),
    }
    source_key = (source_tag, json.dumps(locator_meta, sort_keys=True))
    key = (*source_key, materialize, tuple(sorted(prefixes)) if prefixes is not None else None)
    def read():
        parsed = []
        @contextmanager
        def acquire():
            if not materialize:
                with verified_file(store, object_key, checksum, int(byte_count)) as path:
                    yield path
                return
            with _downloaded_file(store, object_key) as path:
                parsed.append(parse_file(path, prefixes=prefixes,
                    checksum=checksum, byte_count=int(byte_count)))
                yield path
        with cached_verified_file(source_key, acquire) as path:
            if not materialize:
                return True
            return parsed[0] if parsed else parse_file(path, prefixes=prefixes)
    cacheable = (prefixes is not None or int(byte_count) <= 16 * 1024 * 1024
                 or (snapshot_kind != 'allocation_context' and int(byte_count) <= 128 * 1024 * 1024))
    result = cached_verified_read(key, read) if cacheable else read()
    logging.getLogger(__name__).info('[NavColdRead] source=%s snapshot=%s bytes=%s projection=%s seconds=%.2f',
        source_tag, snapshot_id, byte_count, 'inventory' if prefixes else 'full', time.monotonic() - started)
    return result


def load(query, manifest, store=None, *, materialize=True, prefixes=None):
    from services.l4_opb_replay_timing import current_day_timing
    timing = current_day_timing()
    t_d1 = time.perf_counter() if timing is not None else 0.0
    if not available(query):
        if timing is not None:
            timing.read_snapshot_d1_s += time.perf_counter() - t_d1
        return None
    row = _row(query, manifest['snapshot_id'])
    if timing is not None:
        timing.read_snapshot_d1_s += time.perf_counter() - t_d1
    if row is None:
        return None
    if row['payload_checksum'] != manifest['payload_checksum']:
        raise RuntimeError('paired_nav_cold_manifest_mismatch')
    store = store or production_store()
    if store is None:
        raise RuntimeError('paired_nav_cold_store_unavailable')
    started = time.monotonic()
    from services.paired_nav_read_cache import cached_verified_read, cached_verified_file, query_cache_identity
    # Both mutable metadata rows were freshly read above. File and projection
    # caches share one tmpfs budget and never survive the job.
    source_key = (query_cache_identity(query), json.dumps(manifest, sort_keys=True), json.dumps(row, sort_keys=True))
    key = (*source_key, materialize, tuple(sorted(prefixes)) if prefixes is not None else None)
    def read():
        parsed = []
        @contextmanager
        def acquire():
            if not materialize:
                with verified_file(store, row['object_key'], row['payload_checksum'], row['payload_bytes']) as path:
                    yield path
                return
            t_dl = time.perf_counter() if timing is not None else 0.0
            with _downloaded_file(store, row['object_key']) as path:
                if timing is not None:
                    timing.read_snapshot_gcs_s += time.perf_counter() - t_dl
                    try:
                        timing.snapshot_gz_bytes = os.path.getsize(path)
                    except OSError:
                        timing.snapshot_gz_bytes = int(row.get('payload_bytes') or 0)
                # First acquisition parses and verifies one decompression pass.
                # The file cache sees this path only AFTER complete validation.
                t_parse = time.perf_counter() if timing is not None else 0.0
                parsed.append(parse_file(path, prefixes=prefixes,
                    checksum=row['payload_checksum'], byte_count=row['payload_bytes']))
                if timing is not None:
                    timing.read_snapshot_parse_s += time.perf_counter() - t_parse
                yield path
        with cached_verified_file(source_key, acquire) as path:
            if not materialize:
                return True
            if parsed:
                return parsed[0]
            t_parse = time.perf_counter() if timing is not None else 0.0
            if timing is not None and timing.snapshot_gz_bytes == 0:
                try:
                    timing.snapshot_gz_bytes = os.path.getsize(path)
                except OSError:
                    timing.snapshot_gz_bytes = int(row.get('payload_bytes') or 0)
            out = parse_file(path, prefixes=prefixes)
            if timing is not None:
                timing.read_snapshot_parse_s += time.perf_counter() - t_parse
            return out
    # Never serialize giant complete histories merely to discover a cache miss.
    cacheable = (prefixes is not None or row['payload_bytes'] <= 16 * 1024 * 1024
                 or (manifest['snapshot_kind'] != 'allocation_context' and row['payload_bytes'] <= 128 * 1024 * 1024))
    result = cached_verified_read(key, read) if cacheable else read()
    logging.getLogger(__name__).info('[NavColdRead] snapshot=%s bytes=%s projection=%s seconds=%.2f',
        manifest['snapshot_id'], row['payload_bytes'], 'inventory' if prefixes else 'full', time.monotonic() - started)
    return result


def upload_and_prepare_cold(*, snapshot_id, payload, store, stamp, packed_payload=None):
    """Upload gzipped payload to GCS with hold + readback verification; prepare Learning view/receipt records.

    Separated from Learning D1 writes (Card #200 N1) so authoritative Paper manifests
    can commit and Learning cold projection writes can defer to GCS outbox on D1 failure.
    """
    from services.paired_nav_journal import encode
    view = view_for(payload)
    raw_view = encode(view) if view is not None else ''
    if len(raw_view.encode('utf-8')) > VIEW_LIMIT:
        raise RuntimeError('paired_nav_cold_view_too_large')
    def publish_gcs(bundle):
        path, checksum, size, part_count = bundle
        started = time.monotonic()
        key = store.put(path, checksum)
        logging.getLogger(__name__).info("[NavColdSeal] phase=upload_and_hold seconds=%.3f", time.monotonic() - started)
        with verified_file(store, key, checksum, size):
            pass
        chunks = [raw_view[i:i + 20000] for i in range(0, len(raw_view), 20000)]
        view_checksum = hashlib.sha256(raw_view.encode('utf-8')).hexdigest()
        view_kind = (
            'opb_context_v1' if payload['snapshot_kind'] == 'allocation_context'
            else 'allocation_proof_v1' if payload['snapshot_kind'] == 'allocation_pair'
            else 'full' if view is not None
            else 'none'
        )
        cold_receipt = {
            'snapshot_id': snapshot_id,
            'payload_checksum': checksum,
            'object_key': key,
            'payload_bytes': size,
            'original_part_count': part_count,
            'view_kind': view_kind,
            'view_checksum': view_checksum,
            'view_part_count': len(chunks),
            'verified_at': stamp.isoformat(),
            'retain_until': (stamp + timedelta(days=COLD_DAYS)).isoformat(),
        }
        return cold_receipt, chunks
    if packed_payload is not None:
        return publish_gcs(packed_payload)
    with packed(_canonical(payload)) as bundle:
        return publish_gcs(bundle)


def write_cold_projection(*, query, writer, cold_receipt, view_chunks):
    """Write Learning `paired_nav_cold_views_v1` and `paired_nav_cold_objects_v1` projection rows + readback."""
    from services.paired_nav_journal import _write
    if not available(query):
        raise RuntimeError('paired_nav_cold_migration_0048_missing')
    snapshot_id = cold_receipt['snapshot_id']
    old = _row(query, snapshot_id)
    if old and old['payload_checksum'] != cold_receipt['payload_checksum']:
        raise RuntimeError('paired_nav_cold_immutable_conflict')
    started = time.monotonic()
    raw_view = ''.join(view_chunks)
    for start in range(0, len(view_chunks), 10):
        _write(writer, [(
            'INSERT INTO paired_nav_cold_views_v1(snapshot_id,part_no,payload_text) '
            'VALUES(?,?,?) ON CONFLICT(snapshot_id,part_no) DO NOTHING',
            [snapshot_id, i, view_chunks[i]],
        ) for i in range(start, min(start + 10, len(view_chunks)))])
    rows = query('SELECT part_no,payload_text FROM paired_nav_cold_views_v1 WHERE snapshot_id=? ORDER BY part_no', [snapshot_id])
    if [r['part_no'] for r in rows] != list(range(len(view_chunks))) or ''.join(r['payload_text'] for r in rows) != raw_view:
        raise RuntimeError('paired_nav_cold_view_readback_failed')
    columns = ('snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,'
        'view_kind,view_checksum,view_part_count,verified_at,retain_until')
    values = [cold_receipt[k] for k in columns.split(',')]
    _write(writer, [(
        f'INSERT INTO {TABLE}({columns}) VALUES({",".join("?" for _ in values)}) '
        'ON CONFLICT(snapshot_id) DO NOTHING',
        values,
    )])
    row = _row(query, snapshot_id)
    if not row or any(row[k] != v for k, v in zip(columns.split(',')[:8], values[:8])):
        raise RuntimeError('paired_nav_cold_receipt_readback_failed')
    logging.getLogger(__name__).info("[NavColdSeal] phase=d1_view_receipt seconds=%.3f", time.monotonic() - started)
    return row


def seal(*, query, writer, snapshot_id, payload, store, stamp, packed_payload=None):
    if not available(query):
        raise RuntimeError('paired_nav_cold_migration_0048_missing')
    def publish(bundle):
        old = _row(query, snapshot_id)
        if old and old['payload_checksum'] != bundle[1]:
            raise RuntimeError('paired_nav_cold_immutable_conflict')
        cold_receipt, chunks = upload_and_prepare_cold(
            snapshot_id=snapshot_id, payload=payload, store=store, stamp=stamp, packed_payload=bundle)
        return write_cold_projection(
            query=query, writer=writer, cold_receipt=cold_receipt, view_chunks=chunks)
    if packed_payload is not None:
        return publish(packed_payload)
    with packed(_canonical(payload)) as bundle:
        return publish(bundle)


def legacy_pieces(query, snapshot_id, count=None):
    cursor = -1
    while True:
        rows = query('SELECT part_no,payload_text FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? AND part_no>? ORDER BY part_no LIMIT 50', [snapshot_id, cursor])
        if not rows:
            break
        for row in rows:
            if row['part_no'] != cursor + 1:
                raise RuntimeError('paired_nav_parts_incomplete')
            cursor = row['part_no']
            yield row['payload_text']
    if count is not None and cursor + 1 != count:
        raise RuntimeError('paired_nav_parts_incomplete')


def migrate_snapshot(*, query, writer, snapshot_id, store=None, now=None):
    """Archive + verify only. Original manifest and hot payload stay untouched."""
    rows = query('SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?', [snapshot_id])
    if len(rows) != 1:
        raise RuntimeError('paired_nav_orphan_requires_recovery_not_migration')
    manifest = rows[0]
    store = store or production_store()
    if store is None:
        raise RuntimeError('paired_nav_cold_store_unavailable')
    if _row(query, snapshot_id):
        load(query, manifest, store, materialize=False)
        return _row(query, snapshot_id)
    with packed(legacy_pieces(query, snapshot_id, manifest['part_count'])) as bundle:
        if bundle[1] != manifest['payload_checksum']:
            raise RuntimeError('paired_nav_snapshot_checksum_mismatch')
        payload = migration_payload(bundle[0], manifest['snapshot_kind'])
        if any(payload[k] != manifest[k] for k in ('snapshot_kind', 'signal_date', 'source_run_id')):
            raise RuntimeError('paired_nav_manifest_identity_mismatch')
        return seal(query=query, writer=writer, snapshot_id=snapshot_id, payload=payload, store=store,
            stamp=now or datetime.now(timezone.utc), packed_payload=bundle)


def release_hot_copy(*, query, writer, snapshot_id, expected_checksum, approval_id, store=None):
    """Explicitly approved, exact-object retirement after fresh cold readback.

    Hard references still resolve through the unchanged manifest and cold reader.
    Missing-manifest rows are never eligible for this deletion path.
    """
    from services.paired_nav_journal import _write
    if not isinstance(approval_id, str) or not approval_id.strip():
        raise ValueError('paired_nav_hot_release_approval_required')
    rows = query('SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?', [snapshot_id])
    if len(rows) != 1 or rows[0]['payload_checksum'] != expected_checksum:
        raise RuntimeError('paired_nav_hot_release_identity_invalid')
    receipt = _row(query, snapshot_id)
    if not receipt or receipt['payload_checksum'] != expected_checksum:
        raise RuntimeError('paired_nav_hot_release_cold_missing')
    store = store or production_store()
    if store is None:
        raise RuntimeError('paired_nav_cold_store_unavailable')
    released = query('SELECT snapshot_id FROM paired_nav_hot_releases_v1 WHERE snapshot_id=?', [snapshot_id])
    with verified_file(store, receipt['object_key'], expected_checksum, receipt['payload_bytes']) as path:
        if not released:
            # Works for both full old copies and a verified recovered prefix.
            # A previously approved interrupted release resumes exact remaining rows.
            with gzip.open(path, 'rt', encoding='utf-8', newline='') as source:
                for piece in legacy_pieces(query, snapshot_id):
                    if source.read(len(piece)) != piece:
                        raise RuntimeError('paired_nav_hot_release_source_mismatch')
    _write(writer, [('INSERT OR IGNORE INTO paired_nav_hot_releases_v1(snapshot_id,payload_checksum,approval_id) VALUES(?,?,?)',
        [snapshot_id, expected_checksum, approval_id])])
    removed = 0
    while True:
        # The release receipt fences all inserts; original triggers fence updates.
        # Delete only selected immutable keys, without retransmitting MB of text.
        parts = query('SELECT part_no FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? ORDER BY part_no LIMIT 250', [snapshot_id])
        if not parts:
            break
        keys = json.dumps([row['part_no'] for row in parts])
        _write(writer, [('DELETE FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? AND part_no IN (SELECT value FROM json_each(?))',
            [snapshot_id, keys])])
        if query('SELECT part_no FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=? AND part_no<=? LIMIT 1', [snapshot_id, parts[-1]['part_no']]):
            raise RuntimeError('paired_nav_hot_release_readback_failed')
        removed += len(parts)
    return {'snapshot_id': snapshot_id, 'deleted_parts': removed, 'payload_checksum': expected_checksum}


def remember_verified_projection(query, saved, fields):
    """Seed only a subset of an already verified projection in this run scope.

    The consumer still rereads manifest and locator before a cache hit. This
    avoids retaining oversized raw files just to reread tiny configuration.
    """
    from services.paired_nav_read_cache import _scope, query_cache_identity
    scope = _scope.get()
    if scope is None or saved.get('read_projection') not in (None, 'validation_fields_v1'):
        return
    if not available(query):
        return
    manifest = saved['manifest']
    rows = query('SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?', [manifest['snapshot_id']])
    row = _row(query, manifest['snapshot_id'])
    if rows != [manifest] or not row or row['payload_checksum'] != manifest['payload_checksum']:
        raise RuntimeError('paired_nav_projection_source_changed')
    payload = saved['payload']
    result = {k: payload[k] for k in ('schema_version','signal_date','snapshot_kind','source_run_id')}
    result['content'] = {k: payload['content'][k] for k in fields if k in payload['content']}
    prefixes = frozenset({'schema_version','signal_date','snapshot_kind','source_run_id'} | {'content.'+k for k in fields})
    key = (query_cache_identity(query),json.dumps(manifest,sort_keys=True),json.dumps(row,sort_keys=True),True,tuple(sorted(prefixes)))
    scope.save(key,result)


# ---- Cloud SQL PostgreSQL 16 PG-native SQL constants & locks (Card #954-ng, Phase 1 unwired) ----
# Shared writers across batches:
#   - `learning.paired_nav_frozen_parts_v1`, `learning.paired_nav_hot_releases_v1`,
#     `learning.paired_nav_frozen_manifests_v1`, and `learning.paired_nav_orphan_archives_v1`:
#       * ml-controller/services/paired_nav_cold.py::release_hot_copy (954-ng: hot release INSERT + hot parts DELETE, requires_lock=True)
#       * ml-controller/services/paired_nav_journal.py::freeze_snapshot (954-ng: ALL 3 manifest INSERTs + hot parts INSERT)
#       * ml-controller/services/paired_nav_orphan_archive.py::archive_orphan & release_orphan (954-b3: orphan archive INSERT + parts DELETE)
#       * ml-controller/services/learning_write_outbox.py::_replay_allocation_context_projection (other batch: MUST acquire this same lock)
#     ALL writers on this cross-table trigger family (including `RELEASE_HOT_COPY_INSERT_RELEASE_PG_SQL` on
#     `paired_nav_hot_releases_v1`, which is checked by `t002_paired_nav_parts_retired_no_insert` on
#     `paired_nav_frozen_parts_v1`) serialize per `snapshot_id` via canonical 64-bit advisory lock
#     `learning:paired_nav_frozen_parts:<snapshot_id>` with `SET LOCAL lock_timeout = '5s'`, plus standalone
#     `SELECT ... ORDER BY part_no ASC FOR UPDATE` row-lock before DELETE on `paired_nav_frozen_parts_v1`.
#   - `learning.paired_nav_cold_objects_v1` & `learning.paired_nav_cold_views_v1`:
#       * ml-controller/services/paired_nav_cold.py::write_cold_projection (954-ng, single_row PK + immutability triggers)
#       * ml-controller/services/learning_write_outbox.py::_replay_allocation_context_projection (other batch, single_row)
# Known D1 vs PG behavioral difference (intentionally stricter in PG):
#   - SQLite `INSERT OR IGNORE` silently ignores `CHECK` constraint violations; PG `ON CONFLICT DO NOTHING` only suppresses
#     uniqueness/exclusion conflicts and raises `CheckViolation` on invalid column values.
# D1 SQL above remains 100% untouched.

PAIRED_NAV_COLD_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
PAIRED_NAV_COLD_LOCK_FROZEN_PARTS_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))"
)
RELEASE_HOT_COPY_LOCK_PARTS_FOR_UPDATE_PG_SQL = (
    "SELECT snapshot_id, part_no FROM learning.paired_nav_frozen_parts_v1 "
    "WHERE snapshot_id = $1 AND part_no IN (SELECT (elem)::bigint FROM jsonb_array_elements_text($2::text::jsonb) AS elem) "
    "ORDER BY part_no ASC FOR UPDATE"
)

_COLD_OBJECT_PG_COLUMNS = (
    "snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, "
    "view_kind, view_checksum, view_part_count, verified_at, retain_until"
)
_FROZEN_MANIFEST_PG_COLUMNS = (
    "snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, "
    "part_count, prospective, snapshot_kind, parent_snapshot_id"
)

COLD_AVAILABLE_PG_SQL = (
    "SELECT tablename AS name FROM pg_catalog.pg_tables "
    "WHERE schemaname = 'learning' AND tablename = $1"
)
COLD_OBJECT_ROW_PG_SQL = (
    f"SELECT {_COLD_OBJECT_PG_COLUMNS} FROM learning.paired_nav_cold_objects_v1 WHERE snapshot_id = $1"
)
COLD_FROZEN_PARTS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
COLD_FROZEN_PARTS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))"
)
WRITE_COLD_VIEW_INSERT_PG_SQL = (
    "INSERT INTO learning.paired_nav_cold_views_v1 (snapshot_id, part_no, payload_text) "
    "VALUES ($1, $2, $3) ON CONFLICT (snapshot_id, part_no) DO NOTHING"
)
WRITE_COLD_VIEW_READBACK_PG_SQL = (
    "SELECT part_no, payload_text FROM learning.paired_nav_cold_views_v1 "
    "WHERE snapshot_id = $1 ORDER BY part_no ASC"
)
WRITE_COLD_OBJECT_INSERT_PG_SQL = (
    f"INSERT INTO learning.paired_nav_cold_objects_v1 ({_COLD_OBJECT_PG_COLUMNS}) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (snapshot_id) DO NOTHING"
)
LEGACY_PIECES_PAGE_PG_SQL = (
    "SELECT part_no, payload_text FROM learning.paired_nav_frozen_parts_v1 "
    "WHERE snapshot_id = $1 AND part_no > $2 ORDER BY part_no ASC LIMIT 50"
)
MIGRATE_SNAPSHOT_MANIFEST_PG_SQL = (
    f"SELECT {_FROZEN_MANIFEST_PG_COLUMNS} FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = $1"
)
RELEASE_HOT_COPY_MANIFEST_PG_SQL = (
    f"SELECT {_FROZEN_MANIFEST_PG_COLUMNS} FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = $1"
)
RELEASE_HOT_COPY_EXISTING_RELEASE_PG_SQL = (
    "SELECT snapshot_id FROM learning.paired_nav_hot_releases_v1 WHERE snapshot_id = $1"
)
RELEASE_HOT_COPY_INSERT_RELEASE_PG_SQL = (
    "INSERT INTO learning.paired_nav_hot_releases_v1 (snapshot_id, payload_checksum, approval_id) "
    "VALUES ($1, $2, $3) ON CONFLICT (snapshot_id) DO NOTHING"
)
RELEASE_HOT_COPY_SELECT_PARTS_PG_SQL = (
    "SELECT part_no FROM learning.paired_nav_frozen_parts_v1 "
    "WHERE snapshot_id = $1 ORDER BY part_no ASC LIMIT 250"
)
RELEASE_HOT_COPY_DELETE_PARTS_PG_SQL = (
    "DELETE FROM learning.paired_nav_frozen_parts_v1 "
    "WHERE snapshot_id = $1 AND part_no IN (SELECT (elem)::bigint FROM jsonb_array_elements_text($2::text::jsonb) AS elem)"
)
RELEASE_HOT_COPY_READBACK_PARTS_PG_SQL = (
    "SELECT part_no FROM learning.paired_nav_frozen_parts_v1 "
    "WHERE snapshot_id = $1 AND part_no <= $2 ORDER BY part_no ASC LIMIT 1"
)
REMEMBER_PROJECTION_MANIFEST_PG_SQL = (
    f"SELECT {_FROZEN_MANIFEST_PG_COLUMNS} FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = $1"
)
