import json
from pathlib import Path
import random
import re
import sqlite3

import polars as pl
import pytest

from tools.d1 import mk4_large_trader_prune as mk4
from tools.d1.mk4_large_trader_prune import Abort

ROOT = Path(__file__).resolve().parents[2]
DAY, OTHER_DAY = '2026-11-24', '2026-11-23'
RUN = 'finlab-v4-daily-20261124-0000000000000'
FIELDS = [f'買方前{i}大交易人部位數' for i in range(17)]
FUT_IN = ['臺股期貨(TX+MTX/4+TMF/20)']
FUT_IN_EXPIRY = ['所有契約', '週契約', '202612']
FUT_OUT = [f'股票期貨{i:03d}' for i in range(60)] + ["O'Neil 期貨"]
OPT_IN = ['臺指']
OPT_OUT = [f'股票選擇權{i:02d}' for i in range(12)]
OPT_TYPES = ['買權', '賣權']
OPT_EXPIRY = ['所有契約', '週契約', '202612']


def schema_sql() -> str:
    text = (ROOT / 'worker/domain-migrations/market/0002_runtime_owned_tables.sql').read_text(encoding='utf-8')
    table = re.search(r'CREATE TABLE IF NOT EXISTS canonical_regime_context_daily \(.*?\);', text, re.S).group(0)
    indexes = re.findall(r'CREATE INDEX IF NOT EXISTS idx_canonical_regime_context_\w+\s+ON canonical_regime_context_daily\([^)]*\);', text)
    assert len(indexes) == 2
    return '\n'.join([table, *indexes])


def raw_frames(day: str) -> dict[str, pl.DataFrame]:
    fut = [{'date': day, 'symbol': s, '到期月份(週別)': e, **{f: float(i * 7 + j) for j, f in enumerate(FIELDS)}}
           for i, (s, e) in enumerate([(s, e) for s in FUT_IN for e in FUT_IN_EXPIRY]
                                      + [(s, '所有契約') for s in FUT_OUT])]
    opt = [{'date': day, 'symbol': s, '買賣權': t, '到期月份(週別)': e, **{f: float(i + j / 10) for j, f in enumerate(FIELDS)}}
           for i, (s, t, e) in enumerate([(s, t, e) for s in OPT_IN for t in OPT_TYPES for e in OPT_EXPIRY]
                                         + [(s, t, '所有契約') for s in OPT_OUT for t in OPT_TYPES])]
    return {'tw_taifex_futures_large_trader': pl.DataFrame(fut), 'tw_taifex_option_large_trader': pl.DataFrame(opt)}


def d1_rows_from_raw(raw_dir: Path, day: str) -> list[dict]:
    rows = []
    for dataset in ('tw_taifex_futures_large_trader', 'tw_taifex_option_large_trader'):
        path = raw_dir / f'{dataset}.parquet'
        for r in mk4.finlab_raw_rows(path, run=RUN, dataset=dataset, day=day):
            rows.append({**r, 'lineage_json': json.dumps({'run_id': RUN, 'artifact_root': str(raw_dir)}),
                         'created_at': f'{day} 14:00:28'})
    return rows


@pytest.fixture
def sim(tmp_path):
    """market-db stand-in: two days of large-trader rows built by the materializer from FinLab-shaped raw
    parquet, plus other regime datasets, inserted in shuffled order so rowids interleave."""
    gcs = tmp_path / 'gcs'
    rows = []
    for day in (DAY, OTHER_DAY):
        raw_dir = gcs / mk4.FINLAB_RAW.format(run=RUN, dataset='x').rsplit('/', 1)[0] if day == DAY else tmp_path / 'raw_other'
        raw_dir.mkdir(parents=True, exist_ok=True)
        for dataset, frame in raw_frames(day).items():
            frame.write_parquet(raw_dir / f'{dataset}.parquet')
        rows += d1_rows_from_raw(raw_dir, day)
    for day in (DAY, OTHER_DAY):
        for i in range(30):
            rows.append({'date': day, 'dataset': 'tw_option_put_call_ratio', 'field': f'f{i}', 'category': 'market',
                         'value': None, 'text_value': 'text', 'source': 'finlab.pcr', 'lineage_json': '{}',
                         'as_of_date': day, 'created_at': f'{day} 14:00:00'})
    random.Random(7).shuffle(rows)
    db = tmp_path / 'market.sqlite'
    conn = sqlite3.connect(db)
    conn.executescript(schema_sql())
    conn.executemany(f'INSERT INTO canonical_regime_context_daily ({", ".join(mk4.COLUMNS)}) VALUES ({", ".join("?" * len(mk4.COLUMNS))})',
                     [tuple(r[c] for c in mk4.COLUMNS) for r in rows])
    conn.commit()
    conn.close()
    return {'db': db, 'gcs': gcs, 'out': tmp_path / 'out', 'scope': mk4.load_scope()}


def table_rows(db: Path) -> list[tuple]:
    conn = sqlite3.connect(db)
    try:
        return sorted(conn.execute(f'SELECT {", ".join(mk4.COLUMNS)} FROM canonical_regime_context_daily').fetchall(),
                      key=lambda r: tuple('' if v is None else str(v) for v in r))
    finally:
        conn.close()


def run_sql(db: Path, path: Path) -> None:
    conn = sqlite3.connect(db)
    try:
        conn.executescript(path.read_text(encoding='utf-8'))
    finally:
        conn.close()


def exported(sim, **kw) -> Path:
    return mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, sim['out'], storage=mk4.LocalStorage(sim['gcs']), **kw)


# ---------------------------------------------------------------- scope

def test_scope_is_read_from_the_contract():
    contract = json.loads((ROOT / 'data/finlab_source_contract.json').read_text(encoding='utf-8'))
    scope = contract['lanes']['regime_context']['d1_category_scope']
    assert mk4.load_scope() == {d: tuple(p) for d, p in scope.items()}


def test_keep_predicate_matches_worker_reader_predicate():
    # Worker finLabRegimeContextScopePredicate (regimeContextD1CategoryScope.test.ts LEGACY_PREDICATE).
    legacy = ("(dataset NOT IN ('tw_taifex_futures_large_trader', 'tw_taifex_option_large_trader') "
              "OR category LIKE '%臺股期貨%' OR category LIKE '%台股期貨%' OR category LIKE '%TX+MTX%' "
              "OR category LIKE '%台指%' OR category LIKE '%臺指%')")
    scope = mk4.load_scope()
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE t (dataset TEXT, category TEXT)')
    cats = ['臺股期貨(TX+MTX/4+TMF/20) / 所有契約', '台股期貨 / 週', 'tx+mtx lower', '萬海期貨 / 所有契約',
            '臺指 / 買權 / 所有契約', '台指選擇權', '鴻海 / 賣權 / 202612', 'market', "O'Neil"]
    conn.executemany('INSERT INTO t VALUES (?, ?)', [(d, c) for d in scope for c in cats])
    ours = conn.execute(f'SELECT dataset, category FROM t WHERE {mk4.keep_case_sql(scope)} ORDER BY 1, 2').fetchall()
    theirs = conn.execute(f'SELECT dataset, category FROM t WHERE {legacy} ORDER BY 1, 2').fetchall()
    assert ours == theirs
    assert all(mk4.keep_py(scope, d, c) == ((d, c) in ours) for d in scope for c in cats)


def test_preflight_aborts_when_sql_and_materializer_predicates_disagree(sim, tmp_path):
    # '_' is a LIKE wildcard: SQL keeps 'TX+MTX' rows, the materializer's substring test does not.
    contract = tmp_path / 'contract.json'
    contract.write_text(json.dumps({'lanes': {'regime_context': {'d1_category_scope': {
        'tw_taifex_futures_large_trader': ['TX_MTX'], 'tw_taifex_option_large_trader': ['臺指']}}}}), encoding='utf-8')
    with pytest.raises(Abort, match='scope_predicate_disagreement'):
        mk4.preflight(mk4.SqliteD1(sim['db']), mk4.load_scope(contract), DAY)


# ---------------------------------------------------------------- preflight / guards

def test_preflight_counts_are_conserved(sim):
    d1 = mk4.SqliteD1(sim['db'])
    pre = mk4.preflight(d1, sim['scope'], DAY, expect_keep=153)
    fut, opt = pre['datasets']['tw_taifex_futures_large_trader'], pre['datasets']['tw_taifex_option_large_trader']
    assert (fut['keep'], opt['keep']) == (51, 102)
    assert fut['delete'] == len(FUT_OUT) * 17 and opt['delete'] == len(OPT_OUT) * 2 * 17
    assert pre['total_rows'] == pre['keep_rows'] + pre['delete_rows']
    assert all('SEARCH' in line for q in d1.log if q['plan'] for line in q['plan'] if 'B-TREE' not in line)
    with pytest.raises(Abort, match='keep_rows_153_not_expected_150'):
        mk4.preflight(d1, sim['scope'], DAY, expect_keep=150)


def test_preflight_aborts_when_a_dataset_would_keep_nothing(sim):
    conn = sqlite3.connect(sim['db'])
    conn.execute("DELETE FROM canonical_regime_context_daily WHERE date = ? AND category LIKE '%臺指%'", (DAY,))
    conn.commit()
    conn.close()
    with pytest.raises(Abort, match='keep_zero:tw_taifex_option_large_trader'):
        mk4.preflight(mk4.SqliteD1(sim['db']), sim['scope'], DAY)


def test_scan_plans_and_writes_are_refused(sim, tmp_path):
    d1 = mk4.SqliteD1(sim['db'])
    with pytest.raises(Abort, match='explain_scan'):
        d1.query('SELECT COUNT(*) FROM canonical_regime_context_daily WHERE value > 1', 'scan')
    for sql in ('DELETE FROM canonical_regime_context_daily', 'SELECT 1; DELETE FROM canonical_regime_context_daily',
                'UPDATE canonical_regime_context_daily SET value = 1', 'EXPLAIN QUERY PLAN DELETE FROM x; DROP TABLE x'):
        with pytest.raises(Abort, match='non_read_only_sql_refused'):
            d1.query(sql, 'write')
    for sql in ('WITH x AS (SELECT 1) DELETE FROM canonical_regime_context_daily',
                'with x as (select 1) insert into canonical_regime_context_daily (date) select 1',
                'WITH x AS (SELECT 1) UPDATE canonical_regime_context_daily SET value = 1',
                'EXPLAIN QUERY PLAN WITH x AS (SELECT 1) DELETE FROM canonical_regime_context_daily',
                "WITH x AS (SELECT 1) /* ' */ DELETE FROM t /* ' */",
                "SELECT 1 /* ' */; DELETE FROM t; /* ' */",
                "SELECT 1 -- '\n; DELETE FROM t",
                'SELECT "a\'b"; DELETE FROM t',
                "SELECT 'unterminated"):
        with pytest.raises(Abort, match='non_read_only_sql_refused'):
            mk4.assert_read_only(sql)
    # Reads pass, also when a literal reads like a keyword or holds a ';'.
    for sql in ("WITH x AS (SELECT 1 AS n) SELECT n FROM x", "SELECT 'DELETE; DROP' AS category, updated_at FROM t",
                "SELECT COUNT(*) FROM t WHERE category = 'O''Neil UPDATE'"):
        mk4.assert_read_only(sql)
    bare = tmp_path / 'bare.sqlite'
    conn = sqlite3.connect(bare)
    conn.execute('CREATE TABLE canonical_regime_context_daily (date TEXT, dataset TEXT, category TEXT)')
    conn.close()
    with pytest.raises(Abort, match='pk_index_missing'):
        mk4.preflight(mk4.SqliteD1(bare), sim['scope'], DAY)


def test_estimate_counts_every_date(sim):
    est = mk4.estimate(mk4.SqliteD1(sim['db']), sim['scope'])
    assert (est['first_date'], est['last_date'], est['dates']) == (OTHER_DAY, DAY, 2)
    one = (len(FUT_OUT) + len(OPT_OUT) * 2) * 17
    assert est['delete_rows'] == 2 * one and est['keep_rows'] == 2 * 153
    assert est['total_rows'] == est['keep_rows'] + est['delete_rows'] and est['dates_with_keep_zero'] == []


def test_plan_batches_caps_rows_and_covers_each_rowid_once():
    rows = [{'dataset': 'a', 'rowid': i * 3} for i in range(12001)] + [{'dataset': 'b', 'rowid': i * 3 + 1} for i in range(10)]
    batches = mk4.plan_batches(rows)
    assert [b['rows'] for b in batches] == [5000, 5000, 2001, 10]
    assert all(b['rows'] <= mk4.MAX_BATCH for b in batches) and sum(b['rows'] for b in batches) == len(rows)
    a = [b for b in batches if b['dataset'] == 'a']
    assert all(x['rowid_hi'] < y['rowid_lo'] for x, y in zip(a, a[1:]))
    for bad in (0, 5001):
        with pytest.raises(Abort, match='batch_size_out_of_range'):
            mk4.plan_batches(rows, bad)
    with pytest.raises(Abort, match='duplicate_rowid'):
        mk4.plan_batches([{'dataset': 'a', 'rowid': 1}, {'dataset': 'a', 'rowid': 1}])


# ---------------------------------------------------------------- export -> upload -> delete -> verify -> rollback

def test_export_writes_parquet_manifest_and_matches_finlab_raw(sim):
    manifest_path = exported(sim, expect_keep=153)
    m = json.loads(manifest_path.read_text(encoding='utf-8'))
    parquet = manifest_path.parent / 'part.parquet'
    rows = mk4.read_parquet_rows(parquet)
    assert m['rows'] == len(rows) == sum(m['rows_by_dataset'].values()) == m['preflight']['delete_rows']
    assert m['parquet']['sha256'] == mk4.sha256_file(parquet) and m['parquet']['bytes'] == parquet.stat().st_size
    assert [c for c, _ in m['parquet']['schema']] == ['rowid', *mk4.COLUMNS]
    assert not any(mk4.keep_py(sim['scope'], r['dataset'], r['category']) for r in rows)
    assert m['confirm_phrase'] == f'MK4-DELETE {DAY} {len(rows)}'
    assert m['gcs_objects']['parquet'].startswith(mk4.ARCHIVE_PREFIX + f'/date={DAY}/')
    assert m['scope']['contract_sha256'] == mk4.sha256_file(ROOT / 'data/finlab_source_contract.json')
    assert all(q['sql'] and (q['plan'] is None or not any(p.startswith('SCAN') for p in q['plan'])) for q in m['queries'])
    ev = m['finlab_raw_evidence']
    assert ev['status'] == 'all_matched' and ev['matched'] == len(rows) and ev['raw_out_of_scope_not_in_d1'] == 0
    assert {r['layout'] for r in ev['runs'].values()} == {'current'}
    assert sum(b['rows'] for b in m['batches']) == len(rows)


def test_finlab_raw_evidence_reads_the_legacy_pre_expiry_layout(tmp_path):
    # June 2026 backfill rows: category = contract name, expiry / option type / key_date are fields,
    # and of one name's expiries the last raw row is the one D1 kept.
    from services.finlab_canonical_materializer import _clean_text, _coerce_number
    gcs = tmp_path / 'gcs'
    raw_dir = gcs / mk4.FINLAB_RAW.format(run=RUN, dataset='x').rsplit('/', 1)[0]
    raw_dir.mkdir(parents=True)
    kept: dict[tuple, dict] = {}
    for dataset, frame in raw_frames(DAY).items():
        frame.write_parquet(raw_dir / f'{dataset}.parquet')
        for raw in frame.to_dicts():
            for col, value in raw.items():
                if col in ('date', 'symbol'):
                    continue
                num = _coerce_number(value)
                kept[(dataset, col, raw['symbol'])] = {
                    'dataset': dataset, 'field': col, 'category': raw['symbol'], 'value': num,
                    'text_value': None if num is not None else _clean_text(value)}
    rows = [{**r, 'rowid': i, 'lineage_json': json.dumps({'run_id': RUN})} for i, r in enumerate(kept.values())
            if not mk4.keep_py(mk4.load_scope(), r['dataset'], r['category'])]
    ev = mk4.finlab_raw_check(rows, mk4.load_scope(), DAY, mk4.LocalStorage(gcs), tmp_path / 'out')
    assert ev['status'] == 'all_matched' and ev['matched'] == len(rows) and ev['value_mismatch'] == 0
    assert {r['layout'] for r in ev['runs'].values()} == {'legacy_pre_expiry'}
    assert all(r['matched_by_layout']['current'] == 0 for r in ev['runs'].values())
    rows[0] = {**rows[0], 'value': -1.0, 'text_value': None}
    ev = mk4.finlab_raw_check(rows, mk4.load_scope(), DAY, mk4.LocalStorage(gcs), tmp_path / 'out2')
    assert ev['status'] == 'partial' and ev['value_mismatch'] == 1 and ev['mismatch_examples'][0]['d1'][0] == -1.0


def test_finlab_raw_mismatch_is_reported_not_blocking(sim):
    conn = sqlite3.connect(sim['db'])
    conn.execute("UPDATE canonical_regime_context_daily SET value = -1 WHERE date = ? AND category = '股票期貨000 / 所有契約' AND field = ?",
                 (DAY, FIELDS[0]))
    conn.commit()
    conn.close()
    (sim['gcs'] / mk4.FINLAB_RAW.format(run=RUN, dataset='tw_taifex_option_large_trader')).unlink()
    m = json.loads(exported(sim).read_text(encoding='utf-8'))
    ev = m['finlab_raw_evidence']
    assert ev['status'] == 'partial' and ev['value_mismatch'] == 1 and ev['missing_in_raw'] == len(OPT_OUT) * 2 * 17
    assert ev['mismatch_examples'][0]['d1'][0] == -1


def test_upload_dry_run_writes_nothing(sim):
    manifest_path = exported(sim)
    before = sorted(p for p in sim['gcs'].rglob('*') if p.is_file())
    plan = mk4.upload(manifest_path, mk4.LocalStorage(sim['gcs']), dry_run=True)
    assert plan['dry_run'] and sorted(p for p in sim['gcs'].rglob('*') if p.is_file()) == before
    assert not (manifest_path.parent / 'upload_receipt.json').exists()
    assert json.loads(manifest_path.read_text(encoding='utf-8'))['upload'] is None


def test_upload_dry_run_reads_gcs_state(sim):
    manifest_path = exported(sim)
    storage = mk4.LocalStorage(sim['gcs'])
    plan = mk4.upload(manifest_path, storage, dry_run=True)
    assert plan['object_states'] == {'parquet': 'absent', 'manifest': 'absent'} and plan['access']
    objs = json.loads(manifest_path.read_text(encoding='utf-8'))['gcs_objects']
    target = sim['gcs'] / objs['parquet']
    target.parent.mkdir(parents=True)
    target.write_bytes((manifest_path.parent / 'part.parquet').read_bytes())
    plan = mk4.upload(manifest_path, storage, dry_run=True)
    assert plan['object_states'] == {'parquet': 'same', 'manifest': 'absent'} and plan['would_do'][0].startswith('skip parquet put')
    target.write_bytes(b'other')
    with pytest.raises(Abort, match='gcs_object_exists_with_other_content'):
        mk4.upload(manifest_path, storage, dry_run=True)


class FlakyStorage(mk4.LocalStorage):
    """Fails the first put of the manifest object, as an interrupted upload would."""
    failed = False

    def put(self, local, obj):
        if obj.endswith('manifest.json') and not self.failed:
            self.failed = True
            raise Abort('gcs_put_failed:simulated')
        super().put(local, obj)


def test_upload_resumes_after_an_interrupted_manifest_put(sim):
    manifest_path = exported(sim)
    storage = FlakyStorage(sim['gcs'])
    with pytest.raises(Abort, match='gcs_put_failed:simulated'):
        mk4.upload(manifest_path, storage, dry_run=False)
    marked = json.loads(manifest_path.read_text(encoding='utf-8'))
    assert marked['upload']['verified'] and not (manifest_path.parent / 'upload_receipt.json').exists()
    assert mk4.upload(manifest_path, storage, dry_run=True)['object_states'] == {'parquet': 'same', 'manifest': 'absent'}
    receipt = mk4.upload(manifest_path, storage, dry_run=False)
    assert receipt['resumed'] == {'parquet_already_in_gcs': True, 'manifest_already_in_gcs': False}
    assert receipt['manifest_sha256'] == mk4.sha256_file(manifest_path)
    assert (sim['gcs'] / marked['gcs_objects']['manifest']).read_bytes() == manifest_path.read_bytes()
    # A second run after success changes nothing and the delete step accepts the receipt.
    again = mk4.upload(manifest_path, storage, dry_run=False)
    assert again['resumed'] == {'parquet_already_in_gcs': True, 'manifest_already_in_gcs': True}
    assert mk4.upload(manifest_path, storage, dry_run=True)['object_states'] == {'parquet': 'same', 'manifest': 'same'}
    mk4.delete(manifest_path, sim['scope'], storage=storage, confirm=marked['confirm_phrase'], draft=False)


def test_upload_refuses_a_gcs_manifest_it_did_not_write(sim):
    manifest_path = exported(sim)
    objs = json.loads(manifest_path.read_text(encoding='utf-8'))['gcs_objects']
    other = sim['gcs'] / objs['manifest']
    other.parent.mkdir(parents=True)
    other.write_text('{}', encoding='utf-8')
    with pytest.raises(Abort, match='gcs_manifest_exists_but_local_manifest_not_marked'):
        mk4.upload(manifest_path, mk4.LocalStorage(sim['gcs']), dry_run=False)


def test_gcs_storage_redacts_bucket():
    assert mk4.GcsStorage('secret-bucket').uri('a/b') == 'gs://<bucket>/a/b'


def test_gcs_ls_reads_listing_and_no_match(monkeypatch):
    import subprocess
    storage = mk4.GcsStorage('secret-bucket')
    answers = iter([
        subprocess.CompletedProcess([], 0, b'gs://secret-bucket/p/date=x/part.parquet\n', b''),
        subprocess.CompletedProcess([], 1, b'', b'ERROR: (gcloud.storage.ls) One or more URLs matched no objects.'),
        subprocess.CompletedProcess([], 1, b'', b'ERROR: 403 <bucket> does not have storage.objects.list access'),
    ])
    monkeypatch.setattr(storage, '_gcloud', lambda *a, **k: next(answers))
    assert storage.ls('p/date=x/') == ['p/date=x/part.parquet']
    assert storage.ls('p/date=x/') == []
    with pytest.raises(Abort, match='gcs_ls_failed:.*403'):
        storage.ls('p/date=x/')


def test_wrangler_is_the_pinned_local_binary(tmp_path):
    with pytest.raises(Abort, match='wrangler_missing'):
        mk4.wrangler_bin(tmp_path)
    binary = tmp_path / 'node_modules' / '.bin' / 'wrangler'
    binary.parent.mkdir(parents=True)
    for version, ok in (('4.99.1', False), (mk4.WRANGLER_VERSION, True)):
        binary.write_text(f'#!/bin/sh\necho " wrangler {version}"\n', encoding='utf-8')
        binary.chmod(0o755)
        if ok:
            assert mk4.wrangler_bin(tmp_path) == str(binary)
        else:
            with pytest.raises(Abort, match=f'wrangler_version_{version}_not_'):
                mk4.wrangler_bin(tmp_path)
    assert mk4.WRANGLER_VERSION == json.loads((ROOT / 'worker/package.json').read_text(encoding='utf-8'))['devDependencies']['wrangler']


def test_delete_requires_verified_upload_and_phrase(sim):
    manifest_path = exported(sim)
    storage = mk4.LocalStorage(sim['gcs'])
    with pytest.raises(Abort, match='upload_receipt_missing'):
        mk4.delete(manifest_path, sim['scope'], storage=storage, confirm='x', draft=False)
    mk4.upload(manifest_path, storage, dry_run=False)
    with pytest.raises(Abort, match='confirm_phrase_mismatch'):
        mk4.delete(manifest_path, sim['scope'], storage=storage, confirm='MK4-DELETE', draft=False)
    (sim['gcs'] / json.loads(manifest_path.read_text(encoding='utf-8'))['gcs_objects']['parquet']).write_bytes(b'x')
    with pytest.raises(Abort, match='gcs_parquet_recheck_failed'):
        mk4.delete(manifest_path, sim['scope'], storage=storage, confirm=f'MK4-DELETE {DAY} 0', draft=False)


def test_draft_sql_aborts_before_deleting(sim):
    manifest_path = exported(sim)
    before = table_rows(sim['db'])
    res = mk4.delete(manifest_path, sim['scope'], storage=None, confirm=None, draft=True, d1=mk4.SqliteD1(sim['db']))
    assert res['draft'] and res['sql_file'].endswith('.DRAFT.sql')
    with pytest.raises(sqlite3.OperationalError, match='malformed JSON'):
        run_sql(sim['db'], Path(res['sql_file']))
    assert table_rows(sim['db']) == before


def full_delete(sim, batch_size=mk4.MAX_BATCH):
    manifest_path = exported(sim)
    storage = mk4.LocalStorage(sim['gcs'])
    mk4.upload(manifest_path, storage, dry_run=False)
    m = json.loads(manifest_path.read_text(encoding='utf-8'))
    res = mk4.delete(manifest_path, sim['scope'], storage=storage, confirm=m['confirm_phrase'], draft=False,
                     batch_size=batch_size, d1=mk4.SqliteD1(sim['db']))
    return manifest_path, m, Path(res['sql_file'])


def test_export_delete_verify_rollback_end_to_end(sim):
    before = table_rows(sim['db'])
    d1 = mk4.SqliteD1(sim['db'])
    other_before = mk4.preflight(d1, sim['scope'], OTHER_DAY)
    manifest_path, m, sql = full_delete(sim, batch_size=300)
    assert sql.read_text(encoding='utf-8').count('DELETE FROM') == -(-m['rows_by_dataset']['tw_taifex_futures_large_trader'] // 300) \
        + -(-m['rows_by_dataset']['tw_taifex_option_large_trader'] // 300)
    assert mk4.verify(d1, sim['scope'], manifest_path, DAY)['status'] == 'not_deleted'
    run_sql(sim['db'], sql)
    v = mk4.verify(d1, sim['scope'], manifest_path, DAY)
    assert v['status'] == 'deleted_verified' and v['keep_unchanged'] and v['deleted_rows'] == m['rows']
    assert v['other_datasets_unchanged'] and v['other_datasets_now'] == {'tw_option_put_call_ratio': 30}
    after = table_rows(sim['db'])
    assert len(before) - len(after) == m['rows']
    assert mk4.preflight(d1, sim['scope'], OTHER_DAY)['datasets'] == other_before['datasets']
    assert sum(1 for r in after if r[1] == 'tw_option_put_call_ratio') == 60
    run_sql(sim['db'], sql)  # re-run after completion: every batch passes with 0, final guards hold
    assert table_rows(sim['db']) == after
    run_sql(sim['db'], mk4.rollback_sql(manifest_path))
    assert mk4.verify(d1, sim['scope'], manifest_path, DAY)['status'] == 'not_deleted'
    restored = table_rows(sim['db'])
    assert restored == before


def test_verify_flags_other_datasets_of_the_date_changing(sim):
    manifest_path, m, sql = full_delete(sim)
    run_sql(sim['db'], sql)
    conn = sqlite3.connect(sim['db'])
    conn.execute("DELETE FROM canonical_regime_context_daily WHERE date = ? AND dataset = 'tw_option_put_call_ratio' AND field = 'f0'",
                 (DAY,))
    conn.commit()
    conn.close()
    v = mk4.verify(mk4.SqliteD1(sim['db']), sim['scope'], manifest_path, DAY)
    assert v['status'] == 'other_datasets_changed' and not v['other_datasets_unchanged']
    assert (v['other_datasets_at_export'], v['other_datasets_now']) == ({'tw_option_put_call_ratio': 30}, {'tw_option_put_call_ratio': 29})


def test_rollback_statements_stay_below_the_d1_statement_cap(sim):
    manifest_path = exported(sim)
    text = mk4.rollback_sql(manifest_path).read_text(encoding='utf-8')
    statements = [part for part in text.split(';\n') if 'INSERT OR IGNORE' in part]
    assert statements and max(len(st.encode('utf-8')) for st in statements) < mk4.MAX_STATEMENT_BYTES
    with pytest.raises(Abort, match=r'rollback_statement_1_bytes_\d+_not_below_90000'):
        mk4.rollback_sql(manifest_path, rows_per_statement=100_000)
    with pytest.raises(Abort, match='delete_statement'):
        mk4.check_statement_bytes(['x' * mk4.MAX_STATEMENT_BYTES], 'delete')


def test_guards_abort_when_table_changed_after_export(sim):
    manifest_path, m, sql = full_delete(sim)
    conn = sqlite3.connect(sim['db'])
    conn.execute(f'INSERT INTO canonical_regime_context_daily ({", ".join(mk4.COLUMNS)}) VALUES '
                 f"(?, 'tw_taifex_futures_large_trader', 'f', '新契約', 1, NULL, 's', '{{}}', ?, ?)", (DAY, DAY, DAY))
    conn.commit()
    conn.close()
    before = table_rows(sim['db'])
    with pytest.raises(sqlite3.OperationalError, match='malformed JSON'):
        run_sql(sim['db'], sql)
    assert table_rows(sim['db']) == before


def test_batch_guard_stops_on_partial_batch(sim):
    manifest_path, m, sql = full_delete(sim, batch_size=100)
    rows = sorted(mk4.read_parquet_rows(manifest_path.parent / 'part.parquet'), key=lambda r: (r['dataset'], r['rowid']))
    conn = sqlite3.connect(sim['db'])
    conn.execute('DELETE FROM canonical_regime_context_daily WHERE rowid = ?', (rows[150]['rowid'],))  # inside batch 2
    conn.commit()
    conn.close()
    with pytest.raises(sqlite3.OperationalError, match='malformed JSON'):
        run_sql(sim['db'], sql)
    v = mk4.verify(mk4.SqliteD1(sim['db']), sim['scope'], manifest_path, DAY)
    assert v['status'] == 'partial' and v['out_of_scope_remaining'] == m['rows'] - 101


def test_cli_preflight_and_draft_delete(sim, capsys):
    assert mk4.main(['--sqlite', str(sim['db']), 'preflight', '--date', DAY, '--expect-keep', '153']) == 0
    assert json.loads(capsys.readouterr().out)['keep_rows'] == 153
    assert mk4.main(['--sqlite', str(sim['db']), '--local-gcs-dir', str(sim['gcs']), 'export', '--date', DAY,
                     '--out', str(sim['out'])]) == 0
    manifest = json.loads(capsys.readouterr().out)['manifest']
    assert mk4.main(['--sqlite', str(sim['db']), 'delete', '--manifest', manifest, '--draft']) == 0
    assert mk4.main(['--sqlite', str(sim['db']), '--local-gcs-dir', str(sim['gcs']), 'delete', '--manifest', manifest,
                     '--confirm', 'x']) == 2
    assert mk4.main(['--sqlite', str(sim['db']), 'verify', '--date', DAY, '--manifest', manifest]) == 3


# ---------------------------------------------------------------- Card #645: pre_option_type layout + --evidence-run

# Excerpt from real 2026-06-25 option raw (run finlab-v4-3y-20260701-1782951243148):
# same (symbol, 到期月份(週別)) key has distinct 買權 and 賣權 values (last-wins = 賣權 for 中鋼, 買權 for 臺指).
JUNE25_OPTION_RAW_EXCERPT = [
    {
        'symbol': '中鋼', 'date': '2026-06-25', '買賣權': '買權', '到期月份(週別)': '所有契約',
        'key_date': '2026-06-25 10:20:25.538430',
        '買方前五大交易人部位數': 331.0, '買方前五大交易人占比(%)': 94.8,
        '買方前十大交易人部位數': 349.0, '買方前十大交易人占比(%)': 100.0,
        '賣方前五大特定法人部位數': 0.0, '賣方前五大特定法人占比(%)': 0.0,
        '全市場未沖銷部位數': 349.0, 'stock_id': '中鋼',
    },
    {
        'symbol': '中鋼', 'date': '2026-06-25', '買賣權': '賣權', '到期月份(週別)': '所有契約',
        'key_date': '2026-06-25 10:20:25.538430',
        '買方前五大交易人部位數': 185.0, '買方前五大交易人占比(%)': 98.9,
        '買方前十大交易人部位數': 187.0, '買方前十大交易人占比(%)': 100.0,
        '賣方前五大特定法人部位數': 150.0, '賣方前五大特定法人占比(%)': 80.2,
        '全市場未沖銷部位數': 187.0, 'stock_id': '中鋼',
    },
    {
        'symbol': '臺指', 'date': '2026-06-25', '買賣權': '賣權', '到期月份(週別)': '所有契約',
        'key_date': '2026-06-25 10:20:25.538430',
        '買方前五大交易人部位數': 27856.0, '買方前五大交易人占比(%)': 30.9,
        '買方前十大交易人部位數': 38264.0, '買方前十大交易人占比(%)': 42.4,
        '賣方前五大特定法人部位數': 3208.0, '賣方前五大特定法人占比(%)': 3.6,
        '全市場未沖銷部位數': 90100.0, 'stock_id': '臺指',
    },
    {
        'symbol': '臺指', 'date': '2026-06-25', '買賣權': '買權', '到期月份(週別)': '所有契約',
        'key_date': '2026-06-25 10:20:25.538430',
        '買方前五大交易人部位數': 27453.0, '買方前五大交易人占比(%)': 34.9,
        '買方前十大交易人部位數': 31894.0, '買方前十大交易人占比(%)': 40.5,
        '賣方前五大特定法人部位數': 1078.0, '賣方前五大特定法人占比(%)': 1.4,
        '全市場未沖銷部位數': 78600.0, 'stock_id': '臺指',
    },
]


def _build_pre_option_d1_rows(raw_rows: list[dict], *, run: str, first_wins: bool = False) -> list[dict]:
    skip = {'symbol', 'date', '到期月份(週別)', 'key_date', 'stock_id'}
    kept: dict[tuple[str, str], dict] = {}
    for raw in raw_rows:
        cat = f"{raw['symbol']} / {raw['到期月份(週別)']}"
        for col, val in raw.items():
            if col in skip:
                continue
            key = (col, cat)
            if first_wins and key in kept:
                continue
            num = float(val) if isinstance(val, (int, float)) else None
            txt = None if num is not None else str(val)
            kept[key] = {'dataset': 'tw_taifex_option_large_trader', 'field': col, 'category': cat,
                         'value': num, 'text_value': txt}
    scope = mk4.load_scope()
    return [{**r, 'rowid': i + 1, 'lineage_json': json.dumps({'run_id': run})}
            for i, r in enumerate(kept.values()) if not mk4.keep_py(scope, r['dataset'], r['category'])]


def test_pre_option_type_layout_all_matched_and_first_wins_rejected(tmp_path):
    """Tasks 1.3(a) & 1.3(b): pre_option_type matches last-wins 100%, excludes key_date, keeps 買賣權 as field,
    and rejects first-wins D1 rows; futures tie-break stays current."""
    day = '2026-06-25'
    run = 'finlab-v4-3y-20260701-1782951243148'
    gcs = tmp_path / 'gcs'
    raw_dir = gcs / mk4.FINLAB_RAW.format(run=run, dataset='x').rsplit('/', 1)[0]
    raw_dir.mkdir(parents=True)
    pl.DataFrame(JUNE25_OPTION_RAW_EXCERPT).write_parquet(raw_dir / 'tw_taifex_option_large_trader.parquet')
    scope = mk4.load_scope()

    # 1.3(a): last-wins D1 rows -> all_matched with pre_option_type layout; keep-scope 臺指 is not counted as extra_oos
    last_rows = _build_pre_option_d1_rows(JUNE25_OPTION_RAW_EXCERPT, run=run, first_wins=False)
    assert any(r['field'] == '買賣權' and r['text_value'] == '賣權' for r in last_rows)
    assert not any(r['field'] == 'key_date' for r in last_rows)
    ev = mk4.finlab_raw_check(last_rows, scope, day, mk4.LocalStorage(gcs), tmp_path / 'out_last')
    assert ev['status'] == 'all_matched'
    assert ev['matched'] == len(last_rows)
    assert ev['value_mismatch'] == 0 and ev['missing_in_raw'] == 0 and ev['raw_out_of_scope_not_in_d1'] == 0
    entry = ev['runs'][f'{run}/tw_taifex_option_large_trader']
    assert entry['layout'] == 'pre_option_type'
    assert entry['matched_by_layout']['current'] == 0
    assert entry['matched_by_layout']['legacy_pre_expiry'] == 0

    # 1.3(b): first-wins D1 rows (買權 values instead of 賣權) MUST fail value check (not all_matched)
    first_rows = _build_pre_option_d1_rows(JUNE25_OPTION_RAW_EXCERPT, run=run, first_wins=True)
    assert any(r['field'] == '買賣權' and r['text_value'] == '買權' for r in first_rows)
    ev_first = mk4.finlab_raw_check(first_rows, scope, day, mk4.LocalStorage(gcs), tmp_path / 'out_first')
    assert ev_first['status'] != 'all_matched'
    assert ev_first['value_mismatch'] > 0
    assert ev_first['runs'][f'{run}/tw_taifex_option_large_trader']['layout'] == 'pre_option_type'


def test_evidence_run_override_refused_when_lineage_raw_exists(sim):
    """Tasks 1.3(c): --evidence-run MUST abort if lineage run's raw already exists in storage."""
    other_run = 'finlab-v4-daily-20261124-9999999999999'
    with pytest.raises(Abort, match='evidence_run_refused_lineage_raw_exists'):
        mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, sim['out'],
                   storage=mk4.LocalStorage(sim['gcs']),
                   evidence_runs=[f'tw_taifex_*={other_run}'])
    assert mk4.main(['--sqlite', str(sim['db']), '--local-gcs-dir', str(sim['gcs']), 'export',
                     '--date', DAY, '--out', str(sim['out'] / 'cli'),
                     '--evidence-run', f'tw_taifex_*={other_run}']) == 2

    class _FailingCatStorage(mk4.LocalStorage):
        def cat(self, obj: str) -> bytes | None:
            raise Abort('gcs_cat_failed:simulated_503')

    with pytest.raises(Abort, match='evidence_run_lineage_check_failed'):
        mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, sim['out'] / 'cat_fail',
                   storage=_FailingCatStorage(sim['gcs']),
                   evidence_runs=[f'tw_taifex_*={other_run}'])


def test_evidence_run_override_records_manifest_and_fails_on_single_mismatch_or_extra_oos(sim, tmp_path):
    """Tasks 1.3(d): --evidence-run succeeds when lineage raw is raw_missing (recording evidence_run_override &
    preserving original lineage run), and is NOT all_matched if even 1 row mismatches OR an extra out-of-scope
    key exists in the override raw."""
    override_run = 'finlab-v4-daily-20261124-override'
    gcs = sim['gcs']
    # Move original lineage raw to the override run path so lineage raw is raw_missing (like 2026-08-20).
    for ds in ('tw_taifex_futures_large_trader', 'tw_taifex_option_large_trader'):
        src = gcs / mk4.FINLAB_RAW.format(run=RUN, dataset=ds)
        dst = gcs / mk4.FINLAB_RAW.format(run=override_run, dataset=ds)
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(src.read_bytes())
        src.unlink()

    # Without --evidence-run: must NOT auto-discover override_run -> stays unmatched / raw_missing
    m_auto = json.loads(mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, tmp_path / 'no_override',
                                   storage=mk4.LocalStorage(gcs)).read_text(encoding='utf-8'))
    assert m_auto['finlab_raw_evidence']['status'] == 'unmatched'
    assert 'evidence_run_override' not in m_auto

    # With --evidence-run tw_taifex_*=<override_run>: all_matched + manifest records override & keeps lineage run
    m_path = mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, tmp_path / 'with_override',
                        storage=mk4.LocalStorage(gcs),
                        evidence_runs=[f'tw_taifex_*={override_run}'])
    m = json.loads(m_path.read_text(encoding='utf-8'))
    assert m['finlab_raw_evidence']['status'] == 'all_matched'
    assert m['finlab_raw_evidence']['matched'] == m['rows']
    assert m['finlab_raw_evidence']['raw_out_of_scope_not_in_d1'] == 0
    assert {r['layout'] for r in m['finlab_raw_evidence']['runs'].values()} == {'current'}
    fut_entry = m['finlab_raw_evidence']['runs'][f'{RUN}/tw_taifex_futures_large_trader']
    assert fut_entry['matched_by_layout']['current'] == fut_entry['matched_by_layout']['pre_option_type']
    assert set(m['finlab_raw_evidence']['runs'].keys()) == {
        f'{RUN}/tw_taifex_futures_large_trader',
        f'{RUN}/tw_taifex_option_large_trader',
    }
    assert m['evidence_run_override'] == [
        {'dataset': 'tw_taifex_futures_large_trader', 'lineage_run': RUN, 'evidence_run': override_run, 'reason': 'lineage_raw_missing'},
        {'dataset': 'tw_taifex_option_large_trader', 'lineage_run': RUN, 'evidence_run': override_run, 'reason': 'lineage_raw_missing'},
    ]

    # Extra out-of-scope key in override raw -> NOT all_matched (design D2: extra keys only allowed in keep scope)
    fut_path = gcs / mk4.FINLAB_RAW.format(run=override_run, dataset='tw_taifex_futures_large_trader')
    orig_fut_bytes = fut_path.read_bytes()
    extra_row = pl.DataFrame([{
        'date': DAY, 'symbol': '額外契約XYZ', '到期月份(週別)': '所有契約',
        **{f: 99.0 for f in FIELDS},
    }])
    pl.concat([pl.read_parquet(fut_path), extra_row]).write_parquet(fut_path)
    m_extra = json.loads(mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, tmp_path / 'extra_oos',
                                    storage=mk4.LocalStorage(gcs),
                                    evidence_runs=[f'tw_taifex_*={override_run}']).read_text(encoding='utf-8'))
    assert m_extra['finlab_raw_evidence']['raw_out_of_scope_not_in_d1'] == len(FIELDS)
    assert m_extra['finlab_raw_evidence']['status'] != 'all_matched'
    fut_path.write_bytes(orig_fut_bytes)

    # Corrupt 1 D1 row -> override run MUST NOT be all_matched
    conn = sqlite3.connect(sim['db'])
    conn.execute("UPDATE canonical_regime_context_daily SET value = -999 WHERE date = ? AND category = '股票期貨000 / 所有契約' AND field = ?",
                 (DAY, FIELDS[0]))
    conn.commit()
    conn.close()
    m_bad = json.loads(mk4.export(mk4.SqliteD1(sim['db']), sim['scope'], DAY, tmp_path / 'one_mismatch',
                                  storage=mk4.LocalStorage(gcs),
                                  evidence_runs=[f'tw_taifex_*={override_run}']).read_text(encoding='utf-8'))
    assert m_bad['finlab_raw_evidence']['status'] == 'partial'
    assert m_bad['finlab_raw_evidence']['value_mismatch'] == 1

    # Invalid/unmatched --evidence-run pattern aborts fail-closed
    with pytest.raises(Abort, match='evidence_run_matched_no_dataset'):
        mk4.parse_evidence_runs(['no_such_dataset=run1'], sim['scope'].keys())
    with pytest.raises(Abort, match='bad_evidence_run'):
        mk4.parse_evidence_runs(['tw_taifex_*=../escape'], sim['scope'].keys())

