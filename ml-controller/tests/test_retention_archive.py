import hashlib,json,sqlite3
from pathlib import Path
import pytest
from services.retention_archive import SCHEMA,restore_archives,verify_archive

def archive(rows=None, **updates):
    rows=rows or [{"__cursor_key":1,"__archive_date":"2025-01-01","id":1,"date":"2025-01-01","value":1.25,"note":"台股原始資料"},
                  {"__cursor_key":2,"__archive_date":"2025-01-02","id":2,"date":"2025-01-02","value":None,"note":None}]
    payload={"schema_version":SCHEMA,"policy_id":"learning_lineage_v1","dataset_id":"samples","source_domain":"learning","cutoff_date":"2026-01-01","source_schema_sql":"CREATE TABLE samples(id INTEGER PRIMARY KEY,date TEXT,value REAL,note TEXT)","rows":rows,**updates}
    body={"schema_version":SCHEMA,"domain":"retention_learning_lineage_v1_samples","payload":payload}
    raw=json.dumps(body,ensure_ascii=False,separators=(',',':')).encode()
    manifest={"artifact_id":"test","checksum":"sha256:"+hashlib.sha256(raw).hexdigest(),"domain":body['domain'],"schema_version":SCHEMA,"row_count":len(rows)}
    return raw,manifest

def test_restore_exact_real_null_unicode_and_queries(tmp_path):
    raw,manifest=archive();result=restore_archives([(raw,manifest)],tmp_path/'restored.sqlite')
    assert result['status']=='verified' and result['tables']=={'samples':2}
    with sqlite3.connect(tmp_path/'restored.sqlite') as db:
        assert db.execute('SELECT SUM(value),COUNT(*) FROM samples').fetchone()==(1.25,2)
        assert db.execute('SELECT note FROM samples WHERE id=1').fetchone()[0]=='台股原始資料'

def test_corrupt_object_fails_and_rolls_back_all_chunks(tmp_path):
    raw,manifest=archive()
    with pytest.raises(ValueError,match='checksum'):
        restore_archives([(raw,manifest),(raw+b' ',manifest)],tmp_path/'failed.sqlite')
    with sqlite3.connect(tmp_path/'failed.sqlite') as db:
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]==0

def test_existing_output_never_overwritten(tmp_path):
    path=tmp_path/'existing';path.write_bytes(b'keep')
    with pytest.raises(FileExistsError):restore_archives([archive()],path)
    assert path.read_bytes()==b'keep'

@pytest.mark.parametrize('updates,message',[
    ({'source_schema_sql':''},'schema_missing'),
    ({'source_schema_sql':'CREATE TABLE another(id INTEGER)'},'schema_missing'),
    ({'dataset_id':'samples; DROP TABLE x'},'identifier'),
    ({'source_domain':'other'},'domain'),
    ({'cutoff_date':'2024-01-01'},'date'),
])
def test_archive_contract_failures(updates,message):
    with pytest.raises(ValueError,match=message):verify_archive(*archive(**updates))

def test_manifest_count_and_identity_checked():
    raw,manifest=archive()
    with pytest.raises(ValueError,match='row_count'):verify_archive(raw,{**manifest,'row_count':99})
    with pytest.raises(ValueError,match='manifest'):verify_archive(raw,{**manifest,'domain':'another'})

def test_multiple_chunks_and_no_partial_on_conflicting_primary_key(tmp_path):
    raw,manifest=archive()
    with pytest.raises(sqlite3.IntegrityError):restore_archives([(raw,manifest),(raw,manifest)],tmp_path/'duplicate.sqlite')
    with sqlite3.connect(tmp_path/'duplicate.sqlite') as db:
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]==0


def test_legacy_read_validation_does_not_weaken_exact_restore_contract(tmp_path):
 raw,m=archive(source_schema_sql='')
 assert len(verify_archive(raw,m,require_restore_schema=False)['rows'])==2
 with pytest.raises(ValueError,match='schema_missing'):restore_archives([(raw,m)],tmp_path/'legacy.sqlite')
 with pytest.raises(ValueError,match='checksum'):verify_archive(raw+b' ',m,require_restore_schema=False)
 raw,m=archive(source_schema_sql='CREATE TABLE wrong(id INTEGER)')
 with pytest.raises(ValueError,match='schema_missing'):verify_archive(raw,m,require_restore_schema=False)


class _Reply:
 def __init__(self,status,content=b''):self.status_code=status;self.content=content

@pytest.fixture(autouse=True)
def _fresh_retry_budget(monkeypatch):
 from services import retention_archive
 monkeypatch.setitem(retention_archive._job_retry_ledger,'seconds',0.0)
 monkeypatch.setattr(retention_archive,'_warned_budget_values',set())
 monkeypatch.delenv(retention_archive.DOWNLOAD_RETRY_BUDGET_ENV,raising=False)
 monkeypatch.delenv('CLOUD_RUN_JOB',raising=False)

def _download(replies,monkeypatch,manifest,calls,waits,attempt_seconds=0.0):
 from services.retention_archive import download_archive
 from services import worker_config_client
 monkeypatch.setenv(worker_config_client.WORKER_URL_ENV,'https://worker.invalid')
 clock=[1000.0]
 def post(url,**request):
  calls.append((url,request['json']))
  clock[0]+=attempt_seconds
  reply=replies[len(calls)-1]
  if isinstance(reply,Exception):raise reply
  return reply
 def sleep(seconds):
  waits.append(seconds);clock[0]+=seconds
 return download_archive(manifest,post=post,sleep=sleep,clock=lambda:clock[0])

def test_download_retries_transient_answers_with_backoff_and_verifies_each_body(monkeypatch):
 import httpx
 raw,manifest=archive();calls,waits=[],[]
 result=_download([_Reply(500),httpx.ConnectError('reset'),_Reply(429),_Reply(200,raw)],monkeypatch,manifest,calls,waits)
 assert result==raw and len(calls)==4 and waits==[2.0,4.0,8.0]
 assert all(call==('https://worker.invalid/api/internal/evidence-artifacts/retention/read',{'artifact_id':'test'}) for call in calls)

def test_download_gives_up_after_three_retries(monkeypatch):
 import httpx
 raw,manifest=archive()
 for replies,message in [([_Reply(503)]*5,'retention_archive_read_http_503'),
                         ([httpx.ReadTimeout('slow')]*5,'retention_archive_read_transport_ReadTimeout')]:
  calls,waits=[],[]
  with pytest.raises(RuntimeError,match=message):_download(replies,monkeypatch,manifest,calls,waits)
  assert len(calls)==4 and waits==[2.0,4.0,8.0]

@pytest.mark.parametrize('status',[404,409,413,400,401])
def test_download_never_retries_terminal_answers(status,monkeypatch):
 raw,manifest=archive();calls,waits=[],[]
 with pytest.raises(RuntimeError,match=f'retention_archive_read_http_{status}$'):
  _download([_Reply(status),_Reply(200,raw)],monkeypatch,manifest,calls,waits)
 assert len(calls)==1 and waits==[]

def test_download_verifies_the_body_of_the_retried_attempt(monkeypatch):
 raw,manifest=archive();calls,waits=[],[]
 # A retried 200 whose bytes do not match the manifest checksum fails closed and is not retried.
 with pytest.raises(ValueError,match='checksum'):
  _download([_Reply(502),_Reply(200,raw+b' '),_Reply(200,raw)],monkeypatch,manifest,calls,waits)
 assert len(calls)==2 and waits==[2.0]

def test_download_retry_budget_is_shared_across_archives_and_stops_retries(monkeypatch):
 import httpx
 from services import retention_archive
 monkeypatch.setenv('CLOUD_RUN_JOB','dataset-snapshot-export')
 monkeypatch.setenv(retention_archive.DOWNLOAD_RETRY_BUDGET_ENV,'130')
 raw,manifest=archive();calls,waits=[],[]
 # Every attempt burns a full 60 s timeout. Retry 1 (2+60) and retry 2 (4+60) fit 130 s;
 # retry 3 would need 126+8+60, so the third failure raises.
 with pytest.raises(RuntimeError,match='retention_archive_read_transport_ReadTimeout'):
  _download([httpx.ReadTimeout('slow')]*4,monkeypatch,manifest,calls,waits,attempt_seconds=60.0)
 assert len(calls)==3 and waits==[2.0,4.0]
 assert retention_archive._job_retry_ledger['seconds']==126.0
 # The next archive in the same process gets no retry at all, as before retries existed.
 calls,waits=[],[]
 with pytest.raises(RuntimeError,match='retention_archive_read_http_503'):
  _download([_Reply(503),_Reply(200,raw)],monkeypatch,manifest,calls,waits)
 assert len(calls)==1 and waits==[]

def test_download_retries_while_the_budget_still_covers_a_full_attempt(monkeypatch):
 from services import retention_archive
 monkeypatch.setenv('CLOUD_RUN_JOB','dataset-snapshot-export')
 raw,manifest=archive();calls,waits=[],[]
 # Default 300 s: 300-238 = 62 s left covers the 2 s wait plus one 60 s attempt.
 monkeypatch.setitem(retention_archive._job_retry_ledger,'seconds',238.0)
 assert _download([_Reply(502),_Reply(200,raw)],monkeypatch,manifest,calls,waits)==raw
 assert len(calls)==2 and waits==[2.0]
 calls,waits=[],[]
 # 0.5 s more spent and the same failure is final.
 monkeypatch.setitem(retention_archive._job_retry_ledger,'seconds',238.5)
 with pytest.raises(RuntimeError,match='retention_archive_read_http_502'):
  _download([_Reply(502),_Reply(200,raw)],monkeypatch,manifest,calls,waits)
 assert len(calls)==1 and waits==[]

def test_service_calls_outside_a_job_each_get_a_full_retry_budget(monkeypatch):
 import httpx
 from services import retention_archive
 monkeypatch.setenv(retention_archive.DOWNLOAD_RETRY_BUDGET_ENV,'130')
 raw,manifest=archive()
 for _ in range(2):
  calls,waits=[],[]
  # The controller service (no CLOUD_RUN_JOB) never carries spent budget into the next call.
  with pytest.raises(RuntimeError,match='retention_archive_read_transport_ReadTimeout'):
   _download([httpx.ReadTimeout('slow')]*4,monkeypatch,manifest,calls,waits,attempt_seconds=60.0)
  assert len(calls)==3 and waits==[2.0,4.0]
 assert retention_archive._job_retry_ledger['seconds']==0.0

@pytest.mark.parametrize('value,retries,warns',[('0',0,False),('not-a-number',3,True),('-5',3,True),
                                               ('inf',3,True),('nan',3,True),('',3,False),('45.5',0,False)])
def test_download_retry_budget_env_override(value,retries,warns,monkeypatch,caplog):
 import logging
 from services import retention_archive
 monkeypatch.setenv(retention_archive.DOWNLOAD_RETRY_BUDGET_ENV,value)
 raw,manifest=archive()
 with caplog.at_level(logging.WARNING,logger='services.retention_archive'):
  for _ in range(2):
   calls,waits=[],[]
   with pytest.raises(RuntimeError,match='retention_archive_read_http_500'):
    _download([_Reply(500)]*4,monkeypatch,manifest,calls,waits)
   assert len(calls)==retries+1 and waits==[2.0,4.0,8.0][:retries]
 invalid=[r for r in caplog.records if 'is not a finite non-negative number' in r.getMessage()]
 assert len(invalid)==(1 if warns else 0), 'an invalid override warns once, not on every retry'


def _market_regime_ddl() -> str:
    schema_path = Path(__file__).resolve().parents[2] / 'worker' / 'domain-schemas' / 'market.sql'
    mem = sqlite3.connect(':memory:')
    try:
        mem.executescript(schema_path.read_text(encoding='utf-8'))
        row = mem.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='canonical_regime_context_daily'"
        ).fetchone()
        assert row is not None and row[0]
        return row[0]
    finally:
        mem.close()


def _regime_archive(dataset_id: str, rows: list[dict], *, ddl: str | None = None,
                    include_source_table: bool = True, source_table: object = 'canonical_regime_context_daily',
                    source_domain: str = 'market', policy_id: str = 'market_short_hot_v1',
                    artifact_id: str | None = None):
    payload = {
        'schema_version': SCHEMA,
        'policy_id': policy_id,
        'dataset_id': dataset_id,
        'source_domain': source_domain,
        'cutoff_date': '2026-06-01',
        'source_schema_sql': _market_regime_ddl() if ddl is None else ddl,
        'rows': rows,
    }
    if include_source_table:
        payload['source_table'] = source_table
    domain = f'retention_{policy_id}_{dataset_id}'
    body = {'schema_version': SCHEMA, 'domain': domain, 'payload': payload}
    raw = json.dumps(body, ensure_ascii=False, separators=(',', ':')).encode()
    manifest = {
        'artifact_id': artifact_id or f'art-{dataset_id}',
        'checksum': 'sha256:' + hashlib.sha256(raw).hexdigest(),
        'domain': domain,
        'schema_version': SCHEMA,
        'row_count': len(rows),
    }
    return raw, manifest


def _regime_row(cursor_key: int, date: str, dataset: str, field: str, value: float) -> dict:
    return {
        '__cursor_key': cursor_key,
        '__archive_date': date,
        'date': date,
        'dataset': dataset,
        'field': field,
        'category': 'market',
        'value': value,
        'text_value': None,
        'source': 'finlab',
        'lineage_json': '{}',
        'as_of_date': date,
        'created_at': '2025-01-02 00:00:00',
        'lineage_id': None,
    }


def test_card_983_regime_dual_datasets_restore_individually_and_together_with_colliding_rowids(tmp_path):
    daily_rows = [
        _regime_row(1, '2025-01-05', 'tw_margin', 'balance', 100.5),
        _regime_row(2, '2025-01-06', 'tw_margin', 'balance', 101.25),
    ]
    # Deliberately collide __cursor_key (1, 2) with daily_rows AND add a 3rd chunk whose key=3 collides
    # with the auto-assigned rowid allocated to biz_rows[0] (rowid=3) when restored together!
    biz_rows = [
        _regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 28.0),
        _regime_row(2, '2025-01-06', 'tw_business_indicators', 'score', 31.0),
    ]
    daily_followup = [
        _regime_row(3, '2025-01-07', 'tw_margin', 'balance', 102.0),
    ]
    daily_chunk = _regime_archive('canonical_regime_context_daily', daily_rows, artifact_id='art-daily-1')
    biz_chunk = _regime_archive('canonical_regime_context_tw_business_indicators', biz_rows, artifact_id='art-biz-1')
    followup_chunk = _regime_archive('canonical_regime_context_daily', daily_followup, artifact_id='art-daily-2')

    # 1. Both datasets restore individually -> verified
    r_daily = restore_archives([daily_chunk], tmp_path / 'daily_only.sqlite')
    assert r_daily['status'] == 'verified'
    assert r_daily['tables'] == {'canonical_regime_context_daily': 2}

    r_biz = restore_archives([biz_chunk], tmp_path / 'biz_only.sqlite')
    assert r_biz['status'] == 'verified'
    assert r_biz['tables'] == {'canonical_regime_context_daily': 2}

    # 2. Restoring BOTH datasets together (plus follow-up chunk) into the SAME table succeeds with
    #    0 rowid collisions and 100% row parity!
    combined_path = tmp_path / 'combined.sqlite'
    r_combined = restore_archives([daily_chunk, biz_chunk, followup_chunk], combined_path)
    assert r_combined['status'] == 'verified'
    assert r_combined['tables'] == {'canonical_regime_context_daily': 5}
    assert len(r_combined['chunks']) == 3
    assert [c['rowids_reassigned'] for c in r_combined['chunks']] == [0, 2, 1]
    with sqlite3.connect(combined_path) as db:
        rows = db.execute(
            'SELECT date, dataset, field, value FROM canonical_regime_context_daily ORDER BY date, dataset'
        ).fetchall()
        assert rows == [
            ('2025-01-05', 'tw_business_indicators', 'score', 28.0),
            ('2025-01-05', 'tw_margin', 'balance', 100.5),
            ('2025-01-06', 'tw_business_indicators', 'score', 31.0),
            ('2025-01-06', 'tw_margin', 'balance', 101.25),
            ('2025-01-07', 'tw_margin', 'balance', 102.0),
        ]


def test_card_983_legacy_archive_without_source_table_maps_only_known_regime_dataset(tmp_path):
    legacy_biz = _regime_archive(
        'canonical_regime_context_tw_business_indicators',
        [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 29.0)],
        include_source_table=False,
        artifact_id='art-legacy-biz',
    )
    legacy_daily = _regime_archive(
        'canonical_regime_context_daily',
        [_regime_row(1, '2025-01-05', 'tw_margin', 'balance', 99.5)],
        include_source_table=False,
        artifact_id='art-legacy-daily',
    )
    # Single + combined legacy restore both succeed
    assert restore_archives([legacy_biz], tmp_path / 'legacy_biz.sqlite')['status'] == 'verified'
    r_both = restore_archives([legacy_daily, legacy_biz], tmp_path / 'legacy_both.sqlite')
    assert r_both['status'] == 'verified'
    assert r_both['tables'] == {'canonical_regime_context_daily': 2}

    # Wrong domain without source_table MUST fail closed (legacy mapping is scoped to market)
    wrong_domain = _regime_archive(
        'canonical_regime_context_tw_business_indicators',
        [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 29.0)],
        include_source_table=False,
        source_domain='learning',
    )
    with pytest.raises(ValueError, match='retention_archive_restore_schema_missing'):
        restore_archives([wrong_domain], tmp_path / 'wrong_domain.sqlite')

    # Arbitrary other dataset without source_table MUST NOT map to canonical_regime_context_daily
    other_alias = _regime_archive(
        'some_other_aliased_dataset',
        [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 29.0)],
        include_source_table=False,
    )
    with pytest.raises(ValueError, match='retention_archive_restore_schema_missing'):
        restore_archives([other_alias], tmp_path / 'other_alias.sqlite')

    # Legacy regime archive with wrong DDL table name MUST still fail closed
    wrong_ddl_legacy = _regime_archive(
        'canonical_regime_context_tw_business_indicators',
        [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 29.0)],
        include_source_table=False,
        ddl='CREATE TABLE wrong_table (date TEXT PRIMARY KEY)',
    )
    with pytest.raises(ValueError, match='retention_archive_restore_schema_missing'):
        restore_archives([wrong_ddl_legacy], tmp_path / 'wrong_ddl_legacy.sqlite')


@pytest.mark.parametrize('kwargs,match', [
    ({'source_table': 'wrong_table'}, 'retention_archive_restore_schema_missing'),
    ({'source_table': 'canonical_regime_context_daily', 'ddl': 'CREATE TABLE wrong_table (date TEXT)'}, 'retention_archive_restore_schema_missing'),
    ({'source_table': 'canonical_regime_context_daily', 'ddl': 'CREATE TABLE market.canonical_regime_context_daily (date TEXT)'}, 'retention_archive_restore_schema_missing'),
    ({'source_table': ''}, 'retention_archive_identifier_invalid'),
    ({'source_table': None}, 'retention_archive_identifier_invalid'),
    ({'source_table': 123}, 'retention_archive_identifier_invalid'),
    ({'source_table': 'canonical_regime_context_daily; DROP TABLE x'}, 'retention_archive_identifier_invalid'),
])
def test_card_983_source_table_fail_closed_rejections(kwargs, match):
    raw, manifest = _regime_archive(
        'canonical_regime_context_tw_business_indicators',
        [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 29.0)],
        **kwargs,
    )
    with pytest.raises(ValueError, match=match):
        verify_archive(raw, manifest)


def test_card_983_duplicate_business_pk_still_fails_closed_and_rolls_back(tmp_path):
    dup_row = _regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 28.0)
    chunk_a = _regime_archive('canonical_regime_context_daily', [dup_row], artifact_id='art-a')
    chunk_b = _regime_archive('canonical_regime_context_tw_business_indicators', [dup_row], artifact_id='art-b')
    out = tmp_path / 'dup_pk.sqlite'
    with pytest.raises(sqlite3.IntegrityError):
        restore_archives([chunk_a, chunk_b], out)
    with sqlite3.connect(out) as db:
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0] == 0


def test_card_983_no_pk_table_never_silently_reassigns_rowid(tmp_path):
    raw, manifest = archive(
        rows=[{'__cursor_key': 1, '__archive_date': '2025-01-01', 'note': 'dup'}],
        source_schema_sql='CREATE TABLE samples(note TEXT)',
    )
    out = tmp_path / 'no_pk_dup.sqlite'
    with pytest.raises(sqlite3.IntegrityError):
        restore_archives([(raw, manifest), (raw, manifest)], out)
    with sqlite3.connect(out) as db:
        assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0] == 0


def test_card_983_null_text_pk_never_duplicates_a_repeated_chunk(tmp_path):
    raw, manifest = archive(
        rows=[{'__cursor_key': 1, '__archive_date': '2025-01-01', 'id': None, 'note': 'x'}],
        source_schema_sql='CREATE TABLE samples(id TEXT PRIMARY KEY, note TEXT)',
    )
    with pytest.raises(sqlite3.IntegrityError):
        restore_archives([(raw, manifest), (raw, manifest)], tmp_path / 'null_pk_dup.sqlite')


def test_card_983_create_history_projection_table_uses_source_table():
    from services.retention_archive import create_history_projection_table
    ddl = _market_regime_ddl()
    for payload in [
        {
            'dataset_id': 'canonical_regime_context_tw_business_indicators',
            'source_domain': 'market',
            'source_table': 'canonical_regime_context_daily',
            'source_schema_sql': ddl,
            'rows': [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 28.0)],
        },
        {
            'dataset_id': 'canonical_regime_context_tw_business_indicators',
            'source_domain': 'market',
            'source_schema_sql': ddl,
            'rows': [_regime_row(1, '2025-01-05', 'tw_business_indicators', 'score', 28.0)],
        },
    ]:
        with sqlite3.connect(':memory:') as db:
            create_history_projection_table(db, payload, lambda *_: [])
            created = db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='canonical_regime_context_daily'"
            ).fetchone()
            assert created == ('canonical_regime_context_daily',)
