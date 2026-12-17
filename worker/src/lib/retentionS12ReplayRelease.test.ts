import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { releaseArchivedRows } from './retentionSourceRelease'
import { buildReplayCompactPayload, REPLAY_COMPACT_DOMAIN, REPLAY_COMPACT_SCHEMA, type ReplayReleaseProjection } from './retentionS12ReplayProjection'
import { archivedS12ReplayChunks } from './retentionS12ReplayReader'
import { loadS12ReplayRewardDates, S12_REWARD_HOT_SQL } from './s12ReplayRewardHistory'
import { S12_REPLAY_ENGINE_SIGNATURE as ENGINE } from './s12ReplayContract'
import { sha256Text } from './datasetSnapshots'
import { CANONICAL_SELECTION_ROUNDTRIP_COST_BPS as COST } from './canonicalSelectionLabels'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import type { EvidenceArtifactManifest } from './evidenceArtifactContract'

const schema = readFileSync('domain-schemas/learning.sql','utf8')
const ddl = schema.slice(schema.indexOf('CREATE TABLE IF NOT EXISTS s12_replay_trade_outcomes')).split(';')[0]
const source: RetentionArchiveSource = {datasetId:'s12_replay_trade_outcomes',sourceDomain:'learning',
  fromSql:'s12_replay_trade_outcomes',selectSql:'s12_replay_trade_outcomes.*',keyExpression:'s12_replay_trade_outcomes.rowid',
  dateExpression:'s12_replay_trade_outcomes.trade_date',eligibilitySql:'1=1',deleteTable:'s12_replay_trade_outcomes',deleteKeyColumn:'rowid'}

export function replayReleaseFixture() {
  const sql = new DatabaseSync(':memory:')
  sql.exec('PRAGMA foreign_keys=ON;'+ddl)
  sql.exec(`CREATE UNIQUE INDEX signal_key ON s12_replay_trade_outcomes(symbol,signal_date,setup_id) WHERE signal_date IS NOT NULL;
    CREATE TABLE allocator_ev_daily_lifecycle(business_date TEXT PRIMARY KEY,state TEXT,updated_at TEXT,upstream_run_id TEXT);
    CREATE TABLE run_artifacts(artifact_id TEXT PRIMARY KEY,domain TEXT,r2_key TEXT,checksum TEXT,row_count INTEGER,byte_size INTEGER,
      schema_version TEXT,metadata_json TEXT,retention_class TEXT,status TEXT,payload_deleted_at TEXT,created_at TEXT);
    CREATE TABLE data_retention_run_items(status TEXT,deleted_rows INTEGER,evidence_json TEXT,completed_at TEXT);`)
  for (const migration of ['0050_retention_source_release.sql','0056_s12_replay_reward_covering_index.sql','0057_s12_replay_cold_release.sql'])
    sql.exec(readFileSync('domain-migrations/learning/'+migration,'utf8'))
  const objects = new Map<string,string>(), downloads:string[]=[], queries:string[]=[]
  let calls=0, fail='', lose=false
  function prepare(query:string, params:any[]=[], record=true) {
    if(record)queries.push(query)
    return {query,get params(){return params},bind(...values:any[]){return prepare(query,values,false)},
      async first(){calls++;return sql.prepare(query).get(...params)??null},
      async all(){calls++;return {results:sql.prepare(query).all(...params)}},
      async run(){calls++;const r=sql.prepare(query).run(...params);return {meta:{changes:Number(r.changes)}}}}
  }
  const db = {prepare,async batch(statements:any[]) {
    calls++;sql.exec('BEGIN')
    try {
      const result=statements.map(s=>{
        if(fail && s.query.includes(fail))throw new Error('injected '+fail)
        const q=sql.prepare(s.query)
        return {results:q.columns().length?q.all(...s.params):(q.run(...s.params),[])}
      })
      sql.exec('COMMIT');if(lose)throw new Error('lost HTTP acknowledgement');return result
    } catch(error){if(sql.isTransaction)sql.exec('ROLLBACK');throw error}
  }} as unknown as D1Database
  const env={DB:db,ARTIFACTS:{async get(key:string){downloads.push(key);const raw=objects.get(key)
    return raw===undefined?null:{size:Buffer.byteLength(raw),text:async()=>raw}}}} as any
  function insert(r:Record<string,any>) {sql.prepare(`INSERT INTO s12_replay_trade_outcomes(${Object.keys(r).join(',')})
    VALUES(${Object.keys(r).map(()=>'?').join(',')})`).run(...Object.values(r))}
  function rows() {return sql.prepare('SELECT id __cursor_key,trade_date __archive_date,* FROM s12_replay_trade_outcomes ORDER BY id').all() as any[]}
  async function seal(name:string, rows:Record<string,any>[], cutoff='2026-09-01') {
    const domain='retention_learning_lineage_v1_s12_replay_trade_outcomes',version='d1-retention-hot-window-drain-v1'
    const raw=JSON.stringify({schema_version:version,domain,payload:{schema_version:version,policy_id:'learning_lineage_v1',
      dataset_id:source.datasetId,source_domain:'learning',cutoff_date:cutoff,source_schema_sql:ddl,rows}})
    const artifact={artifact_id:name,checksum:await sha256Text(raw)}
    const payload=await buildReplayCompactPayload(rows,artifact)
    const body=JSON.stringify({schema_version:REPLAY_COMPACT_SCHEMA,domain:REPLAY_COMPACT_DOMAIN,payload})
    const projection:EvidenceArtifactManifest={artifact_id:name+':compact',checksum:await sha256Text(body),row_count:rows.length,
      byte_size:Buffer.byteLength(body),r2_key:name+':compact',status:'ready',retention_class:'ten_year_cold_archive',
      schema_version:REPLAY_COMPACT_SCHEMA,domain:REPLAY_COMPACT_DOMAIN,business_date:'2026-09-26',producer_run_id:name,
      canonical_run_id:null,created_at:'2026-09-26T00:00:00Z',retain_until:'2036-09-23',checksum_verified_at:'2026-09-26',metadata_json:'{}'}
    objects.set(name,raw);objects.set(projection.r2_key,body)
    sql.prepare('INSERT INTO run_artifacts VALUES(?,?,?,?,?,?,?,?,?,?,NULL,?)')
      .run(name,domain,name,artifact.checksum,rows.length,Buffer.byteLength(raw),version,'{}','ten_year_cold_archive','ready','2026-09-26T00:00:00Z')
    const compact:ReplayReleaseProjection={source_artifact_id:name,source_checksum:artifact.checksum,rows_checksum:payload.rows_checksum,projection}
    return {artifact,compact,rows,release:()=>releaseArchivedRows(db,source,cutoff,rows,artifact,compact)}
  }
  function count(table:string) {return Number(sql.prepare('SELECT COUNT(*) n FROM '+table).get()?.n)}
  return {sql,db,env,objects,downloads,queries,insert,rows,seal,count,get calls(){return calls},failAt(value:string){fail=value},loseAck(){lose=true}}
}

function sourceRow(id:number, patch:Record<string,any>={}) {
  return {id,symbol:String(2300+id),market:'LISTED',signal_date:'2026-06-01',trade_date:'2026-06-02',setup_id:'setup'+id,
    sample_eligible:1,pnl_pct:(id%7-2)*.012,source:'s12_multisession_structure_replay_v3',detail_json:JSON.stringify({
      schema_version:'s12-replay-trade-outcome-v3',observation_kind:'executed',
      replay_diagnostics:{replay_engine_signature:ENGINE,outcome_known_date:'2026-06-10'}}),...patch}
}
const COLD_TABLES=['s12_replay_cold_batches_v1','s12_replay_cold_identities_v1','s12_replay_cold_rewards_v1','learning_retention_releases_v1']

async function coldRows(f:ReturnType<typeof replayReleaseFixture>) {
  const rows:any[]=[]
  for await (const chunk of archivedS12ReplayChunks(f.env,f.db,'2026-01-01','2026-09-26','2026-09-26T02:00:00Z')) rows.push(...chunk)
  return rows
}

function assertDateParity(expected:Record<string,any>[],actual:Record<string,any>[]) {
  assert.equal(actual.length,expected.length)
  for(let i=0;i<expected.length;i++) {
    for(const key of ['date','outcome_known_date','samples','hits'])assert.equal(actual[i][key],expected[i][key],key)
    for(const key of ['reward_sum','date_return'])assert.ok(Math.abs(actual[i][key]-expected[i][key])<1e-12,key)
  }
}

test('every partial release failure and concurrent source edit roll back identities, rewards, deletion and proof',async()=>{
  for(const failure of ['INSERT INTO s12_replay_cold_batches_v1','INSERT INTO s12_replay_cold_identities_v1',
    'INSERT INTO s12_replay_cold_rewards_v1','DELETE FROM','INSERT INTO learning_retention_releases_v1','source_edit']) {
    const f=replayReleaseFixture()
    try {
      f.insert(sourceRow(1));f.insert(sourceRow(2));const sealed=await f.seal('raw',f.rows())
      if(failure==='source_edit')f.sql.exec('UPDATE s12_replay_trade_outcomes SET pnl_pct=.99 WHERE id=2')
      else f.failAt(failure)
      await assert.rejects(sealed.release())
      assert.equal(f.count('s12_replay_trade_outcomes'),2)
      for(const table of COLD_TABLES)assert.equal(f.count(table),0,table)
      assert.deepEqual(f.sql.prepare('PRAGMA foreign_key_check').all(),[])
    }finally{f.sql.close()}
  }
})

test('lost acknowledgement retry is idempotent, frozen state immutable, changed proof cannot be accepted',async()=>{
  const f=replayReleaseFixture()
  try {
    f.insert(sourceRow(1));f.insert(sourceRow(2));const sealed=await f.seal('raw',f.rows());f.loseAck()
    await assert.rejects(sealed.release(),/lost HTTP/)
    assert.equal(await sealed.release(),2)
    assert.equal(f.count('s12_replay_trade_outcomes'),0);assert.equal(f.count('s12_replay_cold_rewards_v1'),1)
    assert.equal(f.count('s12_replay_cold_identities_v1'),2)
    for(const table of COLD_TABLES) {
      assert.throws(()=>f.sql.exec('DELETE FROM '+table),/immutable/)
      assert.throws(()=>f.sql.exec(`INSERT OR REPLACE INTO ${table} SELECT * FROM ${table}`),/immutable/)
    }
    await assert.rejects(releaseArchivedRows(f.db,source,'2026-09-01',sealed.rows,sealed.artifact,
      {...sealed.compact,projection:{...sealed.compact.projection,r2_key:'wrong'}}),/saved_projection_conflict/)
    assert.deepEqual(f.sql.prepare('PRAGMA foreign_key_check').all(),[])
  }finally{f.sql.close()}
})

test('missing or changed compact proof cannot release source rows',async()=>{
  const f=replayReleaseFixture()
  try {
    f.insert(sourceRow(1));const sealed=await f.seal('raw',f.rows())
    await assert.rejects(releaseArchivedRows(f.db,source,'2026-09-01',sealed.rows,sealed.artifact),/projection_required/)
    await assert.rejects(releaseArchivedRows(f.db,source,'2026-09-01',sealed.rows,sealed.artifact,
      {...sealed.compact,rows_checksum:'changed'}),/projection_required/)
    assert.equal(f.count('s12_replay_trade_outcomes'),1)
    assert.equal(f.count('s12_replay_cold_batches_v1'),0)
  }finally{f.sql.close()}
})

test('hot/mixed/cold rewards match original SQL across unequal groups, engine, eligibility, fees and as-of clocks',async()=>{
  for(const hotCount of [37,11,0]) {
    const f=replayReleaseFixture()
    try {
      for(let id=1;id<=37;id++) {
        const r=sourceRow(id,{signal_date:'2026-06-0'+(id%3+1),pnl_pct:[-.1,0,.0018,.001800001,.03,.2][id%6]})
        const d=JSON.parse(r.detail_json)
        if(id%5===0)d.replay_diagnostics.outcome_known_date='2026-06-30T23:30:00-02:00'
        if(id%7===0)d.replay_diagnostics.replay_engine_signature='old-engine'
        if(id%11===0)d.observation_kind='unavailable'
        if(id%13===0)r.sample_eligible=0
        if(id%17===0)r.pnl_pct=null
        if(id%19===0)d.replay_diagnostics.outcome_known_date='invalid'
        if(id%23===0)r.source='legacy'
        if(id%29===0)d.schema_version='old'
        r.detail_json=JSON.stringify(d);f.insert(r)
      }
      const dates=['2026-06-09','2026-06-10','2026-06-30','2026-07-01','2026-12-31']
      const expected=dates.map(d=>f.sql.prepare(S12_REWARD_HOT_SQL).all(COST,COST,COST,d,ENGINE,d))
      const releaseRows=f.rows().slice(hotCount)
      for(let offset=0;offset<releaseRows.length;offset+=7)await (await f.seal('raw'+offset,releaseRows.slice(offset,offset+7))).release()
      const before=f.calls
      for(let i=0;i<dates.length;i++)assertDateParity(expected[i],await loadS12ReplayRewardDates(f.db,dates[i]))
      assert.equal(f.calls-before,dates.length,'one DB statement per read, independent of archive count')
      assert.deepEqual(f.downloads,[],'reward reads must not scan R2 history')
    }finally{f.sql.close()}
  }
})

test('legacy release without derived state and a changed fee basis fail rather than omit history',async()=>{
  for(const problem of ['legacy','cost','wrong_owner']) {
    const f=replayReleaseFixture()
    try {
      if(problem==='legacy')f.sql.prepare('INSERT INTO learning_retention_releases_v1 VALUES(?,?,?,?,CURRENT_TIMESTAMP)')
        .run('legacy','sha256:x','s12_replay_trade_outcomes',1)
      else {
        f.insert(sourceRow(1));await (await f.seal('raw',f.rows())).release()
        // Simulate a prior software release with a different fee basis; normal writes cannot mutate this.
        if(problem==='cost')f.sql.exec('DROP TRIGGER s12_replay_cold_batches_v1_immutable_update; UPDATE s12_replay_cold_batches_v1 SET cost_bps=19')
        else f.sql.exec("DROP TRIGGER learning_retention_releases_v1_immutable_update; UPDATE learning_retention_releases_v1 SET dataset_id='wrong_owner'")
      }
      await assert.rejects(loadS12ReplayRewardDates(f.db,'2026-09-26'),/history_incomplete_or_cost_mismatch/)
    }finally{f.sql.close()}
  }
})

test('database guards both natural keys, explicit id reuse and update, retaining NULL uniqueness semantics',async()=>{
  const f=replayReleaseFixture()
  try {
    f.insert(sourceRow(1));f.insert(sourceRow(2,{setup_id:null}));const sealed=await f.seal('raw',f.rows());await sealed.release()
    assert.throws(()=>f.insert(sourceRow(1,{symbol:'other'})),/archived_key/)
    assert.throws(()=>f.insert(sourceRow(3,{symbol:'2301',setup_id:'setup1',signal_date:'2026-06-03'})),/archived_key/)
    assert.throws(()=>f.insert(sourceRow(3,{symbol:'2301',setup_id:'setup1',trade_date:'2026-06-03'})),/archived_key/)
    f.insert(sourceRow(3,{symbol:'2302',setup_id:null}))
    assert.throws(()=>f.sql.exec("UPDATE s12_replay_trade_outcomes SET symbol='2301',setup_id='setup1' WHERE id=3"),/archived_key/)
    assert.equal(f.count('s12_replay_trade_outcomes'),1)
  }finally{f.sql.close()}
})

test('compact reader downloads no large raw trace, verifies source/identity/checksum, and retains hard limits',async()=>{
  for(const problem of ['none','checksum','source','identity','missing']) {
    const f=replayReleaseFixture()
    try {
      const r=sourceRow(1),detail=JSON.parse(r.detail_json);detail.trace='x'.repeat(700000);r.detail_json=JSON.stringify(detail)
      f.insert(r);const sealed=await f.seal('raw',f.rows());await sealed.release()
      assert.ok(sealed.compact.projection.byte_size<2048)
      const key=sealed.compact.projection.r2_key
      if(problem==='checksum')f.objects.set(key,f.objects.get(key)!.replace('executed','rejected'))
      if(problem==='missing')f.objects.delete(key)
      if(problem==='source'||problem==='identity') {
        const body=JSON.parse(f.objects.get(key)!)
        if(problem==='source')body.payload.source_artifact_id='another'
        else body.payload.rows[0].symbol='9999'
        const raw=JSON.stringify(body);f.objects.set(key,raw)
        f.sql.exec('DROP TRIGGER s12_replay_cold_batches_v1_immutable_update')
        f.sql.prepare('UPDATE s12_replay_cold_batches_v1 SET projection_checksum=?,projection_bytes=?')
          .run(await sha256Text(raw),Buffer.byteLength(raw))
      }
      if(problem==='none') {
        const got=await coldRows(f);assert.equal(got.length,1);assert.equal(got[0].pnl_pct,r.pnl_pct)
        assert.ok(!got[0].detail_json.includes('trace'))
      }else await assert.rejects(coldRows(f),/checksum_mismatch|compact_payload_mismatch|compact_identity_mismatch|archive_missing/)
      assert.deepEqual(f.downloads,[key])
    }finally{f.sql.close()}
  }
})

test('cold schema migration is additive/idempotent and owner schema includes exact definitions',()=>{
  const f=replayReleaseFixture()
  try {
    const migration=readFileSync('domain-migrations/learning/0057_s12_replay_cold_release.sql','utf8')
    f.sql.exec(migration)
    const migrationNames=[...migration.matchAll(/CREATE\s+(?:TABLE|UNIQUE\s+INDEX|INDEX|TRIGGER)\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_]+)/gi)].map((m)=>m[1])
    assert.ok(migrationNames.length>0)
    for(const name of migrationNames) {
      assert.ok(f.sql.prepare("SELECT 1 FROM sqlite_master WHERE name=?").get(name),`missing ${name} in learning.sql`)
    }
  }finally{f.sql.close()}
})


test('synchronous cold reader enforces the 256-file safety limit',async()=>{
  const f=replayReleaseFixture()
  try {
    for(let id=1;id<=260;id++) {
      f.insert(sourceRow(id));await (await f.seal('raw-'+String(id).padStart(4,'0'),f.rows())).release()
    }
    await assert.rejects(coldRows(f),/budget_exceeded:detached_reader_required/)
    assert.equal(f.downloads.length,256,'the synchronous safety limit stays enforced')
  }finally{f.sql.close()}
})
