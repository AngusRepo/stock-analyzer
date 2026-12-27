// Card #798 PR-B (SPEC v2 §7): D1-mode SQL text and order must not change by one character.
// Runs the real drain / archive-only / audit-json / reconcile / orphan flows on SQLite and compares every
// statement (exact text, no whitespace folding) with a fixture recorded from the PR base f04f1fa58.
// Regenerate only on purpose: RETENTION_D1_SNAPSHOT_WRITE=1.
import { DatabaseSync } from 'node:sqlite'
import { readFileSync, writeFileSync } from 'node:fs'
import { test } from 'node:test'
import assert from 'node:assert/strict'
const T0 = Date.parse('2026-08-15T09:00:00Z')
const RD = Date
const FakeDate = class extends RD { constructor(...a: any[]) { if (a.length) super(...(a as [any])); else super(T0) } static now() { return T0 } }
const FIXTURE = new URL('./fixtures/retentionD1SqlSnapshot.json', import.meta.url)
test('D1 mode: every retention SQL text and its order equal the recorded base, character for character', async () => {
  ;(globalThis as any).Date = FakeDate
  try {
  const { DATA_DOMAINS } = await import('./dataDomainRegistry')
  const H = await import('./retentionHotWindowDrain')
  const A = await import('./auditJsonArchive')
  const R = await import('./retentionArchiveOnly')
  const O = await import('./retentionOrphanArchives')
  const { createMemoryKV } = await import('./sqliteTestHarness.testSupport')
  const log: any[] = []
  const dbs: Record<string, DatabaseSync> = {}
  const wrap = (name: string, sq: DatabaseSync, sql: string, params: any[] = []): any => ({
    bind: (...v: any[]) => wrap(name, sq, sql, v),
    async first() { log.push([name, 'first', sql, params]); return sq.prepare(sql).get(...params) ?? null },
    async all() { log.push([name, 'all', sql, params]); return { results: sq.prepare(sql).all(...params), success: true, meta: { size_after: 4096 } } },
    async run() { log.push([name, 'run', sql, params]); const q = sq.prepare(sql)
      if (q.columns().length) { const r = q.all(...params); return { results: r, success: true, meta: { changes: r.length } } }
      const r = q.run(...params); return { results: [], success: true, meta: { changes: Number(r.changes) } } },
  })
  const mk = (name: string) => {
    const sq = new DatabaseSync(':memory:'); sq.exec('PRAGMA foreign_keys=OFF'); sq.exec(readFileSync(`domain-schemas/${name}.sql`, 'utf8')); dbs[name] = sq
    return { prepare: (s: string) => wrap(name, sq, s), async batch(ss: any[]) { log.push([name, 'BATCH', ss.length]); sq.exec('BEGIN'); try { const o = []; for (const s of ss) o.push(await s.run()); sq.exec('COMMIT'); return o } catch (e) { if (sq.isTransaction) sq.exec('ROLLBACK'); throw e } } }
  }
  const env: any = { KV: createMemoryKV(), MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','), MULTI_D1_STRICT: 'true' }
  for (const d of DATA_DOMAINS) { env[`${d.toUpperCase()}_DB`] = mk(d) }
  const objects = new Map<string, string>()
  env.ARTIFACTS = { async get(k: string) { const b = objects.get(k); return b == null ? null : { text: async () => b } }, async put(k: string, b: string) { objects.set(k, b) } }
  const x = (d: string, s: string) => dbs[d].exec(s)
  x('ops', `INSERT INTO data_retention_policies(policy_id,domain,dataset_pattern,hot_retention_days,cold_retention_days,archive_store,action,hard_reference_protected,version,status,approved_reason) VALUES
   ('learning_lineage_v1','learning','l',120,3650,'r2','archive_delete',1,1,'active','t'),('market_short_hot_v1','market','m',90,3650,'r2','archive_delete',1,1,'active','t'),
   ('ops_funnel_hot_v1','ops','o',90,3650,'r2','archive_delete',1,1,'active','t'),('canonical_market_hot_v1','market','c',90,3650,'r2','archive_delete',1,1,'active','t'),
   ('execution_ledger_v1','execution','e',90,3650,'r2','archive_delete',1,1,'active','t'),('price_horizon_ops_v1','ops','p',90,3650,'r2','archive_delete',1,1,'active','t'),('price_horizon_rejections_v1','learning','p',90,3650,'r2','archive_delete',1,1,'active','t'),('research_runs_v1','research','r',90,3650,'r2','archive_delete',1,1,'active','t')`)
  const g = (p: string, d: string, n: number, u: string) => x('ops', `INSERT INTO data_retention_dataset_gates(policy_id,dataset_id,hot_retention_days,hot_window_unit,action,status,approved_reason) VALUES('${p}','${d}',${n},'${u}','archive_delete','active','t')`)
  g('learning_lineage_v1', 'strategy_decision_log', 45, 'days'); g('learning_lineage_v1', 'meta_shadow_decisions', 120, 'days')
  for (const d of ['canonical_broker_rank_daily', 'stock_theme_features', 'theme_signals']) g('market_short_hot_v1', d, 90, 'sessions')
  for (let i = 0; i < 260; i++) dbs.market.prepare("INSERT INTO market_trading_sessions(session_date,source,sample_size) VALUES(?,'twse',1000)").run(new RD(RD.UTC(2025, 11, 1 + i)).toISOString().slice(0, 10))
  x('learning', `INSERT INTO predictions(id,stock_id,model_name,prediction_date,direction_correct,trade_pnl_pct,market_risk_level,generated_at) VALUES(1,2330,'ens','2025-10-01',1,3.5,'green','2025-10-01 16:00:00'),(2,2330,'ens','2025-10-02',0,-1.2,'red','2025-10-02 16:00:00')`)
  const big = JSON.stringify({ candidate: { p: 1 }, pad: '台'.repeat(1500) })
  dbs.learning.prepare(`INSERT INTO strategy_decision_log(decision_id,date,symbol,strategy_id,strategy_version,strategy_status,alpha_bucket,matched,match_score,reason_code,context_json,evidence_json,context_id,evidence_artifact_id,evaluable,evaluability_status,evaluation_contract_version) VALUES
   ('d1','2025-10-01','2330','S1','v1','active','trend',1,0.8,'ok',?,?,'c1','e1',1,'EVALUABLE','v2'),('d2','2026-08-01','2317','S1','v1','active','trend',1,0.7,'ok',?,?,NULL,NULL,1,'EVALUABLE','v2')`).run(big, big, big, big)
  x('learning', `INSERT INTO meta_shadow_decisions(decision_id,policy_id,business_date,counterfactual_reward,created_at) VALUES('ms1','A','2025-10-01',0.25,'2025-10-01 10:00:00')`)
  x('market', `INSERT INTO canonical_broker_rank_daily(stock_id,date,rank_side,rank_no,lineage_json,as_of_date) VALUES('2330','2025-10-01','buy',1,'{}','2025-10-01'),('2330','2025-10-02','sell',2,'{}','2025-10-02');
   INSERT INTO stock_theme_features(id,date,symbol,concept,score,generated_at) VALUES(1,'2025-10-01','2330','AI',90,'x'),(2,'2025-10-02','2317','AI',80,'x');
   INSERT INTO theme_signals(id,date,concept,source,score,generated_at) VALUES(1,'2025-10-01','AI','news',0.9,'x'),(2,'2025-10-02','EV','news',0.8,'x')`)
  x('ops', `INSERT INTO screener_funnel_runs(run_id,date,status) VALUES('r1','2025-10-01','success')`)
  dbs.ops.prepare(`INSERT INTO screener_funnel_items(id,run_id,date,symbol,stage,decision,reason_code,evidence) VALUES(1,'r0','2025-10-01','2330','pre','rejected','v',?)`).run(big)
  await env.KV.put(A.AUDIT_JSON_REF_V2_GATE_KEY, JSON.stringify({ mode: 'manual' })); await env.KV.put(A.AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY, JSON.stringify({ mode: 'manual' }))
  dbs.core.prepare(`INSERT INTO daily_recommendations(id,date,stock_id,symbol,name,rank,score,signal,confidence,reason,watch_points,alpha_context,alpha_allocation,ml_vote_summary,score_components) VALUES(1,'2025-01-01',2330,'2330','n',1,90.5,'BUY',0.9,?,?,?,?,'{}','{}')`).run(big, big, big, big)
  const res: any = {}
  const c = H.RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE
  const bd = '2026-08-15'
  res.dry = await H.runRetentionHotWindowDrain(env, { businessDate: bd })
  res.aplan = await A.buildAuditJsonRetentionPlan(env, { businessDate: bd, targets: ['strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items'] } as any)
  res.aj = await A.runAuditJsonArchiveRetention(env, { businessDate: bd, runId: 'aj', targets: ['strategy_decision_log', 'screener_funnel_items'], dryRun: false, confirmPhrase: A.AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE } as any)
  res.ref = await A.runAuditJsonArchiveRetention(env, { businessDate: bd, runId: 'rv', targets: [A.AUDIT_JSON_REF_V2_TARGET_ID], dryRun: false, confirmPhrase: A.AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE } as any)
  res.core = await A.runAuditJsonArchiveRetention(env, { businessDate: bd, runId: 'co', targets: ['daily_recommendations'], dryRun: false, confirmPhrase: A.AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE } as any)
  res.arch = await R.runRetentionArchiveOnly(env, { businessDate: bd, policyIds: ['learning_lineage_v1', 'market_short_hot_v1', 'execution_ledger_v1'] as any, limitPerDataset: 50 })
  for (const [k, p, d] of [['pred', 'learning_lineage_v1', ['predictions']], ['dec', 'learning_lineage_v1', ['strategy_decision_log']], ['meta', 'learning_lineage_v1', ['meta_shadow_decisions']], ['br', 'market_short_hot_v1', ['canonical_broker_rank_daily']], ['th', 'market_short_hot_v1', ['stock_theme_features', 'theme_signals']]] as any)
    res[k] = await H.runRetentionHotWindowDrain(env, { businessDate: bd, policyIds: [p], datasetIds: d, maxRounds: 3, confirmPhrase: c })
  // Lost ops receipts -> reconcile. Age the source receipts past the 5-second settle window.
  x('ops', `DELETE FROM data_retention_run_items; DELETE FROM data_retention_runs; DELETE FROM data_retention_cursors WHERE dataset_id LIKE 'release-reconcile%'`)
  for (const n of ['update', 'delete', 'replace']) x('market', `DROP TRIGGER market_retention_releases_v1_immutable_${n}`)
  x('market', `UPDATE market_retention_releases_v1 SET released_at='2026-01-01 00:00:00'`)
  res.recon = await H.runRetentionHotWindowDrain(env, { businessDate: bd, policyIds: ['market_short_hot_v1'], datasetIds: ['theme_signals'], confirmPhrase: c })
  // A failed batch -> retire
  const src: any = { sourceDomain: 'market', datasetId: 'theme_signals' }
  const art = dbs.ops.prepare("SELECT artifact_id FROM run_artifacts WHERE domain LIKE '%theme_signals' LIMIT 1").get() as any
  res.retReleased = await O.retireUnreleasedArchive(env, env.MARKET_DB, src, 'market_short_hot_v1', art.artifact_id)
  dbs.ops.exec("INSERT INTO run_artifacts SELECT 'fake-1',retention_class,status,domain,business_date,producer_run_id,canonical_run_id,'k1',checksum,schema_version,row_count,byte_size,created_at,retain_until,pinned,legal_hold,hard_ref_count,checksum_verified_at,payload_deleted_at,metadata_json,updated_at FROM run_artifacts WHERE artifact_id='" + art.artifact_id + "'")
  res.retRetired = await O.retireUnreleasedArchive(env, env.MARKET_DB, src, 'market_short_hot_v1', 'fake-1')
  assert.equal(res.retReleased, 'released')
  assert.equal(res.retRetired, 'retired')
  const sql = [...new Set(log.filter(e => e[1] !== 'BATCH').map(e => e[2] as string))]
  const calls = log.map(e => e[1] === 'BATCH' ? `${e[0]}:BATCH:${e[2]}` : `${e[0]}:${e[1]}:${sql.indexOf(e[2])}`)
  if (process.env.RETENTION_D1_SNAPSHOT_WRITE === '1') writeFileSync(FIXTURE, JSON.stringify({ sql, calls }, null, 1) + '\n')
  const want = JSON.parse(readFileSync(FIXTURE, 'utf8')) as { sql: string[]; calls: string[] }
  assert.deepEqual(sql, want.sql)
  assert.deepEqual(calls, want.calls)
  } finally { (globalThis as any).Date = RD }
})
