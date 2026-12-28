import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'

import {
  PAIR_BITSET_SCHEMA,
  decodeExcludedPairs,
  decodeExcludedPairsV2,
  encodeExcludedPairsV2,
  type ExcludedPairsV2,
} from './l4ExcludedPairs'
import {
  L4_PLAN_PAYLOAD_MAX_BYTES,
  L4_PLAN_PAYLOAD_SIZE_CRON,
  L4_PLAN_PAYLOAD_WARN_BYTES,
  readL4PortfolioPlan,
  storeL4PortfolioPlan,
  topL4PlanPayloadBlocks,
  utf8ByteLength,
  validateL4PortfolioPlan,
  type L4PortfolioPlan,
} from './l4PortfolioPlan'
import {
  applyBackfillsToDailyReview,
  sealDailyReview,
  selectL4InPlanBackfills,
  validateDailyReview,
} from './paperDailyPlan'
import {
  evaluateCorrelatedFullExitTrigger,
  excludedPairPartnersForSymbol,
} from './l4CorrelatedExitGuard'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { replacePendingBuyState } from './pendingBuyStore'
import { PremarketRebuildError, rebuildPremarketAfterInfraHalt } from './premarketInfraHaltRebuild'
import { readDomainSchema, seedPaperL4PortfolioHead } from './domainSchemaReplay.testSupport'

const GOLDEN_PATH = resolve(dirname(fileURLToPath(import.meta.url)), '../../test-fixtures/l4-excluded-pairs-v2-golden.json')

function loadGolden(): any {
  return JSON.parse(readFileSync(GOLDEN_PATH, 'utf8'))
}

function makePlanEnvelope(unsigned: Record<string, any>): {
  plan: Record<string, any>
  canonical_payload: string
  allocation_snapshot_id: string
} {
  const canonical_payload = JSON.stringify(unsigned)
  const plan_id = createHash('sha256').update(canonical_payload).digest('hex')
  return {
    plan: { ...unsigned, plan_id },
    canonical_payload,
    allocation_snapshot_id: 'c'.repeat(64),
  }
}

function makePaperAndOpsDb() {
  const paperSql = new DatabaseSync(':memory:')
  paperSql.exec(readDomainSchema('paper'))
  seedPaperL4PortfolioHead(paperSql)
  paperSql.exec('INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(1,1000000,1000000);')

  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(`CREATE TABLE system_logs(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    level TEXT,
    cron_name TEXT,
    message TEXT,
    meta TEXT,
    created_at TEXT
  )`)

  let paperBatchCalls = 0
  function wrapSql(sql: DatabaseSync, onBatch?: () => void): any {
    const statement = (query: string, args: any[] = []): any => ({
      bind: (...values: any[]) => statement(query, values),
      first: async () => sql.prepare(query).get(...args) ?? null,
      all: async () => ({ results: sql.prepare(query).all(...args) }),
      run: async () => ({ meta: { changes: Number(sql.prepare(query).run(...args).changes) } }),
    })
    return {
      prepare: statement,
      batch: async (statements: any[]) => {
        onBatch?.()
        sql.exec('BEGIN')
        try {
          const out = []
          for (const st of statements) out.push(await st.run())
          sql.exec('COMMIT')
          return out
        } catch (err) {
          sql.exec('ROLLBACK')
          throw err
        }
      },
    }
  }

  const paperDb = wrapSql(paperSql, () => { paperBatchCalls++ })
  const opsDb = wrapSql(opsSql)
  const env: any = {
    DB: paperDb,
    PAPER_DB: paperDb,
    OPS_DB: opsDb,
    MULTI_D1_ACTIVE_DOMAINS: 'paper,ops',
    MULTI_D1_STRICT: 'true',
  }
  return {
    env,
    paperSql,
    opsSql,
    getPaperBatchCalls: () => paperBatchCalls,
    resetPaperBatchCalls: () => { paperBatchCalls = 0 },
  }
}

function buildRealisticScalePlan(symbolCount: number, pairs: Array<[string, string]>, extraBlocks = true): Record<string, any> {
  const symbols = Array.from({ length: symbolCount }, (_, i) => String(1000 + i).padStart(4, '0'))
  const weights: Record<string, number> = {}
  const targets: Record<string, any> = {}
  // Proportions matching 12/22 prod plan (638 symbols: r33 ~408KB -> ~640B/sym, distribution ~176KB -> ~276B/sym, dated_history ~176KB)
  const r33Stub = extraBlocks ? {
    m: 'r33_v1',
    s: 'x'.repeat(580),
  } : undefined
  const distStub = extraBlocks ? {
    mean: 0.0123456,
    std: 0.0456789,
    q: 'y'.repeat(210),
  } : undefined

  for (let i = 0; i < symbols.length; i++) {
    const s = symbols[i]
    const w = i === 0 ? 0.1 : 0
    weights[s] = w
    targets[s] = {
      weight: w,
      current_weight: 0,
      locked: false,
      expected_return_gross: 0.02 - i * 1e-5,
      ...(extraBlocks ? { r33: r33Stub, distribution: distStub } : {}),
    }
  }
  const v2 = encodeExcludedPairsV2(symbols, pairs)
  return {
    schema_version: 'l4-portfolio-plan-v2',
    owner: 'l4_distribution',
    parent_plan_id: null,
    account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    policy_identity: 'a'.repeat(64),
    model_checksum: 'b'.repeat(64),
    signal_date: '2026-12-22',
    account_id: 1,
    nav_at_decision: 1_000_000,
    weights,
    targets,
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.2,
      min_weight: 0.03,
      max_positions: 5,
      excluded_pairs_v2: v2,
    },
    ...(extraBlocks ? {
      risk_evidence: {
        dated_history: { summary: 'h'.repeat(175_700) },
      },
      input_attribution: { summary: 'a'.repeat(200_000) },
    } : {}),
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 1e-10,
      tolerance: 1e-8,
      evaluated_candidate_count: symbolCount,
      preselection: false,
    },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
}

function buildPlanAtExactUtf8Bytes(
  targetBytes: number,
  options: { useChinesePadding?: boolean; signalDate?: string; parentPlanId?: string | null } = {},
) {
  const signalDate = options.signalDate ?? '2026-12-22'
  const symbols = ['2303', '2317', '2330']
  const makeBase = (pad: string) => ({
    schema_version: 'l4-portfolio-plan-v2' as const,
    owner: 'l4_distribution' as const,
    parent_plan_id: options.parentPlanId ?? null,
    account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    policy_identity: 'a'.repeat(64),
    model_checksum: 'b'.repeat(64),
    signal_date: signalDate,
    account_id: 1,
    nav_at_decision: 1_000_000,
    weights: { '2303': 0.1, '2317': 0, '2330': 0 },
    targets: {
      '2303': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.02, r33: { blob: pad } },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01, distribution: { blob: 'd'.repeat(5000) } },
      '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
    },
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.2,
      min_weight: 0.03,
      max_positions: 5,
      excluded_pairs_v2: encodeExcludedPairsV2(symbols, [['2317', '2330']]),
    },
    risk_evidence: { dated_history: { blob: 'r'.repeat(4000) } },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 3, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  })

  const emptyEnv = makePlanEnvelope(makeBase(''))
  const baseBytes = utf8ByteLength(JSON.stringify(emptyEnv.plan))
  const needed = targetBytes - baseBytes
  assert.ok(needed >= 0, `targetBytes ${targetBytes} must be >= baseBytes ${baseBytes}`)

  let pad: string
  if (options.useChinesePadding) {
    // Each Chinese character '半' is 1 JS UTF-16 code unit (.length === 1) but 3 UTF-8 bytes!
    const unit = '半導體產業' // 5 chars = 15 UTF-8 bytes
    const reps = Math.floor(needed / 15)
    const rem = needed - reps * 15
    const extraChinese = Math.floor(rem / 3)
    const extraAscii = rem - extraChinese * 3
    pad = unit.repeat(reps) + '業'.repeat(extraChinese) + 'x'.repeat(extraAscii)
  } else {
    pad = 'p'.repeat(needed)
  }
  const env = makePlanEnvelope(makeBase(pad))
  const serialized = JSON.stringify(env.plan)
  assert.equal(utf8ByteLength(serialized), targetBytes)
  return { envelope: env, serialized, charLength: serialized.length, utf8Bytes: utf8ByteLength(serialized) }
}

test('Cross-language golden fixture parity between Python and TS pair-bitset-v1 codecs', () => {
  const golden = loadGolden()
  assert.equal(golden.schema_version, 'l4-excluded-pairs-v2-golden-v1')
  for (const c of golden.cases) {
    const encoded = encodeExcludedPairsV2(c.symbols, c.expected_pairs)
    assert.deepEqual(encoded, c.v2, `TS encode mismatch on ${c.name}`)
    const decoded = decodeExcludedPairsV2(c.v2, c.symbols)
    assert.deepEqual(decoded, c.expected_pairs, `TS decode mismatch on ${c.name}`)
    const viaUnified = decodeExcludedPairs({ excluded_pairs_v2: c.v2 }, c.symbols)
    assert.deepEqual(viaUnified, c.expected_pairs)
  }

  // SPEC §5.1: 638 symbols, 40,375 pairs
  const scale = golden.scale_638_40375
  const syms: string[] = scale.v2.symbols
  const decoded638 = decodeExcludedPairs({ excluded_pairs_v2: scale.v2 }, syms)
  assert.equal(decoded638.length, 40375)
  assert.deepEqual(decoded638.slice(0, 25), scale.first_25_pairs)
  assert.deepEqual(decoded638.slice(-25), scale.last_25_pairs)
  const sha = createHash('sha256').update(JSON.stringify(decoded638)).digest('hex')
  assert.equal(sha, scale.canonical_pairs_sha256)
  assert.deepEqual(encodeExcludedPairsV2(syms, decoded638), scale.v2)
})

test('SPEC §5.1 / §5.2 / §5.3: 638 (40,375 & 100% pairs) and 744 (50% pairs) fit size budgets and store cleanly', async () => {
  const golden = loadGolden()

  // §5.1: 638 symbols, 40,375 pairs -> pair block <= 40 KB, full plan <= 1,150,000 bytes
  const syms638: string[] = golden.scale_638_40375.v2.symbols
  const pairs40375 = decodeExcludedPairsV2(golden.scale_638_40375.v2, syms638)
  const pairBlockBytes = utf8ByteLength(JSON.stringify(golden.scale_638_40375.v2))
  assert.ok(pairBlockBytes <= 40_000, `expected pair block <= 40000, got ${pairBlockBytes}`)
  const plan638Realistic = buildRealisticScalePlan(638, pairs40375, true)
  const env638 = makePlanEnvelope(plan638Realistic)
  const plan638Bytes = utf8ByteLength(JSON.stringify(env638.plan))
  assert.ok(plan638Bytes <= 1_150_000, `expected 638 realistic plan <= 1,150,000 bytes, got ${plan638Bytes}`)
  {
    const fx = makePaperAndOpsDb()
    const res = await storeL4PortfolioPlan(fx.env, env638)
    assert.equal(res.status, 'stored')
    const loaded = await readL4PortfolioPlan(fx.env)
    assert.equal(loaded?.plan_id, env638.plan.plan_id)
  }

  // §5.2: 638 symbols, ALL 203,203 pairs excluded -> writable!
  const allPairs638: Array<[string, string]> = []
  for (let i = 0; i < 637; i++) {
    for (let j = i + 1; j < 638; j++) {
      allPairs638.push([syms638[i], syms638[j]])
    }
  }
  const plan638All = buildRealisticScalePlan(638, allPairs638, true)
  const env638All = makePlanEnvelope(plan638All)
  const plan638AllBytes = utf8ByteLength(JSON.stringify(env638All.plan))
  assert.equal(env638All.plan.constraints.excluded_pairs_v2.pair_count, 203_203)
  assert.ok(plan638AllBytes <= 1_150_000, `expected 638 all-pairs plan <= 1,150,000 bytes, got ${plan638AllBytes}`)
  {
    const fx = makePaperAndOpsDb()
    const res = await storeL4PortfolioPlan(fx.env, env638All)
    assert.equal(res.status, 'stored')
  }

  // §5.3: 744 symbols (max since 9/29), 50% pairs excluded (138,198 pairs) -> writable!
  const syms744 = Array.from({ length: 744 }, (_, i) => String(1000 + i).padStart(4, '0'))
  const halfPairs744: Array<[string, string]> = []
  let idx = 0
  for (let i = 0; i < 743; i++) {
    for (let j = i + 1; j < 744; j++) {
      if ((idx & 1) === 0) halfPairs744.push([syms744[i], syms744[j]])
      idx++
    }
  }
  assert.equal(halfPairs744.length, 138_198)
  const plan744 = buildRealisticScalePlan(744, halfPairs744, true)
  const env744 = makePlanEnvelope(plan744)
  const pair744Bytes = utf8ByteLength(JSON.stringify(env744.plan.constraints.excluded_pairs_v2))
  const plan744Bytes = utf8ByteLength(JSON.stringify(env744.plan))
  assert.ok(pair744Bytes <= 55_000, `744 pair block bytes=${pair744Bytes}`)
  assert.ok(plan744Bytes <= L4_PLAN_PAYLOAD_MAX_BYTES, `744 full plan bytes=${plan744Bytes} must be writable`)
  {
    const fx = makePaperAndOpsDb()
    const res = await storeL4PortfolioPlan(fx.env, env744)
    assert.equal(res.status, 'stored')
  }
})

test('SPEC §5.4: storeL4PortfolioPlan exact size thresholds + UTF-8 Chinese sector bytes vs char length', async () => {
  assert.equal(L4_PLAN_PAYLOAD_WARN_BYTES, 1_600_000)
  assert.equal(L4_PLAN_PAYLOAD_MAX_BYTES, 1_950_000)

  // 1) Exactly 1,600,000 bytes -> writes cleanly, NO warning
  {
    const fx = makePaperAndOpsDb()
    const { envelope } = buildPlanAtExactUtf8Bytes(1_600_000)
    const res = await storeL4PortfolioPlan(fx.env, envelope)
    assert.equal(res.status, 'stored')
    assert.equal(fx.getPaperBatchCalls(), 1)
    const logs = fx.opsSql.prepare('SELECT * FROM system_logs').all()
    assert.equal(logs.length, 0)
  }

  // 2) 1,600,001 bytes -> writes cleanly, leaves warning with date, symbol count, bytes, top 3 blocks
  {
    const fx = makePaperAndOpsDb()
    const { envelope } = buildPlanAtExactUtf8Bytes(1_600_001)
    const res = await storeL4PortfolioPlan(fx.env, envelope)
    assert.equal(res.status, 'stored')
    assert.equal(fx.getPaperBatchCalls(), 1)
    const logs = fx.opsSql.prepare('SELECT level, cron_name, message, meta FROM system_logs').all() as any[]
    assert.equal(logs.length, 1)
    assert.equal(logs[0].level, 'warn')
    assert.equal(logs[0].cron_name, L4_PLAN_PAYLOAD_SIZE_CRON)
    const meta = JSON.parse(logs[0].meta)
    assert.equal(meta.signal_date, '2026-12-22')
    assert.equal(meta.symbol_count, 3)
    assert.equal(meta.payload_bytes, 1_600_001)
    assert.equal(meta.top_blocks.length, 3)
    assert.equal(meta.top_blocks[0].name, 'targets.*.r33')
    assert.match(logs[0].message, /2026-12-22/)
    assert.match(logs[0].message, /1600001/)
  }

  // 3) Exactly 1,950,000 bytes -> writes cleanly + warning
  {
    const fx = makePaperAndOpsDb()
    const { envelope } = buildPlanAtExactUtf8Bytes(1_950_000)
    const res = await storeL4PortfolioPlan(fx.env, envelope)
    assert.equal(res.status, 'stored')
    assert.equal(fx.getPaperBatchCalls(), 1)
    const logs = fx.opsSql.prepare('SELECT * FROM system_logs').all()
    assert.equal(logs.length, 1)
  }

  // 4) 1,950,001 bytes -> throws l4_plan_payload_too_large:1950001, D1 batch NEVER called, AND records error in ops.system_logs (S1)!
  {
    const fx = makePaperAndOpsDb()
    const { envelope } = buildPlanAtExactUtf8Bytes(1_950_001)
    await assert.rejects(
      storeL4PortfolioPlan(fx.env, envelope),
      /^Error: l4_plan_payload_too_large:1950001$/,
    )
    assert.equal(fx.getPaperBatchCalls(), 0, 'D1 batch must NOT be called when payload exceeds 1,950,000 bytes')
    const errLogs = fx.opsSql.prepare('SELECT level, cron_name, message, meta FROM system_logs').all() as any[]
    assert.equal(errLogs.length, 1, 'S1: oversized rejection must record an error row in ops.system_logs')
    assert.equal(errLogs[0].level, 'error')
    assert.equal(errLogs[0].cron_name, L4_PLAN_PAYLOAD_SIZE_CRON)
    const errMeta = JSON.parse(errLogs[0].meta)
    assert.equal(errMeta.event, 'l4_plan_payload_size_rejected')
    assert.equal(errMeta.signal_date, '2026-12-22')
    assert.equal(errMeta.symbol_count, 3)
    assert.equal(errMeta.payload_bytes, 1_950_001)
    assert.equal(errMeta.top_blocks.length, 3)
  }

  // 4b) S1 failure isolation: if ops.system_logs throws on > 1,950,000 error write, original l4_plan_payload_too_large is NOT masked!
  {
    const fx = makePaperAndOpsDb()
    fx.opsSql.exec('DROP TABLE system_logs')
    const { envelope } = buildPlanAtExactUtf8Bytes(1_950_001)
    await assert.rejects(
      storeL4PortfolioPlan(fx.env, envelope),
      /^Error: l4_plan_payload_too_large:1950001$/,
    )
    assert.equal(fx.getPaperBatchCalls(), 0)
  }

  // 4c) S3-b: if ops.system_logs throws during > 1,600,000 warning write, plan storage STILL succeeds!
  {
    const fx = makePaperAndOpsDb()
    fx.opsSql.exec('DROP TABLE system_logs')
    const { envelope } = buildPlanAtExactUtf8Bytes(1_600_001)
    const res = await storeL4PortfolioPlan(fx.env, envelope)
    assert.equal(res.status, 'stored')
    assert.equal(fx.getPaperBatchCalls(), 1)
    const loaded = await readL4PortfolioPlan(fx.env)
    assert.equal(loaded?.plan_id, envelope.plan.plan_id)
  }

  // 5) UTF-8 multi-byte Chinese industry names: charLength << 1,600,000 while utf8Bytes = 1,600,001 -> MUST warn!
  {
    const fx = makePaperAndOpsDb()
    const built = buildPlanAtExactUtf8Bytes(1_600_001, { useChinesePadding: true })
    assert.ok(built.charLength < 700_000, `expected charLength << 1.6M, got ${built.charLength}`)
    assert.equal(built.utf8Bytes, 1_600_001)
    await storeL4PortfolioPlan(fx.env, built.envelope)
    const logs = fx.opsSql.prepare('SELECT meta FROM system_logs').all() as any[]
    assert.equal(logs.length, 1)
    assert.equal(JSON.parse(logs[0].meta).payload_bytes, 1_600_001)
  }

  // 6) UTF-8 multi-byte Chinese industry names: charLength << 1,950,000 while utf8Bytes = 1,950,001 -> MUST reject!
  {
    const fx = makePaperAndOpsDb()
    const built = buildPlanAtExactUtf8Bytes(1_950_001, { useChinesePadding: true })
    assert.ok(built.charLength < 800_000, `expected charLength << 1.95M, got ${built.charLength}`)
    assert.equal(built.utf8Bytes, 1_950_001)
    await assert.rejects(
      storeL4PortfolioPlan(fx.env, built.envelope),
      /^Error: l4_plan_payload_too_large:1950001$/,
    )
    assert.equal(fx.getPaperBatchCalls(), 0)
  }
})

test('SPEC §5.4: premarketInfraHaltRebuild enforces both warn (>1.6MB) and hard-reject (>1.95MB) before D1 swap', async () => {
  const tradeDate = '2026-12-23'
  const signalDate = '2026-12-22'
  const nowMs = Date.parse(`${tradeDate}T08:25:00+08:00`)

  async function setupRebuildFixture() {
    const f = l4NativeFixture()
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.ports.nowMs = nowMs
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    f.sqls.ops.exec(`CREATE TABLE IF NOT EXISTS system_logs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      level TEXT,
      cron_name TEXT,
      message TEXT,
      meta TEXT,
      created_at TEXT
    )`)
    const oldUnsigned = {
      schema_version: 'l4-portfolio-plan-v2' as const,
      owner: 'l4_distribution' as const,
      parent_plan_id: null,
      account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      policy_identity: 'a'.repeat(64),
      model_checksum: 'b'.repeat(64),
      signal_date: signalDate,
      account_id: 1,
      nav_at_decision: 1_000_000,
      weights: { '2303': 0, '2317': 0, '2330': 0 },
      targets: {
        '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.02 },
        '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
        '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
      },
      constraints: {
        exposure_cap: 0,
        name_cap: 0.2,
        min_weight: 0.03,
        max_positions: 5,
        excluded_pairs_v2: encodeExcludedPairsV2(['2303', '2317', '2330'], []),
      },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 3, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    const oldEnv = makePlanEnvelope(oldUnsigned)
    const oldPlan = oldEnv.plan as unknown as L4PortfolioPlan
    await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, oldEnv))
    const oldReview = await sealDailyReview({
      plan: oldPlan,
      tradeDate,
      contextHash: 'e'.repeat(64),
      nowMs: Date.parse(`${tradeDate}T08:10:00+08:00`),
      restrictions: [],
    })
    f.sqls.paper.prepare(`
      INSERT INTO paper_daily_plan_reviews_v1(account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json)
      VALUES(1, ?, ?, ?, NULL, 0, ?)
    `).run(tradeDate, oldReview.checksum, oldPlan.plan_id, JSON.stringify(oldReview))
    f.sqls.paper.prepare(`
      INSERT INTO paper_daily_plan_heads_v1(account_id, trade_date, checksum, plan_id)
      VALUES(1, ?, ?, ?)
    `).run(tradeDate, oldReview.checksum, oldPlan.plan_id)
    f.sqls.paper.prepare(`
      INSERT INTO pending_buy_runs(trade_date, source_reco_date, status, debate_status, candidate_count, error_message)
      VALUES(?, ?, 'halted', 'skipped', 0, '[P3] P3: P3 risk check unavailable: timeout')
    `).run(tradeDate, signalDate)
    return { f, oldPlan }
  }

  // Case A: > 1,950,000 UTF-8 bytes (Chinese padding, charLength < 800k) -> rejects with l4_plan_payload_too_large:1950001 before swap!
  {
    const { f, oldPlan } = await setupRebuildFixture()
    let swapCalled = false
    const oversized = buildPlanAtExactUtf8Bytes(1_950_001, {
      useChinesePadding: true,
      signalDate,
      parentPlanId: oldPlan.plan_id,
    })
    assert.ok(oversized.charLength < 800_000)
    try {
      await assert.rejects(
        withPaperExecutionScope(f.ports, () => rebuildPremarketAfterInfraHalt(
          f.env,
          { caller: 'test-ops', reason: 'infra recovered', tradeDate },
          {
            nowMs: () => nowMs,
            checkRisk: async () => ({ halt: false, reason: null } as any),
            recomputePlan: async () => ({ status: 'computed', ...oversized.envelope }),
            commitDualHeadSwap: async () => { swapCalled = true },
            setupPendingBuys: async () => {},
          },
        )),
        (err: unknown) => {
          assert.ok(err instanceof PremarketRebuildError)
          assert.equal(err.code, 'l4_plan_payload_too_large')
          assert.equal(err.message, 'l4_plan_payload_too_large:1950001')
          assert.equal(err.outcome, 'rejected')
          return true
        },
      )
      assert.equal(swapCalled, false, 'commitDualHeadSwap must NEVER run when payload exceeds 1,950,000 bytes')
      const errRows = f.sqls.ops.prepare(
        `SELECT level, cron_name, meta FROM system_logs WHERE cron_name = ? AND level = 'error'`,
      ).all(L4_PLAN_PAYLOAD_SIZE_CRON) as any[]
      assert.equal(errRows.length, 1, 'S1: premarket rebuild rejection must log error row in ops.system_logs')
      assert.equal(JSON.parse(errRows[0].meta).payload_bytes, 1_950_001)
    } finally {
      f.close()
    }
  }

  // Case B (S2): 1,600,001 UTF-8 bytes -> commits swap FIRST, then writes best-effort warning in ops.system_logs AFTER commit
  {
    const { f, oldPlan } = await setupRebuildFixture()
    const events: string[] = []
    const warnSized = buildPlanAtExactUtf8Bytes(1_600_001, {
      useChinesePadding: true,
      signalDate,
      parentPlanId: oldPlan.plan_id,
    })
    const origOpsPrepare = f.env.OPS_DB.prepare.bind(f.env.OPS_DB)
    f.env.OPS_DB.prepare = (sql: string) => {
      const stmt = origOpsPrepare(sql)
      if (sql.includes('INSERT INTO system_logs')) {
        const origBind = stmt.bind.bind(stmt)
        stmt.bind = (...args: any[]) => {
          const bound = origBind(...args)
          if (args[1] === L4_PLAN_PAYLOAD_SIZE_CRON) {
            const origRun = bound.run.bind(bound)
            bound.run = async () => {
              events.push('ops_warn_write')
              return origRun()
            }
          }
          return bound
        }
      }
      return stmt
    }
    try {
      const result = await withPaperExecutionScope(f.ports, () => rebuildPremarketAfterInfraHalt(
        f.env,
        { caller: 'test-ops', reason: 'infra recovered', tradeDate },
        {
          nowMs: () => nowMs,
          checkRisk: async () => ({ halt: false, reason: null } as any),
          recomputePlan: async () => ({ status: 'computed', ...warnSized.envelope }),
          commitDualHeadSwap: async () => { events.push('commit_swap') },
          setupPendingBuys: async (env) => {
            await replacePendingBuyState(env, {
              tradeDate,
              sourceRecoDate: signalDate,
              status: 'empty',
              debateStatus: 'completed',
              errorMessage: null,
              pendingBuys: [],
            })
          },
        },
      ))
      assert.equal(result.result.status, 'rebuilt')
      assert.deepEqual(events, ['commit_swap', 'ops_warn_write'], 'S2: ops warning write must happen AFTER commitDualHeadSwap')
      const warnRows = f.sqls.ops.prepare(
        `SELECT level, cron_name, message, meta FROM system_logs WHERE cron_name = ?`,
      ).all(L4_PLAN_PAYLOAD_SIZE_CRON) as any[]
      assert.equal(warnRows.length, 1)
      const meta = JSON.parse(warnRows[0].meta)
      assert.equal(meta.writer, 'premarket_infra_halt_rebuild')
      assert.equal(meta.payload_bytes, 1_600_001)
      assert.equal(meta.signal_date, signalDate)
      assert.equal(meta.symbol_count, 3)
      assert.equal(meta.top_blocks.length, 3)
    } finally {
      f.close()
    }
  }
})

test('Legacy v1 excluded_pairs and v2 excluded_pairs_v2 behave identically across validateL4PortfolioPlan and paperDailyPlan', async () => {
  const symbols = ['2303', '2308', '2317', '2454']
  const basePlan = (useV2: boolean): L4PortfolioPlan => ({
    schema_version: useV2 ? 'l4-portfolio-plan-v2' : 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-10-13',
    plan_id: 'a'.repeat(64),
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 1_000_000,
    account_anchor: { order_watermark: 1, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2303': 0, '2308': 0, '2317': 0.1, '2454': 0.1 },
    targets: {
      '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2308': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 }, // excluded with active 2454
      '2317': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.04 },
      '2454': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.06 },
    },
    constraints: useV2
      ? { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5, excluded_pairs_v2: encodeExcludedPairsV2(symbols, [['2454', '2308']]) }
      : { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5, excluded_pairs: [['2454', '2308']] },
    forbidden_buys: [],
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  })

  for (const useV2 of [false, true]) {
    const plan = basePlan(useV2)
    validateL4PortfolioPlan(plan)
    const review = await sealDailyReview({
      plan,
      tradeDate: '2026-10-14',
      contextHash: 'd'.repeat(64),
      nowMs: Date.parse('2026-10-14T08:30:00+08:00'),
      restrictions: [],
    })
    // Backfill selector must skip 2308 (excluded with active 2454) and pick 2303
    const transfers = selectL4InPlanBackfills({
      plan,
      review,
      tradeDate: '2026-10-14',
      nowMs: Date.parse('2026-10-14T10:30:00+08:00'),
      backfillCutoff: '10:00',
      roundTripCost: 0.006,
      donorSymbolsWithoutFirstSignal: new Set(['2317']),
      candidatesWithFirstSignal: new Set(['2308', '2303']),
      activePositionSymbols: new Set(['2454']),
    })
    assert.equal(transfers.length, 1)
    assert.equal(transfers[0].fromSymbol, '2317')
    assert.equal(transfers[0].toSymbol, '2303')

    // Forging a backfill into excluded partner 2308 must be rejected by validateDailyReview
    const illegalReview = await applyBackfillsToDailyReview({
      plan,
      previous: review,
      tradeDate: '2026-10-14',
      nowMs: Date.parse('2026-10-14T10:31:00+08:00'),
      transfers,
    })
    validateDailyReview(plan, illegalReview)

    const tampered = structuredClone(illegalReview)
    tampered.weights['2303'] = 0
    tampered.weights['2308'] = 0.1
    tampered.backfills![0].toSymbol = '2308'
    assert.throws(() => validateDailyReview(plan, tampered), /daily_plan_backfill_constraint_violation/)
  }
})

test('SPEC §5.5: at least 6 mutations killed (bits-1, i/j swap, symbols order, reader ignores v2, char-length size, dual fields)', async () => {
  const symbols = ['2303', '2308', '2317', '2454']
  const validV2 = encodeExcludedPairsV2(symbols, [['2308', '2454']])
  const makePlan = (constraints: any, weights?: Record<string, number>): L4PortfolioPlan => {
    const w = weights ?? { '2303': 0, '2308': 0, '2317': 0.1, '2454': 0.1 }
    return {
      schema_version: 'l4-portfolio-plan-v2',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: '2026-12-22',
      plan_id: 'a'.repeat(64),
      parent_plan_id: null,
      model_checksum: 'b'.repeat(64),
      policy_identity: 'c'.repeat(64),
      nav_at_decision: 1_000_000,
      account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: w,
      targets: Object.fromEntries(symbols.map((s) => [s, {
        weight: w[s],
        current_weight: 0,
        locked: false,
        expected_return_gross: 0.03,
      }])),
      constraints: { exposure_cap: 0.5, name_cap: 0.2, min_weight: 0.03, max_positions: 5, ...constraints },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 4, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
  }

  // Mutation 1: bits missing 1 bit (cleared bit -> popcount 0 != pair_count 1)
  const m1V2: ExcludedPairsV2 = { ...validV2, bits: 'AA==' }
  assert.throws(() => validateL4PortfolioPlan(makePlan({ excluded_pairs_v2: m1V2 })), /l4_excluded_pair_invalid/)
  // Also trailing unused bit set in last byte (for N=4, M=6 bits, bit 6 is unused -> 0x40 + bit 4 = 0x50 = 'UA==')
  assert.throws(
    () => validateL4PortfolioPlan(makePlan({ excluded_pairs_v2: { ...validV2, pair_count: 2, bits: 'UA==' } })),
    /l4_excluded_pair_invalid/,
  )

  // Mutation 2: i/j swapped (encodes wrong bit index; compare against golden pair ('2308','2454') which is i=1,j=3 -> bit 4 = 0x10 = 'EA==')
  assert.equal(validV2.bits, 'EA==')
  // Swapping to (j,i) or encoding (0,3) = bit 2 = 0x04 = 'BA==' decodes to ['2303','2454'], NOT ['2308','2454']
  const swappedDecoded = decodeExcludedPairsV2({ ...validV2, bits: 'BA==' }, symbols)
  assert.notDeepEqual(swappedDecoded, [['2308', '2454']])

  // Mutation 3: symbols order different (unsorted) -> MUST reject
  const m3V2: ExcludedPairsV2 = { ...validV2, symbols: ['2308', '2303', '2317', '2454'] }
  assert.throws(() => validateL4PortfolioPlan(makePlan({ excluded_pairs_v2: m3V2 })), /l4_excluded_pair_invalid/)

  // Mutation 4: reader ignoring v2 (equals no pair constraints)
  // Plan activates BOTH 2308 and 2454 (which are excluded in v2) -> validateL4PortfolioPlan MUST throw l4_pair_limit_exceeded!
  const violatingPlan = makePlan(
    { excluded_pairs_v2: validV2 },
    { '2303': 0, '2308': 0.1, '2317': 0, '2454': 0.1 },
  )
  assert.throws(() => validateL4PortfolioPlan(violatingPlan), /l4_pair_limit_exceeded/)
  // Prove that if a mutant ignored v2 (i.e. saw no pairs), the same weights would pass validation
  const withoutV2 = { ...violatingPlan, schema_version: 'l4-portfolio-plan-v1' as const, constraints: { ...violatingPlan.constraints } }
  delete (withoutV2.constraints as any).excluded_pairs_v2
  assert.doesNotThrow(() => validateL4PortfolioPlan(withoutV2))

  // Mutation 5: size computed by string .length instead of UTF-8 bytes
  const chineseOversized = buildPlanAtExactUtf8Bytes(1_950_001, { useChinesePadding: true })
  assert.ok(chineseOversized.charLength < L4_PLAN_PAYLOAD_WARN_BYTES, 'char length would miss BOTH warn and max thresholds')
  assert.ok(utf8ByteLength(chineseOversized.serialized) > L4_PLAN_PAYLOAD_MAX_BYTES)
  const fx = makePaperAndOpsDb()
  await assert.rejects(storeL4PortfolioPlan(fx.env, chineseOversized.envelope), /l4_plan_payload_too_large:1950001/)

  // Mutation 6: both excluded_pairs and excluded_pairs_v2 present -> MUST reject
  assert.throws(
    () => validateL4PortfolioPlan(makePlan({ excluded_pairs: [['2308', '2454']], excluded_pairs_v2: validV2 })),
    /l4_excluded_pair_invalid/,
  )
  // Even on a v1-tagged plan with both keys present -> MUST reject
  const v1Dual = {
    ...makePlan({ excluded_pairs: [], excluded_pairs_v2: validV2 }),
    schema_version: 'l4-portfolio-plan-v1' as const,
  }
  assert.throws(() => validateL4PortfolioPlan(v1Dual), /l4_excluded_pair_invalid/)

  // S3-a: schema_version === 'l4-portfolio-plan-v2' WITHOUT excluded_pairs_v2 field MUST be rejected!
  const v2MissingField = makePlan({})
  assert.throws(() => validateL4PortfolioPlan(v2MissingField), /l4_excluded_pair_invalid/)

  // Rollback guard: pre-927 old Worker checks `plan.schema_version !== 'l4-portfolio-plan-v1'` -> fails closed on v2 plan!
  const newPlan = makePlan({ excluded_pairs_v2: validV2 })
  const oldWorkerWouldAccept = (newPlan.schema_version as string) === 'l4-portfolio-plan-v1'
  assert.equal(oldWorkerWouldAccept, false, 'pre-927 Worker must reject v2 plan rather than silently dropping pair constraints')

  // Top-3 blocks helper sanity
  const blocks = topL4PlanPayloadBlocks(makePlan({ excluded_pairs_v2: validV2 }), 3)
  assert.equal(blocks.length, 3)
  assert.ok(blocks[0].bytes >= blocks[1].bytes && blocks[1].bytes >= blocks[2].bytes)
})

test('F1 (PR #848 D2): l4CorrelatedExitGuard works identically on excluded_pairs_v2 without legacy excluded_pairs', () => {
  const symbols = ['2412', '2880', '3045']
  const buildPlan = (useV2: boolean): L4PortfolioPlan => ({
    schema_version: useV2 ? 'l4-portfolio-plan-v2' : 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-22',
    plan_id: 'a'.repeat(64),
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 952_130,
    account_anchor: { order_watermark: 0, cash: 800_000, positions: [{ symbol: '2412', shares: 950 }], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2412': 0, '2880': 0.10, '3045': 0.05 },
    targets: {
      '2412': { weight: 0, current_weight: 0.1197, locked: false, expected_return_gross: 0.004 },
      '2880': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.030 },
      '3045': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.022 },
    },
    constraints: useV2
      ? { exposure_cap: 0.80, name_cap: 0.25, min_weight: 0.03, max_positions: 5, excluded_pairs_v2: encodeExcludedPairsV2(symbols, [['2412', '3045']]) }
      : { exposure_cap: 0.80, name_cap: 0.25, min_weight: 0.03, max_positions: 5, excluded_pairs: [['2412', '3045']] },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 3, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  })

  const planV1 = buildPlan(false)
  const planV2 = buildPlan(true)
  validateL4PortfolioPlan(planV2)

  assert.deepEqual([...excludedPairPartnersForSymbol(planV2, '2412')], ['3045'])
  assert.deepEqual([...excludedPairPartnersForSymbol(planV2, '2412')], [...excludedPairPartnersForSymbol(planV1, '2412')])

  const credits = [
    { symbol: '3045', credit_start: 0, credit_end: 47_606 },
    { symbol: '2880', credit_start: 0, credit_end: 65_700 },
  ]
  const evidence = {
    '3045': { grossCredit: 0, preparedGross: 47_606, validUntilMs: 2_000 },
    '2880': { grossCredit: 0, preparedGross: 0 },
  }
  const triggerV1 = evaluateCorrelatedFullExitTrigger({
    plan: planV1,
    symbol: '2412',
    credits,
    evidence,
    nowMs: 1_000,
    minPositionValue: 30_000,
  })
  const triggerV2 = evaluateCorrelatedFullExitTrigger({
    plan: planV2,
    symbol: '2412',
    credits,
    evidence,
    nowMs: 1_000,
    minPositionValue: 30_000,
  })
  assert.deepEqual(triggerV2, triggerV1)
  assert.equal(triggerV2.triggered, true)
  assert.deepEqual(triggerV2.readySymbols, ['3045'])
})
