import { twToday } from './dateUtils'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { riskPacketChecksum,canonicalRiskJson } from './riskPacketCodec'
import { buildMarketRegimeFactorPacket,upsertMarketRegimeFactorPacket,validFactorPacketPolicy } from './marketRegimeFactorPacket'
import { readMarketRegimeStateForDate,readMarketRegimeStateHistory } from './marketRegimeState'
import { getRiskConfig,riskConfigUnavailable,riskScoringPolicy } from './riskConfig'
import { marketRiskLevelPolicy,storedRiskV2FromQuality } from './marketRiskStressV2'
import { storedRiskV2Drift } from './marketRiskStressV2Drift'
import { resolveTwTradingSession } from './schedulerPolicy'
export const MARKET_RISK_LATEST_CACHE_KEYS = [
  'market:risk:latest',
  'market:risk:latest:v4-context',
  'market:risk:latest:v19-finlab-risk-detail',
  'market:risk:latest:v20-finlab-risk-detail-oi-delta',
  'market:risk:latest:v21-runtime-level',
]

async function clearMarketRiskLatestCaches(env: Bindings): Promise<void> {
  await Promise.allSettled(MARKET_RISK_LATEST_CACHE_KEYS.map((key) => env.KV.delete(key)))
}

async function storedRiskV2Statement(db:D1Database,quality:any,qualityChecksum:string,portfolio:Parameters<typeof storedRiskV2FromQuality>[1]){
  const stress=storedRiskV2FromQuality(quality,portfolio)
  if(!stress)throw new Error('market_risk_stress_v2_inputs_invalid')
  return db.prepare(`INSERT OR REPLACE INTO market_risk_stress_v2
    (date,schema_version,status,score,calibrated_score,level,quality_checksum,json,checksum,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)`).bind(
    stress.date,stress.schema_version,stress.status,stress.score,stress.calibrated_score,stress.level,qualityChecksum,
    canonicalRiskJson(stress),await riskPacketChecksum(stress),new Date().toISOString())
}

async function findEarliestQualifiedMarketRiskDate(coreDb: D1Database): Promise<string | null> {
  const { results } = await coreDb.prepare(`
    SELECT date, schema_version, status, known_score, upper_score, json, checksum
      FROM market_risk_quality_v1
     WHERE schema_version = 'market-risk-quality-v1'
       AND status IN ('complete', 'bounded')
       AND known_score = upper_score
       AND known_score BETWEEN 0 AND 100
     ORDER BY date ASC
  `).all<{
    date: string
    schema_version: string
    status: string
    known_score: number
    upper_score: number
    json: string
    checksum: string
  }>()
  for (const row of results ?? []) {
    try {
      const decoded = JSON.parse(row.json ?? 'null')
      if (
        decoded?.schema_version === 'market-risk-quality-v1'
        && decoded?.date === row.date
        && (decoded?.status === 'complete' || decoded?.status === 'bounded')
        && decoded?.status === row.status
        && decoded?.known_score === row.known_score
        && decoded?.upper_score === row.upper_score
        && Array.isArray(decoded?.critical_missing)
        && decoded.critical_missing.length === 0
        && await riskPacketChecksum(decoded) === row.checksum
      ) {
        return row.date
      }
    } catch {
      continue
    }
  }
  return null
}

async function alertHolidayCalendarUnavailable(env: Bindings, twDate: string, reason: string): Promise<void> {
  const dedupKey = `cron:alert:market-risk-holiday-calendar:${twDate}`
  let alreadyAlerted = false
  try {
    alreadyAlerted = Boolean(await env.KV.get(dedupKey))
    if (!alreadyAlerted) {
      await env.KV.put(dedupKey, '1', { expirationTtl: 86400 })
    }
  } catch {
    // KV itself may be down; do not suppress the alert.
  }
  if (alreadyAlerted) return
  try {
    const { sendOperatorAlertBestEffort } = await import('./operatorAlert')
    await sendOperatorAlertBestEffort(
      env,
      'market-risk-materialization',
      `Holiday calendar unavailable for ${twDate} (${reason}); continuing market_risk write with existing behavior.`,
    )
  } catch {
    // Alerting must never block market_risk materialization.
  }
}

export async function recomputeDailyMarketRisk(env:Bindings,twDate:string) {
  const parsed=new Date(twDate+'T00:00:00Z')
  if(!/^\d{4}-\d{2}-\d{2}$/.test(twDate)||!Number.isFinite(parsed.getTime())||parsed.toISOString().slice(0,10)!==twDate||twDate>twToday())throw new Error('market_risk_date_invalid')
  // Non-trading days (weekends, TWSE holidays, ad-hoc closures) never write market_risk; if the holiday
  // calendar cannot be read, preserve current write behavior and warn/alert the operator.
  let holidayCalendarUnavailableReason: string | null = null
  try {
    const session = await resolveTwTradingSession(env.KV, twDate, env)
    if (!session.trading) {
      console.log(`[ML V2] Skipping market_risk materialization for non-trading date=${twDate} reason=${session.reason}`)
      return {
        date: twDate,
        skipped: true as const,
        written: false as const,
        skip_reason: session.reason,
        owner: 'market-risk-quality-v1' as const,
        quality_status: 'skipped' as const,
        known_score: null,
        upper_score: null,
        quality_checksum: null,
        model_training: false as const,
        prediction_pipeline_started: false as const,
        risk_config_unavailable: false as const,
      }
    }
    if (session.holidaySchedule === 'unavailable') {
      holidayCalendarUnavailableReason = `twse_holiday_schedule_unavailable:${twDate.slice(0, 4)}`
    }
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error)
    holidayCalendarUnavailableReason = `trading_session_lookup_failed:${detail.slice(0, 160)}`
  }
  const marketDb=databaseForDataDomain(env,'market'),coreDb=databaseForDataDomain(env,'core')
  // Guard against extending qualified market_risk_quality_v1 history earlier (which changes HMM v2 history length).
  const earliestQualifiedDate = await findEarliestQualifiedMarketRiskDate(coreDb)
  if (earliestQualifiedDate && twDate < earliestQualifiedDate) {
    throw new Error(
      `market_risk_pre_qualified_history_forbidden:refusing to recompute ${twDate} earlier than earliest qualified market_risk_quality_v1 date ${earliestQualifiedDate} to preserve HMM v2 history length`,
    )
  }
  if (holidayCalendarUnavailableReason) {
    console.warn(`[ML V2] Holiday calendar unavailable for ${twDate} (${holidayCalendarUnavailableReason}); proceeding with market_risk materialization`)
    await alertHolidayCalendarUnavailable(env, twDate, holidayCalendarUnavailableReason)
  }
  const riskConfig=await getRiskConfig(env.KV)
  // A missing / unreadable trading:risk_config never writes v2. The KV-independent v1 row + receipt and a packet
  // flagged as built on built-in defaults are still written (what main wrote), so HMM still runs and the runtime
  // keeps de-risking existing positions; new risk is blocked there. The result carries risk_config_unavailable
  // (regime-compute summary, admin recompute 503); the nightly kv-config-drift task fails during the outage.
  const configUnavailable=riskConfigUnavailable(riskConfig)
  const portfolio=riskScoringPolicy(riskConfig.portfolio)
  const levelPolicy=marketRiskLevelPolicy(portfolio)
  if(!levelPolicy)throw new Error('market_risk_level_policy_invalid')
  // Checked before any write, so an invalid packet policy cannot leave market_risk written without its packet.
  if(!validFactorPacketPolicy(portfolio.factorPacketPolicy))throw new Error('factor_packet_policy_invalid')
  const { calcMarketRisk } = await import('./marketRisk')
  const shouldRecomputeRisk = twDate === twToday()
  const existingRisk = shouldRecomputeRisk
    ? null
    : await databaseForDataDomain(env, 'core').prepare('SELECT * FROM market_risk WHERE date=? LIMIT 1').bind(twDate).first<any>()
  const existingQuality=await databaseForDataDomain(env,'core').prepare('SELECT * FROM market_risk_quality_v1 WHERE date=?').bind(twDate).first<any>()
  let qualityValid=false,preservedQuality:any=null
  try{
    const decoded=JSON.parse(existingQuality?.json??'null')
    qualityValid=existingQuality?.schema_version==='market-risk-quality-v1'&&existingQuality.status==='complete'
      &&decoded?.schema_version===existingQuality.schema_version&&decoded?.date===twDate&&decoded?.status==='complete'
      &&decoded.known_score===existingRisk?.risk_score&&decoded.upper_score===existingRisk?.risk_score
      &&Array.isArray(decoded.missing)&&decoded.missing.length===0&&Array.isArray(decoded.critical_missing)&&decoded.critical_missing.length===0
      &&await riskPacketChecksum(decoded)===existingQuality.checksum
    if(qualityValid)preservedQuality=decoded
  }catch{ /* invalid old receipts are recomputed, never preserved or imputed */ }
  const existingRiskComplete = qualityValid && existingRisk
    && existingRisk.twii_close != null
    && existingRisk.twii_ma20 != null
    && existingRisk.twii_bias != null
    && existingRisk.twii_vol20 != null
  if (!shouldRecomputeRisk && existingRiskComplete) {
    console.log(`[ML V2] Market risk preserved for backfill date=${twDate}; skip current-market overwrite`)
    const regimeState = await readMarketRegimeStateHistory(marketDb,twDate).catch(()=>null) ?? await readMarketRegimeStateForDate(env.KV,twDate).catch(()=>null)
    const packet = await buildMarketRegimeFactorPacket(marketDb, existingRisk, regimeState, levelPolicy.factorPacket, portfolio.factorPacketPolicy)
    if(configUnavailable)packet.lineage={...packet.lineage,risk_config:'unavailable_builtin_defaults'}
    // Build v2 before touching the packet, so a receipt v2 cannot score leaves both untouched.
    const stressStatement=configUnavailable ? null : await storedRiskV2Statement(coreDb,preservedQuality,existingQuality.checksum,portfolio)
    await upsertMarketRegimeFactorPacket(marketDb, packet)
    await stressStatement?.run()
    await clearMarketRiskLatestCaches(env)
    console.log(`[ML V2] Market regime factor packet refreshed from preserved row: ${packet.level} (${packet.score}/100) date=${packet.date}`)
  } else {
    const risk = await calcMarketRisk(
      marketDb,
      env.ML_CONTROLLER_URL,
      env.ML_CONTROLLER_SECRET,
      twDate,
      levelPolicy.storedV1,
    )
    const riskStatement=databaseForDataDomain(env, 'core').prepare(`
      INSERT OR REPLACE INTO market_risk
        (date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias,
         foreign_consecutive_sell, foreign_net_5d, margin_ratio,
         limit_down_count, limit_down_pct, risk_score, risk_level, risk_summary,
         adl_value, adl_trend, bull_alignment_count, bull_alignment_pct)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    `).bind(
      risk.date,
      risk.vix,
      risk.vixLevel,
      risk.twiiClose,
      risk.twiiVol20,
      risk.twiiMa20,
      risk.twiiBias,
      risk.foreignConsecutiveSell,
      risk.foreignNet5d,
      risk.marginRatio,
      risk.limitDownCount,
      risk.limitDownPct,
      risk.riskScore,
      risk.riskLevel,
      risk.riskSummary,
      risk.adlValue,risk.adlTrend,risk.bullAlignmentCount,risk.bullAlignmentPct,
    )
    const qualityJson=canonicalRiskJson(risk.quality),qualityChecksum=await riskPacketChecksum(risk.quality)
    const qualityStatement=databaseForDataDomain(env,'core').prepare(`INSERT OR REPLACE INTO market_risk_quality_v1
      (date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES (?,?,?,?,?,?,?,?)`).bind(
      risk.date,risk.quality.schema_version,risk.quality.status,risk.quality.known_score,risk.quality.upper_score,
      qualityJson,qualityChecksum,new Date().toISOString())
    // v2 is derived from the same receipt and lands atomically with it; v1 risk_score is unchanged.
    const stressStatement=configUnavailable ? null : await storedRiskV2Statement(coreDb,JSON.parse(qualityJson),qualityChecksum,portfolio)
    await databaseForDataDomain(env,'core').batch(stressStatement ? [riskStatement,qualityStatement,stressStatement] : [riskStatement,qualityStatement])
    await marketDb.prepare('UPDATE market_breadth SET bull_alignment_pct=? WHERE date=?').bind(risk.bullAlignmentPct,risk.date).run()
    const regimeState = await readMarketRegimeStateHistory(marketDb,twDate).catch(()=>null) ?? await readMarketRegimeStateForDate(env.KV,twDate).catch(()=>null)
    const packet = await buildMarketRegimeFactorPacket(marketDb, {
      date: risk.date,
      vix: risk.vix,
      vix_level: risk.vixLevel,
      twii_close: risk.twiiClose,
      twii_vol20: risk.twiiVol20,
      twii_ma20: risk.twiiMa20,
      twii_bias: risk.twiiBias,
      foreign_consecutive_sell: risk.foreignConsecutiveSell,
      foreign_net_5d: risk.foreignNet5d,
      margin_ratio: risk.marginRatio,
      limit_down_count: risk.limitDownCount,
      limit_down_pct: risk.limitDownPct,
      risk_score: risk.riskScore,
      risk_level: risk.riskLevel,
      risk_summary: risk.riskSummary,
      adl_value:risk.adlValue,adl_trend:risk.adlTrend,bull_alignment_count:risk.bullAlignmentCount,bull_alignment_pct:risk.bullAlignmentPct,
    }, regimeState, levelPolicy.factorPacket, portfolio.factorPacketPolicy)
    if(configUnavailable)packet.lineage={...packet.lineage,risk_config:'unavailable_builtin_defaults'}
    await upsertMarketRegimeFactorPacket(marketDb, packet)
    await clearMarketRiskLatestCaches(env)
    console.log(`[ML V2] Market risk: ${packet.level} (${packet.score}/100) date=${risk.date}`)
  }
  const readback=await databaseForDataDomain(env,'core').prepare('SELECT r.risk_score,q.* FROM market_risk r JOIN market_risk_quality_v1 q ON r.date=q.date WHERE r.date=?').bind(twDate).first<any>()
  if(!readback||readback.date!==twDate||readback.risk_score!==readback.upper_score||await riskPacketChecksum(JSON.parse(readback.json))!==readback.checksum)throw new Error('market_risk_quality_readback_failed')
  const result={date:twDate,skipped:false as const,written:true as const,owner:'market-risk-quality-v1' as const,quality_status:readback.status,
    known_score:readback.known_score,upper_score:readback.upper_score,quality_checksum:readback.checksum,
    model_training:false as const,prediction_pipeline_started:false as const,
    ...(holidayCalendarUnavailableReason ? {holiday_calendar_unavailable:true as const} : {})}
  // No v2 under an unavailable config: after KV is back, rerun this date to write v2 and an unflagged packet.
  if(configUnavailable)return {...result,risk_config_unavailable:true as const}
  const stress=await coreDb.prepare('SELECT * FROM market_risk_stress_v2 WHERE date=?').bind(twDate).first<any>()
  if(!stress||stress.quality_checksum!==readback.checksum||await riskPacketChecksum(JSON.parse(stress.json))!==stress.checksum)throw new Error('market_risk_stress_v2_readback_failed')
  // Written under the current KV: it must recompute exactly from the receipt and echo the current policy.
  const drift=await storedRiskV2Drift(stress,readback,riskConfig.portfolio)
  if(!drift.ok||drift.policyChanged)throw new Error('market_risk_stress_v2_drift '+JSON.stringify(drift))
  return {...result,risk_config_unavailable:false as const}
}

/**
 * Nightly drift check of stored v2 rows (read-only). Each row must equal a recompute of its quality receipt under
 * the KV policy echoed in it. A receipt written after the first v2 row (same batch since go-live) without its v2
 * row is also a drift; receipts written before v2 existed are skipped. Rows whose echoed policy differs from the
 * current KV are reported (expected after a KV change), not failed.
 */
export async function runStoredRiskV2DriftCheck(coreDb:D1Database,portfolio:Parameters<typeof storedRiskV2Drift>[2],sinceDate:string){
  if(portfolio.configUnavailable===true)throw new Error('risk_config_unavailable')
  if(!/^\d{4}-\d{2}-\d{2}$/.test(sinceDate))throw new Error('stored_risk_v2_drift_since_invalid')
  // SEARCH market_risk_quality_v1 by PK range, then SEARCH market_risk_stress_v2 by PK.
  const {results}=await coreDb.prepare(`SELECT q.date AS q_date,q.json AS q_json,q.checksum AS q_checksum,q.updated_at AS q_updated_at,s.*
    FROM market_risk_quality_v1 q LEFT JOIN market_risk_stress_v2 s ON s.date=q.date WHERE q.date>=? ORDER BY q.date`).bind(sinceDate).all<any>()
  const rows=results??[]
  const stored=rows.filter(row=>row.date!=null).map(row=>String(row.updated_at)).sort()
  const liveSince=stored[0]??null
  if(liveSince==null&&rows.length){
    // No v2 row in the window although receipts exist: only fine if v2 never went live (table empty).
    const latest=await coreDb.prepare('SELECT MAX(date) AS date FROM market_risk_stress_v2').first<any>()
    if(latest?.date!=null){
      const summary=`stored_risk_v2_drift since=${sinceDate} checked=0 failed=1 v2_rows_stopped latest=${latest.date}`
      return {ok:false,summary,failures:[{date:String(rows.at(-1).q_date),mismatches:['v2_rows_stopped']}],policyChanged:[] as string[]}
    }
  }
  const failures:Array<{date:string;mismatches:string[]}>=[],policyChanged:string[]=[]
  let checked=0,skipped=0
  for(const row of rows){
    if(row.date==null&&(liveSince==null||String(row.q_updated_at)<liveSince)){skipped+=1;continue}
    checked+=1
    const drift=row.date==null
      ?{ok:false,mismatches:['row_missing'],policyChanged:false}
      :await storedRiskV2Drift(row,{date:row.q_date,json:row.q_json,checksum:row.q_checksum},portfolio)
    if(!drift.ok)failures.push({date:row.q_date,mismatches:drift.mismatches})
    if(drift.policyChanged)policyChanged.push(row.q_date)
  }
  const summary=`stored_risk_v2_drift since=${sinceDate} checked=${checked} skipped_pre_v2=${skipped} failed=${failures.length} policy_changed=${policyChanged.length}`
  return {ok:failures.length===0,summary,failures,policyChanged}
}

// PG-native SQL constants (Card #955 P2 Phase 1 — not wired into live execution)

export const MARKET_RISK_STRESS_V2_UPSERT_PG_SQL =
  'INSERT INTO core.market_risk_stress_v2 ' +
  '(date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ' +
  'ON CONFLICT (date) DO UPDATE SET ' +
  'schema_version = EXCLUDED.schema_version, ' +
  'status = EXCLUDED.status, ' +
  'score = EXCLUDED.score, ' +
  'calibrated_score = EXCLUDED.calibrated_score, ' +
  'level = EXCLUDED.level, ' +
  'quality_checksum = EXCLUDED.quality_checksum, ' +
  'json = EXCLUDED.json, ' +
  'checksum = EXCLUDED.checksum, ' +
  'updated_at = EXCLUDED.updated_at'

export const MARKET_RISK_BY_DATE_PG_SQL =
  'SELECT id, date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias, ' +
  'foreign_consecutive_sell, foreign_net_5d, margin_ratio, limit_down_count, limit_down_pct, ' +
  'risk_score, risk_level, risk_summary, adl_value, adl_trend, margin_maintenance_rate, ' +
  'bull_alignment_count, bull_alignment_pct, calculated_at ' +
  'FROM core.market_risk WHERE date = $1 LIMIT 1'

export const MARKET_RISK_QUALITY_BY_DATE_PG_SQL =
  'SELECT date, schema_version, status, known_score, upper_score, json, checksum, updated_at ' +
  'FROM core.market_risk_quality_v1 WHERE date = $1'

export const MARKET_RISK_UPSERT_PG_SQL =
  'INSERT INTO core.market_risk ' +
  '(date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias, ' +
  'foreign_consecutive_sell, foreign_net_5d, margin_ratio, ' +
  'limit_down_count, limit_down_pct, risk_score, risk_level, risk_summary, ' +
  'adl_value, adl_trend, bull_alignment_count, bull_alignment_pct) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19) ' +
  'ON CONFLICT (date) DO UPDATE SET ' +
  'vix = EXCLUDED.vix, vix_level = EXCLUDED.vix_level, twii_close = EXCLUDED.twii_close, ' +
  'twii_vol20 = EXCLUDED.twii_vol20, twii_ma20 = EXCLUDED.twii_ma20, twii_bias = EXCLUDED.twii_bias, ' +
  'foreign_consecutive_sell = EXCLUDED.foreign_consecutive_sell, foreign_net_5d = EXCLUDED.foreign_net_5d, ' +
  'margin_ratio = EXCLUDED.margin_ratio, limit_down_count = EXCLUDED.limit_down_count, ' +
  'limit_down_pct = EXCLUDED.limit_down_pct, risk_score = EXCLUDED.risk_score, ' +
  'risk_level = EXCLUDED.risk_level, risk_summary = EXCLUDED.risk_summary, ' +
  'adl_value = EXCLUDED.adl_value, adl_trend = EXCLUDED.adl_trend, ' +
  'bull_alignment_count = EXCLUDED.bull_alignment_count, bull_alignment_pct = EXCLUDED.bull_alignment_pct, ' +
  'margin_maintenance_rate = NULL, ' +
  "calculated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const MARKET_RISK_QUALITY_UPSERT_PG_SQL =
  'INSERT INTO core.market_risk_quality_v1 ' +
  '(date, schema_version, status, known_score, upper_score, json, checksum, updated_at) ' +
  'VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ' +
  'ON CONFLICT (date) DO UPDATE SET ' +
  'schema_version = EXCLUDED.schema_version, ' +
  'status = EXCLUDED.status, ' +
  'known_score = EXCLUDED.known_score, ' +
  'upper_score = EXCLUDED.upper_score, ' +
  'json = EXCLUDED.json, ' +
  'checksum = EXCLUDED.checksum, ' +
  'updated_at = EXCLUDED.updated_at'

export const MARKET_BREADTH_UPDATE_BULL_ALIGNMENT_PG_SQL =
  'UPDATE market.market_breadth SET bull_alignment_pct = $1 WHERE date = $2'

export const MARKET_RISK_QUALITY_READBACK_PG_SQL =
  'SELECT r.risk_score, q.date, q.schema_version, q.status, q.known_score, q.upper_score, ' +
  'q.json, q.checksum, q.updated_at ' +
  'FROM core.market_risk r JOIN core.market_risk_quality_v1 q ON r.date = q.date WHERE r.date = $1'

export const MARKET_RISK_STRESS_V2_BY_DATE_PG_SQL =
  'SELECT date, schema_version, status, score, calibrated_score, level, quality_checksum, ' +
  'json, checksum, updated_at ' +
  'FROM core.market_risk_stress_v2 WHERE date = $1'

export const MARKET_RISK_DRIFT_CHECK_ROWS_PG_SQL =
  'SELECT q.date AS q_date, q.json AS q_json, q.checksum AS q_checksum, q.updated_at AS q_updated_at, ' +
  's.date, s.schema_version, s.status, s.score, s.calibrated_score, s.level, ' +
  's.quality_checksum, s.json, s.checksum, s.updated_at ' +
  'FROM core.market_risk_quality_v1 q LEFT JOIN core.market_risk_stress_v2 s ON s.date = q.date ' +
  'WHERE q.date >= $1 ORDER BY q.date ASC'

export const MARKET_RISK_QUALIFIED_ROWS_PG_SQL =
  'SELECT date, schema_version, status, known_score, upper_score, json, checksum ' +
  'FROM core.market_risk_quality_v1 ' +
  "WHERE schema_version = 'market-risk-quality-v1' AND status IN ('complete', 'bounded') " +
  'AND known_score = upper_score AND known_score BETWEEN 0 AND 100 ORDER BY date ASC'

export const MARKET_RISK_STRESS_V2_LATEST_DATE_PG_SQL =
  'SELECT MAX(date) AS date FROM core.market_risk_stress_v2'
