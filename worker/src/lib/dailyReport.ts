import type { Bindings } from '../types'
import { sendReportToChannels, type DiscordEmbed } from './notify'
import { formatPendingBuyBriefing } from './pendingBuyBriefingSummary'
import { buildPendingBuyStateSummary } from './pendingBuyStateSummary'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { premarketPublicationDisplayMeta } from './premarketEventChain'
import {
  readScoreV2Snapshot,
  serializeScoreV2Snapshot,
  type ScoreV2SnapshotSummary,
  type ScoreV2StorageRow,
} from './scoreV2Taxonomy'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId } from './paperExecutionScope'

function twDateToday(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

function fmtPct(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(Number(value))) return 'N/A'
  const pct = (Number(value) * 100).toFixed(1)
  return Number(value) >= 0 ? `+${pct}%` : `${pct}%`
}

function fmtNumber(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(Number(value))) return 'N/A'
  return Number(value).toFixed(digits)
}

function safeParseJSON(value: string | null | undefined): any {
  if (!value) return null
  try {
    return JSON.parse(value)
  } catch {
    return null
  }
}

function hasScoreEvidence(row: Record<string, unknown>): boolean {
  return Boolean(row.score_components)
}

export function recommendationReportScoreV2(row: ScoreV2StorageRow): ScoreV2SnapshotSummary | null {
  if (!hasScoreEvidence(row as Record<string, unknown>)) return null
  const snapshot = readScoreV2Snapshot(row)
  return snapshot ? serializeScoreV2Snapshot(snapshot) : null
}

export function recommendationReportScore(row: ScoreV2StorageRow): number | null {
  return recommendationReportScoreV2(row)?.finalScore ?? null
}

function riskColor(level: string): number {
  const normalized = level.toLowerCase()
  if (['green', 'low'].includes(normalized)) return 0x2ecc71
  if (['yellow', 'medium'].includes(normalized)) return 0xf1c40f
  if (['orange', 'high'].includes(normalized)) return 0xe67e22
  if (['red', 'extreme'].includes(normalized)) return 0xe74c3c
  return 0x95a5a6
}

function riskLabel(level: string): string {
  const normalized = level.toLowerCase()
  if (['green', 'low'].includes(normalized)) return '低風險'
  if (['yellow', 'medium'].includes(normalized)) return '中性'
  if (['orange', 'high'].includes(normalized)) return '偏高風險'
  if (['red', 'extreme'].includes(normalized)) return '高風險'
  return level || '未知'
}

function directionLabel(direction: string | undefined): string {
  if (direction === 'up') return '看多'
  if (direction === 'down') return '看空'
  return '中性'
}

export interface PaperReportPerformance {
  total_value: number
  /** Fractions, as fmtPct expects. */
  cumulative_return: number | null
  daily_return: number | null
  max_drawdown: number | null
  sharpe_30d: number | null
  trade_count: number
}

function finiteOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

/** paper_daily_snapshots stores pnl_pct (percent of initial cash) and max_drawdown_to_date (fraction); the day
 *  return comes from the previous snapshot and the order count from paper_orders, whose created_at is UTC, so the
 *  TW business date is [date-1 16:00, date 16:00) UTC. Null when the date has no snapshot. */
export async function loadPaperReportPerformance(
  db: D1Database,
  reportDate: string,
  accountId: number,
): Promise<PaperReportPerformance | null> {
  const { results } = await db.prepare(`
    SELECT date, total_value, pnl_pct, max_drawdown_to_date, sharpe_30d
      FROM paper_daily_snapshots
     WHERE account_id=? AND date<=?
     ORDER BY date DESC
     LIMIT 2
  `).bind(accountId, reportDate).all<Record<string, unknown>>()
  const [current, previous] = results ?? []
  if (!current || current.date !== reportDate) return null
  const totalValue = finiteOrNull(current.total_value)
  if (totalValue == null) throw new Error(`paper_daily_snapshots.total_value missing for ${reportDate}`)
  const previousValue = finiteOrNull(previous?.total_value)
  const pnlPct = finiteOrNull(current.pnl_pct)
  const orders = await db.prepare(`
    SELECT COUNT(*) AS cnt
      FROM paper_orders
     WHERE account_id=?
       AND created_at >= datetime(?, '-8 hours')
       AND created_at < datetime(?, '+16 hours')
  `).bind(accountId, reportDate, reportDate).first<{ cnt: number }>()
  return {
    total_value: totalValue,
    cumulative_return: pnlPct == null ? null : pnlPct / 100,
    daily_return: previousValue != null && previousValue > 0 ? totalValue / previousValue - 1 : null,
    max_drawdown: finiteOrNull(current.max_drawdown_to_date),
    sharpe_30d: finiteOrNull(current.sharpe_30d),
    trade_count: Number(orders?.cnt ?? 0),
  }
}

/** reportDate: the business date being closed; the post-close post-verify of D runs on D+1. */
export async function generateDailyReport(env: Bindings, reportDate = twDateToday()): Promise<string> {
  const learningDb = databaseForDataDomain(env, 'learning')
  const coreDb = databaseForDataDomain(env, 'core')
  const attachStockIdentity = async (rows: any[]): Promise<any[]> => {
    const ids = [...new Set(rows.map((row) => Number(row.stock_id)).filter((id) => Number.isSafeInteger(id) && id > 0))]
    if (!ids.length) return rows
    const placeholders = ids.map(() => '?').join(',')
    const stocks = await coreDb.prepare(
      `SELECT id, symbol, name FROM stocks WHERE id IN (${placeholders})`,
    ).bind(...ids).all<{ id: number; symbol: string; name: string }>()
    const byId = new Map((stocks.results ?? []).map((stock) => [Number(stock.id), stock]))
    return rows.map((row) => ({ ...row, ...(byId.get(Number(row.stock_id)) ?? {}) }))
  }
  const embeds: DiscordEmbed[] = []

  const risk = await coreDb.prepare(
    'SELECT risk_level, risk_score, risk_summary FROM market_risk WHERE date=?',
  ).bind(reportDate).first<any>().catch(() => null)
    ?? await coreDb.prepare(
      'SELECT risk_level, risk_score, risk_summary FROM market_risk WHERE date<=? ORDER BY date DESC LIMIT 1',
    ).bind(reportDate).first<any>()

  // The KV copy lives 24h, so a report for D written on D+1 may only find the D1 row.
  const us = await env.KV.get(`us:leading:${reportDate}`, 'json') as any
    ?? await databaseForDataDomain(env, 'market').prepare(
      'SELECT sox_return, gspc_return, vix_close, dxy_return, sentiment FROM us_market_signals WHERE date=?',
    ).bind(reportDate).first<any>().catch(() => null)
  const level = String(risk?.risk_level ?? 'medium')
  const usLine = us
    ? `SOX ${fmtPct(us.sox_return)} | S&P ${fmtPct(us.gspc_return)} | VIX ${fmtNumber(us.vix_close)} | DXY ${fmtPct(us.dxy_return)} | ${us.sentiment ?? 'N/A'}`
    : '尚未取得美股領先訊號'

  embeds.push({
    title: `StockVision 每日報告 ${reportDate}`,
    color: riskColor(level),
    fields: [
      { name: '市場風險', value: `${riskLabel(level)} (${risk?.risk_score ?? '?'}/100)`, inline: true },
      { name: '風險摘要', value: risk?.risk_summary ?? '尚無摘要', inline: false },
      { name: '美股/匯率背景', value: usLine, inline: false },
    ],
    timestamp: new Date().toISOString(),
  })

  const { results: signalCounts } = await learningDb.prepare(`
    SELECT trade_signal, COUNT(*) AS cnt, ROUND(AVG(direction_accuracy), 3) AS avg_conf
      FROM predictions
     WHERE model_name='ensemble'
       AND prediction_date=?
     GROUP BY trade_signal
  `).bind(reportDate).all<any>()

  const buyCount = signalCounts?.find((row: any) => row.trade_signal === 'buy')
  const holdCount = signalCounts?.find((row: any) => row.trade_signal === 'hold')
  const sellCount = signalCounts?.find((row: any) => row.trade_signal === 'sell')
  const totalStocks = (signalCounts ?? []).reduce((sum: number, row: any) => sum + Number(row.cnt ?? 0), 0)

  embeds.push({
    title: 'ML 訊號總覽',
    color: 0x3498db,
    description: `${totalStocks} 檔完成 ensemble 判斷，採 10 formal alpha slots + state-space overlays 治理。`,
    fields: [
      { name: 'BUY', value: `${buyCount?.cnt ?? 0} 檔 | 平均信心 ${fmtPct(buyCount?.avg_conf)}`, inline: true },
      { name: 'HOLD', value: `${holdCount?.cnt ?? 0} 檔`, inline: true },
      { name: 'SELL', value: `${sellCount?.cnt ?? 0} 檔 | 平均信心 ${fmtPct(sellCount?.avg_conf)}`, inline: true },
    ],
  })

  const { results: buyPredictions } = await learningDb.prepare(`
    SELECT stock_id, direction_accuracy AS confidence,
           entry_price, stop_loss, target1, target2, forecast_data
      FROM predictions
     WHERE model_name='ensemble'
       AND prediction_date=?
       AND trade_signal='buy'
     ORDER BY direction_accuracy DESC
     LIMIT 15
  `).bind(reportDate).all<any>()
  const buyStocks = await attachStockIdentity(buyPredictions ?? [])

  for (const stock of buyStocks ?? []) {
    const forecast = safeParseJSON(stock.forecast_data)
    const models = Array.isArray(forecast?.models) ? forecast.models : []
    const voteText = models.length
      ? models.map((model: any) => {
        const confidence = model.confidence != null ? fmtPct(model.confidence) : 'N/A'
        const weight = model.weight != null ? ` | weight=${fmtNumber(model.weight, 2)}` : ''
        return `${directionLabel(model.direction)} ${model.model ?? 'unknown'} | 信心 ${confidence}${weight}`
      }).join('\n')
      : '未提供模型投票明細'
    const metaLine = [
      forecast?.meta_learner_used ? 'Meta learner enabled' : '',
      forecast?.arf_correction ? `ARF: ${forecast.arf_correction}` : '',
    ].filter(Boolean).join(' | ') || 'Ensemble score'

    embeds.push({
      title: `BUY 候選 ${stock.symbol} ${stock.name}`,
      color: 0x2ecc71,
      fields: [
        { name: 'Ensemble', value: `${forecast?.signal ?? 'BUY'} | 信心 ${fmtPct(stock.confidence)}\n${metaLine}`, inline: false },
        { name: '價格計畫', value: `入場 ${stock.entry_price ?? 'N/A'}\n停損 ${stock.stop_loss ?? 'N/A'}\nT1 ${stock.target1 ?? 'N/A'} / T2 ${stock.target2 ?? 'N/A'}`, inline: true },
        { name: '模型投票', value: voteText.slice(0, 1000), inline: true },
      ],
    })
  }

  const { results: sellPredictions } = await learningDb.prepare(`
    SELECT stock_id, direction_accuracy AS confidence, forecast_data
      FROM predictions
     WHERE model_name='ensemble'
       AND prediction_date=?
       AND trade_signal='sell'
     ORDER BY direction_accuracy DESC
     LIMIT 10
  `).bind(reportDate).all<any>()
  const sellStocks = await attachStockIdentity(sellPredictions ?? [])

  if (sellStocks?.length) {
    const sellText = sellStocks.map((stock: any) => {
      const models = safeParseJSON(stock.forecast_data)?.models ?? []
      const downCount = Array.isArray(models) ? models.filter((model: any) => model.direction === 'down').length : 0
      return `${stock.symbol} ${stock.name} | 信心 ${fmtPct(stock.confidence)} | ${downCount}/${models.length ?? 0} 看空`
    }).join('\n')
    embeds.push({ title: 'SELL / 風險提醒', color: 0xe74c3c, description: sellText })
  }

  const { results: recs } = await databaseForDataDomain(env, 'core').prepare(`
    SELECT symbol, name, sector, signal, confidence, reason,
           score_components
      FROM daily_recommendations
     WHERE date=? AND has_buy_signal=1
     ORDER BY CASE WHEN json_valid(score_components) THEN
       COALESCE(
         CAST(json_extract(score_components, '$.finalScore') AS REAL),
         CAST(json_extract(score_components, '$.total') AS REAL),
         0
       ) ELSE 0 END DESC
  `).bind(reportDate).all<any>()

  if (recs?.length) {
    const recText = recs.slice(0, 15).map((row: any, index: number) => {
      const reason = String(row.reason ?? '').slice(0, 120) || '尚無理由'
      const scoreV2 = recommendationReportScoreV2(row)
      const scoreSource = scoreV2 ? 'Score V2' : 'Score V2 missing'
      return `${index + 1}. ${row.symbol} ${row.name} (${row.sector ?? '未分類'}) | ${scoreSource} ${fmtNumber(scoreV2?.finalScore)} | 信心 ${fmtPct(row.confidence)}\n${reason}`
    }).join('\n\n')
    embeds.push({ title: '每日推薦摘要', color: 0xf39c12, description: recText })
  }

  let snapshot: PaperReportPerformance | null = null
  let snapshotError: string | null = null
  try {
    snapshot = await loadPaperReportPerformance(paperDomainDatabase(env), reportDate, paperAccountId())
    if (!snapshot) console.warn(`[DailyReport] paper_daily_snapshots has no row for ${reportDate}`)
  } catch (error) {
    snapshotError = String(error).slice(0, 200)
    console.error(`[DailyReport] Paper performance read failed for ${reportDate}: ${snapshotError}`)
  }

  if (snapshot) {
    embeds.push({
      title: 'Paper Trading 績效',
      color: Number(snapshot.cumulative_return ?? 0) >= 0 ? 0x27ae60 : 0xc0392b,
      fields: [
        { name: '總資產', value: `NT$${Math.round(snapshot.total_value).toLocaleString()}`, inline: true },
        { name: '累積報酬', value: fmtPct(snapshot.cumulative_return), inline: true },
        { name: '日報酬', value: fmtPct(snapshot.daily_return), inline: true },
        { name: '最大回撤', value: snapshot.max_drawdown != null ? `${(snapshot.max_drawdown * 100).toFixed(1)}%` : 'N/A', inline: true },
        { name: 'Sharpe(30d)', value: fmtNumber(snapshot.sharpe_30d, 2), inline: true },
        { name: '交易次數', value: `${snapshot.trade_count}`, inline: true },
      ],
    })
  } else {
    embeds.push({
      title: 'Paper Trading 績效',
      color: 0x95a5a6,
      description: snapshotError ? `讀取失敗：${snapshotError}` : `${reportDate} 尚無 Paper snapshot`,
    })
  }

  const pendingSnapshot = await loadPendingBuySnapshot(env, reportDate, { allowFallbackRecent: false })
  // An unpublished run (no finalized daily plan by 08:45) reports as a failed flow, not ready.
  const pendingState = buildPendingBuyStateSummary(pendingSnapshot.pendingBuys,
    await premarketPublicationDisplayMeta(env, reportDate, pendingSnapshot.meta))
  embeds.push({
    title: 'Pending Buy State',
    color: pendingState.state === 'ready_to_execute' ? 0x2ecc71 : pendingState.state === 'closed' ? 0x95a5a6 : 0xf1c40f,
    description: formatPendingBuyBriefing(pendingSnapshot.pendingBuys, pendingState),
    fields: [
      { name: 'Active / Total', value: `${pendingState.active_count}/${pendingState.total_count}`, inline: true },
      { name: 'Debate', value: JSON.stringify(pendingState.debate_counts), inline: true },
      { name: 'Execution', value: JSON.stringify(pendingState.execution_counts), inline: true },
    ],
  })

  const coreWatchlistRows = await databaseForDataDomain(env, 'core').prepare(`
    SELECT symbol, name
      FROM stocks
     WHERE in_current_watchlist = 1
     ORDER BY symbol
  `).all<{ symbol: string; name: string }>().catch(() => ({ results: [] as Array<{ symbol: string; name: string }> }))
  const taggedSymbols = new Set<string>()
  const watchlistSymbols = (coreWatchlistRows.results ?? []).map((row) => row.symbol)
  for (let offset = 0; offset < watchlistSymbols.length; offset += 400) {
    const chunk = watchlistSymbols.slice(offset, offset + 400)
    const marks = chunk.map(() => '?').join(',')
    const { results } = await databaseForDataDomain(env, 'market').prepare(`
      SELECT DISTINCT symbol
        FROM finlab_taxonomy_tags
       WHERE symbol IN (${marks})
         AND tag_type='industry'
         AND source='finlab.security_categories'
    `).bind(...chunk).all<{ symbol: string }>().catch(() => ({ results: [] as Array<{ symbol: string }> }))
    for (const row of results ?? []) taggedSymbols.add(row.symbol)
  }
  const untaggedStocks = (coreWatchlistRows.results ?? [])
    .filter((row) => !taggedSymbols.has(row.symbol))
    .slice(0, 20)

  if (untaggedStocks?.length) {
    const list = untaggedStocks.map((stock: any) => `${stock.symbol} ${stock.name}`).join('\n')
    embeds.push({
      title: `分類待補 ${untaggedStocks.length} 檔`,
      color: 0xe67e22,
      description: `這些候選股尚未有 FinLab 正式產業分類，會影響族群與多樣性解釋：\n${list}`,
    })
  }

  const { results: themeFlows } = await databaseForDataDomain(env, 'market').prepare(`
    SELECT sector, total_net, stock_count, quadrant, rs_ratio, rs_momentum
      FROM sector_flow
     WHERE date=? AND classification='industry_theme'
     ORDER BY total_net DESC
  `).bind(reportDate).all<any>().catch(() => ({ results: [] as any[] }))

  embeds.push({
    description: '_StockVision ML Pipeline | 10 formal alpha slots | state-space overlays | governed feature set_',
    color: 0x95a5a6,
    footer: { text: `StockVision v12 | ${totalStocks} stocks | ${reportDate}` },
  })

  try {
    await databaseForDataDomain(env, 'core').prepare(`
      INSERT INTO stock_analysis_reports
        (date, report_type, market_summary, ml_overview, buy_details, sell_alerts, recommendations, performance, theme_flow)
      VALUES (?, 'daily', ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(date, report_type) DO UPDATE SET
        market_summary=excluded.market_summary,
        ml_overview=excluded.ml_overview,
        buy_details=excluded.buy_details,
        sell_alerts=excluded.sell_alerts,
        recommendations=excluded.recommendations,
        performance=excluded.performance,
        theme_flow=excluded.theme_flow,
        created_at=datetime('now')
    `).bind(
      reportDate,
      JSON.stringify({
        risk_level: level,
        risk_score: risk?.risk_score,
        risk_summary: risk?.risk_summary,
        us_context: us ? { sox: us.sox_return, sp500: us.gspc_return, vix: us.vix_close, sentiment: us.sentiment } : null,
      }),
      JSON.stringify({
        total: totalStocks,
        buy_count: buyCount?.cnt ?? 0,
        hold_count: holdCount?.cnt ?? 0,
        sell_count: sellCount?.cnt ?? 0,
        buy_avg_conf: buyCount?.avg_conf,
        sell_avg_conf: sellCount?.avg_conf,
      }),
      JSON.stringify((buyStocks ?? []).map((stock: any) => ({
        symbol: stock.symbol,
        name: stock.name,
        confidence: stock.confidence,
        entry: stock.entry_price,
        stop: stock.stop_loss,
        target1: stock.target1,
        target2: stock.target2,
      }))),
      JSON.stringify((sellStocks ?? []).map((stock: any) => {
        const models = safeParseJSON(stock.forecast_data)?.models ?? []
        return {
          symbol: stock.symbol,
          name: stock.name,
          confidence: stock.confidence,
          down_count: Array.isArray(models) ? models.filter((model: any) => model.direction === 'down').length : 0,
          total_models: Array.isArray(models) ? models.length : 0,
        }
      })),
      JSON.stringify((recs ?? []).map((row: any) => {
        const scoreV2 = recommendationReportScoreV2(row)
        return {
          symbol: row.symbol,
          name: row.name,
          sector: row.sector,
          score: scoreV2?.finalScore ?? null,
          score_v2: scoreV2,
          confidence: row.confidence,
          reason: row.reason,
        }
      })),
      snapshot ? JSON.stringify({
        total_value: snapshot.total_value,
        cumulative_return: snapshot.cumulative_return,
        daily_return: snapshot.daily_return,
        max_drawdown: snapshot.max_drawdown,
        sharpe_30d: snapshot.sharpe_30d,
        trade_count: snapshot.trade_count,
      }) : null,
      JSON.stringify((themeFlows ?? []).slice(0, 20).map((flow: any) => ({
        sector: flow.sector,
        total_net: flow.total_net,
        stock_count: flow.stock_count,
        quadrant: flow.quadrant,
        rs_ratio: flow.rs_ratio,
        rs_momentum: flow.rs_momentum,
      }))),
    ).run()
    console.log(`[DailyReport] Persisted to D1 for ${reportDate}`)
  } catch (error) {
    console.warn(`[DailyReport] D1 persist failed: ${error}`)
  }

  const channel = await sendReportToChannels(env as any, embeds, `StockVision 每日報告 ${reportDate}`)
  return `daily report sent via ${channel}: ${buyStocks?.length ?? 0} BUY / ${sellStocks?.length ?? 0} SELL`
}
