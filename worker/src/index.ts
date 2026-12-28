import { Hono } from 'hono'
import { cors } from 'hono/cors'
import type { Bindings, Variables, UpdateQueueMsg } from './types'
import {
  runDailyUpdate as runDailyUpdateWorkflow,
  runMarketCloseRefresh,
  processUpdateBatch,
} from './lib/updateOrchestrator'
import {
  indicatorQueueRetryDelaySeconds,
  recordIndicatorQueueMessageFailure,
} from './lib/indicatorQueueRecovery'
import { runMorningWarmup } from './lib/localMaintenance'
import {
  runDailyRecommendation,
  runMarketScreener,
} from './lib/pipelineOrchestrator'
import { runMLAndRiskV2 } from './lib/mlPipelineTrigger'
import { runScreenerV2 } from './lib/screenerJobTrigger'
import { runDailySnapshot, runPaperAutoTrade } from './lib/paperWorkerTasks'
import { runEODExit } from './lib/paperExitTasks'
import { handleScheduledCron } from './lib/cronOrchestrator'
import { withOpsRuntimeScope } from './lib/opsRuntimeScope'
import { withWorkerLearningMirror } from './lib/learningMirrorRecorder'
import { isPipelineStageLeaseBusy } from './lib/pipelineStageLease'
import {
  runWeeklyAudit as runWeeklyAuditWorkflow,
  runWeeklyOptunaResearch as runWeeklyOptunaResearchWorkflow,
  runWeeklyModelRegistryCheck as runWeeklyModelRegistryCheckWorkflow,
  runWeeklyBacktest as runWeeklyBacktestWorkflow,
  runWeeklyMonteCarlo as runWeeklyMonteCarloWorkflow,
  runWeeklyPBO as runWeeklyPboWorkflow,
  runWeeklyModelArtifactCandidateValidation as runWeeklyModelArtifactCandidateValidationWorkflow,
  runWeeklyModelArtifactValidation as runWeeklyModelArtifactValidationWorkflow,
  runWeeklyAlphaQuality as runWeeklyAlphaQualityWorkflow,
  runMonthlyOptunaResearch as runMonthlyOptunaResearchWorkflow,
  runL4AlphaEvRefresh as runL4AlphaEvRefreshWorkflow,
  runAllocatorEvFusionRefresh as runAllocatorEvFusionRefreshWorkflow,
  runOpbArmPriorRefresh as runOpbArmPriorRefreshWorkflow,
  runAllocatorEvFeatureSnapshotBackfill as runAllocatorEvFeatureSnapshotBackfillWorkflow,
  runOptunaQueueProcessor as runOptunaQueueProcessorWorkflow,
} from './lib/controllerWorkflows'
import { auth } from './routes/auth'
import { adminReadRoutes } from './routes/adminReadRoutes'
import { dashboardReadRoutes } from './routes/dashboardReadRoutes'
import { scheduleReadRoutes } from './routes/scheduleReadRoutes'
import { adminSimulationRoutes } from './routes/adminSimulationRoutes'
import { adminControlRoutes } from './routes/adminControlRoutes'
import { adminParityRoutes } from './routes/adminParityRoutes'
import { adminWriteRoutes } from './routes/adminWriteRoutes'
import { adminConfigCoreRoutes } from './routes/adminConfigCoreRoutes'
import { adminConfigWorkflowRoutes } from './routes/adminConfigWorkflowRoutes'
import { adminConfigLifecycleRoutes } from './routes/adminConfigLifecycleRoutes'
import { researchValidationRoutes } from './routes/researchValidationRoutes'
import { adminOptunaRoutes } from './routes/adminOptunaRoutes'
import { finlabExecutionLoopRoutes } from './routes/finlabExecutionLoopRoutes'
import { buildAdminTriggerTaskMap } from './lib/adminTriggerTaskMap'
import { createAdminTriggerRoutes } from './routes/adminTriggerRoutes'
import { buildWorkerHealthResponse } from './lib/workerHealth'
import { stocks } from './routes/stocks'
import { market, llm, watchlist, alerts, news, ml, notifications, system, recommendations, chat } from './routes/other'
import { paper } from './routes/paper'
import { runIntradayCheck } from './lib/paperEntryTasks'
import { setupMorningPendingBuys } from './lib/pendingBuyOrchestrator'
import { workerErrorResponse } from './lib/workerErrorResponse'
import {
  checkWriteFreeze,
  WRITE_FREEZE_KV_KEY,
  writeFreezeMiddleware,
} from './lib/writeFreeze'

export const app = new Hono<{ Bindings: Bindings; Variables: Variables }>()
app.onError(workerErrorResponse)
const adminTriggerRoutes = createAdminTriggerRoutes({
  buildTaskMap: (c: any, schedulerContext) => buildAdminTriggerTaskMap(c, {
    runMarketScreener: (runDate?: string) => runMarketScreener(c.env, runDate),
    runScreenerV2: (runDate?: string, options?: { chainRunId?: string }) => runScreenerV2(c.env, runDate, options),
    runDailyUpdate: (force?: boolean, runDate?: string) => runDailyUpdateWorkflow(c.env, force, runDate),
    runMarketCloseRefresh: (force?: boolean, runDate?: string) => runMarketCloseRefresh(c.env, force, runDate),
    runMLAndRiskV2: (runDate?: string) => runMLAndRiskV2(c.env, runDate),
    runDailyRecommendation: (runDate?: string) => runDailyRecommendation(c.env, runDate),
    runPaperAutoTrade: () => runPaperAutoTrade(c.env),
    setupMorningPendingBuys: () => setupMorningPendingBuys(c.env),
    runIntradayCheck: () => runIntradayCheck(c.env),
    runEODExit: () => runEODExit(c.env),
    runDailySnapshot: (runDate?: string) => runDailySnapshot(c.env, { date: runDate }),
    runMorningWarmup: () => runMorningWarmup(c.env),
    runWeeklyAudit: () => runWeeklyAuditWorkflow(c.env),
    runWeeklyBacktest: (runDate?: string) => runWeeklyBacktestWorkflow(c.env, runDate),
    runWeeklyMonteCarlo: (runDate?: string) => runWeeklyMonteCarloWorkflow(c.env, runDate),
    runWeeklyPBO: (runDate?: string) => runWeeklyPboWorkflow(c.env, runDate),
    runWeeklyModelArtifactCandidateValidation: () => runWeeklyModelArtifactCandidateValidationWorkflow(c.env),
    runWeeklyModelArtifactValidation: () => runWeeklyModelArtifactValidationWorkflow(c.env),
    runWeeklyAlphaQuality: () => runWeeklyAlphaQualityWorkflow(c.env),
    runWeeklyModelRegistryCheck: () => runWeeklyModelRegistryCheckWorkflow(c.env),
    runWeeklyOptunaResearch: (runDate, context) => runWeeklyOptunaResearchWorkflow(c.env, runDate, context),
    runMonthlyOptunaResearch: (runDate, context) => runMonthlyOptunaResearchWorkflow(c.env, runDate, context),
    runL4AlphaEvRefresh: (runDate?: string, cadence?: 'weekly' | 'monthly') => runL4AlphaEvRefreshWorkflow(c.env, runDate, cadence),
    runAllocatorEvFusionRefresh: (runDate?: string, cadence?: 'weekly' | 'monthly') => runAllocatorEvFusionRefreshWorkflow(c.env, runDate, cadence),
    runOpbArmPriorRefresh: (
      runDate: string,
      expectedReturnOwner: 'auto' | 'allocator_ev_fusion',
    ) => runOpbArmPriorRefreshWorkflow(c.env, runDate, expectedReturnOwner),
    runAllocatorEvFeatureSnapshotBackfill: (params) => runAllocatorEvFeatureSnapshotBackfillWorkflow(c.env, params),
    runOptunaQueueProcessor: () => runOptunaQueueProcessorWorkflow(c.env),
  }, schedulerContext),
})

// P3 資安：Security headers（防 XSS + clickjacking + MIME sniffing）
app.use('/api/*', async (c, next) => {
  await next()
  c.header('X-Content-Type-Options', 'nosniff')
  c.header('X-Frame-Options', 'DENY')
  c.header('X-XSS-Protection', '1; mode=block')
  c.header('Strict-Transport-Security', 'max-age=31536000; includeSubDomains')
})

app.use('/api/*', cors({
  origin: (origin, c) => {
    // server-to-server（Cron、Queue）：無 Origin header，直接放行
    if (origin === undefined || origin === '') return ''
    // 'null' origin = sandboxed iframe 攻擊，明確拒絕
    if (origin === 'null') return null
    // 精確比對：避免 evil-stockvision.pages.dev 繞過；PAGES_ORIGIN 空白時不加入白名單
    const pagesOrigin = (c.env.PAGES_ORIGIN ?? '').trim()
    const allowed = new Set([
      ...(pagesOrigin ? [pagesOrigin] : []),
      'http://localhost:5173',
      'http://localhost:4173',
      'http://localhost:3000',
    ])
    return allowed.has(origin) ? origin : null
  },
  allowHeaders: ['Content-Type', 'Authorization', 'Idempotency-Key'],
  exposeHeaders: ['X-Write-Freeze', 'X-Maintenance-Mode'],
  allowMethods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
  credentials: true,
  // Every API call is cross-origin with Authorization, so each needs a preflight. Without
  // Max-Age, browsers re-preflight almost every request (Chromium caps the value at 7200 s).
  maxAge: 3600,
}))

// ─── Security Headers ──────────────────────────────────────────────────────
app.use('*', async (c, next) => {
  await next()
  c.res.headers.set('X-Content-Type-Options', 'nosniff')
  c.res.headers.set('X-Frame-Options', 'DENY')
  c.res.headers.set('Referrer-Policy', 'strict-origin-when-cross-origin')
  c.res.headers.set('Permissions-Policy', 'camera=(), microphone=(), geolocation=()')
  // CSP：API 回應不渲染 HTML，但前端靜態頁面由 Pages 負責
  if (c.req.path.startsWith('/api/')) {
    c.res.headers.set('Content-Security-Policy', "default-src 'none'")
  }
})

// Card #1019 (SPEC §8.2 #1–#3): Global write-freeze gate for all non-allowlisted mutating HTTP routes.
app.use('*', writeFreezeMiddleware())

app.route('/api/auth',      auth)
app.route('/api/stocks',    stocks)
app.route('/api/market',    market)
app.route('/api/llm',       llm)
app.route('/api/watchlist', watchlist)
app.route('/api/alerts',    alerts)
app.route('/api/news',      news)
app.route('/api/ml',        ml)
app.route('/api/notifications', notifications)
app.route('/api/system',        system)
app.route('/api/recommendations', recommendations)
app.route('/api/chat',            chat)
app.route('/api/paper',           paper)
app.route('/',                    adminReadRoutes)
app.route('/',                    dashboardReadRoutes)
app.route('/',                    scheduleReadRoutes)
app.route('/',                    adminSimulationRoutes)
app.route('/',                    adminControlRoutes)
app.route('/',                    adminParityRoutes)
app.route('/',                    adminWriteRoutes)
app.route('/',                    adminConfigCoreRoutes)
app.route('/',                    adminConfigWorkflowRoutes)
app.route('/',                    adminConfigLifecycleRoutes)
app.route('/',                    researchValidationRoutes)
app.route('/',                    adminOptunaRoutes)
app.route('/',                    finlabExecutionLoopRoutes)
app.route('/',                    adminTriggerRoutes)
app.get('/api/health', async (c) => c.json(await buildWorkerHealthResponse(c.env)))
// Every entrypoint runs inside the observability request scope (env + scheduler ticket), so helpers
// called without env (logSchedulerRunResult) still alert and record chain stage state.
export default {
  fetch: (...args: Parameters<typeof app.fetch>) =>
    withWorkerLearningMirror(
      args[1] as Bindings,
      args[2] as Pick<ExecutionContext, 'waitUntil'> | undefined,
      (effectiveEnv) =>
        withOpsRuntimeScope(effectiveEnv, () => app.fetch(args[0], effectiveEnv, args[2])),
    ),

  async scheduled(event: ScheduledEvent, env: Bindings, ctx: ExecutionContext) {
    if ((env as any).ENABLE_CLOUDFLARE_CRON !== '1') {
      console.warn(`[Cron] Cloudflare scheduled trigger ignored (${event.cron}); GCP Scheduler is the production owner.`)
      return
    }
    await withWorkerLearningMirror(env, ctx, (effectiveEnv) =>
      withOpsRuntimeScope(effectiveEnv, async () => {
        const freeze = await checkWriteFreeze(effectiveEnv, { waitUntil: (promise) => ctx.waitUntil(promise) })
        if (freeze.frozen) {
          console.warn(JSON.stringify({
            event: 'write_freeze_scheduled_skipped',
            key: WRITE_FREEZE_KV_KEY,
            cron: event.cron,
            checked_at_utc: freeze.checkedAtUtc,
          }))
          return
        }
        return handleScheduledCron(event, effectiveEnv, ctx)
      }),
    )
  },

  async queue(
    batch: MessageBatch<UpdateQueueMsg>,
    env: Bindings,
    ctx: ExecutionContext,
  ): Promise<void> {
    await withWorkerLearningMirror(env, ctx, async (effectiveEnv) => {
      const freeze = await checkWriteFreeze(effectiveEnv, { waitUntil: (promise) => ctx.waitUntil(promise) })
      if (freeze.frozen) {
        console.warn(JSON.stringify({
          event: 'write_freeze_queue_deferred',
          key: WRITE_FREEZE_KV_KEY,
          batch_size: batch.messages.length,
          delay_seconds: 3600,
          // SPEC §8.5: never drop/ack messages during write_freeze; defer with 3,600s retry delay.
          messages: batch.messages.map((m) => ({ id: m.id, attempts: m.attempts, body: m.body })),
          checked_at_utc: freeze.checkedAtUtc,
        }))
        for (const msg of batch.messages) {
          msg.retry({ delaySeconds: 3600 })
        }
        return
      }
      // One scope per message: a ticket bound while handling one message never leaks into the next.
      for (const msg of batch.messages) {
        await withOpsRuntimeScope(effectiveEnv, async () => {
          try {
            console.log('[Queue] Delivery received', JSON.stringify({
              messageId: msg.id, type: msg.body?.type, date: msg.body?.triggerTime,
              runId: msg.body?.runId, attempts: msg.attempts,
            }))
            if (msg.body.type === 'data_domain_shadow_backfill' && msg.body.dataDomain === 'ops') {
              console.warn('[Queue] OPS shadow backfill moved to HTTP-isolated scheduler; acknowledging legacy message')
              msg.ack()
              return
            }
            await processUpdateBatch(msg.body, effectiveEnv, {
              runMarketScreener,
              runMarketScreenerAsync: runScreenerV2,
              runMLAndRiskV2,
            })
            console.log('[Queue] Delivery completed', msg.id)
            msg.ack()
          } catch (e) {
            const attempts = Math.max(1, Number(msg.attempts ?? 1))
            if (isPipelineStageLeaseBusy(e)) {
              // Another owner's live stage lease: redeliver after it instead of acknowledging the message away.
              console.warn(`[Queue] ${e.message} (attempt=${attempts})`)
              msg.retry({ delaySeconds: e.delaySeconds })
              return
            }
            console.error(`[Queue] Message failed, will retry (attempt=${attempts}):`, e)
            if (msg.body.type === 'update_batch') {
              await recordIndicatorQueueMessageFailure(effectiveEnv, msg.body, e, attempts).catch((logError) => {
                console.error('[Queue] Indicator failure receipt write failed:', logError)
              })
              const shardIndex = Number.isFinite(msg.body.shardIndex) ? Number(msg.body.shardIndex) : 0
              msg.retry({ delaySeconds: indicatorQueueRetryDelaySeconds(attempts, shardIndex) })
            } else if (msg.body.type === 'active8_callback_settlement') {
              const { recordActive8CallbackSettlementFailure } = await import('./lib/active8CallbackSettlement')
              await recordActive8CallbackSettlementFailure(effectiveEnv, msg.body, e, attempts).catch((alertError) => {
                console.error('[Queue] Active-8 settlement failure alert failed:', alertError)
              })
              msg.retry()
            } else {
              msg.retry()
            }
          }
        })
      }
    })
  },
}
