import type { EvidenceArtifactReader, EvidenceArtifactWriter } from './lib/evidenceArtifactContract'
import type { HyperdriveBinding } from './lib/pgD1Adapter'

export type R2Bucket = any

export type Bindings = {
  CF_VERSION_METADATA?: {
    id: string
    tag?: string
    timestamp: string
  }
  /** Frozen legacy stockvision-db. Optional: runtime code reaches it only through lib/legacyDatabase.ts. */
  DB?: D1Database
  CORE_DB?: D1Database
  MARKET_DB?: D1Database
  LEARNING_DB?: D1Database
  OPS_DB?: D1Database
  EXECUTION_DB?: D1Database
  PAPER_DB?: D1Database
  RESEARCH_DB?: D1Database
  /** Cloudflare Hyperdrive PostgreSQL binding (Card #988 W1). Optional: D1 mode runs unchanged when absent. */
  HYPERDRIVE?: HyperdriveBinding
  /** Deploy-time cutover marker (SPEC §2.7 / §8.3 #2): when "true", PG routing is read from KV and fails closed if HYPERDRIVE is missing. */
  DB_ROUTING_STRICT?: string
  /** Deploy-time KV-outage fallback routing JSON (Card #1030): all 7 domains mapped to valid modes; used ONLY on KV read failure. */
  DB_ROUTING_KV_FALLBACK?: string
  MULTI_D1_STRICT?: string
  MULTI_D1_ACTIVE_DOMAINS?: string
  /** Where the multi-D1 cutover control plane lives: 'legacy' (DB, default) or 'ops' (OPS_DB). */
  DATA_DOMAIN_CONTROL_PLANE?: string
  /** Observability P2 rollback switch: "0" stops every ops_chain_stage_state write (default on). */
  OPS_CHAIN_STAGE_STATE_WRITES?: string
  KV: KVNamespace
  ARTIFACTS?: R2Bucket
  EVIDENCE_ARTIFACT_WRITER?: EvidenceArtifactWriter
  EVIDENCE_ARTIFACT_READER?: EvidenceArtifactReader
  JWT_SECRET: string
  GOOGLE_CLIENT_ID: string
  GOOGLE_CLIENT_SECRET: string
  FINMIND_TOKEN: string
  ML_SERVICE_URL: string
  UPDATE_QUEUE: Queue<UpdateQueueMsg>
  NEWS_QUEUE: Queue<UpdateQueueMsg>
  /** @deprecated not bound in wrangler.toml — retained because sealedPaperBindings.ts:116 references it inside the native-identity bundle (board#58 T2) */
  ML_QUEUE?:    Queue<any>
  ENVIRONMENT: string
  // ML Controller (Cloud Run) — Phase 3 MVC
  ML_CONTROLLER_URL?: string
  ACTIVE8_FEATURE_SEMANTIC_VERSION?: string
  /** '1' sends monthly OOF to the R33 seven-model candidate-only lifecycle. */
  R33_MONTHLY_PROFILE?: string
  ML_CONTROLLER_SECRET?: string
  // Dedicated HMAC-SHA256 signing key for Cloud SQL Stage 1 pg-mirror endpoints & outbox MAC (SPEC §3.4/§3.6/§3.9).
  PG_MIRROR_HMAC_KEY?: string
  // Optional weekly parity rows_read cap override (SPEC §13-2: learning mirror total_rows * 1.5, capped at 10,000,000).
  PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ?: string
  // Dedicated private broker execution gateway. Secrets must be configured as
  // Cloudflare secrets, never plaintext wrangler vars.
  EXECUTION_GATEWAY_URL?: string
  EXECUTION_GATEWAY_SERVICE_TOKEN?: string
  LIVE_EXECUTION_HMAC_SECRET?: string
  LIVE_EXECUTION_CLIENT_ENABLED?: string
  LIVE_EXECUTION_SUBMIT_GUARD_ENABLED?: string
  LIVE_TRADING_APPROVAL_SCOPE?: string
  // Enable signed execution shadow relay packets (worker/src/lib/liveExecutionGatewayClient.ts:176, liveExecutionShadow.ts:43)
  LIVE_EXECUTION_SHADOW_CLIENT_ENABLED?: string
  // Block paper execution when execution shadow relay fails (worker/src/lib/liveExecutionShadow.ts:112, ml-controller/services/paired_native_runtime.py:47)
  LIVE_EXECUTION_SHADOW_GUARD_ENABLED?: string
  // Expected paper-parity scope for execution shadow packets (worker/src/lib/liveExecutionGatewayClient.ts:185, liveExecutionShadow.ts:66)
  LIVE_EXECUTION_SHADOW_SCOPE?: string
  // 管理員 Email（Bootstrap 第一個 admin，透過環境變數控制，不寫在 source code）
  ADMIN_EMAIL: string
  // Resend API Key（免費 100 封/天）
  RESEND_API_KEY: string
  // ML Service 服務間共享密鑰
  ML_SERVICE_SECRET?: string
  // 前端 Pages URL（精確 CORS 白名單）
  PAGES_ORIGIN?: string
  // AI Team 服務間共享 token（Paper Trading auth）
  STOCKVISION_AUTH_TOKEN?: string
  // Temporary overlap only for coordinated zero-downtime service-token rotation.
  STOCKVISION_AUTH_TOKEN_PREVIOUS?: string
  // Dedicated least-privilege token for Pymoo D1 gateway and terminal callback.
  STRATEGY_MINING_CALLBACK_TOKEN?: string
  // Discord Webhook URL（Paper Trading 事件推送）
  DISCORD_WEBHOOK_URL?: string
  LINE_CHANNEL_ACCESS_TOKEN?: string
  LINE_USER_ID?: string
  // 本地 Cloudflare Tunnel URL（Claude Opus proxy，Max Plan 免費呼叫）
  LOCAL_TUNNEL_URL?: string
  // Shioaji 即時報價 Proxy（Cloud Run）
  SHIOAJI_PROXY_URL?: string
  S12_RESEARCH_KBARS_URL?: string
  PROXY_SERVICE_TOKEN?: string
  DAILY_PRICE_SOURCE?: string
  FINLAB_DAILY_PRICE_PRIMARY_ENABLED?: string
  FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED?: string
  FINLAB_V4_BACKFILL_MODAL_TRIGGER_ENABLED?: string
  FINLAB_BACKFILL_YEARS?: string
  FINLAB_BACKFILL_CANONICAL_WINDOW_DAYS?: string
  // NEW-D08 retention-hot-window-drain per-call settings (_DEFAULT / _MAX; unset = 100/250, 1/10, 60000/120000)
  RETENTION_HOT_DRAIN_LIMIT_PER_DATASET_DEFAULT?: string
  RETENTION_HOT_DRAIN_LIMIT_PER_DATASET_MAX?: string
  RETENTION_HOT_DRAIN_MAX_ROUNDS_DEFAULT?: string
  RETENTION_HOT_DRAIN_MAX_ROUNDS_MAX?: string
  RETENTION_HOT_DRAIN_BUDGET_MS_DEFAULT?: string
  RETENTION_HOT_DRAIN_BUDGET_MS_MAX?: string
  FINLAB_BACKFILL_GCS_BUCKET?: string
  FINLAB_BACKFILL_GCS_PREFIX?: string
  FINLAB_BACKFILL_CANONICAL_START_DATE?: string
  FINLAB_BACKFILL_CANONICAL_END_DATE?: string
  FINLAB_BACKFILL_CANONICAL_DATASETS?: string
  FINLAB_BACKFILL_CANONICAL_LIMIT_PER_DATASET?: string
  FINLAB_BACKFILL_CANONICAL_D1_CHUNK_SIZE?: string
  FINLAB_BACKFILL_LANES?: string
  FINLAB_BACKFILL_SKIP_DIFF_COUNTS?: string
  FINLAB_DAILY_PRICE_CANONICAL_DATASETS?: string
  FINLAB_DAILY_PRICE_LANES?: string
  FINLAB_DAILY_SOURCE_KEY_SCOPE_JSON?: string
  FINLAB_DAILY_PRICE_KEY_SCOPE_JSON?: string
  FINLAB_DAILY_PRICE_KEEP_DIFF_COUNTS?: string
  OFFICIAL_SUPPLEMENTAL_FETCH_MODE?: string
  EXECUTION_WATCH_POOL_SIZE?: string
  EXECUTION_WATCH_MIN_ML_EDGE?: string
  EXECUTION_WATCH_MIN_FINAL_SCORE?: string
  EXECUTION_WATCH_RISK_MULTIPLIER?: string
  EXECUTION_CLOSE_WINDOW_MIN_VOLUME_RATIO?: string
  FINLAB_L5_MARKET_DATA_ENABLED?: string
  FINLAB_L5_MARKET_DATA_ALLOW_BROKER_LOGIN?: string
  FINLAB_L5_MAX_QUOTE_AGE_MS?: string
  FINLAB_L5_MAX_SPREAD_PCT?: string
  FINLAB_L5_MIN_TOP_ASK_VOLUME?: string
  FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE?: string
  FINLAB_L5_ENVELOPE_GUARD_ENABLED?: string
  SHIOAJI_L5_PROXY_FALLBACK_ENABLED?: string
  INTRADAY_DYNAMIC_TECHNICAL_GUARD_ENABLED?: string
  INTRADAY_TECHNICAL_DISTRIBUTION_SKIP_MIN_BARS?: string
  ENTRY_MODEL_V2_OPENING_FAST_PATH_ENABLED?: string
  ENTRY_MODEL_V2_OPENING_FAST_PATH_MAX_MINUTES?: string
  ENTRY_MODEL_V2_OPENING_FAST_PATH_ALLOW_TREND_UNAVAILABLE?: string
  ENTRY_MODEL_V2_OPENING_FAST_PATH_MAX_PREMIUM_PCT?: string
  PAPER_INTRADAY_ENTRY_OWNER?: string
  PAPER_DAILY_PLAN_OWNER?: string
  // S12 intraday assist entry flag captured into native paper source context (worker/src/lib/nativePaperSourceContext.ts:5,26, ml-controller/services/active8_paper_admission.py:108)
  S12_INTRADAY_ASSIST_ENABLED?: string
  // S12 intraday gate mode captured into native paper source context (worker/src/lib/nativePaperSourceContext.ts:5,26, ml-controller/services/active8_paper_admission.py:109)
  S12_INTRADAY_GATE_MODE?: string
  // S12 intraday primary entry owner flag captured into native paper source context (worker/src/lib/nativePaperSourceContext.ts:5,26, ml-controller/services/active8_paper_admission.py:141)
  S12_INTRADAY_PRIMARY_OWNER_ENABLED?: string
  // Enable canonical intraday minute kbars fetch (worker/src/lib/s12RuntimeBars.ts:883)
  S12_INTRADAY_KBARS_ENABLED?: string
  // Base rolling bar interval in ms for S12 intraday structure (worker/src/lib/s12RuntimeBars.ts:1735)
  S12_INTRADAY_BASE_BAR_INTERVAL_MS?: string
  // Rolling bar lookback count for S12 intraday structure (worker/src/lib/s12RuntimeBars.ts:1736)
  S12_INTRADAY_BAR_LOOKBACK?: string
  // 無讀者（12/21 盤點，僅 nativePaperSourceContext.ts:5,26 前綴快照；wrangler.toml var 保留待另卡清理）
  S12_INTRADAY_MAX_CHASE_PCT_CAP?: string
  // Enable weekly backtest research bundle trigger (worker/src/lib/controllerResearchWorkflows.ts:1107)
  WEEKLY_BACKTEST_RESEARCH_BUNDLE_ENABLED?: string
  // FRED API Key（HY OAS 信用利差）
  FRED_API_KEY?: string
  // Cloudflare Workers AI binding
  AI?: any
}

export type Variables = {
  userId: number
  userEmail: string
  userRole: string
  userName: string
}

// ─── DB Row Types ─────────────────────────────────────────────────────────────
export interface DbUser {
  id: number
  google_id: string
  email: string
  name: string | null
  avatar: string | null
  role: 'user' | 'admin'
  approval_status: 'approved' | 'pending' | 'rejected'
  created_at: string
  last_login: string
}

export interface DbStock {
  id: number
  symbol: string
  name: string
  market: 'TWSE' | 'OTC' | 'US'
  sector: string | null
  in_current_watchlist: number
  added_at: string
  updated_at: string
}

export interface DbStockPrice {
  id: number
  stock_id: number
  date: string
  open: number | null
  high: number | null
  low: number | null
  close: number | null
  volume: number | null
}

export interface DbTechnicalIndicator {
  id: number
  stock_id: number
  date: string
  ma5: number | null; ma10: number | null; ma20: number | null; ma60: number | null
  rsi14: number | null
  macd: number | null; macd_signal: number | null; macd_hist: number | null
  atr14: number | null
  bb_upper: number | null; bb_mid: number | null; bb_lower: number | null
}

export interface DbFinancial {
  id: number
  stock_id: number
  period: string
  period_type: string
  revenue: number | null
  revenue_growth_yoy: number | null
  eps: number | null
  roe: number | null
  pe: number | null
  pb: number | null
  dividend_yield: number | null
  dividend_per_share: number | null
  book_value_per_share: number | null
  price_at_record: number | null
}

export interface DbChipData {
  id: number
  stock_id: number
  date: string
  foreign_net: number | null
  trust_net: number | null
  dealer_net: number | null
  margin_balance: number | null
  short_balance: number | null
}

export interface DbNews {
  id: number
  stock_id: number
  title: string
  summary: string | null
  url: string | null
  source: string | null
  sentiment: 'positive' | 'neutral' | 'negative'
  published_at: string
}

export interface DbPrediction {
  id: number
  stock_id: number
  model_name: string
  generated_at: string
  horizon: number
  rmse: number | null
  mape: number | null
  direction_accuracy: number | null
  best_model: number
  forecast_data: string | null
  entry_price: number | null
  stop_loss: number | null
  target1: number | null
  target2: number | null
  trade_signal: 'buy' | 'sell' | 'hold'
}

export interface DbFactorScore {
  id: number
  stock_id: number
  date: string
  composite_score: number | null
  quantile: number | null
  z_momentum: number | null
  z_value: number | null
  z_quality: number | null
}

export interface DbRiskMetric {
  id: number
  stock_id: number
  period: string
  sharpe_ratio: number | null
  sortino_ratio: number | null
  beta: number | null
  max_drawdown: number | null
  var95: number | null
  cvar95: number | null
  annual_return: number | null
  annual_volatility: number | null
}

// ─── Paper Trading DB Types ───────────────────────────────────────────────────
export interface DbPaperAccount {
  id: number
  name: string
  cash: number
  initial_cash: number
  created_at: string
  updated_at: string
}

export interface DbPaperOrder {
  id: number
  account_id: number
  symbol: string
  name: string
  side: 'buy' | 'sell'
  shares: number
  price: number
  commission: number
  tax: number
  total_cost: number
  source: string
  signal: string | null
  confidence: number | null
  note: string | null
  created_at: string
}

export interface DbPaperPosition {
  id: number
  account_id: number
  symbol: string
  name: string
  shares: number
  avg_cost: number
  updated_at: string
}

export interface DbPaperDailySnapshot {
  id: number
  account_id: number
  date: string
  cash: number
  positions_value: number
  total_value: number
  pnl: number
  pnl_pct: number
  created_at: string
}

export interface DbAlertRule {
  id: number
  user_id: number
  stock_id: number
  rule_type: string
  threshold: number | null
  is_active: number
  last_triggered: string | null
}

// ─── Queue Message Types ──────────────────────────────────────────────────────
export interface UpdateQueueMsg {
  type:
    | 'update_batch'
    | 'finalize_update'
    | 'post_screener_pipeline'
    | 'premarket_stage'
    | 's12_candidate_snapshot_chunk'
    | 's12_structure_batch_complete'
    | 's12_intraday_setup_watch_complete'
    | 'news_batch'
    | 'source_readiness_retry'
    | 'chip_reconcile_retry'
    | 'finlab_backfill_complete'
    | 'finlab_sequence_refresh'
    | 'strategy_learning_materialize'
    | 'strategy_decision_prefill'
    | 'meta_learning_shadow_closure'
    | 's12_replay_backfill_chunk'
    | 'ga_optimizer_shadow_closure'
    | 's12_research_recovery'
    | 'allocator_ev_lifecycle_recovery'
    | 'post_pipeline_chain'
    | 'post_verify_chain'
    | 'maintenance_backlog_drain'
    | 'scheduled_admin_task'
    | 'data_domain_shadow_backfill'
    | 'strategy_evidence_rebuild'
    | 'strategy_neutral_relabel'
    | 'active8_oof_continuation'
    | 'active8_oof_after_snapshot'
    | 'active8_callback_settlement'
    | 'pg_mirror_parity_continuation'
  premarketStage?: string
  newsStocks?: Array<{
    id: number
    symbol: string
    market?: string | null
    name?: string | null
    in_current_watchlist?: number | null
  }>
  cursor: number      // 從哪個 stock_id 繼續；finalize_update 固定 0
  cursorKey?: string  // durable keyset cursor for symbol/date ordered workflows
  triggerTime: string // 原始觸發時間，防止跨天的 cursor 汙染
  runId?: string      // 同一次 queue fan-out 的識別碼
  schedulerTicketId?: string // Ops D1 durable execution ticket propagated across queue ownership
  schedulerRunId?: string // immutable run identity paired with schedulerTicketId for exact CAS settlement
  shardIndex?: number // 多 shard 平行更新時的 shard index
  shardCount?: number // 多 shard 平行更新時的總 shard 數
  attempt?: number    // finalize watchdog retry count
  reconcileReason?: 'canonical_mismatch' | 'official_unavailable' // #38 background chip reconcile retry reason
  continuationAttempt?: number // durable finalizer continuation retry count
  finalizeStage?: string // indicator finalizer hop: the stage this delivery runs (indicatorFinalizeStages)
  finalizeLeaseOwner?: string // indicator finalizer hop: lease owner that handed this stage off
  finalizeProgress?: unknown // indicator finalizer hop: finished-stage record carried with the hop
  postVerifyHop?: number // post-verify continuation deliveries already taken for this chain run (EC-F)
  leaseRetryAttempt?: number // bounded deferred retry for serialized S12 research traffic
  durableTaskRecoveryAttempt?: number // bounded lease-expiry continuation count for durable scheduler tasks
  durableTaskExpectedLeaseOwner?: string // stale-holder fence for a durable scheduler continuation
  dataDomainErrorAttempt?: number // bounded consecutive error retry for shadow backfill
  policyMutationAllowed?: boolean // live recovery can close lineage without promoting strategy policy
  productionAuthorityIntent?: boolean // durable live-canonical intent; finalizer must revalidate current authority
  maintenanceTask?:
    | 'legacy-evidence-migration'
    | 'legacy-strategy-evidence-migration'
    | 'd1-evidence-scrub'
    | 'audit-json-retention'
  parityMode?: 'daily' | 'weekly' // #788 S1-4 segmented parity continuation mode (SPEC §11-2/§12-2)
  maxAttempts?: number
  maintenanceFailureAttempt?: number // bounded audit chunk retry; same scheduler/run identity
  maintenanceTargets?: string[]
  maintenanceRetentionDays?: number
  maintenanceLimitPerTable?: number
  maintenanceMinBlobBytes?: number
  dataDomain?: 'core' | 'market' | 'learning' | 'ops' | 'execution' | 'paper' | 'research'
  dataDomainTable?: string
  dataDomainRequestedTable?: string // explicit single-table scope; distinct from the current table of a domain-wide drain
  dataDomainParityNotBefore?: string // immutable full-parity freshness fence for one resumable drain session
  dataDomainGlobalSweep?: boolean // continue across domains under the same parity freshness fence
  maintenanceCycle?: number
  maxMaintenanceCycles?: number
  scheduledTask?: 'external-evidence' | 'weekly-cleanup'
  force?: boolean
  strategyEvidenceMaxDates?: number
  neutralRelabelMode?: 'relabel' | 'restore'
  neutralRelabelRestoreR2Key?: string
  oofCadence?: 'daily' | 'weekly' | 'monthly'
  oofExpectedCohortId?: string
  oofContinuationAttempt?: number
  oofProducer?: 'modal' | 'colab'
  fullFitProducer?: 'modal' | 'colab'
  oofAuthorizedAt?: string
  active8SnapshotId?: string
  active8PipelineWaitAttempt?: number // defer NAV census until the same-day pipeline has published its allocation context
  active8CallbackSettlement?: Active8CallbackSettlement // terminal Active-8 callback settlement handed to the queue
}

/** Terminal Active-8 job callback result, settled onto its exact scheduler ticket and snapshot-ready child. */
export interface Active8CallbackSettlement {
  task: 'active8-oof-daily' | 'active8-oof-weekly' | 'active8-oof-monthly'
  status: 'success' | 'error' | 'skipped'
  summary: string
  businessDate?: string
  callbackRunId?: string
  schedulerTicketId?: string
  schedulerRunId?: string
  ticketError?: string // error text of the physical scheduler ticket
  childError?: string // error text of the snapshot-ready logical child
  verifiedNativeL4Closure: boolean
}

// MLQueueMsg removed in Phase 3 — ML batch predict now goes through Controller
