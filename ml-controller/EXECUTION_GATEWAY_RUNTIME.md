# StockVision Dedicated Execution Gateway Runtime

`execution_gateway_app:app` is the only service allowed to call the broker
order API. The general `ml-controller` live-submit route remains fail-closed.

## Required Cloud Run contract

The singleton warm contract applies whenever broker-read shadow or live-submit
is enabled. With both features disabled, the service remains `min=0`.

- distinct Cloud Run service and dedicated least-privilege service account
- private ingress / authenticated invoker only; never `allUsers`
- minimum instances: `0` while disabled; `1` before enabling broker access
- maximum instances: `1`
- container concurrency: `1`
- CPU throttling: disabled
- request timeout: `10s`
- startup probe must not place an order or force broker login
- build with repo-root `Dockerfile.execution-gateway`; the image is minimal, non-root, and runs one uvicorn worker

## Required non-secret environment contract

- `ENVIRONMENT=production`
- `EXECUTION_GATEWAY_SERVICE_ROLE=dedicated_execution_gateway`
- `LIVE_EXECUTION_GATEWAY_MODE=persistent_singleton`
- `LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED=1`
- `LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED=1`
- `LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS=5`
- `LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS=5`
- `LIVE_EXECUTION_RECONCILE_SECONDS=30` (callback-first; reconcile ambiguous legs, degraded trade cache, and unverified fill lot types)
- `LIVE_EXECUTION_HUB_TIMEOUT_SECONDS=0.75`

### Quote freshness contract (board#236 + board#816)

Quote freshness ceilings have a single owner: KV
`trading:config.position.executionQuoteMaxAgeMs` (defaults: `book=1500` ms,
`l5Board=3000` ms, `l5OddLot=600000` ms, `signal=90000` ms,
`oddLotConnectionAlive=60000` ms, `oddLotStaleBoardPriceMaxTicks=5` ticks).
Worker resolves the configured limits and signs them into the execution/shadow
packet under `execution_quote_max_age_ms` (`{ "book", "l5_board", "l5_odd_lot",
"odd_lot_connection_alive", "odd_lot_stale_board_price_max_ticks" }`; 4-key
packets omitting the optional odd-lot fields default `odd_lot_connection_alive`
to `60000` ms and `odd_lot_stale_board_price_max_ticks` to `5` ticks).

- The Gateway enforces hard safety bounds only (`book` in `[500, 10000]` ms,
  `l5_board` in `[500, 30000]` ms, `l5_odd_lot` in `[500, 1800000]` ms,
  `odd_lot_connection_alive` in `[5000, 300000]` ms,
  `odd_lot_stale_board_price_max_ticks` in `[1, 20]` ticks, with
  `book <= l5_board` and `book <= l5_odd_lot`) and fails closed when limits are
  missing or out of bounds — there is no hardcoded Gateway default for `book`,
  `l5_board`, or `l5_odd_lot`.
- Rollout compatibility (PR-A before PR-B): packets without top-level
  `execution_quote_max_age_ms` are accepted via the signed per-snapshot
  `execution_snapshots.<lot>.max_age_ms` (and bounded proxy
  `static_source_max_age_ms` for confirmed odd-lot and board-lot `symbol_event`
  books), or an explicit bounded `LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS` env var
  for legacy callers without per-snapshot `max_age_ms`.
- Last-moment Market Data Hub revalidation matches Worker semantics:
  - **Board-lot (unchanged)**: `confirmation_mode=quote_session_static_book`
    verifies `stream_heartbeat_age_ms <= 10000` ms (fail-closed when missing,
    invalid, or stale), fresh `confirmed_at <= book`, same Taiwan trading day,
    non-future `source_time <= confirmed_at`, and unchanged `session_epoch`;
    `confirmation_mode=symbol_event` verifies `source_time` against `l5_board`.
  - **Odd-lot (board#816)**: BOTH `quote_session_static_book` and
    `symbol_event` enforce single-symbol `source_time` age `<= l5_odd_lot`
    (default `600000` ms) and reject `odd_lot_connection_alive=false`. Static
    odd-lot books and aged `symbol_event` books (`> 10000` ms) require
    `stream_heartbeat_age_ms <= odd_lot_connection_alive` (default `60000` ms;
    fail-closed when missing, invalid, or stale). When an odd-lot book is older
    than `10000` ms and a fresh 10s board-lot `board_trade_price` lies outside
    `[bid1, ask1]` by strictly more than `odd_lot_stale_board_price_max_ticks`
    Taiwan stock ticks, revalidation fails closed.
  - Unconfirmed books verify `quote_age_ms`, `source_time`, and `received_at`
    against `book`.

Worker live-submit also remains fail-closed unless all three values are enabled
for the same bounded approval window:

- `LIVE_EXECUTION_CLIENT_ENABLED=1`
- `LIVE_EXECUTION_SUBMIT_GUARD_ENABLED=1`
- `LIVE_TRADING_APPROVAL_SCOPE=<Wei-approved bounded scope>`

The live path is Worker signed packet -> authenticated ml-controller
`/finlab/execution/live-relay` -> Cloud Run IAM -> dedicated Gateway
`/v1/execute`. The Controller relay has its own disabled-by-default
`EXECUTION_GATEWAY_LIVE_RELAY_ENABLED=0` switch and never retries a live POST.
An unknown submit response must query the read-only Controller
`/finlab/execution/live-intents/{idempotency_key}` route and return
`reconciliation_required`; it must never resend the same broker order.
The Gateway image pins FinLab 2.0.15 and Shioaji 1.7.7.

## Paper-to-live shadow bridge

The Worker must not call this IAM-private service directly. The supported path
is Worker signed packet -> authenticated ml-controller relay -> Cloud Run IAM
-> `/v1/shadow/validate`.

Dedicated Gateway, disabled defaults:

- `LIVE_EXECUTION_SHADOW_ENABLED=0`
- `LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED=0`
- `LIVE_EXECUTION_SHADOW_SCOPE=<bounded paper parity scope>`

General ml-controller, disabled default:

- `EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED=0`
- `EXECUTION_GATEWAY_URL=<private Gateway URL>`
- `EXECUTION_GATEWAY_IAM_AUDIENCE=<same private Gateway URL>`
- `EXECUTION_GATEWAY_SHADOW_TIMEOUT_SECONDS=1.75` (per attempt, one bounded retry)
- mount `EXECUTION_GATEWAY_SERVICE_TOKEN` as a secret
- grant the ml-controller service account only `roles/run.invoker` on the
  dedicated Gateway service

Worker, disabled defaults:

- `LIVE_EXECUTION_SHADOW_CLIENT_ENABLED=0`
- `LIVE_EXECUTION_SHADOW_GUARD_ENABLED=0`
- `LIVE_EXECUTION_SHADOW_SCOPE=<same bounded paper parity scope>`
- keep `LIVE_EXECUTION_HMAC_SECRET` and `ML_CONTROLLER_SECRET` secret-bound

The shadow endpoint validates signature, runtime kill switch, order caps,
price band, lot-specific snapshots and last-moment Market Data Hub books. It
never reserves a broker intent, writes the broker ledger, submits, updates or
cancels an order. With broker-read disabled, a valid result is deliberately
`partial / broker_truth_shadow_disabled`. Enabling broker-read is a separate
explicit approval because it starts a broker session, but still cannot submit.

### Shadow cold-start retry & intraday keep-warm (board#236 PR-B)

- **Shadow-only cold-start retry**: When `stockvision-execution-gateway` scales
  to zero (`min=0` while broker read and live submit are disabled), the first
  shadow request can time out (`status=unknown`), return a 5xx relay error, or
  arrive after the 3-second packet TTL (`execution_packet_expired`). Worker's
  shadow client (`submitSignedExecutionShadowWithColdStartRetry`) rebuilds a
  fresh packet (`generated_at` / `expires_at` + fresh HMAC signature) and
  retries **at most once**. **Live order submission (`submitSignedLiveExecutionPacket`
  / `/finlab/execution/live-relay`) never retries.**
- **Pre-open wake-up & intraday keep-warm**: While `LIVE_EXECUTION_SHADOW_CLIENT_ENABLED=1`,
  Worker triggers a read-only `GET /finlab/execution/gateway-health` ->
  ml-controller IAM -> gateway `GET /health` ping once in the pre-open window
  (`08:45–08:59` TW via `premarket-evidence-watchdog`, after `ml-controller`
  warms at `08:40` TW) and every `9` minutes (`< 15` min scale-to-zero window,
  KV-throttled via `cron:execution-gateway-keepwarm`) during `09:00–13:30` TW
  via `intraday-check`. Outside trading hours and on holidays, pings skip so
  the gateway naturally scales back to zero.

## Required secrets

- Shioaji API key, secret, account id, certificate PFX file, certificate password and certificate person id
- `EXECUTION_GATEWAY_SERVICE_TOKEN`
- `LIVE_EXECUTION_HMAC_SECRET`
- Cloudflare D1/KV credentials
- `PROXY_SERVICE_TOKEN`

The certificate PFX must be mounted as a Secret Manager file and
`SHIOAJI_CERT_PATH` must point to that mounted path. It must not be injected as
the text value of an environment variable.

The general `ml-controller` service and application Cloud Run Jobs must not bind
any `finlab-exec-shioaji-*` secrets or `SHIOAJI_CERT_PATH`; broker credentials
remain isolated exclusively to `stockvision-execution-gateway`.

## Live unlock flags

The service must remain disabled unless all shadow gates pass. Enabling needs
all of the following at the same time:

- `FINLAB_LIVE_SUBMIT_ENABLED=1`
- `EXECUTION_GATEWAY_LIVE_RELAY_ENABLED=1` on the general ml-controller
- `LIVE_TRADING_APPROVAL_SCOPE=<Wei-approved bounded scope>`
- `LIVE_TRADING_APPROVAL_EXPIRES_AT=<short-lived UTC timestamp>`

Removing any one value fails closed. Do not store secret values in source,
Wrangler vars, build logs or this document.

## Mandatory rollout evidence

- D1 broker execution migration applied and verified
- Market Data Hub 429/504 execution endpoints equal zero
- authoritative quote-age p99 within threshold
- callback queue overflow and persistence failures equal zero
- restart recovery returns no unresolved `SUBMITTING` leg
- order/deal callback and `update_status/list_trades` reconciliation agree
- impossible fill and duplicate broker order counts equal zero
- signed shadow requests pass for both board-lot and intraday odd-lot legs
- explicit Wei approval before any deployment, resource change or real order
