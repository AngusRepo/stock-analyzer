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

### Quote freshness contract (board#236)

Quote freshness ceilings have a single owner: KV
`trading:config.position.executionQuoteMaxAgeMs` (Wei 2026-12-22 AQ: unified at
`book=1500` ms, `l5Board=3000` ms, `l5OddLot=10000` ms). Worker resolves the
configured limits and signs them into the execution/shadow packet under
`execution_quote_max_age_ms` (`{ "book", "l5_board", "l5_odd_lot" }`).

- The Gateway enforces hard safety bounds only (`book` in `[500, 10000]` ms,
  `l5_board` in `[500, 30000]` ms, `l5_odd_lot` in `[500, 60000]` ms, with
  `book <= l5_board` and `book <= l5_odd_lot`) and fails closed when limits are
  missing or out of bounds — there is no hardcoded Gateway default.
- Rollout compatibility (PR-A before PR-B): packets without top-level
  `execution_quote_max_age_ms` are accepted via the signed per-snapshot
  `execution_snapshots.<lot>.max_age_ms` (and bounded proxy
  `static_source_max_age_ms` for `symbol_event`), or an explicit bounded
  `LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS` env var for legacy callers without
  per-snapshot `max_age_ms`.
- Last-moment Market Data Hub revalidation matches Worker semantics:
  `confirmation_mode=quote_session_static_book` verifies
  `stream_heartbeat_age_ms <= 10000` ms (fail-closed when missing, invalid, or
  stale), fresh `confirmed_at <= book`, same Taiwan trading day, non-future
  `source_time <= confirmed_at`, and unchanged `session_epoch`;
  `confirmation_mode=symbol_event` verifies `source_time` against `l5_board` /
  `l5_odd_lot`; unconfirmed books verify `quote_age_ms`, `source_time`, and
  `received_at` against `book`.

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

## Cloud SQL (PostgreSQL 16) runtime contract (Card #1057)

When `db:routing:v1:execution` switches to `pg_only`, `execution_gateway_app`
connects to Cloud SQL PostgreSQL 16 using the exact same `pg_mirror.connect`
connection, IAM login, and PR #1024 session-setting hardening as `ml-controller`.
When `db:routing:v1:execution` is `d1_only`, `pg_mirror` and `psycopg` are never
imported and zero PostgreSQL connections are opened.

M1-c configures the production account, Cloud SQL mount, grants, and secrets
before the `execution` cutover; AGY never touches production infrastructure.

### 1. Required Cloud SQL account, role, and least-privilege grants (W4 Single Source of Truth)

- Dedicated Cloud Run service account with `roles/cloudsql.client` and
  `roles/cloudsql.instanceUser` on the formal Cloud SQL instance.
- Cloud SQL IAM database user (`<gateway-sa-prefix>@<project>.iam`) granted
  membership in `sv_gateway` (`GRANT sv_gateway TO "<gateway-iam-login>"`),
  provisioned exclusively via the W4 bundle (`scripts/cloudsql/roles_w4.sql` →
  `roles_cd_74.sql` → `grants_w4.sql` → `login_roles_w4_template.sql`):
  - `CONNECTION LIMIT 4` (singleton gateway `max=1`, concurrency `1`, `workers=1`)
  - `statement_timeout = '5s'` (plus client-side socket-close watchdog at `statement_timeout + 1s`)
  - `lock_timeout = '2s'`
  - `idle_in_transaction_session_timeout = '15s'`
  - `search_path = execution, sv_compat, pg_catalog`
- Exact objects accessed by `execution_gateway_app` (ONLY these 3 tables + their
  3 `legacy_rowid` sequences; 0 `DELETE`, 0 access to `execution.risk_audit_log`
  or any other domain schema):
  - `execution.broker_execution_intents` (`SELECT, INSERT, UPDATE` + `legacy_rowid` sequence `USAGE, SELECT`)
  - `execution.broker_execution_legs` (`SELECT, INSERT, UPDATE` + `legacy_rowid` sequence `USAGE, SELECT`)
  - `execution.broker_execution_events` (`SELECT, INSERT, UPDATE` + `legacy_rowid` sequence `USAGE, SELECT`)
  - `sv_compat` schema (`USAGE` + `EXECUTE` on compatibility functions)
- Do NOT run standalone ad-hoc grant scripts; W4 is the single source of truth.

### 2. Required Cloud Run Cloud SQL mount and environment variables

- Cloud Run Cloud SQL Auth Proxy unix socket mount:
  `--add-cloudsql-instances=<GCP_PROJECT_ID>:<GCP_REGION>:<CLOUDSQL_INSTANCE_NAME>`
  (exposes `/cloudsql/<GCP_PROJECT_ID>:<GCP_REGION>:<CLOUDSQL_INSTANCE_NAME>`).
- Non-secret runtime environment variables:
  - `PG_CONNECT_MODE=unix_socket`
  - `PG_AUTH_MODE=iam`
  - `PG_SET_ROLE=sv_gateway`
  - `PG_DBNAME=stockvision`
  - `PG_CONNECT_TIMEOUT=5`
  - `PG_APPLICATION_NAME=sv_execution_gateway`
  - `CLOUD_SQL_CONNECTION_NAME=<GCP_PROJECT_ID>:<GCP_REGION>:<CLOUDSQL_INSTANCE_NAME>`
    (or `GCP_PROJECT_ID` + `GCP_REGION` + `CLOUDSQL_INSTANCE_NAME`)
  - `PG_IAM_DB_USER=<gateway-sa-prefix>@<GCP_PROJECT_ID>.iam`
    (or `PG_IAM_USER_PREFIX` + `GCP_PROJECT_ID`)
  - `DB_ROUTING_STRICT=true` (routing is ALWAYS fail-closed on missing, unreadable,
    or malformed `db:routing:v1:execution` — HTTP 503 `execution_domain_routing_unavailable`,
    never falling back to D1; `/health` exposes `pg_routing` for cutover verification)
- Emergency fallback auth (only if IAM auth is unavailable): `PG_AUTH_MODE=password_file`,
  `PG_USER=<gateway-login>`, `PG_PASSWORD_FILE=<mounted-secret-file>` (never env var).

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
