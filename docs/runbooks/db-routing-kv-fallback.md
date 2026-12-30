# `DB_ROUTING_KV_FALLBACK` Cutover & Rollback Precondition (Card #1030)

## Cutover Schedule
1. **12/31**: Both `worker/wrangler.toml` and `worker/wrangler.monitoring.toml` ship WITHOUT `DB_ROUTING_STRICT`, `[[hyperdrive]]`, or `DB_ROUTING_KV_FALLBACK` active. Runtime behavior is 100% identical to D1 mode.
2. **1/9 (before first domain cutover)**: Deploy once with `DB_ROUTING_STRICT = "true"` (quoted string) and `[[hyperdrive]]` bound (`HYPERDRIVE` / `HYPERDRIVE_MONITORING`).
3. **1/10 (after 6 domains cut over and verified, before 1/11 market open)**: Deploy once with `DB_ROUTING_KV_FALLBACK` JSON mapping all 7 domains (`core`, `market`, `learning`, `ops`, `execution`, `paper`, `research`) to their verified modes across Main Worker, Monitoring Worker, Controller, and all Cloud Run Jobs.

`learning` stays on D1 with the PG mirror on, so its fallback value is `dual_write_read_d1` (the same mode as KV). `d1_only` would make Node jobs skip the mirror while KV is down.

Controller and jobs: `DB_ROUTING_KV_FALLBACK='<json>' bash deploy_ml_controller.sh`. The normal release tool (`tools/release/release.py`) only carries the live environment forward; it never adds or removes this variable.

## Runtime Behavior
- **Used ONLY on KV read failure** (when KV read throws and the 30s isolate/process cache is expired).
- **Never overrides readable KV**: if KV is readable and returns a different mode, KV wins; if KV is readable but missing a domain or malformed JSON, runtime still errors fail-closed.
- **Alerts**: emits a structured warning log (`db_routing_kv_fallback_active`) and a Discord alert rate-limited to at most 1 per 30 minutes per isolate/process. It covers database routing only: while `trading:config` itself is unreadable the exit functions still stop (Card #965).
- **Validation**: malformed JSON, non-object, missing domain, unknown domain, or unrecognized mode is rejected both in pre-deploy validators (`scripts/worker_deploy_preflight.mjs`, `deploy_ml_controller.sh`) and eagerly at runtime.

## Mandatory Rollback Precondition (D1 Rollback)
Before flipping any domain back from PG to D1 in KV (`db:routing:v1:<domain>`):
1. First deploy removal of `DB_ROUTING_KV_FALLBACK` on **Main Worker**, **Monitoring Worker**, **Controller**, and **all Cloud Run Jobs**. For the controller and jobs leaving the variable unset is not enough (`--update-env-vars` keeps it): run `DB_ROUTING_KV_FALLBACK_REMOVE=1 bash deploy_ml_controller.sh`.
2. Verify **`pg_routing.kv_fallback === false`** on all status endpoints before mutating KV routing:
   - Main Worker: `GET /api/health` → `pg_routing.kv_fallback === false`
   - Monitoring Worker: `GET /v1/cicd/status` (and response envelope) → `pg_routing.kv_fallback === false`
   - Controller: `GET /health` and `GET /model-status` → `pg_routing.kv_fallback === false`
   - Cloud Run Jobs have no status endpoint: read each job's template back (`gcloud run jobs describe <job>`) and confirm the variable is absent.
3. Only after every service confirms `kv_fallback === false` may rollback tooling flip KV routing back to D1. (Otherwise a concurrent KV outage would re-activate PG via the stale fallback setting.)
