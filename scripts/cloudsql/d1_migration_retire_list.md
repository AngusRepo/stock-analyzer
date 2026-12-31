# D1 Migration & Preflight Retirement List (Card #74 P2)

> Machine-checked source of truth: [`scripts/cloudsql/d1_migration_retire_list.json`](d1_migration_retire_list.json) (`stockvision-d1-migration-retire-list-v1`).
> Source SPEC: `output/pg-migrations-cd-74-20261227/SPEC.md` (§9, §13).
> **Policy: INVENTORY ONLY — ZERO D1 files are deleted in Card #74 P2.**

## Retirement Lifecycle

1. **Coexistence (2026-01-09 cutover through rollback window)**: `scripts/d1/retired_domains.json` stays `[]`. Additive migrations keep D1↔PG pairing (`pg_migrate.py check-ci`); destructive PG migrations remain blocked; `deploy-cloudflare.yml` runs `pg-migrate.yml` (once `CD_PG_MIGRATE_ENABLED=true`) before D1 check and deploy.
2. **Per-Domain Retirement (Wei go required)**: Once a domain is on `db:routing:v1:<domain> == 'pg_native'`, its rollback window is closed, and zero D1 fallback queries remain, add that domain to `scripts/d1/retired_domains.json`:
   - `scripts/d1/migrations.py status` automatically skips that domain.
   - `scripts/cloudsql/pg_migrate.py check-ci` drops D1↔PG pairing for that domain.
   - `scripts/deploy_worker_with_provenance.mjs` automatically switches that domain's pre-deploy table/index/trigger verification to PostgreSQL (`pg_index.indisvalid` + partial-index check + `pg_trigger`).
   - Manual `pg-destructive` migrations become eligible for that domain (still gated by Wei approval + live backup/PITR probe + `DROP TABLE` export receipt).
3. **Final Cleanup (Wei go required)**: Only after all 7 domains are retired in `scripts/d1/retired_domains.json` and legacy `stockvision-db` is decommissioned, open a dedicated cleanup PR to delete the D1 migration files, `scripts/d1/`, and the D1 gate step in `deploy-cloudflare.yml`.

## Inventory Summary

| ID | Category | Domain | Paths | Status | PG Replacement |
|---|---|---|---|---|---|
| `d1-migrations-core` | `domain_d1_migrations` | `core` | `worker/domain-migrations/core` (10 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/core` + `pg_migrate.py` |
| `d1-migrations-market` | `domain_d1_migrations` | `market` | `worker/domain-migrations/market` (20 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/market` + `pg_migrate.py` |
| `d1-migrations-research` | `domain_d1_migrations` | `research` | `worker/domain-migrations/research` (7 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/research` + `pg_migrate.py` |
| `d1-migrations-execution` | `domain_d1_migrations` | `execution` | `worker/domain-migrations/execution` (5 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/execution` + `pg_migrate.py` |
| `d1-migrations-ops` | `domain_d1_migrations` | `ops` | `worker/domain-migrations/ops` (37 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/ops` + `pg_migrate.py` |
| `d1-migrations-paper` | `domain_d1_migrations` | `paper` | `worker/domain-migrations/paper` (18 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/paper` + `pg_migrate.py` |
| `d1-migrations-learning` | `domain_d1_migrations` | `learning` | `worker/domain-migrations/learning` (85 SQL) | `active_coexistence` | `scripts/cloudsql/pg_migrations/learning` + `pg_migrate.py` |
| `d1-migrations-legacy` | `legacy_d1_migrations` | `legacy` | `worker/migrations` (66 SQL) | `active_coexistence` | Formal Cloud SQL baseline + `pg_migrations/` |
| `d1-migration-runner-tooling` | `d1_migration_tooling` | `all` | `scripts/d1/migrations.py`, `overrides.json`, `retired_domains.json` | `active_coexistence` | `scripts/cloudsql/pg_migrate.py` + `pg-migrate.yml` |
| `cd-cloudflare-require-d1-step` | `cd_workflow_gate` | `all` | `.github/workflows/deploy-cloudflare.yml` (`Require applied D1 migrations`) | `active_coexistence` | `.github/workflows/pg-migrate.yml` |
| `preflight-worker-d1-probes` | `deploy_preflight_probe` | `all` | `scripts/deploy_worker_with_provenance.mjs`, `scripts/worker_deploy_preflight.mjs` | `active_coexistence` | `verifyPgDomainPreflight` (PR #985 SA #2 PG SQL) |
| `preflight-monitoring-worker-d1-probe` | `deploy_preflight_probe` | `ops` | `scripts/deploy_monitoring_worker_with_provenance.mjs` | `active_coexistence` | PG `ops` chain stage preflight |
| `pg-migrations-d1-exempt-list` | `coexistence_pairing_artifact` | `all` | `scripts/cloudsql/pg_migrations/exempt.json` | `active_coexistence` | Pure PG migration sequence |
