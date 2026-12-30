-- pg-migrate: kind=additive
-- pg-migrate: tx=on
-- Card #798 PR-C (SPEC v2 §4 & §7 PR-C): Tune autovacuum_vacuum_scale_factor = 0.02
-- on the 5 active nightly deletion tables plus ops.screener_funnel_items (JSON compaction).
-- Default 0.20 triggers autovacuum too late on large tables (~43k deletes + ~22k updates/night).
-- Never runs VACUUM FULL (SPEC §4).
-- Apply only after market.* and ops.* exist (1/9 import): a missing table aborts the whole file.
-- pg_catalog_diff does not compare reloptions, so `pg_migrate.py baseline` would record this file without
-- applying it. `pg_capacity_check.py` reads the 6 values back (`autovacuum_tuning_missing`).
ALTER TABLE "learning"."predictions" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "learning"."strategy_decision_log" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."canonical_broker_rank_daily" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."stock_theme_features" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."theme_signals" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "ops"."screener_funnel_items" SET (autovacuum_vacuum_scale_factor = 0.02);
