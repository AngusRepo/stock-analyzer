# Learning Domain PostgreSQL 16 Migrations (Q4 Contract)

Per `output/cloudsql-s1-stage1-20261219/SPEC.md` §3.10 & §9a Q4 (Wei 2026-12-19 decision):

- All learning D1 migrations up through `0084_signal_strength_bucket_daily.sql` (listed in `scripts/cloudsql/learning_pg_migration_manifest.json`) are already captured in the Stage 0b formal PostgreSQL 16 schema bundle (`build_pg_ddl.py`).
- **Every new learning D1 migration** added under `worker/domain-migrations/learning/<NNNN>_<name>.sql` MUST have a matching PostgreSQL 16 counterpart at:
  `scripts/cloudsql/pg_migrations/learning/<NNNN>_<name>.sql`
- CI ratchet (`scripts/cloudsql/tests/test_s1_0_learning_writer_ratchet.py`) fails closed if:
  1. A new learning D1 migration has no matching `.sql` file here;
  2. An orphan PG migration exists here without a matching D1 migration;
  3. A PG migration file is empty, uses SQLite-only syntax (`AUTOINCREMENT`, `WITHOUT ROWID`, `PRAGMA`, `INSERT OR ...`, `datetime('now')`), or defines a `RETURNS TRIGGER` function without `SET search_path = learning, pg_temp`.

## Apply Order (SPEC §3.10)

- **Additive changes** (add column, add table, add index): M1-c applies PG first (admin via Auth Proxy), then D1.
- **Destructive changes** (drop column, drop table): M1-c applies D1 first, then PG.
- **Data backfill migrations**: after applying, run `pg_mirror_activate.py mark-dirty --table ...` and reconcile.
- **Permissions**: new tables in schema `learning` automatically receive DML grants for `sv_controller` via `ALTER DEFAULT PRIVILEGES` (`grants_stage1.sql`); never hand-run `GRANT` on individual tables.
- **S1-1 Golden Corpus Maintenance (SPEC §13-8)**: 改到 corpus 用到的表或翻譯規則的 PR，由該 PR 作者在同一 PR 重跑 `build_pg_mirror_corpus.py`（未改到 corpus 所涉表結構或翻譯規則的 PR，僅需更新 S1-0 inventory，不需重產 `scripts/cloudsql/pg_mirror_golden_corpus.json`）。
