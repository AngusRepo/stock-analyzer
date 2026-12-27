# Cloud SQL PostgreSQL 16 Migrations (`pg_migrate.py`)

Source SPEC: `output/pg-migrations-cd-74-20261227/SPEC.md` (Card #74).

## Directory & Naming Convention

- Path: `scripts/cloudsql/pg_migrations/<domain>/<NNNN>_<name>.sql`
- Valid `<domain>` values (canonical apply order):
  `sv_compat` → `core` → `market` → `research` → `execution` → `ops` → `paper` → `learning`
- Within each domain, files apply in numeric prefix order (`NNNN`), honoring any explicit cross-domain dependencies via `-- pg-migrate: after=<domain>/<filename>.sql`.
- During the D1 ↔ PG coexistence period, every new D1 migration in any of the 7 domain databases (`core`, `market`, `research`, `execution`, `ops`, `paper`, `learning`) MUST have a same-basename PG migration here (or a justified entry with a non-empty reason in `scripts/cloudsql/pg_migrations/exempt.json`). Conversely, any PG migration in a non-retired domain must have a matching D1 migration unless that domain has been added to `scripts/d1/retired_domains.json`.

## Required File Headers

Every `.sql` file under `scripts/cloudsql/pg_migrations/` MUST declare both header directives at the top of the file:

```sql
-- pg-migrate: kind=additive|destructive
-- pg-migrate: tx=on|off
```

Optional dependency directive (repeatable):

```sql
-- pg-migrate: after=<domain>/<NNNN>_<name>.sql
```

Optional, for a file in one of the 7 domains whose effect the D1 import cannot recreate (PG-only index, autovacuum setting):

```sql
-- pg-migrate: baseline=run
```

Numbers are unique within a domain; two files with the same number are an error. `ALTER TABLE ... SET (...)` is additive only for numeric `autovacuum_*` thresholds.

CI (`scripts/cloudsql/pg_migrate.py check-ci`) fails closed if:
1. Either required header is missing or invalid;
2. The static classifier disagrees with `kind=` (destructive syntax includes `DROP`, `TRUNCATE`, `RENAME`, `ALTER COLUMN ... TYPE`, `SET NOT NULL`, `DELETE`, `REVOKE`, dynamic `EXECUTE`, `INSERT ... ON CONFLICT DO UPDATE`, `INSERT` / CTAS calling custom functions, or unparseable/unrecognized statements; `DROP INDEX CONCURRENTLY`, `DROP TRIGGER` recreated in the same file, numeric `autovacuum_*` storage parameters, and built-in functions in `INSERT`/CTAS are additive);
3. Any `UPDATE` or `DELETE` omits a `WHERE` clause (bulk backfill belongs in an independent batch job);
4. A `tx=off` file contains != 1 statement or anything other than `CREATE [UNIQUE] INDEX CONCURRENTLY` or `DROP INDEX CONCURRENTLY` (`REINDEX ... CONCURRENTLY` is disabled in `pg_migrate.py`; M1-c runs manually if ever needed);
5. A single PR mixes `additive` and `destructive` migration files;
6. Any of the 7 domains violates D1 ↔ PG pairing, or `exempt.json` contains a blank reason.

## Execution & Roles

- **Version table**: `sv_mirror.applied_sql_v1` (shared in-place with `scripts/cloudsql/apply_formal_sql.py`; runtime roles & `sv_cd_check` are SELECT-only).
- **Roles**: `scripts/cloudsql/roles_cd_74.sql` defines `sv_owner` (NOLOGIN table/schema owner), `sv_cd_migrate` (CONNECTION LIMIT 2, `SET ROLE sv_owner` only), and `sv_cd_check` (CONNECTION LIMIT 2, SELECT on `sv_mirror.applied_sql_v1` only), plus `ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner`.
- **Execution window**: Weekdays `15:05–21:30` Asia/Taipei; weekends anytime (`outside_pg_migrate_window` otherwise).
- **Baseline**: After the formal DB import passes `pg_catalog_diff.py` with 0 diffs, M1-c runs `pg_migrate.py baseline --commit <sha>` to mark the migrations in that commit as `baseline`. It needs a zero-diff report for all 7 domains; files not in that commit stay pending. `sv_compat/*` files and files with `-- pg-migrate: baseline=run` are never marked (the D1 comparison cannot see them): they are listed under `must_run`, stay pending, and M1-c runs `apply` next and verifies `must_run` is empty.
- **Failed-migration retry**: If a migration fails and a follow-up PR changes its SHA-256, `plan` reports it under `failed_retry` (non-blocking) and `apply` runs the updated file; unchanged-SHA `failed` rows and still-`running` rows remain blocking.
- **Destructive migrations**: Never applied automatically during deploy; executed one file at a time via `apply-destructive` after the domain is retired from D1 (`scripts/d1/retired_domains.json`) and backup/PITR preconditions are verified.
