# SQLite Schema Diff: `research` (prod@2026-12-19 vs repo@d1e77e7e)

- **Snapshot**: `.claude-scratch/cloudsql-s1/prod_schema_20261219/research_sqlite_master.json` (captured `2026-12-19T01:41:26Z` / `2026-12-19 09:41:26 TW`, prod capture `rows_read=142`, `objects=126`, `sequences=7`)
- **Repo baseline**: `origin/main` (`d1e77e7e`, 2026-12-24)
- **12/19 baseline cross-check**: `repo@8136599b` — identical (**0** diff, 100% parity)
- **`schema_logical.py --diff --fail-on-diff` exit code**: `0`
- **Exclusions file**: `scripts/cloudsql/s1_exclusions.json`
- **Unclassified objects**: **0**

## Summary Counts

| Metric | Prod (2026-12-19) | Repo (`d1e77e7e`) | Diff / Notes |
|---|---:|---:|---|
| Tables (non-system / total) | 38 / 40 | 38 | 0 diff |
| Indexes | 29 | 29 | 0 diff |
| Triggers | 12 | 12 | 0 diff |
| Views | 0 | 0 | 0 diff |
| Common table / index / trigger / trigger-order diffs | — | — | `0 / 0 / 0 / 0` |
| Prod-only objects | 4 | — | `allowed_system=4`, `excluded_by_policy=0`, `needs_sa_decision=0` |
| Repo-only objects | — | 0 | 0 |
| Post-12/19 repo migrations | — | 0 | None |
| **Unclassified** | — | — | **0** |

## Post-12/19 Repo Migrations

- None (`worker/domain-migrations/research/` and `worker/domain-schemas/research.sql` have 0 commits after `2026-12-19T01:41:26Z`).

## Prod-Only Objects Disposition

| Type | Object Name | Table | `schema_logical` Class | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `_cf_KV` | — | `allowed_system` | **排除** | Cloudflare D1 internal metadata table (`s1_exclusions.json` prefix `_cf_`). |
| `table` | `d1_migrations` | — | `allowed_system` | **排除** | D1 migration bookkeeping table (`s1_exclusions.json`); PG migrations tracked via #74. |
| `table` | `sqlite_sequence` | — | `allowed_system` | **排除** | SQLite AUTOINCREMENT metadata (`s1_exclusions.json`); sequence values consumed by `50_identity_setval.sql` (A10). |
| `index` | `sqlite_autoindex_d1_migrations_1` | `d1_migrations` | `allowed_system` | **排除** | Autoindex belonging to excluded `d1_migrations` (`s1_exclusions.json` prefix `sqlite_autoindex_`). |

## Repo-Only Objects Disposition

- None (`0` objects).

## Common Table / Index / Trigger / View Diffs

- None (`0` table diffs, `0` index diffs, `0` trigger diffs, `0` trigger order diffs, `0` view diffs). Ready for X-5 with 0 schema blockers.
