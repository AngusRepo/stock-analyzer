# SQLite Schema Diff: `research` (prod@2026-12-19 vs repo@PR-886)

- **Snapshot**: `.claude-scratch/cloudsql-s1/prod_schema_20261219/research_sqlite_master.json` (captured `2026-12-19T01:41:26Z` / `2026-12-19 09:41:26 TW`, prod capture `rows_read=142`, `objects=126`, `sequences=7`)
- **Repo baseline**: `origin/main` (`aa26ca8c6`) + PR #886 (`research/0007_drop_debate_ab_log.sql`)
- **12/19 baseline cross-check**: `repo@8136599b` — identical (**0** diff, 100% parity at capture time)
- **`schema_logical.py --diff --fail-on-diff` exit code**: `0`
- **Exclusions file**: `scripts/cloudsql/s1_exclusions.json`
- **Unclassified objects**: **0**

## Summary Counts

| Metric | Prod (2026-12-19) | Repo (`PR #886`) | Diff / Notes |
|---|---:|---:|---|
| Tables (non-system / total) | 38 / 40 | 37 | -1 prod-only excluded (`0007` drops `debate_ab_log`) |
| Indexes | 29 | 26 | -3 prod-only excluded (`0007` drops `debate_ab_log` indexes) |
| Triggers | 12 | 12 | 0 diff |
| Views | 0 | 0 | 0 diff |
| Common table / index / trigger / trigger-order diffs | — | — | `0 / 0 / 0 / 0` |
| Prod-only objects | 8 | — | `allowed_system=4`, `excluded_by_policy=4`, `needs_sa_decision=0` |
| Repo-only objects | — | 0 | 0 |
| Post-12/19 repo migrations | — | 1 | `research/0007_drop_debate_ab_log.sql` |
| **Unclassified** | — | — | **0** |

## Post-12/19 Repo Migrations

| Migration File | Commit / Merge on `main` | Schema Impact | Notes |
|---|---|---|---|
| `worker/domain-migrations/research/0007_drop_debate_ab_log.sql` | PR #886 (Card #756 PR-C) | **-1 table, -3 indexes** | Pure DROP of retired `debate_ab_log` and its 3 indexes; paired with `scripts/cloudsql/pg_migrations/research/0007_drop_debate_ab_log.sql` and `scripts/cloudsql/s1_exclusions.json`. |

## Prod-Only Objects Disposition

| Type | Object Name | Table | `schema_logical` Class | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `_cf_KV` | — | `allowed_system` | **排除** | Cloudflare D1 internal metadata table (`s1_exclusions.json` prefix `_cf_`). |
| `table` | `d1_migrations` | — | `allowed_system` | **排除** | D1 migration bookkeeping table (`s1_exclusions.json`); PG migrations tracked via #74. |
| `table` | `debate_ab_log` | — | `excluded_by_policy` | **排除** | Retired LLM debate A/B log table dropped in Card #756 PR-C (`research/0007_drop_debate_ab_log.sql` & `s1_exclusions.json`). |
| `table` | `sqlite_sequence` | — | `allowed_system` | **排除** | SQLite AUTOINCREMENT metadata (`s1_exclusions.json`); sequence values consumed by `50_identity_setval.sql` (A10). |
| `index` | `idx_debate_ab_date` | `debate_ab_log` | `excluded_by_policy` | **排除** | Index on retired `research.debate_ab_log` dropped in Card #756 PR-C (`s1_exclusions.json`). |
| `index` | `idx_debate_ab_model` | `debate_ab_log` | `excluded_by_policy` | **排除** | Index on retired `research.debate_ab_log` dropped in Card #756 PR-C (`s1_exclusions.json`). |
| `index` | `idx_debate_ab_symbol` | `debate_ab_log` | `excluded_by_policy` | **排除** | Index on retired `research.debate_ab_log` dropped in Card #756 PR-C (`s1_exclusions.json`). |
| `index` | `sqlite_autoindex_d1_migrations_1` | `d1_migrations` | `allowed_system` | **排除** | Autoindex belonging to excluded `d1_migrations` (`s1_exclusions.json` prefix `sqlite_autoindex_`). |

## Repo-Only Objects Disposition

- None (`0` objects).

## Common Table / Index / Trigger / View Diffs

- None (`0` table diffs, `0` index diffs, `0` trigger diffs, `0` trigger order diffs, `0` view diffs). Ready for X-5 with 0 schema blockers.
