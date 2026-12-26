# Paper Domain PostgreSQL 16 Migrations

Per Card #965 SPEC §7 (2026-12-26 01:09 TW correction):

- `0001_paper_kv_outage_snapshot.sql` is a **Cloud SQL-only** table (`paper.paper_kv_outage_snapshots_v1`).
- There is intentionally **no** matching D1 migration under `worker/domain-migrations/paper/`: when `paper` is still on D1, no snapshot is written and KV total outage fails closed (0 sells, 0 buys, alert, 0 D1 writes).
- Rollback to D1 (Card #953 P5) MUST invalidate today's row in `paper.paper_kv_outage_snapshots_v1` and revoke Worker Cloud SQL write privileges BEFORE switching `db:routing:v1:paper` back to D1 (see `docs/runbooks/paper-cloudsql-rollback-p5.md` and `scripts/cloudsql/p5_paper_rollback_guard.py`).
