# KV config as code (Phase E-7)

- Values of the config KV keys live only in private GCS (`store` in `manifest.json`), one object per
  version: `<store><key>/<digest>.json`. This public repo holds no values.
- `manifest.json` pins each key's digest: HMAC-SHA256 of the canonical JSON (sorted keys, no
  whitespace) after removing `runtime_owned` paths. The HMAC key is the KV value `kv-config:digest-key`.
- `runtime_owned` paths are published by runtime code (OPB NAV publication / retirement) and are not
  config changes.
- Worker task `kv-config-drift` (scheduler, nightly) digests the live KV values against this file on
  `main` and fails, raising the scheduler alert, on drift.
- Digest a value: `cd worker && npx tsx scripts/kvConfigDigest.ts <kv-key> <value-file> <digest-key-file>`.
- `fields` documents config fields with a single owner (type, pattern, default owner) and whether
  Optuna may search them (`optuna: false`: never in a search space, changed by hand only). It does not
  enter the digest.

## Manual writes of `trading:risk_config` (board#736)

The KV-owned fields (`KV_OWNED_POSITION_FIELDS` + `KV_OWNED_PORTFOLIO_FIELDS` in
`worker/src/lib/riskConfig.ts`) have no program default. A value missing one of them stops new buys from
the next read. Code writers refuse such a value (`/api/admin/risk-config/push-defaults`,
`tools/activate_l4_policy.py` forward and rollback). A hand write (`wrangler kv key put`, the Cloudflare
API, or a restore of an old GCS version) has no such guard, so:

1. Before the write: `python3 tools/risk_config_owned_fields.py check <value-file>` must print
   `"complete": true` (field names only, never values). Do not write a value that fails, even when
   restoring an older GCS version; take a version that has every field.
2. After the write, read back (the Worker reads KV through a ~60 s edge cache, so retry for about a minute):
   - `GET /api/admin/risk-config` (service token): `needsRepair: false`, `repairReasons: []`.
   - Public `GET /api/health?t=<anything>`: `riskConfigNeedsRepair: false`.
3. If either readback is still `true` after the cache window, put the previous complete version back from
   GCS, the same way as an unexpected drift (Wei go).

### `activate_l4_policy` rollback to a version without the KV-owned fields

`tools/activate_l4_policy.py` refuses a rollback whose `rollback_risk_config` lacks a KV-owned field, before
its first receipt and PUT (nothing half-written). The 2026-12-16 ng3 chain (`chain[0].rollback_risk_config`,
taken before the seven #256 portfolio fields were seeded) is such a version: `activate --to source` on it is
refused by design, because writing it would stop new buys. To undo a policy change on that chain, roll back
only the changed values (re-activate the earlier policy grant on a chain admitted after #736), never restore
the pre-seed value. Every chain admitted after #736 snapshots the current, complete KV as its rollback value;
after each new-grant, read back `chain[0].rollback_risk_config` with
`python3 tools/risk_config_owned_fields.py check <file>` (`"complete": true`).

### Adding a KV-owned field

A new KV-owned field has no program default, so the Worker CD `Verify Worker risk config` step turns red until
the field is in KV. Seed it first (activation link or `push-defaults` with the value supplied), read back
`needsRepair: false`, then merge the code that requires it.
