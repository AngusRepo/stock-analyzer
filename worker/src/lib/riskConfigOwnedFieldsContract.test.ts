import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import { KV_OWNED_PORTFOLIO_FIELDS, KV_OWNED_POSITION_FIELDS, missingKvOwnedFields } from './riskConfig'

// board#736 write guard: the Python writers (tools/risk_config_owned_fields.py) parse the KV-owned list from
// riskConfig.ts instead of keeping a copy; this pins that what they parse is what this module exports.
test('board#736 Python write guard reads exactly the TypeScript KV-owned field list', () => {
  const repo = fileURLToPath(new URL('../../../', import.meta.url))
  const python = process.env.NAV_TEST_PYTHON || 'python3'
  const out = execFileSync(python, ['-c', 'import json, sys; sys.path.insert(0, "tools"); '
    + 'from risk_config_owned_fields import kv_owned_fields; print(json.dumps(list(kv_owned_fields())))'],
  { cwd: repo, encoding: 'utf8' })
  const expected = [...KV_OWNED_POSITION_FIELDS.map(key => `position.${key}`), ...KV_OWNED_PORTFOLIO_FIELDS.map(key => `portfolio.${key}`)]
  assert.deepEqual(JSON.parse(out), expected)
  assert.deepEqual(missingKvOwnedFields({}), expected)
})
