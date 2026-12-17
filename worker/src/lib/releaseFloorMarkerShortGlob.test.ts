// Card #651: learning 0082 / market 0020 recreate the floor-marker triggers with a fixed-length
// prefix compare + a 42-byte date GLOB (D1 caps patterns at 50 bytes). They must accept and reject
// exactly what the 0079 / 0081 / 0019 GLOBs did, and agree with the marker the Worker writes.
import assert from 'node:assert/strict'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { replayDomainMigrations } from '../../scripts/build-domain-schemas.mjs'
import {
  LEARNING_RELEASED_FLOOR_DATASETS,
  MARKET_RELEASED_FLOOR_DATASETS,
  releasedFloorMarkerDataset,
  releasedFloorMarkerPrefix,
} from './learningReleasedDateFloor'

const WORKER_ROOT = fileURLToPath(new URL('../../', import.meta.url))
const DATE_GLOB = '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
const LEARNING_0082 = fs.readFileSync(new URL('../../domain-migrations/learning/0082_release_floor_marker_short_glob.sql', import.meta.url), 'utf8')

function insertMarker(sql: DatabaseSync, table: string, dataset: string, artifactId: string | null) {
  sql.prepare(`INSERT INTO ${table}(artifact_id,checksum,dataset_id,row_count) VALUES(?,?,?,1)`)
    .run(artifactId, 'sha256:x', releasedFloorMarkerDataset(dataset))
}

function floorCases(sql: DatabaseSync, table: string, dataset: string) {
  const prefix = releasedFloorMarkerPrefix(dataset)
  const reject = (artifactId: string, why: string) =>
    assert.throws(() => insertMarker(sql, table, dataset, artifactId), /retention_date_floor_monotonic/, `${dataset}: ${why}`)
  insertMarker(sql, table, dataset, `${prefix}2026-07-15`)
  reject(`${prefix}2026-07-150`, 'length +1')
  reject(`${prefix}2026-07-1`, 'length -1')
  reject(`${prefix}2026-07-16 `, 'trailing space')
  reject(`x${prefix.slice(1)}2026-07-16`, 'prefix first character')
  reject(`${prefix.slice(0, -1)}-2026-07-16`, 'prefix separator')
  reject(`${prefix.toUpperCase()}2026-07-16`, 'prefix case')
  reject(`released-floor:other_dataset:2026-07-16`, 'other dataset prefix')
  reject(`${prefix}2026-07-1a`, 'non-digit day')
  reject(`${prefix}2026/07/16`, 'separator not -')
  reject(`${prefix}２０２６-07-16`, 'full-width digits')
  reject(`${prefix}2026-07-14`, 'lower date')
  assert.throws(() => insertMarker(sql, table, dataset, `${prefix}2026-07-15`), /retention_release_immutable|retention_date_floor_monotonic/, 'same date')
  insertMarker(sql, table, dataset, `${prefix}2026-07-16`)
  assert.deepEqual(sql.prepare(`SELECT artifact_id FROM ${table} WHERE dataset_id=? ORDER BY artifact_id`)
    .all(releasedFloorMarkerDataset(dataset)).map((r: any) => r.artifact_id), [`${prefix}2026-07-15`, `${prefix}2026-07-16`])
}

test('learning 0082: both floor-marker triggers accept a valid rising marker and reject bad length, prefix, date and non-rising', () => {
  const sql = replayDomainMigrations(WORKER_ROOT, 'learning') as DatabaseSync
  try {
    for (const dataset of LEARNING_RELEASED_FLOOR_DATASETS) floorCases(sql, 'learning_retention_releases_v1', dataset)
    // Other datasets of the receipts table are not touched by the floor triggers.
    sql.prepare(`INSERT INTO learning_retention_releases_v1(artifact_id,checksum,dataset_id,row_count) VALUES('r2://x','sha256:x','predictions',1)`).run()
  } finally { sql.close() }
})

test('market 0020: the floor-marker trigger accepts and rejects per MK-6a dataset (all nine)', () => {
  const sql = replayDomainMigrations(WORKER_ROOT, 'market') as DatabaseSync
  try {
    for (const dataset of MARKET_RELEASED_FLOOR_DATASETS) floorCases(sql, 'market_retention_releases_v1', dataset)
    sql.prepare(`INSERT INTO market_retention_releases_v1(artifact_id,checksum,dataset_id,row_count) VALUES('r2://x','sha256:x','canonical_futures_daily',1)`).run()
  } finally { sql.close() }
})

test('learning 0082: length and prefix constants match the marker learningReleasedDateFloor.ts writes', () => {
  const blocks = LEARNING_0082.split(/DROP TRIGGER IF EXISTS/).slice(1)
  assert.equal(blocks.length, LEARNING_RELEASED_FLOOR_DATASETS.length)
  for (const dataset of LEARNING_RELEASED_FLOOR_DATASETS) {
    const block = blocks.find((b) => b.includes(`NEW.dataset_id='${releasedFloorMarkerDataset(dataset)}'`))!
    assert.ok(block, dataset)
    const prefix = releasedFloorMarkerPrefix(dataset)
    const n = prefix.length
    assert.match(block, new RegExp(`length\\(NEW\\.artifact_id\\)=${n + 10}\\b`))
    assert.ok(block.includes(`substr(NEW.artifact_id,1,${n})='${prefix}'`), `${dataset} prefix compare`)
    assert.ok(block.includes(`substr(NEW.artifact_id,${n + 1}) GLOB '${DATE_GLOB}'`), `${dataset} date GLOB`)
    assert.ok(block.includes(`RAISE(ABORT,'retention_date_floor_monotonic')`))
  }
  // The decision_log writer guard (0079) reads the date at substr(...,38): the 37-character prefix.
  assert.equal(releasedFloorMarkerPrefix('strategy_decision_log').length, 37)
})

// Same accepted set: evaluate the old GLOB and the new expression side by side on node:sqlite (no
// pattern limit here) over valid markers and single-character edits of them.
function corpus(prefixes: string[]): (string | null)[] {
  const base = prefixes.flatMap((p) => [`${p}2026-07-15`, `${p}0000-00-00`, `${p}9999-99-99`])
  const out = new Set<string | null>([null, '', 'released-floor:', ...prefixes, ...base])
  const alphabet = ['0', '9', '-', ':', '_', 'a', 'A', '/', ' ', '*', '?', '[', ']', '２', 'é']
  for (const s of base) {
    for (let i = 0; i <= s.length; i++) {
      out.add(s.slice(0, i) + s.slice(i + 1))
      for (const ch of alphabet) { out.add(s.slice(0, i) + ch + s.slice(i + 1)); out.add(s.slice(0, i) + ch + s.slice(i)) }
    }
  }
  return [...out]
}

test('learning 0082: the new expression accepts exactly what the 0079 / 0081 GLOB accepted', () => {
  const db = new DatabaseSync(':memory:')
  try {
    for (const dataset of LEARNING_RELEASED_FLOOR_DATASETS) {
      const prefix = releasedFloorMarkerPrefix(dataset)
      const n = prefix.length
      const q = db.prepare(`SELECT (?1 GLOB '${prefix}${DATE_GLOB}') AS old,
        (length(?1)=${n + 10} AND substr(?1,1,${n})='${prefix}' AND substr(?1,${n + 1}) GLOB '${DATE_GLOB}') AS new`)
      const all = corpus(LEARNING_RELEASED_FLOOR_DATASETS.map(releasedFloorMarkerPrefix))
      let accepted = 0
      for (const s of all) {
        const row = q.get(s) as { old: number | null; new: number | null }
        assert.deepEqual([row.new], [row.old], `${dataset}: ${JSON.stringify(s)}`)
        if (row.old === 1) accepted++
      }
      assert.ok(accepted >= 3 && all.length > 2000, `${dataset}: ${accepted} accepted of ${all.length}`)
    }
  } finally { db.close() }
})

test('market 0020: the new expression accepts exactly what the 0019 run-time GLOB accepted, for every MK-6a dataset', () => {
  const db = new DatabaseSync(':memory:')
  try {
    const q = db.prepare(`SELECT
      (?1 GLOB ('released-floor:' || substr(?2, 1, length(?2) - 15) || ':${DATE_GLOB}')) AS old,
      (length(?1)=length(?2)+11 AND substr(?1,1,length(?2)+1)='released-floor:' || substr(?2,1,length(?2)-15) || ':'
        AND substr(?1,length(?2)+2) GLOB '${DATE_GLOB}') AS new`)
    const all = corpus(MARKET_RELEASED_FLOOR_DATASETS.map(releasedFloorMarkerPrefix))
    for (const dataset of MARKET_RELEASED_FLOOR_DATASETS) {
      let accepted = 0
      for (const s of all) {
        const row = q.get(s, releasedFloorMarkerDataset(dataset)) as { old: number | null; new: number | null }
        assert.deepEqual([row.new], [row.old], `${dataset}: ${JSON.stringify(s)}`)
        if (row.old === 1) accepted++
      }
      assert.ok(accepted >= 3, `${dataset}: ${accepted} accepted`)
    }
  } finally { db.close() }
})
