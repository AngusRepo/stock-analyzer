import * as fs from 'node:fs'
import * as path from 'node:path'

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const root = path.join(process.cwd(), '..')
const frontend = path.join(root, 'frontend', 'src')
const page = fs.readFileSync(path.join(frontend, 'pages', 'ModelPoolPage.tsx'), 'utf8')
const api = fs.readFileSync(path.join(frontend, 'lib', 'api.ts'), 'utf8')
const workbench = fs.readFileSync(
  path.join(frontend, 'components', 'model-pool', 'ModelPoolNewFlowWorkbench.tsx'),
  'utf8',
)
const presentation = fs.readFileSync(path.join(frontend, 'lib', 'modelPoolPresentation.ts'), 'utf8')
const dashboardReadRoutes = fs.readFileSync(
  path.join(root, 'worker', 'src', 'routes', 'dashboardReadRoutes.ts'),
  'utf8',
)
const registry = fs.readFileSync(
  path.join(root, 'ml-controller', 'services', 'model_artifact_registry.py'),
  'utf8',
)
const migration = fs.readFileSync(
  path.join(root, 'worker', 'domain-migrations', 'learning', '0032_active8_ensemble_validation_attempts.sql'),
  'utf8',
)

assert(page.includes('ModelPoolNewFlowWorkbench'), 'Model Pool must render the canonical V5 cockpit')
// 2026-11-26: one verified controller observation, served as summary + evidence of the same snapshot id.
assert(page.includes('ModelPoolWorkbenchSummaryResponse') && page.includes('evidenceQuery.data?.snapshot?.id === snapshotId'), 'Model Pool must hydrate both halves of one complete evidence snapshot')
assert(page.includes('modelPoolApi.workbenchSummary(true)') && page.includes('modelUpgradeStatus.refetch()'), 'Model Pool evidence feeds must refresh together')
assert(!page.includes('<PromotionQueuePanelV2'), 'Legacy per-artifact promotion queue must stay retired')

// 2026-12-01 mock 版面：主表「retrain vs 正式」欄＋明細「三個版本的 OOS IC」（正式／最新 retrain／候選）。
assert(workbench.includes('retrain vs 正式') && workbench.includes('三個版本的 OOS IC'), 'Model Pool must separate serving bundle from retrain evidence')
assert(workbench.includes('row?.oof_full_fit_release_candidate ?? null'), 'Base evidence must use immutable OOF releases only')
// 2026-12-01：pointer readiness 的中文對照集中在 modelPoolPresentation；validation_failed 顯示為失敗（菱形＋fail 色）。
assert(presentation.includes("validation_failed: { label: '組合驗證未過', tone: 'fail' }") && workbench.includes('pointerReadinessLabel(pointer?.readiness)'), 'Failed V5 bundle validation must be explicit')
assert(!workbench.includes('row?.serving_release_artifact ?? selectionCandidate(row)'), 'Legacy serving pointers must not enter V5 evidence')

assert(api.includes('latest_validation_attempt?:'), 'Frontend API must expose the immutable validation attempt')
assert(api.includes('production_effect: false'), 'Validation attempts must be observation-only')
assert(registry.includes('latest_validation_attempt'), 'Model registry read model must expose the latest failed attempt')
assert(registry.includes('"status": "validation_failed"'), 'Missing serving pointer must distinguish validation failure')
assert(migration.includes('active8_ensemble_validation_attempts_v1'), 'Learning D1 must own immutable validation attempts')
assert(migration.includes('production_effect = 0'), 'Validation attempts must never affect serving')

for (const route of [
  '/api/model-pool/artifact_registry',
  '/model_pool/artifact_registry/selection',
  '/model_pool/artifact_registry/promotion_queue',
  '/model_pool/artifact_registry/promotion_controller',
  '/model_pool/artifact_registry/champion_pointers',
]) {
  assert(dashboardReadRoutes.includes(route), `Worker proxy route missing: ${route}`)
}

console.log('modelPoolUiContract: OK')
