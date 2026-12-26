const fs = require('fs')

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const script = fs.readFileSync('../scripts/p9_gate.ps1', 'utf8')

assert(script.includes('[switch]$LiveSmoke'), 'P9 gate should expose a LiveSmoke switch')
assert(script.includes('$ApiBase'), 'P9 gate should accept an API base URL')
assert(script.includes('/api/health'), 'P9 gate live smoke should call worker health')
assert(script.includes('/api/admin/gate/predeploy'), 'P9 gate live smoke should call admin predeploy gate')
assert(script.includes('Authorization'), 'P9 gate live smoke should send service-token authorization')
assert(script.includes('[P9 gate] ml-controller contract tests'), 'P9 gate should run ml-controller contract tests')
assert(script.includes('test_verify_pipeline_graph.py'), 'P9 gate should protect verify dry-run contract')
assert(script.includes('test_market_segment_policy.py'), 'P9 gate should protect P6 market segment governance contract')
assert(script.includes('test_model_ic_tracker.py'), 'P9 gate should protect segment-aware model IC contract')
assert(script.includes('test_train_serve_parity_contract.py'), 'P9 gate should protect train/serve segment parity contract')
assert(script.includes('test_sector_flow_proxy.py'), 'P9 gate should protect TWSE/TPEX controller proxy contracts')
assert(
  script.includes("Get-ChildItem -Path (Join-Path (Get-Location) 'src\\lib') -Filter '*.test.ts'"),
  'P9 gate should dynamically discover every worker contract test',
)
assert(script.includes('git diff --check'), 'P9 gate should run diff hygiene before release')

// Card #960: worker test failures must NOT short-circuit ml-controller tests; throw combined failures after both finish.
const workerSectionIdx = script.indexOf('[P9 gate] worker contract tests')
const controllerSectionIdx = script.indexOf('[P9 gate] ml-controller contract tests')
const combinedThrowIdx = script.indexOf('throw "P9 gate failed')
assert(workerSectionIdx >= 0 && controllerSectionIdx > workerSectionIdx, 'P9 gate must run worker tests before controller tests')
assert(combinedThrowIdx > controllerSectionIdx, 'P9 gate must throw combined failures only after ml-controller contract tests complete')
const betweenWorkerAndController = script.slice(workerSectionIdx, controllerSectionIdx)
assert(
  !betweenWorkerAndController.includes('throw '),
  'P9 gate must not throw between worker contract tests and ml-controller contract tests',
)
