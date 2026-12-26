const fs = require('fs')

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

assert(!fs.existsSync('../deploy.sh'), 'legacy root deploy.sh should stay removed; use explicit CI gate and deploy workflows')

const runSuitePath = '../ci/run_suite.sh'
const criticalListPath = '../ci/critical_controller_tests.txt'
const smokePath = '../scripts/post_deploy_smoke.ps1'
assert(fs.existsSync(runSuitePath), 'Linux CI suite runner should exist as the shared release gate')
assert(fs.existsSync(criticalListPath), 'critical controller test list should exist for CI gate enforcement')
assert(fs.existsSync(smokePath), 'post-deploy smoke script should exist as the explicit production verification entrypoint')

const runSuite = fs.readFileSync(runSuitePath, 'utf8')
const smoke = fs.readFileSync(smokePath, 'utf8')
assert(runSuite.includes('npx tsc --noEmit -p tsconfig.json'), 'CI gate should run worker type-check')
assert(runSuite.includes('ls src/lib/*.test.ts'), 'CI gate should run worker contract tests')
assert(runSuite.includes('npx vite build'), 'CI gate should run frontend build')
assert(smoke.includes('/api/health'), 'post-deploy smoke should verify Worker health')
assert(smoke.includes('/health'), 'post-deploy smoke should verify ml-controller health')

const workflowPath = '../.github/workflows/ci.yml'
assert(fs.existsSync(workflowPath), 'Linux CI GitHub Actions workflow should exist')

const workflow = fs.readFileSync(workflowPath, 'utf8')
assert(workflow.includes('ci/run_suite.sh'), 'CI workflow should run ci/run_suite.sh')
assert(workflow.includes('ci/critical_controller_tests.txt'), 'CI workflow gate should read ci/critical_controller_tests.txt')
assert(workflow.includes('worker') && workflow.includes('frontend'), 'CI workflow should cover worker and frontend suites')
