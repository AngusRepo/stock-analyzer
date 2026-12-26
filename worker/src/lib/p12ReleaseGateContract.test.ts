const fs = require('fs')
const path = require('path')

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const workerRoot = process.cwd()
const libDir = path.join(workerRoot, 'src', 'lib')
const runSuite = fs.readFileSync(path.join(workerRoot, '..', 'ci', 'run_suite.sh'), 'utf8')
const workflow = fs.readFileSync(path.join(workerRoot, '..', '.github', 'workflows', 'ci.yml'), 'utf8')

assert(
  runSuite.includes('ls src/lib/*.test.ts'),
  'release gate must discover worker tests dynamically instead of maintaining a stale manual list',
)

assert(
  runSuite.includes('node --import tsx --test') &&
    runSuite.includes('node_failures_reporter.mjs') &&
    workflow.includes('fail-fast: false') &&
    workflow.includes('python ci/compare_failures.py failures ci/critical_controller_tests.txt'),
  'release gate must execute every offline worker test, record every broken test without short-circuiting controller suites, and evaluate the gate at the end',
)

assert(
  runSuite.includes('check_repo_hygiene.py') && runSuite.includes('p12_secret_scan.ps1'),
  'release gate must include repo hygiene and secret scan checks before deploy',
)

assert(
  fs.readdirSync(libDir).filter((name: string) => name.endsWith('.test.ts')).length >= 60,
  'release gate contract should protect the current broad worker contract-test surface',
)

assert(workflow.includes('workflow_dispatch:'), 'release gate workflow must support manual dispatch')
assert(workflow.includes('pull_request:') && workflow.includes('branches: [main]'), 'release gate workflow must run on pull requests and main pushes')
