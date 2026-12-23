import assert from 'node:assert/strict'
import fs from 'node:fs'

const pkg = JSON.parse(fs.readFileSync('package.json', 'utf8'))

assert.equal(pkg.dependencies?.hono, '4.13.26', 'Hono should be pinned to reviewed stable version')
assert.equal(pkg.devDependencies?.wrangler, '4.100.0', 'Wrangler should be pinned to reviewed stable version')
assert.equal(pkg.devDependencies?.miniflare, '4.20260611.0', 'Miniflare should be pinned to reviewed stable version')
assert.equal(pkg.devDependencies?.esbuild, '0.27.3', 'esbuild should be pinned to keep native bundle identity stable')
assert.equal(pkg.devDependencies?.typescript, '6.0.3', 'TypeScript should be pinned to reviewed stable version')
assert(!String(pkg.devDependencies?.typescript ?? '').startsWith('^'), 'TypeScript pin must not float')
assert.deepEqual(
  pkg.overrides,
  { undici: '7.30.2', ws: '8.23.2', sharp: '0.35.5' },
  'Transitive security overrides should stay pinned to reviewed patched versions',
)

