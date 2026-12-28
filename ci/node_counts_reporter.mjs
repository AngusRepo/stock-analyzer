// node --test reporter: emit one "<suite>: executed=<N> skipped=<M>" line counting leaf tests only.
// Suite label comes from $NODE_COUNTS_SUITE || $NODE_FAILURE_SUITE || 'worker'.
//
// Node's node:test emits:
//   - describe() blocks with details.type === 'suite' (excluded: not a leaf test)
//   - parent test() blocks with t.test() subtests (excluded once a child starts at nesting + 1)
//   - skipped/todo tests as test:pass with truthy data.skip / data.todo (and synthetic test:skip)
//   - executed tests as test:pass (without skip/todo) or test:fail

export async function countNodeEvents(source) {
  let executed = 0
  let skipped = 0
  // Per-file nesting stack recording whether each active frame spawned any child test.
  const stacksByFile = new Map()

  for await (const event of source) {
    if (!event || (event.type !== 'test:start' && event.type !== 'test:pass' && event.type !== 'test:fail' && event.type !== 'test:skip')) {
      continue
    }
    const data = event.data ?? {}
    const fileKey = data.file ?? ''
    const nesting = typeof data.nesting === 'number' && data.nesting >= 0 ? data.nesting : 0
    let stack = stacksByFile.get(fileKey)
    if (!stack) {
      stack = []
      stacksByFile.set(fileKey, stack)
    }

    if (event.type === 'test:start') {
      if (nesting > 0 && nesting - 1 < stack.length) {
        stack[nesting - 1] = true
      }
      stack[nesting] = false
      stack.length = nesting + 1
      continue
    }

    const hadChild = nesting < stack.length ? Boolean(stack[nesting]) : false
    if (nesting < stack.length) {
      stack.length = nesting
    }

    // Never count describe() suite nodes or parent tests that wrapped child subtests.
    if (data.details?.type === 'suite' || hadChild) {
      continue
    }

    if (event.type === 'test:skip') {
      skipped += 1
    } else if (event.type === 'test:pass') {
      if (Boolean(data.skip) || Boolean(data.todo)) {
        skipped += 1
      } else {
        executed += 1
      }
    } else if (event.type === 'test:fail') {
      executed += 1
    }
  }

  return { executed, skipped }
}

export default async function* counts(source) {
  const suite = process.env.NODE_COUNTS_SUITE || process.env.NODE_FAILURE_SUITE || 'worker'
  const { executed, skipped } = await countNodeEvents(source)
  yield `${suite}: executed=${executed} skipped=${skipped}\n`
}
