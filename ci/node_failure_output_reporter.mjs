// node --test reporter: after the run, print the captured stderr/stdout of every test file that failed.
// The dot reporter drops child output, so a file that dies in its own main() (Miniflare/workerd start-up,
// an uncaught throw) otherwise shows only "test failed" in the CI log.
import { resolve } from 'node:path'

const MAX_LINES = 200

export default async function* failureOutput(source) {
  const output = new Map()
  const failed = new Set()
  for await (const event of source) {
    const file = event.data?.file ? resolve(event.data.file) : null
    if (!file) continue
    if (event.type === 'test:stderr' || event.type === 'test:stdout') {
      const lines = output.get(file) ?? []
      if (lines.length < MAX_LINES) lines.push(event.data.message)
      output.set(file, lines)
    } else if (event.type === 'test:fail') {
      failed.add(file)
    }
  }
  for (const file of failed) {
    const lines = output.get(file)
    if (!lines?.length) continue
    yield `\n--- output of failed ${file} ---\n${lines.join('')}${lines.length >= MAX_LINES ? '[truncated]\n' : ''}`
  }
}
