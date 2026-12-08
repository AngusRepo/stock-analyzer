import fs from 'node:fs'

const source = fs.readFileSync('src/lib/postMarketChain.ts', 'utf8')
// Obsidian sync retired (Wei 12/2, FG-11g): the post-verify chain must not call the controller vault sync at all;
// only the design-disabled skip receipt keeps the optional stage settled.
if (source.includes('runObsidianDaily') || source.includes("liveTask('obsidian-sync'") || source.includes("runTask('obsidian-sync'")) {
  throw new Error('Obsidian sync is retired: post-verify must not schedule or trigger obsidian-sync')
}
if (!source.includes("logSkippedHistoricalTask(env, ctx, 'obsidian-sync', 'obsidian_retired')")) {
  throw new Error('Retired obsidian-sync must still record its design-disabled skip receipt in every scope')
}
