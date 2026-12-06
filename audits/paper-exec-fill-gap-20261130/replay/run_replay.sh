#!/usr/bin/env bash
# PAPER-EXEC-FILL-GAP E6: read-only kbars replay of the swing entry rule (run by M1-c, never writes prod).
# Needs S12_RESEARCH_KBARS_URL and PROXY_SERVICE_TOKEN in the environment; pass --offline to reuse the cache only.
set -e
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
cache="${REPLAY_CACHE:-$here/cache}"
out="${REPLAY_OUT:-$here/out}"
# tsx resolves from the Worker package; the script imports the Worker's own second-breakout code.
cd "$repo/worker"
node --import tsx "$here/replay.ts" --candidates "$here/candidates.csv" --cache "$cache" --out "$out" "$@"
