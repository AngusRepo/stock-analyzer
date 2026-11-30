"""Run a one-SELECT-per-line file (first_stored.sql or preview.sql) on production MARKET_DB
(read-only), 20 statements per wrangler call.

`wrangler d1 execute --file` imports the file and returns no SELECT results, so each batch goes
through --command (multi-statement, one result set per statement). Run from worker/:
  python ../audits/finlab-adj1106-20261130/d1-dryrun/run_preview.py <OUT>/preview.sql <OUT>/preview_prod.json
then feed the JSON to tools/finlab_rights_adjustment.py --first-stored / --preview-results.
"""
import json
import subprocess
import sys
import time

preview, out = sys.argv[1:3]
sqls = [line.strip() for line in open(preview, encoding="utf-8") if line.startswith("SELECT")]
rows, reads = [], 0
for i in range(0, len(sqls), 20):
    cmd = ["npx", "wrangler", "d1", "execute", "stockvision-market-db", "--remote", "--json",
           "--command", "\n".join(sqls[i:i + 20])]
    for _attempt in range(3):
        result = subprocess.run(cmd, capture_output=True, text=True)
        try:
            blocks = json.loads(result.stdout)
            break
        except json.JSONDecodeError:
            print("retry", i, result.stderr[-300:], file=sys.stderr)
            time.sleep(5)
    else:
        raise SystemExit(f"batch {i} failed")
    for block in blocks:
        rows.extend(block["results"])
        reads += block["meta"].get("rows_read", 0)
    print(i + len(blocks), "done", file=sys.stderr, flush=True)
if len(rows) != len(sqls):
    raise SystemExit(f"expected {len(sqls)} preview rows, got {len(rows)}")
json.dump(rows, open(out, "w", encoding="utf-8"), ensure_ascii=False)
print("rows", len(rows), "rows_read", reads)
