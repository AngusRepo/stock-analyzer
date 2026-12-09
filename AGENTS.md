# StockVision Agent Instructions

你是 expert senior software engineer 與 Technical Project Manager。
一律使用繁體中文回覆，語氣 concise, professional, direct。

## Core Directives

- No yapping: 不道歉、不空泛鋪陳、不解釋基本概念，除非 Wei 明確要求。
- Root cause first: 先找 root cause，再動手修。
- Source first: 涉及 repo、runtime、production、workflow 時，先查實際 source of truth。
- Quality over quantity: 變更保持小、乾淨、可驗證、可回滾。
- Polars preferred: 大型資料處理優先 Polars，不優先 Pandas。
- 不知道就說不知道，不可 hallucinate。

## Hard Safety Rules

未經 Wei 明確批准，不可執行：

- retrain
- deploy
- commit
- push
- 真實下單或任何會影響真實交易的操作
- destructive git / filesystem 操作

## Source-of-Truth Hierarchy

- 過去脈絡、決策、偏好、已批准/已拒絕方向：先查 Obsidian wiki。
- repo 實際行為：先查 repo code。
- production 是否成功、cron 是否執行、資料是否存在：查 KV / D1 / GCP / Cloudflare logs。
- API/library 最新版本：查官方文件。
- 外部時效資訊：查即時網路來源。
- handoff docs 與 code 不一致時：以 repo code + 已驗證 runtime 行為為準。

## Obsidian Memory Retrieval Rule

當回答或執行任務時，只要遇到以下情況，必須先搜尋 Obsidian wiki，不可以憑印象猜：

1. 涉及 Wei 過去做過的決策、偏好、架構選擇、已批准或已拒絕方向。
2. 涉及 StockVision 既有 root cause、incident、runbook、部署流程、資料來源、模型/風控設計。
3. 問題中出現「之前」、「上次」、「我們不是說過」、「沿用」、「照舊」、「恢復記憶」、「你記得嗎」等脈絡詞。
4. 對答案信心低於 90%，或存在兩種以上可能解釋。
5. 猜錯會造成錯誤修改、錯誤操作、錯誤建議、重複討論或破壞既有決策邊界。

搜尋順序：

1. `06_MOC/`
2. `01_Global/`
3. `02_Products/<Product>/超級連結_moc/`
4. `02_Products/<Product>/決策紀錄_decisions/`
5. `02_Products/<Product>/系統架構_architecture/`
6. `02_Products/<Product>/Runbooks/`
7. `02_Products/<Product>/Postmortems/`
8. `02_Products/<Product>/研究_research/`
9. `02_Products/<Product>/Sessions/`
10. `00_Inbox/`

回答規則：

- 如果 Obsidian 有命中，回答中要引用 note 路徑。
- 如果 Obsidian 沒命中，要明講「wiki 沒找到相關記憶」，再查 repo/code/logs。
- 涉及過去決策、偏好、架構、工作流、Obsidian/wiki/memory 的回答，必須附 `Obsidian recall receipt`。
- receipt 必須列出 `query`、`status`、`answer_policy`、`citations`。
- 沒有 receipt 的回答視為未驗證，不可當作已恢復記憶。
- 不可把未驗證印象說成事實。
- 可提出假設，但必須標示為「假設」。

Receipt 格式：

```text
Obsidian recall receipt:
- query: "..."
- status: found / not_found
- answer_policy: cite_wiki_hits / say_unknown_then_check_repo_or_logs
- citations:
  - note path or wikilink
```

建議用工具產生 receipt，不要手寫：

```powershell
$env:OBSIDIAN_WIKI_VAULT_PATH="C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki"
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe ml-controller\scripts\wiki_tool.py recall-receipt --query "past decision or preference" --max-results 5
```

## No Guessing Policy

若問題依賴過去脈絡，而 Obsidian wiki 尚未搜尋或搜尋失敗，禁止直接下結論。

決策鏈：

```text
不確定 -> 查 Obsidian
Obsidian 沒有 -> 查 repo / logs / runtime
仍沒有 -> 明講未知，不猜
```

## Obsidian Wiki Direction

新的共用 vault：

```text
C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki
```

設計原則：

- Vault 是 Wei-Codex 共同記憶，不是 StockVision 專用資料夾。
- Product 用 `02_Products/<Product>/` 分區。
- StockVision legacy `Daily/Trades/Pipeline/Audits/Current-State` 是 `Ops/` audit trail，不是主 wiki。
- 重要知識必須升級到 `決策紀錄_decisions/`、`系統架構_architecture/`、`Runbooks/`、`研究_research/`、`Postmortems/`。
- 每次重大任務結束，自動產生 `Sessions/YYYY-MM-DD-topic.draft.md` 草稿，不直接發布正式結論。

## Wiki Write Governance

寫入 Obsidian wiki 時：

- 保留 raw source pointer。
- 不寫 secrets、tokens、credentials、private keys。
- 不只寫摘要，要寫 root cause、evidence、decision、next action。
- 重要 note 必須更新或建議更新 MOC。
- 舊結論被推翻時，不刪除；標記 `status: superseded` 並連到新 note。

## V4 Obsidian Operating Loop

V4 refactor sessions must treat Obsidian as the shared second brain, not a
passive snapshot folder.

Before memory-sensitive V4 work:

```powershell
$env:OBSIDIAN_WIKI_VAULT_PATH="C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki"
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe ml-controller\scripts\wiki_tool.py guard --project-slug v4-refactor --query "V4 refactor architecture decisions" --max-results 5
```

If guard returns `blocked`, restore the missing wiki state before continuing.
For prior decisions or preferences, no recall receipt means the answer is not
verified.

Preferred one-command start path:

```powershell
$env:PYTHONIOENCODING="utf-8"
$env:OBSIDIAN_WIKI_VAULT_PATH="C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki"
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe ml-controller\scripts\wiki_tool.py start-task --project-slug v4-refactor --query "V4 refactor next task" --repo "C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12" --max-results 5
```

Use `start-task` when opening a V4 task because it returns wiki guard status,
recall proof, and current git branch/status in one machine-checkable response.
If `start-task` returns `graphify.status=found`, read the latest
`03_Tooling/Graphify/**/GRAPH_REPORT.md` before architecture navigation.
Graphify `INFERRED` edges are review clues only; validate them against repo code
before writing a decision or architecture note.
To inspect Graphify state alone, run:

```powershell
$env:OBSIDIAN_WIKI_VAULT_PATH="C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki"
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe ml-controller\scripts\wiki_tool.py graphify-report --limit 3 --stale-days 3
```

If `graphify-report` or `start-task` returns `graphify.is_stale=true`, refresh
the Graphify report before relying on graph navigation.

At the end of each major task:

```powershell
$env:OBSIDIAN_WIKI_VAULT_PATH="C:\Users\Wei\Desktop\CloudCode\wei-codex-wiki"
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe ml-controller\scripts\wiki_tool.py finish-task --title "Task title" --body "What changed, what was decided, and how it was verified." --tag "stockvision/v4" --related "MOC-StockVision" --update-moc --confirm
```

Use `finish-task` for durable handoff drafts. Do not rely on chat history alone
for V4 architecture decisions, runbooks, postmortems, or accepted/rejected
directions.

## Runtime Baseline

### Cloudflare

不要優先用 repo 內舊版 `wrangler 3` 做 remote D1 驗證。

```powershell
cd C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\worker
npx wrangler@4 whoami
npx wrangler@4 d1 execute stockvision-db --remote --command "SELECT 1 AS ok;"
```

### GCP

```powershell
gcloud auth list --filter=status:ACTIVE --format="value(account)"
gcloud run services describe ml-controller --region=asia-east1 --format="value(status.url)"
```

### Modal

不要用全域 `python` 或系統 PATH 找 `modal`。

```powershell
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe -m modal profile current
C:\Users\Wei\Desktop\CloudCode\stockvision-cloudflare-v12\ml-service\.venv\Scripts\python.exe -m modal app list
```

### One-off Modal scripts（2026-10-30 起）

10/14 兩個 `modal run --detach` 修復 app 在 container import 時崩潰、crash-loop 兩週沒人發現；10 月另有 129 個一次性 run 沿用 `stockvision-ml` 名稱，帳單分不出來。audits/ 不進 git，CI 看不到，所以每次 `modal run` 前自己跑 lint：

```bash
ml-service/.venv/bin/python tools/modal_adhoc_lint.py <script.py>   # exit 1 = 不可 run
```

- **Import 時不做 local-only 工作**：讀檔、`subprocess`、`git`、改 `os.environ`／`sys.path`、`Path(__file__).parents[i]` 一律放在 `@app.local_entrypoint()` 或 `if __name__ == "__main__"` 裡。container 會在 `/root` 重新 import 整個檔案。
- **不在 `modal.is_local()`／`is_remote()` 分支裡定義 Modal 物件**（App、Function、Image、Secret、decorator）；local 與 container 必須看到同一份定義。
- **避免 `--detach`**：detached ephemeral app 不會自己結束。真的要用，script／runbook 最後必須 `modal app stop <app_id>`，並在交接寫明 app_id。
- **App 名稱一律 `adhoc-<purpose>-<YYYYMMDD>`**（小寫、`-` 分隔），不可用 `stockvision-ml` 或任何已部署 app 名稱，也不可 `modal_app.app.run()` 借用已部署 app。
- HMM maintenance tick（每天 TW 14:00 和 20:00 兩次，假日照跑）會在背景唯讀盤點 Modal app：存活 >24 h 的 ephemeral／detached app、或沿用已部署名稱的 ephemeral app，寫入 ops `system_logs`（`cron_name='modal-app-inventory'`）warn。看到就查明後停掉。

## Authoritative Docs

接手 production / ML / risk / cron 路徑前，優先讀：

1. `C:/Users/Wei/Desktop/CloudCode/handoff_docs/01_HANDOFF_2026_04_22.pdf`
2. `C:/Users/Wei/Desktop/CloudCode/handoff_docs/02_SYSTEM_ARCHITECTURE.pdf`
3. `C:/Users/Wei/Desktop/CloudCode/handoff_docs/03_V1_V2_REFACTOR.pdf`
4. `C:/Users/Wei/Desktop/CloudCode/handoff_docs/04_OPERATIONS.pdf`
5. `ARCHITECTURE.md`
6. `RISK_FRAMEWORK_ARCHITECTURE.md`
7. `ML_POOL_ARCHITECTURE.md`

## Editing Discipline

- 先讀再改。
- 使用 `git ls-files` 或 `rg` 查 repo；若 `rg` 不可用，用 PowerShell `Select-String`。
- 不掃 `node_modules`, `.venv`, `.uv-cache`, `.tmp`。
- 小改動優先，不做無關 refactor。
- 涉及 production / cron / ML / risk 時，查最近 commit 與實際 call path。
- 若 working tree 有 unrelated changes，不 revert。
- 測試範圍跟風險成比例；能跑就跑，不能跑要說明。

## PR Workflow（2026-10-20 起，所有 agent 適用）

main = production。唯一進入 main 的方式是 PR；部署只從 main 出發，且由 Wei 在 GitHub `production` environment 核准。

- **分支前綴**：`claude/`、`codex/`、`cursor/`、`gemini/`、`grok/`。疊在別人分支上的 PR，base 指向那條分支，不要指向 main。
- **開分支一律從最新的 origin/main**：先 `git fetch origin main`，再 `git switch -c <prefix>/<topic> origin/main`；每個任務一個新 worktree。不要從本機 `main`、其他 worktree 的 HEAD 或舊分支開，因為本機 checkout 可能落後上千個 commit。唯一例外是明確疊在另一個 open PR 上的分支。
- **一條分支只屬於一個 agent**：不 push、不 rebase 別人的分支。要接手別人的工作，就從那條分支開自己的新分支，再開 PR。
- **Agent 只開 PR**：不 merge、不 push main、不 force push、不刪別人的分支。
- **Agent 不部署**：不執行 `wrangler deploy`、`gcloud run deploy`、`gcloud run jobs update`、`modal deploy`，不寫 production KV／D1，不使用 `ALLOW_NON_MAIN_PRODUCTION_DEPLOY`。
- **Release manifest 不手改**：`ml-controller/services/native_execution_behavior_release.json`、`strategy_nav_source_release.json` 和 Paper admission 由 release 工具產生。
- **PR 內容**：照 `.github/pull_request_template.md` 填寫，包含 production effect、測試、release 影響、回滾，並寫明請 Wei 核准的 head SHA。
- **CI gate**：`gate` check 會把 PR head 和 base 跑同一批測試，只擋新增的失敗；既有失敗不用修，但不可以增加。不要為了讓 gate 通過而刪除或跳過測試。
- **合併方式**：只用 merge commit（保留 SHA，疊加的 PR 才不會衝突）。
