# WORKFLOW 補充提案：R33 Colab 月訓確認卡授權發言禁令（#663-C7 / Card #701）

- **提案來源**：Card `#701`（`#663-C7`），依 `output/r33-colab-monthly-20261215/SPEC.md` §4、Wei D4／D5 定案。
- **合併對象**：請 Claude（SA）審閱並併入 `WORKFLOW.md`。

---

## 背景與風險

StockVision 協作環境中，所有 AI agent（Claude、AGY、Codex、Cursor、Grok 等）在 GitHub 看板與 PR 皆透過 `AngusRepo` 帳號發言。因此，Mac poller 驗證留言作者為 `AngusRepo` 僅是必要條件，不足以區分「Wei 本人授權」與「AI agent 代發留言」。

若 AI agent 在任何看板卡、確認卡、PR 留言或示範段落中貼出真實或看似有效的授權指令，可能造成：
1. 觸發 Mac poller 進入授權驗證流程並產生誤報／告警噪音；
2. 在公開或看板紀錄中誤留與授權格式相近的 6 位數數字，違反零洩漏原則；
3. 混淆稽核紀錄中「Wei 本人授權」的唯一責任歸屬。

---

## 建議增補條文（供併入 `WORKFLOW.md`）

### §X. R33 Colab 月訓授權留言禁令（Wei 專屬權限）

1. **AI Agent 全面禁止發送授權指令**：
   - 任何 AI agent **嚴禁**在任何 GitHub Issue、PR、看板卡或當月確認卡留言區發送 `go <run_key>` 或 `resume <run_key>` 開頭的授權字樣。
   - **嚴禁**在示範、討論、測試說明、或確認卡回覆中附上任何 6 位數數字作為授權碼範例。
2. **唯一授權人與驗證條件**：
   - R33 Colab 月訓（含 Part 1 OOF 與 Part 2 full-fit，以及中斷後續跑）之啟動授權，**僅限 Wei 本人**使用 `AngusRepo` 帳號，搭配 Mac Keychain 綁定之一次性 6 位數 TOTP（RFC 6238，±1 step，防重用）於當月確認卡單行留言。
   - 每次授權僅允許建立 **1 個** Colab session，不自動重試（D5）；中斷或 OOF session 結束後如需再開 session，必須由 Wei 本人另行提供新的 TOTP 授權。
3. **文件與通知的安全寫法**：
   - 卡片說明、交接文件、PR 描述若需提及授權格式，**一律使用抽象佔位符**（例如 `<action> <run_key> <TOTP>`），禁止填入真實 `run_key` 搭配 6 位數數字。
   - 所有 agent 留言、log 與通知亦須遵守共通零洩漏規範：不得出現 TOTP、TOTP secret、GitHub／Discord／GCP token 或 GCS bucket 名稱。
