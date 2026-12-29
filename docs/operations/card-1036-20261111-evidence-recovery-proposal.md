# Card #1036 — 2026-11-11 證據帳本恢復提案（Proposal Only，未自動套用）

> **狀態**：提案待 Claude 轉交 Wei 拍板。**本 PR 上線後不會自動修改任何 `2026-11-11` 正式資料**；所有自動化變更僅防止未來重標日期再次卡在保留期界線之前。

---

## 1. 背景與現況依據

1. **事件經過（2026-12-27 ~ 2026-12-28）**：
   - Card #232 第一批於 2026-12-27 重標 6 個歷史中性日（含 `2026-11-11`）。
   - `runStrategyNeutralRelabelForDate`（`worker/src/lib/strategyNeutralRelabel.ts`）已完成 `2026-11-11` 的以下正式更新並通過 parity 檢查：
     - `strategy_label_matrix_v4` 與 `strategy_label_matrix_runs_v4` 更新為 `strategy-labeler-v4`（含 `summary_*` 與 `challenger_affinity_version = 'strategy-threshold-margin-affinity-v2'`）；
     - `selection_reference_snapshots_v1` 更新 `strategy_labeler_version = 'strategy-labeler-v4'`；
     - `strategy_decision_log` 更新 Strategy 0193 欄位與 `evidence_json.neutral_relabel` 稽核章；
     - `assertCanonicalStrategyDecisionGridParity` 驗證通過；
     - `materializeStrategyDecisionDailyStats` 與 `refreshStrategyLearningHeads` 完成重算；
     - `strategy_evidence_rebuild_runs_v5` 將 `signal_date = '2026-11-11'` 設為 `status = 'pending'`，等待隔日盤後鏈的 `rebuildHistoricalStrategyEvidenceV5` 關帳。
   - 但在 2026-12-28 `strategy-learning` 執行（14:38）之前，`retention-hot-window-drain-decision-log`（每日 TW 16:07–17:52，45 日熱窗）於 12/27 晚間與 12/28 歸檔並刪除 `2026-11-11` 的 `strategy_decision_log`，同時在 `learning_retention_releases_v1` 寫入不可逆的放行界線 `released-floor:strategy_decision_log:2026-11-13`。
   - 因 `2026-11-11 < 2026-11-13`，`rebuildHistoricalStrategyEvidenceV5`（`worker/src/lib/strategyLearning.ts`）跳過界線前日期，導致 `strategy_evidence_rebuild_runs_v5` 的 `2026-11-11` 永遠停在 `pending`，使 `auditFormalStrategyEvidenceFrontier`（`worker/src/lib/eveningChainEvidenceClosure.ts`）每日報錯。

2. **為何可以不重寫 `strategy_decision_log`、也不動 `0079` 觸發器與放行界線就安全恢復**：
   - 在 `rebuildHistoricalStrategyEvidenceV5` 流程中，若某日期的 `strategy_label_matrix_runs_v4` / `strategy_label_matrix_v4` / `selection_reference_snapshots_v1` 已完整具備 `strategy-labeler-v4` 與 `strategy-threshold-margin-affinity-v2`（`projectedExistingMatrix = true` 且 `frozenProjectionComplete = true`），且 `strategy_decision_log` 已全數符合 `strategy-evaluation-v2`，V5 重建**不會改寫任何一列** `strategy_label_matrix_v4`、`selection_reference_snapshots_v1` 或 `strategy_decision_log`；它實際只做核對、`strategy_learning_daily_stats` 重算，以及將 `strategy_evidence_rebuild_runs_v5` 該列標為 `success`。
   - `2026-11-11` 的 `strategy_label_matrix_v4`、`strategy_label_matrix_runs_v4`、`selection_reference_snapshots_v1`、`strategy_learning_daily_stats`、`strategy_production_policy_history_v1` 目前**全數仍在線（hot D1）**。
   - `2026-11-11` 被清除的 `strategy_decision_log` 已完整封存在 R2 冷封存（`domain = 'retention_learning_lineage_v1_strategy_decision_log'`，`schema_version = 'd1-retention-hot-window-drain-v1'`），每塊均有 `ops.run_artifacts` 的 SHA-256 校驗與 `learning_retention_releases_v1` 原子放行收據，可由既有唯讀冷讀取器 `archivedLearningRows`（`worker/src/lib/retentionLearningColdReader.ts`）驗證讀回。

---

## 2. 推薦方案（Option A）：唯讀核對線上矩陣＋R2 冷封存後，單列關帳 `strategy_evidence_rebuild_runs_v5`

### 2.1 執行前唯讀核對（M1-c 執行，0 寫入）

使用唯讀核對函式 `auditReleasedPendingEvidenceClosure`（`worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts`，**未接上任何線上 route/cron/queue，僅供離線核對與單元測試使用**）針對 `signalDate = '2026-11-11'` 逐項查驗，**任何一項失敗即中止（fail-closed）**：

1. **放行界線與帳本狀態**：
   - `learning_retention_releases_v1` 的 `strategy_decision_log:released_floor` 可讀且 `'2026-11-11' < floor`；
   - `strategy_evidence_rebuild_runs_v5` 存在 `signal_date = '2026-11-11'` 且 `status = 'pending'`。
2. **Canonical Head 與線上矩陣完整性**：
   - `ops.canonical_run_heads` 存在 `screener:2026-11-11:TW:production:market_screener` → `producer_run_id`；
   - `strategy_label_matrix_runs_v4` 為 `status = 'ready'`、`labeler_version = 'strategy-labeler-v4'`、`expected_cell_count = persisted_cell_count = reference_candidate_count * strategy_count > 0`；
   - `selection_reference_snapshots_v1`（`hard_gate_passed = 1`）列數等於 `reference_candidate_count`，且每列的 `strategy_labeler_version`、`strategy_registry_checksum`、`feature_contract_version`、`strategy_challenger_affinity_version` 均一致；
   - `strategy_label_matrix_v4` 全部 cell 數量等於 `expected_cell_count`，每列 `labeler_version` / `strategy_registry_checksum` / `reference_contract_version` / `challenger_affinity_version` 一致，且 `matched_rows > 0`、`threshold_evidence_rows = matched_rows`、`projected_threshold_rows = matched_rows`。
3. **R2 冷封存 `strategy_decision_log` 逐格核對**：
   - 透過 `archivedLearningRows` 讀回 `2026-11-11` 全數封存列，強制驗證每個 R2 物件的 `byte_size`、SHA-256 checksum 與 `learning_retention_releases_v1` 放行收據；
   - 過濾 `hard_gate_passed = 1` 標的後，封存列數必須與 `expected_cell_count` 100% 相等（0 缺漏、0 重複）；
   - 每個 `(symbol, strategy_id, strategy_version)` 的 `evaluation_contract_version = 'strategy-evaluation-v2'`，且 `evaluable`、`evaluability_status`、`unavailable_reason`、`matched`、`strategy_status` 與線上 `strategy_label_matrix_v4` **100% 逐格相等**；
   - Strategy 0193（`alpha_miner_pymoo_nsga3_novelty_0193`）每一列封存資料的 `evidence_json.neutral_relabel.to_labeler` 均為 `'strategy-labeler-v4'`（**證明 R2 封存發生在重標完成之後，而非重標之前**）。
4. **線上 `strategy_learning_daily_stats` 核對**：
   - 以 R2 封存的 `strategy_decision_log` 依 `(strategy_id, strategy_version)` 聚合 `decisions`、`evaluable_decisions`、`unavailable_decisions`、`matched`；
   - 與線上 `strategy_learning_daily_stats`（`date = '2026-11-11'` 且 `decision_contract_version = 'strategy-evaluation-v2'`）比對必須 **100% 一致**（證明不需改寫 daily stats）。
5. **PIT 生產權重政策譜系核對**：
   - 透過 `loadStrategyProductionPolicyForHistoricalReconstructionBefore(learningDb, '2026-11-11', strategyIds)` 取得 `knowledge_cutoff_date < '2026-11-11'` 的 `active` 政策，並確認 `strategy_production_policy_history_v1` 有唯一 `status = 'active'` 對應列。

### 2.2 會修改哪些資料表與列（精確影響範圍）

| Domain / Table | 影響列數 | 變更內容 |
| --- | ---: | --- |
| `learning.strategy_evidence_rebuild_runs_v5` | **1 列**（`WHERE signal_date = '2026-11-11' AND status = 'pending'`） | 依唯讀核對產出之 `closure_plan.set` 將 `status` 由 `'pending'` 更新為 `'success'`，並填入已核對之 `candidate_count`、`strategy_count`、`decision_rows`、`evaluable_rows`、`unavailable_rows`、`matrix_rows`、`source_checksum`、`labeler_version = 'strategy-decision-log-pit-reconstruction-v6'`、`evaluation_contract_version = 'strategy-evaluation-v2'`、`producer_run_id`、`source_reference_contract_version`、`production_policy_id`、`production_policy_knowledge_cutoff_date`、`production_policy_checksum`、`production_policy_source_contract`、`blocker_reason = NULL`、`updated_at = CURRENT_TIMESTAMP`。 |
| `learning.strategy_decision_log` | **0 列** | 不修改、不補插、不動 `0079` 觸發器。 |
| `learning.learning_retention_releases_v1` | **0 列** | 保持不可變放行界線 `2026-11-13` 原樣。 |
| `learning.strategy_label_matrix_v4` / `strategy_label_matrix_runs_v4` / `selection_reference_snapshots_v1` | **0 列** | 線上已是核對通過的 `strategy-labeler-v4` 完整資料。 |
| `learning.strategy_learning_daily_stats` / `strategy_learning_heads` | **0 列** | 唯讀核對確認已與封存決策列 100% 一致。 |

> **Cloud SQL 同步備註**：若執行當下 Cloud SQL learning mirror 已啟用，完成 D1 單列更新後，由 M1-c 對 `strategy_evidence_rebuild_runs_v5` 的 `signal_date = '2026-11-11'` 單列執行既有 catchup / `mark-dirty` 讀回，確保 D1 與 Cloud SQL 100% 一致。

### 2.3 執行後讀回驗證（M1-c 執行）

1. 讀回 `learning.strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'`，確認 `status = 'success'` 且所有欄位與 `closure_plan.set` 完全一致；
2. 執行唯讀 `auditFormalStrategyEvidenceFrontier`（或下一次盤後鏈 `evening-closure` / `strategy-learning`），確認 `2026-11-11` 出現在 `readyDates`、不再出現於 `backlog`。

---

## 3. 還原做法（Rollback Plan）

1. **執行前快照**：
   - 在套用單列更新前，M1-c 先以唯讀查詢匯出 `SELECT * FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'` 存成備份 JSON，並記錄其 SHA-256（對應 `rollback_plan.pre_change_row_sha256` 與 `rollback_plan.restore_fields`）。
2. **還原步驟**：
   - `strategy_evidence_rebuild_runs_v5` 無不可變觸發器限制；若需撤回關帳，對 `WHERE signal_date = '2026-11-11'` 執行單列參數化更新，將 `rollback_plan.restore_fields` 的全部欄位（包含原 `status = 'pending'`、原計數欄位與原 `updated_at`）寫回，並讀回驗證 SHA-256 與備份快照 100% 一致。
   - 若 Cloud SQL mirror 已啟用，同步重跑該單列 catchup / `mark-dirty`。
3. **還原成本與風險**：僅 1 列回復，0 資料遺失、不影響 `strategy_decision_log`、不影響 L4 推論與其他日期。

---

## 4. Fail-Closed 備案（Option B — 僅當 2.1 唯讀核對失敗時啟用）

若 M1-c 執行 2.1 唯讀核對時發現 **R2 冷封存內容是重標前的 v3 狀態（或封存缺漏）**，核對器會直接回傳 `ok: false` 並拒絕產出 `closure_plan`；此時**禁止**強行將 `2026-11-11` 標為 `success`，改報請 Wei 拍板下列擇一：

- **Option B1（退回重標前矩陣並核對封存關帳）**：使用 12/27 重標前備份，將 `2026-11-11` 的線上 `strategy_label_matrix_v4`、`strategy_label_matrix_runs_v4`、`selection_reference_snapshots_v1` 退回 v3，並以 R2 封存的 v3 `strategy_decision_log` 重算 `strategy_learning_daily_stats`（不動已放行的 `strategy_decision_log`），再重跑 2.1 唯讀核對（`requireNeutralRelabelStamp: false`）通過後單列關帳。
- **Option B2（保留 `pending`、等待人工審查）**：維持現狀並由 `auditFormalStrategyEvidenceFrontier` 持續回報 `formal_ledger_pending_past_released_floor(已過放行界線，無法自動補建;floor=2026-11-13)`，不放寬任何關帳檢查。

---

## 5. 對應測試證據

`worker/src/lib/card1036RebuildRetentionFrontier.test.ts` 已在 `:memory:` SQLite + 模擬 R2 冷封存環境下驗證：
1. `auditReleasedPendingEvidenceClosure` 全程包覆在 `createReadOnlyD1Database` 下（`d1BlockedWrites === 0`，確認 0 寫入）；
2. 線上矩陣、參考快照、daily stats、PIT 政策與 R2 封存 `strategy_decision_log`（含 SHA-256 與 `learning_retention_releases_v1` 收據）100% 一致時，產出精確 1 列 `closure_plan` 與 `rollback_plan`，套用於測試 DB 後 `auditFormalStrategyEvidenceFrontier` 由紅轉綠，套用 `rollback_plan` 後原列逐欄回復一致；
3. 任一核對失敗（封存仍為重標前數值、缺列、daily stats 飄移、R2 checksum 被竄改、缺少放行收據、日期未過界線）均 fail-closed 回傳 `ok: false, closure_plan: null`；
4. 靜態掃描確認 `strategyEvidenceReleasedPendingRecovery` 未被任何線上 route、orchestrator、cron 或 migration 匯入，保證上線後絕不自動修改 `2026-11-11`。
