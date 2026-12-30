# Card #1036 — 2026-11-11 證據帳本恢復提案（Proposal Only，未自動套用）

> **狀態**：提案待 M1-c 執行唯讀核對 CLI 並轉交 Wei 拍板。**本 PR 上線後不會自動修改任何 `2026-11-11` 正式資料，Wei 同意前不可以有任何寫入**；所有自動化變更僅防止未來重標或補建失敗日期再次卡在保留期界線之前。

---

## 1. 背景與現況依據

1. **事件經過（2026-12-27 ~ 2026-12-28）**：
   - Card #232 第一批於 2026-12-27 重標 6 個歷史中性日（含 `2026-11-11`）。
   - `runStrategyNeutralRelabelForDate`（`worker/src/lib/strategyNeutralRelabel.ts`）已完成 `2026-11-11` 的以下正式更新並通過 parity 檢查：
     - `strategy_label_matrix_v4` 與 `strategy_label_matrix_runs_v4` 更新為 `strategy-labeler-v4-neutral-sentiment-v1`（含 `summary_*` 與 `challenger_affinity_version = 'strategy-threshold-margin-affinity-v2'`）；
     - `selection_reference_snapshots_v1` 更新 `strategy_labeler_version = 'strategy-labeler-v4-neutral-sentiment-v1'`；
     - `strategy_decision_log` 更新 Strategy 0193 欄位與 `evidence_json.neutral_relabel` 稽核章；
     - `assertCanonicalStrategyDecisionGridParity` 驗證通過；
     - `materializeStrategyDecisionDailyStats` 與 `refreshStrategyLearningHeads` 完成重算；
     - `strategy_evidence_rebuild_runs_v5` 將 `signal_date = '2026-11-11'` 設為 `status = 'pending'`，等待隔日盤後鏈的 `rebuildHistoricalStrategyEvidenceV5` 關帳。
   - 但在 2026-12-28 `strategy-learning` 執行（14:38）之前，`retention-hot-window-drain-decision-log`（每日 TW 16:07–17:52，45 日熱窗）於 12/27 晚間與 12/28 歸檔並刪除 `2026-11-11` 的 `strategy_decision_log`，同時在 `learning_retention_releases_v1` 寫入不可逆的放行界線（12/28 當時推進至 `released-floor:strategy_decision_log:2026-11-13`，後續每日清理仍會持續往前推進，操作時一律以當下實查的 `<current_released_floor>` 為準）。
   - 因 `'2026-11-11' < <current_released_floor>`，`rebuildHistoricalStrategyEvidenceV5`（`worker/src/lib/strategyLearning.ts`）跳過界線前日期，導致 `strategy_evidence_rebuild_runs_v5` 的 `2026-11-11` 永遠停在 `pending`，使 `auditFormalStrategyEvidenceFrontier`（`worker/src/lib/eveningChainEvidenceClosure.ts`）每日報錯。

2. **為何可以不重寫 `strategy_decision_log`、也不動 `0079` 觸發器與放行界線就安全恢復**：
   - 在 `rebuildHistoricalStrategyEvidenceV5` 流程中，若某日期的 `strategy_label_matrix_runs_v4` / `strategy_label_matrix_v4` / `selection_reference_snapshots_v1` 已完整具備 `strategy-labeler-v4-neutral-sentiment-v1` 與 `strategy-threshold-margin-affinity-v2`（`projectedExistingMatrix = true` 且 `frozenProjectionComplete = true`），且 `strategy_decision_log` 已全數符合 `strategy-evaluation-v2`，V5 重建**不會改寫任何一列** `strategy_label_matrix_v4`、`selection_reference_snapshots_v1` 或 `strategy_decision_log`；它實際只做核對、`strategy_learning_daily_stats` 重算，以及將 `strategy_evidence_rebuild_runs_v5` 該列標為 `success`。
   - `2026-11-11` 的 `strategy_label_matrix_v4`、`strategy_label_matrix_runs_v4`、`selection_reference_snapshots_v1`、`strategy_learning_daily_stats`、`strategy_production_policy_history_v1` 目前**全數仍在線（hot D1）**。
   - `2026-11-11` 被清除的 `strategy_decision_log` 已完整封存在 R2 冷封存（`domain = 'retention_learning_lineage_v1_strategy_decision_log'`，`schema_version = 'd1-retention-hot-window-drain-v1'`），每塊均有 `ops.run_artifacts` 的 SHA-256 校驗與 `learning_retention_releases_v1` 原子放行收據，可由既有唯讀冷讀取器 `archivedLearningRows`（`worker/src/lib/retentionLearningColdReader.ts`）驗證讀回。

---

## 2. 推薦方案（Option A）：唯讀核對線上矩陣＋R2 冷封存後，單列關帳 `strategy_evidence_rebuild_runs_v5`

### 2.1 執行前唯讀核對（M1-c 執行，0 寫入，Wei 同意前禁止寫入）

M1-c 使用本 PR 提供的可執行唯讀 CLI（沿用 `worker/scripts/dryrun-strategy-neutral-relabel.ts` 的嚴格唯讀包裝與 TW 01:00–07:00 凍結窗護欄，所有非 `SELECT` SQL、D1 `run/batch/exec`、R2 `put/delete/list`、KV / Queue 寫入均 fail-closed 拒絕）：

```bash
cd worker && npx tsx scripts/verify-released-pending-evidence-recovery.ts \
  --date 2026-11-11 \
  --r2-transport cf-api \
  --out ../.claude-scratch/m1c/card-1036/verify_20261111.json \
  --md-out ../.claude-scratch/m1c/card-1036/verify_20261111.md
```

CLI 內部呼叫 `auditReleasedPendingEvidenceClosure`（`worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts`，**未接上任何線上 route/cron/queue，僅供 M1-c 離線核對與單元測試使用**）針對 `signalDate = '2026-11-11'` 逐項查驗，**任何一項失敗即中止（fail-closed）**：

1. **放行界線與帳本狀態**：
   - `learning_retention_releases_v1` 的 `strategy_decision_log:released_floor` 可讀且 `'2026-11-11' < floor`；
   - `strategy_evidence_rebuild_runs_v5` 存在 `signal_date = '2026-11-11'` 且 `status = 'pending'`。
2. **Canonical Head 與線上矩陣完整性**：
   - `ops.canonical_run_heads` 存在 `screener:2026-11-11:TW:production:market_screener` → `producer_run_id`；
   - `strategy_label_matrix_runs_v4` 為 `status = 'ready'`、`labeler_version = 'strategy-labeler-v4-neutral-sentiment-v1'`、`expected_cell_count = persisted_cell_count = reference_candidate_count * strategy_count > 0`；
   - `selection_reference_snapshots_v1`（`hard_gate_passed = 1`）列數等於 `reference_candidate_count`，且每列的 `strategy_labeler_version`、`strategy_registry_checksum`、`feature_contract_version`、`strategy_challenger_affinity_version` 均一致；
   - `strategy_label_matrix_v4` 全部 cell 數量等於 `expected_cell_count`，每列 `labeler_version` / `strategy_registry_checksum` / `reference_contract_version` / `challenger_affinity_version` 一致，且 `matched_rows > 0`、`threshold_evidence_rows = matched_rows`、`projected_threshold_rows = matched_rows`。
3. **R2 冷封存 `strategy_decision_log` 逐格核對**：
   - 透過 `archivedLearningRows` 讀回 `2026-11-11` 全數封存列，強制驗證每個 R2 物件的 `byte_size`、SHA-256 checksum 與 `learning_retention_releases_v1` 放行收據；
   - 過濾 `hard_gate_passed = 1` 標的後，封存列數必須與 `expected_cell_count` 100% 相等（0 缺漏、0 重複）；
   - 每個 `(symbol, strategy_id, strategy_version)` 的 `evaluation_contract_version = 'strategy-evaluation-v2'`，且 `evaluable`、`evaluability_status`、`unavailable_reason`、`matched`、`strategy_status` 與線上 `strategy_label_matrix_v4` **100% 逐格相等**；
   - Strategy 0193（`alpha_miner_pymoo_nsga3_novelty_0193`）每一列封存資料的 `evidence_json.neutral_relabel.to_labeler` 均為 `'strategy-labeler-v4-neutral-sentiment-v1'`（**證明 R2 封存發生在重標完成之後，而非重標之前**）。
4. **線上 `strategy_learning_daily_stats` 核對**：
   - 以 R2 封存的 `strategy_decision_log` 依 `(strategy_id, strategy_version)` 聚合 `decisions`、`evaluable_decisions`、`unavailable_decisions`、`matched`；
   - 與線上 `strategy_learning_daily_stats`（`date = '2026-11-11'` 且 `decision_contract_version = 'strategy-evaluation-v2'`）比對必須 **100% 一致**（證明不需改寫 daily stats）。
5. **PIT 生產權重政策譜系核對**：
   - 透過 `loadStrategyProductionPolicyForHistoricalReconstructionBefore(learningDb, '2026-11-11', strategyIds)` 取得 `knowledge_cutoff_date < '2026-11-11'` 的 `active` 政策，並確認 `strategy_production_policy_history_v1` 有唯一 `status = 'active'` 對應列。

### 2.2 會修改哪些資料表與列（精確影響範圍，限 Wei 明示核准後執行）

| Domain / Table | 影響列數 | 變更內容 |
| --- | ---: | --- |
| `learning.strategy_evidence_rebuild_runs_v5` | **1 列**（`WHERE signal_date = '2026-11-11' AND status = 'pending' AND updated_at = '<pre_change_updated_at>'`） | 依唯讀核對產出之 `closure_plan.set` 將 `status` 由 `'pending'` 更新為 `'success'`，並填入已核對之 `candidate_count`、`strategy_count`、`decision_rows`、`evaluable_rows`、`unavailable_rows`、`matrix_rows`、`source_checksum`、`labeler_version = 'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1'`（對應 `STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION`）、`evaluation_contract_version = 'strategy-evaluation-v2'`、`producer_run_id`、`source_reference_contract_version`、`production_policy_id`、`production_policy_knowledge_cutoff_date`、`production_policy_checksum`、`production_policy_source_contract`、`blocker_reason = NULL`、`updated_at = CURRENT_TIMESTAMP`。必須驗證 `changes = 1`；若 `changes = 0` 代表期間有其他更新介入，立即中止。 |
| `learning.strategy_decision_log` | **0 列** | 不修改、不補插、不動 `0079` 觸發器。 |
| `learning.learning_retention_releases_v1` | **0 列** | 保持不可變放行界線（依執行當下實查之 `<current_released_floor>`，例如 `>= 2026-11-13`，每日清理後會往前推進）原樣不動。 |
| `learning.strategy_label_matrix_v4` / `strategy_label_matrix_runs_v4` / `selection_reference_snapshots_v1` | **0 列** | 線上已是核對通過的 `strategy-labeler-v4-neutral-sentiment-v1` 完整資料。 |
| `learning.strategy_learning_daily_stats` / `strategy_learning_heads` | **0 列** | 唯讀核對確認已與封存決策列 100% 一致。 |

#### 2.2.1 D1 套用 SQL（限 2027-01-09 Cloud SQL 切換前、且取得 Wei 明示核准與 2.1 唯讀核對 `ok: true` 後執行）

> **執行時段限制**：人工執行套用與還原時，請避開台灣時間 `01:00–07:00`（夜間重標與熱窗清理時段），並避開 `14:38` 起的盤後策略學習窗口。

M1-c 先依第 3 節固定 19 欄 `SELECT` 留存執行前快照並驗證 `sha256:<hex>` 等於 `rollback_plan.pre_change_row_sha256`，再以 `verify_20261111.json` 產出之 `closure_plan.set` 與 `closure_plan.where.expected_updated_at`（`<pre_change_updated_at>`）執行單列參數化 CAS 更新（**不可手填估算值，必須 100% 取自 `closure_plan.set`**）：

```sql
-- D1 learning database (wrangler / D1 REST parameterized bind)
-- Bind order (?1..?18):
--   1.  closure_plan.set.candidate_count
--   2.  closure_plan.set.strategy_count
--   3.  closure_plan.set.decision_rows
--   4.  closure_plan.set.evaluable_rows
--   5.  closure_plan.set.unavailable_rows
--   6.  closure_plan.set.matrix_rows
--   7.  closure_plan.set.source_checksum
--   8.  closure_plan.set.labeler_version  ('strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1')
--   9.  closure_plan.set.evaluation_contract_version  ('strategy-evaluation-v2')
--   10. closure_plan.set.producer_run_id
--   11. closure_plan.set.source_reference_contract_version
--   12. closure_plan.set.production_policy_id
--   13. closure_plan.set.production_policy_knowledge_cutoff_date
--   14. closure_plan.set.production_policy_checksum
--   15. closure_plan.set.production_policy_source_contract
--   16. closure_plan.where.signal_date  ('2026-11-11')
--   17. closure_plan.where.expected_status  ('pending')
--   18. closure_plan.where.expected_updated_at  (<pre_change_updated_at>)
UPDATE strategy_evidence_rebuild_runs_v5
   SET status = 'success',
       candidate_count = ?1,
       strategy_count = ?2,
       decision_rows = ?3,
       evaluable_rows = ?4,
       unavailable_rows = ?5,
       matrix_rows = ?6,
       source_checksum = ?7,
       labeler_version = ?8,
       evaluation_contract_version = ?9,
       producer_run_id = ?10,
       source_reference_contract_version = ?11,
       production_policy_id = ?12,
       production_policy_knowledge_cutoff_date = ?13,
       production_policy_checksum = ?14,
       production_policy_source_contract = ?15,
       blocker_reason = NULL,
       updated_at = CURRENT_TIMESTAMP
 WHERE signal_date = ?16
   AND status = ?17
   AND updated_at = ?18;
```

- **必要檢查**：`meta.changes` 必須嚴格等於 `1`；若 `changes = 0` 代表執行前快照到套用之間該列已被改寫，立即中止並重新執行 2.1 唯讀核對。

> **Cloud SQL 同步步驟（僅適用 2027-01-09 切換前、D1 為主庫且 Cloud SQL learning mirror 啟用時；必須標整張表，沒有單列 `mark-dirty`）**：
> `strategy_evidence_rebuild_runs_v5` 在 `ml-controller/pg_mirror/catchup_class.json` 屬於 `updated_at` 增量補抄表，且現有 `scripts/cloudsql/pg_mirror_activate.py mark-dirty` 僅支援**整張表**標記（不支援單列或 `--window`）。若執行當下仍以 D1 為主庫且 Cloud SQL learning mirror 已啟用，完成 D1 單列更新後，M1-c 必須執行：
> 1. 整張表標記：`python3 scripts/cloudsql/pg_mirror_activate.py mark-dirty --table strategy_evidence_rebuild_runs_v5 --execute`；
> 2. 執行 Cloud SQL 補抄與對帳（reconcile）；
> 3. 讀回 D1 與 Cloud SQL 兩端的 `strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'`，確認 19 欄全數 100% 一致。

### 2.3 執行後讀回驗證（M1-c 執行）

1. 以第 3 節相同的固定 19 欄 `SELECT` 讀回 `learning.strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'`，確認 `status = 'success'`、所有欄位與 `closure_plan.set` 完全一致，並**記錄寫入後的 `updated_at` 值（`<applied_updated_at>`）** 供還原 CAS 條件使用；
2. 若仍於 D1 主庫階段且 Cloud SQL learning mirror 已啟用，完成上述整張表 `mark-dirty`、對帳並讀回 Cloud SQL 該列確認一致；
3. 執行唯讀 `auditFormalStrategyEvidenceFrontier`（或下一次盤後鏈 `evening-closure` / `strategy-learning`），確認 `2026-11-11` 出現在 `readyDates`、不再出現於 `backlog`。

### 2.4 若於 2027-01-09 Cloud SQL 切換後才執行（PostgreSQL `learning` schema 寫法）

> **執行時段限制**：請同樣避開台灣時間 `01:00–07:00` 與 `14:38` 起的盤後策略學習窗口。

若 Wei 核准並安排在 **2027-01-09 Cloud SQL 正式切換後**（Cloud SQL PostgreSQL 為主庫、D1 learning 停止寫入）才執行本案，操作對象改為 Cloud SQL `learning.strategy_evidence_rebuild_runs_v5`，**不再對 D1 寫入、亦不需跑 `pg_mirror_activate.py mark-dirty`**：

1. **執行前固定 19 欄快照（PostgreSQL）**：
   ```sql
   SELECT signal_date, status, candidate_count, strategy_count, decision_rows,
          evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
          evaluation_contract_version, source_checksum, producer_run_id,
          source_reference_contract_version, production_policy_id,
          production_policy_knowledge_cutoff_date, production_policy_checksum,
          production_policy_source_contract, blocker_reason, updated_at
     FROM learning.strategy_evidence_rebuild_runs_v5
    WHERE signal_date = '2026-11-11'
    LIMIT 1;
   ```
   依第 3 節規則以固定 19 欄緊湊 JSON 計算 `sha256:<64-hex>`，確認與唯讀核對產出之 `rollback_plan.pre_change_row_sha256` 一致（並以當下實查的 `learning.learning_retention_releases_v1` 界線 `<current_released_floor>` 為準，不寫死 `2026-11-13`）。
2. **PostgreSQL 單列參數化套用 SQL（交易內鎖列＋CAS＋`RETURNING`）**：
   ```sql
   BEGIN;
   SET LOCAL lock_timeout = '5s';
   -- $1..$18 對應 2.2.1 相同順序（$1..$15 = closure_plan.set，
   -- $16 = '2026-11-11'，$17 = 'pending'，$18 = <pre_change_updated_at>）
   UPDATE learning.strategy_evidence_rebuild_runs_v5
      SET status = 'success',
          candidate_count = $1,
          strategy_count = $2,
          decision_rows = $3,
          evaluable_rows = $4,
          unavailable_rows = $5,
          matrix_rows = $6,
          source_checksum = $7,
          labeler_version = $8,
          evaluation_contract_version = $9,
          producer_run_id = $10,
          source_reference_contract_version = $11,
          production_policy_id = $12,
          production_policy_knowledge_cutoff_date = $13,
          production_policy_checksum = $14,
          production_policy_source_contract = $15,
          blocker_reason = NULL,
          updated_at = to_char(NOW() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    WHERE signal_date = $16
      AND status = $17
      AND updated_at = $18
   RETURNING signal_date, status, updated_at;
   -- 確認回傳嚴格 1 列並記下 <applied_updated_at> 後再 COMMIT；若 0 列則 ROLLBACK 中止。
   COMMIT;
   ```
3. **PostgreSQL 讀回驗證**：以步驟 1 的固定 19 欄 `SELECT` 讀回 `learning.strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'` 確認所有欄位一致，並確認盤後鏈 `auditFormalStrategyEvidenceFrontier` 轉綠。

---

## 3. 還原做法（Rollback Plan）

> **執行時段限制**：執行還原 SQL 時請同樣避開台灣時間 `01:00–07:00` 與 `14:38` 起的盤後策略學習窗口。

1. **執行前快照與 SHA-256 規格（禁止用 `SELECT *`）**：
   - D1 `strategy_evidence_rebuild_runs_v5` 歷經多次 `ALTER TABLE` migration，資料表實體欄位順序與核對程式不同，**不可使用 `SELECT *`**。
   - M1-c 在套用更新前，必須使用與 `auditReleasedPendingEvidenceClosure` / `serializeRebuildLedgerRowSnapshot`（`worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts`）完全相同的**固定 19 欄順序**：
     ```sql
     SELECT signal_date, status, candidate_count, strategy_count, decision_rows,
            evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
            evaluation_contract_version, source_checksum, producer_run_id,
            source_reference_contract_version, production_policy_id,
            production_policy_knowledge_cutoff_date, production_policy_checksum,
            production_policy_source_contract, blocker_reason, updated_at
       FROM strategy_evidence_rebuild_runs_v5
      WHERE signal_date = '2026-11-11'
      LIMIT 1;
     ```
   - **序列化與雜湊方式**：取單列物件（鍵名與順序固定為上述 19 欄），以緊湊 UTF-8 JSON（等同 JavaScript `JSON.stringify(row)`，無縮排空白、無結尾換行；或 Python `json.dumps(row, ensure_ascii=False, separators=(",", ":"))`）計算 SHA-256 後加上 `sha256:` 前綴（格式為 `sha256:<64位小寫hex>`，等同 `sha256Text(serializeRebuildLedgerRowSnapshot(row))` 或 Python `f"sha256:{hashlib.sha256(raw.encode('utf-8')).hexdigest()}"`），該字串即與核對輸出之 `rollback_plan.pre_change_row_sha256` 100% 一致。
   - 同時保留核對輸出的 `rollback_plan.restore_fields`（含原 `updated_at = <pre_change_updated_at>`）與步驟 2.3（或 2.4）讀回的 `<applied_updated_at>`。

2. **還原步驟（含 CAS 防覆寫保護）**：
   - `strategy_evidence_rebuild_runs_v5` 無不可變觸發器限制；若需撤回關帳，對主庫執行帶 CAS 條件的單列參數化更新，**`WHERE` 必須同時鎖定 `signal_date`、`status = 'success'` 與我們剛寫入的 `updated_at = '<applied_updated_at>'`**，避免蓋掉期間他人的後續更新：
   - **D1 寫法（2027-01-09 切換前）**：
     ```sql
     UPDATE strategy_evidence_rebuild_runs_v5
        SET status = ?, candidate_count = ?, strategy_count = ?, decision_rows = ?,
            evaluable_rows = ?, unavailable_rows = ?, matrix_rows = ?, labeler_version = ?,
            evaluation_contract_version = ?, source_checksum = ?, producer_run_id = ?,
            source_reference_contract_version = ?, production_policy_id = ?,
            production_policy_knowledge_cutoff_date = ?, production_policy_checksum = ?,
            production_policy_source_contract = ?, blocker_reason = ?, updated_at = ?
      WHERE signal_date = '2026-11-11'
        AND status = 'success'
        AND updated_at = '<applied_updated_at>';
     ```
   - **Cloud SQL PostgreSQL 寫法（2027-01-09 切換後）**：
     ```sql
     BEGIN;
     SET LOCAL lock_timeout = '5s';
     UPDATE learning.strategy_evidence_rebuild_runs_v5
        SET status = $1, candidate_count = $2, strategy_count = $3, decision_rows = $4,
            evaluable_rows = $5, unavailable_rows = $6, matrix_rows = $7, labeler_version = $8,
            evaluation_contract_version = $9, source_checksum = $10, producer_run_id = $11,
            source_reference_contract_version = $12, production_policy_id = $13,
            production_policy_knowledge_cutoff_date = $14, production_policy_checksum = $15,
            production_policy_source_contract = $16, blocker_reason = $17, updated_at = $18
      WHERE signal_date = '2026-11-11'
        AND status = 'success'
        AND updated_at = $19
     RETURNING signal_date, status, updated_at;
     -- 確認回傳嚴格 1 列後再 COMMIT；若 0 列則 ROLLBACK 中止。
     COMMIT;
     ```
   - 必須驗證影響列數嚴格等於 `1`（D1 `changes = 1` / PG `RETURNING` 1 列；若為 `0`，代表該列已被其他作業改寫，立即中止並人工檢查）。
   - 以步驟 1 相同的固定 19 欄 `SELECT` 讀回該列，以相同緊湊 UTF-8 JSON 計算 `sha256:<64位小寫hex>`，確認 100% 等於 `rollback_plan.pre_change_row_sha256`。
   - **Cloud SQL 同步（僅適用 2027-01-09 切換前、D1 為主庫且 mirror 啟用時；還原後不可靠增量補抄）**：
     - 因為還原會將 `updated_at` 寫回較舊的 `<pre_change_updated_at>`，而 Cloud SQL 對 `strategy_evidence_rebuild_runs_v5` 的日常補抄是依 `updated_at` 增量（`ml-controller/pg_mirror/catchup_class.json`），較舊的 `updated_at` **不會被增量補抄抓到**，會導致 Cloud SQL 停留在 `success`。
     - 因此若仍處於 D1 主庫＋Cloud SQL learning mirror 啟用階段，還原 D1 後**必須**執行整張表 `mark-dirty`：
       `python3 scripts/cloudsql/pg_mirror_activate.py mark-dirty --table strategy_evidence_rebuild_runs_v5 --execute`
       再執行補抄／對帳，並讀回 D1 與 Cloud SQL 兩端的 `signal_date = '2026-11-11'` 單列，確認兩端皆回到 `status = 'pending'` 且 19 欄完全一致。（若已於 2027-01-09 切換至 Cloud SQL 主庫，直接對 Cloud SQL 還原即可，不需 `mark-dirty`。）

3. **還原成本與風險**：僅 1 列回復，0 資料遺失、不影響 `strategy_decision_log`、不影響 L4 推論與其他日期。

---

## 4. Fail-Closed 備案（Option B — 僅當 2.1 唯讀核對失敗時啟用）

若 M1-c 執行 2.1 唯讀核對 CLI 時發現 **R2 冷封存內容是重標前的 `strategy-labeler-v3-regime-veto-counterfactual-v1`（v3）狀態或封存缺漏**，核對器會直接回傳 `ok: false` 並拒絕產出 `closure_plan`；此時**禁止**強行將 `2026-11-11` 標為 `success`，改報請 Wei 拍板下列擇一：

- **Option B1（退回重標前矩陣並以冷封存重算 daily stats 後關帳）— 目前沒有工具，要另外開卡**：
  - 現有還原工具（`runStrategyNeutralRestoreForDate`）受安全護欄保護，會直接拒絕已過放行界線的日期；且現有 `materializeStrategyDecisionDailyStats` 依賴讀取熱窗（hot D1）的 `strategy_decision_log`，而 `2026-11-11` 的熱窗決策紀錄已歸檔刪除、受 `0079` 不可變觸發器保護不可再插回。
  - 若需走此路徑，**目前沒有現成工具，必須另外開卡**設計並審查「界線前矩陣還原＋冷封存 daily stats 重建」離線流程，經 Wei 核准後才能執行。
- **Option B2（保留 `pending`、等待人工審查）**：維持現狀並由 `auditFormalStrategyEvidenceFrontier` 持續回報 `formal_ledger_pending_past_released_floor(已過放行界線，無法自動補建;floor=<current_released_floor>)`（`<current_released_floor>` 隨每日清理動態往前推進，例如 12/28 為 `2026-11-13`），不放寬任何關帳檢查。

---

## 5. 對應測試與工具證據

1. **可執行唯讀核對 CLI**：`worker/scripts/verify-released-pending-evidence-recovery.ts`（複用 `dryrun-strategy-neutral-relabel.ts` 嚴格唯讀包裝與 TW 01:00–07:00 凍結窗護欄；未接上任何線上 route/cron/queue，Wei 同意前 0 寫入）。
2. **`worker/src/lib/card1036RebuildRetentionFrontier.test.ts`** 已在 `:memory:` SQLite + 模擬 R2 冷封存環境下驗證：
   - `auditReleasedPendingEvidenceClosure` 與 `runLocalReleasedPendingRecoveryVerify` 全程包覆在 `createReadOnlyD1Database` / `createReadOnlyR2Bucket` 下（`d1BlockedWrites === 0`、`r2BlockedWrites === 0`，確認 0 寫入）；
   - 線上矩陣、參考快照、daily stats、PIT 政策與 R2 封存 `strategy_decision_log`（含 SHA-256、`learning_retention_releases_v1` 收據與 Strategy 0193 `strategy-labeler-v4-neutral-sentiment-v1` 重標章）100% 一致時，產出精確 1 列 `closure_plan`（含 `expected_updated_at` CAS 條件與 `strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1`）與 `rollback_plan`（含 `expected_status = 'success'` 與 `<applied_updated_at>` CAS 條件），套用於測試 DB 後 `auditFormalStrategyEvidenceFrontier` 由紅轉綠，套用 `rollback_plan` 後固定 19 欄讀回 SHA-256 與 `pre_change_row_sha256` 100% 一致；
   - 任一核對失敗（缺少 Strategy 0193 重標章、封存數值不符、缺列、daily stats 飄移、R2 checksum 被竄改、缺少放行收據、日期未過界線）均 fail-closed 回傳 `ok: false, closure_plan: null`；
   - 靜態掃描確認 `strategyEvidenceReleasedPendingRecovery` 未被任何線上 route、orchestrator、cron 或 migration 匯入，保證上線後絕不自動修改 `2026-11-11`。
