# R33 Colab Mac Poller 獨立使用者安裝與隔離驗收 Runbook（F4 / Wei 2026-12-16 AQ）

> **安全邊界與責任分工**
> - 本 Runbook 落實 Wei 2026-12-16 AQ（F4）決策：**poller 改於專用的非 admin macOS 使用者（以下以 `r33poller` 為例）下執行**。
> - **建立 macOS 使用者、設定密碼、登入寫入 Keychain 與外部 CLI 登入一律由 Wei 親自執行**；任何 AI agent / M1-c **嚴禁**建立帳號或觸碰密碼。
> - 主帳號（agent 執行帳號）與 `r33poller` **不共用 Keychain、不共用可寫目錄**；兩者僅透過 GCS 交換 `oof_request.json`、`full_fit_request.json`、`external_heartbeat.json` 等檔案。
> - **時程防線**：須於 12/22 G-B5 前完成獨立使用者安裝與驗收；若未完成，12/22 G-B5 降級僅執行 `--dry-run`（0 CU）。

---

## 目錄與權限配置總覽

| 項目 | 建議路徑 | 擁有者 | 權限 | 說明 |
|---|---|---|---|---|
| LaunchDaemon plist | `/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist` | `root:wheel` | `0644` | 含 `UserName=r33poller`、`Umask=63`（`0077`）；launchd 拒絕 group/world 可寫 |
| Poller 專用程式碼樹 | `/Users/r33poller/stockvision-poller-wt` | `r33poller:staff` | `0700` | 專用 detached worktree，固定於 `origin/main`（禁止指向主 checkout） |
| 虛擬環境（venv） | `/Users/r33poller/.venv-r33-poller` | `r33poller:staff` | `0700` | 僅供 poller / C3 worker 執行 |
| 非機密設定檔 | `/Users/r33poller/.config/stockvision/r33_colab_poller.json` | `r33poller:staff` | `0600` | 含 `expected_user`、`forbidden_users`、`runs_root`、`repo_root` 等（**0 secret**） |
| 授權狀態檔目錄 | `/Users/r33poller/.local/state/stockvision/` | `r33poller:staff` | `0700` | `r33_colab_poller_state.json` 及 `.lock` 為 `0600` |
| Log 目錄 | `/Users/r33poller/.local/state/stockvision/logs/` | `r33poller:staff` | `0700` | LaunchDaemon stdout/stderr（全經紅acted filter） |
| FireCuda runs 目錄 | `/Volumes/FireCuda/r33-colab-poller/runs` | `r33poller:staff` | `0700` | 存放 C3 stage inputs / outbox / `session_state.json`，主帳號不可讀寫 |
| 專屬 Keychain | `/Users/r33poller/Library/Keychains/login.keychain-db` | `r33poller:staff` | `0600` | 僅存 `totp-secret`、`discord-webhook-url`、`gcs-models-bucket` |

> **FireCuda 權限提示**：外接磁碟預設可能啟用「忽略此卷宗上的所有權（Ignore ownership on this volume）」。若使用 FireCuda 存放 `runs_root`，請確認卷宗所有權未被忽略（`diskutil info /Volumes/FireCuda | grep -i owner`），否則改放於 `/Users/r33poller/r33-colab-runs` 或先啟用卷宗所有權，以確保主帳號無法讀寫 `runs_root`。

---

## Phase 1：由 Wei 親自執行（帳號、密碼、Keychain、外部 CLI 登入）

> **注意：此階段完全由 Wei 本人在本機 GUI／終端機操作，agent 不得代執行。**

### 1.1 建立專用非 admin macOS 使用者（Standard 帳號）
1. 開啟 **System Settings → Users & Groups → Add User...**。
2. 設定：
   - **New User**：選擇 **Standard**（**絕對不可選 Administrator**）。
   - **Account Name**：`r33poller`（或其他約定之非 admin 帳號名稱）。
   - **Password**：由 Wei 親自設定強密碼。
3. 驗證該帳號非管理員：
   ```bash
   dseditgroup -o checkmember -m r33poller admin
   # 預期輸出：no r33poller is NOT a member of admin
   ```

### 1.2 切換至 `r33poller` 並建立專屬 Keychain 項目
1. 透過 macOS Fast User Switching（或本機登入畫面）登入 `r33poller` 一次，讓系統建立 `/Users/r33poller/Library/Keychains/login.keychain-db`（權限 `0600`，父目錄 `0700`）。
2. 在 `r33poller` 的終端機寫入三個 Keychain generic password（service 固定為 `com.stockvision.r33-colab-poller`；`-T /usr/bin/security` 允許 `r33poller` 下的 `/usr/bin/security` 無互動讀回，且 Keychain 檔權限為 `r33poller` 獨佔）：
   ```bash
   # 在 r33poller 帳號下執行（以 read -s 避免進入 shell history）
   KC="/Users/r33poller/Library/Keychains/login.keychain-db"
   SVC="com.stockvision.r33-colab-poller"

   read -s -p "Base32 TOTP secret: " VAL && echo
   /usr/bin/security add-generic-password -U -s "$SVC" -a "totp-secret" -w "$VAL" -T /usr/bin/security "$KC"
   unset VAL

   read -s -p "Discord webhook URL (https://...): " VAL && echo
   /usr/bin/security add-generic-password -U -s "$SVC" -a "discord-webhook-url" -w "$VAL" -T /usr/bin/security "$KC"
   unset VAL

   read -s -p "GCS models bucket name: " VAL && echo
   /usr/bin/security add-generic-password -U -s "$SVC" -a "gcs-models-bucket" -w "$VAL" -T /usr/bin/security "$KC"
   unset VAL
   ```
3. 確認 `r33poller` 的 `login.keychain-db` 不會因閒置自動上鎖（否則 headless LaunchDaemon 5 分鐘巡檢時會讀不到）：
   ```bash
   # 在 r33poller 帳號下執行：關閉自動鎖定逾時（檔案仍受 Unix 0600 + r33poller 獨佔保護）
   /usr/bin/security set-keychain-settings "$KC"
   chmod 700 /Users/r33poller/Library/Keychains
   chmod 600 "$KC"
   ```
   > **開機重啟後說明**：macOS 重開機後，若採 LaunchDaemon 且 `r33poller` 尚未登入 GUI，加密的 `login.keychain-db` 會處於鎖定狀態。解決方式擇一：
   > - **建議（LaunchDaemon + 開機後登入一次 `r33poller` 或獨立專用 keychain）**：重開機後 Wei 以 Fast User Switching 解鎖一次 `r33poller`；或為 `r33poller` 建一個獨立 `r33-poller.keychain-db`（`0600` 歸 `r33poller:staff`）並將 `--keychain-path` 指向該檔。
   > - **替代方案（Per-User LaunchAgent）**：若偏好維持 GUI 登入態自動解鎖，可改裝於 `/Users/r33poller/Library/LaunchAgents/com.stockvision.r33-colab-poller.plist`（移除 `UserName`/`GroupName` 鍵，改由 `r33poller` session 執行 `launchctl bootstrap gui/$(id -u r33poller) ...`），但前提是重開機後 `r33poller` 需維持登入（可在背景切換回主帳號）。

### 1.3 在 `r33poller` 帳號下完成獨立外部工具登入（不與主帳號共用憑證）
在 `r33poller` 的終端機內完成：
1. **Google Cloud ADC**（供 `google-cloud-storage` 讀 request / prep 與寫 `external_heartbeat.json`）：
   ```bash
   gcloud auth application-default login
   ```
2. **GitHub CLI**（供讀寫 `AngusRepo/stockvision-board` 確認卡）：
   ```bash
   gh auth login
   gh auth status
   ```
3. **官方 `colab` CLI**（安裝於 `/Users/r33poller/.local/bin/colab`）：
   ```bash
   uv tool install colab-cli   # 或依 C3 安裝版本指示
   /Users/r33poller/.local/bin/colab login
   /Users/r33poller/.local/bin/colab usage
   ```
4. 建立 `r33poller` 專用 Python venv（確保與主帳號 venv 完全分離）：
   ```bash
   python3 -m venv /Users/r33poller/.venv-r33-poller
   /Users/r33poller/.venv-r33-poller/bin/pip install --upgrade pip google-cloud-storage
   ```

---

## Phase 2：由 M1-c 執行的安裝與檔案權限設定

> **重要（CR r3 S3）**：
> - `WorkingDirectory` / `repo_root` **必須**是固定在 `origin/main` 的專用 detached worktree（或獨立 clone），**嚴禁**指向會被 agent 切換分支的主 checkout。
> - 產生 plist 時**必須**使用 `plutil -replace`（或 Python `plistlib`），**禁止使用 `sed`**，避免路徑含 `&` / `<` 造成 XML 損毀；代入後必跑 `plutil -lint`。

### 2.1 建立專用程式碼樹與獨佔目錄（僅 `r33poller` 可寫）
```bash
POLLER_USER="r33poller"
POLLER_GROUP="staff"
POLLER_HOME="/Users/${POLLER_USER}"
REPO_URL="<origin repo path or remote URL>"
POLLER_REPO="${POLLER_HOME}/stockvision-poller-wt"
RUNS_ROOT="/Volumes/FireCuda/r33-colab-poller/runs"
CFG_DIR="${POLLER_HOME}/.config/stockvision"
STATE_DIR="${POLLER_HOME}/.local/state/stockvision"
LOG_DIR="${STATE_DIR}/logs"

# 1. 建立固定於 origin/main 的獨立 detached checkout（禁止與主工作區共用）
sudo -u "$POLLER_USER" git clone --no-checkout "$REPO_URL" "$POLLER_REPO"
sudo -u "$POLLER_USER" git -C "$POLLER_REPO" checkout --detach origin/main

# 2. 建立 poller 獨佔資料目錄（全部 0700，歸 r33poller 所有）
sudo install -d -o "$POLLER_USER" -g "$POLLER_GROUP" -m 0700 \
  "$CFG_DIR" "$STATE_DIR" "$LOG_DIR" "$RUNS_ROOT"
sudo chown -R "${POLLER_USER}:${POLLER_GROUP}" "$POLLER_REPO"
sudo chmod 0700 "$POLLER_REPO"
```

### 2.2 建立非機密設定檔（`0600`，不含任何 secret 或 bucket 名稱）
將下列 JSON 寫入 `/Users/r33poller/.config/stockvision/r33_colab_poller.json`（並設為 `r33poller:staff 0600`）：
```json
{
  "board_repo": "AngusRepo/stockvision-board",
  "project_owner": "AngusRepo",
  "project_number": 1,
  "project_id": "<PROJECT_V2_ID>",
  "status_field_id": "<STATUS_FIELD_ID>",
  "todo_status_option_id": "<TODO_OPTION_ID>",
  "done_status_option_id": "<DONE_OPTION_ID>",
  "runs_root": "/Volumes/FireCuda/r33-colab-poller/runs",
  "repo_root": "/Users/r33poller/stockvision-poller-wt",
  "lock_receipt_path": "/Users/r33poller/stockvision-poller-wt/<LOCK_RECEIPT_REL_PATH>",
  "lock_sha256": "<LOCK_SHA256>",
  "shim_sha256": "<SHIM_SHA256>",
  "stage_oof": "monthly_oof",
  "stage_full_fit": "monthly_full_fit",
  "colab_bin": "/Users/r33poller/.local/bin/colab",
  "keychain_path": "/Users/r33poller/Library/Keychains/login.keychain-db",
  "expected_user": "r33poller",
  "forbidden_users": ["angus"],
  "enforce_isolation": true
}
```
> 12 月 Shadow-B 期間，可將 `"stage_oof"` 設為 `"shadow_b"`（對應 §5.4 100 CU 上限），無需改程式碼。

權限鎖定：
```bash
sudo chown "${POLLER_USER}:${POLLER_GROUP}" "${CFG_DIR}/r33_colab_poller.json"
sudo chmod 0600 "${CFG_DIR}/r33_colab_poller.json"
```

### 2.3 使用 `plutil`（非 `sed`）渲染 LaunchDaemon plist 並安裝（`root:wheel 0644`）
```bash
TEMPLATE="${POLLER_REPO}/scripts/r33_colab/poller/com.stockvision.r33-colab-poller.plist.template"
TMP_PLIST="/tmp/com.stockvision.r33-colab-poller.plist"
DST_PLIST="/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist"

cp "$TEMPLATE" "$TMP_PLIST"

plutil -replace UserName -string "r33poller" "$TMP_PLIST"
plutil -replace GroupName -string "staff" "$TMP_PLIST"
plutil -replace WorkingDirectory -string "/Users/r33poller/stockvision-poller-wt" "$TMP_PLIST"
plutil -replace StandardOutPath -string "/Users/r33poller/.local/state/stockvision/logs/r33-colab-poller.out.log" "$TMP_PLIST"
plutil -replace StandardErrorPath -string "/Users/r33poller/.local/state/stockvision/logs/r33-colab-poller.err.log" "$TMP_PLIST"
plutil -replace EnvironmentVariables.HOME -string "/Users/r33poller" "$TMP_PLIST"
plutil -replace EnvironmentVariables.PATH -string "/Users/r33poller/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin" "$TMP_PLIST"

# ProgramArguments 逐項代入（陣列索引對照 plist.template）
plutil -replace ProgramArguments.0 -string "/Users/r33poller/.venv-r33-poller/bin/python" "$TMP_PLIST"
plutil -replace ProgramArguments.5 -string "/Users/r33poller/.config/stockvision/r33_colab_poller.json" "$TMP_PLIST"
plutil -replace ProgramArguments.7 -string "/Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json" "$TMP_PLIST"
plutil -replace ProgramArguments.17 -string "/Users/r33poller/Library/Keychains/login.keychain-db" "$TMP_PLIST"
plutil -replace ProgramArguments.19 -string "r33poller" "$TMP_PLIST"

# 驗證合法 XML 且無殘留 placeholder
plutil -lint "$TMP_PLIST"
! grep -E "__[A-Z0-9_]+__" "$TMP_PLIST"

# 安裝至 LaunchDaemons（強制 root:wheel 0644）並載入
sudo install -o root -g wheel -m 0644 "$TMP_PLIST" "$DST_PLIST"
rm -f "$TMP_PLIST"
sudo launchctl bootout system/com.stockvision.r33-colab-poller 2>/dev/null || true
sudo launchctl bootstrap system "$DST_PLIST"
sudo launchctl print system/com.stockvision.r33-colab-poller | head -n 40
```

---

## Phase 3：隔離驗收與讀回步驟（Wei AQ 必驗項目）

完成安裝後，**必須逐條執行並留存讀回輸出**：

### 3.1 主帳號必讀不到 Keychain（核心隔離驗收）
在**主帳號（agent 執行帳號，非 `r33poller`）**下執行以下兩條指令，**兩條皆必須失敗且 stdout 為空**：

```bash
# 檢查 A：主帳號查詢預設 keychain（不可存在同名項目）
whoami
/usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a totp-secret -w
echo "check_a_exit=$?"
```
**預期輸出**：
```text
security: SecKeychainSearchCopyNext: The specified item could not be found in the keychain.
check_a_exit=44
```

```bash
# 檢查 B：主帳號直接指定 r33poller 的 login.keychain-db（Unix 權限必擋）
/usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a totp-secret -w /Users/r33poller/Library/Keychains/login.keychain-db
echo "check_b_exit=$?"
```
**預期輸出**：`check_b_exit` 為非 0（通常 `50` / `1` / `Permission denied`），且 stdout **完全為空**。

```bash
# 檢查 C：主帳號同樣不可讀到 discord-webhook-url 與 gcs-models-bucket
for acct in discord-webhook-url gcs-models-bucket; do
  /usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a "$acct" -w
  echo "${acct}_exit=$?"
done
```
**預期輸出**：兩者皆回 `exit=44`（item not found），stdout 為空。

### 3.2 帳號權限、plist 與目錄隔離讀回
```bash
# 1. 確認 r33poller 非 admin
dseditgroup -o checkmember -m r33poller admin
# 預期：no r33poller is NOT a member of admin

# 2. 確認 LaunchDaemon plist 屬 root:wheel 0644
stat -f '%Su:%Sg %Mp%Lp %N' /Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist
# 預期：root:wheel 0644 /Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist

# 3. 確認主帳號無法寫入（亦無法列出）poller 程式碼與資料目錄
touch /Users/r33poller/stockvision-poller-wt/.probe 2>&1; echo "repo_write_exit=$?"
touch /Users/r33poller/.local/state/stockvision/.probe 2>&1; echo "state_write_exit=$?"
touch /Volumes/FireCuda/r33-colab-poller/runs/.probe 2>&1; echo "runs_write_exit=$?"
# 預期：全部 Permission denied，exit != 0
```

### 3.3 `r33poller` 自身 dry-run 與 runtime isolation check（0 CU）
```bash
sudo -u r33poller env HOME=/Users/r33poller \
  PATH="/Users/r33poller/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin" \
  /Users/r33poller/.venv-r33-poller/bin/python \
  -m scripts.r33_colab.poller \
  --once --dry-run \
  --config-file /Users/r33poller/.config/stockvision/r33_colab_poller.json \
  --state-path /Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json \
  --keychain-path /Users/r33poller/Library/Keychains/login.keychain-db \
  --expected-user r33poller \
  --enforce-isolation
echo "poller_dry_run_exit=$?"
# 預期：poller_dry_run_exit=0，log 顯示 Poll complete 且 0 secret / 0 bucket 洩漏
```

### 3.4 反向驗證：主帳號直接啟動 poller 必須被 runtime isolation 擋下
```bash
/Users/r33poller/.venv-r33-poller/bin/python -m scripts.r33_colab.poller \
  --once --dry-run \
  --state-path /tmp/r33_probe_state.json \
  --expected-user r33poller \
  --enforce-isolation
echo "main_user_launch_exit=$?"
# 預期：main_user_launch_exit=2（poller_user_mismatch，未觸碰 Keychain / GCS）
```

---

## 日常維運與更新
- **更新程式碼**（限更新至已 merge 的 `origin/main`）：
  ```bash
  sudo -u r33poller git -C /Users/r33poller/stockvision-poller-wt fetch origin main
  sudo -u r33poller git -C /Users/r33poller/stockvision-poller-wt checkout --detach origin/main
  ```
- **人工解鎖鎖卡（S4）**：
  ```bash
  sudo -u r33poller /Users/r33poller/.venv-r33-poller/bin/python \
    -m scripts.r33_colab.poller \
    --state-path /Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json \
    --unlock-card <RUN_KEY>
  ```
- **停止／移除 LaunchDaemon**：
  ```bash
  sudo launchctl bootout system/com.stockvision.r33-colab-poller
  ```
