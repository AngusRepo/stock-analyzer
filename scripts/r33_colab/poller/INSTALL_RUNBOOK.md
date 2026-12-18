# R33 Colab Mac Poller 獨立使用者安裝與隔離驗收 Runbook（F3 / F4 / Wei 2026-12-16 & 12-17 AQ）

> **安全邊界與責任分工**
> - 本 Runbook 落實 Wei 2026-12-16 AQ（F4）與 2026-12-17 AQ 決策：
>   1. **獨立非 admin 使用者**：poller 改於專用的非 admin macOS 使用者（以下以 `r33poller` 為例）下執行，且 Python 3.11+、`gh`、`colab` 皆安裝於主帳號不可寫之路徑（嚴禁使用 `/opt/homebrew` 底下由主帳號擁有的 binary/stdlib）。
>   2. **Keychain 與 `0600` 設定檔分層（Wei 12/17 AQ）**：`r33poller` 的 macOS Keychain **僅存 `totp-secret`**；Discord webhook URL 與 GCS models bucket 名稱改放於 `r33poller` 家目錄底下的專屬 `0600` 設定檔（`r33_colab_poller_secrets.json`）。重開機後若 Keychain 鎖住，poller 每次 tick 探測 TOTP 失敗時立即透過該 `0600` 設定檔發送 Discord 告警（同一次開機只推一次）並將該 tick 標記為 `blocked_keychain_locked`，絕不默默等 36 小時才退回 Modal。
>   3. **權限與 `sudo` 邊界**：**建立使用者、設定密碼、寫入 Keychain / `0600` 機密設定檔、外部 CLI 登入，以及所有 `sudo` / `install` / `launchctl` 指令一律由 Wei 本人在自己的 Terminal 輸入密碼執行**。任何 AI agent / M1-c **沒有、亦絕對不可擁有免密碼 `sudo`**；M1-c 僅負責準備非機密設定範本、以 `render_launchd_plist.py` 產生並驗證 plist（含 `plutil -lint`）及提供執行指令。
> - **時程防線**：須於 12/22 G-B5 前完成獨立使用者安裝與讀回驗收；若未完成，12/22 G-B5 降級僅執行 `--dry-run`（0 CU）。

---

## 目錄與權限配置總覽

| 項目 | 建議路徑 | 擁有者 | 權限 | 說明 |
|---|---|---|---|---|
| LaunchDaemon plist | `/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist` | `root:wheel` | `0644` | 含 `UserName=r33poller`、`Umask=63`（`0077`）；`PATH` 僅限 `/Users/r33poller/.local/bin:/usr/bin:/bin` |
| 隔離 Python 3.11+ 基底 | `/Library/Frameworks/Python.framework/Versions/3.11/bin/python3.11`（python.org pkg）或 `/Users/r33poller/.local/python3.11/` | `root:wheel` 或 `r33poller:staff` | `0755` / `0700` | 必須主帳號不可寫；**嚴禁使用 `/opt/homebrew` Python**（runtime `validate_executable_isolation` 會以 exit 2 拒絕） |
| 隔離外部 CLI | `/Users/r33poller/.local/bin/gh`、`/Users/r33poller/.local/bin/colab` | `r33poller:staff` | `0700` | 安裝於 `r33poller` 家目錄，**嚴禁使用 `/opt/homebrew/bin/gh`** |
| 虛擬環境（venv） | `/Users/r33poller/.venv-r33-poller` | `r33poller:staff` | `0700` | 以上述隔離 Python 3.11+ 建立，僅供 poller / C3 worker 執行 |
| Poller 專用程式碼樹 | `/Users/r33poller/stockvision-poller-wt` | `r33poller:staff` | `0700` | 專用 detached checkout，固定於 `origin/main`（禁止指向主 checkout） |
| 非機密設定檔 | `/Users/r33poller/.config/stockvision/r33_colab_poller.json` | `r33poller:staff` | `0600` | 含 `expected_user`、`forbidden_users`、`runs_root`、`repo_root` 等（**0 secret**） |
| 專屬機密設定檔（Wei 12/17 AQ） | `/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json` | `r33poller:staff` | **`0600`**（精確） | 僅存 `discord_webhook_url` 與 `gcs_models_bucket`；非 `0600` 一律 fail-closed（exit 2）；主帳號不可讀寫 |
| 授權狀態檔目錄 | `/Users/r33poller/.local/state/stockvision/` | `r33poller:staff` | `0700` | `r33_colab_poller_state.json` 及 `.lock` 為 `0600` |
| Log 目錄 | `/Users/r33poller/.local/state/stockvision/logs/` | `r33poller:staff` | `0700` | LaunchDaemon stdout/stderr（全經紅acted filter，0 webhook / 0 bucket / 0 TOTP） |
| FireCuda runs 目錄 | `/Volumes/FireCuda/r33-colab-poller/runs` | `r33poller:staff` | `0700` | 存放 C3 stage inputs / outbox / `session_state.json` / `.r33_colab_runner.lock`，主帳號不可讀寫 |
| 專屬 Keychain | `/Users/r33poller/Library/Keychains/login.keychain-db` | `r33poller:staff` | `0600` | **僅存 `totp-secret`**（不再存放 Discord webhook 或 bucket 名稱） |

> **FireCuda 權限提示**：請確認卷宗所有權已啟用（`diskutil info /Volumes/FireCuda | grep -i owner` 顯示 `Owners: Enabled`），以確保主帳號無法讀寫 `runs_root`。

---

## Phase 1：由 Wei 親自執行（帳號、密碼、Keychain、`0600` 機密設定、隔離執行檔與外部 CLI 登入）

> **注意：此階段完全由 Wei 本人在本機 GUI／終端機操作，任何 agent / M1-c 不得代執行。**

### 1.1 建立專用非 admin macOS 使用者（Standard 帳號）
1. 開啟 **System Settings → Users & Groups → Add User...**。
2. 設定：
   - **New User**：選擇 **Standard**（**絕對不可選 Administrator**）。
   - **Account Name**：`r33poller`。
   - **Password**：由 Wei 親自設定強密碼。
3. 驗證該帳號非管理員：
   ```bash
   dseditgroup -o checkmember -m r33poller admin
   # 預期輸出：no r33poller is NOT a member of admin
   ```

### 1.2 切換至 `r33poller` 並寫入專屬 Keychain（僅存 `totp-secret`，互動式 `-w` 不進 argv）
1. 透過 macOS Fast User Switching 登入 `r33poller` 一次，讓系統建立 `/Users/r33poller/Library/Keychains/login.keychain-db`（權限 `0600`，父目錄 `0700`）。
2. 在 `r33poller` 的終端機寫入 **`totp-secret`（僅此一項）**。**務必將 `-w` 放在指令最後且不帶任何後續值**，由 `/usr/bin/security` 互動式詢問（避免密碼出現在 argv 而被 `ps -axww` 窺視）：
   ```bash
   # 在 r33poller 帳號下執行：先確認預設 keychain 即 r33poller 的 login.keychain-db
   /usr/bin/security default-keychain
   # 預期輸出："/Users/r33poller/Library/Keychains/login.keychain-db"

   # -w 放最後不帶值，互動輸入 Base32 TOTP secret（絕不進 argv / shell history）
   /usr/bin/security add-generic-password -U \
     -s "com.stockvision.r33-colab-poller" \
     -a "totp-secret" \
     -T /usr/bin/security \
     -w
   ```
3. 關閉閒置自動上鎖逾時並鎖緊權限：
   ```bash
   KC="/Users/r33poller/Library/Keychains/login.keychain-db"
   /usr/bin/security set-keychain-settings "$KC"
   chmod 700 /Users/r33poller/Library/Keychains
   chmod 600 "$KC"
   ```
   > **重開機後處理（Wei 12/17 AQ）**：macOS 重開機後，在 `r33poller` 尚未 GUI 登入前 `login.keychain-db` 會處於鎖定狀態。poller 下一個 5 分鐘 tick 探測 TOTP 失敗時，會立即透過 `0600` 設定檔推播 **1 次** Discord 告警（`blocked_keychain_locked`，同一次開機不重複洗版）。請 Wei 以 Fast User Switching 登入 `r33poller` 一次解鎖 Keychain，再依 **Phase 3.5** 確認恢復 `last exit code = 0`。

### 1.3 建立 `r33poller` 專屬 `0600` 機密設定檔（Discord webhook URL + GCS models bucket）
在 `r33poller` 的終端機內以 `umask 077` 建立 `/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json`（權限必須精確為 `0600`，否則 poller 以 exit 2 拒絕啟動）：
```bash
# 在 r33poller 帳號下執行
umask 077
mkdir -p /Users/r33poller/.config/stockvision
chmod 700 /Users/r33poller/.config/stockvision

read -s -p "Discord webhook URL (https://...): " HOOK_VAL && echo
read -s -p "GCS models bucket name: " BUCKET_VAL && echo
HOOK_VAL="$HOOK_VAL" BUCKET_VAL="$BUCKET_VAL" /usr/bin/python3 -c '
import json, os
from pathlib import Path
p = Path("/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json")
p.write_text(json.dumps({
    "discord_webhook_url": os.environ["HOOK_VAL"].strip(),
    "gcs_models_bucket": os.environ["BUCKET_VAL"].strip(),
}, indent=2) + "\n", encoding="utf-8")
os.chmod(p, 0o600)
'
unset HOOK_VAL BUCKET_VAL
stat -f '%Su:%Sg %Mp%Lp %N' /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json
# 預期：r33poller:staff 0600 /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json
```

### 1.4 安裝隔離的 Python 3.11+、`gh`、`colab` 並完成外部 CLI 登入
> **為何不可使用 `/opt/homebrew` 或 `/usr/bin/python3`（CR r4 F3a）**：
> - macOS 內建 `/usr/bin/python3` 為 3.9.6，不支援 Python 3.10+ 語法。
> - `/opt/homebrew` 由主帳號（`angus:admin`）擁有且 group 可寫；若 poller 執行主帳號可寫的 Python、`gh` 或 `colab`，主帳號可替換檔案取得 `r33poller` 身分。poller 啟動時的 `validate_executable_isolation` 會從目標往上逐層檢查至 `/`，凡非 `root` 或 `r33poller` 擁有、或 group/other 可寫，一律拒絕啟動（exit 2，`exec_path_not_isolated:<label>`）。

1. **安裝隔離 Python 3.11+**：
   - 由 Wei 安裝官方 [python.org Python 3.11+ macOS installer pkg](https://www.python.org/downloads/macos/)（安裝於 `/Library/Frameworks/Python.framework/Versions/3.11/bin/python3.11`，由 `root:wheel` 擁有且非 g/o 可寫），**或**由 `r33poller` 在 `/Users/r33poller/.local` 自行建置 Python 3.11+。
   - 在 `r33poller` 帳號下建立專用 venv：
     ```bash
     /Library/Frameworks/Python.framework/Versions/3.11/bin/python3.11 -m venv /Users/r33poller/.venv-r33-poller
     /Users/r33poller/.venv-r33-poller/bin/pip install --upgrade pip google-cloud-storage
     ```
2. **將 `gh` 與 `colab` 安裝於 `/Users/r33poller/.local/bin`**（在 `r33poller` 帳號下執行）：
   ```bash
   mkdir -p /Users/r33poller/.local/bin
   chmod 700 /Users/r33poller/.local/bin

   # 1. 安裝官方 gh CLI release binary 至 /Users/r33poller/.local/bin/gh（不可指向 /opt/homebrew/bin/gh）
   #    從 GitHub CLI official release 下載 macOS arm64 tarball 並複製 bin/gh 至 /Users/r33poller/.local/bin/gh
   chmod 700 /Users/r33poller/.local/bin/gh

   # 2. 安裝官方 colab CLI 至 /Users/r33poller/.local/bin/colab（使用 r33poller 隔離 venv / uv tool）
   /Users/r33poller/.venv-r33-poller/bin/pip install colab-cli   # 或依 C3 鎖定版本
   ln -sf /Users/r33poller/.venv-r33-poller/bin/colab /Users/r33poller/.local/bin/colab
   ```
3. **在 `r33poller` 帳號下完成獨立外部工具登入**（不與主帳號共用憑證）：
   ```bash
   export PATH="/Users/r33poller/.local/bin:/usr/bin:/bin"

   # Google Cloud ADC（供 google-cloud-storage 讀 request / prep 與寫 external_heartbeat.json）
   gcloud auth application-default login

   # GitHub CLI（供讀寫 AngusRepo/stockvision-board 確認卡）
   /Users/r33poller/.local/bin/gh auth login
   /Users/r33poller/.local/bin/gh auth status

   # 官方 colab CLI
   /Users/r33poller/.local/bin/colab login
   /Users/r33poller/.local/bin/colab usage
   ```

---

## Phase 2：M1-c 準備檔案與指令，由 Wei 在自己的 Terminal 輸入密碼執行 `sudo` 安裝

> **重要責任分工（CR r4 F3b / F3c）**：
> - **agent / M1-c 嚴禁執行 `sudo`**（且 agent 帳號不得有任何免密碼 `sudo` 權限）。
> - **M1-c 只負責**：(1) 整理非機密設定檔內容（`r33_colab_poller.json`）；(2) 使用 repo 內 `render_launchd_plist.py`（基於 Python `plistlib` + `plutil -lint`，**禁止使用 `sed` 或會插入陣列的 `plutil -replace ProgramArguments.N`**）產生並驗證 plist；(3) 把確認無誤的安裝指令交給 Wei。
> - **Wei 在自己的管理員 Terminal 輸入密碼執行**下列 `sudo` 指令。

### 2.1 M1-c 準備階段（免 `sudo`，產出並驗證 plist）
```bash
# M1-c 在 repo 內產生已驗證的 plist（內建殘留 placeholder fail-closed 與 plutil -lint）
python3 scripts/r33_colab/poller/render_launchd_plist.py \
  --output /tmp/com.stockvision.r33-colab-poller.plist \
  --poller-user r33poller \
  --poller-group staff \
  --poller-home /Users/r33poller \
  --python-bin /Users/r33poller/.venv-r33-poller/bin/python \
  --repo-root /Users/r33poller/stockvision-poller-wt \
  --config-path /Users/r33poller/.config/stockvision/r33_colab_poller.json \
  --secrets-path /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json \
  --state-path /Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json \
  --log-dir /Users/r33poller/.local/state/stockvision/logs \
  --keychain-path /Users/r33poller/Library/Keychains/login.keychain-db

# M1-c 檢視產出內容（0 secret、無 __PLACEHOLDER__、PATH 不含 /opt/homebrew）
cat /tmp/com.stockvision.r33-colab-poller.plist
```

### 2.2 Wei 在自己的 Terminal 執行：建立專用程式碼樹、獨佔目錄與非機密設定檔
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

# 1. 建立固定於 origin/main 的獨立 detached checkout（禁止指向主工作區）
sudo -u "$POLLER_USER" git clone --no-checkout "$REPO_URL" "$POLLER_REPO"
sudo -u "$POLLER_USER" git -C "$POLLER_REPO" checkout --detach origin/main

# 2. 建立 poller 獨佔資料目錄（全部 0700，歸 r33poller 所有）
sudo install -d -o "$POLLER_USER" -g "$POLLER_GROUP" -m 0700 \
  "$CFG_DIR" "$STATE_DIR" "$LOG_DIR" "$RUNS_ROOT"
sudo chown -R "${POLLER_USER}:${POLLER_GROUP}" "$POLLER_REPO"
sudo chmod 0700 "$POLLER_REPO"
```

將下列**非機密** JSON 寫入 `/Users/r33poller/.config/stockvision/r33_colab_poller.json`（並鎖為 `r33poller:staff 0600`）：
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
  "gh_bin": "/Users/r33poller/.local/bin/gh",
  "colab_bin": "/Users/r33poller/.local/bin/colab",
  "secrets_file": "/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json",
  "keychain_path": "/Users/r33poller/Library/Keychains/login.keychain-db",
  "expected_user": "r33poller",
  "forbidden_users": ["angus"],
  "enforce_isolation": true
}
```
> 12 月 Shadow-B 期間，可將 `"stage_oof"` 設為 `"shadow_b"`（對應 §5.4 100 CU 上限），無需改程式碼。

```bash
sudo chown "${POLLER_USER}:${POLLER_GROUP}" "${CFG_DIR}/r33_colab_poller.json"
sudo chmod 0600 "${CFG_DIR}/r33_colab_poller.json"
```

### 2.3 Wei 在自己的 Terminal 執行：安裝 LaunchDaemon plist（`root:wheel 0644`）並載入
```bash
TMP_PLIST="/tmp/com.stockvision.r33-colab-poller.plist"
DST_PLIST="/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist"

plutil -lint "$TMP_PLIST"
sudo install -o root -g wheel -m 0644 "$TMP_PLIST" "$DST_PLIST"
rm -f "$TMP_PLIST"

sudo launchctl bootout system/com.stockvision.r33-colab-poller 2>/dev/null || true
sudo launchctl bootstrap system "$DST_PLIST"
sudo launchctl print system/com.stockvision.r33-colab-poller | head -n 40
```

---

## Phase 3：隔離驗收與讀回步驟（Wei AQ 必驗項目）

完成安裝後，**必須逐條執行並留存讀回輸出**：

### 3.1 主帳號（agent shell）必讀不到 Keychain、必讀不到 `0600` 設定檔、且無免密碼 `sudo`
在**主帳號（agent 執行帳號，非 `r33poller`）**下執行下列檢查，**全部必須失敗且 stdout 為空**：

```bash
# 檢查 A：主帳號查詢預設 keychain（不可存在 totp-secret）
whoami
/usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a totp-secret -w
echo "check_a_exit=$?"
# 預期：check_a_exit=44，stdout 為空

# 檢查 B：主帳號直接指定 r33poller 的 login.keychain-db（Unix 0600/0700 權限必擋）
/usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a totp-secret -w /Users/r33poller/Library/Keychains/login.keychain-db
echo "check_b_exit=$?"
# 預期：check_b_exit != 0（Permission denied / errSecAuthFailed），stdout 完全為空

# 檢查 C：主帳號讀不到 r33poller 的 0600 機密設定檔，且主帳號預設 keychain 亦無 webhook/bucket
cat /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json
echo "check_c_secrets_file_exit=$?"
for acct in discord-webhook-url gcs-models-bucket; do
  /usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a "$acct" -w
  echo "check_c_${acct}_exit=$?"
done
# 預期：secrets 檔 Permission denied（exit != 0，stdout 為空）；兩項 keychain 皆 exit=44，stdout 為空

# 檢查 D（CR r4 F3c）：主帳號（agent）絕對沒有免密碼 sudo，無法借 r33poller 身分讀 Keychain
sudo -n true
echo "check_d_sudo_exit=$?"
sudo -n -u r33poller /usr/bin/security find-generic-password -s com.stockvision.r33-colab-poller -a totp-secret -w
echo "check_d_sudo_kc_exit=$?"
# 預期：兩者 exit 皆非 0（通常 exit=1），且 stdout 完全為空
```

### 3.2 帳號權限、plist、隔離執行檔與目錄讀回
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

### 3.3 `r33poller` 自身 dry-run 與完整 runtime + executable isolation check（0 CU，由 Wei 執行）
```bash
sudo -u r33poller env HOME=/Users/r33poller \
  PATH="/Users/r33poller/.local/bin:/usr/bin:/bin" \
  /Users/r33poller/.venv-r33-poller/bin/python \
  -m scripts.r33_colab.poller \
  --once --dry-run \
  --config-file /Users/r33poller/.config/stockvision/r33_colab_poller.json \
  --secrets-file /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json \
  --state-path /Users/r33poller/.local/state/stockvision/r33_colab_poller_state.json \
  --keychain-path /Users/r33poller/Library/Keychains/login.keychain-db \
  --expected-user r33poller \
  --enforce-isolation
echo "poller_dry_run_exit=$?"
# 預期：poller_dry_run_exit=0，log 顯示 Poll complete: status=ok 且 0 secret / 0 webhook / 0 bucket 洩漏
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

### 3.5 LaunchDaemon 實境讀回（CR r4 F3d — 必驗，且每次重開機後重驗）
在 **Wei 的管理員 Terminal** 直接透過 `launchctl kickstart` 驗證真正的 LaunchDaemon 執行環境（非互動 shell）可正常通過隔離檢查並讀取 `r33poller` 的 Keychain：
```bash
sudo launchctl kickstart -k system/com.stockvision.r33-colab-poller
sleep 5
sudo launchctl print system/com.stockvision.r33-colab-poller | grep -E "state =|last exit code ="
# 預期：last exit code = 0

sudo -u r33poller tail -n 50 /Users/r33poller/.local/state/stockvision/logs/r33-colab-poller.err.log
# 預期：
# - 顯示 Poll complete: status=ok
# - 絕無 keychain_lookup_failed、blocked_keychain_locked、exec_path_not_isolated
# - 絕無 TOTP、Discord webhook URL 或 GCS bucket 名稱
```
> **重開機後必重驗**：若 Mac 重開機，`r33poller` 的 `login.keychain-db` 會自動重新上鎖。poller 會在第一個 tick 透過 `0600` 設定檔送出一次 Discord 告警（`blocked_keychain_locked`）並回傳非 0 exit code（`3`）。Wei 以 Fast User Switching 登入 `r33poller` 一次解鎖後，**必須重新執行本節 3.5 讀回**確認恢復 `last exit code = 0`。

---

## 日常維運與更新（由 Wei 執行）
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
