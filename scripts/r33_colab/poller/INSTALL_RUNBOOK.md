# R33 Colab Mac Poller 獨立使用者安裝與隔離驗收 Runbook（F3 / F4 / Wei 2026-12-16、12-17 & 12-18 AQ）

> **安全邊界與責任分工**
> - 本 Runbook 落實 Wei 2026-12-16 AQ（F4）、2026-12-17 AQ 與 2026-12-18 AQ 決策：
>   1. **獨立非 admin 使用者**：poller 改於專用的非 admin macOS 使用者（以下以 `r33poller` 為例）下執行，且 Python 3.12+、`gh`、`colab` 皆安裝於主帳號不可寫之路徑（嚴禁使用 `/opt/homebrew` 底下由主帳號擁有的 binary/stdlib）。
>   2. **Keychain 與 `0600` 設定檔分層（Wei 12/17 AQ）**：`r33poller` 的 macOS Keychain **僅存 `totp-secret`**；Discord webhook URL 與 GCS models bucket 名稱改放於 `r33poller` 家目錄底下的專屬 `0600` 設定檔（`r33_colab_poller_secrets.json`）。重開機後若 Keychain 鎖住，poller 每次 tick 探測 TOTP 失敗時立即透過該 `0600` 設定檔發送 Discord 告警（同一次開機只推一次）並將該 tick 標記為 `blocked_keychain_locked`，絕不默默等 36 小時才退回 Modal。
>   3. **`RUNS_ROOT` 隔離與暫存清理（Wei 12/18 AQ）**：因 `/Volumes/FireCuda` 根目錄為 `angus:staff drwxrwxr-x`，主帳號可 rename 子目錄並替換 `runs_root`，故 **`RUNS_ROOT` 改放於 `r33poller` 家目錄系統碟下（`/Users/r33poller/.local/state/stockvision/runs`）**。此為「大型暫存寫 FireCuda」規則的安全性例外；每次 run 結束（`completed` / `failed` / 外部中止）後，worker 與 poller 會自動清理該 run 的 `stage/inputs/`（約 3–5 GB），僅保留 `status.json`、`stage_items_manifest.json`、`run.json`、receipt 等稽核小檔。
>   4. **權限、信任來源與 `sudo` 邊界（CR r5 F2）**：**建立使用者、設定密碼、寫入 Keychain / `0600` 機密設定檔、外部 CLI 登入、從 GitHub 官方 HTTPS 來源 clone 程式碼樹、以 `r33poller` 自身 clone 產出 plist，以及所有 `sudo` / `install` / `launchctl` 指令一律由 Wei 本人在自己的 Terminal 輸入密碼執行**。任何 AI agent / M1-c **沒有、亦絕對不可擁有免密碼 `sudo`**，且 **plist 絕不由 M1-c 在 `/tmp` 產出**；M1-c 僅提供參數與指令範本。
> - **時程防線**：須於 12/22 G-B5 前完成獨立使用者安裝與讀回驗收；若未完成，12/22 G-B5 降級僅執行 `--dry-run`（0 CU）。真正啟用 TOTP 與 daemon（C9 12/24）前，須完成完整父目錄鏈讀回驗收（§3.2）。

---

## 目錄與權限配置總覽

| 項目 | 建議路徑 | 擁有者 | 權限 | 說明 |
|---|---|---|---|---|
| LaunchDaemon plist | `/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist` | `root:wheel` | `0644` | 含 `UserName=r33poller`、`Umask=63`（`0077`）；`PATH` 僅限 `/Users/r33poller/.local/bin:/usr/bin:/bin`；由 Wei 以 `sudo -u r33poller` 產出並直接安裝，不經 `/tmp` |
| 隔離 Python 3.12+ 基底 | `/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12`（python.org pkg，安裝後須確認無 group/other 寫權）或 `/Users/r33poller/.local/python3.12/` | `root:wheel` 或 `r33poller:staff` | `0755` / `0700` | 必須主帳號不可寫；**嚴禁使用 `/opt/homebrew` Python**（runtime `validate_executable_isolation` 會以 exit 2 拒絕） |
| 隔離外部 CLI | `/Users/r33poller/.local/bin/gh`、`/Users/r33poller/.local/bin/colab` | `r33poller:staff` | `0700` | 安裝於 `r33poller` 家目錄，**嚴禁使用 `/opt/homebrew/bin/gh`** |
| 虛擬環境（venv） | `/Users/r33poller/.venv-r33-poller` | `r33poller:staff` | `0700` | 以上述隔離 Python 3.12+ 建立，僅供 poller / C3 worker 執行 |
| Poller 專用程式碼樹 | `/Users/r33poller/stockvision-poller-wt` | `r33poller:staff` | `0700` | 專用 detached checkout，固定從 `https://github.com/AngusRepo/stock-analyzer.git` 以 `/usr/bin/git` 同步 `origin/main`（禁止指向主帳號本機 checkout） |
| 非機密設定檔 | `/Users/r33poller/.config/stockvision/r33_colab_poller.json` | `r33poller:staff` | `0600` | 含 `expected_user`、`forbidden_users`、`runs_root`、`repo_root`、`boot_backend`（預設 `"cli"`，可切 `"public_api"`）、`gpu_type`（預設 `"A100"`）、`boot_attempts_ledger`、`shared_boot_group`、`public_api_max_runtime_s`（**0 secret、禁止放專案代號**） |
| 專屬機密設定檔（Wei 12/17 AQ / Card #992 §3） | `/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json` | `r33poller:staff` | **`0600`**（精確） | 僅存 `discord_webhook_url`、`gcs_models_bucket` 與選填 `colab_public_api_quota_project`（官方 API 專案代號）；非 `0600` 一律 fail-closed（exit 2）；主帳號不可讀寫 |
| 跨帳號共用開機帳本目錄（Card #992 §4） | `/Users/Shared/stockvision-r33-boot/` | `root:r33boot` | **`2770`**（setgid，無 `others` 權限） | 僅允許 `r33boot` 群組成員（`angus` 與 `r33poller`）讀寫；內含預先建立的 `boot_attempts.jsonl`（`0660`）與 `boot_attempts.jsonl.lock`（`0660`），共用 8 次/天、30 分鐘冷卻、403 全停與同一把 `flock` 原子鎖 |
| 授權狀態檔目錄 | `/Users/r33poller/.local/state/stockvision/` | `r33poller:staff` | `0700` | `r33_colab_poller_state.json` 及 `.lock` 為 `0600` |
| Log 目錄 | `/Users/r33poller/.local/state/stockvision/logs/` | `r33poller:staff` | `0700` | LaunchDaemon stdout/stderr（全經紅acted filter，0 webhook / 0 bucket / 0 TOTP） |
| 專屬 runs 目錄（Wei 12/18 AQ） | `/Users/r33poller/.local/state/stockvision/runs` | `r33poller:staff` | `0700` | 系統碟安全性例外（主帳號不可 rename/替換任何父層）；存放 C3 stage inputs / outbox / `session_state.json` / `.r33_colab_runner.lock`，run 結束自動清掉 `stage/inputs/` |
| 專屬 Keychain | `/Users/r33poller/Library/Keychains/login.keychain-db` | `r33poller:staff` | `0600` | **僅存 `totp-secret`**（不再存放 Discord webhook 或 bucket 名稱） |

---

## Phase 1：由 Wei 親自執行（帳號、密碼、Keychain、`0600` 機密設定、隔離執行檔與外部 CLI 登入）

> **注意：此階段完全由 Wei 本人在本機 GUI／終端機操作，任何 agent / M1-c 不得代執行。**
> **環境淨化（S2）**：在 `r33poller` 開啟終端機後，因 `/etc/paths.d/homebrew` 可能會將 `/opt/homebrew/bin` 帶入 `PATH`，**操作前請先執行**：
> ```bash
> export PATH=/usr/bin:/bin:/usr/sbin:/sbin
> ```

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
2. 在 `r33poller` 的終端機先淨化 `PATH`，再寫入 **`totp-secret`（僅此一項）**。**務必將 `-w` 放在指令最後且不帶任何後續值**，由 `/usr/bin/security` 互動式詢問（避免密碼出現在 argv 而被 `ps -axww` 窺視）：
   ```bash
   # 在 r33poller 帳號下執行：先鎖定乾淨 PATH，並確認預設 keychain 即 r33poller 的 login.keychain-db
   export PATH=/usr/bin:/bin:/usr/sbin:/sbin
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
   > **重開機後處理與切換注意（Wei 12/17 AQ / S2）**：
   > - macOS 重開機後，在 `r33poller` 尚未 GUI 登入前 `login.keychain-db` 會處於鎖定狀態。poller 下一個 5 分鐘 tick 探測 TOTP 失敗時，會立即透過 `0600` 設定檔推播 **1 次** Discord 告警（`blocked_keychain_locked`，同一次開機不重複洗版）。
   > - 請 Wei 以 Fast User Switching 登入 `r33poller` 一次解鎖 Keychain；**解鎖後請直接切回主帳號，絕對不要登出（Log Out）`r33poller`**（登出會讓 `login.keychain-db` 立即重新上鎖），再依 **Phase 3.5** 確認恢復 `last exit code = 0`。

### 1.3 `[r33poller 專用帳號]` 建立專屬 `0600` 機密設定檔（Discord webhook URL + GCS models bucket + 選填官方 API 專案代號）
在 **`r33poller` 帳號** 的終端機內以 `umask 077` 建立 `/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json`（權限必須精確為 `0600`，否則 poller 以 exit 2 拒絕啟動）：
> **Card #992 §3 專案代號隔離**：若要啟用 `boot_backend = "public_api"`，Colab Public API 的 GCP Quota Project ID **只可**放在 `r33poller` 自己的 `0600` 機密檔（`colab_public_api_quota_project`）或 `r33poller` 自己的環境變數（`COLAB_PUBLIC_API_QUOTA_PROJECT`）；**嚴禁**寫進非機密 `r33_colab_poller.json`、LaunchDaemon plist、確認卡或任何 log／收據。
```bash
# [在 r33poller 帳號下執行]
export PATH=/usr/bin:/bin:/usr/sbin:/sbin
umask 077
mkdir -p /Users/r33poller/.config/stockvision
chmod 700 /Users/r33poller/.config/stockvision

read -s -p "Discord webhook URL (https://...): " HOOK_VAL && echo
read -s -p "GCS models bucket name: " BUCKET_VAL && echo
read -s -p "Colab Public API quota project ID (可留空，切 public_api 前填入): " QUOTA_PROJ_VAL && echo
HOOK_VAL="$HOOK_VAL" BUCKET_VAL="$BUCKET_VAL" QUOTA_PROJ_VAL="$QUOTA_PROJ_VAL" /usr/bin/python3 -c '
import json, os
from pathlib import Path
p = Path("/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json")
doc = {
    "discord_webhook_url": os.environ["HOOK_VAL"].strip(),
    "gcs_models_bucket": os.environ["BUCKET_VAL"].strip(),
}
qp = os.environ.get("QUOTA_PROJ_VAL", "").strip()
if qp:
    doc["colab_public_api_quota_project"] = qp
p.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
os.chmod(p, 0o600)
'
unset HOOK_VAL BUCKET_VAL QUOTA_PROJ_VAL
stat -f '%Su:%Sg %Mp%Lp %N' /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json
# 預期：r33poller:staff 0600 /Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json
```

### 1.4 安裝隔離的 Python 3.12+、`gh`、`colab` 並完成外部 CLI 登入
> **為何不可使用 `/opt/homebrew` 或 `/usr/bin/python3`（CR r4 F3a）**：
> - macOS 內建 `/usr/bin/python3` 為 3.9.6，不支援 Python 3.10+ 語法。
> - `/opt/homebrew` 由主帳號（`angus:admin`）擁有且 group 可寫；若 poller 執行主帳號可寫的 Python、`gh` 或 `colab`，主帳號可替換檔案取得 `r33poller` 身分。poller 啟動時的 `validate_executable_isolation` 會從目標往上逐層檢查至 `/`，凡非 `root` 或 `r33poller` 擁有、或 group/other 可寫，一律拒絕啟動（exit 2，`exec_path_not_isolated:<label>`）。

1. **安裝隔離 Python 3.12+ 並讀回鎖緊 Framework 權限（CR r5 F2c）**：
   - 由 Wei 安裝官方 [python.org Python 3.12+ macOS installer pkg](https://www.python.org/downloads/macos/)（安裝於 `/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12`），**或**由 `r33poller` 在 `/Users/r33poller/.local/python3.12` 自行建置獨立 Python 3.12+。
   - **必做讀回（python.org pkg 預設常為 `root:admin drwxrwxr-x` 導致主帳號可寫）**：在 Wei 的管理員 Terminal 檢查並鎖緊權限：
     ```bash
     stat -f '%Su:%Sg %Sp %N' \
       /Library/Frameworks/Python.framework \
       /Library/Frameworks/Python.framework/Versions \
       /Library/Frameworks/Python.framework/Versions/3.12 \
       /Library/Frameworks/Python.framework/Versions/3.12/bin \
       /Library/Frameworks/Python.framework/Versions/3.12/lib \
       /Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12

     # 若任一層顯示 admin group 可寫（g+w / o+w），由 Wei 執行以下指令鎖緊：
     sudo chgrp -R wheel /Library/Frameworks/Python.framework/Versions/3.12
     sudo chmod -R go-w /Library/Frameworks/Python.framework

     # 再次 stat 讀回：每一層皆須為 root:wheel（或 root:staff）且無 g+w / o+w（drwxr-xr-x）
     stat -f '%Su:%Sg %Sp %N' \
       /Library/Frameworks/Python.framework \
       /Library/Frameworks/Python.framework/Versions/3.12 \
       /Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12
     ```
   - 在 `r33poller` 帳號下建立專用 venv：
     ```bash
     export PATH=/usr/bin:/bin:/usr/sbin:/sbin
     /Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12 -m venv /Users/r33poller/.venv-r33-poller
     /Users/r33poller/.venv-r33-poller/bin/pip install --upgrade pip google-cloud-storage
     ```
2. **將 `gh` 與 `colab` 安裝於 `/Users/r33poller/.local/bin`**（在 `r33poller` 帳號下執行）：
   ```bash
   export PATH=/usr/bin:/bin:/usr/sbin:/sbin
   mkdir -p /Users/r33poller/.local/bin
   chmod 700 /Users/r33poller/.local/bin

   # 1. 安裝官方 gh CLI release binary 至 /Users/r33poller/.local/bin/gh（不可指向 /opt/homebrew/bin/gh）
   #    從 GitHub CLI official release 下載 macOS arm64 tarball 並複製 bin/gh 至 /Users/r33poller/.local/bin/gh
   chmod 700 /Users/r33poller/.local/bin/gh

   # 2. 安裝官方 colab CLI 至 /Users/r33poller/.local/bin/colab（使用 r33poller 隔離 venv）
   /Users/r33poller/.venv-r33-poller/bin/pip install "google-colab-cli==0.8.1" requests filelock
   ln -sf /Users/r33poller/.venv-r33-poller/bin/colab /Users/r33poller/.local/bin/colab
   # 官方 API 程式固定從這個路徑找 colab 的 Python 來讀鑰匙圈；少了它 public_api 一定開不了機
   mkdir -p /Users/r33poller/.local/share/uv/tools
   ln -sfn /Users/r33poller/.venv-r33-poller /Users/r33poller/.local/share/uv/tools/google-colab-cli
   /Users/r33poller/.local/share/uv/tools/google-colab-cli/bin/python -c 'import keyring, requests, filelock; print("COLAB_PYTHON_OK")'
   ```
3. **在 `r33poller` 帳號下完成獨立外部工具登入**（不與主帳號共用憑證）：
   ```bash
   export PATH="/Users/r33poller/.local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

   # Google Cloud ADC（供 google-cloud-storage 讀 request / prep 與寫 external_heartbeat.json）
   gcloud auth application-default login

   # GitHub CLI（供讀寫 AngusRepo/stockvision-board 確認卡）
   /Users/r33poller/.local/bin/gh auth login
   /Users/r33poller/.local/bin/gh auth status

   # 官方 colab CLI（供 cli 模式與 Public API 模式之 OAuth / exec / upload / download）
   /Users/r33poller/.local/bin/colab login
   /Users/r33poller/.local/bin/colab usage

   # [選做 — 啟用 boot_backend="public_api" 時必做，在 r33poller 帳號下執行]
   # 1. 驗證官方 Colab Public API 授權（0 CU，不開機）：
   /Users/r33poller/.local/bin/colab test-public-api
   # 2. 確認 ~/.config/colab-cli/ 與 settings.json 屬 r33poller 獨佔（0700 / 0600）：
   chmod 700 /Users/r33poller/.config/colab-cli
   [ -f /Users/r33poller/.config/colab-cli/settings.json ] && chmod 600 /Users/r33poller/.config/colab-cli/settings.json
   [ -f /Users/r33poller/.config/colab-cli/sessions.json ] && chmod 600 /Users/r33poller/.config/colab-cli/sessions.json
   ```
4. 完成 Phase 1 後，**直接透過 Fast User Switching 切回主帳號（不要登出 `r33poller`）**。

---

## Phase 2：由 Wei 在自己的管理員 Terminal 輸入密碼執行安裝（零主帳號信任來源）

> **重要責任分工（CR r4 F3b / F3c + CR r5 F2）**：
> - **agent / M1-c 嚴禁執行 `sudo`**（且 agent 帳號不得有任何免密碼 `sudo` 權限）。
> - **M1-c 僅提供非機密設定參數與執行指令**；**絕不由 M1-c 在 `/tmp` 產出 plist，亦絕不從主帳號本機路徑 clone repo**。
> - **Wei 在自己的管理員 Terminal 輸入密碼執行**下列所有步驟：以 `/usr/bin/git` 直接從 GitHub HTTPS 官方 URL clone 至 `r33poller` 家目錄、讀回比對 `git ls-remote`、再以 `sudo -u r33poller` 呼叫 `r33poller` 自身 clone 內的 `render_launchd_plist.py` 產出 plist 並由 root 直接安裝。

### 2.1 `[angus 管理員]` 建立跨帳號共用開機帳本（`angus` + `r33poller` 共用 `r33boot` 群組，Card #992 §4）
> **為何需要跨帳號共用帳本**：`angus`（10 年回測 / 手動跑）與 `r33poller`（月訓 LaunchDaemon）共享同一個 Google Colab 帳號與配額，必須對同一份 `boot_attempts.jsonl` 執行「一天合計最多 8 次、每次間隔 >= 30 分鐘、遇 403 全停、不自動重試」並共用同一把 `boot_attempts.jsonl.lock` 原子鎖。
> **權限邊界**：建立專用 macOS 群組 `r33boot`（成員**僅限** `angus` 與 `r33poller`），目錄設為 `root:r33boot 2770`（setgid），帳本與鎖檔預先建立並設為 `root:r33boot 0660`；**`others` 權限嚴格為 `0`**（非成員不可讀寫）。

```bash
# [在 angus 管理員 Terminal 執行]
SHARED_GROUP="r33boot"
SHARED_DIR="/Users/Shared/stockvision-r33-boot"
SHARED_LEDGER="${SHARED_DIR}/boot_attempts.jsonl"
SHARED_LOCK="${SHARED_DIR}/boot_attempts.jsonl.lock"
OLD_LEDGER="/Volumes/FireCuda/CloudCode/colab-mining/work/boot_attempts.jsonl"

# 0. 先確認現在沒有任何 Colab 機器或開機程式在跑（有就先停在這裡，等它結束再裝）。
#    搬帳本時若有機器開著，它的關機紀錄會寫到舊檔，新帳本會一直以為還有機器。
colab usage   # 預期 Active assignments: 0

# 1. 建立專用群組 r33boot，僅加入 angus 與 r33poller
sudo dseditgroup -o create "$SHARED_GROUP" 2>/dev/null || true
sudo dseditgroup -o edit -a angus -t user "$SHARED_GROUP"
sudo dseditgroup -o edit -a r33poller -t user "$SHARED_GROUP"

# 2. 建立共用目錄（2770 setgid）並預先建立帳本與鎖檔（0660，無 others 權限）
sudo install -d -o root -g "$SHARED_GROUP" -m 2770 "$SHARED_DIR"
# 若主帳號既有 /Volumes/FireCuda/CloudCode/colab-mining/work/boot_attempts.jsonl 有歷史紀錄，
# 可先複製內容過來（保留既有當日計數與封鎖狀態），否則建立空檔：
if [ ! -f "$SHARED_LEDGER" ]; then
  if [ -f "$OLD_LEDGER" ]; then
    sudo cp "$OLD_LEDGER" "$SHARED_LEDGER"
  else
    sudo touch "$SHARED_LEDGER"
  fi
fi
sudo touch "$SHARED_LOCK"
sudo chown root:"$SHARED_GROUP" "$SHARED_LEDGER" "$SHARED_LOCK"
sudo chmod 0660 "$SHARED_LEDGER" "$SHARED_LOCK"

# 2b. 舊路徑的帳本「和鎖檔」都改成連到共用檔。有些 colab-mining 程式把舊路徑寫死、不讀環境變數；
#     只連帳本不連鎖檔會變成兩把鎖，8 次／30 分鐘就擋不住。舊檔改名保留，不刪。
STAMP="$(date +%Y%m%d%H%M%S)"
for suffix in "" ".lock"; do
  if [ -e "${OLD_LEDGER}${suffix}" ] && [ ! -L "${OLD_LEDGER}${suffix}" ]; then
    mv "${OLD_LEDGER}${suffix}" "${OLD_LEDGER}${suffix}.pre-shared-${STAMP}"
  fi
  ln -sfn "${SHARED_LEDGER}${suffix}" "${OLD_LEDGER}${suffix}"
done
stat -L -f '%i %N' "$OLD_LEDGER" "$SHARED_LEDGER" "${OLD_LEDGER}.lock" "$SHARED_LOCK"
# 預期：前兩行編號相同、後兩行編號相同

# 3. 讓 angus 帳號互動終端機開的工具也指向同一份共用帳本（背景程式讀不到 ~/.zshrc，靠 2b）
grep -q 'R33_COLAB_BOOT_ATTEMPTS_LEDGER' ~/.zshrc || \
  echo 'export R33_COLAB_BOOT_ATTEMPTS_LEDGER="/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl"' >> ~/.zshrc
export R33_COLAB_BOOT_ATTEMPTS_LEDGER="$SHARED_LEDGER"

# 4. 讀回驗證群組與權限（others 必為 ---）
dseditgroup -o checkmember -m angus "$SHARED_GROUP"
dseditgroup -o checkmember -m r33poller "$SHARED_GROUP"
stat -f '%Su:%Sg %Sp %Mp%Lp %N' "$SHARED_DIR" "$SHARED_LEDGER" "$SHARED_LOCK"
# 預期：
#   root:r33boot drwxrws--- 2770 /Users/Shared/stockvision-r33-boot
#   root:r33boot -rw-rw---- 0660 /Users/Shared/stockvision-r33-boot/boot_attempts.jsonl
#   root:r33boot -rw-rw---- 0660 /Users/Shared/stockvision-r33-boot/boot_attempts.jsonl.lock
```

### 2.2 `[angus 管理員]` 從官方 GitHub HTTPS 建立專用程式碼樹、獨佔目錄與非機密設定檔
```bash
POLLER_USER="r33poller"
POLLER_GROUP="staff"
POLLER_HOME="/Users/${POLLER_USER}"
REPO_URL="https://github.com/AngusRepo/stock-analyzer.git"
POLLER_REPO="${POLLER_HOME}/stockvision-poller-wt"
CFG_DIR="${POLLER_HOME}/.config/stockvision"
STATE_DIR="${POLLER_HOME}/.local/state/stockvision"
RUNS_ROOT="${STATE_DIR}/runs"
LOG_DIR="${STATE_DIR}/logs"

# 1. 以系統 /usr/bin/git 從官方 GitHub HTTPS URL 建立固定於 origin/main 的獨立 detached checkout（嚴禁使用主帳號本機路徑）
sudo -u "$POLLER_USER" /usr/bin/git clone --no-checkout "$REPO_URL" "$POLLER_REPO"
sudo -u "$POLLER_USER" /usr/bin/git -C "$POLLER_REPO" checkout --detach origin/main

# 讀回驗證：本機 HEAD 必須嚴格等於 GitHub 官方 origin/main（CR r5 F2b）
LOCAL_HEAD="$(sudo -u "$POLLER_USER" /usr/bin/git -C "$POLLER_REPO" rev-parse HEAD)"
REMOTE_HEAD="$(sudo -u "$POLLER_USER" /usr/bin/git ls-remote "$REPO_URL" refs/heads/main | awk '{print $1}')"
echo "local_head=${LOCAL_HEAD} remote_head=${REMOTE_HEAD}"
[ -n "$LOCAL_HEAD" ] && [ "$LOCAL_HEAD" = "$REMOTE_HEAD" ] && echo "HEAD_MATCH_OK" || echo "HEAD_MISMATCH_ABORT"

# 2. 建立 poller 獨佔資料目錄（全部 0700，歸 r33poller 所有；RUNS_ROOT 位於 r33poller 家目錄系統碟，Wei 12/18 AQ）
sudo install -d -o "$POLLER_USER" -g "$POLLER_GROUP" -m 0700 \
  "$CFG_DIR" "$STATE_DIR" "$RUNS_ROOT" "$LOG_DIR"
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
  "runs_root": "/Users/r33poller/.local/state/stockvision/runs",
  "repo_root": "/Users/r33poller/stockvision-poller-wt",
  "lock_receipt_path": "/Users/r33poller/stockvision-poller-wt/<LOCK_RECEIPT_REL_PATH>",
  "lock_sha256": "<LOCK_SHA256>",
  "shim_sha256": "<SHIM_SHA256>",
  "stage_oof": "monthly_oof",
  "stage_full_fit": "monthly_full_fit",
  "boot_backend": "cli",
  "gpu_type": "A100",
  "boot_attempts_ledger": "/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl",
  "shared_boot_group": "r33boot",
  "public_api_max_runtime_s": 86400,
  "gh_bin": "/Users/r33poller/.local/bin/gh",
  "colab_bin": "/Users/r33poller/.local/bin/colab",
  "secrets_file": "/Users/r33poller/.config/stockvision/r33_colab_poller_secrets.json",
  "keychain_path": "/Users/r33poller/Library/Keychains/login.keychain-db",
  "expected_user": "r33poller",
  "forbidden_users": ["angus"],
  "enforce_isolation": true
}
```
> **設定切換說明（Card #992 §2 / §5）**：
> - **`boot_backend`**：預設為 `"cli"`（舊方式，送出指令逐字不變）。當 Wei 決定 1 月月訓改用官方 API 時，只需將此欄改為 `"public_api"` 並確認 `r33_colab_poller_secrets.json` 已填入 `colab_public_api_quota_project`，無須重裝 LaunchDaemon！
> - **`gpu_type`**：預設為 `"A100"`（可設 `"A100"` 或 `"L4"`）。會寫入確認卡與收據並傳給 runner；等不到目標機型時依規則每 45 分鐘重試、最多 8 次後回報 `gpu_unavailable`（不自動改換其他機型）。
> - **`public_api_max_runtime_s`**：單次執行時間上限（秒），看守程序（watchdog）強制關機時間會同步跟著改。30 模型一次估約 24 小時，可設 `86400`（24h）或 `93600`（26h），硬上限為 `108000`（30h，對齊 `MAX_VM_WALL_S`）；若不設則預設 `10800`（3h）。
> - **`public_api_session_cu_cap`**：官方 API 單次 CU 上限，預設 `15`，程式硬上限也是 `15`。到上限 runner 就關機，所以 `86400`（24h）配 `15` 會在收 TOTP 前被擋（`public_api_session_cu_cap_below_runtime`）。切 `public_api` 前要先把程式硬上限調到核准的數字，再填這一欄。
> - **12 月 Shadow-B 期間**：可將 `"stage_oof"` 設為 `"shadow_b"`（對應 §5.4 100 CU 上限），無需改程式碼。

```bash
sudo chown "${POLLER_USER}:${POLLER_GROUP}" "${CFG_DIR}/r33_colab_poller.json"
sudo chmod 0600 "${CFG_DIR}/r33_colab_poller.json"
```

### 2.3 `[angus 管理員]` 以 `r33poller` 自身 clone 產出 plist（不經 `/tmp`）並以 root 安裝載入（CR r5 F2a）
```bash
RENDERED_PLIST="/Users/r33poller/.local/state/stockvision/com.stockvision.r33-colab-poller.plist"
DST_PLIST="/Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist"

# 1. 由 Wei 以 sudo -u r33poller 使用 r33poller 自己的 venv 與 clone 產出 plist（基於 plistlib + plutil -lint，不經 /tmp）
sudo -u r33poller env HOME=/Users/r33poller \
  PATH="/Users/r33poller/.local/bin:/usr/bin:/bin" \
  /Users/r33poller/.venv-r33-poller/bin/python \
  /Users/r33poller/stockvision-poller-wt/scripts/r33_colab/poller/render_launchd_plist.py \
  --output "$RENDERED_PLIST" \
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

# 2. Wei 檢視並驗證（0 secret、無 __PLACEHOLDER__、PATH 僅含 /Users/r33poller/.local/bin:/usr/bin:/bin）
sudo /usr/bin/plutil -lint "$RENDERED_PLIST"
sudo cat "$RENDERED_PLIST"

# 3. 直接從 r33poller 獨佔路徑安裝至 /Library/LaunchDaemons（root:wheel 0644），並清除暫存產出檔
sudo install -o root -g wheel -m 0644 "$RENDERED_PLIST" "$DST_PLIST"
sudo rm -f "$RENDERED_PLIST"

# 4. 載入 LaunchDaemon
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

### 3.2 帳號權限、plist、目錄讀回與 `RUNS_ROOT` 完整父目錄鏈 `stat`（CR r5 F1 / Wei 12/18 AQ）
```bash
# 1. 確認 r33poller 非 admin
dseditgroup -o checkmember -m r33poller admin
# 預期：no r33poller is NOT a member of admin

# 2. 確認 LaunchDaemon plist 屬 root:wheel 0644
stat -f '%Su:%Sg %Mp%Lp %N' /Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist
# 預期：root:wheel 0644 /Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist

# 3. 確認主帳號無法寫入（亦無法列出）poller 程式碼與資料目錄（於主帳號下執行）
touch /Users/r33poller/stockvision-poller-wt/.probe 2>&1; echo "repo_write_exit=$?"
touch /Users/r33poller/.local/state/stockvision/.probe 2>&1; echo "state_write_exit=$?"
touch /Users/r33poller/.local/state/stockvision/runs/.probe 2>&1; echo "runs_write_exit=$?"
# 預期：全部 Permission denied，exit != 0

# 4. 逐層 stat 讀回（由 Wei 在管理員 Terminal 執行）：
#    從 RUNS_ROOT 一路往上到 /，每一層 owner 必為 root 或 r33poller，且 group/other 不可寫（無 g+w / o+w）
p="/Users/r33poller/.local/state/stockvision/runs"
while :; do
  sudo stat -f '%Su:%Sg %Sp %Mp%Lp %N' "$p"
  [ "$p" = "/" ] && break
  p="$(dirname "$p")"
done
# 預期範例：
#   r33poller:staff drwx------ 0700 /Users/r33poller/.local/state/stockvision/runs
#   r33poller:staff drwx------ 0700 /Users/r33poller/.local/state/stockvision
#   r33poller:staff drwx------ 0700 /Users/r33poller/.local/state
#   r33poller:staff drwx------ 0700 /Users/r33poller/.local
#   r33poller:staff drwxr-xr-x 0755 /Users/r33poller   (或 0700)
#   root:admin      drwxr-xr-x 0755 /Users
#   root:wheel      drwxr-xr-x 0755 /
#   → 每一層皆由 root 或 r33poller 擁有且 g/o 不可寫
```

### 3.3 `r33poller` 自身 dry-run 與完整 runtime + executable + ancestor isolation check（0 CU，由 Wei 執行）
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

### 3.5 LaunchDaemon 實境讀回（CR r4 F3d / CR r5 S4 — 必驗，且每次重開機後重驗）
在 **Wei 的管理員 Terminal** 直接透過 `launchctl kickstart` 驗證真正的 LaunchDaemon 執行環境（非互動 shell）可正常通過隔離檢查並讀取 `r33poller` 的 Keychain，並**輪詢至 `state = not running` 且 `runs` 遞增後再判讀 `last exit code`**（避免 `sleep` 讀到前一次的舊結果）：
```bash
BEFORE_RUNS="$(sudo launchctl print system/com.stockvision.r33-colab-poller | awk '/runs =/ {print $3; exit}')"
BEFORE_RUNS="${BEFORE_RUNS:-0}"

sudo launchctl kickstart -k system/com.stockvision.r33-colab-poller

# 輪詢直到 state = not running 且 runs > BEFORE_RUNS（最多等 60 秒）
DEADLINE=$(( $(date +%s) + 60 ))
while :; do
  INFO="$(sudo launchctl print system/com.stockvision.r33-colab-poller)"
  CUR_STATE="$(printf '%s\n' "$INFO" | awk -F'= ' '/state =/ {print $2; exit}')"
  CUR_RUNS="$(printf '%s\n' "$INFO" | awk '/runs =/ {print $3; exit}')"
  CUR_RUNS="${CUR_RUNS:-0}"
  if [ "$CUR_STATE" = "not running" ] && [ "$CUR_RUNS" -gt "$BEFORE_RUNS" ]; then
    printf '%s\n' "$INFO" | grep -E "state =|runs =|last exit code ="
    break
  fi
  if [ "$(date +%s)" -ge "$DEADLINE" ]; then
    echo "TIMEOUT waiting for launchd run completion (before_runs=${BEFORE_RUNS} cur_runs=${CUR_RUNS} state=${CUR_STATE})"
    printf '%s\n' "$INFO" | grep -E "state =|runs =|last exit code ="
    break
  fi
  sleep 1
done
# 預期：state = not running、runs > BEFORE_RUNS、last exit code = 0

sudo -u r33poller tail -n 50 /Users/r33poller/.local/state/stockvision/logs/r33-colab-poller.err.log
# 預期：
# - 顯示 Poll complete: status=ok
# - 絕無 keychain_lookup_failed、blocked_keychain_locked、exec_path_not_isolated、ancestor_not_isolated
# - 絕無 TOTP、Discord webhook URL 或 GCS bucket 名稱
```
> **重開機後必重驗（S2）**：若 Mac 重開機，`r33poller` 的 `login.keychain-db` 會自動重新上鎖。poller 會在第一個 tick 透過 `0600` 設定檔送出一次 Discord 告警（`blocked_keychain_locked`）並回傳非 0 exit code（`3`）。Wei 以 Fast User Switching 登入 `r33poller` 一次解鎖後，**不要登出 `r33poller`，直接切回主帳號**，並**重新執行本節 3.5 讀回**確認恢復 `last exit code = 0`。
> **Dry-run 模式提醒**：`--dry-run` 模式下 Keychain 鎖住僅記 log 不推 Discord；12/22 G-B5 dry-run 期間若 Mac 重開機，請人工確認 Keychain 解鎖狀態。

### 3.6 跨帳號共用開機帳本與 Public API 設定驗收（Card #992 §3 / §4 / §5，0 CU）
```bash
# 1. [angus 管理員] 確認共用帳本權限、群組與零 others 權限
stat -f '%Su:%Sg %Sp %Mp%Lp %N' \
  /Users/Shared/stockvision-r33-boot \
  /Users/Shared/stockvision-r33-boot/boot_attempts.jsonl \
  /Users/Shared/stockvision-r33-boot/boot_attempts.jsonl.lock
# 預期：目錄 2770 (rwxrws---)、帳本與鎖檔 0660 (rw-rw----)，均屬 root:r33boot

# 2. [angus 管理員] 驗證 angus 與 r33poller 雙方皆可讀寫並取得同一把 flock 原子鎖（0 CU，不寫任何紀錄）
python3 -c '
import fcntl, os
from pathlib import Path
p = Path("/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl")
lp = Path("/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl.lock")
assert os.access(p, os.R_OK | os.W_OK), "angus cannot rw ledger"
fd = os.open(str(lp), os.O_RDWR)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
fcntl.flock(fd, fcntl.LOCK_UN)
os.close(fd)
print("ANGUS_SHARED_LEDGER_LOCK_OK")
'
sudo -u r33poller env HOME=/Users/r33poller PYTHONPATH=/Users/r33poller/stockvision-poller-wt \
  /Users/r33poller/.venv-r33-poller/bin/python -c '
import fcntl, os
from pathlib import Path
from scripts.r33_colab.poller.keychain import validate_shared_boot_ledger_permissions
p = Path("/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl")
errs = validate_shared_boot_ledger_permissions(p, expected_group="r33boot")
assert not errs, f"perm errors: {errs}"
lp = Path("/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl.lock")
fd = os.open(str(lp), os.O_RDWR)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
fcntl.flock(fd, fcntl.LOCK_UN)
os.close(fd)
print("R33POLLER_SHARED_LEDGER_LOCK_OK")
'

# 3. [angus 管理員] 確認非機密設定檔與 plist 絕不含專案代號或憑證
sudo grep -iE "quota_project|oauth_token|ya29\.|colab\.dev" \
  /Users/r33poller/.config/stockvision/r33_colab_poller.json \
  /Library/LaunchDaemons/com.stockvision.r33-colab-poller.plist \
  && echo "LEAK_FOUND_ABORT" || echo "ZERO_SECRET_IN_CONFIG_AND_PLIST_OK"

# 4. [angus 管理員] 看守程序 LaunchAgent 乾測（只載入看守、不開 Colab、0 CU，可重複執行且測完自動 bootout 卸載）
#    - r33poller 在 LaunchDaemon 環境下沒有桌面 GUI session，看守載入會先試 gui/<uid>、失敗自動改試 user/<uid>；
#      若兩者皆失敗，正式執行時會拒絕開機並發告警。
#    - 看守強制關機後的通知改走「確認卡留言 + Discord」（主要通道），macOS 桌面通知僅為 best-effort 附加。
sudo -u r33poller env HOME=/Users/r33poller \
  PATH="/Users/r33poller/.local/bin:/usr/bin:/bin" \
  PYTHONPATH=/Users/r33poller/stockvision-poller-wt \
  /Users/r33poller/.venv-r33-poller/bin/python \
  -m scripts.r33_colab.runner.public_api_watchdog --dry-load-test
echo "watchdog_dry_load_exit=$?"
# 預期：watchdog_dry_load_exit=0，輸出含 {"domain": "gui/<uid>" 或 "user/<uid>", "ok": true, "unloaded": true, "zero_cu": true}
# 驗證可重跑：再執行一次上述指令仍應 exit=0 且不殘留 com.stockvision.r33-colab-watchdog.dry-load-test
```

---

## 日常維運與更新（由 Wei 執行）
- **更新程式碼**（限以 `/usr/bin/git` 從官方 GitHub HTTPS URL 更新至已 merge 的 `origin/main` 並讀回比對 `git ls-remote`，CR r5 F2b）：
  ```bash
  REPO_URL="https://github.com/AngusRepo/stock-analyzer.git"
  POLLER_REPO="/Users/r33poller/stockvision-poller-wt"

  sudo -u r33poller /usr/bin/git -C "$POLLER_REPO" fetch "$REPO_URL" main
  sudo -u r33poller /usr/bin/git -C "$POLLER_REPO" checkout --detach FETCH_HEAD

  LOCAL_HEAD="$(sudo -u r33poller /usr/bin/git -C "$POLLER_REPO" rev-parse HEAD)"
  REMOTE_HEAD="$(sudo -u r33poller /usr/bin/git ls-remote "$REPO_URL" refs/heads/main | awk '{print $1}')"
  echo "local_head=${LOCAL_HEAD} remote_head=${REMOTE_HEAD}"
  [ -n "$LOCAL_HEAD" ] && [ "$LOCAL_HEAD" = "$REMOTE_HEAD" ] && echo "HEAD_MATCH_OK" || echo "HEAD_MISMATCH_ABORT"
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
