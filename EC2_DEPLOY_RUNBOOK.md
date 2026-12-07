# EC2 部署操作手冊

本手冊記錄 `predict_trade_project_lead_leg` 的 GitHub 與 EC2 更新流程。EC2 位置、目錄與 PM2 名稱依最近一次讀取交易資料時確認的設定記錄；部署前仍須核對，尤其專案完成 Rust runtime 切換後，不能假設舊 PM2 命令仍適用。

## 已知位置

- 本機專案：`D:\code\predict_trade_project_lead_leg`
- Git remote：`https://github.com/chester-bincentive/predict_trade_project_pair_trade.git`
- Git branch：`main`
- EC2 SSH：`ec2-user@3.252.134.166`
- EC2 專案目錄：`/home/ec2-user/predict_trade_project_pair_trade`
- 已知 PM2 app：`predict-trade-project-pair-trade`

SSH 使用本機已設定的 OpenSSH identity/agent；不要把私鑰、`.env`、API token 或 webhook 寫進本手冊或 Git。

## 1. 本機檢查、提交並推送 GitHub

在 PowerShell：

```powershell
Set-Location D:\code\predict_trade_project_lead_leg
git status --short --branch
git remote -v
git diff --stat
git diff
```

確認修改內容與分支正確。只 stage 本次要發布的檔案，不要在有未追蹤資料時盲目執行 `git add -A`；特別檢查 `data/`、`.env`、資料庫、金鑰與本機環境目錄。

```powershell
git add <本次要發布的檔案>
git diff --cached --stat
git diff --cached
git commit -m "<描述本次變更>"
git push origin main
git rev-parse --short HEAD
```

記下推上去的 commit SHA，作為 EC2 更新後的比對值。若有任何不屬於本次工作的本機修改，不要一併提交。

## 2. 連線並更新 EC2

從本機 PowerShell 連線：

```powershell
ssh ec2-user@3.252.134.166
```

SSH 登入後，在 EC2 執行：

```bash
cd /home/ec2-user/predict_trade_project_pair_trade
git status --short --branch
git fetch origin
git log -1 --oneline origin/main
git pull --ff-only origin main
git rev-parse --short HEAD
```

確認 EC2 HEAD 與本機剛推送的 commit SHA 相同。若 `git status` 顯示 EC2 有本地修改，或 `git pull --ff-only` 拒絕更新，先檢查差異並保留現場；不要用 `git reset --hard`、強制覆蓋或刪除檔案來排除問題。

更新程式碼不代表 Rust binary 已更新。GitHub Actions 在 `rust_order_gateway/**` 變更後，會為 Linux x86_64 建置 release binary 並保留 30 天。EC2 應下載與部署 commit 相同的成功 workflow artifact，解壓到 `rust_order_gateway/target/release/pair_order_gateway`，再重啟 PM2。EC2 不需要安裝 Rust 或執行 cargo build。若 PM2 app 名稱或啟動命令已變更，先用 `pm2 status` 和 `pm2 describe <app>` 核對。

### 下載 CI binary

EC2 使用已登入且有此 repo 讀取權限的 GitHub CLI。先確認 workflow 的成功 run 對應目前部署 commit，再下載 artifact：

```bash
gh run list --workflow "Build Rust gateway for EC2" --branch main --limit 5
gh run download <成功的-run-id> --name pair_order_gateway-linux-x86_64 --dir /tmp/pair-order-gateway
tar -xzf /tmp/pair-order-gateway/pair_order_gateway-linux-x86_64.tar.gz -C /tmp/pair-order-gateway
install -D -m 0755 /tmp/pair-order-gateway/pair_order_gateway rust_order_gateway/target/release/pair_order_gateway
rust_order_gateway/target/release/pair_order_gateway --version
```

確認 binary 版本命令成功後，再依下方步驟重啟 PM2。不要下載與目前 Git commit 不一致的 run artifact。

## 3. 僅重啟本專案 PM2 並驗證

只有確認更新成功、目標 app 名稱正確後才執行：

```bash
pm2 status
pm2 describe predict-trade-project-pair-trade
pm2 restart predict-trade-project-pair-trade
pm2 status
pm2 logs predict-trade-project-pair-trade --lines 100
```

檢查 app 為 `online`、重啟時間/PID 已更新、啟動日誌沒有 import/build/config/database 錯誤，並確認 EC2 commit SHA 正確。查看 logs 後按 `Ctrl+C` 只會結束 log tail，不會停止 PM2 app。

不要使用 `pm2 restart all`，也不要清除 PM2 logs 或交易資料庫作為一般部署步驟。只有 PM2 啟動清單有刻意變更時，才另行評估是否需要 `pm2 save`。

## 常見阻礙

- SSH `Permission denied`：確認 EC2 SSH identity/agent，以及 EC2 security group 是否允許目前出口 IP；不要把私鑰貼到聊天或 repo。
- GitHub push 被拒：確認目前 branch、remote、登入狀態及是否需要先整合遠端 commit；不要強制 push 覆蓋遠端歷史。
- EC2 pull 被拒或有 dirty working tree：先保存並檢查差異，確認 `.env`、SQLite DB 與其他機器本地資料仍在；不要 reset 或覆蓋。
- PM2 找不到該名稱：列出 `pm2 status`，再核對實際 app 名稱與 `pm2 describe` 的 script/args；不要重啟其他專案。
- 重啟後不是 `online`：先查該 app 的 PM2 logs 與錯誤原因，再決定是否修復；不要反覆重啟掩蓋錯誤。
