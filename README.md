# popin-d-mcp

D（Discovery，`s2s.popin.cc`）平台**唯讀** MCP server。封裝 campaign / 廣告素材 / 成效報表查詢，
**刻意不提供任何建立／修改／刪除操作**。邏輯移植自 `ad-tool/src/core/popin.ts`。

## 設定

```bash
cd ~/projects/popin-d-mcp
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env    # 一般不需改，API base 有預設值
```

註冊到 Claude（`~/.claude.json` 的 `mcpServers`）：

```json
"popin-d-report": {
  "type": "stdio",
  "command": "/Users/popinyoulin/projects/popin-d-mcp/.venv/bin/python",
  "args": ["/Users/popinyoulin/projects/popin-d-mcp/server.py"],
  "env": {}
}
```

## 帳號 token

`accounts.json` 是從共用庫 `nexus.d_tokens`（Cloud SQL `internal-tool`，`source='adtools'`）
匯出的**離線快照**，不即時連 DB。DB 有新增/更新的帳號時，這裡不會自動看到，
兩個方式都能查：

- **`account` 參數**：`accounts.json` 裡的帳號 key（不分大小寫），要先重新匯出才會有新帳號
- **`token` 參數**：直接帶入原始帳號 token，不依賴 `accounts.json`，優先於 `account`

重新匯出 `accounts.json`：

```bash
DB_PASSWORD="$(gcloud secrets versions access latest --secret=ad-tools-timeoff-db-password --project=demo-project)" \
  python3 scripts/export_accounts.py
```

（腳本用到 `pymysql` / `cryptography`，只在匯出時需要，見 `requirements-dev.txt`，不會打包進部署映像。）

## 可用 tools

- `popin_d_list_accounts()` — 列出 `accounts.json` 中所有可用帳號（不含 token）
- `popin_d_list_campaigns(account?, token?, refresh?)` — 該帳號（tw）所有 campaign
- `popin_d_list_ads(campaign_id, account?, token?, refresh?)` — campaign 底下有圖片的素材（含縮圖）
- `popin_d_ad_report(campaign_ids, start_date, end_date, account?, token?, ad_ids?, refresh?)` — 逐廣告成效報表
- `popin_d_campaign_device_report(campaign_ids, start_date, end_date, account?, token?, refresh?)` — 裝置維度細分報表

清單／報表皆本機快取 24 小時（`.cache/`），`refresh=True` 強制重取；快取檔內的 `token` 一律遮蔽，不落地明碼。

## 遠端部署

架構同 `rix-mcp` / `mgid-mcp`：`remote_app.py` + `oauth_provider.py`（共用存取碼的簡化版 OAuth）+
`Dockerfile`（多階段建置，部署到 Cloud Run）。環境變數見 `.env.example` 的「僅遠端部署需要」區塊。
