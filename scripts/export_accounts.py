"""從共用庫 nexus.d_tokens（Cloud SQL internal-tool）匯出 D 帳號 token，覆寫 accounts.json。

只讀 source='adtools' 的帳號（手動維護的，非 dctool 鏡像）。用法：

    DB_PASSWORD='...' python3 scripts/export_accounts.py

密碼建議從 GCP Secret Manager 取，不要寫死：
    gcloud secrets versions access latest --secret="ad-tools-timeoff-db-password" --project=demo-project
"""

import json
import os
import sys
from pathlib import Path

import pymysql

DB_HOST = "35.234.61.181"
DB_PORT = 3306
DB_USER = "popin"
DB_NAME = "ad_tools"  # 連線預設庫；d_tokens 實際在 nexus schema，用 db.table 全名查
TOKENS_DB = "nexus"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUT_PATH = Path(os.environ.get("OUT_PATH", PROJECT_ROOT / "accounts.json"))


def main() -> None:
    password = os.environ.get("DB_PASSWORD")
    if not password:
        print("ERROR: 請先 export DB_PASSWORD 再執行", file=sys.stderr)
        sys.exit(1)

    conn = pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=password,
        database=DB_NAME,
        ssl={"ssl": {}},
        connect_timeout=10,
    )
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                f"""
                SELECT id, account_id, account_name, account_source, token, source, updated_time
                FROM {TOKENS_DB}.d_tokens
                WHERE source = 'adtools'
                ORDER BY account_name
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    accounts = {}
    for r in rows:
        key = (r["account_name"] or r["account_id"] or str(r["id"])).strip()
        accounts[key] = {
            "account_id": r["account_id"],
            "account_name": r["account_name"],
            "account_source": r["account_source"],
            "token": r["token"],
        }

    OUT_PATH.write_text(
        json.dumps({"accounts": accounts}, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"匯出 {len(accounts)} 筆帳號 -> {OUT_PATH}")


if __name__ == "__main__":
    main()
