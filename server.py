"""D（Discovery / popin，s2s.popin.cc）唯讀 MCP server。

只封裝 popin Discovery API 的唯讀查詢（campaign / 廣告素材 / 成效報表），
不提供任何建立、修改、刪除等寫入操作。邏輯移植自 ad-tool/src/core/popin.ts
（含限流重試、bulk 報表 7 天切段/分頁）。
"""

import base64
import hashlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv
from mcp.server.fastmcp import FastMCP

PROJECT_ROOT = Path(__file__).resolve().parent
load_dotenv(PROJECT_ROOT / ".env")

BASE_URL = os.environ.get("POPIND_API_BASE", "https://s2s.popin.cc")

mcp = FastMCP("popin-d-report")

# 共用連線：所有請求走同一個 Session 重用底層 TCP/TLS 連線。
# 認證資訊一律用每次呼叫自帶的 header 傳遞，不依賴 Session 隱含狀態，多執行緒共用安全。
_session = requests.Session()

# ---------- 帳號：即時查 ad-tool 共用 Cloud SQL（nexus.d_tokens），唯讀 ----------
# 2026-09-10 起改成即時查 DB，取代舊的 accounts.json 離線快照——舊版本快照會跟
# ad-tool 網頁新增的帳號對不齊（曾經 accounts.json 235 筆 vs DB 246 筆），
# 且欄位完全對得上（account_id/account_name/account_source/token），沒有缺口，
# 不需要像 mgid-mcp 那樣保留本地檔案並存。見 mgid-mcp 專案的
# docs/superpowers/plans/2026-09-10-cloudsql-accounts-plan.md 同一批改造。

def _d_tokens_db():
    import pymysql

    return pymysql.connect(
        unix_socket=os.environ.get("POPIND_DB_SOCKET") or None,
        host=os.environ.get("POPIND_DB_HOST") or None,
        port=int(os.environ.get("POPIND_DB_PORT", 3306)),
        user=os.environ["POPIND_DB_USER"],
        password=os.environ["POPIND_DB_PASSWORD"],
        database="nexus",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=10,
    )


def _lookup_d_account(account: str) -> dict:
    """精確比對 account_id，或模糊比對 account_name；恰好一筆才回傳，否則丟明確錯誤。"""
    conn = _d_tokens_db()
    try:
        with conn.cursor() as cur:
            if account.isdigit():
                cur.execute(
                    "SELECT account_id, account_name, token FROM nexus.d_tokens WHERE account_id=%s",
                    (account,),
                )
            else:
                cur.execute(
                    "SELECT account_id, account_name, token FROM nexus.d_tokens WHERE account_name LIKE %s",
                    (f"%{account}%",),
                )
            rows = cur.fetchall()
    finally:
        conn.close()

    if not rows:
        raise ValueError(f"未知帳號 {account!r}：nexus.d_tokens 查無符合的 account_id/account_name")
    if len(rows) > 1:
        candidates = ", ".join(f"{r['account_id']}({r['account_name']})" for r in rows)
        raise ValueError(f"帳號 {account!r} 模糊比對到多筆，請改用精確的 account_id：{candidates}")
    return rows[0]


def _list_d_accounts() -> list[dict]:
    conn = _d_tokens_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT account_id, account_name FROM nexus.d_tokens ORDER BY account_name")
            return cur.fetchall()
    finally:
        conn.close()


def _account_token(account: str = "", token: str = "") -> str:
    """回傳帳號原始 token（用於換 access_token 的 Basic auth）。

    account/token 二選一，token 優先。account 支援精確 account_id 或模糊 account_name，
    即時查 nexus.d_tokens，資料庫改了不用重啟/redeploy 就能查到。
    """
    if token:
        return token
    if account:
        return _lookup_d_account(account)["token"]
    raise ValueError("請提供 account（account_id 或 account_name 關鍵字）或 token（原始帳號 token）其中之一")


# ---------- 限流重試批次請求（移植自 http.ts batchFetch） ----------

def _is_rate_limited(status: int, text: str) -> bool:
    # popin 限流有兩種：報表流量限制 / IP 速率限制，皆可能以 429 或 code:1 + operateTooMuch
    # 訊息出現。不重試會被當「查無資料」靜默吞掉，導致報表數字偷偷短少。
    return status == 429 or "operateTooMuch" in text


def _fetch_one(url: str, headers: dict, method: str = "GET", max_retries: int = 3, timeout: int = 30) -> str:
    attempt = 0
    while True:
        try:
            resp = _session.request(method, url, headers=headers, timeout=timeout)
            text = resp.text
            if _is_rate_limited(resp.status_code, text) and attempt < max_retries:
                attempt += 1
                time.sleep(0.5 * attempt)
                continue
            return text
        except requests.RequestException:
            if attempt < max_retries:
                attempt += 1
                time.sleep(0.5 * attempt)
                continue
            return ""


def _batch_fetch(reqs: list[tuple[str, dict]], batch_size: int = 3, max_retries: int = 3) -> list[str]:
    """併發送出多個請求（url, headers），回傳文字內容，順序對應輸入。內建限流重試＋批次間節流。"""
    results: list[str] = [""] * len(reqs)
    for start in range(0, len(reqs), batch_size):
        batch = reqs[start : start + batch_size]
        with ThreadPoolExecutor(max_workers=max(1, len(batch))) as pool:
            futures = {
                pool.submit(_fetch_one, url, headers, "GET", max_retries): start + i
                for i, (url, headers) in enumerate(batch)
            }
            for fut, idx in futures.items():
                results[idx] = fut.result()
        if start + batch_size < len(reqs):
            time.sleep(0.35)
    return results


# ---------- popin Discovery API（移植自 popin.ts） ----------


def _get_access_token(account_token: str) -> str:
    """用帳號原始 token 換 access_token。每次現取，不做長期快取——access_token 時效未知。"""
    basic = base64.b64encode(account_token.encode()).decode()
    text = _fetch_one(
        f"{BASE_URL}/data/v1/authentication",
        {
            "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
            "Authorization": f"Basic {basic}",
            "Content-Length": "0",
        },
        method="POST",
    )
    try:
        data = json.loads(text)
    except ValueError:
        raise RuntimeError(f"認證失敗：popin API 回非 JSON 回應（{text[:120] or '空回應'}）")
    if not data.get("access_token"):
        raise RuntimeError(f"認證失敗，請確認帳號 token（API 回應: {text[:200]}）")
    return data["access_token"]


def _get_campaigns(access_token: str) -> list[dict]:
    text = _fetch_one(
        f"{BASE_URL}/discovery/api/v2/campaign/lists?country_id=tw",
        {"Authorization": f"Bearer {access_token}"},
    )
    data = json.loads(text)
    return data.get("data") or []


def _get_ad_lists(access_token: str, campaign_ids: list[str], batch_size: int = 3) -> list[dict]:
    reqs = [
        (f"{BASE_URL}/discovery/api/v2/ad/{cid}/lists", {"Authorization": f"Bearer {access_token}"})
        for cid in campaign_ids
    ]
    texts = _batch_fetch(reqs, batch_size=batch_size)
    ads: list[dict] = []
    for t in texts:
        try:
            data = json.loads(t)
            if data.get("data"):
                ads.extend(data["data"])
        except ValueError:
            pass  # 忽略單筆解析失敗
    return ads


def _normalize_image(url: str) -> str:
    """移除 __scv 後綴並補回副檔名（對應舊 ad_preview.php）。"""
    m = re.search(r"\.([a-zA-Z0-9]+)(?:__scv.*)?$", url)
    ext = m.group(1) if m else "jpg"
    base = re.sub(r"__scv.*$", "", url)
    base = re.sub(r"\.[a-zA-Z0-9]+$", "", base)
    return f"{base}.{ext}"


def _add_days(ymd: str, n: int) -> str:
    dt = datetime.strptime(ymd, "%Y%m%d") + timedelta(days=n)
    return dt.strftime("%Y%m%d")


def _split_windows(sd: str, ed: str, max_days: int) -> list[tuple[str, str]]:
    """把 [sd, ed]（含端點）切成每段最多 max_days 天的子區間。"""
    windows: list[tuple[str, str]] = []
    start = sd
    while start <= ed:
        end = _add_days(start, max_days - 1)
        windows.append((start, end if end <= ed else ed))
        start = _add_days(end, 1)
    return windows


def _fetch_bulk_window(access_token: str, campaign_ids: list[str], start_date: str, end_date: str) -> list[dict]:
    """單一 ≤7 天區間：抓回 detail[] 每列全部欄位（CampaignIds header 上限 10、PageSize 上限 100，逐頁抓完）。"""
    groups = [campaign_ids[i : i + 10] for i in range(0, len(campaign_ids), 10)]

    def req_for(group: list[str], page: int) -> tuple[str, dict]:
        return (
            f"{BASE_URL}/discovery/api/v2/ad/{start_date}/{end_date}/date_reporting",
            {
                "Authorization": f"Bearer {access_token}",
                "CampaignIds": ",".join(group),
                "PageSize": "100",
                "CurrentPage": str(page),
            },
        )

    rows: list[dict] = []

    def parse(text: str) -> int:
        data = json.loads(text)  # 空字串/壞回應 → ValueError
        if str(data.get("code")) != "0":
            raise RuntimeError(f"bulk date_reporting code={data.get('code')} {data.get('message', '')}".strip())
        detail = (data.get("data") or {}).get("detail") or []
        for r in detail:
            if isinstance(r, dict):
                rows.append(r)
        return int((data.get("data") or {}).get("total") or 0)

    # 併發與重試額度：bulk 端點受 IP 速率限制，較保守
    first_reqs = [req_for(g, 1) for g in groups]
    first_texts = _batch_fetch(first_reqs, batch_size=4, max_retries=5)
    more_reqs: list[tuple[str, dict]] = []
    for gi, text in enumerate(first_texts):
        total = parse(text)
        page = 2
        while (page - 1) * 100 < total:
            more_reqs.append(req_for(groups[gi], page))
            page += 1
    if more_reqs:
        more_texts = _batch_fetch(more_reqs, batch_size=4, max_retries=5)
        for text in more_texts:
            parse(text)
    return rows


def _get_ad_report_bulk(access_token: str, campaign_ids: list[str], start_date: str, end_date: str) -> list[dict]:
    """bulk 端點單次區間上限 7 天（超過回 code=80008），內部自動切段依序打。"""
    rows: list[dict] = []
    for ws, we in _split_windows(start_date, end_date, 7):
        rows.extend(_fetch_bulk_window(access_token, campaign_ids, ws, we))
    return rows


def _get_campaign_device_reports(
    access_token: str, campaign_ids: list[str], start_date: str, end_date: str
) -> list[dict]:
    """campaign 層 date_reporting + platform_cv=1，取裝置維度細分（ad 層拿不到）。"""
    reqs = [
        (
            f"{BASE_URL}/discovery/api/v2/campaign/{cid}/{start_date}/{end_date}/date_reporting?platform_cv=1",
            {"Authorization": f"Bearer {access_token}"},
        )
        for cid in campaign_ids
    ]
    texts = _batch_fetch(reqs, batch_size=8)
    out: list[dict] = []
    for cid, text in zip(campaign_ids, texts):
        try:
            data = json.loads(text)
            if str(data.get("code")) != "0":
                continue  # Video Ads / Wave 的 campaign 回非 0，跳過
            d = data.get("data")
            rows = d if isinstance(d, list) else list(d.values()) if isinstance(d, dict) else []
            for x in rows:
                if isinstance(x, dict):
                    out.append({**x, "campaign_id": cid})
        except ValueError:
            pass  # 單筆解析失敗略過
    return out


# ---------- 快取（同 mgid-mcp 的 _cached_list 模式：本機檔案、24h TTL、refresh 繞過） ----------

_CACHE_DIR = PROJECT_ROOT / ".cache"
_CACHE_TTL_SECONDS = 24 * 3600

# Cloud Run 的容器檔案系統是 per-instance、非持久化的：本機檔案快取在雲端部署下
# 只在單一 instance 存活期間有效，不同 instance／使用者之間完全不共用，24 小時
# TTL 形同虛設。設定這個環境變數（指向一個 GCS bucket）後，改用 GCS object 當
# 快取後端，讓所有 instance 共用同一份快取；未設定時（本機開發）行為不變，繼續
# 用本機 .cache/ 檔案。
_CACHE_GCS_BUCKET = os.environ.get("POPIN_D_CACHE_GCS_BUCKET", "").strip()
_gcs_bucket = None
if _CACHE_GCS_BUCKET:
    from google.cloud import storage as _gcs_storage

    _gcs_bucket = _gcs_storage.Client().bucket(_CACHE_GCS_BUCKET)


def _redact_params(params: dict) -> dict:
    """寫入快取檔前遮蔽原始 token，避免明碼落地——快取檔名的雜湊 key 仍以未遮蔽的 params 算出。"""
    return {k: ("<redacted>" if k == "token" and v else v) for k, v in params.items()}


def _cache_key(name: str, params: dict) -> str:
    """以工具名 + 全部參數（含 token）算出快取 key，確保不同帳號/token 不會誤共用同一筆快取。"""
    canonical = json.dumps({"tool": name, "params": params}, sort_keys=True, ensure_ascii=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()[:16]
    return f"{name}-{digest}"


def _cache_read(key: str) -> str | None:
    """讀快取原始 JSON 字串；查無或讀取失敗回 None（降級為 miss）。"""
    if _gcs_bucket is not None:
        try:
            blob = _gcs_bucket.blob(f"{key}.json")
            return blob.download_as_text() if blob.exists() else None
        except Exception:
            return None
    path = _CACHE_DIR / f"{key}.json"
    try:
        return path.read_text(encoding="utf-8") if path.exists() else None
    except OSError:
        return None


def _cache_write(key: str, payload: str) -> None:
    """寫快取；失敗一律吞掉——快取是加速手段，不該成為新的故障點。"""
    if _gcs_bucket is not None:
        try:
            _gcs_bucket.blob(f"{key}.json").upload_from_string(
                payload, content_type="application/json"
            )
        except Exception:
            pass
        return
    try:
        _CACHE_DIR.mkdir(exist_ok=True)
        (_CACHE_DIR / f"{key}.json").write_text(payload, encoding="utf-8")
    except OSError:
        pass


def _cached(name: str, params: dict, fetch, refresh: bool = False) -> dict:
    """執行 fetch 並快取結果，回傳 {_cache: {...}, data: ...}。

    refresh=True 時跳過讀取（但仍會寫入新結果）。快取讀寫失敗一律降級為直接呼叫 fetch。
    快取後端見 _cache_read/_cache_write（本機檔案或 GCS，取決於
    POPIN_D_CACHE_GCS_BUCKET 是否設定）。
    """
    key = _cache_key(name, params)

    if not refresh:
        raw = _cache_read(key)
        if raw is not None:
            try:
                entry = json.loads(raw)
                age = time.time() - entry["cached_at"]
                if age < _CACHE_TTL_SECONDS:
                    return {
                        "_cache": {
                            "status": "hit",
                            "cached_at": entry["cached_at_iso"],
                            "age_seconds": int(age),
                            "note": "清單/報表快取；要取最新資料請帶 refresh=True",
                        },
                        "data": entry["data"],
                    }
            except (ValueError, KeyError):
                pass  # 快取毀損視同 miss

    data = fetch()
    now = time.time()
    _cache_write(
        key,
        json.dumps(
            {
                "cached_at": now,
                "cached_at_iso": datetime.fromtimestamp(now).isoformat(timespec="seconds"),
                "tool": name,
                "params": _redact_params(params),
                "data": data,
            },
            ensure_ascii=False,
        ),
    )

    return {"_cache": {"status": "refresh" if refresh else "miss", "cached_at": None}, "data": data}


# ---------- MCP tools ----------


@mcp.tool()
def popin_d_list_accounts() -> list[dict]:
    """列出所有可用 D 帳號（即時查 nexus.d_tokens，不含 token）。

    account 參數可傳 account_id 精確比對，或 account_name 的關鍵字模糊比對。
    """
    return [{"account": r["account_id"], "account_id": r["account_id"], "account_name": r["account_name"]} for r in _list_d_accounts()]


@mcp.tool()
def popin_d_list_campaigns(account: str = "", token: str = "", refresh: bool = False) -> dict:
    """列出該帳號（country_id=tw）所有 campaign。

    account   accounts.json 的帳號 key。
    token     選填，直接帶入原始帳號 token，優先於 account——DB 有新帳號但
              accounts.json 還沒重新匯出時可以先這樣查。
    清單快取 24 小時，refresh=True 強制重取。
    """
    acct_token = _account_token(account, token)

    def fetch() -> list[dict]:
        access_token = _get_access_token(acct_token)
        return _get_campaigns(access_token)

    return _cached("popin_d_list_campaigns", {"account": account, "token": token}, fetch, refresh=refresh)


@mcp.tool()
def popin_d_list_ads(campaign_id: str, account: str = "", token: str = "", refresh: bool = False) -> dict:
    """列出 campaign 底下「有圖片」的廣告素材（asset_id / title / 縮圖網址），供挑選 asset。

    account/token 二選一（同 popin_d_list_campaigns，token 優先）。清單快取 24 小時，refresh=True 強制重取。
    """
    acct_token = _account_token(account, token)

    def fetch() -> list[dict]:
        access_token = _get_access_token(acct_token)
        ads = _get_ad_lists(access_token, [campaign_id])
        return [
            {"asset_id": str(ad["mongo_id"]), "title": ad.get("title", ""), "image": _normalize_image(ad["image"])}
            for ad in ads
            if ad.get("mongo_id") and ad.get("image")
        ]

    return _cached(
        "popin_d_list_ads", {"account": account, "token": token, "campaign_id": campaign_id}, fetch, refresh=refresh
    )


@mcp.tool()
def popin_d_ad_report(
    campaign_ids: list[str],
    start_date: str,
    end_date: str,
    account: str = "",
    token: str = "",
    ad_ids: list[str] | None = None,
    refresh: bool = False,
) -> dict:
    """取 campaign 底下逐廣告成效報表（bulk 端點，日期格式 YYYYMMDD）。

    campaign_ids  一批 campaign id（超過 10 個會自動分組打）。
    ad_ids        選填；只回這幾支廣告的列（bulk 回應本身已含全部廣告，這裡是事後篩選）。
    account/token 二選一（token 優先）。報表快取 24 小時，refresh=True 強制重取。
    """
    acct_token = _account_token(account, token)

    def fetch() -> list[dict]:
        access_token = _get_access_token(acct_token)
        rows = _get_ad_report_bulk(access_token, campaign_ids, start_date, end_date)
        if ad_ids:
            wanted = set(ad_ids)
            rows = [r for r in rows if str(r.get("ad_id")) in wanted]
        return rows

    params = {
        "account": account,
        "token": token,
        "campaign_ids": campaign_ids,
        "start_date": start_date,
        "end_date": end_date,
        "ad_ids": ad_ids,
    }
    return _cached("popin_d_ad_report", params, fetch, refresh=refresh)


@mcp.tool()
def popin_d_campaign_device_report(
    campaign_ids: list[str],
    start_date: str,
    end_date: str,
    account: str = "",
    token: str = "",
    refresh: bool = False,
) -> dict:
    """取 campaign 層裝置維度細分報表（pc/mobile/tablet/xbox × 各轉換事件，日期格式 YYYYMMDD）。

    Video Ads / Wave 的 campaign 會被 API 跳過（回非 0），不影響其餘 campaign。
    account/token 二選一（token 優先）。報表快取 24 小時，refresh=True 強制重取。
    """
    acct_token = _account_token(account, token)

    def fetch() -> list[dict]:
        access_token = _get_access_token(acct_token)
        return _get_campaign_device_reports(access_token, campaign_ids, start_date, end_date)

    params = {
        "account": account,
        "token": token,
        "campaign_ids": campaign_ids,
        "start_date": start_date,
        "end_date": end_date,
    }
    return _cached("popin_d_campaign_device_report", params, fetch, refresh=refresh)


if __name__ == "__main__":
    mcp.run()
