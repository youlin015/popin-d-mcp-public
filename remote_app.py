"""streamable-http 遠端部署入口，內建簡化版 OAuth（見 oauth_provider.py）。

全部工具原封不動搬遷（跟 rix-mcp / mgid-mcp 同一套骨架）。
"""

import os
from pathlib import Path

import uvicorn
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse

from oauth_provider import _LOGIN_FORM, SharedCodeAuthProvider

_dotenv_blob = os.environ.get("POPIND_DOTENV_BLOB", "").strip()
if _dotenv_blob:
    (Path(__file__).resolve().parent / ".env").write_text(_dotenv_blob)

from mcp.server.auth.provider import ProviderTokenVerifier
from mcp.server.auth.settings import AuthSettings, ClientRegistrationOptions

from server import mcp

mcp.settings.transport_security.enable_dns_rebinding_protection = False
mcp.settings.stateless_http = True

_PUBLIC_URL = os.environ.get("POPIND_MCP_PUBLIC_URL", "").strip().rstrip("/")
if not _PUBLIC_URL:
    raise RuntimeError("缺少必要環境變數 POPIND_MCP_PUBLIC_URL")

_ACCESS_CODE = os.environ.get("POPIND_MCP_ACCESS_CODE", "").strip()
if not _ACCESS_CODE:
    raise RuntimeError("缺少必要環境變數 POPIND_MCP_ACCESS_CODE")

_provider = SharedCodeAuthProvider(access_code=_ACCESS_CODE, issuer_url=_PUBLIC_URL, namespace="popind")
mcp._auth_server_provider = _provider
# 只設 _auth_server_provider 不會讓 FastMCP 驗證請求帶的 token——那個自動接線
# （auth_server_provider → ProviderTokenVerifier）只在建構 FastMCP(...) 時透過
# 建構子參數傳入才會發生；建構後才賦值屬性會讓 _token_verifier 停在 None，
# /mcp 端點就完全不會被 RequireAuthMiddleware 包住（2026-08-21 實測發現：
# 完全不帶 Authorization header 一樣拿到 200，OAuth 授權頁形同虛設）。
# 必須手動補上這行才會真的驗證。
mcp._token_verifier = ProviderTokenVerifier(_provider)
mcp.settings.auth = AuthSettings(
    issuer_url=_PUBLIC_URL,
    resource_server_url=f"{_PUBLIC_URL}{mcp.settings.streamable_http_path}",
    client_registration_options=ClientRegistrationOptions(enabled=True),
)


@mcp.custom_route("/login", methods=["GET", "POST"])
async def login(request: Request):
    if request.method == "GET":
        pending = request.query_params.get("pending", "")
        return HTMLResponse(_LOGIN_FORM.format(pending=pending, error=""))
    form = await request.form()
    pending = str(form.get("pending", ""))
    code = str(form.get("code", ""))
    redirect_url = await _provider.complete_login(pending, code)
    if redirect_url is None:
        return HTMLResponse(
            _LOGIN_FORM.format(pending=pending, error="<p style='color:red'>存取碼錯誤，請再試一次</p>"),
            status_code=401,
        )
    return RedirectResponse(url=redirect_url, status_code=302)


app = mcp.streamable_http_app()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    uvicorn.run(app, host="0.0.0.0", port=port)
