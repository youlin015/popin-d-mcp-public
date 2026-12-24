"""簡化版 OAuth Authorization Server Provider。

底層仍是團隊共用一組存取碼（跟原本 Bearer Token 方案概念相同），差別只是包成標準
OAuth Authorization Code + PKCE 流程，讓 claude.ai／Claude Code 能自動探索
（`.well-known/oauth-authorization-server`）、自動註冊（Dynamic Client Registration），
不需要使用者手動填 Client ID/Secret 或自訂 Header。

不支援 refresh token：access token 直接給 1 年效期，過期後使用者重新走一次授權即可，
不需要額外實作 refresh 流程。

狀態（clients / pending logins / auth codes / access tokens）存在 Firestore（資料庫
`mcp-oauth-db`，collection 前綴用 `namespace` 區分不同 MCP 服務），不再放記憶體。
Cloud Run 服務閒置會縮到 0 個實例，重啟後記憶體內容全部消失——2026-08-21 實測發現這會
導致已註冊的 client/已核發的 token 憑空消失，使用者剛連線沒多久就被要求重新授權。
改成 Firestore 後，狀態不受實例重啟影響。
"""

import time

from google.cloud import firestore
from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    OAuthAuthorizationServerProvider,
    RefreshToken,
    construct_redirect_uri,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

_ACCESS_TOKEN_TTL_SECONDS = 365 * 24 * 3600
_AUTH_CODE_TTL_SECONDS = 300

_FIRESTORE_DATABASE = "mcp-oauth-db"


class SharedCodeAuthProvider(OAuthAuthorizationServerProvider[AuthorizationCode, RefreshToken, AccessToken]):
    def __init__(self, access_code: str, issuer_url: str, namespace: str) -> None:
        self._access_code = access_code
        self._issuer_url = issuer_url.rstrip("/")
        self._db = firestore.AsyncClient(database=_FIRESTORE_DATABASE)
        self._clients = self._db.collection(f"{namespace}_oauth_clients")
        self._pending = self._db.collection(f"{namespace}_oauth_pending")
        self._auth_codes = self._db.collection(f"{namespace}_oauth_codes")
        self._access_tokens = self._db.collection(f"{namespace}_oauth_tokens")

    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        snap = await self._clients.document(client_id).get()
        if not snap.exists:
            return None
        return OAuthClientInformationFull.model_validate(snap.to_dict())

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        await self._clients.document(client_info.client_id).set(client_info.model_dump(mode="json"))

    async def authorize(self, client: OAuthClientInformationFull, params: AuthorizationParams) -> str:
        import secrets

        pending_id = secrets.token_urlsafe(16)
        await self._pending.document(pending_id).set(
            {"client_id": client.client_id, "params": params.model_dump(mode="json")}
        )
        return f"{self._issuer_url}/login?pending={pending_id}"

    async def complete_login(self, pending_id: str, submitted_code: str) -> str | None:
        """給 /login 的 POST handler 呼叫；成功回傳要導回 client 的 redirect URL，失敗回傳 None。"""
        import secrets

        doc_ref = self._pending.document(pending_id)
        snap = await doc_ref.get()
        if not snap.exists:
            return None
        data = snap.to_dict()
        if not secrets.compare_digest(submitted_code.strip(), self._access_code):
            return None
        await doc_ref.delete()

        client_id = data["client_id"]
        params = AuthorizationParams.model_validate(data["params"])

        code = secrets.token_urlsafe(32)
        auth_code = AuthorizationCode(
            code=code,
            scopes=params.scopes or [],
            expires_at=time.time() + _AUTH_CODE_TTL_SECONDS,
            client_id=client_id,
            code_challenge=params.code_challenge,
            redirect_uri=params.redirect_uri,
            redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
            resource=params.resource,
        )
        await self._auth_codes.document(code).set(auth_code.model_dump(mode="json"))
        return construct_redirect_uri(str(params.redirect_uri), code=code, state=params.state)

    async def load_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: str
    ) -> AuthorizationCode | None:
        doc_ref = self._auth_codes.document(authorization_code)
        snap = await doc_ref.get()
        if not snap.exists:
            return None
        code = AuthorizationCode.model_validate(snap.to_dict())
        if code.expires_at < time.time():
            await doc_ref.delete()
            return None
        return code

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode
    ) -> OAuthToken:
        import secrets

        await self._auth_codes.document(authorization_code.code).delete()
        token = secrets.token_urlsafe(32)
        access = AccessToken(
            token=token,
            client_id=client.client_id,
            scopes=authorization_code.scopes,
            expires_at=int(time.time()) + _ACCESS_TOKEN_TTL_SECONDS,
            resource=authorization_code.resource,
        )
        await self._access_tokens.document(token).set(access.model_dump(mode="json"))
        return OAuthToken(
            access_token=token,
            token_type="bearer",
            expires_in=_ACCESS_TOKEN_TTL_SECONDS,
            scope=" ".join(authorization_code.scopes) if authorization_code.scopes else None,
        )

    async def load_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: str
    ) -> RefreshToken | None:
        return None

    async def exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RefreshToken,
        scopes: list[str],
    ) -> OAuthToken:
        raise NotImplementedError("此服務不支援 refresh token，access token 過期後請重新授權")

    async def load_access_token(self, token: str) -> AccessToken | None:
        doc_ref = self._access_tokens.document(token)
        snap = await doc_ref.get()
        if not snap.exists:
            return None
        access = AccessToken.model_validate(snap.to_dict())
        if access.expires_at and access.expires_at < time.time():
            await doc_ref.delete()
            return None
        return access

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        await self._access_tokens.document(token.token).delete()


_LOGIN_FORM = """<!doctype html>
<html lang="zh-Hant"><head><meta charset="utf-8"><title>popin-d-mcp 授權</title></head>
<body style="font-family:system-ui;max-width:28rem;margin:4rem auto;padding:0 1rem">
<h2>popin-d-mcp 遠端連線授權</h2>
<p>請輸入團隊存取碼：</p>
<form method="post">
  <input type="hidden" name="pending" value="{pending}">
  <input type="password" name="code" autofocus required
         style="width:100%;padding:.5rem;font-size:1rem">
  <button type="submit" style="margin-top:1rem;padding:.5rem 1rem">送出</button>
</form>
{error}
</body></html>"""
