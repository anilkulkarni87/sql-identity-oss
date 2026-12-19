"""Authentication, per-user adapter scoping, and startup security guards for remote `/mcp`."""

from __future__ import annotations

import os
from contextvars import ContextVar
from typing import Any, Optional

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from . import dependencies as deps

CURRENT_MCP_USER_KEY: ContextVar[Optional[str]] = ContextVar("idr_mcp_user_key", default=None)

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_TRUTHY = frozenset({"1", "true", "yes", "on"})


def is_remote_mcp_enabled() -> bool:
    """Return True only when remote Streamable HTTP `/mcp` is explicitly opted in."""
    return os.getenv("IDR_ENABLE_REMOTE_MCP", "false").strip().lower() in _TRUTHY


def validate_startup_security(host: str) -> None:
    """Fail closed when binding to a non-loopback interface with insecure dev auth enabled."""
    normalized_host = (host or "127.0.0.1").strip().lower()
    if normalized_host in _LOOPBACK_HOSTS:
        return
    if deps.OIDC_ISSUER or os.getenv("DATABRICKS_APP_NAME"):
        return
    if not deps._is_dev_auth_allowed():
        return
    if os.getenv("IDR_ALLOW_PUBLIC_DEV_AUTH", "false").strip().lower() in _TRUTHY:
        return
    raise RuntimeError(
        f"Refusing to bind to non-loopback host '{host}' with IDR_ALLOW_INSECURE_DEV_AUTH=true "
        "and no OIDC issuer configured. Bind to 127.0.0.1, configure IDR_AUTH_ISSUER, "
        "or explicitly set IDR_ALLOW_PUBLIC_DEV_AUTH=true (unsafe)."
    )


def get_scoped_mcp_adapter() -> Any:
    """Return the authenticated remote MCP user's adapter; never fall back across users."""
    mcp_user_key = CURRENT_MCP_USER_KEY.get()
    if mcp_user_key is None:
        return None
    adapter = deps.get_manager().get_adapter_for_user(mcp_user_key)
    if adapter is None:
        raise RuntimeError(
            "No warehouse connected for authenticated MCP user. "
            "Connect via POST /api/setup/connect first."
        )
    return adapter


class MCPAuthMiddleware:
    """Pure ASGI middleware enforcing auth and per-user context scoping on mounted `/mcp`."""

    def __init__(self, app: Any):
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        request = Request(scope)
        auth_header = request.headers.get("authorization", "")
        bearer: Optional[str] = None
        if auth_header.lower().startswith("bearer "):
            bearer = auth_header[7:].strip() or None

        try:
            user = await deps.get_current_user(token=bearer, request=request)
        except HTTPException as exc:
            headers = dict(exc.headers or {})
            if exc.status_code == 401 and "WWW-Authenticate" not in headers:
                headers["WWW-Authenticate"] = "Bearer"
            resp = JSONResponse(
                status_code=exc.status_code,
                content={"detail": exc.detail},
                headers=headers,
            )
            await resp(scope, receive, send)
            return

        user_key = deps.get_user_key(user)
        token = CURRENT_MCP_USER_KEY.set(user_key)
        try:
            await self.app(scope, receive, send)
        finally:
            CURRENT_MCP_USER_KEY.reset(token)
