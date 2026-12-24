"""Authentication, per-user adapter scoping, and startup security guards for remote `/mcp`."""

from __future__ import annotations

import os
import time
from collections import deque
from contextvars import ContextVar
from typing import Any, Deque, Dict, Optional

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from . import dependencies as deps

CURRENT_MCP_USER_KEY: ContextVar[Optional[str]] = ContextVar("idr_mcp_user_key", default=None)
CURRENT_MCP_USER: ContextVar[Optional[Dict[str, Any]]] = ContextVar("idr_mcp_user", default=None)

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_TRUTHY = frozenset({"1", "true", "yes", "on"})
_SECURITY_HEADERS = (
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"strict-origin-when-cross-origin"),
    (b"permissions-policy", b"camera=(), microphone=(), geolocation=()"),
)
_RATE_LIMIT_EXEMPT_PATHS = frozenset({"/api/health", "/metrics"})


def is_remote_mcp_enabled() -> bool:
    """Return True only when remote Streamable HTTP `/mcp` is explicitly opted in."""
    return os.getenv("IDR_ENABLE_REMOTE_MCP", "false").strip().lower() in _TRUTHY


def validate_startup_security(host: str) -> None:
    """Fail closed when binding to a non-loopback interface with insecure dev auth enabled."""
    normalized_host = (host or "127.0.0.1").strip().lower()
    if normalized_host in _LOOPBACK_HOSTS:
        return
    if deps.OIDC_ISSUER or deps.is_managed_app_runtime():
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
    manager = deps.get_manager()
    adapter = manager.get_adapter_for_user(mcp_user_key)
    if adapter is None and deps.is_managed_app_runtime():
        adapter = manager.get_adapter_for_user(deps.DEFAULT_SCOPE)
    if adapter is None:
        raise RuntimeError(
            "No warehouse connected for authenticated MCP user. "
            "Connect via POST /api/setup/connect first."
        )
    return adapter


def require_mcp_write_access() -> None:
    """Enforce RBAC write access for remote `/mcp` callers; no-op for local stdio."""
    user = CURRENT_MCP_USER.get()
    if user is None:
        return
    try:
        deps.require_write_access(current_user=user)
    except HTTPException as exc:
        raise PermissionError(str(exc.detail)) from exc


def configure_mcp_transport_security(mcp_obj: Any) -> None:
    """Configure FastMCP Host validation for cloud app ingress or explicit allowed hosts."""
    ts = getattr(getattr(mcp_obj, "settings", None), "transport_security", None)
    if ts is None:
        return

    raw_hosts = os.getenv("IDR_MCP_ALLOWED_HOSTS", "").strip()
    if raw_hosts:
        ts.enable_dns_rebinding_protection = True
        allowed = list(getattr(ts, "allowed_hosts", []) or [])
        for entry in raw_hosts.split(","):
            host = entry.strip()
            if not host:
                continue
            if host not in allowed:
                allowed.append(host)
            if ":" not in host:
                wildcard_port = f"{host}:*"
                if wildcard_port not in allowed:
                    allowed.append(wildcard_port)
        ts.allowed_hosts = allowed
    elif deps.is_managed_app_runtime():
        # Databricks Apps / Snowflake SPCS terminate TLS and validate Host/SSO at platform ingress.
        ts.enable_dns_rebinding_protection = False


class MCPPathNormalizeMiddleware:
    """Rewrite exact `/mcp` to `/mcp/` so Starlette Mount does not issue a 307 redirect on POST."""

    def __init__(self, app: Any):
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "http" and scope.get("path") == "/mcp":
            scope = {**scope, "path": "/mcp/"}
        await self.app(scope, receive, send)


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
        user_tok = CURRENT_MCP_USER.set(user)
        if scope.get("path") == "/mcp/mcp":
            scope = {**scope, "path": "/mcp/"}
        elif scope.get("path") in ("", "/mcp"):
            scope = {**scope, "path": "/"}
        try:
            await self.app(scope, receive, send)
        finally:
            CURRENT_MCP_USER.reset(user_tok)
            CURRENT_MCP_USER_KEY.reset(token)


class SecurityHeadersMiddleware:
    """Pure ASGI middleware adding baseline security headers without overriding existing ones."""

    def __init__(self, app: Any):
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start":
                headers = list(message.get("headers") or [])
                existing = {k.lower() for k, _ in headers}
                for key, val in _SECURITY_HEADERS:
                    if key not in existing:
                        headers.append((key, val))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_headers)


class InMemoryRateLimitMiddleware:
    """Per-client-IP sliding-window HTTP rate limiter (exempts /api/health and /metrics)."""

    def __init__(
        self,
        app: Any,
        limit_per_minute: Optional[int] = None,
        window_seconds: float = 60.0,
        max_clients: int = 4096,
    ):
        self.app = app
        self._limit_override = limit_per_minute
        self.window_seconds = float(window_seconds)
        self.max_clients = int(max_clients)
        self._hits: Dict[str, Deque[float]] = {}

    def _effective_limit(self) -> int:
        if self._limit_override is not None:
            return int(self._limit_override)
        try:
            return int(os.getenv("IDR_RATE_LIMIT_PER_MINUTE", "300"))
        except ValueError:
            return 300

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        path = str(scope.get("path") or "")
        limit = self._effective_limit()
        if limit <= 0 or path in _RATE_LIMIT_EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        client = scope.get("client")
        client_ip = str(client[0]) if client else "unknown"
        now = time.monotonic()
        cutoff = now - self.window_seconds

        if len(self._hits) >= self.max_clients and client_ip not in self._hits:
            stale = [ip for ip, dq in self._hits.items() if not dq or dq[-1] < cutoff]
            for ip in stale:
                self._hits.pop(ip, None)
            if len(self._hits) >= self.max_clients:
                oldest = next(iter(self._hits))
                self._hits.pop(oldest, None)

        bucket = self._hits.setdefault(client_ip, deque())
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()

        if len(bucket) >= limit:
            retry_after = max(1, int(self.window_seconds - (now - bucket[0])) + 1)
            resp = JSONResponse(
                status_code=429,
                content={"detail": "Rate limit exceeded"},
                headers={"Retry-After": str(retry_after)},
            )
            await resp(scope, receive, send)
            return

        bucket.append(now)
        await self.app(scope, receive, send)
