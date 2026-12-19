"""Security hardening regression tests covering P0 #1–#5 and PII canary leak guards."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

import idr_api.dependencies as deps
from idr_api import mcp_auth
from idr_api.main import app
from idr_api.routers import ai as ai_router
from idr_api.routers import setup as setup_router
from idr_core.config import config_to_sql
from idr_core.connection_manager import ConnectionManager
from idr_core.llm import LLMClient, LLMConfig, validate_llm_base_url
from idr_core.privacy import PrivacyManager
from idr_core.runner import IDRRunner, RunConfig
from idr_core.segments import create_segment, materialize_segment
from idr_mcp import server as mcp_server

REPO_ROOT = Path(__file__).resolve().parent.parent


# --- P0 #1: Credential Discovery Lockdown ---


@pytest.mark.unit
def test_discovered_connections_requires_auth_and_strips_secrets(monkeypatch):
    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", False)
    monkeypatch.delenv("IDR_ALLOW_INSECURE_DEV_AUTH", raising=False)
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)

    client = TestClient(app)
    resp_unauth = client.get("/api/setup/discovered-connections")
    assert resp_unauth.status_code == 503

    # Viewer role must receive 403
    app.dependency_overrides[deps.get_current_user] = lambda: {
        "sub": "viewer-1",
        "roles": ["viewer"],
    }
    try:
        resp_viewer = client.get("/api/setup/discovered-connections")
        assert resp_viewer.status_code == 403
    finally:
        app.dependency_overrides.clear()

    # Admin role receives masked metadata + opaque discovery_id, zero secrets
    fake_conns = [
        {
            "id": "sf_1",
            "source": "env",
            "platform": "snowflake",
            "name": "Snowflake Prod",
            "description": "Snowflake",
            "masked_summary": "Account: acme | User: svc",
            "params": {
                "account": "acme",
                "user": "svc",
                "password": "SUPER_SECRET_PASSWORD",
                "access_token": "SECRET_TOKEN_123",
                "private_key": "-----BEGIN PRIVATE KEY-----",
                "private_key_passphrase": "KEY_PASS",
                "client_secret": "CLIENT_SECRET_XYZ",
            },
        }
    ]
    app.dependency_overrides[deps.get_current_user] = lambda: {
        "sub": "admin-1",
        "roles": ["admin"],
    }
    setup_router._DISCOVERED_CONN_CACHE.clear()
    try:
        with patch("idr_core.credential_discovery.discover_all_connections", return_value=fake_conns):
            resp_ok = client.get("/api/setup/discovered-connections")
        assert resp_ok.status_code == 200
        conns = resp_ok.json()["connections"]
        assert len(conns) == 1
        body_text = json.dumps(conns)
        for secret in (
            "SUPER_SECRET_PASSWORD",
            "SECRET_TOKEN_123",
            "BEGIN PRIVATE KEY",
            "KEY_PASS",
            "CLIENT_SECRET_XYZ",
        ):
            assert secret not in body_text
        disc_id = conns[0]["discovery_id"]
        assert disc_id.startswith("disc_")
        assert conns[0]["params"]["account"] == "acme"

        # Unknown discovery_id rejected
        bad_conn = client.post(
            "/api/setup/connect",
            json={"platform": "snowflake", "params": {}, "discovery_id": "disc_unknown"},
        )
        assert bad_conn.status_code == 400
        assert "discovery_id" in bad_conn.json()["detail"]

        # Platform mismatch rejected
        mismatch_conn = client.post(
            "/api/setup/connect",
            json={"platform": "duckdb", "params": {}, "discovery_id": disc_id},
        )
        assert mismatch_conn.status_code == 400
        assert "platform" in mismatch_conn.json()["detail"].lower()
    finally:
        app.dependency_overrides.clear()
        setup_router._DISCOVERED_CONN_CACHE.clear()


# --- P0 #2: Remote /mcp Auth, Per-User Scoping & Override Defaults ---


@pytest.mark.unit
def test_remote_mcp_disabled_by_default_and_middleware_enforces_auth(monkeypatch, duckdb_adapter):
    monkeypatch.delenv("IDR_ENABLE_REMOTE_MCP", raising=False)
    assert mcp_auth.is_remote_mcp_enabled() is False
    # Current app instance should not mount /mcp when opt-in env is unset
    assert all(getattr(route, "path", None) != "/mcp" for route in app.routes)

    # Middleware returns 503 when auth is unconfigured
    called = []

    async def dummy_app(scope, receive, send):
        called.append(mcp_auth.CURRENT_MCP_USER_KEY.get())
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    mw = mcp_auth.MCPAuthMiddleware(dummy_app)
    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", False)
    monkeypatch.delenv("IDR_ALLOW_INSECURE_DEV_AUTH", raising=False)
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)

    sent = []

    async def capture_send(msg):
        sent.append(msg)

    scope = {"type": "http", "method": "POST", "path": "/mcp", "headers": []}
    asyncio.run(mw(scope, lambda: None, capture_send))
    assert sent[0]["status"] == 503
    assert called == []

    # Per-user scoping: authenticated user B cannot access user A's adapter
    manager = deps.get_manager()
    manager.set_adapter_for_user("user-a", duckdb_adapter, {"platform": "duckdb"})
    try:
        tok = mcp_auth.CURRENT_MCP_USER_KEY.set("user-b")
        try:
            with pytest.raises(RuntimeError, match="authenticated MCP user"):
                mcp_auth.get_scoped_mcp_adapter()
        finally:
            mcp_auth.CURRENT_MCP_USER_KEY.reset(tok)

        tok_a = mcp_auth.CURRENT_MCP_USER_KEY.set("user-a")
        try:
            assert mcp_auth.get_scoped_mcp_adapter() is duckdb_adapter
        finally:
            mcp_auth.CURRENT_MCP_USER_KEY.reset(tok_a)
    finally:
        manager.disconnect_user("user-a")


@pytest.mark.unit
def test_manage_identity_override_defaults_to_dry_run_and_requires_token(duckdb_adapter, monkeypatch):
    ConnectionManager.instance().set_adapter(duckdb_adapter, {"platform": "duckdb"})
    monkeypatch.delenv("IDR_MCP_REQUIRE_CONFIRMATION", raising=False)

    # Default call MUST be dry_run=True and never mutate table
    res = mcp_server.manage_identity_override(
        action="add",
        override_type="FORCE_LINK",
        entity_key_a="crm:1",
        entity_key_b="crm:2",
    )
    assert res["status"] == "DRY_RUN"
    assert res["confirmation_token"].startswith("idr_conf_")
    assert duckdb_adapter.query_one("SELECT COUNT(*) FROM idr_meta.identity_override") == 0

    # dry_run=False without token MUST be rejected even without env var
    blocked = mcp_server.manage_identity_override(
        action="add",
        override_type="FORCE_LINK",
        entity_key_a="crm:1",
        entity_key_b="crm:2",
        dry_run=False,
    )
    assert blocked["status"] == "CONFIRMATION_REQUIRED"


# --- P0 #3: Safe Docker & Startup Defaults ---


@pytest.mark.unit
def test_docker_compose_and_startup_security_guards(monkeypatch):
    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:${IDR_API_PORT:-8000}:8000" in compose
    assert "127.0.0.1:${IDR_UI_PORT:-3000}:80" in compose
    assert "IDR_ALLOW_INSECURE_DEV_AUTH:-false" in compose
    assert "VITE_ALLOW_INSECURE_DEV_AUTH:-false" in compose
    assert "IDR_ENABLE_REMOTE_MCP:-false" in compose

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.delenv("IDR_ALLOW_PUBLIC_DEV_AUTH", raising=False)

    # Loopback allowed
    mcp_auth.validate_startup_security("127.0.0.1")
    # Non-loopback rejected
    with pytest.raises(RuntimeError, match="Refusing to bind"):
        mcp_auth.validate_startup_security("0.0.0.0")
    # Explicit override permitted
    monkeypatch.setenv("IDR_ALLOW_PUBLIC_DEV_AUTH", "true")
    mcp_auth.validate_startup_security("0.0.0.0")


# --- P0 #4: Mandatory Remote PII Masking, SSRF Guard & Canary Leak Test ---


@pytest.mark.unit
def test_remote_pii_masking_non_optional_ssrf_and_canary_leak():
    # Even explicit mask_pii=False is overridden to True on remote endpoints
    assert LLMConfig(provider="openai", model="gpt-4o-mini", mask_pii=False).effective_mask_pii is True
    assert (
        LLMConfig(
            provider="openai_compatible",
            model="custom",
            base_url="https://llm.example.com/v1",
            mask_pii=False,
        ).effective_mask_pii
        is True
    )
    # Local Ollama still allows opt-out
    assert LLMConfig(provider="ollama", model="llama3.2", mask_pii=False).effective_mask_pii is False

    # SSRF validation blocks metadata & non-http schemes
    assert validate_llm_base_url("openai_compatible", "http://169.254.169.254/latest/meta-data/") is not None
    assert validate_llm_base_url("openai_compatible", "http://metadata.google.internal/computeMetadata/v1") is not None
    assert validate_llm_base_url("openai_compatible", "file:///etc/passwd") is not None
    assert validate_llm_base_url("openai_compatible", "https://api.example.com/v1") is None

    # API rejects mask_pii=false on remote endpoint and metadata SSRF URL
    app.dependency_overrides[deps.get_current_user] = lambda: {"sub": "admin-1", "roles": ["admin"]}
    try:
        client = TestClient(app)
        r_mask = client.post(
            "/api/ai/config",
            json={"provider": "openai", "model": "gpt-4o-mini", "mask_pii": False},
        )
        assert r_mask.status_code == 400
        assert "masking" in r_mask.json()["detail"].lower()

        r_ssrf = client.post(
            "/api/ai/config",
            json={
                "provider": "openai_compatible",
                "model": "test",
                "base_url": "http://169.254.169.254/latest/meta-data/",
            },
        )
        assert r_ssrf.status_code == 400
    finally:
        app.dependency_overrides.clear()
        ai_router._DEFAULT_LLM_STORE.set("admin-1", LLMConfig(provider="disabled"))

    # Canary leak test: sensitive PII values must never survive preview_prompt() for remote LLM
    canaries = {
        "email": "canary.victim@secret-corp.test",
        "phone": "415-555-0199",
        "ssn": "123-45-6789",
    }
    remote_client = LLMClient(LLMConfig(provider="openai", model="gpt-4o-mini", mask_pii=False))
    preview = remote_client.preview_prompt(
        [{"role": "user", "content": f"Contact {canaries['email']} phone {canaries['phone']} ssn {canaries['ssn']}"}]
    )
    for val in canaries.values():
        assert val not in preview["prompt_text"]


# --- P0 #5: Complete Fail-Closed RTBF Erasure & Webhook Fix ---


@pytest.mark.e2e
def test_rtbf_purges_all_derived_tables_fires_webhook_and_fails_closed(duckdb_adapter):
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("""
        CREATE TABLE raw.users (
            id VARCHAR,
            email VARCHAR,
            first_name VARCHAR,
            tier VARCHAR,
            pref_channel VARCHAR,
            pref_state VARCHAR,
            updated_at TIMESTAMP
        )
    """)
    duckdb_adapter.execute("""
        INSERT INTO raw.users VALUES
            ('u1', 'target@example.com', 'Alice', 'GOLD', 'email', 'OPT_IN', TIMESTAMP '2026-01-01 00:00:00'),
            ('u2', 'other@example.com', 'Bob', 'GOLD', 'email', 'OPT_IN', TIMESTAMP '2026-01-02 00:00:00')
    """)
    cfg = {
        "sources": [
            {
                "id": "users",
                "table": "raw.users",
                "entity_type": "PERSON",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "tier", "expr": "tier"},
                ],
            }
        ],
        "rules": [{"id": "r_email", "type": "EXACT", "match_keys": ["email"], "priority": 1}],
        "lenses": [{"id": "email_strict", "include_types": ["email"]}],
        "survivorship": [
            {"attribute": "first_name", "strategy": "RECENCY", "recency_field": "updated_at"},
            {"attribute": "tier", "strategy": "RECENCY", "recency_field": "updated_at"},
        ],
        "grouped_outputs": [
            {
                "id": "prefs",
                "dimensions": ["pref_channel"],
                "fields": ["pref_state"],
                "strategy": "RECENCY",
                "sources": [
                    {
                        "source_id": "users",
                        "dimensions": {"pref_channel": "pref_channel"},
                        "fields": {"pref_state": "pref_state"},
                        "recency_field": "updated_at",
                    }
                ],
            }
        ],
        "golden_profile_options": {
            "emit_provenance": True,
            "emit_quality": True,
            "lenses": ["email_strict"],
        },
    }
    for stmt in config_to_sql(cfg, dialect="duckdb", batched=True):
        duckdb_adapter.execute(stmt)

    # Persist valid grouped_outputs extension for dynamic discovery
    duckdb_adapter.execute(
        "DELETE FROM idr_meta.config_extension WHERE extension_key = 'grouped_outputs'"
    )
    ext_json = json.dumps(cfg["grouped_outputs"]).replace("'", "''")
    duckdb_adapter.execute(
        f"INSERT INTO idr_meta.config_extension (extension_key, value_json) "
        f"VALUES ('grouped_outputs', '{ext_json}')"
    )

    res = IDRRunner(duckdb_adapter).run(
        RunConfig(run_mode="FULL", emit_profile_provenance=True, emit_profile_quality=True)
    )
    assert res.status == "SUCCESS"

    create_segment(duckdb_adapter, segment_id="gold_users", name="Gold Users", filter_sql="tier = 'GOLD'")
    materialize_segment(duckdb_adapter, "gold_users")

    target_rid = duckdb_adapter.query_one(
        "SELECT resolved_id FROM idr_out.identity_resolved_membership_current WHERE entity_key = 'users:u1'"
    )
    duckdb_adapter.execute(f"""
        INSERT INTO idr_out.evaluation_sample
            (sample_id, stratum, resolved_id_a, resolved_id_b, entity_key_a, entity_key_b, identifier_type)
        VALUES ('s1', 'TEST', '{target_rid}', '{target_rid}', 'users:u1', 'users:u1', 'email')
    """)

    pm = PrivacyManager(duckdb_adapter)
    with patch("idr_core.webhooks.emit_webhook_event") as mock_hook:
        forget_res = pm.forget(identifier_value="target@example.com", reason="GDPR Art 17")

    assert forget_res["status"] == "COMPLETED"
    assert forget_res["errors"] == []
    mock_hook.assert_called_once()
    assert mock_hook.call_args[0][0] == "privacy.erasure_completed"

    for table in (
        "idr_out.golden_profiles",
        "idr_out.golden_profile_provenance",
        "idr_out.golden_profile_quality",
        "idr_out.identity_lens_membership_current",
        "idr_out.identity_lens_clusters_current",
        "idr_out.golden_profiles_email_strict",
        "idr_out.grouped_prefs",
        "idr_out.segment_gold_users",
        "idr_out.evaluation_sample",
    ):
        assert duckdb_adapter.table_exists(table), f"Expected {table} to exist"
        rem = duckdb_adapter.query_one(f"SELECT COUNT(*) FROM {table}")
        if table == "idr_out.evaluation_sample":
            assert rem == 0, f"Expected target purged from {table}, got {rem}"
        elif table == "idr_out.golden_profile_provenance":
            target_rem = duckdb_adapter.query_one(
                f"SELECT COUNT(*) FROM {table} WHERE resolved_id = '{target_rid}'"
            )
            assert target_rem == 0, f"Expected target purged from {table}, got {target_rem}"
            assert rem == 2, f"Expected 2 surviving provenance rows for u2, got {rem}"
        else:
            assert rem == 1, f"Expected 1 surviving row in {table}, got {rem}"

    # Fail-closed check: DELETE error marks status=FAILED and suppresses webhook
    orig_execute = duckdb_adapter.execute

    def failing_execute(sql: str):
        if "DELETE FROM idr_out.golden_profiles" in sql:
            raise RuntimeError("simulated warehouse permission error")
        return orig_execute(sql)

    with patch.object(duckdb_adapter, "execute", side_effect=failing_execute), patch(
        "idr_core.webhooks.emit_webhook_event"
    ) as mock_hook_fail:
        fail_res = pm.forget(identifier_value="other@example.com", reason="GDPR Art 17")

    assert fail_res["status"] == "FAILED"
    assert any("golden_profiles" in e for e in fail_res["errors"])
    mock_hook_fail.assert_not_called()
    audit_status = duckdb_adapter.query_one(
        f"SELECT status FROM idr_meta.privacy_audit_log WHERE request_id = '{fail_res['request_id']}'"
    )
    assert audit_status == "FAILED"


# --- Medium Security & CI Hardening ---


@pytest.mark.unit
def test_pyjwt_rs256_jwk_verification(monkeypatch):
    import time

    import jwt as pyjwt
    from cryptography.hazmat.primitives.asymmetric import rsa
    from fastapi import HTTPException
    from jwt.algorithms import RSAAlgorithm

    priv_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_priv_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub_jwk = json.loads(RSAAlgorithm.to_jwk(priv_key.public_key()))
    pub_jwk["kid"] = "k-test-1"

    async def fake_fetch_jwks(force=False):
        return {"k-test-1": pub_jwk}

    monkeypatch.setattr(deps, "OIDC_ISSUER", "https://issuer.test")
    monkeypatch.setattr(deps, "OIDC_AUDIENCE", "idr-api")
    monkeypatch.setattr(deps, "_fetch_jwks", fake_fetch_jwks)

    now = int(time.time())
    valid_token = pyjwt.encode(
        {"sub": "alice", "iss": "https://issuer.test", "aud": "idr-api", "exp": now + 300, "roles": ["admin"]},
        priv_key,
        algorithm="RS256",
        headers={"kid": "k-test-1"},
    )
    user = asyncio.run(deps.get_current_user(token=valid_token))
    assert user["sub"] == "alice"

    bad_sig_token = pyjwt.encode(
        {"sub": "alice", "iss": "https://issuer.test", "aud": "idr-api", "exp": now + 300},
        other_priv_key,
        algorithm="RS256",
        headers={"kid": "k-test-1"},
    )
    with pytest.raises(HTTPException) as exc:
        asyncio.run(deps.get_current_user(token=bad_sig_token))
    assert exc.value.status_code == 401

    wrong_aud_token = pyjwt.encode(
        {"sub": "alice", "iss": "https://issuer.test", "aud": "other-app", "exp": now + 300},
        priv_key,
        algorithm="RS256",
        headers={"kid": "k-test-1"},
    )
    with pytest.raises(HTTPException) as exc:
        asyncio.run(deps.get_current_user(token=wrong_aud_token))
    assert exc.value.status_code == 401

    expired_token = pyjwt.encode(
        {"sub": "alice", "iss": "https://issuer.test", "aud": "idr-api", "exp": now - 10},
        priv_key,
        algorithm="RS256",
        headers={"kid": "k-test-1"},
    )
    with pytest.raises(HTTPException) as exc:
        asyncio.run(deps.get_current_user(token=expired_token))
    assert exc.value.status_code == 401


@pytest.mark.unit
def test_databricks_trusted_proxy_allowlist(monkeypatch):
    from types import SimpleNamespace

    from fastapi import HTTPException

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setenv("DATABRICKS_APP_NAME", "sql-idr-app")
    monkeypatch.setenv("IDR_TRUSTED_PROXIES", "10.0.0.0/8,127.0.0.1")

    trusted_req = SimpleNamespace(
        client=SimpleNamespace(host="10.1.2.3"),
        headers={"x-forwarded-email": "alice@corp.test"},
    )
    user = asyncio.run(deps.get_current_user(token=None, request=trusted_req))
    assert user["email"] == "alice@corp.test"

    untrusted_req = SimpleNamespace(
        client=SimpleNamespace(host="203.0.113.5"),
        headers={"x-forwarded-email": "spoofed@corp.test"},
    )
    with pytest.raises(HTTPException) as exc:
        asyncio.run(deps.get_current_user(token=None, request=untrusted_req))
    assert exc.value.status_code == 403


@pytest.mark.unit
def test_security_headers_present_on_api_responses():
    client = TestClient(app)
    resp = client.get("/api/health")
    assert resp.status_code == 200
    assert resp.headers.get("x-content-type-options") == "nosniff"
    assert resp.headers.get("x-frame-options") == "DENY"
    assert resp.headers.get("referrer-policy") == "strict-origin-when-cross-origin"
    assert "camera=()" in (resp.headers.get("permissions-policy") or "")


@pytest.mark.unit
def test_in_memory_rate_limiter_enforces_limit_and_exempts_health():
    async def ok_app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    mw = mcp_auth.InMemoryRateLimitMiddleware(ok_app, limit_per_minute=2)

    def _call(path: str, ip: str = "192.0.2.10") -> tuple[int, dict[bytes, bytes]]:
        msgs = []

        async def cap(msg):
            msgs.append(msg)

        scope = {"type": "http", "method": "GET", "path": path, "client": (ip, 12345), "headers": []}
        asyncio.run(mw(scope, lambda: None, cap))
        hdrs = dict(msgs[0].get("headers") or [])
        return msgs[0]["status"], hdrs

    assert _call("/api/metrics/summary")[0] == 200
    assert _call("/api/metrics/summary")[0] == 200
    status3, hdrs3 = _call("/api/metrics/summary")
    assert status3 == 429
    assert b"retry-after" in {k.lower() for k in hdrs3}

    # Health endpoint is always exempt
    assert _call("/api/health")[0] == 200
    assert _call("/api/health")[0] == 200
    assert _call("/api/health")[0] == 200


@pytest.mark.unit
def test_idr_context_http_mcp_wraps_auth_and_checks_bind(monkeypatch):
    from idr_context.cli import _build_authenticated_http_mcp_app

    class _FakeMCP:
        def streamable_http_app(self):
            async def dummy(scope, receive, send):
                return None

            return dummy

    wrapped = _build_authenticated_http_mcp_app(_FakeMCP(), "127.0.0.1")
    assert isinstance(wrapped, mcp_auth.MCPAuthMiddleware)

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.delenv("IDR_ALLOW_PUBLIC_DEV_AUTH", raising=False)
    with pytest.raises(RuntimeError, match="Refusing to bind"):
        _build_authenticated_http_mcp_app(_FakeMCP(), "0.0.0.0")


# --- Follow-Up Security Review Gaps ---


@pytest.mark.unit
def test_ollama_models_ssrf_and_dns_link_local_blocked(monkeypatch):
    app.dependency_overrides[deps.get_current_user] = lambda: {"sub": "user-1", "roles": ["viewer"]}
    try:
        client = TestClient(app)
        resp_meta = client.get(
            "/api/ai/ollama/models",
            params={"base_url": "http://169.254.169.254/latest/meta-data/"},
        )
        assert resp_meta.status_code == 400
        assert "metadata" in resp_meta.json()["detail"].lower()

        def fake_getaddrinfo(_host, _port):
            return [(2, 1, 6, "", ("169.254.169.254", 0))]

        with patch("idr_core.llm.socket.getaddrinfo", side_effect=fake_getaddrinfo):
            assert validate_llm_base_url("ollama", "http://evil.example.test:11434") is not None
            resp_dns = client.get(
                "/api/ai/ollama/models",
                params={"base_url": "http://evil.example.test:11434"},
            )
            assert resp_dns.status_code == 400
            assert "link-local" in resp_dns.json()["detail"].lower()
    finally:
        app.dependency_overrides.clear()


@pytest.mark.unit
def test_discovery_allow_list_and_per_user_binding():
    fake_conns = [
        {
            "id": "dbx_1",
            "source": "env",
            "platform": "databricks",
            "name": "DBX",
            "description": "Databricks",
            "params": {
                "server_hostname": "dbc.example.com",
                "http_path": "/sql/1.0/warehouses/abc",
                "catalog": "main",
                "custom_api_secret": "SHOULD_NEVER_LEAK",
            },
        }
    ]
    current = {"sub": "admin-1", "roles": ["admin"]}
    app.dependency_overrides[deps.get_current_user] = lambda: current
    setup_router._DISCOVERED_CONN_CACHE.clear()
    try:
        client = TestClient(app)
        with patch("idr_core.credential_discovery.discover_all_connections", return_value=fake_conns):
            r = client.get("/api/setup/discovered-connections")
        assert r.status_code == 200
        assert "SHOULD_NEVER_LEAK" not in r.text
        conn = r.json()["connections"][0]
        assert conn["params"]["server_hostname"] == "dbc.example.com"
        assert "custom_api_secret" not in conn["params"]
        disc_id = conn["discovery_id"]

        # Another user cannot redeem admin-1's discovery_id
        current = {"sub": "admin-2", "roles": ["admin"]}
        r_cross = client.post(
            "/api/setup/connect",
            json={"platform": "databricks", "params": {}, "discovery_id": disc_id},
        )
        assert r_cross.status_code == 403
    finally:
        app.dependency_overrides.clear()
        setup_router._DISCOVERED_CONN_CACHE.clear()


@pytest.mark.unit
def test_all_compose_files_default_to_loopback_ports():
    prod = (REPO_ROOT / "docker-compose.prod.yml").read_text(encoding="utf-8")
    assert "${IDR_BIND_HOST:-127.0.0.1}:${IDR_API_PORT:-8000}:8000" in prod
    assert "${IDR_BIND_HOST:-127.0.0.1}:${IDR_UI_PORT:-3000}:80" in prod
    assert "IDR_ENABLE_REMOTE_MCP:-false" in prod

    ent = (REPO_ROOT / "docker-compose.enterprise.yml").read_text(encoding="utf-8")
    for port_map in ("8000:8000", "3000:80", "8080:8080", "6379:6379", "9090:9090", "3001:3000"):
        assert f"${{IDR_BIND_HOST:-127.0.0.1}}:{port_map}" in ent
    assert "KEYCLOAK_ADMIN_PASSWORD: ${KEYCLOAK_ADMIN_PASSWORD:-admin}" in ent
    assert "GF_SECURITY_ADMIN_PASSWORD=${GF_SECURITY_ADMIN_PASSWORD:-admin}" in ent


@pytest.mark.integration
def test_real_fastmcp_http_propagates_user_context(duckdb_adapter, monkeypatch):
    pytest.importorskip("mcp.server.fastmcp")
    from contextlib import asynccontextmanager

    from fastapi import FastAPI

    http_app = mcp_server.get_mcp_http_app()
    assert http_app is not None
    assert hasattr(mcp_server.mcp, "session_manager")

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        async with mcp_server.mcp.session_manager.run():
            yield

    test_app = FastAPI(lifespan=lifespan)
    test_app.mount("/mcp", mcp_auth.MCPAuthMiddleware(http_app))

    # Map bearer tokens to distinct users via get_current_user mock
    async def fake_auth(token=None, request=None):
        if token == "tok-a":
            return {"sub": "mcp-user-a", "roles": ["admin"]}
        if token == "tok-b":
            return {"sub": "mcp-user-b", "roles": ["admin"]}
        from fastapi import HTTPException

        raise HTTPException(status_code=401, detail="Unauthorized")

    monkeypatch.setattr(deps, "get_current_user", fake_auth)
    ConnectionManager.instance().disconnect()
    manager = deps.get_manager()
    manager.set_adapter_for_user("mcp-user-a", duckdb_adapter, {"platform": "duckdb"})
    # Clear global ConnectionManager pointer so only per-user scoped lookup can succeed
    ConnectionManager.instance()._adapter = None

    headers_base = {"accept": "application/json, text/event-stream"}
    init_body = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "pytest", "version": "1.0"},
        },
    }
    call_body = {
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {"name": "get_system_status", "arguments": {}},
    }

    try:
        with TestClient(test_app, base_url="http://127.0.0.1:8000") as client:
            # 1. Unauthenticated request rejected with 401
            r_unauth = client.post("/mcp/mcp", json=init_body, headers=headers_base)
            assert r_unauth.status_code == 401

            # 2. user-a sees its connected DuckDB adapter inside real FastMCP tool execution
            hdr_a = {**headers_base, "authorization": "Bearer tok-a"}
            r_init_a = client.post("/mcp/mcp", json=init_body, headers=hdr_a)
            assert r_init_a.status_code == 200, r_init_a.text
            sid_a = r_init_a.headers.get("mcp-session-id")
            if sid_a:
                hdr_a["mcp-session-id"] = sid_a
            r_call_a = client.post("/mcp/mcp", json=call_body, headers=hdr_a)
            assert r_call_a.status_code == 200, r_call_a.text
            assert "DISCONNECTED" not in r_call_a.text

            # 3. user-b has no adapter connected -> must NOT see user-a's adapter
            hdr_b = {**headers_base, "authorization": "Bearer tok-b"}
            r_init_b = client.post("/mcp/mcp", json=init_body, headers=hdr_b)
            assert r_init_b.status_code == 200, r_init_b.text
            sid_b = r_init_b.headers.get("mcp-session-id")
            if sid_b:
                hdr_b["mcp-session-id"] = sid_b
            r_call_b = client.post("/mcp/mcp", json=call_body, headers=hdr_b)
            assert r_call_b.status_code == 200, r_call_b.text
            assert '"lifecycle_state":"DISCONNECTED"' in r_call_b.text
            assert '"is_configured":false' in r_call_b.text
    finally:
        manager.disconnect_user("mcp-user-a")


@pytest.mark.unit
def test_pyjwt_rejects_token_missing_aud_claim():
    import time

    import jwt as pyjwt
    from cryptography.hazmat.primitives.asymmetric import rsa
    from jwt.algorithms import RSAAlgorithm

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
    jwk["kid"] = "test-kid-no-aud"

    now = int(time.time())
    token = pyjwt.encode(
        {
            "sub": "user-123",
            "iss": "http://localhost:8080/realms/idr-realm",
            "iat": now,
            "exp": now + 300,
        },
        private_key,
        algorithm="RS256",
        headers={"kid": jwk["kid"]},
    )

    with pytest.raises(deps.JWTError):
        deps.jwt.decode(
            token,
            jwk,
            algorithms=["RS256"],
            audience="account",
            issuer="http://localhost:8080/realms/idr-realm",
            options={"verify_at_hash": False},
        )


@pytest.mark.unit
def test_keycloak_realm_emits_account_audience_claim():
    realm = json.loads((REPO_ROOT / "deployment/keycloak/idr-realm.json").read_text())
    clients = realm.get("clients", [])
    idr_web = next((c for c in clients if c.get("clientId") == "idr-web"), None)
    assert idr_web is not None, "idr-web client missing from Keycloak realm"

    mappers = idr_web.get("protocolMappers", [])
    aud_mappers = [
        m
        for m in mappers
        if m.get("protocolMapper") == "oidc-audience-mapper"
        and (m.get("config") or {}).get("included.custom.audience") == "account"
        and (m.get("config") or {}).get("access.token.claim") == "true"
    ]
    assert aud_mappers, (
        "idr-web client must configure oidc-audience-mapper with "
        "included.custom.audience=account and access.token.claim=true"
    )



