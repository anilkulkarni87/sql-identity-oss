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
