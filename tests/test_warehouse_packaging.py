"""Packaging, Databricks DAB/App, Agent Bricks MCP, and Snowflake Native App contract tests."""

from __future__ import annotations

import asyncio
import os
import re
import sys
import types
from pathlib import Path

import pytest
import yaml
from fastapi import HTTPException
from starlette.requests import Request

from idr_api import dependencies as deps
from idr_api import mcp_auth

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_yaml(rel_path: str) -> dict:
    return yaml.safe_load((REPO_ROOT / rel_path).read_text(encoding="utf-8"))


def _make_request(headers: dict[str, str], client_host: str = "10.0.0.10") -> Request:
    raw_headers = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in headers.items()]
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/api/health",
        "headers": raw_headers,
        "client": (client_host, 12345),
    }
    return Request(scope)


# =============================================================================
# Databricks DAB, App Completion Contract, Serverless Job & Agent Bricks MCP
# =============================================================================


@pytest.mark.unit
def test_databricks_dab_and_app_completion_contract():
    """Verify root databricks.yml avoids code duplication and satisfies App Completion Contract."""
    dab = _load_yaml("databricks.yml")
    assert dab["bundle"]["name"] == "sql-identity-resolution"
    assert "deployment/databricks/resources/*.yml" in dab["include"]

    sync_includes = set(dab["sync"]["include"])
    for pkg in ("idr_core/**", "idr_api/**", "idr_mcp/**", "app.yaml", "requirements.txt"):
        assert pkg in sync_includes

    app_name_var = dab["variables"]["app_name"]
    default_name = app_name_var["default"]
    assert "${workspace.current_user.domain_friendly_name}" in default_name
    for forbidden in ("short_name", ".id}", "userName", "${bundle.target}"):
        assert forbidden not in default_name

    prod_name = dab["targets"]["prod"]["variables"]["app_name"]
    assert re.fullmatch(r"[a-z0-9-]+", prod_name)
    assert len(prod_name) <= 30

    app_yml = _load_yaml("deployment/databricks/resources/idr_app.app.yml")
    app_def = app_yml["resources"]["apps"]["sql_idr_app"]
    assert app_def["name"] == "${var.app_name}"
    assert (REPO_ROOT / "deployment/databricks/resources" / app_def["source_code_path"]).resolve() == REPO_ROOT
    wh_binding = next(r for r in app_def["resources"] if r["name"] == "sql-warehouse")
    assert wh_binding["sql_warehouse"]["id"] == "${var.warehouse_id}"
    assert wh_binding["sql_warehouse"]["permission"] == "CAN_USE"


@pytest.mark.unit
def test_databricks_job_is_serverless_only():
    """Verify the DAB Lakeflow job uses pure serverless compute (no classic clusters)."""
    job_yml = _load_yaml("deployment/databricks/resources/idr_pipeline.job.yml")
    job = job_yml["resources"]["jobs"]["idr_pipeline"]
    assert job["performance_target"] == "STANDARD"
    assert job["environments"]
    assert job["environments"][0]["spec"]["environment_version"] == "4"

    raw_text = (REPO_ROOT / "deployment/databricks/resources/idr_pipeline.job.yml").read_text(encoding="utf-8")
    for forbidden_key in (
        "new_cluster",
        "job_clusters",
        "job_cluster_key",
        "existing_cluster_id",
        "instance_pool_id",
        "node_type_id",
        "num_workers",
        "spark_version",
    ):
        assert forbidden_key not in raw_text

    task = job["tasks"][0]
    assert task["environment_key"] == job["environments"][0]["environment_key"]
    py_file = (REPO_ROOT / "deployment/databricks/resources" / task["spark_python_task"]["python_file"]).resolve()
    assert py_file.is_file()


@pytest.mark.unit
def test_databricks_app_yaml_and_requirements_support_mcp():
    """Verify app.yaml enables /mcp and requirements.txt includes mcp + PyJWT + databricks-sdk."""
    app_cfg = _load_yaml("app.yaml")
    env_map = {item["name"]: item for item in app_cfg["env"]}
    assert env_map["DATABRICKS_WAREHOUSE_ID"]["valueFrom"] == "sql-warehouse"
    assert env_map["IDR_ENABLE_REMOTE_MCP"]["value"] == "true"
    assert env_map["IDR_PII_ACCESS"]["value"] == "masked"
    assert "IDR_TRUSTED_PROXIES" in env_map

    reqs = (REPO_ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
    for pkg in ("fastapi", "uvicorn", "pydantic", "pyyaml", "pyjwt", "databricks-sdk", "databricks-sql-connector", "mcp"):
        assert pkg in reqs

    deploy_sh = (REPO_ROOT / "scripts/deploy_databricks_app.sh").read_text(encoding="utf-8")
    assert "idr_mcp/" in deploy_sh


@pytest.mark.unit
def test_mcp_http_app_mounts_at_root_path_for_agent_bricks():
    """FastMCP streamable_http_app must serve '/' internally so app.mount('/mcp', ...) serves '/mcp'."""
    from idr_mcp.server import get_mcp_http_app

    http_app = get_mcp_http_app()
    if http_app is None:
        pytest.skip("mcp package not installed")
    paths = [getattr(r, "path", None) for r in getattr(http_app, "routes", [])]
    assert "/" in paths
    assert "/mcp" not in paths


@pytest.mark.unit
def test_managed_runtime_adapter_fallback_preserves_non_managed_isolation(monkeypatch, duckdb_adapter):
    """Managed runtimes share DEFAULT_SCOPE only; normal mode never falls back across users."""
    manager = deps.get_manager()
    manager.set_adapter_for_user(deps.DEFAULT_SCOPE, duckdb_adapter, {"platform": "duckdb"})
    try:
        # Non-managed runtime: user-b must NOT receive DEFAULT_SCOPE
        monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
        monkeypatch.delenv("SNOWFLAKE_HOST", raising=False)
        tok = mcp_auth.CURRENT_MCP_USER_KEY.set("user-b")
        try:
            with pytest.raises(RuntimeError, match="authenticated MCP user"):
                mcp_auth.get_scoped_mcp_adapter()
        finally:
            mcp_auth.CURRENT_MCP_USER_KEY.reset(tok)

        with pytest.raises(HTTPException) as exc_info:
            deps.get_adapter(current_user={"sub": "user-b", "email": "b@acme.io"})
        assert exc_info.value.status_code == 400

        # Databricks Apps runtime: user-b shares the app-level Service Principal adapter
        monkeypatch.setenv("DATABRICKS_APP_NAME", "sql-idr")
        tok = mcp_auth.CURRENT_MCP_USER_KEY.set("user-b")
        try:
            assert mcp_auth.get_scoped_mcp_adapter() is duckdb_adapter
        finally:
            mcp_auth.CURRENT_MCP_USER_KEY.reset(tok)

        assert deps.get_adapter(current_user={"sub": "user-b", "email": "b@acme.io"}) is duckdb_adapter
    finally:
        manager.disconnect_user(deps.DEFAULT_SCOPE)


# =============================================================================
# Snowflake Native App, SPCS OAuth Auto-Connect & SSO
# =============================================================================


@pytest.mark.unit
def test_snowflake_spcs_sso_and_proxy_guard(monkeypatch, tmp_path):
    """SPCS trusts Sf-Context-Current-User when token file exists and proxy IP is allowed."""
    token_file = tmp_path / "token"
    token_file.write_text("spcs-oauth-tok", encoding="utf-8")

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.setenv("SNOWFLAKE_HOST", "org-acct.snowflakecomputing.com")

    real_is_spcs = deps.is_snowflake_spcs_runtime
    monkeypatch.setattr(
        deps,
        "is_snowflake_spcs_runtime",
        lambda token_path="/snowflake/session/token": real_is_spcs(str(token_file)),
    )

    monkeypatch.setenv("IDR_TRUSTED_PROXIES", "10.0.0.0/8")
    req_ok = _make_request({"Sf-Context-Current-User": "ALICE_ANALYST"}, client_host="10.0.1.5")
    user = asyncio.run(deps.get_current_user(token=None, request=req_ok))
    assert user["sub"] == "ALICE_ANALYST"
    assert user["email"] == "ALICE_ANALYST"

    req_bad = _make_request({"Sf-Context-Current-User": "EVIL"}, client_host="203.0.113.9")
    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(deps.get_current_user(token=None, request=req_bad))
    assert exc_info.value.status_code == 403

    # Startup security allows SPCS non-loopback bind
    monkeypatch.delenv("IDR_ALLOW_PUBLIC_DEV_AUTH", raising=False)
    monkeypatch.setenv("IDR_ALLOW_INSECURE_DEV_AUTH", "false")
    mcp_auth.validate_startup_security("0.0.0.0")


@pytest.mark.unit
def test_snowflake_spcs_auto_connect(monkeypatch, tmp_path):
    """_auto_connect_on_startup connects with SPCS OAuth token when SPCS runtime is detected."""
    import idr_api.main as api_main

    token_file = tmp_path / "token"
    token_file.write_text("  spcs-secret-token\n", encoding="utf-8")

    monkeypatch.delenv("IDR_DATABASE", raising=False)
    monkeypatch.delenv("IDR_DB_PATH", raising=False)
    monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID", raising=False)
    monkeypatch.setenv("SNOWFLAKE_HOST", "org-acct.snowflakecomputing.com")
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "org-acct")
    monkeypatch.setenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "IDR_DB")
    monkeypatch.setenv("SNOWFLAKE_SCHEMA", "IDR_OUT")

    monkeypatch.setattr(deps, "is_snowflake_spcs_runtime", lambda token_path="/snowflake/session/token": True)

    real_open = open

    def fake_open(path, *args, **kwargs):
        if str(path) == "/snowflake/session/token":
            return real_open(token_file, *args, **kwargs)
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr("builtins.open", fake_open)

    captured: dict = {}

    class DummyConn:
        def close(self):
            pass

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return DummyConn()

    fake_connector = types.ModuleType("snowflake.connector")
    fake_connector.connect = fake_connect
    fake_sf = types.ModuleType("snowflake")
    fake_sf.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_sf)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)

    manager = deps.get_manager()
    try:
        api_main._auto_connect_on_startup()
        assert captured["authenticator"] == "oauth"
        assert captured["token"] == "spcs-secret-token"
        assert captured["host"] == "org-acct.snowflakecomputing.com"
        assert captured["warehouse"] == "COMPUTE_WH"
        assert captured["database"] == "IDR_DB"
        adapter = manager.get_adapter()
        assert adapter is not None
        assert adapter.dialect == "snowflake"
    finally:
        manager.disconnect_user(deps.DEFAULT_SCOPE)


@pytest.mark.unit
def test_snowflake_native_app_package_contracts():
    """Verify Snowflake Native App manifest, snowflake.yml, setup_script.sql, spcs_spec, and Dockerfile."""
    app_dir = REPO_ROOT / "deployment/snowflake/native_app"
    manifest = _load_yaml("deployment/snowflake/native_app/manifest.yml")
    assert manifest["manifest_version"] == 1
    assert (app_dir / manifest["artifacts"]["setup_script"]).is_file()
    assert (app_dir / manifest["artifacts"]["readme"]).is_file()

    ref_names = {next(iter(entry.keys())) for entry in manifest["references"]}
    assert ref_names == {"source_tables", "idr_warehouse"}
    for entry in manifest["references"]:
        meta = next(iter(entry.values()))
        assert meta["register_callback"] == "core.register_reference"

    snow_yml = _load_yaml("deployment/snowflake/native_app/snowflake.yml")
    assert snow_yml["definition_version"] == 2
    assert "sql_idr_pkg" in snow_yml["entities"]
    assert "sql_idr_app" in snow_yml["entities"]

    setup_sql = (app_dir / "setup_script.sql").read_text(encoding="utf-8")
    for token in (
        "APPLICATION ROLE IF NOT EXISTS idr_admin",
        "APPLICATION ROLE IF NOT EXISTS idr_viewer",
        "core.register_reference",
        "core.apply_config",
        "core.run_idr",
        "core.get_status",
        "core.forget_entity",
        "core.start_ui_service",
        "core.stop_ui_service",
        "SYSTEM$SET_REFERENCE",
        "SYSTEM$REMOVE_REFERENCE",
        "SYSTEM$REMOVE_ALL_REFERENCES",
    ):
        assert token in setup_sql

    spcs = _load_yaml("deployment/snowflake/native_app/spcs_spec.yaml")
    container = spcs["spec"]["containers"][0]
    assert container["readinessProbe"]["port"] == 8000
    assert container["readinessProbe"]["path"] == "/api/health"
    assert container["env"]["IDR_ENABLE_REMOTE_MCP"] == "true"
    assert container["env"]["IDR_PII_ACCESS"] == "masked"
    endpoint = spcs["spec"]["endpoints"][0]
    assert endpoint["port"] == 8000
    assert endpoint["public"] is True

    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY pyproject.toml README.md ./" in dockerfile


@pytest.mark.integration
def test_mcp_path_normalize_eliminates_307_and_keeps_legacy_compat():
    """POST /mcp returns 200 without 307 redirect, and legacy POST /mcp/mcp continues working."""
    import subprocess

    pytest.importorskip("mcp.server.fastmcp")
    # Fresh process avoids FastMCP StreamableHTTPSessionManager single-run-per-instance constraint
    code = """
import duckdb
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.testclient import TestClient
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_api import dependencies as deps, mcp_auth
from idr_mcp import server as mcp_server

http_app = mcp_server.get_mcp_http_app()
assert http_app is not None

@asynccontextmanager
async def lifespan(_app: FastAPI):
    async with mcp_server.mcp.session_manager.run():
        yield

test_app = FastAPI(lifespan=lifespan)
test_app.mount("/mcp", mcp_auth.MCPAuthMiddleware(http_app))
test_app.add_middleware(mcp_auth.MCPPathNormalizeMiddleware)

async def fake_auth(token=None, request=None):
    return {"sub": "mcp-norm-user", "roles": ["admin"]}

deps.get_current_user = fake_auth
conn = duckdb.connect(":memory:")
deps.get_manager().set_adapter_for_user("mcp-norm-user", DuckDBAdapter(conn), {"platform": "duckdb"})

headers = {"accept": "application/json, text/event-stream"}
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
with TestClient(test_app, base_url="http://127.0.0.1:8000", follow_redirects=False) as client:
    r_direct = client.post("/mcp", json=init_body, headers=headers)
    assert r_direct.status_code == 200, f"/mcp -> {r_direct.status_code}: {r_direct.text}"

    r_slash = client.post("/mcp/", json=init_body, headers=headers)
    assert r_slash.status_code == 200, f"/mcp/ -> {r_slash.status_code}: {r_slash.text}"

    r_legacy = client.post("/mcp/mcp", json=init_body, headers=headers)
    assert r_legacy.status_code == 200, f"/mcp/mcp -> {r_legacy.status_code}: {r_legacy.text}"
"""
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.unit
def test_configure_mcp_transport_security_for_managed_and_explicit_hosts(monkeypatch):
    """Verify FastMCP DNS rebinding host policy across local, explicit-host, and managed modes."""

    def _make_mcp_stub():
        ts = types.SimpleNamespace(
            enable_dns_rebinding_protection=True,
            allowed_hosts=["127.0.0.1:*", "localhost:*"],
        )
        return types.SimpleNamespace(settings=types.SimpleNamespace(transport_security=ts))

    # 1. Local non-managed mode keeps DNS rebinding protection enabled with localhost defaults
    monkeypatch.delenv("IDR_MCP_ALLOWED_HOSTS", raising=False)
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.delenv("SNOWFLAKE_HOST", raising=False)
    local_stub = _make_mcp_stub()
    mcp_auth.configure_mcp_transport_security(local_stub)
    assert local_stub.settings.transport_security.enable_dns_rebinding_protection is True
    assert local_stub.settings.transport_security.allowed_hosts == ["127.0.0.1:*", "localhost:*"]

    # 2. Explicit IDR_MCP_ALLOWED_HOSTS keeps protection enabled and appends host + host:*
    monkeypatch.setenv("IDR_MCP_ALLOWED_HOSTS", "my-app.aws.databricksapps.com, custom.example:8443")
    explicit_stub = _make_mcp_stub()
    mcp_auth.configure_mcp_transport_security(explicit_stub)
    assert explicit_stub.settings.transport_security.enable_dns_rebinding_protection is True
    allowed = explicit_stub.settings.transport_security.allowed_hosts
    assert "my-app.aws.databricksapps.com" in allowed
    assert "my-app.aws.databricksapps.com:*" in allowed
    assert "custom.example:8443" in allowed

    # 3. Managed runtime without explicit hosts disables localhost-only rejection
    monkeypatch.delenv("IDR_MCP_ALLOWED_HOSTS", raising=False)
    monkeypatch.setenv("DATABRICKS_APP_NAME", "sql-idr")
    managed_stub = _make_mcp_stub()
    mcp_auth.configure_mcp_transport_security(managed_stub)
    assert managed_stub.settings.transport_security.enable_dns_rebinding_protection is False


@pytest.mark.unit
def test_managed_app_rbac_option_b_allowlist(monkeypatch, tmp_path):
    """Option B: IDR_ENFORCE_RBAC=true restricts admin to IDR_ADMIN_USERS across REST and /mcp."""
    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ENFORCE_RBAC", False)
    monkeypatch.setenv("IDR_TRUSTED_PROXIES", "10.0.0.0/8")

    # 1. Databricks Apps: RBAC enabled -> allowlist gets admin, everyone else gets viewer
    monkeypatch.setenv("DATABRICKS_APP_NAME", "sql-idr")
    monkeypatch.delenv("SNOWFLAKE_HOST", raising=False)
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "true")
    monkeypatch.setenv("IDR_ADMIN_USERS", "Admin@Corp.com, steward@corp.com ")

    admin_user = asyncio.run(
        deps.get_current_user(
            token=None,
            request=_make_request({"x-forwarded-email": "admin@corp.com"}, client_host="10.0.0.5"),
        )
    )
    assert admin_user["roles"] == ["admin"]
    assert deps.require_write_access(current_user=admin_user) is admin_user

    viewer_user = asyncio.run(
        deps.get_current_user(
            token=None,
            request=_make_request({"x-forwarded-email": "analyst@corp.com"}, client_host="10.0.0.5"),
        )
    )
    assert viewer_user["roles"] == ["viewer"]
    with pytest.raises(HTTPException) as exc_info:
        deps.require_write_access(current_user=viewer_user)
    assert exc_info.value.status_code == 403

    # 2. Snowflake SPCS: case-insensitive allowlist matching
    token_file = tmp_path / "token"
    token_file.write_text("spcs-tok", encoding="utf-8")
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.setenv("SNOWFLAKE_HOST", "org-acct.snowflakecomputing.com")
    monkeypatch.setenv("IDR_ADMIN_USERS", "ALICE_ADMIN")
    real_is_spcs = deps.is_snowflake_spcs_runtime
    monkeypatch.setattr(
        deps,
        "is_snowflake_spcs_runtime",
        lambda token_path="/snowflake/session/token": real_is_spcs(str(token_file)),
    )

    sf_admin = asyncio.run(
        deps.get_current_user(
            token=None,
            request=_make_request({"Sf-Context-Current-User": "alice_admin"}, client_host="10.0.0.5"),
        )
    )
    assert sf_admin["roles"] == ["admin"]

    sf_viewer = asyncio.run(
        deps.get_current_user(
            token=None,
            request=_make_request({"Sf-Context-Current-User": "BOB_VIEWER"}, client_host="10.0.0.5"),
        )
    )
    assert sf_viewer["roles"] == ["viewer"]
    with pytest.raises(HTTPException) as exc_info:
        deps.require_write_access(current_user=sf_viewer)
    assert exc_info.value.status_code == 403

    # 3. RBAC disabled -> backward-compatible admin default
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "false")
    sf_dev = asyncio.run(
        deps.get_current_user(
            token=None,
            request=_make_request({"Sf-Context-Current-User": "BOB_VIEWER"}, client_host="10.0.0.5"),
        )
    )
    assert sf_dev["roles"] == ["admin"]

    # 4. Remote /mcp RBAC enforcement (viewer blocked, admin allowed, local stdio allowed)
    mcp_auth.require_mcp_write_access()  # stdio mode (CURRENT_MCP_USER is None)
    tok = mcp_auth.CURRENT_MCP_USER.set(sf_viewer)
    try:
        with pytest.raises(PermissionError):
            mcp_auth.require_mcp_write_access()
    finally:
        mcp_auth.CURRENT_MCP_USER.reset(tok)

    tok = mcp_auth.CURRENT_MCP_USER.set(sf_admin)
    try:
        mcp_auth.require_mcp_write_access()
    finally:
        mcp_auth.CURRENT_MCP_USER.reset(tok)

