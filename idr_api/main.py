"""
IDR API - FastAPI Backend for Identity Resolution UI

This API provides endpoints for:
- Match Quality Dashboard
- Identity Graph Explorer
- Run History & Metrics

All endpoints work across DuckDB, Snowflake, BigQuery, and Databricks.

Router modules:
- routers/connection.py  — platform connect
- routers/dashboard.py   — metrics, distribution, rules, alerts
- routers/explorer.py    — entity search, cluster detail
- routers/runs.py        — run history
- routers/schema.py      — system data model docs
- routers/setup.py       — metadata setup wizard
"""

import os
import sys
import time

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

# Add parent directory to path for idr_core imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from contextlib import AsyncExitStack, asynccontextmanager

from idr_api.dependencies import get_manager
from idr_api.mcp_auth import (
    InMemoryRateLimitMiddleware,
    MCPAuthMiddleware,
    MCPPathNormalizeMiddleware,
    SecurityHeadersMiddleware,
    configure_mcp_transport_security,
    is_remote_mcp_enabled,
    validate_startup_security,
)
from idr_api.routers import (
    ai,
    connection,
    dashboard,
    diagnostics,
    explorer,
    ingest_export,
    lenses,
    realtime,
    runs,
    schema,
    semantic,
    setup,
)

REQUEST_COUNT = Counter(
    "idr_http_requests_total",
    "Total HTTP requests handled by IDR API",
    ["method", "path", "status"],
)
REQUEST_LATENCY = Histogram(
    "idr_http_request_duration_seconds",
    "HTTP request latency in seconds for IDR API",
    ["method", "path"],
)
DB_CONNECTED_GAUGE = Gauge("idr_api_db_connected", "Database connectivity status (1=connected)")
ENTITIES_PROCESSED_TOTAL = Counter(
    "idr_entities_processed_total",
    "Total entities processed by IDR pipeline runs",
)
EDGES_CREATED_TOTAL = Counter(
    "idr_edges_created_total",
    "Total identity edges created by IDR pipeline runs",
)
CLUSTERS_IMPACTED_TOTAL = Counter(
    "idr_clusters_impacted_total",
    "Total identity clusters impacted by IDR pipeline runs",
)
LAST_RUN_DURATION_GAUGE = Gauge(
    "idr_last_run_duration_seconds",
    "Duration in seconds of the most recent IDR pipeline run",
)


def _parse_cors_origins(value: str) -> list[str]:
    """Parse comma-separated CORS origins from env."""
    origins = [origin.strip() for origin in value.split(",") if origin.strip()]
    return origins or ["http://localhost:3000", "http://localhost:5173"]


def _route_path_template(scope: dict, raw_path: str) -> str:
    """
    Get the route template (e.g. /api/clusters/{resolved_id}) to avoid
    high-cardinality metrics labels from dynamic IDs in URLs.
    """
    route = scope.get("route")
    template = getattr(route, "path", None)
    return template or raw_path


def _auto_connect_on_startup() -> None:
    """Auto-connect to DuckDB or Databricks SQL Warehouse from environment variables."""
    _manager = get_manager()

    env_db_path = os.getenv("IDR_DATABASE") or os.getenv("IDR_DB_PATH")
    if env_db_path:
        try:
            import duckdb

            conn = duckdb.connect(env_db_path)
            from idr_core.adapters.duckdb import DuckDBAdapter

            _manager.set_adapter(
                DuckDBAdapter(conn), {"platform": "duckdb", "db_path": env_db_path}
            )
            print(f"✓ Auto-connected to DuckDB via env: {env_db_path}")
            return
        except Exception as e:
            print(f"Failed to auto-connect to {env_db_path}: {e}")

    # Auto-connect to Databricks SQL Warehouse when running in Databricks Apps (or env configured)
    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if warehouse_id:
        try:
            from databricks import sql as databricks_sql
            from databricks.sdk.core import Config as DatabricksConfig

            from idr_core.adapters.databricks import DatabricksAdapter

            cfg = DatabricksConfig()
            host = (cfg.host or os.getenv("DATABRICKS_HOST", "")).replace("https://", "").rstrip("/")
            catalog = os.getenv("IDR_DATABRICKS_CATALOG") or None
            conn = databricks_sql.connect(
                server_hostname=host,
                http_path=f"/sql/1.0/warehouses/{warehouse_id}",
                credentials_provider=lambda: cfg.authenticate,
            )
            _manager.set_adapter(
                DatabricksAdapter(conn, catalog=catalog),
                {
                    "platform": "databricks",
                    "warehouse_id": warehouse_id,
                    "catalog": catalog,
                },
            )
            print(f"✓ Auto-connected to Databricks SQL Warehouse: {warehouse_id}")
            return
        except Exception as e:
            print(f"Failed to auto-connect to Databricks SQL Warehouse {warehouse_id}: {e}")

    # Auto-connect to Snowflake when running inside Snowpark Container Services (SPCS)
    from idr_api.dependencies import is_snowflake_spcs_runtime

    if is_snowflake_spcs_runtime():
        try:
            import snowflake.connector

            from idr_core.adapters.snowflake import SnowflakeAdapter

            with open("/snowflake/session/token", encoding="utf-8") as tok_fh:
                spcs_token = tok_fh.read().strip()

            sf_kwargs = {
                "host": os.getenv("SNOWFLAKE_HOST"),
                "account": os.getenv("SNOWFLAKE_ACCOUNT"),
                "authenticator": "oauth",
                "token": spcs_token,
                "schema": os.getenv("SNOWFLAKE_SCHEMA", "IDR_OUT"),
            }
            if os.getenv("SNOWFLAKE_WAREHOUSE"):
                sf_kwargs["warehouse"] = os.getenv("SNOWFLAKE_WAREHOUSE")
            if os.getenv("SNOWFLAKE_DATABASE"):
                sf_kwargs["database"] = os.getenv("SNOWFLAKE_DATABASE")

            conn = snowflake.connector.connect(**sf_kwargs)
            _manager.set_adapter(
                SnowflakeAdapter(conn),
                {
                    "platform": "snowflake",
                    "spcs": True,
                    "host": sf_kwargs["host"],
                    "account": sf_kwargs["account"],
                    "database": sf_kwargs.get("database"),
                    "schema": sf_kwargs["schema"],
                    "warehouse": sf_kwargs.get("warehouse"),
                },
            )
            print("✓ Auto-connected to Snowflake via SPCS OAuth token")
            return
        except Exception as e:
            print(f"Failed to auto-connect to Snowflake SPCS: {e}")

    # Fallback: check for local demo DB
    db_paths = [
        "../retail_test.duckdb",
        "retail_test.duckdb",
        os.path.join(os.path.dirname(__file__), "..", "retail_test.duckdb"),
    ]

    for db_path in db_paths:
        if os.path.exists(db_path):
            try:
                import duckdb

                conn = duckdb.connect(db_path, read_only=True)
                from idr_core.adapters.duckdb import DuckDBAdapter

                _manager.set_adapter(
                    DuckDBAdapter(conn), {"platform": "duckdb", "db_path": db_path}
                )
                print(f"✓ Auto-connected to DuckDB: {db_path}")
                break
            except Exception as e:
                print(f"Failed to connect to {db_path}: {e}")
    else:
        print("⚠ No DuckDB database found. Call POST /api/connect to connect.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize logging, auto-connect warehouse, and run FastMCP session manager."""
    from idr_core.logger_utils import configure_logging

    configure_logging()
    _auto_connect_on_startup()

    async with AsyncExitStack() as stack:
        if is_remote_mcp_enabled():
            try:
                from idr_mcp.server import get_mcp_http_app
                from idr_mcp.server import mcp as idr_fastmcp

                if get_mcp_http_app() is not None and hasattr(idr_fastmcp, "session_manager"):
                    await stack.enter_async_context(idr_fastmcp.session_manager.run())
            except Exception as e:
                print(f"WARNING: MCP session_manager not started: {e}")
        yield


app = FastAPI(
    title="IDR API",
    description="Identity Resolution Dashboard & Explorer API",
    version="0.9.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def metrics_middleware(request, call_next):
    """Collect Prometheus metrics for all HTTP requests."""
    start = time.perf_counter()
    status_code = "500"

    try:
        response = await call_next(request)
        status_code = str(response.status_code)
        return response
    finally:
        path_label = _route_path_template(request.scope, request.url.path)
        duration = time.perf_counter() - start
        REQUEST_COUNT.labels(request.method, path_label, status_code).inc()
        REQUEST_LATENCY.labels(request.method, path_label).observe(duration)

# CORS for React frontend
app.add_middleware(
    CORSMiddleware,
    allow_origins=_parse_cors_origins(
        os.getenv("IDR_CORS_ORIGINS", "http://localhost:3000,http://localhost:5173")
    ),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(InMemoryRateLimitMiddleware)
app.add_middleware(SecurityHeadersMiddleware)

# Include Routers
app.include_router(setup.router)
app.include_router(connection.router)
app.include_router(dashboard.router)
app.include_router(diagnostics.router)
app.include_router(explorer.router)
app.include_router(lenses.router)
app.include_router(runs.router)
app.include_router(schema.router)
app.include_router(ai.router)
app.include_router(ingest_export.router)
app.include_router(realtime.router)
app.include_router(semantic.router)

# Mount Remote MCP (Streamable HTTP) only when explicitly opted in via IDR_ENABLE_REMOTE_MCP=true
if is_remote_mcp_enabled():
    try:
        from idr_mcp.server import get_mcp_http_app
        from idr_mcp.server import mcp as idr_fastmcp

        configure_mcp_transport_security(idr_fastmcp)
        _mcp_http_app = get_mcp_http_app()
        if _mcp_http_app is not None:
            app.mount("/mcp", MCPAuthMiddleware(_mcp_http_app))
            app.add_middleware(MCPPathNormalizeMiddleware)
    except Exception as e:
        print(f"WARNING: Failed to mount /mcp Streamable HTTP endpoint: {e}")


@app.get("/api/health")
async def health():
    """Health check endpoint."""
    _manager = get_manager()
    adapter = _manager.get_any_adapter()
    allow_dev_auth = os.getenv("IDR_ALLOW_INSECURE_DEV_AUTH", "").lower() in ("1", "true", "yes")
    return {
        "status": "healthy",
        "connected": adapter is not None,
        "platform": adapter.dialect if adapter else None,
        "active_connections": _manager.connection_count(),
        "allow_insecure_dev_auth": allow_dev_auth,
    }


@app.get("/metrics", include_in_schema=False)
async def metrics():
    """Prometheus metrics endpoint."""
    _manager = get_manager()
    DB_CONNECTED_GAUGE.set(1 if _manager.connection_count() > 0 else 0)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# Mount built React UI AFTER all /api and /metrics routes so API paths are never shadowed
try:
    from fastapi.responses import FileResponse
    from fastapi.staticfiles import StaticFiles

    _api_dir = os.path.dirname(os.path.abspath(__file__))
    _candidate_dirs = [
        os.path.join(_api_dir, "static"),
        os.path.abspath(os.path.join(_api_dir, "..", "idr_ui", "dist")),
    ]
    _static_dir = next(
        (d for d in _candidate_dirs if os.path.isfile(os.path.join(d, "index.html"))),
        None,
    )
    if _static_dir:
        _assets_dir = os.path.join(_static_dir, "assets")
        if os.path.isdir(_assets_dir):
            app.mount("/assets", StaticFiles(directory=_assets_dir), name="static_assets")

        @app.get("/{full_path:path}", include_in_schema=False)
        async def serve_spa(full_path: str):
            """Serve static file if it exists, otherwise fallback to index.html for SPA routes."""
            if full_path == "api" or full_path.startswith("api/"):
                raise HTTPException(status_code=404, detail="Not found")
            real_static = os.path.realpath(_static_dir)
            real_candidate = os.path.realpath(os.path.join(_static_dir, full_path))
            if (
                full_path
                and os.path.commonpath([real_candidate, real_static]) == real_static
                and os.path.isfile(real_candidate)
            ):
                return FileResponse(real_candidate)
            return FileResponse(
                os.path.join(_static_dir, "index.html"),
                headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
            )

        print(f"INFO: Serving UI from {_static_dir}")
except ImportError:
    pass
except Exception as e:
    print(f"WARNING: Failed to mount static UI: {e}")


if __name__ == "__main__":
    import uvicorn

    _host = os.getenv("IDR_API_HOST", "127.0.0.1")
    _port = int(os.getenv("IDR_API_PORT", "8000"))
    validate_startup_security(_host)
    uvicorn.run(app, host=_host, port=_port)
