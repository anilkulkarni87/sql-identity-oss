"""
Connection router — platform connect/disconnect.
"""

import os
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException

from ..dependencies import get_current_user, get_manager, get_user_key
from ..models import ConnectionRequest, ConnectionResponse

router = APIRouter(tags=["connection"])


def _get_env(key: str, default: Optional[str] = None) -> Optional[str]:
    """Get env var, return None if empty string."""
    val = os.environ.get(key, default)
    return val if val else default


@router.post("/api/connect", response_model=ConnectionResponse)
def connect(request: ConnectionRequest, current_user: dict = Depends(get_current_user)):
    """Connect to a data platform.

    Credentials can be provided via:
    1. Request body (UI input) - takes precedence
    2. Environment variables - fallback for production

    Env vars:
    - DuckDB: IDR_DATABASE (preferred), IDR_DB_PATH (legacy)
    - BigQuery: IDR_PROJECT, GOOGLE_APPLICATION_CREDENTIALS
    - Snowflake: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
                 SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE
    - Databricks: DATABRICKS_HOST, DATABRICKS_HTTP_PATH,
                  DATABRICKS_TOKEN, DATABRICKS_CATALOG
    """
    _manager = get_manager()
    user_key = get_user_key(current_user)

    try:
        if request.platform == "duckdb":
            import duckdb

            db_path = (
                request.database
                or _get_env("IDR_DATABASE")
                or _get_env("IDR_DB_PATH")
                or ":memory:"
            )
            # Sanitize path: strip quotes if user pasted them
            db_path = db_path.strip("'\"")

            # Close any existing connection for this user before opening a new DuckDB handle
            # so file locks are released cleanly on reconnect.
            _manager.disconnect_user(user_key)

            # Read-write allows first-time setup by creating DB if it doesn't exist.
            conn = duckdb.connect(db_path, read_only=False)
            from idr_core.adapters.duckdb import DuckDBAdapter

            _manager.set_adapter_for_user(user_key, DuckDBAdapter(conn), request.model_dump())

        elif request.platform == "postgres":
            from idr_core.adapters.postgres import PostgresAdapter, build_postgres_dsn

            dsn = build_postgres_dsn(request.model_dump())
            _manager.set_adapter_for_user(user_key, PostgresAdapter(dsn), request.model_dump())

        elif request.platform == "bigquery":
            import json

            from google.cloud import bigquery
            from google.oauth2 import service_account

            project = request.project_id or _get_env("IDR_PROJECT")
            if request.credentials_json:
                creds = service_account.Credentials.from_service_account_info(
                    json.loads(request.credentials_json)
                )
                client = bigquery.Client(project=project, credentials=creds)
            else:
                client = bigquery.Client(project=project)
            from idr_core.adapters.bigquery import BigQueryAdapter

            explicit_schema = (
                request.schema_name if "schema_name" in request.model_fields_set else None
            )
            default_dataset = request.dataset or explicit_schema
            _manager.set_adapter_for_user(
                user_key,
                BigQueryAdapter(
                    client,
                    project,
                    location=request.location or "US",
                    default_dataset=default_dataset,
                ),
                request.model_dump(),
            )

        elif request.platform == "snowflake":
            import snowflake.connector

            from idr_core.adapters.snowflake import SnowflakeAdapter
            from idr_core.connection_manager import build_snowflake_connect_kwargs

            sf_kwargs = build_snowflake_connect_kwargs(request.model_dump())
            conn = snowflake.connector.connect(**sf_kwargs)
            _manager.set_adapter_for_user(user_key, SnowflakeAdapter(conn), request.model_dump())

        elif request.platform == "databricks":
            from databricks import sql

            from idr_core.adapters.databricks import DatabricksAdapter
            from idr_core.connection_manager import build_databricks_connect_kwargs

            dbx_kwargs, catalog = build_databricks_connect_kwargs(request.model_dump())
            conn = sql.connect(**dbx_kwargs)
            _manager.set_adapter_for_user(
                user_key, DatabricksAdapter(conn, catalog=catalog), request.model_dump()
            )

        else:
            raise HTTPException(400, f"Unknown platform: {request.platform}")

        return ConnectionResponse(
            status="connected",
            platform=request.platform,
            message=f"Successfully connected to {request.platform}",
        )

    except Exception as e:
        raise HTTPException(500, str(e))


@router.post("/api/disconnect")
def disconnect(current_user: dict = Depends(get_current_user)):
    _manager = get_manager()
    user_key = get_user_key(current_user)
    _manager.disconnect_user(user_key)
    return {"status": "disconnected"}
