-- SQL Identity Resolution - Snowflake Native App Setup Script
-- Zero-copy consumer REFERENCE bindings + Snowpark Python stored procedures
-- + optional Snowpark Container Services (SPCS) UI & /mcp endpoint lifecycle.

-- ============================================
-- 1. APPLICATION ROLES & SCHEMAS
-- ============================================

CREATE APPLICATION ROLE IF NOT EXISTS idr_admin;
CREATE APPLICATION ROLE IF NOT EXISTS idr_viewer;

CREATE OR ALTER VERSIONED SCHEMA core;
GRANT USAGE ON SCHEMA core TO APPLICATION ROLE idr_admin;
GRANT USAGE ON SCHEMA core TO APPLICATION ROLE idr_viewer;

CREATE SCHEMA IF NOT EXISTS idr_meta;
CREATE SCHEMA IF NOT EXISTS idr_work;
CREATE SCHEMA IF NOT EXISTS idr_out;

GRANT USAGE ON SCHEMA idr_meta TO APPLICATION ROLE idr_admin;
GRANT USAGE ON SCHEMA idr_work TO APPLICATION ROLE idr_admin;
GRANT USAGE ON SCHEMA idr_out TO APPLICATION ROLE idr_admin;
GRANT USAGE ON SCHEMA idr_out TO APPLICATION ROLE idr_viewer;

-- ============================================
-- 2. REFERENCE CALLBACK (source_tables & idr_warehouse)
-- ============================================

CREATE OR REPLACE PROCEDURE core.register_reference(
  ref_name VARCHAR,
  operation VARCHAR,
  ref_or_alias VARCHAR
)
  RETURNS VARCHAR
  LANGUAGE SQL
  EXECUTE AS OWNER
AS
BEGIN
  CASE (operation)
    WHEN 'ADD' THEN
      SELECT SYSTEM$SET_REFERENCE(:ref_name, :ref_or_alias);
    WHEN 'REMOVE' THEN
      SELECT SYSTEM$REMOVE_REFERENCE(:ref_name, :ref_or_alias);
    WHEN 'CLEAR' THEN
      SELECT SYSTEM$REMOVE_ALL_REFERENCES(:ref_name);
    ELSE
      RETURN 'Unknown operation: ' || :operation;
  END CASE;
  RETURN 'OK';
END;

GRANT USAGE ON PROCEDURE core.register_reference(VARCHAR, VARCHAR, VARCHAR)
  TO APPLICATION ROLE idr_admin;

-- ============================================
-- 3. SNOWPARK PYTHON STORED PROCEDURES
-- ============================================

CREATE OR REPLACE PROCEDURE core.apply_config(config_yaml VARCHAR)
  RETURNS VARIANT
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python', 'pyyaml', 'pydantic')
  IMPORTS = ('/python/sql_identity_resolution.whl')
  HANDLER = 'main'
  EXECUTE AS OWNER
AS
$$
import yaml
from idr_core.adapters.snowflake import SnowflakeAdapter
from idr_core.config import apply_config_to_warehouse, validate_config
from idr_core.schema_manager import SchemaManager

def main(session, config_yaml: str):
    raw_config = yaml.safe_load(config_yaml) or {}
    validate_config(raw_config)
    adapter = SnowflakeAdapter(session)
    SchemaManager(adapter).ensure_schema()
    result = apply_config_to_warehouse(adapter, raw_config, record_snapshot=True)
    return {"status": "SUCCESS", "details": result}
$$;

CREATE OR REPLACE PROCEDURE core.run_idr(
  run_mode VARCHAR,
  max_iters INT,
  emit_activation_delta BOOLEAN
)
  RETURNS VARIANT
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python', 'pyyaml', 'pydantic')
  IMPORTS = ('/python/sql_identity_resolution.whl')
  HANDLER = 'main'
  EXECUTE AS OWNER
AS
$$
from idr_core.adapters.snowflake import SnowflakeAdapter
from idr_core.runner import IDRRunner, RunConfig

def main(session, run_mode: str, max_iters: int, emit_activation_delta: bool):
    adapter = SnowflakeAdapter(session)
    cfg = RunConfig(
        run_mode=(run_mode or "INCR").upper(),
        max_iters=int(max_iters or 30),
        emit_activation_delta=bool(emit_activation_delta),
    )
    res = IDRRunner(adapter).run(cfg)
    return {
        "status": res.status,
        "run_id": getattr(res, "run_id", None),
        "run_mode": cfg.run_mode,
        "entities_processed": getattr(res, "entities_processed", None),
        "edges_created": getattr(res, "edges_created", None),
        "clusters_impacted": getattr(res, "clusters_impacted", None),
        "error_message": getattr(res, "error", None),
    }
$$;

CREATE OR REPLACE PROCEDURE core.get_status()
  RETURNS VARIANT
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python', 'pyyaml', 'pydantic')
  IMPORTS = ('/python/sql_identity_resolution.whl')
  HANDLER = 'main'
  EXECUTE AS OWNER
AS
$$
from idr_core.adapters.snowflake import SnowflakeAdapter

def main(session):
    adapter = SnowflakeAdapter(session)
    def safe_scalar(sql):
        try:
            return adapter.query_one(sql)
        except Exception:
            return None

    latest = None
    try:
        rows = adapter.query(
            "SELECT run_id, run_mode, status, started_at, ended_at "
            "FROM idr_out.run_history ORDER BY started_at DESC LIMIT 1"
        )
        if rows:
            latest = {k: str(v) if v is not None else None for k, v in rows[0].items()}
    except Exception:
        latest = None

    return {
        "clusters": safe_scalar("SELECT COUNT(*) FROM idr_out.identity_clusters_current"),
        "entities": safe_scalar("SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current"),
        "latest_run": latest,
    }
$$;

CREATE OR REPLACE PROCEDURE core.forget_entity(
  identifier_value VARCHAR,
  dry_run BOOLEAN
)
  RETURNS VARIANT
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python', 'pyyaml', 'pydantic')
  IMPORTS = ('/python/sql_identity_resolution.whl')
  HANDLER = 'main'
  EXECUTE AS OWNER
AS
$$
from idr_core.adapters.snowflake import SnowflakeAdapter
from idr_core.privacy import PrivacyManager

def main(session, identifier_value: str, dry_run: bool):
    adapter = SnowflakeAdapter(session)
    pm = PrivacyManager(adapter)
    return pm.forget(
        identifier_value=identifier_value,
        dry_run=bool(dry_run),
        requested_by="snowflake_native_app",
        reason="NATIVE_APP_RTBF",
    )
$$;

-- ============================================
-- 4. OPTIONAL SPCS UI & /mcp SERVICE LIFECYCLE
-- ============================================

CREATE OR REPLACE PROCEDURE core.start_ui_service(
  compute_pool VARCHAR,
  image_repo_path VARCHAR
)
  RETURNS VARCHAR
  LANGUAGE SQL
  EXECUTE AS OWNER
AS
BEGIN
  EXECUTE IMMEDIATE
    'CREATE SERVICE IF NOT EXISTS core.idr_ui_service ' ||
    'IN COMPUTE POOL ' || IDENTIFIER(:compute_pool) || ' ' ||
    'FROM SPECIFICATION_FILE = ''spcs_spec.yaml'' ' ||
    'MIN_INSTANCES = 1 MAX_INSTANCES = 1';
  RETURN 'Service core.idr_ui_service started using image repository ' || :image_repo_path;
END;

CREATE OR REPLACE PROCEDURE core.stop_ui_service()
  RETURNS VARCHAR
  LANGUAGE SQL
  EXECUTE AS OWNER
AS
BEGIN
  DROP SERVICE IF EXISTS core.idr_ui_service;
  RETURN 'Service core.idr_ui_service stopped';
END;

-- ============================================
-- 5. APPLICATION ROLE GRANTS
-- ============================================

GRANT USAGE ON PROCEDURE core.apply_config(VARCHAR) TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.run_idr(VARCHAR, INT, BOOLEAN) TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.forget_entity(VARCHAR, BOOLEAN) TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.start_ui_service(VARCHAR, VARCHAR) TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.stop_ui_service() TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.get_status() TO APPLICATION ROLE idr_admin;
GRANT USAGE ON PROCEDURE core.get_status() TO APPLICATION ROLE idr_viewer;

GRANT SELECT ON ALL TABLES IN SCHEMA idr_out TO APPLICATION ROLE idr_viewer;
GRANT SELECT ON FUTURE TABLES IN SCHEMA idr_out TO APPLICATION ROLE idr_viewer;
GRANT SELECT ON ALL VIEWS IN SCHEMA idr_out TO APPLICATION ROLE idr_viewer;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA idr_out TO APPLICATION ROLE idr_viewer;
