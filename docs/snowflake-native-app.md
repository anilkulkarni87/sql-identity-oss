# Deploying SQL-IDR as a Snowflake Native App (+ Optional SPCS UI)

SQL-IDR ships a **Snowflake Native App** package in `deployment/snowflake/native_app/` that runs deterministic identity resolution inside the consumer's Snowflake account with **zero data movement**.

---

## 1. Architecture

| Component | Purpose |
|-----------|---------|
| `manifest.yml` | Declares `EXECUTE TASK`, optional `BIND SERVICE ENDPOINT`, and consumer `REFERENCE` bindings (`source_tables`, `idr_warehouse`). |
| `setup_script.sql` | Creates application roles (`idr_admin`, `idr_viewer`), schemas (`core`, `idr_meta`, `idr_work`, `idr_out`), `core.register_reference`, Snowpark Python procedures, and optional SPCS lifecycle procedures. |
| `snowflake.yml` | Snowflake CLI (`definition_version: 2`) project manifest staging the app package and built Python wheel. |
| `spcs_spec.yaml` | Optional **Snowpark Container Services (SPCS)** container spec exposing the React UI and `/mcp` endpoint on port `8000` with `/api/health` readiness probe. |

### Zero-Config SPCS Runtime (`idr_api/`)
When running inside SPCS (`SNOWFLAKE_HOST` set and `/snowflake/session/token` present):
- `idr_api/main.py` automatically connects via Snowflake OAuth token auth (`SnowflakeAdapter`).
- `idr_api/dependencies.py` trusts the Snowflake ingress user header (`Sf-Context-Current-User`, gated by `IDR_TRUSTED_PROXIES`). Set `IDR_ENFORCE_RBAC: "true"` and `IDR_ADMIN_USERS` (comma-separated Snowflake usernames, case-insensitive) in `spcs_spec.yaml` to restrict write access and mutating `/mcp` tools to admins while all other users default to read-only `viewer`.
- Both `/api/*` and remote Streamable HTTP `/mcp` share the app's managed SPCS session when `IDR_ENABLE_REMOTE_MCP=true`.

---

## 2. Package & Deploy with Snowflake CLI

```bash
# 1. Build React UI into idr_api/static/ (required if building SPCS container image)
make ui-sync

# 2. Build the Python wheel and validate required Native App artifacts
chmod +x scripts/package_snowflake_native_app.sh
make snowflake-package

# 3. Deploy & run dev instance using Snowflake CLI
cd deployment/snowflake/native_app
snow app run
```

---

## 3. Consumer Usage SQL

After installing the app (`sql_idr_app`), bind consumer references and run IDR:

```sql
-- Bind warehouse and source tables via reference callback
CALL sql_idr_app.core.register_reference(
  'idr_warehouse', 'ADD', SYSTEM$REFERENCE('WAREHOUSE', 'COMPUTE_WH', 'PERSISTENT', 'USAGE')
);
CALL sql_idr_app.core.register_reference(
  'source_tables', 'ADD', SYSTEM$REFERENCE('TABLE', 'MY_DB.RAW.CUSTOMERS', 'PERSISTENT', 'SELECT')
);

-- Apply IDR YAML config and execute FULL run
CALL sql_idr_app.core.apply_config($$
sources:
  - id: CRM
    table: MY_DB.RAW.CUSTOMERS
    entity_type: PRIMARY
    entity_key: customer_id
    identifiers:
      - type: EMAIL
        expr: email
rules:
  - id: exact_email
    type: EXACT
    match_keys: [EMAIL]
    canonicalize: EMAIL_STANDARD
    priority: 1
$$);

CALL sql_idr_app.core.run_idr('FULL', 30, TRUE);
CALL sql_idr_app.core.get_status();

-- Right-to-be-Forgotten preview (dry_run = TRUE)
CALL sql_idr_app.core.forget_entity('alice@example.com', TRUE);
```

Grant read-only output access to analysts:

```sql
GRANT APPLICATION ROLE sql_idr_app.idr_viewer TO ROLE ANALYST_ROLE;
SELECT * FROM sql_idr_app.idr_out.identity_clusters_current LIMIT 20;
```

---

## 4. Optional: Build & Start the SPCS UI / MCP Container

The root `Dockerfile` builds both the React UI and FastAPI + `/mcp` backend. For Snowflake-only images (with remote `/mcp`), pass `IDR_PIP_EXTRAS=snowflake,api,mcp` (replace `<org>`, `<account>`, `<db>`, `<schema>`, and `<repo>` in `deployment/snowflake/native_app/spcs_spec.yaml` to match your Snowflake Image Repository path):

```bash
# Build and push to your Snowflake Image Repository
docker build --platform linux/amd64 \
  --build-arg IDR_PIP_EXTRAS=snowflake,api,mcp \
  -t <org>-<account>.registry.snowflakecomputing.com/<db>/<schema>/<repo>/sql-identity-oss:0.9.0 .
docker push <org>-<account>.registry.snowflakecomputing.com/<db>/<schema>/<repo>/sql-identity-oss:0.9.0

# Start the SPCS UI service from inside the Native App
CALL sql_idr_app.core.start_ui_service('MY_COMPUTE_POOL', '/<db>/<schema>/<repo>');
```

---

## 5. Snowflake Marketplace Submission Checklist

1. Freeze version label and release patch in `manifest.yml` (`version.name` / `version.label`).
2. Ensure automated security scan passes and `IDR_PII_ACCESS=masked` remains default in `spcs_spec.yaml`.
3. Provide consumer-facing sample dataset or synthetic generator guidance in listing docs.
4. Configure pricing/metering plan (free OSS listing or usage-based) in Snowsight Provider Studio.
5. Verify clean uninstall removes `core.idr_ui_service` via `core.stop_ui_service()`.
