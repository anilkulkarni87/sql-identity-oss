# Deploying SQL-IDR on Databricks (DAB, Serverless Job, App & Agent Bricks MCP)

SQL-IDR ships a root-level **Declarative Automation Bundle (DAB)** (`databricks.yml`) that packages the **Databricks App** (React UI + FastAPI + remote Streamable HTTP `/mcp`) and a **Serverless Lakeflow Job** directly from `idr_core/`, `idr_api/`, and `idr_mcp/` without duplicating source code.

---

## 1. How It Works

1. **Zero-Config Workspace SSO (`idr_api/dependencies.py`):**
   When `DATABRICKS_APP_NAME` is set by the Databricks Apps runtime, workspace SSO is handled at the platform proxy level (`x-forwarded-email` / `x-forwarded-user` headers) with no separate OIDC setup required.
   > **Security requirements (`IDR_TRUSTED_PROXIES`, `IDR_ENFORCE_RBAC`, `IDR_ADMIN_USERS`):** Set `IDR_TRUSTED_PROXIES` in `app.yaml` to a comma-separated list of trusted proxy IPs/CIDRs in production (when left empty, forwarded identity headers are accepted from any source IP). For least-privilege access across analysts and Agent Bricks, set `IDR_ENFORCE_RBAC: "true"` and list admin emails in `IDR_ADMIN_USERS`—all other workspace users default to read-only `viewer` across both REST endpoints and remote `/mcp`. See [Security & Hardening](security.md).
2. **Automatic SQL Warehouse Connection (`idr_api/main.py`):**
   When `DATABRICKS_WAREHOUSE_ID` is injected (via `app.yaml` `valueFrom: sql-warehouse` and the DAB resource binding), FastAPI connects using the app's Service Principal OAuth (`databricks.sdk.core.Config()`) and registers a `DatabricksAdapter`. Requests from authenticated workspace users and Agent Bricks callers share this app-scoped Service Principal connection in managed Databricks Apps runtime.
3. **Static UI Serving (`idr_api/static/`):**
   Databricks Apps directory uploads skip `dist/` folders by default, so run `make ui-sync` (or `cd idr_ui && npm run build && rm -rf ../idr_api/static/* && cp -R dist/* ../idr_api/static/`) before deploying.
4. **Remote MCP Server (`/mcp`):**
   `app.yaml` enables `IDR_ENABLE_REMOTE_MCP=true` and `IDR_PII_ACCESS=masked`. FastMCP mounts Streamable HTTP directly at `/mcp` (`https://<app-url>/mcp`) behind `MCPAuthMiddleware`, ready for **Databricks Agent Bricks** and **Unity Gateway MCP Services**.

---

## 2. One-Click DAB Deployment (Recommended)

The bundle at repo root (`databricks.yml`) includes:
- `deployment/databricks/resources/idr_app.app.yml`: Databricks App resource binding `sql-warehouse` (`CAN_USE`).
- `deployment/databricks/resources/idr_pipeline.job.yml`: **Serverless** batch job (`performance_target: STANDARD`, environment version `4`, no classic cluster required).

```bash
# 1. Authenticate Databricks CLI
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# 2. Rebuild React UI into idr_api/static/
make ui-sync

# 3. Validate bundle strictly (check App name <= 30 chars)
databricks bundle validate --strict --target dev \
  --var="catalog=my_catalog" \
  --var="warehouse_id=<sql-warehouse-id>"

# 4. Deploy App + Serverless Job
databricks bundle deploy --target dev \
  --var="catalog=my_catalog" \
  --var="warehouse_id=<sql-warehouse-id>"

# 5. Trigger an initial FULL run
databricks bundle run idr_pipeline --target dev \
  --params='{"run_mode":"FULL","catalog":"my_catalog","warehouse_id":"<sql-warehouse-id>"}'
```

For production (`--target prod`), the bundle overrides `app_name` to `sql-idr`, deploys to `/Workspace/Shared/.bundle/sql-identity-resolution/prod`, and unpauses the hourly schedule. Make sure `IDR_DATABRICKS_CATALOG` in `app.yaml` matches the `--var="catalog=..."` value passed to `databricks bundle deploy`.

---

## 3. Unity Catalog Service Principal Grants

Grant the Databricks App's Service Principal access to your source and `idr_*` schemas:

```sql
GRANT USE CATALOG ON CATALOG my_catalog TO `<app-service-principal-id>`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA my_catalog.idr_meta TO `<app-service-principal-id>`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA my_catalog.idr_work TO `<app-service-principal-id>`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA my_catalog.idr_out  TO `<app-service-principal-id>`;
GRANT USE SCHEMA, SELECT ON SCHEMA my_catalog.<source_schema> TO `<app-service-principal-id>`;
```

---

## 4. Connecting MCP to Databricks Agent Bricks & Unity Gateway

Once the Databricks App is running, its Streamable HTTP MCP endpoint is live at:

```text
https://<your-app-host>/mcp
```

### Option A: Agent Bricks Playground (Direct Custom MCP)
1. Grant your user/agent principal **`CAN USE`** on the Databricks App (`sql-idr` / `idr-<user>`).
2. In **Agent Bricks**, add a tool → **MCP Servers** → select your Databricks App MCP endpoint (`https://<your-app-host>/mcp`).
3. Keep `IDR_PII_ACCESS=masked` in `app.yaml` so agent responses mask raw PII by default.

### Option B: Governed Unity Gateway MCP Service (Recommended for Prod)
Create a Unity Catalog HTTP connection pointing to the App's `/mcp` URL, then register a governed **MCP service** exposing only the narrowest tool selectors needed (for example, read-only lookup and semantic tools):

```json
{
  "comment": "SQL-IDR read-only MCP service for Agent Bricks",
  "config": {
    "source_connection": {
      "name": "connections/<catalog>.<schema>.<idr_mcp_connection>"
    },
    "include_tool_selectors": [
      "get_*",
      "list_*",
      "explain_*",
      "resolve_*",
      "search_*"
    ]
  }
}
```

```bash
databricks ai-gateway create-mcp-service \
  "schemas/<catalog>.<schema>" "sql_idr_mcp" \
  --json @mcp-service.json
```

Grant end users or agent service principals **`EXECUTE`** on `mcp-services/<catalog>.<schema>.sql_idr_mcp` (not direct `USE CONNECTION`) so Unity Gateway enforces tool filtering and rate limits.

---

## 5. Legacy Direct-CLI Deploy

If you prefer not to use DABs, the standalone script still works and now includes `idr_mcp/`:

```bash
chmod +x scripts/deploy_databricks_app.sh
./scripts/deploy_databricks_app.sh sql-idr
```

After running the script, attach the SQL Warehouse resource in **Compute → Apps → `sql-idr` → Edit → App resources** with resource key **`sql-warehouse`**.

---

## 6. Databricks Marketplace & Partner Solution Packaging

For customer-installable distribution:
1. Package `databricks.yml` + prebuilt `idr_api/static/` as a **Databricks Solution / Partner DAB**.
2. Expose `catalog`, `warehouse_id`, and `idr_config_path` as bundle variables so each customer installs into their own Unity Catalog with **zero data movement**.
3. Optionally pair with a **Unity Catalog Metric View** exported via `idr semantic export --format databricks` (see [Semantic & Segments](semantic-and-segments.md)).
