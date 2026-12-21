# IDR MCP Server

An [MCP (Model Context Protocol)](https://modelcontextprotocol.io) server that gives AI agents (Claude Desktop, Cursor, Antigravity, Codex, VS Code Copilot) governed access to the IDR identity graph—read-only graph/semantic queries plus two-step guarded stewardship, segment materialization, and GDPR/CCPA erasure tools (`dry_run=True` + confirmation tokens).

## Features

- **Cross-Platform**: Supports DuckDB, Snowflake, BigQuery, and Databricks.
- **PII-Safe**: All PII is masked by default — explicit opt-in for full access.
- **Tools Included (39 Base Agentic Tools + 9 `idr_context` Tools = 48 Total; Semantic Resource `idr://semantic/golden-catalog`)**:
  - `resolve_entity_360` (alias `resolve_customer_360`) — **(Agentic)** Single-call Entity 360 context grounding across any domain (`person`, `patient`, `organization`, `supplier`).
  - `get_semantic_catalog` / `export_semantic_spec` — **(Semantic Layer)** Inspect Zero-PII Golden Layer v2 metadata and export Snowflake Semantic View YAML, Databricks Metric View YAML, dbt + MetricFlow YAML, or JSON manifest.
  - `suggest_segments` / `preview_segment` / `materialize_segment` — **(Governed Segments)** Zero-PII AI segment discovery with live dry-run quality-gate counts and materialization to `idr_out.segment_<segment_id>`.
  - `discover_and_suggest_rules` / `generate_idr_rules` — **(Agentic)** Autonomous table profiling, PII detection, and validated IDR YAML synthesis.
  - `simulate_rule_impact` — **(Agentic)** Safe dry-run simulation of candidate matching rules with supernode risk alerting.
  - `get_triage_queue` / `run_tiered_triage` / `submit_evaluation_label` — **(Quality Triage)** 3-tier over-merge triage cascade (`Tier 0 SQL` → `Tier 1 LLM` → `Tier 2 Escalation`) and labeling.
  - `explain_cluster` / `explain_cluster_bridge` / `explain_edge` / `diagnose_run_anomalies` — Cluster/bridge forensics and anomaly diagnosis.
  - `forget_entity_identity` (alias `forget_customer_identity`) / `manage_identity_override` — Two-step **preview-then-confirm** destructive guardrails (`confirmation_token`).
  - `search_identifier`, `get_cluster`, `get_golden_profile`, `validate_unified_profile`, `generate_profile_verification_sql`, `diff_lenses_summary`, `get_activation_delta`, `list_external_edges`, `list_skipped_groups`, `get_metrics_summary`, `dry_run_pipeline`, `config_snapshot`, `run_history`, `latest_run`, `list_rules`, `list_sources`, `get_system_status`, `export_dbt_seeds`.

## Quick Start

```bash
# Install v0.9.0 wheel from GitHub Releases with MCP + DuckDB support
pip install "sql-identity-resolution[mcp,duckdb] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.9.0/sql_identity_resolution-0.9.0-py3-none-any.whl"

# Set environment variables
export IDR_PLATFORM=duckdb
export IDR_DATABASE=/path/to/your.duckdb

# Run via CLI
idr mcp
```

## Configuration

The server connects to your data warehouse via environment variables.

### DuckDB
```bash
export IDR_PLATFORM=duckdb
export IDR_DATABASE=/path/to/your.duckdb
```

### BigQuery
```bash
export IDR_PLATFORM=bigquery
export IDR_PROJECT=your-gcp-project
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
```

### Snowflake
```bash
export IDR_PLATFORM=snowflake
export SNOWFLAKE_ACCOUNT=your-account
export SNOWFLAKE_USER=username
export SNOWFLAKE_PASSWORD=password
export SNOWFLAKE_WAREHOUSE=compute_wh
export SNOWFLAKE_DATABASE=idr_db
export SNOWFLAKE_SCHEMA=public
```

### Databricks
```bash
export IDR_PLATFORM=databricks
export DATABRICKS_HOST=hostname
export DATABRICKS_HTTP_PATH=path
export DATABRICKS_TOKEN=token
export DATABRICKS_CATALOG=hive_metastore
```

## Security & Privacy (PII)

By default, all PII (emails, phone numbers, exact match values) is **masked** in tool output.

- **Default (Masked)**: `IDR_PII_ACCESS=masked` (or unset). Returns partial strings like `jo***hn`.
- **Full Access**: `IDR_PII_ACCESS=full` — requires explicit opt-in.

```bash
export IDR_PII_ACCESS=full
```

## Agent Configuration

### Antigravity

Antigravity natively discovers MCP servers configured in `mcp_config.json`.

**Workspace-Level (Project Specific):**  
Create or edit `.agents/mcp_config.json` (or `.agent/mcp_config.json`) in your project root:

```json
{
  "mcpServers": {
    "idr-graph": {
      "command": "idr",
      "args": ["mcp"],
      "env": {
        "IDR_PLATFORM": "duckdb",
        "IDR_DATABASE": "/absolute/path/to/demo.duckdb",
        "IDR_PII_ACCESS": "masked"
      }
    }
  }
}
```

*For BigQuery in Antigravity:*
```json
{
  "mcpServers": {
    "idr-graph": {
      "command": "idr",
      "args": ["mcp"],
      "env": {
        "IDR_PLATFORM": "bigquery",
        "IDR_PROJECT": "your-gcp-project",
        "IDR_PII_ACCESS": "masked"
      }
    }
  }
}
```

**Global Configuration:**  
Add to `~/.gemini/config/mcp_config.json` to make `idr-graph` available across all Antigravity projects.

> **Tip for Virtual Environments**: If `idr` is not in your global `PATH`, point directly to your virtual environment's Python binary:
> ```json
> {
>   "command": "/absolute/path/to/venv/bin/python",
>   "args": ["-m", "idr_mcp.server"],
>   "env": { ... }
> }
> ```

---

### OpenAI Codex CLI

Add to `~/.codex/config.json` or `~/.codex/mcp.json`:

```json
{
  "mcpServers": {
    "idr-graph": {
      "command": "idr",
      "args": ["mcp"],
      "env": {
        "IDR_PLATFORM": "duckdb",
        "IDR_DATABASE": "/absolute/path/to/demo.duckdb"
      }
    }
  }
}
```

---

### Claude Desktop

Add to your `~/.config/claude/claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "idr-graph": {
      "command": "idr",
      "args": ["mcp"],
      "env": {
        "IDR_PLATFORM": "duckdb",
        "IDR_DATABASE": "/absolute/path/to/retail.duckdb"
      }
    }
  }
}
```

---

### Cursor

Add to your `.cursor/mcp.json` in the project root:

```json
{
  "mcpServers": {
    "idr-graph": {
      "command": "idr",
      "args": ["mcp"],
      "env": {
        "IDR_PLATFORM": "duckdb",
        "IDR_DATABASE": "/absolute/path/to/retail.duckdb"
      }
    }
  }
}
```

---

### VS Code (Copilot)

Add to your `.vscode/settings.json`:

```json
{
  "mcp": {
    "servers": {
      "idr-graph": {
        "command": "idr",
        "args": ["mcp"],
        "env": {
          "IDR_PLATFORM": "duckdb",
          "IDR_DATABASE": "/absolute/path/to/retail.duckdb"
        }
      }
    }
  }
}
```

## Running Directly (without CLI)

```bash
# Using uv
uv run idr_mcp/server.py

# Using python
python -m idr_mcp.server
```
