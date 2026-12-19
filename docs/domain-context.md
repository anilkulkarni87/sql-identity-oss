---
title: Domain Context & Governed Agent MCP (idr_context)
---

# Domain Context & Governed Agent MCP (`idr_context`)

`idr_context` is a standalone, opt-in governance and Knowledge Base wrapper that layers **team playbooks, glossaries, and SOPs** beside **deterministic SQL guardrails** (`policy.yaml`) on top of Golden Layer v2. It separates unconstrained domain knowledge from warehouse data access so any MCP-compatible client—Claude Desktop, Cursor, Open WebUI + local Ollama, or LangGraph—can build governed audiences and run k-anonymized analytics with **no custom chat harness required**.

> **Release Note:** `idr_context` and the `idr-context` CLI are available on `main` and post-date the tagged `v0.8.0` wheel on GitHub Releases. Install from `main` or source to use it.

---

## 1. Architecture: Knowledge Base + Deterministic Policy

```mermaid
flowchart LR
    Client["BYO LLM Client (Claude / Cursor / Open WebUI / LangGraph)"]
    MCP["idr-context mcp (9 tools · 3 resources · 3 prompts)"]
    KB["SQLite FTS5 Knowledge Base (.idr_kb/index.sqlite)"]
    Policy["PolicyEnforcer (policy.yaml)"]
    Core["idr_core SemanticCatalog & Segments (4 dialects)"]

    Client --> MCP
    MCP --> KB
    MCP --> Policy
    Policy --> Core
```

- **Decoupled Knowledge Base (`idr_context/kb.py`)**: Indexes Markdown, TXT, YAML, JSON, and optional PDF documents into a local SQLite FTS5 store. `ensure_ingested()` invokes incremental SHA-256 sync on every call, so added, edited, or deleted documents stay current automatically without stale results. Your KB does not need to mirror Golden Profile columns.
- **Deterministic Guardrails (`idr_context/policy.py`)**: Enforces `policy.yaml` rules in code—mandatory filters, `denied_columns` stripping, Golden Layer v2 quality floors (`min_completeness`, `exclude_conflicts`, `min_confidence`), k-anonymity bucket suppression (`min_k_anonymity`), and 2-step confirmation tokens for segment materialization.
- **Zero Core Coupling**: `idr_core/` never imports `idr_context/`. The base engine stays completely headless and domain-neutral.

---

## 2. Installation

Install from `main` (includes the `context` extra and `idr-context` entrypoint):

```bash
pip install "sql-identity-resolution[context,duckdb] @ git+https://github.com/anilkulkarni87/sql-identity-oss.git@main"
```

Or from a local editable checkout:

```bash
git clone https://github.com/anilkulkarni87/sql-identity-oss.git
cd sql-identity-oss
pip install -e ".[context,duckdb]"
```

Replace `duckdb` with `snowflake`, `bigquery`, or `databricks` for cloud warehouses.

---

## 3. `idr-context` CLI Reference

All commands support `--json` for agent and script consumption and auto-detect `--platform` when `--db`, `--project`, or `IDR_PLATFORM` is set.

| Command | Purpose | Example |
| :--- | :--- | :--- |
| `idr-context kb ingest <dir>` | Incrementally index Markdown, TXT, YAML, JSON (and optional PDF) files into SQLite FTS5. | `idr-context kb ingest ./examples/context/marketing --json` |
| `idr-context kb search <dir> "<query>"` | Search indexed team playbooks, definitions, and SOPs (auto-syncs edits/deletions first). | `idr-context kb search ./examples/context/marketing "win-back platinum" --json` |
| `idr-context kb list <dir>` | List indexed documents with chunk and character counts. | `idr-context kb list ./examples/context/marketing --json` |
| `idr-context policy init <file>` | Write a starter `policy.yaml` template for your domain. | `idr-context policy init ./my_policy.yaml --domain marketing` |
| `idr-context policy bootstrap <file>` | Generate a `policy.yaml` grounded in live warehouse schemas and PII shielding tags. | `idr-context policy bootstrap ./my_policy.yaml --domain marketing -p duckdb --db demo.duckdb --json` |
| `idr-context policy verify` | Validate `policy.yaml` against live warehouse metadata and Golden Layer v2 tables. | `idr-context policy verify --policy ./my_policy.yaml -p duckdb --db demo.duckdb --json` |
| `idr-context metrics query` | Run Zero-PII, k-anonymized cohort aggregations with policy filters applied. | `idr-context metrics query --policy ./my_policy.yaml --dims _entity_kind --metrics entity_count,avg_completeness -p duckdb --db demo.duckdb --json` |
| `idr-context mcp` | Launch the 9-tool governed MCP server (`stdio` default, or `--transport streamable-http`). | `idr-context mcp --context ./examples/context/marketing -p duckdb --db demo.duckdb` |

---

## 4. Exposed MCP Surface (9 Context Tools · 3 Resources · 3 Prompts)

Together with the **39 base MCP tools** in `idr_mcp` (documented in [Interfaces, MCP & dbt](interfaces-and-dbt.md)), the project ships **48 MCP tools total**.

### 9 `idr_context` Tools

| Tool | Purpose |
| :--- | :--- |
| `search_knowledge(query, limit, path_prefix)` | Search team playbooks, brand voice guides, glossaries, and SOPs (auto-synced). |
| `get_knowledge_document(rel_path, max_chars)` | Read a full or bounded document from the team Knowledge Base. |
| `get_policy_summary()` | Inspect active `ContextPolicy` guardrails (filters, quality floors, k-anonymity, aliases). |
| `get_scoped_semantic_catalog(lens_id, max_categorical_values)` | Return the Zero-PII `SemanticCatalog` with `denied_columns` and lens scoping applied. |
| `query_golden_metrics(dimensions, metrics, ...)` | Execute structured Zero-PII cohort analytics enforcing policy filters and k-anonymity. |
| `preview_governed_segment(...)` | Dry-run a segment predicate with deterministic policy filters and quality floors enforced. |
| `materialize_governed_segment(..., dry_run=True, confirmation_token=...)` | Preview or commit a governed segment with 2-step confirmation tokens and policy caps. |
| `resolve_entity_360(identifier_value, identifier_type)` | Look up a resolved entity with PII masking enabled by default and `denied_columns` stripped. |
| `explain_cluster(resolved_id)` | Explain cluster formation with PII masking enabled by default and `denied_columns` stripped. |

### 3 MCP Resources & 3 Workflow Prompts

- **Resources:** `idr://context/policy`, `idr://context/knowledge-index`, `idr://context/semantic-catalog`
- **Prompts:** `build_governed_audience(goal)`, `analyze_cohorts(question)`, `audit_entity_eligibility(identifier_value, identifier_type)`

---

## 5. Connecting Any BYO-Model Client

### Claude Desktop / Cursor (`stdio`)

```json
{
  "mcpServers": {
    "idr-marketing": {
      "command": "idr-context",
      "args": [
        "mcp",
        "--context", "/absolute/path/to/examples/context/marketing",
        "--platform", "duckdb",
        "--db", "/absolute/path/to/warehouse.duckdb"
      ],
      "env": {
        "IDR_PII_ACCESS": "masked"
      }
    }
  }
}
```

### Open WebUI / LibreChat + Local Ollama (`streamable-http`)

```bash
idr-context mcp \
  --context ./examples/context/healthcare \
  --transport streamable-http \
  --platform snowflake
```

Point your client at `http://127.0.0.1:8000/mcp` and select any local Ollama model. Prefer `stdio` for single-user desktop workflows; for shared HTTP exposure, review [Security & Hardening](security.md).

### Python / LangGraph / Custom Agents

```python
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

server = StdioServerParameters(
    command="idr-context",
    args=["mcp", "--context", "./examples/context/marketing", "-p", "duckdb", "--db", "warehouse.duckdb"],
)

async with stdio_client(server) as (read, write):
    async with ClientSession(read, write) as session:
        await session.initialize()
        res = await session.call_tool("query_golden_metrics", {
            "dimensions": ["loyalty_tier"],
            "metrics": ["entity_count", "avg_completeness"],
        })
```

For full walkthroughs and domain starter packs, see [`examples/context/client_recipes.md`](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/examples/context/client_recipes.md) on GitHub.
