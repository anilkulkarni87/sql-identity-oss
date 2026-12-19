# Connecting Any LLM Client to `idr-context` (BYO-Model / "Works Where You Work")

`idr-context` separates **unconstrained domain knowledge** (playbooks, brand voice, SOPs) from **deterministic SQL guardrails** (`policy.yaml`, `SemanticCatalog`, k-anonymity, and 2-step confirmation tokens). Connect any MCP-compatible client—no custom chat harness required.

---

## 1. Verify Locally in 30 Seconds ($0, No LLM Needed)

```bash
# 1. Index your team's Knowledge Base (Markdown, TXT, YAML, JSON, optional PDF)
idr-context kb ingest ./examples/context/marketing --json
idr-context kb search ./examples/context/marketing "win-back platinum tone" --json

# 2. Verify optional deterministic policy against your warehouse Golden Layer
idr-context policy verify \
  --policy ./examples/context/marketing/policy.yaml \
  --platform duckdb --db warehouse.duckdb --json

# 3. Run a k-anonymized, policy-enforced cohort query directly
idr-context metrics query \
  --policy ./examples/context/marketing/policy.yaml \
  --dims loyalty_tier \
  --metrics entity_count,avg_completeness,conflict_rate \
  --platform duckdb --db warehouse.duckdb --json
```

---

## 2. Claude Desktop / Cursor (`stdio` MCP)

Add to `claude_desktop_config.json` or `.cursor/mcp.json`:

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

---

## 3. Open WebUI / LibreChat + Local Ollama (Air-Gapped BYO-Model)

1. Start the Streamable HTTP MCP server:
   ```bash
   idr-context mcp \
     --context ./examples/context/healthcare \
     --transport streamable-http \
     --platform snowflake
   ```
2. Point Open WebUI / LibreChat at the MCP server URL (`http://127.0.0.1:8000/mcp`) and select any local Ollama model (e.g., `qwen2.5`, `llama3.3`). Every segment preview, cohort query, and materialization stays governed by `PolicyEnforcer`.

---

## 4. Python / LangGraph / Custom Agents

Use the official Python `mcp` client to attach `idr-context mcp` tools into any LangGraph, PydanticAI, or OpenAI Agents SDK workflow:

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
        tools = await session.list_tools()
        res = await session.call_tool("query_golden_metrics", {
            "dimensions": ["loyalty_tier"],
            "metrics": ["entity_count", "avg_completeness"],
        })
```
