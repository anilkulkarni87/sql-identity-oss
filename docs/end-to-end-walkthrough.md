---
title: End-to-End Walkthrough
---

# End-to-End Walkthrough: Raw Records → Golden Profiles → Governed AI Context

This 5-minute walkthrough takes you from zero to resolved entities, quality-checked Golden Profiles, a materialized governed segment, and an MCP-connected team Knowledge Base—all locally inside DuckDB with **zero data movement**.

> **Already have your own tables or CSVs?** Jump to [Try on Your Own Data](try-on-your-own-data.md) to load local CSV/Parquet files or run an isolated `IDR_SCHEMA_PREFIX=idr_poc_` dry run on Snowflake, BigQuery, or Databricks.

---

## Step 1: Install `v0.9.0`

Install the pre-built wheel with DuckDB, Web UI/API, base MCP (`38` tools), and `idr-context` (`9` tools):

```bash
pip install "sql-identity-resolution[duckdb,api,mcp,context] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.9.0/sql_identity_resolution-0.9.0-py3-none-any.whl"
```

---

## Step 2: Generate & Resolve a Sample Dataset

Create a 10,000-row synthetic multi-source retail dataset and run the full 6-stage SQL resolution pipeline:

```bash
idr quickstart --rows 10000 --output demo.duckdb
idr run -p duckdb --db demo.duckdb --mode FULL --emit-profile-provenance --emit-profile-quality
```

This creates `idr_meta`, `idr_work`, and `idr_out` schemas in `demo.duckdb`, builds star-graph edges with anchor stabilization, computes cluster confidence scores, and materializes Golden Profiles along with the opt-in `golden_profile_provenance` and `golden_profile_quality` tables used in Steps 3–5.

> **Want to combine deterministic SQL with probabilistic matching?** See [Benchmarks: Accuracy & Multi-Warehouse Performance](benchmarks.md) to run Splink `5.0.0` or unsupervised TF-IDF into `external_edges` with full clustering parity.

---

## Step 3: Audit Clusters, Quality & Provenance

Inspect resolved clusters and Golden Layer v2 quality metrics directly as JSON:

```bash
# 1. List the largest/multi-record resolved clusters
idr clusters list -p duckdb --db demo.duckdb --min-size 2 --limit 10 --json

# 2. Check Golden Profile completeness and survivorship conflicts
idr profiles quality -p duckdb --db demo.duckdb --conflicts-only --json

# 3. Preview the exact PII-masked prompt for a cluster without calling any LLM
idr explain <resolved_id> -p duckdb --db demo.duckdb --inspect-prompt
```

Optionally launch the interactive Explorer & Identity Studio UI on loopback:

```bash
IDR_DATABASE=demo.duckdb idr ui
```

Open `http://127.0.0.1:8000` to inspect the Cytoscape identity graph, Golden Record provenance, and manual stewardship overrides (`FORCE_LINK`, `DO_NOT_LINK`, `ISOLATE`).

---

## Step 4: Publish Semantic Context & Materialize a Governed Segment

Inspect the Zero-PII Semantic Catalog built over Golden Layer v2, then define, preview, and materialize a quality-gated segment:

```bash
# 1. Inspect Zero-PII entity_kind distributions, attributes, and PII shielding tags
idr semantic inspect -p duckdb --db demo.duckdb --json

# 2. Define a quality-gated segment (adjust predicate to match attributes in your catalog)
idr segments create high_confidence_clean \
  -p duckdb --db demo.duckdb \
  --min-completeness 0.7 \
  --exclude-conflicts \
  --min-confidence 0.8 \
  --json

# 3. Dry-run exclusion breakdown before materializing
idr segments preview high_confidence_clean -p duckdb --db demo.duckdb --json

# 4. Materialize idr_out.segment_high_confidence_clean
idr segments materialize high_confidence_clean -p duckdb --db demo.duckdb --json
```

---

## Step 5: Layer Team Playbooks & Policy with `idr-context`

Attach unconstrained domain knowledge (playbooks, glossaries, SOPs) alongside a deterministic `policy.yaml` so any MCP-compatible LLM client can query cohorts safely:

```bash
# 1. Index a sample team Knowledge Base (SQLite FTS5, incremental SHA-256 sync)
idr-context kb ingest ./examples/context/marketing --json

# 2. Bootstrap a policy grounded in live DuckDB metadata & PII shielding
idr-context policy bootstrap ./my_policy.yaml --domain marketing -p duckdb --db demo.duckdb --json

# 3. Query k-anonymized cohort metrics ($0, no LLM required)
idr-context metrics query \
  --policy ./my_policy.yaml \
  --dims _entity_kind \
  --metrics entity_count,avg_completeness \
  -p duckdb --db demo.duckdb --json
```

To connect **Claude Desktop** or **Cursor**, add the `stdio` MCP server (see [Domain Context & Governed Agent MCP](domain-context.md) for Open WebUI + Ollama and LangGraph recipes):

```json
{
  "mcpServers": {
    "idr-marketing": {
      "command": "idr-context",
      "args": [
        "mcp",
        "--context", "/absolute/path/to/examples/context/marketing",
        "--platform", "duckdb",
        "--db", "/absolute/path/to/demo.duckdb"
      ],
      "env": {
        "IDR_PII_ACCESS": "masked"
      }
    }
  }
}
```

---

## Step 6: Move to Production

- **Run on Snowflake, BigQuery, or Databricks**: [Supported Warehouses & Schema](warehouses-and-schema.md)
- **Harden auth, RBAC, remote `/mcp`, and RTBF**: [Security & Hardening](security.md)
- **Deep-dive into `idr-context` policies & tools**: [Domain Context & Governed Agent MCP](domain-context.md)
- **Automate with FastAPI, MCP, or webhooks**: [Interfaces, API & MCP](interfaces-and-dbt.md)
