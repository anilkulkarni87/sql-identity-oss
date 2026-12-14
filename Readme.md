# 🔗 SQL Identity Resolution

[![Tests](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml/badge.svg)](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml)
[![Docs](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/pages.yml/badge.svg)](https://anilkulkarni87.github.io/sql-identity-oss/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![GitHub stars](https://img.shields.io/github/stars/anilkulkarni87/sql-identity-oss?style=social)](https://github.com/anilkulkarni87/sql-identity-oss/stargazers)

[![Snowflake](https://img.shields.io/badge/Snowflake-✓-29B5E8?logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![BigQuery](https://img.shields.io/badge/BigQuery-✓-4285F4?logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![Databricks](https://img.shields.io/badge/Databricks-✓-FF3621?logo=databricks&logoColor=white)](https://databricks.com/)
[![DuckDB](https://img.shields.io/badge/DuckDB-✓-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

**Headless, warehouse-native entity resolution** for modern data warehouses. Unify entities across any domain—customers, patients & providers, B2B organizations, suppliers, or financial accounts—via CLI, Python, dbt, FastAPI, or Remote MCP (`/mcp`), with an optional Workbench UI. **Zero data movement. 100% SQL-auditable.**

## ⚡ 60-Second Demo

```bash
# Install pre-built wheel from GitHub Releases (includes bundled Web UI)
pip install "sql-identity-resolution[duckdb,api,mcp] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.8.0/sql_identity_resolution-0.8.0-py3-none-any.whl"
# Or install headless CLI directly from GitHub source:
# pip install "sql-identity-resolution[duckdb] @ git+https://github.com/anilkulkarni87/sql-identity-oss.git@main"
idr quickstart
```

That's it! The engine will:
1. Generate **10,000 synthetic records**
2. Initialize a local DuckDB warehouse
3. Run the 8-stage resolution pipeline
4. Output identity clusters, golden profiles, and statistics

## 🎯 Why SQL Identity Resolution?

| Challenge | Our Solution |
|-----------|--------------|
| **Expensive CDPs** | Open source, runs natively inside your warehouse |
| **Black-box ML** | Deterministic SQL rules + BYO scored `external_edges`, full provenance |
| **Vendor lock-in** | Identical SQL semantics across DuckDB, Snowflake, BigQuery, Databricks |
| **Cross-domain rigidity** | Domain-neutral `entity_kind` isolation for retail, health, B2B, finance |

## ✨ Key Features (`v0.8.0`)

- **Unified Core Package (`v0.8.0`)** — Headless-first execution via `idr_core`, full-parity CLI (`--json`), Python SDK, `dbt_idr`, FastAPI (66 endpoints), and Remote `/mcp`.
- **🏆 Golden Layer v2** — Consolidated `idr_out.golden_profiles` with per-attribute lineage (`golden_profile_provenance`), completeness & conflict scoring (`golden_profile_quality`), cross-source type reconciliation (`UNION ALL` widening + native Snowflake scalar casting), and lens-scoped profiles (`golden_profiles_<lens>`).
- **🧭 Domain-Generic Semantic Publishing & Governed Segments** — Zero-PII `SemanticCatalog` (`idr semantic inspect`) across dynamic `entity_kind`s (`patient`/`provider`, `organization`/`supplier`, `person`), inheriting source catalog `COMMENT` & governance tags (`policy_tags`, `TAG_REFERENCES`, UC `column_tags`); native exports (`idr semantic export`) to **Snowflake Semantic Views**, **Databricks Metric Views**, **dbt + MetricFlow**, and JSON manifests; warehouse `COMMENT` / `SET OPTIONS` publishing; read-only SQL validated segments (`idr segments create|preview|materialize`) with quality/confidence gates and Zero-PII AI discovery (`idr segments suggest`).
- **🖥️ Full-Parity CLI & Autonomous 4-Platform Agent Skill** — Complete `--json` CLI coverage (`discover`, `clusters`, `profiles`, `overrides`, `exclusions`, `runs`, `lenses`, `semantic`, `segments`, `capabilities`), `idr ai eval` offline/live prompt contract benchmarks, and a live-verified agent runbook in [SKILL.md](skills/sql-identity-resolution/SKILL.md).
- **🤖 38-Tool Agent-Native MCP Server & Zero-PII AI Architect** — 38 MCP tools + `/mcp` Streamable HTTP (`resolve_entity_360`, `get_semantic_catalog`, `export_semantic_spec`, `suggest_segments`, `preview_segment`, `materialize_segment`, `forget_entity_identity` with 2-step confirmation tokens), built-in **AI Copilot (`⌘K`)**, **AI Suggest Config** (5-step SSE), and **Closed-Loop Dry-Run AI Graph Critique**.
- **🎨 Daylight / Dark Workbench (`idr ui`)** — 4-tab Identity Studio, `Run Pipeline` slide-over drawer, 7:5 Cytoscape Explorer with Multi-Lens diff & GDPR Forget, and the new **Semantic & Segments** (`/semantic`) workbench.
- **🎯 Confidence Scoring, Lenses & Event Webhooks** — Continuous cluster confidence (`0.0–1.0`), policy-scoped lenses (`strict_person`, `household`, `org_parent`), opt-in `identity_activation_delta`, ephemeral `--dry-run`, config rollback, and HMAC-signed webhooks.

See [Semantic Publishing & Governed Segments](docs/semantic-and-segments.md), [PII-safe AI configuration and review](docs/ai-configuration-and-review.md), [engine safeguards](docs/engine-safeguards.md), and [output previews and repeatable acceptance checks](docs/output-previews-and-evaluation.md).

## 📊 Architecture

```mermaid
graph LR
    subgraph Sources
        S1["CRM / EHR / ERP"]
        S2["Transactions / Claims"]
        S3["Events / Telemetry"]
    end

    subgraph "IDR Engine (8 Stages)"
        Core["Extraction & Canonicalizers"]
        Graph["Star Graph + Overrides + LP"]
        GL2["Golden Layer v2 (Provenance & Quality)"]
        Sem["Semantic Catalog & Governed Segments"]
    end

    subgraph "Interfaces"
        CLI["CLI (--json) & SKILL.md"]
        API["REST API & Workbench UI"]
        MCP["38-Tool MCP (/mcp)"]
        BI["Snowflake / Databricks / dbt"]
    end

    S1 --> Core
    S2 --> Core
    S3 --> Core
    Core --> Graph --> GL2 --> Sem
    Sem --> CLI
    Sem --> API
    Sem --> MCP
    Sem --> BI
```

### 🤖 3-Tier Zero-PII Agentic Architecture

Go from raw warehouse tables to a configured, measured identity graph—and audit borderline clusters without shipping raw PII outside your warehouse:

```mermaid
flowchart LR
    T["Raw Warehouse Tables<br/>(DuckDB · Snowflake · BigQuery · Databricks)"] --> CFG["Zero-PII AI Config<br/>Schema & overlap profiling"]
    CFG --> DR["Isolated Dry Run<br/>Counterfactual diff & circuit breakers"]
    DR --> T0["Tier 0: SQL Structural Filter<br/>$0 · Zero PII<br/>(confidence_score & subject_fanout)"]
    T0 -->|"90–98% healthy"| OK["Golden Layer v2 + Semantic Context"]
    T0 -->|"2–10% borderline"| T1["Tier 1: Fast / Local / Warehouse AI<br/>(Cortex · ai_query · BQ ML · Ollama · BYOK)"]
    T1 -->|"Uncertain verdict"| T2["Tier 2: Optional Frontier Escalation"]
    T1 --> H["Human / Agent Approval<br/>(UI 1-Click · CLI · MCP Token)"]
    T2 --> H
    H --> OVR["idr_meta.identity_override"]
```

## 🚀 Getting Started

### Option 1: CLI (Humans & Autonomous Agents)

The `idr` CLI supports structured `--json` output across every setup, pipeline, exploration, stewardship, semantic, and segment command (`idr capabilities --json` prints the full agent schema):

```bash
# 1. Initialize metadata & output schemas
idr init -p [duckdb|bigquery|snowflake|databricks] --db demo.duckdb

# 2. Apply YAML config & run Golden Layer v2 (with provenance + quality)
idr config apply -p [platform] --db demo.duckdb --file examples/config_retail.yaml
idr run -p [platform] --db demo.duckdb --mode FULL \
  --emit-profile-provenance --emit-profile-quality --json

# 3. Inspect Zero-PII semantic catalog, export platform views, and materialize a segment
idr semantic inspect -p [platform] --db demo.duckdb --json
idr semantic export -p [platform] --db demo.duckdb --format snowflake -o semantic_view.yaml --json
idr segments suggest -p [platform] --db demo.duckdb --goal "High-completeness entities without conflicts" --json
idr segments materialize <segment_id> -p [platform] --db demo.duckdb --json

# 4. Launch Interactive Web UI + API (includes Semantic & Segments workbench)
idr ui --db demo.duckdb
```

### Option 2: AI Agent (MCP) & Local Ollama / BYOK / Prompt Evals

Enable your AI assistant (Antigravity, Codex, Cursor, Claude) via the 38-tool FastMCP server, or run prompt contracts & built-in AI triage:

```bash
# Prompt contract & cross-warehouse policy-equivalence benchmark ($0 offline + optional live cloud benchmark)
idr ai eval --json

# Inspect exact masked prompt text & SHA-256 without invoking an LLM (normalizes sentinels to <MASKED>)
idr explain <resolved_id> --db my_warehouse.duckdb --inspect-prompt
idr triage --db my_warehouse.duckdb --inspect-prompt

# Local Ollama AI assistant (zero data movement)
ollama pull llama3.2
idr ai test --provider ollama --model llama3.2
idr explain <resolved_id> --db my_warehouse.duckdb
idr triage --db my_warehouse.duckdb

# Start MCP Server (stdio or streamable-http)
export IDR_PLATFORM=duckdb
export IDR_DATABASE=./my_data.duckdb
idr mcp
```

See [MCP Documentation](idr_mcp/README.md) or [Interfaces & MCP Guide](docs/interfaces-and-dbt.md#4-fastmcp-server-for-ai-agents-idr-mcp) for Antigravity, Codex, Cursor, and Claude setup guides.

### Option 3: Web UI (`idr ui`)

Launch the full-stack Web UI and FastAPI backend with a single command (opens `http://127.0.0.1:8000` automatically):

```bash
idr ui --db demo.duckdb --port 8000   # UI + API + /mcp
idr serve --port 8000                 # Headless API + /mcp only
```

For frontend UI development (`http://localhost:3000` proxying `/api` to `:8000`):
```bash
idr serve --reload
cd idr_ui && npm run dev
# Rebuild bundled static UI served by `idr ui`:
cd idr_ui && npm run build && rm -rf ../idr_api/static/* && cp -R dist/* ../idr_api/static/
```

Open API docs at `http://localhost:8000/docs`, or run via Docker:
```bash
docker compose up --build
# Production pinned-image stack:
cp .env.example .env && docker compose -f docker-compose.prod.yml --env-file .env up -d
```

## 🏭 Industry Templates & Domain Isolation

Pre-built configurations for common use cases (and custom domain isolation via `entity_kind` + `issuer`):

| Template | Use Case | Identifiers |
|----------|----------|-------------|
| [Retail](examples/templates/retail/) | Customer & loyalty resolution | email, phone, loyalty_id, address |
| [Healthcare](examples/templates/healthcare/) | Patient & provider matching | MRN (facility-scoped), SSN, NPI |
| [Financial](examples/templates/financial/) | Counterparty & account linking | account_id, email, SSN |
| [B2B SaaS](examples/templates/b2b_saas/) | Organization & lead deduplication | email, domain, EIN, company_name |

## 🧪 Testing & Production Benchmarks

- **Live Benchmarks (6.3M Entities, 15 Source Tables → 5.38M Edges → 1.54M Clusters)**:
  - **DuckDB (Local)**: **94s (1.6 min)** (~67,000 entities/sec)
  - **Snowflake**: **170s (2.8 min)** (~37,000 entities/sec)
  - **Databricks SQL Warehouse**: **296s (4.9 min)** (~21,300 entities/sec)
  - **Google BigQuery (Serverless)**: **306s (5.1 min)** (~20,600 entities/sec)
  - Detailed stage-by-stage breakdown in [Supported Warehouses & Production Benchmarks](docs/warehouses-and-schema.md#5-production-benchmarks-real-world-runtimes).

```bash
pytest -q                              # Full multi-dialect unit & integration suite
pytest tests/test_cloud_dialects_live.py -v  # Opt-in live cloud tests (when creds set)
```

See [Concepts & Architecture](docs/concepts-and-architecture.md), [Semantic Publishing & Governed Segments](docs/semantic-and-segments.md), and the [Downstream Consumption & Reverse-ETL SQL Cookbook](docs/getting-started.md#4-downstream-consumption--reverse-etl-sql-cookbook).

## 🤝 Contributing

We welcome contributions! See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

```bash
pip install -e ".[dev,duckdb]"
pre-commit install
ruff check .
```

## 📜 License

Apache 2.0 — see [LICENSE](LICENSE)

---

<p align="center">
  <b>⭐ Star this repo if you find it useful!</b>
</p>
