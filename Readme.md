# 🔗 SQL Identity Resolution

[![Tests](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml/badge.svg)](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml)
[![Docs](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/pages.yml/badge.svg)](https://anilkulkarni87.github.io/sql-identity-oss/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![GitHub stars](https://img.shields.io/github/stars/anilkulkarni87/sql-identity-oss?style=social)](https://github.com/anilkulkarni87/sql-identity-oss/stargazers)

[![Snowflake](https://img.shields.io/badge/Snowflake-✓-29B5E8?logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![BigQuery](https://img.shields.io/badge/BigQuery-✓-4285F4?logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![Databricks](https://img.shields.io/badge/Databricks-✓-FF3621?logo=databricks&logoColor=white)](https://databricks.com/)
[![DuckDB](https://img.shields.io/badge/DuckDB-✓-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

**Governed identity context for AI agents — warehouse-native, zero-PII, and 100% SQL-auditable.** Unify entities across any domain—customers, patients & providers, B2B organizations, suppliers, or financial accounts—via CLI, Python, dbt, FastAPI, or MCP (`stdio` / opt-in authenticated Streamable HTTP), with an optional Workbench UI and isolated `idr_context` wrapper for team playbooks and k-anonymized analytics. **Zero data movement.**

## ⚡ 60-Second Demo

```bash
# Install pre-built v0.9.0 wheel from GitHub Releases (includes bundled Web UI & idr-context)
pip install "sql-identity-resolution[duckdb,api,mcp,context] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.9.0/sql_identity_resolution-0.9.0-py3-none-any.whl"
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

## ✨ Key Features (`v0.9.0`)

- **Unified Core Package (`v0.9.0`)** — Headless-first execution via `idr_core`, full-parity CLI (`--json`), Python SDK, `dbt_idr`, FastAPI (63 `/api/*` endpoints + `/metrics` + SPA), and opt-in authenticated Remote `/mcp`.
- **🛡️ Governed Domain Context Wrapper (`idr_context`)** — Isolated optional wrapper (`pip install -e '.[context]'`, `idr-context` CLI) pairing an unconstrained team Knowledge Base (SQLite FTS5) with an optional `policy.yaml` (`idr-context policy bootstrap|verify`), 4-dialect k-anonymized `query_golden_metrics`, and a policy-enforcing MCP server (**9 tools, 3 resources, 3 prompts**). See [Client Recipes](examples/context/client_recipes.md).
- **🏆 Golden Layer v2** — Consolidated `idr_out.golden_profiles` with per-attribute lineage (`golden_profile_provenance`), completeness & conflict scoring (`golden_profile_quality`), cross-source type reconciliation (`UNION ALL` widening + native Snowflake scalar casting), and lens-scoped profiles (`golden_profiles_<lens>`).
- **🧭 Domain-Generic Semantic Publishing & Governed Segments** — Zero-PII `SemanticCatalog` (`idr semantic inspect`) across dynamic `entity_kind`s (`patient`/`provider`, `organization`/`supplier`, `person`), inheriting source catalog `COMMENT` & governance tags (`policy_tags`, `TAG_REFERENCES`, UC `column_tags`); native exports (`idr semantic export`) to **Snowflake Semantic Views**, **Databricks Metric Views**, **dbt + MetricFlow**, and JSON manifests; warehouse `COMMENT` / `SET OPTIONS` publishing; read-only SQL validated segments (`idr segments create|preview|materialize`) with quality/confidence gates and Zero-PII AI discovery (`idr segments suggest`).
- **🖥️ Full-Parity CLI & Autonomous 4-Platform Agent Skill** — Complete `--json` CLI coverage (`discover`, `clusters`, `profiles`, `overrides`, `exclusions`, `runs`, `lenses`, `semantic`, `segments`, `capabilities`), `idr ai eval` offline/live prompt contract benchmarks, and a live-verified agent runbook in [SKILL.md](skills/sql-identity-resolution/SKILL.md).
- **🤖 39-Tool Base MCP Server (+9 `idr_context` Tools) & Zero-PII AI Architect** — 39 core MCP tools (`resolve_entity_360`, `get_semantic_catalog`, `export_semantic_spec`, `suggest_segments`, `preview_segment`, `materialize_segment`, `forget_entity_identity` & `manage_identity_override` defaulting to `dry_run=True` with single-use confirmation tokens), built-in **AI Copilot (`⌘K`)**, **AI Suggest Config** (5-step SSE), and **Closed-Loop Dry-Run AI Graph Critique**.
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
        MCP["39-Tool MCP + 9 idr_context Tools"]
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

Enable your AI assistant (Antigravity, Codex, Cursor, Claude, Open WebUI/Ollama) via the 39-tool base FastMCP server or the 9-tool policy-enforcing `idr-context` wrapper (`stdio` default; remote `/mcp` disabled by default behind `IDR_ENABLE_REMOTE_MCP=true` + auth):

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

## 🔐 Security & Compliance Posture

See [SECURITY.md](SECURITY.md) for the full deployment checklist and reporting policy:
- **Auth & Isolation:** PyJWT (`RS256`/JWK) OIDC validation, optional `IDR_TRUSTED_PROXIES` CIDR allowlist for Databricks Apps headers, conditional RBAC (`IDR_ENFORCE_RBAC=true`), and baseline security headers + sliding-window rate limiting.
- **Credential Safety:** `GET /api/setup/discovered-connections` passes through `require_write_access`, allow-lists non-secret fields only, and binds TTL-limited `discovery_id` handles to the requesting user.
- **Safe Defaults & Remote MCP:** All Compose stacks bind published ports to `127.0.0.1` with dev auth off (`IDR_ALLOW_INSECURE_DEV_AUTH=false`). Remote `/mcp` is disabled by default (`IDR_ENABLE_REMOTE_MCP=false`), authenticated via `MCPAuthMiddleware`, and scoped strictly per user.
- **Zero-PII & Fail-Closed RTBF:** Remote LLM endpoints enforce mandatory PII masking plus scheme/metadata/DNS-link-local SSRF blocking; `PrivacyManager.forget()` cascades across core, lens, quality/provenance, grouped, segment, and evaluation tables and fails closed on any error.
- **CI Gates:** Blocking `ruff check .`, `pip-audit`, package smoke tests (`idr` + `idr-context`), and GitHub CodeQL (`python`, `javascript-typescript`).

## 🧪 Testing & Benchmarks

- **Hybrid Accuracy Suite (Official Public Datasets, DuckDB `1.5.6`):**

| Dataset (`entity_kind`) | Matcher | Deterministic SQL F1 (R) | Probabilistic / ML F1 (R) | Hybrid F1 (R) | Precision | Total Runtime |
|---|---|---:|---:|---:|---:|---:|
| **FEBRL4** (`person`, 10K, w/ SSN) | Splink `5.0.0` | 0.9798 (0.9604) | 0.9949 (0.9906) | **0.9982 (0.9972)** | 0.9992 | 0.938s |
| **FEBRL4 No-SSN** (`person`, 10K, CRM) | Splink `5.0.0` | 0.6633 (0.4962) | 0.9825 (0.9672) | **0.9825 (0.9672)** | 0.9983 | 0.766s |
| **FEBRL3 Dedup** (`person`, 5K, w/ SSN) | Splink `5.0.0` | 0.9671 (0.9364) | 0.9937 (0.9882) | **0.9974 (0.9956)** | 0.9992 | 0.543s |
| **FEBRL3 No-SSN** (`person`, 5K, CRM) | Splink `5.0.0` | 0.5411 (0.3709) | 0.9774 (0.9566) | **0.9774 (0.9566)** | 0.9992 | 0.533s |
| **Magellan `Abt-Buy`** (`product`, 2.2K) | TF-IDF (unsupervised) | 0.4990 (0.3488) | 0.5671 (0.4347) | **0.6724 (0.5894)** | 0.7827 | 1.209s |
| **NCVR Temporal** (`person`, **1.33M**, 6-yr drift) | Splink `5.0.0` | 0.7972 (0.6684) | **0.9140** (0.8956) | **0.9126 (0.8981)** | 0.9276 | 57.97s |

  Exact **100% parity** with Splink native clustering on FEBRL4/3, **+17.3 pts F1** over SKU SQL / **+10.5 pts F1** over TF-IDF on `Abt-Buy` (`entity_kind: product`), and **+11.5 pts F1 / +104.7K recovered voters** over deterministic SQL on **1.33M real NCVR voters** (plus `114` fewer FPs than Splink native clustering via `max_degree=5`). Reproduce via [examples/benchmarks/](examples/benchmarks/). Full sweeps, stage timings, and error anatomy in [docs/benchmarks.md](docs/benchmarks.md).

- **Live Scale Benchmarks (6.3M Entities, 15 Source Tables → 5.38M Edges → 1.54M Clusters)**:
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
