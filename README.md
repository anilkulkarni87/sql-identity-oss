# 🔗 SQL Identity Resolution

[![Tests](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml/badge.svg)](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/test.yml)
[![Docs](https://github.com/anilkulkarni87/sql-identity-oss/actions/workflows/pages.yml/badge.svg)](https://anilkulkarni87.github.io/sql-identity-oss/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![GitHub stars](https://img.shields.io/github/stars/anilkulkarni87/sql-identity-oss?style=social)](https://github.com/anilkulkarni87/sql-identity-oss/stargazers)

[![Snowflake](https://img.shields.io/badge/Snowflake-✓-29B5E8?logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![BigQuery](https://img.shields.io/badge/BigQuery-✓-4285F4?logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![Databricks](https://img.shields.io/badge/Databricks-✓-FF3621?logo=databricks&logoColor=white)](https://databricks.com/)
[![DuckDB](https://img.shields.io/badge/DuckDB-✓-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

**Resolve duplicate entities and publish governed golden profiles inside your own SQL warehouse — zero data movement, zero black-box ML, 100% SQL-auditable.**

Run deterministically (plus optional Splink/ML `external_edges`) across **DuckDB, Snowflake, BigQuery, and Databricks** via CLI (`--json`), Python, dbt, FastAPI, Web UI, or MCP (`48` agent tools with `idr_context`).

---

## 🧪 Test on Your Own Data in 3 Minutes

Install the pre-built **`v0.9.0` wheel** from GitHub Releases (swap `duckdb` for `snowflake`, `bigquery`, `databricks`, or `all`):

```bash
pip install "sql-identity-resolution[duckdb,api,mcp,context] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.9.0/sql_identity_resolution-0.9.0-py3-none-any.whl"
```

### Track A — Local CSV / Parquet Files (Zero Cloud Access Needed)

```bash
# 1. Load 2+ of your own extracts into a local DuckDB database (no extra CLI required)
python -c "import duckdb; con = duckdb.connect('my_data.duckdb'); con.execute(\"CREATE TABLE crm AS SELECT * FROM 'crm.csv'; CREATE TABLE orders AS SELECT * FROM 'orders.csv'\")"

# 2. Auto-profile your schema, resolve, and open the populated Explorer UI
idr init --db my_data.duckdb
idr bootstrap --db my_data.duckdb -o idr_config.yaml --apply
idr run --db my_data.duckdb --mode FULL --emit-profile-provenance --emit-profile-quality
idr ui --db my_data.duckdb
```

### Track B — Isolated Warehouse POC (Snowflake · BigQuery · Databricks)

Uses your existing local credentials (`~/.snowflake/connections.toml`, `gcloud` ADC, `~/.databrickscfg`, or `~/.dbt/profiles.yml`). `IDR_SCHEMA_PREFIX=idr_poc_` isolates every metadata/work/out schema so **production is never touched**.

```bash
export IDR_SCHEMA_PREFIX=idr_poc_
idr init -p snowflake
idr doctor -p snowflake
idr bootstrap -p snowflake --schema YOUR_RAW_SCHEMA -o idr_config.yaml
idr run -p snowflake --config idr_config.yaml --mode FULL --dry-run
```

*(Replace `snowflake` with `bigquery --project <your-project>` or `databricks`. Full guide + 60-second sanity-check SQL: [Try on Your Own Data](docs/try-on-your-own-data.md).)*

### Track C — Let Your AI Coding Agent Run It (Claude Code · Cursor · Codex · Antigravity)

Attach [`SKILL.md`](skills/sql-identity-resolution/SKILL.md) (or start the MCP server with `idr mcp`), then paste this prompt:

> *"Using the `sql-identity-resolution` skill (or `idr` CLI with `--json`), run an isolated POC on schema `YOUR_RAW_SCHEMA` with `IDR_SCHEMA_PREFIX=idr_poc_`. Discover tables & columns, generate and validate `idr_config.yaml`, run `--dry-run` first, and summarize cluster sizes, skipped groups, and over-merge risks before running live."*

### Track D — No Data Handy? 30-Second Synthetic Demo

```bash
idr demo --rows 10000   # Generates 10K synthetic records, resolves, and opens Explorer UI
# Or headless CLI only:
# idr quickstart --rows 10000 --output demo.duckdb
```

---

## 🎯 Why SQL Identity Resolution?

| Challenge | Our Solution |
|-----------|--------------|
| **Expensive CDPs** | Open source (Apache 2.0), runs natively inside your warehouse |
| **Black-box ML** | Deterministic SQL rules + BYO scored `external_edges` (Splink, TF-IDF, Zingg), full provenance |
| **Vendor lock-in** | Identical SQL semantics across DuckDB, Snowflake, BigQuery, Databricks |
| **Cross-domain rigidity** | Domain-neutral `entity_kind` isolation for retail, healthcare, B2B, finance, and products |

## 🔎 What Happens After Your First Run?

1. **Sanity-check clusters & quality**: Query `idr_out.identity_clusters_current`, `idr_out.skipped_identifier_groups`, and `idr_out.golden_profile_quality`—or run `idr profiles quality --conflicts-only --json`.
2. **Explore visually & steward merges**: Launch `idr ui --db my_data.duckdb` for the Cytoscape Graph Explorer, Multi-Lens diff, manual overrides (`FORCE_LINK`, `DO_NOT_LINK`, `ISOLATE`), and GDPR erasure.
3. **Publish semantic views & governed segments**: Run `idr semantic export --format snowflake|databricks|dbt` and `idr segments materialize <id>`.
4. **Connect AI agents safely**: Run `idr mcp` (39 base tools) or `idr-context mcp` (+9 KB/policy/k-anonymity tools) with PII masking enabled by default.

## 📊 Architecture

```mermaid
graph LR
    subgraph Sources
        S1["CRM / EHR / ERP"]
        S2["Transactions / Claims"]
        S3["Events / Telemetry"]
    end

    subgraph "IDR Engine (6 Core Stages + Lenses)"
        Core["Extraction & Canonicalizers"]
        Graph["Star Graph + Overrides + LP"]
        GL2["Golden Layer v2 (Provenance & Quality)"]
        Sem["Semantic Catalog & Governed Segments"]
    end

    subgraph "Interfaces"
        CLI["CLI (--json) & SKILL.md"]
        API["REST API & Workbench UI"]
        MCP["39 Base + 9 idr_context MCP Tools"]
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

### Zero-PII 3-Tier Agentic Review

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

## ✨ Capabilities Overview (`v0.9.0`)

- **Core Engine (`idr_core`)** — Anchor-based star-graph edges ($O(N)$), iterative pure-SQL Label Propagation (zero recursive CTEs), cross-run `resolved_id` stabilization & crosswalk, `external_edges` ingestion, Multi-Lens views, and opt-in `identity_activation_delta`.
- **Golden Layer v2** — `idr_out.golden_profiles` with per-attribute lineage (`golden_profile_provenance`), completeness & conflict scoring (`golden_profile_quality`), cross-source type reconciliation, and lens-scoped profiles.
- **Semantic Publishing & Governed Segments** — Zero-PII `SemanticCatalog` inheriting catalog `COMMENT` & governance tags; native exports to **Snowflake Semantic Views**, **Databricks Metric Views**, **dbt + MetricFlow**, and JSON manifests; validated read-only SQL segments (`idr segments`).
- **Governed Domain Context (`idr_context`)** — Optional wrapper pairing SQLite FTS5 team playbooks with deterministic `policy.yaml` guardrails, 4-dialect k-anonymized `query_golden_metrics`, and **9 MCP tools, 3 resources, 3 prompts**. See [Domain Context](docs/domain-context.md) & [Client Recipes](examples/context/client_recipes.md).
- **API, UI, dbt & MCP** — FastAPI (`65` endpoints + `/metrics`), React Workbench UI (`idr ui`), standalone `dbt_idr` package (`idr dbt export`), **39 base MCP tools** (+9 `idr_context` = **48 total**), and full `--json` CLI parity (`idr capabilities --json`, [SKILL.md](skills/sql-identity-resolution/SKILL.md)).

## 🏭 Domain Rule Blueprints (`examples/templates/`)

Start from `idr bootstrap`, then apply the domain-specific rules, `entity_kind` isolation, `issuer` scoping, exclusions, and lenses that auto-profiling cannot infer alone:

| Blueprint | Domain Pattern | Key Rules & Guardrails |
|-----------|----------------|------------------------|
| [Retail](examples/templates/retail/) | Customer & loyalty resolution | `PRIMARY`/`EVENT` split, `strict_person` vs `household` lenses |
| [Healthcare](examples/templates/healthcare/) | Patient & provider matching | `entity_kind: patient`/`provider`, facility-scoped `MRN` via `issuer` |
| [Financial](examples/templates/financial/) | Counterparty & account linking | Strict `SSN` `max_group_size`, KYC-first survivorship priority |
| [B2B SaaS](examples/templates/b2b_saas/) | Organization & lead deduplication | Free email domain exclusions, `contact` vs `organization` lenses |

## 🔐 Security & Compliance Posture

See [SECURITY.md](SECURITY.md) and [docs/security.md](docs/security.md) for the full deployment checklist:
- **Strict OIDC & RBAC:** `PyJWT[crypto]` (`RS256`/JWK) validation, `IDR_ENFORCE_RBAC=true`, `IDR_TRUSTED_PROXIES` CIDR allow-list for Databricks Apps headers, rate limiting, and security response headers.
- **Safe Defaults & Remote MCP:** Compose stacks bind ports to `127.0.0.1` with `IDR_ALLOW_INSECURE_DEV_AUTH=false`. Remote `/mcp` is disabled by default (`IDR_ENABLE_REMOTE_MCP=false`) and strictly scoped per authenticated user.
- **Zero-PII & Fail-Closed RTBF:** Remote LLM endpoints enforce non-optional PII masking + SSRF blocking; `PrivacyManager.forget()` cascades across core, lens, quality/provenance, grouped, segment, and evaluation tables and fails closed on any error.

## 🧪 Benchmarks

### Hybrid Accuracy Suite (Official Public Datasets, DuckDB `1.5.6`)

| Dataset (`entity_kind`) | Matcher | Deterministic SQL F1 (R) | Probabilistic / ML F1 (R) | Hybrid F1 (R) | Precision | Total Runtime |
|---|---|---:|---:|---:|---:|---:|
| **FEBRL4** (`person`, 10K, w/ SSN) | Splink `5.0.0` | 0.9798 (0.9604) | 0.9949 (0.9906) | **0.9982 (0.9972)** | 0.9992 | 0.938s |
| **FEBRL4 No-SSN** (`person`, 10K, CRM) | Splink `5.0.0` | 0.6633 (0.4962) | 0.9825 (0.9672) | **0.9825 (0.9672)** | 0.9983 | 0.766s |
| **FEBRL3 Dedup** (`person`, 5K, w/ SSN) | Splink `5.0.0` | 0.9671 (0.9364) | 0.9937 (0.9882) | **0.9974 (0.9956)** | 0.9992 | 0.543s |
| **FEBRL3 No-SSN** (`person`, 5K, CRM) | Splink `5.0.0` | 0.5411 (0.3709) | 0.9774 (0.9566) | **0.9774 (0.9566)** | 0.9992 | 0.533s |
| **Magellan `Abt-Buy`** (`product`, 2.2K) | TF-IDF (unsupervised) | 0.4990 (0.3488) | 0.5671 (0.4347) | **0.6724 (0.5894)** | 0.7827 | 1.209s |
| **NCVR Temporal** (`person`, **1.33M**, 6-yr drift) | Splink `5.0.0` | 0.7972 (0.6684) | **0.9140** (0.8956) | **0.9126 (0.8981)** | 0.9276 | 57.97s |

Full threshold sweeps, stage timings, and error anatomy: [docs/benchmarks.md](docs/benchmarks.md).

### Live Multi-Warehouse Scale (6.3M Entities, 15 Source Tables → 5.38M Edges → 1.54M Clusters)

- **DuckDB (Local):** **94s (1.6 min)** (~67,000 entities/sec)
- **Snowflake:** **170s (2.8 min)** (~37,000 entities/sec)
- **Databricks SQL Warehouse:** **296s (4.9 min)** (~21,300 entities/sec)
- **Google BigQuery (Serverless):** **306s (5.1 min)** (~20,600 entities/sec)

Detailed stage-by-stage breakdown: [Warehouses, Schema & Benchmarks](docs/warehouses-and-schema.md#5-production-benchmarks-real-world-runtimes).

## 📚 Documentation

- **[Try on Your Own Data](docs/try-on-your-own-data.md)** — Local CSV/Parquet + isolated cloud warehouse POC + sanity-check SQL
- **[Interactive Docs Site](https://anilkulkarni87.github.io/sql-identity-oss/)** — Scale estimator, schema browser, and full guides
- **[Getting Started](docs/getting-started.md)** · **[Concepts & Pipeline](docs/concepts-and-architecture.md)** · **[Config & Lenses](docs/configuration-and-governance.md)** · **[Semantic & Segments](docs/semantic-and-segments.md)** · **[Domain Context](docs/domain-context.md)** · **[MCP Guide](idr_mcp/README.md)** · **[`llms.txt`](docs/llms.txt)**

## 🤝 Contributing

We welcome contributions! See [CONTRIBUTING.md](CONTRIBUTING.md).

```bash
pip install -e ".[all,dev]"
pre-commit install
ruff check . && pytest -q
```

## 📜 License

Apache 2.0 — see [LICENSE](LICENSE)
