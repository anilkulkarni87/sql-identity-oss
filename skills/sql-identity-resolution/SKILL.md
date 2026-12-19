---
name: sql-identity-resolution
description: Headless warehouse-native identity resolution, Golden Layer v2, Zero-PII Semantic Publishing, and Governed Segments CLI/MCP workflow across DuckDB, Snowflake, BigQuery, and Databricks. Use when the user already has raw tables loaded and wants an autonomous agent to securely authenticate (via local default configs or env vars), discover schemas with catalog metadata/tag PII guards, author/validate `idr_config.yaml`, preview `--dry-run` impact, execute `FULL`/`INCR` resolution runs, publish semantic context & segments, audit LLM prompts (`--inspect-prompt`), or steward exclusions, overrides, and lenses.
---

# SQL Identity Resolution (`idr`) — 4-Platform Operator Skill

Drive end-to-end deterministic identity resolution (+ optional `external_edges` from Splink/Zingg/ML pair tables) across **DuckDB, Snowflake, BigQuery, and Databricks** strictly through `idr` CLI commands (or `idr mcp`) on tables the user has already loaded.

---

## 1. Security, Authentication & Isolation Guardrails

### Non-Negotiable Security Rules
1. **Never print, echo, log, or embed secrets.** Do not inspect or output contents of passwords, PATs, OAuth client secrets, private key files, `~/.snowflake/connections.toml`, `~/.databrickscfg`, `~/.dbt/profiles.yml`, or `~/.config/gcloud` JSON files.
2. **Rely on `idr`'s native local credential discovery first** (precedence: `Environment Variables` → `Platform CLI Configs` → `dbt Profiles` → `gcloud ADC` → `Local DuckDB files`):

| Platform | Default Local Config / Auth Mechanism | Recommended Connection Flags | Notes |
|---|---|---|---|
| **DuckDB** | File path (`*.duckdb`) or `IDR_DATABASE` | `-p duckdb --db <path>` | Purely local; zero network/auth required |
| **Snowflake** | `~/.snowflake/connections.toml` (supports `SNOWFLAKE_JWT` key-pair, `role`, `default_connection_name`), `SNOWFLAKE_*` env vars, or dbt profile | `-p snowflake [--connection <name>]` | Use `--connection <name>` (or `IDR_SNOWFLAKE_CONNECTION`) if multiple profiles exist; `connections.toml` takes precedence over stale `~/.dbt/profiles.yml` |
| **BigQuery** | `gcloud auth application-default login` (ADC) + GCP project | `-p bigquery --project <gcp_project> [--location US]` | Or set `IDR_PROJECT` / `GOOGLE_CLOUD_PROJECT`; match `--location` to the region of the user's raw datasets |
| **Databricks** | `~/.databrickscfg` (`[DEFAULT]` or named profile) or `DATABRICKS_HOST` + `DATABRICKS_HTTP_PATH` + `DATABRICKS_TOKEN` / OAuth M2M (`DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`) | `-p databricks [--connection <profile>]` | Use `--connection <profile>` (e.g. `token`) if `[DEFAULT]` omits `http_path`; optionally set `DATABRICKS_CATALOG` for Unity Catalog |

3. **Always isolate staging/test runs when requested:**
   - Set `IDR_SCHEMA_PREFIX=<prefix>_` on every command to redirect `idr_meta`, `idr_work`, and `idr_out` into `<prefix>_idr_meta`, `<prefix>_idr_work`, `<prefix>_idr_out` without touching existing tables.
   - When using `IDR_SCHEMA_PREFIX` on BigQuery, omit default `--dataset idr_out` / `--meta-dataset idr_meta` / `--work-dataset idr_work` flags (only pass explicit `--dataset` names if overriding them directly).
4. **Prevent destructive accidents:**
   - **Never run `idr init --reset`** against an existing environment without explicit user confirmation (it drops and recreates `idr_*` metadata/output tables). Use `idr init --json` without `--reset` to initialize safely/idempotently.
   - **Always run `--dry-run`** before committing risky rule changes (`idr run --config idr_config.yaml --dry-run --json`) and before purging data (`idr privacy forget ... --dry-run`).

---

## 2. Autonomous End-to-End CLI Workflow

Store connection args cleanly in your command pattern (abbreviated `<CONN>` below = e.g. `-p snowflake --connection default`, `-p bigquery --project my-proj --location US`, `-p databricks --connection token`, or `-p duckdb --db path.duckdb`).

### Step 0: Self-Discover Live Capabilities
Inspect the live CLI option schemas, valid survivorship strategies, YAML `config_schema`, and recommended workflows before generating config:
```bash
idr capabilities --json
```

### Step 1: Initialize Metadata & Discover User Tables
```bash
# Safe idempotent init (omit --reset unless starting a fresh scratch schema)
idr init <CONN> --json

# Discover user tables (excludes idr_* system schemas by default)
idr discover tables <CONN> [--schema <raw_schema>] --json

# Inspect exact column names and SQL types per candidate table
idr discover columns <table> <CONN> --json
```

### Step 2: Author, Validate, Preview & Apply Configuration
You can either author `idr_config.yaml` directly from `capabilities --json` (`config_schema`) or auto-generate a starting draft:
- **Zero-PII AI Draft (optional):** `idr ai generate-config <CONN> [--schema <raw_schema>] -o idr_config.yaml --reasoning-out report.json`
- **Statistical Bootstrap Draft (optional):** `idr bootstrap <CONN> [--schema <raw_schema>] -o idr_config.yaml --json`

#### Verified `idr_config.yaml` Template
```yaml
sources:
  - id: crm                              # Short SQL identifier; engine builds entity_key as "crm:<key>"
    table: raw_schema.raw_crm            # FQN matching `idr discover tables`
    entity_type: PRIMARY                 # PRIMARY (profiled subject) | EVENT (linked child record)
    entity_kind: person                  # Domain isolation scope (default: person)
    entity_key: customer_id              # Raw column or SQL expression (NEVER pre-prefix with 'crm:')
    watermark_column: updated_at         # Monotonic column for INCR mode
    identifiers:
      - type: EMAIL
        expr: email
      - type: PHONE
        expr: phone
    attributes:
      - name: first_name
        expr: first_name
      - name: last_name
        expr: last_name
      - name: email
        expr: email
      - name: phone
        expr: phone
      - name: loyalty_score              # Cross-source types (e.g. INT vs DOUBLE) reconcile automatically
        expr: loyalty_score
      - name: updated_at                 # Shared alias allows RECENCY across crm.updated_at & ecom.modified_at
        expr: updated_at

  - id: ecom
    table: raw_schema.raw_ecom
    entity_type: PRIMARY
    entity_key: account_id
    watermark_column: modified_at
    identifiers:
      - type: EMAIL
        expr: user_email
      - type: PHONE
        expr: mobile_phone
    attributes:
      - name: first_name
        expr: given_name
      - name: loyalty_score
        expr: loyalty_score
      - name: updated_at
        expr: modified_at

  - id: orders
    table: raw_schema.raw_orders
    entity_type: EVENT                   # Links to clusters without diluting primary profiles
    entity_key: order_id
    watermark_column: ordered_at
    identifiers:
      - type: EMAIL
        expr: buyer_email
    attributes: []

use_default_exclusions: true

rules:
  - id: r_email
    type: EXACT
    match_keys: [EMAIL]
    canonicalize: EMAIL_STANDARD         # EMAIL_STANDARD | EMAIL_STRIP_PLUS | PHONE_DIGITS | PHONE_US_10 | LOWERCASE | UPPERCASE | ALPHANUMERIC_UPPER | NONE
    max_group_size: 1000
    priority: 1
  - id: r_phone
    type: EXACT
    match_keys: [PHONE]
    canonicalize: PHONE_DIGITS
    max_group_size: 500
    priority: 2

survivorship:
  # Supported strategies from `idr capabilities --json`:
  # RECENCY | PRIORITY | PRIORITY_RECENCY | LATEST_FROM_SOURCE | FREQUENCY |
  # EARLIEST | AGG_MAX | AGG_MIN | AGG_SUM | ANY_TRUE | ALL_TRUE | COLLECT_DISTINCT
  - attribute: first_name
    strategy: PRIORITY
    source_priority: [crm, ecom]
  - attribute: last_name
    strategy: FREQUENCY
  - attribute: email
    strategy: RECENCY
    recency_field: updated_at
  - attribute: phone
    strategy: PRIORITY
    source_priority: [ecom, crm]
  - attribute: loyalty_score
    strategy: RECENCY
    recency_field: updated_at

golden_profile_options:
  emit_provenance: true                  # Materialize idr_out.golden_profile_provenance
  emit_quality: true                     # Materialize idr_out.golden_profile_quality
  lenses: []                             # Optional list of lens IDs for idr_out.golden_profiles_<lens>

activation_delta:
  enabled: true                          # Emit idr_out.identity_activation_delta for downstream Reverse-ETL
  seed_initial_full: true                # Emit NEW rows on initial FULL run
  include_lenses: false
  retention_days: 30
```

Validate, preview without mutating production tables, apply, and verify round-trip export:
```bash
idr config validate -f idr_config.yaml --json
idr run <CONN> --config idr_config.yaml --dry-run --json
idr config apply <CONN> -f idr_config.yaml --json
idr config export <CONN> --json
```

### Step 3: Execute Live Resolution & Materialize Golden Layer v2
```bash
# Initial full build with opt-in provenance, quality, and activation changelog
idr run <CONN> --mode FULL --activation-delta --emit-profile-provenance --emit-profile-quality --json

# Subsequent incremental runs
idr run <CONN> --mode INCR --activation-delta --emit-profile-provenance --emit-profile-quality --json
```

### Step 4: Inspect Telemetry, Clusters & Golden Profiles
```bash
idr runs list <CONN> --limit 10 --json
idr runs get <run_id> <CONN> --json
idr runs delta <CONN> [--run-id <run_id>] --json

idr clusters list <CONN> --min-size 2 --limit 25 --json
idr clusters search "<email_or_key>" <CONN> --json
idr clusters get <resolved_id> <CONN> --json

idr profiles get <resolved_id> <CONN> --json
idr profiles quality <CONN> --conflicts-only --limit 25 --json
```

### Step 5: Stewardship Loop (Exclusions, Overrides & Multi-Lens Graphs)
Look for oversized clusters (`subject_fanout >= 4`, `conflicting_attributes` spike) or false positives:
```bash
# 1. Suppress a toxic/shared identifier (EXACT or LIKE)
idr exclusions add <CONN> --type EMAIL --pattern "support@company.com" --match-type EXACT --reason "Shared support inbox" --json
idr exclusions list <CONN> --json

# 2. Enforce a manual pair override (DO_NOT_LINK, FORCE_LINK, or ISOLATE)
idr overrides add <CONN> --type DO_NOT_LINK --entity-a "crm:C1" --entity-b "crm:C2" --reason "Distinct individuals" --json
idr overrides list <CONN> --json

# 3. Optional: ingest BYO scored pair tables (Splink / Zingg / ML) & slice with Lenses
idr external-edges add ml_pairs <CONN> --table ml.scored_pairs --left-key id_l --right-key id_r --min-score 0.85 --json
idr lenses create email_only <CONN> --include EMAIL [--min-edge-score 0.90] --json
idr run <CONN> --mode FULL --activation-delta --emit-profile-provenance --emit-profile-quality --json
idr lenses diff default email_only <CONN> --json
```

### Step 6: Publish Zero-PII Semantic Context & Materialize Governed Segments
Works across **any** domain (`patient`/`provider`, `organization`/`supplier`, `person`, `product`, etc.) via `entity_kind`:
```bash
# 1. Inspect the Zero-PII semantic catalog over Golden Layer v2 (auto-excludes identifiers, PHI/PII, and high-cardinality text)
idr semantic inspect <CONN> --json

# 2. Export Snowflake Semantic View YAML, Databricks Metric View YAML, dbt schema+metrics YAML, or JSON manifest
idr semantic export <CONN> --format snowflake --schema idr_out --output golden_semantic_view.yaml --json
idr semantic export <CONN> --format databricks --catalog main --schema idr_out --output metric_view.yaml --json
idr semantic export <CONN> --format dbt --output ./dbt_models --json

# 3. Preview or apply warehouse COMMENT / SET OPTIONS metadata directly on idr_out.golden_profiles
idr semantic publish <CONN> --json
idr semantic publish <CONN> --apply-comments --json

# 4. Propose segments with Zero-PII AI (+ live dry-run counts), or define/preview/materialize governed segments
idr segments suggest <CONN> --goal "High-completeness records in target tier without survivorship conflicts" --json
idr segments create target_cohort <CONN> --name "Target Cohort" --filter "tier = 'GOLD'" --min-completeness 0.7 --exclude-conflicts --min-confidence 0.8 --json
idr segments preview target_cohort <CONN> --json
idr segments materialize target_cohort <CONN> --json
idr segments list <CONN> --json
```

### Step 7: AI Stewardship, Metadata PII Guards & Prompt Inspection
- **Catalog Metadata & Tag Ingestion (`v0.8.0`)**: `idr discover columns`, `idr ai generate-config`, and `idr semantic inspect` automatically extract column/table `COMMENT` descriptions and governance tags across all 4 engines (**DuckDB** comments, **BigQuery** `policy_tag:*` & table labels, **Snowflake** `TAG_REFERENCES`, **Databricks** UC `column_tags`) with zero-fail restricted-role fallbacks.
  - `idr ai generate-config` infers `hint_entity_kind` from table metadata/tags and rejects masked/redacted/deprecated columns or columns with `>= 50%` mask sentinels (`***MASKED***`, `REDACTED`) as deterministic match keys.
  - `idr semantic inspect` inherits source column descriptions & tags onto `golden_profiles` attributes so opaque PII/PHI columns (`attr_99` tagged PHI/confidential) are excluded from `top_values` and AI context.
- **Exact Cross-Warehouse Prompt Inspection & Evals**:
```bash
# Audit exact masked prompt text & SHA-256 hash without calling an LLM
idr explain <resolved_id> <CONN> --inspect-prompt
idr triage <CONN> --inspect-prompt

# Run 6 offline prompt-contract & cross-warehouse policy-equivalence checks ($0)
idr ai eval --json
```
Nested JSON payloads are recursively masked and warehouse-specific mask sentinels (`***MASKED***`, `[REDACTED]`, `REDACTED`) normalize to `<MASKED>` before prompt hashing (`prompt_sha256`).

---

## 3. Platform Notes & Agent Guardrails (Verified Live Across All 4 Warehouses)

- **Separate `stdout` vs `stderr` when parsing JSON:** `idr ... --json` routes connection banners, `INFO` stage logs, and progress output to `stderr` so `stdout` is pure JSON. When executing in shell wrappers that merge streams, read `stdout` separately or parse from the JSON payload start.
- **Entity key formatting:** Define `sources[].entity_key` as the raw table key expression (e.g. `customer_id`). The engine automatically prefixes `<source_id>:<key>` (`crm:C1`) across cluster memberships, overrides, and profiles.
- **Cross-source types & recency attributes:** Mixed numeric (`INT`/`INT64` + `DOUBLE`/`FLOAT64`) or temporal (`DATE` + `TIMESTAMP`) source columns are automatically reconciled across `UNION ALL`. Mapping a helper `updated_at` attribute across sources for `RECENCY` works cleanly; `preflight` will emit an informational warning that `updated_at` has no survivorship rule of its own (expected when omitted from `golden_profiles`).
- **Cloud latency & concurrency:**
  - **BigQuery:** Match `--location` (`US`, `EU`, etc.) to the raw datasets; DDL-heavy steps (`init`, `FULL`) typically take `1–4 minutes`.
  - **Databricks:** Run read-only CLI inspection commands (`runs delta`, `clusters list`, `profiles quality`) **sequentially**, not in parallel, to avoid transient SQL Connector Thrift contention; allow `2–3 minutes` for `init` / warehouse cold starts.
  - **Snowflake:** `golden_profiles` automatically casts survivorship results to native Snowflake scalar columns (`VARCHAR`, `FLOAT`, `TIMESTAMP_NTZ`).

---

## 4. MCP Server & Governed `dbt_idr` Handoff

- **Start FastMCP Server (39 base tools + 9 `idr_context` tools = 48 total):** `idr mcp` (stdio) or `IDR_MCP_TRANSPORT=streamable-http idr mcp` (`idr-context mcp --context <dir>` for the governed domain-context wrapper).
  - Use `resolve_entity_360` / `get_golden_profile` / `get_triage_queue` / `run_tiered_triage` / `explain_cluster_bridge` / `get_activation_delta`, plus `get_semantic_catalog` / `export_semantic_spec` / `suggest_segments` / `preview_segment` / `materialize_segment`.
  - Destructive MCP tools (`forget_entity_identity`, `manage_identity_override`) require 2-step confirmation tokens (`idr_conf_...`) after `dry_run=True`.
- **Export pure-Jinja `dbt_idr` seeds:**
  ```bash
  idr config export-dbt --file idr_config.yaml --output-dir dbt_idr/seeds
  # or from live metadata: idr dbt export <CONN> --output-dir dbt_idr/seeds
  ```
