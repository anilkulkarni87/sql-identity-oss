---
title: Interfaces, Web UI, API & MCP
---

# Interfaces: CLI, Web UI, FastAPI & MCP Server

`sql-identity-resolution` provides four first-class interfaces that share the exact same underlying metadata model and graph resolution semantics.

---

## 1. Unified CLI Reference (`idr`)

| Command | Description | Example |
| :--- | :--- | :--- |
| `idr quickstart` | Generate synthetic retail data and run a complete local DuckDB resolution pipeline. | `idr quickstart --rows 10000 --output demo.duckdb` |
| `idr ingest` | Load local CSV/Parquet/JSON files into DuckDB (optional `--bootstrap --run`). | `idr ingest crm.csv orders.csv --db demo.duckdb --bootstrap --run` |
| `idr export` | Export `golden_profiles`, `membership`, or `clusters` to CSV or Parquet. | `idr export --db demo.duckdb --out golden.csv` |
| `idr why-not` / `idr why` | Deterministically explain why two entity keys merged (bridge path) or did not merge (gate checklist, PII masked by default). | `idr why-not crm:1 orders:2 --db demo.duckdb --json` |
| `idr diff` | Compare two saved graph membership snapshots (`run_id`, `previous`/`HEAD~1`, `current`). | `idr diff previous current --db demo.duckdb --json` |
| `idr rollback` | Preview or restore membership & clusters to a prior snapshot (`--dry-run`, `--restore-config`). | `idr rollback previous --dry-run --db demo.duckdb` |
| `idr bootstrap` | Auto-profile warehouse tables and synthesize production YAML configuration (`--apply` loads to warehouse). | `idr bootstrap --platform bigquery --schema ecommerce_synth --output idr_config.yaml --apply` |
| `idr doctor` | Run production readiness diagnostics (connectivity, permissions, schemas, watermarks, guardrails). | `idr doctor --platform bigquery --project my-project` |
| `idr evaluate` | Compute Pairwise Precision/Recall/F1 against ground truth or build stratified audit samples (`idr_out.evaluation_sample`). | `idr evaluate --platform bigquery --project my-project` |
| `idr init` | Initialize `idr_meta`, `idr_work`, and `idr_out` schemas and tables (`--reset` recreates them). | `idr init --platform duckdb --db demo.duckdb` |
| `idr config apply` | Compile and load a declarative YAML manifest into `idr_meta.*` and archive a snapshot in `idr_out.config_snapshot`. | `idr config apply --db demo.duckdb --file config.yaml` |
| `idr config history` | List saved configuration snapshots (`config_hash`, timestamp, source/rule/survivorship counts). | `idr config history --db demo.duckdb` |
| `idr config rollback` | Restore `idr_meta.*` to the previous saved snapshot (or a specific `--hash` prefix). | `idr config rollback --db demo.duckdb [--hash a1b2c3d4]` |
| `idr run` | Execute the 6-stage resolution pipeline (+ multi-lens & activation delta) (`--mode FULL\|INCR`, `--dry-run`, `--critique`, `--config <yaml>`, `--emit-profile-provenance`, `--emit-profile-quality`, `--activation-delta`, `--strict`). | `idr run --db demo.duckdb --mode FULL --emit-profile-provenance --emit-profile-quality --json` |
| `idr discover` / `clusters` / `profiles` | Autonomous `--json` warehouse discovery, cluster inspection, and Golden Layer v2 provenance/quality queries. | `idr profiles quality --db demo.duckdb --conflicts-only --json` |
| `idr semantic inspect\|export\|publish` | Build Zero-PII `SemanticCatalog`, export Snowflake/Databricks specs, and push warehouse `COMMENT`/`SET OPTIONS` DDL. | `idr semantic export --db demo.duckdb --format snowflake -o view.yaml --json` |
| `idr segments suggest\|create\|preview\|materialize` | Propose domain segments via Zero-PII AI, validate read-only predicates, preview quality-gate counts, and materialize `idr_out.segment_<id>`. | `idr segments materialize high_value_clean --db demo.duckdb --json` |
| `idr capabilities --json` | Emit compact machine-readable CLI schema, survivorship options, and workflows for AI agents. | `idr capabilities --json` |
| `idr ai generate-config` | Zero-PII AI Rule & Config Generator with live 5-step progress (`--grain`, `--event-policy`, `--system-of-record`, `--goal`). | `idr ai generate-config --db demo.duckdb --grain individual --event-policy bridge -o idr_config.yaml` |
| `idr explain` / `idr triage` | Explain merged clusters or run 3-tier AI triage; pass `--inspect-prompt` to audit exact masked prompts and `prompt_sha256` without calling an LLM. | `idr explain C1 --db demo.duckdb --inspect-prompt` |
| `idr ai eval` | Run 6 offline prompt-contract & cross-warehouse equivalence checks (`$0`) or opt-in `--live` warehouse LLM benchmarks. | `idr ai eval --json` |
| `idr privacy forget` | Execute GDPR/CCPA right-to-be-forgotten erasure by `--entity-key`, `--identifier`, or `--resolved-id`. | `idr privacy forget --db demo.duckdb --entity-key crm:101` |
| `idr ui` / `idr serve` | Launch the FastAPI backend and bundled React Web UI (`http://127.0.0.1:8000`). | `IDR_DATABASE=demo.duckdb idr ui --port 8000` |
| `idr mcp` | Launch the FastMCP server for Claude Desktop, Cursor, and AI coding agents. | `IDR_PLATFORM=duckdb IDR_DATABASE=demo.duckdb idr mcp` |
| `idr runs list` / `idr runs get <run_id>` | Print recent pipeline runs, stage metrics, and activation delta from `idr_out.run_history`. | `idr runs list --db demo.duckdb --json` |
| `idr clusters get <resolved_id>` | Inspect a resolved cluster (`resolved_id`), its members, edges, and confidence metrics. | `idr clusters get crm:1 --db demo.duckdb --json` |

---

## 2. Interactive React Web UI (`idr ui`)

Launch the full-stack UI and API with a single command (serves the production bundle from `idr_api/static` on port `8000` and opens your browser automatically):

```bash
# Auto-discovers local DuckDB, BigQuery (gcloud ADC), Snowflake, and Databricks profiles
idr ui

# Or specify a local DuckDB database / custom port
IDR_DATABASE=demo.duckdb idr ui --port 8000
```

> **Local UI Development (`idr_ui/`)**: When modifying React/TypeScript files in `idr_ui/src/`, run `cd idr_ui && npm run dev` for hot-reloading at `http://localhost:3000` (which proxies `/api` to `http://127.0.0.1:8000`), and run `cd idr_ui && npm run build && rm -rf ../idr_api/static/* && cp -R dist/* ../idr_api/static/` so `idr ui` on `:8000` serves the latest production assets.

### Design System & Global Workbench Controls
- **Crisp Daylight & Dark Engineering Themes**: Defaults to **Crisp Daylight Engineering** (`IBM Plex Sans` + `JetBrains Mono` with `tabular-nums` and 1px structural borders) with a persistent **Daylight / Dark appearance toggle** in the sidebar footer.
- **Top-Bar `Run Pipeline` Slide-Over Drawer**: On configured workspaces, clicking **`Run Pipeline`** in the top header opens a focused slide-over execution drawer (`INCR` vs `FULL`, `Dry Run`, guardrails, and live stage telemetry) without routing back through the setup wizard.
- **Essentials / Advanced Navigation Toggle**: Defaults to a streamlined SMB sidebar (`Dashboard`, `Explorer`, `Run History`, `Real-Time`, `Identity Studio`) and toggles cleanly to reveal enterprise views (`Semantic & Segments`, `Data Model`, `Settings`).
- **Drag-and-Drop CSV/Parquet Studio & Golden CSV Export**: Drop CSV/Parquet/JSON files directly into Identity Studio (`POST /api/ingest/upload`) and export Golden Profiles in one click from Dashboard or Explorer (`GET /api/export/golden`).
- **Probabilistic Threshold Simulator & `Why / Why Not?` Debugger**: Tune `min_score` / `max_degree` with live Union-Find chain-risk curves in `Identity Studio → Matching Rules`, and inspect exact merge bridges or blocking rules in Explorer's `Why / Why Not?` slide-over drawer.
- **Graph History Diff/Rollback & Real-Time Playground**: Compare/restore snapshots directly inside **Run History (`/runs`)** and test live `ServingStore` lookups in **Real-Time (`/realtime`)**.
- **Global `AI Copilot (⌘K)` Drawer**: Accessible from the top bar or via `⌘K` / `Ctrl+K` on any screen for natural-language graph Q&A, largest-cluster forensics, anomaly triage (`+ Exclude Hub`), and performance trend diagnostics.

### Authentication Modes
- **Local Development Mode (Default for `idr ui`)**:
  - When bound to a loopback address (`127.0.0.1` / `localhost`), `idr ui` automatically enables `IDR_ALLOW_INSECURE_DEV_AUTH=true`, and the React SPA (`IDRAuthProvider.tsx`) activates local dev auth on loopback hosts when `VITE_AUTH_AUTHORITY` is not set.
  - Non-loopback bindings (`0.0.0.0`) fail closed at startup if `IDR_ALLOW_INSECURE_DEV_AUTH=true` and no OIDC issuer is configured.
- **Enterprise OIDC / JWT Mode (Production)**:
  - Uses `PyJWT[crypto]` (`RS256`/JWK) with strict `aud`, `iss`, `exp`, and `sub` validation. Set `IDR_AUTH_ISSUER`, `IDR_AUTH_AUDIENCE`, `IDR_AUTH_JWKS_URL`, `VITE_AUTH_AUTHORITY`, and `VITE_AUTH_CLIENT_ID` (e.g., Keycloak, Okta, Auth0, Azure AD) to enforce Bearer JWT validation across all API routes.
  - Set `IDR_ENFORCE_RBAC=true` to strictly reject users missing write roles, and set `IDR_TRUSTED_PROXIES` (CIDR/IP allow-list) when running in Databricks Apps mode. Rate limiting (`IDR_RATE_LIMIT_PER_MINUTE`, default `300`) and security response headers are active by default. See [Security & Hardening](security.md) for the complete deployment checklist.

For the complete proposal, privacy, policy, preview and comparison workflow, see
[PII-safe AI configuration and review](ai-configuration-and-review.md).

### Identity Studio (`/setup`)
- **Connect Data Warehouse**: Clean 2-column connection workspace with auto-discovered local credentials (**1-Click Connect** for `~/.snowflake/connections.toml`, `~/.databrickscfg`, `gcloud` ADC, and local DuckDB files) and segmented auth selectors:
  - **Snowflake**: Switch cleanly between `Password` and `RSA Key-Pair (JWT)` (`private_key_path` / inline PEM + optional passphrase).
  - **Databricks**: Switch cleanly between `Personal Access Token (PAT)` and `OAuth M2M (Client Secret)`.
- **Persistent Sticky Studio Header**: Quick actions for `Switch Warehouse`, `History` (view & restore `idr_out.config_snapshot` versions), `Discard` unsaved draft changes, `Save Config`, and `JSON` import/export.
- **4 Persistent Studio Tabs**:
  1. **Sources & Mappings (`1. Sources & Mappings`)**: Merged table discovery and mapping workspace with a multi-schema **Add / Manage Source Tables** browser, optional **AI Goal** bar with inline policy controls (**Grain**: `Strict Individual` / `Household` / `Account`, **Event Tables**: `Bridge Only` / `Include` / `Exclude`, **System of Record**), **1-Click `AI Suggest Config`** with a live 5-step SSE progress stepper (`Profile Tables → Joins & Anomalies → Map Sources → Rules & Survivorship → SQL Verification`, PK→FK & domain-agnostic join discovery, 4-way table-role classification, full-table pushdown stats & heavy-hitter placeholder exclusion discovery), and **inline attribute aliasing** with one-click homonym collision fixes (e.g., `orders.status → orders_status`).
  2. **Matching Rules (`2. Matching Rules`)**: Organized into 4 focused sub-tabs:
     - **Match Rules**: Deterministic rules with all 9 **Domain Canonicalizers**, BYO **External Scored Edges** (`external_edges`), and an inline **AI Rule Generator** bar (with live 5-step SSE progress).
     - **Multi-Lens Views**: Policy-scoped identity views (`strict_person`, `household`, `b2b_account`) with `include_types`, `exclude_types`, `source_filter`, `max_group_size`, and `min_edge_score`.
     - **Blocklist Exclusions**: **Default Poison-Pill Exclusions (`use_default_exclusions`)** (33 patterns including GDPR `redacted` / `erased_%@%` / `%@anonymized.%`) plus custom `EXACT`/`LIKE` or `ANY` wildcard exclusions.
     - **Stewardship Overrides**: Manual `FORCE_LINK`, `DO_NOT_LINK`, and `ISOLATE` entity-pair rules.
  3. **Survivorship (`3. Survivorship`)**: Configure `PRIORITY`, `RECENCY`, `FREQUENCY`, and domain-specific winners per Golden Profile attribute.
  4. **Run & Verify (`4. Run & Verify`)**:
     - **Non-Saving Draft Dry Run**: Click **Start Dry Run** to test unsaved edits ephemerally (`idr_meta.*` is backed up and automatically restored—showing `Draft Previewed — Saved Config Untouched`) without mutating saved metadata or production `idr_out` tables.
     - **5-Card Delta Summary & Closed-Loop AI Graph Critique**: Inspect `New Entities`, `Moved Entities`, `Edges Delta`, `Clusters Delta`, and `Unchanged Entities`, or click **Analyze & Refine with AI** (`POST /api/ai/critique-dry-run`) to get a zero-PII **Graph Health Scorecard** (`Healthy` / `Needs Tuning` / `Over-Merged Risk`) with one-click **Apply to Draft** patches (remove zero-edge rules, exclude high-singleton event tables, enable default exclusions, raise external edge `min_score`) and **Re-Run Dry Run →**.
     - **Live Stage Execution Progress**: Real-time progress bar (`GET /api/setup/run/progress`) with domain-specific stage units (`sources verified`, `entities`, `identifiers`, `edges`, `clusters`, `entities analyzed`, `profiles`).

### Semantic & Segments Workbench (`/semantic`)
- **Semantic Catalog Tab**: Inspect dynamic `entity_kind` distributions, mapped identifiers and PII/PHI protection badges, survivorship lineage, fill/conflict rates, and safe aggregate stats (never exposes PII or high-cardinality raw text).
- **Export & Publish Tab**: Generate, copy, or download **Snowflake Semantic View YAML**, **Databricks Metric View YAML**, or portable JSON manifests, and preview/apply warehouse `COMMENT` / `SET OPTIONS` metadata.
- **Governed Segments Tab**: Run Zero-PII AI segment discovery, build read-only SQL predicates with clickable safe-attribute chips and Golden Layer v2 quality gates (`min_completeness`, `exclude_conflicts`, `min_confidence`), preview exclusion breakdowns, and materialize `idr_out.segment_<segment_id>` tables.

### Cluster Explorer & Stewardship Workbench (`/explorer`)
- **7:5 Split Workbench**: Interactive Cytoscape graph canvas on the left (7 columns, solid deterministic vs dashed external scored edges, docked non-overlapping toolbar, interactive source filter pills, and automatic collapsing of high-volume source tables `>12` entities into expandable hub nodes like `Clickstream ×109` via the `Grouped (>12)` toggle) paired with a 3-tab Inspector on the right (5 columns: **Golden Record** key-value table | **Edges** provenance | **Entities** grouped by source table).
- **Multi-Lens Selector & Cross-Lens Diff Modal**: Switch between the Primary Graph and any configured Identity Lens, or click **Compare Lenses** to inspect cluster boundary migrations (`Merged in Lens B Only` vs `Merged in Lens A Only`).
- **AI Cluster Forensics**: Click **Explain with AI** or ask custom questions about why a cluster merged and potential over-merge risks.
- **Collapsible Crosswalk Lineage**: Compact 1-line transition summary bar (`N transitions · M entities moved`, `MERGED`/`SPLIT` badges, and origin source breakdown pills) that expands into a scrollable 5-column lineage table.
- **Inline Stewardship & GDPR Forget**: 1-click identifier exclusion, 2-click entity `Unlink` (`DO_NOT_LINK`) / `Isolate` (`ISOLATE`), and two-step **GDPR / CCPA Right to be Forgotten** cluster purge with SHA-256 suppression.

---

## 3. FastAPI REST Endpoints (`idr_api`)

| Method & Path | Description |
| :--- | :--- |
| `POST /api/connect` | Connect to DuckDB, Snowflake, BigQuery, or Databricks and initialize session lease. |
| `GET /api/setup/config` | Reconstruct the active declarative configuration from `idr_meta.*` (`sql_to_config`) or latest snapshot. |
| `GET /api/setup/config/history` | List versioned configuration snapshots from `idr_out.config_snapshot` for draft loading or rollback. |
| `POST /api/setup/config/save` | Validate and apply configuration (`config_to_sql`) to `idr_meta.*` and archive a snapshot. |
| `POST /api/setup/run` | Execute the resolution pipeline (`IDRRunner`) in a background worker thread and return `RunSummary` (accepts optional `config` payload with `dry_run: true` for ephemeral non-saving evaluation). |
| `GET /api/setup/run/progress` | Poll non-blocking in-memory stage progress (`stage_index`, `stage`, `iteration`, `changes`, `elapsed_seconds`). |
| `POST /api/ai/suggest-config/stream` | Stream live 5-step SSE progress events (`profiling`, `discovery`, `pass_a`, `pass_b`, `validation`) followed by the validated zero-PII AI configuration plan. |
| `POST /api/ai/critique-dry-run` | Analyze zero-PII Dry Run graph telemetry (`lp_labels`, `edges_new`, `skipped_identifier_groups`) and return a Graph Health Scorecard with one-click draft refinement patches. |
| `GET /api/clusters` | List resolved clusters with pagination, minimum size, and confidence filters. |
| `GET /api/entities/search` | Search entities by identifier value or entity key across resolved clusters. |
| `GET /api/clusters/{resolved_id}` | Retrieve cluster members, connecting edges, confidence breakdown, and Golden Profile. |
| `POST /api/overrides` | Create a `FORCE_LINK`, `DO_NOT_LINK`, or `ISOLATE` manual stewardship override. |
| `POST /api/exclusions` | Add a poison-pill identifier exclusion pattern to `idr_meta.identifier_exclusion`. |
| `POST /api/privacy/forget` | Execute GDPR/CCPA erasure via `PrivacyManager` and return the audit receipt. |
| `GET /api/semantic/catalog` | Return domain-neutral, Zero-PII `SemanticCatalog` over Golden Layer v2. |
| `GET /api/semantic/export` | Export Snowflake Semantic View YAML, Databricks Metric View YAML, or JSON manifest. |
| `POST /api/semantic/publish` | Dry-run or apply warehouse `COMMENT` / `SET OPTIONS` DDL (`require_write_access`). |
| `GET` / `POST` / `DELETE /api/segments*` | List, create/validate, preview Zero-PII gate counts, materialize (`idr_out.segment_<id>`), AI-suggest, and delete segments. |
| `POST /api/ingest/upload` | Upload CSV/Parquet/JSON into local DuckDB with auto-detected identifier hints. |
| `GET /api/export/golden` | Stream `golden_profiles`, `membership`, or `clusters` as downloadable CSV/Parquet. |
| `GET /api/probabilistic/sources` | List active declarative `probabilistic_rules` and external scored edge sources. |
| `POST /api/probabilistic/simulate` | Compute counterfactual Union-Find merge counts, chain risk, and threshold curve. |
| `POST /api/probabilistic/apply` | Persist updated `min_score` / `max_degree` (`require_write_access`). |
| `GET /api/explorer/diagnose-pair` | Deterministically explain why two entity keys are `MERGED` or `NOT_MERGED` (PII masked). |
| `GET /api/runs/commits` / `GET /api/runs/diff` | List saved membership snapshots and diff any two runs (`previous`, `HEAD~1`, `current`). |
| `POST /api/runs/{run_id}/rollback` | Preview (`dry_run: true`) or execute reversible graph rollback (`require_write_access`). |
| `GET /metrics` | Prometheus metrics endpoint (`idr_entities_processed_total`, `idr_clusters_impacted_total`, `idr_last_run_duration_seconds`). |

---

## 4. FastMCP Server for AI Agents (`idr mcp`)

Expose your identity graph and configuration tools to **Antigravity**, **Codex**, **Cursor**, **Claude Desktop**, and **VS Code Copilot**. The FastMCP server enables AI agents to query the identity graph, resolve Customer 360 profiles, explain edges, and simulate rules directly against your warehouse.

### Client Configuration Guides

#### Antigravity

Configure stdio transport in `.agents/mcp_config.json` (workspace) or `~/.gemini/config/mcp_config.json` (global):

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

#### OpenAI Codex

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

#### Cursor

Add to `.cursor/mcp.json` in your project root:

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

#### Claude Desktop

Add to `~/.config/claude/claude_desktop_config.json`:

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

#### VS Code (Copilot)

Add to `.vscode/settings.json`:

```json
{
  "mcp": {
    "servers": {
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
}
```

> **Tip — Virtual Environments:** If `idr` is installed inside a virtual environment (e.g. `.venv`), set `"command"` to `/path/to/venv/bin/python` and `"args"` to `["-m", "idr_mcp.server"]`.

### Remote MCP Transport (`streamable-http`) & Agent Self-Discovery
- **Remote HTTP Endpoint (Disabled by Default)**: FastAPI mounts FastMCP at `POST /mcp` (`streamable-http`) **only** when you explicitly set `IDR_ENABLE_REMOTE_MCP=true`. When enabled, `/mcp` runs behind `MCPAuthMiddleware` (requiring OIDC Bearer authentication) and enforces **strict per-user adapter scoping**—there is no shared global adapter fallback across users.
  ```bash
  # Local API server (loopback, /mcp disabled by default)
  uvicorn idr_api.main:app --host 127.0.0.1 --port 8000

  # Opt-in authenticated remote /mcp
  IDR_ENABLE_REMOTE_MCP=true \
  IDR_AUTH_ISSUER=https://your-idp/realms/idr \
  IDR_AUTH_AUDIENCE=account \
  IDR_AUTH_JWKS_URL=https://your-idp/realms/idr/protocol/openid-connect/certs \
  uvicorn idr_api.main:app --host 127.0.0.1 --port 8000
  ```
- **Standalone HTTP**: Run `IDR_MCP_TRANSPORT=streamable-http idr-mcp` to expose Streamable HTTP directly (prefer `stdio` via `idr mcp` or `idr-context mcp` for local desktop clients).
- **Self-Documenting Specs**: Exposes MCP Resources (`idr://spec/config-schema`, `idr://spec/cli-commands`, `idr://spec/canonicalizers`), the `model_config_from_tables` prompt, [`llms.txt`](llms.txt), and [`skills/sql-identity-resolution/SKILL.md`](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/skills/sql-identity-resolution/SKILL.md).

### Exposed MCP Tools (41 Base Tools + 9 Context Tools = 50 Total)
The base `idr_mcp` server exposes **41 tools** (`33` in `idr_mcp/server.py` + `5` in `idr_mcp/semantic_tools.py` + `3` in `idr_mcp/diagnostics_tools.py`). The standalone `idr_context` wrapper adds **9 governed KB/policy/analytics tools**—see [Domain Context & Governed Agent MCP](domain-context.md) for the full context tool reference.
- `diagnose_entity_pair(entity_key_a, entity_key_b)` — Deterministically explain `MERGED` bridge paths or `NOT_MERGED` blocking gates (PII masked by default).
- `diff_graph_runs(run_a, run_b, limit)` & `rollback_identity_graph(target_run_id, dry_run, confirmation_token, restore_config)` — Zero-PII graph diffing and 2-step confirmation-gated rollback.
- `resolve_entity_360(identifier_value, identifier_type)` (legacy alias `resolve_customer_360`) — Single-call Entity 360 context grounding across domains (canonical identity, golden profile, linked records & identifiers).
- `get_semantic_catalog(lens_id, max_categorical_values)` — Retrieve the strictly Zero-PII Golden Layer v2 semantic catalog across `entity_kind`s, survivorship rules, and quality metrics.
- `export_semantic_spec(format, lens_id, ...)` — Export `manifest`, `snowflake`, or `databricks` semantic specifications.
- `suggest_segments(goal, lens_id, max_suggestions)` — Propose governed domain segments via Zero-PII AI and verify every SQL predicate against live dry-run counts.
- `preview_segment(...)` & `materialize_segment(...)` — Preview Zero-PII quality-gate exclusion breakdowns and materialize `idr_out.segment_<segment_id>`.
- `discover_and_suggest_rules()` & `generate_idr_rules(...)` — Autonomous table profiling, PII detection, and validated IDR YAML synthesis.
- `simulate_rule_impact(...)` — Non-destructive dry-run simulation of candidate matching rules with supernode risk alerting.
- `get_triage_queue(...)`, `run_tiered_triage(...)`, & `submit_evaluation_label(...)` — 3-tier over-merge triage cascade (`Tier 0 SQL` → `Tier 1 LLM` → `Tier 2 Escalation`) and ground-truth labeling.
- `explain_cluster(...)`, `explain_cluster_bridge(...)`, `diagnose_run_anomalies()`, `diff_lenses_summary(...)`, `validate_unified_profile(...)`, `get_activation_delta(...)` — Bounded graph forensics, cross-lens diffs, and activation delta feeds.
- `forget_entity_identity(...)` (alias `forget_customer_identity`) & `manage_identity_override(...)` — Two-step **preview-then-confirm** guardrails (`dry_run=True` returns a 5-minute `confirmation_token` + `blast_radius_summary`).
- `get_cluster(...)`, `explain_edge(...)`, `search_identifier(...)`, `get_golden_profile(...)`, `list_external_edges()`, `list_skipped_groups()`, `get_metrics_summary()`, `get_system_status()`, `dry_run_pipeline()`, & `run_history()` — Plus MCP Resource `idr://semantic/golden-catalog`.

### Event Webhooks for Autonomous Ops (Headless)
Set `IDR_WEBHOOK_URL` (and optional `IDR_WEBHOOK_SECRET` for `X-IDR-Signature: sha256=...` HMAC verification) to receive non-blocking JSON events on:
- `run.completed` / `run.failed`
- `guardrail.skipped_groups_spike` (configurable via `IDR_WEBHOOK_SKIPPED_THRESHOLD`, default `5`)
- `crosswalk.cluster_changes`
- `privacy.erasure_completed` (zero-PII receipt)

### PII Safety Controls
By default, all sensitive PII (emails, phone numbers, exact match values) is masked in tool outputs (`jo***hn@example.com`). To grant the agent full unmasked values, explicitly pass `"IDR_PII_ACCESS": "full"` in the server `"env"`.

