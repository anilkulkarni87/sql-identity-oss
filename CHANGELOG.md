# Changelog

All notable changes to SQL Identity Resolution will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.0] - 2026-12-19

### Added
- **Governed Domain Context Wrapper (`idr_context`, `idr-context` CLI)**:
  - Isolated optional wrapper (`pip install "sql-identity-resolution[context]"`) with zero imports from `idr_core/`.
  - Local SQLite FTS5 Knowledge Base (`idr_context/kb.py`) indexing Markdown, TXT, YAML, JSON, and optional PDF playbooks with live incremental SHA-256 sync on every `ensure_ingested()` call (handling additions, edits, and deletions automatically).
  - Deterministic `PolicyEnforcer` (`idr_context/policy.py`, `idr-context policy init|bootstrap|verify`) enforcing mandatory filters, `denied_columns` auto-shielding, Golden Layer v2 quality floors, `k`-anonymity suppression, and 2-step confirmation tokens.
  - 4-dialect `query_golden_metrics` (`idr_context/metrics.py`) and policy-enforcing MCP server (**9 tools, 3 resources, 3 prompts** — **48 MCP tools total** alongside the **39 base tools** in `idr_mcp`).
  - Starter domain packs (`examples/context/marketing`, `examples/context/healthcare`) and BYO-model client recipes (`examples/context/client_recipes.md`).
- **Reproducible Public Accuracy & Scale Benchmarks (`examples/benchmarks/`, `docs/benchmarks.md`)**:
  - Official **FEBRL4** (10K, w/ & w/o SSN) and **FEBRL3** (5K dedup, w/ & w/o SSN) Hybrid Accuracy Suite using **Splink `5.0.0`**, threshold sweeps, exact 100% Splink native clustering parity, and zero-PII error anatomy.
  - Official **Magellan `Abt-Buy`** non-person product catalog benchmark (`entity_kind: product`, `issuer: brand` SKU scoping, unsupervised `scikit-learn` TF-IDF via `external_edges`; Hybrid F1 `0.6724` vs SKU SQL `0.4990`).
  - Official **1.33M North Carolina Voter Registration (NCVR)** real-world longitudinal linkage (`444.5B` candidate pairs, Splink `5.0.0` EM, Hybrid F1 `0.9126`, `max_degree=5` reducing FPs vs Splink native clustering).
- **GitHub Pages Docs & Automated Hygiene**:
  - Dedicated `docs/domain-context.md` and `docs/security.md` guides, updated `docs/index.html` landing highlights and reader navigation, `tools/ci/verify_pages_docs.py` staged artifact validator in `pages.yml`, and automated MCP tool-count & Pages link hygiene tests in `tests/test_repo_hygiene.py`.

### Security
- **Strict OIDC / PyJWT Verification**: Migrated from `python-jose` to `PyJWT[crypto]` (`RS256`/JWK) with strict `aud`, `iss`, `exp`, and `sub` validation; added `oidc-audience-mapper` (`idr-audience`) emitting `aud: "account"` in `deployment/keycloak/idr-realm.json`.
- **RBAC & Trusted Proxies**: Added `IDR_ENFORCE_RBAC` enforcement on write routes, `IDR_TRUSTED_PROXIES` CIDR/IP allow-list for Databricks Apps `x-forwarded-*` headers, and startup fail-closed guard when binding non-loopback hosts with insecure dev auth.
- **Remote `/mcp` Opt-In & Per-User Isolation**: Disabled Streamable HTTP `/mcp` by default (`IDR_ENABLE_REMOTE_MCP=false`); when enabled, protected by `MCPAuthMiddleware` and strict per-user adapter scoping (`CURRENT_MCP_USER_KEY`, no cross-user fallback).
- **API Hardening & Credential Discovery Lockdown**: Added `InMemoryRateLimitMiddleware` (`IDR_RATE_LIMIT_PER_MINUTE`) and `SecurityHeadersMiddleware`; gated `GET /api/setup/discovered-connections` with `require_write_access`, allow-listed non-secret metadata only, and bound TTL `discovery_id` handles to the requesting user.
- **Mandatory Remote PII Masking & SSRF Blocking**: Rejected `mask_pii=false` (HTTP 400) for remote LLM endpoints and enforced `validate_llm_base_url` (blocking link-local/cloud metadata IPs including DNS resolution) on both `/api/ai/config` and `/api/ai/ollama/models`.
- **Fail-Closed GDPR/CCPA Erasure (RTBF)**: Cascaded `PrivacyManager.forget()` across lens membership/cluster/profile tables (`golden_profiles_<lens>`), provenance/quality tables, grouped outputs, materialized segments, `evaluation_sample`, and `skipped_identifier_groups`; failed closed (`status="FAILED"`, webhook suppressed, sanitized audit errors) on any delete failure.
- **Safe Container Defaults & CI Security Gates**: Defaulted published ports in `docker-compose.yml`, `docker-compose.prod.yml`, and `docker-compose.enterprise.yml` to `127.0.0.1` (`IDR_BIND_HOST`) with parameterized Keycloak/Grafana passwords; added `SECURITY.md`, CodeQL workflow (0 alerts), and blocking `pip-audit` + `ruff` CI gates (0 CVEs in `requirements/ci.lock`).

### Performance & Fixes
- **Fixed Two $O(N^2)$ SQL Joins Discovered at 1.33M NCVR Scale**:
  - `idr_core/external_edges.py`: replaced correlated `EXISTS (... OR ...)` hub-skipping with two equi-hash `LEFT JOIN`s (`>240s → 0.45s` on 451K external edges).
  - `idr_core/stages/graph.py`: removed non-equi `w.winning_resolved_id IS NULL AND` from `LEFT JOIN reserved_ids` and replaced correlated collision checks with hash `GROUP BY` + `LEFT JOIN` in both `_stabilize_resolved_ids()` and `_stabilize_lens_resolved_ids()` (`103.1s → 0.26s`, cutting `label_propagation` from `162.8s → 4.7s`).

## [0.8.0] - 2026-12-08

### Added
- **Golden Layer v2**: Per-attribute survivorship provenance (`idr_out.golden_profile_provenance`), profile completeness/conflict quality scoring (`idr_out.golden_profile_quality`), cross-source type reconciliation (`UNION ALL` widening & native Snowflake scalar casting), and lens-scoped golden tables (`idr_out.golden_profiles_<lens>`).
- **Full CLI Parity & Agent Skill**: Modular CLI subcommands (`discover`, `clusters`, `profiles`, `overrides`, `exclusions`, `runs`, `lenses`, `capabilities`) with strict JSON stdout contracts, live-verified 4-platform autonomous setup/run skill (`skills/sql-identity-resolution/SKILL.md`), and local credential discovery preserving distinct named profiles per host.
- **Domain-Generic Semantic Publishing & Governed Segments**:
  - Zero-PII `SemanticCatalog` (`idr semantic inspect`) introspecting dynamic `entity_kind` distributions, survivorship lineage, and safe aggregates across healthcare, B2B, finance, supply chain, and retail without PII/PHI leakage.
  - Multi-platform exporters (`idr semantic export|publish`) for **Snowflake Semantic Views**, **Databricks Metric Views**, **dbt + MetricFlow** (`schema.yml` & `semantic_models.yml`), portable JSON manifests, and single-statement warehouse `COMMENT` / `SET OPTIONS` DDL across DuckDB, Snowflake, BigQuery, and Databricks.
  - Read-only SQL validated segments (`idr_meta.segment_definition`, `idr segments suggest|create|preview|materialize|list|delete`), 5 MCP tools + `idr://semantic/golden-catalog`, FastAPI endpoints (`/api/semantic/*`, `/api/segments/*`), and a modular **Semantic & Segments** React workbench view.
- **Catalog Metadata/Tag PII Guards & Cross-Warehouse Prompt Inspection**:
  - Shared governance & masking module (`idr_core/pii_governance.py`) + zero-fail table/column `COMMENT` and native governance-tag extraction across DuckDB, BigQuery (`policy_tags`, `labels`), Snowflake (`TAG_REFERENCES`, `INFORMATION_SCHEMA.TABLES`), and Databricks (`column_tags`, `tables`).
  - Metadata & mask-sentinel awareness in Zero-PII AI Config (`idr_core/profiler.py`: `hint_entity_kind`, `is_pii_metadata`, `is_masked_metadata`, `>= 50%` sentinel match-key rejection) and source-to-`golden_profiles` metadata/tag inheritance in Semantic Catalog (`idr semantic inspect`).
  - Recursive nested-JSON masking with `<MASKED>` sentinel normalization, `LLMClient.preview_prompt()`, `--inspect-prompt` on `idr explain` & `idr triage`, and a 6th offline prompt-equivalence contract check in `idr ai eval`.

## [0.7.0] - 2026-11-13

### Added
- **Snowflake Production Parity & Benchmarks**: Verified 6.3M-entity / 15-table omni-channel workload end-to-end on Snowflake in **170s (2.8 min)** (~37,000 entities/sec), alongside Databricks (**296s**) and BigQuery (**306s**).
- **Agent-Native MCP Server (`idr_mcp`)**:
  - Remote **Streamable HTTP** transport mounted at `POST /mcp` inside FastAPI (plus `IDR_MCP_TRANSPORT=streamable-http`).
  - Quality triage & LLM-as-a-judge tools: `get_triage_queue` and `submit_evaluation_label`.
  - Two-step **preview-then-confirm** safety guardrails (`confirmation_token` + `blast_radius_summary`) on `forget_customer_identity` and `manage_identity_override`.
  - Context-window-safe bounded responses (`max_entities`, `max_edges`, `truncated`) on `get_cluster` and `explain_cluster`.
  - Self-documenting MCP Resources (`idr://spec/config-schema`, `idr://spec/cli-commands`, `idr://spec/canonicalizers`), `model_config_from_tables` prompt, `skills/sql-identity-resolution/SKILL.md`, and `docs/llms.txt`.
- **Event Webhooks (`idr_core/webhooks.py`)**: Non-blocking `IDR_WEBHOOK_URL` + HMAC-SHA256 `X-IDR-Signature` events for `run.completed`, `run.failed`, `guardrail.skipped_groups_spike`, `crosswalk.cluster_changes`, and `privacy.erasure_completed`.
- **GDPR Persistent Suppression**: `idr_meta.privacy_suppression` with SHA-256 `entity_key` hashing across all 4 dialects to prevent purged subjects from being re-ingested.
- **Batched Config Save**: Single-query `MERGE INTO` batched metadata persistence with async progress tracking.
- **Glassmorphic GitHub Pages (`docs/index.html`)**: Self-contained Tailwind dark UI with interactive terminal, scale estimator, schema browser, and GitHub Actions `pages.yml` deployment.

### Changed
- **Headless-First Positioning**: Unified CLI, Python SDK, `dbt_idr`, FastAPI, Remote `/mcp`, and Webhooks with optional React Explorer UI.
- **Snowflake Adapter**: Normalized account identifiers and case-insensitive `UPPER(table_schema)` table discovery.

### Removed
- Legacy `tools/scale_test/` scripts and duplicate skill directory.

## [0.5.1] - 2026-01-16

### Helper Features
- **User Documentation**: Added comprehensive guides for CLI, UI, and DBT modes in `docs/guides/`.
- **Initialization UX**: explicitly distinguished "Connection" vs "Initialization" in Setup Wizard.
- **Read-Only Mode**: UI now correctly handles permission warnings (e.g. read-only service accounts), preventing invalid save attempts.
- **Existing Connection Detection**: Setup Wizard now detects and allows re-initializing existing connections.

### Fixed
- **Snowflake Adapter**: Fixed parameter style issue (`pyformat` vs `qmark`) preventing connection in some environments.
- **BigQuery Schema**: Added adaptability for `updated_at` vs `updated_ts` column naming conventions.
- **Databricks Adapter**: Fixed SQL escaping for table checks and schema validation.
- **UI Logs**: Clarified in documentation that logs are CLI-based, effectively correcting misleading UI expectations.

## [0.5.0] - 2026-01-13

### Added
- **Multi-Platform Support**: Full validation for Databricks, Snowflake, BigQuery, and DuckDB.
- **YAML Configuration**: New `tools/generate_config.py` to generate SQL setup from a simple `config.yaml`.
- **Unified `idr_core`**: Consolidated Python logic handling dialect abstractions.
- **Databricks Support**: Added `MERGE INTO` syntax support and `TIMESTAMP` casting fixes.
- **Snowflake Support**: Fixed deployment scripts for read-only filesystem constraints.
- **dbt Package**: `dbt_idr` package verified for dbt Hub listing.
- **Fuzzy Matching**: Implemented fuzzy matching with Jaro-Winkler similarity across all platforms.
  - Dynamic pivoting for composite blocking keys (e.g., `SOUNDEX(last_name) + first_initial`).
  - Platform-specific UDF polyfills for consistent 0.0-1.0 scoring.
  - Configurable thresholds and blocking expressions via `idr_meta.fuzzy_rule`.
- **Dialect Configuration**: Added `int_type` to all platform dialect configs.

### Changed
- **Repository Structure**: Consolidated all DDL into `sql/ddl/` and deprecated per-platform `core` directories.
- **Documentation**: Major refactor of `README.md` and Guides to reflect new unified architecture.
- **Validation**: Added end-to-end benchmark results for 10M rows across all platforms.
- **BigQuery SQL Generation**: Fixed string escaping (using `\'` instead of `''`) for composite expressions.

### Fixed
- **BigQuery Fuzzy Matching Performance**: Fixed 25+ minute query times for fuzzy matching on BigQuery.
  - Root cause: BigQuery lacks native Jaro-Winkler and JavaScript UDFs have significant overhead.
  - Solution: Use native functions via `score_expr` in `fuzzy_rule` table (e.g., normalized Levenshtein).
  - All platforms now use `score_expr` from the table - fully configurable, no hardcoding.
  - Block size limits (max 500 per block) applied to all platforms to prevent O(n²) explosion.

### Removed
- Legacy platform-specific runner scripts (`sql/*/core/idr_run.py`) in favor of centralized `runners/`.

## [0.4.0] - 2025-12-01

### Added
- Initial implementation of `idr_core` package.
- Recursive CTE support for Snowflake and Databricks.
- Iterative label propagation for BigQuery.
- Base `IDRRunner` class with abstract methods.

### Changed
- Refactored monolithic SQL scripts into modular `sql/common` templates.

## [0.1.0] - 2024-01-01

### Added
- Initial release.
- DuckDB prototype.
