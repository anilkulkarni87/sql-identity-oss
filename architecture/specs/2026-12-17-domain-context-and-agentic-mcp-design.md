# Design: Domain Context, Knowledge Base & Policy-Enforcing MCP Wrapper (`idr_context`)

**Date:** 2026-12-17  
**Status:** Approved for implementation  
**Scope:** Project 2 — Isolated wrapper package (`idr_context/`) on top of `sql-identity-oss` Golden Layer v2, Zero-PII `SemanticCatalog`, Governed Segments, and MCP. (Project 1 — dataset-native AI rule evals — is parked.)

---

## 1. Intent & Why

Teams adopting `sql-identity-oss` already get a warehouse-native deterministic identity graph, Golden Layer v2 (`golden_profiles`, provenance, quality, lenses), a strictly Zero-PII `SemanticCatalog`, and an MCP server (`idr_mcp`). What's missing for broad open-source adoption across industries (Marketing, Healthcare, Fintech, B2B/RevOps, Supply Chain) is a way for domain teams to:

1. **Bring their own unstructured Knowledge Base** (brand voice, campaign calendars, clinical care SOPs, compliance playbooks, glossaries) — even when those documents have nothing to do with `golden_profiles` columns.
2. **Enforce deterministic data guardrails** (allowed lenses, `entity_kind` isolation, mandatory eligibility/suppression filters, quality floors, `denied_columns`, k-anonymity small-cell suppression, and 2-step materialization approval) at the tool boundary rather than relying on LLM prompt obedience.
3. **Chat where they already work** — bringing their own model or client (Claude, ChatGPT, Gemini, Cursor, Open WebUI + Ollama, LangGraph) over standard MCP (`stdio` / Streamable HTTP), while keeping local verification `$0` and deterministic via CLI.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Isolated wrapper architecture (`idr_context/`):** Zero modifications to the 8-stage resolution engine (`idr_core/` never imports `idr_context/`).
- **Unconstrained KB ingestion (`idr_context/kb.py`):** Index `.md`, `.markdown`, `.txt`, `.yaml`, `.yml`, `.json`, and optional `.pdf` into a zero-infra embedded SQLite FTS5 index (`.idr_kb/index.sqlite`) with SHA-256 incremental updates and punctuation-safe retrieval.
- **Strictly optional deterministic policy (`idr_context/policy.py`):** `policy.yaml` is never required; when present, it validates SQL predicates and aliases against live `SemanticCatalog` and enforces monotonic tightening via `PolicyEnforcer`.
- **4-dialect governed analytics (`idr_context/metrics.py`):** Structured `query_golden_metrics` compiler & executor across `duckdb`, `snowflake`, `bigquery`, and `databricks` with automatic policy filter injection, PII/denied-column blocking, and k-anonymity cell suppression.
- **Policy-enforcing MCP server (`idr_context/mcp_server.py`) & CLI (`idr_context/cli.py`):** Expose Resources, Prompts, and policy-wrapped Tools for audience building, cohort analytics, and 1:1 explainability/360 lookup.

### Non-Goals
- External vector databases (Pinecone, Qdrant, Chroma, etc.) or mandatory embedding models.
- Maintaining a custom multi-turn agent chat harness, conversation history DB, or proprietary Slack/Teams/Jira/Asana bots.
- Forcing general KB documents to reference or map to `golden_profiles` columns.
- Modifying `idr_core/cli.py` or `idr_mcp/server.py` (both near ratcheted line ceilings).

### Anti-Goals
- Allowing LLMs to execute arbitrary free-form SQL against `golden_profiles`.
- Bypassing `PolicyEnforcer` filters via operator-precedence injection (`OR 1 = 1`) or weakening configured quality floors at query/segment time.
- Exposing raw PII columns or sub-`k` entity group labels in analytics responses.

---

## 3. Approaches Considered

| Approach | Summary | Trade-off | Decision |
|---|---|---|---|
| **1. Pure MCP + Unconstrained KB + Optional Policy Wrapper** | Isolated `idr_context/` package serving MCP + deterministic CLI verification (`kb`, `policy`, `metrics`, `mcp`) + client setup recipes. | Zero agent-runtime/LLM-provider churn; works with Claude, ChatGPT, Gemini, Cursor, Open WebUI/Ollama, LangGraph. | **Chosen** |
| **2. Full Multi-Channel Agent Platform** | Build multi-turn tool-calling harness + chat UI + Slack/Teams/Jira bots inside OSS. | High maintenance burden across 6 LLM providers and vendor bot APIs; competes with clients teams already use. | Rejected |
| **3. Mandatory KB-to-Schema Grounding** | Require every KB doc to compile into a `SemanticCatalog`-mapped manifest before ingestion succeeds. | Breaks real-world KBs (brand voice, clinical protocols, creative rules) that legitimately never mention table columns. | Rejected |

---

## 4. Component Architecture (`idr_context/`)

1. **`idr_context/kb.py` — Embedded Knowledge Store**
   - Heading-aware chunker (`chunk_text`) tracking Markdown heading stacks (`H1 > H2 > H3`) with configurable window size/overlap.
   - Optional `.pdf` extraction via `pypdf` when installed; skips `.pdf` cleanly with a warning if absent.
   - `KnowledgeStore` backed by SQLite + FTS5 (`bm25`) with automatic pure-Python token-overlap fallback if FTS5 is unavailable, incremental SHA-256 sync, and path-traversal protection on `get_document`.
2. **`idr_context/policy.py` — Optional Policy Schema, Verifier & `PolicyEnforcer`**
   - Pydantic v2 `ContextPolicy` (`version: 1`, `entity_kind`, `default_lens_id`, `allowed_lenses`, `mandatory_filters`, `denied_columns`, `quality_floors`, `privacy.min_k_anonymity`, `governance.require_materialize_confirmation`, `max_segment_entities`, `term_aliases`, `verified_questions`).
   - `verify_policy(adapter, policy)` checks lens validity, `entity_kind`, and validates `mandatory_filters` + `term_aliases` via `idr_core.segment_sql.validate_segment_filter_sql(..., allowed_columns=...)`.
   - `PolicyEnforcer` wraps every filter predicate in `(...)` before `AND`-joining, applies monotonic floor tightening (`max` for numeric floors, `or` for `exclude_conflicts`), rejects lens/`entity_kind` violations with `PolicyViolationError`, and manages single-use `idr_ctx_conf_...` tokens for 2-step `materialize_segment`.
3. **`idr_context/metrics.py` — 4-Dialect Structured Cohort Analytics**
   - `compile_golden_metrics_sql` builds single-statement CTE queries over `golden_profiles[_<lens>]`, `golden_profile_quality`, and `identity_[lens_]clusters_current` across `duckdb`, `snowflake`, `bigquery` (`FLOAT64`, `SPLIT(...)[SAFE_OFFSET(0)]`), and `databricks`.
   - Supports built-in metrics (`entity_count`, `avg_completeness`, `avg_confidence`, `conflict_rate`, `avg_cluster_size`) and `sum|avg|min|max|count_distinct:<col>` over allowed non-PII/non-denied columns.
   - Enforces `HAVING COUNT(*) >= k` on grouped queries and suppresses ungrouped rollups below `k`, reporting only aggregate `suppressed_buckets` and `suppressed_entities`.
4. **`idr_context/mcp_server.py` — Policy-Enforcing MCP Wrapper**
   - Exposes 3 Resources (`idr://context/policy`, `idr://context/knowledge-index`, `idr://context/semantic-catalog`), 3 Prompts (`build_governed_audience`, `analyze_cohorts`, `audit_entity_eligibility`), and 9 Tools (`search_knowledge`, `get_knowledge_document`, `get_policy_summary`, `get_scoped_semantic_catalog`, `query_golden_metrics`, `preview_governed_segment`, `materialize_governed_segment`, `resolve_entity_360`, `explain_cluster`).
5. **`idr_context/cli.py` — Deterministic CLI (`idr-context`)**
   - Subcommands: `kb ingest|search|list`, `policy init|verify`, `metrics query`, and `mcp`.
   - Reuses `idr_core.cli._add_connection_args` and `idr_core.cli.get_adapter` cleanly across all 4 supported warehouses.

---

## 5. Security & Hygiene Contracts

- **One-way dependency guard:** `idr_core/` never imports `idr_context/` (enforced via AST check in `tests/test_repo_hygiene.py`).
- **Module size budget:** Every file in `idr_context/` stays `<= 800` lines.
- **Zero-PII & k-anonymity:** `SemanticCatalog` PII shields plus `policy.denied_columns` apply across catalog resources, metrics dimensions/aggregations, and segment filters; small cells below `min_k_anonymity` are suppressed cleanly.
- **Human-in-the-loop activation:** Segment materialization defaults to `dry_run=True` and requires a matching, single-use confirmation token bound to effective policy parameters.
