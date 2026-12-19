# Semantic Context Publishing & Governed Segments (Golden Layer v2)

`sql-identity-resolution` (`v0.8.0+` / `main`) adds a strictly **domain-neutral, Zero-PII Semantic Layer** and **Governed Entity Segment** engine directly on top of Golden Layer v2. It works across any industry domain—healthcare (`patient` / `provider`), B2B & supply chain (`organization` / `supplier`), financial services (`counterparty` / `account`), and retail (`person`)—with identical SQL guarantees across **DuckDB, Snowflake, BigQuery, and Databricks**.

---

## 1. Golden Layer v2 Overview

Enable Golden Layer v2 provenance, quality scoring, and lens-scoped golden tables via CLI flags or YAML (`golden_profile_options`):

```bash
idr run -p duckdb --db warehouse.duckdb --mode FULL \
  --emit-profile-provenance \
  --emit-profile-quality \
  --json
```

```yaml
golden_profile_options:
  emit_provenance: true
  emit_quality: true
  lenses: ["email_strict"]
```

| Table | Purpose |
|-------|---------|
| `idr_out.golden_profiles` | Consolidated surviving attributes per `resolved_id` with cross-source type reconciliation (`UNION ALL` widening and native Snowflake scalar casting). |
| `idr_out.golden_profiles_<lens>` | Materialized golden profiles scoped to an alternative identity lens (e.g., `strict_person`, `email_strict`, `org_parent`). |
| `idr_out.golden_profile_provenance` | Per-attribute lineage (`winning_source_id`, `winning_record_key`, `winning_recency_ts`, `non_null_candidates`, `distinct_values`, `has_conflict`). |
| `idr_out.golden_profile_quality` | Per-entity `completeness_score` (`[0.0, 1.0]`), `populated_attributes`, `contributing_sources`, `conflicting_attributes`, and `has_conflicts`. |

---

## 2. Domain-Neutral `entity_kind` Isolation

Every source table carries `entity_kind` (default `person`) independently of its structural role (`entity_type`: `PRIMARY` vs `EVENT`). Deterministic and `external_edges` links only connect entities sharing the same `entity_kind`, so providers never cross-merge with patients and suppliers never cross-merge with contacts:

```yaml
sources:
  - id: ehr
    table: raw_health.ehr_patients
    entity_type: PRIMARY
    entity_kind: patient
    entity_key: pid
    watermark_column: updated_at
  - id: prov
    table: raw_health.providers
    entity_type: PRIMARY
    entity_kind: provider
    entity_key: prov_id
    watermark_column: updated_at
```

---

## 3. Zero-PII Semantic Context Publishing

`build_semantic_catalog()` (`idr semantic inspect`) introspects `idr_meta.source_table`, `idr_meta.identifier_mapping`, `idr_meta.survivorship_rule`, `idr_meta.lens_definition`, and Golden Layer v2 tables while enforcing strict Zero-PII / Zero-PHI boundaries:

1. **Mapped Identifier Shielding**: Every column referenced by `idr_meta.identifier_mapping` (`MRN`, `NPI`, `SSN`, `EMAIL`, `EIN`, `PASSPORT`, etc.) is automatically flagged `PII-PROTECTED`.
2. **Cross-Industry Pattern Matching & Custom Redactions**: Sensitive attributes (`dob`, `patient_name`, `contact_name`, `address`, `tax_id`, `iban`, plus any user-specified `--exclude-pii` columns) omit raw values.
3. **High-Cardinality & Value-Shape Guards**: Top-value categorical sampling only runs on low-cardinality non-PII dimensions (`distinct_count <= 50` and `distinct_ratio <= 0.25`) and strips any value containing `@` or `9+` consecutive digits. Numeric measures compute aggregate `min` / `avg` / `max` only.
4. **Catalog Metadata & Governance-Tag Inheritance**: Source table column `COMMENT` descriptions and native tags (DuckDB comments, BigQuery `policy_tag:*`, Snowflake `TAG_REFERENCES`, Databricks UC `column_tags`) inherit onto `golden_profiles` attributes so opaque columns documented as PII/PHI/PCI are automatically protected (`pii_reason="catalog_description"` or `"governance_tag"`).

### CLI Usage (`idr semantic`)

```bash
# Inspect Zero-PII catalog (JSON stdout for agents)
idr semantic inspect -p snowflake --json

# Export BI / Warehouse-AI semantic models
idr semantic export -p snowflake --format snowflake --schema idr_out -o semantic_view.yaml --json
idr semantic export -p databricks --format databricks --catalog prod --schema idr_out -o metric_view.yaml --json
idr semantic export -p duckdb --db warehouse.duckdb --format dbt -o ./dbt_models --json
idr semantic export -p duckdb --db warehouse.duckdb --format manifest -o manifest.json --json

# Preview or push single-statement COMMENT / SET OPTIONS DDL to warehouse metadata
idr semantic publish -p bigquery --project my-gcp-project --json
idr semantic publish -p bigquery --project my-gcp-project --apply-comments --json
```

| Export Format | Output |
|---------------|--------|
| `snowflake` | Cortex Analyst-compatible **Snowflake Semantic View YAML** (`tables`, `relationships`, `metrics`, `verified_queries`). |
| `databricks` | Unity Catalog **Databricks Metric View YAML** (`version: "0.1"`, joins to quality & clusters). |
| `dbt` | Portable `schema.yml` (`not_null`/`unique` tests, PII metadata) + MetricFlow `semantic_models.yml`. |
| `manifest` | Canonical JSON schema for custom downstream catalogs and agents. |

---

## 4. Governed Entity Segments (`idr segments`)

Saved segment definitions live in `idr_meta.segment_definition` and materialize quality-gated tables into `idr_out.segment_<segment_id>` (automatically `CLUSTER BY resolved_id` on BigQuery).

### Safety & Quality Guardrails

- **Read-Only SQL Validation**: `validate_segment_filter_sql()` rejects `;`, SQL comments (`--`, `/*`), subqueries (`SELECT`, `FROM`, `JOIN`, `WITH`), DDL/DML keywords, unbalanced quotes/parens, and references to PII-protected columns.
- **Golden Layer Quality Gates**: Every preview and materialization supports `entity_kind`, `lens_id`, `min_completeness`, `exclude_conflicts`, and `min_confidence`.
- **Zero-PII AI Segment Discovery**: `idr segments suggest` sends only `to_zero_pii_llm_context(catalog)` (never raw rows or PII/PHI) to the versioned `"segment.suggest"` prompt and runs a live SQL dry-run on every proposal before surfacing counts.

```bash
# 1. Propose and dry-run segments with Zero-PII AI
idr segments suggest -p duckdb --db warehouse.duckdb \
  --goal "High-risk cohorts in priority programs with complete profiles and no attribute conflicts" \
  --json

# 2. Save, preview exclusion counts, and materialize idr_out.segment_high_risk_clean
idr segments create high_risk_clean -p duckdb --db warehouse.duckdb \
  --name "High-Risk Conflict-Free Cohort" \
  --entity-kind patient \
  --filter "risk_tier = 'HIGH' AND annual_claim_cost >= 20000" \
  --min-completeness 0.7 \
  --exclude-conflicts \
  --min-confidence 0.8 \
  --json

idr segments preview high_risk_clean -p duckdb --db warehouse.duckdb --json
idr segments materialize high_risk_clean -p duckdb --db warehouse.duckdb --json
idr segments list -p duckdb --db warehouse.duckdb --json
```

---

## 5. MCP, FastAPI & Explorer UI Parity

| Surface | Capabilities |
|---------|-------------|
| **MCP (`idr_mcp`)** | `get_semantic_catalog`, `export_semantic_spec`, `suggest_segments`, `preview_segment`, `materialize_segment`, and resource `idr://semantic/golden-catalog`. |
| **FastAPI (`idr_api`)** | `GET /api/semantic/catalog`, `GET /api/semantic/export`, `POST /api/semantic/publish`, `GET/POST/DELETE /api/segments*`, `POST /api/segments/{id}/materialize`, `POST /api/segments/suggest`. |
| **Web UI (`idr ui`)** | Navigate to **Semantic & Segments** (`/semantic`) for the Semantic Catalog inspector, Snowflake/Databricks/dbt spec exporter & warehouse comment publisher, and AI-assisted Segment Builder. |
