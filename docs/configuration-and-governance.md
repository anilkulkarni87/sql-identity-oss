---
title: Configuration, Canonicalizers & Governance
---

# Configuration, Canonicalizers & Enterprise Governance

`sql-identity-resolution` is configured declaratively via YAML (`idr config apply`) or interactively through the Web UI **Identity Studio**. All active configuration state lives in `idr_meta.*` tables inside your warehouse, with versioned snapshots archived in `idr_out.config_snapshot`.

---

## 1. Complete YAML Manifest Reference

> **Warning — Prerequisite: Unique, Non-Null `entity_key` per Row:** Every registered source table **must** expose a unique, non-null `entity_key` expression per row. Graph node identity (`<table_id>:<entity_key>`), incremental watermarks (`INCR`), persistent `resolved_id` tracking, and warehouse `MERGE` operations (`identity_identifiers_current`, `identity_edges_current`) all assume one unique key per source row.
>
> - **No single primary key column?** Pass a deterministic SQL expression, e.g. `entity_key: "CONCAT(tenant_id, '_', row_id)"` or `SHA2(CONCAT_WS('|', col_a, col_b), 256)`.
> - **Event / transaction logs** (e.g. `orders`, `web_events` where `customer_id` repeats): Use the row's own unique key (`order_id`, `event_id`) as `entity_key` and map `customer_id` under `identifiers:`.
> - **Tables with duplicate keys** (e.g. raw CDC staging tables): Enable `deduplicate: true` with optional `dedup_order_by` on the source entry, or point `table:` at a deduplicated view (`QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1`).

```yaml
# Enable built-in poison-pill identifier exclusions (noreply@, test@, 0000000000, etc.)
use_default_exclusions: true

# 1. Source Tables
sources:
  - id: crm
    table: raw.crm_customers
    entity_key: customer_id
    entity_type: PERSON
    watermark_column: updated_at
    watermark_lookback_minutes: 0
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
      - name: record_updated_at
        expr: updated_at

  - id: loyalty_lookup
    table: raw.loyalty_cards
    entity_key: card_id
    entity_type: PERSON
    # Omit watermark_column if the table has no timestamp;
    # INCR runs will scan all rows and state-diff identifiers automatically.
    identifiers:
      - type: EMAIL
        expr: member_email
      - type: LOYALTY
        expr: loyalty_number
    attributes: []

# 2. Deterministic Matching Rules
rules:
  - id: email_standard_match
    type: EXACT
    match_keys: [EMAIL]
    canonicalize: EMAIL_STANDARD
    priority: 1
    max_group_size: 10000

  - id: phone_us10_match
    type: EXACT
    match_keys: [PHONE]
    canonicalize: PHONE_US_10
    priority: 2
    max_group_size: 5000

  - id: loyalty_custom_sql
    type: EXACT
    match_keys: [LOYALTY]
    # Custom inline SQL canonicalizer using {val} placeholder
    canonicalize: "REGEXP_REPLACE(UPPER(TRIM({val})), '^0+', '')"
    priority: 3
    max_group_size: 100

# 3. Optional External Probabilistic Edges (Splink / Zingg / ML Pair Tables)
external_edges:
  - id: splink_person_pairs
    table: ml_out.splink_candidate_pairs
    edge_type: SPLINK_PROB
    left_entity_key: unique_id_l
    right_entity_key: unique_id_r
    left_source: source_dataset_l
    right_source: source_dataset_r
    score_expr: match_probability
    min_score: 0.85
    max_degree: 25
    match_reason_expr: match_key
    is_active: true

# 4. Golden Profile Survivorship Rules
survivorship:
  - attribute: email
    strategy: PRIORITY
    source_priority: [crm, loyalty_lookup]
    recency_field: record_updated_at

  - attribute: first_name
    strategy: RECENCY
    recency_field: record_updated_at

  - attribute: phone
    strategy: FREQUENCY
    recency_field: record_updated_at

# 5. Custom Identifier Exclusions (Supplementing use_default_exclusions)
exclusions:
  - type: EMAIL
    value: "%@internal-corp.com"
    match: LIKE
    reason: Internal employee emails
  - type: ANY
    value: "REDACTED"
    match: EXACT
    reason: Masked compliance value across all identifier types

# 6. Manual Stewardship Overrides
overrides:
  - type: FORCE_LINK
    entity_key_a: "crm:1001"
    entity_key_b: "loyalty_lookup:5099"
    reason: Verified VIP account merge
  - type: DO_NOT_LINK
    entity_key_a: "crm:1001"
    entity_key_b: "crm:2044"
    reason: Shared family phone number — distinct individuals
  - type: ISOLATE
    entity_key_a: "crm:9999"
    reason: Shared store kiosk account — never merge
```

---

## 2. Built-In Domain Canonicalizers, Composite Rules & CDC Tombstones

### Composite (`AND`) Match Rules (`COMPOSITE_EXACT`)
Combine weak identifiers (e.g., `FIRST_NAME + LAST_NAME + DOB`) into a single deterministic rule without hand-writing per-source `CONCAT(...)` expressions. Every component must be non-null, non-empty, non-sentinel, and pass `idr_meta.identifier_exclusion`. Assembled tokens are **length-prefixed** (preventing boundary collisions such as `ab`+`c` vs `a`+`bc`) and **SHA-256 hashed by default** (`hash_token: true`):

```yaml
rules:
  - id: name_dob_composite
    type: COMPOSITE_EXACT
    components:
      - { identifier_type: FIRST_NAME, canonicalize: ALPHANUMERIC_UPPER }
      - { identifier_type: LAST_NAME, canonicalize: ALPHANUMERIC_UPPER }
      - { identifier_type: DOB, canonicalize: EXACT }
    max_group_size: 15
    priority: 2
    confidence_weight: 0.90   # Propagated onto identity_edges_current.edge_score
```

### Rule `confidence_weight` on Deterministic Edges
Explicit `confidence_weight` values in `(0.0, 1.0]` propagate directly onto `idr_out.identity_edges_current.edge_score` for both `EXACT` and `COMPOSITE_EXACT` rules (defaulting to `1.0` when unset). Multi-Lens `min_edge_score` filters then apply uniformly across deterministic, composite, and external ML edges, while `EdgeInfo.is_external` accurately distinguishes external pair sources from weighted deterministic edges.

### Zero-Code Declarative Probabilistic Hybrid (`probabilistic_rules:`)
Add fuzzy matching directly in YAML without writing external scoring scripts. Before Stage 4 (`edge_building`), non-strict runs materialize scored candidate pairs into `idr_work.idr_prob_pairs_<id>` and register them in `idr_meta.external_edge_source` so degree capping (`max_degree`), `min_score`, and `entity_kind` isolation apply automatically:

```yaml
probabilistic_rules:
  - id: person_fuzzy
    columns:
      - { name: first_name, match: fuzzy }
      - { name: last_name, match: fuzzy }
      - { name: dob, match: exact }
    blocking_rules: auto
    prior_prob: 0.05
    score_floor: 0.50
    min_score: 0.85
    max_degree: 25
    engine: auto        # auto | splink | sql
```

| Warehouse / Dialect | `engine: auto` Behavior | `engine: splink` Behavior |
| :--- | :--- | :--- |
| **DuckDB** (`[splink]` installed) | Runs real **Splink 4/5 EM** (`DuckDBAPI`, `estimate_u_using_random_sampling` + `estimate_parameters_using_expectation_maximisation`) | Runs real **Splink 4/5 EM**; raises error on missing install or runtime failure |
| **DuckDB** (no `splink` extra) | Falls back to pure-SQL Fellegi–Sunter (`jaro_winkler_similarity`) | Raises actionable `ImportError` (`pip install 'sql-identity-resolution[splink]'`) |
| **Snowflake** | Pure-SQL Fellegi–Sunter using native `JAROWINKLER_SIMILARITY(a, b) / 100.0` | Raises `ValueError` (Splink has no native Snowflake SQL backend) |
| **Databricks / BigQuery / PostgreSQL** | Pure-SQL Fellegi–Sunter using portable exact/prefix similarity | Raises `ValueError` (use `external_edges:` for Splink `SparkAPI` / external EM output) |

> **Tip — Running Splink at scale on Databricks or Snowflake:** Run Splink EM externally (e.g., `SparkAPI` in a Databricks notebook or DuckDB on an extract) and write scored pairs to a warehouse table registered under `external_edges:`. Use the **Probabilistic Threshold Simulator** slider inside `idr ui` (`Identity Studio → Matching Rules`) to preview `net_merges`, `max_cluster_size`, and `chain_risk` before applying a threshold.

### YAML-Native Pre-Commit Circuit Breakers (`circuit_breakers:`)
Persist blast-radius guardrails directly in `idr_meta.config_extension` so every scheduled or UI run vetoes catastrophic merges *before* mutating `idr_out.*_current`:

```yaml
circuit_breakers:
  enabled: true
  max_moved_entities_pct: 15.0
  max_cluster_delta_pct: 20.0
  max_cluster_size: 250
  max_singleton_rate_delta_pct: 10.0
```

CLI flags (`--max-moved-pct`, `--max-cluster-delta-pct`) override persisted YAML values when provided. Tripped breakers raise `CircuitBreakerTripped` (`code = "CIRCUIT_BREAKER_TRIPPED"`).

### CDC / Soft-Delete Tombstones (`deleted_column` / `is_deleted_expr`)
Configure either a boolean `deleted_column` (e.g., `_fivetran_deleted`) or a SQL predicate `is_deleted_expr` (e.g., `op = 'd'` or `deleted_at IS NOT NULL`) on any source. When combined with `deduplicate: true`, deduplication runs **before** evaluating the tombstone predicate so newer deletes supersede older inserts and later updates resurrect entities cleanly. In `INCR` mode, tombstones split affected clusters, purge dissolved clusters/profiles, emit `RETIRED_DELETED` / `SPLIT` rows in `identity_activation_delta`, and advance watermarks monotonically.

---

### Built-In Domain Canonicalizers & Custom SQL

Each deterministic rule in `rules` specifies a `canonicalize` strategy (`idr_core/canonicalizers.py`). You can choose from **9 built-in cross-warehouse canonicalizers** or write **custom inline warehouse SQL**:

| Canonicalizer Name | Behavior | Example Input → Normalized Output |
| :--- | :--- | :--- |
| `EMAIL_STANDARD` | Trims, lowercases, and strips dots (`.`) from the local part of `@gmail.com` / `@googlemail.com` addresses while preserving `+tag` aliases. | `'  John.Doe+vip@Gmail.com '` → `'johndoe+vip@gmail.com'` |
| `EMAIL_STRIP_PLUS` | Performs all `EMAIL_STANDARD` normalizations **plus** strips `+tag` sub-addressing from the local part across all email domains. | `'John.Doe+promo@gmail.com'` → `'johndoe@gmail.com'` |
| `PHONE_DIGITS` | Strips all non-numeric characters (`[^0-9]`); returns `NULL` if fewer than 7 digits remain. | `'+1 (800) 555-0199'` → `'18005550199'` |
| `PHONE_US_10` | Strips non-digits, removes a leading US country code `1` from 11-digit numbers, and returns the 10-digit subscriber number (or `NULL` if `< 7` digits). | `'+1 (415) 555-2671'` → `'4155552671'` |
| `ALPHANUMERIC_UPPER` | Uppercases and strips all non-alphanumeric characters (`[^A-Z0-9]`); returns `NULL` if empty. Ideal for loyalty cards, VINs, and tax/device IDs. | `'vip-9901 a'` → `'VIP9901A'` |
| `LOWERCASE` | `LOWER(TRIM(val))` | `' Alice@Example.com '` → `'alice@example.com'` |
| `UPPERCASE` | `UPPER(TRIM(val))` | `'abc-123'` → `'ABC-123'` |
| `EXACT` / `NONE` | `TRIM(val)` (preserves case and internal punctuation) | `' Token_AbC '` → `'Token_AbC'` |
| **Custom SQL (`{val}`)** | Any SQL expression containing `{val}` (where `{val}` is replaced by `CAST(<identifier_expr> AS VARCHAR)`). | `"REGEXP_REPLACE(LOWER(TRIM({val})), '^0+', '')"` |

> **Empty-Value & Preflight Guardrails**: Any identifier value that normalizes to `NULL` or `''` (e.g., `'REDACTED'` or `'---'` after stripping non-digits) is automatically dropped **before PII hashing and edge building** so redacted records never merge. Stage #1 (**Preflight**) also emits non-blocking warnings when an `identifier_mapping` has no active `idr_meta.rule` or is only mapped on a single source table, and `FULL` runs automatically prune stale memberships for removed or deactivated source tables.

---

## 3. Poison-Pill Exclusions (`idr_meta.identifier_exclusion`)

Bad placeholder identifiers (`null`, `unknown`, `redacted`, `0000000000`, `noreply@...`, `erased_*@anonymized.local`) can link thousands of unrelated customers into a single giant cluster. `sql-identity-resolution` provides three layers of protection:

1. **Built-In Default Exclusion Library (`use_default_exclusions: true`)**:
   - Seeds 33 battle-tested exclusions across `ANY` (`null`, `none`, `n/a`, `na`, `unknown`, `anonymous`, `refused`, `redacted`, `---`), `EMAIL` (`test@%`, `noreply@%`, `no-reply@%`, `noemail@%`, `null@%`, `none@%`, `unknown@%`, `na@%`, `%@example.com`, `%@test.com`, `erased_%@%`, `%@anonymized.%`, `redacted@%`), and `PHONE` (`0000000000`–`9999999999`, `1234567890`).
2. **Custom YAML Exclusions**:
   - Add domain-specific patterns under `exclusions:` with `type` (`EMAIL`, `PHONE`, or `ANY` / `*` for all types) and `match` (`EXACT` or `LIKE`).
   - For `match: LIKE`, SQL wildcards (`%`, `_`) are respected when provided, while bare strings without wildcards (e.g. `value: "donald"`) automatically match substrings (`%donald%`) case-insensitively across DuckDB, Snowflake, BigQuery, and Databricks.
3. **Direct Warehouse Table Management**:
   - Data stewards or upstream ETL jobs can insert rows directly into `idr_meta.identifier_exclusion` without touching YAML:
     ```sql
     INSERT INTO idr_meta.identifier_exclusion
       (identifier_type, identifier_value_pattern, match_type, reason)
     VALUES
       ('PHONE', '8005551212', 'EXACT', 'Corporate call center main line'),
       ('ANY', 'POS_GUEST_%', 'LIKE', 'Anonymous store register tokens');
     ```
   - `idr config apply` preserves manually inserted warehouse rows (use `idr init --reset` to wipe and recreate schemas from scratch).

### Configuration Version History, Ephemeral Dry Run & Rollback

Every applied configuration (via CLI or Identity Studio **Save Config**) writes a versioned snapshot to `idr_out.config_snapshot` keyed by its short SHA-256 hash (`config_hash`):

```bash
# Test a draft YAML ephemerally without overwriting saved idr_meta.* config
idr run --platform duckdb --db demo.duckdb --mode FULL --config candidate.yaml --dry-run

# List applied configuration snapshots
idr config history --platform duckdb --db demo.duckdb

# Roll back to the previous saved configuration (or specify --hash <prefix>)
idr config rollback --platform duckdb --db demo.duckdb
idr config rollback --platform duckdb --db demo.duckdb --hash a1b2c3d4
```

During an ephemeral `--config <yaml> --dry-run`, the runner snapshots existing `idr_meta.*` tables into `idr_work._meta_backup_*`, evaluates the candidate configuration against the dry-run delta metrics (`Edges Delta`, `Clusters Delta`, `Moved Entities`, `New Entities`), and automatically restores `idr_meta.*` in a `finally:` cleanup block.

---

## 4. Manual Identity Stewardship Overrides (`idr_meta.identity_override`)

When automated rules need human-in-the-loop correction, stewards can define overrides via **YAML (`overrides:`)**, the **Web UI Cluster Explorer**, or **direct SQL**:

| Override Type | Effect on Graph Resolution |
| :--- | :--- |
| **`FORCE_LINK`** | Injects a synthetic edge between `entity_key_a` and `entity_key_b` so both records always resolve into the same cluster, even if they share zero identifiers. |
| **`DO_NOT_LINK`** | Removes any direct edge between `entity_key_a` and `entity_key_b`, asymmetrically detaches `max(entity_key_a, entity_key_b)` from any shared identifier anchor group containing both records, and—if the pair remains connected via a multi-hop, multi-identifier bridge—severs edges incident to `max(entity_key_a, entity_key_b)` and re-converges. |
| **`ISOLATE`** | Strips all identifiers from `entity_key_a` prior to edge building so `entity_key_a` is guaranteed to remain a singleton cluster (`resolved_id = entity_key_a`). |

```sql
INSERT INTO idr_meta.identity_override
  (override_id, override_type, entity_key_a, entity_key_b, reason, created_by, is_active)
VALUES
  ('ov_vip_1', 'FORCE_LINK', 'crm:1001', 'orders:8842', 'Confirmed same customer by support ticket #492', 'steward@company.com', TRUE);
```

---

## 5. GDPR / CCPA Right-to-be-Forgotten (`idr privacy forget`)

To comply with data deletion requests (GDPR Article 17 / CCPA), `PrivacyManager` (`idr_core/privacy.py`) purges an entity (or all entities matching an identifier value) across every IDR output and work table and writes a permanent compliance receipt into `idr_meta.privacy_audit_log`.

### CLI Usage

```bash
# Forget a specific entity key across all IDR output & work tables
idr privacy forget --platform duckdb --db demo.duckdb \
  --entity-key "crm:10042" \
  --reason "GDPR erasure request #REQ-2026-881"

# Or forget all entities associated with an email/phone identifier value
idr privacy forget --platform duckdb --db demo.duckdb \
  --identifier "alice@example.com" \
  --reason "CCPA consumer deletion request"
```

### What Gets Purged & Logged
1. Resolves all target `entity_key` values and affected `resolved_id` clusters.
2. Deletes matching rows from:
   - `idr_out.identity_resolved_membership_current`
   - `idr_out.identity_identifiers_current`
   - `idr_out.resolved_id_crosswalk`
   - `idr_work.entities_delta`, `idr_work.identifiers_extracted`, `idr_work.identifiers_all`, `idr_work.edges_new`, `idr_work.lp_labels`
3. Recomputes or removes affected cluster summaries in `idr_out.identity_clusters_current` and `idr_out.golden_profiles`.
4. Inserts an immutable Zero-PII audit record (`request_id`, `search_type`, `target_hash`, `resolved_id_hash`, `entities_purged`, `edges_purged`, `profiles_purged`, `status`, `requested_by`, `reason`, `executed_at`) into `idr_meta.privacy_audit_log`.

---

## 6. Multi-Lens Identity Views (`lenses:`)

### Why Lenses Matter: The "One Golden Graph" Trap

Most identity engines force an entire organization into a single definition of identity—a compromise that satisfies nobody:
- **Too aggressive** for Fraud, Compliance, or Auth teams (merging two family members or colleagues because they shared a phone or office address breaks access control and clinical/financial safety).
- **Too strict** for Analytics, Attribution, or Care-Coordination teams (under-counting household reach or multi-channel behavior when only exact government/account IDs are allowed).

Historically, teams worked around this by duplicating ETL pipelines across multiple projects—multiplying warehouse compute costs $N\times$ and causing cluster IDs to drift out of sync.

**Multi-Lens Identity Views** solve this in a **single warehouse pass**: Stages 1–4 (extraction, canonicalization, exclusions, and superset edge building into `idr_work.edges_new`) execute **once**, and the post-graph **Multi-Lens** sub-stage projects each lens's policy independently over that superset edge graph—giving every team its own isolated membership, stabilized `resolved_id`s, lens-scoped Golden Profiles (`idr_out.golden_profiles_<lens>`), Semantic Views, and Governed Segments.

| Domain | High-Precision Lens | Broader Grouping Lens |
| :--- | :--- | :--- |
| **Retail / Commerce** | `strict_person` (`[EMAIL, CUSTOMER_ID]`) — Loyalty, Auth, Privacy | `household` (`[EMAIL, PHONE, ADDRESS_ID]`) — Attribution, Household Reach |
| **Healthcare** | `clinical_patient` (`[MRN, SSN]`) — EHR Care & HIPAA Boundaries | `family_billing` (`[MRN, GUARANTOR_PHONE, ADDRESS_ID]`) — Billing & Outreach |
| **B2B / Enterprise** | `contact_individual` (`[WORK_EMAIL, CONTACT_ID]`) — User Seat / ABM | `buying_committee` (`[DOMAIN, EIN]`) — Account-Level Rollups |
| **Financial / Fintech** | `kyc_verified` (`[GOV_ID, ACCOUNT_ID]`) — Risk & Compliance | `counterparty_network` (`[EMAIL, PHONE, DEVICE_ID]`) — Fraud Ring Signals |

### Configuration (`lenses:`) & Materialized Lens Profiles

Add an optional `lenses:` list (plus `golden_profile_options.lenses` if you want lens-specific surviving golden profile tables) to your `config.yaml`, create lenses via `idr lenses create`, or configure them in **Identity Studio → 2. Matching Rules → Multi-Lens Views**:

```yaml
lenses:
  - id: strict_person
    include_types: [EMAIL, CUSTOMER_ID]

  - id: household
    include_types: [EMAIL, PHONE, ADDRESS_ID, CUSTOMER_ID]
    max_group_size: 25

  - id: instore_only
    include_types: [PHONE, INSTORE_ACCOUNT_ID, CUSTOMER_ID]
    exclude_types: [ADDRESS_ID]
    source_filter: ["*instore*"]

golden_profile_options:
  emit_provenance: true
  emit_quality: true
  lenses: ["strict_person", "household"]   # Materializes idr_out.golden_profiles_<lens>
```

| Field | Description |
| :--- | :--- |
| `id` | Unique identifier for the lens (alphanumeric/underscores). |
| `include_types` | Optional allow-list of identifier types (e.g. `["EMAIL", "PHONE"]`). Empty = all active rule types. `MANUAL_OVERRIDE` (`FORCE_LINK`) edges are preserved. |
| `exclude_types` | Optional deny-list of identifier types to omit from this lens. |
| `source_filter` | Optional list of source-ID glob patterns (e.g. `["crm*", "*instore*"]`) to isolate brands, regions, or channels. |
| `max_group_size` | Optional cluster-size guardrail specific to this lens. |

### How It Works & Output Tables
1. **Metadata (`idr_meta.lens_definition`)**: Stores active lens definitions and is included in `idr_out.config_snapshot` for versioning and rollback.
2. **Per-Lens Graph Resolution (`resolve_lens`)**: Filters `idr_work.edges_new` (and historical `idr_out.identity_edges_current` in `INCR` mode) by `include_types`, `exclude_types`, `source_filter`, and `ISOLATE`/`DO_NOT_LINK` overrides, runs connected-components label propagation, and stabilizes `resolved_id` independently per lens.
3. **Materialized Outputs**:
   - `idr_out.identity_lens_membership_current` (`lens_id`, `entity_key`, `resolved_id`, `updated_at`, `run_id`)
   - `idr_out.identity_lens_clusters_current` (`lens_id`, `resolved_id`, `cluster_size`, `updated_at`, `run_id`)
   - `idr_out.golden_profiles_<lens>` (when listed under `golden_profile_options.lenses`)

### CLI, Semantic & UI Usage

```bash
# Run all configured lenses in one pass (default)
idr run -p duckdb --db warehouse.duckdb --mode FULL

# Create or manage lenses declaratively from CLI
idr lenses create strict_person -p duckdb --db warehouse.duckdb --include EMAIL,CUSTOMER_ID --json
idr lenses list -p duckdb --db warehouse.duckdb --json

# Compare cluster boundaries between two lenses (merged-in-A-only vs merged-in-B-only)
idr lenses diff strict_person household -p duckdb --db warehouse.duckdb --limit 25 --json

# Publish Zero-PII Semantic Views or materialize Governed Segments scoped to a specific lens
idr semantic inspect -p duckdb --db warehouse.duckdb --lens strict_person --json
idr semantic export -p duckdb --db warehouse.duckdb --lens strict_person --format snowflake --json
idr segments create strict_high_tier -p duckdb --db warehouse.duckdb --lens strict_person --filter "tier = 'GOLD'" --json
```

In the Web UI:
- **Identity Studio → 2. Matching Rules**: Configure lenses using the **Include types**, **Exclude types**, and **Source filter** dropdowns.
- **Identity Studio → 4. Run & Verify**: Optionally select a single **Target Lens**, and monitor **Multi-Lens Views** runtime and row counts.
- **Explorer (`/explorer`)**: Switch between **Primary Graph** and any lens using the **Lens** dropdown, or click **Compare Lenses** (`diff_lenses_summary` in MCP) to audit cross-lens merge differences.
- **Semantic & Segments (`/semantic`)**: Switch the top-right **Lens selector** to inspect catalog stats, export semantic YAML, or materialize governed segments per lens.

---

## Security, Auth & Runtime Environment Reference

For the full deployment checklist, OIDC/PyJWT architecture, SSRF protection, and fail-closed RTBF details, see [Security & Hardening](security.md).

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `IDR_AUTH_ISSUER` | `""` | Expected OIDC issuer URL (`iss` claim). |
| `IDR_AUTH_AUDIENCE` | `"account"` | Expected OIDC audience (`aud` claim, strictly enforced). |
| `IDR_AUTH_JWKS_URL` | `""` | Explicit JWKS endpoint URL. |
| `IDR_ALLOW_INSECURE_DEV_AUTH` | `"false"` | Loopback-only local dev auth override. |
| `IDR_ENFORCE_RBAC` | `"false"` | Require explicit write roles (`admin`/`operator`/`write`) on mutating routes (and enforce `IDR_ADMIN_USERS` in managed apps). |
| `IDR_ADMIN_USERS` | `""` | Comma-separated admin emails/usernames for Databricks Apps & Snowflake SPCS when `IDR_ENFORCE_RBAC=true` (others default to `viewer`). |
| `IDR_TRUSTED_PROXIES` | `""` | Comma-separated CIDR/IP allow-list for forwarded identity headers in Databricks Apps & Snowflake SPCS mode. |
| `IDR_ENABLE_REMOTE_MCP` | `"false"` | Opt-in mount for authenticated, per-user-scoped `/mcp`. |
| `IDR_RATE_LIMIT_PER_MINUTE` | `"300"` | Per-IP sliding-window API rate limit (`/api/health` and `/metrics` exempt). |
| `IDR_BIND_HOST` | `"127.0.0.1"` | Host interface binding for Docker Compose ports. |
| `IDR_LLM_MASK_PII` | `"true"` | Defense-in-depth PII masking (non-optional for remote LLM endpoints). |
| `IDR_PII_ACCESS` | `"masked"` | MCP tool output masking mode (`"masked"` default; `"full"` explicit opt-in). |


