---
title: Try on Your Own Data
---

# Try SQL Identity Resolution on Your Own Data (Zero Risk)

You don't need production permissions—or even a cloud warehouse—to test `sql-identity-resolution` on your real tables. Choose the path that matches where your data lives today.

---

## Install (`v0.9.0` Wheel)

Install from the pre-built `v0.9.0` GitHub Releases wheel (swap `duckdb` for `snowflake`, `bigquery`, or `databricks`, or use `[all]`):

```bash
pip install "sql-identity-resolution[duckdb,api,mcp,context] @ https://github.com/anilkulkarni87/sql-identity-oss/releases/download/v0.9.0/sql_identity_resolution-0.9.0-py3-none-any.whl"
```

---

## Path A: Local CSV or Parquet Files (2 Minutes, Zero Cloud Access)

Ideal if you want to evaluate on two exported extracts (e.g., `crm.csv` + `orders.csv`, or `patients_a.parquet` + `patients_b.parquet`) completely locally on your laptop.

```bash
# 1. Load 2+ CSV or Parquet files into a local DuckDB database (requires DuckDB CLI or Python)
duckdb my_data.duckdb -c "
  CREATE TABLE crm AS SELECT * FROM 'crm.csv';
  CREATE TABLE orders AS SELECT * FROM 'orders.csv';
"

# 2. Initialize IDR schemas and auto-generate a starting YAML config from your columns
idr init --db my_data.duckdb
idr bootstrap --db my_data.duckdb -o idr_config.yaml --apply

# 3. Preview matches safely before writing output tables
idr run --db my_data.duckdb --mode FULL --config idr_config.yaml --dry-run

# 4. Run full resolution with Golden Layer v2 provenance & quality scoring
idr run --db my_data.duckdb --mode FULL \
  --emit-profile-provenance \
  --emit-profile-quality

# 5. Open the visual Graph Explorer & Identity Studio (http://127.0.0.1:8000)
idr ui --db my_data.duckdb
```

No `duckdb` CLI installed? Load the files with Python instead:

```python
import duckdb

con = duckdb.connect("my_data.duckdb")
con.execute("CREATE TABLE crm AS SELECT * FROM read_csv_auto('crm.csv')")
con.execute("CREATE TABLE orders AS SELECT * FROM read_csv_auto('orders.csv')")
con.close()
```

---

## Path B: Isolated POC on Your Warehouse (Snowflake, BigQuery, Databricks)

`sql-identity-resolution` automatically detects your existing local credentials (`~/.snowflake/connections.toml`, `gcloud` ADC, `~/.databrickscfg`, or `~/.dbt/profiles.yml`). Setting **`IDR_SCHEMA_PREFIX=idr_poc_`** writes everything into isolated scratch schemas (`idr_poc_idr_meta`, `idr_poc_idr_work`, `idr_poc_idr_out`) so you **never touch existing tables or production schemas**.

```bash
# 1. Isolate all IDR metadata, staging, and output schemas
export IDR_SCHEMA_PREFIX=idr_poc_

# 2. Verify connectivity & permissions (swap `snowflake` for `bigquery --project <proj>` or `databricks`)
idr doctor -p snowflake

# 3. Initialize isolated POC schemas and inspect your raw tables
idr init -p snowflake
idr discover tables -p snowflake --schema YOUR_RAW_SCHEMA --json

# 4. Auto-profile your tables into a reviewable YAML config (does NOT run against prod)
idr bootstrap -p snowflake --schema YOUR_RAW_SCHEMA -o idr_config.yaml

# 5. Review idr_config.yaml, then run a non-committing dry run
idr config validate -f idr_config.yaml --json
idr run -p snowflake --config idr_config.yaml --mode FULL --dry-run

# 6. Happy with the dry run? Apply & execute inside idr_poc_* schemas
idr config apply -p snowflake -f idr_config.yaml
idr run -p snowflake --mode FULL --emit-profile-provenance --emit-profile-quality
```

> **Tip — Databricks & BigQuery Flags:**
> - **BigQuery:** Pass `--project <gcp-project> --location <US|EU|...>` matching the region of your raw datasets.
> - **Databricks:** Pass `--connection <profile>` if your `~/.databrickscfg` uses a named profile, and optionally set `DATABRICKS_CATALOG`.
> - **Zero-PII AI Draft (optional):** Replace `idr bootstrap` with `idr ai generate-config -p <platform> --schema YOUR_RAW_SCHEMA -o idr_config.yaml` (only schema metadata & aggregate overlap stats leave the warehouse—never raw rows).

---

## Path C: Let Your AI Coding Agent Run the POC

Already using **Claude Code**, **Cursor**, **Codex**, or **Antigravity**? Attach [`SKILL.md`](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/skills/sql-identity-resolution/SKILL.md) or the MCP server (`idr mcp`), then paste this prompt:

> *"Using the `sql-identity-resolution` skill (or `idr` CLI with `--json`), run an isolated POC on schema `YOUR_RAW_SCHEMA` with `IDR_SCHEMA_PREFIX=idr_poc_`. Discover the tables and columns, generate and validate `idr_config.yaml`, run `--dry-run` first, and summarize cluster sizes, top skipped identifier groups, and potential over-merge risks before running live."*

---

## Sanity-Check Your Results in 60 Seconds

Run these four SQL queries against `idr_out.*` (or `idr_poc_idr_out.*` if using `IDR_SCHEMA_PREFIX=idr_poc_`):

### 1. Cluster Size Distribution (Catch Over-Merges Immediately)

```sql
SELECT
  CASE
    WHEN cluster_size = 1 THEN '1 (singleton)'
    WHEN cluster_size = 2 THEN '2'
    WHEN cluster_size BETWEEN 3 AND 5 THEN '3-5'
    WHEN cluster_size BETWEEN 6 AND 20 THEN '6-20'
    ELSE '21+ (inspect!)'
  END AS size_bucket,
  COUNT(*) AS clusters,
  SUM(cluster_size) AS entities
FROM idr_out.identity_clusters_current
GROUP BY 1
ORDER BY 1;
```

### 2. Inspect Sample Merged Entities

```sql
SELECT m.resolved_id, m.entity_key, c.cluster_size, c.confidence_score, c.primary_reason
FROM idr_out.identity_resolved_membership_current m
JOIN idr_out.identity_clusters_current c ON m.resolved_id = c.resolved_id
WHERE c.cluster_size BETWEEN 2 AND 5
ORDER BY c.confidence_score DESC
LIMIT 25;
```

### 3. Check Quarantined Poison-Pill Identifiers

```sql
SELECT identifier_type, identifier_value_norm, group_size, max_allowed, reason
FROM idr_out.skipped_identifier_groups
ORDER BY group_size DESC
LIMIT 20;
```

### 4. Check Golden Profile Completeness & Conflicts

```sql
SELECT
  COUNT(*) AS profiles,
  ROUND(AVG(completeness_score), 3) AS avg_completeness,
  SUM(CASE WHEN has_conflicts THEN 1 ELSE 0 END) AS profiles_with_conflicts
FROM idr_out.golden_profile_quality;
```

---

## Quick Fixes for the 3 Most Common First-Run Issues

| What You Saw | Likely Cause | Fix in `idr_config.yaml` |
| :--- | :--- | :--- |
| Duplicate `entity_key` error | Raw staging/CDC table has multiple rows per key | Set `deduplicate: true` (and `dedup_order_by: updated_at DESC`) on that source entry. |
| Giant cluster (`21+` or `100+` rows) | Placeholder value (`noreply@`, `0000000000`, shared inbox) | Keep `use_default_exclusions: true`, add custom `exclusions:`, or lower `max_group_size`. |
| Valid households/offices merged into one person | Shared `PHONE` or `ADDRESS` linked distinct people | Define **Multi-Lens Views** (`lenses:`) separating `strict_person` (`[EMAIL]`) from `household` (`[EMAIL, PHONE, ADDRESS]`). |

---

## Domain Blueprints & Next Steps

Need inspiration for domain-specific rules that auto-profiling cannot infer alone (such as facility-scoped MRNs, B2B free-email exclusions, or KYC survivorship priority)? Browse the validated YAML blueprints in [`examples/templates/`](https://github.com/anilkulkarni87/sql-identity-oss/tree/main/examples/templates):

- **Retail**: [`examples/templates/retail/`](https://github.com/anilkulkarni87/sql-identity-oss/tree/main/examples/templates/retail) — `PRIMARY`/`EVENT` separation + `strict_person` vs `household` lenses
- **Healthcare**: [`examples/templates/healthcare/`](https://github.com/anilkulkarni87/sql-identity-oss/tree/main/examples/templates/healthcare) — `entity_kind: patient`/`provider` isolation + facility-scoped `MRN` via `issuer`
- **Financial**: [`examples/templates/financial/`](https://github.com/anilkulkarni87/sql-identity-oss/tree/main/examples/templates/financial) — tight `SSN` `max_group_size` + KYC-first survivorship priority
- **B2B SaaS**: [`examples/templates/b2b_saas/`](https://github.com/anilkulkarni87/sql-identity-oss/tree/main/examples/templates/b2b_saas) — free email domain exclusions + `contact` vs `organization` lenses

## Zero-Footprint Cleanup

- **Local DuckDB:** `rm my_data.duckdb idr_config.yaml`
- **Cloud Warehouse:** Drop the three isolated schemas (`idr_poc_idr_meta`, `idr_poc_idr_work`, `idr_poc_idr_out`). Your source tables were never modified.

Ready to go deeper? Continue to [Getting Started & Installation](getting-started.md), [Configuration & Governance](configuration-and-governance.md), or [Domain Context (`idr_context`)](domain-context.md).
