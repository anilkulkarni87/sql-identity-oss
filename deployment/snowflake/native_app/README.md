# SQL Identity Resolution — Snowflake Native App

Zero-copy, warehouse-native deterministic identity resolution running entirely inside your Snowflake account.

## Quick Setup (Consumer)

1. Bind your compute warehouse and source tables (read-only `SELECT` references):
   - `idr_warehouse`: Compute warehouse for IDR jobs.
   - `source_tables`: One or more tables to resolve.
2. Apply your YAML configuration:
   ```sql
   CALL core.apply_config('<your-idr-yaml>');
   ```
3. Run identity resolution:
   ```sql
   CALL core.run_idr('FULL', 30, TRUE);
   CALL core.get_status();
   ```
4. Query outputs in `idr_out` (`identity_clusters_current`, `identity_resolved_membership_current`, `golden_profiles`, `identity_activation_delta`).
5. Optional: start the bundled web UI and remote `/mcp` endpoint inside Snowpark Container Services (SPCS):
   ```sql
   CALL core.start_ui_service('MY_COMPUTE_POOL', '/my_db/my_schema/my_repo');
   ```
