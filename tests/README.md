# Tests

Unit, integration, security, and hygiene tests for `sql-identity-resolution` using **pytest**.

## Running Tests

```bash
# Run the full test suite (recommended)
pytest -q

# Run a specific domain test file
pytest tests/test_repo_hygiene.py -v

# Opt-in live cloud smoke tests (when warehouse credentials are configured)
pytest tests/test_cloud_dialects_live.py -v
```

## Key Test Domains

Tests are organized by architectural domain (`<= 1,050` lines/file) using shared `duckdb_adapter` and `seeded_duckdb_adapter` fixtures in `tests/conftest.py`:

- **Core engine & stages:** `test_core.py`, `test_config.py`, `test_stages.py`, `test_output_stage.py`, `test_profile_builder.py`, `test_pipeline_e2e.py`, `test_scale_and_invariants.py`, `test_external_edges*.py`
- **Multi-dialect & schema parity:** `test_cloud_adapters_unit.py`, `test_schema_ddl_sync.py`, `test_cloud_dialects_live.py`
- **API, auth & security:** `test_api.py`, `test_auth.py`, `test_session_store.py`, `test_security*.py`, `test_privacy*.py`
- **Semantic, segments & AI:** `test_semantic*.py`, `test_segments*.py`, `test_ai*.py`
- **MCP & Domain Context (`idr_context`):** `test_mcp_server.py`, `test_idr_context*.py`
- **Benchmarks & examples:** `test_splink_hybrid_example.py`, `test_abt_buy_product_example.py`, `test_ncvr_scale_example.py`
- **Repo hygiene & docs integrity:** `test_repo_hygiene.py` (enforces module sizes, `idr_core` / `idr_context` boundary, `docs/` link/reader checks via `tools/ci/verify_pages_docs.py`, and synced MCP tool counts)

## Test Design Principles

1. **Deterministic**: Same inputs always produce the same outputs.
2. **Isolated**: Fast unit tests with shared DuckDB fixtures and mocks.
3. **Multi-dialect**: Core SQL generation is verified across DuckDB, Snowflake, BigQuery, and Databricks.
4. **Domain-named**: Name new test files after the architectural domain (`test_<domain>.py`), never after sprints or PRs.
