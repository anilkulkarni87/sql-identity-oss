"""Tests for Golden Layer v2: type safety, schema drift, provenance, quality, and lens profiles."""

from __future__ import annotations

import copy

import pytest
from fastapi.testclient import TestClient

import idr_api.dependencies as deps
from idr_api.dependencies import get_manager
from idr_api.main import app
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.config import apply_config_to_warehouse, sql_to_config, validate_config
from idr_core.profile_builder import ProfileBuilder
from idr_core.profile_provenance import (
    build_provenance_select_sql,
    reconcile_attribute_types,
    validate_golden_profile_options,
)
from idr_core.runner import IDRRunner, RunConfig


def _seed_two_source_env(adapter: DuckDBAdapter):
    adapter.execute("CREATE SCHEMA raw")
    adapter.execute("""
        CREATE TABLE raw.crm (
            customer_id VARCHAR,
            email VARCHAR,
            zip_code INTEGER,
            city VARCHAR,
            tier VARCHAR,
            marketing_opt_in BOOLEAN,
            updated_at TIMESTAMP
        )
    """)
    adapter.execute("""
        INSERT INTO raw.crm VALUES
        ('c1', 'alice@acme.io', 94105, 'San Francisco', 'SILVER', TRUE, TIMESTAMP '2026-01-01 00:00:00'),
        ('c2', 'bob@acme.io', 78701, 'Austin', 'BRONZE', FALSE, TIMESTAMP '2026-01-01 00:00:00')
    """)
    adapter.execute("""
        CREATE TABLE raw.web (
            web_id VARCHAR,
            email VARCHAR,
            zip_code VARCHAR,
            tier VARCHAR,
            ltv DOUBLE,
            updated_at TIMESTAMP
        )
    """)
    adapter.execute("""
        INSERT INTO raw.web VALUES
        ('w1', 'alice@acme.io', '94105-1234', 'GOLD', 250.5, TIMESTAMP '2026-01-05 00:00:00'),
        ('w2', 'carol@acme.io', '10001', 'GOLD', 100.0, TIMESTAMP '2026-01-03 00:00:00')
    """)
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.crm",
                "entity_key": "customer_id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [
                    {"name": "zip_code", "expr": "zip_code"},
                    {"name": "city", "expr": "city"},
                    {"name": "tier", "expr": "tier"},
                    {"name": "marketing_opt_in", "expr": "marketing_opt_in"},
                ],
            },
            {
                "id": "web",
                "table": "raw.web",
                "entity_key": "web_id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [
                    {"name": "zip_code", "expr": "zip_code"},
                    {"name": "tier", "expr": "tier"},
                    {"name": "ltv", "expr": "ltv"},
                ],
            },
        ],
        "rules": [
            {"id": "exact_email", "match_keys": ["email"], "canonicalize": "LOWERCASE", "priority": 1},
        ],
        "survivorship": [
            {"attribute": "zip_code", "strategy": "RECENCY"},
            {"attribute": "city", "strategy": "PRIORITY", "source_priority": ["crm"]},
            {"attribute": "tier", "strategy": "RECENCY"},
            {"attribute": "ltv", "strategy": "AGG_SUM"},
            {"attribute": "marketing_opt_in", "strategy": "ANY_TRUE"},
        ],
        "lenses": [
            {"id": "crm_only", "include_types": ["EMAIL"], "source_filter": ["crm"]},
        ],
    }
    return cfg


def test_cross_source_mixed_type_union_and_reconciliation():
    adapter = DuckDBAdapter(":memory:")
    try:
        cfg = _seed_two_source_env(adapter)
        apply_config_to_warehouse(adapter, cfg)
        res = IDRRunner(adapter).run(RunConfig(run_mode="FULL", strict=True))
        assert res.status == "SUCCESS"
        # zip_code was INTEGER in crm and VARCHAR in web -> reconciled cleanly to string without crash
        rows = {
            r["resolved_id"]: r
            for r in adapter.query("SELECT * FROM idr_out.golden_profiles")
        }
        assert len(rows) == 3
        alice = next(r for r in rows.values() if r["city"] == "San Francisco")
        assert str(alice["zip_code"]) == "94105-1234"
        assert alice["tier"] == "GOLD"
        assert alice["marketing_opt_in"] is True

        # Check 4-dialect type reconciliation rules directly
        for dialect, expected_num, expected_str in [
            ("bigquery", "FLOAT64", "STRING"),
            ("snowflake", "DOUBLE", "VARCHAR"),
            ("databricks", "DOUBLE", "STRING"),
        ]:
            cols_stub = {
                "raw.a": [{"name": "score", "type": "INT"}, {"name": "code", "type": "INT"}],
                "raw.b": [{"name": "score", "type": "FLOAT"}, {"name": "code", "type": "STRING"}],
            }
            casts, nulls = reconcile_attribute_types(
                [{"table_id": "a", "table_fqn": "raw.a"}, {"table_id": "b", "table_fqn": "raw.b"}],
                {"a": {"score": "score", "code": "code"}, "b": {"score": "score", "code": "code"}},
                {"score": {"attribute_name": "score"}, "code": {"attribute_name": "code"}},
                dialect,
                lambda fqn: cols_stub[fqn],
            )
            assert casts["score"] == expected_num
            assert casts["code"] == expected_str
            assert nulls["code"] == expected_str
    finally:
        adapter.close()


def test_opt_in_provenance_quality_lens_and_incr_drift_plus_api_mcp(monkeypatch):
    adapter = DuckDBAdapter(":memory:")
    try:
        cfg = _seed_two_source_env(adapter)
        cfg["golden_profile_options"] = {
            "emit_provenance": True,
            "emit_quality": True,
            "lenses": ["crm_only"],
        }
        assert validate_config(cfg) is True
        apply_config_to_warehouse(adapter, cfg)
        loaded = sql_to_config(adapter)
        assert loaded["golden_profile_options"] == cfg["golden_profile_options"]

        res1 = IDRRunner(adapter).run(RunConfig(run_mode="FULL", strict=True))
        assert res1.status == "SUCCESS"

        # 1. Verify golden_profile_provenance on conflicting + non-conflicting + aggregated fields
        prov = {
            (r["resolved_id"], r["attribute_name"]): r
            for r in adapter.query("SELECT * FROM idr_out.golden_profile_provenance")
        }
        alice_rid = adapter.query_one(
            "SELECT resolved_id FROM idr_out.identity_resolved_membership_current WHERE entity_key = 'crm:c1'"
        )
        assert prov[(alice_rid, "tier")]["winning_source_id"] == "web"
        assert prov[(alice_rid, "tier")]["winning_record_key"] == "w1"
        assert prov[(alice_rid, "tier")]["distinct_values"] == 2
        assert bool(prov[(alice_rid, "tier")]["has_conflict"]) is True
        assert prov[(alice_rid, "city")]["winning_source_id"] == "crm"
        assert bool(prov[(alice_rid, "city")]["has_conflict"]) is False
        assert prov[(alice_rid, "ltv")]["winning_source_id"] == "__AGGREGATED__"

        # 2. Verify golden_profile_quality metrics (1:1 with clusters)
        qual = {
            r["resolved_id"]: r
            for r in adapter.query("SELECT * FROM idr_out.golden_profile_quality")
        }
        assert len(qual) == 3
        aq = qual[alice_rid]
        assert aq["total_attributes"] == 5
        assert aq["populated_attributes"] == 5
        assert pytest.approx(aq["completeness_score"], rel=1e-3) == 1.0
        assert aq["contributing_sources"] == 2
        assert aq["conflicting_attributes"] == 2  # zip_code + tier
        assert bool(aq["has_conflicts"]) is True

        # 3. Verify lens-scoped golden profile table materialized for crm_only
        assert adapter.table_exists("idr_out.golden_profiles_crm_only") is True
        crm_profiles = adapter.query("SELECT * FROM idr_out.golden_profiles_crm_only")
        assert len(crm_profiles) == 2

        # 4. Verify INCR run handles updated value and added attribute (schema-drift auto-rebuild)
        adapter.execute(
            "UPDATE raw.crm SET city = 'Oakland', updated_at = TIMESTAMP '2026-01-06 00:00:00' WHERE customer_id = 'c1'"
        )
        res_incr = IDRRunner(adapter).run(RunConfig(run_mode="INCR", strict=True))
        assert res_incr.status == "SUCCESS"
        assert (
            adapter.query_one(
                f"SELECT city FROM idr_out.golden_profiles WHERE resolved_id = '{alice_rid}'"
            )
            == "Oakland"
        )

        # Direct ProfileBuilder(INCR) after adding a survivorship rule auto-falls back to FULL rebuild cleanly
        cfg2 = copy.deepcopy(cfg)
        cfg2["sources"][0]["attributes"].append({"name": "email", "expr": "email"})
        cfg2["survivorship"].append({"attribute": "email", "strategy": "PRIORITY", "source_priority": ["crm"]})
        apply_config_to_warehouse(adapter, cfg2)
        ProfileBuilder(adapter).build_profiles(
            "run_drift_incr", run_mode="INCR", emit_provenance=True, emit_quality=True
        )
        cols = {c["name"].lower() for c in adapter.get_table_columns("idr_out.golden_profiles")}
        assert "email" in cols

        # 5. Verify Explorer API & MCP get_golden_profile return provenance & quality
        monkeypatch.setattr(deps, "OIDC_ISSUER", "")
        monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
        mgr = get_manager()
        dev_key = deps.get_user_key({"sub": "dev-user", "email": "dev@local", "roles": ["admin"]})
        mgr.set_adapter(adapter, {"platform": "duckdb"})
        mgr.set_adapter_for_user(dev_key, adapter, {"platform": "duckdb"})
        client = TestClient(app, raise_server_exceptions=False)
        resp = client.get(f"/api/clusters/{alice_rid}")
        assert resp.status_code == 200
        detail = resp.json()
        assert detail["golden_profile_quality"]["total_attributes"] == 6
        assert detail["golden_profile_provenance"]["tier"]["winning_source_id"] == "crm"

        import idr_mcp.server as mcp_srv

        monkeypatch.setattr(mcp_srv, "get_adapter", lambda: adapter)
        monkeypatch.setenv("IDR_PII_ACCESS", "masked")
        mcp_gp = mcp_srv.get_golden_profile(alice_rid)
        assert mcp_gp["quality"]["total_attributes"] == 6
        assert mcp_gp["provenance"]["tier"]["winning_source_id"] == "crm"
        # winning_record_key respects PII masking when IDR_PII_ACCESS=masked
        assert mcp_gp["provenance"]["tier"]["winning_record_key"] != "c1"
    finally:
        try:
            mgr = get_manager()
            mgr._adapter = None
            mgr._user_adapters.clear()
        except Exception:
            pass
        adapter.close()


def test_zero_overhead_when_opt_in_disabled_and_preflight_warns_unruled_attr():
    adapter = DuckDBAdapter(":memory:")
    try:
        cfg = _seed_two_source_env(adapter)
        # Map an extra attribute without adding a survivorship rule -> Preflight warns clearly
        cfg["sources"][0]["attributes"].append({"name": "unruled_note", "expr": "email"})
        apply_config_to_warehouse(adapter, cfg)
        res = IDRRunner(adapter).run(RunConfig(run_mode="FULL", strict=True))
        assert res.status == "SUCCESS"
        assert adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_provenance") == 0
        assert adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_quality") == 0
        assert adapter.table_exists("idr_out.golden_profiles_crm_only") is False
        assert any("unruled_note" in w and "no active rule" in w for w in res.warnings)
    finally:
        adapter.close()


def test_unknown_lens_in_golden_options_rejected_and_4dialect_provenance_sql():
    with pytest.raises(ValueError, match="unknown lens"):
        validate_golden_profile_options({"lenses": ["missing_lens"]}, config={"lenses": [{"id": "crm_only"}]})

    rules = [
        {"attribute_name": "email", "strategy": "PRIORITY_RECENCY", "source_priority_list": '["crm"]'},
        {"attribute_name": "tier", "strategy": "RECENCY", "row_group": "grp"},
        {"attribute_name": "store_id", "strategy": "FREQUENCY"},
        {"attribute_name": "ltv", "strategy": "AGG_SUM"},
    ]
    for dialect in ("duckdb", "snowflake", "bigquery", "databricks"):
        sql = build_provenance_select_sql(dialect, "run_1", rules, {"crm": "crm"})
        assert "UNION ALL" in sql
        assert "__AGGREGATED__" in sql
        assert "_idr_group_grp" in sql
        assert "_idr_frequency_rank_store_id" in sql
        if dialect == "snowflake":
            assert "CAST(GET(ARRAY_AGG(" in sql
            assert "AS VARCHAR) AS winning_source_id" in sql
            assert "AS TIMESTAMP_NTZ) AS winning_recency_ts" in sql

    assert hasattr(ProfileBuilder, "build_profiles")


def test_recency_field_resolves_mapped_attribute_across_sources():
    adapter = DuckDBAdapter(":memory:")
    try:
        cfg = _seed_two_source_env(adapter)
        # Neither raw.crm nor raw.web has a physical column named 'mapped_ts'; map it via attributes.
        cfg["sources"][0]["attributes"].append({"name": "mapped_ts", "expr": "updated_at"})
        cfg["sources"][1]["attributes"].append({"name": "mapped_ts", "expr": "updated_at"})
        cfg["survivorship"] = [
            {"attribute": "tier", "strategy": "RECENCY", "recency_field": "mapped_ts"},
        ]
        apply_config_to_warehouse(adapter, cfg)
        res = IDRRunner(adapter).run(
            RunConfig(run_mode="FULL", strict=True, emit_profile_provenance=True, emit_profile_quality=True)
        )
        assert res.status == "SUCCESS"
        assert adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_provenance") >= 1
        assert (
            adapter.query_one(
                "SELECT tier FROM idr_out.golden_profiles WHERE resolved_id = 'crm:c1'"
            )
            == "GOLD"
        )
    finally:
        adapter.close()


def test_snowflake_golden_profiles_scalar_cast_eliminates_variant():
    from idr_core.survivorship import build_survivorship_expr

    str_expr = build_survivorship_expr(
        "first_name",
        {"strategy": "RECENCY", "_cast_type": "VARCHAR"},
        dialect="snowflake",
    )
    assert str_expr.startswith("CAST(GET(ARRAY_AGG(")
    assert str_expr.endswith("AS VARCHAR) AS first_name")

    num_expr = build_survivorship_expr(
        "loyalty_score",
        {"strategy": "PRIORITY", "source_priority_list": '["ecom", "crm"]', "_cast_type": "DOUBLE"},
        dialect="snowflake",
    )
    assert num_expr.startswith("CAST(GET(ARRAY_AGG(")
    assert num_expr.endswith("AS DOUBLE) AS loyalty_score")
