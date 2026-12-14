"""
Tests for idr_core.config module.

Tests config_to_sql() round-trip, multi-dialect SQL generation,
and validate_config() error handling.
"""

import os
import sys

import pytest

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from idr_core.config import config_to_sql, sql_to_config, validate_config

# ============================================================
# Fixtures
# ============================================================


@pytest.fixture
def minimal_config():
    """Minimal valid config with one source and one rule."""
    return {
        "sources": [
            {
                "id": "customers",
                "table": "raw.customers",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [
                    {"type": "email", "expr": "email"},
                ],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                ],
            }
        ],
        "rules": [
            {
                "id": 1,
                "type": "EXACT",
                "match_keys": ["email"],
                "canonicalize": "LOWERCASE",
                "max_group_size": 100,
                "priority": 10,
            }
        ],
    }


@pytest.fixture
def full_config():
    """Full config with multiple sources, rules, exclusions, external_edges, survivorship."""
    return {
        "schema_source": "public",
        "sources": [
            {
                "id": "crm",
                "table": "crm_contacts",
                "entity_key": "contact_id",
                "watermark_column": "modified_at",
                "identifiers": [
                    {"type": "email", "expr": "email_address"},
                    {"type": "phone", "expr": "phone_number"},
                ],
                "attributes": [
                    {"name": "first_name", "expr": "fname"},
                    {"name": "last_name", "expr": "lname"},
                ],
            },
            {
                "id": "web",
                "table": "web_events",
                "entity_key": "user_id",
                "watermark_column": "event_time",
                "identifiers": [
                    {"type": "email", "expr": "login_email"},
                ],
                "attributes": [],
            },
        ],
        "rules": [
            {
                "id": "rule_email",
                "type": "EXACT",
                "match_keys": ["email"],
                "canonicalize": "LOWERCASE",
                "max_group_size": 5000,
                "priority": 10,
            },
            {
                "id": "rule_phone",
                "identifier_type": "phone",
                "canonicalize": "NONE",
                "max_group_size": 100,
                "priority": 20,
            },
        ],
        "exclusions": [
            {
                "type": "email",
                "value": "test@example.com",
                "match": "EXACT",
                "reason": "Test email",
            }
        ],
        "external_edges": [
            {
                "id": "splink_person",
                "table": "ml_out.splink_pairs",
                "edge_type": "SPLINK_PROB",
                "left_entity_key": "id_l",
                "right_entity_key": "id_r",
                "score_expr": "match_probability",
                "min_score": 0.85,
                "max_degree": 25,
            }
        ],
        "survivorship": [
            {
                "attribute": "email",
                "strategy": "RECENCY",
                "recency_field": "modified_at",
            },
            {
                "attribute": "first_name",
                "strategy": "PRIORITY",
                "source_priority": ["crm", "web"],
            },
        ],
    }


# ============================================================
# config_to_sql() - DuckDB dialect
# ============================================================


class TestConfigToSqlDuckDB:
    """Tests for config_to_sql() with DuckDB dialect."""

    def test_minimal_config_generates_sql(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        assert len(stmts) > 0

    def test_source_table_insert(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert len(source_stmts) >= 1
        assert "customers" in source_stmts[0]
        assert "ON CONFLICT" in source_stmts[0]

    def test_identifier_mapping_insert(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        id_stmts = [s for s in stmts if "idr_meta.identifier_mapping" in s]
        assert len(id_stmts) == 1
        assert "email" in id_stmts[0]

    def test_attribute_mapping_insert(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        attr_stmts = [s for s in stmts if "idr_meta.entity_attribute_mapping" in s]
        assert len(attr_stmts) == 1
        assert "first_name" in attr_stmts[0]

    def test_rule_insert(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        rule_stmts = [s for s in stmts if "idr_meta.rule" in s]
        assert len(rule_stmts) == 1
        assert "LOWERCASE" in rule_stmts[0]

    def test_full_config_covers_all_tables(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        joined = "\n".join(stmts)
        assert "idr_meta.source_table" in joined
        assert "idr_meta.identifier_mapping" in joined
        assert "idr_meta.entity_attribute_mapping" in joined
        assert "idr_meta.rule" in joined
        assert "idr_meta.identifier_exclusion" in joined
        assert "idr_meta.external_edge_source" in joined
        assert "idr_meta.survivorship_rule" in joined

    def test_exclusion_insert(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        excl_stmts = [s for s in stmts if "idr_meta.identifier_exclusion" in s]
        assert len(excl_stmts) == 1
        assert "test@example.com" in excl_stmts[0]

    def test_external_edge_insert(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        ext_stmts = [s for s in stmts if "idr_meta.external_edge_source" in s]
        assert len(ext_stmts) == 1
        assert "0.85" in ext_stmts[0]

    def test_survivorship_insert(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        surv_stmts = [s for s in stmts if "idr_meta.survivorship_rule" in s]
        assert len(surv_stmts) == 2

    def test_multiple_sources(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert len(source_stmts) == 2

    def test_multiple_identifiers_per_source(self, full_config):
        stmts = config_to_sql(full_config, dialect="duckdb")
        id_stmts = [s for s in stmts if "idr_meta.identifier_mapping" in s]
        # crm has 2 identifiers + web has 1 => 3
        assert len(id_stmts) == 3


# ============================================================
# config_to_sql() - Snowflake dialect (MERGE)
# ============================================================


class TestConfigToSqlSnowflake:
    """Tests for config_to_sql() with Snowflake dialect (MERGE syntax)."""

    def test_uses_merge_syntax(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="snowflake")
        assert any("MERGE INTO" in s for s in stmts)

    def test_merge_has_matched_and_not_matched(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="snowflake")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert len(source_stmts) >= 1
        stmt = source_stmts[0]
        assert "WHEN MATCHED" in stmt
        assert "WHEN NOT MATCHED" in stmt

    def test_merge_join_condition(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="snowflake")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert "tgt.table_id = src.table_id" in source_stmts[0]


# ============================================================
# config_to_sql() - BigQuery dialect (backslash escaping)
# ============================================================


class TestConfigToSqlBigQuery:
    """Tests for config_to_sql() with BigQuery dialect."""

    def test_uses_merge_syntax(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="bigquery")
        assert any("MERGE INTO" in s for s in stmts)

    def test_bigquery_escaping(self):
        """BigQuery uses backslash escaping for single quotes."""
        config = {
            "sources": [
                {
                    "id": "test_src",
                    "table": "raw.test_table",
                    "entity_key": "id",
                    "watermark_column": "updated_at",
                    "identifiers": [],
                    "attributes": [],
                }
            ],
            "rules": [],
            "exclusions": [
                {
                    "type": "email",
                    "value": "o'brien@test.com",
                    "match": "EXACT",
                    "reason": "Name with apostrophe",
                }
            ],
        }
        stmts = config_to_sql(config, dialect="bigquery")
        excl_stmts = [s for s in stmts if "identifier_exclusion" in s]
        assert len(excl_stmts) == 1
        # BigQuery escapes with backslash
        assert "\\" in excl_stmts[0]


# ============================================================
# config_to_sql() - Edge cases
# ============================================================


class TestConfigToSqlEdgeCases:
    """Edge cases for config_to_sql()."""

    def test_empty_sources(self):
        config = {"sources": [], "rules": []}
        stmts = config_to_sql(config, dialect="duckdb")
        assert stmts == []

    def test_source_with_no_identifiers_infers_from_rules(self):
        """When identifiers are empty, they should be inferred from exact rules."""
        config = {
            "sources": [
                {
                    "id": "s1",
                    "table": "raw.s1",
                    "entity_key": "id",
                    "watermark_column": "ts",
                    "identifiers": [],
                    "attributes": [{"name": "email", "expr": "email_col"}],
                }
            ],
            "rules": [
                {
                    "id": 1,
                    "type": "EXACT",
                    "match_keys": ["email"],
                    "canonicalize": "LOWERCASE",
                    "max_group_size": 100,
                    "priority": 10,
                }
            ],
        }
        stmts = config_to_sql(config, dialect="duckdb")
        id_stmts = [s for s in stmts if "idr_meta.identifier_mapping" in s]
        assert len(id_stmts) >= 1
        assert "email" in id_stmts[0]

    def test_schema_source_prefixed_to_table(self):
        config = {
            "schema_source": "myschema",
            "sources": [
                {
                    "id": "t1",
                    "table": "table1",
                    "entity_key": "id",
                    "watermark_column": "ts",
                    "identifiers": [],
                    "attributes": [],
                }
            ],
            "rules": [],
        }
        stmts = config_to_sql(config, dialect="duckdb")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert "myschema.table1" in source_stmts[0]

    def test_boolean_values_rendered_as_uppercase(self, minimal_config):
        stmts = config_to_sql(minimal_config, dialect="duckdb")
        source_stmts = [s for s in stmts if "idr_meta.source_table" in s]
        assert "TRUE" in source_stmts[0]

    def test_legacy_fuzzy_rules_rejected_by_validate_config(self):
        config = {
            "sources": [],
            "rules": [],
            "fuzzy_rules": [
                {
                    "id": "legacy_fuzzy",
                    "blocking_key": "x",
                    "score_expr": "y",
                    "threshold": 0.9,
                }
            ],
        }
        with pytest.raises(ValueError, match="external_edges"):
            validate_config(config)

    def test_external_edge_missing_fields_raises(self):
        config = {
            "sources": [],
            "rules": [],
            "external_edges": [{"id": "ext1", "table": "ml.pairs"}],
        }
        with pytest.raises(ValueError, match="missing"):
            config_to_sql(config, dialect="duckdb")

    def test_external_edge_score_expr_and_min_score_preserved(self):
        config = {
            "sources": [],
            "rules": [],
            "external_edges": [
                {
                    "id": "ext1",
                    "table": "ml.pairs",
                    "edge_type": "ML_PAIR",
                    "left_entity_key": "entity_l",
                    "right_entity_key": "entity_r",
                    "score_expr": "COALESCE(prob, 0.0)",
                    "min_score": 0.92,
                    "max_degree": 10,
                }
            ],
        }
        stmts = config_to_sql(config, dialect="duckdb")
        ext_stmts = [s for s in stmts if "idr_meta.external_edge_source" in s]
        assert len(ext_stmts) == 1
        assert "COALESCE(prob, 0.0)" in ext_stmts[0]
        assert "0.92" in ext_stmts[0]


# ============================================================
# validate_config()
# ============================================================


class TestValidateConfig:
    """Tests for validate_config()."""

    def test_valid_config_passes(self, minimal_config):
        assert validate_config(minimal_config) is True

    def test_missing_sources_raises(self):
        with pytest.raises(ValueError, match="sources"):
            validate_config({"rules": []})

    def test_source_missing_id_raises(self):
        with pytest.raises(ValueError):
            validate_config(
                {
                    "sources": [{"table": "raw.t1"}],
                    "rules": [],
                }
            )

    def test_source_missing_table_raises(self):
        with pytest.raises(ValueError):
            validate_config(
                {
                    "sources": [{"id": "s1"}],
                    "rules": [],
                }
            )

    def test_empty_config_raises(self):
        with pytest.raises(ValueError):
            validate_config({})


def _sample_large_config():
    return {
        "sources": [
            {
                "id": f"src_{i}",
                "table": f"raw.customers_{i}",
                "entity_type": "PERSON",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [
                    {"type": "email", "expr": "email"},
                    {"type": "phone", "expr": "phone"},
                ],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "city", "expr": "city"},
                ],
            }
            for i in range(6)
        ],
        "rules": [
            {"id": "r_email", "type": "EXACT", "match_keys": ["email"], "priority": 1},
            {"id": "r_phone", "type": "EXACT", "match_keys": ["phone"], "priority": 2},
        ],
        "survivorship": [
            {"attribute": "first_name", "strategy": "RECENCY", "recency_field": "updated_at"},
            {"attribute": "last_name", "strategy": "RECENCY", "recency_field": "updated_at"},
            {"attribute": "city", "strategy": "RECENCY", "recency_field": "updated_at"},
        ],
    }


@pytest.mark.integration
def test_config_to_sql_batched_reduces_statements_and_roundtrips(duckdb_adapter):
    cfg = _sample_large_config()
    unbatched = config_to_sql(cfg, dialect="duckdb", batched=False)
    batched = config_to_sql(cfg, dialect="duckdb", batched=True)

    assert len(unbatched) == 41
    assert len(batched) == 5

    for stmt in batched:
        duckdb_adapter.execute(stmt)

    reloaded = sql_to_config(duckdb_adapter)
    assert len(reloaded["sources"]) == 6
    assert len(reloaded["rules"]) == 2
    assert len(reloaded["survivorship"]) == 3


@pytest.mark.unit
def test_config_to_sql_batched_multidialect_and_dedup():
    cfg = _sample_large_config()
    cfg["survivorship"].append(
        {"attribute": "city", "strategy": "FREQUENCY", "recency_field": None}
    )

    for dialect in ("snowflake", "bigquery", "databricks"):
        stmts = config_to_sql(cfg, dialect=dialect, batched=True)
        assert len(stmts) == 5
        assert all("MERGE INTO" in s and "UNION ALL" in s for s in stmts)
        surv_stmt = [s for s in stmts if "idr_meta.survivorship_rule" in s][0]
        assert surv_stmt.count("'city' AS attribute_name") == 1


@pytest.mark.integration
def test_execute_save_config_reports_progress_and_uses_batches(duckdb_adapter):
    from idr_api.routers.setup import _execute_save_config

    cfg = _sample_large_config()
    events = []

    res = _execute_save_config(
        duckdb_adapter,
        cfg,
        progress_cb=lambda step, label, pct, detail: events.append((step, pct)),
    )
    assert res["status"] == "ok"
    assert res["batches_executed"] == 5
    assert events[0][0] == "validating"
    assert events[-1] == ("done", 100)
    reloaded = sql_to_config(duckdb_adapter)
    assert len(reloaded["sources"]) == 6
