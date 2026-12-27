"""Regression tests for COMPOSITE_EXACT rules, confidence_weight edge scores, and CDC tombstones."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from idr_api import dependencies as deps
from idr_api.main import app
from idr_core.adapters.base import get_dialect_config
from idr_core.composite_rules import (
    build_composite_extraction_sql,
    normalize_composite_components,
    normalize_delete_expr,
    serialize_composite_spec,
)
from idr_core.config import apply_config_to_warehouse, sql_to_config, validate_config
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager


def _init(adapter):
    SchemaManager(adapter).initialize(reset=False)


def test_composite_rule_matching_null_safety_collision_and_hashing(duckdb_adapter):
    _init(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute(
        "CREATE TABLE raw.crm (id VARCHAR, first_name VARCHAR, last_name VARCHAR, dob VARCHAR, updated_at TIMESTAMP)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.web (id VARCHAR, fname VARCHAR, lname VARCHAR, birth_date VARCHAR, updated_at TIMESTAMP)"
    )
    duckdb_adapter.execute(
        """
        INSERT INTO raw.crm VALUES
            ('c1', 'Alice!', 'Smith', '1990-05-01', TIMESTAMP '2026-01-01 00:00:00'),
            ('n1', NULL, 'Jones', '1985-01-01', TIMESTAMP '2026-01-01 00:00:00'),
            ('n2', 'UNKNOWN', 'Jones', '1985-01-01', TIMESTAMP '2026-01-01 00:00:00'),
            ('col1', 'ab', 'c', '2000-01-01', TIMESTAMP '2026-01-01 00:00:00'),
            ('col2', 'a', 'bc', '2000-01-01', TIMESTAMP '2026-01-01 00:00:00'),
            ('ex1', 'TEST', 'User', '1999-09-09', TIMESTAMP '2026-01-01 00:00:00'),
            ('ex2', 'TEST', 'User', '1999-09-09', TIMESTAMP '2026-01-01 00:00:00')
        """
    )
    duckdb_adapter.execute(
        """
        INSERT INTO raw.web VALUES
            ('w1', 'alice', 'smith', '1990-05-01', TIMESTAMP '2026-01-01 00:00:00')
        """
    )

    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.crm",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [
                    {"type": "FIRST_NAME", "expr": "first_name"},
                    {"type": "LAST_NAME", "expr": "last_name"},
                    {"type": "DOB", "expr": "dob"},
                ],
                "attributes": [],
            },
            {
                "id": "web",
                "table": "raw.web",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [
                    {"type": "FIRST_NAME", "expr": "fname"},
                    {"type": "LAST_NAME", "expr": "lname"},
                    {"type": "DOB", "expr": "birth_date"},
                ],
                "attributes": [],
            },
        ],
        "rules": [
            {
                "id": "name_dob",
                "type": "COMPOSITE_EXACT",
                "components": [
                    {"identifier_type": "FIRST_NAME", "canonicalize": "ALPHANUMERIC_UPPER"},
                    {"identifier_type": "LAST_NAME", "canonicalize": "ALPHANUMERIC_UPPER"},
                    {"identifier_type": "DOB", "canonicalize": "EXACT"},
                ],
                "max_group_size": 10,
                "priority": 1,
                "confidence_weight": 0.90,
            }
        ],
        "exclusions": [
            {"type": "FIRST_NAME", "value": "TEST", "match": "EXACT", "reason": "placeholder"}
        ],
    }
    validate_config(cfg)
    apply_config_to_warehouse(duckdb_adapter, cfg)

    rt = sql_to_config(duckdb_adapter)
    assert rt["rules"][0]["type"] == "COMPOSITE_EXACT"
    assert rt["rules"][0]["confidence_weight"] == pytest.approx(0.90)
    assert len(rt["rules"][0]["components"]) == 3

    res = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert res.status == "SUCCESS"
    # No bogus "ignored during extraction" warnings for component identifiers
    assert not any("no active rule" in w.lower() for w in res.warnings)

    mem = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert mem["crm:c1"] == mem["web:w1"]
    assert mem["crm:n1"] != mem["crm:n2"]  # NULL/UNKNOWN rejected
    assert mem["crm:col1"] != mem["crm:col2"]  # Length-prefixed no boundary collision
    assert mem["crm:ex1"] != mem["crm:ex2"]  # Component exclusion enforced

    # Composite tokens are SHA-256 hashed by default and carry confidence_weight as edge_score
    edges = duckdb_adapter.query(
        "SELECT identifier_type, identifier_value_norm, edge_score FROM idr_out.identity_edges_current"
    )
    assert len(edges) == 1
    assert edges[0]["identifier_type"] == "COMP_NAME_DOB"
    assert edges[0]["edge_score"] == pytest.approx(0.90)
    assert "ALICE" not in edges[0]["identifier_value_norm"]
    assert "1990-05-01" not in edges[0]["identifier_value_norm"]
    assert len(edges[0]["identifier_value_norm"]) == 64

    # INCR parity with a new matching record
    duckdb_adapter.execute(
        "INSERT INTO raw.web VALUES ('w2', 'ALICE', 'Smith!', '1990-05-01', TIMESTAMP '2026-01-02 00:00:00')"
    )
    res_incr = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR"))
    assert res_incr.status == "SUCCESS"
    mem2 = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert mem2["web:w2"] == mem2["crm:c1"] == mem2["web:w1"]


def test_composite_4_dialect_sql_compilation_and_validation():
    with pytest.raises(ValueError, match="at least 2 distinct"):
        normalize_composite_components({"id": "bad", "type": "COMPOSITE_EXACT", "match_keys": ["EMAIL"]})
    with pytest.raises(ValueError, match="both"):
        normalize_delete_expr({"id": "s", "deleted_column": "is_del", "is_deleted_expr": "op = 'd'"})

    rule = {
        "rule_id": "name_dob",
        "identifier_type": "COMP_NAME_DOB",
        "max_group_size": 10,
        "confidence_weight": 0.85,
        "composite_components_json": serialize_composite_spec(
            [
                {"identifier_type": "FIRST_NAME", "canonicalize": "ALPHANUMERIC_UPPER"},
                {"identifier_type": "DOB", "canonicalize": "EXACT"},
            ],
            hash_token=False,
        ),
    }
    maps = {
        "crm": {
            "FIRST_NAME": {"identifier_value_expr": "fname", "issuer_expr": "tenant_id"},
            "DOB": {"identifier_value_expr": "dob"},
        }
    }
    src_meta = {"crm": ("raw.crm", "id", "COALESCE(CAST(is_del AS BOOLEAN), FALSE) = TRUE")}
    for dialect in ("duckdb", "snowflake", "bigquery", "databricks"):
        sqls = build_composite_extraction_sql(
            composite_rules=[rule],
            mappings_by_table=maps,
            source_meta=src_meta,
            dialect=dialect,
            dialect_cfg=get_dialect_config(dialect),
            has_exclusions=True,
        )
        assert len(sqls) == 1
        assert "CONCAT(" in sqls[0]
        assert "LENGTH(" in sqls[0]
        if dialect == "bigquery":
            assert "FLOAT64" in sqls[0]
            assert "STRING" in sqls[0]


def test_confidence_weight_propagates_to_edges_lenses_and_api_is_external(monkeypatch, duckdb_adapter):
    _init(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("CREATE TABLE raw.users (id VARCHAR, email VARCHAR, device_id VARCHAR)")
    duckdb_adapter.execute(
        """
        INSERT INTO raw.users VALUES
            ('u1', 'a@x.com', 'dev_1'),
            ('u2', 'a@x.com', NULL),
            ('u3', NULL, 'dev_1'),
            ('u4', NULL, 'dev_1')
        """
    )
    duckdb_adapter.execute("CREATE TABLE raw.ext_pairs (id_l VARCHAR, id_r VARCHAR, score DOUBLE)")
    duckdb_adapter.execute("INSERT INTO raw.ext_pairs VALUES ('u2', 'u3', 0.88)")

    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.users",
                "entity_key": "id",
                "identifiers": [
                    {"type": "EMAIL", "expr": "email"},
                    {"type": "DEVICE_ID", "expr": "device_id"},
                ],
                "attributes": [],
            }
        ],
        "rules": [
            {"id": "r_email", "match_keys": ["EMAIL"], "canonicalize": "LOWERCASE", "priority": 1, "confidence_weight": 0.95},
            {"id": "r_dev", "match_keys": ["DEVICE_ID"], "canonicalize": "EXACT", "priority": 3, "confidence_weight": 0.60},
        ],
        "external_edges": [
            {
                "id": "ml_pairs",
                "table": "raw.ext_pairs",
                "edge_type": "SPLINK_PROB",
                "left_entity_key": "id_l",
                "right_entity_key": "id_r",
                "left_source": "crm",
                "right_source": "crm",
                "score_expr": "score",
                "min_score": 0.8,
                "max_degree": 10,
            }
        ],
        "lenses": [{"id": "high_trust", "min_edge_score": 0.80}],
    }
    apply_config_to_warehouse(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"

    edges = {
        r["identifier_type"]: r["edge_score"]
        for r in duckdb_adapter.query("SELECT identifier_type, edge_score FROM idr_out.identity_edges_current")
    }
    assert edges["EMAIL"] == pytest.approx(0.95)
    assert edges["DEVICE_ID"] == pytest.approx(0.60)
    assert edges["SPLINK_PROB"] == pytest.approx(0.88)

    lens = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query(
            "SELECT entity_key, resolved_id FROM idr_out.identity_lens_membership_current WHERE lens_id = 'high_trust'"
        )
    }
    assert lens["crm:u1"] == lens["crm:u2"]  # EMAIL 0.95 >= 0.80
    assert lens["crm:u3"] != lens["crm:u4"]  # DEVICE_ID 0.60 < 0.80

    # API exposes is_external accurately (weighted deterministic edges are NOT external)
    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
    mgr = deps.get_manager()
    dev_key = deps.get_user_key({"sub": "dev-user", "email": "dev@local", "roles": ["admin"]})
    mgr.set_adapter_for_user(dev_key, duckdb_adapter, {"platform": "duckdb"})
    try:
        rid = duckdb_adapter.query_one(
            "SELECT resolved_id FROM idr_out.identity_resolved_membership_current WHERE entity_key = 'crm:u1'"
        )
        client = TestClient(app)
        resp = client.get(f"/api/clusters/{rid}")
        assert resp.status_code == 200
        by_type = {e["identifier_type"]: e["is_external"] for e in resp.json()["edges"]}
        assert by_type["EMAIL"] is False
        assert by_type["DEVICE_ID"] is False
        assert by_type["SPLINK_PROB"] is True
    finally:
        mgr._store.disconnect_all()


def test_cdc_soft_delete_tombstones_split_retire_resurrect(duckdb_adapter):
    _init(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute(
        "CREATE TABLE raw.cdc_users (id VARCHAR, email VARCHAR, phone VARCHAR, name VARCHAR, op VARCHAR, updated_at TIMESTAMP)"
    )
    duckdb_adapter.execute(
        """
        INSERT INTO raw.cdc_users VALUES
            ('a', 'ab@x.com', NULL, 'Alice', 'c', TIMESTAMP '2026-01-01 00:00:00'),
            ('b', 'ab@x.com', '5551112222', 'Bridge', 'c', TIMESTAMP '2026-01-01 00:00:00'),
            ('c', NULL, '5551112222', 'Carol', 'c', TIMESTAMP '2026-01-01 00:00:00'),
            ('solo', 'solo@x.com', NULL, 'Solo', 'c', TIMESTAMP '2026-01-01 00:00:00'),
            ('dead_init', 'dead@x.com', NULL, 'Ghost', 'd', TIMESTAMP '2026-01-01 00:00:00')
        """
    )
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.cdc_users",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "deduplicate": True,
                "dedup_order_by": "updated_at DESC",
                "is_deleted_expr": "op = 'd'",
                "identifiers": [
                    {"type": "EMAIL", "expr": "email"},
                    {"type": "PHONE", "expr": "phone"},
                ],
                "attributes": [{"name": "name", "expr": "name"}],
            }
        ],
        "rules": [
            {"id": "r_email", "match_keys": ["EMAIL"], "canonicalize": "LOWERCASE", "priority": 1},
            {"id": "r_phone", "match_keys": ["PHONE"], "canonicalize": "PHONE_DIGITS", "priority": 2},
        ],
        "survivorship": [{"attribute": "name", "strategy": "RECENCY"}],
        "activation_delta": {"enabled": True},
    }
    apply_config_to_warehouse(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"

    mem0 = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert "crm:dead_init" not in mem0
    assert mem0["crm:a"] == mem0["crm:b"] == mem0["crm:c"]

    # Append tombstone for bridge entity 'b' -> 'a' and 'c' MUST split cleanly
    duckdb_adapter.execute(
        "INSERT INTO raw.cdc_users VALUES ('b', 'ab@x.com', '5551112222', 'Bridge', 'd', TIMESTAMP '2026-01-02 00:00:00')"
    )
    res_split = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR"))
    assert res_split.status == "SUCCESS"
    mem1 = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert "crm:b" not in mem1
    assert mem1["crm:a"] != mem1["crm:c"]

    # Tombstone-only batch for singleton 'solo' must NOT short-circuit and must advance watermark
    duckdb_adapter.execute(
        "INSERT INTO raw.cdc_users VALUES ('solo', 'solo@x.com', NULL, 'Solo', 'd', TIMESTAMP '2026-01-03 00:00:00')"
    )
    res_solo = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR"))
    assert res_solo.status == "SUCCESS"
    mem2 = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert "crm:solo" not in mem2
    wm = str(
        duckdb_adapter.query_one("SELECT CAST(last_watermark_value AS VARCHAR) FROM idr_meta.run_state WHERE table_id = 'crm'")
    )
    assert wm.startswith("2026-01-03")
    delta_types = {
        r["change_type"]
        for r in duckdb_adapter.query(
            f"SELECT change_type FROM idr_out.identity_activation_delta WHERE run_id = '{res_solo.run_id}'"
        )
    }
    assert "RETIRED_DELETED" in delta_types

    # Resurrect 'solo' with a later update row
    duckdb_adapter.execute(
        "INSERT INTO raw.cdc_users VALUES ('solo', 'solo@x.com', NULL, 'SoloBack', 'u', TIMESTAMP '2026-01-04 00:00:00')"
    )
    res_rev = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR"))
    assert res_rev.status == "SUCCESS"
    mem3 = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert "crm:solo" in mem3
