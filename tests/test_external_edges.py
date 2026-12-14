"""Comprehensive unit, 4-dialect SQL, E2E DuckDB, CLI, and MCP tests for external_edges."""

from __future__ import annotations

import json
import sys

import pytest

from idr_core.adapters.base import get_dialect_config
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.cli import main as cli_main
from idr_core.config import apply_config_to_warehouse, sql_to_config, validate_config
from idr_core.config_schema import ExternalEdgeSourceSpec
from idr_core.external_edges import build_external_edge_sql
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager


def _setup_splink_duckdb(adapter: DuckDBAdapter) -> dict:
    """Create raw CRM/Web tables and Splink-style pair table in DuckDB."""
    adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    adapter.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    adapter.execute("""
        CREATE TABLE raw.crm (
            id VARCHAR, email VARCHAR, entity_label VARCHAR, updated_at TIMESTAMP
        );
        INSERT INTO raw.crm VALUES
            ('c1', 'alice@a.com', 'person', '2026-01-01 00:00:00'),
            ('c2', 'bob@b.com', 'person', '2026-01-01 00:00:00'),
            ('c3', 'carol@c.com', 'person', '2026-01-01 00:00:00'),
            ('c4', 'dave@d.com', 'person', '2026-01-01 00:00:00'),
            ('c5', 'eve@e.com', 'person', '2026-01-01 00:00:00');
    """)
    adapter.execute("""
        CREATE TABLE raw.web (
            id VARCHAR, email VARCHAR, updated_at TIMESTAMP
        );
        INSERT INTO raw.web VALUES
            ('w1', 'alice@a.com', '2026-01-01 00:00:00'),
            ('w2', 'bob.alt@gmail.com', '2026-01-01 00:00:00');
    """)
    adapter.execute("""
        CREATE TABLE raw.orgs (
            id VARCHAR, email VARCHAR, updated_at TIMESTAMP
        );
        INSERT INTO raw.orgs VALUES
            ('o1', 'ops@acme.org', '2026-01-01 00:00:00');
    """)
    adapter.execute("""
        CREATE TABLE ml_out.splink_pairs (
            unique_id_l VARCHAR,
            source_dataset_l VARCHAR,
            unique_id_r VARCHAR,
            source_dataset_r VARCHAR,
            match_probability DOUBLE,
            match_key VARCHAR
        );
        INSERT INTO ml_out.splink_pairs VALUES
            ('c2', 'crm', 'w2', 'web', 0.96, 'name_dob_jw'),
            ('c3', 'crm', 'c4', 'crm', 0.88, 'address_jaro'),
            ('c4', 'crm', 'c5', 'crm', 0.72, 'weak_postal'),
            ('c1', 'crm', 'o1', 'orgs', 0.99, 'cross_kind_trap');
    """)
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.crm",
                "entity_type": "PRIMARY",
                "entity_kind": "person",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
            },
            {
                "id": "web",
                "table": "raw.web",
                "entity_type": "EVENT",
                "entity_kind": "person",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
            },
            {
                "id": "orgs",
                "table": "raw.orgs",
                "entity_type": "PRIMARY",
                "entity_kind": "organization",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
            },
        ],
        "rules": [
            {
                "id": "r_email",
                "type": "EMAIL",
                "priority": 1,
                "canonicalize": "EMAIL_STANDARD",
                "max_group_size": 1000,
            }
        ],
        "external_edges": [
            {
                "id": "splink_person",
                "table": "ml_out.splink_pairs",
                "edge_type": "SPLINK_PROB",
                "left_entity_key": "unique_id_l",
                "right_entity_key": "unique_id_r",
                "left_source": "source_dataset_l",
                "right_source": "source_dataset_r",
                "score_expr": "match_probability",
                "min_score": 0.85,
                "max_degree": 25,
                "match_reason_expr": "match_key",
            }
        ],
        "lenses": [
            {
                "id": "strict_det",
                "include_types": ["EMAIL"],
                "is_active": True,
            },
            {
                "id": "high_conf",
                "include_types": ["EMAIL", "SPLINK_PROB"],
                "min_edge_score": 0.92,
                "is_active": True,
            },
        ],
    }
    return cfg


class TestExternalEdgeConfigValidation:
    def test_spec_validation_valid_and_bounds(self):
        spec = ExternalEdgeSourceSpec(
            id="splink_1",
            table="ml.pairs",
            edge_type="SPLINK_PROB",
            left_entity_key="id_l",
            right_entity_key="id_r",
            score_expr="prob",
            min_score=0.90,
            max_degree=15,
        )
        assert spec.edge_type == "SPLINK_PROB"
        assert spec.min_score == pytest.approx(0.90)

        with pytest.raises(ValueError):
            ExternalEdgeSourceSpec(
                id="bad_score",
                table="ml.pairs",
                left_entity_key="id_l",
                right_entity_key="id_r",
                min_score=1.5,
            )

        with pytest.raises(ValueError):
            ExternalEdgeSourceSpec(
                id="bad_deg",
                table="ml.pairs",
                left_entity_key="id_l",
                right_entity_key="id_r",
                max_degree=0,
            )

    def test_legacy_fuzzy_rules_rejected(self):
        cfg = {
            "sources": [],
            "rules": [],
            "fuzzy_rules": [{"id": "legacy", "blocking_key": "k", "score_expr": "1.0"}],
        }
        with pytest.raises(ValueError, match="external_edges"):
            validate_config(cfg)

    def test_sql_roundtrip_preserves_external_edges_and_lens_min_edge_score(self, duckdb_adapter):
        cfg = _setup_splink_duckdb(duckdb_adapter)
        validate_config(cfg)
        apply_config_to_warehouse(duckdb_adapter, cfg)
        loaded = sql_to_config(duckdb_adapter)

        assert len(loaded["external_edges"]) == 1
        ext = loaded["external_edges"][0]
        assert ext["id"] == "splink_person"
        assert ext["edge_type"] == "SPLINK_PROB"
        assert ext["left_source"] == "source_dataset_l"
        assert ext["min_score"] == pytest.approx(0.85)
        assert ext["max_degree"] == 25

        lens_map = {lens["id"]: lens for lens in loaded["lenses"]}
        assert lens_map["high_conf"]["min_edge_score"] == pytest.approx(0.92)


@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "bigquery", "databricks"])
def test_build_external_edge_sql_four_dialects(dialect):
    cfg = get_dialect_config(dialect)
    stage_sql, insert_sql, skipped_sql = build_external_edge_sql(
        dialect=dialect,
        dialect_cfg=cfg,
        run_id="r_test",
        run_mode="INCR",
        edge_source_id="splink_1",
        table_fqn="ml.pairs",
        edge_type="SPLINK_PROB",
        left_entity_key_expr="unique_id_l",
        right_entity_key_expr="unique_id_r",
        left_source_id_expr="source_dataset_l",
        right_source_id_expr="crm",
        score_expr="match_probability",
        min_score=0.88,
        max_degree=12,
        match_reason_expr="match_key",
        has_multiple_entity_kinds=True,
        pair_table_cols={"unique_id_l", "unique_id_r", "source_dataset_l", "match_probability", "match_key"},
        active_source_ids={"crm", "web"},
    )
    for sql in (stage_sql, insert_sql, skipped_sql):
        assert ";" not in sql.strip().rstrip(";")
    assert "HAVING COUNT(*) > 12" in skipped_sql
    assert "idr_out.identity_resolved_membership_current" in stage_sql
    assert "CONCAT(CAST(p.source_dataset_l" in stage_sql
    assert "CONCAT(CAST('crm'" in stage_sql
    if dialect == "bigquery":
        assert "FLOAT64" in stage_sql
        assert "AS FLOAT)" not in stage_sql
        assert "SPLIT(entity_key, ':')[SAFE_OFFSET(0)]" in stage_sql
    else:
        assert "SPLIT_PART(entity_key, ':', 1)" in stage_sql


class TestExternalEdgesExecutionE2E:
    def test_splink_ingestion_min_score_kind_isolation_lenses_and_evidence(self, duckdb_adapter):
        cfg = _setup_splink_duckdb(duckdb_adapter)
        apply_config_to_warehouse(duckdb_adapter, cfg)

        res = IDRRunner(duckdb_adapter).run(
            RunConfig(run_mode="FULL", strict=False, generate_evidence=True)
        )
        assert res.status == "SUCCESS"

        members = {
            r["entity_key"]: r["resolved_id"]
            for r in duckdb_adapter.query(
                "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
            )
        }
        # Deterministic link c1 == w1
        assert members["crm:c1"] == members["web:w1"]
        # External 0.96 >= 0.85 merges crm:c2 and web:w2
        assert members["crm:c2"] == members["web:w2"]
        # External 0.88 >= 0.85 merges crm:c3 and crm:c4
        assert members["crm:c3"] == members["crm:c4"]
        # External 0.72 < 0.85 leaves crm:c5 isolated
        assert members["crm:c5"] != members["crm:c4"]
        # Cross-entity_kind (person crm:c1 vs organization orgs:o1) blocked even at 0.99
        assert members["crm:c1"] != members["orgs:o1"]

        # edge_score persisted on identity_edges_current
        edges = duckdb_adapter.query(
            "SELECT left_entity_key, right_entity_key, identifier_type, edge_score "
            "FROM idr_out.identity_edges_current"
        )
        ext_edges = [e for e in edges if e["identifier_type"] == "SPLINK_PROB"]
        assert len(ext_edges) == 2
        assert sorted(round(e["edge_score"], 2) for e in ext_edges) == [0.88, 0.96]

        # edge_evidence populated with edge_source_id + score
        ev = duckdb_adapter.query(
            "SELECT rule_id, identifier_type, score FROM idr_out.edge_evidence "
            "WHERE identifier_type = 'SPLINK_PROB' ORDER BY score"
        )
        assert len(ev) == 2
        assert ev[0]["rule_id"] == "splink_person"
        assert ev[0]["score"] == pytest.approx(0.88)

        # Multi-Lens min_edge_score slicing:
        # strict_det excludes SPLINK_PROB; high_conf keeps 0.96 (c2==w2) but drops 0.88 (c3!=c4)
        lens_rows = duckdb_adapter.query(
            "SELECT lens_id, entity_key, resolved_id FROM idr_out.identity_lens_membership_current"
        )
        strict_map = {r["entity_key"]: r["resolved_id"] for r in lens_rows if r["lens_id"] == "strict_det"}
        high_map = {r["entity_key"]: r["resolved_id"] for r in lens_rows if r["lens_id"] == "high_conf"}
        assert strict_map["crm:c2"] != strict_map["web:w2"]
        assert high_map["crm:c1"] == high_map["web:w1"]
        assert high_map["crm:c2"] == high_map["web:w2"]
        assert high_map["crm:c3"] != high_map["crm:c4"]

    def test_strict_mode_skips_external_edges_with_warning(self, duckdb_adapter):
        cfg = _setup_splink_duckdb(duckdb_adapter)
        apply_config_to_warehouse(duckdb_adapter, cfg)

        res = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=True))
        assert res.status == "SUCCESS"
        assert any("strict" in w.lower() for w in res.warnings)

        members = {
            r["entity_key"]: r["resolved_id"]
            for r in duckdb_adapter.query(
                "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
            )
        }
        assert members["crm:c2"] != members["web:w2"]
        assert members["crm:c3"] != members["crm:c4"]

    def test_max_degree_hub_cap_logs_only_offending_hub(self, duckdb_adapter):
        duckdb_adapter.execute("""
            CREATE SCHEMA raw;
            CREATE TABLE raw.entities (id VARCHAR, email VARCHAR);
            INSERT INTO raw.entities VALUES
                ('h1', 'h1@x.com'), ('n1', 'n1@x.com'), ('n2', 'n2@x.com'), ('n3', 'n3@x.com');
            CREATE TABLE raw.pre_prefixed_pairs (l_key VARCHAR, r_key VARCHAR, score DOUBLE);
            INSERT INTO raw.pre_prefixed_pairs VALUES
                ('ent:h1', 'ent:n1', 0.95),
                ('ent:h1', 'ent:n2', 0.95),
                ('ent:h1', 'ent:n3', 0.95);
        """)
        cfg = {
            "sources": [
                {
                    "id": "ent",
                    "table": "raw.entities",
                    "entity_key": "id",
                    "identifiers": [{"type": "EMAIL", "expr": "email"}],
                }
            ],
            "rules": [{"id": "r_email", "type": "EMAIL", "priority": 1}],
            "external_edges": [
                {
                    "id": "hub_check",
                    "table": "raw.pre_prefixed_pairs",
                    "edge_type": "EXT_HUB",
                    "left_entity_key": "l_key",
                    "right_entity_key": "r_key",
                    "score_expr": "score",
                    "min_score": 0.90,
                    "max_degree": 2,
                }
            ],
        }
        apply_config_to_warehouse(duckdb_adapter, cfg)
        res = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=False))
        assert res.status == "SUCCESS"

        # h1 has degree 3 (> max_degree=2), so none of n1..n3 merge with h1
        clusters = duckdb_adapter.query_one("SELECT COUNT(*) FROM idr_out.identity_clusters_current")
        assert clusters == 4

        skipped = duckdb_adapter.query(
            "SELECT identifier_value_norm, group_size, max_allowed, reason "
            "FROM idr_out.skipped_identifier_groups WHERE reason = 'EXCEEDED_EXTERNAL_MAX_DEGREE'"
        )
        assert len(skipped) == 1
        assert skipped[0]["identifier_value_norm"] == "ext_hub:ent:h1"
        assert skipped[0]["group_size"] == 3
        assert skipped[0]["max_allowed"] == 2

    def test_do_not_link_and_isolate_block_external_edges(self, duckdb_adapter):
        cfg = _setup_splink_duckdb(duckdb_adapter)
        cfg["overrides"] = [
            {
                "id": "ov_dnl",
                "type": "DO_NOT_LINK",
                "entity_key_a": "crm:c2",
                "entity_key_b": "web:w2",
                "reason": "Steward block",
            },
            {
                "id": "ov_iso",
                "type": "ISOLATE",
                "entity_key_a": "crm:c3",
                "reason": "Hold record",
            },
        ]
        apply_config_to_warehouse(duckdb_adapter, cfg)
        res = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=False))
        assert res.status == "SUCCESS"

        members = {
            r["entity_key"]: r["resolved_id"]
            for r in duckdb_adapter.query(
                "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
            )
        }
        assert members["crm:c2"] != members["web:w2"]
        assert members["crm:c3"] != members["crm:c4"]


def test_cli_external_edges_crud_and_mcp_list(tmp_path, monkeypatch, capsys):
    db_path = str(tmp_path / "ext_cli.duckdb")
    adapter = DuckDBAdapter(db_path)
    SchemaManager(adapter).initialize(reset=True)
    adapter.close()

    def _run_cli(*argv: str):
        monkeypatch.setattr(sys, "argv", ["idr", *argv])
        capsys.readouterr()
        rc = cli_main()
        captured = capsys.readouterr()
        return rc, captured.out

    rc_add, out_add = _run_cli(
        "external-edges",
        "add",
        "splink_pairs",
        "-p",
        "duckdb",
        "--db",
        db_path,
        "--table",
        "ml.pairs",
        "--edge-type",
        "SPLINK_PROB",
        "--left-key",
        "id_l",
        "--right-key",
        "id_r",
        "--min-score",
        "0.91",
        "--max-degree",
        "15",
        "--json",
    )
    assert rc_add == 0
    assert json.loads(out_add)["external_edge"]["edge_source_id"] == "splink_pairs"

    rc_list, out_list = _run_cli("external-edges", "list", "-p", "duckdb", "--db", db_path, "--json")
    assert rc_list == 0
    rows = json.loads(out_list)["external_edges"]
    assert len(rows) == 1
    assert rows[0]["min_score"] == pytest.approx(0.91)

    # Verify MCP tool list_external_edges reads the same metadata
    from idr_mcp import server as mcp_server

    verify_adapter = DuckDBAdapter(db_path)
    try:
        monkeypatch.setattr(mcp_server, "get_adapter", lambda: verify_adapter)
        mcp_res = mcp_server.list_external_edges()
        assert len(mcp_res["external_edges"]) == 1
        assert mcp_res["external_edges"][0]["edge_source_id"] == "splink_pairs"
    finally:
        verify_adapter.close()

    rc_del, out_del = _run_cli(
        "external-edges", "remove", "splink_pairs", "-p", "duckdb", "--db", db_path, "--json"
    )
    assert rc_del == 0
    assert json.loads(out_del)["status"] == "ok"

    rc_list2, out_list2 = _run_cli("external-edges", "list", "-p", "duckdb", "--db", db_path, "--json")
    assert rc_list2 == 0
    assert json.loads(out_list2)["external_edges"] == []
