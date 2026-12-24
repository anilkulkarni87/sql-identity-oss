"""
Tests verifying DDL synchronization across all 4 dialects, dbt macro safety,
and exclusions round-trip in sql_to_config.
"""

from pathlib import Path

import duckdb
import pytest

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.config import apply_config_to_warehouse, config_to_sql, sql_to_config
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_defs import SYSTEM_TABLES
from idr_core.schema_manager import SchemaManager

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "bigquery", "databricks"])
def test_schema_manager_generate_ddl_covers_all_system_tables(dialect):
    ddl = SchemaManager.generate_ddl(dialect)
    for table_def in SYSTEM_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {table_def.fqn}" in ddl
    if dialect == "bigquery":
        assert "FLOAT64" in ddl
        assert "NOT ENFORCED" in ddl
    elif dialect == "databricks":
        assert "DOUBLE" in ddl
        assert "NOT ENFORCED" in ddl


@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "bigquery", "databricks"])
def test_static_ddl_files_include_core_tables(dialect):
    ddl_path = REPO_ROOT / "sql" / "ddl" / f"{dialect}.sql"
    content = ddl_path.read_text()
    required_tables = [
        "idr_meta.source_table",
        "idr_meta.rule",
        "idr_meta.external_edge_source",
        "idr_meta.identifier_exclusion",
        "idr_out.identity_edges_current",
        "idr_out.identity_resolved_membership_current",
        "idr_out.identity_clusters_current",
        "idr_out.identity_identifiers_current",
        "idr_out.skipped_identifier_groups",
        "idr_out.config_snapshot",
    ]
    for tbl in required_tables:
        assert tbl in content, f"{tbl} missing from sql/ddl/{dialect}.sql"
    assert "sample_entity_keys" in content
    assert "max_allowed" in content


def test_exclusions_roundtrip_in_sql_to_config():
    conn = duckdb.connect(":memory:")
    adapter = DuckDBAdapter(conn)
    sm = SchemaManager(adapter)
    sm.initialize(reset=True)

    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.crm",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [{"name": "first_name", "expr": "first_name"}],
            }
        ],
        "rules": [{"id": "r1", "type": "EXACT", "match_keys": ["email"], "priority": 1}],
        "exclusions": [
            {
                "type": "email",
                "value": "test@test.com",
                "match": "EXACT",
                "reason": "Placeholder email",
            },
            {
                "type": "email",
                "value": "%@noreply.com",
                "match": "LIKE",
                "reason": "No-reply domain",
            },
        ],
    }

    for stmt in config_to_sql(cfg, dialect="duckdb"):
        adapter.execute(stmt)

    reconstructed = sql_to_config(adapter)
    assert "exclusions" in reconstructed
    assert len(reconstructed["exclusions"]) == 2
    values = {e["value"]: e for e in reconstructed["exclusions"]}
    assert values["test@test.com"]["match"] == "EXACT"
    assert values["%@noreply.com"]["match"] == "LIKE"
    adapter.close()


@pytest.mark.integration
def test_declarative_schema_upgrade_and_opt_in_edge_evidence():
    """Verify legacy schemas auto-upgrade via SchemaManager.ensure_schema() and edge_evidence is opt-in."""
    conn = duckdb.connect(":memory:")
    adapter = DuckDBAdapter(conn)

    conn.execute("CREATE SCHEMA idr_meta")
    conn.execute("CREATE SCHEMA idr_work")
    conn.execute("CREATE SCHEMA idr_out")
    conn.execute("""
        CREATE TABLE idr_meta.source_table (
            table_id VARCHAR PRIMARY KEY,
            table_fqn VARCHAR,
            entity_type VARCHAR,
            entity_key_expr VARCHAR,
            watermark_column VARCHAR,
            is_active BOOLEAN
        )
    """)
    conn.execute("""
        CREATE TABLE idr_meta.identifier_mapping (
            table_id VARCHAR,
            identifier_type VARCHAR,
            identifier_value_expr VARCHAR,
            is_hashed BOOLEAN,
            PRIMARY KEY (table_id, identifier_type)
        )
    """)
    conn.execute("""
        CREATE TABLE idr_out.identity_clusters_current (
            resolved_id VARCHAR PRIMARY KEY,
            cluster_size INTEGER,
            run_id VARCHAR,
            updated_at TIMESTAMP
        )
    """)
    conn.execute("CREATE TABLE raw_users (id VARCHAR, email VARCHAR, updated_at TIMESTAMP)")
    conn.execute("""
        INSERT INTO raw_users VALUES
        ('u1', 'a@acme.io', '2026-01-01 00:00:00'),
        ('u2', 'a@acme.io', '2026-01-02 00:00:00')
    """)

    applied = SchemaManager(adapter).ensure_schema()
    assert any("idr_meta.source_table.entity_kind" in item for item in applied)
    assert any("idr_meta.identifier_mapping.issuer_expr" in item for item in applied)
    assert any("idr_out.identity_clusters_current.subject_fanout" in item for item in applied)

    cfg = {
        "sources": [
            {
                "id": "users",
                "table": "raw_users",
                "entity_type": "PRIMARY",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [],
            }
        ],
        "rules": [{"id": "r_email", "type": "EXACT", "match_keys": ["EMAIL"], "priority": 1}],
    }
    apply_config_to_warehouse(adapter, cfg)

    res1 = IDRRunner(adapter).run(RunConfig(run_mode="FULL", strict=True))
    assert res1.status == "SUCCESS"
    assert adapter.table_exists("idr_out.edge_evidence")
    assert adapter.query_one("SELECT COUNT(*) FROM idr_out.edge_evidence") == 0

    cfg["generate_evidence"] = True
    apply_config_to_warehouse(adapter, cfg)
    roundtrip = sql_to_config(adapter)
    assert roundtrip.get("generate_evidence") is True

    conn.execute("INSERT INTO raw_users VALUES ('u3', 'a@acme.io', '2026-01-03 00:00:00')")
    res2 = IDRRunner(adapter).run(RunConfig(run_mode="INCR", strict=True))
    assert res2.status == "SUCCESS"
    assert adapter.query_one("SELECT COUNT(*) FROM idr_out.edge_evidence") > 0
    adapter.close()


@pytest.mark.integration
def test_identity_identifiers_current_legacy_pk_migration():
    """Legacy 2-col PK (entity_key, identifier_type) migrates cleanly to 3-col PK preserving rows."""
    conn = duckdb.connect(":memory:")
    adapter = DuckDBAdapter(conn)
    conn.execute("CREATE SCHEMA idr_meta")
    conn.execute("CREATE SCHEMA idr_work")
    conn.execute("CREATE SCHEMA idr_out")
    conn.execute("""
        CREATE TABLE idr_out.identity_identifiers_current (
            entity_key VARCHAR,
            identifier_type VARCHAR,
            identifier_value_norm VARCHAR,
            is_hashed BOOLEAN,
            updated_at TIMESTAMP,
            run_id VARCHAR,
            PRIMARY KEY (entity_key, identifier_type)
        )
    """)
    conn.execute("""
        INSERT INTO idr_out.identity_identifiers_current VALUES
            ('crm:1', 'EMAIL', 'aaa@x.com', FALSE, TIMESTAMP '2026-01-01 00:00:00', 'run_old')
    """)

    applied = SchemaManager(adapter).ensure_schema()
    assert "MIGRATE_PK idr_out.identity_identifiers_current" in applied

    cols = adapter.get_table_columns("idr_out.identity_identifiers_current")
    pk_cols = {c["name"].lower() for c in cols if c.get("is_pk")}
    assert pk_cols == {"entity_key", "identifier_type", "identifier_value_norm"}

    conn.execute("CREATE TABLE raw_t (id INT, email VARCHAR, ts TIMESTAMP)")
    conn.execute("""
        INSERT INTO raw_t VALUES
            (1, 'aaa@x.com', TIMESTAMP '2026-01-01 00:00:00'),
            (1, 'zzz@x.com', TIMESTAMP '2026-01-01 00:00:00')
    """)
    apply_config_to_warehouse(
        adapter,
        {
            "sources": [
                {
                    "id": "crm",
                    "table": "raw_t",
                    "entity_key": "id",
                    "watermark_column": "ts",
                    "identifiers": [{"type": "EMAIL", "expr": "email"}],
                }
            ],
            "rules": [{"id": "r1", "match_keys": ["EMAIL"], "canonicalize": "LOWERCASE"}],
        },
    )
    res = IDRRunner(adapter).run(RunConfig(run_mode="FULL"))
    assert res.status == "SUCCESS"
    vals = {
        r["identifier_value_norm"]
        for r in adapter.query(
            "SELECT identifier_value_norm FROM idr_out.identity_identifiers_current WHERE entity_key = 'crm:1'"
        )
    }
    assert vals == {"aaa@x.com", "zzz@x.com"}
    adapter.close()

