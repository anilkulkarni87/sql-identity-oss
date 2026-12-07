"""
Tests for idr_core.profiler (IDRDataProfiler).
"""

import duckdb
import pytest

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.config import validate_config
from idr_core.profiler import IDRDataProfiler


@pytest.fixture
def profiler_duckdb():
    conn = duckdb.connect(":memory:")
    adapter = DuckDBAdapter(conn)

    conn.execute("CREATE SCHEMA IF NOT EXISTS ecommerce_test")
    conn.execute("""
        CREATE TABLE ecommerce_test.customers (
            customer_id VARCHAR,
            first_name VARCHAR,
            last_name VARCHAR,
            contact_email VARCHAR,
            mailing_address VARCHAR,
            email_verified BOOLEAN,
            mobile_no VARCHAR,
            created_at TIMESTAMP
        )
    """)

    # Populate with realistic data including dummy supernode values
    conn.execute("""
        INSERT INTO ecommerce_test.customers VALUES
            ('c1', 'Alice', 'Smith', 'alice@corp.com', '123 Main St', TRUE, '555-0101', '2026-01-01 10:00:00'),
            ('c2', 'Bob', 'Jones', 'bob@corp.com', '456 Oak Ave', TRUE, '555-0102', '2026-01-02 11:00:00'),
            ('c3', 'Charlie', 'Brown', 'charlie@corp.com', '789 Pine Rd', FALSE, '555-0103', '2026-01-03 12:00:00'),
            ('c4', 'Dummy1', 'Shared', 'shared_support@example.com', 'PO Box 1', TRUE, '555-9999', '2026-01-04 13:00:00'),
            ('c5', 'Dummy2', 'Shared', 'shared_support@example.com', 'PO Box 2', TRUE, '555-9999', '2026-01-05 14:00:00'),
            ('c6', 'Dummy3', 'Shared', 'shared_support@example.com', 'PO Box 3', TRUE, '555-9999', '2026-01-06 15:00:00')
    """)

    return adapter


def test_profiler_inspects_values_and_rejects_false_positives(profiler_duckdb):
    """Verify that profiler inspects actual values, not just naive column names."""
    profiler = IDRDataProfiler(profiler_duckdb)
    result = profiler.profile_and_generate_config(["ecommerce_test.customers"], sample_size=100)

    assert result["status"] == "SUCCESS"
    assert result["tables_profiled"] == 1
    assert result["is_valid_idr_config"] is True

    cfg = result["suggested_config"]
    source = cfg["sources"][0]

    # 1. Entity Key must be customer_id (100% unique, zero nulls)
    assert source["entity_key"] == "customer_id"

    # 2. Watermark must be created_at (timestamp)
    assert source["watermark_column"] == "created_at"

    # 3. contact_email should be recognized as email
    id_map = {i["type"]: i["expr"] for i in source["identifiers"]}
    assert id_map.get("email") == "contact_email"

    # 4. mobile_no should be recognized as phone
    assert id_map.get("phone") == "mobile_no"

    # 5. mailing_address and email_verified MUST NOT be treated as identifiers!
    assert "mailing_address" not in id_map.values()
    assert "email_verified" not in id_map.values()

    # 6. Attributes should include first_name and last_name
    attrs = {a["name"] for a in source["attributes"]}
    assert "first_name" in attrs
    assert "last_name" in attrs

    # 7. Supernode detection: shared_support@example.com and 555-9999 should be auto-flagged in exclusions
    excl_vals = {e["value"] for e in cfg["exclusions"]}
    assert "shared_support@example.com" in excl_vals or "555-9999" in excl_vals

    # 8. Rules must be generated and valid
    rule_keys = [r["match_keys"] for r in cfg["rules"]]
    assert ["email"] in rule_keys
    assert ["phone"] in rule_keys

    # 9. IDR config validator must pass
    assert validate_config(cfg) is True


def test_discover_and_suggest_rules_output_file(profiler_duckdb, tmp_path):
    """Verify discover_and_suggest_rules saves YAML to output_file."""
    from idr_core.connection_manager import ConnectionManager
    from idr_mcp import server as mcp_server

    ConnectionManager.instance().set_adapter(profiler_duckdb, {"platform": "duckdb"})
    out_yaml = tmp_path / "suggested_idr_config.yaml"

    res = mcp_server.discover_and_suggest_rules(
        table_fqn="ecommerce_test.customers",
        output_file=str(out_yaml),
    )

    assert res.get("status") == "SUCCESS"
    assert out_yaml.exists()
    assert out_yaml.stat().st_size > 50
    assert "sources:" in out_yaml.read_text()
    assert res.get("saved_to_file") == str(out_yaml.resolve())


def test_profiler_rejects_date_as_phone_and_excludes_non_identity_tables(profiler_duckdb):
    """Verify that temporal columns (e.g. end_date) are never classified as phone, and non-customer tables are excluded."""
    # Create an experiments table with dates that could falsely match phone digits if dashes were removed
    profiler_duckdb.execute("""
        CREATE TABLE ecommerce_test.experiments (
            experiment_id VARCHAR,
            name VARCHAR,
            status VARCHAR,
            start_date VARCHAR,
            end_date VARCHAR
        )
    """)
    profiler_duckdb.execute("""
        INSERT INTO ecommerce_test.experiments VALUES
            ('exp_1', 'Checkout Flow A/B', 'ACTIVE', '2026-01-01', '2026-03-31'),
            ('exp_2', 'Search Relevance Test', 'COMPLETED', '2025-11-01', '2026-02-28')
    """)

    profiler = IDRDataProfiler(profiler_duckdb)
    result = profiler.profile_and_generate_config(
        ["ecommerce_test.customers", "ecommerce_test.experiments"],
        sample_size=100
    )

    assert result["status"] == "SUCCESS"
    cfg = result["suggested_config"]
    source_tables = [s["table"] for s in cfg["sources"]]

    # customers has valid identifiers, so it MUST be included
    assert "ecommerce_test.customers" in source_tables

    # experiments has NO identifiers (end_date must NOT be tagged as phone), so it MUST be excluded from sources
    assert "ecommerce_test.experiments" not in source_tables

    # Check diagnostic reason
    diag = result["profiling_diagnostics"]["ecommerce_test.experiments"]
    assert diag["included"] is False
    assert "0 customer identifiers" in diag["reason"]


def test_profiler_detects_phones_with_extensions_and_excludes_session_id(profiler_duckdb):
    """Verify phones with extensions (e.g. 001-...x3389) are detected as phone, and session_id is not treated as device_id."""
    profiler_duckdb.execute("""
        CREATE TABLE ecommerce_test.orders_online (
            order_id VARCHAR,
            customer_id VARCHAR,
            phone_number VARCHAR,
            session_id VARCHAR,
            total_amount DOUBLE
        )
    """)
    profiler_duckdb.execute("""
        INSERT INTO ecommerce_test.orders_online VALUES
            ('ord_1', 'c1', '001-218-519-6001x3389', 'sess_abc123', 99.50),
            ('ord_2', 'c2', '+1-695-993-1034x1316', 'sess_xyz789', 149.00),
            ('ord_3', 'c3', '(791)366-9784x80184', 'sess_def456', 29.99),
            ('ord_4', 'c4', '332.934.3378x56154', 'sess_ghi012', 45.00)
    """)

    profiler = IDRDataProfiler(profiler_duckdb)
    result = profiler.profile_and_generate_config(["ecommerce_test.orders_online"], sample_size=10)

    assert result["status"] == "SUCCESS"
    source = result["suggested_config"]["sources"][0]
    id_map = {i["type"]: i["expr"] for i in source["identifiers"]}

    # customer_id is detected
    assert id_map.get("customer_id") == "customer_id"

    # phone_number with extensions MUST be detected as phone!
    assert id_map.get("phone") == "phone_number"

    # session_id MUST NOT be classified as device_id! It belongs in attributes!
    assert id_map.get("device_id") is None
    attr_names = {a["name"] for a in source["attributes"]}
    assert "session_id" in attr_names


def test_profiler_opportunistic_catalog_descriptions_and_pk_hints():
    """Verify catalog descriptions & declared PK hints enrich SafeTableProfile and filter rep/deprecated columns when present."""
    from unittest.mock import MagicMock

    adapter = MagicMock()
    adapter.dialect = "bigquery"
    adapter.get_table_description.return_value = "Core B2C customer master table"
    adapter.get_table_columns.return_value = [
        {"name": "row_uuid", "type": "STRING", "is_pk": True, "description": "Unique row primary key"},
        {"name": "customer_id", "type": "STRING", "description": "Global customer identifier"},
        {"name": "email", "type": "STRING", "description": "Customer login email"},
        {"name": "rep_email", "type": "STRING", "description": "Assigned sales rep email - internal"},
        {"name": "updated_at", "type": "TIMESTAMP"},
    ]
    adapter.query_one.return_value = 3
    adapter.query.return_value = [
        {
            "row_uuid": "u1",
            "customer_id": "c1",
            "email": "alice@gmail.com",
            "rep_email": "rep1@company.com",
            "updated_at": "2026-01-01 00:00:00",
        },
        {
            "row_uuid": "u2",
            "customer_id": "c2",
            "email": "bob@gmail.com",
            "rep_email": "rep2@company.com",
            "updated_at": "2026-01-02 00:00:00",
        },
        {
            "row_uuid": "u3",
            "customer_id": "c3",
            "email": "carol@gmail.com",
            "rep_email": "rep3@company.com",
            "updated_at": "2026-01-03 00:00:00",
        },
    ]

    profiler = IDRDataProfiler(adapter)
    schema_prof = profiler.profile_tables_safe(["crm.customers"], sample_size=50, compute_overlap=False)
    assert len(schema_prof.tables) == 1
    tprof = schema_prof.tables[0]
    assert tprof.description == "Core B2C customer master table"
    # Declared PK hint prefers row_uuid over customer_id even though both are 100% unique
    assert tprof.hint_entity_key == "row_uuid"

    col_by_name = {c.name: c for c in tprof.columns}
    # email is classified as identifier, while rep_email is excluded due to "sales rep" description
    assert col_by_name["email"].hint_role == "identifier"
    assert col_by_name["rep_email"].hint_role == "attribute"

    prompt_dict = tprof.to_prompt_dict()
    assert prompt_dict["description"] == "Core B2C customer master table"
    # updated_at has no description, so "description" key is omitted to save tokens
    wm_entry = next(c for c in prompt_dict["key_and_signal_columns"] if c["name"] == "updated_at")
    assert "description" not in wm_entry
    email_entry = next(c for c in prompt_dict["key_and_signal_columns"] if c["name"] == "email")
    assert email_entry["description"] == "Customer login email"


@pytest.mark.integration
def test_profiler_flags_duplicate_entity_keys(duckdb_adapter):
    duckdb_adapter.execute("CREATE SCHEMA raw")
    duckdb_adapter.execute(
        "CREATE TABLE raw.dup_tbl (customer_id INT, email VARCHAR, updated_at TIMESTAMP)"
    )
    duckdb_adapter.execute("""
        INSERT INTO raw.dup_tbl VALUES
            (1, 'a@b.com', TIMESTAMP '2026-01-01 00:00:00'),
            (1, 'a@b.com', TIMESTAMP '2026-01-02 00:00:00')
    """)
    res = IDRDataProfiler(duckdb_adapter).profile_and_generate_config(["raw.dup_tbl"])
    src = res["suggested_config"]["sources"][0]
    assert src.get("deduplicate") is True
    assert res["profiling_diagnostics"]["raw.dup_tbl"]["duplicate_entity_keys_detected"] is True


@pytest.mark.integration
def test_profiler_blocks_surrogate_pk_collision_and_uses_canonical_pk_type(duckdb_adapter):
    duckdb_adapter.execute("CREATE SCHEMA raw")
    duckdb_adapter.execute(
        "CREATE TABLE raw.customers (customer_id INT, email VARCHAR, created_at TIMESTAMP)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.ad_spend_daily (spend_id INT, campaign VARCHAR, cost DOUBLE)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.returns (return_id INT, customer_id INT, refund_amount DOUBLE)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.fraud_flags (flag_id INT, customer_id INT, risk_score INT)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.orders_online (order_id INT, customer_id INT, order_date TIMESTAMP)"
    )
    duckdb_adapter.execute(
        "CREATE TABLE raw.loyalty_transactions (loyalty_txn_id INT, loyalty_id VARCHAR, source_order_id INT)"
    )
    for cid in range(1, 11):
        duckdb_adapter.execute(
            f"INSERT INTO raw.customers VALUES ({cid}, 'u{cid}@example.com', TIMESTAMP '2026-01-01 00:00:00')"
        )
    for i in range(1, 21):
        cid = ((i - 1) % 10) + 1
        duckdb_adapter.execute(f"INSERT INTO raw.ad_spend_daily VALUES ({i}, 'camp_{i}', 12.5)")
        duckdb_adapter.execute(f"INSERT INTO raw.returns VALUES ({i}, {cid}, 5.0)")
        duckdb_adapter.execute(f"INSERT INTO raw.fraud_flags VALUES ({i}, {cid}, 10)")
        duckdb_adapter.execute(
            f"INSERT INTO raw.orders_online VALUES ({100 + i}, {cid}, TIMESTAMP '2026-01-02 00:00:00')"
        )
        duckdb_adapter.execute(
            f"INSERT INTO raw.loyalty_transactions VALUES ({500 + i}, 'LOY_{cid}', {100 + i})"
        )

    sp = IDRDataProfiler(duckdb_adapter).profile_tables_safe(
        [
            "raw.customers",
            "raw.ad_spend_daily",
            "raw.returns",
            "raw.fraud_flags",
            "raw.orders_online",
            "raw.loyalty_transactions",
        ]
    )
    assert all(
        "spend_id" not in (ov.identifier_type, ov.column_a, ov.column_b)
        for ov in sp.overlaps
    )
    order_overlaps = [
        ov
        for ov in sp.overlaps
        if {ov.table_a, ov.table_b} == {"raw.orders_online", "raw.loyalty_transactions"}
    ]
    assert len(order_overlaps) == 1
    assert order_overlaps[0].identifier_type == "order_id"
    loy_cols = {c.name: c for c in sp.table_map()["raw.loyalty_transactions"].columns}
    assert loy_cols["source_order_id"].hint_identifier_type == "order_id"





