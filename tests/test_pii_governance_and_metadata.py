"""Tests for catalog metadata, governance tags, PII masking, and cross-warehouse prompt inspection."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from idr_core.adapters.bigquery import BigQueryAdapter
from idr_core.adapters.databricks import DatabricksAdapter
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.adapters.snowflake import SnowflakeAdapter
from idr_core.config import apply_config_to_warehouse
from idr_core.llm import LLMClient, LLMConfig, mask_pii_payload
from idr_core.pii_governance import (
    classify_column_sensitivity,
    extract_column_metadata_hints,
    extract_table_entity_kind_hint,
    is_mask_sentinel_value,
    normalize_mask_sentinels,
)
from idr_core.profiler import IDRDataProfiler
from idr_core.runner import IDRRunner
from idr_core.schema_manager import SchemaManager
from idr_core.semantic_layer import build_semantic_catalog, to_zero_pii_llm_context


@pytest.mark.unit
def test_metadata_classification_and_tag_hints():
    # Opaque column name flagged by catalog description mentioning PII/PHI
    is_pii, reason = classify_column_sensitivity(
        "attr_99",
        description="Patient medical record number (PHI)",
    )
    assert is_pii is True
    assert reason == "catalog_description"

    # BigQuery policy_tag:* governance tag flags opaque column
    is_pii_bq, reason_bq = classify_column_sensitivity(
        "col_x",
        tags=["policy_tag:high_sensitivity_pii"],
    )
    assert is_pii_bq is True
    assert reason_bq == "governance_tag"

    # Unity Catalog key:value governance tag
    is_pii_uc, reason_uc = classify_column_sensitivity(
        "col_y",
        tags=["classification=confidential_pci"],
    )
    assert is_pii_uc is True
    assert reason_uc == "governance_tag"

    # Non-PII opaque column stays non-PII
    is_safe, reason_safe = classify_column_sensitivity(
        "loyalty_tier",
        description="Customer reward tier badge",
        tags=["domain=marketing"],
    )
    assert is_safe is False
    assert reason_safe is None

    # Masked/deprecated hints prevent matching reuse
    hints = extract_column_metadata_hints(
        description="DEPRECATED masked legacy contact field (redacted)",
        tags=["masking_policy=sha256_mask"],
    )
    assert hints["is_masked_metadata"] is True
    assert hints["exclude_from_matching"] is True

    # Table entity kind inference from description & tags
    assert (
        extract_table_entity_kind_hint(
            "raw.dim_01",
            description="Master patient registry table",
        )
        == "patient"
    )
    assert (
        extract_table_entity_kind_hint(
            "raw.acct",
            tags=["entity_kind=organization"],
        )
        == "organization"
    )


@pytest.mark.duckdb
@pytest.mark.unit
def test_duckdb_adapter_extracts_table_and_column_comments(duckdb_adapter):
    duckdb_adapter.execute(
        """
        CREATE TABLE raw_patients (
            pat_id VARCHAR,
            opaque_code VARCHAR,
            tier VARCHAR
        )
        """
    )
    duckdb_adapter.execute("COMMENT ON TABLE raw_patients IS 'Clinical patient directory'")
    duckdb_adapter.execute(
        "COMMENT ON COLUMN raw_patients.opaque_code IS 'Patient medical record number (PHI)'"
    )

    assert duckdb_adapter.get_table_description("raw_patients") == "Clinical patient directory"
    cols = {c["name"]: c for c in duckdb_adapter.get_table_columns("raw_patients")}
    assert cols["opaque_code"]["description"] == "Patient medical record number (PHI)"
    assert cols["pat_id"].get("description", "") == ""


@pytest.mark.unit
def test_bigquery_adapter_extracts_policy_tags_labels_and_descriptions():
    client = MagicMock()
    client.project = "demo-proj"
    client.get_table.return_value = SimpleNamespace(
        description="Healthcare patient demographic records",
        labels={"entity_kind": "patient", "sensitivity": "phi"},
        schema=[
            SimpleNamespace(
                name="patient_id",
                field_type="STRING",
                description="Primary patient identifier",
                policy_tags=None,
            ),
            SimpleNamespace(
                name="attr_07",
                field_type="STRING",
                description="Government identifier",
                policy_tags=SimpleNamespace(
                    names=["projects/demo-proj/locations/us/taxonomies/1/policyTags/pii_ssn"]
                ),
            ),
        ],
    )
    adapter = BigQueryAdapter(client, project="demo-proj")

    cols = {c["name"]: c for c in adapter.get_table_columns("demo-proj.raw.patients")}
    assert cols["attr_07"]["description"] == "Government identifier"
    assert "policy_tag:pii_ssn" in cols["attr_07"]["tags"]
    assert adapter.get_table_description("demo-proj.raw.patients") == (
        "Healthcare patient demographic records"
    )
    assert "entity_kind=patient" in adapter.get_table_tags("demo-proj.raw.patients")
    assert "sensitivity=phi" in adapter.get_table_tags("demo-proj.raw.patients")


@pytest.mark.unit
def test_snowflake_adapter_tags_description_and_permission_fallback():
    mock_conn = MagicMock(spec=["cursor", "close"])
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = [
        ("PATIENT_ID", "VARCHAR", "COLUMN", "Y", None, "Y", None, None, None, "Patient key"),
        ("ATTR_99", "VARCHAR", "COLUMN", "Y", None, "N", None, None, None, "Internal PHI note"),
    ]
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    adapter = SnowflakeAdapter(mock_conn)

    # 1) Normal metadata + tag extraction
    def _mock_query_ok(sql: str):
        upper = sql.upper()
        if "TAG_REFERENCES" in upper:
            return [
                {"COLUMN_NAME": "ATTR_99", "TAG_NAME": "PII_CLASS", "TAG_VALUE": "PHI"},
            ]
        if "INFORMATION_SCHEMA.TABLES" in upper:
            return [{"COMMENT": "Snowflake patient master table"}]
        return []

    adapter.query = _mock_query_ok
    cols = {c["name"]: c for c in adapter.get_table_columns("DB.RAW.PATIENTS")}
    assert cols["attr_99"]["description"] == "Internal PHI note"
    assert "PII_CLASS=PHI" in cols["attr_99"]["tags"]
    assert adapter.get_table_description("DB.RAW.PATIENTS") == "Snowflake patient master table"

    # 2) Restricted role where TAG_REFERENCES & TABLES metadata raise permission errors -> zero-fail
    mock_cursor.fetchall.return_value = [
        ("PATIENT_ID", "VARCHAR", "COLUMN", "Y", None, "Y", None, None, None, None),
    ]

    def _mock_query_restricted(sql: str):
        raise RuntimeError("SQL access control error: Insufficient privileges to operate on TAG_REFERENCES")

    adapter._table_descriptions = {}
    adapter.query = _mock_query_restricted
    cols_fallback = adapter.get_table_columns("DB.RAW.PATIENTS")
    assert len(cols_fallback) == 1
    assert cols_fallback[0].get("tags", []) == []
    assert adapter.get_table_description("DB.RAW.PATIENTS") in (None, "")


@pytest.mark.unit
def test_databricks_adapter_tags_description_and_permission_fallback():
    mock_conn = MagicMock(spec=["cursor", "close"])
    mock_cursor = MagicMock()
    mock_cursor.fetchall.return_value = [
        ("cust_id", "string", "Customer ID"),
        ("secret_col", "string", "Masked email hash"),
    ]
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    adapter = DatabricksAdapter(mock_conn, catalog="prod")

    def _mock_query_ok(sql: str):
        lower = sql.lower()
        if "column_tags" in lower:
            return [
                {"column_name": "secret_col", "tag_name": "governance", "tag_value": "pii"},
            ]
        if "information_schema.tables" in lower:
            return [{"comment": "Databricks CRM table"}]
        return []

    adapter.query = _mock_query_ok
    cols = {c["name"]: c for c in adapter.get_table_columns("prod.raw.crm")}
    assert cols["secret_col"]["description"] == "Masked email hash"
    assert "governance=pii" in cols["secret_col"]["tags"]
    assert adapter.get_table_description("prod.raw.crm") == "Databricks CRM table"

    mock_cursor.fetchall.return_value = [("cust_id", "string", "")]

    def _mock_query_restricted(sql: str):
        raise RuntimeError("UNAUTHORIZED: Insufficient privilege on system.information_schema")

    adapter._table_descriptions = {}
    adapter.query = _mock_query_restricted
    cols_fallback = adapter.get_table_columns("prod.raw.crm")
    assert len(cols_fallback) == 1
    assert cols_fallback[0].get("tags", []) == []
    assert adapter.get_table_description("prod.raw.crm") in (None, "")


@pytest.mark.duckdb
@pytest.mark.ai
def test_profiler_uses_metadata_and_rejects_masked_columns(duckdb_adapter):
    duckdb_adapter.execute(
        """
        CREATE TABLE raw_ehr (
            patient_id VARCHAR,
            email_active VARCHAR,
            email_masked_sentinel VARCHAR,
            email_masked_comment VARCHAR,
            mrn_opaque VARCHAR
        )
        """
    )
    duckdb_adapter.execute("COMMENT ON TABLE raw_ehr IS 'Hospital patient encounter roster'")
    duckdb_adapter.execute(
        "COMMENT ON COLUMN raw_ehr.email_masked_comment IS 'DEPRECATED masked contact email'"
    )
    duckdb_adapter.execute(
        "COMMENT ON COLUMN raw_ehr.mrn_opaque IS 'Patient medical record number (PHI)'"
    )
    duckdb_adapter.execute(
        """
        INSERT INTO raw_ehr VALUES
            ('P1', 'alice@hospital.org', '***MASKED***', 'hidden1@example.org', 'MRN-1001'),
            ('P2', 'bob@hospital.org', '***MASKED***', 'hidden2@example.org', 'MRN-1002'),
            ('P3', 'carol@hospital.org', '***MASKED***', 'hidden3@example.org', 'MRN-1003'),
            ('P4', 'dave@hospital.org', '***MASKED***', 'hidden4@example.org', 'MRN-1004')
        """
    )

    profiler = IDRDataProfiler(duckdb_adapter)
    schema_profile = profiler.profile_tables_safe(["raw_ehr"], sample_size=100, compute_overlap=False)
    assert len(schema_profile.tables) == 1
    table_prof = schema_profile.tables[0]

    assert table_prof.hint_entity_kind == "patient"
    cols = {c.name: c for c in table_prof.columns}

    # Active unmasked email is detected as EMAIL identifier
    assert cols["email_active"].hint_identifier_type == "email"
    assert cols["email_active"].email_rate == 1.0

    # Masked sentinel column (>=50% '***MASKED***') MUST NOT be proposed as an identifier
    assert cols["email_masked_sentinel"].hint_identifier_type is None

    # Masked/deprecated comment column MUST NOT be proposed as an identifier
    assert cols["email_masked_comment"].is_masked_metadata is True
    assert cols["email_masked_comment"].hint_identifier_type is None

    # Opaque PHI column flagged via catalog description
    assert cols["mrn_opaque"].is_pii_metadata is True
    assert cols["mrn_opaque"].description == "Patient medical record number (PHI)"


@pytest.mark.duckdb
@pytest.mark.ai
def test_semantic_catalog_inherits_source_column_comments(duckdb_adapter):
    duckdb_adapter.execute(
        """
        CREATE TABLE raw_clinic (
            patient_id VARCHAR,
            email VARCHAR,
            attr_99 VARCHAR,
            loyalty_tier VARCHAR,
            updated_at TIMESTAMP
        )
        """
    )
    duckdb_adapter.execute(
        "COMMENT ON COLUMN raw_clinic.attr_99 IS 'Patient medical record number (PHI)'"
    )
    duckdb_adapter.execute(
        "COMMENT ON COLUMN raw_clinic.loyalty_tier IS 'Public membership tier'"
    )
    duckdb_adapter.execute(
        """
        INSERT INTO raw_clinic VALUES
            ('P1', 'alice@clinic.org', 'MRN-90001', 'GOLD', TIMESTAMP '2026-01-01 10:00:00'),
            ('P2', 'alice@clinic.org', 'MRN-90001', 'GOLD', TIMESTAMP '2026-01-02 10:00:00'),
            ('P3', 'bob@clinic.org', 'MRN-90002', 'SILVER', TIMESTAMP '2026-01-03 10:00:00')
        """
    )

    config = {
        "sources": [
            {
                "id": "clinic",
                "table": "raw_clinic",
                "entity_key": "patient_id",
                "entity_type": "PRIMARY",
                "entity_kind": "patient",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "attr_99", "expr": "attr_99"},
                    {"name": "loyalty_tier", "expr": "loyalty_tier"},
                    {"name": "updated_at", "expr": "updated_at"},
                ],
            }
        ],
        "rules": [
            {"id": "r_email", "type": "EMAIL", "canonicalize": "EMAIL_STANDARD", "max_group_size": 100}
        ],
        "survivorship": [
            {"attribute": "attr_99", "strategy": "RECENCY", "recency_field": "updated_at"},
            {"attribute": "loyalty_tier", "strategy": "RECENCY", "recency_field": "updated_at"},
        ],
    }
    apply_config_to_warehouse(duckdb_adapter, config)
    res = IDRRunner(duckdb_adapter).run()
    assert res.status in ("SUCCESS", "SUCCESS_WITH_WARNINGS")

    catalog = build_semantic_catalog(duckdb_adapter)
    assert "attr_99" in catalog.pii_excluded_columns
    attr_map = {a.name: a for a in catalog.attributes}
    assert attr_map["attr_99"].is_pii_protected is True
    assert attr_map["attr_99"].pii_reason == "catalog_description"
    assert "catalog_description" in attr_map["attr_99"].description
    assert attr_map["attr_99"].top_values == []

    # Loyalty tier stays exposed and non-PII
    assert attr_map["loyalty_tier"].is_pii_protected is False
    assert "loyalty_tier" not in catalog.pii_excluded_columns

    # LLM context strictly omits raw MRN-90001 values
    llm_ctx = to_zero_pii_llm_context(catalog)
    serialized = json.dumps(llm_ctx)
    assert "MRN-90001" not in serialized
    assert "MRN-90002" not in serialized
    assert "alice@clinic.org" not in serialized


@pytest.mark.unit
@pytest.mark.ai
def test_nested_masking_sentinel_normalization_and_cross_warehouse_prompt_equivalence():
    assert is_mask_sentinel_value("***MASKED***") is True
    assert is_mask_sentinel_value("[REDACTED]") is True
    assert is_mask_sentinel_value("alice@acme.io") is False
    assert normalize_mask_sentinels("val=***MASKED*** next=REDACTED") == "val=<MASKED> next=<MASKED>"

    sf_payload = {
        "cluster": {
            "resolved_id": "R1",
            "attributes": {
                "email": "***MASKED***",
                "nested_json": json.dumps({"phone": "555-123-4567", "city": "Boston"}),
            },
        }
    }
    dbx_payload = {
        "cluster": {
            "resolved_id": "R1",
            "attributes": {
                "email": "REDACTED",
                "nested_json": json.dumps({"phone": "555-123-4567", "city": "Boston"}),
            },
        }
    }
    bq_payload = {
        "cluster": {
            "resolved_id": "R1",
            "attributes": {
                "email": "[REDACTED]",
                "nested_json": json.dumps({"phone": "555-123-4567", "city": "Boston"}),
            },
        }
    }

    masked_sf = mask_pii_payload(sf_payload, normalize_sentinels=True)
    masked_dbx = mask_pii_payload(dbx_payload, normalize_sentinels=True)
    masked_bq = mask_pii_payload(bq_payload, normalize_sentinels=True)

    assert masked_sf["cluster"]["attributes"]["email"] == "<MASKED>"
    assert "555-123-4567" not in masked_sf["cluster"]["attributes"]["nested_json"]
    assert masked_sf == masked_dbx == masked_bq

    previews = []
    for dialect, payload in [("snowflake", masked_sf), ("databricks", masked_dbx), ("bigquery", masked_bq)]:
        mock_adapter = MagicMock()
        mock_adapter.dialect = dialect
        client = LLMClient(
            LLMConfig(provider="warehouse", model="test-model", mask_pii=True),
            adapter=mock_adapter,
        )
        msgs = [
            {"role": "system", "content": "Explain cluster."},
            {"role": "user", "content": json.dumps(payload, sort_keys=True)},
        ]
        previews.append(client.preview_prompt(msgs, normalize_sentinels=True))

    hashes = {p["prompt_sha256"] for p in previews}
    assert len(hashes) == 1
    assert "Boston" in previews[0]["prompt_text"]


@pytest.mark.duckdb
@pytest.mark.ai
def test_cli_explain_inspect_prompt(tmp_path, capsys, monkeypatch):
    from idr_core.cli import main

    duckdb = pytest.importorskip("duckdb")
    db_file = tmp_path / "inspect_prompt.duckdb"
    conn = duckdb.connect(str(db_file))
    adapter = DuckDBAdapter(conn)
    SchemaManager(adapter).initialize(reset=True)
    adapter.execute(
        """
        CREATE TABLE raw_crm (
            customer_id VARCHAR,
            email VARCHAR,
            first_name VARCHAR,
            updated_at TIMESTAMP
        )
        """
    )
    adapter.execute(
        """
        INSERT INTO raw_crm VALUES
            ('C1', 'alice@acme.io', 'Alice', TIMESTAMP '2026-01-01 10:00:00'),
            ('C2', 'alice@acme.io', 'Alicia', TIMESTAMP '2026-01-02 10:00:00')
        """
    )
    apply_config_to_warehouse(
        adapter,
        {
            "sources": [
                {
                    "id": "crm",
                    "table": "raw_crm",
                    "entity_key": "customer_id",
                    "entity_type": "PRIMARY",
                    "watermark_column": "updated_at",
                    "identifiers": [{"type": "EMAIL", "expr": "email"}],
                    "attributes": [{"name": "first_name", "expr": "first_name"}],
                }
            ],
            "rules": [
                {"id": "r_email", "type": "EMAIL", "canonicalize": "EMAIL_STANDARD", "max_group_size": 100}
            ],
            "survivorship": [{"attribute": "first_name", "strategy": "RECENCY", "recency_field": "updated_at"}],
        },
    )
    IDRRunner(adapter).run()
    rows = adapter.query("SELECT DISTINCT resolved_id FROM idr_out.identity_resolved_membership_current")
    resolved_id = rows[0]["resolved_id"]
    adapter.close()

    # Ensure no LLM network call is attempted when --inspect-prompt is used
    def _fail_chat(*args, **kwargs):
        raise AssertionError("LLM chat() must not be called during --inspect-prompt")

    monkeypatch.setattr(LLMClient, "chat", _fail_chat)
    capsys.readouterr()

    exit_code = main(
        [
            "explain",
            resolved_id,
            "-p",
            "duckdb",
            "--db",
            str(db_file),
            "--provider",
            "openai",
            "--model",
            "gpt-4o-mini",
            "--inspect-prompt",
        ]
    )
    assert exit_code == 0
    captured = capsys.readouterr().out
    parsed = json.loads(captured)
    assert parsed["resolved_id"] == resolved_id
    assert parsed["mask_pii"] is True
    assert "prompt_sha256" in parsed
    assert "prompt_text" in parsed
    assert isinstance(parsed["messages"], list) and len(parsed["messages"]) == 2
    assert "alice@acme.io" not in parsed["prompt_text"]
