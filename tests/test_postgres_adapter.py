"""Unit and optional live PostgreSQL 17 end-to-end tests for PostgresAdapter (5th dialect)."""

from __future__ import annotations

import os
import sys
from unittest.mock import patch

import pytest

from idr_core.adapters import get_adapter_class, get_dialect_config, list_adapters
from idr_core.adapters.postgres import (
    PostgresAdapter,
    build_postgres_dsn,
    rewrite_create_or_replace,
    translate_qmark_params,
)
from idr_core.config import apply_config_to_warehouse
from idr_core.config.sql_helpers import build_batched_upsert, build_single_upsert
from idr_core.privacy import PrivacyManager
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager
from idr_core.stages.base import BaseStage


@pytest.mark.unit
def test_postgres_dialect_config_and_registry():
    assert "postgres" in list_adapters()
    assert get_adapter_class("postgres") is PostgresAdapter
    cfg = get_dialect_config("postgres")
    assert cfg["string_type"] == "TEXT"
    assert cfg["float_type"] == "DOUBLE PRECISION"
    assert cfg["int_type"] == "BIGINT"
    assert "ENCODE(SHA256" in cfg["sha256"]("email")
    assert "SPLIT_PART" in cfg["split_part"]("entity_key", ":", 1)


@pytest.mark.unit
def test_build_postgres_dsn_variants(monkeypatch):
    monkeypatch.delenv("IDR_POSTGRES_DSN", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert (
        build_postgres_dsn({"dsn": "postgresql://u:p@db.supabase.co:5432/postgres?sslmode=require"})
        == "postgresql://u:p@db.supabase.co:5432/postgres?sslmode=require"
    )
    built = build_postgres_dsn(
        {"host": "neon.example.com", "port": 5432, "database": "app", "user": "u", "password": "p@1", "sslmode": "require"}
    )
    assert built == "postgresql://u:p%401@neon.example.com:5432/app?sslmode=require"
    with pytest.raises(ValueError, match="PostgreSQL connection requires"):
        build_postgres_dsn({})


@pytest.mark.unit
def test_rewrite_create_or_replace_and_qmark_translation():
    rewritten = rewrite_create_or_replace(
        "CREATE OR REPLACE TABLE idr_work.edges AS\nSELECT 1 AS a;"
    )
    assert rewritten == [
        "DROP TABLE IF EXISTS idr_work.edges",
        "CREATE TABLE idr_work.edges AS\nSELECT 1 AS a",
    ]
    tmp_rewritten = rewrite_create_or_replace("CREATE OR REPLACE TEMP TABLE _t AS SELECT 1")
    assert tmp_rewritten == [
        "DROP TABLE IF EXISTS _t",
        "CREATE TEMP TABLE _t AS SELECT 1",
    ]
    assert rewrite_create_or_replace("INSERT INTO t VALUES (1);") == ["INSERT INTO t VALUES (1)"]
    assert (
        translate_qmark_params("SELECT * FROM t WHERE a = ? AND b = '?' AND c LIKE '%x%' AND d = ?")
        == "SELECT * FROM t WHERE a = %s AND b = '?' AND c LIKE '%%x%%' AND d = %s"
    )


@pytest.mark.unit
def test_postgres_sql_helpers_and_exclusion_regex():
    single = build_single_upsert("postgres", "idr_meta.privacy_suppression", ["entity_key_hash"], {"entity_key_hash": "abc"})
    assert "ON CONFLICT (entity_key_hash) DO NOTHING" in single
    assert "INSERT OR IGNORE" not in single

    batch = build_batched_upsert(
        "postgres",
        "idr_meta.rule",
        ["rule_id"],
        [{"rule_id": "r1", "priority": 1}, {"rule_id": "r2", "priority": 2}],
    )
    assert "ON CONFLICT (rule_id) DO UPDATE SET" in batch

    pred = BaseStage._exclusion_match_predicate("identifier_type", "identifier_value_norm", dialect="postgres")
    assert "~ LOWER(ex.identifier_value_pattern)" in pred
    assert "RLIKE" not in pred

    with patch.dict(sys.modules, {"psycopg": None}):
        with pytest.raises(ImportError, match="\\[postgres\\]"):
            PostgresAdapter("postgresql://u:p@localhost/db")


@pytest.mark.integration
def test_postgres_live_end_to_end_pipeline():
    dsn = os.environ.get("IDR_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("Set IDR_TEST_POSTGRES_DSN to run live PostgreSQL 17 pipeline test")

    adapter = PostgresAdapter(dsn)
    try:
        adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
        adapter.execute(
            """
            CREATE OR REPLACE TABLE raw.pg_people (
                id TEXT,
                email TEXT,
                phone TEXT,
                first_name TEXT,
                last_name TEXT,
                dob TEXT,
                deleted BOOLEAN,
                updated_at TIMESTAMP
            )
            """
        )
        adapter.execute("DELETE FROM raw.pg_people")
        adapter.execute(
            """
            INSERT INTO raw.pg_people VALUES
                ('1', 'Alice+promo@Example.com', '+1-555-234-0001', 'Alice', 'Smith', '1990-01-01', FALSE, TIMESTAMP '2026-01-01 00:00:00'),
                ('2', 'alice@example.com',       NULL,              'Alice', 'Smith', '1990-01-01', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
                ('3', 'bob@example.com',         '5552340002',      'Bob',   'Jones', '1985-05-05', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
                ('4', 'bot-42@test.com',         NULL,              NULL,    NULL,    NULL,         FALSE, TIMESTAMP '2026-01-02 00:00:00')
            """
        )
        cfg = {
            "sources": [
                {
                    "id": "pg_crm",
                    "table": "raw.pg_people",
                    "entity_key": "id",
                    "entity_kind": "person",
                    "watermark_column": "updated_at",
                    "deleted_column": "deleted",
                    "identifiers": [
                        {"type": "EMAIL", "expr": "email"},
                        {"type": "PHONE", "expr": "phone"},
                        {"type": "FIRST_NAME", "expr": "first_name"},
                        {"type": "LAST_NAME", "expr": "last_name"},
                        {"type": "DOB", "expr": "dob"},
                    ],
                    "attributes": [{"name": "email", "expr": "email"}],
                }
            ],
            "rules": [
                {"id": "r_email", "type": "EXACT", "match_keys": ["EMAIL"], "priority": 1, "canonicalize": "EMAIL_STRIP_PLUS"},
                {"id": "r_phone", "type": "EXACT", "match_keys": ["PHONE"], "priority": 2, "canonicalize": "PHONE_US_10"},
                {"id": "name_dob", "type": "COMPOSITE_EXACT", "match_keys": ["FIRST_NAME", "LAST_NAME", "DOB"], "priority": 3, "canonicalize": "LOWERCASE"},
            ],
            "exclusions": [{"type": "EMAIL", "value": "bot-[0-9]+@test\\.com", "match": "REGEX", "reason": "bot"}],
            "survivorship": [{"attribute": "email", "strategy": "RECENCY", "recency_field": "updated_at"}],
            "use_default_exclusions": False,
        }
        SchemaManager(adapter).initialize(reset=True)
        apply_config_to_warehouse(adapter, cfg)

        full_res = IDRRunner(adapter).run(
            RunConfig(run_mode="FULL", emit_profile_provenance=True, emit_profile_quality=True)
        )
        assert "SUCCESS" in full_res.status, f"FULL failed: {full_res}"

        memberships = {
            r["entity_key"]: r["resolved_id"]
            for r in adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
        }
        assert memberships["pg_crm:1"] == memberships["pg_crm:2"]
        assert memberships["pg_crm:3"] != memberships["pg_crm:1"]
        assert memberships["pg_crm:4"] != memberships["pg_crm:1"]

        # Incremental update + Golden Layer v2
        adapter.execute(
            "INSERT INTO raw.pg_people VALUES ('5', 'bob+news@example.com', NULL, NULL, NULL, NULL, FALSE, TIMESTAMP '2026-01-03 00:00:00')"
        )
        incr_res = IDRRunner(adapter).run(RunConfig(run_mode="INCR"))
        assert "SUCCESS" in incr_res.status
        assert adapter.query_one(
            "SELECT resolved_id FROM idr_out.identity_resolved_membership_current WHERE entity_key = ?",
            params=["pg_crm:5"],
        ) == memberships["pg_crm:3"]

        # RTBF purge on live Postgres
        rtbf = PrivacyManager(adapter).forget(entity_key="pg_crm:3", reason="PG_TEST_RTBF")
        assert rtbf["status"] == "COMPLETED"
        assert adapter.query_one(
            "SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current WHERE entity_key = 'pg_crm:3'"
        ) == 0
    finally:
        adapter.close()
