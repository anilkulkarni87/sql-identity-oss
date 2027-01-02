"""Tests for deterministic `idr why-not` / `idr why` pair debugger across CLI, API, and MCP."""

from __future__ import annotations

import hashlib
import json

from fastapi.testclient import TestClient

from idr_core.cli import main as cli_main
from idr_core.config import config_to_sql
from idr_core.runner import IDRRunner, RunConfig
from idr_core.why_not import diagnose_entity_pair


def _setup_world(adapter) -> None:
    adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    adapter.execute(
        """
        CREATE OR REPLACE TABLE raw.people (
            id VARCHAR,
            email VARCHAR,
            phone VARCHAR,
            mrn VARCHAR,
            facility VARCHAR,
            first_name VARCHAR,
            dob VARCHAR
        )
        """
    )
    adapter.execute(
        """
        INSERT INTO raw.people VALUES
            ('1', 'alice@example.com', '+1 (555) 123-4567', 'M100', 'HOSP_A', 'Alice', '1990-01-01'),
            ('2', 'alice@example.com', '5551234567',        'M100', 'HOSP_A', 'Alice', '1990-01-01'),
            ('3', 'bob+tag@example.com', '5559998888',      'M200', 'HOSP_A', 'Bob',   '1985-05-05'),
            ('4', 'bob@example.com',     '+1 (555) 999-8888', 'M200', 'HOSP_B', 'Bob', '1985-05-06'),
            ('5', 'blocked@example.com', 'unknown',         NULL,   'HOSP_A', 'Eve',   NULL),
            ('6', 'blocked@example.com', '123',             NULL,   'HOSP_A', 'Eve',   '1991-01-01'),
            ('7', 'hub@shared.com',      '5550001111',      NULL,   'HOSP_A', 'Hub1',  NULL),
            ('8', 'hub@shared.com',      '5550002222',      NULL,   'HOSP_A', 'Hub2',  NULL),
            ('9', 'hub@shared.com',      '5550003333',      NULL,   'HOSP_A', 'Hub3',  NULL),
            ('10', 'supp@example.com',   '5554445555',      NULL,   'HOSP_A', 'Sup',   NULL),
            ('11', 'supp@example.com',   '5554445555',      NULL,   'HOSP_A', 'Sup2',  NULL),
            ('12', 'comp@a.com',         NULL,              NULL,   'HOSP_A', 'Carol', '1988-02-02'),
            ('13', 'comp@b.com',         NULL,              NULL,   'HOSP_A', 'Carol', NULL),
            ('14', 'override@example.com', NULL,            NULL,   'HOSP_A', 'Dan',   NULL),
            ('15', 'override@example.com', NULL,            NULL,   'HOSP_A', 'Dan',   NULL)
        """
    )
    adapter.execute("CREATE OR REPLACE TABLE raw.orgs (id VARCHAR, email VARCHAR)")
    adapter.execute("INSERT INTO raw.orgs VALUES ('o1', 'alice@example.com')")

    cfg = {
        "sources": [
            {
                "id": "people",
                "table": "raw.people",
                "entity_key": "id",
                "entity_kind": "person",
                "identifiers": [
                    {"type": "EMAIL", "expr": "email"},
                    {"type": "PHONE", "expr": "phone"},
                    {"type": "MRN", "expr": "mrn", "issuer": "facility"},
                    {"type": "FIRST_NAME", "expr": "first_name"},
                    {"type": "DOB", "expr": "dob"},
                ],
            },
            {
                "id": "orgs",
                "table": "raw.orgs",
                "entity_key": "id",
                "entity_kind": "organization",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
            },
        ],
        "rules": [
            {"id": "email_rule", "type": "EXACT", "match_keys": ["EMAIL"], "canonicalize": "EMAIL_STANDARD", "max_group_size": 2},
            {"id": "phone_rule", "type": "EXACT", "match_keys": ["PHONE"], "canonicalize": "EXACT", "max_group_size": 10},
            {"id": "mrn_rule", "type": "EXACT", "match_keys": ["MRN"], "canonicalize": "EXACT", "max_group_size": 10},
            {
                "id": "name_dob",
                "type": "COMPOSITE_EXACT",
                "components": ["FIRST_NAME", "DOB"],
                "max_group_size": 10,
            },
        ],
        "exclusions": [
            {"identifier_type": "EMAIL", "value": "blocked@example.com", "match_type": "EXACT", "reason": "test block"}
        ],
        "overrides": [
            {"type": "DO_NOT_LINK", "entity_key_a": "people:14", "entity_key_b": "people:15", "reason": "manual split"}
        ],
    }
    for stmt in config_to_sql(cfg, dialect=adapter.dialect):
        if stmt and stmt.strip():
            adapter.execute(stmt)

    # Mark people:10 as RTBF suppressed
    sup_hash = hashlib.sha256(b"people:10").hexdigest()
    adapter.execute(
        f"INSERT INTO idr_meta.privacy_suppression (entity_key_hash, request_id) "
        f"VALUES ('{sup_hash}', 'req_test_1')"
    )

    IDRRunner(adapter).run(RunConfig(run_mode="FULL"))


def test_why_not_all_deterministic_gates(duckdb_adapter):
    _setup_world(duckdb_adapter)

    # 1. MERGED bridge path (with default PII masking)
    merged = diagnose_entity_pair(duckdb_adapter, "people:1", "people:2")
    assert merged["status"] == "MERGED"
    assert merged["hop_count"] >= 1
    assert merged["pii_masked"] is True
    assert "alice@example.com" not in json.dumps(merged)

    # 2. ENTITY_KIND_MISMATCH
    kind = diagnose_entity_pair(duckdb_adapter, "people:1", "orgs:o1")
    codes = {f["reason_code"] for f in kind["findings"]}
    assert kind["status"] == "NOT_MERGED"
    assert "ENTITY_KIND_MISMATCH" in codes

    # 3. CANONICALIZATION_MISMATCH (EMAIL_STRIP_PLUS & PHONE_US_10) + ISSUER_MISMATCH
    canon = diagnose_entity_pair(duckdb_adapter, "people:3", "people:4")
    c_codes = {f["reason_code"] for f in canon["findings"]}
    assert "CANONICALIZATION_MISMATCH" in c_codes
    assert "ISSUER_MISMATCH" in c_codes

    # 4. EXCLUSION_FILTERED + SENTINEL_OR_SHORT_VALUE
    excl = diagnose_entity_pair(duckdb_adapter, "people:5", "people:6")
    e_codes = {f["reason_code"] for f in excl["findings"]}
    assert "EXCLUSION_FILTERED" in e_codes
    assert "SENTINEL_OR_SHORT_VALUE" in e_codes

    # 5. SUPERNODE_SKIPPED (max_group_size=2 on EMAIL, 3 entities share hub@shared.com)
    hub = diagnose_entity_pair(duckdb_adapter, "people:7", "people:8")
    assert "SUPERNODE_SKIPPED" in {f["reason_code"] for f in hub["findings"]}

    # 6. RTBF_SUPPRESSED
    rtbf = diagnose_entity_pair(duckdb_adapter, "people:10", "people:11")
    assert "RTBF_SUPPRESSED" in {f["reason_code"] for f in rtbf["findings"]}

    # 7. COMPOSITE_MISSING_COMPONENT
    comp = diagnose_entity_pair(duckdb_adapter, "people:12", "people:13")
    assert "COMPOSITE_MISSING_COMPONENT" in {f["reason_code"] for f in comp["findings"]}

    # 8. OVERRIDE_BLOCKED
    ov = diagnose_entity_pair(duckdb_adapter, "people:14", "people:15")
    assert "OVERRIDE_BLOCKED" in {f["reason_code"] for f in ov["findings"]}

    # 9. PROBABILISTIC_BELOW_THRESHOLD
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE idr_work.ext_scores AS "
        "SELECT 'people:12' AS unique_id_l, 'people:13' AS unique_id_r, 0.72 AS match_probability"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_meta.external_edge_source "
        "(edge_source_id, table_fqn, edge_type, left_entity_key_expr, right_entity_key_expr, score_expr, min_score, max_degree, is_active) "
        "VALUES ('prob_test', 'idr_work.ext_scores', 'PROB_TEST', 'unique_id_l', 'unique_id_r', 'match_probability', 0.85, 25, TRUE)"
    )
    prob = diagnose_entity_pair(duckdb_adapter, "people:12", "people:13")
    assert "PROBABILISTIC_BELOW_THRESHOLD" in {f["reason_code"] for f in prob["findings"]}


def test_why_not_cli_api_and_mcp(duckdb_adapter, tmp_path, capsys, monkeypatch):
    _setup_world(duckdb_adapter)

    # API test
    from idr_api.dependencies import get_manager
    from idr_api.main import app

    monkeypatch.setenv("IDR_ALLOW_INSECURE_DEV_AUTH", "true")
    mgr = get_manager()
    mgr.set_adapter_for_user("dev-user", duckdb_adapter, {"platform": "duckdb"})
    try:
        client = TestClient(app)
        resp = client.get(
            "/api/explorer/diagnose-pair",
            params={"entity_key_a": "people:14", "entity_key_b": "people:15"},
        )
        assert resp.status_code == 200
        assert resp.json()["primary_reason"] == "OVERRIDE_BLOCKED"

        # Verify registration on real FastMCP server instance AND execute tool
        import asyncio

        import idr_mcp.server as mcp_server

        monkeypatch.setattr(mcp_server, "get_adapter", lambda: duckdb_adapter)
        real_tools = asyncio.run(mcp_server.mcp.list_tools())
        assert any(t.name == "diagnose_entity_pair" for t in real_tools)

        from idr_mcp.diagnostics_tools import register_diagnostics_tools

        class _DummyMCP:
            def tool(self):
                return lambda fn: fn

        tools = register_diagnostics_tools(_DummyMCP(), lambda: duckdb_adapter)
        mcp_res = tools["diagnose_entity_pair"]("people:1", "people:2")
        assert mcp_res["status"] == "MERGED"
    finally:
        mgr.disconnect()

    # CLI test against a real DuckDB file
    import duckdb

    db_file = tmp_path / "why_test.duckdb"
    con = duckdb.connect(str(db_file))
    from idr_core.adapters.duckdb import DuckDBAdapter
    from idr_core.schema_manager import SchemaManager

    file_adapter = DuckDBAdapter(con)
    SchemaManager(file_adapter).ensure_schema()
    _setup_world(file_adapter)
    con.close()

    capsys.readouterr()
    rc = cli_main(["why-not", "people:14", "people:15", "-p", "duckdb", "--db", str(db_file), "--json"])
    assert rc == 0
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert payload["primary_reason"] == "OVERRIDE_BLOCKED"
