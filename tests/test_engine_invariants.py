"""Regression tests for security, SQL dialect, determinism, INCR parity, and governance invariants."""

from __future__ import annotations

import hashlib
import logging
import urllib.error
from pathlib import Path
from unittest.mock import patch

import pytest

from idr_api import dependencies as deps
from idr_api.main import app
from idr_core.adapters.databricks import DatabricksAdapter
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.ai_assistant import _build_escalation_client
from idr_core.config import apply_config_to_warehouse, config_to_sql, sql_to_config
from idr_core.config.sql_helpers import escape_sql_string
from idr_core.config.validators import validate_fqn, validate_sql_expr
from idr_core.llm import LLMClient, LLMConfig
from idr_core.privacy import PrivacyManager
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager
from idr_core.segment_sql import validate_segment_filter_sql
from idr_core.source_relation import source_relation_sql
from idr_core.stages.base import StageContext
from idr_core.stages.preflight import PreflightStage
from idr_core.survivorship import _surv_all_true, _surv_any_true, _surv_collect_distinct
from idr_core.webhooks import emit_webhook_event


def _init_duckdb(adapter: DuckDBAdapter) -> None:
    SchemaManager(adapter).initialize(reset=False)


def test_fqn_allows_hyphenated_gcp_project_and_rejects_injection(duckdb_adapter):
    assert validate_fqn("ga4-134745.ecommerce_synth.customers") == "ga4-134745.ecommerce_synth.customers"
    assert validate_fqn("`ga4-134745.ecommerce_synth.customers`") == "`ga4-134745.ecommerce_synth.customers`"
    for bad in ("a--b.c.d", "tbl; DROP TABLE users", "a-b.c", "tbl-"):
        with pytest.raises(ValueError):
            validate_fqn(bad)
    with pytest.raises(ValueError):
        validate_sql_expr("id--comment")
    with pytest.raises(ValueError):
        duckdb_adapter.get_table_columns("raw.users; DROP TABLE x")
    with pytest.raises(ValueError):
        duckdb_adapter.get_table_description("raw.users; DROP TABLE x")


def test_segment_filter_rejects_backslash_escape():
    with pytest.raises(ValueError, match="escape"):
        validate_segment_filter_sql(r"email = 'a\' OR 1=1 --'")
    with pytest.raises(ValueError):
        validate_segment_filter_sql(r"tier = 'GOLD\\'")


def test_databricks_bind_spark_params_single_pass_and_escapes():
    sql = "SELECT * FROM t WHERE note = 'keep ? literal' AND a = ? AND b = ?"
    bound = DatabricksAdapter._bind_spark_params(sql, ["x ? y", "trail\\slash'quote"])
    assert "'keep ? literal'" in bound
    assert "'x ? y'" in bound
    assert r"'trail\\slash''quote'" in bound
    with pytest.raises(ValueError):
        DatabricksAdapter._bind_spark_params("SELECT ? WHERE 1=1", ["a", "b"])


def test_escape_sql_string_and_survivorship_dialects():
    assert escape_sql_string(r"a\b'c", "bigquery") == r"a\\b\'c"
    assert escape_sql_string(r"a\b'c", "databricks") == r"a\\b\'c"
    assert escape_sql_string(r"a\b'c", "snowflake") == r"a\\b''c"
    assert escape_sql_string("a'c", "duckdb") == "a''c"
    assert "AS BOOL" in _surv_any_true("opt_in", {}, "bigquery", {})
    assert "AS BOOL" in _surv_all_true("verified", {}, "bigquery", {})
    assert "ORDER BY tags" in _surv_collect_distinct("tags", {}, "duckdb", {})
    assert "ORDER BY tags" in _surv_collect_distinct("tags", {}, "bigquery", {})
    assert "ARRAY_SORT" in _surv_collect_distinct("tags", {}, "databricks", {})
    assert "ARRAY_SORT" in _surv_collect_distinct("tags", {}, "snowflake", {})


def test_source_relation_sql_deterministic_no_order_by_1():
    sql = source_relation_sql(
        "raw.customers",
        "customer_id",
        deduplicate=True,
        tie_breakers=["email"],
    )
    assert "ORDER BY 1" not in sql
    assert "email ASC" in sql
    assert "(customer_id) ASC" in sql


def test_mcp_discover_refuses_output_file_when_remote(monkeypatch, duckdb_adapter):
    import idr_mcp.server as mcp_srv
    from idr_api import mcp_auth

    monkeypatch.setattr(mcp_srv, "get_adapter", lambda: duckdb_adapter)
    tok = mcp_auth.CURRENT_MCP_USER_KEY.set("remote-user-1")
    try:
        res = mcp_srv.discover_and_suggest_rules(
            table_fqn="raw.customers",
            output_file="/tmp/should_not_write.yaml",
        )
        assert res["status"] == "FORBIDDEN"
    finally:
        mcp_auth.CURRENT_MCP_USER_KEY.reset(tok)


def test_setup_discover_columns_rejects_bad_fqn(monkeypatch, duckdb_adapter):
    from fastapi.testclient import TestClient

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
    mgr = deps.get_manager()
    dev_key = deps.get_user_key({"sub": "dev-user", "email": "dev@local", "roles": ["admin"]})
    mgr.set_adapter_for_user(dev_key, duckdb_adapter, {"platform": "duckdb"})
    try:
        client = TestClient(app)
        resp = client.get("/api/setup/discover/columns", params={"table": "raw.t; DROP TABLE x"})
        assert resp.status_code == 400
    finally:
        mgr._store.disconnect_all()


def test_set_adapter_for_user_isolates_global_connection_manager(duckdb_adapter):
    from idr_core.connection_manager import ConnectionManager

    mgr = deps.get_manager()
    cm = ConnectionManager.instance()
    prev_adapter = cm._adapter
    cm._adapter = None
    try:
        mgr.set_adapter_for_user("alice@example.com", duckdb_adapter, {"platform": "duckdb"})
        assert mgr.get_adapter_for_user("alice@example.com") is duckdb_adapter
        assert cm._adapter is None
    finally:
        mgr._store.disconnect_user("alice@example.com")
        cm._adapter = prev_adapter


def test_zero_egress_escalation_and_gemini_header_and_webhook_scrub(monkeypatch, caplog):
    class _FakeSnowflakeAdapter:
        dialect = "snowflake"

    base = LLMClient(LLMConfig(provider="warehouse", model="llama3.1-8b"), adapter=_FakeSnowflakeAdapter())
    with pytest.raises(ValueError, match="snowflake"):
        _build_escalation_client(base, _FakeSnowflakeAdapter(), "openai", "gpt-4o")

    captured = {}

    class _FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b'{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}'

    class _FakeOpener:
        def open(self, req, timeout=None):
            captured["url"] = req.full_url
            captured["headers"] = dict(req.headers)
            return _FakeResp()

    with patch("urllib.request.build_opener", return_value=_FakeOpener()):
        gem = LLMClient(LLMConfig(provider="gemini", model="gemini-2.0-flash", api_key="SECRET_KEY_XYZ"))
        assert gem.chat([{"role": "user", "content": "hi"}]) == "ok"
    assert "SECRET_KEY_XYZ" not in captured["url"]
    assert "?" not in captured["url"]
    assert captured["headers"].get("X-goog-api-key") == "SECRET_KEY_XYZ"

    caplog.set_level(logging.WARNING)
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("down")):
        ok = emit_webhook_event(
            "run.completed",
            {"run_id": "r1"},
            webhook_url="https://hooks.slack.com/services/T00/B00/TOP_SECRET_TOKEN?foo=bar",
        )
    assert ok is False
    assert "TOP_SECRET_TOKEN" not in caplog.text
    assert "hooks.slack.com" in caplog.text


def test_overrides_apostrophe_keys_and_regex_exclusion_and_dry_run_skipped(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("CREATE TABLE raw.users (id VARCHAR, email VARCHAR, updated_at TIMESTAMP)")
    duckdb_adapter.execute(
        """
        INSERT INTO raw.users VALUES
            ('o''malley', 'shared@acme.org', TIMESTAMP '2026-01-01 00:00:00'),
            ('b''smith', 'shared@acme.org', TIMESTAMP '2026-01-01 00:00:00'),
            ('r1', 'bot+1234@spam.example', TIMESTAMP '2026-01-01 00:00:00'),
            ('r2', 'bot+1234@spam.example', TIMESTAMP '2026-01-01 00:00:00'),
            ('h1', 'hub@acme.org', TIMESTAMP '2026-01-01 00:00:00'),
            ('h2', 'hub@acme.org', TIMESTAMP '2026-01-01 00:00:00'),
            ('h3', 'hub@acme.org', TIMESTAMP '2026-01-01 00:00:00')
        """
    )
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.users",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "watermark_lookback_minutes": 15,
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [{"name": "email", "expr": "email"}],
            }
        ],
        "rules": [
            {
                "id": "r_email",
                "identifier_type": "email",
                "canonicalize": "LOWERCASE",
                "max_group_size": 2,
                "priority": 1,
            }
        ],
        "exclusions": [
            {"type": "email", "value": r"^bot\+[0-9]+@spam\.example$", "match": "REGEX", "reason": "regex bot"}
        ],
        "overrides": [
            {"type": "DO_NOT_LINK", "entity_key_a": "crm:o'malley", "entity_key_b": "crm:b'smith", "reason": "test"}
        ],
    }
    sql_script = config_to_sql(cfg, dialect="duckdb")
    assert "watermark_lookback_minutes" in "\n".join(sql_script)
    apply_config_to_warehouse(duckdb_adapter, cfg)
    roundtrip = sql_to_config(duckdb_adapter)
    assert roundtrip["sources"][0]["watermark_lookback_minutes"] == 15

    # Dry run must NOT write to idr_out.skipped_identifier_groups
    dry = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", dry_run=True))
    assert dry.status == "DRY_RUN_COMPLETE"
    assert (
        duckdb_adapter.query_one("SELECT COUNT(*) FROM idr_out.skipped_identifier_groups") or 0
    ) == 0

    full = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert full.status == "SUCCESS"
    mem = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert mem["crm:o'malley"] != mem["crm:b'smith"]
    assert mem["crm:r1"] != mem["crm:r2"]  # REGEX exclusion kept bots unmerged
    assert (
        duckdb_adapter.query_one("SELECT COUNT(*) FROM idr_out.skipped_identifier_groups") or 0
    ) == 1


def test_incr_max_group_size_and_monotonic_watermark(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("CREATE TABLE raw.users (id VARCHAR, email VARCHAR, updated_at TIMESTAMP)")
    duckdb_adapter.execute(
        """
        INSERT INTO raw.users VALUES
            ('u1', 'dup@acme.org', TIMESTAMP '2026-01-02 00:00:00'),
            ('u2', 'dup@acme.org', TIMESTAMP '2026-01-02 00:00:00')
        """
    )
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.users",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "watermark_lookback_minutes": 2880,
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [],
            }
        ],
        "rules": [
            {"id": "r_email", "identifier_type": "email", "canonicalize": "LOWERCASE", "max_group_size": 2, "priority": 1}
        ],
    }
    apply_config_to_warehouse(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"

    # Insert late older row sharing dup@acme.org -> group size becomes 3 > max_group_size=2
    duckdb_adapter.execute(
        "INSERT INTO raw.users VALUES ('u3', 'dup@acme.org', TIMESTAMP '2026-01-01 00:00:00')"
    )
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR")).status == "SUCCESS"
    wm = duckdb_adapter.query_one(
        "SELECT CAST(last_watermark_value AS VARCHAR) FROM idr_meta.run_state WHERE table_id = 'crm'"
    )
    assert str(wm).startswith("2026-01-02")
    # Ensure u3 did NOT merge with historical u1/u2 via bypassed 10000 cap
    mem = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert mem["crm:u3"] != mem["crm:u1"]


def test_incr_external_edges_preserves_cluster_members_and_size(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("CREATE TABLE raw.users (id VARCHAR, email VARCHAR, updated_at TIMESTAMP)")
    duckdb_adapter.execute("CREATE TABLE raw.ext_pairs (id_l VARCHAR, id_r VARCHAR, score DOUBLE)")
    duckdb_adapter.execute(
        """
        INSERT INTO raw.users VALUES
            ('a1', 'a@x.com', TIMESTAMP '2026-01-01 00:00:00'),
            ('a2', 'a@x.com', TIMESTAMP '2026-01-01 00:00:00'),
            ('b1', 'b@x.com', TIMESTAMP '2026-01-01 00:00:00'),
            ('b2', 'b@x.com', TIMESTAMP '2026-01-01 00:00:00')
        """
    )
    cfg = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.users",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "watermark_lookback_minutes": 2880,
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [],
            }
        ],
        "rules": [
            {"id": "r_email", "identifier_type": "email", "canonicalize": "LOWERCASE", "max_group_size": 10, "priority": 1}
        ],
        "external_edges": [
            {
                "id": "ml_bridge",
                "table": "raw.ext_pairs",
                "edge_type": "EXT_ML",
                "left_entity_key": "id_l",
                "right_entity_key": "id_r",
                "left_source": "crm",
                "right_source": "crm",
                "score_expr": "score",
                "min_score": 0.8,
                "max_degree": 10,
            }
        ],
    }
    apply_config_to_warehouse(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"
    # New row triggers INCR + new external edge bridging cluster A and cluster B
    duckdb_adapter.execute("INSERT INTO raw.users VALUES ('c1', 'c@x.com', TIMESTAMP '2026-01-02 00:00:00')")
    duckdb_adapter.execute("INSERT INTO raw.ext_pairs VALUES ('a1', 'b1', 0.95)")
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR")).status == "SUCCESS"
    mem = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert len({mem["crm:a1"], mem["crm:a2"], mem["crm:b1"], mem["crm:b2"]}) == 1
    csize = duckdb_adapter.query_one(
        f"SELECT cluster_size FROM idr_out.identity_clusters_current WHERE resolved_id = '{mem['crm:a1']}'"
    )
    assert int(csize) == 4


def test_privacy_hashed_discovery_and_lock_check_and_dry_run_cleanup(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    email = "Alice+Promo@Example.com"
    canon_hash = hashlib.sha256(b"alice@example.com").hexdigest()
    duckdb_adapter.execute(
        f"INSERT INTO idr_out.identity_identifiers_current (entity_key, identifier_type, identifier_value_norm, is_hashed, run_id) "
        f"VALUES ('crm:a1', 'EMAIL', '{canon_hash}', TRUE, 'r1')"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_out.identity_resolved_membership_current (entity_key, resolved_id, run_id) "
        "VALUES ('crm:a1', 'crm:a1', 'r1')"
    )
    duckdb_adapter.execute(
        "CREATE TABLE IF NOT EXISTS idr_out.dry_run_results "
        "(entity_key VARCHAR, current_resolved_id VARCHAR, new_resolved_id VARCHAR, change_type VARCHAR, run_id VARCHAR)"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_out.dry_run_results (entity_key, current_resolved_id, new_resolved_id, change_type, run_id) "
        "VALUES ('crm:a1', 'crm:a1', 'crm:a1', 'UNCHANGED', 'dry_1')"
    )

    pm = PrivacyManager(duckdb_adapter)
    found = pm.discover_subject(identifier_value=email)
    assert found["entity_keys"] == ["crm:a1"]

    # Active run lock blocks live RTBF purge
    duckdb_adapter.execute(
        "INSERT INTO idr_meta.run_state (table_id, last_watermark_value, last_run_id) VALUES ('__idr_run_lock__', NULL, 'active_1')"
    )
    with pytest.raises(RuntimeError, match="active run lock"):
        pm.forget(identifier_value=email, dry_run=False)
    duckdb_adapter.execute("DELETE FROM idr_meta.run_state WHERE table_id = '__idr_run_lock__'")

    res = pm.forget(identifier_value=email, dry_run=False)
    assert res["entities_purged"] == 1
    assert duckdb_adapter.query_one("SELECT COUNT(*) FROM idr_out.dry_run_results") == 0


def test_preflight_respects_lock_ttl_and_force_unlock(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute("CREATE TABLE raw_src (id VARCHAR)")
    duckdb_adapter.execute(
        "INSERT INTO idr_meta.source_table (table_id, table_fqn, entity_type, entity_kind, entity_key_expr, is_active) "
        "VALUES ('s1', 'main.raw_src', 'PRIMARY', 'person', 'id', TRUE)"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_out.run_history (run_id, run_mode, status, started_at) "
        "VALUES ('stuck_1', 'FULL', 'RUNNING', CURRENT_TIMESTAMP)"
    )
    ctx = StageContext(
        adapter=duckdb_adapter,
        dialect={"string_type": "VARCHAR"},
        run_id="next_1",
        logger=logging.getLogger("test"),
        warnings=[],
    )
    stage = PreflightStage(ctx)
    with pytest.raises(RuntimeError, match="Concurrent run detected"):
        stage.run(lock_ttl_seconds=3600, force_unlock=False)
    assert stage.run(lock_ttl_seconds=3600, force_unlock=True) == 1
    status = duckdb_adapter.query_one("SELECT status FROM idr_out.run_history WHERE run_id = 'stuck_1'")
    assert status == "INTERRUPTED"


def test_deleted_no_wm_entity_excluded_from_lens(duckdb_adapter):
    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute("CREATE TABLE raw.items (id VARCHAR, email VARCHAR)")
    duckdb_adapter.execute("INSERT INTO raw.items VALUES ('i1', 'a@x.com'), ('i2', 'b@x.com')")
    cfg = {
        "sources": [
            {
                "id": "items",
                "table": "raw.items",
                "entity_key": "id",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [],
            }
        ],
        "rules": [
            {"id": "r_email", "identifier_type": "email", "canonicalize": "LOWERCASE", "max_group_size": 10, "priority": 1}
        ],
        "lenses": [{"id": "strict_email", "include_types": ["EMAIL"]}],
    }
    apply_config_to_warehouse(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"
    duckdb_adapter.execute("DELETE FROM raw.items WHERE id = 'i2'")
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="INCR")).status == "SUCCESS"
    lens_keys = {
        r["entity_key"]
        for r in duckdb_adapter.query(
            "SELECT entity_key FROM idr_out.identity_lens_membership_current WHERE lens_id = 'strict_email'"
        )
    }
    assert "items:i2" not in lens_keys
    assert "items:i1" in lens_keys


def test_api_cluster_detail_masks_pii_when_env_set(monkeypatch, duckdb_adapter):
    from fastapi.testclient import TestClient

    _init_duckdb(duckdb_adapter)
    duckdb_adapter.execute(
        "INSERT INTO idr_out.identity_clusters_current (resolved_id, cluster_size, confidence_score, run_id) "
        "VALUES ('crm:1', 2, 0.9, 'r1')"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_out.identity_resolved_membership_current (entity_key, resolved_id, run_id) "
        "VALUES ('crm:1', 'crm:1', 'r1'), ('crm:2', 'crm:1', 'r1')"
    )
    duckdb_adapter.execute(
        "INSERT INTO idr_out.identity_edges_current (left_entity_key, right_entity_key, identifier_type, identifier_value_norm, edge_score, run_id) "
        "VALUES ('crm:1', 'crm:2', 'EMAIL', 'alice@example.com', 1.0, 'r1')"
    )
    monkeypatch.setenv("IDR_PII_ACCESS", "masked")
    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)
    mgr = deps.get_manager()
    dev_key = deps.get_user_key({"sub": "dev-user", "email": "dev@local", "roles": ["admin"]})
    mgr.set_adapter_for_user(dev_key, duckdb_adapter, {"platform": "duckdb"})
    try:
        client = TestClient(app)
        resp = client.get("/api/clusters/crm:1")
        assert resp.status_code == 200
        assert "alice@example.com" not in resp.text
    finally:
        mgr._store.disconnect_all()


def test_dockerignore_excludes_local_keys():
    di = (Path(__file__).resolve().parents[1] / ".dockerignore").read_text(encoding="utf-8")
    for pat in ("keys/", "*.p8", ".env", "*.duckdb"):
        assert pat in di
