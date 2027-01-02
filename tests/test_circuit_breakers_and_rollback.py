"""Domain tests for YAML-native circuit breakers and Git-for-Identity-Graph diff/rollback."""

from __future__ import annotations

import asyncio
import json

import duckdb
import pytest
from fastapi.testclient import TestClient

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.circuit_breakers import validate_circuit_breakers
from idr_core.cli import main as cli_main
from idr_core.config import config_to_sql, sql_to_config, validate_config
from idr_core.exceptions import CircuitBreakerTripped
from idr_core.graph_history import (
    diff_graph_runs,
    list_graph_commits,
    record_membership_snapshot,
    rollback_graph_to_run,
)
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager


def _apply_cfg(adapter, cfg: dict) -> None:
    for stmt in config_to_sql(cfg, dialect=adapter.dialect):
        if stmt and stmt.strip():
            adapter.execute(stmt)


def _seed_base(adapter) -> dict:
    adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    adapter.execute(
        "CREATE OR REPLACE TABLE raw.people (id VARCHAR, email VARCHAR, phone VARCHAR)"
    )
    adapter.execute(
        """
        INSERT INTO raw.people VALUES
            ('1', 'alice@example.com', '5551111111'),
            ('2', 'alice@example.com', '5552222222'),
            ('3', 'bob@example.com',   '5553333333'),
            ('4', 'carol@example.com', '5554444444')
        """
    )
    return {
        "sources": [
            {
                "id": "people",
                "table": "raw.people",
                "entity_key": "id",
                "identifiers": [
                    {"type": "EMAIL", "expr": "email"},
                    {"type": "PHONE", "expr": "phone"},
                ],
            }
        ],
        "rules": [
            {"id": "email_rule", "type": "EXACT", "match_keys": ["EMAIL"], "canonicalize": "EMAIL_STANDARD"},
            {"id": "phone_rule", "type": "EXACT", "match_keys": ["PHONE"], "canonicalize": "PHONE_DIGITS"},
        ],
        "circuit_breakers": {
            "enabled": True,
            "max_moved_entities_pct": 80.0,
            "max_cluster_size": 10,
            "max_singleton_rate_delta_pct": 80.0,
        },
    }


def _membership_map(adapter) -> dict:
    return {
        r["entity_key"]: r["resolved_id"]
        for r in adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }


def test_circuit_breaker_validation_and_roundtrip(duckdb_adapter):
    cfg = _seed_base(duckdb_adapter)
    assert validate_config(cfg) is True
    _apply_cfg(duckdb_adapter, cfg)

    rt = sql_to_config(duckdb_adapter)
    assert rt["circuit_breakers"]["max_cluster_size"] == 10
    assert rt["circuit_breakers"]["max_singleton_rate_delta_pct"] == pytest.approx(80.0)

    with pytest.raises(ValueError):
        validate_circuit_breakers({"max_cluster_size": 1})
    with pytest.raises(ValueError):
        validate_circuit_breakers({"max_singleton_rate_delta_pct": 150.0})


def test_circuit_breakers_veto_without_mutating_live_outputs(duckdb_adapter):
    cfg = _seed_base(duckdb_adapter)
    _apply_cfg(duckdb_adapter, cfg)
    assert IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL")).status == "SUCCESS"
    before = _membership_map(duckdb_adapter)

    # Inject a merge that creates a 3-entity cluster and lowers singleton rate sharply.
    duckdb_adapter.execute("UPDATE raw.people SET email = 'alice@example.com' WHERE id = '3'")
    cfg["circuit_breakers"] = {"enabled": True, "max_cluster_size": 2}
    _apply_cfg(duckdb_adapter, cfg)

    res_size = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert res_size.status == "FAILED"
    assert res_size.error_code == "CIRCUIT_BREAKER_TRIPPED"
    assert "max_cluster_size" in (res_size.error or "")
    assert _membership_map(duckdb_adapter) == before

    # Verify CircuitBreakerTripped exception type directly on singleton rate delta.
    from idr_core.circuit_breakers import evaluate_circuit_breakers

    cfg["circuit_breakers"] = {"enabled": True, "max_singleton_rate_delta_pct": 1.0}
    _apply_cfg(duckdb_adapter, cfg)
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE idr_work._backup_identity_resolved_membership_current AS "
        "SELECT * FROM idr_out.identity_resolved_membership_current"
    )
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE idr_work.lp_labels AS "
        "SELECT entity_key, 'people:1' AS label FROM idr_out.identity_resolved_membership_current"
    )
    with pytest.raises(CircuitBreakerTripped, match="singleton_rate_delta"):
        evaluate_circuit_breakers(
            duckdb_adapter,
            RunConfig(run_mode="FULL"),
            {"identity_resolved_membership_current": True},
        )


def test_graph_snapshots_retention_diff_and_rollback(duckdb_adapter, monkeypatch):
    monkeypatch.setenv("IDR_GRAPH_HISTORY_MAX_RUNS", "3")
    cfg = _seed_base(duckdb_adapter)
    cfg.pop("circuit_breakers")
    _apply_cfg(duckdb_adapter, cfg)

    r1 = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert r1.status == "SUCCESS"
    m1 = _membership_map(duckdb_adapter)

    # Run 2: merge bob (3) with alice (1,2) and add entity 5
    duckdb_adapter.execute("UPDATE raw.people SET email = 'alice@example.com' WHERE id = '3'")
    duckdb_adapter.execute("INSERT INTO raw.people VALUES ('5', 'eve@example.com', '5555555555')")
    r2 = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert r2.status == "SUCCESS"
    m2 = _membership_map(duckdb_adapter)

    diff = diff_graph_runs(duckdb_adapter, r1.run_id, r2.run_id)
    assert diff["entities_added"] == 1
    assert diff["entities_removed"] == 0
    assert diff["entities_moved"] >= 1
    assert diff["merges_count"] >= 1
    assert diff["cluster_delta"] == 0  # merged 3 into 1 (+0 -> -1), added 5 (+1) => net 0

    # Verify split detection in reverse direction
    rev_diff = diff_graph_runs(duckdb_adapter, r2.run_id, r1.run_id)
    assert rev_diff["entities_removed"] == 1
    assert rev_diff["splits_count"] >= 1

    # Dry-run rollback must NOT mutate current membership
    dry = rollback_graph_to_run(duckdb_adapter, r1.run_id, dry_run=True)
    assert dry["status"] == "DRY_RUN"
    assert _membership_map(duckdb_adapter) == m2

    # Live rollback restores exact membership from r1 and creates audit run + reversible snapshot
    live = rollback_graph_to_run(duckdb_adapter, r1.run_id, dry_run=False)
    assert live["status"] == "SUCCESS"
    assert _membership_map(duckdb_adapter) == m1
    hist_modes = [
        r["run_mode"]
        for r in duckdb_adapter.query(
            f"SELECT run_mode FROM idr_out.run_history WHERE run_id = '{live['rollback_run_id']}'"
        )
    ]
    assert hist_modes == ["ROLLBACK"]

    # Retention pruning caps snapshots at 3
    record_membership_snapshot(duckdb_adapter, "extra_snap_1", max_retained_runs=3)
    record_membership_snapshot(duckdb_adapter, "extra_snap_2", max_retained_runs=3)
    assert len(list_graph_commits(duckdb_adapter, limit=20)) == 3


def test_diff_and_rollback_cli_api_and_mcp(duckdb_adapter, tmp_path, capsys, monkeypatch):
    cfg = _seed_base(duckdb_adapter)
    cfg.pop("circuit_breakers")
    _apply_cfg(duckdb_adapter, cfg)
    r1 = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    duckdb_adapter.execute("UPDATE raw.people SET email = 'alice@example.com' WHERE id = '3'")
    r2 = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))
    assert r1.status == "SUCCESS" and r2.status == "SUCCESS"

    # REST API + RBAC 403 check
    from idr_api.dependencies import get_current_user, get_manager
    from idr_api.main import app

    monkeypatch.setenv("IDR_ALLOW_INSECURE_DEV_AUTH", "true")
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "false")
    mgr = get_manager()
    mgr.set_adapter_for_user("dev-user", duckdb_adapter, {"platform": "duckdb"})
    mgr.set_adapter_for_user("viewer-1", duckdb_adapter, {"platform": "duckdb"})
    try:
        client = TestClient(app)
        rc_commits = client.get("/api/runs/commits")
        assert rc_commits.status_code == 200
        assert len(rc_commits.json()["commits"]) >= 2

        rc_diff = client.get("/api/runs/diff", params={"run_a": r1.run_id, "run_b": r2.run_id})
        assert rc_diff.status_code == 200
        assert rc_diff.json()["merges_count"] >= 1

        rc_dry = client.post(f"/api/runs/{r1.run_id}/rollback", json={"dry_run": True})
        assert rc_dry.status_code == 200
        assert rc_dry.json()["status"] == "DRY_RUN"

        # Viewer must be rejected on rollback endpoint
        app.dependency_overrides[get_current_user] = lambda: {"sub": "viewer-1", "roles": ["viewer"]}
        rc_403 = client.post(f"/api/runs/{r1.run_id}/rollback", json={"dry_run": False})
        assert rc_403.status_code == 403
        app.dependency_overrides.pop(get_current_user, None)

        # Real FastMCP registration + 2-step confirmation token check
        import idr_mcp.server as mcp_server
        from idr_mcp.diagnostics_tools import register_diagnostics_tools

        monkeypatch.setattr(mcp_server, "get_adapter", lambda: duckdb_adapter)
        real_names = {t.name for t in asyncio.run(mcp_server.mcp.list_tools())}
        assert "diff_graph_runs" in real_names
        assert "rollback_identity_graph" in real_names

        class _DummyMCP:
            def tool(self):
                return lambda fn: fn

        tools = register_diagnostics_tools(_DummyMCP(), lambda: duckdb_adapter)
        mcp_diff = tools["diff_graph_runs"](r1.run_id, r2.run_id)
        assert mcp_diff["merges_count"] >= 1

        unconfirmed = tools["rollback_identity_graph"](r1.run_id, dry_run=False)
        assert unconfirmed["status"] == "CONFIRMATION_REQUIRED"

        preview = tools["rollback_identity_graph"](r1.run_id, dry_run=True)
        token = preview["confirmation_token"]
        assert token.startswith("idr_conf_")
        confirmed = tools["rollback_identity_graph"](
            r1.run_id, dry_run=False, confirmation_token=token
        )
        assert confirmed["status"] == "SUCCESS"
    finally:
        app.dependency_overrides.pop(get_current_user, None)
        mgr.disconnect()

    # CLI test against a real DuckDB file
    db_file = tmp_path / "history_cli.duckdb"
    con = duckdb.connect(str(db_file))
    fa = DuckDBAdapter(con)
    SchemaManager(fa).ensure_schema()
    _apply_cfg(fa, _seed_base(fa))
    IDRRunner(fa).run(RunConfig(run_mode="FULL"))
    fa.execute("UPDATE raw.people SET email = 'alice@example.com' WHERE id = '3'")
    IDRRunner(fa).run(RunConfig(run_mode="FULL"))
    con.close()

    capsys.readouterr()
    assert cli_main(["diff", "previous", "current", "-p", "duckdb", "--db", str(db_file), "--json"]) == 0
    diff_out = json.loads(capsys.readouterr().out)
    assert diff_out["merges_count"] >= 1

    capsys.readouterr()
    assert cli_main(["rollback", "previous", "--dry-run", "-p", "duckdb", "--db", str(db_file), "--json"]) == 0
    rb_out = json.loads(capsys.readouterr().out)
    assert rb_out["status"] == "DRY_RUN"
