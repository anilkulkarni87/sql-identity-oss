"""Tests for zero-code declarative probabilistic_rules and threshold counterfactual simulation."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from idr_core.config import config_to_sql, sql_to_config, validate_config
from idr_core.probabilistic import (
    apply_probabilistic_threshold,
    maybe_materialize_probabilistic_edges,
    simulate_threshold_counterfactual,
    validate_probabilistic_rules,
)
from idr_core.runner import IDRRunner, RunConfig


def _apply_sql(adapter, config: dict) -> None:
    for stmt in config_to_sql(config, dialect=adapter.dialect):
        if stmt and stmt.strip():
            adapter.execute(stmt)


def _seed_fuzzy_people(adapter) -> dict:
    adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    adapter.execute(
        """
        CREATE OR REPLACE TABLE raw.crm (
            id VARCHAR,
            email VARCHAR,
            first_name VARCHAR,
            last_name VARCHAR,
            dob VARCHAR
        )
        """
    )
    adapter.execute(
        """
        INSERT INTO raw.crm VALUES
            ('1', 'alice@example.com', 'Alice', 'Smith', '1990-01-01'),
            ('2', NULL, 'Alicia', 'Smith', '1990-01-01'),
            ('3', 'bob@example.com', 'Bob', 'Jones', '1985-05-12'),
            ('4', 'charlie@example.com', 'Charlie', 'Brown', '1978-09-23')
        """
    )
    adapter.execute(
        """
        CREATE OR REPLACE TABLE raw.orders (
            order_cust_id VARCHAR,
            email VARCHAR,
            first_name VARCHAR,
            last_name VARCHAR,
            dob VARCHAR
        )
        """
    )
    adapter.execute(
        """
        INSERT INTO raw.orders VALUES
            ('10', 'alice@example.com', 'Alice', 'Smith', '1990-01-01'),
            ('11', 'bob.alt@example.com', 'Robert', 'Jones', '1985-05-12')
        """
    )
    return {
        "sources": [
            {
                "id": "crm",
                "table": "raw.crm",
                "entity_key": "id",
                "entity_kind": "person",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "dob", "expr": "dob"},
                ],
            },
            {
                "id": "orders",
                "table": "raw.orders",
                "entity_key": "order_cust_id",
                "entity_kind": "person",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "dob", "expr": "dob"},
                ],
            },
        ],
        "rules": [
            {"id": "email_exact", "type": "EXACT", "match_keys": ["EMAIL"], "canonicalize": "EMAIL_STANDARD"}
        ],
        "probabilistic_rules": [
            {
                "id": "person_fuzzy",
                "columns": [
                    {"name": "first_name", "match": "fuzzy"},
                    {"name": "last_name", "match": "fuzzy"},
                    {"name": "dob", "match": "exact"},
                ],
                "min_score": 0.70,
                "score_floor": 0.50,
                "max_degree": 10,
                "engine": "sql",
            }
        ],
    }


def test_probabilistic_rule_validation_and_roundtrip(duckdb_adapter):
    cfg = _seed_fuzzy_people(duckdb_adapter)
    assert validate_config(cfg) is True

    _apply_sql(duckdb_adapter, cfg)
    roundtripped = sql_to_config(duckdb_adapter)
    assert "probabilistic_rules" in roundtripped
    assert roundtripped["probabilistic_rules"][0]["id"] == "person_fuzzy"

    with pytest.raises(ValueError, match="score_floor"):
        validate_probabilistic_rules(
            [{"id": "bad", "columns": ["first_name"], "score_floor": 0.95, "min_score": 0.80}]
        )


def test_probabilistic_hybrid_lifts_recall_vs_strict(duckdb_adapter):
    cfg = _seed_fuzzy_people(duckdb_adapter)
    _apply_sql(duckdb_adapter, cfg)

    # Strict run skips probabilistic edges -> crm:1 & crm:2 stay split.
    res_strict = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=True))
    assert res_strict.status == "SUCCESS"
    m_strict = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert m_strict["crm:1"] == m_strict["orders:10"]
    assert m_strict["crm:1"] != m_strict["crm:2"]

    # Non-strict run materializes probabilistic_rules -> Alice & Alicia merge!
    res_hybrid = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=False))
    assert res_hybrid.status == "SUCCESS"
    m_hybrid = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query("SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current")
    }
    assert m_hybrid["crm:1"] == m_hybrid["crm:2"]
    assert m_hybrid["crm:1"] == m_hybrid["orders:10"]
    assert m_hybrid["crm:1"] != m_hybrid["crm:4"]


def test_probabilistic_noop_when_absent(duckdb_adapter):
    cfg = _seed_fuzzy_people(duckdb_adapter)
    cfg.pop("probabilistic_rules")
    _apply_sql(duckdb_adapter, cfg)
    assert maybe_materialize_probabilistic_edges(duckdb_adapter, "noop_run") == []


def test_threshold_simulation_and_api_endpoints(duckdb_adapter, monkeypatch):
    cfg = _seed_fuzzy_people(duckdb_adapter)
    _apply_sql(duckdb_adapter, cfg)
    IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL"))

    sim_low = simulate_threshold_counterfactual(
        duckdb_adapter, edge_source_id="prob_person_fuzzy", min_score=0.55, max_degree=10
    )
    sim_high = simulate_threshold_counterfactual(
        duckdb_adapter, edge_source_id="prob_person_fuzzy", min_score=0.99, max_degree=10
    )
    assert sim_low["edge_source_id"] == "prob_person_fuzzy"
    assert len(sim_low["curve"]) >= 6
    assert sim_low["current"]["edges_accepted"] >= sim_high["current"]["edges_accepted"]
    assert sim_low["current"]["chain_risk"] in ("low", "medium", "high")

    applied = apply_probabilistic_threshold(
        duckdb_adapter, edge_source_id="prob_person_fuzzy", min_score=0.82, max_degree=15
    )
    assert applied["status"] == "updated"
    ext_rows = duckdb_adapter.query(
        "SELECT value_json FROM idr_meta.config_extension WHERE extension_key = 'probabilistic_rules'"
    )
    assert json.loads(ext_rows[0]["value_json"])[0]["min_score"] == pytest.approx(0.82)

    # REST API + RBAC check
    from idr_api.dependencies import get_current_user, get_manager
    from idr_api.main import app

    monkeypatch.setenv("IDR_ALLOW_INSECURE_DEV_AUTH", "true")
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "false")
    mgr = get_manager()
    mgr.set_adapter_for_user("dev-user", duckdb_adapter, {"platform": "duckdb"})
    mgr.set_adapter_for_user("viewer-1", duckdb_adapter, {"platform": "duckdb"})
    try:
        client = TestClient(app)
        r_src = client.get("/api/probabilistic/sources")
        assert r_src.status_code == 200
        assert any(s["edge_source_id"] == "prob_person_fuzzy" for s in r_src.json()["sources"])

        r_sim = client.post(
            "/api/probabilistic/simulate",
            json={"edge_source_id": "prob_person_fuzzy", "min_score": 0.75, "max_degree": 12},
        )
        assert r_sim.status_code == 200
        assert "curve" in r_sim.json()

        r_app = client.post(
            "/api/probabilistic/apply",
            json={"edge_source_id": "prob_person_fuzzy", "min_score": 0.78, "max_degree": 14},
        )
        assert r_app.status_code == 200
        assert r_app.json()["min_score"] == pytest.approx(0.78)

        # Viewer role must be rejected on write endpoint even when global RBAC flag is false
        app.dependency_overrides[get_current_user] = lambda: {"sub": "viewer-1", "roles": ["viewer"]}
        r_forbidden = client.post(
            "/api/probabilistic/apply",
            json={"edge_source_id": "prob_person_fuzzy", "min_score": 0.60, "max_degree": 14},
        )
        assert r_forbidden.status_code == 403
    finally:
        app.dependency_overrides.pop(get_current_user, None)
        mgr.disconnect()


def test_probabilistic_explicit_splink_requires_install(duckdb_adapter, monkeypatch):
    import sys

    from idr_core.probabilistic import ProbabilisticRuleSpec, materialize_probabilistic_rule

    cfg = _seed_fuzzy_people(duckdb_adapter)
    _apply_cfg = cfg
    _apply_sql(duckdb_adapter, _apply_cfg)

    monkeypatch.setitem(sys.modules, "splink", None)
    monkeypatch.setitem(sys.modules, "splink.comparison_library", None)

    strict_spec = ProbabilisticRuleSpec(
        id="must_splink",
        columns=["first_name", "last_name", "dob"],
        engine="splink",
    )
    with pytest.raises(ImportError, match="splink"):
        materialize_probabilistic_rule(duckdb_adapter, strict_spec)

    auto_spec = ProbabilisticRuleSpec(
        id="auto_fallback",
        columns=["first_name", "last_name", "dob"],
        engine="auto",
    )
    res = materialize_probabilistic_rule(duckdb_adapter, auto_spec)
    assert res["engine_used"] == "sql_fellegi_sunter"


def test_probabilistic_splink_em_live(duckdb_adapter):
    pytest.importorskip("splink")
    from idr_core.probabilistic import ProbabilisticRuleSpec, materialize_probabilistic_rule

    duckdb_adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE raw.crm_big "
        "(id VARCHAR, email VARCHAR, first_name VARCHAR, last_name VARCHAR, dob VARCHAR)"
    )
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE raw.orders_big "
        "(id VARCHAR, email VARCHAR, first_name VARCHAR, last_name VARCHAR, dob VARCHAR)"
    )
    duckdb_adapter.execute(
        "CREATE OR REPLACE TABLE raw.orgs_big "
        "(id VARCHAR, email VARCHAR, first_name VARCHAR, last_name VARCHAR, dob VARCHAR)"
    )

    crm_rows = [
        ("p1", "alice@example.com", "Alice", "Henderson", "1990-01-15"),
        ("p2", "cath@example.com", "Catherine", "Williamson", "1984-07-22"),
    ]
    orders_rows = [
        ("o1", None, "Alicia", "Henderson", "1990-01-15"),
        ("o2", None, "Katherine", "Williamson", "1984-07-22"),
    ]
    for i in range(60):
        crm_rows.append((f"c_{i}", f"user{i}@example.com", f"First{i}", f"Last{i}", f"19{50 + (i % 45):02d}-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}"))
        if i % 3 == 0:
            orders_rows.append((f"ord_{i}", None, f"First{i}", f"Last{i}", f"19{50 + (i % 45):02d}-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}"))
        else:
            orders_rows.append((f"ord_{i}", f"other{i}@example.com", f"Diff{i}", f"Surname{i}", f"19{40 + (i % 40):02d}-{(i % 12) + 1:02d}-{(i % 28) + 1:02d}"))

    crm_vals = ", ".join(
        f"('{r[0]}', {repr(r[1]) if r[1] else 'NULL'}, '{r[2]}', '{r[3]}', '{r[4]}')" for r in crm_rows
    )
    ord_vals = ", ".join(
        f"('{r[0]}', {repr(r[1]) if r[1] else 'NULL'}, '{r[2]}', '{r[3]}', '{r[4]}')" for r in orders_rows
    )
    duckdb_adapter.execute(f"INSERT INTO raw.crm_big VALUES {crm_vals}")
    duckdb_adapter.execute(f"INSERT INTO raw.orders_big VALUES {ord_vals}")
    duckdb_adapter.execute(
        "INSERT INTO raw.orgs_big VALUES ('org1', NULL, 'Alice', 'Henderson', '1990-01-15')"
    )

    cfg = {
        "sources": [
            {
                "id": "crm_big",
                "table": "raw.crm_big",
                "entity_key": "id",
                "entity_kind": "person",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "dob", "expr": "dob"},
                ],
            },
            {
                "id": "orders_big",
                "table": "raw.orders_big",
                "entity_key": "id",
                "entity_kind": "person",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "dob", "expr": "dob"},
                ],
            },
            {
                "id": "orgs_big",
                "table": "raw.orgs_big",
                "entity_key": "id",
                "entity_kind": "organization",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [
                    {"name": "first_name", "expr": "first_name"},
                    {"name": "last_name", "expr": "last_name"},
                    {"name": "dob", "expr": "dob"},
                ],
            },
        ],
        "rules": [
            {"id": "email_exact", "type": "EXACT", "match_keys": ["EMAIL"], "canonicalize": "EMAIL_STANDARD"}
        ],
        "probabilistic_rules": [
            {
                "id": "splink_people",
                "columns": [
                    {"name": "first_name", "match": "fuzzy"},
                    {"name": "last_name", "match": "fuzzy"},
                    {"name": "dob", "match": "exact"},
                ],
                "min_score": 0.70,
                "score_floor": 0.50,
                "max_degree": 10,
                "engine": "splink",
            }
        ],
    }
    _apply_sql(duckdb_adapter, cfg)

    mat_res = materialize_probabilistic_rule(
        duckdb_adapter, ProbabilisticRuleSpec.model_validate(cfg["probabilistic_rules"][0])
    )
    assert mat_res["engine_used"] == "splink"
    assert mat_res["pairs_scored"] > 0

    run_res = IDRRunner(duckdb_adapter).run(RunConfig(run_mode="FULL", strict=False))
    assert run_res.status == "SUCCESS"
    mem = {
        r["entity_key"]: r["resolved_id"]
        for r in duckdb_adapter.query(
            "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
        )
    }
    assert mem["crm_big:p1"] == mem["orders_big:o1"]
    assert mem["crm_big:p2"] == mem["orders_big:o2"]
    assert mem["crm_big:p1"] != mem["orgs_big:org1"]
