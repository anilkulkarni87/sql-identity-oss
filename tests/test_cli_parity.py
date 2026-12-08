"""Domain tests for UI-parity CLI commands, JSON output contracts, and agent capabilities."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from idr_core.cli import main

pytestmark = [pytest.mark.duckdb, pytest.mark.integration]


@pytest.fixture
def cli_db_path(tmp_path: Path) -> Path:
    """Create and seed a file-backed DuckDB database for end-to-end CLI commands."""
    from idr_core.adapters.duckdb import DuckDBAdapter
    from idr_core.config import apply_config_to_warehouse
    from idr_core.schema_manager import SchemaManager

    db_file = tmp_path / "cli_parity.duckdb"
    adapter = DuckDBAdapter(str(db_file))
    try:
        SchemaManager(adapter).initialize(reset=True, seed_default_exclusions=False)
        adapter.execute(
            """
            CREATE TABLE raw_crm (
                customer_id VARCHAR,
                email VARCHAR,
                phone VARCHAR,
                first_name VARCHAR,
                last_name VARCHAR,
                updated_at TIMESTAMP
            )
            """
        )
        adapter.execute(
            """
            INSERT INTO raw_crm (customer_id, email, phone, first_name, last_name, updated_at)
            VALUES
                ('C1', 'alice@acme.io', '5550101111', 'Alice', 'Chen', TIMESTAMP '2026-01-01 10:00:00'),
                ('C2', 'alice@acme.io', '5550102222', 'Alicia', 'Chen', TIMESTAMP '2026-01-02 12:00:00'),
                ('C3', 'bob@acme.io', '5550103333', 'Bob', 'Patel', TIMESTAMP '2026-01-03 09:00:00')
            """
        )
        adapter.execute(
            """
            CREATE TABLE raw_orders (
                order_id VARCHAR,
                buyer_email VARCHAR,
                ordered_at TIMESTAMP
            )
            """
        )
        adapter.execute(
            """
            INSERT INTO raw_orders (order_id, buyer_email, ordered_at)
            VALUES
                ('O100', 'alice@acme.io', TIMESTAMP '2026-01-04 15:30:00'),
                ('O101', 'bob@acme.io', TIMESTAMP '2026-01-05 11:15:00')
            """
        )
        cfg = {
            "sources": [
                {
                    "id": "crm",
                    "table": "raw_crm",
                    "entity_key": "customer_id",
                    "entity_type": "PRIMARY",
                    "watermark_column": "updated_at",
                    "identifiers": [
                        {"type": "EMAIL", "expr": "email"},
                        {"type": "PHONE", "expr": "phone"},
                    ],
                    "attributes": [
                        {"name": "first_name", "expr": "first_name"},
                        {"name": "last_name", "expr": "last_name"},
                        {"name": "updated_at", "expr": "updated_at"},
                    ],
                },
                {
                    "id": "orders",
                    "table": "raw_orders",
                    "entity_key": "order_id",
                    "entity_type": "EVENT",
                    "watermark_column": "ordered_at",
                    "identifiers": [{"type": "EMAIL", "expr": "buyer_email"}],
                    "attributes": [],
                },
            ],
            "rules": [
                {"id": "r_email", "type": "EMAIL", "canonicalize": "EMAIL_STANDARD", "max_group_size": 1000},
                {"id": "r_phone", "type": "PHONE", "canonicalize": "PHONE_DIGITS", "max_group_size": 500},
            ],
            "survivorship": [
                {"attribute": "first_name", "strategy": "RECENCY", "recency_field": "updated_at"},
                {"attribute": "last_name", "strategy": "RECENCY", "recency_field": "updated_at"},
            ],
            "activation_delta": {"enabled": True, "seed_initial_full": True},
        }
        apply_config_to_warehouse(adapter, cfg)
    finally:
        adapter.close()
    return db_file


def test_capabilities_manifest_json(capsys):
    rc = main(["capabilities", "--json"])
    assert rc == 0
    data = json.loads(capsys.readouterr().out)
    assert "version" in data
    assert isinstance(data.get("agent_workflows"), list) and data["agent_workflows"]
    commands = data["commands"]
    for name in (
        "discover",
        "clusters",
        "profiles",
        "overrides",
        "exclusions",
        "runs",
        "lenses",
        "config",
        "run",
    ):
        assert name in commands, f"Missing '{name}' in capabilities manifest"


def test_discover_tables_and_columns(cli_db_path: Path, capsys):
    rc = main(["discover", "tables", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert "main.raw_crm" in payload["tables"]
    assert all(not t.startswith("idr_meta.") for t in payload["tables"])

    rc = main(
        [
            "discover",
            "tables",
            "-p",
            "duckdb",
            "--db",
            str(cli_db_path),
            "--include-system",
            "--json",
        ]
    )
    assert rc == 0
    all_tables = json.loads(capsys.readouterr().out)["tables"]
    assert "idr_meta.source_table" in all_tables

    rc = main(["discover", "columns", "raw_crm", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    cols_payload = json.loads(capsys.readouterr().out)
    col_names = {c["name"] for c in cols_payload["columns"]}
    assert {"customer_id", "email", "first_name"}.issubset(col_names)


def test_config_export_json_and_yaml_file(cli_db_path: Path, tmp_path: Path, capsys):
    rc = main(["config", "export", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    exported = json.loads(capsys.readouterr().out)
    assert len(exported["sources"]) == 2
    assert len(exported["rules"]) == 2

    out_yaml = tmp_path / "exported_cfg.yaml"
    rc = main(["config", "export", "-p", "duckdb", "--db", str(cli_db_path), "-o", str(out_yaml)])
    assert rc == 0
    capsys.readouterr()
    loaded = yaml.safe_load(out_yaml.read_text(encoding="utf-8"))
    assert len(loaded["sources"]) == 2
    assert {mk for r in loaded["rules"] for mk in r["match_keys"]} == {"EMAIL", "PHONE"}


def test_run_clusters_profiles_and_runs_parity(cli_db_path: Path, capsys):
    rc = main(
        [
            "run",
            "-p",
            "duckdb",
            "--db",
            str(cli_db_path),
            "--mode",
            "FULL",
            "--activation-delta",
            "--emit-profile-provenance",
            "--emit-profile-quality",
            "--json",
        ]
    )
    assert rc == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["status"] == "SUCCESS"
    assert run_out["clusters_impacted"] >= 2
    run_id = run_out["run_id"]

    # clusters list
    rc = main(["clusters", "list", "-p", "duckdb", "--db", str(cli_db_path), "--min-size", "2", "--json"])
    assert rc == 0
    clusters = json.loads(capsys.readouterr().out)["clusters"]
    assert len(clusters) >= 2
    alice_rid = clusters[0]["resolved_id"]

    # clusters search
    rc = main(["clusters", "search", "alice@acme.io", "--type", "EMAIL", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    matches = json.loads(capsys.readouterr().out)["matches"]
    assert any("alice@acme.io" in (m.get("identifier_value_norm") or "") for m in matches)

    # clusters get
    rc = main(["clusters", "get", alice_rid, "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    detail = json.loads(capsys.readouterr().out)
    assert detail["cluster"]["resolved_id"] == alice_rid
    assert len(detail["entities"]) >= 2
    assert len(detail["edges"]) >= 1
    assert detail["golden_profile"] is not None
    assert len(detail["golden_profile_provenance"]) >= 2
    assert detail["golden_profile_quality"] is not None

    # profiles get & quality
    rc = main(["profiles", "get", alice_rid, "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    prof = json.loads(capsys.readouterr().out)
    assert prof["profile"]["last_name"] == "Chen"
    assert prof["quality"]["conflicting_attributes"] >= 1

    rc = main(["profiles", "quality", "--conflicts-only", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    qual = json.loads(capsys.readouterr().out)
    assert qual["available"] is True
    assert any(p["resolved_id"] == alice_rid for p in qual["profiles"])

    # runs list, get, delta
    rc = main(["runs", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    runs_list = json.loads(capsys.readouterr().out)["runs"]
    assert any(r["run_id"] == run_id for r in runs_list)

    rc = main(["runs", "get", run_id, "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    run_detail = json.loads(capsys.readouterr().out)
    assert run_detail["run"]["run_id"] == run_id
    assert len(run_detail["stages"]) >= 1

    rc = main(["runs", "delta", "--run-id", run_id, "-p", "duckdb", "--db", str(cli_db_path), "--json"])
    assert rc == 0
    delta = json.loads(capsys.readouterr().out)
    assert delta["run_id"] == run_id
    assert len(delta["rows"]) >= 2


def test_overrides_and_exclusions_crud(cli_db_path: Path, capsys):
    # Invalid FORCE_LINK without --entity-b
    rc = main(
        [
            "overrides",
            "add",
            "--type",
            "FORCE_LINK",
            "--entity-a",
            "crm:C1",
            "-p",
            "duckdb",
            "--db",
            str(cli_db_path),
        ]
    )
    assert rc == 1
    capsys.readouterr()

    # Valid DO_NOT_LINK + ISOLATE
    assert (
        main(
            [
                "overrides",
                "add",
                "--type",
                "DO_NOT_LINK",
                "--entity-a",
                "crm:C1",
                "--entity-b",
                "crm:C2",
                "--reason",
                "Different twins",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "overrides",
                "add",
                "--type",
                "ISOLATE",
                "--entity-a",
                "crm:C3",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    iso_res = json.loads(capsys.readouterr().out)
    assert iso_res["entity_key_b"] == "__ISOLATE__"

    assert main(["overrides", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    ov_list = json.loads(capsys.readouterr().out)["overrides"]
    assert len(ov_list) == 2

    assert (
        main(
            [
                "overrides",
                "remove",
                "--type",
                "ISOLATE",
                "--entity-a",
                "crm:C3",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert main(["overrides", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["overrides"]) == 1

    # Exclusions EXACT & LIKE
    assert (
        main(
            [
                "exclusions",
                "add",
                "--type",
                "email",
                "--pattern",
                "noreply@acme.io",
                "--match-type",
                "EXACT",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "exclusions",
                "add",
                "--type",
                "EMAIL",
                "--pattern",
                "%@bot.local",
                "--match-type",
                "LIKE",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert main(["exclusions", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    ex_list = json.loads(capsys.readouterr().out)["exclusions"]
    assert {e["match_type"] for e in ex_list} == {"EXACT", "LIKE"}

    assert (
        main(
            [
                "exclusions",
                "remove",
                "--type",
                "EMAIL",
                "--pattern",
                "noreply@acme.io",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert main(["exclusions", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)["exclusions"]) == 1


def test_lenses_create_list_diff_delete(cli_db_path: Path, capsys):
    # Reject reserved 'default' lens ID
    assert (
        main(
            [
                "lenses",
                "create",
                "default",
                "--include",
                "EMAIL",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
            ]
        )
        == 1
    )
    capsys.readouterr()

    assert (
        main(
            [
                "lenses",
                "create",
                "email_only",
                "--include",
                "email",
                "--sources",
                "crm,orders",
                "--max-group-size",
                "250",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    created = json.loads(capsys.readouterr().out)
    assert created["lens_id"] == "email_only"
    assert created["include_types"] == ["EMAIL"]

    assert main(["lenses", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)["lenses"]
    assert [lens["id"] for lens in listed] == ["email_only"]

    assert main(["run", "-p", "duckdb", "--db", str(cli_db_path), "--lens", "email_only", "--json"]) == 0
    capsys.readouterr()

    assert (
        main(
            [
                "lenses",
                "diff",
                "default",
                "email_only",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    diff = json.loads(capsys.readouterr().out)
    assert diff["lens_a"] == "default"
    assert diff["lens_b"] == "email_only"

    assert (
        main(
            [
                "lenses",
                "delete",
                "email_only",
                "-p",
                "duckdb",
                "--db",
                str(cli_db_path),
                "--json",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert main(["lenses", "list", "-p", "duckdb", "--db", str(cli_db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["lenses"] == []


def test_cli_monkeypatch_get_adapter_compat(monkeypatch, capsys):
    fake_adapter = MagicMock()
    fake_adapter.list_tables.return_value = ["analytics.users", "idr_meta.rule"]
    monkeypatch.setattr("idr_core.cli.get_adapter", lambda _args: fake_adapter)

    rc = main(["discover", "tables", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["tables"] == ["analytics.users"]
    fake_adapter.close.assert_called_once()
