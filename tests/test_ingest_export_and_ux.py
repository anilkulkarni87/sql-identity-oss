"""Tests for CSV/Parquet ingest, Golden CSV/Parquet export, API uploads, and CLI UX."""

from __future__ import annotations

import io
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.cli import main as cli_main
from idr_core.io_handlers import export_table_to_file, ingest_file_to_duckdb, sanitize_table_name


@pytest.mark.unit
def test_sanitize_table_name_and_extension_validation(tmp_path: Path):
    assert sanitize_table_name("My CRM Export (2026).csv") == "my_crm_export_2026"
    assert sanitize_table_name("123_leads.parquet") == "t_123_leads"

    bad = tmp_path / "notes.txt"
    bad.write_text("hello")
    ad = DuckDBAdapter(":memory:")
    try:
        with pytest.raises(ValueError, match="Unsupported file type"):
            ingest_file_to_duckdb(ad, bad)
    finally:
        ad.close()


@pytest.mark.integration
def test_cli_ingest_bootstrap_run_and_export(tmp_path: Path):
    crm_csv = tmp_path / "crm.csv"
    orders_csv = tmp_path / "orders.csv"
    crm_csv.write_text(
        "id,email,first_name,last_name\n"
        "1,alice@example.com,Alice,Smith\n"
        "2,bob@example.com,Bob,Jones\n"
        "3,dave@example.com,Dave,Brown\n"
    )
    orders_csv.write_text(
        "order_id,email,amount\n"
        "100,alice@example.com,49.99\n"
        "101,charlie@example.com,12.00\n"
        "102,bob@example.com,19.99\n"
    )
    db_path = str(tmp_path / "local.duckdb")

    assert cli_main(["ingest", str(crm_csv), str(orders_csv), "--db", db_path, "--bootstrap", "--run"]) == 0

    out_csv = tmp_path / "golden.csv"
    assert cli_main(["export", "--db", db_path, "--table", "membership", "--out", str(out_csv)]) == 0
    assert out_csv.exists()
    content = out_csv.read_text(encoding="utf-8")
    assert "resolved_id" in content and "crm:1" in content and "orders:100" in content

    out_pq = tmp_path / "clusters.parquet"
    ad = DuckDBAdapter(db_path)
    try:
        res = export_table_to_file(ad, out_pq, table="clusters", fmt="parquet")
        assert res["rows_exported"] >= 4 and out_pq.exists()
    finally:
        ad.close()


@pytest.mark.integration
def test_api_upload_and_golden_export_with_pii_masking(tmp_path: Path, monkeypatch):
    from idr_api.dependencies import get_current_user, get_manager
    from idr_api.main import app

    db_path = str(tmp_path / "api_upload.duckdb")
    monkeypatch.setenv("IDR_DATABASE", db_path)
    monkeypatch.setenv("IDR_PII_ACCESS", "masked")
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "true")

    mgr = get_manager()
    mgr.disconnect_user("uploader")

    user_box = {"user": {"sub": "uploader", "roles": ["viewer"]}}
    app.dependency_overrides[get_current_user] = lambda: user_box["user"]
    client = TestClient(app)

    try:
        # Viewer cannot upload
        r_denied = client.post(
            "/api/ingest/upload",
            files={"file": ("crm.csv", io.BytesIO(b"id,email\n1,alice@example.com\n"), "text/csv")},
        )
        assert r_denied.status_code == 403

        # Admin uploads CSV with zero prior DB connection (auto-initializes DuckDB)
        user_box["user"] = {"sub": "uploader", "roles": ["admin"]}
        r_up = client.post(
            "/api/ingest/upload",
            files={"file": ("customers.csv", io.BytesIO(b"id,email,phone\n1,alice@example.com,5552340001\n"), "text/csv")},
        )
        assert r_up.status_code == 200
        body = r_up.json()
        assert body["table"] == "raw.customers"
        assert body["row_count"] == 1
        assert body["auto_connected_duckdb"] is True
        id_types = {d["identifier_type"] for d in body["detected_identifiers"]}
        assert {"EMAIL", "PHONE"} <= id_types

        # Reject invalid file extension
        r_bad = client.post(
            "/api/ingest/upload",
            files={"file": ("malware.exe", io.BytesIO(b"x"), "application/octet-stream")},
        )
        assert r_bad.status_code == 400

        # Populate golden table and verify export respects PII masking
        ad = mgr.get_adapter_for_user("uploader")
        ad.execute("CREATE SCHEMA IF NOT EXISTS idr_out")
        ad.execute("CREATE OR REPLACE TABLE idr_out.golden_profiles (resolved_id VARCHAR, email VARCHAR)")
        ad.execute("INSERT INTO idr_out.golden_profiles VALUES ('c:1', 'alice@example.com')")

        r_exp_masked = client.get("/api/export/golden?format=csv&table=golden_profiles")
        assert r_exp_masked.status_code == 200
        assert "alice@example.com" not in r_exp_masked.text

        monkeypatch.setenv("IDR_PII_ACCESS", "full")
        r_exp_full = client.get("/api/export/golden?format=csv&table=golden_profiles")
        assert r_exp_full.status_code == 200
        assert "alice@example.com" in r_exp_full.text
    finally:
        app.dependency_overrides.clear()
        mgr.disconnect_user("uploader")


@pytest.mark.unit
def test_cli_help_progressive_disclosure(capsys):
    with pytest.raises(SystemExit) as exc:
        cli_main(["--help"])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    assert "Core Workflow (Start Here):" in out
    assert "Enterprise & Power Tools:" in out
    assert "postgres" in out
