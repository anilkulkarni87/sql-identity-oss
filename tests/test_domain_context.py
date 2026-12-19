"""Domain tests for isolated `idr_context` wrapper: KB, PolicyEnforcer, 4-dialect metrics, MCP, and CLI."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from idr_context import (
    ContextPolicy,
    KnowledgeStore,
    PolicyEnforcer,
    PolicyViolationError,
    bootstrap_policy_from_warehouse,
    compile_golden_metrics_sql,
    load_policy,
    query_golden_metrics,
    render_bootstrapped_policy_yaml,
    render_starter_policy,
    verify_policy,
)
from idr_context.cli import main as context_cli_main
from idr_context.mcp_server import build_context_mcp_server
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.config import config_to_sql
from idr_core.connection_manager import ConnectionManager
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager
from idr_core.segments import create_segment


def _seed_multi_domain_db(db_path: str = ":memory:") -> DuckDBAdapter:
    conn = duckdb.connect(db_path)
    adapter = DuckDBAdapter(conn)
    SchemaManager(adapter).initialize(reset=True)

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute(
        """
        CREATE TABLE raw.retail_customers (
            cid VARCHAR,
            email VARCHAR,
            full_name VARCHAR,
            loyalty_tier VARCHAR,
            marketing_opt_in BOOLEAN,
            days_since_order INT,
            lifetime_value DOUBLE,
            updated_at TIMESTAMP
        )
        """
    )
    rows = []
    # 7 opted-in PLATINUM records (r1+r2 share email with differing days_since_order -> 1 conflict cluster + 5 singletons = 6 clusters)
    for i in range(1, 8):
        em = "vip_conflict@acme.io" if i <= 2 else f"plat{i}@acme.io"
        days = 120 + i  # r1=121, r2=122 creates survivorship conflict on cluster 1
        rows.append((f"r{i}", em, f"Plat User {i}", "PLATINUM", True, days, 500.0 * i, f"2026-01-0{i} 00:00:00"))
    # 6 opted-in SILVER records (all distinct)
    for i in range(8, 14):
        rows.append((f"r{i}", f"silver{i}@acme.io", f"Silver User {i}", "SILVER", True, 30, 100.0, "2026-01-10 00:00:00"))
    # 3 opted-out PLATINUM records (blocked by marketing_opt_in = TRUE)
    for i in range(14, 17):
        rows.append((f"r{i}", f"optout{i}@acme.io", f"OptOut User {i}", "PLATINUM", False, 150, 900.0, "2026-01-11 00:00:00"))
    # 2 opted-in BRONZE records (small cell < k=5)
    for i in range(17, 19):
        rows.append((f"r{i}", f"bronze{i}@acme.io", f"Bronze User {i}", "BRONZE", True, 200, 50.0, "2026-01-12 00:00:00"))

    conn.executemany(
        "INSERT INTO raw.retail_customers VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )

    conn.execute(
        """
        CREATE TABLE raw.patients (
            pid VARCHAR,
            mrn VARCHAR,
            email VARCHAR,
            patient_name VARCHAR,
            risk_tier VARCHAR,
            care_program VARCHAR,
            clinical_note VARCHAR,
            annual_claim_cost DOUBLE,
            updated_at TIMESTAMP
        )
        """
    )
    p_rows = []
    for i in range(1, 7):
        p_rows.append(
            (
                f"p{i}",
                f"MRN-{1000 + i}",
                f"patient{i}@clinic.org",
                f"Patient {i}",
                "HIGH",
                "CARDIO",
                f"Private clinical note {i}",
                12000.0 + i * 100,
                "2026-01-15 00:00:00",
            )
        )
    for i in range(7, 9):
        p_rows.append(
            (
                f"p{i}",
                f"MRN-{1000 + i}",
                f"patient{i}@clinic.org",
                f"Patient {i}",
                "LOW",
                "WELLNESS",
                f"Private clinical note {i}",
                1500.0,
                "2026-01-15 00:00:00",
            )
        )
    conn.executemany(
        "INSERT INTO raw.patients VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        p_rows,
    )

    cfg = {
        "sources": [
            {
                "id": "retail",
                "table": "raw.retail_customers",
                "entity_type": "PRIMARY",
                "entity_kind": "person",
                "entity_key": "cid",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "email", "expr": "email"}],
                "attributes": [
                    {"name": "full_name", "expr": "full_name"},
                    {"name": "loyalty_tier", "expr": "loyalty_tier"},
                    {"name": "marketing_opt_in", "expr": "marketing_opt_in"},
                    {"name": "days_since_order", "expr": "days_since_order"},
                    {"name": "lifetime_value", "expr": "lifetime_value"},
                ],
            },
            {
                "id": "patients",
                "table": "raw.patients",
                "entity_type": "PRIMARY",
                "entity_kind": "patient",
                "entity_key": "pid",
                "watermark_column": "updated_at",
                "identifiers": [
                    {"type": "mrn", "expr": "mrn"},
                    {"type": "email", "expr": "email"},
                ],
                "attributes": [
                    {"name": "patient_name", "expr": "patient_name"},
                    {"name": "risk_tier", "expr": "risk_tier"},
                    {"name": "care_program", "expr": "care_program"},
                    {"name": "clinical_note", "expr": "clinical_note"},
                    {"name": "annual_claim_cost", "expr": "annual_claim_cost"},
                ],
            },
        ],
        "rules": [
            {"id": "r_email", "type": "EXACT", "match_keys": ["email"], "priority": 1, "max_group_size": 100},
            {"id": "r_mrn", "type": "EXACT", "match_keys": ["mrn"], "priority": 2, "max_group_size": 100},
        ],
        "survivorship": [
            {"attribute": "full_name", "strategy": "RECENCY"},
            {"attribute": "loyalty_tier", "strategy": "RECENCY"},
            {"attribute": "marketing_opt_in", "strategy": "RECENCY"},
            {"attribute": "days_since_order", "strategy": "RECENCY"},
            {"attribute": "lifetime_value", "strategy": "AGG_SUM"},
            {"attribute": "patient_name", "strategy": "RECENCY"},
            {"attribute": "risk_tier", "strategy": "RECENCY"},
            {"attribute": "care_program", "strategy": "RECENCY"},
            {"attribute": "clinical_note", "strategy": "RECENCY"},
            {"attribute": "annual_claim_cost", "strategy": "AGG_SUM"},
        ],
        "golden_profile_options": {
            "emit_provenance": True,
            "emit_quality": True,
        },
    }
    for stmt in config_to_sql(cfg, dialect="duckdb"):
        adapter.execute(stmt)

    res = IDRRunner(adapter).run(
        RunConfig(run_mode="FULL", emit_profile_provenance=True, emit_profile_quality=True)
    )
    assert res.status == "SUCCESS"
    return adapter


@pytest.fixture
def multi_domain_duckdb():
    adapter = _seed_multi_domain_db(":memory:")
    ConnectionManager.instance().set_adapter(adapter, {"platform": "duckdb"})
    yield adapter
    ConnectionManager.instance().disconnect()


# --- 1. Unconstrained Knowledge Base Tests ---


@pytest.mark.unit
def test_knowledge_store_ingest_incremental_and_search(tmp_path: Path):
    kb_dir = tmp_path / "team_kb"
    kb_dir.mkdir()
    (kb_dir / "brand_voice.md").write_text(
        "# Brand Voice\n\n## Tone & Messaging\nAvoid fake urgency in win-back campaigns.\n\n"
        "## Escalation\nUse clear preference center links.\n",
        encoding="utf-8",
    )
    (kb_dir / "notes.txt").write_text(
        "Q4 blackout calendar: no promotional emails on Thanksgiving.",
        encoding="utf-8",
    )
    sub = kb_dir / "playbooks"
    sub.mkdir()
    (sub / "cadence.yaml").write_text("max_emails_14d: 2\nchannel: email\n", encoding="utf-8")

    store = KnowledgeStore(kb_dir)
    first = store.ingest()
    assert first["indexed_docs"] == 3
    assert first["total_docs"] == 3
    assert first["total_chunks"] >= 3

    # Re-ingesting unchanged files skips all docs
    second = store.ingest()
    assert second["indexed_docs"] == 0
    assert second["skipped_unchanged"] == 3

    # Modify one file and delete another
    (kb_dir / "notes.txt").write_text(
        "Q4 blackout calendar updated: holiday freeze Dec 24-26.",
        encoding="utf-8",
    )
    (sub / "cadence.yaml").unlink()
    third = store.ingest()
    assert third["indexed_docs"] == 1
    assert third["skipped_unchanged"] == 1
    assert third["removed_docs"] == 1
    assert third["total_docs"] == 2

    # Punctuation, hyphens, colons, and FTS keywords must not raise OperationalError
    hits = store.search("win-back opt-in:email NOT holiday")
    assert len(hits) >= 1
    assert any("Brand Voice > Tone & Messaging" == h["heading"] for h in hits)

    # Path prefix filtering works
    filtered = store.search("holiday", path_prefix="notes")
    assert len(filtered) == 1
    assert filtered[0]["rel_path"] == "notes.txt"

    # Token-overlap fallback works cleanly if FTS5 is disabled
    store._has_fts5 = False
    fallback_hits = store.search("holiday freeze")
    assert len(fallback_hits) == 1
    assert fallback_hits[0]["rel_path"] == "notes.txt"


@pytest.mark.unit
def test_knowledge_store_path_traversal_blocked(tmp_path: Path):
    kb_dir = tmp_path / "kb"
    kb_dir.mkdir()
    (kb_dir / "readme.md").write_text("# Hello\nWorld\n", encoding="utf-8")
    (tmp_path / "secret.txt").write_text("TOP SECRET", encoding="utf-8")

    store = KnowledgeStore(kb_dir)
    store.ingest()
    doc = store.get_document("readme.md")
    assert "World" in doc["content"]

    with pytest.raises(ValueError, match="escapes"):
        store.get_document("../secret.txt")


# --- 2. Policy Verification & Enforcer Guardrails ---


@pytest.mark.unit
def test_verify_policy_valid_and_invalid_cases(multi_domain_duckdb):
    good = ContextPolicy(
        pack_id="mkt_pack",
        entity_kind="person",
        default_lens_id="default",
        allowed_lenses=["default"],
        mandatory_filters=["marketing_opt_in = TRUE"],
        denied_columns=["clinical_note"],
        term_aliases={"vip": "loyalty_tier = 'PLATINUM'"},
    )
    report = verify_policy(multi_domain_duckdb, good)
    assert report["valid"] is True
    assert "full_name" in report["pii_protected_columns"]
    assert "clinical_note" not in report["allowed_columns"]

    bad_pii = ContextPolicy(mandatory_filters=["full_name = 'Alice'"])
    r_pii = verify_policy(multi_domain_duckdb, bad_pii)
    assert r_pii["valid"] is False
    assert any("mandatory_filters" in e for e in r_pii["errors"])

    bad_denied = ContextPolicy(
        denied_columns=["clinical_note"],
        term_aliases={"bad_alias": "clinical_note IS NOT NULL"},
    )
    r_denied = verify_policy(multi_domain_duckdb, bad_denied)
    assert r_denied["valid"] is False
    assert any("term_aliases" in e for e in r_denied["errors"])

    bad_kind = ContextPolicy(entity_kind="spaceship")
    r_kind = verify_policy(multi_domain_duckdb, bad_kind)
    assert r_kind["valid"] is False

    bad_lens = ContextPolicy(default_lens_id="strict", allowed_lenses=["default"])
    r_lens = verify_policy(multi_domain_duckdb, bad_lens)
    assert r_lens["valid"] is False


@pytest.mark.unit
def test_policy_enforcer_precedence_floors_and_two_step_materialization(multi_domain_duckdb):
    policy = ContextPolicy(
        pack_id="marketing_strict",
        entity_kind="person",
        default_lens_id="default",
        allowed_lenses=["default"],
        mandatory_filters=["marketing_opt_in = TRUE"],
        denied_columns=["clinical_note"],
        quality_floors={
            "min_completeness": 0.5,
            "min_confidence": 0.7,
            "exclude_conflicts": True,
        },
        privacy={"min_k_anonymity": 5},
        governance={"require_materialize_confirmation": True, "max_segment_entities": 100},
    )
    enforcer = PolicyEnforcer(policy)

    # 1. Operator-precedence attack (`OR 1 = 1`) must NOT bypass `marketing_opt_in = TRUE`
    composed = enforcer.compose_filter(
        "loyalty_tier = 'PLATINUM' OR 1 = 1",
        allowed_columns={"loyalty_tier", "marketing_opt_in"},
    )
    assert composed == "(marketing_opt_in = TRUE) AND (loyalty_tier = 'PLATINUM' OR 1 = 1)"

    # 2. Monotonic quality floors: caller cannot weaken policy floors
    eff_comp, eff_conf, eff_excl = enforcer.enforce_quality_floors(
        min_completeness=0.1,
        min_confidence=0.2,
        exclude_conflicts=False,
    )
    assert eff_comp == 0.5
    assert eff_conf == 0.7
    assert eff_excl is True

    # 3. Entity kind & lens enforcement
    with pytest.raises(PolicyViolationError):
        enforcer.resolve_entity_kind("patient")
    with pytest.raises(PolicyViolationError):
        enforcer.resolve_lens("rogue_lens")

    # 4. Preview enforces policy on saved segments too
    create_segment(
        multi_domain_duckdb,
        segment_id="unfiltered_vip",
        name="Unfiltered VIP",
        filter_sql="loyalty_tier = 'PLATINUM'",
    )
    preview = enforcer.preview_segment(multi_domain_duckdb, segment_id="unfiltered_vip")
    # 6 PLATINUM opted-in clusters minus 1 conflicted cluster (r1+r2) -> 5; 3 opted-out PLATINUM are excluded
    assert preview["eligible_entities"] == 5
    assert preview["policy_applied"]["quality_floors"]["exclude_conflicts"] is True

    # 5. Two-step confirmation lifecycle
    dry = enforcer.materialize_segment(
        multi_domain_duckdb,
        segment_id="eligible_plat",
        name="Eligible Platinum",
        filter_sql="loyalty_tier = 'PLATINUM'",
        dry_run=True,
    )
    assert dry["status"] == "confirmation_required"
    token = dry["confirmation_token"]
    assert token.startswith("idr_ctx_conf_")

    # Missing or mismatched token fails
    with pytest.raises(PolicyViolationError):
        enforcer.materialize_segment(
            multi_domain_duckdb,
            segment_id="eligible_plat",
            filter_sql="loyalty_tier = 'PLATINUM'",
            dry_run=False,
            confirmation_token=None,
        )
    with pytest.raises(PolicyViolationError):
        enforcer.materialize_segment(
            multi_domain_duckdb,
            segment_id="eligible_plat",
            filter_sql="loyalty_tier = 'SILVER'",
            dry_run=False,
            confirmation_token=token,
        )

    # Valid token commits materialization, replay fails
    committed = enforcer.materialize_segment(
        multi_domain_duckdb,
        segment_id="eligible_plat",
        name="Eligible Platinum",
        filter_sql="loyalty_tier = 'PLATINUM'",
        dry_run=False,
        confirmation_token=token,
    )
    assert committed["status"] == "ok"
    assert committed["materialized"]["target_table"] == "idr_out.segment_eligible_plat"
    assert committed["materialized"]["row_count"] == 5

    with pytest.raises(PolicyViolationError):
        enforcer.materialize_segment(
            multi_domain_duckdb,
            segment_id="eligible_plat",
            filter_sql="loyalty_tier = 'PLATINUM'",
            dry_run=False,
            confirmation_token=token,
        )

    # Entity cap check
    capped_enforcer = PolicyEnforcer(
        ContextPolicy(
            entity_kind="person",
            governance={"require_materialize_confirmation": True, "max_segment_entities": 2},
        )
    )
    with pytest.raises(PolicyViolationError, match="max_segment_entities"):
        capped_enforcer.materialize_segment(
            multi_domain_duckdb,
            segment_id="too_big",
            filter_sql="loyalty_tier = 'SILVER'",
            dry_run=True,
        )


# --- 3. 4-Dialect Governed Cohort Analytics ---


@pytest.mark.unit
def test_query_golden_metrics_and_k_anonymity_suppression(multi_domain_duckdb):
    mkt_policy = ContextPolicy(
        pack_id="mkt",
        entity_kind="person",
        mandatory_filters=["marketing_opt_in = TRUE"],
        privacy={"min_k_anonymity": 5},
    )
    res = query_golden_metrics(
        multi_domain_duckdb,
        policy=mkt_policy,
        dimensions=["loyalty_tier"],
        metrics=["entity_count", "avg_completeness", "conflict_rate", "sum:lifetime_value"],
        order_by="sum:lifetime_value",
    )
    # SILVER (6) and PLATINUM (6 clusters) survive k>=5; BRONZE (2) is suppressed; opt-out (3) filtered out.
    assert res["total_matching_entities"] == 14
    assert res["suppressed_buckets"] == 1
    assert res["suppressed_entities"] == 2
    tiers = [r["loyalty_tier"] for r in res["rows"]]
    assert "BRONZE" not in tiers
    assert set(tiers) == {"SILVER", "PLATINUM"}

    # Ungrouped rollup below k-anonymity is suppressed
    small_rollup = query_golden_metrics(
        multi_domain_duckdb,
        policy=mkt_policy,
        dimensions=[],
        metrics=["entity_count", "avg:lifetime_value"],
        filter_sql="loyalty_tier = 'BRONZE'",
    )
    assert small_rollup["total_matching_entities"] == 2
    assert small_rollup["rows"] == []
    assert small_rollup["suppressed"] is True

    # Denied/PII columns are rejected as dimensions or metrics
    hc_policy = ContextPolicy(entity_kind="patient", denied_columns=["clinical_note"])
    with pytest.raises(PolicyViolationError):
        query_golden_metrics(multi_domain_duckdb, policy=hc_policy, dimensions=["clinical_note"])
    with pytest.raises(PolicyViolationError):
        query_golden_metrics(multi_domain_duckdb, policy=hc_policy, dimensions=["mrn"])
    with pytest.raises(PolicyViolationError):
        query_golden_metrics(
            multi_domain_duckdb,
            policy=hc_policy,
            metrics=["count_distinct:clinical_note"],
        )


@pytest.mark.unit
@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "bigquery", "databricks"])
def test_compile_golden_metrics_sql_4_dialects(dialect: str):
    compiled = compile_golden_metrics_sql(
        dialect=dialect,
        golden_table="idr_out.golden_profiles",
        dimensions=["risk_tier", "_entity_kind"],
        metrics=["entity_count", "avg_completeness", "conflict_rate", "sum:annual_claim_cost"],
        filter_sql="risk_tier = 'HIGH'",
        entity_kind="patient",
        min_completeness=0.75,
        exclude_conflicts=True,
        min_confidence=0.8,
        k_anonymity=5,
        order_by="sum:annual_claim_cost",
        allowed_columns={"risk_tier", "annual_claim_cost"},
        numeric_columns={"annual_claim_cost"},
    )
    grouped_sql = compiled["grouped_sql"]
    summary_sql = compiled["summary_sql"]
    # Single statement per query (no semicolons)
    assert ";" not in grouped_sql
    assert ";" not in summary_sql
    if dialect == "bigquery":
        assert "FLOAT64" in grouped_sql
        assert "SAFE_OFFSET(0)" in grouped_sql
    else:
        assert "DOUBLE" in grouped_sql
        assert "SPLIT_PART(" in grouped_sql


# --- 4. MCP Wrapper & CLI Integration ---


@pytest.mark.unit
def test_context_mcp_server_tools_resources_and_prompts(multi_domain_duckdb, tmp_path: Path):
    ctx_dir = tmp_path / "hc_context"
    ctx_dir.mkdir()
    (ctx_dir / "sop.md").write_text(
        "# Care Outreach\n\nContact high risk cardiology patients empathetically.\n",
        encoding="utf-8",
    )
    (ctx_dir / "policy.yaml").write_text(
        render_starter_policy("healthcare").replace("min_completeness: 0.75", "min_completeness: 0.40"),
        encoding="utf-8",
    )

    _, reg = build_context_mcp_server(
        context_dir=ctx_dir,
        get_adapter_fn=lambda: multi_domain_duckdb,
    )

    # Resources
    pol = json.loads(reg["resource:policy"]())
    assert pol["pack_id"] == "healthcare_default"
    idx = json.loads(reg["resource:knowledge_index"]())
    assert len(idx["documents"]) == 2
    assert any(d["rel_path"] == "sop.md" for d in idx["documents"])
    cat = json.loads(reg["resource:semantic_catalog"]())
    attr_names = {a["name"] for a in cat["attributes"]}
    assert "clinical_note" not in attr_names
    assert "risk_tier" in attr_names

    # Prompts
    prompt_text = reg["prompt:build_governed_audience"]("Cardio high risk outreach")
    assert "healthcare_default" in prompt_text
    assert "preview_governed_segment" in prompt_text

    # Tools: KB + Analytics + 2-step Segment + 360 with denied_column stripped
    kb_res = reg["search_knowledge"]("cardiology empathetic")
    assert kb_res["hit_count"] == 1

    # Lower k_anonymity=5 on healthcare test fixture (6 HIGH CARDIO patients) via explicit policy override test
    metrics_res = reg["query_golden_metrics"](
        dimensions=["care_program", "risk_tier"],
        metrics=["entity_count", "avg:annual_claim_cost"],
    )
    # starter healthcare policy has min_k_anonymity=11 so 6 patients are suppressed without leaking buckets
    assert metrics_res["rows"] == []
    assert metrics_res["suppressed_buckets"] == 2

    # 360 lookup strips denied `clinical_note` and masks PII by default
    e360 = reg["resolve_entity_360"]("patient1@clinic.org", identifier_type="email")
    assert e360["found"] is True
    assert "clinical_note" not in (e360.get("golden_profile") or {})

    # 2-step segment preview & materialize
    dry = reg["materialize_governed_segment"](
        segment_id="hc_high_risk",
        name="High Risk Cardio",
        filter_sql="risk_tier = 'HIGH'",
        dry_run=True,
    )
    assert dry["status"] == "confirmation_required"
    committed = reg["materialize_governed_segment"](
        segment_id="hc_high_risk",
        name="High Risk Cardio",
        filter_sql="risk_tier = 'HIGH'",
        dry_run=False,
        confirmation_token=dry["confirmation_token"],
    )
    assert committed["status"] == "ok"
    assert committed["materialized"]["row_count"] == 6


@pytest.mark.unit
def test_context_cli_smoke(tmp_path: Path, capsys):
    db_path = tmp_path / "cli_test.duckdb"
    adapter = _seed_multi_domain_db(str(db_path))
    adapter.close()
    capsys.readouterr()

    kb_dir = tmp_path / "kb"
    kb_dir.mkdir()
    (kb_dir / "playbook.md").write_text("# Marketing\n\nWin-back loyal customers cleanly.\n", encoding="utf-8")

    assert context_cli_main(["kb", "ingest", str(kb_dir), "--json"]) == 0
    ingest_out = json.loads(capsys.readouterr().out)
    assert ingest_out["indexed_docs"] == 1

    assert context_cli_main(["kb", "search", str(kb_dir), "win-back", "--json"]) == 0
    search_out = json.loads(capsys.readouterr().out)
    assert search_out["hit_count"] == 1

    assert context_cli_main(["kb", "list", str(kb_dir), "--json"]) == 0
    list_out = json.loads(capsys.readouterr().out)
    assert len(list_out["documents"]) == 1

    pol_path = kb_dir / "policy.yaml"
    assert context_cli_main(["policy", "init", str(pol_path), "--domain", "marketing"]) == 0
    capsys.readouterr()

    loaded = load_policy(pol_path)
    assert loaded.entity_kind == "person"

    assert (
        context_cli_main(
            [
                "policy",
                "verify",
                "--policy",
                str(pol_path),
                "-p",
                "duckdb",
                "--db",
                str(db_path),
                "--json",
            ]
        )
        == 0
    )
    ver_out = json.loads(capsys.readouterr().out)
    assert ver_out["valid"] is True

    # Adjust k_anonymity=5 and min_completeness=0.40 (since cross-domain golden table has 5/10 attrs per entity_kind)
    pol_text = pol_path.read_text(encoding="utf-8")
    pol_text = pol_text.replace("min_k_anonymity: 10", "min_k_anonymity: 5").replace(
        "min_completeness: 0.70", "min_completeness: 0.40"
    )
    pol_path.write_text(pol_text, encoding="utf-8")
    assert (
        context_cli_main(
            [
                "metrics",
                "query",
                "--policy",
                str(pol_path),
                "--dims",
                "loyalty_tier",
                "--metrics",
                "entity_count,avg_completeness",
                "-p",
                "duckdb",
                "--db",
                str(db_path),
                "--json",
            ]
        )
        == 0
    )
    met_out = json.loads(capsys.readouterr().out)
    assert met_out["status"] == "ok"
    # SILVER (6) and PLATINUM (5 non-conflicted) pass exclude_conflicts + k>=5; BRONZE (2) is suppressed
    assert {r["loyalty_tier"] for r in met_out["rows"]} == {"SILVER", "PLATINUM"}


@pytest.mark.unit
def test_policy_bootstrap_from_warehouse_and_cli(multi_domain_duckdb, tmp_path: Path, capsys):
    # Multi-kind warehouse leaves entity_kind unset unless explicitly provided
    multi_boot = bootstrap_policy_from_warehouse(multi_domain_duckdb, pack_id="multi_pack", min_k_anonymity=7)
    pol = multi_boot["policy"]
    assert pol.entity_kind is None
    assert pol.privacy.min_k_anonymity == 7
    assert "marketing_opt_in" in multi_boot["boolean_columns"]
    assert "full_name" in multi_boot["pii_protected_columns"]
    assert "full_name" not in multi_boot["allowed_columns"]
    assert all("full_name" not in q and "patient_name" not in q for q in pol.verified_questions)

    yaml_text = render_bootstrapped_policy_yaml(multi_boot)
    assert "Auto-shielded PII columns" in yaml_text
    assert "Boolean candidates for mandatory_filters" in yaml_text
    out_file = tmp_path / "bootstrapped.yaml"
    out_file.write_text(yaml_text, encoding="utf-8")
    reloaded = load_policy(out_file)
    assert verify_policy(multi_domain_duckdb, reloaded)["valid"] is True

    # Explicit entity_kind pin + CLI roundtrip on a fresh DuckDB file
    db_path = tmp_path / "boot_cli.duckdb"
    file_adapter = _seed_multi_domain_db(str(db_path))
    file_adapter.close()
    capsys.readouterr()

    cli_pol = tmp_path / "cli_policy.yaml"
    assert (
        context_cli_main(
            [
                "policy",
                "bootstrap",
                str(cli_pol),
                "--pack-id",
                "hc_boot",
                "--domain",
                "healthcare",
                "--entity-kind",
                "patient",
                "--min-k",
                "11",
                "-p",
                "duckdb",
                "--db",
                str(db_path),
                "--json",
            ]
        )
        == 0
    )
    boot_out = json.loads(capsys.readouterr().out)
    assert boot_out["status"] == "ok"
    assert boot_out["validation"]["valid"] is True
    assert load_policy(cli_pol).entity_kind == "patient"
    assert load_policy(cli_pol).privacy.min_k_anonymity == 11

    # Refuses overwrite without --force
    assert (
        context_cli_main(
            [
                "policy",
                "bootstrap",
                str(cli_pol),
                "-p",
                "duckdb",
                "--db",
                str(db_path),
            ]
        )
        == 1
    )
    capsys.readouterr()

    # Overwrites cleanly with --force
    assert (
        context_cli_main(
            [
                "policy",
                "bootstrap",
                str(cli_pol),
                "--force",
                "-p",
                "duckdb",
                "--db",
                str(db_path),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["status"] == "ok"


@pytest.mark.unit
def test_kb_ensure_ingested_syncs_additions_edits_and_deletions(tmp_path: Path):
    kb_dir = tmp_path / "kb"
    kb_dir.mkdir()
    doc_a = kb_dir / "doc_a.md"
    doc_b = kb_dir / "doc_b.md"
    doc_a.write_text("# Alpha\nOriginal alphauniqterm guidance.\n", encoding="utf-8")

    store = KnowledgeStore(kb_dir)
    store.ensure_ingested()
    assert [h["rel_path"] for h in store.search("alphauniqterm")] == ["doc_a.md"]

    # Edit existing file and add a new file
    doc_a.write_text("# Alpha\nUpdated revisedalphaterm guidance.\n", encoding="utf-8")
    doc_b.write_text("# Beta\nBrand new betauniqterm policy.\n", encoding="utf-8")
    store.ensure_ingested()
    assert store.search("alphauniqterm") == []
    assert [h["rel_path"] for h in store.search("revisedalphaterm")] == ["doc_a.md"]
    assert [h["rel_path"] for h in store.search("betauniqterm")] == ["doc_b.md"]

    # Delete existing file
    doc_a.unlink()
    store.ensure_ingested()
    assert store.search("revisedalphaterm") == []
    assert [d["rel_path"] for d in store.list_documents()] == ["doc_b.md"]
