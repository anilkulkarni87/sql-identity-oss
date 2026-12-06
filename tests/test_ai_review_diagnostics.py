"""Role-aware, fanout-grounded Dry Run AI Review diagnostics tests."""

from __future__ import annotations

import json

import pytest

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.ai_config import draft_hash
from idr_core.ai_review import AIReviewService
from idr_core.llm import LLMConfig


@pytest.fixture
def retail_db():
    adapter = DuckDBAdapter(":memory:")
    adapter.execute("CREATE SCHEMA raw")
    adapter.execute(
        """
        CREATE TABLE raw.customers AS
        SELECT * FROM (VALUES
            ('C1', 'alice.secret@acme.org', '5551110001'),
            ('C2', 'bob.private@acme.org',  '5551110002')
        ) t(customer_id, email, phone)
        """
    )
    adapter.execute(
        """
        CREATE TABLE raw.instore_accounts AS
        SELECT * FROM (VALUES
            ('A1', 'C1', 'alice.secret@acme.org', '5551110001'),
            ('A2', 'C2', 'bob.private@acme.org',  '5551110002')
        ) t(account_id, customer_id, email, phone)
        """
    )
    adapter.execute(
        """
        CREATE TABLE raw.orders_online AS
        SELECT
            'ORD_' || i AS order_id,
            'C1' AS customer_id
        FROM range(130) t(i)
        """
    )
    adapter.execute(
        """
        CREATE TABLE raw.loyalty_members AS
        SELECT * FROM (VALUES
            ('L1', 'LOY_100', 'unmatched1@example.org'),
            ('L2', 'LOY_200', 'unmatched2@example.org')
        ) t(member_id, loyalty_id, email)
        """
    )
    yield adapter
    adapter.close()


def _retail_config(orders_entity_type: str = "EVENT") -> dict:
    return {
        "sources": [
            {
                "id": "customers",
                "table": "raw.customers",
                "entity_type": "PERSON",
                "entity_key": "customer_id",
                "identifiers": [
                    {"type": "customer_id", "expr": "customer_id"},
                    {"type": "email", "expr": "email"},
                    {"type": "phone", "expr": "phone"},
                ],
            },
            {
                "id": "instore_accounts",
                "table": "raw.instore_accounts",
                "entity_type": "PERSON",
                "entity_key": "account_id",
                "identifiers": [
                    {"type": "customer_id", "expr": "customer_id"},
                    {"type": "email", "expr": "email"},
                    {"type": "phone", "expr": "phone"},
                ],
            },
            {
                "id": "orders_online",
                "table": "raw.orders_online",
                "entity_type": orders_entity_type,
                "entity_key": "order_id",
                "identifiers": [
                    {"type": "customer_id", "expr": "customer_id"},
                ],
            },
            {
                "id": "loyalty_members",
                "table": "raw.loyalty_members",
                "entity_type": "PERSON",
                "entity_key": "member_id",
                "identifiers": [
                    {"type": "loyalty_id", "expr": "loyalty_id"},
                ],
            },
        ],
        "rules": [
            {
                "id": "exact_customer_id",
                "match_keys": ["customer_id"],
                "canonicalize": "EXACT",
                "priority": 1,
                "max_group_size": 10000,
            },
            {
                "id": "exact_email",
                "match_keys": ["email"],
                "canonicalize": "EMAIL_STANDARD",
                "priority": 2,
                "max_group_size": 10000,
            },
            {
                "id": "exact_loyalty_id",
                "match_keys": ["loyalty_id"],
                "canonicalize": "EXACT",
                "priority": 3,
                "max_group_size": 10000,
            },
        ],
    }


def test_event_child_sources_prevent_false_high_risk_and_rule_removal(retail_db):
    cfg = _retail_config(orders_entity_type="EVENT")
    review = AIReviewService(retail_db).preview(cfg, {"strict": True})["review"]

    assert review["status"] != "high_risk"
    assert review["telemetry"]["large_clusters"] == 0
    assert review["telemetry"]["event_heavy_large_clusters"] == 1
    assert review["telemetry"]["max_cluster_size"] > 100
    assert review["telemetry"]["max_subject_cluster_size"] <= 2

    remove_targets = {
        f["patch"]["target"]
        for f in review["findings"]
        if f.get("patch") and f["patch"]["action"] == "remove_rule"
    }
    assert "exact_customer_id" not in remove_targets
    assert "exact_email" not in remove_targets

    event_info = next(
        f
        for f in review["findings"]
        if f["severity"] == "info" and "child/event volume" in f["title"]
    )
    assert event_info["patch"] is None


def test_untagged_retail_schema_does_not_blame_low_fanout_email_and_suggests_cap_not_remove(
    retail_db,
):
    cfg = _retail_config(orders_entity_type="PERSON")
    review = AIReviewService(retail_db).preview(cfg, {"strict": True})["review"]

    assert review["status"] == "high_risk"
    assert review["telemetry"]["large_clusters"] == 1

    patches_by_target = {
        f["patch"]["target"]: f["patch"] for f in review["findings"] if f.get("patch")
    }
    assert "exact_email" not in patches_by_target
    assert not any(
        "email" in (f.get("title") or "").lower()
        for f in review["findings"]
        if f["severity"] == "high"
    )

    assert patches_by_target["exact_customer_id"]["action"] == "set_group_limit"
    cust_finding = next(
        f
        for f in review["findings"]
        if f.get("patch") and f["patch"]["target"] == "exact_customer_id"
    )
    assert "EVENT" in cust_finding["detail"]
    assert "EVENT" in cust_finding["recommendation"]


def test_zero_edge_root_cause_distinguishes_single_source_and_non_overlapping(retail_db):
    cfg = _retail_config(orders_entity_type="EVENT")
    cfg["sources"][3]["identifiers"].append({"type": "email", "expr": "email"})
    # Make loyalty_id appear on 2 sources with non-overlapping values
    retail_db.execute("ALTER TABLE raw.customers ADD COLUMN loyalty_id VARCHAR")
    retail_db.execute("UPDATE raw.customers SET loyalty_id = 'CUST_LOY_' || customer_id")
    cfg["sources"][0]["identifiers"].append({"type": "loyalty_id", "expr": "loyalty_id"})

    review_overlap = AIReviewService(retail_db).preview(cfg, {"strict": True})["review"]
    loy_overlap = next(f for f in review_overlap["findings"] if "exact_loyalty_id" in f["title"])
    assert "no overlapping values across 2 sources" in loy_overlap["title"]
    assert "canonicalization" in loy_overlap["recommendation"]

    # Now revert loyalty_id to 1 source only -> single-source diagnosis
    cfg_single = _retail_config(orders_entity_type="EVENT")
    review_single = AIReviewService(retail_db).preview(cfg_single, {"strict": True})["review"]
    loy_single = next(f for f in review_single["findings"] if "exact_loyalty_id" in f["title"])
    assert "only mapped on 1 source (loyalty_members)" in loy_single["title"]
    assert "loyalty_members" in loy_single["detail"]


def test_unruled_cross_source_identifiers_and_high_singleton_sources(retail_db):
    retail_db.execute(
        """
        CREATE TABLE raw.isolated_crm AS
        SELECT 'ISO_' || i AS iso_id, 'iso_' || i || '@nomatch.org' AS email
        FROM range(15) t(i)
        """
    )
    cfg = _retail_config(orders_entity_type="EVENT")
    cfg["sources"].append(
        {
            "id": "isolated_crm",
            "table": "raw.isolated_crm",
            "entity_type": "PERSON",
            "entity_key": "iso_id",
            "identifiers": [{"type": "email", "expr": "email"}],
        }
    )

    review = AIReviewService(retail_db).preview(cfg, {"strict": True})["review"]
    unruled = review["telemetry"]["unruled_cross_source_identifiers"]
    assert any(u["identifier_type"] == "phone" and u["source_count"] == 2 for u in unruled)

    unruled_finding = next(
        f for f in review["findings"] if "no active matching rule" in f["title"]
    )
    assert unruled_finding["severity"] == "info"
    assert unruled_finding["patch"] is None
    assert "phone" in unruled_finding["detail"]

    singleton_finding = next(
        f for f in review["findings"] if "unlinked records" in f["title"]
    )
    assert singleton_finding["severity"] == "info"
    assert singleton_finding["patch"] is None
    assert "isolated_crm" in singleton_finding["detail"]
    assert all(
        (f.get("patch") or {}).get("action") != "remove_source" for f in review["findings"]
    )


def test_explain_llm_preserves_within_severity_order_sets_ai_summary_and_zero_pii(retail_db):
    cfg = _retail_config(orders_entity_type="EVENT")
    service = AIReviewService(retail_db)
    preview = service.preview(cfg, {"strict": True})
    baseline_report = preview["review"]
    info_ids = [f["id"] for f in baseline_report["findings"] if f["severity"] == "info"]
    assert len(info_ids) >= 2
    reversed_ids = list(reversed([f["id"] for f in baseline_report["findings"]]))

    sent_payloads = []

    class StubClient:
        config = LLMConfig(provider="openai", api_key="test-key", model="gpt-4o-mini")

        def chat_structured(self, messages, schema, name):
            sent_payloads.append(json.loads(messages[1]["content"]))
            return {
                "recommendation_ids": reversed_ids,
                "analysis_note": "Child event volume drives the largest cluster; phone is mapped across 2 sources without an active rule.",
            }

    explained = service.explain(
        preview["run_id"], draft_hash(cfg), "default", StubClient(), cfg
    )
    assert len(sent_payloads) == 1
    wire = json.dumps(sent_payloads[0])
    for secret in ("alice.secret", "bob.private", "5551110001", "ORD_0", "LOY_100"):
        assert secret not in wire

    assert explained["ai_summary"].startswith("Child event volume")
    assert explained["headline"].split("Next step:")[0] == baseline_report["headline"].split("Next step:")[0]
    assert explained["headline"].endswith("Next step: " + explained["findings"][0]["recommendation"])
    assert explained["telemetry"] == baseline_report["telemetry"]

    explained_info_ids = [f["id"] for f in explained["findings"] if f["severity"] == "info"]
    assert explained_info_ids == list(reversed(info_ids))
