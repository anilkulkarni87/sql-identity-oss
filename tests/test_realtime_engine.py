"""Tests for opt-in scalable real-time engine, parity helpers, SQLite store, and sync."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.canonicalizers import (
    SENTINEL_VALUES,
    build_canonicalize_expr,
    canonicalize_value_py,
)
from idr_core.composite_rules import build_composite_token_py
from idr_core.config import apply_config_to_warehouse, validate_config
from idr_core.privacy import PrivacyManager
from idr_core.realtime import (
    RealtimeConfig,
    RealtimeIdentityEngine,
    WarehouseSyncer,
    resolve_realtime_config,
    run_realtime_benchmark,
)
from idr_core.realtime.sqlite_store import SQLiteServingStore
from idr_core.realtime.sync import maybe_sync_realtime_after_run
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager


def _seed_parity_warehouse(db_path: str = ":memory:") -> DuckDBAdapter:
    adapter = DuckDBAdapter(db_path)
    adapter.execute("CREATE SCHEMA IF NOT EXISTS raw")
    adapter.execute(
        """
        CREATE TABLE raw.people (
            id VARCHAR, email VARCHAR, phone VARCHAR,
            first_name VARCHAR, last_name VARCHAR, dob VARCHAR,
            loyalty_id VARCHAR, issuer VARCHAR,
            deleted BOOLEAN, updated_at TIMESTAMP
        )
        """
    )
    adapter.execute(
        """
        CREATE TABLE raw.orgs (
            id VARCHAR, email VARCHAR, updated_at TIMESTAMP
        )
        """
    )
    adapter.execute(
        """
        INSERT INTO raw.people VALUES
            ('c1', 'alice@example.com', '5552340001', 'Alice', 'Smith', '1990-01-01', 'L-100', 'US', FALSE, TIMESTAMP '2026-01-01 00:00:00'),
            ('c2', 'alice@example.com', NULL,         NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-01 00:00:00'),
            ('c3', 'alice@example.com', NULL,         NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-01 00:00:00'),
            ('p1', 'bob@example.com',   '5552340002', 'Bob',   'Jones', '1985-05-05', 'L-100', 'CA', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
            ('z9', 'blocked@example.com', NULL,       NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
            ('iso1', 'iso@example.com', NULL,         NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
            ('f1', 'force_a@example.com', NULL,       NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
            ('sup1', 'super@shared.com', NULL,        NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-02 00:00:00'),
            ('sup2', 'super@shared.com', NULL,        NULL,    NULL,    NULL,         NULL,    'US', FALSE, TIMESTAMP '2026-01-02 00:00:00')
        """
    )
    adapter.execute(
        """
        INSERT INTO raw.orgs VALUES
            ('o1', 'alice@example.com', TIMESTAMP '2026-01-01 00:00:00')
        """
    )
    cfg = {
        "sources": [
            {
                "id": "ppl",
                "table": "raw.people",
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
                    {"type": "LOYALTY", "expr": "loyalty_id", "issuer_expr": "issuer"},
                ],
                "attributes": [{"name": "email", "expr": "email"}],
            },
            {
                "id": "org",
                "table": "raw.orgs",
                "entity_key": "id",
                "entity_kind": "organization",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [],
            },
        ],
        "rules": [
            {"id": "r_email", "type": "EXACT", "match_keys": ["EMAIL"], "priority": 1, "canonicalize": "EMAIL_STRIP_PLUS", "confidence_weight": 0.9},
            {"id": "r_phone", "type": "EXACT", "match_keys": ["PHONE"], "priority": 2, "canonicalize": "PHONE_US_10", "confidence_weight": 0.85},
            {"id": "r_loyalty", "type": "EXACT", "match_keys": ["LOYALTY"], "priority": 3, "canonicalize": "UPPERCASE", "confidence_weight": 0.8},
            {
                "id": "name_dob",
                "type": "COMPOSITE_EXACT",
                "match_keys": ["FIRST_NAME", "LAST_NAME", "DOB"],
                "priority": 4,
                "canonicalize": "LOWERCASE",
                "confidence_weight": 0.95,
            },
        ],
        "exclusions": [
            {"type": "EMAIL", "value": "noreply", "match": "LIKE", "reason": "poison"},
            {"type": "EMAIL", "value": "bot-[0-9]+@test\\.com", "match": "REGEX", "reason": "bot"},
            {"type": "EMAIL", "value": "exactban@example.com", "match": "EXACT", "reason": "banned"},
        ],
        "overrides": [
            {"override_id": "ov_dnl", "override_type": "DO_NOT_LINK", "entity_key_a": "ppl:rt_dnl", "entity_key_b": "ppl:z9", "reason": "test"},
            {"override_id": "ov_iso", "override_type": "ISOLATE", "entity_key_a": "ppl:iso1", "reason": "isolate"},
            {"override_id": "ov_force", "override_type": "FORCE_LINK", "entity_key_a": "ppl:rt_force", "entity_key_b": "ppl:f1", "reason": "force"},
        ],
        "survivorship": [{"attribute": "email", "strategy": "RECENCY", "recency_field": "updated_at"}],
        "use_default_exclusions": False,
    }
    SchemaManager(adapter).initialize(reset=True)
    apply_config_to_warehouse(adapter, cfg)
    IDRRunner(adapter).run(RunConfig(run_mode="FULL"))
    return adapter


@pytest.mark.unit
def test_opt_in_disabled_by_default(monkeypatch):
    monkeypatch.delenv("IDR_REALTIME_ENABLED", raising=False)
    adapter = _seed_parity_warehouse()
    try:
        cfg = resolve_realtime_config(adapter)
        assert cfg.enabled is False
        assert maybe_sync_realtime_after_run(adapter, "run_dummy") is None
        assert not adapter.table_exists("idr_out.realtime_provisional_events")
    finally:
        adapter.close()


@pytest.mark.unit
def test_canonicalize_value_py_matches_duckdb_sql():
    adapter = DuckDBAdapter(":memory:")
    try:
        cases = [
            ("NONE", "  Alice@Example.com  "),
            ("LOWERCASE", "  Alice@Example.com  "),
            ("UPPERCASE", "  ab-123  "),
            ("EMAIL_STANDARD", "  Alice+tag@Example.COM "),
            ("EMAIL_STRIP_PLUS", "  Alice+promo@Example.COM "),
            ("PHONE_DIGITS", "+1 (555) 123-4567"),
            ("PHONE_DIGITS", "12345"),
            ("PHONE_US_10", "+1 (555) 123-4567"),
            ("PHONE_US_10", "555-123-4567"),
            ("PHONE_US_10", "123-45"),
            ("ALPHANUMERIC_UPPER", "ab-12 3/cd"),
        ]
        for spec, raw in cases:
            esc = raw.replace("'", "''")
            sql_expr = build_canonicalize_expr(f"TRIM(CAST('{esc}' AS VARCHAR))", spec, "duckdb")
            sql_val = adapter.query_one(f"SELECT {sql_expr}")
            py_val = canonicalize_value_py(raw, spec)
            assert py_val == sql_val, f"Mismatch for {spec}({raw!r}): py={py_val!r} sql={sql_val!r}"

        for sentinel in SENTINEL_VALUES:
            assert canonicalize_value_py(sentinel, "LOWERCASE") is None
        assert canonicalize_value_py("REDACTED", "EMAIL_STANDARD") is None
        assert canonicalize_value_py("L-100", "UPPERCASE", issuer=" us ") == "US|L-100"
        assert canonicalize_value_py("L-100", "UPPERCASE", issuer="redacted") is None
    finally:
        adapter.close()


@pytest.mark.unit
def test_composite_token_py_matches_expected_length_prefixed_hash(monkeypatch):
    monkeypatch.delenv("IDR_HASH_PII", raising=False)
    comps = [
        {"identifier_type": "FIRST_NAME", "canonicalize": "LOWERCASE"},
        {"identifier_type": "LAST_NAME", "canonicalize": "LOWERCASE"},
        {"identifier_type": "DOB", "canonicalize": "LOWERCASE"},
    ]
    unhashed = build_composite_token_py(
        comps, {"first_name": "alice", "LAST_NAME": "smith", "DOB": "1990-01-01"}, hash_token=False
    )
    assert unhashed == "5:alice|5:smith|10:1990-01-01"
    hashed = build_composite_token_py(
        comps, {"first_name": "alice", "LAST_NAME": "smith", "DOB": "1990-01-01"}, hash_token=True
    )
    assert hashed == hashlib.sha256(unhashed.encode("utf-8")).hexdigest()
    assert build_composite_token_py(comps, {"FIRST_NAME": "alice", "LAST_NAME": "smith"}) is None


@pytest.mark.integration
def test_sqlite_chunked_sync_and_hot_cold_parity(tmp_path: Path):
    adapter = _seed_parity_warehouse()
    db_file = str(tmp_path / "serving.db")
    cfg = RealtimeConfig(
        enabled=True,
        backend="sqlite",
        sqlite_path=db_file,
        sync_batch_size=2,  # Forces multi-chunk composite keyset pagination
    )
    try:
        engine = RealtimeIdentityEngine(adapter=adapter, config=cfg)
        try:
            sync_res = engine.sync(full=True)
            assert sync_res["mode"] == "full"
            assert sync_res["memberships_synced"] >= 10
            assert sync_res["identifiers_synced"] >= 10

            # 1. Exact email strip-plus match
            r_email = engine.resolve("ppl:rt_email", {"EMAIL": "Alice+promo@example.com"})
            assert r_email.resolution_type == "MATCHED_EXISTING"
            assert r_email.resolved_id == "ppl:c1"
            assert r_email.provisional is True

            # 2. Cluster merge: p1 (size 1) merged into c1 cluster (size >= 3) -> c1 wins
            r_merge = engine.resolve(
                "ppl:rt_merge", {"EMAIL": "bob@example.com", "PHONE": "+1-555-234-0001"}
            )
            assert r_merge.resolution_type == "MERGED_CLUSTERS"
            assert r_merge.resolved_id == "ppl:c1"
            assert "ppl:p1" in r_merge.merged_from_resolved_ids

            # 3. Entity kind isolation: org:o1 shares email with ppl:c1, MUST stay isolated
            r_org = engine.resolve(
                "org:rt_org", {"EMAIL": "alice@example.com"}, entity_kind="organization"
            )
            assert r_org.resolved_id == "org:o1"
            assert r_org.entity_kind == "organization"

            # 4. Issuer scoping: CA|L-100 matches ppl:p1 (now in c1), GB|L-100 stays singleton
            r_iss_diff = engine.resolve("ppl:rt_uk", {"LOYALTY": "L-100"}, issuers={"LOYALTY": "GB"})
            assert r_iss_diff.resolution_type == "NEW_SINGLETON"
            assert r_iss_diff.resolved_id == "ppl:rt_uk"

            # 5. Composite rule match
            r_comp = engine.resolve(
                "ppl:rt_comp", {"FIRST_NAME": "  alice ", "LAST_NAME": "SMITH", "DOB": "1990-01-01"}
            )
            assert r_comp.resolved_id == "ppl:c1"
            assert "COMP_NAME_DOB" in r_comp.matched_identifiers

            # 6. Multi-valued identifier match
            r_multi = engine.resolve(
                "ppl:rt_multi", {"EMAIL": ["unknown@nowhere.com", "ALICE+vip@example.com"]}
            )
            assert r_multi.resolved_id == "ppl:c1"

            # 7. Exclusions: LIKE, REGEX, EXACT
            r_like = engine.resolve("ppl:rt_like", {"EMAIL": "noreply+spam@test.com"})
            assert r_like.resolution_type == "NEW_SINGLETON"
            assert "EMAIL" in r_like.excluded_identifiers
            r_regex = engine.resolve("ppl:rt_regex", {"EMAIL": "bot-42@test.com"})
            assert r_regex.resolution_type == "NEW_SINGLETON"
            assert "EMAIL" in r_regex.excluded_identifiers
            r_exact = engine.resolve("ppl:rt_exact", {"EMAIL": "exactban@example.com"})
            assert r_exact.resolution_type == "NEW_SINGLETON"

            # 8. DO_NOT_LINK, ISOLATE, FORCE_LINK
            r_dnl = engine.resolve("ppl:rt_dnl", {"EMAIL": "blocked@example.com"})
            assert r_dnl.resolved_id == "ppl:rt_dnl"
            r_iso = engine.resolve("ppl:rt_iso_hit", {"EMAIL": "iso@example.com"})
            assert r_iso.resolved_id == "ppl:rt_iso_hit"
            r_force = engine.resolve("ppl:rt_force", {"EMAIL": "unrelated@nowhere.com"})
            assert r_force.resolved_id == "ppl:f1"
            assert "FORCE_LINK" in r_force.matched_identifiers

            # Verify pending provisional queue exists before batch reconciliation
            assert engine.store.stats()["provisional_pending_count"] > 0

            # Now insert key parity rows into DuckDB and run batch INCR -> sync_incremental
            adapter.execute(
                """
                INSERT INTO raw.people VALUES
                    ('rt_email', 'Alice+promo@example.com', NULL, NULL, NULL, NULL, NULL, 'US', FALSE, TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_comp', NULL, NULL, '  alice ', 'SMITH', '1990-01-01', NULL, 'US', FALSE, TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_uk', NULL, NULL, NULL, NULL, NULL, 'L-100', 'GB', FALSE, TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_like', 'noreply+spam@test.com', NULL, NULL, NULL, NULL, NULL, 'US', FALSE, TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_dnl', 'blocked@example.com', NULL, NULL, NULL, NULL, NULL, 'US', FALSE, TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_force', 'unrelated@nowhere.com', NULL, NULL, NULL, NULL, NULL, 'US', FALSE, TIMESTAMP '2026-01-03 00:00:00')
                """
            )
            IDRRunner(adapter).run(RunConfig(run_mode="INCR"))

            cold = {
                r["entity_key"]: r["resolved_id"]
                for r in adapter.query(
                    "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current "
                    "WHERE entity_key IN ('ppl:rt_email','ppl:rt_comp','ppl:rt_uk','ppl:rt_like','ppl:rt_dnl','ppl:rt_force')"
                )
            }
            for hr in (r_email, r_comp, r_iss_diff, r_like, r_dnl, r_force):
                assert cold.get(hr.entity_key) == hr.resolved_id, f"{hr.entity_key}: hot={hr.resolved_id} cold={cold.get(hr.entity_key)}"

            inc = engine.sync(full=False)
            assert inc["mode"] == "incremental"
            assert inc["skipped"] is False
            assert inc["memberships_synced"] > 0
            # Reconciled entity flips provisional -> False
            mem = engine.store.get_membership("ppl:rt_email")
            assert mem is not None and mem.provisional is False
            # Second sync with no new runs skips cleanly
            assert engine.sync(full=False)["skipped"] is True
        finally:
            engine.close()
    finally:
        adapter.close()


@pytest.mark.integration
def test_supernode_max_group_size_skip(tmp_path: Path):
    adapter = _seed_parity_warehouse()
    adapter.execute("UPDATE idr_meta.rule SET max_group_size = 2 WHERE rule_id = 'r_email'")
    try:
        cfg = RealtimeConfig(enabled=True, backend="sqlite", sqlite_path=str(tmp_path / "sup.db"))
        engine = RealtimeIdentityEngine(adapter=adapter, config=cfg, auto_sync=True)
        try:
            res = engine.resolve("ppl:rt_sup", {"EMAIL": "super@shared.com"})
            assert res.resolution_type == "NEW_SINGLETON"
            assert "EMAIL" in res.skipped_identifiers
        finally:
            engine.close()
    finally:
        adapter.close()


@pytest.mark.integration
def test_overlay_default_and_opt_in_write_back_flush(tmp_path: Path):
    adapter = _seed_parity_warehouse()
    db_file = str(tmp_path / "flush.db")
    try:
        # Overlay-only default rejects flush cleanly
        cfg_default = RealtimeConfig(enabled=True, backend="sqlite", sqlite_path=db_file)
        eng_default = RealtimeIdentityEngine(adapter=adapter, config=cfg_default, auto_sync=True)
        try:
            eng_default.resolve("ppl:rt_fl1", {"EMAIL": "newperson@example.com"})
            with pytest.raises(ValueError, match="write_back_table"):
                eng_default.flush()
        finally:
            eng_default.close()

        # Opt-in write_back_table writes to landing table without touching idr_out.*_current
        cfg_wb = RealtimeConfig(
            enabled=True,
            backend="sqlite",
            sqlite_path=db_file,
            write_back_table="idr_out.realtime_provisional_events",
        )
        eng_wb = RealtimeIdentityEngine(adapter=adapter, config=cfg_wb)
        try:
            out = eng_wb.flush()
            assert out["events_flushed"] == 1
            landed = adapter.query("SELECT entity_key, resolved_id FROM idr_out.realtime_provisional_events")
            assert len(landed) == 1 and landed[0]["entity_key"] == "ppl:rt_fl1"
            cur = adapter.query(
                "SELECT * FROM idr_out.identity_resolved_membership_current WHERE entity_key = 'ppl:rt_fl1'"
            )
            assert cur == []
            assert eng_wb.store.stats()["provisional_pending_count"] == 0
        finally:
            eng_wb.close()
    finally:
        adapter.close()


@pytest.mark.integration
def test_rtbf_evicts_serving_store_and_suppresses(tmp_path: Path):
    adapter = _seed_parity_warehouse()
    db_file = str(tmp_path / "rtbf.db")
    # Persist realtime config in idr_meta.config_extension so PrivacyManager hook fires
    import json

    rt_json = json.dumps({"enabled": True, "backend": "sqlite", "sqlite_path": db_file}).replace("'", "''")
    adapter.execute(
        f"INSERT INTO idr_meta.config_extension (extension_key, value_json) VALUES ('realtime', '{rt_json}')"
    )
    try:
        store = SQLiteServingStore(db_file)
        WarehouseSyncer(adapter, store, resolve_realtime_config(adapter)).sync_full()
        assert store.get_membership("ppl:z9") is not None
        store.close()

        pm = PrivacyManager(adapter)
        res = pm.forget(entity_key="ppl:z9", reason="GDPR_TEST")
        assert res["status"] == "COMPLETED"

        # Evicted from ServingStore and suppressed in engine
        engine = RealtimeIdentityEngine(adapter=adapter)
        try:
            assert engine.store.get_membership("ppl:z9") is None
            sup_res = engine.resolve("ppl:z9", {"EMAIL": "blocked@example.com"})
            assert sup_res.resolution_type == "SUPPRESSED"
        finally:
            engine.close()
    finally:
        adapter.close()


@pytest.mark.integration
def test_config_validation_and_benchmark_parity():
    assert validate_config(
        {
            "sources": [{"id": "s1", "table": "raw.s1", "entity_key": "id"}],
            "realtime": {
                "enabled": True,
                "backend": "sqlite",
                "write_back_table": "idr_out.rt_events",
            },
        }
    )
    bench = run_realtime_benchmark(events=50, verify_parity=True)
    assert bench["events_executed"] == 50
    assert bench["parity_verified"] is True
    assert bench["parity_mismatches"] == 0
