"""Tests for 4-dialect sync SQL, Postgres/Redis stores, plugins, API, CLI, and MCP."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.cli import main as cli_main
from idr_core.config import apply_config_to_warehouse
from idr_core.realtime import (
    RealtimeConfig,
    WarehouseSyncer,
    create_serving_store,
)
from idr_core.realtime.mcp_helper import try_realtime_entity_360
from idr_core.realtime.postgres_store import PostgresServingStore
from idr_core.realtime.redis_store import RedisServingStore
from idr_core.realtime.sqlite_store import SQLiteServingStore
from idr_core.runner import IDRRunner, RunConfig
from idr_core.schema_manager import SchemaManager


class _MockDialectAdapter:
    def __init__(self, dialect: str) -> None:
        self.dialect = dialect
        self.executed: List[str] = []

    def table_exists(self, _name: str) -> bool:
        return True

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def query(self, _sql: str) -> List[Dict[str, Any]]:
        return []


class _FakePipeline:
    def __init__(self, client: "_FakeRedis") -> None:
        self._client = client
        self._ops: List[Any] = []

    def __getattr__(self, name: str):
        def _record(*args, **kwargs):
            self._ops.append((name, args, kwargs))
            return self

        return _record

    def execute(self) -> List[Any]:
        out = [getattr(self._client, n)(*a, **kw) for n, a, kw in self._ops]
        self._ops.clear()
        return out


class _FakeRedis:
    """Minimal in-memory Redis subset for deterministic RedisServingStore tests."""

    def __init__(self) -> None:
        self.kv: Dict[str, str] = {}
        self.sets: Dict[str, set] = {}
        self.hashes: Dict[str, Dict[str, str]] = {}

    def pipeline(self, transaction: bool = False) -> _FakePipeline:
        return _FakePipeline(self)

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, value: str):
        self.kv[key] = value
        return True

    def delete(self, *keys: str):
        n = 0
        for k in keys:
            n += int(self.kv.pop(k, None) is not None)
            n += int(self.sets.pop(k, None) is not None)
            n += int(self.hashes.pop(k, None) is not None)
        return n

    def sadd(self, key: str, *values: str):
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.update(values)
        return len(s) - before

    def srem(self, key: str, *values: str):
        s = self.sets.get(key, set())
        before = len(s)
        s.difference_update(values)
        return before - len(s)

    def smembers(self, key: str):
        return set(self.sets.get(key, set()))

    def scard(self, key: str):
        return len(self.sets.get(key, set()))

    def hset(self, key: str, field: str, value: str):
        self.hashes.setdefault(key, {})[field] = value
        return 1

    def hget(self, key: str, field: str):
        return self.hashes.get(key, {}).get(field)

    def hgetall(self, key: str):
        return dict(self.hashes.get(key, {}))

    def hdel(self, key: str, *fields: str):
        h = self.hashes.get(key, {})
        n = 0
        for f in fields:
            n += int(h.pop(f, None) is not None)
        return n


@pytest.mark.unit
@pytest.mark.parametrize("dialect,expected_str", [
    ("duckdb", "VARCHAR"),
    ("snowflake", "VARCHAR"),
    ("bigquery", "STRING"),
    ("databricks", "STRING"),
])
def test_four_dialect_sync_and_flush_sql_invariants(dialect: str, expected_str: str):
    adapter = _MockDialectAdapter(dialect)
    store = SQLiteServingStore(":memory:")
    cfg = RealtimeConfig(
        enabled=True,
        backend="sqlite",
        sqlite_path=":memory:",
        write_back_table="idr_out.rt_events",
    )
    syncer = WarehouseSyncer(adapter, store, cfg)
    try:
        # Composite keyset pagination must expand explicitly (no tuple inequality for BigQuery)
        id_sql = syncer._build_identifier_query(("src:a", "EMAIL", "x@y.com"), ["run_1"], 100)
        assert "(entity_key, identifier_type, identifier_value_norm) >" not in id_sql
        assert "entity_key > 'src:a'" in id_sql
        assert "identifier_value_norm > 'x@y.com'" in id_sql
        assert "run_id IN ('run_1')" in id_sql
        assert ";" not in id_sql

        # Flush DDL uses dialect string_type & single statement
        ddl = syncer.build_flush_ddl()
        assert expected_str in ddl
        assert ";" not in ddl

        # Flush INSERT uses explicit column list & single statement
        store.upsert_provisional_resolution(
            entity_key="src:rt1",
            entity_kind="person",
            resolved_id="src:rt1",
            merged_from_ids=(),
            identifiers=[("EMAIL", "o'brien@example.com")],
            attributes={"name": "O'Brien"},
            now_ts="2026-01-01T00:00:00+00:00",
        )
        events = store.list_unflushed_provisional()
        ins_sql = syncer.build_flush_insert_sql(events)
        assert "(entity_key, resolved_id, entity_kind, identifiers_json, attributes_json, created_at)" in ins_sql
        assert "O''Brien" in ins_sql
        assert ";" not in ins_sql
    finally:
        store.close()


@pytest.mark.unit
def test_redis_serving_store_contract_and_missing_driver_error():
    cfg = RealtimeConfig(enabled=True, backend="redis", redis_prefix="test:rt")
    store = RedisServingStore(cfg, client=_FakeRedis())
    try:
        store.bulk_upsert_memberships([("crm:1", "crm:1", "person", "2026-01-01T00:00:00+00:00")])
        store.bulk_upsert_clusters([("crm:1", 1, "2026-01-01T00:00:00+00:00", "person")])
        store.bulk_upsert_identifiers([("crm:1", "person", "EMAIL", "alice@example.com")])
        store.bulk_upsert_profiles([("crm:1", {"resolved_id": "crm:1", "tier": "gold"})])

        assert store.count_entities_by_identifier("person", "EMAIL", "alice@example.com") == 1
        assert store.lookup_entities_by_identifier("person", "EMAIL", "alice@example.com") == ["crm:1"]
        assert store.get_golden_profile("crm:1")["tier"] == "gold"

        new_size = store.upsert_provisional_resolution(
            entity_key="web:2",
            entity_kind="person",
            resolved_id="crm:1",
            merged_from_ids=(),
            identifiers=[("EMAIL", "alice@example.com")],
            attributes={"city": "NYC"},
            now_ts="2026-01-02T00:00:00+00:00",
        )
        assert new_size == 2
        assert store.get_golden_profile("crm:1")["city"] == "NYC"
        assert store.stats()["provisional_pending_count"] == 1

        store.set_sync_state({"last_synced_run_id": "run_abc"})
        assert store.get_sync_state()["last_synced_run_id"] == "run_abc"

        store.delete_entities(["web:2"])
        assert store.get_membership("web:2") is None
        store.clear_synced_data()
        assert store.stats()["entity_count"] == 0
    finally:
        store.close()

    with patch.dict(sys.modules, {"redis": None}):
        with pytest.raises(ImportError, match="realtime-redis"):
            RedisServingStore(RealtimeConfig(enabled=True, backend="redis", redis_url="redis://localhost:6379/0"))


@pytest.mark.unit
def test_postgres_serving_store_contract_and_missing_driver_error():
    executed: List[tuple] = []

    class _FakeCursor:
        def __init__(self) -> None:
            self._row = None
            self._rows: List[tuple] = []
            self.rowcount = 1

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def execute(self, sql: str, params=()):
            executed.append((sql.strip(), params))
            if "SELECT COUNT(*)" in sql:
                self._row = (1,)
                self._rows = [(1,)]
            elif "SELECT entity_key FROM" in sql:
                self._rows = [("crm:1",)]
            elif "FROM idr_realtime.rt_membership WHERE entity_key = %s" in sql:
                self._row = ("crm:1", "crm:1", "person", False, "2026-01-01")
            elif "FROM idr_realtime.rt_meta" in sql:
                self._row = (json.dumps({"last_synced_run_id": "run_pg"}),)
            else:
                self._row = None
                self._rows = []

        def executemany(self, sql: str, seq):
            executed.append((sql.strip(), list(seq)))

        def fetchone(self):
            return self._row

        def fetchall(self):
            return self._rows

    class _FakeConn:
        def cursor(self):
            return _FakeCursor()

        def commit(self):
            pass

        def close(self):
            pass

    cfg = RealtimeConfig(enabled=True, backend="postgres", postgres_schema="idr_realtime")
    store = PostgresServingStore(cfg, conn_factory=lambda: _FakeConn())
    assert any("CREATE SCHEMA IF NOT EXISTS idr_realtime" in s for s, _ in executed)
    assert store.lookup_entities_by_identifier("person", "EMAIL", "a@b.com") == ["crm:1"]
    assert store.get_membership("crm:1").resolved_id == "crm:1"
    assert store.get_sync_state()["last_synced_run_id"] == "run_pg"
    assert store.bulk_upsert_memberships([("crm:2", "crm:2", "person", "2026-01-01")]) == 1
    assert store.stats()["backend"] == "postgres"
    store.close()

    with patch.dict(sys.modules, {"psycopg": None}):
        with pytest.raises(ImportError, match="realtime-postgres"):
            PostgresServingStore(
                RealtimeConfig(enabled=True, backend="postgres", dsn="postgresql://u:p@localhost/db")
            )


@pytest.mark.unit
def test_custom_realtime_store_entry_point():
    class _FakeEP:
        name = "custom_kv"

        def load(self):
            return lambda _cfg: SQLiteServingStore(":memory:")

    with patch("idr_core.realtime.store.entry_points", return_value=[_FakeEP()]):
        store = create_serving_store(RealtimeConfig(enabled=True, backend="custom_kv"))
        try:
            assert store.backend_name == "sqlite"
        finally:
            store.close()


def _setup_api_db(tmp_path: Path, enabled: bool) -> tuple[str, str]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    wh_path = str(tmp_path / "wh.duckdb")
    rt_path = str(tmp_path / "rt.db")
    ad = DuckDBAdapter(wh_path)
    ad.execute("CREATE SCHEMA IF NOT EXISTS raw")
    ad.execute("CREATE TABLE raw.c (id VARCHAR, email VARCHAR, updated_at TIMESTAMP)")
    ad.execute("INSERT INTO raw.c VALUES ('1', 'alice@example.com', TIMESTAMP '2026-01-01 00:00:00')")
    cfg: Dict[str, Any] = {
        "sources": [
            {
                "id": "crm",
                "table": "raw.c",
                "entity_key": "id",
                "watermark_column": "updated_at",
                "identifiers": [{"type": "EMAIL", "expr": "email"}],
                "attributes": [{"name": "email", "expr": "email"}],
            }
        ],
        "rules": [{"id": "r1", "type": "EXACT", "match_keys": ["EMAIL"], "priority": 1, "canonicalize": "EMAIL_STRIP_PLUS"}],
        "survivorship": [{"attribute": "email", "strategy": "RECENCY", "recency_field": "updated_at"}],
        "use_default_exclusions": False,
    }
    if enabled:
        cfg["realtime"] = {
            "enabled": True,
            "backend": "sqlite",
            "sqlite_path": rt_path,
            "write_back_table": "idr_out.rt_events",
        }
    SchemaManager(ad).initialize(reset=True)
    apply_config_to_warehouse(ad, cfg)
    IDRRunner(ad).run(RunConfig(run_mode="FULL"))
    ad.close()
    return wh_path, rt_path


@pytest.mark.integration
def test_realtime_api_disabled_enabled_rbac_and_pii_masking(tmp_path: Path, monkeypatch):
    from idr_api.dependencies import get_current_user, get_manager
    from idr_api.main import app
    from idr_api.routers.realtime import invalidate_realtime_engine

    wh_disabled, _ = _setup_api_db(tmp_path / "dis", enabled=False)
    wh_enabled, _ = _setup_api_db(tmp_path / "en", enabled=True)

    mgr = get_manager()
    monkeypatch.setenv("IDR_REALTIME_ENABLED", "")
    monkeypatch.setenv("IDR_PII_ACCESS", "masked")
    monkeypatch.setenv("IDR_ENFORCE_RBAC", "true")

    user_box = {"user": {"sub": "tester", "roles": ["viewer"]}}
    app.dependency_overrides[get_current_user] = lambda: user_box["user"]
    client = TestClient(app)

    try:
        # 1. Disabled warehouse returns 200 enabled=False on status, 503 on resolve
        ad_dis = DuckDBAdapter(wh_disabled)
        mgr.set_adapter_for_user("tester", ad_dis, {"platform": "duckdb"})
        invalidate_realtime_engine("tester")
        assert client.get("/api/realtime/status").json()["enabled"] is False
        assert client.post("/api/realtime/resolve", json={"entity_key": "crm:2", "identifiers": {"EMAIL": "a@b.com"}, "update_index": False}).status_code == 503
        ad_dis.close()

        # 2. Enabled warehouse with viewer role: can read status & read-only resolve, blocked from writes
        ad_en = DuckDBAdapter(wh_enabled)
        mgr.set_adapter_for_user("tester", ad_en, {"platform": "duckdb"})
        invalidate_realtime_engine("tester")
        assert client.post("/api/realtime/sync", json={"full": True}).status_code == 403
        assert client.post("/api/realtime/resolve", json={"entity_key": "crm:2", "identifiers": {"EMAIL": "a@b.com"}, "update_index": True}).status_code == 403

        # Promote to admin -> sync, resolve, batch, flush all succeed; PII masked by default
        user_box["user"] = {"sub": "tester", "roles": ["admin"]}
        sync_resp = client.post("/api/realtime/sync", json={"full": True})
        assert sync_resp.status_code == 200
        assert sync_resp.json()["memberships_synced"] == 1

        res_masked = client.post(
            "/api/realtime/resolve",
            json={"entity_key": "crm:2", "identifiers": {"EMAIL": "alice+vip@example.com"}},
        )
        assert res_masked.status_code == 200
        body = res_masked.json()
        assert body["resolved_id"] == "crm:1"
        assert "alice@example.com" not in json.dumps(body["canonicalized_identifiers"])

        # Switch to full PII access
        monkeypatch.setenv("IDR_PII_ACCESS", "full")
        res_full = client.post(
            "/api/realtime/resolve",
            json={"entity_key": "crm:3", "identifiers": {"EMAIL": "alice@example.com"}},
        )
        assert res_full.status_code == 200
        assert res_full.json()["canonicalized_identifiers"]["EMAIL"] == ["alice@example.com"]

        batch_resp = client.post(
            "/api/realtime/resolve/batch",
            json={"items": [{"entity_key": "crm:4", "identifiers": {"EMAIL": "bob@example.com"}}]},
        )
        assert batch_resp.status_code == 200 and batch_resp.json()["count"] == 1

        flush_resp = client.post("/api/realtime/flush")
        assert flush_resp.status_code == 200 and flush_resp.json()["events_flushed"] >= 2

        # MCP fast-path serves hydrated record, falls back cleanly when disabled
        fast = try_realtime_entity_360(
            ad_en,
            "alice@example.com",
            "EMAIL",
            lambda v: "***",
            lambda: True,
        )
        assert fast is not None and fast["resolved_id"] == "crm:1"
        assert fast["served_via"] == "realtime:sqlite"
        ad_en.close()
    finally:
        app.dependency_overrides.clear()
        invalidate_realtime_engine("tester")


@pytest.mark.integration
def test_realtime_cli_commands(tmp_path: Path, capsys, monkeypatch):
    monkeypatch.delenv("IDR_REALTIME_ENABLED", raising=False)
    wh_path, _ = _setup_api_db(tmp_path / "cli", enabled=True)
    capsys.readouterr()  # discard schema/run setup stdout
    assert cli_main(["realtime", "sync", "--full", "--db", wh_path]) == 0
    assert json.loads(capsys.readouterr().out)["memberships_synced"] == 1

    assert cli_main(["realtime", "resolve", "--entity-key", "crm:9", "--id", "EMAIL=alice@example.com", "--db", wh_path]) == 0
    assert json.loads(capsys.readouterr().out)["resolved_id"] == "crm:1"

    assert cli_main(["realtime", "status", "--db", wh_path]) == 0
    assert json.loads(capsys.readouterr().out)["enabled"] is True

    assert cli_main(["realtime", "flush", "--db", wh_path]) == 0
    assert json.loads(capsys.readouterr().out)["events_flushed"] == 1

    assert cli_main(["realtime", "benchmark", "--events", "25", "--verify-parity"]) == 0
    assert "PASS (0 mismatches)" in capsys.readouterr().out
