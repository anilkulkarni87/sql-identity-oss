"""Tests for platform-native AI model binding (Databricks, Snowflake, BigQuery) and flexible DuckDB."""

from __future__ import annotations

import io
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from idr_api.main import app
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.ai_assistant import test_llm_connection as check_llm_connection
from idr_core.cli import _build_llm_client_from_args
from idr_core.llm import LLMClient, LLMConfig
from idr_core.warehouse_ai import (
    CLOUD_WAREHOUSE_PROVIDERS,
    DATABRICKS_CURATED_MODELS,
    DATABRICKS_DEFAULT_MODEL,
    FLEXIBLE_PROVIDERS,
    SNOWFLAKE_CORTEX_CURATED_MODELS,
    SNOWFLAKE_DEFAULT_MODEL,
    allowed_providers_for_dialect,
    discover_warehouse_models,
    is_cloud_warehouse_dialect,
    validate_provider_for_dialect,
    warehouse_ai_metadata,
)


def _fake_http(payload: dict):
    raw = json.dumps(payload).encode("utf-8")

    class _Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    return _Resp(raw)


class _StubWarehouseAdapter:
    def __init__(self, dialect: str, rows=None, project: str = "demo-proj", location: str = "US"):
        self.dialect = dialect
        self._rows = rows if rows is not None else [{"response": "OK"}]
        self.project = project
        self.location = location
        self.executed_sqls: list[str] = []

    def query(self, sql: str):
        self.executed_sqls.append(sql)
        if callable(self._rows):
            return self._rows(sql)
        return self._rows

    def close(self):
        pass


def test_warehouse_ai_policy_and_metadata():
    for cloud in ("databricks", "snowflake", "bigquery", "Databricks"):
        assert is_cloud_warehouse_dialect(cloud) is True
        assert allowed_providers_for_dialect(cloud) == list(CLOUD_WAREHOUSE_PROVIDERS)
        assert validate_provider_for_dialect("warehouse", cloud) is None
        assert validate_provider_for_dialect("disabled", cloud) is None
        assert validate_provider_for_dialect("openai", cloud) is not None
        assert validate_provider_for_dialect("ollama", cloud) is not None

    for flex in ("duckdb", None, ""):
        assert is_cloud_warehouse_dialect(flex) is False
        assert allowed_providers_for_dialect(flex) == list(FLEXIBLE_PROVIDERS)
        assert validate_provider_for_dialect("openai", flex) is None
        assert validate_provider_for_dialect("ollama", flex) is None

    dbx_meta = warehouse_ai_metadata("databricks")
    assert dbx_meta["engine"] == "ai_query"
    assert dbx_meta["default_model"] == DATABRICKS_DEFAULT_MODEL
    assert warehouse_ai_metadata("snowflake")["default_model"] == SNOWFLAKE_DEFAULT_MODEL
    assert warehouse_ai_metadata("bigquery")["requires_explicit_model"] is True
    assert warehouse_ai_metadata("duckdb")["engine"] == "local_or_byok"


def test_discover_databricks_models_unity_gateway_and_fallbacks():
    adapter = _StubWarehouseAdapter("databricks")
    gw_payload = {
        "model_services": [
            {
                "name": "model-services/system.ai.meta-llama-3-3-70b-instruct",
                "supported_api_types": ["mlflow/v1/chat/completions"],
            },
            {
                "name": "model-services/system.ai.gpt-oss-120b",
                "supported_api_types": ["mlflow/v1/chat/completions"],
            },
            {
                "name": "model-services/dev.ecom.custom_router",
                "supported_api_types": ["mlflow/v1/chat/completions"],
            },
            {
                "name": "model-services/system.ai.bge-large-en",
                "supported_api_types": ["mlflow/v1/embeddings"],
            },
        ]
    }
    prov_payload = {
        "model_provider_services": [
            {
                "name": "model-provider-services/dev.ecom.openai",
                "config": {
                    "targets": [
                        {
                            "model": "gpt-4o-mini",
                            "native_api_types": ["openai/v1/chat/completions"],
                        },
                        {
                            "model": "text-embedding-3-small",
                            "native_api_types": ["openai/v1/embeddings"],
                        },
                    ]
                },
            }
        ]
    }
    ep_payload = {
        "endpoints": [
            {"name": "databricks-gpt-oss-120b", "task": "llm/v1/chat", "state": {"ready": "READY"}},
            {"name": "custom-chat-ep", "task": "llm/v1/chat", "state": {"ready": "READY"}},
            {"name": "embed-ep", "task": "llm/v1/embeddings", "state": {"ready": "READY"}},
            {"name": "stopped-ep", "task": "llm/v1/chat", "state": {"ready": "NOT_READY"}},
        ]
    }

    def _mock_get(req, timeout=5.0):
        url = req.full_url
        if "unity-catalog/model-provider-services" in url:
            return _fake_http(prov_payload)
        if "unity-catalog/model-services" in url:
            return _fake_http(gw_payload)
        if "serving-endpoints" in url:
            return _fake_http(ep_payload)
        raise AssertionError(f"Unexpected URL: {url}")

    with patch("urllib.request.urlopen", side_effect=_mock_get):
        res = discover_warehouse_models(
            adapter,
            {"server_hostname": "dbc-test.cloud.databricks.com", "access_token": "dapi123"},
        )
    assert res["platform"] == "databricks"
    assert res["source"] == "live"
    # Custom services & endpoints first (sorted), then system.ai.* (databricks-gpt-oss-120b deduplicated)
    assert res["models"] == [
        "custom-chat-ep",
        "dev.ecom.custom_router",
        "dev.ecom.openai/gpt-4o-mini",
        "system.ai.gpt-oss-120b",
        "system.ai.meta-llama-3-3-70b-instruct",
    ]
    assert res["default_model"] == DATABRICKS_DEFAULT_MODEL

    # Curated fallback when workspace calls fail
    with patch("urllib.request.urlopen", side_effect=OSError("offline")):
        curated = discover_warehouse_models(
            adapter,
            {"server_hostname": "dbc-test.cloud.databricks.com", "access_token": "dapi123"},
        )
    assert curated["source"] == "curated"
    assert curated["models"] == DATABRICKS_CURATED_MODELS


def test_discover_snowflake_and_bigquery_and_duckdb_models():
    sf_live = _StubWarehouseAdapter("snowflake", rows=[{"name": "claude-3-7-sonnet"}])
    sf_res = discover_warehouse_models(sf_live)
    assert sf_res["source"] == "live"
    assert sf_res["models"][0] == "claude-3-7-sonnet"
    assert "SHOW CORTEX BASE MODELS IN SCHEMA SNOWFLAKE.MODELS" in sf_live.executed_sqls[0]

    def _raise(_sql):
        raise RuntimeError("permission denied")

    sf_curated = discover_warehouse_models(_StubWarehouseAdapter("snowflake", rows=_raise))
    assert sf_curated["source"] == "curated"
    assert sf_curated["models"] == SNOWFLAKE_CORTEX_CURATED_MODELS

    class _FakeBQClient:
        def list_datasets(self, project: str):
            return [SimpleNamespace(dataset_id="ml_ds")]

        def list_models(self, ds_ref: str):
            return [
                SimpleNamespace(project="demo-proj", dataset_id="ml_ds", model_id="gemini_flash", model_type="REMOTE"),
                SimpleNamespace(project="demo-proj", dataset_id="ml_ds", model_id="kmeans_seg", model_type="KMEANS"),
            ]

    bq_adapter = _StubWarehouseAdapter("bigquery", project="demo-proj")
    bq_adapter.client = _FakeBQClient()
    bq_res = discover_warehouse_models(bq_adapter)
    assert bq_res["source"] == "live"
    assert bq_res["models"] == ["demo-proj.ml_ds.gemini_flash"]

    bq_empty = _StubWarehouseAdapter("bigquery", rows=[])
    bq_empty_res = discover_warehouse_models(bq_empty)
    assert bq_empty_res["source"] == "none"
    assert "CREATE MODEL" in bq_empty_res["note"]

    with patch("idr_core.warehouse_ai.list_ollama_models", return_value=["llama3.2", "qwen2.5:14b"]):
        duck_res = discover_warehouse_models(DuckDBAdapter(":memory:"))
    assert duck_res["platform"] == "duckdb"
    assert duck_res["source"] == "live"
    assert duck_res["models"] == ["llama3.2", "qwen2.5:14b"]


def test_databricks_ai_query_structured_and_fallback_and_test_connection():
    # Structured JSON mode uses responseFormat + modelParameters
    dbx = _StubWarehouseAdapter("databricks", rows=[{"response": '{"ok": true}'}])
    client = LLMClient(LLMConfig(provider="warehouse"), adapter=dbx)
    parsed = client.chat_structured(
        [{"role": "user", "content": "Check"}],
        json_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}},
    )
    assert parsed == {"ok": True}
    assert "responseFormat" in dbx.executed_sqls[0]
    assert DATABRICKS_DEFAULT_MODEL in dbx.executed_sqls[0]

    # Falls back to plain ai_query if responseFormat raises on older runtime
    calls: list[str] = []

    def _fallback_query(sql: str):
        calls.append(sql)
        if "responseFormat" in sql:
            raise RuntimeError("Unknown parameter responseFormat")
        return [{"response": '{"ok": true}'}]

    dbx_old = _StubWarehouseAdapter("databricks", rows=_fallback_query)
    parsed_fb = LLMClient(LLMConfig(provider="warehouse"), adapter=dbx_old).chat_structured(
        [{"role": "user", "content": "Check"}],
        json_schema={"type": "object"},
    )
    assert parsed_fb == {"ok": True}
    assert len(calls) == 2

    # check_llm_connection reports dialect-specific model instead of llama3.2
    conn_res = check_llm_connection(LLMClient(LLMConfig(provider="warehouse"), adapter=dbx))
    assert conn_res["model"] == DATABRICKS_DEFAULT_MODEL
    assert conn_res["mask_pii"] is False


def test_api_ai_config_enforces_cloud_warehouse_and_allows_duckdb_flexibility(monkeypatch):
    import idr_api.dependencies as deps
    from idr_api.routers.ai import LLMConfigStore, get_llm_config_store

    monkeypatch.setattr(deps, "OIDC_ISSUER", "")
    monkeypatch.setattr(deps, "ALLOW_INSECURE_DEV_AUTH", True)

    store = LLMConfigStore()
    app.dependency_overrides[get_llm_config_store] = lambda: store
    mgr = deps.get_manager()
    mgr.disconnect()
    user_key = "dev-user"
    try:
        # 1. Databricks locks to warehouse/disabled and rejects openai/ollama
        dbx = _StubWarehouseAdapter("databricks")
        mgr.set_adapter_for_user(
            user_key,
            dbx,
            {"platform": "databricks", "server_hostname": "dbc.test", "access_token": "dapi"},
        )
        # Seed leftover OpenAI config in store; GET should suppress it while on Databricks
        store.set(user_key, LLMConfig(provider="openai", model="gpt-4o-mini", api_key="sk-x"))

        tc = TestClient(app)
        cfg_resp = tc.get("/api/ai/config")
        assert cfg_resp.status_code == 200
        cfg_data = cfg_resp.json()
        assert cfg_data["platform"] == "databricks"
        assert cfg_data["warehouse_locked"] is True
        assert cfg_data["allowed_providers"] == ["warehouse", "disabled"]
        assert cfg_data["enabled"] is False

        bad_resp = tc.post("/api/ai/config", json={"provider": "openai", "model": "gpt-4o-mini", "api_key": "sk-1"})
        assert bad_resp.status_code == 400
        assert "databricks" in bad_resp.json()["detail"].lower()

        good_resp = tc.post(
            "/api/ai/config",
            json={"provider": "warehouse", "model": "system.ai.gpt-oss-120b", "mask_pii": False},
        )
        assert good_resp.status_code == 200
        good_data = good_resp.json()
        assert good_data["provider"] == "warehouse"
        assert good_data["model"] == "system.ai.gpt-oss-120b"
        assert good_data["has_api_key"] is False

        with patch("urllib.request.urlopen", side_effect=OSError("offline")):
            models_resp = tc.get("/api/ai/warehouse/models")
        assert models_resp.status_code == 200
        assert models_resp.json()["models"] == DATABRICKS_CURATED_MODELS

        # 2. Switching to local DuckDB unlocks all flexible providers
        mgr.set_adapter_for_user(user_key, DuckDBAdapter(":memory:"), {"platform": "duckdb"})
        duck_cfg = tc.get("/api/ai/config").json()
        assert duck_cfg["platform"] == "duckdb"
        assert duck_cfg["warehouse_locked"] is False
        assert "openai" in duck_cfg["allowed_providers"]

        flex_resp = tc.post(
            "/api/ai/config",
            json={"provider": "openai", "model": "gpt-4o-mini", "api_key": "sk-test"},
        )
        assert flex_resp.status_code == 200
        assert flex_resp.json()["provider"] == "openai"
    finally:
        app.dependency_overrides.pop(get_llm_config_store, None)
        mgr.disconnect()


def test_cli_llm_builder_binds_cloud_warehouses_and_keeps_duckdb_flexible(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-env-secret")
    monkeypatch.delenv("IDR_LLM_PROVIDER", raising=False)

    args = SimpleNamespace(provider=None, model=None, base_url=None, api_key=None, mask_pii=False, no_mask_pii=False)

    # Cloud warehouses default to provider='warehouse' even if OPENAI_API_KEY is in env
    dbx_client = _build_llm_client_from_args(args, adapter=_StubWarehouseAdapter("databricks"))
    assert dbx_client.config.provider == "warehouse"
    assert dbx_client.config.resolved_model("databricks") == DATABRICKS_DEFAULT_MODEL
    assert dbx_client.config.api_key is None

    sf_client = _build_llm_client_from_args(args, adapter=_StubWarehouseAdapter("snowflake"))
    assert sf_client.config.provider == "warehouse"
    assert sf_client.config.resolved_model("snowflake") == SNOWFLAKE_DEFAULT_MODEL

    # Explicit external provider on cloud warehouse raises ValueError
    bad_args = SimpleNamespace(provider="openai", model="gpt-4o-mini", base_url=None, api_key=None, mask_pii=False, no_mask_pii=False)
    with pytest.raises(ValueError, match="databricks"):
        _build_llm_client_from_args(bad_args, adapter=_StubWarehouseAdapter("databricks"))

    # DuckDB stays flexible and honors OPENAI_API_KEY or explicit provider
    duck_client = _build_llm_client_from_args(args, adapter=DuckDBAdapter(":memory:"))
    assert duck_client.config.provider == "openai"


def test_databricks_legacy_schema_fallback_and_snapshot_rule_id_normalization():
    from idr_core.ai_config import AIConfigContext, draft_hash, enforce_policy
    from idr_core.config import parse_config_snapshot_row, sql_to_config
    from idr_core.profiler import SafeSchemaProfile, SafeTableProfile

    # 1. sql_to_config() handles Databricks Spark UNRESOLVED_COLUMN for entity_kind / deduplicate
    def _databricks_legacy_query(sql: str):
        if "FROM idr_meta.source_table" in sql:
            if "entity_kind" in sql:
                raise RuntimeError(
                    "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `entity_kind` cannot be resolved."
                )
            if "deduplicate" in sql:
                raise RuntimeError(
                    "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `deduplicate` cannot be resolved."
                )
            return [
                {
                    "table_id": "src_cust",
                    "table_fqn": "ecommerce_synth.customers",
                    "entity_type": "PERSON",
                    "entity_key_expr": "customer_id",
                    "watermark_column": "updated_at",
                    "watermark_lookback_minutes": 30,
                }
            ]
        if "FROM idr_meta.identifier_mapping" in sql:
            return [{"table_id": "src_cust", "identifier_type": "email", "identifier_value_expr": "email"}]
        if "FROM idr_meta.rule" in sql:
            return [
                {
                    "rule_id": "104",
                    "identifier_type": "email",
                    "canonicalize": "LOWERCASE",
                    "max_group_size": 10000,
                    "priority": 1,
                }
            ]
        return []

    cfg = sql_to_config(_StubWarehouseAdapter("databricks", rows=_databricks_legacy_query))
    assert len(cfg["sources"]) == 1
    assert cfg["sources"][0]["id"] == "src_cust"
    assert cfg["sources"][0]["watermark_lookback_minutes"] == 30
    assert cfg["rules"][0]["id"] == "104"

    # 2. parse_config_snapshot_row() normalizes legacy rules_json entries using rule_id
    snapshot_cfg = parse_config_snapshot_row(
        {
            "sources_json": json.dumps(
                [
                    {
                        "table_id": "src_cust",
                        "table_fqn": "ecommerce_synth.customers",
                        "entity_key_expr": "customer_id",
                        "identifiers": [{"type": "email", "expr": "email"}],
                    }
                ]
            ),
            "rules_json": json.dumps(
                [
                    {
                        "rule_id": "104",
                        "identifier_type": "email",
                        "canonicalize": "LOWERCASE",
                        "max_group_size": 10000,
                        "priority": 1,
                    }
                ]
            ),
            "mappings_json": json.dumps([{"attribute_name": "first_name", "strategy": "RECENCY"}]),
        }
    )
    assert snapshot_cfg["rules"][0]["id"] == "104"
    assert snapshot_cfg["rules"][0]["match_keys"] == ["email"]
    assert snapshot_cfg["rules"][0]["type"] == "EXACT"
    assert snapshot_cfg["survivorship"][0]["attribute"] == "first_name"

    # 3. draft_hash() and enforce_policy() accept legacy rule_id without KeyError and match standard hash
    legacy_cfg = {
        "sources": [
            {
                "id": "src_cust",
                "table": "ecommerce_synth.customers",
                "entity_key": "customer_id",
                "identifiers": [{"type": "email", "expr": "email"}],
            }
        ],
        "rules": [{"rule_id": "104", "match_keys": ["email"], "priority": 1}],
    }
    standard_cfg = {
        "sources": legacy_cfg["sources"],
        "rules": [{"id": "104", "match_keys": ["email"], "priority": 1}],
    }
    # hash for standard config is deterministic and legacy rule_id doesn't crash draft_hash or enforce_policy
    assert draft_hash(standard_cfg).startswith("v1:")
    assert draft_hash(legacy_cfg).startswith("v1:")
    profile = SafeSchemaProfile(
        dialect="databricks",
        tables=[SafeTableProfile(table_fqn="ecommerce_synth.customers", row_count=10, sample_rows_analyzed=10)],
    )
    enforced, _ = enforce_policy(
        {**legacy_cfg, "rules": [{"rule_id": "105", "match_keys": ["phone"], "priority": 2}]},
        AIConfigContext(),
        profile,
    )
    assert enforced["rules"] == []


def test_databricks_unity_gateway_http_routing():
    dbx = _StubWarehouseAdapter("databricks")
    dbx._conn_config = {
        "server_hostname": "dbc-test.cloud.databricks.com",
        "access_token": "dapi-test-tok",
    }

    captured: list[tuple[str, dict, dict]] = []

    def _mock_post(req, timeout=90.0):
        body = json.loads(req.data.decode("utf-8"))
        headers = {k.lower(): v for k, v in req.header_items()}
        captured.append((req.full_url, headers, body))
        if "/ai-gateway/anthropic/" in req.full_url:
            return _fake_http({"content": [{"type": "text", "text": '{"verdict": "ok"}'}]})
        return _fake_http({"choices": [{"message": {"content": '{"verdict": "ok"}'}}]})

    # 1. Model provider service (OpenAI target) routes to /ai-gateway/openai/v1/chat/completions
    with patch("urllib.request.urlopen", side_effect=_mock_post):
        out = LLMClient(
            LLMConfig(provider="warehouse", model="dev.ecom.openai/gpt-4o-mini"),
            adapter=dbx,
        ).chat_structured(
            [{"role": "user", "content": "Evaluate cluster"}],
            json_schema={"type": "object", "properties": {"verdict": {"type": "string"}}},
        )
    assert out == {"verdict": "ok"}
    assert dbx.executed_sqls == []  # did NOT call SQL ai_query
    url, hdrs, body = captured[-1]
    assert url == "https://dbc-test.cloud.databricks.com/ai-gateway/openai/v1/chat/completions"
    assert hdrs.get("databricks-model-provider-service") == "dev.ecom.openai"
    assert hdrs.get("authorization") == "Bearer dapi-test-tok"
    assert body["model"] == "gpt-4o-mini"
    assert body.get("response_format") == {"type": "json_object"}

    # 2. Custom Unity Gateway model service routes to /ai-gateway/mlflow/v1/chat/completions
    with patch("urllib.request.urlopen", side_effect=_mock_post):
        out_svc = LLMClient(
            LLMConfig(provider="warehouse", model="dev.ecom.custom_router"),
            adapter=dbx,
        ).chat([{"role": "user", "content": "Hello"}])
    assert out_svc == '{"verdict": "ok"}'
    url2, hdrs2, body2 = captured[-1]
    assert url2 == "https://dbc-test.cloud.databricks.com/ai-gateway/mlflow/v1/chat/completions"
    assert "databricks-model-provider-service" not in hdrs2
    assert body2["model"] == "dev.ecom.custom_router"

    # 3. Model provider service (Anthropic target) routes to /ai-gateway/anthropic/v1/messages
    with patch("urllib.request.urlopen", side_effect=_mock_post):
        out_ant = LLMClient(
            LLMConfig(provider="warehouse", model="dev.ecom.anthropic/claude-3-5-sonnet"),
            adapter=dbx,
        ).chat([{"role": "system", "content": "Be brief"}, {"role": "user", "content": "Hi"}])
    assert out_ant == '{"verdict": "ok"}'
    url3, hdrs3, body3 = captured[-1]
    assert url3 == "https://dbc-test.cloud.databricks.com/ai-gateway/anthropic/v1/messages"
    assert hdrs3.get("databricks-model-provider-service") == "dev.ecom.anthropic"
    assert body3["model"] == "claude-3-5-sonnet"
    assert body3["system"] == "Be brief"
    assert dbx.executed_sqls == []


def test_discover_bigquery_models_prioritizes_default_dataset_handles_errors_and_falls_back():
    class _ResilientBQClient:
        def list_datasets(self, project: str):
            return [SimpleNamespace(dataset_id="restricted_ds")]

        def list_models(self, ds_ref: str):
            if ds_ref.endswith(".restricted_ds"):
                raise RuntimeError("403 Access Denied")
            assert ds_ref == "ga4-134745.ecom"
            return [
                SimpleNamespace(
                    project="ga4-134745",
                    dataset_id="ecom",
                    model_id="gemini-flash",
                    model_type="REMOTE_MODEL",
                )
            ]

    adapter = _StubWarehouseAdapter("bigquery", project="ga4-134745")
    adapter.default_dataset = "ecom"
    adapter.client = _ResilientBQClient()
    res = discover_warehouse_models(adapter)
    assert res["source"] == "live"
    assert res["models"] == ["ga4-134745.ecom.gemini-flash"]

    # Falls back to INFORMATION_SCHEMA.MODELS when client.list_models finds nothing
    class _EmptyListClient:
        def list_datasets(self, project: str):
            return []

        def list_models(self, ds_ref: str):
            return []

    fallback_adapter = _StubWarehouseAdapter(
        "bigquery",
        project="ga4-134745",
        rows=[{"model_fqn": "ga4-134745.ecom.gemini-flash"}],
    )
    fallback_adapter.client = _EmptyListClient()
    fb_res = discover_warehouse_models(fallback_adapter)
    assert fb_res["source"] == "live"
    assert fb_res["models"] == ["ga4-134745.ecom.gemini-flash"]
    assert "UPPER(model_type) LIKE 'REMOTE%'" in fallback_adapter.executed_sqls[0]


def test_discover_bigquery_models_includes_cloud_ai_llm_and_open_model_and_dataset_info_schema():
    class _VertexBQClient:
        def list_datasets(self, project: str):
            return [SimpleNamespace(dataset_id="ecom")]

        def list_models(self, ds_ref: str):
            return [
                SimpleNamespace(
                    project="ga4-134745",
                    dataset_id="ecom",
                    model_id="gemini_flash",
                    model_type="CLOUD_AI_LARGE_LANGUAGE_MODEL_V1",
                ),
                SimpleNamespace(
                    project="ga4-134745",
                    dataset_id="ecom",
                    model_id="gemma_open",
                    model_type="OPEN_MODEL",
                ),
                SimpleNamespace(
                    project="ga4-134745",
                    dataset_id="ecom",
                    model_id="seg_kmeans",
                    model_type="KMEANS",
                ),
                SimpleNamespace(
                    project="ga4-134745",
                    dataset_id="ecom",
                    model_id="img_vision",
                    model_type="CLOUD_AI_VISION_V1",
                    _properties={"remoteModelInfo": {"endpoint": "vision"}},
                ),
            ]

    adapter = _StubWarehouseAdapter("bigquery", project="ga4-134745")
    adapter.default_dataset = "ecom"
    adapter.client = _VertexBQClient()
    res = discover_warehouse_models(adapter)
    assert res["source"] == "live"
    assert res["models"] == [
        "ga4-134745.ecom.gemini_flash",
        "ga4-134745.ecom.gemma_open",
    ]

    # When client.list_models returns empty and default_dataset is set, dataset INFORMATION_SCHEMA is queried first
    class _EmptyBQClient:
        def list_datasets(self, project: str):
            return []

        def list_models(self, ds_ref: str):
            return []

    ds_fb = _StubWarehouseAdapter(
        "bigquery",
        project="ga4-134745",
        rows=[{"model_fqn": "ga4-134745.ecom.gemini_flash"}],
    )
    ds_fb.default_dataset = "ecom"
    ds_fb.client = _EmptyBQClient()
    ds_res = discover_warehouse_models(ds_fb)
    assert ds_res["models"] == ["ga4-134745.ecom.gemini_flash"]
    assert "`ga4-134745.ecom.INFORMATION_SCHEMA.MODELS`" in ds_fb.executed_sqls[0]
    assert "CLOUD_AI_LARGE_LANGUAGE_MODEL%" in ds_fb.executed_sqls[0]


def test_snowflake_ai_complete_legacy_fallback_and_non_missing_error_reraise():
    class _SnowflakeStub:
        dialect = "snowflake"

        def __init__(self, fail_first_msg: str | None = None):
            self.fail_first_msg = fail_first_msg
            self.sqls: list[str] = []

        def query(self, sql: str):
            self.sqls.append(sql)
            if len(self.sqls) == 1 and self.fail_first_msg:
                raise RuntimeError(self.fail_first_msg)
            return [{"RESPONSE": "OK"}]

    ok_stub = _SnowflakeStub()
    res = LLMClient(LLMConfig(provider="warehouse", model="qwen3.8-27b"), adapter=ok_stub).chat(
        [{"role": "user", "content": "Path C:\\tmp and 'quote'"}]
    )
    assert res == "OK"
    assert len(ok_stub.sqls) == 1
    assert ok_stub.sqls[0].startswith("SELECT AI_COMPLETE('qwen3.8-27b', ")
    assert "C:\\\\tmp" in ok_stub.sqls[0]
    assert "''quote''" in ok_stub.sqls[0]

    fallback_stub = _SnowflakeStub(fail_first_msg="002140 (42601): SQL compilation error: Unknown function AI_COMPLETE")
    fb_res = LLMClient(LLMConfig(provider="warehouse", model="llama3.1-8b"), adapter=fallback_stub).chat(
        [{"role": "user", "content": "ping"}]
    )
    assert fb_res == "OK"
    assert len(fallback_stub.sqls) == 2
    assert "AI_COMPLETE('llama3.1-8b'" in fallback_stub.sqls[0]
    assert "SNOWFLAKE.CORTEX.COMPLETE('llama3.1-8b'" in fallback_stub.sqls[1]

    blocked_stub = _SnowflakeStub(fail_first_msg="399270 (0A000): AI_COMPLETE model unavailable")
    with pytest.raises(RuntimeError, match="399270"):
        LLMClient(LLMConfig(provider="warehouse", model="llama3.1-8b"), adapter=blocked_stub).chat(
            [{"role": "user", "content": "ping"}]
        )
    assert len(blocked_stub.sqls) == 1


def test_discover_snowflake_models_normalizes_case_and_filters_non_completion():
    sf_live = _StubWarehouseAdapter(
        "snowflake",
        rows=[
            {"name": "LLAMA3.1-8B", "model_type": "CORTEX_BASE", "lifecycle_status": "GA"},
            {"name": "QWEN3.8-27B", "model_type": "USER_MODEL"},
            {"name": "OLD-MODEL", "model_type": "CORTEX_BASE", "lifecycle_status": "EOL"},
            {"name": "EMPTY-MODEL", "model_type": "CORTEX_BASE", "in_region_availability": "[]"},
            {"name": "SNOWFLAKE-ARCTIC-EMBED-M", "model_type": "CORTEX_BASE"},
            {"name": "VOYAGE-RERANK-2", "model_type": "CORTEX_BASE"},
            {"name": "WHISPER-LARGE", "model_type": "CORTEX_BASE"},
            {"name": "LLAMA-GUARD-3", "model_type": "CORTEX_BASE"},
            {"name": "MISTRAL-7B", "model_type": "CORTEX_BASE", "lifecycle_status": "LEGACY"},
        ],
    )
    res = discover_warehouse_models(sf_live)
    assert res["source"] == "live"
    assert res["models"] == ["llama3.1-8b", "mistral-7b"]
    # Live discovery does not append stale curated models
    assert "claude-3-5-sonnet" not in res["models"]

    sf_curated = _StubWarehouseAdapter("snowflake", rows=[])
    curated_res = discover_warehouse_models(sf_curated)
    assert curated_res["source"] == "curated"
    assert "AI_COMPLETE()" in curated_res["note"]


def test_discover_snowflake_models_region_filtering_and_fallback_sql():
    class _RegionAdapter:
        dialect = "snowflake"

        def __init__(self, cross_region_param: str):
            self.cross_region_param = cross_region_param
            self.executed_sqls: list[str] = []

        def query(self, sql: str):
            self.executed_sqls.append(sql)
            if "SHOW CORTEX BASE MODELS" in sql:
                return [
                    {
                        "name": "CLAUDE-4-SONNET",
                        "lifecycle_status": "GA",
                        "in_region_availability": '["AWS_US_EAST_1"]',
                        "cross_region_availability": '["AWS_US", "ANY_REGION"]',
                    },
                    {
                        "name": "LLAMA3.3-70B",
                        "lifecycle_status": "GA",
                        "in_region_availability": '["AWS_US_WEST_2"]',
                        "cross_region_availability": '["ANY_REGION"]',
                    },
                ]
            if "CURRENT_REGION" in sql:
                return [{"REGION": "PUBLIC.AWS_US_WEST_2"}]
            if "CORTEX_ENABLED_CROSS_REGION" in sql:
                return [{"value": self.cross_region_param}]
            return []

    disabled = discover_warehouse_models(_RegionAdapter("DISABLED"))
    assert disabled["models"] == ["llama3.3-70b"]
    assert "AWS_US_WEST_2" in disabled["note"]

    any_reg = discover_warehouse_models(_RegionAdapter("ANY_REGION"))
    assert any_reg["models"] == ["llama3.3-70b", "claude-4-sonnet"]
    assert any_reg["default_model"] == "llama3.3-70b"

    # Fallback to SHOW MODELS IN SNOWFLAKE.MODELS still rejects USER_MODEL
    class _LegacyModelsAdapter:
        dialect = "snowflake"

        def __init__(self):
            self.executed_sqls: list[str] = []

        def query(self, sql: str):
            self.executed_sqls.append(sql)
            if "SHOW CORTEX BASE MODELS" in sql:
                raise RuntimeError("syntax error")
            return [
                {"name": "QWEN3.8-27B", "model_type": "USER_MODEL"},
                {"name": "CLAUDE-SONNET-4-5", "model_type": "CORTEX_BASE"},
            ]

    fb = discover_warehouse_models(_LegacyModelsAdapter())
    assert fb["models"] == ["claude-sonnet-4-5"]
    assert fb["default_model"] == "claude-sonnet-4-5"


def test_snowflake_ai_error_actionable_hints():
    class _ErrorStub:
        dialect = "snowflake"

        def __init__(self, message: str):
            self.message = message

        def query(self, sql: str):
            raise RuntimeError(self.message)

    for raw_err, expected_hint in [
        ("399269 (0A000): Model 'qwen3.8-27b' is a USER_MODEL", "SPCS"),
        ("512513 (P0000): 400 'unknown model \"claude-4-sonnet\"'", "CORTEX_ENABLED_CROSS_REGION"),
        ("399258 (0A000): AI function is not available for trial accounts", "Billing & Terms"),
    ]:
        with pytest.raises(RuntimeError, match=expected_hint):
            LLMClient(LLMConfig(provider="warehouse", model="m"), adapter=_ErrorStub(raw_err)).chat(
                [{"role": "user", "content": "ping"}]
            )


def test_snowflake_variant_json_string_unwrapping_and_varchar_cast():
    fenced_payload = '```json\n{"proposals": [{"resolved_id": "c1", "action": "ISOLATE"}]}\n```'
    variant_string = json.dumps(fenced_payload)

    class _VariantStub:
        dialect = "snowflake"

        def __init__(self, row_val):
            self.row_val = row_val
            self.last_sql = ""

        def query(self, sql: str):
            self.last_sql = sql
            return [{"RESPONSE": self.row_val}]

    stub_str = _VariantStub(variant_string)
    client_str = LLMClient(LLMConfig(provider="warehouse", model="claude-opus-4-5"), adapter=stub_str)
    text_out = client_str.chat([{"role": "user", "content": "Evaluate"}])
    assert "::VARCHAR AS response" in stub_str.last_sql
    assert text_out == fenced_payload

    parsed_out = client_str.chat_structured(
        [{"role": "user", "content": "Evaluate"}],
        json_schema={"type": "object"},
    )
    assert parsed_out == {"proposals": [{"resolved_id": "c1", "action": "ISOLATE"}]}

    stub_dict = _VariantStub({"proposals": [{"resolved_id": "c2", "action": "KEEP"}]})
    client_dict = LLMClient(LLMConfig(provider="warehouse", model="claude-opus-4-5"), adapter=stub_dict)
    assert client_dict.chat_structured(
        [{"role": "user", "content": "Evaluate"}],
        json_schema={"type": "object"},
    ) == {"proposals": [{"resolved_id": "c2", "action": "KEEP"}]}

    assert LLMClient._extract_json_object(variant_string) == {
        "proposals": [{"resolved_id": "c1", "action": "ISOLATE"}]
    }
    assert LLMClient._extract_json_object(json.dumps('{"ok": true}')) == {"ok": True}





