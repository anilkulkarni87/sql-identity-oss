"""Platform-native warehouse AI policies and model discovery for sql-identity-oss."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional

from idr_core.llm import list_ollama_models

CLOUD_WAREHOUSE_DIALECTS = frozenset({"databricks", "snowflake", "bigquery"})
CLOUD_WAREHOUSE_PROVIDERS = ("warehouse", "disabled")
FLEXIBLE_PROVIDERS = (
    "ollama",
    "openai",
    "anthropic",
    "gemini",
    "openai_compatible",
    "disabled",
)

DATABRICKS_DEFAULT_MODEL = "system.ai.meta-llama-3-3-70b-instruct"
SNOWFLAKE_DEFAULT_MODEL = "llama3.1-8b"

DATABRICKS_CURATED_MODELS = [
    "system.ai.meta-llama-3-3-70b-instruct",
    "system.ai.gpt-oss-120b",
    "system.ai.llama-4-maverick",
    "system.ai.qwen35-122b-a10b",
    "system.ai.gpt-oss-20b",
    "system.ai.meta-llama-3-1-8b-instruct",
]

SNOWFLAKE_CORTEX_CURATED_MODELS = [
    "llama3.3-70b",
    "llama3.1-70b",
    "llama3.1-8b",
    "claude-3-5-sonnet",
    "mistral-large2",
    "snowflake-arctic",
    "deepseek-r1",
]

BIGQUERY_CURATED_MODELS: List[str] = []

_WAREHOUSE_META: Dict[str, Dict[str, Any]] = {
    "databricks": {
        "platform": "databricks",
        "provider_label": "Databricks Models (ai_query)",
        "title": "AI Assistant — Databricks Models",
        "subtitle": "Executes inside Databricks SQL via ai_query() with zero external data egress",
        "badge": "Databricks Native (Zero Egress)",
        "engine": "ai_query",
        "default_model": DATABRICKS_DEFAULT_MODEL,
        "placeholder": "system.ai.meta-llama-3-3-70b-instruct",
        "hint": "Select a Unity Gateway model service (system.ai.*) or custom serving endpoint.",
        "requires_explicit_model": False,
    },
    "snowflake": {
        "platform": "snowflake",
        "provider_label": "Snowflake Cortex (COMPLETE)",
        "title": "AI Assistant — Snowflake Cortex",
        "subtitle": "Executes inside Snowflake via SNOWFLAKE.CORTEX.COMPLETE() with zero external data egress",
        "badge": "Snowflake Cortex (Zero Egress)",
        "engine": "SNOWFLAKE.CORTEX.COMPLETE",
        "default_model": SNOWFLAKE_DEFAULT_MODEL,
        "placeholder": "llama3.1-8b",
        "hint": "Select a Snowflake Cortex model available in your account region.",
        "requires_explicit_model": False,
    },
    "bigquery": {
        "platform": "bigquery",
        "provider_label": "BigQuery ML / Vertex AI (ML.GENERATE_TEXT)",
        "title": "AI Assistant — BigQuery ML",
        "subtitle": "Executes inside BigQuery via ML.GENERATE_TEXT() with zero external data egress",
        "badge": "BigQuery ML (Zero Egress)",
        "engine": "ML.GENERATE_TEXT",
        "default_model": "",
        "placeholder": "my_project.my_dataset.gemini_flash",
        "hint": "Pick a REMOTE BigQuery ML model or enter `<project>.<dataset>.<model>`.",
        "requires_explicit_model": True,
    },
    "duckdb": {
        "platform": "duckdb",
        "provider_label": "Flexible (Local Ollama & BYOK)",
        "title": "AI Assistant (Local Ollama & BYOK)",
        "subtitle": "Run locally with Ollama for zero data movement, or bring any model key with automatic PII masking",
        "badge": "Flexible Mode",
        "engine": "local_or_byok",
        "default_model": "llama3.2",
        "placeholder": "e.g. llama3.2, gpt-4o-mini",
        "hint": "Local DuckDB supports Ollama and any BYOK cloud provider.",
        "requires_explicit_model": False,
    },
}

_DEFAULT_DISCONNECTED_META: Dict[str, Any] = {
    "platform": None,
    "provider_label": "Flexible (Local Ollama & BYOK)",
    "title": "AI Assistant (Local Ollama & BYOK)",
    "subtitle": "Run locally with Ollama for zero data movement, or bring any model key with automatic PII masking",
    "badge": "Flexible Mode",
    "engine": "local_or_byok",
    "default_model": "llama3.2",
    "placeholder": "e.g. llama3.2, gpt-4o-mini",
    "hint": "Connect a cloud warehouse to bind to its native AI models, or use Ollama / BYOK locally.",
    "requires_explicit_model": False,
}


def normalize_dialect(dialect: Optional[str]) -> Optional[str]:
    """Normalize a warehouse dialect string (or None when disconnected)."""
    raw = (dialect or "").strip().lower()
    return raw or None


def is_cloud_warehouse_dialect(dialect: Optional[str]) -> bool:
    """Return True when the active warehouse enforces platform-native AI models."""
    return normalize_dialect(dialect) in CLOUD_WAREHOUSE_DIALECTS


def allowed_providers_for_dialect(dialect: Optional[str]) -> List[str]:
    """Return the allowed AI provider identifiers for the given warehouse dialect."""
    if is_cloud_warehouse_dialect(dialect):
        return list(CLOUD_WAREHOUSE_PROVIDERS)
    return list(FLEXIBLE_PROVIDERS)


def validate_provider_for_dialect(provider: str, dialect: Optional[str]) -> Optional[str]:
    """Return an error message if provider is disallowed for dialect, else None."""
    norm_dialect = normalize_dialect(dialect)
    norm_prov = (provider or "").strip().lower()
    if is_cloud_warehouse_dialect(norm_dialect) and norm_prov not in ("", "disabled", "none", "warehouse"):
        meta = warehouse_ai_metadata(norm_dialect)
        return (
            f"Connected to {norm_dialect}: AI must use {meta['provider_label']} "
            f"(provider='warehouse') or 'disabled'. "
            "Ollama and BYOK providers are available when connected to local DuckDB."
        )
    return None


def warehouse_ai_metadata(dialect: Optional[str]) -> Dict[str, Any]:
    """Return UI/API display metadata for the active warehouse dialect."""
    norm = normalize_dialect(dialect)
    if norm and norm in _WAREHOUSE_META:
        return dict(_WAREHOUSE_META[norm])
    return dict(_DEFAULT_DISCONNECTED_META)


def _dedupe_preserve(items: List[str]) -> List[str]:
    seen = set()
    out: List[str] = []
    for item in items:
        clean = str(item or "").strip()
        if clean and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out


def _http_get_json(url: str, token: str, timeout: float) -> Any:
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _resolve_databricks_http_creds(conn_config: Optional[Dict[str, Any]]) -> tuple[str, str]:
    cfg = conn_config or {}
    raw_host = (
        cfg.get("server_hostname")
        or cfg.get("host")
        or os.environ.get("DATABRICKS_HOST")
        or os.environ.get("DATABRICKS_SERVER_HOSTNAME")
        or ""
    )
    host = raw_host.strip("'\" \t").replace("https://", "").replace("http://", "").split("/")[0]
    token = (
        cfg.get("access_token")
        or cfg.get("token")
        or os.environ.get("DATABRICKS_TOKEN")
        or os.environ.get("DATABRICKS_ACCESS_TOKEN")
        or os.environ.get("DATABRICKS_PAT")
        or ""
    ).strip("'\" \t")
    if host and not token:
        client_id = (cfg.get("client_id") or os.environ.get("DATABRICKS_CLIENT_ID") or "").strip("'\" \t")
        client_secret = (cfg.get("client_secret") or os.environ.get("DATABRICKS_CLIENT_SECRET") or "").strip("'\" \t")
        if client_id and client_secret:
            try:
                from idr_core.connection_manager import _fetch_databricks_oauth_token

                token = _fetch_databricks_oauth_token(host, client_id, client_secret)
            except Exception:
                token = ""
    return host, token


def _discover_databricks_models(conn_config: Optional[Dict[str, Any]], timeout: float) -> Dict[str, Any]:
    host, token = _resolve_databricks_http_creds(conn_config)
    discovered: List[str] = []
    if host and token:
        try:
            payload = _http_get_json(
                f"https://{host}/api/2.1/unity-catalog/model-services?parent=schemas/system.ai&view=BASIC",
                token,
                timeout,
            )
            services = payload.get("model_services", payload) if isinstance(payload, dict) else payload
            if isinstance(services, list):
                for svc in services:
                    if not isinstance(svc, dict):
                        continue
                    name = str(svc.get("name") or "").strip()
                    if not name:
                        continue
                    if name.startswith("model-services/"):
                        name = name[len("model-services/") :]
                    api_types = svc.get("supported_api_types")
                    if isinstance(api_types, list) and api_types:
                        if "mlflow/v1/chat/completions" not in api_types:
                            continue
                    elif "embedding" in name.lower() or "bge" in name.lower() or "gte" in name.lower():
                        continue
                    discovered.append(name)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError):
            pass

        if not discovered:
            try:
                ep_payload = _http_get_json(f"https://{host}/api/2.0/serving-endpoints", token, timeout)
                endpoints = ep_payload.get("endpoints", ep_payload) if isinstance(ep_payload, dict) else ep_payload
                if isinstance(endpoints, list):
                    for ep in endpoints:
                        if not isinstance(ep, dict):
                            continue
                        ep_name = str(ep.get("name") or "").strip()
                        ready = str((ep.get("state") or {}).get("ready") or "").upper()
                        task = str(ep.get("task") or "").lower()
                        if ep_name and ready == "READY" and (not task or task == "llm/v1/chat"):
                            discovered.append(ep_name)
            except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError):
                pass

    unique_live = sorted(_dedupe_preserve(discovered))
    if unique_live:
        return {
            "platform": "databricks",
            "models": unique_live,
            "source": "live",
            "default_model": DATABRICKS_DEFAULT_MODEL if DATABRICKS_DEFAULT_MODEL in unique_live else unique_live[0],
            "note": f"Discovered {len(unique_live)} chat model(s) from Databricks workspace.",
        }
    return {
        "platform": "databricks",
        "models": list(DATABRICKS_CURATED_MODELS),
        "source": "curated",
        "default_model": DATABRICKS_DEFAULT_MODEL,
        "note": "Showing curated Databricks Foundation Models; ensure ai_query() access on system.ai.*.",
    }


def _discover_snowflake_models(adapter: Any) -> Dict[str, Any]:
    live: List[str] = []
    if adapter is not None and hasattr(adapter, "query"):
        try:
            rows = adapter.query("SHOW MODELS IN SNOWFLAKE.MODELS")
            for row in rows or []:
                if isinstance(row, dict):
                    val = row.get("name") or next((v for v in row.values() if isinstance(v, str) and v.strip()), None)
                elif isinstance(row, (list, tuple)) and row:
                    val = row[0]
                else:
                    val = None
                if val:
                    live.append(str(val).strip())
        except Exception:
            live = []
    if live:
        merged = _dedupe_preserve(live + SNOWFLAKE_CORTEX_CURATED_MODELS)
        return {
            "platform": "snowflake",
            "models": merged,
            "source": "live",
            "default_model": SNOWFLAKE_DEFAULT_MODEL if SNOWFLAKE_DEFAULT_MODEL in merged else merged[0],
            "note": f"Discovered {len(_dedupe_preserve(live))} Cortex model(s) from SNOWFLAKE.MODELS.",
        }
    return {
        "platform": "snowflake",
        "models": list(SNOWFLAKE_CORTEX_CURATED_MODELS),
        "source": "curated",
        "default_model": SNOWFLAKE_DEFAULT_MODEL,
        "note": "Showing standard Snowflake Cortex models available for SNOWFLAKE.CORTEX.COMPLETE().",
    }


def _discover_bigquery_models(adapter: Any) -> Dict[str, Any]:
    discovered: List[str] = []
    project = getattr(adapter, "project", None) if adapter is not None else None
    client = getattr(adapter, "client", None) if adapter is not None else None
    if client is not None and hasattr(client, "list_datasets") and hasattr(client, "list_models") and project:
        try:
            for ds in list(client.list_datasets(project=project))[:25]:
                ds_id = getattr(ds, "dataset_id", None)
                if not ds_id:
                    continue
                for m in client.list_models(f"{project}.{ds_id}"):
                    if str(getattr(m, "model_type", "")).upper() == "REMOTE":
                        m_proj = getattr(m, "project", project) or project
                        m_ds = getattr(m, "dataset_id", ds_id) or ds_id
                        m_id = getattr(m, "model_id", None)
                        if m_id:
                            discovered.append(f"{m_proj}.{m_ds}.{m_id}")
        except Exception:
            discovered = []
    elif adapter is not None and hasattr(adapter, "query") and project:
        location = getattr(adapter, "location", "US") or "US"
        try:
            rows = adapter.query(
                f"SELECT CONCAT(model_catalog, '.', model_schema, '.', model_name) AS model_fqn "
                f"FROM `{project}.region-{location}.INFORMATION_SCHEMA.MODELS` "
                "WHERE model_type = 'REMOTE' LIMIT 50"
            )
            for row in rows or []:
                fqn = row.get("model_fqn") if isinstance(row, dict) else row[0]
                if fqn:
                    discovered.append(str(fqn).strip())
        except Exception:
            discovered = []

    unique = sorted(_dedupe_preserve(discovered))
    if unique:
        return {
            "platform": "bigquery",
            "models": unique,
            "source": "live",
            "default_model": unique[0],
            "note": f"Discovered {len(unique)} REMOTE BigQuery ML model(s) in project {project}.",
        }
    return {
        "platform": "bigquery",
        "models": [],
        "source": "none",
        "default_model": "",
        "note": (
            "No REMOTE BigQuery ML models found. Create one with: "
            "CREATE MODEL `<project>.<dataset>.gemini_flash` REMOTE WITH CONNECTION ... "
            "OPTIONS(endpoint='gemini-2.5-flash')"
        ),
    }


def discover_warehouse_models(
    adapter: Any,
    conn_config: Optional[Dict[str, Any]] = None,
    timeout: float = 5.0,
) -> Dict[str, Any]:
    """Discover available warehouse-native AI models for the active adapter."""
    dialect = normalize_dialect(getattr(adapter, "dialect", None) if adapter is not None else None)
    if dialect == "databricks":
        return _discover_databricks_models(conn_config, timeout=timeout)
    if dialect == "snowflake":
        return _discover_snowflake_models(adapter)
    if dialect == "bigquery":
        return _discover_bigquery_models(adapter)
    if dialect == "duckdb":
        models = list_ollama_models()
        return {
            "platform": "duckdb",
            "models": models,
            "source": "live" if models else "none",
            "default_model": models[0] if models else "llama3.2",
            "note": (
                f"Found {len(models)} local Ollama model(s)."
                if models
                else "Local DuckDB is flexible: use Ollama or any BYOK provider."
            ),
        }
    return {
        "platform": None,
        "models": [],
        "source": "none",
        "default_model": "",
        "note": "Connect a warehouse first.",
    }
