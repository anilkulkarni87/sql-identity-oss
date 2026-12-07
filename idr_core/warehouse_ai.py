"""Platform-native warehouse AI policies and model discovery for sql-identity-oss."""

from __future__ import annotations

import json
import os
import subprocess
import urllib.error
import urllib.parse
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
        "hint": "Select a Unity Gateway model service (system.ai.*, <catalog>.<schema>.<service>) or provider target (<catalog>.<schema>.<service>/<model>).",
        "requires_explicit_model": False,
    },
    "snowflake": {
        "platform": "snowflake",
        "provider_label": "Snowflake Cortex (AI_COMPLETE)",
        "title": "AI Assistant — Snowflake Cortex",
        "subtitle": "Executes inside Snowflake via AI_COMPLETE() with zero external data egress",
        "badge": "Snowflake Cortex (Zero Egress)",
        "engine": "AI_COMPLETE",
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


def _http_post_json(
    url: str, body: Dict[str, Any], headers: Dict[str, str], timeout: float
) -> Dict[str, Any]:
    payload = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="ignore")
        raise RuntimeError(f"Databricks Unity Gateway HTTP {exc.code} from {url}: {detail[:300]}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(f"Failed to reach Databricks Unity Gateway {url}: {exc}") from exc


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
    if host and not token:
        try:
            raw_tok = subprocess.check_output(
                ["databricks", "auth", "token", "--host", f"https://{host}"],
                timeout=5,
                text=True,
                stderr=subprocess.DEVNULL,
            )
            tok_data = json.loads(raw_tok)
            token = str(tok_data.get("access_token") or tok_data.get("token_value") or "").strip()
        except Exception:
            token = ""
    return host, token


def _is_chat_provider_target(api_types: Any, model_name: str) -> bool:
    if isinstance(api_types, list) and api_types:
        lowered = [str(t).lower() for t in api_types]
        return any(
            tok in api_t
            for api_t in lowered
            for tok in ("chat/completions", "messages", "generatecontent", "responses")
        )
    low_m = model_name.lower()
    return not any(tok in low_m for tok in ("embedding", "embed", "whisper", "tts", "dall-e", "image"))


def is_databricks_gateway_model(model: str) -> bool:
    """Return True if model refers to a Unity Gateway model-provider target or custom UC model service."""
    m = (model or "").strip()
    if not m:
        return False
    if "/" in m:
        return True
    return m.count(".") == 2 and not m.lower().startswith("system.ai.")


def call_databricks_unity_gateway(
    model: str,
    messages: List[Dict[str, str]],
    temperature: float = 0.1,
    json_mode: bool = False,
    conn_config: Optional[Dict[str, Any]] = None,
    timeout: float = 90.0,
) -> str:
    """Invoke a Databricks Unity Gateway model service or model provider service over HTTP."""
    host, token = _resolve_databricks_http_creds(conn_config)
    if not host or not token:
        raise RuntimeError(
            "Databricks Unity Gateway calls require an active Databricks host and token or OAuth session."
        )

    clean_model = model.strip()
    if "/" in clean_model:
        service_name, target_model = clean_model.split("/", 1)
        service_name = service_name.strip()
        target_model = target_model.strip()
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "Databricks-Model-Provider-Service": service_name,
        }
        lower_t = target_model.lower()
        if lower_t.startswith("claude-"):
            sys_parts = [m["content"] for m in messages if m.get("role") == "system"]
            chat_msgs = [m for m in messages if m.get("role") != "system"]
            body: Dict[str, Any] = {
                "model": target_model,
                "max_tokens": 4096,
                "temperature": temperature,
                "messages": chat_msgs,
            }
            if sys_parts:
                body["system"] = "\n".join(sys_parts)
            headers["anthropic-version"] = "2023-06-01"
            data = _http_post_json(
                f"https://{host}/ai-gateway/anthropic/v1/messages", body, headers, timeout
            )
            content = data.get("content") or []
            return "".join(b.get("text", "") for b in content if isinstance(b, dict)).strip()

        if lower_t.startswith("gemini-"):
            sys_parts = [m["content"] for m in messages if m.get("role") == "system"]
            contents = [
                {
                    "role": "model" if m.get("role") == "assistant" else "user",
                    "parts": [{"text": m.get("content", "")}],
                }
                for m in messages
                if m.get("role") != "system"
            ]
            body = {
                "contents": contents,
                "generationConfig": {"temperature": temperature},
            }
            if json_mode:
                body["generationConfig"]["responseMimeType"] = "application/json"
            if sys_parts:
                body["systemInstruction"] = {"parts": [{"text": "\n".join(sys_parts)}]}
            enc_model = urllib.parse.quote(target_model, safe="")
            data = _http_post_json(
                f"https://{host}/ai-gateway/gemini/v1beta/models/{enc_model}:generateContent",
                body,
                headers,
                timeout,
            )
            candidates = data.get("candidates") or []
            if not candidates:
                raise RuntimeError(f"Empty candidates in Gemini Unity Gateway response: {data}")
            parts = candidates[0].get("content", {}).get("parts", [])
            return "".join(p.get("text", "") for p in parts if isinstance(p, dict)).strip()

        url = f"https://{host}/ai-gateway/openai/v1/chat/completions"
        req_model = target_model
    else:
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        }
        url = f"https://{host}/ai-gateway/mlflow/v1/chat/completions"
        req_model = clean_model

    body = {"model": req_model, "messages": messages, "temperature": temperature}
    if json_mode:
        body["response_format"] = {"type": "json_object"}
    try:
        data = _http_post_json(url, body, headers, timeout)
    except RuntimeError as exc:
        if json_mode and ("HTTP 400" in str(exc) or "HTTP 422" in str(exc)):
            body.pop("response_format", None)
            data = _http_post_json(url, body, headers, timeout)
        else:
            raise
    choices = data.get("choices") or []
    if not choices:
        raise RuntimeError(f"Empty choices in Unity Gateway response: {data}")
    return str(choices[0].get("message", {}).get("content", "") or "").strip()


def _discover_databricks_models(conn_config: Optional[Dict[str, Any]], timeout: float) -> Dict[str, Any]:
    host, token = _resolve_databricks_http_creds(conn_config)
    discovered_services: List[str] = []
    discovered_custom: List[str] = []
    if host and token:
        try:
            payload = _http_get_json(
                f"https://{host}/api/2.1/unity-catalog/model-services?view=BASIC",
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
                    if name.lower().startswith("system.ai."):
                        discovered_services.append(name)
                    else:
                        discovered_custom.append(name)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError):
            pass

        try:
            prov_payload = _http_get_json(
                f"https://{host}/api/2.1/unity-catalog/model-provider-services",
                token,
                timeout,
            )
            providers = (
                prov_payload.get("model_provider_services", prov_payload)
                if isinstance(prov_payload, dict)
                else prov_payload
            )
            if isinstance(providers, list):
                for svc in providers:
                    if not isinstance(svc, dict):
                        continue
                    svc_name = str(svc.get("name") or "").strip()
                    if svc_name.startswith("model-provider-services/"):
                        svc_name = svc_name[len("model-provider-services/") :]
                    if not svc_name:
                        continue
                    targets = (svc.get("config") or {}).get("targets") or []
                    for tgt in targets:
                        if not isinstance(tgt, dict):
                            continue
                        tgt_model = str(tgt.get("model") or "").strip()
                        if tgt_model and _is_chat_provider_target(tgt.get("native_api_types"), tgt_model):
                            discovered_custom.append(f"{svc_name}/{tgt_model}")
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError):
            pass

        try:
            ep_payload = _http_get_json(f"https://{host}/api/2.0/serving-endpoints", token, timeout)
            endpoints = ep_payload.get("endpoints", ep_payload) if isinstance(ep_payload, dict) else ep_payload
            system_ai_set = {m.lower() for m in discovered_services}
            if isinstance(endpoints, list):
                for ep in endpoints:
                    if not isinstance(ep, dict):
                        continue
                    ep_name = str(ep.get("name") or "").strip()
                    ready = str((ep.get("state") or {}).get("ready") or "").upper()
                    task = str(ep.get("task") or "").lower()
                    if not ep_name or ready != "READY" or (task and task != "llm/v1/chat"):
                        continue
                    if ep_name.lower().startswith("databricks-"):
                        mirror = f"system.ai.{ep_name[len('databricks-'):].lower()}"
                        if mirror in system_ai_set:
                            continue
                    discovered_custom.append(ep_name)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError):
            pass

    custom_sorted = sorted(_dedupe_preserve(discovered_custom))
    system_sorted = sorted(_dedupe_preserve(discovered_services))
    unique_live = _dedupe_preserve(custom_sorted + system_sorted)
    if unique_live:
        custom_note = (
            f" (including {len(custom_sorted)} custom Unity Gateway / serving endpoint(s))"
            if custom_sorted
            else ""
        )
        return {
            "platform": "databricks",
            "models": unique_live,
            "source": "live",
            "default_model": DATABRICKS_DEFAULT_MODEL if DATABRICKS_DEFAULT_MODEL in unique_live else unique_live[0],
            "note": f"Discovered {len(unique_live)} chat model(s) from Databricks workspace{custom_note}.",
        }
    return {
        "platform": "databricks",
        "models": list(DATABRICKS_CURATED_MODELS),
        "source": "curated",
        "default_model": DATABRICKS_DEFAULT_MODEL,
        "note": "Showing curated Databricks Foundation Models; ensure ai_query() access on system.ai.*.",
    }


_SNOWFLAKE_NON_COMPLETION_MARKERS = (
    "embed",
    "rerank",
    "whisper",
    "transcribe",
    "arctic-extract",
    "translate",
    "sentiment",
)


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
                    name = str(val).strip().lower()
                    if name and not any(marker in name for marker in _SNOWFLAKE_NON_COMPLETION_MARKERS):
                        live.append(name)
        except Exception:
            live = []
    if live:
        deduped_live = _dedupe_preserve(live)
        merged = _dedupe_preserve(deduped_live + SNOWFLAKE_CORTEX_CURATED_MODELS)
        return {
            "platform": "snowflake",
            "models": merged,
            "source": "live",
            "default_model": SNOWFLAKE_DEFAULT_MODEL if SNOWFLAKE_DEFAULT_MODEL in merged else merged[0],
            "note": f"Discovered {len(deduped_live)} Cortex completion model(s) from SNOWFLAKE.MODELS.",
        }
    return {
        "platform": "snowflake",
        "models": list(SNOWFLAKE_CORTEX_CURATED_MODELS),
        "source": "curated",
        "default_model": SNOWFLAKE_DEFAULT_MODEL,
        "note": "Showing standard Snowflake Cortex models available for AI_COMPLETE().",
    }


_NON_TEXT_CLOUD_AI_MARKERS = ("VISION", "SPEECH", "TRANSLATE", "NATURAL_LANGUAGE", "DOCUMENT")


def _is_bigquery_generative_model(model_type: Any, remote_info: Any = None) -> bool:
    """Return True if a BigQuery ML model_type / remoteModelInfo represents an LLM / generative model."""
    t = str(model_type or "").strip().upper()
    if (
        t.startswith("REMOTE")
        or t.startswith("CLOUD_AI_LARGE_LANGUAGE_MODEL")
        or "LARGE_LANGUAGE_MODEL" in t
        or t == "OPEN_MODEL"
    ):
        return True
    if remote_info and not any(marker in t for marker in _NON_TEXT_CLOUD_AI_MARKERS):
        return True
    return False


def _discover_bigquery_models(adapter: Any) -> Dict[str, Any]:
    discovered: List[str] = []
    project = getattr(adapter, "project", None) if adapter is not None else None
    client = getattr(adapter, "client", None) if adapter is not None else None
    default_dataset = getattr(adapter, "default_dataset", None) if adapter is not None else None

    if client is not None and hasattr(client, "list_models") and project:
        dataset_ids: List[str] = []
        if default_dataset:
            dataset_ids.append(str(default_dataset))
        if hasattr(client, "list_datasets"):
            try:
                for ds in list(client.list_datasets(project=project))[:25]:
                    ds_id = getattr(ds, "dataset_id", None)
                    if ds_id and ds_id not in dataset_ids:
                        dataset_ids.append(str(ds_id))
            except Exception:
                pass
        for ds_id in dataset_ids:
            try:
                models_iter = client.list_models(f"{project}.{ds_id}")
            except Exception:
                continue
            for m in models_iter or []:
                m_id = getattr(m, "model_id", None)
                if not m_id:
                    continue
                m_type = str(getattr(m, "model_type", "") or "").upper()
                props = getattr(m, "_properties", None) or {}
                remote_info = props.get("remoteModelInfo") or getattr(m, "remote_model_info", None)
                is_remote = _is_bigquery_generative_model(m_type, remote_info)
                if (
                    not is_remote
                    and m_type in ("", "NONE", "MODEL_TYPE_UNSPECIFIED")
                    and hasattr(client, "get_model")
                ):
                    try:
                        ref = getattr(m, "reference", f"{project}.{ds_id}.{m_id}")
                        full_m = client.get_model(ref)
                        full_type = str(getattr(full_m, "model_type", "") or "").upper()
                        full_props = getattr(full_m, "_properties", None) or {}
                        full_remote = full_props.get("remoteModelInfo") or getattr(
                            full_m, "remote_model_info", None
                        )
                        is_remote = _is_bigquery_generative_model(full_type, full_remote)
                    except Exception:
                        pass
                if is_remote:
                    m_proj = getattr(m, "project", project) or project
                    m_ds = getattr(m, "dataset_id", ds_id) or ds_id
                    discovered.append(f"{m_proj}.{m_ds}.{m_id}")

    if not discovered and adapter is not None and hasattr(adapter, "query") and project:
        location = getattr(adapter, "location", "US") or "US"
        info_schemas = []
        if default_dataset:
            info_schemas.append(f"`{project}.{default_dataset}.INFORMATION_SCHEMA.MODELS`")
        info_schemas.append(f"`{project}.region-{location}.INFORMATION_SCHEMA.MODELS`")
        where_clause = (
            "WHERE (UPPER(model_type) LIKE 'REMOTE%' "
            "OR UPPER(model_type) LIKE 'CLOUD_AI_LARGE_LANGUAGE_MODEL%' "
            "OR UPPER(model_type) = 'OPEN_MODEL') LIMIT 50"
        )
        for info_schema in info_schemas:
            try:
                rows = adapter.query(
                    f"SELECT CONCAT(model_catalog, '.', model_schema, '.', model_name) AS model_fqn "
                    f"FROM {info_schema} "
                    f"{where_clause}"
                )
                for row in rows or []:
                    fqn = row.get("model_fqn") if isinstance(row, dict) else row[0]
                    if fqn:
                        discovered.append(str(fqn).strip())
                if discovered:
                    break
            except Exception:
                continue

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
