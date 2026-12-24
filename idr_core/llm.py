"""
Multi-model LLM client and automatic PII masking for sql-identity-oss.

Supports:
- Local Ollama (default: http://localhost:11434/v1)
- OpenAI & any OpenAI-compatible endpoint (vLLM, LM Studio, Azure, Databricks, Groq)
- Anthropic Claude
- Google Gemini

Enforces automatic PII masking whenever the target endpoint is non-local.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from idr_core.pii_governance import (
    assemble_warehouse_prompt,
    mask_pii_payload,  # noqa: F401
    mask_pii_text,
    normalize_mask_sentinels,  # noqa: F401
)

Tuple_Provider_Model = Tuple[str, str]


_METADATA_HOSTS = frozenset(
    {
        "metadata.google.internal",
        "metadata.goog",
        "169.254.169.254",
    }
)


def validate_llm_base_url(provider: str, base_url: Optional[str]) -> Optional[str]:
    """Validate optional custom LLM base_url against scheme and cloud-metadata SSRF targets."""
    raw = (base_url or "").strip()
    if not raw:
        return None
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme.lower() not in ("http", "https"):
        return f"Invalid base_url scheme '{parsed.scheme}': only http and https are permitted."
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return "Invalid base_url: missing hostname."
    if host in _METADATA_HOSTS:
        return f"Blocked base_url host '{host}': cloud metadata endpoints are not allowed."
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_link_local or (ip.is_unspecified and (provider or "").strip().lower() not in ("ollama", "openai_compatible")):
            return f"Blocked base_url address '{host}': link-local/metadata addresses are not allowed."
    except ValueError:
        if host not in ("localhost", "host.docker.internal"):
            try:
                for info in socket.getaddrinfo(host, None):
                    resolved = ipaddress.ip_address(info[4][0])
                    if resolved.is_link_local:
                        return f"Blocked base_url host '{host}': resolves to a link-local/metadata address."
            except OSError:
                pass
    return None


def is_local_endpoint(provider: str, base_url: Optional[str] = None) -> bool:
    """Return True if the configured LLM endpoint runs locally or inside the warehouse perimeter."""
    prov = (provider or "").strip().lower()
    if prov == "warehouse":
        return True
    url = (base_url or "").strip()
    if not url:
        return prov == "ollama"
    parsed = urllib.parse.urlparse(url if "://" in url else f"http://{url}")
    host = (parsed.hostname or "").lower()
    return host in ("localhost", "127.0.0.1", "::1", "0.0.0.0", "host.docker.internal")


_KNOWN_PROVIDER_PREFIXES = {
    "warehouse",
    "ollama",
    "openai",
    "anthropic",
    "gemini",
    "openai_compatible",
}


def infer_provider_from_model(
    model_name: Optional[str], explicit_provider: Optional[str] = None
) -> Tuple_Provider_Model:
    """Resolve (provider, clean_model) from an optional provider and model string (supports 'provider:model')."""
    raw_model = (model_name or "").strip()
    prov = (explicit_provider or "").strip().lower()
    if ":" in raw_model and not prov:
        maybe_prov, rest = raw_model.split(":", 1)
        if maybe_prov.strip().lower() in _KNOWN_PROVIDER_PREFIXES and rest.strip():
            return maybe_prov.strip().lower(), rest.strip()
    if prov:
        return prov, raw_model
    lower = raw_model.lower()
    if lower.startswith("claude-"):
        return "anthropic", raw_model
    if lower.startswith(("gpt-", "o1", "o3", "o4", "chatgpt-")):
        return "openai", raw_model
    if lower.startswith("gemini-"):
        return "gemini", raw_model
    return "", raw_model


def api_key_for_provider(provider: str) -> Optional[str]:
    """Look up the environment API key matching a specific LLM provider."""
    prov = (provider or "").strip().lower()
    env_prov = os.environ.get("IDR_LLM_PROVIDER", "").strip().lower()
    generic_key = os.environ.get("IDR_LLM_API_KEY", "").strip() or None
    if prov == "openai":
        return os.environ.get("OPENAI_API_KEY", "").strip() or (
            generic_key if env_prov in ("", "openai") else None
        )
    if prov == "anthropic":
        return os.environ.get("ANTHROPIC_API_KEY", "").strip() or (
            generic_key if env_prov in ("", "anthropic") else None
        )
    if prov == "gemini":
        return (
            os.environ.get("GEMINI_API_KEY", "").strip()
            or os.environ.get("GOOGLE_API_KEY", "").strip()
            or (generic_key if env_prov in ("", "gemini") else None)
        )
    if prov == "openai_compatible":
        return generic_key or os.environ.get("OPENAI_API_KEY", "").strip() or None
    return generic_key if env_prov == prov else None


def _ollama_root_url(base_url: Optional[str]) -> str:
    raw = (base_url or "http://localhost:11434").strip().rstrip("/")
    if raw.endswith("/v1"):
        raw = raw[:-3]
    return raw


def list_ollama_models(base_url: Optional[str] = None, timeout: float = 2.5) -> List[str]:
    """Query local Ollama `/api/tags` to list available models."""
    root = _ollama_root_url(base_url)
    if validate_llm_base_url("ollama", root):
        return []
    req = urllib.request.Request(f"{root}/api/tags", method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return [m["name"] for m in data.get("models", []) if isinstance(m, dict) and m.get("name")]
    except Exception:
        return []


@dataclass
class LLMConfig:
    provider: str = "disabled"
    model: str = ""
    base_url: Optional[str] = None
    api_key: Optional[str] = None
    mask_pii: Optional[bool] = None
    timeout: float = 90.0

    @property
    def is_enabled(self) -> bool:
        return self.provider.strip().lower() not in ("", "disabled", "none")

    @property
    def is_local(self) -> bool:
        return is_local_endpoint(self.provider, self.base_url)

    @property
    def effective_mask_pii(self) -> bool:
        if not self.is_local:
            return True
        if self.mask_pii is not None:
            return bool(self.mask_pii)
        return False

    def resolved_base_url(self) -> str:
        prov = self.provider.strip().lower()
        if self.base_url and self.base_url.strip():
            return self.base_url.strip().rstrip("/")
        if prov == "ollama":
            return "http://localhost:11434/v1"
        if prov == "openai":
            return "https://api.openai.com/v1"
        if prov == "anthropic":
            return "https://api.anthropic.com/v1"
        if prov == "gemini":
            return "https://generativelanguage.googleapis.com/v1beta"
        return ""

    def resolved_model(self, dialect: Optional[str] = None) -> str:
        if self.model and self.model.strip():
            return self.model.strip()
        prov = self.provider.strip().lower()
        if prov == "warehouse":
            d = (dialect or "duckdb").strip().lower()
            wh_defaults = {
                "snowflake": "llama3.1-8b",
                "databricks": "system.ai.meta-llama-3-3-70b-instruct",
                "bigquery": "",
                "duckdb": "llama3.2",
            }
            return wh_defaults.get(d, "llama3.2")
        defaults = {
            "ollama": "llama3.2",
            "openai": "gpt-4o-mini",
            "anthropic": "claude-3-5-sonnet-latest",
            "gemini": "gemini-2.0-flash",
        }
        return defaults.get(prov, "llama3.2")

    @classmethod
    def from_env(cls) -> "LLMConfig":
        raw_provider = os.environ.get("IDR_LLM_PROVIDER", "").strip().lower()
        model = os.environ.get("IDR_LLM_MODEL", "").strip()
        base_url = os.environ.get("IDR_LLM_BASE_URL", "").strip() or None
        api_key = os.environ.get("IDR_LLM_API_KEY", "").strip() or None

        openai_key = os.environ.get("OPENAI_API_KEY", "").strip() or None
        anthropic_key = os.environ.get("ANTHROPIC_API_KEY", "").strip() or None
        gemini_key = (
            os.environ.get("GEMINI_API_KEY", "").strip()
            or os.environ.get("GOOGLE_API_KEY", "").strip()
            or None
        )

        if raw_provider:
            provider = raw_provider
        elif openai_key:
            provider = "openai"
        elif anthropic_key:
            provider = "anthropic"
        elif gemini_key:
            provider = "gemini"
        else:
            provider = "disabled"

        if not api_key:
            if provider == "openai":
                api_key = openai_key
            elif provider == "anthropic":
                api_key = anthropic_key
            elif provider == "gemini":
                api_key = gemini_key

        raw_mask = os.environ.get("IDR_LLM_MASK_PII", "").strip().lower()
        mask_pii: Optional[bool] = None
        if raw_mask in ("1", "true", "yes"):
            mask_pii = True
        elif raw_mask in ("0", "false", "no"):
            mask_pii = False
        return cls(
            provider=provider,
            model=model,
            base_url=base_url,
            api_key=api_key,
            mask_pii=mask_pii,
        )

    def to_public_dict(self, dialect: Optional[str] = None) -> Dict[str, Any]:
        """Return safe config representation without exposing the raw API key."""
        return {
            "provider": self.provider,
            "enabled": self.is_enabled,
            "model": self.resolved_model(dialect=dialect) if self.is_enabled else "",
            "base_url": self.resolved_base_url() if self.is_enabled else "",
            "has_api_key": bool(self.api_key),
            "is_local": self.is_local,
            "mask_pii": self.effective_mask_pii,
        }


def _escape_bigquery_string(text: str) -> str:
    """Escape a Python string for BigQuery Standard SQL single-quoted literals."""
    return (
        text.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
        .replace("\t", "\\t")
    )


class LLMClient:
    """Thin multi-provider chat client with automatic PII masking and warehouse-native AI."""

    def __init__(self, config: Optional[LLMConfig] = None, adapter: Any = None):
        self.config = config or LLMConfig.from_env()
        self.adapter = adapter

    def preview_prompt(
        self,
        messages: List[Dict[str, str]],
        json_mode: bool = False,
        normalize_sentinels: bool = True,
    ) -> Dict[str, Any]:
        """Assemble and return the exact redacted prompt text + SHA-256 without invoking any LLM."""
        dialect = getattr(self.adapter, "dialect", "duckdb") if self.adapter is not None else "duckdb"
        assembled = assemble_warehouse_prompt(
            messages,
            json_mode=json_mode,
            mask_pii=self.config.effective_mask_pii,
            normalize_sentinels=normalize_sentinels,
        )
        assembled["provider"] = self.config.provider
        assembled["model"] = self.config.resolved_model(dialect=dialect)
        assembled["dialect"] = dialect
        return assembled

    def chat(
        self,
        messages: List[Dict[str, str]],
        temperature: float = 0.1,
        json_mode: bool = False,
    ) -> str:
        if not self.config.is_enabled:
            raise RuntimeError(
                "AI assistant is disabled. Set IDR_LLM_PROVIDER (e.g. 'ollama', 'warehouse', or 'openai') or configure in UI Settings."
            )

        prov = self.config.provider.strip().lower()
        dialect = getattr(self.adapter, "dialect", "duckdb") if self.adapter is not None else "duckdb"
        model = self.config.resolved_model(dialect=dialect)
        base_url = self.config.resolved_base_url()

        safe_messages = (
            assemble_warehouse_prompt(
                messages,
                json_mode=False,
                mask_pii=True,
                normalize_sentinels=True,
            )["messages"]
            if self.config.effective_mask_pii
            else messages
        )

        if prov == "warehouse":
            return self._call_warehouse(model, safe_messages, temperature, json_mode)
        if prov in ("ollama", "openai", "openai_compatible"):
            return self._call_openai_compatible(base_url, model, safe_messages, temperature, json_mode)
        if prov == "anthropic":
            return self._call_anthropic(base_url, model, safe_messages, temperature)
        if prov == "gemini":
            return self._call_gemini(base_url, model, safe_messages, temperature, json_mode)
        raise ValueError(f"Unsupported LLM provider: '{self.config.provider}'")

    def _call_warehouse(
        self,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float,
        json_mode: bool,
    ) -> str:
        """Invoke warehouse-native SQL AI functions (Snowflake Cortex, Databricks ai_query, BigQuery ML, or DuckDB -> local Ollama)."""
        if self.adapter is None:
            raise RuntimeError(
                "Warehouse-native AI provider requires an active warehouse connection."
            )
        dialect = str(getattr(self.adapter, "dialect", "duckdb") or "duckdb").strip().lower()
        if dialect == "duckdb":
            ollama_url = self.config.base_url or "http://localhost:11434/v1"
            return self._call_openai_compatible(
                ollama_url.rstrip("/"), model or "llama3.2", messages, temperature, json_mode
            )

        full_prompt = assemble_warehouse_prompt(
            messages,
            json_mode=json_mode,
            mask_pii=False,
            normalize_sentinels=False,
        )["prompt_text"]
        escaped_prompt = full_prompt.replace("\\", "\\\\").replace("'", "''")
        escaped_model = (model or "").strip().replace("\\", "\\\\").replace("'", "''")

        if dialect == "snowflake":
            from idr_core.warehouse_ai import (
                format_snowflake_ai_error,
                unwrap_snowflake_ai_response,
            )

            sf_prompt = full_prompt.replace("\\", "\\\\").replace("'", "''")
            try:
                try:
                    rows = self.adapter.query(
                        f"SELECT AI_COMPLETE('{escaped_model}', '{sf_prompt}')::VARCHAR AS response"
                    )
                except Exception as exc:
                    err_msg = str(exc).lower()
                    if "unknown function" in err_msg or "does not exist" in err_msg:
                        rows = self.adapter.query(
                            f"SELECT SNOWFLAKE.CORTEX.COMPLETE('{escaped_model}', '{sf_prompt}') AS response"
                        )
                    else:
                        raise
            except Exception as exc:
                raise RuntimeError(format_snowflake_ai_error(exc)) from exc
            if not rows:
                return ""
            first = rows[0]
            if isinstance(first, dict):
                val = first.get("response") if "response" in first else first.get("RESPONSE")
            else:
                val = first[0]
            return unwrap_snowflake_ai_response(val)
        elif dialect == "databricks":
            from idr_core.warehouse_ai import (
                call_databricks_unity_gateway,
                is_databricks_gateway_model,
            )

            raw_model = (model or "").strip()
            if is_databricks_gateway_model(raw_model):
                return call_databricks_unity_gateway(
                    raw_model,
                    messages,
                    temperature=temperature,
                    json_mode=json_mode,
                    conn_config=getattr(self.adapter, "_conn_config", None),
                    timeout=self.config.timeout,
                )
            if json_mode:
                structured_sql = (
                    f"SELECT ai_query('{escaped_model}', '{escaped_prompt}', "
                    f"responseFormat => '{{\"type\":\"json_object\"}}', "
                    f"modelParameters => named_struct('temperature', CAST({float(temperature)} AS DOUBLE))) AS response"
                )
                try:
                    rows = self.adapter.query(structured_sql)
                except Exception:
                    rows = self.adapter.query(
                        f"SELECT ai_query('{escaped_model}', '{escaped_prompt}') AS response"
                    )
                if not rows:
                    return ""
                first = rows[0]
                val = first.get("response") if isinstance(first, dict) else first[0]
                return str(val or "").strip()
            sql = f"SELECT ai_query('{escaped_model}', '{escaped_prompt}') AS response"
        elif dialect == "bigquery":
            safe_bq_model = (model or "").strip().strip("`").strip()
            if not safe_bq_model:
                raise RuntimeError(
                    "BigQuery warehouse-native AI requires a remote model FQN in 'model' "
                    "(e.g. `my_project.my_dataset.gemini_flash`)."
                )
            if "`" in safe_bq_model or ";" in safe_bq_model:
                raise RuntimeError("Invalid BigQuery model identifier.")
            bq_prompt = _escape_bigquery_string(full_prompt)
            base_sql = (
                f"SELECT ml_generate_text_llm_result AS response, ml_generate_text_status AS status "
                f"FROM ML.GENERATE_TEXT(MODEL `{safe_bq_model}`, "
                f"(SELECT '{bq_prompt}' AS prompt), "
                f"STRUCT({float(temperature)} AS temperature, TRUE AS flatten_json_output))"
            )
            if json_mode:
                structured_sql = (
                    f"SELECT ml_generate_text_llm_result AS response, ml_generate_text_status AS status "
                    f"FROM ML.GENERATE_TEXT(MODEL `{safe_bq_model}`, "
                    f"(SELECT '{bq_prompt}' AS prompt), "
                    f"STRUCT({float(temperature)} AS temperature, TRUE AS flatten_json_output, 4096 AS max_output_tokens))"
                )
                try:
                    rows = self.adapter.query(structured_sql)
                except Exception:
                    rows = self.adapter.query(base_sql)
            else:
                rows = self.adapter.query(base_sql)
            if not rows:
                return ""
            first = rows[0]
            if isinstance(first, dict):
                val = first.get("response")
                bq_status = str(first.get("status") or "").strip()
            else:
                val = first[0]
                bq_status = str(first[1] or "").strip() if len(first) > 1 else ""
            if (val is None or not str(val).strip()) and bq_status:
                raise RuntimeError(f"BigQuery ML.GENERATE_TEXT error: {bq_status}")
            return str(val or "").strip()
        else:
            raise RuntimeError(f"Warehouse-native AI is not supported for dialect '{dialect}'.")

        rows = self.adapter.query(sql)
        if not rows:
            return ""
        first = rows[0]
        val = first.get("response") if isinstance(first, dict) else first[0]
        return str(val or "").strip()

    def _post_json(self, url: str, body: Dict[str, Any], headers: Dict[str, str]) -> Dict[str, Any]:
        class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, hdrs, newurl):
                raise RuntimeError("HTTP redirects are not allowed for LLM endpoints")

        safe_url = url.split("?", 1)[0]
        payload = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
        opener = urllib.request.build_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=self.config.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="ignore")
            raise RuntimeError(f"LLM HTTP {exc.code} from {safe_url}: {detail[:300]}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeError(f"Failed to reach LLM endpoint {safe_url}: {exc}") from exc

    def _call_openai_compatible(
        self,
        base_url: str,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float,
        json_mode: bool,
    ) -> str:
        url = f"{base_url}/chat/completions"
        headers = {"Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        body: Dict[str, Any] = {
            "model": model,
            "messages": messages,
            "temperature": temperature,
        }
        if json_mode:
            body["response_format"] = {"type": "json_object"}
        data = self._post_json(url, body, headers)
        choices = data.get("choices") or []
        if not choices:
            raise RuntimeError(f"Empty choices in LLM response: {data}")
        return choices[0].get("message", {}).get("content", "")

    def _call_anthropic(
        self,
        base_url: str,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float,
    ) -> str:
        if not self.config.api_key:
            raise RuntimeError("Anthropic provider requires an API key.")
        system_parts = [m["content"] for m in messages if m["role"] == "system"]
        chat_msgs = [m for m in messages if m["role"] != "system"]
        body: Dict[str, Any] = {
            "model": model,
            "max_tokens": 1500,
            "temperature": temperature,
            "messages": chat_msgs,
        }
        if system_parts:
            body["system"] = "\n".join(system_parts)
        headers = {
            "Content-Type": "application/json",
            "x-api-key": self.config.api_key,
            "anthropic-version": "2023-06-01",
        }
        data = self._post_json(f"{base_url}/messages", body, headers)
        content = data.get("content") or []
        return "".join(block.get("text", "") for block in content if isinstance(block, dict))

    def _call_gemini(
        self,
        base_url: str,
        model: str,
        messages: List[Dict[str, str]],
        temperature: float,
        json_mode: bool,
    ) -> str:
        if not self.config.api_key:
            raise RuntimeError("Gemini provider requires an API key.")
        system_parts = [m["content"] for m in messages if m["role"] == "system"]
        contents = [
            {
                "role": "model" if m["role"] == "assistant" else "user",
                "parts": [{"text": m["content"]}],
            }
            for m in messages
            if m["role"] != "system"
        ]
        body: Dict[str, Any] = {
            "contents": contents,
            "generationConfig": {"temperature": temperature},
        }
        if json_mode:
            body["generationConfig"]["responseMimeType"] = "application/json"
        if system_parts:
            body["systemInstruction"] = {"parts": [{"text": "\n".join(system_parts)}]}
        url = f"{base_url}/models/{model}:generateContent"
        headers = {
            "Content-Type": "application/json",
            "x-goog-api-key": self.config.api_key,
        }
        data = self._post_json(url, body, headers)
        candidates = data.get("candidates") or []
        if not candidates:
            raise RuntimeError(f"Empty candidates in Gemini response: {data}")
        parts = candidates[0].get("content", {}).get("parts", [])
        return "".join(p.get("text", "") for p in parts if isinstance(p, dict))

    @staticmethod
    def _extract_json_object(raw: str) -> Dict[str, Any]:
        """Extract a JSON object from raw text, handling markdown fences or wrapper prose."""
        text = (raw or "").strip()
        if not text:
            raise ValueError("LLM returned empty response")
        # Direct parse (unwrapping double-encoded JSON strings from e.g. Snowflake VARIANT)
        try:
            parsed = json.loads(text)
            if isinstance(parsed, str):
                text = parsed.strip()
                parsed = json.loads(text)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
        # Strip ```json ... ``` fences
        fence_match = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL | re.IGNORECASE)
        if fence_match:
            parsed = json.loads(fence_match.group(1))
            if isinstance(parsed, dict):
                return parsed
        # Balanced brace extraction from first '{' to last '}'
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end > start:
            parsed = json.loads(text[start : end + 1])
            if isinstance(parsed, dict):
                return parsed
        raise ValueError(f"Could not parse JSON object from LLM response: {text[:300]}")

    def chat_structured(
        self,
        messages: List[Dict[str, str]],
        json_schema: Dict[str, Any],
        schema_name: str = "structured_output",
        temperature: float = 0.0,
        max_tokens: int = 4096,
    ) -> Dict[str, Any]:
        """
        Invoke the configured LLM with provider-native structured JSON Schema enforcement.

        - Ollama: native `/api/chat` with `format: <json_schema>` (grammar-constrained decoding)
        - OpenAI / vLLM / OpenAI-compatible: `response_format: {type: json_schema, ...}` with
          graceful fallback to `json_object`
        - Anthropic: forced `tool_use` with `input_schema: <json_schema>`
        - Gemini: `responseMimeType: application/json`
        """
        if not self.config.is_enabled:
            raise RuntimeError(
                "AI assistant is disabled. Set IDR_LLM_PROVIDER (e.g. 'ollama') or configure in UI Settings."
            )

        prov = self.config.provider.strip().lower()
        dialect = getattr(self.adapter, "dialect", "duckdb") if self.adapter is not None else "duckdb"
        model = self.config.resolved_model(dialect=dialect)
        base_url = self.config.resolved_base_url()

        safe_messages = messages
        if self.config.effective_mask_pii:
            safe_messages = [
                {"role": m["role"], "content": mask_pii_text(m["content"])} for m in messages
            ]

        if prov == "warehouse" and str(dialect).strip().lower() != "duckdb":
            schema_instruction = (
                "Return a single valid JSON object strictly conforming to this JSON Schema "
                "(no markdown prose or explanations):\n" + json.dumps(json_schema)
            )
            wh_messages = list(safe_messages) + [{"role": "system", "content": schema_instruction}]
            raw = self._call_warehouse(model, wh_messages, temperature, json_mode=True)
            return self._extract_json_object(raw)

        if prov == "ollama" or (prov == "warehouse" and str(dialect).strip().lower() == "duckdb"):
            num_ctx = int(os.environ.get("IDR_OLLAMA_NUM_CTX", "16384") or "16384")
            ollama_base = base_url or "http://localhost:11434/v1"
            root = _ollama_root_url(ollama_base)
            body = {
                "model": model or "llama3.2",
                "messages": safe_messages,
                "stream": False,
                "format": json_schema,
                "options": {
                    "temperature": temperature,
                    "num_predict": min(int(max_tokens), 3072),
                    "num_ctx": num_ctx,
                },
            }
            try:
                data = self._post_json(f"{root}/api/chat", body, {"Content-Type": "application/json"})
                raw = (data.get("message") or {}).get("content", "")
                return self._extract_json_object(raw)
            except RuntimeError as exc:
                # Only fall back to OpenAI-compatible endpoint if server rejects /api/chat schema (not on timeouts)
                err_str = str(exc)
                if any(code in err_str for code in ("HTTP 400", "HTTP 404", "HTTP 405", "HTTP 422")):
                    raw = self._call_openai_compatible(
                        ollama_base, model or "llama3.2", safe_messages, temperature, json_mode=True
                    )
                    return self._extract_json_object(raw)
                raise

        if prov in ("openai", "openai_compatible"):
            url = f"{base_url}/chat/completions"
            headers = {"Content-Type": "application/json"}
            if self.config.api_key:
                headers["Authorization"] = f"Bearer {self.config.api_key}"
            body = {
                "model": model,
                "messages": safe_messages,
                "temperature": temperature,
                "max_tokens": max_tokens,
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {
                        "name": schema_name,
                        "schema": json_schema,
                        "strict": False,
                    },
                },
            }
            try:
                data = self._post_json(url, body, headers)
                choices = data.get("choices") or []
                raw = choices[0].get("message", {}).get("content", "") if choices else ""
                return self._extract_json_object(raw)
            except RuntimeError as exc:
                # Some OpenAI-compatible servers only support json_object
                if "HTTP 400" in str(exc) or "HTTP 422" in str(exc):
                    raw = self._call_openai_compatible(base_url, model, safe_messages, temperature, json_mode=True)
                    return self._extract_json_object(raw)
                raise

        if prov == "anthropic":
            if not self.config.api_key:
                raise RuntimeError("Anthropic provider requires an API key.")
            system_parts = [m["content"] for m in safe_messages if m["role"] == "system"]
            chat_msgs = [m for m in safe_messages if m["role"] != "system"]
            body = {
                "model": model,
                "max_tokens": max_tokens,
                "temperature": temperature,
                "messages": chat_msgs,
                "tools": [
                    {
                        "name": schema_name,
                        "description": "Return the structured JSON output matching the schema.",
                        "input_schema": json_schema,
                    }
                ],
                "tool_choice": {"type": "tool", "name": schema_name},
            }
            if system_parts:
                body["system"] = "\n".join(system_parts)
            headers = {
                "Content-Type": "application/json",
                "x-api-key": self.config.api_key,
                "anthropic-version": "2023-06-01",
            }
            data = self._post_json(f"{base_url}/messages", body, headers)
            for block in data.get("content") or []:
                if isinstance(block, dict) and block.get("type") == "tool_use" and isinstance(block.get("input"), dict):
                    return block["input"]
            raw = "".join(
                block.get("text", "") for block in (data.get("content") or []) if isinstance(block, dict)
            )
            return self._extract_json_object(raw)

        if prov == "gemini":
            raw = self._call_gemini(base_url, model, safe_messages, temperature, json_mode=True)
            return self._extract_json_object(raw)

        raise ValueError(f"Unsupported LLM provider: '{self.config.provider}'")

