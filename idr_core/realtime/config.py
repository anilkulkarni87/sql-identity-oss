"""Configuration schema and environment resolution for opt-in real-time IDR."""

from __future__ import annotations

import json
import os
from typing import Any, Dict, Mapping, Optional
from urllib.parse import urlsplit, urlunsplit

from pydantic import BaseModel, Field

from ..config.validators import validate_fqn, validate_identifier

_TRUE_VALUES = {"1", "true", "yes", "on"}
_FALSE_VALUES = {"0", "false", "no", "off"}


def _parse_bool_env(raw: Optional[str]) -> Optional[bool]:
    if raw is None or not str(raw).strip():
        return None
    low = str(raw).strip().lower()
    if low in _TRUE_VALUES:
        return True
    if low in _FALSE_VALUES:
        return False
    return None


def _redact_url_secret(url: Optional[str]) -> Optional[str]:
    """Redact username/password credentials from a DSN or Redis URL for status output."""
    if not url:
        return None
    raw = str(url).strip()
    if "://" not in raw:
        return "<redacted>"
    parts = urlsplit(raw)
    if parts.password is None:
        return raw
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    port = f":{parts.port}" if parts.port else ""
    user = f"{parts.username}:***@" if parts.username else "***@"
    return urlunsplit((parts.scheme, f"{user}{host}{port}", parts.path, parts.query, parts.fragment))


class RealtimeConfig(BaseModel):
    """Opt-in configuration persisted under `idr_meta.config_extension['realtime']`."""

    enabled: bool = False
    backend: str = "sqlite"
    sqlite_path: str = ".idr_realtime/serving.db"
    dsn: Optional[str] = None
    dsn_env: str = "IDR_REALTIME_DSN"
    redis_url: Optional[str] = None
    redis_url_env: str = "IDR_REALTIME_REDIS_URL"
    redis_prefix: str = "idr:rt"
    postgres_schema: str = "idr_realtime"
    sync_batch_size: int = Field(default=50000, ge=1, le=500000)
    auto_sync_after_run: bool = False
    include_golden_profiles: bool = True
    write_back_table: Optional[str] = None
    max_provisional_ttl_seconds: int = Field(default=86400, ge=60)

    def resolved_dsn(self) -> Optional[str]:
        """Resolve Postgres DSN from env var (preferred) or inline field."""
        env_val = os.getenv(self.dsn_env) if self.dsn_env else None
        return (env_val or self.dsn or "").strip() or None

    def resolved_redis_url(self) -> Optional[str]:
        """Resolve Redis URL from env var (preferred) or inline field."""
        env_val = os.getenv(self.redis_url_env) if self.redis_url_env else None
        return (env_val or self.redis_url or "").strip() or None

    def validate_targets(self) -> "RealtimeConfig":
        """Validate SQL identifier/FQN fields before DDL or queries."""
        validate_identifier(self.postgres_schema, "realtime.postgres_schema")
        if self.write_back_table:
            validate_fqn(self.write_back_table, "realtime.write_back_table")
        return self

    def redacted_dict(self) -> Dict[str, Any]:
        """Return a safe dictionary representation with connection credentials masked."""
        data = self.model_dump()
        data["dsn"] = _redact_url_secret(self.resolved_dsn())
        data["redis_url"] = _redact_url_secret(self.resolved_redis_url())
        return data


def resolve_realtime_config(
    adapter: Any = None,
    override: Optional[Mapping[str, Any] | RealtimeConfig] = None,
) -> RealtimeConfig:
    """
    Resolve effective `RealtimeConfig` from:
    1. `idr_meta.config_extension['realtime']` (if `adapter` is provided)
    2. Environment variables (`IDR_REALTIME_*`)
    3. Explicit `override` dict or `RealtimeConfig` instance
    """
    if isinstance(override, RealtimeConfig):
        return override

    merged: Dict[str, Any] = {}
    if adapter is not None:
        try:
            if adapter.table_exists("idr_meta.config_extension"):
                rows = adapter.query(
                    "SELECT value_json FROM idr_meta.config_extension WHERE extension_key = 'realtime'"
                )
                if rows and rows[0].get("value_json"):
                    parsed = json.loads(rows[0]["value_json"])
                    if isinstance(parsed, dict):
                        merged.update(parsed)
        except Exception:
            pass

    env_enabled = _parse_bool_env(os.getenv("IDR_REALTIME_ENABLED"))
    if env_enabled is not None:
        merged["enabled"] = env_enabled
    if os.getenv("IDR_REALTIME_BACKEND"):
        merged["backend"] = os.environ["IDR_REALTIME_BACKEND"].strip().lower()
    if os.getenv("IDR_REALTIME_SQLITE_PATH"):
        merged["sqlite_path"] = os.environ["IDR_REALTIME_SQLITE_PATH"].strip()
    if os.getenv("IDR_REALTIME_WRITE_BACK_TABLE"):
        merged["write_back_table"] = os.environ["IDR_REALTIME_WRITE_BACK_TABLE"].strip()
    if os.getenv("IDR_REALTIME_POSTGRES_SCHEMA"):
        merged["postgres_schema"] = os.environ["IDR_REALTIME_POSTGRES_SCHEMA"].strip()
    if os.getenv("IDR_REALTIME_REDIS_PREFIX"):
        merged["redis_prefix"] = os.environ["IDR_REALTIME_REDIS_PREFIX"].strip()
    env_auto_sync = _parse_bool_env(os.getenv("IDR_REALTIME_AUTO_SYNC"))
    if env_auto_sync is not None:
        merged["auto_sync_after_run"] = env_auto_sync

    if isinstance(override, Mapping):
        merged.update({k: v for k, v in override.items() if v is not None})

    # Normalize backend casing without stripping custom plugin names unnecessarily
    if "backend" in merged and merged["backend"]:
        merged["backend"] = str(merged["backend"]).strip().lower()

    return RealtimeConfig.model_validate(merged)
