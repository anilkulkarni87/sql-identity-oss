"""Opt-in FastAPI router for scalable real-time identity resolution."""

from __future__ import annotations

import os
import threading
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from idr_core.pii_governance import mask_pii_payload
from idr_core.realtime import RealtimeIdentityEngine, resolve_realtime_config

from ..dependencies import (
    get_current_user,
    require_write_access,
)
from .setup import _require_user_adapter

router = APIRouter(prefix="/api/realtime", tags=["realtime"])

_ENGINE_CACHE: Dict[str, RealtimeIdentityEngine] = {}
_ENGINE_LOCK = threading.RLock()


class RealtimeResolveRequest(BaseModel):
    entity_key: str
    identifiers: Dict[str, Any] = Field(default_factory=dict)
    entity_kind: Optional[str] = None
    issuers: Optional[Dict[str, str]] = None
    attributes: Optional[Dict[str, Any]] = None
    update_index: bool = True
    include_profile: bool = True


class RealtimeBatchRequest(BaseModel):
    items: List[RealtimeResolveRequest] = Field(..., max_length=100)
    update_index: bool = True
    include_profile: bool = True


class RealtimeSyncRequest(BaseModel):
    full: bool = False


def invalidate_realtime_engine(user_key: str) -> None:
    """Refresh or drop cached `RealtimeIdentityEngine` after config save or pipeline run."""
    with _ENGINE_LOCK:
        engine = _ENGINE_CACHE.pop(user_key, None)
        if engine is not None:
            try:
                engine.close()
            except Exception:
                pass


def _should_mask_pii() -> bool:
    return os.getenv("IDR_PII_ACCESS", "masked").strip().lower() != "full"


def _mask_result_dict(data: Dict[str, Any]) -> Dict[str, Any]:
    if not _should_mask_pii():
        return data
    masked = dict(data)
    if masked.get("canonicalized_identifiers"):
        masked["canonicalized_identifiers"] = mask_pii_payload(masked["canonicalized_identifiers"])
    if masked.get("golden_profile"):
        masked["golden_profile"] = mask_pii_payload(masked["golden_profile"])
    return masked


def _get_enabled_engine(user_key: str, adapter: Any) -> RealtimeIdentityEngine:
    cfg = resolve_realtime_config(adapter)
    if not cfg.enabled:
        raise HTTPException(
            status_code=503,
            detail=(
                "Real-time resolution is disabled. Enable it via realtime.enabled=true "
                "in config or IDR_REALTIME_ENABLED=1."
            ),
        )
    with _ENGINE_LOCK:
        existing = _ENGINE_CACHE.get(user_key)
        if existing is not None and existing.adapter is adapter and existing.config == cfg:
            return existing
        if existing is not None:
            try:
                existing.close()
            except Exception:
                pass
        engine = RealtimeIdentityEngine(adapter=adapter, config=cfg)
        _ENGINE_CACHE[user_key] = engine
        return engine


@router.get("/status")
def realtime_status(current_user: Dict[str, Any] = Depends(get_current_user)):
    """Return real-time engine status (returns `enabled: false` cleanly when disabled)."""
    adapter, user_key = _require_user_adapter(current_user)
    cfg = resolve_realtime_config(adapter)
    if not cfg.enabled:
        return {"enabled": False, "config": cfg.redacted_dict()}
    engine = _get_enabled_engine(user_key, adapter)
    return engine.get_status()


@router.post("/resolve")
def realtime_resolve(
    request: RealtimeResolveRequest,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Resolve a single entity against the configured `ServingStore`."""
    if request.update_index:
        require_write_access(current_user)
    adapter, user_key = _require_user_adapter(current_user)
    engine = _get_enabled_engine(user_key, adapter)
    try:
        res = engine.resolve(
            entity_key=request.entity_key,
            identifiers=request.identifiers,
            entity_kind=request.entity_kind,
            issuers=request.issuers,
            attributes=request.attributes,
            update_index=request.update_index,
            include_profile=request.include_profile,
        )
        return _mask_result_dict(res.to_dict())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/resolve/batch")
def realtime_resolve_batch(
    request: RealtimeBatchRequest,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Resolve up to 100 entities in one request against the `ServingStore`."""
    if request.update_index:
        require_write_access(current_user)
    adapter, user_key = _require_user_adapter(current_user)
    engine = _get_enabled_engine(user_key, adapter)
    try:
        results = engine.resolve_batch(
            [item.model_dump() for item in request.items],
            update_index=request.update_index,
            include_profile=request.include_profile,
        )
        return {
            "count": len(results),
            "results": [_mask_result_dict(r.to_dict()) for r in results],
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/sync")
def realtime_sync(
    request: RealtimeSyncRequest,
    current_user: Dict[str, Any] = Depends(require_write_access),
):
    """Trigger chunked keyset full bootstrap or O(Δ) incremental sync from warehouse."""
    adapter, user_key = _require_user_adapter(current_user)
    engine = _get_enabled_engine(user_key, adapter)
    try:
        return engine.sync(full=request.full)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/flush")
def realtime_flush(
    current_user: Dict[str, Any] = Depends(require_write_access),
):
    """Flush buffered provisional events to the opt-in `write_back_table`."""
    adapter, user_key = _require_user_adapter(current_user)
    engine = _get_enabled_engine(user_key, adapter)
    try:
        return engine.flush()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
