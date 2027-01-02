"""REST API router for probabilistic threshold simulation and deterministic why-not diagnostics."""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from idr_api.dependencies import get_adapter, require_write_access
from idr_core.adapters.base import IDRAdapter
from idr_core.probabilistic import (
    apply_probabilistic_threshold,
    list_probabilistic_sources,
    simulate_threshold_counterfactual,
)
from idr_core.why_not import diagnose_entity_pair

router = APIRouter(tags=["diagnostics"])


class ThresholdSimulateRequest(BaseModel):
    edge_source_id: Optional[str] = None
    min_score: float = Field(default=0.85, ge=0.0, le=1.0)
    max_degree: int = Field(default=25, ge=1, le=10000)
    include_curve: bool = True


class ThresholdApplyRequest(BaseModel):
    edge_source_id: str
    min_score: float = Field(ge=0.0, le=1.0)
    max_degree: int = Field(default=25, ge=1, le=10000)


@router.get("/api/probabilistic/sources")
def get_probabilistic_sources(adapter: IDRAdapter = Depends(get_adapter)):
    """List active external/probabilistic scored edge sources."""
    return {"sources": list_probabilistic_sources(adapter)}


@router.post("/api/probabilistic/simulate")
def post_simulate_threshold(
    req: ThresholdSimulateRequest,
    adapter: IDRAdapter = Depends(get_adapter),
):
    """Simulate cluster merge/chain impact for candidate `min_score` and `max_degree`."""
    try:
        return simulate_threshold_counterfactual(
            adapter,
            edge_source_id=req.edge_source_id,
            min_score=req.min_score,
            max_degree=req.max_degree,
            include_curve=req.include_curve,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.post("/api/probabilistic/apply")
def post_apply_threshold(
    req: ThresholdApplyRequest,
    _user: dict = Depends(require_write_access),
    adapter: IDRAdapter = Depends(get_adapter),
):
    """Persist updated `min_score` and `max_degree` threshold settings."""
    try:
        return apply_probabilistic_threshold(
            adapter,
            edge_source_id=req.edge_source_id,
            min_score=req.min_score,
            max_degree=req.max_degree,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/api/explorer/diagnose-pair")
def get_diagnose_pair(
    entity_key_a: str = Query(..., min_length=1),
    entity_key_b: str = Query(..., min_length=1),
    adapter: IDRAdapter = Depends(get_adapter),
):
    """Deterministically explain why two entity keys are MERGED or NOT_MERGED."""
    try:
        return diagnose_entity_pair(adapter, entity_key_a, entity_key_b)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
