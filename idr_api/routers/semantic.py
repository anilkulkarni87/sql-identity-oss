"""FastAPI router for Zero-PII Semantic Context Publishing & Governed Segments."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from idr_api.dependencies import (
    get_adapter,
    get_current_user,
    get_user_key,
    require_write_access,
)
from idr_api.routers.ai import get_llm_config_store
from idr_core.llm import LLMClient
from idr_core.segments import (
    create_segment,
    delete_segment,
    list_segments,
    materialize_segment,
    preview_segment,
    suggest_segments_with_ai,
)
from idr_core.semantic_exporters import (
    apply_warehouse_comments,
    build_warehouse_comment_sql,
    export_databricks_metric_view,
    export_dbt_semantic_files,
    export_semantic_manifest,
    export_snowflake_semantic_view,
)
from idr_core.semantic_layer import build_semantic_catalog

router = APIRouter(tags=["semantic"])


class SemanticPublishRequest(BaseModel):
    lens_id: str = "default"
    apply_comments: bool = False
    exclude_pii: List[str] = Field(default_factory=list)


class SegmentCreateRequest(BaseModel):
    segment_id: str
    name: Optional[str] = None
    description: str = ""
    entity_kind: Optional[str] = None
    lens_id: str = "default"
    filter_sql: str = ""
    min_completeness: Optional[float] = None
    exclude_conflicts: bool = False
    min_confidence: Optional[float] = None


class SegmentPreviewRequest(BaseModel):
    segment_id: Optional[str] = None
    filter_sql: Optional[str] = None
    entity_kind: Optional[str] = None
    lens_id: Optional[str] = None
    min_completeness: Optional[float] = None
    exclude_conflicts: Optional[bool] = None
    min_confidence: Optional[float] = None


class SegmentSuggestRequest(BaseModel):
    goal: str = Field(..., min_length=3)
    lens_id: str = "default"
    max_suggestions: int = Field(default=5, ge=1, le=12)
    save_valid: bool = False


def _parse_extra_pii(raw: Optional[str]) -> List[str]:
    if not raw:
        return []
    return [c.strip().lower() for c in raw.split(",") if c.strip()]


@router.get("/api/semantic/catalog")
def get_semantic_catalog(
    lens_id: str = Query("default"),
    max_categorical_values: int = Query(12, ge=0, le=50),
    exclude_pii: Optional[str] = Query(None),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Return the domain-neutral, Zero-PII SemanticCatalog for Golden Layer v2."""
    try:
        catalog = build_semantic_catalog(
            adapter,
            lens_id=lens_id,
            max_categorical_values=max_categorical_values,
            extra_pii_columns=_parse_extra_pii(exclude_pii),
        )
        return catalog.model_dump()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to build semantic catalog: {exc}") from exc


@router.get("/api/semantic/export")
def export_semantic_spec(
    format: str = Query("manifest"),
    lens_id: str = Query("default"),
    database: Optional[str] = Query(None),
    catalog_name: Optional[str] = Query(None),
    schema: str = Query("idr_out"),
    exclude_pii: Optional[str] = Query(None),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Export Golden Layer v2 semantic spec (manifest, snowflake, databricks, dbt)."""
    try:
        catalog = build_semantic_catalog(
            adapter,
            lens_id=lens_id,
            extra_pii_columns=_parse_extra_pii(exclude_pii),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to inspect catalog: {exc}") from exc

    fmt = (format or "manifest").strip().lower()
    if fmt == "manifest":
        return {"format": "manifest", "lens_id": catalog.lens_id, "manifest": export_semantic_manifest(catalog)}
    if fmt == "snowflake":
        return {
            "format": "snowflake",
            "lens_id": catalog.lens_id,
            "yaml": export_snowflake_semantic_view(catalog, database=database or None, schema=schema),
        }
    if fmt == "databricks":
        return {
            "format": "databricks",
            "lens_id": catalog.lens_id,
            "yaml": export_databricks_metric_view(catalog, catalog_name=catalog_name or None, schema=schema),
        }
    if fmt == "dbt":
        return {"format": "dbt", "lens_id": catalog.lens_id, "files": export_dbt_semantic_files(catalog)}
    raise HTTPException(status_code=400, detail=f"Unsupported export format '{format}'")


@router.post("/api/semantic/publish")
def publish_semantic_comments(
    req: SemanticPublishRequest,
    _write_user: Dict[str, Any] = Depends(require_write_access),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Preview or execute single-statement warehouse COMMENT / SET OPTIONS DDL."""
    try:
        catalog = build_semantic_catalog(
            adapter,
            lens_id=req.lens_id,
            extra_pii_columns=req.exclude_pii,
        )
        if req.apply_comments:
            return apply_warehouse_comments(adapter, catalog)
        stmts = build_warehouse_comment_sql(catalog, dialect=catalog.dialect)
        return {
            "status": "dry_run",
            "target_table": catalog.golden_table,
            "statements_total": len(stmts),
            "statements": stmts,
        }
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Publish failed: {exc}") from exc


@router.get("/api/segments")
def api_list_segments(
    active_only: bool = Query(True),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """List saved governed segments from idr_meta.segment_definition."""
    try:
        return {"segments": list_segments(adapter, active_only=active_only)}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to list segments: {exc}") from exc


@router.post("/api/segments")
def api_create_segment(
    req: SegmentCreateRequest,
    _write_user: Dict[str, Any] = Depends(require_write_access),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Create or replace a governed segment definition."""
    try:
        return create_segment(
            adapter,
            segment_id=req.segment_id,
            name=req.name or req.segment_id,
            filter_sql=req.filter_sql,
            description=req.description,
            entity_kind=req.entity_kind,
            lens_id=req.lens_id,
            min_completeness=req.min_completeness,
            exclude_conflicts=req.exclude_conflicts,
            min_confidence=req.min_confidence,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to save segment: {exc}") from exc


@router.post("/api/segments/preview")
def api_preview_segment(
    req: SegmentPreviewRequest,
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Dry-run a segment predicate & quality gates returning strictly Zero-PII counts."""
    try:
        return preview_segment(
            adapter,
            segment_id=req.segment_id,
            filter_sql=req.filter_sql,
            entity_kind=req.entity_kind,
            lens_id=req.lens_id,
            min_completeness=req.min_completeness,
            exclude_conflicts=req.exclude_conflicts,
            min_confidence=req.min_confidence,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Preview failed: {exc}") from exc


@router.post("/api/segments/{segment_id}/materialize")
def api_materialize_segment(
    segment_id: str,
    _write_user: Dict[str, Any] = Depends(require_write_access),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Materialize a saved segment to idr_out.segment_<segment_id>."""
    try:
        return materialize_segment(adapter, segment_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Materialization failed: {exc}") from exc


@router.delete("/api/segments/{segment_id}")
def api_delete_segment(
    segment_id: str,
    _write_user: Dict[str, Any] = Depends(require_write_access),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Delete a saved segment definition."""
    try:
        return delete_segment(adapter, segment_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Delete failed: {exc}") from exc


@router.post("/api/segments/suggest")
def api_suggest_segments(
    req: SegmentSuggestRequest,
    current_user: Dict[str, Any] = Depends(get_current_user),
    adapter=Depends(get_adapter),
) -> Dict[str, Any]:
    """Propose governed domain segments via Zero-PII AI and live dry-run validation."""
    if req.save_valid:
        require_write_access(current_user)
    try:
        cfg = get_llm_config_store().get(get_user_key(current_user))
        client = LLMClient(cfg, adapter=adapter)
        return suggest_segments_with_ai(
            adapter,
            goal=req.goal,
            client=client,
            lens_id=req.lens_id,
            max_suggestions=req.max_suggestions,
            save_valid=req.save_valid,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"AI segment discovery failed: {exc}") from exc
