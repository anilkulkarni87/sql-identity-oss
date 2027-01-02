"""FastMCP tools and resources for domain-neutral semantic catalog and segments."""

from __future__ import annotations

import json
from typing import Any, Callable, Dict, Optional


def register_semantic_tools(mcp, get_adapter_fn: Callable[[], Any]) -> Dict[str, Any]:
    """Register domain-neutral semantic & segment tools/resources on `mcp`."""

    @mcp.tool()
    def get_semantic_catalog(
        lens_id: str = "default",
        max_categorical_values: int = 12,
    ) -> Dict[str, Any]:
        """
        Inspect the strictly Zero-PII Semantic Catalog over Golden Layer v2 (`golden_profiles`,
        quality, provenance, clusters, lenses, and `entity_kind` distribution).
        """
        from idr_core.semantic_layer import build_semantic_catalog

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        return build_semantic_catalog(
            adapter,
            lens_id=lens_id,
            max_categorical_values=max_categorical_values,
        ).model_dump()

    @mcp.tool()
    def export_semantic_spec(
        format: str = "manifest",
        lens_id: str = "default",
        database: Optional[str] = None,
        catalog_name: Optional[str] = None,
        schema: str = "idr_out",
    ) -> Dict[str, Any]:
        """
        Export the Golden Layer v2 semantic catalog as a canonical JSON `manifest`,
        Snowflake Semantic View YAML (`snowflake`), Databricks Metric View YAML (`databricks`),
        or dbt + MetricFlow files (`dbt`).
        """
        from idr_core.semantic_exporters import (
            export_databricks_metric_view,
            export_dbt_semantic_files,
            export_semantic_manifest,
            export_snowflake_semantic_view,
        )
        from idr_core.semantic_layer import build_semantic_catalog

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        catalog = build_semantic_catalog(adapter, lens_id=lens_id)
        fmt = (format or "manifest").strip().lower()
        if fmt == "manifest":
            return {"format": "manifest", "manifest": export_semantic_manifest(catalog)}
        if fmt == "snowflake":
            return {
                "format": "snowflake",
                "yaml": export_snowflake_semantic_view(catalog, database=database, schema=schema),
            }
        if fmt == "databricks":
            return {
                "format": "databricks",
                "yaml": export_databricks_metric_view(catalog, catalog_name=catalog_name, schema=schema),
            }
        if fmt == "dbt":
            return {"format": "dbt", "files": export_dbt_semantic_files(catalog)}
        return {"error": f"Unsupported semantic export format '{format}'. Choose manifest|snowflake|databricks|dbt."}

    @mcp.tool()
    def suggest_segments(
        goal: str,
        lens_id: str = "default",
        max_suggestions: int = 5,
        provider: Optional[str] = None,
        model: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Use Zero-PII AI to propose governed domain segments from the Golden Layer semantic
        catalog and validate each proposal with live warehouse dry-run counts.
        """
        from idr_core.llm import LLMClient
        from idr_core.segments import suggest_segments_with_ai

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        client = (
            LLMClient.from_env(adapter=adapter, provider=provider, model=model)
            if (provider or model)
            else None
        )
        return suggest_segments_with_ai(
            adapter,
            goal=goal,
            client=client,
            lens_id=lens_id,
            max_suggestions=max_suggestions,
        )

    @mcp.tool()
    def preview_segment(
        segment_id: Optional[str] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: str = "default",
        min_completeness: Optional[float] = None,
        exclude_conflicts: bool = False,
        min_confidence: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Dry-run a governed segment definition returning strictly Zero-PII aggregate counts
        and quality gate exclusion breakdowns without reading raw PII values.
        """
        from idr_core.segments import preview_segment as _preview_segment

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        return _preview_segment(
            adapter,
            segment_id=segment_id,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
        )

    @mcp.tool()
    def materialize_segment(
        segment_id: str,
        name: Optional[str] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: str = "default",
        min_completeness: Optional[float] = None,
        exclude_conflicts: bool = False,
        min_confidence: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Save (when `filter_sql` or new settings are provided) and materialize a governed segment
        into `idr_out.segment_<segment_id>` enforcing Golden Layer v2 quality and confidence gates.
        """
        from idr_core.segments import create_segment, get_segment
        from idr_core.segments import materialize_segment as _materialize_segment

        try:
            from idr_api.mcp_auth import require_mcp_write_access

            require_mcp_write_access()
        except ImportError:
            pass
        except PermissionError as exc:
            return {"status": "FORBIDDEN", "error": str(exc)}

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}

        existing = get_segment(adapter, segment_id)
        if filter_sql is not None or not existing:
            create_segment(
                adapter,
                segment_id=segment_id,
                name=name or (existing or {}).get("name") or segment_id,
                filter_sql=filter_sql if filter_sql is not None else (existing or {}).get("filter_sql", ""),
                entity_kind=entity_kind if entity_kind is not None else (existing or {}).get("entity_kind"),
                lens_id=lens_id,
                min_completeness=min_completeness if min_completeness is not None else (existing or {}).get("min_completeness"),
                exclude_conflicts=exclude_conflicts,
                min_confidence=min_confidence if min_confidence is not None else (existing or {}).get("min_confidence"),
            )
        return _materialize_segment(adapter, segment_id)

    @mcp.resource("idr://semantic/golden-catalog")
    def golden_catalog_resource() -> str:
        """Return JSON string of the default Golden Layer v2 Zero-PII SemanticCatalog."""
        from idr_core.semantic_layer import build_semantic_catalog

        adapter = get_adapter_fn()
        if not adapter:
            return json.dumps({"error": "Not connected to warehouse"})
        return json.dumps(build_semantic_catalog(adapter, lens_id="default").model_dump(), indent=2, default=str)

    from idr_mcp.diagnostics_tools import register_diagnostics_tools

    diag_tools = register_diagnostics_tools(mcp, get_adapter_fn)
    return {
        "get_semantic_catalog": get_semantic_catalog,
        "export_semantic_spec": export_semantic_spec,
        "suggest_segments": suggest_segments,
        "preview_segment": preview_segment,
        "materialize_segment": materialize_segment,
        "golden_catalog_resource": golden_catalog_resource,
        **diag_tools,
    }
