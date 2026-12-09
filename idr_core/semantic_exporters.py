"""Multi-platform, domain-neutral semantic exporters for Golden Layer v2.

Exports `SemanticCatalog` to portable JSON manifests, Snowflake Semantic Views
(Cortex Analyst YAML), Databricks Unity Catalog Metric Views (YAML), dbt +
MetricFlow YAML (`schema.yml` & `semantic_models.yml`), and single-statement
warehouse `COMMENT` / `SET OPTIONS` DDL across DuckDB, Snowflake, BigQuery,
and Databricks.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

import yaml

from idr_core.config import validate_fqn, validate_identifier
from idr_core.semantic_layer import AttributeSpec, SemanticCatalog


def _semantic_view_base_name(catalog: SemanticCatalog) -> str:
    kinds = [ek.entity_kind for ek in catalog.entity_kinds if ek.entity_kind]
    if len(kinds) == 1:
        kind_part = re.sub(r"[^a-z0-9_]", "_", kinds[0].lower())
    elif kinds:
        kind_part = "multi_entity"
    else:
        kind_part = "entities"
    lens_part = (
        ""
        if catalog.lens_id.lower() == "default"
        else f"_{re.sub(r'[^a-z0-9_]', '_', catalog.lens_id.lower())}"
    )
    return f"idr_golden_{kind_part}{lens_part}"


def _table_short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip()


def _qualify_name(prefix_parts: List[Optional[str]], fqn: str, schema: str) -> str:
    short = _table_short_name(fqn)
    clean_parts = [p.strip() for p in prefix_parts if p and p.strip()]
    clean_parts.append(schema.strip() or "idr_out")
    clean_parts.append(short)
    return ".".join(clean_parts)


def _sanitized_comment(text: str) -> str:
    cleaned = re.sub(r"[\r\n\t\x00]+", " ", str(text or "")).strip()
    if len(cleaned) > 250:
        cleaned = cleaned[:247] + "..."
    return cleaned.replace("'", "''")


def export_semantic_manifest(catalog: SemanticCatalog) -> Dict[str, Any]:
    """Export canonical domain-neutral JSON semantic manifest."""
    golden_short = _table_short_name(catalog.golden_table)
    tables: Dict[str, Any] = {
        golden_short: {
            "fqn": catalog.golden_table,
            "role": "golden_profiles",
            "primary_key": catalog.primary_key,
            "row_count": catalog.quality.total_profiles,
            "entity_kinds": [ek.model_dump() for ek in catalog.entity_kinds],
        }
    }
    if catalog.quality_table:
        tables[_table_short_name(catalog.quality_table)] = {
            "fqn": catalog.quality_table,
            "role": "profile_quality",
            "primary_key": "resolved_id",
            "join_key": "resolved_id",
        }
    if catalog.provenance_table:
        tables[_table_short_name(catalog.provenance_table)] = {
            "fqn": catalog.provenance_table,
            "role": "attribute_provenance",
            "primary_key": ["resolved_id", "attribute_name"],
            "join_key": "resolved_id",
        }
    tables[_table_short_name(catalog.clusters_table)] = {
        "fqn": catalog.clusters_table,
        "role": "identity_clusters",
        "primary_key": "resolved_id",
        "join_key": "resolved_id",
    }

    return {
        "$schema_version": catalog.schema_version,
        "generated_at": catalog.generated_at,
        "dialect": catalog.dialect,
        "lens_id": catalog.lens_id,
        "semantic_model_name": _semantic_view_base_name(catalog),
        "primary_key": catalog.primary_key,
        "entity_kinds": [ek.model_dump() for ek in catalog.entity_kinds],
        "tables": tables,
        "sources": [s.model_dump() for s in catalog.sources],
        "lenses": [lens.model_dump() for lens in catalog.lenses],
        "quality": catalog.quality.model_dump(),
        "recommended_quality_gates": catalog.recommended_quality_gates,
        "pii_excluded_columns": catalog.pii_excluded_columns,
        "attributes": [a.model_dump() for a in catalog.attributes],
    }


def _non_meta_attributes(catalog: SemanticCatalog) -> List[AttributeSpec]:
    return [
        a
        for a in catalog.attributes
        if a.name not in ("resolved_id", "run_id", "updated_at")
    ]


def export_snowflake_semantic_view(
    catalog: SemanticCatalog,
    database: Optional[str] = None,
    schema: str = "idr_out",
) -> str:
    """Export domain-neutral Snowflake Cortex Analyst / Semantic View YAML."""
    golden_short = _table_short_name(catalog.golden_table)
    base_name = _semantic_view_base_name(catalog)
    kind_summary = ", ".join(ek.entity_kind for ek in catalog.entity_kinds) or "resolved"

    dimensions: List[Dict[str, Any]] = [
        {
            "name": "resolved_id",
            "expr": "resolved_id",
            "data_type": "VARCHAR",
            "unique": True,
            "description": "Canonical resolved entity identifier across all connected sources.",
        }
    ]
    time_dimensions: List[Dict[str, Any]] = []
    facts: List[Dict[str, Any]] = []
    metrics: List[Dict[str, Any]] = [
        {
            "name": "total_resolved_entities",
            "expr": f"COUNT(DISTINCT {golden_short}.resolved_id)",
            "description": f"Total resolved {kind_summary} entities in {golden_short}.",
        }
    ]

    first_dim: Optional[AttributeSpec] = None
    first_measure: Optional[AttributeSpec] = None

    for attr in _non_meta_attributes(catalog):
        if attr.is_pii_protected:
            continue
        if attr.semantic_role == "timestamp":
            time_dimensions.append(
                {
                    "name": attr.name,
                    "expr": attr.name,
                    "data_type": attr.sql_type or "TIMESTAMP_NTZ",
                    "description": attr.description,
                }
            )
        elif attr.semantic_role == "measure":
            if first_measure is None:
                first_measure = attr
            facts.append(
                {
                    "name": attr.name,
                    "expr": attr.name,
                    "data_type": attr.sql_type or "DOUBLE",
                    "description": attr.description,
                }
            )
            metrics.append(
                {
                    "name": f"total_{attr.name}",
                    "expr": f"SUM({golden_short}.{attr.name})",
                    "description": f"Sum of surviving {attr.name} across resolved entities.",
                }
            )
            metrics.append(
                {
                    "name": f"avg_{attr.name}",
                    "expr": f"AVG({golden_short}.{attr.name})",
                    "description": f"Average surviving {attr.name} per resolved entity.",
                }
            )
        else:
            if first_dim is None:
                first_dim = attr
            dim_entry: Dict[str, Any] = {
                "name": attr.name,
                "expr": attr.name,
                "data_type": attr.sql_type or "VARCHAR",
                "description": attr.description,
            }
            if attr.top_values:
                dim_entry["sample_values"] = [str(tv["value"]) for tv in attr.top_values[:8]]
            dimensions.append(dim_entry)

    gp_base: Dict[str, str] = {"schema": schema, "table": golden_short}
    if database:
        gp_base["database"] = database

    tables: List[Dict[str, Any]] = [
        {
            "name": golden_short,
            "description": f"Unified Golden Profile layer ({kind_summary} entities, lens={catalog.lens_id}).",
            "base_table": gp_base,
            "primary_key": {"columns": ["resolved_id"]},
            "dimensions": dimensions,
            **({"time_dimensions": time_dimensions} if time_dimensions else {}),
            **({"facts": facts} if facts else {}),
        }
    ]
    relationships: List[Dict[str, Any]] = []

    if catalog.quality_table:
        q_short = _table_short_name(catalog.quality_table)
        q_base: Dict[str, str] = {"schema": schema, "table": q_short}
        if database:
            q_base["database"] = database
        tables.append(
            {
                "name": q_short,
                "description": "Per-entity completeness and survivorship conflict metrics.",
                "base_table": q_base,
                "primary_key": {"columns": ["resolved_id"]},
                "dimensions": [
                    {
                        "name": "has_conflicts",
                        "expr": "has_conflicts",
                        "data_type": "BOOLEAN",
                        "description": "True when contributing sources disagree on one or more attributes.",
                    }
                ],
                "facts": [
                    {
                        "name": "completeness_score",
                        "expr": "completeness_score",
                        "data_type": "DOUBLE",
                        "description": "Ratio of populated golden attributes in [0.0, 1.0].",
                    }
                ],
            }
        )
        relationships.append(
            {
                "name": f"{golden_short}_to_{q_short}",
                "left_table": golden_short,
                "right_table": q_short,
                "relationship_columns": [{"left_column": "resolved_id", "right_column": "resolved_id"}],
                "join_type": "left_outer",
                "relationship_type": "one_to_one",
            }
        )
        metrics.append(
            {
                "name": "avg_completeness_score",
                "expr": f"AVG({q_short}.completeness_score)",
                "description": "Mean golden profile attribute completeness score.",
            }
        )
        metrics.append(
            {
                "name": "conflict_free_entities",
                "expr": f"COUNT(DISTINCT CASE WHEN COALESCE({q_short}.has_conflicts, FALSE) = FALSE THEN {golden_short}.resolved_id END)",
                "description": "Count of resolved entities without survivorship conflicts.",
            }
        )

    clusters_short = _table_short_name(catalog.clusters_table)
    c_base: Dict[str, str] = {"schema": schema, "table": clusters_short}
    if database:
        c_base["database"] = database
    c_facts = [{"name": "cluster_size", "expr": "cluster_size", "data_type": "NUMBER"}]
    if catalog.lens_id.lower() == "default":
        c_facts.append({"name": "confidence_score", "expr": "confidence_score", "data_type": "DOUBLE"})
    tables.append(
        {
            "name": clusters_short,
            "description": "Cluster membership size and graph confidence metrics.",
            "base_table": c_base,
            "primary_key": {"columns": ["resolved_id"]},
            "facts": c_facts,
        }
    )
    relationships.append(
        {
            "name": f"{golden_short}_to_{clusters_short}",
            "left_table": golden_short,
            "right_table": clusters_short,
            "relationship_columns": [{"left_column": "resolved_id", "right_column": "resolved_id"}],
            "join_type": "left_outer",
            "relationship_type": "one_to_one",
        }
    )

    verified_queries: List[Dict[str, str]] = [
        {
            "name": "total_resolved_entities",
            "question": f"How many resolved {kind_summary} entities exist in the golden layer?",
            "sql": f"SELECT COUNT(DISTINCT resolved_id) AS total_resolved_entities FROM {golden_short}",
        }
    ]
    if first_dim is not None:
        verified_queries.append(
            {
                "name": f"entities_by_{first_dim.name}",
                "question": f"Break down resolved entities by {first_dim.name}.",
                "sql": (
                    f"SELECT {first_dim.name}, COUNT(*) AS entity_count "
                    f"FROM {golden_short} GROUP BY 1 ORDER BY 2 DESC"
                ),
            }
        )
    if first_measure is not None and first_dim is not None:
        verified_queries.append(
            {
                "name": f"{first_measure.name}_by_{first_dim.name}",
                "question": f"What is total {first_measure.name} by {first_dim.name}?",
                "sql": (
                    f"SELECT {first_dim.name}, SUM({first_measure.name}) AS total_{first_measure.name} "
                    f"FROM {golden_short} GROUP BY 1 ORDER BY 2 DESC"
                ),
            }
        )

    doc: Dict[str, Any] = {
        "name": f"{base_name}_semantic_view",
        "description": f"Domain-neutral Golden Layer v2 semantic view ({kind_summary}; PII-safe).",
        "tables": tables,
        "relationships": relationships,
        "metrics": metrics,
        "verified_queries": verified_queries,
    }
    return yaml.safe_dump(doc, sort_keys=False, default_flow_style=False)


def export_databricks_metric_view(
    catalog: SemanticCatalog,
    catalog_name: Optional[str] = None,
    schema: str = "idr_out",
) -> str:
    """Export domain-neutral Databricks Unity Catalog Metric View YAML."""
    source_fqn = _qualify_name([catalog_name], catalog.golden_table, schema)
    dimensions: List[Dict[str, Any]] = [
        {
            "name": "resolved_id",
            "expr": "source.resolved_id",
            "comment": "Canonical resolved entity key.",
        }
    ]
    measures: List[Dict[str, Any]] = [
        {
            "name": "total_resolved_entities",
            "expr": "COUNT(DISTINCT source.resolved_id)",
            "comment": "Total resolved entities across contributing sources.",
        }
    ]
    joins: List[Dict[str, Any]] = []

    for attr in _non_meta_attributes(catalog):
        if attr.is_pii_protected:
            continue
        if attr.semantic_role == "measure":
            measures.append(
                {
                    "name": f"total_{attr.name}",
                    "expr": f"SUM(source.{attr.name})",
                    "comment": attr.description,
                }
            )
            measures.append(
                {
                    "name": f"avg_{attr.name}",
                    "expr": f"AVG(source.{attr.name})",
                    "comment": f"Average {attr.name} per resolved entity.",
                }
            )
        else:
            dimensions.append(
                {
                    "name": attr.name,
                    "expr": f"source.{attr.name}",
                    "comment": attr.description,
                }
            )

    if catalog.quality_table:
        q_fqn = _qualify_name([catalog_name], catalog.quality_table, schema)
        joins.append({"name": "quality", "source": q_fqn, "on": "source.resolved_id = quality.resolved_id"})
        dimensions.append({"name": "has_conflicts", "expr": "quality.has_conflicts"})
        measures.append(
            {
                "name": "avg_completeness_score",
                "expr": "AVG(quality.completeness_score)",
                "comment": "Mean profile completeness in [0.0, 1.0].",
            }
        )
        measures.append(
            {
                "name": "conflict_free_entities",
                "expr": "COUNT(DISTINCT CASE WHEN COALESCE(quality.has_conflicts, FALSE) = FALSE THEN source.resolved_id END)",
                "comment": "Resolved entities with zero attribute conflicts.",
            }
        )

    c_fqn = _qualify_name([catalog_name], catalog.clusters_table, schema)
    joins.append({"name": "clusters", "source": c_fqn, "on": "source.resolved_id = clusters.resolved_id"})
    if catalog.lens_id.lower() == "default":
        measures.append(
            {
                "name": "avg_cluster_confidence",
                "expr": "AVG(clusters.confidence_score)",
                "comment": "Mean graph confidence score.",
            }
        )

    doc: Dict[str, Any] = {
        "version": "0.1",
        "comment": f"Domain-neutral Golden Layer v2 metric view ({_semantic_view_base_name(catalog)}).",
        "source": source_fqn,
        "joins": joins,
        "dimensions": dimensions,
        "measures": measures,
    }
    return yaml.safe_dump(doc, sort_keys=False, default_flow_style=False)


def export_dbt_semantic_files(catalog: SemanticCatalog) -> Dict[str, str]:
    """Export portable dbt `schema.yml` and MetricFlow `semantic_models.yml`."""
    golden_short = _table_short_name(catalog.golden_table)
    kind_summary = ", ".join(ek.entity_kind for ek in catalog.entity_kinds) or "entity"

    columns = []
    mf_dimensions = []
    mf_measures = [
        {
            "name": "resolved_entities",
            "agg": "count_distinct",
            "expr": "resolved_id",
            "description": f"Distinct resolved {kind_summary} entities.",
        }
    ]
    mf_metrics = [
        {
            "name": "total_resolved_entities",
            "description": f"Total resolved {kind_summary} entities.",
            "type": "simple",
            "label": "Total Resolved Entities",
            "type_params": {"measure": "resolved_entities"},
        }
    ]

    for attr in catalog.attributes:
        col_entry: Dict[str, Any] = {
            "name": attr.name,
            "description": attr.description,
        }
        if attr.name == "resolved_id":
            col_entry["tests"] = ["not_null", "unique"]
        if attr.is_pii_protected:
            col_entry["meta"] = {"pii_protected": True, "pii_reason": attr.pii_reason}
        elif attr.survivorship_strategy:
            col_entry["meta"] = {"survivorship_strategy": attr.survivorship_strategy}
        columns.append(col_entry)

        if attr.name in ("resolved_id", "run_id", "updated_at") or attr.is_pii_protected:
            continue
        if attr.semantic_role == "measure":
            m_name = f"sum_{attr.name}"
            mf_measures.append(
                {
                    "name": m_name,
                    "agg": "sum",
                    "expr": attr.name,
                    "description": attr.description,
                }
            )
            mf_metrics.append(
                {
                    "name": f"total_{attr.name}",
                    "description": f"Sum of {attr.name} over resolved {kind_summary} golden profiles.",
                    "type": "simple",
                    "label": f"Total {attr.name}",
                    "type_params": {"measure": m_name},
                }
            )
        elif attr.semantic_role == "timestamp":
            mf_dimensions.append(
                {
                    "name": attr.name,
                    "type": "time",
                    "type_params": {"time_granularity": "day"},
                }
            )
        else:
            mf_dimensions.append({"name": attr.name, "type": "categorical"})

    schema_doc = {
        "version": 2,
        "models": [
            {
                "name": golden_short,
                "description": f"Resolved Golden Profile model for {kind_summary} entities (lens={catalog.lens_id}).",
                "meta": {
                    "entity_kinds": [ek.entity_kind for ek in catalog.entity_kinds],
                    "pii_excluded_columns": catalog.pii_excluded_columns,
                },
                "columns": columns,
            }
        ],
    }

    semantic_doc = {
        "semantic_models": [
            {
                "name": _semantic_view_base_name(catalog),
                "description": f"Domain-neutral MetricFlow semantic model for {kind_summary} golden profiles.",
                "model": f"ref('{golden_short}')",
                "entities": [{"name": "entity", "type": "primary", "expr": "resolved_id"}],
                "dimensions": mf_dimensions,
                "measures": mf_measures,
            }
        ],
        "metrics": mf_metrics,
    }

    return {
        "schema.yml": yaml.safe_dump(schema_doc, sort_keys=False, default_flow_style=False),
        "semantic_models.yml": yaml.safe_dump(semantic_doc, sort_keys=False, default_flow_style=False),
    }


def build_warehouse_comment_sql(
    catalog: SemanticCatalog,
    dialect: str,
    target_table: Optional[str] = None,
) -> List[str]:
    """Generate single-statement warehouse COMMENT / SET OPTIONS DDL for Golden Profiles."""
    d = (dialect or catalog.dialect or "duckdb").strip().lower()
    raw_tbl = (target_table or catalog.golden_table).strip()
    validate_fqn(raw_tbl, "target_table")

    kinds = ", ".join(ek.entity_kind for ek in catalog.entity_kinds) or "entity"
    tbl_desc = _sanitized_comment(
        f"IDR Golden Profiles ({kinds}, lens={catalog.lens_id}, profiles={catalog.quality.total_profiles})."
    )

    stmts: List[str] = []
    if d == "bigquery":
        stmts.append(f"ALTER TABLE {raw_tbl} SET OPTIONS(description='{tbl_desc}')")
    else:
        stmts.append(f"COMMENT ON TABLE {raw_tbl} IS '{tbl_desc}'")

    for attr in catalog.attributes:
        col = validate_identifier(attr.name, "attribute_name")
        desc = _sanitized_comment(attr.description or f"Golden attribute {col}")
        if d == "bigquery":
            stmts.append(f"ALTER TABLE {raw_tbl} ALTER COLUMN {col} SET OPTIONS(description='{desc}')")
        elif d == "snowflake":
            stmts.append(f"ALTER TABLE {raw_tbl} MODIFY COLUMN {col} COMMENT '{desc}'")
        elif d == "databricks":
            stmts.append(f"ALTER TABLE {raw_tbl} ALTER COLUMN {col} COMMENT '{desc}'")
        else:
            stmts.append(f"COMMENT ON COLUMN {raw_tbl}.{col} IS '{desc}'")

    return stmts


def apply_warehouse_comments(adapter, catalog: SemanticCatalog) -> Dict[str, Any]:
    """Execute single-statement warehouse comment DDL statements on the target adapter."""
    stmts = build_warehouse_comment_sql(catalog, dialect=getattr(adapter, "dialect", catalog.dialect))
    applied = 0
    warnings: List[str] = []
    for stmt in stmts:
        try:
            adapter.execute(stmt)
            applied += 1
        except Exception as exc:
            warnings.append(f"{stmt.split(' ', 4)[:4]}: {exc}")
    return {
        "status": "ok" if applied > 0 else "warning",
        "target_table": catalog.golden_table,
        "statements_total": len(stmts),
        "applied_count": applied,
        "warnings": warnings,
    }
