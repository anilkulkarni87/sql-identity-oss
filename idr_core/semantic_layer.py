"""Domain-neutral, Zero-PII Semantic Catalog over Golden Layer v2.

Introspects resolved golden profiles, provenance, quality, clusters, lenses,
and `source_table.entity_kind` metadata across DuckDB, Snowflake, BigQuery,
and Databricks without hardcoding industry/domain terms or exposing PII/PHI.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any, Dict, List, Optional, Set, Tuple

from idr_core.adapters.base import get_dialect_config
from idr_core.pii_governance import normalize_tag_list
from idr_core.semantic_models import (
    AttributeSpec,
    EntityKindSpec,
    LensSummary,
    QualitySummary,
    SemanticCatalog,
    SourceLineageSpec,
    classify_pii_column,
    extract_identifier_tokens,
    infer_sql_category,
    is_safe_categorical_value,
    json_safe_scalar,
    resolve_golden_table_name,
    row_get,
    sql_lit,
)

__all__ = [
    "AttributeSpec",
    "EntityKindSpec",
    "LensSummary",
    "QualitySummary",
    "SemanticCatalog",
    "SourceLineageSpec",
    "build_semantic_catalog",
    "classify_pii_column",
    "resolve_golden_table_name",
    "to_zero_pii_llm_context",
]

_HIGH_CARDINALITY_MAX_DISTINCT = 50
_HIGH_CARDINALITY_MAX_RATIO = 0.25


def _load_sources(
    adapter,
) -> Tuple[List[SourceLineageSpec], Set[str], Dict[str, List[str]], Dict[str, Dict[str, Any]]]:
    sources: List[SourceLineageSpec] = []
    mapped_id_tokens: Set[str] = set()
    attr_sources: Dict[str, List[str]] = {}
    attr_meta: Dict[str, Dict[str, Any]] = {}

    if not adapter.table_exists("idr_meta.source_table"):
        return sources, mapped_id_tokens, attr_sources, attr_meta

    src_rows = adapter.query(
        """
        SELECT table_id, table_fqn, entity_type, entity_kind, entity_key_expr
        FROM idr_meta.source_table
        WHERE COALESCE(is_active, TRUE) = TRUE
        ORDER BY table_id
        """
    )

    id_by_table: Dict[str, List[str]] = {}
    if adapter.table_exists("idr_meta.identifier_mapping"):
        id_rows = adapter.query(
            "SELECT table_id, identifier_type, identifier_value_expr FROM idr_meta.identifier_mapping"
        )
        for r in id_rows:
            tid = str(row_get(r, "table_id") or "")
            itype = str(row_get(r, "identifier_type") or "").strip()
            iexpr = str(row_get(r, "identifier_value_expr") or "")
            if itype:
                id_by_table.setdefault(tid, []).append(itype.upper())
                mapped_id_tokens.add(itype.lower())
            mapped_id_tokens.update(extract_identifier_tokens(iexpr))

    attr_by_table: Dict[str, List[str]] = {}
    attr_exprs_by_table: Dict[str, List[Tuple[str, str]]] = {}
    if adapter.table_exists("idr_meta.entity_attribute_mapping"):
        attr_rows = adapter.query(
            "SELECT table_id, attribute_name, attribute_expr FROM idr_meta.entity_attribute_mapping"
        )
        for r in attr_rows:
            tid = str(row_get(r, "table_id") or "")
            aname = str(row_get(r, "attribute_name") or "").strip().lower()
            aexpr = str(row_get(r, "attribute_expr") or aname).strip()
            if aname:
                attr_by_table.setdefault(tid, []).append(aname)
                attr_exprs_by_table.setdefault(tid, []).append((aname, aexpr))
                attr_sources.setdefault(aname, [])
                if tid and tid not in attr_sources[aname]:
                    attr_sources[aname].append(tid)

    for r in src_rows:
        tid = str(row_get(r, "table_id") or "")
        tfqn = str(row_get(r, "table_fqn") or "")
        ekind = str(row_get(r, "entity_kind") or "person").strip().lower() or "person"
        etype = str(row_get(r, "entity_type") or "PRIMARY").strip().upper() or "PRIMARY"
        ekey = str(row_get(r, "entity_key_expr") or "")
        if ekey:
            mapped_id_tokens.update(extract_identifier_tokens(ekey))
        if tfqn and tid in attr_exprs_by_table and hasattr(adapter, "get_table_columns"):
            try:
                src_col_map = {
                    str(c.get("name") or "").strip().lower(): c
                    for c in adapter.get_table_columns(tfqn)
                    if c.get("name")
                }
                for aname, aexpr in attr_exprs_by_table[tid]:
                    cand_tokens = extract_identifier_tokens(aexpr) or {aname}
                    if aname in src_col_map:
                        cand_tokens.add(aname)
                    for tok in cand_tokens:
                        cinfo = src_col_map.get(tok)
                        if not cinfo:
                            continue
                        bucket = attr_meta.setdefault(aname, {"descriptions": [], "tags": []})
                        cdesc = str(cinfo.get("description") or "").strip()
                        if cdesc and cdesc not in bucket["descriptions"]:
                            bucket["descriptions"].append(cdesc)
                        for t in normalize_tag_list(cinfo.get("tags")):
                            if t not in bucket["tags"]:
                                bucket["tags"].append(t)
            except Exception:
                pass
        sources.append(
            SourceLineageSpec(
                table_id=tid,
                table_fqn=tfqn,
                entity_type=etype,
                entity_kind=ekind,
                identifier_types=sorted(set(id_by_table.get(tid, []))),
                mapped_attributes=sorted(set(attr_by_table.get(tid, []))),
            )
        )

    return sources, mapped_id_tokens, attr_sources, attr_meta


def _load_survivorship(adapter) -> Dict[str, Dict[str, Any]]:
    rules: Dict[str, Dict[str, Any]] = {}
    if not adapter.table_exists("idr_meta.survivorship_rule"):
        return rules
    rows = adapter.query(
        """
        SELECT attribute_name, strategy, source_priority_list, recency_field, row_group
        FROM idr_meta.survivorship_rule
        WHERE COALESCE(is_active, TRUE) = TRUE
        """
    )
    for r in rows:
        name = str(row_get(r, "attribute_name") or "").strip().lower()
        if not name:
            continue
        raw_prio = row_get(r, "source_priority_list")
        prio: List[str] = []
        if isinstance(raw_prio, list):
            prio = [str(x) for x in raw_prio]
        elif isinstance(raw_prio, str) and raw_prio.strip():
            try:
                parsed = json.loads(raw_prio)
                if isinstance(parsed, list):
                    prio = [str(x) for x in parsed]
                else:
                    prio = [s.strip() for s in raw_prio.split(",") if s.strip()]
            except Exception:
                prio = [s.strip() for s in raw_prio.split(",") if s.strip()]
        rules[name] = {
            "strategy": str(row_get(r, "strategy") or "").upper() or None,
            "source_priority": prio,
            "row_group": row_get(r, "row_group"),
        }
    return rules


def _load_lenses(adapter) -> List[LensSummary]:
    if not adapter.table_exists("idr_meta.lens_definition"):
        return []
    rows = adapter.query(
        """
        SELECT lens_id, include_types_json, exclude_types_json, source_filter_json
        FROM idr_meta.lens_definition
        WHERE COALESCE(is_active, TRUE) = TRUE
        ORDER BY lens_id
        """
    )
    out: List[LensSummary] = []
    for r in rows:
        lid = str(row_get(r, "lens_id") or "").strip()
        if not lid:
            continue

        def _parse_json_list(raw: Any) -> List[str]:
            if isinstance(raw, list):
                return [str(x) for x in raw]
            if isinstance(raw, str) and raw.strip():
                try:
                    val = json.loads(raw)
                    return [str(x) for x in val] if isinstance(val, list) else []
                except Exception:
                    return []
            return []

        mat_table = resolve_golden_table_name(lid)
        out.append(
            LensSummary(
                lens_id=lid,
                include_types=_parse_json_list(row_get(r, "include_types_json")),
                exclude_types=_parse_json_list(row_get(r, "exclude_types_json")),
                source_filter=_parse_json_list(row_get(r, "source_filter_json")),
                has_materialized_profiles=bool(adapter.table_exists(mat_table)),
            )
        )
    return out


def _compute_entity_kinds(
    adapter,
    golden_table: str,
    lens_id: str,
    sources: List[SourceLineageSpec],
    total_profiles: int,
) -> List[EntityKindSpec]:
    sources_by_kind: Dict[str, List[str]] = {}
    for src in sources:
        sources_by_kind.setdefault(src.entity_kind, []).append(src.table_id)

    is_default = (lens_id or "default").strip().lower() == "default"
    membership_tbl = (
        "idr_out.identity_resolved_membership_current"
        if is_default
        else "idr_out.identity_lens_membership_current"
    )
    if not adapter.table_exists(membership_tbl) or total_profiles == 0:
        return [
            EntityKindSpec(
                entity_kind=kind,
                source_tables=sorted(tids),
                profile_count=total_profiles if len(sources_by_kind) == 1 else 0,
                share=1.0 if (len(sources_by_kind) == 1 and total_profiles > 0) else 0.0,
            )
            for kind, tids in sorted(sources_by_kind.items())
        ]

    prefix_expr = (
        "SPLIT(m.entity_key, ':')[SAFE_OFFSET(0)]"
        if adapter.dialect == "bigquery"
        else "SPLIT_PART(m.entity_key, ':', 1)"
    )
    lens_where = "" if is_default else f"WHERE m.lens_id = '{sql_lit(lens_id)}'"
    rows = adapter.query(
        f"""
        WITH _ck AS (
            SELECT
                m.resolved_id,
                MIN(LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person'))) AS entity_kind
            FROM {membership_tbl} m
            LEFT JOIN idr_meta.source_table st
                ON st.table_id = {prefix_expr}
            {lens_where}
            GROUP BY m.resolved_id
        )
        SELECT
            COALESCE(ck.entity_kind, 'person') AS entity_kind,
            COUNT(*) AS profile_count
        FROM {golden_table} gp
        LEFT JOIN _ck ck ON ck.resolved_id = gp.resolved_id
        GROUP BY 1
        ORDER BY profile_count DESC, entity_kind ASC
        """
    )
    specs: List[EntityKindSpec] = []
    seen: Set[str] = set()
    for r in rows:
        kind = str(row_get(r, "entity_kind") or "person").strip().lower() or "person"
        cnt = int(row_get(r, "profile_count") or 0)
        seen.add(kind)
        specs.append(
            EntityKindSpec(
                entity_kind=kind,
                source_tables=sorted(sources_by_kind.get(kind, [])),
                profile_count=cnt,
                share=round(cnt / total_profiles, 4) if total_profiles > 0 else 0.0,
            )
        )
    for kind, tids in sorted(sources_by_kind.items()):
        if kind not in seen:
            specs.append(
                EntityKindSpec(
                    entity_kind=kind,
                    source_tables=sorted(tids),
                    profile_count=0,
                    share=0.0,
                )
            )
    return specs


def _compute_quality_and_provenance(
    adapter, lens_id: str, total_profiles: int
) -> Tuple[QualitySummary, Dict[str, float]]:
    float_type = get_dialect_config(adapter.dialect).get("float_type", "DOUBLE")
    is_default = (lens_id or "default").strip().lower() == "default"
    has_quality = is_default and adapter.table_exists("idr_out.golden_profile_quality")
    has_prov = is_default and adapter.table_exists("idr_out.golden_profile_provenance")

    avg_comp: Optional[float] = None
    conflicts = 0
    conflict_rate: Optional[float] = None
    if has_quality and total_profiles > 0:
        qrow = adapter.query(
            f"""
            SELECT
                AVG(CAST(completeness_score AS {float_type})) AS avg_comp,
                SUM(CASE WHEN COALESCE(has_conflicts, FALSE) = TRUE THEN 1 ELSE 0 END) AS conflict_cnt
            FROM idr_out.golden_profile_quality
            """
        )
        if qrow:
            raw_avg = row_get(qrow[0], "avg_comp")
            avg_comp = round(float(raw_avg), 4) if raw_avg is not None else None
            conflicts = int(row_get(qrow[0], "conflict_cnt") or 0)
            conflict_rate = round(conflicts / total_profiles, 4)

    avg_conf: Optional[float] = None
    multi_clusters = 0
    clusters_tbl = (
        "idr_out.identity_clusters_current"
        if is_default
        else "idr_out.identity_lens_clusters_current"
    )
    if adapter.table_exists(clusters_tbl):
        if is_default:
            crow = adapter.query(
                f"""
                SELECT
                    AVG(CAST(confidence_score AS {float_type})) AS avg_conf,
                    SUM(CASE WHEN cluster_size > 1 THEN 1 ELSE 0 END) AS multi_cnt
                FROM {clusters_tbl}
                """
            )
            if crow:
                rc = row_get(crow[0], "avg_conf")
                avg_conf = round(float(rc), 4) if rc is not None else None
                multi_clusters = int(row_get(crow[0], "multi_cnt") or 0)
        else:
            crow = adapter.query(
                f"""
                SELECT
                    SUM(CASE WHEN cluster_size > 1 THEN 1 ELSE 0 END) AS multi_cnt
                FROM {clusters_tbl}
                WHERE lens_id = '{sql_lit(lens_id)}'
                """
            )
            if crow:
                multi_clusters = int(row_get(crow[0], "multi_cnt") or 0)

    conflict_by_attr: Dict[str, float] = {}
    if has_prov:
        prows = adapter.query(
            """
            SELECT
                LOWER(attribute_name) AS attr,
                COUNT(*) AS total_rows,
                SUM(CASE WHEN COALESCE(has_conflict, FALSE) = TRUE THEN 1 ELSE 0 END) AS conf_rows
            FROM idr_out.golden_profile_provenance
            GROUP BY 1
            """
        )
        for r in prows:
            attr = str(row_get(r, "attr") or "")
            tot = int(row_get(r, "total_rows") or 0)
            conf = int(row_get(r, "conf_rows") or 0)
            if attr and tot > 0:
                conflict_by_attr[attr] = round(conf / tot, 4)

    summary = QualitySummary(
        total_profiles=total_profiles,
        avg_completeness=avg_comp,
        profiles_with_conflicts=conflicts,
        conflict_rate=conflict_rate,
        avg_confidence=avg_conf,
        multi_entity_clusters=multi_clusters,
        has_quality_table=has_quality,
        has_provenance_table=has_prov,
    )
    return summary, conflict_by_attr


def _profile_attribute(
    adapter,
    golden_table: str,
    col_name: str,
    col_type: str,
    total_profiles: int,
    is_pii: bool,
    pii_reason: Optional[str],
    surv_meta: Dict[str, Any],
    contrib_sources: List[str],
    conflict_rate: Optional[float],
    max_categorical_values: int,
    col_tags: Optional[List[str]] = None,
) -> AttributeSpec:
    dialect_cfg = get_dialect_config(adapter.dialect)
    float_type = dialect_cfg.get("float_type", "DOUBLE")
    string_type = dialect_cfg.get("string_type", "VARCHAR")

    if col_name == "resolved_id":
        role = "key"
    elif is_pii:
        role = "pii_protected"
    else:
        role = infer_sql_category(col_type)

    fill_rate: Optional[float] = None
    distinct_count: Optional[int] = None
    min_val: Any = None
    max_val: Any = None
    avg_val: Optional[float] = None
    top_values: List[Dict[str, Any]] = []

    if total_profiles > 0 and col_name not in ("resolved_id", "run_id", "updated_at"):
        if role == "measure":
            rows = adapter.query(
                f"""
                SELECT
                    COUNT({col_name}) AS nn,
                    COUNT(DISTINCT {col_name}) AS dc,
                    MIN({col_name}) AS min_v,
                    MAX({col_name}) AS max_v,
                    AVG(CAST({col_name} AS {float_type})) AS avg_v
                FROM {golden_table}
                """
            )
            if rows:
                nn = int(row_get(rows[0], "nn") or 0)
                fill_rate = round(nn / total_profiles, 4)
                distinct_count = int(row_get(rows[0], "dc") or 0)
                min_val = json_safe_scalar(row_get(rows[0], "min_v"))
                max_val = json_safe_scalar(row_get(rows[0], "max_v"))
                raw_avg = row_get(rows[0], "avg_v")
                avg_val = round(float(raw_avg), 4) if raw_avg is not None else None
        elif role == "timestamp":
            rows = adapter.query(
                f"""
                SELECT
                    COUNT({col_name}) AS nn,
                    COUNT(DISTINCT {col_name}) AS dc,
                    MIN({col_name}) AS min_v,
                    MAX({col_name}) AS max_v
                FROM {golden_table}
                """
            )
            if rows:
                nn = int(row_get(rows[0], "nn") or 0)
                fill_rate = round(nn / total_profiles, 4)
                distinct_count = int(row_get(rows[0], "dc") or 0)
                min_val = json_safe_scalar(row_get(rows[0], "min_v"))
                max_val = json_safe_scalar(row_get(rows[0], "max_v"))
        else:
            rows = adapter.query(
                f"""
                SELECT COUNT({col_name}) AS nn, COUNT(DISTINCT {col_name}) AS dc
                FROM {golden_table}
                """
            )
            nn = 0
            dc = 0
            if rows:
                nn = int(row_get(rows[0], "nn") or 0)
                dc = int(row_get(rows[0], "dc") or 0)
                fill_rate = round(nn / total_profiles, 4)
                distinct_count = dc
            if (
                not is_pii
                and role in ("dimension", "boolean")
                and dc > 0
                and dc <= _HIGH_CARDINALITY_MAX_DISTINCT
                and (nn <= 20 or (dc / max(nn, 1)) <= _HIGH_CARDINALITY_MAX_RATIO)
                and max_categorical_values > 0
            ):
                trows = adapter.query(
                    f"""
                    SELECT
                        CAST({col_name} AS {string_type}) AS val,
                        COUNT(*) AS cnt
                    FROM {golden_table}
                    WHERE {col_name} IS NOT NULL
                      AND TRIM(CAST({col_name} AS {string_type})) <> ''
                    GROUP BY 1
                    ORDER BY cnt DESC, val ASC
                    LIMIT {int(max_categorical_values)}
                    """
                )
                for tr in trows:
                    v = row_get(tr, "val")
                    if is_safe_categorical_value(v):
                        cnt = int(row_get(tr, "cnt") or 0)
                        top_values.append(
                            {
                                "value": str(v).strip(),
                                "count": cnt,
                                "share": round(cnt / total_profiles, 4),
                            }
                        )

    strat = surv_meta.get("strategy")
    if col_name == "resolved_id":
        desc = "Canonical resolved entity identifier (primary key across Golden Layer)."
    elif col_name in ("run_id", "updated_at"):
        desc = f"Pipeline lineage metadata column ({col_name})."
    elif is_pii:
        desc = f"PII/PHI-protected attribute ({pii_reason}), raw values omitted from semantic catalog."
    else:
        parts = [f"Golden attribute ({role})"]
        if strat:
            parts.append(f"survivorship={strat}")
        if fill_rate is not None:
            parts.append(f"fill_rate={fill_rate:.0%}")
        desc = ", ".join(parts) + "."

    return AttributeSpec(
        name=col_name,
        sql_type=col_type,
        semantic_role=role,
        is_pii_protected=is_pii,
        pii_reason=pii_reason,
        survivorship_strategy=strat,
        source_priority=surv_meta.get("source_priority", []),
        contributing_sources=contrib_sources,
        row_group=surv_meta.get("row_group"),
        fill_rate=fill_rate,
        conflict_rate=conflict_rate,
        distinct_count=distinct_count,
        min_value=min_val,
        max_value=max_val,
        avg_value=avg_val,
        top_values=top_values,
        tags=col_tags or [],
        description=desc,
    )


def build_semantic_catalog(
    adapter,
    lens_id: str = "default",
    max_categorical_values: int = 12,
    extra_pii_columns: Optional[List[str]] = None,
) -> SemanticCatalog:
    """Build a strictly domain-neutral, Zero-PII SemanticCatalog for Golden Layer v2."""
    clean_lens = (lens_id or "default").strip() or "default"
    golden_table = resolve_golden_table_name(clean_lens)
    if not adapter.table_exists(golden_table):
        raise ValueError(
            f"Golden profile table '{golden_table}' does not exist. Run 'idr run' first."
        )

    sources, mapped_id_tokens, attr_sources, attr_meta = _load_sources(adapter)
    surv_map = _load_survivorship(adapter)
    lenses = _load_lenses(adapter)

    total_profiles = int(adapter.query_one(f"SELECT COUNT(*) FROM {golden_table}") or 0)
    entity_kinds = _compute_entity_kinds(adapter, golden_table, clean_lens, sources, total_profiles)
    quality, conflict_by_attr = _compute_quality_and_provenance(adapter, clean_lens, total_profiles)

    raw_cols = adapter.get_table_columns(golden_table)
    attributes: List[AttributeSpec] = []
    pii_excluded: List[str] = []

    for col in raw_cols:
        cname = str(col.get("name") or "").strip().lower()
        ctype = str(col.get("type") or "VARCHAR").strip()
        if not cname:
            continue
        inherited = attr_meta.get(cname, {})
        gp_desc = str(col.get("description") or "").strip()
        combined_desc = " ; ".join(
            p for p in [gp_desc, *inherited.get("descriptions", [])] if p
        ) or None
        combined_tags = normalize_tag_list(
            list(col.get("tags") or []) + list(inherited.get("tags") or [])
        )
        is_pii, pii_reason = classify_pii_column(
            cname,
            mapped_identifier_tokens=mapped_id_tokens,
            extra_pii_columns=extra_pii_columns,
            description=combined_desc,
            tags=combined_tags,
        )
        if is_pii:
            pii_excluded.append(cname)
        attributes.append(
            _profile_attribute(
                adapter=adapter,
                golden_table=golden_table,
                col_name=cname,
                col_type=ctype,
                total_profiles=total_profiles,
                is_pii=is_pii,
                pii_reason=pii_reason,
                surv_meta=surv_map.get(cname, {}),
                contrib_sources=sorted(attr_sources.get(cname, [])),
                conflict_rate=conflict_by_attr.get(cname),
                max_categorical_values=max_categorical_values,
                col_tags=combined_tags,
            )
        )

    rec_completeness = 0.7 if (quality.avg_completeness is None or quality.avg_completeness >= 0.7) else 0.5
    rec_confidence = 0.8 if (quality.avg_confidence is None or quality.avg_confidence >= 0.75) else 0.6
    is_default = clean_lens.lower() == "default"

    return SemanticCatalog(
        generated_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        dialect=getattr(adapter, "dialect", "duckdb"),
        lens_id=clean_lens,
        golden_table=golden_table,
        quality_table="idr_out.golden_profile_quality" if quality.has_quality_table else None,
        provenance_table="idr_out.golden_profile_provenance" if quality.has_provenance_table else None,
        clusters_table=(
            "idr_out.identity_clusters_current" if is_default else "idr_out.identity_lens_clusters_current"
        ),
        entity_kinds=entity_kinds,
        sources=sources,
        lenses=lenses,
        quality=quality,
        attributes=attributes,
        pii_excluded_columns=sorted(pii_excluded),
        recommended_quality_gates={
            "min_completeness": rec_completeness if quality.has_quality_table else None,
            "exclude_conflicts": bool(quality.has_quality_table),
            "min_confidence": rec_confidence,
        },
    )


def to_zero_pii_llm_context(catalog: SemanticCatalog) -> Dict[str, Any]:
    """Produce a compact, strictly Zero-PII payload safe for LLM prompts."""
    safe_attrs = []
    for a in catalog.attributes:
        if a.is_pii_protected or a.name in ("resolved_id", "run_id", "updated_at"):
            continue
        item: Dict[str, Any] = {
            "name": a.name,
            "sql_type": a.sql_type,
            "semantic_role": a.semantic_role,
            "fill_rate": a.fill_rate,
            "distinct_count": a.distinct_count,
        }
        if a.conflict_rate is not None:
            item["conflict_rate"] = a.conflict_rate
        if a.min_value is not None or a.max_value is not None:
            item["min_value"] = a.min_value
            item["max_value"] = a.max_value
        if a.avg_value is not None:
            item["avg_value"] = a.avg_value
        if a.top_values:
            item["top_values"] = [tv.get("value") for tv in a.top_values]
        safe_attrs.append(item)

    return {
        "dialect": catalog.dialect,
        "lens_id": catalog.lens_id,
        "golden_table": catalog.golden_table,
        "entity_kinds": [
            {"entity_kind": ek.entity_kind, "profile_count": ek.profile_count, "share": ek.share}
            for ek in catalog.entity_kinds
        ],
        "quality": {
            "total_profiles": catalog.quality.total_profiles,
            "avg_completeness": catalog.quality.avg_completeness,
            "profiles_with_conflicts": catalog.quality.profiles_with_conflicts,
            "avg_confidence": catalog.quality.avg_confidence,
            "has_quality_table": catalog.quality.has_quality_table,
        },
        "available_non_pii_attributes": safe_attrs,
        "pii_excluded_columns": catalog.pii_excluded_columns,
        "recommended_quality_gates": catalog.recommended_quality_gates,
    }
