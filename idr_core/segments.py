"""Domain-neutral governed segment CRUD, preview, materialization, and AI discovery."""

from __future__ import annotations

import re
from typing import Any, Collection, Dict, List, Optional

from idr_core.adapters.base import get_dialect_config
from idr_core.config import validate_identifier
from idr_core.llm import LLMClient
from idr_core.prompts import get_prompt, render_segment_suggest_user
from idr_core.schema_manager import SchemaManager
from idr_core.segment_sql import (
    SEGMENT_SUGGEST_SCHEMA,
    row_get,
    sql_lit,
    validate_prob,
    validate_segment_filter_sql,
)
from idr_core.semantic_layer import (
    SemanticCatalog,
    build_semantic_catalog,
    resolve_golden_table_name,
    to_zero_pii_llm_context,
)

__all__ = [
    "create_segment",
    "delete_segment",
    "ensure_segment_table",
    "get_segment",
    "list_segments",
    "materialize_segment",
    "preview_segment",
    "suggest_segments_with_ai",
    "validate_segment_filter_sql",
]


def ensure_segment_table(adapter) -> None:
    """Ensure `idr_meta.segment_definition` exists on existing warehouse deployments."""
    if not adapter.table_exists("idr_meta.segment_definition"):
        SchemaManager(adapter).ensure_schema()


def create_segment(
    adapter,
    segment_id: str,
    name: str,
    filter_sql: str = "",
    description: str = "",
    entity_kind: Optional[str] = None,
    lens_id: str = "default",
    min_completeness: Optional[float] = None,
    exclude_conflicts: bool = False,
    min_confidence: Optional[float] = None,
    allowed_columns: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Create or replace a governed segment definition in `idr_meta.segment_definition`."""
    safe_id = validate_identifier(segment_id.strip().lower(), "segment_id")
    clean_lens = (lens_id or "default").strip() or "default"
    if clean_lens.lower() != "default":
        validate_identifier(clean_lens, "lens_id")

    clean_kind: Optional[str] = None
    if entity_kind is not None and str(entity_kind).strip():
        clean_kind = validate_identifier(str(entity_kind).strip().lower(), "entity_kind")

    clean_filter = validate_segment_filter_sql(filter_sql, allowed_columns=allowed_columns)
    comp_gate = validate_prob(min_completeness, "min_completeness")
    conf_gate = validate_prob(min_confidence, "min_confidence")
    clean_name = str(name or safe_id).strip()[:200]
    clean_desc = str(description or "").strip()[:500]

    ensure_segment_table(adapter)
    current_ts = get_dialect_config(adapter.dialect)["current_timestamp"]

    id_lit = sql_lit(safe_id)
    kind_sql = f"'{sql_lit(clean_kind)}'" if clean_kind else "NULL"
    comp_sql = str(comp_gate) if comp_gate is not None else "NULL"
    conf_sql = str(conf_gate) if conf_gate is not None else "NULL"
    excl_sql = "TRUE" if exclude_conflicts else "FALSE"

    adapter.execute(f"DELETE FROM idr_meta.segment_definition WHERE segment_id = '{id_lit}'")
    adapter.execute(
        f"""
        INSERT INTO idr_meta.segment_definition
        (segment_id, name, description, entity_kind, lens_id, filter_sql,
         min_completeness, exclude_conflicts, min_confidence, is_active, updated_at)
        VALUES (
            '{id_lit}',
            '{sql_lit(clean_name)}',
            '{sql_lit(clean_desc)}',
            {kind_sql},
            '{sql_lit(clean_lens)}',
            '{sql_lit(clean_filter)}',
            {comp_sql},
            {excl_sql},
            {conf_sql},
            TRUE,
            {current_ts}
        )
        """
    )

    return {
        "status": "ok",
        "action": "created",
        "segment_id": safe_id,
        "name": clean_name,
        "description": clean_desc,
        "entity_kind": clean_kind,
        "lens_id": clean_lens,
        "filter_sql": clean_filter,
        "min_completeness": comp_gate,
        "exclude_conflicts": bool(exclude_conflicts),
        "min_confidence": conf_gate,
    }


def _normalize_segment_row(r: Dict[str, Any]) -> Dict[str, Any]:
    raw_mc = row_get(r, "min_completeness")
    raw_cf = row_get(r, "min_confidence")
    return {
        "segment_id": str(row_get(r, "segment_id") or ""),
        "name": str(row_get(r, "name") or ""),
        "description": str(row_get(r, "description") or ""),
        "entity_kind": row_get(r, "entity_kind"),
        "lens_id": str(row_get(r, "lens_id") or "default"),
        "filter_sql": str(row_get(r, "filter_sql") or "1 = 1"),
        "min_completeness": float(raw_mc) if raw_mc is not None else None,
        "exclude_conflicts": bool(row_get(r, "exclude_conflicts") or False),
        "min_confidence": float(raw_cf) if raw_cf is not None else None,
        "is_active": bool(row_get(r, "is_active") if row_get(r, "is_active") is not None else True),
        "updated_at": str(row_get(r, "updated_at") or ""),
    }


def list_segments(adapter, active_only: bool = True) -> List[Dict[str, Any]]:
    """List saved segments from `idr_meta.segment_definition`."""
    if not adapter.table_exists("idr_meta.segment_definition"):
        return []
    where = "WHERE COALESCE(is_active, TRUE) = TRUE" if active_only else ""
    rows = adapter.query(
        f"""
        SELECT segment_id, name, description, entity_kind, lens_id, filter_sql,
               min_completeness, exclude_conflicts, min_confidence, is_active, updated_at
        FROM idr_meta.segment_definition
        {where}
        ORDER BY segment_id
        """
    )
    return [_normalize_segment_row(r) for r in rows]


def get_segment(adapter, segment_id: str) -> Optional[Dict[str, Any]]:
    """Fetch a single saved segment definition by ID."""
    safe_id = validate_identifier(segment_id.strip().lower(), "segment_id")
    if not adapter.table_exists("idr_meta.segment_definition"):
        return None
    rows = adapter.query(
        f"""
        SELECT segment_id, name, description, entity_kind, lens_id, filter_sql,
               min_completeness, exclude_conflicts, min_confidence, is_active, updated_at
        FROM idr_meta.segment_definition
        WHERE segment_id = '{sql_lit(safe_id)}'
        """
    )
    return _normalize_segment_row(rows[0]) if rows else None


def delete_segment(adapter, segment_id: str) -> Dict[str, Any]:
    """Delete a saved segment definition from `idr_meta.segment_definition`."""
    safe_id = validate_identifier(segment_id.strip().lower(), "segment_id")
    if not adapter.table_exists("idr_meta.segment_definition"):
        return {"status": "ok", "action": "not_found", "segment_id": safe_id}
    existing = get_segment(adapter, safe_id)
    adapter.execute(f"DELETE FROM idr_meta.segment_definition WHERE segment_id = '{sql_lit(safe_id)}'")
    return {
        "status": "ok",
        "action": "deleted" if existing else "not_found",
        "segment_id": safe_id,
    }


def _build_segment_base_cte(
    adapter,
    *,
    filter_sql: str,
    entity_kind: Optional[str],
    lens_id: str,
    min_completeness: Optional[float],
    exclude_conflicts: bool,
    min_confidence: Optional[float],
) -> Dict[str, str]:
    clean_lens = (lens_id or "default").strip() or "default"
    is_default = clean_lens.lower() == "default"
    golden_table = resolve_golden_table_name(clean_lens)
    if not adapter.table_exists(golden_table):
        raise ValueError(f"Golden profile table '{golden_table}' does not exist. Run 'idr run' first.")

    dialect_cfg = get_dialect_config(adapter.dialect)
    float_type = dialect_cfg.get("float_type", "DOUBLE")
    string_type = dialect_cfg.get("string_type", "VARCHAR")

    membership_tbl = (
        "idr_out.identity_resolved_membership_current"
        if is_default
        else "idr_out.identity_lens_membership_current"
    )
    clusters_tbl = (
        "idr_out.identity_clusters_current"
        if is_default
        else "idr_out.identity_lens_clusters_current"
    )
    has_membership = adapter.table_exists(membership_tbl) and adapter.table_exists("idr_meta.source_table")
    has_quality = is_default and adapter.table_exists("idr_out.golden_profile_quality")
    has_clusters = adapter.table_exists(clusters_tbl)
    has_confidence = is_default and has_clusters

    prefix_expr = (
        "SPLIT(m.entity_key, ':')[SAFE_OFFSET(0)]"
        if adapter.dialect == "bigquery"
        else "SPLIT_PART(m.entity_key, ':', 1)"
    )

    ctes: List[str] = []
    if has_membership:
        m_where = "" if is_default else f"WHERE m.lens_id = '{sql_lit(clean_lens)}'"
        ctes.append(
            f"""_seg_kinds AS (
                SELECT
                    m.resolved_id,
                    MIN(LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person'))) AS entity_kind
                FROM {membership_tbl} m
                LEFT JOIN idr_meta.source_table st
                    ON st.table_id = {prefix_expr}
                {m_where}
                GROUP BY m.resolved_id
            )"""
        )
        kind_expr = "COALESCE(ck.entity_kind, 'person')"
        kind_join = "LEFT JOIN _seg_kinds ck ON ck.resolved_id = gp.resolved_id"
    else:
        kind_expr = f"CAST('person' AS {string_type})"
        kind_join = ""

    if has_quality:
        comp_expr = f"CAST(q.completeness_score AS {float_type})"
        conf_flag_expr = "COALESCE(q.has_conflicts, FALSE)"
        quality_join = "LEFT JOIN idr_out.golden_profile_quality q ON q.resolved_id = gp.resolved_id"
    else:
        comp_expr = f"CAST(NULL AS {float_type})"
        conf_flag_expr = "FALSE"
        quality_join = ""

    if has_clusters:
        if is_default:
            c_join = f"LEFT JOIN {clusters_tbl} c ON c.resolved_id = gp.resolved_id"
            c_score_expr = f"CAST(c.confidence_score AS {float_type})"
            c_size_expr = "c.cluster_size"
        else:
            c_join = (
                f"LEFT JOIN {clusters_tbl} c "
                f"ON c.resolved_id = gp.resolved_id AND c.lens_id = '{sql_lit(clean_lens)}'"
            )
            c_score_expr = f"CAST(NULL AS {float_type})"
            c_size_expr = "c.cluster_size"
    else:
        c_join = ""
        c_score_expr = f"CAST(NULL AS {float_type})"
        c_size_expr = "CAST(NULL AS BIGINT)" if adapter.dialect != "bigquery" else "CAST(NULL AS INT64)"

    kind_cond = (
        f"CASE WHEN LOWER({kind_expr}) = '{sql_lit(entity_kind.strip().lower())}' THEN 1 ELSE 0 END"
        if entity_kind and str(entity_kind).strip()
        else "1"
    )
    attr_cond = f"CASE WHEN ({filter_sql}) THEN 1 ELSE 0 END"

    if min_completeness is None:
        comp_ok = "1"
    elif has_quality:
        comp_ok = f"CASE WHEN COALESCE({comp_expr}, 0.0) >= {float(min_completeness)} THEN 1 ELSE 0 END"
    else:
        comp_ok = "0"

    conflict_ok = (
        f"CASE WHEN {conf_flag_expr} = FALSE THEN 1 ELSE 0 END"
        if (exclude_conflicts and has_quality)
        else "1"
    )

    if min_confidence is None:
        conf_ok = "1"
    elif has_confidence:
        conf_ok = f"CASE WHEN COALESCE({c_score_expr}, 0.0) >= {float(min_confidence)} THEN 1 ELSE 0 END"
    else:
        conf_ok = "0"

    ctes.append(
        f"""_seg_eval AS (
            SELECT
                gp.resolved_id,
                {kind_expr} AS _seg_entity_kind,
                {comp_expr} AS _seg_completeness,
                {conf_flag_expr} AS _seg_has_conflicts,
                {c_score_expr} AS _seg_confidence,
                {c_size_expr} AS _seg_cluster_size,
                {kind_cond} AS _seg_kind_ok,
                {attr_cond} AS _seg_attr_ok,
                {comp_ok} AS _seg_comp_ok,
                {conflict_ok} AS _seg_conflict_ok,
                {conf_ok} AS _seg_conf_ok
            FROM {golden_table} gp
            {kind_join}
            {quality_join}
            {c_join}
        )"""
    )
    return {
        "golden_table": golden_table,
        "cte_sql": "WITH " + ",\n".join(ctes),
        "kind_expr": kind_expr,
        "kind_join": kind_join,
        "quality_join": quality_join,
        "c_join": c_join,
        "comp_expr": comp_expr,
        "conf_flag_expr": conf_flag_expr,
        "c_score_expr": c_score_expr,
        "c_size_expr": c_size_expr,
    }


def _resolve_segment_params(
    adapter,
    *,
    segment_id: Optional[str] = None,
    filter_sql: Optional[str] = None,
    entity_kind: Optional[str] = None,
    lens_id: Optional[str] = None,
    min_completeness: Optional[float] = None,
    exclude_conflicts: Optional[bool] = None,
    min_confidence: Optional[float] = None,
) -> Dict[str, Any]:
    saved: Dict[str, Any] = {}
    if segment_id and filter_sql is None:
        loaded = get_segment(adapter, segment_id)
        if not loaded:
            raise ValueError(f"Segment '{segment_id}' not found in idr_meta.segment_definition")
        saved = loaded

    eff_filter = validate_segment_filter_sql(
        filter_sql if filter_sql is not None else saved.get("filter_sql")
    )
    eff_kind = entity_kind if entity_kind is not None else saved.get("entity_kind")
    if eff_kind is not None and str(eff_kind).strip():
        eff_kind = validate_identifier(str(eff_kind).strip().lower(), "entity_kind")
    else:
        eff_kind = None

    eff_lens = (lens_id or saved.get("lens_id") or "default").strip() or "default"
    if eff_lens.lower() != "default":
        validate_identifier(eff_lens, "lens_id")

    eff_mc = validate_prob(
        min_completeness if min_completeness is not None else saved.get("min_completeness"),
        "min_completeness",
    )
    eff_ec = exclude_conflicts if exclude_conflicts is not None else bool(saved.get("exclude_conflicts", False))
    eff_cf = validate_prob(
        min_confidence if min_confidence is not None else saved.get("min_confidence"),
        "min_confidence",
    )

    return {
        "segment_id": segment_id,
        "filter_sql": eff_filter,
        "entity_kind": eff_kind,
        "lens_id": eff_lens,
        "min_completeness": eff_mc,
        "exclude_conflicts": bool(eff_ec),
        "min_confidence": eff_cf,
    }


def preview_segment(
    adapter,
    *,
    segment_id: Optional[str] = None,
    filter_sql: Optional[str] = None,
    entity_kind: Optional[str] = None,
    lens_id: Optional[str] = None,
    min_completeness: Optional[float] = None,
    exclude_conflicts: Optional[bool] = None,
    min_confidence: Optional[float] = None,
) -> Dict[str, Any]:
    """Dry-run a segment predicate & quality gates returning strictly Zero-PII aggregate counts."""
    params = _resolve_segment_params(
        adapter,
        segment_id=segment_id,
        filter_sql=filter_sql,
        entity_kind=entity_kind,
        lens_id=lens_id,
        min_completeness=min_completeness,
        exclude_conflicts=exclude_conflicts,
        min_confidence=min_confidence,
    )
    parts = _build_segment_base_cte(
        adapter,
        filter_sql=params["filter_sql"],
        entity_kind=params["entity_kind"],
        lens_id=params["lens_id"],
        min_completeness=params["min_completeness"],
        exclude_conflicts=params["exclude_conflicts"],
        min_confidence=params["min_confidence"],
    )
    float_type = get_dialect_config(adapter.dialect).get("float_type", "DOUBLE")

    agg_rows = adapter.query(
        f"""
        {parts['cte_sql']}
        SELECT
            COUNT(*) AS total_profiles,
            SUM(CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1 THEN 1 ELSE 0 END) AS matched_before_gates,
            SUM(
                CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1
                      AND _seg_comp_ok = 1 AND _seg_conflict_ok = 1 AND _seg_conf_ok = 1
                THEN 1 ELSE 0 END
            ) AS matched_after_gates,
            SUM(CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1 AND _seg_comp_ok = 0 THEN 1 ELSE 0 END) AS excluded_comp,
            SUM(CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1 AND _seg_conflict_ok = 0 THEN 1 ELSE 0 END) AS excluded_conf_flag,
            SUM(CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1 AND _seg_conf_ok = 0 THEN 1 ELSE 0 END) AS excluded_conf_score,
            AVG(
                CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1
                      AND _seg_comp_ok = 1 AND _seg_conflict_ok = 1 AND _seg_conf_ok = 1
                THEN CAST(_seg_completeness AS {float_type}) END
            ) AS avg_completeness,
            AVG(
                CASE WHEN _seg_kind_ok = 1 AND _seg_attr_ok = 1
                      AND _seg_comp_ok = 1 AND _seg_conflict_ok = 1 AND _seg_conf_ok = 1
                THEN CAST(_seg_confidence AS {float_type}) END
            ) AS avg_confidence
        FROM _seg_eval
        """
    )
    row = agg_rows[0] if agg_rows else {}
    total_profiles = int(row_get(row, "total_profiles") or 0)
    before = int(row_get(row, "matched_before_gates") or 0)
    after = int(row_get(row, "matched_after_gates") or 0)
    raw_avg_comp = row_get(row, "avg_completeness")
    raw_avg_conf = row_get(row, "avg_confidence")

    kind_rows = adapter.query(
        f"""
        {parts['cte_sql']}
        SELECT _seg_entity_kind AS entity_kind, COUNT(*) AS matched_count
        FROM _seg_eval
        WHERE _seg_kind_ok = 1 AND _seg_attr_ok = 1
          AND _seg_comp_ok = 1 AND _seg_conflict_ok = 1 AND _seg_conf_ok = 1
        GROUP BY 1
        ORDER BY matched_count DESC, entity_kind ASC
        """
    )

    return {
        "segment_id": params["segment_id"],
        "golden_table": parts["golden_table"],
        "lens_id": params["lens_id"],
        "entity_kind": params["entity_kind"],
        "filter_sql": params["filter_sql"],
        "gates": {
            "min_completeness": params["min_completeness"],
            "exclude_conflicts": params["exclude_conflicts"],
            "min_confidence": params["min_confidence"],
        },
        "total_profiles": total_profiles,
        "matched_before_gates": before,
        "matched_after_gates": after,
        "match_rate": round(after / total_profiles, 4) if total_profiles > 0 else 0.0,
        "excluded_by_completeness": int(row_get(row, "excluded_comp") or 0),
        "excluded_by_conflicts": int(row_get(row, "excluded_conf_flag") or 0),
        "excluded_by_confidence": int(row_get(row, "excluded_conf_score") or 0),
        "avg_completeness": round(float(raw_avg_comp), 4) if raw_avg_comp is not None else None,
        "avg_confidence": round(float(raw_avg_conf), 4) if raw_avg_conf is not None else None,
        "entity_kind_breakdown": [
            {
                "entity_kind": str(row_get(kr, "entity_kind") or "person"),
                "count": int(row_get(kr, "matched_count") or 0),
            }
            for kr in kind_rows
        ],
    }


def materialize_segment(adapter, segment_id: str) -> Dict[str, Any]:
    """Materialize a saved segment to `idr_out.segment_<segment_id>` with quality gates applied."""
    safe_id = validate_identifier(segment_id.strip().lower(), "segment_id")
    saved = get_segment(adapter, safe_id)
    if not saved:
        raise ValueError(f"Segment '{safe_id}' not found in idr_meta.segment_definition")

    params = _resolve_segment_params(adapter, segment_id=safe_id)
    parts = _build_segment_base_cte(
        adapter,
        filter_sql=params["filter_sql"],
        entity_kind=params["entity_kind"],
        lens_id=params["lens_id"],
        min_completeness=params["min_completeness"],
        exclude_conflicts=params["exclude_conflicts"],
        min_confidence=params["min_confidence"],
    )

    golden_table = parts["golden_table"]
    raw_cols = adapter.get_table_columns(golden_table)
    gp_col_names = [str(c.get("name") or "").strip().lower() for c in raw_cols if c.get("name")]
    existing_lower = set(gp_col_names)

    select_cols = [f"gp.{col}" for col in gp_col_names]
    current_ts = get_dialect_config(adapter.dialect)["current_timestamp"]

    enrichments = [
        ("entity_kind", f"{parts['kind_expr']} AS entity_kind"),
        ("completeness_score", f"{parts['comp_expr']} AS completeness_score"),
        ("has_conflicts", f"{parts['conf_flag_expr']} AS has_conflicts"),
        ("confidence_score", f"{parts['c_score_expr']} AS confidence_score"),
        ("cluster_size", f"{parts['c_size_expr']} AS cluster_size"),
        ("segment_id", f"'{sql_lit(safe_id)}' AS segment_id"),
        ("materialized_at", f"{current_ts} AS materialized_at"),
    ]
    for col_name, expr_sql in enrichments:
        if col_name not in existing_lower:
            select_cols.append(expr_sql)

    cte_prefix = ""
    if "WITH " in parts["cte_sql"] and "_seg_kinds AS" in parts["cte_sql"]:
        cte_prefix = parts["cte_sql"].split(",\n_seg_eval AS")[0] + "\n"

    where_clauses = [f"({params['filter_sql']})"]
    if params["entity_kind"]:
        where_clauses.append(f"LOWER({parts['kind_expr']}) = '{sql_lit(params['entity_kind'])}'")
    if params["min_completeness"] is not None:
        if parts["quality_join"]:
            where_clauses.append(f"COALESCE({parts['comp_expr']}, 0.0) >= {float(params['min_completeness'])}")
        else:
            where_clauses.append("1 = 0")
    if params["exclude_conflicts"] and parts["quality_join"]:
        where_clauses.append(f"{parts['conf_flag_expr']} = FALSE")
    if params["min_confidence"] is not None:
        if "identity_clusters_current" in parts["c_join"]:
            where_clauses.append(f"COALESCE({parts['c_score_expr']}, 0.0) >= {float(params['min_confidence'])}")
        else:
            where_clauses.append("1 = 0")

    target_table = f"idr_out.segment_{safe_id}"
    cluster_clause = "CLUSTER BY resolved_id" if adapter.dialect == "bigquery" else ""

    adapter.execute(
        f"""
        CREATE OR REPLACE TABLE {target_table} {cluster_clause} AS
        {cte_prefix}SELECT
            {', '.join(select_cols)}
        FROM {golden_table} gp
        {parts['kind_join']}
        {parts['quality_join']}
        {parts['c_join']}
        WHERE {' AND '.join(where_clauses)}
        """
    )

    row_count = int(adapter.query_one(f"SELECT COUNT(*) FROM {target_table}") or 0)
    prev = preview_segment(adapter, segment_id=safe_id)
    return {
        "status": "ok",
        "segment_id": safe_id,
        "target_table": target_table,
        "row_count": row_count,
        "preview": prev,
    }


def suggest_segments_with_ai(
    adapter,
    goal: str,
    client: Optional[LLMClient] = None,
    lens_id: str = "default",
    max_suggestions: int = 5,
    save_valid: bool = False,
) -> Dict[str, Any]:
    """Propose domain-appropriate segments using strictly Zero-PII catalog + live SQL dry-run."""
    catalog: SemanticCatalog = build_semantic_catalog(adapter, lens_id=lens_id)
    zero_pii_ctx = to_zero_pii_llm_context(catalog)
    allowed_cols = {
        a.name.lower()
        for a in catalog.attributes
        if not a.is_pii_protected and a.name not in ("run_id", "updated_at")
    }

    spec = get_prompt("segment.suggest")
    messages = [
        {"role": "system", "content": spec.system},
        {
            "role": "user",
            "content": render_segment_suggest_user(
                zero_pii_ctx, goal, max_suggestions=max_suggestions
            ),
        },
    ]

    llm = client or LLMClient.from_env(adapter=adapter)
    raw_resp = llm.chat_structured(
        messages,
        SEGMENT_SUGGEST_SCHEMA,
        schema_name="segment_suggestions",
        temperature=0.1,
    )
    raw_items = raw_resp.get("segments") if isinstance(raw_resp, dict) else []
    if not isinstance(raw_items, list):
        raw_items = []

    suggestions: List[Dict[str, Any]] = []
    valid_count = 0
    saved_ids: List[str] = []

    for idx, item in enumerate(raw_items[:max_suggestions], start=1):
        if not isinstance(item, dict):
            continue
        raw_id = str(item.get("segment_id") or f"segment_{idx}").strip().lower()
        safe_id = re.sub(r"[^a-z0-9_]", "_", raw_id).strip("_") or f"segment_{idx}"
        if not safe_id[0].isalpha():
            safe_id = f"seg_{safe_id}"

        name = str(item.get("name") or safe_id).strip()
        desc = str(item.get("description") or "").strip()
        rationale = str(item.get("rationale") or "").strip()
        raw_kind = item.get("entity_kind")
        clean_kind = str(raw_kind).strip().lower() if raw_kind and str(raw_kind).strip() else None
        raw_filter = str(item.get("filter_sql") or "").strip()
        min_comp = item.get("min_completeness")
        excl_conf = bool(item.get("exclude_conflicts") or False)
        min_conf = item.get("min_confidence")

        entry: Dict[str, Any] = {
            "segment_id": safe_id,
            "name": name,
            "description": desc,
            "entity_kind": clean_kind,
            "lens_id": catalog.lens_id,
            "filter_sql": raw_filter,
            "min_completeness": min_comp,
            "exclude_conflicts": excl_conf,
            "min_confidence": min_conf,
            "rationale": rationale,
        }

        try:
            validated_filter = validate_segment_filter_sql(raw_filter, allowed_columns=allowed_cols)
            if clean_kind is not None:
                validate_identifier(clean_kind, "entity_kind")
            prev = preview_segment(
                adapter,
                filter_sql=validated_filter,
                entity_kind=clean_kind,
                lens_id=catalog.lens_id,
                min_completeness=min_comp,
                exclude_conflicts=excl_conf,
                min_confidence=min_conf,
            )
            entry["filter_sql"] = validated_filter
            entry["validation_status"] = "valid"
            entry["preview"] = prev
            valid_count += 1
            if save_valid:
                create_segment(
                    adapter,
                    segment_id=safe_id,
                    name=name,
                    filter_sql=validated_filter,
                    description=desc,
                    entity_kind=clean_kind,
                    lens_id=catalog.lens_id,
                    min_completeness=min_comp,
                    exclude_conflicts=excl_conf,
                    min_confidence=min_conf,
                    allowed_columns=allowed_cols,
                )
                saved_ids.append(safe_id)
        except Exception as exc:
            entry["validation_status"] = "rejected"
            entry["validation_error"] = str(exc)

        suggestions.append(entry)

    return {
        "status": "ok",
        "prompt_id": spec.prompt_id,
        "prompt_version": spec.version,
        "lens_id": catalog.lens_id,
        "golden_table": catalog.golden_table,
        "pii_excluded_columns": catalog.pii_excluded_columns,
        "total_proposed": len(suggestions),
        "valid_count": valid_count,
        "saved_ids": saved_ids,
        "suggestions": suggestions,
    }
