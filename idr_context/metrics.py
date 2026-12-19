"""4-dialect governed cohort analytics (`query_golden_metrics`).

Compiles structured dimensions, metrics, and predicates into single-statement
SQL over Golden Layer v2 tables while deterministically enforcing `ContextPolicy`,
Zero-PII column guards, and k-anonymity small-cell suppression.
"""

from __future__ import annotations

import re
from typing import Any, Collection, Dict, List, Optional, Sequence, Tuple

from idr_core.adapters.base import get_dialect_config
from idr_core.config import validate_identifier
from idr_core.segment_sql import row_get, sql_lit, validate_segment_filter_sql
from idr_core.semantic_layer import build_semantic_catalog, resolve_golden_table_name

from .policy import ContextPolicy, PolicyEnforcer, PolicyViolationError

BUILTIN_METRICS = frozenset(
    {
        "entity_count",
        "avg_completeness",
        "avg_confidence",
        "conflict_rate",
        "avg_cluster_size",
    }
)
AGG_METRIC_RE = re.compile(
    r"^(sum|avg|min|max|count_distinct):([a-zA-Z_][a-zA-Z0-9_]*)$",
    re.IGNORECASE,
)
VIRTUAL_DIMENSIONS = frozenset({"_entity_kind", "_has_conflicts"})
MAX_DIMENSIONS = 4
MAX_LIMIT = 200
_NUMERIC_TYPE_HINTS = ("int", "double", "float", "numeric", "decimal", "number", "real", "bigint")


def _parse_metric_spec(
    metric: str,
    *,
    allowed_columns: Collection[str],
    numeric_columns: Optional[Collection[str]],
    float_type: str,
) -> Tuple[str, str, str]:
    """Validate a metric spec and return `(requested_name, sql_alias, sql_expr)`."""
    raw = str(metric or "").strip()
    low = raw.lower()
    if low == "entity_count":
        return "entity_count", "entity_count", "COUNT(*)"
    if low == "avg_completeness":
        return "avg_completeness", "avg_completeness", f"AVG(CAST(_m_completeness AS {float_type}))"
    if low == "avg_confidence":
        return "avg_confidence", "avg_confidence", f"AVG(CAST(_m_confidence AS {float_type}))"
    if low == "conflict_rate":
        return (
            "conflict_rate",
            "conflict_rate",
            "AVG(CASE WHEN _m_has_conflicts THEN 1.0 ELSE 0.0 END)",
        )
    if low == "avg_cluster_size":
        return "avg_cluster_size", "avg_cluster_size", f"AVG(CAST(_m_cluster_size AS {float_type}))"

    match = AGG_METRIC_RE.match(raw)
    if not match:
        raise ValueError(
            f"Unsupported metric '{metric}'. Expected one of {sorted(BUILTIN_METRICS)} "
            "or '<sum|avg|min|max|count_distinct>:<column>'."
        )
    fn = match.group(1).lower()
    col = validate_identifier(match.group(2).lower(), "metric column")
    allowed_set = {c.lower() for c in allowed_columns}
    if col not in allowed_set:
        raise PolicyViolationError(
            f"Metric column '{col}' is not an allowed non-PII golden profile column."
        )
    if fn in ("sum", "avg") and numeric_columns is not None:
        num_set = {c.lower() for c in numeric_columns}
        if col not in num_set:
            raise ValueError(f"Metric '{fn}:{col}' requires a numeric measure column.")

    alias = f"{fn}_{col}"
    if fn == "sum":
        expr = f"SUM(CAST(gp.{col} AS {float_type}))"
    elif fn == "avg":
        expr = f"AVG(CAST(gp.{col} AS {float_type}))"
    elif fn == "min":
        expr = f"MIN(gp.{col})"
    elif fn == "max":
        expr = f"MAX(gp.{col})"
    else:
        expr = f"COUNT(DISTINCT gp.{col})"
    return f"{fn}:{col}", alias, expr


def compile_golden_metrics_sql(
    *,
    dialect: str,
    golden_table: str,
    lens_id: str = "default",
    has_membership: bool = True,
    has_quality: bool = True,
    has_clusters: bool = True,
    dimensions: Sequence[str] = (),
    metrics: Sequence[str] = ("entity_count",),
    filter_sql: str = "1 = 1",
    entity_kind: Optional[str] = None,
    min_completeness: Optional[float] = None,
    exclude_conflicts: bool = False,
    min_confidence: Optional[float] = None,
    k_anonymity: int = 5,
    order_by: Optional[str] = None,
    descending: bool = True,
    limit: int = 50,
    allowed_columns: Collection[str] = (),
    numeric_columns: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Compile 4-dialect single-statement SQL queries for governed cohort analytics."""
    clean_lens = (lens_id or "default").strip() or "default"
    is_default = clean_lens.lower() == "default"
    dialect_cfg = get_dialect_config(dialect)
    float_type = dialect_cfg.get("float_type", "DOUBLE")
    string_type = dialect_cfg.get("string_type", "VARCHAR")

    allowed_set = {c.lower() for c in allowed_columns}
    clean_dims: List[str] = []
    for dim in dimensions:
        d = str(dim or "").strip().lower()
        if not d:
            continue
        if d not in VIRTUAL_DIMENSIONS:
            validate_identifier(d, "dimension")
            if d not in allowed_set:
                raise PolicyViolationError(
                    f"Dimension '{d}' is not an allowed non-PII golden profile column."
                )
        if d not in clean_dims:
            clean_dims.append(d)

    if len(clean_dims) > MAX_DIMENSIONS:
        raise ValueError(f"At most {MAX_DIMENSIONS} dimensions are allowed (got {len(clean_dims)}).")

    clean_filter = validate_segment_filter_sql(filter_sql, allowed_columns=allowed_set)
    req_metrics = list(metrics) if metrics else ["entity_count"]
    parsed_metrics: List[Tuple[str, str, str]] = []
    seen_aliases = set()
    for m in req_metrics:
        req_name, alias, expr = _parse_metric_spec(
            m,
            allowed_columns=allowed_set,
            numeric_columns=numeric_columns,
            float_type=float_type,
        )
        if alias not in seen_aliases:
            seen_aliases.add(alias)
            parsed_metrics.append((req_name, alias, expr))

    clean_limit = max(1, min(int(limit), MAX_LIMIT))
    k_floor = max(1, int(k_anonymity))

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
    prefix_expr = (
        "SPLIT(m.entity_key, ':')[SAFE_OFFSET(0)]"
        if dialect == "bigquery"
        else "SPLIT_PART(m.entity_key, ':', 1)"
    )

    ctes: List[str] = []
    if has_membership:
        m_where = "" if is_default else f"WHERE m.lens_id = '{sql_lit(clean_lens)}'"
        ctes.append(
            f"""_m_kinds AS (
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
        kind_join = "LEFT JOIN _m_kinds ck ON ck.resolved_id = gp.resolved_id"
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
        c_size_expr = "CAST(NULL AS INT64)" if dialect == "bigquery" else "CAST(NULL AS BIGINT)"

    where_preds: List[str] = []
    if entity_kind and str(entity_kind).strip():
        clean_kind = validate_identifier(str(entity_kind).strip().lower(), "entity_kind")
        where_preds.append(f"LOWER({kind_expr}) = '{sql_lit(clean_kind)}'")
    if clean_filter != "1 = 1":
        where_preds.append(f"({clean_filter})")
    if min_completeness is not None:
        if has_quality:
            where_preds.append(f"COALESCE({comp_expr}, 0.0) >= {float(min_completeness)}")
        else:
            where_preds.append("1 = 0")
    if exclude_conflicts and has_quality:
        where_preds.append(f"{conf_flag_expr} = FALSE")
    if min_confidence is not None:
        if is_default and has_clusters:
            where_preds.append(f"COALESCE({c_score_expr}, 0.0) >= {float(min_confidence)}")
        else:
            where_preds.append("1 = 0")

    where_sql = ("WHERE " + " AND ".join(where_preds)) if where_preds else ""

    dim_proj_cols: List[str] = []
    dim_group_cols: List[str] = []
    for d in clean_dims:
        if d == "_entity_kind":
            dim_proj_cols.append("_m_entity_kind AS _entity_kind")
            dim_group_cols.append("_m_entity_kind")
        elif d == "_has_conflicts":
            dim_proj_cols.append("_m_has_conflicts AS _has_conflicts")
            dim_group_cols.append("_m_has_conflicts")
        else:
            dim_proj_cols.append(f"gp.{d} AS {d}")
            dim_group_cols.append(f"gp.{d}")

    attr_proj = ", ".join(f"gp.{c}" for c in sorted(allowed_set))
    gp_cols_sql = f", {attr_proj}" if attr_proj else ""

    ctes.append(
        f"""_m_base AS (
            SELECT
                gp.resolved_id,
                {kind_expr} AS _m_entity_kind,
                {comp_expr} AS _m_completeness,
                {conf_flag_expr} AS _m_has_conflicts,
                {c_score_expr} AS _m_confidence,
                {c_size_expr} AS _m_cluster_size{gp_cols_sql}
            FROM {golden_table} gp
            {kind_join}
            {quality_join}
            {c_join}
            {where_sql}
        )"""
    )
    cte_prefix = "WITH " + ",\n".join(ctes)

    metric_selects = [f"{expr} AS {alias}" for _, alias, expr in parsed_metrics]
    alias_lookup: Dict[str, str] = {}
    for req_name, alias, _ in parsed_metrics:
        alias_lookup[req_name.lower()] = alias
        alias_lookup[alias.lower()] = alias
    for d in clean_dims:
        alias_lookup[d.lower()] = d

    order_alias: Optional[str] = None
    if order_by is not None and str(order_by).strip():
        key = str(order_by).strip().lower()
        if key not in alias_lookup:
            raise ValueError(
                f"order_by '{order_by}' must match one of the requested dimensions or metrics {sorted(alias_lookup)}."
            )
        order_alias = alias_lookup[key]
    elif clean_dims:
        order_alias = parsed_metrics[0][1]

    direction = "DESC" if descending else "ASC"
    order_clause = f"ORDER BY {order_alias} {direction}" if order_alias else ""

    if clean_dims:
        dim_select_sql = ", ".join(dim_proj_cols)
        dim_group_sql = ", ".join(dim_group_cols)
        having_sql = f"HAVING COUNT(*) >= {k_floor}" if k_floor > 1 else ""
        grouped_sql = (
            f"{cte_prefix}\n"
            f"SELECT {dim_select_sql}, {', '.join(metric_selects)}\n"
            f"FROM _m_base gp\n"
            f"GROUP BY {dim_group_sql}\n"
            f"{having_sql}\n"
            f"{order_clause}\n"
            f"LIMIT {clean_limit}"
        )
        summary_sql = (
            f"{cte_prefix},\n"
            f"_m_buckets AS (\n"
            f"    SELECT {dim_group_sql}, COUNT(*) AS _bucket_n\n"
            f"    FROM _m_base gp\n"
            f"    GROUP BY {dim_group_sql}\n"
            f")\n"
            f"SELECT\n"
            f"    COALESCE(SUM(_bucket_n), 0) AS total_matching_entities,\n"
            f"    COALESCE(SUM(CASE WHEN _bucket_n < {k_floor} THEN 1 ELSE 0 END), 0) AS suppressed_buckets,\n"
            f"    COALESCE(SUM(CASE WHEN _bucket_n < {k_floor} THEN _bucket_n ELSE 0 END), 0) AS suppressed_entities\n"
            f"FROM _m_buckets"
        )
    else:
        grouped_sql = (
            f"{cte_prefix}\n"
            f"SELECT {', '.join(metric_selects)}\n"
            f"FROM _m_base gp"
        )
        summary_sql = (
            f"{cte_prefix}\n"
            f"SELECT\n"
            f"    COUNT(*) AS total_matching_entities,\n"
            f"    0 AS suppressed_buckets,\n"
            f"    0 AS suppressed_entities\n"
            f"FROM _m_base"
        )

    return {
        "grouped_sql": grouped_sql,
        "summary_sql": summary_sql,
        "dimensions": clean_dims,
        "metrics": [req_name for req_name, _, _ in parsed_metrics],
        "metric_aliases": [alias for _, alias, _ in parsed_metrics],
        "k_anonymity_floor": k_floor,
        "limit": clean_limit,
    }


def _json_scalar(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, str)):
        return val
    if isinstance(val, float):
        return round(val, 6)
    try:
        return round(float(val), 6)
    except Exception:
        return str(val)


def query_golden_metrics(
    adapter: Any,
    *,
    enforcer: Optional[PolicyEnforcer] = None,
    policy: Optional[ContextPolicy] = None,
    dimensions: Optional[Sequence[str]] = None,
    metrics: Optional[Sequence[str]] = None,
    filter_sql: Optional[str] = None,
    entity_kind: Optional[str] = None,
    lens_id: Optional[str] = None,
    min_completeness: Optional[float] = None,
    exclude_conflicts: bool = False,
    min_confidence: Optional[float] = None,
    order_by: Optional[str] = None,
    descending: bool = True,
    limit: int = 50,
) -> Dict[str, Any]:
    """Execute governed Zero-PII cohort analytics over Golden Layer v2 tables."""
    eff_enforcer = enforcer or PolicyEnforcer(policy)
    eff_lens = eff_enforcer.resolve_lens(lens_id)
    eff_kind = eff_enforcer.resolve_entity_kind(entity_kind)

    golden_table = resolve_golden_table_name(eff_lens)
    if not adapter.table_exists(golden_table):
        raise ValueError(f"Golden profile table '{golden_table}' does not exist. Run 'idr run' first.")

    catalog = build_semantic_catalog(adapter, lens_id=eff_lens)
    allowed_cols = eff_enforcer.resolve_allowed_columns(catalog)
    numeric_cols = {
        attr.name.lower()
        for attr in catalog.attributes
        if attr.name.lower() in allowed_cols
        and (
            attr.semantic_role == "measure"
            or any(hint in (attr.sql_type or "").lower() for hint in _NUMERIC_TYPE_HINTS)
        )
    }

    eff_filter = eff_enforcer.compose_filter(filter_sql, allowed_cols)
    eff_comp, eff_conf, eff_excl = eff_enforcer.enforce_quality_floors(
        min_completeness=min_completeness,
        min_confidence=min_confidence,
        exclude_conflicts=exclude_conflicts,
    )

    is_default = eff_lens.lower() == "default"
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

    compiled = compile_golden_metrics_sql(
        dialect=adapter.dialect,
        golden_table=golden_table,
        lens_id=eff_lens,
        has_membership=has_membership,
        has_quality=has_quality,
        has_clusters=has_clusters,
        dimensions=list(dimensions or ()),
        metrics=list(metrics or ("entity_count",)),
        filter_sql=eff_filter,
        entity_kind=eff_kind,
        min_completeness=eff_comp,
        exclude_conflicts=eff_excl,
        min_confidence=eff_conf,
        k_anonymity=eff_enforcer.policy.privacy.min_k_anonymity,
        order_by=order_by,
        descending=descending,
        limit=limit,
        allowed_columns=allowed_cols,
        numeric_columns=numeric_cols,
    )

    summary_rows = adapter.query(compiled["summary_sql"])
    srow = summary_rows[0] if summary_rows else {}
    total_matching = int(row_get(srow, "total_matching_entities") or 0)
    suppressed_buckets = int(row_get(srow, "suppressed_buckets") or 0)
    suppressed_entities = int(row_get(srow, "suppressed_entities") or 0)
    k_floor = compiled["k_anonymity_floor"]

    rows: List[Dict[str, Any]] = []
    suppressed_rollup = False
    if compiled["dimensions"] or (total_matching >= k_floor and total_matching > 0):
        raw_rows = adapter.query(compiled["grouped_sql"])
        for raw in raw_rows:
            clean_row: Dict[str, Any] = {}
            for d in compiled["dimensions"]:
                clean_row[d] = _json_scalar(row_get(raw, d))
            for alias in compiled["metric_aliases"]:
                clean_row[alias] = _json_scalar(row_get(raw, alias))
            rows.append(clean_row)
    elif 0 < total_matching < k_floor:
        suppressed_rollup = True
        suppressed_buckets = 1
        suppressed_entities = total_matching

    return {
        "status": "ok",
        "dialect": adapter.dialect,
        "golden_table": golden_table,
        "lens_id": eff_lens,
        "entity_kind": eff_kind,
        "dimensions": compiled["dimensions"],
        "metrics": compiled["metrics"],
        "metric_aliases": compiled["metric_aliases"],
        "rows": rows,
        "row_count": len(rows),
        "total_matching_entities": total_matching,
        "k_anonymity_floor": k_floor,
        "suppressed_buckets": suppressed_buckets,
        "suppressed_entities": suppressed_entities,
        "suppressed": suppressed_rollup or suppressed_buckets > 0,
        "policy_applied": eff_enforcer.audit_metadata(
            effective_lens=eff_lens,
            effective_kind=eff_kind,
            effective_filter=eff_filter,
            min_completeness=eff_comp,
            min_confidence=eff_conf,
            exclude_conflicts=eff_excl,
        ),
    }
