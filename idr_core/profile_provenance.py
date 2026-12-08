"""Golden Layer v2: type reconciliation, attribute provenance, quality scores, and lens profiles."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .adapters.base import get_dialect_config
from .config import validate_fqn, validate_identifier
from .config_extensions import read_extensions
from .survivorship import build_ordered_winner_expr

PROVENANCE_COLUMNS = (
    "resolved_id",
    "attribute_name",
    "strategy",
    "winning_source_id",
    "winning_record_key",
    "winning_recency_ts",
    "non_null_candidates",
    "distinct_values",
    "has_conflict",
    "run_id",
)

QUALITY_COLUMNS = (
    "resolved_id",
    "total_attributes",
    "populated_attributes",
    "completeness_score",
    "contributing_sources",
    "conflicting_attributes",
    "has_conflicts",
    "run_id",
    "updated_at",
)

_ROW_SELECTION_STRATEGIES = frozenset(
    {"RECENCY", "EARLIEST", "PRIORITY", "PRIORITY_RECENCY", "LATEST_FROM_SOURCE"}
)


class GoldenProfileOptions(BaseModel):
    """Opt-in Golden Layer v2 options stored in idr_meta.config_extension."""

    model_config = ConfigDict(extra="forbid")

    emit_provenance: bool = False
    emit_quality: bool = False
    lenses: List[str] = Field(default_factory=list)

    @field_validator("lenses", mode="before")
    @classmethod
    def _validate_lenses(cls, value: Any) -> List[str]:
        if value is None:
            return []
        if not isinstance(value, list):
            raise ValueError("golden_profile_options.lenses must be a list of lens IDs")
        cleaned: List[str] = []
        seen: set[str] = set()
        for item in value:
            lid = validate_identifier(str(item).strip(), "golden_profile_options.lenses")
            if lid not in seen:
                seen.add(lid)
                cleaned.append(lid)
        return cleaned


def validate_golden_profile_options(
    raw: Any, config: Optional[Dict[str, Any]] = None
) -> GoldenProfileOptions:
    """Validate golden_profile_options and ensure requested lenses exist in config if present."""
    if raw is None:
        return GoldenProfileOptions()
    if not isinstance(raw, dict):
        raise ValueError("Config 'golden_profile_options' must be a mapping/dict")
    opts = GoldenProfileOptions.model_validate(raw)
    if config is not None and opts.lenses:
        defined_lenses = {
            str(ln.get("id") or ln.get("lens_id") or "").strip()
            for ln in (config.get("lenses") or [])
            if isinstance(ln, dict)
        }
        unknown = [lid for lid in opts.lenses if lid not in defined_lenses]
        if unknown:
            raise ValueError(
                f"golden_profile_options.lenses references unknown lens ID(s): {', '.join(unknown)}"
            )
    return opts


def resolve_golden_profile_options(
    adapter: Any,
    emit_provenance_override: Optional[bool] = None,
    emit_quality_override: Optional[bool] = None,
) -> GoldenProfileOptions:
    """Resolve effective Golden Layer v2 options from config_extension + RunConfig overrides."""
    ext = read_extensions(adapter).get("golden_profile_options")
    opts = GoldenProfileOptions.model_validate(ext) if isinstance(ext, dict) else GoldenProfileOptions()
    if emit_provenance_override is not None:
        opts = opts.model_copy(update={"emit_provenance": bool(emit_provenance_override)})
    if emit_quality_override is not None:
        opts = opts.model_copy(update={"emit_quality": bool(emit_quality_override)})
    return opts


def classify_sql_type(declared_type: str) -> str:
    """Classify a warehouse column type string into a portable family."""
    t = str(declared_type or "").strip().lower()
    if not t:
        return "OTHER"
    if "bool" in t:
        return "BOOLEAN"
    if "timestamp" in t or "datetime" in t:
        return "TIMESTAMP"
    if t == "date" or t.startswith("date("):
        return "DATE"
    if any(k in t for k in ("float", "double", "real", "decimal", "numeric")):
        return "FLOAT"
    if any(k in t for k in ("int", "number", "byteint", "short", "long")):
        return "INTEGER"
    if any(k in t for k in ("char", "text", "string", "clob")):
        return "STRING"
    return "OTHER"


def _family_to_dialect_type(family: str, dialect: str, dialect_cfg: Dict[str, Any]) -> Optional[str]:
    if family == "STRING":
        return dialect_cfg["string_type"]
    if family == "FLOAT":
        return dialect_cfg.get("float_type", "DOUBLE")
    if family == "INTEGER":
        return dialect_cfg["int_type"]
    if family == "TIMESTAMP":
        return dialect_cfg.get("timestamp_type", "TIMESTAMP")
    if family == "DATE":
        return "DATE"
    if family == "BOOLEAN":
        return "BOOL" if dialect == "bigquery" else "BOOLEAN"
    return None


def reconcile_attribute_types(
    sources: Sequence[Dict[str, Any]],
    table_vars: Dict[str, Dict[str, str]],
    rule_map: Dict[str, Dict[str, Any]],
    dialect: str,
    get_table_columns_fn: Callable[[str], Any],
) -> Tuple[Dict[str, Optional[str]], Dict[str, Optional[str]]]:
    """
    Reconcile column type families across contributing sources for safe UNION ALL staging.

    Returns `(cast_map, null_type_map)` keyed by attribute name.
    - `cast_map[attr]` is `None` when all mapped sources agree on one family, otherwise a portable SQL target type.
    - `null_type_map[attr]` is the SQL type used for typed NULL placeholders on unmapped sources.
    """
    d_cfg = get_dialect_config(dialect)
    str_type = d_cfg["string_type"]
    float_type = d_cfg.get("float_type", "DOUBLE")
    ts_type = d_cfg.get("timestamp_type", "TIMESTAMP")

    cols_by_fqn: Dict[str, Dict[str, str]] = {}
    for src in sources:
        tid = str(src["table_id"])
        if tid not in table_vars:
            continue
        fqn = str(src["table_fqn"])
        if fqn in cols_by_fqn:
            continue
        try:
            cols = get_table_columns_fn(fqn) or []
            cols_by_fqn[fqn] = {
                str(c["name"]).lower(): str(c.get("type") or "")
                for c in cols
                if isinstance(c, dict) and c.get("name")
            }
        except Exception:
            cols_by_fqn[fqn] = {}

    cast_map: Dict[str, Optional[str]] = {}
    null_type_map: Dict[str, Optional[str]] = {}
    for attr in rule_map:
        families: List[str] = []
        for src in sources:
            tid = str(src["table_id"])
            if tid not in table_vars or attr not in table_vars[tid]:
                continue
            expr = str(table_vars[tid][attr]).strip().lower()
            col_types = cols_by_fqn.get(str(src["table_fqn"]), {})
            raw_type = col_types.get(expr) or col_types.get(attr.lower(), "")
            fam = classify_sql_type(raw_type)
            if fam != "OTHER" and fam not in families:
                families.append(fam)

        if not families:
            cast_map[attr] = None
            null_type_map[attr] = None
        elif len(families) == 1:
            cast_map[attr] = None
            null_type_map[attr] = _family_to_dialect_type(families[0], dialect, d_cfg)
        else:
            fset = set(families)
            if fset == {"INTEGER", "FLOAT"}:
                target = float_type
            elif fset == {"DATE", "TIMESTAMP"}:
                target = ts_type
            else:
                target = str_type
            cast_map[attr] = target
            null_type_map[attr] = target
    return cast_map, null_type_map


def _ensure_system_table(adapter: Any, table_fqn: str) -> None:
    if adapter.table_exists(table_fqn):
        return
    from .schema_defs import SYSTEM_TABLES
    from .schema_manager import SchemaManager

    sm = SchemaManager(adapter)
    for tdef in SYSTEM_TABLES:
        if tdef.fqn == table_fqn:
            sm._create_table(tdef)
            return


def build_provenance_select_sql(
    dialect: str,
    run_id: str,
    rules: Sequence[Dict[str, Any]],
    source_id_lookup: Dict[str, str],
    staging_ref: str = "idr_work.golden_profile_staging",
) -> str:
    """Build single-statement SELECT UNION ALL SQL extracting per-attribute lineage from staged rows."""
    d_cfg = get_dialect_config(dialect)
    str_type = d_cfg["string_type"]
    ts_type = d_cfg.get("timestamp_type", "TIMESTAMP")
    safe_run = str(run_id).replace("'", "''")
    safe_staging = validate_fqn(staging_ref, "staging_ref")

    queries: List[str] = []
    for rule in rules:
        attr = validate_identifier(str(rule["attribute_name"]), "attribute_name")
        strategy = str(rule["strategy"]).strip().upper()
        safe_strategy = strategy.replace("'", "''")
        recency_expr = f"_idr_recency_{attr}" if rule.get("recency_field") else "recency_ts"

        if rule.get("row_group"):
            grp = validate_identifier(str(rule["row_group"]), "row_group")
            cond = f"_idr_group_{grp} = 1 AND _idr_group_valid_{grp} = 1 AND {attr} IS NOT NULL"
            win_src = f"CAST(MAX(CASE WHEN {cond} THEN source_id ELSE NULL END) AS {str_type}) AS winning_source_id"
            win_key = f"CAST(MAX(CASE WHEN {cond} THEN source_record_key ELSE NULL END) AS {str_type}) AS winning_record_key"
            win_ts = f"CAST(MAX(CASE WHEN {cond} THEN CAST({recency_expr} AS {ts_type}) ELSE NULL END) AS {ts_type}) AS winning_recency_ts"
        elif strategy == "FREQUENCY":
            cond = f"_idr_frequency_rank_{attr} = 1 AND {attr} IS NOT NULL"
            win_src = f"CAST(MAX(CASE WHEN {cond} THEN source_id ELSE NULL END) AS {str_type}) AS winning_source_id"
            win_key = f"CAST(MAX(CASE WHEN {cond} THEN source_record_key ELSE NULL END) AS {str_type}) AS winning_record_key"
            win_ts = f"CAST(MAX(CASE WHEN {cond} THEN CAST({recency_expr} AS {ts_type}) ELSE NULL END) AS {ts_type}) AS winning_recency_ts"
        elif strategy in _ROW_SELECTION_STRATEGIES:
            ordered_rule = {
                **rule,
                "_stable_source_rows": True,
                "_recency_expr": recency_expr,
            }
            strict = strategy == "LATEST_FROM_SOURCE" or (
                strategy == "PRIORITY_RECENCY" and bool(rule.get("strict_source"))
            )
            win_src = build_ordered_winner_expr(
                attr,
                "source_id",
                "winning_source_id",
                ordered_rule,
                dialect,
                source_id_lookup,
                strict,
                cast_type=str_type,
            )
            win_key = build_ordered_winner_expr(
                attr,
                "source_record_key",
                "winning_record_key",
                ordered_rule,
                dialect,
                source_id_lookup,
                strict,
                cast_type=str_type,
            )
            win_ts = build_ordered_winner_expr(
                attr,
                f"CAST({recency_expr} AS {ts_type})",
                "winning_recency_ts",
                ordered_rule,
                dialect,
                source_id_lookup,
                strict,
                cast_type=ts_type,
            )
        else:
            win_src = f"CAST(CASE WHEN COUNT({attr}) > 0 THEN '__AGGREGATED__' ELSE NULL END AS {str_type}) AS winning_source_id"
            win_key = f"CAST(NULL AS {str_type}) AS winning_record_key"
            win_ts = f"CAST(MAX(CASE WHEN {attr} IS NOT NULL THEN CAST({recency_expr} AS {ts_type}) ELSE NULL END) AS {ts_type}) AS winning_recency_ts"

        queries.append(f"""
            SELECT
                resolved_id,
                '{attr}' AS attribute_name,
                '{safe_strategy}' AS strategy,
                {win_src},
                {win_key},
                {win_ts},
                COUNT({attr}) AS non_null_candidates,
                COUNT(DISTINCT CAST({attr} AS {str_type})) AS distinct_values,
                CASE WHEN COUNT(DISTINCT CAST({attr} AS {str_type})) > 1 THEN TRUE ELSE FALSE END AS has_conflict,
                '{safe_run}' AS run_id
            FROM {safe_staging}
            GROUP BY resolved_id
            HAVING COUNT({attr}) > 0
        """)

    return "\nUNION ALL\n".join(queries)


def materialize_profile_provenance(
    adapter: Any,
    run_id: str,
    rules: Sequence[Dict[str, Any]],
    source_id_lookup: Dict[str, str],
    is_incremental: bool = False,
    staging_ref: str = "idr_work.golden_profile_staging",
) -> None:
    """Materialize idr_out.golden_profile_provenance from already-staged survivorship rows."""
    select_sql = build_provenance_select_sql(
        adapter.dialect, run_id, rules, source_id_lookup, staging_ref=staging_ref
    )
    if not select_sql:
        return
    cols_csv = ", ".join(PROVENANCE_COLUMNS)
    if is_incremental and adapter.table_exists("idr_out.golden_profile_provenance"):
        _ensure_system_table(adapter, "idr_out.golden_profile_provenance")
        adapter.execute(
            "DELETE FROM idr_out.golden_profile_provenance "
            "WHERE resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids) "
            "OR resolved_id NOT IN (SELECT resolved_id FROM idr_out.identity_clusters_current)"
        )
        adapter.execute(
            f"INSERT INTO idr_out.golden_profile_provenance ({cols_csv})\n{select_sql}"
        )
    else:
        cluster_clause = " CLUSTER BY resolved_id" if adapter.dialect == "bigquery" else ""
        adapter.execute(
            f"CREATE OR REPLACE TABLE idr_out.golden_profile_provenance{cluster_clause} AS\n{select_sql}"
        )


def materialize_profile_quality(
    adapter: Any,
    run_id: str,
    rules: Sequence[Dict[str, Any]],
    is_incremental: bool = False,
    staging_ref: str = "idr_work.golden_profile_staging",
) -> None:
    """Materialize idr_out.golden_profile_quality from staged survivorship rows."""
    if not rules:
        return
    d_cfg = get_dialect_config(adapter.dialect)
    str_type = d_cfg["string_type"]
    float_type = d_cfg.get("float_type", "DOUBLE")
    current_ts = d_cfg["current_timestamp"]
    safe_run = str(run_id).replace("'", "''")
    safe_staging = validate_fqn(staging_ref, "staging_ref")

    attr_names = [validate_identifier(str(r["attribute_name"]), "attribute_name") for r in rules]
    pop_terms = [f"CASE WHEN COUNT(s.{a}) > 0 THEN 1 ELSE 0 END" for a in attr_names]
    conf_terms = [f"CASE WHEN COUNT(DISTINCT CAST(s.{a} AS {str_type})) > 1 THEN 1 ELSE 0 END" for a in attr_names]
    populated_expr = " + ".join(pop_terms)
    conflict_expr = " + ".join(conf_terms)
    total_attrs = len(attr_names)
    scope_join = (
        "\nINNER JOIN (SELECT DISTINCT resolved_id FROM idr_work.impacted_resolved_ids) imp ON c.resolved_id = imp.resolved_id"
        if is_incremental
        else ""
    )

    select_sql = f"""
        SELECT
            c.resolved_id,
            {total_attrs} AS total_attributes,
            ({populated_expr}) AS populated_attributes,
            CAST(({populated_expr}) AS {float_type}) / {total_attrs}.0 AS completeness_score,
            COUNT(DISTINCT s.source_id) AS contributing_sources,
            ({conflict_expr}) AS conflicting_attributes,
            CASE WHEN ({conflict_expr}) > 0 THEN TRUE ELSE FALSE END AS has_conflicts,
            '{safe_run}' AS run_id,
            {current_ts} AS updated_at
        FROM idr_out.identity_clusters_current c{scope_join}
        LEFT JOIN {safe_staging} s
            ON c.resolved_id = s.resolved_id
        GROUP BY c.resolved_id
    """

    cols_csv = ", ".join(QUALITY_COLUMNS)
    if is_incremental and adapter.table_exists("idr_out.golden_profile_quality"):
        _ensure_system_table(adapter, "idr_out.golden_profile_quality")
        adapter.execute(
            "DELETE FROM idr_out.golden_profile_quality "
            "WHERE resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids) "
            "OR resolved_id NOT IN (SELECT resolved_id FROM idr_out.identity_clusters_current)"
        )
        adapter.execute(
            f"INSERT INTO idr_out.golden_profile_quality ({cols_csv})\n{select_sql}"
        )
    else:
        cluster_clause = " CLUSTER BY resolved_id" if adapter.dialect == "bigquery" else ""
        adapter.execute(
            f"CREATE OR REPLACE TABLE idr_out.golden_profile_quality{cluster_clause} AS\n{select_sql}"
        )


def fetch_profile_provenance_and_quality(
    adapter: Any,
    resolved_id: str,
    mask_fn: Optional[Callable[[Any], Any]] = None,
) -> Tuple[Optional[Dict[str, Dict[str, Any]]], Optional[Dict[str, Any]]]:
    """Fetch per-attribute provenance and profile quality for a single resolved_id when tables exist."""
    prov_map: Optional[Dict[str, Dict[str, Any]]] = None
    quality: Optional[Dict[str, Any]] = None

    try:
        if adapter.table_exists("idr_out.golden_profile_provenance"):
            rows = adapter.query(
                "SELECT attribute_name, strategy, winning_source_id, winning_record_key, "
                "winning_recency_ts, non_null_candidates, distinct_values, has_conflict "
                "FROM idr_out.golden_profile_provenance WHERE resolved_id = ?",
                params=[resolved_id],
            )
            if rows:
                prov_map = {}
                for r in rows:
                    attr = str(r.get("attribute_name") or "")
                    if not attr:
                        continue
                    rkey = r.get("winning_record_key")
                    if mask_fn is not None and rkey is not None:
                        rkey = mask_fn(rkey)
                    prov_map[attr] = {
                        "strategy": r.get("strategy"),
                        "winning_source_id": r.get("winning_source_id"),
                        "winning_record_key": rkey,
                        "winning_recency_ts": str(r.get("winning_recency_ts")) if r.get("winning_recency_ts") else None,
                        "non_null_candidates": int(r.get("non_null_candidates") or 0),
                        "distinct_values": int(r.get("distinct_values") or 0),
                        "has_conflict": bool(r.get("has_conflict")),
                    }
    except Exception:
        prov_map = None

    try:
        if adapter.table_exists("idr_out.golden_profile_quality"):
            qrows = adapter.query(
                "SELECT total_attributes, populated_attributes, completeness_score, "
                "contributing_sources, conflicting_attributes, has_conflicts "
                "FROM idr_out.golden_profile_quality WHERE resolved_id = ?",
                params=[resolved_id],
            )
            if qrows:
                q = qrows[0]
                quality = {
                    "total_attributes": int(q.get("total_attributes") or 0),
                    "populated_attributes": int(q.get("populated_attributes") or 0),
                    "completeness_score": round(float(q.get("completeness_score") or 0.0), 4),
                    "contributing_sources": int(q.get("contributing_sources") or 0),
                    "conflicting_attributes": int(q.get("conflicting_attributes") or 0),
                    "has_conflicts": bool(q.get("has_conflicts")),
                }
    except Exception:
        quality = None

    return prov_map, quality
