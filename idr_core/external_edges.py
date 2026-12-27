"""4-dialect SQL ingestion for external scored pair tables (Splink, Zingg, ML, embeddings)."""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Set, Tuple

from .config import (
    validate_float,
    validate_fqn,
    validate_identifier,
    validate_integer,
    validate_sql_expr,
)

LOGGER = logging.getLogger(__name__)


def _qualify_source_expr(
    raw_expr: Optional[str],
    pair_table_cols: Optional[Set[str]] = None,
    active_source_ids: Optional[Set[str]] = None,
) -> Optional[str]:
    """Treat quoted strings as SQL literals, bare source_ids not in table columns as literals, else column expr."""
    if raw_expr is None:
        return None
    cleaned = str(raw_expr).strip()
    if not cleaned:
        return None
    if cleaned.startswith("'") and cleaned.endswith("'") and len(cleaned) >= 2:
        return cleaned
    cols_lower = {c.lower() for c in (pair_table_cols or set())}
    if cleaned.lower() in cols_lower:
        return f"p.{cleaned}"
    sources_lower = {s.lower() for s in (active_source_ids or set())}
    if cleaned.lower() in sources_lower and "." not in cleaned and "(" not in cleaned:
        escaped = cleaned.replace("'", "''")
        return f"'{escaped}'"
    return cleaned


def _qualify_pair_expr(raw_expr: str, pair_table_cols: Optional[Set[str]] = None) -> str:
    """Prefix bare column references with `p.` when present in the pair table."""
    cleaned = str(raw_expr).strip()
    cols_lower = {c.lower() for c in (pair_table_cols or set())}
    if cleaned.lower() in cols_lower and "." not in cleaned and "(" not in cleaned:
        return f"p.{cleaned}"
    return cleaned


def build_external_edge_sql(
    *,
    dialect: str,
    dialect_cfg: Dict[str, Any],
    run_id: str,
    run_mode: str,
    edge_source_id: str,
    table_fqn: str,
    edge_type: str,
    left_entity_key_expr: str,
    right_entity_key_expr: str,
    left_source_id_expr: Optional[str] = None,
    right_source_id_expr: Optional[str] = None,
    score_expr: Optional[str] = None,
    min_score: float = 0.85,
    max_degree: int = 25,
    match_reason_expr: Optional[str] = None,
    has_multiple_entity_kinds: bool = False,
    pair_table_cols: Optional[Set[str]] = None,
    active_source_ids: Optional[Set[str]] = None,
    has_existing_edges: bool = False,
    has_deleted_entities: bool = False,
) -> Tuple[str, str, str]:
    """
    Build single-statement 4-dialect SQL statements for external scored edge ingestion.

    Returns:
        `(stage_edges_sql, insert_edges_sql, skipped_hubs_sql)`
    """
    validate_identifier(edge_source_id, "external_edge_source.edge_source_id")
    validate_fqn(table_fqn, "external_edge_source.table_fqn")
    clean_type = validate_identifier(edge_type.strip().upper(), "external_edge_source.edge_type")
    validate_sql_expr(left_entity_key_expr, "external_edge_source.left_entity_key_expr")
    validate_sql_expr(right_entity_key_expr, "external_edge_source.right_entity_key_expr")
    if left_source_id_expr:
        validate_sql_expr(left_source_id_expr, "external_edge_source.left_source_id_expr")
    if right_source_id_expr:
        validate_sql_expr(right_source_id_expr, "external_edge_source.right_source_id_expr")
    if score_expr:
        validate_sql_expr(score_expr, "external_edge_source.score_expr")
    if match_reason_expr:
        validate_sql_expr(match_reason_expr, "external_edge_source.match_reason_expr")

    safe_min = validate_float(min_score, "external_edge_source.min_score")
    safe_deg = max(1, validate_integer(max_degree, "external_edge_source.max_degree"))

    str_type = dialect_cfg["string_type"]
    float_type = dialect_cfg.get("float_type", "DOUBLE")
    current_ts = dialect_cfg["current_timestamp"]
    src_prefix = (
        "SPLIT(entity_key, ':')[SAFE_OFFSET(0)]"
        if dialect == "bigquery"
        else "SPLIT_PART(entity_key, ':', 1)"
    )

    l_key = _qualify_pair_expr(left_entity_key_expr, pair_table_cols)
    r_key = _qualify_pair_expr(right_entity_key_expr, pair_table_cols)
    l_src = _qualify_source_expr(left_source_id_expr, pair_table_cols, active_source_ids)
    r_src = _qualify_source_expr(right_source_id_expr, pair_table_cols, active_source_ids)

    left_full_expr = (
        f"CONCAT(CAST({l_src} AS {str_type}), ':', CAST({l_key} AS {str_type}))"
        if l_src
        else f"CAST({l_key} AS {str_type})"
    )
    right_full_expr = (
        f"CONCAT(CAST({r_src} AS {str_type}), ':', CAST({r_key} AS {str_type}))"
        if r_src
        else f"CAST({r_key} AS {str_type})"
    )
    score_sql = (
        f"CAST({_qualify_pair_expr(score_expr, pair_table_cols)} AS {float_type})"
        if score_expr and str(score_expr).strip()
        else f"CAST(1.0 AS {float_type})"
    )
    reason_sql = (
        f"CAST({_qualify_pair_expr(match_reason_expr, pair_table_cols)} AS {str_type})"
        if match_reason_expr and str(match_reason_expr).strip()
        else f"CAST('{edge_source_id}' AS {str_type})"
    )

    if str(run_mode).upper() == "INCR":
        del_pred = (
            "\n            WHERE entity_key NOT IN (SELECT entity_key FROM idr_work.deleted_entities)"
            if has_deleted_entities
            else ""
        )
        known_entities_cte = f"""
            SELECT DISTINCT entity_key
            FROM idr_work.entities_delta
            WHERE run_id = '{run_id}'
            UNION DISTINCT
            SELECT DISTINCT entity_key
            FROM idr_out.identity_resolved_membership_current{del_pred}
        """
    else:
        known_entities_cte = f"""
            SELECT DISTINCT entity_key
            FROM idr_work.entities_delta
            WHERE run_id = '{run_id}'
        """

    kind_select = (
        "LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person'))"
        if has_multiple_entity_kinds
        else "'person'"
    )
    kind_join = (
        f"LEFT JOIN idr_meta.source_table st ON st.table_id = {src_prefix}"
        if has_multiple_entity_kinds
        else ""
    )

    stage_edges_sql = f"""
        CREATE OR REPLACE TABLE idr_work.external_edges_staged AS
        WITH known_entities AS (
            {known_entities_cte}
        ),
        known_with_kind AS (
            SELECT
                ke.entity_key,
                {kind_select} AS entity_kind
            FROM known_entities ke
            {kind_join}
        ),
        raw_pairs AS (
            SELECT
                {left_full_expr} AS raw_left,
                {right_full_expr} AS raw_right,
                {score_sql} AS raw_score,
                {reason_sql} AS raw_reason
            FROM {table_fqn} p
            WHERE {l_key} IS NOT NULL
              AND {r_key} IS NOT NULL
              AND {score_sql} >= {safe_min}
        ),
        scoped_pairs AS (
            SELECT
                CASE WHEN rp.raw_left > rp.raw_right THEN rp.raw_left ELSE rp.raw_right END AS left_entity_key,
                CASE WHEN rp.raw_left > rp.raw_right THEN rp.raw_right ELSE rp.raw_left END AS right_entity_key,
                MAX(rp.raw_score) AS edge_score,
                MIN(COALESCE(rp.raw_reason, '{edge_source_id}')) AS match_reason
            FROM raw_pairs rp
            JOIN known_with_kind kl ON kl.entity_key = rp.raw_left
            JOIN known_with_kind kr ON kr.entity_key = rp.raw_right
            WHERE rp.raw_left != rp.raw_right
              AND kl.entity_kind = kr.entity_kind
            GROUP BY 1, 2
        ),
        entity_degrees AS (
            SELECT entity_key, COUNT(*) AS degree_cnt
            FROM (
                SELECT left_entity_key AS entity_key FROM scoped_pairs
                UNION ALL
                SELECT right_entity_key AS entity_key FROM scoped_pairs
            ) deg
            GROUP BY entity_key
        ),
        exceeded_entities AS (
            SELECT entity_key, degree_cnt
            FROM entity_degrees
            WHERE degree_cnt > {safe_deg}
        )
        SELECT
            sp.left_entity_key,
            sp.right_entity_key,
            CAST('{clean_type}' AS {str_type}) AS identifier_type,
            sp.match_reason AS identifier_value_norm,
            sp.edge_score,
            CASE
                WHEN eel.entity_key IS NOT NULL OR eer.entity_key IS NOT NULL THEN 1
                ELSE 0
            END AS is_hub_skipped
        FROM scoped_pairs sp
        LEFT JOIN exceeded_entities eel ON eel.entity_key = sp.left_entity_key
        LEFT JOIN exceeded_entities eer ON eer.entity_key = sp.right_entity_key
    """.strip()

    incr_edge_filter = ""
    if str(run_mode).upper() == "INCR" and has_existing_edges:
        incr_edge_filter = f"""
          AND (
              EXISTS (
                  SELECT 1 FROM idr_work.entities_delta ed
                  WHERE ed.run_id = '{run_id}'
                    AND (ed.entity_key = s.left_entity_key OR ed.entity_key = s.right_entity_key)
              )
              OR NOT EXISTS (
                  SELECT 1 FROM idr_out.identity_edges_current cur
                  WHERE cur.left_entity_key = s.left_entity_key
                    AND cur.right_entity_key = s.right_entity_key
                    AND cur.identifier_type = s.identifier_type
                    AND COALESCE(cur.edge_score, 1.0) = COALESCE(s.edge_score, 1.0)
              )
          )
        """.strip()

    insert_edges_sql = f"""
        INSERT INTO idr_work.edges_new
            (left_entity_key, right_entity_key, identifier_type, identifier_value_norm, edge_score)
        SELECT
            s.left_entity_key,
            s.right_entity_key,
            s.identifier_type,
            s.identifier_value_norm,
            s.edge_score
        FROM idr_work.external_edges_staged s
        WHERE s.is_hub_skipped = 0
        {incr_edge_filter}
    """.strip()

    skipped_hubs_sql = f"""
        INSERT INTO idr_out.skipped_identifier_groups
            (run_id, identifier_type, identifier_value_norm, group_size, max_allowed, sample_entity_keys, reason, skipped_at)
        SELECT
            '{run_id}' AS run_id,
            '{clean_type}' AS identifier_type,
            CONCAT('ext_hub:', entity_key) AS identifier_value_norm,
            COUNT(*) AS group_size,
            {safe_deg} AS max_allowed,
            entity_key AS sample_entity_keys,
            'EXCEEDED_EXTERNAL_MAX_DEGREE' AS reason,
            {current_ts} AS skipped_at
        FROM (
            SELECT left_entity_key AS entity_key
            FROM idr_work.external_edges_staged
            WHERE is_hub_skipped = 1
            UNION ALL
            SELECT right_entity_key AS entity_key
            FROM idr_work.external_edges_staged
            WHERE is_hub_skipped = 1
        ) hubs
        GROUP BY entity_key
        HAVING COUNT(*) > {safe_deg}
    """.strip()

    return stage_edges_sql, insert_edges_sql, skipped_hubs_sql


def count_active_external_sources(adapter: Any) -> int:
    """Return number of active configured external edge sources (0 if table missing)."""
    try:
        if not adapter.table_exists("idr_meta.external_edge_source"):
            return 0
        return int(
            adapter.query_one(
                "SELECT COUNT(*) FROM idr_meta.external_edge_source WHERE is_active = TRUE"
            )
            or 0
        )
    except Exception:
        return 0


def ingest_external_edges(stage: Any, run_mode: str) -> int:
    """Ingest all active `idr_meta.external_edge_source` tables into `idr_work.edges_new`."""
    adapter = stage.adapter
    try:
        if not adapter.table_exists("idr_meta.external_edge_source"):
            return 0
        sources = adapter.query(
            """
            SELECT edge_source_id, table_fqn, edge_type,
                   left_entity_key_expr, right_entity_key_expr,
                   left_source_id_expr, right_source_id_expr,
                   score_expr, min_score, max_degree, match_reason_expr
            FROM idr_meta.external_edge_source
            WHERE is_active = TRUE
            ORDER BY edge_source_id ASC
            """
        )
    except Exception:
        return 0

    if not sources:
        return 0

    try:
        active_source_ids = {
            str(r["table_id"])
            for r in (
                adapter.query("SELECT table_id FROM idr_meta.source_table WHERE is_active = TRUE")
                or []
            )
            if r.get("table_id")
        }
    except Exception:
        active_source_ids = set()

    total_ingested = 0
    multi_kind = stage._has_multiple_entity_kinds()
    dialect = adapter.dialect
    dialect_cfg = stage._dialect

    for src in sources:
        edge_id = str(src["edge_source_id"])
        table_fqn = str(src["table_fqn"])
        try:
            pair_cols = {
                str(c["name"])
                for c in (adapter.get_table_columns(table_fqn) or [])
                if c.get("name")
            }
        except Exception:
            pair_cols = set()

        stage_sql, insert_sql, skipped_sql = build_external_edge_sql(
            dialect=dialect,
            dialect_cfg=dialect_cfg,
            run_id=stage.run_id,
            run_mode=run_mode,
            edge_source_id=edge_id,
            table_fqn=table_fqn,
            edge_type=str(src["edge_type"] or "EXT_ML"),
            left_entity_key_expr=str(src["left_entity_key_expr"]),
            right_entity_key_expr=str(src["right_entity_key_expr"]),
            left_source_id_expr=src.get("left_source_id_expr"),
            right_source_id_expr=src.get("right_source_id_expr"),
            score_expr=src.get("score_expr"),
            min_score=float(src["min_score"] if src.get("min_score") is not None else 0.85),
            max_degree=int(src["max_degree"] if src.get("max_degree") is not None else 25),
            match_reason_expr=src.get("match_reason_expr"),
            has_multiple_entity_kinds=multi_kind,
            pair_table_cols=pair_cols,
            active_source_ids=active_source_ids,
            has_existing_edges=adapter.table_exists("idr_out.identity_edges_current"),
            has_deleted_entities=adapter.table_exists("idr_work.deleted_entities"),
        )

        adapter.execute(stage_sql)
        adapter.execute(insert_sql)

        accepted = int(
            adapter.query_one(
                "SELECT COUNT(*) FROM idr_work.external_edges_staged WHERE is_hub_skipped = 0"
            )
            or 0
        )
        skipped_cnt = int(
            adapter.query_one(
                "SELECT COUNT(*) FROM idr_work.external_edges_staged WHERE is_hub_skipped = 1"
            )
            or 0
        )
        is_dry_run = bool(
            getattr(stage.ctx, "dry_run", False)
            or getattr(getattr(stage, "config", None), "dry_run", False)
        )
        if skipped_cnt > 0 and not is_dry_run:
            try:
                adapter.execute(skipped_sql)
            except Exception:
                pass

        total_ingested += accepted

    return total_ingested


def list_external_edge_sources(adapter: Any) -> List[Dict[str, Any]]:
    """Return configured external edge sources from `idr_meta.external_edge_source`."""
    if not adapter.table_exists("idr_meta.external_edge_source"):
        return []
    rows = adapter.query(
        """
        SELECT edge_source_id, table_fqn, edge_type,
               left_entity_key_expr, right_entity_key_expr,
               left_source_id_expr, right_source_id_expr,
               score_expr, min_score, max_degree, match_reason_expr, is_active
        FROM idr_meta.external_edge_source
        ORDER BY edge_source_id ASC
        """
    )
    return list(rows or [])


def upsert_external_edge_source(adapter: Any, spec: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and persist an external edge source via dialect-aware UPSERT."""
    from .config.sql_helpers import build_bq_type_map, build_single_upsert
    from .config_schema import ExternalEdgeSourceSpec

    parsed = ExternalEdgeSourceSpec.model_validate(spec)
    validate_identifier(parsed.id, "external_edge_source.id")
    validate_fqn(parsed.table, "external_edge_source.table")
    clean_type = validate_identifier(parsed.edge_type.strip().upper(), "edge_type")
    validate_sql_expr(parsed.left_entity_key, "left_entity_key")
    validate_sql_expr(parsed.right_entity_key, "right_entity_key")
    if parsed.left_source:
        validate_sql_expr(parsed.left_source, "left_source")
    if parsed.right_source:
        validate_sql_expr(parsed.right_source, "right_source")
    if parsed.score_expr:
        validate_sql_expr(parsed.score_expr, "score_expr")
    if parsed.match_reason_expr:
        validate_sql_expr(parsed.match_reason_expr, "match_reason_expr")

    data = {
        "edge_source_id": parsed.id,
        "table_fqn": parsed.table,
        "edge_type": clean_type,
        "left_entity_key_expr": parsed.left_entity_key,
        "right_entity_key_expr": parsed.right_entity_key,
        "left_source_id_expr": parsed.left_source,
        "right_source_id_expr": parsed.right_source,
        "score_expr": parsed.score_expr,
        "min_score": float(parsed.min_score),
        "max_degree": int(parsed.max_degree),
        "match_reason_expr": parsed.match_reason_expr,
        "is_active": bool(parsed.is_active),
    }
    bq_map = build_bq_type_map() if adapter.dialect == "bigquery" else None
    sql = build_single_upsert(adapter.dialect, "idr_meta.external_edge_source", ["edge_source_id"], data, bq_map)
    adapter.execute(sql)
    return data


def delete_external_edge_source(adapter: Any, edge_source_id: str) -> bool:
    """Delete an external edge source by ID; returns True if it existed."""
    clean_id = validate_identifier(edge_source_id, "edge_source_id")
    if not adapter.table_exists("idr_meta.external_edge_source"):
        return False
    exists = (
        adapter.query_one(
            f"SELECT COUNT(*) FROM idr_meta.external_edge_source WHERE edge_source_id = '{clean_id}'"
        )
        or 0
    )
    if not exists:
        return False
    adapter.execute(
        f"DELETE FROM idr_meta.external_edge_source WHERE edge_source_id = '{clean_id}'"
    )
    return True


def register_external_edges_subparsers(
    ext_parser: Any,
    add_connection_args: Any,
) -> None:
    """Register `idr external-edges list|add|remove` CLI subcommands."""
    subs = ext_parser.add_subparsers(dest="external_edges_cmd", help="External edge source commands")

    p_list = subs.add_parser("list", help="List configured external scored edge sources")
    p_list.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(p_list, include_dataset=True)

    p_add = subs.add_parser("add", help="Add or update an external scored edge source")
    p_add.add_argument("edge_source_id", help="Unique external edge source ID (e.g. splink_person)")
    p_add.add_argument("--table", required=True, help="Scored pair table FQN")
    p_add.add_argument("--edge-type", default="EXT_ML", help="Edge identifier_type label (default: EXT_ML)")
    p_add.add_argument("--left-key", required=True, help="SQL expression for left entity key")
    p_add.add_argument("--right-key", required=True, help="SQL expression for right entity key")
    p_add.add_argument("--left-source", default=None, help="Optional left source_id column or literal")
    p_add.add_argument("--right-source", default=None, help="Optional right source_id column or literal")
    p_add.add_argument("--score-expr", default=None, help="Optional SQL expression yielding score in [0,1]")
    p_add.add_argument("--min-score", type=float, default=0.85, help="Minimum accepted score (default: 0.85)")
    p_add.add_argument("--max-degree", type=int, default=25, help="Max degree per entity hub cap (default: 25)")
    p_add.add_argument("--reason-expr", default=None, help="Optional SQL expression for match_value provenance")
    p_add.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(p_add, include_dataset=True)

    p_rem = subs.add_parser("remove", help="Remove an external scored edge source")
    p_rem.add_argument("edge_source_id", help="External edge source ID to delete")
    p_rem.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(p_rem, include_dataset=True)


def handle_external_edges(args: Any, get_adapter_fn: Any) -> int:
    """Handle `idr external-edges list|add|remove` CLI invocation."""
    import json
    import sys

    adapter = get_adapter_fn(args)
    use_json = bool(getattr(args, "json_output", False))
    try:
        cmd = getattr(args, "external_edges_cmd", None)
        if cmd == "list":
            rows = list_external_edge_sources(adapter)
            if use_json:
                print(json.dumps({"external_edges": rows}, indent=2, default=str))
            else:
                print(f"External edge sources ({len(rows)}):")
                for r in rows:
                    print(
                        f"  - {r['edge_source_id']} [{r['edge_type']}] <- {r['table_fqn']} "
                        f"(min_score={r.get('min_score')}, max_degree={r.get('max_degree')})"
                    )
            return 0
        if cmd == "add":
            saved = upsert_external_edge_source(
                adapter,
                {
                    "id": args.edge_source_id,
                    "table": args.table,
                    "edge_type": args.edge_type,
                    "left_entity_key": args.left_key,
                    "right_entity_key": args.right_key,
                    "left_source": args.left_source,
                    "right_source": args.right_source,
                    "score_expr": args.score_expr,
                    "min_score": args.min_score,
                    "max_degree": args.max_degree,
                    "match_reason_expr": args.reason_expr,
                    "is_active": True,
                },
            )
            payload = {"status": "ok", "action": "upserted", "external_edge": saved}
            if use_json:
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(f"Saved external edge source '{saved['edge_source_id']}' ({saved['edge_type']}).")
            return 0
        if cmd == "remove":
            deleted = delete_external_edge_source(adapter, args.edge_source_id)
            payload = {"status": "ok" if deleted else "not_found", "edge_source_id": args.edge_source_id}
            if use_json:
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(
                    f"Removed external edge source '{args.edge_source_id}'."
                    if deleted
                    else f"External edge source '{args.edge_source_id}' not found."
                )
            return 0 if deleted else 1
        return 1
    except Exception as exc:
        if use_json:
            print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        else:
            print(f"External edges error: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()

