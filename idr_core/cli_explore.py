"""Discovery, cluster inspection, golden profile, and run history CLI handlers."""

from __future__ import annotations

import json
import sys
from typing import Any, Callable, Dict, List, Optional

from idr_core.activation_delta import query_activation_delta
from idr_core.adapters.base import get_dialect_config
from idr_core.config import validate_identifier
from idr_core.profile_provenance import fetch_profile_provenance_and_quality

SYSTEM_SCHEMAS = {"idr_meta", "idr_work", "idr_out"}


def _sql_lit(value: str) -> str:
    return str(value).replace("'", "''")


def _str_type(adapter) -> str:
    return get_dialect_config(getattr(adapter, "dialect", "duckdb")).get("string_type", "VARCHAR")


def _normalize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in row.items():
        if v is None or isinstance(v, (str, int, float, bool, list, dict)):
            out[k] = v
        else:
            out[k] = str(v)
    return out


def _is_system_table(table_fqn: str, adapter=None) -> bool:
    parts = [p.strip().lower() for p in table_fqn.split(".") if p.strip()]
    if len(parts) < 2:
        return False
    schema_name = parts[-2]
    if schema_name in SYSTEM_SCHEMAS:
        return True
    mapping = getattr(adapter, "schema_mapping", None) or {}
    mapped = {str(v).lower() for v in mapping.values() if v}
    return schema_name in mapped


def register_explore_subparsers(
    parsers: Dict[str, Any],
    add_connection_args: Callable[..., None],
) -> None:
    """Register subcommands for `discover`, `clusters`, `profiles`, and `runs`."""
    # === idr discover ===
    discover_subs = parsers["discover"].add_subparsers(dest="discover_cmd", help="Discovery commands")
    dt_p = discover_subs.add_parser("tables", help="List warehouse tables")
    dt_p.add_argument("--schema", help="Optional schema/dataset filter")
    dt_p.add_argument("--include-system", action="store_true", help="Include idr_meta/idr_work/idr_out tables")
    dt_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(dt_p, include_dataset=True)

    dc_p = discover_subs.add_parser("columns", help="List columns and types for a table")
    dc_p.add_argument("table", help="Table FQN (e.g. raw.customers)")
    dc_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(dc_p, include_dataset=True)

    # === idr clusters ===
    clusters_subs = parsers["clusters"].add_subparsers(dest="clusters_cmd", help="Cluster commands")
    cl_p = clusters_subs.add_parser("list", help="List resolved identity clusters")
    cl_p.add_argument("--limit", type=int, default=25, help="Max clusters to return (default: 25)")
    cl_p.add_argument("--min-size", type=int, default=1, help="Minimum cluster size (default: 1)")
    cl_p.add_argument("--max-confidence", type=float, default=None, help="Maximum confidence score filter")
    cl_p.add_argument("--lens", default="default", help="Lens ID or 'default' (default: default)")
    cl_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(cl_p, include_dataset=True)

    cs_p = clusters_subs.add_parser("search", help="Search clusters by identifier value, entity_key, or resolved_id")
    cs_p.add_argument("query", help="Search substring")
    cs_p.add_argument("--type", dest="identifier_type", help="Optional identifier type filter (e.g. EMAIL)")
    cs_p.add_argument("--limit", type=int, default=25, help="Max matches to return (default: 25)")
    cs_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(cs_p, include_dataset=True)

    cg_p = clusters_subs.add_parser("get", help="Inspect full details of a resolved cluster")
    cg_p.add_argument("resolved_id", help="Resolved cluster ID")
    cg_p.add_argument("--lens", default="default", help="Lens ID or 'default' (default: default)")
    cg_p.add_argument("--max-entities", type=int, default=100, help="Max entities to display (default: 100)")
    cg_p.add_argument("--max-edges", type=int, default=200, help="Max edges to display (default: 200)")
    cg_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(cg_p, include_dataset=True)

    # === idr profiles ===
    profiles_subs = parsers["profiles"].add_subparsers(dest="profiles_cmd", help="Golden profile commands")
    pg_p = profiles_subs.add_parser("get", help="Get golden profile, provenance, and quality for a cluster")
    pg_p.add_argument("resolved_id", help="Resolved cluster ID")
    pg_p.add_argument("--lens", default="default", help="Lens ID or 'default' (default: default)")
    pg_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(pg_p, include_dataset=True)

    pq_p = profiles_subs.add_parser("quality", help="Inspect golden profile completeness & conflict telemetry")
    pq_p.add_argument("--min-completeness", type=float, default=None, help="Minimum completeness score [0..1]")
    pq_p.add_argument("--max-completeness", type=float, default=None, help="Maximum completeness score [0..1]")
    pq_p.add_argument("--conflicts-only", action="store_true", help="Only return profiles with attribute conflicts")
    pq_p.add_argument("--limit", type=int, default=50, help="Max profiles to return (default: 50)")
    pq_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(pq_p, include_dataset=True)

    # === idr runs ===
    runs_subs = parsers["runs"].add_subparsers(dest="runs_cmd", help="Run telemetry commands")
    rl_p = runs_subs.add_parser("list", help="List recent IDR runs")
    rl_p.add_argument("--limit", type=int, default=20, help="Max runs to show (default: 20)")
    rl_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(rl_p, include_dataset=True)

    rg_p = runs_subs.add_parser("get", help="Get detailed metrics and stages for a run")
    rg_p.add_argument("run_id", help="Run ID")
    rg_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(rg_p, include_dataset=True)

    rd_p = runs_subs.add_parser("delta", help="Query activation delta changelog rows")
    rd_p.add_argument("--run-id", default=None, help="Run ID (defaults to latest emitted delta run)")
    rd_p.add_argument(
        "--change-type",
        default=None,
        help="Optional change type filter (NEW, MERGED, SPLIT, PROFILE_CHANGED, RETIRED_MERGED, RETIRED_DELETED)",
    )
    rd_p.add_argument("--lens", default="default", help="Lens ID (default: default)")
    rd_p.add_argument("--limit", type=int, default=50, help="Max delta rows to return (default: 50)")
    rd_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(rd_p, include_dataset=True)


def handle_discover(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr discover tables|columns`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        if args.discover_cmd == "tables":
            raw_tables = adapter.list_tables(schema=getattr(args, "schema", None)) or []
            if not getattr(args, "include_system", False):
                tables = [t for t in raw_tables if not _is_system_table(t, adapter)]
            else:
                tables = list(raw_tables)
            tables = sorted(tables)
            if getattr(args, "json_output", False):
                print(json.dumps({"schema": getattr(args, "schema", None), "tables": tables}, indent=2))
            else:
                print(f"Discovered Tables ({len(tables)}):")
                for t in tables:
                    print(f"  - {t}")
            return 0

        if args.discover_cmd == "columns":
            cols = adapter.get_table_columns(args.table) or []
            if getattr(args, "json_output", False):
                print(json.dumps({"table": args.table, "columns": cols}, indent=2, default=str))
            else:
                print(f"Columns for {args.table} ({len(cols)}):")
                for c in cols:
                    print(f"  - {c.get('name')} ({c.get('type')})")
            return 0
        return 0
    except Exception as exc:
        print(f"Discovery failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def handle_clusters(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr clusters list|search|get`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        if args.clusters_cmd == "list":
            limit = max(1, min(int(getattr(args, "limit", 25) or 25), 500))
            min_size = max(1, int(getattr(args, "min_size", 1) or 1))
            lens = (getattr(args, "lens", "default") or "default").strip()
            max_conf = getattr(args, "max_confidence", None)

            if lens != "default":
                safe_lens = validate_identifier(lens, "lens_id")
                if not adapter.table_exists("idr_out.identity_lens_clusters_current"):
                    rows: List[Dict[str, Any]] = []
                else:
                    rows = adapter.query(
                        f"""
                        SELECT lens_id, resolved_id, cluster_size
                        FROM idr_out.identity_lens_clusters_current
                        WHERE lens_id = '{_sql_lit(safe_lens)}'
                          AND cluster_size >= {min_size}
                        ORDER BY cluster_size DESC, resolved_id ASC
                        LIMIT {limit}
                        """
                    )
            else:
                if not adapter.table_exists("idr_out.identity_clusters_current"):
                    rows = []
                else:
                    cols = {c["name"].lower() for c in adapter.get_table_columns("idr_out.identity_clusters_current")}
                    fanout_col = ", subject_fanout" if "subject_fanout" in cols else ""
                    where = [f"cluster_size >= {min_size}"]
                    if max_conf is not None:
                        where.append(f"COALESCE(confidence_score, 1.0) <= {float(max_conf)}")
                    rows = adapter.query(
                        f"""
                        SELECT resolved_id, cluster_size, confidence_score, edge_count, primary_reason{fanout_col}
                        FROM idr_out.identity_clusters_current
                        WHERE {' AND '.join(where)}
                        ORDER BY cluster_size DESC, resolved_id ASC
                        LIMIT {limit}
                        """
                    )

            clean_rows = [_normalize_row(r) for r in (rows or [])]
            if getattr(args, "json_output", False):
                print(json.dumps({"lens": lens, "clusters": clean_rows}, indent=2))
            else:
                print(f"Clusters ({len(clean_rows)}, lens={lens}):")
                for r in clean_rows:
                    conf = r.get("confidence_score")
                    conf_s = f" conf={conf:.2f}" if isinstance(conf, (int, float)) else ""
                    print(f"  - {r['resolved_id']}: size={r.get('cluster_size')}{conf_s}")
            return 0

        if args.clusters_cmd == "search":
            limit = max(1, min(int(getattr(args, "limit", 25) or 25), 500))
            q_lit = _sql_lit(args.query)
            id_type = getattr(args, "identifier_type", None)
            rows = []
            if adapter.table_exists("idr_out.identity_resolved_membership_current"):
                if adapter.table_exists("idr_out.identity_identifiers_current"):
                    type_clause = (
                        f" AND UPPER(i.identifier_type) = UPPER('{_sql_lit(id_type)}')"
                        if id_type
                        else ""
                    )
                    rows = adapter.query(
                        f"""
                        SELECT DISTINCT
                            m.resolved_id,
                            m.entity_key,
                            i.identifier_type,
                            i.identifier_value_norm
                        FROM idr_out.identity_resolved_membership_current m
                        LEFT JOIN idr_out.identity_identifiers_current i
                            ON m.entity_key = i.entity_key
                        WHERE (
                            LOWER(COALESCE(i.identifier_value_norm, '')) LIKE LOWER('%{q_lit}%')
                            OR LOWER(m.entity_key) LIKE LOWER('%{q_lit}%')
                            OR LOWER(m.resolved_id) LIKE LOWER('%{q_lit}%')
                        ){type_clause}
                        ORDER BY m.resolved_id ASC, m.entity_key ASC
                        LIMIT {limit}
                        """
                    )
                else:
                    rows = adapter.query(
                        f"""
                        SELECT resolved_id, entity_key
                        FROM idr_out.identity_resolved_membership_current
                        WHERE LOWER(entity_key) LIKE LOWER('%{q_lit}%')
                           OR LOWER(resolved_id) LIKE LOWER('%{q_lit}%')
                        ORDER BY resolved_id ASC, entity_key ASC
                        LIMIT {limit}
                        """
                    )
            matches = [_normalize_row(r) for r in (rows or [])]
            if getattr(args, "json_output", False):
                print(json.dumps({"query": args.query, "matches": matches}, indent=2))
            else:
                print(f"Cluster Search '{args.query}' ({len(matches)} match(es)):")
                for m in matches:
                    ident = (
                        f" [{m.get('identifier_type')}={m.get('identifier_value_norm')}]"
                        if m.get("identifier_value_norm")
                        else ""
                    )
                    print(f"  - {m['resolved_id']} <- {m['entity_key']}{ident}")
            return 0

        if args.clusters_cmd == "get":
            return _handle_cluster_get(adapter, args)
        return 0
    except ValueError as exc:
        print(f"Invalid argument: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Cluster query failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def _handle_cluster_get(adapter, args) -> int:
    rid = args.resolved_id
    rid_lit = _sql_lit(rid)
    lens = (getattr(args, "lens", "default") or "default").strip()
    max_entities = max(1, min(int(getattr(args, "max_entities", 100) or 100), 5000))
    max_edges = max(1, min(int(getattr(args, "max_edges", 200) or 200), 10000))

    if lens != "default":
        safe_lens = validate_identifier(lens, "lens_id")
        if not adapter.table_exists("idr_out.identity_lens_clusters_current"):
            print(f"Cluster {rid} not found for lens '{safe_lens}'.", file=sys.stderr)
            return 1
        cluster_rows = adapter.query(
            f"""
            SELECT lens_id, resolved_id, cluster_size
            FROM idr_out.identity_lens_clusters_current
            WHERE lens_id = '{_sql_lit(safe_lens)}' AND resolved_id = '{rid_lit}'
            """
        )
        membership_subquery = (
            "SELECT entity_key FROM idr_out.identity_lens_membership_current "
            f"WHERE lens_id = '{_sql_lit(safe_lens)}' AND resolved_id = '{rid_lit}'"
        )
        profile_table = f"idr_out.golden_profiles_{safe_lens}"
    else:
        safe_lens = "default"
        if not adapter.table_exists("idr_out.identity_clusters_current"):
            print(f"Cluster {rid} not found (no clusters table).", file=sys.stderr)
            return 1
        cluster_rows = adapter.query(
            f"SELECT * FROM idr_out.identity_clusters_current WHERE resolved_id = '{rid_lit}'"
        )
        membership_subquery = (
            "SELECT entity_key FROM idr_out.identity_resolved_membership_current "
            f"WHERE resolved_id = '{rid_lit}'"
        )
        profile_table = "idr_out.golden_profiles"

    if not cluster_rows:
        print(f"Cluster {rid} not found (lens={safe_lens}).", file=sys.stderr)
        return 1

    cluster = _normalize_row(cluster_rows[0])
    entity_rows = adapter.query(f"{membership_subquery} ORDER BY entity_key ASC LIMIT {max_entities}")
    entities = [r["entity_key"] for r in (entity_rows or [])]

    edges: List[Dict[str, Any]] = []
    if adapter.table_exists("idr_out.identity_edges_current"):
        edge_rows = adapter.query(
            f"""
            SELECT DISTINCT left_entity_key, right_entity_key, identifier_type, identifier_value_norm
            FROM idr_out.identity_edges_current
            WHERE left_entity_key IN ({membership_subquery})
               OR right_entity_key IN ({membership_subquery})
            LIMIT {max_edges}
            """
        )
        edges = [_normalize_row(r) for r in (edge_rows or [])]

    golden_profile: Optional[Dict[str, Any]] = None
    if adapter.table_exists(profile_table):
        prows = adapter.query(f"SELECT * FROM {profile_table} WHERE resolved_id = '{rid_lit}'")
        if prows:
            golden_profile = {
                k: v
                for k, v in _normalize_row(prows[0]).items()
                if k not in ("resolved_id", "run_id", "updated_at", "updated_ts")
            }

    prov, qual = (
        fetch_profile_provenance_and_quality(adapter, rid) if safe_lens == "default" else ([], None)
    )

    crosswalk: List[Dict[str, Any]] = []
    if safe_lens == "default" and adapter.table_exists("idr_out.resolved_id_crosswalk"):
        cw_rows = adapter.query(
            f"""
            SELECT previous_resolved_id, current_resolved_id, change_type, entities_moved, run_id
            FROM idr_out.resolved_id_crosswalk
            WHERE current_resolved_id = '{rid_lit}' OR previous_resolved_id = '{rid_lit}'
            """
        )
        crosswalk = [_normalize_row(r) for r in (cw_rows or [])]

    payload = {
        "lens": safe_lens,
        "cluster": cluster,
        "entities": entities,
        "edges": edges,
        "golden_profile": golden_profile,
        "golden_profile_provenance": prov,
        "golden_profile_quality": qual,
        "crosswalk_history": crosswalk,
    }
    if getattr(args, "json_output", False):
        print(json.dumps(payload, indent=2, default=str))
    else:
        print(f"Cluster {rid} (lens={safe_lens}, size={cluster.get('cluster_size')})")
        print(f"  Entities ({len(entities)}): {', '.join(entities[:10])}")
        print(f"  Edges ({len(edges)})")
        if golden_profile:
            print(f"  Golden Profile: {golden_profile}")
        if qual:
            print(
                f"  Profile Quality: completeness={qual.get('completeness_score')}, "
                f"conflicts={qual.get('conflicting_attributes')}"
            )
    return 0


def handle_profiles(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr profiles get|quality`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        if args.profiles_cmd == "get":
            lens = (getattr(args, "lens", "default") or "default").strip()
            if lens != "default":
                safe_lens = validate_identifier(lens, "lens_id")
                table = f"idr_out.golden_profiles_{safe_lens}"
            else:
                safe_lens = "default"
                table = "idr_out.golden_profiles"

            if not adapter.table_exists(table):
                print(f"Golden profile table '{table}' does not exist.", file=sys.stderr)
                return 1

            rid = args.resolved_id
            rows = adapter.query(f"SELECT * FROM {table} WHERE resolved_id = '{_sql_lit(rid)}'")
            if not rows:
                print(f"Profile for resolved_id '{rid}' not found in {table}.", file=sys.stderr)
                return 1

            raw = _normalize_row(rows[0])
            profile = {
                k: v for k, v in raw.items() if k not in ("resolved_id", "run_id", "updated_at", "updated_ts")
            }
            prov, qual = (
                fetch_profile_provenance_and_quality(adapter, rid)
                if safe_lens == "default"
                else ([], None)
            )
            payload = {
                "resolved_id": rid,
                "lens": safe_lens,
                "profile": profile,
                "provenance": prov,
                "quality": qual,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(f"Golden Profile: {rid} (lens={safe_lens})")
                for k, v in profile.items():
                    print(f"  {k}: {v}")
                if qual:
                    print(f"  Quality: completeness={qual.get('completeness_score')} conflicts={qual.get('conflicting_attributes')}")
            return 0

        if args.profiles_cmd == "quality":
            if not adapter.table_exists("idr_out.golden_profile_quality"):
                empty = {"available": False, "summary": {}, "profiles": []}
                if getattr(args, "json_output", False):
                    print(json.dumps(empty, indent=2))
                else:
                    print("No golden_profile_quality telemetry found. Run with --emit-profile-quality to generate it.")
                return 0

            limit = max(1, min(int(getattr(args, "limit", 50) or 50), 500))
            clauses = []
            if getattr(args, "min_completeness", None) is not None:
                clauses.append(f"completeness_score >= {float(args.min_completeness)}")
            if getattr(args, "max_completeness", None) is not None:
                clauses.append(f"completeness_score <= {float(args.max_completeness)}")
            if getattr(args, "conflicts_only", False):
                clauses.append("has_conflicts = TRUE")
            where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

            agg_rows = adapter.query(
                f"""
                SELECT
                    COUNT(*) AS total_profiles,
                    AVG(completeness_score) AS avg_completeness,
                    SUM(CASE WHEN has_conflicts THEN 1 ELSE 0 END) AS conflicted_profiles
                FROM idr_out.golden_profile_quality
                {where_sql}
                """
            )
            agg = _normalize_row(agg_rows[0]) if agg_rows else {}
            rows = adapter.query(
                f"""
                SELECT
                    resolved_id, total_attributes, populated_attributes,
                    completeness_score, contributing_sources, conflicting_attributes,
                    has_conflicts, run_id
                FROM idr_out.golden_profile_quality
                {where_sql}
                ORDER BY completeness_score ASC, conflicting_attributes DESC, resolved_id ASC
                LIMIT {limit}
                """
            )
            profiles = [_normalize_row(r) for r in (rows or [])]
            payload = {"available": True, "summary": agg, "profiles": profiles}
            if getattr(args, "json_output", False):
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(
                    f"Golden Profile Quality (total={agg.get('total_profiles', 0)}, "
                    f"avg_completeness={agg.get('avg_completeness')}, "
                    f"conflicted={agg.get('conflicted_profiles', 0)})"
                )
                for p in profiles[:20]:
                    print(
                        f"  - {p['resolved_id']}: completeness={p.get('completeness_score')} "
                        f"({p.get('populated_attributes')}/{p.get('total_attributes')}) "
                        f"conflicts={p.get('conflicting_attributes')}"
                    )
            return 0
        return 0
    except ValueError as exc:
        print(f"Invalid argument: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Profile query failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def handle_runs(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr runs list|get|delta`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        str_type = _str_type(adapter)
        if args.runs_cmd == "list":
            limit = max(1, min(int(getattr(args, "limit", 20) or 20), 200))
            if not adapter.table_exists("idr_out.run_history"):
                runs: List[Dict[str, Any]] = []
            else:
                cols = {c["name"].lower() for c in adapter.get_table_columns("idr_out.run_history")}
                dur_expr = (
                    "COALESCE(duration_seconds_precise, duration_seconds)"
                    if "duration_seconds_precise" in cols
                    else "duration_seconds"
                )
                changed_expr = "clusters_changed" if "clusters_changed" in cols else "NULL AS clusters_changed"
                src_expr = "source_tables_processed" if "source_tables_processed" in cols else "NULL AS source_tables_processed"
                rows = adapter.query(
                    f"""
                    SELECT
                        run_id, run_mode, status,
                        CAST(started_at AS {str_type}) AS started_at,
                        {dur_expr} AS duration_seconds,
                        entities_processed, edges_created, clusters_impacted,
                        {changed_expr}, {src_expr}
                    FROM idr_out.run_history
                    ORDER BY started_at DESC
                    LIMIT {limit}
                    """
                )
                runs = [_normalize_row(r) for r in (rows or [])]

            if getattr(args, "json_output", False):
                print(json.dumps({"runs": runs}, indent=2, default=str))
            else:
                print(f"Recent IDR Runs ({len(runs)}):")
                for r in runs:
                    print(
                        f"  - {r['run_id']} [{r.get('run_mode')}] {r.get('status')} "
                        f"entities={r.get('entities_processed')} clusters={r.get('clusters_impacted')} "
                        f"({r.get('duration_seconds')}s)"
                    )
            return 0

        if args.runs_cmd == "get":
            if not adapter.table_exists("idr_out.run_history"):
                print(f"Run {args.run_id} not found.", file=sys.stderr)
                return 1
            run_lit = _sql_lit(args.run_id)
            run_cols = {c["name"].lower() for c in adapter.get_table_columns("idr_out.run_history")}
            run_dur_expr = (
                "COALESCE(duration_seconds_precise, duration_seconds)"
                if "duration_seconds_precise" in run_cols
                else "duration_seconds"
            )
            rows = adapter.query(
                f"""
                SELECT
                    run_id, run_mode, status,
                    CAST(started_at AS {str_type}) AS started_at,
                    CAST(ended_at AS {str_type}) AS ended_at,
                    {run_dur_expr} AS duration_seconds,
                    entities_processed, edges_created,
                    clusters_impacted, lp_iterations, warnings, error_message
                FROM idr_out.run_history
                WHERE run_id = '{run_lit}'
                """
            )
            if not rows:
                print(f"Run {args.run_id} not found.", file=sys.stderr)
                return 1
            run_row = _normalize_row(rows[0])
            raw_w = run_row.get("warnings")
            if isinstance(raw_w, str) and raw_w.strip():
                try:
                    run_row["warnings"] = json.loads(raw_w)
                except Exception:
                    pass
            stages: List[Dict[str, Any]] = []
            if adapter.table_exists("idr_out.stage_metrics"):
                stage_cols = {
                    c["name"].lower() for c in adapter.get_table_columns("idr_out.stage_metrics")
                }
                stage_dur_expr = (
                    "COALESCE(duration_seconds_precise, duration_seconds)"
                    if "duration_seconds_precise" in stage_cols
                    else "duration_seconds"
                )
                srows = adapter.query(
                    f"""
                    SELECT
                        stage_name, stage_order,
                        CAST(started_at AS {str_type}) AS started_at,
                        CAST(ended_at AS {str_type}) AS ended_at,
                        {stage_dur_expr} AS duration_seconds,
                        rows_out
                    FROM idr_out.stage_metrics
                    WHERE run_id = '{run_lit}'
                    ORDER BY stage_order ASC
                    """
                )
                stages = [_normalize_row(s) for s in (srows or [])]
            payload = {"run": run_row, "stages": stages}
            if getattr(args, "json_output", False):
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(f"Run {run_row['run_id']} ({run_row.get('status')}):")
                print(
                    f"  mode={run_row.get('run_mode')} entities={run_row.get('entities_processed')} "
                    f"edges={run_row.get('edges_created')} clusters={run_row.get('clusters_impacted')}"
                )
                for s in stages:
                    print(
                        f"    [{s.get('stage_order')}] {s.get('stage_name')}: "
                        f"rows_out={s.get('rows_out')} ({s.get('duration_seconds')}s)"
                    )
            return 0

        if args.runs_cmd == "delta":
            res = query_activation_delta(
                adapter,
                run_id=getattr(args, "run_id", None),
                change_type=getattr(args, "change_type", None),
                lens_id=getattr(args, "lens", "default") or "default",
                limit=getattr(args, "limit", 50),
            )
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2, default=str))
            else:
                print(f"Activation Delta (run_id={res.get('run_id')}, lens={res.get('lens_id')}):")
                print(f"  Summary: {res.get('summary') or {}}")
                for row in (res.get("rows") or [])[:25]:
                    print(
                        f"  - {row.get('resolved_id')}: [{row.get('change_type')}] "
                        f"status={row.get('activation_status')} size={row.get('cluster_size')}"
                    )
            return 0
        return 0
    except ValueError as exc:
        print(f"Invalid argument: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Run inspection failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()
