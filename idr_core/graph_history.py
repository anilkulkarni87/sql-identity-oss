"""
Git-for-Identity-Graph: versioned membership snapshots, run diffing, and safe rollback.

Persists compact `(run_id, entity_key, resolved_id, recorded_at)` snapshots into
`idr_out.identity_membership_history` (retention controlled by `IDR_GRAPH_HISTORY_MAX_RUNS`,
default `10`; set `0` to disable) and works across all 5 SQL dialects (`duckdb`, `postgres`,
`snowflake`, `bigquery`, `databricks`).
"""

from __future__ import annotations

import json
import os
import uuid
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional

from .adapters.base import get_dialect_config
from .config.sql_helpers import escape_sql_string

DEFAULT_MAX_RETAINED_RUNS = 10


def _get_max_retained_runs(override: Optional[int] = None) -> int:
    if override is not None:
        return int(override)
    raw = os.environ.get("IDR_GRAPH_HISTORY_MAX_RUNS", "").strip()
    if not raw:
        return DEFAULT_MAX_RETAINED_RUNS
    try:
        return int(raw)
    except ValueError:
        return DEFAULT_MAX_RETAINED_RUNS


def _ensure_history_table(adapter: Any) -> bool:
    if adapter.table_exists("idr_out.identity_membership_history"):
        return True
    from .schema_manager import SchemaManager

    SchemaManager(adapter).ensure_schema()
    return adapter.table_exists("idr_out.identity_membership_history")


def record_membership_snapshot(
    adapter: Any,
    run_id: str,
    *,
    max_retained_runs: Optional[int] = None,
) -> int:
    """Snapshot `idr_out.identity_resolved_membership_current` for `run_id` and prune old runs."""
    keep = _get_max_retained_runs(max_retained_runs)
    if keep <= 0:
        return 0
    if not adapter.table_exists("idr_out.identity_resolved_membership_current"):
        return 0
    if not _ensure_history_table(adapter):
        return 0

    dialect = getattr(adapter, "dialect", "duckdb")
    current_ts = get_dialect_config(dialect)["current_timestamp"]
    esc_run = escape_sql_string(str(run_id), dialect)

    adapter.execute(f"DELETE FROM idr_out.identity_membership_history WHERE run_id = '{esc_run}'")
    adapter.execute(
        f"INSERT INTO idr_out.identity_membership_history "
        f"(run_id, entity_key, resolved_id, recorded_at) "
        f"SELECT '{esc_run}', entity_key, resolved_id, {current_ts} "
        f"FROM idr_out.identity_resolved_membership_current"
    )
    row_cnt = int(
        adapter.query_one(
            f"SELECT COUNT(*) FROM idr_out.identity_membership_history WHERE run_id = '{esc_run}'"
        )
        or 0
    )

    # Prune oldest retained snapshots beyond `keep`.
    runs = adapter.query(
        "SELECT run_id, MAX(recorded_at) AS ts "
        "FROM idr_out.identity_membership_history "
        "GROUP BY run_id "
        "ORDER BY ts DESC, run_id DESC"
    )
    if len(runs) > keep:
        stale_ids = [escape_sql_string(str(r["run_id"]), dialect) for r in runs[keep:]]
        in_list = ", ".join(f"'{sid}'" for sid in stale_ids)
        adapter.execute(
            f"DELETE FROM idr_out.identity_membership_history WHERE run_id IN ({in_list})"
        )
    return row_cnt


def list_graph_commits(adapter: Any, limit: int = 20) -> List[Dict[str, Any]]:
    """List saved graph membership snapshots ordered newest-first."""
    if not adapter.table_exists("idr_out.identity_membership_history"):
        return []
    dialect = getattr(adapter, "dialect", "duckdb")
    str_t = get_dialect_config(dialect).get("string_type", "VARCHAR")
    safe_limit = max(1, min(int(limit), 200))

    rows = adapter.query(
        f"SELECT run_id, COUNT(*) AS entity_count, "
        f"COUNT(DISTINCT resolved_id) AS cluster_count, "
        f"CAST(MAX(recorded_at) AS {str_t}) AS recorded_at "
        f"FROM idr_out.identity_membership_history "
        f"GROUP BY run_id "
        f"ORDER BY MAX(recorded_at) DESC, run_id DESC "
        f"LIMIT {safe_limit}"
    )

    meta_by_run: Dict[str, Dict[str, Any]] = {}
    if adapter.table_exists("idr_out.run_history") and rows:
        in_list = ", ".join(
            f"'{escape_sql_string(str(r['run_id']), dialect)}'" for r in rows
        )
        for mr in adapter.query(
            f"SELECT run_id, run_mode, status, config_hash, CAST(started_at AS {str_t}) AS started_at "
            f"FROM idr_out.run_history WHERE run_id IN ({in_list})"
        ):
            meta_by_run[str(mr["run_id"])] = mr

    current_run_id: Optional[str] = None
    if adapter.table_exists("idr_out.identity_resolved_membership_current"):
        cur = adapter.query(
            "SELECT run_id FROM idr_out.identity_resolved_membership_current "
            "GROUP BY run_id ORDER BY COUNT(*) DESC LIMIT 1"
        )
        if cur and cur[0].get("run_id"):
            current_run_id = str(cur[0]["run_id"])

    out: List[Dict[str, Any]] = []
    for idx, r in enumerate(rows):
        rid = str(r["run_id"])
        meta = meta_by_run.get(rid, {})
        is_current = (rid == current_run_id) if current_run_id else (idx == 0)
        out.append(
            {
                "run_id": rid,
                "entity_count": int(r["entity_count"] or 0),
                "cluster_count": int(r["cluster_count"] or 0),
                "recorded_at": r.get("recorded_at"),
                "run_mode": meta.get("run_mode"),
                "status": meta.get("status"),
                "config_hash": meta.get("config_hash"),
                "started_at": meta.get("started_at"),
                "is_current": is_current,
            }
        )
    return out


def _resolve_ref(adapter: Any, ref: Optional[str], *, default_kind: str) -> str:
    commits = list_graph_commits(adapter, limit=100)
    raw = str(ref or "").strip()
    if not raw:
        if default_kind == "current":
            return "current"
        if len(commits) >= 2:
            return commits[1]["run_id"]
        if len(commits) == 1:
            return commits[0]["run_id"]
        raise ValueError("No saved graph membership snapshots found in idr_out.identity_membership_history")

    low = raw.lower()
    if low == "current":
        return "current"
    if low in ("previous", "head~1", "prev"):
        if len(commits) >= 2:
            return commits[1]["run_id"]
        raise ValueError("At least 2 saved graph snapshots are required to resolve 'previous'")

    for c in commits:
        if c["run_id"] == raw:
            return c["run_id"]
    matches = [c["run_id"] for c in commits if c["run_id"].startswith(raw)]
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        raise ValueError(f"Ambiguous run_id prefix '{raw}': matches {', '.join(matches[:5])}")
    raise ValueError(f"No graph snapshot found matching '{raw}'")


def _load_membership_map(adapter: Any, ref: str) -> Dict[str, str]:
    if ref == "current":
        if not adapter.table_exists("idr_out.identity_resolved_membership_current"):
            return {}
        rows = adapter.query(
            "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
        )
    else:
        dialect = getattr(adapter, "dialect", "duckdb")
        esc_ref = escape_sql_string(ref, dialect)
        rows = adapter.query(
            f"SELECT entity_key, resolved_id FROM idr_out.identity_membership_history "
            f"WHERE run_id = '{esc_ref}'"
        )
    return {str(r["entity_key"]): str(r["resolved_id"]) for r in rows}


def diff_graph_runs(
    adapter: Any,
    run_a: Optional[str] = None,
    run_b: Optional[str] = None,
    *,
    limit: int = 50,
) -> Dict[str, Any]:
    """Compare two identity graph states (`run_id`, `'previous'`, `'HEAD~1'`, or `'current'`)."""
    ref_a = _resolve_ref(adapter, run_a, default_kind="previous")
    ref_b = _resolve_ref(adapter, run_b, default_kind="current")

    map_a = _load_membership_map(adapter, ref_a)
    map_b = _load_membership_map(adapter, ref_b)

    keys_a = set(map_a.keys())
    keys_b = set(map_b.keys())
    added_keys = sorted(keys_b - keys_a)
    removed_keys = sorted(keys_a - keys_b)
    common_keys = sorted(keys_a & keys_b)

    moved_keys: List[str] = []
    new_to_olds: Dict[str, set[str]] = defaultdict(set)
    old_to_news: Dict[str, set[str]] = defaultdict(set)
    for k in common_keys:
        oa, nb = map_a[k], map_b[k]
        new_to_olds[nb].add(oa)
        old_to_news[oa].add(nb)
        if oa != nb:
            moved_keys.append(k)

    merges_count = sum(1 for olds in new_to_olds.values() if len(olds) > 1)
    splits_count = sum(1 for news in old_to_news.values() if len(news) > 1)
    clusters_a = len(set(map_a.values()))
    clusters_b = len(set(map_b.values()))
    moved_pct = (len(moved_keys) / len(keys_a) * 100.0) if keys_a else 0.0

    safe_limit = max(0, min(int(limit), 500))
    sample_changes: List[Dict[str, Any]] = []
    for k in moved_keys:
        if len(sample_changes) >= safe_limit:
            break
        sample_changes.append(
            {
                "entity_key": k,
                "old_resolved_id": map_a[k],
                "new_resolved_id": map_b[k],
                "change_type": "MOVED",
            }
        )
    for k in added_keys:
        if len(sample_changes) >= safe_limit:
            break
        sample_changes.append(
            {
                "entity_key": k,
                "old_resolved_id": None,
                "new_resolved_id": map_b[k],
                "change_type": "ADDED",
            }
        )
    for k in removed_keys:
        if len(sample_changes) >= safe_limit:
            break
        sample_changes.append(
            {
                "entity_key": k,
                "old_resolved_id": map_a[k],
                "new_resolved_id": None,
                "change_type": "REMOVED",
            }
        )

    return {
        "run_a": ref_a,
        "run_b": ref_b,
        "entities_a": len(keys_a),
        "entities_b": len(keys_b),
        "clusters_a": clusters_a,
        "clusters_b": clusters_b,
        "cluster_delta": clusters_b - clusters_a,
        "entities_added": len(added_keys),
        "entities_removed": len(removed_keys),
        "entities_moved": len(moved_keys),
        "moved_pct": round(moved_pct, 2),
        "merges_count": merges_count,
        "splits_count": splits_count,
        "sample_changes": sample_changes,
    }


def _restore_config_for_run(adapter: Any, target_run_id: str) -> Optional[str]:
    if not (
        adapter.table_exists("idr_out.run_history")
        and adapter.table_exists("idr_out.config_snapshot")
    ):
        return None
    dialect = getattr(adapter, "dialect", "duckdb")
    esc_target = escape_sql_string(target_run_id, dialect)
    r_rows = adapter.query(
        f"SELECT config_hash FROM idr_out.run_history WHERE run_id = '{esc_target}' LIMIT 1"
    )
    if not r_rows or not r_rows[0].get("config_hash"):
        return None
    chash = str(r_rows[0]["config_hash"])
    esc_hash = escape_sql_string(chash, dialect)
    s_rows = adapter.query(
        f"SELECT config_hash, sources_json, rules_json, mappings_json "
        f"FROM idr_out.config_snapshot WHERE config_hash = '{esc_hash}' LIMIT 1"
    )
    if not s_rows:
        return None
    from .config.warehouse_sync import apply_config_to_warehouse, parse_config_snapshot_row

    snap = parse_config_snapshot_row(s_rows[0])
    apply_config_to_warehouse(adapter, snap["config"], record_snapshot=True)
    return chash


def rollback_graph_to_run(
    adapter: Any,
    target_run_id: str,
    *,
    dry_run: bool = False,
    restore_config: bool = False,
) -> Dict[str, Any]:
    """Roll back current identity membership & clusters to a saved snapshot `run_id`."""
    resolved_target = _resolve_ref(adapter, target_run_id, default_kind="previous")
    if resolved_target == "current":
        raise ValueError("Cannot roll back to 'current'; specify a saved run_id or 'previous'")

    preview = diff_graph_runs(adapter, "current", resolved_target, limit=50)
    if dry_run:
        return {
            "status": "DRY_RUN",
            "target_run_id": resolved_target,
            "restore_config": bool(restore_config),
            "diff": preview,
        }

    dialect = getattr(adapter, "dialect", "duckdb")
    current_ts = get_dialect_config(dialect)["current_timestamp"]
    rollback_run_id = f"rollback_{uuid.uuid4().hex[:12]}"
    esc_target = escape_sql_string(resolved_target, dialect)
    esc_rb = escape_sql_string(rollback_run_id, dialect)

    # 1. Restore membership from immutable snapshot.
    adapter.execute("DELETE FROM idr_out.identity_resolved_membership_current")
    adapter.execute(
        f"INSERT INTO idr_out.identity_resolved_membership_current "
        f"(entity_key, resolved_id, run_id, updated_at) "
        f"SELECT entity_key, resolved_id, '{esc_rb}', {current_ts} "
        f"FROM idr_out.identity_membership_history "
        f"WHERE run_id = '{esc_target}'"
    )

    # 2. Rebuild identity_clusters_current with explicit column list.
    if adapter.table_exists("idr_out.identity_clusters_current"):
        adapter.execute("DELETE FROM idr_out.identity_clusters_current")
        adapter.execute(
            f"INSERT INTO idr_out.identity_clusters_current "
            f"(resolved_id, cluster_size, run_id, confidence_score, edge_diversity, "
            f"edge_count, max_fanout, match_density, primary_reason, updated_at, "
            f"subject_count, child_count, subject_fanout) "
            f"SELECT resolved_id, COUNT(*), '{esc_rb}', 1.0, 0, "
            f"0, 1, 1.0, 'ROLLBACK:{esc_target}', {current_ts}, "
            f"COUNT(*), 0, 1 "
            f"FROM idr_out.identity_resolved_membership_current "
            f"GROUP BY resolved_id"
        )

    restored_config_hash: Optional[str] = None
    if restore_config:
        restored_config_hash = _restore_config_for_run(adapter, resolved_target)

    entities_restored = int(
        adapter.query_one("SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current") or 0
    )
    clusters_restored = int(
        adapter.query_one(
            "SELECT COUNT(DISTINCT resolved_id) FROM idr_out.identity_resolved_membership_current"
        )
        or 0
    )

    # 3. Record audit row in run_history.
    if adapter.table_exists("idr_out.run_history"):
        cfg_val = (
            f"'{escape_sql_string(restored_config_hash, dialect)}'"
            if restored_config_hash
            else "NULL"
        )
        adapter.execute(
            f"INSERT INTO idr_out.run_history "
            f"(run_id, run_mode, status, started_at, ended_at, created_at, duration_seconds, "
            f"entities_processed, edges_created, clusters_impacted, lp_iterations, "
            f"source_tables_processed, warnings, error_message, config_hash) "
            f"VALUES ('{esc_rb}', 'ROLLBACK', 'SUCCESS', {current_ts}, {current_ts}, {current_ts}, 0, "
            f"{entities_restored}, 0, {clusters_restored}, 0, 0, '[]', NULL, {cfg_val})"
        )

    # 4. Snapshot rollback state itself so even a rollback is reversible.
    record_membership_snapshot(adapter, rollback_run_id)

    return {
        "status": "SUCCESS",
        "rollback_run_id": rollback_run_id,
        "target_run_id": resolved_target,
        "entities_restored": entities_restored,
        "clusters_restored": clusters_restored,
        "restored_config_hash": restored_config_hash,
        "diff": preview,
    }


def handle_diff(args: Any, get_adapter_fn: Callable[[Any], Any]) -> int:
    """CLI handler for `idr diff`."""
    adapter = get_adapter_fn(args)
    try:
        result = diff_graph_runs(
            adapter,
            getattr(args, "run_a", None),
            getattr(args, "run_b", None),
            limit=getattr(args, "limit", 50),
        )
    finally:
        if hasattr(adapter, "close"):
            adapter.close()

    if getattr(args, "json", False):
        print(json.dumps(result, indent=2, default=str))
        return 0

    print(f"Graph Diff: {result['run_a']}  ->  {result['run_b']}")
    print(f"  Entities: {result['entities_a']:,} -> {result['entities_b']:,} (+{result['entities_added']:,} / -{result['entities_removed']:,})")
    print(f"  Clusters: {result['clusters_a']:,} -> {result['clusters_b']:,} (delta {result['cluster_delta']:+d})")
    print(f"  Moved:    {result['entities_moved']:,} ({result['moved_pct']:.2f}%) | Merges: {result['merges_count']:,} | Splits: {result['splits_count']:,}")
    if result["sample_changes"]:
        print("\nSample changes:")
        for c in result["sample_changes"][:20]:
            print(
                f"  [{c['change_type']}] {c['entity_key']}: "
                f"{c['old_resolved_id'] or '(none)'} -> {c['new_resolved_id'] or '(none)'}"
            )
    return 0


def handle_rollback(args: Any, get_adapter_fn: Callable[[Any], Any]) -> int:
    """CLI handler for `idr rollback`."""
    adapter = get_adapter_fn(args)
    try:
        result = rollback_graph_to_run(
            adapter,
            args.run_id,
            dry_run=bool(getattr(args, "dry_run", False)),
            restore_config=bool(getattr(args, "restore_config", False)),
        )
    finally:
        if hasattr(adapter, "close"):
            adapter.close()

    if getattr(args, "json", False):
        print(json.dumps(result, indent=2, default=str))
        return 0

    if result["status"] == "DRY_RUN":
        d = result["diff"]
        print(f"DRY RUN: Would roll back current graph -> {result['target_run_id']}")
        print(f"  Entities restored: {d['entities_b']:,} (moved: {d['entities_moved']:,}, {d['moved_pct']:.2f}%)")
        print(f"  Clusters: {d['clusters_a']:,} -> {d['clusters_b']:,} (delta {d['cluster_delta']:+d})")
        return 0

    print(f"Rolled back identity graph -> {result['target_run_id']}")
    print(f"  Rollback run_id:   {result['rollback_run_id']}")
    print(f"  Entities restored: {result['entities_restored']:,}")
    print(f"  Clusters restored: {result['clusters_restored']:,}")
    if result.get("restored_config_hash"):
        print(f"  Config restored:   {result['restored_config_hash']}")
    return 0
