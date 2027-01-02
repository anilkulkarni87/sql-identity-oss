"""Counterfactual threshold simulator and persistence helpers for probabilistic edges."""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .adapters.base import get_dialect_config
from .config.sql_helpers import escape_sql_string
from .config.validators import validate_identifier, validate_sql_expr

DEFAULT_CURVE_THRESHOLDS: Tuple[float, ...] = (0.55, 0.65, 0.75, 0.80, 0.85, 0.90, 0.95, 0.99)
MAX_SIMULATION_PAIRS = 250_000


def _uf_simulate(
    all_nodes: set[str],
    det_edges: Sequence[Tuple[str, str]],
    candidate_pairs: Sequence[Tuple[str, str, float]],
    min_score: float,
    max_degree: int,
) -> Dict[str, Any]:
    parent: Dict[str, str] = {}

    def find(x: str) -> str:
        root = x
        while parent.get(root, root) != root:
            root = parent.get(root, root)
        while parent.get(x, x) != root:
            nxt = parent.get(x, x)
            parent[x] = root
            x = nxt
        return root

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra == rb:
            return
        if ra < rb:
            parent[rb] = ra
        else:
            parent[ra] = rb

    for n in all_nodes:
        parent.setdefault(n, n)
    for a, b in det_edges:
        union(a, b)

    base_sizes: Dict[str, int] = defaultdict(int)
    for n in parent:
        base_sizes[find(n)] += 1
    baseline_clusters = len(base_sizes)

    accepted = 0
    capped = 0
    deg: Dict[str, int] = defaultdict(int)
    eligible = [p for p in candidate_pairs if p[2] >= min_score]
    eligible.sort(key=lambda p: (-p[2], p[0], p[1]))
    for a, b, _score in eligible:
        if deg[a] >= max_degree or deg[b] >= max_degree:
            capped += 1
            continue
        deg[a] += 1
        deg[b] += 1
        accepted += 1
        union(a, b)

    sim_sizes: Dict[str, int] = defaultdict(int)
    for n in parent:
        sim_sizes[find(n)] += 1
    sim_clusters = len(sim_sizes)
    max_size = max(sim_sizes.values(), default=0)
    base_max = max(base_sizes.values(), default=0)

    if max_size >= max(50, base_max * 5) or (capped > accepted and accepted > 0):
        chain_risk = "high"
    elif max_size >= max(20, base_max * 2) or capped > 0:
        chain_risk = "medium"
    else:
        chain_risk = "low"

    return {
        "min_score": round(float(min_score), 4),
        "max_degree": int(max_degree),
        "baseline_clusters": baseline_clusters,
        "simulated_clusters": sim_clusters,
        "net_merges": max(0, baseline_clusters - sim_clusters),
        "edges_accepted": accepted,
        "edges_degree_capped": capped,
        "max_cluster_size": max_size,
        "chain_risk": chain_risk,
    }


def list_probabilistic_sources(adapter) -> List[Dict[str, Any]]:
    """Return active external edge sources (prioritizing `prob_*` declarative rules)."""
    if not adapter.table_exists("idr_meta.external_edge_source"):
        return []
    rows = adapter.query(
        "SELECT edge_source_id, table_fqn, edge_type, min_score, max_degree, "
        "left_entity_key_expr, right_entity_key_expr, score_expr, is_active "
        "FROM idr_meta.external_edge_source WHERE is_active = TRUE ORDER BY edge_source_id"
    )
    out: List[Dict[str, Any]] = []
    for r in rows:
        pair_count = 0
        if r.get("table_fqn") and adapter.table_exists(r["table_fqn"]):
            try:
                pair_count = int(adapter.query_one(f"SELECT COUNT(*) FROM {r['table_fqn']}") or 0)
            except Exception:
                pair_count = 0
        out.append(
            {
                "edge_source_id": r["edge_source_id"],
                "table_fqn": r["table_fqn"],
                "edge_type": r["edge_type"],
                "min_score": float(r["min_score"] if r.get("min_score") is not None else 0.85),
                "max_degree": int(r["max_degree"] if r.get("max_degree") is not None else 25),
                "is_probabilistic_rule": str(r["edge_source_id"]).startswith("prob_"),
                "pairs_available": pair_count,
            }
        )
    return out


def simulate_threshold_counterfactual(
    adapter,
    *,
    edge_source_id: Optional[str] = None,
    min_score: float = 0.85,
    max_degree: int = 25,
    include_curve: bool = True,
) -> Dict[str, Any]:
    """Simulate the graph impact of changing `min_score` and `max_degree` on candidate pairs."""
    sources = list_probabilistic_sources(adapter)
    target = None
    if edge_source_id:
        for s in sources:
            if s["edge_source_id"] == edge_source_id:
                target = s
                break
        if target is None:
            raise ValueError(f"Unknown active edge_source_id: '{edge_source_id}'")
    elif sources:
        prob_only = [s for s in sources if s["is_probabilistic_rule"]]
        target = prob_only[0] if prob_only else sources[0]

    if target is None:
        return {
            "edge_source_id": None,
            "current": _uf_simulate(set(), [], [], min_score, max_degree),
            "curve": [],
            "pairs_sampled": 0,
            "truncated": False,
        }

    ext_row = adapter.query(
        "SELECT edge_source_id, table_fqn, edge_type, left_entity_key_expr, right_entity_key_expr, "
        "left_source_id_expr, right_source_id_expr, score_expr "
        "FROM idr_meta.external_edge_source WHERE edge_source_id = ?",
        [target["edge_source_id"]],
    )[0]

    table_fqn = str(ext_row["table_fqn"])
    if not adapter.table_exists(table_fqn):
        return {
            "edge_source_id": target["edge_source_id"],
            "current": _uf_simulate(set(), [], [], min_score, max_degree),
            "curve": [],
            "pairs_sampled": 0,
            "truncated": False,
        }

    l_key = validate_sql_expr(str(ext_row["left_entity_key_expr"]), "left_entity_key_expr")
    r_key = validate_sql_expr(str(ext_row["right_entity_key_expr"]), "right_entity_key_expr")
    score_col = validate_sql_expr(str(ext_row.get("score_expr") or "match_probability"), "score_expr")
    cfg = get_dialect_config(adapter.dialect)
    str_t = cfg["string_type"]
    flt_t = cfg.get("float_type", "DOUBLE")

    l_expr = (
        f"CONCAT(CAST({ext_row['left_source_id_expr']} AS {str_t}), ':', CAST({l_key} AS {str_t}))"
        if ext_row.get("left_source_id_expr")
        else f"CAST({l_key} AS {str_t})"
    )
    r_expr = (
        f"CONCAT(CAST({ext_row['right_source_id_expr']} AS {str_t}), ':', CAST({r_key} AS {str_t}))"
        if ext_row.get("right_source_id_expr")
        else f"CAST({r_key} AS {str_t})"
    )

    pair_rows = adapter.query(
        f"SELECT {l_expr} AS ek_a, {r_expr} AS ek_b, CAST({score_col} AS {flt_t}) AS score "
        f"FROM {table_fqn} "
        f"WHERE CAST({score_col} AS {flt_t}) >= 0.50 "
        f"ORDER BY score DESC "
        f"LIMIT {MAX_SIMULATION_PAIRS + 1}"
    )
    truncated = len(pair_rows) > MAX_SIMULATION_PAIRS
    if truncated:
        pair_rows = pair_rows[:MAX_SIMULATION_PAIRS]

    candidate_pairs: List[Tuple[str, str, float]] = []
    all_nodes: set[str] = set()
    for r in pair_rows:
        a, b = str(r["ek_a"]), str(r["ek_b"])
        if a == b:
            continue
        sc = float(r["score"])
        candidate_pairs.append((a, b, sc))
        all_nodes.add(a)
        all_nodes.add(b)

    if adapter.table_exists("idr_out.identity_resolved_membership_current"):
        for r in adapter.query("SELECT entity_key FROM idr_out.identity_resolved_membership_current"):
            all_nodes.add(str(r["entity_key"]))

    det_edges: List[Tuple[str, str]] = []
    if adapter.table_exists("idr_out.identity_edges_current"):
        edge_type = str(ext_row["edge_type"]).upper()
        for r in adapter.query(
            "SELECT left_entity_key, right_entity_key FROM idr_out.identity_edges_current "
            "WHERE UPPER(identifier_type) <> ?",
            [edge_type],
        ):
            a, b = str(r["left_entity_key"]), str(r["right_entity_key"])
            det_edges.append((a, b))
            all_nodes.add(a)
            all_nodes.add(b)

    current = _uf_simulate(all_nodes, det_edges, candidate_pairs, min_score, max_degree)
    curve = (
        [_uf_simulate(all_nodes, det_edges, candidate_pairs, t, max_degree) for t in DEFAULT_CURVE_THRESHOLDS]
        if include_curve
        else []
    )
    return {
        "edge_source_id": target["edge_source_id"],
        "edge_type": target["edge_type"],
        "current_min_score": target["min_score"],
        "current_max_degree": target["max_degree"],
        "current": current,
        "curve": curve,
        "pairs_sampled": len(candidate_pairs),
        "truncated": truncated,
    }


def apply_probabilistic_threshold(
    adapter,
    *,
    edge_source_id: str,
    min_score: float,
    max_degree: int,
) -> Dict[str, Any]:
    """Persist updated `min_score` / `max_degree` into `idr_meta.external_edge_source` & config extension."""
    safe_id = validate_identifier(edge_source_id, "edge_source_id")
    ms = max(0.0, min(1.0, float(min_score)))
    md = max(1, int(max_degree))
    escaped_id = escape_sql_string(safe_id, adapter.dialect)
    adapter.execute(
        f"UPDATE idr_meta.external_edge_source "
        f"SET min_score = {ms}, max_degree = {md} "
        f"WHERE edge_source_id = '{escaped_id}'"
    )
    if safe_id.startswith("prob_") and adapter.table_exists("idr_meta.config_extension"):
        rule_id = safe_id[len("prob_") :]
        rows = adapter.query(
            "SELECT value_json FROM idr_meta.config_extension WHERE extension_key = 'probabilistic_rules'"
        )
        if rows:
            rules = json.loads(rows[0]["value_json"])
            changed = False
            for entry in rules:
                if str(entry.get("id", "")).lower() == rule_id.lower():
                    entry["min_score"] = ms
                    entry["max_degree"] = md
                    changed = True
            if changed:
                payload = escape_sql_string(json.dumps(rules), adapter.dialect)
                adapter.execute(
                    f"UPDATE idr_meta.config_extension SET value_json = '{payload}' "
                    f"WHERE extension_key = 'probabilistic_rules'"
                )
    return {
        "status": "updated",
        "edge_source_id": safe_id,
        "min_score": ms,
        "max_degree": md,
    }
