"""Zero-PII, role-aware graph diagnostics and patch selection for AIReviewService."""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .ai_config import safe_name

CHILD_ENTITY_ROLES: Tuple[str, ...] = (
    "CHILD",
    "EVENT",
    "BRIDGE",
    "EVENT_FACT",
    "SUB_ENTITY",
    "REFERENCE_LOOKUP",
)
_CHILD_ROLES_SQL = "(" + ", ".join(f"'{r}'" for r in CHILD_ENTITY_ROLES) + ")"


def source_id_sql(col: str, dialect: str) -> str:
    """Return dialect-portable SQL extracting source_id prefix from an entity_key."""
    if dialect == "bigquery":
        return f"SPLIT({col}, ':')[SAFE_OFFSET(0)]"
    return f"SPLIT_PART({col}, ':', 1)"


def _literal(value: Any, dialect: str) -> str:
    text = str(value)
    if dialect in ("bigquery", "databricks"):
        text = text.replace("\\", "\\\\")
    return "'" + text.replace("'", "''") + "'"


def child_source_ids_from_config(config: Dict[str, Any]) -> Set[str]:
    """Return lowercase source IDs configured with a child/event structural role."""
    out: Set[str] = set()
    for src in config.get("sources") or []:
        sid = str(src.get("id") or "").strip().lower()
        role = str(src.get("entity_type") or "").strip().upper()
        if sid and role in CHILD_ENTITY_ROLES:
            out.add(sid)
    return out


def _source_roles_from_config(config: Dict[str, Any]) -> Dict[str, str]:
    roles: Dict[str, str] = {}
    for src in config.get("sources") or []:
        sid = str(src.get("id") or "").strip().lower()
        if sid:
            roles[sid] = str(src.get("entity_type") or "PERSON").strip().upper() or "PERSON"
    return roles


def _role_join_and_expr(
    scoped: Any,
    alias: str,
    key_col: str,
    child_ids: Set[str],
    dialect: str,
) -> Tuple[str, str]:
    src_expr = source_id_sql(key_col, dialect)
    if scoped.table_exists("idr_meta.source_table"):
        join_sql = (
            f"LEFT JOIN idr_meta.source_table {alias} "
            f"ON LOWER({alias}.table_id) = LOWER({src_expr})"
        )
        is_child_expr = (
            f"CASE WHEN UPPER(COALESCE({alias}.entity_type, '')) IN {_CHILD_ROLES_SQL} "
            f"THEN 1 ELSE 0 END"
        )
        return join_sql, is_child_expr
    if child_ids:
        in_list = ", ".join(_literal(cid, dialect) for cid in sorted(child_ids))
        return "", f"CASE WHEN LOWER({src_expr}) IN ({in_list}) THEN 1 ELSE 0 END"
    return "", "0"


def collect_role_aware_cluster_stats(
    scoped: Any,
    config: Dict[str, Any],
    dialect: str,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]], bool]:
    """Compute subject- vs. child-aware cluster telemetry and per-source coverage."""
    child_ids = child_source_ids_from_config(config)
    has_child_sources = bool(child_ids)
    role_map = _source_roles_from_config(config)

    src_expr = source_id_sql("m.entity_key", dialect)
    join_sql, is_child_expr = _role_join_and_expr(scoped, "st", "m.entity_key", child_ids, dialect)

    large_expr = (
        "COALESCE(SUM(CASE WHEN subject_count > 20 THEN 1 ELSE 0 END), 0)"
        if has_child_sources
        else "COALESCE(SUM(CASE WHEN total_size > 100 THEN 1 ELSE 0 END), 0)"
    )
    event_heavy_expr = (
        "COALESCE(SUM(CASE WHEN total_size > 100 AND subject_count <= 20 THEN 1 ELSE 0 END), 0)"
        if has_child_sources
        else "0"
    )

    row = scoped.query(f"""
        WITH member_roles AS (
            SELECT
                m.entity_key,
                m.label,
                {is_child_expr} AS is_child
            FROM idr_work.ai_review_membership m
            {join_sql}
        ),
        cluster_stats AS (
            SELECT
                label,
                COUNT(*) AS total_size,
                SUM(CASE WHEN is_child = 0 THEN 1 ELSE 0 END) AS subject_count,
                SUM(is_child) AS child_count
            FROM member_roles
            GROUP BY label
        )
        SELECT
            COUNT(*) AS total_clusters,
            COALESCE(SUM(total_size), 0) AS total_entities,
            COALESCE(SUM(subject_count), 0) AS total_subjects,
            COALESCE(SUM(child_count), 0) AS total_children,
            COALESCE(MAX(total_size), 0) AS max_cluster_size,
            COALESCE(MAX(subject_count), 0) AS max_subject_cluster_size,
            COALESCE(SUM(CASE WHEN total_size = 1 THEN 1 ELSE 0 END), 0) AS singletons,
            COALESCE(SUM(CASE WHEN total_size = 1 AND child_count = 0 THEN 1 ELSE 0 END), 0) AS singleton_subjects,
            COALESCE(SUM(CASE WHEN total_size = 1 AND child_count = 1 THEN 1 ELSE 0 END), 0) AS singleton_children,
            {large_expr} AS large_clusters,
            {event_heavy_expr} AS event_heavy_large_clusters
        FROM cluster_stats
    """)[0]

    tel = {k: int(v or 0) for k, v in row.items()}
    tel["singleton_pct"] = round(100 * tel["singletons"] / max(1, tel["total_clusters"]), 2)
    if 0 < tel["singletons"] < tel["total_clusters"] and tel["singleton_pct"] >= 100:
        tel["singleton_pct"] = 99.99

    cov_rows = scoped.query(f"""
        WITH sizes AS (
            SELECT label, COUNT(*) AS n
            FROM idr_work.ai_review_membership
            GROUP BY label
        )
        SELECT
            {src_expr} AS source_id,
            COUNT(*) AS total_entities,
            SUM(CASE WHEN s.n = 1 THEN 1 ELSE 0 END) AS singleton_entities
        FROM idr_work.ai_review_membership m
        JOIN sizes s ON m.label = s.label
        GROUP BY {src_expr}
        ORDER BY total_entities DESC, source_id ASC
    """)
    source_coverage: List[Dict[str, Any]] = []
    for r in cov_rows:
        sid = str(r.get("source_id") or "")
        tot = int(r.get("total_entities") or 0)
        singles = int(r.get("singleton_entities") or 0)
        source_coverage.append(
            {
                "source_id": sid,
                "entity_type": role_map.get(sid.lower(), "PERSON"),
                "total_entities": tot,
                "singleton_entities": singles,
                "singleton_pct": round(100 * singles / max(1, tot), 2),
            }
        )
    return tel, source_coverage, has_child_sources


def collect_identifier_fanout_stats(
    scoped: Any,
    config: Dict[str, Any],
    evaluated_types: Optional[Set[str]],
    has_child_sources: bool,
    dialect: str,
    large_clusters: int = 0,
) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """Collect zero-PII edge fanout, risk-cluster contribution, and extraction stats."""
    child_ids = child_source_ids_from_config(config)
    lens_join = ""
    where_preds: List[str] = []
    if evaluated_types is not None:
        selected_types = evaluated_types | {"manual_override"}
        type_list = ", ".join(_literal(k, dialect) for k in sorted(selected_types))
        lens_join = (
            "JOIN idr_work.lp_edges_lens l "
            "ON l.src = e.left_entity_key AND l.dst = e.right_entity_key"
        )
        where_preds.append(f"LOWER(e.identifier_type) IN ({type_list})")

    where_sql = ("WHERE " + " AND ".join(where_preds)) if where_preds else ""

    edge_cols = {c["name"].lower() for c in scoped.get_table_columns("idr_work.edges_new")}
    has_val_norm = "identifier_value_norm" in edge_cols

    distinct_expr = (
        "COUNT(DISTINCT e.identifier_value_norm)" if has_val_norm else "0"
    )
    edge_rows = scoped.query(f"""
        SELECT
            LOWER(e.identifier_type) AS id_type,
            COUNT(*) AS edge_count,
            {distinct_expr} AS distinct_values
        FROM idr_work.edges_new e
        {lens_join}
        {where_sql}
        GROUP BY LOWER(e.identifier_type)
    """)

    fanout_by_type: Dict[str, Dict[str, Any]] = {}
    for r in edge_rows:
        id_type = str(r["id_type"]).lower()
        fanout_by_type[id_type] = {
            "edge_count": int(r.get("edge_count") or 0),
            "distinct_values": int(r.get("distinct_values") or 0),
            "max_value_fanout": 0,
            "max_subject_value_fanout": 0,
            "edges_in_large_clusters": 0,
        }

    if has_val_norm and fanout_by_type:
        val_preds = list(where_preds) + [
            "e.identifier_value_norm IS NOT NULL",
            "LENGTH(TRIM(e.identifier_value_norm)) > 0",
        ]
        val_where = "WHERE " + " AND ".join(val_preds)
        join_l, is_child_l = _role_join_and_expr(
            scoped, "stl", "e.left_entity_key", child_ids, dialect
        )
        join_r, is_child_r = _role_join_and_expr(
            scoped, "str", "e.right_entity_key", child_ids, dialect
        )
        vf_rows = scoped.query(f"""
            WITH endpoints AS (
                SELECT
                    LOWER(e.identifier_type) AS id_type,
                    e.identifier_value_norm AS val_norm,
                    e.left_entity_key AS entity_key,
                    {is_child_l} AS is_child
                FROM idr_work.edges_new e
                {lens_join}
                {join_l}
                {val_where}
                UNION ALL
                SELECT
                    LOWER(e.identifier_type) AS id_type,
                    e.identifier_value_norm AS val_norm,
                    e.right_entity_key AS entity_key,
                    {is_child_r} AS is_child
                FROM idr_work.edges_new e
                {lens_join}
                {join_r}
                {val_where}
            ),
            per_val AS (
                SELECT
                    id_type,
                    val_norm,
                    COUNT(DISTINCT entity_key) AS raw_fanout,
                    COUNT(DISTINCT CASE WHEN is_child = 0 THEN entity_key END) AS subj_fanout
                FROM endpoints
                GROUP BY id_type, val_norm
            )
            SELECT
                id_type,
                COALESCE(MAX(raw_fanout), 0) AS max_value_fanout,
                COALESCE(MAX(subj_fanout), 0) AS max_subject_value_fanout
            FROM per_val
            GROUP BY id_type
        """)
        for r in vf_rows:
            id_type = str(r["id_type"]).lower()
            if id_type in fanout_by_type:
                fanout_by_type[id_type]["max_value_fanout"] = int(r.get("max_value_fanout") or 0)
                fanout_by_type[id_type]["max_subject_value_fanout"] = int(
                    r.get("max_subject_value_fanout") or 0
                )

    if large_clusters > 0 and fanout_by_type:
        join_m, is_child_m = _role_join_and_expr(
            scoped, "stm", "m.entity_key", child_ids, dialect
        )
        large_pred = "subject_count > 20" if has_child_sources else "total_size > 100"
        large_rows = scoped.query(f"""
            WITH cluster_roles AS (
                SELECT
                    m.label,
                    COUNT(*) AS total_size,
                    SUM(CASE WHEN {is_child_m} = 0 THEN 1 ELSE 0 END) AS subject_count
                FROM idr_work.ai_review_membership m
                {join_m}
                GROUP BY m.label
            ),
            large AS (
                SELECT label FROM cluster_roles WHERE {large_pred}
            )
            SELECT
                LOWER(e.identifier_type) AS id_type,
                COUNT(*) AS edge_count
            FROM idr_work.edges_new e
            {lens_join}
            JOIN idr_work.ai_review_membership m ON e.left_entity_key = m.entity_key
            JOIN large lg ON m.label = lg.label
            {where_sql}
            GROUP BY LOWER(e.identifier_type)
            ORDER BY edge_count DESC
        """)
        for r in large_rows:
            id_type = str(r["id_type"]).lower()
            if id_type in fanout_by_type:
                fanout_by_type[id_type]["edges_in_large_clusters"] = int(r.get("edge_count") or 0)

    extraction_stats: Dict[str, Dict[str, Any]] = {}
    if scoped.table_exists("idr_work.identifiers_all"):
        ext_rows = scoped.query("""
            SELECT
                LOWER(identifier_type) AS id_type,
                COUNT(*) AS non_null_rows,
                COUNT(DISTINCT identifier_value_norm) AS distinct_values
            FROM idr_work.identifiers_all
            WHERE identifier_value_norm IS NOT NULL
              AND LENGTH(TRIM(identifier_value_norm)) > 0
            GROUP BY LOWER(identifier_type)
        """)
        for r in ext_rows:
            extraction_stats[str(r["id_type"]).lower()] = {
                "non_null_rows": int(r.get("non_null_rows") or 0),
                "distinct_values": int(r.get("distinct_values") or 0),
            }

    return fanout_by_type, extraction_stats


def _mapped_sources_by_type(config: Dict[str, Any]) -> Dict[str, List[str]]:
    mapped: Dict[str, List[str]] = {}
    for src in config.get("sources") or []:
        sid = str(src.get("id") or "").strip()
        if not sid:
            continue
        for ident in src.get("identifiers") or []:
            itype = str(ident.get("type") or "").strip().lower()
            if itype:
                bucket = mapped.setdefault(itype, [])
                if sid not in bucket:
                    bucket.append(sid)
    return mapped


def build_large_cluster_findings(
    config: Dict[str, Any],
    tel: Dict[str, Any],
    fanout_by_type: Dict[str, Dict[str, Any]],
    patch_fn: Callable[[Dict[str, Any], str, str, Any], Dict[str, Any]],
    evaluated_types: Optional[Set[str]],
    has_child_sources: bool,
) -> List[Dict[str, Any]]:
    """Diagnose oversized clusters without blaming low-fanout or event-dominated links."""
    contributors = [
        {
            "identifier_type": kind,
            "edge_count": int(stats.get("edges_in_large_clusters") or 0),
            "total_edge_count": int(stats.get("edge_count") or 0),
            "max_value_fanout": int(stats.get("max_value_fanout") or 0),
            "max_subject_value_fanout": int(stats.get("max_subject_value_fanout") or 0),
        }
        for kind, stats in fanout_by_type.items()
        if int(stats.get("edges_in_large_clusters") or 0) > 0
        and (evaluated_types is None or kind in evaluated_types)
    ]
    contributors.sort(key=lambda item: (-item["edge_count"], -item["max_value_fanout"], item["identifier_type"]))
    tel["mega_cluster_contributors"] = contributors

    findings: List[Dict[str, Any]] = []
    if tel.get("large_clusters", 0) > 0:
        total_risk_edges = sum(c["edge_count"] for c in contributors)
        total_graph_edges = sum(int(s.get("edge_count") or 0) for s in fanout_by_type.values())
        has_high_fanout_driver = any(
            c["max_subject_value_fanout"] >= 10 or c["max_value_fanout"] >= 25
            for c in contributors
        )

        for c in contributors:
            kind = c["identifier_type"]
            risk_edges = c["edge_count"]
            total_edges = c["total_edge_count"]
            max_vf = c["max_value_fanout"]
            max_svf = c["max_subject_value_fanout"]

            # Do not blame benign low-fanout co-occurring rules inside someone else's mega-cluster.
            if (
                has_high_fanout_driver
                and max_svf < 5
                and max_vf < 10
                and risk_edges < 0.15 * max(1, total_risk_edges)
            ):
                continue

            rules = [
                r
                for r in config.get("rules") or []
                if kind in [k.lower() for k in r.get("match_keys") or []]
            ]
            patch = None
            recommendation = (
                f"Inspect {kind} groups with fanout up to {max_vf} locally before changing matching rules."
            )
            current_value: Optional[int] = None
            proposed_value: Optional[int] = None
            event_hint = (
                " If these high-fanout tables represent 1-to-many child/event records (such as orders, events, or logs), "
                "set their entity_type to EVENT in Step 1 so they attach to a subject without counting as subject over-merges."
                if not has_child_sources
                else ""
            )

            if len(rules) == 1:
                rule = rules[0]
                rule_id = str(rule["id"])
                configured = int(rule.get("max_group_size", 10000))
                current_value = configured
                rule_share = total_edges / max(1, total_graph_edges)

                if configured > 20 and (
                    max_vf >= 10 or rule_share >= 0.50 or len(config.get("rules") or []) == 1
                ):
                    if max_vf >= 20:
                        proposed = max(10, min(100, max_vf // 2, configured - 1))
                    else:
                        proposed = max(5, min(100, configured // 2))
                    if proposed < configured:
                        patch = patch_fn(config, "set_group_limit", rule_id, proposed)
                        proposed_value = proposed
                        patch["label"] = f"Cap {rule_id} max_group_size {configured} → {proposed}"
                        patch["tradeoff"] = (
                            f"Skips {kind} groups larger than {proposed} records, isolating hub/shared values "
                            "while keeping normal links intact."
                        )
                        recommendation = (
                            f"Compare tightening {rule_id} max_group_size ({configured} → {proposed}) "
                            f"instead of removing the rule.{event_hint}"
                        )
                elif len(config.get("rules") or []) > 1 and rule_share < 0.50:
                    patch = patch_fn(config, "remove_rule", rule_id, None)
                    recommendation = (
                        f"Compare removing rule {rule_id} to measure whether {kind} edges drive the oversized clusters."
                    )

            detail = (
                f"{risk_edges:,} {kind} edges occur inside oversized clusters "
                f"(single-value max fanout: {max_vf:,} total / {max_svf:,} subjects).{event_hint}"
            )
            item: Dict[str, Any] = {
                "severity": "high",
                "title": f"High-fanout {kind} links in large clusters (max {max_vf:,} per value)",
                "detail": detail,
                "metric": f"edges_in_large_clusters={risk_edges}, max_value_fanout={max_vf}, max_subject_fanout={max_svf}",
                "recommendation": recommendation,
                "patch": patch,
            }
            if current_value is not None:
                item["current_value"] = current_value
            if proposed_value is not None:
                item["proposed_value"] = proposed_value
            findings.append(item)

        if not findings:
            findings.append(
                {
                    "severity": "high",
                    "title": "Large clusters need review",
                    "detail": (
                        "Clusters exceed size thresholds without a single dominant exact-rule hub "
                        "(e.g. multi-rule or external-edge transitive chaining). Inspect affected clusters locally."
                    ),
                    "metric": f"max_cluster_size={tel.get('max_cluster_size', 0)}",
                    "patch": None,
                }
            )
    elif tel.get("event_heavy_large_clusters", 0) > 0:
        findings.append(
            {
                "severity": "info",
                "title": (
                    f"{tel['event_heavy_large_clusters']} cluster(s) exceed 100 total records due to child/event volume"
                ),
                "detail": (
                    f"Largest cluster has {tel.get('max_cluster_size', 0):,} total records across at most "
                    f"{tel.get('max_subject_cluster_size', 0):,} subject records. "
                    "Child/event fanout is expected and does not indicate subject over-merging."
                ),
                "metric": (
                    f"max_total={tel.get('max_cluster_size', 0)}, "
                    f"max_subjects={tel.get('max_subject_cluster_size', 0)}"
                ),
                "recommendation": "Keep current matching rules; no subject over-merge was detected from cluster size alone.",
                "patch": None,
            }
        )

    return findings


def build_zero_edge_findings(
    config: Dict[str, Any],
    tel: Dict[str, Any],
    extraction_stats: Dict[str, Dict[str, Any]],
    patch_fn: Callable[[Dict[str, Any], str, str, Any], Dict[str, Any]],
    evaluated_types: Optional[Set[str]],
) -> List[Dict[str, Any]]:
    """Diagnose why active rules produced zero edges (single-source vs null vs non-overlapping)."""
    mapped_sources = _mapped_sources_by_type(config)
    edges_by_type = tel.get("edges_by_type") or {}
    findings: List[Dict[str, Any]] = []

    for rule in config.get("rules") or []:
        match_keys = [str(k) for k in rule.get("match_keys") or []]
        if evaluated_types is not None and not any(k.lower() in evaluated_types for k in match_keys):
            continue
        edge_total = sum(int(edges_by_type.get(k.lower(), 0)) for k in match_keys)
        if edge_total > 0:
            continue

        rule_id = str(rule["id"])
        primary_key = match_keys[0].lower() if match_keys else rule_id.lower()
        sources = sorted(
            {
                sid
                for k in match_keys
                for sid in mapped_sources.get(k.lower(), [])
            }
        )
        ext = extraction_stats.get(primary_key, {})
        non_null_rows = int(ext.get("non_null_rows") or 0)
        distinct_vals = int(ext.get("distinct_values") or 0)

        patch = patch_fn(config, "remove_rule", rule_id, None) if len(config.get("rules") or []) > 1 else None
        if len(sources) == 1:
            src_name = sources[0]
            title = f"Rule {rule_id} is only mapped on 1 source ({src_name})"
            detail = (
                f"{primary_key} is mapped only on {src_name} ({non_null_rows:,} non-null values, "
                f"{distinct_vals:,} distinct). Values unique within one source cannot create cross-source edges."
            )
            recommendation = (
                f"Map {primary_key} on a second source in Step 1 if another table carries it, "
                f"or compare removing unused rule {rule_id}."
            )
        elif len(sources) >= 2 and non_null_rows == 0:
            title = f"Rule {rule_id} extracted 0 usable values across {len(sources)} sources"
            detail = (
                f"{primary_key} is mapped on {', '.join(sources)} but yielded 0 non-null, non-excluded values."
            )
            recommendation = (
                f"Check column expressions and identifier exclusions for {primary_key} before removing {rule_id}."
            )
        else:
            title = f"Rule {rule_id} found no overlapping values across {max(len(sources), 1)} sources"
            detail = (
                f"{primary_key} extracted {non_null_rows:,} non-null values ({distinct_vals:,} distinct) "
                f"across {', '.join(sources) or 'mapped sources'} with zero exact matches."
            )
            recommendation = (
                f"Verify canonicalization and source_is_hashed consistency for {primary_key} across sources, "
                f"or compare removing {rule_id}."
            )

        findings.append(
            {
                "severity": "info",
                "title": title,
                "detail": detail,
                "metric": f"sources={len(sources)}, non_null_rows={non_null_rows}, distinct_values={distinct_vals}",
                "recommendation": recommendation,
                "patch": patch,
            }
        )
    return findings


def build_coverage_gap_findings(
    config: Dict[str, Any],
    tel: Dict[str, Any],
    evaluated_types: Optional[Set[str]],
) -> List[Dict[str, Any]]:
    """Surface unruled cross-source identifiers and high-singleton sources (never remove_source)."""
    findings: List[Dict[str, Any]] = []
    mapped_sources = _mapped_sources_by_type(config)

    if evaluated_types is None:
        ruled_keys = {
            str(k).strip().lower()
            for r in config.get("rules") or []
            for k in r.get("match_keys") or []
        }
        unruled = [
            {
                "identifier_type": itype,
                "source_count": len(srcs),
                "sources": srcs,
            }
            for itype, srcs in sorted(mapped_sources.items())
            if len(srcs) >= 2 and itype not in ruled_keys
        ]
        tel["unruled_cross_source_identifiers"] = unruled
        if unruled:
            summary_list = ", ".join(
                f"{u['identifier_type']} ({', '.join(u['sources'])})" for u in unruled[:5]
            )
            findings.append(
                {
                    "severity": "info",
                    "title": f"{len(unruled)} cross-source mapped identifier(s) have no active matching rule",
                    "detail": (
                        f"Mapped on multiple sources without an active rule: {summary_list}. "
                        "These identifiers are currently ignored during extraction."
                    ),
                    "metric": f"unruled_cross_source_identifiers={len(unruled)}",
                    "recommendation": (
                        "Add exact matching rules in Step 2 for identifiers aligned with your target grain, "
                        "or remove unused mappings in Step 1."
                    ),
                    "patch": None,
                }
            )
    else:
        tel["unruled_cross_source_identifiers"] = []

    sources = config.get("sources") or []
    if len(sources) >= 2:
        high_singleton_sources = [
            s
            for s in tel.get("source_coverage") or []
            if int(s.get("total_entities") or 0) >= 10 and float(s.get("singleton_pct") or 0) >= 98.0
        ]
        if high_singleton_sources:
            src_desc = ", ".join(
                f"{s['source_id']} ({s['singleton_entities']:,}/{s['total_entities']:,} unlinked)"
                for s in high_singleton_sources[:4]
            )
            findings.append(
                {
                    "severity": "info",
                    "title": f"{len(high_singleton_sources)} source(s) have >=98% unlinked records",
                    "detail": (
                        f"Mostly isolated records in: {src_desc}. "
                        "This often indicates missing shared identifier mappings, format mismatches, or unruled cross-source keys."
                    ),
                    "metric": f"high_singleton_sources={len(high_singleton_sources)}",
                    "recommendation": (
                        "Check shared identifier mappings and canonicalization for these sources in Steps 1–2."
                    ),
                    "patch": None,
                }
            )

    return findings


def build_llm_explain_payload(report: Dict[str, Any], config: Dict[str, Any]) -> Dict[str, Any]:
    """Construct a strict Zero-PII numeric/structural payload for LLM prioritization & synthesis."""
    tel = report.get("telemetry") or {}
    payload: Dict[str, Any] = {
        k: tel.get(k, 0)
        for k in (
            "total_entities",
            "total_subjects",
            "total_children",
            "total_clusters",
            "max_cluster_size",
            "max_subject_cluster_size",
            "singletons",
            "singleton_cluster_pct",
            "singleton_entity_pct",
            "large_clusters",
            "event_heavy_large_clusters",
        )
    }
    payload["rule_stats"] = [
        {
            "rule": safe_name(rc.get("rule_id")),
            "edge_count": int(rc.get("edge_count") or 0),
            "max_value_fanout": int(rc.get("max_value_fanout") or 0),
            "max_subject_value_fanout": int(rc.get("max_subject_value_fanout") or 0),
            "mapped_source_count": int(rc.get("mapped_source_count") or 0),
        }
        for rc in (tel.get("rule_contributions") or [])[:25]
    ]
    payload["source_summary"] = [
        {
            "source": safe_name(sc.get("source_id")),
            "entity_type": str(sc.get("entity_type") or "PERSON"),
            "total_entities": int(sc.get("total_entities") or 0),
            "singleton_pct": float(sc.get("singleton_pct") or 0.0),
        }
        for sc in (tel.get("source_coverage") or [])[:25]
    ]
    payload["unruled_cross_source_count"] = len(
        tel.get("unruled_cross_source_identifiers") or []
    )
    payload["candidates"] = [
        {
            "id": f["id"],
            "severity": f["severity"],
            "action": f["patch"]["action"] if f.get("patch") else "inspect_locally",
            "target": safe_name(f["patch"]["target"]) if f.get("patch") else None,
            "current_value": f.get("current_value")
            if isinstance(f.get("current_value"), (int, float))
            else None,
            "proposed_value": f["patch"]["value"]
            if f.get("patch") and isinstance(f["patch"]["value"], (int, float))
            else None,
        }
        for f in report.get("findings") or []
    ]
    _ = config  # Config itself never crosses the model boundary.
    return payload
