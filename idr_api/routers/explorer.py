"""
Explorer router — entity search and cluster detail.
"""

import hashlib
import os
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException, Query

from ..dependencies import get_adapter, require_write_access
from ..models import (
    ClusterDetail,
    ClusterSummary,
    EdgeInfo,
    EntityInfo,
    ExclusionRequest,
    OverrideRequest,
    PrivacyForgetRequest,
)

router = APIRouter(tags=["explorer"])


@router.get("/api/clusters", response_model=List[ClusterSummary])
def list_top_clusters(
    limit: int = Query(8, ge=1, le=50),
    adapter=Depends(get_adapter),
):
    """Return top resolved clusters (prioritizing multi-entity clusters) for Explorer cold-start."""
    safe_limit = max(1, min(int(limit), 50))
    try:
        if not adapter.table_exists("idr_out.identity_clusters_current"):
            return []
        rows = adapter.query(
            f"""
            SELECT
                resolved_id,
                cluster_size,
                confidence_score
            FROM idr_out.identity_clusters_current
            ORDER BY
                CASE WHEN cluster_size > 1 THEN 0 ELSE 1 END,
                cluster_size DESC,
                COALESCE(confidence_score, 1.0) ASC,
                resolved_id ASC
            LIMIT {safe_limit}
            """
        )
        return [ClusterSummary(**row) for row in rows]
    except Exception:
        return []


@router.get("/api/entities/search", response_model=List[ClusterSummary])
def search_entities(q: str = Query(..., min_length=3), adapter=Depends(get_adapter)):
    """Search for entities by identifier value, entity_key, resolved_id, or retired crosswalk ID."""
    pattern = f"%{q}%"

    try:
        if adapter.table_exists("idr_out.identity_identifiers_current"):
            rows = adapter.query(
                """
                SELECT DISTINCT
                    c.resolved_id,
                    c.cluster_size,
                    COALESCE(c.confidence_score, 0.0) as confidence_score
                FROM idr_out.identity_clusters_current c
                JOIN idr_out.identity_resolved_membership_current m
                    ON c.resolved_id = m.resolved_id
                LEFT JOIN idr_out.identity_identifiers_current i
                    ON m.entity_key = i.entity_key
                WHERE LOWER(i.identifier_value_norm) LIKE LOWER(?)
                   OR LOWER(m.entity_key) LIKE LOWER(?)
                   OR LOWER(c.resolved_id) LIKE LOWER(?)
                LIMIT 50
            """,
                params=[pattern, pattern, pattern],
            )
            if rows:
                return [ClusterSummary(**row) for row in rows]
    except Exception:
        pass

    # Also check retired resolved_ids in resolved_id_crosswalk
    try:
        if adapter.table_exists("idr_out.resolved_id_crosswalk"):
            cw_rows = adapter.query(
                """
                SELECT DISTINCT
                    c.resolved_id,
                    c.cluster_size,
                    COALESCE(c.confidence_score, 0.0) as confidence_score
                FROM idr_out.resolved_id_crosswalk cw
                JOIN idr_out.identity_clusters_current c
                    ON cw.current_resolved_id = c.resolved_id
                WHERE LOWER(cw.previous_resolved_id) LIKE LOWER(?)
                LIMIT 50
            """,
                params=[pattern],
            )
            if cw_rows:
                return [ClusterSummary(**row) for row in cw_rows]
    except Exception:
        pass

    rows = adapter.query(
        """
        SELECT DISTINCT
            c.resolved_id,
            c.cluster_size,
            COALESCE(c.confidence_score, 0.0) as confidence_score
        FROM idr_out.identity_clusters_current c
        JOIN idr_out.identity_resolved_membership_current m
            ON c.resolved_id = m.resolved_id
        LEFT JOIN (
            SELECT left_entity_key AS entity_key, identifier_value_norm
            FROM idr_out.identity_edges_current
            UNION ALL
            SELECT right_entity_key AS entity_key, identifier_value_norm
            FROM idr_out.identity_edges_current
        ) e
            ON m.entity_key = e.entity_key
        WHERE LOWER(e.identifier_value_norm) LIKE LOWER(?)
           OR LOWER(m.entity_key) LIKE LOWER(?)
           OR LOWER(c.resolved_id) LIKE LOWER(?)
        LIMIT 50
    """,
        params=[pattern, pattern, pattern],
    )

    return [ClusterSummary(**row) for row in rows]


@router.get("/api/clusters/{resolved_id}", response_model=ClusterDetail)
def get_cluster(
    resolved_id: str,
    max_entities: int = Query(500, ge=1, le=5000),
    max_edges: int = Query(1000, ge=1, le=10000),
    adapter=Depends(get_adapter),
):
    """Get cluster detail with bounded entities and edges to handle large superclusters safely."""
    safe_max_entities = max(1, min(int(max_entities), 5000))
    safe_max_edges = max(1, min(int(max_edges), 10000))

    # Cluster info
    try:
        rows = adapter.query(
            """
            SELECT *
            FROM idr_out.identity_clusters_current
            WHERE resolved_id = ?
        """,
            params=[resolved_id],
        )
        cluster = rows[0] if rows else None
    except Exception:
        try:
            rows = adapter.query(
                """
                SELECT resolved_id, cluster_size, COALESCE(confidence_score, 0.0) as confidence_score
                FROM idr_out.identity_clusters_current
                WHERE resolved_id = ?
            """,
                params=[resolved_id],
            )
            cluster = rows[0] if rows else None
        except Exception as e:
            print(f"Error fetching cluster {resolved_id}: {e}")
            cluster = None

    if not cluster:
        raise HTTPException(404, f"Cluster {resolved_id} not found")

    # Entities (bounded for superclusters)
    entities_raw = adapter.query(
        f"""
        SELECT entity_key
        FROM idr_out.identity_resolved_membership_current
        WHERE resolved_id = ?
        LIMIT {safe_max_entities}
    """,
        params=[resolved_id],
    )
    entities = []
    for row in entities_raw:
        ek = row.get("entity_key") or ""
        parts = ek.split(":", 1)
        source_id = parts[0] if len(parts) > 1 else "unknown"
        source_key = parts[1] if len(parts) > 1 else ek
        entities.append(
            EntityInfo(
                entity_key=ek,
                source_id=source_id,
                source_key=source_key,
            )
        )

    # Edges (bounded for superclusters)
    edges_raw = adapter.query(
        f"""
        SELECT DISTINCT
            left_entity_key,
            right_entity_key,
            identifier_type,
            identifier_value_norm as identifier_value,
            COALESCE(edge_score, 1.0) as edge_score
        FROM idr_out.identity_edges_current
        WHERE left_entity_key IN (
            SELECT entity_key
            FROM idr_out.identity_resolved_membership_current
            WHERE resolved_id = ?
        )
        LIMIT {safe_max_edges}
    """,
        params=[resolved_id],
    )
    from idr_core.llm import mask_pii_payload, mask_pii_text

    ext_types = set()
    try:
        if adapter.table_exists("idr_meta.external_edge_source"):
            ext_rows = adapter.query(
                "SELECT DISTINCT UPPER(edge_type) AS et FROM idr_meta.external_edge_source WHERE is_active = TRUE"
            )
            ext_types = {str(r["et"]) for r in (ext_rows or []) if r.get("et")}
    except Exception:
        ext_types = set()
    mask_pii = os.getenv("IDR_PII_ACCESS", "").strip().lower() == "masked"
    truncated = len(entities) >= safe_max_entities or len(edges_raw) >= safe_max_edges
    edges = [
        EdgeInfo(
            left_entity_key=e["left_entity_key"],
            right_entity_key=e["right_entity_key"],
            identifier_type=e["identifier_type"],
            identifier_value=(
                mask_pii_text(str(e.get("identifier_value") or ""))
                if mask_pii and e.get("identifier_value")
                else (e.get("identifier_value") or "")
            ),
            rule_id=e.get("rule_id") or f"exact_{e.get('identifier_type', 'unknown')}",
            score=float(e.get("edge_score")) if e.get("edge_score") is not None else 1.0,
            is_external=(
                str(e.get("identifier_type") or "").upper() in ext_types
                or str(e.get("identifier_type") or "").upper().startswith("EXT_")
            ),
        )
        for e in edges_raw
    ]

    # Golden Profile & opt-in provenance/quality (if generated)
    from idr_core.profile_provenance import fetch_profile_provenance_and_quality

    golden_profile = None
    for profile_table in ("idr_out.golden_profiles", "idr_out.golden_profile_current"):
        try:
            if adapter.table_exists(profile_table):
                profile_rows = adapter.query(
                    f"SELECT * FROM {profile_table} WHERE resolved_id = ?",
                    params=[resolved_id],
                )
                if profile_rows:
                    raw_profile = dict(profile_rows[0])
                    golden_profile = {
                        k: (str(v) if v is not None and not isinstance(v, (str, int, float, bool)) else v)
                        for k, v in raw_profile.items()
                        if k not in ("resolved_id", "run_id", "updated_at", "updated_ts")
                    }
                    break
        except Exception:
            pass
    golden_profile_provenance, golden_profile_quality = fetch_profile_provenance_and_quality(
        adapter, resolved_id
    )
    if mask_pii:
        if golden_profile:
            golden_profile = mask_pii_payload(golden_profile)
        if golden_profile_provenance:
            golden_profile_provenance = {
                attr: (
                    {**meta, "winning_record_key": mask_pii_text(str(meta["winning_record_key"]))}
                    if isinstance(meta, dict) and meta.get("winning_record_key")
                    else meta
                )
                for attr, meta in golden_profile_provenance.items()
            }

    # Crosswalk history (retired or split resolved_ids involving this cluster)
    crosswalk_history = []
    try:
        if adapter.table_exists("idr_out.resolved_id_crosswalk"):
            cw_rows = adapter.query(
                """
                SELECT previous_resolved_id, current_resolved_id, change_type, entities_moved, run_id, updated_at
                FROM idr_out.resolved_id_crosswalk
                WHERE current_resolved_id = ? OR previous_resolved_id = ?
                ORDER BY updated_at DESC
            """,
                params=[resolved_id, resolved_id],
            )
            for cw in cw_rows:
                crosswalk_history.append(
                    {
                        "previous_resolved_id": cw.get("previous_resolved_id"),
                        "current_resolved_id": cw.get("current_resolved_id"),
                        "change_type": cw.get("change_type"),
                        "entities_moved": cw.get("entities_moved"),
                        "run_id": cw.get("run_id"),
                        "updated_at": str(cw.get("updated_at") or ""),
                    }
                )
    except Exception:
        pass

    c_size = int(cluster.get("cluster_size") or 0)
    subj_cnt = int(cluster.get("subject_count") if cluster.get("subject_count") is not None else c_size)
    child_cnt = int(cluster.get("child_count") or 0)
    subj_fanout = int(cluster.get("subject_fanout") or cluster.get("max_fanout") or 1)
    edge_div = int(cluster.get("edge_diversity") or 0)
    edge_cnt = int(cluster.get("edge_count") or 0)
    has_external = any(ed.is_external for ed in edges)
    verdict = (
        "SINGLETON"
        if c_size <= 1
        else "REVIEW_OVERMERGE"
        if subj_fanout >= 20
        else "REVIEW_EXTERNAL"
        if has_external
        else "HIGH_CORROBORATED"
        if edge_div >= 2
        else "SINGLE_RULE"
    )
    confidence_breakdown = {
        "verdict": verdict,
        "confidence_score": cluster.get("confidence_score"),
        "subject_count": subj_cnt,
        "child_count": child_cnt,
        "subject_fanout": subj_fanout,
        "max_fanout": int(cluster.get("max_fanout") or 1),
        "edge_diversity": edge_div,
        "edge_count": edge_cnt,
        "match_density": cluster.get("match_density"),
        "has_external_bridge": has_external,
        "reason": cluster.get("primary_reason") or "",
    }

    return ClusterDetail(
        resolved_id=cluster["resolved_id"],
        cluster_size=cluster["cluster_size"],
        confidence_score=cluster.get("confidence_score"),
        confidence_breakdown=confidence_breakdown,
        entities=entities,
        edges=edges,
        golden_profile=golden_profile,
        golden_profile_provenance=golden_profile_provenance,
        golden_profile_quality=golden_profile_quality,
        crosswalk_history=crosswalk_history,
        truncated=truncated,
    )


@router.post("/api/overrides")
def manage_override(
    req: OverrideRequest,
    adapter=Depends(get_adapter),
    _user: Dict[str, Any] = Depends(require_write_access),
):
    """Manage manual stewardship overrides (FORCE_LINK, DO_NOT_LINK, ISOLATE) from the UI."""
    act = (req.action or "add").strip().lower()
    if act == "list":
        if not adapter.table_exists("idr_meta.identity_override"):
            return {"status": "ok", "overrides": []}
        rows = adapter.query(
            "SELECT * FROM idr_meta.identity_override WHERE is_active = TRUE ORDER BY created_at DESC"
        )
        return {"status": "ok", "overrides": rows}

    if not req.override_type or not req.entity_key_a:
        raise HTTPException(400, "override_type and entity_key_a are required")

    otype = req.override_type.strip().upper()
    if otype not in ("FORCE_LINK", "DO_NOT_LINK", "ISOLATE"):
        raise HTTPException(400, f"Invalid override_type '{otype}'")
    if otype in ("FORCE_LINK", "DO_NOT_LINK") and not (
        req.entity_key_b and req.entity_key_b.strip() and req.entity_key_b.strip() != "__ISOLATE__"
    ):
        raise HTTPException(400, f"entity_key_b is required for {otype} overrides")

    ek_a = req.entity_key_a.strip().replace("'", "''")
    ek_b = (req.entity_key_b.strip() if req.entity_key_b else "__ISOLATE__").replace("'", "''")
    rsn = (req.reason or "UI stewardship override").replace("'", "''")

    if act == "remove":
        adapter.execute(f"""
            DELETE FROM idr_meta.identity_override
            WHERE UPPER(override_type) = '{otype}'
              AND entity_key_a = '{ek_a}'
              AND entity_key_b = '{ek_b}'
        """)
        return {"status": "ok", "action": "removed", "override_type": otype, "entity_key_a": ek_a, "entity_key_b": ek_b}

    from idr_core.adapters.base import get_dialect_config

    current_ts = get_dialect_config(adapter.dialect)["current_timestamp"]
    override_id = f"ov_{hashlib.md5(f'{otype}:{ek_a}:{ek_b}'.encode()).hexdigest()[:12]}"
    adapter.execute(f"""
        DELETE FROM idr_meta.identity_override
        WHERE UPPER(override_type) = '{otype}'
          AND entity_key_a = '{ek_a}'
          AND entity_key_b = '{ek_b}'
    """)
    adapter.execute(f"""
        INSERT INTO idr_meta.identity_override
        (override_id, override_type, entity_key_a, entity_key_b, reason, created_by, is_active, created_at)
        VALUES ('{override_id}', '{otype}', '{ek_a}', '{ek_b}', '{rsn}', 'ui', TRUE, {current_ts})
    """)
    return {"status": "ok", "action": "added", "override_id": override_id, "override_type": otype, "entity_key_a": ek_a, "entity_key_b": ek_b}


@router.post("/api/exclusions")
def manage_exclusion(
    req: ExclusionRequest,
    adapter=Depends(get_adapter),
    _user: Dict[str, Any] = Depends(require_write_access),
):
    """Manage identifier exclusion rules (poison-pill suppression) directly from the UI."""
    act = (req.action or "add").strip().lower()
    if act == "list":
        if not adapter.table_exists("idr_meta.identifier_exclusion"):
            return {"status": "ok", "exclusions": []}
        rows = adapter.query("SELECT * FROM idr_meta.identifier_exclusion")
        return {"status": "ok", "exclusions": rows}

    if not req.identifier_type or not req.identifier_value_pattern:
        raise HTTPException(400, "identifier_type and identifier_value_pattern are required")

    id_type = req.identifier_type.strip().upper().replace("'", "''")
    pattern = req.identifier_value_pattern.strip().replace("'", "''")
    mtype = (req.match_type or "EXACT").strip().upper()
    if mtype not in ("EXACT", "LIKE"):
        raise HTTPException(400, f"Invalid match_type '{mtype}'. Use EXACT or LIKE.")
    rsn = (req.reason or "UI stewardship exclusion").replace("'", "''")

    adapter.execute(f"""
        DELETE FROM idr_meta.identifier_exclusion
        WHERE UPPER(identifier_type) = '{id_type}'
          AND LOWER(identifier_value_pattern) = LOWER('{pattern}')
    """)
    if act == "remove":
        return {
            "status": "ok",
            "action": "removed",
            "identifier_type": id_type,
            "identifier_value_pattern": pattern,
        }

    adapter.execute(f"""
        INSERT INTO idr_meta.identifier_exclusion
        (identifier_type, identifier_value_pattern, match_type, reason)
        VALUES ('{id_type}', '{pattern}', '{mtype}', '{rsn}')
    """)
    return {
        "status": "ok",
        "action": "added",
        "identifier_type": id_type,
        "identifier_value_pattern": pattern,
        "match_type": mtype,
    }


@router.post("/api/privacy/forget")
def privacy_forget(
    req: PrivacyForgetRequest,
    adapter=Depends(get_adapter),
    _user: Dict[str, Any] = Depends(require_write_access),
):
    """Execute or preview a GDPR / CCPA Right-to-be-Forgotten cascading graph purge from the UI."""
    if not any([req.identifier_value, req.entity_key, req.resolved_id]):
        raise HTTPException(400, "Provide identifier_value, entity_key, or resolved_id")

    from idr_core.privacy import PrivacyManager

    pm = PrivacyManager(adapter)
    return pm.forget(
        identifier_value=req.identifier_value,
        entity_key=req.entity_key,
        resolved_id=req.resolved_id,
        dry_run=req.dry_run,
        requested_by="ui",
        reason=req.reason,
    )
