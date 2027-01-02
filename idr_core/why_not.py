"""
Deterministic `idr why-not` & `idr why` Pair Debugger.

Explains with zero hallucination either:
- **MERGED**: exact shortest bridge path over `idr_out.identity_edges_current`, OR
- **NOT_MERGED**: ordered checklist of every deterministic, governance, composite,
  and probabilistic gate that prevented `entity_key_a` and `entity_key_b` from merging.

Respects `IDR_PII_ACCESS=masked` by default via `idr_core.pii_governance`.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import defaultdict, deque
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .adapters.base import get_dialect_config
from .canonicalizers import SENTINEL_VALUES, canonicalize_value_py
from .composite_rules import build_composite_token_py, parse_composite_spec
from .config.validators import validate_identifier, validate_sql_expr
from .pii_governance import mask_pii_payload

_ALTERNATIVE_CANONICALIZERS: Tuple[str, ...] = (
    "LOWERCASE",
    "EMAIL_STRIP_PLUS",
    "PHONE_DIGITS",
    "PHONE_US_10",
    "ALPHANUMERIC_UPPER",
)


def _should_mask_pii(mask_pii: Optional[bool]) -> bool:
    if mask_pii is not None:
        return bool(mask_pii)
    return os.environ.get("IDR_PII_ACCESS", "masked").strip().lower() != "full"


def _mask_value(val: Any, id_type: str, do_mask: bool) -> Any:
    if val is None or not do_mask:
        return val
    text = str(val)
    if not text:
        return text
    key = id_type.lower() if id_type else "identifier_value"
    masked = mask_pii_payload({key: text})
    out = masked.get(key)
    if out != text:
        return out
    # Fallback generic redaction preserving minimal shape for opaque IDs/tokens.
    if len(text) <= 4:
        return "***"
    return f"{text[:2]}***{text[-2:]}"


def _split_entity_key(entity_key: str) -> Tuple[str, str]:
    if ":" not in entity_key:
        return "", entity_key
    table_id, raw_key = entity_key.split(":", 1)
    return table_id, raw_key


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _matches_exclusion(value: str, excl_row: Dict[str, Any]) -> bool:
    pattern = str(excl_row.get("identifier_value_pattern") or "")
    mtype = str(excl_row.get("match_type") or "EXACT").strip().upper()
    if mtype == "EXACT":
        return value.lower() == pattern.lower()
    if mtype == "LIKE":
        like_pat = pattern if ("%" in pattern or "_" in pattern) else f"%{pattern}%"
        regex = "^" + re.escape(like_pat).replace("%", ".*").replace("_", ".") + "$"
        return bool(re.match(regex, value, re.IGNORECASE))
    if mtype == "REGEX":
        try:
            return bool(re.search(pattern, value, re.IGNORECASE))
        except re.error:
            return False
    return False


def _load_membership(adapter, ek_a: str, ek_b: str) -> Dict[str, str]:
    if not adapter.table_exists("idr_out.identity_resolved_membership_current"):
        return {}
    rows = adapter.query(
        "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current "
        "WHERE entity_key IN (?, ?)",
        [ek_a, ek_b],
    )
    return {str(r["entity_key"]): str(r["resolved_id"]) for r in rows}


def _find_shortest_bridge(
    adapter, ek_a: str, ek_b: str, *, max_depth: int = 8, max_edges: int = 5000
) -> List[Dict[str, Any]]:
    """BFS shortest path between `ek_a` and `ek_b` over `idr_out.identity_edges_current`."""
    if not adapter.table_exists("idr_out.identity_edges_current"):
        return []
    # Restrict search to cluster edges when membership is known.
    mem = _load_membership(adapter, ek_a, ek_b)
    cluster_id = mem.get(ek_a)
    edge_rows: List[Dict[str, Any]] = []
    if cluster_id and mem.get(ek_b) == cluster_id:
        edge_rows = adapter.query(
            "SELECT e.left_entity_key, e.right_entity_key, e.identifier_type, "
            "e.identifier_value_norm, e.edge_score "
            "FROM idr_out.identity_edges_current e "
            "JOIN idr_out.identity_resolved_membership_current ml "
            "  ON e.left_entity_key = ml.entity_key "
            "JOIN idr_out.identity_resolved_membership_current mr "
            "  ON e.right_entity_key = mr.entity_key "
            "WHERE ml.resolved_id = ? AND mr.resolved_id = ? "
            f"LIMIT {max_edges}",
            [cluster_id, cluster_id],
        )
    else:
        edge_rows = adapter.query(
            "SELECT left_entity_key, right_entity_key, identifier_type, "
            "identifier_value_norm, edge_score "
            "FROM idr_out.identity_edges_current "
            f"LIMIT {max_edges}"
        )

    adj: Dict[str, List[Tuple[str, Dict[str, Any]]]] = defaultdict(list)
    for r in edge_rows:
        u, v = str(r["left_entity_key"]), str(r["right_entity_key"])
        info = {
            "left_entity_key": u,
            "right_entity_key": v,
            "identifier_type": str(r["identifier_type"]),
            "identifier_value_norm": r.get("identifier_value_norm"),
            "edge_score": float(r["edge_score"]) if r.get("edge_score") is not None else 1.0,
        }
        adj[u].append((v, info))
        adj[v].append((u, info))

    queue: deque[Tuple[str, List[Dict[str, Any]]]] = deque([(ek_a, [])])
    visited = {ek_a}
    while queue:
        node, path = queue.popleft()
        if len(path) >= max_depth:
            continue
        for nxt, edge_info in adj.get(node, []):
            if nxt in visited:
                continue
            new_path = path + [edge_info]
            if nxt == ek_b:
                return new_path
            visited.add(nxt)
            queue.append((nxt, new_path))
    return []


def _fetch_raw_source_row(
    adapter,
    source_row: Dict[str, Any],
    entity_key: str,
    mappings: Sequence[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Fetch raw identifier and issuer values for one `entity_key` from its source table."""
    table_fqn = str(source_row["table_fqn"])
    if not adapter.table_exists(table_fqn):
        return None
    table_id = validate_identifier(str(source_row["table_id"]), "source_table.table_id")
    key_expr = validate_sql_expr(str(source_row["entity_key_expr"]), "source_table.entity_key_expr")
    str_t = get_dialect_config(adapter.dialect)["string_type"]

    select_parts: List[str] = []
    for idx, m in enumerate(mappings):
        val_expr = validate_sql_expr(str(m["identifier_value_expr"]), "identifier_value_expr")
        select_parts.append(f"CAST(({val_expr}) AS {str_t}) AS _val_{idx}")
        if m.get("issuer_expr") and str(m["issuer_expr"]).strip():
            iss_expr = validate_sql_expr(str(m["issuer_expr"]).strip(), "issuer_expr")
            select_parts.append(f"CAST(({iss_expr}) AS {str_t}) AS _iss_{idx}")
        else:
            select_parts.append(f"CAST(NULL AS {str_t}) AS _iss_{idx}")

    if not select_parts:
        select_parts.append(f"CAST(({key_expr}) AS {str_t}) AS _ek_raw")

    sql = (
        f"SELECT {', '.join(select_parts)} FROM {table_fqn} "
        f"WHERE CONCAT('{table_id}', ':', CAST(({key_expr}) AS {str_t})) = ? "
        f"LIMIT 1"
    )
    rows = adapter.query(sql, [entity_key])
    if not rows:
        return None
    row = rows[0]
    parsed: Dict[str, Dict[str, Any]] = {}
    for idx, m in enumerate(mappings):
        id_type = str(m["identifier_type"]).upper()
        parsed[id_type] = {
            "raw_value": row.get(f"_val_{idx}"),
            "issuer": row.get(f"_iss_{idx}"),
            "is_hashed": bool(m.get("is_hashed", False)) or bool(m.get("source_is_hashed", False)),
        }
    return parsed


def _check_probabilistic_pairs(
    adapter, ek_a: str, ek_b: str
) -> List[Dict[str, Any]]:
    """Inspect active `idr_meta.external_edge_source` pair tables for `(ek_a, ek_b)`."""
    if not adapter.table_exists("idr_meta.external_edge_source"):
        return []
    findings: List[Dict[str, Any]] = []
    sources = adapter.query(
        "SELECT edge_source_id, table_fqn, edge_type, left_entity_key_expr, right_entity_key_expr, "
        "left_source_id_expr, right_source_id_expr, score_expr, min_score, max_degree "
        "FROM idr_meta.external_edge_source WHERE is_active = TRUE"
    )
    str_t = get_dialect_config(adapter.dialect)["string_type"]
    flt_t = get_dialect_config(adapter.dialect).get("float_type", "DOUBLE")

    for s in sources:
        table_fqn = str(s["table_fqn"])
        if not adapter.table_exists(table_fqn):
            continue
        l_key = validate_sql_expr(str(s["left_entity_key_expr"]), "left_entity_key_expr")
        r_key = validate_sql_expr(str(s["right_entity_key_expr"]), "right_entity_key_expr")
        score_col = validate_sql_expr(str(s.get("score_expr") or "match_probability"), "score_expr")
        l_expr = (
            f"CONCAT(CAST({s['left_source_id_expr']} AS {str_t}), ':', CAST({l_key} AS {str_t}))"
            if s.get("left_source_id_expr")
            else f"CAST({l_key} AS {str_t})"
        )
        r_expr = (
            f"CONCAT(CAST({s['right_source_id_expr']} AS {str_t}), ':', CAST({r_key} AS {str_t}))"
            if s.get("right_source_id_expr")
            else f"CAST({r_key} AS {str_t})"
        )
        try:
            rows = adapter.query(
                f"SELECT CAST({score_col} AS {flt_t}) AS score FROM {table_fqn} "
                f"WHERE ({l_expr} = ? AND {r_expr} = ?) OR ({l_expr} = ? AND {r_expr} = ?) "
                f"ORDER BY score DESC LIMIT 1",
                [ek_a, ek_b, ek_b, ek_a],
            )
        except Exception:
            continue
        if not rows:
            continue
        score = float(rows[0]["score"])
        min_score = float(s["min_score"] if s.get("min_score") is not None else 0.85)
        max_degree = int(s["max_degree"] if s.get("max_degree") is not None else 25)
        if score < min_score:
            findings.append(
                {
                    "reason_code": "PROBABILISTIC_BELOW_THRESHOLD",
                    "edge_source_id": s["edge_source_id"],
                    "edge_type": s["edge_type"],
                    "score": round(score, 4),
                    "min_score": min_score,
                    "detail": (
                        f"Pair scored {score:.4f} in '{s['edge_source_id']}', "
                        f"below active min_score threshold {min_score:.4f}."
                    ),
                    "suggestion": (
                        f"Lower min_score for '{s['edge_source_id']}' to <= {score:.2f} "
                        "in the Probabilistic Threshold Slider (or review precision impact first)."
                    ),
                }
            )
        else:
            findings.append(
                {
                    "reason_code": "PROBABILISTIC_DEGREE_CAPPED",
                    "edge_source_id": s["edge_source_id"],
                    "edge_type": s["edge_type"],
                    "score": round(score, 4),
                    "min_score": min_score,
                    "max_degree": max_degree,
                    "detail": (
                        f"Pair scored {score:.4f} (>= {min_score:.4f}) in '{s['edge_source_id']}' "
                        f"but was not materialized as an edge (likely capped by max_degree={max_degree} "
                        "or suppressed by entity_kind/override rules)."
                    ),
                    "suggestion": (
                        f"Increase max_degree above {max_degree} for '{s['edge_source_id']}' "
                        "if this hub is a legitimate entity."
                    ),
                }
            )
    return findings


def diagnose_entity_pair(
    adapter,
    entity_key_a: str,
    entity_key_b: str,
    *,
    mask_pii: Optional[bool] = None,
) -> Dict[str, Any]:
    """
    Deterministically explain why `entity_key_a` and `entity_key_b` are `MERGED` or `NOT_MERGED`.
    """
    ek_a = str(entity_key_a or "").strip()
    ek_b = str(entity_key_b or "").strip()
    if not ek_a or not ek_b:
        raise ValueError("Both entity_key_a and entity_key_b are required")

    do_mask = _should_mask_pii(mask_pii)
    mem = _load_membership(adapter, ek_a, ek_b)
    res_a = mem.get(ek_a)
    res_b = mem.get(ek_b)

    if ek_a == ek_b:
        return {
            "status": "MERGED",
            "entity_key_a": ek_a,
            "entity_key_b": ek_b,
            "resolved_id_a": res_a,
            "resolved_id_b": res_b,
            "primary_reason": "SAME_ENTITY_KEY",
            "summary": "Both inputs refer to the exact same entity_key.",
            "bridge_path": [],
            "findings": [],
            "suggested_actions": [],
            "pii_masked": do_mask,
        }

    # --- MERGED path ---
    if res_a and res_b and res_a == res_b:
        bridge = _find_shortest_bridge(adapter, ek_a, ek_b)
        safe_bridge = [
            {
                "left_entity_key": e["left_entity_key"],
                "right_entity_key": e["right_entity_key"],
                "identifier_type": e["identifier_type"],
                "match_value": _mask_value(e["identifier_value_norm"], e["identifier_type"], do_mask),
                "edge_score": round(float(e["edge_score"]), 4),
            }
            for e in bridge
        ]
        summary = (
            f"Merged in cluster {res_a} via {len(safe_bridge)} edge hop(s)."
            if safe_bridge
            else f"Merged in cluster {res_a}."
        )
        return {
            "status": "MERGED",
            "entity_key_a": ek_a,
            "entity_key_b": ek_b,
            "resolved_id_a": res_a,
            "resolved_id_b": res_b,
            "primary_reason": "CONNECTED_PATH" if safe_bridge else "SAME_CLUSTER",
            "hop_count": len(safe_bridge),
            "summary": summary,
            "bridge_path": safe_bridge,
            "findings": [],
            "suggested_actions": [
                "If this merge is incorrect, add a DO_NOT_LINK override between these keys."
            ],
            "pii_masked": do_mask,
        }

    # --- NOT_MERGED diagnostic gates ---
    findings: List[Dict[str, Any]] = []
    suggestions: List[str] = []

    def _add(item: Dict[str, Any]) -> None:
        findings.append(item)
        sug = item.get("suggestion")
        if sug and sug not in suggestions:
            suggestions.append(sug)

    # Gate 1: RTBF suppression
    if adapter.table_exists("idr_meta.privacy_suppression"):
        ha, hb = _sha256_hex(ek_a), _sha256_hex(ek_b)
        sup_rows = adapter.query(
            "SELECT entity_key_hash FROM idr_meta.privacy_suppression "
            "WHERE entity_key_hash IN (?, ?)",
            [ha, hb],
        )
        sup_set = {str(r["entity_key_hash"]) for r in sup_rows}
        if ha in sup_set or hb in sup_set:
            which = [k for k, h in ((ek_a, ha), (ek_b, hb)) if h in sup_set]
            _add(
                {
                    "reason_code": "RTBF_SUPPRESSED",
                    "entities": which,
                    "detail": f"Entity key(s) {', '.join(which)} are blocked by GDPR/CCPA suppression.",
                    "suggestion": "Suppressed entities cannot be linked without revoking the privacy suppression.",
                }
            )

    # Gate 2: Stewardship overrides (DO_NOT_LINK / ISOLATE)
    if adapter.table_exists("idr_meta.identity_override"):
        ov_rows = adapter.query(
            "SELECT override_type, entity_key_a, entity_key_b, reason "
            "FROM idr_meta.identity_override "
            "WHERE is_active = TRUE AND ("
            "  (override_type = 'DO_NOT_LINK' AND ((entity_key_a = ? AND entity_key_b = ?) OR (entity_key_a = ? AND entity_key_b = ?))) "
            "  OR (override_type = 'ISOLATE' AND entity_key_a IN (?, ?))"
            ")",
            [ek_a, ek_b, ek_b, ek_a, ek_a, ek_b],
        )
        for ov in ov_rows:
            otype = str(ov["override_type"]).upper()
            _add(
                {
                    "reason_code": "OVERRIDE_BLOCKED",
                    "override_type": otype,
                    "detail": (
                        f"Active {otype} override blocks merging"
                        + (f": {ov['reason']}" if ov.get("reason") else ".")
                    ),
                    "suggestion": f"Remove or deactivate the {otype} override in idr_meta.identity_override to allow linking.",
                }
            )

    # Load source table registry
    tid_a, _ = _split_entity_key(ek_a)
    tid_b, _ = _split_entity_key(ek_b)
    sources_map: Dict[str, Dict[str, Any]] = {}
    if adapter.table_exists("idr_meta.source_table"):
        for r in adapter.query(
            "SELECT table_id, table_fqn, entity_type, entity_kind, entity_key_expr "
            "FROM idr_meta.source_table WHERE table_id IN (?, ?)",
            [tid_a, tid_b],
        ):
            sources_map[str(r["table_id"])] = r

    src_a = sources_map.get(tid_a)
    src_b = sources_map.get(tid_b)

    # Gate 3: entity_kind isolation
    if src_a and src_b:
        kind_a = str(src_a.get("entity_kind") or "person").strip().lower()
        kind_b = str(src_b.get("entity_kind") or "person").strip().lower()
        if kind_a != kind_b:
            _add(
                {
                    "reason_code": "ENTITY_KIND_MISMATCH",
                    "entity_kind_a": kind_a,
                    "entity_kind_b": kind_b,
                    "detail": (
                        f"Sources have different entity_kind isolation boundaries: "
                        f"'{tid_a}' is '{kind_a}', '{tid_b}' is '{kind_b}'."
                    ),
                    "suggestion": "Align entity_kind on both source tables only if they represent the same real-world domain.",
                }
            )

    # Load mappings, rules, exclusions
    id_mappings: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    if adapter.table_exists("idr_meta.identifier_mapping"):
        for r in adapter.query(
            "SELECT table_id, identifier_type, identifier_value_expr, is_hashed, source_is_hashed, issuer_expr "
            "FROM idr_meta.identifier_mapping WHERE table_id IN (?, ?)",
            [tid_a, tid_b],
        ):
            id_mappings[str(r["table_id"])].append(r)

    exact_rules: Dict[str, Dict[str, Any]] = {}
    composite_rules: List[Dict[str, Any]] = []
    if adapter.table_exists("idr_meta.rule"):
        for r in adapter.query(
            "SELECT rule_id, identifier_type, canonicalize, max_group_size, rule_type, composite_components_json "
            "FROM idr_meta.rule WHERE is_active = TRUE ORDER BY priority"
        ):
            rtype = str(r.get("rule_type") or "EXACT").upper()
            if rtype == "COMPOSITE_EXACT":
                composite_rules.append(r)
            else:
                exact_rules.setdefault(str(r["identifier_type"]).upper(), r)

    exclusions_by_type: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    if adapter.table_exists("idr_meta.identifier_exclusion"):
        for r in adapter.query(
            "SELECT identifier_type, identifier_value_pattern, match_type, reason "
            "FROM idr_meta.identifier_exclusion"
        ):
            exclusions_by_type[str(r["identifier_type"]).upper()].append(r)

    raw_a = _fetch_raw_source_row(adapter, src_a, ek_a, id_mappings.get(tid_a, [])) if src_a else None
    raw_b = _fetch_raw_source_row(adapter, src_b, ek_b, id_mappings.get(tid_b, [])) if src_b else None

    if not res_a and raw_a is None or not res_b and raw_b is None:
        missing = []
        if not res_a and raw_a is None:
            missing.append(ek_a)
        if not res_b and raw_b is None:
            missing.append(ek_b)
        _add(
            {
                "reason_code": "ENTITY_NOT_FOUND",
                "entities": missing,
                "detail": f"Entity key(s) not found in resolved membership or source tables: {', '.join(missing)}.",
                "suggestion": "Verify the entity_key format ('<table_id>:<source_pk>') and re-run `idr run`.",
            }
        )

    # Gate 4: Raw identifier replay across shared identifier_types
    if raw_a is not None and raw_b is not None:
        shared_types = sorted(set(raw_a.keys()) & set(raw_b.keys()))
        for id_type in shared_types:
            rule = exact_rules.get(id_type)
            canon = str(rule["canonicalize"]) if rule and rule.get("canonicalize") else "NONE"
            va = raw_a[id_type]["raw_value"]
            vb = raw_b[id_type]["raw_value"]
            ia = raw_a[id_type]["issuer"]
            ib = raw_b[id_type]["issuer"]

            if va is None or vb is None:
                continue

            # Check sentinel / blank / too-short phone
            na_no_iss = canonicalize_value_py(va, canon)
            nb_no_iss = canonicalize_value_py(vb, canon)
            if na_no_iss is None or nb_no_iss is None:
                raw_low_a = str(va).strip().lower()
                raw_low_b = str(vb).strip().lower()
                if raw_low_a in SENTINEL_VALUES or raw_low_b in SENTINEL_VALUES or (
                    canon.upper().startswith("PHONE") and (len(re.sub(r"[^0-9]", "", str(va))) < 7 or len(re.sub(r"[^0-9]", "", str(vb))) < 7)
                ):
                    _add(
                        {
                            "reason_code": "SENTINEL_OR_SHORT_VALUE",
                            "identifier_type": id_type,
                            "value_a": _mask_value(va, id_type, do_mask),
                            "value_b": _mask_value(vb, id_type, do_mask),
                            "detail": f"Identifier '{id_type}' was dropped because one or both values are sentinel/blank/too short under '{canon}'.",
                            "suggestion": f"Verify source data quality for '{id_type}' before matching.",
                        }
                    )
                continue

            # Issuer namespace mismatch
            na_iss = canonicalize_value_py(va, canon, issuer=ia) if ia is not None else na_no_iss
            nb_iss = canonicalize_value_py(vb, canon, issuer=ib) if ib is not None else nb_no_iss
            if na_no_iss == nb_no_iss and na_iss != nb_iss:
                _add(
                    {
                        "reason_code": "ISSUER_MISMATCH",
                        "identifier_type": id_type,
                        "value": _mask_value(na_no_iss, id_type, do_mask),
                        "issuer_a": str(ia) if ia is not None else None,
                        "issuer_b": str(ib) if ib is not None else None,
                        "detail": f"Normalized '{id_type}' matches, but issuer scopes differ ('{ia}' vs '{ib}').",
                        "suggestion": "Keep issuer scoping if namespaces are distinct (e.g. hospital MRNs), or align issuer values.",
                    }
                )
                continue

            if na_iss == nb_iss:
                # Check exclusions
                excl_hit = None
                for excl in exclusions_by_type.get(id_type, []):
                    if _matches_exclusion(na_iss, excl) or _matches_exclusion(na_no_iss, excl):
                        excl_hit = excl
                        break
                if excl_hit:
                    _add(
                        {
                            "reason_code": "EXCLUSION_FILTERED",
                            "identifier_type": id_type,
                            "value": _mask_value(na_no_iss, id_type, do_mask),
                            "pattern": excl_hit.get("identifier_value_pattern"),
                            "match_type": excl_hit.get("match_type"),
                            "detail": (
                                f"Matching '{id_type}' was blocked by exclusion rule "
                                f"({excl_hit.get('match_type')}: '{excl_hit.get('identifier_value_pattern')}')."
                            ),
                            "suggestion": "Remove or narrow the exclusion pattern in idr_meta.identifier_exclusion if this value is valid.",
                        }
                    )
                    continue

                # Check supernode / skipped_identifier_groups
                if adapter.table_exists("idr_out.skipped_identifier_groups"):
                    skip_rows = adapter.query(
                        "SELECT group_size, max_allowed, reason FROM idr_out.skipped_identifier_groups "
                        "WHERE UPPER(identifier_type) = ? AND identifier_value_norm = ? "
                        "ORDER BY skipped_at DESC LIMIT 1",
                        [id_type, na_iss],
                    )
                    if skip_rows:
                        sr = skip_rows[0]
                        _add(
                            {
                                "reason_code": "SUPERNODE_SKIPPED",
                                "identifier_type": id_type,
                                "value": _mask_value(na_no_iss, id_type, do_mask),
                                "group_size": int(sr["group_size"]),
                                "max_allowed": int(sr["max_allowed"]),
                                "detail": (
                                    f"Matching '{id_type}' was skipped as a supernode "
                                    f"(group_size={sr['group_size']} > max_group_size={sr['max_allowed']})."
                                ),
                                "suggestion": (
                                    f"Raise max_group_size above {sr['group_size']} for rule '{id_type}' "
                                    "only if this shared value is NOT a placeholder or household hub."
                                ),
                            }
                        )
                        continue
            else:
                # Test alternative canonicalizers for CANONICALIZATION_MISMATCH
                alt_match = None
                for alt in _ALTERNATIVE_CANONICALIZERS:
                    if alt == canon.upper():
                        continue
                    aa = canonicalize_value_py(va, alt)
                    ab = canonicalize_value_py(vb, alt)
                    if aa is not None and ab is not None and aa == ab:
                        alt_match = alt
                        break
                if alt_match:
                    _add(
                        {
                            "reason_code": "CANONICALIZATION_MISMATCH",
                            "identifier_type": id_type,
                            "active_canonicalizer": canon,
                            "suggested_canonicalizer": alt_match,
                            "value_a": _mask_value(va, id_type, do_mask),
                            "value_b": _mask_value(vb, id_type, do_mask),
                            "detail": (
                                f"'{id_type}' values differ under '{canon}' "
                                f"but MATCH identically under '{alt_match}'."
                            ),
                            "suggestion": f"Switch '{id_type}' rule canonicalize preset from '{canon}' to '{alt_match}'.",
                        }
                    )

        # Gate 5: Composite rules
        for crule in composite_rules:
            comps, hash_tok = parse_composite_spec(crule.get("composite_components_json"))
            if len(comps) < 2:
                continue
            comp_status: List[Dict[str, Any]] = []
            vals_a: Dict[str, Any] = {}
            vals_b: Dict[str, Any] = {}
            all_present = True
            any_diff = False
            for comp in comps:
                ctype = str(comp["identifier_type"]).upper()
                ccanon = str(comp.get("canonicalize") or "LOWERCASE")
                va = canonicalize_value_py(raw_a.get(ctype, {}).get("raw_value"), ccanon)
                vb = canonicalize_value_py(raw_b.get(ctype, {}).get("raw_value"), ccanon)
                vals_a[ctype] = va
                vals_b[ctype] = vb
                if va is None or vb is None:
                    all_present = False
                    state = "MISSING"
                elif va == vb:
                    state = "MATCH"
                else:
                    any_diff = True
                    state = "MISMATCH"
                comp_status.append({"identifier_type": ctype, "status": state})

            if not all_present or any_diff:
                matched_count = sum(1 for c in comp_status if c["status"] == "MATCH")
                if matched_count > 0 or not all_present:
                    _add(
                        {
                            "reason_code": "COMPOSITE_MISSING_COMPONENT",
                            "rule_id": crule["rule_id"],
                            "identifier_type": crule["identifier_type"],
                            "components": comp_status,
                            "detail": (
                                f"Composite rule '{crule['rule_id']}' did not fire: "
                                f"{matched_count}/{len(comp_status)} components matched."
                            ),
                            "suggestion": (
                                "Consider a probabilistic_rules fallback if fuzzy name/DOB typos "
                                "are common, or populate missing composite fields."
                            ),
                        }
                    )
            else:
                ta = build_composite_token_py(comps, vals_a, hash_token=hash_tok)
                tb = build_composite_token_py(comps, vals_b, hash_token=hash_tok)
                if ta and tb and ta == tb and adapter.table_exists("idr_out.skipped_identifier_groups"):
                    skip_rows = adapter.query(
                        "SELECT group_size, max_allowed FROM idr_out.skipped_identifier_groups "
                        "WHERE UPPER(identifier_type) = ? AND identifier_value_norm = ? LIMIT 1",
                        [str(crule["identifier_type"]).upper(), ta],
                    )
                    if skip_rows:
                        _add(
                            {
                                "reason_code": "SUPERNODE_SKIPPED",
                                "identifier_type": crule["identifier_type"],
                                "group_size": int(skip_rows[0]["group_size"]),
                                "max_allowed": int(skip_rows[0]["max_allowed"]),
                                "detail": f"Composite rule '{crule['rule_id']}' matched but hit max_group_size.",
                                "suggestion": f"Review max_group_size on composite rule '{crule['rule_id']}'.",
                            }
                        )

    # Gate 6: Probabilistic / external scored pair tables
    for pfinding in _check_probabilistic_pairs(adapter, ek_a, ek_b):
        _add(pfinding)

    # Fallback
    if not findings:
        _add(
            {
                "reason_code": "NO_SHARED_IDENTIFIERS",
                "detail": "No exact, composite, or scored probabilistic link candidates exist between these entities.",
                "suggestion": "Add a probabilistic_rules block for fuzzy matching, or add a manual FORCE_LINK override if confirmed same entity.",
            }
        )

    primary = findings[0]["reason_code"]
    return {
        "status": "NOT_MERGED",
        "entity_key_a": ek_a,
        "entity_key_b": ek_b,
        "resolved_id_a": res_a,
        "resolved_id_b": res_b,
        "primary_reason": primary,
        "summary": findings[0]["detail"],
        "bridge_path": [],
        "findings": findings,
        "suggested_actions": suggestions,
        "pii_masked": do_mask,
    }


def handle_why(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """CLI handler for `idr why-not` and `idr why`."""
    adapter = get_adapter_fn(args)
    try:
        result = diagnose_entity_pair(
            adapter,
            args.entity_key_a,
            args.entity_key_b,
            mask_pii=False if getattr(args, "show_pii", False) else None,
        )
    finally:
        if hasattr(adapter, "close"):
            adapter.close()

    if getattr(args, "json", False):
        print(json.dumps(result, indent=2, default=str))
        return 0

    print(f"Status: {result['status']} ({result['primary_reason']})")
    print(f"  A: {result['entity_key_a']} -> {result.get('resolved_id_a') or '(unassigned)'}")
    print(f"  B: {result['entity_key_b']} -> {result.get('resolved_id_b') or '(unassigned)'}")
    print(f"Summary: {result['summary']}")

    if result.get("bridge_path"):
        print("\nBridge path:")
        for i, edge in enumerate(result["bridge_path"], 1):
            print(
                f"  {i}. {edge['left_entity_key']} --[{edge['identifier_type']} "
                f"score={edge['edge_score']}]--> {edge['right_entity_key']} "
                f"(value={edge.get('match_value')})"
            )

    if len(result.get("findings") or []) > 1:
        print("\nAdditional findings:")
        for f in result["findings"][1:]:
            print(f"  - [{f['reason_code']}] {f['detail']}")

    if result.get("suggested_actions"):
        print("\nSuggested actions:")
        for s in result["suggested_actions"]:
            print(f"  * {s}")
    return 0
