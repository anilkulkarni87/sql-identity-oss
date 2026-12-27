"""
Null-safe Composite (`AND`) Match Rules and CDC soft-delete tombstone helpers.

Compiles `COMPOSITE_EXACT` rules (e.g., `FIRST_NAME + LAST_NAME + DOB`) into
collision-free, length-prefixed, SHA-256-hashed (by default) 4-dialect SQL tokens
executed inside the standard O(N) star-graph pipeline.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from .canonicalizers import build_canonicalize_expr, validate_canonicalize_spec
from .config.validators import validate_identifier, validate_integer, validate_sql_expr

_SENTINEL_LOWER_SQL = (
    "('null', 'none', 'n/a', 'undefined', 'nan', 'unknown', 'redacted', '0', 'default', '')"
)


def is_composite_rule(rule: Mapping[str, Any]) -> bool:
    """Return True if `rule` defines a composite multi-column AND matching rule."""
    rtype = str(rule.get("type") or rule.get("rule_type") or "").strip().upper()
    if rtype in ("COMPOSITE_EXACT", "COMPOSITE"):
        return True
    if bool(rule.get("match_all")):
        return True
    comps = rule.get("components")
    if isinstance(comps, list) and len(comps) > 0:
        return True
    return False


def resolve_composite_identifier_type(rule: Mapping[str, Any]) -> str:
    """Return the synthetic identifier_type written to edges/identifiers for a composite rule."""
    explicit = rule.get("identifier_type")
    if explicit is not None and str(explicit).strip():
        return validate_identifier(str(explicit).strip().upper(), "composite rule identifier_type")
    raw_id = rule.get("id") or rule.get("rule_id") or "composite"
    clean = re.sub(r"[^A-Za-z0-9_]", "_", str(raw_id).strip()).strip("_").upper() or "RULE"
    if clean[0].isdigit():
        clean = f"R_{clean}"
    return validate_identifier(f"COMP_{clean}", "composite rule identifier_type")


def normalize_composite_components(
    rule: Mapping[str, Any], dialect: str = "duckdb"
) -> List[Dict[str, str]]:
    """Validate and normalize composite rule components from `components` or `match_keys`."""
    raw_canon = rule.get("canonicalize")
    if isinstance(raw_canon, dict):
        default_canon = raw_canon.get(dialect) or raw_canon.get("default") or "LOWERCASE"
    else:
        default_canon = str(raw_canon).strip() if raw_canon else "LOWERCASE"

    raw_components = rule.get("components")
    parsed: List[Dict[str, str]] = []
    if isinstance(raw_components, list) and raw_components:
        for idx, item in enumerate(raw_components):
            if isinstance(item, str):
                id_type = validate_identifier(item.strip(), f"composite components[{idx}]")
                canon = validate_canonicalize_spec(default_canon, f"composite components[{idx}].canonicalize")
            elif isinstance(item, Mapping):
                raw_t = item.get("identifier_type") or item.get("type") or item.get("key")
                id_type = validate_identifier(
                    str(raw_t or "").strip(), f"composite components[{idx}].identifier_type"
                )
                item_canon = item.get("canonicalize")
                if isinstance(item_canon, dict):
                    item_canon = item_canon.get(dialect) or item_canon.get("default") or default_canon
                canon = validate_canonicalize_spec(
                    str(item_canon).strip() if item_canon else default_canon,
                    f"composite components[{idx}].canonicalize",
                )
            else:
                raise ValueError(f"Invalid composite component at index {idx}: {item!r}")
            parsed.append({"identifier_type": id_type, "canonicalize": canon})
    else:
        raw_keys = rule.get("match_keys") or []
        if isinstance(raw_keys, str):
            raw_keys = [raw_keys]
        for idx, key in enumerate(raw_keys):
            id_type = validate_identifier(str(key or "").strip(), f"composite match_keys[{idx}]")
            canon = validate_canonicalize_spec(default_canon, "composite canonicalize")
            parsed.append({"identifier_type": id_type, "canonicalize": canon})

    distinct = {c["identifier_type"].upper() for c in parsed}
    if len(parsed) < 2 or len(distinct) < 2:
        rid = rule.get("id") or rule.get("rule_id") or "<unnamed>"
        raise ValueError(
            f"Composite rule '{rid}' requires at least 2 distinct component identifier_types."
        )
    return parsed


def serialize_composite_spec(components: Sequence[Mapping[str, str]], hash_token: bool = True) -> str:
    """Serialize composite rule components (and optional hash_token=False override) to JSON."""
    clean = [
        {"identifier_type": str(c["identifier_type"]), "canonicalize": str(c["canonicalize"])}
        for c in components
    ]
    if hash_token:
        return json.dumps(clean)
    return json.dumps({"components": clean, "hash_token": False})


def parse_composite_spec(raw: Optional[str]) -> Tuple[List[Dict[str, str]], bool]:
    """Parse stored composite_components_json into `(components, hash_token)` (defaults hash_token=True)."""
    if not raw or not str(raw).strip():
        return [], True
    data = json.loads(str(raw))
    if isinstance(data, dict):
        comps = data.get("components") or []
        hash_token = bool(data.get("hash_token", True))
    elif isinstance(data, list):
        comps = data
        hash_token = True
    else:
        return [], True
    out: List[Dict[str, str]] = []
    for item in comps:
        if isinstance(item, dict) and item.get("identifier_type"):
            out.append(
                {
                    "identifier_type": str(item["identifier_type"]),
                    "canonicalize": str(item.get("canonicalize") or "LOWERCASE"),
                }
            )
    return out, hash_token


def normalize_delete_expr(src: Mapping[str, Any], dialect: str = "duckdb") -> Optional[str]:
    """Normalize `deleted_column` or `is_deleted_expr`/`delete_expr` into a validated SQL boolean predicate."""
    del_col = src.get("deleted_column")
    del_expr = (
        src.get("is_deleted_expr")
        if src.get("is_deleted_expr") is not None
        else src.get("delete_expr")
    )
    has_col = del_col is not None and str(del_col).strip().lower() not in ("", "none", "null")
    has_expr = del_expr is not None and str(del_expr).strip().lower() not in ("", "none", "null")
    if has_col and has_expr:
        sid = src.get("id") or src.get("table") or "<source>"
        raise ValueError(
            f"Source '{sid}' cannot specify both 'deleted_column' and 'is_deleted_expr'."
        )
    if has_col:
        col = validate_identifier(str(del_col).strip(), "source.deleted_column")
        bool_t = "BOOL" if str(dialect or "").lower() == "bigquery" else "BOOLEAN"
        return f"COALESCE(CAST({col} AS {bool_t}), FALSE) = TRUE"
    if has_expr:
        return validate_sql_expr(str(del_expr).strip(), "source.is_deleted_expr")
    return None


def build_composite_extraction_sql(
    *,
    composite_rules: Sequence[Mapping[str, Any]],
    mappings_by_table: Mapping[str, Mapping[str, Mapping[str, Any]]],
    source_meta: Mapping[str, Tuple[str, str, Optional[str]]],
    dialect: str,
    dialect_cfg: Mapping[str, Any],
    has_exclusions: bool = False,
) -> List[str]:
    """
    Build single-SELECT 4-dialect SQL branches for all active `COMPOSITE_EXACT` rules.

    Each eligible `(rule, table_id)` produces a branch only when `table_id` maps ALL
    required component `identifier_type`s. Every component must be non-null, non-empty,
    non-sentinel, and pass `idr_meta.identifier_exclusion`. Tokens are length-prefixed
    to prevent boundary collisions and SHA-256 hashed by default.
    """
    from .stages.base import BaseStage

    str_type = dialect_cfg["string_type"]
    float_type = dialect_cfg.get("float_type", "DOUBLE")
    env_hash = os.environ.get("IDR_HASH_PII", "").lower() in ("1", "true", "yes")
    branches: List[str] = []

    for rule in composite_rules:
        comp_id_type = validate_identifier(
            str(rule.get("identifier_type") or resolve_composite_identifier_type(rule)),
            "rule.identifier_type",
        )
        max_group_size = validate_integer(
            rule.get("max_group_size") or 10000, "rule.max_group_size"
        )
        raw_cw = rule.get("confidence_weight")
        edge_score = float(raw_cw) if raw_cw is not None else 1.0
        components, hash_token = parse_composite_spec(rule.get("composite_components_json"))
        if len(components) < 2:
            continue

        for table_id in sorted(source_meta.keys()):
            tbl_maps = mappings_by_table.get(table_id) or {}
            if not all(c["identifier_type"].upper() in tbl_maps for c in components):
                continue

            source_rel, key_expr, delete_expr = source_meta[table_id]
            safe_tid = validate_identifier(table_id, "source_table.table_id")
            token_parts: List[str] = []
            where_parts: List[str] = []
            any_hashed = False

            for comp in components:
                ctype_up = comp["identifier_type"].upper()
                cmap = tbl_maps[ctype_up]
                val_expr = validate_sql_expr(
                    str(cmap["identifier_value_expr"]), f"identifier_mapping[{ctype_up}]"
                )
                canon_spec = validate_canonicalize_spec(
                    comp["canonicalize"], f"composite.canonicalize[{ctype_up}]"
                )
                raw_expr = f"TRIM(CAST(({val_expr}) AS {str_type}))"
                norm_expr = build_canonicalize_expr(raw_expr, canon_spec, dialect)

                raw_issuer = cmap.get("issuer_expr")
                if raw_issuer is not None and str(raw_issuer).strip():
                    issuer_sql = validate_sql_expr(
                        str(raw_issuer).strip(), f"identifier_mapping.issuer_expr[{ctype_up}]"
                    )
                    issuer_clean = f"UPPER(TRIM(CAST(({issuer_sql}) AS {str_type})))"
                    comp_val_expr = f"CONCAT({issuer_clean}, '|', {norm_expr})"
                    where_parts.append(
                        f"({issuer_sql}) IS NOT NULL AND LENGTH({issuer_clean}) > 0 "
                        f"AND LOWER({issuer_clean}) NOT IN {_SENTINEL_LOWER_SQL}"
                    )
                else:
                    comp_val_expr = norm_expr

                if bool(cmap.get("is_hashed", False)) or bool(cmap.get("source_is_hashed", False)):
                    any_hashed = True

                where_parts.extend(
                    [
                        f"({val_expr}) IS NOT NULL",
                        f"LENGTH({raw_expr}) > 0",
                        f"LOWER({raw_expr}) NOT IN {_SENTINEL_LOWER_SQL}",
                        f"({norm_expr}) IS NOT NULL",
                        f"LENGTH(TRIM({norm_expr})) > 0",
                    ]
                )
                if has_exclusions:
                    excl_pred = BaseStage._exclusion_match_predicate(
                        f"'{comp['identifier_type']}'", comp_val_expr, dialect=dialect
                    )
                    where_parts.append(f"NOT {excl_pred}")

                token_parts.append(f"CAST(LENGTH({comp_val_expr}) AS {str_type}), ':', {comp_val_expr}")

            sep = ", '|', "
            assembled = f"CONCAT({sep.join(token_parts)})"
            should_hash = hash_token or any_hashed or env_hash
            if should_hash and "sha256" in dialect_cfg:
                final_expr = dialect_cfg["sha256"](assembled)
                is_hashed_lit = dialect_cfg.get("bool_true", "TRUE")
            elif should_hash and "md5" in dialect_cfg:
                final_expr = dialect_cfg["md5"](assembled)
                is_hashed_lit = dialect_cfg.get("bool_true", "TRUE")
            else:
                final_expr = assembled
                is_hashed_lit = dialect_cfg.get("bool_false", "FALSE")

            if delete_expr:
                where_parts.append(f"NOT COALESCE(({delete_expr}), FALSE)")

            branches.append(
                f"""
                SELECT
                    e.entity_key,
                    '{comp_id_type}' AS identifier_type,
                    {final_expr} AS identifier_value_norm,
                    {is_hashed_lit} AS is_hashed,
                    {max_group_size} AS max_group_size,
                    CAST({edge_score} AS {float_type}) AS edge_score
                FROM idr_work.entities_delta e
                JOIN {source_rel} src
                    ON e.table_id = '{safe_tid}'
                   AND e.entity_key = CONCAT('{safe_tid}', ':', CAST(({key_expr}) AS {str_type}))
                WHERE {' AND '.join(where_parts)}
                """.strip()
            )

    return branches


def build_composite_token_py(
    components: Sequence[Mapping[str, str]],
    component_values: Mapping[str, Any],
    *,
    hash_token: bool = True,
) -> Optional[str]:
    """
    Python-side composite token builder mirroring `build_composite_extraction_sql()` 1:1.

    Returns a length-prefixed token (`len:val|len:val...`), SHA-256 hashed (lowercase hex)
    when `hash_token=True` or `IDR_HASH_PII=true`. Returns `None` if any required component
    is missing or empty.
    """
    if len(components) < 2:
        return None

    upper_lookup = {str(k).upper(): v for k, v in component_values.items()}
    token_parts: List[str] = []
    for comp in components:
        ctype = str(comp.get("identifier_type") or "").strip().upper()
        if not ctype:
            return None
        val = upper_lookup.get(ctype)
        if val is None:
            return None
        val_str = str(val)
        if not val_str.strip():
            return None
        token_parts.append(f"{len(val_str)}:{val_str}")

    assembled = "|".join(token_parts)
    env_hash = os.environ.get("IDR_HASH_PII", "").lower() in ("1", "true", "yes")
    if hash_token or env_hash:
        return hashlib.sha256(assembled.encode("utf-8")).hexdigest()
    return assembled
