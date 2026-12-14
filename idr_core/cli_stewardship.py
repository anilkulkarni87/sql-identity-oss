"""Stewardship (overrides, exclusions, lenses CRUD), config export, and agent capabilities CLI handlers."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from typing import Any, Callable, Dict, List, Optional

import yaml

from idr_core.adapters.base import get_dialect_config
from idr_core.config import compute_lens_diff, sql_to_config, validate_identifier


def _sql_lit(value: str) -> str:
    return str(value).replace("'", "''")


def _default_get_adapter(args):
    from idr_core import cli as _cli

    return _cli.get_adapter(args)


def _parse_csv_list(raw: Optional[str], upper: bool = False) -> List[str]:
    if not raw:
        return []
    items = [item.strip() for item in str(raw).split(",") if item.strip()]
    return [item.upper() for item in items] if upper else items


def _normalize_rows(rows: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for row in rows or []:
        clean = {}
        for k, v in row.items():
            clean[k] = v if v is None or isinstance(v, (str, int, float, bool, list, dict)) else str(v)
        out.append(clean)
    return out


def register_stewardship_subparsers(
    parsers: Dict[str, Any],
    lenses_subparsers: Any,
    add_connection_args: Callable[..., None],
) -> None:
    """Register subcommands for `overrides`, `exclusions`, `lenses create|delete`, and `capabilities`."""
    # === idr overrides ===
    ov_subs = parsers["overrides"].add_subparsers(dest="overrides_cmd", help="Override commands")
    ov_list = ov_subs.add_parser("list", help="List active manual stewardship overrides")
    ov_list.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ov_list, include_dataset=True)

    ov_add = ov_subs.add_parser("add", help="Add or update a manual stewardship override")
    ov_add.add_argument(
        "--type",
        dest="override_type",
        required=True,
        choices=["FORCE_LINK", "DO_NOT_LINK", "ISOLATE"],
        help="Override type",
    )
    ov_add.add_argument("--entity-a", required=True, help="Primary entity key")
    ov_add.add_argument("--entity-b", default=None, help="Second entity key (required for FORCE_LINK / DO_NOT_LINK)")
    ov_add.add_argument("--reason", default="CLI stewardship override", help="Audit reason")
    ov_add.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ov_add, include_dataset=True)

    ov_rem = ov_subs.add_parser("remove", help="Remove a manual stewardship override")
    ov_rem.add_argument(
        "--type",
        dest="override_type",
        required=True,
        choices=["FORCE_LINK", "DO_NOT_LINK", "ISOLATE"],
        help="Override type",
    )
    ov_rem.add_argument("--entity-a", required=True, help="Primary entity key")
    ov_rem.add_argument("--entity-b", default=None, help="Second entity key (omit for ISOLATE)")
    ov_rem.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ov_rem, include_dataset=True)

    # === idr exclusions ===
    ex_subs = parsers["exclusions"].add_subparsers(dest="exclusions_cmd", help="Exclusion commands")
    ex_list = ex_subs.add_parser("list", help="List identifier exclusions")
    ex_list.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ex_list, include_dataset=True)

    ex_add = ex_subs.add_parser("add", help="Add or update a toxic identifier exclusion")
    ex_add.add_argument("--type", dest="identifier_type", required=True, help="Identifier type (e.g. EMAIL, PHONE)")
    ex_add.add_argument("--pattern", required=True, help="Identifier value or LIKE pattern to exclude")
    ex_add.add_argument(
        "--match-type",
        choices=["EXACT", "LIKE"],
        default="EXACT",
        help="Match strategy (default: EXACT)",
    )
    ex_add.add_argument("--reason", default="CLI stewardship exclusion", help="Exclusion reason")
    ex_add.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ex_add, include_dataset=True)

    ex_rem = ex_subs.add_parser("remove", help="Remove an identifier exclusion")
    ex_rem.add_argument("--type", dest="identifier_type", required=True, help="Identifier type (e.g. EMAIL)")
    ex_rem.add_argument("--pattern", required=True, help="Identifier value pattern to remove")
    ex_rem.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ex_rem, include_dataset=True)

    # === idr lenses extensions ===
    lens_create = lenses_subparsers.add_parser("create", help="Create or update a named identity lens")
    lens_create.add_argument("lens_id", help="Safe SQL identifier for the lens (cannot be 'default')")
    lens_create.add_argument("--include", default=None, help="Comma-separated identifier types to include")
    lens_create.add_argument("--exclude", default=None, help="Comma-separated identifier types to exclude")
    lens_create.add_argument("--sources", default=None, help="Comma-separated source table_ids to include")
    lens_create.add_argument("--max-group-size", type=int, default=None, help="Optional lens-level max group size cap")
    lens_create.add_argument("--min-edge-score", type=float, default=None, help="Optional minimum edge_score threshold in [0.0, 1.0]")
    lens_create.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(lens_create, include_dataset=True)

    lens_delete = lenses_subparsers.add_parser("delete", help="Delete a named identity lens")
    lens_delete.add_argument("lens_id", help="Lens ID to remove")
    lens_delete.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(lens_delete, include_dataset=True)

    # === idr capabilities ===
    cap_p = parsers["capabilities"]
    cap_p.add_argument("--json", action="store_true", dest="json_output", help="Emit structured JSON capabilities manifest")


def handle_config_export(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Export active metadata config from `idr_meta.*` as YAML or JSON."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        cfg = sql_to_config(adapter)
        use_json = bool(getattr(args, "json_output", False))
        rendered = (
            json.dumps(cfg, indent=2, default=str)
            if use_json
            else yaml.safe_dump(cfg, sort_keys=False)
        )
        out_path = getattr(args, "output", None)
        if out_path:
            with open(out_path, "w", encoding="utf-8") as fh:
                fh.write(rendered)
            if use_json:
                print(
                    json.dumps(
                        {
                            "status": "ok",
                            "output": out_path,
                            "sources": len(cfg.get("sources") or []),
                            "rules": len(cfg.get("rules") or []),
                        },
                        indent=2,
                    )
                )
            else:
                print(f"✅ Exported warehouse configuration to {out_path}")
        else:
            print(rendered, end="" if rendered.endswith("\n") else "\n")
        return 0
    except Exception as exc:
        print(f"❌ Failed to export configuration: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def handle_overrides(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr overrides list|add|remove`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        if args.overrides_cmd == "list":
            if not adapter.table_exists("idr_meta.identity_override"):
                rows: List[Dict[str, Any]] = []
            else:
                rows = _normalize_rows(
                    adapter.query(
                        "SELECT * FROM idr_meta.identity_override WHERE is_active = TRUE ORDER BY created_at DESC"
                    )
                )
            if getattr(args, "json_output", False):
                print(json.dumps({"overrides": rows}, indent=2, default=str))
            else:
                print(f"Active Overrides ({len(rows)}):")
                for r in rows:
                    print(
                        f"  - [{r.get('override_type')}] {r.get('entity_key_a')} <-> {r.get('entity_key_b')} "
                        f"({r.get('reason') or ''})"
                    )
            return 0

        if not adapter.table_exists("idr_meta.identity_override"):
            print(
                "Metadata table idr_meta.identity_override not found. Run 'idr init' first.",
                file=sys.stderr,
            )
            return 1

        otype = str(args.override_type).strip().upper()
        ek_a = str(args.entity_a).strip()
        if not ek_a:
            print("--entity-a must not be empty.", file=sys.stderr)
            return 1

        if otype == "ISOLATE":
            ek_b = "__ISOLATE__"
        else:
            raw_b = (getattr(args, "entity_b", None) or "").strip()
            if not raw_b or raw_b == "__ISOLATE__":
                print(f"--entity-b is required for {otype} overrides.", file=sys.stderr)
                return 1
            ek_b = raw_b

        ek_a_lit = _sql_lit(ek_a)
        ek_b_lit = _sql_lit(ek_b)

        if args.overrides_cmd == "remove":
            adapter.execute(
                f"""
                DELETE FROM idr_meta.identity_override
                WHERE UPPER(override_type) = '{otype}'
                  AND entity_key_a = '{ek_a_lit}'
                  AND entity_key_b = '{ek_b_lit}'
                """
            )
            res = {
                "status": "ok",
                "action": "removed",
                "override_type": otype,
                "entity_key_a": ek_a,
                "entity_key_b": ek_b,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Removed {otype} override: {ek_a} <-> {ek_b}")
            return 0

        if args.overrides_cmd == "add":
            rsn_lit = _sql_lit(getattr(args, "reason", None) or "CLI stewardship override")
            current_ts = get_dialect_config(adapter.dialect)["current_timestamp"]
            override_id = f"ov_{hashlib.md5(f'{otype}:{ek_a}:{ek_b}'.encode()).hexdigest()[:12]}"
            adapter.execute(
                f"""
                DELETE FROM idr_meta.identity_override
                WHERE UPPER(override_type) = '{otype}'
                  AND entity_key_a = '{ek_a_lit}'
                  AND entity_key_b = '{ek_b_lit}'
                """
            )
            adapter.execute(
                f"""
                INSERT INTO idr_meta.identity_override
                (override_id, override_type, entity_key_a, entity_key_b, reason, created_by, is_active, created_at)
                VALUES ('{override_id}', '{otype}', '{ek_a_lit}', '{ek_b_lit}', '{rsn_lit}', 'cli', TRUE, {current_ts})
                """
            )
            res = {
                "status": "ok",
                "action": "added",
                "override_id": override_id,
                "override_type": otype,
                "entity_key_a": ek_a,
                "entity_key_b": ek_b,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Added {otype} override ({override_id}): {ek_a} <-> {ek_b}")
            return 0
        return 0
    except Exception as exc:
        print(f"Override operation failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def handle_exclusions(args, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Handle `idr exclusions list|add|remove`."""
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        print(f"Error creating adapter: {exc}", file=sys.stderr)
        return 1

    try:
        if args.exclusions_cmd == "list":
            if not adapter.table_exists("idr_meta.identifier_exclusion"):
                rows: List[Dict[str, Any]] = []
            else:
                rows = _normalize_rows(adapter.query("SELECT * FROM idr_meta.identifier_exclusion"))
            if getattr(args, "json_output", False):
                print(json.dumps({"exclusions": rows}, indent=2, default=str))
            else:
                print(f"Identifier Exclusions ({len(rows)}):")
                for r in rows:
                    print(
                        f"  - [{r.get('identifier_type')} | {r.get('match_type')}] "
                        f"{r.get('identifier_value_pattern')} ({r.get('reason') or ''})"
                    )
            return 0

        if not adapter.table_exists("idr_meta.identifier_exclusion"):
            print(
                "Metadata table idr_meta.identifier_exclusion not found. Run 'idr init' first.",
                file=sys.stderr,
            )
            return 1

        id_type = str(args.identifier_type).strip().upper()
        pattern = str(args.pattern).strip()
        if not id_type or not pattern:
            print("--type and --pattern must not be empty.", file=sys.stderr)
            return 1

        id_type_lit = _sql_lit(id_type)
        pattern_lit = _sql_lit(pattern)

        adapter.execute(
            f"""
            DELETE FROM idr_meta.identifier_exclusion
            WHERE UPPER(identifier_type) = '{id_type_lit}'
              AND LOWER(identifier_value_pattern) = LOWER('{pattern_lit}')
            """
        )

        if args.exclusions_cmd == "remove":
            res = {
                "status": "ok",
                "action": "removed",
                "identifier_type": id_type,
                "identifier_value_pattern": pattern,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Removed exclusion: {id_type} -> {pattern}")
            return 0

        if args.exclusions_cmd == "add":
            mtype = str(getattr(args, "match_type", "EXACT") or "EXACT").strip().upper()
            rsn_lit = _sql_lit(getattr(args, "reason", None) or "CLI stewardship exclusion")
            adapter.execute(
                f"""
                INSERT INTO idr_meta.identifier_exclusion
                (identifier_type, identifier_value_pattern, match_type, reason)
                VALUES ('{id_type_lit}', '{pattern_lit}', '{mtype}', '{rsn_lit}')
                """
            )
            res = {
                "status": "ok",
                "action": "added",
                "identifier_type": id_type,
                "identifier_value_pattern": pattern,
                "match_type": mtype,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Added {mtype} exclusion: {id_type} -> {pattern}")
            return 0
        return 0
    except Exception as exc:
        print(f"Exclusion operation failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


def handle_lenses(args, get_adapter_fn: Optional[Callable[[Any], Any]] = None) -> int:
    """Handle `idr lenses list|diff|create|delete` commands."""
    adapter_fn = get_adapter_fn or _default_get_adapter
    try:
        adapter = adapter_fn(args)
    except Exception as e:
        print(f"Error creating adapter: {e}", file=sys.stderr)
        return 1

    try:
        if args.lenses_cmd == "list":
            cfg = sql_to_config(adapter)
            lenses = cfg.get("lenses") or []
            if getattr(args, "json_output", False):
                print(json.dumps({"lenses": lenses}, indent=2, default=str))
                return 0
            if not lenses:
                print("No active lenses configured in idr_meta.lens_definition.")
                return 0
            print(f"Configured Identity Lenses ({len(lenses)}):")
            for ldef in lenses:
                inc = ", ".join(ldef.get("include_types") or ["*"])
                exc = ", ".join(ldef.get("exclude_types") or []) or "none"
                src = ", ".join(ldef.get("source_filter") or ["*"])
                print(f"  - {ldef['id']}: include=[{inc}] exclude=[{exc}] sources=[{src}]")
            return 0

        if args.lenses_cmd == "diff":
            diff = compute_lens_diff(
                adapter, args.lens_a, args.lens_b, limit=getattr(args, "limit", 25)
            )
            if getattr(args, "json_output", False):
                print(json.dumps(diff, indent=2, default=str))
                return 0
            print(f"\n{'=' * 60}")
            print(f"  Lens Boundary Diff: {diff['lens_a']} vs {diff['lens_b']}")
            print(f"{'=' * 60}")
            print(f"  {diff['lens_a']} clusters:   {diff['lens_a_clusters']:,}")
            print(f"  {diff['lens_b']} clusters:   {diff['lens_b_clusters']:,}")
            print(f"  Entities compared:   {diff['entities_compared']:,}")
            print(f"  Merged in {diff['lens_b']} only: {len(diff['merged_in_b_only'])} cluster(s)")
            for row in diff["merged_in_b_only"][:10]:
                print(
                    f"    - {row['resolved_b']}: combines {row['distinct_a_clusters']} "
                    f"{diff['lens_a']} clusters ({row['entity_count']} entities)"
                )
            print(f"  Merged in {diff['lens_a']} only: {len(diff['merged_in_a_only'])} cluster(s)")
            for row in diff["merged_in_a_only"][:10]:
                print(
                    f"    - {row['resolved_a']}: combines {row['distinct_b_clusters']} "
                    f"{diff['lens_b']} clusters ({row['entity_count']} entities)"
                )
            print(f"{'=' * 60}\n")
            return 0

        if not adapter.table_exists("idr_meta.lens_definition"):
            print(
                "Metadata table idr_meta.lens_definition not found. Run 'idr init' first.",
                file=sys.stderr,
            )
            return 1

        safe_lens = validate_identifier(args.lens_id, "lens_id")
        if safe_lens.lower() == "default":
            print("Lens ID 'default' is reserved for the primary identity graph.", file=sys.stderr)
            return 1
        lid_lit = _sql_lit(safe_lens)

        if args.lenses_cmd == "delete":
            adapter.execute(f"DELETE FROM idr_meta.lens_definition WHERE lens_id = '{lid_lit}'")
            res = {"status": "ok", "action": "deleted", "lens_id": safe_lens}
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Deleted lens '{safe_lens}'")
            return 0

        if args.lenses_cmd == "create":
            include_types = _parse_csv_list(getattr(args, "include", None), upper=True)
            exclude_types = _parse_csv_list(getattr(args, "exclude", None), upper=True)
            source_filter = _parse_csv_list(getattr(args, "sources", None), upper=False)
            max_group_size = getattr(args, "max_group_size", None)
            max_gs_sql = str(int(max_group_size)) if max_group_size is not None else "NULL"
            min_edge_score = getattr(args, "min_edge_score", None)
            if min_edge_score is not None and not (0.0 <= float(min_edge_score) <= 1.0):
                raise ValueError("--min-edge-score must be between 0.0 and 1.0")
            min_es_sql = str(float(min_edge_score)) if min_edge_score is not None else "NULL"
            current_ts = get_dialect_config(adapter.dialect)["current_timestamp"]

            inc_lit = _sql_lit(json.dumps(include_types))
            exc_lit = _sql_lit(json.dumps(exclude_types))
            src_lit = _sql_lit(json.dumps(source_filter))

            adapter.execute(f"DELETE FROM idr_meta.lens_definition WHERE lens_id = '{lid_lit}'")
            adapter.execute(
                f"""
                INSERT INTO idr_meta.lens_definition
                (lens_id, include_types_json, exclude_types_json, source_filter_json, max_group_size, min_edge_score, is_active, updated_at)
                VALUES ('{lid_lit}', '{inc_lit}', '{exc_lit}', '{src_lit}', {max_gs_sql}, {min_es_sql}, TRUE, {current_ts})
                """
            )
            res = {
                "status": "ok",
                "action": "created",
                "lens_id": safe_lens,
                "include_types": include_types,
                "exclude_types": exclude_types,
                "source_filter": source_filter,
                "max_group_size": max_group_size,
                "min_edge_score": min_edge_score,
            }
            if getattr(args, "json_output", False):
                print(json.dumps(res, indent=2))
            else:
                print(f"✅ Saved lens '{safe_lens}' (include={include_types}, exclude={exclude_types})")
            return 0
        return 0
    except ValueError as exc:
        print(f"Invalid lens argument: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"Lens command failed: {exc}", file=sys.stderr)
        return 1
    finally:
        adapter.close()


_CONNECTION_DESTS = {
    "platform",
    "db",
    "project",
    "location",
    "dataset",
    "meta_dataset",
    "work_dataset",
    "connection",
}


def _introspect_parser(
    parser_obj: argparse.ArgumentParser,
    strip_connection_flags: bool = False,
    command_help: str = "",
) -> Dict[str, Any]:
    """Recursively extract CLI flags and subcommands from an argparse ArgumentParser."""
    options = []
    subcommands: Dict[str, Any] = {}
    positionals = []
    uses_connection_options = False
    for action in parser_obj._actions:
        if isinstance(action, argparse._HelpAction):
            continue
        if isinstance(action, argparse._SubParsersAction):
            help_map = {
                ca.dest: (ca.help or "") for ca in getattr(action, "_choices_actions", [])
            }
            for name, sub_p in action.choices.items():
                subcommands[name] = _introspect_parser(
                    sub_p,
                    strip_connection_flags=strip_connection_flags,
                    command_help=help_map.get(name, ""),
                )
            continue
        if strip_connection_flags and action.dest in _CONNECTION_DESTS:
            uses_connection_options = True
            continue
        entry: Dict[str, Any] = {
            "dest": action.dest,
            "help": action.help or "",
        }
        if getattr(action, "required", False):
            entry["required"] = True
        if action.choices is not None:
            entry["choices"] = list(action.choices)
        if action.default is not argparse.SUPPRESS and action.default is not None:
            entry["default"] = action.default
        if action.option_strings:
            entry["flags"] = list(action.option_strings)
            options.append(entry)
        else:
            positionals.append(entry)
    out: Dict[str, Any] = {"description": command_help or parser_obj.description or ""}
    if uses_connection_options:
        out["uses_connection_options"] = True
    if positionals:
        out["arguments"] = positionals
    if options:
        out["options"] = options
    if subcommands:
        out["subcommands"] = subcommands
    return out


_CONFIG_SCHEMA_REFERENCE: Dict[str, Any] = {
    "sources": {
        "description": "List of source tables mapped to entities and identifiers.",
        "fields": {
            "id": "Short unique SQL identifier (e.g. crm, ecom, orders)",
            "table": "Warehouse table FQN (e.g. main.raw_crm or RAW.CUSTOMERS)",
            "entity_type": "PRIMARY | EVENT (events link clusters without acting as primary profiles)",
            "entity_kind": "Optional domain isolation label (default: person)",
            "entity_key": "Unique row identifier SQL expression",
            "watermark_column": "Timestamp/monotonic column for INCR mode",
            "identifiers": "[{type: EMAIL|PHONE|..., expr: <sql_expr>, issuer: <optional_scope>}]",
            "attributes": "[{name: <golden_attr_name>, expr: <sql_expr>}]",
        },
    },
    "rules": {
        "description": "Deterministic exact matching rules.",
        "fields": {
            "id": "Unique rule ID (e.g. r_email)",
            "type": "EXACT",
            "match_keys": "List of uppercase identifier types (e.g. ['EMAIL'])",
            "canonicalize": "EMAIL_STANDARD | PHONE_DIGITS | LOWERCASE | UPPERCASE | NONE",
            "max_group_size": "Integer supernode cap (default: 10000)",
            "priority": "Integer evaluation order (1 = highest)",
        },
    },
    "external_edges": {
        "description": "Optional external scored pair tables (Splink, Zingg, ML, embeddings) ingested with full override/entity_kind governance.",
        "fields": {
            "id": "Unique external edge source ID",
            "table": "Scored pair table FQN",
            "edge_type": "Edge identifier_type label (e.g. EXT_SPLINK)",
            "left_entity_key": "SQL expression for left entity key",
            "right_entity_key": "SQL expression for right entity key",
            "left_source": "Optional source ID column or literal when keys are not already prefixed",
            "right_source": "Optional source ID column or literal",
            "score_expr": "Optional SQL expression yielding score in [0.0, 1.0]",
            "min_score": "Float acceptance cutoff in [0.0, 1.0] (default: 0.85)",
            "max_degree": "Maximum external degree per entity hub cap (default: 25)",
        },
    },
    "survivorship": {
        "description": "Golden profile survivorship strategies per attribute.",
        "fields": {
            "attribute": "Target golden attribute name matching sources[].attributes[].name",
            "strategy": "RECENCY | FREQUENCY | PRIORITY | COALESCE",
            "recency_field": "Timestamp column/attribute when strategy is RECENCY",
            "source_priority": "Ordered list of source IDs when strategy is PRIORITY",
        },
    },
    "golden_profile_options": {
        "emit_provenance": "bool (default false) -> materialize idr_out.golden_profile_provenance",
        "emit_quality": "bool (default false) -> materialize idr_out.golden_profile_quality",
        "lenses": "list[str] (default []) -> materialize idr_out.golden_profiles_<lens> for listed lens IDs",
    },
    "activation_delta": {
        "enabled": "bool (default false) -> emit idr_out.identity_activation_delta",
        "seed_initial_full": "bool (default false) -> emit NEW rows on initial FULL run",
        "include_lenses": "bool (default false)",
        "retention_days": "int (default 30)",
    },
    "lenses": "[{id, include_types, exclude_types, source_filter, max_group_size, min_edge_score}]",
}


def _build_config_schema_reference() -> Dict[str, Any]:
    from idr_core.survivorship import list_survivorship_strategies

    strategies_str = " | ".join(list_survivorship_strategies())
    schema = {k: (dict(v) if isinstance(v, dict) else v) for k, v in _CONFIG_SCHEMA_REFERENCE.items()}
    schema["survivorship"] = {
        "description": "Golden profile survivorship strategies per attribute.",
        "fields": {
            "attribute": "Target golden attribute name matching sources[].attributes[].name",
            "strategy": strategies_str,
            "recency_field": "Timestamp column/attribute when strategy is RECENCY",
            "source_priority": "Ordered list of source IDs when strategy is PRIORITY",
        },
    }
    return schema


def handle_capabilities(args, parser: argparse.ArgumentParser) -> int:
    """Emit structured CLI capability manifest for autonomous agents and operators."""
    from idr_core import __version__

    tree = _introspect_parser(parser, strip_connection_flags=True)
    payload = {
        "version": __version__,
        "shared_connection_options": [
            {"flags": ["--platform", "-p"], "choices": ["duckdb", "bigquery", "snowflake", "databricks"]},
            {"flags": ["--db"], "help": "DuckDB database path"},
            {"flags": ["--project"], "help": "GCP project ID (BigQuery)"},
            {"flags": ["--location"], "default": "US", "help": "BigQuery location"},
            {"flags": ["--dataset"], "default": "idr_out", "help": "Output schema/dataset"},
            {"flags": ["--meta-dataset"], "default": "idr_meta", "help": "Metadata schema/dataset"},
            {"flags": ["--work-dataset"], "default": "idr_work", "help": "Work schema/dataset"},
            {"flags": ["--connection"], "help": "Optional named local connection/profile"},
        ],
        "config_schema": _build_config_schema_reference(),
        "commands": tree.get("subcommands", {}),
        "agent_workflows": [
            {
                "name": "bootstrap_and_run",
                "steps": [
                    "idr init --json -p <platform> ...",
                    "idr discover tables --json -p <platform> ...",
                    "idr discover columns <table> --json -p <platform> ...",
                    "idr config validate -f idr_config.yaml --json",
                    "idr run --config idr_config.yaml --dry-run --json -p <platform> ...",
                    "idr config apply --file idr_config.yaml --json -p <platform> ...",
                    "idr run --mode FULL --emit-profile-provenance --emit-profile-quality --json -p <platform> ...",
                ],
            },
            {
                "name": "inspect_and_steward",
                "steps": [
                    "idr runs list --json -p <platform> ...",
                    "idr clusters list --min-size 2 --json -p <platform> ...",
                    "idr clusters get <resolved_id> --json -p <platform> ...",
                    "idr profiles get <resolved_id> --json -p <platform> ...",
                    "idr profiles quality --conflicts-only --json -p <platform> ...",
                    "idr overrides add --type DO_NOT_LINK --entity-a <k1> --entity-b <k2> --json -p <platform> ...",
                    "idr exclusions add --type EMAIL --pattern <val> --json -p <platform> ...",
                    "idr lenses create <lens_id> --include EMAIL,PHONE --json -p <platform> ...",
                ],
            },
            {
                "name": "publish_semantic_and_segments",
                "steps": [
                    "idr semantic inspect --json -p <platform> ...",
                    "idr semantic export --format snowflake --output golden_semantic_view.yaml -p <platform> ...",
                    "idr semantic publish --apply-comments --json -p <platform> ...",
                    "idr segments suggest --goal '<domain_goal>' --json -p <platform> ...",
                    "idr segments create <segment_id> --filter \"<sql_predicate>\" --min-completeness 0.7 --exclude-conflicts --json -p <platform> ...",
                    "idr segments preview <segment_id> --json -p <platform> ...",
                    "idr segments materialize <segment_id> --json -p <platform> ...",
                ],
            },
        ],
    }
    if getattr(args, "json_output", False):
        print(json.dumps(payload, separators=(",", ":"), default=str))
    else:
        print(f"IDR CLI Capabilities (v{__version__})")
        print("=" * 60)
        for cmd_name, meta in payload["commands"].items():
            subs = list((meta.get("subcommands") or {}).keys())
            sub_str = f" [{', '.join(subs)}]" if subs else ""
            print(f"  - idr {cmd_name}{sub_str}")
        print("\nRun `idr capabilities --json` for full option schemas, YAML config_schema, and agent workflows.")
    return 0
