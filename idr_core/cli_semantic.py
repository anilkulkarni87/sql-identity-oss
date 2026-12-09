"""CLI subparsers and handlers for `idr semantic` and `idr segments`."""

from __future__ import annotations

import contextlib
import json
import sys
from pathlib import Path
from typing import Any, Callable, Dict


def configure_semantic_subparsers(semantic_parser, add_connection_args: Callable) -> None:
    """Register subcommands under `idr semantic`."""
    sem_sub = semantic_parser.add_subparsers(dest="semantic_cmd")

    ins_p = sem_sub.add_parser("inspect", help="Inspect domain-neutral Zero-PII Golden Layer semantic catalog")
    ins_p.add_argument("--lens", default="default", help="Target lens ID (default: default)")
    ins_p.add_argument("--max-values", type=int, default=12, help="Max top categorical values per non-PII attribute")
    ins_p.add_argument("--exclude-pii", default="", help="Comma-separated additional PII/PHI columns to redact")
    ins_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(ins_p, include_dataset=True)

    exp_p = sem_sub.add_parser("export", help="Export semantic specs (manifest, snowflake, databricks, dbt)")
    exp_p.add_argument(
        "--format",
        choices=["manifest", "snowflake", "databricks", "dbt"],
        default="manifest",
        help="Target semantic format",
    )
    exp_p.add_argument("--lens", default="default", help="Target lens ID")
    exp_p.add_argument("--database", default=None, help="Optional database name (Snowflake)")
    exp_p.add_argument("--catalog", default=None, help="Optional Unity Catalog name (Databricks)")
    exp_p.add_argument("--schema", default="idr_out", help="Output schema name (default: idr_out)")
    exp_p.add_argument("--output", "-o", default=None, help="Output file path (or directory for dbt)")
    exp_p.add_argument("--exclude-pii", default="", help="Comma-separated additional PII/PHI columns to redact")
    exp_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(exp_p, include_dataset=True)

    pub_p = sem_sub.add_parser("publish", help="Generate or apply warehouse COMMENT / SET OPTIONS metadata")
    pub_p.add_argument("--lens", default="default", help="Target lens ID")
    pub_p.add_argument("--apply-comments", action="store_true", help="Execute warehouse COMMENT / SET OPTIONS DDL")
    pub_p.add_argument("--exclude-pii", default="", help="Comma-separated additional PII/PHI columns to redact")
    pub_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(pub_p, include_dataset=True)


def configure_segments_subparsers(segments_parser, add_connection_args: Callable) -> None:
    """Register subcommands under `idr segments`."""
    seg_sub = segments_parser.add_subparsers(dest="segments_cmd")

    list_p = seg_sub.add_parser("list", help="List saved governed segments")
    list_p.add_argument("--all", action="store_true", help="Include inactive segments")
    list_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(list_p, include_dataset=True)

    create_p = seg_sub.add_parser("create", help="Save or update a governed segment definition")
    create_p.add_argument("segment_id", help="Snake_case segment identifier")
    create_p.add_argument("--name", default=None, help="Human-readable segment name")
    create_p.add_argument("--description", default="", help="Segment description")
    create_p.add_argument("--entity-kind", default=None, help="Optional target entity_kind (e.g. patient, organization)")
    create_p.add_argument("--lens", default="default", help="Target lens ID (default: default)")
    create_p.add_argument("--filter", dest="filter_sql", default="", help="Read-only SQL boolean WHERE predicate")
    create_p.add_argument("--min-completeness", type=float, default=None, help="Min completeness score [0.0..1.0]")
    create_p.add_argument("--exclude-conflicts", action="store_true", help="Exclude profiles with survivorship conflicts")
    create_p.add_argument("--min-confidence", type=float, default=None, help="Min cluster confidence [0.0..1.0]")
    create_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(create_p, include_dataset=True)

    prev_p = seg_sub.add_parser("preview", help="Dry-run a segment returning strictly Zero-PII counts")
    prev_p.add_argument("segment_id", nargs="?", default=None, help="Optional saved segment ID")
    prev_p.add_argument("--filter", dest="filter_sql", default=None, help="Override SQL boolean WHERE predicate")
    prev_p.add_argument("--entity-kind", default=None, help="Optional entity_kind filter")
    prev_p.add_argument("--lens", default=None, help="Optional lens ID")
    prev_p.add_argument("--min-completeness", type=float, default=None, help="Min completeness score [0.0..1.0]")
    prev_p.add_argument("--exclude-conflicts", action="store_true", default=None, help="Exclude conflict profiles")
    prev_p.add_argument("--min-confidence", type=float, default=None, help="Min cluster confidence [0.0..1.0]")
    prev_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(prev_p, include_dataset=True)

    mat_p = seg_sub.add_parser("materialize", help="Materialize a saved segment to idr_out.segment_<segment_id>")
    mat_p.add_argument("segment_id", help="Saved segment ID to materialize")
    mat_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(mat_p, include_dataset=True)

    del_p = seg_sub.add_parser("delete", help="Delete a saved segment definition")
    del_p.add_argument("segment_id", help="Segment ID to delete")
    del_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(del_p, include_dataset=True)

    sug_p = seg_sub.add_parser("suggest", help="Use Zero-PII AI to propose and dry-run domain segments")
    sug_p.add_argument("--goal", required=True, help="Analytics/operational goal for segment discovery")
    sug_p.add_argument("--lens", default="default", help="Target lens ID")
    sug_p.add_argument("--max-suggestions", type=int, default=5, help="Max segments to propose")
    sug_p.add_argument("--provider", default=None, help="LLM provider (ollama, warehouse, openai, anthropic, gemini)")
    sug_p.add_argument("--model", default=None, help="LLM model name")
    sug_p.add_argument("--base-url", default=None, help="Custom LLM base URL")
    sug_p.add_argument("--api-key", default=None, help="LLM API key")
    sug_p.add_argument("--save", action="store_true", help="Save validated suggestions into idr_meta.segment_definition")
    sug_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    add_connection_args(sug_p, include_dataset=True)


def _extra_pii_list(raw: str) -> list[str]:
    return [c.strip().lower() for c in str(raw or "").split(",") if c.strip()]


def _emit_error(msg: str, is_json: bool) -> int:
    if is_json:
        print(json.dumps({"status": "error", "error": msg}, indent=2))
    else:
        print(f"Error: {msg}", file=sys.stderr)
    return 1


def handle_semantic(args, get_adapter_fn: Callable) -> int:
    """Execute `idr semantic` subcommands."""
    is_json = bool(getattr(args, "json_output", False))
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        return _emit_error(str(exc), is_json)

    try:
        from idr_core.semantic_exporters import (
            apply_warehouse_comments,
            build_warehouse_comment_sql,
            export_databricks_metric_view,
            export_dbt_semantic_files,
            export_semantic_manifest,
            export_snowflake_semantic_view,
        )
        from idr_core.semantic_layer import build_semantic_catalog

        extra_pii = _extra_pii_list(getattr(args, "exclude_pii", ""))
        lens_id = getattr(args, "lens", "default") or "default"
        max_vals = int(getattr(args, "max_values", 12) or 12)

        def _build():
            return build_semantic_catalog(
                adapter,
                lens_id=lens_id,
                max_categorical_values=max_vals,
                extra_pii_columns=extra_pii,
            )

        if is_json:
            with contextlib.redirect_stdout(sys.stderr):
                catalog = _build()
        else:
            catalog = _build()

        cmd = getattr(args, "semantic_cmd", None)
        if cmd == "inspect":
            payload = catalog.model_dump()
            if is_json:
                print(json.dumps(payload, indent=2, default=str))
            else:
                print(f"Golden Semantic Catalog ({catalog.golden_table}, dialect={catalog.dialect})")
                print(f"  Profiles: {catalog.quality.total_profiles} | Entity kinds: {[k.entity_kind for k in catalog.entity_kinds]}")
                print(f"  PII-excluded columns ({len(catalog.pii_excluded_columns)}): {catalog.pii_excluded_columns}")
                for a in catalog.attributes:
                    tag = " [PII-PROTECTED]" if a.is_pii_protected else f" [{a.semantic_role}]"
                    print(f"  - {a.name} ({a.sql_type}){tag}: {a.description}")
            return 0

        if cmd == "export":
            fmt = getattr(args, "format", "manifest")
            out_path = getattr(args, "output", None)
            result: Dict[str, Any] = {"status": "ok", "format": fmt, "lens_id": catalog.lens_id}

            if fmt == "manifest":
                manifest = export_semantic_manifest(catalog)
                text = json.dumps(manifest, indent=2, default=str)
                if out_path:
                    Path(out_path).write_text(text + "\n", encoding="utf-8")
                    result["output"] = str(out_path)
                result["manifest"] = manifest
                print(json.dumps(result if is_json else manifest, indent=2, default=str))
                return 0

            if fmt in ("snowflake", "databricks"):
                if fmt == "snowflake":
                    yaml_text = export_snowflake_semantic_view(
                        catalog,
                        database=getattr(args, "database", None),
                        schema=getattr(args, "schema", "idr_out"),
                    )
                else:
                    yaml_text = export_databricks_metric_view(
                        catalog,
                        catalog_name=getattr(args, "catalog", None),
                        schema=getattr(args, "schema", "idr_out"),
                    )
                if out_path:
                    Path(out_path).write_text(yaml_text, encoding="utf-8")
                    result["output"] = str(out_path)
                result["yaml"] = yaml_text
                if is_json:
                    print(json.dumps(result, indent=2))
                else:
                    print(yaml_text)
                return 0

            if fmt == "dbt":
                files = export_dbt_semantic_files(catalog)
                written: Dict[str, str] = {}
                if out_path:
                    out_dir = Path(out_path)
                    out_dir.mkdir(parents=True, exist_ok=True)
                    for fname, content in files.items():
                        fpath = out_dir / fname
                        fpath.write_text(content, encoding="utf-8")
                        written[fname] = str(fpath)
                result["files"] = files
                if written:
                    result["written"] = written
                if is_json:
                    print(json.dumps(result, indent=2))
                else:
                    for fname, content in files.items():
                        print(f"# --- {fname} ---")
                        print(content)
                return 0

        if cmd == "publish":
            if getattr(args, "apply_comments", False):
                if is_json:
                    with contextlib.redirect_stdout(sys.stderr):
                        pub_res = apply_warehouse_comments(adapter, catalog)
                else:
                    pub_res = apply_warehouse_comments(adapter, catalog)
            else:
                stmts = build_warehouse_comment_sql(catalog, dialect=catalog.dialect)
                pub_res = {
                    "status": "dry_run",
                    "target_table": catalog.golden_table,
                    "statements_total": len(stmts),
                    "statements": stmts,
                }
            if is_json:
                print(json.dumps(pub_res, indent=2, default=str))
            else:
                print(f"Publish mode: {pub_res['status']} ({pub_res['statements_total']} DDL statements)")
                for s in pub_res.get("statements", []):
                    print(f"  {s};")
            return 0

        return _emit_error(f"Unknown semantic subcommand '{cmd}'", is_json)
    except Exception as exc:
        return _emit_error(str(exc), is_json)
    finally:
        adapter.close()


def handle_segments(args, get_adapter_fn: Callable) -> int:
    """Execute `idr segments` subcommands."""
    is_json = bool(getattr(args, "json_output", False))
    try:
        adapter = get_adapter_fn(args)
    except Exception as exc:
        return _emit_error(str(exc), is_json)

    try:
        from idr_core.cli_ai import _build_llm_client_from_args
        from idr_core.segments import (
            create_segment,
            delete_segment,
            list_segments,
            materialize_segment,
            preview_segment,
            suggest_segments_with_ai,
        )

        cmd = getattr(args, "segments_cmd", None)

        if cmd == "list":
            segs = list_segments(adapter, active_only=not getattr(args, "all", False))
            res = {"status": "ok", "count": len(segs), "segments": segs}
            if is_json:
                print(json.dumps(res, indent=2, default=str))
            else:
                print(f"Saved Segments ({len(segs)}):")
                for s in segs:
                    print(f"  - {s['segment_id']} [{s['entity_kind'] or 'all'}]: {s['filter_sql']}")
            return 0

        if cmd == "create":
            res = create_segment(
                adapter,
                segment_id=args.segment_id,
                name=args.name or args.segment_id,
                filter_sql=args.filter_sql,
                description=args.description,
                entity_kind=args.entity_kind,
                lens_id=args.lens,
                min_completeness=args.min_completeness,
                exclude_conflicts=bool(args.exclude_conflicts),
                min_confidence=args.min_confidence,
            )
            if is_json:
                print(json.dumps(res, indent=2, default=str))
            else:
                print(f"Saved segment '{res['segment_id']}' (lens={res['lens_id']}, filter={res['filter_sql']})")
            return 0

        if cmd == "preview":
            res = preview_segment(
                adapter,
                segment_id=getattr(args, "segment_id", None),
                filter_sql=getattr(args, "filter_sql", None),
                entity_kind=getattr(args, "entity_kind", None),
                lens_id=getattr(args, "lens", None),
                min_completeness=getattr(args, "min_completeness", None),
                exclude_conflicts=getattr(args, "exclude_conflicts", None),
                min_confidence=getattr(args, "min_confidence", None),
            )
            if is_json:
                print(json.dumps(res, indent=2, default=str))
            else:
                print(
                    f"Segment Preview ({res['golden_table']}): "
                    f"{res['matched_after_gates']}/{res['total_profiles']} matched "
                    f"(before gates={res['matched_before_gates']})"
                )
            return 0

        if cmd == "materialize":
            res = materialize_segment(adapter, args.segment_id)
            if is_json:
                print(json.dumps(res, indent=2, default=str))
            else:
                print(f"Materialized segment '{res['segment_id']}' -> {res['target_table']} ({res['row_count']} rows)")
            return 0

        if cmd == "delete":
            res = delete_segment(adapter, args.segment_id)
            if is_json:
                print(json.dumps(res, indent=2, default=str))
            else:
                print(f"Segment '{res['segment_id']}': {res['action']}")
            return 0

        if cmd == "suggest":
            client = _build_llm_client_from_args(args, adapter=adapter)
            if is_json:
                with contextlib.redirect_stdout(sys.stderr):
                    res = suggest_segments_with_ai(
                        adapter,
                        goal=args.goal,
                        client=client,
                        lens_id=args.lens,
                        max_suggestions=args.max_suggestions,
                        save_valid=bool(getattr(args, "save", False)),
                    )
                print(json.dumps(res, indent=2, default=str))
            else:
                res = suggest_segments_with_ai(
                    adapter,
                    goal=args.goal,
                    client=client,
                    lens_id=args.lens,
                    max_suggestions=args.max_suggestions,
                    save_valid=bool(getattr(args, "save", False)),
                )
                print(f"Proposed {res['total_proposed']} segments ({res['valid_count']} valid):")
                for s in res["suggestions"]:
                    matched = (s.get("preview") or {}).get("matched_after_gates", "?")
                    print(f"  - [{s['validation_status'].upper()}] {s['segment_id']}: {s['filter_sql']} (matched={matched})")
            return 0

        return _emit_error(f"Unknown segments subcommand '{cmd}'", is_json)
    except Exception as exc:
        return _emit_error(str(exc), is_json)
    finally:
        adapter.close()
