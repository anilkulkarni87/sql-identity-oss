"""Deterministic CLI (`idr-context`) for KB management, policy checks, analytics, and MCP."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, List, Optional

from .kb import KnowledgeStore
from .metrics import query_golden_metrics
from .policy import (
    PolicyEnforcer,
    PolicyViolationError,
    bootstrap_policy_from_warehouse,
    load_policy,
    render_bootstrapped_policy_yaml,
    render_starter_policy,
    verify_policy,
)


def _add_connection_args(sub_p: argparse.ArgumentParser) -> None:
    sub_p.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        default=None,
        help="Target warehouse platform (auto-detected if omitted)",
    )
    sub_p.add_argument("--db", default=None, help="DuckDB database path")
    sub_p.add_argument("--project", default=None, help="GCP project ID (BigQuery)")
    sub_p.add_argument("--location", default="US", help="BigQuery location")
    sub_p.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
    sub_p.add_argument("--meta-dataset", default="idr_meta", help="BigQuery metadata dataset")
    sub_p.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")
    sub_p.add_argument(
        "--connection",
        default=None,
        help="Optional named local connection/profile",
    )


def _emit_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, default=str))


def _get_adapter(args: Any) -> Any:
    from idr_core.cli import get_adapter

    return get_adapter(args)


def _handle_kb(args: argparse.Namespace) -> int:
    if args.kb_cmd == "ingest":
        store = KnowledgeStore(args.docs_dir, index_path=args.index_path)
        res = store.ingest(max_chars=args.max_chars, overlap=args.overlap)
        if args.json_output:
            _emit_json(res)
        else:
            print(
                f"Indexed {res['indexed_docs']} doc(s), skipped {res['skipped_unchanged']}, "
                f"removed {res['removed_docs']} ({res['total_chunks']} total chunks)."
            )
            for warn in res["warnings"]:
                print(f"! {warn}", file=sys.stderr)
        return 0

    if args.kb_cmd == "search":
        store = KnowledgeStore(args.docs_dir, index_path=args.index_path)
        store.ensure_ingested()
        hits = store.search(args.query, limit=args.limit, path_prefix=args.path_prefix)
        payload = {"query": args.query, "hit_count": len(hits), "hits": hits}
        if args.json_output:
            _emit_json(payload)
        else:
            print(f"Found {len(hits)} hit(s) for {args.query!r}:")
            for h in hits:
                print(f"  - [{h['score']}] {h['rel_path']} ({h['heading']})")
                print(f"    {h['content'][:160].replace(chr(10), ' ')}")
        return 0

    if args.kb_cmd == "list":
        store = KnowledgeStore(args.docs_dir, index_path=args.index_path)
        store.ensure_ingested()
        docs = store.list_documents()
        payload = {"root_dir": str(store.root_dir), "documents": docs}
        if args.json_output:
            _emit_json(payload)
        else:
            print(f"Knowledge Base ({len(docs)} document(s)) in {store.root_dir}:")
            for d in docs:
                print(f"  - {d['rel_path']} ({d['chunk_count']} chunks, {d['char_count']} chars)")
        return 0

    return 1


def _handle_policy(args: argparse.Namespace) -> int:
    if args.policy_cmd == "init":
        out = Path(args.output_path)
        if out.exists() and not args.force:
            print(f"File already exists: {out} (pass --force to overwrite)", file=sys.stderr)
            return 1
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(render_starter_policy(args.domain), encoding="utf-8")
        if args.json_output:
            _emit_json({"status": "ok", "path": str(out), "domain": args.domain})
        else:
            print(f"Wrote starter policy ({args.domain}) to {out}")
        return 0

    if args.policy_cmd == "bootstrap":
        out = Path(args.output_path)
        if out.exists() and not args.force:
            print(f"File already exists: {out} (pass --force to overwrite)", file=sys.stderr)
            return 1
        adapter = _get_adapter(args)
        try:
            bootstrapped = bootstrap_policy_from_warehouse(
                adapter,
                pack_id=args.pack_id,
                domain=args.domain,
                entity_kind=args.entity_kind,
                lens_id=args.lens,
                min_k_anonymity=args.min_k,
            )
            yaml_text = render_bootstrapped_policy_yaml(bootstrapped)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(yaml_text, encoding="utf-8")
            report = verify_policy(adapter, bootstrapped["policy"])
        finally:
            adapter.close()
        payload = {
            "status": "ok" if report["valid"] else "invalid",
            "path": str(out),
            "golden_table": bootstrapped["golden_table"],
            "entity_kinds": bootstrapped["entity_kinds"],
            "allowed_columns": bootstrapped["allowed_columns"],
            "pii_protected_columns": bootstrapped["pii_protected_columns"],
            "boolean_columns": bootstrapped["boolean_columns"],
            "measure_columns": bootstrapped["measure_columns"],
            "validation": report,
        }
        if args.json_output:
            _emit_json(payload)
        else:
            print(
                f"Bootstrapped policy '{bootstrapped['policy'].pack_id}' -> {out} "
                f"(valid={report['valid']}, {len(bootstrapped['allowed_columns'])} allowed col(s), "
                f"{len(bootstrapped['pii_protected_columns'])} PII-shielded)"
            )
        return 0 if report["valid"] else 1

    if args.policy_cmd == "verify":
        policy = load_policy(args.policy)
        adapter = _get_adapter(args)
        try:
            report = verify_policy(adapter, policy)
        finally:
            adapter.close()
        if args.json_output:
            _emit_json(report)
        else:
            status = "VALID" if report["valid"] else "INVALID"
            print(f"Policy '{policy.pack_id}' [{status}] against {report['golden_table']}")
            for err in report["errors"]:
                print(f"  ERROR: {err}", file=sys.stderr)
            for warn in report["warnings"]:
                print(f"  WARN:  {warn}")
        return 0 if report["valid"] else 1

    return 1


def _handle_metrics(args: argparse.Namespace) -> int:
    if args.metrics_cmd != "query":
        return 1
    policy = load_policy(args.policy) if args.policy else None
    enforcer = PolicyEnforcer(policy)
    dims = [d.strip() for d in (args.dims or "").split(",") if d.strip()]
    metrics = [m.strip() for m in (args.metrics or "entity_count").split(",") if m.strip()]

    adapter = _get_adapter(args)
    try:
        res = query_golden_metrics(
            adapter,
            enforcer=enforcer,
            dimensions=dims,
            metrics=metrics,
            filter_sql=args.filter_sql,
            entity_kind=args.entity_kind,
            lens_id=args.lens,
            min_completeness=args.min_completeness,
            exclude_conflicts=args.exclude_conflicts,
            min_confidence=args.min_confidence,
            order_by=args.order_by,
            descending=not args.asc,
            limit=args.limit,
        )
    finally:
        adapter.close()

    if args.json_output:
        _emit_json(res)
    else:
        print(
            f"Query OK ({res['row_count']} row(s), total={res['total_matching_entities']}, "
            f"k>={res['k_anonymity_floor']}, suppressed_buckets={res['suppressed_buckets']})"
        )
        for row in res["rows"]:
            print("  ", json.dumps(row))
    return 0


def _build_authenticated_http_mcp_app(mcp: Any, host: str) -> Any:
    """Wrap Streamable HTTP MCP app with auth and enforce startup bind checks."""
    from idr_api.mcp_auth import MCPAuthMiddleware, validate_startup_security

    validate_startup_security(host)
    if not hasattr(mcp, "streamable_http_app"):
        raise RuntimeError(
            "FastMCP 'streamable_http_app' is unavailable. Install 'sql-identity-resolution[context]'."
        )
    return MCPAuthMiddleware(mcp.streamable_http_app())


def _handle_mcp(args: argparse.Namespace) -> int:
    from idr_core.connection_manager import ConnectionManager
    from idr_mcp import server as base_mcp

    from .mcp_server import build_context_mcp_server

    adapter = None
    if getattr(args, "platform", None) or getattr(args, "db", None) or getattr(args, "project", None):
        adapter = _get_adapter(args)
        ConnectionManager.instance().set_adapter(adapter, {"platform": adapter.dialect})
    else:
        base_mcp.connect_from_env()

    mcp, _ = build_context_mcp_server(
        context_dir=args.context,
        policy_path=args.policy,
    )
    try:
        if args.transport in ("streamable-http", "http"):
            import uvicorn

            asgi_app = _build_authenticated_http_mcp_app(mcp, args.host)
            uvicorn.run(asgi_app, host=args.host, port=args.port)
        else:
            mcp.run()
    finally:
        if adapter is not None:
            try:
                adapter.close()
            except Exception:
                pass
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="idr-context",
        description="Domain context knowledge base, deterministic policy guardrails, and MCP wrapper for sql-identity-oss.",
    )
    sub = parser.add_subparsers(dest="command")

    # idr-context kb
    kb_p = sub.add_parser("kb", help="Manage and search the unconstrained team Knowledge Base")
    kb_sub = kb_p.add_subparsers(dest="kb_cmd")

    kb_ing = kb_sub.add_parser("ingest", help="Index markdown/txt/yaml/json/pdf docs into SQLite FTS5")
    kb_ing.add_argument("docs_dir", help="Knowledge base directory path")
    kb_ing.add_argument("--index-path", default=None, help="Optional custom SQLite index file path")
    kb_ing.add_argument("--max-chars", type=int, default=1200, help="Max characters per chunk")
    kb_ing.add_argument("--overlap", type=int, default=150, help="Overlap characters between chunks")
    kb_ing.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    kb_src = kb_sub.add_parser("search", help="Search the indexed Knowledge Base")
    kb_src.add_argument("docs_dir", help="Knowledge base directory path")
    kb_src.add_argument("query", help="Search query text")
    kb_src.add_argument("--index-path", default=None, help="Optional custom SQLite index file path")
    kb_src.add_argument("--limit", type=int, default=6, help="Max hits to return")
    kb_src.add_argument("--path-prefix", default=None, help="Filter hits by relative path prefix")
    kb_src.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    kb_lst = kb_sub.add_parser("list", help="List indexed documents")
    kb_lst.add_argument("docs_dir", help="Knowledge base directory path")
    kb_lst.add_argument("--index-path", default=None, help="Optional custom SQLite index file path")
    kb_lst.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    # idr-context policy
    pol_p = sub.add_parser("policy", help="Author and verify optional deterministic ContextPolicy files")
    pol_sub = pol_p.add_subparsers(dest="policy_cmd")

    pol_init = pol_sub.add_parser("init", help="Write a starter policy.yaml template")
    pol_init.add_argument("output_path", help="Destination YAML file path")
    pol_init.add_argument(
        "--domain",
        choices=["general", "marketing", "healthcare", "fintech"],
        default="general",
        help="Starter domain template",
    )
    pol_init.add_argument("--force", action="store_true", help="Overwrite existing file")
    pol_init.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    pol_boot = pol_sub.add_parser(
        "bootstrap",
        help="Generate a verified policy.yaml directly from live warehouse SemanticCatalog ($0, no LLM)",
    )
    pol_boot.add_argument("output_path", help="Destination YAML file path")
    pol_boot.add_argument("--pack-id", default="default", help="Policy pack identifier")
    pol_boot.add_argument("--domain", default="general", help="Domain label (e.g. marketing, healthcare, fintech)")
    pol_boot.add_argument("--entity-kind", default=None, help="Optional entity_kind pin")
    pol_boot.add_argument("--lens", default="default", help="Target lens_id (default: default)")
    pol_boot.add_argument("--min-k", type=int, default=5, help="Minimum k-anonymity cell size (default: 5)")
    pol_boot.add_argument("--force", action="store_true", help="Overwrite existing file")
    pol_boot.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(pol_boot)

    pol_ver = pol_sub.add_parser("verify", help="Verify policy.yaml against live SemanticCatalog")
    pol_ver.add_argument("--policy", required=True, help="Path to policy.yaml")
    pol_ver.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(pol_ver)

    # idr-context metrics
    met_p = sub.add_parser("metrics", help="Run governed Zero-PII cohort analytics")
    met_sub = met_p.add_subparsers(dest="metrics_cmd")

    met_q = met_sub.add_parser("query", help="Execute a structured k-anonymized query on Golden Layer v2")
    met_q.add_argument("--dims", default="", help="Comma-separated dimensions (e.g. risk_tier,_entity_kind)")
    met_q.add_argument("--metrics", default="entity_count", help="Comma-separated metrics")
    met_q.add_argument("--filter", dest="filter_sql", default=None, help="Read-only SQL boolean predicate")
    met_q.add_argument("--entity-kind", default=None, help="Target entity_kind")
    met_q.add_argument("--lens", default=None, help="Target lens_id")
    met_q.add_argument("--min-completeness", type=float, default=None, help="Minimum completeness [0..1]")
    met_q.add_argument("--exclude-conflicts", action="store_true", help="Exclude conflicted profiles")
    met_q.add_argument("--min-confidence", type=float, default=None, help="Minimum confidence [0..1]")
    met_q.add_argument("--order-by", default=None, help="Sort alias")
    met_q.add_argument("--asc", action="store_true", help="Sort ascending (default DESC)")
    met_q.add_argument("--limit", type=int, default=50, help="Max grouped buckets (1..200)")
    met_q.add_argument("--policy", default=None, help="Optional policy.yaml path")
    met_q.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(met_q)

    # idr-context mcp
    mcp_p = sub.add_parser("mcp", help="Run the policy-enforcing Knowledge Base + Golden Profile MCP server")
    mcp_p.add_argument("--context", required=True, help="Knowledge base directory path")
    mcp_p.add_argument("--policy", default=None, help="Optional policy.yaml path (defaults to <context>/policy.yaml if present)")
    mcp_p.add_argument(
        "--transport",
        choices=["stdio", "streamable-http", "http"],
        default="stdio",
        help="MCP transport protocol",
    )
    mcp_p.add_argument("--host", default="127.0.0.1", help="Bind host for streamable-http transport")
    mcp_p.add_argument("--port", type=int, default=8000, help="Bind port for streamable-http transport")
    _add_connection_args(mcp_p)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 0

    try:
        if args.command == "kb":
            if not getattr(args, "kb_cmd", None):
                parser.parse_args(["kb", "--help"])
                return 0
            return _handle_kb(args)
        if args.command == "policy":
            if not getattr(args, "policy_cmd", None):
                parser.parse_args(["policy", "--help"])
                return 0
            return _handle_policy(args)
        if args.command == "metrics":
            if not getattr(args, "metrics_cmd", None):
                parser.parse_args(["metrics", "--help"])
                return 0
            return _handle_metrics(args)
        if args.command == "mcp":
            return _handle_mcp(args)
    except (PolicyViolationError, ValueError, FileNotFoundError, RuntimeError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
