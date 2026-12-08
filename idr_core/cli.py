"""
Command-line interface for IDR.

Provides unified CLI commands for running identity resolution
across all supported platforms.
"""

import argparse
import contextlib
import logging
import os
import sys
from typing import Any, Dict, Optional

from idr_core.logger_utils import configure_logging


def main(args: Optional[list] = None) -> int:
    """Main CLI entry point."""
    # Configure logging (defaults to text, JSON if IDR_JSON_LOGS=1)
    configure_logging()

    # print(f"DEBUG: CLI main entered with args: {args or sys.argv}", file=sys.stderr)
    parser = argparse.ArgumentParser(
        prog="idr",
        description="SQL Identity Resolution - Unified CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    # Run with DuckDB
    idr run --platform=duckdb --db=my_database.duckdb --mode=FULL

    # Dry run with BigQuery
    idr run --platform=bigquery --project=my-project --mode=INCR --dry-run

    # Validate configuration
    idr config validate --file=config.yaml

    # Generate SQL from YAML config
    idr config generate --file=config.yaml
""",
    )

    subparsers = parser.add_subparsers(dest="command", help="Commands")

    # === idr version ===
    subparsers.add_parser("version", help="Show version info")

    # === idr run ===
    run_parser = subparsers.add_parser("run", help="Run identity resolution")
    run_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    run_parser.add_argument("--db", help="DuckDB database path")
    run_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    run_parser.add_argument("--location", default="US", help="BigQuery location")
    run_parser.add_argument(
        "--dataset", default="idr_out", help="BigQuery output dataset (default: idr_out)"
    )
    run_parser.add_argument(
        "--meta-dataset", default="idr_meta", help="BigQuery metadata dataset (default: idr_meta)"
    )
    run_parser.add_argument(
        "--work-dataset", default="idr_work", help="BigQuery work dataset (default: idr_work)"
    )
    run_parser.add_argument(
        "--connection",
        default=None,
        help="Optional named local connection/profile (e.g. ~/.snowflake/connections.toml or ~/.databrickscfg)",
    )
    run_parser.add_argument("--config", help="YAML configuration file")
    run_parser.add_argument(
        "--mode",
        "-m",
        choices=["FULL", "INCR", "INCREMENTAL"],
        default="FULL",
        help="Run mode",
    )
    run_parser.add_argument(
        "--max-iters", type=int, default=30, help="Maximum label propagation iterations"
    )
    run_parser.add_argument(
        "--dry-run", action="store_true", help="Preview changes without committing"
    )
    run_parser.add_argument("--evaluation-config", help="JSON label mapping and acceptance configuration for a dry run")
    run_parser.add_argument("--ground-truth-table", help="Optional local warehouse entity_key/truth_id labels for dry-run evaluation")
    run_parser.add_argument(
        "--critique",
        action="store_true",
        help="Run zero-PII AI Graph Critique after a --dry-run to diagnose mega-clusters, singletons, and unused rules",
    )
    run_parser.add_argument(
        "--strict",
        action="store_true",
        help="Deterministic mode: disable fuzzy matching for exact-match-only resolution",
    )
    run_parser.add_argument(
        "--max-group-size",
        type=int,
        default=None,
        help="Global maximum identifier group size safeguard (default: 10000)",
    )
    run_parser.add_argument(
        "--max-moved-pct",
        type=float,
        default=None,
        help="Blast-radius circuit breaker: abort live Stage 8 commit if moved entity percentage exceeds threshold (0-100]",
    )
    run_parser.add_argument(
        "--max-cluster-delta-pct",
        type=float,
        default=None,
        help="Blast-radius circuit breaker: abort live Stage 8 commit if absolute cluster count delta percentage exceeds threshold (0-100]",
    )
    run_parser.add_argument(
        "--lens",
        default=None,
        help="Optional named lens ID from idr_meta.lens_definition to materialize (or 'none' to skip lenses)",
    )
    run_parser.add_argument(
        "--skip-lenses",
        action="store_true",
        default=False,
        help="Run only the primary pipeline and skip all configured lenses",
    )
    run_parser.add_argument(
        "--activation-delta",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Emit or suppress idr_out.identity_activation_delta for this run (defaults to saved config)",
    )
    run_parser.add_argument(
        "--generate-evidence",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Emit or suppress idr_out.edge_evidence audit rows for this run (opt-in; default: false)",
    )
    run_parser.add_argument(
        "--emit-profile-provenance",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Emit or suppress idr_out.golden_profile_provenance rows for this run (opt-in)",
    )
    run_parser.add_argument(
        "--emit-profile-quality",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Emit or suppress idr_out.golden_profile_quality rows for this run (opt-in)",
    )
    run_parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit machine-readable JSON run summary",
    )

    # === idr config ===
    config_parser = subparsers.add_parser("config", help="Configuration management")
    config_subparsers = config_parser.add_subparsers(dest="config_cmd")

    validate_parser = config_subparsers.add_parser("validate", help="Validate config file")
    validate_parser.add_argument("--file", "-f", required=True, help="Config file path")
    validate_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    generate_parser = config_subparsers.add_parser("generate", help="Generate SQL from config")
    generate_parser.add_argument("--file", "-f", required=True, help="Config file path")
    generate_parser.add_argument(
        "--dialect",
        default="duckdb",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        help="Target SQL dialect",
    )

    export_dbt_parser = config_subparsers.add_parser(
        "export-dbt", help="Export YAML or live metadata config to dbt_idr seed CSVs"
    )
    export_dbt_parser.add_argument("--file", "-f", help="YAML config file path")
    export_dbt_parser.add_argument(
        "--output-dir", "-o", default="dbt_idr/seeds", help="Target directory for dbt seed CSVs"
    )
    export_dbt_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        help="Export from live warehouse metadata instead of YAML file",
    )
    export_dbt_parser.add_argument("--db", help="DuckDB database path")
    export_dbt_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    export_dbt_parser.add_argument("--location", default="US", help="BigQuery location")
    export_dbt_parser.add_argument(
        "--meta-dataset", default="idr_meta", help="BigQuery metadata dataset"
    )
    export_dbt_parser.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")

    # === idr dbt ===
    dbt_parser = subparsers.add_parser("dbt", help="dbt_idr package utilities")
    dbt_subparsers = dbt_parser.add_subparsers(dest="dbt_cmd")
    dbt_export = dbt_subparsers.add_parser(
        "export", help="Export YAML or live metadata config to dbt_idr seed CSVs"
    )
    dbt_export.add_argument("--file", "-f", help="YAML config file path")
    dbt_export.add_argument(
        "--output-dir", "-o", default="dbt_idr/seeds", help="Target directory for dbt seed CSVs"
    )
    dbt_export.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        help="Export from live warehouse metadata instead of YAML file",
    )
    dbt_export.add_argument("--db", help="DuckDB database path")
    dbt_export.add_argument("--project", help="GCP project ID (BigQuery)")
    dbt_export.add_argument("--location", default="US", help="BigQuery location")
    dbt_export.add_argument(
        "--meta-dataset", default="idr_meta", help="BigQuery metadata dataset"
    )
    dbt_export.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")

    # === idr init ===
    init_parser = subparsers.add_parser("init", help="Initialize metadata tables")
    init_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    init_parser.add_argument("--db", help="DuckDB database path")
    init_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    init_parser.add_argument("--location", default="US", help="BigQuery location")
    init_parser.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
    init_parser.add_argument("--meta-dataset", default="idr_meta", help="BigQuery metadata dataset")
    init_parser.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")
    init_parser.add_argument(
        "--connection",
        default=None,
        help="Optional named local connection/profile (e.g. ~/.snowflake/connections.toml or ~/.databrickscfg)",
    )
    init_parser.add_argument("--reset", action="store_true", help="Drop and recreate tables")
    init_parser.add_argument(
        "--no-default-exclusions",
        action="store_true",
        help="Skip seeding the default toxic identifier exclusion pack",
    )
    init_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    # === idr privacy ===
    privacy_parser = subparsers.add_parser(
        "privacy", help="GDPR / CCPA Right-to-be-Forgotten (RTBF) graph operations"
    )
    privacy_subparsers = privacy_parser.add_subparsers(dest="privacy_cmd")
    forget_parser = privacy_subparsers.add_parser(
        "forget",
        help="Cascading deletion of an identity across all IDR output & work tables with SHA-256 audit log",
    )
    forget_parser.add_argument("--identifier", help="Identifier value (e.g. email or phone) to forget")
    forget_parser.add_argument("--entity-key", help="Specific entity_key (e.g. crm:101) to forget")
    forget_parser.add_argument("--resolved-id", help="Specific cluster resolved_id to forget")
    forget_parser.add_argument(
        "--dry-run", action="store_true", help="Preview impacted entities and tables without deleting"
    )
    forget_parser.add_argument(
        "--reason", default="GDPR_CCPA_RTBF", help="Audit reason (default: GDPR_CCPA_RTBF)"
    )
    forget_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    forget_parser.add_argument("--db", help="DuckDB database path")
    forget_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    forget_parser.add_argument("--location", default="US", help="BigQuery location")
    forget_parser.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
    forget_parser.add_argument("--meta-dataset", default="idr_meta", help="BigQuery metadata dataset")
    forget_parser.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")

    def _add_connection_args(sub_p, include_dataset: bool = True) -> None:
        sub_p.add_argument(
            "--platform",
            "-p",
            choices=["duckdb", "bigquery", "snowflake", "databricks"],
            required=False,
            help="Target platform (auto-detected if omitted)",
        )
        sub_p.add_argument("--db", help="DuckDB database path")
        sub_p.add_argument("--project", help="GCP project ID (BigQuery)")
        sub_p.add_argument("--location", default="US", help="BigQuery location")
        if include_dataset:
            sub_p.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
        sub_p.add_argument(
            "--meta-dataset", default="idr_meta", help="BigQuery metadata dataset"
        )
        sub_p.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")
        sub_p.add_argument(
            "--connection",
            default=None,
            help="Optional named local connection/profile (e.g. ~/.snowflake/connections.toml or ~/.databrickscfg)",
        )

    apply_parser = config_subparsers.add_parser("apply", help="Apply config to metadata tables")
    apply_parser.add_argument("--file", "-f", required=True, help="Config file path")
    apply_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(apply_parser, include_dataset=True)

    history_parser = config_subparsers.add_parser(
        "history", help="List saved configuration snapshots from idr_out.config_snapshot"
    )
    history_parser.add_argument("--limit", type=int, default=15, help="Max snapshots to show")
    _add_connection_args(history_parser, include_dataset=True)

    rollback_parser = config_subparsers.add_parser(
        "rollback", help="Roll back idr_meta to a previously saved configuration snapshot"
    )
    rollback_parser.add_argument(
        "--hash",
        dest="config_hash",
        default=None,
        help="Snapshot config_hash (or unique prefix) to restore; defaults to the previous saved version",
    )
    _add_connection_args(rollback_parser, include_dataset=True)

    config_export_parser = config_subparsers.add_parser(
        "export", help="Export active warehouse metadata config as YAML or JSON"
    )
    config_export_parser.add_argument("--output", "-o", default=None, help="Optional output file path")
    config_export_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(config_export_parser, include_dataset=True)

    # === idr serve ===
    serve_parser = subparsers.add_parser("serve", help="Start API & UI server")
    serve_parser.add_argument("--host", default="0.0.0.0", help="Host to bind to")
    serve_parser.add_argument("--port", type=int, default=8000, help="Port to bind to")
    serve_parser.add_argument("--reload", action="store_true", help="Enable auto-reload")
    serve_parser.add_argument(
        "--open", action="store_true", help="Open the UI in the default browser"
    )
    serve_parser.add_argument(
        "--quiet", action="store_true", help="Hide per-request HTTP access logs"
    )

    # === idr ui ===
    ui_parser = subparsers.add_parser(
        "ui", help="Launch the interactive IDR Studio UI & API server"
    )
    ui_parser.add_argument("--host", default="127.0.0.1", help="Host to bind to (default: 127.0.0.1)")
    ui_parser.add_argument("--port", type=int, default=8000, help="Port to bind to (default: 8000)")
    ui_parser.add_argument("--reload", action="store_true", help="Enable auto-reload")
    ui_parser.add_argument(
        "--no-browser", action="store_true", help="Do not automatically open the browser"
    )
    ui_parser.add_argument(
        "--quiet", action="store_true", help="Hide per-request HTTP access logs"
    )

    # === idr mcp ===
    mcp_parser = subparsers.add_parser("mcp", help="Start MCP Server")
    mcp_parser.add_argument(
        "--transport", default="stdio", choices=["stdio", "sse"], help="Transport mode"
    )

    # === idr quickstart ===
    qs_parser = subparsers.add_parser(
        "quickstart",
        help="Generate demo data, run IDR, and see results — zero config needed",
    )
    qs_parser.add_argument(
        "--rows", type=int, default=10000, help="Number of demo records (default: 10000)"
    )
    qs_parser.add_argument(
        "--output", "-o", default="quickstart_demo.duckdb", help="Output DuckDB path"
    )
    qs_parser.add_argument("--seed", type=int, default=42, help="Random seed")

    # === idr demo ===
    demo_parser = subparsers.add_parser(
        "demo",
        help="Generate demo data, run IDR, and launch the Explorer UI + /mcp in one command",
    )
    demo_parser.add_argument(
        "--rows", type=int, default=10000, help="Number of demo records (default: 10000)"
    )
    demo_parser.add_argument(
        "--output", "-o", default="quickstart_demo.duckdb", help="Output DuckDB path"
    )
    demo_parser.add_argument("--seed", type=int, default=42, help="Random seed")
    demo_parser.add_argument("--host", default="127.0.0.1", help="Host to bind to (default: 127.0.0.1)")
    demo_parser.add_argument("--port", type=int, default=8000, help="Port to bind to (default: 8000)")
    demo_parser.add_argument(
        "--no-browser", action="store_true", help="Do not automatically open the browser"
    )
    demo_parser.add_argument(
        "--quiet", action="store_true", help="Hide per-request HTTP access logs"
    )

    # === idr bootstrap ===
    bootstrap_parser = subparsers.add_parser(
        "bootstrap",
        help="Auto-profile warehouse tables and synthesize production YAML configuration",
    )
    bootstrap_parser.add_argument(
        "--auto", action="store_true", default=True, help="Automatically profile and infer all rules (default: true)"
    )
    bootstrap_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    bootstrap_parser.add_argument("--db", help="DuckDB database path")
    bootstrap_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    bootstrap_parser.add_argument("--location", default="US", help="BigQuery location")
    bootstrap_parser.add_argument(
        "--schema", "--dataset", dest="schema", help="Source schema or dataset to profile (e.g. ecommerce_synth)"
    )
    bootstrap_parser.add_argument("--tables", help="Comma-separated list of candidate tables to profile")
    bootstrap_parser.add_argument(
        "--output", "-o", default="idr_config.yaml", help="Path to write the generated YAML manifest"
    )
    bootstrap_parser.add_argument(
        "--sample-size", type=int, default=500, help="Number of rows to sample per table (default: 500)"
    )
    bootstrap_parser.add_argument(
        "--apply", action="store_true", help="Immediately apply the generated configuration to idr_meta.* tables"
    )
    bootstrap_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    # === idr doctor ===
    doctor_parser = subparsers.add_parser(
        "doctor", help="Run production readiness diagnostic and health checks"
    )
    doctor_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    doctor_parser.add_argument("--db", help="DuckDB database path")
    doctor_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    doctor_parser.add_argument("--location", default="US", help="BigQuery location")
    doctor_parser.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
    doctor_parser.add_argument("--meta-dataset", default="idr_meta", help="BigQuery metadata dataset")
    doctor_parser.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")
    doctor_parser.add_argument("--verbose", "-v", action="store_true", help="Show detailed diagnostic output")

    # === idr evaluate ===
    eval_parser = subparsers.add_parser(
        "evaluate", help="Evaluate entity resolution Precision/Recall or generate stratified audit samples"
    )
    eval_parser.add_argument(
        "--platform",
        "-p",
        choices=["duckdb", "bigquery", "snowflake", "databricks"],
        required=False,
        help="Target platform (auto-detected if omitted)",
    )
    eval_parser.add_argument("--db", help="DuckDB database path")
    eval_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    eval_parser.add_argument("--location", default="US", help="BigQuery location")
    eval_parser.add_argument("--dataset", default="idr_out", help="BigQuery output dataset")
    eval_parser.add_argument("--meta-dataset", default="idr_meta", help="BigQuery metadata dataset")
    eval_parser.add_argument("--work-dataset", default="idr_work", help="BigQuery work dataset")
    eval_parser.add_argument(
        "--ground-truth-table", help="FQN of ground-truth table for Pairwise Precision/Recall/F1"
    )
    eval_parser.add_argument(
        "--entity-key-col", default="entity_key", help="Entity key column in ground truth table"
    )
    eval_parser.add_argument(
        "--truth-id-col", default="truth_id", help="Ground truth cluster/person ID column"
    )
    eval_parser.add_argument(
        "--sample-size", type=int, default=20, help="Number of pairs to extract per audit stratum"
    )
    eval_parser.add_argument(
        "--no-persist", action="store_true", help="Do not write sampled pairs to idr_out.evaluation_sample"
    )

    eval_parser.add_argument("--evaluation-config", help="JSON label mapping and acceptance criteria; evaluates existing outputs without rebuilding the graph")

    # === idr plugins ===
    plugins_parser = subparsers.add_parser("plugins", help="Inspect registered plugins and extensions")
    plugins_subparsers = plugins_parser.add_subparsers(dest="plugins_cmd", help="Plugin commands")
    plugins_subparsers.add_parser("list", help="List registered canonicalizers, survivorship strategies, and adapters")

    # === idr ai ===
    ai_parser = subparsers.add_parser("ai", help="Local Ollama & BYOK AI assistant commands")
    ai_subparsers = ai_parser.add_subparsers(dest="ai_cmd", help="AI commands")

    for sub_name, sub_help in [
        ("test", "Test connection to configured AI model (defaults to local Ollama)"),
        ("models", "List locally available Ollama models"),
        ("ask", "Ask a natural-language question about the identity graph"),
        ("generate-config", "Profile warehouse tables (zero-PII) and generate a validated IDR config with AI reasoning"),
        ("review", "Read a saved run-bound aggregate review"),
        ("profile-preview", "Validate profiles without scanning or explicitly preview bounded complete clusters; no AI call"),
        ("compare", "Compare one rule or lens change on frozen preview inputs"),
        ("purge-reviews", "Purge this CLI owner's saved reviews and retained inputs"),
        ("eval", "Run offline prompt contract checks or opt-in --live model benchmarks"),
    ]:
        p = ai_subparsers.add_parser(sub_name, help=sub_help)
        p.add_argument("--provider", help="ollama | openai | anthropic | gemini | openai_compatible")
        p.add_argument("--model", help="Model name (e.g. llama3.2, qwen2.5:14b, gpt-4o-mini)")
        p.add_argument("--base-url", help="Custom base URL (e.g. http://localhost:11434/v1)")
        p.add_argument("--api-key", help="API key (or set IDR_LLM_API_KEY)")
        mask_grp = p.add_mutually_exclusive_group()
        mask_grp.add_argument("--mask-pii", action="store_true", help="Force PII masking before sending")
        mask_grp.add_argument("--no-mask-pii", action="store_true", help="Disable PII masking (local only)")
        if sub_name in ("review", "compare", "purge-reviews", "profile-preview"):
            _add_connection_args(p)
            if sub_name != "purge-reviews":
                p.add_argument("--run-id", required=sub_name != "profile-preview")
            if sub_name == "profile-preview":
                p.add_argument("--config", required=True)
                p.add_argument("--preview-mode", choices=["validate","targeted","full"], default="validate")
                p.add_argument("--attributes", default="", help="Comma-separated profile fields")
                p.add_argument("--grouped-outputs", default="", help="Comma-separated grouped output IDs")
                p.add_argument("--max-clusters", type=int, default=25)
                p.add_argument("--max-members", type=int, default=10000)
                p.add_argument("--timeout-seconds", type=int, default=15)
                p.add_argument("--max-bytes-billed", type=int, default=None, help="Optional BigQuery scan cost cap in bytes (min 1048576)")
                p.add_argument("--allow-source-scan", action="store_true", help="Explicitly accept unknown source scan cost")
                p.add_argument("--allow-full-population", action="store_true")
                p.add_argument("--lens", default="default")
            if sub_name == "compare":
                p.add_argument("--config", required=True, help="Current draft YAML")
                p.add_argument("--action", required=True, choices=["remove_rule", "set_group_limit", "raise_fuzzy_threshold", "set_lens_types"])
                p.add_argument("--target", required=True, help="Exact rule or lens ID")
                p.add_argument("--value", default="null", help="JSON value, e.g. 10, 0.95, or a list of identifier types")
                p.add_argument("--lens", default="default")
        elif sub_name == "ask":
            p.add_argument("question", help="Natural-language question")
            p.add_argument("--platform", "-p", choices=["duckdb", "bigquery", "snowflake", "databricks"])
            p.add_argument("--db", help="DuckDB database path")
            p.add_argument("--project", help="GCP project ID (BigQuery)")
        elif sub_name == "generate-config":
            _add_connection_args(p)
            p.add_argument("--current-config", help="Current draft YAML for rules-only mode or locked decisions")
            p.add_argument("--rules-only", action="store_true")
            p.add_argument("--allow-match", help="Comma-separated approved identifier types")
            p.add_argument("--allow-fuzzy", action="store_true", default=None)
            p.add_argument(
                "--tables",
                help="Comma-separated table FQNs to include (if omitted, auto-discovers non-system tables)",
            )
            p.add_argument("--schema", help="Optional schema/dataset filter when auto-discovering tables")
            p.add_argument(
                "--goal",
                default="Unify customer records accurately across sources with safe supernode guardrails and practical golden-profile survivorship.",
                help="Local objective hints: precision, coverage, cross-source, auditability. Other text is not sent to AI.",
            )
            p.add_argument(
                "--grain",
                choices=["individual", "household", "account"],
                default=None,
                help="Primary resolution grain policy (new drafts default to individual)",
            )
            p.add_argument(
                "--event-policy",
                choices=["bridge", "include", "exclude"],
                default=None,
                help="How to treat EVENT_FACT tables (bridge=link only without profile attrs, include=full, exclude=skip)",
            )
            p.add_argument(
                "--system-of-record",
                default="",
                help="Optional table FQN to prioritize #1 for Survivorship tie-breaking",
            )
            p.add_argument(
                "--output",
                "-o",
                default="idr_config.yaml",
                help="Output YAML file path (default: idr_config.yaml)",
            )
            p.add_argument(
                "--reasoning-out",
                help="Optional path to write full JSON reasoning & validation report",
            )
            p.add_argument(
                "--sample-size",
                type=int,
                default=2000,
                help="Sample size per table for statistical profiling (default: 2000)",
            )
            p.add_argument(
                "--no-verify-sql",
                action="store_true",
                help="Skip live warehouse SQL dry-parse verification",
            )
        elif sub_name == "eval":
            from .prompt_eval import register_ai_eval_args

            register_ai_eval_args(p, _add_connection_args)

    # === idr explain ===
    explain_parser = subparsers.add_parser("explain", help="Explain why an identity cluster merged using AI")
    explain_parser.add_argument("resolved_id", help="Resolved cluster ID to explain")
    explain_parser.add_argument("--platform", "-p", choices=["duckdb", "bigquery", "snowflake", "databricks"])
    explain_parser.add_argument("--db", help="DuckDB database path")
    explain_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    explain_parser.add_argument("--provider", help="LLM provider (default: IDR_LLM_PROVIDER or ollama)")
    explain_parser.add_argument("--model", help="Model name")
    explain_parser.add_argument("--base-url", help="Custom base URL")
    explain_parser.add_argument("--prompt", help="Optional custom question/prompt about this cluster")

    # === idr triage ===
    triage_parser = subparsers.add_parser("triage", help="3-Tier AI-assisted triage of borderline clusters")
    triage_parser.add_argument("--platform", "-p", choices=["duckdb", "bigquery", "snowflake", "databricks"])
    triage_parser.add_argument("--db", help="DuckDB database path")
    triage_parser.add_argument("--project", help="GCP project ID (BigQuery)")
    triage_parser.add_argument("--max-confidence", type=float, default=0.75, help="Tier-0 SQL max confidence threshold (default: 0.75)")
    triage_parser.add_argument("--min-subject-fanout", type=int, default=2, help="Tier-0 SQL min subject fanout to flag (default: 2)")
    triage_parser.add_argument("--limit", type=int, default=8, help="Max flagged clusters to judge")
    triage_parser.add_argument("--provider", help="Tier-1 LLM provider (ollama, warehouse, openai, anthropic, gemini)")
    triage_parser.add_argument("--model", help="Tier-1 model name")
    triage_parser.add_argument("--base-url", help="Custom base URL")
    triage_parser.add_argument("--escalate-provider", help="Optional Tier-2 escalation LLM provider")
    triage_parser.add_argument("--escalate-model", help="Optional Tier-2 escalation model name")
    triage_parser.add_argument("--escalation-threshold", type=float, default=0.80, help="Escalate Tier-1 verdicts below this confidence (default: 0.80)")
    triage_parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")

    # === idr lenses ===
    lenses_parser = subparsers.add_parser("lenses", help="Multi-lens identity graph utilities")
    lenses_subparsers = lenses_parser.add_subparsers(dest="lenses_cmd")

    lenses_list_p = lenses_subparsers.add_parser("list", help="List configured identity lenses")
    lenses_list_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(lenses_list_p, include_dataset=True)

    lenses_diff_p = lenses_subparsers.add_parser(
        "diff", help="Compare cluster boundaries between two lenses (or 'default' vs a lens)"
    )
    lenses_diff_p.add_argument("lens_a", help="First lens ID (or 'default')")
    lenses_diff_p.add_argument("lens_b", help="Second lens ID (or 'default')")
    lenses_diff_p.add_argument("--limit", type=int, default=25, help="Max differing clusters to show")
    lenses_diff_p.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON output")
    _add_connection_args(lenses_diff_p, include_dataset=True)

    # === Agent & UI-parity commands ===
    discover_parser = subparsers.add_parser("discover", help="Discover warehouse tables and column schemas")
    clusters_parser = subparsers.add_parser("clusters", help="List, search, and inspect resolved clusters")
    profiles_parser = subparsers.add_parser("profiles", help="Inspect golden profiles, provenance, and quality")
    overrides_parser = subparsers.add_parser("overrides", help="Manage manual stewardship overrides")
    exclusions_parser = subparsers.add_parser("exclusions", help="Manage toxic identifier exclusions")
    runs_parser = subparsers.add_parser("runs", help="Inspect run history, stage metrics, and activation delta")
    subparsers.add_parser("capabilities", help="Emit structured CLI capability manifest for autonomous agents")

    from idr_core.cli_explore import register_explore_subparsers
    from idr_core.cli_stewardship import register_stewardship_subparsers

    register_explore_subparsers(
        {
            "discover": discover_parser,
            "clusters": clusters_parser,
            "profiles": profiles_parser,
            "runs": runs_parser,
        },
        _add_connection_args,
    )
    register_stewardship_subparsers(
        {
            "overrides": overrides_parser,
            "exclusions": exclusions_parser,
            "capabilities": subparsers.choices["capabilities"],
        },
        lenses_subparsers,
        _add_connection_args,
    )

    # Parse arguments
    parsed_args = parser.parse_args(args)

    if getattr(parsed_args, "json_output", False):
        # Keep machine-readable stdout strictly JSON by sending logs to stderr.
        for handler in logging.getLogger().handlers:
            if isinstance(handler, logging.StreamHandler) and handler.stream is sys.stdout:
                handler.setStream(sys.stderr)

    if not parsed_args.command:
        parser.print_help()
        return 0

    if parsed_args.command == "version":
        from idr_core import __version__

        print(f"sql-identity-resolution v{__version__}")
        return 0

    if parsed_args.command == "config":
        return handle_config(parsed_args)

    if parsed_args.command == "dbt":
        if getattr(parsed_args, "dbt_cmd", None) == "export":
            return handle_dbt_export(parsed_args)
        dbt_parser.print_help()
        return 0

    if parsed_args.command == "init":
        return handle_init(parsed_args)

    if parsed_args.command == "privacy":
        return handle_privacy(parsed_args)

    if parsed_args.command == "run":
        return handle_run(parsed_args)

    if parsed_args.command == "serve":
        return handle_serve(parsed_args)

    if parsed_args.command == "ui":
        return handle_ui(parsed_args)

    if parsed_args.command == "mcp":
        return handle_mcp(parsed_args)

    if parsed_args.command == "quickstart":
        return handle_quickstart(parsed_args)

    if parsed_args.command == "demo":
        return handle_demo(parsed_args)

    if parsed_args.command == "bootstrap":
        return handle_bootstrap(parsed_args)

    if parsed_args.command == "doctor":
        return handle_doctor(parsed_args)

    if parsed_args.command == "evaluate":
        return handle_evaluate(parsed_args)

    if parsed_args.command == "plugins":
        if getattr(parsed_args, "plugins_cmd", None) == "list":
            return handle_plugins_list()
        plugins_parser.print_help()
        return 0

    if parsed_args.command == "ai":
        if not getattr(parsed_args, "ai_cmd", None):
            ai_parser.print_help()
            return 0
        return handle_ai(parsed_args)

    if parsed_args.command == "explain":
        return handle_explain(parsed_args)

    if parsed_args.command == "triage":
        return handle_triage(parsed_args)

    if parsed_args.command == "lenses":
        if not getattr(parsed_args, "lenses_cmd", None):
            lenses_parser.print_help()
            return 0
        return handle_lenses(parsed_args)

    if parsed_args.command == "discover":
        if not getattr(parsed_args, "discover_cmd", None):
            discover_parser.print_help()
            return 0
        from idr_core.cli_explore import handle_discover

        return handle_discover(parsed_args, get_adapter)

    if parsed_args.command == "clusters":
        if not getattr(parsed_args, "clusters_cmd", None):
            clusters_parser.print_help()
            return 0
        from idr_core.cli_explore import handle_clusters

        return handle_clusters(parsed_args, get_adapter)

    if parsed_args.command == "profiles":
        if not getattr(parsed_args, "profiles_cmd", None):
            profiles_parser.print_help()
            return 0
        from idr_core.cli_explore import handle_profiles

        return handle_profiles(parsed_args, get_adapter)

    if parsed_args.command == "runs":
        if not getattr(parsed_args, "runs_cmd", None):
            runs_parser.print_help()
            return 0
        from idr_core.cli_explore import handle_runs

        return handle_runs(parsed_args, get_adapter)

    if parsed_args.command == "overrides":
        if not getattr(parsed_args, "overrides_cmd", None):
            overrides_parser.print_help()
            return 0
        from idr_core.cli_stewardship import handle_overrides

        return handle_overrides(parsed_args, get_adapter)

    if parsed_args.command == "exclusions":
        if not getattr(parsed_args, "exclusions_cmd", None):
            exclusions_parser.print_help()
            return 0
        from idr_core.cli_stewardship import handle_exclusions

        return handle_exclusions(parsed_args, get_adapter)

    if parsed_args.command == "capabilities":
        from idr_core.cli_stewardship import handle_capabilities

        return handle_capabilities(parsed_args, parser)

    return 0


def _resolve_platform(args) -> str:
    """Resolve target platform from CLI args, environment, or local credential discovery."""
    platform = getattr(args, "platform", None)
    if platform:
        return platform

    if getattr(args, "db", None):
        return "duckdb"
    if getattr(args, "project", None):
        return "bigquery"

    env_platform = os.environ.get("IDR_PLATFORM")
    if env_platform:
        return env_platform.lower()

    if os.environ.get("IDR_DATABASE") or os.environ.get("IDR_DB_PATH"):
        return "duckdb"

    try:
        from idr_core.credential_discovery import discover_all

        discovered_platforms = {c.get("platform") for c in discover_all()}
        for candidate in ("snowflake", "bigquery", "databricks", "duckdb"):
            if candidate in discovered_platforms:
                return candidate
    except Exception:
        pass

    raise ValueError(
        "Could not auto-detect warehouse platform. Pass --platform (-p) or set IDR_PLATFORM."
    )


def get_adapter(args):
    """Helper to create adapter from args."""
    platform = _resolve_platform(args)
    args.platform = platform

    if platform == "duckdb":
        db_path = args.db or os.environ.get("IDR_DATABASE") or os.environ.get("IDR_DB_PATH")
        if not db_path:
            raise ValueError("--db required for DuckDB (or set IDR_DATABASE / IDR_DB_PATH)")
        from idr_core.adapters.duckdb import DuckDBAdapter

        return DuckDBAdapter(db_path)

    elif args.platform == "bigquery":
        project = (
            getattr(args, "project", None)
            or os.environ.get("IDR_PROJECT")
            or os.environ.get("GOOGLE_CLOUD_PROJECT")
        )
        if not project:
            try:
                from idr_core.credential_discovery import discover_all

                for conn_info in discover_all():
                    if conn_info.get("platform") == "bigquery" and (conn_info.get("params") or {}).get("project"):
                        project = conn_info["params"]["project"]
                        break
            except Exception:
                pass
        if not project:
            raise ValueError("--project required for BigQuery (or set IDR_PROJECT / GOOGLE_CLOUD_PROJECT)")
        from google.cloud import bigquery

        from idr_core.adapters.bigquery import BigQueryAdapter

        client = bigquery.Client(project=project)
        dataset_mapping = {
            k: v
            for k, v in (
                ("idr_out", getattr(args, "dataset", None)),
                ("idr_meta", getattr(args, "meta_dataset", None)),
                ("idr_work", getattr(args, "work_dataset", None)),
            )
            if v and v != k
        }
        return BigQueryAdapter(
            client,
            project,
            getattr(args, "location", None) or "US",
            dataset_mapping=dataset_mapping,
        )

    elif args.platform == "snowflake":
        msg_stream = sys.stderr if getattr(args, "json_output", False) else sys.stdout
        print("Connecting to Snowflake...", file=msg_stream)
        try:
            from snowflake.snowpark import Session

            from idr_core.adapters.snowflake import SnowflakeAdapter

            session = Session.builder.getOrCreate()
            return SnowflakeAdapter(session)
        except Exception:
            import snowflake.connector

            from idr_core.adapters.snowflake import SnowflakeAdapter
            from idr_core.connection_manager import build_snowflake_connect_kwargs

            sf_params: Dict[str, Any] = {}
            if not (os.environ.get("SNOWFLAKE_ACCOUNT") and os.environ.get("SNOWFLAKE_USER")):
                try:
                    from idr_core.credential_discovery import discover_all

                    preferred_conn = (
                        getattr(args, "connection", None)
                        or os.environ.get("IDR_SNOWFLAKE_CONNECTION")
                        or os.environ.get("SNOWFLAKE_DEFAULT_CONNECTION_NAME")
                        or ""
                    ).strip().lower()
                    sf_conns = [c for c in discover_all() if c.get("platform") == "snowflake"]
                    chosen = None
                    if preferred_conn:
                        for c in sf_conns:
                            if preferred_conn in str(c.get("name", "")).lower() or str(c.get("id", "")).endswith(f"_{preferred_conn}"):
                                chosen = c
                                break
                    if chosen is None:
                        cli_sf = [c for c in sf_conns if c.get("source") == "cli_config"]
                        chosen = cli_sf[0] if cli_sf else (sf_conns[0] if sf_conns else None)
                    if chosen:
                        sf_params = dict(chosen.get("params") or {})
                        print(f"Using discovered Snowflake credentials: {chosen.get('name')}", file=msg_stream)
                except Exception:
                    pass

            conn = snowflake.connector.connect(**build_snowflake_connect_kwargs(sf_params))
            return SnowflakeAdapter(conn)

    elif args.platform == "databricks":
        msg_stream = sys.stderr if getattr(args, "json_output", False) else sys.stdout
        try:
            from databricks import sql

            from idr_core.adapters.databricks import DatabricksAdapter
            from idr_core.connection_manager import build_databricks_connect_kwargs

            # Resolve credentials: env vars first (PAT or OAuth M2M), then ~/.databrickscfg / dbt profiles
            host = os.environ.get("DATABRICKS_HOST")
            http_path = os.environ.get("DATABRICKS_HTTP_PATH")
            token = os.environ.get("DATABRICKS_TOKEN")
            client_id = os.environ.get("DATABRICKS_CLIENT_ID")
            client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")
            catalog = os.environ.get("DATABRICKS_CATALOG")

            discovered_params: Dict[str, Any] = {}
            if not (host and http_path and (token or (client_id and client_secret))):
                from idr_core.credential_discovery import discover_all

                pref_dbx = (
                    getattr(args, "connection", None)
                    or os.environ.get("DATABRICKS_CONFIG_PROFILE")
                    or ""
                ).strip().lower()
                dbx_candidates = [c for c in discover_all() if c.get("platform") == "databricks"]
                if pref_dbx:
                    dbx_candidates = sorted(
                        dbx_candidates,
                        key=lambda c: 0 if pref_dbx in str(c.get("name", "")).lower() else 1,
                    )
                for conn_info in dbx_candidates:
                    p = conn_info.get("params", {})
                    if p.get("server_hostname") and p.get("http_path") and (
                        p.get("access_token") or (p.get("client_id") and p.get("client_secret"))
                    ):
                        discovered_params = dict(p)
                        host = host or p["server_hostname"]
                        http_path = http_path or p["http_path"]
                        token = token or p.get("access_token")
                        catalog = catalog or p.get("catalog")
                        print(f"Using discovered credentials: {conn_info.get('name')}", file=msg_stream)
                        break

            if not (host and http_path and (token or (client_id and client_secret) or (discovered_params.get("client_id") and discovered_params.get("client_secret")))):
                raise ValueError(
                    "Databricks connection requires DATABRICKS_HOST, DATABRICKS_HTTP_PATH, "
                    "and DATABRICKS_TOKEN or DATABRICKS_CLIENT_ID/DATABRICKS_CLIENT_SECRET"
                )

            dbx_kwargs, resolved_catalog = build_databricks_connect_kwargs(discovered_params)
            print(f"Connecting to Databricks ({dbx_kwargs['server_hostname']})...", file=msg_stream)
            conn = sql.connect(**dbx_kwargs)
            adapter = DatabricksAdapter(conn, catalog=resolved_catalog)
            adapter._conn_config = dict(discovered_params or {})
            return adapter

        except ImportError:
            raise ImportError(
                "'databricks-sql-connector' not installed. Run pip install 'sql-identity-resolution[databricks]'"
            )

    else:
        raise ValueError(f"Unknown platform {args.platform}")


def handle_init(args) -> int:
    """Handle init command."""
    import json

    from idr_core.schema_manager import SchemaManager

    is_json = bool(getattr(args, "json_output", False))
    try:
        adapter = get_adapter(args)
    except Exception as e:
        if is_json:
            print(json.dumps({"status": "error", "error": str(e)}))
        else:
            print(f"Error creating adapter: {e}")
        return 1

    try:
        manager = SchemaManager(adapter)
        seed_defaults = not getattr(args, "no_default_exclusions", False)
        if is_json:
            with contextlib.redirect_stdout(sys.stderr):
                manager.initialize(reset=args.reset, seed_default_exclusions=seed_defaults)
            print(
                json.dumps(
                    {
                        "status": "ok",
                        "reset": bool(args.reset),
                        "seed_default_exclusions": seed_defaults,
                    },
                    indent=2,
                )
            )
        else:
            print("Initializing metadata tables...")
            manager.initialize(reset=args.reset, seed_default_exclusions=seed_defaults)
            print("✅ Metadata tables initialized.")
        return 0
    except Exception as e:
        if is_json:
            print(json.dumps({"status": "error", "error": str(e)}))
        else:
            print(f"❌ Initialization failed: {e}")
        return 1
    finally:
        adapter.close()


def handle_privacy(args) -> int:
    """Handle privacy RTBF subcommands."""
    from idr_core.privacy import PrivacyManager

    if getattr(args, "privacy_cmd", None) != "forget":
        print("Usage: idr privacy forget --identifier=<val> | --entity-key=<key> | --resolved-id=<id>")
        return 1

    if not any([args.identifier, args.entity_key, args.resolved_id]):
        print("❌ Specify at least one of --identifier, --entity-key, or --resolved-id.")
        return 1

    try:
        adapter = get_adapter(args)
    except Exception as e:
        print(f"Error creating adapter: {e}")
        return 1

    try:
        pm = PrivacyManager(adapter)
        res = pm.forget(
            identifier_value=args.identifier,
            entity_key=args.entity_key,
            resolved_id=args.resolved_id,
            dry_run=args.dry_run,
            requested_by="cli",
            reason=args.reason,
        )
        mode_label = "DRY RUN PREVIEW" if args.dry_run else "RTBF PURGE COMPLETE"
        print(f"\n{'=' * 60}")
        print(f"  IDR Privacy ({mode_label}) - {res['status']}")
        print(f"{'=' * 60}")
        print(f"  Request ID:      {res['request_id']}")
        print(f"  Target SHA-256:  {res['target_hash'][:16]}...")
        print(f"  Clusters Found:  {len(res['resolved_ids'])} {res['resolved_ids']}")
        print(f"  Entities Purged: {res['entities_purged']} {res['entity_keys']}")
        print(f"  Edges Purged:    {res['edges_purged']}")
        print(f"  Profiles Purged: {res['profiles_purged']}")
        print(f"{'=' * 60}\n")
        return 0
    except Exception as e:
        print(f"❌ Privacy forget failed: {e}")
        return 1
    finally:
        adapter.close()


def handle_config(args) -> int:
    """Handle config subcommands."""
    from idr_core.config import (
        apply_config_to_warehouse,
        config_to_sql,
        get_config_snapshots,
        load_config,
    )

    if args.config_cmd == "validate":
        import json

        is_json = bool(getattr(args, "json_output", False))
        try:
            load_config(args.file)
            if is_json:
                print(json.dumps({"status": "ok", "valid": True, "file": args.file}, indent=2))
            else:
                print(f"✅ Configuration valid: {args.file}")
            return 0
        except Exception as e:
            if is_json:
                print(
                    json.dumps(
                        {"status": "error", "valid": False, "file": args.file, "error": str(e)},
                        indent=2,
                    )
                )
            else:
                print(f"❌ Configuration invalid: {e}")
            return 1

    if args.config_cmd == "generate":
        try:
            config = load_config(args.file)
            statements = config_to_sql(config, dialect=getattr(args, "dialect", "duckdb"))
            print("-- Generated SQL from YAML configuration")
            print("-- " + "=" * 58)
            for stmt in statements:
                print(stmt)
                print()
            return 0
        except Exception as e:
            print(f"Error: {e}")
            return 1

    if args.config_cmd == "apply":
        import json

        is_json = bool(getattr(args, "json_output", False))
        adapter = None
        try:
            adapter = get_adapter(args)
            config = load_config(args.file)
            if is_json:
                with contextlib.redirect_stdout(sys.stderr):
                    res = apply_config_to_warehouse(adapter, config, record_snapshot=True)
                print(
                    json.dumps(
                        {
                            "status": "ok",
                            "file": args.file,
                            "batches_executed": res["batches_executed"],
                            "config_hash": res["config_hash"],
                        },
                        indent=2,
                    )
                )
            else:
                print(f"Applying configuration from {args.file}...")
                res = apply_config_to_warehouse(adapter, config, record_snapshot=True)
                print(
                    f"✅ Configuration applied ({res['batches_executed']} batches executed, "
                    f"snapshot={res['config_hash'][:10]})."
                )
            return 0
        except Exception as e:
            if is_json:
                print(json.dumps({"status": "error", "file": args.file, "error": str(e)}, indent=2))
            else:
                print(f"❌ Failed to apply configuration: {e}")
            return 1
        finally:
            if adapter is not None:
                adapter.close()

    if args.config_cmd == "history":
        adapter = None
        try:
            adapter = get_adapter(args)
            snapshots = get_config_snapshots(adapter, limit=getattr(args, "limit", 15))
            if not snapshots:
                print("No saved configuration snapshots found in idr_out.config_snapshot.")
                return 0
            print(f"\nSaved Configuration Snapshots ({len(snapshots)}):")
            print("-" * 76)
            for idx, snap in enumerate(snapshots):
                marker = " (latest)" if idx == 0 else ""
                print(
                    f"  {snap['config_hash'][:12]}  |  {snap['created_at']}  |  "
                    f"{snap['sources_count']} src, {snap['rules_count']} rules, "
                    f"{snap['exclusions_count']} excl{marker}"
                )
            print("-" * 76)
            return 0
        except Exception as e:
            print(f"❌ Failed to read config history: {e}")
            return 1
        finally:
            if adapter is not None:
                adapter.close()

    if args.config_cmd == "rollback":
        adapter = None
        try:
            adapter = get_adapter(args)
            snapshots = get_config_snapshots(adapter, limit=50)
            if not snapshots:
                print("❌ No saved configuration snapshots available to roll back to.")
                return 1

            requested_hash = (getattr(args, "config_hash", None) or "").strip()
            target = None
            if requested_hash:
                matches = [
                    s for s in snapshots if s["config_hash"].startswith(requested_hash)
                ]
                if not matches:
                    print(f"❌ No saved snapshot found matching hash prefix '{requested_hash}'.")
                    return 1
                target = matches[0]
            else:
                if len(snapshots) < 2:
                    print("❌ At least 2 saved configuration snapshots are needed for automatic rollback (or pass --hash).")
                    return 1
                target = snapshots[1]

            res = apply_config_to_warehouse(adapter, target["config"], record_snapshot=True)
            print(
                f"✅ Rolled back configuration to snapshot {target['config_hash'][:12]} "
                f"(saved_at={target['created_at']}, new_snapshot={res['config_hash'][:10]})."
            )
            return 0
        except Exception as e:
            print(f"❌ Failed to roll back configuration: {e}")
            return 1
        finally:
            if adapter is not None:
                adapter.close()

    if args.config_cmd == "export":
        from idr_core.cli_stewardship import handle_config_export

        return handle_config_export(args, get_adapter)

    if args.config_cmd == "export-dbt":
        return handle_dbt_export(args)

    return 0


def handle_dbt_export(args) -> int:
    """Export YAML configuration or active warehouse metadata into dbt_idr seed CSVs."""
    from idr_core.config import config_to_dbt_seeds, load_config, sql_to_config

    try:
        if getattr(args, "file", None):
            config = load_config(args.file)
        else:
            adapter = get_adapter(args)
            try:
                config = sql_to_config(adapter)
            finally:
                adapter.close()
            if not config.get("sources"):
                print("❌ No active sources found in warehouse metadata.")
                return 1

        written = config_to_dbt_seeds(config, output_dir=args.output_dir)
        print(f"✅ Exported {len(written)} dbt_idr seed CSVs to {os.path.abspath(args.output_dir)}:")
        for name, path in written.items():
            print(f"   - {name} -> {path}")
        return 0
    except Exception as e:
        print(f"❌ Failed to export dbt seeds: {e}")
        return 1


def handle_run(args) -> int:
    """Handle run command."""
    from idr_core import IDRRunner, load_config
    from idr_core.config import (
        apply_config_to_warehouse,
        compute_dry_run_summary,
    )
    from idr_core.runner import RunConfig

    try:
        adapter = get_adapter(args)
    except Exception as e:
        print(f"Error: {e}")
        return 1

    ephemeral_dry_run = False
    is_json = bool(getattr(args, "json_output", False))
    try:
        with contextlib.redirect_stdout(sys.stderr) if is_json else contextlib.nullcontext():
            runner = IDRRunner(adapter)
            run_mode = "INCR" if str(args.mode).upper() == "INCREMENTAL" else str(args.mode).upper()

            # Apply YAML config if provided: ephemeral & rolled back on --dry-run, persisted otherwise
            if args.config:
                config_data = load_config(args.config)
                if args.dry_run:
                    ephemeral_dry_run = True
                else:
                    apply_config_to_warehouse(adapter, config_data, record_snapshot=True)

            config = RunConfig(
                run_mode=run_mode,
                max_iters=args.max_iters,
                dry_run=args.dry_run,
                strict=getattr(args, "strict", False),
                max_group_size=getattr(args, "max_group_size", None),
                max_moved_entities_pct=getattr(args, "max_moved_pct", None),
                max_cluster_delta_pct=getattr(args, "max_cluster_delta_pct", None),
                lens=getattr(args, "lens", None),
                skip_lenses=getattr(args, "skip_lenses", False),
                emit_activation_delta=getattr(args, "activation_delta", None),
                generate_evidence=getattr(args, "generate_evidence", None),
                emit_profile_provenance=getattr(args, "emit_profile_provenance", None),
                emit_profile_quality=getattr(args, "emit_profile_quality", None),
            )
            dry_summary = None
            if args.dry_run:
                from types import SimpleNamespace

                from idr_core.ai_review import AIReviewService
                from idr_core.config import sql_to_config
                draft_cfg = config_data if args.config else sql_to_config(adapter)
                options = dict(run_mode=config.run_mode, max_iters=config.max_iters, strict=config.strict,
                               max_group_size=config.max_group_size, lens=config.lens or "default")
                truth = {"ground_truth_table": args.ground_truth_table} if getattr(args, "ground_truth_table", None) else None
                if getattr(args, "evaluation_config", None):
                    import json
                    with open(args.evaluation_config) as label_file:
                        truth = json.load(label_file)
                preview = AIReviewService(adapter).preview(draft_cfg, options, ground_truth=truth)
                result = SimpleNamespace(**{k:v for k,v in preview.items() if k not in ("review", "draft_hash", "dry_run_summary")})
                dry_summary = preview["dry_run_summary"]
            else:
                result = runner.run(config)

            if args.dry_run and dry_summary is None and result.status == "DRY_RUN_COMPLETE":
                dry_summary = compute_dry_run_summary(
                    adapter,
                    result.run_id,
                    run_mode,
                    edges_created=result.edges_created,
                    clusters_impacted=result.clusters_impacted,
                )

            critique = None
            if getattr(args, "critique", False) and args.dry_run and result.status == "DRY_RUN_COMPLETE":
                from idr_core.ai_review import AIReviewService

                critique = AIReviewService(adapter).get(result.run_id)

        if is_json:
            import json

            run_payload = {
                "run_id": result.run_id,
                "status": result.status,
                "entities_processed": result.entities_processed,
                "edges_created": result.edges_created,
                "clusters_impacted": result.clusters_impacted,
                "duration_seconds": result.duration_seconds,
                "warnings": list(getattr(result, "warnings", None) or []),
                "error": getattr(result, "error", None),
                "activation_delta_summary": getattr(result, "activation_delta_summary", None) or {},
                "dry_run_summary": dry_summary,
            }
            if critique is not None:
                run_payload["critique"] = critique
            print(json.dumps(run_payload, indent=2, default=str))
            return 0 if ("SUCCESS" in result.status or result.status == "DRY_RUN_COMPLETE") else 1

        # Print summary
        print(f"\n{'=' * 60}")
        print(f"  IDR Run Complete - {result.status}")
        print(f"{'=' * 60}")
        print(f"  Run ID:          {result.run_id}")
        print(f"  Entities:        {result.entities_processed:,}")
        print(f"  Edges:           {result.edges_created:,}")
        print(f"  Clusters:        {result.clusters_impacted:,}")
        print(f"  Duration:        {result.duration_seconds:.1f}s")
        act_summary = getattr(result, "activation_delta_summary", None) or {}
        if act_summary:
            act_parts = ", ".join(f"{k}: {v:,}" for k, v in sorted(act_summary.items()))
            print(f"  Activation:      {act_parts}")
        if dry_summary is not None:
            print(f"  {'-' * 56}")
            print(f"  New Entities:    {dry_summary.get('new_entities', 0):,}")
            print(f"  Moved Entities:  {dry_summary.get('moved_entities', 0):,}")
            print(f"  Unchanged:       {dry_summary.get('unchanged_entities', 0):,}")
            edges_d = dry_summary.get("edges_delta", 0)
            clusters_d = dry_summary.get("clusters_delta", 0)
            print(f"  Edges Delta:     {edges_d:+d}")
            print(f"  Clusters Delta:  {clusters_d:+d}")
            by_type = dry_summary.get("edges_delta_by_type") or {}
            if by_type:
                type_summary = ", ".join(f"{k}: {v:+d}" for k, v in by_type.items())
                print(f"  Edges by Type:   {type_summary}")
            shadow_kept = dry_summary.get("shadow_preserved_entities", 0) or 0
            if shadow_kept > 0:
                corr_types = ", ".join(dry_summary.get("corroborating_identifier_types") or [])
                corr_suffix = f" (corroborated by: {corr_types})" if corr_types else ""
                print(f"  Shadow-Kept:     {shadow_kept:,} entities{corr_suffix}")
            if ephemeral_dry_run:
                print("  Config Mode:     Isolated (--dry-run left active idr_meta unchanged)")
        if getattr(result, "warnings", None):
            print(f"  {'-' * 56}")
            print("  Warnings:")
            for w in result.warnings:
                print(f"    ! {w}")
        if getattr(result, "error", None):
            print(f"  Error:           {result.error}")
        print(f"{'=' * 60}\n")

        if critique is not None:
            tel = critique.get("telemetry") or {}
            print(f"{'=' * 60}")
            print(
                f"  AI Graph Critique (Beta) — {str(critique.get('health', 'unknown')).upper().replace('_', ' ')}"
            )
            print(
                f"  Provider: {critique.get('provider')}:{critique.get('model')} | "
                f"Singletons: {tel.get('singleton_pct', 0)}% | Max Cluster: {tel.get('max_cluster_size', 0):,}"
            )
            print(f"{'=' * 60}")
            print(f"  {critique.get('headline', '')}")
            for f in critique.get("findings") or []:
                sev = str(f.get("severity", "info")).upper()
                print(f"\n  [{sev}] {f.get('title')} ({f.get('metric', '')})")
                print(f"    {f.get('detail')}")
                if f.get("patch"):
                    print(f"    -> Suggested fix: {f['patch'].get('label')}")
            print(f"{'=' * 60}\n")

        return 0 if ("SUCCESS" in result.status or result.status == "DRY_RUN_COMPLETE") else 1

    finally:
        adapter.close()


def handle_serve(args) -> int:
    """Handle serve command."""
    # Ensure dev auth is allowed by default for local CLI serving
    os.environ.setdefault("IDR_ALLOW_INSECURE_DEV_AUTH", "true")

    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass

    try:
        import uvicorn
    except ImportError:
        print(
            "❌ 'api' extra not installed. Run: pip install 'sql-identity-resolution[api]'",
            file=sys.stderr,
        )
        return 1

    try:
        import idr_api.main  # noqa: F401
    except ImportError as exc:
        print(
            f"❌ Failed to load 'idr_api': {exc}\n"
            "Ensure the package is installed in your active environment: pip install -e '.[all]'",
            file=sys.stderr,
        )
        return 1

    print(f"🚀 Starting IDR API Server on {args.host}:{args.port}")
    if getattr(args, "open", False):
        import threading
        import webbrowser

        browse_host = "localhost" if args.host in ("0.0.0.0", "127.0.0.1") else args.host
        url = f"http://{browse_host}:{args.port}"
        threading.Timer(1.2, lambda: webbrowser.open(url)).start()

    uvicorn.run(
        "idr_api.main:app",
        host=args.host,
        port=args.port,
        reload=args.reload,
        access_log=not getattr(args, "quiet", False),
    )
    return 0


def handle_ui(args) -> int:
    """Handle ui command (starts server and opens browser by default)."""
    args.open = not getattr(args, "no_browser", False)
    return handle_serve(args)


def handle_mcp(args) -> int:
    """Handle mcp command."""
    try:
        from idr_mcp.server import connect_from_env, mcp
    except ImportError:
        print(
            "❌ 'mcp' extra not installed. Run: pip install 'sql-identity-resolution[mcp]'",
            file=sys.stderr,
        )
        return 1

    # Ensure connection logic runs
    connect_from_env()

    # Run the MCP server
    # FastMCP uses click/typer internals usually, but we can invoke run() directly.
    # If args.transport == 'stdio':
    #     mcp.run(transport='stdio')
    # but FastMCP.run() typically parses CLI args itself.
    # Since we are inside a CLI already, we should manually invoke the desired transport.
    if args.transport == "sse":
        # FastMCP doesn't expose a simple run_sse() public API easily without 'uvicorn',
        # but mcp.run() usually defaults to stdio or parses args.
        # For simplicity, we just call mcp.run() and let it handle stdio (default).
        # If SSE is needed, user might need to run via `uvicorn idr_mcp.server:mcp.sse`.
        print(
            "Note: SSE mode requires running via uvicorn directly: uvicorn idr_mcp.server:mcp.sse_app",
            file=sys.stderr,
        )
        return 1

    # Stdio mode
    mcp.run()
    return 0


def handle_quickstart(args) -> int:
    """Handle quickstart command."""
    from idr_core.quickstart import run_quickstart

    return run_quickstart(
        output=args.output,
        rows=args.rows,
        seed=args.seed,
    )


def handle_demo(args) -> int:
    """Generate demo DuckDB dataset, run IDR, and launch the bundled Explorer UI + /mcp."""
    from idr_core.quickstart import run_quickstart

    rc = run_quickstart(
        output=args.output,
        rows=args.rows,
        seed=args.seed,
    )
    if rc != 0:
        return rc

    args.platform = "duckdb"
    args.db = args.output
    args.project = None
    args.location = "US"
    args.account = None
    args.user = None
    args.password = None
    args.warehouse = None
    args.database = None
    args.schema = "PUBLIC"
    args.role = None
    args.reload = False
    args.open = not getattr(args, "no_browser", False)
    return handle_serve(args)


def handle_doctor(args) -> int:
    """Execute IDR Doctor production readiness diagnostics."""
    adapter = get_adapter(args)
    from idr_core.doctor import CheckStatus, IDRDoctor

    doctor = IDRDoctor(adapter)
    print("=" * 70)
    print(f"🩺  SQL Identity Resolution — Production Doctor ({doctor.platform.upper()})")
    print("=" * 70)

    report = doctor.run_diagnostics(verbose=getattr(args, "verbose", False))

    current_cat = None
    for check in report.checks:
        if check.category != current_cat:
            current_cat = check.category
            print(f"\n[{current_cat}]")

        if check.status == CheckStatus.PASS:
            icon = "✓"
        elif check.status == CheckStatus.WARN:
            icon = "!"
        elif check.status == CheckStatus.INFO:
            icon = "ℹ"
        else:
            icon = "✗"

        print(f"  {icon} {check.name:<32} {check.message}")
        if check.remediation and (check.status in (CheckStatus.WARN, CheckStatus.FAIL) or getattr(args, "verbose", False)):
            for line in check.remediation.split("\n"):
                print(f"    👉 {line}")

    print("\n" + "-" * 70)
    print(f"Status: {report.overall_status.value} ({report.passed_count} passed, {report.warn_count} warnings, {report.fail_count} failed)")
    if report.overall_status == CheckStatus.PASS:
        print(f"🎉 {report.summary}")
        return 0
    elif report.overall_status == CheckStatus.WARN:
        print(f"⚠️  {report.summary}")
        return 0
    else:
        print(f"❌ {report.summary}")
        return 1


def handle_bootstrap(args) -> int:
    """Execute autonomous dataset profiling and YAML manifest generation."""
    import json

    is_json = bool(getattr(args, "json_output", False))
    try:
        adapter = get_adapter(args)
    except Exception as e:
        if is_json:
            print(json.dumps({"status": "error", "error": str(e)}))
        else:
            print(f"Error creating adapter: {e}")
        return 1

    try:
        from idr_core.bootstrap import AutoBootstrapper

        schema = getattr(args, "schema", None)
        tables_arg = getattr(args, "tables", None)
        candidate_tables = [t.strip() for t in tables_arg.split(",")] if tables_arg else None
        bootstrapper = AutoBootstrapper(adapter)

        if is_json:
            with contextlib.redirect_stdout(sys.stderr):
                res = bootstrapper.bootstrap(
                    schema=schema,
                    candidate_tables=candidate_tables,
                    sample_size=getattr(args, "sample_size", 500),
                    output_path=getattr(args, "output", "idr_config.yaml"),
                    apply_to_warehouse=getattr(args, "apply", False),
                )
            print(json.dumps(res, indent=2, default=str))
            return 0 if res.get("status") == "SUCCESS" else 1

        print("=" * 70)
        print("⚡  SQL Identity Resolution — Autonomous Bootstrapper")
        print("=" * 70)

        target_display = f"schema/dataset '{schema}'" if schema else "warehouse catalog"
        print(f"Profiling {target_display} via {getattr(adapter, 'dialect', 'warehouse').upper()}...")

        res = bootstrapper.bootstrap(
            schema=schema,
            candidate_tables=candidate_tables,
            sample_size=getattr(args, "sample_size", 500),
            output_path=getattr(args, "output", "idr_config.yaml"),
            apply_to_warehouse=getattr(args, "apply", False),
        )

        if res["status"] != "SUCCESS":
            print(f"\n❌ Bootstrap halted: {res.get('message', res['status'])}")
            return 1

        print(f"\n✓ Scanned {res['tables_scanned']} candidate tables")
        print(f"✓ Configured {res['sources_configured']} source tables with detected customer identifiers")
        print(f"✓ Synthesized {res['rules_generated']} deterministic matching rules")
        print(f"✓ Generated {res['survivorship_rules']} attribute survivorship rules")
        if res.get("exclusions_discovered"):
            print(f"✓ Discovered {res['exclusions_discovered']} high-frequency poison-pill exclusions")

        print(f"\n📁 Manifest written to: {res['output_path']}")
        if res.get("applied_to_warehouse"):
            print("🚀 Successfully applied configuration directly to idr_meta.* tables!")
        elif res.get("apply_error"):
            print(f"⚠️  Failed to apply to warehouse: {res['apply_error']}")
        else:
            print("💡 Next step: Run 'idr run --dry-run' to preview cluster resolutions.")

        return 0
    finally:
        adapter.close()


def handle_evaluate(args) -> int:
    """Execute entity resolution quality evaluation or stratified audit sampling."""
    adapter = get_adapter(args)
    from idr_core.evaluator import IDREvaluator

    evaluator = IDREvaluator(adapter)
    print("=" * 70)
    print(f"📊  SQL Identity Resolution — Quality Evaluation ({evaluator.dialect_name.upper()})")
    print("=" * 70)

    if getattr(args, "evaluation_config", None):
        import json
        import uuid

        from idr_core.config import sql_to_config
        from idr_core.evaluation_config import EvaluationOptions, acceptance, materialize_labels
        target = "idr_work.eval_labels_" + uuid.uuid4().hex[:12]
        try:
            with open(args.evaluation_config) as file:
                options = EvaluationOptions.model_validate(json.load(file))
            normalized = materialize_labels(adapter, sql_to_config(adapter), options, target)
            result = evaluator.evaluate_ground_truth(**normalized)
            check = acceptance(result, options)
            print(json.dumps({"evaluation": result, "acceptance": check}, default=str, indent=2))
            return 0 if check["status"] == "passed" else 1
        except Exception as exc:
            print(f"Evaluation configuration failed: {exc}")
            return 1
        finally:
            adapter.execute(f"DROP TABLE IF EXISTS {target}")
            adapter.close()

    gt_table = getattr(args, "ground_truth_table", None)
    if gt_table:
        res = evaluator.evaluate_ground_truth(
            ground_truth_table=gt_table,
            entity_key_col=getattr(args, "entity_key_col", "entity_key"),
            truth_id_col=getattr(args, "truth_id_col", "truth_id"),
        )
        if res.get("status") != "SUCCESS":
            print(f"❌ Evaluation failed: {res.get('message')}")
            return 1

        print(f"Evaluated Entities : {res['evaluated_entities']:,}")
        print(f"Predicted Clusters : {res['predicted_clusters']:,}")
        print(f"True Clusters      : {res['true_clusters']:,}")
        print("-" * 70)
        print(f"Pairwise Precision : {format(res['precision'], '.4f') if res['precision'] is not None else 'N/A'}  (TP={res['tp_pairs']:,}, FP={res['fp_pairs']:,})")
        print(f"Pairwise Recall    : {format(res['recall'], '.4f') if res['recall'] is not None else 'N/A'}  (FN={res['fn_pairs']:,})")
        print(f"Pairwise F1 Score  : {format(res['f1'], '.4f') if res['f1'] is not None else 'N/A'}")
        if res.get("top_overmerged_clusters"):
            print(f"\n⚠️  Top Over-Merged Clusters ({len(res['top_overmerged_clusters'])} shown):")
            for c in res["top_overmerged_clusters"][:5]:
                print(f"   - {c['resolved_id']}: {c['distinct_truth_ids']} truth IDs merged across {c['cluster_entities']} rows")
        if res.get("top_split_entities"):
            print(f"\n⚠️  Top Split Entities ({len(res['top_split_entities'])} shown):")
            for s in res["top_split_entities"][:5]:
                print(f"   - {s['truth_id']}: fractured into {s['split_into_clusters']} clusters")
        return 0

    # Unsupervised Stratified Audit Mode
    res = evaluator.audit_quality_and_sample(
        sample_per_stratum=getattr(args, "sample_size", 20),
        persist_sample=not getattr(args, "no_persist", False),
    )
    d = res["distribution"]
    print(f"Total Clusters             : {int(d.get('total_clusters') or 0):,}")
    print(f"Singleton Rate             : {float(d.get('singleton_rate') or 0) * 100:.1f}% ({int(d.get('singleton_clusters') or 0):,} singletons)")
    print(f"Multi-Entity Clusters      : {int(d.get('multi_entity_clusters') or 0):,}")
    print(f"  ├─ Corroborated (2+ keys): {int(d.get('corroborated_clusters') or 0):,}")
    print(f"  ├─ Single-Key Deterministic: {int(d.get('single_key_clusters') or 0):,}")
    print(f"  └─ Low-Confidence Risk     : {int(d.get('low_confidence_risk_clusters') or 0):,}")
    print(f"Avg Multi-Entity Conf      : {d.get('avg_multi_entity_confidence') or 'N/A'}")
    print(f"Edge Evidence Rows         : {int(d.get('edge_evidence_rows') or 0):,}")
    print(f"Near-Miss Singletons Found : {res['near_miss_candidates_found']:,}")
    print("-" * 70)
    print(f"Stratified Audit Samples   : {res['samples_extracted']} pairs extracted ({res['samples_persisted']} saved to idr_out.evaluation_sample)")
    return 0


def handle_plugins_list() -> int:
    """List registered canonicalizers, survivorship strategies, and warehouse adapters."""
    from idr_core.adapters import list_adapters
    from idr_core.canonicalizers import list_canonicalizers
    from idr_core.survivorship import list_survivorship_strategies

    print("Registered IDR Plugins & Extensions")
    print("=" * 50)
    print(f"Adapters ({len(list_adapters())}):")
    for a in list_adapters():
        print(f"  - {a}")
    print(f"\nCanonicalizers ({len(list_canonicalizers())}):")
    for c in list_canonicalizers():
        print(f"  - {c}")
    print(f"\nSurvivorship Strategies ({len(list_survivorship_strategies())}):")
    for s in list_survivorship_strategies():
        print(f"  - {s}")
    return 0


from idr_core.cli_ai import (  # noqa: E402, F401
    _build_llm_client_from_args,
    handle_ai,
    handle_explain,
    handle_triage,
)
from idr_core.cli_stewardship import handle_lenses  # noqa: E402, F401

if __name__ == "__main__":
    sys.exit(main())
