"""File ingest (CSV/TSV/Parquet/JSON into DuckDB) and portable Golden export helpers."""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

from .config.validators import validate_fqn, validate_identifier

ALLOWED_INGEST_EXTENSIONS = frozenset({".csv", ".tsv", ".parquet", ".json", ".ndjson", ".jsonl"})

_IDENTIFIER_HINTS: List[tuple[str, re.Pattern[str]]] = [
    ("EMAIL", re.compile(r"(^|_)e?_?mail($|_)", re.IGNORECASE)),
    ("PHONE", re.compile(r"(^|_)(phone|mobile|tel|cell|sms)($|_)", re.IGNORECASE)),
    ("SSN", re.compile(r"(^|_)(ssn|tax_?id|tin|national_?id)($|_)", re.IGNORECASE)),
    ("FIRST_NAME", re.compile(r"(^|_)(first_?name|given_?name|fname)($|_)", re.IGNORECASE)),
    ("LAST_NAME", re.compile(r"(^|_)(last_?name|surname|family_?name|lname)($|_)", re.IGNORECASE)),
    ("DOB", re.compile(r"(^|_)(dob|date_?of_?birth|birth_?date)($|_)", re.IGNORECASE)),
    ("POSTCODE", re.compile(r"(^|_)(zip|postal|postcode)($|_)", re.IGNORECASE)),
    ("ACCOUNT_ID", re.compile(r"(^|_)(account_?id|customer_?id|user_?id|stripe_?id)($|_)", re.IGNORECASE)),
]


def sanitize_table_name(filename: str) -> str:
    """Derive a safe SQL table identifier from an uploaded filename."""
    stem = Path(filename).stem.lower()
    cleaned = re.sub(r"[^a-z0-9_]+", "_", stem).strip("_")
    cleaned = re.sub(r"_+", "_", cleaned) or "uploaded_data"
    if cleaned[0].isdigit():
        cleaned = f"t_{cleaned}"
    return validate_identifier(cleaned[:63], "table_name")


def _detect_identifier_hints(columns: Sequence[Dict[str, Any]]) -> List[Dict[str, str]]:
    hints: List[Dict[str, str]] = []
    for col in columns:
        name = str(col.get("name") or "")
        for id_type, pat in _IDENTIFIER_HINTS:
            if pat.search(name):
                hints.append({"column": name, "identifier_type": id_type})
                break
    return hints


def ingest_file_to_duckdb(
    adapter: Any,
    file_path: Path,
    table_name: Optional[str] = None,
    schema: str = "raw",
) -> Dict[str, Any]:
    """Load a local CSV/TSV/Parquet/JSON file into DuckDB `{schema}.{table_name}`."""
    if getattr(adapter, "dialect", "") != "duckdb":
        raise ValueError(
            "Direct file ingest is supported on local DuckDB workspaces. "
            "Load files into your cloud warehouse or PostgreSQL instance directly."
        )
    p = Path(file_path).expanduser().resolve()
    if not p.is_file():
        raise FileNotFoundError(f"Input file not found: {p}")
    ext = p.suffix.lower()
    if ext not in ALLOWED_INGEST_EXTENSIONS:
        raise ValueError(
            f"Unsupported file type '{ext}'. Allowed: {', '.join(sorted(ALLOWED_INGEST_EXTENSIONS))}"
        )

    safe_schema = validate_identifier(schema.strip(), "schema")
    safe_table = validate_identifier(
        table_name.strip() if table_name else sanitize_table_name(p.name),
        "table_name",
    )
    esc_path = str(p).replace("'", "''")
    if ext == ".parquet":
        reader = f"read_parquet('{esc_path}')"
    elif ext == ".tsv":
        reader = f"read_csv_auto('{esc_path}', delim='\\t')"
    elif ext in (".json", ".ndjson", ".jsonl"):
        reader = f"read_json_auto('{esc_path}')"
    else:
        reader = f"read_csv_auto('{esc_path}')"

    fqn = f"{safe_schema}.{safe_table}"
    adapter.execute(f"CREATE SCHEMA IF NOT EXISTS {safe_schema}")
    adapter.execute(f"CREATE OR REPLACE TABLE {fqn} AS SELECT * FROM {reader}")

    cols = adapter.get_table_columns(fqn)
    col_names_lower = {str(c.get("name") or "").lower() for c in cols}
    if "updated_at" not in col_names_lower:
        adapter.execute(f"ALTER TABLE {fqn} ADD COLUMN updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP")
        cols = adapter.get_table_columns(fqn)

    row_count = int(adapter.query_one(f"SELECT COUNT(*) FROM {fqn}") or 0)
    return {
        "table": fqn,
        "schema": safe_schema,
        "table_name": safe_table,
        "source_file": p.name,
        "row_count": row_count,
        "columns": cols,
        "detected_identifiers": _detect_identifier_hints(cols),
    }


def resolve_export_table(table: str = "golden_profiles", lens_id: Optional[str] = None) -> str:
    """Map a friendly export alias or FQN to a validated `idr_out.*` table FQN."""
    raw = str(table or "golden_profiles").strip()
    low = raw.lower()
    if lens_id and low in ("golden_profiles", "golden", "profiles"):
        lid = validate_identifier(lens_id.strip(), "lens_id")
        return f"idr_out.golden_profiles_{lid}"
    aliases = {
        "golden": "idr_out.golden_profiles",
        "golden_profiles": "idr_out.golden_profiles",
        "profiles": "idr_out.golden_profiles",
        "membership": "idr_out.identity_resolved_membership_current",
        "clusters": "idr_out.identity_clusters_current",
        "edges": "idr_out.identity_edges_current",
    }
    return aliases.get(low, validate_fqn(raw, "table"))


def build_export_sql(
    adapter: Any,
    table_fqn: str,
    *,
    conflicts_only: bool = False,
    limit: Optional[int] = None,
) -> str:
    """Build portable SELECT query for exporting golden profiles or memberships."""
    safe_fqn = validate_fqn(table_fqn, "table_fqn")
    sql = f"SELECT t.* FROM {safe_fqn} t"
    if conflicts_only and safe_fqn.endswith("golden_profiles") and adapter.table_exists(
        "idr_out.golden_profile_quality"
    ):
        sql = (
            f"SELECT t.* FROM {safe_fqn} t "
            "JOIN idr_out.golden_profile_quality q ON t.resolved_id = q.resolved_id "
            "WHERE q.has_conflicts = TRUE"
        )
    if limit is not None and int(limit) > 0:
        sql += f" LIMIT {int(limit)}"
    return sql


def export_table_to_file(
    adapter: Any,
    output_path: Path,
    *,
    table: str = "golden_profiles",
    lens_id: Optional[str] = None,
    fmt: Optional[str] = None,
    conflicts_only: bool = False,
    limit: Optional[int] = None,
) -> Dict[str, Any]:
    """Export an IDR output table to CSV or Parquet (portable across all 5 dialects)."""
    out_p = Path(output_path).expanduser().resolve()
    out_p.parent.mkdir(parents=True, exist_ok=True)
    eff_fmt = (fmt or out_p.suffix.lstrip(".") or "csv").strip().lower()
    if eff_fmt not in ("csv", "parquet"):
        raise ValueError(f"Unsupported export format '{eff_fmt}'. Use 'csv' or 'parquet'.")

    table_fqn = resolve_export_table(table, lens_id=lens_id)
    if not adapter.table_exists(table_fqn):
        raise FileNotFoundError(f"Output table '{table_fqn}' does not exist yet. Run `idr run` first.")
    sql = build_export_sql(adapter, table_fqn, conflicts_only=conflicts_only, limit=limit)

    if eff_fmt == "parquet":
        if getattr(adapter, "dialect", "") == "duckdb":
            esc_out = str(out_p).replace("'", "''")
            adapter.execute(f"COPY ({sql}) TO '{esc_out}' (FORMAT PARQUET)")
            count_sql = f"SELECT COUNT(*) FROM ({sql}) _cnt"
            rows_exported = int(adapter.query_one(count_sql) or 0)
            return {
                "output": str(out_p),
                "table": table_fqn,
                "format": "parquet",
                "rows_exported": rows_exported,
            }
        raise ValueError("Parquet file export is supported directly on DuckDB; use `--format csv` for remote warehouses.")

    rows = adapter.query(sql)
    if rows:
        fieldnames = list(rows[0].keys())
    else:
        fieldnames = [c["name"] for c in adapter.get_table_columns(table_fqn)]

    with out_p.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            clean = {
                k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()
            }
            writer.writerow(clean)

    return {
        "output": str(out_p),
        "table": table_fqn,
        "format": "csv",
        "rows_exported": len(rows),
    }


def handle_ingest(args: Any, get_adapter_fn: Callable[[Any], Any]) -> int:
    """CLI handler for `idr ingest <files...> [--schema raw] [--db ...] [--bootstrap] [--run]`."""
    from .adapters.duckdb import DuckDBAdapter
    from .bootstrap import AutoBootstrapper
    from .runner import IDRRunner, RunConfig
    from .schema_manager import SchemaManager

    db_path = getattr(args, "db", None)
    if not db_path and not getattr(args, "platform", None):
        args.db = "idr_workspace.duckdb"
        args.platform = "duckdb"

    adapter = get_adapter_fn(args) if getattr(args, "platform", "duckdb") != "duckdb" else DuckDBAdapter(
        args.db or "idr_workspace.duckdb"
    )
    try:
        schema = getattr(args, "schema", "raw") or "raw"
        table_override = getattr(args, "table", None)
        files = list(getattr(args, "files", None) or [])
        if table_override and len(files) > 1:
            raise ValueError("--table can only be used when ingesting a single file.")
        results = [
            ingest_file_to_duckdb(adapter, Path(fp), table_name=table_override, schema=schema)
            for fp in files
        ]
        summary: Dict[str, Any] = {"ingested": results}

        if getattr(args, "bootstrap", False) or getattr(args, "run", False):
            SchemaManager(adapter).initialize(reset=False)
            boot = AutoBootstrapper(adapter).bootstrap(
                schema=schema,
                candidate_tables=[r["table"] for r in results],
                output_path=str(Path(getattr(args, "db", None) or "idr_workspace.duckdb").with_suffix(".idr_config.yaml")),
                apply_to_warehouse=True,
            )
            if boot.get("status") != "SUCCESS":
                raise RuntimeError(f"Auto-bootstrap failed: {boot.get('message') or boot.get('status')}")
            summary["bootstrapped_sources"] = boot.get("sources_configured", 0)
            summary["bootstrapped_rules"] = boot.get("rules_generated", 0)

        if getattr(args, "run", False):
            run_res = IDRRunner(adapter).run(
                RunConfig(run_mode="FULL", emit_profile_provenance=True, emit_profile_quality=True)
            )
            summary["run_id"] = run_res.run_id
            summary["status"] = run_res.status
            summary["entities_processed"] = run_res.entities_processed
            summary["clusters_resolved"] = run_res.clusters_resolved

        if getattr(args, "json_output", False):
            print(json.dumps(summary, indent=2, default=str))
        else:
            for item in results:
                print(f"✓ Ingested {item['source_file']} -> {item['table']} ({item['row_count']:,} rows)")
            if "run_id" in summary:
                print(f"✓ Run {summary['run_id']}: {summary['status']} ({summary['clusters_resolved']:,} clusters)")
        return 0
    finally:
        adapter.close()


def handle_export(args: Any, get_adapter_fn: Callable[[Any], Any]) -> int:
    """CLI handler for `idr export --out golden.csv [--table ...] [--lens ...] [--conflicts-only]`."""
    adapter = get_adapter_fn(args)
    try:
        res = export_table_to_file(
            adapter,
            Path(args.out),
            table=getattr(args, "table", "golden_profiles"),
            lens_id=getattr(args, "lens", None),
            fmt=getattr(args, "format", None),
            conflicts_only=bool(getattr(args, "conflicts_only", False)),
            limit=getattr(args, "limit", None),
        )
        if getattr(args, "json_output", False):
            print(json.dumps(res, indent=2, default=str))
        else:
            print(f"✓ Exported {res['rows_exported']:,} rows from {res['table']} -> {res['output']}")
        return 0
    finally:
        adapter.close()
