"""Serverless Lakeflow Job entrypoint for SQL Identity Resolution."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Optional

# Add synced bundle root (contains idr_core/, idr_api/, idr_mcp/) to sys.path
BUNDLE_ROOT = Path(__file__).resolve().parents[3]
if str(BUNDLE_ROOT) not in sys.path:
    sys.path.insert(0, str(BUNDLE_ROOT))


def _parse_bool(value: str) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _build_adapter(catalog: Optional[str], warehouse_id: Optional[str]) -> Any:
    from idr_core.adapters.databricks import DatabricksAdapter

    wh_id = (warehouse_id or "").strip()
    if wh_id:
        from databricks import sql as databricks_sql
        from databricks.sdk.core import Config as DatabricksConfig

        cfg = DatabricksConfig()
        host = (cfg.host or os.getenv("DATABRICKS_HOST", "")).replace("https://", "").rstrip("/")
        if not host:
            raise RuntimeError("DATABRICKS_HOST could not be resolved from Databricks SDK Config()")
        conn = databricks_sql.connect(
            server_hostname=host,
            http_path=f"/sql/1.0/warehouses/{wh_id}",
            credentials_provider=lambda: cfg.authenticate,
        )
        return DatabricksAdapter(conn, catalog=catalog or None)

    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    return DatabricksAdapter(spark, catalog=catalog or None)


def _maybe_apply_config(adapter: Any, config_path: Optional[str]) -> bool:
    path_str = (config_path or "").strip()
    if not path_str or not os.path.isfile(path_str):
        return False

    from idr_core.config import apply_config_to_warehouse, load_config
    from idr_core.schema_manager import SchemaManager

    SchemaManager(adapter).ensure_schema()
    raw_config = load_config(path_str)
    apply_config_to_warehouse(adapter, raw_config, record_snapshot=True)
    return True


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run SQL Identity Resolution on Databricks Serverless")
    parser.add_argument("--catalog", default="", help="Unity Catalog name (optional)")
    parser.add_argument("--warehouse-id", default="", help="Serverless SQL Warehouse ID (optional)")
    parser.add_argument("--run-mode", default="INCR", choices=["INCR", "FULL", "incr", "full"])
    parser.add_argument("--config-path", default="", help="Optional path to IDR YAML config")
    parser.add_argument("--max-iters", type=int, default=30)
    parser.add_argument("--emit-activation-delta", default="false")
    parser.add_argument("--emit-profile-provenance", default="false")
    parser.add_argument("--emit-profile-quality", default="false")
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    from idr_core.runner import IDRRunner, RunConfig

    catalog = (args.catalog or "").strip() or None
    adapter = _build_adapter(catalog=catalog, warehouse_id=args.warehouse_id)
    try:
        config_applied = _maybe_apply_config(adapter, args.config_path)
        run_cfg = RunConfig(
            run_mode=args.run_mode.upper(),
            max_iters=args.max_iters,
            emit_activation_delta=_parse_bool(args.emit_activation_delta),
            emit_profile_provenance=_parse_bool(args.emit_profile_provenance),
            emit_profile_quality=_parse_bool(args.emit_profile_quality),
        )
        result = IDRRunner(adapter).run(run_cfg)
        summary = {
            "status": result.status,
            "run_id": getattr(result, "run_id", None),
            "run_mode": run_cfg.run_mode,
            "catalog": catalog,
            "config_applied": config_applied,
            "error_message": getattr(result, "error_message", None),
        }
        print(json.dumps(summary))
        return 0 if result.status == "SUCCESS" else 1
    finally:
        close_fn = getattr(adapter, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
