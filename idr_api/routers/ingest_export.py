"""FastAPI router for drag-and-drop CSV/Parquet ingest and 1-click Golden exports."""

from __future__ import annotations

import csv
import io
import os
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import StreamingResponse

from idr_core.io_handlers import (
    ALLOWED_INGEST_EXTENSIONS,
    build_export_sql,
    ingest_file_to_duckdb,
    resolve_export_table,
    sanitize_table_name,
)
from idr_core.pii_governance import mask_pii_payload

from ..dependencies import get_current_user, get_manager, get_user_key, require_write_access

router = APIRouter(tags=["ingest-export"])

_DEFAULT_MAX_MB = 50


def _max_upload_bytes() -> int:
    try:
        mb = int(os.getenv("IDR_MAX_UPLOAD_MB", str(_DEFAULT_MAX_MB)))
    except ValueError:
        mb = _DEFAULT_MAX_MB
    return max(1, mb) * 1024 * 1024


def _should_mask_pii() -> bool:
    return os.getenv("IDR_PII_ACCESS", "masked").strip().lower() != "full"


@router.post("/api/ingest/upload")
async def upload_data_file(
    file: UploadFile = File(...),
    table_name: Optional[str] = Form(default=None),
    schema_name: str = Form(default="raw"),
    current_user: Dict[str, Any] = Depends(require_write_access),
):
    """
    Upload a CSV, TSV, Parquet, or JSON file into a local DuckDB workspace.

    If the session is not yet connected, automatically creates/opens a local DuckDB
    workspace (`IDR_DATABASE` or `./idr_workspace.duckdb`) for zero-setup SMB onboarding.
    """
    filename = file.filename or "uploaded_data.csv"
    ext = Path(filename).suffix.lower()
    if ext not in ALLOWED_INGEST_EXTENSIONS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported file extension '{ext}'. Allowed: {', '.join(sorted(ALLOWED_INGEST_EXTENSIONS))}",
        )

    mgr = get_manager()
    user_key = get_user_key(current_user)
    adapter = mgr.get_adapter_for_user(user_key)
    auto_connected = False

    if adapter is None:
        from idr_core.adapters.duckdb import DuckDBAdapter

        db_path = os.getenv("IDR_DATABASE") or os.getenv("IDR_DB_PATH") or "idr_workspace.duckdb"
        adapter = DuckDBAdapter(db_path)
        mgr.set_adapter_for_user(user_key, adapter, {"platform": "duckdb", "database": db_path})
        auto_connected = True
    elif getattr(adapter, "dialect", "") != "duckdb":
        raise HTTPException(
            status_code=400,
            detail=(
                "Drag-and-drop file upload is available on local DuckDB workspaces. "
                "For cloud warehouses or PostgreSQL, load tables directly into your database."
            ),
        )

    max_bytes = _max_upload_bytes()
    total_read = 0
    tmp_path: Optional[Path] = None
    try:
        with tempfile.NamedTemporaryFile(suffix=ext, delete=False) as tmp:
            tmp_path = Path(tmp.name)
            while True:
                chunk = await file.read(1024 * 1024)
                if not chunk:
                    break
                total_read += len(chunk)
                if total_read > max_bytes:
                    raise HTTPException(
                        status_code=413,
                        detail=f"File exceeds max upload limit ({max_bytes // (1024 * 1024)} MB).",
                    )
                tmp.write(chunk)

        target_tbl = sanitize_table_name(table_name or filename)
        result = ingest_file_to_duckdb(
            adapter,
            tmp_path,
            table_name=target_tbl,
            schema=schema_name or "raw",
        )
        result["source_file"] = filename
        result["auto_connected_duckdb"] = auto_connected
        return result
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    finally:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


@router.get("/api/export/golden")
def export_golden(
    format: str = Query(default="csv", pattern="^(csv|parquet)$"),
    table: str = Query(default="golden_profiles"),
    lens_id: Optional[str] = Query(default=None),
    conflicts_only: bool = Query(default=False),
    limit: Optional[int] = Query(default=None, ge=1, le=500000),
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Download resolved Golden Profiles, membership, or clusters as CSV (or Parquet on DuckDB)."""
    mgr = get_manager()
    user_key = get_user_key(current_user)
    adapter = mgr.get_adapter_for_user(user_key)
    if adapter is None:
        raise HTTPException(status_code=503, detail="Database not connected")

    try:
        table_fqn = resolve_export_table(table, lens_id=lens_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if not adapter.table_exists(table_fqn):
        raise HTTPException(
            status_code=404,
            detail=f"Table '{table_fqn}' not found. Run the identity resolution pipeline first.",
        )

    sql = build_export_sql(adapter, table_fqn, conflicts_only=conflicts_only, limit=limit)
    download_name = table_fqn.split(".")[-1]

    if format == "parquet":
        if getattr(adapter, "dialect", "") != "duckdb":
            raise HTTPException(
                status_code=400,
                detail="Parquet download is supported on DuckDB workspaces; use format=csv otherwise.",
            )
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
            tmp_pq = Path(tmp.name)
        try:
            esc = str(tmp_pq).replace("'", "''")
            adapter.execute(f"COPY ({sql}) TO '{esc}' (FORMAT PARQUET)")
            data = tmp_pq.read_bytes()
        finally:
            if tmp_pq.exists():
                tmp_pq.unlink()
        return StreamingResponse(
            io.BytesIO(data),
            media_type="application/octet-stream",
            headers={"Content-Disposition": f'attachment; filename="{download_name}.parquet"'},
        )

    rows = adapter.query(sql)
    mask_pii = _should_mask_pii()
    fieldnames = (
        list(rows[0].keys())
        if rows
        else [c["name"] for c in adapter.get_table_columns(table_fqn)]
    )

    def _csv_iter():
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames)
        writer.writeheader()
        yield buf.getvalue()
        buf.seek(0)
        buf.truncate(0)
        for row in rows:
            out_row = {
                k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()
            }
            if mask_pii:
                out_row = mask_pii_payload(out_row)
            writer.writerow(out_row)
            yield buf.getvalue()
            buf.seek(0)
            buf.truncate(0)

    return StreamingResponse(
        _csv_iter(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{download_name}.csv"'},
    )
