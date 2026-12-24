"""
Databricks adapter for IDR.

Provides SQL execution capabilities for Databricks using Spark SQL,
supporting both notebook and job execution contexts.
"""

import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

from .base import IDRAdapter


class DatabricksAdapter(IDRAdapter):
    """
    Databricks adapter for IDR using Spark SQL.

    This adapter works with Spark Session in Databricks notebooks
    or Databricks jobs.

    Example (in Databricks notebook):
        adapter = DatabricksAdapter(spark, catalog="my_catalog")
        runner = IDRRunner(adapter)
        result = runner.run()
    """

    def __init__(self, spark_or_conn, catalog: str = None, schema_mapping: Optional[Dict[str, str]] = None):
        """
        Initialize with Spark session OR Databricks SQL Connector.

        Args:
            spark_or_conn: SparkSession OR databricks.sql.Connection
            catalog: Unity Catalog name (optional)
            schema_mapping: Optional mapping for idr_meta/idr_work/idr_out schemas
        """
        self.init_schema_mapping(schema_mapping)
        self.conn_obj = spark_or_conn
        self.catalog = catalog
        self._budget_local = threading.local()

        # Detect mode
        # SparkSession has .sql() returning DataFrame, Connection has .cursor()
        self.is_spark = hasattr(spark_or_conn, "sql") and not hasattr(spark_or_conn, "cursor")

        # Set catalog if provided
        if catalog:
            if self.is_spark:
                self.conn_obj.sql(f"USE CATALOG {catalog}")
            else:
                try:
                    with self.conn_obj.cursor() as cur:
                        cur.execute(f"USE CATALOG {catalog}")
                except Exception:
                    pass

    @property
    def dialect(self) -> str:
        return "databricks"

    @contextmanager
    def query_budget(self, seconds: float, max_bytes_billed: Optional[int] = None):
        """Enforce wall-clock timeout via Spark job-group cancel or SQL cursor cancel."""
        expired = threading.Event()
        deadline = time.monotonic() + seconds
        job_group = f"idr_preview_{uuid.uuid4().hex[:12]}" if self.is_spark else None
        state = {"active_cursor": None}
        self._budget_local.state = state

        if self.is_spark and hasattr(self.conn_obj, "sparkContext"):
            self.conn_obj.sparkContext.setJobGroup(job_group, "IDR profile preview")

        def interrupt():
            expired.set()
            if self.is_spark and hasattr(self.conn_obj, "sparkContext"):
                try:
                    self.conn_obj.sparkContext.cancelJobGroup(job_group)
                except Exception:
                    pass
            else:
                cur = state.get("active_cursor")
                if cur is not None and hasattr(cur, "cancel"):
                    try:
                        cur.cancel()
                    except Exception:
                        pass

        def check():
            if expired.is_set() or time.monotonic() >= deadline:
                raise ValueError(
                    "Profile preview exceeded its time budget; no production outputs were changed"
                )

        timer = threading.Timer(seconds, interrupt)
        timer.daemon = True
        timer.start()
        try:
            yield check
            if expired.is_set():
                raise ValueError(
                    "Profile preview exceeded its time budget; no production outputs were changed"
                )
        except Exception as exc:
            if expired.is_set():
                raise ValueError(
                    "Profile preview exceeded its time budget; no production outputs were changed"
                ) from exc
            raise
        finally:
            timer.cancel()
            timer.join()
            self._budget_local.state = None
            if self.is_spark and hasattr(self.conn_obj, "sparkContext"):
                try:
                    self.conn_obj.sparkContext.clearJobGroup()
                except Exception:
                    pass

    def _run_cursor(self, cur, sql: str, params: Optional[List[Any]] = None) -> None:
        state = getattr(self._budget_local, "state", None)
        if state is not None:
            state["active_cursor"] = cur
        try:
            if params and "?" in sql:
                cur.execute(self._bind_spark_params(sql, params))
            elif params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
        finally:
            if state is not None:
                state["active_cursor"] = None

    def execute(self, sql: str) -> None:
        """Execute a single SQL statement."""
        sql = self._rewrite_schemas(sql)
        if self.is_spark:
            self.conn_obj.sql(sql)
        else:
            with self.conn_obj.cursor() as cur:
                self._run_cursor(cur, sql)

    def execute_script(self, sql: str) -> None:
        """Execute multiple SQL statements separated by semicolons."""
        sql = self._rewrite_schemas(sql)
        for stmt in sql.split(";"):
            stmt = stmt.strip()
            if stmt:
                if self.is_spark:
                    self.conn_obj.sql(stmt)
                else:
                    with self.conn_obj.cursor() as cur:
                        self._run_cursor(cur, stmt)

    @staticmethod
    def _bind_spark_params(sql: str, params: Optional[List[Any]]) -> str:
        """Bind positional '?' parameters safely for Spark SQL execution in a single pass."""
        if not params or "?" not in sql:
            return sql
        out: List[str] = []
        i = 0
        n = len(sql)
        p_idx = 0
        in_single_quote = False
        while i < n:
            ch = sql[i]
            if in_single_quote:
                out.append(ch)
                if ch == "\\" and i + 1 < n:
                    out.append(sql[i + 1])
                    i += 2
                    continue
                if ch == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        out.append("'")
                        i += 2
                        continue
                    in_single_quote = False
                i += 1
                continue
            if ch == "'":
                in_single_quote = True
                out.append(ch)
                i += 1
                continue
            if ch == "?":
                if p_idx >= len(params):
                    raise ValueError("More '?' placeholders than parameters provided.")
                p = params[p_idx]
                p_idx += 1
                if p is None:
                    lit = "NULL"
                elif isinstance(p, bool):
                    lit = "TRUE" if p else "FALSE"
                elif isinstance(p, (int, float)):
                    lit = str(p)
                else:
                    escaped = str(p).replace("\\", "\\\\").replace("'", "''")
                    lit = f"'{escaped}'"
                out.append(lit)
                i += 1
                continue
            out.append(ch)
            i += 1
        if p_idx != len(params):
            raise ValueError(
                f"Parameter count mismatch: received {len(params)} param(s) for {p_idx} placeholder(s)."
            )
        return "".join(out)

    def query(self, sql: str, params: Optional[List[Any]] = None) -> List[Dict[str, Any]]:
        """Execute SQL and return results as list of dicts."""
        sql = self._rewrite_schemas(sql)
        if self.is_spark:
            bound_sql = self._bind_spark_params(sql, params)
            df = self.conn_obj.sql(bound_sql).toPandas()
            df.columns = [str(c).lower() for c in df.columns]
            return df.to_dict("records")
        else:
            with self.conn_obj.cursor() as cur:
                self._run_cursor(cur, sql, params)

                if cur.description:
                    cols = [col[0].lower() for col in cur.description]
                    rows = cur.fetchall()
                    return [dict(zip(cols, row)) for row in rows]
                return []

    def query_one(self, sql: str, params: Optional[List[Any]] = None) -> Any:
        """Execute SQL and return first value of first row."""
        sql = self._rewrite_schemas(sql)
        if self.is_spark:
            bound_sql = self._bind_spark_params(sql, params)
            result = self.conn_obj.sql(bound_sql).collect()
            if result and len(result) > 0:
                return result[0][0]
            return None
        else:
            with self.conn_obj.cursor() as cur:
                self._run_cursor(cur, sql, params)
                result = cur.fetchone()
                return result[0] if result else None

    def table_exists(self, table_fqn: str) -> bool:
        """Check if table exists without triggering TABLE_OR_VIEW_NOT_FOUND errors."""
        table_fqn = self._rewrite_table_fqn(table_fqn)
        clean_fqn = table_fqn.replace("`", "").replace('"', "").strip()
        parts = [p for p in clean_fqn.split(".") if p]
        if len(parts) in (2, 3):
            schema_part = ".".join(parts[:-1])
            table_part = parts[-1].lower()
            try:
                query = f"SHOW TABLES IN {schema_part} LIKE '{table_part}'"
                if self.is_spark:
                    rows = self.conn_obj.sql(query).collect()
                else:
                    with self.conn_obj.cursor() as cur:
                        cur.execute(query)
                        rows = cur.fetchall()
                for row in rows or []:
                    tbl_name = (
                        row["tableName"]
                        if isinstance(row, dict) or hasattr(row, "__getitem__") and not isinstance(row, tuple)
                        else row[1]
                    )
                    if str(tbl_name).lower() == table_part:
                        return True
                return False
            except Exception:
                return False

        try:
            if self.is_spark:
                self.conn_obj.sql(f"DESCRIBE TABLE {table_fqn}")
            else:
                with self.conn_obj.cursor() as cur:
                    cur.execute(f"DESCRIBE TABLE {table_fqn}")
            return True
        except Exception:
            return False

    def _fetch_column_tags(self, rewritten_fqn: str) -> Dict[str, List[str]]:
        """Best-effort fetch of Unity Catalog column_tags for PII/governance awareness."""
        parts = [p.strip().strip("`") for p in rewritten_fqn.split(".") if p.strip()]
        if len(parts) < 2:
            return {}
        tbl_name = parts[-1].replace("'", "''")
        schema_name = parts[-2].replace("'", "''")
        info_tbl = (
            f"{parts[0]}.information_schema.column_tags"
            if len(parts) == 3
            else "information_schema.column_tags"
        )
        tags_by_col: Dict[str, List[str]] = {}
        try:
            rows = self.query(
                f"SELECT column_name, tag_name, tag_value FROM {info_tbl} "
                f"WHERE LOWER(schema_name) = LOWER('{schema_name}') AND LOWER(table_name) = LOWER('{tbl_name}')"
            )
            for row in rows:
                col_n = str(row.get("column_name") or "").strip().lower()
                t_name = str(row.get("tag_name") or "").strip()
                t_val = str(row.get("tag_value") or "").strip()
                if col_n and t_name:
                    lbl = f"{t_name}={t_val}" if t_val else t_name
                    tags_by_col.setdefault(col_n, []).append(lbl)
        except Exception:
            return {}
        return tags_by_col

    def get_table_columns(self, table_fqn: str) -> List[Dict[str, Any]]:
        """Get column names, types, and optional Unity Catalog comments/tags for a table (lowercase)."""
        from ..config import validate_fqn

        # DESCRIBE returns col_name (0), data_type (1), comment (2)
        validate_fqn(table_fqn, "table_fqn")
        table_fqn = self._rewrite_table_fqn(table_fqn)
        if self.is_spark:
            result = self.conn_obj.sql(f"DESCRIBE TABLE {table_fqn}").collect()
        else:
            with self.conn_obj.cursor() as cur:
                cur.execute(f"DESCRIBE TABLE {table_fqn}")
                result = cur.fetchall()
        col_tags = self._fetch_column_tags(table_fqn) if result else {}
        columns: List[Dict[str, Any]] = []
        for row in result:
            col_name = row[0]
            if col_name and not col_name.startswith("#"):
                cname = col_name.lower()
                entry: Dict[str, Any] = {"name": cname, "type": row[1]}
                if len(row) > 2 and isinstance(row[2], str) and row[2].strip():
                    entry["description"] = row[2].strip()[:200]
                if cname in col_tags:
                    entry["tags"] = col_tags[cname]
                columns.append(entry)
        return columns

    def get_table_description(self, table_fqn: str) -> Optional[str]:
        """Best-effort fetch of Unity Catalog table comment from information_schema.tables."""
        from ..config import validate_fqn

        validate_fqn(table_fqn, "table_fqn")
        cache = getattr(self, "_table_descriptions", None)
        if cache is None:
            cache = {}
            self._table_descriptions = cache
        if table_fqn in cache:
            return cache[table_fqn]
        rewritten = self._rewrite_table_fqn(table_fqn)
        parts = [p.strip().strip("`") for p in rewritten.split(".") if p.strip()]
        if len(parts) < 2:
            return None
        tbl_name = parts[-1].replace("'", "''")
        schema_name = parts[-2].replace("'", "''")
        info_tbl = (
            f"{parts[0]}.information_schema.tables"
            if len(parts) == 3
            else "information_schema.tables"
        )
        try:
            rows = self.query(
                f"SELECT comment FROM {info_tbl} "
                f"WHERE LOWER(table_schema) = LOWER('{schema_name}') AND LOWER(table_name) = LOWER('{tbl_name}') LIMIT 1"
            )
            if rows:
                comment = rows[0].get("comment")
                if isinstance(comment, str) and comment.strip():
                    cache[table_fqn] = comment.strip()[:240]
                    return cache[table_fqn]
        except Exception:
            pass
        return None

    def list_schemas(self) -> List[str]:
        """List available schemas/databases in the active catalog."""
        schemas = []
        queries = []
        if self.catalog:
            queries.append(f"SHOW SCHEMAS IN {self.catalog}")
        queries.append("SHOW SCHEMAS")

        for query in queries:
            try:
                if self.is_spark:
                    rows = self.conn_obj.sql(query).collect()
                    schemas = [r[0] for r in rows if r[0]]
                else:
                    with self.conn_obj.cursor() as cur:
                        cur.execute(query)
                        rows = cur.fetchall()
                        schemas = [r[0] for r in rows if r[0]]
                if schemas:
                    break
            except Exception:
                continue

        return schemas

    def list_tables(self, schema: Optional[str] = None) -> List[str]:
        """List tables in a schema, or across user schemas if schema is None."""
        import re

        target_schemas = []
        if schema:
            schema = self.schema_mapping.get(schema.lower(), schema)
            if not re.match(r"^[a-zA-Z0-9_\.]+$", schema):
                raise ValueError(
                    f"Invalid schema name: {schema} (Only alphanumeric, underscore, dot allowed)"
                )
            target_schemas.append(schema)
            # Also try qualifying with catalog if not already qualified
            if self.catalog and "." not in schema:
                target_schemas.append(f"{self.catalog}.{schema}")
        else:
            found = self.list_schemas()
            excluded_schemas = {
                "information_schema",
                "sys",
                "idr_meta",
                "idr_work",
                "idr_out",
                *{v.lower() for v in self.schema_mapping.values()},
            }
            target_schemas = [s for s in found if s.lower() not in excluded_schemas]
            if not target_schemas:
                target_schemas = ["default"]

        all_tables = []
        seen = set()

        for s in target_schemas:
            query = f"SHOW TABLES IN {s}"
            try:
                if self.is_spark:
                    result = self.conn_obj.sql(query).collect()
                    for row in result:
                        tbl = f"{row['database']}.{row['tableName']}"
                        if tbl not in seen:
                            seen.add(tbl)
                            all_tables.append(tbl)
                else:
                    with self.conn_obj.cursor() as cur:
                        cur.execute(query)
                        result = cur.fetchall()
                        for row in result:
                            tbl = f"{row[0]}.{row[1]}"
                            if tbl not in seen:
                                seen.add(tbl)
                                all_tables.append(tbl)
            except Exception:
                continue

        return all_tables

    def close(self) -> None:
        """No-op - Spark session lifecycle managed by Databricks."""
        pass
