"""
DuckDB adapter for IDR.

Provides SQL execution capabilities for DuckDB databases,
supporting both file-based and in-memory databases.
"""

import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

import duckdb

from .base import IDRAdapter


class DuckDBAdapter(IDRAdapter):
    """
    DuckDB-specific adapter for IDR.

    Example:
        adapter = DuckDBAdapter("my_database.duckdb")
        # or for in-memory:
        adapter = DuckDBAdapter(":memory:")
    """

    def __init__(self, db_path_or_conn: Any, schema_mapping: Optional[Dict[str, str]] = None):
        """
        Initialize DuckDB connection.

        Args:
            db_path_or_conn: Path to DuckDB file (str) or existing connection object
            schema_mapping: Optional mapping for idr_meta/idr_work/idr_out schemas
        """
        self._lock = threading.RLock()
        self.init_schema_mapping(schema_mapping)
        if isinstance(db_path_or_conn, str):
            self.db_path = db_path_or_conn
            self.conn = duckdb.connect(db_path_or_conn)
        else:
            self.db_path = ":existing_connection:"
            self.conn = db_path_or_conn

    @property
    def dialect(self) -> str:
        return "duckdb"

    def execute(self, sql: str) -> None:
        """Execute a single SQL statement."""
        sql = self._rewrite_schemas(sql)
        with self._lock:
            self.conn.execute(sql)

    def execute_script(self, sql: str) -> None:
        """Execute multiple SQL statements separated by semicolons."""
        # DuckDB handles multi-statement scripts directly
        sql = self._rewrite_schemas(sql)
        with self._lock:
            for stmt in sql.split(";"):
                stmt = stmt.strip()
                if stmt:
                    self.conn.execute(stmt)

    def query(self, sql: str, params: Optional[List[Any]] = None) -> List[Dict[str, Any]]:
        """Execute SQL and return results as list of dicts."""
        sql = self._rewrite_schemas(sql)
        with self._lock:
            if params:
                cursor = self.conn.execute(sql, params)
            else:
                cursor = self.conn.execute(sql)

            # Use DB-API style row/column extraction to avoid hard dependency on
            # pandas/numpy for core query behavior.
            rows = cursor.fetchall()
            columns = [col[0] for col in (cursor.description or [])]
            return [dict(zip(columns, row)) for row in rows]

    def query_one(self, sql: str, params: Optional[List[Any]] = None) -> Any:
        """Execute SQL and return first value of first row."""
        sql = self._rewrite_schemas(sql)
        with self._lock:
            if params:
                result = self.conn.execute(sql, params).fetchone()
            else:
                result = self.conn.execute(sql).fetchone()
            return result[0] if result else None

    def table_exists(self, table_fqn: str) -> bool:
        """Check if table exists."""
        table_fqn = self._rewrite_table_fqn(table_fqn)
        with self._lock:
            try:
                self.conn.execute(f"SELECT 1 FROM {table_fqn} LIMIT 0")
                return True
            except duckdb.CatalogException:
                return False
            except Exception:
                return False

    @staticmethod
    def _split_fqn(table_fqn: str) -> tuple[Optional[str], str]:
        parts = [p.strip().strip('"').strip("`").lower() for p in table_fqn.split(".") if p.strip()]
        if len(parts) >= 2:
            return parts[-2], parts[-1]
        return None, (parts[0] if parts else table_fqn.lower())

    def get_table_columns(self, table_fqn: str) -> List[Dict[str, Any]]:
        """Get column names, types, PK metadata, and catalog comments for a table (lowercase)."""
        from ..config import validate_fqn

        # DESCRIBE returns: column_name (0), column_type (1), null (2), key (3), default (4), extra (5)
        validate_fqn(table_fqn, "table_fqn")
        table_fqn = self._rewrite_table_fqn(table_fqn)
        schema_name, table_name = self._split_fqn(table_fqn)
        with self._lock:
            result = self.conn.execute(f"DESCRIBE {table_fqn}").fetchall()
            comments: Dict[str, str] = {}
            try:
                if schema_name:
                    crows = self.conn.execute(
                        "SELECT LOWER(column_name), comment FROM duckdb_columns() "
                        "WHERE LOWER(schema_name) = ? AND LOWER(table_name) = ? AND comment IS NOT NULL",
                        [schema_name, table_name],
                    ).fetchall()
                else:
                    crows = self.conn.execute(
                        "SELECT LOWER(column_name), comment FROM duckdb_columns() "
                        "WHERE LOWER(table_name) = ? AND comment IS NOT NULL",
                        [table_name],
                    ).fetchall()
                for cname, comment in crows:
                    if isinstance(comment, str) and comment.strip():
                        comments[str(cname).lower()] = comment.strip()[:200]
            except Exception:
                pass
            cols: List[Dict[str, Any]] = []
            for row in result:
                cname = row[0].lower()
                entry: Dict[str, Any] = {"name": cname, "type": row[1]}
                if len(row) > 3 and isinstance(row[3], str) and "PRI" in row[3].upper():
                    entry["is_pk"] = True
                if cname in comments:
                    entry["description"] = comments[cname]
                cols.append(entry)
            return cols

    def get_table_description(self, table_fqn: str) -> Optional[str]:
        """Return optional COMMENT ON TABLE description from DuckDB catalog."""
        from ..config import validate_fqn

        validate_fqn(table_fqn, "table_fqn")
        table_fqn = self._rewrite_table_fqn(table_fqn)
        schema_name, table_name = self._split_fqn(table_fqn)
        with self._lock:
            try:
                if schema_name:
                    row = self.conn.execute(
                        "SELECT comment FROM duckdb_tables() "
                        "WHERE LOWER(schema_name) = ? AND LOWER(table_name) = ? AND comment IS NOT NULL LIMIT 1",
                        [schema_name, table_name],
                    ).fetchone()
                else:
                    row = self.conn.execute(
                        "SELECT comment FROM duckdb_tables() "
                        "WHERE LOWER(table_name) = ? AND comment IS NOT NULL LIMIT 1",
                        [table_name],
                    ).fetchone()
                if row and isinstance(row[0], str) and row[0].strip():
                    return row[0].strip()[:240]
            except Exception:
                pass
        return None

    def list_tables(self, schema: Optional[str] = None) -> List[str]:
        """List tables in a schema."""
        if schema:
            schema = self.schema_mapping.get(schema.lower(), schema)
            # parameterized query to prevent injection
            query = "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema = ?"
            params = [schema]
        else:
            query = "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema NOT IN ('information_schema', 'pg_catalog')"
            params = []

        with self._lock:
            result = self.conn.execute(query, params).fetchall()
            return [f"{row[0]}.{row[1]}" for row in result]

    @contextmanager
    def query_budget(self, seconds: float, max_bytes_billed: Optional[int] = None):
        """Enforce a wall-clock timeout using DuckDB connection interruption under the adapter lock."""
        with self._lock:
            expired = threading.Event()

            def interrupt():
                expired.set()
                self.conn.interrupt()

            deadline = time.monotonic() + seconds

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
                    raise ValueError("Profile preview exceeded its time budget")
            except Exception as exc:
                if expired.is_set():
                    raise ValueError(
                        "Profile preview exceeded its time budget; no production outputs were changed"
                    ) from exc
                raise
            finally:
                timer.cancel()
                timer.join()

    def close(self) -> None:
        """Close database connection."""
        with self._lock:
            if self.conn:
                self.conn.close()
                self.conn = None
