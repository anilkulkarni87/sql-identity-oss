"""PostgreSQL / Supabase / Neon / RDS / Lakebase adapter for IDR (5th dialect)."""

from __future__ import annotations

import os
import re
import threading
import time
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus, urlencode

from .base import IDRAdapter

_CREATE_OR_REPLACE_RE = re.compile(
    r"^\s*CREATE\s+OR\s+REPLACE\s+(?P<temp>TEMP(?:ORARY)?\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?P<fqn>[A-Za-z0-9_.\"]+)\s+(?P<rest>[\s\S]+)$",
    re.IGNORECASE,
)


def _import_psycopg():
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "Install PostgreSQL adapter support with: "
            "pip install 'sql-identity-resolution[postgres]'"
        ) from exc
    return psycopg


def build_postgres_dsn(params: Optional[Dict[str, Any]] = None) -> str:
    """Resolve a PostgreSQL DSN from request params or `IDR_POSTGRES_DSN`/`DATABASE_URL`."""
    p = params or {}
    direct = (
        p.get("dsn")
        or p.get("connection_string")
        or os.environ.get("IDR_POSTGRES_DSN")
        or os.environ.get("DATABASE_URL")
    )
    if direct and str(direct).strip():
        return str(direct).strip()

    host = str(p.get("host") or os.environ.get("PGHOST") or "").strip()
    dbname = str(p.get("database") or p.get("sf_database") or os.environ.get("PGDATABASE") or "").strip()
    user = str(p.get("user") or os.environ.get("PGUSER") or "").strip()
    password = str(p.get("password") or os.environ.get("PGPASSWORD") or "")
    port = int(p.get("port") or os.environ.get("PGPORT") or 5432)
    sslmode = str(p.get("sslmode") or os.environ.get("PGSSLMODE") or "").strip()

    if not host or not dbname:
        raise ValueError(
            "PostgreSQL connection requires a DSN (`--dsn` / `IDR_POSTGRES_DSN` / `DATABASE_URL`) "
            "or `host` + `database`."
        )
    auth = ""
    if user:
        auth = f"{quote_plus(user)}:{quote_plus(password)}@" if password else f"{quote_plus(user)}@"
    qs = f"?{urlencode({'sslmode': sslmode})}" if sslmode else ""
    return f"postgresql://{auth}{host}:{port}/{quote_plus(dbname)}{qs}"


def rewrite_create_or_replace(sql: str) -> List[str]:
    """Rewrite PostgreSQL-unsupported `CREATE OR REPLACE TABLE` into DROP + CREATE."""
    stripped = sql.strip().rstrip(";").strip()
    match = _CREATE_OR_REPLACE_RE.match(stripped)
    if not match:
        return [stripped] if stripped else []
    temp_kw = "TEMP " if match.group("temp") else ""
    fqn = match.group("fqn")
    rest = match.group("rest")
    return [f"DROP TABLE IF EXISTS {fqn}", f"CREATE {temp_kw}TABLE {fqn} {rest}"]


def translate_qmark_params(sql: str) -> str:
    """Convert unquoted `?` parameter placeholders to psycopg `%s` placeholders."""
    out: List[str] = []
    in_single = False
    in_double = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'" and not in_double:
            out.append(ch)
            if in_single and i + 1 < n and sql[i + 1] == "'":
                out.append("'")
                i += 2
                continue
            in_single = not in_single
        elif ch == '"' and not in_single:
            out.append(ch)
            in_double = not in_double
        elif ch == "?" and not in_single and not in_double:
            out.append("%s")
        elif ch == "%":
            out.append("%%")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def _split_sql_statements(script: str) -> List[str]:
    """Split a SQL script on semicolons outside string literals."""
    stmts: List[str] = []
    buf: List[str] = []
    in_single = False
    i = 0
    n = len(script)
    while i < n:
        ch = script[i]
        if ch == "'":
            buf.append(ch)
            if in_single and i + 1 < n and script[i + 1] == "'":
                buf.append("'")
                i += 2
                continue
            in_single = not in_single
        elif ch == ";" and not in_single:
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf.clear()
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


class PostgresAdapter(IDRAdapter):
    """
    PostgreSQL-native adapter supporting PostgreSQL 14+, Supabase, Neon, AWS RDS,
    Cloud SQL, and Databricks Lakebase as a primary IDR warehouse.
    """

    def __init__(
        self,
        dsn_or_conn: Any = None,
        schema_mapping: Optional[Dict[str, str]] = None,
    ) -> None:
        self._lock = threading.RLock()
        self.init_schema_mapping(schema_mapping)
        self._owns_conn = False
        self._dsn: Optional[str] = None
        if dsn_or_conn is None or isinstance(dsn_or_conn, str):
            psycopg = _import_psycopg()
            self._dsn = build_postgres_dsn({"dsn": dsn_or_conn} if dsn_or_conn else None)
            self.conn = psycopg.connect(self._dsn)
            self._owns_conn = True
        else:
            self.conn = dsn_or_conn

    @property
    def dialect(self) -> str:
        return "postgres"

    def _ensure_conn(self) -> Any:
        if self.conn is None:
            raise RuntimeError("PostgresAdapter connection is closed")
        if self._owns_conn and (
            getattr(self.conn, "closed", False) or getattr(self.conn, "broken", False)
        ):
            psycopg = _import_psycopg()
            self.conn = psycopg.connect(self._dsn)
        return self.conn

    def _safe_rollback(self) -> None:
        try:
            if self.conn is not None and not getattr(self.conn, "closed", False):
                self.conn.rollback()
        except Exception:
            pass

    def execute(self, sql: str) -> None:
        """Execute a single SQL statement (rewriting `CREATE OR REPLACE TABLE` atomically)."""
        rewritten = self._rewrite_schemas(sql)
        statements = rewrite_create_or_replace(rewritten)
        if not statements:
            return
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    for stmt in statements:
                        cur.execute(stmt)
                conn.commit()
            except Exception:
                self._safe_rollback()
                raise

    def execute_script(self, sql: str) -> None:
        """Execute multiple semicolon-separated SQL statements in one transaction."""
        rewritten = self._rewrite_schemas(sql)
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    for raw_stmt in _split_sql_statements(rewritten):
                        for stmt in rewrite_create_or_replace(raw_stmt):
                            cur.execute(stmt)
                conn.commit()
            except Exception:
                self._safe_rollback()
                raise

    def query(self, sql: str, params: Optional[List[Any]] = None) -> List[Dict[str, Any]]:
        """Execute SQL and return results as a list of dicts."""
        rewritten = self._rewrite_schemas(sql)
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    if params:
                        cur.execute(translate_qmark_params(rewritten), tuple(params))
                    else:
                        cur.execute(rewritten)
                    cols = [desc[0] for desc in (cur.description or ())]
                    rows = cur.fetchall() if cols else []
                conn.commit()
                return [dict(zip(cols, row)) for row in rows]
            except Exception:
                self._safe_rollback()
                raise

    def query_one(self, sql: str, params: Optional[List[Any]] = None) -> Any:
        """Execute SQL and return first column of first row, or None."""
        rewritten = self._rewrite_schemas(sql)
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    if params:
                        cur.execute(translate_qmark_params(rewritten), tuple(params))
                    else:
                        cur.execute(rewritten)
                    row = cur.fetchone()
                conn.commit()
                return row[0] if row else None
            except Exception:
                self._safe_rollback()
                raise

    @staticmethod
    def _split_fqn(table_fqn: str) -> Tuple[str, str]:
        parts = [p.strip().strip('"').lower() for p in table_fqn.split(".") if p.strip()]
        if len(parts) >= 2:
            return parts[-2], parts[-1]
        return "public", (parts[0] if parts else table_fqn.lower())

    def table_exists(self, table_fqn: str) -> bool:
        """Check table existence via `to_regclass` without aborting transactions."""
        table_fqn = self._rewrite_table_fqn(table_fqn)
        schema_name, table_name = self._split_fqn(table_fqn)
        reg = f"{schema_name}.{table_name}"
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (reg,))
                    row = cur.fetchone()
                conn.commit()
                return bool(row and row[0])
            except Exception:
                self._safe_rollback()
                return False

    def get_table_columns(self, table_fqn: str) -> List[Dict[str, Any]]:
        """Get lowercase column names, SQL types, PK flags, and catalog comments."""
        from ..config import validate_fqn

        validate_fqn(table_fqn, "table_fqn")
        table_fqn = self._rewrite_table_fqn(table_fqn)
        schema_name, table_name = self._split_fqn(table_fqn)
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                            LOWER(c.column_name),
                            c.data_type,
                            EXISTS (
                                SELECT 1
                                FROM information_schema.table_constraints tc
                                JOIN information_schema.key_column_usage kcu
                                  ON tc.constraint_name = kcu.constraint_name
                                 AND tc.table_schema = kcu.table_schema
                                WHERE tc.constraint_type = 'PRIMARY KEY'
                                  AND tc.table_schema = c.table_schema
                                  AND tc.table_name = c.table_name
                                  AND kcu.column_name = c.column_name
                            ) AS is_pk,
                            pg_catalog.col_description(
                                pg_catalog.to_regclass(format('%%I.%%I', c.table_schema, c.table_name)),
                                c.ordinal_position
                            ) AS col_comment
                        FROM information_schema.columns c
                        WHERE LOWER(c.table_schema) = %s
                          AND LOWER(c.table_name) = %s
                        ORDER BY c.ordinal_position
                        """,
                        (schema_name, table_name),
                    )
                    rows = cur.fetchall()
                conn.commit()
            except Exception:
                self._safe_rollback()
                raise
        cols: List[Dict[str, Any]] = []
        for cname, dtype, is_pk, comment in rows:
            entry: Dict[str, Any] = {"name": str(cname).lower(), "type": str(dtype).upper()}
            if is_pk:
                entry["is_pk"] = True
            if isinstance(comment, str) and comment.strip():
                entry["description"] = comment.strip()[:200]
            cols.append(entry)
        return cols

    def get_table_description(self, table_fqn: str) -> Optional[str]:
        """Return optional PostgreSQL `COMMENT ON TABLE` description."""
        from ..config import validate_fqn

        validate_fqn(table_fqn, "table_fqn")
        table_fqn = self._rewrite_table_fqn(table_fqn)
        schema_name, table_name = self._split_fqn(table_fqn)
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_catalog.obj_description(pg_catalog.to_regclass(%s), 'pg_class')",
                        (f"{schema_name}.{table_name}",),
                    )
                    row = cur.fetchone()
                conn.commit()
                if row and isinstance(row[0], str) and row[0].strip():
                    return row[0].strip()[:240]
            except Exception:
                self._safe_rollback()
        return None

    def list_tables(self, schema: Optional[str] = None) -> List[str]:
        """List user tables in `schema` (or all non-system schemas when omitted)."""
        with self._lock:
            conn = self._ensure_conn()
            try:
                with conn.cursor() as cur:
                    if schema:
                        mapped = self.schema_mapping.get(schema.lower(), schema).lower()
                        cur.execute(
                            "SELECT table_schema, table_name FROM information_schema.tables "
                            "WHERE LOWER(table_schema) = %s AND table_type = 'BASE TABLE' "
                            "ORDER BY table_schema, table_name",
                            (mapped,),
                        )
                    else:
                        cur.execute(
                            "SELECT table_schema, table_name FROM information_schema.tables "
                            "WHERE table_schema NOT IN ('information_schema', 'pg_catalog') "
                            "AND table_type = 'BASE TABLE' ORDER BY table_schema, table_name"
                        )
                    rows = cur.fetchall()
                conn.commit()
                return [f"{r[0]}.{r[1]}" for r in rows]
            except Exception:
                self._safe_rollback()
                raise

    @contextmanager
    def query_budget(self, seconds: float, max_bytes_billed: Optional[int] = None):
        """Enforce a PostgreSQL `statement_timeout` budget."""
        timeout_ms = max(100, int(float(seconds) * 1000))
        deadline = time.monotonic() + float(seconds)
        with self._lock:
            conn = self._ensure_conn()
            with conn.cursor() as cur:
                cur.execute(f"SET statement_timeout = {timeout_ms}")
            conn.commit()
            try:
                yield lambda: (
                    None
                    if time.monotonic() < deadline
                    else (_ for _ in ()).throw(
                        ValueError("Profile preview exceeded its time budget")
                    )
                )
            finally:
                try:
                    with conn.cursor() as cur:
                        cur.execute("RESET statement_timeout")
                    conn.commit()
                except Exception:
                    self._safe_rollback()

    def close(self) -> None:
        with self._lock:
            if self._owns_conn and self.conn is not None:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
