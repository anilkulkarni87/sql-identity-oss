"""Postgres / Databricks Lakebase / Cloud SQL ServingStore (20M-200M+ profiles)."""

from __future__ import annotations

import json
import threading
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

from ..config.validators import validate_identifier
from .config import RealtimeConfig
from .store import ClusterRecord, MembershipRecord, ProvisionalEvent, ServingStore

_CHUNK = 1000


def _import_psycopg():
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "Install Postgres realtime support with: "
            "pip install 'sql-identity-resolution[realtime-postgres]'"
        ) from exc
    return psycopg


class PostgresServingStore(ServingStore):
    """
    Production HA `ServingStore` for PostgreSQL 14+, Databricks Lakebase Postgres,
    GCP Cloud SQL / AlloyDB, Snowflake Postgres, and self-hosted Postgres.
    """

    backend_name = "postgres"

    def __init__(
        self,
        config: RealtimeConfig,
        *,
        conn_factory: Optional[Callable[[], Any]] = None,
        pool: Any = None,
    ) -> None:
        self.schema = validate_identifier(config.postgres_schema, "realtime.postgres_schema")
        self._owns_pool = False
        self._pool = pool
        self._conn_factory = conn_factory
        self._dsn: Optional[str] = None
        self._psycopg: Any = None
        self._persistent_conn: Any = None
        self._conn_lock = threading.RLock()

        if self._pool is None and self._conn_factory is None:
            dsn = config.resolved_dsn()
            if not dsn:
                raise ValueError(
                    f"Postgres realtime backend requires DSN via env '{config.dsn_env}' or config.dsn."
                )
            psycopg = _import_psycopg()
            try:
                from psycopg_pool import ConnectionPool  # type: ignore[import-not-found]

                self._pool = ConnectionPool(dsn, min_size=1, max_size=10, open=True)
                self._owns_pool = True
            except ImportError:
                self._dsn = dsn
                self._psycopg = psycopg

        self._init_schema()

    def _t(self, name: str) -> str:
        return f"{self.schema}.{name}"

    @contextmanager
    def _connection(self) -> Iterator[Any]:
        if self._pool is not None:
            with self._pool.connection() as conn:
                yield conn
        elif self._dsn is not None:
            with self._conn_lock:
                conn = self._persistent_conn
                if conn is None or getattr(conn, "closed", False) or getattr(conn, "broken", False):
                    conn = self._psycopg.connect(self._dsn)
                    self._persistent_conn = conn
                yield conn
        elif self._conn_factory is not None:
            conn = self._conn_factory()
            try:
                yield conn
            finally:
                close_fn = getattr(conn, "close", None)
                if callable(close_fn):
                    close_fn()
        else:
            raise RuntimeError("PostgresServingStore has no connection pool or factory")

    def _init_schema(self) -> None:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._t('rt_membership')} (
                        entity_key TEXT PRIMARY KEY,
                        resolved_id TEXT NOT NULL,
                        entity_kind TEXT NOT NULL,
                        provisional BOOLEAN NOT NULL DEFAULT FALSE,
                        updated_at TEXT
                    )
                    """
                )
                cur.execute(
                    f"CREATE INDEX IF NOT EXISTS idx_rt_mem_cid "
                    f"ON {self._t('rt_membership')}(resolved_id)"
                )
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._t('rt_identifiers')} (
                        entity_kind TEXT NOT NULL,
                        identifier_type TEXT NOT NULL,
                        value_norm TEXT NOT NULL,
                        entity_key TEXT NOT NULL,
                        PRIMARY KEY (entity_kind, identifier_type, value_norm, entity_key)
                    )
                    """
                )
                cur.execute(
                    f"CREATE INDEX IF NOT EXISTS idx_rt_id_ek "
                    f"ON {self._t('rt_identifiers')}(entity_key)"
                )
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._t('rt_clusters')} (
                        resolved_id TEXT PRIMARY KEY,
                        cluster_size BIGINT NOT NULL,
                        created_at TEXT NOT NULL,
                        entity_kind TEXT NOT NULL,
                        updated_at TEXT
                    )
                    """
                )
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._t('rt_profiles')} (
                        resolved_id TEXT PRIMARY KEY,
                        profile_json TEXT NOT NULL
                    )
                    """
                )
                cur.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {self._t('rt_provisional_queue')} (
                        entity_key TEXT PRIMARY KEY,
                        resolved_id TEXT NOT NULL,
                        entity_kind TEXT NOT NULL,
                        identifiers_json TEXT NOT NULL,
                        attributes_json TEXT,
                        created_at TEXT NOT NULL,
                        flushed BOOLEAN NOT NULL DEFAULT FALSE
                    )
                    """
                )
                cur.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._t('rt_meta')} "
                    f"(k TEXT PRIMARY KEY, v TEXT NOT NULL)"
                )
            conn.commit()

    def lookup_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str, limit: int = 1000
    ) -> List[str]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT entity_key FROM {self._t('rt_identifiers')} "
                    "WHERE entity_kind = %s AND identifier_type = %s AND value_norm = %s "
                    "ORDER BY entity_key LIMIT %s",
                    (entity_kind, identifier_type, value_norm, int(limit)),
                )
                return [r[0] for r in cur.fetchall()]

    def count_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str
    ) -> int:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT COUNT(*) FROM {self._t('rt_identifiers')} "
                    "WHERE entity_kind = %s AND identifier_type = %s AND value_norm = %s",
                    (entity_kind, identifier_type, value_norm),
                )
                row = cur.fetchone()
                return int(row[0]) if row else 0

    def get_membership(self, entity_key: str) -> Optional[MembershipRecord]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT entity_key, resolved_id, entity_kind, provisional, updated_at "
                    f"FROM {self._t('rt_membership')} WHERE entity_key = %s",
                    (entity_key,),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return MembershipRecord(
                    entity_key=row[0],
                    resolved_id=row[1],
                    entity_kind=row[2],
                    provisional=bool(row[3]),
                    updated_at=row[4],
                )

    def get_memberships_batch(self, entity_keys: Sequence[str]) -> Dict[str, MembershipRecord]:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return {}
        out: Dict[str, MembershipRecord] = {}
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(keys), _CHUNK):
                    batch = keys[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"SELECT entity_key, resolved_id, entity_kind, provisional, updated_at "
                        f"FROM {self._t('rt_membership')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
                    for r in cur.fetchall():
                        out[r[0]] = MembershipRecord(
                            entity_key=r[0],
                            resolved_id=r[1],
                            entity_kind=r[2],
                            provisional=bool(r[3]),
                            updated_at=r[4],
                        )
        return out

    def get_cluster(self, resolved_id: str) -> Optional[ClusterRecord]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT resolved_id, cluster_size, created_at, entity_kind, updated_at "
                    f"FROM {self._t('rt_clusters')} WHERE resolved_id = %s",
                    (resolved_id,),
                )
                row = cur.fetchone()
                if not row:
                    return None
                return ClusterRecord(
                    resolved_id=row[0],
                    size=int(row[1]),
                    created_at=row[2],
                    entity_kind=row[3],
                    updated_at=row[4],
                )

    def get_clusters_batch(self, resolved_ids: Sequence[str]) -> Dict[str, ClusterRecord]:
        cids = sorted({c for c in resolved_ids if c})
        if not cids:
            return {}
        out: Dict[str, ClusterRecord] = {}
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(cids), _CHUNK):
                    batch = cids[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"SELECT resolved_id, cluster_size, created_at, entity_kind, updated_at "
                        f"FROM {self._t('rt_clusters')} WHERE resolved_id IN ({ph})",
                        tuple(batch),
                    )
                    for r in cur.fetchall():
                        out[r[0]] = ClusterRecord(
                            resolved_id=r[0],
                            size=int(r[1]),
                            created_at=r[2],
                            entity_kind=r[3],
                            updated_at=r[4],
                        )
        return out

    def get_cluster_members(self, resolved_id: str, limit: int = 500) -> List[str]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT entity_key FROM {self._t('rt_membership')} "
                    "WHERE resolved_id = %s ORDER BY entity_key LIMIT %s",
                    (resolved_id, int(limit)),
                )
                return [r[0] for r in cur.fetchall()]

    def get_entity_identifiers(self, entity_key: str) -> List[Tuple[str, str]]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT identifier_type, value_norm FROM {self._t('rt_identifiers')} "
                    "WHERE entity_key = %s ORDER BY identifier_type, value_norm",
                    (entity_key,),
                )
                return [(r[0], r[1]) for r in cur.fetchall()]

    def get_golden_profile(self, resolved_id: str) -> Optional[Dict[str, Any]]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT profile_json FROM {self._t('rt_profiles')} WHERE resolved_id = %s",
                    (resolved_id,),
                )
                row = cur.fetchone()
                return json.loads(row[0]) if row and row[0] else None

    def upsert_provisional_resolution(
        self,
        *,
        entity_key: str,
        entity_kind: str,
        resolved_id: str,
        merged_from_ids: Sequence[str],
        identifiers: Sequence[Tuple[str, str]],
        attributes: Optional[Dict[str, Any]],
        now_ts: str,
    ) -> int:
        merged_list = [cid for cid in merged_from_ids if cid and cid != resolved_id]
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT resolved_id FROM {self._t('rt_membership')} WHERE entity_key = %s",
                    (entity_key,),
                )
                prev_row = cur.fetchone()
                prev_cid = prev_row[0] if prev_row else None

                cur.execute(
                    f"DELETE FROM {self._t('rt_identifiers')} WHERE entity_key = %s",
                    (entity_key,),
                )
                if identifiers:
                    cur.executemany(
                        f"INSERT INTO {self._t('rt_identifiers')} "
                        "(entity_kind, identifier_type, value_norm, entity_key) "
                        "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                        [(entity_kind, it, val, entity_key) for it, val in identifiers],
                    )

                cur.execute(
                    f"SELECT cluster_size, created_at FROM {self._t('rt_clusters')} "
                    "WHERE resolved_id = %s",
                    (resolved_id,),
                )
                win_row = cur.fetchone()
                earliest_created = win_row[1] if win_row else now_ts
                win_size = int(win_row[0]) if win_row else 0

                for m_cid in merged_list:
                    cur.execute(
                        f"SELECT cluster_size, created_at FROM {self._t('rt_clusters')} "
                        "WHERE resolved_id = %s",
                        (m_cid,),
                    )
                    m_row = cur.fetchone()
                    if m_row:
                        if m_row[1] < earliest_created:
                            earliest_created = m_row[1]
                        win_size += int(m_row[0])
                    cur.execute(
                        f"UPDATE {self._t('rt_membership')} "
                        "SET resolved_id = %s, provisional = TRUE, updated_at = %s "
                        "WHERE resolved_id = %s",
                        (resolved_id, now_ts, m_cid),
                    )
                    cur.execute(
                        f"DELETE FROM {self._t('rt_clusters')} WHERE resolved_id = %s", (m_cid,)
                    )
                    cur.execute(
                        f"DELETE FROM {self._t('rt_profiles')} WHERE resolved_id = %s", (m_cid,)
                    )

                cur.execute(
                    f"""
                    INSERT INTO {self._t('rt_membership')}
                        (entity_key, resolved_id, entity_kind, provisional, updated_at)
                    VALUES (%s, %s, %s, TRUE, %s)
                    ON CONFLICT (entity_key) DO UPDATE SET
                        resolved_id = EXCLUDED.resolved_id,
                        entity_kind = EXCLUDED.entity_kind,
                        provisional = TRUE,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (entity_key, resolved_id, entity_kind, now_ts),
                )

                if prev_cid and prev_cid != resolved_id and prev_cid not in merged_list:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {self._t('rt_membership')} WHERE resolved_id = %s",
                        (prev_cid,),
                    )
                    prev_cnt = int(cur.fetchone()[0])
                    if prev_cnt == 0:
                        cur.execute(
                            f"DELETE FROM {self._t('rt_clusters')} WHERE resolved_id = %s",
                            (prev_cid,),
                        )
                        cur.execute(
                            f"DELETE FROM {self._t('rt_profiles')} WHERE resolved_id = %s",
                            (prev_cid,),
                        )
                    else:
                        cur.execute(
                            f"UPDATE {self._t('rt_clusters')} SET cluster_size = %s, updated_at = %s "
                            "WHERE resolved_id = %s",
                            (prev_cnt, now_ts, prev_cid),
                        )

                cur.execute(
                    f"SELECT COUNT(*) FROM {self._t('rt_membership')} WHERE resolved_id = %s",
                    (resolved_id,),
                )
                final_size = max(int(cur.fetchone()[0]), win_size, 1)
                cur.execute(
                    f"""
                    INSERT INTO {self._t('rt_clusters')}
                        (resolved_id, cluster_size, created_at, entity_kind, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (resolved_id) DO UPDATE SET
                        cluster_size = EXCLUDED.cluster_size,
                        created_at = EXCLUDED.created_at,
                        entity_kind = EXCLUDED.entity_kind,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (resolved_id, final_size, earliest_created, entity_kind, now_ts),
                )

                if attributes:
                    cur.execute(
                        f"SELECT profile_json FROM {self._t('rt_profiles')} WHERE resolved_id = %s",
                        (resolved_id,),
                    )
                    existing_row = cur.fetchone()
                    prof = json.loads(existing_row[0]) if existing_row else {"resolved_id": resolved_id}
                    for ak, av in attributes.items():
                        if av is not None and (ak not in prof or prof[ak] is None):
                            prof[ak] = av
                    cur.execute(
                        f"""
                        INSERT INTO {self._t('rt_profiles')} (resolved_id, profile_json)
                        VALUES (%s, %s)
                        ON CONFLICT (resolved_id) DO UPDATE SET profile_json = EXCLUDED.profile_json
                        """,
                        (resolved_id, json.dumps(prof, default=str)),
                    )

                cur.execute(
                    f"""
                    INSERT INTO {self._t('rt_provisional_queue')}
                        (entity_key, resolved_id, entity_kind, identifiers_json, attributes_json, created_at, flushed)
                    VALUES (%s, %s, %s, %s, %s, %s, FALSE)
                    ON CONFLICT (entity_key) DO UPDATE SET
                        resolved_id = EXCLUDED.resolved_id,
                        entity_kind = EXCLUDED.entity_kind,
                        identifiers_json = EXCLUDED.identifiers_json,
                        attributes_json = EXCLUDED.attributes_json,
                        created_at = EXCLUDED.created_at,
                        flushed = FALSE
                    """,
                    (
                        entity_key,
                        resolved_id,
                        entity_kind,
                        json.dumps([{"type": it, "value": val} for it, val in identifiers]),
                        json.dumps(attributes, default=str) if attributes else None,
                        now_ts,
                    ),
                )
            conn.commit()
            return final_size

    def bulk_upsert_memberships(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    f"""
                    INSERT INTO {self._t('rt_membership')}
                        (entity_key, resolved_id, entity_kind, provisional, updated_at)
                    VALUES (%s, %s, %s, FALSE, %s)
                    ON CONFLICT (entity_key) DO UPDATE SET
                        resolved_id = EXCLUDED.resolved_id,
                        entity_kind = EXCLUDED.entity_kind,
                        provisional = FALSE,
                        updated_at = EXCLUDED.updated_at
                    """,
                    list(rows),
                )
                keys = [r[0] for r in rows]
                for i in range(0, len(keys), _CHUNK):
                    batch = keys[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"DELETE FROM {self._t('rt_provisional_queue')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
            conn.commit()
        return len(rows)

    def bulk_upsert_identifiers(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    f"INSERT INTO {self._t('rt_identifiers')} "
                    "(entity_kind, identifier_type, value_norm, entity_key) "
                    "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
                    [(kind, it, val, ek) for ek, kind, it, val in rows],
                )
            conn.commit()
        return len(rows)

    def bulk_upsert_clusters(self, rows: Sequence[Tuple[str, int, str, str]]) -> int:
        if not rows:
            return 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    f"""
                    INSERT INTO {self._t('rt_clusters')}
                        (resolved_id, cluster_size, created_at, entity_kind, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (resolved_id) DO UPDATE SET
                        cluster_size = EXCLUDED.cluster_size,
                        created_at = EXCLUDED.created_at,
                        entity_kind = EXCLUDED.entity_kind,
                        updated_at = EXCLUDED.updated_at
                    """,
                    [(cid, int(sz), ts, kind, ts) for cid, sz, ts, kind in rows],
                )
            conn.commit()
        return len(rows)

    def bulk_upsert_profiles(self, rows: Sequence[Tuple[str, Dict[str, Any]]]) -> int:
        if not rows:
            return 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    f"""
                    INSERT INTO {self._t('rt_profiles')} (resolved_id, profile_json)
                    VALUES (%s, %s)
                    ON CONFLICT (resolved_id) DO UPDATE SET profile_json = EXCLUDED.profile_json
                    """,
                    [(cid, json.dumps(prof, default=str)) for cid, prof in rows],
                )
            conn.commit()
        return len(rows)

    def delete_entity_identifiers(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        deleted = 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(keys), _CHUNK):
                    batch = keys[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"DELETE FROM {self._t('rt_identifiers')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
                    deleted += max(0, int(cur.rowcount or 0))
            conn.commit()
        return deleted

    def delete_entities(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        deleted = 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(keys), _CHUNK):
                    batch = keys[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"DELETE FROM {self._t('rt_identifiers')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
                    cur.execute(
                        f"DELETE FROM {self._t('rt_membership')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
                    deleted += max(0, int(cur.rowcount or 0))
                    cur.execute(
                        f"DELETE FROM {self._t('rt_provisional_queue')} WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
            conn.commit()
        return deleted

    def delete_clusters(self, resolved_ids: Sequence[str]) -> int:
        cids = sorted({c for c in resolved_ids if c})
        if not cids:
            return 0
        deleted = 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(cids), _CHUNK):
                    batch = cids[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"DELETE FROM {self._t('rt_clusters')} WHERE resolved_id IN ({ph})",
                        tuple(batch),
                    )
                    deleted += max(0, int(cur.rowcount or 0))
                    cur.execute(
                        f"DELETE FROM {self._t('rt_profiles')} WHERE resolved_id IN ({ph})",
                        tuple(batch),
                    )
            conn.commit()
        return deleted

    def clear_synced_data(self) -> None:
        with self._connection() as conn:
            with conn.cursor() as cur:
                for tbl in (
                    "rt_identifiers",
                    "rt_membership",
                    "rt_clusters",
                    "rt_profiles",
                    "rt_provisional_queue",
                ):
                    cur.execute(f"DELETE FROM {self._t(tbl)}")
            conn.commit()

    def list_unflushed_provisional(self, limit: int = 5000) -> List[ProvisionalEvent]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT entity_key, resolved_id, entity_kind, identifiers_json, "
                    f"attributes_json, created_at, flushed "
                    f"FROM {self._t('rt_provisional_queue')} "
                    "WHERE flushed = FALSE ORDER BY created_at, entity_key LIMIT %s",
                    (int(limit),),
                )
                return [
                    ProvisionalEvent(
                        entity_key=r[0],
                        resolved_id=r[1],
                        entity_kind=r[2],
                        identifiers_json=r[3],
                        attributes_json=r[4],
                        created_at=r[5],
                        flushed=bool(r[6]),
                    )
                    for r in cur.fetchall()
                ]

    def mark_provisional_flushed(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        updated = 0
        with self._connection() as conn:
            with conn.cursor() as cur:
                for i in range(0, len(keys), _CHUNK):
                    batch = keys[i : i + _CHUNK]
                    ph = ",".join("%s" for _ in batch)
                    cur.execute(
                        f"UPDATE {self._t('rt_provisional_queue')} SET flushed = TRUE "
                        f"WHERE entity_key IN ({ph})",
                        tuple(batch),
                    )
                    updated += max(0, int(cur.rowcount or 0))
            conn.commit()
        return updated

    def get_sync_state(self) -> Dict[str, Any]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT v FROM {self._t('rt_meta')} WHERE k = %s", ("sync_state",)
                )
                row = cur.fetchone()
                return json.loads(row[0]) if row and row[0] else {}

    def set_sync_state(self, state: Dict[str, Any]) -> None:
        with self._connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"INSERT INTO {self._t('rt_meta')} (k, v) VALUES (%s, %s) "
                    "ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
                    ("sync_state", json.dumps(state, default=str)),
                )
            conn.commit()

    def stats(self) -> Dict[str, Any]:
        with self._connection() as conn:
            with conn.cursor() as cur:
                counts = {}
                for key, tbl in (
                    ("entity_count", "rt_membership"),
                    ("cluster_count", "rt_clusters"),
                    ("identifier_count", "rt_identifiers"),
                    ("profile_count", "rt_profiles"),
                ):
                    cur.execute(f"SELECT COUNT(*) FROM {self._t(tbl)}")
                    counts[key] = int(cur.fetchone()[0])
                cur.execute(
                    f"SELECT COUNT(*) FROM {self._t('rt_provisional_queue')} WHERE flushed = FALSE"
                )
                counts["provisional_pending_count"] = int(cur.fetchone()[0])
        return {"backend": self.backend_name, "schema": self.schema, **counts}

    def close(self) -> None:
        if self._owns_pool and self._pool is not None:
            try:
                self._pool.close()
            except Exception:
                pass
        with self._conn_lock:
            if self._persistent_conn is not None:
                try:
                    self._persistent_conn.close()
                except Exception:
                    pass
                self._persistent_conn = None
