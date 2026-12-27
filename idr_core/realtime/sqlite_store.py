"""Embedded WAL-mode SQLite disk-backed ServingStore (zero extra dependencies)."""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .store import ClusterRecord, MembershipRecord, ProvisionalEvent, ServingStore

_CHUNK = 500


class SQLiteServingStore(ServingStore):
    """
    Disk-backed B-tree `ServingStore` using SQLite WAL mode.

    Scales cleanly to 1M-25M profiles on a single NVMe node with bounded RAM
    (`~64 MB` page cache), covering composite indexes, and zero external infra.
    """

    backend_name = "sqlite"

    def __init__(self, db_path: str = ".idr_realtime/serving.db") -> None:
        self.db_path = db_path
        self._lock = threading.RLock()
        if db_path != ":memory:":
            Path(db_path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
                self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA temp_store=MEMORY")
            self._conn.execute("PRAGMA cache_size=-65536")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rt_membership (
                    entity_key TEXT PRIMARY KEY,
                    resolved_id TEXT NOT NULL,
                    entity_kind TEXT NOT NULL,
                    provisional INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_rt_mem_cid ON rt_membership(resolved_id)"
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rt_identifiers (
                    entity_kind TEXT NOT NULL,
                    identifier_type TEXT NOT NULL,
                    value_norm TEXT NOT NULL,
                    entity_key TEXT NOT NULL,
                    PRIMARY KEY (entity_kind, identifier_type, value_norm, entity_key)
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_rt_id_ek ON rt_identifiers(entity_key)"
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rt_clusters (
                    resolved_id TEXT PRIMARY KEY,
                    cluster_size INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    entity_kind TEXT NOT NULL,
                    updated_at TEXT
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rt_profiles (
                    resolved_id TEXT PRIMARY KEY,
                    profile_json TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS rt_provisional_queue (
                    entity_key TEXT PRIMARY KEY,
                    resolved_id TEXT NOT NULL,
                    entity_kind TEXT NOT NULL,
                    identifiers_json TEXT NOT NULL,
                    attributes_json TEXT,
                    created_at TEXT NOT NULL,
                    flushed INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS rt_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)"
            )
            self._conn.commit()

    def lookup_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str, limit: int = 1000
    ) -> List[str]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT entity_key FROM rt_identifiers
                WHERE entity_kind = ? AND identifier_type = ? AND value_norm = ?
                ORDER BY entity_key
                LIMIT ?
                """,
                (entity_kind, identifier_type, value_norm, int(limit)),
            )
            return [r[0] for r in cur.fetchall()]

    def count_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str
    ) -> int:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT COUNT(*) FROM rt_identifiers
                WHERE entity_kind = ? AND identifier_type = ? AND value_norm = ?
                """,
                (entity_kind, identifier_type, value_norm),
            ).fetchone()
            return int(row[0]) if row else 0

    def get_membership(self, entity_key: str) -> Optional[MembershipRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT entity_key, resolved_id, entity_kind, provisional, updated_at "
                "FROM rt_membership WHERE entity_key = ?",
                (entity_key,),
            ).fetchone()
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
        with self._lock:
            for i in range(0, len(keys), _CHUNK):
                batch = keys[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                cur = self._conn.execute(
                    f"SELECT entity_key, resolved_id, entity_kind, provisional, updated_at "
                    f"FROM rt_membership WHERE entity_key IN ({ph})",
                    batch,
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
        with self._lock:
            row = self._conn.execute(
                "SELECT resolved_id, cluster_size, created_at, entity_kind, updated_at "
                "FROM rt_clusters WHERE resolved_id = ?",
                (resolved_id,),
            ).fetchone()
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
        with self._lock:
            for i in range(0, len(cids), _CHUNK):
                batch = cids[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                cur = self._conn.execute(
                    f"SELECT resolved_id, cluster_size, created_at, entity_kind, updated_at "
                    f"FROM rt_clusters WHERE resolved_id IN ({ph})",
                    batch,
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
        with self._lock:
            cur = self._conn.execute(
                "SELECT entity_key FROM rt_membership WHERE resolved_id = ? "
                "ORDER BY entity_key LIMIT ?",
                (resolved_id, int(limit)),
            )
            return [r[0] for r in cur.fetchall()]

    def get_entity_identifiers(self, entity_key: str) -> List[Tuple[str, str]]:
        with self._lock:
            cur = self._conn.execute(
                "SELECT identifier_type, value_norm FROM rt_identifiers "
                "WHERE entity_key = ? ORDER BY identifier_type, value_norm",
                (entity_key,),
            )
            return [(r[0], r[1]) for r in cur.fetchall()]

    def get_golden_profile(self, resolved_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT profile_json FROM rt_profiles WHERE resolved_id = ?",
                (resolved_id,),
            ).fetchone()
            if not row or not row[0]:
                return None
            return json.loads(row[0])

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
        with self._lock:
            # 1. Track previous cluster membership so shrinking cluster size stays accurate
            prev_row = self._conn.execute(
                "SELECT resolved_id FROM rt_membership WHERE entity_key = ?",
                (entity_key,),
            ).fetchone()
            prev_cid = prev_row[0] if prev_row else None

            # 2. Replace entity's reverse identifier index entries
            self._conn.execute("DELETE FROM rt_identifiers WHERE entity_key = ?", (entity_key,))
            if identifiers:
                self._conn.executemany(
                    "INSERT OR IGNORE INTO rt_identifiers "
                    "(entity_kind, identifier_type, value_norm, entity_key) VALUES (?, ?, ?, ?)",
                    [(entity_kind, it, val, entity_key) for it, val in identifiers],
                )

            # 3. Compute winning cluster earliest created_at and reassign merged members
            win_row = self._conn.execute(
                "SELECT cluster_size, created_at FROM rt_clusters WHERE resolved_id = ?",
                (resolved_id,),
            ).fetchone()
            earliest_created = win_row[1] if win_row else now_ts
            win_size = int(win_row[0]) if win_row else 0

            for m_cid in merged_list:
                m_row = self._conn.execute(
                    "SELECT cluster_size, created_at FROM rt_clusters WHERE resolved_id = ?",
                    (m_cid,),
                ).fetchone()
                if m_row:
                    if m_row[1] < earliest_created:
                        earliest_created = m_row[1]
                    win_size += int(m_row[0])
                self._conn.execute(
                    "UPDATE rt_membership SET resolved_id = ?, provisional = 1, updated_at = ? "
                    "WHERE resolved_id = ?",
                    (resolved_id, now_ts, m_cid),
                )
                self._conn.execute("DELETE FROM rt_clusters WHERE resolved_id = ?", (m_cid,))
                self._conn.execute("DELETE FROM rt_profiles WHERE resolved_id = ?", (m_cid,))

            # 4. Update entity membership
            self._conn.execute(
                """
                INSERT INTO rt_membership (entity_key, resolved_id, entity_kind, provisional, updated_at)
                VALUES (?, ?, ?, 1, ?)
                ON CONFLICT(entity_key) DO UPDATE SET
                    resolved_id = excluded.resolved_id,
                    entity_kind = excluded.entity_kind,
                    provisional = 1,
                    updated_at = excluded.updated_at
                """,
                (entity_key, resolved_id, entity_kind, now_ts),
            )

            # 5. Recompute authoritative size for winning cluster (and prior cluster if moved)
            if prev_cid and prev_cid != resolved_id and prev_cid not in merged_list:
                prev_cnt = self._conn.execute(
                    "SELECT COUNT(*) FROM rt_membership WHERE resolved_id = ?", (prev_cid,)
                ).fetchone()[0]
                if prev_cnt == 0:
                    self._conn.execute("DELETE FROM rt_clusters WHERE resolved_id = ?", (prev_cid,))
                    self._conn.execute("DELETE FROM rt_profiles WHERE resolved_id = ?", (prev_cid,))
                else:
                    self._conn.execute(
                        "UPDATE rt_clusters SET cluster_size = ?, updated_at = ? WHERE resolved_id = ?",
                        (int(prev_cnt), now_ts, prev_cid),
                    )

            actual_cnt = self._conn.execute(
                "SELECT COUNT(*) FROM rt_membership WHERE resolved_id = ?", (resolved_id,)
            ).fetchone()[0]
            final_size = max(int(actual_cnt), win_size, 1)
            self._conn.execute(
                """
                INSERT INTO rt_clusters (resolved_id, cluster_size, created_at, entity_kind, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(resolved_id) DO UPDATE SET
                    cluster_size = excluded.cluster_size,
                    created_at = excluded.created_at,
                    entity_kind = excluded.entity_kind,
                    updated_at = excluded.updated_at
                """,
                (resolved_id, final_size, earliest_created, entity_kind, now_ts),
            )

            # 6. Merge non-null missing attributes into golden profile cache
            if attributes:
                existing_row = self._conn.execute(
                    "SELECT profile_json FROM rt_profiles WHERE resolved_id = ?", (resolved_id,)
                ).fetchone()
                prof = json.loads(existing_row[0]) if existing_row else {"resolved_id": resolved_id}
                for ak, av in attributes.items():
                    if av is not None and (ak not in prof or prof[ak] is None):
                        prof[ak] = av
                self._conn.execute(
                    """
                    INSERT INTO rt_profiles (resolved_id, profile_json) VALUES (?, ?)
                    ON CONFLICT(resolved_id) DO UPDATE SET profile_json = excluded.profile_json
                    """,
                    (resolved_id, json.dumps(prof, default=str)),
                )

            # 7. Queue provisional event for optional landing-table flush
            self._conn.execute(
                """
                INSERT INTO rt_provisional_queue
                    (entity_key, resolved_id, entity_kind, identifiers_json, attributes_json, created_at, flushed)
                VALUES (?, ?, ?, ?, ?, ?, 0)
                ON CONFLICT(entity_key) DO UPDATE SET
                    resolved_id = excluded.resolved_id,
                    entity_kind = excluded.entity_kind,
                    identifiers_json = excluded.identifiers_json,
                    attributes_json = excluded.attributes_json,
                    created_at = excluded.created_at,
                    flushed = 0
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
            self._conn.commit()
            return final_size

    def bulk_upsert_memberships(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO rt_membership (entity_key, resolved_id, entity_kind, provisional, updated_at)
                VALUES (?, ?, ?, 0, ?)
                ON CONFLICT(entity_key) DO UPDATE SET
                    resolved_id = excluded.resolved_id,
                    entity_kind = excluded.entity_kind,
                    provisional = 0,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
            keys = [r[0] for r in rows]
            for i in range(0, len(keys), _CHUNK):
                batch = keys[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                self._conn.execute(
                    f"DELETE FROM rt_provisional_queue WHERE entity_key IN ({ph})", batch
                )
            self._conn.commit()
        return len(rows)

    def bulk_upsert_identifiers(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        with self._lock:
            # Incoming row order: (entity_key, entity_kind, identifier_type, value_norm)
            self._conn.executemany(
                "INSERT OR IGNORE INTO rt_identifiers "
                "(entity_kind, identifier_type, value_norm, entity_key) VALUES (?, ?, ?, ?)",
                [(ek_kind, it, val, ek) for ek, ek_kind, it, val in rows],
            )
            self._conn.commit()
        return len(rows)

    def bulk_upsert_clusters(self, rows: Sequence[Tuple[str, int, str, str]]) -> int:
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO rt_clusters (resolved_id, cluster_size, created_at, entity_kind, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(resolved_id) DO UPDATE SET
                    cluster_size = excluded.cluster_size,
                    created_at = excluded.created_at,
                    entity_kind = excluded.entity_kind,
                    updated_at = excluded.updated_at
                """,
                [(cid, int(sz), ts, kind, ts) for cid, sz, ts, kind in rows],
            )
            self._conn.commit()
        return len(rows)

    def bulk_upsert_profiles(self, rows: Sequence[Tuple[str, Dict[str, Any]]]) -> int:
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO rt_profiles (resolved_id, profile_json) VALUES (?, ?)
                ON CONFLICT(resolved_id) DO UPDATE SET profile_json = excluded.profile_json
                """,
                [(cid, json.dumps(prof, default=str)) for cid, prof in rows],
            )
            self._conn.commit()
        return len(rows)

    def delete_entity_identifiers(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        deleted = 0
        with self._lock:
            for i in range(0, len(keys), _CHUNK):
                batch = keys[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                cur = self._conn.execute(
                    f"DELETE FROM rt_identifiers WHERE entity_key IN ({ph})", batch
                )
                deleted += max(0, cur.rowcount)
            self._conn.commit()
        return deleted

    def delete_entities(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        deleted = 0
        with self._lock:
            for i in range(0, len(keys), _CHUNK):
                batch = keys[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                self._conn.execute(f"DELETE FROM rt_identifiers WHERE entity_key IN ({ph})", batch)
                cur = self._conn.execute(
                    f"DELETE FROM rt_membership WHERE entity_key IN ({ph})", batch
                )
                deleted += max(0, cur.rowcount)
                self._conn.execute(
                    f"DELETE FROM rt_provisional_queue WHERE entity_key IN ({ph})", batch
                )
            self._conn.commit()
        return deleted

    def delete_clusters(self, resolved_ids: Sequence[str]) -> int:
        cids = sorted({c for c in resolved_ids if c})
        if not cids:
            return 0
        deleted = 0
        with self._lock:
            for i in range(0, len(cids), _CHUNK):
                batch = cids[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                cur = self._conn.execute(
                    f"DELETE FROM rt_clusters WHERE resolved_id IN ({ph})", batch
                )
                deleted += max(0, cur.rowcount)
                self._conn.execute(f"DELETE FROM rt_profiles WHERE resolved_id IN ({ph})", batch)
            self._conn.commit()
        return deleted

    def clear_synced_data(self) -> None:
        with self._lock:
            for tbl in ("rt_identifiers", "rt_membership", "rt_clusters", "rt_profiles", "rt_provisional_queue"):
                self._conn.execute(f"DELETE FROM {tbl}")
            self._conn.commit()

    def list_unflushed_provisional(self, limit: int = 5000) -> List[ProvisionalEvent]:
        with self._lock:
            cur = self._conn.execute(
                """
                SELECT entity_key, resolved_id, entity_kind, identifiers_json,
                       attributes_json, created_at, flushed
                FROM rt_provisional_queue
                WHERE flushed = 0
                ORDER BY created_at, entity_key
                LIMIT ?
                """,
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
        with self._lock:
            for i in range(0, len(keys), _CHUNK):
                batch = keys[i : i + _CHUNK]
                ph = ",".join("?" for _ in batch)
                cur = self._conn.execute(
                    f"UPDATE rt_provisional_queue SET flushed = 1 WHERE entity_key IN ({ph})",
                    batch,
                )
                updated += max(0, cur.rowcount)
            self._conn.commit()
        return updated

    def get_sync_state(self) -> Dict[str, Any]:
        with self._lock:
            row = self._conn.execute("SELECT v FROM rt_meta WHERE k = 'sync_state'").fetchone()
            return json.loads(row[0]) if row and row[0] else {}

    def set_sync_state(self, state: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO rt_meta (k, v) VALUES ('sync_state', ?) "
                "ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                (json.dumps(state, default=str),),
            )
            self._conn.commit()

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            counts = {}
            for key, tbl in (
                ("entity_count", "rt_membership"),
                ("cluster_count", "rt_clusters"),
                ("identifier_count", "rt_identifiers"),
                ("profile_count", "rt_profiles"),
            ):
                counts[key] = int(self._conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            counts["provisional_pending_count"] = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM rt_provisional_queue WHERE flushed = 0"
                ).fetchone()[0]
            )
        return {"backend": self.backend_name, "sqlite_path": self.db_path, **counts}

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass
