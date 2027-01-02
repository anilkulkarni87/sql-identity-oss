"""Pluggable ServingStore protocol, records, and entry-point factory."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from importlib.metadata import entry_points
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .config import RealtimeConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MembershipRecord:
    """Resolved cluster assignment for a single source entity."""

    entity_key: str
    resolved_id: str
    entity_kind: str
    provisional: bool = False
    updated_at: Optional[str] = None


@dataclass(frozen=True)
class ClusterRecord:
    """Aggregate cluster metadata used for bijective largest-cluster-wins ordering."""

    resolved_id: str
    size: int
    created_at: str
    entity_kind: str = "person"
    updated_at: Optional[str] = None


@dataclass(frozen=True)
class ProvisionalEvent:
    """Buffered real-time resolution event awaiting optional warehouse write-back."""

    entity_key: str
    resolved_id: str
    entity_kind: str
    identifiers_json: str
    attributes_json: Optional[str]
    created_at: str
    flushed: bool = False


class ServingStore(ABC):
    """Abstract disk/external serving store scaling beyond 20M+ profiles."""

    backend_name: str = "custom"

    @abstractmethod
    def lookup_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str, limit: int = 1000
    ) -> List[str]:
        """Return up to `limit` entity_keys matching the scoped identifier."""

    @abstractmethod
    def count_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str
    ) -> int:
        """Return total entity count matching the scoped identifier."""

    @abstractmethod
    def get_membership(self, entity_key: str) -> Optional[MembershipRecord]:
        """Fetch membership record for a single entity_key."""

    @abstractmethod
    def get_memberships_batch(self, entity_keys: Sequence[str]) -> Dict[str, MembershipRecord]:
        """Batch-fetch membership records keyed by entity_key."""

    @abstractmethod
    def get_cluster(self, resolved_id: str) -> Optional[ClusterRecord]:
        """Fetch cluster metadata for a single resolved_id."""

    @abstractmethod
    def get_clusters_batch(self, resolved_ids: Sequence[str]) -> Dict[str, ClusterRecord]:
        """Batch-fetch cluster metadata keyed by resolved_id."""

    @abstractmethod
    def get_cluster_members(self, resolved_id: str, limit: int = 500) -> List[str]:
        """Return up to `limit` member entity_keys belonging to `resolved_id`."""

    @abstractmethod
    def get_entity_identifiers(self, entity_key: str) -> List[Tuple[str, str]]:
        """Return `(identifier_type, value_norm)` pairs indexed for `entity_key`."""

    @abstractmethod
    def get_golden_profile(self, resolved_id: str) -> Optional[Dict[str, Any]]:
        """Return golden profile dictionary for `resolved_id`, if present."""

    @abstractmethod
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
        """
        Atomically persist a provisional real-time resolution in the overlay store.

        Updates reverse identifier index, entity membership, merged cluster assignments,
        cluster stats (preserving earliest `created_at`), golden profile fill-in, and
        the provisional event queue. Returns the resulting cluster size.
        """

    @abstractmethod
    def bulk_upsert_memberships(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        """Upsert `(entity_key, resolved_id, entity_kind, updated_at)` and clear provisional flags."""

    @abstractmethod
    def bulk_upsert_identifiers(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        """Upsert `(entity_key, entity_kind, identifier_type, value_norm)` rows."""

    @abstractmethod
    def bulk_upsert_clusters(self, rows: Sequence[Tuple[str, int, str, str]]) -> int:
        """Upsert `(resolved_id, cluster_size, created_at, entity_kind)` rows."""

    @abstractmethod
    def bulk_upsert_profiles(self, rows: Sequence[Tuple[str, Dict[str, Any]]]) -> int:
        """Upsert `(resolved_id, profile_dict)` rows."""

    def replace_entity_identifiers_batch(
        self,
        entity_keys: Sequence[str],
        rows: Sequence[Tuple[str, str, str, str]],
    ) -> int:
        """Remove old identifier mappings for `entity_keys`, then upsert `rows`."""
        if entity_keys:
            self.delete_entity_identifiers(entity_keys)
        return self.bulk_upsert_identifiers(rows)

    @abstractmethod
    def delete_entity_identifiers(self, entity_keys: Sequence[str]) -> int:
        """Delete reverse and forward identifier mappings for the given `entity_keys`."""

    @abstractmethod
    def delete_entities(self, entity_keys: Sequence[str]) -> int:
        """Remove entities from memberships, identifiers, and provisional queue."""

    @abstractmethod
    def delete_clusters(self, resolved_ids: Sequence[str]) -> int:
        """Remove retired/purged clusters and their golden profiles."""

    @abstractmethod
    def clear_synced_data(self) -> None:
        """Clear all indexed data before a full chunked bootstrap sync."""

    @abstractmethod
    def list_unflushed_provisional(self, limit: int = 5000) -> List[ProvisionalEvent]:
        """Return up to `limit` unflushed provisional events for optional warehouse write-back."""

    @abstractmethod
    def mark_provisional_flushed(self, entity_keys: Sequence[str]) -> int:
        """Mark provisional events as flushed after landing-table write-back."""

    @abstractmethod
    def get_sync_state(self) -> Dict[str, Any]:
        """Return persisted warehouse sync watermark metadata."""

    @abstractmethod
    def set_sync_state(self, state: Dict[str, Any]) -> None:
        """Persist warehouse sync watermark metadata."""

    @abstractmethod
    def stats(self) -> Dict[str, Any]:
        """Return serving store health and row-count statistics."""

    @abstractmethod
    def close(self) -> None:
        """Release underlying connections/resources."""


def create_serving_store(config: RealtimeConfig) -> ServingStore:
    """Instantiate the configured `ServingStore` (built-in or `idr.realtime_stores` plugin)."""
    backend = (config.backend or "sqlite").strip().lower()
    if backend == "sqlite":
        from .sqlite_store import SQLiteServingStore

        return SQLiteServingStore(config.sqlite_path)
    if backend == "postgres":
        from .postgres_store import PostgresServingStore

        return PostgresServingStore(config)
    if backend == "redis":
        from .redis_store import RedisServingStore

        return RedisServingStore(config)

    # Check third-party entry points (`idr.realtime_stores`)
    try:
        eps = entry_points(group="idr.realtime_stores")
    except Exception as exc:
        logger.warning("Failed to inspect idr.realtime_stores entry points: %s", exc)
        eps = ()

    for ep in eps:
        if ep.name.strip().lower() == backend:
            factory = ep.load()
            return factory(config)

    raise ValueError(
        f"Unsupported realtime backend '{backend}'. "
        "Supported built-ins: sqlite, postgres, redis (or register via idr.realtime_stores entry point)."
    )
