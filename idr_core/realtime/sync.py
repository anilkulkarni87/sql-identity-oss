"""4-dialect chunked keyset bootstrap, O(Δ) incremental sync, and optional flush."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from ..adapters.base import IDRAdapter, get_dialect_config
from ..config.validators import validate_fqn
from .config import RealtimeConfig, resolve_realtime_config
from .store import ServingStore, create_serving_store

logger = logging.getLogger(__name__)


def _esc(val: Any) -> str:
    """Escape single quotes for portable 4-dialect SQL string literals."""
    return str(val).replace("'", "''")


def _ts_str(val: Any) -> str:
    if val is None:
        return datetime.now(timezone.utc).isoformat()
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


def _in_clause(values: Sequence[str]) -> str:
    return ", ".join(f"'{_esc(v)}'" for v in values)


def _entity_kind_for_key(entity_key: str, source_kinds: Dict[str, str]) -> str:
    prefix = entity_key.split(":", 1)[0] if ":" in entity_key else entity_key
    return source_kinds.get(prefix, "person")


class WarehouseSyncer:
    """
    Streams warehouse `idr_out.*` tables into a `ServingStore` using 4-dialect safe
    keyset pagination (never loads full tables into Python RAM).
    """

    def __init__(self, adapter: IDRAdapter, store: ServingStore, config: RealtimeConfig) -> None:
        self.adapter = adapter
        self.store = store
        self.config = config
        self._dialect = get_dialect_config(adapter.dialect)

    def _load_source_kinds(self) -> Dict[str, str]:
        if not self.adapter.table_exists("idr_meta.source_table"):
            return {}
        try:
            rows = self.adapter.query("SELECT table_id, entity_kind FROM idr_meta.source_table")
        except Exception:
            rows = self.adapter.query("SELECT table_id FROM idr_meta.source_table")
        out: Dict[str, str] = {}
        for r in rows:
            tid = str(r.get("table_id") or "").strip()
            if tid:
                kind = str(r.get("entity_kind") or "person").strip().lower() or "person"
                out[tid] = kind
        return out

    def _latest_successful_run(self) -> Tuple[Optional[str], Optional[str]]:
        if not self.adapter.table_exists("idr_out.run_history"):
            return None, None
        rows = self.adapter.query(
            "SELECT run_id, ended_at FROM idr_out.run_history "
            "WHERE status LIKE 'SUCCESS%' "
            "ORDER BY ended_at DESC, run_id DESC LIMIT 1"
        )
        if not rows:
            return None, None
        rid = str(rows[0].get("run_id") or "") or None
        ended = _ts_str(rows[0].get("ended_at")) if rows[0].get("ended_at") is not None else None
        return rid, ended

    def _runs_since(self, last_run_id: str, last_synced_at: Optional[str]) -> List[str]:
        if not self.adapter.table_exists("idr_out.run_history"):
            return []
        if last_synced_at:
            sql = (
                "SELECT run_id FROM idr_out.run_history "
                f"WHERE status LIKE 'SUCCESS%' AND run_id <> '{_esc(last_run_id)}' "
                f"AND ended_at >= '{_esc(last_synced_at)}' "
                "ORDER BY ended_at ASC, run_id ASC"
            )
        else:
            sql = (
                "SELECT run_id FROM idr_out.run_history "
                f"WHERE status LIKE 'SUCCESS%' AND run_id <> '{_esc(last_run_id)}' "
                "ORDER BY ended_at ASC, run_id ASC"
            )
        try:
            rows = self.adapter.query(sql)
        except Exception:
            # Fallback for strict TIMESTAMP comparison dialects (BigQuery / DuckDB)
            rows = self.adapter.query(
                "SELECT run_id, ended_at FROM idr_out.run_history "
                "WHERE status LIKE 'SUCCESS%' ORDER BY ended_at ASC, run_id ASC"
            )
            found = False
            after: List[str] = []
            for r in rows:
                rid = str(r.get("run_id") or "")
                if rid == last_run_id:
                    found = True
                    continue
                if found and rid:
                    after.append(rid)
            return after
        return [str(r["run_id"]) for r in rows if r.get("run_id")]

    def _build_membership_query(
        self, last_ek: Optional[str], run_ids: Optional[Sequence[str]], batch: int
    ) -> str:
        conds: List[str] = []
        if last_ek is not None:
            conds.append(f"entity_key > '{_esc(last_ek)}'")
        if run_ids:
            conds.append(f"run_id IN ({_in_clause(run_ids)})")
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        return (
            "SELECT entity_key, resolved_id, updated_at "
            f"FROM idr_out.identity_resolved_membership_current{where} "
            f"ORDER BY entity_key LIMIT {int(batch)}"
        )

    def _build_cluster_query(
        self, last_cid: Optional[str], run_ids: Optional[Sequence[str]], batch: int
    ) -> str:
        conds: List[str] = []
        if last_cid is not None:
            conds.append(f"resolved_id > '{_esc(last_cid)}'")
        if run_ids:
            conds.append(f"run_id IN ({_in_clause(run_ids)})")
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        return (
            "SELECT resolved_id, cluster_size, updated_at "
            f"FROM idr_out.identity_clusters_current{where} "
            f"ORDER BY resolved_id LIMIT {int(batch)}"
        )

    def _build_identifier_query(
        self,
        last_cursor: Optional[Tuple[str, str, str]],
        run_ids: Optional[Sequence[str]],
        batch: int,
    ) -> str:
        conds: List[str] = []
        if last_cursor is not None:
            le, lt, lv = (_esc(last_cursor[0]), _esc(last_cursor[1]), _esc(last_cursor[2]))
            # Explicit lexicographical expansion (BigQuery rejects tuple inequality syntax)
            conds.append(
                f"(entity_key > '{le}' OR "
                f"(entity_key = '{le}' AND (identifier_type > '{lt}' OR "
                f"(identifier_type = '{lt}' AND identifier_value_norm > '{lv}'))))"
            )
        if run_ids:
            conds.append(f"run_id IN ({_in_clause(run_ids)})")
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        return (
            "SELECT entity_key, identifier_type, identifier_value_norm "
            f"FROM idr_out.identity_identifiers_current{where} "
            f"ORDER BY entity_key, identifier_type, identifier_value_norm LIMIT {int(batch)}"
        )

    def _build_profile_query(
        self, last_cid: Optional[str], run_ids: Optional[Sequence[str]], batch: int
    ) -> str:
        conds: List[str] = []
        if last_cid is not None:
            conds.append(f"resolved_id > '{_esc(last_cid)}'")
        if run_ids:
            conds.append(f"run_id IN ({_in_clause(run_ids)})")
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        return (
            f"SELECT * FROM idr_out.golden_profiles{where} "
            f"ORDER BY resolved_id LIMIT {int(batch)}"
        )

    def _stream_memberships(
        self, source_kinds: Dict[str, str], run_ids: Optional[Sequence[str]] = None
    ) -> Tuple[int, Set[str]]:
        if not self.adapter.table_exists("idr_out.identity_resolved_membership_current"):
            return 0, set()
        batch = int(self.config.sync_batch_size)
        last_ek: Optional[str] = None
        total = 0
        touched_eks: Set[str] = set()
        while True:
            rows = self.adapter.query(self._build_membership_query(last_ek, run_ids, batch))
            if not rows:
                break
            payload = []
            for r in rows:
                ek = str(r["entity_key"])
                cid = str(r["resolved_id"])
                ts = _ts_str(r.get("updated_at"))
                payload.append((ek, cid, _entity_kind_for_key(ek, source_kinds), ts))
                if run_ids is not None:
                    touched_eks.add(ek)
            total += self.store.bulk_upsert_memberships(payload)
            last_ek = str(rows[-1]["entity_key"])
            if len(rows) < batch:
                break
        return total, touched_eks

    def _stream_clusters(
        self, source_kinds: Dict[str, str], run_ids: Optional[Sequence[str]] = None
    ) -> int:
        if not self.adapter.table_exists("idr_out.identity_clusters_current"):
            return 0
        batch = int(self.config.sync_batch_size)
        last_cid: Optional[str] = None
        total = 0
        while True:
            rows = self.adapter.query(self._build_cluster_query(last_cid, run_ids, batch))
            if not rows:
                break
            payload = [
                (
                    str(r["resolved_id"]),
                    int(r.get("cluster_size") or 1),
                    _ts_str(r.get("updated_at")),
                    _entity_kind_for_key(str(r["resolved_id"]), source_kinds),
                )
                for r in rows
            ]
            total += self.store.bulk_upsert_clusters(payload)
            last_cid = str(rows[-1]["resolved_id"])
            if len(rows) < batch:
                break
        return total

    def _stream_identifiers(
        self,
        source_kinds: Dict[str, str],
        run_ids: Optional[Sequence[str]] = None,
        replace_eks: Optional[Set[str]] = None,
    ) -> int:
        if not self.adapter.table_exists("idr_out.identity_identifiers_current"):
            return 0
        batch = int(self.config.sync_batch_size)
        if replace_eks:
            self.store.delete_entity_identifiers(sorted(replace_eks))
        last_cursor: Optional[Tuple[str, str, str]] = None
        total = 0
        while True:
            rows = self.adapter.query(self._build_identifier_query(last_cursor, run_ids, batch))
            if not rows:
                break
            payload = [
                (
                    str(r["entity_key"]),
                    _entity_kind_for_key(str(r["entity_key"]), source_kinds),
                    str(r["identifier_type"]),
                    str(r["identifier_value_norm"]),
                )
                for r in rows
                if r.get("entity_key") and r.get("identifier_type") and r.get("identifier_value_norm")
            ]
            total += self.store.bulk_upsert_identifiers(payload)
            last = rows[-1]
            last_cursor = (
                str(last["entity_key"]),
                str(last["identifier_type"]),
                str(last["identifier_value_norm"]),
            )
            if len(rows) < batch:
                break
        return total

    def _stream_profiles(self, run_ids: Optional[Sequence[str]] = None) -> int:
        if not self.config.include_golden_profiles:
            return 0
        if not self.adapter.table_exists("idr_out.golden_profiles"):
            return 0
        batch = int(self.config.sync_batch_size)
        last_cid: Optional[str] = None
        total = 0
        while True:
            rows = self.adapter.query(self._build_profile_query(last_cid, run_ids, batch))
            if not rows:
                break
            payload: List[Tuple[str, Dict[str, Any]]] = []
            for r in rows:
                cid = str(r["resolved_id"])
                prof = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()}
                payload.append((cid, prof))
            total += self.store.bulk_upsert_profiles(payload)
            last_cid = str(rows[-1]["resolved_id"])
            if len(rows) < batch:
                break
        return total

    def _prune_retired_clusters(self, run_ids: Sequence[str]) -> int:
        retired: Set[str] = set()
        if run_ids and self.adapter.table_exists("idr_out.resolved_id_crosswalk"):
            rows = self.adapter.query(
                "SELECT previous_resolved_id, current_resolved_id, change_type "
                f"FROM idr_out.resolved_id_crosswalk WHERE run_id IN ({_in_clause(run_ids)})"
            )
            for r in rows:
                prev_id = r.get("previous_resolved_id")
                curr_id = r.get("current_resolved_id")
                ctype = str(r.get("change_type") or "").upper()
                if prev_id and (prev_id != curr_id or "DELETE" in ctype or "RETIRE" in ctype):
                    retired.add(str(prev_id))
        if run_ids and self.adapter.table_exists("idr_out.identity_activation_delta"):
            rows = self.adapter.query(
                "SELECT resolved_id, activation_status FROM idr_out.identity_activation_delta "
                f"WHERE run_id IN ({_in_clause(run_ids)}) "
                "AND activation_status IN ('RETIRED_MERGED', 'RETIRED_DELETED')"
            )
            for r in rows:
                if r.get("resolved_id"):
                    retired.add(str(r["resolved_id"]))
        return self.store.delete_clusters(sorted(retired)) if retired else 0

    def sync_full(self) -> Dict[str, Any]:
        """Perform a bounded-RAM, keyset-paginated full bootstrap sync."""
        source_kinds = self._load_source_kinds()
        latest_run_id, latest_ended_at = self._latest_successful_run()
        self.store.clear_synced_data()

        memberships, _ = self._stream_memberships(source_kinds)
        clusters = self._stream_clusters(source_kinds)
        identifiers = self._stream_identifiers(source_kinds)
        profiles = self._stream_profiles()

        state = {
            "mode": "full",
            "last_synced_run_id": latest_run_id,
            "last_synced_at": latest_ended_at or datetime.now(timezone.utc).isoformat(),
            "synced_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        self.store.set_sync_state(state)
        return {
            "mode": "full",
            "skipped": False,
            "run_id": latest_run_id,
            "memberships_synced": memberships,
            "clusters_synced": clusters,
            "identifiers_synced": identifiers,
            "profiles_synced": profiles,
            "clusters_retired": 0,
        }

    def sync_incremental(self) -> Dict[str, Any]:
        """Sync only rows changed since the last synced warehouse run (`O(Δ)`)."""
        prev_state = self.store.get_sync_state()
        last_run_id = prev_state.get("last_synced_run_id")
        if not last_run_id:
            return self.sync_full()

        changed_runs = self._runs_since(str(last_run_id), prev_state.get("last_synced_at"))
        latest_run_id, latest_ended_at = self._latest_successful_run()
        if not changed_runs:
            return {
                "mode": "incremental",
                "skipped": True,
                "reason": "up_to_date",
                "run_id": latest_run_id or last_run_id,
                "memberships_synced": 0,
                "clusters_synced": 0,
                "identifiers_synced": 0,
                "profiles_synced": 0,
                "clusters_retired": 0,
            }

        source_kinds = self._load_source_kinds()
        memberships, touched_eks = self._stream_memberships(source_kinds, run_ids=changed_runs)
        clusters = self._stream_clusters(source_kinds, run_ids=changed_runs)
        identifiers = self._stream_identifiers(
            source_kinds, run_ids=changed_runs, replace_eks=touched_eks
        )
        profiles = self._stream_profiles(run_ids=changed_runs)
        retired = self._prune_retired_clusters(changed_runs)

        state = {
            "mode": "incremental",
            "last_synced_run_id": latest_run_id or changed_runs[-1],
            "last_synced_at": latest_ended_at or datetime.now(timezone.utc).isoformat(),
            "synced_at_utc": datetime.now(timezone.utc).isoformat(),
            "runs_applied": changed_runs,
        }
        self.store.set_sync_state(state)
        return {
            "mode": "incremental",
            "skipped": False,
            "run_id": state["last_synced_run_id"],
            "runs_applied": changed_runs,
            "memberships_synced": memberships,
            "clusters_synced": clusters,
            "identifiers_synced": identifiers,
            "profiles_synced": profiles,
            "clusters_retired": retired,
        }

    def build_flush_ddl(self) -> str:
        """Build 4-dialect single-statement DDL for the opt-in provisional landing table."""
        table = validate_fqn(self.config.write_back_table or "", "realtime.write_back_table")
        str_t = self._dialect["string_type"]
        return (
            f"CREATE TABLE IF NOT EXISTS {table} ("
            f"entity_key {str_t}, resolved_id {str_t}, entity_kind {str_t}, "
            f"identifiers_json {str_t}, attributes_json {str_t}, created_at {str_t})"
        )

    def build_flush_insert_sql(self, events: Sequence[Any]) -> str:
        """Build single-statement explicit-column INSERT for provisional events."""
        table = validate_fqn(self.config.write_back_table or "", "realtime.write_back_table")
        rows_sql = []
        for ev in events:
            attrs = f"'{_esc(ev.attributes_json)}'" if ev.attributes_json is not None else "NULL"
            rows_sql.append(
                f"('{_esc(ev.entity_key)}', '{_esc(ev.resolved_id)}', '{_esc(ev.entity_kind)}', "
                f"'{_esc(ev.identifiers_json)}', {attrs}, '{_esc(ev.created_at)}')"
            )
        return (
            f"INSERT INTO {table} "
            "(entity_key, resolved_id, entity_kind, identifiers_json, attributes_json, created_at) "
            f"VALUES {', '.join(rows_sql)}"
        )

    def flush_provisional_to_warehouse(self, batch_size: int = 500) -> Dict[str, Any]:
        """
        Flush buffered provisional events to the opt-in `write_back_table`.

        Raises `ValueError` when `write_back_table` is unset (overlay-only default mode).
        Never mutates `idr_out.*_current` tables directly.
        """
        if not self.config.write_back_table:
            raise ValueError(
                "Provisional flush requires realtime.write_back_table to be configured "
                "(default mode is overlay-only; idr_out.*_current tables are never mutated directly)."
            )
        self.adapter.execute(self.build_flush_ddl())
        flushed_total = 0
        while True:
            events = self.store.list_unflushed_provisional(limit=batch_size)
            if not events:
                break
            self.adapter.execute(self.build_flush_insert_sql(events))
            self.store.mark_provisional_flushed([ev.entity_key for ev in events])
            flushed_total += len(events)
            if len(events) < batch_size:
                break
        return {"table": self.config.write_back_table, "events_flushed": flushed_total}


def maybe_sync_realtime_after_run(adapter: IDRAdapter, run_id: Optional[str]) -> Optional[Dict[str, Any]]:
    """Zero-overhead post-run hook: runs only if `enabled=True` AND `auto_sync_after_run=True`."""
    try:
        cfg = resolve_realtime_config(adapter)
        if not cfg.enabled or not cfg.auto_sync_after_run:
            return None
        store = create_serving_store(cfg)
        try:
            syncer = WarehouseSyncer(adapter, store, cfg)
            return syncer.sync_incremental()
        finally:
            store.close()
    except Exception as exc:
        logger.warning("Post-run realtime incremental sync failed (run_id=%s): %s", run_id, exc)
        return None


def maybe_evict_realtime_rtbf(
    adapter: IDRAdapter,
    entity_keys: Sequence[str],
    resolved_ids: Sequence[str],
) -> int:
    """Zero-overhead RTBF eviction hook: evicts purged records when real-time is enabled."""
    try:
        cfg = resolve_realtime_config(adapter)
        if not cfg.enabled:
            return 0
        store = create_serving_store(cfg)
        try:
            removed = store.delete_entities(entity_keys)
            removed += store.delete_clusters(resolved_ids)
            return removed
        finally:
            store.close()
    except Exception as exc:
        logger.warning("RTBF realtime store eviction failed: %s", exc)
        return 0
