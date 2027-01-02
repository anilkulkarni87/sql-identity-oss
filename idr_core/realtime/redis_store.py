"""Redis / Redis Cluster ServingStore (20M-500M+ profiles, sub-2ms p95)."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .config import RealtimeConfig
from .store import ClusterRecord, MembershipRecord, ProvisionalEvent, ServingStore

_SEP = "\x1f"
_PIPE_CHUNK = 2000


def _import_redis():
    try:
        import redis  # type: ignore[import-not-found]
    except ImportError as exc:
        raise ImportError(
            "Install Redis realtime support with: "
            "pip install 'sql-identity-resolution[realtime-redis]'"
        ) from exc
    return redis


class RedisServingStore(ServingStore):
    """
    Cluster-sharded Redis `ServingStore`.

    Uses per-entity and per-cluster keys (`{prefix}:ent:{ek}`, `{prefix}:cl:{cid}`,
    `{prefix}:cmem:{cid}`, `{prefix}:gp:{cid}`, `{prefix}:id:{kind}:{type}:{val}`)
    so keys distribute evenly across Redis Cluster hash slots at 20M-500M+ scale.
    """

    backend_name = "redis"

    def __init__(self, config: RealtimeConfig, *, client: Any = None) -> None:
        self.prefix = (config.redis_prefix or "idr:rt").rstrip(":")
        self._owns_client = False
        if client is not None:
            self._client = client
        else:
            url = config.resolved_redis_url()
            if not url:
                raise ValueError(
                    f"Redis realtime backend requires URL via env '{config.redis_url_env}' "
                    "or config.redis_url."
                )
            redis = _import_redis()
            self._client = redis.Redis.from_url(url, decode_responses=True)
            self._owns_client = True

    def _id_key(self, kind: str, id_type: str, val: str) -> str:
        return f"{self.prefix}:id:{kind}:{id_type}:{val}"

    def _eids_key(self, ek: str) -> str:
        return f"{self.prefix}:eids:{ek}"

    def _ent_key(self, ek: str) -> str:
        return f"{self.prefix}:ent:{ek}"

    def _cl_key(self, cid: str) -> str:
        return f"{self.prefix}:cl:{cid}"

    def _cmem_key(self, cid: str) -> str:
        return f"{self.prefix}:cmem:{cid}"

    def _gp_key(self, cid: str) -> str:
        return f"{self.prefix}:gp:{cid}"

    def _prov_key(self) -> str:
        return f"{self.prefix}:prov"

    def _meta_key(self) -> str:
        return f"{self.prefix}:meta"

    def _registry_keys(self) -> Tuple[str, str, str, str]:
        return (
            f"{self.prefix}:idx:ents",
            f"{self.prefix}:idx:cls",
            f"{self.prefix}:idx:ids",
            f"{self.prefix}:idx:gps",
        )

    def lookup_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str, limit: int = 1000
    ) -> List[str]:
        members = self._client.smembers(self._id_key(entity_kind, identifier_type, value_norm))
        return sorted(members)[: int(limit)]

    def count_entities_by_identifier(
        self, entity_kind: str, identifier_type: str, value_norm: str
    ) -> int:
        return int(self._client.scard(self._id_key(entity_kind, identifier_type, value_norm)) or 0)

    def get_membership(self, entity_key: str) -> Optional[MembershipRecord]:
        raw = self._client.get(self._ent_key(entity_key))
        if not raw:
            return None
        d = json.loads(raw)
        return MembershipRecord(
            entity_key=entity_key,
            resolved_id=d["resolved_id"],
            entity_kind=d["entity_kind"],
            provisional=bool(d.get("provisional", False)),
            updated_at=d.get("updated_at"),
        )

    def get_memberships_batch(self, entity_keys: Sequence[str]) -> Dict[str, MembershipRecord]:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return {}
        pipe = self._client.pipeline(transaction=False)
        for ek in keys:
            pipe.get(self._ent_key(ek))
        results = pipe.execute()
        out: Dict[str, MembershipRecord] = {}
        for ek, raw in zip(keys, results):
            if raw:
                d = json.loads(raw)
                out[ek] = MembershipRecord(
                    entity_key=ek,
                    resolved_id=d["resolved_id"],
                    entity_kind=d["entity_kind"],
                    provisional=bool(d.get("provisional", False)),
                    updated_at=d.get("updated_at"),
                )
        return out

    def get_cluster(self, resolved_id: str) -> Optional[ClusterRecord]:
        raw = self._client.get(self._cl_key(resolved_id))
        if not raw:
            return None
        d = json.loads(raw)
        return ClusterRecord(
            resolved_id=resolved_id,
            size=int(d["size"]),
            created_at=d["created_at"],
            entity_kind=d.get("entity_kind", "person"),
            updated_at=d.get("updated_at"),
        )

    def get_clusters_batch(self, resolved_ids: Sequence[str]) -> Dict[str, ClusterRecord]:
        cids = sorted({c for c in resolved_ids if c})
        if not cids:
            return {}
        pipe = self._client.pipeline(transaction=False)
        for cid in cids:
            pipe.get(self._cl_key(cid))
        results = pipe.execute()
        out: Dict[str, ClusterRecord] = {}
        for cid, raw in zip(cids, results):
            if raw:
                d = json.loads(raw)
                out[cid] = ClusterRecord(
                    resolved_id=cid,
                    size=int(d["size"]),
                    created_at=d["created_at"],
                    entity_kind=d.get("entity_kind", "person"),
                    updated_at=d.get("updated_at"),
                )
        return out

    def get_cluster_members(self, resolved_id: str, limit: int = 500) -> List[str]:
        return sorted(self._client.smembers(self._cmem_key(resolved_id)))[: int(limit)]

    def get_entity_identifiers(self, entity_key: str) -> List[Tuple[str, str]]:
        raw_items = self._client.smembers(self._eids_key(entity_key))
        pairs: List[Tuple[str, str]] = []
        for token in raw_items:
            parts = token.split(_SEP, 2)
            if len(parts) == 3:
                pairs.append((parts[1], parts[2]))
        return sorted(pairs)

    def get_golden_profile(self, resolved_id: str) -> Optional[Dict[str, Any]]:
        raw = self._client.get(self._gp_key(resolved_id))
        return json.loads(raw) if raw else None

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
        prev = self.get_membership(entity_key)
        prev_cid = prev.resolved_id if prev else None
        merged_list = [cid for cid in merged_from_ids if cid and cid != resolved_id]

        # 1. Replace entity's identifier reverse index
        self.delete_entity_identifiers([entity_key])

        win_cl = self.get_cluster(resolved_id)
        earliest_created = win_cl.created_at if win_cl else now_ts
        win_size = win_cl.size if win_cl else 0

        pipe = self._client.pipeline(transaction=False)
        for it, val in identifiers:
            token = f"{entity_kind}{_SEP}{it}{_SEP}{val}"
            pipe.sadd(self._id_key(entity_kind, it, val), entity_key)
            pipe.sadd(self._eids_key(entity_key), token)
            pipe.sadd(self._registry_keys()[2], self._id_key(entity_kind, it, val))

        # 2. Reassign merged clusters into winning cluster
        for m_cid in merged_list:
            m_cl = self.get_cluster(m_cid)
            if m_cl:
                if m_cl.created_at < earliest_created:
                    earliest_created = m_cl.created_at
                win_size += m_cl.size
            for m_ek in self._client.smembers(self._cmem_key(m_cid)):
                m_prev = self.get_membership(m_ek)
                m_kind = m_prev.entity_kind if m_prev else entity_kind
                pipe.set(
                    self._ent_key(m_ek),
                    json.dumps(
                        {
                            "resolved_id": resolved_id,
                            "entity_kind": m_kind,
                            "provisional": True,
                            "updated_at": now_ts,
                        }
                    ),
                )
                pipe.sadd(self._cmem_key(resolved_id), m_ek)
            pipe.delete(self._cmem_key(m_cid), self._cl_key(m_cid), self._gp_key(m_cid))
            pipe.srem(self._registry_keys()[1], m_cid)
            pipe.srem(self._registry_keys()[3], m_cid)

        # 3. Update entity membership
        if prev_cid and prev_cid != resolved_id and prev_cid not in merged_list:
            pipe.srem(self._cmem_key(prev_cid), entity_key)
        pipe.set(
            self._ent_key(entity_key),
            json.dumps(
                {
                    "resolved_id": resolved_id,
                    "entity_kind": entity_kind,
                    "provisional": True,
                    "updated_at": now_ts,
                }
            ),
        )
        pipe.sadd(self._cmem_key(resolved_id), entity_key)
        pipe.sadd(self._registry_keys()[0], entity_key)
        pipe.execute()

        # 4. Recompute cluster size & update previous cluster if shrunk
        if prev_cid and prev_cid != resolved_id and prev_cid not in merged_list:
            prev_cnt = int(self._client.scard(self._cmem_key(prev_cid)) or 0)
            if prev_cnt == 0:
                self.delete_clusters([prev_cid])
            else:
                prev_cl = self.get_cluster(prev_cid)
                self._client.set(
                    self._cl_key(prev_cid),
                    json.dumps(
                        {
                            "size": prev_cnt,
                            "created_at": prev_cl.created_at if prev_cl else now_ts,
                            "entity_kind": prev_cl.entity_kind if prev_cl else entity_kind,
                            "updated_at": now_ts,
                        }
                    ),
                )

        actual_cnt = int(self._client.scard(self._cmem_key(resolved_id)) or 0)
        final_size = max(actual_cnt, win_size, 1)

        pipe2 = self._client.pipeline(transaction=False)
        pipe2.set(
            self._cl_key(resolved_id),
            json.dumps(
                {
                    "size": final_size,
                    "created_at": earliest_created,
                    "entity_kind": entity_kind,
                    "updated_at": now_ts,
                }
            ),
        )
        pipe2.sadd(self._registry_keys()[1], resolved_id)

        if attributes:
            prof = self.get_golden_profile(resolved_id) or {"resolved_id": resolved_id}
            for ak, av in attributes.items():
                if av is not None and (ak not in prof or prof[ak] is None):
                    prof[ak] = av
            pipe2.set(self._gp_key(resolved_id), json.dumps(prof, default=str))
            pipe2.sadd(self._registry_keys()[3], resolved_id)

        pipe2.hset(
            self._prov_key(),
            entity_key,
            json.dumps(
                {
                    "entity_key": entity_key,
                    "resolved_id": resolved_id,
                    "entity_kind": entity_kind,
                    "identifiers_json": json.dumps(
                        [{"type": it, "value": val} for it, val in identifiers]
                    ),
                    "attributes_json": json.dumps(attributes, default=str) if attributes else None,
                    "created_at": now_ts,
                    "flushed": False,
                }
            ),
        )
        pipe2.execute()
        return final_size

    def bulk_upsert_memberships(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        r_ents = self._registry_keys()[0]
        prov_key = self._prov_key()
        for i in range(0, len(rows), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for ek, cid, kind, ts in rows[i : i + _PIPE_CHUNK]:
                pipe.set(
                    self._ent_key(ek),
                    json.dumps(
                        {
                            "resolved_id": cid,
                            "entity_kind": kind,
                            "provisional": False,
                            "updated_at": ts,
                        }
                    ),
                )
                pipe.sadd(self._cmem_key(cid), ek)
                pipe.sadd(r_ents, ek)
                pipe.hdel(prov_key, ek)
            pipe.execute()
        return len(rows)

    def bulk_upsert_identifiers(self, rows: Sequence[Tuple[str, str, str, str]]) -> int:
        if not rows:
            return 0
        r_ids = self._registry_keys()[2]
        for i in range(0, len(rows), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for ek, kind, it, val in rows[i : i + _PIPE_CHUNK]:
                ik = self._id_key(kind, it, val)
                pipe.sadd(ik, ek)
                pipe.sadd(self._eids_key(ek), f"{kind}{_SEP}{it}{_SEP}{val}")
                pipe.sadd(r_ids, ik)
            pipe.execute()
        return len(rows)

    def bulk_upsert_clusters(self, rows: Sequence[Tuple[str, int, str, str]]) -> int:
        if not rows:
            return 0
        r_cls = self._registry_keys()[1]
        for i in range(0, len(rows), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for cid, sz, ts, kind in rows[i : i + _PIPE_CHUNK]:
                pipe.set(
                    self._cl_key(cid),
                    json.dumps(
                        {"size": int(sz), "created_at": ts, "entity_kind": kind, "updated_at": ts}
                    ),
                )
                pipe.sadd(r_cls, cid)
            pipe.execute()
        return len(rows)

    def bulk_upsert_profiles(self, rows: Sequence[Tuple[str, Dict[str, Any]]]) -> int:
        if not rows:
            return 0
        r_gps = self._registry_keys()[3]
        for i in range(0, len(rows), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for cid, prof in rows[i : i + _PIPE_CHUNK]:
                pipe.set(self._gp_key(cid), json.dumps(prof, default=str))
                pipe.sadd(r_gps, cid)
            pipe.execute()
        return len(rows)

    def delete_entity_identifiers(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        removed = 0
        for i in range(0, len(keys), _PIPE_CHUNK):
            batch = keys[i : i + _PIPE_CHUNK]
            read_pipe = self._client.pipeline(transaction=False)
            for ek in batch:
                read_pipe.smembers(self._eids_key(ek))
            all_tokens = read_pipe.execute()
            write_pipe = self._client.pipeline(transaction=False)
            for ek, tokens in zip(batch, all_tokens):
                for token in tokens or ():
                    parts = token.split(_SEP, 2)
                    if len(parts) == 3:
                        write_pipe.srem(self._id_key(parts[0], parts[1], parts[2]), ek)
                        removed += 1
                write_pipe.delete(self._eids_key(ek))
            write_pipe.execute()
        return removed

    def delete_entities(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        memberships = self.get_memberships_batch(keys)
        self.delete_entity_identifiers(keys)
        r_ents = self._registry_keys()[0]
        prov_key = self._prov_key()
        for i in range(0, len(keys), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for ek in keys[i : i + _PIPE_CHUNK]:
                m = memberships.get(ek)
                if m:
                    pipe.srem(self._cmem_key(m.resolved_id), ek)
                pipe.delete(self._ent_key(ek))
                pipe.srem(r_ents, ek)
                pipe.hdel(prov_key, ek)
            pipe.execute()
        return len(memberships)

    def delete_clusters(self, resolved_ids: Sequence[str]) -> int:
        cids = sorted({c for c in resolved_ids if c})
        if not cids:
            return 0
        r_cls = self._registry_keys()[1]
        r_gps = self._registry_keys()[3]
        for i in range(0, len(cids), _PIPE_CHUNK):
            pipe = self._client.pipeline(transaction=False)
            for cid in cids[i : i + _PIPE_CHUNK]:
                pipe.delete(self._cl_key(cid), self._gp_key(cid), self._cmem_key(cid))
                pipe.srem(r_cls, cid)
                pipe.srem(r_gps, cid)
            pipe.execute()
        return len(cids)

    def clear_synced_data(self) -> None:
        r_ents, r_cls, r_ids, r_gps = self._registry_keys()
        ents = self._client.smembers(r_ents)
        cls = self._client.smembers(r_cls)
        id_keys = self._client.smembers(r_ids)
        gps = self._client.smembers(r_gps)
        pipe = self._client.pipeline(transaction=False)
        for ek in ents:
            pipe.delete(self._ent_key(ek), self._eids_key(ek))
        for cid in cls:
            pipe.delete(self._cl_key(cid), self._cmem_key(cid))
        for ik in id_keys:
            pipe.delete(ik)
        for cid in gps:
            pipe.delete(self._gp_key(cid))
        pipe.delete(r_ents, r_cls, r_ids, r_gps, self._prov_key())
        pipe.execute()

    def list_unflushed_provisional(self, limit: int = 5000) -> List[ProvisionalEvent]:
        all_items = self._client.hgetall(self._prov_key()) or {}
        events: List[ProvisionalEvent] = []
        for raw in all_items.values():
            d = json.loads(raw)
            if not d.get("flushed", False):
                events.append(
                    ProvisionalEvent(
                        entity_key=d["entity_key"],
                        resolved_id=d["resolved_id"],
                        entity_kind=d["entity_kind"],
                        identifiers_json=d["identifiers_json"],
                        attributes_json=d.get("attributes_json"),
                        created_at=d["created_at"],
                        flushed=False,
                    )
                )
        events.sort(key=lambda e: (e.created_at, e.entity_key))
        return events[: int(limit)]

    def mark_provisional_flushed(self, entity_keys: Sequence[str]) -> int:
        keys = sorted({k for k in entity_keys if k})
        if not keys:
            return 0
        updated = 0
        for ek in keys:
            raw = self._client.hget(self._prov_key(), ek)
            if raw:
                d = json.loads(raw)
                d["flushed"] = True
                self._client.hset(self._prov_key(), ek, json.dumps(d))
                updated += 1
        return updated

    def get_sync_state(self) -> Dict[str, Any]:
        raw = self._client.hget(self._meta_key(), "sync_state")
        return json.loads(raw) if raw else {}

    def set_sync_state(self, state: Dict[str, Any]) -> None:
        self._client.hset(self._meta_key(), "sync_state", json.dumps(state, default=str))

    def stats(self) -> Dict[str, Any]:
        r_ents, r_cls, r_ids, r_gps = self._registry_keys()
        pending = len(self.list_unflushed_provisional(limit=10000))
        return {
            "backend": self.backend_name,
            "prefix": self.prefix,
            "entity_count": int(self._client.scard(r_ents) or 0),
            "cluster_count": int(self._client.scard(r_cls) or 0),
            "identifier_count": int(self._client.scard(r_ids) or 0),
            "profile_count": int(self._client.scard(r_gps) or 0),
            "provisional_pending_count": pending,
        }

    def close(self) -> None:
        if self._owns_client:
            close_fn = getattr(self._client, "close", None)
            if callable(close_fn):
                close_fn()
