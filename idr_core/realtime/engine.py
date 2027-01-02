"""Scalable real-time single-entity resolution engine backed by ServingStore."""

from __future__ import annotations

import hashlib
import itertools
import os
import re
import tempfile
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from ..canonicalizers import canonicalize_value_py
from ..composite_rules import (
    build_composite_token_py,
    parse_composite_spec,
    resolve_composite_identifier_type,
)
from .config import RealtimeConfig, resolve_realtime_config
from .store import ClusterRecord, ServingStore, create_serving_store
from .sync import WarehouseSyncer

_MAX_COMPOSITE_COMBOS = 32


@dataclass
class RealtimeResolveResult:
    """Result returned by `RealtimeIdentityEngine.resolve()`."""

    entity_key: str
    resolved_id: str
    entity_kind: str
    resolution_type: str  # NEW_SINGLETON | MATCHED_EXISTING | MERGED_CLUSTERS | SUPPRESSED
    provisional: bool
    matched_identifiers: List[str] = field(default_factory=list)
    excluded_identifiers: List[str] = field(default_factory=list)
    skipped_identifiers: List[str] = field(default_factory=list)
    merged_from_resolved_ids: List[str] = field(default_factory=list)
    canonicalized_identifiers: Dict[str, List[str]] = field(default_factory=dict)
    golden_profile: Optional[Dict[str, Any]] = None
    cluster_size: int = 1
    latency_ms: float = 0.0
    confidence_score: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _like_to_regex(pattern: str) -> re.Pattern[str]:
    eff = pattern if ("%" in pattern or "_" in pattern) else f"%{pattern}%"
    escaped = re.escape(eff).replace("%", ".*").replace("_", ".")
    return re.compile(f"^{escaped}$", re.IGNORECASE)


def _as_value_list(raw: Any) -> List[Any]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        return list(raw)
    return [raw]


def _sha256_hex(val: str) -> str:
    return hashlib.sha256(val.encode("utf-8")).hexdigest()


class RealtimeIdentityEngine:
    """
    Sub-10ms deterministic real-time resolution engine with full `main` parity.

    Only tiny metadata (`<10 MB`: rules, exclusions, overrides, suppression hashes,
    source `entity_kind` map) is kept in Python RAM. All 20M+ entity/cluster/identifier
    records live in the pluggable `ServingStore`.
    """

    def __init__(
        self,
        adapter: Any = None,
        store: Optional[ServingStore] = None,
        config: Optional[RealtimeConfig | Mapping[str, Any]] = None,
        auto_sync: bool = False,
    ) -> None:
        self.adapter = adapter
        self.config = resolve_realtime_config(adapter, override=config)
        self._owns_store = store is None
        self.store = store if store is not None else create_serving_store(self.config)
        self.syncer = WarehouseSyncer(adapter, self.store, self.config) if adapter is not None else None

        self._meta_lock = threading.RLock()
        self._exact_rules: List[Dict[str, Any]] = []
        self._composite_rules: List[Dict[str, Any]] = []
        self._source_kinds: Dict[str, str] = {}
        self._mappings: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._exclusions: List[Dict[str, Any]] = []
        self._force_links: Dict[str, Set[str]] = {}
        self._do_not_links: Set[Tuple[str, str]] = set()
        self._isolated_keys: Set[str] = set()
        self._suppressed_hashes: Set[str] = set()
        self._latencies: deque[float] = deque(maxlen=10000)

        if self.adapter is not None:
            self.refresh_metadata()
            if auto_sync:
                self.sync(full=not bool(self.store.get_sync_state().get("last_synced_run_id")))

    def refresh_metadata(self) -> None:
        """Reload tiny governance metadata (`<10 MB`) from `idr_meta.*`."""
        if self.adapter is None:
            return
        exact_rules: List[Dict[str, Any]] = []
        composite_rules: List[Dict[str, Any]] = []
        source_kinds: Dict[str, str] = {}
        mappings: Dict[Tuple[str, str], Dict[str, Any]] = {}
        exclusions: List[Dict[str, Any]] = []
        force_links: Dict[str, Set[str]] = {}
        do_not_links: Set[Tuple[str, str]] = set()
        isolated_keys: Set[str] = set()
        suppressed_hashes: Set[str] = set()

        if self.adapter.table_exists("idr_meta.rule"):
            try:
                rows = self.adapter.query(
                    "SELECT rule_id, identifier_type, canonicalize, max_group_size, priority, "
                    "confidence_weight, rule_type, composite_components_json "
                    "FROM idr_meta.rule WHERE is_active = TRUE ORDER BY priority ASC, rule_id ASC"
                )
            except Exception:
                rows = self.adapter.query(
                    "SELECT rule_id, identifier_type, canonicalize, max_group_size, priority "
                    "FROM idr_meta.rule WHERE is_active = TRUE ORDER BY priority ASC, rule_id ASC"
                )
            for r in rows:
                rtype = str(r.get("rule_type") or "EXACT").strip().upper()
                id_type = str(r.get("identifier_type") or "").strip().upper()
                raw_cw = r.get("confidence_weight")
                cw = float(raw_cw) if raw_cw is not None else 1.0
                if rtype in ("COMPOSITE_EXACT", "COMPOSITE"):
                    comps, hash_token = parse_composite_spec(r.get("composite_components_json"))
                    if len(comps) >= 2:
                        composite_rules.append(
                            {
                                "rule_id": str(r.get("rule_id") or ""),
                                "identifier_type": id_type or resolve_composite_identifier_type(r),
                                "max_group_size": int(r.get("max_group_size") or 10000),
                                "priority": int(r.get("priority") or 100),
                                "confidence_weight": cw,
                                "components": comps,
                                "hash_token": hash_token,
                            }
                        )
                elif id_type:
                    exact_rules.append(
                        {
                            "rule_id": str(r.get("rule_id") or ""),
                            "identifier_type": id_type,
                            "canonicalize": str(r.get("canonicalize") or "LOWERCASE"),
                            "max_group_size": int(r.get("max_group_size") or 10000),
                            "priority": int(r.get("priority") or 100),
                            "confidence_weight": cw,
                        }
                    )

        if self.adapter.table_exists("idr_meta.source_table"):
            try:
                rows = self.adapter.query("SELECT table_id, entity_kind FROM idr_meta.source_table")
            except Exception:
                rows = self.adapter.query("SELECT table_id FROM idr_meta.source_table")
            for r in rows:
                tid = str(r.get("table_id") or "").strip()
                if tid:
                    source_kinds[tid] = str(r.get("entity_kind") or "person").strip().lower() or "person"

        if self.adapter.table_exists("idr_meta.identifier_mapping"):
            try:
                rows = self.adapter.query(
                    "SELECT table_id, identifier_type, is_hashed, source_is_hashed, issuer_expr "
                    "FROM idr_meta.identifier_mapping"
                )
            except Exception:
                rows = self.adapter.query(
                    "SELECT table_id, identifier_type, is_hashed FROM idr_meta.identifier_mapping"
                )
            for r in rows:
                tid = str(r.get("table_id") or "").strip()
                it = str(r.get("identifier_type") or "").strip().upper()
                if tid and it:
                    mappings[(tid, it)] = {
                        "is_hashed": bool(r.get("is_hashed", False)),
                        "source_is_hashed": bool(r.get("source_is_hashed", False)),
                        "has_issuer": bool(r.get("issuer_expr") and str(r.get("issuer_expr")).strip()),
                    }

        if self.adapter.table_exists("idr_meta.identifier_exclusion"):
            rows = self.adapter.query(
                "SELECT identifier_type, identifier_value_pattern, match_type "
                "FROM idr_meta.identifier_exclusion"
            )
            for r in rows:
                it = str(r.get("identifier_type") or "").strip().upper()
                pat = str(r.get("identifier_value_pattern") or "")
                mtype = str(r.get("match_type") or "EXACT").strip().upper()
                if not pat:
                    continue
                compiled: Optional[re.Pattern[str]] = None
                if mtype == "LIKE" or (mtype != "REGEX" and ("%" in pat or "_" in pat)):
                    compiled = _like_to_regex(pat)
                    mtype = "LIKE"
                elif mtype == "REGEX":
                    try:
                        compiled = re.compile(pat, re.IGNORECASE)
                    except re.error:
                        continue
                exclusions.append(
                    {"identifier_type": it, "pattern": pat, "match_type": mtype, "regex": compiled}
                )

        if self.adapter.table_exists("idr_meta.identity_override"):
            rows = self.adapter.query(
                "SELECT override_type, entity_key_a, entity_key_b "
                "FROM idr_meta.identity_override WHERE is_active = TRUE"
            )
            for r in rows:
                otype = str(r.get("override_type") or "").strip().upper()
                ka = str(r.get("entity_key_a") or "").strip()
                kb = str(r.get("entity_key_b") or "").strip()
                if otype == "ISOLATE" and ka:
                    isolated_keys.add(ka)
                elif otype == "FORCE_LINK" and ka and kb:
                    force_links.setdefault(ka, set()).add(kb)
                    force_links.setdefault(kb, set()).add(ka)
                elif otype == "DO_NOT_LINK" and ka and kb:
                    pair = (ka, kb) if ka <= kb else (kb, ka)
                    do_not_links.add(pair)

        if self.adapter.table_exists("idr_meta.privacy_suppression"):
            rows = self.adapter.query("SELECT entity_key_hash FROM idr_meta.privacy_suppression")
            for r in rows:
                if r.get("entity_key_hash"):
                    suppressed_hashes.add(str(r["entity_key_hash"]).strip().lower())

        with self._meta_lock:
            self._exact_rules = exact_rules
            self._composite_rules = composite_rules
            self._source_kinds = source_kinds
            self._mappings = mappings
            self._exclusions = exclusions
            self._force_links = force_links
            self._do_not_links = do_not_links
            self._isolated_keys = isolated_keys
            self._suppressed_hashes = suppressed_hashes

    def _is_excluded(self, id_type: str, norm_val: str) -> bool:
        up_type = id_type.upper()
        low_val = norm_val.lower()
        for ex in self._exclusions:
            if ex["identifier_type"] not in ("", "*", "ALL", "ANY", up_type):
                continue
            mtype = ex["match_type"]
            if mtype == "EXACT":
                if low_val == ex["pattern"].strip().lower():
                    return True
            elif ex["regex"] is not None and ex["regex"].search(norm_val):
                return True
        return False

    def _is_do_not_link(self, ek_a: str, ek_b: str) -> bool:
        pair = (ek_a, ek_b) if ek_a <= ek_b else (ek_b, ek_a)
        return pair in self._do_not_links

    def _infer_entity_kind(self, entity_key: str, explicit: Optional[str]) -> str:
        if explicit and str(explicit).strip():
            return str(explicit).strip().lower()
        prefix = entity_key.split(":", 1)[0] if ":" in entity_key else entity_key
        return self._source_kinds.get(prefix, "person")

    def _should_hash_id(self, table_id: str, id_type: str) -> bool:
        env_hash = os.environ.get("IDR_HASH_PII", "").lower() in ("1", "true", "yes")
        if env_hash:
            return True
        info = self._mappings.get((table_id, id_type.upper()))
        if not info:
            return False
        return bool(info.get("is_hashed")) and not bool(info.get("source_is_hashed"))

    def resolve(
        self,
        entity_key: str,
        identifiers: Mapping[str, Any],
        *,
        entity_kind: Optional[str] = None,
        issuers: Optional[Mapping[str, str]] = None,
        attributes: Optional[Dict[str, Any]] = None,
        update_index: bool = True,
        include_profile: bool = True,
    ) -> RealtimeResolveResult:
        """Resolve a single entity against the pluggable `ServingStore`."""
        t0 = time.perf_counter()
        ek = str(entity_key).strip()
        table_id = ek.split(":", 1)[0] if ":" in ek else ek
        issuers_up = {str(k).upper(): str(v) for k, v in (issuers or {}).items() if v is not None}
        raw_ids_up = {str(k).upper(): _as_value_list(v) for k, v in (identifiers or {}).items()}

        with self._meta_lock:
            eff_kind = self._infer_entity_kind(ek, entity_kind)
            # 1. RTBF suppression guard
            if _sha256_hex(ek) in self._suppressed_hashes:
                latency = (time.perf_counter() - t0) * 1000.0
                self._latencies.append(latency)
                return RealtimeResolveResult(
                    entity_key=ek,
                    resolved_id=ek,
                    entity_kind=eff_kind,
                    resolution_type="SUPPRESSED",
                    provisional=False,
                    cluster_size=1,
                    latency_ms=round(latency, 3),
                )

            # 2. Canonicalize exact identifiers (multi-valued safe) + check exclusions
            rules_by_type: Dict[str, List[Dict[str, Any]]] = {}
            for r in self._exact_rules:
                rules_by_type.setdefault(r["identifier_type"], []).append(r)

            indexed_pairs: List[Tuple[str, str, int, float]] = []
            canon_map: Dict[str, List[str]] = {}
            excluded_types: Set[str] = set()

            for id_type, raw_vals in raw_ids_up.items():
                rule_list = rules_by_type.get(id_type)
                canon_spec = rule_list[0]["canonicalize"] if rule_list else "LOWERCASE"
                max_gs = rule_list[0]["max_group_size"] if rule_list else 10000
                cw = rule_list[0]["confidence_weight"] if rule_list else 1.0
                issuer_val = issuers_up.get(id_type)
                should_hash = self._should_hash_id(table_id, id_type)

                seen_vals: Set[str] = set()
                for rv in raw_vals:
                    norm = canonicalize_value_py(rv, canon_spec, issuer=issuer_val)
                    if norm is None:
                        continue
                    if self._is_excluded(id_type, norm):
                        excluded_types.add(id_type)
                        continue
                    final_val = _sha256_hex(norm) if should_hash else norm
                    if final_val in seen_vals:
                        continue
                    seen_vals.add(final_val)
                    canon_map.setdefault(id_type, []).append(final_val)
                    if rule_list:
                        indexed_pairs.append((id_type, final_val, max_gs, cw))

            # 3. Synthesize COMPOSITE_EXACT tokens (length-prefixed + SHA-256 by default)
            for comp_rule in self._composite_rules:
                comp_type = comp_rule["identifier_type"]
                comps = comp_rule["components"]
                per_comp_vals: List[List[str]] = []
                all_present = True
                for comp in comps:
                    ct = str(comp["identifier_type"]).upper()
                    c_canon = str(comp.get("canonicalize") or "LOWERCASE")
                    c_issuer = issuers_up.get(ct)
                    vals_for_c: List[str] = []
                    for rv in raw_ids_up.get(ct, []):
                        norm = canonicalize_value_py(rv, c_canon, issuer=c_issuer)
                        if norm is None:
                            continue
                        if self._is_excluded(ct, norm):
                            excluded_types.add(ct)
                            continue
                        if norm not in vals_for_c:
                            vals_for_c.append(norm)
                    if not vals_for_c:
                        all_present = False
                        break
                    per_comp_vals.append(vals_for_c)
                if not all_present:
                    continue
                any_comp_hashed = any(
                    self._should_hash_id(table_id, str(c["identifier_type"]).upper()) for c in comps
                )
                hash_tok = bool(comp_rule["hash_token"]) or any_comp_hashed
                comp_keys = [str(c["identifier_type"]).upper() for c in comps]
                for combo in itertools.islice(itertools.product(*per_comp_vals), _MAX_COMPOSITE_COMBOS):
                    tok = build_composite_token_py(
                        comps, dict(zip(comp_keys, combo)), hash_token=hash_tok
                    )
                    if tok and tok not in canon_map.get(comp_type, []):
                        canon_map.setdefault(comp_type, []).append(tok)
                        indexed_pairs.append(
                            (comp_type, tok, comp_rule["max_group_size"], comp_rule["confidence_weight"])
                        )

            # 4. Candidate cluster discovery (respecting ISOLATE, DO_NOT_LINK, FORCE_LINK, entity_kind)
            is_isolated = ek in self._isolated_keys
            matched_types: Set[str] = set()
            skipped_types: Set[str] = set()
            matched_weights: List[float] = []
            candidate_cids: Set[str] = set()

            existing_mem = self.store.get_membership(ek)
            if existing_mem is not None and not is_isolated:
                candidate_cids.add(existing_mem.resolved_id)

            if not is_isolated:
                forced_peers = sorted(self._force_links.get(ek, ()))
                if forced_peers:
                    f_mems = self.store.get_memberships_batch(forced_peers)
                    for peer_ek in forced_peers:
                        pm = f_mems.get(peer_ek)
                        candidate_cids.add(pm.resolved_id if pm else peer_ek)
                        matched_types.add("FORCE_LINK")
                        matched_weights.append(1.0)

                for id_type, val_norm, max_gs, cw in indexed_pairs:
                    cnt = self.store.count_entities_by_identifier(eff_kind, id_type, val_norm)
                    if cnt >= max_gs:
                        skipped_types.add(id_type)
                        continue
                    if cnt == 0:
                        continue
                    peer_keys = self.store.lookup_entities_by_identifier(
                        eff_kind, id_type, val_norm, limit=max_gs
                    )
                    allowed_peers = [
                        pk
                        for pk in peer_keys
                        if pk != ek
                        and pk not in self._isolated_keys
                        and not self._is_do_not_link(ek, pk)
                    ]
                    if not allowed_peers:
                        continue
                    peer_mems = self.store.get_memberships_batch(allowed_peers)
                    for pk in allowed_peers:
                        pm = peer_mems.get(pk)
                        if pm and pm.entity_kind == eff_kind:
                            candidate_cids.add(pm.resolved_id)
                            matched_types.add(id_type)
                            matched_weights.append(cw)

            # 5. Bijective Largest-Cluster-Wins stabilization (size DESC, created_at ASC, resolved_id ASC)
            now_ts = datetime.now(timezone.utc).isoformat()
            if is_isolated or not candidate_cids:
                winning_cid = ek
                merged_from: List[str] = []
                resolution_type = "NEW_SINGLETON"
            elif len(candidate_cids) == 1:
                winning_cid = next(iter(candidate_cids))
                merged_from = []
                resolution_type = (
                    "NEW_SINGLETON"
                    if winning_cid == ek and existing_mem is None
                    else "MATCHED_EXISTING"
                )
            else:
                cluster_map = self.store.get_clusters_batch(sorted(candidate_cids))

                def _sort_key(cid: str) -> Tuple[int, str, str]:
                    cl: Optional[ClusterRecord] = cluster_map.get(cid)
                    if cl is None:
                        return (0, "9999-12-31T23:59:59+00:00", cid)
                    return (-cl.size, cl.created_at, cid)

                ordered = sorted(candidate_cids, key=_sort_key)
                winning_cid = ordered[0]
                merged_from = ordered[1:]
                resolution_type = "MERGED_CLUSTERS"

            # 6. Persist provisional overlay update in ServingStore (never mutates idr_out.*)
            kept_pairs = [
                (it, val) for it, val, _, _ in indexed_pairs if it not in skipped_types
            ]
            if update_index and not is_isolated:
                cluster_size = self.store.upsert_provisional_resolution(
                    entity_key=ek,
                    entity_kind=eff_kind,
                    resolved_id=winning_cid,
                    merged_from_ids=merged_from,
                    identifiers=kept_pairs,
                    attributes=attributes,
                    now_ts=now_ts,
                )
                provisional = True
            elif update_index and is_isolated:
                cluster_size = self.store.upsert_provisional_resolution(
                    entity_key=ek,
                    entity_kind=eff_kind,
                    resolved_id=ek,
                    merged_from_ids=(),
                    identifiers=(),
                    attributes=attributes,
                    now_ts=now_ts,
                )
                provisional = True
            else:
                cl = self.store.get_cluster(winning_cid)
                cluster_size = cl.size if cl else 1
                provisional = bool(existing_mem.provisional) if existing_mem else False

            profile = self.store.get_golden_profile(winning_cid) if include_profile else None
            confidence = round(max(matched_weights), 4) if matched_weights else None
            latency = (time.perf_counter() - t0) * 1000.0
            self._latencies.append(latency)

            return RealtimeResolveResult(
                entity_key=ek,
                resolved_id=winning_cid,
                entity_kind=eff_kind,
                resolution_type=resolution_type,
                provisional=provisional,
                matched_identifiers=sorted(matched_types),
                excluded_identifiers=sorted(excluded_types),
                skipped_identifiers=sorted(skipped_types),
                merged_from_resolved_ids=merged_from,
                canonicalized_identifiers=canon_map,
                golden_profile=profile,
                cluster_size=cluster_size,
                latency_ms=round(latency, 3),
                confidence_score=confidence,
            )

    def resolve_batch(
        self,
        items: Sequence[Mapping[str, Any]],
        *,
        update_index: bool = True,
        include_profile: bool = True,
    ) -> List[RealtimeResolveResult]:
        """Resolve up to 100 entities sequentially against the `ServingStore`."""
        if len(items) > 100:
            raise ValueError("Batch resolve supports at most 100 items per request.")
        return [
            self.resolve(
                entity_key=str(item["entity_key"]),
                identifiers=item.get("identifiers") or {},
                entity_kind=item.get("entity_kind"),
                issuers=item.get("issuers"),
                attributes=item.get("attributes"),
                update_index=update_index,
                include_profile=include_profile,
            )
            for item in items
        ]

    def sync(self, full: bool = False) -> Dict[str, Any]:
        if self.syncer is None:
            raise ValueError("Warehouse sync requires an active adapter.")
        self.refresh_metadata()
        return self.syncer.sync_full() if full else self.syncer.sync_incremental()

    def flush(self) -> Dict[str, Any]:
        if self.syncer is None:
            raise ValueError("Provisional flush requires an active adapter.")
        return self.syncer.flush_provisional_to_warehouse()

    def latency_percentiles(self) -> Dict[str, float]:
        samples = sorted(self._latencies)
        if not samples:
            return {"p50_latency_ms": 0.0, "p95_latency_ms": 0.0, "p99_latency_ms": 0.0}

        def _pct(p: float) -> float:
            idx = min(len(samples) - 1, max(0, int(round((p / 100.0) * (len(samples) - 1)))))
            return round(samples[idx], 3)

        return {
            "p50_latency_ms": _pct(50),
            "p95_latency_ms": _pct(95),
            "p99_latency_ms": _pct(99),
        }

    def get_status(self) -> Dict[str, Any]:
        return {
            "enabled": self.config.enabled,
            "config": self.config.redacted_dict(),
            "store": self.store.stats(),
            "sync_state": self.store.get_sync_state(),
            "metadata": {
                "exact_rules": len(self._exact_rules),
                "composite_rules": len(self._composite_rules),
                "source_kinds": len(self._source_kinds),
                "exclusions": len(self._exclusions),
                "suppressed_hashes": len(self._suppressed_hashes),
            },
            "latency": self.latency_percentiles(),
        }

    def close(self) -> None:
        if self._owns_store:
            self.store.close()


def run_realtime_benchmark(
    adapter: Any = None,
    events: int = 1000,
    verify_parity: bool = False,
) -> Dict[str, Any]:
    """Run disk-backed SQLite WAL latency benchmark and optional Hot-vs-Cold parity proof."""
    with tempfile.TemporaryDirectory(prefix="idr_rt_bench_") as tmpdir:
        db_file = str(Path(tmpdir) / "serving.db")
        bench_cfg = RealtimeConfig(enabled=True, backend="sqlite", sqlite_path=db_file)
        bench_engine = RealtimeIdentityEngine(adapter=adapter, config=bench_cfg, auto_sync=bool(adapter))
        t0 = time.perf_counter()
        try:
            for i in range(max(1, int(events))):
                bench_engine.resolve(
                    f"bench:e_{i}",
                    {"EMAIL": f"user_{i % 200}@example.com", "PHONE": f"555234{i % 100:04d}"},
                    update_index=True,
                    include_profile=False,
                )
            total_s = time.perf_counter() - t0
            pct = bench_engine.latency_percentiles()
        finally:
            bench_engine.close()

    result: Dict[str, Any] = {
        "events_executed": int(events),
        "total_duration_ms": round(total_s * 1000.0, 2),
        "throughput_eps": round(events / total_s, 1) if total_s > 0 else 0.0,
        **pct,
        "parity_verified": None,
        "parity_mismatches": 0,
    }

    if verify_parity:
        from ..adapters.duckdb import DuckDBAdapter
        from ..config import apply_config_to_warehouse
        from ..runner import IDRRunner, RunConfig
        from ..schema_manager import SchemaManager

        mem = DuckDBAdapter(":memory:")
        try:
            mem.execute("CREATE SCHEMA IF NOT EXISTS raw")
            mem.execute(
                "CREATE TABLE raw.entities ("
                "id VARCHAR, email VARCHAR, phone VARCHAR, first_name VARCHAR, "
                "last_name VARCHAR, dob VARCHAR, issuer VARCHAR, updated_at TIMESTAMP)"
            )
            mem.execute(
                """
                INSERT INTO raw.entities VALUES
                    ('c1', 'alice@example.com', '5552340001', 'Alice', 'Smith', '1990-01-01', 'US', TIMESTAMP '2026-01-01 00:00:00'),
                    ('c2', 'alice@example.com', NULL,         NULL,    NULL,    NULL,         'US', TIMESTAMP '2026-01-01 00:00:00'),
                    ('c3', 'alice@example.com', NULL,         NULL,    NULL,    NULL,         'US', TIMESTAMP '2026-01-01 00:00:00'),
                    ('p1', 'bob@example.com',   '5552340002', 'Bob',   'Jones', '1985-05-05', 'US', TIMESTAMP '2026-01-02 00:00:00'),
                    ('z9', 'blocked@example.com', NULL,       NULL,    NULL,    NULL,         'US', TIMESTAMP '2026-01-02 00:00:00')
                """
            )
            cfg = {
                "sources": [
                    {
                        "id": "src",
                        "table": "raw.entities",
                        "entity_key": "id",
                        "entity_kind": "person",
                        "watermark_column": "updated_at",
                        "identifiers": [
                            {"type": "EMAIL", "expr": "email"},
                            {"type": "PHONE", "expr": "phone"},
                            {"type": "FIRST_NAME", "expr": "first_name"},
                            {"type": "LAST_NAME", "expr": "last_name"},
                            {"type": "DOB", "expr": "dob"},
                        ],
                        "attributes": [],
                    }
                ],
                "rules": [
                    {"id": "r_email", "type": "EXACT", "match_keys": ["EMAIL"], "priority": 1, "canonicalize": "EMAIL_STRIP_PLUS"},
                    {"id": "r_phone", "type": "EXACT", "match_keys": ["PHONE"], "priority": 2, "canonicalize": "PHONE_US_10"},
                    {
                        "id": "name_dob",
                        "type": "COMPOSITE_EXACT",
                        "match_keys": ["FIRST_NAME", "LAST_NAME", "DOB"],
                        "priority": 3,
                        "canonicalize": "LOWERCASE",
                    },
                ],
                "exclusions": [{"type": "EMAIL", "value": "noreply", "match": "LIKE", "reason": "poison"}],
                "overrides": [
                    {
                        "override_id": "ov_dnl",
                        "override_type": "DO_NOT_LINK",
                        "entity_key_a": "src:c1",
                        "entity_key_b": "src:z9",
                        "reason": "test",
                    }
                ],
                "survivorship": [],
                "use_default_exclusions": False,
            }
            SchemaManager(mem).initialize(reset=True)
            apply_config_to_warehouse(mem, cfg)
            IDRRunner(mem).run(RunConfig(run_mode="FULL"))

            with tempfile.TemporaryDirectory(prefix="idr_rt_parity_") as pdir:
                pcfg = RealtimeConfig(
                    enabled=True, backend="sqlite", sqlite_path=str(Path(pdir) / "parity.db")
                )
                hot = RealtimeIdentityEngine(adapter=mem, config=pcfg, auto_sync=True)
                try:
                    res_a = hot.resolve("src:rt_a", {"EMAIL": "Alice+promo@example.com"})
                    res_b = hot.resolve(
                        "src:rt_b", {"EMAIL": "bob@example.com", "PHONE": "+1-555-234-0001"}
                    )
                    res_c = hot.resolve("src:rt_c", {"EMAIL": "noreply+spam@test.com"})
                    res_d = hot.resolve(
                        "src:rt_d",
                        {"FIRST_NAME": "  alice ", "LAST_NAME": "SMITH", "DOB": "1990-01-01"},
                    )
                finally:
                    hot.close()

            mem.execute(
                """
                INSERT INTO raw.entities VALUES
                    ('rt_a', 'Alice+promo@example.com', NULL, NULL, NULL, NULL, 'US', TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_b', 'bob@example.com', '+1-555-234-0001', NULL, NULL, NULL, 'US', TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_c', 'noreply+spam@test.com', NULL, NULL, NULL, NULL, 'US', TIMESTAMP '2026-01-03 00:00:00'),
                    ('rt_d', NULL, NULL, '  alice ', 'SMITH', '1990-01-01', 'US', TIMESTAMP '2026-01-03 00:00:00')
                """
            )
            IDRRunner(mem).run(RunConfig(run_mode="INCR"))

            cold_rows = {
                r["entity_key"]: r["resolved_id"]
                for r in mem.query(
                    "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current "
                    "WHERE entity_key IN ('src:rt_a', 'src:rt_b', 'src:rt_c', 'src:rt_d')"
                )
            }
            mismatches = sum(
                1 for r in (res_a, res_b, res_c, res_d) if cold_rows.get(r.entity_key) != r.resolved_id
            )
            result["parity_verified"] = mismatches == 0
            result["parity_mismatches"] = mismatches
            result["parity_cases"] = {
                r.entity_key: {
                    "hot": r.resolved_id,
                    "cold": cold_rows.get(r.entity_key),
                    "type": r.resolution_type,
                }
                for r in (res_a, res_b, res_c, res_d)
            }
        finally:
            mem.close()

    return result
