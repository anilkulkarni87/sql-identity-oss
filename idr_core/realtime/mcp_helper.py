"""Optional fast-path helper for MCP `resolve_entity_360`."""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, Optional

from ..canonicalizers import canonicalize_value_py
from .config import resolve_realtime_config
from .store import create_serving_store

logger = logging.getLogger(__name__)


def try_realtime_entity_360(
    adapter: Any,
    identifier_value: str,
    identifier_type: Optional[str],
    mask_value: Callable[[str], str],
    should_mask_pii: Callable[[], bool],
    entity_kind: str = "person",
) -> Optional[Dict[str, Any]]:
    """
    Serve `resolve_entity_360` directly from the configured `ServingStore` when enabled
    and hydrated. Returns `None` to fall back transparently to warehouse SQL when disabled,
    empty, or unavailable.
    """
    try:
        cfg = resolve_realtime_config(adapter)
        if not cfg.enabled:
            return None
        store = create_serving_store(cfg)
        try:
            if not store.get_sync_state().get("last_synced_run_id"):
                return None
            if not identifier_type:
                return None
            id_type = identifier_type.strip().upper()
            canon_spec = "EMAIL_STANDARD" if "EMAIL" in id_type else (
                "PHONE_US_10" if "PHONE" in id_type else "LOWERCASE"
            )
            val_norm = canonicalize_value_py(identifier_value, canon_spec) or identifier_value.strip().lower()
            candidates = store.lookup_entities_by_identifier(entity_kind, id_type, val_norm, limit=5)
            if not candidates:
                candidates = store.lookup_entities_by_identifier(
                    entity_kind, id_type, identifier_value.strip(), limit=5
                )
            if not candidates:
                return None
            mem = store.get_membership(candidates[0])
            if not mem:
                return None
            resolved_id = mem.resolved_id
            cluster = store.get_cluster(resolved_id)
            member_keys = store.get_cluster_members(resolved_id, limit=200)
            masked = should_mask_pii()
            known_ids = []
            seen_ids = set()
            for ek in member_keys:
                for it, iv in store.get_entity_identifiers(ek):
                    if (it, iv) not in seen_ids:
                        seen_ids.add((it, iv))
                        known_ids.append({"type": it, "value": mask_value(iv) if masked else iv})
            linked_accounts = []
            for ek in member_keys:
                parts = ek.split(":", 1)
                linked_accounts.append(
                    {
                        "source_system": parts[0] if len(parts) == 2 else "unknown",
                        "source_id": parts[1] if len(parts) == 2 else ek,
                        "entity_key": ek,
                    }
                )
            profile = store.get_golden_profile(resolved_id) or {}
            cluster_size = cluster.size if cluster else len(member_keys)
            return {
                "found": True,
                "served_via": f"realtime:{store.backend_name}",
                "provisional": mem.provisional,
                "resolved_id": resolved_id,
                "cluster_size": cluster_size,
                "golden_profile": profile,
                "known_identifiers": known_ids,
                "linked_accounts": linked_accounts,
                "risk_flags": ["HIGH_CARDINALITY_CLUSTER"] if cluster_size > 30 else [],
            }
        finally:
            store.close()
    except Exception as exc:
        logger.debug("MCP realtime fast-path fallback to SQL: %s", exc)
        return None
