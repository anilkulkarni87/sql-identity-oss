"""
GDPR / CCPA Right-to-be-Forgotten (RTBF) Cascading Identity Graph Purge.

Discovers all linked entity_keys and clusters for a given identifier, entity_key,
or resolved_id across the identity graph, purges all matching records from
idr_out.* and idr_work.* tables, and writes a zero-PII SHA-256 cryptographic
compliance receipt to idr_meta.privacy_audit_log.
"""

import hashlib
import json
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from .adapters.base import IDRAdapter, get_dialect_config
from .config import validate_identifier

LOGGER = logging.getLogger(__name__)


class PrivacyManager:
    """Manages GDPR/CCPA Right-to-be-Forgotten (RTBF) graph discovery and cascading purge."""

    def __init__(self, adapter: IDRAdapter):
        self.adapter = adapter
        self._dialect = get_dialect_config(adapter.dialect)

    @staticmethod
    def _sha256(value: str) -> str:
        return hashlib.sha256(value.strip().lower().encode("utf-8")).hexdigest()

    @staticmethod
    def _escape_sql(val: str) -> str:
        return str(val).replace("'", "''")

    def _dynamic_derived_delete_specs(
        self, rid_in: str, all_rid_in: str
    ) -> Tuple[List[Tuple[str, str]], List[str]]:
        """Discover lens golden profiles, grouped outputs, and materialized segments."""
        specs: List[Tuple[str, str]] = []
        errors: List[str] = []

        if self.adapter.table_exists("idr_meta.lens_definition"):
            try:
                rows = self.adapter.query("SELECT lens_id FROM idr_meta.lens_definition")
                for row in rows:
                    raw_id = str(row.get("lens_id") or "").strip().lower()
                    if raw_id and raw_id != "default":
                        safe_id = validate_identifier(raw_id, "lens_id")
                        specs.append((f"idr_out.golden_profiles_{safe_id}", f"resolved_id IN ({all_rid_in})"))
            except Exception as exc:
                LOGGER.warning("RTBF discover lens_definition failed: %s", exc)
                errors.append("discover lens_definition failed")

        if self.adapter.table_exists("idr_meta.config_extension"):
            try:
                rows = self.adapter.query(
                    "SELECT value_json FROM idr_meta.config_extension WHERE extension_key = 'grouped_outputs'"
                )
                for row in rows:
                    raw_json = row.get("value_json")
                    items = json.loads(raw_json) if raw_json else []
                    if isinstance(items, list):
                        for item in items:
                            gid = str((item or {}).get("id") or "").strip().lower()
                            if gid:
                                safe_gid = validate_identifier(gid, "grouped_output_id")
                                specs.append((f"idr_out.grouped_{safe_gid}", f"resolved_id IN ({rid_in})"))
            except Exception as exc:
                LOGGER.warning("RTBF discover grouped_outputs failed: %s", exc)
                errors.append("discover grouped_outputs failed")

        if self.adapter.table_exists("idr_meta.segment_definition"):
            try:
                rows = self.adapter.query("SELECT segment_id FROM idr_meta.segment_definition")
                for row in rows:
                    sid = str(row.get("segment_id") or "").strip().lower()
                    if sid:
                        safe_sid = validate_identifier(sid, "segment_id")
                        specs.append((f"idr_out.segment_{safe_sid}", f"resolved_id IN ({all_rid_in})"))
            except Exception as exc:
                LOGGER.warning("RTBF discover segment_definition failed: %s", exc)
                errors.append("discover segment_definition failed")

        return specs, errors

    @staticmethod
    def _candidate_identifier_values(value: str) -> List[str]:
        """Generate normalized variants and SHA-256 digests so hashed/canonicalized values match."""
        raw = str(value).strip()
        if not raw:
            return []
        low = raw.lower()
        seeds: Set[str] = {raw, low}
        if "@" in low:
            local, domain = low.rsplit("@", 1)
            if "+" in local:
                seeds.add(f"{local.split('+', 1)[0]}@{domain}")
        digits = re.sub(r"[^0-9]", "", raw)
        if digits:
            seeds.add(digits)
            if len(digits) == 11 and digits.startswith("1"):
                seeds.add(digits[1:])
        alnum_up = re.sub(r"[^A-Za-z0-9]", "", raw).upper()
        if alnum_up:
            seeds.add(alnum_up)
            seeds.add(alnum_up.lower())
        all_candidates: Set[str] = set()
        for s in seeds:
            all_candidates.add(s.lower())
            all_candidates.add(hashlib.sha256(s.encode("utf-8")).hexdigest().lower())
            all_candidates.add(hashlib.sha256(s.lower().encode("utf-8")).hexdigest().lower())
        return sorted(all_candidates)

    def _assert_no_active_run(self) -> None:
        """Refuse live RTBF purge while an IDR pipeline run holds an active lock."""
        if self.adapter.table_exists("idr_meta.run_state"):
            rows = self.adapter.query(
                "SELECT last_run_id, updated_at FROM idr_meta.run_state WHERE table_id = '__idr_run_lock__'"
            )
            if rows and rows[0].get("last_run_id"):
                raise RuntimeError(
                    f"Cannot execute RTBF purge while IDR run '{rows[0]['last_run_id']}' holds the active run lock."
                )
        if self.adapter.table_exists("idr_out.run_history"):
            running = self.adapter.query(
                "SELECT run_id FROM idr_out.run_history WHERE status = 'RUNNING' LIMIT 1"
            )
            if running and running[0].get("run_id"):
                raise RuntimeError(
                    f"Cannot execute RTBF purge while IDR run '{running[0]['run_id']}' is RUNNING."
                )

    def discover_subject(
        self,
        identifier_value: Optional[str] = None,
        entity_key: Optional[str] = None,
        resolved_id: Optional[str] = None,
    ) -> Dict[str, List[str]]:
        """
        Discover all resolved_ids and linked entity_keys across the identity graph
        associated with the given identifier_value, entity_key, or resolved_id.
        """
        if not any([identifier_value, entity_key, resolved_id]):
            raise ValueError(
                "At least one of identifier_value, entity_key, or resolved_id must be provided."
            )

        seed_entities: Set[str] = set()
        seed_clusters: Set[str] = set()

        if entity_key:
            seed_entities.add(entity_key.strip())

        if resolved_id:
            seed_clusters.add(resolved_id.strip())

        if identifier_value:
            candidates = self._candidate_identifier_values(identifier_value)
            cand_in = ", ".join(f"'{self._escape_sql(c)}'" for c in candidates) if candidates else "''"

            # Search persistent identifiers store
            if self.adapter.table_exists("idr_out.identity_identifiers_current"):
                rows = self.adapter.query(f"""
                    SELECT DISTINCT entity_key
                    FROM idr_out.identity_identifiers_current
                    WHERE LOWER(identifier_value_norm) IN ({cand_in})
                """)
                for r in rows:
                    if r.get("entity_key"):
                        seed_entities.add(r["entity_key"])

            # Search working identifiers store
            if self.adapter.table_exists("idr_work.identifiers_all"):
                rows = self.adapter.query(f"""
                    SELECT DISTINCT entity_key
                    FROM idr_work.identifiers_all
                    WHERE LOWER(identifier_value_norm) IN ({cand_in})
                """)
                for r in rows:
                    if r.get("entity_key"):
                        seed_entities.add(r["entity_key"])

            # Search current edges
            if self.adapter.table_exists("idr_out.identity_edges_current"):
                rows = self.adapter.query(f"""
                    SELECT left_entity_key, right_entity_key
                    FROM idr_out.identity_edges_current
                    WHERE LOWER(identifier_value_norm) IN ({cand_in})
                """)
                for r in rows:
                    if r.get("left_entity_key"):
                        seed_entities.add(r["left_entity_key"])
                    if r.get("right_entity_key"):
                        seed_entities.add(r["right_entity_key"])

        # Expand seed_entities -> resolved_ids via membership
        if seed_entities and self.adapter.table_exists("idr_out.identity_resolved_membership_current"):
            in_list = ", ".join(f"'{self._escape_sql(k)}'" for k in sorted(seed_entities))
            rows = self.adapter.query(f"""
                SELECT DISTINCT resolved_id
                FROM idr_out.identity_resolved_membership_current
                WHERE entity_key IN ({in_list})
            """)
            for r in rows:
                if r.get("resolved_id"):
                    seed_clusters.add(r["resolved_id"])

        # Expand seed_clusters -> all member entity_keys in those clusters
        if seed_clusters and self.adapter.table_exists("idr_out.identity_resolved_membership_current"):
            cluster_list = ", ".join(f"'{self._escape_sql(c)}'" for c in sorted(seed_clusters))
            rows = self.adapter.query(f"""
                SELECT DISTINCT entity_key, resolved_id
                FROM idr_out.identity_resolved_membership_current
                WHERE resolved_id IN ({cluster_list})
            """)
            for r in rows:
                if r.get("entity_key"):
                    seed_entities.add(r["entity_key"])
                if r.get("resolved_id"):
                    seed_clusters.add(r["resolved_id"])

        return {
            "entity_keys": sorted(seed_entities),
            "resolved_ids": sorted(seed_clusters),
        }

    def forget(
        self,
        identifier_value: Optional[str] = None,
        entity_key: Optional[str] = None,
        resolved_id: Optional[str] = None,
        dry_run: bool = False,
        requested_by: str = "cli",
        reason: str = "GDPR_CCPA_RTBF",
    ) -> Dict[str, Any]:
        """
        Execute or preview a cascading Right-to-be-Forgotten (RTBF) purge across
        all IDR output and staging tables, logging a SHA-256 compliance receipt.
        """
        discovered = self.discover_subject(
            identifier_value=identifier_value,
            entity_key=entity_key,
            resolved_id=resolved_id,
        )
        entity_keys = discovered["entity_keys"]
        resolved_ids = discovered["resolved_ids"]

        if identifier_value:
            search_type = "IDENTIFIER"
            raw_target = identifier_value
        elif resolved_id:
            search_type = "RESOLVED_ID"
            raw_target = resolved_id
        else:
            search_type = "ENTITY_KEY"
            raw_target = entity_key or ""

        request_id = f"rtbf_{uuid.uuid4().hex[:12]}"
        target_hash = self._sha256(raw_target)
        resolved_id_hash = (
            self._sha256(",".join(resolved_ids)) if resolved_ids else self._sha256("none")
        )

        entities_purged = len(entity_keys)
        edges_purged = 0
        profiles_purged = 0
        tables_cleaned: List[str] = []
        errors: List[str] = []
        all_resolved_ids: List[str] = list(resolved_ids)

        if entity_keys or resolved_ids:
            ek_in = (
                ", ".join(f"'{self._escape_sql(k)}'" for k in entity_keys)
                if entity_keys
                else "''"
            )
            rid_in = (
                ", ".join(f"'{self._escape_sql(c)}'" for c in resolved_ids)
                if resolved_ids
                else "''"
            )
            lens_rids: Set[str] = set()
            if entity_keys and self.adapter.table_exists("idr_out.identity_lens_membership_current"):
                try:
                    lrows = self.adapter.query(
                        f"SELECT DISTINCT resolved_id FROM idr_out.identity_lens_membership_current "
                        f"WHERE entity_key IN ({ek_in})"
                    )
                    lens_rids = {str(r["resolved_id"]) for r in lrows if r.get("resolved_id")}
                except Exception as exc:
                    LOGGER.warning("RTBF discover lens resolved_ids failed: %s", exc)
                    errors.append("discover lens resolved_ids failed")
            all_resolved_ids = sorted(set(resolved_ids) | lens_rids)
            all_rid_in = (
                ", ".join(f"'{self._escape_sql(c)}'" for c in all_resolved_ids)
                if all_resolved_ids
                else "''"
            )

            # Count edges & profiles impacted
            if self.adapter.table_exists("idr_out.identity_edges_current") and entity_keys:
                edges_purged = (
                    self.adapter.query_one(f"""
                        SELECT COUNT(*) FROM idr_out.identity_edges_current
                        WHERE left_entity_key IN ({ek_in}) OR right_entity_key IN ({ek_in})
                    """)
                    or 0
                )

            if self.adapter.table_exists("idr_out.golden_profiles") and resolved_ids:
                profiles_purged = (
                    self.adapter.query_one(f"""
                        SELECT COUNT(*) FROM idr_out.golden_profiles
                        WHERE resolved_id IN ({rid_in})
                    """)
                    or 0
                )

            if not dry_run:
                self._assert_no_active_run()
                # 1. Purge core + derived output tables
                delete_specs = [
                    (
                        "idr_out.identity_resolved_membership_current",
                        f"entity_key IN ({ek_in}) OR resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.identity_clusters_current",
                        f"resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.identity_edges_current",
                        f"left_entity_key IN ({ek_in}) OR right_entity_key IN ({ek_in})",
                    ),
                    (
                        "idr_out.identity_identifiers_current",
                        f"entity_key IN ({ek_in})",
                    ),
                    (
                        "idr_out.edge_evidence",
                        f"entity_key_a IN ({ek_in}) OR entity_key_b IN ({ek_in})",
                    ),
                    (
                        "idr_out.golden_profiles",
                        f"resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.golden_profile_provenance",
                        f"resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.golden_profile_quality",
                        f"resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.resolved_id_crosswalk",
                        f"previous_resolved_id IN ({rid_in}) OR current_resolved_id IN ({rid_in})",
                    ),
                    (
                        "idr_out.identity_activation_delta",
                        f"resolved_id IN ({all_rid_in}) OR superseded_by_resolved_id IN ({all_rid_in})",
                    ),
                    (
                        "idr_out.identity_lens_membership_current",
                        f"entity_key IN ({ek_in}) OR resolved_id IN ({all_rid_in})",
                    ),
                    (
                        "idr_out.identity_lens_clusters_current",
                        f"resolved_id IN ({all_rid_in})",
                    ),
                    (
                        "idr_out.evaluation_sample",
                        f"entity_key_a IN ({ek_in}) OR entity_key_b IN ({ek_in}) "
                        f"OR resolved_id_a IN ({rid_in}) OR resolved_id_b IN ({rid_in})",
                    ),
                    (
                        "idr_out.dry_run_results",
                        f"entity_key IN ({ek_in}) OR current_resolved_id IN ({rid_in}) OR new_resolved_id IN ({rid_in})",
                    ),
                    # 2. Purge work/staging tables if present
                    (
                        "idr_work.entities_delta",
                        f"entity_key IN ({ek_in})",
                    ),
                    (
                        "idr_work.identifiers_all",
                        f"entity_key IN ({ek_in})",
                    ),
                    (
                        "idr_work.edges_new",
                        f"left_entity_key IN ({ek_in}) OR right_entity_key IN ({ek_in})",
                    ),
                    (
                        "idr_work.lp_edges",
                        f"src IN ({ek_in}) OR dst IN ({ek_in})",
                    ),
                    (
                        "idr_work.lp_labels",
                        f"entity_key IN ({ek_in}) OR label IN ({rid_in})",
                    ),
                ]
                if identifier_value:
                    cand_vals = self._candidate_identifier_values(identifier_value)
                    cand_in = ", ".join(f"'{self._escape_sql(c)}'" for c in cand_vals) if cand_vals else "''"
                    delete_specs.append(
                        (
                            "idr_out.skipped_identifier_groups",
                            f"LOWER(identifier_value_norm) IN ({cand_in})",
                        )
                    )
                dyn_specs, dyn_errors = self._dynamic_derived_delete_specs(rid_in, all_rid_in)
                delete_specs.extend(dyn_specs)
                errors.extend(dyn_errors)

                for table_name, where_clause in delete_specs:
                    try:
                        if self.adapter.table_exists(table_name):
                            self.adapter.execute(f"DELETE FROM {table_name} WHERE {where_clause}")
                            tables_cleaned.append(table_name)
                    except Exception as exc:
                        LOGGER.warning("RTBF DELETE %s failed: %s", table_name, exc)
                        errors.append(f"DELETE {table_name} failed")

        suppressed_count = 0
        if not dry_run and entity_keys:
            try:
                if not self.adapter.table_exists("idr_meta.privacy_suppression"):
                    from .schema_manager import SchemaManager

                    SchemaManager(self.adapter).initialize(reset=False)
                if self.adapter.table_exists("idr_meta.privacy_suppression"):
                    current_ts = self._dialect["current_timestamp"]
                    hashes = sorted({self._sha256(ek) for ek in entity_keys})
                    hash_in = ", ".join(f"'{h}'" for h in hashes)
                    existing_rows = self.adapter.query(
                        f"SELECT entity_key_hash FROM idr_meta.privacy_suppression "
                        f"WHERE entity_key_hash IN ({hash_in})"
                    )
                    existing_hashes = {
                        r["entity_key_hash"] for r in existing_rows if r.get("entity_key_hash")
                    }
                    new_hashes = [h for h in hashes if h not in existing_hashes]
                    for i in range(0, len(new_hashes), 100):
                        chunk = new_hashes[i : i + 100]
                        if self.adapter.dialect in ("duckdb", "postgres"):
                            vals_sql = ", ".join(
                                f"('{h}', '{request_id}', {current_ts})" for h in chunk
                            )
                            self.adapter.execute(f"""
                                INSERT INTO idr_meta.privacy_suppression
                                    (entity_key_hash, request_id, suppressed_at)
                                VALUES {vals_sql}
                            """)
                        else:
                            select_sql = " UNION ALL ".join(
                                f"SELECT '{h}' AS entity_key_hash, '{request_id}' AS request_id, {current_ts} AS suppressed_at"
                                for h in chunk
                            )
                            self.adapter.execute(f"""
                                INSERT INTO idr_meta.privacy_suppression
                                    (entity_key_hash, request_id, suppressed_at)
                                {select_sql}
                            """)
                    suppressed_count = len(hashes)
            except Exception as exc:
                LOGGER.warning("RTBF persist privacy_suppression failed: %s", exc)
                errors.append("persist privacy_suppression failed")

        if dry_run:
            status = "DRY_RUN"
        elif errors:
            status = "FAILED"
        elif entity_keys or resolved_ids:
            status = "COMPLETED"
        else:
            status = "NOT_FOUND"

        # Write cryptographic audit log (zero cleartext PII)
        if not dry_run and self.adapter.table_exists("idr_meta.privacy_audit_log"):
            current_ts = self._dialect["current_timestamp"]
            req_by_safe = self._escape_sql(requested_by)
            reason_safe = self._escape_sql(reason)
            self.adapter.execute(f"""
                INSERT INTO idr_meta.privacy_audit_log (
                    request_id, search_type, target_hash, resolved_id_hash,
                    entities_purged, edges_purged, profiles_purged,
                    status, requested_by, reason, executed_at
                ) VALUES (
                    '{request_id}', '{search_type}', '{target_hash}', '{resolved_id_hash}',
                    {int(entities_purged)}, {int(edges_purged)}, {int(profiles_purged)},
                    '{status}', '{req_by_safe}', '{reason_safe}', {current_ts}
                )
            """)

        if not dry_run and status == "COMPLETED":
            from idr_core.realtime.sync import maybe_evict_realtime_rtbf
            from idr_core.webhooks import emit_webhook_event

            maybe_evict_realtime_rtbf(self.adapter, entity_keys, all_resolved_ids)
            emit_webhook_event(
                "privacy.erasure_completed",
                {
                    "request_id": request_id,
                    "search_type": search_type,
                    "entities_purged": int(entities_purged),
                    "edges_purged": int(edges_purged),
                    "profiles_purged": int(profiles_purged),
                    "suppressed_entities": suppressed_count,
                    "tables_cleaned": tables_cleaned,
                },
            )

        return {
            "request_id": request_id,
            "status": status,
            "dry_run": dry_run,
            "search_type": search_type,
            "target_hash": target_hash,
            "resolved_id_hash": resolved_id_hash,
            "resolved_ids": all_resolved_ids,
            "entity_keys": entity_keys,
            "entities_purged": int(entities_purged),
            "edges_purged": int(edges_purged),
            "profiles_purged": int(profiles_purged),
            "suppressed_entities": suppressed_count,
            "tables_cleaned": tables_cleaned,
            "errors": errors,
            "executed_at": datetime.now(timezone.utc).isoformat(),
        }

