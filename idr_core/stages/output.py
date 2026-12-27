"""
Output generation stage for IDR pipeline.

Handles confidence scoring, output table generation (membership, edges, clusters,
watermarks, profiles), dry run analysis, and platform-specific upserts.
"""

from typing import Dict

from ..profile_builder import ProfileBuilder
from .base import BaseStage, StageContext

_CURRENT_OUTPUT_TABLES = (
    "identity_resolved_membership_current",
    "identity_edges_current",
    "identity_identifiers_current",
    "identity_clusters_current",
    "resolved_id_crosswalk",
    "identity_lens_membership_current",
    "identity_lens_clusters_current",
)


class OutputStage(BaseStage):
    """Generates output tables, confidence scores, and dry run analysis."""

    def __init__(self, ctx: StageContext, config=None):
        super().__init__(ctx)
        self.config = config
        self.clusters_changed = 0
        self.activation_delta_summary: Dict[str, int] = {}

    def upsert(self, target_table, source_query, key_cols, update_cols, insert_cols):
        """Execute platform-specific upsert (MERGE or ON CONFLICT)."""
        if self.adapter.dialect in ("duckdb", "postgres"):
            # Use ON CONFLICT
            keys = ", ".join(key_cols)
            updates = ", ".join([f"{col} = EXCLUDED.{col}" for col in update_cols])
            inserts = ", ".join(insert_cols)

            sql = f"""
                INSERT INTO {target_table} ({inserts})
                {source_query}
                ON CONFLICT ({keys}) DO UPDATE SET
                {updates}
            """
            self.adapter.execute(sql)

        else:
            # Use MERGE for BigQuery, Snowflake, Databricks
            join_cond = " AND ".join([f"T.{col} = S.{col}" for col in key_cols])
            updates = ", ".join([f"{col} = S.{col}" for col in update_cols])
            inserts = ", ".join(insert_cols)
            values = ", ".join([f"S.{col}" for col in insert_cols])

            sql = f"""
                MERGE INTO {target_table} T
                USING ({source_query}) S
                ON {join_cond}
                WHEN MATCHED THEN
                    UPDATE SET {updates}
                WHEN NOT MATCHED THEN
                    INSERT ({inserts})
                    VALUES ({values})
            """
            self.adapter.execute(sql)

    def compute_confidence_scores(self) -> None:
        """Compute confidence metrics for updated clusters."""
        float_type = self._dialect.get("float_type", "DOUBLE")
        str_type = self._dialect["string_type"]

        source_prefix_expr = (
            "SPLIT(entity_key, ':')[SAFE_OFFSET(0)]"
            if self.adapter.dialect == "bigquery"
            else "SPLIT_PART(entity_key, ':', 1)"
        )

        # Structural child roles (engine cardinality contract; zero domain-specific names)
        child_roles = "('CHILD', 'EVENT', 'BRIDGE', 'EVENT_FACT', 'SUB_ENTITY', 'REFERENCE_LOOKUP')"
        left_src = source_prefix_expr.replace("entity_key", "e.left_entity_key")
        right_src = source_prefix_expr.replace("entity_key", "e.right_entity_key")

        # 0. Calculate cluster sizes, subject vs. child counts, and source diversity
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.cluster_sizes_updates AS
            SELECT
                m.resolved_id,
                COUNT(*) AS cluster_size,
                SUM(
                    CASE
                        WHEN UPPER(COALESCE(st.entity_type, '')) IN {child_roles} THEN 0
                        ELSE 1
                    END
                ) AS subject_count,
                SUM(
                    CASE
                        WHEN UPPER(COALESCE(st.entity_type, '')) IN {child_roles} THEN 1
                        ELSE 0
                    END
                ) AS child_count,
                COUNT(DISTINCT {source_prefix_expr.replace('entity_key', 'm.entity_key')}) AS source_diversity
            FROM idr_out.identity_resolved_membership_current m
            LEFT JOIN idr_meta.source_table st
              ON st.table_id = {source_prefix_expr.replace('entity_key', 'm.entity_key')}
            WHERE m.resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids)
            GROUP BY m.resolved_id
        """)

        # 1. Edge stats per cluster: rule-configured trust weight (defaults from rule priority)
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.cluster_edge_stats AS
            WITH rule_weights AS (
                SELECT
                    LOWER(identifier_type) AS id_type_lower,
                    MAX(
                        COALESCE(
                            CAST(confidence_weight AS {float_type}),
                            CASE
                                WHEN priority <= 1 THEN 0.80
                                WHEN priority = 2 THEN 0.76
                                WHEN priority = 3 THEN 0.70
                                ELSE 0.60
                            END
                        )
                    ) AS rule_weight
                FROM idr_meta.rule
                WHERE is_active = TRUE
                GROUP BY LOWER(identifier_type)
            )
            SELECT
                m.resolved_id,
                COUNT(DISTINCT e.identifier_type) AS edge_diversity,
                COUNT(*) AS edge_count,
                MAX(COALESCE(rw.rule_weight, e.edge_score, 0.70)) AS max_fidelity
            FROM idr_out.identity_edges_current e
            JOIN idr_out.identity_resolved_membership_current m
              ON e.left_entity_key = m.entity_key
            JOIN idr_out.identity_resolved_membership_current m2
              ON e.right_entity_key = m2.entity_key
             AND m.resolved_id = m2.resolved_id
            LEFT JOIN rule_weights rw
              ON rw.id_type_lower = LOWER(e.identifier_type)
            WHERE m.resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids)
            GROUP BY m.resolved_id
        """)

        # 1b. Structural over-merge fanout per cluster.
        # Counts distinct subject-role records sharing each identifier value; 1-to-many child/event
        # records do not inflate subject_fanout. Damping threshold is per-rule configurable (default 4).
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.cluster_value_fanout AS
            WITH rule_thresholds AS (
                SELECT
                    LOWER(identifier_type) AS id_type_lower,
                    MAX(COALESCE(fanout_threshold, 4)) AS fanout_threshold
                FROM idr_meta.rule
                WHERE is_active = TRUE
                GROUP BY LOWER(identifier_type)
            ),
            edge_endpoints AS (
                SELECT
                    m.resolved_id,
                    e.identifier_type,
                    e.identifier_value_norm,
                    e.left_entity_key AS entity_key,
                    CASE WHEN UPPER(COALESCE(st_l.entity_type, '')) IN {child_roles} THEN 1 ELSE 0 END AS is_child
                FROM idr_out.identity_edges_current e
                JOIN idr_out.identity_resolved_membership_current m
                  ON e.left_entity_key = m.entity_key
                JOIN idr_out.identity_resolved_membership_current m2
                  ON e.right_entity_key = m2.entity_key
                 AND m.resolved_id = m2.resolved_id
                LEFT JOIN idr_meta.source_table st_l ON st_l.table_id = {left_src}
                WHERE m.resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids)
                UNION ALL
                SELECT
                    m.resolved_id,
                    e.identifier_type,
                    e.identifier_value_norm,
                    e.right_entity_key AS entity_key,
                    CASE WHEN UPPER(COALESCE(st_r.entity_type, '')) IN {child_roles} THEN 1 ELSE 0 END AS is_child
                FROM idr_out.identity_edges_current e
                JOIN idr_out.identity_resolved_membership_current m
                  ON e.left_entity_key = m.entity_key
                JOIN idr_out.identity_resolved_membership_current m2
                  ON e.right_entity_key = m2.entity_key
                 AND m.resolved_id = m2.resolved_id
                LEFT JOIN idr_meta.source_table st_r ON st_r.table_id = {right_src}
                WHERE m.resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids)
            ),
            value_groups AS (
                SELECT
                    ep.resolved_id,
                    ep.identifier_type,
                    ep.identifier_value_norm,
                    COUNT(DISTINCT ep.entity_key) AS raw_fanout,
                    COUNT(DISTINCT CASE WHEN ep.is_child = 0 THEN ep.entity_key END) AS subj_fanout,
                    COALESCE(MAX(rt.fanout_threshold), 4) AS fanout_threshold
                FROM edge_endpoints ep
                LEFT JOIN rule_thresholds rt ON rt.id_type_lower = LOWER(ep.identifier_type)
                GROUP BY ep.resolved_id, ep.identifier_type, ep.identifier_value_norm
            )
            SELECT
                resolved_id,
                MAX(raw_fanout) AS max_fanout,
                GREATEST(1, COALESCE(MAX(subj_fanout), 1)) AS subject_fanout,
                MIN(
                    LEAST(
                        1.0,
                        SQRT(CAST(GREATEST(2, fanout_threshold) AS {float_type})) /
                        SQRT(GREATEST(CAST(GREATEST(2, fanout_threshold) AS {float_type}), CAST(GREATEST(1, subj_fanout) AS {float_type})))
                    )
                ) AS fanout_damping
            FROM value_groups
            GROUP BY resolved_id
        """)

        # 2. Spanning Tree Connectivity, Source Diversity & Structural Fanout
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.cluster_density AS
            SELECT
                c.resolved_id,
                c.cluster_size,
                c.subject_count,
                c.child_count,
                c.source_diversity,
                COALESCE(es.edge_diversity, 0) AS edge_diversity,
                COALESCE(es.edge_count, 0) AS edge_count,
                LEAST(c.cluster_size, COALESCE(vf.max_fanout, 1)) AS max_fanout,
                LEAST(GREATEST(1, c.subject_count), COALESCE(vf.subject_fanout, 1)) AS subject_fanout,
                COALESCE(vf.fanout_damping, 1.0) AS fanout_damping,
                COALESCE(es.max_fidelity, 0.70) AS max_fidelity,
                CASE
                    WHEN c.cluster_size <= 1 THEN 1.0
                    ELSE LEAST(
                        1.0,
                        CAST(COALESCE(es.edge_count, 0) AS {float_type}) /
                        GREATEST(1.0, CAST(c.cluster_size AS {float_type}) - 1.0)
                    )
                END AS connectivity_ratio
            FROM idr_work.cluster_sizes_updates c
            LEFT JOIN idr_work.cluster_edge_stats es ON es.resolved_id = c.resolved_id
            LEFT JOIN idr_work.cluster_value_fanout vf ON vf.resolved_id = c.resolved_id
        """)

        # 3. Continuous, Explainable Confidence Ranking (Domain-Agnostic)
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.cluster_confidence AS
            SELECT
                cd.resolved_id,
                cd.cluster_size,
                cd.subject_count,
                cd.child_count,
                cd.edge_diversity,
                cd.edge_count,
                cd.max_fanout,
                cd.subject_fanout,
                cd.connectivity_ratio,
                CASE
                    WHEN cd.cluster_size = 1 THEN 1.0
                    ELSE ROUND(
                        GREATEST(
                            0.05,
                            LEAST(
                                0.995,
                                (
                                    CASE
                                        WHEN cd.edge_diversity >= 6 THEN 0.980 + 0.015 * LEAST(1.0, CAST(GREATEST(0, cd.source_diversity - 1) AS {float_type}) / 8.0)
                                        WHEN cd.edge_diversity = 5 THEN 0.960 + 0.015 * LEAST(1.0, CAST(GREATEST(0, cd.source_diversity - 1) AS {float_type}) / 8.0)
                                        WHEN cd.edge_diversity = 4 THEN 0.930 + 0.020 * LEAST(1.0, CAST(GREATEST(0, cd.source_diversity - 1) AS {float_type}) / 8.0)
                                        WHEN cd.edge_diversity = 3 THEN 0.895 + 0.025 * LEAST(1.0, CAST(GREATEST(0, cd.source_diversity - 1) AS {float_type}) / 6.0)
                                        WHEN cd.edge_diversity = 2 THEN 0.840 + 0.035 * LEAST(1.0, CAST(GREATEST(0, cd.source_diversity - 1) AS {float_type}) / 5.0)
                                        ELSE (cd.max_fidelity * cd.connectivity_ratio)
                                    END +
                                    CASE
                                        WHEN cd.edge_count > cd.cluster_size - 1 THEN 0.005
                                        ELSE 0.0
                                    END
                                ) * cd.fanout_damping
                            )
                        ),
                        3
                    )
                END AS confidence_score,
                CASE
                    WHEN cd.cluster_size = 1 THEN 'SINGLETON_NO_MATCH_REQUIRED'
                    WHEN cd.subject_fanout >= 20 THEN
                        CONCAT('High fan-out over-merge risk (subject_fanout=', CAST(cd.subject_fanout AS {str_type}), ', ', CAST(cd.edge_diversity AS {str_type}), ' corroborating rules)')
                    WHEN cd.edge_diversity >= 2 THEN
                        CONCAT(CAST(cd.subject_count AS {str_type}), ' subject + ', CAST(cd.child_count AS {str_type}), ' child records corroborated by ', CAST(cd.edge_diversity AS {str_type}), ' rules across ', CAST(cd.source_diversity AS {str_type}), ' sources')
                    WHEN cd.edge_diversity = 1 THEN
                        CONCAT('Single-rule match (', CAST(cd.subject_count AS {str_type}), ' subject + ', CAST(cd.child_count AS {str_type}), ' child records across ', CAST(cd.source_diversity AS {str_type}), ' sources)')
                    ELSE 'Single-node or external-only cluster'
                END AS primary_reason
            FROM idr_work.cluster_density cd
        """)

    def _record_resolved_id_crosswalk(self) -> None:
        """Record retired/merged/split resolved_ids into idr_out.resolved_id_crosswalk before membership update."""
        try:
            if not self.adapter.table_exists("idr_out.resolved_id_crosswalk"):
                return
            if not self.adapter.table_exists("idr_out.identity_resolved_membership_current"):
                return
            prev_cnt = (
                self.adapter.query_one(
                    "SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current"
                )
                or 0
            )
            if prev_cnt == 0:
                return

            current_ts = self._dialect["current_timestamp"]
            source_query = f"""
                WITH prev_destinations AS (
                    SELECT
                        m.resolved_id AS previous_resolved_id,
                        COUNT(DISTINCT l.label) AS dest_count
                    FROM idr_out.identity_resolved_membership_current m
                    JOIN idr_work.lp_labels l ON m.entity_key = l.entity_key
                    GROUP BY m.resolved_id
                )
                SELECT
                    m.resolved_id AS previous_resolved_id,
                    l.label AS current_resolved_id,
                    CASE WHEN pd.dest_count > 1 THEN 'SPLIT' ELSE 'MERGED' END AS change_type,
                    COUNT(*) AS entities_moved,
                    '{self.run_id}' AS run_id,
                    {current_ts} AS updated_at
                FROM idr_out.identity_resolved_membership_current m
                JOIN idr_work.lp_labels l ON m.entity_key = l.entity_key
                JOIN prev_destinations pd ON m.resolved_id = pd.previous_resolved_id
                WHERE m.resolved_id != l.label
                GROUP BY m.resolved_id, l.label, pd.dest_count
            """
            self.upsert(
                target_table="idr_out.resolved_id_crosswalk",
                source_query=source_query,
                key_cols=["previous_resolved_id", "current_resolved_id"],
                update_cols=["change_type", "entities_moved", "run_id", "updated_at"],
                insert_cols=[
                    "previous_resolved_id",
                    "current_resolved_id",
                    "change_type",
                    "entities_moved",
                    "run_id",
                    "updated_at",
                ],
            )
        except Exception as e:
            self.logger.warning(f"Failed to record resolved_id_crosswalk: {e}")

    def _snapshot_current_outputs(self) -> Dict[str, bool]:
        """Snapshot mutable idr_out.*_current tables before Stage 8 writes begin."""
        snapshots: Dict[str, bool] = {}
        self._partial_profile_backups = set()
        if self.config and self.config.run_mode == "INCR":
            deleted = ""
            if self.adapter.table_exists("idr_work.deleted_entities"):
                deleted = " UNION ALL SELECT m.resolved_id FROM idr_out.identity_resolved_membership_current m JOIN idr_work.deleted_entities d ON d.entity_key=m.entity_key"
            elif self.adapter.table_exists("idr_work.deleted_no_wm_entities"):
                deleted = " UNION ALL SELECT m.resolved_id FROM idr_out.identity_resolved_membership_current m JOIN idr_work.deleted_no_wm_entities d ON d.entity_key=m.entity_key"
            self.adapter.execute(
                "CREATE OR REPLACE TABLE idr_work.output_affected_profile_ids AS "
                "SELECT DISTINCT resolved_id FROM ("
                "SELECT label AS resolved_id FROM idr_work.lp_labels "
                "UNION ALL SELECT m.resolved_id FROM idr_out.identity_resolved_membership_current m JOIN idr_work.lp_labels l ON m.entity_key=l.entity_key"
                + deleted
                + ") affected_ids"
            )
        from ..grouped_outputs import definitions_from_warehouse
        from ..profile_provenance import resolve_golden_profile_options

        gp_opts = resolve_golden_profile_options(self.adapter)
        grouped = ["grouped_"+d.id for d in definitions_from_warehouse(self.adapter)]
        extra_gp = ["golden_profile_provenance", "golden_profile_quality", *(f"golden_profiles_{lid}" for lid in gp_opts.lenses)]
        for tbl in (*_CURRENT_OUTPUT_TABLES, "golden_profiles", *extra_gp, *grouped):
            exists = bool(self.adapter.table_exists(f"idr_out.{tbl}"))
            if exists:
                predicate = ""
                if self.config and self.config.run_mode == "INCR" and (tbl in ("golden_profiles", "golden_profile_provenance", "golden_profile_quality") or tbl.startswith("grouped_")):
                    predicate = " WHERE resolved_id IN (SELECT resolved_id FROM idr_work.output_affected_profile_ids)"
                    self._partial_profile_backups.add(tbl)
                self.adapter.execute(f"CREATE OR REPLACE TABLE idr_work._backup_{tbl} AS SELECT * FROM idr_out.{tbl}{predicate}")
            snapshots[tbl] = exists
        return snapshots

    def _restore_current_outputs(self, snapshots: Dict[str, bool]) -> None:
        """Restore idr_out.*_current tables from pre-Stage-8 snapshots after a failure."""
        try:
            if self.adapter.table_exists("idr_out.identity_activation_delta"):
                safe_run = str(self.run_id).replace("'", "''")
                self.adapter.execute(
                    f"DELETE FROM idr_out.identity_activation_delta WHERE run_id = '{safe_run}'"
                )
        except Exception as delta_err:
            self.logger.error(
                f"Failed to rollback idr_out.identity_activation_delta: {delta_err}",
                extra={"run_id": self.run_id},
            )
        for tbl, existed in snapshots.items():
            if not existed:
                self.adapter.execute(f"DROP TABLE IF EXISTS idr_out.{tbl}")
                continue
            try:
                if self.adapter.table_exists(f"idr_work._backup_{tbl}"):
                    if tbl in self._partial_profile_backups:
                        self.adapter.execute(f"DELETE FROM idr_out.{tbl} WHERE resolved_id IN (SELECT resolved_id FROM idr_work.output_affected_profile_ids)")
                        self.adapter.execute(f"INSERT INTO idr_out.{tbl} SELECT * FROM idr_work._backup_{tbl}")
                        continue
                    if tbl == "golden_profiles" or tbl.startswith(("grouped_", "golden_profile")):
                        self.adapter.execute(f"CREATE OR REPLACE TABLE idr_out.{tbl} AS SELECT * FROM idr_work._backup_{tbl}")
                        continue
                    # Preserve table DDL constraints (e.g., DuckDB/Postgres PRIMARY KEY) while restoring rows.
                    self.adapter.execute(f"DELETE FROM idr_out.{tbl} WHERE 1=1")
                    self.adapter.execute(
                        f"INSERT INTO idr_out.{tbl} SELECT * FROM idr_work._backup_{tbl}"
                    )
            except Exception as restore_err:
                self.logger.error(
                    f"Failed to rollback idr_out.{tbl} from idr_work._backup_{tbl}: {restore_err}",
                    extra={"run_id": self.run_id},
                )

    def _cleanup_output_snapshots(self, snapshots: Dict[str, bool]) -> None:
        """Remove temporary Stage 8 backup tables from idr_work."""
        for tbl, existed in snapshots.items():
            if not existed:
                continue
            try:
                self.adapter.execute(f"DROP TABLE IF EXISTS idr_work._backup_{tbl}")
            except Exception as cleanup_err:
                self.logger.warning(
                    f"Failed to cleanup idr_work._backup_{tbl}: {cleanup_err}",
                    extra={"run_id": self.run_id},
                )

    def _enforce_blast_radius_gate(self, snapshots: Dict[str, bool]) -> None:
        """Abort Stage 8 commit if topological deltas exceed configured safety thresholds."""
        if not self.config:
            return
        max_moved_pct = getattr(self.config, "max_moved_entities_pct", None)
        max_cluster_delta_pct = getattr(self.config, "max_cluster_delta_pct", None)
        if max_moved_pct is None and max_cluster_delta_pct is None:
            return

        if max_moved_pct is not None and snapshots.get("identity_resolved_membership_current"):
            prev_total = int(
                self.adapter.query_one(
                    "SELECT COUNT(*) FROM idr_work._backup_identity_resolved_membership_current"
                )
                or 0
            )
            if prev_total > 0:
                moved_cnt = int(
                    self.adapter.query_one("""
                        SELECT COUNT(*)
                        FROM idr_work.lp_labels lp
                        JOIN idr_work._backup_identity_resolved_membership_current m
                          ON lp.entity_key = m.entity_key
                        WHERE lp.label != m.resolved_id
                    """)
                    or 0
                )
                moved_pct = (moved_cnt / prev_total) * 100.0
                if moved_pct > float(max_moved_pct):
                    raise RuntimeError(
                        f"Blast-radius circuit breaker triggered: moved_entities={moved_cnt:,}/{prev_total:,} "
                        f"({moved_pct:.2f}%) exceeds max_moved_entities_pct={float(max_moved_pct):.2f}%"
                    )

        if max_cluster_delta_pct is not None and snapshots.get(
            "identity_resolved_membership_current"
        ):
            run_mode = str(getattr(self.config, "run_mode", "FULL")).upper()
            if run_mode == "INCR":
                prev_clusters = int(
                    self.adapter.query_one("""
                        SELECT COUNT(DISTINCT m.resolved_id)
                        FROM idr_work._backup_identity_resolved_membership_current m
                        JOIN idr_work.lp_labels lp ON lp.entity_key = m.entity_key
                    """)
                    or 0
                )
            elif snapshots.get("identity_clusters_current"):
                prev_clusters = int(
                    self.adapter.query_one(
                        "SELECT COUNT(*) FROM idr_work._backup_identity_clusters_current"
                    )
                    or 0
                )
            else:
                prev_clusters = int(
                    self.adapter.query_one(
                        "SELECT COUNT(DISTINCT resolved_id) FROM idr_work._backup_identity_resolved_membership_current"
                    )
                    or 0
                )

            if prev_clusters > 0:
                proposed_clusters = int(
                    self.adapter.query_one("SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels")
                    or 0
                )
                delta = proposed_clusters - prev_clusters
                cluster_delta_pct = (abs(delta) / prev_clusters) * 100.0
                if cluster_delta_pct > float(max_cluster_delta_pct):
                    raise RuntimeError(
                        f"Blast-radius circuit breaker triggered: cluster_delta={delta:+d} "
                        f"({cluster_delta_pct:.2f}%) exceeds max_cluster_delta_pct={float(max_cluster_delta_pct):.2f}%"
                    )

    def generate_output(self, prepared_lenses=None) -> int:
        """Update output tables with resolved identities with rollback on mid-stage failure."""
        current_ts = self._dialect["current_timestamp"]
        snapshots = self._snapshot_current_outputs()

        # Pre-write blast-radius veto runs BEFORE any current-output mutation and
        # bypasses _restore_current_outputs so vetoed runs perform zero current-table writes.
        try:
            self._enforce_blast_radius_gate(snapshots)
        except Exception:
            self._cleanup_output_snapshots(snapshots)
            raise

        try:
            # 1. Identify impacted clusters for confidence scoring
            del_tbl = ("idr_work.deleted_entities" if self.adapter.table_exists("idr_work.deleted_entities") else "idr_work.deleted_no_wm_entities") if (self.config and self.config.run_mode == "INCR") else ""
            has_del = bool(del_tbl and self.adapter.table_exists(del_tbl))
            del_imp = f" UNION SELECT DISTINCT m.resolved_id FROM idr_out.identity_resolved_membership_current m JOIN {del_tbl} d ON d.entity_key = m.entity_key" if has_del else ""
            self.adapter.execute(f"CREATE OR REPLACE TABLE idr_work.impacted_resolved_ids AS SELECT DISTINCT label AS resolved_id FROM idr_work.lp_labels{del_imp}")
            self._record_resolved_id_crosswalk()
            if has_del:
                self.adapter.execute(f"DELETE FROM idr_work.lp_labels WHERE entity_key IN (SELECT entity_key FROM {del_tbl})")
                self.adapter.execute(f"DELETE FROM idr_out.identity_resolved_membership_current WHERE entity_key IN (SELECT entity_key FROM {del_tbl})")

            self.upsert(
                target_table="idr_out.identity_resolved_membership_current",
                source_query=f"""
                    SELECT
                        l.entity_key,
                        l.label AS resolved_id,
                        {current_ts} AS updated_at,
                        '{self.run_id}' AS run_id
                    FROM idr_work.lp_labels l
                """,
                key_cols=["entity_key"],
                update_cols=["resolved_id", "updated_at", "run_id"],
                insert_cols=[
                    "entity_key",
                    "resolved_id",
                    "updated_at",
                    "run_id",
                ],
            )

            # 2b. Cleanup stale memberships (FULL run only) so removed/inactive source tables
            # or hard-deleted source rows do not leave ghost memberships behind.
            if self.config and self.config.run_mode == "FULL":
                self.adapter.execute(f"""
                    DELETE FROM idr_out.identity_resolved_membership_current
                    WHERE run_id != '{self.run_id}'
                """)

            # 3. Update edges table (Insert / Upsert) BEFORE clusters to enable scoring.
            # In INCR mode, remove stale historical edges for re-extracted entities and
            # any edges invalidated by new exclusions before upserting freshly computed edges.
            if self.config and self.config.run_mode == "INCR":
                if self.adapter.table_exists("idr_work.reextracted_entities"):
                    self.adapter.execute("""
                        DELETE FROM idr_out.identity_edges_current
                        WHERE left_entity_key IN (SELECT entity_key FROM idr_work.reextracted_entities)
                           OR right_entity_key IN (SELECT entity_key FROM idr_work.reextracted_entities)
                    """)
                if self.adapter.table_exists("idr_meta.identifier_exclusion"):
                    excl_edge = self._exclusion_match_predicate(
                        "_excl_tgt.identifier_type",
                        "_excl_tgt.identifier_value_norm",
                        dialect=self.adapter.dialect,
                    )
                    self.adapter.execute(f"""
                        DELETE FROM idr_out.identity_edges_current AS _excl_tgt
                        WHERE {excl_edge}
                    """)

            edges_dedup_query = f"""
                SELECT
                    left_entity_key,
                    right_entity_key,
                    identifier_type,
                    MAX(identifier_value_norm) AS identifier_value_norm,
                    MAX(COALESCE(edge_score, 1.0)) AS edge_score,
                    {current_ts} AS first_seen_ts,
                    '{self.run_id}' AS run_id
                FROM idr_work.edges_new
                GROUP BY left_entity_key, right_entity_key, identifier_type
            """
            if self.adapter.dialect in ("duckdb", "postgres"):
                self.adapter.execute(f"""
                    INSERT INTO idr_out.identity_edges_current
                    (left_entity_key, right_entity_key, identifier_type, identifier_value_norm, edge_score, first_seen_ts, run_id)
                    {edges_dedup_query}
                    ON CONFLICT (left_entity_key, right_entity_key, identifier_type)
                    DO UPDATE SET edge_score = EXCLUDED.edge_score, last_seen_ts = EXCLUDED.first_seen_ts, run_id = EXCLUDED.run_id
                """)
            else:
                # MERGE for inserting new edges and updating last_seen_ts
                self.adapter.execute(f"""
                    MERGE INTO idr_out.identity_edges_current T
                    USING ({edges_dedup_query}) S
                    ON T.left_entity_key = S.left_entity_key
                       AND T.right_entity_key = S.right_entity_key
                       AND T.identifier_type = S.identifier_type
                    WHEN MATCHED THEN
                        UPDATE SET edge_score = S.edge_score, last_seen_ts = S.first_seen_ts, run_id = S.run_id
                    WHEN NOT MATCHED THEN
                        INSERT (left_entity_key, right_entity_key, identifier_type, identifier_value_norm, edge_score, first_seen_ts, last_seen_ts, run_id)
                        VALUES (S.left_entity_key, S.right_entity_key, S.identifier_type, S.identifier_value_norm, S.edge_score, S.first_seen_ts, S.first_seen_ts, S.run_id)
                """)

            # 3b. Cleanup stale edges (FULL run only)
            if self.config and self.config.run_mode == "FULL":
                self.adapter.execute(f"""
                    DELETE FROM idr_out.identity_edges_current
                    WHERE run_id != '{self.run_id}'
                """)

            # 3c. Update persistent identifiers store (if table exists)
            if self.adapter.table_exists("idr_out.identity_identifiers_current"):
                if self.config and self.config.run_mode == "INCR":
                    if self.adapter.table_exists("idr_work.reextracted_entities"):
                        self.adapter.execute("""
                            DELETE FROM idr_out.identity_identifiers_current
                            WHERE entity_key IN (SELECT entity_key FROM idr_work.reextracted_entities)
                        """)
                    if self.adapter.table_exists("idr_meta.identifier_exclusion"):
                        excl_id = self._exclusion_match_predicate(
                            "_excl_tgt.identifier_type",
                            "_excl_tgt.identifier_value_norm",
                            dialect=self.adapter.dialect,
                        )
                        self.adapter.execute(f"""
                            DELETE FROM idr_out.identity_identifiers_current AS _excl_tgt
                            WHERE {excl_id}
                        """)
                self.upsert(
                    target_table="idr_out.identity_identifiers_current",
                    source_query=f"""
                        SELECT
                            entity_key,
                            identifier_type,
                            identifier_value_norm,
                            MAX(CAST(is_hashed AS INTEGER)) = 1 AS is_hashed,
                            {current_ts} AS updated_at,
                            '{self.run_id}' AS run_id
                        FROM idr_work.identifiers_all
                        WHERE identifier_value_norm IS NOT NULL
                          AND LENGTH(TRIM(identifier_value_norm)) > 0
                        GROUP BY entity_key, identifier_type, identifier_value_norm
                    """,
                    key_cols=["entity_key", "identifier_type", "identifier_value_norm"],
                    update_cols=["is_hashed", "updated_at", "run_id"],
                    insert_cols=[
                        "entity_key",
                        "identifier_type",
                        "identifier_value_norm",
                        "is_hashed",
                        "updated_at",
                        "run_id",
                    ],
                )
                if self.config and self.config.run_mode == "FULL":
                    self.adapter.execute(f"""
                        DELETE FROM idr_out.identity_identifiers_current
                        WHERE run_id != '{self.run_id}'
                    """)

            # 4. Compute Confidence Scores
            self.compute_confidence_scores()

            # 5. Update clusters table (Now with calibrated confidence, fanout, & corroboration signals)
            self.upsert(
                target_table="idr_out.identity_clusters_current",
                source_query=f"""
                    SELECT
                        l.label AS resolved_id,
                        COALESCE(cc.cluster_size, COUNT(*)) AS cluster_size,
                        {current_ts} AS updated_at,
                        '{self.run_id}' AS run_id,
                        COALESCE(cc.confidence_score, 1.0) AS confidence_score,
                        COALESCE(cc.edge_diversity, 0) AS edge_diversity,
                        COALESCE(cc.edge_count, 0) AS edge_count,
                        COALESCE(cc.max_fanout, 1) AS max_fanout,
                        COALESCE(cc.connectivity_ratio, 1.0) AS match_density,
                        COALESCE(cc.primary_reason, 'Single-node cluster') AS primary_reason,
                        COALESCE(cc.subject_count, COUNT(*)) AS subject_count,
                        COALESCE(cc.child_count, 0) AS child_count,
                        COALESCE(cc.subject_fanout, 1) AS subject_fanout
                    FROM idr_work.lp_labels l
                    LEFT JOIN idr_work.cluster_confidence cc ON l.label = cc.resolved_id
                    GROUP BY
                        l.label, cc.cluster_size, cc.confidence_score, cc.edge_diversity,
                        cc.edge_count, cc.max_fanout, cc.connectivity_ratio,
                        cc.primary_reason, cc.subject_count, cc.child_count, cc.subject_fanout
                """,
                key_cols=["resolved_id"],
                update_cols=[
                    "cluster_size",
                    "updated_at",
                    "run_id",
                    "confidence_score",
                    "edge_diversity",
                    "edge_count",
                    "max_fanout",
                    "match_density",
                    "primary_reason",
                    "subject_count",
                    "child_count",
                    "subject_fanout",
                ],
                insert_cols=[
                    "resolved_id",
                    "cluster_size",
                    "updated_at",
                    "run_id",
                    "confidence_score",
                    "edge_diversity",
                    "edge_count",
                    "max_fanout",
                    "match_density",
                    "primary_reason",
                    "subject_count",
                    "child_count",
                    "subject_fanout",
                ],
            )

            # 5b. Cleanup stale clusters (FULL run or merged phantom clusters in INCR run)
            if self.config and self.config.run_mode == "FULL":
                self.adapter.execute(f"""
                    DELETE FROM idr_out.identity_clusters_current
                    WHERE run_id != '{self.run_id}'
                """)
            else:
                self.adapter.execute("""
                    DELETE FROM idr_out.identity_clusters_current
                    WHERE NOT EXISTS (
                        SELECT 1 FROM idr_out.identity_resolved_membership_current m
                        WHERE m.resolved_id = idr_out.identity_clusters_current.resolved_id
                    )
                """)

            # 4. Build Unified Profiles (Golden Record) BEFORE advancing watermarks so
            # a failed profile build does not advance watermarks and skip entities on retry.
            from ..profile_provenance import resolve_golden_profile_options

            gp_opts = resolve_golden_profile_options(
                self.adapter,
                getattr(self.config, "emit_profile_provenance", None) if self.config else None,
                getattr(self.config, "emit_profile_quality", None) if self.config else None,
            )
            try:
                builder = ProfileBuilder(self.adapter)
                run_mode = self.config.run_mode if self.config else "FULL"
                builder.build_profiles(
                    self.run_id,
                    run_mode=run_mode,
                    emit_provenance=gp_opts.emit_provenance,
                    emit_quality=gp_opts.emit_quality,
                )
            except Exception as e:
                self.logger.error(f"Profile generation failed: {e}", extra={"run_id": self.run_id})
                self._warnings.append(f"Profile generation failed: {str(e)}")
                raise RuntimeError(f"Golden profile generation failed: {e}") from e

            from ..grouped_outputs import materialize_grouped_outputs
            self.grouped_output_counts = materialize_grouped_outputs(self.adapter, self.run_id, self.config.run_mode if self.config else "FULL")

            # Publish prepared lenses inside the Stage 8 rollback window before advancing watermarks.
            published_lenses = []
            for lid, cache in (prepared_lenses or []):
                self.adapter.execute(
                    f"CREATE OR REPLACE TABLE idr_work.lp_labels_lens AS SELECT * FROM {cache}"
                )
                self.materialize_lens_output(lid)
                self.adapter.execute(f"DROP TABLE IF EXISTS {cache}")
                published_lenses.append(lid)
                if lid in gp_opts.lenses:
                    builder.build_profiles(
                        self.run_id, run_mode="FULL", target_table=f"idr_out.golden_profiles_{lid}",
                        membership_table="idr_out.identity_lens_membership_current",
                        clusters_table="idr_out.identity_lens_clusters_current", lens_id=lid,
                    )

            # Opt-in activation changelog (0.0s overhead when disabled)
            from ..activation_delta import materialize_activation_delta

            self.activation_delta_summary = materialize_activation_delta(
                self.adapter,
                run_id=self.run_id,
                run_mode=self.config.run_mode if self.config else "FULL",
                snapshots=snapshots,
                emit_override=getattr(self.config, "emit_activation_delta", None)
                if self.config
                else None,
                lens_ids=published_lenses,
            )

            # Count distinct old/new cluster IDs whose memberships actually changed.
            # Include retired IDs after merges and deleted records, not only this run's labels.
            if snapshots.get("identity_resolved_membership_current"):
                self.clusters_changed = int(
                    self.adapter.query_one("""
                    WITH changed AS (
                        SELECT prev_m.resolved_id AS old_id, curr_m.resolved_id AS new_id
                        FROM idr_work._backup_identity_resolved_membership_current prev_m
                        FULL OUTER JOIN idr_out.identity_resolved_membership_current curr_m
                          ON prev_m.entity_key = curr_m.entity_key
                        WHERE prev_m.resolved_id IS NULL OR curr_m.resolved_id IS NULL
                           OR prev_m.resolved_id <> curr_m.resolved_id
                    ), ids AS (
                        SELECT old_id AS resolved_id FROM changed
                        UNION ALL SELECT new_id AS resolved_id FROM changed
                    ) SELECT COUNT(DISTINCT resolved_id) FROM ids WHERE resolved_id IS NOT NULL
                """)
                    or 0
                )
            else:
                self.clusters_changed = int(
                    self.adapter.query_one(
                        "SELECT COUNT(DISTINCT resolved_id) FROM idr_out.identity_resolved_membership_current"
                    )
                    or 0
                )

            wm_src = "SELECT table_id, watermark_value FROM idr_work.entities_delta WHERE watermark_value IS NOT NULL" + (" UNION ALL SELECT table_id, watermark_value FROM idr_work.tombstone_entities WHERE watermark_value IS NOT NULL" if self.adapter.table_exists("idr_work.tombstone_entities") else "")
            self.upsert(
                target_table="idr_meta.run_state",
                source_query=f"""
                    SELECT d.table_id, CASE WHEN rs.last_watermark_value IS NOT NULL AND rs.last_watermark_value > d.max_wm THEN rs.last_watermark_value ELSE d.max_wm END AS last_watermark_value, '{self.run_id}' AS last_run_id, {current_ts} AS updated_at
                    FROM (SELECT table_id, MAX(watermark_value) AS max_wm FROM ({wm_src}) w GROUP BY table_id) d
                    LEFT JOIN idr_meta.run_state rs ON rs.table_id = d.table_id
                """,
                key_cols=["table_id"],
                update_cols=["last_watermark_value", "last_run_id", "updated_at"],
                insert_cols=["table_id", "last_watermark_value", "last_run_id", "updated_at"],
            )

            # Return total golden profiles or clusters generated
            try:
                res = self.adapter.query("SELECT COUNT(*) as cnt FROM idr_out.golden_profiles")
                return int(res[0]["cnt"]) if res else 0
            except Exception:
                try:
                    res = self.adapter.query(
                        "SELECT COUNT(*) as cnt FROM idr_out.identity_clusters_current"
                    )
                    return int(res[0]["cnt"]) if res else 0
                except Exception:
                    return 0
        except Exception:
            self._restore_current_outputs(snapshots)
            raise
        finally:
            self._cleanup_output_snapshots(snapshots)

    def generate_dry_run_output(self) -> None:
        """Generate dry run analysis without updating production tables."""
        dry_run_cluster = (
            "CLUSTER BY run_id, change_type, entity_key "
            if self.adapter.dialect == "bigquery"
            else ""
        )
        lens = (self.config.lens or "default") if self.config else "default"
        named_lens = lens.lower() not in ("default", "none", "__none__")
        membership = (
            "idr_out.identity_lens_membership_current"
            if named_lens
            else "idr_out.identity_resolved_membership_current"
        )
        lens_pred = (
            f" AND m.lens_id = '{self._validate_metadata_value(lens, 'identifier', 'lens_id')}'"
            if named_lens
            else ""
        )
        # Analyze what would change against the same saved graph view.
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_out.dry_run_results {dry_run_cluster}AS
            SELECT
                lp.entity_key,
                m.resolved_id AS current_resolved_id,
                lp.label AS new_resolved_id,
                CASE
                    WHEN m.resolved_id IS NULL THEN 'NEW'
                    WHEN m.resolved_id != lp.label THEN 'MOVED'
                    ELSE 'UNCHANGED'
                END AS change_type,
                '{self.run_id}' AS run_id
            FROM idr_work.lp_labels lp
            LEFT JOIN {membership} m
                ON lp.entity_key = m.entity_key {lens_pred}
        """)

        # Summary statistics
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_out.dry_run_summary AS
            SELECT
                '{self.run_id}' AS run_id,
                COUNT(CASE WHEN change_type = 'NEW' THEN 1 END) AS new_entities,
                COUNT(CASE WHEN change_type = 'MOVED' THEN 1 END) AS moved_entities,
                COUNT(CASE WHEN change_type = 'UNCHANGED' THEN 1 END) AS unchanged_entities,
                COUNT(*) AS total_entities,
                {self._dialect["current_timestamp"]} AS analyzed_at
            FROM idr_out.dry_run_results
            WHERE run_id = '{self.run_id}'
        """)

    def materialize_lens_output(self, lens_id: str) -> int:
        """Persist per-lens cluster memberships and cluster summaries."""
        safe_lens = self._validate_metadata_value(lens_id, "identifier", "lens_id")
        current_ts = self._dialect["current_timestamp"]

        self.upsert(
            target_table="idr_out.identity_lens_membership_current",
            source_query=f"""
                SELECT
                    '{safe_lens}' AS lens_id,
                    entity_key,
                    label AS resolved_id,
                    {current_ts} AS updated_at,
                    '{self.run_id}' AS run_id
                FROM idr_work.lp_labels_lens
            """,
            key_cols=["lens_id", "entity_key"],
            update_cols=["resolved_id", "updated_at", "run_id"],
            insert_cols=["lens_id", "entity_key", "resolved_id", "updated_at", "run_id"],
        )

        if self.config and self.config.run_mode == "FULL":
            self.adapter.execute(f"DELETE FROM idr_out.identity_lens_membership_current WHERE lens_id = '{safe_lens}' AND run_id != '{self.run_id}'")
        else:
            dt = "idr_work.deleted_entities" if self.adapter.table_exists("idr_work.deleted_entities") else ("idr_work.deleted_no_wm_entities" if self.adapter.table_exists("idr_work.deleted_no_wm_entities") else "")
            if dt:
                self.adapter.execute(f"DELETE FROM idr_out.identity_lens_membership_current WHERE lens_id = '{safe_lens}' AND entity_key IN (SELECT entity_key FROM {dt})")

        self.upsert(
            target_table="idr_out.identity_lens_clusters_current",
            source_query=f"""
                SELECT
                    '{safe_lens}' AS lens_id,
                    label AS resolved_id,
                    COUNT(*) AS cluster_size,
                    {current_ts} AS updated_at,
                    '{self.run_id}' AS run_id
                FROM idr_work.lp_labels_lens
                GROUP BY label
            """,
            key_cols=["lens_id", "resolved_id"],
            update_cols=["cluster_size", "updated_at", "run_id"],
            insert_cols=["lens_id", "resolved_id", "cluster_size", "updated_at", "run_id"],
        )

        if self.config and self.config.run_mode == "FULL":
            self.adapter.execute(f"""
                DELETE FROM idr_out.identity_lens_clusters_current
                WHERE lens_id = '{safe_lens}' AND run_id != '{self.run_id}'
            """)
        else:
            self.adapter.execute(f"""
                DELETE FROM idr_out.identity_lens_clusters_current
                WHERE lens_id = '{safe_lens}'
                  AND resolved_id NOT IN (
                      SELECT DISTINCT resolved_id
                      FROM idr_out.identity_lens_membership_current
                      WHERE lens_id = '{safe_lens}'
                  )
            """)

        cnt = self.adapter.query_one(
            f"SELECT COUNT(DISTINCT resolved_id) FROM idr_out.identity_lens_membership_current WHERE lens_id = '{safe_lens}'"
        )
        return int(cnt or 0)
