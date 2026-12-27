"""
Graph processing stage for IDR pipeline.

Handles deterministic + external scored edge building, label propagation,
and policy-scoped Multi-Lens graph views.
"""

from typing import Dict

from ..exceptions import GraphNotConverged
from ..external_edges import count_active_external_sources, ingest_external_edges
from .base import BaseStage, StageContext


class GraphStage(BaseStage):
    """Builds edges and resolves connected components via label propagation."""

    def __init__(self, ctx: StageContext, config=None):
        super().__init__(ctx)
        self.config = config
        self.run_mode = config.run_mode if config else "FULL"

    def _swap_tables(self, base_table: str, new_table: str) -> None:
        """Safely swap new_table into base_table across dialects (BigQuery lacks ALTER TABLE RENAME)."""
        if self.adapter.dialect == "bigquery":
            self.adapter.execute(
                f"CREATE OR REPLACE TABLE {base_table} AS SELECT * FROM {new_table}"
            )
            self.adapter.execute(f"DROP TABLE IF EXISTS {new_table}")
        else:
            self.adapter.execute(f"DROP TABLE IF EXISTS {base_table}")
            rename_target = (
                base_table
                if self.adapter.dialect in ("snowflake", "databricks")
                else base_table.split(".")[-1]
            )
            self.adapter.execute(f"ALTER TABLE {new_table} RENAME TO {rename_target}")

    def _apply_pre_edge_overrides(self) -> None:
        """Remove ISOLATE entities from identifiers_all before anchor edge grouping."""
        try:
            if not self.adapter.table_exists("idr_meta.identity_override"):
                return
            iso_cnt = (
                self.adapter.query_one("""
                SELECT COUNT(*) FROM idr_meta.identity_override
                WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
            """)
                or 0
            )
            if iso_cnt > 0:
                self.adapter.execute("""
                    DELETE FROM idr_work.identifiers_all
                    WHERE entity_key IN (
                        SELECT entity_key_a FROM idr_meta.identity_override
                        WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                    )
                """)
        except Exception as e:
            self.logger.warning(f"Failed to apply ISOLATE overrides: {e}")

    def _apply_post_edge_overrides(self) -> None:
        """Apply DO_NOT_LINK edge exclusions and FORCE_LINK manual edges."""
        try:
            if not self.adapter.table_exists("idr_meta.identity_override"):
                return
            ov_cnt = (
                self.adapter.query_one("""
                SELECT COUNT(*) FROM idr_meta.identity_override WHERE is_active = TRUE
            """)
                or 0
            )
            if ov_cnt == 0:
                return

            # 0. ISOLATE: strip external edges touching isolated entities
            self.adapter.execute("""
                DELETE FROM idr_work.edges_new
                WHERE left_entity_key IN (
                    SELECT entity_key_a FROM idr_meta.identity_override
                    WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                ) OR right_entity_key IN (
                    SELECT entity_key_a FROM idr_meta.identity_override
                    WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                )
            """)

            # 1. DO_NOT_LINK: set-based removal of direct edges and shared-anchor edges (zero Python string interpolation)
            self.adapter.execute("""
                DELETE FROM idr_work.edges_new
                WHERE EXISTS (
                    SELECT 1 FROM idr_meta.identity_override o
                    WHERE o.is_active = TRUE
                      AND UPPER(o.override_type) = 'DO_NOT_LINK'
                      AND (
                          (idr_work.edges_new.left_entity_key = o.entity_key_a AND idr_work.edges_new.right_entity_key = o.entity_key_b)
                          OR (idr_work.edges_new.left_entity_key = o.entity_key_b AND idr_work.edges_new.right_entity_key = o.entity_key_a)
                      )
                )
            """)
            self.adapter.execute("""
                DELETE FROM idr_work.edges_new
                WHERE EXISTS (
                    SELECT 1 FROM idr_meta.identity_override o
                    WHERE o.is_active = TRUE
                      AND UPPER(o.override_type) = 'DO_NOT_LINK'
                      AND idr_work.edges_new.left_entity_key = CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_a ELSE o.entity_key_b END
                      AND EXISTS (
                          SELECT 1 FROM idr_work.identifiers_all ia
                          JOIN idr_work.identifiers_all ib
                            ON ia.identifier_type = ib.identifier_type
                           AND ia.identifier_value_norm = ib.identifier_value_norm
                          WHERE ia.entity_key = o.entity_key_a
                            AND ib.entity_key = o.entity_key_b
                            AND idr_work.edges_new.identifier_type = ia.identifier_type
                            AND idr_work.edges_new.identifier_value_norm = ia.identifier_value_norm
                      )
                )
            """)

            # 2. FORCE_LINK: set-based edge injection (skipping isolated endpoints)
            float_type = self._dialect.get("float_type", "DOUBLE")
            split_expr = self._dialect["split_part"]("ek.entity_key", ":", 1)
            self.adapter.execute(f"""
                INSERT INTO idr_work.edges_new (left_entity_key, right_entity_key, identifier_type, identifier_value_norm, edge_score)
                SELECT
                    CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_a ELSE o.entity_key_b END,
                    CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_b ELSE o.entity_key_a END,
                    'MANUAL_OVERRIDE',
                    'FORCE_LINK',
                    CAST(1.0 AS {float_type})
                FROM idr_meta.identity_override o
                WHERE o.is_active = TRUE
                  AND UPPER(o.override_type) = 'FORCE_LINK'
                  AND o.entity_key_a IS NOT NULL
                  AND o.entity_key_b IS NOT NULL
                  AND o.entity_key_a != o.entity_key_b
                  AND NOT EXISTS (
                      SELECT 1 FROM idr_meta.identity_override iso
                      WHERE iso.is_active = TRUE
                        AND UPPER(iso.override_type) = 'ISOLATE'
                        AND iso.entity_key_a IN (o.entity_key_a, o.entity_key_b)
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM idr_work.edges_new en
                      WHERE en.left_entity_key = CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_a ELSE o.entity_key_b END
                        AND en.right_entity_key = CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_b ELSE o.entity_key_a END
                  )
            """)
            self.adapter.execute(f"""
                INSERT INTO idr_work.entities_delta (run_id, table_id, entity_key, watermark_value)
                SELECT DISTINCT
                    '{self.run_id}',
                    CASE WHEN POSITION(':' IN ek.entity_key) > 0 THEN {split_expr} ELSE 'manual' END,
                    ek.entity_key,
                    NULL
                FROM (
                    SELECT entity_key_a AS entity_key
                    FROM idr_meta.identity_override
                    WHERE is_active = TRUE AND UPPER(override_type) = 'FORCE_LINK'
                      AND entity_key_a IS NOT NULL AND entity_key_b IS NOT NULL AND entity_key_a != entity_key_b
                    UNION
                    SELECT entity_key_b AS entity_key
                    FROM idr_meta.identity_override
                    WHERE is_active = TRUE AND UPPER(override_type) = 'FORCE_LINK'
                      AND entity_key_a IS NOT NULL AND entity_key_b IS NOT NULL AND entity_key_a != entity_key_b
                ) ek
                WHERE NOT EXISTS (
                    SELECT 1 FROM idr_work.entities_delta ed WHERE ed.entity_key = ek.entity_key
                )
            """)
        except Exception as e:
            self.logger.warning(f"Failed to apply post-edge overrides: {e}")

    def _has_multiple_entity_kinds(self) -> bool:
        """Return True when >= 2 distinct semantic entity_kinds were detected on active sources."""
        return bool(getattr(self.ctx, "has_multiple_entity_kinds", False))

    def build_edges(self) -> int:
        """Build identity edges using anchor-based approach."""
        self._apply_pre_edge_overrides()

        max_allowed_expr = (
            f"LEAST(COALESCE(MIN(max_group_size), 10000), {int(self.config.max_group_size)})"
            if getattr(self.config, "max_group_size", None)
            else "COALESCE(MIN(max_group_size), 10000)"
        )

        # This uses the N-1 edge approach (anchor-based) instead of N² fully connected.
        # Deduplicate (entity_key, identifier_type, identifier_value_norm) first so multiple
        # upstream mappings for the same member cannot emit duplicate edges or inflate counts.
        edges_cluster = (
            "CLUSTER BY left_entity_key, right_entity_key, identifier_type "
            if self.adapter.dialect == "bigquery"
            else ""
        )
        multi_kind = self._has_multiple_entity_kinds()
        float_type = self._dialect.get("float_type", "DOUBLE")
        try:
            id_cols = {
                str(c.get("name", "")).lower()
                for c in (self.adapter.get_table_columns("idr_work.identifiers_all") or [])
            }
        except Exception:
            id_cols = set()
        has_edge_score_col = "edge_score" in id_cols
        es_agg_i = (
            f"MAX(COALESCE(i.edge_score, CAST(1.0 AS {float_type}))) AS edge_score"
            if has_edge_score_col
            else f"CAST(1.0 AS {float_type}) AS edge_score"
        )
        es_agg = (
            f"MAX(COALESCE(edge_score, CAST(1.0 AS {float_type}))) AS edge_score"
            if has_edge_score_col
            else f"CAST(1.0 AS {float_type}) AS edge_score"
        )
        if multi_kind:
            src_prefix_expr = (
                "SPLIT(i.entity_key, ':')[SAFE_OFFSET(0)]"
                if self.adapter.dialect == "bigquery"
                else "SPLIT_PART(i.entity_key, ':', 1)"
            )
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.edges_new {edges_cluster}AS
                WITH dedup_identifiers AS (
                    SELECT
                        i.entity_key,
                        LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person')) AS entity_kind,
                        i.identifier_type,
                        i.identifier_value_norm,
                        MIN(i.max_group_size) AS max_group_size,
                        {es_agg_i}
                    FROM idr_work.identifiers_all i
                    LEFT JOIN idr_meta.source_table st
                        ON st.table_id = {src_prefix_expr}
                    WHERE i.identifier_value_norm IS NOT NULL
                      AND LENGTH(TRIM(i.identifier_value_norm)) > 0
                    GROUP BY
                        i.entity_key,
                        LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person')),
                        i.identifier_type,
                        i.identifier_value_norm
                ),
                identifier_groups AS (
                    SELECT
                        entity_kind,
                        identifier_type,
                        identifier_value_norm,
                        COUNT(*) as group_size,
                        MIN(entity_key) as anchor_key,
                        {max_allowed_expr} as max_allowed,
                        MAX(edge_score) as edge_score
                    FROM dedup_identifiers
                    GROUP BY entity_kind, identifier_type, identifier_value_norm
                    HAVING COUNT(*) > 1
                ),
                valid_groups AS (
                    SELECT * FROM identifier_groups
                    WHERE group_size <= max_allowed
                )
                SELECT
                    i.entity_key AS left_entity_key,
                    g.anchor_key AS right_entity_key,
                    i.identifier_type,
                    i.identifier_value_norm,
                    CAST(g.edge_score AS {float_type}) AS edge_score
                FROM dedup_identifiers i
                JOIN valid_groups g
                    ON i.entity_kind = g.entity_kind
                    AND i.identifier_type = g.identifier_type
                    AND i.identifier_value_norm = g.identifier_value_norm
                WHERE i.entity_key != g.anchor_key
            """)
        else:
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.edges_new {edges_cluster}AS
                WITH dedup_identifiers AS (
                    SELECT
                        entity_key,
                        identifier_type,
                        identifier_value_norm,
                        MIN(max_group_size) AS max_group_size,
                        {es_agg}
                    FROM idr_work.identifiers_all
                    WHERE identifier_value_norm IS NOT NULL
                      AND LENGTH(TRIM(identifier_value_norm)) > 0
                    GROUP BY entity_key, identifier_type, identifier_value_norm
                ),
                identifier_groups AS (
                    SELECT
                        identifier_type,
                        identifier_value_norm,
                        COUNT(*) as group_size,
                        MIN(entity_key) as anchor_key,
                        {max_allowed_expr} as max_allowed,
                        MAX(edge_score) as edge_score
                    FROM dedup_identifiers
                    GROUP BY identifier_type, identifier_value_norm
                    HAVING COUNT(*) > 1
                ),
                valid_groups AS (
                    SELECT * FROM identifier_groups
                    WHERE group_size <= max_allowed
                ),
                skipped_groups AS (
                    SELECT * FROM identifier_groups
                    WHERE group_size > max_allowed
                )
                SELECT
                    i.entity_key AS left_entity_key,
                    g.anchor_key AS right_entity_key,
                    i.identifier_type,
                    i.identifier_value_norm,
                    CAST(g.edge_score AS {float_type}) AS edge_score
                FROM dedup_identifiers i
                JOIN valid_groups g
                    ON i.identifier_type = g.identifier_type
                    AND i.identifier_value_norm = g.identifier_value_norm
                WHERE i.entity_key != g.anchor_key
            """)

        if self.config and self.config.strict:
            if count_active_external_sources(self.adapter) > 0:
                self._warnings.append(
                    "External edge sources skipped (--strict deterministic mode)"
                )
        else:
            ext_ingested = ingest_external_edges(self, self.run_mode)
            if (
                ext_ingested > 0
                and self.run_mode == "INCR"
                and self.adapter.table_exists("idr_out.identity_resolved_membership_current")
            ):
                # Expand entities_delta to include full existing clusters of external edge endpoints
                # so INCR label propagation never tears existing clusters apart.
                split_expr = self._dialect["split_part"]("ep.entity_key", ":", 1)
                self.adapter.execute(f"""
                    INSERT INTO idr_work.entities_delta (run_id, table_id, entity_key, watermark_value)
                    SELECT DISTINCT
                        '{self.run_id}',
                        {split_expr},
                        ep.entity_key,
                        NULL
                    FROM (
                        SELECT left_entity_key AS entity_key FROM idr_work.external_edges_staged WHERE is_hub_skipped = 0
                        UNION
                        SELECT right_entity_key AS entity_key FROM idr_work.external_edges_staged WHERE is_hub_skipped = 0
                        UNION
                        SELECT m2.entity_key
                        FROM (
                            SELECT left_entity_key AS entity_key FROM idr_work.external_edges_staged WHERE is_hub_skipped = 0
                            UNION
                            SELECT right_entity_key AS entity_key FROM idr_work.external_edges_staged WHERE is_hub_skipped = 0
                        ) ext_ep
                        JOIN idr_out.identity_resolved_membership_current m1 ON m1.entity_key = ext_ep.entity_key
                        JOIN idr_out.identity_resolved_membership_current m2 ON m2.resolved_id = m1.resolved_id
                    ) ep
                    WHERE NOT EXISTS (
                        SELECT 1 FROM idr_work.entities_delta ed
                        WHERE ed.run_id = '{self.run_id}' AND ed.entity_key = ep.entity_key
                    )
                """)

        self._apply_post_edge_overrides()

        # Log skipped groups (dry_run writes to idr_work staging so idr_out stays untouched)
        try:
            skipped_src = (
                f"""
                    SELECT identifier_type, identifier_value_norm, COUNT(*) AS group_size, {max_allowed_expr} AS max_allowed
                    FROM (
                        SELECT i.entity_key, LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person')) AS entity_kind,
                               i.identifier_type, i.identifier_value_norm, MIN(i.max_group_size) AS max_group_size
                        FROM idr_work.identifiers_all i
                        LEFT JOIN idr_meta.source_table st ON st.table_id = {src_prefix_expr}
                        WHERE i.identifier_value_norm IS NOT NULL AND LENGTH(TRIM(i.identifier_value_norm)) > 0
                        GROUP BY i.entity_key, LOWER(COALESCE(NULLIF(TRIM(st.entity_kind), ''), 'person')), i.identifier_type, i.identifier_value_norm
                    ) d
                    GROUP BY entity_kind, identifier_type, identifier_value_norm
                    HAVING COUNT(*) > {max_allowed_expr}
                """
                if multi_kind
                else f"""
                    SELECT identifier_type, identifier_value_norm, COUNT(*) AS group_size, {max_allowed_expr} AS max_allowed
                    FROM (
                        SELECT entity_key, identifier_type, identifier_value_norm, MIN(max_group_size) AS max_group_size
                        FROM idr_work.identifiers_all
                        WHERE identifier_value_norm IS NOT NULL AND LENGTH(TRIM(identifier_value_norm)) > 0
                        GROUP BY entity_key, identifier_type, identifier_value_norm
                    ) d
                    GROUP BY identifier_type, identifier_value_norm
                    HAVING COUNT(*) > {max_allowed_expr}
                """
            )
            if self.config and self.config.dry_run:
                self.adapter.execute(f"""
                    CREATE OR REPLACE TABLE idr_work.skipped_identifier_groups_dry AS
                    SELECT
                        '{self.run_id}' as run_id,
                        identifier_type,
                        identifier_value_norm,
                        group_size,
                        max_allowed,
                        '' as sample_entity_keys,
                        'EXCEEDED_MAX_GROUP_SIZE' as reason,
                        {self._dialect["current_timestamp"]} as skipped_at
                    FROM ({skipped_src}) skipped
                """)
            else:
                self.adapter.execute(f"""
                    INSERT INTO idr_out.skipped_identifier_groups
                    (run_id, identifier_type, identifier_value_norm, group_size, max_allowed, sample_entity_keys, reason, skipped_at)
                    SELECT
                        '{self.run_id}' as run_id,
                        identifier_type,
                        identifier_value_norm,
                        group_size,
                        max_allowed,
                        '' as sample_entity_keys,
                        'EXCEEDED_MAX_GROUP_SIZE' as reason,
                        {self._dialect["current_timestamp"]} as skipped_at
                    FROM ({skipped_src}) skipped
                """)
        except Exception:
            pass  # Table may have different schema

        count = self.adapter.query_one("SELECT COUNT(*) FROM idr_work.edges_new")

        # Generate edge evidence if enabled (audit trail for why edges matched)
        if (
            self._generate_evidence
            and count
            and count > 0
            and not (self.config and self.config.dry_run)
        ):
            try:
                if self.run_mode == "FULL":
                    self.adapter.execute("DELETE FROM idr_out.edge_evidence WHERE 1=1")

                # Use CONCAT for BigQuery/Databricks, || for DuckDB/Snowflake
                if self.adapter.dialect in ("bigquery", "databricks"):
                    fallback_rule_expr = "CONCAT('exact_', e.identifier_type)"
                else:
                    fallback_rule_expr = "'exact_' || e.identifier_type"

                has_ext_meta = bool(self.adapter.table_exists("idr_meta.external_edge_source"))
                ext_join_sql = (
                    """
                    LEFT JOIN (
                        SELECT UPPER(edge_type) AS edge_type_upper, MIN(edge_source_id) AS edge_source_id
                        FROM idr_meta.external_edge_source
                        WHERE is_active = TRUE
                        GROUP BY UPPER(edge_type)
                    ) es ON UPPER(e.identifier_type) = es.edge_type_upper
                    """
                    if has_ext_meta
                    else ""
                )
                rule_id_select = (
                    f"COALESCE(es.edge_source_id, r.rule_id, {fallback_rule_expr}) as rule_id,"
                    if has_ext_meta
                    else f"COALESCE(r.rule_id, {fallback_rule_expr}) as rule_id,"
                )
                self.adapter.execute(f"""
                    INSERT INTO idr_out.edge_evidence
                    (run_id, entity_key_a, entity_key_b, rule_id, identifier_type,
                     match_value, score, created_at)
                    SELECT
                        '{self.run_id}' as run_id,
                        e.left_entity_key as entity_key_a,
                        e.right_entity_key as entity_key_b,
                        {rule_id_select}
                        e.identifier_type,
                        e.identifier_value_norm as match_value,
                        COALESCE(e.edge_score, CAST(1.0 AS {float_type})) as score,
                        {self._dialect["current_timestamp"]} as created_at
                    FROM idr_work.edges_new e
                    LEFT JOIN (
                        SELECT identifier_type, MIN(rule_id) AS rule_id
                        FROM idr_meta.rule
                        WHERE is_active = TRUE
                        GROUP BY identifier_type
                    ) r ON LOWER(e.identifier_type) = LOWER(r.identifier_type)
                    {ext_join_sql}
                """)
            except Exception as e:
                self._warnings.append(f"Edge evidence generation failed: {e}")

        return count or 0

    def label_propagation(self, max_iters: int) -> tuple:
        """Run label propagation to find connected components."""
        # Build undirected edge list
        # If running in incremental mode and historical edges exist,
        # preserve existing edges between candidate entities in delta batch.
        existing_edges_sql = ""
        if self.run_mode == "INCR":
            try:
                edge_count = self.adapter.query_one(
                    "SELECT COUNT(*) FROM idr_out.identity_edges_current"
                )
                if edge_count and edge_count > 0:
                    reextracted_filter = ""
                    if self.adapter.table_exists("idr_work.reextracted_entities"):
                        reextracted_filter = """
                          AND NOT EXISTS (
                              SELECT 1 FROM idr_work.reextracted_entities r
                              WHERE r.entity_key = e.left_entity_key
                                 OR r.entity_key = e.right_entity_key
                          )
                        """
                    excl_edge_filter = ""
                    if self.adapter.table_exists("idr_meta.identifier_exclusion"):
                        excl_e = self._exclusion_match_predicate(
                            "e.identifier_type",
                            "e.identifier_value_norm",
                            dialect=self.adapter.dialect,
                        )
                        excl_edge_filter = f"AND NOT {excl_e}"
                    existing_edges_sql = f"""
                        UNION ALL
                        SELECT e.left_entity_key AS src, e.right_entity_key AS dst
                        FROM idr_out.identity_edges_current e
                        JOIN idr_work.entities_delta ed1 ON e.left_entity_key = ed1.entity_key
                        JOIN idr_work.entities_delta ed2 ON e.right_entity_key = ed2.entity_key
                        WHERE 1=1
                        {reextracted_filter}
                        {excl_edge_filter}
                        UNION ALL
                        SELECT e.right_entity_key AS src, e.left_entity_key AS dst
                        FROM idr_out.identity_edges_current e
                        JOIN idr_work.entities_delta ed1 ON e.left_entity_key = ed1.entity_key
                        JOIN idr_work.entities_delta ed2 ON e.right_entity_key = ed2.entity_key
                        WHERE 1=1
                        {reextracted_filter}
                        {excl_edge_filter}
                    """
            except Exception:
                pass

        lp_edges_cluster = "CLUSTER BY src, dst " if self.adapter.dialect == "bigquery" else ""
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.lp_edges {lp_edges_cluster}AS
            SELECT left_entity_key AS src, right_entity_key AS dst FROM idr_work.edges_new
            UNION ALL
            SELECT right_entity_key AS src, left_entity_key AS dst FROM idr_work.edges_new
            {existing_edges_sql}
        """)

        # Ensure ISOLATE and DO_NOT_LINK overrides are respected even over historical INCR edges
        try:
            if self.adapter.table_exists("idr_meta.identity_override"):
                ov_cnt = (
                    self.adapter.query_one(
                        "SELECT COUNT(*) FROM idr_meta.identity_override WHERE is_active = TRUE"
                    )
                    or 0
                )
                if ov_cnt > 0:
                    self.adapter.execute("""
                        DELETE FROM idr_work.lp_edges
                        WHERE src IN (
                            SELECT entity_key_a FROM idr_meta.identity_override
                            WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                        )
                        OR dst IN (
                            SELECT entity_key_a FROM idr_meta.identity_override
                            WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                        )
                    """)
                    self.adapter.execute("""
                        DELETE FROM idr_work.lp_edges
                        WHERE EXISTS (
                            SELECT 1 FROM idr_meta.identity_override o
                            WHERE o.is_active = TRUE
                              AND UPPER(o.override_type) = 'DO_NOT_LINK'
                              AND (
                                  (idr_work.lp_edges.src = o.entity_key_a AND idr_work.lp_edges.dst = o.entity_key_b)
                                  OR (idr_work.lp_edges.src = o.entity_key_b AND idr_work.lp_edges.dst = o.entity_key_a)
                              )
                        )
                    """)
        except Exception:
            pass

        # Check if there are any edges to propagate
        edge_cnt = self.adapter.query_one("SELECT COUNT(*) FROM idr_work.lp_edges") or 0

        if edge_cnt == 0:
            # All entities are singletons; no edge propagation needed
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.lp_labels AS
                SELECT DISTINCT entity_key, entity_key AS label
                FROM idr_work.entities_delta
                WHERE run_id = '{self.run_id}'
            """)
            self._stabilize_resolved_ids()
            clusters = self.adapter.query_one(
                "SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels"
            )
            return 0, clusters or 0

        # Initialize labels for connected nodes only (skipping singletons during iterations)
        self.adapter.execute("""
            CREATE OR REPLACE TABLE idr_work.lp_labels AS
            SELECT DISTINCT src AS entity_key, src AS label
            FROM idr_work.lp_edges
        """)

        # Iterative label propagation on connected subgraph using pointer ping-pong
        # (avoids full CTAS table copy + DROP on every iteration in BigQuery)
        iterations = 0
        changes = 0
        curr_tbl = "idr_work.lp_labels"
        next_tbl = "idr_work.lp_labels_new"
        for i in range(max_iters):
            iterations = i + 1

            # Propagate minimum label
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE {next_tbl} AS
                WITH candidate_labels AS (
                    SELECT l.entity_key, l.label AS candidate_label
                    FROM {curr_tbl} l
                    UNION ALL
                    SELECT e.src AS entity_key, l2.label AS candidate_label
                    FROM idr_work.lp_edges e
                    JOIN {curr_tbl} l2 ON e.dst = l2.entity_key
                )
                SELECT entity_key, MIN(candidate_label) AS label
                FROM candidate_labels
                GROUP BY entity_key
            """)

            # Check for convergence
            changes = (
                self.adapter.query_one(f"""
                SELECT COUNT(*) FROM {curr_tbl} prev
                JOIN {next_tbl} curr ON prev.entity_key = curr.entity_key
                WHERE prev.label != curr.label
            """)
                or 0
            )

            curr_tbl, next_tbl = next_tbl, curr_tbl

            if self.ctx.progress_callback:
                try:
                    self.ctx.progress_callback(
                        {
                            "event": "stage_progress",
                            "run_id": self.run_id,
                            "stage": "label_propagation",
                            "iteration": iterations,
                            "max_iters": max_iters,
                            "changes": int(changes),
                        }
                    )
                except Exception:
                    pass

            if changes == 0:
                break

        if curr_tbl != "idr_work.lp_labels":
            self._swap_tables("idr_work.lp_labels", curr_tbl)
        else:
            self.adapter.execute(f"DROP TABLE IF EXISTS {next_tbl}")

        if changes > 0:
            self._require_convergence("idr_work.lp_edges", "idr_work.lp_labels")

        # Re-attach singletons (entities in current run with no incident edges)
        self.adapter.execute(f"""
            INSERT INTO idr_work.lp_labels (entity_key, label)
            SELECT ed.entity_key, ed.entity_key AS label
            FROM (
                SELECT DISTINCT entity_key
                FROM idr_work.entities_delta
                WHERE run_id = '{self.run_id}'
            ) ed
            WHERE NOT EXISTS (
                SELECT 1 FROM idr_work.lp_labels l WHERE l.entity_key = ed.entity_key
            )
        """)

        # Post-propagation multi-hop DO_NOT_LINK conflict resolution:
        # If a blocked pair (a, b) still shares a label via a multi-identifier transitive path,
        # sever edges incident to high_key = max(a, b) and re-converge so DO_NOT_LINK holds.
        iterations += self._resolve_transitive_do_not_link_conflicts(max_iters)

        self._require_convergence("idr_work.lp_edges", "idr_work.lp_labels")

        # Preserve existing cluster resolved_ids across runs (Largest cluster wins on merge)
        self._stabilize_resolved_ids()

        # Count unique clusters
        clusters = self.adapter.query_one("SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels")

        return iterations, clusters or 0

    def _require_convergence(self, edges, labels, left="src", right="dst", view="default"):
        """An iteration budget is not permission to publish a partial partition."""
        unresolved = int(
            self.adapter.query_one(f"""
            SELECT COUNT(*) FROM {edges} e
            LEFT JOIN {labels} a ON a.entity_key = e.{left}
            LEFT JOIN {labels} b ON b.entity_key = e.{right}
            WHERE a.label IS NULL OR b.label IS NULL OR a.label <> b.label
        """)
            or 0
        )
        if unresolved:
            raise GraphNotConverged(
                f"Graph did not converge for {view}: {unresolved} edges have unresolved endpoints. "
                "Increase max_iters and retry; incomplete graph results cannot be published."
            )

    def _resolve_transitive_do_not_link_conflicts(self, max_iters: int) -> int:
        """Sever multi-hop transitive bridges for any DO_NOT_LINK pair sharing a converged label (set-based SQL)."""
        try:
            if not self.adapter.table_exists("idr_meta.identity_override"):
                return 0
            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.dnl_conflict_keys AS
                SELECT DISTINCT
                    CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_a ELSE o.entity_key_b END AS entity_key
                FROM idr_meta.identity_override o
                JOIN idr_work.lp_labels la ON la.entity_key = o.entity_key_a
                JOIN idr_work.lp_labels lb ON lb.entity_key = o.entity_key_b
                WHERE o.is_active = TRUE
                  AND UPPER(o.override_type) = 'DO_NOT_LINK'
                  AND la.label = lb.label
            """)
            conflict_cnt = int(
                self.adapter.query_one("SELECT COUNT(*) FROM idr_work.dnl_conflict_keys") or 0
            )
            if conflict_cnt == 0:
                self.adapter.execute("DROP TABLE IF EXISTS idr_work.dnl_conflict_keys")
                return 0

            self.adapter.execute("""
                DELETE FROM idr_work.lp_edges
                WHERE src IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
                   OR dst IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
            """)
            if self.adapter.table_exists("idr_work.edges_new"):
                self.adapter.execute("""
                    DELETE FROM idr_work.edges_new
                    WHERE left_entity_key IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
                       OR right_entity_key IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
                """)
            self.adapter.execute("DROP TABLE IF EXISTS idr_work.dnl_conflict_keys")

            # Re-initialize and re-converge on remaining lp_edges
            edge_cnt = self.adapter.query_one("SELECT COUNT(*) FROM idr_work.lp_edges") or 0
            extra_iters = 0
            if edge_cnt > 0:
                self.adapter.execute("""
                    CREATE OR REPLACE TABLE idr_work.lp_labels AS
                    SELECT DISTINCT src AS entity_key, src AS label
                    FROM idr_work.lp_edges
                """)
                curr_tbl = "idr_work.lp_labels"
                next_tbl = "idr_work.lp_labels_new"
                for _ in range(max_iters):
                    extra_iters += 1
                    self.adapter.execute(f"""
                        CREATE OR REPLACE TABLE {next_tbl} AS
                        WITH candidate_labels AS (
                            SELECT l.entity_key, l.label AS candidate_label
                            FROM {curr_tbl} l
                            UNION ALL
                            SELECT e.src AS entity_key, l2.label AS candidate_label
                            FROM idr_work.lp_edges e
                            JOIN {curr_tbl} l2 ON e.dst = l2.entity_key
                        )
                        SELECT entity_key, MIN(candidate_label) AS label
                        FROM candidate_labels
                        GROUP BY entity_key
                    """)
                    changes = (
                        self.adapter.query_one(f"""
                        SELECT COUNT(*) FROM {curr_tbl} prev
                        JOIN {next_tbl} curr ON prev.entity_key = curr.entity_key
                        WHERE prev.label != curr.label
                    """)
                        or 0
                    )
                    curr_tbl, next_tbl = next_tbl, curr_tbl
                    if changes == 0:
                        break
                if curr_tbl != "idr_work.lp_labels":
                    self._swap_tables("idr_work.lp_labels", curr_tbl)
                else:
                    self.adapter.execute(f"DROP TABLE IF EXISTS {next_tbl}")
            else:
                str_type = self._dialect["string_type"]
                self.adapter.execute(f"""
                    CREATE OR REPLACE TABLE idr_work.lp_labels (entity_key {str_type}, label {str_type})
                """)

            self.adapter.execute(f"""
                INSERT INTO idr_work.lp_labels (entity_key, label)
                SELECT ed.entity_key, ed.entity_key AS label
                FROM (
                    SELECT DISTINCT entity_key
                    FROM idr_work.entities_delta
                    WHERE run_id = '{self.run_id}'
                ) ed
                WHERE NOT EXISTS (
                    SELECT 1 FROM idr_work.lp_labels l WHERE l.entity_key = ed.entity_key
                )
            """)
            return extra_iters
        except Exception as e:
            self.logger.warning(f"Failed to resolve transitive DO_NOT_LINK conflicts: {e}")
            return 0

    def _stabilize_resolved_ids(self) -> None:
        """
        Keep resolved_ids persistent across runs:
        - If new entities join an existing cluster, retain that cluster's existing resolved_id.
        - If multiple existing clusters merge into one component, the largest previous cluster's
          resolved_id wins (tie-broken by oldest timestamp, then lexicographical MIN(resolved_id)).
        - If an existing cluster splits, only one component may claim the previous resolved_id
          (preferring the component containing the anchor entity_key == prev_resolved_id).
        """
        try:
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

            md5_expr = self._dialect["md5"]("l.label")
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.lp_labels_stabilized AS
                WITH prev_cluster_stats AS (
                    SELECT
                        resolved_id AS prev_resolved_id,
                        COUNT(*) AS prev_size,
                        MIN(updated_at) AS prev_created_at
                    FROM idr_out.identity_resolved_membership_current
                    GROUP BY resolved_id
                ),
                overlap AS (
                    SELECT
                        l.label AS raw_label,
                        m.resolved_id AS prev_resolved_id,
                        pcs.prev_size,
                        pcs.prev_created_at,
                        COUNT(*) AS shared_entities,
                        MAX(CASE WHEN l.entity_key = m.resolved_id THEN 1 ELSE 0 END) AS has_anchor
                    FROM idr_work.lp_labels l
                    JOIN idr_out.identity_resolved_membership_current m
                      ON l.entity_key = m.entity_key
                    JOIN prev_cluster_stats pcs
                      ON m.resolved_id = pcs.prev_resolved_id
                    GROUP BY l.label, m.resolved_id, pcs.prev_size, pcs.prev_created_at
                ),
                claimed_prev AS (
                    SELECT
                        raw_label,
                        prev_resolved_id,
                        prev_size,
                        prev_created_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY prev_resolved_id
                            ORDER BY
                                CASE WHEN raw_label = prev_resolved_id THEN 1 ELSE 0 END DESC,
                                has_anchor DESC,
                                shared_entities DESC,
                                raw_label ASC
                        ) AS prev_claim_rn
                    FROM overlap
                ),
                winning_cluster AS (
                    SELECT
                        raw_label,
                        prev_resolved_id AS winning_resolved_id,
                        ROW_NUMBER() OVER (
                            PARTITION BY raw_label
                            ORDER BY
                                prev_size DESC,
                                prev_created_at ASC,
                                prev_resolved_id ASC
                        ) AS win_rn
                    FROM claimed_prev
                    WHERE prev_claim_rn = 1
                ),
                reserved_ids AS (
                    SELECT DISTINCT winning_resolved_id AS reserved_id
                    FROM winning_cluster
                    WHERE win_rn = 1
                    UNION DISTINCT
                    SELECT DISTINCT resolved_id AS reserved_id
                    FROM idr_out.identity_resolved_membership_current
                )
                SELECT
                    l.entity_key,
                    CASE
                        WHEN w.winning_resolved_id IS NOT NULL THEN w.winning_resolved_id
                        WHEN ri.reserved_id IS NOT NULL THEN CONCAT(l.label, ':split:', SUBSTR({md5_expr}, 1, 8))
                        ELSE l.label
                    END AS label,
                    CASE WHEN w.winning_resolved_id IS NULL THEN TRUE ELSE FALSE END AS is_fallback
                FROM idr_work.lp_labels l
                LEFT JOIN winning_cluster w
                  ON l.label = w.raw_label AND w.win_rn = 1
                LEFT JOIN reserved_ids ri
                  ON l.label = ri.reserved_id
            """)
            # Guard against the rare case where a fallback candidate (or its ':split:<hash>' suffix)
            # collides with a winning_resolved_id, another component's label, or an untouched historical ID.
            max_retries = 5
            attempt = 0
            while True:
                collisions = self.adapter.query("""
                    WITH label_components AS (
                        SELECT
                            s.label,
                            COUNT(DISTINCT orig.label) AS distinct_orig_labels,
                            MAX(CASE WHEN s.is_fallback = TRUE THEN 1 ELSE 0 END) AS has_fallback
                        FROM idr_work.lp_labels_stabilized s
                        JOIN idr_work.lp_labels orig ON s.entity_key = orig.entity_key
                        GROUP BY s.label
                    ),
                    prev_ids AS (
                        SELECT DISTINCT resolved_id
                        FROM idr_out.identity_resolved_membership_current
                    )
                    SELECT lc.label AS colliding_label
                    FROM label_components lc
                    LEFT JOIN prev_ids p ON lc.label = p.resolved_id
                    WHERE lc.has_fallback = 1
                      AND (lc.distinct_orig_labels > 1 OR p.resolved_id IS NOT NULL)
                """)
                if not collisions:
                    break
                if attempt >= max_retries:
                    colliding_list = ", ".join(str(c["colliding_label"]) for c in collisions)
                    raise RuntimeError(
                        f"Fallback cluster ID collision unresolved after {max_retries} retries: {colliding_list}"
                    )
                attempt += 1
                for crow in collisions:
                    clabel = crow["colliding_label"]
                    safe_clabel = clabel.replace("'", "''")
                    new_md5 = self._dialect["md5"](
                        f"CONCAT(orig.label, ':{self.run_id}:{attempt}')"
                    )
                    self.adapter.execute(f"""
                        CREATE OR REPLACE TABLE idr_work.lp_labels_stabilized_next AS
                        SELECT
                            s.entity_key,
                            CASE
                                WHEN s.is_fallback = TRUE AND s.label = '{safe_clabel}'
                                THEN CONCAT(orig.label, ':split:', SUBSTR({new_md5}, 1, 8))
                                ELSE s.label
                            END AS label,
                            s.is_fallback
                        FROM idr_work.lp_labels_stabilized s
                        JOIN idr_work.lp_labels orig ON s.entity_key = orig.entity_key
                    """)
                    self._swap_tables(
                        "idr_work.lp_labels_stabilized", "idr_work.lp_labels_stabilized_next"
                    )
            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.lp_labels_stabilized_final AS
                SELECT entity_key, label FROM idr_work.lp_labels_stabilized
            """)
            self.adapter.execute("DROP TABLE IF EXISTS idr_work.lp_labels_stabilized")
            self._swap_tables("idr_work.lp_labels", "idr_work.lp_labels_stabilized_final")
        except RuntimeError:
            raise
        except Exception as e:
            self.logger.error(f"Failed to stabilize resolved_ids: {e}")
            raise RuntimeError(f"Failed to stabilize resolved_ids: {e}") from e

    @staticmethod
    def _glob_to_sql_like(pattern: str) -> str:
        safe = str(pattern).strip().replace("'", "''")
        return safe.replace("*", "%").replace("?", "_")

    def resolve_lens(self, lens_def: Dict, max_iters: int) -> Dict[str, int]:
        """Filter superset edges by lens policy and run LP + bijective stabilization for one lens."""
        lens_id = self._validate_metadata_value(lens_def["lens_id"], "identifier", "lens_id")
        include_types = [
            self._validate_metadata_value(
                str(t).strip().upper(), "identifier", "lens.include_types"
            )
            for t in (lens_def.get("include_types") or [])
            if str(t).strip()
        ]
        exclude_types = [
            self._validate_metadata_value(
                str(t).strip().upper(), "identifier", "lens.exclude_types"
            )
            for t in (lens_def.get("exclude_types") or [])
            if str(t).strip()
        ]
        source_filter = [
            str(s).strip() for s in (lens_def.get("source_filter") or []) if str(s).strip()
        ]

        prefix_expr = (
            "SPLIT(entity_key, ':')[SAFE_OFFSET(0)]"
            if self.adapter.dialect == "bigquery"
            else "SPLIT_PART(entity_key, ':', 1)"
        )
        if source_filter:
            like_clauses = [
                f"{prefix_expr} LIKE '{self._glob_to_sql_like(pat)}'" for pat in source_filter
            ]
            src_pred = "(" + " OR ".join(like_clauses) + ")"
        else:
            src_pred = "1=1"

        del_filter = ""
        if self.run_mode == "INCR":
            del_tbl = "idr_work.deleted_entities" if self.adapter.table_exists("idr_work.deleted_entities") else ("idr_work.deleted_no_wm_entities" if self.adapter.table_exists("idr_work.deleted_no_wm_entities") else "")
            if del_tbl:
                del_filter = f"AND entity_key NOT IN (SELECT entity_key FROM {del_tbl})"
        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.entities_lens AS
            SELECT DISTINCT entity_key
            FROM idr_work.entities_delta
            WHERE run_id = '{self.run_id}' AND {src_pred} {del_filter}
        """)

        type_preds = ["1=1"]
        if include_types:
            in_list = ", ".join(f"'{t}'" for t in include_types)
            type_preds.append(
                f"(UPPER(e.identifier_type) IN ({in_list}) OR UPPER(e.identifier_type) = 'MANUAL_OVERRIDE')"
            )
        if exclude_types:
            ex_list = ", ".join(f"'{t}'" for t in exclude_types)
            type_preds.append(f"UPPER(e.identifier_type) NOT IN ({ex_list})")
        raw_min_score = lens_def.get("min_edge_score")
        if raw_min_score is not None and raw_min_score != "":
            safe_ms = self._validate_metadata_value(
                raw_min_score, "float", "lens.min_edge_score"
            )
            type_preds.append(
                f"(COALESCE(e.edge_score, 1.0) >= {safe_ms} OR UPPER(e.identifier_type) = 'MANUAL_OVERRIDE')"
            )
        edge_type_pred = " AND ".join(type_preds)

        existing_edges_sql = ""
        if self.run_mode == "INCR" and self.adapter.table_exists("idr_out.identity_edges_current"):
            try:
                edge_cnt = (
                    self.adapter.query_one("SELECT COUNT(*) FROM idr_out.identity_edges_current")
                    or 0
                )
                if edge_cnt > 0:
                    reex_filter = ""
                    if self.adapter.table_exists("idr_work.reextracted_entities"):
                        reex_filter = (
                            "AND NOT EXISTS (SELECT 1 FROM idr_work.reextracted_entities r "
                            "WHERE r.entity_key = e.left_entity_key OR r.entity_key = e.right_entity_key)"
                        )
                    excl_filter = ""
                    if self.adapter.table_exists("idr_meta.identifier_exclusion"):
                        excl_e = self._exclusion_match_predicate(
                            "e.identifier_type",
                            "e.identifier_value_norm",
                            dialect=self.adapter.dialect,
                        )
                        excl_filter = f"AND NOT {excl_e}"
                    existing_edges_sql = f"""
                        UNION ALL
                        SELECT e.left_entity_key AS src, e.right_entity_key AS dst
                        FROM idr_out.identity_edges_current e
                        JOIN idr_work.entities_lens el1 ON e.left_entity_key = el1.entity_key
                        JOIN idr_work.entities_lens el2 ON e.right_entity_key = el2.entity_key
                        WHERE {edge_type_pred} {reex_filter} {excl_filter}
                        UNION ALL
                        SELECT e.right_entity_key AS src, e.left_entity_key AS dst
                        FROM idr_out.identity_edges_current e
                        JOIN idr_work.entities_lens el1 ON e.left_entity_key = el1.entity_key
                        JOIN idr_work.entities_lens el2 ON e.right_entity_key = el2.entity_key
                        WHERE {edge_type_pred} {reex_filter} {excl_filter}
                    """
            except Exception:
                pass

        self.adapter.execute(f"""
            CREATE OR REPLACE TABLE idr_work.lp_edges_lens AS
            SELECT e.left_entity_key AS src, e.right_entity_key AS dst
            FROM idr_work.edges_new e
            JOIN idr_work.entities_lens el1 ON e.left_entity_key = el1.entity_key
            JOIN idr_work.entities_lens el2 ON e.right_entity_key = el2.entity_key
            WHERE {edge_type_pred}
            UNION ALL
            SELECT e.right_entity_key AS src, e.left_entity_key AS dst
            FROM idr_work.edges_new e
            JOIN idr_work.entities_lens el1 ON e.left_entity_key = el1.entity_key
            JOIN idr_work.entities_lens el2 ON e.right_entity_key = el2.entity_key
            WHERE {edge_type_pred}
            {existing_edges_sql}
        """)

        if self.adapter.table_exists("idr_meta.identity_override"):
            try:
                ov_cnt = (
                    self.adapter.query_one(
                        "SELECT COUNT(*) FROM idr_meta.identity_override WHERE is_active = TRUE"
                    )
                    or 0
                )
                if ov_cnt > 0:
                    self.adapter.execute("""
                        DELETE FROM idr_work.lp_edges_lens
                        WHERE src IN (
                            SELECT entity_key_a FROM idr_meta.identity_override
                            WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                        )
                        OR dst IN (
                            SELECT entity_key_a FROM idr_meta.identity_override
                            WHERE is_active = TRUE AND UPPER(override_type) = 'ISOLATE'
                        )
                    """)
                    self.adapter.execute("""
                        CREATE OR REPLACE TABLE idr_work.lp_edges_lens_filtered AS
                        SELECT e.*
                        FROM idr_work.lp_edges_lens e
                        WHERE NOT EXISTS (
                            SELECT 1 FROM idr_meta.identity_override o
                            WHERE o.is_active = TRUE AND UPPER(o.override_type) = 'DO_NOT_LINK'
                              AND (
                                  (e.src = o.entity_key_a AND e.dst = o.entity_key_b)
                                  OR (e.src = o.entity_key_b AND e.dst = o.entity_key_a)
                              )
                        )
                    """)
                    self._swap_tables("idr_work.lp_edges_lens", "idr_work.lp_edges_lens_filtered")
            except Exception:
                pass

        raw_mgs = lens_def.get("max_group_size")
        if raw_mgs is not None and int(raw_mgs) > 0:
            mgs = int(raw_mgs)
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.lp_edges_lens_capped AS
                WITH hub_nodes AS (
                    SELECT src AS node_key
                    FROM idr_work.lp_edges_lens
                    GROUP BY src
                    HAVING COUNT(*) >= {mgs}
                )
                SELECT e.*
                FROM idr_work.lp_edges_lens e
                WHERE NOT EXISTS (SELECT 1 FROM hub_nodes h WHERE h.node_key = e.src)
                  AND NOT EXISTS (SELECT 1 FROM hub_nodes h WHERE h.node_key = e.dst)
            """)
            self._swap_tables("idr_work.lp_edges_lens", "idr_work.lp_edges_lens_capped")

        edge_cnt = self.adapter.query_one("SELECT COUNT(*) FROM idr_work.lp_edges_lens") or 0
        iterations = 0
        if edge_cnt == 0:
            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.lp_labels_lens AS
                SELECT DISTINCT entity_key, entity_key AS label
                FROM idr_work.entities_lens
            """)
        else:
            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.lp_labels_lens AS
                SELECT DISTINCT src AS entity_key, src AS label
                FROM idr_work.lp_edges_lens
            """)
            curr_tbl = "idr_work.lp_labels_lens"
            next_tbl = "idr_work.lp_labels_lens_new"
            for i in range(max_iters):
                iterations = i + 1
                self.adapter.execute(f"""
                    CREATE OR REPLACE TABLE {next_tbl} AS
                    WITH candidate_labels AS (
                        SELECT l.entity_key, l.label AS candidate_label
                        FROM {curr_tbl} l
                        UNION ALL
                        SELECT e.src AS entity_key, l2.label AS candidate_label
                        FROM idr_work.lp_edges_lens e
                        JOIN {curr_tbl} l2 ON e.dst = l2.entity_key
                    )
                    SELECT entity_key, MIN(candidate_label) AS label
                    FROM candidate_labels
                    GROUP BY entity_key
                """)
                changes = (
                    self.adapter.query_one(f"""
                    SELECT COUNT(*) FROM {curr_tbl} prev
                    JOIN {next_tbl} curr ON prev.entity_key = curr.entity_key
                    WHERE prev.label != curr.label
                """)
                    or 0
                )
                curr_tbl, next_tbl = next_tbl, curr_tbl
                if changes == 0:
                    break
            if curr_tbl != "idr_work.lp_labels_lens":
                self._swap_tables("idr_work.lp_labels_lens", curr_tbl)
            else:
                self.adapter.execute(f"DROP TABLE IF EXISTS {next_tbl}")

            self.adapter.execute("""
                INSERT INTO idr_work.lp_labels_lens (entity_key, label)
                SELECT el.entity_key, el.entity_key AS label
                FROM idr_work.entities_lens el
                WHERE NOT EXISTS (
                    SELECT 1 FROM idr_work.lp_labels_lens l WHERE l.entity_key = el.entity_key
                )
            """)

        iterations += self._resolve_lens_do_not_link_conflicts(max_iters)
        self._require_convergence(
            "idr_work.lp_edges_lens", "idr_work.lp_labels_lens", view=f"lens {lens_id}"
        )
        self._stabilize_lens_resolved_ids(lens_id)
        clusters = int(
            self.adapter.query_one("SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels_lens") or 0
        )
        return {"lens_id": lens_id, "iterations": iterations, "clusters": clusters}

    def _resolve_lens_do_not_link_conflicts(self, max_iters: int) -> int:
        """Sever remaining DO_NOT_LINK bridges (star-hub or multi-hop) in idr_work.lp_edges_lens (set-based SQL)."""
        try:
            if not self.adapter.table_exists("idr_meta.identity_override"):
                return 0
            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.dnl_conflict_keys AS
                SELECT DISTINCT
                    CASE WHEN o.entity_key_a > o.entity_key_b THEN o.entity_key_a ELSE o.entity_key_b END AS entity_key
                FROM idr_meta.identity_override o
                JOIN idr_work.lp_labels_lens la ON la.entity_key = o.entity_key_a
                JOIN idr_work.lp_labels_lens lb ON lb.entity_key = o.entity_key_b
                WHERE o.is_active = TRUE
                  AND UPPER(o.override_type) = 'DO_NOT_LINK'
                  AND la.label = lb.label
            """)
            conflict_cnt = int(
                self.adapter.query_one("SELECT COUNT(*) FROM idr_work.dnl_conflict_keys") or 0
            )
            if conflict_cnt == 0:
                self.adapter.execute("DROP TABLE IF EXISTS idr_work.dnl_conflict_keys")
                return 0

            self.adapter.execute("""
                DELETE FROM idr_work.lp_edges_lens
                WHERE src IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
                   OR dst IN (SELECT entity_key FROM idr_work.dnl_conflict_keys)
            """)
            self.adapter.execute("DROP TABLE IF EXISTS idr_work.dnl_conflict_keys")

            edge_cnt = self.adapter.query_one("SELECT COUNT(*) FROM idr_work.lp_edges_lens") or 0
            extra_iters = 0
            if edge_cnt > 0:
                self.adapter.execute("""
                    CREATE OR REPLACE TABLE idr_work.lp_labels_lens AS
                    SELECT DISTINCT src AS entity_key, src AS label
                    FROM idr_work.lp_edges_lens
                """)
                curr_tbl = "idr_work.lp_labels_lens"
                next_tbl = "idr_work.lp_labels_lens_new"
                for _ in range(max_iters):
                    extra_iters += 1
                    self.adapter.execute(f"""
                        CREATE OR REPLACE TABLE {next_tbl} AS
                        WITH candidate_labels AS (
                            SELECT l.entity_key, l.label AS candidate_label
                            FROM {curr_tbl} l
                            UNION ALL
                            SELECT e.src AS entity_key, l2.label AS candidate_label
                            FROM idr_work.lp_edges_lens e
                            JOIN {curr_tbl} l2 ON e.dst = l2.entity_key
                        )
                        SELECT entity_key, MIN(candidate_label) AS label
                        FROM candidate_labels
                        GROUP BY entity_key
                    """)
                    changes = (
                        self.adapter.query_one(f"""
                        SELECT COUNT(*) FROM {curr_tbl} prev
                        JOIN {next_tbl} curr ON prev.entity_key = curr.entity_key
                        WHERE prev.label != curr.label
                    """)
                        or 0
                    )
                    curr_tbl, next_tbl = next_tbl, curr_tbl
                    if changes == 0:
                        break
                if curr_tbl != "idr_work.lp_labels_lens":
                    self._swap_tables("idr_work.lp_labels_lens", curr_tbl)
                else:
                    self.adapter.execute(f"DROP TABLE IF EXISTS {next_tbl}")
            else:
                str_type = self._dialect["string_type"]
                self.adapter.execute(f"""
                    CREATE OR REPLACE TABLE idr_work.lp_labels_lens (entity_key {str_type}, label {str_type})
                """)

            self.adapter.execute("""
                INSERT INTO idr_work.lp_labels_lens (entity_key, label)
                SELECT el.entity_key, el.entity_key AS label
                FROM idr_work.entities_lens el
                WHERE NOT EXISTS (
                    SELECT 1 FROM idr_work.lp_labels_lens l WHERE l.entity_key = el.entity_key
                )
            """)
            return extra_iters
        except Exception as e:
            self.logger.warning(f"Failed to resolve lens DO_NOT_LINK conflicts: {e}")
            return 0

    def _stabilize_lens_resolved_ids(self, lens_id: str) -> None:
        """Stabilize resolved_id values for a specific lens against its own historical membership."""
        try:
            if not self.adapter.table_exists("idr_out.identity_lens_membership_current"):
                return
            prev_cnt = (
                self.adapter.query_one(
                    f"SELECT COUNT(*) FROM idr_out.identity_lens_membership_current WHERE lens_id = '{lens_id}'"
                )
                or 0
            )
            if prev_cnt == 0:
                return

            md5_expr = self._dialect["md5"]("l.label")
            self.adapter.execute(f"""
                CREATE OR REPLACE TABLE idr_work.lp_labels_lens_stabilized AS
                WITH prev_lens_mem AS (
                    SELECT entity_key, resolved_id, updated_at
                    FROM idr_out.identity_lens_membership_current
                    WHERE lens_id = '{lens_id}'
                ),
                prev_cluster_stats AS (
                    SELECT resolved_id AS prev_resolved_id, COUNT(*) AS prev_size, MIN(updated_at) AS prev_created_at
                    FROM prev_lens_mem
                    GROUP BY resolved_id
                ),
                overlap AS (
                    SELECT
                        l.label AS raw_label,
                        m.resolved_id AS prev_resolved_id,
                        pcs.prev_size,
                        pcs.prev_created_at,
                        COUNT(*) AS shared_entities,
                        MAX(CASE WHEN l.entity_key = m.resolved_id THEN 1 ELSE 0 END) AS has_anchor
                    FROM idr_work.lp_labels_lens l
                    JOIN prev_lens_mem m ON l.entity_key = m.entity_key
                    JOIN prev_cluster_stats pcs ON m.resolved_id = pcs.prev_resolved_id
                    GROUP BY l.label, m.resolved_id, pcs.prev_size, pcs.prev_created_at
                ),
                claimed_prev AS (
                    SELECT
                        raw_label, prev_resolved_id, prev_size, prev_created_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY prev_resolved_id
                            ORDER BY
                                CASE WHEN raw_label = prev_resolved_id THEN 1 ELSE 0 END DESC,
                                has_anchor DESC,
                                shared_entities DESC,
                                raw_label ASC
                        ) AS prev_claim_rn
                    FROM overlap
                ),
                winning_cluster AS (
                    SELECT
                        raw_label, prev_resolved_id AS winning_resolved_id,
                        ROW_NUMBER() OVER (
                            PARTITION BY raw_label
                            ORDER BY prev_size DESC, prev_created_at ASC, prev_resolved_id ASC
                        ) AS win_rn
                    FROM claimed_prev
                    WHERE prev_claim_rn = 1
                ),
                reserved_ids AS (
                    SELECT DISTINCT winning_resolved_id AS reserved_id
                    FROM winning_cluster
                    WHERE win_rn = 1
                    UNION DISTINCT
                    SELECT DISTINCT resolved_id AS reserved_id
                    FROM prev_lens_mem
                )
                SELECT
                    l.entity_key,
                    CASE
                        WHEN w.winning_resolved_id IS NOT NULL THEN w.winning_resolved_id
                        WHEN ri.reserved_id IS NOT NULL THEN CONCAT(l.label, ':split:', SUBSTR({md5_expr}, 1, 8))
                        ELSE l.label
                    END AS label,
                    CASE WHEN w.winning_resolved_id IS NULL THEN TRUE ELSE FALSE END AS is_fallback
                FROM idr_work.lp_labels_lens l
                LEFT JOIN winning_cluster w ON l.label = w.raw_label AND w.win_rn = 1
                LEFT JOIN reserved_ids ri ON l.label = ri.reserved_id
            """)

            max_retries = 5
            attempt = 0
            while True:
                collisions = self.adapter.query(f"""
                    WITH label_components AS (
                        SELECT
                            s.label,
                            COUNT(DISTINCT orig.label) AS distinct_orig_labels,
                            MAX(CASE WHEN s.is_fallback = TRUE THEN 1 ELSE 0 END) AS has_fallback
                        FROM idr_work.lp_labels_lens_stabilized s
                        JOIN idr_work.lp_labels_lens orig ON s.entity_key = orig.entity_key
                        GROUP BY s.label
                    ),
                    prev_ids AS (
                        SELECT DISTINCT resolved_id
                        FROM idr_out.identity_lens_membership_current
                        WHERE lens_id = '{lens_id}'
                    )
                    SELECT lc.label AS colliding_label
                    FROM label_components lc
                    LEFT JOIN prev_ids p ON lc.label = p.resolved_id
                    WHERE lc.has_fallback = 1
                      AND (lc.distinct_orig_labels > 1 OR p.resolved_id IS NOT NULL)
                """)
                if not collisions:
                    break
                if attempt >= max_retries:
                    colliding_list = ", ".join(str(c["colliding_label"]) for c in collisions)
                    raise RuntimeError(
                        f"Lens '{lens_id}' fallback cluster ID collision unresolved after {max_retries} retries: {colliding_list}"
                    )
                attempt += 1
                for crow in collisions:
                    clabel = crow["colliding_label"]
                    safe_clabel = clabel.replace("'", "''")
                    new_md5 = self._dialect["md5"](
                        f"CONCAT(orig.label, ':{self.run_id}:{lens_id}:{attempt}')"
                    )
                    self.adapter.execute(f"""
                        CREATE OR REPLACE TABLE idr_work.lp_labels_lens_stabilized_next AS
                        SELECT
                            s.entity_key,
                            CASE
                                WHEN s.is_fallback = TRUE AND s.label = '{safe_clabel}'
                                THEN CONCAT(orig.label, ':split:', SUBSTR({new_md5}, 1, 8))
                                ELSE s.label
                            END AS label,
                            s.is_fallback
                        FROM idr_work.lp_labels_lens_stabilized s
                        JOIN idr_work.lp_labels_lens orig ON s.entity_key = orig.entity_key
                    """)
                    self._swap_tables(
                        "idr_work.lp_labels_lens_stabilized",
                        "idr_work.lp_labels_lens_stabilized_next",
                    )

            self.adapter.execute("""
                CREATE OR REPLACE TABLE idr_work.lp_labels_lens_stabilized_final AS
                SELECT entity_key, label FROM idr_work.lp_labels_lens_stabilized
            """)
            self.adapter.execute("DROP TABLE IF EXISTS idr_work.lp_labels_lens_stabilized")
            self._swap_tables("idr_work.lp_labels_lens", "idr_work.lp_labels_lens_stabilized_final")
        except RuntimeError:
            raise
        except Exception as e:
            self.logger.error(f"Failed to stabilize lens '{lens_id}' resolved_ids: {e}")
            raise RuntimeError(f"Failed to stabilize lens '{lens_id}' resolved_ids: {e}") from e
