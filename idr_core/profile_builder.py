"""
Profile Builder for IDR.

Generates the Golden Record (Unified Profile) by applying survivorship rules
to the resolved identity clusters.
"""

from typing import Optional

from .adapters.base import IDRAdapter, get_dialect_config
from .config import validate_fqn, validate_identifier, validate_sql_expr
from .profile_provenance import (
    materialize_profile_provenance,
    materialize_profile_quality,
    reconcile_attribute_types,
)
from .source_relation import source_relation_sql
from .survivorship import build_survivorship_expr, selection_order


class ProfileBuilder:
    """
    Builds the unified profile table from resolved identities and source data.
    """

    def __init__(self, adapter: IDRAdapter):
        self.adapter = adapter
        self.dialect_name = adapter.dialect
        self.dialect = get_dialect_config(self.dialect_name)

    def build_profiles(
        self,
        run_id: str,
        run_mode: str = "FULL",
        target_table: str = "idr_out.golden_profiles",
        membership_table: str = "idr_out.identity_resolved_membership_current",
        clusters_table: str = "idr_out.identity_clusters_current",
        lens_id: Optional[str] = None,
        emit_provenance: bool = False,
        emit_quality: bool = False,
    ) -> None:
        """
        Execute the profile building process.

        Args:
            run_id: Current run ID to tag outputs
            run_mode: Execution mode ('FULL' or 'INCR')
        """
        target_table = validate_fqn(target_table, "target_table")
        membership_table = validate_fqn(membership_table, "membership_table")
        clusters_table = validate_fqn(clusters_table, "clusters_table")
        safe_lens = validate_identifier(lens_id, "lens_id") if lens_id else None
        is_default_target = target_table == "idr_out.golden_profiles" and not safe_lens

        # 1. Fetch metadata
        survivorship_rules = self.adapter.query(
            "SELECT * FROM idr_meta.survivorship_rule WHERE is_active = TRUE ORDER BY attribute_name"
        )
        attr_mappings = self.adapter.query("SELECT * FROM idr_meta.entity_attribute_mapping")
        source_tables = self.adapter.query(
            "SELECT * FROM idr_meta.source_table WHERE is_active = TRUE"
        )

        if not survivorship_rules:
            print("No survivorship rules defined. Skipping profile generation.")
            return

        attr_names = [
            validate_identifier(str(rule["attribute_name"]), "attribute_name")
            for rule in survivorship_rules
        ]
        all_cols = ["resolved_id", "run_id", "updated_at"] + attr_names
        update_cols = ["run_id", "updated_at"] + attr_names

        is_incremental = (
            run_mode == "INCR"
            and is_default_target
            and self.adapter.table_exists(target_table)
            and self.adapter.table_exists("idr_work.impacted_resolved_ids")
        )
        if is_incremental:
            expected_lower = {c.lower() for c in all_cols}
            try:
                existing_cols = {
                    str(c["name"]).lower()
                    for c in (self.adapter.get_table_columns(target_table) or [])
                    if isinstance(c, dict) and c.get("name")
                }
                if existing_cols and existing_cols != expected_lower:
                    is_incremental = False
            except Exception:
                pass

        # 2. Build the Attribute Staging CTE
        # In INCR mode, strictly filter staging to impacted cluster members
        staging_cte = self._build_staging_cte(
            survivorship_rules,
            attr_mappings,
            source_tables,
            is_incremental=is_incremental,
            membership_table=membership_table,
            lens_id=safe_lens,
        )

        if not staging_cte:
            return

        # 3. Build the Pivoted Selection Logic
        # Map both table_fqn and table_id -> validated table_id so source_priority_list
        # can reference either source ID ('crm') or table FQN ('raw.crm').
        source_id_lookup = {}
        for src in source_tables:
            tid = str(src["table_id"])
            fqn = str(src["table_fqn"])
            source_id_lookup[tid] = tid
            source_id_lookup[fqn] = tid
            source_id_lookup[fqn.replace(".", "_")] = tid

        # For each attribute, generate the specific aggregation SQL based on strategy
        attr_types = getattr(self, "_last_attr_types", None) or {}
        selection_columns = []
        for rule in survivorship_rules:
            col_sql = self._build_column_selection(
                {
                    **rule,
                    "_prepared_frequency": rule["strategy"] == "FREQUENCY",
                    "_cast_type": attr_types.get(rule["attribute_name"]),
                },
                source_id_lookup=source_id_lookup,
            )
            selection_columns.append(col_sql)

        staging_cte = self._rank_frequency(staging_cte, survivorship_rules)
        staging_cte = self._rank_row_groups(staging_cte, survivorship_rules, source_id_lookup)

        stage_to_work = is_default_target and bool(emit_provenance or emit_quality)
        if stage_to_work:
            self.adapter.execute(
                f"CREATE OR REPLACE TABLE idr_work.golden_profile_staging AS {staging_cte}"
            )
            staging_source_sql = "SELECT * FROM idr_work.golden_profile_staging"
        else:
            staging_source_sql = staging_cte

        # 4. Execute final generation: Upsert in INCR mode, CTAS in FULL mode
        # Always drive from clusters_table (LEFT JOIN aggregated staging)
        # so golden_profiles maintains strict 1:1 cardinality without scanning unmapped tables.
        select_clause = ",\n    ".join(selection_columns)
        attr_select_clause = ",\n    ".join([f"a.{col}" for col in attr_names])
        clusters_where = f"\n                WHERE c.lens_id = '{safe_lens}'" if safe_lens else ""

        try:
            if is_incremental:
                print("Incrementally updating Golden Profiles for impacted clusters...")
                # Step A: Materialize delta profiles for impacted clusters only (1:1 with live impacted clusters)
                self.adapter.execute(f"""
                    CREATE OR REPLACE TABLE idr_work.golden_profiles_delta AS
                    WITH staging AS (
                        {staging_source_sql}
                    ),
                    aggregated AS (
                        SELECT
                            resolved_id,
                            {select_clause}
                        FROM staging
                        GROUP BY resolved_id
                    )
                    SELECT
                        c.resolved_id,
                        '{run_id}' as run_id,
                        {self.dialect["current_timestamp"]} as updated_at,
                        {attr_select_clause}
                    FROM {clusters_table} c
                    INNER JOIN (SELECT DISTINCT resolved_id FROM idr_work.impacted_resolved_ids) imp
                        ON c.resolved_id = imp.resolved_id
                    LEFT JOIN aggregated a
                        ON c.resolved_id = a.resolved_id
                """)

                # Step B: Upsert delta profiles into production table
                if self.dialect_name in ("duckdb", "postgres"):
                    try:
                        self.adapter.execute(
                            "CREATE UNIQUE INDEX IF NOT EXISTS idx_golden_profiles_pk ON idr_out.golden_profiles (resolved_id)"
                        )
                    except Exception:
                        pass
                    keys_sql = "resolved_id"
                    inserts_sql = ", ".join(all_cols)
                    updates_sql = ", ".join([f"{col} = EXCLUDED.{col}" for col in update_cols])
                    upsert_sql = f"""
                        INSERT INTO {target_table} ({inserts_sql})
                        SELECT {inserts_sql} FROM idr_work.golden_profiles_delta
                        ON CONFLICT ({keys_sql}) DO UPDATE SET
                        {updates_sql}
                    """
                    self.adapter.execute(upsert_sql)
                else:
                    join_cond = "T.resolved_id = S.resolved_id"
                    updates_sql = ", ".join([f"T.{col} = S.{col}" for col in update_cols])
                    inserts_sql = ", ".join(all_cols)
                    values_sql = ", ".join([f"S.{col}" for col in all_cols])
                    merge_sql = f"""
                        MERGE INTO {target_table} T
                        USING idr_work.golden_profiles_delta S
                        ON {join_cond}
                        WHEN MATCHED THEN
                            UPDATE SET {updates_sql}
                        WHEN NOT MATCHED THEN
                            INSERT ({inserts_sql})
                            VALUES ({values_sql})
                    """
                    self.adapter.execute(merge_sql)

                # Step C: Cleanup phantom clusters that dissolved / merged away
                self.adapter.execute(f"""
                    DELETE FROM {target_table}
                    WHERE NOT EXISTS (
                        SELECT 1 FROM {membership_table} m
                        WHERE m.resolved_id = {target_table}.resolved_id
                    )
                """)
                print("✅ Golden Profiles incrementally updated.")
            else:
                # Databricks Delta Lake requires timestampNtz feature enabled when projecting Parquet timestamps without timezone
                tblproperties_clause = ""
                if self.dialect_name == "databricks":
                    tblproperties_clause = (
                        "\n            TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')"
                    )
                elif self.dialect_name == "bigquery":
                    tblproperties_clause = " CLUSTER BY resolved_id"

                final_sql = f"""
                    CREATE OR REPLACE TABLE {target_table}{tblproperties_clause} AS
                    WITH staging AS (
                        {staging_source_sql}
                    ),
                    aggregated AS (
                        SELECT
                            resolved_id,
                            {select_clause}
                        FROM staging
                        GROUP BY resolved_id
                    )
                    SELECT
                        c.resolved_id,
                        '{run_id}' as run_id,
                        {self.dialect["current_timestamp"]} as updated_at,
                        {attr_select_clause}
                    FROM {clusters_table} c
                    LEFT JOIN aggregated a
                        ON c.resolved_id = a.resolved_id{clusters_where}
                """

                print("Generating Golden Profiles...")
                self.adapter.execute(final_sql)
                if is_default_target and self.dialect_name in ("duckdb", "postgres"):
                    try:
                        self.adapter.execute(
                            "CREATE UNIQUE INDEX IF NOT EXISTS idx_golden_profiles_pk ON idr_out.golden_profiles (resolved_id)"
                        )
                    except Exception:
                        pass
                print("✅ Golden Profiles generated.")

            if stage_to_work:
                if emit_provenance:
                    materialize_profile_provenance(
                        self.adapter,
                        run_id=run_id,
                        rules=survivorship_rules,
                        source_id_lookup=source_id_lookup,
                        is_incremental=is_incremental,
                    )
                if emit_quality:
                    materialize_profile_quality(
                        self.adapter,
                        run_id=run_id,
                        rules=survivorship_rules,
                        is_incremental=is_incremental,
                    )
        finally:
            if stage_to_work:
                try:
                    self.adapter.execute("DROP TABLE IF EXISTS idr_work.golden_profile_staging")
                except Exception:
                    pass

    def _build_staging_cte(
        self,
        rules,
        mappings,
        sources,
        is_incremental: bool = False,
        membership_table="idr_out.identity_resolved_membership_current",
        lens_id: Optional[str] = None,
    ) -> str:
        """
        Generates a wide UNION ALL CTE to fetch attribute values with type reconciliation.
        """
        membership_table = validate_fqn(membership_table, "membership_table")
        unions = []

        # Organize mappings by table: {table_id: {attr_name: expr}}
        table_vars = {}
        for m in mappings:
            t = m["table_id"]
            if t not in table_vars:
                table_vars[t] = {}
            table_vars[t][m["attribute_name"]] = m["attribute_expr"]

        rule_map = {r["attribute_name"]: r for r in rules}
        if not sources or not rule_map:
            return ""

        cast_map, null_type_map = reconcile_attribute_types(
            sources, table_vars, rule_map, self.dialect_name, self.adapter.get_table_columns
        )
        self._last_attr_types = dict(null_type_map)

        for src in sources:
            tid = validate_identifier(str(src["table_id"]), "source_table.table_id")
            # Skip sources that have zero attributes mapped for golden profile survivorship.
            # This avoids full-scanning large event/clickstream tables just to emit NULLs.
            if tid not in table_vars or not any(attr in table_vars[tid] for attr in rule_map):
                continue

            fqn = validate_fqn(str(src["table_fqn"]), "source_table.table_fqn")
            key_expr = validate_sql_expr(
                str(src["entity_key_expr"]), "source_table.entity_key_expr"
            )
            raw_wm = src.get("watermark_column")
            if raw_wm and str(raw_wm).strip().lower() not in ("", "none", "null"):
                wm_col = validate_identifier(str(raw_wm).strip(), "source_table.watermark_column")
            else:
                wm_col = None

            mapped_cols = []
            ts_type = self.dialect.get("timestamp_type", "TIMESTAMP")
            source_columns = None
            # For every requested golden attribute, see if this source maps it
            for attr, rule in rule_map.items():
                safe_attr = validate_identifier(str(attr), "attribute_name")
                if tid in table_vars and attr in table_vars[tid]:
                    safe_expr = validate_sql_expr(
                        str(table_vars[tid][attr]), f"attribute_expr[{attr}]"
                    )
                    cast_type = cast_map.get(attr)
                    proj_expr = f"CAST(({safe_expr}) AS {cast_type})" if cast_type else safe_expr
                    mapped_cols.append(f"{proj_expr} AS {safe_attr}")
                else:
                    null_type = null_type_map.get(attr)
                    mapped_cols.append(
                        f"CAST(NULL AS {null_type}) AS {safe_attr}" if null_type else f"NULL AS {safe_attr}"
                    )
                if rule.get("recency_field"):
                    field = validate_identifier(rule["recency_field"], "recency_field")
                    if source_columns is None:
                        source_columns = {
                            c["name"].lower() for c in self.adapter.get_table_columns(fqn)
                        }
                    mapped_lower = {
                        str(k).lower(): str(v).strip()
                        for k, v in table_vars.get(tid, {}).items()
                    }
                    if field.lower() in source_columns:
                        expression = f"CAST(src.{field} AS {ts_type})"
                    elif field.lower() in mapped_lower:
                        raw_rec = mapped_lower[field.lower()]
                        if raw_rec.lower() in source_columns:
                            safe_rec_col = validate_identifier(raw_rec, f"recency_field[{field}]")
                            expression = f"CAST(src.{safe_rec_col} AS {ts_type})"
                        else:
                            safe_rec_expr = validate_sql_expr(raw_rec, f"recency_field[{field}]")
                            expression = f"CAST(({safe_rec_expr}) AS {ts_type})"
                    elif field.lower() == "record_updated_at":
                        # Legacy exported configs name the engine timestamp alias.
                        expression = (
                            f"CAST(src.{wm_col} AS {ts_type})"
                            if wm_col
                            else f"CAST(NULL AS {ts_type})"
                        )
                    elif attr in table_vars.get(tid, {}):
                        raise ValueError(f"Recency field {field} is missing from source {tid}")
                    else:
                        expression = f"CAST(NULL AS {ts_type})"
                    mapped_cols.append(f"{expression} AS _idr_recency_{safe_attr}")

            cols_sql = ",\n                ".join(mapped_cols)
            ts_type = self.dialect.get("timestamp_type", "TIMESTAMP")
            recency_expr = (
                f"CAST(src.{wm_col} AS {ts_type})" if wm_col else f"CAST(NULL AS {ts_type})"
            )
            raw_del = src.get("delete_expr")
            del_pred = ""
            if raw_del is not None and str(raw_del).strip().lower() not in ("", "none", "null"):
                del_sql = validate_sql_expr(str(raw_del).strip(), "source_table.delete_expr")
                del_pred = f" AND NOT COALESCE(({del_sql}), FALSE)"
            where_clause = (
                f"\n                WHERE m.resolved_id IN (SELECT resolved_id FROM idr_work.impacted_resolved_ids){del_pred}"
                if is_incremental
                else (f"\n                WHERE 1=1{del_pred}" if del_pred else "")
            )

            relation = source_relation_sql(
                fqn,
                key_expr,
                bool(src.get("deduplicate")),
                src.get("dedup_order_by") or "",
                wm_col or "",
            )
            unions.append(f"""
                SELECT
                    m.resolved_id,
                    '{tid}' AS source_id,
                    CAST(({key_expr}) AS {self.dialect["string_type"]}) AS source_record_key,
                    {recency_expr} AS recency_ts,
                    {cols_sql}
                FROM {relation} src
                JOIN {membership_table} m
                  ON m.entity_key = CONCAT('{tid}:', CAST(({key_expr}) AS {self.dialect["string_type"]}))
                 AND m.entity_key LIKE '{tid}:%'{f" AND m.lens_id = '{lens_id}'" if lens_id else ""}
                {where_clause}
            """)

        if not unions:
            ts_type = self.dialect.get("timestamp_type", "TIMESTAMP")
            str_type = self.dialect["string_type"]
            null_cols = ",\n                ".join(
                f"CAST(NULL AS {str_type}) AS {validate_identifier(str(attr), 'attribute_name')}"
                for attr in rule_map
            )
            for attr, rule in rule_map.items():
                if rule.get("recency_field"):
                    null_cols += f", CAST(NULL AS {ts_type}) AS _idr_recency_{validate_identifier(attr, 'attribute')}"
            return f"""
                SELECT
                    CAST(NULL AS {str_type}) AS resolved_id,
                    CAST(NULL AS {str_type}) AS source_id,
                    CAST(NULL AS {str_type}) AS source_record_key,
                    CAST(NULL AS {ts_type}) AS recency_ts,
                    {null_cols}
                FROM (SELECT 1 AS _dummy) _empty
                WHERE 1 = 0
            """

        return " UNION ALL ".join(unions)

    def _rank_frequency(self, staging, rules):
        attrs = [
            validate_identifier(r["attribute_name"], "attribute")
            for r in rules
            if r["strategy"] == "FREQUENCY"
        ]
        if not attrs:
            return staging
        counts = ", ".join(
            f"COUNT({attr}) OVER (PARTITION BY resolved_id, {attr}) AS _idr_frequency_{attr}"
            for attr in attrs
        )
        ranks = ", ".join(
            f"ROW_NUMBER() OVER (PARTITION BY resolved_id ORDER BY _idr_frequency_{attr} DESC, CAST({attr} AS {self.dialect['string_type']}) ASC, source_id ASC, source_record_key ASC) AS _idr_frequency_rank_{attr}"
            for attr in attrs
        )
        return f"SELECT *, {ranks} FROM (SELECT *, {counts} FROM ({staging}) frequency_rows) frequency_counts"

    def _rank_row_groups(self, staging, rules, source_lookup):
        groups = {}
        for rule in rules:
            if rule.get("row_group"):
                group = validate_identifier(rule["row_group"], "row_group")
                groups.setdefault(group, []).append(rule)
        ranks = []
        for group, members in groups.items():
            policy = members[0]
            fields = ("strategy", "source_priority_list", "recency_field")
            if policy["strategy"] not in {
                "RECENCY",
                "EARLIEST",
                "PRIORITY",
                "PRIORITY_RECENCY",
                "LATEST_FROM_SOURCE",
            }:
                raise ValueError("row_group requires a row-selection survivorship strategy")
            if any(any(member.get(k) != policy.get(k) for k in fields) for member in members):
                raise ValueError(
                    f"row_group {group} must share strategy, source priority, and recency field"
                )
            eligible = " OR ".join(
                f"{validate_identifier(r['attribute_name'], 'attribute')} IS NOT NULL"
                for r in members
            )
            if policy["strategy"] == "LATEST_FROM_SOURCE":
                import json

                priorities = json.loads(policy.get("source_priority_list") or "[]")
                sources = ",".join(
                    "'"
                    + validate_identifier(source_lookup.get(v, v.replace(".", "_")), "source")
                    + "'"
                    for v in priorities
                )
                if sources:
                    eligible = f"({eligible}) AND source_id IN ({sources})"
            stable_policy = {
                **policy,
                "_stable_source_rows": True,
                "_recency_expr": f"_idr_recency_{policy['attribute_name']}"
                if policy.get("recency_field")
                else "recency_ts",
            }
            order = selection_order(
                stable_policy, f"CASE WHEN {eligible} THEN 1 ELSE NULL END", source_lookup
            )
            # A common eligibility condition preserves NULLs from the winning row.
            parts = [f"CASE WHEN {eligible} THEN 0 ELSE 1 END ASC"]
            parts.extend(expr + (" DESC" if desc else " ASC") for expr, desc, _ in order)
            parts.extend(
                f"CAST({validate_identifier(r['attribute_name'], 'attribute')} AS {self.dialect['string_type']}) ASC"
                for r in members
            )
            ranks.append(f"CASE WHEN {eligible} THEN 1 ELSE 0 END AS _idr_group_valid_{group}")
            ranks.append(
                f"ROW_NUMBER() OVER (PARTITION BY resolved_id ORDER BY {', '.join(parts)}) AS _idr_group_{group}"
            )
        return f"SELECT *, {', '.join(ranks)} FROM ({staging}) source_rows" if ranks else staging

    def _build_column_selection(self, rule, source_id_lookup=None) -> str:
        """Generates the aggregation logic for a single attribute via survivorship registry."""
        attr = validate_identifier(str(rule["attribute_name"]), "attribute_name")
        if rule.get("_prepared_frequency"):
            return (
                f"MAX(CASE WHEN _idr_frequency_rank_{attr} = 1 THEN {attr} ELSE NULL END) AS {attr}"
            )
        if rule.get("row_group"):
            group = validate_identifier(rule["row_group"], "row_group")
            return f"MAX(CASE WHEN _idr_group_{group} = 1 AND _idr_group_valid_{group} = 1 THEN {attr} ELSE NULL END) AS {attr}"
        return build_survivorship_expr(
            attr=attr,
            rule={
                **rule,
                "_stable_source_rows": True,
                "_recency_expr": f"_idr_recency_{attr}"
                if rule.get("recency_field")
                else "recency_ts",
            },
            dialect=self.dialect_name,
            source_id_lookup=source_id_lookup or {},
        )
