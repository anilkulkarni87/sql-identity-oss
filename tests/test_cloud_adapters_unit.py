"""
Comprehensive unit and multi-dialect SQL generation tests for:
1. BigQueryAdapter
2. SnowflakeAdapter (Snowpark Session mode & DB-API Connector mode)
3. DatabricksAdapter (SparkSession mode & DB-API Connector mode)
4. 4-Dialect Stage SQL Generation (ExtractionStage, GraphStage, OutputStage dry-run & metrics)
"""

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from idr_core.adapters.base import get_dialect_config
from idr_core.adapters.bigquery import BigQueryAdapter
from idr_core.adapters.databricks import DatabricksAdapter
from idr_core.adapters.snowflake import SnowflakeAdapter
from idr_core.runner import RunConfig
from idr_core.stages.base import StageContext
from idr_core.stages.extraction import ExtractionStage
from idr_core.stages.graph import GraphStage
from idr_core.stages.output import OutputStage


class MockColumns(list):
    @property
    def str(self):
        class _StrAccessor:
            def __init__(self, cols):
                self._cols = cols

            def lower(self):
                return [str(c).lower() for c in self._cols]

        return _StrAccessor(self)


class MockDataFrame:
    """Lightweight mock providing .columns and .to_dict('records') without requiring pandas."""

    def __init__(self, records):
        self._records = records
        self.columns = MockColumns(records[0].keys()) if records else MockColumns()

    def to_dict(self, orient="records"):
        if orient == "records" and self._records:
            col_map = dict(zip(list(self._records[0].keys()), self.columns))
            return [{col_map.get(k, k): v for k, v in r.items()} for r in self._records]
        return self._records


# ============================================================
# 1. BigQueryAdapter Unit Tests
# ============================================================


class TestBigQueryAdapterUnit:
    def test_prepare_sql_with_dataset_mapping_and_backticks(self):
        client = MagicMock()
        adapter = BigQueryAdapter(
            client,
            project="my-gcp-proj",
            location="EU",
            dataset_mapping={"idr_out": "prod_idr_out", "idr_meta": "prod_idr_meta"},
        )
        assert adapter.dialect == "bigquery"

        sql = "SELECT * FROM idr_out.identity_clusters_current JOIN idr_meta.rule ON 1=1 JOIN idr_work.lp_labels ON 1=1"
        prepared = adapter._prepare_sql_simple(sql)
        assert "`my-gcp-proj`.prod_idr_out.identity_clusters_current" in prepared
        assert "`my-gcp-proj`.prod_idr_meta.rule" in prepared
        assert "`my-gcp-proj`.idr_work.lp_labels" in prepared

    def test_execute_and_query_normalizes_lowercase_columns(self):
        client = MagicMock()
        job = MagicMock()
        job.to_dataframe.return_value = MockDataFrame([{"RESOLVED_ID": "c1", "CLUSTER_SIZE": 3}])
        job.result.return_value = [("c1",)]
        client.query.return_value = job

        adapter = BigQueryAdapter(client, project="proj-1")
        adapter.execute("CREATE TABLE idr_out.test AS SELECT 1")
        assert "`proj-1`.idr_out.test" in client.query.call_args[0][0]

        rows = adapter.query("SELECT RESOLVED_ID, CLUSTER_SIZE FROM idr_out.test")
        assert rows == [{"resolved_id": "c1", "cluster_size": 3}]

        val = adapter.query_one("SELECT RESOLVED_ID FROM idr_out.test")
        assert val == "c1"

    def test_execute_auto_migrates_clustering_spec_on_create_or_replace(self):
        client = MagicMock()
        fail_job = MagicMock()
        fail_job.result.side_effect = RuntimeError(
            "400 Cannot replace a table with a different partitioning spec. "
            "Instead, DROP the table, and then recreate it."
        )
        ok_job = MagicMock()
        ok_job.result.return_value = []
        client.query.side_effect = [fail_job, ok_job, ok_job]

        adapter = BigQueryAdapter(client, project="ga4-134745")
        adapter.execute(
            "CREATE OR REPLACE TABLE idr_work.edges_new CLUSTER BY left_entity_key AS SELECT 1 AS left_entity_key"
        )
        calls = [c.args[0] for c in client.query.call_args_list]
        assert len(calls) == 3
        assert "DROP TABLE IF EXISTS `ga4-134745`.idr_work.edges_new" in calls[1]
        assert "CLUSTER BY left_entity_key" in calls[2]

    def test_table_exists_get_columns_and_list_tables(self):
        client = MagicMock()
        mock_table = MagicMock()
        mock_table.schema = [
            SimpleNamespace(name="ENTITY_KEY", field_type="STRING"),
            SimpleNamespace(name="Updated_Ts", field_type="TIMESTAMP"),
        ]
        client.get_table.return_value = mock_table
        client.list_tables.return_value = [
            SimpleNamespace(dataset_id="raw", table_id="crm"),
            SimpleNamespace(dataset_id="raw", table_id="orders"),
        ]

        adapter = BigQueryAdapter(
            client, project="proj-1", dataset_mapping={"idr_out": "custom_out"}
        )
        assert adapter.table_exists("idr_out.identity_clusters_current") is True
        client.get_table.assert_called_with("proj-1.custom_out.identity_clusters_current")

        cols = adapter.get_table_columns("idr_out.identity_clusters_current")
        assert cols == [
            {"name": "entity_key", "type": "STRING"},
            {"name": "updated_ts", "type": "TIMESTAMP"},
        ]

        tables = adapter.list_tables("raw")
        assert tables == ["raw.crm", "raw.orders"]

        client.get_table.side_effect = RuntimeError("404 Not found")
        assert adapter.table_exists("idr_out.missing") is False

    def test_default_dataset_namespaces_idr_datasets_and_scopes_list_tables(self):
        client = MagicMock()
        client.list_tables.return_value = [
            SimpleNamespace(dataset_id="ecom", table_id="customers"),
            SimpleNamespace(dataset_id="ecom", table_id="orders"),
        ]
        adapter = BigQueryAdapter(client, project="ga4-134745", default_dataset="ecom")
        assert adapter.default_dataset == "ecom"
        assert adapter.dataset_mapping == {
            "idr_meta": "ecom_idr_meta",
            "idr_work": "ecom_idr_work",
            "idr_out": "ecom_idr_out",
        }
        sql = adapter._prepare_sql_simple(
            "CREATE SCHEMA IF NOT EXISTS idr_meta; SELECT * FROM idr_out.identity_clusters_current"
        )
        assert "`ga4-134745`.ecom_idr_meta" in sql
        assert "`ga4-134745`.ecom_idr_out.identity_clusters_current" in sql

        tables = adapter.list_tables()
        assert tables == ["ecom.customers", "ecom.orders"]
        client.list_datasets.assert_not_called()
        client.list_tables.assert_called_with("ga4-134745.ecom")

    def test_blank_default_dataset_keeps_shared_idr_and_excludes_namespaced_datasets(self):
        client = MagicMock()
        client.list_datasets.return_value = [
            SimpleNamespace(dataset_id="ecom"),
            SimpleNamespace(dataset_id="ecom_idr_meta"),
            SimpleNamespace(dataset_id="ecom_idr_work"),
            SimpleNamespace(dataset_id="ecom_idr_out"),
            SimpleNamespace(dataset_id="idr_meta"),
            SimpleNamespace(dataset_id="other_ds"),
        ]
        client.list_tables.side_effect = lambda ds: (
            [SimpleNamespace(dataset_id="ecom", table_id="customers")]
            if ds == "ga4-134745.ecom"
            else [SimpleNamespace(dataset_id="other_ds", table_id="users")]
        )
        adapter = BigQueryAdapter(client, project="ga4-134745")
        assert adapter.default_dataset is None
        assert adapter.dataset_mapping == {}
        assert adapter.list_tables() == ["ecom.customers", "other_ds.users"]

    def test_explicit_dataset_mapping_precedence_and_project_dataset_normalization(self):
        client = MagicMock()
        adapter = BigQueryAdapter(
            client,
            project="ga4-134745",
            default_dataset="`ga4-134745`.ecom",
            dataset_mapping={"idr_out": "custom_out"},
        )
        assert adapter.default_dataset == "ecom"
        assert adapter.dataset_mapping == {"idr_out": "custom_out"}


# ============================================================
# 2. SnowflakeAdapter Unit Tests (Snowpark + DB-API Modes)
# ============================================================


class TestSnowflakeAdapterUnit:
    def test_snowpark_session_mode(self):
        session = MagicMock()
        session.create_dataframe = MagicMock()
        sql_df = MagicMock()
        sql_df.to_pandas.return_value = MockDataFrame([{"RULE_ID": "r1", "PRIORITY": 1}])
        sql_df.collect.return_value = [("r1", "VARCHAR")]
        session.sql.return_value = sql_df

        adapter = SnowflakeAdapter(session)
        assert adapter.is_snowpark is True
        assert adapter.dialect == "snowflake"

        adapter.execute("CREATE TABLE idr_work.t1 (id VARCHAR)")
        session.sql.assert_called_with("CREATE TABLE idr_work.t1 (id VARCHAR)")

        rows = adapter.query("SELECT * FROM idr_meta.rule WHERE rule_id = ?", ["r1"])
        assert rows == [{"rule_id": "r1", "priority": 1}]

        one = adapter.query_one("SELECT rule_id FROM idr_meta.rule WHERE rule_id = ?", ["r1"])
        assert one == "r1"

        cols = adapter.get_table_columns("idr_meta.rule")
        assert cols == [{"name": "r1", "type": "VARCHAR"}]

    def test_dbapi_connector_mode_rewrites_qmark_to_pyformat(self):
        conn = MagicMock(spec=["cursor", "close"])
        cursor = MagicMock()
        cursor.description = [("RESOLVED_ID",), ("CLUSTER_SIZE",)]
        cursor.fetchall.return_value = [("cluster_1", 5)]
        cursor.fetchone.return_value = (42,)
        conn.cursor.return_value.__enter__.return_value = cursor

        adapter = SnowflakeAdapter(conn)
        assert adapter.is_snowpark is False

        adapter.execute_script("CREATE SCHEMA a; CREATE SCHEMA b;")
        assert cursor.execute.call_count == 2

        rows = adapter.query(
            "SELECT resolved_id, cluster_size FROM idr_out.identity_clusters_current WHERE resolved_id = ?",
            ["cluster_1"],
        )
        assert rows == [{"resolved_id": "cluster_1", "cluster_size": 5}]
        executed_sql, executed_params = cursor.execute.call_args[0]
        assert "%s" in executed_sql
        assert "?" not in executed_sql
        assert executed_params == ["cluster_1"]

        val = adapter.query_one("SELECT COUNT(*) FROM idr_out.run_history WHERE status = ?", ["SUCCESS"])
        assert val == 42


# ============================================================
# 3. DatabricksAdapter Unit Tests (SparkSession + DB-API Modes)
# ============================================================


class TestDatabricksAdapterUnit:
    def test_spark_session_mode_and_param_binding(self):
        spark = MagicMock(spec=["sql"])
        spark_df = MagicMock()
        spark_df.toPandas.return_value = MockDataFrame([{"ENTITY_KEY": "crm:1", "RESOLVED_ID": "crm:1"}])
        spark_df.collect.return_value = [
            ("entity_key", "string", None),
            ("# Partition Information", "", ""),
            ("# col_name", "data_type", "comment"),
        ]
        spark.sql.return_value = spark_df

        adapter = DatabricksAdapter(spark, catalog="unity_main")
        assert adapter.is_spark is True
        assert adapter.dialect == "databricks"
        spark.sql.assert_called_with("USE CATALOG unity_main")

        rows = adapter.query(
            "SELECT * FROM idr_out.identity_resolved_membership_current WHERE entity_key = ? AND active = ? AND cnt > ?",
            ["O'Reilly", True, 5],
        )
        assert rows == [{"entity_key": "crm:1", "resolved_id": "crm:1"}]
        bound_query = spark.sql.call_args[0][0]
        assert "'O''Reilly'" in bound_query
        assert "TRUE" in bound_query
        assert "5" in bound_query

        # Verify get_table_columns filters out '# Partition Information'
        cols = adapter.get_table_columns("idr_out.identity_resolved_membership_current")
        assert cols == [{"name": "entity_key", "type": "string"}]

    def test_dbapi_connector_mode_binds_qmark_params(self):
        conn = MagicMock(spec=["cursor"])
        cursor = MagicMock()
        cursor.description = [("TABLE_ID",), ("IS_ACTIVE",)]
        cursor.fetchall.return_value = [("crm", True)]
        cursor.fetchone.return_value = ("crm",)
        conn.cursor.return_value.__enter__.return_value = cursor

        adapter = DatabricksAdapter(conn)
        assert adapter.is_spark is False

        rows = adapter.query("SELECT table_id, is_active FROM idr_meta.source_table WHERE table_id = ?", ["crm"])
        assert rows == [{"table_id": "crm", "is_active": True}]
        assert "'crm'" in cursor.execute.call_args[0][0]

        val = adapter.query_one("SELECT table_id FROM idr_meta.source_table WHERE table_id = ?", ["crm"])
        assert val == "crm"

        with pytest.raises(ValueError, match="Invalid schema name"):
            adapter.list_tables("bad_schema; DROP TABLE x")


# ============================================================
# 4. 4-Dialect Stage SQL Generation Verification
# ============================================================


@pytest.mark.parametrize("dialect", ["duckdb", "snowflake", "bigquery", "databricks"])
class TestFourDialectStageSQL:
    def _make_ctx(self, dialect: str):
        adapter = MagicMock()
        adapter.dialect = dialect
        adapter.table_exists.return_value = True
        ctx = StageContext(
            adapter=adapter,
            dialect=get_dialect_config(dialect),
            run_id="run_dialect_test",
            logger=logging.getLogger(f"test-{dialect}"),
            warnings=[],
            generate_evidence=True,
        )
        return ctx, adapter

    def test_extraction_stage_entities_and_pii_hashed_identifiers_incr(self, dialect, monkeypatch):
        monkeypatch.setenv("IDR_HASH_PII", "1")
        ctx, adapter = self._make_ctx(dialect)
        stage = ExtractionStage(ctx)

        # 1. extract_entities in INCR mode with watermark
        adapter.query.return_value = [
            {
                "table_id": "crm",
                "table_fqn": "raw.crm",
                "entity_type": "PERSON",
                "entity_key_expr": "id",
                "watermark_column": "updated_at",
                "lookback": 15,
                "last_watermark_value": "2026-01-01 00:00:00",
            }
        ]
        adapter.query_one.return_value = 10
        stage.extract_entities("INCR")

        # 2. extract_identifiers in INCR mode with PII hashing enabled
        adapter.query.return_value = [
            {
                "table_id": "crm",
                "identifier_type": "email",
                "identifier_value_expr": "email",
                "is_hashed": True,
                "canonicalize": "LOWERCASE",
                "max_group_size": 1000,
            }
        ]
        adapter.query_one.side_effect = ["raw.crm", "id", 10]
        stage.extract_identifiers("INCR")

        executed_sqls = [c.args[0] for c in adapter.execute.call_args_list]
        joined = "\n".join(executed_sqls)

        # Ensure no multi-statement SQL was passed
        for sql in executed_sqls:
            assert ";" not in sql.strip().rstrip(";")

        # Check dialect-specific SHA-256 expression
        if dialect == "bigquery":
            assert "TO_HEX(SHA256(" in joined
        elif dialect in ("snowflake", "databricks"):
            assert "SHA2(" in joined
        elif dialect == "duckdb":
            assert "SHA256(" in joined.upper()

        # Check INCR candidate expansion tables were generated
        assert "idr_work.matched_hist_entities" in joined
        assert "idr_work.expanded_cluster_entities" in joined

    def test_graph_stage_external_edges_and_dry_run_output_sql(self, dialect):
        ctx, adapter = self._make_ctx(dialect)
        graph = GraphStage(ctx, config=RunConfig(run_mode="FULL", strict=False, dry_run=True))

        # Configure metadata queries for build_edges -> ingest_external_edges + _apply_post_edge_overrides
        adapter.query.side_effect = [
            [
                {
                    "edge_source_id": "splink_1",
                    "table_fqn": "ml.splink_pairs",
                    "edge_type": "SPLINK_PROB",
                    "left_entity_key_expr": "unique_id_l",
                    "right_entity_key_expr": "unique_id_r",
                    "left_source_id_expr": "source_dataset_l",
                    "right_source_id_expr": "source_dataset_r",
                    "score_expr": "match_probability",
                    "min_score": 0.85,
                    "max_degree": 25,
                    "match_reason_expr": "match_key",
                }
            ],
            [{"table_id": "crm"}],
        ]
        adapter.table_exists.return_value = True
        adapter.get_table_columns.return_value = [
            {"name": "unique_id_l"},
            {"name": "unique_id_r"},
            {"name": "source_dataset_l"},
            {"name": "source_dataset_r"},
            {"name": "match_probability"},
            {"name": "match_key"},
        ]
        adapter.query_one.side_effect = [0, 3, 0, 2, 0]
        graph.build_edges()

        # Dry run output generation
        output = OutputStage(ctx, config=RunConfig(run_mode="FULL", dry_run=True))
        output.generate_dry_run_output()

        for call in adapter.execute.call_args_list:
            sql = call.args[0].strip().rstrip(";")
            assert ";" not in sql, f"Multi-statement SQL found for {dialect}: {sql}"
            if dialect == "bigquery":
                assert "AS FLOAT)" not in sql


def test_bigquery_prepare_sql_preserves_string_literals_and_runner_escapes_run_history():
    from datetime import datetime, timezone

    from idr_core.runner import IDRRunner, RunConfig

    client = MagicMock()
    adapter = BigQueryAdapter(client, project="ga4-134745", default_dataset="ecom")

    sql = (
        "UPDATE idr_out.run_history SET "
        "warnings = '[\"No rule in idr_meta.rule\"]', "
        "error_message = '400 Syntax error at [1:2]\\nDetail' "
        "WHERE run_id = 'run_1'"
    )
    prepared = adapter._prepare_sql_simple(sql)
    assert prepared.startswith("UPDATE `ga4-134745`.ecom_idr_out.run_history SET ")
    assert 'warnings = \'["No rule in idr_meta.rule"]\'' in prepared

    executed_sqls: list[str] = []

    class _StubBQRunnerAdapter:
        dialect = "bigquery"

        def execute(self, q: str):
            executed_sqls.append(q)

        def query(self, q: str, params=None):
            return []

        def query_one(self, q: str, params=None):
            return 0

        def table_exists(self, t: str) -> bool:
            return False

    runner = IDRRunner(_StubBQRunnerAdapter())
    runner.run_id = "run_bq_1"
    runner._warnings = ["Identifier 'phone' missing in idr_meta.rule"]
    runner._complete_run(
        datetime.now(timezone.utc).replace(tzinfo=None),
        RunConfig(run_mode="FULL"),
        status="FAILED",
        error="400 Syntax error: Unexpected '.'\nJob ID: abc",
    )
    update_sql = next(q for q in executed_sqls if "UPDATE idr_out.run_history" in q)
    assert "\\'phone\\'" in update_sql
    assert "''phone''" not in update_sql
    assert "\\nJob ID: abc" in update_sql


def test_output_stage_clusters_changed_avoids_bigquery_reserved_new_alias():
    adapter = MagicMock()
    adapter.dialect = "bigquery"
    adapter.table_exists.side_effect = lambda t: t == "idr_out.identity_resolved_membership_current"
    adapter.query.return_value = []
    adapter.query_one.return_value = 0

    ctx = StageContext(
        adapter=adapter,
        dialect=get_dialect_config("bigquery"),
        run_id="run_bq_out",
        logger=logging.getLogger("test-bq-out"),
        warnings=[],
    )
    stage = OutputStage(ctx, config=RunConfig(run_mode="FULL"))
    stage.generate_output()

    clusters_changed_sqls = [
        c.args[0]
        for c in adapter.query_one.call_args_list
        if "WITH changed AS" in str(c.args[0])
    ]
    assert len(clusters_changed_sqls) == 1
    q = clusters_changed_sqls[0]
    assert "curr_m.resolved_id" in q
    assert "prev_m.resolved_id" in q
    assert "new.resolved_id" not in q
