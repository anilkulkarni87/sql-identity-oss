"""
Pydantic models for the IDR API.

Shared across all router modules.
"""

from typing import Any, Dict, List, Optional

from pydantic import BaseModel

# ============================================================
# Connection
# ============================================================


class ConnectionRequest(BaseModel):
    platform: str  # duckdb, postgres, snowflake, bigquery, databricks
    connection_string: Optional[str] = None
    dsn: Optional[str] = None  # PostgreSQL / Supabase / Neon
    host: Optional[str] = None
    port: Optional[int] = None
    sslmode: Optional[str] = None
    project_id: Optional[str] = None  # BigQuery
    dataset: Optional[str] = None  # BigQuery default dataset
    location: Optional[str] = None  # BigQuery location
    credentials_json: Optional[str] = None  # BigQuery service account JSON
    database: Optional[str] = None  # DuckDB path
    # Snowflake fields
    account: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    warehouse: Optional[str] = None
    sf_database: Optional[str] = None
    schema_name: Optional[str] = "PUBLIC"
    role: Optional[str] = None
    authenticator: Optional[str] = None
    private_key_path: Optional[str] = None
    private_key: Optional[str] = None
    private_key_passphrase: Optional[str] = None
    # Databricks fields
    server_hostname: Optional[str] = None
    http_path: Optional[str] = None
    access_token: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    catalog: Optional[str] = None


class ConnectionResponse(BaseModel):
    status: str
    platform: str
    message: str


# ============================================================
# Dashboard Metrics
# ============================================================


class MetricsSummary(BaseModel):
    total_clusters: int
    total_entities: int
    total_edges: int
    avg_confidence: float
    last_run_id: Optional[str] = None
    last_run_duration: Optional[float] = None
    last_run_started_at: Optional[str] = None


class ClusterDistribution(BaseModel):
    bucket: str
    count: int


class RuleStats(BaseModel):
    rule_id: str
    identifier_type: Optional[str] = None
    edges_created: int
    percentage: float


class Alert(BaseModel):
    severity: str
    message: str
    count: Optional[int] = None
    timestamp: Optional[str] = None


# ============================================================
# Cluster / Entity Explorer
# ============================================================


class ClusterSummary(BaseModel):
    resolved_id: str
    cluster_size: int
    confidence_score: Optional[float] = None


class EntityInfo(BaseModel):
    entity_key: str
    source_id: str
    source_key: str


class EdgeInfo(BaseModel):
    left_entity_key: str
    right_entity_key: str
    identifier_type: str
    identifier_value: str
    rule_id: str
    score: Optional[float] = 1.0
    is_external: bool = False


class ClusterDetail(BaseModel):
    resolved_id: str
    cluster_size: int
    confidence_score: Optional[float] = None
    confidence_breakdown: Optional[Dict[str, Any]] = None
    entities: List[EntityInfo]
    edges: List[EdgeInfo]
    golden_profile: Optional[Dict[str, Any]] = None
    golden_profile_provenance: Optional[Dict[str, Dict[str, Any]]] = None
    golden_profile_quality: Optional[Dict[str, Any]] = None
    crosswalk_history: Optional[List[Dict[str, Any]]] = None
    truncated: bool = False


class OverrideRequest(BaseModel):
    action: str = "add"  # add, remove, list
    override_type: Optional[str] = None  # FORCE_LINK, DO_NOT_LINK, ISOLATE
    entity_key_a: Optional[str] = None
    entity_key_b: Optional[str] = None
    reason: Optional[str] = "UI stewardship override"


class ExclusionRequest(BaseModel):
    action: str = "add"  # add, remove, list
    identifier_type: Optional[str] = None
    identifier_value_pattern: Optional[str] = None
    match_type: str = "EXACT"
    reason: Optional[str] = "UI stewardship exclusion"


class PrivacyForgetRequest(BaseModel):
    identifier_value: Optional[str] = None
    entity_key: Optional[str] = None
    resolved_id: Optional[str] = None
    dry_run: bool = False
    reason: str = "GDPR_CCPA_RTBF"


# ============================================================
# Run History
# ============================================================


class RunSummary(BaseModel):
    run_id: str
    run_mode: str
    status: str
    started_at: str
    duration_seconds: Optional[float] = None
    entities_processed: Optional[int] = 0
    edges_created: Optional[int] = 0
    clusters_impacted: Optional[int] = 0
    clusters_resolved: Optional[int] = 0
    clusters_changed: Optional[int] = None
    source_tables_processed: Optional[int] = None


class StageMetricInfo(BaseModel):
    stage_name: str
    stage_order: int
    started_at: Optional[str] = None
    ended_at: Optional[str] = None
    duration_seconds: Optional[float] = 0
    rows_out: Optional[int] = 0


class RunDetail(RunSummary):
    lp_iterations: Optional[int] = 0
    error_message: Optional[str] = None
    warnings: List[str] = []
    stages: List[StageMetricInfo] = []
    activation_delta_summary: Optional[Dict[str, int]] = None


# ============================================================
# Schema Documentation
# ============================================================


class SchemaColumn(BaseModel):
    name: str
    type: str
    is_pk: bool
    description: Optional[str] = None


class SchemaTable(BaseModel):
    schema_name: str
    table_name: str
    fqn: str
    description: Optional[str] = None
    columns: List[SchemaColumn]
