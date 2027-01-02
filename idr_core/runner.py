"""
Unified IDR Runner - Single implementation for all platforms.

This is the core orchestration logic that works with any platform adapter.
Platform differences are handled by the adapters, making this code
completely platform-agnostic.

Pipeline stages are implemented in idr_core.stages:
- PreflightStage: validation, concurrent run detection, schema upgrades
- ExtractionStage: entity and identifier extraction
- GraphStage: deterministic & external scored edge building, label propagation, lenses
- OutputStage: confidence scoring, output generation, dry run analysis
"""

import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Union

from .adapters.base import IDRAdapter, get_dialect_config
from .exceptions import FullRebuildRequired
from .logger_utils import get_logger
from .stages.base import StageContext
from .stages.extraction import ExtractionStage
from .stages.graph import GraphStage
from .stages.output import OutputStage
from .stages.preflight import PreflightStage


class RunStatus(str, Enum):
    """Execution status for an IDR run."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    SUCCESS_NO_CHANGES = "SUCCESS_NO_CHANGES"
    DRY_RUN_COMPLETE = "DRY_RUN_COMPLETE"
    FAILED = "FAILED"


class PipelineStage(str, Enum):
    """Stages of the identity resolution execution pipeline."""

    PREFLIGHT = "preflight"
    ENTITY_EXTRACTION = "entity_extraction"
    IDENTIFIER_EXTRACTION = "identifier_extraction"
    EDGE_BUILDING = "edge_building"
    LABEL_PROPAGATION = "label_propagation"
    OUTPUT_GENERATION = "output_generation"
    DRY_RUN_ANALYSIS = "dry_run_analysis"


@dataclass
class RunConfig:
    """Configuration for an IDR run."""

    run_mode: str = "FULL"
    max_iters: int = 30
    dry_run: bool = False
    strict: bool = False
    max_group_size: Optional[int] = None
    max_moved_entities_pct: Optional[float] = None
    max_cluster_delta_pct: Optional[float] = None
    lens: Optional[str] = None
    skip_lenses: bool = False
    emit_activation_delta: Optional[bool] = None
    emit_profile_provenance: Optional[bool] = None
    emit_profile_quality: Optional[bool] = None
    generate_evidence: Optional[bool] = None
    lock_ttl_seconds: int = 3600
    force_unlock: bool = False

    def __post_init__(self):
        mode = str(self.run_mode or "").upper()
        if mode == "FULL":
            self.run_mode = "FULL"
        elif mode in ("INCR", "INCREMENTAL"):
            self.run_mode = "INCR"
        else:
            raise ValueError(f"Invalid run_mode: {self.run_mode}")
        if self.max_iters < 1:
            raise ValueError(f"max_iters must be >= 1, got {self.max_iters}")
        if self.max_group_size is not None and self.max_group_size < 2:
            raise ValueError(f"max_group_size must be >= 2, got {self.max_group_size}")

        if self.max_moved_entities_pct is None:
            env_moved = os.environ.get("IDR_MAX_MOVED_ENTITIES_PCT", "").strip()
            if env_moved:
                self.max_moved_entities_pct = float(env_moved)
        if self.max_cluster_delta_pct is None:
            env_clusters = os.environ.get("IDR_MAX_CLUSTER_DELTA_PCT", "").strip()
            if env_clusters:
                self.max_cluster_delta_pct = float(env_clusters)

        for field_name, val in (
            ("max_moved_entities_pct", self.max_moved_entities_pct),
            ("max_cluster_delta_pct", self.max_cluster_delta_pct),
        ):
            if val is not None:
                fval = float(val)
                if fval <= 0.0 or fval > 100.0:
                    raise ValueError(f"{field_name} must be in (0, 100], got {val}")
                setattr(self, field_name, fval)


@dataclass
class RunResult:
    """Result of an IDR run."""

    run_id: str
    status: Union[RunStatus, str]
    entities_processed: int = 0
    identifiers_extracted: int = 0
    edges_created: int = 0
    clusters_impacted: int = 0
    grouped_output_counts: Dict[str, int] = field(default_factory=dict)
    activation_delta_summary: Dict[str, int] = field(default_factory=dict)
    clusters_resolved: int = 0
    clusters_changed: int = 0
    source_tables_processed: int = 0
    lp_iterations: int = 0
    duration_seconds: float = 0.0
    warnings: List[str] = field(default_factory=list)
    error: Optional[str] = None
    error_code: Optional[str] = None


@dataclass
class StageMetric:
    """Timing metric for a processing stage."""

    stage_name: str
    started_at: datetime
    ended_at: Optional[datetime] = None
    rows_affected: int = 0

    @property
    def duration_seconds(self) -> float:
        if self.ended_at:
            return (self.ended_at - self.started_at).total_seconds()
        return 0.0


class IDRRunner:
    """
    Platform-agnostic IDR runner.

    This class contains all the orchestration logic for identity resolution.
    It works with any platform by using the adapter interface.

    Example:
        from idr_core import IDRRunner, RunConfig
        from idr_core.adapters.duckdb import DuckDBAdapter

        adapter = DuckDBAdapter("my_db.duckdb")
        runner = IDRRunner(adapter)
        result = runner.run(RunConfig(run_mode="FULL"))
    """

    def __init__(
        self,
        adapter: IDRAdapter,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ):
        """
        Initialize runner with a platform adapter.

        Args:
            adapter: Platform-specific adapter (DuckDB, Snowflake, etc.)
            progress_callback: Optional callback invoked on stage transitions and iterations
        """
        self.adapter = adapter
        self.progress_callback = progress_callback
        self.run_id: Optional[str] = None
        self._stage_metrics: List[StageMetric] = []
        self._warnings: List[str] = []
        self._dialect = get_dialect_config(adapter.dialect)
        self._generate_evidence: bool = False  # Set per-run from config
        self.logger = get_logger("IDRRunner")

    def _emit_progress(self, payload: Dict[str, Any]) -> None:
        """Safely invoke progress callback if configured."""
        if self.progress_callback:
            try:
                self.progress_callback(payload)
            except Exception:
                pass

    def run(self, config: Optional[RunConfig] = None) -> RunResult:
        """
        Execute the full IDR pipeline.

        Args:
            config: Run configuration (defaults to FULL mode)

        Returns:
            RunResult with status and metrics
        """
        config = config or RunConfig()
        self.config = config
        prefix = "dry_" if config.dry_run else ""
        self.run_id = f"{prefix}run_{uuid.uuid4().hex[:12]}"
        start_time = datetime.now(timezone.utc).replace(tzinfo=None)
        self._warnings = []
        self._stage_metrics = []
        self._sources_verified = 0
        self._clusters_changed = 0
        self._grouped_output_counts = {}
        self._activation_delta_summary = {}
        self._prepared_lens_tables = []

        self.logger.info(
            f"Starting IDR run ({config.run_mode})",
            extra={
                "run_id": self.run_id,
                "event": "run_start",
                "mode": config.run_mode,
                "dry_run": config.dry_run,
            },
        )

        # Build shared context for stage classes
        ctx = StageContext(
            adapter=self.adapter,
            dialect=self._dialect,
            run_id=self.run_id,
            logger=self.logger,
            warnings=self._warnings,
            generate_evidence=False,  # Updated after preflight
            progress_callback=self.progress_callback,
            dry_run=config.dry_run,
        )
        self._emit_progress(
            {
                "event": "run_start",
                "run_id": self.run_id,
                "mode": config.run_mode,
                "dry_run": config.dry_run,
            }
        )

        # Initialize stages
        preflight = PreflightStage(ctx)
        extraction = ExtractionStage(ctx)
        graph = GraphStage(ctx, config=config)
        output = OutputStage(ctx, config=config)

        lock_acquired = False
        try:
            # 1. Preflight validation (before recording run or locking)
            self._start_stage("preflight")
            sources_verified = (
                preflight.run(
                    lock_ttl_seconds=config.lock_ttl_seconds,
                    force_unlock=config.force_unlock,
                )
                or 0
            )
            self._sources_verified = sources_verified
            self._end_stage("preflight", sources_verified)

            # Acquire advisory run lock in idr_meta.run_state so concurrent runs / dry runs
            # do not overwrite shared idr_work staging tables or idr_meta config tables.
            self._acquire_run_lock(config)
            lock_acquired = True

            # Check for optional evidence generation after preflight schema checks
            self._generate_evidence = preflight.load_evidence_flag(
                run_override=config.generate_evidence
            )
            ctx.generate_evidence = self._generate_evidence

            # Record run start (after preflight and lock acquisition)
            self._record_run_start(config)

            # 2. Entity extraction
            self._start_stage("entity_extraction")
            self.logger.info(
                "Extracting entities from sources...",
                extra={"run_id": self.run_id, "stage": "entity_extraction"},
            )
            entities = extraction.extract_entities(config.run_mode)
            self._end_stage("entity_extraction", entities)

            if (
                entities == 0
                and not getattr(extraction, "_has_deletes", False)
                and not getattr(extraction, "_has_no_wm_deletes", False)
            ):
                return self._complete_run(
                    start_time, config, entities=0, edges=0, clusters=0, status="SUCCESS_NO_CHANGES"
                )

            # 3. Identifier extraction
            self._start_stage("identifier_extraction")
            self.logger.info(
                "Extracting identifiers...",
                extra={"run_id": self.run_id, "stage": "identifier_extraction"},
            )
            identifiers = extraction.extract_identifiers(config.run_mode)
            self._end_stage("identifier_extraction", identifiers)

            # In INCR mode, state-diffing prunes unchanged rows from no-watermark tables.
            # Refresh delta entities count (excluding candidate-expanded historical rows where watermark_value IS NULL)
            # and short-circuit immediately if no delta entities remain (unless retroactive governance changes apply).
            if (
                config.run_mode == "INCR"
                and not getattr(extraction, "_has_retroactive_governance_changes", False)
                and not getattr(extraction, "_has_deletes", False)
                and not getattr(extraction, "_has_no_wm_deletes", False)
            ):
                entities = (
                    self.adapter.query_one(
                        "SELECT COUNT(*) FROM idr_work.entities_delta WHERE watermark_value IS NOT NULL"
                    )
                    or 0
                )
                if entities == 0:
                    return self._complete_run(
                        start_time,
                        config,
                        entities=0,
                        edges=0,
                        clusters=0,
                        status="SUCCESS_NO_CHANGES",
                    )

            # 4. Edge building (deterministic + optional probabilistic/external scored edges)
            if not config.strict:
                from .probabilistic import maybe_materialize_probabilistic_edges

                maybe_materialize_probabilistic_edges(self.adapter, self.run_id)
            self._start_stage("edge_building")
            self.logger.info(
                "Building identity edges...",
                extra={"run_id": self.run_id, "stage": "edge_building"},
            )
            edges = graph.build_edges()
            self._end_stage("edge_building", edges)

            # 5. Label propagation (Connected components)
            self._start_stage("label_propagation")
            self.logger.info(
                f"Resolving connected components (max_iters={config.max_iters})...",
                extra={
                    "run_id": self.run_id,
                    "stage": "label_propagation",
                    "max_iters": config.max_iters,
                },
            )
            iterations, clusters = graph.label_propagation(config.max_iters)
            self._end_stage("label_propagation", clusters)

            # 6. Output generation
            if not config.dry_run:
                prepared_lenses = self._prepare_configured_lenses(config, graph)
                self._start_stage("output_generation")
                self.logger.info(
                    "Materializing final output tables...",
                    extra={"run_id": self.run_id, "stage": "output_generation"},
                )
                output_rows = output.generate_output(prepared_lenses=prepared_lenses)
                self._end_stage("output_generation", output_rows or 0)
                self._clusters_changed = output.clusters_changed
                self._grouped_output_counts = output.grouped_output_counts
                self._activation_delta_summary = output.activation_delta_summary
                status = "SUCCESS"
            else:
                self._start_stage("dry_run_analysis")
                self.logger.info(
                    "Generating dry run analysis...",
                    extra={"run_id": self.run_id, "stage": "dry_run_analysis"},
                )
                target_lens = (config.lens or "default").strip()
                if target_lens.lower() not in ("default", "none", "__none__"):
                    from .ai_review import AIReviewService
                    from .config import sql_to_config

                    AIReviewService._selected_lens(
                        self.adapter,
                        graph,
                        sql_to_config(self.adapter),
                        {"lens": target_lens, "max_iters": config.max_iters},
                    )
                    clusters = int(
                        self.adapter.query_one(
                            "SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels"
                        )
                        or 0
                    )
                    edges = int(
                        self.adapter.query_one(
                            "SELECT COUNT(*) FROM (SELECT DISTINCT src,dst FROM idr_work.lp_edges_lens WHERE src < dst) e"
                        )
                        or 0
                    )
                output.generate_dry_run_output()
                self._end_stage("dry_run_analysis", entities)
                status = "DRY_RUN_COMPLETE"

            return self._complete_run(
                start_time,
                config,
                entities=entities,
                identifiers=identifiers,
                edges=edges,
                clusters=clusters,
                iterations=iterations,
                status=status,
            )

        except Exception as e:
            self.logger.error(
                f"IDR run failed: {e}",
                exc_info=True,
                extra={"run_id": self.run_id, "event": "run_failed"},
            )
            return self._complete_run(
                start_time,
                config,
                status="FAILED",
                error=str(e),
                error_code=getattr(e, "code", None),
            )
        finally:
            for cache in self._prepared_lens_tables:
                try:
                    self.adapter.execute(f"DROP TABLE IF EXISTS {cache}")
                except Exception:
                    self.logger.warning("Could not clean prepared lens workspace")
            if lock_acquired:
                self._release_run_lock()

    @staticmethod
    def check_no_active_run_lock(adapter, lock_ttl_seconds: int = 3600) -> None:
        """Raise RuntimeError if an active (non-stale) advisory run lock is held in idr_meta.run_state."""
        if not adapter.table_exists("idr_meta.run_state"):
            return
        rows = adapter.query(
            "SELECT last_run_id, updated_at FROM idr_meta.run_state WHERE table_id = '__idr_run_lock__'"
        )
        if not rows or not rows[0].get("last_run_id"):
            return
        active_run_id = str(rows[0]["last_run_id"])
        locked_at = rows[0].get("updated_at")
        is_stale = False
        if locked_at is not None:
            if isinstance(locked_at, str):
                try:
                    locked_dt = datetime.fromisoformat(locked_at.replace("Z", "+00:00"))
                except ValueError:
                    locked_dt = None
            else:
                locked_dt = locked_at
            if locked_dt is not None:
                now_utc = datetime.now(timezone.utc)
                if locked_dt.tzinfo is None:
                    locked_dt = locked_dt.replace(tzinfo=timezone.utc)
                age_seconds = (now_utc - locked_dt).total_seconds()
                is_stale = age_seconds > max(0, int(lock_ttl_seconds))
        if not is_stale:
            raise RuntimeError(
                f"Concurrent IDR run in progress (run_id={active_run_id}, started_at={locked_at}). "
                f"Wait for completion or pass force_unlock=True."
            )

    def _acquire_run_lock(self, config: RunConfig) -> None:
        """Acquire an advisory run lock in idr_meta.run_state to serialize concurrent runs."""
        if not self.adapter.table_exists("idr_meta.run_state"):
            return
        lock_key = "__idr_run_lock__"
        rows = self.adapter.query(
            f"SELECT last_run_id, updated_at FROM idr_meta.run_state WHERE table_id = '{lock_key}'"
        )
        if rows and rows[0].get("last_run_id") and not config.force_unlock:
            active_run_id = str(rows[0]["last_run_id"])
            locked_at = rows[0].get("updated_at")
            is_stale = False
            if locked_at is not None:
                if isinstance(locked_at, str):
                    try:
                        locked_dt = datetime.fromisoformat(locked_at.replace("Z", "+00:00"))
                    except ValueError:
                        locked_dt = None
                else:
                    locked_dt = locked_at
                if locked_dt is not None:
                    now_utc = datetime.now(timezone.utc)
                    if locked_dt.tzinfo is None:
                        locked_dt = locked_dt.replace(tzinfo=timezone.utc)
                    age_seconds = (now_utc - locked_dt).total_seconds()
                    is_stale = age_seconds > max(0, int(config.lock_ttl_seconds))
            if not is_stale:
                raise RuntimeError(
                    f"Concurrent IDR run in progress (run_id={active_run_id}, started_at={locked_at}). "
                    f"Wait for completion or pass force_unlock=True."
                )
            self.logger.warning(
                f"Reclaiming stale advisory run lock from {active_run_id} (started_at={locked_at})",
                extra={"run_id": self.run_id},
            )

        utc_now = datetime.now(timezone.utc)
        utc_now_lit = f"TIMESTAMP '{utc_now.strftime('%Y-%m-%d %H:%M:%S')}'"
        if self.adapter.dialect in ("duckdb", "postgres"):
            # Clear stale or explicitly forced lock, then claim atomically via PRIMARY KEY (table_id).
            if config.force_unlock:
                self.adapter.execute(
                    f"DELETE FROM idr_meta.run_state WHERE table_id = '{lock_key}'"
                )
            elif rows:
                stale_cutoff = datetime.fromtimestamp(
                    utc_now.timestamp() - max(0, int(config.lock_ttl_seconds)), tz=timezone.utc
                )
                cutoff_lit = f"TIMESTAMP '{stale_cutoff.strftime('%Y-%m-%d %H:%M:%S')}'"
                self.adapter.execute(f"""
                    DELETE FROM idr_meta.run_state
                    WHERE table_id = '{lock_key}'
                      AND (updated_at IS NULL OR updated_at < {cutoff_lit})
                """)
            try:
                self.adapter.execute(f"""
                    INSERT INTO idr_meta.run_state (table_id, last_watermark_value, last_run_id, updated_at)
                    VALUES ('{lock_key}', NULL, '{self.run_id}', {utc_now_lit})
                """)
            except Exception as exc:
                holder = self.adapter.query(
                    f"SELECT last_run_id, updated_at FROM idr_meta.run_state WHERE table_id = '{lock_key}'"
                )
                if holder and holder[0].get("last_run_id") and str(holder[0]["last_run_id"]) != self.run_id:
                    raise RuntimeError(
                        f"Concurrent IDR run in progress (run_id={holder[0]['last_run_id']}, started_at={holder[0].get('updated_at')}). "
                        f"Wait for completion or pass force_unlock=True."
                    ) from exc
                raise
        else:
            if rows:
                self.adapter.execute(f"""
                    UPDATE idr_meta.run_state
                    SET last_run_id = '{self.run_id}', updated_at = {utc_now_lit}
                    WHERE table_id = '{lock_key}'
                """)
            else:
                self.adapter.execute(f"""
                    INSERT INTO idr_meta.run_state (table_id, last_watermark_value, last_run_id, updated_at)
                    VALUES ('{lock_key}', NULL, '{self.run_id}', {utc_now_lit})
                """)

        # Post-write ownership verification catches concurrent overwrites on warehouses without enforced PKs.
        verify = self.adapter.query(
            f"SELECT last_run_id, updated_at FROM idr_meta.run_state WHERE table_id = '{lock_key}'"
        )
        if len(verify) > 1:
            self.adapter.execute(
                f"DELETE FROM idr_meta.run_state WHERE table_id = '{lock_key}' AND last_run_id = '{self.run_id}'"
            )
            raise RuntimeError(
                f"Concurrent IDR run lock collision detected ({len(verify)} rows for {lock_key}). Retry."
            )
        if not verify or str(verify[0].get("last_run_id") or "") != self.run_id:
            holder_id = verify[0].get("last_run_id") if verify else "unknown"
            holder_at = verify[0].get("updated_at") if verify else None
            raise RuntimeError(
                f"Concurrent IDR run in progress (run_id={holder_id}, started_at={holder_at}). "
                f"Wait for completion or pass force_unlock=True."
            )

    def _release_run_lock(self) -> None:
        """Release the advisory run lock if still held by this run_id."""
        try:
            if not self.adapter.table_exists("idr_meta.run_state"):
                return
            self.adapter.execute(f"""
                DELETE FROM idr_meta.run_state
                WHERE table_id = '__idr_run_lock__' AND last_run_id = '{self.run_id}'
            """)
        except Exception as e:
            self.logger.warning(f"Failed to release advisory run lock: {e}")

    def _prepare_configured_lenses(self, config: RunConfig, graph: GraphStage):
        """Validate all selected lenses in work tables before any output publication."""
        target_lens = (config.lens or "").strip()
        if config.skip_lenses or target_lens.lower() in ("__none__", "none"):
            return []
        if not self.adapter.table_exists("idr_meta.lens_definition"):
            return []
        rows = self.adapter.query("""
            SELECT lens_id, include_types_json, exclude_types_json, source_filter_json, max_group_size, min_edge_score
            FROM idr_meta.lens_definition
            WHERE is_active = TRUE
            ORDER BY lens_id ASC
        """)
        if not rows:
            return []
        selected_rows = [
            row for row in rows if not target_lens or str(row["lens_id"]) == target_lens
        ]
        if not selected_rows:
            return []

        self._start_stage("lens_resolution")
        total_lens_clusters = 0
        prepared = []
        for index, row in enumerate(selected_rows):
            lid = str(row["lens_id"])
            lens_def = {
                "lens_id": lid,
                "include_types": json.loads(row["include_types_json"])
                if row.get("include_types_json")
                else [],
                "exclude_types": json.loads(row["exclude_types_json"])
                if row.get("exclude_types_json")
                else [],
                "source_filter": json.loads(row["source_filter_json"])
                if row.get("source_filter_json")
                else [],
                "max_group_size": row.get("max_group_size"),
                "min_edge_score": row.get("min_edge_score"),
            }
            lens_stats = graph.resolve_lens(lens_def, config.max_iters)
            cache = f"idr_work.prepared_lens_{index}"
            self.adapter.execute(
                f"CREATE OR REPLACE TABLE {cache} AS SELECT * FROM idr_work.lp_labels_lens"
            )
            prepared.append((lid, cache))
            self._prepared_lens_tables.append(cache)
            total_lens_clusters += int((lens_stats or {}).get("clusters", 0))
        self._end_stage("lens_resolution", total_lens_clusters)
        return prepared

    def _publish_prepared_lenses(self, prepared, output):
        for lid, cache in prepared:
            self.adapter.execute(
                f"CREATE OR REPLACE TABLE idr_work.lp_labels_lens AS SELECT * FROM {cache}"
            )
            output.materialize_lens_output(lid)
            self.adapter.execute(f"DROP TABLE {cache}")

    # ===== Run Tracking =====

    def _start_stage(self, stage_name: Union[PipelineStage, str]) -> None:
        """Record start of a processing stage."""
        name = stage_name.value if isinstance(stage_name, PipelineStage) else str(stage_name)
        self.logger.info(
            f"Starting stage: {name}",
            extra={"run_id": self.run_id, "stage": name, "event": "stage_start"},
        )
        self._stage_metrics.append(
            StageMetric(stage_name=name, started_at=datetime.now(timezone.utc).replace(tzinfo=None))
        )
        self._emit_progress({"event": "stage_start", "run_id": self.run_id, "stage": name})

    def _end_stage(self, stage_name: Union[PipelineStage, str], rows_affected: int = 0) -> None:
        """Record end of a processing stage."""
        name = stage_name.value if isinstance(stage_name, PipelineStage) else str(stage_name)
        for metric in reversed(self._stage_metrics):
            if metric.stage_name == name and metric.ended_at is None:
                metric.ended_at = datetime.now(timezone.utc).replace(tzinfo=None)
                metric.rows_affected = rows_affected

                self.logger.info(
                    f"Completed stage: {name}",
                    extra={
                        "run_id": self.run_id,
                        "stage": name,
                        "event": "stage_end",
                        "rows_affected": rows_affected,
                        "duration_seconds": metric.duration_seconds,
                    },
                )
                self._emit_progress(
                    {
                        "event": "stage_end",
                        "run_id": self.run_id,
                        "stage": name,
                        "rows_affected": int(rows_affected or 0),
                        "duration_seconds": round(metric.duration_seconds, 6),
                    }
                )
                break

    def _record_run_start(self, config: RunConfig) -> None:
        """Record run start in history table."""
        # Compute hash of metadata configuration for reproducibility
        config_hash = self._compute_config_hash(record_snapshot=not config.dry_run)

        matching_hash = self._matching_config_hash(config)
        # Record even rejected requests, but never treat a failed/dry run as a baseline.
        previous = (
            self.adapter.query("""
            SELECT matching_config_hash FROM idr_out.run_history
            WHERE status LIKE 'SUCCESS%' AND run_id NOT LIKE 'dry_%'
            ORDER BY started_at DESC, run_id DESC LIMIT 1
        """)
            if config.run_mode == "INCR"
            else []
        )
        # Note: We track dry run via run_id prefix (dry_run_*) instead of a column
        # This ensures compatibility with existing DDL schemas
        self.adapter.execute(f"""
            INSERT INTO idr_out.run_history
            (run_id, run_mode, status, started_at, source_tables_processed, created_at, config_hash, matching_config_hash)
            VALUES ('{self.run_id}', '{config.run_mode}', 'RUNNING',
                    {self._dialect["current_timestamp"]}, {self._sources_verified}, {self._dialect["current_timestamp"]}, '{config_hash}', '{matching_hash}')
        """)

        if config.run_mode == "INCR":
            has_members = bool(
                self.adapter.query_one(
                    "SELECT COUNT(*) FROM idr_out.identity_resolved_membership_current"
                )
            )
            if previous and previous[0].get("matching_config_hash") != matching_hash:
                raise FullRebuildRequired(
                    "Matching configuration changed or the baseline predates engine safeguards. Run with --mode FULL before INCR."
                )
            if has_members and not previous:
                raise FullRebuildRequired(
                    "No verified successful matching baseline. Run with --mode FULL before INCR."
                )

    def _matching_config_hash(self, config):
        from .config import sql_to_config

        # Use the canonical authoring form: NULL/default metadata round-trips and
        # inactive definitions must not invalidate an otherwise identical baseline.
        from .config_extensions import read_extensions
        extensions = read_extensions(self.adapter)
        current = sql_to_config(self.adapter)
        if not current or not current.get("sources"):
            raise FullRebuildRequired(
                "Cannot verify matching configuration; repair the configuration and run with --mode FULL."
            )
        data = {
            key: current.get(key, []) for key in ("sources", "rules", "external_edges", "survivorship")
        }
        if extensions.get("grouped_outputs"):
            data["grouped_outputs"] = extensions["grouped_outputs"]
        # Warehouse scan order is not semantic. Preserve source-priority lists,
        # but sort collections of named definitions, mappings and attributes.
        for key, field_name in (
            ("sources", "id"),
            ("rules", "id"),
            ("external_edges", "id"),
            ("survivorship", "attribute"),
        ):
            data[key] = sorted(data[key], key=lambda item: str(item[field_name]))
        for source in data["sources"]:
            source["identifiers"] = sorted(
                source.get("identifiers", []),
                key=lambda item: (
                    item["type"],
                    item.get("expr", ""),
                    item.get("issuer") or item.get("issuer_expr") or "",
                ),
            )
            source["attributes"] = sorted(
                source.get("attributes", []), key=lambda item: item["name"]
            )
        # Governance changes already have a separate retroactive INCR expansion path.
        # Iteration budgets and blast-radius thresholds do not change match semantics.
        data["execution"] = {"strict": config.strict, "max_group_size": config.max_group_size}
        return (
            "v1:"
            + hashlib.sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()
        )

    def _compute_config_hash(self, record_snapshot: bool = False) -> str:
        """Compute a hash of metadata tables for reproducibility tracking.

        Returns a SHA256 hash of the combined metadata configuration:
        - source_table definitions
        - rule definitions
        - identifier_mapping definitions
        - survivorship_rule definitions
        - attribute_mapping definitions
        """
        try:
            # Query key metadata tables
            sources = self.adapter.query("SELECT * FROM idr_meta.source_table ORDER BY table_id")
            rules = self.adapter.query("SELECT * FROM idr_meta.rule ORDER BY rule_id")
            mappings = self.adapter.query(
                "SELECT * FROM idr_meta.identifier_mapping ORDER BY table_id, identifier_type"
            )
            try:
                survivorship = self.adapter.query(
                    "SELECT * FROM idr_meta.survivorship_rule ORDER BY attribute_name"
                )
            except Exception:
                survivorship = []
            try:
                attr_mappings = self.adapter.query(
                    "SELECT * FROM idr_meta.entity_attribute_mapping ORDER BY table_id, attribute_name"
                )
            except Exception:
                attr_mappings = []

            # Convert to serializable format
            config_data = {
                "sources": sources or [],
                "rules": rules or [],
                "mappings": mappings or [],
                "survivorship": survivorship or [],
                "attribute_mappings": attr_mappings or [],
            }

            # Compute hash
            config_json = json.dumps(config_data, sort_keys=True, default=str)
            config_hash = hashlib.sha256(config_json.encode()).hexdigest()[:16]  # Short hash

            if record_snapshot:
                try:
                    exists = self.adapter.query_one(
                        f"SELECT 1 FROM idr_out.config_snapshot WHERE config_hash = '{config_hash}'"
                    )
                    if not exists:
                        from .config import sql_to_config
                        from .config.sql_helpers import escape_sql_string

                        full_cfg = sql_to_config(self.adapter)
                        d = self.adapter.dialect
                        sources_json = escape_sql_string(
                            json.dumps(full_cfg.get("sources", []), default=str), d
                        )
                        rules_json = escape_sql_string(
                            json.dumps(
                                {
                                    "rules": full_cfg.get("rules", []),
                                    "external_edges": full_cfg.get("external_edges", []),
                                    "exclusions": full_cfg.get("exclusions", []),
                                    "overrides": full_cfg.get("overrides", []),
                                    "lenses": full_cfg.get("lenses", []),
                                    "ai_assistance": full_cfg.get("ai_assistance"),
                                    "evaluation": full_cfg.get("evaluation"),
                                    "grouped_outputs": full_cfg.get("grouped_outputs", []),
                                    "activation_delta": full_cfg.get("activation_delta"),
                                    "use_default_exclusions": bool(
                                        full_cfg.get("use_default_exclusions", False)
                                    ),
                                },
                                default=str,
                            ),
                            d,
                        )
                        mappings_json = escape_sql_string(
                            json.dumps(full_cfg.get("survivorship", []), default=str), d
                        )
                        self.adapter.execute(f"""
                            INSERT INTO idr_out.config_snapshot
                            (config_hash, sources_json, rules_json, mappings_json, created_at)
                            VALUES ('{config_hash}', '{sources_json}', '{rules_json}', '{mappings_json}',
                                    {self._dialect["current_timestamp"]})
                        """)
                except Exception:
                    pass  # Snapshot storage is best-effort

            return config_hash
        except Exception:
            return "unknown"

    def _complete_run(
        self,
        start_time: datetime,
        config: RunConfig,
        entities: int = 0,
        identifiers: int = 0,
        edges: int = 0,
        clusters: int = 0,
        iterations: int = 0,
        status: str = "SUCCESS",
        error: Optional[str] = None,
        error_code: Optional[str] = None,
    ) -> RunResult:
        """Record run completion and return result."""
        duration = (datetime.now(timezone.utc).replace(tzinfo=None) - start_time).total_seconds()

        # Escape strings for SQL
        status_safe = status.replace("'", "''")
        # Replace single quotes with double quotes to avoid SQL syntax issues with escaping
        self.logger.info(
            f"Run finished with status: {status}",
            extra={
                "run_id": self.run_id,
                "event": "run_complete",
                "status": status,
                "duration_seconds": duration,
                "entities": entities,
                "clusters": clusters,
                "error": error,
            },
        )

        # Update run history
        raw_warnings_json = json.dumps(self._warnings or [])
        if self.adapter.dialect == "bigquery":
            error_safe = (
                (error or "")
                .replace("\\", "\\\\")
                .replace("'", "\\'")
                .replace("\r", "")
                .replace("\n", "\\n")
            )
            warnings_json = (
                raw_warnings_json.replace("\\", "\\\\")
                .replace("'", "\\'")
                .replace("\r", "")
                .replace("\n", "\\n")
            )
        else:
            error_safe = (error or "").replace("'", '"').replace("\n", "\\n").replace("\r", "")
            warnings_json = raw_warnings_json.replace("'", "''")
        error_clause = f", error_message = '{error_safe}'" if error else ""

        try:
            self.adapter.execute(f"""
                UPDATE idr_out.run_history SET
                    status = '{status_safe}',
                    duration_seconds = {int(duration)},
                    duration_seconds_precise = {duration},
                    ended_at = {self._dialect["current_timestamp"]},
                    source_tables_processed = {getattr(self, "_sources_verified", 0)},
                    clusters_changed = {getattr(self, "_clusters_changed", 0)},
                    entities_processed = {entities},
                    edges_created = {edges},
                    clusters_impacted = {clusters},
                    lp_iterations = {iterations},
                    warnings = '{warnings_json}'
                    {error_clause}
                WHERE run_id = '{self.run_id}'
            """)
        except Exception:
            # Fallback if 'warnings' column does not exist on older schema
            self.adapter.execute(f"""
                UPDATE idr_out.run_history SET
                    status = '{status_safe}',
                    duration_seconds = {int(duration)},
                    duration_seconds_precise = {duration},
                    ended_at = {self._dialect["current_timestamp"]},
                    source_tables_processed = {getattr(self, "_sources_verified", 0)},
                    clusters_changed = {getattr(self, "_clusters_changed", 0)},
                    entities_processed = {entities},
                    edges_created = {edges},
                    clusters_impacted = {clusters},
                    lp_iterations = {iterations}
                    {error_clause}
                WHERE run_id = '{self.run_id}'
            """)

        # Record stage metrics
        for idx, metric in enumerate(self._stage_metrics):
            self.adapter.execute(f"""
                INSERT INTO idr_out.stage_metrics
                (run_id, stage_name, stage_order, started_at, ended_at, duration_seconds, duration_seconds_precise, rows_out)
                VALUES ('{self.run_id}', '{metric.stage_name}', {idx + 1},
                        TIMESTAMP '{metric.started_at.strftime("%Y-%m-%d %H:%M:%S")}',
                        TIMESTAMP '{(metric.ended_at or metric.started_at).strftime("%Y-%m-%d %H:%M:%S")}',
                        {int(metric.duration_seconds)}, {metric.duration_seconds}, {metric.rows_affected})
            """)

        self._emit_progress(
            {
                "event": "run_complete",
                "run_id": self.run_id,
                "status": status,
                "duration_seconds": round(duration, 6),
                "entities": entities,
                "edges": edges,
                "clusters": clusters,
                "iterations": iterations,
                "error": error,
            }
        )

        if not config.dry_run and os.environ.get("IDR_WEBHOOK_URL", "").strip():
            from idr_core.webhooks import emit_webhook_event

            event_name = "run.completed" if status == "SUCCESS" else "run.failed"
            emit_webhook_event(
                event_name,
                {
                    "run_id": self.run_id,
                    "run_mode": config.run_mode,
                    "status": status,
                    "duration_seconds": round(duration, 2),
                    "entities_processed": entities,
                    "edges_created": edges,
                    "clusters_impacted": clusters,
                    "lp_iterations": iterations,
                    "error": error,
                },
            )
            if status == "SUCCESS":
                try:
                    if self.adapter.table_exists("idr_out.skipped_identifier_groups"):
                        skipped = (
                            self.adapter.query_one(
                                f"SELECT COUNT(*) FROM idr_out.skipped_identifier_groups WHERE run_id = '{self.run_id}'"
                            )
                            or 0
                        )
                        threshold = int(os.environ.get("IDR_WEBHOOK_SKIPPED_THRESHOLD", "5"))
                        if skipped >= threshold > 0:
                            emit_webhook_event(
                                "guardrail.skipped_groups_spike",
                                {
                                    "run_id": self.run_id,
                                    "skipped_groups": int(skipped),
                                    "threshold": threshold,
                                },
                            )
                    if self.adapter.table_exists("idr_out.resolved_id_crosswalk"):
                        cw_changes = (
                            self.adapter.query_one(
                                f"SELECT COUNT(*) FROM idr_out.resolved_id_crosswalk WHERE run_id = '{self.run_id}'"
                            )
                            or 0
                        )
                        if cw_changes > 0:
                            emit_webhook_event(
                                "crosswalk.cluster_changes",
                                {
                                    "run_id": self.run_id,
                                    "changes_count": int(cw_changes),
                                },
                            )
                except Exception:
                    pass

        if not config.dry_run and status == "SUCCESS":
            from .realtime.sync import maybe_sync_realtime_after_run
            maybe_sync_realtime_after_run(self.adapter, self.run_id)
        return RunResult(
            run_id=self.run_id,
            status=status,
            entities_processed=entities,
            identifiers_extracted=identifiers,
            edges_created=edges,
            clusters_impacted=clusters,
            clusters_resolved=clusters,
            grouped_output_counts=getattr(self, "_grouped_output_counts", {}),
            activation_delta_summary=getattr(self, "_activation_delta_summary", {}),
            clusters_changed=getattr(self, "_clusters_changed", 0),
            source_tables_processed=getattr(self, "_sources_verified", 0),
            lp_iterations=iterations,
            duration_seconds=duration,
            warnings=self._warnings,
            error=error,
            error_code=error_code,
        )
