"""
YAML-native pre-commit blast-radius circuit breakers.

Evaluates topological safety thresholds against `idr_work.lp_labels` and the pre-Stage-8
backup (`idr_work._backup_identity_resolved_membership_current`) BEFORE mutating any
`idr_out.*_current` table. Zero-overhead no-op when disabled or unset.
"""

from __future__ import annotations

from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field

from .config_extensions import read_extensions
from .exceptions import CircuitBreakerTripped


class CircuitBreakerConfig(BaseModel):
    """Safety thresholds persisted under `circuit_breakers` in `idr_meta.config_extension`."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    max_moved_entities_pct: Optional[float] = Field(default=None, gt=0.0, le=100.0)
    max_cluster_delta_pct: Optional[float] = Field(default=None, gt=0.0, le=100.0)
    max_cluster_size: Optional[int] = Field(default=None, ge=2)
    max_singleton_rate_delta_pct: Optional[float] = Field(default=None, gt=0.0, le=100.0)

    def has_any_threshold(self) -> bool:
        return self.enabled and any(
            v is not None
            for v in (
                self.max_moved_entities_pct,
                self.max_cluster_delta_pct,
                self.max_cluster_size,
                self.max_singleton_rate_delta_pct,
            )
        )


def validate_circuit_breakers(raw: Any) -> CircuitBreakerConfig:
    """Validate the top-level `circuit_breakers` config block."""
    if not isinstance(raw, dict):
        raise ValueError("Config 'circuit_breakers' must be a mapping")
    return CircuitBreakerConfig.model_validate(raw)


def resolve_circuit_breakers(adapter: Any, run_config: Any = None) -> CircuitBreakerConfig:
    """Merge persisted YAML `circuit_breakers` with explicit `RunConfig` overrides."""
    extensions = read_extensions(adapter)
    raw_ext = extensions.get("circuit_breakers")
    if isinstance(raw_ext, dict):
        cfg = CircuitBreakerConfig.model_validate(raw_ext)
    else:
        cfg = CircuitBreakerConfig()

    if run_config is not None:
        cli_moved = getattr(run_config, "max_moved_entities_pct", None)
        cli_delta = getattr(run_config, "max_cluster_delta_pct", None)
        if cli_moved is not None:
            cfg = cfg.model_copy(update={"max_moved_entities_pct": float(cli_moved), "enabled": True})
        if cli_delta is not None:
            cfg = cfg.model_copy(update={"max_cluster_delta_pct": float(cli_delta), "enabled": True})

    return cfg


def _singleton_rate_pct(adapter: Any, table_fqn: str, id_col: str) -> Optional[float]:
    total_clusters = int(
        adapter.query_one(f"SELECT COUNT(DISTINCT {id_col}) FROM {table_fqn}") or 0
    )
    if total_clusters <= 0:
        return None
    singletons = int(
        adapter.query_one(
            f"SELECT COUNT(*) FROM ("
            f"SELECT {id_col} FROM {table_fqn} GROUP BY {id_col} HAVING COUNT(*) = 1"
            f") t"
        )
        or 0
    )
    return (singletons / total_clusters) * 100.0


def evaluate_circuit_breakers(
    adapter: Any,
    run_config: Any,
    snapshots: Dict[str, bool],
) -> None:
    """
    Evaluate all active pre-commit circuit breakers against `idr_work.lp_labels`.

    Raises `CircuitBreakerTripped` (subclass of `EngineSafeguardError` / `RuntimeError`)
    before any `idr_out.*_current` table is modified.
    """
    cb = resolve_circuit_breakers(adapter, run_config)
    if not cb.has_any_threshold():
        return

    has_prev_mem = bool(snapshots.get("identity_resolved_membership_current"))

    # 1. max_moved_entities_pct
    if cb.max_moved_entities_pct is not None and has_prev_mem:
        prev_total = int(
            adapter.query_one(
                "SELECT COUNT(*) FROM idr_work._backup_identity_resolved_membership_current"
            )
            or 0
        )
        if prev_total > 0:
            moved_cnt = int(
                adapter.query_one("""
                    SELECT COUNT(*)
                    FROM idr_work.lp_labels lp
                    JOIN idr_work._backup_identity_resolved_membership_current m
                      ON lp.entity_key = m.entity_key
                    WHERE lp.label != m.resolved_id
                """)
                or 0
            )
            moved_pct = (moved_cnt / prev_total) * 100.0
            if moved_pct > float(cb.max_moved_entities_pct):
                raise CircuitBreakerTripped(
                    f"Blast-radius circuit breaker triggered: moved_entities={moved_cnt:,}/{prev_total:,} "
                    f"({moved_pct:.2f}%) exceeds max_moved_entities_pct={float(cb.max_moved_entities_pct):.2f}%"
                )

    # 2. max_cluster_delta_pct
    if cb.max_cluster_delta_pct is not None and has_prev_mem:
        run_mode = str(getattr(run_config, "run_mode", "FULL")).upper() if run_config else "FULL"
        if run_mode == "INCR":
            prev_clusters = int(
                adapter.query_one("""
                    SELECT COUNT(DISTINCT m.resolved_id)
                    FROM idr_work._backup_identity_resolved_membership_current m
                    JOIN idr_work.lp_labels lp ON lp.entity_key = m.entity_key
                """)
                or 0
            )
        elif snapshots.get("identity_clusters_current"):
            prev_clusters = int(
                adapter.query_one("SELECT COUNT(*) FROM idr_work._backup_identity_clusters_current")
                or 0
            )
        else:
            prev_clusters = int(
                adapter.query_one(
                    "SELECT COUNT(DISTINCT resolved_id) "
                    "FROM idr_work._backup_identity_resolved_membership_current"
                )
                or 0
            )

        if prev_clusters > 0:
            proposed_clusters = int(
                adapter.query_one("SELECT COUNT(DISTINCT label) FROM idr_work.lp_labels") or 0
            )
            delta = proposed_clusters - prev_clusters
            cluster_delta_pct = (abs(delta) / prev_clusters) * 100.0
            if cluster_delta_pct > float(cb.max_cluster_delta_pct):
                raise CircuitBreakerTripped(
                    f"Blast-radius circuit breaker triggered: cluster_delta={delta:+d} "
                    f"({cluster_delta_pct:.2f}%) exceeds max_cluster_delta_pct={float(cb.max_cluster_delta_pct):.2f}%"
                )

    # 3. max_cluster_size (catches snowball/mega-cluster regressions even on first run)
    if cb.max_cluster_size is not None:
        max_sz = int(
            adapter.query_one(
                "SELECT MAX(cnt) FROM (SELECT COUNT(*) AS cnt FROM idr_work.lp_labels GROUP BY label) t"
            )
            or 0
        )
        if max_sz > int(cb.max_cluster_size):
            raise CircuitBreakerTripped(
                f"Blast-radius circuit breaker triggered: max_cluster_size={max_sz:,} "
                f"exceeds configured max_cluster_size={int(cb.max_cluster_size):,}"
            )

    # 4. max_singleton_rate_delta_pct
    if cb.max_singleton_rate_delta_pct is not None and has_prev_mem:
        old_rate = _singleton_rate_pct(
            adapter, "idr_work._backup_identity_resolved_membership_current", "resolved_id"
        )
        new_rate = _singleton_rate_pct(adapter, "idr_work.lp_labels", "label")
        if old_rate is not None and new_rate is not None:
            rate_delta = abs(new_rate - old_rate)
            if rate_delta > float(cb.max_singleton_rate_delta_pct):
                raise CircuitBreakerTripped(
                    f"Blast-radius circuit breaker triggered: singleton_rate_delta={new_rate - old_rate:+.2f}% "
                    f"({old_rate:.2f}% -> {new_rate:.2f}%) exceeds "
                    f"max_singleton_rate_delta_pct={float(cb.max_singleton_rate_delta_pct):.2f}%"
                )
