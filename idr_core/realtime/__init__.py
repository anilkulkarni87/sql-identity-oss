"""Opt-in scalable real-time single-entity resolution and hot overlay package."""

from .config import RealtimeConfig, resolve_realtime_config
from .engine import RealtimeIdentityEngine, RealtimeResolveResult, run_realtime_benchmark
from .store import (
    ClusterRecord,
    MembershipRecord,
    ProvisionalEvent,
    ServingStore,
    create_serving_store,
)
from .sync import WarehouseSyncer, maybe_evict_realtime_rtbf, maybe_sync_realtime_after_run

__all__ = [
    "ClusterRecord",
    "MembershipRecord",
    "ProvisionalEvent",
    "RealtimeConfig",
    "RealtimeIdentityEngine",
    "RealtimeResolveResult",
    "ServingStore",
    "WarehouseSyncer",
    "create_serving_store",
    "maybe_evict_realtime_rtbf",
    "maybe_sync_realtime_after_run",
    "resolve_realtime_config",
    "run_realtime_benchmark",
]
