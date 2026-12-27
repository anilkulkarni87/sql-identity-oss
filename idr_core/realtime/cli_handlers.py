"""CLI handlers for `idr realtime {sync, resolve, status, flush, benchmark}`."""

from __future__ import annotations

import json
import os
from typing import Any, Callable, Dict, List

from .config import resolve_realtime_config
from .engine import RealtimeIdentityEngine, run_realtime_benchmark


def _parse_kv_pairs(pairs: List[str], flag: str, multi: bool = False) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for raw in pairs or []:
        if "=" not in raw:
            raise ValueError(f"Invalid {flag} '{raw}': expected TYPE=VALUE format")
        k, v = raw.split("=", 1)
        key = k.strip().upper()
        val = v.strip()
        if multi:
            if key in out:
                existing = out[key]
                out[key] = [*existing, val] if isinstance(existing, list) else [existing, val]
            else:
                out[key] = val
        else:
            out[key] = val
    return out


def handle_realtime(args: Any, get_adapter_fn: Callable[[Any], Any]) -> int:
    """Dispatch `idr realtime` subcommands."""
    cmd = getattr(args, "realtime_cmd", None)

    if cmd == "benchmark":
        adapter = None
        has_conn_flag = any(
            [
                getattr(args, "db", None),
                getattr(args, "project", None),
                getattr(args, "platform", None),
                os.environ.get("IDR_PLATFORM"),
                os.environ.get("IDR_DATABASE"),
            ]
        )
        if has_conn_flag:
            adapter = get_adapter_fn(args)
        try:
            metrics = run_realtime_benchmark(
                adapter=adapter,
                events=getattr(args, "events", 1000),
                verify_parity=bool(getattr(args, "verify_parity", False)),
            )
            print(f"\n{'=' * 60}")
            print("  IDR Realtime Serving Store Benchmark")
            print(f"{'=' * 60}")
            print(f"  Events Simulated: {metrics['events_executed']:,}")
            print(f"  Total Duration:   {metrics['total_duration_ms']:.2f} ms")
            print(f"  Throughput:       {metrics['throughput_eps']:,.1f} lookups/sec")
            print(f"  p50 Latency:      {metrics['p50_latency_ms']:.3f} ms")
            print(f"  p95 Latency:      {metrics['p95_latency_ms']:.3f} ms")
            print(f"  p99 Latency:      {metrics['p99_latency_ms']:.3f} ms")
            if metrics.get("parity_verified") is not None:
                lbl = (
                    "PASS (0 mismatches)"
                    if metrics["parity_verified"]
                    else f"FAIL ({metrics['parity_mismatches']} mismatches)"
                )
                print(f"  Hot/Cold Parity:  {lbl}")
            print(f"{'=' * 60}\n")
            return 0 if metrics.get("parity_verified") is not False else 1
        finally:
            if adapter is not None:
                adapter.close()

    adapter = get_adapter_fn(args)
    try:
        cfg = resolve_realtime_config(adapter)
        if cmd == "status":
            if not cfg.enabled:
                print(json.dumps({"enabled": False, "config": cfg.redacted_dict()}, indent=2))
                return 0
            engine = RealtimeIdentityEngine(adapter=adapter, config=cfg)
            try:
                print(json.dumps(engine.get_status(), indent=2, default=str))
                return 0
            finally:
                engine.close()

        if not cfg.enabled:
            print(
                "Real-time resolution is disabled. Enable it via realtime.enabled=true in config "
                "or IDR_REALTIME_ENABLED=1."
            )
            return 1

        engine = RealtimeIdentityEngine(adapter=adapter, config=cfg)
        try:
            if cmd == "sync":
                res = engine.sync(full=bool(getattr(args, "full", False)))
                print(json.dumps(res, indent=2, default=str))
                return 0

            if cmd == "flush":
                res = engine.flush()
                print(json.dumps(res, indent=2, default=str))
                return 0

            if cmd == "resolve":
                id_map = _parse_kv_pairs(getattr(args, "identifiers", []), "--id", multi=True)
                issuer_map = _parse_kv_pairs(getattr(args, "issuers", []), "--issuer", multi=False)
                res = engine.resolve(
                    entity_key=args.entity_key,
                    identifiers=id_map,
                    entity_kind=getattr(args, "entity_kind", None),
                    issuers=issuer_map or None,
                    update_index=not bool(getattr(args, "read_only", False)),
                )
                print(json.dumps(res.to_dict(), indent=2, default=str))
                return 0
        finally:
            engine.close()
    finally:
        adapter.close()
    return 0
