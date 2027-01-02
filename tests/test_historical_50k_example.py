"""Offline CI verification test for the Splink `historical_50k` benchmark example."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_SCRIPT = REPO_ROOT / "examples" / "benchmarks" / "historical_50k" / "run_benchmark.py"


def _load_benchmark_module():
    spec = importlib.util.spec_from_file_location("historical_50k_bench", EXAMPLE_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.e2e
def test_historical_50k_offline_benchmark_end_to_end():
    mod = _load_benchmark_module()
    report = mod.run_historical_50k_benchmark(
        synthetic_entities=120,
        seed=42,
        matcher="duckdb",
        min_score=0.85,
        max_degree=50,
        sweep_thresholds=[0.75, 0.85, 0.95],
        max_degree_values=[5, 25, None],
        bench_realtime=True,
    )

    assert report["dataset_source"] == "synthetic_historical_50k_120"
    assert report["link_mode"] == "dedupe_only"
    assert report["total_records"] > 200
    assert report["candidate_pairs_scored"] > 0

    modes = report["modes"]
    det = modes["deterministic_only"]
    prob = modes["probabilistic_only"]
    hyb = modes["hybrid"]
    for res in (det, prob, hyb):
        assert 0.0 <= res["precision"] <= 1.0
        assert 0.0 <= res["recall"] <= 1.0
        assert 0.0 <= res["f1"] <= 1.0
        assert res["lp_iterations"] >= 1

    # Hybrid should recover at least as much recall as deterministic composite-only rules
    assert hyb["recall"] >= det["recall"]

    # Error anatomy exact conservation
    err = report["error_anatomy"]
    fp_b = err["fp_breakdown"]
    fn_b = err["fn_breakdown"]
    assert (
        fp_b["deterministic_exact_fp"]
        + fp_b["splink_direct_fp"]
        + fp_b["transitive_chain_fp"]
        == err["fp_pairs_total"]
        == hyb["fp_pairs"]
    )
    assert (
        fn_b["below_threshold_fn"]
        + fn_b["degree_capped_fn"]
        + fn_b["unblocked_or_below_0_50_fn"]
        == err["fn_pairs_total"]
        == hyb["fn_pairs"]
    )

    # Threshold sweep & max_degree ablation shapes
    assert [row["min_score"] for row in report["threshold_sweep"]] == [0.75, 0.85, 0.95]
    assert [row["max_degree"] for row in report["max_degree_sweep"]] == [5, 25, None]

    # Golden Layer v2 + Multi-Lens
    gl2 = report["golden_layer_v2"]
    assert gl2["golden_profiles_rows"] > 0
    assert gl2["provenance_rows"] > 0
    assert gl2["quality_rows"] == gl2["golden_profiles_rows"]
    assert gl2["strict_lens_exists"] is True
    assert gl2["hybrid_lens_exists"] is True

    # idr_context PII auto-shielding
    ctx = report["idr_context"]
    assert ctx["kb_hit_count"] >= 1
    assert ctx["policy_valid"] is True
    assert 0 < ctx["metrics_total_entities"] <= gl2["golden_profiles_rows"]
    assert ctx["suppressed_buckets"] >= 0
    for pii_col in ("first_name", "surname", "dob", "postcode_fake"):
        assert pii_col not in ctx["allowed_columns"]

    # Realtime SQLite WAL serving store benchmark
    rt = report["realtime_sqlite_wal"]
    assert rt is not None
    assert rt["memberships_synced"] == report["total_records"]
    assert rt["throughput_rps"] > 0
    assert rt["p50_ms"] >= 0.0
    assert rt["p95_ms"] >= rt["p50_ms"]

    md = mod.format_markdown_summary(report)
    assert "Deterministic SQL" in md
    assert "Hybrid" in md
