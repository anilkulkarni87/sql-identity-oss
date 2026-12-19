"""Offline CI verification test for the 1M+ NCVR temporal scale benchmark example."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_SCRIPT = REPO_ROOT / "examples" / "benchmarks" / "ncvr_scale" / "run_benchmark.py"


def _load_ncvr_module():
    spec = importlib.util.spec_from_file_location("ncvr_scale_benchmark", EXAMPLE_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.e2e
def test_ncvr_scale_benchmark_end_to_end():
    mod = _load_ncvr_module()
    report = mod.run_ncvr_benchmark(
        synthetic_voters=250,
        seed=42,
        matcher="duckdb",
        min_score=0.90,
        sweep_thresholds=[0.85, 0.90, 0.95],
    )

    assert report["total_records"] >= 400
    assert report["candidate_pairs_scored"] > 0

    modes = report["modes"]
    det = modes["deterministic_only"]
    hyb = modes["hybrid"]
    assert hyb["recall"] > det["recall"]
    assert hyb["f1"] > det["f1"]

    err = report["error_anatomy"]
    fp_b = err["fp_breakdown"]
    fn_b = err["fn_breakdown"]
    assert (
        fp_b["deterministic_exact_fp"] + fp_b["splink_direct_fp"] + fp_b["transitive_chain_fp"]
        == err["fp_pairs_total"]
        == hyb["fp_pairs"]
    )
    assert (
        fn_b["below_threshold_fn"] + fn_b["degree_capped_fn"] + fn_b["unblocked_or_below_0_50_fn"]
        == err["fn_pairs_total"]
        == hyb["fn_pairs"]
    )

    gl2 = report["golden_layer_v2"]
    assert gl2["golden_profiles_rows"] > 0
    assert gl2["provenance_rows"] > 0
    assert gl2["quality_rows"] == gl2["golden_profiles_rows"]
    assert gl2["strict_lens_exists"] is True
    assert gl2["hybrid_lens_exists"] is True

    ctx = report["idr_context"]
    assert ctx["policy_valid"] is True
    assert ctx["kb_hit_count"] >= 1
    for pii_col in ("first_name", "last_name", "res_street_address", "zip_code"):
        assert pii_col not in ctx["allowed_columns"]
