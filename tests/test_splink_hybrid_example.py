"""CI verification test for the FEBRL4 Splink hybrid benchmark example."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_SCRIPT = REPO_ROOT / "examples" / "benchmarks" / "splink_hybrid" / "run_benchmark.py"


def _load_benchmark_module():
    spec = importlib.util.spec_from_file_location("febrl4_splink_hybrid", EXAMPLE_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.e2e
def test_febrl4_splink_hybrid_benchmark_end_to_end():
    mod = _load_benchmark_module()
    report = mod.run_febrl4_benchmark(n_entities=250, seed=42, matcher="auto")

    assert report["total_records"] == 500
    assert report["candidate_pairs_scored"] > 0

    modes = report["modes"]
    det = modes["deterministic_only"]
    prob = modes["probabilistic_only"]
    hyb = modes["hybrid"]

    for res in (det, prob, hyb):
        assert res["precision"] is not None
        assert res["recall"] is not None
        assert res["f1"] is not None

    # Hybrid lifts recall and F1 substantially over deterministic-only while staying high precision
    assert hyb["recall"] > det["recall"]
    assert hyb["f1"] > det["f1"]
    assert hyb["precision"] >= 0.95
    assert prob["precision"] >= 0.95

    # Golden Layer v2 + Multi-Lens materialized cleanly
    gl2 = report["golden_layer_v2"]
    assert gl2["golden_profiles_rows"] > 0
    assert gl2["provenance_rows"] > 0
    assert gl2["quality_rows"] == gl2["golden_profiles_rows"]
    assert gl2["strict_lens_exists"] is True
    assert gl2["hybrid_lens_exists"] is True

    # idr_context end-to-end checks on top of hybrid Golden Profiles
    ctx = report["idr_context"]
    assert ctx["kb_hit_count"] >= 1
    assert ctx["policy_valid"] is True
    assert ctx["metrics_total_entities"] == gl2["golden_profiles_rows"]
    assert ctx["k_anonymity_floor"] == 10
    for pii_col in ("given_name", "surname", "date_of_birth"):
        assert pii_col not in ctx["allowed_columns"]

    # Markdown formatter produces clean table
    md = mod.format_markdown_summary(report)
    assert "Deterministic SQL" in md
    assert "Hybrid (Deterministic + Probabilistic)" in md


@pytest.mark.e2e
def test_febrl4_no_ssn_ablation_and_threshold_sweep():
    mod = _load_benchmark_module()
    report = mod.run_febrl4_benchmark(
        n_entities=250,
        seed=42,
        matcher="auto",
        demographic_only=True,
        sweep_thresholds=[0.75, 0.85, 0.95],
    )

    assert report["demographic_only"] is True
    det = report["modes"]["deterministic_only"]
    hyb = report["modes"]["hybrid"]
    assert hyb["recall"] > det["recall"]
    assert hyb["f1"] > det["f1"]

    sweep = report["threshold_sweep"]
    assert [row["min_score"] for row in sweep] == [0.75, 0.85, 0.95]
    for row in sweep:
        assert "probabilistic_only" in row and "hybrid" in row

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


@pytest.mark.e2e
def test_febrl3_multi_duplicate_dedup_end_to_end():
    mod = _load_benchmark_module()
    report = mod.run_febrl3_benchmark(n_entities=120, seed=42, matcher="auto")

    assert report["link_mode"] == "dedupe_only"
    assert report["total_records"] > 200
    assert report["error_anatomy"]["max_true_cluster_size"] > 2

    det = report["modes"]["deterministic_only"]
    hyb = report["modes"]["hybrid"]
    assert hyb["recall"] >= det["recall"]
    assert hyb["f1"] >= det["f1"]

    gl2 = report["golden_layer_v2"]
    assert gl2["golden_profiles_rows"] > 0
    assert gl2["quality_rows"] == gl2["golden_profiles_rows"]
    assert gl2["strict_lens_exists"] is True
    assert gl2["hybrid_lens_exists"] is True
    assert report["idr_context"]["policy_valid"] is True


@pytest.mark.unit
def test_run_full_suite_passes_sweep_thresholds_to_all_four_cases(monkeypatch):
    mod = _load_benchmark_module()

    def _stub(**kwargs):
        return {
            "received_sweep": kwargs.get("sweep_thresholds"),
            "demographic_only": kwargs.get("demographic_only"),
        }

    monkeypatch.setattr(mod, "run_febrl4_benchmark", _stub)
    monkeypatch.setattr(mod, "run_febrl3_benchmark", _stub)

    res = mod.run_full_suite()
    expected_keys = {
        "febrl4_full",
        "febrl4_demographic_only",
        "febrl3_full",
        "febrl3_demographic_only",
    }
    assert set(res.keys()) == expected_keys
    expected_sweep = list(mod.DEFAULT_SWEEP_THRESHOLDS)
    for case_name, payload in res.items():
        assert payload["received_sweep"] == expected_sweep, f"{case_name} missing sweep_thresholds"
