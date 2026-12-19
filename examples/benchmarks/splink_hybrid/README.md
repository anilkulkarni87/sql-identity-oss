# FEBRL3 & FEBRL4 Hybrid Benchmark Suite: Deterministic SQL + Splink + Golden Layer v2 + `idr_context`

Reproducible benchmark suite comparing:
1. **Deterministic SQL only (`--strict`)** — `SSN` + `NAME_DOB_ZIP` exact rules (or `NAME_DOB_ZIP` only with `--no-ssn`).
2. **Probabilistic only (`external_edges`)** — scored pairs from Splink 4/5 EM (or DuckDB SQL Fellegi–Sunter fallback).
3. **Splink native clustering parity check** — `linker.clustering.cluster_pairwise_predictions_at_threshold()` compared directly against warehouse SQL Label Propagation.
4. **Hybrid (`sql-identity-oss` + `external_edges`)** — deterministic SQL + probabilistic edges with `min_score` threshold sweeps (`0.70`–`0.95`), exact zero-PII FP/FN error anatomy, Multi-Lens views, Golden Layer v2 provenance/quality, and `idr_context` (`policy bootstrap` + k-anonymized `metrics query`).

## Full Official Suite (FEBRL4 & FEBRL3 + Splink 4/5 EM)

Supports both Splink 4 and Splink 5 without adding ML dependencies to the core package.

```bash
# Run the full suite: FEBRL4 (w/ & w/o SSN), FEBRL3 dedup (w/ & w/o SSN), sweeps, parity, error anatomy
uv run --with splink --with recordlinkage --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset suite --matcher splink --json

# Direct official CSV download without recordlinkage (cached in temp dir)
uv run --with splink --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl3 --download-febrl --matcher splink --json

# Targeted run with demographic-only ablation and threshold sweep
uv run --with splink --with recordlinkage --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl4 --no-ssn --sweep --matcher splink --json
```

## Quick Offline Run (Zero Extra Dependencies)

```bash
python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl4 --n-entities 5000 --sweep --json
python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl3 --n-entities 2000 --json
```

See [docs/benchmarks.md](../../../docs/benchmarks.md) for measured results, threshold sweeps, error anatomy, and methodology.
