# 1M+ Scale Real-World Temporal Benchmark: North Carolina Voter Registration (NCVR)

Links two official North Carolina State Board of Elections (NCSBE) snapshots (`VR_Snapshot_20201103.zip` vs. current `ncvoter_Statewide.zip`) across a full multi-county cohort (`GUILFORD,FORSYTH`, **1M+ real active/inactive voter records**):

- **Real-world noise:** 6 years of address/ZIP moves, marriage surname changes, age-to-birth-year rounding, typos, and hard household negatives (family members sharing surname + street address).
- **Zero label leakage:** Official persistent `ncid` is stored strictly in `raw.ncvr_truth` and never exposed to deterministic rules or Splink.
- **Zero-PII output:** Script emits strictly aggregate metrics (Precision, Recall, F1, TP/FP/FN, stage timings, error counts) and never prints or commits any voter row.
- **1M+ engineering:** Streams ZIPs in 50K-row chunks (handling UTF-16LE BOM for 2020 vs. latin-1 for current), shares a disk-backed DuckDB connection with Splink 5 (zero full-table pandas copies), uses compound blocking rules, and evaluates contingency + error anatomy purely in DuckDB SQL.

## Official 1M+ Run (Splink 4/5 EM + Disk-Backed DuckDB)

Default operating point: `min_score=0.98`, `max_degree=5` (`--sweep` evaluates `0.90, 0.95, 0.98, 0.99, 0.999`).

```bash
uv run --with splink --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/ncvr_scale/run_benchmark.py \
  --download-ncvr --ncvr-dir /tmp/idr_ncvr --db /tmp/idr_ncvr/ncvr_bench.duckdb \
  --matcher splink --sweep --json
```

## Offline CI Run (Zero Extra Dependencies)

```bash
python examples/benchmarks/ncvr_scale/run_benchmark.py --synthetic-voters 250 --matcher duckdb --sweep --json
```

See [docs/benchmarks.md](../../../docs/benchmarks.md) for measured results, threshold sweeps, stage timings, and error anatomy.
