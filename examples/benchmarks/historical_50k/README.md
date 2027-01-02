# Splink `historical_50k` Benchmark Suite

Reproducible single-source deduplication benchmark on Splink's canonical **`historical_50k`** dataset (~50,578 Wikidata-derived records across ~5,156 true individuals, **zero unique IDs**, skewed cluster sizes up to 30–50+ records).

## What It Tests
- First-class **`COMPOSITE_EXACT` (`AND`)** rules with `confidence_weight`
- **Splink 4/5 EM** probabilistic linkage via `external_edges` + native clustering parity check
- **`min_score` sweep** (`0.75`–`0.99`) and **`max_degree` ablation** (`10`, `25`, `50`, `unlimited`)
- Pure-SQL zero-PII **FP/FN error anatomy**
- **Golden Layer v2**, **Multi-Lens**, **`idr_context`**, and optional **50k SQLite WAL real-time `ServingStore`** latency check

## Official Run (Splink 5 EM)

```bash
uv run --with splink --with pyarrow --with pandas --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/historical_50k/run_benchmark.py \
  --matcher splink --sweep --max-degree-sweep --bench-realtime --json
```

## Offline CI Run (Zero Extra Dependencies)

```bash
python examples/benchmarks/historical_50k/run_benchmark.py \
  --synthetic-entities 120 --matcher duckdb --sweep --max-degree-sweep --bench-realtime --json
```

See [docs/benchmarks.md](../../../docs/benchmarks.md) for published results.
