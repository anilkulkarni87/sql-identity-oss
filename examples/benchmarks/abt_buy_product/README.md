# Magellan `Abt-Buy` Product Benchmark (`entity_kind: product` + Unsupervised TF-IDF `external_edges`)

Demonstrates that `sql-identity-oss` is both **domain-neutral** (`entity_kind: product`) and **matcher-agnostic** (`external_edges` ingesting unsupervised word+character TF-IDF cosine similarity instead of Splink):

1. **Deterministic SKU SQL (`--strict`)** — `R_BRAND_SKU` using first-class `issuer` scoping (`issuer: brand` on `SKU_TOKEN`) so cross-brand model collisions (e.g., Nikon `S550` vs. Sony `S550`) never merge.
2. **Text Similarity only (`external_edges`)** — unsupervised `scikit-learn` name-only `0.55 * word(1,2) + 0.45 * char_wb(3,5)` TF-IDF cosine similarity with top-1-per-side pruning (avoids Buy.com's 40.4% missing `description` column).
3. **Hybrid (`R_BRAND_SKU` + Text Similarity)** — combines both at `min_score=0.50`, `max_degree=3` with threshold sweeps (`0.35`–`0.65`), zero-PII error anatomy, Multi-Lens (`strict_sku` vs. `hybrid_text_sim`), Golden Layer v2 provenance/quality, and `idr_context` k-anonymized `price_band` metrics (`model_token` auto-shielded).

## Official Run (`Abt-Buy` + `scikit-learn` TF-IDF)

```bash
uv run --with scikit-learn --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/abt_buy_product/run_benchmark.py --download-abt-buy --matcher tfidf --sweep --json
```

Or pass local CSVs (`Abt.csv`, `Buy.csv`, `abt_buy_perfectMapping.csv`):

```bash
python examples/benchmarks/abt_buy_product/run_benchmark.py \
  --abt-buy-dir /path/to/abt_buy --matcher tfidf --sweep --json
```

## Offline CI Run (Zero Extra Dependencies)

```bash
python examples/benchmarks/abt_buy_product/run_benchmark.py --n-products 250 --sweep --json
```

See [docs/benchmarks.md](../../../docs/benchmarks.md) for measured results, threshold sweeps, and error anatomy.
