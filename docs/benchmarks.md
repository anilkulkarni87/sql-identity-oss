# Benchmarks: Accuracy & Multi-Warehouse Performance

`sql-identity-resolution` publishes two complementary benchmark suites:
1. **Official FEBRL3 & FEBRL4 Hybrid Accuracy Suite** — comparing Deterministic SQL, Probabilistic Linkage (`external_edges`), **Splink native clustering parity**, and Hybrid reconciliation across 1:1 linkage (with & without SSN), multi-duplicate deduplication (cluster sizes up to 6), threshold sweeps (`0.70`–`0.95`), and exact zero-PII FP/FN error anatomy.
2. **6.3M-Entity Multi-Warehouse Runtime Benchmark** — measuring end-to-end scale across DuckDB, Snowflake, Databricks SQL Warehouse, and Google BigQuery.

---

## 1. Hybrid Accuracy Suite (Official FEBRL4 & FEBRL3, Splink `5.0.0`)

**Environment & Configuration:**
- **Datasets:** Official FEBRL4 (`5,000 + 5,000 = 10,000` records, 1:1 linkage, `5,000` true entities) and Official FEBRL3 (`5,000` records, multi-duplicate deduplication, `2,000` true entities, cluster sizes `1..6`). Verified identical down to every pair/cluster count via both `recordlinkage` and `--download-febrl` direct CSV downloads.
- **Matcher backend:** `splink_5_em` (**Splink `5.0.0`**, DuckDB backend, Expectation–Maximisation). Script supports both Splink 4 and Splink 5.
- **Default operating point:** `min_score=0.85`, `max_degree=10`.
- **Runtime environment:** Splink `5.0.0`, DuckDB `1.5.6`, Python `3.11.0`.
- **Reproduce:**
  ```bash
  # Full suite (FEBRL4 w/ & w/o SSN, FEBRL3 w/ & w/o SSN, threshold sweeps, Splink parity, error anatomy)
  uv run --with splink --with recordlinkage --with duckdb --with pyyaml --with pydantic \
    python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset suite --matcher splink --json

  # Direct CSV download without recordlinkage
  uv run --with splink --with duckdb --with pyyaml --with pydantic \
    python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl3 --download-febrl --matcher splink --json

  # Offline CI mode (synthetic FEBRL-schema + DuckDB SQL Fellegi-Sunter fallback)
  python examples/benchmarks/splink_hybrid/run_benchmark.py --dataset febrl4 --no-ssn --sweep --json
  ```

---

### 1.1 Official FEBRL4 — With SSN (10,000 Records, 1:1 Linkage)

*`4,956` scored pairs $\ge 0.50$ in `0.598s` (`splink_5_em`).*

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | True Clusters | Engine Runtime | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`--strict`)** | 1.0000 | 0.9604 | 0.9798 | 4,802 | 0 | 198 | 5,198 | 5,000 | 0.208s | 0.208s |
| **Probabilistic (`external_edges` only)** | 0.9992 | 0.9906 | 0.9949 | 4,953 | 4 | 47 | 5,046 | 5,000 | 0.309s | 0.907s |
| **Splink Native Clustering (parity check)** | 0.9992 | 0.9906 | 0.9949 | 4,953 | 4 | 47 | 5,046 | 5,000 | — | 0.598s |
| **Hybrid (Deterministic + Probabilistic)** | 0.9992 | 0.9972 | 0.9982 | 4,986 | 4 | 14 | 5,013 | 5,000 | 0.340s | 0.938s |

- **Golden Layer v2:** `5,013` `golden_profiles`, `39,775` `golden_profile_provenance` rows, `5,013` `golden_profile_quality` rows, plus both `strict_deterministic` and `hybrid_splink` lenses materialized.
- **`idr_context`:** `2` KB hits, `policy_valid=true`, PII auto-shielded (`date_of_birth`, `given_name`, `postcode`, `surname`), `9` state buckets (`min_k_anonymity=10`, `0` suppressed).

---

### 1.2 Official FEBRL4 — Demographic-Only Ablation (No SSN, CRM/Marketing Regime)

Dropping `soc_sec_id` and disabling `R_SSN_EXACT` models the realistic marketing/CRM regime where clean unique IDs are unavailable. *`4,898` scored pairs $\ge 0.50$ in `0.434s`.*

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | True Clusters | Engine Runtime | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`--strict`)** | 1.0000 | 0.4962 | 0.6633 | 2,481 | 0 | 2,519 | 7,519 | 5,000 | 0.191s | 0.191s |
| **Probabilistic (`external_edges` only)** | 0.9983 | 0.9672 | 0.9825 | 4,836 | 8 | 164 | 5,162 | 5,000 | 0.350s | 0.784s |
| **Splink Native Clustering (parity check)** | 0.9983 | 0.9672 | 0.9825 | 4,836 | 8 | 164 | 5,162 | 5,000 | — | 0.434s |
| **Hybrid (Deterministic + Probabilistic)** | 0.9983 | 0.9672 | 0.9825 | 4,836 | 8 | 164 | 5,162 | 5,000 | 0.332s | 0.766s |

- **Takeaway:** Without SSN, exact demographic rules (`surname + dob + postcode`) miss **50.4%** of true matches (`2,519` FN). Adding Splink recovers **+47.1 pts Recall** and **+31.9 pts F1** (`2,519 → 164` FN) at **0.9983 Precision**.
- **Golden Layer v2:** `5,162` profiles, `40,919` provenance rows, `5,162` quality rows. **`idr_context`:** `9` state buckets, `1` bucket suppressed by k-anonymity (`min_k_anonymity=10`).

---

### 1.3 Official FEBRL3 — Multi-Duplicate Deduplication (5,000 Records, Cluster Sizes 1–6)

Single-source `dedupe_only` linkage over `2,000` true entities (max true cluster size `6`), directly stress-testing **multi-hop transitive chaining**.

#### With SSN (`6,338` scored pairs $\ge 0.50$ in `0.319s`)

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Max Cluster (Pred / True) | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`--strict`)** | 1.0000 | 0.9364 | 0.9671 | 6,122 | 0 | 416 | 2,128 | — / 6 | 0.167s |
| **Probabilistic (`external_edges` only)** | 0.9992 | 0.9882 | 0.9937 | 6,461 | 5 | 77 | 2,023 | 6 / 6 | 0.528s |
| **Splink Native Clustering (parity check)** | 0.9992 | 0.9882 | 0.9937 | 6,461 | 5 | 77 | 2,023 | 6 / 6 | 0.319s |
| **Hybrid (Deterministic + Probabilistic)** | 0.9992 | 0.9956 | 0.9974 | 6,509 | 5 | 29 | 2,008 | 6 / 6 | 0.543s |

#### No-SSN Demographic-Only (`6,234` scored pairs $\ge 0.50$ in `0.312s`)

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Max Cluster (Pred / True) | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`--strict`)** | 1.0000 | 0.3709 | 0.5411 | 2,425 | 0 | 4,113 | 3,506 | — / 6 | 0.147s |
| **Probabilistic (`external_edges` only)** | 0.9992 | 0.9566 | 0.9774 | 6,254 | 5 | 284 | 2,090 | 6 / 6 | 0.516s |
| **Splink Native Clustering (parity check)** | 0.9992 | 0.9566 | 0.9774 | 6,254 | 5 | 284 | 2,090 | 6 / 6 | 0.312s |
| **Hybrid (Deterministic + Probabilistic)** | 0.9992 | 0.9566 | 0.9774 | 6,254 | 5 | 284 | 2,090 | 6 / 6 | 0.533s |

- **Takeaway:** On multi-duplicate dedup, Hybrid with SSN cuts deterministic misses by **93.0%** (`416 → 29` FN) and probabilistic misses by **62.3%** (`77 → 29` FN) with zero added FPs. Without SSN, Hybrid lifts Recall **+58.6 pts** (`0.3709 → 0.9566`) and F1 **+43.6 pts** (`0.5411 → 0.9774`).
- **Golden Layer v2:** `2,008` profiles / `15,932` provenance rows (With SSN); `2,090` profiles / `16,560` provenance rows (No-SSN). **`idr_context`:** k-anonymity actively suppressed `12` sparse state buckets (With SSN, `2,001` reported entities) and `15` sparse buckets (No-SSN, `1,947` reported entities).

---

### 1.4 Threshold Sensitivity (`min_score` 0.70 → 0.95) & Error Anatomy

#### Threshold Sweep (Hybrid Mode)

| `min_score` | FEBRL4 (With SSN) P / R / F1 (FP / FN) | FEBRL4 (No SSN) P / R / F1 (FP / FN) | FEBRL3 (With SSN) P / R / F1 (FP / FN) |
|---:|---|---|---|
| **0.70** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9984 / 0.9686 / 0.9833 (8 / 157) | 0.9992 / 0.9962 / 0.9977 (5 / 25) |
| **0.80** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9983 / 0.9672 / 0.9825 (8 / 164) | 0.9992 / 0.9956 / 0.9974 (5 / 29) |
| **0.85** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9983 / 0.9672 / 0.9825 (8 / 164) | 0.9992 / 0.9956 / 0.9974 (5 / 29) |
| **0.90** | 0.9992 / 0.9970 / 0.9981 (4 / 15) | 0.9983 / 0.9624 / 0.9800 (8 / 188) | 0.9992 / 0.9956 / 0.9974 (5 / 29) |
| **0.95** | 0.9992 / 0.9966 / 0.9979 (4 / 17) | 0.9992 / 0.9600 / 0.9792 (4 / 200) | 0.9992 / 0.9950 / 0.9971 (5 / 33) |

#### Zero-PII Error Anatomy (`min_score=0.85`, Hybrid Mode)

| Dataset | FP Total (`det_exact` / `splink_direct` / `transitive_chain`) | FN Total (`below_thresh` / `degree_cap` / `unblocked_<0.50`) | Overmerged Clusters | Split Entities | Max Cluster (Pred / True) |
|---|---:|---:|---:|---:|---:|
| **FEBRL4 (With SSN)** | **4** (`0` / `1` / `3`) | **14** (`0` / `0` / `14`) | 1 | 14 | 4 / 2 |
| **FEBRL4 (No SSN)** | **8** (`0` / `2` / `6`) | **164** (`60` / `0` / `104`, median `0.6951`) | 2 | 164 | 4 / 2 |
| **FEBRL3 (With SSN)** | **5** (`0` / `1` / `4`) | **29** (`2` / `0` / `27`, median `0.6530`) | 1 | 9 | 6 / 6 |
| **FEBRL3 (No SSN)** | **5** (`0` / `3` / `2`) | **284** (`106` / `0` / `178`, median `0.7639`) | 1 | 87 | 6 / 6 |

- **Exact Splink native clustering parity:** Across all **4** runs, warehouse SQL Label Propagation produced the **exact same** TP, FP, FN, and cluster count as `linker.clustering.cluster_pairwise_predictions_at_threshold()` — zero accuracy loss from moving clustering into SQL.
- **Note on transitive chaining:** Even at `0.9992` precision, most FP pairs are **transitive chain pairs** (`3/4` on FEBRL4 w/ SSN, `6/8` on FEBRL4 no-SSN, `4/5` on FEBRL3 w/ SSN) caused by a single bad bridge edge merging two valid clusters. Raising `min_score` to `0.95` on FEBRL4 No-SSN eliminates half of those FPs (`8 → 4`).
- **Offline CI vs. published numbers:** All numbers above come from the **real official FEBRL3 & FEBRL4 datasets + real Splink `5.0.0` EM**. The offline unit test suite ([tests/test_splink_hybrid_example.py](../tests/test_splink_hybrid_example.py)) uses smaller synthetic FEBRL-schema datasets and DuckDB Fellegi–Sunter fallback so CI stays fast and network-free.

---

### 1.5 Non-Person Domain Benchmark: Magellan `Abt-Buy` (`entity_kind: product`, Unsupervised TF-IDF `external_edges`)

Proves two architectural properties beyond person linkage:
1. **Domain-neutrality:** Resolves retail product catalogs (`entity_kind: product`) using `issuer`-scoped SKU tokens (`issuer: brand` on `SKU_TOKEN` — preventing cross-brand collisions like Nikon `S550` vs. Sony `S550`).
2. **Matcher-agnosticism:** Ingests **unsupervised** `scikit-learn` `1.9.1` name-only TF-IDF cosine similarity (`0.55 * word(1,2) + 0.45 * char_wb(3,5)` with top-1-per-side pruning; avoids Buy.com's 40.4% missing `description` column) through `external_edges` — zero Splink, zero GPU, zero labeled training data.

**Environment:** Official Magellan `Abt-Buy` (`1,081` Abt + `1,092` Buy = `2,173` records, `1,076` true connected components / `1,118` true pairs), `min_score=0.50`, `max_degree=3`, `1,184` candidate pairs $\ge 0.30$ in `1.036s` (DuckDB `1.5.6`, Python `3.11.0`, `scikit-learn 1.9.1`).

```bash
uv run --with scikit-learn --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/abt_buy_product/run_benchmark.py --download-abt-buy --matcher tfidf --sweep --json
```

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Engine Runtime | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SKU SQL (`--strict`)** | 0.8764 | 0.3488 | 0.4990 | 390 | 55 | 728 | 1,765 | 0.120s | 0.120s |
| **Unsupervised TF-IDF (`external_edges` only)** | 0.8154 | 0.4347 | 0.5671 | 486 | 110 | 632 | 1,646 | 0.152s | 1.188s |
| **Hybrid (`R_BRAND_SKU` + TF-IDF)** | 0.7827 | 0.5894 | **0.6724** | 659 | 183 | 459 | 1,458 | 0.173s | 1.209s |

#### Threshold Sweep (`min_score` 0.35 → 0.65)

| `min_score` | TF-IDF Only P / R / F1 (TP / FP / FN) | Hybrid P / R / F1 (TP / FP / FN) |
|---:|---|---|
| **0.35** | 0.6545 / 0.7236 / 0.6873 (809 / 427 / 309) | 0.6227 / 0.7764 / 0.6911 (868 / 526 / 250) |
| **0.40** | 0.6959 / 0.6449 / 0.6695 (721 / 315 / 397) | 0.6647 / 0.7218 / **0.6921** (807 / 407 / 311) |
| **0.45** | 0.7437 / 0.5501 / 0.6324 (615 / 212 / 503) | 0.6893 / 0.6547 / 0.6716 (732 / 330 / 386) |
| **0.50** | 0.8154 / 0.4347 / 0.5671 (486 / 110 / 632) | 0.7827 / 0.5894 / **0.6724** (659 / 183 / 459) |
| **0.55** | 0.8494 / 0.3381 / 0.4837 (378 / 67 / 740) | 0.8144 / 0.5456 / 0.6535 (610 / 139 / 508) |
| **0.60** | 0.9416 / 0.2594 / 0.4067 (290 / 18 / 828) | 0.8791 / 0.5009 / 0.6382 (560 / 77 / 558) |
| **0.65** | 0.9500 / 0.1869 / 0.3124 (209 / 11 / 909) | 0.8908 / 0.4597 / 0.6065 (514 / 63 / 604) |

- **Why Hybrid dominates both alone here:** At `min_score=0.50`, Hybrid beats Deterministic SKU SQL by **+17.34 pts F1** (`+24.06 pts` Recall, `390 → 659` TP) and beats unsupervised TF-IDF alone by **+10.53 pts F1** (`+15.47 pts` Recall, `486 → 659` TP). At high precision (`0.60`), the gap over TF-IDF widens to **+23.15 pts F1** (`0.4067 → 0.6382`).
- **Error anatomy (`min_score=0.50`):** `183` FP = `27` `deterministic_exact_fp` + `46` `text_sim_direct_fp` + `110` `transitive_chain_fp`; `459` FN = `272` `below_threshold_fn` + `6` `degree_capped_fn` + `181` `below_floor_fn`.
- **Golden Layer v2 & `idr_context`:** `1,458` profiles, `7,719` provenance rows, `1,458` quality rows, both `strict_sku` and `hybrid_text_sim` lenses materialized; `model_token` auto-shielded while `price_band` returned `4` k-anonymized buckets (`policy_valid=true`).
- **Context on supervised SOTA:** Fine-tuned transformer matchers (e.g., Ditto/DeBERTa trained on labeled Abt-Buy pairs) reach `0.85–0.90` F1. This benchmark intentionally uses **zero-label unsupervised TF-IDF** (`1.2s` CPU) to prove `external_edges` works seamlessly with non-Splink matchers on messy text. Offline CI test: [tests/test_abt_buy_product_example.py](../tests/test_abt_buy_product_example.py).

---

## 2. Production Scale Benchmark (6.3M Entities, 4 Warehouses)

Full stage-by-stage breakdown in [Supported Warehouses & Production Benchmarks](warehouses-and-schema.md#5-production-benchmarks-real-world-runtimes).

| Warehouse | Scale | Edges | Clusters | Total Runtime | Throughput |
|---|---|---:|---:|---:|---:|
| **DuckDB (Local)** | 6.3M entities (15 sources) | 5.38M | 1.54M | **94s (1.6 min)** | ~67,000 entities/sec |
| **Snowflake** | 6.3M entities (15 sources) | 5.38M | 1.54M | **170s (2.8 min)** | ~37,000 entities/sec |
| **Databricks SQL Warehouse** | 6.3M entities (15 sources) | 5.38M | 1.54M | **296s (4.9 min)** | ~21,300 entities/sec |
| **Google BigQuery (Serverless)** | 6.3M entities (15 sources) | 5.38M | 1.54M | **306s (5.1 min)** | ~20,600 entities/sec |

---

## 3. When to Use What

| Approach | Strengths | Best Fit |
|---|---|---|
| **Deterministic SQL (`--strict`)** | 100% SQL-auditable, zero ML training, fastest incremental updates | High-trust operational IDs (SSO, authenticated email, facility-scoped MRN) |
| **Splink / Probabilistic Only** | Calibrated Fellegi–Sunter scores, strong recall on typos & missing keys | Dirty demographic linkage without reliable unique IDs |
| **Hybrid (`sql-identity-oss` + `external_edges`)** | Highest recall **plus** overrides, `entity_kind` isolation, Golden Layer v2 provenance/quality, Multi-Lens views, Semantic Views, and governed `idr_context` MCP access | Teams needing accurate matching *and* a governed, auditable identity context layer for BI and AI agents |
