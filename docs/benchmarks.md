# Benchmarks: Accuracy & Multi-Warehouse Performance

`sql-identity-resolution` publishes **five complementary benchmark suites**:
1. **Official FEBRL3 & FEBRL4 Hybrid Accuracy Suite** — comparing Deterministic SQL, Probabilistic Linkage (`external_edges`), **Splink native clustering parity**, and Hybrid reconciliation across 1:1 linkage (with & without SSN), multi-duplicate deduplication (cluster sizes up to 6), threshold sweeps (`0.70`–`0.95`), and exact zero-PII FP/FN error anatomy.
2. **Magellan `Abt-Buy` Product Catalog Benchmark** — non-person entity resolution (`entity_kind: product`, `issuer: brand` SKU scoping) using unsupervised `scikit-learn` TF-IDF cosine similarity via `external_edges`.
3. **1.33M North Carolina Voter Registration (NCVR) Temporal Benchmark** — real-world longitudinal linkage across 6 years of snapshots (`444.5B` candidate pairs) evaluating accuracy, threshold sensitivity, and SQL scalability with Splink `5.0.0`.
4. **Splink `historical_50k` Skewed Multi-Duplicate Benchmark** — 50,578 Wikidata-derived records (`5,156` true entities, max true cluster size `21`, zero unique IDs) testing first-class `COMPOSITE_EXACT` rules, Splink `5.0.0` EM parity, `max_degree` tail-cluster ablation, and 50k real-time SQLite WAL `ServingStore` latency.
5. **6.3M-Entity Multi-Warehouse Runtime Benchmark** — measuring end-to-end scale across DuckDB, Snowflake, Databricks SQL Warehouse, and Google BigQuery.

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

| `min_score` | FEBRL4 (With SSN) P / R / F1 (FP / FN) | FEBRL4 (No SSN) P / R / F1 (FP / FN) | FEBRL3 (With SSN) P / R / F1 (FP / FN) | FEBRL3 (No SSN) P / R / F1 (FP / FN) |
|---:|---|---|---|---|
| **0.70** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9984 / 0.9686 / 0.9833 (8 / 157) | 0.9992 / 0.9962 / 0.9977 (5 / 25) | 0.9977 / 0.9746 / 0.9860 (15 / 166) |
| **0.80** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9983 / 0.9672 / 0.9825 (8 / 164) | 0.9992 / 0.9956 / 0.9974 (5 / 29) | 0.9976 / 0.9605 / 0.9787 (15 / 258) |
| **0.85** | 0.9992 / 0.9972 / 0.9982 (4 / 14) | 0.9983 / 0.9672 / 0.9825 (8 / 164) | 0.9992 / 0.9956 / 0.9974 (5 / 29) | 0.9992 / 0.9566 / 0.9774 (5 / 284) |
| **0.90** | 0.9992 / 0.9970 / 0.9981 (4 / 15) | 0.9983 / 0.9624 / 0.9800 (8 / 188) | 0.9992 / 0.9956 / 0.9974 (5 / 29) | 0.9992 / 0.9566 / 0.9774 (5 / 284) |
| **0.95** | 0.9992 / 0.9966 / 0.9979 (4 / 17) | 0.9992 / 0.9600 / 0.9792 (4 / 200) | 0.9992 / 0.9950 / 0.9971 (5 / 33) | 0.9992 / 0.9517 / 0.9749 (5 / 316) |

#### Zero-PII Error Anatomy (`min_score=0.85`, Hybrid Mode)

| Dataset | FP Total (`det_exact` / `splink_direct` / `transitive_chain`) | FN Total (`below_thresh` / `degree_cap` / `unblocked_<0.50`) | Overmerged Clusters | Split Entities | Max Cluster (Pred / True) |
|---|---:|---:|---:|---:|---:|
| **FEBRL4 (With SSN)** | **4** (`0` / `1` / `3`) | **14** (`0` / `0` / `14`) | 1 | 14 | 4 / 2 |
| **FEBRL4 (No SSN)** | **8** (`0` / `2` / `6`) | **164** (`60` / `0` / `104`, median `0.6951`) | 2 | 164 | 4 / 2 |
| **FEBRL3 (With SSN)** | **5** (`0` / `1` / `4`) | **29** (`2` / `0` / `27`, median `0.6530`) | 1 | 9 | 6 / 6 |
| **FEBRL3 (No SSN)** | **5** (`0` / `3` / `2`) | **284** (`106` / `0` / `178`, median `0.7639`) | 1 | 87 | 6 / 6 |

- **Exact Splink native clustering parity:** Across all **4** runs, warehouse SQL Label Propagation produced the **exact same** TP, FP, FN, and cluster count as `linker.clustering.cluster_pairwise_predictions_at_threshold()` — zero accuracy loss from moving clustering into SQL.
- **Note on transitive chaining:** Even at `0.9992` precision, most FP pairs are **transitive chain pairs** (`3/4` on FEBRL4 w/ SSN, `6/8` on FEBRL4 no-SSN, `4/5` on FEBRL3 w/ SSN) caused by a single bad bridge edge merging two valid clusters. Raising `min_score` to `0.95` on FEBRL4 No-SSN eliminates half of those FPs (`8 → 4`).
- **Offline CI vs. published numbers:** All numbers above come from the **real official FEBRL3 & FEBRL4 datasets + real Splink `5.0.0` EM**. The offline unit test suite ([tests/test_splink_hybrid_example.py](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/tests/test_splink_hybrid_example.py)) uses smaller synthetic FEBRL-schema datasets and DuckDB Fellegi–Sunter fallback so CI stays fast and network-free.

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
- **Context on supervised SOTA:** Fine-tuned transformer matchers (e.g., Ditto/DeBERTa trained on labeled Abt-Buy pairs) reach `0.85–0.90` F1. This benchmark intentionally uses **zero-label unsupervised TF-IDF** (`1.2s` CPU) to prove `external_edges` works seamlessly with non-Splink matchers on messy text. Offline CI test: [tests/test_abt_buy_product_example.py](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/tests/test_abt_buy_product_example.py).

---

### 1.6 1M+ Scale Real-World Temporal Benchmark: North Carolina Voter Registration (NCVR, 1.33M Records)

Evaluates real-world longitudinal linkage across **1,333,632 active/inactive voter records** from two official North Carolina State Board of Elections (NCSBE) snapshots (**`VR_Snapshot_20201103.zip`**: `657,260` records vs. **`ncvoter_Statewide.zip`**: `676,372` records) covering `GUILFORD` and `FORSYTH` counties (`877,555` true entities, `456,077` true cross-snapshot pairs, **444.5B** possible pairwise comparisons).

- **Real-world noise:** 6 years of address/ZIP moves, marriage surname changes, integer-`age` → `birth_year` rounding in the 2020 snapshot, typos, and hard household negatives (relatives sharing surname + street address).
- **Zero label leakage & zero PII output:** Persistent `ncid` is stripped into `raw.ncvr_truth` before extraction; scripts emit strictly aggregate metrics and never print or commit voter rows.
- **Environment:** Splink `5.0.0` EM (`9.26s` total: `0.76s` blocking + `1.59s` predict + training + native clustering; `466,966` scored pairs $\ge 0.50$), DuckDB `1.5.6`, Python `3.11.0`, `min_score=0.98`, `max_degree=5`.

```bash
uv run --with splink --with duckdb --with pyyaml --with pydantic \
  python examples/benchmarks/ncvr_scale/run_benchmark.py \
  --download-ncvr --ncvr-dir /tmp/idr_ncvr --db /tmp/idr_ncvr/ncvr_bench.duckdb \
  --matcher splink --sweep --json
```

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Engine Runtime | Total Runtime |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`--strict`)** | 0.9873 | 0.6684 | 0.7972 | 304,856 | 3,908 | 151,221 | 1,025,850 | 13.13s | 13.13s |
| **Probabilistic (`external_edges` only)** | 0.9332 | 0.8956 | **0.9140** | 408,443 | 29,231 | 47,634 | 913,197 | 62.29s | 71.55s |
| **Splink Native Clustering (parity check)** | 0.9330 | 0.8956 | 0.9139 | 408,443 | 29,345 | 47,634 | 913,188 | — | 9.26s |
| **Hybrid (`R_NAME_YOB_*` + Splink)** | 0.9276 | 0.8981 | **0.9126** | 409,588 | 31,972 | 46,489 | 910,852 | 48.71s | 57.97s |

> **`max_degree=5` beat Splink native clustering on tail over-merging:** Same exact `408,443` TPs, with **`114` fewer FPs** (`29,231` vs. `29,345`) and smaller max cluster size (`12` vs. `14`).

#### Threshold Sweep (`min_score` 0.90 → 0.999)

| `min_score` | Probabilistic P / R / F1 (FP / FN) | Hybrid P / R / F1 (FP / FN) |
|---:|---|---|
| **0.90** | 0.8254 / 0.9092 / 0.8653 (87,697 / 41,410) | 0.8238 / 0.9094 / 0.8645 (88,693 / 41,337) |
| **0.95** | 0.8324 / 0.8958 / 0.8629 (82,243 / 47,526) | 0.8278 / 0.8983 / 0.8616 (85,247 / 46,381) |
| **0.98** | 0.9332 / 0.8956 / **0.9140** (29,231 / 47,634) | 0.9276 / 0.8981 / **0.9126** (31,972 / 46,489) |
| **0.99** | 0.9344 / 0.8933 / 0.9134 (28,586 / 48,645) | 0.9288 / 0.8959 / 0.9120 (31,329 / 47,478) |
| **0.999** | 0.9522 / 0.7753 / 0.8547 (17,758 / 102,502) | 0.9461 / 0.7811 / 0.8557 (20,294 / 99,841) |

- **Sharp real-world threshold cliff at `0.98`:** Moving `min_score` from `0.95 → 0.98` cuts **53,275 Hybrid FPs (`-62.5%`)** while losing only **`108` TPs**, jumping F1 from **`0.8616 → 0.9126`**.
- **Hybrid recovers 104,732 missed voters:** Over Deterministic SQL alone, Hybrid lifts Recall **`+22.97 pts`** (`0.6684 → 0.8981`) and F1 **`+11.54 pts`** (`0.7972 → 0.9126`), and recovers **`+1,145` TPs** beyond Splink alone.
- **Zero-PII error anatomy (`min_score=0.98`, Hybrid):** `31,972` FP = `3,272` `deterministic_exact_fp` + `12,952` `splink_direct_fp` + `15,748` `transitive_chain_fp`; `46,489` FN = `7,420` `below_threshold_fn` + `0` `degree_capped_fn` + `39,069` `unblocked_or_below_0_50_fn` (`12,692` overmerged clusters, max cluster size `12` vs. true `2`).
- **Stage-by-stage `hybrid_final` breakdown (`48.71s`, `981,312` edges, `910,852` clusters, `7.29M` provenance rows, both lenses):** `preflight` `0.047s` · `entity_extraction` `0.148s` · `identifier_extraction` `2.942s` · `edge_building` `1.122s` · `label_propagation` `4.702s` · `lens_resolution` `5.825s` · `output_generation` `33.916s`.
- **`idr_context` verified at 1.33M scale:** All 5 identifier columns (`birth_year`, `first_name`, `last_name`, `res_street_address`, `zip_code`) auto-shielded; `county` k-anonymized metrics returned `2` buckets (`min_k_anonymity=25`, `policy_valid=true`).
- **Real scalability bugs caught & fixed in core:** Running this 1.33M benchmark uncovered two $O(N^2)$ SQL predicates that we replaced with 4-dialect equi-hash joins: (1) correlated `EXISTS (... OR ...)` hub-skipping in `idr_core/external_edges.py` (**>240s → `0.45s`** on 451K external edges) and (2) non-equi `LEFT JOIN ... ON w.winning_resolved_id IS NULL AND ...` + correlated collision checks in `idr_core/stages/graph.py` (**103.1s → `0.26s`**, cutting `label_propagation` from `162.8s → 4.7s`). Offline CI test: [tests/test_ncvr_scale_example.py](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/tests/test_ncvr_scale_example.py).

---

### 1.7 Splink `historical_50k` Skewed Multi-Duplicate Benchmark (50,578 Records, Zero Unique IDs)

Evaluates single-source deduplication on Splink's canonical **`historical_50k`** dataset (**`50,578` Wikidata-derived records** across **`5,156` true entities**, max true cluster size **`21`**, heavy typos and missing fields, zero unique IDs) using first-class **`COMPOSITE_EXACT` (`AND`)** rules (`R_NAME_DOB`, `R_NAME_POSTCODE`, `R_SURNAME_DOB_PLACE`) + Splink `5.0.0` EM `external_edges`.

- **Environment:** Splink `5.0.0` EM (`162,865` scored pairs $\ge 0.50$ in `2.151s`), DuckDB `1.5.6`, Python `3.11.0`, default operating point `min_score=0.85`, `max_degree=50`.
- **Reproduce:**
  ```bash
  uv run --with splink --with pyarrow --with pandas --with duckdb --with pyyaml --with pydantic \
    python examples/benchmarks/historical_50k/run_benchmark.py \
    --matcher splink --sweep --max-degree-sweep --bench-realtime --json
  ```

| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Max Cluster | LP Iters | Engine (s) | Total (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Deterministic SQL (`COMPOSITE_EXACT`)** | 0.9966 | 0.2988 | 0.4597 | 90,816 | 311 | 213,145 | 26,363 | 22 | 6 | 1.045s | 1.045s |
| **Probabilistic (`external_edges` only)** | 0.9602 | 0.7522 | **0.8436** | 228,650 | 9,474 | 75,311 | 11,883 | 56 | 8 | 3.092s | 5.243s |
| **Splink Native Clustering (parity check)** | 0.9602 | 0.7522 | **0.8436** | 228,650 | 9,474 | 75,311 | 11,883 | 56 | — | — | 2.151s |
| **Hybrid (`COMPOSITE_EXACT` + Splink)** | 0.9597 | 0.7523 | **0.8435** | 228,670 | 9,594 | 75,291 | 11,880 | 56 | 8 | 1.949s | 4.100s |

#### Threshold Sweep (`min_score` 0.75 → 0.99)

| `min_score` | Probabilistic Only P / R / F1 (FP / Max) | Hybrid P / R / F1 (FP / Max) | Splink Native P / R / F1 (FP / Max) |
|---:|---|---|---|
| **0.75** | 0.9348 / 0.7584 / **0.8374** (16,090 / 94) | 0.9343 / 0.7584 / 0.8372 (16,210 / 94) | 0.9053 / 0.7584 / 0.8253 (24,121 / 161) |
| **0.85** | 0.9602 / 0.7522 / 0.8436 (9,474 / 56) | 0.9597 / 0.7523 / 0.8435 (9,594 / 56) | 0.9602 / 0.7522 / 0.8436 (9,474 / 56) |
| **0.90** | 0.9725 / 0.7466 / **0.8447** (6,429 / 51) | 0.9720 / 0.7467 / 0.8446 (6,549 / 51) | 0.9725 / 0.7466 / **0.8447** (6,429 / 51) |
| **0.95** | 0.9802 / 0.7373 / 0.8416 (4,519 / 36) | 0.9797 / 0.7373 / 0.8414 (4,639 / 36) | 0.9802 / 0.7373 / 0.8416 (4,519 / 36) |
| **0.99** | 0.9916 / 0.7093 / 0.8270 (1,816 / 34) | 0.9897 / 0.7104 / 0.8271 (2,256 / 34) | 0.9916 / 0.7093 / 0.8270 (1,816 / 34) |

#### `max_degree` Ablation (Hybrid, `min_score=0.85`)

| `max_degree` | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | Max Cluster | Engine (s) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **10** | 0.9836 | 0.5732 | 0.7243 | 174,232 | 2,904 | 129,729 | 14,557 | 28 | 4.190s |
| **25** | 0.9597 | 0.7523 | **0.8435** | 228,670 | 9,594 | 75,291 | 11,880 | 56 | 1.564s |
| **50** | 0.9597 | 0.7523 | **0.8435** | 228,670 | 9,594 | 75,291 | 11,880 | 56 | 1.491s |
| **Unlimited (`NULL`)** | 0.9597 | 0.7523 | **0.8435** | 228,670 | 9,594 | 75,291 | 11,880 | 56 | 1.495s |

- **Exact Splink native parity & runaway-chain protection:** SQL Label Propagation matches Splink native clustering **exactly** at `0.85`, `0.90`, `0.95`, and `0.99` (`0` pair differences). At the looser `0.75` threshold, `max_degree=50` cuts FPs by **33.3%** (`24,121 → 16,090` FP, max cluster size `161 → 94`), lifting F1 **`+1.21 pts`** (`0.8253 → 0.8374`) with only `3` fewer TPs.
- **Sizing `max_degree` for skewed clusters:** Setting `max_degree=10` (too tight when true clusters reach `21` records) drops Recall by **`-17.91 pts`** (`-54,438` TPs) and F1 by **`-11.92 pts`** (`0.8435 → 0.7243`). Setting `max_degree >= 25` avoids fragmenting valid clusters completely (`degree_capped_fn = 0`).
- **Zero-PII error anatomy (`min_score=0.85`, Hybrid):** `9,594` FP = `39` `deterministic_exact_fp` + `519` `splink_direct_fp` + **`9,036` `transitive_chain_fp`** (`94.2%` of FPs originate from just `98` overmerged clusters); `75,291` FN = `1,347` `below_threshold_fn` + `0` `degree_capped_fn` + `73,944` `unblocked_or_below_0_50_fn`.
- **Golden Layer v2 & `idr_context`:** `11,880` `golden_profiles`, `65,475` `golden_profile_provenance` rows, `11,880` `golden_profile_quality` rows, both lenses materialized; all 6 identifier/name columns auto-shielded (`policy_valid=true`, `50` `occupation` buckets returned, `277` sparse buckets k-anonymity suppressed at `min_k_anonymity=10`, `6,207` entities reported).
- **50k Real-Time SQLite WAL `ServingStore`:** Full chunked keyset bootstrap (`50,578` entities, `11,880` clusters, `104,530` identifier rows, `11,880` profiles, `sync_batch_size=10000`) completed in **`1.07s`** (`1,070.72 ms`); `500` read-only live lookups + golden profile fetch ran at **`9,907.2 rps`** (`p50: 0.096 ms`, `p95: 0.132 ms`, `p99: 0.176 ms`, **`0` Hot-vs-Cold parity mismatches**). Offline CI test: [tests/test_historical_50k_example.py](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/tests/test_historical_50k_example.py).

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
