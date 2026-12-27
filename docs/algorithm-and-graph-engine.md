---
title: The Underlying Identity Resolution Algorithm
description: Mathematical foundations, star graph reduction, pure SQL connected components via iterative label propagation, and deterministic cross-run ID stabilization.
---

# The Underlying Identity Resolution Algorithm

In enterprise identity resolution, **black-box heuristics and unpredictable recomputation are unacceptable**. Data architects, governance officers, and compliance leads require mathematical proof that:

1. **Resolution is deterministic and transitive**: If record $A$ links to $B$, and $B$ links to $C$, then $A$, $B$, and $C$ resolve to the exact same identity cluster.
2. **Compute scales linearly without query planner crashes**: The graph does not explode into an $\mathcal{O}(N^2)$ pairwise join or crash on recursion depth limits.
3. **Identity IDs are stabilized across time**: A customer's `resolved_id` does not randomly flip tomorrow when a new transaction arrives.
4. **Megaclusters and poison-pills are mathematically bounded**: Shared placeholder values cannot collapse disparate identity clusters.

This document details the underlying graph theory, iterative pure SQL algorithms, and stabilization invariants implemented in `sql-identity-resolution`.

---

## 1. Mathematical Graph Formulation

> **In Plain English:** Think of every source record (a CRM row, an order, a web session) as a **dot**, and every shared identifier (email, phone, loyalty ID) as a **string** tying two dots together. Any group of dots reachable from one another by following those strings is resolved into **one entity**.

Identity resolution partitions a set of heterogeneous source records $V = \{e_1, e_2, \dots, e_N\}$ into a set of mutually exclusive, collectively exhaustive equivalence classes (resolved identity clusters):

$$
\mathcal{C} = \{C_1, C_2, \dots, C_K\} \quad \text{such that} \quad \bigcup_{k=1}^K C_k = V \quad \text{and} \quad C_i \cap C_j = \emptyset \; (\forall i \neq j)
$$

### Bipartite to Homogeneous Graph Transformation

Source data consists of entities (rows from tables like CRM, Orders, Web Activity) and extracted, canonicalized identifiers (emails, phone numbers, loyalty cards):

- Let $E$ be the set of entity keys (e.g., `'crm:101'`, `'orders:509'`).
- Let $I$ be the set of canonicalized identifier values (e.g., `'email:alice@example.com'`).
- The relationship forms a **bipartite graph** $G_B = (E \cup I, E_B)$, where edges only exist between entities and their identifiers.

To resolve identities, the engine projects $G_B$ onto the entity domain $E$, producing a homogeneous undirected graph $G = (E, \mathcal{E})$:

$$
(u, v) \in \mathcal{E} \iff \exists \, i \in I \quad \text{such that} \quad (u, i) \in E_B \land (v, i) \in E_B
$$

```mermaid
flowchart LR
    subgraph Bipartite["Bipartite Extraction (Raw Data)"]
        E1["Entity crm:101"] --- ID1["EMAIL: alice"]
        E2["Entity orders:502"] --- ID1
        E2 --- ID2["PHONE: 5550199"]
        E3["Entity pos:980"] --- ID2
    end

    subgraph Homogeneous["Projected Entity Graph"]
        H1["crm:101"] --- H2["orders:502"]
        H2 --- H3["pos:980"]
    end
```

Any connected component in $G$ constitutes a single resolved identity.

---

## 2. Anchor-Based Star Graph Reduction ($\mathcal{O}(N)$ vs $\mathcal{O}(N^2)$)

> **In Plain English:** If 10,000 rows share the same identifier, connecting every row to every other row creates **50 million** edges. Instead, we pick one row as a **hub (anchor)** and draw **9,999 spokes** to it. The group stays 100% connected with **99.98% fewer edges**.

### The Clique Edge Explosion Problem
In a naive identity resolution implementation, if an identifier (e.g., a shared household phone or corporate domain) matches $N$ records, generating all pairwise edges creates a complete graph (clique) $K_N$:

$$
\lvert \mathcal{E}_{\text{clique}} \rvert = \frac{N(N - 1)}{2} = \mathcal{O}(N^2)
$$

| Identifier Group Size ($N$) | Pairwise Clique Edges ($\mathcal{O}(N^2)$) | Star Reduction Edges ($\mathcal{O}(N)$) | Storage & Join Reduction |
| :--- | :--- | :--- | :--- |
| **10 records** | 45 edges | **9 edges** | 80.0% reduction |
| **100 records** | 4,950 edges | **99 edges** | 98.0% reduction |
| **1,000 records** | 499,500 edges | **999 edges** | 99.8% reduction |
| **10,000 records** | 49,995,000 edges | **9,999 edges** | **99.98% reduction** |

A single frequent identifier with 10,000 records will generate **50 million rows** in an edge table, causing query planner OOMs, disk spillage, and massive warehouse credit burns.

### The Anchor Reduction Theorem
`sql-identity-resolution` solves this by first deduplicating `(entity_key, identifier_type, identifier_value_norm)` pairs so multiple upstream mappings for the same entity cannot inflate group sizes or emit duplicate edges, and then designating a single deterministic **Anchor Node** for every identifier group:

$$
a(i) = \min \{e \in E \mid (e, i) \in E_B\}
$$

Instead of generating all pairwise combinations, the engine emits only **star edges** connecting each non-anchor node directly to the anchor:

$$
\mathcal{E}_{\text{star}}(i) = \{(e, a(i)) \mid e \in E, (e, i) \in E_B, e \neq a(i)\}
$$

```mermaid
flowchart LR
    subgraph Pairwise["Naive Clique (6 Pairwise Edges)"]
        P1(("e1")) --- P2(("e2"))
        P1 --- P3(("e3"))
        P1 --- P4(("e4"))
        P2 --- P3
        P2 --- P4
        P3 --- P4
    end

    subgraph Star["Engine Star Graph (3 Star Edges)"]
        S2(("e2")) --> S1(["Anchor e1 = min(e)"])
        S3(("e3")) --> S1
        S4(("e4")) --> S1
    end
```

**Theorem (Connected Component Equivalence)**:
> *For any graph $G$, substituting all pairwise cliques with anchor-based star trees preserves exact connected component connectivity while reducing edge complexity from $\mathcal{O}(N^2)$ to $\mathcal{O}(N)$.*

**Proof**:
If $u, v \in \text{group}(i)$, then in the star graph, $u$ is connected to $a(i)$ and $v$ is connected to $a(i)$. Thus, the path $u \leftrightarrow a(i) \leftrightarrow v$ exists. By transitivity, $u$ and $v$ remain in the same connected component. The total edges produced across the entire dataset is bounded by $\sum_{i} (\lvert V_i \rvert - 1) < \sum_i \lvert V_i \rvert \in \mathcal{O}(\lvert E_B \rvert)$. $\blacksquare$

---

## 3. The Anti-Megacluster Guardrail (`max_group_size`)

> **In Plain English:** If 50,000 customer rows accidentally contain `test@example.com` or `000-000-0000`, linking them would collapse half your database into one giant false customer. This guardrail checks the group size first and **quarantines** any identifier shared by more than `max_group_size` rows.

Even with star graph reduction, a dirty placeholder identifier (e.g., `test@example.com`, `000-000-0000`, `N/A`) can link tens of thousands of unrelated entities together into a **poison-pill mega-cluster**.

To guarantee graph integrity, the engine enforces a strict mathematical circuit breaker during `Stage 4: edge_building`, comparing each identifier's group size $S(i)$ against the effective threshold $M_{\text{allowed}}(i)$:

$$
S(i) = \sum_{e \in E} \mathbb{I}[(e, i) \in E_B]
$$

$$
M_{\text{allowed}}(i) = \min \big( M_{\text{rule}}(i), \, M_{\text{global}} \big)
$$

where $M_{\text{rule}}(i)$ is the rule-specific `max_group_size` and $M_{\text{global}}$ is the global `max_group_size` ceiling.

```sql
WITH identifier_groups AS (
    SELECT
        identifier_type,
        identifier_value_norm,
        COUNT(*) as group_size,
        MIN(entity_key) as anchor_key,
        COALESCE(MAX(max_group_size), 10000) as max_allowed
    FROM idr_work.identifiers_all
    GROUP BY identifier_type, identifier_value_norm
    HAVING COUNT(*) > 1
),
valid_groups AS (
    SELECT * FROM identifier_groups
    WHERE group_size <= max_allowed
),
skipped_groups AS (
    SELECT * FROM identifier_groups
    WHERE group_size > max_allowed
)
```

1. **Edge Filter**: Groups with $S(i) \le M_{\text{allowed}}(i)$ generate valid star edges.
2. **Quarantine Audit**: Groups with $S(i) > M_{\text{allowed}}(i)$ are discarded from edge creation and logged into `idr_out.skipped_identifier_groups` with the reason `'EXCEEDED_MAX_GROUP_SIZE'`.
3. **Zero Contamination**: The rest of the graph resolves normally without being polluted by the discarded identifier.

---

## 4. Pure SQL Connected Components via Iterative Label Propagation

> **In Plain English:** Every record starts holding its own ID as its label. In each round, every record looks at its neighbors and adopts the **smallest ID** it sees. After just 3–7 rounds, everyone in the same connected group agrees on the exact same ID—using ordinary `JOIN` + `GROUP BY`, with zero recursive CTEs.

### Why Recursive CTEs Fail in Enterprise Warehouses
Most AI-generated SQL and textbook graph solutions rely on `WITH RECURSIVE`:
- **Snowflake**: Recursion depth is strictly capped (default limit: 100 iterations), throwing: `Recursion limit reached in recursive query`.
- **BigQuery**: Strict memory limits on recursive terms; recursive CTEs cannot be used inside materialized views or dynamic pipelines.
- **Cycle Failures**: Any cycle in the graph ($A \to B \to C \to A$) causes infinite recursion unless tracked with expensive visited path arrays.

### The Min-Label Propagation Algorithm
`sql-identity-resolution` implements a pure set-based, parallelizable **Iterative Min-Label Propagation** algorithm that runs natively in any standard SQL dialect:

1. **Initialization ($k = 0$)**:
    Every entity node $u \in V$ is assigned its own key as its initial cluster label:

    $$
    L_0(u) = u
    $$

2. **Propagation Step ($k \to k + 1$)**:
    In each iteration, every node queries the current labels of all its adjacent neighbors and adopts the minimum label:

    $$
    L_{k+1}(u) = \min \left( L_k(u), \min_{v \in \mathcal{N}(u)} L_k(v) \right)
    $$

    In SQL, this is performed by joining the symmetric edge graph against the current state table:

    ```sql
    CREATE OR REPLACE TABLE idr_work.lp_state_next AS
    WITH neighbor_labels AS (
        SELECT
            e.left_entity_key AS entity_key,
            s.label AS candidate_label
        FROM idr_work.lp_edges e
        JOIN idr_work.lp_state s ON e.right_entity_key = s.entity_key
        UNION ALL
        SELECT entity_key, label FROM idr_work.lp_state
    )
    SELECT
        entity_key,
        MIN(candidate_label) AS label
    FROM neighbor_labels
    GROUP BY entity_key;
    ```

3. **Convergence Metric**:
    The engine evaluates the number of nodes whose label changed during iteration $k$:

    $$
    \Delta_k = \sum_{u \in V} \mathbb{I}[L_{k+1}(u) \neq L_k(u)]
    $$

    - If $\Delta_k = 0$: **Graph convergence reached**. The loop terminates immediately.
    - If $k \ge k_{\max}$: Guardrail safety exit (`max_iters`, default: 30 iterations).

### Proof of Convergence & Complexity
- **Monotonicity**: Because $L_{k+1}(u) = \min(L_k(u), \dots)$, labels are monotonically non-increasing ($L_{k+1}(u) \le L_k(u)$).
- **Lower Bound**: Labels are bounded from below by $\min_{v \in C} (v)$, the minimum entity key in the connected component.
- **Termination**: In a finite graph, a monotonically decreasing sequence bounded from below must reach a fixed point where $L_{k+1}(u) = L_k(u)$ for all $u$.
- **Runtime Complexity**: The number of iterations required is bounded by the **diameter** of the component:

$$
k_{\text{converge}} \le \text{diameter}(C)
$$

Because star graph reduction collapses bipartite clusters into radius-2 stars, real-world customer graphs exhibit very small diameters (typically $2 \le \text{diameter} \le 6$). As a result, the engine **converges in 3 to 7 iterations** across millions of rows.

```mermaid
sequenceDiagram
    autonumber
    participant Engine as IDR Runner
    participant Edges as idr_work.lp_edges
    participant Work as idr_work.lp_state

    Engine->>Work: Initialize label L(u) = u for all nodes
    loop Until delta = 0 or max_iters reached
        Edges->>Work: Join edges with current neighbor labels
        Engine->>Work: Update L(u) = MIN(candidate_label)
        Work-->>Engine: Return delta (count of changed labels)
    end
    Engine->>Work: Persist converged component labels
```

---

## 5. Deterministic Cross-Run ID Stabilization

> **In Plain English:** If Alice's cluster is `res_100` today and a new order arrives tomorrow with a smaller ID, her cluster ID shouldn't suddenly flip—otherwise every downstream CRM and BI dashboard breaks. When clusters merge, **the larger (or older) cluster's ID wins**, and every transition is logged to a crosswalk table.

### The "Cluster Churn" Problem in Production
In raw connected components, the canonical cluster ID is simply the minimum node key:

$$
\text{id}_{\text{resolved}}(C) = \min_{u \in C} (u)
$$

Consider what happens in production across two consecutive runs:
* **Day 1**: Records `crm:500` and `orders:600` link together. The cluster ID is `crm:500`.
* **Day 2**: A new transaction arrives: `pos:100`. It links to `orders:600`.
* **The Failure**: Naive connected components now computes $\min(\text{crm:500}, \text{orders:600}, \text{pos:100}) = \mathbf{pos:100}$.

**The entire cluster ID flipped from `crm:500` to `pos:100`!**
Downstream implications:
- Data warehouse foreign keys pointing to `crm:500` become orphaned.
- Reverse-ETL syncs to Salesforce/Braze re-create duplicate customer profiles.
- CDC (Change Data Capture) streams flood with millions of artificial update events.

### The 4 Invariants of ID Stabilization
`sql-identity-resolution` implements **Cross-Run `resolved_id` Stabilization** (`GraphStage._stabilize_resolved_ids`):

```mermaid
flowchart TD
    subgraph Merge["Merge Event: Largest Cluster Wins"]
        C1["Cluster A: res_100 (8 members)"]
        C2["Cluster B: res_200 (2 members)"]
        Bridge["New Bridge Entity (links Cluster A and Cluster B)"]
        Outcome["Winning Identity: res_100 (Largest Size: 8 vs 2)"]
        Crosswalk["Crosswalk Audit: res_200 mapped to res_100"]

        C1 --> Bridge
        C2 --> Bridge
        Bridge --> Outcome
        Bridge --> Crosswalk
    end
```

#### Invariant 1: Monotonic Preservation (Single Cluster Addition)
When new records join an existing cluster, the cluster **retains its established `resolved_id`** from `idr_out.identity_resolved_membership_current`, regardless of whether the incoming record key is lexicographically smaller.

#### Invariant 2: "Largest Cluster Wins" (Merge Resolution)
When a bridge identifier links two or more previously independent clusters $\{C_1, C_2, \dots, C_m\}$, the winning identity is selected by strict deterministic precedence:

$$
C_{\text{winner}} = \operatorname*{argmax}_{C_j} \Big( \lvert C_j \rvert, \; -t_{\text{created}}(C_j), \; -\text{id}_{\text{resolved}}(C_j) \Big)
$$

1. **Size Priority**: The cluster with the largest historical member count $\lvert C_j \rvert$ wins.
2. **Longevity Priority (Tie-Break 1)**: If sizes are equal, the oldest cluster (earliest timestamp $t_{\text{created}}(C_j)$) wins.
3. **Lexicographical Tie-Break (Tie-Break 2)**: Deterministic string comparison on $\text{id}_{\text{resolved}}(C_j)$ guarantees zero non-deterministic randomness.

#### Invariant 3: Split Determinism & Collision-Checked Fallback
When an override (`DO_NOT_LINK` or `ISOLATE`) or identifier update severs an existing cluster into multiple pieces, at most one sub-component (preferring the component preserving `raw_label = prev_resolved_id` or the historical anchor) retains the original `resolved_id`. Separated sub-components fall back to their `raw_label`, or—if `raw_label` collides with any claimed or untouched historical `resolved_id` in `idr_out.identity_resolved_membership_current`—receive a deterministic collision-checked `:split:<8-hex-md5>` suffix (retried up to 5 times; if a collision or SQL failure persists, Stage 5 aborts with `RuntimeError` before Stage 6 mutates production outputs or advances watermarks).

#### Invariant 4: Crosswalk Audit Trail
Every cluster ID transition (`m.resolved_id != l.label`) is upserted into `idr_out.resolved_id_crosswalk` keyed by `(previous_resolved_id, current_resolved_id)` with `change_type` classified as `'SPLIT'` (when a previous cluster maps to multiple destinations) or `'MERGED'` (when it maps to one), along with `entities_moved`, `run_id`, and `updated_at`. Downstream consumers can query this crosswalk to remap legacy foreign keys without data loss.

---

## 6. External Probabilistic & ML Edges (`external_edges`)

For teams that compute probabilistic or machine-learning entity links outside SQL (using **Splink**, **Zingg**, or Python/Spark record-linkage pipelines), IDR provides first-class `external_edges` ingestion via `idr_meta.external_edge_source`:

```mermaid
flowchart TD
    D1["Deterministic Pass (Exact Star Edges, score = 1.0)"]
    E1["External Pair Tables (Splink / Zingg / ML, score_expr >= min_score)"]
    G1["Guardrails: entity_kind Isolation + max_degree Cap + DO_NOT_LINK/ISOLATE"]
    M1["Unified Label Propagation + Edge Evidence + Multi-Lens Filtering"]

    D1 --> G1
    E1 --> G1
    G1 --> M1
```

1. **Deterministic Core First**: Exact and `COMPOSITE_EXACT` (`AND`) rules enter with `edge_score = COALESCE(rule.confidence_weight, 1.0)`. Composite rules assemble length-prefixed tokens only when every component is non-null, non-sentinel, and unexcluded, and SHA-256 hash them by default (`hash_token: true`).
2. **Threshold & Hub Filtering**: Each active `external_edge_source` filters candidate pairs by `score_expr >= min_score`, optionally prefixes bare record keys via `left_source`/`right_source`, enforces matching `entity_kind`, and logs hub nodes exceeding `max_degree` to `idr_out.skipped_identifier_groups`.
3. **Strict Mode Bypass**: Running with `--strict` skips all `external_edges` so production runs can fall back to 100% deterministic rules at any time.
4. **Multi-Lens Score Slicing**: Lenses can include/exclude `edge_type` values and set `min_edge_score` to slice strict deterministic views alongside high-confidence ML views on the same warehouse state.

---

## 7. Dry Run Impact Simulation Mechanics

When invoked with `--dry-run` or via the **Dry Run Preview** checkbox in the Web UI:

1. **Parallel Execution**: Stages 1 through 5 execute identically, running full canonicalization, star graph reduction, and label propagation in staging schema `idr_work`.
2. **Impact Calculation**: Instead of executing `Stage 6: output_generation` to overwrite `idr_out`, the engine runs `OutputStage.generate_dry_run_output()`, computing an **Impact Delta**:

    ```sql
    SELECT
        COUNT(CASE WHEN m.resolved_id IS NULL THEN 1 END) AS new_entities,
        COUNT(CASE WHEN m.resolved_id IS NOT NULL AND m.resolved_id != w.resolved_id THEN 1 END) AS moved_entities,
        COUNT(CASE WHEN m.resolved_id = w.resolved_id THEN 1 END) AS unchanged_entities
    FROM idr_work.entities_delta e
    JOIN idr_work.resolved_labels w ON e.entity_key = w.entity_key
    LEFT JOIN idr_out.identity_resolved_membership_current m ON e.entity_key = m.entity_key;
    ```

3. **Zero Production Mutation**: The dry run writes zero records to `idr_out` (except `dry_run_results` / `dry_run_summary`), saves execution telemetry with run prefix `dry_run_*` in `idr_out.run_history`, and presents the impact summary directly in the UI. If label propagation does not converge within `max_iters`, Stage 5 raises `GraphNotConverged` rather than publishing a partial partition.

---

## 8. Warehouse Complexity & Performance Summary

| Algorithm Component | Theoretical Complexity | Pure SQL Implementation | Snowflake / BigQuery / Databricks / DuckDB Parity |
| :--- | :--- | :--- | :--- |
| **Edge Generation** | $\mathcal{O}(N)$ | Star graph with `MIN(entity_key)` anchor | Eliminates self-joins; uses single `GROUP BY` + star join |
| **Circuit Breaker** | $\mathcal{O}(1)$ per group | `HAVING COUNT(*) <= max_allowed` | Prevents supernode edge creation before edge table write |
| **Connected Components** | $\mathcal{O}(\text{diameter} \cdot \lvert E \rvert)$ | Iterative `MIN(candidate_label)` join | Zero recursive CTEs; runs in 3–7 set-based batch iterations |
| **ID Stabilization** | $\mathcal{O}(K \log K)$ | Window rank `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY size DESC)` | Deterministic tie-breaking; zero UUID drift on batch updates |
| **Incremental Delta** | $\mathcal{O}(\Delta N)$ | Watermark preservation + candidate expansion | Short-circuits 0-delta runs without full graph recompute |

For empirical execution times across 6.3M entities and 15 tables on DuckDB (94s), Snowflake (170s), Databricks (296s), and BigQuery (306s), see [Production Benchmarks & Real-World Runtimes](warehouses-and-schema.md#5-production-benchmarks-real-world-runtimes).

---

## 9. Corroboration & Fan-Out Confidence Scoring

> **In Plain English:** A cluster linked by **4 independent identifiers** (email + phone + loyalty ID + address) is far more trustworthy than a cluster linked by just 1. Conversely, if **296 people** all share the exact same value, that's likely a shared household or corporate hub—so we **penalize high fan-out** to surface risky over-merges at the bottom of the confidence ranking.

For multi-entity clusters ($|C| > 1$), `OutputStage.compute_confidence_scores()` computes a continuous confidence score in `[0.05, 0.995]` from **corroboration tiers** (`edge_diversity` + source diversity bonus + `+0.005` extra-edge bonus) multiplied by **square-root fan-out damping** over `subject_fanout`:

- **Singletons** ($|C| = 1$): receive `1.0` with reason `'SINGLETON_NO_MATCH_REQUIRED'`.
- **Corroborated clusters (`edge_diversity >= 2`)**: base tiers from `0.840` (`edge_diversity = 2`) up to `0.980` (`edge_diversity >= 6`), plus a source-diversity bonus (`0.015`–`0.035` scaled by distinct sources) and `+0.005` when `edge_count > cluster_size - 1`.
- **Single-rule clusters (`edge_diversity = 1`)**: `max_fidelity * connectivity_ratio`, where `connectivity_ratio = min(1.0, edge_count / max(1, cluster_size - 1))`.
- **Fan-out damping**: `min(1.0, sqrt(max(2, fanout_threshold)) / sqrt(max(2, fanout_threshold, subject_fanout)))`, clamped to `[0.05, 0.995]` and rounded to `3` decimal places (`idr_core/stages/output.py`).

Working labels live in `idr_work.lp_labels` during propagation and are persisted to `idr_out.identity_resolved_membership_current` once converged.

---

## 10. References & Further Reading

1. **Probabilistic Record Linkage:** Fellegi, I. P., & Sunter, A. B. (1969). *A Theory for Record Linkage*. Journal of the American Statistical Association, 64(328), 1183–1210.
2. **Label Propagation on Graphs:** Raghavan, U. N., Albert, R., & Kumara, S. (2007). *Near linear time algorithm to detect community structures in large-scale networks*. Physical Review E, 76(3), 036106.
3. **Parallel Connected Components:** Shiloach, Y., & Vishkin, U. (1982). *An $O(\log n)$ parallel connectivity algorithm*. Journal of Algorithms, 3(1), 57–67.
4. **Noisy-OR Evidence Aggregation:** Pearl, J. (1988). *Probabilistic Reasoning in Intelligent Systems: Networks of Plausible Inference*. Morgan Kaufmann.
5. **Entity Resolution & Blocking:** Christen, P. (2012). *Data Matching: Concepts and Techniques for Record Linkage, Entity Resolution, and Duplicate Detection*. Springer.
