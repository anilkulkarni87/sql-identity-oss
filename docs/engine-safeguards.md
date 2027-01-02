# Engine safeguards

> **When to read this:** You don't need this page to run your first POC ([Try on Your Own Data](try-on-your-own-data.md)). Read it when promoting pipelines to scheduled production runs or debugging `GRAPH_NOT_CONVERGED`, `FULL_REBUILD_REQUIRED`, or multi-column `row_group` survivorship behavior.

These checks apply to engine runs, including runs initiated through the UI, CLI,
and isolated AI previews. They do not enable identifiers or change matching rules.

## Complete graphs before publication

The engine verifies that every active edge has two labeled endpoints in the same
component. An incomplete partition raises `GRAPH_NOT_CONVERGED` and fails the run
before current outputs or source watermarks are written. Increase `max_iters` and
retry. A valid partition reached on the last allowed iteration is accepted; an
extra iteration solely to observe zero changes is not required.

This applies to deterministic matching, `external_edges` ingestion, and named lenses.
All selected lenses are prepared and validated in work tables before primary
output publication. This is a convergence safeguard, not a new cross-platform
transaction guarantee for arbitrary warehouse failures during output writes.

## Incremental configuration baseline

A successful run records a versioned matching fingerprint covering sources,
identifier mappings, exact rules, `external_edges`, profile mappings and survivorship, plus
`strict` and the global group limit. An INCR request with a different fingerprint
fails with `FULL_REBUILD_REQUIRED` before extraction and publication. Failed runs
and dry runs cannot establish a new successful production baseline.

Run one successful FULL rebuild after upgrading an existing database whose history
has no matching fingerprint. New empty databases can still start with INCR.
Iteration limits and blast-radius thresholds are retry controls and do not force
a rebuild. Exclusions and identity overrides retain their existing retroactive
incremental processing path rather than being included in this fingerprint.

## Reproducible survivorship

RECENCY, EARLIEST, PRIORITY, PRIORITY_RECENCY and LATEST_FROM_SOURCE resolve ties
using source ID and source record key, then the scalar value for repeated keys.
The source watermark supplies the default timestamp; an explicit `recency_field`
overrides it and must exist on sources supplying the attribute. The legacy
`record_updated_at` alias uses the source watermark when no physical column has
that name. FREQUENCY uses
exact counts and a stable value ordering when counts tie.

Attributes remain independent by default. To keep related fields from the same
winning source row, give them the same optional `row_group`:

```yaml
survivorship:
  - attribute: city
    strategy: RECENCY
    row_group: postal_address
  - attribute: state
    strategy: RECENCY
    row_group: postal_address
```

Group members must share a row-selection strategy, source priority and recency
field. Null fields on the winning row remain null; another row cannot fill them
independently. A group does not preserve multiple consent purposes, addresses or
transactions: those still need an appropriate data model.

A source column can be both an identifier and a profile attribute. In Sources &
Mappings, select both **Identifier** and **Attribute**, then configure the attribute
in Survivorship. Matching normalization and hashing settings do not transform the
separate profile attribute expression. Identifiers alone do not become golden
profile fields automatically.

## Metrics and compatibility

- `clusters_resolved` is the number of deterministic clusters in the evaluated
  graph. `clusters_impacted` remains its legacy API alias.
- `clusters_changed` counts distinct primary cluster IDs affected by record
  additions/removals or changes in resolved/supercluster membership. Both retired
  and new IDs count. It is not a count of profiles with changed attribute values.
- `source_tables_processed` records the verified active-source count.
- Run completion populates `ended_at`. Fractional run and stage durations are
  stored in additive `duration_seconds_precise` columns. The run-history API
  returns these as `duration_seconds`, falling back to legacy integer durations
  for older records. Existing integer columns remain compatible with old clients.

New columns are added during schema initialization/preflight. Historical timestamps,
source counts, precise durations and changed-cluster counts are not reconstructed.

See [output previews and repeatable acceptance checks](output-previews-and-evaluation.md) for source deduplication in profile aggregation, explicit data-preview budgets, grouped state output semantics and configurable label acceptance.

---

## YAML-Native Pre-Commit Circuit Breakers

Configure blast-radius safety thresholds under `circuit_breakers:` in YAML (stored in `idr_meta.config_extension`) or via CLI flags (`--max-moved-pct`, `--max-cluster-delta-pct`):

- `max_moved_entities_pct`: maximum share of previously resolved entities allowed to change cluster IDs.
- `max_cluster_delta_pct`: maximum absolute cluster count delta vs the prior baseline.
- `max_cluster_size`: absolute ceiling on the largest proposed cluster (protects against snowball merges even on an initial `FULL` run).
- `max_singleton_rate_delta_pct`: maximum percentage-point shift in singleton cluster share.

Thresholds are evaluated against `idr_work.lp_labels` and the pre-Stage-8 backup *before* any `idr_out.*_current` table is modified. Violations fail fast with `CircuitBreakerTripped` (`error_code: "CIRCUIT_BREAKER_TRIPPED"`).

## Git-for-Identity-Graph (`idr diff` & `idr rollback`)

Every successful run records a compact `(run_id, entity_key, resolved_id, recorded_at)` snapshot in `idr_out.identity_membership_history` (retention controlled by `IDR_GRAPH_HISTORY_MAX_RUNS`, default `10`; set `0` to disable):

- **`idr diff [run_a] [run_b]`** (`GET /api/runs/diff`, MCP `diff_graph_runs`): compares any two snapshots (`run_id`, prefix, `previous`/`HEAD~1`, or `current`) and reports entities added/removed/moved, `cluster_delta`, `merges_count`, `splits_count`, and zero-PII sample transitions.
- **`idr rollback <run_id> [--dry-run] [--restore-config]`** (`POST /api/runs/{run_id}/rollback`, MCP `rollback_identity_graph`): previews or restores `idr_out.identity_resolved_membership_current` and `idr_out.identity_clusters_current`, logs a `ROLLBACK` audit row in `idr_out.run_history`, and snapshots itself so even rollbacks are reversible.

## Operational Caveats & Recovery

1. **Stuck Advisory Run Lock**: If a pipeline process terminates abruptly before releasing `__idr_run_lock__`, subsequent runs wait until `lock_ttl_seconds` expires (default `3600`s). To recover immediately once you have confirmed no run is active, pass `force_unlock=True` (`RunConfig(force_unlock=True)`) or run:
   ```sql
   DELETE FROM idr_meta.run_state WHERE table_id = '__idr_run_lock__';
   ```
2. **When to Run `FULL` Mode**: After schema migrations, changing matching rules/canonicalizers, or removing a source table, run `--mode FULL` so `identity_resolved_membership_current`, `identity_edges_current`, and `identity_clusters_current` match source state exactly. For soft-deleted or CDC tombstone rows on watermarked sources, configure `deleted_column` or `is_deleted_expr` so `INCR` mode splits affected clusters, retires profiles, and advances watermarks automatically without needing periodic `FULL` rebuilds.
3. **RTBF Cluster Blast Radius**: `PrivacyManager.forget` purges the entire connected cluster containing the requested subject. Always preview with `dry_run=True` first so you can catch and split any over-merged hub cluster before executing a live deletion.
