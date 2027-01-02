# Real-Time Resolution & Hot Overlay

`sql-identity-oss` supports an **opt-in, sub-10ms real-time single-entity resolution engine** backed by a pluggable `ServingStore`. It pairs the warehouse batch graph (`duckdb`, `snowflake`, `bigquery`, `databricks`) with a disk-backed or external serving layer so you can resolve incoming events in real time—without loading millions of profiles into Python RAM and without mutating `idr_out.*_current` on the request path.

> **Strictly opt-in.** Real-time resolution is disabled by default (`enabled: false`). When disabled, batch runs incur zero extra tables, zero background threads, zero overhead, and zero new mandatory dependencies.

---

## Architecture

```mermaid
flowchart LR
    subgraph WH["Warehouse (DuckDB | Snowflake | BigQuery | Databricks)"]
        OUT["idr_out.*_current + crosswalk / activation_delta"]
        META["idr_meta.* (rules, exclusions, overrides, suppression)"]
        STAGE["Optional: write_back_table"]
    end

    subgraph SYNC["Chunked Keyset Bootstrap & O(Δ) Sync"]
        BOOT["Keyset Pagination (default 50k rows/chunk)"]
    end

    subgraph STORE["Pluggable ServingStore (20M–200M+ Profiles)"]
        SQ["sqlite (WAL Disk B-Tree)"]
        PG["postgres (Lakebase / Cloud SQL / Self-Hosted)"]
        RD["redis (Sharded Cluster)"]
    end

    subgraph API["Stateless Serving Interfaces"]
        ENG["RealtimeIdentityEngine (<10 MB metadata cache)"]
        REST["FastAPI /api/realtime/*"]
        CLI["idr realtime sync|resolve|status|flush|benchmark"]
        MCP["MCP resolve_entity_360 (fast-path)"]
    end

    OUT --> BOOT
    META --> ENG
    BOOT --> STORE
    STORE <--> ENG
    ENG --> REST
    ENG --> CLI
    ENG --> MCP
    ENG -. "Opt-in flush only" .-> STAGE
```

- **Tiny RAM metadata cache (`<10 MB`):** Only rules (`EXACT` + `COMPOSITE_EXACT`), exclusions, overrides, source `entity_kind` mappings, and RTBF suppression hashes live in Python memory.
- **Overlay-only by default:** Real-time writes (`update_index=True`) are stored as `provisional=True` inside the `ServingStore` and automatically reconciled to `provisional=False` when the next batch `INCR` sync arrives. `idr_out.*_current` tables are never mutated by HTTP requests.
- **Opt-in landing-table flush:** Set `write_back_table` if you want `idr realtime flush` / `POST /api/realtime/flush` to append buffered provisional events to a separate landing table for downstream ingestion.

---

## Serving Store Backends & Live Benchmarks

| Backend | Target Scale | Dependency | Warehouse Fit |
| --- | --- | --- | --- |
| **`sqlite`** (default) | 1M–25M profiles (single NVMe node, WAL + B-tree) | Built-in (`sqlite3`) | DuckDB, local dev, single-node Snowflake/BQ/DBX |
| **`postgres`** | 20M–200M+ profiles (multi-replica HA) | `pip install "sql-identity-resolution[realtime-postgres]"` | **Databricks Lakebase**, **GCP Cloud SQL / AlloyDB**, **Snowflake Postgres**, self-hosted Postgres 14+ |
| **`redis`** | 20M–500M+ profiles (sharded cluster) | `pip install "sql-identity-resolution[realtime-redis]"` | Any of the 4 warehouses |
| **Custom plugin** | Custom (Hybrid Tables, Bigtable, DynamoDB) | `idr.realtime_stores` entry point | Any |

### Measured Local Benchmarks (5,200 Entities → 2,707 Clusters, 10,614 Identifiers)

Measured locally over Unix sockets against a real DuckDB warehouse (`500` read-only lookups including golden profile fetch, `0` Hot-vs-Cold parity mismatches across all 3 stores):

| Store | Full Chunked Sync | Incremental `O(Δ)` Sync | Throughput | p50 | p95 | p99 |
| --- | --- | --- | --- | --- | --- | --- |
| **SQLite WAL** (on-disk) | 82.1 ms | — | 16,846 rps | 0.061 ms | 0.074 ms | 0.111 ms |
| **PostgreSQL 17.2** (`psycopg`) | 149.8 ms | 4.3 ms | 5,624 rps | 0.175 ms | 0.226 ms | 0.302 ms |
| **Redis 8.12.2** (`redis-py`) | 306.3 ms | 4.5 ms | 1,820 rps | 0.590 ms | 0.640 ms | 0.761 ms |

> Remote cloud databases (Lakebase, Cloud SQL, ElastiCache/Memorystore) will add network RTT per round-trip. Install `psycopg[binary,pool]` (included in `[realtime-postgres]`) for connection pooling under high concurrency.

---

## Installation & Configuration

### Optional Extras

```bash
# Built-in SQLite WAL (zero extra dependencies)
pip install -e ".[duckdb,api]"

# PostgreSQL / Databricks Lakebase / Cloud SQL
pip install -e ".[realtime-postgres]"

# Redis / Redis Cluster
pip install -e ".[realtime-redis]"
```

### YAML Configuration (`idr_config.yaml`)

Add an optional `realtime:` block (persisted in `idr_meta.config_extension['realtime']`). Keep secrets in environment variables via `dsn_env` / `redis_url_env` rather than inline YAML.

```yaml
realtime:
  enabled: true
  backend: postgres                  # sqlite | postgres | redis | <plugin>
  sqlite_path: .idr_realtime/serving.db
  dsn_env: IDR_REALTIME_DSN          # Postgres DSN read from env (never stored in warehouse)
  postgres_schema: idr_realtime
  redis_url_env: IDR_REALTIME_REDIS_URL
  redis_prefix: idr:rt
  sync_batch_size: 50000             # Keyset pagination chunk size
  auto_sync_after_run: false         # If true, runs O(Δ) sync after successful batch runs
  include_golden_profiles: true
  write_back_table: null             # Optional landing table for `flush` (default: overlay-only)
  max_provisional_ttl_seconds: 86400
```

### Environment Variable Overrides

| Variable | Effect |
| --- | --- |
| `IDR_REALTIME_ENABLED` | `true`/`1` or `false`/`0` override |
| `IDR_REALTIME_BACKEND` | `sqlite`, `postgres`, `redis`, or custom plugin name |
| `IDR_REALTIME_SQLITE_PATH` | Path to WAL SQLite serving database |
| `IDR_REALTIME_DSN` | Postgres / Lakebase connection string (default `dsn_env`) |
| `IDR_REALTIME_POSTGRES_SCHEMA` | Postgres schema (default `idr_realtime`) |
| `IDR_REALTIME_REDIS_URL` | Redis / Valkey connection URL (default `redis_url_env`) |
| `IDR_REALTIME_REDIS_PREFIX` | Redis key prefix (default `idr:rt`) |
| `IDR_REALTIME_WRITE_BACK_TABLE` | Optional landing table FQN for `flush` |
| `IDR_REALTIME_AUTO_SYNC` | Enable/disable post-run incremental sync |

---

## 4-Warehouse Deployment Recipes

- **DuckDB + SQLite WAL (Local / Single-Node):** Set `backend: sqlite` and `sqlite_path: .idr_realtime/serving.db` — zero external infrastructure.
- **Databricks + Lakebase Postgres:** Provision a Lakebase Postgres instance, export `IDR_REALTIME_DSN`, and set `backend: postgres`. Run `idr realtime sync --full` once, then enable `auto_sync_after_run: true` (or schedule `idr realtime sync`).
- **BigQuery + Cloud SQL / AlloyDB (or Memorystore Redis):** Export `IDR_REALTIME_DSN` (`backend: postgres`) or `IDR_REALTIME_REDIS_URL` (`backend: redis`). Keyset pagination expands composite comparisons explicitly for full BigQuery compatibility.
- **Snowflake + Postgres (or Redis):** Export `IDR_REALTIME_DSN` / `IDR_REALTIME_REDIS_URL`. All sync queries use single-statement execution and dialect-specific string types (`VARCHAR` / `STRING`).

---

## Usage Examples

### CLI (`idr realtime`)

```bash
# 1. Initial bounded-RAM keyset bootstrap (run once)
idr realtime sync --full -p duckdb --db warehouse.duckdb

# 2. Incremental O(Δ) sync after batch INCR runs
idr realtime sync -p duckdb --db warehouse.duckdb

# 3. Resolve a single entity (supports multi-valued --id, --entity-kind, --issuer, --read-only)
idr realtime resolve \
  --entity-key web:checkout_99 \
  --id EMAIL=Alice+promo@example.com \
  --id PHONE=+1-555-234-0001 \
  -p duckdb --db warehouse.duckdb

# 4. Inspect store counts, sync watermark, and p50/p95/p99 latency (secrets redacted)
idr realtime status -p duckdb --db warehouse.duckdb

# 5. Flush provisional events (only when write_back_table is configured)
idr realtime flush -p duckdb --db warehouse.duckdb

# 6. Run disk-backed latency benchmark + end-to-end Hot-vs-Cold parity check
idr realtime benchmark --events 1000 --verify-parity
```

### REST API (`/api/realtime/*`)

All endpoints return `503` (or `{"enabled": false}` on `/status`) when disabled, enforce RBAC (`IDR_ENFORCE_RBAC=true`) for `update_index=true`, `/sync`, and `/flush`, and mask returned identifiers and profile fields when `IDR_PII_ACCESS=masked` (default).

```bash
# Check status
curl http://localhost:8000/api/realtime/status

# Resolve single entity (read-only lookup for viewer role)
curl -X POST http://localhost:8000/api/realtime/resolve \
  -H "Content-Type: application/json" \
  -d '{
    "entity_key": "web:checkout_99",
    "identifiers": {"EMAIL": ["alice+promo@example.com", "alt@example.com"]},
    "update_index": false,
    "include_profile": true
  }'

# Batch resolve (up to 100 entities)
curl -X POST http://localhost:8000/api/realtime/resolve/batch \
  -H "Content-Type: application/json" \
  -d '{"items": [{"entity_key": "web:1", "identifiers": {"EMAIL": "alice@example.com"}}]}'

# Sync incremental deltas (write role required)
curl -X POST http://localhost:8000/api/realtime/sync \
  -H "Content-Type: application/json" \
  -d '{"full": false}'
```

### Python SDK & MCP Fast-Path

```python
from idr_core.adapters.duckdb import DuckDBAdapter
from idr_core.realtime import RealtimeIdentityEngine

adapter = DuckDBAdapter("warehouse.duckdb")
engine = RealtimeIdentityEngine(adapter=adapter)
result = engine.resolve(
    "web:checkout_99",
    {"EMAIL": "Alice+promo@example.com"},
    entity_kind="person",
)
print(result.resolved_id, result.resolution_type, result.provisional, result.latency_ms)
engine.close()
```

When real-time resolution is enabled and hydrated, the MCP tool `resolve_entity_360` automatically serves lookups from the `ServingStore` (`served_via: "realtime:<backend>"`) and falls back transparently to warehouse SQL otherwise.

### Real-Time ServingStore Playground UI (`/realtime`)

Launch `idr ui` and open **Real-Time** (`/realtime`) in the sidebar to:
- View live `ServingStore` status (backend, indexed entities, identifier keys, provisional count) or follow the inline setup snippet when disabled.
- Trigger **Incremental Sync**, **Full Sync**, or **Flush Provisional** actions in one click.
- Test single-entity lookups interactively with `update_index` / `include_profile` toggles, sub-ms latency badges, clickable links to `/explorer?cluster=...`, Golden Profile JSON preview, and a rolling lookup history.

---

## Hot-vs-Cold Parity & Privacy Guarantees

The Python resolver mirrors the warehouse SQL engine across all core matching semantics:

- **Canonicalization:** `canonicalize_value_py()` matches `build_canonicalize_expr()` 1:1 (including `SENTINEL_VALUES` such as `redacted`, `<7`-digit phone filtering, `EMAIL_STRIP_PLUS`, `PHONE_US_10`, and `issuer` prefixing `UPPER(TRIM(issuer))|norm`).
- **Composite Rules:** `build_composite_token_py()` matches length-prefixed, SHA-256-hashed `COMPOSITE_EXACT` SQL tokens 1:1.
- **Isolation & Scoping:** Reverse index keys are partitioned by `(entity_kind, identifier_type, value_norm)` so distinct entity kinds never cross-merge; multi-valued identifiers are fully supported.
- **Exclusions & Guardrails:** Enforces `EXACT`, substring/wildcard `LIKE`, and `REGEX` exclusions plus `max_group_size` supernode skips.
- **Overrides & Determinism:** Enforces `FORCE_LINK`, `DO_NOT_LINK`, and `ISOLATE`, and applies bijective largest-cluster-wins ordering (`cluster_size DESC, created_at ASC, resolved_id ASC`).
- **RTBF Compliance:** Calling `PrivacyManager.forget()` automatically evicts purged `entity_key`s and `resolved_id`s from the active `ServingStore`, and future lookups against suppressed keys return `resolution_type: "SUPPRESSED"`.
