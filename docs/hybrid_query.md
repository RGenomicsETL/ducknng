# Hybrid Plan Splitting & Distributed Fleet Splitting

`ducknng` exposes two SQL-level query distribution planners built over DuckDB's live parser (`json_serialize_sql` / `json_deserialize_sql`) and `ducknng`'s Arrow IPC `query_prepare` RPC:

1. **Hybrid Plan Splitting (`ducknng_hybrid_rewrite`, `ducknng_hybrid_plan`)**: splits SQL referencing both local tables and tables in registered remote schemas (`ducknng_register_remote_schema`) into maximal same-endpoint RPC subtrees with conjunctive `WHERE` predicate pushdown and automatic Arrow IPC `schema :=` injection.
2. **DuckDB-Scales-Style Fleet Splitting (`ducknng_scale_split`)**: shards file-backed queries (`read_parquet`, `read_csv`, `read_ndjson`) across a registered worker pool (`ducknng_register_worker`) with automatic two-stage partial→final aggregation (`SUM`, `COUNT`, `AVG`, `MIN`, `MAX`) and `fragments_json` output for parallel AIO dispatch.

---

## 1. Hybrid Plan Splitting

### Registry functions

| Function | Return Type | Purpose |
|---|---|---|
| `ducknng_register_remote_schema(schema_name, url[, tls_config_id[, remote_schema]])` | `BOOLEAN` | Bind a local SQL schema prefix (e.g. `'rem'`) to a remote `ducknng` server URL and optional remote schema name. |
| `ducknng_unregister_remote_schema(schema_name)` | `BOOLEAN` | Remove a remote schema binding. |
| `ducknng_list_remote_schemas()` | `TABLE(schema_name, url, tls_config_id, remote_schema)` | Inspect active remote schema bindings. |

### Planner functions

| Function | Return Type | Purpose |
|---|---|---|
| `ducknng_hybrid_rewrite(sql[, resolve_schema])` | `VARCHAR` | Rewrite SQL across local and remote schemas into directly executable `ducknng_query_rpc(...)` calls. |
| `ducknng_hybrid_plan(sql[, resolve_schema])` | `STRUCT(sql_hash, rewritten_sql, remote_fragments, pushed_predicates, endpoints)` | Return the rewritten SQL together with a plan hash, remote fragment count, pushed predicate count, and JSON array of target endpoints. |

When `resolve_schema` is `true` (the default), each remote fragment is prepared against its target endpoint via `query_prepare` and embedded with `schema := '\x...'::BLOB`, so `rewritten_sql` executes directly without manually writing `NULL::STRUCT(...)`. Pass `resolve_schema = false` for pure local AST inspection with zero network I/O.

### Rewrite optimizations

- **Maximal same-endpoint collapse:** A `SELECT`, `JOIN`, or `SUBQUERY` whose tables all belong to one remote endpoint collapses into a **single** `ducknng_query_rpc(...)` fragment pushed down to that server.
- **Safe conjunctive `WHERE` pushdown:** On mixed local+remote joins, conjunctive `AND` predicates referencing only one remote table alias are pushed inside that table's remote fragment while respecting outer-join null-preservation (`INNER` pushes both sides; `LEFT` pushes left only; `RIGHT` pushes right only; `FULL` keeps predicates on coordinator).

### Example: mixed local + remote join with predicate pushdown

```sql
-- On remote server (tcp://127.0.0.1:45210):
--   orders(id BIGINT, amount DOUBLE, region VARCHAR)
--   items(order_id BIGINT, sku VARCHAR)

CREATE TABLE local_users(id BIGINT, name VARCHAR);
INSERT INTO local_users VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');

SELECT ducknng_register_remote_schema('rem', 'tcp://127.0.0.1:45210', 0, 'main');

-- Inspect the rewritten plan (pushes `o.amount >= 30` to remote server)
SELECT ducknng_hybrid_plan(
  'SELECT u.name, o.amount
   FROM local_users u
   JOIN rem.orders o ON u.id = o.id
   WHERE o.amount >= 30
   ORDER BY u.id'
) AS plan;

-- Same-endpoint remote join collapses into 1 remote fragment (remote_fragments = 1)
SELECT ducknng_hybrid_plan(
  'SELECT o.id, o.amount, i.sku
   FROM rem.orders o
   JOIN rem.items i ON o.id = i.order_id
   ORDER BY o.id, i.sku'
) AS plan;

-- Offline AST rewrite dry-run (no RPCs)
SELECT ducknng_hybrid_rewrite(
  'SELECT u.name, o.amount FROM local_users u JOIN rem.orders o ON u.id = o.id WHERE o.amount >= 30',
  false
) AS dry_run_sql;
```

---

## 2. DuckDB-Scales Fleet Splitting (`ducknng_scale_split`)

### Worker pool functions

| Function | Return Type | Purpose |
|---|---|---|
| `ducknng_register_worker(pool_name, url[, tls_config_id])` | `BOOLEAN` | Register a remote `ducknng` worker endpoint in `pool_name`. |
| `ducknng_unregister_worker(pool_name, url)` | `BOOLEAN` | Remove a worker endpoint from `pool_name`. |
| `ducknng_list_workers()` | `TABLE(pool_name, url, tls_config_id)` | List registered worker fleet endpoints. |

### `ducknng_scale_split(sql, pool_name[, files_json[, resolve_schema]])`

Returns `STRUCT(rewritten_sql VARCHAR, fragments_json VARCHAR, workers_used BIGINT, stage VARCHAR)`:

- Expands the input file glob (or parses an explicit JSON array `files_json`) and assigns files round-robin across registered workers in `pool_name`.
- Detects decomposable aggregates (`SUM`, `COUNT` / `COUNT(*)`, `MIN`, `MAX`, `AVG` without `DISTINCT` / `HAVING`) and emits **`stage = 'two_stage_aggregate'`**:
  - Each worker computes local partial aggregates (`SUM`, `COUNT`, `MIN`, `MAX`, plus `(SUM(x), COUNT(x))` pairs for `AVG`).
  - The coordinator merges partial rows across `UNION ALL` (`SUM` of partials, `CAST(SUM(...) AS BIGINT)` for `COUNT`, `CAST(SUM(s) AS DOUBLE) / NULLIF(SUM(c), 0)` for `AVG`, `MIN`/`MAX` of partials) while preserving natural `GROUP BY`, `ORDER BY`, and `LIMIT` clauses.
- Resolves the Arrow IPC schema **once** on shard 0 (`O(1)` prepare RPCs regardless of fleet size) and reuses it across all worker fragments.
- Returns `fragments_json` (`[{"worker_url":...,"tls_config_id":...,"sql":...}, ...]`) for callers that want explicit parallel `ducknng_open_query_raw_aio` fan-out.

### Example: distributed two-stage aggregation across 2 workers

```sql
SELECT ducknng_register_worker('fleet', 'tcp://127.0.0.1:45211', 0);
SELECT ducknng_register_worker('fleet', 'tcp://127.0.0.1:45212', 0);

SELECT ducknng_scale_split(
  'SELECT grp, COUNT(*) AS n, SUM(val) AS s, AVG(val) AS m, MIN(val) AS lo, MAX(val) AS hi
   FROM read_parquet(''/data/events/*.parquet'')
   GROUP BY grp
   ORDER BY grp',
  'fleet'
) AS split;
-- split.stage        = 'two_stage_aggregate'
-- split.workers_used = 2
-- Execute split.rewritten_sql directly on the coordinator connection!
```
