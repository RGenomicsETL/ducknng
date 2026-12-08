
<!-- docs/hybrid_query.md is generated from docs/hybrid_query.Rmd. Please edit that file -->

# Hybrid Plan Splitting & Distributed Fleet Splitting

`ducknng` exposes two SQL-level query distribution planners built over
DuckDB’s live parser (`json_serialize_sql` / `json_deserialize_sql`) and
`ducknng`’s Arrow IPC `query_prepare` RPC:

1.  **Hybrid Plan Splitting (`ducknng_hybrid_rewrite`,
    `ducknng_hybrid_plan`)**: splits SQL referencing both local tables
    and tables in registered remote schemas
    (`ducknng_register_remote_schema`) into maximal same-endpoint RPC
    subtrees with conjunctive `WHERE` predicate pushdown and automatic
    Arrow IPC `schema :=` injection.
2.  **DuckDB-Scales-Style Fleet Splitting (`ducknng_scale_split`)**:
    shards file-backed queries (`read_parquet`, `read_csv`,
    `read_ndjson`) across a registered worker pool
    (`ducknng_register_worker`) with automatic two-stage partial→final
    aggregation (`SUM`, `COUNT`, `AVG`, `MIN`, `MAX`) and
    `fragments_json` output for parallel AIO dispatch.

Render this document live from the repository root with
`make hybrid_query_rdm`. Every plan, rewritten query, and result table
below is executed against two live `ducknng` servers at render time.

------------------------------------------------------------------------

## 1. Hybrid Plan Splitting

### Registry functions

| Function                                                                             | Return Type                                             | Purpose                                                                                                         |
|--------------------------------------------------------------------------------------|---------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| `ducknng_register_remote_schema(schema_name, url[, tls_config_id[, remote_schema]])` | `BOOLEAN`                                               | Bind a local SQL schema prefix (e.g. `'rem'`) to a remote `ducknng` server URL and optional remote schema name. |
| `ducknng_unregister_remote_schema(schema_name)`                                      | `BOOLEAN`                                               | Remove a remote schema binding.                                                                                 |
| `ducknng_list_remote_schemas()`                                                      | `TABLE(schema_name, url, tls_config_id, remote_schema)` | Inspect active remote schema bindings.                                                                          |

### Planner functions

| Function                                        | Return Type                                                                       | Purpose                                                                                                                                |
|-------------------------------------------------|-----------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------|
| `ducknng_hybrid_rewrite(sql[, resolve_schema])` | `VARCHAR`                                                                         | Rewrite SQL across local and remote schemas into directly executable `ducknng_query_rpc(...)` calls.                                   |
| `ducknng_hybrid_plan(sql[, resolve_schema])`    | `STRUCT(sql_hash, rewritten_sql, remote_fragments, pushed_predicates, endpoints)` | Return the rewritten SQL together with a plan hash, remote fragment count, pushed predicate count, and JSON array of target endpoints. |

When `resolve_schema` is `true` (the default), each remote fragment is
prepared against its target endpoint via `query_prepare` and embedded
with `schema := '\x...'::BLOB`, so `rewritten_sql` executes directly
without manually writing `NULL::STRUCT(...)`. Pass
`resolve_schema = false` for pure local AST inspection with zero network
I/O.

### Rewrite optimizations

- **Maximal same-endpoint collapse:** A `SELECT` or `SUBQUERY` whose
  tables and expression subqueries all belong to one remote endpoint
  collapses into a **single** `ducknng_query_rpc(...)` fragment pushed
  down to that server.
- **Safe conjunctive `WHERE` pushdown:** On mixed local+remote joins,
  pure conjunctive `AND` predicates referencing only one unambiguous
  remote table alias are pushed inside that table’s remote fragment
  while respecting outer-join null-preservation (`INNER` pushes both
  sides; `LEFT` pushes left only; `RIGHT` pushes right only; `FULL`
  keeps predicates on the coordinator) and keeping local subqueries
  local.

### Live example: mixed local + remote join with predicate pushdown

Register remote server `w1` (holding `orders` and `items`) under logical
schema `'rem'`, inspect the plan, and execute `plan$rewritten_sql`
directly on the coordinator:

``` r
DBI::dbGetQuery(
  coord,
  "SELECT ducknng_register_remote_schema('rem', ?, 0::UBIGINT, 'main') AS ok",
  params = list(w1_url)
)
#>     ok
#> 1 TRUE

# 1. Mixed local + remote join: pushes `o.amount >= 30` into the remote fragment
q_mixed <- "
  SELECT u.name, o.amount, o.region
  FROM local_users u
  JOIN rem.orders o ON u.id = o.id
  WHERE o.amount >= 30
  ORDER BY u.id
"
plan_mixed <- DBI::dbGetQuery(coord, "SELECT ducknng_hybrid_plan(?) AS p", params = list(q_mixed))$p

knitr::kable(data.frame(
  remote_fragments = plan_mixed$remote_fragments,
  pushed_predicates = plan_mixed$pushed_predicates,
  endpoints = length(jsonlite::fromJSON(plan_mixed$endpoints))
))
```

| remote_fragments | pushed_predicates | endpoints |
|-----------------:|------------------:|----------:|
|                1 |                 1 |         1 |

``` r

# Execute the rewritten SQL directly on the coordinator (no manual schema needed):
res_mixed <- DBI::dbGetQuery(coord, plan_mixed$rewritten_sql[[1L]])
knitr::kable(res_mixed)
```

| name  | amount | region |
|:------|-------:|:-------|
| bob   |     45 | south  |
| carol |     80 | west   |

### Live example: whole same-endpoint collapse and offline AST dry-run

When every table in a query resides on the same remote endpoint, the
entire query (including the `JOIN` and `ORDER BY`) collapses into
**one** remote fragment (`remote_fragments = 1`). Passing
`resolve_schema = false` performs pure local AST inspection with zero
network I/O:

``` r
q_remote_only <- "
  SELECT o.id, o.amount, i.sku
  FROM rem.orders o
  JOIN rem.items i ON o.id = i.order_id
  ORDER BY o.id, i.sku
"
plan_collapse <- DBI::dbGetQuery(coord, "SELECT ducknng_hybrid_plan(?) AS p", params = list(q_remote_only))$p
knitr::kable(data.frame(
  remote_fragments = plan_collapse$remote_fragments,
  pushed_predicates = plan_collapse$pushed_predicates
))
```

| remote_fragments | pushed_predicates |
|-----------------:|------------------:|
|                1 |                 0 |

``` r

res_collapse <- DBI::dbGetQuery(coord, plan_collapse$rewritten_sql[[1L]])
knitr::kable(res_collapse)
```

|  id | amount | sku   |
|----:|-------:|:------|
|   1 |     10 | sku-a |
|   2 |     45 | sku-b |
|   2 |     45 | sku-c |
|   3 |     80 | sku-d |

``` r

# Offline dry-run (resolve_schema = false, zero RPCs):
dry_sql <- DBI::dbGetQuery(
  coord,
  "SELECT ducknng_hybrid_rewrite(?, false) AS sql",
  params = list("SELECT u.name, o.amount FROM local_users u JOIN rem.orders o ON u.id = o.id WHERE o.amount >= 30")
)$sql[[1L]]
cat(dry_sql, "\n")
#> SELECT u."name", o.amount FROM (local_users AS u INNER JOIN ducknng_query_rpc('tcp://127.0.0.1:41941', 'SELECT * FROM main.orders AS o WHERE (o.amount >= 30)', 0) AS o ON ((u.id = o.id)))
```

### Live example: local subquery stays local while remote predicate pushes down

``` r
q_sub <- "
  SELECT o.id, o.amount
  FROM rem.orders o
  WHERE o.id IN (SELECT u.id FROM local_users u WHERE u.name IN ('bob', 'carol'))
    AND o.amount >= 30
  ORDER BY o.id
"
plan_sub <- DBI::dbGetQuery(coord, "SELECT ducknng_hybrid_plan(?) AS p", params = list(q_sub))$p
knitr::kable(data.frame(
  remote_fragments = plan_sub$remote_fragments,
  pushed_predicates = plan_sub$pushed_predicates
))
```

| remote_fragments | pushed_predicates |
|-----------------:|------------------:|
|                1 |                 1 |

``` r
knitr::kable(DBI::dbGetQuery(coord, plan_sub$rewritten_sql[[1L]]))
```

|  id | amount |
|----:|-------:|
|   2 |     45 |
|   3 |     80 |

------------------------------------------------------------------------

## 2. DuckDB-Scales Fleet Splitting (`ducknng_scale_split`)

### Worker pool functions

| Function                                                   | Return Type                            | Purpose                                                     |
|------------------------------------------------------------|----------------------------------------|-------------------------------------------------------------|
| `ducknng_register_worker(pool_name, url[, tls_config_id])` | `BOOLEAN`                              | Register a remote `ducknng` worker endpoint in `pool_name`. |
| `ducknng_unregister_worker(pool_name, url)`                | `BOOLEAN`                              | Remove a worker endpoint from `pool_name`.                  |
| `ducknng_list_workers()`                                   | `TABLE(pool_name, url, tls_config_id)` | List registered worker fleet endpoints.                     |

### `ducknng_scale_split(sql, pool_name[, files_json[, resolve_schema]])`

Returns
`STRUCT(rewritten_sql VARCHAR, fragments_json VARCHAR, workers_used BIGINT, stage VARCHAR)`:

- Expands the input file glob (or parses an explicit JSON array
  `files_json`) and assigns files round-robin across registered workers
  in `pool_name`.
- Detects decomposable aggregates (`SUM`, `COUNT` / `COUNT(*)`, `MIN`,
  `MAX`, `AVG`) and emits **`stage = 'two_stage_aggregate'`**:
  - Each worker computes local partial aggregates (`SUM`, `COUNT`,
    `MIN`, `MAX`, plus `(SUM(x), COUNT(x))` pairs for `AVG`).
  - The coordinator merges partial rows across `UNION ALL` (`SUM` of
    partials, `CAST(SUM(...) AS BIGINT)` for `COUNT`,
    `CAST(SUM(s) AS DOUBLE) / NULLIF(SUM(c), 0)` for `AVG`, `MIN`/`MAX`
    of partials) while preserving `GROUP BY` (including group keys
    omitted from `SELECT`), `ORDER BY`, `LIMIT`, and `OFFSET`.
- Rejects non-decomposable constructs (`DISTINCT`, `HAVING`, `QUALIFY`,
  window functions, `FILTER`, `GROUPING SETS`, nested aggregates, or
  non-decomposable aggregates such as `MEDIAN`/`STRING_AGG`) explicitly
  rather than returning wrong partial results.
- Resolves the Arrow IPC schema **once** on shard 0 (`O(1)` prepare RPCs
  regardless of fleet size) and reuses it across all worker fragments.
- Returns `fragments_json`
  (`[{"worker_url":...,"tls_config_id":...,"sql":...}, ...]`) for
  callers that want explicit parallel `ducknng_open_query_raw_aio`
  fan-out.

### Live example: distributed two-stage aggregation across 2 workers over 4 Parquet files

``` r
DBI::dbGetQuery(coord, "SELECT ducknng_register_worker('fleet', ?, 0::UBIGINT)", params = list(w1_url))
#>   ducknng_register_worker('fleet', $1, CAST(0 AS UBIGINT))
#> 1                                                     TRUE
DBI::dbGetQuery(coord, "SELECT ducknng_register_worker('fleet', ?, 0::UBIGINT)", params = list(w2_url))
#>   ducknng_register_worker('fleet', $1, CAST(0 AS UBIGINT))
#> 1                                                     TRUE

q_scale <- sprintf(
  "SELECT grp, COUNT(*) AS n, SUM(val) AS s, AVG(val) AS m, MIN(val) AS lo, MAX(val) AS hi
   FROM read_parquet('%s/part_*.parquet')
   GROUP BY grp
   ORDER BY grp",
  scale_dir
)

sp <- DBI::dbGetQuery(coord, "SELECT ducknng_scale_split(?, 'fleet') AS sp", params = list(q_scale))$sp
frags <- jsonlite::fromJSON(sp$fragments_json[[1L]])

knitr::kable(data.frame(
  stage = sp$stage[[1L]],
  workers_used = sp$workers_used[[1L]],
  shard_count = nrow(frags)
))
```

| stage               | workers_used | shard_count |
|:--------------------|-------------:|------------:|
| two_stage_aggregate |            2 |           2 |

``` r

# Show the exact partial-aggregate SQL dispatched to each worker:
for (i in seq_len(nrow(frags))) {
  cat(sprintf("Shard %d SQL:\n  %s\n", i, gsub(scale_dir, "<scale_dir>", frags$sql[[i]], fixed = TRUE)))
}
#> Shard 1 SQL:
#>   SELECT grp, count_star() AS n, sum(val) AS s, sum(val) AS __p2_s, count(val) AS __p2_c, min(val) AS lo, max(val) AS hi FROM read_parquet(list_value('<scale_dir>/part_1.parquet', '<scale_dir>/part_3.parquet')) GROUP BY grp
#> Shard 2 SQL:
#>   SELECT grp, count_star() AS n, sum(val) AS s, sum(val) AS __p2_s, count(val) AS __p2_c, min(val) AS lo, max(val) AS hi FROM read_parquet(list_value('<scale_dir>/part_2.parquet', '<scale_dir>/part_4.parquet')) GROUP BY grp

# Execute the distributed two-stage plan and compare against a direct local scan:
res_dist <- DBI::dbGetQuery(coord, sp$rewritten_sql[[1L]])
res_ref  <- DBI::dbGetQuery(coord, q_scale)
stopifnot(identical(res_dist$n, res_ref$n),
          isTRUE(all.equal(res_dist$s, res_ref$s)),
          isTRUE(all.equal(res_dist$m, res_ref$m)),
          isTRUE(all.equal(res_dist$lo, res_ref$lo)),
          isTRUE(all.equal(res_dist$hi, res_ref$hi)))
knitr::kable(res_dist)
```

| grp |   n |   s |    m |  lo |  hi |
|----:|----:|----:|-----:|----:|----:|
|   0 |   4 |  30 | 7.50 |   3 |  12 |
|   1 |   8 |  50 | 6.25 |   1 |  16 |
|   2 |   8 |  70 | 8.75 |   2 |  20 |

### Live example: explicit rejection of non-decomposable fleet queries

``` r
check_reject <- function(sql_text) {
  tryCatch({
    DBI::dbGetQuery(coord, "SELECT ducknng_scale_split(?, 'fleet')", params = list(sql_text))
    "unexpectedly accepted"
  }, error = function(e) {
    sub("^.*(ducknng: [^\n]+).*$", "\\1", conditionMessage(e))
  })
}

knitr::kable(data.frame(
  query_shape = c("COUNT(DISTINCT val)", "GROUP BY ... HAVING"),
  planner_response = c(
    check_reject(sprintf("SELECT COUNT(DISTINCT val) FROM read_parquet('%s/part_*.parquet')", scale_dir)),
    check_reject(sprintf("SELECT grp, SUM(val) FROM read_parquet('%s/part_*.parquet') GROUP BY grp HAVING SUM(val) > 10", scale_dir))
  )
))
```

| query_shape         | planner_response                                                                  |
|:--------------------|:----------------------------------------------------------------------------------|
| COUNT(DISTINCT val) | ducknng: scale_split does not support DISTINCT/FILTER/non-decomposable aggregates |
| GROUP BY … HAVING   | ducknng: scale_split does not support HAVING                                      |
