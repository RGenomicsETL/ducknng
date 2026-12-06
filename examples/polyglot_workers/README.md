# Workers in any language

A ducknng client needs nothing from the other end but an NNG socket, the
22-byte ducknng frame and Arrow IPC. This example serves DuckDB table
functions from an R process and a Python process, each a single file with no
ducknng code in it:

- [`worker.R`](worker.R): `nanonext` and `nanoarrow`, 69 lines.
- [`worker.py`](worker.py): `pynng` and `pyarrow`, 64 lines.

Both implement the manifest request and the query session methods
(`query_open`, `fetch`, `close`) from [`docs/protocol.md`](../../docs/protocol.md),
and both serve the same two functions: `gen`, which produces rows, and
`filter_positive`, which takes a relation and returns the rows above zero.

[`demo.sql`](demo.sql) uses them from stock DuckDB with the ducknng extension:

```sh
make release
sh examples/polyglot_workers/run.sh /path/to/duckdb
```

## What the demo shows

**A catalog from the worker's manifest.** One query reads each worker's
manifest and writes a table macro per function into a schema named after the
worker:

```
schema_name,function_name,parameters
py,filter_positive,[input]
py,gen,[n]
r,filter_positive,[input]
r,gen,[n]
```

**Table functions served by Python and by R.**

```sql
SELECT * FROM py.gen(3);
-- 0.0,0.0 / 1.0,0.5 / 2.0,1.0
SELECT sum(value) AS total FROM r.gen(1000000);
-- 249999750000.0
```

**A relation in, a relation out.** The caller evaluates the relation and sends
it as Arrow, so the worker sees the caller's `TEMP` table and its uncommitted
`DELETE`:

```sql
CREATE TEMP TABLE calls AS SELECT * FROM (VALUES (-1), (0), (2), (7)) t(value);
BEGIN;
DELETE FROM calls WHERE value = 7;
SET VARIABLE input = (SELECT {'value': list(value)} FROM calls);
SELECT * FROM py.filter_positive(getvariable('input'));  -- 2
SELECT * FROM r.filter_positive(getvariable('input'));   -- 2
ROLLBACK;
```

**One query over three workers**, two on a local socket and one over TCP:

```
worker,n,total
python ipc,2000000,999999500000.0
r ipc,2000000,999999500000.0
r tcp,2000000,999999500000.0
```

The same client functions reach a DuckDB that runs `ducknng_start_server()`.
Between two DuckDB processes the session can carry DuckDB's own Quack batches
in place of Arrow (`ducknng_query_rpc_mode(..., 'ducknng_quack_batch', ...)`),
which keeps every DuckDB logical type.

## Measured

One client reading 20,000,000 rows of two `DOUBLE` columns (320 MB) in 1,048,576
row batches, DuckDB CLI 1.5.6 on a 20-core Linux machine, three runs each:

| Other end | Transport | Time | Rows per second |
|---|---|---|---|
| R worker | `ipc://` | 0.75 to 0.96 s | 21 to 27 million |
| R worker | `tcp://127.0.0.1` | 1.15 s | 17 million |
| Python worker | `ipc://` | 1.38 to 1.55 s | 13 to 14 million |
| DuckDB server, Arrow | `ipc://` | 0.96 to 1.00 s | 20 million |
| DuckDB server, Quack batches | `ipc://` | 0.80 s | 25 million |
| Same query in process | | 0.43 s | 46 million |

The times include producing the rows; the Python worker builds its arrays from
a Python `range`. Sending a 10,000,000-row `INTEGER` relation to the Python
worker and reading back the 4,999,999 positive values took 2.7 s.

## Limits

- **The relation argument is materialised first.** DuckDB rejects a subquery
  as a table function argument, and the C extension API has no relation
  parameter, so the caller puts the relation in a variable or a prepared
  parameter as a struct of lists. It is sent whole, not streamed.
- **The catalog is a set of macros**, written once from the manifest. There is
  no `ATTACH`, and DuckDB's optimizer pushes no filter or projection into a
  worker.
- **One request, one reply.** Each batch is a REQ/REP round trip on one
  stream; nothing here uses shared memory or parallel streams.
