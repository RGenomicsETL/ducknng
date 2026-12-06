.bail off
LOAD 'build/release/ducknng.duckdb_extension';

-- A catalog from the worker's manifest: one table macro per function.
CREATE SCHEMA py;
CREATE SCHEMA r;
.mode list
.header off
.once /tmp/ducknng-polyglot/catalog.sql
SELECT format('CREATE MACRO {}.{}({}) AS TABLE SELECT * FROM {}(''{}'', {}, {}0::UBIGINT, schema := NULL::STRUCT({}));',
              w.name, f->>'name', coalesce(f->>'args', 'input'),
              CASE WHEN f->>'input' IS NULL THEN 'ducknng_query_rpc' ELSE 'ducknng_query_rpc_params' END,
              w.url,
              CASE WHEN f->>'args' IS NULL THEN '''' || (f->>'name') || '''' ELSE '''' || (f->>'name') || ' '' || ' || (f->>'args') END,
              CASE WHEN f->>'input' IS NULL THEN '' ELSE 'input, ' END,
              f->>'schema')
FROM (VALUES ('py', 'ipc:///tmp/ducknng-polyglot/py.sock'), ('r', 'ipc:///tmp/ducknng-polyglot/r.sock')) w(name, url),
     LATERAL (SELECT unnest(from_json(ducknng_frame_payload_text(ducknng_get_rpc_manifest_raw(w.url, 0::UBIGINT))::JSON->'functions', '["JSON"]')) AS f);
.read /tmp/ducknng-polyglot/catalog.sql
.mode csv
.header on
SELECT schema_name, function_name, parameters FROM duckdb_functions() WHERE schema_name IN ('py', 'r') ORDER BY ALL;

-- Table functions served by Python and by R.
SELECT * FROM py.gen(3);
SELECT sum(value) AS total FROM r.gen(1000000);

-- A relation in, a relation out. The caller evaluates the relation, so its
-- TEMP table and its uncommitted DELETE are what the worker sees.
CREATE TEMP TABLE calls AS SELECT * FROM (VALUES (-1), (0), (2), (7)) t(value);
BEGIN;
DELETE FROM calls WHERE value = 7;
SET VARIABLE input = (SELECT {'value': list(value)} FROM calls);
SELECT * FROM py.filter_positive(getvariable('input'));
SELECT * FROM r.filter_positive(getvariable('input'));
ROLLBACK;

-- One query over three workers: Python and R on a local socket, R over TCP.
SELECT worker, count(*) AS n, sum(value) AS total FROM (
  SELECT 'python ipc' AS worker, * FROM py.gen(2000000)
  UNION ALL SELECT 'r ipc', * FROM r.gen(2000000)
  UNION ALL SELECT 'r tcp', * FROM ducknng_query_rpc('tcp://127.0.0.1:45731', 'gen 2000000', 0::UBIGINT, schema := NULL::STRUCT(id DOUBLE, value DOUBLE))
) GROUP BY ALL ORDER BY ALL;
