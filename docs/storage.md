
<!-- docs/storage.md is generated from docs/storage.Rmd using duckknit. Please edit that file -->

# VFS & Object Store Primitives

`ducknng` provides two complementary storage layers in pure C11:

1.  **Uniform VFS Streaming (`ducknng_vfs_*`)**: five streaming
    primitives built directly on DuckDB’s stable C API v1.5.6+
    `duckdb_file_system`, working identically across every registered
    DuckDB VFS (`local`, `s3://`, `gcs://`, `az://`, `hf://`,
    `http(s)://`).
2.  **Coherent Object Store (`ducknng_obj_*`)**: six uniform
    object-store verbs (`stat`, paginated `ls`, `get`/`get_file`,
    `put`/`put_file`, `delete`) with identical conditional CAS semantics
    (`If-None-Match: *`, `If-Match: <etag>`) across **both** local POSIX
    directories and S3-compatible buckets (AWS S3, MinIO, Cloudflare R2,
    GCS S3-interop) via pure-C11 AWS SigV4 (Mbed TLS HMAC-SHA256 +
    SHA-256).

Render this document live from the repository root with
`make storage_rdm`. Every SQL output table below is produced by live
DuckDB execution at render time.

------------------------------------------------------------------------

## 1. Uniform VFS Streaming (`ducknng_vfs_*`)

| Function                                  | Return Type                            | Semantics                                                                                           |
|-------------------------------------------|----------------------------------------|-----------------------------------------------------------------------------------------------------|
| `ducknng_vfs_size(path)`                  | `BIGINT`                               | Byte size of any VFS-readable file (`NULL` if missing).                                             |
| `ducknng_vfs_sha256(path)`                | `STRUCT(bytes BIGINT, sha256 VARCHAR)` | Stream file in 4 MiB chunks and return byte count + lowercase hex SHA-256.                          |
| `ducknng_vfs_copy(src, dst)`              | `STRUCT(bytes BIGINT, sha256 VARCHAR)` | Stream bytes between any two DuckDB VFS URIs while computing SHA-256 in one pass.                   |
| `ducknng_vfs_read(path, offset, length)`  | `BLOB`                                 | Read a bounded byte slice (up to 64 MiB) from any VFS path.                                         |
| `ducknng_vfs_write(path, data[, append])` | `BIGINT`                               | Write (truncating by default, or appending when `append = true`) a `BLOB` to any writable VFS path. |

### Live example: streaming write, copy, hash, overwrite, and slice

``` sql
SELECT ducknng_vfs_write('/tmp/ducknng_docs_storage/sample.bin', 'hello ducknng vfs'::BLOB) AS bytes_written;
WITH h AS MATERIALIZED (
  SELECT ducknng_vfs_sha256('/tmp/ducknng_docs_storage/sample.bin') AS d
),
c AS MATERIALIZED (
  SELECT ducknng_vfs_copy('/tmp/ducknng_docs_storage/sample.bin',
                          '/tmp/ducknng_docs_storage/sample_copy.bin') AS r
)
SELECT ducknng_vfs_size('/tmp/ducknng_docs_storage/sample.bin') AS size_bytes,
       h.d.sha256 = c.r.sha256 AS copy_sha256_matches,
       decode(ducknng_vfs_read('/tmp/ducknng_docs_storage/sample_copy.bin', 6, 7)) AS slice_text
FROM h, c;
-- Non-append write truncates cleanly:
SELECT ducknng_vfs_write('/tmp/ducknng_docs_storage/sample.bin', 'ok'::BLOB) AS overwritten_bytes,
       ducknng_vfs_size('/tmp/ducknng_docs_storage/sample.bin') AS truncated_size;
+---------------+
| bytes_written |
+---------------+
| 17            |
+---------------+
+------------+---------------------+------------+
| size_bytes | copy_sha256_matches | slice_text |
+------------+---------------------+------------+
| 17         | true                | ducknng    |
+------------+---------------------+------------+
+-------------------+----------------+
| overwritten_bytes | truncated_size |
+-------------------+----------------+
| 2                 | 2              |
+-------------------+----------------+
```

------------------------------------------------------------------------

## 2. Coherent Object Store (`ducknng_obj_*`)

### Store registration and secret redaction

`ducknng_obj_register(name, root_uri[, options_json])` binds a logical
store name to either:

- a local directory path (`/path/to/store` or `file:///path/to/store`),
  or
- an S3 URI (`s3://bucket` or `s3://bucket/prefix`).

For S3 stores, `options_json` accepts:

- `endpoint`: custom endpoint URL (e.g. `"http://127.0.0.1:9000"` for
  MinIO or `"https://<account>.r2.cloudflarestorage.com"` for R2;
  defaults to `https://s3.<region>.amazonaws.com`).
- `region`: SigV4 signing region (default `"us-east-1"`).
- `access_key` (or `access_key_id`), `secret_key` (or
  `secret_access_key`), optional `session_token`.
- `path_style`: boolean (defaults to `true` when custom `endpoint` is
  provided, `false` for AWS default).
- `tls_config_id`: optional `ducknng` TLS config handle (`UBIGINT`,
  default `0`).
- `timeout_ms`: per-HTTP-request timeout in milliseconds (default
  `60000`).

`ducknng_obj_list_stores()` lists registered stores with `access_key`,
`secret_key`, and `session_token` always redacted.

### Verb contract (identical on Local POSIX and S3)

| Function                                                                   | Return Type                                                                           | Semantics                                                                                                                                                      |
|----------------------------------------------------------------------------|---------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ducknng_obj_stat(store, key)`                                             | `STRUCT(exists BOOLEAN, size BIGINT, etag VARCHAR, mtime_ms BIGINT)`                  | Existence, size, ETag, and modification time.                                                                                                                  |
| `ducknng_obj_ls(store, prefix[, max_keys := n, cursor := tok])`            | `TABLE(key VARCHAR, size BIGINT, etag VARCHAR, mtime_ms BIGINT, next_cursor VARCHAR)` | Lexicographically sorted cursor-paginated listing (`ListObjectsV2` on S3, sorted walk on local POSIX).                                                         |
| `ducknng_obj_get(store, key)`                                              | `STRUCT(found BOOLEAN, body BLOB, size BIGINT, etag VARCHAR, sha256 VARCHAR)`         | Fetch object bytes, ETag, and SHA-256 (`found = false` on missing key; 64 MiB cap).                                                                            |
| `ducknng_obj_get_file(store, key, local_dst)`                              | `STRUCT(found BOOLEAN, bytes BIGINT, etag VARCHAR, sha256 VARCHAR)`                   | Stream into a temp file and atomically rename to `local_dst` (uses 16 MiB `If-Match`-pinned Range GETs on S3).                                                 |
| `ducknng_obj_put(store, key, body[, if_none_match[, if_match]])`           | `STRUCT(ok BOOLEAN, conflict BOOLEAN, etag VARCHAR, bytes BIGINT, sha256 VARCHAR)`    | Conditional PUT: `if_none_match = '*'` creates only if absent; `if_match = '<etag>'` updates only if ETag matches (`conflict = true` on precondition failure). |
| `ducknng_obj_put_file(store, key, local_src[, if_none_match[, if_match]])` | `STRUCT(ok BOOLEAN, conflict BOOLEAN, etag VARCHAR, bytes BIGINT, sha256 VARCHAR)`    | Stream a local file into the object store (automatically uses S3 16 MiB Multipart Upload for files \> 32 MiB or chunked streaming).                            |
| `ducknng_obj_delete(store, key[, if_match])`                               | `STRUCT(deleted BOOLEAN, conflict BOOLEAN)`                                           | Delete object with optional `If-Match` precondition.                                                                                                           |

> **Note on struct-returning volatile functions in DuckDB SQL:** always
> bind a side-effecting call once (`SELECT ducknng_obj_put(...) AS r` or
> `WITH t AS MATERIALIZED (SELECT ducknng_obj_put(...) AS r) SELECT r.* FROM t`),
> never `SELECT unnest(ducknng_obj_put(...))`, which DuckDB expands into
> one function invocation per struct field.

### Live example: local POSIX conditional CAS and paginated listing

``` sql
SELECT ducknng_obj_register('local_cas', '/tmp/ducknng_docs_storage/local_store') AS registered;
-- Create-if-absent (If-None-Match: '*') succeeds once and conflicts on duplicate:
WITH w1 AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":1}'::BLOB, '*', NULL) AS r
)
SELECT r.ok AS create_ok, r.conflict AS create_conflict, r.bytes FROM w1;
WITH w_dup AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":2}'::BLOB, '*', NULL) AS r
)
SELECT r.ok AS dup_ok, r.conflict AS dup_conflict FROM w_dup;
-- Compare-and-swap update pinned to current ETag (If-Match):
SET VARIABLE r1_etag = (SELECT (ducknng_obj_stat('local_cas', 'runs/r1.json')).etag);
WITH w2 AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":2}'::BLOB, NULL, getvariable('r1_etag')) AS r
)
SELECT r.ok AS cas_ok, r.conflict AS cas_conflict FROM w2;
-- Reusing the now-stale ETag fails cleanly with conflict = true:
WITH w_stale AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":3}'::BLOB, NULL, getvariable('r1_etag')) AS r
)
SELECT r.ok AS stale_ok,
       r.conflict AS stale_etag_conflict,
       decode((ducknng_obj_get('local_cas', 'runs/r1.json')).body) AS current_body
FROM w_stale;
-- Seed additional keys and paginate with max_keys := 2 and cursor := ...
SELECT (ducknng_obj_put('local_cas', 'runs/r2.json', '{"epoch":1}'::BLOB, '*', NULL)).ok AS seeded_r2;
SELECT (ducknng_obj_put('local_cas', 'runs/r3.json', '{"epoch":1}'::BLOB, '*', NULL)).ok AS seeded_r3;
SELECT key, size, next_cursor IS NOT NULL AS has_more
FROM ducknng_obj_ls('local_cas', 'runs/', max_keys := 2);
SET VARIABLE page1_cursor = (
  SELECT next_cursor FROM ducknng_obj_ls('local_cas', 'runs/', max_keys := 2) LIMIT 1
);
SELECT key, size, next_cursor IS NOT NULL AS has_more
FROM ducknng_obj_ls('local_cas', 'runs/', max_keys := 2, cursor := getvariable('page1_cursor'));
-- Conditional delete rejects stale ETag, succeeds on matching ETag:
SET VARIABLE r1_cur_etag = (SELECT (ducknng_obj_stat('local_cas', 'runs/r1.json')).etag);
WITH d_bad AS MATERIALIZED (
  SELECT ducknng_obj_delete('local_cas', 'runs/r1.json', '"wrong-etag"') AS r
)
SELECT r.deleted AS bad_etag_deleted, r.conflict AS bad_etag_conflict FROM d_bad;
WITH d_ok AS MATERIALIZED (
  SELECT ducknng_obj_delete('local_cas', 'runs/r1.json', getvariable('r1_cur_etag')) AS r
)
SELECT r.deleted AS matching_etag_deleted, r.conflict AS matching_etag_conflict FROM d_ok;
SELECT ducknng_obj_unregister('local_cas') AS unregistered;
+------------+
| registered |
+------------+
| true       |
+------------+
+-----------+-----------------+-------+
| create_ok | create_conflict | bytes |
+-----------+-----------------+-------+
| true      | false           | 11    |
+-----------+-----------------+-------+
+--------+--------------+
| dup_ok | dup_conflict |
+--------+--------------+
| false  | true         |
+--------+--------------+

+--------+--------------+
| cas_ok | cas_conflict |
+--------+--------------+
| true   | false        |
+--------+--------------+
+----------+---------------------+--------------+
| stale_ok | stale_etag_conflict | current_body |
+----------+---------------------+--------------+
| false    | true                | {"epoch":2}  |
+----------+---------------------+--------------+
+-----------+
| seeded_r2 |
+-----------+
| true      |
+-----------+
+-----------+
| seeded_r3 |
+-----------+
| true      |
+-----------+
+--------------+------+----------+
|     key      | size | has_more |
+--------------+------+----------+
| runs/r1.json | 11   | true     |
| runs/r2.json | 11   | true     |
+--------------+------+----------+

+--------------+------+----------+
|     key      | size | has_more |
+--------------+------+----------+
| runs/r3.json | 11   | false    |
+--------------+------+----------+

+------------------+-------------------+
| bad_etag_deleted | bad_etag_conflict |
+------------------+-------------------+
| false            | true              |
+------------------+-------------------+
+-----------------------+------------------------+
| matching_etag_deleted | matching_etag_conflict |
+-----------------------+------------------------+
| true                  | false                  |
+-----------------------+------------------------+
+--------------+
| unregistered |
+--------------+
| true         |
+--------------+
```

### Live example: MinIO / AWS S3 SigV4 conditional CAS + 18 MiB file transfer

The exact same SQL verbs execute below against a live local MinIO server
over HTTP with pure-C11 AWS SigV4 signing:

``` sql
SELECT ducknng_obj_register(
  's3_team',
  's3://analytics-bucket/cache',
  '{"endpoint":"http://127.0.0.1:19480","region":"us-east-1","access_key":"minioadmin","secret_key":"minioadmin","path_style":true}'
) AS s3_registered;
-- Credentials are always redacted from store introspection:
SELECT name, kind, root_uri, endpoint, region, path_style
FROM ducknng_obj_list_stores()
WHERE name = 's3_team';
-- Conditional If-None-Match: '*' and If-Match CAS on live S3/MinIO:
WITH p1 AS MATERIALIZED (
  SELECT ducknng_obj_put('s3_team', 'runs/s3_job.json', '{"step":1}'::BLOB, '*', NULL) AS r
)
SELECT r.ok AS s3_create_ok, length(r.etag) > 0 AS has_s3_etag FROM p1;
WITH p_dup AS MATERIALIZED (
  SELECT ducknng_obj_put('s3_team', 'runs/s3_job.json', '{"step":2}'::BLOB, '*', NULL) AS r
)
SELECT r.ok AS s3_dup_ok, r.conflict AS s3_dup_conflict FROM p_dup;
SET VARIABLE s3_etag = (SELECT (ducknng_obj_stat('s3_team', 'runs/s3_job.json')).etag);
WITH p2 AS MATERIALIZED (
  SELECT ducknng_obj_put('s3_team', 'runs/s3_job.json', '{"step":2}'::BLOB, NULL, getvariable('s3_etag')) AS r
)
SELECT p2.r.ok AS s3_cas_ok,
       decode((ducknng_obj_get('s3_team', 'runs/s3_job.json')).body) AS s3_updated_body
FROM p2;
-- Stream an 18 MiB file to S3 and stream it back via 16 MiB Range GETs with SHA-256 verification:
WITH up AS MATERIALIZED (
  SELECT ducknng_obj_put_file(
    's3_team', 'blobs/payload_18m.bin',
    '/tmp/ducknng_docs_storage/payload_18m.bin', '*', NULL
  ) AS r
),
dl AS MATERIALIZED (
  SELECT ducknng_obj_get_file(
    's3_team', 'blobs/payload_18m.bin',
    '/tmp/ducknng_docs_storage/payload_18m_roundtrip.bin'
  ) AS r
  FROM up
)
SELECT up.r.ok AS upload_ok,
       dl.r.found AS download_found,
       up.r.bytes AS uploaded_bytes,
       dl.r.bytes AS downloaded_bytes,
       up.r.sha256 = dl.r.sha256 AS sha256_verified
FROM up, dl;
-- ListObjectsV2 prefix listing strips the store root prefix cleanly:
SELECT key, size, length(etag) > 0 AS has_etag
FROM ducknng_obj_ls('s3_team', '', max_keys := 10)
ORDER BY key;
SELECT (ducknng_obj_delete('s3_team', 'runs/s3_job.json')).deleted AS deleted_job,
       (ducknng_obj_delete('s3_team', 'blobs/payload_18m.bin')).deleted AS deleted_blob,
       ducknng_obj_unregister('s3_team') AS unregistered;
+---------------+
| s3_registered |
+---------------+
| true          |
+---------------+
+---------+------+-----------------------------+------------------------+-----------+------------+
|  name   | kind |          root_uri           |        endpoint        |  region   | path_style |
+---------+------+-----------------------------+------------------------+-----------+------------+
| s3_team | s3   | s3://analytics-bucket/cache | http://127.0.0.1:19480 | us-east-1 | true       |
+---------+------+-----------------------------+------------------------+-----------+------------+
+--------------+-------------+
| s3_create_ok | has_s3_etag |
+--------------+-------------+
| true         | true        |
+--------------+-------------+
+-----------+-----------------+
| s3_dup_ok | s3_dup_conflict |
+-----------+-----------------+
| false     | true            |
+-----------+-----------------+

+-----------+-----------------+
| s3_cas_ok | s3_updated_body |
+-----------+-----------------+
| true      | {"step":2}      |
+-----------+-----------------+
+-----------+----------------+----------------+------------------+-----------------+
| upload_ok | download_found | uploaded_bytes | downloaded_bytes | sha256_verified |
+-----------+----------------+----------------+------------------+-----------------+
| true      | true           | 18874368       | 18874368         | true            |
+-----------+----------------+----------------+------------------+-----------------+
+-----------------------+----------+----------+
|          key          |   size   | has_etag |
+-----------------------+----------+----------+
| blobs/payload_18m.bin | 18874368 | true     |
| runs/s3_job.json      | 10       | true     |
+-----------------------+----------+----------+
+-------------+--------------+--------------+
| deleted_job | deleted_blob | unregistered |
+-------------+--------------+--------------+
| true        | true         | true         |
+-------------+--------------+--------------+
```
