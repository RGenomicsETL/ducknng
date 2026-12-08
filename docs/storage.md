# VFS & Object Store Primitives

`ducknng` provides two complementary storage layers in pure C11:

1. **Uniform VFS Streaming (`ducknng_vfs_*`)**: five streaming primitives built directly on DuckDB's stable C API v1.5.6+ `duckdb_file_system`, working identically across every registered DuckDB VFS (`local`, `s3://`, `gcs://`, `az://`, `hf://`, `http(s)://`).
2. **Coherent Object Store (`ducknng_obj_*`)**: six uniform object-store verbs (`stat`, paginated `ls`, `get`/`get_file`, `put`/`put_file`, `delete`) with identical conditional CAS semantics (`If-None-Match: *`, `If-Match: <etag>`) across **both** local POSIX directories and S3-compatible buckets (AWS S3, MinIO, Cloudflare R2, GCS S3-interop) via pure-C11 AWS SigV4 (Mbed TLS HMAC-SHA256 + SHA-256).

---

## 1. Uniform VFS Streaming (`ducknng_vfs_*`)

| Function | Return Type | Semantics |
|---|---|---|
| `ducknng_vfs_size(path)` | `BIGINT` | Byte size of any VFS-readable file. |
| `ducknng_vfs_sha256(path)` | `STRUCT(bytes BIGINT, sha256 VARCHAR)` | Stream file in 256 KiB chunks and return byte count + lowercase hex SHA-256. |
| `ducknng_vfs_copy(src, dst)` | `STRUCT(bytes BIGINT, sha256 VARCHAR)` | Stream bytes between any two DuckDB VFS URIs while computing SHA-256 in one pass. |
| `ducknng_vfs_read(path[, offset[, length]])` | `BLOB` | Read a bounded byte slice from any VFS path. |
| `ducknng_vfs_write(path, data)` | `BIGINT` | Write a `BLOB` to any writable VFS path and return bytes written. |

### Example: streaming copy, hash, and range read

```sql
-- Write a file through DuckDB's active VFS
SELECT ducknng_vfs_write('/tmp/sample.bin', 'hello ducknng vfs'::BLOB);

-- Inspect size and stream SHA-256 (works identically on s3://, hf://, local paths)
SELECT ducknng_vfs_size('/tmp/sample.bin') AS bytes,
       ducknng_vfs_sha256('/tmp/sample.bin') AS digest;

-- Single-pass streaming copy + verification across any two VFS paths
SELECT ducknng_vfs_copy('/tmp/sample.bin', '/tmp/sample_copy.bin') AS copied;

-- Bounded byte-range read
SELECT decode(ducknng_vfs_read('/tmp/sample_copy.bin', 6, 7)) AS slice;
-- -> 'ducknng'
```

---

## 2. Coherent Object Store (`ducknng_obj_*`)

### Store registration and secret redaction

`ducknng_obj_register(name, root_uri[, options_json])` binds a logical store name to either:
- a local directory path (`/path/to/store` or `file:///path/to/store`), or
- an S3 URI (`s3://bucket` or `s3://bucket/prefix`).

For S3 stores, `options_json` accepts:
- `endpoint`: custom endpoint URL (e.g. `"http://127.0.0.1:9000"` for MinIO or `"https://<account>.r2.cloudflarestorage.com"` for R2; defaults to `https://s3.<region>.amazonaws.com`).
- `region`: SigV4 signing region (default `"us-east-1"`).
- `access_key` (or `access_key_id`), `secret_key` (or `secret_access_key`), optional `session_token`.
- `path_style`: boolean (defaults to `true` when custom `endpoint` is provided, `false` for AWS default).
- `tls_config_id`: optional `ducknng` TLS config handle (`UBIGINT`, default `0`).
- `timeout_ms`: per-HTTP-request timeout in milliseconds (default `60000`).

`ducknng_obj_list_stores()` lists registered stores with `access_key`, `secret_key`, and `session_token` always redacted.

### Verb contract (identical on Local POSIX and S3)

| Function | Return Type | Semantics |
|---|---|---|
| `ducknng_obj_stat(store, key)` | `STRUCT(exists BOOLEAN, size BIGINT, etag VARCHAR, mtime_ms BIGINT)` | Existence, size, ETag, and modification time. |
| `ducknng_obj_ls(store, prefix[, max_keys := n, cursor := tok])` | `TABLE(key VARCHAR, size BIGINT, etag VARCHAR, mtime_ms BIGINT, next_cursor VARCHAR)` | Lexicographically sorted cursor-paginated listing (`ListObjectsV2` on S3, sorted walk on local POSIX). |
| `ducknng_obj_get(store, key)` | `STRUCT(found BOOLEAN, body BLOB, etag VARCHAR, bytes BIGINT)` | Fetch object bytes and ETag (`found = false` on missing key). |
| `ducknng_obj_get_file(store, key, local_dst)` | `STRUCT(found BOOLEAN, bytes BIGINT, etag VARCHAR, sha256 VARCHAR)` | Stream into a temp file and atomically rename to `local_dst` (uses 16 MiB `If-Match`-pinned Range GETs on S3). |
| `ducknng_obj_put(store, key, body[, if_none_match[, if_match]])` | `STRUCT(ok BOOLEAN, conflict BOOLEAN, etag VARCHAR, bytes BIGINT, sha256 VARCHAR)` | Conditional PUT: `if_none_match = '*'` creates only if absent; `if_match = '<etag>'` updates only if ETag matches (`conflict = true` on precondition failure). |
| `ducknng_obj_put_file(store, key, local_src[, if_none_match[, if_match]])` | `STRUCT(ok BOOLEAN, conflict BOOLEAN, etag VARCHAR, bytes BIGINT, sha256 VARCHAR)` | Stream a local file into the object store (automatically uses S3 16 MiB Multipart Upload for large files). |
| `ducknng_obj_delete(store, key[, if_match])` | `STRUCT(deleted BOOLEAN, conflict BOOLEAN)` | Delete object with optional `If-Match` precondition. |

> **Note on struct-returning volatile functions in DuckDB SQL:** always bind a side-effecting call once (`SELECT ducknng_obj_put(...) AS r` or `WITH t AS MATERIALIZED (SELECT ducknng_obj_put(...) AS r) SELECT r.* FROM t`), never `SELECT unnest(ducknng_obj_put(...))`, which DuckDB expands into one function invocation per struct field.

### Example: local POSIX conditional CAS and paginated listing

```sql
SELECT ducknng_obj_register('local_cas', '/tmp/my_obj_store');

-- Create-if-absent (If-None-Match: *)
WITH w1 AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":1}'::BLOB, '*', NULL) AS r
)
SELECT r.ok, r.conflict, r.etag, r.bytes FROM w1;

-- Second create-if-absent fails cleanly with conflict = true
WITH w_dup AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":2}'::BLOB, '*', NULL) AS r
)
SELECT r.ok, r.conflict FROM w_dup;

-- Compare-and-swap update pinned to current ETag (If-Match)
WITH cur AS MATERIALIZED (
  SELECT ducknng_obj_stat('local_cas', 'runs/r1.json') AS s
),
w2 AS MATERIALIZED (
  SELECT ducknng_obj_put('local_cas', 'runs/r1.json', '{"epoch":2}'::BLOB, NULL, cur.s.etag) AS r
  FROM cur
)
SELECT r.ok, r.conflict, r.etag FROM w2;

-- Paginated prefix listing
SELECT * FROM ducknng_obj_ls('local_cas', 'runs/', max_keys := 10);

SELECT ducknng_obj_unregister('local_cas');
```

### Example: MinIO / AWS S3 SigV4 conditional CAS + multipart file transfer

```sql
SELECT ducknng_obj_register(
  's3_team',
  's3://analytics-bucket/cache',
  '{"endpoint":"http://127.0.0.1:9000","region":"us-east-1","access_key":"minioadmin","secret_key":"minioadmin","path_style":true}'
);

-- Credentials are never exposed by ducknng_obj_list_stores()
SELECT * FROM ducknng_obj_list_stores();

-- Stream a large local file (automatically uses 16 MiB multipart upload on S3)
WITH up AS MATERIALIZED (
  SELECT ducknng_obj_put_file('s3_team', 'blobs/dataset.parquet', '/data/dataset.parquet', '*', NULL) AS r
)
SELECT r.ok, r.conflict, r.bytes, r.sha256 FROM up;

-- Stream back atomically with ETag-pinned range GETs and SHA-256 verification
WITH dl AS MATERIALIZED (
  SELECT ducknng_obj_get_file('s3_team', 'blobs/dataset.parquet', '/tmp/dataset_local.parquet') AS r
)
SELECT r.found, r.bytes, r.sha256 FROM dl;
```
