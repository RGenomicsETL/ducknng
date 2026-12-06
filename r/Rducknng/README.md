
# Rducknng <img src="man/figures/logo.svg" align="right" height="139" alt="ducknng hex sticker" />

[![Lifecycle:
experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![R-CMD-check](https://github.com/RGenomicsETL/ducknng/actions/workflows/rducknng-check.yml/badge.svg)](https://github.com/RGenomicsETL/ducknng/actions/workflows/rducknng-check.yml)
[![R-universe
version](https://RGenomicsETL.r-universe.dev/Rducknng/badges/version)](https://RGenomicsETL.r-universe.dev/Rducknng)

Rducknng builds the [ducknng](https://github.com/rgenomicsetl/ducknng)
DuckDB extension when the package is installed and loads it into
connections from the duckdb R package. ducknng turns a DuckDB connection
into a SQL and RPC server and client over NNG and HTTP. The extension
sources, NNG, Mbed TLS and nanoarrow are bundled with the package;
installation needs CMake and a C compiler, and no network access.

The SQL surface, wire protocol and transports are documented in the
ducknng repository. This README shows the R entry points.

## Connect

`rducknng_connect()` creates a DuckDB instance that accepts the unsigned
extension, never installs or loads extensions automatically, and keeps
its extension directory private; then it loads ducknng.

``` r
library(Rducknng)

con <- rducknng_connect()
DBI::dbGetQuery(con, "SELECT ducknng_nng_version() AS nng")
#>      nng
#> 1 1.11.0
```

`rducknng_load()` loads ducknng into a connection you created, provided
its instance has `allow_unsigned_extensions = "true"`.

## Serve and query over RPC

A server instance listens on an `inproc://` URL, which works inside one
process; `ipc://`, `tcp://`, `tls+tcp://`, `ws://`, `wss://` and
`http(s)://` URLs use the same SQL. A second instance queries it, and
the result travels as Arrow IPC.

``` r
url <- "inproc://rducknng-readme"
server <- rducknng_connect()
DBI::dbExecute(server, "CREATE TABLE items AS SELECT range AS id FROM range(3)")
#> [1] 3
DBI::dbGetQuery(server, sprintf(
  "SELECT ducknng_start_server('readme', '%s', 1, 134217728, 300000, 0::UBIGINT) AS ok",
  url
))
#>     ok
#> 1 TRUE
DBI::dbGetQuery(server, "SELECT ducknng_register_exec_method() AS ok")
#>     ok
#> 1 TRUE

DBI::dbGetQuery(con, sprintf(
  "SELECT * FROM ducknng_query_rpc(
     '%s', 'SELECT id, id * id AS square FROM items ORDER BY id', 0::UBIGINT,
     schema := NULL::STRUCT(id BIGINT, square BIGINT))",
  url
))
#>   id square
#> 1  0      0
#> 2  1      1
#> 3  2      4

DBI::dbGetQuery(server, "SELECT ducknng_stop_server('readme') AS ok")
#>     ok
#> 1 TRUE
DBI::dbDisconnect(server, shutdown = TRUE)
```

## Function catalog

`rducknng_functions()` returns the catalogue of ducknng SQL functions,
with signatures and descriptions, optionally filtered by category or
kind.

``` r
catalog <- rducknng_functions()
table(catalog$category)
#> 
#>           Async I/O         Body Codecs         HTTP Routes      HTTP Transport 
#>                  17                   7                  26                  12 
#>       Introspection     Method Registry Primitive Transport          RPC Helper 
#>                  11                   7                  25                  11 
#>         RPC Session     Service Control  Transport Security 
#>                   9                  12                  12
rpc <- rducknng_functions(category = "RPC Helper")
rpc$name
#>  [1] "ducknng_get_rpc_manifest"     "ducknng_get_rpc_manifest_raw"
#>  [3] "ducknng_run_rpc"              "ducknng_run_rpc_params"      
#>  [5] "ducknng_run_rpc_raw"          "ducknng_query_rpc"           
#>  [7] "ducknng_query_rpc_params"     "ducknng_query_rpc_mode"      
#>  [9] "ducknng_prepare_query"        "ducknng_prepare_query_params"
#> [11] "ducknng_upload_table"
rpc$signature[rpc$name == "ducknng_query_rpc"]
#> [1] "ducknng_query_rpc(url, sql, tls_config_id, schema := declared_schema)"
```

## JSON body codecs

The JSON and NDJSON body codecs (`ducknng_parse_body()` and
`ducknng_ncurl_table()` with JSON content) call DuckDB’s `json`
extension. The duckdb R package does not build it in, and Rducknng does
not install or load it. Run `INSTALL json; LOAD json;` on the connection
to use those codecs; everything else, including Arrow IPC RPC, works
without it.

``` r
res <- tryCatch(
  DBI::dbGetQuery(con, "
    SELECT * FROM ducknng_parse_body('[{\"a\":1}]'::BLOB, 'application/json',
      schema := NULL::STRUCT(a UBIGINT))"),
  error = function(e) conditionMessage(e)
)
write(strwrap(strsplit(res, "\n")[[1L]][1L], 72), stdout())
#> Invalid Input Error: Catalog Error: Scalar Function with name
#> "from_json" is not in the catalog, but it exists in the json extension.
DBI::dbDisconnect(con, shutdown = TRUE)
```

## Licence

Rducknng is MIT licensed. The bundled NNG (MIT), Mbed TLS (Apache-2.0),
nanoarrow and flatcc (Apache-2.0) keep their own licences; see
`inst/COPYRIGHT`.
