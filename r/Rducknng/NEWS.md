# Rducknng 0.1.2.9000.0.1.1

* Bundles ducknng with service hooks, the request pipe id, and one runtime per
  database: a new DuckDB database no longer shares methods, services or
  connections with another one.
* Builds on Windows.

# Rducknng 0.1.2.9000.0.1.0

* Initial package. Builds the bundled ducknng DuckDB extension at install time
  and loads it with `rducknng_connect()` or `rducknng_load()`.
  `rducknng_functions()` lists the extension's SQL functions.
