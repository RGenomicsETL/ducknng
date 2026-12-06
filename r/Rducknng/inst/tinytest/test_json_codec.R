# The JSON and NDJSON body codecs call DuckDB's json extension, which the
# duckdb R package does not build in and Rducknng never installs or loads.
con <- rducknng_connect()
json_query <- "
  SELECT * FROM ducknng_parse_body(
    '[{\"a\":1},{\"a\":2}]'::BLOB, 'application/json',
    schema := NULL::STRUCT(a UBIGINT))"

json_loaded <- DBI::dbGetQuery(con, "
  SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'json'")$loaded
expect_false(isTRUE(json_loaded))
expect_error(DBI::dbGetQuery(con, json_query), "json extension")

# Codecs that do not use the json extension keep working.
csv <- DBI::dbGetQuery(con, "
  SELECT * FROM ducknng_parse_body('a,b\n1,x\n2,y'::BLOB, 'text/csv',
    schema := NULL::STRUCT(a BIGINT, b VARCHAR))")
expect_equal(csv$a, c(1, 2))
expect_identical(csv$b, c("x", "y"))

# With a json extension binary for this DuckDB build, loading it enables the
# codec. Set RDUCKNNG_JSON_EXTENSION to its path to run this part.
json_ext <- Sys.getenv("RDUCKNNG_JSON_EXTENSION")
if (nzchar(json_ext)) {
  DBI::dbExecute(con, paste0("LOAD ", DBI::dbQuoteString(con, json_ext)))
  expect_equal(DBI::dbGetQuery(con, json_query)$a, c(1, 2))
}
DBI::dbDisconnect(con, shutdown = TRUE)
