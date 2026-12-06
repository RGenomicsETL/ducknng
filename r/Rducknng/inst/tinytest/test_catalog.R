catalog <- rducknng_functions()
expect_identical(
  names(catalog),
  c("name", "kind", "category", "arguments", "signature", "returns", "since", "description")
)
expect_true(nrow(catalog) > 100L)
expect_false(anyDuplicated(catalog$name) > 0L)
expect_true(all(startsWith(catalog$name, "ducknng_")))
expect_true(all(catalog$kind %in% c("scalar", "table", "scalar_macro", "table_macro")))
expect_true(all(c("ducknng_start_server", "ducknng_query_rpc") %in% catalog$name))

rpc <- rducknng_functions(category = "RPC Helper")
expect_true(nrow(rpc) > 0L)
expect_true(all(rpc$category == "RPC Helper"))
macros <- rducknng_functions(kind = c("scalar_macro", "table_macro"))
expect_identical(sort(unique(macros$kind)), c("scalar_macro", "table_macro"))
expect_identical(nrow(rducknng_functions(category = "no such category")), 0L)
expect_identical(rownames(rpc), as.character(seq_len(nrow(rpc))))

# Every catalogued function is registered by the loaded extension.
con <- rducknng_connect()
registered <- DBI::dbGetQuery(
  con,
  "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_name LIKE 'ducknng%'"
)$function_name
DBI::dbDisconnect(con, shutdown = TRUE)
expect_identical(setdiff(catalog$name, registered), character())
