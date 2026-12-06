# Each database that loads the extension has its own runtime: a SQL method
# registered in one database is not visible in another, however many databases
# open and close around it. DuckDB reuses the address of the database handle it
# lends at load, so a runtime looked up by that address would be shared.
kept <- list()
shared <- 0L
for (i in seq_len(300L)) {
  con <- Rducknng::rducknng_connect()
  shared <- shared + (DBI::dbGetQuery(
    con,
    "SELECT count(*) AS n FROM ducknng_list_methods() WHERE name LIKE 'marker_%'"
  )$n > 0)
  DBI::dbGetQuery(con, sprintf(
    "SELECT ducknng_register_sql_method('marker_%d', 'SELECT 1', '{}')", i
  ))
  if (i %% 3L == 0L) {
    DBI::dbDisconnect(con, shutdown = TRUE)
  } else {
    kept[[length(kept) + 1L]] <- con
  }
  churn <- lapply(1:50, function(j) runif(1000))
}
for (con in kept) DBI::dbDisconnect(con, shutdown = TRUE)
expect_equal(shared, 0L)
