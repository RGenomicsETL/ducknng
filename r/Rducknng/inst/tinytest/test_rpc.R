# One process, two DuckDB instances: the server instance serves RPC on an
# inproc:// URL and a separate client instance calls it.
url <- sprintf("inproc://rducknng-test-%d-%s", Sys.getpid(), basename(tempfile("")))
server <- rducknng_connect()
client <- rducknng_connect()

started <- DBI::dbGetQuery(server, sprintf(
  "SELECT ducknng_start_server('rpc_test', '%s', 1, 134217728, 300000, 0::UBIGINT) AS ok",
  url
))$ok
expect_true(started)
expect_true(DBI::dbGetQuery(server, "SELECT ducknng_register_exec_method() AS ok")$ok)
DBI::dbExecute(server, "CREATE TABLE served AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label)")

manifest <- DBI::dbGetQuery(client, sprintf(
  "SELECT ok, manifest FROM ducknng_get_rpc_manifest('%s', 0::UBIGINT)", url
))
expect_true(manifest$ok)
expect_true(grepl('"name":"exec"', manifest$manifest, fixed = TRUE))

rows <- DBI::dbGetQuery(client, sprintf(
  "SELECT * FROM ducknng_query_rpc('%s',
     'SELECT id, label, id * 10 AS scaled FROM served ORDER BY id',
     0::UBIGINT,
     schema := NULL::STRUCT(id INTEGER, label VARCHAR, scaled INTEGER))",
  url
))
expect_identical(rows$id, 1:2)
expect_identical(rows$label, c("a", "b"))
expect_identical(rows$scaled, c(10L, 20L))

# Remote statements run in the server instance.
ran <- DBI::dbGetQuery(client, sprintf(
  "SELECT ok FROM ducknng_run_rpc('%s', 'INSERT INTO served VALUES (3, ''c'')', 0::UBIGINT)",
  url
))$ok
expect_true(ran)
expect_identical(DBI::dbGetQuery(server, "SELECT count(*)::INTEGER AS n FROM served")$n, 3L)

servers <- DBI::dbGetQuery(server, "SELECT name, listen FROM ducknng_list_servers()")
expect_identical(servers$name, "rpc_test")
expect_identical(servers$listen, url)
expect_true(DBI::dbGetQuery(server, "SELECT ducknng_stop_server('rpc_test') AS ok")$ok)
expect_identical(nrow(DBI::dbGetQuery(server, "SELECT * FROM ducknng_list_servers()")), 0L)

DBI::dbDisconnect(client, shutdown = TRUE)
DBI::dbDisconnect(server, shutdown = TRUE)
