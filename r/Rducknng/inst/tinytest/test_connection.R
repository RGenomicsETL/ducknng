con <- rducknng_connect()
settings <- DBI::dbGetQuery(con, "
  SELECT current_setting('allow_unsigned_extensions') AS unsigned,
         current_setting('autoinstall_known_extensions') AS autoinstall,
         current_setting('autoload_known_extensions') AS autoload")
expect_true(settings$unsigned)
expect_false(settings$autoinstall)
expect_false(settings$autoload)

loaded <- DBI::dbGetQuery(con, "
  SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'ducknng'")$loaded
expect_identical(loaded, TRUE)
fns <- DBI::dbGetQuery(con, "
  SELECT DISTINCT function_name FROM duckdb_functions()
  WHERE function_name IN ('ducknng_start_server', 'ducknng_query_rpc')")
expect_identical(nrow(fns), 2L)
expect_true(grepl("^1\\.", DBI::dbGetQuery(con, "SELECT ducknng_nng_version() AS v")$v))
DBI::dbDisconnect(con, shutdown = TRUE)

# A caller's settings are kept, but cannot weaken the extension policy.
con <- rducknng_connect(config = list(threads = "2", autoload_known_extensions = "true"))
s <- DBI::dbGetQuery(con, "
  SELECT current_setting('threads') AS threads,
         current_setting('autoload_known_extensions') AS autoload")
expect_identical(as.integer(s$threads), 2L)
expect_false(s$autoload)
DBI::dbDisconnect(con, shutdown = TRUE)

expect_error(rducknng_connect(config = list("true")), "named list")
expect_error(rducknng_connect(extension_path = tempfile()), "not found")

# rducknng_load() refuses an instance that cannot load unsigned extensions.
plain <- DBI::dbConnect(duckdb::duckdb())
expect_error(rducknng_load(plain), "unsigned")
DBI::dbDisconnect(plain, shutdown = TRUE)

drv <- duckdb::duckdb(config = list(allow_unsigned_extensions = "true"))
con <- DBI::dbConnect(drv)
expect_identical(rducknng_load(con), con)
expect_true(nrow(DBI::dbGetQuery(con, "SELECT * FROM ducknng_list_servers()")) == 0L)
DBI::dbDisconnect(con, shutdown = TRUE)

# duckdb() would reuse a live file-backed instance without its settings. Newer
# duckdb refuses that itself; older duckdb reaches the package's own check.
dbdir <- tempfile(fileext = ".duckdb")
held_drv <- duckdb::duckdb(dbdir = dbdir)
held <- DBI::dbConnect(held_drv)
expect_error(rducknng_connect(dbdir = dbdir), "instance")
DBI::dbDisconnect(held)
duckdb::duckdb_shutdown(held_drv)
con <- rducknng_connect(dbdir = dbdir)
expect_true(DBI::dbIsValid(con))
DBI::dbDisconnect(con, shutdown = TRUE)
unlink(dbdir)
