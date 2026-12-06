#' Connect to DuckDB with ducknng loaded
#'
#' Creates a new DuckDB database instance and connection that allow unsigned
#' extensions, never install or load extensions automatically, and keep their
#' extension directory private to the instance; then loads the bundled ducknng
#' extension with [rducknng_load()].
#'
#' DuckDB reuses a live database instance for the same file-backed `dbdir` and
#' ignores new settings on reuse. `rducknng_connect()` refuses such a reused
#' instance rather than return a connection whose settings it did not apply.
#'
#' @param dbdir Database location, `":memory:"` by default.
#' @param read_only Open the database read-only.
#' @param config Further DuckDB settings as a named list. The extension
#'   settings described above take precedence.
#' @param extension_path Extension file to load. `NULL` loads the extension
#'   built when the package was installed.
#'
#' @return A [DBI::DBIConnection-class] from \pkg{duckdb}. Close it with
#'   `DBI::dbDisconnect(con, shutdown = TRUE)`.
#' @seealso [rducknng_load()] for an existing connection.
#' @export
#' @examples
#' con <- rducknng_connect()
#' DBI::dbGetQuery(con, "SELECT ducknng_nng_version() AS nng")
#' DBI::dbDisconnect(con, shutdown = TRUE)
rducknng_connect <- function(
  dbdir = ":memory:",
  read_only = FALSE,
  config = list(),
  extension_path = NULL
) {
  nms <- methods::allNames(config)
  if (!is.list(config) || anyNA(nms) || !all(nzchar(nms))) {
    stop("`config` must be a named list.", call. = FALSE)
  }
  config <- utils::modifyList(config, list(
    allow_unsigned_extensions = "true",
    autoinstall_known_extensions = "false",
    autoload_known_extensions = "false"
  ))
  # duckdb() returns a cached driver for a live file-backed dbdir. The token
  # is an R attribute, not a DuckDB setting, so it survives only on a driver
  # created by this call.
  token <- new.env(parent = emptyenv())
  attr(config, "rducknng_token") <- token
  args <- list(dbdir = dbdir, read_only = read_only, config = config)
  formals_duckdb <- names(formals(duckdb::duckdb))
  if ("allow_extensions" %in% formals_duckdb) {
    args$allow_extensions <- TRUE
  }
  if ("shared_home" %in% formals_duckdb) {
    args$shared_home <- FALSE
  }
  drv <- do.call(duckdb::duckdb, args)
  if (!identical(attr(methods::slot(drv, "config"), "rducknng_token"), token)) {
    stop(
      "DuckDB already has a live instance for `dbdir`, so its settings cannot ",
      "be applied. Close that instance, or call rducknng_load() on a ",
      "connection that allows unsigned extensions.",
      call. = FALSE
    )
  }
  con <- DBI::dbConnect(drv)
  ok <- FALSE
  on.exit(if (!ok) DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  rducknng_load(con, extension_path)
  ok <- TRUE
  con
}

#' Load ducknng into a DuckDB connection
#'
#' Loads the ducknng extension into an existing \pkg{duckdb} connection. The
#' database instance must have been created with
#' `allow_unsigned_extensions = "true"`, because the extension built at
#' install time is unsigned.
#'
#' The JSON and NDJSON body codecs used by `ducknng_parse_body()` and
#' `ducknng_ncurl_table()` call DuckDB's `json` extension, which the
#' \pkg{duckdb} R package does not build in. ducknng never installs or loads
#' it; run `LOAD json` (after `INSTALL json` if needed) on the connection to
#' enable those codecs. Every other part of ducknng, including Arrow IPC RPC,
#' works without it.
#'
#' @param con A \pkg{duckdb} connection.
#' @inheritParams rducknng_connect
#' @return `con`, invisibly.
#' @export
#' @examples
#' drv <- duckdb::duckdb(config = list(allow_unsigned_extensions = "true"))
#' con <- DBI::dbConnect(drv)
#' rducknng_load(con)
#' DBI::dbGetQuery(con, "SELECT ducknng_nng_version() AS nng")
#' DBI::dbDisconnect(con, shutdown = TRUE)
rducknng_load <- function(con, extension_path = NULL) {
  if (is.null(extension_path)) {
    extension_path <- file.path(rducknng_extension_dir(), "build", "ducknng.duckdb_extension")
  }
  if (!is.character(extension_path) || length(extension_path) != 1L ||
      !file.exists(extension_path)) {
    stop("ducknng extension not found: ", format(extension_path), call. = FALSE)
  }
  allowed <- DBI::dbGetQuery(
    con,
    "SELECT current_setting('allow_unsigned_extensions') AS allowed"
  )$allowed
  if (!isTRUE(as.logical(allowed))) {
    stop(
      "The DuckDB instance does not allow unsigned extensions. Create it with ",
      "`config = list(allow_unsigned_extensions = \"true\")` or use ",
      "rducknng_connect().",
      call. = FALSE
    )
  }
  DBI::dbExecute(con, paste0("LOAD ", DBI::dbQuoteString(con, extension_path)))
  invisible(con)
}

