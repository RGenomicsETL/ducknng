# Called by configure:
#   Rscript tools/append_extension_metadata.R <library> <output> <platform> \
#     <duckdb_capi_header> <extension_version>
# configure.win sources this file from the package directory with the same
# five values in DUCKNNG_METADATA_ARGS, separated by "|", and relative paths.
args <- commandArgs(trailingOnly = TRUE)
if (!length(args)) {
  args <- strsplit(Sys.getenv("DUCKNNG_METADATA_ARGS"), "|", fixed = TRUE)[[1L]]
}
if (length(args) != 5L) {
  stop(
    "Usage: append_extension_metadata.R <library> <output> <platform> ",
    "<duckdb_capi_header> <extension_version>",
    call. = FALSE
  )
}
script <- sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))
package_dir <- if (length(script)) file.path(dirname(script), "..") else "."
source(file.path(package_dir, "R", "extension_metadata.R"))
capi <- ducknng_capi_version(args[[4L]])
ducknng_append_extension_metadata(
  library_file = args[[1L]],
  out_file = args[[2L]],
  duckdb_platform = args[[3L]],
  duckdb_version = capi,
  extension_version = args[[5L]]
)
cat("Wrote", args[[2L]], "for DuckDB C API", capi, "on", args[[3L]], "\n")
