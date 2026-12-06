# Called by configure:
#   Rscript tools/append_extension_metadata.R <library> <output> <platform> \
#     <duckdb_capi_header> <extension_version>
args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 5L) {
  stop(
    "Usage: append_extension_metadata.R <library> <output> <platform> ",
    "<duckdb_capi_header> <extension_version>",
    call. = FALSE
  )
}
script <- sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))
source(file.path(dirname(script), "..", "R", "extension_metadata.R"))
capi <- ducknng_capi_version(args[[4L]])
ducknng_append_extension_metadata(
  library_file = args[[1L]],
  out_file = args[[2L]],
  duckdb_platform = args[[3L]],
  duckdb_version = capi,
  extension_version = args[[5L]]
)
cat("Wrote", args[[2L]], "for DuckDB C API", capi, "on", args[[3L]], "\n")
