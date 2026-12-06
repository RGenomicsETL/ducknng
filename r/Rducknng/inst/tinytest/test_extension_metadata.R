# DuckDB refuses an extension whose footer names a C API version newer than its
# own, so the footer must carry the version the bundled header defines.
ext_dir <- Rducknng:::rducknng_extension_dir()
header <- file.path(ext_dir, "duckdb_capi", "duckdb_extension.h")
ext_file <- file.path(ext_dir, "build", "ducknng.duckdb_extension")
expect_true(file.exists(ext_file))
expect_identical(Rducknng:::ducknng_capi_version(header), "v1.5.6")

# Read footers by DuckDB's layout, independently of the writer: eight 32-byte
# fields stored last-to-first, then a 256-byte signature area.
footer_fields <- function(path) {
  bytes <- readBin(path, "raw", file.size(path))
  n <- length(bytes)
  vapply(1:8, function(i) {
    field <- bytes[(n - 256L - 32L * i + 1L):(n - 256L - 32L * (i - 1L))]
    rawToChar(field[field != as.raw(0L)])
  }, character(1))
}
installed <- footer_fields(ext_file)
expect_identical(installed[1L], "4")
expect_identical(installed[3L], "v1.5.6")
expect_identical(installed[5L], "C_STRUCT")
expect_true(nzchar(installed[2L]))

lib <- tempfile()
writeBin(as.raw(1:10), lib)
out <- tempfile()
Rducknng:::ducknng_append_extension_metadata(lib, out, "linux_amd64", "v1.5.6", "0.1.0")
written <- readBin(out, "raw", file.size(out))
expect_identical(length(written), 10L + 534L)
expect_identical(written[1:10], as.raw(1:10))
expect_identical(written[11:14], as.raw(c(0x00, 0x93, 0x04, 0x10)))
expect_identical(rawToChar(written[15:30]), "duckdb_signature")
expect_identical(written[31:32], as.raw(c(0x80, 0x04)))
expect_identical(
  footer_fields(out)[1:5],
  c("4", "linux_amd64", "v1.5.6", "0.1.0", "C_STRUCT")
)
expect_identical(footer_fields(out)[6:8], c("", "", ""))
expect_true(all(tail(written, 256L) == as.raw(0L)))

expect_error(
  Rducknng:::ducknng_append_extension_metadata(lib, out, strrep("x", 33L), "v1.5.6", "0.1.0"),
  "exceeds 32 bytes"
)
expect_error(
  Rducknng:::ducknng_append_extension_metadata(lib, out, "", "v1.5.6", "0.1.0"),
  "non-empty"
)

# The header guards its defaults with `#if !defined(...)` lines naming the same
# macros; only `#define` lines carry the version.
guarded <- tempfile(fileext = ".h")
writeLines(c(
  "#if !defined(DUCKDB_EXTENSION_API_VERSION_MAJOR)",
  "#define DUCKDB_EXTENSION_API_VERSION_MAJOR 1",
  "#define DUCKDB_EXTENSION_API_VERSION_MINOR 7",
  "#define DUCKDB_EXTENSION_API_VERSION_PATCH 0",
  "#endif"
), guarded)
expect_identical(Rducknng:::ducknng_capi_version(guarded), "v1.7.0")
missing_patch <- tempfile(fileext = ".h")
writeLines(c(
  "#define DUCKDB_EXTENSION_API_VERSION_MAJOR 1",
  "#define DUCKDB_EXTENSION_API_VERSION_MINOR 5"
), missing_patch)
expect_error(Rducknng:::ducknng_capi_version(missing_patch), "PATCH")
