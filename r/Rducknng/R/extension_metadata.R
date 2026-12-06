# DuckDB extension metadata footer. configure sources this file through
# tools/append_extension_metadata.R, so it must not depend on the package
# namespace.

# The C API version the bundled sources compile against, as the
# "vMAJOR.MINOR.PATCH" string DuckDB reads from the footer. The bundled header
# is the only authority: a footer older than the compiled sources would let a
# runtime that lacks some called functions load the extension.
ducknng_capi_version <- function(header) {
  lines <- readLines(header, warn = FALSE)
  component <- function(name) {
    pattern <- paste0(
      "^#define[[:space:]]+DUCKDB_EXTENSION_API_VERSION_", name,
      "[[:space:]]+([0-9]+)[[:space:]]*$"
    )
    value <- sub(pattern, "\\1", grep(pattern, lines, value = TRUE))
    if (length(value) != 1L) {
      stop(
        "Expected one DUCKDB_EXTENSION_API_VERSION_", name, " definition in ",
        header, ", found ", length(value),
        call. = FALSE
      )
    }
    value
  }
  paste0("v", component("MAJOR"), ".", component("MINOR"), ".", component("PATCH"))
}

# Write `library_file` followed by the 512-byte DuckDB metadata footer to
# `out_file`. The footer is a 4-byte WebAssembly custom-section header, the
# section name, eight 32-byte NUL-padded fields stored last-to-first, and a
# 256-byte signature area left empty because the extension is unsigned.
ducknng_append_extension_metadata <- function(
  library_file,
  out_file,
  duckdb_platform,
  duckdb_version,
  extension_version,
  abi_type = "C_STRUCT"
) {
  field <- function(value) {
    if (!is.character(value) || length(value) != 1L || is.na(value) || !nzchar(value)) {
      stop("Extension metadata fields must be non-empty strings", call. = FALSE)
    }
    bytes <- charToRaw(value)
    if (length(bytes) > 32L) {
      stop("Extension metadata field exceeds 32 bytes: ", value, call. = FALSE)
    }
    c(bytes, raw(32L - length(bytes)))
  }
  footer <- c(
    as.raw(c(0x00, 0x93, 0x04, 0x10)),
    charToRaw("duckdb_signature"),
    as.raw(c(0x80, 0x04)),
    raw(3L * 32L),
    field(abi_type),
    field(extension_version),
    field(duckdb_version),
    field(duckdb_platform),
    field("4"),
    raw(256L)
  )
  body <- readBin(library_file, "raw", file.size(library_file))
  if (length(body) == 0L) {
    stop("Extension library is empty or missing: ", library_file, call. = FALSE)
  }
  tmp <- paste0(out_file, ".tmp")
  on.exit(unlink(tmp), add = TRUE)
  writeBin(c(body, footer), tmp)
  unlink(out_file)
  if (!file.rename(tmp, out_file)) {
    stop("Could not write extension library: ", out_file, call. = FALSE)
  }
  invisible(out_file)
}
