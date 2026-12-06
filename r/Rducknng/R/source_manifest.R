# Files bootstrap copies from a ducknng checkout into inst/ducknng_extension/.
# Each entry names a repository directory, a regular expression for the paths
# to keep (relative to that directory), and optionally one for paths to drop.
# Upstream tests, documentation, demos, tools and language bindings are not
# part of the extension build.
rducknng_source_manifest <- function() {
  list(
    list(dir = ".", keep = "^CMakeLists\\.txt$"),
    list(dir = "cmake", keep = "\\.exports$"),
    list(dir = "src", keep = "\\.[ch]$"),
    list(dir = "duckdb_capi", keep = "\\.(h|md)$"),
    list(dir = "patches/nng", keep = "\\.(patch|md)$"),
    list(dir = "third_party/mbedtls", keep = "."),
    list(
      dir = "third_party/nng",
      keep = paste0(
        "^(CMakeLists\\.txt|LICENSE\\.txt|cmake/.*|include/.*|",
        "docs/man/CMakeLists\\.txt|src/.*)$"
      ),
      drop = "(_test\\.c$|^src/tools/)"
    ),
    list(
      dir = "third_party/nanoarrow",
      keep = paste0(
        "^(LICENSE\\.txt|NOTICE\\.txt|",
        "src/nanoarrow/(nanoarrow|nanoarrow_config|nanoarrow_ipc)\\.h|",
        "src/nanoarrow/(common|ipc)/[^/]+\\.[ch])$"
      ),
      drop = "_test\\.c$"
    ),
    # nanoarrow's flatcc copy is bundled at third_party/flatcc: under its
    # upstream path, tarball paths exceed the 100 bytes R requires for
    # portability. CMakeLists.txt is the only file that names the path.
    list(
      dir = "third_party/nanoarrow/thirdparty/flatcc",
      to = "third_party/flatcc",
      keep = "^(LICENSE|include/.*|src/runtime/[^/]+\\.c)$"
    )
  )
}

# Path prefixes renamed in the bundle, which bootstrap rewrites in the bundled
# CMakeLists.txt.
rducknng_source_renames <- function() {
  renamed <- Filter(function(entry) !is.null(entry$to), rducknng_source_manifest())
  to <- vapply(renamed, `[[`, character(1), "to")
  names(to) <- vapply(renamed, `[[`, character(1), "dir")
  to
}
