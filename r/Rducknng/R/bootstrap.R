# Copy the extension sources listed by rducknng_source_manifest() from a
# ducknng checkout into <pkg_dir>/inst/ducknng_extension/, and the function
# catalog into <pkg_dir>/inst/function_catalog/. Development-only: the copied
# tree is committed so that package builds never need the repository.
rducknng_bootstrap <- function(repo_root, pkg_dir = ".") {
  repo_root <- normalizePath(repo_root, mustWork = TRUE)
  pkg_dir <- normalizePath(pkg_dir, mustWork = TRUE)
  if (!file.exists(file.path(repo_root, "src", "ducknng_extension.c"))) {
    stop("Not a ducknng checkout: ", repo_root, call. = FALSE)
  }

  dest <- file.path(pkg_dir, "inst", "ducknng_extension")
  unlink(dest, recursive = TRUE)
  copied <- character()
  for (entry in rducknng_source_manifest()) {
    from <- file.path(repo_root, entry$dir)
    files <- list.files(from, recursive = TRUE)
    if (entry$dir == ".") {
      files <- files[!grepl("/", files, fixed = TRUE)]
    }
    files <- files[grepl(entry$keep, files)]
    if (!is.null(entry$drop)) {
      files <- files[!grepl(entry$drop, files)]
    }
    if (length(files) == 0L) {
      stop("No files selected from ", from, call. = FALSE)
    }
    to <- if (is.null(entry$to)) entry$dir else entry$to
    target <- file.path(dest, to, files)
    lapply(unique(dirname(target)), dir.create, recursive = TRUE, showWarnings = FALSE)
    ok <- file.copy(file.path(from, files), target, copy.date = TRUE)
    if (!all(ok)) {
      stop("Could not copy: ", paste(files[!ok], collapse = ", "), call. = FALSE)
    }
    copied <- c(copied, file.path(to, files))
  }

  cmake_file <- file.path(dest, "CMakeLists.txt")
  cmake <- readLines(cmake_file, warn = FALSE)
  renames <- rducknng_source_renames()
  for (from in names(renames)) {
    hits <- grepl(paste0(from, "/"), cmake, fixed = TRUE)
    if (!any(hits)) {
      stop("CMakeLists.txt no longer names ", from, "; update the source manifest", call. = FALSE)
    }
    cmake <- gsub(paste0(from, "/"), paste0(renames[[from]], "/"), cmake, fixed = TRUE)
  }
  writeLines(cmake, cmake_file)

  # nng adds its tools directory unconditionally; the build leaves NNG_TOOLS
  # off, so an empty CMake list stands in for the omitted tools.
  stub <- "third_party/nng/src/tools/CMakeLists.txt"
  dir.create(file.path(dest, dirname(stub)), recursive = TRUE, showWarnings = FALSE)
  writeLines("# nng tools are not part of the Rducknng source bundle.", file.path(dest, stub))
  copied <- c(copied, stub)

  revision <- tryCatch(
    system2("git", c("-C", shQuote(repo_root), "rev-parse", "HEAD"), stdout = TRUE, stderr = FALSE),
    warning = function(w) NA_character_,
    error = function(e) NA_character_
  )[1L]
  writeLines(
    c(paste("ducknng revision:", revision), sort(copied)),
    file.path(dest, "SOURCES")
  )

  catalog_dir <- file.path(pkg_dir, "inst", "function_catalog")
  dir.create(catalog_dir, recursive = TRUE, showWarnings = FALSE)
  if (!file.copy(
    file.path(repo_root, "function_catalog", "functions.tsv"),
    file.path(catalog_dir, "functions.tsv"),
    overwrite = TRUE
  )) {
    stop("Could not copy the function catalog", call. = FALSE)
  }

  message("Bundled ", length(copied), " files from ducknng ", revision, " into ", dest)
  invisible(copied)
}
