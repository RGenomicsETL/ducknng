# Directory holding the extension sources and, after installation, the built
# extension under build/.
ducknng_extension_dir <- function() {
  system.file("ducknng_extension", package = "Rducknng", mustWork = TRUE)
}
