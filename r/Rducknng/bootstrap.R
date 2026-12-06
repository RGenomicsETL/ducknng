# Refresh inst/ducknng_extension/ and inst/function_catalog/ from a ducknng
# checkout. Run from the package directory:
#
#   Rscript bootstrap.R [path/to/ducknng]
#
# The checkout defaults to the repository that contains this package.
args <- commandArgs(trailingOnly = TRUE)
repo_root <- if (length(args)) args[[1L]] else file.path("..", "..")

source(file.path("R", "source_manifest.R"))
source(file.path("R", "bootstrap.R"))

rducknng_bootstrap(repo_root)
