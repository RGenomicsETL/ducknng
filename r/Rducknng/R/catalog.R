#' List ducknng extension functions
#'
#' Returns the function catalog bundled with the package. The catalog is
#' generated in the ducknng repository from `function_catalog/functions.yaml`,
#' the single source of truth for the public SQL surface.
#'
#' @param category,kind Optional character vectors; keep only rows whose
#'   `category` (such as `"RPC Helper"`) or `kind` (`"scalar"`, `"table"`,
#'   `"scalar_macro"`, `"table_macro"`) is among the given values.
#'
#' @return A data frame with one row per SQL function and columns `name`,
#'   `kind`, `category`, `arguments`, `signature`, `returns`, `since` and
#'   `description`.
#' @export
#' @examples
#' catalog <- rducknng_functions(category = "RPC Helper")
#' catalog[c("name", "returns")]
rducknng_functions <- function(category = NULL, kind = NULL) {
  path <- system.file("function_catalog", "functions.tsv", package = "Rducknng", mustWork = TRUE)
  catalog <- utils::read.delim(
    path,
    quote = "",
    stringsAsFactors = FALSE,
    na.strings = character(),
    colClasses = "character"
  )
  keep <- (is.null(category) | catalog$category %in% category) &
    (is.null(kind) | catalog$kind %in% kind)
  catalog <- catalog[keep, , drop = FALSE]
  rownames(catalog) <- NULL
  catalog
}
