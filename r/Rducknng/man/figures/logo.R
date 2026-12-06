# Generate man/figures/logo.svg and logo.png, the ducknng hex sticker.
# Run from r/Rducknng: Rscript man/figures/logo.R
#
# Read downward, in the halftone strokes of the DuckHTS sticker. Two ducks, the
# round-headed ducks of the Rducks sticker, are the two ends of a socket: one
# sends a request, one replies. Between them frames travel in two lanes, the
# request in red. Under the replying duck sits what it serves: a table, drawn
# as Arrow columns, with the rows of the reply in red.

set.seed(5)

ink <- "#b3a300"
dark <- "#1b1f2a"
accent <- "#e8492a"
bill <- "#ff8a1f"
mono <- "'DejaVu Sans Mono', 'Menlo', 'Consolas', monospace"

capsule <- function(x0, x1, y, h, fill = NULL) {
  sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.2f" rx="%.2f"%s/>',
          x0 - h / 2, y - h / 2, x1 - x0 + h, h, h / 2,
          if (is.null(fill)) "" else sprintf(' fill="%s"', fill))
}

duck <- function(cx, cy, r, label, size) {
  c(sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f" fill="%s"/>',
            cx + r * 0.6, cy - r * 0.28, r * 0.9, r * 0.56, r * 0.28, bill),
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="#ffffff" stroke="%s" stroke-width="%.1f"/>',
            cx, cy, r, dark, max(4, r * 0.13)),
    sprintf('<text x="%.1f" y="%.1f" text-anchor="middle" font-family="%s" font-size="%d" font-weight="700" fill="%s">%s</text>',
            cx - r * 0.04, cy + size * 0.36, mono, size, dark, label))
}

dashed <- function(x0, y0, x1, y1) {
  sprintf('<path d="M%.1f %.1f L%.1f %.1f" stroke="%s" stroke-width="3" stroke-linecap="round" stroke-dasharray="1 6" fill="none"/>',
          x0, y0, x1, y1, ink)
}

# A lane of frames between two x positions: capsules of varying length.
lane <- function(x0, x1, y, h) {
  out <- character()
  x <- x0
  while (x < x1 - 8) {
    end <- min(x + stats::runif(1, 10, 34), x1)
    out <- c(out, capsule(x, end, y, h))
    x <- end + stats::runif(1, 7, 13)
  }
  out
}

req <- c(x = 122, y = 176)
rep <- c(x = 372, y = 176)
wire_x <- c(req[["x"]] + 78, rep[["x"]] - 46)

frames <- c(
  lane(wire_x[[1L]], wire_x[[2L]], req[["y"]] - 14, 3.4),
  lane(wire_x[[1L]], wire_x[[2L]], req[["y"]] + 14, 3.4)
)
request <- capsule(232, 262, req[["y"]] - 14, 7, accent)
reply <- c(capsule(214, 228, req[["y"]] + 14, 7, accent),
           capsule(240, 254, req[["y"]] + 14, 7, accent))

# The served table: four Arrow columns, a header stroke over each, rows of
# cells whose length varies by column.
columns <- list(c(96, 168), c(186, 282), c(300, 352), c(370, 424))
row_y <- seq(292, 430, by = 12)
reply_rows <- c(5L, 6L)
header <- vapply(columns, function(col) capsule(col[[1L]], col[[2L]], 272, 5, dark), "")
cells <- character()
hits <- character()
for (k in seq_along(row_y)) {
  for (col in columns) {
    end <- col[[1L]] + stats::runif(1, 0.45, 1) * (col[[2L]] - col[[1L]])
    if (k %in% reply_rows) {
      hits <- c(hits, capsule(col[[1L]], end, row_y[[k]], 4.2, accent))
    } else {
      cells <- c(cells, capsule(col[[1L]], end, row_y[[k]], 3.4))
    }
  }
}

hexagon <- "260,6 514,153 514,447 260,594 6,447 6,153"
svg <- c(
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 600" width="520" height="600" role="img" aria-labelledby="title">',
  '  <title id="title">ducknng</title>',
  '  <defs>',
  '    <linearGradient id="bg" x1="0" y1="0" x2="0" y2="1">',
  '      <stop offset="0" stop-color="#fff100"/>',
  '      <stop offset="1" stop-color="#fff7a8"/>',
  '    </linearGradient>',
  '  </defs>',
  sprintf('  <polygon points="%s" fill="url(#bg)"/>', hexagon),
  paste0("  ", dashed(rep[["x"]], rep[["y"]] + 46, rep[["x"]], 258)),
  sprintf('  <g fill="%s">', ink),
  paste0("    ", c(frames, cells)),
  '  </g>',
  paste0("  ", c(request, reply, header, hits)),
  paste0("  ", c(duck(req[["x"]], req[["y"]], 42, "req", 22),
                 duck(rep[["x"]], rep[["y"]], 42, "rep", 22))),
  sprintf('  <text x="260" y="512" text-anchor="middle" fill="%s" font-family="%s" font-size="50" font-weight="700">ducknng</text>', dark, mono),
  sprintf('  <polygon points="%s" fill="none" stroke="%s" stroke-width="12" stroke-linejoin="round"/>', hexagon, dark),
  '</svg>'
)
writeLines(svg, "man/figures/logo.svg")
rsvg::rsvg_png("man/figures/logo.svg", "man/figures/logo.png", width = 520)
