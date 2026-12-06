# A ducknng worker in R: NNG REP socket, ducknng v1 frames, Arrow IPC payloads.
# Usage: Rscript worker.R <url>
library(nanonext)
library(nanoarrow)

u32 <- function(x) writeBin(as.integer(x), raw(), size = 4L, endian = "little")
frame <- function(type, flags, name, payload = raw(), error = "") {
  name <- charToRaw(name); error <- charToRaw(error)
  c(as.raw(c(1L, type)), u32(flags), u32(length(name)), u32(length(error)),
    u32(length(payload)), u32(0L), name, error, payload)
}
parse <- function(msg) {
  int <- function(at) readBin(msg[at:(at + 3L)], "integer", size = 4L, endian = "little")
  name_len <- int(7L); error_len <- int(11L); payload_len <- int(15L)
  at <- 22L + name_len + error_len
  list(type = as.integer(msg[2L]), name = rawToChar(msg[22L + seq_len(name_len)]),
       payload = msg[at + seq_len(payload_len)])
}
ipc <- function(df) {
  con <- rawConnection(raw(), "wb"); on.exit(close(con))
  write_nanoarrow(df, con); rawConnectionValue(con)
}
RESULT <- 2L; ERROR <- 3L; ROWS <- 1L; JSON <- 4L; ARROW <- 8L; EOS <- 16L

# The functions this worker serves. Each returns a list of data frames (batches).
functions <- list(
  gen = function(args, params) {
    n <- as.numeric(args[[1L]]); size <- 1048576
    lapply(seq(0, n - 1, by = size), function(from) {
      id <- as.numeric(seq(from, min(from + size, n) - 1))
      data.frame(id = id, value = id * 0.5)
    })
  },
  filter_positive = function(args, params) {
    value <- unlist(params$value[[1L]])
    list(data.frame(value = value[value > 0L]))
  }
)
catalog <- '{"functions":[{"name":"gen","args":"n","schema":"id DOUBLE, value DOUBLE"},{"name":"filter_positive","input":"value INTEGER","schema":"value INTEGER"}]}'

sessions <- new.env(); next_id <- 0L
sock <- socket("rep", listen = commandArgs(TRUE)[[1L]])
repeat {
  req <- parse(recv(sock, mode = "raw", block = TRUE))
  reply <- tryCatch(switch(
    if (req$type == 0L) "manifest" else req$name,
    manifest = frame(RESULT, JSON, "manifest", charToRaw(catalog)),
    query_open = {
      call <- convert_array_stream(read_nanoarrow(req$payload))
      words <- strsplit(call$sql[[1L]], " ", fixed = TRUE)[[1L]]
      next_id <- next_id + 1L
      sessions[[as.character(next_id)]] <- functions[[words[[1L]]]](words[-1L], call$params)
      frame(RESULT, JSON, "query_open", charToRaw(sprintf(
        '{"session_id":%d,"session_token":"t%d","serialization_mode":"arrow_ipc_stream"}', next_id, next_id)))
    },
    fetch = {
      id <- sub('.*"session_id":([0-9]+).*', "\\1", rawToChar(req$payload))
      batches <- sessions[[id]]
      sessions[[id]] <- batches[-1L]
      frame(RESULT, ROWS + ARROW + if (length(batches) <= 1L) EOS else 0L, "fetch", ipc(batches[[1L]]))
    },
    close = {
      rm(list = sub('.*"session_id":([0-9]+).*', "\\1", rawToChar(req$payload)), envir = sessions)
      frame(RESULT, JSON, "close", charToRaw("{}"))
    },
    frame(ERROR, bitwShiftL(2L, 24L), req$name, error = "unknown method")
  ), error = function(e) frame(ERROR, bitwShiftL(6L, 24L), req$name, error = conditionMessage(e)))
  send(sock, reply, mode = "raw", block = TRUE)
}
