#!/bin/sh
# Start a Python and an R worker, run demo.sql against them, and stop them.
# Usage, from the repository root: sh examples/polyglot_workers/run.sh [duckdb-cli]
# Needs R with nanonext and nanoarrow, Python with pynng and pyarrow, and a
# DuckDB CLI that can load build/release/ducknng.duckdb_extension.
set -eu
here=$(dirname "$0")
duckdb=${1:-duckdb}
python=${PYTHON:-python3}
work=/tmp/ducknng-polyglot
rm -rf "$work"
mkdir -p "$work"
"$python" "$here/worker.py" "ipc://$work/py.sock" &
py=$!
Rscript "$here/worker.R" "ipc://$work/r.sock" &
r=$!
Rscript "$here/worker.R" tcp://127.0.0.1:45731 &
rtcp=$!
trap 'kill $py $r $rtcp 2>/dev/null' EXIT
while [ ! -S "$work/py.sock" ] || [ ! -S "$work/r.sock" ]; do sleep 0.2; done
sleep 1
"$duckdb" -unsigned < "$here/demo.sql"
