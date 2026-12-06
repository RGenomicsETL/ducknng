# A ducknng worker in Python: NNG REP socket, ducknng v1 frames, Arrow IPC payloads.
# Usage: python worker.py <url>
import io, json, struct, sys
import pyarrow as pa, pyarrow.compute as pc, pynng

RESULT, ERROR, ROWS, JSON, ARROW, EOS = 2, 3, 1, 4, 8, 16

def frame(type_, flags, name, payload=b"", error=""):
    name, error = name.encode(), error.encode()
    return struct.pack("<BBIIIQ", 1, type_, flags, len(name), len(error), len(payload)) + name + error + payload

def parse(msg):
    _, type_, _, name_len, error_len, payload_len = struct.unpack_from("<BBIIIQ", msg)
    at = 22 + name_len + error_len
    return type_, msg[22:22 + name_len].decode(), msg[at:at + payload_len]

def ipc(batch):
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue()

def gen(args, params):
    n, size = int(args[0]), 1048576
    for start in range(0, n, size):
        ids = pa.array(range(start, min(start + size, n)), pa.float64())
        yield pa.record_batch([ids, pc.multiply(ids, 0.5)], names=["id", "value"])

def filter_positive(args, params):
    value = params.field("value")[0].values
    yield pa.record_batch([pc.filter(value, pc.greater(value, 0))], names=["value"])

functions = {"gen": gen, "filter_positive": filter_positive}
catalog = {"functions": [{"name": "gen", "args": "n", "schema": "id DOUBLE, value DOUBLE"},
                         {"name": "filter_positive", "input": "value INTEGER", "schema": "value INTEGER"}]}
sessions, next_id = {}, 0

with pynng.Rep0(listen=sys.argv[1]) as sock:
    while True:
        type_, name, payload = parse(sock.recv())
        try:
            if type_ == 0:
                reply = frame(RESULT, JSON, "manifest", json.dumps(catalog).encode())
            elif name == "query_open":
                call = pa.ipc.open_stream(payload).read_all()
                words = call.column("sql")[0].as_py().split(" ")
                params = call.column("params").combine_chunks() if "params" in call.schema.names else None
                next_id += 1
                batches = functions[words[0]](words[1:], params)
                sessions[next_id] = [next(batches, None), batches]
                reply = frame(RESULT, JSON, "query_open", json.dumps(
                    {"session_id": next_id, "session_token": f"t{next_id}", "serialization_mode": "arrow_ipc_stream"}).encode())
            elif name == "fetch":
                state = sessions[json.loads(payload)["session_id"]]
                batch, state[0] = state[0], next(state[1], None)
                reply = frame(RESULT, ROWS | ARROW | (EOS if state[0] is None else 0), "fetch", ipc(batch))
            elif name == "close":
                sessions.pop(json.loads(payload)["session_id"], None)
                reply = frame(RESULT, JSON, "close", b"{}")
            else:
                reply = frame(ERROR, 2 << 24, name, error="unknown method")
        except Exception as e:
            reply = frame(ERROR, 6 << 24, name, error=str(e))
        sock.send(reply)
