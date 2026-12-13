#!/usr/bin/env python3
"""C384 candidate: Session.changeset_stream output callback closes the session.
The session dbmutex is held across the sqlite3session_changeset_strm call; the
output callback runs arbitrary Python. Closing the session there calls
sqlite3session_delete which frees the session mid-stream -> UAF/abort.
Run on stock build; segfault/abort = confirmed."""
import apsw, gc, sys

def make_session_with_data(db):
    db.execute("CREATE TABLE IF NOT EXISTS t(a INTEGER PRIMARY KEY, b)")
    s = apsw.Session(db, "main")
    s.attach()
    # generate a lot of changes so the stream has multiple chunks
    with db:
        for i in range(500):
            db.execute("INSERT OR REPLACE INTO t VALUES(?, ?)", (i, "x" * 200))
    return s

N = 300
for it in range(N):
    db = apsw.Connection("")
    s = make_session_with_data(db)

    chunks = []
    def output(buf):
        chunks.append(bytes(buf))
        # reentrancy: close the session mid-stream
        try:
            s.close()
        except Exception as e:
            pass
        gc.collect()

    try:
        s.changeset_stream(output)
    except Exception as e:
        pass
    try:
        s.close()
    except Exception:
        pass
    db.close()
    gc.collect()
    if it % 50 == 0:
        print("iter", it, "chunks", len(chunks), flush=True)

print("CLEAN in", N, "iters")
