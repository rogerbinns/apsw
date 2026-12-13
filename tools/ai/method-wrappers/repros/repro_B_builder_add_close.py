#!/usr/bin/env python3
"""Candidate B: ChangesetBuilder.add(stream) input callback closes the builder.
sqlite3changegroup_add_strm(self->group, xInput, changeset) holds self->group
across the Python xInput callback. Closing the builder there calls
sqlite3changegroup_delete(group) -> freed group mid-add. Segfault = confirmed."""
import apsw, gc

# produce a real changeset to feed in
db = apsw.Connection("")
db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
s = apsw.Session(db, "main")
s.attach()
with db:
    for i in range(500):
        db.execute("INSERT INTO t VALUES(?,?)", (i, "y"*200))
CHANGESET = s.changeset()
s.close(); db.close()
print("changeset bytes:", len(CHANGESET))

N = 500
for it in range(N):
    b = apsw.ChangesetBuilder()
    pos = 0
    def feed(amount):
        global pos
        chunk = CHANGESET[pos:pos+amount]
        pos += len(chunk)
        if pos > len(CHANGESET)//3:
            # reentrancy: close the builder mid-add
            try:
                b.close()
            except Exception:
                pass
            gc.collect()
        return chunk
    try:
        b.add(feed)
    except Exception:
        pass
    try:
        b.close()
    except Exception:
        pass
    gc.collect()
    if it % 100 == 0:
        print("iter", it, flush=True)
print("CLEAN in", N, "iters")
