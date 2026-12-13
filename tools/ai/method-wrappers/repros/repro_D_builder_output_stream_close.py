#!/usr/bin/env python3
"""Candidate D: ChangesetBuilder.output_stream output callback closes builder.
sqlite3changegroup_output_strm(self->group, xOutput, output) holds self->group
across the Python output callback; closing the builder frees the group (and leaves
a connection mutex it entered via schema) mid-output -> UAF. Run under ASan."""
import apsw, gc

# make a changeset to seed the builder
db = apsw.Connection("")
db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
s = apsw.Session(db, "main")
s.attach()
with db:
    for i in range(800):
        db.execute("INSERT INTO t VALUES(?,?)", (i, "z"*200))
CS = s.changeset()
s.close(); db.close()

N = 300
for it in range(N):
    b = apsw.ChangesetBuilder()
    b.add(CS)
    def output(buf):
        try:
            b.close()
        except Exception:
            pass
        gc.collect()
    try:
        b.output_stream(output)
    except Exception:
        pass
    try:
        b.close()
    except Exception:
        pass
    gc.collect()
    if it % 50 == 0:
        print("iter", it, flush=True)
print("CLEAN in", N, "iters")
