#!/usr/bin/env python3
"""Candidate C: Changeset.apply conflict/filter callback closes the target db.
apply holds db->dbmutex across sqlite3changeset_apply_* which calls the Python
conflict/filter callback. If that callback closes `db`, sqlite3_close frees the
connection mid-apply -> UAF. Run under ASan. close() may refuse (busy), that's
evidence against."""
import apsw, gc, sys

# build a changeset that will conflict (insert rows that already exist)
src = apsw.Connection("")
src.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
s = apsw.Session(src, "main")
s.attach()
with src:
    for i in range(50):
        src.execute("INSERT INTO t VALUES(?,?)", (i, "v"*50))
CS = s.changeset()
s.close(); src.close()

MODE = sys.argv[1] if len(sys.argv) > 1 else "conflict"
N = 50
for it in range(N):
    db = apsw.Connection("")
    db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
    # pre-populate so applying CS causes CONFLICT
    with db:
        for i in range(50):
            db.execute("INSERT INTO t VALUES(?,?)", (i, "other"))

    def conflict(reason, change):
        try:
            db.close()   # reentrant close of connection being applied
        except Exception as e:
            print("close raised:", type(e).__name__, e)
        gc.collect()
        return apsw.SQLITE_CHANGESET_OMIT

    def filt(name):
        try:
            db.close()
        except Exception as e:
            print("close raised:", type(e).__name__, e)
        gc.collect()
        return True

    try:
        if MODE == "conflict":
            apsw.Changeset.apply(CS, db, conflict=conflict)
        else:
            apsw.Changeset.apply(CS, db, filter=filt, conflict=lambda r,c: apsw.SQLITE_CHANGESET_OMIT)
    except Exception as e:
        pass
    try:
        db.close()
    except Exception:
        pass
    gc.collect()
    if it % 10 == 0:
        print("iter", it, flush=True)
print("CLEAN in", N, "iters (mode=%s)" % MODE)
