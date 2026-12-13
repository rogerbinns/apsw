#!/usr/bin/env python3
"""Candidate E: Session.table_filter callback closes the session during DML.
session_table_filter_cb is invoked by SQLite while recording a change, with the
session's dbmutex held by the writing statement. Closing the session there calls
sqlite3session_delete freeing it mid-record -> potential UAF."""
import apsw, gc

N = 200
for it in range(N):
    db = apsw.Connection("")
    db.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b)")
    s = apsw.Session(db, "main")
    s.attach()
    def filt(name):
        try:
            s.close()
        except Exception as e:
            pass
        gc.collect()
        return True
    s.table_filter(filt)
    try:
        with db:
            for i in range(20):
                db.execute("INSERT INTO t VALUES(?,?)", (i, "q"*50))
    except Exception:
        pass
    try:
        s.close()
    except Exception:
        pass
    db.close()
    gc.collect()
    if it % 40 == 0:
        print("iter", it, flush=True)
print("CLEAN in", N, "iters")
