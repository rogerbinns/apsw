import apsw, gc, os, tempfile

def run(path):
    con = apsw.Connection(path)
    con.execute("pragma journal_mode=wal")
    con.execute("create table if not exists t(x)")

    class Hook:
        def __init__(self, c): self.c = c
        def __call__(self, conn, dbname, npages): return apsw.SQLITE_OK
        def __del__(self):
            try:
                self.c.execute("insert into t values(1)")  # commit in wal -> wal hook
            except Exception:
                pass

    con.set_wal_hook(Hook(con))
    con.set_wal_hook(lambda *a: apsw.SQLITE_OK)   # Py_CLEAR(old) -> __del__ -> wal cb NULL slot
    con.set_wal_hook(None)
    con.close()

d = tempfile.mkdtemp()  # honours $TMPDIR
p = os.path.join(d, "wal.db")
for i in range(200):
    run(p)
    gc.collect()
print("DONE clean")
