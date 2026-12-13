import apsw, gc
def run():
    con = apsw.Connection(":memory:")
    con.execute("create table t(x)")
    con.execute("insert into t values(1),(2)")
    class Hook:
        def __init__(self, c): self.c=c
        def __call__(self, conn, name): pass
        def __del__(self):
            try:
                # query needing an unregistered collation -> collationneeded fires
                self.c.execute("select x from t order by x collate NOSUCHCOLL").fetchall()
            except Exception: pass
    con.collation_needed(Hook(con))
    con.collation_needed(lambda *a: None)   # Py_CLEAR(old)->__del__->collationneeded_cb NULL slot
    con.collation_needed(None)
    con.close()
for i in range(200):
    run(); gc.collect()
print("DONE clean collation_needed")
