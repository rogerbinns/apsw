import apsw, gc
def run():
    con = apsw.Connection(":memory:")
    con.execute("create table t(x)")
    class Hook:
        def __init__(self, c): self.c=c
        def __call__(self, *a): return apsw.SQLITE_OK
        def __del__(self):
            try: self.c.execute("select * from t")  # prepare -> authorizer fires
            except Exception: pass
    con.set_authorizer(Hook(con))
    con.set_authorizer(lambda *a: apsw.SQLITE_OK)   # Py_CLEAR(old)->__del__->authorizercb NULL slot
    con.set_authorizer(None)
    con.close()
for i in range(200):
    run(); gc.collect()
print("DONE clean authorizer")
