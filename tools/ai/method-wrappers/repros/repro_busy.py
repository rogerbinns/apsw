import apsw, gc, os, tempfile
d = tempfile.mkdtemp()  # honours $TMPDIR
p = os.path.join(d, "busy.db")
def run():
    a = apsw.Connection(p)
    a.execute("create table if not exists t(x)")
    b = apsw.Connection(p)
    a.execute("begin exclusive")           # a holds write lock
    class Hook:
        def __init__(self, c): self.c=c
        def __call__(self, n): return False  # give up -> SQLITE_BUSY
        def __del__(self):
            try: self.c.execute("insert into t values(1)")  # contends -> busy handler
            except Exception: pass
    b.set_busy_handler(Hook(b))
    b.set_busy_handler(lambda n: False)    # Py_CLEAR(old)->__del__->busyhandlercb NULL slot
    b.set_busy_handler(None)
    a.execute("commit")
    a.close(); b.close()
for i in range(100):
    run(); gc.collect()
print("DONE clean busy")
