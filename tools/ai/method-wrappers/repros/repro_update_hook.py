import apsw, gc, sys

def run():
    con = apsw.Connection(":memory:")
    con.execute("create table t(x)")

    class Hook:
        def __init__(self, c): self.c = c
        def __call__(self, *a): pass
        def __del__(self):
            # reenter DB during the slot swap -> fires update hook C cb
            try:
                self.c.execute("insert into t values(1)")
            except Exception as e:
                pass

    # install hook with sole ref held by the C slot
    con.set_update_hook(Hook(con))
    # replacing it triggers Py_CLEAR(old) -> __del__ -> insert -> updatecb with NULL slot
    con.set_update_hook(lambda *a: None)
    con.set_update_hook(None)
    con.close()

for i in range(200):
    run()
    gc.collect()
print("DONE clean", apsw.apswversion())
