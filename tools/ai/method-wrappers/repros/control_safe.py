import apsw, gc
def mk(trigger):
    class Hook:
        def __init__(self, c): self.c=c
        def __call__(self, *a): return 0
        def __del__(self):
            try: trigger(self.c)
            except Exception: pass
    return Hook

def rollback_trigger(c):
    c.execute("begin"); c.execute("create table z(a)"); c.execute("rollback")
def commit_trigger(c):
    c.execute("begin"); c.execute("create table z2(a)"); c.execute("commit")
def progress_trigger(c):
    c.execute("select count(*) from generate_series(1,100000)").fetchall()

def run_generic(setter_name, trig, *extra):
    con = apsw.Connection(":memory:"); con.execute("create table t(x)")
    H = mk(trig)
    getattr(con, setter_name)(H(con), *extra)
    getattr(con, setter_name)(lambda *a: 0, *extra)
    getattr(con, setter_name)(None, *extra)
    con.close()

for i in range(100):
    run_generic("set_rollback_hook", rollback_trigger)
    run_generic("set_commit_hook", commit_trigger)
    run_generic("set_progress_handler", progress_trigger, 1)
    gc.collect()
print("DONE clean: rollback/commit/progress controls survived")
