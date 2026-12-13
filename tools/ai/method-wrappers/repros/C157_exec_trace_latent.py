"""C157: exec_trace error path uses borrowed `exectrace` at cursor.c:1037 after a
reentrant self-clear frees it. Tracer clears its own last owner then returns False
(C-raised ExcTraceAbort -> error_out -> OBJ(exectrace))."""
import apsw, gc

def once():
    db = apsw.Connection("")
    cur = db.cursor()
    def tracer(cursor, sql, bindings):
        cursor.exec_trace = None        # Py_CLEAR(self->exectrace)
        db.exec_trace = None
        gc.collect()
        return False                    # abort -> error_out path uses exectrace
    cur.exec_trace = tracer
    del tracer                          # only strong ref now is self->exectrace
    try:
        cur.execute("select 1")
        cur.fetchall()
    except Exception as e:
        return type(e).__name__

for i in range(200):
    once()
    gc.collect()
print("completed 200 C157 exec_trace iters without visible crash")
