"""row_trace sibling of C157: do_row_trace uses borrowed `rowtrace` at cursor.c:1056
on the error path. Tracer clears its own last owner then RAISES. Doc claims REFUTED
(the live traceback from the raise keeps the frame->function alive)."""
import apsw, gc

def once():
    db = apsw.Connection("")
    cur = db.cursor()
    def tracer(cursor, row):
        cursor.row_trace = None
        db.row_trace = None
        gc.collect()
        raise ValueError("boom")        # NULL return -> error_out uses rowtrace
    cur.row_trace = tracer
    del tracer
    try:
        cur.execute("select 1")
        cur.fetchall()
    except Exception as e:
        return type(e).__name__

for i in range(200):
    once()
    gc.collect()
print("completed 200 row_trace iters without visible crash")
