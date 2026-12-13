"""C287: borrowed binding element dangles across convert_binding callout.
cursor.c:950 obj = PySequence_Fast_GET_ITEM(self->bindings, ...) borrowed;
dobinding calls convert_binding (809); callback clears the bindings list,
freeing obj; obj used again at 814/820 and inside the callback as its arg."""
import apsw, gc

db = apsw.Connection("")

def once():
    class Weird:
        __slots__ = ("pad",)
        def __init__(self): self.pad = b"Z" * 64
    cur = db.cursor()
    # a list whose element is a non-native type -> forces convert_binding callout
    bindings = [Weird(), Weird()]
    def conv(cursor, num, value):
        # free the borrowed element(s) mid-dobinding
        bindings.clear()
        gc.collect()
        return "ok"  # a native replacement
    cur.convert_binding = conv
    try:
        cur.execute("select ?, ?", bindings)
        cur.fetchall()
    except Exception as e:
        return type(e).__name__

for i in range(200):
    once()
    gc.collect()
print("completed 200 C287 iters without visible crash")
