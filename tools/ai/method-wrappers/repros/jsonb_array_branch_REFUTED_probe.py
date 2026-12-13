"""Sibling of C348 in the ARRAY branch (jsonb.c:823-838): a `default` callback clears
the very list being iterated, freeing the borrowed element apsw is encoding."""
import apsw, gc, sys
call_apsw = sys.argv[1] == "1" if len(sys.argv) > 1 else True

class Trigger:   # not a native jsonb type -> forces the `default` callout
    __slots__ = ("pad",)
    def __init__(self): self.pad = b"x"*32

def once():
    outer = [Trigger()]                 # list holds the ONLY ref to the element
    def default(o):
        outer.clear()                   # free the element mid-encode (borrowed in C)
        gc.collect()
        return None                     # valid jsonb replacement
    if call_apsw:
        try: apsw.jsonb_encode(outer, default=default)
        except Exception as e: return type(e).__name__
    else:
        # no-apsw control: same churn
        items = outer; x = items[0]; default(x); return "ctrl"

for _ in range(300): once()
print(f"apsw={call_apsw}: survived 300")
