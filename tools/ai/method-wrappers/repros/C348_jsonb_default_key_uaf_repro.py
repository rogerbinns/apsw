#!/usr/bin/env python3
"""Minimal reproducer for C348: reentrant default_key callback frees a Mapping value
that apsw.jsonb_encode still holds only as a borrowed reference (src/jsonb.c:925-930).
Under ASan -> heap-use-after-free. Needs NO threads; single GIL-held thread."""
import apsw, collections.abc as abc

def encode_once():
    class M(abc.Mapping):                      # registered Mapping (not exact dict)
        def __init__(self):
            self.key = object()                # non-str key -> forces default_key callout
            self.value = [1, 2, 3]             # valid jsonb value, held ONLY by this mapping
            self._items = [(self.key, self.value)]
        def items(self):   return self._items  # returns a list -> PyMapping_Items uses it directly
        def __getitem__(self, k): return self.value
        def __iter__(self):  return iter([self.key])
        def __len__(self):   return 1
    m = M()
    def default_key(k):
        m._items.clear()                       # drop the mapping's last owner of `value`
        m.value = None                         # ...while apsw holds only a borrowed ref to it
        return "k"                             # (apsw reads the freed `value` right after)
    apsw.jsonb_encode(m, default_key=default_key)

for i in range(50):
    encode_once()
print("completed 50 encodes without a visible crash (ASan would have aborted on the UAF)")
