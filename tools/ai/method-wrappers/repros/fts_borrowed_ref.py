#!/usr/bin/env python3
"""
Adversarial borrowed-ref / FTS5-owned-pointer reentrancy probe for src/fts.c.

Exercises:
 - Custom Python tokenizer whose returned iterator yields str and tuples, and
   whose generator body (run during PyIter_Next) mutates/frees objects and runs
   gc.collect(), to stress item/str lifetime in APSWPythonTokenizerTokenize.
 - Tuple elements (str) that are only referenced by the yielded tuple, forcing
   the borrowed PyTuple_GET_ITEM(item, i) + get_token_value() UTF8 pointer to be
   the sole keepalive across xToken().
 - Aux functions touching column_text/phrases/inst_tokens/phrase_* and
   query_phrase, each with reentrant GC and attempts to drop refs / re-register
   the function / tokenize again from inside the callback.
 - FTS5Tokenizer.__call__ and FTS5ExtensionApi.tokenize with colocated offsets.

Run with PYTHONMALLOC=malloc (optionally under ASan build) to surface UAF.
Real bug => segfault/abort. Clean => prints OK with iteration counts.
"""
import gc
import sys
import apsw

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3000

print("apsw", apsw.apswversion())


def make_db():
    db = apsw.Connection(":memory:")
    return db


# ---------------------------------------------------------------------------
# 1. Adversarial Python tokenizer
# ---------------------------------------------------------------------------
class EvilIter:
    """Iterator that frees previously-yielded objects and runs gc on each
    __next__, and yields freshly-built tuples whose str elements have refcount
    owned only by the tuple."""

    def __init__(self, text):
        # produce many tokens from the text
        self.tokens = [bytes(text).decode("utf8", "replace").split() or ["x"]][0]
        self.i = 0
        self._prev = None

    def __iter__(self):
        return self

    def __next__(self):
        # drop the previously yielded object's external ref & churn heap
        self._prev = None
        gc.collect()
        if self.i >= len(self.tokens) + 4:
            raise StopIteration
        # Build a tuple with offsets + colocated strings that are ONLY
        # referenced by the tuple we return (no other owner). Create fresh
        # str objects each time (not interned) so a UAF would be visible.
        base = self.tokens[self.i % len(self.tokens)]
        s1 = (base + "é" + str(self.i)).swapcase()  # fresh, non-interned
        s2 = ("alt" + base + str(self.i)).swapcase()
        self.i += 1
        if self.i % 3 == 0:
            item = s1  # single string form
        elif self.i % 3 == 1:
            item = (0, len(base), s1, s2)  # offsets + colocated
        else:
            item = (s1, s2)  # colocated no offsets
        self._prev = item
        # extra heap pressure / allocate-free churn
        _ = [object() for _ in range(50)]
        del _
        return item


def evil_tokenizer(con, args):
    def tok(utf8, flags, locale):
        return EvilIter(utf8)

    return tok


def run_tokenizer(db, n):
    db.register_fts5_tokenizer("evil", evil_tokenizer)
    t = db.fts5_tokenizer("evil", [])
    data = b"the quick brown fox jumps over lazy dog cafe resume"
    for i in range(n):
        for io in (True, False):
            for ic in (True, False):
                r = t(data, apsw.FTS5_TOKENIZE_DOCUMENT, None,
                      include_offsets=io, include_colocated=ic)
                # force use of the result
                assert isinstance(r, list)
        if i % 500 == 0:
            gc.collect()
    return "tokenizer"


# ---------------------------------------------------------------------------
# 2. Use evil tokenizer inside a real FTS5 table (document indexing path)
# ---------------------------------------------------------------------------
def run_table_index(db, n):
    db.register_fts5_tokenizer("evil", evil_tokenizer)
    db.execute("CREATE VIRTUAL TABLE ftab USING fts5(a, tokenize='evil')")
    for i in range(n):
        db.execute("INSERT INTO ftab(a) VALUES(?)",
                   (f"the quick brown fox {i} cafe resume naive", ))
        if i % 200 == 0:
            db.execute("DELETE FROM ftab")
    db.execute("INSERT INTO ftab(ftab) VALUES('optimize')")
    return "table-index"


# ---------------------------------------------------------------------------
# 3. Adversarial aux functions
# ---------------------------------------------------------------------------
def build_aux_table(db):
    db.execute("CREATE VIRTUAL TABLE docs USING fts5(title, body)")
    for i in range(50):
        db.execute("INSERT INTO docs(title, body) VALUES(?,?)",
                   (f"title {i} cafe", f"the quick brown fox {i} resume naive body text"))


def run_aux(db, n):
    build_aux_table(db)
    hits = [0]

    def aux_everything(extapi, *params):
        # Touch every borrowed-ref / FTS5-pointer getter, interleaved with
        # reentrancy (gc, building/destroying objects, nested tokenize, and
        # query_phrase whose callback reenters again).
        gc.collect()
        _ = extapi.phrase_count
        _ = extapi.column_count
        _ = extapi.row_count
        _ = extapi.rowid
        _ = extapi.inst_count
        # phrases: FTS5-owned token pointers copied to str
        ph = extapi.phrases
        gc.collect()
        del ph
        # column_text returns FTS5-owned bytes -> copied
        for c in range(extapi.column_count):
            b = extapi.column_text(c)
            gc.collect()
            del b
            extapi.column_size(c)
            extapi.column_total_size(c)
            try:
                extapi.column_locale(c)
            except Exception:
                pass
        # inst_tokens: FTS5-owned pointers
        try:
            ic = extapi.inst_count
            for inst in range(ic):
                tk = extapi.inst_tokens(inst)
                gc.collect()
                del tk
        except Exception:
            pass
        # phrase location iterators
        for p in range(extapi.phrase_count):
            extapi.phrase_columns(p)
            extapi.phrase_locations(p)
            try:
                extapi.phrase_column_offsets(p, 0)
            except Exception:
                pass
        # aux_data set/get with an object whose __del__ reenters
        class Boom:
            def __del__(self):
                gc.collect()
        extapi.aux_data = Boom()
        _ = extapi.aux_data
        # nested tokenize using built-in tokenizer
        try:
            extapi.tokenize(b"nested cafe resume text", None)
        except Exception:
            pass

        # query_phrase whose callback reenters and drops refs + GCs
        def qcb(ext2, closure):
            gc.collect()
            _ = ext2.phrases
            for c in range(ext2.column_count):
                _ = ext2.column_text(c)
            closure[0] += 1
            return None
        try:
            if extapi.phrase_count:
                extapi.query_phrase(0, qcb, hits)
        except Exception:
            pass
        gc.collect()
        return len(params)

    db.register_fts5_function("auxall", aux_everything)

    for i in range(n):
        list(db.execute(
            "SELECT auxall(docs, title) FROM docs('quick OR fox OR cafe OR resume') "))
        if i % 300 == 0:
            gc.collect()
            # re-register the same-named function from outside to probe cbinfo
            db.register_fts5_function("auxall", aux_everything)
    return "aux"


# ---------------------------------------------------------------------------
# 4. Aux function that re-registers ITSELF (new callback) during the callback,
#    probing cbinfo->name lifetime (used after the Vectorcall).
# ---------------------------------------------------------------------------
def run_aux_self_reregister(db, n):
    db.execute("CREATE VIRTUAL TABLE d2 USING fts5(x)")
    for i in range(30):
        db.execute("INSERT INTO d2(x) VALUES(?)", (f"alpha beta gamma {i} fox", ))

    counter = [0]

    def rereg(extapi, *params):
        counter[0] += 1
        # Replace the function's own registration mid-callback. In SQLite fts5
        # this appends a new aux function entry; probe whether the current
        # cbinfo (whose ->name is read after this returns) gets freed.
        def other(e2, *p):
            return 1
        try:
            db.register_fts5_function("rereg", other)
        except Exception:
            pass
        gc.collect()
        return extapi.column_count

    db.register_fts5_function("rereg", rereg)
    for i in range(min(n, 500)):
        try:
            list(db.execute("SELECT rereg(d2, x) FROM d2('fox OR alpha')"))
        except Exception:
            pass
        # restore a sane callback for the next round
        db.register_fts5_function("rereg", rereg)
    return "aux-self-reregister"


def main():
    tests = [
        ("tokenizer", run_tokenizer),
        ("table-index", run_table_index),
        ("aux", run_aux),
        ("aux-self-reregister", run_aux_self_reregister),
    ]
    for name, fn in tests:
        db = make_db()
        iters = N
        if name == "table-index":
            iters = min(N, 2000)
        got = fn(db, iters)
        db.close()
        gc.collect()
        print(f"OK {got} ({iters} iters)")
    print("ALL CLEAN")


if __name__ == "__main__":
    main()
