# Argument-Clinic wrapper conversion + C384 fix: transform & bug-corpus regression

This directory holds the reproducible pipeline for the `wrapper-gen` branch work and the
memory-safety regression gate that validates it. Two scripts and a bundled corpus:

| file | what |
|---|---|
| `apply_conversion.py` | replays the whole C transformation: pristine apsw sources -> converted + C384-fixed |
| `run_bug_corpus.py` | runs the known-UAF reproducers under ASan; the regression gate |
| `repros/` | the bundled reproducers (self-contained; `import apsw`, PYTHONPATH-selected) |

The transform engine itself is `tools/convert.py` (+ `tools/gen_cmethods.py`); `build_asan_plain.sh`
in `tools/` builds the ASan apsw the corpus runs against.

## Why this was done

apsw hand-writes, per method/attribute, the same spine: closed-check -> argument parse ->
async bounce -> take the connection db-mutex -> `inuse++` -> do the work -> `inuse--` ->
leave the mutex -> return. ~216 of these. Two problems with hand-writing it 216 times:

1. **Boilerplate drift / release-on-every-path bugs** (the Clinic motivation): e.g. a buffer
   acquired in the spine must be released on *every* exit path; doing it by hand is where the
   dual-path release bugs live.
2. **The C384 close-reentrancy UAF family.** When a method holds a native handle (a
   `sqlite3_session`, a `sqlite3_changegroup`, a `sqlite3*` mid-apply) and dispatches a Python
   callback, that callback can reentrantly `close()` the object on the same thread. The db-mutex
   is **recursive**, so the reentrant close re-acquires it, frees the handle, and the outer C
   frame then reads freed memory. The GIL masks it; under ASan it is a clean heap-use-after-free.

The conversion fixes both mechanically. The spine moves into a generated `<Type>_<name>_method`
wrapper; the human keeps a spine-less **impl** that does only the work. The wrapper maintains an
`inuse` counter on the object *inside the mutex region*, and `close()` refuses
(`ThreadingViolationError`) when `inuse > 0`. That single, uniform guard closes the whole C384
family. A bonus for **free-threading readiness**: all per-`self` housekeeping now runs between
`DBMUTEX_ENSURE` and `sqlite3_mutex_leave` (the old hand code often mutated `self` *before* taking
the mutex), so the conversion itself removes the largest class of no-GIL self-field races.

See the design notes in the commit log of `src/gen/*` and `src/connection.c` / `src/session.c`.

## The transform: `apply_conversion.py`

Run it from the root of a pristine apsw tree (state before any branch change, apsw 3.54.1.0 /
commit `68f18bbc`). It:

1. runs `tools/convert.py --convert` on each convertible type file (connection, cursor, blob,
   vfs, vtable, session, fts, apsw) — tree-sitter partitions each convertible function into
   impl + generated wrapper, writes `src/gen/<base>_cpython.c`, repoints the PyMethodDef /
   PyGetSetDef table slots (incl. OLDNAME aliases) and any internal dealloc/teardown caller to
   the spine-less impl, and `#include`s the gen file;
2. adds the `int inuse;` counter to the five struct types that carry it (located by tree-sitter
   `struct_specifier`);
3. wires the C384 guard into the five **irregular** (hand-written, not generated) callback paths —
   the close() spines, `Changeset.apply`, `ChangesetBuilder.add`/`output_stream`,
   `Rebaser.rebase_stream`, and `session_table_filter_cb` (exact source anchors; these functions
   are untouched by step 1);
4. retires `testSourceChecks` (converted impls intentionally drop the in-body spine it enforced).

The bar is **semantic equivalence**, not a byte-identical diff: the hand branch left three early
items in `APSW_METHOD`-macro table form; the tool converts every item uniformly to a direct
wrapper-name row. Validated end-to-end: run on a pristine tree it produces a tree that builds with
all extensions and passes the full suite (245 OK) and the corpus below.

```bash
cd <pristine-apsw-tree>          # e.g. git checkout 68f18bbc; or an rsync'd copy
python tools/ai/method-wrappers/apply_conversion.py
python setup.py build_ext --inplace --force --enable-all-extensions --enable=COLUMN_METADATA --omit=icu
python -m apsw.tests            # expect 245 OK
```

## The regression gate: `run_bug_corpus.py`

Each reproducer in `repros/` is a concrete, previously-confirmed heap-use-after-free / reentrancy
crash from the #637 / #624 / #627 AI-report gists (ids `C###`), self-reproduced during the
verification campaign. The runner executes each under AddressSanitizer with `PYTHONMALLOC=malloc`
(the only configuration in which these GIL-masked UAFs are observable) and checks that every
CLEAN-expected reproducer finishes with no ASan report and no crash.

```bash
# build the ASan apsw for the candidate tree (plain gcc -fsanitize=address; NOT atheris)
tools/build_asan_plain.sh <srctree> /tmp/asan-build
# run the corpus against it
python tools/ai/method-wrappers/run_bug_corpus.py /tmp/asan-build
```

What it covers:
- **C384-A..E** — the session/changeset close-from-callback UAFs this branch fixes.
- **C287, C348, C049** (authorizer/busy/collationneeded/update_hook/wal_hook) — already fixed on
  master; here as "did it resurface under the conversion?" sentinels.
- negative controls (same churn without adversarial reentrancy; the refuted-safe cases).
- **C157** — a *known* latent (ASan-only) exec_trace borrowed-callable UAF, unfixed on master;
  reported as `LATENT` and never fails the run.

### Results (ASan, plain gcc, `LD_PRELOAD=libasan.so.8`, `PYTHONMALLOC=malloc`)

Run on the base (`68f18bbc`, before any branch change) and on branch HEAD (`c2d6a49e`):

| reproducer | base 68f18bbc | branch c2d6a49e |
|---|---|---|
| C384-A session.changeset_stream | **heap-UAF (abort)** | clean |
| C384-B ChangesetBuilder.add | **heap-UAF** | clean |
| C384-C Changeset.apply (conflict) | **heap-UAF** | clean |
| C384-C Changeset.apply (filter) | **heap-UAF** | clean |
| C384-D ChangesetBuilder.output_stream | **heap-UAF** | clean |
| C384-E Session.table_filter | **heap-UAF** | clean |
| C287 cursor sequence-binding | clean | clean |
| C348 jsonb default_key | clean | clean |
| C049 authorizer/busy/collationneeded/update_hook/wal_hook | clean | clean |
| controls (control_safe, row_trace, jsonb array) | clean | clean |
| fts borrowed-ref audit | clean | clean |
| C157 exec_trace (latent) | latent-fault | latent-fault |

Reading: C384 A-E move from heap-UAF to clean (the fix). C287/C348/C049 are clean on *both* — the
conversion did not resurface them. C157 faults on *both* — it is pre-existing and unfixed on master,
**not** a regression of this branch (building the base run is what proves that; the gate alone can't).
Running the gate on the base is a positive control: it confirms the reproducers actually bite, so a
"clean" on the branch is meaningful rather than a dead test.

The confirmed C384-C stack (base, before fix), for reference:
```
heap-use-after-free READ in sqlite3SafetyCheckOk  <- sqlite3_set_errmsg <- sessionChangesetApply
  freed by sqlite3LeaveMutexAndCloseZombie <- sqlite3_finalize <- sessionChangesetApply   (the
  conflict callback's db.close() zombified the connection mid-apply)
  allocated by Connection_init (sqlite3_open_v2)
```

## Tooling note (important, cost real time to learn)

Do **not** use atheris's `asan_with_fuzzer.so` runtime for crash *reproduction*. Its libFuzzer
signal handler catches SIGSEGV and re-runs the faulting instruction, so a real UAF turns into an
endless `AddressSanitizer:DEADLYSIGNAL` flood (it filled a 5 GB log here), ignores
`abort_on_error`, and prints no usable stack — it looks like a crash even on a *fixed* build.
That runtime is only for coverage-guided fuzzing. For crash repro use plain
`gcc -fsanitize=address` linked so the runtime resolves at load via `LD_PRELOAD=libasan.so.8`
(`build_asan_plain.sh`): ASan's own handler gives a real stack and a clean abort.

## Scope / what this is not

- The gists hold ~429 catalogued items (#624 C+py, #627) and 56 P1 in #637; most are catalog
  entries without standalone repros, or Python-level / data-loss / documentation-gap items.
  This corpus is the **C-level memory-safety** subset that was reduced to a runnable crash.
- Documentation-gap and by-design demonstrations (the SQLite-rule repros: backup-dest-in-use,
  non-deterministic-function-in-index, hook-reentrancy) and the backup two-mutex items are **not**
  in this gate: their semantics are inverted (exit 0 = gap demonstrated) and they are not fixed
  bugs that could resurface.
- C157 is tracked as a known latent item, not fixed here.
