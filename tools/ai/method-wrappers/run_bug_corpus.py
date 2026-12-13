#!/usr/bin/env python3
"""Run the apsw memory-safety bug corpus against a build, under AddressSanitizer.

WHY: the Argument-Clinic-style wrapper conversion folds in the C384 close-reentrancy
fix (see README.md).  This corpus is the regression gate: every reproducer below is a
concrete, previously-confirmed heap-use-after-free / reentrancy crash from the #637 /
#624 / #627 AI-report gists (ids C###), self-reproduced during the verification
campaign.  Running them under ASan proves two things at once:

  (1) the bugs this branch is meant to fix (C384 A-E) are actually fixed, and
  (2) the bugs already fixed on master (C287, C348, the C049 hook-publish family)
      did NOT resurface under the conversion.

HOW: each reproducer drives an adversarial Python callback that reenters apsw (closes
the object / mutates the container / frees the borrowed child) exactly when the C code
holds a borrowed pointer or a native handle.  Under the GIL the window is masked, so we
run under ASan with PYTHONMALLOC=malloc (so ASan sees PyObject lifetimes) -- that is the
only configuration in which these UAFs are observable.

  Build the ASan apsw with  tools/build_asan_plain.sh <srctree> <dest>  (plain gcc
  -fsanitize=address, linked so the asan runtime is resolved at load via LD_PRELOAD).
  Do NOT use the atheris/libFuzzer asan runtime here: its signal handler re-runs the
  faulting instruction, flooding DEADLYSIGNAL forever with no stack and ignoring
  abort_on_error -- useless for crash repro (it is only for coverage-guided fuzzing).

Usage:
  run_bug_corpus.py <asan_build_dir>
      asan_build_dir : a tree built by build_asan_plain.sh (contains apsw/__init__....so)
  env overrides: APSW_LIBASAN (default /usr/lib/x86_64-linux-gnu/libasan.so.8),
                 APSW_PYTHON (default sys.executable).

Exit status: 0 iff every CLEAN-expected reproducer was clean (no ASan report, no crash).
LATENT reproducers are reported but never fail the run (they are pre-existing, tracked
separately); a LATENT fault that also reproduces on a pristine master build is not a
regression of this branch.
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
REPROS = os.path.join(HERE, "repros")

# (file, args, bug-id, category, note)
#   category CLEAN  -> must finish with no ASan report and no crash (regression if it faults)
#   category LATENT -> known pre-existing (ASan-only); reported, never fails the run
CORPUS = [
    # --- C384 session/changeset close-from-callback UAFs -- THIS branch's fix ---
    ("repro_A_session_stream_close.py",        [],          "C384-A", "CLEAN", "session.changeset_stream output cb closes session"),
    ("repro_B_builder_add_close.py",           [],          "C384-B", "CLEAN", "ChangesetBuilder.add input cb closes builder"),
    ("repro_C_apply_close_conn.py",            ["conflict"],"C384-C", "CLEAN", "Changeset.apply conflict cb closes target db"),
    ("repro_C_apply_close_conn.py",            ["filter"],  "C384-C", "CLEAN", "Changeset.apply filter cb closes target db"),
    ("repro_D_builder_output_stream_close.py", [],          "C384-D", "CLEAN", "ChangesetBuilder.output_stream cb closes builder"),
    ("repro_E_table_filter_close.py",          [],          "C384-E", "CLEAN", "Session.table_filter cb closes session mid-write"),
    # --- already fixed on master -- must NOT resurface ---
    ("C287_cursor_convert_binding_uaf.py",     [],          "C287",   "CLEAN", "cursor sequence-binding converter mutates list (fixed 68f18bbc)"),
    ("C348_jsonb_default_key_uaf_repro.py",    [],          "C348",   "CLEAN", "jsonb default_key cb frees borrowed value (fixed)"),
    ("repro_authorizer.py",                    [],          "C049",   "CLEAN", "authorizer setter publish-ordering (fixed)"),
    ("repro_busy.py",                          [],          "C049",   "CLEAN", "busy_handler setter publish-ordering (fixed)"),
    ("repro_collation_needed.py",              [],          "C049",   "CLEAN", "collationneeded setter publish-ordering (fixed)"),
    ("repro_update_hook.py",                   [],          "C049",   "CLEAN", "update_hook setter publish-ordering (fixed)"),
    ("repro_wal_hook.py",                      [],          "C049",   "CLEAN", "wal_hook setter publish-ordering (fixed)"),
    # --- negative controls -- must always be clean ---
    ("control_safe.py",                        [],          "CTRL",   "CLEAN", "same churn, no adversarial reentrancy"),
    ("row_trace_REFUTED.py",                   [],          "CTRL",   "CLEAN", "row_trace refuted-safe (live traceback holds callable)"),
    ("jsonb_array_branch_REFUTED_probe.py",    [],          "CTRL",   "CLEAN", "jsonb array branch refuted-safe"),
    # fts probe is ~1.3s/iter (heavy aux-fn matrix); 30 adversarial iters is ample to
    # surface a UAF if present -- the default 3000 is an hour-long stress run.
    ("fts_borrowed_ref.py",                    ["30"],      "FTS",    "CLEAN", "fts extension-api borrowed-ref audit (clean)"),
    # --- known latent (ASan-only, pre-existing; not this branch's scope) ---
    ("C157_exec_trace_latent.py",              [],          "C157",   "LATENT","exec_trace borrowed callable on error path (ASan-only)"),
]

TIMEOUT = 300


def run_one(build_dir: str, libasan: str, python: str, fname: str, args: list[str]) -> tuple[int, bool, str]:
    env = dict(os.environ)
    env["LD_PRELOAD"] = libasan
    env["PYTHONMALLOC"] = "malloc"
    env["ASAN_OPTIONS"] = "detect_leaks=0:abort_on_error=1:halt_on_error=1"
    env["PYTHONPATH"] = build_dir
    with tempfile.TemporaryDirectory(prefix="corpus-") as td:
        env["TMPDIR"] = td
        try:
            p = subprocess.run([python, "-P", os.path.join(REPROS, fname), *args],
                               env=env, cwd=td, capture_output=True, text=True,
                               errors="replace", timeout=TIMEOUT)
            out = p.stdout + p.stderr
            rc = p.returncode
        except subprocess.TimeoutExpired as e:
            out = (e.stdout or "") + (e.stderr or "") + "\n<TIMEOUT>"
            rc = 124
    asan = "AddressSanitizer" in out or "DEADLYSIGNAL" in out or "runtime error:" in out
    return rc, asan, out


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    build_dir = os.path.abspath(sys.argv[1])
    libasan = os.environ.get("APSW_LIBASAN", "/usr/lib/x86_64-linux-gnu/libasan.so.8")
    python = os.environ.get("APSW_PYTHON", sys.executable)
    so = os.path.join(build_dir, "apsw")
    if not os.path.isdir(so):
        print(f"ERROR: {build_dir} has no apsw/ package (build it with build_asan_plain.sh)")
        return 2
    if not os.path.exists(libasan):
        print(f"ERROR: libasan not found at {libasan} (set APSW_LIBASAN)")
        return 2

    print(f"corpus build : {build_dir}")
    print(f"libasan      : {libasan}")
    print(f"python       : {python}\n")
    print(f"{'bug':8} {'category':7} {'result':10} reproducer")
    print("-" * 92)

    regressions = []
    latent_faults = []
    for fname, args, bug, cat, note in CORPUS:
        rc, asan, out = run_one(build_dir, libasan, python, fname, args)
        crashed = asan or rc in (134, 139, 124, -11, -6)
        if cat == "CLEAN":
            ok = (not crashed) and rc == 0
            result = "PASS" if ok else ("REGRESSION" if asan or rc in (134, 139, -11, -6) else f"FAIL(rc={rc})")
            if not ok:
                regressions.append((bug, fname, args, rc, asan))
        else:  # LATENT
            result = "clean" if not crashed else "latent-fault"
            if crashed:
                latent_faults.append((bug, fname, rc, asan))
        tag = f"{bug:8} {cat:7} {result:10} {fname} {' '.join(args)}  -- {note}"
        print(tag)

    print("-" * 92)
    n_clean = sum(1 for *_, c, _ in CORPUS if c == "CLEAN")
    print(f"\nCLEAN-expected: {n_clean - len(regressions)}/{n_clean} passed")
    if latent_faults:
        print(f"LATENT faults (pre-existing, NOT a regression of this branch): "
              + ", ".join(b for b, *_ in latent_faults))
    if regressions:
        print("\n*** REGRESSIONS ***")
        for bug, fname, args, rc, asan in regressions:
            print(f"  {bug}: {fname} {' '.join(args)}  rc={rc} asan={asan}")
        return 1
    print("\nALL CLEAN-expected reproducers passed -- no fixed bug resurfaced; C384 A-E fixed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
