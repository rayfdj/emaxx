# Round 478: stage 8 of the plan of runtime ownership, the parallel controls in CI and the records

Worktree /home/user/emaxx-r478, branch wip/r478, base 91d0901c (round
477 landed).  The briefs: briefs/common478.txt, briefs/r478.txt.
Scratch: /home/user/emaxx-work/scratch/r478/ (the runs' logs under
runs/).  Toolchain 1.100.0, `-j2', one build or one test process at a
time.

## 1. Stage 8's decisions against the tree at 91d0901c

The stage (docs/plans/runtime-ownership.md, "Stage 8: runner
configuration, controls and records") names nine files.  What each
holds at the base:

| File | The stage's decision | At 91d0901c |
|---|---|---|
| `.cargo/config.toml` | back to 2, the comment the resource reason | done (round 395, a25dd36a): lines 2-9, `RUST_TEST_THREADS = { value = "2", force = false }' with the reason (runtime tests serialize on the runtime; the second worker overlaps host-only tests; more starve the child-process deadlines) |
| `tools/grouped_gate.py` | groups keep `test_threads=1', the reason scheduling | done (round 395): the comment at lines 101-105, every GroupSpec at 1 (lines 92-107); `gate_environment' pins RUST_TEST_THREADS=1 (line 264) and the summary records it (line 715) |
| `tools/serial_grouped_gate.py` | comment only; stays serial for the frozen run's timing (D31) | done (round 395): lines 9-12 say so and name docs/testing.md; it does not misstate, so it is not touched |
| `.github/workflows/compat-runner.yml` | the D43 control stays there; a second control, the whole lightweight group at `--test-threads=4' | NOT done: the workflow has no control (one test step, lines 38-54, every command at `--test-threads=1' under a step-level `RUST_TEST_THREADS: '1'', line 40).  This round's step |
| `.github/workflows/frozen-run.yml` | stays serial (D31) | as decided, untouched: RUST_TEST_THREADS=1 at lines 199, 267, 412-473, the gate run by `tools/serial_grouped_gate.py' (line 413) |
| `module-eglot.yml', `openpgp-linux.yml', `loader-timeout-diagnostic.yml` | keep their pins, for readable output | as decided, untouched (module-eglot.yml 107, 117, 180; openpgp-linux.yml 128, 138, 140; loader-timeout-diagnostic.yml 110, 116) |
| `docs/testing.md` | the thread counts and why | partly done (round 395): lines 28-38 (two test threads, why, "A run at four test threads passes whole (D43)") and 95-98 (the gate's one thread a group is scheduling).  The controls are not described: this round |
| `HANDOVER.md` (D43 entry) | D43's state | lines 37258-37263 say the control in CI awaits the owner and no macOS run has been made: to be brought up to date, this round |
| `docs/honesty-audit-2026-08-18.md` (rows 157 and 84) | 157's recorded cause is stale (the plan's 0.1 and 1.7); 84's thread count is its disclosed design | NOT done: row 157 (line 89) and "Finding 157" (line 5459) still give "Lisp runs on a spawned thread" as the cause; row 84 (line 55) says nothing of the thread count.  This round |
| `docs/milestones.md` | mark A4.7, C5.1, C5.3 and D43 | not this round's: the landing side marks them when the CI control's logs exist |

So what round 395 left is what its entry says: the control in CI, the
records of it, and C5.3's check (the gate was tried in rounds 396 and
398 and held back twice; the owner decided the item closes on
hand-checks).

## 2. The control step

### 2.1 What the two controls select (the head's gate test binary)

The library test binary, gate profile, built at 91d0901c with `-j2' in
8 m 46 s: 3,922 tests.  `classify_inventory' (tools/grouped_gate.py)
gives the gate's groups 415, 305, 329, 257, 370 (eval_01 to eval_05),
1,066 (primitives), 108, 84, 69 and 919 (lightweight): the counts of
the last gate (/home/gate/out/r477c/summary.json, 919 in its
lightweight log).

- D43's control, the plan's stage 3 command, selects 511: 54 whose name
  holds `lisp::types::', 42 `lisp::alloc::', 415
  `lisp::eval::tests::eval_01::'.  (96 of them are also in the
  lightweight group: the two controls overlap there.)
- The lightweight group: 919 names, 76,920 bytes as arguments (the
  longest 128), well under one process's argument limit, so one
  `--exact' run takes them all.

### 2.2 libtest's precedence

No rust-src is installed for 1.100.0, so the precedence is shown, not
quoted: scratch/r478/libtest-demo/overlap.rs, four tests that each
stay 300 ms in their body and record how many were there at once,
built with `rustc --edition 2024 --test' under 1.100.0
(libtest-demo/demo.txt):

| Environment | Argument | Most in a body at once |
|---|---|---:|
| none | `--test-threads=1' | 1 |
| RUST_TEST_THREADS=1 | none | 1 |
| RUST_TEST_THREADS=1 | `--test-threads=4' | 4 |
| RUST_TEST_THREADS=4 | `--test-threads=1' | 1 |
| RUST_TEST_THREADS=2 | `--test-threads=4' | 4 |
| RUST_TEST_THREADS=4 | none | 4 |

The command line's `--test-threads' wins over the variable in both
directions.  In the workflow the existing test step's
`RUST_TEST_THREADS: '1'' is step-level (compat-runner.yml line 40), not
the job's, so the new step does not inherit it; under `cargo test'
`.cargo/config.toml' gives the test process 2 (`force = false'), and
the explicit `--test-threads=4' wins over that.  The controls' own logs
show more than one worker: libtest prints a result as its test ends, in
name order with one worker (the gate's serial lightweight log: 919
lines, 0 out of order), and the controls' lines are out of order (run
explore-1: 94 of 511 and 126 of 919).

### 2.3 The environment

The gate's but for the thread count (`gate_environment'): LANG=C and
LC_ALL=C in the step's `env', EMAXX_FIXTURE_IMAGE_DIR at the gate's
`target/grouped-gate/fixture-images' exported in the script (an
absolute path from $PWD).  RUST_MIN_STACK comes from
`.cargo/config.toml' through `cargo test'.  No EMAXX_IMAGE_TEMPLATE:
the gate's lightweight group runs without it, and the controls boot
from the shared loadup image each time.

Why the shared image: without EMAXX_FIXTURE_IMAGE_DIR every boot
rebuilds the loadup state.  D43's control at four threads in a bare
environment: 511 passed, 0 failed, in 916.5 s (15 m 17 s in all;
runs/d43-bare-1.log).  With the directory: 511 passed in 151.5 s the
first time (the image dumped once, 17.7 MB), 92 s after.  The job has
45 minutes for everything.

### 2.4 FINDING: the job has no GNU tree, and the controls need one

compat-runner.yml's job checks out Emaxx alone (`path: emaxx'); the
tests look for GNU's tree at `../emacs' of the manifest directory
(`compat::project_root().join("../emacs")', src/test_support.rs 276,
353, 498; src/lisp/eval/tests.rs 492), compiled in.  The existing
step's six library filters (40 tests) need none: with /home/user/emacs
hidden (a private mount namespace, `unshare -m' and a tmpfs over the
directory, seen by the one test process only) they pass, 20, 3, 6, 1,
6 and 4.  The controls do not:

| Control | With GNU's tree | Tree hidden |
|---|---|---|
| D43's (511) | 511 passed | 138 passed, 373 failed: 364 of eval_01's 415, 10 of `lisp::types::' (runs/d43-nognu.log) |
| lightweight (919) | 919 passed | 781 passed, 138 failed: `lisp::primitives' 72, `lisp::eval' 34, `lisp::types' 10, anti_cheat 9, native_comp 4, bytecode 4, others 5 (runs/lw-nognu.log) |

So the step as the owner approved it, one step in this job, cannot
pass there: the job would need GNU's built tree first, which the
frozen run's job gets in three steps (frozen-run.yml 89-93 the
checkout of emacs-mirror at 636f166c, 119-123 the cache's restore,
124-140 the build on a miss and the cache's save) and more packages
(94-105).  Building GNU inside the one step is no way: the job's limit
is 45 minutes and its existing step already cleans and builds the gate
profile twice and runs clippy.  Nothing else in the workflow may
change in this round, so the step is written to say what it needs: it
tests `../emacs/src/emacs' first and fails the job, with an error
line, when the tree is not there (never a skip: a control that did not
run must not read as passed).  What the landing side has to decide
with the owner: give this job the tree (those steps), or run the
controls in a job that has it.  Until then a dispatch of
compat-runner.yml fails at this step, after the cache's save, with
the existing checks' logs uploaded as before.

### 2.5 The step (75e51ec3)

Placed after the cache's save and before the artifact's upload: after
the existing tests, as asked; after the save so that a control's
failure does not cost the job its cache (the save is `if: success()')
and the loadup image is not cached; before the upload (`if: always()')
so that its logs go with the others'.

- `set -euo pipefail' (GitHub's `shell: bash' already runs `-eo
  pipefail'; the script says it and adds `-u'): `cargo test ... | tee'
  fails the step when the tests fail.  No `|| true', no retry.
- D43's control: the plan's command, logged to
  `target/compat-runner-checks/parallel-d43.log'; then each of the
  three filters must have a result line (`grep -q "^test $filter"'), so
  a renamed module cannot leave a filter selecting nothing unseen.
- The lightweight control: `python3 tools/grouped_gate.py --list-group
  lightweight' into `parallel-lightweight-names.txt' (uploaded with the
  logs: what was selected); `mapfile' reads the names; the count must
  not be zero (`test "${#lightweight[@]}" -gt 0'); one `cargo test
  ... -- --test-threads=4 --exact "${lightweight[@]}"', logged to
  `parallel-lightweight.log'; then libtest's own `running N tests' line
  must be the names' count (`grep -qx'): with `--exact' a name selects
  at most one test, so N equal to the count means every name ran or
  was reported ignored, and none silently matched nothing.

`grouped_gate.py --list-group NAME' (new; `group_names'): builds the
library test binary as the gate does (`discover_test_binary'), lists
it, classifies with `classify_inventory(..., "lib")' and prints the
group's names.  It runs before main makes an artifact root, so a gate
run is untouched: with no `--list-group' main's path is the old one
line for line.  It fails where the gate would refuse the inventory (an
unclassified eval group, an empty group, a failed listing), exit 1 and
nothing on stdout; argparse refuses a name that is no library group.
From the command line it prints the same 919 names as the in-process
classification.

tools/test_grouped_gate.py, four tests (18 in all, passing).  Five
mutations of the mode each fail them: returning every group's names;
the failure path returning 0; the failure path falling through; the
listing's status not checked; the success path falling through into
the gate.  (The first form of two of these tests let that last
mutation run the real gate, with the stable toolchain since the
mutation's shell had no RUSTUP_TOOLCHAIN: I stopped my own processes
by pid after two minutes and removed what they had made, literal
paths: target/grouped-gate/run-1798660026350503606-25945,
target/gate/.fingerprint, target/gate/deps, target/gate/incremental,
target/gate/examples and 63 old-layout directories of
target/gate/build listed in scratch/r478/stray-build-dirs.txt.  The
tests now call main with an artifact root that exists, so a listing
that goes on into the gate stops with 2 before any build.)

## 3. The local runs

`scratch/r478/run-step.sh LABEL' takes the step's own `run' text out of
the workflow file with python3's yaml, runs it under `bash --noprofile
--norc -eo pipefail' (GitHub's `shell: bash') in the worktree with the
step's `env' (LANG=C, LC_ALL=C), RUST_TEST_THREADS unset as in the job
and RUSTUP_TOOLCHAIN=1.100.0 (the job's `rustup default'), and keeps
the two logs, the names and the script under `runs/LABEL/'.  One
process at a time; nothing else of mine ran beside them.  The session
is root's (the gate's validation runs as another user; I have none to
run as with this target directory).

At 75e51ec3 (the step's commit; the tree clean):

| Run | Step's exit | D43's control | Lightweight | Whole step |
|---|---|---|---|---|
| head-1 | 0 | 511 passed, 0 failed, 0 ignored, 90.2 s | 919 passed, 0 failed, 0 ignored, 58.9 s | 150 s |
| head-2 | 0 | 511 passed, 0 failed, 0 ignored, 85.6 s | 919 passed, 0 failed, 0 ignored, 53.3 s | 139 s |
| head-3 | 0 | 511 passed, 0 failed, 0 ignored, 84.1 s | 919 passed, 0 failed, 0 ignored, 54.3 s | 139 s |

(An exploratory run of the same script before the commit, explore-1:
the same counts, 92.0 s and 57.7 s.)  The names' file holds 919 each
time, the gate's count.  The serial gate runs the lightweight group in
62 s and eval_01, with its image template, in 128 s: four threads buy
little, as docs/testing.md says, since the tests that run Lisp take
the runtime in turn.

### 3.1 D43's control on a commit before the round of "Four test threads"

The commit: 6d49b233 ("The CI of round 393", the parent of round 395's
first commit a28d6ce9; it holds round 394).  The repository here is
shallow on this branch but the object is in the store.  A worktree at
scratch/r478/base (`git worktree add --detach'), a link
scratch/r478/emacs to /home/user/emacs so that its `../emacs' is GNU's
tree, CARGO_TARGET_DIR=scratch/r478/base-target, the library test
binary alone on the gate profile with `-j2': it builds under 1.100.0
(8 m 16 s).  Its inventory is 3,679 tests and the control selects 470.
Run in the step's environment (LANG=C, LC_ALL=C, the shared loadup
image under base-target, RUST_TEST_THREADS unset; that tree's
`.cargo/config.toml' gives 1 and the explicit `--test-threads=4' wins),
scratch/r478/base-run.sh:

| Run | Threads | Result |
|---|---:|---|
| base-serial | 1 | 470 passed, 0 failed, 72.1 s (the reference: GNU's tree is the one repinned since) |
| base-1 | 4 | 470 passed, 0 failed, 71.8 s |
| base-2 | 4 | 470 passed, 0 failed, 75.9 s |
| base-3 | 4 | 470 passed, 0 failed, 78.3 s |

**The control did not reproduce there**: 3 of 3 passed.  That agrees
with HANDOVER: the crash D43 recorded went in round 389 (stage 3, the
frontier the runtime's: "the library tests run on two test threads
without the crash D43 recorded, when the fixture image exists"), and
round 390 reports no crash or hang at two and four threads; what round
395 changed for four threads was the census readers and the boots'
permit, which this control's 470 tests did not fail on in these three
runs.  The plan's expectation of a crash or a census failure is for
the commit before its stage 3 (before round 389).

## 4. C5.3's hand-check at 75e51ec3 (src/ as at 91d0901c)

### 4.1 The property

Every `pub' function of the library reachable from outside the crate
that can run Lisp or touch the heap takes `&Runtime' (or a type that
holds the runtime), or is unsafe with its contract stated, or cannot
be reached without one.

### 4.2 Method

1. The list of what is reachable is rustdoc's, not a reading of the
   text (the text-reading gate failed twice on exactly that):
   `RUSTC_BOOTSTRAP=1 cargo rustdoc --locked --lib -j2 -- -Z
   unstable-options --output-format json' under 1.100.0 (the JSON
   output is unstable on a stable toolchain, hence the variable; a
   reading aid, nothing built from it), format 61, private items left
   out: scratch/r478/emaxx-api.json, 1,834 items.
2. scratch/r478/c53/api.py walks it from the crate root through public
   modules and re-exports and prints one line a function with its
   signature (c53/api.txt): free functions, inherent methods, methods
   of trait impls written in the crate, trait items.  It then takes
   every type the index holds that no public path names (rustdoc keeps
   them when a public signature mentions them) and checks that every
   function of the index is placed.
3. rustdoc does not list the methods of a type whose module is
   private, even when a public function hands a value of it out or an
   alias names it.  So for each type in a listed signature (results,
   closure arguments, aliases) I read its `impl' blocks for fully `pub'
   functions and its public fields: `StringBorrow',
   `SharedStringState', `StringProperties', `RootedIntoIter',
   `HostSymbols', `GapText' (the alias `emaxx::lisp::ScanText'),
   `acl::Export', `DaemonState'; and a script over the JSON for public
   fields naming a type of `lisp', `buffer' or `overlay' (one that can
   be reached: `SharedStringState.props').
4. Each function is then classed, the 14 host ones by reading their
   bodies.
5. For what breaks the property: the path from outside written out,
   and run (4.5).

### 4.3 Counts

Public modules: 8 (`emaxx', `anti_cheat', `batch', `compat', `lisp',
`lisp::acl', `perf', `tty'); 2 macros (`errprint!', `errprintln!', which
call `lisp::stderr_write'); 14 constants; 3 aliases.  Functions of the
crate in the listing: 307 (76 free, 50 inherent methods, 178 methods of
trait impls, 3 trait items), and 11 of std's blanket impls.

| Class | Count | What |
|---|---:|---|
| A. takes `&Runtime', or is the handle's own | 12 | the nine entry points (`batch::run_batch', `run_batch_with_actions', `run_batch_with_large_stack', `run_batch_process_with_large_stack', `startup_image_loads', `version_banner'; `lisp::run_ert_file'; `tty::run'; `anti_cheat::enforce_all'), `Runtime::lock', `Runtime::with_host_symbols', `Drop for Runtime' |
| B. unsafe, its contract stated | 2 | `lisp::GapRange::parts' ("# Safety": the bytes kept and unwritten while the slices are used; no public constructor of a `GapRange' besides), `lisp::acl::dynlib_func' ("# Safety"; dlsym, no Lisp) |
| C1. `compat' and `perf' | 217 | 52 free functions, 23 methods, 142 derived: reports, selectors, oracle files, subprocesses (GNU's binary, cargo).  Outside their tests neither file names the interpreter, a Lisp value or `with_runtime'; `compat''s two boot-environment guards take the runtime only under `cfg(test)' |
| C2. host state only | 14 | `lisp::stderr_write', `write_standard_output', `init_standard_fds', `set_initial_argv', `close_output_streams' (stdio's state: atomics and a mutex), `install_fatal_signal_handlers', `init_atimer' (a timerfd, a POSIX timer, a handler), `init_process_nofile_limit', `latch_trace_load_errors' (a OnceLock), `set_build_details', `set_daemon_state', `tty::set_dev_tty', `batch::executable_fingerprint_hex', `tune_allocator' (empty on Linux) |
| C3. derived impls of host data | 13 | `BatchAction', `BatchRunOptions', `BatchRunOutcome', `DaemonState' (Clone, Debug, PartialEq, Default), `GapRange: Clone' |
| E. items of crate traits no public path names | 3 | `GapBytes::gap_bytes'; `PropertyKey::is' and `names' (they take a `Value', which nothing public hands out, and the trait cannot be brought into scope) |
| **D. breaks the property** | **46** | `emaxx::lisp::StringObjectRef' 17, `emaxx::lisp::RootedVec' 29 (4.4) |

By reading, beyond rustdoc's list: `ScanText' (`GapText') has two
fully public methods, `raw_parts' and `halves', and derives `Default',
`Clone' and `Copy'; it is buffer text in an `Rc<Vec<u8>>', host
memory, no heap object (class C).  `HostSymbols' has no public method
and is reached only inside `Runtime::with_host_symbols' (class A).
`StringBorrow' (Deref to `SharedStringState', Drop),
`SharedStringState::bytes' and its field `props',
`StringProperties::has_intervals', and `RootedIntoIter' (Iterator,
DoubleEndedIterator, Drop) are reached only through class D's two
types and go with them.

### 4.4 FINDINGS: two public types break the property

The earlier hand-checks (HANDOVER, round 398: "the ten public
functions that run Lisp take the handle, and no other public function
reaches Lisp ... and no public signature can name a Lisp value") were
of a tree whose `lisp' module re-exported nothing of the heap.  Since
then (after round 398 and before 12 December, the shallow history's
first commit here, b09102ee; the rounds of A2.5's aliasing half)
src/lisp/mod.rs re-exports six items "for the examples in their
documentation": `ScanText', `RootedVec', `StringObjectRef', `acl',
`GapRange' and `HostSymbols' (lines 527-545).  Four keep the property
(4.3).  Two do not, and a public signature now names a Lisp value.

**F1. `emaxx::lisp::StringObjectRef': a Lisp string made and kept
outside the crate with no `Runtime', read after it is swept (shown).**
- Constructors, all safe and public, none taking a `Runtime': `new
  (String)' (src/lisp/types.rs 107), `From<String>', `From<&str>',
  `From<&String>' (143-157), `FromIterator<char>' and
  `FromIterator<&char>' (161-170).  Each allocates a string on the Lisp
  heap (`StringObjectRef::from_text' → `alloc::allocate_string').
  Readers: `into_string', `with_bytes', `with_state', `borrow', `data',
  `Debug', `PartialEq', `Hash', `From<StringObjectRef> for String'.
  The handle is `Copy' and holds nothing: no root, no hold of the
  runtime.
- What the allocator's own guard gives: a thread that holds no runtime
  takes a tenure at its first allocation (it then holds the runtime
  until it exits), so two threads do not allocate at once.  That is the
  part of the property that "does not rest on the convention" (round
  398), and it still holds.
- What it does not give: the handle outlives every collection boundary.
  A scoped entry registers its own frame as the stack's bottom
  (`with_runtime', src/lisp/runtime.rs 548-570, whose comment says "no
  public caller holds or returns Lisp GC handles"), so a caller's
  frames are not scanned, and a `Vec' of handles is on the Rust heap,
  which no collection scans.  With a handle (`Runtime::lock') the
  thread has no tenure, so dropping the handle gives the runtime up
  while the string handles live on, and another thread's collection
  frees them too.
- From outside the crate, safe code, one thread (4.5 runs it):
  `let runtime = emaxx::Runtime::lock(); let kept: Vec<_> =
  (0..2000).map(|i| emaxx::lisp::StringObjectRef::new(format!(..)))
  .collect();' then a public entry whose Lisp collects and makes
  strings, then `kept[i].with_bytes(..)': the cells were swept and
  given to the entry's strings.

**F2. `emaxx::lisp::RootedVec': a region entered in the collector's
registry by a thread that holds no runtime (by reading; a probe ran
clean).**
- `new', `with_capacity', `from_vec', `From<Vec<T>>', `FromIterator',
  `Default', `Clone' and every mutator are safe and public for any `T'
  (its own doctest calls `emaxx::lisp::RootedVec::from_vec(vec![1, 2,
  3])' with no runtime, src/lisp/alloc.rs 998-1003).  A vector with a
  buffer enters (address, bytes) in HEAP_ROOTS (`record', 1103-1116);
  none of it takes the runtime.
- A collection copies the registry's regions under its mutex, lets the
  mutex go, and reads every word of every region (`mark_all_stacks',
  1889-1900; its SAFETY comment: "a registered buffer is a live
  allocation of that size").  The registry is the process's, so the
  regions of a thread that does not hold the runtime are read by the
  holder's collection: while that thread writes them (`set', `push'
  within the capacity: no lock), a data race; and after it dropped the
  vector (the entry removed and the buffer freed between the copy and
  the read), a read of freed memory.
- Inside the crate every maker of a RootedVec holds the runtime; from
  outside nothing makes that so.

Not findings, noted: `Runtime::with_host_symbols' runs its closure
under the runtime's state lock ("so it only reads or clones"), and a
closure that takes a second handle there would wait on that lock;
`PropertyKey::is' names `Value' in a public trait's signature but
neither can be reached.

### 4.5 The probes (scratch/r478/c53/r478_c53_probe.rs, never in the tree)

An integration test, so a crate outside the library, copied to tests/
for the build (`cargo test --locked --profile gate -j2 --test
r478_c53_probe --no-run'), run by name one at a time, and removed.  It
compiles: the calls above are the public API's.

- `strings_made_outside_are_read_after_a_public_entry_collects' (F1):
  2,000 strings `kept string number NNNNNN' made with
  `StringObjectRef::new' under a handle and kept in a Vec; their bytes
  copied; `run_batch_process_with_large_stack' with a bare editor
  evaluating a collection, 4,000 `(make-string 25 ?x)' kept in a list,
  a collection; then each kept string read with `with_bytes'.
  **Result: "2000 of 2000 kept strings read other bytes after the
  entry; first Some((0, "xxxxxxxxxxxxxxxxxxxxxxxxx"))"**, the test's
  assertion fails (exit 101; c53/probe-strings.log).  Every kept handle
  names a cell that was swept and now holds one of the entry's strings:
  a use after free in safe code through the public API.
- `rooted_vecs_made_without_the_runtime_beside_a_holders_collections'
  (F2): one thread makes a RootedVec of 4M words, stores into it and
  drops it, in a loop, never holding the runtime (the other thread's
  `Runtime::lock' returns beside it); the other runs 400 collections
  in a public entry.  **Result: no fault in this run**, 13,130 rounds
  beside the 400 collections, 0.36 s (c53/probe-vectors.log).  The
  race is by reading only; the run does not show it.

### 4.6 Verdict

The property does not hold at this head: F1 is shown by a run, F2 by
reading.  By the brief no source is changed for either (none is
expected in the round) and nothing is papered over: the records say
what was found, C5.3 is not to be marked on this hand-check, and the
fix is another round's (the two re-exports back inside the crate with
their doctests moved to where they compile, or constructors that take
the handle; the landing side's and the owner's to decide).

## 3.2 (addition) D43's control on the commit before the plan's stage 3

Since the control passes before round 395, the same worktree was moved
to 617fc9fb ("The CI of round 387", which follows round 388's commits
and precedes round 389's first, c6f3f0ff "The allocation frontier
moves with the runtime"): the commit the plan's stage 3 calls its
base.  It builds under 1.100.0 (4 m 41 s on the same target); the
control selects 466 of 3,648.  Same environment, 600 s allowed a run:

| Run | Threads | Result |
|---|---:|---|
| base388-serial | 1 | 466 passed, 0 failed, 70.7 s |
| base388-1 | 4 | FAILED: 452 passed, 14 failed (9 of `lisp::types::tests', 3 of eval_01, 1 `ownership_tests', 1 `alloc::verifier_tests'; assertions at src/lisp/runtime.rs 239, alloc/strings.rs 643, types.rs 4499, 4505, 4982), exit 101 |
| base388-2 | 4 | the test process died of SIGABRT after 434 result lines (a panic at src/lisp/alloc.rs 1640), exit 101 |
| base388-3 | 4 | the test process died of SIGSEGV after 453 result lines, exit 101 |

So the control fails 3 of 3 where the plan expected it (failed tests,
an abort, a crash: D43), passes 3 of 3 one stage before "Four test
threads", and 3 of 3 at the head: it tells the trees apart.

The worktree (`git worktree remove --force
/home/user/emaxx-work/scratch/r478/base', then `git worktree prune'),
its target (`rm -rf /home/user/emaxx-work/scratch/r478/base-target')
and the link (`rm /home/user/emaxx-work/scratch/r478/emacs') are
removed; the runs' logs stay under scratch/r478/runs/base-* and
base388-*.

## 5. The records (6e8c600e)

- docs/testing.md: "The parallel controls" (the two commands, the
  selection by `--list-group', what fails the step, the logs, the
  environment, the precedence of `--test-threads', GNU's tree and the
  job that lacks it, a table of where each count stays and why, the
  measured times); the first section points to it.
- tools/serial_grouped_gate.py: its comment (lines 9-12) says the
  schedule is for the frozen run's timing (D31), not for soundness; it
  does not misstate.  Unchanged.
- HANDOVER.md, the D43 entry (among "Known differences", near line
  37258): the control, its runs at the head and on the two older
  commits, why D43 stays unmarked.
- docs/honesty-audit-2026-08-18.md: row 157 keeps its status text and
  gains a note that the recorded cause is stale (where Lisp runs, with
  the files; the probe scratch/r478/probe157.el: `(state thcount (eq
  main-thread (current-thread)))' is ("R" 1 t) on GNU's binary and on
  bin/b478a/emaxx; with a live `make-thread' thread thcount is 2 on GNU
  and 1 on Emaxx, `all-threads' 2 on both; after `(call-process "sleep"
  nil 0 nil "2")' 1 on both); the dated paragraph "Finding 157" gains
  a pointer to it; row 84 gains the note that the thread count with a
  live Lisp thread is its design.  Whether row 157's status and
  milestones' E157 change is the landing side's.
- docs/plans/runtime-ownership.md, stage 8: "What landed" (round 395's
  part, this round's, the runs) and "What did not" (the job without
  GNU's tree, no item marked, C5.3's hand-check and its two findings).
- docs/milestones.md: untouched.

## 6. Checks

- `cargo fmt --check': clean before each commit.
- The code builds: no file under src/, tests/ or Cargo's manifests
  changes in the round (`git diff --stat 91d0901c..HEAD': the workflow,
  two tools, four documents); the gate profile's library test binary,
  library, binaries and one integration test were built from this
  tree in the session.
- `python3 tools/test_grouped_gate.py': 18 tests pass (14 before).
- `git diff --check' clean; python3's yaml parses the workflow (7
  steps, the new one sixth; `timeout-minutes' 45 untouched).
- tools/round_audit.py: untouched.
- `cargo clippy --locked --all-targets --all-features -j2 -- -D
  warnings' at 6e8c600e: clean (exit 0, 1 m 45 s; scratch/r478/clippy.log).

## 7. Status at hand-back

Commits on wip/r478 (pushed), base 91d0901c:
- 75e51ec3 CI: the parallel controls of D43 at four test threads
- 6e8c600e Records: stage 8's controls, their runs, rows 157 and 84

Done, in order: the stage's decisions checked against the tree (1);
the step and the listing mode with its tests (2); both controls three
times at the head, run as the step runs them (3), D43's control on
6d49b233 (3.1) and on 617fc9fb (3.2); C5.3's hand-check (4); the
records (5); the checks (6).  The three head runs were at 75e51ec3;
6e8c600e changes documents only, and the test binary is the same.

Left, and whose it is:
1. The CI step cannot pass in compat-runner.yml's job until that job
   has GNU's built tree (2.4): the landing side's and the owner's
   (more than the one step approved).  No workflow was dispatched.
2. C5.3 does not hold at this head (4.4: F1 shown, F2 by reading).  No
   source changed; the fix is another round's, and the item is not to
   be marked on this hand-check.
3. docs/milestones.md (A4.7, C5.1, C5.3, D43; E157's line) and the
   round's own HANDOVER entry: the landing side's.

Found, not this round's (one line each):
- The audit's row 157 keeps the word OPEN and milestones' E157 its old
  text, though the difference no longer shows (noted in the row).
- `Runtime::with_host_symbols' runs its closure under the runtime's
  state lock; a closure that takes another handle there would wait on
  it (read, not run).
- tools/grouped_gate.py builds with whatever toolchain the shell
  gives, without `--locked' or `-j2': run here without
  RUSTUP_TOOLCHAIN it built with stable into the old target layout.
- docs/plans/runtime-ownership.md's stage 3 names compat-runner.yml "a
  cheap job" for the control; that job has never had GNU's tree.

## 8. C5.3 restored (the round's second part)

Brief: briefs/r478b.txt.  Worktree and branch as before, head 6e8c600e
at the start.  Scratch: /home/user/emaxx-work/scratch/r478b/ (logs/,
runs/, tools/, mimic/).  The landing side's decision is taken as
stated: the two types stay nameable from outside, no constructor of
either is reachable there, no new trait, token, marker, feature, cfg,
static or wrapper.

GNU: code outside the core, a module, reaches Lisp values only through
its `emacs_env' (emacs-module.h; module.c roots what it hands out);
make_string, build_string and the specpdl are not a module's to call.

### 8.1 The guards (27a7d668)

Twelve compile-fail examples, one a constructor, in the two types'
documentation: `StringObjectRef' (src/lisp/alloc/strings.rs, the
struct's own doc, which it had none of) and `RootedVec'
(src/lisp/alloc.rs, after its four examples).

| # | Type | Constructor | The example's line | Code |
|---|---|---|---|---|
| 1 | StringObjectRef | `new' | `emaxx::lisp::StringObjectRef::new(String::new())' | E0624 |
| 2 | | `From<String>' | `<emaxx::lisp::StringObjectRef as From<String>>::from(String::new())' | E0277 |
| 3 | | `From<&str>' | `<... as From<&str>>::from("")' | E0277 |
| 4 | | `From<&String>' | `<... as From<&String>>::from(&String::new())' | E0277 |
| 5 | | `FromIterator<char>' | `<... as FromIterator<char>>::from_iter(['a'])' | E0277 |
| 6 | | `FromIterator<&char>' | `<... as FromIterator<&char>>::from_iter(&['a'])' | E0277 |
| 7 | RootedVec | `new' | `emaxx::lisp::RootedVec::<i32>::new()' | E0624 |
| 8 | | `with_capacity' | `emaxx::lisp::RootedVec::<i32>::with_capacity(1)' | E0624 |
| 9 | | `from_vec' | `emaxx::lisp::RootedVec::from_vec(vec![1])' | E0624 |
| 10 | | `Default' | `<emaxx::lisp::RootedVec<i32> as Default>::default()' | E0277 |
| 11 | | `From<Vec<T>>' | `<... as From<Vec<i32>>>::from(vec![1])' | E0277 |
| 12 | | `FromIterator<T>' | `<... as FromIterator<i32>>::from_iter([1])' | E0277 |

Decision: the trait impls are named in full (`<T as Trait>::f'), not
through `.into()' or `.collect()', so each example depends on the one
impl it guards: with another impl opened again it still fails, and
with its own opened it compiles.  (`T::from(x)' would also fail, but
against the reflexive `From<T> for T' with E0308, a reason that is not
the guard's.)

At the base (6e8c600e's source with the guards added) every one of
them compiles, so the doc stage fails twelve times
(`RUSTUP_TOOLCHAIN=1.100.0 cargo test --locked --profile gate --doc
-j2', exit 101; logs/doc-step1.log):

```
running 9 tests ... test result: ok. 9 passed; 0 failed
running 30 tests
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1030) - compile fail ... FAILED
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1036) - compile fail ... FAILED
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1042) - compile fail ... FAILED
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1048) - compile fail ... FAILED
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1054) - compile fail ... FAILED
test src/lisp/alloc.rs - lisp::alloc::RootedVec (line 1060) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 125) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 131) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 137) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 143) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 149) - compile fail ... FAILED
test src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 155) - compile fail ... FAILED
---- src/lisp/alloc/strings.rs - lisp::alloc::strings::StringObjectRef (line 125) stdout ----
Test compiled successfully, but it's marked `compile_fail`.
test result: FAILED. 18 passed; 12 failed; 0 ignored
```

(the other eleven with the same line; the 18 older compile-fail
examples pass).  Before the guards the stage was 9 passing and 18
compile-fail, all ok (logs/doc-base.log).

**Does 1.100.0's rustdoc check a fence's error code?  No, not on the
stable channel.**  scratch/r478b/mimic/lib.rs, never committed: a type
with a crate-private `new' and two examples calling it from outside,
one marked `compile_fail,E0624' (the right code) and one
`compile_fail,E0308' (a wrong one), built with `rustc --edition 2024
--crate-type rlib' and run with `rustdoc --edition 2024 --test'.  Under
1.100.0 both pass ("2 passed").  With RUSTC_BOOTSTRAP=1 (unstable
features on) the wrong one fails: "error[E0624]: associated function
`new` is private ... Some expected error codes were not found:
["E0308"]".  So the gate's doc stage checks only that an example fails
to compile, not why.  The guards carry their codes all the same, as
13 of the crate's 18 older examples do: they state the reason, and
they are checked wherever unstable features are on.  The codes were
found before the change against types of the shape it leaves
(mimic/lib2.rs: 12 of 12 pass under RUSTC_BOOTSTRAP=1) and again
against the crate itself (8.6).

### 8.2 The change (b338c0f8)

- src/lisp/types.rs: `SharedText::new' is `pub(crate)'; the five
  constructing impls are removed (`From<String>', which called `new';
  `From<&str>', which called `from_host_str'; `From<&String>', which
  called `From<&str>'; `FromIterator<char>' and `FromIterator<&char>',
  which collected a String and called `From<String>').  The import of
  `iter::FromIterator' goes with them (unused).  Every other inherent
  constructor of StringObjectRef was already the crate's own or
  private: `from_raw' (pub(crate), unsafe), `from_data', `from_encoded',
  `from_slice', `try_from_slice' (private), `from_characters',
  `repeated_character', `from_unibyte', `from_c_bytes',
  `multibyte_from_internal', `from_storage', `from_storage_kind',
  `from_text', `from_host_str', `from_text_ref', `concatenate'
  (pub(crate)).  The struct's one field is private.
- src/lisp/alloc.rs: `RootedVec::new' (a const fn), `with_capacity' and
  `from_vec' are `pub(crate)'; `Default', `From<Vec<T>>' and
  `FromIterator<T>' are removed; the iterator's body is the associated
  function `RootedVec::from_iterator' (pub(crate)), with the impl's
  comment.  Decision on the name: not `from_iter', which is the
  trait's method's name (clippy's should_implement_trait speaks of
  such names, and a later import of the trait would make the two read
  alike).  The fields are private.
- `Clone', `Copy', the readers and the mutators are untouched.

The sites, from the compiler's errors (`cargo check --locked --lib
--message-format=json', then `--all-targets'; scratch/r478b/logs/
check-lib-1.json and check-all-1.json), each naming the function the
removed impl called:

| Was | Is | Lib | Tests |
|---|---|---:|---:|
| `x.into()', bound `From<String>' | `SharedText::new(x)' | 137 | 103 |
| `x.into()', bound `From<&str>' | `SharedText::from_host_str(x)' | 136 | 942 |
| `SharedText::from(text)', a `&str' | `SharedText::from_host_str(text)' | 1 | 3 |
| `.collect()' into a RootedVec | `RootedVec::from_iterator(..)' | 16 | 5 |
| `RootedVec::from(vec)', `vec.into()' | `RootedVec::from_vec(vec)' | 1 | 2 |
| `std::mem::take(&mut v)' | `std::mem::replace(&mut v, RootedVec::new())' | 2 | 1 |
| `.unwrap_or_default()' of an `Option<(String, EchoSpans)>' | `.unwrap_or_else(\|\| (String::new(), EchoSpans::new()))' | 1 | 0 |
| `#[derive(Default)]' over a RootedVec field (tty.rs's WindowViews) | the impl written out with `RootedVec::new()' | 1 | 0 |

1,322 strings and 29 vectors, 1,351 sites in 73 files (the two type
files among them); 295 outside test code, in 51 files, as the landing
side's sizing found.  No site used `From<&String>', `FromIterator<char>'
or `FromIterator<&char>' of SharedText: the three had no caller.

How: scratch/r478b/tools/rewrite_into.py reads the JSON diagnostics;
for each unsatisfied `StringObjectRef: From<..>' whose span is the
`into' of a method call it finds the receiver (a postfix chain read
backwards: calls, indexing, `?', paths, macros, string literals with
escapes, raw strings) and writes the constructor the bound names
around it.  1,316 sites went through it (271 + 1,035 + 10); two it
refused were written by hand (a string literal continued over lines; a
`collect::<String>()' turbofish).  rewrite_collect.py does the same
for the 21 collects.  The rest by hand.  rustfmt then reflowed the
statements touched.

Sites that needed reading:
- numeric_time.rs, `TimeZone::Tz(Some(tz)) => Value::String((*tz)
  .into())': `tz' is an `Rc<str>', `*tz' a `str', and the method call
  borrowed it, so the bound was `From<&str>': now
  `SharedText::from_host_str(&tz)'.
- Four `(*x).into()' of a `&&str' (eval/bindings.rs 18,
  dispatch/misc.rs, dispatch/treesit.rs, tests/eval_01.rs): the bound
  was `From<&str>'; written `from_host_str(x)', since clippy
  (explicit_auto_deref) refuses the `*x' the argument position derefs
  itself.
- native_comp/loader.rs, `message.into().into()' of an `impl
  Into<String>': `SharedText::new(message.into())'.
- tty.rs 10546, the echo area's `(echo, spans)': `unwrap_or_default'
  made the pair of `String::default()' and `RootedVec::default()',
  which was `RootedVec::new()'; the closure makes the same two.
- The name: no file but types.rs named `SharedText' (every site
  converted).  It is imported at the eight module roots whose code
  (and, through `use super::*', whose submodules) now name it:
  batch.rs, lisp/eval.rs, eval/bootstrap.rs, lisp/json.rs, lisp/mod.rs,
  native_comp/loader.rs, lisp/primitives.rs, lisp/reader.rs.  Test
  modules that do not see it (29 sites in buffer.rs, alloc/symbols.rs,
  alloc/vectors/tests.rs, bytecode.rs, bytecode/vm.rs,
  native_comp/runtime.rs, types.rs, startup.rs, tty.rs) write
  `crate::lisp::types::SharedText::..' and gain no import: an import
  in tty.rs's or buffer.rs's own `use' would be unused outside tests.

The doc stage was not run at b338c0f8 itself: there RootedVec's
passing example no longer compiles (it calls `from_vec' from outside),
which the next commit puts right, as the brief orders the steps.

### 8.3 RootedVec's own examples (f80f1a33)

The four examples take the vector as a parameter:
`fn store(mut rooted: emaxx::lisp::RootedVec<i32>)' with the two
stores (passing); the `&mut [i32]' of the buffer and `iter_mut'
(E0596, no `DerefMut'); `for element in &mut rooted' (E0277, no
`IntoIterator' for `&mut RootedVec').  The passing example's function
is called by nothing, so its assertion would never run.  No library
test asserted it (`grep -rn "\[4, 5, 3\]\|cells()\[0\]\.set" src/':
the example alone).  It moved, with its values, to
`lisp::alloc::root_buffer_tests::cells_and_set_store_into_the_buffer'
(src/lisp/alloc.rs): `RootedVec::from_vec(vec![1, 2, 3])',
`cells()[0].set(4)', `set(1, 5)', `assert_eq!(rooted[..], [4, 5, 3])'.
The test takes the runtime first (`runtime::ensure_held()'), so no
other test thread's collection reads its registered buffer while it
stores.  Plain and under EMAXX_GC_VERIFY=1: ok (the module's five
tests pass both ways).

### 8.4 The comments (c83ff574)

- src/lisp/mod.rs, the two re-exports: what is public (the type, the
  methods that need a value) and that no constructor is reachable from
  outside the crate, with the constructors' names and the reason.
- src/lisp/runtime.rs, `with_runtime': after "every value captured by
  a public caller must be owned host data", why a caller outside the
  crate has no heap handle to capture.  Its inner comment ("no public
  caller holds or returns Lisp GC handles") is true again and stands.
- The guards' own two paragraphs state the fact ("makes none", "would
  be"), where 27a7d668, with the constructors public, stated the
  requirement ("must make none").
- Read and left: src/lisp/mod.rs's module doc ("GC objects cannot
  escape an editor call or be retained while another OS thread
  collects the heap"), true again; `Runtime''s own doc.

### 8.5 The plan (5db6e4d6)

docs/plans/runtime-ownership.md, stage 8, "What did not": the C5.3
paragraph's last sentence now says the first part changed no source,
and a second paragraph says what this part changed and what shows the
property (the guards, the census, the probe).  docs/milestones.md and
HANDOVER.md untouched.

### 8.6 What shows the property

**a. The census at the head** (method of 4.2; `RUSTC_BOOTSTRAP=1 cargo
rustdoc --locked --lib -j2 -- -Z unstable-options --output-format
json' at c83ff574, then `python3 scratch/r478/c53/api.py
scratch/r478b/c53/emaxx-api.json > scratch/r478b/c53/api.txt').  The
listing's own count: 76 free functions, 46 inherent methods, 170
methods of trait impls, 3 trait items: 295 functions of the crate (307
before) and the same 11 of std's blanket impls.  `diff' of the two
listings: twelve lines left and none came (two more lines only change
place in the sort):

```
< trait-method emaxx::lisp::RootedVec as Default::default () -> Self
< trait-method emaxx::lisp::RootedVec as From::from (inner: Vec<T>) -> Self
< trait-method emaxx::lisp::RootedVec as FromIterator::from_iter (iter: I) -> Self
< method       emaxx::lisp::RootedVec::from_vec (inner: Vec<T>) -> Self
< method       emaxx::lisp::RootedVec::new () -> Self
< method       emaxx::lisp::RootedVec::with_capacity (capacity: usize) -> Self
< trait-method emaxx::lisp::StringObjectRef as From::from (text: &String) -> Self
< trait-method emaxx::lisp::StringObjectRef as From::from (text: String) -> Self
< trait-method emaxx::lisp::StringObjectRef as From::from (text: &str) -> Self
< trait-method emaxx::lisp::StringObjectRef as FromIterator::from_iter (iter: T) -> Self
< trait-method emaxx::lisp::StringObjectRef as FromIterator::from_iter (iter: T) -> Self
< method       emaxx::lisp::StringObjectRef::new (text: String) -> Self
```

| Class | Before | Now | What |
|---|---:|---:|---|
| A. takes `&Runtime', or is the handle's own | 12 | 12 | as 4.3 |
| B. unsafe, its contract stated | 2 | 2 | as 4.3 |
| C1. `compat' and `perf' | 217 | 217 | as 4.3 |
| C2. host state only | 14 | 14 | as 4.3; none of the fourteen bodies is in this part's diff (the one hunk whose header names `set_build_details' is the next function, `system_name_lisp_value', the crate's own) |
| C3. derived impls of host data | 13 | 13 | as 4.3 |
| E. items of crate traits no public path names | 3 | 3 | as 4.3 |
| F. methods of the two heap types, each needing a value of the type | 0 | 34 | `StringObjectRef' 11, `RootedVec' 23 |
| **D. breaks the property** | **46** | **0** | |

What moved class and why:
- Twelve functions left the listing: the constructors.  They are no
  longer public, or no longer exist.
- The other 34 of class D moved to F.  Each takes a value of its type
  (`self', `&self', `&mut self', or the argument of `From<SharedText>
  for String' and `From<&SharedText> for String'), and no public
  function makes or returns one: after the twelve, no line of the
  listing outside the two types names `StringObjectRef', `RootedVec',
  `RootedIntoIter', `StringBorrow' or `SharedStringState' (the one
  other line naming a heap type is `PropertyKey::is', class E as
  before); `Clone::clone', `RootedVec::drain' and `into_iter' hand out
  a value only from one.  Both structs' fields are private, so no
  literal makes one.  By reading, as 4.3: the types that go with the
  two (`StringBorrow', `SharedStringState::bytes' and `props',
  `StringProperties::has_intervals', `RootedIntoIter') are reached
  only through a value of the two.  `From<SharedText> for SymbolName'
  (types.rs) takes a string too; `SymbolName' has no public path.
- Nothing else changed class: the other 261 lines are the same lines.

api.py and a README of the method are kept at
/home/user/emaxx-work/env/c53/.

**b. The probe of 4.5 no longer compiles** as an integration test
(`cp scratch/r478/c53/r478_c53_probe.rs tests/', `cargo check --locked
-j2 --test r478_c53_probe', exit 101, the file then removed and the
tree clean; scratch/r478b/c53/probe-check.log):

```
error[E0624]: associated function `new` is private
  --> tests/r478_c53_probe.rs:27:52
27 |         .map(|index| emaxx::lisp::StringObjectRef::new(format!("kept string number {index:06}")))
   |                                                    ^^^ private associated function
error[E0624]: associated function `from_vec` is private
  --> tests/r478_c53_probe.rs:68:58
68 |                 let mut rooted = emaxx::lisp::RootedVec::from_vec(vec![0usize; 4 << 20]);
   |                                                          ^^^^^^^^ private associated function
error: could not compile `emaxx` (test "r478_c53_probe") due to 2 previous errors
```

**c. Every compile-fail example fails for its own reason.**  Method:
at c83ff574, every `compile_fail' fence of src/ flipped to a plain one
in place (`sed', 30 fences in 8 files), the doc stage run (exit 101:
"9 passed; 30 failed", rustdoc printing each example's errors), the
sources restored (`git checkout -- src', tree clean); nothing
committed.  logs/doc-flipped.log, tabulated in
logs/compile-fail-reasons.txt: the fence's code, rustc's code, rustc's
first error line.

| Example (file:line of the fence) | Marked | rustc | First line |
|---|---|---|---|
| buffer/gap.rs:242 `GapText::raw_parts' | E0133 | E0133 | call to unsafe function `NonNull::<T>::as_ref` is unsafe and requires unsafe block |
| buffer/gap.rs:374 `GapText::halves' | E0505 | E0505 | cannot move out of `text` because it is borrowed |
| lisp/alloc.rs:1008 `RootedVec' | E0596 | E0596 | cannot borrow data in dereference of `RootedVec<i32>` as mutable |
| lisp/alloc.rs:1015 `RootedVec' | E0596 | E0596 | cannot borrow data in dereference of `RootedVec<i32>` as mutable |
| lisp/alloc.rs:1023 `RootedVec' | E0277 | E0277 | `&mut RootedVec<i32>` is not an iterator |
| lisp/alloc.rs:1036 guard 7 | E0624 | E0624 | associated function `new` is private |
| lisp/alloc.rs:1042 guard 8 | E0624 | E0624 | associated function `with_capacity` is private |
| lisp/alloc.rs:1048 guard 9 | E0624 | E0624 | associated function `from_vec` is private |
| lisp/alloc.rs:1054 guard 10 | E0277 | E0277 | the trait bound `RootedVec<i32>: std::default::Default` is not satisfied |
| lisp/alloc.rs:1060 guard 11 | E0277 | E0277 | the trait bound `RootedVec<i32>: From<Vec<i32>>` is not satisfied |
| lisp/alloc.rs:1066 guard 12 | E0277 | E0277 | a value of type `RootedVec<i32>` cannot be built from an iterator over elements of type `i32` |
| lisp/alloc/strings.rs:125 guard 1 | E0624 | E0624 | associated function `new` is private |
| lisp/alloc/strings.rs:131 guard 2 | E0277 | E0277 | the trait bound `StringObjectRef: From<String>` is not satisfied |
| lisp/alloc/strings.rs:137 guard 3 | E0277 | E0277 | the trait bound `StringObjectRef: From<&str>` is not satisfied |
| lisp/alloc/strings.rs:143 guard 4 | E0277 | E0277 | the trait bound `StringObjectRef: From<&String>` is not satisfied |
| lisp/alloc/strings.rs:149 guard 5 | E0277 | E0277 | a value of type `StringObjectRef` cannot be built from an iterator over elements of type `char` |
| lisp/alloc/strings.rs:155 guard 6 | E0277 | E0277 | a value of type `StringObjectRef` cannot be built from an iterator over elements of type `&char` |
| lisp/alloc/strings.rs:241 `with_state' | none | none | lifetime may not live long enough |
| lisp/alloc/strings.rs:250 `with_state' | E0521 | E0521 | borrowed data escapes outside of closure |
| lisp/alloc/strings.rs:260 `with_state' | none | none | lifetime may not live long enough |
| lisp/alloc/strings.rs:332 `data' | E0133 | E0133 | dereference of raw pointer is unsafe and requires unsafe block |
| lisp/alloc/strings.rs:391 `borrow' | E0716 | E0716 | temporary value dropped while borrowed |
| lisp/mod.rs:15 the module's | none | E0603 | module `types` is private |
| lisp/primitives/system.rs:387 `dynlib_func' | E0308 | E0308 | mismatched types |
| lisp/regex_emacs/mod.rs:425 `GapRange' | E0133 | E0133 | call to unsafe function `GapRange::parts` is unsafe and requires unsafe block |
| lisp/runtime.rs:364 `Runtime' | none | E0277 | `*const ()` cannot be sent between threads safely |
| lisp/runtime.rs:383 `Runtime' | none | E0277 | `*const ()` cannot be shared between threads safely |
| lisp/runtime.rs:407 `with_host_symbols' | E0507 | E0507 | cannot move out of `*host` which is behind a shared reference |
| lisp/runtime.rs:414 `with_host_symbols' | none | none | lifetime may not live long enough |
| lisp/runtime.rs:421 `with_host_symbols' | E0277 | E0277 | `Rc<lisp::types::symbols::Symbols>` cannot be shared between threads safely |

Every marked code is rustc's.  Privacy or a missing item is the reason
of five, and of each it is the example's own: the four inherent
constructors (guards 1, 7, 8, 9: that the constructor is the crate's
own is what they guard) and lisp/mod.rs's example (that
`emaxx::lisp::types' is private is what it shows).  None of the other
25 fails on a constructor or a path: RootedVec's three and the
strings' five take their value as a parameter.

The doc stage's counts: before this part 9 passing and 18
compile-fail; with the guards on the base 9 passing, 18 compile-fail
ok and 12 failed; at f80f1a33 and after, 9 passing and 30 compile-fail,
all ok.

### 8.7 No behaviour change, and the release's code (d)

`env/relbuild.sh /home/user/emaxx-r478 h478b' at 5db6e4d6 (clean
tree; 6 m 3 s; the image built).  `.text' of bin/h478b/emaxx against
bin/b478a/emaxx (`objcopy -O binary --only-section=.text', `cmp'):
**not identical.**  10,090,440 bytes at the base, 10,072,232 at the
head: 18,208 fewer (0.18%).  `.rodata' 2,574,672 to 2,574,544,
`.eh_frame' 765,648 to 766,008, `.data', `.data.rel.ro' and `.bss'
the same sizes.

The functions (`nm -S -C', the hash taken off; scratch/r478b/text/):
12,548 at the base and 12,547 at the head.  Three are only the
base's, two only the head's, 409 change size (17,803 bytes fewer in
all).  By instructions (`objdump -d -C' of both, each function's
instructions with addresses taken out and padding dropped;
tools/disdiff.py, text/disdiff.txt and disdiff2.txt): 2,234,796 at the
base, 2,233,551 at the head, 1,245 fewer.

1. **The constructor's out-of-line body changed its name, not its
   bytes.**  Base: `<StringObjectRef as From<&str>>::from', 548 bytes
   (`from_host_str' had that one caller and was placed in it), called
   from 385 places.  Head: `StringObjectRef::from_host_str', 548
   bytes, called from 384.  Likewise `<RootedVec<FrameValue> as
   FromIterator>::from_iter' and `RootedVec::<FrameValue>::
   from_iterator', 428 bytes each.  With that rename taken out, 11,965
   functions have the same instructions.
2. **575 functions that intern a symbol by name differ, 1,213
   instructions fewer in all** (517 with the same calls, 58 with
   calls that differ).  The cause is one site of the change:
   `SymbolName::intern_str''s closure (types.rs, `intern_initial_with
   (text, || Value::String(SharedText::from(text)))', now
   `..from_host_str(text)').  At the base LLVM kept an out-of-line
   `InternedNames::with_borrow_mut::<SymbolName, ..>' of 321 bytes to
   which the closure's environment went by address, so every in-line
   copy of `intern_str' stored the name's pointer and length on the
   stack and passed their address; at the head that function is
   placed in line and the pointer and length go in registers.  Read in
   the disassembly of `eval::make_network_process_subfeatures', whose
   source is untouched (21 interned names): `movq $ADDR,0x8(%rsp);
   movq $0xa,0x10(%rsp); .. lea 0x8(%rsp),%rdx' at the base is `mov
   $ADDR,%edx; mov $0xa,%ecx' at the head, 427 instructions to 407,
   the calls the same.  The largest: `Interpreter::
   init_once_and_syms_of' 216 fewer (4,032 bytes), `Compiler::
   emit_functions' 72 fewer, `bytecode::vm::exec_op' 35 fewer (2,552
   to 2,517).  `exec_op' holds two in-line copies of the intern (its
   source names no symbol; they come with callees placed in it), and
   with them changed its registers are assigned differently
   throughout: 198 blocks of it differ, its prologue among them.
   `eval_sub', `eval_sub_general' and `exec_op_inline''s closure are
   identical.
3. Three functions differ otherwise: `_start' (an address),
   one `dispatch::faces' primitive (the same count), and
   `native_subr_1418' (25 instructions to 64: a callee placed in
   line).

So the source reaches the same functions at every site and the
compiler's code is not the same: whether a closure's environment is
passed by address is LLVM's decision, and it changed with the callee
the closure names.  Since `.text' differs, the probes are measured
(8.8).

### 8.8 The probes (d): THE CONDITION IS NOT MET AT THIS HEAD

Both releases measured in this session, one valgrind at a time:
`env/probes.sh bin/b478a/emaxx r478b-b' and `env/probes.sh
bin/h478b/emaxx r478b-h' (the two tags and the two labels of one
length each; m2/probes/r478b-b.txt and r478b-h.txt).  Instructions a
unit:

| Probe | Base b478a | Head h478b | Difference |
|---|---:|---:|---:|
| native-funcall | 380.2 | 380.1 | -0.1 |
| native-apply | 380.1 | 380.1 | 0.0 |
| native-mapcar | 2,950.0 | 2,950.5 | +0.5 |
| native-mapcar-nat | 3,049.1 | 3,049.9 | +0.8 |
| native-maphash-nat | 1,396.1 | 1,396.2 | +0.1 |
| native-apply-nat | 424.2 | 424.1 | -0.1 |
| mapcar-bc | 33,490.0 | 33,497.1 | **+7.1** |
| interp-ignore | 2,910.6 | 2,910.6 | 0.0 |
| lex-rec | 43,493.4 | 43,518.2 | **+24.8** |
| dyn-rec | 28,594.9 | 28,611.0 | **+16.1** |
| apply-11 | 1,256.6 | 1,256.6 | 0.0 |
| callint | 1,160,348.2 | 1,160,293.6 | -54.6 |
| callint-p | 16,064.9 | 16,054.4 | -10.5 |
| string-match | 2,564.7 | 2,564.6 | -0.1 |
| killall | 33,730.0 | 33,748.5 | **+18.5** |
| replace-match | 30,093.6 | 30,083.4 | -10.2 |
| upcase-unibyte | 6,813.8 | 6,813.1 | -0.7 |

Startup (`-Q --batch --eval nil', instructions in all), four runs
each: base 111,476,819, 111,480,110, 111,480,568, 111,479,142; head
111,482,959, 111,482,981, 111,486,856, 111,484,676.  Every head run is
above every base run, by 2,400 to 10,000 (0.002% to 0.009%).

Four probes are dearer by more than 2 a unit and startup is above the
base.  The native probes, the three natively compiled callees among
them, are within 0.8.

lex-rec by function (`env/fn.py env/probes/lex-rec.el 2000 6000 ..
PAD bin/b478a/emaxx bin/h478b/emaxx', PAD "min" and 1000;
scratch/r478b/fn/lex-rec-min.txt and lex-rec-1000.txt):

| Environment | Total a unit | `Interpreter::funcall_interpreted_lambda' (recursive) | its outer call | The rest |
|---|---|---|---|---|
| PAD min | 43,433.0 to 43,461.7 (+28.7) | 4,286.1 to 4,314.1 (**+28.0**) | 306.2 to 308.2 (+2.0) | -1.3 (`live_small_vector_holding' -5.1, `marked_last' +1.8, `mem_find' +1.3, the stack scan's closure +1.1) |
| PAD 1000 | 43,420.9 to 43,449.1 (+28.1) | 4,286.0 to 4,314.0 (**+28.0**) | 306.1 to 308.1 (+2.0) | -1.9 |

**This is not layout: a function of the binary rises**, by the same
28.0 in both environments, `funcall_interpreted_lambda', two
instructions a call.  It is one of the 575 functions of 8.7's second
group: it interns a symbol by name in line, and with that code changed
LLVM compiled the function differently.  The source of the function is
untouched and every site reaches the function it reached before; the
cost comes from the compiler's code for one changed closure
(`SymbolName::intern_str', types.rs).

Not done: fn.py for mapcar-bc, dyn-rec, killall and startup (the same
cause is likely, `exec_op' and the evaluator's callers being in the
575, but it is not shown); callint-p, replace-match and callint are
cheaper and were not taken apart either.  No fix was tried.  What a
fix has to do: keep, for the functions that intern a name in line,
the code the base has, with the constructing impls gone.  The one
site that differs for them is `intern_str''s closure; forms of it to
build and measure (a named crate-private function for the closure's
body, marked `#[inline(never)]' or not; `intern_initial_with' taking
the text instead of a closure) were not built.  By the common brief a
dearer probe is fixed or shown to be layout, and a trade is the
landing side's to decide: lex-rec +28 (0.065%), dyn-rec +16, killall
+18, mapcar-bc +7 and startup +5,000 against callint -55, callint-p
-10, replace-match -10 and 18 KB less code is named here with its
figures, and nothing is recorded as decided.

### 8.9 Checks (e), at 5db6e4d6 (its source is c83ff574's)

- `cargo fmt --check': clean before each commit and at the head.
- `cargo clippy --locked --all-targets --all-features -j2 -- -D
  warnings': exit 0 at the head (logs/clippy-final.log); at b338c0f8 it
  first refused four `*x' arguments (explicit_auto_deref), written
  `x' before that commit.
- The doc stage at the head: 9 passed; 30 compile-fail passed
  (logs/doc-final.log).
- **`tests/abi.rs' does not exist in this tree** (`cargo test --test
  abi': "no test target named `abi'"; tests/ holds cli, cli_parity,
  ert_runner, native_comp_identity, native_thread_continuations,
  package_lifecycle, runtime_forgotten_handle, runtime_ownership).
  Run in its place, the two targets that use the public handle from
  outside the crate, gate profile: runtime_ownership 7 passed,
  runtime_forgotten_handle 1 passed.
- The library tests, gate profile, 3,923 (one new), every module's
  (tests were touched in batch, buffer, lisp::alloc, bytecode, eval,
  json, native_comp, primitives, reader, types, startup and tty, so
  the whole binary), group by group as tools/grouped_gate.py schedules
  them, its environment, one test thread, one process at a time
  (tools/libtests.sh; runs/plain and runs/gcverify):

  | Group | Plain | EMAXX_GC_VERIFY=1 |
  |---|---|---|
  | eval_01 | 415 passed | 415 passed |
  | eval_02 | 304 passed, 1 failed | 304 passed, 1 failed |
  | eval_03 | 329 passed | 329 passed |
  | eval_04 | 257 passed | 257 passed |
  | eval_05 | 370 passed | 370 passed |
  | primitives | 1,066 passed (1,720 s) | 1,066 passed (3,839 s) |
  | compat_runtime | 106 passed, 2 failed | 106 passed, 2 failed |
  | tty | 82 passed, 2 ignored | 82 passed, 2 ignored |
  | batch | 69 passed | 69 passed |
  | lightweight | 920 passed | 920 passed |

  The three failures are the same both ways and are the session's
  user, root, which writes where the tests expect a refusal:
  `eval_02::byte_compile_file_reports_an_unwritable_target_like_gnu'
  (a directory made 0555: "unexpected-success"),
  `compat_01::file_writable_p_is_nil_for_missing_files_in_unwritable_
  directories' and `compat_02::save_buffer_skips_unmodified_and_
  unchanged_files'.  The same test binary run as the non-root user
  `gate' (`runuser -u gate', a copy of the loadup image in
  scratch/r478b/gate-fixture) passes all three, plain ("3 passed", 0.55
  s).  The same run under EMAXX_GC_VERIFY=1 did not answer: the test
  process sat at 0% CPU for ten minutes and I stopped it (my own, by
  pid); why it waited was not found (not shown to be the change: the
  plain run as that user and both runs as root finish).  The landing
  side's gate runs as that user.
- The new test, `lisp::alloc::root_buffer_tests::
  cells_and_set_store_into_the_buffer': ok plain and under
  EMAXX_GC_VERIFY=1.
- tools/round_audit.py, .github/, docs/milestones.md, HANDOVER.md:
  untouched (`git diff --stat 6e8c600e..HEAD': src/ and
  docs/plans/runtime-ownership.md).

### 8.10 Status at hand-back

Commits on wip/r478 (pushed), on 6e8c600e:
- 27a7d668 Test: no constructor of a Lisp string or a rooted vector
  from outside
- b338c0f8 No Lisp string and no rooted vector is made from outside
  the crate
- f80f1a33 RootedVec's examples take the vector, and their assertion
  is a test
- c83ff574 Comments: what of the two heap types is public, and what
  is not
- 5db6e4d6 Plan: stage 8's C5.3, the property restored and what shows
  it

Done, in order: the guards and their failing run (8.1); the change
(8.2); RootedVec's examples and the moved assertion (8.3); the
comments (8.4); the plan (8.5); the census, the probe, every
example's reason (8.6); the release's code compared (8.7); the probes
and lex-rec by function (8.8); the checks (8.9).

Left, in order:
1. **The common brief's condition does not hold at this head** (8.8):
   lex-rec +28 a unit in `funcall_interpreted_lambda' (shown, two
   environments), and dyn-rec +16, killall +18, mapcar-bc +7 and
   startup about +5,000 not yet taken apart by function.  Either a
   form of `SymbolName::intern_str''s closure that keeps the base's
   code is found (none was built), or the landing side decides the
   trade.  The property itself (8.6) holds either way.
2. fn.py for the other three probes and startup, if the trade is to
   be judged on them.
3. docs/milestones.md, HANDOVER.md, the item's mark: the landing
   side's.

Found, not this round's (one line each):
- The brief's `tests/abi.rs' does not exist in the tree.
- Three library tests fail when the session is root (they expect an
  unwritable directory or file to refuse); they pass as `gate'.
- 1.100.0's rustdoc checks no `compile_fail' error code on the stable
  channel, so the 13 codes the crate's older examples carry were
  never checked by the gate's doc stage (all are right, 8.6 c).
- `root_buffer_tests''s older tests make a registered RootedVec
  without taking the runtime first (a test thread beside another
  test's collection: finding F2 from inside the crate, tests only).

## 9. The cost of the second part, taken apart (the landing side)

Section 8.7 gives the cause as LLVM passing a closure's environment in
registers.  That is the effect; the cause is one step earlier, in rustc.

### 9.1 The cause

`SymbolName::intern_str' is `#[inline]', and its miss arm is
`intern_initial_with(text, || Value::String(..(text)))'.  At the base
the closure's body called `SharedText::from(text)': the parameter of
`From::from' is generic, so the call is no coercion site, `text' is
used by value, and the closure captures the variable by reference (its
environment is a `&&str', one pointer to the caller's copy of the
text).  At the head the body calls `SharedText::from_host_str(text)':
the parameter is a `&str', the argument is reborrowed (`&*text'), and
rustc's capture of a place behind a shared reference stores the
reference itself: the environment is the `&str', pointer and length.
Read in the two releases' `intern_initial_with::<intern_str::{closure
#0}>' (bin/b478a, bin/h478b): the base's takes the text in rdi, rsi and
the environment's address in rdx; the head's takes the text in rdi, rsi
and again in rdx, rcx.

So each of the 1,285 in-line sites stores nothing on its stack and
moves two registers, where it stored the text and passed the slot's
address; the instance itself stores one word more (370 bytes for 356).
The 575 functions of 8.7 are those sites' functions, and LLVM assigned
their registers and aligned their blocks anew.  No function's source
but `intern_str''s closure differs.

### 9.2 Each dearer probe, by function and by kind of instruction

env/insn.py (new, kept with the notes): callgrind with
`--dump-instr=yes', each executed address counted, the addresses that
hold padding (the nop forms the assembler writes before an aligned
target) told from the rest by the release's own disassembly, a unit
taken as unit.py takes it.  Base bin/b478a against head bin/h478b
(m2/probes/r478-insn-head-*.txt):

| Probe | All | Padding | The rest | Where |
|---|---:|---:|---:|---|
| lex-rec | +23.5 | +29.0 | -5.6 | `funcall_interpreted_lambda': padding +30.0, the rest +0.0 (two nops a call, fifteen calls a unit) |
| dyn-rec | +16.4 | +15.0 | +1.4 | `funcall_interpreted_lambda': padding +15.0, the rest +0.0 |
| killall | +18.9 | 0.0 | +18.9 | `Interpreter::resolve_variable_symbol': the rest +18.0 |
| mapcar-bc | +4.5 | 0.0 | +4.5 | `HashMap<String, i64, RandomState>::insert' +4.4 |
| startup | +5,061 | -3,414 | +8,475 | `standard_hash_entry' +5,527, the intern's instance +2,260 (its one more store, 2,260 misses), `hash_table_lookup' +1,961 |

- **lex-rec and dyn-rec are layout.**  No instruction of
  `funcall_interpreted_lambda' but padding is executed more often: its
  miss arm is shorter, the blocks after it moved, and two aligned
  targets on the call's path now have a nop before them.  8.8's
  "not layout: a function of the binary rises" read fn.py, which counts
  padding with the function's instructions.
- **mapcar-bc is the run's own spread.**  The map is seeded at random.
  Five runs of each release (m2/probes/r478b-b.txt, r478b-h.txt, 9.2's
  run, m2/probes/r478-mapcar-bc-repeats.txt): base 33,490.0, 33,493.5,
  33,497.3, 33,498.4, 33,492.0; head 33,497.1, 33,498.0, 33,492.3,
  33,494.1, 33,503.2.  The ranges overlap, the means differ by 2.7.
- **killall is the compiler's code for an untouched function.**
  `resolve_variable_symbol' (eval/variables.rs) returns its argument
  when the symbol is no alias; its intern is on the error path of a
  cycle.  At the head LLVM keeps the result's tag in r12 and moves it
  to rax at the return, one instruction a call, eighteen calls a unit.
  Not padding and not this round's source: register assignment.
- **startup**: +0.0045%, four runs of each release apart by 2,400 to
  10,000 (8.8).

### 9.3 Forms built, and the decision

1. **The miss arm out of line** (`intern_str_miss', `#[inline(never)]',
   as `find_interned_in_buckets' is; m2/probes/
   r478-intern-str-miss.patch; release bin/h478c, all probes in
   m2/probes/r478c-c.txt, four by kind in r478-insn-miss-*.txt).
   Against the base: lex-rec -10.0, dyn-rec -15.4, callint -306.7,
   callint-p -14.3, replace-match -9.9, startup -3,500 to -5,900, `.text'
   25,280 bytes smaller; killall **+36.6** (`resolve_variable_symbol'
   again +18.0, and +18.0 of padding), string-match +4.0, mapcar-bc
   +11.1.  It adds a function and is dearer than the head on two
   probes: not better in every respect, so not taken.
2. **The base's capture again.**  A closure captures `text' by
   reference only where the body uses it by value outside a coercion
   site: a generic parameter, which is what was removed, or a
   statement that exists for the capture alone.  That is an invention
   with no purpose in the source; not built.

**The trade, decided by the landing side.**  The head stands as the
second part left it.  Against the base it is dearer on killall by 18.9
a unit (0.056%, one move in `resolve_variable_symbol') and at startup
by about 5,000 instructions (0.0045%); lex-rec +23.5 and dyn-rec +16.4
are executed padding and mapcar-bc is noise; it is cheaper on callint
(-54.6), callint-p (-10.5) and replace-match (-10.2), and its `.text'
is 18,208 bytes smaller.  What buys it: C5.3's property needs the
generic constructors gone, and the one site whose code changes with
them is written the direct way.

## 10. The review and the fix pass (the landing side)

The review: m2/r478-review.md (one reviewer, 91d0901c..5db6e4d6, read
only).  Eleven questions; nine pass, two fail on the records.  Its
findings and what answers each:

| Finding | What | Answer |
|---|---|---|
| F1 | ten sentences of the records placed the step in CI, in compat-runner.yml | c1a780c8: they say the controls are run by hand and are in no workflow, and why |
| F2 | "round 478's head, 511 and 919" was 75e51ec3; no four-thread run at the head | the controls run at the last source (below); c1a780c8 names both |
| F3 (low) | `RootedVec::from_iterator', written by the round, had no example | a4ac1562: the thirteenth example; the string's paragraph says what its examples cover |
| F4 (low) | the plan said each of the twelve examples names its trait impl in full | c1a780c8: eight do, four are inherent functions |

Its corrections to section 8.7, taken: the `dispatch::faces'
primitive differs only by the vector constructor's new name, so it
counts with the functions that are the same (11,966); `native_subr_1418'
holds a lifted primitive in line that interns a name at the head
alone, so it stands beside the 575 (576 differ); `_start' differs by
an address.

### 10.1 The step is taken out (5a2fa990)

No answer on the step's place had come when the round was ready, a step
that always fails does not land, and every place that works is more
than the one step approved.  `.github/workflows/compat-runner.yml' is
91d0901c's again (`git diff 91d0901c..HEAD -- .github/' is empty).
`tools/grouped_gate.py --list-group' and its four unit tests stay.

### 10.2 The controls at the last source

scratch/r478c/controls.sh: the step's commands, in the worktree at
a4ac1562 (clean; the two commits after it touch no source), the gate
profile, four test threads, the shared loadup image
(m2/probes/r478-controls-final.txt):

```
d43 exit 0: test result: ok. 512 passed; 0 failed; 0 ignored;
  3411 filtered out; finished in 124.48s
  lisp::types:: 54, lisp::alloc:: 43, lisp::eval::tests::eval_01:: 415
list exit 0 names 920
lightweight exit 0: test result: ok. 920 passed; 0 failed; 0 ignored;
  3003 filtered out; finished in 54.33s; running 920 tests
doc exit 0: 9 passed; 31 passed (compile fail)
fmt exit 0, clippy exit 0
```

### 10.3 The thirteenth example (a4ac1562)

That it fails for privacy alone, from a probe outside the crate
(tests/r478_from_iterator_probe.rs, `cargo check --test', never
committed and removed):

```
error[E0624]: associated function `from_iterator` is private
 --> tests/r478_from_iterator_probe.rs:3:44
3 |     let _ = emaxx::lisp::RootedVec::<i32>::from_iterator([1]);
  |                                            ^^^^^^^^^^^^^ private associated function
error: could not compile `emaxx` (test "r478_from_iterator_probe") due to 1 previous error
```

### 10.4 Round 477's CI, and the profiler test (1d0b8bba)

Round 477's Rust run (52820061685) failed its first attempt: of
cli_parity's 323 tests one failed, the CPU profile across the
backtrace's growth, with Emaxx's `("(t t t)\n", "", Some(0))' against
GNU's `("", "", None)': GNU 30.2 had died of a signal.

- GNU alone, the test's program, 600 runs under `ulimit -v 3000000'
  and `timeout 60' (m2/probes/r478-gnu-profiler-race-runs.txt): 588
  print (t t t) and exit 0; 3 exit 139 after 0.10 to 0.13 s; 9 print
  "Memory exhausted" and exit 1 with 2.89 GB resident.
- Under gdb, two of 43 runs stop at the fault
  (m2/probes/r478-gnu-profiler-race-gdb.txt): SIGSEGV in backtrace_top
  (eval.c:178), called by add_sample (profiler.c:328) from
  handle_profiler_signal, the signal taken inside __mremap under
  realloc, xrealloc, xpalloc and grow_specpdl_allocation (eval.c:2476),
  under record_in_backtrace in exec_byte_code.  xpalloc moves the
  vector before grow_specpdl_allocation sets specpdl and specpdl_ptr
  (2477 to 2479), so the handler reads through the old specpdl_ptr.
- With the backtrace grown to the deepest recursion before the
  profiler starts (`(zz-grow 16000 0)'), 600 runs of 600 print (t t t)
  and exit 0 (m2/probes/r478-gnu-profiler-pregrown-runs.txt).

So the comparison with GNU grows the backtrace first, and the profile
taken while it grows is a second test, of Emaxx alone, whose expected
value is what GNU printed in each run it survived.  Both programs come
from one text.  Both tests pass on the gate profile (45 s;
scratch/r478c/profiler-tests.log).  The run was re-run once.

### 10.5 Checks at c1a780c8

- Eleven commits on 91d0901c, each Ray|Ray; no attribution line; no
  lint attribute added; `git grep' of the two vendor names: the same 6
  files.
- tools/round_audit.py --base 91d0901c: HARD findings 0; R8 43 (the
  assertions whose line the rewrite touched, their values the base's,
  and the passing example's assertion now a library test); R2 16 (the
  thirteen examples' `let _ =', and three rewritten lines); R6 1
  (tools/grouped_gate.py, the listing mode); 4,361 changed lines,
  tests +3/-1, assertions +44/-43.
- Added lines that name the system's temporary directory: 22, none a
  path of this work: 18 are
  test literals the rewrite touched, 4 the mock path the tool's unit
  tests already use.

### 10.6 The re-check (m2/r478-review.md, its last section)

F1 to F4 closed.  Five more, four of them low, answered in c0bfc396
and at landing:

| Finding | What | Answer |
|---|---|---|
| R1 | the plan cites C5.3's mark and HANDOVER's entry of round 478, which c1a780c8 does not hold | both are written by the landing commits, pushed together |
| R2 | two constructors were renamed, and 576 functions differ | the plan and 10's paragraph above |
| R3 | three more workflows check GNU out and build it | docs/testing.md names the four |
| R4 | the hand-run commands set none of the gate's environment | the three exports stand before them; the times are named by their commit |
| R5 | the comment gave GNU's nine "Memory exhausted" to the race gdb shows for the three faults | the comment says which gdb caught |

c0bfc396 touches a comment of tests/cli_parity.rs, so the gate begun
on c1a780c8 (r478a, twelve minutes in) was stopped and begun again on
c0bfc396 (r478b).

## 11. The gate and the landing (the landing side)

Gate r478b, gate profile, one test thread a process, as the user
`gate`, on c0bfc396 (clone head, dirty 0): exit 0.

| Stage | Passed | Failed | Ignored |
|---|---|---|---|
| the ten library groups | 3,921 | 0 | 2 |
| cli | 30 | 0 | 0 |
| cli_parity | 324 | 0 | 0 |
| ert_runner | 3 | 0 | 0 |
| native_comp_identity | 1 | 0 | 0 |
| native_thread_continuations | 18 | 0 | 0 |
| package_lifecycle | 5 | 0 | 0 |
| runtime_forgotten_handle | 1 | 0 | 0 |
| runtime_ownership | 7 | 0 | 0 |
| the binaries' tests (59, 2, 0, 2) | 63 | 0 | 0 |
| doctests, passing | 9 | 0 | 0 |
| doctests, must fail to compile | 31 | 0 | 0 |

The library's one test more than round 477's 3,920 is
`cells_and_set_store_into_the_buffer`; cli_parity's one more than 323
is the profile taken while the backtrace grows.

At the round's head with the two records commits (8083bbd3, the CI
note of round 477; 2f0d2720, the entry and C5.3's mark): rustfmt and
clippy `-D warnings` exit 0; the round audit against 91d0901c reports
HARD findings 0 (R8 43, R2 16, R6 1; 4,362 changed lines); fourteen
commits, each Ray|Ray; the `.github` diff against 91d0901c is empty.

The clean release of 8083bbd3 (bin/b479a, round 479's base) has the
same `.text` as h478b, byte for byte (10,072,232 bytes), so section 8
and 9's measurements are the landed code's.

Round 477's Rust CI (run 52820061685) passed on its one re-run:
3,920 library tests, 388 in the eight integration targets, 63 in the
binaries, 9 + 18 doctests.

Landed: wip/r478 and runtime-performance at 2f0d2720; main 343b40f0
(a merge whose tree is runtime-performance's).  CI dispatched on
2f0d2720: runs 52897745144 and 52897762629.
