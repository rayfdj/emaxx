# Review of round 478 (91d0901c..5db6e4d6, wip/r478)

Read with `git show'/`git diff' only; nothing built, no cargo run, the
worktree not touched (at the end `git status' there shows ` M
tests/cli_parity.rs', an uncommitted change that appeared during the
review and is not mine nor under review).  Scripts and their outputs:
/home/user/emaxx-work/scratch/r478rev/.

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 FAIL (F1, F2), 6 PASS,
7 PASS, 8 PASS (F3, low), 9 PASS (two corrections to the log), 10 FAIL
(F2, F3, F4; the code comments pass), 11 PASS.

## Findings

**F1 (question 5). The records place the step in CI, in
compat-runner.yml, while its place is undecided.**  Every sentence to
correct, at 5db6e4d6:
- docs/testing.md:37-38: `A run at four test threads passes whole
  (D43); "The parallel controls" below are the two such runs CI makes.'
- docs/testing.md:109: `The gate and every other CI step run library
  tests at one test thread.'  ("every other": the controls as a CI step.)
- docs/testing.md:112-114: `They are one step of
  `.github/workflows/compat-runner.yml`, "Run the parallel controls of
  D43 at four test threads".'
- docs/testing.md:143-149: `The step fails the job when a test fails
  ... Its logs are uploaded with the workflow's others from
  `target/compat-runner-checks/`: ...'
- docs/testing.md:162-166: `The step therefore tests for the tree first
  and fails without it.  The job of `compat-runner.yml` checks out Emaxx
  alone, so the step passes there only once that job is given the tree,
  as the frozen run's job is ...'
- HANDOVER.md:37262-37263: `Round 478 wrote the control in CI that the
  owner approved on 28 December 2026, one step of compat-runner.yml: ...'
- HANDOVER.md:37273-37276: `D43 is not marked done: both controls need
  GNU's built tree, which that workflow's job does not check out, so the
  step fails there and no CI log of the controls exists; ...'  (true
  today; names the place.)
- docs/plans/runtime-ownership.md:689-690: `Round 478: the two
  controls, one step of `compat-runner.yml` after the cache's save.'
- docs/plans/runtime-ownership.md:710-717: `The step cannot pass in
  `compat-runner.yml`'s job as that job stands. ... The step tests for
  the tree and fails the job without it.  The job needs the frozen
  run's checkout, cache and build of GNU, or the controls a job that
  has them: more than the one step approved.'
- .github/workflows/compat-runner.yml:63-101, the step itself and its
  comment (`where the gate and the test step above run one').
No sentence says A4.7, C5.1, C5.3 or D43 is closed (plan:718 `No item
is marked', plan:767 `The item is the landing side's to mark',
HANDOVER:37273 `D43 is not marked done'; plan:734 says the property is
restored, not the item).  docs/milestones.md: unchanged.
Smallest correction: once the owner places the step, name that job in
the ten places; until then say "two controls, written as one workflow
step whose job is not decided; no CI run of them exists", and in
testing.md:37-38 drop "CI makes".

**F2 (questions 5 and 10). The controls' counts and "round 478's head"
are the first part's tree, not the head.**
docs/plans/runtime-ownership.md:700-701: `Run as the step runs them at
round 478's head, both controls passed three times of three (511 and
919 tests).'  The three runs are of 75e51ec3
(scratch/r478/runs/head-{1,2,3}/summary.txt: `head=75e51ec3...
dirty=0').  Since then b338c0f8 rewrote 73 source files and f80f1a33
added `lisp::alloc::root_buffer_tests::
cells_and_set_store_into_the_buffer', which both controls select: at
5db6e4d6 D43's control is 512 tests (43 of `lisp::alloc::'), the
lightweight group 920 (scratch/r478b/runs/plain/lightweight.log:
`running 920 tests', one thread).  No four-thread run of either control
exists at 5db6e4d6.  The same stale figures: docs/testing.md:116-118
(`511 tests at round 478: 54 of `lisp::types::`, 42 of `lisp::alloc::`'),
docs/testing.md:125 (`919 tests at round 478'), HANDOVER.md:37264-37268
(`(511 tests)', `(919 tests, ...)', `Run as the step runs them, both
passed three times of three').
Smallest correction: write "at 75e51ec3" in the three records, or put
the landing side's final-head runs there (512, 43, 920).

**F3 (questions 8b and 10, low). `RootedVec::from_iterator', the
constructor this round adds (b338c0f8, src/lisp/alloc.rs:1103,
`pub(crate)'), has no guard.**  alloc.rs:1031-1069 says `One example a
constructor, none of which compiles' and lists six; `pub' on
`from_iterator' would pass the doc stage (only the next hand census
would see it), though src/lisp/mod.rs:531-538 names it among the
crate's own.  Smallest correction: a thirteenth example,
` ```compile_fail,E0624 / let _ =
emaxx::lisp::RootedVec::<i32>::from_iterator([1]); ', which fails for
privacy alone and compiles if the function is opened.  (The string's
eleven other `pub(crate)' makers, `from_host_str' first, were never
public and have none either: strings.rs:120-123's `One example a
constructor' reads wider than the six it has; say "each constructor
that was public" or add `from_host_str'.)

**F4 (question 10, low). docs/plans/runtime-ownership.md:748-750:**
`Twelve `compile_fail` examples ..., one a constructor, each naming its
trait impl in full so that it depends on that impl alone.'  Four of
the twelve name no trait impl (the two `new', `with_capacity',
`from_vec': inherent functions, E0624).  Smallest correction: "the
eight for trait impls each naming the impl in full".

## A. Stage 8's first part

**1. The workflow diff: PASS.**  `git diff 91d0901c..5db6e4d6 --
.github/': one file, 39 added lines, no line removed.  Parsed with
python3's yaml (both revisions valid): `name', `on', `permissions',
the job's `runs-on', `timeout-minutes' (45), `defaults' equal; 6 steps
became 7, the six old ones equal and in order, the new one sixth
(after the cache's save, before the upload).  Its keys: `name', `env'
(LANG, LC_ALL), `run'; no `if', no `continue-on-error'.  The script:
`set -euo pipefail'; both `cargo test ... 2>&1 | tee' (pipefail keeps
cargo's status); no `|| true', no retry; the greps are plain commands
under `-e'.  Logs: `target/compat-runner-checks/parallel-d43.log',
`parallel-lightweight.log', `parallel-lightweight-names.txt', the
directory the upload step (`if: always()', `emaxx/target/
compat-runner-checks') takes.  No other workflow file in the diff.

**2. The controls: PASS.**
a. Line 89 is the plan's stage 3 command (plan:513) with `--locked
-j2': one `cargo test --lib' process, three filters, `--test-threads=4'.
b. Line 97 takes the names from `grouped_gate.py --list-group
lightweight' (`group_names': `discover_test_binary', `--list
--format=terse', `classify_inventory(.., "lib")', `groups[name]'; no
list in the workflow), line 100 runs them in one `cargo test --lib ...
-- --test-threads=4 --exact "${lightweight[@]}"'.
c. There is no job-level RUST_TEST_THREADS: the `1' is the test step's
own `env' (line 40) and does not reach this step; under `cargo test'
`.cargo/config.toml' gives 2 (`force = false'), and libtest's
`--test-threads' wins over the variable either way
(scratch/r478/libtest-demo/demo.txt: RUST_TEST_THREADS=1 or 2 with
`--test-threads=4' has 4 in a body at once; 4 with `--test-threads=1'
has 1).
d. Not vacuously: each of D43's three filters must have a `^test
FILTER' line (lines 90-92); the name list must be non-empty (line 99,
and `classify_inventory' refuses an empty group, exit 1); libtest's
`running N tests' must equal the names' count (line 101), which with
`--exact' means every name was selected.  An ignored test would count
as selected in both; none is ignored in the logs.
Note: docs/testing.md:151-153 `the gate's environment but for the
thread count' also differs by RUST_BACKTRACE, which `gate_environment'
defaults to 1 and the step leaves unset.

**3. tools/grouped_gate.py: PASS.**  The diff adds `import tempfile',
`group_names', one argparse option and an early return in `main' when
`args.list_group is not None'; with the option absent main's path,
`classify_inventory', the groups, `test_threads', `gate_environment'
and the result checks are byte for byte the old ones.
`PYTHONDONTWRITEBYTECODE=1 python3 tools/test_grouped_gate.py': `Ran
18 tests ... OK'.  tools/round_audit.py, tools/serial_grouped_gate.py:
not in the diff.

**4. The local runs: PASS.**  scratch/r478/runs/: head-1..3 (step.sh
equal to the workflow's `run' text, 1,918 bytes; head=75e51ec3,
dirty=0, exit 0): `running 511 tests ... 511 passed; 0 failed; 0
ignored' in 90.23, 85.57, 84.09 s and `running 919 tests ... 919
passed' in 58.92, 53.33, 54.27 s, 919 names each.  base-1..3
(6d49b233, 470 tests, four threads): passed 3 of 3; base388-serial
(617fc9fb, one thread): 466 passed; base388-1: `452 passed; 14 failed'
(9 `lisp::types::tests', 3 eval_01, 1 ownership_tests, 1
verifier_tests); base388-2: SIGABRT after 434 result lines; base388-3:
SIGSEGV after 453.  d43-bare-1: 511 passed in 916.53 s; d43-nognu: 373
failed; lw-nognu: 138 failed.  As the log says.

**5. The records: FAIL (F1, F2).**  Otherwise supported: the two notes
of the honesty audit (rows 157 and 84, lines 55, 89, 5463) by
scratch/r478/probe157.el, which I ran once on each binary: Emaxx
(bin/b478a) `main: ("R" 1 t)', `with a live Lisp thread: (1 2)',
`after (call-process ...): 1'; GNU `("R" 1 t)', `(2 2)', `1'; the
names the row cites exist (`with_batch_stack' src/batch.rs:125,
`Runtime::lock' src/main.rs:168, `tty::run' src/tty.rs:562).
docs/testing.md's times, its 373 and 138, the plan's and HANDOVER's
base runs: as the logs.  docs/milestones.md: not in the diff.

## B. C5.3 restored

**6. The property: PASS.**
a. No use from outside found.  At 5db6e4d6 the impls on the two types
are, by `git grep' of every `impl' naming them:
StringObjectRef: inherent (alloc/strings.rs:177 `with_state',
`with_bytes', `data', `borrow' public, each `&self'; types.rs:105 `new'
`pub(crate)', `into_string(self)'; types/string_data.rs:144 and
concat.rs:93, every maker `pub(crate)' or private; `from_raw'
`pub(crate) unsafe'), `Debug', `PartialEq', `Eq', `Hash', derived
`Clone'/`Copy', `From<SharedText> for String', `From<&SharedText> for
String', `From<SharedText> for SymbolName' (no public path); the field
is private.  RootedVec: inherent (the four makers `pub(crate)', every
public method `&mut self' or `self'), `Clone', `Debug', `PartialEq' x2,
`Drop', `Deref', `IntoIterator' x2; no `Default', `From', `FromIterator',
`Extend'; fields private; `RootedIntoIter' has no public maker.  Every
one needs a value.  My own scan of the rustdoc JSON
(scratch/r478rev/scan_api*.py over scratch/r478b/c53/emaxx-api.json,
src of c83ff574 = 5db6e4d6's): no function, constant or field outside
the two types' impls names `StringObjectRef' or `RootedVec' except the
two `From<..> for String' (arguments); `Value' is named by
`PropertyKey::is' alone (no public path) and by fields of `Kind' and
`LispErrorKind' (no public path); no public struct holds either type,
so no derived `Default'/`Clone' makes one; the 14 constants are `&str',
arrays of them and two `acl::Export'; no `doc(hidden)' in src/; no
cargo feature.  `ScanText' is `Default' and host memory (`Rc<Vec<u8>>',
`raw_parts' asserts its range, gap.rs:286-289); `GapRange' has no public
maker; `HostSymbols' has no public method and is lent by reference;
`acl' is two constants, two aliases, `Export' (private fields) and the
unsafe `dynlib_func'; compat.rs and perf.rs name nothing of
`crate::lisp' before their test modules but `runtime::ensure_held'
under `cfg(test)' (compat.rs:449, 465).
b. The method is sound for what it lists (functions reachable through
public modules and re-exports, plus every public type the index holds
with no public path, plus an UNPLACED net).  What it does not list, to
be read by hand each time: associated constants, public fields and
variants (the field script of 4.2 is not kept in env/c53), macros'
bodies, and `#[doc(hidden)]' items, which rustdoc's JSON omits and the
README does not mention (none today).  Sample of 47 lines classed
against the source, all as the log: A 12 (signatures, `&Runtime' or
the handle's own), B 2 (`GapRange::parts', `acl::dynlib_func': unsafe,
"# Safety"), C2 all 14 (bodies read: atomics, a OnceLock, a mutex,
libc calls, stdio; `tune_allocator' empty on Linux), C3 3 (derived
impls of `DaemonState', `BatchRunOptions', `BatchAction': host
fields), E 3 (traits of private modules, not re-exported), F 8
(`cells', `set', `drain', `into_inner', `Deref', `borrow',
`with_state', `From<&SharedText> for String': each takes a value), C1
5 (compat/perf: no Lisp named outside tests).

**7. The sites: PASS.**  scratch/r478rev/sites2.py lexes both
revisions of the 75 files of src/ (tests/: no change), pairs each `git
diff -U8' hunk's old and new tokens, and undoes `SharedText::new(X)' /
`from_host_str(X)' to `X.into()', `(X).into()' or `SharedText::from(X)',
`RootedVec::from_iterator(X)' to `X.collect()', `from_vec(X)' to
`RootedVec::from(X)'; trailing commas and `=> { X }' normalised.  695
of 740 hunks are explained; the 45 others, all read, are: the type
files' own changes (types.rs, alloc.rs, alloc/strings.rs), eight `use' lines gaining `SharedText', 14
`let v: RootedVec<_> = .. .collect()' rewritten with the type moved to
the call, three `mem::take' to `mem::replace(.., RootedVec::new())',
two `vec![..].into()' to `EchoSpans::from_vec', `unwrap_or_default'
(tty.rs:10554, the pair `(String::new(), EchoSpans::new())', what the
tuple's `Default' made), `#[derive(Default)]' of `WindowViews' written
out, four `(*x).into()' of a `&&str' as `from_host_str(x)',
numeric_time.rs:1905 `(*tz).into()' as `from_host_str(&tz)' (a `str'
place either way: `From<&str>'), closures and arms reflowed, comments.
Counts in the added and removed lines agree with the log:
`SharedText::new(' +240, `from_host_str(' +1,081 net, `.into()' -1,322,
`.collect()' -21, `from_iterator(' +22 (21 sites and the definition).
The type question (scratch/r478rev/convcheck.py): 111 new
`SharedText::new(X)' hold a conversion in X (`to_string', `to_owned',
`String::from', `format!'); each X is the old file's receiver of
`.into()', token for token.  One `from_host_str(&' in the range (tz).
loader.rs: `message.into().into()' to `SharedText::new(message.into())',
the inner `into' the parameter's `Into<String>' in both.
`from_iterator''s body is the removed impl's three lines, with its
comment.

**8. Tests and assertions: PASS (F3 low).**
a. By the script of 7 no hunk changes a token outside the rewrite
forms but those listed.  Per file, old against new: the sequence of
`#[test]' functions is equal in 74 files and gains one in alloc.rs
(3,567 to 3,568); the counts of `assert', `#[ignore', `#[should_panic',
`#[cfg(', `unsafe', `static', `trait', `struct', `enum' are equal in
every file.
b. Each of the twelve names one constructor (four inherent functions
by path, eight impls as `<T as Trait>::f'); with every constructor
public (27a7d668) all twelve compile: scratch/r478b/logs/
doc-step1.log, `Test compiled successfully, but it's marked
`compile_fail`' twelve times, `18 passed; 12 failed'.  The 8.6c table
against doc-flipped.log: all 30 rows checked, each example one error
with the code and first line tabulated (`9 passed; 30 failed').
c. The three older compile-fail examples fail as before: E0596 `cannot
borrow data in dereference of `RootedVec<i32>` as mutable' twice,
E0277 ``&mut RootedVec<i32>` is not an iterator' (doc-flipped.log
83-110); none on a constructor.  `[4, 5, 3]' from `vec![1, 2, 3]',
`cells()[0].set(4)', `set(1, 5)' is in alloc.rs's
`cells_and_set_store_into_the_buffer', whose first statement is
`crate::lisp::runtime::ensure_held()'.
d. No `#[allow', `#[expect', `cfg_attr' in the added lines; the only
attribute lines in the diff are `+#[test]' and `-#[derive(Default)]';
no new trait, type, static, thread-local, cfg or feature (Cargo.toml
not in the diff); no code keyed on a test's name.

**9. The release's code: PASS for the method, two corrections to the
log.**  disdiff.py compares, per function, mnemonics and operands with
this taken out: hashes, `<sym+off>' notes, `# ...' comments, every
number of five or more hex digits (so addresses and any immediate from
0x10000 up), local jump targets, segment-prefix padding, nops and
int3; instances of one name are paired by order.  "Same" is therefore
same instructions up to addresses and large constants, which is what
the claim needs.  The script that made disdiff2.txt (the rename taken
out, the 11,965) is not kept.  I re-derived it from the two kept
disassemblies (scratch/r478rev/disdiff_check.py, no measuring): 11,966
functions the same, 575 that call `find_interned'/`intern_initial_with'
in both builds (517 with the same calls, 58 with calls that differ),
and four others: `_start', `native_subr_1418' and the two
constructors' own bodies (different only in their own names inside
jump notes); the faces primitive is among the same once the vector's
rename is taken out.  The three the log lists as "no intern":
- `_start': `lea 0xebc1(%rip)' against `lea 0xeb21(%rip)', a
  four-digit displacement the five-digit rule leaves.  Layout.
- the `dispatch::faces' primitive (`lifted #10', 177 instructions each): its
  one difference is the call's name, `<RootedVec<FrameRef> as
  FromIterator>::from_iter' against `RootedVec::from_iterator'.  It is
  the vector constructor's rename, item 1 of 8.7, not another
  difference; "the same count" explains nothing.
- `native_subr_1418' (25 to 64): the callee placed in line is
  `misc_keymaps::LIFTED_PRIMITIVES::lifted', and with it the head's
  body calls `find_interned' and `intern_initial_with::<intern_str's
  closure>': a function of the intern family, classed "no intern"
  because the script looked at the base's body only.
So no difference lies outside the rename and the intern family.

**10. Comments and the plan: FAIL for the plan (F2, F4) and one doc
paragraph (F3); the code comments PASS.**  src/lisp/mod.rs:531-548
(names `new', `with_capacity', `from_vec', `from_iterator'; the
string's readers) and src/lisp/runtime.rs:547-550 (`with_runtime',
`pub(crate)', `emaxx::lisp::StringObjectRef') say what the code does;
the guards' paragraphs state the fact; `from_iterator''s comment and
the new test's are right.  The plan's other sentences of the second
part are supported (295 = 76 + 46 + 170 + 3 in api.txt; 9 and 30 in
doc-final.log; probe-check.log's two E0624).  Stage 8 says nothing of
the log's 8.7 and 8.8 (575 functions compiled differently, four probes
and startup dearer): the landing side's to settle, and to record with
`so Lisp sees nothing change' (plan:746) if this head lands.

**11. Anything else: PASS.**  Visibility: the diff's only `pub' lines
are the four constructors and the new `pub(crate) fn from_iterator'.
No `unsafe' line added or removed.  No public item added (the census
diff: twelve lines left, none came).  One doc example changed meaning,
by the landing side's decision: RootedVec's first example was run and
is now compiled only, its assertion a library test.  Commit messages:
no trailer, body lines within 72 columns.

## Outside the round

- docs/plans/runtime-ownership.md:677 `The D43 control stays in
  `compat-runner.yml`' and :527 `a cheap job': that job never held the
  control nor GNU's tree.
- src/lisp/mod.rs:581-590: `init_process_nofile_limit''s comment and a
  `#[cfg(unix)]' sit on `init_atimer'; the function itself has none.
- env/c53/README: says nothing of `#[doc(hidden)]' (absent from
  rustdoc's JSON); the script for public fields is not kept.
- scratch/r478b/tools: the script of disdiff2.txt is not kept.
- The honesty audit's row 157 still reads OPEN beside a note that the
  difference no longer shows (the worker's own remark).
- `grouped_gate.py' builds without `--locked' or `-j2', in the listing
  mode as in the gate (the worker's own remark).

## Re-check of the fix pass (5db6e4d6..c1a780c8)

Four commits, read with `git show'/`git diff' only; no cargo, nothing
edited.  Verdicts: 1 PASS, 2 FAIL (R1; R2, R3, R4 low), 3 PASS, 4 PASS
(R5 low), 5 PASS.  F1, F2, F3 and F4 are each closed.

### Findings

**R1 (point 2). Two new sentences of the plan cite records that do not
exist at c1a780c8.**
- docs/plans/runtime-ownership.md:776-778: `C5.3 is marked done with the
  round (`docs/milestones.md`).'  docs/milestones.md:101-102 carries no
  mark on C5.3; the file is not in `git diff 91d0901c..c1a780c8'.
- docs/plans/runtime-ownership.md:785-786: `What the probes read of it
  and the trade taken are in HANDOVER's entry of round 478.'  HANDOVER.md
  has no entry of round 478: `git grep -i "round 478"' finds line 296
  (`Round 478 is stage 8 ...; S26 follows'), 29267 and the D43 entry.
Both hold only once the landing commit writes the mark and the entry
(with the probes and the trade of the log's 9.2 and 9.3).  Smallest
correction: land them in the same push, or cut the two sentences.

**R2 (point 2, low). docs/plans/runtime-ownership.md:780-782**: `but
for the constructor's new name and for the 575 functions that hold
`SymbolName::intern_str` in line'.  Two constructors were renamed (the
string's and the vector's), and 576 functions differ at the head: the
575 that hold it in both releases (517 + 58, re-derived in
scratch/r478rev/disdiff_check.out) and `native_subr_1418', which holds
it at the head only (25 instructions to 64).  The log's 10 counts it
"one of the 575"; it is beside them.

**R3 (point 2, low). docs/testing.md:164-167**: `of the workflows, the
frozen run's job has the tree'.  Three more jobs check GNU out at
`path: emacs': module-eglot.yml:41-43, openpgp-linux.yml:22-24,
loader-timeout-diagnostic.yml:23-25 (the first two run the whole serial
gate).  It bears on where the step can go.  Smallest correction: name
the four.

**R4 (point 2, low). docs/testing.md:117-136 against 153-158**: `they
are run by hand:' gives the two bare commands, and the next paragraph
says both `run in the gate's environment'.  Nothing sets LANG, LC_ALL
or EMAXX_FIXTURE_IMAGE_DIR for a hand run now that the step is gone
(the landing side's own run exports them, scratch/r478c/controls.sh);
as printed the first control takes the 15 minutes of line 157.
Smallest correction: the three exports before the commands.  Beside
it: line 181's `84 to 92 s' are 75e51ec3's runs; the one run at the
last source took 124.48 s on a shared machine.

**R5 (point 4c, low). tests/cli_parity.rs:1255-1257** (and 1d0b8bba's
message): `GNU 30.2 died of it in 12 of 600 runs ... (three of a
segmentation fault, nine of "Memory exhausted")'.  The backtraces show
the race for the segmentation fault only: gdb-hit-2.txt and
gdb-hit-43.txt are both SIGSEGV, and the loop's `break memory_full'
(gdbloop.sh) was never hit.  That the nine are the same race rests on
runs-pre.txt's 600 of 600 alone.  Smallest correction: say that the
nine were not caught under gdb and went with the first recursion too.

### 1. 5a2fa990, the step taken out: PASS

`git diff 91d0901c..c1a780c8 -- .github/': empty.  `git grep -i
"parallel control\|parallel-d43\|parallel-lightweight\|compat-runner"'
at c1a780c8: the workflow's own old lines; docs/testing.md:38, 107, 114,
150-151, 165, 176, 177; the plan:527, 659, 677, 679, 690, 696, 715, 856;
HANDOVER.md:21584 (round 395's entry, history), 37266, 37274.  None
says a workflow runs the controls: testing.md:112 `No workflow runs
them yet', plan:714 `No workflow runs the controls', HANDOVER:37273 `no
workflow runs the controls'.  testing.md:146-151 describes `A step
that runs them' and `as round 478's did': read once as "round 478's
step failed"; `as round 478's was written to' would not be.
plan:527 and 677 are the old decisions (already under "Outside the
round").  tools/grouped_gate.py and its tests: unchanged, no reference
to a workflow.

### 2. c1a780c8, the records: FAIL on R1; F1, F2 and F4 closed

The ten places of F1, each now true:
- testing.md:37-38 `are two such runs'; :109 `every CI step'; :112-117
  written as a step (75e51ec3 holds it), taken out, place not decided,
  run by hand; :146-151 conditional on a step; :162-167 the tree (R3).
- HANDOVER.md:37262-37268 and 37272-37277: the controls written, run by
  hand, no workflow runs them, the step written (75e51ec3) and taken
  out, the place the owner's.
- plan:689-691 and 714-723: the same, with why.
- The step: gone.
F2: the records give three of three at 75e51ec3 (511 and 919) and once
each at the last source (512 and 920): plan:702-705, testing.md:119-121
and 128, HANDOVER:37263-37268.  scratch/r478c/controls/summary.txt:
`head a4ac1562...', `dirty 0' (`git diff --stat a4ac1562..c1a780c8':
the workflow and three documents, no source); `d43 exit 0 ... 512
passed; 0 failed; 0 ignored', 54, 43 and 415 by filter; `list exit 0
names 920'; `lightweight exit 0 ... 920 passed; 0 failed; 0 ignored;
... running 920 tests'.  The two logs' own lines agree (`running 512
tests', `running 920 tests').  Four threads: controls.sh passes
`--test-threads=4', and 90 of 512 and 126 of 920 result lines are out
of name order.
F4: plan:754-756 `Thirteen ..., the eight for trait impls each naming
the impl in full'.
The plan's other new sentences: `9 passing examples and 31 that fail
to compile' is doc.log's (`9 passed', `31 passed'); the cause of the
release's difference (plan:782-785) is the log's 9.1 and agrees with
the head's code I read in `native_subr_1418' (the name's pointer and
length in rdi, rsi and again in rdx, rcx before
`intern_initial_with'); `The round's review tried the property again
... and found no use that breaks it' is question 6 above.  plan:724
`A4.7, C5.1 and D43 are not marked' agrees with milestones.md.
plan:682 (old) still lists C5.3 with the items marked `with the
control logs'; 726-727 says why it is not.  No self-contradiction
found beyond R1.

### 3. a4ac1562, the thirteenth example: PASS; F3 closed

src/lisp/alloc.rs:1052-1056: `let _ =
emaxx::lisp::RootedVec::<i32>::from_iterator([1]);' under
`compile_fail,E0624'.  The function is `pub(crate) fn
from_iterator(iter: impl IntoIterator<Item = T>) -> Self' (alloc.rs:
1109); `[i32; 1]' is an `IntoIterator<Item = i32>' in edition 2024, as
the twelfth example's `from_iter([1])' compiled at 27a7d668: opened,
the call compiles, so privacy is its one reason (the log's 10.3 quotes
one error, E0624).  The vector's paragraph (`One example a
constructor') now has its four makers and three impls.  The string's
(strings.rs:122-125): `An example for `new' and one for each
conversion that would make one, none of which compiles; the other
functions that make one are the crate's own or private': true of
types.rs:106 and types/string_data.rs:144-430.  doc.log: `9 passed',
`31 passed', seven of RootedVec's guards at alloc.rs 1036 to 1072.

### 4. 1d0b8bba, the profiler test: PASS (R5 low)

a. Not weakened.  The comparison keeps its name and its `assert_same';
its program is the old one with `(zz-grow 16000 0)' before
`(profiler-cpu-start 100000)'.  The old program is the new test's,
`a_cpu_profile_taken_while_the_backtrace_grows_files_its_frames', run
on Emaxx through the same `Corpus::run' that `both' uses, against
`("(t t t)\n", "", Some(0))': what GNU printed in each of the 588 runs
it survived (runs.txt: 588 `0 [(t t t)]' with empty stderr, 3 `139 []',
9 `1 []' with "Memory exhausted"; runs-pre.txt: 600 `0 [(t t t)]').
b. Byte for byte: the template with `@FIRST@\n' replaced by nothing
equals 5db6e4d6's program (984 bytes) and scratch/r477ci/
profiler-growth.el; with `(zz-grow 16000 0)\n' it equals
profiler-pregrown.el; `@FIRST@' occurs once.
c. The comment is eval.c's: `grow_specpdl_allocation' calls `xpalloc'
at 2476 and sets `specpdl', `specpdl_end', `specpdl_ptr' at 2477 to
2479; `backtrace_top' takes `specpdl_ptr - 1' at 177 and reads
`pdl->kind' at 178.  gdb-hit-2.txt: SIGSEGV `in backtrace_top () at
eval.c:178', under `add_sample' (profiler.c:328) and
`handle_profiler_signal', the signal taken in `__GI___mremap' under
`__libc_realloc', `xrealloc', `xpalloc', `grow_specpdl_allocation ()
at eval.c:2476', with `specpdl_ptr' still equal to the old
`specpdl_end'.  The counts are runs.txt's.  R5 on the nine.
d. Not vacuous: one run of Emaxx, no retry, stdout, stderr and status
in one `assert_eq!'; `(t t t)' needs a sample to exist.  Both tests
pass on the gate profile (scratch/r478c/profiler-tests.log: `2 passed;
... 322 filtered out').

### 5. Anything wrong on its own: PASS

No `#[allow', `#[expect' or `cfg_attr' in the added lines; no
assertion removed (cli_parity.rs: `assert_same' kept, one `assert_eq!'
added); no attribution; each commit Ray|Ray, body lines within 72
columns.  The comments of the four commits say what the code does, but
for R5's attribution.
