# Review of round 466: D4 stage S14, the context reads from native code

Under review: c8948d45..b779306b on wip/r466 (c4cf1489, 1135a2bc,
ecd202a3, 0396a73f, 376d2127, 44ced03f and its revert b779306b).  The
head's tree is 376d2127's (`git rev-parse 376d2127^{tree}
b779306b^{tree}`: both 1a0463fd).  Head binary: bin/h466c (build.log:
b779306b, 0 dirty files, RELBUILD-DONE); its `emaxx` is byte-identical
to bin/h466a's (sha256 9924e937... both; only 35 bytes of the image
differ), so the log's figures from h466a are the head's.  Base:
bin/b466a.  GNU: /home/user/emacs/src/emacs (every run under `ulimit -v
3000000` and `timeout 60`).  No cargo, no edits in
/home/user/emaxx-r466, one valgrind at a time.  Scratch:
/home/user/emaxx-work/scratch/r466rev/.

Lines are the head's unless said otherwise: `rt` is
src/lisp/native_comp/runtime.rs, `sym` src/lisp/alloc/symbols.rs, `G/`
GNU's src/.

## Verdicts

- 1. Scope: PASS.
- 2. The bodies: PASS.
- 3. `point`: PASS (claim verified; one loose phrase in the comment,
  F4).
- 4. Behaviour: PASS.
- 5. The guards: PASS.
- 6. Cost: FAIL: F1 (6a), F2 (6c); 6b settled as placement; 6d
  confirmed.
- 7. Anything else: FAIL (minor): F3, F4; F1's claim.

## 1. Scope: PASS

`git diff c8948d45 b779306b -- src/ | grep '^+'` for `static`,
`thread_local`, `OnceLock`, `struct`, `enum`, `type`, `impl`, `HashMap`,
`Cell::new`, `const`, `#[`: the only hits are `#[cold]` and
`#[inline(never)]` on `purecopy_of_redirected_flag` (rt 4047-4049).  New
items: that C function, `SymbolKey::held` (types/symbols.rs 1936, an
accessor: the read `with` makes first, 1923-1931), `purify_flag_symbol`
(purecopy.rs 269).  No table, cache, dispatch or type.

The hints: `#[inline(never)]` is needed: the log's x466a/x466b builds
with the redirected read in the entry cost 27 and 21 a call (frame and
spills), and the head's entry is 14 with a tail `jne` to the cold
function (h466c 0xb809a6).  `#[cold]` only places it.  LLVM specialised
the function (the index constant 0x42b folded in, the cell address in
%rsi: h466c 0xb90060-0xb900b9), which is sound for an internal symbol.
abi.rs's test passes with it (log section 12,
scratch/r466/lib-native_comp3.log: 234 passed).

Spread: bindings.rs (visibility, a doc comment, `plain_variable_value`
removed), purecopy.rs (the reader, a doc line), types/symbols.rs
(`held`), buffer_edit.rs (comment), rt (the entries;
`invoke_unary_subr`'s doc). Nothing past the six subrs' path and the
bodies they share.

Other callers: `git grep` at c8948d45 finds `plain_variable_value`
called only by `native_variable_entry` (rt 3224 there);
`symbol_value_redirected` is called by `symbol_value_symbol`
(bindings.rs 113), body unchanged (the same size in both binaries,
0x1c5), so it answers as before.

## 2. The bodies: PASS

**Variable entries** (rt 3226-3266).  Plain path: the word's tag (`word
& TAG_MASK == TAG_SYMBOL`, CHECK_SYMBOL's BARE_SYMBOL_P, G/lisp.h), then
`SymbolCell::plain_value` (sym 722: `state & (PLAIN_STORE |
VALUE_PRESENT | FORWARD | KBOARD_FORWARD) == PLAIN_STORE |
VALUE_PRESENT`, the evaluator's own test, bindings.rs 82), answering
`boundp` and `default-boundp` t, `default-value` the payload,
`local-variable-p` with a nil buffer nil.  GNU: Fboundp G/data.c 714-751
(SYMBOL_PLAINVAL reads SYMBOL_VAL, `BASE_EQ (valcontents, Qunbound) ?
Qnil : Qt`), default_value 1929-1971 (`case SYMBOL_PLAINVAL: return
SYMBOL_VAL (sym)`), Fdefault_boundp 1973-1983, Fdefault_value 1986-1996,
Flocal_variable_p 2383-2427 (decode_buffer, then CHECK_SYMBOL, `case
SYMBOL_PLAINVAL: return Qnil`). Everything else takes the base's slow
path unchanged (`symbol_cell`, `with_active`, `entered_subr`,
`native_variable_subr` or the subr's entry).

The plain state is a subset of GNU's SYMBOL_PLAINVAL-with-a-value, never
more: PLAIN_STORE is set only by `learn_plain_store` (variables.rs
2395-2412: refuses an alias, LOCALIZED, LOCAL_IF_SET, PER_BUFFER,
ALWAYS_LOCAL, FORWARDED, FWD_BOOL, FWD_INT, a watcher, a detached
forwarded variable, a constant, a C slot) and the cfg(test) copier
(eval.rs 4904); it is cleared by every change of redirect: `set_flag`
(symbol_cells.rs 347-348), `set_alias` (sym 776-782), `forward_to` (sym
599-600), `forward_to_kboard` (sym 399-400), `set_constant(true)` (sym
900-904), `add_variable_watcher` (variables.rs 1274, and 1345 after each
watcher call), `install_cell` (symbol_cells.rs 303), `set_c_slot(true)`
(sym 853-856), `install_c_variable_header` with C_SLOT (sym 949-956).  A
SYMBOL_PLAINVAL variable not yet learned plain (defvar only) takes the
slow path and is answered the same.  The base's `plain_variable_value`
(`plain_store && !kboard && value()`) differed only for PLAIN_STORE with
FORWARD, which no state holds (question 5), and which the head sends to
the slow path.

- Let-bound in this thread: `specbind_plain_store` (variables.rs 2669)
  writes the cell (shallow binding, as specbind's SET_SYMBOL_VAL),
  keeping PLAIN_STORE; the plain path answers the let value, as GNU's
  SYMBOL_VAL.
- Another Lisp thread: threads are coroutines on the one OS thread
  (threads.rs 5837-5868, `step_thread`); every switch parks and
  activates (thread_context.rs 124-148), each swapping all live special
  bindings (`swap_special_bindings_for_thread_switch`, variables.rs
  2866), as thread.c's unbind/rebind_for_thread_switch.  Native code
  runs only in an activated thread, so the cell holds the running
  thread's value.  Run (scratch/r466rev/thr/thr.el: a plain variable and
  `purify-flag' let-bound in the main thread and differently in a new
  thread, setq in the thread, reads by a native function at each point):
  every tagged read gives GNU's values on base and head (`diff <(sort
  gnu.out) <(sort h466c.out)` empty; base and head identical, also under
  EMAXX_GC_VERIFY=1).  The order of the main thread's and the new
  thread's lines differs from GNU's run on both binaries (GNU's order is
  OS-scheduled), not the round's.
- Buffer-local whose buffer is not current: LOCALIZED is set on
  make-local-variable (set_flag), clearing PLAIN_STORE, and never
  cleared but by `detach_forwarded_variable_symbol` (variables.rs 1535),
  whose symbol `learn_plain_store` refuses (detached).  Slow path.
- Forwarded, kboard-forwarded, alias, constant: not PLAIN_STORE (above);
  the mask declines FORWARD/KBOARD_FORWARD besides.  nil and t: lispsym
  state CONSTANT | VALUE_PRESENT (sym 1151-1165), no PLAIN_STORE; the
  slow path's `>= 0x80` sends them to the subr's entry as the base did.
  The unbound marker: state 0.

Order of signals in `local-variable-p` with a non-buffer and a
non-symbol: the plain path answers only a symbol with a nil buffer and
signals nothing; the rest is the subr's body.  GNU's rows (guard output,
run here): `(224 scratch local-variable-p 5 5 ((caught
(wrong-type-argument bufferp 5)) ...` and `(233 ... "s" 5 ... bufferp
5`: decode_buffer first; base and head print the same.

**purecopy** (rt 4031-4071).  `purify_flag_symbol` (the key slot,
`held`) -> `unlocalized_value` (sym 428: no LOCALIZED, no alias, no
forward, a value in the cell) -> nil: OBJ; other: the subr's own call
(`invoke_unary_subr` -> `invoke_subr`, as the base); redirected:
`purecopy_of_redirected_flag` -> `symbol_value_redirected(..)
.is_none_or(nil)`; slot empty: the subr's own call.  The base read
`purify_flag` = `symbol_value_key(..).unwrap_or(Nil)` = `with(|s|
unlocalized_value or symbol_value_redirected)`: the head's composition
is the same read split at the same point.  GNU alloc.c 5981-5994: `if
(NILP (Vpurify_flag)) return obj;`.
- Slot empty: the subr's body reads `purify_flag` and interns through
  `with`, as the base's entry did; the same answer and the same slot
  filled.  No ACTIVE_KEYS: `held` None, the body interns through
  `with_current`, as the base.
- Another editor or thread: ACTIVE_KEYS is the selected editor's and
  OS-thread-local (types/symbols.rs 1456-1484); base and head read the
  same slot, so the same symbol in every case; Lisp threads share the OS
  thread.
- Let-bound or buffer-local `purify-flag`: let writes the cell (read in
  line); buffer-local sets LOCALIZED, which `unlocalized_value`'s mask
  declines, so the redirected read through the interpreter; guard rows
  let-t, let-nil, local-t, local-let-nil, local-nil, and thr.el above.

## 3. `point`: PASS

Verified: no BUF_BYTES_MAX test on the growth path.  `grep -rn
'BUF_BYTES_MAX\|buffer_overflow' src/`: file_io.rs 849 (fileio.c 4239's
negative size), 881-883 (fileio.c 4265's likely growth), 891-892 (the
read's gap check), hash_insert.rs 664 (editfns.c 1493's count),
buffer_edit.rs 3310 (a count clipped).  Every buffer growth is
`GapText::insert_with` (gap.rs 662-695, through `make_gap_in` 625-645)
or a text made whole by `GapText::from_str` (gap.rs 135-155;
`BufferText::from_str` buffer.rs 635, `replace_chars` 663, new buffers
1398 and 1485, the image's 4768), plus `try_make_gap` (gap.rs 606-618,
`Vec::try_reserve`, via `try_reserve_insertion` buffer.rs 3416); none
tests BUF_BYTES_MAX (`make_gap_larger`'s test, G/insdel.c 468-469;
buffer.h 199).  So `point`'s make_int test stays, as the brief requires.

ecd202a3 is comment only (`git show ecd202a3 | grep '^[+-]' | grep -v
'^[+-]\s*//'` prints nothing besides the file headers).  Its comment is
true but for "make_gap_larger (468) tests at every insertion" (F4).

## 4. Behaviour: PASS

- purecopy (1135a2bc, 376d2127): the same answers (2); no signal on the
  entry; the declined calls are the base's `invoke_subr` (rt 2964),
  which calls the body with no backtrace frame, quit check or debugger
  hook, as before; no watcher (a read); a declined call leaves what the
  base's left.  The only difference is reaching the cell without
  ACTIVE_CALL's null test first (an abort in the base when no call is
  active, which native code never meets).
- Variable entries (0396a73f): the plain path answers a subset of the
  base's plain set with the same values and signals nothing; every other
  argument takes the base's slow path in the base's order; set-default's
  store test is the base's logic (`store_plain_variable` inside
  `with_active`, then `entered_subr`); frames at a signal are the
  guard's rows 1423-1433 (GNU's on base and head).
- ecd202a3: comment.  c4cf1489: a test.  44ced03f/b779306b: the tree
  restored.

## 5. The guards: PASS

The test (tests/cli_parity.rs, c4cf1489) checks what its name says: the
four reads, `set-default`, `purecopy` under each `purify-flag` and
`point` in each buffer kind, from native code with and without a
handler, native `funcall` (symbol and object), `apply`, `mapcar`, byte
code and the interpreter, against GNU's run (`assert_same`, live).  Its
program, extracted from the committed test, equals
scratch/r466/guard/g.el.  Run here: GNU 1,434 stdout lines and 36 stderr
lines; base, base under EMAXX_GC_VERIFY=1, head and head under
EMAXX_GC_VERIFY=1 byte-identical to GNU (scratch/r466rev/run/).  The
mutation outputs reach every caller: m2's row 300 `(nil nil t t nil nil
nil nil)` (native direct, handler, funcall by symbol and object, apply,
mapcar mutated; byte code and interpreter not).

Mutation table (log section 8), recounted from scratch/r466/guard/m*.out
against gnu.out: k1 0, k2 11, k3 15, k4 0, k5 0, k6 24, k7 4 + stderr,
k8 12 + stderr: as logged.  Every exclusion that can decide an answer
has a failing row (PLAIN_STORE, VALUE_PRESENT, the nil buffer,
purecopy's cell test and nil test).  The three without:
- The tag test: removing it makes the read of a non-symbol undefined (a
  word added to lispsym's address), which no row can make fail
  deterministically; it is CHECK_SYMBOL's BARE_SYMBOL_P, GNU's own.  The
  log's reason is right in its conclusion (the fixnum argument shows
  only that the read misses a state field, not that the bytes cannot
  look plain: base + 4n + 4 can be a cell's first word; immaterial, the
  read is undefined either way).
- FORWARD, KBOARD_FORWARD: searched every state write (sym 413, 647,
  679, 705, 715, 762, 779, 799, 853, 863, 893, 901, 911, 955, 1142,
  1178) and every setter of the two bits: `forward_to` and
  `forward_to_kboard` clear PLAIN_STORE as they set them;
  `set_plain_store(true)` comes only from `learn_plain_store`, which
  refuses FORWARDED/FWD_* and C_SLOT, which every forwarded symbol
  carries (`mark_forwarded_variables` variables.rs 1495-1510, the seven
  counters among generated_gnu_c_forwarded_variables_linux.rs;
  `connect_forwarded_eval_cells` and `connect_kboard_variables` skip
  symbols without C_SLOT; the image's `install_c_variable_header` clears
  PLAIN_STORE with C_SLOT before the forward).  The log's reason is
  right: the two bits decide nothing.  They are part of the pre-existing
  `plain_value` mask (the evaluator's), one `and $0x605` either way: no
  test invented by the round.
- Not in the table, and not removable: purecopy's empty-slot fallback
  (the subr's body answers exactly) and the redirected path's void case
  (see "Outside the round").

No test or code path hands work to GNU's binary at run time: the runtime
code calls no GNU; cli_parity runs GNU as the oracle; its pre-existing
`without_primitive_frames` asks GNU only about frame lines, of which
this test prints none (`grep -c '^  '` 0 in both streams).

## 6. Cost: FAIL (F1, F2)

### 6a. The native probes

Run here (scratch/r466rev/np-*.txt; keep.py, 100,000 and 300,000, the
minimal environment), base / head (h466c) / GNU:

| probe | base | head | GNU |
|---|---|---|---|
| purecopy | 85.1 | 67.1 | 57.0 |
| point | 70.1 | 70.1 | 57.0 |
| boundp | 84.1 | 68.2 | 73.0 |
| default-boundp | 84.2 | 68.2 | 77.0 |
| default-value | 85.1 | 69.2 | 76.0 |
| local-variable-p | 92.2 | 72.1 | 78.0 |

The log's figures agree.  The instruction-level accounts (scratch/r466
cg files, cgi.py) agree with section 7 for purecopy (native_subr_1067
14: ACTIVE_KEYS 3, the slot 3, the cell test 4 unmatched, against
Fpurecopy's 5 with `endbr64`; 5.7's +10) and the four reads (15, 15, 16,
18 against 21, 25, 24, 25).  Every instruction over GNU's is named.

`point` is not "only the recorded deviation and 5.7's allowances": F1.

### 6b. callint: placement, not the round's

Instruction-level callgrind (`--dump-instr=yes`) of base and head in
fn.py's environments (`env -i HOME PATH LANG [PAD]`, the probe written
in and run from a work directory as long as fn.py's:
scratch/r466rev/f/cmin and f/c1000; ci.py, walks.py, walks2.py):

- PAD 1000: base walks a unit: 10.00; head walks: 12.01; self a walk
  (find_interned_in_buckets): 85.0 / 85.0; inclusive a walk: 222.5 /
  226.5; total: 1,161,771.3 -> 1,162,134.6 (+363.3).
- PAD min (my directory): base walks a unit: 12.00; head walks: 12.01;
  self a walk (find_interned_in_buckets): 85.0 / 85.0; inclusive a walk:
  230.0 / 226.5; total: 1,161,139.9 -> 1,161,062.9 (-77.0).
- PAD min (fn.py's directory, its figures): base walks a unit: 10 (850.2
  / 85); head walks: 14 (1190.4 / 85); total: +769.4.

At PAD 1000 the per-function rises reproduce fn.py's exactly (lookup
+224.3, find_interned_in_buckets +170.2, text_key +82.1).  The calls of
`find_interned` by each caller are the same in both builds; the head's
two extra walks are at literal-name call sites in both environments:
`forwarded_c_value` (17.01 calls a unit; inclusive 1,552.7 -> 1,793.7,
one walk) and `adjust_point_for_property` (6 calls; 540 -> 720, one
walk). The base's own count moves with the work directory's name (10 in
fn.py's min directory, 12 in mine, one length): heap-text keys at
`From<&str>::from` (270 -> 419.6), `set_symbol_value_cell` (6,237 ->
6,461) and `unwind_active_minibuffer`.  The walk functions are the same
code (equal sizes in both binaries) and real instructions, no executed
padding.  So the rise is a different count of walks of the same cost:
the address-keyed name cache's slot collisions (`AddressNames`, keys of
text addresses; the literals move in .rodata between the builds, e.g.
"force-load-messages" at file offset 801037 in the base, 801045 in the
head), which the round's code does not execute.  Placement, already
recorded with the cache (round 465); not the round's.  The round's own
entries in callint fall (native_subr_1299 -21.0, 1293 -9.0, 1306 -6.0).

### 6c. The slow paths: F2

Real instructions (nops.py over the kept cg files, base -> head): boundp
of nil 134 -> 136, of t 136 -> 138, default-value of nil 169 -> 172,
local-variable-p of nil 211 -> 215, set-default of a watched variable
775 -> 776, boundp of a void variable 112 -> 111 (executed padding 2 ->
4, `nopl` at 0xb89038 and `nopw` at 0xb89077 in native_subr_1306).  Run
here: boundp of nil 164.2 -> 165.1, default-value of t 197.1 -> 201.2,
local-variable-p of nil 239.1 -> 243.1.

- nil and t: the round's.  The tag-only test reads their cells (`movzwl;
  and; mov; cmp; jne`, h466c 0xb89006-0xb8901c), which decline them, and
  the slow path's `cmp $0x80,%rdi; jb` (0xb89040) then sends them to the
  subr's entry as before.
- set-default's watched path, one `jmp`: the round's (block placement of
  0396a73f's `if let` chain, as the log says).
- boundp of a void variable: executed padding, one real instruction
  fewer: layout.

A narrower form exists (F2).  44ced03f's failure: abi.rs 943-990 asserts
that `subr_entry(name)` and the carried constant are `one_function`
(test_support.rs 953-971: one address, or two symbols sharing a name and
size and the same bytes).  The gate profile has thin LTO and 16 codegen
units (Cargo.toml 104-109), the release profile fat LTO and one unit
(93-95).  `internal-stack-stats`'s body is `Ok(Value::Nil)`
(dispatch/predicates.rs 190-195): any two copies behave identically, and
a copy merged under or placed beside another identical body fails
`one_function`'s name-and-size test with no behavioural difference.  The
44ced03f gate binary is gone, so this rests on the code and the log's
report (abi.rs 960, the `one_function` assertion, for that one subr):
the failure shows the test's sensitivity to codegen units, not a defect
of the build.

### 6d. Startup and replace-match: confirmed

Startup, one run each here (env -i, callgrind): base 111,700,031, head
111,638,620 (-61,411); by function `native_subr_1067` (purecopy's entry)
-48,240, `standard_hash_entry` -9,348: the round's own saving where the
startup's natively compiled code calls purecopy.  replace-match: the
log's fn.py figures (-6.9 at PAD min, +10.0 at 1000; only glibc's
`malloc_consolidate` and `unlink_chunk` move, mirrored +-7.1 and +-1.7;
the conservative scan's `mem_find` +1.0 at min only): placement.

## 7. Anything else: FAIL (minor)

Comments checked against the code and GNU: `native_variable_entry`'s (rt
3208-3224; its SAFETY note), `direct_native_purecopy`'s (4019-4029),
`purecopy_of_redirected_flag`'s (4040-4045), `symbol_value_redirected`'s
(bindings.rs 132-134), `held`'s, `purify_flag`'s ("that `purecopy_value'
calls": its one caller, purecopy.rs 291): true.  Two are not (F3, F4).
Commit messages carry no attribution; the author is the one the brief
names.

## Findings

**F1 (6a, 7): `point`'s account gives the deviation the frame that the
RefCell test also brings.**  The log (sections 2, 3, 7, 10) says the
`push %rax`/`pop %rcx` frame of `direct_native_point` comes from
make_int's bignum call, and records "the position readers' fixnum range
test" as 6 instructions.  `direct_native_bobp`, with the same RefCell
borrow test and no make_int, has the same frame in both builds (b466a
0xb76320: `push %rax` ... `pop %rcx; ret`; h466c 0xb75ac0), while
`direct_native_current_buffer` (no RefCell test, no make_int) has none
(h466c 0xb798c0: the push only on the abort path).  The frame stays
while either the RefCell test's panic path or the bignum call stays:
removing the range test alone recovers 4, not 6.  Also, the "6.7 over"
counts the loop's +1.1 (`<` 27 against Flss 26), which 5.7 subtracts: by
5.7 `point` is 12.0 over GNU, 5.5 over its bound of 6 + 0.5 (floor 3,
RefCell 3; range test 4; frame 2).  Correction: the log records the
deviation as the range test's 4 and the frame's 2 as shared with the
RefCell test (gone only when A3.6 and the range test both are), with
5.7's loop-subtracted figures.

**F2 (6c): the round leaves nil's and t's slow path dearer than the
base, and set-default's watched path one `jmp` dearer.**  Lesson 2 of
the brief; figures in 6c (up to +4.0 a call).  Smallest correction, in
the head's structure without 44ced03f's restructuring: for the four
reads take the slow path's symbol by `Value::bare_symbol()` (types.rs
2753; or rt 3829's `native_bare_symbol`, the entries' existing form of
it: BARE_SYMBOL_P less the unbound marker, CHECK_SYMBOL's own test)
instead of `symbol_cell()` (rt 3242), keeping `symbol_cell()` for
`set-default`; nil and t then reach `native_variable_subr`'s lookups as
44ced03f sent them (boundp of nil 164.1 -> 109.1 there), one compare for
another on every other kind (0xb89040's `cmp $0x80; jb` becomes a
compare with the marker's 0x60).  For the `jmp`, the base's nesting of
the store test.  Each needs a gate build and abi.rs's test; if the test
fails as at 44ced03f, the landing side decides (the failure is
codegen-unit sensitivity, 6c).

**F3 (7, minor): `invoke_unary_subr`'s doc misstates a caller.**  rt
3843-3849 lists what calls it, "`purecopy' while `purify-flag' is not
nil"; `direct_native_purecopy` also calls it when the key slot is empty
(rt 4033), whatever the flag holds.  Correction: "... is not nil, or
while its key slot is empty".  (`purify_flag_symbol`'s "None where the
slot is not filled yet", purecopy.rs 268, also omits "or no editor's
slots are selected", which `held`'s doc has.)

**F4 (3, 7, minor): the position readers' comment overstates GNU.**
buffer_edit.rs 3826-3829: BUF_BYTES_MAX "which insdel.c's
make_gap_larger (468) tests at every insertion".  make_gap_larger runs
only when an insertion needs a larger gap (G/insdel.c 903, 1028, 1259,
1503, 1649: `if (GAP_SIZE < n) make_gap (...)`; make_gap 571).
Correction: "tests whenever an insertion grows the gap".  The commit
message and the log (section 3, "enforces at every insertion") say the
same.

## Outside the round

- `purecopy` after `(makunbound 'purify-flag)` while it is t: GNU copies
  (Vpurify_flag keeps t: data.c set_internal's SYMBOL_FORWARDED void
  case un-forwards only the symbol), Emaxx answers the object, native
  and interpreted, base and head alike (scratch/r466rev/pv/pv.el: GNU
  `(void nil nil nil)`, both `(void nil t t)`).
- Already recorded, not repeated: purecopy of a float or bignum; buffer
  growth without BUF_BYTES_MAX; the AddressNames cache.

## Re-check

The re-check covers wip/r466 head 5687f4ff (0c8570e3 for the comments,
5687f4ff for F2) and the log's sections 16 and 17.  Binary: bin/h466e
(build.log: 0c8570e3 with 1 dirty file).  Its disassembly carries
5687f4ff's change: the slow path of native_subr_1293, 1298, 1299 and
1306 (local-variable-p, default-value, default-boundp, boundp) compares
the word with the unbound marker (`cmp $0x60,%rdi`, h466e 0xb89040 in
1306), where b466a and h466c compare with 0x80.  native_subr_1297
(set-default) keeps `cmp $0x80,%rdi`, and its instructions match the
base's one for one: an objdump of both with addresses stripped differs
only in two data addresses (lispsym's 0xf42600 against 0xf42540, and
NATIVE_SUBRS).  No source edited, nothing built, one valgrind at a time.
Scratch: scratch/r466rev/rc, f/, b466a/call, h466e/call.

- R1. F2's change: PASS.
- R2. callint, callint-p, mapcar-bc: PASS (placement; the change's own
  cost in callint is padding).
- R3. F1, F3, F4 texts: PASS.
- R4. Round rules: PASS.

### R1. F2: PASS

GNU's form.  CHECK_SYMBOL is SYMBOLP, so nil and t get past it, and
Fboundp (G/data.c 714), default_value (1929) and Flocal_variable_p
(2383) answer them from SYMBOL_PLAINVAL.  For the four reads, 5687f4ff
takes the slow path's symbol from `native_bare_symbol(word)` (rt 3829:
the tag, then not the unbound marker).  nil and t now reach
`native_variable_subr`: no alias, and `dynamic_value_symbol`,
`default_value_symbol` and the local-binding tests answer t, the symbol
itself and nil.  The unbound marker still goes to the subr's own entry,
as before.  `set-default` keeps `symbol_cell()` and the base's nesting
of its plain-store test.  `(set-default nil 1)` and `(set-default t t)`
therefore still signal setting-constant from the subr's own entry, as
set_default_internal's SYMBOL_NOWRITE case does. I ran the guard's
program on h466e here.  Plain and under EMAXX_GC_VERIFY=1 it is
byte-identical to GNU's output, all 1,434 lines and stderr
(scratch/r466rev/run/h466e*.out).  Some of its rows:
- `(162 scratch boundp nil (t t t t t t t t))`
- `(164 ... default-value nil (nil ...))`
- `(165 ... local-variable-p nil (nil ...))`
- `(1340 set-default (set-default nil 1) ((caught (setting-constant
  nil)) ...`
- `(1341 ... (set-default t t) ((caught (setting-constant t)) ...`

The thread program (thr.el) prints the same lines as on the head.

Cost.  I counted real instructions per call against the base with
nops.py over the implementer's kept instruction-level files
(fix/cg/{b466a,h466e}, all 69 probes; scratch/r466rev/rc/nops-*.txt). No
kind is above the base by a real instruction:
- boundp of nil: 134 to 79; of t: 136 to 79.
- default-boundp of nil: 164 to 118; of t: 166 to 118.
- default-value of nil: 169 to 117; of t: 171 to 117.
- local-variable-p of nil: 211 to 103; of t: 213 to 103.
- set-default, every kind: equal (plain 56, local 137, watched 775,
  aliased 333), its `jmp` gone.
- Every other kind of the four reads: equal or 1 to 24 fewer.
- set-default of nil: +0.10.  This is a fraction in the signal path; the
  entry's code is the base's.

By the unit, the only figure above the base by more than 0.1 is boundp
of a void variable, 140.1 to 141.2.  It is real 112 to 111 with executed
padding 2 to 4.  The boundp slow path now runs two executed nops, `nop`
at 0xb8903f and `xchg %ax,%ax` at 0xb8905e in native_subr_1306, against
the base's one or none.  That raises boundp's buffer-local, forwarded,
keyboard, watched and defvar-local kinds by up to 0.1 a unit, each with
2 real instructions fewer.  This is JCC-erratum padding, named as such.
F2 is resolved.

### R2. callint +749.3, callint-p +6.2, mapcar-bc +3.6: PASS

callint.  I made instruction-level runs (`--dump-instr=yes`) of h466e in
my two fn.py-style directories (f/cmin and f/c1000, the ones I used
before for b466a and h466c).  In both, h466e walks 12.01 times a unit at
the same 85.0 instructions a walk (self, find_interned_in_buckets) and
226.5 inclusive, exactly as h466c does.  Its extra walks over the base's
10 are the same two literal-name lookups the head had:
`forwarded_c_value` (17.01 calls a unit, inclusive 1,552.7 to 1,793.7)
and `adjust_point_for_property` (6 calls, 540 to 720).  Totals against
the base:

| directory | h466c | h466e |
|---|---|---|
| cmin | -77.0 | -73.3 |
| c1000 | +363.3 | +394.3 |

In a third environment, directories named after the label as probes.sh
names them (scratch/r466rev/{b466a,h466e}/call), the base and h466e each
walk 12.01 times and h466e is +27.3.  The base's two extra walks there
are `set_global_binding` (13 calls, 1,170 to 1,350) and
`add_command_history` (2 calls, 184 to 364).  h466e's are the two above.
This is section 17's rerun (+24.6, the same callers).  So the log's
account is right.  The walk count, and which literal or heap keys miss
AddressNames, move with the directory and the binary, while a walk costs
the same.  Across these environments the same pair of binaries reads
from -73.3 to +394.3 here, and +567.4 to +749.3 in fn.py's and
probes.sh's.  This is placement, already recorded with the cache.

The change's own cost in callint is native_subr_1306 alone (boundp, 14
slow-path calls a unit: 10 bound, 4 void).  It is 456.0 in the base,
450.0 in h466c and 460.0 in h466e, identical in all three environments
(fn.py's +4.0 too).  By instruction, h466e runs 432 real instructions
there against the base's 456 and h466c's 432.  Its executed padding is
28 (the two nops above, each call) against the base's 0 and h466c's 18.
So the +4.0 over the base and +10.0 over h466c are executed padding,
with no real instruction more.  Nothing else in the +749 is the
change's.

callint-p (+6.2) and mapcar-bc (+3.6): agree.  fn.py (f2b/fn) reads
callint-p +0.7 and -0.4, and mapcar-bc +0.0 and -2.6.  Neither has a
function of the binary rising: callint-p moves 0.6 at most, and
mapcar-bc's largest mover is hashbrown's `HashMap<String, i64,
RandomState>::insert` at +2.4.  That map's hasher is seeded at random,
which moves it run to run, and the total is +0.0.  This is layout and
noise by the brief's rule.  Startup is lower (probes.sh 111,688,314 to
111,621,799; f2b/startup.txt alike).

### R3. F1, F3, F4: PASS

- F4 (buffer_edit.rs 3826-3835): "make_gap_larger (468) tests whenever
  an insertion grows the gap (insdel.c 903, 1028, 1259, 1503 and 1649
  call make_gap only when GAP_SIZE is less than the bytes inserted)".
  Each of the five is `if (GAP_SIZE < n) make_gap (n - GAP_SIZE);`, in
  insert_1_both (884), insert_from_string_1 (1003), insert_from_buffer_1
  (1207), replace_range (1427) and replace_range_2 (1611).  make_gap
  (571) calls make_gap_larger for any growth, and every other grower
  goes through make_gap too (make_gap_1 605, coding.c 1014/1019/9693,
  decompress.c 305, fileio.c 4785/4809, json.c 643), so "whenever an
  insertion grows the gap" holds.  editfns.c 188 is Fpoint's
  `XSETFASTINT (temp, PT)`.  `grep -rn 'every insertion' src tests docs`
  finds no source comment, only an unrelated sentence in
  docs/honesty-audit-2026-08-18.md.  ecd202a3's message keeps the phrase
  (no amend).
- F3: `invoke_unary_subr` (rt 3843-3850) now says "or while its key slot
  is empty", which matches rt 4033.  `purify_flag_symbol` (purecopy.rs
  264-270) now says "or no editor's slots are selected", which matches
  `held` (types/symbols.rs 1933-1940).
- F1 (log sections 2, 3, 7, 10, 15, 16): the frame is shared by the
  RefCell borrow test's panic path and make_int's bignum call, with bobp
  and current-buffer as the evidence.  The deviation is the range test's
  4.  By 5.7, with the loop's +1.1 subtracted, `point` is 12.0 over GNU
  and 5.5 over 6 + 0.5.  All of this matches the disassembly and the
  counts.

### R4. Round rules: PASS

`git diff b779306b 5687f4ff` touches runtime.rs, buffer_edit.rs and
purecopy.rs only: nothing under tests/, tools/ or .github/.  The added
lines contain no `allow(`, `expect(`, `static`, thread-local, OnceLock,
attribute or process launch.  The only added `unsafe` is the existing
`Value::from_word` under the "SAFETY: as above" note.  No test or
assertion changes, and nothing goes to GNU's binary.  The new form is
the runtime's existing `native_bare_symbol` and the interpreter's
existing lookups: no new mechanism, and no C-to-Lisp-boundary change.
Commit messages: author and committer Ray, no attribution, no body line
over 72.  The gate-profile library tests on the change, 234 passed
(f2b/lib.log), ran on the uncommitted tree; r466b on 5687f4ff is the
confirmation.

Nothing new outside the round.
