# Round 457: the D4 plan's stage S8, static entries, gated by its prototype (M2, D4)

Worktree /home/user/emaxx-r457, branch wip/r457, from 15bc0c85 (round
456's code, handover and CI note).  Plan: docs/plans/d4-native-subrs.md
§1, §2 (2.3's static entries), §3.1, S1-S7 (rounds 374, 377, 454, 455,
456), S8, §4.  GNU: /home/user/emacs (636f166c).  Base release: bin/r456
copied to bin/b457 (a directory name as long as r457's).  Scratch:
scratch/r457/.

## First: the plan's gate, the prototype

### What the general fixed entry reads today

Round 455's `call_fixed_subr<N>(INDEX, [args])', inlined into each of
the 1,291 general fixed wrappers of the Linux table: the subr at the
constant index, its `full_arity_entry' word (NativeSubr, abi.rs; 0
until the subr's first full-arity call through `invoke_subr' records
it from `resolved_direct_admitting', 1 when there is none), a test of
the word, then `invoke_direct_subr''s body: ACTIVE_CALL and its null
test, the interpreter and environment, the call through the word, the
Result.  The word is learned at run time; the entry it holds is a pure
function of the subr's name and of constant tables
(NameFacts::ordinary_direct: dispatch.rs's hand list, else, for a name
that is no file-name-handler operation, the first module whose
`handles' matches, that module's LIFTED_PRIMITIVES).

GNU (comp.c 865, freloc_check_fill): the freloc slot holds
`subr->function.a0', the C function's address, fixed when the DEFUN's
static Lisp_Subr is initialized; native code calls through it, with
nothing between the call and the body.

### The prototype

Scratch only (scratch/r457/proto_apply.py on a copy of the branch's code,
`git archive HEAD' of src, tools, tests, compat, bench and the manifests,
in scratch/r457/proto): five general fixed wrappers of the Linux table
given a constant entry, the subr's DirectPrimitive named by path and
called at once by `call_fixed_entry(ENTRY, [args])', a helper beside
`call_fixed_subr' that is `invoke_direct_subr(direct, &arguments)'
(the word's call, without the word):

- `symbol-name' (1313): misc_keymaps::direct_symbol_name (the hand list);
- `symbol-plist' (1314): misc's lifted arm;
- `delq' (1177): collections' lifted arm;
- `assoc' (1180): lists' lifted arm;
- `char-table-p' (1338): collections' lifted arm, the subr whose body is
  small enough to inline (`need_args', the kind's test, t or nil).

A lifted arm is a `fn lifted' inside a block of its module's const
LIFTED_PRIMITIVES, so it has no path of its own: the prototype found it
in the module's table by a const fn (a name compared byte by byte),
which gives the same function pointer as a constant.  Built with
scratch/r457/protobuild.sh into the worktree's own target directory
(CARGO_TARGET_DIR, no second full build: only the crate's own five
build directories were new, removed after with the copy), release
profile, -j2, 3m57s, image built, bin/p457.

Probes (unit.py 100000/300000, scratch/r457/nprobes.sh, work
directories of one length; GNU under ulimit -v 3000000 and timeout 60
a valgrind run, scratch/r457/unitg.py; `char-table-p''s probe new,
scratch/r457/probes/native-char-table-p.el, native-vectorp.el's shape):

| probe | base (b457) | prototype (p457) | GNU | saved |
|---|---|---|---|---|
| native-base (the loop) | 51.1 | 51.1 | 50.0 | 0 |
| native-symbol-name | 91.2 | 86.1 | 58.0 | 5.1 |
| native-plist (`symbol-plist') | 103.2 | 84.2 | 58.0 | 19.0 |
| native-delq | 200.1 | 186.2 | 151.0 | 13.9 |
| native-assoc | 253.2 | 231.2 | 167.0 | 22.0 |
| native-char-table-p (new) | 88.1 | 61.1 | 58.0 | 27.0 |

A call, less the loop (51.1; GNU 50.0), base to prototype (GNU):
`symbol-name' 40.1 to 35.0 (8.0); `symbol-plist' 52.1 to 33.1 (8.0);
`delq' 149.0 to 135.1 (101.0); `assoc' 202.1 to 180.1 (117.0);
`char-table-p' 37.0 to 10.0 (8.0).  The five save 17.4 instructions a
call on average, far over the gate's 5: the stage is built.

What inlined (objdump of the five wrappers, scratch/r457/dis-b457.txt
and dis-p457.txt):

- `symbol-name': the body stays out of line, `call
  direct_symbol_name' a direct call.  The wrapper is 14 on the taken
  path against 19: the word's load, compare and branch (3) are gone,
  and with the callee known LLVM sees that it does not read its
  environment parameter, so the environment's load goes (1), and the
  Result is read from the registers as returned (1).  5.1 saved: the
  plan's "3 fewer where a body stays out of line", and 2 more.
- `symbol-plist': the lifted arm inlined into the wrapper; no array
  (the argument is passed in a register), `need_args' and the slice
  folded, checked_symbol_identity called out of line, the plist read
  from the symbol in the wrapper (`mov 0x20(%rdx),%rax').  19.0 saved.
- `delq': the arm inlined; delete_from_list called directly with the
  two words in registers and the comparison a constant (`xor
  %ecx,%ecx'), no array.  13.9 saved.
- `assoc': the arm inlined; direct_assoc_family called with its
  three-word array built in the wrapper (the arm's own array; the
  wrapper's is gone).  22.0 saved.
- `char-table-p': wholly inlined; the wrapper tests ACTIVE_CALL (kept:
  `invoke_direct_subr''s abort when there is no active call), the tag,
  the header's pseudovector bits and the type, and returns t or nil
  from a table: 8 instructions for a symbol argument, no call, no
  frame.  27.0 saved; 61.1 against GNU's 58.0.

Inlining is the optimizer's choice (the plan's risk); with fat LTO and
one codegen unit the arms inlined wherever the body is an arm calling
one helper, and a hand-written `direct_*' function of some size did
not.

(The raw files of the prototype's three runs, np-base.txt, np-prot.txt
and np-gnux.txt, were deleted by a slip of mine before the stage's runs
reused the names; the figures above were copied from them when made.)

## Tests first (guards; neither shows a fault)

### tests/cli_parity.rs native_calls_of_general_subrs_reach_their_defuns_bodies (a3cb8640)

Sixteen subrs whose general entries become constants, each called from
a natively compiled function with no handler of its own (round 456's
finding: a call inside a function with a condition-case goes through
`funcall', comp.el skipping forward propagation there), the condition
caught by the native caller `zz-catch': data.c's Fadd1 (3610),
Fchar_table_p (432), Fstring_to_number (3056), Fash (3520); fns.c's
Fmemql (1927), Felt (1856), Freverse (2291); editfns.c's Fchar_after
(1038), Fchar_equal (4336), Finsert (1354, MANY); search.c's
Fmatch_beginning (2813); alloc.c's Fmake_string (2331), Fbool_vector
(2446, MANY); fileio.c's Ffile_name_nondirectory (535) and
Fdirectory_file_name (728), whose constant is None (a file-name
operation: the general call out of line); eval.c's Frun_hook_with_args
(2805, MANY), whose hook collects.  Bodies of the hand list (1+, memql,
elt, char-after, match-beginning, insert) and lifted arms (the rest).
62 rows: answers, wrong-type and range conditions, a bignum, a float, a
marker, `case-fold-search' bound.  GNU (under ulimit -v 3000000 and
timeout 60, scratch/r457/cli/gnu.out) and the base release (base.out)
print the same 62 lines.  Callgrind's call tree of the base running the
program (scratch/r457/cli/tree.txt) shows each zz- function calling its
subr's wrapper itself (`1+' three calls of four rows: comp.c inlines a
fixnum's add1).  Two of the first draft's subrs were replaced: `setcar'
(comp.c emits it inline, emit_setcar, no wrapper call) and `(insert)'
with no argument (the byte compiler makes it nil).  Passes on the base
code, gate profile, plain and EMAXX_GC_VERIFY=1.

### The agreement test (in the stage's commit, 757d33d0)

lisp::native_comp::abi::tests::each_subr_s_constant_entry_is_the_one_its_facts_resolve:
for each of the 1,455 subrs of the Linux table, `subr_entry(name)'
against `subr.facts().ordinary_direct()' (the body the `direct' word
holds once resolved), compared with std::ptr::fn_addr_eq: 1,388 the
same function, 67 none on both sides (the 21 special forms, 45
fileio.c and process operations of the handler table, and
`frame-windows-min-size', which no module dispatches), no
disagreement.  Names of each class asserted, and the Linux counts.  It
cannot come before the stage's commit: it tests the const fn the stage
adds, which unused would fail clippy's dead-code lint.  It passed at
its first run (the plan's risk, "the facts pick the first module whose
`handles' matches, the constant the first table that has the name",
does not occur in today's modules), plain and EMAXX_GC_VERIFY=1.

## The stage (757d33d0)

- dispatch.rs: the hand list is a table of constants, DIRECT_PRIMITIVES
  (the same 74 pairs in the same order; `direct_primitive' reads it);
  `same_name'/`same_bytes'/`entry_named', const byte comparisons;
  LIFTED_TABLES, each module's LIFTED_PRIMITIVES in dispatch order, from
  define_dispatch_modules!; `pub(crate) const fn subr_entry(name) ->
  Option<DirectPrimitive>': the hand list's, else None for a
  file-name-handler operation, else the first module table that names
  it, which is NameFacts::ordinary_direct's rule for every name of the
  table (the test above).
- system.rs: the file-name-handler operations are a table of constants,
  FILE_NAME_HANDLER_OPERATIONS (the match's nine groups with their
  comments, the same 71 names, each group's specification unchanged;
  `file_name_handler_operation' reads it); `is_file_name_handler_operation',
  const.
- runtime.rs: `call_fixed_subr(INDEX, ENTRY, [args])' and
  `call_many_subr(INDEX, MIN, ENTRY, nargs, args)': ENTRY Some is
  `invoke_direct_subr' at once (for MANY with a count of at least MIN
  and a vector), None is `invoke_subr' / `invoke_subr_many' out of line,
  as before for a subr with no direct entry.  No word is read.  The
  debug assertions of the removed accessors move into the helpers (the
  count is the subr's maximum; the subr is MANY with MIN its minimum).
- abi.rs: `whole_arity_entry' and `resolved_many_entry' removed (no
  reader left); the `full_arity_entry' field's comment says that only
  `invoke_subr' reads it now.
- The generator: the general fixed and MANY wrappers hold `const ENTRY:
  Option<DirectPrimitive> = subr_entry("NAME");' (the name as the
  table's `c"..."' gives it, by {:?}); the file imports DirectPrimitive
  and subr_entry.  No selection changes, so the scanned span of the
  generator is the same; the helpers hold no string literal and keep
  names the native-dispatch scan does not match (`call_fixed_subr(',
  `call_many_subr(', `subr_entry(').
- Tables: the base generator reproduced both base tables byte for byte;
  the new one regenerated Linux by CI's recipe (rustc --edition 2024 -O;
  the tool on ../emacs/src ../emacs/src/emacs; rustfmt --edition 2024)
  and re-emitted Darwin from the committed file; re-emitting either new
  table writes the same bytes, and the raw output is rustfmt-stable in
  its imports' order.  Linux: 1,291 fixed and 53 MANY wrappers changed
  (1,344 constants); Darwin 1,281 and 53 (1,334).

Why it is neutral: for a general subr (kind Other, every one of them
since round 454) the word the old helper read held, once recorded,
exactly `facts().ordinary_direct()' (`resolved_direct_admitting' of the
`direct' word, which `direct_entry_slow' sets from it), and the test
shows the constant is that function for every subr; before the word
was recorded the call went through `invoke_subr' to the same function.
A subr with no entry went to `invoke_subr' / `invoke_subr_many' and
still does, three instructions sooner.

The tests of rounds 455 and 456 asserted what the words did: that the
calls recorded the full-arity word, and that a MANY entry's first call
resolved the `direct' word.  Their calls now take the constant and
touch neither word, so the assertions now say that: the full-arity word
stays unknown after the calls and the constant is the subr's direct
entry (fn_addr_eq); the MANY word is resolved by a first call only when
it is below the minimum (out of line, funcall_subr's `NativeSubr::call');
each subr's constant is its direct entry.  Each can fail (a wrapper
going back through `invoke_subr' records the word).

The lazy words stay this round; they wait for S10.  What still reads
them: the `direct' word -- eval_sub's subr call (eval/core.rs 682 and
841, `descriptor().direct_entry()'), `NativeSubr::call' (funcall_subr,
reached from the native runtime's `invoke_subr_entry'), and
`invoke_other_subr' (`resolved_direct_admitting') on `invoke_subr''s
path; the `full_arity_entry' word -- `invoke_subr''s first branch,
which the 21 UNEVALLED wrappers, the general wrappers whose constant
is None, `invoke_subr_many''s out-of-line cases (the MANY wrappers'
and the arithmetic and comparison drivers') and the slow paths of the
entries of their own (slow_unary_subr, the indexed entries) reach.
Removing them needs the subr itself to carry the constant
(`NativeSubr::new' taking `subr_entry' of its name, 1,455 more constant
evaluations) and `invoke_subr''s branches reworked with the kind
cascade: the plan's S10.

## Measurements

Release builds: bin/b457 (bin/r456 copied: round 456's release, the
base) and bin/r457 (scratch/r457/relbuild2.sh, relbuild.sh with -j2,
of 757d33d0 with 7ad7daef's change, committed unchanged but for a
comment).  The stage alone was built first (bin/s457, removed after;
its native probes equal r457's within 0.3).  Install directories of
one length (b457, r457); probes.sh labels b457 and r457; the native
probes by scratch/r457/nprobes.sh (unit.py 100000/300000, work
directories scratch/r457/w-LABEL, labels base, head, gnux of four
characters); GNU through scratch/r457/unitg.py (unit.py with each
valgrind run under `timeout 60'), under `ulimit -v 3000000'; each
program native-compiles its function in the measured process on both
sides.

### The native probes (instructions an iteration; native-mapcar and
native-maphash: ten calls of the callee)

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-window (three accessors) | 282.1 | 243.1 | 144.0 | -39.0 |
| native-char-table-p (new, scratch) | 88.1 | 61.2 | 58.0 | -26.9 |
| native-assoc | 253.1 | 231.2 | 167.0 | -21.9 |
| native-plist (`symbol-plist') | 103.2 | 84.1 | 58.0 | -19.1 |
| native-funcall-subr (`funcall' of `symbol-plist') | 269.1 | 250.2 | 209.0 | -18.9 |
| native-concat (MANY) | 940.8 | 924.7 | 1080.0 | -16.1 |
| native-delq | 200.1 | 186.1 | 151.0 | -14.0 |
| native-logand (MANY) | 156.2 | 150.2 | 147.0 | -6.0 |
| native-quo (MANY) | 238.1 | 232.1 | 158.0 | -6.0 |
| native-symbol-name | 91.2 | 86.2 | 58.0 | -5.0 |
| native-mapcar (10 elements) | 5088.0 | 5087.3 | 5777.6 | -0.7 |
| native-base (the loop) | 51.1 | 51.1 | 50.0 | 0 |
| native-subr (`bufferp', `<') | 76.1 | 76.2 | 73.0 | +0.1 |
| native-vectorp | 71.2 | 71.1 | 58.0 | -0.1 |
| native-recordp | 59.2 | 59.1 | 58.0 | -0.1 |
| native-symbol-with-pos-p | 59.2 | 59.2 | 58.0 | 0 |
| native-bare-symbol | 64.2 | 64.1 | 60.0 | -0.1 |
| native-keywordp | 93.1 | 93.1 | 64.0 | 0 |
| native-nth | 58.1 | 58.1 | 57.0 | 0 |
| native-nth-var | 82.2 | 82.1 | 101.0 | -0.1 |
| native-point | 70.2 | 70.1 | 57.0 | -0.1 |
| native-purecopy | 85.1 | 85.1 | 57.0 | 0 |
| native-current-buffer | 60.1 | 60.1 | 56.0 | 0 |
| native-plus | 86.1 | 86.2 | 151.0 | +0.1 |
| native-minus | 86.1 | 86.1 | 152.0 | 0 |
| native-max | 83.2 | 83.1 | 185.0 | -0.1 |
| native-min | 83.1 | 83.1 | 182.0 | 0 |
| native-member | 175.1 | 175.1 | 160.0 | 0 |
| native-boundp | 135.1 | 135.2 | 73.0 | +0.1 |
| native-default-boundp | 137.1 | 137.2 | 77.0 | +0.1 |
| native-default-value | 130.1 | 130.1 | 76.0 | 0 |
| native-local-variable-p | 137.1 | 137.2 | 78.0 | +0.1 |
| native-set-default | 133.1 | 133.2 | 150.0 | +0.1 |
| native-maphash (10 entries) | 4222.2 | 4222.1 | 3188.0 | -0.1 |
| native-cons | 88.0 | 87.9 | 401.1 | -0.1 |
| native-eqlsign | 82.2 | 82.1 | 140.0 | -0.1 |
| native-geq | 83.1 | 83.1 | 81.0 | 0 |
| native-apply | 642.1 | 642.2 | 545.0 | +0.1 |
| native-funcall | 384.2 | 384.1 | 316.0 | -0.1 |
| native-funcall-native | 205.1 | 205.2 | 207.0 | +0.1 |

The plan's expectations: `symbol-name' 70 to 85, here 86.2 (the body,
direct_symbol_name, stays out of line: 5 fewer, the plan's 3 and the
environment's load and a register move); 15 to 25 fewer where the body
inlines: `symbol-plist' 19.1, `assoc' 21.9, `delq' 14.0 (its arm
inlined, delete_from_list called with the words in registers),
`char-table-p' 26.9 (wholly inlined, 61.2 against GNU's 58.0), each
window accessor 13.0, `funcall' of `symbol-plist' 18.9 (its target is
the wrapper).  A general MANY call is 6 fewer (the word, 3; the
environment's load; two alignment no-ops), `concat' 16 (its arm
inlined).  The entries of rounds 374, 377, 454, 455 and 456 and the
guards are unchanged within 0.1 (native-mapcar -0.7).  The five
prototype wrappers are the same instructions in the head as in the
prototype (objdump, addresses aside).

### The common probes (probes.sh, instructions a unit)

The base measured twice in this session (b457 (1) before, (2) after
the head's runs); `stage' is bin/s457, before 7ad7daef.

| probe | b457 (1) | b457 (2) | stage | r457 | r457 - b457 (2) |
|---|---|---|---|---|---|
| native-funcall | 422.1 | 422.2 | 422.1 | 422.2 | 0 |
| native-apply | 422.1 | 422.2 | 422.1 | 422.1 | -0.1 |
| native-mapcar | 3097.9 | 3097.9 | 3057.4 | 3057.5 | -40.4 |
| mapcar-bc | 33595.9 | 33598.0 | 33594.5 | 33592.5 | -5.5 |
| interp-ignore | 2960.9 | 2961.0 | 2961.1 | 2961.1 | +0.1 |
| lex-rec | 44526.7 | 44527.8 | 44464.8 | 44465.7 | -62.1 |
| dyn-rec | 29637.3 | 29637.2 | 29636.4 | 29637.0 | -0.2 |
| apply-11 | 1259.6 | 1259.7 | 1259.7 | 1259.6 | -0.1 |
| callint | 1171523.7 | 1171514.3 | 1168099.7 | 1168045.2 | -3469.1 |
| callint-p | 16366.5 | 16368.1 | 16375.8 | 16370.3 | +2.2 |
| string-match | 2566.6 | 2566.6 | 2566.7 | 2566.7 | +0.1 |
| killall | 33822.0 | 33821.5 | 33821.9 | 33821.5 | 0 |
| replace-match | 30262.4 | 30263.6 | 30269.3 | 30270.6 | +7.0 |
| upcase-unibyte | 6832.4 | 6832.3 | 6831.9 | 6832.1 | -0.2 |
| startup | 112006912 | 112004093 | 111824651 | 111826839 | -177254 |

native-mapcar (`mapcar' of `1+', a general fixed subr whose constant
is the hand list's direct_add1) 5 fewer an element.

**callint-p.**  The stage's build was +9.3 here; by function (fn.py
2000/6000) +9.4 at PAD min and +8.6 at 1000: `push_backtrace_frame'
(#[inline], one caller left out of line, call_interactively_bound) had
gone out of line, 55.0 against 41.0 fewer in the caller; the
optimizer's choice, the function and its caller unchanged by the
stage.  7ad7daef makes it #[inline(always)].  The head: +2.2 here; by
function -3.4 at PAD min, +3.6 at 1000 and +2.8 in a work directory as
long as probes.sh's (scratch/probes-fnci): in each,
call_interactively_bound +7.0 (its own code, the same calls, with
different register assignment and stack spills), memcmp -6.1 to -12.0,
and the conservative scan +1.3 to +2.5 (live_small_vector_holding,
mem_find).  Not shown to be layout: call_interactively_bound rises 7
in every environment, its source and callees untouched by the round.
**Open for the landing side** (0.2 over the limit in probes.sh's
directory, 1.6 over in fn.py's PAD 1000).

**replace-match.**  +7.0 here (+6.9 in the first pair of runs); by
function (fn.py, the head) -0.8 at PAD min and -1.9 at 1000 (-1.9 and
-2.7 for the stage): no function rises; the probe runs no native code.
Placement, as rounds 454 and 455 found for it.

### Compile time

`cargo check' of the crate, not incremental (CARGO_INCREMENTAL=0, the
crate touched), base (a copy of 15bc0c85 in scratch, the worktree's
target directory reused) and head alternately: base 40.0, 37.2, 38.0,
43.4, 38.1 s; the head with the first scan (a `same_name' call a pair)
54.1, 53.8, 54.0 s; with the scan the commit has (two calls a pair,
the bytes compared only for a name of the same length) 46.4, 47.9,
50.1, 48.1 s.  Short-circuiting the lifted tables' scan gave 41.9 s and
the whole of `subr_entry' 39.2 s: the 1,344 constant evaluations cost
about 8 to 10 s of the front end's 38 to 43 (the lifted tables about
6, the hand list and the operations about 3).  Release builds of the
two, back to back: base 3m46s, head 3m49s (relbuild2.sh's earlier
builds: base 4m34s at round 456, the stage 4m24s, the head 3m47s; this
host's wall times vary by more than the difference).

### Code size

The release binary's .text: 10,094,312 bytes (b457) to 10,064,104
(r457), -30,208 (-0.30%); `size''s text 13,639,245 to 13,611,921; the
file 15,739,472 to 15,699,160.  A wrapper no longer loads, tests and
calls through a word, and an inlined arm's body costs less than the
general call's code around an indirect call.

## Checks

- cargo fmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings clean on the stage (twice) and on
  7ad7daef's code (its comment changed after, rustfmt clean).
- Library tests (gate profile): the agreement test, the two adapted
  tests, generated_native_subr_tables_give_a_shared_name_the_same_entry,
  native_comp_fast_paths_are_audited_against_gnu_c and
  word_level_entries_agree_with_their_primitives pass on the stage; the
  first three also under EMAXX_GC_VERIFY=1.  Every test matching
  `native': 437 passed, 1 failed, primitives'
  dump_emacs_portable_restores_context_and_reports_native_image_limit,
  the known as-root failure (root group CodingSystemHashTable); the
  image it left in the temporary directory (my run's), removed.
  `anti_cheat': 28 passed.  `file_name' (the operations' table): 39
  passed under LANG=C LC_ALL=C, the gate's environment;
  file_names_reach_the_host_through_encode_file_and_return_through_decode_file
  fails with the locale unset, on the base code (built from a scratch
  copy) as on the head, the same answer: round 445's environment
  finding.
- cli_parity (gate, LANG=C LC_ALL=C): the guard plain and
  EMAXX_GC_VERIFY=1 on the base code and on the stage; rounds 455 and
  456's native guards on the stage.
- tools/round_audit.py --base 15bc0c85: 8,906 changed lines (the two
  tables 8,114 of them), tests +2/-0, assertions +12/-5 (R8: the two
  debug assertions moved from abi.rs into the helpers, the three test
  assertions restated above).  **12 hard findings, all H2**: six subr
  names of the table that are also ERT test names (sqlite-load-extension,
  treesit-search-forward, treesit-search-subtree, treesit-node-check,
  object-intervals, bool-vector-count-consecutive), each in a new
  wrapper's `subr_entry("NAME")' of each table.  They are GNU's subr
  names from the oracle's defsubr list, generated, the same names each
  table's `NativeSubr::new(c"NAME", ...)' line already holds; the
  brief's design puts the name in every general wrapper, and no
  spelling of a wrapper's constant avoids the name (a constant cannot
  read the table, a static with atomics).  To be judged by the landing
  side; nothing is keyed on a test.
- Census (Linux table, 1,455 subrs): direct targets 67, indexed entries
  13, comparison drivers 5, arithmetic drivers 4, cons 1, fixed
  wrappers with a constant entry 1,291 (1,245 a function, 46 None: the
  45 file-name operations and frame-windows-min-size), MANY wrappers
  with one 53 (all a function), UNEVALLED wrappers calling `invoke_subr'
  21; words read by a general wrapper 0 (1,344 before).  Darwin: 1,281
  and 53 constants.

## Status (end of round)

Commits on wip/r457 (pushed):
- a3cb8640 "Test: native calls of general subrs reach their DEFUNs'
  bodies" (the cli_parity guard; GNU and the base agree);
- 757d33d0 "comp.c: a general entry calls its subr's body as a constant
  of its name" (the stage, the agreement test, both tables);
- 7ad7daef "eval.c: a retained backtrace frame's push is inlined in its
  callers" (callint-p; its message's "3.4 below the base" is fn.py's PAD
  min alone: +2.2 in probes.sh's directory, above).

S8 is complete as the brief states it but for the lazy words, which
wait for S10 (above), and callint-p, open.  Left of D4: S9 (`delq' and
`assoc''s bodies, 135 and 180 a call against GNU's 101 and 117), S10
(the cascade and the lazy words; `NativeSubr::new' to carry the
constant).  No handover entry written (not asked).

Found, not this round's:
- `frame-windows-min-size', a subr of the pinned table, is dispatched
  by no module (its facts have no entry and no module; window.el
  defines the function in Lisp, test_support.rs 306); not checked
  against GNU's frame.c.
- file_names_reach_the_host_through_encode_file_and_return_through_decode_file
  fails with LANG and LC_ALL unset on base and head alike (GNU prints
  the `charset' property under that locale): round 445's finding,
  passes under the gate's LANG=C.

## Second pass (the coordinator's two fixes)

### 1. The H2 findings removed: a subr's name written once (2a4a7c81)

The 12 H2 findings were the six subr names that are also ERT test names
(sqlite-load-extension, treesit-search-forward, treesit-search-subtree,
treesit-node-check, object-intervals, bool-vector-count-consecutive)
in 757d33d0's new `subr_entry("NAME")' lines.  The form taken is the
coordinator's: each table defines its subrs once, as
`const SUBR_DEFINITIONS: &[SubrDefinition; N] = &[SubrDefinition::new(
c"NAME", MIN, MAX, ENTRY as *const c_void, INDEX), ...]' (abi.rs's
SubrDefinition: name, minimum, maximum, entry address, index; Copy, no
interior mutability, so clippy's declare_interior_mutable_const has
nothing to flag; a reference to the array, so no copy of it in each
constant's evaluation); `pub(crate) static NATIVE_SUBRS: [NativeSubr;
N] = native_subr_table(SUBR_DEFINITIONS)', a const fn filling an array
of MaybeUninit with NativeSubr::new of each definition (the layout,
GNU's Lisp_Subr prefix, unchanged, and NativeSubr::new still the one
constructor); each general entry's `const ENTRY = SUBR_DEFINITIONS[
INDEX].entry()', `subr_entry' of the definition's name (CStr to str as
NativeSubr::new does).  Every `c"NAME",' line of both tables is
unchanged (diff context; the only `c"' lines in the diff are 757d33d0's
removed ENTRY lines).  The generator emits the form and --reemit reads
it; Linux regenerated from GNU's build by CI's recipe (the committed
file is the formatted output byte for byte, and the raw output's
imports are in rustfmt's order); Darwin converted (its committed text
with the constructor's name and the array's type renamed, in scratch)
and re-emitted; re-emitting either writes the same bytes.  The tables'
text test reads the definitions and leaves `[INDEX]' out of a body as
it left `(INDEX,'.  The release binary's .text is 10,064,104 bytes
before and after (the table is made at compile time either way).

round_audit --base 15bc0c85: **0 hard findings**; 14,805 changed lines,
tests +2/-0, assertions +12/-5 (R8 as before).  R4 lists the
NATIVE_SUBRS line (the same static, its initializer now the const fn)
and SubrDefinition's `name: &'static CStr' field twice (the pattern
read case-blind: "static std:").

Compile time (`cargo check', not incremental, alternately): base 38.4,
37.1, 37.4 s; head 45.3, 42.7, 45.1 s: about 6 s more, the 1,344
evaluations of `subr_entry'.

Checks on 2a4a7c81: fmt clean; clippy --all-targets --all-features -D
warnings clean (first try); the stage's eight table and entry tests
pass, the agreement test and the two entry tests also under
EMAXX_GC_VERIFY=1; `native' 437 passed, 1 failed (the known as-root
dump test, root group CodingSystemHashTable; its image in
the temporary directory, my run's, removed); `anti_cheat' 28
passed; cli_parity (LANG=C LC_ALL=C): the guard plain and
EMAXX_GC_VERIFY=1, rounds 455 and 456's guards plain, all pass.

### 2. callint-p: not fixed

What was tried.  With 2a4a7c81 and `#[inline]' restored on
`push_backtrace_frame' (the base's code), the release build still has
one out-of-line copy, called from call_interactively_bound alone (its
other callers, `read''s frame and the redisplay hook's, inline it).
Why the stage moved it: not found.  rustc's -Cremark=inline and
-Cremark=all on the binary's fat-LTO step (the lib built plain) give
no inliner remark at all, only codegen size remarks (the out-of-line
copy is 90 machine instructions after coalescing); the lib's own
pre-link pipeline was not examined.  The likely mechanism, not shown:
a local function with one remaining caller gets the inliner's
last-call bonus only if its other callers were processed first, and
the stage's 1,344 entries (whose arms now inline into them) change the
call graph's order.  #[inline(always)] (7ad7daef) inlines it early,
before the passes that inlined it in the base, and the caller's
register assignment differs.  Not tried: replacing the copy
`push_backtrace_frame' makes of call-interactively's frame vector
(`push_backtrace_frame_with_evald' would take the vector itself), a
change of the count, not a restoration of the base's code.

Figures on 2a4a7c81 with 7ad7daef (this session; b457 measured again):

| | probes.sh | fn.py PAD min | fn.py PAD 1000 |
|---|---|---|---|
| callint-p, head - base | +3.7 | +3.6 | +3.3 |
| call_interactively_bound | | +7.0 | +7.0 |
| memcmp | | -6.1 | -6.2 |
| live_small_vector_holding | | +1.4 | +1.6 |
| mem_find | | +0.4 | +0.5 |

(7ad7daef's "3.4 below the base" was one PAD-min run whose memcmp fell
12.0; repeated, it falls 6.1.)  The rest of probes.sh, head - base:
native-mapcar -40.4, mapcar-bc -8.3, lex-rec -62.4, callint -3,471.2,
replace-match +7.1 (by function -0.8 and -1.9: placement, above),
every other within 0.4, startup 178,686 lower.  The native probes equal
the table above within 0.3.

## Status (end of the second pass)

Commits on wip/r457 (pushed): a3cb8640, 757d33d0, 7ad7daef (above) and
2a4a7c81 "comp.c: a subr's name is written once, in its static's
definition".  S8's stage is complete with no hard audit finding; the
lazy words wait for S10; **callint-p is open**: +3.7 in probes.sh's
environment, +3.6 and +3.3 by function, call_interactively_bound +7.0
in each, cause not found.  Left of D4: callint-p, S9, S10.

## Third pass: call-interactively's frame recorded as GNU records it

GNU: callint.c's Fcall_interactively ends with `Ffuncall (nargs, args)'
(788), args[0] funcall-interactively, args[1] the command; eval.c's
Ffuncall records the frame `record_in_backtrace (args[0], &args[1],
nargs - 1)' (3086), borrowing the caller's array.  Emaxx built
`frame_args' and recorded it with `push_backtrace_frame', which copies
it again (`args.to_vec()') into a frame owning its arguments (a detail
allocated, the vector kept and released at the pop), and popped the
frame after `with_values'' closure returned, the vector already gone.

### The guard first (0daa1b34)

cli_parity an_interactively_called_command_sees_its_funcall_interactively_frame
(scratch/r457/cli/interactive-frames.el): from inside commands called
interactively, interpreted and byte-compiled (`p' with and without a
prefix argument), after a `garbage-collect' inside the command:
`called-interactively-p' 'any and 'interactive, the funcall-interactively
frame through `mapbacktrace', `backtrace-frame' 0 and 1 relative to the
command; the command called directly; the frame seen from a throw out of
a command, from an error, and from the debugger entered by
`debug-on-error' with `debug-on-signal' (a `debugger' function that
records the frame), with the backtrace's depth equal before and after
each.  Seven rows; GNU (ulimit -v 3000000, timeout 60) and the base
print the same; passes on the base code plain and EMAXX_GC_VERIFY=1.  No
earlier cli_parity test read a backtrace from inside an interactively
called command.

### The change (defa18b8)

`push_backtrace_frame_borrowed' over `frame_args', and the pop moved
into the closure, after the command's call and before the vector goes:
the frame's whole life is inside the vector's scope on every exit.  A
signal or throw passing through comes back from `call_function_value'
as an error (native code's nonlocal exits land in the native call's own
escape buffer, which returns the error to its Rust caller; no longjmp
crosses this frame; a Rust panic ends the process), so the pop runs on
Ok and on Err alike.

The collector: Interpreter's root marking walks every backtrace frame
(eval.rs 6810-6814): `mark(&frame.function)' and each of
`frame.lisp_values()', which reads the frame's argument words through
its pointer whether the frame owns them or borrows them (only native
frames' words are skipped, and this one is not native): GNU's
mark_specpdl marking backtrace args.  So `frame_args'' values are marked
as the frame's; each is also held elsewhere: the command (`call_target')
by the caller's argument slice or `func', a local of this frame, and
the rest by CallintArgs, whose values sit in stack cells the stack scan
reads or in a RootedVec, a registered root.  The collector does not
move objects (mark and sweep; the sweeps free in place), so the words
stay valid.

### The inline (a76d294d)

With the frame borrowed, call_interactively_bound no longer calls
`push_backtrace_frame'.  The base's `#[inline]' and comment are back
(7ad7daef's change replaced, not amended); the release build has no
out-of-line copy of it: the `read' frame and the redisplay hook's
callers inline it.

### Measured (bin/r457 of a76d294d's tree; b457 again)

callint-p, by function (fn.py 2000/6000): -246.9 at PAD min, -246.4 at
1000: Backtrace::truncate -72.0 (the owned frame's release),
Backtrace::own_lisp_values -67.0, the allocator -25.0 and -15.0,
truncate_backtrace_frames_to -23.0, memcpy -11.0, and
**call_interactively_bound itself 397.0 against the base's 424.0
(-27.0)**: its work is no longer the same (no vector copy, no owned
frame), so the 7 instructions of register assignment found in the
second pass are not a like-for-like figure any more and are not shown
to be gone; the probe is far under the limit because the work is less,
not because a layout was restored.

probes.sh (instructions a unit, b457 / r457 / difference):
native-funcall 422.1 / 422.1 / 0; native-apply 422.1 / 422.2 / +0.1;
native-mapcar 3097.9 / 3057.4 / -40.5; mapcar-bc 33598.9 / 33598.0 /
-0.9; interp-ignore 2960.9 / 2961.1 / +0.2; lex-rec 44527.1 / 44465.2 /
-61.9; dyn-rec 29637.2 / 29636.9 / -0.3; apply-11 1259.6 / 1259.6 / 0;
callint 1171520.5 / 1166795.3 / -4725.2; callint-p 16367.7 / 16121.7 /
-246.0; string-match 2566.7 / 2566.7 / 0; killall 33821.2 / 33821.0 /
-0.2; replace-match 30263.6 / 30269.8 / +6.2; upcase-unibyte 6832.3 /
6832.0 / -0.3; startup 112004680 / 111820728 / -183952.

Checks: fmt clean; clippy --all-targets --all-features -D warnings
clean; round_audit --base 15bc0c85 0 hard findings (14,877 changed
lines, tests +3/-0, assertions +13/-5); library tests matching
`called_interactively', `backtrace' or `interactive': 58 passed, plain
and EMAXX_GC_VERIFY=1; `native' 437 passed, 1 failed (the known as-root
dump test; its image in the temporary directory, mine, removed);
`anti_cheat' 28 passed; cli_parity (LANG=C): the interactive-frame
guard and the native guards of rounds 455, 456 and 457 pass, the first
two also EMAXX_GC_VERIFY=1, and every cli_parity test matching
`interactive' (7) passes.

replace-match by function on this binary: -2.9 at PAD min, -1.8 at
1000, no function rising (mem_find -0.8, the scan's closure -0.6):
placement, as before.  The native probes equal the second pass's
within 0.3 (symbol-name 86.2, plist 84.1, delq 186.1, assoc 231.1,
char-table-p 61.1, window 243.1, funcall-subr 250.2, concat 924.7,
logand 150.2, quo 232.1; every other within 0.1 of the base,
native-mapcar -0.7).  .text 10,063,880 bytes (base 10,094,312).

## Status (end of the third pass)

Commits on wip/r457 (pushed): a3cb8640, 757d33d0, 7ad7daef, 2a4a7c81,
0daa1b34 "Test: an interactively called command sees its
funcall-interactively frame", defa18b8 "callint.c:
funcall-interactively's frame borrows its arguments", a76d294d "eval.c:
a retained backtrace frame's push is #[inline] again" (replaces
7ad7daef's change).  Every probe is within 2 of the base or below it
but replace-match (+6.2 in probes.sh's directory, -2.9 and -1.8 by
function: placement); round_audit 0 hard findings.  S8 is complete; the
lazy words wait for S10.  Left of D4: S9, S10.

Landing: the gate (gate profile, non-root, on a76d294d) passed: grouped
3,909/0/2, cli_parity 298, the rest as round 456, doctests 9 and 18,
harness 59.  The handover entry (05f82ae7) and round 456's CI note
(f14bb1e8) landed on runtime-performance at f14bb1e8; CI dispatched
(runs 51224399273 and 51224402675).
