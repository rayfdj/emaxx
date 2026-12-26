# Round 467: the D4 stage S17, the walks: `delq', `member' and `assoc', and `delq' and `assoc' in line in their entries (M2, D4)

Worktree /home/user/emaxx-r467, branch wip/r467, base 27cc3628 (round
466's code, the tree of 5687f4ff: /home/user/emaxx-work/bin/b467a).  GNU:
/home/user/emacs at 636f166c.  Scratch: /home/user/emaxx-work/scratch/r467.

## GNU's form

lisp.h EQ (1354-1360): `BASE_EQ ((symbols_with_pos_enabled &&
SYMBOL_WITH_POS_P (x) ? XSYMBOL_WITH_POS_SYM (x) : x), (... y))': the C
flag is tested first; with it clear EQ is BASE_EQ, one compare of the
words.

fns.c Fmember (1899): `if (eq_comparable_value (elt)) return Fmemq (elt,
list);' (eq_comparable_value 1894: SYMBOLP || FIXNUMP), else
FOR_EACH_TAIL with Fequal, CHECK_LIST_END.  Fmemq (1914): FOR_EACH_TAIL,
`EQ (XCAR (tail), elt)', CHECK_LIST_END (tail, list).  Fassq (1960):
FOR_EACH_TAIL, `CONSP (XCAR (tail)) && EQ (XCAR (XCAR (tail)), key)',
CHECK_LIST_END (tail, alist).  Fassoc (2000): `if (eq_comparable_value
(key) && NILP (testfn)) return Fassq (key, alist);', then FOR_EACH_TAIL
skipping non-cons elements, `EQ || !NILP (Fequal)' or `call2 (testfn,
XCAR (car), key)', CHECK_LIST_END.  Fdelq (2075): PREV Qnil, FOR_EACH_TAIL,
`EQ (elt, tem)': at the front `list = XCDR (tail)', elsewhere `Fsetcdr
(prev, XCDR (tail))'; else `prev = tail'; CHECK_LIST_END (tail, list)
against LIST as it then begins.  FOR_EACH_TAIL (lisp.h 5874, 5905-5914):
Brent's tortoise, maybe_quit each time li.q runs out (first at the
second step), circular_list (tail) when the hare meets the tortoise.

## 1. The guard (72abb3b2)

Searched first.  cli_parity: round 458's
`native_byte_compiled_and_interpreted_assoc_and_delq_answer_as_fns_c'
(77 rows; native code with no handler of its own, byte code and the
interpreter only), `native_delq_takes_a_quit_pending_when_its_walk_checks_for_one'
(native, no handler), and native callers with a handler of their own
for a few rows in `native_mapping_member_and_variable_subrs_signal_as_their_defuns'
(member) and `native_fixed_arity_subrs_answer_and_signal_as_their_defuns'
(delq, assoc).  The S0 harness (runtime.rs): FIXED_ENTRY_CALLS has two
`delq' and two `assoc' rows (the entry against the primitive),
READING_ENTRIES compares `member', `memq' and `assq' over the samples
with both settings of the flag, and the own-path rows have three
`member' rows.  Nothing called them through native `funcall', `apply'
or `mapcar'; no symbol with position as `delq''s element with the flag
nil, none in `member''s list, none in `assoc''s list with the flag nil,
no quit on a long list, no TESTFN quitting in the middle of a walk, no
frames at a signal from these subrs.

Added (one test, cli_parity
`native_byte_compiled_and_interpreted_walks_of_delq_member_and_assoc_answer_as_fns_c'):
eight callers (native with no handler and with one, byte code, the
interpreter, a native function native `mapcar' calls with the rest of
the call in dynamic variables, native `funcall' of the symbol and of
the object, native `apply'), 104 rows of `delq', `member', `assoc' (two
and three arguments), `memq', `assq', `rassq' and `rassoc' (each row
printed once when the eight agree, else each), each with the list as
the call left it; 12 rows of a quit pending at the call (four callers:
native with no handler and with one, byte code, interpreter; lists of 3
and of 100), one under `inhibit-quit'; 7 rows of a TESTFN that sets
`quit-flag' at its 20th call in a walk of 100 (the calls made before
the quit); 9 rows of the frames between the debugger and the caller at
a signal from inside each subr (seven callers).  133 lines.

Seen in GNU's answers: native code with a handler of its own calls
`delq' and `assoc' through funcall (a `delq' frame), `member' directly
(no frame); a quit pending at the call is taken inside `delq''s walk
only from native code with no handler (`delq 2 (1 2 3)' leaves (1 3));
the other callers take it before the call.  A first draft's `mapcar'
caller was a closure inside the native function, which `native-compile'
of one function leaves byte code (its frames printed a byte-code
object); the caller is now a native function of its own.

GNU, the base (bin/b467a) and the test's gate build agree, plain and
under EMAXX_GC_VERIFY=1 (cargo test --profile gate --test cli_parity
native_byte_compiled_and_interpreted_walks_of: ok both, 39.8 s and
41.7 s).

## Measuring setup

Base: bin/b467a (round 466's release, the tree of 5687f4ff), used where
it is: its directory name is as long as the heads' (bin/h467X).  Native
probes and scratch probes by scratch/r467/run.sh and keep.py (round
466's, paths changed), 100000 and 300000 iterations, callgrind files
kept (--dump-instr=yes) under scratch/r467/np/cg/LABEL/PROBE; GNU's
binary under ulimit -v 3000000 and timeout 60.  Instruction accounts by
scratch/r467/cgi.py (round 466's).  Scratch probes (scratch/r467/probes,
48, each run on GNU and the base first): `delq', `member' and `assoc'
of each kind of argument the paths send elsewhere or test differently
(symbols with position as element, key and in the list under each
setting of the flag, plain arguments under the flag, matches first,
later and none, non-lists, dotted and circular lists caught by a
native condition-case around a native helper, `assoc''s TESTFN and its
key kinds), and lisp_eq's other callers on a match (byte-compiled
`eq', `memq', `eql', `gethash', `delq', `assoc'; native `memq', `assq').

Base against GNU, instruction by instruction (a call = probe less the
loop, Emaxx's loop 54.0 = the probe's ELN 27 and `<''s entry 27, GNU's
53.0 = ELN 27 and Flss 26):
- `delq' 185.1 (call 131: entry 15, delq 116) against 151.0 (Fdelq
  98).  delq against Fdelq: fixed part (frame, setup, exit) 40 against
  36; a cell 16 against 12 (mov car, cmp, jne, then the flag's first
  link `mov (%rdi)' and the two tag tests `cmpl $5,0x30(%rsp); je; mov;
  and; nop; cmp; jne' where Fdelq has `cmpb globals; je' and its
  register moves), the step 5 against 5; FOR_EACH_TAIL's quit check 8
  against 8, the regrow 10 against 8.  The entry (push, ACTIVE_CALL's
  load, test, je, two argument moves, the interpreter and environment
  loads, an executed padding nop, call, the Result's test and jne, the
  move, pop, ret: 15) against nothing.
- `member' 167.2 (call 113: entry 14, native_memq 99) against 160.0
  (Fmember 22, Fmemq 85).  native_memq against Fmemq: the frame and
  setup 27 against 25; the cell test 21 against 24 (Emaxx: a match is
  `mov; cmp; je', a mismatch adds the flag's read, 6: the spilled
  record, its interpreter, the editor's globals, the symbol table,
  `cmpb', `jne'; GNU: `mov; cmpb; lea; mov; mov; je; cmp; je' a cell);
  the steps 18 against 14 (two executed `nopl' padding nops, the consp
  test's `mov; and; cmp; jne' against `lea; test; jne'); the quit check
  15 against 8 (runtime_maybe_quit reads ACTIVE_CALL from TLS again and
  loads the interpreter and environment: `mov %fs:..; test; je; mov;
  mov; mov' before Fmemq's `cmpq Vquit_flag; je; movzbl
  pending_signals; test; je'); the regrow 9 against 8; the exit 9
  against 9.  The entry 14 against Fmember's 22.
- `assoc' 193.1 (call 138: entry 16, assoc_family 36, assq_family 86)
  against 167.0 (Fassoc 29, Fassq 84).  The entry 16 (as `delq''s with
  three arguments) against nothing; assoc_family 36 against Fassoc 29
  (Emaxx: frame 7 and its exit 9, eq_comparable_value's tag test and
  the unbound marker's `cmp $0x60; setne', TESTFN's `test; sete; test;
  je', the call, the Result's two-register move and an executed nop
  and a jmp; GNU: frame with the stack protector 13, the tag test, the
  TESTFN test, then the frame undone and a tail jump).

## 2. The cell test in GNU's order

### lisp_eq (aea0267c)

lisp_eq (values.rs) compared the words, then both tags, then the flag,
then called `bare_symbols_eq' (out of line, `kind()' of each).  Now:
flag first; clear, BASE_EQ; set, each argument through
`symbol_with_pos_ref' (SYMBOL_WITH_POS_P by tag and header) to its
symbol, in line, then BASE_EQ: lisp.h 1354-1360 line for line.
`bare_symbols_eq' goes (its only caller).  delq and assq_family reach
EQ through values_eq_in_env -> lisp_eq.

Measured (bin/h467a: aea0267c plus native_eq_word in GNU's order, which
was then dropped, below; none of these probes reaches native_eq_word):
native-delq 185.1 -> 177.1 (a cell 16 -> 13: `mov car; mov (%r12); mov
0xef0; cmpb 0x2478; jne; cmp; je' before the step); native-assoc 193.1
-> 189.1 (the probe's elements are not conses, so no EQ runs; the
change is the layout of assq_family's loop).  lisp_eq's other callers
on a matching cell pay the flag's read where they compared once:
byte-compiled `gethash' 435.7 -> 442.7 (hash_table_lookup 64 -> 71:
the flag's read 4, the unwrap's header constants hoisted to the
function's top 3, an executed padding nop 1, less one move), `assoc'
finding its first key 149.1 -> 150.2, `delq' matching at the head (then
two mismatches) 181.1 -> 180.2, byte code's `eq' 124.7 -> 124.7 and
`memq' 129.7 -> 129.7 (the byte-code machine compares the words itself
first), `eql' 278.7 -> 277.7.  Under the flag with plain arguments each
cell pays the flag's read (4) that the base never made for
non-vectorlike words: `delq' of three mismatches 185.1 -> 201.2, of a
match at the head 181.1 -> 204.2, `assoc' (Fassq's walk) 204.1 ->
220.2 and 149.1 -> 157.1.  This is GNU's form's cost on that path (GNU
too reads its flag and unwraps both words each cell when it is set); the
base's form is not cheaper on every path (it is dearer on each
mismatching cell with the flag clear, the walks' common case), so by
round 465's F3 GNU's form is taken, and the flag-set path, which only
the byte compiler's reader binds, is reported here as dearer.  Symbols
with position: `delq' of one as the element under the flag 269.2 ->
222.1, of a list of them 287.1 -> 219.2, flag nil 194.1 -> 177.1;
`assoc' of one as the key under the flag 329.1 -> 256.1; the
non-lists, dotted and circular lists 8 to 24 cheaper; `assoc''s TESTFN
687.1 -> 656.1, string 581.1 -> 575.1, float 761.2 -> 755.2, bignum
1066.7 -> 1070.2 (+3.5: Fequal's path, not lisp_eq's; to be settled by
function at the head).

Text: 13,612,953 -> 13,615,789 (+2,836, the unwrap in line at each of
lisp_eq's call sites, as EQ is in line in GNU's).

### native_memq: GNU's order not taken

native_eq_word (runtime.rs) already tests the flag before the tags:
`left == right', then the flag, then the tags.  GNU's order puts the
flag first; a mismatching cell pays the same instructions either way
and a matching cell pays the flag's read more (6 here: the record is
spilled, then its interpreter, the globals, the symbol table and the
byte).  Built and measured (h467a): `member' of the third element
167.2 -> 171.2, of the first 107.1 -> 114.1, of none 186.1 -> 184.1,
under the flag 179.1 -> 194.1; native `assq' of the first 107.1 ->
113.1.  The member probe would be 4.0 dearer than the base, which the
cost condition does not allow and which is no layout; the base's form
is cheaper on every matching cell and equal on every mismatching one,
so it stays, by name: "native_eq_word compares the words before the
flag".  Making GNU's order free here needs the flag's address read
once a walk (the interpreter pointer, or the flag's cell, held across
the walk's quit check), a change to how native code reads the
interpreter's state, which is past this stage; it is reported.

## 3. `delq' in line in its entry (c4b5dd79)

`direct_native_delq' (runtime.rs), a direct target of the generator
(the table holds the runtime's function, as for `memq'):
invoke_direct_subr of `primitives::delq' (collections.rs, now
pub(crate)).  Without an attribute (bin/h467b) the release build
called `delq' from the new entry and from the arm: the entry was the
general entry's 15 instructions again, the text unchanged.  With
`#[inline(always)]' (bin/h467c) both take it in line; the gate
profile's `cargo test --lib native_comp' passes, 234 tests, abi.rs's
each_subr_carries_the_constant_entry_of_its_name among them
(scratch/r467/lib-c2.log).  The guard program on h467c: GNU's 133
lines, plain and under EMAXX_GC_VERIFY=1.  Text 13,615,789 ->
13,616,405 (+616).

Counts (h467c): native-delq 177.1 -> 166.2 (base 185.1, GNU 151.0);
bc-delq-first (the arm, from byte code) 379.7 -> 375.7; delq under the
flag at the head 204.2 -> 190.1; non-list 2559.7 -> 2543.7, dotted
2626.9 -> 2610.8, circular 2351.3 -> 2334.3; bignum element 177.1 ->
166.1; a match at the head 180.2 -> 169.2.

Left over GNU's (h467c, direct_native_delq 112 against Fdelq 98, the
probe 166.2 against 151.0, its loop 54 against 53), instruction by
instruction from both callgrind files:
- Emaxx only: ACTIVE_CALL's `mov %fs:..; test; je' (3, 5.7's floor);
  two executed padding nops, `nopw' after the TLS load and `nopl' at
  the walk's exit (2, the JCC-erratum alignment of .cargo/config.toml);
  the interpreter's load `mov (%rax),%r15' (1, 5.7's floor) and the
  environment's `mov 0x10(%rax),%rax; mov %rax,0x38(%rsp)' (2: the
  environment is a parameter of the body, for maybe_quit's call, where
  GNU's probably_quit takes none; 1.3 item 1); the flag-set unwrap's
  header constant hoisted and spilled `movabs; add; mov' (3; GCC keeps
  its `movabs' inside the flag-set path); a second spill of PREV at
  each mismatching cell `mov %r13,0x18(%rsp); mov %r13,0x8(%rsp)'
  against GNU's `mov %rbx,%r13; mov %rbp,%rbx' (equal count); the
  loop's `jmp' to the quit check after the third cell (1); the regrow's
  two stores to the stack (2); the exit's `test %r13; je; mov; jmp'
  against `mov; test; jne' (1).
- GNU only: `endbr64' (1); the elt's tag hoisted `lea; and; mov
  %edx,0xc(%rsp)' (3) against Emaxx's `mov; and; mov %rcx,0x40(%rsp)'
  (3, equal).
- Equal: the frame (6 pushes, the stack adjustment, 6 pops, ret), a
  cell's test and step (12 against 12: the flag's read is three loads
  and `cmpb' against GCC's `cmpb; mov; lea; mov' before its `je'), the
  tortoise's step (5 against 5), FOR_EACH_TAIL's quit check (8 against
  8).
Over 5.7's bound (151 + 3 + 0.5 = 154.5) by 11.7.  Of the excess
(15.2): 3 the floor; 2 padding nops; 2 the environment's load and
spill; 3 the hoisted constant; 4 register assignment and layout
(jmp, regrow stores, exit); 1 the loop's.  None of these is an
instruction a further change of this stage removes without a new
form of the body: the environment parameter is 1.3's decision, the
hoisted constant and the stores are LLVM's code for GNU's form, the
nops the build's alignment.

## 4. Fassoc's first line in line in `assoc''s entry (4675b93b)

`direct_native_assoc' (runtime.rs), a direct target as `delq''s:
invoke_direct_subr of `assoc_family::<true>'.  `assoc_family' is now
Fassoc's first line alone (eq_comparable_value && NILP (testfn) ->
assq_family, else `assoc_walk'), and `assoc_walk' (new, the rest of
Fassoc's body, `#[inline(never)]') holds the FOR_EACH_TAIL loop: with
the loop in it, `assoc_family' was a function of its own with a frame
of six registers made before its first test (round 458's
`#[inline(never)]'); split, the release build puts the first line in
line in the entry and in both arms with no attribute (bin/h467d: no
`assoc_family' symbol; `assq_family' and `assoc_walk' out of line, one
each for CAR and the cdr).  The slow paths make the same one call they
made (the entry called `assoc_family', which held the loop; now the
entry calls `assoc_walk').  `rassoc''s arm takes the same first line.
Gate profile `cargo test --lib native_comp': 234 passed
(scratch/r467/lib-c3.log).  The guard program on h467d: GNU's 133
lines.  Text 13,616,405 -> 13,616,573 (+168).

Counts (h467d against the base): native-assoc 193.1 -> 165.2 (GNU
167.0, 1.8 under GNU's count); `assoc' finding its first key 149.1 ->
126.2, under the flag 149.1 -> 133.2; a fixnum key third 205.2 ->
181.1; float 761.2 -> 744.1; bignum 1066.7 -> 1053.1; dotted 2675.9 ->
2637.0; circular 2393.5 -> 2354.4.

## 5. The exclusions and their rows (scratch mutation build, not committed)

scratch/r467/mutate.py on 4675b93b's tree, built as bin/m467a (the
tree restored after; mutation.patch kept), each mutation chosen by
R467_MUT at run time; the guard's program (guard/walks.el) against
GNU's 133 lines:
- 0 (none): 0 lines differ.
- 1, lisp_eq's flag test removed (the unwrap always made): 11 lines
  differ, e.g. `(delq #<symbol a at 5> (a b a))' with the flag nil
  unlinks both `a' cells where GNU unlinks none; `member b (a #<symbol
  b at 2> c)' finds the positioned symbol with the flag nil.
- 2, the unwrap under the flag removed (BASE_EQ only): 13 lines, e.g.
  the same `delq' with the flag t unlinks nothing where GNU unlinks
  both; `member #<symbol b at 5> (a b c)' under the flag answers nil.
- 3, `assoc_family''s NILP (testfn) test removed: 11 lines, e.g.
  `(assoc 1 ((0) (1)) zz-signal-at-1)' answers (1) where GNU signals
  zz-err, `assoc a ((a . 1)) zz-no-such-function' answers where GNU
  signals invalid-function, the TESTFN quit rows take no quit.
- 4, eq_comparable_value's test removed (every key with no TESTFN to
  Fassq): the image's startup fails ("FROM key DEL is not a single
  key", an `assoc' of a string key in the key translation setup)
  before the guard's rows run; the rows it would fail are the guard's
  string, float, bignum and list keys (`assoc "b" ...' finds ("b" . 2)
  only by Fequal).
- 5, 6, 7, eq_comparable_value's symbol-with-position, fixnum and
  symbol arms each removed: 0 lines.  No answer moves without them:
  each only chooses Fassq's walk over the rest of Fassoc's body, which
  tests `EQ || Fequal' and answers alike for a symbol or a fixnum
  (Fequal of either is EQ) and for a symbol with position under the
  flag (internal_equal removes the positions while it is set).  These
  arms are round 458's, moved into the entry unchanged.
- `delq''s entry makes no exclusion (every argument is the body's);
  invoke_direct_subr's ACTIVE_CALL null test is reached by no Lisp
  program (native code runs only under an active call).
- native_eq_word is unchanged (above).

## 6. Checks

- cargo fmt --check before each commit; cargo check; clippy
  `--all-targets --all-features -- -D warnings' on 4675b93b: clean
  (scratch/r467/clippy.log).
- Gate profile `cargo test --lib native_comp' after each change to the
  runtime, an entry, the generator or the tables: 234 passed on the
  tree of aea0267c with native_eq_word's GNU order (lib-c1.log), on
  c4b5dd79's (lib-c2.log) and on 4675b93b's (lib-c3.log); abi.rs's
  each_subr_carries_the_constant_entry_of_its_name passes in each.
- Both tables regenerated by CI's recipe (Linux, rustc -O of the
  generator on /home/user/emacs) and --reemit (Darwin); the unchanged
  generator reproduced the Linux table but for the selected lines.
- Guards on the head (gate profile, cli_parity, 4675b93b's tree): the
  round's guard, round 458's guard and quit test, and the fixed-arity
  and mapping/member signal tests, 5 passed, plain and under
  EMAXX_GC_VERIFY=1 (cli-head.log, cli-head-v.log).

## 7. Cost at the head (bin/h467d, 4675b93b's tree)

Native probes (base, head, GNU): `delq' 185.1, 166.1, 151.0 (5.7's
bound 154.5: 11.6 over; the account is section 3's, h467c's entry
unchanged by the third part); `assoc' 193.1, 165.2, 167.0 (1.8 under
GNU's count); `member' 167.2, 167.2, 160.0 (3.7 over the bound of
163.5: native_eq_word's order kept, section 2; what is left over
Fmemq is section "Measuring setup"'s: the quit check's TLS re-read and
two loads 7, two padding nops, the frame 2, the consp test's form 2,
less the cheaper cell tests 3, and the entry 8 under Fmember's).  The
other 40 native probes within 0.1 of the base.

Slow paths and kinds sent elsewhere (base -> head): `delq' of a
non-list 2567.8 -> 2543.8, dotted 2638.9 -> 2610.8, circular 2375.3 ->
2334.3, a bignum element 179.2 -> 166.1, a positioned element flag nil
179.1 -> 166.2 and t 269.2 -> 208.2, a positioned list nil 194.1 ->
166.1 and t 287.1 -> 205.2; `member' (unchanged code) positioned nil
425.2 -> 418.1, t 348.2 -> 279.1 (the general entry's body reaches
lisp_eq), string 582.1 -> 577.2, the non-lists 8 cheaper; `assoc'
TESTFN 687.1 -> 648.1, string 581.1 -> 564.2, float 761.2 -> 744.1,
bignum 1066.7 -> 1053.1, positioned key nil 423.2 -> 408.1, t 329.1 ->
233.1, non-list, dotted, circular 33 to 39 cheaper; byte code's
`assoc' first key 352.7 -> 329.7 and `delq' 380.7 -> 375.7.

Dearer than the base:
- `delq' under the flag with plain arguments: a match at the head
  181.1 -> 190.2 (+9.1), three mismatches 185.1 -> 187.1 (+2.0): GNU's
  order reads the flag on each cell where the base read it only for a
  vectorlike word (section 2); GNU's form, which reads its flag and
  unwraps both words each cell when it is set.
- lisp_eq's other callers on a match: byte code's `gethash' 435.7 ->
  442.7 (+7.0, hash_table_lookup: the flag's read 4, the hoisted
  unwrap constant 3, an executed padding nop 1, less one move).
- `rassoc' of a string key (the rest of Frassoc's body) 567.2 ->
  578.1 (+10.9): `rassoc''s general entry (native_subr_1178) now holds
  Fassoc's first line in line (15 -> 25: the three tag tests of
  eq_comparable_value for a key that is none of them, a `jmp' and an
  executed padding nop), and `assoc_walk::<false>' is 151 where
  `assoc_family::<false>', which held the first line too, was 150.
  `rassoc' of an eq-comparable key 196.1 -> 173.1.  This spreads past
  the three subrs' path (round 458's `rassoc' shares `assoc_family')
  and makes its slow path dearer: reported, not worked around (one
  way, `rassoc''s arm keeping an out-of-line call, is the landing
  side's to choose; `assoc''s own arm from byte code or the
  interpreter with a string key was not measured).

probes.sh (bin/b467a against bin/h467d, labels b467a and h467d, one
length): apply-11 +0.0, callint +467.7 (1,162,148.0 -> 1,162,615.7),
callint-p +0.5, dyn-rec +0.7, interp-ignore +0.1, killall -5.6,
lex-rec +0.2, mapcar-bc +0.9, native-apply +0.0, native-funcall +0.0,
native-mapcar +0.2, replace-match +1.0, string-match +0.1,
upcase-unibyte -1.7.  callint is above the base by more than 50 and is
NOT yet accounted by function (fn.py PAD min and 1000, and the obarray
walk by its callers with --separate-callers=3): left (rounds 465 and
466 found such rises in the symbol-name address cache's collisions).

Startup, four runs each (scratch/r467/startup.txt): base 111,594,936
on average, head 111,651,498, +56,562.  By function (one run each,
scratch/r467/st): +56,500, of which standard_hash_entry +75,307 (the
eq-table probing that rounds 465 and 466 found moving with the text,
heap symbols hashed by their offset from LISPSYM; not yet counted in
steps here) and the round's own code -18,807 (direct_get -8,128;
`delq' -6,814 in the arm, +5,839 in the entry; find_file_name_handler
-4,354; where_is_internal -4,056; assoc_family -3,877, assoc_walk
+3,095; assq_family -3,221; hash_table_lookup +3,506, lisp_eq's flag
on matching keys).  Startup is above the base: left to settle as
placement in steps, or to fix.

Text: 13,612,953 (base) -> 13,616,573 (head), +3,620.

## Status at hand-back (context limit)

Done, committed and pushed on wip/r467: 72abb3b2 (the guard),
aea0267c (lisp_eq in GNU's order), c4b5dd79 (`delq''s entry),
4675b93b (`assoc''s entry).

Left, in order:
1. callint +467.7 by function (fn.py PAD min and 1000; the obarray
   walk by callers, base and head in one directory).
2. Startup +56,562: standard_hash_entry's steps, base against head.
3. `rassoc' of a string key +10.9 (section 7): the landing side's
   choice whether `rassoc''s arm keeps an out-of-line call; `assoc''s
   arm with a string key from byte code to be measured.
4. `delq' 11.6 over 5.7's bound (section 3's account) and `member' 3.7
   over (native_eq_word's order kept by name; the quit check's TLS
   re-read in runtime_maybe_quit is 7 of member's excess), for the
   landing side to record as deviations or to plan.
5. The flag-set path of lisp_eq (+2 to +9 on `delq' under the flag)
   and lisp_eq's matching callers (gethash +7.0): reported dearer, GNU's
   form's cost.

## 8. The arms of `assoc' and `rassoc' call Fassoc's whole body (2793e9e3)

The continuation's first item.  4675b93b's `assoc_family' was Fassoc's
first line alone, in line in native code's entry and in both arms,
which then called `assoc_walk'; `rassoc' of a string key paid the first
line's tag tests in its general entry (native_subr_1178, 15 -> 25) and
was 10.9 dearer than the base.  GNU's Fassoc and Frassoc are each one
function, first line and loop; the arms are to call such a function, as
round 458's `assoc_family' was.

Now: `assoc_family<CAR>' (`#[inline(never)]', round 458's comment) is
the whole body and the arms call it; `native_assoc' (pub(crate), the
first line) is what `direct_native_assoc' calls, in line there, then
`assq_family' or `assoc_walk' (`#[inline(never)]', the rest, CAR only)
out of line; the rest is written once, `assoc_rest<CAR>'.

Forms built:
- bin/h467e, `assoc_rest' with no attribute: `assoc_family::<false>'
  holds the loop (one caller), but `assoc_rest::<true>' stays a function
  of its own: `assoc_family::<true>' is the first line then `jmp
  assoc_rest' and `assoc_walk' is a lone `jmp assoc_rest' (a jump on
  every arm path and on native code's slow path that neither GNU's
  Fassoc nor 4675b93b makes).  Not taken.
- bin/h467f, `#[inline(always)]' on `assoc_rest': symbols
  `assoc_family::<true>', `assoc_family::<false>' (each the whole body),
  `assoc_walk', `direct_native_assoc' (the first line in line, `call
  assoc_walk' / `call assq_family'); native_subr_1178 is the base's
  instruction for instruction (`call assoc_family::<false>').  Taken
  (2793e9e3).  Text 13,616,573 -> 13,617,533 (+960: the loop twice,
  once in `assoc_family::<true>' and once in `assoc_walk').  Gate
  profile `cargo test --lib native_comp': 234 passed, abi.rs's
  each_subr_carries_the_constant_entry_of_its_name among them
  (scratch/r467/lib-c4.log).  Guards (gate, cli_parity): the round's,
  round 458's two, the fixed-arity and mapping/member signal tests, 5
  passed plain and under EMAXX_GC_VERIFY=1 (cli-i1.log, cli-i1-v.log).
  fmt clean; clippy --all-targets --all-features -D warnings clean
  (clippy-i1.log).

Measured (scratch/r467/m-i1.sh, labels i1-b467a, i1-h467d, i1-h467f of
one length, base re-run in this session; units, then real instructions
and executed padding nops by nops.py, base -> h467f):

  probe (path)                     base    h467d   h467f   real  nops
  native-assoc (native entry)      193.1   165.1   165.2   -27   -1
  p-rassoc, symbol (gen. entry)    196.2   173.1   192.1    -9   +5
  p-rassoc-str, string (gen.)      567.1   578.2   576.1    +4   +5
  p-assoc-str (native entry)       581.1   564.2   564.1   -17    0
  p-assoc-float (native entry)     761.1   744.2   744.2   -17    0
  p-assoc-testfn (native entry)    687.1   648.1   648.1   -35   -4
  p-nh-assoc-str (native, handler) 882.1   865.1   865.1   -17    0
  p-nh-assoc-first (handler)       450.1   427.2   427.2   -23    0
  p-bc-assoc-first (arm)           352.7   329.6   349.6    -3    0
  p-bc-assoc-str (arm)             784.7   765.6   778.6    -6    0
  p-bc-assoc-float (arm)           964.7   945.7   958.7    -6    0
  p-bc-assoc-tfn (arm)             923.6   884.7   892.7   -30   -1
  p-in-assoc-first (arm)          1941.0  1919.0  1938.0    -3    0
  p-in-assoc-str (arm)            2373.0  2355.0  2367.0    -6    0
  p-in-assoc-float (arm)          2553.0  2535.0  2547.0    -6    0
  p-in-assoc-tfn (arm)            2645.0  2606.0  2614.0   -30   -1
  p-bc-rassoc-str (arm)            766.7   775.7   775.7    +4   +5
  p-in-rassoc-str (arm)           2322.0  2331.0  2331.0    +4   +5

(The native caller with a handler of its own reaches `direct_native_assoc'
here, not the arm: its figures are h467d's.)  native-assoc stays at
4675b93b's 165.2.  Every `assoc' arm path is cheaper than the base in
real instructions.  The arms' paths are dearer than h467d's, which had
the first line in line in the arm and is what the brief undoes.

Still dearer than the base: `rassoc' of a string key, by 4 real
instructions and 5 executed padding nops, from native code, byte code
and the interpreter alike (all in `assoc_family::<false>', 150 -> 159).
Instruction by instruction (scratch/r467/ras-str-ins.txt), the frame,
first line, step, quit check, regrow and exit are the base's count; the
setup is 1 more (the flag-set unwrap's header constant hoisted, `movabs;
add; mov %rax,0x8(%rsp)', against the base's three spills); each of the
three cells 1 more: EQ is 3 cheaper (`mov (%r10); mov 0xef0; cmpb; jne;
cmp; je' against `cmp; je; mov (%r8); cmp $5; je; mov; and; cmp; jne',
the tag tests gone), and the moves around `values_equal''s call 4 more
(LLVM keeps the Brent counter, the count and the interpreter in
caller-saved registers and moves them to callee-saved ones and back each
cell, `mov %r11d,%r13d; mov %r8,%r14; mov %r10,%rbx; mov %rbx,0x30(%rsp)'
and four moves back, where the base spilled them once before the loop
and reloaded three).  The executed nops: `xchg %ax,%ax' before the cell's
`cmp' (3), `nopw' before the loop's head after the regrow (1), `nopl' in
the quit check (1).  This is aea0267c's lisp_eq in that loop, not the
arms' structure: bin/h467a (aea0267c with round 458's `assoc_family'
unchanged) reads 581.1 on p-rassoc-str, 11 real instructions and 3 nops
over the base.  No form of the arm removes it; lisp_eq's GNU order is
section 2's decision.  Reported.  `rassoc' of a symbol key is 9 real
instructions cheaper; its 5 nops are `assq_family::<false>''s loop
(`nopw' 3, `nopl' 2), where aea0267c's lisp_eq moved its branches.

Found, not this item's: `delq''s arm takes the body in line (c4b5dd79's
`#[inline(always)]' on `delq'; the base's arm called
`collections::delq'), so r467.txt's "each keeping its function for the
arm" is not met for `delq' either; its arm is cheaper than the base
(bc-delq-first 380.7 -> 375.7).  Left to the landing side.

## 9. callint by function and the obarray walk by callers

At the final head (bin/h467g, 2793e9e3's tree) against bin/b467a.
probes.sh now reads callint 1,162,740.2 -> 1,162,642.2 (-98.0; section
11); h467d's +467.7 was read in probes.sh's own directories, which
differ by label.

By function (env/fn.py, 200 and 600; scratch/r467/fn/callint-*.txt):
- PAD min: +82.5.  The obarray walk: StandardBuckets::lookup +87.5,
  find_interned_in_buckets +56.3, text_key +27.2; memcmp +55.0;
  find_interned -11.9; live_small_vector_holding +15.8; the round's
  code, cheaper: `delq' -33.0 (direct_native_delq +87.0,
  collections::delq -75.0, native_subr_1177 -45.0), lookup_key_value
  -40.0, clear_message -20.0, function_value_p -16.0,
  direct_member_family -10.0 (lisp_eq's mismatching cells without the
  tag tests); mem_find -10.2 and the scan's closure -9.3.
- PAD 1000: -491.6.  The walk -476.0 (lookup -224.0,
  find_interned_in_buckets -170.0, text_key -82.0); memcmp +54.8,
  find_interned +36.0, live_small_vector_holding +25.2; the same
  cheaper code; mem_find -9.9, the scan's closure -9.4.

By caller (valgrind --separate-callers=3, scratch/r467/tree, ctx.py:
find_interned_in_buckets' self cost a unit by its three callers):
- both binaries run in one directory (scratch/r467/tree, no PAD; h467d
  too): base 1,162,909.6, h467d 1,162,323.2, h467g 1,162,338.7 (-570.8).
  The base walks the obarray 12 times a unit (85 a walk): five each
  from set_symbol_value_cell under call_interactively_bound and under
  command_loop_1, one from forwarded_c_value (under `lifted''s closure
  #2, lists.rs) and one from adjust_point_for_property (under
  finalize_command); h467d and h467g walk 10, those two callers' five
  each: forwarded_c_value's and adjust_point_for_property's literal
  names hit the symbol-name address cache there (memcmp from
  find_interned under those callers +41.0 and +19.0, the cache's
  compare of the name).
- rerun in fn.py's PAD-min directory (fn/w-callint-min): base
  1,161,737.1, head 1,161,718.4 (-18.7, where fn.py's run there read
  +82.5).  The base walks as in the other directory (1,021.1); the head
  misses other names: set_symbol_value_cell under
  call_interactively_bound 538.5, command_loop_1 425.0, and
  set_global_binding under read_key_sequence 113.3 (1,077.6, +56.5,
  fn.py's +56.3), forwarded_c_value and adjust_point_for_property
  hitting.
Which literal names miss the address cache (`AddressNames') moves with
the binary, the directory and the run, as rounds 465 and 466 found; the
round touches no symbol code.

live_small_vector_holding (+15.8, +25.2, +17.3 in the one-directory
run): called as often in both (88 and 367 times a run at 200 and 600,
and 5 and 20 from its other caller), each call doing more work (92,712
-> 97,006 at 600): the conservative scan's candidate words fall at
other places in their blocks; its code is not the round's.

So no function of the binary rises beyond placement on callint: the
rises are the obarray walk and the name cache's compares (placement),
the scan (placement), and memcmp with them; the round's own code is
about 120 a unit cheaper (`delq', lookup_key_value, clear_message,
function_value_p, `member').

mapcar-bc (+2.8 on probes.sh) by function: PAD min -0.9, PAD 1000 -8.5
(fn/mapcar-bc-*.txt), no function above +1.6 (a bignum remainder in
the startup the probe pays, which moves between runs).  Not code.

## 10. Startup: standard_hash_entry's lookups and steps

Startup at the final head (bin/h467g), four runs each under env -i
(scratch/r467/startup-fin.txt): base 111,597,751, 111,596,604,
111,596,613, 111,594,055 (mean 111,596,255.8); head 111,660,371,
111,659,957, 111,660,614, 111,659,285 (mean 111,660,056.8): +63,801.

By function, one run each with --dump-instr=yes (scratch/r467/st3,
cgi.py against an empty profile for absolute counts; h467f's run in
st2 has the same counts instruction for instruction in
standard_hash_entry): total +66,427, of which:

standard_hash_entry +75,012 (796,156 -> 871,168).  Its counts, base
and head (st3/*/she.txt): calls (lookups) 11,997 and 11,997; lookups
finding a key 11,711 and 11,711; finding none 286 and 286, of which at
an empty bucket 202 and 194; entries compared (the loop's head, steps)
12,803 and 12,820; mismatching steps (the stored-hash test and the
`next' load) 1,092 and 1,109; back edges 1,008 and 1,017.  The lookups
and their outcomes are the same; the steps differ by 17, all
mismatching: heap symbols are hashed by their word, their offset from
LISPSYM, and LISPSYM moved with the text from 0xf42540 to 0xf43740
(+0x1200; h467d had it at 0xf43380), so heap symbols fall into other
buckets.  That is placement, about 545 instructions (17 extra steps at
the head's 25: the step 16 and the mismatch path and next load 9; 8
fewer empty-bucket exits for 8 more setups).

The rest, 74,467, is the round's code: aea0267c's lisp_eq, in line in
the loop (values_eq_in_env -> lisp_eq), instruction by instruction:
- each step (12,803 in the base): the base `cmp; jae; mov; mov; mov;
  shl; mov; cmp $7; je; mov; nopl; cmp %r14,(%rsp); je' (12 real and an
  executed padding `nopl (%rax)'); the head reads the flag before its
  compare, `mov 0xef0(%r10),%rax; movzbl 0x2478(%rax),%eax; cmp $0x1,%al;
  jne', 16 real and no nop: +4 real, -1 nop, +38,409;
- each lookup reaching a bucket (11,795): the base's setup 9 real and
  an executed `data16 cs nopw', the head's 14 and the same nop: the
  flag-set unwrap's header constant hoisted out of the loop (`movabs
  $0x4000000006000000; lea 0x39000000(%rdi),%rcx; mov %rcx,(%rsp)'),
  the interpreter's pointer loaded and spilled (`mov (%rcx),%r10; mov
  %r10,0x30(%rsp)'), and two argument spills moved here from the entry:
  +5, +58,975;
- each lookup's entry (11,997): one spill fewer, -1, -11,997;
- each mismatching step (1,092): the base's tag tests `cmpl
  $5,0x30(%rsp); sete; mov; and; cmp; sete; or; cmp $1; jne' (9) and its
  reload of the hash `mov 0x24(%rsp),%ecx' go; -10, -10,920.
GNU's hash_lookup_with_hash (fns.c 5091-5103) uses EQ per step too, its
flag read `cmpb $0,symbols_with_pos_enabled(%rip); jne' (2); Emaxx's
flag is two dependent loads behind the interpreter (4).  This is GNU's
form's cost on lisp_eq's other callers, the cost section 2 recorded on
byte code's `gethash' (+7.0 a call), at startup's 11,997 eq-table
lookups.

Not fixed, reported.  A fix inside the stage's rules was not found:
lisp_eq comparing the words before the flag (native_eq_word's order,
section 2's named deviation for `member') would make a matching step
the base's `cmp; je' and a mismatching step the flag's read where the
base made its tag tests, but it is not GNU's order, which r467.txt's
item 2 asks for in `delq' and Fassq's walk (both reach EQ through
lisp_eq), and it is dearer than GNU's form on one path (the flag set
and the words different: its first compare), so round 465's F3 keeps
GNU's form; reading the flag once a lookup in standard_hash_entry
spreads past the three subrs' path (r467.txt's item 4).  The landing
side's choice: record the startup rise as GNU's form's cost, or take
the words-first order in lisp_eq as a deviation by name (not built or
measured here).

The other functions that rise (one run each):
- hash_table_lookup +3,326 (688,438 -> 691,764): the same lisp_eq flag
  read on matching keys (section 2's `gethash'), the round's code.
- ld.so: _dl_addr_inside_object +7,184 (0 -> 7,184, 100 calls from
  _dl_find_dso_for_object), _dlfo_sort_mappings +520,
  _dl_find_dso_for_object +500, _dlfo_process_initial +254: the main
  program's map is no longer contiguous.  rtld.c sets l_contiguous to 0
  when a PT_LOAD's page does not follow the previous segment's end
  rounded up: the head's third segment ends at 0xefecf0 + 0x4310 =
  0xf03000 and its fourth starts at 0xf04000 (the base's: 0xf02000 and
  0xf02e00, page 0xf02000; h467d's 0xf03000 and 0xf03c40), so each of
  the 89 dlopen calls from the binary tests the address against the
  main map's segments, and _dl_find_object's initial table holds its
  segments one by one.  Placement (segment layout).
- `LIFTED_PRIMITIVES::lifted' (buffer_meta) +125 and coding_spec_of_key
  +112: aligned instruction by instruction (scratch/r467/insdiff.py), the
  same code with LISPSYM's new address in its immediates, and more
  steps in an eq-table chain (coding_spec_of_key 68 -> 75 steps of 16;
  `lifted''s chain 44 -> 46 and 6 -> 7, 14 -> 15): placement, as
  standard_hash_entry's 17 steps.
- HashMap<String, i64>::insert +809 (h467f's run -1,258), the bignum
  remainders and gcd +600 (h467f's -300), alloc +200, dealloc +120,
  finish_grow +124, pdumper_load -348 (h467f +139), memcmp -170 (h467f
  +52): they move between runs of one binary (the HashMap's random seed,
  the time's bignums, pdumper's probing over symbol addresses).
- Falling, the round's code: direct_get -8,128, `delq' (collections::delq
  -6,814, native_subr_1177 -330, direct_native_delq +5,839: -1,305),
  find_file_name_handler -4,354, where_is_internal's closure -4,056,
  `assoc' (assoc_family::<true> -3,877, native_subr_1180 -400,
  assoc_walk +3,095, direct_native_assoc +642: -540), assq_family::<true>
  -3,221, function_value_p -179: lisp_eq's mismatching cells without the
  tag tests, and the two entries.

So startup is above the base, by GNU's form of EQ in the eq tables'
lookups (about 74,500 of standard_hash_entry and 3,300 of
hash_table_lookup), with placement (the loader's segments, +8,458; the
chains' steps, about 800) and noise around it; the other code of the
round is about 22,000 cheaper.

## 11. Everything at the final head (2793e9e3, bin/h467g)

The base bin/b467a and the head bin/h467g: directories of one length
under bin/.  Labels of one length: probes.sh b467a-c and h467g-c; the
native and scratch probes f-b467a and f-h467g (np/np-*.txt; the
callgrind files deleted after each run but native-delq, -member and
-assoc's, the disk having filled during the first attempt, whose
results were discarded and rerun).  GNU's native figures are this
round's first session's (np/np-gnu.txt, the same binary and runner).

probes.sh (m2/probes/b467a-c.txt, h467g-c.txt), base -> head:
apply-11 1,254.7 -> 1,254.7 (+0.0); callint 1,162,740.2 -> 1,162,642.2
(-98.0); callint-p 16,110.3 -> 16,108.9 (-1.4); dyn-rec 29,541.0 ->
29,541.3 (+0.3); interp-ignore 2,956.9 -> 2,957.0 (+0.1); killall
33,816.8 -> 33,810.7 (-6.1); lex-rec 44,502.8 -> 44,499.2 (-3.6);
mapcar-bc 33,589.2 -> 33,592.0 (+2.8); native-apply 388.1 -> 388.2;
native-funcall 388.1 -> 388.2; native-mapcar 3,000.6 -> 3,000.8;
replace-match 30,267.4 -> 30,268.1 (+0.7); string-match 2,561.6 ->
2,561.6; upcase-unibyte 6,815.0 -> 6,813.1 (-1.9); startup (its one
run) 111,627,702 -> 111,691,637.

Startup, four runs each: means 111,596,255.8 and 111,660,056.8,
+63,801 (section 10).

Text: 13,612,953 (base) -> 13,617,533 (head), +4,580 (4675b93b's tree
13,616,573; 2793e9e3's second copy of Fassoc's loop +960).

Native probes, base, head, GNU (scratch/r467/np-final.txt): `assoc'
193.2, 165.1, 167.0 (1.9 under GNU's); `delq' 185.1, 166.1, 151.0
(bound 154.5, 11.6 over); `member' 167.1, 167.2, 160.0 (bound 163.5,
3.7 over); the other 40 within 0.1 of the base but `mapcar' 4,768.9 ->
4,768.4.

The slow paths and kinds sent elsewhere (scratch/r467/sp-final.txt,
base -> head): `delq' of a non-list 2,567.7 -> 2,543.8, dotted 2,638.9
-> 2,610.9, circular 2,375.3 -> 2,334.4, a bignum element 179.1 ->
166.1, a positioned element with the flag nil 179.2 -> 166.2 and t
269.2 -> 208.1, a positioned list nil 194.1 -> 166.1 and t 287.1 ->
205.1; `member' positioned nil 425.2 -> 418.1, t 348.2 -> 279.1, a
string 582.1 -> 577.1, non-list 2,560.8 -> 2,552.8, dotted 2,633.8 ->
2,625.9, circular 2,356.3 -> 2,348.3; `assoc' TESTFN 687.1 -> 648.1,
string 581.2 -> 564.2, float 761.2 -> 744.1, bignum 1,072.2 -> 1,053.1,
positioned key nil 423.1 -> 408.2, t 329.1 -> 233.2, non-list 2,605.7
-> 2,572.8, dotted 2,675.9 -> 2,636.9, circular 2,393.3 -> 2,354.3;
byte code's `assoc' of the first key 352.7 -> 349.7 and `delq' 380.7
-> 375.7.  Section 8's arm paths at the final head: within 0.1 of
h467f's (e.g. byte code's `assoc' of a string 784.7 -> 778.7, the
interpreter's 2,373.0 -> 2,367.0, a TESTFN 923.6 -> 892.7 and 2,645.0
-> 2,614.0).  Matches, mismatches and plain kinds: every `assoc' kind
cheaper (first key 149.1 -> 126.1, under the flag 149.1 -> 133.2, a
fixnum key 205.2 -> 181.2), `member''s and native `memq''s and `assq''s
within 0.1, byte code's `eq' and `memq' equal, `eql' -1.0.

Dearer than the base at the final head (each reported, none fixed):
- `delq' under the flag with plain arguments: a match at the head
  181.1 -> 190.2 (+9.1), three mismatches 185.1 -> 187.2 (+2.1): GNU's
  order reads the flag each cell (section 2).
- byte code's `gethash' 435.7 -> 442.7 (+7.0), and startup's eq-table
  lookups (section 10): lisp_eq's flag on lisp_eq's other callers.
- `rassoc' of a string key 567.1 -> 576.2 (+9.1) from native code,
  766.6 -> 775.7 from byte code, 2,322.0 -> 2,331.0 from the
  interpreter: 4 real instructions and 5 padding nops in
  `assoc_family::<false>''s loop, aea0267c's lisp_eq there (section 8).
- startup +63,801 (section 10).
- probes.sh mapcar-bc +2.8: lower by function in both environments
  (section 9), not code.

## 12. What `delq' and `member' have over GNU's, instruction by instruction

From the final head's instruction-level profiles of native-delq and
native-member (scratch/r467/np/cg/f-h467g; GNU's from this round's
first session, np/cg/gnu, the same binary; listings in
scratch/r467/acct).  A call is the probe less its loop: Emaxx's loop 54
(the probe's ELN 27 and `<''s entry native_subr_1285 27), GNU's 53 (ELN
27, Flss 26); the loop's 1 is `<''s, not the subr's.  5.7's bound is
GNU's count plus 3 (ACTIVE_CALL's `mov %fs:..; test; je', the floor of a
call from native code into a subr) plus 0.5.

### `delq' (166.1 against 151.0; bound 154.5, 11.6 over)

direct_native_delq 112 (110 real, 2 executed padding nops) against
Fdelq 98.  The probe unlinks nothing from a list of three: three cells,
two steps, one quit check and regrow, the end of the list.

  region            Emaxx  GNU  Emaxx only / GNU only
  frame               7     8   GNU: `endbr64'
  ACTIVE_CALL         3+1   0   Emaxx: `mov %fs:..; test; je' (the
                                floor) and `nopw' after the load (nop)
  LIST's consp test   4     4   equal (`lea; test; mov %rsi,0x10(%rsp);
                                je' / `lea; mov %rsi,%rax; and; jne')
  setup              19    13   Emaxx: the interpreter `mov (%rax),%r15'
                                (1); the environment `mov 0x10(%rax),
                                %rax; mov %rax,0x38(%rsp)' (2, a
                                parameter of the body for maybe_quit);
                                the flag-set unwrap's header constant
                                hoisted `movabs; add; mov %rax,0x30(%rsp)'
                                (3, GCC keeps its two `movabs' in the
                                flag-set path); PREV set in two slots
                                `movq $0,0x18(%rsp); movq $0,0x8(%rsp)'
                                against `mov %r14,%r13' (+1); the Brent
                                power `mov $2,%ecx; mov %rcx,0x28(%rsp)'
                                against `movq $2,0x10(%rsp)' (+1).  GNU:
                                q's `mov $2,%ebp; mov %ebp,%r12d' against
                                `mov $2,%r12w' (+1); LIST kept twice,
                                `mov %rsi,0x18(%rsp)' (+1).  Net +6
  a cell (x3)        12    12   equal: `mov car; mov (%r15); mov 0xef0;
                                cmpb $1,0x2478; jne; cmp; jne', then
                                `mov %r13,0x18(%rsp); mov %r13,0x8(%rsp);
                                mov cdr; dec; jne' / `cmpb flag(%rip);
                                mov car; lea; mov %r15,%rsi; je; cmp; je',
                                then `mov cdr; mov; mov; sub; jne'
  a step (x2)         5     5   equal (tortoise compare, untag, test)
  to the quit check   1     0   Emaxx: `jmp' after the counter runs out
                                (GCC falls through)
  quit check          8     8   equal
  regrow             10     8   Emaxx: q loaded, doubled and stored
                                `mov 0x28(%rsp); add; mov %rax,
                                0x28(%rsp)' against `shlq $1,0x10(%rsp);
                                mov 0x10(%rsp),%r14' (+1), the count
                                copied before `sar', `mov %rax,%rbx' (+1)
  exit               12+1  11   Emaxx: `nopl' (nop) and a `jmp' to the
                                epilogue (+1): `test %r13; je; mov; jmp'
                                against `mov; test; jne'

Total over Fdelq 14: the floor 3; two nops 2; the interpreter 1; the
environment 2; the hoisted constant 3; the jump to the quit check 1;
the regrow 2; the exit's jump 1; less GNU's `endbr64' 1.  With the
loop's 1 and the run's 0.1, 15.1; less the bound's 3.5, 11.6 over:
nops 2, interpreter 1, environment 2, constant 3, layout and register
assignment 4 (the two jumps, the regrow's two), `<''s 1, less
`endbr64' 1, and 0.1 less the bound's 0.5.  Section 3's account
(h467c) names the same instructions; h467g's listing is h467d's count
for count (insdiff.py: no instruction differs).

### `member' (167.2 against 160.0; bound 163.5, 3.7 over)

native_subr_1184 (`member''s entry) 14 and native_memq 99 (97 real, 2
nops) against Fmember 22 and Fmemq 85.  The probe finds the third
element: two mismatching cells, a match, one quit check and regrow.

  region            Emaxx  GNU  Emaxx only / GNU only
  entry              14    22   Emaxx: `push; sub; mov %fs:..,%rbx; test;
                                je' (the floor 3), `mov; mov; test $7;
                                je' (eq_comparable_value's tag test),
                                `mov %rbx,%rdi; call; add; pop; ret'.
                                GNU: `endbr64', a frame of six pushes
                                made before the tag test and undone for
                                the tail jump (`and $7; mov; je; mov;
                                add; mov; 6 pops; jmp Fmemq').  -8
  frame               7     8   GNU: `endbr64'
  setup and LIST's   20    17   Emaxx: the active record spilled `mov
  consp test                    %rdi,(%rsp)' (1, for the flag's read
                                and the quit check), LIST moved before
                                its test `mov %rdx,%r15' (1), the
                                constant `movabs; add; mov %rax,
                                0x10(%rsp)' against GNU's two `movabs'
                                (+1), the Brent power and count in
                                stack slots `mov $2,%ecx; mov %rcx,
                                0x18(%rsp); movq $0,0x20(%rsp)' against
                                `mov $2,%r8d; xor %r14d,%r14d' (+1); GNU:
                                one register move more for the tortoise
                                (`mov %rsi,%rdi'; -1).  Net +3
  the cells          21    24   Emaxx: the words compared first, `mov
                                car; cmp; je' (3 a cell); a mismatch adds
                                the flag's read `mov (%rsp); mov; mov;
                                mov 0xef0; cmpb $1,0x2478; jne' (6).  GNU:
                                `mov car; cmpb flag(%rip); lea; mov; mov;
                                je; cmp; je' (8 a cell).  -3
  steps, consp       27+2  19   the step `mov cdr; dec; je' / `mov cdr;
  tests, regrow                 sub; jne' equal (x2); the tortoise
                                compare equal (x1); the consp test
                                `mov %r15d,%eax; and $7; cmp $3; jne'
                                against `lea; test; jne' (+1, x2) with an
                                executed `nopl' before its `cmp' (x2,
                                nops); the regrow's q loaded, doubled
                                and stored `mov 0x18(%rsp); add; mov
                                %rax,0x18(%rsp)' against `add %r8,%r8'
                                (+2), the count through a register to
                                its slot `mov %rax,%rcx; sar; mov %rcx,
                                0x20(%rsp)' against `mov %r8,%r14; sar'
                                (+1), and the `jmp' back to the consp
                                test (+1).  +6 and 2 nops
  quit check         15     8   Emaxx: runtime_maybe_quit reads
                                ACTIVE_CALL again `mov %fs:..; test; je'
                                (3), loads the interpreter and the
                                environment `mov 0(%rbp),%rdi; mov
                                0x10(%rbp),%rsi' (2) and the
                                interpreter's state `mov (%rdi),%rax'
                                (1), and keeps the element's tag across
                                it `mov %rdi,%r13; mov %r13,%rdi' (2);
                                the count `decq 0x20(%rsp)' against `sub
                                $1,%r14; test %r14,%r14' (-1).  +7
  exit                9     9   equal

Total over GNU's 107: -8 + (-1 + 3) - 3 + 8 + 7 = +6; with the loop's 1
and the run's 0.2, 7.2; less the bound's 3.5, 3.7 over.  Beyond the
floor (which is in the entry): the quit check 7 (the TLS re-read and
loads of runtime_maybe_quit, which GNU's maybe_quit does not make: the
record is not passed down), two nops 2, the setup 3, the regrow 4, the
consp tests 2, `<''s 1 and the run's 0.2, less the entry's other 11
against Fmember's 22, the cells 3 (native_eq_word's words-first order,
section 2) and `endbr64' 1: 4.2, less the bound's 0.5.

The base's account ("Measuring setup") gave GNU 88 in its regions: it
counted Fmemq's consp test after the regrow (3) in both its steps and
its regrow; section 7's summary left out the regrow's 3 and its `jmp'.
This account replaces both.

## Status at the continuation's hand-back

Commits on wip/r467 (pushed): 72abb3b2, aea0267c, c4b5dd79, 4675b93b
(the first session's), 2793e9e3 (the arms of `assoc' and `rassoc' call
Fassoc's whole body; section 8).  Final head 2793e9e3, its release
bin/h467g.

Checks on 2793e9e3's tree: fmt clean; clippy --all-targets
--all-features -D warnings clean (clippy-i1.log); gate profile `cargo
test --lib native_comp' 234 passed, abi.rs's constant-entry test among
them (lib-c4.log); the round's guard, round 458's two guards and the
fixed-arity and mapping/member signal tests, 5 passed plain and under
EMAXX_GC_VERIFY=1 (cli-i1.log, cli-i1-v.log).

Left, for the landing side:
1. `rassoc' of a string key +9.1 (4 real instructions, 5 nops) on every
   path: aea0267c's lisp_eq in `assoc_family::<false>''s loop (section
   8), not removable by the arms' form.
2. Startup +63,801: GNU's EQ in standard_hash_entry and
   hash_table_lookup (about 77,800, the round's code by section 10's
   count) against the round's other code (about 22,000 cheaper) and
   placement (the loader's segments, the chains' steps).  To record as
   GNU's form's cost, or to take lisp_eq's words-first order as a
   deviation (not built or measured).
3. `delq' 11.6 and `member' 3.7 over 5.7's bound: section 12's accounts,
   by name.
4. `delq' under the flag (+9.1, +2.1) and byte code's `gethash' (+7.0):
   GNU's form's cost (section 2).
5. `delq''s arm takes the body in line (c4b5dd79's attribute) where
   r467.txt asks each to keep its function for the arm (section 8).

Disk: the shared volume filled during the final measurements (about
450 MB left); this session deleted its own callgrind files of
intermediate builds (np/cg/h467a, h467c, i1-*, st2's startup profiles,
f-*'s but native-delq, -member and -assoc's) and bin/h467e; the figures
stay in np/np-*.txt and the listings in scratch/r467/acct.

## 13. The landing side's fix: lisp_eq compares the words before the flag

The landing side's decision (after section 10): aea0267c's order cannot
land (startup +63,801, about 77,800 of it the flag's read in
standard_hash_entry and hash_table_lookup; byte code's `gethash' +7.0,
`rassoc' of a string key +9.1).  The cause is Emaxx's flag read, two
dependent loads behind the interpreter where GNU's is one byte of its
globals.  lisp_eq takes native_eq_word's order (section 2): the words
compared first (BASE_EQ), then the flag, then the unwrap of each
argument and BASE_EQ again, recorded by name as the deviation "lisp_eq
compares the words before the flag".  It is EQ's answer on every input:
equal words are one object whether or not either is a symbol with
position; with the flag clear, unequal words are not EQ (lisp.h: BASE_EQ
of the words themselves); with it set, unequal words are EQ only if the
bare symbols are, which the unwrap decides as aea0267c's did.

Scratch: scratch/r467/fix (scr.sh: keep.py then nops.py, labels s-b467a,
s-h467h, s-h467i, s-h467j of one length; st1.sh: a startup run with
instruction counts; startup4.sh: four runs each under env -i from /tmp).
The base bin/b467a measured again in this session.

### Forms built

- A, bin/h467h: `left == right || (flag && { bare(left) == bare(right) })',
  the unwrap by `symbol_with_pos_ref' in line, no attribute.  LLVM still
  makes the header test's constants ready before each eq-table lookup's
  walk (standard_hash_entry's setup: `movabs $0x4000000006000000; lea
  0x39000000(%rdi),%r11; mov %r11,0x20(%rsp)', and the hash and the
  test kind spilled there, 14 real instructions against the base's 9,
  11,792 lookups); a mismatching step reads the flag (4) where the base
  made its tag tests (9).  standard_hash_entry 796,156 -> 835,939.
- C1, bin/h467i: A with `std::hint::cold_path()' at the head of the
  flag-set path (no attribute).  The constants are still hoisted, now as
  two derived constants spilled (setup 16); standard_hash_entry 857,662.
- B, bin/h467j: `left == right || (flag && bare_symbols_eq(left,
  right))', bare_symbols_eq `#[inline(never)]' (the base's out-of-line
  call for the flag-set path, the unwrap in it by `symbol_with_pos_ref'
  as aea0267c has it).  standard_hash_entry's setup is 6 real
  instructions (the interpreter's pointer loaded and spilled, as the
  base does, the entries' bound, the test kind), a step 12 real and no
  executed nop (the base: 12 and a `nopl'), a mismatching step the
  flag's read (5) and the stored-hash test (4 and a nop) where the base
  had its tag tests (9) and the test (4).  standard_hash_entry 749,291,
  hash_table_lookup 664,658 (base 796,156 and 688,438).

  probe (a call; real/nops)    base          A            C1           B
  p-bc-gethash (match)       435.7 431/4  438.7 433/5  439.7 434/5  431.7 427/4
  p-rassoc-str               567.1 527/13 584.1 543/14 578.1 537/14 554.1 511/16
  p-bc-rassoc-str            766.7 751/15 783.7 767/16 777.7 761/16 753.7 735/18
  p-delq-head-t (flag, plain)181.1 150/4  186.1 154/5  189.1 157/5  197.1 165/5
  p-delq-t (flag, plain)     185.2 154/4  197.1 165/5  201.1 170/4  215.1 183/5
  p-assoc-first-t            149.1 119/2  121.1  92/1  121.2  92/1  120.2  91/1
  native-delq (2793e9e3 166.1) 185.1      167.2        168.1        164.2
  native-assoc (165.1)       193.1        165.1        165.2        163.1
  native-member (167.2)      167.1        167.1        167.2        167.1
  startup, four-run mean     111,596,414  111,584,216  (one run      111,468,680
   (base again with B:       111,596,629)  -12,198      with counts  -127,949
                                                        +7,530 on A's)
  text                       13,612,953   13,617,733   13,618,373   13,610,685

A and C1 fail the condition: `gethash' 2 and 3 real instructions dearer
than the base, `rassoc' of a string key 16 and 10 (in
assoc_family::<false>'s loop; not analysed instruction by instruction,
the forms being dropped), native-delq above 2793e9e3's 166.1.  B meets each part
measured here and has the lowest startup; it is taken (c0c7ef4e).
Not built: B with the tag tests in line before the call (`flag &&
(VECTORLIKEP (left) || VECTORLIKEP (right)) && bare_symbols_eq', which
under the flag would spare plain words the call), since the key's tag
is loop-invariant and LLVM hoisted it into the base's setup (`and $0x7;
mov %rcx,0x30(%rsp)'), a cost on every lookup with the flag clear.

What B pays: under the flag, each mismatching compare calls
bare_symbols_eq (`delq' of three mismatches with plain arguments 154 ->
183 real instructions, a match at the head 150 -> 165), where the base's
tag tests spared non-vectorlike words the call; with the flag clear
nothing.  The flag is set while the byte compiler reads and compiles
(bytecomp.el binds `symbols-with-pos-enabled'), so compilation's EQ on
plain words pays the call; no probe of the cost condition measures it.

### Exclusions and their rows (6135d744; scratch mutation build bin/m467b)

The new form makes two exclusions: the flag clear (unequal words not
EQ), and, under the flag, a word that is not a symbol with position is
itself.  Before this round's fix the guard had no row with a vectorlike
object other than a symbol with position under the flag; 6135d744 adds
four (`delq' of `a' from ([a] b a), of [b] from (b [b]), `assoc' of `a'
in (([a] . 1) (a . 2)), `memq' of `b' in ([b] b), each under the flag),
GNU's, the base's and 2793e9e3's answers alike (fix/rows: gnu.out,
b467a.out, h467g.out, 137 lines).

fix/mutate2.py on c0c7ef4e's tree (mutation2.patch; the tree restored
after), R467_MUT chosen at run time, the guard's program (fix/rows/
walks2.el) against GNU's 137 lines:
- 0 (none): 0 lines differ.
- 1, the flag test removed (bare_symbols_eq whenever the words differ):
  11 lines, e.g. `(delq #<symbol a at 5> (a b a))' with the flag nil
  unlinks both `a' cells where GNU unlinks none, `(member b (a #<symbol
  b at 2> c))' from byte code and the interpreter finds the positioned
  symbol with the flag nil.
- 2, SYMBOL_WITH_POS_P's header test removed (any vectorlike read as a
  symbol with position, its first slot taken for the symbol): the guard
  fails at its setup, the native compiler's final pass (a process of the
  same binary and environment) taking its records for their type
  symbols under the flag (native-compiler-error for zz-n, "too many
  arguments to fn_ptr: freloc->R64656c71_delq_0 (got 3 args, expected
  2)").  A second build (bin/m467c, fix/mutate3.py: the mutation kept
  off in the final pass's process, whose command line loads an
  emacs-int-comp file) fails there too: the main process's passes,
  run under the flag, hand the final pass a context it rejects
  ("Wrong type argument: integerp, nil" in comp--compile-ctxt-to-file0).
  So under this mutation no native caller can be made and the guard
  stops at its setup.  The new rows from the interpreter and byte code
  on m467b (fix/rows/v2.el): (b), nil, ([a] . 1) and ([b] b) where GNU
  answers ([a] b), (b [b]), (a . 2) and (b).
- 3, SYMBOL_WITH_POS_P's tag test removed (any word's header read and
  tested): the guard's process dies of a segmentation fault before its
  first row (exit 139); v2.el's rows answer as GNU's (the headers read
  there are not the symbol-with-position header).

### What `delq' and `member' have over GNU's at the final head (c0c7ef4e, bin/h467k)

Section 12's accounts, updated from the final head's instruction-level
profiles (np/cg/x-h467k; listings scratch/r467/acct/h467k-native-*-fn.txt,
aligned with h467g's by insdiff.py); GNU's as section 12's.

`delq': 164.1 against 151.0; bound 154.5, 9.6 over (2793e9e3: 11.6).
direct_native_delq 110 (108 real, 2 executed nops) against Fdelq 98.
Against h467g's listing: the setup loses the flag-set unwrap's hoisted
header constant (`movabs; add; mov %rax,0x30(%rsp)', 3) and the
element's tag kept for it (`mov %r14d,%ecx; and $0x7; mov %rcx,
0x40(%rsp)', 3), and the `jmp' to the quit check goes (1); the
interpreter's pointer is no longer held in %r15 but spilled (`mov
%rcx,0x18(%rsp)', +1) and reloaded by each cell's flag read (+3) and the
quit check (+1).  -2 in all.

  region            Emaxx  GNU  Emaxx only / GNU only
  frame               7     8   GNU: `endbr64'
  ACTIVE_CALL         3+1   0   the floor; `nopw' (nop)
  LIST's consp test   4     4   equal
  setup              14    13   Emaxx: the interpreter loaded and spilled
                                `mov (%rax),%rcx; mov %rcx,0x18(%rsp)'
                                (2), the environment `mov 0x10(%rax),
                                %rax; mov %rax,0x30(%rsp)' (2), PREV and
                                the count `movq $0,0x10(%rsp); xor %ebx,
                                %ebx; xor %r15d,%r15d' against `xor
                                %r14d,%r14d; mov %r14,%r13' (+1).  GNU:
                                the element's tag for its in-line
                                SYMBOL_WITH_POS_P `lea -0x5(%rdi),%edx;
                                and $0x7,%edx; mov %edx,0xc(%rsp)' (3),
                                LIST kept a third time (1).  The Brent
                                power (3 and 3), ELT (1 and 1) and the
                                `jmp' equal.  Net +1
  a cell (x3)        13    12   Emaxx: `mov car; cmp; jne', the flag
                                `mov 0x18(%rsp),%rax; mov (%rax),%rax;
                                mov 0xef0(%rax),%rax; cmpb $1,0x2478
                                (%rax); jne', PREV `mov %r13,0x10(%rsp);
                                mov %r13,%rbx', the step `mov 0x8(%rbp),
                                %r13; dec; jne'.  GNU: `cmpb flag(%rip);
                                mov car; lea; mov %r15,%rsi; je; cmp;
                                je', `mov cdr; mov; mov; sub; jne'.  The
                                flag's three loads against GCC's `lea'
                                and ELT's move: +1 a cell
  a step (x2)         5     5   equal
  quit check          9     8   Emaxx: the interpreter reloaded (+1)
  regrow             10     8   as section 12 (+2)
  exit               12+1  11   as section 12: `nopl' (nop), the `jmp'

Total over Fdelq 12: the floor 3, two nops 2, the setup 1, the cells 3,
the quit check 1, the regrow 2, the exit's jump 1, less `endbr64' 1.
With `<''s 1 and the run's 0.1, 13.1 over GNU; less the bound's 3.5,
9.6 over: nops 2; the interpreter's pointer and the environment (the
setup's 4 against GNU's element tag and third LIST copy, 4, with PREV
and the count's 1; the cells' reload 3, the quit check's 1): 5; the
regrow 2 and the exit's jump 1 (register assignment and layout); `<''s
1; less `endbr64' 1; 0.1 less 0.5.  The cells' reload is this form's:
with the unwrap out of line the interpreter's pointer is live across a
call and LLVM keeps it in a stack slot (h467g held it in %r15).

`member': 167.1 against 160.0; bound 163.5, 3.6 over.  native_memq and
`member''s entry (native_subr_1184) are h467g's instruction for
instruction (insdiff.py: no instruction differs; native_memq reaches
native_eq_word, not lisp_eq); section 12's account stands, the run's
0.2 now 0.1.

## 14. Everything at the final head (c0c7ef4e, bin/h467k)

The base bin/b467a and bin/h467k: directories of one length under bin/.
Labels of one length: probes.sh b467a-f and h467k-f; the native and
scratch probes x-b467a and x-h467k (np/np-x-*.txt, real instructions and
executed nops in fix/nops-x-*.txt; the callgrind files deleted after the
listings above were made).  GNU's native figures from np/np-gnu.txt (the
same binary and runner).  The base was measured again in this session.

Startup, four runs each (fix/startup-fin.txt): base 111,597,231,
111,596,824, 111,597,229, 111,594,855 (mean 111,596,534.8); head
111,469,639, 111,467,024, 111,467,637, 111,471,145 (mean 111,468,861.3):
127,673.5 under the base, so the condition's allowance for placement is
not needed.  By function (one run each with counts, fix/st):
standard_hash_entry 796,156 -> 749,291 (with 12,964 steps against the
base's 12,803: 161 more, the placement section 10 counted, heap symbols
hashed by their offset from LISPSYM; about +1,900 of it), hash_table_lookup
688,438 -> 664,658.

Text: 13,612,953 (base) -> 13,610,685 (head), -2,268 (2793e9e3's tree
13,617,533: lisp_eq's unwrap no longer in line at each call site).

probes.sh (m2/probes/b467a-f.txt, h467k-f.txt), base -> head: apply-11
1,254.6 -> 1,254.6; callint 1,162,714.9 -> 1,162,160.4 (-554.5);
callint-p 16,115.3 -> 16,116.5 (+1.2); dyn-rec 29,540.9 -> 29,540.4;
interp-ignore 2,957.1 -> 2,957.2; killall 33,817.3 -> 33,811.6;
lex-rec 44,502.7 -> 44,398.4 (-104.3); mapcar-bc 33,589.5 -> 33,592.2
(+2.7); native-apply 388.1 -> 388.1; native-funcall 388.1 -> 388.2;
native-mapcar 3,000.7 -> 3,000.8; replace-match 30,267.9 -> 30,276.3
(+8.4); string-match 2,561.8 -> 2,561.7; upcase-unibyte 6,815.0 ->
6,799.0; startup (its one run) 111,626,163 -> 111,502,354.
Two above 2, by function (env/fn.py, fix/fn/*.txt):
- replace-match: PAD min +9.0, of which glibc's malloc_consolidate +7.3
  and unlink_chunk +1.9 (Emaxx's mem_find -0.5, the scan's closure
  -0.3); PAD 1000 -0.3 (malloc_consolidate -0.3).  No function of the
  binary rises: glibc's consolidation of the heap, as round 466 found
  (-6.9 and +10.0 there).  Placement.
- mapcar-bc: PAD min +5.4 (mem_find 0.0 -> 1.0, the bignum remainders
  +0.9 and +0.6, the allocator's alloc +0.6 and dealloc +0.4,
  finish_grow +0.4, bigint_gcd +0.3, pdumper_load +0.3), PAD 1000 +1.0
  (the seeded HashMap's inserts -7.3, pdumper_load -3.4, the bignum
  remainders +2.9 and +2.0, alloc +2.0): functions that move between
  runs of one binary (section 10: the time's bignums, the HashMap's
  random seed, pdumper's probing over symbol addresses); none of the
  round's code.  Section 9 found the same at 2793e9e3 (+2.8).  Not code.

Native probes, base, head, GNU (2793e9e3 in brackets): `delq' 185.2,
164.1, 151.0 [166.1] (bound 154.5, 9.6 over); `assoc' 193.1, 163.1,
167.0 [165.1] (3.9 under GNU's); `member' 167.1, 167.1, 160.0 [167.2]
(bound 163.5, 3.6 over).  The other 40 within 0.1 of the base but
`mapcar' 4,768.8 -> 4,769.0 (real instructions and nops the base's).
Each of the three at or under 2793e9e3's.

The slow paths and kinds sent elsewhere (base -> head; real
instructions): `delq' of a non-list 2,567.8 -> 2,543.8 (-24), dotted
2,638.9 -> 2,608.8 (-29), circular 2,375.3 -> 2,334.4 (-36), a bignum
element 179.1 -> 164.1, a positioned element with the flag nil 179.1 ->
164.1 and t 269.2 -> 233.2, a positioned list nil 194.2 -> 164.2 and t
287.2 -> 233.2; `member' positioned nil 425.1 -> 422.2 (386 and 386), t
348.1 -> 298.2, a string 582.1 -> 580.2 (539 and 539), non-list 2,560.8
-> 2,552.8, dotted 2,633.8 -> 2,625.9, circular 2,356.3 -> 2,348.3;
`assoc' TESTFN 687.2 -> 646.1, string 581.1 -> 560.1, float 761.1 ->
740.1, bignum 1,074.7 -> 1,048.1, positioned key nil 423.1 -> 403.1, t
329.2 -> 272.2, non-list 2,605.8 -> 2,574.9, dotted 2,675.9 -> 2,631.9,
circular 2,393.3 -> 2,344.4, a dotted alist of strings 2,912.9 ->
2,892.9; byte code's `assoc' of the first key 352.7 -> 343.7 and `delq'
380.7 -> 367.7; section 8's arm paths (byte code and the interpreter,
string, float, TESTFN, first key) 8 to 14 real instructions cheaper;
native callers with a handler of their own 20 to 36 cheaper.  None
dearer in real instructions; two equal (`member' positioned with the
flag nil and of a string: the general entry's body, whose real count
is the base's, 3 and 2 fewer executed padding nops).
Byte code's `gethash' on a match 435.7 -> 431.7 (431 -> 427 real);
`rassoc' of a string key 567.2 -> 554.1 (527 -> 511 real, nops 13 ->
16) from native code, 766.7 -> 753.7 from byte code, 2,322.0 -> 2,309.0
from the interpreter; `rassoc' of a symbol 196.2 -> 182.1.
Matches and plain kinds: `assoc' first key 149.1 -> 120.1, a fixnum key
205.2 -> 171.2, a match 204.2 -> 169.1, nil 204.2 -> 169.1, first key
under the flag 149.1 -> 120.1; `delq' at the head 181.1 -> 163.2;
`member''s, native `memq''s and `assq''s within 0.1; byte code's `eq'
equal, `memq' +0.1 (real equal), `eql' -1.0.

Dearer than the base at the final head:
- Plain arguments under the flag: `delq' of three mismatches 185.1 ->
  215.1 (154 -> 183 real), a match at the head 181.2 -> 197.2 (150 ->
  165), `assoc' (Fassq's walk) of a later key 204.1 -> 215.2 (174 ->
  184).  Each mismatching compare under the flag calls bare_symbols_eq
  (section 13: form B's cost), where the base's tag tests spared
  non-vectorlike words the call.  Not in the condition; the flag is the
  byte compiler's while it reads and compiles.
- probes.sh replace-match +8.4 and mapcar-bc +2.7: placement and run
  noise by function, above.

The condition, base against c0c7ef4e: startup's mean 127,673.5 under
the base; `gethash' on a match, `rassoc' of a string key and every slow
path of section 11 cheaper or equal in real instructions; every
probes.sh probe within 2 but replace-match and mapcar-bc, each shown by
function in two environments to be no rise of the binary's code
(callint 554.5 cheaper); native-delq 164.1, native-assoc 163.1 and
native-member 167.1 not dearer than at 2793e9e3.  Met.

Checks on c0c7ef4e's tree: fmt clean; clippy --all-targets
--all-features -D warnings clean (fix/clippy-fix.log); gate profile
`cargo test --lib native_comp' 234 passed, abi.rs's
each_subr_carries_the_constant_entry_of_its_name among them
(fix/lib-fix.log); the round's guard (with 6135d744's rows), round 458's
guard and quit test, the fixed-arity and the mapping/member signal
tests, 5 passed plain and under EMAXX_GC_VERIFY=1 (fix/cli-fix.log,
fix/cli-fix-v.log).

## Status at the fix's hand-back

Commits on wip/r467 (pushed): 72abb3b2, aea0267c, c4b5dd79, 4675b93b,
2793e9e3 (earlier sessions); 6135d744 (Test: a vector is itself under
symbols-with-pos-enabled in the walks), c0c7ef4e (lisp.h: lisp_eq
compares the words before the flag, as native_eq_word does).  Final head
c0c7ef4e, its release bin/h467k.

Left, for the landing side:
1. The deviation by name "lisp_eq compares the words before the flag",
   to be recorded; its comment names it.
2. The flag-set path's cost on plain words (`delq' +30.0 and +16.0,
   `assoc' +11.1, section 14): form B with the tag tests in line before
   the call (section 13, not built) would spare them the call, at the
   risk of the key's tag being hoisted into every eq-table lookup's
   setup as in the base; byte compilation's cost under the flag is not
   measured by any probe.
3. `delq' 9.6 and `member' 3.6 over 5.7's bound (section 13's updated
   accounts), by name.
4. `delq''s arm takes the body in line (c4b5dd79's attribute), as
   section 8 found.
5. Under mutation 2 the guard stops at its setup (no native caller can
   be compiled); its new rows fail from the interpreter and byte code
   (section 13).

## 15. Form B': the tags after the flag (not committed)

The coordinator's request after section 14: plain words under the flag
must not be dearer than the base, nor startup above the base.  B' is
`left == right || (flag && (VECTORLIKEP (left) || VECTORLIKEP (right))
&& bare_symbols_eq (left, right))', GNU's order inside the flag-set path
(EQ tests the flag before SYMBOL_WITH_POS_P's tag), bare_symbols_eq as
c0c7ef4e has it.  Built as bin/h467l (fix/bprime.patch; the worktree
restored to c0c7ef4e after).  Text 13,614,425.  Measured with fix/scr.sh
(label s-h467l; the base's figures are section 14's x-b467a, labels of
one length) and four startup runs each (fix/startup-h467l.txt).

LLVM hoists the key's tag, as it did in the base.  standard_hash_entry's
setup takes `mov (%rsp),%rcx; and $0x7,%ecx; mov %rcx,0x18(%rsp)' again
(9 real and a nop, the base's count), a mismatching step reads the flag
(5) and then the stored hash (4 and a nop) where the base made its tag
tests (9): standard_hash_entry 796,156 -> 792,002 (12,771 steps against
12,803), hash_table_lookup 688,438 -> 689,846.

  probe (a call; real)          base          B (h467k)     B' (h467l)
  startup, four-run mean        111,596,907.5 (c0c7ef4e's   111,562,091.0
                                              -127,674)     -34,816.5
  native-delq (2793e9e3 166.1)  185.2 154     164.1 135     167.2 138
  native-assoc (165.1)          193.1 162     163.1 134     167.2 137
  native-member (167.2)         167.1 138     167.1 138     167.2 138
  p-bc-gethash (match)          435.7 431     431.7 427     435.7 431
  p-rassoc-str                  567.2 527     554.1 511     559.2 515
  p-bc-rassoc-str               766.7 751     753.7 735     758.7 739
  p-in-rassoc-str               2322.0 2264   2309.0 2248   2314.0 2252
  p-delq-t (flag, 3 mismatches) 185.1 154     215.1 183     185.2 156
  p-delq-head-t (flag, head)    181.2 150     197.2 165     178.1 148
  p-assoc-t (flag, later key)   204.1 174     215.2 184     186.1 155
  p-assoc-first-t               149.1 119     120.1 91      123.2 94
  p-member-t, p-member-first-t  179.1, 107.2  179.1, 107.1  179.1, 107.2

B' fails both parts; not committed (the coordinator's stop).
- The flag clear: native-delq 167.2 against 2793e9e3's 166.1 (+1.1),
  native-assoc 167.2 against 165.1 (+2.1).  The element's tag, which
  only the flag-set path reads, is hoisted out of the walk into each
  call's setup.  direct_native_delq 110 -> 113: `mov %r14d,%eax; and
  $0x7,%eax; mov %rax,0x28(%rsp)', the rest h467k's but for register
  names (insdiff.py; acct/h467l-native-delq-fn.txt).  assq_family::<true>
  81 -> 85: the key's tag `mov %esi,%r9d; and $0x7,%r9d; mov
  %r9,0x28(%rsp)' and LIST spilled once more `mov %rdx,0x30(%rsp)'
  (acct/h467l-native-assoc-fn.txt).  The native-assoc probe's elements
  are not conses, so it runs no EQ at all and pays the setup alone.
  (GNU's Fdelq hoists its element's tag too, section 13, so against
  GNU's count this is no excess; the bar here is 2793e9e3's figure.)
  Startup (34,817 under the base), gethash on a match (431 = 431 real)
  and `rassoc' of a string key (-12 real) meet the condition.
- The flag set: `delq' of three mismatches with plain arguments, 156
  real instructions against the base's 154 (+2).  A mismatching cell
  under the flag (acct/h467l-delq-t-fn.txt, acct/b467a-delq-t-fn.txt):
  B' reads the whole flag `mov 0x10(%rsp),%rax; mov (%rax),%rax; mov
  0xef0(%rax),%rax; cmpb $1,0x2478(%rax); jne' (5), then ELT's tag
  `cmpl $5,0x30(%rsp); je' and the car's `mov; and; cmp; jne' (6).  The
  base tests the tags first and, for plain words, reads only the
  interpreter's state `mov (%rdi),%rax' (1) before them, the rest of the
  flag never: 15 real and a nop a cell against B''s 19.  +4 a cell, 12
  over three cells, of which `delq''s entry in line (c4b5dd79) pays back
  10.  The match at the head (148 against 150) and `assoc''s later key
  (155 against 174) meet the condition.
The cause is the one section 10 named: Emaxx's flag is two dependent
loads behind the interpreter where GNU's is one byte of its globals.
Testing it before the tags makes each plain mismatching compare under
the flag pay it; testing the tags first (the base's order) needs the
tags hoisted out of the walks, which the flag-clear part pays on every
call.  B (c0c7ef4e) stays the head.

Status after section 15: no commit; wip/r467 stays at c0c7ef4e (pushed).
B''s release bin/h467l and its patch fix/bprime.patch are kept for the
landing side; its callgrind files are deleted.

## 16. B' taken: lisp_eq tests the tags after the flag (90625f91)

The landing side's decision after section 15: the standing cost
condition is base-relative (every probe within 2 a unit of the base,
startup not above it), and B' meets it where B does not (B: `delq' under
the flag +30.0 and +16.0, `assoc' +11.1); the bars of "not dearer than
2793e9e3" and "real instructions" were the coordinator's, not the
condition's.  B' is also nearer GNU's EQ: SYMBOL_WITH_POS_P's tag in
line after the flag, ELT's tag hoisted into the walk's setup as GCC
does in Fdelq.  fix/bprime.patch applied on c0c7ef4e and committed as
90625f91 ("lisp.h: lisp_eq tests the tags after the flag, as EQ does").

Checks on 90625f91's tree: fmt clean; clippy --all-targets
--all-features -D warnings clean (fix/clippy-bp.log); gate profile
`cargo test --lib native_comp' 234 passed, abi.rs's
each_subr_carries_the_constant_entry_of_its_name among them
(fix/lib-bp.log); the round's guard, round 458's guard and quit test,
the fixed-arity and the mapping/member signal tests, 5 passed plain and
under EMAXX_GC_VERIFY=1 (fix/cli-bp.log, fix/cli-bp-v.log).

The tag test's exclusion and why no row is added.  Under the flag, two
unequal words of which neither is vectorlike are not EQ without the
call.  Removing the test gives c0c7ef4e's lisp_eq exactly (`git diff
c0c7ef4e 90625f91': the one `&& (left.is_vectorlike() ||
right.is_vectorlike())' line and the comment), so c0c7ef4e's release
bin/h467k is that mutation build.  It answers as the head does on the
guard's 137 lines (fix/rows: h467k.out and h467m.out identical, both
GNU's gnu.out); bare_symbols_eq takes a non-vectorlike word for itself,
so the test changes no answer, only the cost, and no row can fail
without it.  No row is added.

Release: bin/h467m (env/relbuild.sh's recipe at -j2, relbuild2.sh).
Text 13,614,425 (base 13,612,953, +1,472; c0c7ef4e 13,610,685).
Labels of one length: probes.sh b467a-h and h467m-h; native and scratch
probes y-b467a and y-h467m (np/np-y-*.txt, fix/nops-y-*.txt); GNU's
native figures from np/np-gnu.txt.  The base measured again.

Startup, four runs each (fix/startup-bp.txt): base 111,596,442,
111,596,266, 111,595,507, 111,596,471 (mean 111,596,171.5); head
111,562,449, 111,562,260, 111,564,178, 111,563,311 (mean 111,563,049.5):
33,122.0 under the base.  By function (one run each with counts):
standard_hash_entry 796,156 -> 792,002 (the key's tag hoisted into the
setup again, as in the base, 9 real and a nop; a mismatching step reads
the flag, 5, where the base made its tag tests, 9; 12,771 steps against
12,803), hash_table_lookup 688,438 -> 690,006.

probes.sh (m2/probes/b467a-h.txt, h467m-h.txt), base -> head: apply-11
1,254.6 -> 1,254.6; callint 1,162,716.2 -> 1,161,905.1 (-811.1);
callint-p 16,114.5 -> 16,116.0 (+1.5); dyn-rec 29,541.1 -> 29,541.2;
interp-ignore 2,957.0 -> 2,957.1; killall 33,816.5 -> 33,819.8 (+3.3);
lex-rec 44,503.3 -> 44,510.2 (+6.9); mapcar-bc 33,580.7 -> 33,590.1
(+9.4); native-apply 388.1 -> 388.2; native-funcall 388.1 -> 388.1;
native-mapcar 3,000.7 -> 3,000.6; replace-match 30,268.0 -> 30,269.1
(+1.1); string-match 2,561.7 -> 2,561.6; upcase-unibyte 6,814.9 ->
6,802.0; startup (its one run) -> 111,592,875.
Three above 2, by function (env/fn.py, fix/fn/bp-*.txt):
- killall: PAD min +1.8, PAD 1000 +3.2; direct_get +2.0 in both
  (152.0 -> 154.0).  Instruction by instruction (keep.py at 2000 and
  6000, acct/*-killall-get.txt, insdiff.py): direct_get is the base's
  instruction for instruction but for LISPSYM's address in an immediate
  and an executed padding `nop', 2 a unit (the JCC-erratum alignment);
  its real instructions are the base's.  Layout.  (c0c7ef4e's
  direct_get was 147: no tag test in line.)
- lex-rec: PAD min +7.4, PAD 1000 +4.1; live_small_vector_holding
  +10.3 and +6.5, the conservative scan's candidates falling at other
  places in their blocks (section 9); every other function of the
  binary lower or within 0.5 (marked_last -1.7 and -1.1, mem_find and
  the scan's closure -0.6).  Placement.
- mapcar-bc: PAD min +5.8, PAD 1000 -2.0: the seeded HashMap's inserts,
  pdumper_load, the bignum remainders, mem_find, moving between runs as
  sections 9 and 14 found (the base itself read 33,589.5 and 33,580.7
  in two runs of this session).  Not code.

Native probes, base, head, GNU: `delq' 185.2, 167.1, 151.0 (bound 154.5,
12.6 over); `assoc' 193.1, 167.1, 167.0 (0.1 over GNU's, within the
bound of 170.5); `member' 167.1, 167.2, 160.0 (bound 163.5, 3.7 over).
The other 40 within 0.1 of the base, real instructions the base's.

The slow paths and kinds sent elsewhere (base -> head; real): `delq' of
a non-list 2,567.8 -> 2,547.7 (-18), dotted 2,638.9 -> 2,614.9 (-20),
circular 2,375.3 -> 2,341.3 (-26), a bignum element 179.2 -> 167.2, a
positioned element with the flag nil 179.1 -> 167.1 and t 269.2 ->
242.2, a positioned list nil 194.2 -> 167.1 and t 287.2 -> 254.1;
`member' positioned nil 425.1 -> 425.2 (386 and 386), t 348.2 -> 327.1,
a string 582.1 -> 582.1 (539 and 539), non-list 2,560.7 -> 2,557.8,
dotted 2,633.9 -> 2,630.8, circular 2,356.3 -> 2,353.3 (real the
base's, 3 fewer nops each); `assoc' TESTFN 687.1 -> 645.1, string 581.1
-> 554.1, float 761.1 -> 734.1, bignum 1,066.6 -> 1,042.1, positioned
key nil 423.1 -> 397.1, t 329.1 -> 284.1, non-list 2,605.7 -> 2,577.8,
dotted 2,675.9 -> 2,640.9, circular 2,393.3 -> 2,352.4, a dotted alist
of strings 2,912.9 -> 2,894.0; byte code's `assoc' of the first key
352.7 -> 346.6 and `delq' 380.7 -> 368.6; section 8's arm paths 5 to 9
real instructions cheaper; native callers with a handler of their own
25 to 36 cheaper.
Byte code's `gethash' on a match 435.7 -> 435.7 (431 and 431 real);
`rassoc' of a string key 567.2 -> 559.2 (527 -> 515) from native code,
766.7 -> 758.7 from byte code, 2,322.0 -> 2,314.0 from the interpreter;
of a symbol 196.1 -> 172.1.
The flag-set paths with plain arguments: `delq' of three mismatches
185.1 -> 185.1 (154 -> 156 real, 2 fewer nops), a match at the head
181.2 -> 178.1 (150 -> 148), `assoc' of a later key 204.1 -> 186.1
(174 -> 155), its first key 149.1 -> 123.1; `member' under the flag
179.1 -> 179.2, first 107.2 -> 107.2.
Matches and plain kinds: `assoc' first key 149.1 -> 123.1, a fixnum key
205.1 -> 174.1, a match 204.1 -> 172.1, nil 204.1 -> 172.1; `delq' at
the head 181.2 -> 166.1; `member''s, native `memq''s and `assq''s
within 0.1; byte code's `eq', `memq' equal, `eql' -0.1.
Every probe within 2 a unit of the base but the three probes.sh rises
above, each shown by function in two environments to be layout,
placement or run noise; startup under the base.  The condition is met.

### What `delq' and `member' have over GNU's at 90625f91 (bin/h467m)

Listings acct/h467m-native-delq-fn.txt and -member-fn.txt (B''s two
builds, h467l and h467m, are instruction for instruction alike).

`delq': 167.1 against 151.0; bound 154.5, 12.6 over.
direct_native_delq 113 (111 real, 2 executed nops) against Fdelq 98.
Against section 13's h467k table only the setup changes: ELT's tag is
kept for the flag-set path's VECTORLIKEP, `mov %r14d,%eax; and
$0x7,%eax; mov %rax,0x28(%rsp)' (3), as GCC keeps it (`lea
-0x5(%rdi),%edx; and $0x7,%edx; mov %edx,0xc(%rsp)').  A cell with the
flag clear is h467k's: `mov car; cmp; jne', the flag's read `mov
0x10(%rsp),%rax; mov (%rax),%rax; mov 0xef0(%rax),%rax; cmpb $1,0x2478
(%rax); jne', PREV's two moves and the step.

  region            Emaxx  GNU  Emaxx only / GNU only
  frame               7     8   GNU: `endbr64'
  ACTIVE_CALL         3+1   0   the floor; `nopw' (nop)
  LIST's consp test   4     4   equal
  setup              17    13   Emaxx: the interpreter loaded and spilled
                                (2), the environment loaded and spilled
                                (2), PREV and the count in three
                                instructions against GNU's two (+1);
                                GNU: LIST kept a third time (1).  ELT's
                                tag (3 and 3), the Brent power (3 and 3),
                                ELT (1 and 1), the `jmp' equal.  Net +4
  a cell (x3)        13    12   the flag's three loads against GCC's
                                `lea' and ELT's move: +1 a cell
  a step (x2)         5     5   equal
  quit check          9     8   the interpreter reloaded (+1)
  regrow             10     8   +2 (section 12)
  exit               12+1  11   `nopl' (nop), the `jmp' (+1)

Total over Fdelq 15: the floor 3, two nops 2, the setup 4, the cells 3,
the quit check 1, the regrow 2, the exit's jump 1, less `endbr64' 1.
With `<''s 1 and the run's 0.1, 16.1 over GNU; less the bound's 3.5,
12.6 over: nops 2; the interpreter's pointer and the environment 8 (the
setup's 4, the cells' reload of the spilled pointer 3, the quit check's
1); PREV and the count against LIST's third copy 0; the regrow 2 and
the exit's jump 1 (register assignment and layout); `<''s 1; less
`endbr64' 1; 0.1 less 0.5.  The interpreter's pointer is spilled
because it lives across the out-of-line bare_symbols_eq call (h467g held
it in %r15); the environment is a parameter of the body for maybe_quit
(1.3 item 1).

`member': 167.2 against 160.0; bound 163.5, 3.7 over.  native_memq and
`member''s entry are h467g's instruction for instruction (insdiff.py:
none differs; native_memq reaches native_eq_word, not lisp_eq);
section 12's account stands, the run's 0.2.

## Status at the hand-back after section 16

Commits on wip/r467 (pushed): 72abb3b2, aea0267c, c4b5dd79, 4675b93b,
2793e9e3, 6135d744, c0c7ef4e, 90625f91 (lisp.h: lisp_eq tests the tags
after the flag, as EQ does).  Final head 90625f91, its release
bin/h467m.  The callgrind files of sections 13 to 16 are deleted; the
listings are in scratch/r467/acct.

Left, for the landing side:
1. The deviation by name "lisp_eq compares the words before the flag"
   (the tags and the call after the flag are GNU's order).
2. `delq' 12.6 and `member' 3.7 over 5.7's bound (the accounts above).
3. `delq''s arm takes the body in line (c4b5dd79's attribute), section 8.
4. Under section 13's mutation 2 the guard stops at its setup; its new
   rows fail from the interpreter and byte code.

## 17. The review's fixes (b5866d78, 6d0eceda, 90a71b95): stopped at the condition

Decisions in briefs/r467-fix2.txt after m2/r467-review.md (F1 to F4).
- b5866d78 "lisp.h: lisp_eq tests the tags before the flag, as before"
  (F1, F2): lisp_eq and bare_symbols_eq are 27cc3628's text again; the
  round's net change to them is the comment, which records the
  deviation "lisp_eq tests the tags before the flag".  The library's
  ordinary_memq_skips_symbol_with_position_mode_resolution passes
  (fix/f1-test.log).
- 6d0eceda "fns.c: delq's arm calls Fdelq, a function of its own" (F3):
  `delq' is `#[inline(never)]' and private again, its body
  `delq_body' `#[inline(always)]', which `delq' and direct_native_delq
  take in line.  Release bin/h467n: `collections::delq' is a symbol
  again and direct_native_delq calls nothing named delq.  Gate profile
  `cargo test --lib native_comp' 234 passed, abi.rs's constant-entry
  test among them (fix/lib-r2.log).
- 90a71b95 "fns.c: say what assoc_family's attribute keeps" (F4).

Release bin/h467n (90a71b95's tree, relbuild.sh's recipe at -j2), text
13,614,665.  Labels v-b467a, v-h467n; probes.sh b467a-i, h467n-i.

The condition fails in two parts; per the brief, stopped there.
1. The flag-set paths in real instructions: the review's twenty-element
   `delq' under the flag (rv-delq-t20) 568.1 -> 561.2 a unit but 520 ->
   532 real (+12); with the flag clear (rv-delq-20) the same, 568.2 ->
   561.1, 520 -> 532.  The three-element probes pass (p-delq-t 185.1 ->
   176.2, 154 -> 147 real; p-delq-head-t 150 -> 142; p-assoc-t 174 ->
   150; rv-assoc-t20 588 -> 564).  Why, cell by cell (native-delq's
   listings, acct/b467a-native-delq-fn.txt and h467n-native-delq-fn.txt):
   the base's out-of-line `delq' keeps the interpreter in %rdi and each
   cell's first link of the flag's read is `mov (%rdi),%rax'; in
   direct_native_delq, c4b5dd79's entry with the body in line, the
   interpreter's pointer (from ACTIVE_CALL) lives in a stack slot and
   each cell reloads it, `mov 0x10(%rsp),%rax; mov (%rax),%rax': 16 real
   instructions a mismatching cell against 15 and a nop.  +1 real a
   cell, 20 over twenty cells, of which the entry in line pays back 8.
   With lisp_eq's tags first (F1's decision), the load stays in every
   cell (LLVM speculates it above the tag tests, as in the base); B''s
   flag-first form had the same reload but was dearer by the flag's
   other loads.
2. Startup: four runs each (fix/startup-r2.txt) base mean
   111,597,252.2, head 111,599,360.8: +2,108.6.  By function (one run
   each, fix/st): +2,959 in all; standard_hash_entry +3,446 and
   hash_table_lookup +434 are the base's code instruction for
   instruction (insdiff.py: only counts differ), with 103 and 19 more
   chain steps (heap symbols hashed by their offset from LISPSYM,
   section 10's placement); the round's code is lower (`delq' -213:
   direct_native_delq +6,931, collections::delq -6,814, native_subr_1177
   -330; `assoc' -529); the rest run noise (pdumper_load -758, the
   seeded HashMap +578).  Above the base only by placement, but the
   brief's condition is the four-run mean itself.

Measured before stopping (base -> head): native-delq 185.1 -> 176.2
(GNU 151.0; bound 154.5, 21.7 over), native-assoc 193.2 -> 168.1
(167.0, within 170.5), native-member 167.1 -> 167.2 (160.0, 3.7 over);
gethash on a match 435.6 -> 435.7 (431 = 431 real); `rassoc' of a
string key 567.1 -> 569.1 (527 = 527 real, nops 13 -> 15), byte code
766.7 -> 768.7, interpreter 2,322.0 -> 2,324.0; rv-assoc-20 619.1 ->
594.1; byte-compiling seq.el 364,692,991 -> 364,183,377 and ring.el
229,264,262 -> 229,181,902 (the .elc files identical); probes.sh within
2 but lex-rec +12.4 (not yet by function) and callint -778.1.

Not done (stopped): the assoc mutations 3 and 4 on each copy of
Fassoc's first line (fix/mutate5.py and fix/rows/walks3.el prepared:
the mutation active only once the guard's setup has made the marker
file); fn.py for lex-rec; the accounts at h467n.  Running when this was
written, both started by this session: fix/chain3.sh (pid 11946: the
whole library `cargo test -j3 --lib', 775 tests passed and none failed
so far, then the guards plain and under EMAXX_GC_VERIFY=1 and clippy,
into fix/lib-all.log, cli-r2*.log, clippy-r2.log) and fix/m-r2.sh (pid
12042: the remaining native and scratch probes into np/np-v-*.txt).

Status: wip/r467 at 90a71b95, pushed.  The landing side's choice: take
the in-line entry's per-cell reload (and startup's placement) by name,
or have native code's entry call Fdelq out of line (`delq' back near
the base's 185), or another form of the entry.

### Section 17 continued: the landing side's decision and the rest

The two failures, decided by the landing side:
1. Recorded by name, "direct_native_delq keeps the interpreter in a
   stack slot", under the found item "the flag read of three loads":
   +1 real instruction a mismatching cell (16 against the base's 15 and
   a nop), a spill by LLVM's register assignment whose reloaded link
   `mov 0x10(%rsp),%rax' is the first of the flag's three-load read
   (the base's `mov (%rdi),%rax'), the same with the flag clear.  Units
   are lower at every length measured (3 cells 185.1 -> 176.2, 20 cells
   568.2 -> 561.1); real instructions lower up to the 8th cell and dearer
   from the 9th (the entry in line pays back 8).  No source change.
2. Startup +2,108.6 on four-run means, accepted as placement on rounds
   464's and 465's precedent (929 and 4,287 over the base): by function
   (fix/st, one run each) +2,959, standard_hash_entry +3,446 and
   hash_table_lookup +434 with the base's instructions and 103 and 19
   more chain steps (heap symbols hashed by their offset from LISPSYM),
   the round's code lower (`delq' -213, `assoc' -529), pdumper_load -758
   and the seeded HashMap +578 run noise.

b. Fassoc's first line mutated in each copy (fix/mutate5.py, bin/m467e,
   R467_MUT at run time, active only once the guard's setup has written
   a marker file: fix/rows/walks3.el is the guard's program with that one
   form after the setup; the tree restored after the build, `git status'
   clean).  Against GNU's 137 lines:
   - 0: 0 lines.
   - 31, assoc_family's NILP (testfn) removed: 6 lines, from byte code
     and the interpreter (the arm), e.g. `(assoc 1 ((0) (1))
     zz-signal-at-1)' answers (1) where GNU signals zz-err, `(assoc 1
     ((1)) car)' answers (1) where GNU signals wrong-number-of-arguments.
   - 32, native_assoc's: 9 lines, the same rows from native callers (no
     handler, a handler, native `mapcar', `funcall', `apply').
   - 41, assoc_family's eq_comparable_value removed (every key with no
     TESTFN to Fassq): 5 lines from byte code and the interpreter, e.g.
     `(assoc "b" (("a" . 1) "b" ("b" . 2)))' answers nil where GNU finds
     ("b" . 2), `(assoc 1.5 ((1 . 1) (1.5 . 2)))' nil.
   - 42, native_assoc's: 4 lines, the same rows from native callers.
c. lex-rec by function (fix/fn/r2-lex-rec-*.txt): PAD min +11.1, PAD
   1000 +5.3; the only function above 0.4 is live_small_vector_holding
   (+13.5, +8.4), the conservative scan (sections 9 and 16, the review's
   6c: the same calls, code identical, more work); none of the round's
   code rises.  Placement.
d. Accounts at h467n (acct/h467n-native-*-fn.txt; GNU's as section 12).
   `delq': 176.2 against 151.0; bound 154.5, 21.7 over.
   direct_native_delq 122 (120 real, 2 nops) against Fdelq 98: frame 7/8
   (GNU's `endbr64'); ACTIVE_CALL 3+1 nop/0 (5.7's floor); LIST's consp
   test 4/4; setup 17/13 (+4: the interpreter loaded and spilled 2, the
   environment loaded and spilled 2, PREV and the count +1, GNU's third
   LIST copy -1; ELT's tag 3/3, the Brent power 3/3, ELT, `jmp' equal);
   a mismatching cell 16/12 x3: `mov car; cmp; jne' 3/3 (GCC's `cmp;
   je'), the interpreter reloaded and its state `mov 0x10(%rsp),%rax;
   mov (%rax),%rax' against GCC's `lea' and ELT's move (2/2), ELT's tag
   `cmpl $5,0x30(%rsp); je' and the car's `mov; and; cmp; jne' (6)
   against GNU's flag byte `cmpb flag(%rip); je' (2), PREV 2/2, the step
   3/3: +4 a cell; the tortoise 5/5 x2; the quit check 9/8 (the
   interpreter reloaded); the regrow 10/8; the exit 12+1 nop/11 (a
   `jmp').  +24 over Fdelq; with `<''s 1 and the run's 0.2, 25.2 over
   GNU.  Over the bound, 21.7: the deviation "lisp_eq tests the tags
   before the flag" 12 (4 a cell, three cells); nops 2; the setup 4 and
   the quit check's reload 1 (the interpreter's spill, the environment
   parameter of 1.3); the regrow 2 and the exit's `jmp' 1 (register
   assignment, layout); `<''s 1; less `endbr64' 1; 0.2 less 0.5.  The
   cells' reload is the recorded "direct_native_delq keeps the
   interpreter in a stack slot" (against GNU it pairs with GCC's two
   moves; against the base it is the +1 a cell); ACTIVE_CALL's 3 is
   5.7's floor.  Recorded deviations: 12 + the floor 3.
   `member': 167.1 against 160.0; bound 163.5, 3.6 over.  native_memq
   and `member''s entry are h467g's instruction for instruction
   (insdiff.py: none differs; native_memq reaches native_eq_word, not
   lisp_eq); section 12's account stands: the entry 14 against
   Fmember's 22, the cells 3 under (native_eq_word's words first, the
   recorded "native_eq_word compares the words before the flag"), the
   quit check 7 over (runtime_maybe_quit's TLS re-read and loads), the
   steps and regrow 6 and two nops over, the setup 3 over.
a. chain3 (pid 11946, started by this session) was still running at
   hand-back: the whole library `cargo test -j3 --lib' (dev profile) had
   passed 1,015 tests with one failure,
   eval_02::byte_compile_file_reports_an_unwritable_target_like_gnu,
   which makes its target directory mode 0555 and expects the write to
   fail; this session runs as root (uid 0), for whom it succeeds (the
   gate runs as a user other than root; the round touches no file code).
   About 60 tests pass each ten minutes on this shared machine, so the
   suite, then the guards plain and under EMAXX_GC_VERIFY=1 and clippy,
   will finish hours later into fix/lib-all.log, cli-r2.log,
   cli-r2-v.log and clippy-r2.log.  m-r2 (pid 12042) finished: its
   native and scratch probes are in np/np-v-*.txt and fix/nops-v-*.txt.

Status: wip/r467 at 90a71b95 (pushed); no source change after it.  The
callgrind files are deleted.  Left: chain3's results (above), to be read
from its logs; the deviations to record by name: "lisp_eq tests the tags
before the flag", "direct_native_delq keeps the interpreter in a stack
slot" (under "the flag read of three loads"), "native_eq_word compares
the words before the flag"; `delq' 21.7 and `member' 3.6 over 5.7's
bound.
m-r2's other probes at h467n (base -> head): every native probe within
0.1 but `delq' and `assoc' (cheaper); every slow path cheaper or within
2 a unit; dearer: `rassoc' of a string key +2.0 from native code, byte
code and the interpreter (real equal, two padding nops), the arms'
`assoc' of a string or a float +1.0 (byte code and the interpreter, +1
real: Fassoc's loop in assoc_family::<true> at the base's lisp_eq), the
interpreter's TESTFN arm +1 real and 5.0 cheaper.

## Landing

- The review's findings: F1 (the library's symbols-with-pos test)
  fixed by b5866d78, which restores the base's lisp_eq text; F2
  recorded by name in the entry ("direct_native_delq keeps the
  interpreter in a stack slot"); F3 fixed by 6d0eceda (`delq''s arm
  calls a function of its own, the body `#[inline(always)]'); F4 by
  90a71b95.  The re-check at 90a71b95 passed F1, F3, F4 and the
  mutations, corrected the payback to 11 (F6), found F5 (recorded by
  name, "assoc_family's exit jump") and a comment nit (a001b40d).
- The root library run (chain3) was stopped at 1,021 passed: it was
  slow, and as root eval_02's unwritable-target test cannot pass; the
  non-root gate covers the library.
- Gate r467b on 90a71b95 (non-root, gate profile): 3,916 passed,
  0 failed, 2 ignored; cli 30, cli_parity 310, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.
- Audit against 27cc3628 at a001b40d: no hard finding, 448 changed
  lines, tests +1, assertions +2/-1 (abi.rs's count).  Clippy clean on
  90a71b95, rustfmt clean on a001b40d; the guard passed on the gate
  profile plain and under EMAXX_GC_VERIFY=1.
- Landed: fba70e7f (handover entry), 4fbf3541 (the CI of round 466).
- CI dispatched on 4fbf3541: runs 51814367520 and 51814380187.
- CI on 4fbf3541 passed on the first attempt: rust 51814367520 (3,916
  library, 375 integration, 63 binaries', doc 9 and 18); frozen
  51814380187, 7,928 of 7,928 matching, eglot passed on both sides,
  bodies 1.006.  The note is scratch's r467-ci.md, landing with round
  468.
