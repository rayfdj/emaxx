# Round 458: the D4 plan's stage S9, `assoc' and `delq' (M2, D4)

Worktree /home/user/emaxx-r458, branch wip/r458, from f14bb1e8 (round
457's code, its handover and the CI note).  Plan:
docs/plans/d4-native-subrs.md §1, §3.1, S9 (nothing of S10).  GNU:
/home/user/emacs (636f166c).  Base release: bin/r457, the copy bin/b458
(byte-identical, a directory name as long as r458's).  Scratch:
scratch/r458/.

## First: the measured account (before any code)

Tools (scratch/r458): cgrun.sh, callgrind --dump-instr=yes of a probe
at a given N under unit.py's environment (GNU under ulimit -v 3000000
and timeout 60); cgi.py, the per-instruction self cost an iteration of
two such runs ((N2 run - N1 run) / (N2 - N1)), by function, with each
counted instruction beside objdump's line.  The probes are the tree's
tools/perf/probes/native-assoc.el and native-delq.el, 100000 and
300000 iterations.  Annotated listings: acct-base-assoc.txt,
acct-gnu-assoc.txt, acct-base-delq.txt, acct-gnu-delq.txt.

Totals: native-assoc 231.16 (base) against 167.03 (GNU); native-delq
186.12 against 151.01, as round 457 recorded (231.1, 186.1).

### native-assoc, an iteration

| piece | base | GNU |
|---|---|---|
| the loop (the probe's native function) | 28 | 28 |
| `<' (native_subr_1285 / Flss) | 27 | 26 |
| the wrapper native_subr_1180 | 19 | 0 |
| direct_assoc_family / Fassoc | 42 | 29 |
| eq_comparable_value (out of line) / inline in Fassoc | 18 | (3 of the 29) |
| direct_assq_family / Fassq | 97 | 84 |
| the call of `assoc' in all | 176 | 113 |

The call is 63 over GNU's: wrapper 19, the Fassoc layer 31, the Fassq
walk 13.

**The wrapper (19, GNU 0).**  GNU's native code calls Fassoc through
the freloc slot with nothing between.  Emaxx: frame (sub, add: 2),
ACTIVE_CALL's read and null test (3), the interpreter and environment
(2), the arm's three-word array stored (3) and the argument moves for
`direct_assoc_family(interp, &[k, a, t], env, true)' (3), the family's
CAR flag (1), the call (1), the Result's test (2), the value's move and
the return (2).  None of it is GNU's work: the array, the flag and the
Result are Emaxx's conventions (the arm's `&[Value; 3]', a family
shared with `rassoc'), the active call its interpreter parameter.

**The Fassoc layer (42 + 18 = 60, GNU 29).**  GNU's Fassoc: endbr
(1), six pushes and the frame (7), the stack protector's store (2) and
check (3), two argument moves (2), eq_comparable_value inline (mov,
and $7, je: 3, the symbol tag), NILP (testfn) (2), the frame popped and
`jmp Fassq' (9).  Emaxx's direct_assoc_family: six pushes and the frame
(7), the environment spilled (1), KEY, ALIST and TESTFN read back from
the array (3), testfn's test and branch (2), the interpreter and the key
spilled (2), then for the branch: the CAR flag kept (1), the
interpreter's globals loaded for the flag (1), the key moved (2), the
call of eq_comparable_value (1) and its answer tested (2); a second
array [KEY, ALIST] stored (2), the CAR flag (1), the slice's address
and length (2), interpreter and environment (2), the call (1), the
Result moved (1), a jump (1); the frame popped and `ret' (9).
eq_comparable_value (18) decodes the whole `kind': the fixnum test (4),
a bit-mask test of the tag for the kinds that cannot be symbols (5), an
alignment no-op (1), the symbol tag (2), the unbound marker's compare
(2), true and return (2); GNU's is the tag test alone for a symbol (3).
GNU's own work in it: the prologue and epilogue (15 in GNU, 16 here),
the testfn test (2) and the key's symbol test (3).  The rest (about 40)
is the array convention twice, the family flag, the out-of-line kind
decode and the spills, none of it GNU's.  The order is `testfn nil, then
eq_comparable_value' where GNU's is `eq_comparable_value (key) && NILP
(testfn)' (both pure tests; not observable).

**The Fassq walk (97, GNU 84).**  The same walk (FOR_EACH_TAIL's
schedule, three non-cons elements skipped, one quit check at the
second step, the circularity compare at the third, CHECK_LIST_END).
Emaxx's extra: need_args (cmp, ja: 2), the family's want_car test (2)
and the car/cdr offset made from it (3), KEY and ALIST read from the
slice (2), five spills for the quit closure (5), the key's tag kept for
EQ (2); GNU's extra: endbr (1), a different allocation of the CONSP
tests.  So 13: the slice and the family flag (9), spills (5), less 1.

### native-delq, an iteration

| piece | base | GNU |
|---|---|---|
| the loop | 27 | 27 |
| `<' | 27 | 26 |
| the wrapper native_subr_1177 | 15 | 0 |
| delete_from_list / Fdelq | 117 | 98 |
| the call of `delq' in all | 132 | 98 |

**The wrapper (15).**  push (frame), ACTIVE_CALL (3), two argument
moves and the interpreter (3), the comparison `Eq' as a constant (xor:
1), the call (1), an alignment no-op (1), the Result's test (2), the
value moved (1), pop and ret (2).  None of it GNU's.

**The walk (117, GNU 98).**  A cell of (1 2 3) costs 18 against GNU's
12: EQ is the word compare (2), ELT's vectorlike test read again from a
stack slot (2) and the car's vectorlike test (4, and an alignment
no-op), where GNU reads `symbols_with_pos_enabled' (cmpb, je: 2) and
compares the words (2); `prev = Some (tail)' is a store and a flag byte
(2) where GNU's `prev = tail' is one move.  Before the walk: the
`DeleteListComparison' tested (2: delete_from_list is shared with
Fdelete's list case, where GNU has two functions), the interpreter's
globals spilled for the flag (2), the iterator's state spilled (5).
GNU's own work Emaxx does not do: **FOR_EACH_TAIL's maybe_quit** (5 at
the walk's one quit point): delete_from_list walks with
`cycled_no_quit', so a pending quit is not taken inside `delq' where
GNU takes it.  That is a fault (the brief: quit checks where
FOR_EACH_TAIL has them); Fdelete's list case shares the walk.

### What each piece is (summary)

- `assoc': 19 in the wrapper (array, flag, Result: Emaxx's), 31 in the
  Fassoc layer (the kind decode 15, the arrays and the flag about 16),
  13 in the walk (the slice and the flag 9, spills 4).  The body is
  GNU's Fassoc in structure already (branch, walk, element skip, test
  order, end check); the count is in the conventions around it.
- `delq': 15 in the wrapper, 19 in the walk (EQ's order 6 a cell, the
  Option, the shared function's flag and spills), less the 5 of the
  quit check it omits.

## Tests first

Exploration program: scratch/r458/cli/t1.el (GNU gnu1.out, base
base1.out).  GNU under ulimit -v 3000000 and timeout 60.

### Guard (1ed0237e): native_byte_compiled_and_interpreted_assoc_and_delq_answer_as_fns_c

tests/cli_parity.rs.  `assoc', `delq' and the neighbours whose bodies
the change touches (`rassoc', `assq', `rassq', and `member' for
eq_comparable_value), each from three functions: natively compiled with
no handler of its own (so the call is the freloc call, as round 457's
guard), byte-compiled, interpreted, called through a native `zz-catch'
whose condition-case catches `error' and `quit'.  77 rows (each the
three answers): keys fixnum, symbol, nil, t, string, float (-0.0, NaN),
bignum, cons, marker, a symbol with position under both settings of
`symbols-with-pos-enabled' (eq_comparable_value's SYMBOLP), the same
under the flag as an alist's car; TESTFN nil, one that returns nil for
an eq-comparable key (no Fassq branch), one that logs its arguments
(order car, key), `string-equal-ignore-case', `eq', one that collects,
`car' (wrong-number-of-arguments), one that signals; non-cons elements;
dotted tails (before and after a match, with and without TESTFN);
circular alists (eq and non-eq walks, TESTFN; printed with print-circle);
non-lists (5, a string, a vector, nil); a quit pending at assoc's first
quit check (three rows, GNU quits inside `assoc'); `delq' at the front,
middle and end, all, none (the same list returned), identity of the
retained cells (`eq' to the original cells), shared tails, floats,
bignums and strings (not EQ), nil elements, symbols with position under
both settings, dotted tails (front match: the error names the list as it
then begins; middle match: the cell stays unlinked), circular lists
(none, a middle element, the first of five, all of a two-cycle) and
non-lists.  Rows printed one by one (a quit escaping a row would show
where).  GNU and the base agree in all 77 (cargo test, gate profile,
LANG=C LC_ALL=C), also under EMAXX_GC_VERIFY=1.

### Fault (b4a1d6ba): native_delq_takes_a_quit_pending_when_its_walk_checks_for_one

A natively compiled function sets `quit-flag' and calls `delq' (no
handler, no funcall, no quit check between); its native caller's
condition-case.  Four rows: (9 (1 2 3)), (1 (1 2)), (2 on (1 2 3) with
the list after), and one under `inhibit-quit' (quit-flag cleared after).
GNU: (quit (quit)) three times, the list (1 3) after, (returned (1 2
3)).  The base: nothing on stdout, "Quit" on stderr, status 255 (the
walk returns and the quit is taken while printing, outside every
handler).  Fails on the base, as it should.

## The change

### `assoc' (lists.rs)

The body already was GNU's Fassoc in structure; the count was in the
conventions around it.  Now:
- `assoc_family::<CAR>(interp, key, alist, testfn, env)' (Fassoc for
  CAR, Frassoc with TESTFN nil), the words as parameters where the old
  `direct_assoc_family' took a `&[Value; 3]' and a run-time CAR flag;
  its first line is GNU's `if (eq_comparable_value (key) && NILP
  (testfn)) return Fassq (key, alist);' in GNU's order (the old one
  tested TESTFN first), then the same walk (FOR_EACH_TAIL with its quit
  check, non-cons elements skipped, EQ || Fequal or call2 (testfn, car,
  key), CHECK_LIST_END of ALIST).
- `assq_family::<CAR>(interp, key, alist, env)' (Fassq, Frassq): the
  walk unchanged, the words as parameters (no need_args, no slice, no
  run-time CAR flag); `direct_assq' / `direct_rassq' (the hand list's
  bodies of `assq' and `rassq') check the count and call it, and the
  arms call them; strings.rs's char-code-property lookup calls it.
- eq_comparable_value: GNU's rule by the tag, `is_symbol' (BARE_SYMBOL_P:
  nil and t are symbol-tagged words; the unbound marker left out as
  before) or `is_fixnum', or a symbol with position (the header) while
  the flag is set; #[inline].  It decoded the whole `kind' out of line
  (18 instructions).  The same set of values as before; `member''s arm
  uses it too.
- Native code's own `assq' entry (direct_native_assq, native_assq) is
  untouched; no native-only entry, no second dispatch.

### `delq' (collections.rs)

`delq(interp, elt, list, env)', GNU's Fdelq: PREV a word (nil until a
cell is kept), `EQ (elt, tem)' in GNU's order (values_eq_in_env, i.e.
lisp_eq), a match unlinked by `list = XCDR (tail)' at the front and by
`prev.set_cdr (XCDR (tail))' elsewhere (Value::set_cdr, the CHECK_CONS
and store that Emaxx's Fsetcdr, direct_setcdr, calls: no second copy),
`tail = XCDR (tail)' read in the step after the body as GNU's for-step
does, FOR_EACH_TAIL's step with maybe_quit (the fault), CHECK_LIST_END
against LIST as it then begins.  delete_from_list keeps Fdelete's list
case alone (its comparison parameter and the enum go; its walk is
otherwise unchanged, `cycled_no_quit' included: see "found").

### First build (x458): the optimizer moved the arms

native-assoc 202.11 (base 231.16): `assoc_family::<true>', now with one
caller, was inlined into the lifted arm, and the arm, grown, no longer
into the native entry: the entry passed a slice again (17: three
stores, the slice, the count), the arm checked the count (8) and saved
six registers for the walk before the eq branch (16), then called
assq_family (86).  native-delq 186.15 (base 186.12): the same flip,
`delq' inlined into its arm and the arm called through a slice (16 +
116); the walk's cell 15 against the base's 18 (GNU 12), the quit
check added (6).  In the base the bodies had two callers each (assoc
and rassoc; delq and delete), which kept them out of line and the arms
in the entries.

### Second build (y458): each body its own function

`#[inline(never)]' on assoc_family and delq: each is its own function,
as GNU's DEFUN is, and the arm (need_args, the words) inlines into the
native entry again, as in the base.  For the interpreter and byte code
the path is the base's (the lifted arm calling the body).

y458 (callgrind, scratch/r458/cg/y-*.cg):
- native-assoc 193.14 (base 231.16, GNU 167.03): the entry 16 (two of
  them the build's alignment no-ops) calls assoc_family::<true> with
  the words in registers; assoc_family 36 (six pushes and the frame 7,
  the environment kept and the moves 5, eq_comparable_value inline 4
  (and $7, je; cmp $0x60, setne), NILP (testfn) and the branch 4, the
  call 4, the value kept and a jump 3, the frame popped 9; GNU's Fassoc
  29), assq_family::<true> 86 (GNU's Fassq 84: the same walk, two more
  moves).  The call is 138 against GNU's 113 (176 before).
- native-delq 185.14 (base 186.12, GNU 151.01): the entry 15, delq 116.
  A cell of (1 2 3) costs 16 (the car, the word compare, the flag's
  globals pointer loaded speculatively, ELT's vectorlike test from a
  stack slot, the car's vectorlike test with an alignment no-op, PREV
  kept in a register and in its stack slot, the cdr, the counter)
  against the base's 18 and GNU's 12; the quit check FOR_EACH_TAIL
  requires, which the base's walk did not make, costs 6 (GNU's 5).  So
  1.0 fewer than the base: under the brief's 3.  Without the quit check
  the walk would be about 7 fewer than the base's; a fix of the fault
  alone in delete_from_list (its walk with maybe_quit) would cost about
  6 more than the base (estimated from the check's cost, not built).
- z458 tried PREV passed to Value::set_cdr through a copy (PREV's stack
  slot is set_cdr's `&self', the call not inlined): 184.11, one store of
  the setup fewer, but the slot is still stored at every cell kept.  Not
  kept: its reason did not hold.

Decision: `delq''s change is the fault's fix (FOR_EACH_TAIL's quit
check), in GNU's Fdelq form, which costs 1.0 fewer than the base
without the check; it is committed as the fix, and its count does not
pay 3 on its own (said in the report).  `assoc' pays 38.

(The container restarted at about 03:00 UTC: the gate library build
and the native probe runs then in progress were killed; the worktree,
the two test commits, the uncommitted change and the scratch files
survived.  The base's first twelve native probes were kept and the
rest rerun; the library build was restarted.)

## Commits

- 1ed0237e Test: assoc and delq called from native, byte and
  interpreted code (the guard)
- b4a1d6ba Test: a native delq takes a quit pending when its walk checks
  for one (the fault, fails on the base)
- 17b3a904 fns.c: delq is Fdelq's walk and takes a quit where
  FOR_EACH_TAIL does
- b848f390 fns.c: Fassoc and Fassq take their arguments as words

The head's release build bin/r458 (scratch/r458/relbuild2.sh, -j2, of
b848f390, clean tree) is byte-identical to bin/y458, on which the
native probes ran.

## Checks

- cargo fmt --check before each commit; cargo clippy --all-targets
  --all-features -D warnings on b848f390: clean.
- Library tests (gate profile, the binary run directly with cargo's
  RUST_MIN_STACK=134217728, LANG=C LC_ALL=C), filters assoc, assq,
  rassq, delq, delete_, member, memq, memql, char_code, eq_comparable,
  symbol_with_pos, positioned: 96 passed, 0 failed, plain and under
  EMAXX_GC_VERIFY=1 (scratch/r458/lib1.log, lib1-gc.log).  (A first run
  without RUST_MIN_STACK overflowed the stack in
  positioned_symbol_native_roots_keep_only_reachable_objects_and_names:
  the harness's setting, not the change.)
- cli_parity on the head (gate, LANG=C LC_ALL=C): the two new tests and
  the native guards of rounds 454 to 457 (native_arithmetic_...,
  native_mapping_member_..., native_fixed_arity_..., native_many_...,
  native_calls_of_general_subrs_...): 7 passed; the two new ones also
  under EMAXX_GC_VERIFY=1.
- tools/round_audit.py --base f14bb1e8: no hard finding, 308 changed
  lines, tests +2/-0, assertions +2/-0, no review finding.
- Text: .text 10,063,880 (b458) to 10,065,032 (r458), +1,152 bytes;
  `size''s text 13,611,701 to 13,613,017.

## The native probes (instructions an iteration; unit.py 100000/300000,
scratch/r458/np-base.txt and np-head.txt, work directories of one
length; the head y458 = r458)

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-assoc | 231.2 | 193.1 | 167.0 | -38.1 |
| native-delq | 186.1 | 185.1 | 151.0 | -1.0 |
| the 37 others (rounds 374 to 457) | | | | -0.1 to +0.3 (native-mapcar +0.3) |

## The common probes (probes.sh, instructions a unit)

Base bin/b458 (bin/r457 copied), head bin/r458; labels b458 and r458
(one length), m2/probes/b458.txt and r458.txt.

| probe | b458 | r458 | r458 - b458 |
|---|---|---|---|
| native-funcall | 422.2 | 422.1 | -0.1 |
| native-apply | 422.2 | 422.1 | -0.1 |
| native-mapcar | 3057.4 | 3057.5 | +0.1 |
| mapcar-bc | 33590.1 | 33596.3 | +6.2 |
| interp-ignore | 2961.1 | 2961.1 | 0 |
| lex-rec | 44464.8 | 44463.7 | -1.1 |
| dyn-rec | 29637.9 | 29636.7 | -1.2 |
| apply-11 | 1259.6 | 1259.6 | 0 |
| callint | 1166902.4 | 1166800.5 | -101.9 |
| callint-p | 16115.4 | 16115.0 | -0.4 |
| string-match | 2566.7 | 2566.7 | 0 |
| killall | 33821.5 | 33820.5 | -1.0 |
| replace-match | 30270.1 | 30270.4 | +0.3 |
| upcase-unibyte | 6831.9 | 6813.7 | -18.2 |
| startup | 111833404 | 111817160 | -16244 |

**mapcar-bc** (+6.2; runs no assoc, delq, assq or member): by function
(fn.py 200/600) +0.4 at PAD min, +0.1 at PAD 1000 and -0.7 in a work
directory as long as probes.sh's (scratch/probes-fnmc); in each the only
function moving more than 1.5 is hashbrown's HashMap<String, i64,
RandomState>::insert (+3.1, -7.6, -1.7: a per-process random seed), no
function of the mutator rising.  unit.py repeated in probes.sh's
directories: base 33596.6 and 33596.5, head 33601.4 and 33594.3 (+4.8,
-2.2).  Run-to-run variation of the seeded hash, not the change.
upcase-unibyte's -18.2 was not traced.

## Status (end of round)

Done, in order: the measured account; the guard (1ed0237e) and the
fault's test (b4a1d6ba); `delq' as GNU's Fdelq with FOR_EACH_TAIL's
quit check (17b3a904; native-delq 186.1 to 185.1, GNU 151.0: the fault's
fix, its count under the brief's 3 on its own); `assoc' (b848f390;
native-assoc 231.2 to 193.1, GNU 167.0).  Not pushed (the coordinator's
instruction).  Nothing of S10.

Left over GNU's: `assoc' 26 a call (the entry 16; Fassoc 36 against
29; Fassq 86 against 84); `delq' 34 (the entry 15; a cell 16 against
12: lisp_eq's two vectorlike tests and a speculative load of the flag's
globals pointer where GNU's EQ reads the flag, PREV's stack slot for
Value::set_cdr's `&self').

Found, not this round's:
- fns.c's Fdelete walks its list with FOR_EACH_TAIL (maybe_quit);
  Emaxx's delete_from_list steps with `cycled_no_quit', so `delete' of
  a list takes no quit inside its walk (as `delq' did).
- Value::set_cdr takes `&self' and is not inlined: a walk that calls it
  keeps its argument in memory (`delq''s PREV is stored at every kept
  cell).

## Landing

The gate's first run on b848f390 stopped at its eval_04 group:
file_notifications_do_not_replay_events_to_later_watches counted four
events where it expects two while the review's programs ran.  The test
passed alone eight times on that run's binary.  The gate run again in
full (r458b) passed: library 3,909/0/2, cli 30, cli_parity 300,
ert_runner 3, native_comp_identity 1, native_thread_continuations 18,
package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1,
doctests 9 and 18, harness 59.  Landed as f29fb70a (the entry) and
81113164 (round 457's CI) on runtime-performance; CI runs 51258376158
(rust) and 51258392987 (frozen).
