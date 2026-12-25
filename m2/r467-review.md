# Round 467 review: D4 stage S17 (the walks of `delq', `member' and `assoc'; `delq' and `assoc' in line in their entries)

Reviewed: wip/r467, 27cc3628..90625f91 (72abb3b2, aea0267c, c4b5dd79, 4675b93b, 2793e9e3, 6135d744,
c0c7ef4e, 90625f91), read in /home/user/emaxx-r467 at 90625f91 (nothing edited, checked out or built there).
Binaries: base bin/b467a; head bin/h467m (build.log: 90625f91, 0 dirty files); GNU /home/user/emacs/src/emacs
(every run under `ulimit -v 3000000' and `timeout 60'; emaxx under `timeout 120').  Scratch:
/home/user/emaxx-work/scratch/r467rev/ (run.sh/run2.sh: scratch/r467's keep.py, one valgrind at a time;
nops.py: real instructions and executed padding nops; np/np-*.txt; acct-*.txt listings; g/ the guard's
program run on each binary; probes/rv-*.el four probes of this review; bc/ two byte-compilations; lr/ lex-rec).
Line numbers below are 90625f91's; `rt' is src/lisp/native_comp/runtime.rs, `G/' GNU's src/.

Net change against the base (git diff 27cc3628..90625f91): lisp_eq (values.rs:404-409) tests the flag
before the tags, where the base tested the tags before the flag; bare_symbols_eq (values.rs:418-424)
unwraps by `symbol_with_pos_ref' instead of `kind()'; `delq' (collections.rs:210) is
`#[inline(always)] pub(crate)' (was `#[inline(never)]') and reached from native code by
`direct_native_delq' (rt:4551); `assoc' by `direct_native_assoc' (rt:4564) -> `native_assoc'
(lists.rs:2160) -> `assq_family' or `assoc_walk' (2177, `#[inline(never)]') -> `assoc_rest'
(2194, `#[inline(always)]'); `assoc_family' (2144) is Fassoc's/Frassoc's whole body for both arms; the
generator's direct targets gain `delq' and `assoc' (tools/generate_native_subrs.rs:468-469), both tables
lose native_subr_1177/1180 (Darwin 1166/1169); anti_cheat.rs gains two contracts; abi.rs's counts.

## 1. Scope — FAIL (F3); everything else in scope passes

- No static, OnceLock, thread-local, cache, table or type is added (the diff adds none; the release's
  .bss and .tbss sections and their symbols are the base's).  Dispatch: the
  generator's existing direct-target table (`direct_native_target', as `memq', `assq', `nreverse') now
  stores `direct_native_delq' and `direct_native_assoc' in the subrs' own table slots in place of the
  general entries: native code's call through the freloc slot reaches the entry and the body with no
  second dispatch, as GNU's reaches Fdelq/Fassoc.  These are the plan's entries (S17: "`delq`'s body
  and Fassoc's layer in line in their entries ... each keeps that function for the arm and gets a copy
  in its entry"); round 458's "no native-only entry" was the step before.  Not new dispatch.
- Attributes: `#[inline(always)]' on `delq' — needed for the entry (log section 3: without it, h467b's
  entry called `delq', the general entry's 15 instructions again) but it also puts the body in line in
  the arm, so the arm no longer has Fdelq as a function of its own (F3).  `#[inline(always)]' on
  `assoc_rest' — needed (h467e: without it `assoc_family::<true>' and `assoc_walk' each reach it by a
  `jmp').  `#[inline(never)]' on `assoc_walk' — needed (keeps the loop out of the entry, so that the
  first line goes in line; section 4).  `assoc_family''s and bare_symbols_eq's `#[inline(never)]' are
  the base's.
- The Fassoc split: the loop is written once (`assoc_rest'); Fassoc's first line is written twice, in
  `assoc_family' (lists.rs:2151) and `native_assoc' (2167), three lines, each GNU's line.  Each function
  answers for one GNU function or line: `assoc_family' Fassoc/Frassoc (fns.c 2000-2024, 2056-2073),
  `native_assoc' Fassoc's first line and the call of the rest, `assoc_rest' the rest of Fassoc/Frassoc,
  `assoc_walk' the out-of-line call of that rest (the same number of calls on the slow path as the base:
  entry -> assoc_family then, entry -> assoc_walk now; GNU: native code -> Fassoc).
- Spread: only `rassoc' besides the three subrs (it shares Fassoc's body, as since round 458) and
  lisp_eq's callers.
- anti_cheat.rs: fns.c:Fdelq -> `fixed_entries_answer_as_invoke_subr' (rt:11597; its FIXED_ENTRY_CALLS
  rows rt:11162-11163 call the table's entry, now `direct_native_delq'); fns.c:Fassoc ->
  `word_level_entries_agree_with_their_primitives' (rt:9673; READING_ENTRIES' `word_entry("assoc", 3,
  false)', rt:9613, compares the entry with the primitive over the samples, TESTFN nil; the TESTFN row is
  FIXED_ENTRY_CALLS' rt:11179).  True of the code.
- abi.rs's counts: `grep -c call_fixed_subr(' of the tables: Linux 1,286 -> 1,284, Darwin 1,276 -> 1,274,
  MANY 51 and 51 at both commits; OWN_PATHS 50 -> 52 (`delq', `assoc').  True.

## 2. The bodies — PASS

- `delq' (collections.rs:210-238) against Fdelq (G/fns.c:2075-2104): PREV nil, TAIL LIST,
  FOR_EACH_TAIL; `EQ (elt, tem)' as `values_eq_in_env(elt, tem)' (same argument order); a match at the
  front `list = XCDR (tail)', elsewhere `Fsetcdr (prev, XCDR (tail))' (`prev.set_cdr', its error kept);
  else PREV = TAIL; the step `tail = XCDR (tail)' after the body, then TailWalk::cycled (types.rs:1559,
  lisp.h 5905-5914 line for line: --q, maybe_quit and --n when q runs out, the regrow, BASE_EQ with the
  tortoise) -> `circular_list(tail)' (the tail at the meeting, eval.c's datum); CHECK_LIST_END (tail,
  list) as `wrong_type_argument("listp", list)', LIST as it then begins.  The body is unchanged by the
  round; in line in the entry it signals inside the body, so a signal after an unlink leaves the cells
  unlinked as Fdelq does (guard rows `(delq 1 (1 2 . 3))' -> listp (2 . 3), `(delq 2 (1 2 3))' with a
  quit pending from native code -> (1 3)).
- `assoc' (lists.rs:2144-2230): first line `eq_comparable_value (key) && NILP (testfn)' (SYMBOLP, a
  symbol with position under the flag among them, or FIXNUMP; lists.rs:2129) -> `assq_family' (Fassq,
  G/fns.c:1960-1972: non-cons elements skipped, EQ of the car, CHECK_LIST_END (tail, alist)); else
  FOR_EACH_TAIL skipping non-conses, `EQ (XCAR (car), key) || Fequal (XCAR (car), key)' or `call2
  (testfn, XCAR (car), key)', CHECK_LIST_END (tail, alist).  Native entry and arms take the same tests
  in the same order.
- `rassoc': its arm (lists.rs:735-738) calls `assoc_family::<false>' with TESTFN nil, unchanged from the
  base: eq-comparable -> `assq_family::<false>' (Frassq, 2043-2054), else `EQ (XCDR (car), key) ||
  Fequal (XCDR (car), key)', CHECK_LIST_END (tail, alist) — Frassoc's (2056-2073) answers and signals.
- `member' (unchanged code): native entry `direct_native_member' (rt:4127) sends a bare symbol or
  fixnum to `native_memq' (rt:6392: Fmemq's walk, `native_eq_word (XCAR (tail), elt)', circular_list of
  the tail, wrong-type-argument listp LIST) and anything else to the arm, whose eq_comparable_value
  (with a symbol with position under the flag) is Fmemq's walk, else Fequal's.
- FOR_EACH_TAIL's quit point: GNU 30.2's macro calls maybe_quit (lisp.h 5910), not rarely_quit, when q
  runs out (first at the second step); each walk here calls `interp.maybe_quit' there.
- Evidence: the guard's program (tests/cli_parity.rs, 137 lines) run as Corpus::run runs it, on GNU, the
  base and the head: identical output, empty stderr, exit 0 (scratch/r467rev/g/{gnu,base,head}).

## 3. EQ — answers PASS; FAIL on a caller that relied on the old order (F1)

EQ (G/lisp.h:1354-1360) = BASE_EQ (f(x), f(y)), f(v) = flag && SYMBOL_WITH_POS_P (v) ? sym (v) : v.
lisp_eq (values.rs:404) = `l == r || (flag && (VECTORLIKEP l || VECTORLIKEP r) && bare(l) == bare(r))'.
- Equal words: f(x) = f(y), EQ true; lisp_eq true.
- Unequal, flag clear: f is the identity, EQ false; lisp_eq false.
- Unequal, flag set, neither vectorlike: neither is a symbol with position, f is the identity, EQ false;
  lisp_eq false at the tag test (bare would answer the same, so the test only saves the call).
- Unequal, flag set, one vectorlike: bare = f (bare_symbols_eq: `symbol_with_pos_ref' = tag 5 and
  `header_is(SymbolWithPos)', vectors.rs:215-218, `size & (PSEUDOVECTOR_FLAG | 0x3f << AREA) == FLAG |
  6 << AREA', PSEUDOVECTOR_TYPEP).  A symbol with position against its bare symbol or another of the same
  symbol: true; against another symbol: false; a vector, record, bool-vector or any pseudovector whose
  type is not 6 (5 PVEC_FINALIZER and 8 PVEC_USER_PTR, the neighbours, included; a normal vector has the
  flag clear; ARRAY_MARK_FLAG is outside the mask): itself; against a fixnum, cons, string or float, on
  either side: false (a symbol with position's sym is a bare symbol).  Guard rows: `(t delq a ([a] b
  a))', `(t delq [b] (b [b]))', `(t assoc a (([a] . 1) (a . 2)))', `(t memq b ([b] b))', GNU's.
- native_eq_word (rt:6085, unchanged): words, flag, both tags, native_remove_symbol_position (header_tag
  == SymbolWithPos): the same case analysis, EQ's answer on every input.
- bare_symbols_eq's test against the base's `Kind::SymbolWithPos': `kind()' reads tag 5 then
  `VectorTag::of_size' (vectors.rs:161-167: FLAG clear -> Normal, else the 6 type bits, 6 ->
  SymbolWithPos); `header_is' requires FLAG set and the 6 bits = 6.  The same test.
- Callers: 88 call sites of lisp_eq/values_eq_in_env/values_eql_in_env
  (scratch/r467rev/lisp_eq_callers.txt).  No caller's answer depends on the order (the reads are pure).
  One test depends on it: F1.

## 4. Behaviour — PASS

- lisp_eq's order: no answer changes (3); the flag read has no side effect outside the test counter (F1).
- `direct_native_delq'/`direct_native_assoc': the general entry's path (invoke_direct_subr, rt:3015:
  ACTIVE_CALL test, the body, an error through remember_active_helper_error after the body returns)
  without the arm's `need_args' (always met: the native ABI passes 2 and 3 words, an absent optional
  nil).  No backtrace frame either way (the guard's frames rows: none for native callers with no
  handler, `(delq)'/`(assoc)' for those with one, GNU's); the same quit points; debugger entry at the
  same signal (rows with `debug-on-signal'); the cells unlinked before a signal stay unlinked; neither
  entry declines, so nothing is handed to another path after a partial walk.  TESTFN's frames and calls
  before a quit: GNU's (rows `zz-signal-at-1', `zz-quit-at 20').
- The arms: unchanged answers (assoc_family is the base's body).

## 5. The guards — PASS

- `native_byte_compiled_and_interpreted_walks_of_delq_member_and_assoc_answer_as_fns_c' checks what its
  name says: eight callers, 108 rows of answers with the list left, quits, TESTFN quits, frames.  Its
  expected output is GNU's at run time (assert_same, cli_parity.rs:757); I ran its program on GNU, the
  base and the head: the same 137 lines (identical to the implementer's fix/rows/gnu.out).
- Mutation tables: section 13's mutations 1 (flag test removed: 11 lines), 2 (header test removed) and 3
  (tag test removed: SIGSEGV) each fail the guard.  Mutation 2's reason is right: comp.el binds
  `symbols-with-pos-enabled' (comp.el:3482, bytecomp.el:2423) and its passes, records throughout, take
  any record for its first slot (mut-2.err: "too many arguments to fn_ptr: freloc->R64656c71_delq_0");
  v2.el's rows show the exclusion from the interpreter (all four) and byte code (three; byte code's
  `memq' row does not, Bmemq's own walk, vm.rs:3023).  Section 16's argument for no row for the in-line
  tag test is right: removing it gives c0c7ef4e's lisp_eq, whose answers are the same (bare of a
  non-vectorlike word is itself).  Section 5's assoc mutations (3: NILP (testfn); 4: eq_comparable_value)
  were made on 4675b93b, where the first line was one function; 2793e9e3 wrote it twice (assoc_family,
  native_assoc) and the mutations were not redone.  Rows fail for each copy by reading: native callers
  with no handler reach `native_assoc' (`(assoc3 1 ((0) (1)) zz-signal-at-1)', `(assoc "b" ...)'), byte
  code, the interpreter, funcall and apply reach `assoc_family'.  An evidence gap, not a missing row.
- Nothing hands work to GNU at run time: cli_parity's oracle is the harness; `strace -f -e execve' of the
  head running the guard shows execve of emaxx (11: the run and ten compile processes) and as/ld only
  (g/strace/trace.txt).

## 6. Cost

a. PASS (accounts); within the bound: `assoc' only.  My runs (base / head / GNU, a unit):
   native-delq 185.2 / 167.1 / 151.0 (real 154 -> 138, nops 4 -> 2), native-assoc 193.1 / 167.2 / 167.0
   (162 -> 137), native-member 167.2 / 167.2 / 160.0 (138 = 138), native-quo 175.1 / 175.2, native-mapcar
   4,768.9 / 4,768.8.  Bounds: `delq' 154.5 (12.6 over), `assoc' 170.5 (within), `member' 163.5 (3.7
   over).  My head listings of direct_native_delq, native_memq and native_subr_1184 equal the
   implementer's acct/h467m-*-fn.txt (insdiff: 0 differing).  `delq''s account checked line by line,
   113 (111 real, 2 nops) against Fdelq 98: frame 7/8, ACTIVE_CALL 3+1 nop/0, consp 4/4, setup 17/13, three
   cells 13/12, two steps 5/5, quit check 9/8, regrow 10/8, exit 12+1 nop/11: every instruction over
   GNU's named.  None is yet a recorded deviation: the round reports them for the landing side to record
   by name (5.7); 5.7's 3 covers ACTIVE_CALL's three plus the interpreter's load less `endbr64'.  A form
   within the bound for `delq' in this stage: none found (the environment parameter and the interpreter's
   spill are 1.3's design; the regrow, the `jmp' and the nops are LLVM's and the build's).  For `member':
   native_memq's quit check calls runtime_maybe_quit, which looks ACTIVE_CALL up again (`mov %fs; test;
   je') and reloads the interpreter and environment though native_memq holds `active' (the recorded
   outside item); calling the interpreter's maybe_quit through `active', as GNU's maybe_quit reads its
   globals, would remove 3 to about 5 (estimate, not built), about the bound.
b. PASS.  Startup one run each (as fix/startup4.sh): 111,613,433 -> 111,577,244 (-36,189; the log's
   four-run means -33,122).  Byte code's `gethash' on a match 435.7 -> 435.7 (431 = 431 real); `rassoc'
   of a string key 567.2 -> 559.1 (527 -> 515 real, nops 13 -> 17).
c. PASS (none is a rise of the binary's code).  killall 33,817.0 -> 33,819.9: direct_get 152 -> 154,
   instruction for instruction the base's but an executed `nop' (2 a unit) and LISPSYM's immediate
   (kill-get-*.txt, insdiff).  lex-rec (PAD min, my directory) 44,471.1 -> 44,479.1:
   live_small_vector_holding 357 and 1,121 calls at 2000 and 6000 in both, its code identical (objdump,
   lsvh-*.txt), its self cost 38.7 -> 48.9 a unit: the same calls doing more work, the scan's candidates
   elsewhere in their blocks; the implementer's fn.py (min +7.4, 1000 +4.1) has no other function above
   0.5.  mapcar-bc 33,590.1 against the base's own 33,589.2, 33,589.5 and 33,580.7 in three sessions
   (m2/probes/b467a-{c,f,h}.txt); fn.py's movers are the seeded HashMap, pdumper and bignums.
d. FAIL (F2): under the flag each mismatching compare of plain words is dearer than the base.

## 7. Anything else — FAIL (F4; and F2's claim)

The comments the round adds or edits were checked against GNU and the callers: delq's
(collections.rs:201-208), direct_native_delq's and direct_native_assoc's (rt:4544-4561), native_assoc's,
assoc_walk's, assoc_rest's, lisp_eq's, FIXED_ENTRY_CALLS' and UNCOMPARED_ENTRIES' are true.  bare_symbols_eq's
reason (values.rs:411-416, the header constants hoisted into each eq-table lookup when in line) was
measured on forms A and C1, not on 90625f91's form; plausible, not shown.  F4 is stale.

## Findings

F1. The round fails an existing library test.  src/lisp/primitives/tests.rs:13267
`ordinary_memq_skips_symbol_with_position_mode_resolution' sets `symbols-with-pos-enabled', calls `memq'
of an absent symbol over 2,048 ordinary symbols 256 times and asserts that the flag
(`symbols_with_pos_flag', interactive.rs:1028, which counts its reads under cfg(test)) was read 0 times,
then 1 time after one `eq'.  `memq' is direct_memq -> direct_member_family (lists.rs:2027) ->
values_eq_in_env -> lisp_eq.  The base's lisp_eq tested the tags before the flag, so two symbols never
read it; aea0267c, c0c7ef4e and 90625f91 all read it on every unequal compare: 524,288 reads.  The
round's checks ran `cargo test --lib native_comp' only (log sections 6, 13, 14, 16), which does not
include this test; the gate on this machine (artifact root /home/gate/out/r467, head 90625f91) schedules
it in its primitives group, and it fails there: repeat-01-primitives.log:965 "test
lisp::primitives::tests::ordinary_memq_skips_symbol_with_position_mode_resolution ... FAILED" (the only
FAILED line in the gate's logs when this review ended; the group was still running).
Smallest correction: the landing side's choice: (a) test the tags before the flag (the base's order;
it also removes F2) at about 3 instructions a mismatching cell with the flag clear (the base's `delq' cell
16 against the head's 13), or (b) keep 90625f91's order, nearer EQ (which reads the flag on each compare),
and have the owner sanction changing the assertion, since the forbidden list covers weakening it.

F2. Under `symbols-with-pos-enabled' with plain arguments, the round makes each mismatching compare dearer
than the base, and the log's figures hide it.  90625f91 reads the flag (a reload and three dependent
loads, `cmpb', `jne') before the tag tests the base made first, so a plain mismatching cell pays 4 real
instructions more in `delq' (base 15 and a nop, head 19; log section 15) and 3 real and an executed nop more
in Fassq's walk (acct-*-assoc-t20.txt).  The log's flag probes use three-element lists, where the entries
in line pay it back (section 16: "the flag-set paths ... meet the condition"; `delq' of three mismatches
154 -> 156 real already).  Over 20 elements (probes/rv-*.el, base -> head): native `delq' under the flag
568.2 -> 621.2 a unit (520 -> 592 real), with the flag clear 568.2 -> 501.1; native `assoc' (Fassq's walk)
of an absent key under the flag 619.2 -> 673.1 (588 -> 623 real, nops 3 -> 22), clear 619.1 -> 533.2.  The
flag is bound for the whole of byte-compile-from-buffer and comp's compilation (bytecomp.el:2423,
comp.el:3482).  Byte-compiling seq.el (bc/, .elc identical): 366,605,586 -> 366,129,547 in all (ring.el
231,242,747 -> 231,163,389), the entries' savings ahead, but functions holding lisp_eq rise:
assq_family::<false> (Frassq's walk) +37,741 (+16%), numeric.rs's lifted primitives (`eq', `eql')
+25,308, direct_member_family +2,888, plist_put_eq +2,841, hash_table_lookup +1,880 (by function only;
the per-cell cause is shown by the listings above).  Smallest correction: F1's (a); or the landing side
records the per-cell cost by name as the consequence of the recorded two-load flag read, with these
figures instead of the three-element ones.

F3. `delq''s arm no longer has Fdelq as a function of its own.  c4b5dd79's `#[inline(always)]'
(collections.rs:209) puts the body in line in both the entry and the arm (`collections::delq' is a
symbol of the base's release, not of the head's), where r467.txt item 2 and the plan's S17 say each
keeps its function for the arm; 2793e9e3 did this for `assoc' (assoc_family) but not for `delq'.  The
log reports it (sections 8, 16) and leaves it open.  Smallest correction: the arm calls an
`#[inline(never)]' Fdelq whose body is the in-line function the entry takes (as assoc_family and
assoc_rest), which puts the arm back at the base's cost, or the
landing side records the in-line arm by name (it is cheaper: byte code's `delq' 380.7 -> 368.6).

F4. A stale comment.  lists.rs:2140-2143 gives `assoc_family''s `#[inline(never)]' the reason "with one
caller LLVM would inline it into the arm, which then no longer inlines into the native entry and takes the
arguments from a slice".  Since 4675b93b native code's entry of `assoc' is `direct_native_assoc', which
does not reach the arm; the reason holds only for `rassoc''s general entry (native_subr_1178).  Smallest
correction: say that the attribute keeps Fassoc and Frassoc functions of their own and keeps `rassoc''s
arm in line in its general entry.

## Outside the round

- `member''s Equal arm calls `values_equal (item, elt)' (lists.rs:2010) where Fmember calls `Fequal (elt,
  XCAR (tail))' (fns.c:1908): `(member C (list (make-list 10 'a)))', C = #1=(a . #1#), signals
  circular-list on GNU and answers nil on the base and the head (scratch/r467rev/memeq.el).
- By reading: native_memq goes on walking after runtime_maybe_quit (rt:6408) has remembered a quit that
  has no handler buffer to jump to, where GNU's maybe_quit leaves the walk at once.

## Re-check at 90a71b95 (b5866d78, 6d0eceda, 90a71b95; release bin/h467n)

h467n's build.log: 90a71b95, 0 dirty files; the worktree read only.  My runs: scratch/r467rev/np/np-rh467n.txt
and nops3-*.txt (base runs as before, labels rb467a/rh467n, directories of one length).

1. F1 — PASS.  `git diff 27cc3628..90a71b95 -- src/lisp/primitives/values.rs' is the comment alone (5 lines
   added to lisp_eq's doc, one changed); lisp_eq and bare_symbols_eq are the base's code, so two plain
   symbols never reach the flag and the test asserts the base's behaviour.  The implementer's gate-profile
   run passes it (scratch/r467/fix/f1-test.log), and so does the gate r467b (head 90a71b95):
   /home/gate/out/r467b/repeat-01-primitives.log:965 "... ordinary_memq_skips_symbol_with_position_mode_
   resolution ... ok", no FAILED line in that log up to there.  The new comment is true: the flag is the interpreter's
   field, then the symbol table, then the byte (`mov (%rax); mov 0xef0(%rax); cmpb 0x2478(%rax)').
2. F3 — PASS.  h467n has `collections::delq' (0x8464e0); the arm (collections' lifted primitive at 0x845540)
   checks the count and `jmp's to it, as the base's arm does; collections::delq is the base's code
   instruction for instruction but for one immediate (objdump, cdelq-*.txt); direct_native_delq calls
   nothing named delq (h467n-dnd.txt).  Byte code's `delq' 380.6 -> 380.7, 374 = 374 real.  abi.rs's
   each_subr_carries_the_constant_entry_of_its_name passes on the gate profile (fix/lib-r2.log:84, 234
   passed, after h467n's build).
3. F4 — PASS.  In h467n `rassoc''s general entry native_subr_1178 calls assoc_family::<false>, its arm in
   line; `assoc''s arm `jmp's to assoc_family::<true>, which native code's entry does not reach.
4. The gap — PASS.  By caller (scratch/r467rev/bycaller.py over fix/rows/m5-*.out against gnu.out; callers
   zz-n zz-h zz-b zz-i zz-nm nf-sym nf-obj na): 31 (assoc_family's NILP (testfn)) fails the three TESTFN
   rows, the two TESTFN-quit rows and the frames row for zz-b and zz-i only (6 lines); 32 (native_assoc's)
   the same rows for zz-n, zz-h, zz-nm, nf-sym, nf-obj and na (9 lines; native code's funcall, apply and
   handler calls reach the native entry); 41 (assoc_family's eq_comparable_value) the string, float,
   bignum and list keys for zz-b and zz-i, and `rassoc "b"' for all eight (its general entry holds the
   arm) (5 lines); 42 (native_assoc's) the four keys for the six native callers (4 lines).  0: no line.
   Each copy's mutation fails exactly the callers that reach that copy.
5. F2 and 6d — the two accounts hold, one incomplete; FAIL on one path not recorded.
   - With the tags first again, a plain mismatching compare reads no flag with the flag set or clear:
     rv-delq-t20 = rv-delq-20 (561.1, 532 real), rv-assoc-t20 = rv-assoc-20 (594.1, 564 real, base 588).
   - "direct_native_delq keeps the interpreter in a stack slot": confirmed from acct/b467a- and
     h467n-native-delq-fn.txt and my rv-delq-20 listings (d20-*.txt): a mismatching cell is 16 real
     (`mov 0x10(%rsp),%rax; mov (%rax),%rax' for the base's `mov (%rdi),%rax') against 15 and a nop.  The
     same reload is in each quit check (+1 a quit check: 1 at 3 cells, 3 at 20), which the recorded text
     omits; so the entry in line pays back 11, not 8 (3 cells: 3 + 1 - 11 = -7, 154 -> 147; 20 cells:
     20 + 3 - 11 = +12, 520 -> 532), and real instructions are lower up to 8 cells, equal at 9, dearer
     from 10.  Units lower at both lengths (185.2 -> 176.1, 568.2 -> 561.1).
   - Startup: fix/startup-r2.txt's four-run means 111,597,252.25 and 111,599,360.75 (+2,108.5).
     standard_hash_entry (fix/st/*/she.txt) is the base's code instruction for instruction (insdiff: no
     instruction on one side only): the same 11,997 lookups, 103 more chain steps (12,803 -> 12,906) and
     mismatching steps (1,092 -> 1,195), 15 more lookups reaching a bucket: +3,446; hash_table_lookup 19
     more steps, +434.  The round's code is lower (`delq' -213, `assoc' -529).  Placement, as recorded.
   - Not recorded: the arms' `assoc' with a key Fassq does not take is 1 real instruction dearer than the
     base from byte code and the interpreter: p-bc-assoc-str 784.7 -> 785.7 (767 -> 768 real),
     p-in-assoc-tfn 2,645.0 -> 2,640.0 (2,587 -> 2,588 real; the implementer's nops-v also has the
     float key and byte code's TESTFN at +1 real).  assoc_family::<true>'s listings (af-*.txt, insdiff):
     its walk now exits through a `jmp' the base's did not make (2793e9e3's assoc_rest in line, LLVM's
     block order).  Every other path measured is cheaper or equal in real instructions with the flag set
     or clear: native `delq' 154 -> 147, `assoc' 162 -> 138, `member' 138 = 138, the flag probes (p-delq-t
     154 -> 147, p-delq-head-t 150 -> 142, p-assoc-t 174 -> 150), `gethash' 431 = 431, `rassoc' of a
     string 527 = 527 (nops 13 -> 15), byte code's `delq' 374 = 374.  Smallest correction: record it by
     name (e.g. "Fassoc's walk in assoc_family exits by a jump"), or a form of assoc_family::<true> without
     the jump.
6. New in the fixes — none of substance.  A nit: direct_native_delq's doc comment (rt:4544-4551) is cut
   mid-sentence onto a short line ("the\n/// general entry's own\n/// path").

Re-check findings: F5. The arms' `assoc' of a string, float or TESTFN key: +1 real a call (assoc_family's
exit `jmp'), not among the recorded costs.  F6 (account). The recorded "direct_native_delq keeps the
interpreter in a stack slot" leaves out the same reload at each quit check; payback 11, crossover 10
cells.
