# Round 471: D4 stage S20, Fmemq's maybe_quit on the record it holds (M2, D4)

Brief: briefs/r471.txt and common471.txt.  Worktree /home/user/emaxx-r471,
branch wip/r471, from ad4e0d6f.  Base release: bin/b471a (round 469's
code, f66e5014's release).  GNU: /home/user/emacs/src/emacs (636f166c),
each run under `ulimit -v 3000000' and `timeout 60'.  Scratch:
scratch/r471/.

## 1. What the stage is

The plan's 5.8 S20 (docs/plans/d4-native-subrs.md, `member''s table M3
to M6), decided in 5.9.  GNU: Fmemq (fns.c 1914) walks by FOR_EACH_TAIL
(lisp.h 5905-5914), whose maybe_quit (lisp.h 3942-3946) reads
Vquit_flag and pending_signals in line and calls probably_quit (eval.c)
only when one is set.  Emaxx: `native_memq' (runtime.rs) calls
`runtime_maybe_quit', the link table's helper for native code, which
finds the active record again through ACTIVE_CALL (with_active: the
thread-local read, its null test) and then runs the interpreter's
maybe_quit; `delq_body''s walk (dispatch/collections.rs) runs the
interpreter's maybe_quit through the interpreter it holds.

## 2. The guard

Round 467's guard (72abb3b2) has, for the walks S20 touches, a quit
pending at the call (`memq', `member' and `assq' on 2- and 3-element
lists, `member' on 100, one row under `inhibit-quit') with a handler
for `quit' around the call, so that no debugger runs, and a TESTFN of
`assoc' that sets `quit-flag' (Fassoc's own walk, not these).  It has
no pending signal, no debugger entered at the quit (where Lisp runs
inside the walk's check, the case S-DERIVED's re-read is for), no
`plist-member', and `assq' on no long list.  So a guard is added, in
its own test (tests/cli_parity.rs,
native_byte_compiled_and_interpreted_walks_quit_as_for_each_tail_does).

Tried first in scratch/r471/try (t1.el, t3.el, guard.el) on GNU and
the base:

- The debugger at the quit: `debug-on-quit' t, `debugger' a function,
  `internal-when-entered-debugger' -1, under `(condition-case e ...
  ((debug quit) ...))': signal_or_quit enters the debugger because the
  clause names `debug', and quit () is CONTINUABLE (eval.c 1828), so a
  debugger that returns makes the quit return (1955) and the walk goes
  on.  Five debuggers: one runs Lisp (native calling byte code calling
  interpreted) and returns, re-arming the quit for each check of a
  100-element walk (`internal-when-entered-debugger' set to -1 again,
  quit-flag t; five entries at steps 2, 6, 14, 30, 62); one joins a
  thread (a thread switch inside the check); one stores into the
  list's third cell (the walk's held tail sees it after the check); one
  throws; one signals.  The catcher is native, so that `quit-flag' left
  set by a walk that returned before its first check (memq 'a (b a))
  is read and cleared with no check between.
- A pending signal: `signal-process' of SIGALRM to itself is
  invisible (no atimer due), so the row uses
  `funcall-with-delayed-message' 0.001 around a function that hashes a
  64 MB string (no quit check in the hash; GNU 0.13 s for 32 MB, the
  base 0.04 s) and then walks: the atimer expires during the hash, its
  SIGALRM leaves pending_signals set, and the walk's check runs it
  (message3 into *Messages*).  *Messages*' size is read from before
  the call, so an atimer expiring before the hash (a late schedule)
  answers alike: the row cannot flake on that side; the hash is 40 to
  130 times the timeout on the other.
- A predicate of `plist-member' setting `quit-flag' at its 2nd call:
  the walk's check after that pair takes it (the next call's Ffuncall
  check would take one set at the 3rd; Lisp cannot see which, so one
  row).  `memq''s and `assq''s EQ runs no Lisp: no comparison of theirs
  can set `quit-flag'.

GNU and the base print the same 60 lines, plain and under
EMAXX_GC_VERIFY=1 (the base's binary run directly).  Found on the way,
outside the stage (byte code, not native code): byte code's `memq' (vm.rs
Bmemq's in-place walk) and `assq' (`assq_in_place') test `quit-flag'
alone at the check, not pending_signals, so GNU's byte code shows the
delayed message in the walk and Emaxx's does not; byte code's `length'
of a 3-element list with a quit pending returns 3 and leaves the quit,
where GNU's list_length quits at step 2.  Those byte-code rows are left
out of the guard (its comment says so) and reported.

Committed: 1da656fa, the guard (cli_parity +177 lines).  Its subject
line lacks the blank line after it, so git reads the whole first
paragraph as the subject; it is pushed, and amending is forbidden, so
it stays (a slip of mine, said here and in the report).  The gate
profile ran it plain (50.6 s) and under EMAXX_GC_VERIFY=1 (50.9 s):
passed both times.

## 3. The change

GNU's Fmemq: `FOR_EACH_TAIL (tail) if (EQ (XCAR (tail), elt)) return
tail;' (fns.c 1918-1925), the macro's maybe_quit in line
(`!NILP (Vquit_flag) || pending_signals', lisp.h 3945), probably_quit
out of line.  The Emaxx walk held `active' and called
runtime_maybe_quit, whose body is with_active (ACTIVE_CALL's read, its
null test) then the interpreter's maybe_quit (in line: quit_check_clear,
probably_quit #[cold]) through the record found, its error by
remember_helper_error.

e8c2d323: `native_maybe_quit(active)', #[inline(always)], is that body
on a record given (lisp.h's maybe_quit for a helper that holds the
record); runtime_maybe_quit is `with_active(native_maybe_quit)', the
same code as before for the link table's callers (native code's own
quit checks), which hold no record; native_memq calls
native_maybe_quit(active).  No static, cache, thread-local, table or
fast path; the helper stays.  The pointers: native_maybe_quit makes
its `&mut Interpreter' and `&mut Env' from the record's cells for the
call alone, and the walk's next reads (native_eq_word's flag read) go
through `active.interpreter.get()' again; LLVM cannot keep the cell's
value across the probably_quit call (an UnsafeCell behind a shared
reference, reachable from the callee), so the re-read is the code's
(S-DERIVED).

The other walks that hold the record and called the helper:
- native_assq (rt:6132, Fassq's walk for `assq' from native code and
  Fget's overriding-plist read): the same form as native_memq, the
  helper's bare call in the counter's arm.  Changed the same way.
- native_plist_member (rt:6243, Fplist_member's): the helper's call
  then `native_call_has_pending_error' (the walk returns when the
  error stayed pending).  The quit check is the same call; changed the
  same way, the pending test kept.
- native_proper_list_length (rt:5903, list_length for Fapply's count,
  Fmapcar's Flength and Flength): another form.  It tests
  quit_check_clear in line through the record and calls the helper
  only when a quit or a signal is pending (the helper in probably_quit's
  place); its measured path is GNU's form already, and the helper's
  re-find of the record runs only on the way to a quit.  Left.
Those two are measured (section 4) and committed after the
measurement, in their own commit.

Committed: e8c2d323 (native_memq and native_maybe_quit), f64e88c3
(native_assq and native_plist_member), each formatted and `cargo
check --all-targets' clean, pushed.

## 4. Measurement (callgrind, the minimal environment, one session)

Runner scratch/r471/run.sh (round 470's keep.py: env -i, valgrind
callgrind --dump-instr=yes, timeout 60, 100,000 and 300,000
iterations, a unit the difference over 200,000), one valgrind at a
time (m-base.sh, m-extra.sh, m-head.sh).  The base bin/b471a and the
head bin/h471a (f64e88c3's code; sbuild.sh, relbuild.sh's recipe at
-j2), directories of one length; probes.sh labels r471-b and r471-h.
The two scratch probes scratch/r471/probes/native-assq.el and
native-plist-member.el (`assq' of a key found third in an alist,
`plist-member' of a property found third, from native code; each walk
one quit check a call) ran on GNU and both builds.

Every native probe of tools/perf/probes (base, head): within 0.1 but
native-member 167.1 to 148.1.  native-base 51.2 and 51.1 (GNU 50.0).
Scratch: native-assq 173.1 to 164.1 (GNU 148.0), native-plist-member
186.1 to 183.1 (GNU 173.0).

`member' against GNU (GNU's native-member 160.0 in this session, its
native-base 50.0): head excess (148.1 - 51.1) - (160.0 - 50.0) = -13.0,
5.7's bound 3.5: within, 16.5 under it (the base +5.9, 2.4 over).
5.8 expected 148.1 (bin/s470b): met.

probes.sh (bin/b471a, bin/h471a; labels r471-b, r471-h):

    native-funcall         389.2        389.2      +0.0
    native-apply           389.2        389.1      -0.1
    native-mapcar         2994.8       2994.8      +0.0
    mapcar-bc            33702.9      33691.7     -11.2
    interp-ignore         2910.5       2910.4      -0.1
    lex-rec              43532.5      43530.5      -2.0
    dyn-rec              28625.2      28624.5      -0.7
    apply-11              1259.7       1259.7      +0.0
    callint            1162323.7    1162770.1    +446.4
    callint-p            16039.8      16039.0      -0.8
    string-match          2564.7       2564.7      +0.0
    killall              33746.0      33745.4      -0.6
    replace-match        30109.7      30110.1      +0.4
    upcase-unibyte        6814.6       6814.6      +0.0

[Superseded by the restatement after this paragraph (the review's F2):
the head is not lower by function in every environment.]
callint +446.4 is past its 50; by function (fn.py, scratch/r471/fn/,
base then head in one run each): PAD min total 1,162,386.9 to
1,161,557.3 (-829.7), PAD 1000 1,161,933.8 to 1,161,521.0 (-412.8);
native_memq 2,225.0 to 1,832.0 (-393.0) in both, the round's code.  The
functions that rise: at PAD min SymbolName::find_interned +36.0 (and
the obarray walk's StandardBuckets::lookup -221.0,
find_interned_in_buckets -170.0, text_key -82.0: the symbol-name
address cache's misses, which move with the binary, round 466);
in both the collector's conservative scan, DumpPrivate::marked_last
+5.7 and +6.4, mem_find +4.7 and +2.1, conservative_values' closure
+4.0 and +1.7; bigint Rem +2.2/+2.0 and +1.5/+1.4 (from a few
units' worth of calls, both near zero), the allocator +1.6/+1.4.  None
is the round's code (no symbol, collector or allocator code changed);
placement, as rounds 466 and 467 recorded for callint and lex-rec.

Restated after the review (F2; m2/r471-review.md 5b): the figures above
are those of fn.py's two work directories, and they do not hold in
every environment.  The review ran fn.py on the base and 5b27f977's
head in one work directory per PAD: PAD min -116.7 by function, PAD
1000 +1,293.2 (StandardBuckets::lookup +899.2,
find_interned_in_buckets +686.0, text_key +338.9; native_memq -405.0).
What holds: every function that rises is unchanged code (normalized
objdump of lookup, find_interned_in_buckets, text_key,
DumpPrivate::marked_last, mem_find, conservative_values' closure and
probably_quit, base against head, differs only in immediate addresses:
rodata constants and jump tables, function and data addresses; the
review's re-check), and the rise is the symbol-name address cache's
misses (AddressNames, 4,096 direct-mapped slots keyed by the text's
address, types/symbols.rs 34-67): calls of find_interned_in_buckets a
unit 10.0 on the base and 12.1 on the head at PAD 1000, a count that
moves with the binary's and the stack's addresses.  By environment
(work directory and PAD) the head ranges from -117 to +1,293 a unit; at
PAD 1000 by work directory alone from +92 to +1,293; the base stays
within 13 (corrected after the review's re-check).
No function the round changed or put in line rises (native_memq falls
405).  Placement, as rounds 466 and 467 recorded; the same holds for
h471a's +446.4 here, whose risers are the same cache's walk and the
collector's scan.

Startup, four runs each: base 111,540,503, 111,537,875, 111,539,962,
111,539,255 (mean 111,539,398.8); head 111,477,909, 111,479,636,
111,476,357, 111,482,087 (mean 111,478,997.3): 60,401.5 lower (startup
runs native code's memq and assq).

## 5. `member''s path after the stage, against GNU's

Listings: scratch/r471/acct/h471a-native-member.txt (cgi.py COMPACT of
the head's callgrind files, native_memq and `member''s entry
native_subr_1184) and h471a-member-fn.txt (by function); GNU's from
round 470 (scratch/r470/acct/gnu-native-member-ann.txt, addr2line's
inline chains; GNU's binary is the same).  By function a unit: the
head native_subr_1184 14, native_memq 80, the loop's probe function
27.01 and `<''s entry native_subr_1285 27 (148.1); GNU Fmember 22,
Fmemq 85, the probe function 27.01, Flss 26 (160.0).  The subr part:
94 against 107, -13; the loop's +1 is 5.7's subtracted loop.

Every instruction placed in one group (the probe walks (a b c) for
`c': two mismatching cells, a match, one quit check, one regrow):

| Group | Emaxx (head) | GNU | Size |
|---|---|---|---|
| E1 the entry | native_subr_1184: `push; sub', ACTIVE_CALL's `mov %fs; test; je', two argument moves, the symbol tag test `test; je', the record's move, `call', `add; pop; ret' (14) | Fmember: `endbr64', six pushes, `mov', `sub', SYMBOLP's `and; je' with LIST's spill and reload, `add', `mov', six pops, `jmp Fmemq' (22) (G/fns.c:1903-1912, eq_comparable_value 1896) | -8 |
| E2 the frame | six pushes, `sub' (7) | `endbr64', six pushes, `sub' (8) (G/fns.c:1918) | -1 |
| E3 the setup | LIST's consp test `mov; and; cmp; jne' and a `mov %rdx,%rax' made twice (6), the PSEUDOVECTORP constant (1), ELT's tag (2), q, max, n (3), tail and tortoise (2) | consp `mov; sub; test; jne' (4), LIST's spill (1), four moves (4), q, max, n (3), ELT's tag (2), two constants (2), `jmp' (1) (G/fns.c:1919-1921) | -3 |
| E4 the cells | three `mov; cmp; je' (9), two mismatches' flag read `mov; mov; mov; cmpb; jne' (10): 19 | three of XCAR, the flag's `cmpb', XCONS's `lea', two moves, `je', `cmp; je' (24) (G/fns.c:1921, lisp.h:1356-1358) | -5 |
| E5 the steps | two cdr and counter `mov; dec; je', the tortoise compare `cmp; je' (8) | two `mov; sub; jne', `cmp; je' (8) (G/fns.c:1920) | 0 |
| E6 the consp test after each step | `mov; and; cmp; jne' twice (8) | `lea; test; jne' twice (6), the second in the regrow's block (G/lisp.h:1494, fns.c:1920) | +2 |
| E7 padding | two executed `nopw 0x0(%rax,%rax,1)' before E6's `cmp' | none | +2 |
| E8 the quit check | the environment's load `mov 0x10(%rdi),%r8' (1), quit-flag's `cmpq; jns' (2), PENDING_SIGNALS' `movzbl; test; jne' (3), the count `dec; jg' (2): 8 | `cmpq Vquit_flag; je' (2), `movzbl pending_signals; test; je' (3), `sub; test; jg' (3): 8 (G/lisp.h:3945, fns.c:1920) | 0 (the load +1, the count -1) |
| E9 the regrow | `add; mov; sar; mov; mov' and the `jmp' back to E6's test (6) | `add; mov; mov; mov; sar' (5), its consp test in E6 (G/fns.c:1920) | +1 |
| E10 the exit | `add', six pops, `ret' (8) | `add', the result's `mov', six pops, `ret' (9) (G/fns.c:1925) | -1 |

Sum -8 - 1 - 3 - 5 + 0 + 2 + 2 + 0 + 1 - 1 = -13.  The quit-flag read
of E8 uses the interpreter's state pointer that E4's flag read loaded
(r9); the walk reaches the check only after a mismatch, so it is
always loaded.

Left over GNU's (Emaxx's instructions GNU's path does not execute),
with their classes:
- E1's ACTIVE_CALL `mov %fs; test; je': 5.7's 3 (the bound), inside
  E1's credit.
- E6, the consp form, 2: (b), shown, "LLVM's code of GNU's form,
  shown" (5.8's M5 consp form, adopted in 5.9; lisp.h's
  subtract-and-mask form gives LLVM's `and; cmp', round 470's check).
- E7, two executed pads, 2: "the jump-erratum padding" (5.9).
- E8, the environment's load, 1: new on this path (the base's helper
  loaded it inside its 15); see the scratch builds below.
- E9, the regrow's `jmp', 1: 5.8's M5 "(b), unshown"; see below.
- E3's second `mov %rdx,%rax', 1, inside the setup's credit of 3.

### 5.1 Scratch builds for E8 and E9 (not committed; the worktree restored after each)

- s471a (f64e88c3 + native_memq's step written as lisp.h's
  FOR_EACH_TAIL_INTERNAL increment, `((--q != 0 || (maybe_quit, 0 <
  --n) || (regrow, false)) && tail == tortoise) ? cycle', literally,
  as one Rust condition): native-member 148.2 (148.1); native_memq 80,
  insdiff against the head: the count's `dec; jg' becomes `cmp $0x2;
  jl', nothing else; the regrow's `jmp' back to the consp test and the
  two pads stay.  So E9 is (b), shown: LLVM's code of GNU's form (its
  block placement: GCC duplicates the consp test into the regrow's
  block and branches into the loop's body; LLVM puts the test once and
  jumps to it).

- s471b (f64e88c3 + native_maybe_quit testing quit_check_clear
  through the record first and returning, then the interpreter's
  maybe_quit with the environment, its test folded by LLVM):
  native-member 147.1 (148.1; native_memq 79: E8's environment load
  gone, registers renamed, the pending test's branch reversed),
  native-plist-member 181.2 (183.1), native-assq 164.2 (164.1),
  native-mapcar 4,759.8 (4,761.8), native-apply 560.1 (561.2),
  native-funcall 351.1 (351.1).  So E8's load is (a): lisp.h's
  maybe_quit reads the two flags and nothing else before its test, and
  that form removes it.

E8 is the stage's own quit check, and GNU's form removes the load, so
it is taken (5.9: a piece on the probe's path is shown or removed):
native_maybe_quit tests quit_check_clear through the record and calls
Interpreter::probably_quit (made pub(crate); #[cold], eval.c's
probably_quit) with the record's environment only when a flag is set,
lisp.h 3945's form exactly, where s471b re-tested in maybe_quit.  The
helper, `with_active(native_maybe_quit)', is the same test then call.
Built as h471b and measured in full again (section 6).

Committed: 5b27f977 (native_maybe_quit: quit_check_clear through the
record, then Interpreter::probably_quit with the record's environment;
probably_quit pub(crate)).  Formatted, clippy `--all-targets
--all-features -D warnings' clean (scratch/r471/clippy.log).

## 6. The head, measured again (bin/h471b, 5b27f977's code)

Every native probe against the base (np-b471a.txt, np-h471b.txt):
within 0.1 but native-member 167.1 to 147.1; scratch native-assq
173.1 to 163.1 (GNU 148.0), native-plist-member 186.1 to 182.2 (GNU
173.0).  native-base 51.1 (base 51.2, GNU 50.0).

`member': head 147.1, GNU 160.0 (this session): excess (147.1 - 51.1)
- (160.0 - 50.0) = -14.0, 5.7's bound 3.5: within, 17.5 under (the
base +5.9, 2.4 over).  native_memq 79 against Fmemq 85, the entry 14
against Fmember 22.

probes.sh (r471-i) against the base (r471-b): native-funcall 389.2
(389.2), native-apply 389.1 (389.2), native-mapcar 2,994.8 (2,994.8),
mapcar-bc 33,695.3 (33,702.9), interp-ignore 2,910.5 (2,910.5), lex-rec
43,530.5 (43,532.5), dyn-rec 28,624.7 (28,625.2), apply-11 1,259.6
(1,259.7), callint 1,162,751.3 (1,162,323.7, +427.6), callint-p
16,039.7 (16,039.8), string-match 2,564.6 (2,564.7), killall 33,746.5
(33,746.0, +0.5), replace-match 30,110.3 (30,109.7, +0.6),
upcase-unibyte 6,814.8 (6,814.6, +0.2).  callint by function: below.

Startup, four runs: 111,480,422, 111,480,408, 111,480,355, 111,480,618
(mean 111,480,450.8), 58,948.0 under the base's 111,539,398.8.

Guards on 5b27f977's tree, gate profile: the new guard and round 467's
(walks_of_delq_member_and_assoc_answer_as_fns_c), each plain and under
EMAXX_GC_VERIFY=1: passed (54.4, 61.7, 54.0, 58.9 s); the library's
native_comp::runtime tests 206 passed (native_maybe_quit_follows_
eval_c_process_quit_flag, native_memq_uses_the_fns_c_cons_walk and
native_plist_member_follows_fns_c_pair_traversal among them).  The
same ran on f64e88c3's tree: passed, 206 passed.

### 6.1 `member''s path after the stage (h471b)

The table of section 5 holds but for E8: the quit check is quit-flag's
`cmpq $0x0,0x1090(%r8); jns' (2), PENDING_SIGNALS' `movzbl; test; jne'
(3) and the count's `dec; jg' (2), 7 against GNU's 8 (lisp.h:3945,
fns.c:1920): -1, the count's form (`dec; jg' against `sub; test; jg').
The sum is -14 (94 - 1 = 93 against 107).

Left over GNU's, each named and classed (nothing recorded here; the
landing side records):
- E1's ACTIVE_CALL read, `mov %fs; test; je' (3): 5.7's bound, inside
  the entry's credit of 8.
- E6, the consp test's form, `mov; and; cmp; jne' against lisp.h's
  `lea; test; jne', twice (2): (b), shown, "LLVM's code of GNU's
  form, shown" (5.8's M5 consp form, adopted in 5.9, round 470's
  check of lisp.h's subtract-and-mask form).
- E7, two executed `nopw 0x0(%rax,%rax,1)' (2): "the jump-erratum
  padding" (5.9).
- E9, the regrow's `jmp' back to the consp test (1): (b), shown by
  s471a, "LLVM's code of GNU's form, shown" (lisp.h's increment written
  as its chained condition: the `jmp' stays).  Was 5.8's "(b),
  unshown".
- E3's second `mov %rdx,%rax' (1): inside the setup's credit of 3
  (GNU's setup spills LIST and makes four moves).
No unshown piece is left on the probe's path; no (a) piece is left
(E8's environment load, (a), was removed by 5b27f977).

[Superseded by the restatement after this paragraph (the review's F2):
the head is not lower by function in every environment, and memcmp
does not move between runs of one binary in one environment; the three
base memcmp figures below come from different work directories and
PADs.]
callint by function, base against h471b (fn.py, scratch/r471/fn/
callint2-*.txt): PAD min 1,162,066.5 to 1,161,695.9 (-370.6), PAD 1000
1,162,243.7 to 1,161,959.8 (-283.9); native_memq 2,225.0 to 1,820.0
(-405.0) in both.  Risers: libc's __memcmp_avx2_movbe +31.2 and
+117.2, which moves from run to run of the same binary (the base's own
reads 7,517.3, 7,591.9 and 7,495.6 in three runs; h471a's run read it
-24.9: the randomly seeded HashMap round 466 named for callint-p);
the collector's conservative scan, DumpPrivate::marked_last +4.1 and
+6.8, mem_find +0.8 and +2.2, conservative_values' closure +0.8 and
+1.9; HashMap insert +1.3; bigint Rem +1.3 and +0.9 (from near zero).
None is the round's code; callint's +427.6 in probes.sh's directory is
placement, as at h471a (section 4).

Restated after the review (F2): as section 4's restatement.  In the
review's session, one work directory per PAD, base and 5b27f977's head:
PAD min -116.7 and PAD 1000 +1,293.2 by function; the base against
itself -8.4 and -12.9, memcmp within 0.25, so memcmp does not move from
run to run of one binary in one environment (its differences above are
between work directories and PADs).  The rise is the symbol-name address
cache's misses (find_interned_in_buckets 10.0 calls a unit on the base,
12.1 on the head at PAD 1000; lookup, find_interned_in_buckets and
text_key unchanged code, normalized objdump), whose count moves with
the binary's and the stack's addresses: the head from -117 to +1,293 a
unit by environment (work directory and PAD), from +92 to +1,293 at PAD
1000 by work directory alone, the base within 13 (corrected after the
review's re-check).  No function the round changed or
put in line rises.  So callint's +427.6 is placement, as rounds 466 and
467 recorded, and the cost condition is met.

## 7. Checks

- cargo fmt --check before each commit; `cargo check --all-targets'
  before e8c2d323 and f64e88c3; clippy `--all-targets --all-features
  -- -D warnings' on 5b27f977's tree: clean.
- The new guard: base (its binary, directly) and GNU alike, plain and
  under EMAXX_GC_VERIFY=1; gate profile at 1da656fa, f64e88c3 and
  5b27f977, plain and under EMAXX_GC_VERIFY=1: passed each time.
  Round 467's guard at f64e88c3 and 5b27f977, both ways: passed.
- `cargo test --profile gate --lib native_comp::runtime' at f64e88c3
  and 5b27f977: 206 passed, 0 failed.
- tools/round_audit.py --base ad4e0d6f: 0 hard findings; 219 changed
  lines, tests +1/-0, assertions +1/-0.
- Not run: the full gate (the landing side's).

## 8. Found, outside the round

- Byte code's `memq' (vm.rs Bmemq, its walk in place) and `assq'
  (`assq_in_place') test quit-flag alone at FOR_EACH_TAIL's check, not
  pending_signals: a delayed message's atimer due at the walk runs in
  GNU's byte-code walk and not in Emaxx's (scratch/r471/try/t3.el).
- Byte code's `length' of a list with a quit pending returns its
  length and leaves the quit; GNU's Blength calls Flength, whose
  list_length quits at the 2nd step (try/t1.el, the zz-qb rows).
- `assq' from native code (scratch probe) is 163.1 against GNU's 148.0
  (+14.0 over the loop's), `plist-member' 182.2 against 173.0 (+8.1):
  no probe of 5.1 covers them; not D4's counted probes.
- The guard's commit (1da656fa) has no blank line after its subject,
  so git takes the whole first paragraph as the subject (my slip; not
  amended, as the rules require).

## 9. Status at hand-back

Done: the guard (1da656fa), the stage (e8c2d323), the same change in
native_assq and native_plist_member (f64e88c3), and lisp.h's maybe_quit
form in native_maybe_quit, removing E8's environment load (5b27f977);
all pushed to wip/r471.  `member' 147.1 against GNU's 160.0, -14.0 over
the loop's, 17.5 under 5.7's bound.  Left for the landing side: the
review, the full gate, recording by name the deviations named in 6.1
(E6 and E9 under "LLVM's code of GNU's form, shown", E7 under "the
jump-erratum padding"), and the findings of section 8.

## 10. Fix pass (briefs/r471-fix.txt; m2/r471-review.md F1, F2)

- F1: 9f4af93c, comments only (no code line changed; fmt --check and
  `cargo check --all-targets' clean; no build or test run, the gate
  running on 5b27f977).  native_maybe_quit's comment now says quit-flag
  is read through the record's interpreter and the pending signals from
  the process-wide PENDING_SIGNALS, as GNU's pending_signals is a
  global; runtime_maybe_quit's names its callers: the link table's, for
  native code's own checks, which hold no record, and
  native_proper_list_length's, which tests the flags through its record
  first and calls it in probably_quit's place.  The round's other
  comments, read for the same kind of misstatement, gave four in the
  guard's program, fixed in the same commit: "each [debugger] ...
  returns" (two throw or signal), "stores the walked element" (it
  stores `z'), "the quit that F's walk takes" (the interpreter's, and
  byte code's for `plist-member' through Bcall, come at a check before
  the walk), and byte code's `assq' testing quit-flag in its walk
  (assq_in_place tests it before walking).  Section 8's first finding
  has the same slip: byte code's `assq' tests quit-flag before it walks,
  not at FOR_EACH_TAIL's check; neither it nor `memq' tests
  pending_signals.
- F2: the callint paragraphs of sections 4 and 6 are marked superseded
  and restated after each with the review's measurement and mechanism.

## 11. After the re-check (landing side)

The re-check passed F1, raised F3 (zz-dcatch's comment omitted the
quit check native code's `plist-member' reaches under its own handler;
the store debugger's `(z . 9)' in an alist) and failed F2 by one
sentence (-117 and +1,293 are PAD min and PAD 1000, not work directory
alone).  F3: 830d2234, comments only.  F2: sections 4 and 6 corrected
in place above, with the re-check's correction of the shifted
immediates (not all rodata).
