# Round 474 review: D4 stage S23, `quo' in line in its entry

Reviewed: wip/r474, 82934ec4..eac8d1c7 (940b8a5f the guard, d2dab328 the
hint, eac8d1c7 form B), judged at eac8d1c7.  Binaries: base
bin/b474a/emaxx (45bc422c, build.log dirty 0), head bin/h474b/emaxx
(build.log: `eac8d1c7', `0', RELBUILD-DONE), form builds bin/h474a,
bin/s474b, bin/s474c; GNU /home/user/emacs/src/emacs (636f166).  No
cargo run, nothing in /home/user/emaxx-r474 changed (`git status' clean
before and after).  Scratch: /home/user/emaxx-work/scratch/r474rev/
(beh/ the behaviour runs, w/ the callgrind work directories, fn/ the
fn.py runs, acct-*.txt the instruction listings, q1.out to q5.out the
measurement logs).  GNU under `ulimit -v 3000000' and `timeout 60',
Emaxx under `timeout 120', one valgrind at a time.  Base and head paths
are of one length (bin/b474a, bin/h474b), work directories of one length
per probe (w/b474a/..., w/h474b/...).

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS (callint-p dearer by
8-14, shown placement; notes below), 6 PASS, 7 PASS, 8 PASS (log-only
notes).  No finding against the round.

## 1. Scope: PASS

- The source diff (`git diff 82934ec4..eac8d1c7 -- src', numstat
  runtime.rs 4/3, numeric.rs 14/5) is `#[inline(always)]' at
  numeric.rs:243, the float scan at numeric.rs:252-260, and two
  comments (numeric.rs:230-242, runtime.rs:3148-3155).  No static,
  OnceLock, thread-local, cache, table, type, tag, fast path or
  dispatch: grep of the added lines for static/OnceLock/thread_local/
  unsafe/Cell/HashMap/cache finds nothing.
- Order against data.c 3315-3347: numeric.rs:245-261 is the first
  argument's check (check_number_coerce_marker, 3323), `nargs == 1'
  (3324-3339, `quo_one'), the float scan (3343-3345, now data.c's own
  loop from ARGNUM 2 below NARGS), then arith_driver (3346).  GNU's
  tail call is a call and the `Result''s test in the entry (Q4').
- Where it runs.  Function sizes, base against head (nm -C -S, every
  t/T symbol): only three differ: native_subr_1277 93 to 431 bytes,
  numeric's LIFTED_PRIMITIVES `lifted' for "/" 8 to 357, and `quo' (357)
  is gone; every other function has its size, and the head's code of
  find_interned and live_small_vector_holding is the base's but for
  absolute immediates.  The head's entry (bb8a40) has no test of no
  argument after `test %rdi,%rdi; jle' and no reference to
  quo_without_arguments (scratch dis-h474b-1277.txt): folded as S23 says.
- Its other caller, the subr's function (the arm's `lifted', reached by
  byte code's Bquo when its fixnum test fails, byte code's and the
  interpreter's funcall and Fapply): at the base `mov (%rdi),%rdi; jmp
  quo'; at the head Fquo's body itself (b3da00), keeping its
  `test %rdx,%rdx; je' to quo_without_arguments.  Cost there, fn.py at
  PAD min (fn/bcf-quo-bh-min.txt, fn/bcm-quo-bh-min.txt): byte code's
  funcall of `/' 367.7 to 362.7 (`lifted' 2 + `quo' 30 to 27), Bquo of a
  marker 415.7 to 410.7 (2 + 43 to 40): 5 cheaper.  Native funcall and
  apply of `/' reach the native entry (fn/nf-quo-bh-min.txt,
  na-quo-bh-min.txt: `quo' -30, native_subr_1277 +21): 300.1 to 291.1
  and 446.1 to 437.1.  Byte code's Bquo of two fixnums never reaches
  `/' (vm.rs:2010, 2929 fixnum fast path; 137.7 to 137.7, no function
  moves).  Nothing spreads past `quo' and its two in-line sites.

## 2. Soundness: PASS

The fold is LLVM's proof, not an assumption: the source keeps
`let Some(first) = args.first() else { ... }' (numeric.rs:245), and the
only entry caller tests `argument_count >= 1' before making the slice
(runtime.rs:3172-3176); at the arm's function, which has no such test,
the test stays (b3da05 `test %rdx,%rdx; je b3dacf' to
quo_without_arguments).  Both comments state the fold and where it
holds.  No `unsafe' is added; the existing `from_raw_parts' at
runtime.rs:3176 and its contract (# Safety, runtime.rs:3163-3165) are
unchanged.

## 3. Behaviour: PASS

The hint changes no answer, signal, signal data or frame: the body
pushes no frame, its error still returns to `invoke_direct_subr''s
`remember_active_helper_error' after the body, and the order of checks
is the base's.  Form B scans the same indices in the same order with no
side effect, so the same float is found (or none).  Run on GNU, base
and head (scratch beh/, `runall.sh'):

- beh/mine.el (my own, 82 rows by native callers of 1, 2, 3, 6 and 10
  words with no handler and with one per error symbol, byte code,
  native apply and funcall: fixnums, floats, mixed, markers in a buffer
  and nowhere at each place, zero divisors fixnum and float (5 0),
  (5 0.0), (5.0 0), (0 0), (5 0 1.0), (5 1 0), (5 0 x), bignum by 0 and
  0.0, wrong types first and later, one argument (incl. 0, 0.0, -0.0,
  bignum, markers, x, nil), many arguments, most-negative-fixnum by -1,
  by -1 -1, by -1 2 1 1 1, by -1.0; 11 debugger-frame rows; the reach
  of a recursion under max-lisp-eval-depth 400 before and after 400
  rounds of 10 signals under max-lisp-eval-depth 100): GNU, base and head
  94 lines, status 0, stdout and stderr byte-identical.  The depth line
  `... 392 390 9' is the same on all three.
- The guards' programs extracted from tests/cli_parity.rs: the new one
  58 lines, round 465's 140 lines: identical on GNU, base and head.
- All three programs on the head under EMAXX_GC_VERIFY=1: identical to
  GNU.

## 4. The guard: PASS

Rows of 3 and the rows pinning them (O = round 465's
native_byte_compiled_and_interpreted_quo_times_and_logand_answer_as_their_defuns,
N = 940b8a5f's native_quo_of_many_divisors_and_after_many_signals_answers_as_fquo,
row k as printed):
- fixnums: O `(/ 7 2)', `(/ -7 2)'; N 0, 1, 31, 39.
- floats: O `(/ 7.0)', `(/ 0.0)', `(/ 5.0 0)'; N 2.
- mixed: O `(/ 7 2.0)', `(/ 100 3 2.0)', `(/ 100.0 3 2)'; N 3-5, 32, 33.
- markers: O `(/ zz-m 2)', `(/ 21 zz-m)', `(/ zz-mn 2)', `(/ 2 zz-mn)';
  N 12-15, 37, 47, 50.
- zero divisor, fixnum: O `(/ 5 0)', `(/ 5 1 0)', `(/ zz-big 0)'; N 6, 7,
  34, 35, 43.  Float: O `(/ 5 0.0)', `(/ 0 0.0)', `(/ 5 0 1.0)'; N 8-11.
- wrong type first: O `(/ x 2)', `(/ "a" 2)', `(/ x 2 1.0)'; N 22.
  Later: O `(/ 2 x)', `(/ 2 (1))', `(/ 2 3 x)', `(/ 2 x 1.0)'; N 23-30, 36, 45.
- one argument: O `(/ 7)' ... `(/ nil)' (11 rows, op q1 from zz-n/zz-h).
- many arguments: N 0-50 (four, five and eight words).
- most-negative-fixnum by -1: O `(/ mnf -1)', `(/ mnf -1 -1)'; N 19-21, 49.
- a signal caught by the native caller's handler, its data: the zz-h
  columns of O and N (`(handled (arith-error))', `(handled
  (wrong-type-argument number-or-marker-p x))', `(handled (error "Marker
  does not point anywhere"))').
- the depth after many signals: N's last line (500 rounds under
  max-lisp-eval-depth 200, the answers and `(length (backtrace-frames))').
- frames at a signal: O's zz-frames rows, N's 6 frame rows.

Expected values are GNU's at run time (`assert_same', cli_parity.rs:757,
compares with the oracle); the implementer's scratch guard/gnu.out is
GNU's.  No test is changed or removed: tests/cli_parity.rs +124/-0, no
other test file, no `#[test]' in the src diff.  No Emaxx code path hands
work to GNU; the tests run GNU only as the oracle.  abi.rs: the log's
`cargo test --profile gate -j2 --lib native_comp::abi' (scratch
r474/abi-head.txt: 8 passed, each_subr_carries_the_constant_entry_of_its_name
among them) ran on the hint's text before d2dab328; on eac8d1c7's text
(forms/numeric.rs.formB equals `git show eac8d1c7:...numeric.rs';
lib-b.txt 07:34, commit 07:44) `--lib native_comp' 235 passed with the
same eight, also under EMAXX_GC_VERIFY=1 (lib-b-verify.txt); cli_parity
`quo' 2 passed plain and verified.  abi.rs is unchanged; nothing failed,
so no codegen-unit fix was needed.

## 5. Cost: PASS

a. Mine (one session, 100,000/300,000, q1.out):

| probe | GNU | base | head | log (base, head) |
|---|---|---|---|---|
| native-quo | 158.0 | 175.1, 175.1 | 166.1, 166.2 | 175.2, 166.1 |
| native-base | 50.0 | 51.1 | 51.1 | 51.2/51.1, 51.1 |
| native-mapcar-nat | | 3,049.1 | 3,049.3 | 3,048.3, 3,048.6 (h474a) |
| native-maphash-nat | | 1,396.2 | 1,396.1 | |
| native-apply-nat | | 424.1 | 424.2 | |
| native-funcall (env) | | 380.2 | 380.2 | |
| native-plus | | 86.1 | 86.2 | |
| native-apply, native-mapcar | | 380.2, 2,949.9 | 380.2, 2,950.2 | |
| mapcar-bc, lex-rec, callint | | 33,495.4, 43,435.7, 1,160,540.1 | 33,491.9, 43,433.2, 1,159,900.2 | |
| callint-p | | 16,051.7 | 16,065.7 | 16,049.6, 16,061.4 (s474b) |

Agreement within 0.5: native-quo, the loop, GNU, h474a 169.2 (log
169.1), s474c 166.1 (166.2) and its native-plus 86.1 (86.1) agree;
native-mapcar-nat's difference agrees (+0.2 against +0.3), its absolute
is 0.8 off (another work directory).  callint-p does not: +14.0 by
unit.py against the log's +10.9/+11.8.

`quo''s excess: (166.1 - 51.1) - (158.0 - 50.0) = +7.0, 5.7's bound 3.5,
3.5 over (the base +16.0).  Plan 175.1 to 169.1 at bf6822fe: here the
base is 175.1, the hint alone (h474a) 169.2, the head (with form B)
166.1.

callint-p is not `callint' (the minibuffer read, held to 50): it is held
to 2 and is dearer by 8-14, so it needs placement shown.  fn.py (fn/):
base to head +8.0 at PAD min (__memcmp_avx2_movbe +7.7,
live_small_vector_holding +1.2) and +13.7 at PAD 1000 (+12.2, +1.5);
base to base -0.3 and -0.0, head to head +0.8; no other function moves
by 0.25.  The same two functions in both environments, the size moving
with the environment (the log: +8.1 and +10.2).

b. The layout claim holds.  memcmp, per instruction (callgrind
--dump-instr, PAD min, memcmp-*.txt): 16 calls a unit on both sides;
2.03 calls a unit leave the one-vector path (188915-188933) for glibc's
page-cross path (188940-1889fd), whose test is `(%edi | %esi) & 0xfff >
0xfe0' (188905-188913): the compared buffers' page offsets, and the
binary's .data, .data.rel.ro and .bss sit 0x140 (320) bytes later at the
head (readelf), .rodata's start unchanged.  live_small_vector_holding's
code is the base's instruction for instruction (objdump, 106 lines, no
difference); it walks more vectors (its loop 0.53-0.74 to 0.63-0.87 a
unit, lsvh-*.txt) while mem_find (54.1) and the scan's calls are
unchanged: data, not code (round 472 saw it +1.2 on a change off its
path).  No function that rises is changed or put in line by the round.
mapcar-bc, the log's other placement reading (h474a only), is 3.5
cheaper at the head.  Startup (callgrind, `--eval nil', q3.out and
q4.out): three four-run means, base 111,479,617, 111,479,746,
111,479,426; head 111,479,658 (+40, inside the runs' 2,000-3,700
spread), 111,478,441, 111,478,624; twelve runs: head 689 under.  Text:
.text 10,090,376 to 10,090,696 (+320); s474b's .text is h474b's
byte for byte (objcopy, cmp).

## 6. The leftover: PASS

My listings (acct-h474b.txt, acct-b474a.txt, acct-gnu.txt): head entry
40 + arith_driver 70 = 110 against Fquo 26 + check 11 + 11 + arith_driver
55 = 103: +7, the measured excess.  The base's arith_driver path and the
head's are the same 70 instructions (normalized diff empty).  Each piece
of the log is where it says: frames 8 against 13 (-5); GNU's first
check's call, sub, mov, add, ret and Fquo's copy (-6); Q1 `test; jle'
bb8a4b; Q2 bb8a54-bb8a63 (3); Q3 bb8a69 and bb8bb3; Q7's FIXNUMP
bb8adc-bb8ae5 (+1); the scan's guard `cmp $0x3; jb' bb8b86 against
`mov $2; cmp $2; jg; jmp' (-2); Q4' `call' bb8bc1, `ret', `mov; mov; jmp'
bb8bc6-bb8bcc, `test; jne' bb8b20 (+6); the pads `nopl' bb8a5d and
bb8b1c, each before a fused test-and-branch that would cross a 32-byte
line (bb8a60, bb8b20): +2; arith_driver +4 as 5.8 (Q6 -5, Q7 +2, Q10 +6,
Q11 +2, Q12 +4, Q13 -5, Q14 -1, Q15 +1, b4c9f8 `xor', b4c9fa `jmp').
Sum +3 + 4 = +7.  Classes: credits -25, bound 3, (b) by adopted names 16
(Q1 2, Q3 2, Q4' 6, Q10's spill 1, Q12 4, Q15's `xor' 1), (b) "LLVM's
code of GNU's form, shown" 11 (Q7 3, Q10's 5, Q11 2, Q15's `jmp' 1 by
form C), "the jump-erratum padding" 2; Q4' is 6 as recorded.  No piece
is in no class.

## 7. The unshown pieces: PASS

- Q8: the base's two were quo's loop-head alignment (b4bd39, 7 bytes; a
  loop alignment, the pair after it crosses no line without it) and the
  erratum pad before the tail `jmp' (b4bd7c).  At the head the probe
  executes no loop-head pad (form B: `cmp $0x3,%rbx; jb' bb8b86 past the
  loop; its pad bb8b91 runs only for three or more words, once, as the
  base's did); the two executed `nopl' are jump-erratum pads (5.9's
  name).  Form B is data.c 3343-3345's loop; s474b's build.log is
  d2dab328 with one dirty file whose diff is exactly eac8d1c7's; mine:
  s474b 166.1, h474b 166.1/166.2 (log 166.1); the arm's and N >= 3
  scans are no dearer (7N - 10 against 7N - 9).
- Q9: gone: the call's moves are three against Fquo's three (bb8bb6-
  bb8bbe against 1de43c-1de442).
- Q15's `jmp': still executed (b4c9fa).  Form C (s474c: build.log
  d2dab328, one dirty file, form B plus `#[inline(never)]' on
  bignum_arith_driver, as named): my 166.1 (log 166.2), native-plus
  86.1 (86.1); its Ok path is still `xor; jmp' to the shared epilogue
  (acct-s474c.txt, b4c9b3-b4c9b5).  The head's own code is data.c's
  `return make_int (accum)' and the other form is data.c's source shape;
  the reason no further form exists is sound.

## 8. Anything else: PASS

The new and changed comments match the code and data.c:
numeric.rs:230-242 (the arm's function and the entry take it in line;
without the attribute the entry calls it and the arm's function jumps to
it: base bb8426 `call quo', b3d3a3 `jmp quo'); runtime.rs:3148-3155;
the test's comment (data.c 3315-3346, 2682, 3343-3345, 3112, 3215 all
right); the commit messages (eac8d1c7's 13-byte no-op is h474a's
bb8b93-bb8ba0, its parent's).  No comment left naming `quo' out of line
(grep of src and tools).  Notes on the log only, none affecting the
verdicts: h474a is called "the text the commit carries", but its
build.log diff has comments that differ from d2dab328's (code the same);
the log's form C note says GCC's arith_driver ends in tail calls, but
GNU's binary has bignum_arith_driver in line in arith_driver (no symbol)
with seven `ret's, and data.c's tail call is 3265-3267, not 3264-3266.

## Outside the round

- callint-p moves by 8 to 14 a unit with layout alone (glibc memcmp's
  page-cross branch on find_interned's comparisons, the conservative
  scan), the size changing with PAD and the work directory; its 2-a-unit
  condition is settled by fn.py each round.
- Startup's runs of one binary spread by 2,000-3,700 instructions, so a
  four-run mean can sit tens above the base by chance (here +40 in one
  set of three).
