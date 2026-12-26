# Review of round 471 (D4 stage S20: Fmemq's maybe_quit on the record native code's walk holds)

Under review: ad4e0d6f..5b27f977 on wip/r471 (1da656fa the guard, e8c2d323 native_memq,
f64e88c3 native_assq and native_plist_member, 5b27f977 the flags tested before probably_quit).
Binaries: base bin/b471a (f66e5014), head bin/h471c (5b27f977, build.log: `5b27f977`, `0` dirty,
RELBUILD-DONE).  bin/h471b, which the log measured as "5b27f977's code" (its build.log reads
f64e88c3 with 2 dirty files), is byte-identical to h471c (`cmp`: same), so the log's h471b figures
are the reviewed binary's.  GNU: /home/user/emacs/src/emacs, every run under `ulimit -v 3000000`
and `timeout 60`; every Emaxx run under `timeout 120`.  Scratch: scratch/r471rev/ (runners
runrow.sh, runverify.sh, runbin.sh; measurement m1.sh, m2.sh; listings acct/; mutants mx/mut/).
No build, test, git or edit was run in /home/user/emaxx-r471.

Paths: `rt` is src/lisp/native_comp/runtime.rs at 5b27f977.

## Verdicts

| Q | Verdict |
|---|---|
| 1 Scope | PASS |
| 2 Soundness | PASS |
| 3 Behaviour | PASS |
| 4 The guard | PASS (one note on its comment) |
| 5 Cost | PASS on the condition (callint's excess is placement), but the log's evidence for it does not hold: F2 |
| 6 The leftover | PASS |
| 7 Anything else | FAIL: F1 (comments), F2 (a log claim) |

## 1. Scope: PASS

- The source diff is 3 files: src/lisp/eval/core.rs 1+/1-, rt 27+/10-, tests/cli_parity.rs
  180+/0- (`git diff --numstat`).  Its added lines contain no `static`, `thread_local`,
  `OnceLock`, cache, `struct`, `enum`, `impl` or `const` (grep of `^+`: no match).  No table, tag,
  fast path or dispatch is added: one function, `native_maybe_quit` (rt:7041-7050), and three
  call sites (rt:6132, 6243, 6356).
- `native_maybe_quit` is lisp.h:3942-3946 and nothing else: `quit_check_clear()` through the
  record (quit_flag_is_nil, then `atimer::signals_pending()`, core.rs:1968-1970, the same two
  reads in the same order as `!NILP (Vquit_flag) || pending_signals`), then the same call,
  `probably_quit(env)` (core.rs:1981), with its error passed to `remember_helper_error(active, _)`.
  That is `Interpreter::maybe_quit` (core.rs:1955-1963: quit_check_clear, then probably_quit)
  inlined, and the helper's old body (`with_active(|a| a.interpreter.maybe_quit(a.environment))`
  plus remember_helper_error) on a given record.  The only difference from the old helper is
  where the environment's reference is made: before, as maybe_quit's argument, ahead of the test
  (the base's runtime_maybe_quit loads `mov 0x10(%rbx),%rsi` before the quit-flag compare); now
  on the slow path only (head: after the flag tests, before `call probably_quit`).  The head's
  runtime_maybe_quit differs from the base's by exactly that move and alignment no-ops
  (normalized objdump diff).
- `probably_quit` made pub(crate): `grep '\.probably_quit('` finds core.rs:1962 (its own
  maybe_quit) and rt:7046 (native_maybe_quit) only.  No other caller.
- Nothing spreads past the three walks and the helper.  runtime_maybe_quit's other users (the
  link table, rt:7078; native_proper_list_length's slow path, rt:5903; the test at rt:8681) get
  the same semantics.  No test module code changed (all src changes are above rt:7652, where
  `mod tests` begins).

## 2. Soundness: PASS

- References made from the record.  `unsafe { &*active.interpreter.get() }` (rt:7042) is a
  temporary of the `if` condition.  It is not held across probably_quit.  The `&mut Interpreter`
  and `&mut Env` made at rt:7045-7046 are probably_quit's receiver and argument, the call's own
  references, as the old helper's were.  The debugger's Lisp derives from them: invoke_nested
  replaces and restores the record's cells (rt:2567-2576); a thread switch's guard restores
  ACTIVE_CALL to the same record (runtime/suspension.rs:193-207).  After the call only
  `remember_helper_error(active, error)` uses the record, and it reads the cells again
  (prepare_helper_exit, rt:6571-6588).
- Each walk reads nothing stale after the check.  From the head's disassembly:
  - native_memq: on return from `call probably_quit` (0xbbf503) it reloads the record pointer
    from the stack.  The next comparison reloads `mov (%rdi),%rcx; mov (%rcx),%r8` (0xbbf416),
    the record's interpreter and its state.  The fast path's quit-flag read uses %r8, which this
    step's mismatch loaded at 0xbbf419, with no call in between.
  - native_assq: reloads `mov (%rdi),%rax; mov (%rax),%rcx` at the check (0xbbf7e0) and again
    at the next mismatch (0xbbf769).
  - native_plist_member (in line in direct_native_plist_member): reloads `mov (%rbx),%rdi`
    (0xbb4013), and `mov (%rbx),%rdx` at each comparison (0xbb3ed1).
  - The words the walks hold (tail, tortoise, ELT) are Lisp words.  GNU's walk holds the same
    words across maybe_quit, and probably_quit runs the debugger under
    inhibit_garbage_collection (core.rs:1986-1990).
- After an error is remembered.  remember_helper_error (rt:6559-6564) jumps whenever
  prepare_nonlocal_exit returns non-null.  With no handler that returns the call's
  `escape_buffer` (rt:2881, 2892), and every production call frame's escape buffer is
  non-null: `invocation.jump_buffer()` (rt:2321, 2357), an `EscapeBuffer` (rt:2429,
  invoke_nested rt:2553).  The null ones are test frames only (rt:10906-21458, inside
  `mod tests` rt:7652-21608).  So on every production path the walk is left by longjmp at the
  check, as GNU's quit leaves it.  native_memq and native_assq cannot reach a second check or a
  later signal.  native_plist_member's pending test after the check (rt:6244-6246) can be true
  only in those test frames.  This is the base's form; the round only replaces the helper call.
  Run on the same rows (scratch/r471rev/twice.el: a debugger that re-arms the quit
  (`quit-flag` t, `internal-when-entered-debugger` -1) and then throws or signals, with
  `debug-on-error` t, on 100-element and dotted lists, native code with and without its own
  handler, for memq, member, assq and plist-member; 32 rows): GNU, the base and the head print
  the same 32 lines.  Every row shows exactly one debugger entry, and none shows a second entry
  or a wrong-type-argument from the dotted end.  The head matches under EMAXX_GC_VERIFY=1 too.

## 3. Behaviour: PASS

- e8c2d323 and f64e88c3: the record used at the check is the held one rather than ACTIVE_CALL's.
  They are the same record at every check: no walk makes a call before its check except
  native_plist_member's predicate, and every nested call restores ACTIVE_CALL
  (ActiveCallGuard; invoke_nested restores the cells; SuspendedTlsGuard after a thread switch).
  These commits could alter the quit point, a debugger entry, pending-signal handling, the
  error's data or its frames.  They alter none: the check stays at the same step, runs the same
  probably_quit, and the error goes through the same remember_helper_error.  The walks push no
  backtrace frame.
- 5b27f977: only the place where the environment's reference is made changes (slow path only).
  No state read differs, and the answer, signal, quit point and debugger entry are unchanged.
- Run: the whole guard program (60 lines plus stderr) on GNU, the base and the head is
  identical (stdout and stderr byte-equal), and the head matches under EMAXX_GC_VERIFY=1.  That
  covers the debugger that signals and the one that throws, the re-armed quit on `member` of
  100 (5 entries), the pending signal (`shown` for each walk) and the `inhibit-quit` row.
  twice.el (above) is identical on all three.

## 4. The guard: PASS

- What it checks.  The rows match the test's name and comment:
  - the debugger entered at a quit pending at the call: native code with and without its own
    handler (zz-qn, zz-qh), byte code (zz-qb), the interpreter (zz-qi);
  - debuggers that run Lisp in all three kinds, join a thread, store into the third cell, throw
    or signal;
  - quits with no debugger on 100-element lists, and `inhibit-quit`;
  - plist-member's predicate setting quit-flag at its 2nd call;
  - the delayed message's atimer.

  Note (not a failure): the re-arm condition `(> (length b) 5)` also fires for plist-member's
  6- and 8-element rows.  Those walks have one check each, so the remaining re-arms are taken
  by checks after the walk (zz-qh's second entry, zz-qi's later entries).  Those rows therefore
  also pin quit points outside the walks; they still match GNU.  The comment says the re-arm is
  for "the long walk's checks".
- Expected outputs are GNU's: the test calls `assert_same` (tests/cli_parity.rs:757), which
  runs GNU's binary and Emaxx on the same program and compares stdout, stderr and status.  No
  value is written by hand.
- Each changed walk has a row that fails without its check.  I made three binary-patched copies
  of the head (no build; scratch/r471rev/mx/mut/{memq,assq,plist}/emaxx), each with a 2-byte
  `jmp` over one walk's check: native_memq 0xbbf4a0 → 0xbbf4c5, native_assq 0xbbf7e0 →
  0xbbf809, native_plist_member 0xbb4013 → 0xbb405f.  Each prints "Quit", exits 255 and stops
  at its walk's first row (50, 51 and 52 lines against GNU's 60).  The guard fails for each.
  On position, from the code: zz-dbg-store's rows pin memq's, member's and assq's check between
  the 2nd and 3rd element ((z) / (z . 9) found).  plist-member's zz-qn dbg-store row (nil)
  fails a check moved earlier, and its dbg-ret and throw rows fail one moved past the walk.
  The pending-signal rows (`shown`) fail a check that tested quit-flag alone.
- No existing test is changed or removed: tests/cli_parity.rs is +180/-0, and the diff has one
  `+#[test]` and no `-#[test]`.  No product code path hands work to GNU.  Only the cli_parity
  harness runs GNU, as its oracle (`both`, `without_primitive_frames`).

## 5. Cost: PASS on the condition; F2 on the log's evidence

a. Callgrind (keep.py's recipe, 100,000/300,000, the minimal environment, one session, one
   valgrind at a time; scratch/r471rev/np.txt):

| Probe | GNU | Base | Head | Log (base / head) |
|---|---|---|---|---|
| native-member | 160.0 | 167.1 | 147.2 | 167.1 / 147.1 |
| native-base (loop) | 50.0 | 51.2 | 51.2 | 51.2 / 51.1 |
| native-assq (scratch) | 148.0 | 173.1 | 163.1 | 173.1 / 163.1 |
| native-plist-member (scratch) | 173.0 | 186.1 | 182.1 | 186.1 / 182.2 |
| native-assoc | | 168.2 | 168.1 | |
| native-mapcar | | 4761.4 | 4761.6 | |
| native-delq | | 176.2 | 176.1 | |

   All agree with the log within 0.1.  `member`'s excess: (147.2 - 51.2) - (160.0 - 50.0) =
   -14.0, against 5.7's bound of 3.5: within, 17.5 under it (the base +5.9).  The other native
   probes are within 0.2 of the base.  Startup, four runs each: base mean 111,580,263.3, head
   111,520,514.0 (-59,749).

b. callint by function (fn.py with timeout, 200/600, base and head in one work directory per
   PAD; scratch/r471rev/fn/):
   - PAD min: base 1,162,074.5, head 1,161,957.8 (-116.7).  native_memq -405.0.
     Rising: StandardBuckets::lookup +168.9, find_interned_in_buckets +113.5, text_key +60.1.
     Falling: memcmp -35.0, find_interned -24.0.
   - PAD 1000: base 1,162,549.9, head 1,163,843.1 (+1,293.2).  Rising: lookup +899.2,
     find_interned_in_buckets +686.0, text_key +338.9.  Falling: native_memq -405.0,
     find_interned -145.3, memcmp -78.2.
   - Base against base: PAD min -8.4, PAD 1000 -12.9.  The largest difference is the
     RandomState HashMap's insert (-3.6, -7.4).  memcmp differs by less than 0.25 in both.

   So the log's evidence is refuted in my session (F2): the head is not lower by function at
   PAD 1000, and memcmp does not move between runs of the same binary in one environment.  Its
   differences in the log are between work directories and PADs.

   The conclusion, placement, holds, by another mechanism:
   - Every riser's code is unchanged.  Normalized objdump of StandardBuckets::lookup,
     find_interned_in_buckets, text_key, DumpPrivate::marked_last, mem_find,
     conservative_values' closure and probably_quit, base against head, differs only in
     immediate rodata addresses, shifted by 0x80.
   - The risers are the misses of the symbol-name address cache AddressNames: 4096
     direct-mapped slots keyed by the text's address (src/lisp/types.rs:357-385;
     src/lisp/types/symbols.rs:34-67).  Its collisions move with rodata and stack addresses.
   - Calls of find_interned_in_buckets a unit at PAD 1000 (scratch/r471rev/m2.sh): base 10.0,
     head 12.1.  In those two directories the totals are base 1,162,542.3 and head 1,162,634.3
     (+92.0).  The head ranges from -117 to +1,293 a unit by environment alone, while the base
     stays within 8.
   - No function this round changed or put in line rises.  native_memq falls 405;
     native_maybe_quit is in line only in the three walks and the helper; probably_quit is out
     of line in both binaries with the same code.

## 6. The leftover: PASS

From my own `--dump-instr=yes` listings of one unit (scratch/r471rev/acct/{g,b,h}-member.txt):
the head is native_subr_1184 14 + native_memq 79 = 93; GNU is Fmember 22 + Fmemq 85 = 107; the
base is 14 + 99.  My grouping, instruction by instruction:

| Group | Head | GNU | Difference |
|---|---|---|---|
| entry | 14 | 22 | -8 |
| frame | 7 | 8 | -1 |
| setup | 14 | 17 | -3 |
| cells | 19 | 24 | -5 |
| steps | 8 | 8 | 0 |
| consp after each step | 8 | 6 | +2 |
| executed pads | 2 | 0 | +2 |
| quit check | 7 | 8 | -1 |
| regrow | 6 | 5 | +1 |
| exit | 8 | 9 | -1 |

The groups sum to -14, which is the measured excess (-14.0).  Each listed piece is where the log
says:

- ACTIVE_CALL's `mov %fs; test; je` (0xbb5c45-0xbb5c51), 3: the bound, inside the entry's
  credit.
- The consp form `mov; and; cmp; jne` (0xbbf3f2-0xbbf403), executed twice, against GNU's
  `lea; test; jne` (0x1ff9a9, and in the regrow block 0x1ffa4a): +2, (b) shown, under 5.9's
  "LLVM's code of GNU's form, shown" (`member`'s M5 consp form 2).
- `nopw 0x0(%rax,%rax,1)` at 0xbbf3f7, executed twice: +2.  It pads the fused `cmp; jne` to
  begin at 0xbbf400; without it the `jne` would end on that 32-byte boundary, and 0xbbf400 is
  no branch target.  It is the `-x86-branches-within-32B-boundaries` padding
  (.cargo/config.toml), "the jump-erratum padding" of 5.9.
- The regrow's `jmp` (0xbbf4e0): +1.  GNU's regrow repeats the consp test and branches into the
  body (0x1ffa4a-0x1ffa5c).  s471a's build.log carries its diff: f64e88c3 with the increment
  written as FOR_EACH_TAIL_INTERNAL's chained `(--q != 0 || (maybe_quit, 0 < --n) ||
  (regrow, false)) && tail == tortoise`, lisp.h's form.  Its native_memq keeps the `jmp`
  (0xbbf515 `jmp bbf412`).  So it is (b) shown.
- The repeated `mov %rdx,%rax` (0xbbf3bd): inside the setup's credit.  The head's setup moves
  LIST three times; GNU's makes four moves and a spill.

Positive pieces 3 + 2 + 2 + 1 + 1 = 9; credits 11 + 1 + 4 + 5 + 1 + 1 = 23; 9 - 23 = -14.  No
(a) and no unshown piece is left: the base's environment load in the check is gone in the head,
whose check starts with the quit-flag compare (0xbbf4a0) and loads `0x10(%rdi)` only on the slow
path (0xbbf4e5).  No piece is left in no class.  Nit: the log's setup itemization names the
second `mov` twice and omits the `jmp`; the count 14 and the -3 are right.

## 7. Anything else: FAIL (F1, F2)

### F1. Two new doc comments misstate the code (comment only)

- What is wrong:
  - native_maybe_quit's comment (rt:7031-7033) says "quit-flag and the pending signals read
    through that record".  The pending signals are the process-wide atomic `PENDING_SIGNALS`
    (src/lisp/primitives/atimer.rs:15, 19-21), read with no record, as GNU's `pending_signals`
    is a global.  Only quit-flag (the interpreter's call-depth gate and quit_flag cell) is read
    through the record: the head's `movzbl PENDING_SIGNALS(%rip)` at 0xbbf4b8.
  - runtime_maybe_quit's comment (rt:7052-7053) calls it "the link table's for native code,
    which holds no record".  Its one Rust caller, native_proper_list_length (rt:5903), holds a
    record and calls it as probably_quit after testing the flags through that record.
  - f64e88c3's message has the first wording too; commit messages stay as they are.
- Smallest correction: rt:7032-7033 "quit-flag read through that record's interpreter and
  pending_signals, as `delq_body''s walk reads them"; rt:7052-7053 add "and
  native_proper_list_length's probably_quit (its flags tested through its record first)".

### F2. The log's evidence that callint's +427.6 is placement does not hold

- What is wrong: log section 6 says that by function the head is lower in total at both PAD
  settings, and that libc's memcmp "moves from run to run of the same binary".  In my session:
  - the head is +1,293.2 by function at PAD 1000;
  - the base's two runs in one environment agree within 12.9 in total and within 0.25 on
    memcmp.  The log's three base memcmp figures come from different work directories and PADs.
- What does hold: the risers are unchanged code, the AddressNames cache's misses, whose count
  moves with rodata and stack addresses.  Calls of find_interned_in_buckets a unit are 10.0 on
  the base and 12.1 on the head; the head ranges from -117 to +1,293 by environment.  That is
  placement, as rounds 466 and 467 recorded, so the cost condition is met (Q5).
- Smallest correction: restate the log's callint paragraph with this mechanism and spread in
  place of "lower at both PAD settings" and "random memcmp".  Nothing in the code.

Other claims checked and supported:
- the log's figures for native-member, assq and plist-member, and its startup figure;
- "GNU and the base print the same 60 lines";
- the S-DERIVED re-read, which the disassembly shows;
- s471b's removal of the environment load (5b27f977 does the same);
- the commit messages' figures.

## Outside the round

- native_plist_member tests for a pending error after every check (rt:6244-6246).  That is six
  instructions on the fast path (0xbb4048-0xbb4059), and the test can be true only in library
  test frames with a null escape buffer.  It is the base's form, and probably part of
  `plist-member`'s +8 over GNU's.
- callint's count swings by about 1,200 a unit with the work directory alone (the head:
  1,163,843 in w-bh-1000, 1,162,634 in w-ch-1000), through the AddressNames cache, which GNU
  does not have (round 466).  callint's 50 cannot be judged from one directory.
- The implementer's three findings: assq +13.9 and plist-member +7.9 over the loop are
  consistent with my figures; the two byte-code findings were not re-tested.

## Re-check (fix pass: 9f4af93c; r471-log.md sections 4, 6 and 10)

Same rules as before: no build, test, edit or git in /home/user/emaxx-r471.

### F1: PASS (the commit's scope and the two runtime.rs comments); one guard comment raises F3

- Scope.  `git diff 5b27f977 9f4af93c`: in rt every changed line is a `///` doc line; in
  tests/cli_parity.rs the Rust outside the program's raw string is byte-identical, and the
  program equals the old one once its `;;` lines are dropped.  No code or string other than
  Lisp comments changed.
- native_maybe_quit's comment (rt:7031-7042): quit-flag through the record's interpreter,
  the pending signals from the process-wide PENDING_SIGNALS as GNU's global pending_signals,
  `delq_body` alike.  Correct (atimer.rs:15-21; head 0xbbf4b8 `movzbl PENDING_SIGNALS(%rip)`).
- runtime_maybe_quit's comment (rt:7054-7057) names its callers: the link table (rt:7082) for
  native code's own checks, and native_proper_list_length (rt:5903), which tests the flags
  through its record first.  Correct; the only other caller is a test (rt:8685).
- Guard: "neither makes maybe_quit's test of `pending_signals' (`memq''s walk in place tests
  `quit-flag' alone at its check, `assq''s before it walks)": correct (vm.rs:3060
  `steps == 2 && !quit_flag_is_nil()`; assq_in_place vm.rs:3421-3423 before the walk).  The
  debugger comment's order and kinds are correct (zz-dbg-ret native, calling zz-work-b byte
  code, calling zz-work interpreted; thread; store; throw; signal).  Nit: the third debugger
  stores `(z . 9)', not `z', into an alist's third cell (`(if (consp (car cell)) (cons 'z 9)
  'z)`).

### F3 (new, comment only): zz-dcatch's comment omits native code under its own handler

- What is wrong: the new comment says the debugger is entered at "the first quit check F's
  call reaches (the walk's, or one before it: eval_sub's in the interpreter, Bcall's for byte
  code's `plist-member')".  Native code under its own handler also reaches a check before
  `plist-member''s walk.  In the guard, zz-qh's dbg-store row returns (z 2 c 3) where zz-qn
  returns nil, and zz-qh's dbg-ret row enters twice where zz-qn enters once.  A direct test
  (scratch/r471rev/before.el; one pair, too short for the walk's check; GNU and the head
  print the same) gives:
  - `plist-member` from native code without a handler: no debugger entry, quit-flag left t;
  - the same call under a handler: one entry;
  - `assq` of one entry under a handler: no entry, quit-flag left t;
  - byte code and the interpreter: one entry for `plist-member`, as the comment says.

  Section 10 of the log repeats the omission.
- Smallest correction: add "and native code's under its own handler for `plist-member'" to the
  list (and "`z' or `(z . 9)'" for the store).

### F2: FAIL, narrowly (one sentence in each restatement)

The restatements in sections 4 and 6 match my measurements:
- PAD min -116.7 and PAD 1000 +1,293.2;
- lookup +899.2, find_interned_in_buckets +686.0, text_key +338.9, native_memq -405.0;
- the base against itself -8.4 and -12.9, memcmp within 0.25;
- find_interned_in_buckets 10.0 against 12.1 calls a unit;
- the base within 13.

The old text is marked superseded.  The exception is "by work directory alone the head ranges
from -117 to +1,293 a unit" (section 4; section 6 alike).  -117 is PAD min and +1,293 is
PAD 1000.  By work directory alone, at PAD 1000, the head is +1,293.2 (w-bh-1000) and +92.0
(w-cb-1000 against w-ch-1000).  Smallest correction: "by environment (work directory and PAD)
from -117 to +1,293; at PAD 1000 by work directory alone from +92 to +1,293".

Correction to my own 5b, which the restatement copied:
- "differs only in immediate rodata addresses, shifted by 0x80" is imprecise.  The normalized
  objdumps differ only in immediate addresses: rodata constants and jump tables -0x80, one
  function address +0x100 (find_interned_in_buckets), data addresses -0x100 (probably_quit,
  mem_find).  The instructions are otherwise identical, so the conclusion stands.
- "the base stays within 8" should read 13 (1,162,537.7 to 1,162,550.6 at PAD 1000).

## Re-check 2 (830d2234; r471-log.md sections 4, 6 and 11)

- F3: PASS.  830d2234 touches only tests/cli_parity.rs.  Outside the program's raw string the
  Rust is byte-identical, and the program equals 9f4af93c's once its `;;` lines are dropped;
  every changed line is a `;;` comment.  The zz-dcatch comment now names the check native code's
  `plist-member` reaches under its own handler, as before.el and the guard's zz-qh rows show
  (GNU = head).  The store comment says `z' (in an alist `(z . 9)'), which matches
  `(if (consp (car cell)) (cons 'z 9) 'z)`.
- F2: PASS.  Section 4 (around lines 203-206) and section 6 (lines 387-390) both read:
  - by environment (work directory and PAD), -117 to +1,293;
  - at PAD 1000 by work directory alone, +92 to +1,293;
  - the base within 13.

  These are my figures.  The immediates are stated as "rodata constants and jump tables,
  function and data addresses", as my re-check corrected them.  Section 11 summarizes the
  re-check correctly.

No new finding.
