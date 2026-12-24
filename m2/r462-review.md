# Review of round 462: D4 stage S12, `symbol-name', `symbol-plist' and `keywordp' as word entries

Under review: b9271248..ca7e18e5 on wip/r462 (6b88150e the guard, ca7e18e5 the stage).
`rt' = src/lisp/native_comp/runtime.rs at ca7e18e5.  GNU = /home/user/emacs (636f166c).
Binaries: base bin/b462 (63f44e98's code); head bin/h462.  The clean build bin/c462
(RELBUILD-DONE) is byte-identical to h462 (`cmp` of the two `emaxx`, md5
92532b0f...; their images differ in 358 bytes), so h462 is ca7e18e5's code.
Scratch: /home/user/emaxx-work/scratch/r462rev/ (run1.sh runs a program as Corpus::run
does: a fresh HOME and cwd, LC_ALL=C, stdin null; GNU under `ulimit -v 3000000' and
`timeout 60', emaxx under `timeout 120').  No cargo was run; the worktree was only read.

Verdicts: Q1 PASS, Q2 PASS, Q3 PASS, Q4 FAIL (F2, minor), Q5 PASS, Q6 FAIL (F1),
Q7 PASS, Q8 FAIL (F3).

## 1. Scope: PASS

- No static, OnceLock, thread-local, cache, table or type is added: the `+' lines of
  both commits contain none (`static|OnceLock|thread_local|LazyLock|struct|enum|type|
  HashMap|Cell<' match only Lisp text in the guard).  New functions: rt:3611
  `native_bare_symbol', rt:3632 `invoke_unary_subr', rt:3661 `keywordp_of_another_word'
  (out-of-line, as GNU's `.cold' parts), strings.rs:132
  `string_already_mutably_borrowed' (see F2), strings.rs:271 and string_data.rs:829
  `first_byte', types.rs:2707 `Value::string_ref'.  `direct_native_keywordp''s tag split
  is Fkeywordp's own first test, not a new dispatch.
- Generator: two lines in `indexed_native_target' (tools/generate_native_subrs.rs
  497-498), which lies inside the span anti_cheat.rs:967-976 scans
  (`fn direct_native_target' at 411 to `fn read_min_arg_constants' at 554).
- Tables reproduce.  I compiled the committed generator (`rustc --edition 2024 -O',
  1.100.0; scratch gen/) and ran it as CI does (frozen-run.yml:148-151) on
  /home/user/emacs/src and src/emacs under ulimit and timeout 60, then rustfmt:
  `cmp' with the committed Linux table: identical.  `--reemit' of the committed Darwin
  table: identical; `--reemit' of b9271248's Darwin table by the new generator: the
  committed new Darwin table.  The base generator reproduces b9271248's Linux table.
  Diffs against b9271248: two lines each (Linux 20661/20665, `call_fixed_subr(1313|1314,
  ENTRY_..., [arg_0])' to `direct_native_symbol_name|plist(1313|1314, arg_0)'; Darwin
  20471/20475 with 1302/1303); `c"' lines 1,455 in both.  Indices checked against
  SUBR_DEFINITIONS (`c"symbol-name"' follows `c"bare-symbol"', 1312).
- abi.rs counts: `call_fixed_subr(' 1,289 (Linux) and 1,279 (Darwin) by grep, 1,291 and
  1,281 at the base; MANY 53 both; the anti-cheat inventory gains exactly the two.

## 2. The entries against GNU: PASS

GNU: data.c:810-816 Fsymbol_plist (CHECK_SYMBOL, u.s.plist), 818-830 Fsymbol_name
(CHECK_SYMBOL, SYMBOL_NAME), 380-391 Fkeywordp (SYMBOLP && SREF (SYMBOL_NAME, 0) == ':'
&& SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P); lisp.h:395 BARE_SYMBOL_P (the tag), 1114-1118
SYMBOLP, 379/1210 CHECK_SYMBOL, 1149-1166 XBARE_SYMBOL/XSYMBOL, 1698-1701 SREF,
2368-2371 SYMBOL_NAME, 2384-2388 SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P.

| word | symbol-name / symbol-plist (rt:3588, 3599) | keywordp (rt:3647) | GNU | base |
|---|---|---|---|---|
| bare symbol | its cell's `lisp_name' / `plist' | `is_keyword' | same | same (the body read the same cell: symbol_cells.rs:219-221) |
| nil, t | lispsym cells 0/48: "nil"/"t", their plists | names "nil"/"t": nil | same | same |
| unbound (96) | excluded (rt:3616), the subr's body: wrong-type-argument | cell 2, name nil (alloc/symbols.rs:1143, 1163; only nil and t are named, types/symbols.rs:1399-1403): `string_ref' None, nil | name "unbound": a name / nil | same as head |
| positioned, flag nil | the body: wrong-type-argument symbolp of the word | `keywordp_of_another_word' (the base's code): nil | same | same |
| positioned, flag t | the body: the sym's name/plist | the sym's `is_keyword' | same | same |
| non-symbol | wrong-type-argument symbolp | nil | same | same |

The unbound marker's symbol-name/plist answer is the base's, not GNU's (GNU's SYMBOLP
admits Qunbound); the plan (S12 traps) asks for that exclusion, and no Lisp in either
program yields Qunbound.  `SymbolName::of_word' (types.rs:216; contract "a symbol, nil, t
or the unbound marker") is given only symbol-tagged live words: the name/plist entries
exclude 96, keywordp passes it, which the contract allows.

Signals: the subr's own path is `invoke_unary_subr' -> `invoke_subr' ->
`invoke_other_subr' -> the same body (`direct_admitting' returns `self.entry', abi.rs:234-
266, the value ENTRY_N names) -> `remember_active_helper_error' -> `remember_helper_error'
(rt:6229): `signal_or_quit' (handlers, handler-bind, debugger) then `jump_nonlocal'
(rt:6218), a longjmp.  A signal leaves the `extern "C"' function by that jump, not by
unwinding; the base's general entry (`call_fixed_subr' -> `invoke_direct_subr') made the
same call of `remember_active_helper_error', and `bare-symbol''s entry already used
`invoke_subr'.  The frames the jump passes hold nothing (a one-word array), as
jump_nonlocal's rule (rt:6196-6217) requires.  Evidence: the guard program (285 rows of
answers plus 4 debugger rows with the frames outside the debugger) gives the same 304
lines on GNU, the base and the head, and on the head under EMAXX_GC_VERIFY=1 (scratch
g-gnu.out, g-base.out, g-head.out, g-headv.out; e.g. line 302 `(debugger symbol-name
(outer (wrong-type-argument symbolp #<symbol zz-sym at 3>)) (((error ...)) (zz-nn-symbol-name
funcall condition-case let))))').

## 3. The first byte with no length test: PASS

What `first_byte' needs is that an empty header's data points at a readable 0 (a
nonempty one's first byte is inside `bytes()').  Every writer of `data':
- a new header: `allocate_string' writes `SharedStringState::empty' (strings.rs:699;
  string_data.rs:503-510, EMPTY_DATA, a static 0 at :43); `from_data' installs a
  PendingStringData only for nbytes > 0 (string_data.rs:157-173); the empty singletons
  are made from `empty' (strings.rs:566);
- PendingStringData::new writes the NUL after the bytes (alloc/strings/data.rs:218);
- compaction copies whole entries, `string_data_size' = PREFIX + bytes + 1 rounded
  (data.rs:31, 372-374); pinned blocks are not moved;
- `replace_storage' (string_data.rs:775-806): empty -> EMPTY_DATA, slop reuse writes the
  NUL (785), else a new entry (it has no caller at ca7e18e5);
- `store_character' (1189-1258): slop reuse moves the tail with its NUL (`tail + 1',
  1230), else a new entry; it never empties a string; in-place unibyte->multibyte
  (1208) and `set_unibyte' (1319-1323) change no data; `clear' zeroes the bytes and keeps
  the size (1303-1313); `fill' keeps the size (1276-1300);
- image strings: the dumper writes the bytes and a 0 (pdumper/context.rs:2698-2699);
  load.rs:1542 passes a dangling pointer for an empty one and `from_image' replaces it
  with EMPTY_DATA (string_data.rs:536-538); empty singletons are loaded as singletons;
- the only raw use of `data()' outside these (search.rs:214) reads.
Text properties live in `props' and never touch data.  No first byte is cached: each read
is of the current data, so a name changed after `intern'/`make-symbol' is read as it is.

Lisp run (scratch names.el, 37 rows, natively compiled, native `funcall', byte code,
interpreted, positioned with each flag): a name `aset' to `:', to a raw byte, to a
2-byte and a 3-byte character (byte size 5 -> 7 -> 8), shrunk back (8 -> 7 -> 5),
`clear-string', `fillarray', a 1,501-byte (large block) name grown and shrunk, each
followed by 20,000 dead strings and `garbage-collect' (compaction), plus `(intern "")',
`(make-symbol "")', `(intern (make-string 0 ?a))', a unibyte `:\377zz', `:', nil, t.
GNU, the base and the head print the same 37 lines (head also under EMAXX_GC_VERIFY=1),
e.g. `(mb-shrink-second 5 t (t t t t t nil))', `(clear 7 nil (nil nil nil nil nil nil))'.

The debug assertion (string_data.rs:832-836) runs on every read in the gate profile
(debug-assertions on; cli_parity uses that build).  That is enough: GNU's SREF has no
check, and the invariant is established by every writer above.  One note: it is stronger
than what `bytes()' needs (any non-null pointer for an empty slice), so the one dangling
pointer (load.rs:1542) depends on `from_image''s replacement.

## 4. The abort: FAIL (F2, minor)

Callers: `string_already_mutably_borrowed' (strings.rs:126-134) <- only
`StringObjectRef::first_byte' (strings.rs:270-277) <- only `SymbolName::is_keyword'
(types.rs:513-520) <- rt:3651 `direct_native_keywordp'; predicates.rs:696 and 700
`predicates::keywordp' <- predicates.rs:113 (the `keywordp' arm: interpreter, byte code,
funcall) and rt:3664 (positioned symbols from native code); intervals.rs:1509 <- 1545
`add_properties' (APPEND/PREPEND, i.e. `add-face-text-property') <- textprop.rs:1100-1109
for a string, under `state.borrow_mut()', and buffer.rs:3063/3076 for a buffer;
variables.rs:2167 `check_constant_assignment_given'; tests types.rs:4696, 4806-4820.

A mutable guard can be alive: textprop.rs:1100 holds `borrow_mut' on the string while
`add_properties' calls `is_keyword' on the car of the old face, which can be a symbol
named by that same string.  scratch abort.el:
`(let* ((s (copy-sequence "abc")) (sym (make-symbol s))) (put-text-property 0 3 'face
(list sym) s) (add-face-text-property 0 3 'bold nil s) ...)' -- GNU: `(after (bold abc))',
status 0.  Base: "panicked at src/lisp/alloc/strings.rs:219:9: string already mutably
borrowed", then "panic in a function that cannot unwind", status 134, stdout lost (the
first two printed lines are missing).  Head: the same at strings.rs:133:5, status 134.
The base aborts too because the evaluation runs under a native subr entry (backtrace:
native_subr_0963 under mule.eln's load-with-code-conversion); in kill-emacs-hook (abort2.el)
likewise (native_subr_0653 under command-line).  So in batch nothing observable changes.

No code or test catches this panic to behave differently: no `should_panic' anywhere;
catch_unwind sites either re-raise (suspension.rs, continuations.rs, loader.rs), abort
(modules/mod.rs:521-528), or are the top level (batch.rs:132 -> "batch runtime
panicked"; linux_startup.rs:53 -> exit 101 after `process::exit''s flush).  Only a caller
with no native frame above it (a hook or filter the Rust command loop runs from byte
code, a library test) reached those top-level catches in the base; the head aborts there.

Under the owner's rule: GNU has no such check (SREF reads), the check is the codebase's
and stays; the round adds a non-unwinding failure mechanism for it, and for every caller,
whose only gain is cost (keywordp's entry needs no frame: 14 instructions, `cmpq
$0,0x1c(name); js' in line).  It is cheaper, not strictly superior.

## 5. Behaviour: PASS

- name/plist entries, bare symbol: no ACTIVE_CALL read (the base aborted on a null one;
  native code runs only under an active call), no body call; same answer; no signal,
  frame, quit point, debugger entry, allocation or thread switch, before or after.
- their other words: the same body through `invoke_subr'; same signals, handlers,
  debugger (signal_or_quit), no frame (none before), no quit point (the bodies have none).
- keywordp entry: same answers (table above); no signal; with a mutable guard it aborted
  before too (the entry is `extern "C"').
- `is_keyword' for its other callers: `string_ref' is `kind''s string arm (types.rs:1982-
  1987 against 2707-2714); a nonempty name's first data byte is `bytes()[0]', an empty
  one's 0 against None, neither ':'; the interned test unchanged.  Answers unchanged for
  the reader, printer and evaluator (none of them calls it: the callers are those of Q4),
  `add_properties' and `set''s constant check.  Its failure mode is F2.
- cost of the slow path: F3.

## 6. The guards: FAIL (F1)

- The cli_parity test checks what its name says, against GNU at run time; I ran its
  program: GNU = base = head, 304 lines (and head under EMAXX_GC_VERIFY=1).
  `symbol_name_and_symbol_plist_entries_agree_over_the_samples' calls the generated entry
  by address (`assert_entry_agrees', rt:8602-8645) against the primitive, both flags, before
  and after `put' and `setplist'.  is_keyword's new rows (types.rs:4803, 4818-4821) are
  GNU's answers (guard rows 0, 1, 6, 7: nil).
- Regressions: a positioned symbol answered with the flag nil fails both tests (guard rows
  13-25 flag nil signal on GNU; positioned samples); an empty name read wrongly fails the
  debug assertion in the gate build on rows 6 and 7; a plist not seen after `put' fails
  phase-1 rows (e.g. `(1 symbol-plist 2 nil ((zz-a 1) ...))').  The unbound marker
  answered as a symbol fails nothing: see F1.
- No test or runtime path hands work to GNU's binary; cli_parity runs GNU as the oracle
  only.  (Emaxx loads GNU-compiled preloaded .eln files, the existing design.)
- abi.rs:930-932 stays exact (1,289/53, 1,279/53, matching the tables by grep), so any
  entry added to or taken from the general shape in either table fails it; OWN_PATHS
  (abi.rs:797-846) now fails if either subr goes back to a general entry.

## 7. Cost claims: PASS

myunit.py (unit.py's measure, each valgrind under `timeout 120', one at a time; work
directories u-b462/u-h462 of one length; scratch units1.txt):

| probe | base | head | GNU | log (base, head) |
|---|---|---|---|---|
| native-symbol-name | 86.1 | 60.2 | 58.0 | 86.2, 60.2 |
| native-plist | 84.1 | 60.1 | - | 84.2, 60.1 |
| native-keywordp | 93.1 | 67.1 (c462 67.1) | 64.0 | 93.1, 67.2 |
| native-funcall-subr | 240.1 | 216.1 | - | 240.1, 216.1 |

The release entries match the log (objdump of c462: native_subr_1313 7 instructions on the
bare path, `direct_native_keywordp' 14 for `foo').

lex-rec +3.5: fn.py's evidence (scratch/r462/fn-lex-rec-*.txt) has
`live_small_vector_holding' +3.9 (min) and +3.3 (1000) with identical code in both binaries
(lsv-*.txt equal but addresses) entered 0.19 a unit: not layout in the strict sense (a
function rises), but the same conservative-scan case the landing side accepted for round
461's lex-rec +3.5 (HANDOVER.md 27151-27158: "the layout of the stack's words, accepted as
such").  replace-match +3.8: `add_properties' +4.0 in both pads; my diff of ap-b462.txt and
ap-h462.txt by executed instruction gives 379.04 against 383.04, the difference exactly two
alignment no-ops (`data16 cs nopw', `xchg %ax,%ax') executed twice a unit where the base
padded with prefixes on `xor' (`cs cs cs cs xor'), all else the same counts with other
stack slots and addresses.  The cause is this round's code: `is_keyword' (0x67 bytes out of
line in b462) is now inlined, and `add_properties' grew from 0x93a to 0x97a bytes (nm).
Executed alignment no-ops have been accepted as layout before (HANDOVER.md 22816, 22897).

## 8. Anything else: FAIL (F3)

- F3 below (a path made dearer, and a comment that misstates GNU's `.cold' part).
- Log only: section 2 says "types.rs `is_keyword' (#[inline])"; the committed code has no
  attribute (section 4 says it was removed).

## Findings

**F1 (Q6, guard gap).**  No test gives the unbound marker (word 96) to the new entries or
to `is_keyword'.  `sample_objects' leaves it out by design (rt:8694-8696), the cli_parity
program cannot make it, and types.rs's test has nil and t only.  So the plausible
regression the plan names as S12's first trap, `native_bare_symbol' reduced to the tag test
(GNU's BARE_SYMBOL_P, and 1 of the 3 instructions `funcall-subr' is still over 5.7's bound,
log section 3), would make `symbol-name' and `symbol-plist' answer nil (lispsym cell 2's
name and plist) where the base and the primitive signal, and no test would fail; likewise a
`is_keyword' that took every symbol name to be a string.  Smallest correction: in
`symbol_name_and_symbol_plist_entries_agree_over_the_samples' add
`assert_entry_agrees(..., subr, &[Value::Unbound])' for both subrs and both flags (both
sides signal), and in `is_keyword_reads_the_name_and_the_interned_field' assert that
`SymbolName::of_word(Value::Unbound.word())' is no keyword (or call keywordp's entry with 96
and expect nil).

**F2 (Q4, minor).**  `string_already_mutably_borrowed' turns with_state's mutable-guard panic
into an abort for every caller of `is_keyword', not only for keywordp's native entry, where
the base's `extern "C"' frame already aborted.  The only callers whose outcome changes
are those with no native frame above them (hooks or filters the Rust command loop runs from
byte code, library tests): an unwinding panic that reached batch.rs:132 or
linux_startup.rs:53 (exit 101, output flushed) becomes SIGABRT.  The panic is reachable
(abort.el, Q4), but in batch the base already aborts (shown).  Cheaper only, not strictly
superior.  Smallest correction: confine the non-unwinding failure to
`direct_native_keywordp' (test the guard there, call the cold function, then read the byte
unchecked) and leave `is_keyword''s other callers on `with_state''s unwinding assert; or
have the landing side record it as a deviation by name.

**F3 (Q8, cost of the slow path).**  A symbol with position while
`symbols-with-pos-enabled' is t (the byte compiler's state; e.g. cconv.el:655's
`(symbol-name var)', run as GNU's native cconv) now takes `invoke_unary_subr' ->
`invoke_subr' -> `invoke_other_subr' -> an indirect call of the body, where the base's
general entry called the constant ENTRY_N, inlined by LTO.  Measured (scratch
native-symbol-name-pos.el, native-plist-pos.el; myunit 100,000/300,000): `symbol-name'
123.2 -> 156.1 (+32.9 a call; GNU 71.0), `symbol-plist' 130.1 -> 177.2 (+47.1; GNU 71.0);
by function (myfn.py, PAD min, fn-plist-pos.txt): `invoke_other_subr' +26.0, the body's
`lifted' +14.0, `invoke_unary_subr' +9.0, `invoke_subr' +5.0, the entry -7.0.  No probe
covers this path and the log does not mention it.  (keywordp of a positioned symbol is
lower, 124.2 -> 113.1; keywordp of a fixnum 62.1 -> 64.2, GNU 63.0.)  The comment at
rt:3625-3628 calls this path GNU's `.cold' part, but GNU's Fsymbol_name answers a symbol
with position in its hot part (objdump 0x1ded1a-0x1ded69: the flag, the PVEC test, ->sym,
the name); only wrong_type_argument is in Fsymbol_name.cold.  The plan's S12 text prescribes
the subr's own call for these words, so the choice is partly the plan's.  Smallest
correction: answer a symbol with position before the out-of-line call as SYMBOLP/XSYMBOL do
(the flag through the active call, as `direct_native_symbolp' reads it, plan 2.5), leaving
only the signal to the subr's own call, and fix the comment; or have the landing side accept
the cost of that path by name.

## Outside the round

- `add-face-text-property' on a string whose face list's car is a symbol named by that string
  aborts the base and the head (status 134, buffered stdout lost) where GNU answers `(bold abc)'
  (textprop.rs:1100 holds `borrow_mut' across intervals.rs:1545).
- Any Rust panic under a native subr entry aborts and loses buffered stdout (base and head).
- nil's plist is empty at startup where GNU's holds keyboard.c's modifier cache (confirmed:
  scratch nilplist.el).
- `sample_objects' has no unbound marker, so round 457's `bare-symbol' entry exclusion has no
  row either.

## Re-check of the fix (24 December 2026)

Commits on ca7e18e5: c8e77f3f (test), 7106faa8 (probes), 37fa260e (code).  Binaries:
bin/b462c (`cmp`-identical to b462) and bin/h462f (37fa260e, dirty 0).  The worktree was
only read; no cargo was run.  Scratch: units2.txt, fn-callint-pp.txt, g-fix*, nm-fix*,
ab-fix*, lsv-*.s under scratch/r462rev/.

1. **F1: PASS.**  rt:9575-9603 (at 37fa260e) give `Value::Unbound` to the `symbol-name` and `symbol-plist`
   entries (each must signal, as its primitive does) and to keywordp's entry (must answer nil),
   once with `symbols-with-pos-enabled` nil and once with t.  types.rs:4822-4826 assert that
   lispsym's third cell is no keyword.  I did not rebuild (no cargo).  Reading the test: with
   the unbound test removed, the entry answers `Ok(nil)` (cell 2's name and plist are nil)
   while the primitive signals, so `assert_entry_agrees`'s mismatch arm panics (rt:8718 at 37fa260e, 8637 when the implementer ran it).  The
   implementer's runs show exactly that: scratch/r462/exp-unbound.txt (symbol-name) and
   exp-unbound-plist.txt (symbol-plist) both fail there, and in exp-iskw-*.txt both tests die
   of SIGSEGV when the name is taken to be a string unchecked.  The marker's path never reads
   the flag, so the t row fails the same way.
2. **F2: PASS.**  `is_keyword` (types.rs:513-520) reads `first_byte` (strings.rs:267-269),
   which is now `with_state` (its `assert!`, strings.rs:226-230) again.  That is the base's
   assert, reached at the base through `with_bytes`.  So every other caller (predicates.rs
   696/700, intervals.rs 1509, variables.rs 2167, the tests) unwinds as at the base.
   `string_already_mutably_borrowed` (strings.rs:132) is called only by
   `first_byte_in_c_function` (278-284).  That is called only by `native_keywordp_of_cell`
   (rt:3699), which `direct_native_keywordp` (rt:3686) and `keywordp_of_vectorlike` (rt:3742)
   call, and the latter is reached only through `keywordp_of_another_word` (rt:3718) <- the
   entry.  Every function on that path is `extern "C"`.  abort.el on h462f: status 134, the
   panic now at strings.rs:228 (`with_state`), as the base's was at strings.rs:219.
3. **F3 and costs: PASS.**  myunit, b462c against h462f, work directories of one length:

   | probe | base | head |
   |---|---|---|
   | symbol-name-pos | 123.2 | 84.1 |
   | plist-pos | 130.2 | 84.2 |
   | symbol-name | 86.2 | 60.1 |
   | plist | 84.1 | 60.1 |
   | keywordp | 93.2 | 67.1 |
   | keywordp of a fixnum | 62.1 | 61.1 |
   | keywordp of a positioned symbol | 124.1 | 99.1 |
   | funcall-subr | 240.1 | 216.1 |

   The bare path of native_subr_1313 is still 7 instructions with no frame (objdump).  The
   positioned path is in line: 26 instructions, then a jump to the signal.  Answers are
   unchanged:
   - the guard program gives the same 304 lines as GNU, plain and under EMAXX_GC_VERIFY=1;
   - names.el gives the same 37 lines as GNU.
4. **The owner's rule: PASS on both questions, with R1.**
   - Type before flag.  SYMBOLP (lisp.h:1114-1118) is a conjunction with no side effects in
     GNU, and so is the head's (the active call is only read).  So every answer and signal is
     the same in either order.  On the path that answers, both tests run whichever comes
     first.  The order only changes which error path pays about 4 instructions before its
     signal.  It follows `direct_native_symbolp`'s precedent (rt:3332-3336, plan 2.5).  It is
     not an invention: no state, no mechanism.
   - The non-vectorlike nil is exactly what Fkeywordp answers.  A word reaching
     `keywordp_of_another_word` does not have the symbol tag, so BARE_SYMBOL_P is false.
     SYMBOL_WITH_POS_P is PSEUDOVECTORP (lisp.h:394), which is false for any word that is not
     vectorlike (fixnum, cons, string, float), whatever the flag.  So SYMBOLP is false and
     the answer is Qnil.  Bignums and other vectorlikes go on to `keywordp_of_vectorlike`,
     which answers nil for them.
   - **R1 (minor; for the landing side).**  On the positioned path, 10 of the 13 instructions
     over GNU are tests of states that no constructor makes:
     - the position a fixnum (`mov; and $3; nop; cmp $2; jne`), which every constructor gives:
       lists.rs:858-869, reader.rs:2609, eval.rs:4927;
     - the sym's tag and unbound tests (`cmp $0x60; je; mov; and $7; jne`), where GNU has
       `eassume (BARE_SYMBOL_P (sym))` (lisp.h:1131).

     They copy the base body's own checks (`symbol_with_pos_words`, interactive.rs:976-982),
     so the answers agree for every possible object.  But they are not GNU's form, and 5.7
     now counts the two new probes (excess 12.0 against a bound of 3).  Correction: drop them
     here, in `keywordp_of_vectorlike`, and in the body's checks together; or record them by
     name.
5. **Regressions from the fix: PASS.**
   - The positioned answers equal the body's for nil, t and other syms, and for both flags
     (guard rows 13-25).
   - The flag is read through the active call; a null one calls `std::process::abort`
     (cfbea0, which does not unwind), so the entry needs no landing pad.
   - `keywordp_of_vectorlike` applies `predicates::keywordp`'s positioned conditions in
     the same type-first order.
   - lex-rec +9.5 in probes.sh is all in `live_small_vector_holding` (implementer's fn
     +9.7/+6.5).  Its code is identical in b462c and h462f (lsv-*.s), and the base's own copy
     moved lex-rec 86 (44,467.3 to 44,553.6) by its directory alone.  This is the accepted
     stack-scan case.
   - replace-match +4.0: `add_properties`'s alignment no-ops, as before.
6. **callint: PASS, it is placement.**  The base is stable (1,164,044.2 and 1,164,040.4 in two
   sessions).  The head moved by about 770 between ca7e18e5 (-402.9) and 37fa260e (+367.1).
   By function the total depends on the directory:
   - implementer's directory, PAD min: +5.1;
   - implementer's directory, PAD 1000: -64.1;
   - a work directory as long as probes.sh's (51 characters), PAD min: -161.1
     (fn-callint-pp.txt).

   glibc's memcmp swings from +109.9 to -44.2 across those three, and the stack scan by
   -39 to -53.  The only stable changes are `check_constant_assignment_given` -96.0 and
   `add_properties` +10.0 (alignment no-ops).  Net, the code is about 86 cheaper; the
   probes.sh figure is data placement, as rounds 447 and 452 recorded.

Still open from the first review: nothing of F1 to F3.  R1 is new and minor.
