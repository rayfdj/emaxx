# Round 451 review: R17a5, forwards as relocated words; no C variable made in image mode

Reviewed: ceea460d..cfb98250 on wip/r451 (f8ad5733, 8e73e2b8, d2bf24e6,
501a9b8c, cfb98250), worktree /home/user/emaxx-r451 left untouched (no edit,
commit or checkout; `git status` clean at cfb98250 after the runs).
Binaries: GNU /home/user/emacs/src/emacs, base bin/r450b/emaxx, head
bin/r451/emaxx.  Programs and outputs: /home/user/emaxx-work/scratch/r451rev/
(programs at the top, outputs under out/{gnu,base,head}/).  LANG=C LC_ALL=C,
`--batch -Q`, user dumps with `dump-emacs-portable' loaded with `--dump-file'.

## Verdicts

| # | question | verdict |
|---|---|---|
| 1 | nothing lost at the load | PASS |
| 2 | forwards resolve to the loading process's fields | PASS |
| 3 | retired and kept root slots | PASS (criterion caveat, §2.1) |
| 4 | the criterion's figures | PASS (evidence limit: census not rebuilt) |
| 5 | tests, conversions, forbidden constructs, audit | PASS (one minor weakening, one process slip) |

## 1. Nothing lost at the load

Programs: table.el (for each of the 750 GNU-forwarded C variables of the
generated list plus round 450's 19 Lisp variables: boundp, default-boundp,
special-variable-p, local-variable-if-set-p, local-variable-p, watchers,
value, default, plist), creads.el (C's reads, then setq after the load and
C's read), session.el (the user's session: Obj/Int/Bool of the editor,
counters, the static bool, KBOARD, per-buffer defaults and a buffer's
values, C_SLOT keys and non-keys, the 19, watchers on a key, a non-key, a
forwarded int and a per-buffer one, plists, three detached by makunbound),
run.sh (-Q, dump, load, dump of the loaded session, load).

- -Q image, 769 rows: head = base except volatile rows (times, paths,
  addresses, fingerprint, string-chars-consed); every GNU difference (36)
  is the base's too (no new one, none fixed).
- After the user's dump (d1) and after a second dump of the loaded session
  (d2): head = base except volatile rows; GNU differences 52 = base's 52,
  none new.  Rows checked by hand equal to GNU: print-circle and
  scroll-conservatively void, print-escape-control-characters zz-plain,
  history-delete-duplicates t with (zz-watch), print-length 7, watchers
  and plists (zz-p) on max-lisp-eval-depth, last-command,
  cons-cells-consed, word-wrap; max-lisp-eval-depth 1234; fill-column 33;
  last-command nil (init_kboard's); the 19's values.
- creads.el: -Q, d1, d2: head = base = GNU except one line which is the
  base's too (outside the round, below).  GNU d1:
  `(loaded nil nil zz-throw 1234 t nil nil nil nil ... ((zz-k zz-p 9)) nil)`,
  `(depth 300 excessive-lisp-nesting)`, `(quit held quit)`, `(plist-env 9)`,
  `(print "\"a\\nb\"" "(1 2 3 4 5 6 7 ...)" "1.500" "3fffffffffffffff")`
  (print-escape-newlines, print-length, float-output-format keys;
  binary-as-unsigned a mapped non-key read by format), `(case nil (t 0))`,
  `(column 4 3)` (tab-width default and zz-b's), `(counter t t t t)`,
  `(kboard nil nil nil t t t)`, `(const setting-constant x3)`; after setq:
  `(set-depth excessive-lisp-nesting)`, `(set-print "\"a⏎b\"" ... "1.5" "-1")`,
  `(set-case 0)`, `(set-quit held)`, `(set-column 8)`, watchers fired
  `((max-lisp-eval-depth 100 set nil) (max-lisp-eval-depth 1600 set nil)
  (print-length nil set nil))`.
- probe3.el (img1, img2): watchers of mapped non-keys fire after the load
  (history-delete-duplicates, fill-column default and zz-b's), zz-b's
  per-buffer values: GNU = base = head.
- session2/probe2 (forwarded int, C_SLOT key and DEFVAR_LISP made local in
  zz-b; detached throw-on-input, overriding-plist-environment, last-command;
  symbols-with-pos-enabled t; an alias of max-lisp-eval-depth), e1 and a
  second dump e2: `(local 1600 500 t excessive-lisp-nesting 300 ... zz-iq
  nil held 44 nil t t 1600 1700) (detached nil nil t zz-after 9) (kboard nil
  zz-lc t) (swp t t)`: GNU = base = head, e1 = e2.
- session4/probe4 (a counter made local, aliases of a counter and an int, a
  non-key C variable uninterned and held, last-command let-bound at the
  dump), x1 and x2: GNU = base = head, x1 = x2.
- Store coercion of mapped variables after the load (bool, int, counter,
  per-buffer): GNU = base = head.
- The cli_parity guard's session and probe run by hand: GNU = base = head;
  head under EMAXX_GC_VERIFY=1: the same.

## 2. Forwards

- Code: the dumper names a place by `emacs_word_of` (c_variables.rs:333):
  a counter or the fault handler's bool by its offset from LISPSYM (a true
  static, symbols.rs:1256), an editor field by its offset in the dumping
  editor's `CVariableCells`, symbols_with_pos_enabled as offset 0 of the
  Symbols basis.  The loader resolves by `c_place_at` (358) against
  `self.interp` only, by exact `offset_of!` match per field (place_at,
  127); records in Phase 5 (`forward_at`, load.rs:1326, requires the
  EMACS_PTR_RAW relocation), mapped cells in relocate_symbols
  (`mapped_forward`, 2221, checks the header's kind, kboard against
  CurrentKboard); install_symbol forwards to the resolved place
  (image_install.rs:367); KBOARD forwards name the loading editor's
  current_kboard cell, offset from the header bits.
- Two editors in one process (library tests: a `new` source and a
  `for_image` target per test): `a_loaded_process_s_c_variables_are_the_
  image_s_symbols_and_forwards` asserts throw-on-input forwards into the
  target's block (`target.c_variables.holds`) and cons-cells-consed to
  alloc.c's static: passes (and under EMAXX_GC_VERIFY=1).
- Second dumps (d2, e2, x2 above): the same values and forwards as the
  first on head, as on GNU (only counters and times move).

## 3. Root slots

- RootSlot codes 2-6, 24, 65, 66 are gone from the enum and `from_u32`
  (image.rs); grep of src, tests, tools: no use of the names or the
  values they carried (only the plan's history mentions them).  The seven
  DEFVAR_LISP values go by `dump_lisp_variables` (context.rs:954) and are
  stored in install_image (image_install.rs:146).  session5: the values
  only those slots carried, with the symbols detached (case-fold-search
  default nil then makunbound, inhibit-quit 'x then makunbound): GNU
  `(t nil nil nil nil held)`, base and head `(t nil nil nil t held)` (the
  one difference is the base's, outside the round).
- DetachedForwardedVariables (21) kept: after the load the detached
  symbols' values equal GNU's (print-circle, scroll-conservatively void,
  print-escape-control-characters zz-plain; throw-on-input void,
  overriding-plist-environment void while `get' still reads its C value
  9).  Keeping it matches §2.1 ("needed only for the DEFVARs that still
  have no field of their own"); the evaluator's fields keep only a marker.
  Caveat: R17a5's criterion "the root slot list holds no C variable's
  value" therefore holds only with §2.1's exception, as the log says.

## 4. Criterion

- census-image.log / census-load.txt (scratch/r451, the implementer's
  scratch build of a Part C copy at 16:09, before the 16:27 commit; not
  rebuilt here): 1,132 records, no duplicate name: 1,130 = the KEY_NAMES
  list exactly (my split of "Automatic GC" aside), plus us-ascii and
  main-thread; the load's lookups: 1,132 existing=true, none made.
  Records with FORWARD 12, KBOARD_FORWARD 14.
- Mapped with C state: 322 = 303 GNU-forwarded non-keys (all 304 but
  main-thread) + the 19; states C_SLOT 287 (268 + 19), NATIVE_BUFFER_SLOT
  20, C_SLOT|FORWARD 7 (the seven counters), TRAPPED_WRITE 5, CONSTANT 3.
- Corroboration on the release head: -Q mapatoms set equals the base's
  (17,833 names, no duplicates); every C variable's Lisp state equals the
  base's; the library test shows for_image makes none of three non-keys.

## 5. Tests and the rest

- Guard f8ad5733 (cli_parity:18266): GNU's answer is the oracle; base =
  GNU by hand; committed before 8e73e2b8 (and widened in d2bf24e6, before
  cfb98250).  cli_parity on cfb98250 (cached gate binary): the guard, the
  16 `dump`, `detached` (1), `image` (4): all pass.
- Library tests: both new ones fail on the base by code (base's
  dump_root_values writes QuitFlag.. as roots; base's construct calls
  mark_forwarded_variables before `if !image`, eval.rs:8632 at ceea460d,
  so history-delete-duplicates exists); not run there (no base test binary
  without a build).  On head: pdumper::tests 72 passed; the two new ones
  and the converted refill test pass under EMAXX_GC_VERIFY=1; groups
  forward 65, kboard 5, detached 9, anti_cheat 28, c_variable 26,
  local_variable 14, buffer_local 34 pass; image and dump: all but
  dump_emacs_portable_restores_context_and_reports_native_image_limit
  (outside the round).
- Converted tests: every root-slot conversion keeps its assertion and its
  value (LoadPath→LoadsInProgress, QuitFlag 42→LocalTimeZoneRule,
  InhibitQuit t→FrameAndBufferState, ThrowOnInput `cdr'→LastThreadError);
  the removed-slot test adds codes 2-6, 24, 65, 66.
- Finding (minor): tests.rs:3650 now asserts the loading process starts
  with case-fold-search nil, the same value the post-load assertion
  (3665) and the first and third string-match expect: that half can still
  fail on a wrong t but no longer shows the image carried the nil
  (parse-sexp-lookup-properties' half still goes false→t).  Dumping a
  non-nil default would restore the control.
- Process: d2bf24e6 and 501a9b8c were committed not rustfmt-clean
  (cfb98250 rewraps both lines; the log says so).  f8ad5733's second
  library test could not pass with any fix as first written (a cached key;
  `mapped_object' of a symbol word); fixed by those two Test commits before
  cfb98250.
- Observation: c_variables.rs:244's third basis (Symbols, for
  symbols_with_pos_enabled in the symbol table) is beyond the plan's
  wording; it is a placement, no static, cache or table; logged.
- No `allow(`/`expect(` attribute, new static, OnceLock, thread-local,
  test-name keying, forwarding to GNU, or attribution in the diff, the
  messages or the log.  round_audit `--base ceea460d`: HARD 0; R4 1 (a
  comment, context.rs:1162); R8 4 (the conversions above).

## Outside the round

- primitives/tests.rs:7432 dump_emacs_portable_restores_context... fails
  (CodingSystemHashTable, iso-2022-7bit's charset order) and at 7403 when
  run in the `dump` group; the pre-round gate binary
  target/gate/deps/emaxx-44cb444f2f70ef10 fails both ways too.
- A detached DEFVAR_BOOL's C read after a load: print-escape-control-
  characters t, makunbound, dump, load, print-escape-newlines nil:
  (prin1-to-string "a\nb") GNU "a⏎b", base and head "a\12b".
- inhibit-quit set then makunbound, dump, load: (boundp 'inhibit-quit) GNU
  nil, base and head t (without a dump all three nil).
- 36 (-Q) and 52 (after a user dump) C variables differ from GNU, the same
  on the base (e.g. function-key-map 247 vs 233 bindings,
  comp-no-native-file-h, frame-internal-parameters).
