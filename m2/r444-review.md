# Round 444 review (symbols plan S7): commits 517bcabf..892ee170

Reviewer's worktree /home/user/emaxx-r444rev (detached at 892ee170, its own
target/).  Binaries: GNU /home/user/emacs/src/emacs; base
/home/user/emaxx-work/bin/r443/emaxx; head: a copy of bin/r444 (892ee170,
md5 84c19149...) at /home/user/emaxx-work/scratch/r444revhead/emaxx.  All
runs LANG=C LC_ALL=C.  Programs and logs: /home/user/emaxx-work/scratch/r444rev/
(progs/*.el, run3.sh runs one program on GNU, base and head).

## 1. The cell and the image

- Layout: alloc/symbols.rs:918-929 const asserts (flags 0, bits 1, state 2,
  name 8, val 16, function 24, plist 32, next 40, size 48); :993
  SYMBOL_CELL_SIZE == 48; :962 block assert relaxed to 16 (21 x 48 =
  1,008); alloc.rs:86 SYMBOLS_PER_BLOCK = (1020-8)/48 = 21.
- Free list through `next': free_link (:1199) reads it in allocate_symbol;
  the sweep writes it (:1307) after set_free (function dead_object, bits 0);
  debug builds fill the whole dead cell with 0xA5 first (:1295).  The sweep
  rebuilds the list from scratch each collection; marked cells are skipped
  (never linked); live_symbol_holding (:1218) rejects dead_object cells and
  the unused tail of the current block.
- A freed cell's `next' read as an obarray link: the mark phase follows
  `next' (eval.rs:5751-5754, as alloc.c's mark_object `goto nextsym'), so a live
  symbol's (an uninterned one's kept) chain is never freed under it;
  Funintern keeps the removed symbol's `next' (obarray.rs:247, as GNU).  No
  path reaches a free cell's `next' as a bucket link.
- Heap blocks: arena.rs:64-73 carves each class at a 64-aligned stride, so a
  1,008-byte block's end is 16 bytes of padding and never another block's
  first cell (the rewritten frontier test's premise holds).  Image blocks
  are packed at 1,008 strides from a 64-aligned start
  (image_symbol_offset, adopt_image_symbol_blocks), the end of one being
  the next one's first cell, which is that cell.
- Dump: [u64; 6] cells, word 0 flags|DUMPED<<8|state<<16, next 0, no key
  section, no DumpToDumpPtrRaw; records end at next.  Loader: name
  relocations at word 8, val..plist 16..32; symbol_of_record
  (load.rs:2257) by `interned': make_symbol / make_private / intern_name.
  Only initial-obarray symbols are mapped (context.rs:169).
- Programs (GNU = head on every row):
  - churn.el: 6 x 300 uninterned, interned-then-uninterned (1/3),
    private-obarray and keyword symbols, collections between; names,
    values, plists, identities checked after: bad 0 on base and head,
    plain, EMAXX_GC_VERIFY=1 and EMAXX_GC_STRESS=1.
  - dump-setup.el / dump-probe.el, through `dump-emacs-portable' and
    `--dump-file': uninterned (two of one name, a list sharing one),
    private (incl. a private `car'), keyword, re-interned
    `zz-image-again' and `fill-column', U+001F/U+001E interned and
    uninterned names; 37 answers.  GNU = head (also under GC_VERIFY and
    GC_STRESS, dump and load both); base differs on the three U+001F/1E
    rows (nil nil nil for 31 t t).
- Verdict PASS.

## 2. Names

- Construction: allocate(name) has five callers; every name is a string
  (intern_name: lookup_name expects a string first; make_symbol: CHECK_STRING
  or the reader's string; make_private: make_name's string; the loader
  checks `symbol name is not a string'; mapped cells' names are STRING_LV
  relocations; the test copier's placeholder is "").
- Names read inside closures (with_name_str / with_name_bytes) run table
  lookups only; no Lisp, no allocation that collects.
- Keys: filled at construction by intern_all_keys (eval.rs:9943, intern_str
  of each name), so each is the symbol interned at startup (GNU's Qfoo)
  and stays it after Funintern; keys survive the image (builtins are
  referred to by name, a re-interned name's image symbol replaces the
  builtin only in the obarray).  reint.el: `:size' and `&rest'
  re-interned answer as GNU; the rows that differ from GNU
  (file-missing, search-failed, arith-error, network) differ identically
  on base: construction by text, S8's.
- Address cache (types.rs:340-356): hit = interned InInitialObarray and the
  name's bytes equal the text's.  For a literal text it answers as the
  base did.  By reasoning it can answer a wrong symbol only when a cached
  symbol's name string was `aset' to the bytes of another text later
  presented at the same heap address and length (base's host-text check
  could not); cache.el / cache2.el (1,650 tries) did not reproduce it.
  The struct's doc (types/symbols.rs:20) still says the check compares
  bytes and characters.
- Verdict PASS (one unreproduced theoretical gap noted).

## 3. Behaviour changes

- U+001E/U+001F (ctl.el, 17 rows each, and the test program): head = GNU;
  base differs.
- interactive-form (49a33643): completion.rs:2204 is data.c:1196-1202's
  Fassq on a raw lambda list; closures still take the spec slot
  (interactive_spec, as Ffunction's); the mode-trimming is unchanged.
  misc1.el rows (closure with a form before the spec -> nil, raw list
  with modes -> (interactive "p")): GNU = base = head.
- backtrace-eval (bte.el): direct, alias, fset'd subr, funcall/apply of
  the alias, compiled caller, dynamic caller: GNU = head; a Lisp lambda
  fset to `backtrace-eval' calling the subr, nframes 2: GNU 3, head 3,
  base void-variable (toward GNU).
- is_forwarded_eval_cell (variables.rs:32-54): the name prefilter then the
  key walk; answers EQ with the keys except for a key whose name string
  was mutated (GNU has no such case: aset of a pure name crashes).
- oclosure_type_of: is_some() unchanged (nil and t slots answered Some
  before and after).
- NOT neutral (a8f03597, Part 1, both away from GNU and from the base):
  - variables.rs:1577 default_value_symbol reads buffer_defaults_value by
    SYMBOL_NAME with no C-slot guard: byname-min.el
    `(default-value (make-symbol "mode-name"))', default-boundp,
    default-toplevel-value of a private `buffer-read-only',
    buffer-local-value: GNU ((void-variable mode-name) nil
    (void-variable buffer-read-only) (void-variable mode-name)), base the
    same, head (nil t nil nil).
  - buffer_meta.rs:700 killed_buffer_local_slots matched by SYMBOL_NAME:
    byname2.el `(buffer-local-value (make-symbol "major-mode") killed)':
    GNU and base void-variable, head fundamental-mode
    (`buffer-file-name': nil).
  The base's host text carried a marker for these symbols, so the by-name
  tables never matched them; the brief required Part 1 neutral.
- Verdict FAIL.

## 4. Tests

- New: cli_parity names_with_control_characters_intern_as_any_other_name
  and interactive_form_takes_the_spec_from_anywhere_in_a_lambda_s_body
  (programs extracted and run on the three binaries: GNU = head, base
  differs as the log says; the cargo tests pass plain and under
  EMAXX_GC_VERIFY=1); lib image_symbols_keep_their_name_strings_and_identities
  (expected string equals GNU's answers from a real dump-emacs-portable
  run), image_symbols_named_with_control_characters_are_interned_as_any_other,
  a_symbol_cell_is_gnu_s_six_words_in_their_order,
  the_free_list_links_free_cells_through_next_and_the_census_counts_them:
  pass plain and under EMAXX_GC_VERIFY=1 with the six changed tests.
  Order: every Test: commit precedes its fix.  Built at 70c8ae4a (all
  tests, no fix) in the review worktree: the cell test fails (left 64,
  right 48, alloc/symbols.rs:1925), the free-list test fails (:1995), the
  control-character image test fails (types.rs:249, the debug assertion on
  a marked text), the image guard passes -- as the log says.
- Changed assertions (R8, 61): each is a deleted-mechanism assertion or
  the same check on the Lisp name / is_interned_as (find(name) == self,
  no weaker); the frontier test now asserts the frontier's end is no
  symbol over 64 blocks, which the 64-aligned stride makes always true.
- Focused library run on the head (cargo test --profile gate --lib with
  filters lisp::alloc::symbols lisp::types:: pdumper completion
  symbol_cells backtrace lambda_list _rest optional forwarded
  interactive_form keyword uninterned intern obarray alias edebug kill_all
  func_arity without_text_loss; log scratch/r444rev/lib-focus.log): 507
  passed, 1 failed:
  dump_emacs_portable_restores_context_and_reports_native_image_limit
  (tests.rs:7432, root group CodingSystemHashTable), which fails the same
  way on 517bcabf built here (the log's claim confirmed).  The full lib
  suite was not run (about 2.5 hours on this shared machine).
- Verdict PASS.

## 5. Anything else

- round_audit --base 517bcabf: HARD 0; tests +6/-0; assertions +64/-61;
  R2 one renamed gnutls line (pre-existing unwrap_or_default).
- No new static/OnceLock/thread-local/table; no #[allow]/#[expect]; no
  forward to GNU; no test-name keying in runtime code; no attribution in
  messages or files; cargo fmt --check clean.
- Stale comments describing the deleted key texts: pdumper/load.rs:258-271,
  :1931-1933, :1994; pdumper/context.rs:536.
- Verdict PASS (comment drift only).

## Findings (one line each)

1. src/lisp/eval/variables.rs:1577 (a8f03597): default_value_symbol reads
   buffer_defaults_value by SYMBOL_NAME without the C-slot guard
   builtin_symbol_value has; progs/byname-min.el: GNU and base
   ((void-variable mode-name) nil (void-variable buffer-read-only)
   (void-variable mode-name)), head (nil t nil nil).
2. src/lisp/primitives/dispatch/buffer_meta.rs:700 (a8f03597): a killed
   buffer's slots matched by SYMBOL_NAME; progs/byname2.el
   `(buffer-local-value (make-symbol "major-mode") killed)': GNU and base
   void-variable, head fundamental-mode.
3. src/lisp/types.rs:349-356 with types/symbols.rs:16-21: the cache hit
   compares name bytes only (the doc says bytes and characters); a name
   `aset' to another text's bytes, that text then at the same heap
   address, would hit the renamed symbol where the base's host text could
   not -- reasoning only, not reproduced in 1,650 tries (cache.el,
   cache2.el).
4. Comments still describing key texts: pdumper/load.rs:258-271,
   :1931-1933, :1994; pdumper/context.rs:536.
