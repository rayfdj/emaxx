# Round 444: the symbols plan's stage S7, the host text deleted (M2, A3.6, A2.3)

Worktree /home/user/emaxx-r444, branch wip/r444, from 517bcabf (round 443's
tree with its CI).  Plan: docs/plans/d14-symbols.md, §3's S7 paragraph,
§5's S7, §6.  GNU: /home/user/emacs (636f166c).

## Starting census (517bcabf)

- `git grep -c host_text src`: 155 lines, 47 files (types.rs 42).  Not all
  are the symbol's host text: gnutls.rs's local `host_text` (a host name,
  4 lines), print/output.rs's `PrintOutput::host_text` (the output's text,
  7 lines with its callers) and the test name
  `reader_consumes_internal_character_bytes_without_host_text_loss` share
  the word.
- Other readers of the host text under other names: `is_named` (on a
  symbol; treesit's node `is_named` is another method),
  `host_text_starts_with`, `symbol_host_text`/`as_symbol_host_text`,
  `symbol_name_by_tag`, `NameEntry`'s impls.

## Part 1: every reader of the host text reads what GNU's code reads

Each reader outside the definitions now does what GNU's code does at that
point.  The compiler listed them (`host_text`, `is_named`,
`host_text_starts_with`, `symbol_host_text`/`as_symbol_host_text`), and
`git grep` the rest.

Keys added (each interned by GNU -Q at startup, checked with
`(intern-soft NAME)` on /home/user/emacs/src/emacs): backtrace-eval,
network, serial, internal-default-process-sentinel, no-conversion,
focus-in, initial-window-system, declare, search-failed, file-missing,
comp-mvar, scratch (12; 1,132 keys in all).  Not interned by GNU at
startup and so not keys: edebug-entered (already found by
`SymbolName::find`), print.c's override keys `level`, `quoted`, ...
(print_create_variable_mapping interns them at the first
print_bind_overrides; Emaxx finds the interned symbol under each name and
compares it, `SymbolName::find (name) == Some (key)`, which is GNU's EQ
unless the name was uninterned in between), kqueue's notify flags.

Comparisons with literals made EQ with a key:
- the lambda-list walks (vm.rs plain_dynamic_bindings and
  bind_dynamic_arguments, core.rs funcall_lambda): the `&' first-byte
  prefilter of the host text is gone; Qand_rest and Qand_optional are read
  once before the walk and each formal is compared with them, as
  funcall_lambda's EQs.
- backtrace-eval (bytecode_call, the eval paths, plain_bcall_entry,
  the subr path of eval_call, which read the call's text);
  process.c's NETCONN_P/SERIALCONN_P/PIPECONN_P and the default
  filter/sentinel; coding.c's no-conversion/undecided categories and
  code_convert_string's no-conversion/binary; decoders' ascii;
  keyboard.c's focus-in; frame.c's initial-window-system; doc.c's macro;
  hooks' lambda; byte-run's declare; print.c's end-of-file and eql;
  `Display` of quote/function and the error printer's search-failed,
  file-error, file-missing; set_symbol_value_cell_resolved's four
  BVAR slots (buffer-file-name, buffer-file-truename, mark-active,
  buffer-undo-list); `loadable`'s text-conversion-style and
  buffer-undo-list; comp.c's Qscratch and Qcomp_mvar; quit and
  file-missing in the condition tests (runtime.rs's safe call,
  core.rs's autoload).
- `is_forwarded_eval_cell`: the text prefilter goes; the walk is
  `SymbolKey::position_in (&FORWARDED_EVAL_CELLS, symbol)`, the EQ chain.
- nil and t: the dumper's `object_key` and `self_representing_word` and
  the image installer test the cell's BUILTIN_NIL/BUILTIN_T
  (`is_builtin_boolean`), the C's own Qnil and Qt.

Identity carried as text made the symbol:
- `lookup_function (name)`: indirect_function of the symbol interned under
  NAME (`lookup_function_symbol`), not a walk by texts.
- `resolve_variable_name (name)`: the symbol found under NAME, its chain
  followed by symbol (`resolve_variable_symbol`); `direct_variable_alias`
  and `alias_by_name` deleted.
- `buffer_local_toplevel_value (name)`: the symbol version of it;
  `active_buffer_local_toplevel_value` (which matched let records by
  text) deleted.
- `callable_symbol_name`: a symbol with position's bare symbol is itself,
  where it was re-interned by its text.
- Bvarbind and the native specbind of nil/t: the symbol itself
  (`bind_special_symbol`), not the symbol interned under its text.
- The native loader's function lookup: the symbol (or a symbol with
  position's bare symbol) itself.
- The condition names of an error (runtime.rs's safe call, the handler
  search in variables.rs): `error_condition_names_of (condition_symbol)`
  where they went by its text and `SymbolName::find`.
- The named calls (`call_function_value` with a symbol's text):
  `call_function_value_named_by (func, Option<SymbolName>, ..)`, the
  symbol as Ffuncall's ORIGINAL_FUN (after-insert-file-functions and
  format-decode, the file name handlers, a reader function, a locate
  predicate, a string-distance metric).
- The native runtime's wrong_type_argument: the predicate symbol itself is
  the datum.
- `From<SymbolName> for BuiltinRef` deleted (no user; the primitive
  dispatch never takes a symbol's text).
- `CodingRef::coding_text` deleted: the coding system error's datum is the
  coding system's symbol (`coding_value`); detect_coding_charset's
  iso-8859-/iso-latin- test reads SYMBOL_NAME.

Names read as SYMBOL_NAME (`name_text`, `with_name_str`,
`name_bytes_eq`): messages (the autoload failure, the image's
already-a-symbol error, error data), the profile table, ERT's test names,
tags and expected results, JSON's hash test name, the batch error head,
LIMPLE names in the native backend (`lisp_symbol` returns the name;
comp.el's blocks are interned `bb_N`), the closure markers, down-mouse
events, the terminal's utf-8 keyboard coding, read-coding-system's default
(now SYMBOL_NAME itself, the string object, as coding.c's), func-arity's
special forms (only for a symbol interned when the editor was made,
`is_builtin`, as `CallName::subr_name` already does), the notify flags
(the name of each flag that is the symbol interned under it; the others
could never match, as their marked text never did).

The buffers plan's (stages S6 to S10), reading the Lisp name now and not
redesigned here: `builtin_default_value` (bindings.rs), `buffer_defaults_value`
and `per_buffer_predicate` (variables.rs), `forwarded_eval_cell_value` (two
sites in misc.rs's makunbound/kill-local-variable),
`is_localized_at_startup_in_gnu` (misc.rs), `killed_buffer_local_slots`'
name match (buffer_meta.rs), pdumper's FORWARDED_COUNTERS by name.

Tests reading the host text read the Lisp name, of the same strength:
`is_named (TEXT)` in tests becomes `is_interned_as (TEXT)` (cfg(test):
`SymbolName::find (TEXT) == Some (self)`, the symbol the initial obarray
holds under TEXT, so `!symbol.is_interned_as ("a")` of `#:a` still holds);
`host_text ()` in a message or a list of names becomes `name_text ()`; the
reclamation test (ownership_tests.rs) tells its 64 symbols apart by a Lisp
name of their own, where it read the cell's host text.

Behaviour: neutral for every symbol that is or was interned in the initial
obarray under its name and every uninterned one the C code never names.
Toward GNU only where a C-side name was uninterned and interned again (the
plan's S5 edge): the dumper's and the image installer's nil/t, func-arity's
special form, the forwarded eval cells' walk, and the keys above now answer
for the original object only, as GNU's EQ does.

### Found while validating Part 1

- `interactive-form` (completion.rs's `interactive_form_in_body`) walked
  the body skipping strings, closure markers and `declare` forms and
  stopped at any other form; with `declare` a key, the uninterned-symbols
  test of a re-interned `declare` failed.  GNU's data.c reads the spec as
  `Fassq (Qinteractive, Fcdr (XCDR (fun)))`: a cons whose car is
  `interactive` anywhere in the body.  GNU 30.2 prints ((interactive "p")
  t (interactive "P") (interactive "s") (interactive "i") nil) for the
  new cli_parity test; the base printed (nil t (interactive "P") nil nil
  nil).  Test 70c8ae4a, fix 49a33643 (Fassq); `is_declare_form` and the
  `declare` key deleted, so 11 keys were added in all (1,131).
- `SymbolCell::set_c_slot` read the host text directly (`internal.get()`)
  to place a C variable in STORE_EFFECT_VARIABLES, BUFFER_SLOT_VARIABLES
  and STORE_CONVERTING_VARIABLES; grep for `host_text` did not see it.  It
  reads SYMBOL_NAME's bytes now (Part 2's commit; the buffers plan's).
- Tests whose answers depend on the locale (char-charset of U+00E9, a
  charset coding system's text property, curved quotes in messages) fail
  with this container's empty LANG and pass with `LANG=C LC_ALL=C`, the
  gate's environment (env/gate-nonroot.sh); every later run uses it.

## Part 2: the deletion (the plan's S7 list)

- `SymbolText`, `SymbolCell::internal`, `host_text`, `host_text_if_built`,
  `is_named`, `host_text_starts_with`, `symbol_name_by_tag`,
  `Value::symbol_host_text`/`as_symbol_host_text`,
  `PropertyName::symbol_host_text`, `NameEntry` (with its Borrow, Eq and
  Hash on the host text): deleted.
- The U+001E/U+001F constants and every helper of the markers
  (`make_uninterned_symbol_name`, `make_obarray_symbol_name`,
  `marked_symbol_name`, `make_fresh_obarray_symbol_name`,
  `is_uninterned_symbol`, `is_private_obarray_symbol`,
  `is_visible_symbol_name`, `visible_symbol_name`, `build_host_text`):
  deleted.
- The counters: `MAKE_SYMBOL_COUNTER` with `next_make_symbol_id` (its
  `cfg_attr(not(test), allow(dead_code))` line goes with the whole item,
  H5), `FRESH_OBARRAY_SYMBOL_SERIAL`; the reader's counter was already
  gone (no `READER_UNINTERNED` in the tree).
- The marker logic of `intern_with_lisp_name` (deleted), `find`,
  `find_initial`, `intern_initial_with`, `find_interned` and
  `Symbols::find`/`find_initial`: each looks up the text's bytes and
  characters (`text_key`) with no marker test; the two debug assertions
  on marked texts go with them.
- Constructors: `intern_name (Value)` (Fintern of a Lisp string: oblookup
  of its bytes and characters, a miss files a new symbol named by that
  string), `intern_str (&str)` (the address cache, then
  `intern_initial_with`, which makes the Lisp string on a miss only), no
  `String` kept; `make_symbol (Value)`; `make_private (Value)` (interned =
  SYMBOL_INTERNED); `allocate (Value)`.  `intern (String)`,
  `make_uninterned`, `new_uninterned`, `make_private_pending`,
  `allocate_with_text` and `intern_image` deleted (the loader uses
  `intern_name`).
- The cell, lisp.h's order: word 0 the flags, the bits and the state
  (`header()` reads them at offset 0), then name 8, val 16, function 24,
  plist 32, next 40: 48 bytes (`size_of` and every offset asserted at
  compile time).  The free list links through `next`
  (`free_link`, and the sweep's `addr_of_mut!((*cell).next)`), so the
  header's bits (gcmarkbit clear) and the function (dead_object) stay
  readable in a free cell, as alloc.c's `symbol_free_list->u.s.next`.  The
  cell owns nothing: the sweep's `drop_in_place` goes; a debug build fills
  the whole dead cell with 0xA5 before `set_free`.  The block assert is
  relaxed to 16 (21 x 48 = 1,008); `image_symbol_bytes` packs the blocks
  at 1,008-byte strides from the 64-aligned start the dumper writes, and
  `live_symbol_holding` divides by the cell size as before.
- The dump: mapped cells are `[u64; 6]` (header, name, val, function,
  plist, next 0) with no key section and no DumpToDumpPtrRaw for word 0;
  symbol records end at `next` (no key words).  The loader's mapped-cell
  words are 8 (name), 16 to 32 (val, function, plist); `symbol_of_record`
  goes by the `interned` field and the name: `make_symbol`, `make_private`
  or `intern_name`; `symbol_key`, `SYMBOL_KEY` and `SYMBOL_CELL_KEY`
  deleted.  The image has no format stamp: its fingerprint is the
  executable's hash, which any change changes.
- The address cache's hit check: `interned == InInitialObarray` and
  `obarray::name_is (symbol, bytes, chars)` of the Lisp name, oblookup's
  own test (`name_is` made `pub(super)`).
- The other words `host_text` (gnutls's host name, the printer's decoded
  output, a test's name) renamed: `git grep -c host_text src` is 0.

### Tests, each before the change it shows (H6)

- 4afcc56c Test: an image keeps its symbols' name strings and identities
  (pdumper/tests.rs `image_symbols_keep_their_name_strings_and_identities`,
  with the helper `image_probe`): uninterned, private, keyword, and a name
  uninterned and interned again, each with `(eq (symbol-name s) str)`
  after the dump and load.  A guard: passes on the base and after.
- 151f139b Test: names with U+001E or U+001F intern as any other name:
  cli_parity `names_with_control_characters_intern_as_any_other_name` (the
  plan's p2/p3 rows: intern, intern-soft, symbol-name, prin1, mapatoms,
  unintern, a private obarray, a keyword) and pdumper
  `image_symbols_named_with_control_characters_are_interned_as_any_other`.
  GNU 30.2: ((t t t "a\^_5" t nil nil) (t t t "a\^^5" t nil nil) (t t)
  (t t) ("c\^_1" nil)).  The base's release build: ((nil nil t "a\^_5" nil
  nil nil) (nil nil t "a\^^5" nil nil nil) (t t) (error void-variable)
  ("c\^_1" nil)); its gate build aborts on the debug assertion of
  intern_with_lisp_name ("an uninterned symbol's marked text ... interned").
  Both pass after.
- 949789e4 Test: a symbol cell is GNU's six words, its free list through
  next: alloc/symbols.rs `a_symbol_cell_is_gnu_s_six_words_in_their_order`
  (base: 64 against 48) and
  `the_free_list_links_free_cells_through_next_and_the_census_counts_them`
  (the free cells found by reading every block, the list walked through
  `next` must reach a null link having visited them all, its length is
  total_free_symbols, each free cell's gcmarkbit is clear, and
  Fmake_symbol takes the head; base: the walk stops at once, the link
  being in word 0).  Both pass after.
- 70c8ae4a Test: interactive-form takes the spec from anywhere in a
  lambda's body (above).
- Every new test was run plain and under EMAXX_GC_VERIFY=1, passing.

Changed with the deletion: `compact_fields_..._image_replacement` asserts
48 where it asserted 64; `a_dead_symbol_at_the_frontier_s_block_end_...`
could no longer arrange its case (a heap block's end is 16 bytes of
padding before the next 64-aligned block, as GNU's symbol_block ends in
its `next` link, so the frontier's end names no symbol): it asserts that
over 64 fresh blocks and keeps its collection's assertion; the test
copier gives a placeholder string name (the plan's risk); the
make-symbol, pending-text, interned-field and keyword tests of types.rs
assert the name string, the `interned` field and Debug's `#:` where they
asserted the host text; the dead-record sweep test asserts the type
symbol's name after the collection where it asserted the text unbuilt.

The round audit (tools/round_audit.py --base 517bcabf, read only) on
3b849573: no hard finding; tests +6/-0; assertions +64/-61 (R8 lists 61:
the host-text and marker assertions of types.rs's tests, which test the
deleted mechanism; is_named and host_text in tests, each now
is_interned_as or name_text; the layout's offset asserts, each replaced
by lisp.h's; the two debug assertions on marked texts; the frontier
test's `arranged`); R2 one line, gnutls.rs's existing
`.unwrap_or_default()` on the line whose variable was renamed.

## Measurements (release builds, instructions a unit, PAD min)

Probes added to env/probes: make-symbol.el, intern-new.el and
priv-intern.el, copied from tools/perf/probes (the plan's appendix
templates, already in the tree); each runs on GNU and on the base (DIV 1).
Note: unit.py and fn.py need absolute paths (they run in WORKDIR).

Base bin/r443 (517bcabf's code): make-symbol 1,299.2 (the plan expected
~1,385 after S1 and ~1,360 after S7), intern-new 4,353.9, priv-intern
3,266.0.

First head build bin/r444 (3b849573), probes.sh against
m2/probes/r443.txt: startup 120,608,336 against 120,976,180 (-367,844);
string-match -2.0, replace-match +6.9, upcase-unibyte +2.4; dearer:
native-funcall +17.1, native-apply +16.9, native-mapcar +38.0, mapcar-bc
+712.5, interp-ignore +51.6, lex-rec +885.3, dyn-rec +798.0, apply-11
+14.9, callint +33,258.8, callint-p +1,282.3, killall +7,540.5.  Not
layout: interp-ignore by function (fn.py, PAD min) is eval_sub +44.0,
eval_many_native +6.0, trace_pending +4.5 (the key reads that replaced
the host-text tests on the call paths).  Being traced by function.

By function on the first head build (fn.py, PAD min):
- native-funcall +17.0: invoke_plain_bytecode_funcall +11, direct_native_funcall
  +6 (plain_bcall_entry's backtrace-eval test, a key read: the TLS access
  of ACTIVE_KEYS, its null test, the slot's load and test, the compare,
  where the host text's length was one load and compare).
- lex-rec +948: eval_sub +529, funcall_interpreted_lambda +252 (the
  backtrace-eval key test at each call, and the two keys read before each
  lambda-list walk where one byte of the host text was read per formal).
- killall +7,541: is_forwarded_eval_cell +5,304 and SymbolKey::all_held::<13>
  +1,836 (the 13-key walk for every local binding, where the host text's
  match rejected nearly every name at once).
- callint-p +1,282: text_key +567 and find_interned +338 (the address cache's
  hit check computing the text's characters at every lookup), intern_str
  +90 (no longer inlined), set_symbol_value_cell_resolved +96 (four keys),
  resolve_variable_symbol +88, memcmp -151.

Fixes (second head build bin/r444b), each keeping what GNU's code does:
- The address cache's hit compares the Lisp name's bytes only; the
  characters are computed on a miss (a slot's symbol was found by them;
  equal bytes are equal characters for any name a text can find).
  `intern_str` is `#[inline]`, its miss out of line.
- backtrace-eval: the context is captured when the callee is eval.c's
  subr (its own name, `is_backtrace_eval_name`, the primitive dispatch's
  key), not when the calling symbol's name or key is backtrace-eval:
  `|| false` where the callee is compiled or interpreted Lisp,
  the subr's name where it is a subr, and the subr's or the function
  cell's on the general paths; `plain_bcall_entry` loses its name and the
  two subr callers of it test the subr.  The parameters that only carried
  the name for that test go (eval_fixed_subr, eval_fixed_native,
  eval_call_compiled, funcall_interpreted_lambda, call_subr_directly,
  plain_bcall_callee, invoke_plain_builtin_funcall), and with them
  `CallName::is_backtrace_eval` and the `backtrace-eval` key (10 keys
  added in all, 1,130).  Behaviour: an alias of backtrace-eval now
  captures, a Lisp function fset to the symbol backtrace-eval no longer
  does (it is not the subr that reads the context).
- is_forwarded_eval_cell: the 13-key walk only for a symbol interned when
  the editor was made (`is_builtin`; every key's symbol is).
- set_symbol_value_cell_resolved: the four BVAR keys only for a symbol
  buffer.c's DEFVAR_PER_BUFFER made (`is_native_buffer_slot`; all four
  are in GNU_NATIVE_PER_BUFFER_VARIABLES).
- The lambda-list walks: the keys are read only for a formal whose Lisp
  name starts with `&' (`name_first_byte`), the test the host text's
  first byte made, now on SYMBOL_NAME.
- resolve_variable_name: the symbol's alias is tested in line, the walk
  only for an alias.

Second head build bin/r444b (the fixes above, uncommitted at the time),
probes.sh against r443: native-funcall 425.1 (-2.0), native-apply 425.1
(-2.1), native-mapcar 3,198.5 (-42.1), mapcar-bc 34,291.4 (+395.1),
interp-ignore 3,038.6 (-16.8), lex-rec 46,289.1 (-210.1), dyn-rec 29,476.7
(-318.5), apply-11 1,263.7 (-8.0), callint 1,141,519.8 (-5,318.4),
callint-p 17,437.1 (+111.0), string-match 2,566.7 (-14.9), killall
33,315.7 (-1,478.4), replace-match 31,663.0 (-35.8), upcase-unibyte
7,991.6 (+0.8), startup 120,330,064 (-646,116; the directory name is one
character longer than r443's).  Symbol probes on bin/r444 (first head):
make-symbol 1,295.9 (base 1,299.2), intern-new 3,798.4 (4,353.9),
priv-intern 3,268.5 (3,266.0).

Still dearer on r444b, by function (fn.py, PAD min):
- mapcar-bc +392.6: run_verified'2 +400 (the closure's byte-code loop,
  +4 an element; its frame is 16 bytes larger, `sub $0x1e8` against
  `$0x1d8`: the inlined lambda-list walk's name read and the general
  Bcall's function-cell read change its spills).  Not yet fixed.
- callint-p +71.8: find_interned -220 with find_interned_in_buckets +168
  and text_key +66 (the misses), decode_bytes +57 and Value::as_string +46
  (a name read as an owned String somewhere on call-interactively's way,
  not yet found), builtin_boolean +29 and as_symbol_object +18,
  set_symbol_value_cell_resolved -36.  Not yet fixed.

The pdumper test `dump_emacs_portable_restores_context_and_reports_native_image_limit`
fails in this container (as root, with LANG=C, in env -i) on the base
517bcabf as on every head: the order of iso-2022's charset ids after the
load.  Not this round's (the r443 gate, as user `gate', passed it).

Commit 892ee170 (the call-path fixes) differs from bin/r444b in two
places: `is_forwarded_eval_cell` prefilters by SYMBOL_NAME's bytes (the
13 names, as the host text's match did) where r444b tested `is_builtin`,
which no interpreter's construction has set in a unit test of the keys
(`every_forwarded_eval_cell_is_recognized_by_name_and_object` failed);
and `oclosure_type_of` returns the type symbol (a `Value`) where it
returned the name as a String: callint-p's `as_symbol_object`,
`builtin_boolean`, `as_string` and `decode_bytes` (+150 together) were
its reading of the name "nil" for every closure call-interactively
tests.  Tests: the 300 backtrace, Edebug, lambda, &rest/&optional,
forwarded, buffer-local, kill-all, funcall, arity, alias and
interactive-form tests pass but for the forwarded-cell test (fixed as
above, then passing plain and under EMAXX_GC_VERIFY=1 with 70 others)
and the pdumper image test that fails on the base here too.

### Final table: bin/r444 (892ee170) against bin/r443 (517bcabf's code)

| probe | r443 | r444 | diff |
|---|---|---|---|
| native-funcall | 427.1 | 425.2 | -1.9 |
| native-apply | 427.2 | 425.1 | -2.1 |
| native-mapcar | 3,240.6 | 3,198.5 | -42.1 |
| mapcar-bc | 33,896.3 | 34,293.2 | **+396.9** |
| interp-ignore | 3,055.4 | 3,038.6 | -16.8 |
| lex-rec | 46,499.2 | 46,306.2 | -193.0 |
| dyn-rec | 29,795.2 | 29,477.2 | -318.0 |
| apply-11 | 1,271.7 | 1,263.7 | -8.0 |
| callint | 1,146,838.2 | 1,139,453.8 | -7,384.4 |
| callint-p | 17,326.1 | 17,238.5 | -87.6 |
| string-match | 2,581.6 | 2,566.8 | -14.8 |
| killall | 34,794.1 | 34,064.6 | -729.5 |
| replace-match | 31,698.8 | 31,664.4 | -34.4 |
| upcase-unibyte | 7,990.8 | 7,991.5 | +0.7 |
| startup | 120,976,180 | 120,322,166 | -654,014 |
| make-symbol | 1,299.2 | 1,285.4 | -13.8 |
| intern-new | 4,353.9 | 3,775.6 | -578.3 |
| priv-intern | 3,266.0 | 3,244.2 | -21.8 |

make-symbol: the plan expected about 1,360 from its round-374 base of
~1,385; this base is already 1,299.2 and S7 takes 13.8 more off (the
cell 48 bytes, nothing dropped at the sweep).  intern-new and priv-intern
are lower, intern-new by the host text's allocation and the marker scan.

mapcar-bc is dearer by 396.9, by function in both environments (fn.py
PAD min +392.6, PAD 1000 +391.5): run_verified'2 +400.0 (12,700 to
13,100 a unit, +4 for each of the 100 calls of the byte-compiled
closure), run_verified -4.0, nothing else.  The closure is lexical, so
none of the changed code runs in it: the function's frame grew 16 bytes
(`sub $0x1e8,%rsp` against `$0x1d8`) and its spills moved, from the code
inlined into run_verified that did change (the dynamic lambda-list
walks' SYMBOL_NAME prefilter, the general Bcall's function-cell read for
backtrace-eval, Bvarbind's symbol).  It is a rise of the function, not
layout by the round's rule, and it is NOT FIXED.

## Status at the hand-back (stopped at the context limit, at a commit)

Commits on wip/r444 (pushed): a8f03597 (Part 1), 4afcc56c, 151f139b,
949789e4 (tests), 70c8ae4a (test), 49a33643 (interactive-form Fassq),
3b849573 (Part 2, the deletion), 892ee170 (the call paths).

Done: Part 1 (no reader of the host text left); Part 2, every bullet of
the plan's S7 list (SymbolText, `internal`, host_text and its family,
NameEntry, the markers and helpers, the counters, the marker logic of
the lookups, the debug assertions, the 48-byte cell in GNU's order with
the free link through `next`, the relaxed block assert, the six-word dump
cells with no key section, the loader by name and `interned`,
intern_name/intern_str, the address cache's check on the Lisp name and
`interned`, symbol_name_by_tag/symbol_str/as_symbol gone); `git grep -c
host_text src` 0; the tests above; probes as tabled.

Left, in order:
1. mapcar-bc +396.9 (run_verified'2's spills, above): try keeping the
   dynamic walks' keyword test and the general Bcall's backtrace-eval
   test out of run_verified's inlined body (an out-of-line helper for
   each, as `position_in_cold' is), then measure mapcar-bc, dyn-rec and
   lex-rec again.
2. The full gate (landing).  Locally the gate's locale (LANG=C LC_ALL=C)
   is needed; `dump_emacs_portable_restores_context_and_reports_native_image_limit`
   fails here on the base as well (root, this container).
3. The handover entry.

## Round 444 fix

Brief: briefs/r444-fix.txt (mapcar-bc's +396.9 and the per-call
backtrace-eval test).  From 892ee170.  Scratch:
/home/user/emaxx-work/scratch/r444f/.

### The cause of mapcar-bc's +396.9 (asm)

Per-instruction counts (callgrind --dump-instr=yes, mapcar-bc at 300
units, bin/r443 against bin/r444, run_verified's address range;
scratch/r444f/tools/instr.py): the closure's path through run_verified
(prologue, entry, the frame's set-up, the dispatch head, Badd1,
Breturn, epilogue) is the same instructions in both builds, one for
one, but for four executed no-ops in r444: `nopl 0x0(%rax,%rax,1)'
before Badd1's `cmp $0x2,%ecx; jne', `xchg %ax,%ax' before its
`cmp %rcx,%rax; jge', `nopl 0x0(%rax)' before its dispatch `jmp
*...(,%rsi,8)', and `nop' before Breturn's `cmp 0xd8(%rsp),%rcx;
jbe'.  Each call of the closure runs them once: 4 x 100 a unit = the
+400 by function (run_verified'2).  They are the assembler's padding for
.cargo/config.toml's `-x86-branches-within-32B-boundaries' (a jump may
not cross or end on a 32-byte boundary): Badd1's arm starts at 0 mod 32
in r443 (0x808d60) and at 16 mod 32 in r444 (0x806d10), so its three
jumps needed padding the instructions before them could not all take as
prefixes.  The frame's 16 bytes (`sub $0x1e8' against `$0x1d8') and the
moved spill offsets cost nothing here: the prologue, the epilogue and the
loop's reloads are the same count.

What moved the arms: of the brief's three candidates, two are not in
run_verified at all in either build -- bind_dynamic_arguments and
bytecode_call (the general Bcall's capture test) are out of line (nm),
plain_dynamic_bindings is inlined into enter_dynamic_frame (out of line),
and Bvarbind's general path is op_in_place's (out of line).  What
changed inside run_verified is the plain Bcall's backtrace-eval test
(inlined through call_plain and enter_closure_frame): r443 has 15
compares of a host text's length with 14 (`cmp $0xe,%rax', the test in
plain_bcall_entry at every plain Bcall), r444 has 4 (`cmpq
$0xe,0x60(%r9)', the subr's name length in plain_bcall_callee).  The
function is 595 bytes shorter (0x9002 against 0x9255) and its arms sit
at other offsets mod 32.

### The fix: the subr by identity (eval.c's Sbacktrace_eval)

GNU asks nothing per call (Fbacktrace_eval reads the specpdl); Emaxx
keeps the round's test of the callee (the subr, not the calling
symbol's name) and makes it the subr's identity, as GNU names a DEFUN's
object: `EQ (fun, XSETSUBR (&Sbacktrace_eval))'.  Emaxx's subr objects
are the generated table's entries (native_comp/generated_native_subrs_*,
lisp.h's Lisp_Subr layout), so:
- tools/generate_native_subrs.rs emits `SBACKTRACE_EVAL', the index of
  backtrace-eval's entry, after the table (896 on x86_64 Linux, 888 on
  aarch64 Darwin); both tables re-emitted with `--reemit' and rustfmt
  (the unchanged generator reproduces both files byte for byte; the new
  one adds the three lines only, and re-emitting its output is stable).
- abi.rs `backtrace_eval_subr()': `BuiltinRef(&NATIVE_SUBRS[SBACKTRACE_EVAL])',
  an address the link fixes; core.rs `is_backtrace_eval (function)':
  one compare of the word with the subr's tagged address.
- The sites: eval_sub's two subr paths and the general call's subr
  branch (`subr == backtrace_eval_subr()'), call_function_value_named
  and bytecode_call (`is_backtrace_eval' of the function, bytecode_call
  through `callee_function', the same one-level cell read), the plain
  Bcall's callee (plain_bcall_callee) and the native runtime's plain
  builtin funcall.  `is_backtrace_eval_name' stays only for
  capture_current_backtrace_context's NAME (its production callers pass
  None).  No static, cache or table is added: the index is a constant of
  the generated table.
- Per call: the name test was a load of the name's length and a compare
  (`cmpq $0xe,0x60(%r9)'); the identity is one compare with an
  immediate (`cmp $0xf1deb0,%r12' in r444f1, 32 such compares in the
  binary), on every path; the general Bcall's reads FUNC's cell and
  compares, where it tested the cell for a subr, then its name.

Behaviour: the round's (an alias of backtrace-eval captures, a Lisp
function fset to the symbol does not), unchanged.

The release build of this (bin/r444f1, uncommitted tree): run_verified's
frame is still `sub $0x1e8,%rsp'; the closure's path has no executed
no-op but the loop head's (`data16 ... cs nopw', as r443's `nopl
(%rax)'), 125 instructions where r443 runs 127 (one spill and its reload
fewer); mapcar-bc 33,694.7 a unit (r443 33,896.3, -201.6).  The arms'
offsets mod 32 are the build's: any later change to run_verified's
inlined code can move them again, which only a per-instruction count
shows (tools/hotnops.sh in the scratch directory).

### The test

7efe7197 Test: backtrace-eval through an alias evaluates in its caller's
frame (cli_parity
`backtrace_eval_through_an_alias_evaluates_in_its_caller_s_frame'):
defalias of a new symbol to backtrace-eval and of another to that one,
a frame with a lexical variable, the expression reading it (and setting
it), by a direct call, funcall, apply, mapcar's lambda, byte code and
nested in its own evaluation.  GNU 30.2: (42 42 (7) 8 9 (10 11) 12
(13 14) (error void-variable)).  It does not fail on the base: bin/r443
and bin/r444 print the same.  Without a captured context
backtrace_frame_context takes the environment the innermost frame below
installed (install_frame_environment, the let's or the lambda's
specbind of internal-interpreter-environment), which is the one the
capture would hold in every case tried (about 40: condition-case,
catch, unwind-protect, letrec, named-let, pcase, dolist, sort's
predicate, Feval with an alist, byte-code callers, nested calls).  So
it is committed as a guard, before the fix, which does not change its
answer; passing plain and under EMAXX_GC_VERIFY=1.

### Commits of the fix (wip/r444, pushed)

- 7efe7197 Test: backtrace-eval through an alias evaluates in its
  caller's frame (a guard, above)
- 599a0f53 eval.c: a call asks for backtrace-eval by the subr,
  Sbacktrace_eval (with the lib test
  `the_generated_sbacktrace_eval_is_backtrace_eval_s_entry': the index
  names backtrace-eval's entry, find_builtin's, the word compare takes it
  and not eval's subr)

Probes on bin/r444f (599a0f53) against bin/r443, all lower: mapcar-bc
33,693.4 (-202.9), native-funcall 423.1 (-4.0), native-apply 423.2
(-4.0), native-mapcar 3,223.7, interp-ignore 3,042.7, lex-rec 46,471.6,
dyn-rec 29,642.5, apply-11 1,260.6, callint 1,138,370.8, callint-p
17,238.2, string-match 2,566.6, killall 34,064.8, replace-match
31,677.7, upcase-unibyte 7,986.3, startup 120,323,507 (-652,673).

### The reviewer's items (coordinator's added scope)

1 and 2, regressions of a8f03597 (m2/r444-review.md §3):
default_value_symbol read buffer_defaults_value by SYMBOL_NAME, and
buffer-local-value on a killed buffer matched killed_buffer_local_slots
by SYMBOL_NAME, so a symbol of a slot's name from make-symbol, a private
obarray or a new intern answered with the slot.  The guard: the cell's
NATIVE_BUFFER_SLOT mark (`is_native_buffer_slot'), which construction
sets on the symbols of GNU_NATIVE_PER_BUFFER_VARIABLES (eval.rs, the
DEFVAR_PER_BUFFER list); all nineteen names of buffer_defaults_value and
every always-local slot killed_buffer_local_slots lists are in it, and
the mark is never cleared, so the forwarded symbols answer as on the
base.  (has_c_slot, builtin_symbol_value's guard, is cleared by a
makunbound's detach; the base's host-text match was not, so the buffer
mark keeps the forwarded symbols' answers exactly.)
- b5299ac6 Test: buffer slot defaults answer for the forwarded symbol
  only (cli_parity
  `buffer_slot_defaults_answer_for_the_forwarded_symbol_only'): the
  reviewer's rows (default-value, default-boundp of a make-symbol
  `mode-name', default-toplevel-value of a private `buffer-read-only',
  buffer-local-value on live and killed buffers of make-symbol
  `mode-name', `major-mode', `buffer-file-name'), the forwarded
  symbols' own answers, and `mode-name' uninterned and interned again.
  GNU 30.2: ((error void-variable) nil (error void-variable) (error
  void-variable) (error void-variable) (error void-variable) (error
  void-variable) fundamental-mode nil fundamental-mode t ((error
  void-variable) nil (error void-variable))).  892ee170: (nil t nil nil
  fundamental-mode fundamental-mode nil fundamental-mode nil
  fundamental-mode t (nil t nil)) -- fails.  Base bin/r443: GNU's but
  the last row, (nil t nil) (its host text of a re-interned name was the
  plain name; toward GNU now).
- 3255e3d5 buffer.c: a slot's default is its forwarded symbol's, not its
  name's.  The test passes after, plain and under EMAXX_GC_VERIFY=1; lib
  default_value/buffer_local/killed/per_buffer/kill_all/default_toplevel/
  buffer_defaults/forwarded (63) pass; cli_parity buffer/local/default
  (30) pass.

3, the address cache's characters: tried `name_is_text' (obarray.rs:
same_bytes and `(SCHARS == SBYTES) == text.is_ascii()', exactly
SCHARS == the text's count given equal bytes, no count of the text).
Release build bin/r444g against bin/r444f: callint-p 17,758.6 against
17,238.2 (+512.4 by fn.py PAD min: find_interned +663.0, memcmp
-151.1), startup 120,465,115 (+141,608), interp-ignore 3,042.7 (0).
Measurable, so reverted, and the doc corrected instead:
- 7b2b122c Symbols: the address cache's doc says its hit compares the
  bytes.
The reviewer's theoretical gap stays: a slot's symbol whose name string
was stored into to the bytes of another text later presented at the same
address and length (GNU's names are pure; such an aset crashes there).

4, comments that still described the key texts:
- 8c3a745c pdumper.c: the loader's comments name the symbol words it
  relocates (load.rs's PermanentImage::bytes, adopt_symbol_blocks and its
  SAFETY note; context.rs's symbol_cells).

### Final table: bin/r444f2 (7b2b122c) against bin/r443

| probe | r443 | r444f2 | diff |
|---|---|---|---|
| native-funcall | 427.1 | 423.2 | -3.9 |
| native-apply | 427.2 | 423.2 | -4.0 |
| native-mapcar | 3,240.6 | 3,223.7 | -16.9 |
| mapcar-bc | 33,896.3 | 33,691.8 | -204.5 |
| interp-ignore | 3,055.4 | 3,042.7 | -12.7 |
| lex-rec | 46,499.2 | 46,435.6 | -63.6 |
| dyn-rec | 29,795.2 | 29,643.3 | -151.9 |
| apply-11 | 1,271.7 | 1,260.7 | -11.0 |
| callint | 1,146,838.2 | 1,139,289.4 | -7,548.8 |
| callint-p | 17,326.1 | 17,182.5 | -143.6 |
| string-match | 2,581.6 | 2,566.6 | -15.0 |
| killall | 34,794.1 | 34,064.8 | -729.3 |
| replace-match | 31,698.8 | 31,677.4 | -21.4 |
| upcase-unibyte | 7,990.8 | 7,986.4 | -4.4 |
| startup | 120,976,180 | 120,328,847 | -647,333 |

Symbol probes (unit.py 20000 60000, both binaries measured now):
make-symbol 1,200.0 against 1,194.2 (-5.8), intern-new 4,353.9 against
3,768.8 (-585.1), priv-intern 3,265.9 against 3,248.2 (-17.7).  (The
round's earlier make-symbol figures, 1,299.2 and 1,285.4, came from
other run counts.)

Checks: cargo fmt --check clean; clippy --all-targets --all-features
-D warnings clean on the final tree; the new cli_parity tests plain and
under EMAXX_GC_VERIFY=1; lib tests native_comp::abi, bytecode::vm,
backtrace, edebug, alias, capture_, plain_bcall, funcall, subr (219) and
under GC verify native_comp::abi, backtrace, edebug (30); the by-name
fix's lib and cli_parity subsets above; cli_parity's backtrace-eval
tests (4).

## Status at the fix's hand-back

Done: mapcar-bc (the cause: four padding no-ops; the subr by identity,
no probe above the base); the backtrace-eval test by Sbacktrace_eval;
the alias test (a guard: the base passes it); the reviewer's items 1, 2
(fixed, with their test), 3 (doc corrected; the compare cost 512 on
callint-p), 4 (comments).  Left: the full gate and the handover entry
(landing).  run_verified's arms' offsets mod 32 remain the build's:
a later change to its inlined code can bring the padding back, which
only a per-instruction count of mapcar-bc shows.
