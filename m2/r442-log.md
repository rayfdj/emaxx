# Round 442: the symbols plan's stages S5e and S6 (M2, A3.6 and A2.3)

Worktree /home/user/emaxx-r442, branch wip/r442, base a3b89061 (round
441's code; release bin/r441c).  GNU's source /home/user/emacs
(636f166c), its binary /home/user/emacs/src/emacs.  Scratch
/home/user/emaxx-work/scratch/r442/.

## Census at the base (a3b89061)

`grep -rn host_text src | wc -l`: 227 (the list kept as
scratch/r442/host_text_base.txt).  The brief's three forms: `match ...
host_text()` 4 (keymap.rs:1040, move_it.rs:83, keys.rs:391,
coding/detect.rs:1699); `symbol_host_text() == Some(..)` 4 (two test
assertions in native_comp/runtime.rs, 18934 and 19048, and the two
tests of `eq_symbol_named' in types.rs, 4245 and 4248);
`as_symbol_host_text()?` 15 (loader.rs:1048, keymap.rs:261/1040/1062,
keys.rs:265/391, dispatch/treesit.rs:328/884/975/983/1271,
files_process.rs:4128, json.rs:1048, eval/treesit.rs:51/643).

`eq_symbol_named' (types.rs) is the host-text comparison S5a-d left
for "the later rounds' files"; it has 21 callers in 13 files, each a
literal (layout_neutral_property's table of 22 names, syntax-table,
value<, identity, kill-emacs, only, mouse-movement, switch-frame,
unspecified, iv-auto, lambda, void-variable).

## How each site is classed (GNU's code decides)

Part 1 converts the sites where GNU compares with EQ (or BASE_EQ, or
assq) against a symbol; a site where GNU reads SYMBOL_NAME and
compares text is a name reader and belongs to Part 2 (S6):

- keymap.rs:1040, silly_event_symbol_error: GNU `Fassoc (Fsymbol_name
  (base), exclude_keys)', a name read (keymap.c:1474-1481).  Part 2.
- keys.rs:391, a list event's modifiers: GNU's Fevent_convert_list
  reads each with parse_solitary_modifier, SYMBOL_NAME's bytes
  (keyboard.c).  Part 2 (the brief's "key descriptions").
- json.rs:1048 (object keys), files_process.rs:4128 (signal names),
  loader.rs:1048 (a native subr's C name, comp.c's
  SSDATA (SYMBOL_NAME)), treesit language names (treesit.rs:328, 884,
  975, 983; eval/treesit.rs:643): name reads.  Part 2.
- move_it.rs:83 and :109 (xdisp.c handle_single_display_spec and
  handle_display_spec, EQ against Qimage, Qspace, Qslice, Qwhen,
  Qraise, Qleft_fringe, Qright_fringe), coding/detect.rs:1699
  (EQ (coding_type, Qundecided)), the decoders' kind dispatch
  (setup_coding_system's EQ chain on CODING_ATTR_TYPE),
  treesit-pattern-expand (BASE_EQ, treesit.c:2599-2612),
  treesit-node-check (BASE_EQ, treesit.c:2222-2236), the thing
  settings (assq_no_quit of LANGUAGE and THING), the load name
  override (EQ, treesit_find_override_name), locale-info (EQ,
  fns.c:3889-3931), and every `eq_symbol_named' caller: Part 1.

## Part 1 (S5e)

### Tests first (GNU's answers; the base before)

Seven cli_parity tests, run on GNU and on bin/r441c by hand first
(scratch/r442/p1/*.el, HOME a fresh directory, LC_ALL=C):

| test | GNU 30.2 | base (r441c) |
|---|---|---|
| sort, re-interned value< / identity | ((1 2 3) (void-function value<) (1 2 3) (void-function identity)) | ((1 2 3) (1 2 3) (1 2 3) (1 2 3)) |
| parse-partial-sexp, re-interned syntax-table | (2 10) | (2 2) |
| secure-hash, re-interned iv-auto | (32 (error "Invalid object argument" iv-auto)) | (32 "<a random digest>") |
| face attributes, re-interned unspecified | (t nil "red" t t t) | (t t "red" nil t t) |
| treesit pattern keywords re-interned | new ones print as symbols | new ones expand as the keywords |
| treesit load name override of an uninterned symbol | ((nil not-found t nil) (nil not-found nil t)) | ((nil not-found t nil) (nil not-found t nil)) |
| locale-info, re-interned items | new ones nil | new ones answered |

The override test reads only which library a failure names: the
candidate lists themselves differ (Emaxx's tree-sitter 0.26 adds ABI
15, and the paths are spelled with `~'), outside this round.

A re-interned `lambda' at eval's head (eval.c's EQ (funcar, Qlambda)):
already GNU's on the base ((1 (invalid-function ...) ...), S5a), so no
test is added for it; is_lambda_form's two comparisons become the key
all the same.

Not reachable from Lisp on this host: treesit-node-check and the
thing settings need a node, and no grammar is installed; the
detector's and the decoders' coding types cannot be a re-interned
symbol (define-coding-system-internal refuses one, round 438); the
display iterator's specs, the command loop's transient-mark-mode,
the echo area's mouse-movement, read_key_sequence's switch-frame and
the quit flag's kill-emacs need a live terminal; the layout cache's
table changes no answer.

A further test, committed before its fix: where-is-internal without
menus skips a map reached through a prefix in Vmouse_events
(keymap.c:2557-2563, Fmemq); after an unintern of `mode-line' GNU
gives (nil [mode-line 98] ([mode-line 97]) ([mode-line 98])), the base
(nil nil ...).  keymap.rs's mouse_event_p matched the host text with
eleven names (found by a wider grep than the brief's three forms:
`matches!(x.as_symbol_host_text(), Ok(..))').

### The conversions

- `eq_symbol_named' is deleted; each of its 21 callers is
  `value.is_key(K)' (EQ, following symbols-with-pos as the helper
  did).  layout_neutral_property (an Emaxx mechanism, the layout
  count; GNU has no such count) keeps its table as 21 keys and one
  name GNU's startup does not intern, `cursor-sensor-functions'
  (checked: intern-soft nil in `emacs -Q --batch'): it is compared as
  the brief says for a Lisp-level name, the symbol interned in the
  initial obarray under it (the name's bytes, then the `interned'
  field, which is find_initial's answer without the lookup; the bytes
  are compared only when every key has failed).
- In the same files the remaining `is_named' of the same names became
  the key: faces.rs's five `unspecified', frames.rs's one, and
  is_lambda_form's positioned `lambda'.
- locale-info: four keys, EQ (fns.c:3889-3931); a non-symbol answers
  nil as before.
- move_it.rs: handle_single_display_spec's and handle_display_spec's
  heads as bare keys (the host-text read never took a positioned
  symbol; nil and t are no spec in either).  The list keeps Emaxx's
  seven names; GNU's also has space-width and height (a difference of
  the base, recorded among the findings).
- coding/detect.rs: detect_coding's EQ (type, Qundecided), then the
  category, as coding.c:6538-6576.
- The decoders' kind dispatch (decoders.rs Decoder::new) is
  setup_coding_system's EQ chain in its order (iso-2022, charset,
  utf-8, utf-16, ccl, emacs-mule, shift-jis, big5; raw-text and
  undecided decode as raw text).  It made a String of the type's host
  text per conversion (coding_system_kind_name, deleted) and matched
  it; a coding with no attributes fell to its own name's text, which
  could only name a coding defined at startup (none is ever removed),
  so it decodes as raw text now.  tty.rs's keyboard decoding used the
  same String: raw-text and utf-8 are keys now.
- treesit: Ftreesit_pattern_expand's seven keywords and
  Ftreesit_node_check's six properties are bare keys (BASE_EQ); the
  thing settings are found by EQ of the language symbol and of THING
  (assq_no_quit), so the language travels as its symbol, not a String,
  through validate_predicate, node_matches and the traversal;
  require_treesit_language takes the language symbol and finds the
  override by EQ (treesit_find_override_name).  Its name text is still
  the host text until Part 2.  Kept as the base had it, and recorded:
  Emaxx searches every entry of the language in treesit-thing-settings
  where assq takes the first; the node-check error message is Emaxx's.
- keymap.rs mouse_event_p: Fmemq of the eleven symbols of
  Vmouse_events, EQ.
- The two test assertions of native_comp/runtime.rs compare the name's
  bytes (they found a face and a parameter interned by text; no key).
  The audit native_comp_fast_paths_are_audited_against_gnu_c reads
  only invoke_context_free_subr, invoke_subr and native_subr_address
  and the named test functions, none touched.

New keys, 35, every one checked with intern-soft on `emacs -Q --batch'
(scratch/r442/tools/keycheck.sh): codeset, days, font-lock-multiline,
iv-auto, jit-lock-defer-multiline, local-map, months, mouse-face,
mouse-movement, only, paper, point-entered, point-left, pointer,
syntax-multiline, unspecified, value<, :*, :+, :?, :anchor, :equal,
:match, :pred, extra, has-error, live, missing, named, outdated,
mouse-1 to mouse-5.  The other names compared were keys already.

### Library tests

The library tests of the families touched (treesit, coding, faces,
keymap, sort, locale, layout, the two native runtime tests; 433 run)
passed but three: coding_types_and_eol_types_are_their_symbols_not_their_names
and two primitive-contract tests whose `left' is GNU's own binary's
output.  All three are the locale: with LANG unset GNU 30.2 itself
decodes "\351" as iso-latin-1 without the `charset' property ("é"),
with LC_ALL=C or LANG=C.UTF-8 with it.  Rerun under LANG=C.UTF-8 on the
round's code, the three pass.

### Part 1 commits

cbcae27e Test: dispatch tables take their symbols, not a name interned since
36cec196 Test: where-is-internal skips the mouse prefixes by their symbols
59c6135a Text properties, faces, sort and locale-info compare with their symbols
e916240b Display specs, coding types, treesit and mouse events by their symbols

Found after Part 1 was committed, by a wider grep (`matches!' on
`as_symbol_host_text()'), and done before Part 2 as its own pair:
init-image-library's nine image types (image.c lookup_image_type, EQ
against each type's symbol; all nine keys already): GNU (t t t t)((t t
t t) (nil nil nil nil)), base ((t t t t) (t t t t)).
aff7a83f Test, b2b9312d the conversion.

Census after Part 1 (e916240b): host_text 206; the brief's three forms
2, 0 and 10 (the two `match' and ten `?' left are name readers, Part 2).

## Part 2 (S6)

### Tests first

| test | GNU 30.2 | base / Part 1 head |
|---|---|---|
| signal-process, uninterned `0' | 0 | (error "Undefined signal name 0^_5") |
| treesit-language-available-p, uninterned r442u: names libtree-sitter-r442u | (nil not-found t) | (nil not-found nil) |
| find-operation-coding-system, uninterned operation | ...`insert-file-contents' | ...`insert-file-contents^_5' |
| json-serialize, a key whose name was aset after intern | "x442key" | "r442key" (the host text) |
| messages, format-message, error-message-string, top-level report: uninterned, private, renamed | GNU's | the same (guard) |
| mapatoms count | (1 3 2 1) | the same (guard) |

Checked and the same on GNU and the base, so no test: define-key with
an uninterned `RET' (parse_modifiers interns the base, so the reader
sees the interned symbol), key-description of a list event with an
uninterned `control', single-key-description of one with `meta'.

### The API (types.rs)

- `with_name_bytes' made pub(crate) (SDATA of SYMBOL_NAME, read in
  place); `name_first_byte' (SREF (name, 0)); `with_name_str' (the
  name as text, `with_string_text''s read: in place for ASCII and
  valid UTF-8, a decoded copy for raw bytes; "" for a name that is no
  string, which GNU never has and only the test copier's placeholder
  is); `Value::as_symbol_object' (CHECK_SYMBOL then XSYMBOL, nil and t
  their builtin cells, whose names Fsymbol_name gives).
- `name_text' loses its host-text branch (a non-string name reads "").
- render_error_symbol, `Display for Value' and print_symbol's
  non-string case read the Lisp name.
- `Debug for SymbolName' prints the Lisp name, `#:' first for a
  symbol not interned in the initial obarray.
- `Ord': its one user is a test (types/symbols.rs, a BTreeSet of two
  same-named symbols of two editors), whose assertions may not be
  removed, so Ord stays as the plan's other form: the names' bytes,
  then the addresses.
- The mapatoms filter (standard_obarray_symbols) reads the `interned'
  field; known_symbol_names reads the Lisp name.

### The readers converted

Signal names (files_process.rs, SYMBOL_NAME); socket options
(files_process.rs and processes.rs, set_socket_option's strcmp); the
file-name coding's "-unix" suffix (system.rs, the name's bytes);
find-operation-coding-system's two messages; JSON object keys (the
name string itself is written, its own multibyteness, `:' skipped as
json.c's str[0]/str[1] test); the tree-sitter language's library and
function names (Fsymbol_name, treesit_load_language), the parser's
printed name and node-check's message; key descriptions (keys.rs's
single-key and list-event descriptions, parse_solitary_modifier's
names, parse_event_symbol_modifiers, event_symbol_name_modifiers no
longer strips a marker); keymap.rs's apply_modifiers base name and
silly_event_symbol_error (Fassoc of Fsymbol_name in exclude_keys) and
its message; a native subr's C name (comp.c SSDATA (SYMBOL_NAME));
completion.rs's obarray_symbol_matches; intern-soft's private obarray
lookup by name; defvaralias's four messages and make-local-variable's
and check_may_be_buffer_local's; value<'s symbol order (value_cmp's
string_cmp of the names; two symbols of one name stay neither less);
parse_image_spec's keyword names (strcmp of SSDATA (SYMBOL_NAME));
face lists' keyword test (xfaces.c *SDATA (SYMBOL_NAME (first)) ==
':', both copies, name_first_byte); describe-bindings' minor mode
names and its shadowing note; callint's `e' error and key echo text;
string-lessp's multibyteness of a symbol argument and
string-collate-lessp's name string (Fstring_collate_lessp's
SYMBOL_NAME); font.rs's symbol names.

Not converted, for S7 (by kind): the marker logic in intern and
lookups (types.rs, types/symbols.rs), the dump's key text and loader
(pdumper), the test copier (eval.rs), identity still carried as text
(eval/variables.rs's by-name tables, symbol_cells.rs's
clear_alias_by_name and edebug-entered, bindings.rs's alias walk,
misc.rs's is_localized_at_startup_in_gnu, loader.rs's
logical_function_binding by name, eval/core.rs's backtrace-eval
names, ert.rs's test names, dump_roots.rs), the evaluator's byte-code
`&' prefilter (vm.rs, core.rs), the native backend's two names
(backend.rs: `scratch', `comp-mvar', comp.c symbols not interned at
GNU's startup), Emaxx-internal markers (completion.rs `:closure-'),
the native subr table's names (abi.rs), print.rs's
call_function_value name and the remaining `is_named' (48 outside
tests).  The host_text grep also counts eleven lines that are not
symbols' (PrintOutput::host_text in print.rs, seven; a local named
host_text in gnutls.rs, four).

### Part 2 commits

edacc666 Test: names are read from uninterned and renamed symbols as SYMBOL_NAME
9ccb34b5 A symbol's name is read from SYMBOL_NAME, its Lisp string
1a5e8c7b Names of signals, languages, keys and JSON keys are SYMBOL_NAME's

### Census at the head (1a5e8c7b)

host_text: 227 at the base, 206 after Part 1, 156 at the head (145
about symbols: the grep's other eleven are PrintOutput::host_text and
a gnutls local).  The brief's three forms: `match ... host_text()' 4
to 0, `symbol_host_text() == Some(..)' 4 to 0, `as_symbol_host_text()?'
15 to 0.  visible_symbol_name (with is_visible_symbol_name): 40 to 21,
the 21 being the marker logic (types.rs, types/symbols.rs), its own
tests in types.rs, the dump (pdumper context and load) and the test
copier: S7's.  `is_named' outside tests: 48 (see "not converted").
eq_symbol_named: deleted.

### Checks

- cli_parity, all of it, on the head under LANG=C.UTF-8: 262 passed,
  0 failed (1,147 s).  The round's fifteen tests also under
  EMAXX_GC_VERIFY=1: all pass.  The fifteen on the base / before their
  fix: thirteen fail as recorded above, the two guards pass.
- The round audit (tools/round_audit.py --base a3b89061): no hard
  finding; 1,271 changed lines, tests +15, assertions +17/-2.  Listed:
  R8, two assertions changed in meaning-preserving form (reader.rs's
  `#:a' and native runtime's retained symbol read `name_text()' where
  they read the visible part of the host text); R5, the decoders'
  comment on koi8-r, moved with its arm; R2, three reads of an absent
  value: locale-info's empty codeset (the base's line, re-indented),
  treesit-language-abi-version's absent argument read as nil (as the
  base), and name_text's "" for a name that is no string (GNU has
  none; the test copier's placeholder is the only one).

## Measuring

probes.sh on the first head (1a5e8c7b, bin/r442) against bin/r441c
(m2/probes/r441c.txt, the base's file): four probes over the
condition.  Traced by function (fn.py) and fixed in 8d11d1fd:

- killall +126.2: check_may_be_buffer_local +144 self a unit, -18 in
  its caller.  The error's `name_text()' String lived in the
  function's frame, whose prologue and drop glue ran on every call
  (20 a unit), though the copy is made only on the error path.  The
  error is now made in a #[cold] #[inline(never)] helper.
- callint +7,056 (+7,384.7 by fn.py, min env): decode_bytes +2,330,
  Value::as_string +1,610, alloc +874, dealloc +525, memcpy +525
  (each name_text a decoded String, where the host text was read in
  place: apply_modifiers' base name per event, silly_event_symbol_error,
  the list event modifiers, the key echo), as_symbol_object +700,
  apply_modifiers +525; and the layout count: eq_symbol_named's
  -2,265 moved into its inlined callers, note_layout_properties
  +1,174 and activate_minibuffer_with_history +2,500 (21 `is_key's,
  each a thread-local read and a closure, inlined at every insertion
  of a propertized text).  Fixed: the readers take the name in place
  (with_name_str), apply_modifiers reads it only on a cache miss, and
  layout_neutral_property reads the key slots once
  (SymbolKey::position_in, as coding_type_name does) after taking the
  bare symbol as EQ does.
- callint-p +5.8: the same readers.
- mapcar-bc +10.4: by function in two environments, -8.5 (min) and
  -2.1 (1000), no function of the binary rising (malloc's +1.1 and the
  image loader's hash map -2.5 move between runs): layout.

After the fix (bin/r442b = 8d11d1fd, by unit.py): killall 34,810.6,
callint-p 17,311.9, callint 1,152,226.3, mapcar-bc 33,904.0 (the
by-function runs above).

### The probe table (probes.sh, instructions a unit; bin/r441c from m2/probes/r441c.txt, bin/r442b = 8d11d1fd from m2/probes/r442b.txt)

| probe | base r441c | head r442b | difference |
|---|---|---|---|
| native-funcall | 427.2 | 427.1 | -0.1 |
| native-apply | 427.2 | 427.1 | -0.1 |
| native-mapcar | 3,241.0 | 3,240.6 | -0.4 |
| mapcar-bc | 33,890.6 | 33,886.3 | -4.3 |
| interp-ignore | 3,055.2 | 3,055.4 | +0.2 |
| lex-rec | 46,548.4 | 46,521.1 | -27.3 |
| dyn-rec | 29,794.7 | 29,795.0 | +0.3 |
| apply-11 | 1,271.7 | 1,271.7 | 0 |
| callint | 1,153,253.0 | 1,152,358.2 | -894.8 |
| callint-p | 17,320.9 | 17,308.0 | -12.9 |
| string-match | 2,577.6 | 2,577.6 | 0 |
| killall | 35,042.9 | 34,809.4 | -233.5 |
| replace-match | 31,705.8 | 31,703.7 | -2.1 |
| upcase-unibyte | 7,992.4 | 7,991.9 | -0.5 |
| startup (total) | 121,090,462 | 121,023,910 | -66,552 |

Every probe within the condition, startup lower.  The paths the round
changed, measured the same way (scratch/r442/xprobes/*.el, both
binaries): decode-coding-string of a Latin-1 string 38,037.6 to
37,987.8 (the decoder's type no longer copied into a String per
conversion) and of a UTF-8 one 22,613.6 to 22,522.6; json-serialize of
a three-key plist 8,648.2 to 8,233.1 (the key's name string written as
it is); two put-text-property calls (`invisible' and `face') 12,375.0
to 11,339.5 (the layout count's table read from the key slots);
key-description of [C-M-f5 down-mouse-1] 15,157.4 to 15,152.0.

### Final checks (8d11d1fd)

cargo fmt --check clean; clippy --all-targets --all-features -D
warnings clean (on 1a5e8c7b and on 8d11d1fd); the round audit, no hard
finding, 1,333 changed lines, tests +15/-0, assertions +17/-2 (the R8,
R5 and R2 items as above).  cli_parity: all 262 on 1a5e8c7b; on
8d11d1fd the 32 of the round's families under LC_ALL=C, the
where-is and messages tests under EMAXX_GC_VERIFY=1; library tests of
keymaps, key descriptions, the layout count, make-local-variable and
kill-all, 96, all pass.  Library tests are locale-sensitive: three
coding tests need a C or UTF-8 locale (the charset property), the
messages' quotes need LC_ALL=C; each passes under LC_ALL=C.

## Status (end of round)

Done: Part 1 (S5e) and Part 2 (S6), in ten commits, pushed to
wip/r442:

cbcae27e Test: dispatch tables take their symbols, not a name interned since
36cec196 Test: where-is-internal skips the mouse prefixes by their symbols
59c6135a Text properties, faces, sort and locale-info compare with their symbols
e916240b Display specs, coding types, treesit and mouse events by their symbols
edacc666 Test: names are read from uninterned and renamed symbols as SYMBOL_NAME
aff7a83f Test: init-image-library takes an image type by its symbol
b2b9312d image.c: lookup_image_type compares TYPE with each type's symbol
9ccb34b5 A symbol's name is read from SYMBOL_NAME, its Lisp string
1a5e8c7b Names of signals, languages, keys and JSON keys are SYMBOL_NAME's
8d11d1fd Hot name reads copy nothing, and the layout count reads the key slots

Left for S7, in order: the host text itself (156 grep lines, 145 about
symbols) with the marker logic, the dump's key text and the test
copier; the identity still carried as text listed under "not
converted"; the 48 remaining `is_named' outside tests (vm.rs's
backtrace-eval name, reader.rs, hooks_overlays.rs, pdumper's nil/t,
lists.rs's focus-in, misc.rs's initial-window-system and macro,
print.rs's end-of-file, interactive.rs's declare, print/object.rs's
eql, file_io.rs's table, decoders.rs's ascii charset, eval.rs's
process kinds and no-conversion/undecided, types.rs's quote/function
and error kinds in Display for LispError, variables.rs, ert.rs,
core.rs's backtrace-eval); numeric_time.rs's special-form arity by
name and backend.rs's two comp.c names.

## Found, not this round's (one line each)

- handle_display_spec's simple specs in move_it.rs lack GNU's
  `space-width' and `height' (xdisp.c), before the round as after.
- treesit-node-check's unknown-property error is Emaxx's text ("invalid
  Tree-sitter node property: ..."); GNU signals "Expecting `named',
  `missing', `extra', `outdated', `has-error', or `live', but got".
- The thing settings search every entry of the language where
  treesit_traverse_get_predicate's assq takes the first.
- treesit-language-available-p's failure lists differ from GNU's in
  their candidates (ABI 15, the order of the .so suffix, `~' for the
  home directory).
- The tree-sitter language cache (Emaxx's; GNU dlopens each time) is
  keyed by the language's name, so a symbol of an overridden name can
  get another symbol's grammar.
- func-arity takes a special form's arity by its symbol's name
  (numeric_time.rs), so a re-interned `if' answers where GNU signals
  void-function.

## Round 443 fix

Brief: briefs/r443-fix.txt (the review m2/r443-review.md, findings F1,
F2 and F4).  Branch wip/r442 at 1f8ac00c (the ten symbols commits and
the merge of round 442's 8f1e4b8c); scratch /home/user/emaxx-work/
scratch/r443/ (el/ the programs, out/ their outputs on GNU, r441c,
a25fix2 and the head, run.sh; tools/census.py, tokey.py, table.py).

### Item 1 (F1): the census

**The names.**  Every name a comparison of which the round
(a3b89061..8d11d1fd) turned from its text into a key: the names in the
diff's added key compares whose removed lines compared the text
(`eq_symbol_named', `is_named', `host_text' matches), 85 names:
the layout count's 21 (fontified, face, font-lock-face,
font-lock-multiline, jit-lock-defer-multiline, syntax-table,
syntax-multiline, mouse-face, help-echo, pointer, keymap, local-map,
rear-nonsticky, front-sticky, read-only, field, point-entered,
point-left, modification-hooks, insert-in-front-hooks,
insert-behind-hooks), lambda, the ten coding types (iso-2022,
shift-jis, big5, emacs-mule, ccl, charset, utf-8, utf-16, undecided,
raw-text), codeset, days, months, paper, unspecified, the nine image
types, the seven treesit keywords and six node properties, identity,
only, mouse-movement, kill-emacs, switch-frame, the eleven mouse
event prefixes (menu-bar, tab-bar, tool-bar, tab-line, header-line,
mode-line, mouse-1..5), the seven display specs (image, space, slice,
when, raise, left-fringe, right-fringe), iv-auto, value< and
void-variable.  `unix', `normal' and `:ignore-defface' appear in
added key lines but were keys already in those lines (not the round's).
The list is scratch/r443/A_names.txt.

Some of the 85 were also compared as keys by earlier stages: identity
(lists.rs:801, mapcar's fast path) and kill-emacs (core.rs:2018,
process_quit_flag, S5a) among them, which the brief names as this
round's; so a name is this round's when the round turned one of its
comparisons into a key, whatever earlier stages did with its others.
"Names compared as keys by earlier stages" are then the names outside
the 85 that the base already compared as keys: counted below as found.

**The constructions.**  tools/census.py lists, outside test code
(`#[cfg(test)]' items and the test modules' files), the four forms
`Value::symbol("..")', `Value::Symbol("..".into())', `intern_str("..")'
and `SymbolName::from("..")', and the two that are the same thing,
`PropertyName::symbol("..")' and `SymbolName::intern(..)'.  92 sites
of 31 names (none of the other 54).  A second pass
(tools/other_forms.py) lists every other line holding one of the 85
names as a literal (98 lines), each read: those that make the symbol
from the literal elsewhere are converted below; the rest are no
construction of a stored value (calls by name, startup tables,
lookups by name, the key-derived encoder names, primitive dispatch by
name, messages).

**Decision.**  Where GNU's corresponding code stores Qfoo, the key's
symbol (`Value::Symbol(cached_symbol!("..").symbol())', which is
`key.with(|s| Value::Symbol(*s))'); where GNU's code takes the name
from intern or Lisp, it stays.  Of the 92: 91 key, 1 stays
(eval.rs:8445 `big5_coding_system', GNU's Vbig5_coding_system is the
name a big5-type coding system is defined with, coding.c:11409, Qnil
at start, :11766; not Qbig5).

| name | site (1f8ac00c) | GNU's line | decision |
|---|---|---|---|
| big5 | lisp/eval.rs:8445 | coding.c:11409/11766 Vbig5_coding_system = name (Qnil at start) | stays (GNU: the defined name) (b) |
| charset | lisp/primitives/coding.rs:3876 | coding.c:7278 produce_charset (Qcharset) | key (b) |
| charset | lisp/primitives/dispatch/search_coding.rs:1317 | coding.c:7278 produce_charset (Qcharset) | key (b) |
| charset | lisp/primitives/hash_insert.rs:987 | coding.c:7278 produce_charset (Qcharset) | key (b) |
| charset | lisp/primitives/print.rs:429 | print.c:1511/1560 (EQ (XCAR (val), Qcharset)) | key (b) |
| face | lisp/eval.rs:4640 | xfaces.c:3001 ASET (global_lface, 0, Qface) | key (b) |
| face | lisp/eval.rs:4655 | xfaces.c:3014 ASET (lface, 0, Qface) | key (b) |
| face | lisp/primitives/dispatch/display/mode_line.rs:2012 | xdisp.c:28248 list2 (Qface, face) | key (b) |
| face | lisp/primitives/dispatch/display/mode_line.rs:825 | xdisp.c:28094 store_mode_line_string | key (b) |
| face | lisp/primitives/interactive.rs:1526 | callint.c:486 (Qface, Qminibuffer_prompt) | key (b) |
| face | lisp/primitives/interactive.rs:1606 | callint.c:538/569 (Qface, Qminibuffer_prompt) | key (b) |
| face | lisp/primitives/interactive/echo.rs:103 | keyboard.c:541 list2 (Qface, Qhelp_key_binding) | key (b) |
| face | lisp/primitives/textprop.rs:1368 | textprop.c:1367 add_face_text_property | key (b) |
| face | tty.rs:10027 | xfaces.c:7031 face_at_string_position (Qface) | key (b) |
| font-lock-face | lisp/primitives/values.rs:2439 | keymap.c:3464 fontify_key_properties (Qfont_lock_face) | key (b) |
| gif | lisp/eval.rs:244 | image.c:13041 add_image_type (Qgif) | key (b) |
| header-line | lisp/primitives/dispatch/display.rs:6371 | window.c:1594 return Qheader_line | key (b) |
| header-line | tty.rs:9945 | xfaces.c:5877 lookup_basic_face (Qheader_line) | key (b) |
| help-echo | lisp/eval.rs:8998 | keyboard.c:12789 init_while_no_input_ignore_events | key (b) |
| identity | lisp/primitives/completion.rs:1312 | minibuf.c:2198 internal-complete-buffer | key (a) |
| identity | lisp/primitives/interactive/command_loop.rs:522 | keyboard.c:1611 command_loop_1 | key (a) |
| jpeg | lisp/eval.rs:246 | image.c:13031 add_image_type (Qjpeg) | key (b) |
| keymap | lisp/primitives/interactive/key_sequence.rs:146 | keyboard.c:10200 Fcons (Qkeymap, ..) | key (b) |
| keymap | lisp/primitives/keys.rs:669 | keymap.c:992 copy_keymap list1 (Qkeymap) | key (b) |
| keymap | lisp/primitives/values.rs:2710 | keymap.c:1726ff Fcurrent_active_maps (Qkeymap) | key (b) |
| kill-emacs | lisp/primitives/interactive/kbd_input.rs:548 | keyboard.c:12039 handle_interrupt_signal | key (a) |
| lambda | lisp/eval/core.rs:1791 | eval.c:3091 do_debug_on_call (Qlambda, ..) | key (b) |
| lambda | lisp/primitives/completion.rs:1145 | minibuf.c:2140 Ftest_completion | key (b) |
| lambda | lisp/primitives/completion.rs:1663 | minibuf.c:761 read_minibuf | key (b) |
| lambda | lisp/primitives/dispatch/display.rs:3363 | window.c:3622 Fwindow_list (frame, Qlambda, Qnil) | key (b) |
| lambda | lisp/primitives/file_io.rs:1254 | callproc.c:1048 create_temp_file's write_region | key (b) |
| lambda | lisp/primitives/file_io.rs:3477 | fileio.c:6147 auto_save_1 | key (b) |
| lambda | lisp/primitives/interactive.rs:1552 | callint.c:510 read_file_name (.., Qlambda, ..) | key (b) |
| lambda | lisp/primitives/interactive.rs:1558 | callint.c:515 read_file_name (Qnil, Qlambda, ..) | key (b) |
| local-map | lisp/primitives/values.rs:2701 | keymap.c:1726 Fcurrent_active_maps (Qlocal_map) | key (b) |
| menu-bar | lisp/primitives/dispatch/misc_keymaps.rs:62 | keymap.c:1331 EQ (AREF (key, 0), Qmenu_bar) | key (b) |
| mode-line | lisp/primitives/dispatch/display.rs:6374 | window.c:1588 return Qmode_line | key (b) |
| pbm | lisp/eval.rs:249 | image.c:13017 add_image_type (Qpbm) | key (b) |
| png | lisp/eval.rs:243 | image.c:13046 add_image_type (Qpng) | key (b) |
| raw-text | lisp/primitives/coding.rs:3369 | coding.c:9217 list2 (Qraw_text, Qno_conversion) | key (b) |
| raw-text | lisp/primitives/dispatch/files_process.rs:3245 | callproc.c:1026 create_temp_file | key (b) |
| raw-text | lisp/primitives/file_io.rs:984 | coding.c:5975 coding_inherit_eol_type | key (b) |
| raw-text | lisp/primitives/print.rs:1666 | fns.c:6147 extract_data_from_object | key (b) |
| raw-text | lisp/primitives/print.rs:1762 | fns.c:6233 extract_data_from_object | key (b) |
| raw-text | lisp/primitives/print.rs:1782 | fns.c:6139 extract_data_from_object | key (b) |
| raw-text | lisp/primitives/processes.rs:3738 | coding.c:5938 raw_text_coding_system | key (b) |
| raw-text | lisp/primitives/processes.rs:845 | callproc.c:423 call_process | key (b) |
| read-only | lisp/eval.rs:9503 | minibuf.c:2501 Vminibuffer_prompt_properties | key (b) |
| svg | lisp/eval.rs:241 | image.c:13067 add_image_type (Qsvg) | key (b) |
| switch-frame | lisp/eval/terminal.rs:1505 | keyboard.c:7153 make_lispy_switch_frame | key (b) |
| switch-frame | lisp/primitives/interactive/key_sequence.rs:900 | keyboard.c:7153 make_lispy_switch_frame | key (b) |
| switch-frame | tty.rs:944 | keyboard.c:7153 make_lispy_switch_frame | key (b) |
| syntax-table | lisp/eval.rs:9439 | textprop.c:2429 Vtext_property_default_nonsticky | key (b) |
| syntax-table | lisp/eval/bootstrap.rs:79 | syntax.c:3660 Fmake_char_table (Qsyntax_table, ..) | key (b) |
| syntax-table | lisp/primitives/syntax_scan.rs:3361 | syntax.c:3626 Fparse_partial_sexp | key (b) |
| tab-line | lisp/primitives/dispatch/display.rs:6368 | window.c:1597 return Qtab_line | key (b) |
| tab-line | tty.rs:9887 | xfaces.c:5892 lookup_basic_face (Qtab_line) | key (b) |
| tiff | lisp/eval.rs:245 | image.c:13036 add_image_type (Qtiff) | key (b) |
| undecided | lisp/primitives/file_io.rs:2552 | fileio.c:4369 Finsert_file_contents | key (b) |
| undecided | lisp/primitives/processes.rs:3530 | coding.c:5674 setup_coding_system | key (b) |
| undecided | lisp/primitives/processes.rs:3739 | coding.c:5674 setup_coding_system | key (b) |
| undecided | lisp/primitives/processes.rs:710 | coding.c:5674 setup_coding_system | key (b) |
| undecided | lisp/primitives/processes.rs:857 | coding.c:5674 setup_coding_system | key (b) |
| unspecified | lisp/eval.rs:4641 | xfaces.c:3000 make_vector (.., Qunspecified) | key (a) |
| unspecified | lisp/eval.rs:4654 | xfaces.c:3013 (realize_default_face's lface) | key (a) |
| unspecified | lisp/eval/faces.rs:255 | xfaces.c:3006/3019 internal-make-lisp-face | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1066 | xfaces.c:3157ff old_value = LFACE_x (lface) | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1248 | xfaces.c:3953 face_boolean_x_resource_value | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1269 | xfaces.c:3972 internal-set-lisp-face-attribute-from-resource | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1578 | xfaces.c:4220 internal-get-lisp-face-attribute | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1614 | xfaces.c:4273 internal-merge-in-global-face | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:1715 | xfaces.c:5287 face-attributes-as-vector | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:2050 | xfaces.c:5688 (attrs[i] = Qunspecified) | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:301 | xfaces.c:2139 get_lface_attributes (remap) | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:367 | xfaces.c:2444 merge_named_face's from[] (filled from the lface) | key (a) |
| unspecified | lisp/primitives/dispatch/faces.rs:842 | xfaces.c:3143 HANDLE_INVALID_NIL_VALUE | key (a) |
| unspecified | lisp/primitives/dispatch/frames.rs:551 | xfaces.c:3821 update_face_from_frame_parameter | key (a) |
| utf-8 | lisp/sqlite.rs:491 | sqlite.c:442 code_convert_string_norecord (.., Qutf_8, ..) | key (b) |
| void-variable | lisp/bytecode/vm.rs:3783 | bytecode.c varref -> data.c:1625 | key (a) |
| void-variable | lisp/eval.rs:10208 | data.c:1625 xsignal1 (Qvoid_variable, ..) | key (a) |
| void-variable | lisp/eval/bindings.rs:796 | eval.c eval_sub -> data.c:1625 | key (a) |
| void-variable | lisp/eval/bindings.rs:830 | data.c:1625 Fsymbol_value | key (a) |
| void-variable | lisp/native_comp/runtime.rs:5781 | data.c:1625 Fsymbol_value | key (a) |
| void-variable | lisp/primitives/dispatch/buffer_meta.rs:713 | buffer.c:1333 Fbuffer_local_value | key (a) |
| void-variable | lisp/primitives/dispatch/buffer_meta.rs:739 | buffer.c:1333 Fbuffer_local_value | key (a) |
| void-variable | lisp/primitives/dispatch/display.rs:3388 | buffer.c:1333 (run_window_change_functions' Fbuffer_local_value) | key (a) |
| void-variable | lisp/primitives/dispatch/misc.rs:2500 | data.c:1625 Fsymbol_value | key (a) |
| void-variable | lisp/primitives/dispatch/misc.rs:970 | data.c:1997 Fdefault_value | key (a) |
| void-variable | lisp/primitives/dispatch/misc.rs:983 | eval.c:781 Fdefault_toplevel_value | key (a) |
| webp | lisp/eval.rs:242 | image.c:13055 add_image_type (Qwebp) | key (b) |
| xbm | lisp/eval.rs:248 | image.c:13020 add_image_type (Qxbm) | key (b) |
| xpm | lisp/eval.rs:247 | image.c:13026 add_image_type (Qxpm) | key (b) |

(a) = commit 299e5648 (unspecified, identity, kill-emacs,
void-variable), (b) = commit 466a43cd.  Startup sites (eval.rs's
image-types, while-no-input-ignore-events,
text-property-default-nonsticky, minibuffer-prompt-properties, the
lface vectors of the default face; bootstrap.rs's syntax table) made
the initial symbol already, the key's own; they are converted as GNU
writes them, with no change Lisp can see.  `normal' (eval.rs:4660,
next to two converted lines) and `no-conversion' (coding.rs:3369, in
one list with raw-text), `minibuffer-prompt' and `help-key-binding'
beside converted `face's are not census names and stay.

Other forms, converted (b): completion.rs:1731 read_minibuf's
front-sticky, rear-nonsticky and field stamps (`Value::symbol(name)'
over a table of names; minibuf.c:850-854) as keys;
keymap.rs:1003 and values.rs:1499 a keymap's char-table purpose
(`make_char_table(Some("keymap".into()))'; keymap.c:899, :108) through
make_char_table_for_purpose with the key; values.rs's get_local_map
(intervals.c:2178) takes the property's symbol, a key, as GNU's TYPE,
and compares it with Qkeymap by EQ, its eight callers (values.rs:1954,
1985, 2669, 2670, 2678, 2679, menu.rs:555, 562; keyboard.c:8506/8513,
keymap.c:1708/1710/1726) passing Qkeymap or Qlocal_map;
`"undecided".coding_symbol()' (coding.rs:2965, setup_coding_system's
nil, coding.c:5674; detect.rs:1428, coding.c:8718) and
`"raw-text".coding_symbol()' (detect.rs:1851, coding.c:6710) as
keys; frames.rs's BASIC_FACES, realize_basic_faces' eighteen faces
by name (tool-bar, header-line, tab-bar, tab-line among them;
xfaces.c:5873-5892 realize_named_face (f, Qmode_line_active, ..)), a
table of keys: its other nine names join KEY_NAMES (child-frame-border,
internal-border, menu, mode-line-active, mode-line-inactive,
vertical-border, window-divider, window-divider-first-pixel,
window-divider-last-pixel; all xfaces.c DEFSYMs, keycheck.sh: each
interned by `emacs -Q --batch').

Other forms, not converted (found, S8's): calls by name of
`kill-emacs' (tty.rs:15775, interactive.rs:555 and :1834,
command_loop.rs:174, kbd_input.rs:1065, misc.rs:565, display.rs:5297,
core.rs:2019; GNU calls Fkill_emacs); startup tables through helpers
taking names (eval.rs:662-663 void-variable's conditions, :1166-1175
the event kinds of mouse-movement and switch-frame, :8630-8631 the
char-table extra slots of syntax-table and keymap, :9048 and
bootstrap.rs's coding names, eval/faces.rs:37 `default''s face
property), each the initial symbol; lookups by name
(coding.rs:3800 coding_system_canonical_name("undecided"),
decoders.rs:1654 charset_info (.., "big5")); text compares left for
S7 (eval.rs:8613 is_named("undecided"), hooks_overlays.rs:125
is_named("lambda"), terminal.rs:1477 the coding's host text).

Not reachable by a test without a signal or a terminal, converted with
their names' other stores: kbd_input.rs:548 (quit-flag kill-emacs on a
SIGINT with no tty; GNU keyboard.c:12039, handle_interrupt_signal,
which 299e5648's message calls handle_interrupt), the three
switch-frame events (tty.rs:944, key_sequence.rs:900,
terminal.rs:1505), the tty's tab-line, header-line and menu faces
(tty.rs:9887, 9945, 10027), display.rs:3388's buffer-local hook and
native code's void-variable (runtime.rs:5781).

**Found, earlier stages' names (S8).**  Names outside the 85 compared
as keys at the base (a key use of the name in a compare form:
is_key, is, position_in, type_is, has_purpose, plist_get, textget,
EQ, PropertyName::key, tmem): 213.  Constructions by text of them at
the head, outside tests, by the same census: 177, of 60 names (error
42, file-error 11, default 11, display 7, user-error 6, many 6,
internal-default-process-filter 5, write-region 4, wall 4, quit 4,
interactive 4, ...; scratch/r443/earlier_text.txt).  Not touched.

### Tests (GNU's answers; r441c = the symbols round's base, a25fix2 =
round 442's release, pre-fix = the branch before each fix)

| test | GNU 30.2 | r441c / a25fix2 | pre-fix head |
|---|---|---|---|
| a face made after unintern (face2.el + face-attributes-as-vector) | (t t "red" t t) | (nil t "red" t nil) | (nil nil unspecified nil nil) |
| transient-mark-mode only, by execute-kbd-macro in batch | ((("only" nil) ("only" nil) ("identity" t) ("nil" nil) ("nil" nil)) nil nil) | (.. ("identity" nil) ("nil" nil) ("nil" nil)) nil nil) | (.. ("identity" nil) ("identity" nil) ("identity" nil)) identity nil) |
| void-variable from symbol-value, eval, default-value, default-toplevel-value, buffer-local-value, byte-code varref | six (t "Symbol's value as variable is void: r443-unbound") | "peculiar error: r443-unbound", exit 255 | the same |
| stores: ppss comment style, decoded charset property, raw-text among find-coding-systems-region-internal's, copy-keymap's head, test-completion's action | t t t t t | nil nil nil nil nil | the same |
| lookup-image-map with rect, circle, poly old / re-interned / uninterned | old found, the others nil | the re-interned found | the same |
| json-serialize of keys "\351", eight-bit, renamed to a raw byte | (wrong-type-argument json-value-p t nil (233) t) .. (string datum, eq to the name) | no error, invalid bytes written | (wrong-type-argument json-value-p nil nil nil nil) (the symbol) |

execute-kbd-macro runs command_loop_1's end of command in batch on
both, so the transient-mark-mode test needs no pty.  Each test failed
on the build before its fix and passes after it, plain and under
EMAXX_GC_VERIFY=1.

### Item 2 (F2)

display.rs image_hot_spot_contains: the area's car compared with
cached_symbol!("rect"), ("circle"), ("poly") by is_key (EQ), in
on_hot_spot_p's order (xdisp.c:35290, 35311, 35328); the arms' bodies
unchanged.  rect, circle and poly join KEY_NAMES (xdisp.c:37373-37375
DEFSYMs; interned by `emacs -Q --batch').

### Item 3 (F4)

json.rs json_out_object: the error's datum is the name string
SYMBOL_NAME (key) (`key_str'), the string written, as json.c:455-459's
json_out_string (jo, key_str, skip) and string_not_unicode (str).

### Commits (pushed to wip/r442)

b484af78 Test: faces, the mark's mode and void-variable keep their symbols
299e5648 Faces, the mark's mode, the quit flag and void-variable store keys
01f8f18b Test: values the C code stores are its symbols after an unintern
466a43cd The census: the round's other names are stored as their symbols
86f70fd1 Test: lookup-image-map takes a hot spot's shape by its symbol
7cd45f31 xdisp.c: on_hot_spot_p tests the shape with EQ against its symbols
6e4e9673 Test: json-serialize signals a key's name that is not Unicode
56dea4a7 json.c: a key that is not Unicode signals with SYMBOL_NAME (key)

New keys: 12 (the nine basic faces, rect, circle, poly), each a GNU
DEFSYM and interned by `emacs -Q --batch' (keycheck.sh).  Array fills
of `unspecified' read the key once ([x; N], vec![x; N], a hoisted
value in eval/faces.rs's loop), as make_vector reads Qunspecified once.

### Checks (56dea4a7)

- cargo fmt --check clean; clippy --all-targets --all-features -D
  warnings clean (on 466a43cd's tree and on the head).
- tools/round_audit.py --base 8f1e4b8c: 0 hard; R8 2, R5 1, R2 3, the
  round's own items as the review listed them (none from these
  commits); 2,049 changed lines, tests +21/-0, assertions +23/-2.
- cli_parity, all of it, gate profile, LANG=C LC_ALL=C, two test
  threads: 271 passed, 0 failed (1,152 s).  The six new tests plain and
  under EMAXX_GC_VERIFY=1: all pass; each failed before its fix.

### Measuring (release 56dea4a7, bin/r443; base bin/a25fix2)

probes.sh, instructions a unit (m2/probes/a25fix2.txt, m2/probes/r443.txt):

| probe | a25fix2 | r443 | difference |
|---|---|---|---|
| native-funcall | 427.1 | 427.1 | 0 |
| native-apply | 427.2 | 427.2 | 0 |
| native-mapcar | 3,240.5 | 3,240.6 | +0.1 |
| mapcar-bc | 33,892.1 | 33,896.3 | +4.2 |
| interp-ignore | 3,055.3 | 3,055.4 | +0.1 |
| lex-rec | 46,484.9 | 46,499.2 | +14.3 |
| dyn-rec | 29,794.9 | 29,795.2 | +0.3 |
| apply-11 | 1,271.7 | 1,271.7 | 0 |
| callint | 1,153,077.0 | 1,146,838.2 | -6,238.8 |
| callint-p | 17,320.9 | 17,326.1 | +5.2 |
| string-match | 2,577.6 | 2,581.6 | +4.0 |
| killall | 35,042.9 | 34,794.1 | -248.8 |
| replace-match | 31,704.2 | 31,698.8 | -5.4 |
| upcase-unibyte | 7,992.4 | 7,990.8 | -1.6 |
| startup (total) | 121,090,922 | 120,976,180 | -114,742 (directories of 7 and 4 characters) |

Directories of one name length: the release copied to bin/r443cmp
(7 characters, as bin/a25fix2), and the merge 1f8ac00c built to
bin/r443mrg (7) to tell the merge's share from these commits'
(scratch/r443/measure.txt).  unit.py, the same working directories'
lengths:

| probe | a25fix2 | merge 1f8ac00c | r443 |
|---|---|---|---|
| mapcar-bc | 33,897.4 | 33,892.1 | 33,904.3 |
| lex-rec | 46,472.7 | 46,484.7 | 46,485.4 |
| callint-p | 17,305.6 | 17,304.0 | 17,311.3 |
| string-match | 2,577.6 | | 2,577.7 |

Startup, two runs each: minimal environment 121,096,958 and
121,100,114 (a25fix2) against 120,972,957 and 120,973,505 (r443);
with PAD of 1,000 bytes 121,100,742 and 121,102,407 against
120,992,189 and 120,992,998.  Lower by about 110k-125k.

string-match's +4.0 is the directory's length (+0.1 in equal ones).
The three others, by function (fn.py, PAD min and 1000):

- mapcar-bc, a25fix2 to r443 +5.7 and +7.1; the merge to r443 +1.1 and
  +8.1.  The functions that move are the host hash maps' insert (its
  RandomState seed: -5.0 to 2.4 and -5.6 to -0.5 a unit, negative
  costs a unit being run-to-run noise), pdumper_load (-3.1 and +3.0,
  -1.5 and +2.0), num_bigint's rem and register_block (-1.8 in all
  four); exec_byte_code, mapcar and the VM's helpers do not appear.
  Layout and the seeds.
- lex-rec, a25fix2 to r443 +61.2 and +42.1 (fn.py's working
  directories; +12.7 by unit.py): collect_below_stack_top +26.7 and
  +20.6, mem_find +23.8 and +16.6, mark_stack, live_small_vector_holding
  and mark +2 to +3 each, all the collector's conservative scan of the
  stack; cons_binding +0.5 and -1.5, no evaluator function rises.  The
  merge reads 46,484.7 and r443 46,485.4: the rise is the merge's, not
  these commits' (none of which is on the lexical recursion's path:
  lookup_positioned_symbol is out of line, the other void-variable
  stores are error paths of global lookups).
- callint-p, a25fix2 to r443 +5.8 and +5.5: memcmp +8.0 in both,
  parse_interactive_string -2.0, collect_below_stack_top +1.0,
  trace_pending -1.1.  memcmp's callers (callgrind --tree=caller, 2,000
  and 6,000 units, both binaries): SymbolName::find_interned, 15.0
  calls a unit in both, 292.9 to 303.0 in its memcmp a unit (the
  address cache's hit check, `host_text() == text', and its misses'
  bucket walks); construct and name_facts the same.  The merge to r443:
  +7.5 and -3.5, memcmp +8.0 and -4.0 (the merge's memcmp reads 310.0
  in one environment and 322.0 in the other, r443's 318 in both): the
  address cache's direct-mapped slots, keyed by each literal's address,
  collide as each binary's and environment's addresses fall, round
  441's account.  No function of the binary rises.
- mark_names +0.7 (lex-rec) and +0.4 (callint-p) a unit: the collector
  walking the twelve new key slots, as GNU's visits each builtin symbol.

callint (the minibuffer read, condition 50) is 6,238.8 lower; killall
248.8 lower; startup lower.  The condition holds: every probe dearer by
more than 2 is shown by function, in two environments, to be layout
(the stack scan, the address cache's collisions, the hash seeds), the
lex-rec rise being the merge's own.

### Found, not this round's (one line each)

- 177 constructions by text (the census's forms, outside tests) of 60
  names that earlier stages compare as keys (213 such names outside the
  census's 85): S8's (scratch/r443/earlier_text.txt).
- `kill-emacs' is called by its name at eight sites where GNU calls
  Fkill_emacs: after an unintern of the name they call the new
  symbol's function (none).  Identity as text, S8's.
- Startup tables made through helpers that take names (void-variable's
  error conditions, the event kinds, the char-table extra slots, the
  bootstrap coding names, `default''s face property) and lookups by
  name (coding_system_canonical_name ("undecided"), charset_info
  (.., "big5")): the initial symbol at startup; S8's.
- 299e5648's message says keyboard.c's handle_interrupt; the store is
  handle_interrupt_signal's (keyboard.c:12039).
- lisp::primitives::tests::dump_emacs_portable_restores_context_and_
  reports_native_image_limit fails when run alone or in a selection in
  this container (iso-2022-7bit's charset ids 40 41 52 53 after 64 in
  the restored table), as NOTES.md (round 441 port) and e2-log.md
  record for round 439's and 440's trees: the container, not these
  commits; it passes in its group as the gate runs it.
- F3 (treesit-node-check's order) and F5 (value< on raw bytes): not
  touched, as the brief says.

### Library tests (56dea4a7, gate profile, LANG=C LC_ALL=C)

The modules of the changed files and every test named for a touched
family (scratch/r443/libsel.txt, 1,019 tests: face, keymap, coding,
json, syntax, completion, image, menu, mode/header/tab line, process,
minibuffer, quit, debug, unintern, text properties, sort, locale,
the json, sqlite, symbols, vm, faces, terminal, bootstrap and bindings
modules, tty): 1,016 passed, 2 ignored, 1 failed, the container's
dump test above (rerun alone: the same iso-2022-7bit charset ids).
The first run was cut at 811 by its own 90-minute timeout; the other
208 ran after it on the same binary (206 passed, 2 ignored).

## Status (end of round 443's fix)

Done, pushed to wip/r442 (head 56dea4a7): item 1 (F1) with the census
of 85 names, 92 sites (91 converted, 1 stays) and 14 other-form sites
converted, item 2 (F2) and item 3 (F4), each fix after its test (six
tests, GNU's answers).  fmt and clippy clean, the round audit without
hard finding, cli_parity 271/271 under LC_ALL=C, the library tests as
above, the probes within the condition (three dearer probes shown by
function to be layout; lex-rec's rise is the merge's).  Nothing left of
the brief.  Left for later rounds: S8's constructions of the earlier
stages' names (177), the calls of kill-emacs by name, F3 and F5.
