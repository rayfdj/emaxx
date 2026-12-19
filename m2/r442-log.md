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
