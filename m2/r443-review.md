# Round 443: review of round 442 (symbols plan S5e and S6)

Branch wip/r442 in /home/user/emaxx-r442, base a3b89061, head 8d11d1fd
(ten commits), not changed.  GNU 30.2 /home/user/emacs/src/emacs; base
release /home/user/emaxx-work/bin/r441c/emaxx; head release
target/release/emaxx; head gate build target/gate/emaxx (debug
assertions).  Programs and outputs: /home/user/emaxx-work/scratch/r443rev/
(run3d.sh FILE runs GNU, base and head with HOME fresh, LC_ALL=C, and
diffs against GNU; out/FILE.{gnu,base,head}).

## 1. S5e fidelity

Converted sites and GNU's lines (EQ against Qfoo, cases in order):

- sort value< / identity: sort.c:1086/1090 tim_sort.  Same order.
- parse-partial-sexp commentstop: syntax.c:3606.
- secure-hash iv-auto: fns.c:6259 extract_data_from_object.
- locale-info: fns.c Flocale_info, codeset, days, months, paper, in order,
  no CHECK_SYMBOL (a string answers nil on both).
- unspecified (faces.rs, frames.rs, display.rs): xfaces.c UNSPECIFIEDP.
- is_lambda_form: eval.c EQ (funcar, Qlambda).
- transient-mark-mode identity/only: keyboard.c:1608-1611, 1631-1632.
- mouse-movement / switch-frame event kinds: keyboard.c:624/3324,
  2984/10870; quit-flag kill-emacs keyboard.c:12230.
- decoders: coding.c setup_coding_system, iso-2022, charset, utf-8,
  utf-16, ccl, emacs-mule, shift-jis, big5, else raw text (GNU tests
  undecided first; distinct EQ tests, the order is not observable).
- detect_coding: coding.c EQ (CODING_ATTR_TYPE, Qundecided) first.
- treesit-pattern-expand: treesit.c BASE_EQ chain, same seven in order.
- treesit-node-check: BASE_EQ, but NOT GNU's order (see findings).
- thing settings: assq_no_quit by EQ (Emaxx searches every entry of the
  language; pre-existing, the log records it).
- override list: treesit_find_override_name EQ.
- where-is mouse prefixes: keymap.c:2559 Fmemq on Vmouse_events
  (keymap.c:3437-3443).
- init-image-library: image.c lookup_image_type EQ.
- move_it display specs: xdisp.c handle_display_spec's EQ list (Emaxx
  lacks space-width and height; pre-existing, logged).
- layout_neutral_property: an Emaxx mechanism (GNU has no layout count).

KEY_NAMES: all 35 new names interned by `emacs -Q --batch' (keys.el:
missing nil), and all 1,108 entries (allkeys.el: missing nil), no
duplicates.  cursor-sensor-functions: intern-soft nil at GNU startup.
GNU's C never names it (grep src/*.[ch]: nothing); the head compares the
name's bytes and the `interned' field, equivalent to the plan's
find_initial (..) == Some (sym) except for an interned symbol renamed by
aset to that name (both would then count); nothing Lisp sees.

anti_cheat native_comp_fast_paths_are_audited_against_gnu_c: ok (and all
28 anti_cheat gate tests ok).  runtime.rs changes are test-only.

Findings:

F1 (regression at a re-interned name, away from GNU).  The compare of
`unspecified' is now the key, but Emaxx still makes face vectors by text
(faces.rs:301 `attrs[1..].fill(Value::symbol("unspecified"))', also
:367, :842, :1066, :1248, :1269, :1578, :1614, :1715, :2050, eval.rs:4641,
4654, eval/faces.rs:255, frames.rs:551).  After an unintern, a face made
since holds the new symbol, which UNSPECIFIEDP now refuses.  face2.el:

    (unintern "unspecified" obarray) (intern "unspecified")
    (internal-make-lisp-face 'r443f)
    (v = (internal-get-lisp-face-attribute 'r443f :foreground t))
    (list (eq v old) (face-attribute-relative-p :foreground v)
          (merge-face-attribute :foreground v "red")
          (internal-lisp-face-empty-p 'r443f t))

GNU (t t "red" t); base (nil t "red" t); head (nil nil unspecified nil)
(release and gate build, plain and EMAXX_GC_VERIFY=1).  The round's test
uses only the two symbol objects, never a face made after the unintern.
Same class, shown on a pty (tmm.el, `script -qec "BIN -nw -Q -l
tmm.el"', an active mark, transient-mark-mode `only' after an unintern
of `identity', four C-f, post-command-hook logging the value and whether
it is the old symbol): command_loop.rs:522 stores
`Value::symbol("identity")' and :517 now compares the key (GNU stores
Qidentity, keyboard.c:1611).  GNU only, only, identity(old), nil, nil;
base only, only, identity(new), nil, nil; head only, only, identity(new),
identity, identity: the mode is never turned off.  By reading only:
kbd_input.rs:548 sets quit-flag to `Value::symbol("kill-emacs")', :1060
compares the key (GNU keyboard.c:12039 stores Qkill_emacs).

F2 (missed S5e site).  display.rs:1088-1098 image_hot_spot_contains:
`as_symbol_host_text().map(str::to_string)' then `match kind.as_str()
{"rect" | "circle" | "poly"}'; GNU xdisp.c:35290/35311/35328 EQ against
Qrect, Qcircle, Qpoly.  Reached by lookup-image-map.  hotspot.el (map
with the old `rect', the re-interned one, an uninterned one): GNU
(((rect (0 . 0) 10 . 10) area-old) nil nil); base and head answer
area-new for the re-interned `rect'.  Not in the log's "left for S7".

F3 (kept order, not GNU's; pre-existing).  treesit.rs:1264-1305
treesit-node-check checks PROPERTY before NODE and tests `live' before
treesit_check_node (GNU: CHECK_TS_NODE, CHECK_SYMBOL, outdated,
treesit_check_node, named, missing, extra, has-error, live).
nodecheck.el: (treesit-node-check 1 2): GNU (wrong-type-argument
treesit-node-p 1), base and head (wrong-type-argument symbolp 2).  The
`live' order needs a grammar (none installed): GNU signals
treesit-node-outdated / treesit-node-buffer-killed where Emaxx answers.

## 2. S6 fidelity

Debug (`#:' then the Lisp name, str's Debug), Display (Lisp name), Ord
(name bytes, then address; its one user a test), render_error_symbol
(Lisp name), the mapatoms filter (`interned' field): as the plan says.

renamed.el (uninterned symbol made from a string later aset, and an
interned one whose name string is aset after intern) through format,
format-message, prin1, message, error messages (void-function,
void-variable, wrong-type-argument, peculiar error), single-key and
key-description, list events, event-convert-list (apply_modifiers),
event-modifiers, silly_event_symbol_error, value<, string-lessp,
string-collate-lessp/equalp, string-equal, signal-process, find-
operation-coding-system, json-serialize, treesit-language-available-p,
callint `e', intern-soft in a private obarray, sort, keywordp, mapatoms,
the top level's report: head identical to GNU on every line; the base
differs on 8 (signal names x2, find-op, treesit library, callint, the
list-event base, event-convert-list, collate).  renamed2.el
(defvaralias of a let-bound renamed symbol, make-local-variable's
message, unibyte / eight-bit / renamed-to-raw-byte names): identical to
GNU but for F4.  sockopt.el (set-network-process-option with renamed
keyword symbols): identical.  niltest.el (nil and t through every
converted reader, ordinary use of every converted primitive, decoding
with every coding type): identical to GNU except
`(single-key-description '(control t))' ("<control>" on base and head,
GNU "C-t"; pre-existing).

Changes beyond the plan's two, all toward GNU: a name holding raw bytes
or a unibyte non-ASCII name (host text and Lisp name differ there too,
which the plan does not list): string-collate-lessp now GNU's
(order.el), json-serialize now signals instead of writing invalid
bytes.

F4.  json.rs:1061 `not_json_value(&key)': the datum is the key symbol;
GNU's string_not_unicode (str) gets SYMBOL_NAME (key) (json.c:459,
json_out_string).  (json-serialize (list (cons (make-symbol "\351") 1))):
GNU (wrong-type-argument json-value-p "\351"), head
(wrong-type-argument json-value-p \351) (the symbol), base wrote
"{\"\351\":1}" with no error.

F5 (pre-existing, comment overclaims).  values.rs:683-689
compare_plain_symbol_names says "value_cmp's string_cmp" but compares
the decoded UTF-8 text: order.el, (value< (make-symbol
(string-to-multibyte "\351")) (make-symbol (string #x10FFFF))): GNU nil,
base and head t; sort by value< of six non-ASCII names differs from GNU
on base and head alike.

## 3. Soundness

Borrowing readers new or changed and their callers' spans (all bodies
plain Rust over the slice, no interpreter, no allocation of Lisp
objects, no hook; the closures' R cannot borrow the slice):

- with_name_bytes (now pub(crate); read_in_place, no guard, a debug
  build's check that no collection ran): strings.rs:632 is_ascii,
  system.rs:2233 ends_with "-unix", types.rs:597 name_bytes_eq,
  types.rs:616 name_first_byte (copies the byte out), types.rs:698 Ord
  (nested, cmp), types.rs:298 (pre-existing).
- name_first_byte: display.rs:2411, faces.rs:523 (a u8 out).
- with_name_str (with_string_text: a StringBorrow guard, bytes pinned
  against compaction, a mutable guard refused): values.rs:689 (nested
  cmp), keymap.rs:279 (modified_event_symbol_name -> String; intern
  after the closure), keymap.rs:1041 (match -> &'static str),
  image.rs:203 (position), completion.rs:216 (==), keys.rs:363, 392,
  412 (describe_symbolic_key, event_name_character, describe_key_code,
  symbolic_kbd_event: pure fns of &str), interactive.rs:792 (format!),
  Debug (str Debug into the Formatter), render_error_symbol_name, Display
  format_value (write_str; no custom fmt::Write sink in the tree).
- json.rs:1056-1063: an explicit StringBorrow over json_out_string and
  not_json_value, dropped before self.something.
- as_symbol_object, name_text: a handle and a copy.

No borrow lives across Lisp, a collection or a store.  soundness.el (300
rounds of renamed and non-ASCII symbols through every reader above, a
4,000-byte gc-cons-threshold, garbage-collect between, names aset after
the reads, aset/fillarray/store-substring of a name string with its own
symbol): head release, gate build plain and EMAXX_GC_VERIFY=1 all
identical to GNU (4505 results, the same hash); the base differs.

## 4. Tests

The 15 cli_parity programs (tests15/, out15/): GNU's output is each
test's stated answer; base differs on 13, the two guards (messages,
mapatoms) the same; head release, gate build plain and gate under
EMAXX_GC_VERIFY=1 identical to GNU on all 15.  Order: cbcae27e (7
tests) before 59c6135a and e916240b; 36cec196 before e916240b; edacc666
(6) before 9ccb34b5 and 1a5e8c7b (at e916240b the four moving readers
still read the host text); aff7a83f before b2b9312d.
`cargo test --profile gate --test cli_parity' of the 15: 15 passed,
plain, EMAXX_GC_VERIFY=1, and LANG/LC_ALL unset.

Library tests (gate build, cargo's RUST_MIN_STACK): under LANG=C
LC_ALL=C, the modules of the changed files (buffer, native_comp runtime
and loader, reader, types, tty, json, primitives completion, sequences,
system, print, dispatch, anti_cheat) and every test named for a touched
family (coding, treesit, face, keymap, key_desc, sort, locale, layout,
message, quote, uninterned, json): 916 passed, 0 failed (ownfam.txt,
lib-C-ownfam2.txt); the first 488 of a full run also all passed before
it was stopped for time.  anti_cheat 28/28.

Locale: with LANG and LC_ALL unset, of those 476 family tests and 35
more whose expectations hold a charset property or quotes
(loc_tests.py), three fail: uninterned_symbols::
coding_types_and_eol_types_are_their_symbols_not_their_names,
primitives::tests::conversions_run_in_codings_work_buffer_through_safe_call
and file_names_reach_the_host_through_encode_file_and_return_through_decode_file;
all pass under LC_ALL=C.  GNU's own answers change the same way
(loc.el: GNU decodes "\351" from iso-latin-1 without the `charset'
property when the locale is unset; conv.el and fname.el, the two
contract forms: GNU unset differs from the test's expected string, GNU
under C equals it, and the head equals GNU in each locale).  Under
LANG=C.UTF-8 four others fail on curved quotes (coding_options_and_
operations_are_their_symbols_not_their_names,
charset_definitions_and_primitives_match_charset_c,
format_conversions_and_string_widths_follow_styled_format,
quoting_style_reaches_message_error_text_and_display_table).  So the
claim holds for three tests with LANG unset (the log says three), not
six; with C.UTF-8 counted, seven.

## 5. Other

Round audit (tools/round_audit.py --base a3b89061): 0 hard; R8 2
(runtime.rs:15001, reader.rs:3074, host text -> name_text, same claim
on the Lisp name), R5 1 (decoders' comment moved), R2 3 (locale-info
empty codeset, treesit-language-abi-version's absent argument as nil,
name_text's "" for no string); 1,333 lines, tests +15/-0, assertions
+17/-2.  No new static, OnceLock, thread-local, cache or map in src;
the const key arrays replace const text tables or matches.  Nothing
keyed on a test name; nothing forwarded to GNU; no attribution in the
ten messages, the diff or the log (author Ray on all ten); no R3 word.
host_text 227 -> 156 (git grep), the three forms 4/4/15 -> 0/0/0,
visible_symbol_name 40 -> 21: as logged.

## Verdicts

1 FAIL (F1: K compare against an I-made value, faces and
transient-mark-mode, away from GNU where the base had GNU's answer; F2:
the hot-spot dispatch missed).  2 PASS with F4 (json error datum) and
F5 (pre-existing value< order).  3 PASS.  4 PASS.  5 PASS.

Programs: scratch/r443rev/{face2,tmm,hotspot,nodecheck,renamed,renamed2,
order,niltest,sockopt,soundness,keys,allkeys,listev,loc,conv,fname}.el,
tests15/*.el; run3d.sh, run15.sh; outputs out/, out15/, lib-*.txt.
