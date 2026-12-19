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
