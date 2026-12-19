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
