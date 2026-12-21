# Round 450 review: R17a4, the syms_of_* variables not made in image mode (21e73fa6..6e56aa18)

Reviewer's notes.  Worktree /home/user/emaxx-r450 at d2976ab8 (clean, not
edited; d2976ab8 is the test-only GNU-crash fix, not reviewed).  Base
release bin/r449g (its build.log names 2d0a1cfe, whose code is
21e73fa6's: the two commits after it touch comments and HANDOVER.md
only), head release bin/r450b (6e56aa18), bin/r450 (71e81af9) for the
pre-fix check, bin/r450census (71e81af9 + the scratch tally) for the
records.  GNU /home/user/emacs/src/emacs.  Programs and outputs:
/home/user/emaxx-work/scratch/r450rev/ (run3.sh / run3o.sh run one
program `--batch -Q' on GNU, base and head with LANG=C LC_ALL=C).  No
new build or worktree.  The library test ran from the gate build's
current lib-test binary (cargo said Finished, nothing compiled); the
cli_parity run recompiled the cli_parity test binary (d2976ab8 changed
tests/cli_parity.rs) and its harness re-dumped target/gate/emaxx.pdmp
(12:44) with the existing target/gate/emaxx (12:13).  No callgrind or
valgrind: construct's 3.03M figure was not re-measured.

## 1. Nothing lost at the load: PASS

Programs, each compared GNU / base / head:

- fp.el: every interned symbol with a value, plist or watcher (6,088
  lines on Emaxx): boundp, default-boundp, special-variable-p,
  local-variable-if-set-p, get-variable-watchers, type and md5 of
  default-toplevel-value, every plist key with md5 of its value.  Base vs
  head: 7 lines differ, all build artefacts (after-init-time,
  before-init-time, pdumper-fingerprint, load--bin-dest-dir,
  native-comp-eln-load-path and comp-loaded-comp-units-h hold r449g/r450b
  paths; cl--generic-combined-method-memoization is the same 63 entries
  in another insertion order: dump-time, GNU's order differs from both).
- eqweb.el (identity): every default value, plist value, non-subr
  function cell and keymap parent grouped by `eq'; 199 groups, base ==
  head byte for byte (GNU's differences are X/GUI variables, base too).
- groups.el: a sample of each moved group (constants and setq on them,
  startup globals, syms_of_alloc's watchers, charset-list (203),
  charset-priority-list (179), iso-charset, sjis/big5 char functions,
  coding-system-list (269/125), coding-system-priority-list, encode and
  decode in emacs-mule, iso-2022-7bit, iso-2022-jp, sjis, big5, detection,
  coding categories, char-table-extra-slots of 12 purposes, subtypes and
  extra slots, category sets, fontset-list, face--new-frame-defaults and
  faces, function-key-map / local-function-key-map parent (eq),
  input-decode-map, special-event-map, minibuffer keymap parents (eq),
  kboard variables, max-lisp-eval-depth's limit): GNU == base == head but
  memory-limit and special-event-map (GNU's x-preedit-text, drag-n-drop,
  config-changed handler; base identical to head).
- const.el: every bound symbol set to its own value: the same 13 errors in
  all three (setting-constant: the six constants, nil, t; void-variable:
  five buffer-local Lisp variables void in a temporary buffer).
- buf.el (every buffer's locals, standard tables eq), win.el (windows, the
  minibuffer buffer eq the minibuffer window's), fn.el (every function
  cell), face.el, ed.el (user names under LOGNAME/USER/NAME), stdin
  read-string / read-minibuffer / callint: base == head (GNU's only
  differences: *Messages* locals, X functions; base too).
- dump/session.el + probe.el: a session that changed charset and coding
  priority, function-key-map, special-event-map, fill-column / tab-width
  defaults and a buffer's slots, a watcher, a char-table extra slot, then
  dumped and loaded by each binary: identical output in all three.

Read before the image's values are in (for_image's construct, eval.rs
8622-8724): case-table's char-table-extra-slots (8629, kept for the
minibuffer's case table), the forwards (8632), the per-buffer slots
(8637), the kboard's two maps (8645-8649), the mark; then windows,
get_minibuffer and init_editfns.  The buffers construct makes are
dropped at the load (BufferAlist and MinibufferList root groups,
dump_roots.rs 804-822, 1081) and the windows show the image's buffers
(win.el: eq t); init_editfns runs again after the load
(image_install.rs 217).  Nothing the moved code used to provide is read
there: no value differs.

## 2. GNU's order; native compilation: PASS

Head eval.rs: init_once_and_syms_of only `if !image' (8664), windows and
init_editfns after it in both kinds (8667-8724); syms_of_comp
(initialize_runtime 9998) inside it; the oracle's printed defaults bind
font-*-table (9999) before set_constant (10005-10014).  nc1.el/nc2.el
on each binary: native-compile of a lambda (42), of a file to an .eln,
the .eln loaded in a fresh process (native, 42, its unit file);
comp-native-version-dir "30.2-1564b906", comp-abi-hash length 8,
comp-subr-list 1455 subrs: the same in all three.

## 3. The per-buffer slots: PASS

GNU_NATIVE_PER_BUFFER_VARIABLES names exactly buffer.c's 60
DEFVAR_PER_BUFFER names (gnu-per-buffer.txt vs emaxx-per-buffer.txt), all
in gnu_c_forwarded_variables (so marking them before the mark adds no
builtin name).  One marker in the tree (eval.rs 8637-8641, before `if
!image'): the same set in both kinds.  perbuf.el (each of the 60 in a new
buffer: local-p, local-if-set-p, default, permanent-local, listed, set,
make-local-variable, kill-all-local-variables, kill-local-variable;
setq-default, let of the default from another buffer, watchers,
permanent-local on fill-column): GNU == base == head.  The fault was
Lisp-visible on 71e81af9 (slotvis.el): a killed buffer's
buffer-local-value of buffer-file-name: GNU, base and head the file zz-k in the temporary directory,
bin/r450 nil.

## 4. The 19 records: PASS (the stage's records criterion still not held, as the log says)

My run of bin/r450census's load (census-load-mine.txt): Symbol 1,454;
existing=true 1,435; existing=false exactly the log's 19, each cslot=true.
The tally of the dump (classify.py on scratch/r450/census-image.log): key
684, key+cvar 446, cvar 304, other 20 = the 19 + us-ascii.  Each of the 19
is bound in init_once_and_syms_of (define_special_variable or
define_per_buffer_special, eval.rs 9363-9804) and is none of the 751
linux C variables.  fp lines for them: GNU == base == head; n19.el (let,
make-local, kill-all, makunbound/defvar, custom-type) and n19id.el (eq
with load-history's and the custom groups' dumped members): base == head
(GNU == head but makunbound below); unint.el (unintern, collect, intern
again): equal, no crash.  Sound as records until R17a5.

## 5. Tests and audit: PASS

d25db172 (guard, before 71e81af9) compares with GNU's binary at run time
(dump_and_probe(&oracle())); passed on the head (cli-guard.log, 94.5 s).
8810e279 before 6e56aa18; passed on the head; on 71e81af9 the only setter
was inside init_once_and_syms_of (`git grep' 71e81af9: eval.rs 9267), the
target is for_image with its own SymbolOwner, install_symbol sets no such
bit: it fails there, and bin/r450's killed-buffer answer agrees.  No
static, cache, table, GNU spawn, test-name key, lint suppression or
attribution in the diff or the four messages (bodies <= 72 columns).
round_audit --base 21e73fa6: HARD 0; R3 1 (eval.rs 200, the moved
"fallback" comment); tests +2/-0, assertions +3/-0.  cargo fmt --check
clean.

## Notes (no finding)

- syms_of_comp runs after the series (9998); GNU's is at emacs.c 2033,
  before the 2313 block.  Base ran it later still; no value differs.
- mapatoms order: base and head share the same 17,321 of 18,048 adjacent
  pairs with GNU (18 pairs moved between them).

## Outside the round

- makunbound of a C_SLOT local-if-set Lisp variable (font-lock-mode,
  local-write-file-hooks) voids its default: base/head (nil nil t), GNU
  (nil t t) (n19b.el); a plain defvar-local agrees with GNU.
- A per-buffer variable detached by makunbound before a dump (tab-width):
  after the load `(setq tab-width 5)' in a buffer leaves the default void
  in base and head; GNU (nil 5) (dump/s2.el, p2.el).
- special-event-map lacks GNU's x-preedit-text, drag-n-drop and
  config-changed handlers.
- *Messages* lacks GNU's always-local entries in buffer-local-variables
  (buffer-auto-save-file-format, buffer-display-count, ...).
