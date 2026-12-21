# Round 450: the mirrors plan's stage R17a4, the syms_of_* variables not made in image mode (M2, A4.1)

Worktree /home/user/emaxx-r450, branch wip/r450, from 21e73fa6 (round 449
landed).  Plan: docs/plans/mirrors-registries.md R17 (the census, "The
decision (option A, GNU's structure)", R17a4), §4 T1-T3.  GNU:
/home/user/emacs (636f166c).  Base release: bin/r449g.

## GNU (current lines)

- emacs.c 1967-2019: `if (!initialized)': init_alloc_once,
  init_obarray_once, init_eval_once, init_charset_once,
  init_coding_once, init_syntax_once, init_category_once,
  init_casetab_once, init_buffer_once, init_minibuf_once,
  syms_of_xfaces, syms_of_keymap, syms_of_keyboard, syms_of_data,
  syms_of_fns, syms_of_fileio, syms_of_alloc, init_print_once,
  syms_of_charset, syms_of_coding, init_frame_once, init_window_once
  (make_initial_frame), init_fringe_once.
- emacs.c 2027-2031: init_threads, init_eval ... in every process.
- emacs.c 2313-2530: `if (!initialized)': every other syms_of_*
  (syms_of_lread 2318 ... syms_of_font 2374 ...).
- emacs.c 2534 init_charset, 2539 init_editfns, 2565 init_macros: in
  every process, after the syms_of_* block.
- font.c 5933-5954: each style table bound (Vfont_weight_table =
  BUILD_STYLE_TABLE (...)), then make_symbol_constant.
- keyboard.c 12576-12600 init_kboard: the kboard's
  local-function-key-map and input-decode-map made, the former's parent
  Vfunction_key_map (13637, syms_of_keyboard); allocate_kboard (Qt) at
  13937 (syms_of_keyboard_for_pdumper, run now and after a load).

## The test (d25db172, before any change)

cli_parity `the_syms_of_variables_and_tables_answer_as_gnu_s_after_a_dump_and_a_load':
a session defines `C-c z' in minibuffer-local-map, stores entries in
auto-fill-chars (?z) and latin-extra-code-table (200), defines a
charset (zz-charset, code space 33-126 at #xF0000) and a coding system
(zz-coding, charset type over iso-8859-1), adds a watcher to
overlay-arrow-string, and holds ten variables' values in a list; dumped
and loaded by each binary, then after a collection: eq of each value
with the list's, the key, the entries, the charset (decode/encode,
description, charset-list), the coding system (encode/decode, mnemonic,
eol type), the C charsets' ids and the C coding systems' encode/decode,
and the watcher's log and the watchers' counts (syms_of_alloc's 1 and
1).  GNU's answer (the base answers the same; a guard):

    ((t t 256 t t (next-error-overlay-arrow-position overlay-arrow-position) t t t)
     (t zz-cmd t t ignore) (t zz t nil auto-fill-chars t 4 1 t latin)
     (t 983072 65 "ZZ test charset" t 1)
     (t "a\351" "aé" 90 [zz-coding-unix zz-coding-dos zz-coding-mac] charset)
     (0 4 2 3 128 4194176 raw-text undecided [undecided-unix undecided-dos undecided-mac] "a\200" "a\200")
     (((overlay-arrow-string "->" nil)) 1 1 1))

(memory-signal-data was tried first for the identity and dropped: GNU's
startup sets it again after the load, so it is not eq with the dumped
list's in GNU either.)

## The change (construct split as emacs.c's main is)

`construct' (src/lisp/eval.rs) now runs, in both kinds of process: the
terminal, the main thread, the initial obarray, the standard syntax
table's objects, the frame and the state (whose `globals' holds only
`main-thread' and `obarray'); init_buffer_once's *scratch* entry on the
buffer list; `case-table''s char-table-extra-slots (below);
register_state_as_root; the initial frame's default face
(initialize_initial_frame_faces, split from
initialize_native_face_variables); mark_forwarded_variables (R17a5's);
the first kboard's input-decode-map and local-function-key-map
(init_kboard, made without a parent); then intern_all_keys and the
builtin mark; then `if !image' the new `init_once_and_syms_of'; then
the initial frame's windows and the minibuffer buffer; then
init_editfns.

`init_once_and_syms_of' (new only, after the mark) is the former
construct body moved verbatim (`&mut interp' -> `interp', nine places),
in its order: the startup globals (the former from_bindings list, now
`startup_global_bindings'), the charset and coding lists and names
(moved out of the struct literal: a process that loads an image starts
from init_charset_once's empty tables and syms_of_coding's nil coding
systems, and the root groups fill them), the C charsets and coding
systems, the char-table-extra-slots puts, the fontset table, the first
buffers' char tables, builtin_symbol_properties and the special marks,
syms_of_xfaces' variables, syms_of_alloc's watchers, the
define_special_variable series, the keymaps and char-tables made for
variables, function-key-map and then init_kboard's
Fset_keymap_parent of local-function-key-map (keyboard.c 12600), the
special-event-map entries, the rest of the series; then syms_of_comp
(native_comp::initialize_runtime, emacs.c 2033's `if (!initialized)'),
the oracle's printed defaults (font.c's style tables bound), the six
make_symbol_constant calls (each table bound before it is made
constant: font.c 5933-5954), define_static_symbols and the unmarking.

GNU's order restored: init_editfns (emacs.c 2539) after every syms_of_*
step; the font tables bound before make_symbol_constant; syms_of_comp
before the printed defaults.  The windows: Emaxx's for_image makes the
initial frame's windows and the minibuffer buffer before a load (R17a6
moves them after it); they are made after the syms_of_* steps in both
kinds of process, as a dumped Emacs makes them after its load
(init_window_once_for_pdumper), which also keeps `new''s buffers as
they were (made before the syms_of_* steps, the minibuffer buffer had
no default-directory and mode-name, and the first buffers' display
count reset: checked below).

### What a process that loads an image keeps from construct, and why

- `obarray' (lread.c Vobarray) and `main-thread' (thread.c): the
  loader resolves the image's Obarray and MainThread objects to the
  process's (load.rs's DumpType::Obarray, standard_obarray_value;
  DumpType::MainThread, main_thread()), and both are C variables whose
  records the load installs over them.
- The standard syntax table and its sixteen code objects (struct
  literal: initial_syntax_table, syntax_code_objects): kept as the brief
  lists them (the root groups SyntaxCodeObjects and StandardSyntaxTable
  replace them at the load; the buffers made before the load point at
  the table).
- `case-table''s char-table-extra-slots 3 (casetab.c init_casetab_once's
  Fput): create_buffer resets a new buffer's case tables, which makes
  the standard case table (ensure_standard_case_table) for the
  minibuffer buffer the windows' construction makes; without it the
  process panics ("initial case-table extra slot").  Needed until R17a6
  makes the minibuffer after the load.
- The first kboard's input-decode-map and local-function-key-map
  (keyboard.c init_kboard, run by allocate_kboard (Qt) after a load):
  the kboard's own maps; the parent is set after the load
  (init_kboard_after_load), as GNU's init_kboard reads the dumped
  Vfunction_key_map.
- The initial frame's face table (the frame is this process's).
- The windows, the buffers, the terminal (its safe_terminal_coding,
  `us-ascii', FIELDS_NOT_CARRIED: "re-created by init_tty"), the
  kboard, mark_forwarded_variables and the cached keys: process
  resources and the C variables' forwards (R17a5, R17a6, R17a7).

## `new' unchanged (scratch snapshot test, not committed)

scratch/r450/snapshot.rs (round 447's snapshot extended): every symbol
of `new''s obarray with its header bits but BUILTIN, value, function and
plist; the buffers' buffer-local-variables; the windows; the frame
parameters; charset-list and the priority list; local-function-key-map's
parent.  Base (d25db172) against the head: identical but the
fingerprint and the process-wide allocation counters (the test makes a
for_image process first, which now allocates less).  A first form made
the windows before the syms_of_* steps: the minibuffer buffer lost its
default-directory and mode-name and the first buffers their display
count, so the windows come after them (above).  for_image's obarray:
1,438 symbols, every one BUILTIN (none interned after the mark), the
same set as `new''s BUILTIN (builtin-not-in-for_image 0, the reverse 0;
base 1,649 and 1,649).  A form that set the charset and coding names
in the struct literal for `new' made `sjis' BUILTIN in `new' and absent
from for_image (a record the load would make), so they are set in the
syms_of part.

## The criterion (round 446's tally, scratch, reverted)

scratch/r449/census-r449.patch on the change, a gate build in a scratch
target directory and its image (tools/build-image.sh, bin/r450census),
not committed (git checkout of the four tally files after; the tree
holds the change alone).  Origins by name (scratch/r450/classify.py:
lisp.h's KEY_NAMES of symbols.rs, the generated
gnu_c_forwarded_variables):

- The dumper writes **1,454 symbol records** (base: 1,647) and maps
  16,547 symbols (base: 16,354; 18,001 in all).
- By origin: **1,130 cached keys** (446 of them also C variables), **304
  C variables** (gnu_c_forwarded_variables, not keys), **1 the process
  resources intern** (`us-ascii': the terminal's safe_terminal_coding,
  FIELDS_NOT_CARRIED, "re-created by init_tty"), and **19 others**:
  Lisp variables the define_special_variable series pre-binds with
  C_SLOT (completion-extra-properties, require-final-newline,
  font-lock-mode, completion-auto-help, uniquify-buffer-name-style,
  display-buffer-alist, uniquify-separator,
  eldoc-echo-area-use-multiline-p, kill-emacs-query-functions,
  confirm-kill-emacs, confirm-kill-processes,
  uniquify-trailing-separator-p, font-lock-fontified, save-abbrevs,
  local-write-file-hooks, write-contents-functions,
  save-some-buffers-functions, buffer-save-without-query,
  save-some-buffers-default-predicate).  Not BUILTIN (made after the
  mark), they are records only because image_state refuses C_SLOT,
  which R17a5 admits.
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil', env -i): object
  starts Symbol 1,454, Obarray 1, Buffer 4, Marker 12, Overlay 4,
  TextProperties 19, Frame 1; symbol_of_record finds 1,435 by name
  (existing=true) and **makes 19** (existing=false: the 19 above);
  present-builtin 1,437 (with nil and t), unlisted 0.
- The base's 213 names that were neither key nor C variable (snapshot,
  for_image's obarray): all gone but `us-ascii'.

**The criterion does not hold in full**: the records are the keys, the
C variables, one process-resource name, and 19 C_SLOT Lisp variables
whose origin is none of the three.  The constraint: define_special_variable
and define_per_buffer_special set C_SLOT on every name they bind, and
image_state refuses C_SLOT (R17a5's to admit).  Options:
1. Land the move as it is: the 19 are records the load makes by name
   (symbol_of_record's intern and install_symbol, 19 of them; before
   the change they were BUILTIN records found by name), and R17a5's
   admission of C_SLOT maps them at no further cost.  Taken (pending
   the owner): the stage's own scope is complete and nothing of R17a5 is
   done.
2. Admit C_SLOT without FORWARD in image_state now: R17a5's work.
3. Bind the 19 in both kinds of process before the mark: construct for
   an image keeps making variables the image provides, the opposite of
   the stage, and their origin is still none of the three.
4. Leave C_SLOT off names that are not GNU C variables (they are
   defvars of files.el, uniquify.el, eldoc.el, window.el, minibuffer.el,
   font-core.el, abbrev.el in GNU: SYMBOL_PLAINVAL): changes `new''s
   let, makunbound and redirect for them (symbol_redirect,
   is_buffer_objfwd_symbol ...); a fidelity question of its own, to be
   shown by tests first; not this stage's.

## Startup and construct (callgrind `-Q --batch --eval nil', env -i, by function)

bin/r450 = 71e81af9 (relbuild.sh); bin/r449g measured again in this
session (scratch/r450/cg, startcg.sh).

| function | r449g | r450 |
|---|---|---|
| startup | 117,124,219 | 113,686,146 (-3,438,073) |
| Interpreter::construct (for_image) | 6,529,364 | 3,021,712 |
| pdumper_load | 83,488,976 | 83,487,838 |
| Loader::load (self) | 8,278,876 | 8,244,435 |
| define_special_variable | 917,629 | 0 |
| find_interned (incl) | 1,267,951 | (inlined, below) |
| StandardBuckets::symbols (self, the mark's walk) | 1,435,844 | 1,006,208 |

**construct for an image: 3.02M, under the criterion's 3.5M** (round
449's 6.53M).  The load's own cost is unchanged (the 193 fewer records
read and installed balance the 19 the load now makes and 193 more
symbols mapped).

## Probes on 71e81af9 (bin/r450; bin/r449g measured again: m2/probes/r449g-s450.txt)

| probe | r449g | r450 | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.2 | +0.1 |
| native-apply | 422.2 | 422.1 | -0.1 |
| native-mapcar | 3,126.3 | 3,304.1 | +177.8 |
| mapcar-bc | 33,587.6 | 33,596.1 | +8.5 |
| interp-ignore | 2,964.6 | 2,962.1 | -2.5 |
| lex-rec | 44,528.5 | 44,510.5 | -18.0 |
| dyn-rec | 29,637.3 | 29,636.9 | -0.4 |
| apply-11 | 1,259.6 | 1,259.7 | +0.1 |
| callint | 1,106,079.7 | 1,184,977.6 | +78,897.9 |
| callint-p | 16,419.1 | 16,387.9 | -31.2 |
| string-match | 2,566.7 | 2,570.7 | +4.0 |
| killall | 33,821.8 | 33,821.4 | -0.4 |
| replace-match | 30,289.4 | 30,291.4 | +2.0 |
| upcase-unibyte | 7,675.4 | 7,651.3 | -24.1 |
| startup | 117,121,019 | 113,690,068 | -3,430,951 |

Extras (runprobes.sh): getnil 431.6/431.7, plistnil 299.7/299.7, get
174.7/174.7, symname-nil 96.7/96.7, make-symbol 1,113.4/1,112.1,
intern-new 3,652.1/3,646.7, priv-intern 3,102.7/3,101.9.

By function (fn.py, r449g against r450):
- callint (200/600) +78,083 at PAD min, +78,417 at 1000: trace_pending
  +60,108, mark_names, mark, collect_below_stack_top: one collection
  more in the probe's window.  Collections at N units, base/head/GNU:
  200 1/1/2, 300 2/2/3, 400 2/2/4, 500 3/3/4, **600 3/4/5**, 700 4/4/6,
  800 5/5/7, 1000 6/6/8: the same at every N but 600, where the head's
  fourth collection falls inside the window (its startup conses less
  before the probe; the consing a unit is the same, memory-use-counts
  equal).  At 200/1000 (the same collections in both): +5,494.9, the
  functions of kill-all-local-variables' path for an ordinary
  buffer-local variable (misc_keymaps' lifted +1,401, buffer_alist_value
  +1,311, assignment_scope +1,141, get_symbol_property_of +811,
  notify_variable_watchers_symbol +318 ...): a fault, below.
- native-mapcar (100000/300000) +177.7 at min, +178.8 at 1000:
  trace_pending +140 and the collector's others: collections at N
  (base/head) 100k 5/5, 200k 8/8, **300k 10/11**, 400k 13/13, 500k
  16/16, 700k 21/22: the window boundary again.
- mapcar-bc +13.9 at min (a HashMap insert from a negative base
  figure, -6.7 -> 0.6), +2.0 at 1000: layout.
- string-match +4.0 at min (memcmp 19.0 -> 23.0), -0.1 at 1000:
  layout.

## The fault: a per-buffer C variable lost its slot after a load

NATIVE_BUFFER_SLOT, the DEFVAR_PER_BUFFER variables' forward to their
buffer fields, was set only in the GNU_NATIVE_PER_BUFFER_VARIABLES loop,
which moved with the syms_of_* steps; install_symbol restores C_SLOT
(and from it STORE_EFFECT, BUFFER_SLOT, STORE_CONVERTS) but not
NATIVE_BUFFER_SLOT, which a record does not carry (R17a5 admits it).
After a load fill-column and the others were no slots of the buffers,
and kill-all-local-variables took the ordinary buffer-local path for
each.  Lisp-visible state after `-Q' was the same (every symbol's
special-variable-p, local-variable-if-set-p, watchers, default-boundp,
local-variable-p printed by mapatoms in both: identical), which is why
the cli guards passed.  Test 8810e279 (fails on 71e81af9; the base
passes it by construction: its for_image marked them); fix 6e56aa18:
the slots are marked after mark_forwarded_variables in both kinds of
process.  pdumper 76 passed (the test among them); `new''s snapshot
unchanged; for_image's names: keys 1,130, C variables 304, other 1
(`us-ascii'), BUILTIN in `new' the same 1,437.

## The head (6e56aa18, bin/r450b) against bin/r449g

Startup (callgrind, env -i): 113,691,768 against 117,124,219
(-3,432,451); **construct for an image 3,030,400** (base 6,529,364);
pdumper_load 83,489,181 (base 83,488,976).

| probe | r449g | r450b | diff | by function (fn.py, PAD min / 1000) |
|---|---|---|---|---|
| native-funcall | 422.1 | 422.1 | +0.0 | |
| native-apply | 422.2 | 422.2 | +0.0 | |
| native-mapcar | 3,126.3 | 3,304.1 | +177.8 | 100k/500k: -0.4 / -0.1 (the probe's 100k/300k window holds one collection more: above) |
| mapcar-bc | 33,587.6 | 33,602.4 | +14.8 | -0.6 / -2.4 |
| interp-ignore | 2,964.6 | 2,962.1 | -2.5 | |
| lex-rec | 44,528.5 | 44,582.4 | +53.9 | -53.5 / -52.5 (trace_pending +18.5, mem_find and the conservative scan -60) |
| dyn-rec | 29,637.3 | 29,636.7 | -0.6 | |
| apply-11 | 1,259.6 | 1,259.7 | +0.1 | |
| callint | 1,106,079.7 | 1,178,822.9 | +72,743.2 | 200/1000: -554.2 / -798.5 (the probe's 200/600 window holds one collection more) |
| callint-p | 16,419.1 | 16,362.3 | -56.8 | |
| string-match | 2,566.7 | 2,570.7 | +4.0 | on r450 (the same code): memcmp +4.0 / -0.1: layout |
| killall | 33,821.8 | 33,820.4 | -1.4 | |
| replace-match | 30,289.4 | 30,291.3 | +1.9 | |
| upcase-unibyte | 7,675.4 | 7,651.4 | -24.0 | |
| startup | 117,121,019 | 113,700,708 | -3,420,311 | |

Extras: getnil 431.6/431.7, plistnil 299.7/299.7, get 174.7/174.7,
symname-nil 96.7/96.7, make-symbol 1,113.4/1,112.0, intern-new
3,652.1/3,646.7, priv-intern 3,102.7/3,101.7.

callint at 200/1000 by function: the interning's walks rise
(StandardBuckets::lookup +628.6, find_interned_in_buckets +511.4,
text_key +198.5: the dumped obarray's chain order is `new''s intern
order, which the move changed; R17a8 dumps the obarray), the
conservative scan and mem_find fall (-1,432): net below the base in
both environments.  callint and native-mapcar at the probes' own
windows: the head's startup conses less before the probe, so a
collection that falls just after the window's end in the base falls
just inside it in the head (the counts at each N above; the same
collections a unit over a wider window, per-collection cost unchanged).
**The common condition holds by function** (no probe dearer by
function in either environment; startup below the base); at the
probes' own windows callint and native-mapcar read dearer by one
collection's cost, which is the window, not the code.

## Checks (gate profile)

- pdumper library tests 76 passed (the slot test among them) on the
  fix's tree; 75 on 71e81af9; the slot test fails on 71e81af9.
- cli_parity `dump' and the symbol guards, 18 passed on 6e56aa18 (the
  round's guard among them), and on 71e81af9; the round's guard and
  round 446's two under EMAXX_GC_VERIFY=1 on 71e81af9's tree (3
  passed); the slot test under EMAXX_GC_VERIFY=1 on 6e56aa18 (passed).
- `new''s state (scratch snapshot): unchanged on 6e56aa18.
- clippy `--all-targets --all-features -- -D warnings' and rustfmt
  clean on 6e56aa18.
- The whole library suite was started on 71e81af9 (3 threads) and
  stopped by me after 817 tests (too slow beside the measurements): one
  failure, eval_02's byte_compile_file_reports_an_unwritable_target_like_gnu,
  which needs a read-only directory and fails as root (this session
  runs as root); the gate runs as another user.  The full gate is the
  landing side's.

## Status at hand-back

Commits: d25db172 (Test: the guard), 71e81af9 (the move and GNU's
order), 8810e279 (Test: the slots), 6e56aa18 (the slots marked in
every process).  Done: the stage's scope as the plan states it (every
part of construct GNU runs under `if (!initialized)' that defines
variables and tables runs in `new' only, after the mark; GNU's order
restored); construct for an image 3.03M (criterion < 3.5M).  **Not
held: the records criterion**, by 19 Lisp variables bound with C_SLOT
(records the load makes by name; options and costs above; option 1
taken pending the owner).  Left, in order: the owner's decision on the
19 (R17a5's C_SLOT admission maps them, or C_SLOT off names that are
not C variables as a fidelity item of its own); the full gate.

## Found, not this round's

- define_special_variable and define_per_buffer_special give C_SLOT to
  Lisp variables GNU defines with defvar/defcustom (the 19 above), where
  GNU's are SYMBOL_PLAINVAL.
- A probe's per-unit figure moves by a whole collection when startup's
  consing changes (callint, native-mapcar here): the windows N1/N2 are
  not whole collection periods.
