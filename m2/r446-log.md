# Round 446: the mirrors plan's stage R17a, image symbols mapped (M2, A4.1)

Worktree /home/user/emaxx-r446, branch wip/r446, from 17684a13 (round 445
landed with round 444's CI).  Plan: docs/plans/mirrors-registries.md R17
(R17a), §0 item 7, §1.10, §2.5, §3's preamble, §4 T1-T3.  GNU:
/home/user/emacs (636f166c).  Base release: bin/r445f (17684a13's code).
The plan's figures and names are stale (written before rounds 410-445);
the census below replaces them.

## Census (before any change)

Method: the base code with a scratch tally (not committed;
scratch/r446/census.patch, census2.patch), a gate build, its own image
built by tools/build-image.sh (the same Lisp as bin/r445f's image: 18,001
symbols, hot 10,972,980 bytes), the tally printed by the dumper per symbol
and by the loader per object kind.  Startup profile: callgrind of
`-Q --batch --eval nil' under env -i (scratch/r446/startcg.sh), bin/r445f
against GNU's src/emacs.

### Symbols: 14,167 mapped, 3,834 records

Every record but the private and uninterned ones is refused for BUILTIN
(alloc/symbols.rs's image_state); no symbol that is not BUILTIN is
refused for a C variable's bits or a watcher.  By the bits each record
has (several at once):

| records | state bits |
|---|---|
| 2,651 | BUILTIN alone |
| 243 | BUILTIN, CONSTANT (keywords) |
| 653 | BUILTIN, C_SLOT (a C variable whose value is the cell) |
| 5 | BUILTIN, C_SLOT, CONSTANT |
| 60 | BUILTIN, C_SLOT, NATIVE_BUFFER_SLOT (DEFVAR_PER_BUFFER; 7 of them TRAPPED_WRITE, 2 BUFFER_SLOT) |
| 16 | BUILTIN, C_SLOT, TRAPPED_WRITE |
| 14 | BUILTIN, C_SLOT, KBOARD_FORWARD |
| 19 | BUILTIN, C_SLOT, FORWARD: 7 counters, 6 Obj, 4 Bool, 1 Int, 1 StaticBool (5 of them STORE_EFFECT) |
| 2 | BUILTIN, C_SLOT, STORE_EFFECT or STORE_CONVERTS alone |
| 167 | private obarray (interned 1) |
| 4 | uninterned |

Of the 3,663 BUILTIN records (all of the initial obarray), measured at
the load (does `Interpreter::for_image''s construction already hold the
name when the record is read):

- **2,016 do not exist before the load**: the loader makes each from its
  record (symbol_of_record's intern_name misses).  They are BUILTIN only
  in the dumping process, whose `Interpreter::new' also runs
  define_static_symbols (the DEFSUBRs and DEFSYMs: `car', `recursive-edit',
  `escape-glyph', `x-hide-tip' ...), which `for_image' skips.
- **1,647 exist before the load** (878 without a C variable: the cached
  keys, `cons', `let', `:key', `coding-category-*' ...; 769 with one:
  every name of gnu_c_forwarded_variables, which mark_forwarded_variables
  interns in both modes).  for_image's obarray holds 1,649 symbols at the
  load (these and nil and t); the image lists all of them (none
  unlisted).

### Other objects the loader rebuilds or installs one by one

From the loader's object starts (Loader::load's kinds): 3,834 symbol
records; 24 obarrays (the initial one, filled from its list of 17,832
symbols, and 23 private ones made and filled from their bucket words);
87 native compilation units (NativeUnitRef::new, reopened by
load_dumped_code, where GNU's RELOC_NATIVE_COMP_UNIT updates the mapped
unit); 4 buffers, 12 markers and 4 overlays (BufferRef::for_restore,
load_buffer); 19 string interval trees (load_text_properties); 1 frame
(made dead, as GNU nils frames); nil's and t's cells (2, copied as
GNU's); the empty string and the zero vector (the process's own); 51
root groups converted from Lisp values back into host tables
(install_root_group) and the root slots.  Mapped: conses, strings,
vectors and records, char tables, bool vectors, native subrs, hash
tables (thawed), floats, 14,167 symbols.

### The load's instructions (startup, callgrind)

Whole startup: base 119,950,556, GNU 153,956,825.  pdumper_load: base
86,312,818, GNU 53,288,112.  Native code's part: base load_dumped_code
20,756,718; GNU's is inside dump_do_dump_relocation (dynlib_open_for_eln
7.8M, load_comp_unit 1.2M, Fload 1.8M ...).  Interpreter::construct
(for_image) 6,534,577; GNU runs no syms_of_* or init_*_once after a load.

Base, by function (inclusive, calls):

| function | instructions | calls |
|---|---|---|
| Loader::load | 51,754,758 | 1 |
| relocate_conses | 12,837,184 | 1 |
| relocate_vectors | 12,620,618 | 1 |
| SymbolName::file_image (the obarray's filing) | 2,395,462 | 14,167 |
| thaw_hash_tables | 2,220,294 | 1 |
| install_root_group | 2,014,761 | 51 |
| Loader::value_at | 1,773,417 | 21,837 |
| register_image_blocks | 1,521,180 | 6 |
| relocate_symbols | 1,227,924 | 1 |
| symbol_of_record (intern_name 822,864) | 923,093 | 3,834 |
| install_symbol | 1,314,309 | 3,834 |
| restore_dumped_order's set (SipHash hash_one) | 5,242,608 | 35,664 |
| restore_dumped_order's name_bucket, symbols, reset | 721,582 + 569,129 + 262,664 | |
| pdumper_load's own instructions (install_image's records map, the counters' scan of the records) | about 3.8M | |

The symbols' part beyond the relocation GNU also does (relocate_symbols)
is about 11.6M: the filing (file_image 2.40M), the dumped order's
restoration (6.80M), the records (symbol_of_record 0.92M, install_symbol
1.31M) and their field reads.  GNU: pdumper_load 53.29M, of which
dump_do_dump_relocation 47.74M (597,765 relocations, native units
included), thaw_hash_tables 1.22M, its own about 3.6M; nothing per
symbol but relocations.

## What GNU's load does per symbol (pdumper.c, emacs.c)

A dumped Emacs runs no syms_of_* and no init_*_once: emacs.c:1966's
`if (!initialized)' block (init_obarray_once, init_buffer_once ...),
2033 (syms_of_comp), 2181 (syms_of_callproc) and 2313 (syms_of_lread
... every syms_of_*) are skipped, so every symbol, its forward and the
obarray come from the dump.

- **An ordinary symbol** (a heap symbol, SYMBOL_PLAINVAL): dump_symbol
  (2449) writes struct Lisp_Symbol: the header bits copied (redirect,
  trapped_write, interned, declared_special, pinned), name, val.value,
  function and plist by dump_field_lv, next by dump_field_lv_rawptr.
  The load relocates those words in place (dump_do_dump_relocation
  5367: a Lisp_Object reloc's default case, dump_make_lv_from_reloc;
  next by RELOC_DUMP_TO_DUMP_PTR_RAW, or RELOC_DUMP_TO_EMACS_PTR_RAW to
  a lispsym entry).  The symbol is already in its bucket's chain:
  dump_obarray (2775) dumps the struct and dump_obarray_buckets (2752)
  its 2^size_bits bucket words.  Nothing else.
- **A forwarded symbol** (SYMBOL_FORWARDED): val.fwd is a raw pointer
  fixup to a dumped forward object (dump_symbol 2505, 2527;
  dump_pre_dump_symbol 2426 for lispsym's): DEFVAR_LISP's Lisp_Objfwd
  (dump_fwd_obj 2304: the C variable's value by an emacs relocation,
  dump_emacs_reloc_to_lv, unless it is staticpro'd and dumped as a
  root), DEFVAR_INT's Lisp_Intfwd (dump_fwd_int 2276: the value by
  RELOC_EMACS_IMMEDIATE), DEFVAR_BOOL's Lisp_Boolfwd (dump_fwd_bool
  2290, likewise), each with its variable's address as an emacs pointer
  (dump_field_emacs_ptr, RELOC_DUMP_TO_EMACS_PTR_RAW: value +=
  emacs_basis () at 5377); DEFVAR_PER_BUFFER's Lisp_Buffer_Objfwd
  (dump_fwd_buffer_obj 2321: the slot's offset and the predicate; the
  values are the buffers' slots); a kboard variable's
  Lisp_Kboard_Objfwd (dump_fwd_kboard_obj 2337: the offset alone; the
  load makes the initial kboard anew, syms_of_keyboard_for_pdumper
  13910 -> allocate_kboard (Qt) 13937, so its fields are
  init_kboard's, not the dump's).  The load: the same relocations,
  RELOC_DUMP_TO_DUMP_PTR_RAW for val.fwd (5385), the emacs relocations
  for the variables' values (dump_do_emacs_relocation 5536).
- **A C-defined symbol** (a lispsym entry, DEFSYM): dump_object_emacs_ptr
  (932) puts it on the copied queue; dump_hot_parts_of_discardable_objects
  writes its forward or blv in the hot section (dump_pre_dump_symbol),
  dump_drain_copied_objects (3392) writes its struct Lisp_Symbol in the
  discardable section with RELOC_EMACS_COPY_FROM_DUMP (1510).  The load
  relocates those words (EARLY_RELOCS) and memcpys them into lispsym
  (5544), next included, then discards the section.  A C-defined symbol
  that is not a DEFSYM (a DEFVAR's or DEFSUBR's name interned by
  intern_c_string) is an ordinary heap symbol and mapped.
- **Uninterned and private-obarray symbols** are ordinary symbols to
  dump_symbol, mapped where they lie; a private obarray's buckets are
  dumped with it (dump_obarray_buckets) and its chains are the symbols'
  `next' words.

## Tests (committed before the change)

70a88675, two cli_parity tests on one dumped session (dump_and_probe,
SYMBOL_KINDS_DUMP): an ordinary symbol (value, function, plist), an
alias, a watched variable, an uninterned symbol, a private obarray's
(two symbols), a C function's plist (`car'), a defvar-local, and a C
variable of each forward kind set from Lisp before the dump:
overriding-plist-environment (Emaxx's Obj forward, read by Fget),
print-quoted (DEFVAR_BOOL, read by print), max-lisp-eval-depth (Int
forward, read by eval), undo-inhibit-record-point (Bool forward),
fill-column and case-fold-search (DEFVAR_PER_BUFFER; the second read
by search), last-command (kboard).

- symbols_of_every_kind_answer_as_gnu_s_after_a_dump_and_a_load: the
  dumped values; value, function and plist of each kind;
  special-variable-p and local-variable-if-set-p; buffer-local values
  in two buffers; C's reads after a set from Lisp.  **Fails on the
  base in one place**: last-command is the dumped `zz-cmd', GNU's nil.
  GNU's Lisp_Kboard_Objfwd holds an offset alone (dump_fwd_kboard_obj)
  and the load makes the initial kboard anew (syms_of_keyboard_for_pdumper
  -> allocate_kboard (Qt) -> init_kboard), so every KBOARD variable is
  init_kboard's after a load; Emaxx wrote each one's value in its
  record and install_symbol stored it into the kboard.
- interning_and_mapatoms_find_each_dumped_symbol_once_after_a_load:
  intern and intern-soft of each dumped name find the dumped symbol
  (an uninterned one is not found), mapatoms visits each symbol once
  and visits the dumped ones, the private obarray's mapatoms and
  intern, intern after unintern.  A guard: the base answers as GNU.

## The kboard fault (commit after the test)

The dumper writes a kboard variable's val as unbound (dump_fwd_kboard_obj:
the offset alone), the installer keeps the loading process's kboard's
value (made by for_image's construction as init_kboard makes it: the
fourteen fields nil but the two keymaps), and init_kboard's one step
that depends on the dump is done at the load: local-function-key-map's
parent is the loaded function-key-map (Fset_keymap_parent at
keyboard.c:12599, which runs at the load).  The four dump tests pass
(the two above, the alias and nil/t tests of round 445).

## The central question: what for_image makes before the load

GNU's structure: a dumped Emacs makes nothing the dump provides
(emacs.c's `if (!initialized)' blocks); its lispsym entries exist in the
executable and receive their dumped contents by copy
(RELOC_EMACS_COPY_FROM_DUMP); every other symbol is mapped.

Emaxx's Interpreter::for_image is `construct (true)', the whole
constructor (eval.rs 8214-9984, about 1,770 lines) minus two blocks
(the oracle's printed defaults at 9106, define_static_symbols at
9950).  At startup it costs 6,534,577 instructions; of them at least
3.3M make symbols and their state that the image then overrides:
define_special_variable 915,399 (563 calls), the obarray's walks for
the builtin marks 872,508 (StandardBuckets::symbols, twice), the keys'
interning 584,118 (1,073), intern_str 417,777 (696), find_interned
413,323 (2,050), set_c_slot 131,377 (2,253).  What it makes before
the load, by kind:

1. **1,647 symbols** (and nil and t), each found by name at the load
   and installed field by field (install_symbol), by the census above:
   the cached keys (lisp.h's Qsymbols, KEY_NAMES), every name of
   gnu_c_forwarded_variables (mark_forwarded_variables, in both
   modes), and the names construct defines or binds.  The host state
   construct builds holds them by identity and is not dumped or not
   overridden: the per-editor key slots (SymbolKey, filled at first
   use: 1,073 at construction), the forwards of the 19 FORWARD and 14
   KBOARD_FORWARD symbols into this editor's CVariableCells, kboard and
   the process's counters, the initial frame's parameter alist
   (`minibuffer'), the first buffers' local bindings, the terminal and
   its kboard.  Mapping the image's cells for these names displaces
   the constructor's: every such reference would then name an
   uninterned symbol.
2. **The initial obarray** (StandardBuckets), filled by construction,
   then refilled by file_image (14,167) and laid out again in the
   dumped order (restore_dumped_order, 6.8M).
3. **Host objects held in variables** (keymaps, char tables,
   features, charset-list ...), made by define_special_variable and
   then replaced by the image's values.
4. **Process resources**: the terminal, the initial frame and its
   windows, the first buffers, CVariableCells and the kboard.  GNU
   makes the equivalents after the load (init_display,
   init_window_once_for_pdumper, init_buffer, allocate_kboard in
   syms_of_keyboard_for_pdumper); Emaxx keeps them made before.

Whether GNU's structure can hold: nothing in Rust's soundness forbids
the constructor making no symbol the image provides (the key slots are
already filled lazily, and a forward can be a relocated word, as R1
and R2 made them).  It cannot hold without moving construct's symbol
making after the load (or skipping it in image mode) and building the
process resources after it, as GNU's init_* do; that is a rewrite of
the constructor's order, which the plan does not stage (R17a assumes
the builtin symbols can simply be admitted once forwards are
relocatable).  The smallest GNU-shaped form that holds today is the
lispsym form: what exists before the load is copied into, everything
else is mapped.  That is the decision this stage needs (below).

### The 2,016 that are not made first

The dumping process (temacs, `Interpreter::new') marks BUILTIN every
symbol interned when its constructor ends, define_static_symbols' 2,016
DEFSUBR and DEFSYM names included; the loading process
(`for_image') makes none of them, so the loader makes each from its
record.  They are mapped in GNU (a heap symbol interned by
intern_c_string) and could be here, once BUILTIN means what exists
before the load: `new' would mark its builtins before
define_static_symbols, as for_image's construction ends.  It changes
one other thing, which is a choice: a load into a process made by
`new' (the library's tests load images into Interpreter::new()) then
meets a mapped `car' whose name the target already holds unmarked, and
file_image refuses it ("already a symbol of this process") unless the
displacement of a construction's symbol is allowed for every symbol,
not only for a builtin one.

## Decision needed (not taken): the builtin symbols and the obarray

Options, with the costs measured above (base startup; GNU's
pdumper_load 53.29M, Emaxx's 86.31M with 20.76M of native code):

- **A. GNU's structure: for_image makes nothing the image provides.**
  The constructor's symbol making and host objects of kinds 1-3 move
  after the load or are skipped in image mode; process resources are
  made after the load as GNU's init_* make them; every symbol is
  mapped, records only for lispsym (nil, t).  Saves at the load the
  1,647 records' lookups and installs (part of symbol_of_record
  0.92M and install_symbol 1.31M), the filing and the order's
  restoration (2.40M + 6.80M, with the buckets dumped), and up to the
  3.3M of construction above.  Cost: a rewrite of construct's order
  (1,770 lines, every define_special_variable and key use audited for
  what the image supplies), several rounds; risk in every host table
  that holds a symbol by identity.
- **B. The lispsym form: the 1,647 are copied in, everything else
  mapped.**  The records shrink to the symbols that exist before the
  load (and nil and t); the 2,016 and the 171 private and uninterned
  ones are mapped; a record's cell is copied in as
  RELOC_EMACS_COPY_FROM_DUMP copies a lispsym entry, its `next'
  included, so the initial obarray's buckets can be dumped (2^15
  words, as dump_obarray_buckets) and taken whole at the load, the
  chains running through the mapped cells' relocated `next' words and
  the copied ones; file_image and restore_dumped_order go.  Expected
  saving at the load about 10M of the 65.5M (non-native): the filing
  2.40M, the restoration 6.80M, about half of the records' 2.2M.  The
  constructor's 6.5M stays; the copy finds its target by name (1,647
  lookups, about 0.4M), since the cells are heap cells whose
  addresses are this process's.  Requires the displacement choice
  above for loads into `new'.
- **C. The keys as lispsym entries** (the plan's §2.2: "every DEFSYM
  can be a LISPSYM entry, dumped by index"): the 1,130 key symbols
  static cells, copied in by index (no lookup), the other 517 as in B.
  Cost: lispsym's contents follow the active editor (round 445), so
  each switch of the active editor copies 1,133 cells each way
  (about 108 kB; a batch start switches twice, tests constantly)
  where it copies 3 today; the key slots become process-wide.

### The fix's second form (b889c09b)

The first form (0c820aa3) tested every record for a kboard forward:
install_symbol +23,444 instructions at startup (+6 a record) and
pdumper_load's own +19,972 (install_image's loops, inlined, one more
instruction an obarray entry), startup 119,997,563 against the base's
119,948,766; moving the test to the unbound records alone left +4/record
(119,953,6xx).  It also kept bound a kboard variable the dumped session
had voided, where GNU's set_internal makes such a symbol
SYMBOL_PLAINVAL (data.c 1785) and it is void after the load.  Now: the
dumper writes a void kboard variable's record plain (the installer
detaches it, as any C variable dumped plain); install_symbol is the
base's; after the records init_kboard_after_load binds each of the
fourteen KEYBOARD_VARIABLES still forwarded again to the loading
kboard's field (one test each) and sets local-function-key-map's
parent.  Checked by hand against GNU and the base (scratch/r446/edge):
a dumped `(makunbound 'last-command)', `last-repeatable-command' set,
and a local function key binding: GNU and the head (nil t nil t nil),
the base (nil t zz-rep t [zz-target]).

## Measurements (bin/r446d = b889c09b; base bin/r445f, measured again
## in this session as r445f-r446; round 445's own base figure last)

| probe | base | head | base (r445) |
|---|---|---|---|
| native-funcall | 422.2 | 422.1 | 422.2 |
| native-apply | 422.2 | 422.1 | 422.2 |
| native-mapcar | 3,207.2 | 3,207.1 | 3,207.0 |
| mapcar-bc | 33,583.9 | 33,593.8 | 33,602.1 |
| interp-ignore | 3,035.8 | 3,035.8 | 3,035.9 |
| lex-rec | 45,997.6 | 45,999.3 | 46,007.1 |
| dyn-rec | 29,637.7 | 29,636.8 | 29,637.3 |
| apply-11 | 1,259.8 | 1,259.7 | 1,259.6 |
| callint | 1,120,770.1 | 1,120,695.9 | 1,120,344.8 |
| callint-p | 17,135.9 | 17,122.3 | 17,123.6 |
| string-match | 2,566.6 | 2,570.7 | 2,566.6 |
| killall | 33,820.8 | 33,820.6 | 33,821.6 |
| replace-match | 31,079.9 | 31,079.9 | 30,959.9 |
| upcase-unibyte | 7,941.9 | 7,941.8 | 7,941.9 |
| getnil | 431.7 | 431.7 | 431.6 |
| plistnil | 299.7 | 299.7 | 299.7 |
| get | 174.7 | 174.7 | 174.7 |
| symname-nil | 96.7 | 96.7 | 96.7 |
| make-symbol | 1,190.2 | 1,190.0 | 1,190.1 |
| intern-new | 3,728.8 | 3,728.7 | 3,728.8 |
| priv-intern | 3,178.8 | 3,178.7 | 3,178.8 |
| startup (probes.sh) | 119,948,766 | 119,945,293 | 119,945,226 |

Startup by startcg.sh, twice each: base 119,948,866 and 119,949,698,
head 119,932,025 and 119,929,987.  Two probes read above the base by
more than 2: string-match (+4.1) and mapcar-bc (+9.9; the base binary
itself reads 33,583.9 here and 33,602.1 in round 445's session).
fn.py, base against head, PAD min and 1000: string-match 2,570.6 ->
2,570.6 and 2,566.6 -> 2,566.7 (no function differs); mapcar-bc +4.1
and +2.0, the only functions above 0.5 being the SipHash
HashMap<String, i64, RandomState>::insert (+5.8 and +0.3, its random
keys: the base's own count moves -3.3 and +3.8 between the
environments) and pdumper_load (+3.1 in one environment, the startup
that the two loop counts do not cancel exactly); no function of the
loop rises.  So neither is the change's.

## Status at hand-back

Done, in order: the census (above); GNU's load per symbol kind
(above); the two tests (70a88675; one guard, one fault); the kboard
fault fixed (0c820aa3, b889c09b); the release build r446d and the
probes; clippy -D warnings and rustfmt clean; the four dump tests pass
plain, the two new ones under EMAXX_GC_VERIFY=1; the pdumper, kboard,
image and dump library tests (first form: 101 passed, 1 failed,
dump_emacs_portable_restores_context_and_reports_native_image_limit,
which fails alone on this container with the same iso-2022-7bit charset
order, NOTES.md 92-98).

Not done (the stage's decision is needed first, above): every R17a
bullet.  mapped_symbol_state and image_state admit no more symbols;
the records are still 3,834 (the 2,016 not made first and the 171
private and uninterned ones could be mapped without the decision on
the 1,647, but the first needs the displacement choice for loads into
`new', and the second converts three library tests that assert a
rebuilt uninterned symbol (pdumper/tests.rs 1052, 3953-4040), so they
wait with it); install_symbol's per-field install stays for all
records; the initial obarray's buckets are not dumped (they need the
copied-in `next' of option B).  The load's figures are unchanged by
the round (pdumper_load as the census, startup 18,000 lower from the
kboard fix's shorter install_image).

In order, once the decision is made (option B, say): (1) BUILTIN as
what exists before the load (construct marks before
define_static_symbols; a load into `new' displaces a construction's
symbol, or tests load into for_image); (2) private and uninterned
symbols mapped (interned bits and `next' in the mapped header, the
three tests converted); (3) records copied in with their `next'; (4)
the initial obarray's 2^15 bucket words dumped and taken at the load,
file_image and restore_dumped_order gone; (5) the forwards of the 33
FORWARD and KBOARD_FORWARD symbols as relocated words, if option A or C
maps them.

On b889c09b the same library filters (pdumper, kboard,
keyboard_variable, terminal_local, image, dump): 136 passed, 1 failed,
the same known test with the same difference (iso-2022-7bit's charset
ids 40 41 52 53 moved after 64).

## Found, not this round's

- Emaxx's makunbound of a kboard variable keeps it forwarded
  (SymbolCell::take_value clears VALUE_PRESENT), where data.c's
  set_internal makes a voided forwarded symbol SYMBOL_PLAINVAL (1785).
- After -Q, Emaxx's function-key-map prints its first entries
  (right-fringe, left-fringe) in another order or with other contents
  than GNU's (vertical-line, tab-line touchscreen entries); seen in
  scratch/r446/edge, not examined.

## After the hand-back: the decision and the plan (a8f8a351)

The coordinator decided option A (GNU's structure); images load into
for_image only, the library's loads into `new' convert, no
displacement rule; the keys stay per-editor slots filled at first use.
Planning only (the gate ran on b889c09b; no build, test or probe).
docs/plans/mirrors-registries.md's R17 now stages R17a1-R17a8 with the
census figures, GNU's references (emacs.c 1967-2019, 2313-2530, the
init_* lines, the *_for_pdumper hooks), tests, savings and criteria;
R17b recorded as done (round 410); risks (host tables holding symbols
by identity, T2's lists, T6) and the two findings under "Found, not
staged".
