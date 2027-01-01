# Review of round 482: R17a7 under option B, stage B1 (wip/r482, c72edfd7..49ac1fc1)

Reviewed at 49ac1fc1 (ten commits; the tenth, the cost fix in
src/lisp/eval/variables.rs, came during the review and is covered in
questions 5 and 7).  No file of the worktree was changed and no commit made.
Scratch: /home/user/emaxx-work/scratch/r482rev/ (base/, head/ and head2/ are
`git archive` of c72edfd7, b52e30f5 and 49ac1fc1; NOTES.txt lists the rest).
GNU: /home/user/emacs at 636f166c, clean before and after.  Releases:
bin/u480a (base), bin/h482a (b52e30f5), bin/h482b (49ac1fc1's tree: the
committed diff is the overlay h482b was built with, byte for byte).

| Question | Verdict | Findings |
|---|---|---|
| 1 The tables | PASS | |
| 2 The regeneration test | PASS | |
| 3 The split | FAIL on one point | F3 |
| 4 The mechanical commits and the rework | FAIL on one point | F6 |
| 5 The kinds | FAIL on one point | F2 |
| 6 Behaviour | FAIL | F1, F5 |
| 7 Cost | PASS on the probes' condition | F4 |
| 8 The Darwin build | PASS as far as it can be seen; not run here | |
| 9 Rules | FAIL on two small points | F7, F8 |
| 10 Anything else | nothing more | |

## Findings, by weight

**F1 (medium).  `(garbage-collect)` answers differently; the stage says
nothing a Lisp program sees changes.**  After `-Q --batch`:

    base  u480a: (symbols 48 1135 4)  (strings 32 1748 420) (string-bytes 1 48722)
    head  h482b: (symbols 48 1103 15) (strings 32 1716 367) (string-bytes 1 48091)
    GNU        : (symbols 48 1737 0)  (strings 32 540 545)  (string-bytes 1 28674)

32 symbols and 32 strings fewer in use, 631 string bytes fewer (the summed
lengths of the 32 names): the 32 names off the lists are no longer interned
before construct's BUILTIN mark, so they are mapped symbols of the image and
not heap records.  The used count moves 32 further from GNU's and the free
count from 4 to 15 (GNU 0).  The same after a dump and load round trip
(1151/0 against 1119/5).  Neither the log nor the plan's "As built" note
says so; the plan's B1 says "B1 interns no name it does not intern today"
and puts the used count at B6.  Smallest correction: state it in the stage's
record (the note and HANDOVER) with the three lines above; no code.

**F2 (medium).  layout_neutral_property pays for the split, on a path no
probe has.**  buffer.rs 1401-1405 searches NEUTRAL (18 DEFSYM keys) and then
NEUTRAL_LISP (3 slot keys); c72edfd7 searched one array of 21.  A property
that is not among the 18 pays the first search's all_held call and a second
load of ACTIVE_KEYS before the three are tried: the fault 49ac1fc1 removed
from is_forwarded_eval_cell, left here.  Measured (env/fn.py, u480a against
h482b, PAD min; scratch q7/probes): a unit of one `put-text-property` and
one `remove-list-of-text-properties` of `font-lock-multiline` (one of the
three): 6,603.6 to 6,774.6, +171.0 (note_layout_properties +96.0,
all_held::<SymbolKey, 18> +74.0); the same of a property that is none of the
21: +22.6 (note_layout_properties +20.0; all_held 86 against 74 + 14).
note_layout_properties, which holds the function inlined, is 187
instructions in u480a and 232 in h482b.  Smallest
correction: one search of the 21 again (one load of ACTIVE_KEYS, one
all_held): a reader in types/symbols.rs over an array of each kind, or the
chain of `symbol.is (key)` in the old order, as buffer_field_slot is written.

**F3 (medium).  Six literal sites are not checked at compile time and
search the list at run time.**  `SymbolKey::new ("...")` and
`SlotKey::new ("...")` outside a constant are calls, not constants:
batch.rs 821, tty.rs 821 and 6553, test_support.rs 409 (DEFSYM names),
completion.rs 1607 and 1612 (`minibuffer-help-form`, `help-form`).
Evidence: (a) in the cut of the lists and checks (scratch cc/),
`fn site () -> SymbolKey { SymbolKey::new ("help-form") }` and
`SlotKey::new ("face")` compile ("rustc exit 0"), where the same in a `const`
stops with E0080: a wrong name there would panic when reached, not stop the
build; (b) h482b's activate_minibuffer_with_history holds two loops over the
354 slot names (`cmp $0x162`; the bytes of "minibuffer-help-form" and of
"help-form" compared one by one; the names are entries 321 and 320), run at
every minibuffer entry, about 3,800 instructions of callint's unit;
`<SymbolKey>::new` is a function of h482b, 1,099 instructions at startup
(1,929 in the base).  All six names are of the right kind today on both
targets.  B1's text counts the 14 literal `SymbolKey::new` as made at
compile time (part 1) and gives completion.rs two run-time searches; two
more are in the same function.  Smallest correction: write the six with
`symbol_key!` and `cached_symbol!`.

**F4 (low).  After 49ac1fc1 two functions of the forwarded variables are
still above the base on callint; the log's section 12 says none of the
keys' is.**  scratch/r482/fn/callint-b.txt (the owner's): 
update_forwarded_eval_cell +176.0 a unit (7,386.0 to 7,562.0),
load_forwarded_bindings +64.0 (7,448.0 to 7,512.0).  Measured again here
(callgrind with callers, 200 and 600 units): update_forwarded_eval_cell is
called 65 times a unit in both releases and costs 113.6 against 116.3 a
call; load_forwarded_bindings 8 times, 931 against 939.  Not layout: the
search of the thirteen compares the six DEFSYM keys first, so `quit-flag` is
found seventh where it was first (the disassembly's first compare is slot
0x348, quit-flag's, in u480a and 0xc20, inhibit-quit's, in h482b).  It is a
trade inside the round: the same function is 4,455 below the base at
startup and 3.0 a unit below on killall, and callint as a probe is 38,430
below.  The common brief asks that a trade be named with its figures.
Smallest correction: search in c72edfd7's order (the chain of `symbol.is`),
or name the trade in the record.  (char_table_id_from_var's +48.0 a unit on
callint is layout: one `nop` on its path, the instructions otherwise the
base's.)

**F5 (low).  `mapatoms` visits 26 symbols in another order.**  The names
are the same 17,833; 13 pairs of one bucket change places
(`mode-line-inactive` and `minibuffer-message-timeout`, `default` and
`null`, `line` and `standard-display-table`, ...), because the keys are
interned DEFSYMs first and the 32 later.  Against GNU's own order the head
is nearer: of GNU's consecutive pairs of names both hold, 128 are out of
order in the base and 118 in the head.  Not recorded.  Smallest correction:
record it with F1.

**F6 (low).  The plan's "As built" note: "882 sites, their lines
unchanged".**  Of the 882 `cached_symbol!` sites at the head, 852 stand on
lines c72edfd7 has; 25 are base sites whose lines 8ffba137 rewrote
(variables.rs 355-367's twelve, 1664, 4791-4795's three; keymap.rs
1460-1464; display.rs 4695; eval_01.rs 7437-7438; loading.rs 619, its layout
alone) and 5 are new (completion.rs 1430-1433, display.rs 7275).  0a2dc8d6's
message says the same of every slot site.  None of the 30 names an ERT test,
so the audit is not touched by it.  Smallest correction: "852 on unchanged
lines, 25 rewritten by the split, 5 new".

**F7 (low).  The guard's comment miscounts GNU.**  tests/cli_parity.rs (the
comment of the_names_the_key_list_alone_interned_stay_interned) and
9ace5e8f's message: "15 are DEFSYMs, 5 DEFUNs".  GNU has four DEFUNs among
the 32 (`format-message`, `record`, `run-hooks`,
`this-command-keys-vector`; `subr-primitive-p` in GNU's `-Q` answers t for
these four alone), and `record` is one of the 15 DEFSYMs.  By GNU's source:
15 DEFSYMs, 3 DEFUNs' names besides, 6 DEFVARs, 8 names only Lisp has.
Smallest correction: the comment's count.

**F8 (low; the log's section 11 already says it).**  Subjects over 72
columns: 0a2dc8d6 (77), f85d6bee (73); one body line of 0a2dc8d6 is 89
columns; f85d6bee's message calls print-integers-as-characters the fourth of
print_flag's flags, it is the third arm (print.rs 271-273).  Not amendable.

## 1. The tables: PASS

- Linux.  `make-docfile -d /home/user/emacs/src -g` over the 93 objects of
  compat/lispsym_objects_x86_64_unknown_linux_gnu.txt writes
  /home/user/emacs/src/globals.h byte for byte (`cmp` silent, 349,277
  bytes; `lispsym[1735]`).  The committed table's 1,735 entries are
  defsym_name[] of that globals.h entry for entry, in order (`cmp` of the
  two lists of names silent).
- The Linux list is `$(doc_obj)`: GNU make itself, over a copy of
  /home/user/emacs/src/Makefile included by a two-line makefile that prints
  `$(doc_obj)` (scratch q1/mk-linux), gives the committed 93 names in the
  committed order.
- Darwin.  The same command over the 86 objects of
  compat/lispsym_objects_aarch64_apple_darwin.txt gives `lispsym[1661]`,
  and its defsym_name[] is the committed table (`cmp` silent).  The list is
  make's `$(doc_obj)` of gnu/src/Makefile from
  docs/handover/2026-09-30-shared-reader-draft/gnu-macos-rebuild-20261001.tar.gz
  (86, same order), and also what make gives over the Linux Makefile with
  the plan's part 3 values of the variables: the two derivations agree.
  1,628 names are in both tables, 33 in Darwin's alone, 107 in Linux's
  alone, as the plan says.
- The generator, run here for both targets by /home/user/emacs/src/emacs,
  writes the two committed files byte for byte.
- The evidence limit is in the Darwin table's header (lines 11 to 16),
  copied by the generator from the list's `#` lines, so a regeneration
  keeps it.
- GNU's tree is read by the generator and the gate alone: the tables are
  committed files named by `#[path]` (types/symbols.rs 21-27); build.rs is
  not changed and names neither; LISPSYM_NAMES is read in the const block of
  types/symbols.rs and in anti_cheat.rs's gate.
- The generated doc comment's order (nil, t, unbound, error, lambda, then
  strcmp of the C names) is lib-src/make-docfile.c 625-655; lread.c 22 and
  5456 and globals.h 6354-6355 are as types/symbols.rs 16-20 says.

## 2. The regeneration test: PASS

- The real test, in the worktree at 49ac1fc1: `cargo test --profile gate
  -j2 --lib lispsym_names_match_fresh_regeneration`: 1 passed (also under
  EMAXX_GC_VERIFY=1).
- Mutations.  The gate reads the tree at env!("CARGO_MANIFEST_DIR"), so a
  mutated copy needs the crate built in the copy.  Instead the gate's own
  code was cut verbatim (repo_root, and anti_cheat.rs from LISPSYM_TARGET to
  the end of lispsym_names_match_fresh_regeneration) into scratch
  gate/harness.rs and compiled by rustc with CARGO_MANIFEST_DIR set to a
  scratch copy whose `../emacs` is a link to /home/user/emacs, the table
  compiled in from the copy.  Unmutated: "gate passed".  Each mutation alone:

| Mutation (scratch copy) | What the run printed |
|---|---|
| table: `"zero-width"` written `"zero-wide"` | panic at check 1: "committed table src/lisp/types/generated_lispsym_names_x86_64_unknown_linux_gnu.rs does not match fresh regeneration from compat/lispsym_objects_x86_64_unknown_linux_gnu.txt and the pinned checkout" |
| list: `xsettings.o` dropped | the same check 1 message |
| list: `doprnt.o` dropped (no DEFSYM in it: the table stays) | panic at check 2: "compat/lispsym_objects_x86_64_unknown_linux_gnu.txt is not $(doc_obj) of the sibling checkout's src/Makefile" |
| table: `"car"` and `"car-less-than-car"` exchanged | check 1 message |
| list: `frame.o` and `scroll.o` exchanged (make-docfile sorts: the table stays) | check 2 message |
| table: an entry added (`[&str; 1736]`, `"zz-added"`) | check 1 message |
| no sibling (`../emacs` removed) | "pinned GNU sibling checkout required for the lispsym names regeneration gate": a panic, no skip |
| sibling's globals.h with `"zero-wide"` at that index (a fake sibling of links; table, list and Makefile as committed) | panic at check 3: "src/lisp/types/generated_lispsym_names_x86_64_unknown_linux_gnu.rs is not defsym_name[] of the sibling checkout's src/globals.h" |
| sibling's Makefile with `NOTIFY_OBJ = inotify.o kqueue.o` | check 2 message |

- The Darwin arm simulated (LISPSYM_TARGET set by hand; a fake sibling with
  the retained Darwin Makefile and the globals.h make-docfile writes for the
  Darwin list): "gate passed", so makefile_doc_obj reads that Makefile too.
- Registered where the manifest's gate is: enforce_all_owned's list
  (anti_cheat.rs 3841-3844) and gate_tests (3991-3994).  openpgp-linux.yml
  133 runs `anti_cheat::gate_tests`; both workflows that build GNU build it
  in-tree at ../emacs and cache the whole directory, so make-docfile,
  src/Makefile and src/globals.h are there.
- `python3 tools/round_audit.py --base c72edfd7` at 49ac1fc1: "HARD
  findings: 0"; R4 the two statics, R5 two header lines, R6 the generator,
  the two lists and anti_cheat.rs, R2 six lines, R8 three assertion lines
  (conditions unchanged, the messages' arguments alone); "10464 changed
  lines; tests +2/-0; assertions +16/-3".  H1 does not fire: anti_cheat.rs
  is outside the audit's runtime code, as for the manifest's gate.

## 3. The split: FAIL on one point (F3)

- The lists (scratch lists.py).  KEY_NAMES had 1,130 names, none twice.
  Linux: 744 DEFSYM keys + 354 slot keys + 32 dropped.  Darwin: 731 + 353 +
  32 + inotify.c's 14 (no Darwin site).  No name is in two lists of one
  target; none is added.  Under `cfg`: 15 DEFSYM entries for Linux, 2 for
  macOS; slot entries `frame-title-format` and `icon-title-format` for
  Linux, `tool-bar-style` for macOS.  By script, every DEFSYM key of a
  target is an entry of that target's table and no slot key is; the 729
  common DEFSYM keys are in lispsym's order in both tables.
- The compile-time checks, on the lists, the checks, the two `new` and the
  two macros cut verbatim into one file (scratch cc/gen.py) and compiled by
  `rustc --emit=metadata`; unmutated it compiles for x86_64-unknown-linux-gnu
  and for aarch64-apple-darwin.
  - `"help-form"` moved from the slot list into the DEFSYM list:
    `error[E0080]: evaluation panicked: help-form`, "inside
    `defsym_key_is_no_lispsym_entry`".
  - `"face"` moved from the DEFSYM list into the slot list: `error[E0080]:
    evaluation panicked: face`, "inside `slot_key_is_a_lispsym_entry`".
  - a site `symbol_key!("help-form")`: "evaluation panicked: undeclared
    DEFSYM key (a name GNU has no DEFSYM for is a `cached_symbol!')"; a site
    `cached_symbol!("face")`: "evaluation panicked: undeclared slot key (a
    DEFSYM's name is a `symbol_key!')".
  - `frame-title-format`'s `cfg` line taken off the slot list: the Darwin
    check stops with "evaluation panicked: frame-title-format", the Linux
    one compiles.  A name twice in a list: "a name is listed twice".
  - The six sites of F3 are outside these checks.
- The 32.  The names KEY_NAMES had and neither list has are the 32 of the
  guard's NAMES.  No literal site of c72edfd7 or of the head names one
  (2,813 and 2,821 sites scanned), no `find`, `find_initial` or `contains`
  by name, none is in KEYBOARD_VARIABLES or completion.rs's old five.
  `intern-soft` of each: GNU `-Q --batch`, u480a, h482a and h482b print the
  same 32 lines, each name with its symbol, and again after a dump and load.
  The guard itself passes at 49ac1fc1 (`cargo test --profile gate --test
  cli_parity the_names_the_key_list_alone_interned_stay_interned`).
- Interned and marked as before.  intern_all_keys walks both lists
  (symbols.rs 1399-1406): 1,098 names on Linux, the 1,130 less the 32.
  eval.rs (construct, the BUILTIN mark) and alloc/symbols.rs differ from
  c72edfd7 by the macro's name alone.  Heap symbol records by
  `(garbage-collect)` after `-Q --batch`: 1,135 used in the base, 1,103 in
  the head, 32 fewer; the release image is 17,731,192 bytes against
  17,730,936 (F1 has what that shows to Lisp).

Note, not a finding: each `new`'s message sends the writer to the other
macro, so a name in neither list (a new key; an inotify name on Darwin) is
sent back and forth.  The first words are right.

## 4. The mechanical commits and the rework: FAIL on one point (F6)

- a46958b0 remade: `git archive 89a63b36`, the message's script run by
  python3 at the root (a `git` shim answering `ls-files` from the parent's
  tree; it printed 882), `cargo fmt`: `diff -r` with `git archive a46958b0`
  empty.  0a2dc8d6 remade from f85d6bee by the message's perl line and
  `cargo fmt`: `diff -r` empty.  Neither touches a path outside src and
  tests.  a46958b0 holds what its script does: the two renames by site,
  eight `use` lines made to import what the file names, intervals.rs's
  import of the type, lisp/mod.rs's `pub(crate) use slot_key;`.  0a2dc8d6
  is the two words exchanged wherever they stand (sites, the macros'
  definitions, `use` lines, comments).  All ten commits are rustfmt-clean
  (`cargo fmt --check` on an archive of each).
- Against c72edfd7 (scratch sites.py, cmp_sites.py, added_sites.py): 2,813
  literal sites before (`cached_symbol!` 2,799, `SymbolKey::new` 14); 2,821
  after (`symbol_key!` 1,925, `cached_symbol!` 882, `SymbolKey::new` 9,
  `SlotKey::new` 5; the two types' names stand on 11 and 7 lines).  By file
  and name no site is gone and eight are new: completion.rs's five constants
  and the three macOS arms.  Every `symbol_key!` site names a DEFSYM key of
  its target and every `cached_symbol!` site a slot key; the three macOS
  arms and inotify_mask_from_flags' 14 sites are the only ones whose kind
  differs by target, each under its `cfg`.  The slot sites' lines: F6.
- The name.  `print-integers-as-characters` stands whole on
  types/symbols.rs 263 (c72edfd7's 309, the same text) and print.rs 272
  (the same line), and on no added line of src, tests, tools or compat.
  Nothing is split, concatenated or built: a plain literal in the list, a
  plain macro call at the site.  As the audit reads the inventory it is the
  one key name of the 1,130 that is an ERT test's; no DEFSYM key's and no
  entry of either table is.
- The slot list is KEY_NAMES less the DEFSYM keys and the 32, in KEY_NAMES'
  order (equal as sequences).  Inside the list the round adds six lines,
  three comments and three `cfg` attributes, and no name.  The DEFSYM list
  of defsym_key_names.rs is 8ffba137's entry for entry.
- A way around the audit?  The audit's own text gives two ways out of a hard
  finding, "remove or justify in its record", and names what escapes it (a
  name the scan does not see whole).  Here the name is seen whole and the
  two lines are the base's own, so the finding is removed, by the form
  2a4a7c81 used before.  What it cost is in the record: 1,925 sites renamed
  where the design renamed 882, a slot list in an order that means nothing,
  and the plan says which later change meets the finding again.  Not a
  concealment.  That the finding could have been justified in the record
  instead, with the design's names kept, is the owner's to weigh.
- The note's other statements hold: 1,925, 7 and 11, print.c 2870, "no
  DEFSYM key's name is an ERT test's", the list's place and order.

## 5. The kinds: FAIL on one point (F2)

- No `dyn Key`, no enum of the two kinds, no test of a key's kind at run
  time (grep over the head).  `Key` has two required methods; the readers
  that take either kind take `impl Key` (bindings.rs 140, 169, 353, 971,
  1056; variables.rs' five; types.rs 426, 1383, 3037; mode_line.rs 355;
  syntax_scan.rs 1039; buffer_edit.rs 125; display.rs 4677); the rest are
  typed SlotKey (intervals.rs, detect.rs, composition.rs, files_process.rs,
  interactive.rs, long_lines.rs, redisplay_flags.rs, buffers.rs,
  display.rs's tick) or stay SymbolKey.  A slot is `&slots.defsyms[i]` or
  `&slots.slots[i]`, a constant offset from the pointer ACTIVE_KEYS holds:
  funcall_interpreted_lambda is the base's 805 instructions with other slot
  offsets and the callee's new name.
- 49ac1fc1.  is_forwarded_eval_cell's match of the name gives which array
  the name is of and that array alone is searched; the partition of the
  thirteen in the match is the two arrays' (six and seven), and
  every_forwarded_eval_cell_is_recognized_by_name_and_object fails if they
  part.  It is a branch on the symbol's name, which was there, not on a
  key's kind.  refresh_forwarded_eval_cells and load_forwarded_bindings walk
  the two arrays in turn in the order forwarded_eval_symbols gave.  No
  answer changes (the battery of question 6 is the same on h482a and
  h482b).  "Each variable's place in its array being no later than its
  place was" (the message) is true of all thirteen.
- What still pays for the split: layout_neutral_property (F2);
  update_forwarded_eval_cell's order and load_forwarded_bindings (F4).
  mouse_event_p's two chains compare the eleven in the old order and add
  nothing; mark_names is 861 instructions a collection below the base.
- The `cfg` sites: display.rs 7272-7275 (`symbol_key!` for Linux,
  `cached_symbol!` for macOS), eval_01.rs 7435-7444 (`cached_symbol!` twice
  for Linux, `symbol_key!` twice for macOS).  GNU: xsettings.c 1342 has
  Qtool_bar_style and the Darwin list has no xsettings.o; nsfns.m 3938-3939
  has the two title formats and the Linux list has no nsfns.o; xdisp.c
  37663, 37671 and 37820 have the three DEFVAR_LISPs in every build.
  Nothing but `cfg(target_os = ...)` is used.
- completion.rs.  Pushed: this-command-keys, then help-form,
  current-prefix-arg, minibuffer-history-position,
  minibuffer-history-variable (the array), then overriding-local-map;
  restored in that order (1441-1476), as c72edfd7's loop over the five
  strings did and as minibuf.c 723-734 and 1147-1156 do.  xdisp.c 37305 has
  Qoverriding_local_map.

## 6. Behaviour: FAIL (F1, F5)

Battery (scratch q6/battery.el; names given as strings): `intern-soft`,
`boundp`, `fboundp`, `special-variable-p`, the plist's length and `keywordp`
of twenty names of each list and of the 32; a digest of the same over all
744 and all 354; the obarray's counts by `mapatoms`, a digest of its sorted
names and one of its names in `mapatoms` order; `unintern` and `intern` of
`face` and `help-form`; `(garbage-collect)`; symbols-consed and gcs-done.
Run with `-Q --batch` on u480a, h482a, h482b and GNU, and again by each
binary on an image it dumped itself (`dump-emacs-portable`, then
`--dump-file`).

- u480a against h482b: two answers differ, the same two on the first load
  and after the round trip: `(garbage-collect)` (F1) and the `mapatoms`
  order (F5).  Everything else is the same: every row of the 72 names, both
  digests over the lists, obarray counts (17,844 symbols, 3,481 bound, 8,666
  fbound in the battery's run), the sorted names' digest, the
  unintern-reintern row, symbols-consed 18,020 and gcs-done 3.
- h482a against h482b: no answer differs.
- The round trip changes the 744's digest in the base, the head and GNU
  alike.

## 7. Cost: PASS on the probes' condition (F4)

The log's table is m2/probes/u480a.txt and h482b.txt.  Above the base
beyond the condition: mapcar-bc +12.3, callint-p +18.0, startup +3,347.

- callint-p: by function only glibc's memcmp rises, in three environments:
  +26.6 with PAD 0 and with none (the owner's), +30.0 with PAD 1000 (run
  here: 16,035.7 to 16,064.9).  Calls counted here on h482b (6,000 units):
  find_interned calls memcmp 90,843 times in both releases, 1,759,153
  instructions against 1,906,826 (19.4 against 21.0 a call); find_interned
  is the same 190 instructions in both.  The same calls, dearer by where
  the compared bytes lie.  Shown.
- mapcar-bc: the probe's spread.  Run here with PAD 1000: 33,494.7 to
  33,489.8 (-4.9), nothing by function above 2.7.  Shown.
- startup: +3,347 in the probes' environment, -5,396 in the other
  (111,474,338 to 111,468,942).  From the owner's callgrind outputs: mem_find
  +42,843 with 2,067 calls in both, standard_hash_entry +12,396 with 11,997
  calls in both; the keys' interning 51,965 against 50,493.  Spot check of
  the disassembly, u480a against h482b: mem_find is the same 396
  instructions (one jump table's address differs); standard_hash_entry the
  same 185 but for the offset of symbols_with_pos_enabled in the table
  (0x2478 to 0x2378, the 32 slots); find_interned,
  find_interned_in_buckets, StandardBuckets::lookup and text_key identical.
  So the rises are of what the same code is given: the image's objects lie
  in another order.  That order is the round's (the lists' new order), so
  the +42,843 stays with this head in every environment; the sign of the
  whole depends on the environment.
- killall: -2.7 with PAD 0 (the owner's) and with PAD 1000 (here);
  update_forwarded_eval_cell -3.0, nothing else.  callint: -38,430.
  lex-rec: -16.5.
- The rule of two environments (PAD min and 1000): the owner's two are
  PAD 0 and none, which differ by five bytes; the runs with PAD 1000 above
  are this review's.
- Whole binaries (scratch q7/fnhash3.py, every function's instructions with
  addresses taken off), by function name: of the base's 10,889 names 8,948
  are identical in h482b, 1,210 differ in numbers alone (slot offsets, table
  addresses), 576 in numbers and a callee's name; 128 differ in their
  instructions (45 longer, 45 shorter, 38 of one length), 27 are only in the
  base and 38 only in the head (the generic readers' second instances;
  activate_minibuffer_with_history out of line).  2,472,333 instructions
  against 2,474,063; the file is 9,904 bytes larger.
- Not on the probes: F2.  Not layout though the probe is cheaper: F4.

## 8. The Darwin build: not run here; nothing of the round fails as far as it can be seen

- Here: `cargo check -j2 --target aarch64-apple-darwin --lib` stops in
  lcms2-sys's build script ("cc: error: unrecognized command-line option
  '-arch'", '-mmacosx-version-min=11.0'): no Darwin C compiler or SDK.
- CI's macos-build job did run on b52e30f5 and on c72edfd7 (the logs are
  scratch/r482/macos.log and macos-base.log) and fails on both with the same
  errors: 21 in the lib, 28 in the lib's tests, the same files and lines
  but for three lines' shift in files_process.rs (MaybeUninit and
  ManuallyDrop not in scope, libc items Darwin lacks, StringObjectRef:
  From<&str>, file_io.rs 1464's mode).  None is of a key, a list or the
  const block.  rustc reports a failing const check beside such errors (a
  wrong list with an unresolved name and a mismatched type in one file gave
  E0425, E0080 and E0308 together), so their absence from the head's log
  says the Darwin lists' checks and the sites' kinds held there.  The
  stage's criterion ("in CI's macos-build job") cannot be read off a green
  job while the job is red at the base.
- Also for Darwin: the lists and checks cut out compile for
  aarch64-apple-darwin (731 and 353 against 1,661); by script every site's
  name is in the Darwin list of its macro but the 14 of the Linux-only
  inotify_mask_from_flags and the three Linux arms; outside those and the
  three macOS arms no key site stands in code not compiled for Linux (156
  such regions scanned), and the three arms feed symbol_value_key, which
  takes either kind.
- Left for a Mac: the stated limit (the Darwin table against the Darwin
  build's globals.h, by the gate), and the crate's Darwin build itself,
  which is not this round's.

## 9. Rules: FAIL on two small points (F7, F8)

- No `#[allow(`, `#[expect(`, `cfg_attr`, `#[ignore]` or `should_panic` on
  an added line; the audit's H4 to H7 are silent; tests +2/-0; the three
  changed assertions (variables.rs' tests) have the conditions they had.
- No attribution in any of the ten messages or on any added line; author
  and committer are the owner's on all ten.
- Nothing under .github, no change to tools/, build.rs, Cargo.toml,
  Cargo.lock or .cargo.
- Comments read against the code and GNU: the tables' headers, the two
  lists' headers, the macros', `Key`'s, completion.rs's two, variables.rs'
  (the arrays, the index, the two helpers of 49ac1fc1), display.rs's and
  eval_01.rs's `cfg` comments, purecopy.rs 265.  One misstates: F7.
- The two new statics are globals.h's defsym_name[], said where declared.

## 10. Anything else

Nothing beyond the findings.

## Outside the round

- CI's macos-build job (cargo check on macos-15) fails at c72edfd7 with 21
  errors in the lib, none of this round's (scratch/r482/macos-base.log).
- `(symbol-plist 'parent-frame)` after `-Q --batch` has two elements in GNU
  and none in the base or the head.
- rustfmt leaves primitives/loading.rs 616-624 as written (a line it cannot
  break), so two layouts of it pass `cargo fmt --check` (the log's).
