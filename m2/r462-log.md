# Round 462: the D4 plan's stage S12, `symbol-name', `symbol-plist' and `keywordp' as word entries (M2, D4)

Worktree /home/user/emaxx-r462, branch wip/r462, from b9271248 (round
461's code, 63f44e98's build, and the CI notes of rounds 459 and 460).
Plan: docs/plans/d4-native-subrs.md 2.5, 5.2 (`native-symbol-name',
`native-plist', `native-keywordp', `native-funcall-subr'), 5.3, S12
(5.4) and 5.7.  GNU: /home/user/emacs (636f166c).  Base release:
bin/b462.  Scratch: scratch/r462/.  `rt' = src/lisp/native_comp/runtime.rs.

GNU (data.c, lisp.h):

- Fsymbol_name (818): CHECK_SYMBOL (symbol), then SYMBOL_NAME, which is
  XSYMBOL (sym)->u.s.name.  Compiled (objdump of the oracle, 0x1ded10):
  `endbr64; test $7,%dil; je L; ...; L: lea lispsym(%rip),%rax; mov
  0x8(%rdi,%rax),%rax; ret' -- 6 instructions for a bare symbol; any
  other tag reads symbols_with_pos_enabled, then SYMBOL_WITH_POS_P, else
  Fsymbol_name.cold (wrong_type_argument).
- Fsymbol_plist (810): the same with u.s.plist (offset 0x20); 6.
- Fkeywordp (380): `SYMBOLP (object) && SREF (SYMBOL_NAME (object), 0)
  == ':' && SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P (object)'.  Compiled
  (0x1dc760): for a bare symbol `endbr64; mov; test $7; je; lea lispsym;
  add; mov 0x8(name); mov 0x14(data); xor; cmpb $0x3a,(data); jne; ret'
  -- 12 for a symbol whose name does not begin with a colon (the probe's
  `foo'), 17 for a keyword (movzbl, and $0x60, cmp $0x40, mov $0x30,
  cmove).  SREF reads SDATA[0], the terminating NUL of an empty name;
  no length test.
- lisp.h SYMBOLP (1114): BARE_SYMBOL_P (x) || (symbols_with_pos_enabled
  && SYMBOL_WITH_POS_P (x)); XSYMBOL (1158) takes the positioned
  symbol's sym when the word is not a bare symbol.  BARE_SYMBOL_P is the
  tag alone, so GNU's Qunbound (lispsym's entry 2) is a symbol.

## 1. The guard

What exists already:

- cli_parity `native_fixed_arity_subrs_answer_and_signal_as_their_defuns'
  (round 455): native `symbol-name' of foo, nil, :kw, 5, "foo",
  (make-symbol "un"); `symbol-plist' of a planted symbol, one with no
  plist, 5.  Natively compiled only, symbols-with-pos-enabled nil only.
- rt's `GNU_WORD_ENTRY_ANSWERS' (round 377, GNU's printed answers):
  `keywordp' of :foo, foo, nil, t, (intern ":"), (intern ""),
  (intern ":é"), (make-symbol ":k"), (make-symbol "k"), a private
  obarray's :x and y, an uninterned keyword, positioned :foo, foo, an
  uninterned :k and a private :x, a string, 5, a cons, a vector; both
  settings.  The entry called with the words, not from compiled code.
- rt's `word_level_entries_agree_with_their_primitives' (S0): `keywordp'
  over `sample_objects', both settings.  `symbol-name' and
  `symbol-plist' cannot be listed there before the stage: the test
  asserts that its lists are the generator's selection.
- types.rs `is_keyword_reads_the_name_and_the_interned_field': interned,
  uninterned, private and positioned names, the empty interned name.

Not covered: `symbol-name' and `symbol-plist' of t, an uninterned `:k',
a private obarray's symbol, empty names, positioned symbols (either
setting), a cons or a vector; byte-compiled and interpreted callers;
`keywordp' from compiled code at all; plists set by `put' and
`setplist'; the debugger at the subrs' signals; `is_keyword' of nil, t
and an uninterned empty name.

Added (one commit, "Test: ..."):

- cli_parity
  `native_byte_compiled_and_interpreted_symbol_name_plist_and_keywordp_answer_as_their_defuns':
  thirteen bare symbols (nil, t, :zz-kw, (make-symbol ":k"), a private
  obarray's :k, zz-sym, (make-symbol ""), (intern ""), (intern ":"),
  (intern ":é"), (intern "é:"), an uninterned keyword, a symbol whose
  name `aset' made begin with a colon), each again with a position, and
  "zz", 5, (a . b), [a b]; each subr from a native function with a
  handler of its own, one with none (caught outside), native `funcall'
  of a variable and native `mapcar' (Ffuncall's subr arm calls the
  subr's function word, the generated entry), byte code and the
  interpreter; symbols-with-pos-enabled nil and t; then `symbol-plist'
  after `put' on every bare symbol and after `setplist'; then the
  debugger (debug-on-signal, `internal-when-entered-debugger' reset)
  at the signal of each subr's own path, of 5 and of a positioned
  symbol, with the four frames outside it.  304 rows.  nil's and t's
  plists are set by the program first: GNU's image gives nil keyboard.c's
  modifier cache (event-symbol-element-mask, event-symbol-elements,
  modifier-cache), Emaxx's image does not (found, not this round's).
  GNU and the base (bin/b462) print the same, plain and under
  EMAXX_GC_VERIFY=1 (scratch/r462/guard/g.el).
- rt `symbol_name_and_symbol_plist_entries_agree_over_the_samples': the
  entry against the primitive of every sample, both settings, before,
  after `put' and after `setplist' on each bare symbol sample, each bare
  symbol answering a name and (after the first step) a plist.
- `sample_objects' gains nil with position, an uninterned and the
  interned symbol whose name is empty (every entry of the S0 harness is
  compared over them).
- `is_keyword''s test: an uninterned empty name, nil and t.

The guard is 6b88150e.

## 2. The stage

### Before (b9271248)

- `symbol-name' (native_subr_1313) and `symbol-plist' (1314) were
  general entries, `call_fixed_subr(N, ENTRY_N, [arg_0])': ACTIVE_CALL's
  load and null test, the argument stored for a slice, the interpreter
  pointer, a call of the body (`direct_symbol_name', misc_keymaps.rs;
  the "symbol-plist" arm, misc.rs, through `checked_symbol_identity',
  interactive.rs), the `Result' tested.  The bodies match `kind' with
  arms of their own for nil, t and the unbound marker.
- `keywordp' was already an entry of its own (round 377), but its body
  is `predicates::keywordp': `kind' (a tag set test, then nil, t and
  the unbound marker compared one by one), `is_keyword' out of line,
  which matched the name's kind and read it through `with_bytes', the
  slice's length computed (STRING_BYTES: size_byte or size) and tested
  before the first byte.

### The change

- rt `direct_native_symbol_name' and `direct_native_symbol_plist'
  (#[inline(always)], each given its index by the generated entry as
  `direct_native_bare_symbol' is): `Value::bare_symbol' (the symbol
  tag and the word not the unbound marker's, BARE_SYMBOL_P less
  Qunbound) answers the cell's `lisp_name' (SYMBOL_NAME) or `plist'
  (u.s.plist), lispsym's cells for nil and t; any other word,
  a symbol with position among them, is `invoke_subr (index, [word])',
  the subr's own call: `invoke_other_subr' calls the same body the
  general entry called (`direct_admitting', the constant round 457's
  test proves equal to ENTRY_N), which reads symbols_with_pos_enabled
  and signals wrong-type-argument symbolp of the word as given, and
  `remember_active_helper_error' as before.  The bodies are unchanged
  (the interpreter and byte code call them as before).
- rt `direct_native_keywordp': a word with the symbol tag (the tag
  alone, BARE_SYMBOL_P) is `SymbolName::of_word (word).is_keyword ()';
  any other word goes as before to `predicates::keywordp', whose `kind'
  answers nil of everything but a symbol with position, for which it
  reads symbols_with_pos_enabled through the active call.
- types.rs `is_keyword' (no inline attribute; see section 4): the name's kind (a cell whose name
  is no string answers nil), then `StringObjectRef::first_byte' ==
  ':', then the `interned' field.  `first_byte' (strings.rs) is
  `with_state' (its release check that no mutable guard is alive, as
  `with_bytes' had) of `SharedStringState::first_byte' (string_data.rs),
  SREF (s, 0): the data's first byte with no length test, the
  terminating NUL of an empty string, with a debug assertion that it is
  the first of `bytes()' or 0.
- tools/generate_native_subrs.rs: "symbol-name" and "symbol-plist" in
  `indexed_native_target', inside the scanned span.  Both tables
  regenerated: Linux by CI's recipe (rustc 1.100.0 --edition 2024 -O,
  the tool on ../emacs/src ../emacs/src/emacs under ulimit -v 3000000
  and timeout 60, rustfmt --edition 2024), Darwin by --reemit; the base
  generator first reproduced both committed tables byte for byte, and
  re-emitting either new table writes the same bytes.  Diff: two lines
  in each table (`call_fixed_subr (N, ENTRY_N, [arg_0])' to
  `direct_native_symbol_name (N, arg_0)' and `..._plist'; Linux 1313
  and 1314, Darwin 1302 and 1303); ENTRY_N stays for the static's
  element.  `c"' lines changed: 0.
- src/anti_cheat.rs: data.c:Fsymbol_name and data.c:Fsymbol_plist, their
  contract test the guard's library test.  rt's WORD_LEVEL_ENTRIES: the
  two names (the harness asserts its lists are the generator's
  selection).

No static, cache, table, dispatch or type was added.

### The traps, and the searches behind each claim (round 461's lesson)

- The unbound marker (word 0x60, lispsym's entry 2).  No claim is made
  that no path passes it.  `symbol-name' and `symbol-plist' leave it to
  the subr's own call as `bare-symbol''s entry does (`bare_symbol'), so
  what it answers is the base's.  `keywordp' takes it by the tag: its
  cell is lispsym's third (`of_word' is defined for it), whose name is
  nil: LISPSYM's initializer stores nil (alloc/symbols.rs
  `lispsym_cell'), define_lispsym (types/symbols.rs 1396-1410) names
  only nil and t, image loading copies contents but not names
  (`copy_lispsym_contents'), and the only other writes of `lisp_name'
  are a symbol's allocation (types.rs 333) and a test-only copy
  (types.rs 537).  So `is_keyword''s name test answers nil, as `kind''s
  Unbound arm did; GNU's Qunbound, named "unbound", answers nil too.  The
  answer does not rest on the search: any cell whose name is no string
  answers nil.
- The empty name.  The length test is gone; the claim is that every
  string's data has a NUL after its bytes, which matters only for an
  empty string, whose first byte is then the NUL as GNU's SREF reads
  it.  Every place a string header's `data' is written: `empty'
  (EMPTY_DATA, a static 0) is every header's start (allocate_string
  writes it before `initialize'; the empty singletons are made from
  it); `allocate' (string_data.rs 150-176) installs a PendingStringData
  only for a nonempty string, and PendingStringData::new
  (alloc/strings/data.rs 218) writes the NUL after the bytes;
  `from_image' gives an empty string EMPTY_DATA and a nonempty one the
  image's sdata entry, which the dumper writes with the NUL
  (pdumper/context.rs `dump_cold_string'); `relocate_data' (compaction,
  strings/data.rs 373) copies whole entries, NUL included
  (string_data_size counts it); `replace_storage' gives an empty string
  EMPTY_DATA and writes the NUL when it reuses the slop; `aset''s
  resize (string_data.rs 1197-1235) moves the tail with its NUL or takes
  a new PendingStringData, and leaves at least one byte.  The debug
  assertion in `first_byte' checks the claim at each read in the gate
  build; the guard's rows of (make-symbol "") and (intern "") read it.
- `is_keyword''s other callers (intervals.rs 1509, predicates.rs 696
  and 700, variables.rs 2167, types.rs tests): the answer is the
  same for every cell: for a nonempty string the first data byte is the
  first of `bytes()'; for an empty one 0 against None, both not ':';
  a non-string name nil as before; the interned test unchanged.  The
  release check of a mutable guard (`with_state''s assert) stays.
- The argument words.  The generated entries keep their one parameter;
  native code calls a fixed-arity subr directly with at least its whole
  arity: comp.el's comp--call-optim-form-call (2828-2864), the
  trampoline removal, makes `(call SUBR . ARGS)' with ARGS filled with
  nil up to the maximum (fill-args, 2829-2832), and does not shorten a
  longer list, whose extra words are registers the entry does not read
  (as the general entry did not); and every Rust caller of a subr's function word passes its
  whole arity: Ffuncall's subr arm (rt `invoke_plain_builtin_funcall',
  the count against min and max, padded with nil to the maximum), the
  builtin call (`call_builtin', rt 4315) and the tests'
  `runtime.invoke' / `native_subr_address' callers.  This is what the
  general entry was given; nothing new is read from it but the word's
  tag and, for a symbol, its cell.  comp.el passes that can produce a
  call of these subrs from native code (comp--call-optim's direct call
  through the relocation table, comp--call-optim-form-call's trampoline
  removal of a funcall found to be the subr, comp--dead-code, which can
  leave a call whose value is unused, comp--fwprop) produce a call of
  the subr with one word or a funcall of it: either way the entry is
  given one live word.

### The entries' shape, by measurement (callgrind, scratch/r462/np-h462a.txt, np-h462b.txt)

First form (`bare_symbol', the slow path `invoke_subr (index, &[word])'
in the entry, `is_keyword' matching the name's `kind'): `symbol-name'
63.1, `plist' 63.2, `keywordp' 74.2, `funcall-subr' 219.1.  By
instruction (objdump of the release):

- the name and plist entries kept a frame on the usual path (`push',
  `pop') for the slice the slow path passes, and tested the word as
  `test; setne; cmp $0x60; sete; or; jne': 10 against Fsymbol_name's 6;
- `keywordp''s `kind' of the name became a jump table on its tag, the
  other tags were tested before the symbol tag (a bit test of the tag
  set, as `kind''s arms make it), and the panic of `with_state''s
  assertion (a call that can unwind, in a C function, which needs its
  abort landing pad) kept a frame on the usual path.

Final form:

- the slow path is `invoke_unary_subr (word, index)', an `extern "C"'
  function, #[cold] and #[inline(never)], which calls `invoke_subr
  (index, &[word])'.  Being a C function it does not unwind, so the
  entry calls it last (`jmp') and keeps no frame; the word stays in the
  register it came in.  GNU's compiler makes Fsymbol_name's CHECK_SYMBOL
  failure a jump to Fsymbol_name.cold the same way.
- `native_bare_symbol' (rt) is `Value::bare_symbol''s test with each
  half a branch of its own marked `std::hint::cold_path', so the two
  tests are two branches and not a `setcc' merge.
- `keywordp': the symbol tag first, the other words a tail call of
  `keywordp_of_another_word', also a cold, non-unwinding C function
  (the base's code for them, `predicates::keywordp' of the word);
  `is_keyword' takes the name by `Value::string_ref' (a new accessor,
  STRINGP and XSTRING by the tag alone, as `kind''s string arm makes the
  handle) and `StringObjectRef::first_byte' makes `with_state''s test
  of a mutable guard in line, its failure a call of
  `string_already_mutably_borrowed', a cold C function that panics
  with `with_state''s message, which stops the process where the
  panic would have unwound.  The assertion is the same test on every
  read and fires on the same condition; for is_keyword's other callers
  its failure aborts after the panic message instead of unwinding.

The release entries (h462):

- `symbol-name' (native_subr_1313): `cmp $0x60,%rdi; je; mov %edi,%eax;
  and $7,%eax; jne; mov 0xf40c08(%rdi),%rax; ret' (7), the slow path
  `mov $0x521,%esi; jmp invoke_unary_subr'.  GNU's Fsymbol_name:
  `endbr64; test $7,%dil; je; lea lispsym; mov 8(%rdi,%rax); ret' (6).
  `symbol-plist' the same with 0xf40c20, against Fsymbol_plist's 6.
- `keywordp' of `foo': `test $7,%dil; jne another; mov name; mov; and $7;
  cmp $4; jne; cmpq $0,0x1c(name); js; mov 0x14(name),data; cmpb
  $0x3a,(data); jne; xor; ret' (14), against Fkeywordp's 12 (`endbr64;
  mov; test; je; lea; add; mov; mov; xor; cmpb; jne; ret').  A keyword
  adds `xor; testb $4,interned; mov $0x30; cmove; ret'.

## 3. Measurement

Callgrind, the minimal environment (env -i HOME=/root
PATH=/usr/bin:/bin LANG=C.UTF-8), 100,000 and 300,000 iterations, one
valgrind at a time, GNU under ulimit -v 3000000 and timeout 60
(scratch/r462/run.sh and keep.py, round 461's with the paths changed);
GNU, the base and the head in this session.  The base is bin/b462 and
the head bin/h462 (install paths of one length); callgrind files under
scratch/r462/cg/{gnu,b462,h462}.  "Excess" is 5.1's, (head - 51.1) -
(GNU - 50.0), a call.  The head was measured twice (np-h462-first.txt,
np-h462.txt, the second on the committed build): every probe within
0.1 of the first.

| Probe | GNU | base | head | head - base | excess |
|---|---|---|---|---|---|
| `apply` | 545.0 | 588.2 | 588.1 | -0.1 | +42.0 |
| `assoc` | 167.0 | 193.2 | 193.2 | +0.0 | +25.1 |
| `bare-symbol` | 60.0 | 64.1 | 64.2 | +0.1 | +3.1 |
| `base` | 50.0 | 51.2 | 51.2 | +0.0 | +0.1 |
| `boundp` | 73.0 | 84.1 | 84.1 | +0.0 | +10.0 |
| `char-table-p` | 58.0 | 61.2 | 61.1 | -0.1 | +2.0 |
| `concat` | 1080.3 | 924.7 | 924.7 | +0.0 | -156.7 |
| `cons` | 401.1 | 88.0 | 88.0 | +0.0 | -314.2 |
| `current-buffer` | 56.0 | 60.2 | 60.2 | +0.0 | +3.1 |
| `default-boundp` | 77.0 | 84.1 | 84.1 | +0.0 | +6.0 |
| `default-value` | 76.0 | 85.1 | 85.1 | +0.0 | +8.0 |
| `delq` | 151.0 | 185.1 | 185.1 | +0.0 | +33.0 |
| `eqlsign` | 140.0 | 82.1 | 82.1 | +0.0 | -59.0 |
| `funcall-native` | 207.0 | 201.1 | 201.1 | +0.0 | -7.0 |
| `funcall-subr` | 209.0 | 240.1 | 216.1 | -24.0 | +6.0 |
| `funcall` | 316.0 | 350.1 | 350.1 | +0.0 | +33.0 |
| `geq` | 81.0 | 83.1 | 83.1 | +0.0 | +1.0 |
| `keywordp` | 64.0 | 93.1 | 67.2 | -25.9 | +2.1 |
| `local-variable-p` | 78.0 | 92.1 | 92.1 | +0.0 | +13.0 |
| `logand` | 147.0 | 150.1 | 150.2 | +0.1 | +2.1 |
| `mapcar` | 5777.7 | 4789.9 | 4790.0 | +0.1 | -988.8 |
| `maphash` | 3188.0 | 3172.1 | 3172.2 | +0.1 | -16.9 |
| `max` | 185.0 | 83.1 | 83.2 | +0.1 | -102.9 |
| `member` | 160.0 | 167.1 | 167.1 | +0.0 | +6.0 |
| `min` | 182.0 | 83.1 | 83.2 | +0.1 | -99.9 |
| `minus` | 152.0 | 86.1 | 86.1 | +0.0 | -67.0 |
| `nth-var` | 101.0 | 82.1 | 82.1 | +0.0 | -20.0 |
| `nth` | 57.0 | 58.1 | 58.1 | +0.0 | +0.0 |
| `plist` | 58.0 | 84.2 | 60.1 | -24.1 | +1.0 |
| `plus` | 151.0 | 86.2 | 86.1 | -0.1 | -66.0 |
| `point` | 57.0 | 70.1 | 70.1 | +0.0 | +12.0 |
| `purecopy` | 57.0 | 85.1 | 85.1 | +0.0 | +27.0 |
| `quo` | 158.1 | 232.1 | 232.1 | +0.0 | +72.9 |
| `recordp` | 58.0 | 59.1 | 59.1 | +0.0 | +0.0 |
| `set-default` | 150.0 | 84.2 | 84.1 | -0.1 | -67.0 |
| `subr` | 73.0 | 76.1 | 76.1 | +0.0 | +2.0 |
| `symbol-name` | 58.0 | 86.2 | 60.2 | -26.0 | +1.1 |
| `symbol-with-pos-p` | 58.0 | 59.2 | 59.1 | -0.1 | +0.0 |
| `vectorp` | 58.0 | 71.1 | 71.1 | +0.0 | +12.0 |
| `window` | 144.0 | 243.2 | 243.1 | -0.1 | +98.0 |

The four probes against 5.7's bound (GNU + 3 a call into a subr, 0.5
for the runs; by function, scratch/r462/cgi.py on the kept files):

- `symbol-name' 60.2 (plan's estimate about 61; GNU 58.0): excess 1.1,
  1.9 under the bound.  native_subr_1313 7 against Fsymbol_name 6, and
  the loop's `<' driver 27 against Flss 26 (the 51.1 against 50.0 that
  the excess subtracts).  Left over GNU's: the unbound marker's `cmp
  $0x60; je' (2) and the tag tested as `mov; and $7; jne' (3) against
  GNU's `test $7,%dil; je' (2); GNU has `endbr64' and a `lea' of
  lispsym that our non-PIE address folds into the load.
- `plist' 60.1 (estimate about 61; GNU 58.0): excess 1.0, 2.0 under;
  native_subr_1314 7 against Fsymbol_plist 6, the same instructions.
- `keywordp' 67.2 (estimate about 67; GNU 64.0): excess 2.1, 0.9
  under.  direct_native_keywordp 14 against Fkeywordp 12.  Left over
  GNU's: the name's string tag test (`mov; and $7; cmp $4; jne', 4),
  which keeps the unbound marker's nameless cell an answer of nil, and
  with_state's test of a mutable guard (`cmpq $0,0x1c(name); js', 2),
  against GNU's `endbr64', `mov %edi,%edx' and `lea; add' of lispsym (4).
- `funcall-subr' 216.1 (estimate 23 lower than 240.1, it is 24.0 lower;
  GNU 209.0): excess 6.0, 3.0 over the bound.  direct_native_funcall 141
  and call_word_target 11 against Ffuncall 61, funcall_general 47 and
  funcall_subr 39 (+5: round 461's count test, 2, recorded by name as a
  deviation, and ACTIVE_CALL's null test and the interpreter pointer, 3,
  the context floor the bound allows); the symbol-plist entry 7 against
  Fsymbol_plist 6 (+1, as above).  Over the bound: the count test (2) and
  the entry's unbound-marker test net of GNU's endbr64 and lea (1).

Probes above 5.7's bound after the stage (excess against the bound):
`apply' 42.0, `assoc' 25.1, `boundp' 10.0, `default-boundp' 6.0,
`default-value' 8.0, `delq' 33.0, `funcall' 33.0, `funcall-subr' 6.0,
`local-variable-p' 13.0, `member' 6.0, `point' 12.0 (6 until A3.6),
`purecopy' 27.0 (10 until A3.6), `quo' 72.9, `vectorp' 12.0, `window'
98.0 (9): fifteen, from eighteen (`symbol-name', `plist' and `keywordp'
are within it).  `funcall' and `apply' have 15 more until A2.3.

probes.sh (common462's probes, instructions a unit; labels b462p,
h462p and h462q of one length, the base at bin/b462 and the head at
bin/h462; h462p was the first head build, h462q the committed one):

| Probe | base | head (h462q) | head - base |
|---|---|---|---|
| native-funcall | 388.2 | 388.1 | -0.1 |
| native-apply | 388.1 | 388.1 | 0.0 |
| native-mapcar | 3,017.8 | 3,017.8 | 0.0 |
| mapcar-bc | 33,600.4 | 33,581.0 | -19.4 |
| interp-ignore | 2,957.1 | 2,957.1 | 0.0 |
| lex-rec | 44,467.3 | 44,470.8 | +3.5 |
| dyn-rec | 29,582.6 | 29,583.1 | +0.5 |
| apply-11 | 1,254.7 | 1,254.6 | -0.1 |
| callint | 1,164,044.2 | 1,163,641.3 | -402.9 |
| callint-p | 16,096.7 | 16,097.5 | +0.8 |
| string-match | 2,561.6 | 2,561.7 | +0.1 |
| killall | 33,836.3 | 33,835.6 | -0.7 |
| replace-match | 30,266.8 | 30,270.6 | +3.8 |
| upcase-unibyte | 6,814.9 | 6,815.0 | +0.1 |
| startup (total) | 111,698,878 | 111,690,261 | -8,617 |

Two probes are dearer than the base by more than 2 a unit: lex-rec
(+3.5; +1.9 in h462p) and replace-match (+3.8; +4.7 in h462p).  Neither
calls the three subrs; fn.py below.

## 4. Tests run

- The guard (6b88150e) on the base code: cli_parity's new test and the
  library tests (`symbol_name_and_symbol_plist_entries_agree_over_the_samples',
  `word_level_entries_agree_with_their_primitives',
  `word_level_entries_answer_as_gnu_does',
  `is_keyword_reads_the_name_and_the_interned_field'), plain and under
  EMAXX_GC_VERIFY=1: pass.
- The head (ca7e18e5), gate profile, LANG=C.UTF-8: the library tests of
  native_comp::, lisp::types::, anti_cheat::, alloc::strings and every
  test named for keywordp, symbol-name or symbol-plist, 313 passed;
  every cli_parity test whose name begins with `native_', 24 passed
  (the new guard, round 455's fixed-arity guard, round 461's funcall
  guard among them); each plain and under EMAXX_GC_VERIFY=1.  A wider
  run on the committed code (598 tests: those matching `string',
  `word_level', `fixed_entries' and the module filters above), plain
  and under EMAXX_GC_VERIFY=1, passed but for the four tests of
  section 7 that fail on the base code too in this environment (the
  GC run also failed `an_editor_never_calls_the_native_code_an_editor_dropped_beside_it_put_in_t',
  which runs its test binary again by path while I had rebuilt that
  path from 6b88150e; rerun on the head with ownership_tests, 13
  passed, plain and under EMAXX_GC_VERIFY=1).  Earlier, with LANG
  unset, `print_prunes_charset_properties_like_print_prune_string_charset'
  failed on GNU's own oracle output; it passes with LANG=C.UTF-8.
- rustfmt clean; clippy --all-targets --all-features -D warnings clean;
  tools/round_audit.py --base b9271248: no hard finding (R8: the
  table test's count, restated exactly; R6: src/anti_cheat.rs).

The table test `each_subr_carries_the_constant_entry_of_its_name'
(abi.rs) failed on a first form of the stage in the gate build:
`internal-stack-stats''s lifted body (`xor %eax,%eax; xor %edx,%edx;
ret', Ok(nil)) as `subr_entry' found it at run time was display.rs's
identical lifted body, a different symbol, so `one_function' (same
symbol, size and bytes) said no.  LLVM's function merging made one
of two byte-identical bodies the other in the codegen unit that
evaluates the table, and which units hold which modules follows the
modules' sizes: `#[inline]' on `is_keyword' moved them.  Without it
the test passes; the release build's code is the same (fat LTO
inlines `is_keyword' into the entry either way, the entry's
instructions unchanged).  The test's identification by symbol fails
whenever two lifted bodies are identical and merged (found, not this
round's; the assertion is not changed).

## 5. The two dearer probes, by function (fn.py, base bin/b462 against head bin/h462)

- lex-rec: PAD min +1.6 in all, PAD 1000 +2.8.  The one function that
  rises is `live_small_vector_holding' (+3.9 and +3.3), the collector's
  conservative stack scan.  Its code is the same instruction for
  instruction in both binaries (scratch/r462/lsv-*.txt), entered as
  often (0.19 a unit); it walks further into a vector block for the
  words it is given, which are the dead words the frames below the
  scan left on the stack.  As round 461 found for the same probe and
  function, this is the layout of the stack's words, not a path of the
  round: lex-rec calls none of the three subrs, and the frames whose
  spills leave those words are not the round's code.
- replace-match: PAD min +5.5, PAD 1000 +5.3 by function; the function
  that rises is `intervals::add_properties' (+4.0 in both).  By
  instruction (keep.py and cgi.py on both, scratch/r462/ap-*.txt) it
  executes the same 375.04 instructions a unit in both binaries but for
  alignment padding: 4.00 executed nops in the base, 8.00 in the head
  (`xchg %ax,%ax' and `data16 cs nopw' before two loop labels, each run
  twice a unit).  The function's code grew by 64 bytes because
  `is_keyword', now smaller, is inlined into its `add-face-text-property'
  branch (`!is_keyword (xcar (old))', which this probe does not take),
  and the labels after it moved.  Layout: no instruction of the path
  the probe runs is added.

callint is 402.9 lower, callint-p 0.8 higher (within 50), startup lower;
every other probe within 0.7.

## 6. Census after the stage

Linux table, 1,455 subrs: direct targets 67, indexed entries 15 (13
before: `symbol-name' and `symbol-plist' added), comparison drivers 5,
arithmetic drivers 4, cons 1, general fixed entries 1,289 (1,291), MANY
53, UNEVALLED entries calling `invoke_subr' 21.  Darwin: general fixed
1,279 (1,281), MANY 53, indexed 15.  ENTRY_NNNN constants 1,455,
unchanged.  New code: no static, cache, table, dispatch or type; three
out-of-line functions (`invoke_unary_subr', `keywordp_of_another_word',
`string_already_mutably_borrowed'), two readers
(`StringObjectRef::first_byte', `SharedStringState::first_byte') and
an accessor (`Value::string_ref').

## 7. Found, not this round's

- GNU's image gives nil's plist keyboard.c's modifier cache
  (event-symbol-element-mask (nil 0), event-symbol-elements (nil),
  modifier-cache ((0))); Emaxx's image leaves nil's plist empty
  (`(symbol-plist nil)' at startup, -Q --batch).
- abi.rs `each_subr_carries_the_constant_entry_of_its_name' identifies a
  body by its symbol, which fails when LLVM merges two byte-identical
  lifted bodies (internal-stack-stats's and a display.rs subr's
  `Ok(nil)') in the unit that evaluates the table; which units hold
  which modules follows code size anywhere (here an `#[inline]').
- In this session's environment (LANG unset, or set to C.UTF-8), five
  library tests fail on the base code and the head alike:
  `print_prunes_charset_properties_like_print_prune_string_charset'
  (GNU's oracle output; passes with LANG=C.UTF-8),
  `format_conversions_and_string_widths_follow_styled_format',
  `glyph_strings_come_from_composite_c_work_vectors_and_cache',
  `prin1_and_error_message_strings_print_into_the_hidden_prin1_buffer'
  (GNU's oracle output against the recorded answer) and batch.rs
  `time_zones_are_tz_strings_as_glibc_reads_them_and_formats_are_nstrftime'
  (Emaxx's probe evaluation signals wrong-type-argument stringp of
  (65 66 67)); checked on 6b88150e, the base code with the guard.

## 8. Status

Done, in order: the guard (6b88150e), the stage (ca7e18e5), both pushed
to wip/r462; measured (sections 3 and 5).  The commit message's counts
are the first head build's (np-h462-first.txt); the committed build's
are within 0.1 (symbol-name 60.2, keywordp 67.2).  Left: S13 to S19 of
the plan; `funcall-subr' stays 3.0 over 5.7's bound (round 461's count
test, recorded by name, and the symbol-plist entry's unbound-marker
test net of GNU's endbr64 and lea, 1); fifteen probes are above the
bound (section 3).

## 9. The fix of the review's findings (24 December 2026)

Brief: briefs/r462-fix.txt; review: m2/r462-review.md (F1, F2, F3).
New commits on ca7e18e5: c8e77f3f (the guard), 7106faa8 (the probes),
37fa260e (the code), each pushed.

### F1, the guard gap (c8e77f3f)

`symbol_name_and_symbol_plist_entries_agree_over_the_samples' gives
the unbound marker (word 96) to `symbol-name''s, `symbol-plist''s and
`keywordp''s entries against their primitives, symbols-with-pos-enabled
nil and t: the first two signal on both sides, keywordp answers nil;
`is_keyword_reads_the_name_and_the_interned_field' asserts lispsym's
third cell is no keyword.  Not widened to other entries' samples.  Pass
on ca7e18e5, plain and under EMAXX_GC_VERIFY=1.  Local experiments, not
committed (scratch/r462/exp-*.txt):

- `native_bare_symbol''s unbound test removed: the agreement test fails
  at `symbol-name of [Unbound]: the primitive answers Err(... (wrong-type-argument
  symbolp #<unbound>)), its entry Ok(Nil)'; with the loop reduced to
  `symbol-plist', at `symbol-plist of [Unbound]: ... Err(WrongTypeArgument("symbolp",
  Unbound)), its entry Ok(Nil)'.
- `is_keyword''s name taken for a string unchecked (StringObjectRef of
  the name word less 4): both is_keyword's test and the agreement test
  (its keywordp row) die of SIGSEGV at the marker's cell, whose name is
  nil.

### F3, the positioned symbol (7106faa8, 37fa260e)

GNU: Fsymbol_name's compiled body (0x1ded1a-0x1ded69) reads
symbols_with_pos_enabled, tests the tag and PVEC_SYMBOL_WITH_POS, loads
->sym and then the name; only wrong_type_argument is Fsymbol_name.cold.
The probes `native-symbol-name-pos' and `native-plist-pos' (the review's,
in the repository's form, run first on GNU 71.0 and 71.0, the base
123.1 and 130.2, ca7e18e5 156.2 and 177.1) are committed in 7106faa8.

The entries now call `native_checked_symbol': a word with the symbol
tag is `native_bare_symbol' as before; any other word (`cold_path')
is `native_positioned_symbol': `symbol_with_pos_ref' (the tag and the
header), the position a fixnum (as `symbol_with_pos_parts', which the
subr's own body uses, asks), then the flag through the active call as
`direct_native_symbolp' reads it, then the sym's cell by
`native_bare_symbol'; None goes to `invoke_unary_subr' as before.  The
flag is read after the type, not before as GNU's code orders it: the
conjunction has no side effect and the type is the cheaper test here
(GNU's flag is one global byte; ours is ACTIVE_CALL's load, its null
test and three loads).  Answers: a positioned symbol with the flag t is
its sym's name or plist, as the body answered; with the flag nil, a
non-fixnum position, a sym that is no bare symbol, the unbound marker
and every other word take the body, whose answer or signal is the
base's.  `invoke_unary_subr''s comment now says only CHECK_SYMBOL's
refusals (Fsymbol_name.cold's signal) and the unbound marker reach it.

Release (h462f): native_subr_1313's bare path `mov; and $7; jne; cmp
$0x60; je; mov name; ret' (7, as at ca7e18e5); the positioned path 31
instructions a call against Fsymbol_name's 19: over GNU's, the flag's
route (fs load, test, je and three loads against one `cmpb', +6), the
position's fixnum test (`mov; and $3; nop; cmp $2; jne', 5), the sym's
tag and unbound tests (5), against GNU's own extra tag and header moves.

### F2, the abort (37fa260e)

`is_keyword' reads the name through `StringObjectRef::first_byte',
which is `with_state' of `SharedStringState::first_byte' again: the
unwinding assert for every caller (predicates.rs 696 and 700,
intervals.rs 1509, variables.rs 2167, the tests), as at the base; the
first byte is still read with no length test (section 2; the review's
Q3).  keywordp's native entry reads its name by
`native_keywordp_of_cell', Fkeywordp's body for a cell (the name a
string, its first byte by `StringObjectRef::first_byte_in_c_function',
the interned field), whose guard test is in line and whose failure,
`string_already_mutably_borrowed', is a C function that stops the
process, where the entry's own `extern "C"' frame stopped it at the
base.  `first_byte_in_c_function' has no other caller.  A symbol with
position in keywordp's entry: `keywordp_of_vectorlike', the same
conditions as `predicates::keywordp''s positioned arm (position a
fixnum, sym symbol-tagged, the flag), then `native_keywordp_of_cell'
of the sym; with no unwinding call the function needs no landing pad.

keywordp of a fixnum rose at ca7e18e5 (62.1 to 64.2) because the entry
tested the symbol tag (`test; jne', 2) before jumping to the base's
code, which then made its own frame and tag-set test (`push; mov; and;
xor; mov $0xdc; bt; jae; pop; ret').  Now `keywordp_of_another_word'
answers a word that is not vectorlike from its tag with no frame
(`mov; and $7; cmp $5; je; xor; ret') and only a vectorlike word goes on
to `keywordp_of_vectorlike': 61.1 (GNU 63.0), the symbol path unchanged
(14 for `foo').  A `#[cold]' on that function kept a frame (no
shrink-wrapping); without it, and with the positioned path split off,
the frameless form holds.

### Figures (callgrind, scratch/r462/np-b462c.txt, np-h462f.txt, np-gnu*.txt)

The base copied to bin/b462c, the head at bin/h462f (paths of one
length), labels b462c and h462f; GNU in this session (np-gnu.txt,
fix/probes-pos-1.txt, np-gnuf.txt).

| Probe | GNU | base | head | head - base | excess |
|---|---|---|---|---|---|
| `apply` | 545.0 | 588.2 | 588.1 | -0.1 | +42.0 |
| `assoc` | 167.0 | 193.1 | 193.1 | +0.0 | +25.0 |
| `bare-symbol` | 60.0 | 64.1 | 64.1 | +0.0 | +3.0 |
| `base` | 50.0 | 51.1 | 51.2 | +0.1 | +0.1 |
| `boundp` | 73.0 | 84.1 | 84.1 | +0.0 | +10.0 |
| `char-table-p` | 58.0 | 61.1 | 61.2 | +0.1 | +2.1 |
| `concat` | 1080.3 | 924.7 | 924.7 | +0.0 | -156.7 |
| `cons` | 401.1 | 88.0 | 88.1 | +0.1 | -314.1 |
| `current-buffer` | 56.0 | 60.1 | 60.2 | +0.1 | +3.1 |
| `default-boundp` | 77.0 | 84.1 | 84.1 | +0.0 | +6.0 |
| `default-value` | 76.0 | 85.1 | 85.2 | +0.1 | +8.1 |
| `delq` | 151.0 | 185.1 | 185.1 | +0.0 | +33.0 |
| `eqlsign` | 140.0 | 82.1 | 82.1 | +0.0 | -59.0 |
| `funcall` | 316.0 | 350.1 | 350.1 | +0.0 | +33.0 |
| `funcall-native` | 207.0 | 201.2 | 201.1 | -0.1 | -7.0 |
| `funcall-subr` | 209.0 | 240.1 | 216.2 | -23.9 | +6.1 |
| `geq` | 81.0 | 83.2 | 83.1 | -0.1 | +1.0 |
| `keywordp` | 64.0 | 93.1 | 67.1 | -26.0 | +2.0 |
| `keywordp-int` | 63.0 | 62.1 | 61.1 | -1.0 | -3.0 |
| `keywordp-pos` | 76.0 | 124.1 | 99.2 | -24.9 | +22.1 |
| `local-variable-p` | 78.0 | 92.2 | 92.1 | -0.1 | +13.0 |
| `logand` | 147.0 | 150.1 | 150.1 | +0.0 | +2.0 |
| `mapcar` | 5777.7 | 4790.0 | 4790.0 | +0.0 | -988.8 |
| `maphash` | 3188.0 | 3172.2 | 3172.1 | -0.1 | -17.0 |
| `max` | 185.0 | 83.1 | 83.2 | +0.1 | -102.9 |
| `member` | 160.0 | 167.2 | 167.1 | -0.1 | +6.0 |
| `min` | 182.0 | 83.1 | 83.1 | +0.0 | -100.0 |
| `minus` | 152.0 | 86.1 | 86.2 | +0.1 | -66.9 |
| `nth` | 57.0 | 58.1 | 58.2 | +0.1 | +0.1 |
| `nth-var` | 101.0 | 82.1 | 82.1 | +0.0 | -20.0 |
| `plist` | 58.0 | 84.1 | 60.1 | -24.0 | +1.0 |
| `plist-pos` | 71.0 | 130.2 | 84.1 | -46.1 | +12.0 |
| `plus` | 151.0 | 86.1 | 86.1 | +0.0 | -66.0 |
| `point` | 57.0 | 70.2 | 70.1 | -0.1 | +12.0 |
| `purecopy` | 57.0 | 85.1 | 85.2 | +0.1 | +27.1 |
| `quo` | 158.1 | 232.2 | 232.1 | -0.1 | +72.9 |
| `recordp` | 58.0 | 59.1 | 59.1 | +0.0 | +0.0 |
| `set-default` | 150.0 | 84.1 | 84.2 | +0.1 | -66.9 |
| `subr` | 73.0 | 76.2 | 76.2 | +0.0 | +2.1 |
| `symbol-name` | 58.0 | 86.1 | 60.2 | -25.9 | +1.1 |
| `symbol-name-pos` | 71.0 | 123.2 | 84.1 | -39.1 | +12.0 |
| `symbol-with-pos-p` | 58.0 | 59.2 | 59.1 | -0.1 | +0.0 |
| `vectorp` | 58.0 | 71.1 | 71.1 | +0.0 | +12.0 |
| `window` | 144.0 | 243.1 | 243.2 | +0.1 | +98.1 |

Against the brief's requirements: positioned path 84.1 and 84.1, under
the base's 123.2 and 130.1 (GNU 71.0; 12.0 a call over GNU's, the
instructions above); the bare path 60.2 and 60.1 (ca7e18e5's 60.2 and
60.1); keywordp 67.1 (ca7e18e5 67.2); keywordp of a fixnum 61.1 (base
62.1, ca7e18e5 64.2, GNU 63.0); of a symbol with position 99.2 (base
124.1, ca7e18e5 113.1, GNU 76.0: keywordp_of_vectorlike 40, the two
jumps 6); `funcall-subr' 216.2 (216.1).  Every other native probe within
0.1 of the base copy.

probes.sh (labels b462cp and h462fp, bin/b462c against bin/h462f):
native-funcall, native-apply, native-mapcar, interp-ignore, apply-11,
string-match 0.0; mapcar-bc -2.3; dyn-rec +1.0; callint-p +0.9; killall
-1.1; upcase-unibyte -0.1; startup 111,702,297 to 111,687,308.  Dearer
by more than the condition: callint +367.1, lex-rec +9.5, replace-match
+4.0.  fn.py, base copy against head, PAD min and 1000:

- callint: +5.1 (min) and -64.1 (1000) by function, under 50 both
  ways.  Rising: glibc's memcmp (+109.9 and +40.9, the data's
  placement), `find_interned' (+39.0 at min only), `add_properties'
  (+10.0); falling: `check_constant_assignment_given' -96.0 (variables.rs
  2167's `is_keyword', now in line), `live_small_vector_holding' (-52.6,
  -40.9).  The probes.sh figure, from the probe's own work directory,
  is that path's placement, as rounds 447 and 452 recorded for callint.
- lex-rec: +8.4 and +5.6; `live_small_vector_holding' alone rises (+9.7,
  +6.5), the stack-word case of section 5.
- replace-match: +4.6 and +5.3; `add_properties' +4.0, by instruction
  (scratch/r462/apf-*.txt) the same 375.04 instructions a unit and 4
  more executed alignment nops, as in section 5.

### Checks (on 37fa260e, gate profile, LANG=C.UTF-8)

rustfmt clean; clippy --all-targets --all-features -D warnings clean;
round_audit --base ca7e18e5: no hard finding (238 changed lines,
assertions +5/-0).  Library tests of native_comp::, lisp::types::,
anti_cheat::, alloc::strings and those named for keywordp,
symbol-name, symbol-plist, word_level and is_keyword: 313 passed, plain
and under EMAXX_GC_VERIFY=1.  cli_parity: every `native_' test (24,
the round's guard among them) passed plain and under
EMAXX_GC_VERIFY=1 before the last, comment-only edit; on the final
commit the round's guards and the native byte-compiled and fixed-arity
ones (5) passed both ways.  The tests of is_keyword's other callers
(filters intervals, textprop, face, constant: 115) pass but for two
that follow the locale (`lisp_faces_are_xfaces_c_tables_and_checks',
whose *Messages* match expects grave quotes, and
`font_unparse_match_face_attributes_and_fontset_checks_match_gnu', a GNU
oracle): both pass with LANG unset.

### Status

Done: F1 (c8e77f3f), the probes (7106faa8), F2 and F3 (37fa260e), each
pushed; measured.  The add-face-text-property abort the review found
(base and head alike) is the landing side's to record.
