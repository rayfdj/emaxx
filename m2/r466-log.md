# Round 466: the D4 stage S14, the context reads `purecopy', `point', `boundp', `default-boundp', `default-value' and `local-variable-p' from native code (M2, D4)

Worktree /home/user/emaxx-r466, branch wip/r466, base c8948d45 (round
465's code, 67a74c22's build: /home/user/emaxx-work/bin/b466a).  GNU:
/home/user/emacs at 636f166c.  Scratch: /home/user/emaxx-work/scratch/r466.

## GNU's form

alloc.c Fpurecopy (5981): `if (NILP (Vpurify_flag)) return obj;' before
anything else; Vpurify_flag is a DEFVAR_LISP, one global the DEFUN
compares.

editfns.c Fpoint (188): `XSETFASTINT (temp, PT); return temp;' -- no range
test: PT <= Z, and a buffer holds at most BUF_BYTES_MAX bytes (buffer.h
199: `min (MOST_POSITIVE_FIXNUM - 1, min (SIZE_MAX, PTRDIFF_MAX))'), which
insdel.c's make_gap_larger (468: `if (BUF_BYTES_MAX - current_size <
nbytes_added) buffer_overflow ();') enforces whenever an insertion
grows the gap (insdel.c 903, 1028, 1259, 1503, 1649 call make_gap only
when `GAP_SIZE < n'; corrected by the review's F4), with
fileio.c 4239, 4265, 4839 and editfns.c 1493 for the paths that grow a
buffer by a count first.

data.c Fboundp (714): CHECK_SYMBOL, then `switch (sym->u.s.redirect)':
SYMBOL_PLAINVAL reads SYMBOL_VAL, SYMBOL_VARALIAS follows the alias,
SYMBOL_LOCALIZED reads the binding (t at once for a forwarded blv),
SYMBOL_FORWARDED answers t; then `BASE_EQ (valcontents, Qunbound) ? Qnil
: Qt'.  default_value (1929), under Fdefault_boundp (1973) and
Fdefault_value (1986, void-variable for Qunbound): the same switch,
SYMBOL_PLAINVAL `return SYMBOL_VAL (sym)'.  Flocal_variable_p (2383):
decode_buffer (BUFFER) first (buffer.h 1200: nil is current_buffer, else
CHECK_BUFFER), CHECK_SYMBOL, the switch, SYMBOL_PLAINVAL `return Qnil'.
nil and t are SYMBOL_PLAINVAL symbols whose value is themselves (and
trapped_write SYMBOL_NOWRITE, which a read does not test): `boundp' t,
`default-value' themselves, `local-variable-p' nil.

## 1. The guard

Searched first.  cli_parity's
`native_byte_compiled_and_interpreted_calls_take_each_subr_s_own_path'
(round 459, 9823a6a8) calls the variable subrs from one native caller
with no handler, byte code and the interpreter only: plain, void,
buffer-local, let-bound (`default-value' and `boundp' only), aliased,
forwarded (fill-column only), constant (`set-default' only) and watched
(`set-default' only) variables, nil and a keyword for `boundp' only, no
t, no store learned and voided after, no keyboard variable, no
non-buffer second argument with a plain variable.  The only `purecopy'
row in cli_parity is an interpreted `(eval '(purecopy "abc")
'((purify-flag . t)))' (18190); no native `point' row there (the
`(point)' rows are interpreted or byte code).  The S0 harness
(runtime.rs): READING_ENTRIES compares the four variable entries with
their primitives over the samples (no variable local to the current
buffer: `local-variable-p' answers nil of every one), the
own-path rows (11250-11275: zz-own-bound, -void, -local, -special,
fill-column, 5), and CONTEXT_ENTRIES / GNU_CONTEXT_ANSWERS compare
`point' with GNU's recorded answers in an empty, a multibyte, a narrowed
and a unibyte buffer and `purecopy' while `purify-flag' is nil; no
caller but the entry itself, no handler, no `purify-flag' other than
nil.

Not covered, added: native callers with a handler of their own, native
`funcall' (symbol and object), `apply' and `mapcar', t, a keyword and a
constant for every read, a watched variable for every read, a store
learned and then voided (PLAIN_STORE kept, VALUE_PRESENT gone), a
variable local and void in a buffer, aliases to a bound and a void
variable, an integer, an object, a boolean and a keyboard forwarded
variable, uninterned symbols, a symbol with position (also under
`symbols-with-pos-enabled'), `local-variable-p' with the current buffer,
others and a non-buffer, the reads inside a dynamic `let' of a special
and of a buffer-local variable, `purecopy' with `purify-flag' t, an
`equal' hash table, let-bound and buffer-local (both ways), `point' at
both ends of each buffer kind through every caller, and the frames at a
signal from inside the subrs.

The test (`native_byte_compiled_and_interpreted_variable_reads_purecopy_and_point_answer_as_their_defuns'):
1,434 lines, GNU's, the base binary's (b466a) and the base's under
EMAXX_GC_VERIFY=1 alike, run directly first (scratch guard/g.el).
Left out after the first comparison: `purecopy' of a float and of a
bignum while `purify-flag' is non-nil: GNU's purecopy copies them
(alloc.c make_pure_float, make_pure_bignum: `eq' nil), Emaxx's body
answers the object itself (`eq' t).  A difference of the subr's body,
which this round does not touch (found, not this round's).

## 2. The base's paths, instruction by instruction (b466a, objdump)

`point' (`direct_native_point', 18 a call against GNU's Fpoint 6):
`push %rax' (the frame, shared by two calls that leave the entry: the
RefCell borrow test's panic, `panic_already_mutably_borrowed', and
make_int's `integer_bignum', neither a tail call in an `extern "C"'
function, whose unwind guard calls panic_cannot_unwind;
`direct_native_bobp', with the borrow test and no make_int, has the
same frame, b466a 0xb76320 and h466c 0xb75ac0, and
`direct_native_current_buffer', with neither, has none, h466c 0xb798c0,
its `push' only on the abort path: the review's F1), ACTIVE_CALL's fs load, `test', `je' (3), the
record, the interpreter and the buffer (3), the RefCell's borrow test
(`movabs', `cmp', `jae': 3), PT's load (1), make_int's range test
(`movabs $0x2000000000000000', `add', `shr $0x3e', `jne': 4), `lea'
(the tag, 1), `pop', `ret' (2).

`purecopy' (native_subr_1067, 32 a call against GNU's 5): three pushes
(3), ACTIVE_CALL (3), the argument and the interpreter moved (2),
ACTIVE_KEYS's fs load, `test', `je' (3), the key slot's load, `test',
`je' (3), the slot spilled for `symbol_value_redirected''s argument
(1), the cell's header test (`mov', `and', `cmp', `jne': 4), the
payload and the Option's tag (2), `jmp' (1), the Option tested and the
nil test (`test', `setne', `and', `cmp', `jne': 5), the answer moved
(1), `add', two pops, `ret' (4).

`boundp' (native_subr_1306, 31 against Fboundp's 21): three pushes and
the argument spilled (4), `symbol_cell''s tag and `>= 0x80' test
(`test', `setne', `cmp', `setb', `or', `jne': 6), ACTIVE_CALL (3), the
cell's address and state (2), `plain_store' and `!is_kboard_forwarded'
(`mov', `and $0x404', `cmp', `jne': 4), `value()''s VALUE_PRESENT and
FORWARD test (`mov', `and $0x201', `cmp', `jne': 4), the Option made
and tested (`mov $1', `mov $0x30', `cmp', `jne': 4), `add', two pops,
`ret' (4).  `default-boundp' is the same body; `default-value' loads
the payload too; `local-variable-p' adds the buffer argument's test and
a second spill.

## 3. `point': Emaxx does not bound a buffer as GNU does; the test stays

GNU drops make_int's range test from Fpoint (XSETFASTINT) because every
growth of a buffer's text passes BUF_BYTES_MAX's test: insdel.c's
make_gap_larger (468, `if (BUF_BYTES_MAX - current_size < nbytes_added)
buffer_overflow ();'), the one function through which make_gap grows
the gap, which every insertion that grows the gap calls (`if (GAP_SIZE
< n) make_gap (...)': insert_1_both 903, insert_from_string_1 1028,
insert_from_buffer_1 1259, replace_range 1503, replace_range_2 1649;
corrected by the review's F4: not "at every insertion"), and fileio.c
4239, 4265, 4839 and editfns.c 1493 (Finsert_char's count) before a
growth whose size is known first.

The search in Emaxx (`grep -rn 'BUF_BYTES_MAX\|buffer_overflow()'
src', then every writer of a buffer's GapText):

- BUF_BYTES_MAX is tested in file_io.rs (849, 881, 891: insert-file-
  contents, as fileio.c's), hash_insert.rs 664 (insert-char's count, as
  editfns.c 1493's) and buffer_edit.rs 3310 (a count clipped, not a
  growth).
- A buffer's text (`buffer::gap::GapText') grows only through
  `GapText::insert_with' (gap.rs 662, with `insert' at 654 calling it),
  whose make_gap is `make_gap_in' (625) and whose fallible form is
  `try_make_gap' (606, `try_reserve_gap' 648, called by
  `Buffer::try_reserve_insertion', buffer.rs 3416): neither tests
  BUF_BYTES_MAX; `try_make_gap' maps only an allocation failure
  (checked_add, `Vec::try_reserve') to memory_full's size.  Its callers
  are `BufferText::insert' (buffer.rs 960) and `insert_raw_bytes' (975),
  under every insertion of the editor.  A whole text is made by
  `GapText::from_str' (gap.rs 135), through `BufferText::from_str'
  (buffer.rs 635: a new buffer at 1398 and 1485, an image's buffer at
  4768, and `replace_chars' 663, set-buffer-multibyte's change of
  representation, which can double a raw byte's length), also with no
  test.

So a buffer's size is bounded by what `Vec<u8>' can hold (isize::MAX
bytes), not by BUF_BYTES_MAX, and PT is a usize that the type system
does not keep within a fixnum.  By the brief, the test stays: make_int's
range test in `point' (`Value::Integer', 4 instructions, `movabs; add;
shr; jne'), recorded by name as a deviation: "the position readers'
fixnum range test" (point, point-min, point-max share it), its 4
instructions.  The entry's frame (`push %rax; pop %rcx', 2) is shared
by the range test's bignum call and the RefCell borrow test's panic
path (A3.6's), neither a tail call in the `extern "C"' entry:
`direct_native_bobp' has it with the borrow test and no make_int, and
`direct_native_current_buffer', with neither, has no frame (section 2).
So the frame's 2 go only when both A3.6's RefCell test and the range
test do; removing the range test alone recovers 4, not 6 (the
review's F1; this paragraph first gave the deviation the frame).
Bounding the buffer as GNU does (make_gap_larger's test in
`try_make_gap'/`make_gap_in' and `replace_chars', a buffer_overflow
error where Emaxx now grows) is a change past the six subrs' path (the
brief's stop condition), reported rather than made.  The comment above
the readers (buffer_edit.rs) said a position is "far below
most-positive-fixnum, so `Value::Integer' makes a fixnum of it, as the
DEFUN's XSETFASTINT does", which states GNU's reason without Emaxx's
bound; it now says why the test stays.

## 4. The variable entries (`native_variable_entry')

The plain path reads the cell before `with_active', with the word
tested by its tag alone and the cell by `SymbolCell::plain_value'
(symbols.rs 722: `state & (PLAIN_STORE | VALUE_PRESENT | FORWARD |
KBOARD_FORWARD) == PLAIN_STORE | VALUE_PRESENT', one masked compare,
the test the evaluator's `lookup_symbol_plain' makes for a variable
it reads), and answers each subr with no Option made: `boundp' and
`default-boundp' t, `default-value' the payload, `local-variable-p' of
a nil (or absent) buffer nil.  `set-default''s plain store stays where
it was, inside `with_active' (`store_plain_variable'); the slow path is
the base's: `symbol_cell' (tag and `>= 0x80'), `with_active',
`entered_subr', `native_variable_subr', the subr's own entry.

What the tag test admits that `symbol_cell' did not: nil's, t's and the
unbound marker's lispsym cells (words 0, 48, 96).  Their state declines
them: lispsym_cells (symbols.rs 1151) gives nil and t CONSTANT |
VALUE_PRESENT and the marker 0; PLAIN_STORE is set only by
`set_plain_store(true)', whose callers are `learn_plain_store'
(variables.rs 2395), which refuses a constant, and the tests' graph
copier (eval.rs 4904, cfg(test)), which copies the original's bit; nothing clears
CONSTANT on nil or t (`set_constant' callers: eval.rs 4899 the copier,
9942 and types.rs 279 setting it, variables.rs 1476 an alias taking
its target's, image_install.rs 369 a mapped record's, and nil and t
are builtin, never a mapped record).  So nil and t take the slow path,
whose `symbol_cell' sends them to the subr's own entry as the base did:
GNU's answers (`boundp' t, `default-value' themselves,
`local-variable-p' nil), the guard's rows.

`plain_value' against the base's `plain_variable_value' (bindings.rs,
`plain_store && !is_kboard_forwarded && value()'): they differ only for
a cell with PLAIN_STORE and FORWARD, which the base answered from the
C variable (`value()''s `redirected_value') and the head sends to the
slow path, which answers every variable fully.  No such cell exists:
FORWARD and KBOARD_FORWARD are set only by `forward_to' (symbols.rs
586) and `forward_to_kboard' (384), each clearing PLAIN_STORE, and
`learn_plain_store' refuses a C variable's slot and the FORWARDED,
FWD_BOOL and FWD_INT flags, which every forwarded symbol has:
`mark_forwarded_variables' (variables.rs 1494) gives each of GNU's
forwarded C variables C_SLOT and FORWARDED before
`connect_forwarded_eval_cells' (1669, which also skips a symbol with no
C slot) and the counters' `forward_to' (1511; the seven counters are
DEFVAR_INTs of that list, generated_gnu_c_int_variables.rs),
`connect_kboard_variables' (terminal.rs 1542) skips a symbol with no C
slot, and an image's record installs C_SLOT with its forward
(image_install.rs 377-383, `install_c_variable_header' clearing
PLAIN_STORE).  `plain_variable_value' had no other caller and is
removed.

## 5. `purecopy': the cell first, the active call only for a redirected variable

Builds in scratch, each disassembled (bin/x466a to x466d):

- x466a: the base's `purify_flag' split, the cell read first and
  `symbol_value_redirected' (bindings.rs, made pub(crate)) through
  `with_active' only when the cell does not hold the value, behind a
  helper answering `Option<Value>'.  The fast path 27 a call (the base
  32): the two-register Option still joined both reads before the nil
  test, the key slot spilled before the header test (the redirected
  read takes `&SymbolName'), and a frame (`push rbx; sub $0x10').
- x466b: the helper answers the Value and passes the symbol by value:
  21 (the jump to the join and the frame left: `push; sub; mov' and
  `mov; add; pop').
- x466c: the two slow cases are C functions out of line, called last,
  as `invoke_unary_subr' is (round 462): a value not nil is
  `invoke_unary_subr' (the subr's own call, as the base's
  `invoke_subr'), a redirected variable `purecopy_of_redirected_flag'
  (new, `#[cold] #[inline(never)] extern "C"', the base's redirected
  read through the active call, then OBJ or `invoke_subr').  17: `push
  rbx; mov rdi,rbx' ... `mov rbx,rax; pop' stay, since
  `SymbolKey::with''s interning of an empty slot is a call that
  returns into the main path with OBJ live across it.
- x466d: the slot read without the interning (`SymbolKey::held', new,
  the read `with' makes first), and a slot not yet filled is the subr's
  own call too (`invoke_unary_subr': the subr's `purify_flag' interns
  it as `with' did; once an editor's life).  `purify_flag' is the
  base's again; purecopy.rs gains `purify_flag_cell', the symbol and
  the value its cell holds.

- x466e: `purify_flag_symbol' (purecopy.rs, `SymbolKey::held' of the
  key) and the cell read in the entry, two plain Options (x466d's
  nested `Option<(SymbolName, Option<Value>)>' was materialized in the
  red zone, 27 a call).  The fast path is 14: ACTIVE_KEYS's fs load,
  `test', `je', the slot's load, `test', `je' (6), the cell's header
  test `mov; and; cmp; jne' (4), `cmpq $0,0x10(%rsi); jne' (2), `mov
  %rdi,%rax; ret' (2).  native-purecopy 85.2 to 67.1 (GNU 57.0).  But
  the redirected path (purify-flag local and nil in the buffer) rose,
  128.1 to 133.1: the symbol passed as its word (`sub' in the entry,
  `lea' back), the `jmp', and LocalKey's access check (`cmp $2; je')
  after `symbol_value_redirected', since the closure returned the
  Option.  x466f passes the cell's address (`identity_ptr', rebuilt by
  `SymbolRef::from_raw') and decides nil inside the closure
  (`is_none_or'), so that the closure answers a bool as the base's did.
  The other declined values: t 273.2 to 258.1, let-bound nil (the cell
  holds it) 85.1 to 67.1.

## 6. The commits

- c4cf1489 Test: native, byte and interpreted variable reads, purecopy
  and point (the guard, section 1; passing on the base, plain and under
  EMAXX_GC_VERIFY=1, 41 s and 38 s).
- 1135a2bc alloc.c: native code's purecopy reads purify-flag's cell
  first (x466e's form: `SymbolKey::held', `purify_flag_symbol',
  `purecopy_of_redirected_flag'; `symbol_value_redirected' pub(crate)).
- ecd202a3 buffer_edit.rs: the position readers say why make_int's
  test stays (section 3; a comment).
- 0396a73f data.c: native code's variable reads take the plain cell
  first (section 4; `plain_variable_value' removed).
- 376d2127 alloc.c: purecopy's redirected purify-flag is read from its
  cell (x466f's fix of the redirected path, section 5).

Each built (`cargo check'), rustfmt clean, pushed.  The head's release
is bin/h466a, x466f's build of the tree committed as 376d2127 (the
same source; relbuild's log records 0396a73f with that one file
changed), copied under a name as long as the base's (b466a).

## 7. What each probe has left over GNU's, instruction by instruction

Instruction-level callgrind (keep.py's `--dump-instr=yes' files,
cgi.py, 100,000 and 300,000 iterations) of h466a and GNU's binary.
Every probe's loop: the probe function 26.01 on both sides (27.01 for
`local-variable-p''s) and the `<' driver 27 against Flss 26 (5.1's
loop credit, +1); the collector 0.06 a unit on Emaxx's side.

- `purecopy' 67.16 against 57.03 (5.7's bound 67 + 0.5: within, 0.3
  under it).  The entry (native_subr_1067) 14 against Fpurecopy 5.
  Matched: `cmpq $0,0x10(%rsi); jne' with `cmpq $0,Vpurify_flag; je',
  `mov %rdi,%rax; ret' with `mov %rdi,%rax; ret'.  Emaxx's unmatched:
  ACTIVE_KEYS's `mov %fs:..,%rax; test; je' and the slot's `mov
  0xe30(%rax),%rsi; test; je' (6, the key slot of a heap DEFSYM), the
  cell's `mov $0x26037801,%eax; and (%rsi),%eax; cmp $0x10000,%eax;
  jne' (4, its plain test): 5.7's 10 until A3.6.  GNU's unmatched:
  `endbr64' (1).  Net +9, and the loop's +1.
- `point' 70.2 against 57.0; by 5.7, the loop's +1.1 subtracted, 12.0
  over GNU and 5.5 over its bound of 6 + 0.5 (floor 3, RefCell 3; the
  range test 4; the frame 2), as corrected by the review's F1 (this
  line first said "bound 63 + 0.5: 6.7 over", the loop counted).  Unchanged
  from the base (section 3).  `direct_native_point' 18 against Fpoint
  6.  Matched: ACTIVE_CALL's fs load with `mov current_thread', the
  buffer's load with `mov 0x90(%rax)', PT's load with `mov 0x300(%rax)',
  `lea 0x2(,%rax,4)', `ret'.  Emaxx's unmatched: `test; je' after the
  fs load and one of the two record loads (`mov (%rax),%rax' twice: the
  record's interpreter pointer, then the interpreter), the context
  floor of 5.3 as `current-buffer' has it (3, with GNU's `endbr64'
  against it: net 3 less 1); the RefCell's `movabs; cmp
  0x1a8(%rax); jae' (3, A3.6); make_int's `movabs; add; shr $0x3e;
  jne' (4): "the position readers' fixnum range test", a deviation by
  name (section 3); the frame, `push %rax; pop %rcx' (2), which both
  the bignum call and the RefCell test's panic path bring (section 2),
  so that it goes only when A3.6's test and the range test both do.
  GNU's unmatched: `endbr64'.  Net +12, and the loop's +1.1, which 5.7
  subtracts: of the 12.0, 6 is 5.7's (floor 3, RefCell 3), 4 the
  deviation and 2 the shared frame.
- `boundp' 68.1 against 73.0, under GNU's by 4.9.  native_subr_1306
  15 against Fboundp 21: `push %r14; push %rbx; push %rax; mov
  %rdi,(%rsp)' (the slow path's frame and its argument slice, which
  LLVM does not sink below the plain path), `test $7,%dil; je', `movzwl
  0xf42542(%rdi),%ecx; and $0x605,%ecx; mov $0x30,%eax; cmp $5,%cx;
  jne', `add $8,%rsp; pop; pop; ret'; GNU's `endbr64; push %rbx; test
  $7,%dil; je', the lispsym `lea; add', the redirect's `movzbl; shr;
  and' and its switch (`cmp $2; je; cmp $3; je; test; jne': 6), the
  value's `mov; cmp $0x60; je', `mov $0x30; pop; ret'.  Nothing over
  GNU's.
- `default-boundp' 68.1 against 77.0: the same 15 against
  Fdefault_boundp 9 and default_value 16 (25).
- `default-value' 69.1 against 76.0: 16 (the payload's `lea; mov') 
  against Fdefault_value 8 and default_value 16.
- `local-variable-p' 72.2 against 78.0: 18 (the buffer's `test %rsi;
  jne', two argument spills) against Flocal_variable_p 25.
- `set-default' 83.1 against 150.0 (84.1 before): the base's code
  instruction for instruction (cgi.py of both), less an executed
  padding nop of the base's (`data16 data16 cs nopw', the JCC-erratum
  alignment) that the head's layout does not place on the path.

## 8. The mutation evidence (lesson 1)

One scratch release build (bin/m466a, scratch/r466/mutate.py applied
to 376d2127, then reverted: the worktree clean after), each exclusion
the round's code makes dropped by ZZ_MUT=k, the guard's program
(guard/g.el, the committed test's) run on it and compared with GNU's
output, as cli_parity compares (stdout, stderr).  Unmutated, m466a
prints GNU's 1,434 lines.

| k | exclusion removed | lines differing | first failing row: GNU | with the mutation |
|---|---|---|---|---|
| 1 | the variable entries' tag test (non-symbols read as cells) | 0 | -- | -- |
| 2 | `plain_value''s PLAIN_STORE bit | 11 | 300 `(local-variable-p 'zz-local)' in the buffer where it is local: t (all 8 callers) | nil from the 4 native direct callers and native funcall |
| 3 | its VALUE_PRESENT bit | 15 | 27 `(boundp 'zz-void-set)' (a store learned plain, then makunbound): nil | t; `default-value' answers #<unbound> |
| 4 | its FORWARD bit | 0 | -- | -- |
| 5 | its KBOARD_FORWARD bit | 0 | -- | -- |
| 6 | `local-variable-p''s nil-buffer test | 24 | 17 `(local-variable-p 'zz-set 5)': (wrong-type-argument bufferp 5) | nil |
| 7 | `purecopy''s cell test (the payload read whatever the state) | 4, and stderr | 1389 purify-flag local t in a buffer, `(purecopy (propertize "ab" 'p 1))': a copy, no properties | the object itself; the "Dropping text-properties" message missing |
| 8 | `purecopy''s nil test | 12, and stderr | 1356 purify-flag t, the same: a copy | the object itself |

Those with no failing row:
- 1: a non-symbol's word names no cell.  Read as one, its "state" is
  memory at lispsym's address plus the word plus 2: for a fixnum (word
  4n + 2) that is never a cell's state field (symbol words are
  multiples of 8, so a cell's state is at a word plus 2 that is 2 mod
  8, and 4n + 4 is 0 or 4 mod 8); for any other object, memory 16 MB
  past a heap object, which no Lisp program controls.  Without the
  test the read is undefined; on the guard's rows (5, "s", 1.5, a
  cons, a marker, a symbol with position) that memory held no plain
  state, so each took the slow path and answered.  The test is
  CHECK_SYMBOL's BARE_SYMBOL_P, GNU's own.
- 4 and 5: no cell holds PLAIN_STORE with FORWARD or KBOARD_FORWARD
  (section 4's search), so the bits cost nothing (one mask) and move no
  answer.

## 9. The slow paths against the base (lesson 2), and the change they asked for

Scratch probes (scratch/r466/probes, 62, each run on GNU and the base
first: the same output), each argument kind the entries send elsewhere,
from a native caller with no handler (a signalling kind through an
inner native function, caught in the loop), base b466a against h466a
(376d2127): every kind cheaper or within 0.1 but these:

| probe | base | 376d2127 | real instructions | executed nops |
|---|---|---|---|---|
| boundp of a void variable | 140.1 | 141.1 | 112 to 111 | 2 to 4 (two in native_subr_1306: `nopl', `nopw', JCC alignment) |
| boundp of nil, of t | 164.1, 166.1 | 165.2, 167.1 | +2 | 4 to 3 |
| default-value of nil, of t | 195.2, 197.1 | 199.2, 201.1 | +3 | 0 to 1 |
| local-variable-p of nil, of t | 239.2, 241.1 | 243.1, 245.1 | +4 | 1 to 1 |
| set-default of a local, a watched variable | 166.1, 810.1 | 167.1, 811.1 | +0, +1 | +1, 0 |

The void kind is layout (one real instruction fewer, two executed
padding nops more).  nil and t paid the cell read the tag-only test
brings (`movzwl; and; cmp; jne', which GNU's Fboundp also makes of
nil's cell, answering from it) on top of the slow path's `>= 0x80'
test that sent them to the subr's own entry as before.  set-default's
watched path ran one `jmp' more: LLVM placed the store's failure block
apart after the `if let ... &&' chain that replaced the base's nesting
(the instructions otherwise the base's, cgi.py of both).

The change (x466g): for the four reads, a symbol-tagged word that the
cell declines is a symbol on the slow path too, nil and t included, as
CHECK_SYMBOL takes them, and `native_variable_subr' answers it by the
same lookups as any other symbol (an alias none, the value present:
`boundp' t, `default-value' themselves, `local-variable-p' nil); the
unbound marker alone still takes the subr's own entry (`!=
Value::Unbound' replaces `symbol_cell''s `>= 0x80', one compare for
another).  `set-default' keeps `symbol_cell' and the base's nesting of
its store test, so `(set-default nil ...)' signals from the subr's own
entry as before.

x466g (44ced03f's tree, committed as "data.c: nil and t are symbols on
native code's variable slow path"; bin/h466b is its build, copied
under a name as long as the base's): the guard's program prints GNU's
1,434 lines, plain and under EMAXX_GC_VERIFY=1.  Against the base, a
unit: boundp of nil 164.1 to 109.1, of t 166.1 to 109.1;
default-boundp of nil 192.1 to 147.1; default-value of nil 195.2 to
146.1; local-variable-p of nil 239.2 to 129.2 (t alike); set-default
of a local variable 166.1 (166.1), of a watched one 810.2 (810.1).
The plain reads: boundp 70.1 (68.1 at 376d2127: LLVM now keeps the
loaded state for the slow path's alias test, `mov %ecx,%edx', and an
executed `xchg %ax,%ax' pads the path), default-boundp 70.2,
default-value 71.2, local-variable-p 71.1, set-default 84.1 (the
base's executed padding nop back on its path).  Real instructions
against the base (nops.py, cgi.py's per-instruction lists less the
executed nops): boundp's path 58 to 43, a void variable 112 to 112, a
buffer-local one 105 to 104, set-default 56 to 56; the units that
rose (boundp of a void variable 140.1 to 142.1, of a local one 131.1
to 132.1) rose by executed padding nops in native_subr_1306 (`nopl',
`xchg %ax,%ax'; 2 and 2 more than the base), the JCC-erratum
alignment, no real instruction more.

The abi.rs test fails on 44ced03f's gate build (the gate profile, 233
of 234 native_comp library tests passing): `each_subr_carries_the_
constant_entry_of_its_name' panics at abi.rs 960 for
`internal-stack-stats', whose two copies (the generated table's
constant and the run-time lookup's) are no longer one function by
`one_function'.  At 376d2127 all 234 passed.  44ced03f added no
attribute: the restructured `native_variable_entry' alone moved the
gate profile's codegen units, the trap round 465 met with an inline
hint.  The test and `one_function' are not to be changed, so b779306b
reverts 44ced03f (`git revert --no-commit', the tree 376d2127's byte
for byte), and the slow-path rises of the table above stay, reported:
nil and t +2 to +4 real instructions (the cell's test the tag-only
test brings), set-default's watched path one `jmp' (block placement),
the void kind's nops (layout).  A form of the nil-and-t change that
keeps the gate's codegen units where the test passes was not searched
for (each try a gate build); left for the landing side to decide.

## 10. Cost (the head b779306b = 376d2127's tree; bin/h466a against bin/b466a)

Native probes (run.sh/keep.py, 100,000 and 300,000, the minimal
environment), a unit, base / head / GNU, and 5.7's bound (GNU + 3 a
call, `purecopy' + 10 and `point' + 6 until A3.6, + 0.5):

| probe | base | head | GNU | bound | head against bound |
|---|---|---|---|---|---|
| purecopy | 85.2 | 67.1 | 57.0 | 67.5 | within (0.4 under) |
| point | 70.1 | 70.2 | 57.0 | 63.5 | 12.0 over GNU and 5.5 over the bound by 5.7 (the loop's +1.1 subtracted): the range test (4), a deviation by name, and the frame (2) it shares with the RefCell test (review F1) |
| boundp | 84.2 | 68.1 | 73.0 | 76.5 | within, 4.9 under GNU |
| default-boundp | 84.1 | 68.1 | 77.0 | 80.5 | within, 8.9 under GNU |
| default-value | 85.2 | 69.1 | 76.0 | 79.5 | within, 6.9 under GNU |
| local-variable-p | 92.2 | 72.2 | 78.0 | 81.5 | within, 5.8 under GNU |
| set-default | 84.1 | 83.1 | 150.0 | -- | unchanged code, a padding nop fewer |

The plan's estimates: purecopy about 68 (67.1), point about 64 (70.2:
the test stays), boundp about 75 (68.1), default-boundp about 78
(68.1), default-value about 77 (69.1), local-variable-p about 81
(72.2).  Every other native probe within 0.1 of the base but
native-mapcar (4,768.9 to 4,768.5).  Of round 465's fifteen probes
above 5.7's bound, five are within it now (purecopy, boundp,
default-boundp, default-value, local-variable-p); ten remain, point
among them by its recorded deviation.

The slow paths (section 9's table): every kind cheaper or within 0.1
but boundp of a void variable +1.0 (padding nops; real 112 to 111),
nil and t (+1.0 to +4.0, real +2 to +4), set-default of a local (+1.0,
a nop) and a watched variable (+1.0, a `jmp'); purecopy's: t 273.2 to
258.2, an equal table 273.1 to 258.1, let-bound t 273.1 to 258.2,
let-bound nil 85.1 to 67.1, local nil 128.1 to 126.2, local t 359.1 to
357.1; non-symbols cheaper (boundp 2,679.5 to 2,673.5).

probes.sh (labels b466a and h466a, one length; install directories
bin/b466a and bin/h466a, one length): native-funcall +0.1,
native-apply 0, native-mapcar 0, mapcar-bc +1.8, interp-ignore 0,
lex-rec -0.7, dyn-rec -0.7, apply-11 0, callint +165.9, callint-p
-0.1, string-match 0, killall +0.4, replace-match +9.5,
upcase-unibyte +0.2.  callint (above 50) and replace-match (above 2):
by function in section 11.  Startup, four runs each, alternating:
base 111,680,847, 111,682,673, 111,679,457, 111,681,783 (mean
111,681,190); head 111,622,641, 111,621,807, 111,622,450, 111,621,209
(mean 111,622,027): 59,163 lower.

## 11. The probes.sh rises, by function

- replace-match (+9.5 in probes.sh): fn.py, PAD min -6.9 and PAD 1000
  +10.0, glibc's malloc_consolidate and unlink_chunk moving against
  each other (-7.1/-1.7 at min, +7.1/+1.7 at 1000); of the binary's
  functions only the conservative scan's mem_find (+1.0) and its
  closure (+0.5) at min, nothing at 1000.  Placement.
- callint (+165.9 in probes.sh, above the 50 allowed): fn.py +769.4 at
  PAD min and +379.6 at 1000.  What rises is the obarray's walk:
  `StandardBuckets::lookup' +429.3/+224.3, `find_interned_in_buckets'
  +340.2/+170.2, `text_key' +156.1/+82.1, against `find_interned'
  -72.0/-36.0 and memcmp -49.7/-31.1; the round's entries fall
  (native_subr_1299 -21.0, 1293 -9.0: callint's reads of
  default-boundp and local-variable-p).  The round touches no symbol
  code.  In a third environment (keep.py's work directory,
  scratch/r466/cg/*/callint, 200 and 600) callint is 1,161,614.4
  against 1,161,625.5 (+11.1) and `find_interned_in_buckets' 1,020.6
  against 1,020.9 a unit: the walk's cost follows the environment
  (the address-keyed name cache in front of it, whose slots the
  literals' addresses choose, as round 465 found for mapcar-bc; the
  directory's name alone moves callint by up to 2,800, round 452).
  Functions of the binary do rise in both fn.py environments, so this
  is not settled by "no function rises"; the call counts of the walk in
  fn.py's environments were not taken (fn.py keeps no callgrind file).
  Left for the landing side, with these figures.

## 12. Checks on the head (b779306b, 376d2127's tree)

- `cargo test --profile gate --lib native_comp': 234 passed, abi.rs's
  `each_subr_carries_the_constant_entry_of_its_name' and the
  harness's `word_level_entries_agree_with_their_primitives' and
  `general_entries_call_their_constant_body_in_line' among them (also
  234 at 376d2127; 233 and that one failure at 44ced03f).  `--lib
  purecopy' 9 passed, `--lib plain_store' 1 passed (at 376d2127).
- cli_parity, gate profile: the round's guard and round 459's guard
  pass, plain (34 s) and under EMAXX_GC_VERIFY=1 (39 s);
  `primitives_read_and_store_variables_as_c_reads_and_stores_them'
  passed at 376d2127.
- The guard's program run directly on h466a: GNU's 1,434 lines, plain
  and under EMAXX_GC_VERIFY=1 (section 8's unmutated m466a too).
- Clippy `--all-targets --all-features -- -D warnings' clean; rustfmt
  clean at every commit.  Round audit against c8948d45: no hard
  finding, 401 changed lines, tests +1, assertions +1.
- The full gate is the landing side's.

## 13. Census

No table changed (both generated tables untouched): Linux 1,455
subrs, general fixed 1,286 and MANY 51, Darwin 1,276 and 51 (abi.rs's
counts), ENTRY_NNNN 1,455.  New code: no static, cache, table,
dispatch or type; one out-of-line C function
(`purecopy_of_redirected_flag', `#[cold] #[inline(never)]', as
`invoke_unary_subr' is; abi.rs's test passes with it), one accessor
(`SymbolKey::held'), one reader (`purify_flag_symbol'); removed
`plain_variable_value'; `symbol_value_redirected' made pub(crate).

## 14. Found, not this round's

- `purecopy' of a float or a bignum while `purify-flag' is non-nil
  answers the object itself; GNU's purecopy copies it
  (make_pure_float, make_pure_bignum; `eq' nil).
- A buffer's text grows with no BUF_BYTES_MAX test (`GapText''s
  make_gap, `replace_chars'), where insdel.c's make_gap_larger signals
  "Maximum buffer size exceeded"; what keeps `point''s range test.

## 15. Status (end of round)

Done, pushed to wip/r466 (head b779306b): the guard (c4cf1489); the
purecopy change (1135a2bc, with its redirected path's fix 376d2127),
within 5.7's bound; point's test kept and recorded by name (its 4
instructions; the entry's frame, 2, shared with A3.6's RefCell test:
12.0 over GNU, 5.5 over 5.7's bound, section 16), its comment
corrected (ecd202a3); the variable entries' plain read before the
active call (0396a73f), all four under GNU's counts; 44ced03f (nil and
t on the slow path's lookups) reverted by b779306b because it broke
abi.rs's test in the gate profile.  Mutation evidence, slow-path
measurements, probes.sh, startup, instruction-level accounts above.

Left, in order: (1) the landing side's decision on callint's probes.sh
rise (section 11: obarray walk functions rise in both fn.py
environments, +11.1 in a third), and on nil's and t's +2 to +4 real
instructions and set-default's watched path's `jmp' (sections 9, 10);
(2) a form of the nil-and-t slow path that keeps abi.rs's test
passing, if wanted; (3) point's range test, until a buffer is bounded
as GNU bounds it (a change past this stage); (4) the full gate.

## 16. The review's fixes

The review (m2/r466-review.md) found F1 to F4; the fix brief
(briefs/r466-fix.txt) asked for F2, then F3 and F4, then F1, in that
order.  Scratch: scratch/r466/fix.  Base bin/b466a, head bin/h466c
(b779306b, 376d2127's tree), F2's scratch build bin/h466d; labels and
install directories of one length (five characters).

**F2, not taken: abi.rs's test fails again.**  The narrow form
(scratch/r466/fix/f2.diff, on b779306b): in `native_variable_entry' the
slow path's symbol is `Value::bare_symbol()' (BARE_SYMBOL_P less the
unbound marker, CHECK_SYMBOL's test) for the four reads and
`symbol_cell()' for `set-default', so that nil and t reach
`native_variable_subr''s lookups and `(set-default nil ...)' still
signals from the subr's own entry; set-default's store test nested again
as the base nests it (`if let Some(symbol)', then the `match' arm with
its guard); the doc comment says so.  No other change: the plain path
and the rest of the function are 376d2127's.  rustfmt clean, `cargo
check' clean.  `cargo test --profile gate -j2 --lib native_comp': 233
passed, 1 failed (scratch/r466/fix/lib-native_comp-f2.log):
`each_subr_carries_the_constant_entry_of_its_name' panics at abi.rs 960
for `zlib-available-p' (round 465's inline hint failed on the same
subr; 44ced03f on `internal-stack-stats').  The gate build's evidence
(gdb on the test binary, a breakpoint on `FunctionSymbols::one_function'
where its two addresses differ, scratch/r466/fix/gdb.out): the first
and only pair of different addresses is zlib-available-p's, the
run-time `subr_entry' 0x12ba800 (symbol
`dispatch::treesit::LIFTED_PRIMITIVES::lifted', 8 bytes) against the
carried constant 0x1c66dc0 (`color_lcms::LIFTED_PRIMITIVES::{s4}lifted',
8 bytes).  The body is `Ok(Value::T)' (dispatch/predicates.rs 444):
`mov $0x30,%edx; xor %eax,%eax; ret', the same 8 bytes at four symbols
in three places (those two, and predicates' own zlib and libxml arms
merged at 0x17ecd00); neither address carries predicates' name, so
`one_function''s name test fails over identical code.  On the head
(0c8570e3's gate build, the same binary path, gdb-head.out) no pair of
different addresses reaches `one_function': every constant is the
lookup's own address, and all 234 pass.  The test and test_support.rs
are untouched; nothing of F2 is committed, and the worktree is the
head's.

F2's scratch release (bin/h466d: b779306b with f2.diff, build.log 1
dirty file) answers the guard's program (guard/g.el) with GNU's 1,434
lines and GNU's stderr, plain and under EMAXX_GC_VERIFY=1 (LANG=C, as
GNU's run was; fix/g).  Measured in this session, one valgrind at a
time (run.sh and keep.py copied to fix/, 100,000 and 300,000), base,
head and F2's build, a unit, with real instructions and executed
padding nops (nops.py) where a figure rose over the base:

| probe | b466a | h466c (head) | h466d (F2) | real b/h/F2 | nops b/h/F2 |
|---|---|---|---|---|---|
| boundp | 84.2 | 68.2 | 68.1 | 58/42/42 | 0/0/0 |
| default-boundp | 84.2 | 68.1 | 68.2 | | |
| default-value | 85.1 | 69.1 | 69.2 | | |
| local-variable-p | 92.1 | 72.2 | 72.1 | | |
| point | 70.1 | 70.1 | 70.1 | | |
| purecopy | 85.2 | 67.1 | 67.1 | | |
| set-default | 84.1 | 83.1 | 84.2 | 56/56/56 | 1/0/1 |
| boundp of nil | 164.2 | 165.2 | 108.1 | 134/136/79 | 4/3/3 |
| boundp of t | 166.2 | 167.1 | 108.1 | 136/138/79 | 4/3/3 |
| default-boundp of nil | 192.1 | 192.1 | 144.2 | 164/166/118 | 2/0/0 |
| default-boundp of t | 194.1 | 194.1 | 144.2 | | |
| default-value of nil | 195.2 | 199.1 | 145.1 | 169/172/117 | 0/1/2 |
| default-value of t | 197.2 | 201.1 | 145.2 | | |
| local-variable-p of nil | 239.2 | 243.1 | 131.1 | 211/215/103 | 1/1/1 |
| local-variable-p of t | 241.2 | 245.1 | 131.2 | | |
| boundp of a void variable | 140.1 | 141.2 | 141.2 | 112/111/111 | 2/4/4 |
| boundp, local | 131.2 | 130.1 | 131.1 | 105/103/103 | 0/1/2 |
| boundp, let-bound | 84.1 | 68.2 | 68.1 | | |
| boundp, aliased | 257.1 | 255.1 | 255.1 | | |
| boundp, buffer-forwarded | 155.2 | 154.1 | 155.2 | 128/126/126 | 1/2/3 |
| boundp, int-forwarded | 116.2 | 115.1 | 116.2 | 89/87/87 | 1/2/3 |
| boundp, kboard-forwarded | 139.1 | 138.1 | 139.2 | 112/110/110 | 1/2/3 |
| boundp, defvar-local | 147.1 | 146.1 | 147.1 | 120/118/118 | 1/2/3 |
| boundp, watched | 108.2 | 107.2 | 108.2 | 81/79/79 | 1/2/3 |
| boundp of a non-symbol | 2679.5 | 2673.5 | 2673.5 | | |
| set-default, local | 166.1 | 167.1 | 166.1 | 137/137/137 | 2/3/2 |
| set-default, watched | 810.1 | 811.1 | 810.1 | 775/776/775 | 6/6/6 |

The other kinds of the four reads (scratch/r466/fix/np-*.txt: void,
local, let-bound, aliased, the three forwarded, watched, a non-symbol,
for default-boundp, default-value and local-variable-p) are each at or
below the base on all three builds (head -0.9 to -23.0, F2 -0.9 to
-23.1); purecopy's six as section 10 (head and F2 alike).  So F2's form
leaves no real instruction above the base on any probe: nil and t 46 to
108 real instructions cheaper than the base, set-default's paths the
base's instruction for instruction (its executed padding nop back on
the plain path, 84.2 against 84.1), and the only unit above the base by
more than 0.1, boundp of a void variable (+1.1, as at the head), is
executed padding in native_subr_1306 with one real instruction fewer.
Against the head, F2's boundp kinds rise by an executed nop each
(native_subr_1306's second `nop', JCC alignment), none above the base.
The head keeps section 9's rises, reproduced here: nil and t +2 to +4
real instructions, set-default's watched path +1 (the `jmp'), its local
path an executed nop.  The landing side decides (the review: the
failure is the test's sensitivity to the gate profile's codegen units).

**F3 and F4, 0c8570e3** "runtime.rs, buffer_edit.rs: the comments of
purecopy and make_gap_larger": `invoke_unary_subr''s comment adds "or
while its key slot is empty"; `purify_flag_symbol''s None adds "or no
editor's slots are selected, as `held''s doc says"; the position
readers' comment says make_gap_larger tests BUF_BYTES_MAX "whenever an
insertion grows the gap (insdel.c 903, 1028, 1259, 1503 and 1649 call
make_gap only when GAP_SIZE is less than the bytes inserted)", checked
against insdel.c (insert_1_both, insert_from_string_1,
insert_from_buffer_1, replace_range, replace_range_2; make_gap 571,
make_gap_larger 468).  Every other comment of the round searched for the
claim (`git diff c8948d45 HEAD | grep -i 'insertion\|make_gap\|BUF_BYTES'`
and every comment naming BUF_BYTES_MAX or make_gap_larger in src): none
other makes it; ecd202a3's message does and stays (no amend).  Comments
only (rustfmt clean, `cargo check' clean), pushed.

**F1, this log**: sections 2, 3, 7, 10 and 15 now give `point''s frame
(`push %rax; pop %rcx', 2) as shared by the RefCell borrow test's panic
path and make_int's bignum call (h466c: `direct_native_bobp' 0xb75ac0
has it with no make_int, `direct_native_current_buffer' 0xb798c0 has
neither and no frame, its `push' only on the abort path), the deviation
"the position readers' fixnum range test" as its 4 instructions, and
the frame's 2 gone only when both A3.6's RefCell test and the range
test are.  `point' by 5.7, the loop's +1.1 subtracted: 12.0 over GNU,
5.5 over its bound of 6 + 0.5 (floor 3, RefCell 3; range test 4; frame
2).  F4's "enforces at every insertion" is corrected where it stood (the
"GNU's form" paragraph) and in section 3's account of make_gap.

**Checks.**  `cargo test --profile gate -j2 --lib native_comp' on
0c8570e3: 234 passed, abi.rs's test among them
(lib-native_comp-head.log); on F2's form: 233 and the failure above.
Clippy `--all-targets --all-features -- -D warnings' clean on 0c8570e3;
rustfmt clean.  cli_parity's guards were not run for F2 (nothing of it
is committed; its release ran the guard's program, above) nor for the
comments commit.

**Status.**  Done: F2 tried and not committed (abi.rs's test,
zlib-available-p), measured; F3 and F4 (0c8570e3); F1 here.  Left, in
order: (1) the landing side's decision on F2 (its form is f2.diff; the
head keeps nil's and t's +2 to +4 real instructions and set-default's
watched `jmp'); (2) section 15's other items (callint's probes.sh rise,
point's range test until a buffer is bounded as GNU's, the full gate).

## 17. F2 taken in the reviewer's other form (5687f4ff)

The landing side applied f2.diff with `native_bare_symbol(word)' (the
reviewer's other form, runtime.rs 3829) in place of
`object.bare_symbol()' for the four reads; set-default keeps
`symbol_cell()' and the base's nesting of its plain-store test.

**abi.rs.**  `cargo test -j3 --profile gate --lib native_comp' on the
dirty tree: 234 passed, 0 failed (f2b/lib.log), the constant-entry test
among them.

**Guard.**  The release (bin/h466e, 0c8570e3 with the change, build.log
dirty 1; the tree is 5687f4ff's) answers guard/g.el with GNU's 1,434
lines and GNU's stderr, plain and under EMAXX_GC_VERIFY=1 (LANG=C;
f2b/g, `cmp' against guard/gnu.out and gnu.err).

**Native probes** (fix/run.sh, 100,000 and 300,000; fix/np-h466e.txt):
every kind is within 0.1 of F2's first form (h466d) except
local-variable-p of a non-symbol (2,712.5 to 2,711.3, the signal path).
Against the base (b466a): boundp of nil 164.2 to 108.2, of t 166.2 to
108.1; default-boundp of nil 192.1 to 144.1, of t 194.1 to 144.2;
default-value of nil 195.2 to 145.2, of t 197.2 to 145.2;
local-variable-p of nil 239.2 to 131.1, of t 241.2 to 131.1;
set-default watched 810.1 to 810.1, local 166.1 to 166.1.  Above the
base: boundp of a void variable 140.1 to 141.2 (the head's figure, its
padding nops, section 9) and three kinds by 0.1 (point 70.1 to 70.2,
boundp of a defvar-local 147.1 to 147.2, set-default of nil 2,356.1 to
2,356.2).  The six probes of S14 and native-set-default: boundp 68.2,
default-boundp 68.1, default-value 69.2, local-variable-p 72.1, point
70.2, purecopy 67.1, set-default 84.1 (base 84.1).

**probes.sh** (m2/probes/h466e.txt against b466a.txt): callint
1,161,964.0 to 1,162,713.3 (+749.3), callint-p 16,098.5 to 16,104.7
(+6.2), mapcar-bc 33,594.6 to 33,598.2 (+3.6), replace-match +9.4 (the
head's malloc placement, section 11), the others within 2.  Startup,
four runs each under env -i: base 111,679,305 to 111,681,673, h466e
111,617,714 to 111,623,765 (f2b/startup.txt), lower.

**The rises, by function** (env/fn.py, PAD min and 1000; f2b/fn):
callint-p +0.7 and -0.4, mapcar-bc +0.0 and -2.6, neither a function
above 2.4.  callint +725.1 and +567.4, all of it the obarray walk
(StandardBuckets::lookup, find_interned_in_buckets, text_key; the
find_interned frames themselves lower).  By caller (valgrind
--separate-callers=3; f2b/tree and fn/w-callint-min):
- in f2b/tree the base walks 10 times a unit, from set_symbol_value_cell
  under command_loop_1 and call_interactively_bound (425.0 each in
  find_interned_in_buckets); the head (h466c) and h466e each walk 12,
  adding forwarded_c_value and adjust_point_for_property (85.0 each),
  section 11's literal-name lookups.  Totals a unit there: base
  1,161,415.1, head 1,161,790.3, h466e 1,161,798.4.  h466e against the
  head is +8.2, of which +10.0 is native_subr_1306 (boundp), whose
  buffer-local, forwarded, keyboard and watched kinds return to the
  base's figures (the head had them 1 lower);
- in fn/w-callint-min, rerun with --separate-callers=3, base and h466e
  each walk 12 times a unit: the base's two extra walks are
  set_global_binding (command_loop_1) and add_command_history, h466e's
  are adjust_point_for_property and forwarded_c_value.  Totals a unit:
  base 1,162,286.0, h466e 1,162,310.6 (+24.6), where fn.py's run in the
  same directory read +725.1.
Which literal names miss AddressNames moves with the binary and from run
to run; the count of walks at 85 instructions each in
find_interned_in_buckets is the rise.  Placement, as section 11 found
for the head.

**Checks on 5687f4ff.**  Ray|Ray; no attribution; the forbidden words 0;
six files naming them; no body line over 72; round_audit against
c8948d45: HARD 0, 398 changed lines, tests +1, assertions +1; rustfmt
and clippy (`--all-targets --all-features -- -D warnings') clean.  The
full gate r466b runs on 5687f4ff (r466, on b779306b, was
stopped at the integration targets after the library, the
lightweight and the binaries' stages had passed).

## Landing

- The review's findings: F1 recorded in the entry (`point''s range
  test stays a deviation by name), F2 fixed in 5687f4ff in the
  reviewer's other form (`native_bare_symbol'; the `Value::bare_symbol'
  form failed abi.rs's constant-entry test for zlib-available-p), F3
  and F4 in 0c8570e3.  The reviewer's re-check: R1 to R4 pass.
- 44ced03f broke abi.rs's constant-entry test (internal-stack-stats)
  and was reverted in b779306b.  A gate on b779306b (r466) was
  stopped, superseded by 5687f4ff.
- Gate r466b on 5687f4ff (non-root, gate profile): 3,916 passed,
  0 failed, 2 ignored; cli 30, cli_parity 309, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.
- Audit against c8948d45 at 27cc3628: no hard finding, 398 changed
  lines, tests +1, assertions +1.  Clippy clean on 5687f4ff, rustfmt
  clean; the gate profile's native_comp library tests 234 passed.
- Landed: fa8c1401 (handover entry), 27cc3628 (the CI of round 465).
- CI dispatched on 27cc3628: runs 51731696727 and 51731715427.
