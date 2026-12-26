# Round 468: the D4 stage S18, `vectorp' and `bare-symbol', and the positioned path of the `symbol-name', `symbol-plist' and `keywordp' entries (M2, D4)

Worktree /home/user/emaxx-r468, branch wip/r468, base 4fbf3541 (round
467's code, the tree of 90a71b95: /home/user/emaxx-work/bin/b468a, the
release h467n).  GNU: /home/user/emacs at 636f166c.  Scratch:
/home/user/emaxx-work/scratch/r468.

## GNU's form

data.c Fvectorp (393): `if (VECTORP (object)) return Qt; return Qnil;'
VECTORP (lisp.h) is VECTORLIKEP and no PSEUDOVECTOR_FLAG in ASIZE.
Compiled (GNU's binary, gdb): endbr64; lea -0x5(%rdi),%edx; xor
%eax,%eax; and $0x7,%edx; jne ret; movabs $0x4000000000000000,%rax; and
-0x5(%rdi),%rax; cmp $0x1,%rax; sbb %rax,%rax; and $0x30,%eax; ret.  A
symbol: 6 instructions.

data.c Fbare_symbol (832): `if (BARE_SYMBOL_P (sym)) return sym; if
(SYMBOL_WITH_POS_P (sym)) return XSYMBOL_WITH_POS_SYM (sym); xsignal2
(Qwrong_type_argument, list2 (Qsymbolp, Qsymbol_with_pos_p), sym);'
BARE_SYMBOL_P is the tag alone: Qunbound is one.  Compiled: endbr64;
push %rbx; mov %rdi,%rbx; and $0x7,%edi; je; ... mov %rbx,%rax; pop
%rbx; ret.  A symbol: 8.

data.c Fsymbol_plist (810) and Fsymbol_name (818): CHECK_SYMBOL, then
XSYMBOL's u.s.plist and SYMBOL_NAME.  CHECK_SYMBOL is SYMBOLP (lisp.h
1113: BARE_SYMBOL_P || (symbols_with_pos_enabled && SYMBOL_WITH_POS_P));
XSYMBOL (1155) of a word that is not BARE_SYMBOL_P is
XSYMBOL_WITH_POS_SYM (1128), which loads ->sym and has `eassume
(BARE_SYMBOL_P (sym))': no test of the sym's tag, of Qunbound or of the
position.  Compiled (Fsymbol_name): endbr64; test $0x7,%dil; je bare;
cmpb $0x0,globals+4417 (the flag, one byte); je .cold; mov %edi,%eax;
sub $0x5,%eax; test $0x7,%al; jne .cold; movabs; and -0x5(%rdi),%rdx;
lea -0x5(%rdi),%rax; movabs; cmp; jne .cold; mov 0x8(%rax),%rdi; lea
lispsym,%rax; mov 0x8(%rdi,%rax,1),%rax; ret: a symbol with position
under the flag, 18; wrong_type_argument in Fsymbol_name.cold.
Fsymbol_plist alike.

data.c Fkeywordp (380): SYMBOLP, `SREF (SYMBOL_NAME (object), 0) ==
':'', SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P.

lisp.h SYMBOL_WITH_POS_P (394, 1108): PSEUDOVECTORP (x,
PVEC_SYMBOL_WITH_POS), the tag and the header.

The constructors of a symbol with position in GNU: build_symbol_with_pos
(alloc.c 4004, stores SYMBOL and POSITION as given), called by
Fposition_symbol (data.c 870-887: Fbare_symbol of SYM, so a bare symbol,
Qunbound included, or a positioned one's sym; POS a fixnum or a
positioned one's pos) and by read0 (lread.c 4489: `make_fixnum
(start_position)' of an interned or uninterned symbol not nil).
pdumper.c 3121 refuses PVEC_SYMBOL_WITH_POS (error_unsupported_dump_object),
so no image holds one.

## 1. The guard (55e24b27)

Searched first.  cli_parity: round 462's
`native_byte_compiled_and_interpreted_symbol_name_plist_and_keywordp_answer_as_their_defuns'
calls `symbol-name', `symbol-plist' and `keywordp' of thirteen bare
symbols (nil, t, keywords interned, uninterned and of another obarray,
empty names, a name `aset' made begin with a colon) and each with a
position, both settings of the flag, from native code with a handler
and with none, native `funcall' of the symbol (a variable), native
`mapcar', byte code and the interpreter; `native_fixed_arity_subrs_...'
has a few `symbol-name' and `symbol-plist' rows from native code with a
handler.  Nothing called them through native `apply' or native
`funcall' of the subr object.  No cli_parity test calls `vectorp' or
`bare-symbol' from native code at all (the two are used only as helpers
in other programs).  The S0 agreement harness (runtime.rs,
`word_level_entries_agree_with_their_primitives') compares the entries
of `vectorp', `bare-symbol', `symbol-name', `symbol-plist' and
`keywordp' with their primitives over `sample_objects' (a vector, an
empty vector, a record, a bool-vector, char-tables, strings, fixnums,
nil, t, symbols, keywords, symbols with position of a symbol, a keyword
and nil, ...), both settings; that is Emaxx against Emaxx, not GNU.
`symbol_name_and_symbol_plist_entries_agree_over_the_samples' gives the
unbound marker to `symbol-name', `symbol-plist' and `keywordp' (round
462's c8e77f3f), not to `bare-symbol'.

Added: one cli_parity test,
`native_byte_compiled_and_interpreted_vectorp_and_bare_symbol_answer_as_their_defuns':
`vectorp' and `bare-symbol' of a vector, an empty vector, a record, a
string, a bool-vector, a char-table, a fixnum, a cons, a float, nil, t,
`zz-sym', `:zz-kw', uninterned `zz-un' and `:k', and the six symbols
each with a position, flag nil and t, from nine callers (native with no
handler, native with one, byte code, the interpreter, native `funcall'
by symbol and of the object, native `apply' by symbol and of the
object, native `mapcar'); `symbol-name', `symbol-plist' (plists set,
nil's and t's to the program's own) and `keywordp' of the twelve
symbols, bare and positioned, both settings, through the three callers
not covered (native `funcall' of the object, native `apply' by symbol
and of the object); the frames between the debugger and the caller at
`bare-symbol''s signal of 5, "zz" and [a] from seven callers.  159
lines, GNU's and the base's (b468a) the same; the test passes on the
base code in 35.6 s, plain and under EMAXX_GC_VERIFY=1 (34.3 s).  And
one library row: `bare-symbol''s entry given the unbound marker in
`symbol_name_and_symbol_plist_entries_agree_over_the_samples', both
settings, which must signal as the primitive does (passes on the base,
plain and under EMAXX_GC_VERIFY=1).

## 2. `bare-symbol''s unbound test: kept

The plan drops it only if no path can hand native code the unbound
marker.  One path is enough to keep it, and there is one:
`backtrace--locals' (GNU eval.c 4140-4190) answers the new value of
each let binding below the frame by `backtrace_eval_unrewind', and for
a dynamically let-bound variable made void inside the `let' that value
is Qunbound: `(let ((zz-v 1)) (makunbound 'zz-v) (backtrace--locals 1
#'zz-g))' (scratch/r468/unb.el) gives `((zz-v . unbound))' on GNU and
`((zz-v . #<unbound>))' on the base.  GNU's `bare-symbol' of that cdr
answers `unbound' (BARE_SYMBOL_P is the tag alone), `symbolp' t and
`symbol-name' "unbound"; the base's `bare-symbol' signals
`(wrong-type-argument (symbolp symbol-with-pos-p) #<unbound>)',
`symbolp' nil, `symbol-name' wrong-type-argument: Emaxx's
`Value::is_symbol' and `kind' do not take the marker for a symbol
(outside the round: an answer would change).  Native code is handed any
value Lisp holds, so a native `(bare-symbol x)' can be given the marker,
and without the test the entry would answer it where the subr's own
call, which byte code and the interpreter make, signals.  The test
stays, recorded by name, "bare-symbol's entry keeps the unbound test"
(3 instructions, `cmp $0x60', `setne', `test', which 5.7's +3 for a
word entry names).  Its guard row is the library row above (the
mutation below).  The probe is within 5.7's bound with it: 64.1 a call
against GNU's 60.0, an excess of 3.0 after the loop's 1.1, against 3.5.

## 3. `vectorp''s predicate in line (7aaab283)

Before: `direct_native_vectorp' (runtime.rs) is `native_type_predicate
(predicates::vectorp, value)', and `predicates::vectorp' (#[inline])
called `is_vector_value' (interactive.rs 955, no attribute, 68
callers), which LLVM kept out of line: the entry `push; call
is_vector_value; xor; test; mov $0x30; cmove; pop; ret' (8) and the
function's tag-set test (`mov; and; xor; mov $0xdc; bt; jae; test; je;
...'), 18 for a symbol against Fvectorp's 6.

The change: `predicates::vectorp''s body is the arm's expression itself
(the plan's 2.3: the arm's present expression, not a new reading of
VECTORP), `matches!(value.kind(), Kind::Vector(_))', written as
`bufferp', `markerp' and `recordp' beside it are.  No attribute; the
subr's arm calls the same predicate.  `is_vector_value' is unchanged
for its other callers.  h468a (7aaab283's tree):

    direct_native_vectorp: mov %edi,%eax; and $0x7,%eax; cmp $0x5,%eax;
      jne -> xor %eax,%eax; ret                       (a non-vectorlike: 6)
      mov -0x5(%rdi),%rcx; mov $0x30,%eax; bt $0x3e,%rcx; jae -> ret
                                                      (a vector: 9)
      shr $0x18,%ecx; and $0x3f,%ecx; add $-2,%rcx; cmp $0x21,%rcx;
      ja -> ret; movzbl table(%rcx),%eax; ret         (a pseudovector: 15)

The pseudovector's table is `kind''s: `VectorTag::from_word' answers
Normal, so Kind::Vector, for a type number none of its arms names (0,
7, 19-21, 36 and above), and the arm's expression answers t of such an
object as `is_vector_value' did; GNU's VECTORP answers nil of every
pseudovector (`movabs; and; cmp; sbb; and', 5 where Emaxx has 6).  No
object of those type numbers is made; writing GNU's VECTORP instead
would be a new reading of the macro, which the plan's 2.3 excludes, and
the path is not the probe's.

abi.rs's `each_subr_carries_the_constant_entry_of_its_name' and the
rest of `cargo test --profile gate --lib native_comp' (234) pass.

Instructions an iteration (callgrind, the minimal environment, 100,000
and 300,000 iterations; base b468a and head h468a in one session; GNU
in the same session):

    probe                     base    head    GNU
    native-vectorp (a symbol) 71.2    59.1    58.0
    s-vectorp-vec  (a vector) 74.1    62.1    63.0
    s-vectorp-rec  (a record) 82.1    68.2    63.0
    s-vectorp-swp-t           82.2    68.1    63.0  (symbol with position, flag t)
    s-vectorp-fix  (5)        68.2    59.1    58.0
    s-vectorp-str  ("s")      68.1    59.2    58.0
    s-vectorp-nil             71.1    59.2    58.0
    s-vectorp-sym-t           71.1    59.1    58.0  (a symbol, flag t)

native-vectorp: (59.1 - 51.1) - (58.0 - 50.0) = 0.0 over GNU, within
5.7's 3.5.  Every kind cheaper than the base; a pseudovector 4.1 over
GNU after the loop's 1.1: 15 instructions against Fvectorp's 11, the
type bits' table where GNU tests the flag alone (`kind''s mapping
above), a slow path no probe of 5.1 takes.

## 4. The positioned path without the tests of states no maker makes

Round 462's re-check (R1): on the positioned path of the `symbol-name'
and `symbol-plist' entries 10 of the 13 instructions over GNU's test
states no constructor makes: the position a fixnum (`mov 0xb(%rdi);
and $3; cmp $2; jne', and a padding nop), the sym's unbound marker
(`cmp $0x60; je') and the sym's symbol tag (`mov; and $7; jne'), where
GNU's XSYMBOL_WITH_POS_SYM has `eassume (BARE_SYMBOL_P (sym))' and
reads no position.  `keywordp_of_vectorlike' tests the position and
the sym's tag likewise; the body's `symbol_with_pos_words'
(interactive.rs), which `bare_symbol_of', `remove_pos_from_symbol',
`symbol_with_pos_pos', `predicates::keywordp' and
`symbol_with_pos_parts' read, tests the position.

### The search: every maker of a symbol with position

Allocation: `SymbolWithPosRef::allocate' (alloc/vectors/symbols_with_pos.rs)
is the one function that writes a PVEC_SYMBOL_WITH_POS header; its one
caller is `Value::positioned_symbol' (types.rs 2599).  Its callers
outside tests (grep `positioned_symbol(' over src, the test modules
excluded):

- `position-symbol' (dispatch/lists.rs 845-870), Fposition_symbol: SYM
  is `Kind::Symbol', `Kind::Nil' or `Kind::T' (a symbol-tagged word
  other than the unbound marker, whose `Kind' is Unbound and which
  therefore signals here), or a symbol with position's sym through
  `symbol_with_pos_parts' (so by induction such a symbol); POS is
  `Value::Integer (position)' of a `Kind::Integer' (a fixnum: i64 in
  fixnum range) or of `symbol_with_pos_parts''s fixnum.  So a fixnum and
  a bare symbol other than the marker.  (GNU's takes Fbare_symbol (SYM),
  and its BARE_SYMBOL_P takes Qunbound: the same difference as section
  2, outside the round.)
- the reader (reader.rs 2590-2613), read0's `locate_syms' branch:
  `Value::Integer (position)' of the token's start (a fixnum below 2^61,
  an input of that many characters being impossible) and SYMBOL, made
  by `SymbolName::make_symbol' (a new heap symbol), `intern_symbol' of a
  function stream (print.rs 1404: `intern_in_obarray', a symbol of an
  obarray) or `resolve_symbol' (reader.rs 1000: the context's `intern'
  or `Value::symbol', an interned symbol); nil is excluded, as GNU's
  `!NILP (result)'.  No obarray holds the unbound marker's cell:
  `define_lispsym' (types/symbols.rs 1396) interns nil and t alone, as
  lread.c's define_symbol (5002-5009) leaves Qunbound uninterned.

Copies and loads:

- The image: the dumper refuses the object (pdumper/context.rs 1323,
  "pseudovector type 6", as pdumper.c 3121), tested by
  `positioned_symbols_are_rejected_as_in_gnu_dump_vectorlike'; so no
  image holds one and the load makes none.
- `ImageGraphCopier' (eval.rs 4819-4935) is `#[cfg(test)]', and so is
  `SymbolWithPosRef::initialize', the one writer of the two fields
  after allocation; it copies a symbol to a symbol and a fixnum to
  itself.  `positioned_symbol_raw_stores_are_visible_...' (a test)
  writes a symbol and a fixnum through the native pointer.
- Native code reads the fields only: the backend's
  GET_SYMBOL_WITH_POSITION and `symbol_with_pos_sym' are rvalue loads
  (backend.rs 1912-1990, 2279), as comp.c's emit_SYMBOL_WITH_POS_SYM.
- The collector neither moves a symbol with position nor rewrites its
  fields (the census and cleanup arms of vectors.rs 1650, 1756, 1858
  only count and free); `aset', `fillarray' and the sequence functions
  refuse it (no array).

So every symbol with position holds a fixnum and a bare symbol other
than the unbound marker, and the three tests are cost only.

### The change

`native_positioned_symbol' (the `symbol-name' and `symbol-plist'
entries' path for a word without the symbol tag): SYMBOL_WITH_POS_P
(`symbol_with_pos_ref', the tag and the header), the flag, then the
sym's cell (`SymbolName::of_word') with no test.
`keywordp_of_vectorlike': SYMBOL_WITH_POS_P, the flag, the sym's cell.
`symbol_with_pos_words': both words, no test.  `symbol_with_pos_parts'
keeps `position.fixnum()?', which gives its i64 (outside the five
subrs' paths).  `predicates::keywordp''s positioned arm (byte code's
and the interpreter's) keeps its `Kind::Symbol' match, which asks
whether the sym is a keyword, not whether it is a symbol.

### The order: the type before the flag, recorded by name

GNU's SYMBOLP tests symbols_with_pos_enabled (`cmpb $0x0,globals+4417',
one instruction and a branch) before SYMBOL_WITH_POS_P.  Emaxx's flag
is `mov %fs:..,%rax; test; je abort; mov (%rax); mov (%rax); mov
0xef0(%rax); cmpb $0x1,0x2478(%rax); jne' (8, three dependent loads
behind the active call).  Taking GNU's order on these paths:

- a symbol with position, flag set (the probes): the same instructions
  in another order;
- a symbol with position, flag clear (a signal from `symbol-name' and
  `symbol-plist', nil from `keywordp'): 7 fewer (the header test
  skipped);
- every other word without the symbol tag: the flag read added, 8 more
  for a non-vectorlike word (base: `cmp $5; jne', then the decline) and
  1 more for a vectorlike one (base: the header test, 5, then the
  decline).  `keywordp' of a fixnum, a string or a cons answers nil on
  this path with no signal (61.1 at the base, under GNU's 63.0), and
  would be dearer than the base; `symbol-name' and `symbol-plist' of
  them signal (about 1,600 a call), 8 more each.

GNU's order is dearer than the base on those paths, so the base's order
stays, recorded by name in `native_positioned_symbol''s comment: "the
positioned path tests the type before the flag" (`keywordp_of_vectorlike'
names the same order).  No existing test forbids either; ordinary words
reaching these paths read no flag in either order but GNU's.

### Build and figures (4a960518; release h468b)

abi.rs's `each_subr_carries_the_constant_entry_of_its_name' and the
rest of `cargo test --profile gate --lib native_comp' (234) pass;
`--lib positioned' 33; cli_parity's 40 tests whose names hold
`symbol' (round 462's guard and this round's among them) pass, and the
two guards under EMAXX_GC_VERIFY=1.

h468b's `symbol-name' entry (native_subr_1313) of a symbol with
position, flag set, instruction-level callgrind (cgi.py), 22 executed:

    mov %rdi,%rax; and $0x7,%rax; jne        the symbol tag (no)
    cmp $0x5,%eax; jne                       VECTORLIKEP
    movabs $0x4000000006000000,%rax; lea 0x39000000(%rax),%rcx;
    and -0x5(%rdi),%rcx; cmp %rax,%rcx; jne  PVEC_SYMBOL_WITH_POS
    mov %fs:..,%rax; nop; test %rax,%rax; je abort
    mov (%rax),%rax; mov (%rax),%rax; mov 0xef0(%rax),%rax;
    cmpb $0x1,0x2478(%rax); jne              the flag
    mov 0x3(%rdi),%rdi                       ->sym
    mov 0xf42c08(%rdi),%rax; ret             SYMBOL_NAME

GNU's Fsymbol_name, 19: endbr64; test $0x7,%dil; je; cmpb
$0x0,globals+4417; je .cold; mov %edi,%eax; sub $0x5,%eax; test
$0x7,%al; jne .cold; movabs; and -0x5(%rdi),%rdx; lea -0x5(%rdi),%rax;
movabs; cmp; jne .cold; mov 0x8(%rax),%rdi; lea lispsym,%rax; mov
0x8(%rdi,%rax,1),%rax; ret.

Each side's unmatched instructions: Emaxx's tag kept in a register
(`mov %rdi,%rax; and; jne', 3, against `test; je', 2: +1); VECTORLIKEP
`cmp $5; jne' (2) against `mov; sub; test; jne' (4: -2); the header
(5) against 6 (-1); the flag, `mov %fs:; test; je; mov; mov; mov;
cmpb; jne' (8) against `cmpb; je' (2: +6, of which ACTIVE_CALL's
`test', `je' and the record's interpreter pointer are 5.7's floor of
3, and the two further loads to the flag's byte the interpreter's
layout); the sym and the name `mov; mov' (2) against `mov; lea; mov'
(3: -1); GNU's `endbr64' (-1); one executed padding nop, `nop' at
b897bf before `test' (+1).  Net +3, the probe's 3.0 over GNU (75.1
against 71.0: by function Emaxx's `<' 27.00, the loop 26.01, the entry
22.00; GNU's Flss 26.00, the loop 26.01, Fsymbol_name 19.00, so the
loop's +1.0 is `<''s 27 against Flss's 26).  `symbol-plist''s entry
(native_subr_1314) is the same instructions with the plist's offset,
22 against Fsymbol_plist's 19.

    probe (instructions an iteration)    base    head    GNU   head over GNU, loop off
    native-symbol-name-pos              84.2    75.1    71.0   +3.0
    native-plist-pos                    84.1    75.1    71.0   +3.0
    native-symbol-name                  60.1    60.1    58.0   +1.0
    native-plist                        60.1    60.1    58.0   +1.0
    native-keywordp                     67.2    67.1    64.0   +2.0
    native-bare-symbol                  64.2    64.1    60.0   +3.0
    native-funcall-subr                216.1   216.2   209.0   +6.1
    s-bare-swp-nil                      80.2    76.1    69.0
    s-bare-swp-t                        80.1    76.2    69.0
    s-bare-nil                          64.1    64.2    60.0
    s-bare-sym-t                        64.2    64.2    60.0
    s-bare-fix (signal, caught)       2993.9  2993.9  2039.6
    s-bare-vec-t (signal, caught)     3010.0  3010.0  2080.3
    s-name-swp-nil (signal)           2611.8  2607.9  1642.5
    s-name-fix (signal)               2593.8  2593.8  1642.3
    s-name-fix-t (signal)             2605.8  2605.8  1682.5
    s-name-vec-t (signal)             2618.9  2618.8  1688.5
    s-name-nil                          60.1    60.1    58.1
    s-name-sym-t                        60.1    60.1    58.0
    s-name-swpnil-t                     84.2    75.2    71.0
    s-plist-swp-nil (signal)          2711.9  2707.9  1642.5
    s-plist-fix (signal)              2701.8  2701.8  1642.5
    s-plist-vec-t (signal)            2727.9  2727.8  1688.5
    s-plist-sym-t                       60.1    60.2    58.0
    s-kw-swp-t (:foo with position)    102.1    94.1    81.0
    s-kw-swpsym-t                       99.1    91.1    76.0
    s-kw-swp-nil                        89.2    80.2    60.0

(The scratch probes: scratch/r468/probes, made by mkprobes.py; `-t'
is the flag set around the loop, `swp' a symbol with position; a
signal is caught by a `condition-case' in the loop.)

The two probes the plan names come to 75.1 (its estimate about 74),
3.0 over GNU after the loop, within 5.7's 3.5.  No kind is dearer than
the base beyond 0.1.

## 5. The guard's extension (3e80e7ab)

Before the mutations below, no row gave the positioned paths a
vectorlike object whose first payload word is a keyword: a symbol with
position's sym is that word, so `keywordp''s positioned path without
its SYMBOL_WITH_POS_P header test (M7 below) answered every existing
row as GNU's (round 462's guard: 0 lines; this round's first form: 0).
Added: `vectorp', `bare-symbol', `symbol-name', `symbol-plist' and
`keywordp' of `(vector :zz-kw 1)' and `(record :zz-kw)', flag nil and
t, the nine callers; GNU, the base (b468a) and 4a960518 print the same
179 lines, plain and under EMAXX_GC_VERIFY=1.

## 6. The mutations (scratch builds, not committed)

One gate build on 3e80e7ab with each exclusion of the round's paths
switched off by `EMAXX_MUT=Mn' (scratch/r468/mutate.py; M1, M2 and M8,
which the image's own native code and the compiler reach, only after
the program has compiled its callers, by a file the scratch copy of
each guard program writes then: mut/guard-on.el, mut/guard462-on.el);
`git checkout' of the three files afterwards.  "guard" is this round's
cli_parity program (179 lines), "462" round 462's (304), each diffed
against GNU's output; the library tests run the gate test binary.

- M1, `vectorp' without the PSEUDOVECTOR_FLAG test (every vectorlike a
  vector; the predicate is shared by the arm and the entry): guard 20
  lines differ (`vectorp' of the record, the bool-vector, the
  char-table and each symbol with position, t from every caller, both
  settings); 462 none (it calls no `vectorp').
- M2, `vectorp' without the tag test (the header read of any word): the
  guard's process aborts at the first `vectorp' of a word that is not
  vectorlike ("misaligned pointer dereference", predicates.rs).
- M3, `bare-symbol''s entry without its unbound test: the library row
  of 55e24b27 fails ("bare-symbol of [Unbound]: the primitive answers
  Err(... wrong-type-argument (symbolp symbol-with-pos-p) ...), its
  entry Ok(Unbound)").  No cli_parity row can show it: GNU answers the
  marker where Emaxx's subr signals (section 2).
- M4, the `symbol-name' and `symbol-plist' entries' positioned path
  without the flag test: guard 12 lines, 462 54 lines (each symbol with
  position, flag nil, answered where GNU signals); the agreement test
  fails ("symbol-name of [SymbolWithPos ...]: the primitive answers
  Err(...)").
- M5, that path without SYMBOL_WITH_POS_P's header test (any
  vectorlike's first payload word taken for the sym): guard 4 lines
  (the two keyword-slot objects, flag t, `symbol-name' and
  `symbol-plist' answering ":zz-kw" and `:zz-kw''s plist from the native
  callers where GNU signals); 462 4 lines ([a b], flag t, answering
  "a" and `a''s plist); the agreement test aborts (a debug assertion of
  `SymbolName::of_word', types.rs 1657, of a sample's first word).
- M6, `keywordp_of_vectorlike' without the flag test: guard 1 line
  (`:zz-kw' with position, flag nil, t from the three new callers),
  462 4 lines (the keywords with position, flag nil, t from the four
  native callers); the agreement test fails ("keywordp of
  [SymbolWithPos ... :word-level-sample ...]: its entry answers T, the
  primitive Nil").  (A first form of this mutation, `M6 || flag &&
  keyword', dropped the keyword test with the flag; it was rebuilt.)
- M7, `keywordp_of_vectorlike' without SYMBOL_WITH_POS_P's header test
  (the first payload word of any vectorlike taken for the sym): guard 2
  lines, both rows of section 5 (`keywordp' of the vector and the
  record whose first slot is `:zz-kw', flag t, t from the native
  callers); without those rows none, and 462 none; the agreement test
  segfaults.
- M8, the body `symbol_with_pos_words' without SYMBOL_WITH_POS_P's
  header test (any vectorlike's two payload words taken for sym and
  position; the body is the arms' and `bare-symbol''s entry's): the
  guard's process aborts after it has compiled its callers, in
  `alloc.rs' 2191 (a null NonNull of a word read from an empty
  vector's payload); the agreement test fails ("symbolp of [Vector
  ...]: its entry answers Nil, the primitive T", the arm taking a
  vector for a symbol under the flag).

The tests removed are each cost only: the guards (179 and 304 lines),
the agreement tests and the library's `positioned' tests answer alike
with them gone (4a960518), and no maker makes the states they tested
(section 4).

## 7. Measurements (base b468a, head h468b = 4a960518's tree; one session)

Install paths of one length (bin/b468a, bin/h468b; probes.sh labels b468a and
h468b).  Every native probe (tools/perf/probes/native-*.el; round 467's
runner copied as scratch/r468/run.sh, run2.sh, keep.py), 100,000 and
300,000 iterations, the minimal environment; GNU's binary in the same
session under `ulimit -v 3000000' and `timeout 60'.  "over" is (head -
51.1) - (GNU - 50.0), 5.7's excess; the bound is 3.5 a call into a subr.

    probe                       base      head    head-base   GNU     over
    native-apply                 560.1     560.2    +0.1     545.0   +14.1
    native-assoc                 168.1     168.2    +0.1     167.0    +0.1
    native-bare-symbol            64.1      64.1    +0.0      60.0    +3.0
    native-base                   51.2      51.1    -0.1      50.0    +0.0
    native-boundp                 68.1      68.1    +0.0      73.0    -6.0
    native-char-table-p           61.2      61.2    +0.0      58.0    +2.1
    native-concat                924.7     924.7    +0.0    1080.4  -156.8
    native-cons                   88.0      88.0    +0.0     401.2  -314.3
    native-current-buffer         60.1      60.2    +0.1      56.0    +3.1
    native-default-boundp         68.1      68.1    +0.0      77.0   -10.0
    native-default-value          69.2      69.1    -0.1      76.0    -8.0
    native-delq                  176.2     176.2    +0.0     151.0   +24.1
    native-eqlsign                82.1      82.1    +0.0     140.0   -59.0
    native-funcall-native        201.1     201.2    +0.1     207.0    -6.9
    native-funcall-subr          216.1     216.1    +0.0     209.0    +6.0
    native-funcall               350.1     350.1    +0.0     316.0   +33.0
    native-geq                    83.2      83.2    +0.0      81.0    +1.1
    native-keywordp               67.2      67.1    -0.1      64.0    +2.0
    native-local-variable-p       72.1      72.1    +0.0      78.0    -7.0
    native-logand                112.2     112.2    +0.0     147.0   -35.9
    native-mapcar               4768.8    4768.8    +0.0    5777.7 -1010.0
    native-maphash              3172.2    3172.2    +0.0    3188.0   -16.9
    native-max                    83.2      83.2    +0.0     185.0  -102.9
    native-member                167.1     167.1    +0.0     160.0    +6.0
    native-min                    83.1      83.1    +0.0     182.0  -100.0
    native-minus                  86.2      86.1    -0.1     152.0   -67.0
    native-nth-var                82.1      82.1    +0.0     101.0   -20.0
    native-nth                    58.1      58.1    +0.0      57.0    +0.0
    native-plist-pos              84.2      75.2    -9.0      71.0    +3.1
    native-plist                  60.1      60.2    +0.1      58.0    +1.1
    native-plus                   86.1      86.2    +0.1     151.0   -65.9
    native-point                  70.1      70.1    +0.0      57.0   +12.0
    native-purecopy               67.1      67.1    +0.0      57.0    +9.0
    native-quo                   175.1     175.1    +0.0     158.0   +16.0
    native-recordp                59.1      59.2    +0.1      58.0    +0.1
    native-set-default            84.1      84.2    +0.1     150.0   -66.9
    native-subr                   76.1      76.1    +0.0      73.0    +2.0
    native-symbol-name-pos        84.2      75.2    -9.0      71.0    +3.1
    native-symbol-name            60.1      60.1    +0.0      58.0    +1.0
    native-symbol-with-pos-p      59.1      59.2    +0.1      58.0    +0.1
    native-vectorp                71.2      59.2   -12.0      58.0    +0.1
    native-window-nil            141.1     141.1    +0.0     121.0   +19.0
    native-window                148.2     148.1    -0.1     144.0    +3.0

The round's five probes: `vectorp' 71.2 to 59.2 (plan's estimate about
61; 0.1 over GNU, within 3.5), `symbol-name-pos' 84.2 to 75.2 and
`plist-pos' 84.2 to 75.2 (estimate about 74; 3.1 over GNU, within
3.5), `bare-symbol' 64.1 unchanged (3.0 over, within: the kept
unbound test is its 3), `keywordp' 67.2 to 67.1 (2.0 over, within).
Every other native probe within 0.1 of the base (the round touches
none of their code).  The excesses over the bound that remain
(`apply', `delq', `funcall', `funcall-subr', `member', `point',
`purecopy', `quo', `window-nil') are other stages' and unchanged.

Left over GNU, instruction by instruction (instruction-level callgrind
of both sides, cgi.py; by function every probe is the loop 26.01 on
both sides, Emaxx's `<' 27.00 against Flss 26.00, and the entry):

- `vectorp' of a symbol: `direct_native_vectorp' 6.00 (`mov %edi,%eax;
  and $0x7,%eax; cmp $0x5,%eax; jne; xor %eax,%eax; ret') against
  Fvectorp 6.00 (`endbr64; lea -0x5(%rdi),%edx; xor %eax,%eax; and
  $0x7,%edx; jne; ret'): Emaxx's `mov', `cmp' against GNU's `endbr64',
  `lea'; nothing left; the probe's 1.1 is `<''s 27 against 26 and the
  runs.
- `symbol-name-pos', `plist-pos': section 4, +3 (the flag's three
  loads and ACTIVE_CALL's test beyond GNU's `cmpb' +6, of which 5.7's
  floor is 3; the tag kept in a register +1; one executed padding nop
  +1; VECTORLIKEP -2, the header -1, the sym's load -1, `endbr64' -1).
- `bare-symbol' of a symbol: native_subr_1312 11.00 (`push %rax; mov
  %rdi,%rax; mov %rdi,%rcx; and $0x7,%rcx; sete %dl; cmp $0x60,%rdi;
  setne %sil; test %dl,%sil; jne; pop %rcx; ret') against Fbare_symbol
  8.00 (`endbr64; push %rbx; mov %rdi,%rbx; and $0x7,%edi; je; mov
  %rbx,%rax; pop %rbx; ret'): Emaxx's `cmp $0x60', `setne', `test' (the
  unbound test, kept, section 2), `sete' against GNU's `je''s flag use
  (`and; jne' against `and; je' plus the set/test pair), GNU's
  `endbr64' and its `mov %rbx,%rax' against Emaxx's second `mov'; the
  frame (`push', `pop') is on both sides.  Net +3, all the unbound
  test's.
- `keywordp' of a symbol: `direct_native_keywordp' 14.00 against
  Fkeywordp 12.00: unchanged code (round 462's), within the bound.

probes.sh (bin/b468a against bin/h468b, m2/probes/b468a.txt and
h468b.txt): native-funcall 388.2 and 388.1, native-apply 388.1 both,
native-mapcar 3000.6 both, mapcar-bc 33593.0 to 33597.7 (+4.7),
interp-ignore 2957.0 both, lex-rec 44428.2 to 44427.6, dyn-rec 29541.0
to 29541.4, apply-11 1254.7 both, callint 1162729.9 to 1161888.4
(-841.5), callint-p 16098.3 to 16098.7, string-match 2561.6 to 2561.7,
killall 33817.4 to 33817.5, replace-match 30276.5 to 30267.1 (-9.4),
upcase-unibyte 6815.0 to 6814.9.  Only mapcar-bc is dearer by more
than 2 (below).

Startup, four runs each under env -i (callgrind totals): the base
111,598,639, 111,599,625, 111,599,843, 111,599,842, mean
111,599,487.25; the head 111,599,670, 111,597,963, 111,598,604,
111,597,779, mean 111,598,504.0: 983.25 lower.

Text: 13,614,665 bytes (b468a) to 13,614,689 (h468b), 24 larger
(h468a, the `vectorp' change alone, 13,614,809).

mapcar-bc's +4.7, by function (env/fn.py, scratch/r468/fn-mapcar-bc-*.txt):
PAD min 33585.7 to 33593.4 (+7.7), PAD 1000 33589.1 to 33588.6 (-0.5);
no function rises by more than 2.0 in either (PAD min: the randomly
seeded HashMap's insert +2.0, pdumper_load +1.6, then
StandardBuckets::lookup +0.8 and find_interned_in_buckets +0.6;
PAD 1000: lookup +0.8 and find_interned_in_buckets +0.6, pdumper_load
-0.4).  The obarray walk's +1.4 is in both environments, so it was
taken to its callers (valgrind --separate-callers=3, both binaries in
one directory, scratch/r468/sepw, sep.py): all of it is
`find_interned' under `symbol_value_cell' under `collect_active' (+1.15
with text_key and memcmp) and under `read_eval_buffer_loop' (+0.54):
literal variable names that the head finds by walking the obarray
where the base finds them in the symbol-name address cache
(`AddressNames', types/symbols.rs 34), which round 466 recorded as
moving with the binary's layout.  Neither caller is on the round's
paths; the round touches no symbol-lookup code.  Placement.

## 8. Checks

- rustfmt `--check' clean before each commit; `cargo check' (dev)
  before 02e02028; the gate builds of the others.
- `cargo clippy -j2 --all-targets --all-features -- -D warnings' on
  3e80e7ab: clean (exit 0).
- `cargo test --profile gate --lib native_comp' (234, abi.rs's
  `each_subr_carries_the_constant_entry_of_its_name' among them) after
  7aaab283's change and after 4a960518's: pass.  `--lib positioned'
  (33): pass.  cli_parity's 40 tests matching `symbol': pass on
  4a960518.  The two guards (round 462's and this round's) and the
  agreement tests under EMAXX_GC_VERIFY=1 on the head: pass.
- The round audit (`tools/round_audit.py --base 4fbf3541', read only):
  0 hard findings; 218 changed lines, tests +1/-0, assertions +1/-0.
- No static, OnceLock, thread-local, cache, table, dispatch or type
  added; no attribute added or changed; the changes stay inside the
  five subrs' entries and the body `symbol_with_pos_words' they share
  with `remove-pos-from-symbol', `symbol-with-pos-pos' and
  `position-symbol' (whose answers no object can change: section 4).

## 9. Status at hand-back

Done, in order: the guard (55e24b27); `vectorp''s predicate in line
(7aaab283); `bare-symbol''s unbound test kept and recorded by name
(02e02028, a comment: section 2); the positioned paths and the body
without the tests of states no maker makes (4a960518); the guard's
extension (3e80e7ab); the mutations (section 6); every native probe,
probes.sh, startup and the text against the base (section 7); clippy;
the native compiler's library tests on the gate profile.

The whole library suite (gate profile) on 3e80e7ab's code: a serial
`cargo test --profile gate -j3 --lib' ran 1,036 tests in 45 minutes
(runtime tests serialize on the runtime) with one failure, eval_02's
`byte_compile_file_reports_an_unwritable_target_like_gnu', the
expected one as root; the other 2,882 were run in three processes of
the same test binary (RUST_MIN_STACK and RUST_TEST_THREADS as
.cargo/config.toml sets them; scratch/r468/lib-part-0[012].log).

Result: 3,906 passed, 10 failed, 2 ignored (3,918).  The ten fail on
the base's test binary as well (built from 4fbf3541's src in this
worktree, scratch/r468/base-libtest, the sources restored after):
eval_02's `byte_compile_file_reports_an_unwritable_target_like_gnu',
compat_01's `file_writable_p_is_nil_for_missing_files_in_unwritable_directories'
and compat_02's `save_buffer_skips_unmodified_and_unchanged_files' are
root's (all three pass on the head's binary as the user `gate'); six
depend on this session's environment and pass on the head's binary
under the gate's `env -i HOME PATH LANG=C LC_ALL=C' as `gate'
(uninterned_symbols' `coding_types_and_eol_types_are_their_symbols_not_their_names',
primitives::tests' `char_charset_family_follows_charset_c',
`conversions_run_in_codings_work_buffer_through_safe_call',
`current_column_scans_back_as_indent_c_in_a_plain_buffer',
`file_names_reach_the_host_through_encode_file_and_return_through_decode_file',
`print_prunes_charset_properties_like_print_prune_string_charset'; the
base's binary fails all six in the session's environment too); one,
`dump_emacs_portable_restores_context_and_reports_native_image_limit',
fails on this machine as `gate' under the gate's environment on the
head and on the base alike (tests.rs 7435, "root group
CodingSystemHashTable": iso-2022-7bit's charset list restored in
another order, `40 41 ... 52 53' moved), so it is not the round's.

What is left of the round: nothing of the plan's S18 within the
brief; the landing side's review and gate.  Of 5.7's bound, the five
probes are within it (section 7).

Found, not this round's (one line each):
- The unbound marker is no symbol to Emaxx (`Value::is_symbol', `kind'):
  `backtrace--locals' hands Lisp the marker, and GNU's `symbolp' of it
  is t, `symbol-name' "unbound", `bare-symbol' and `position-symbol'
  take it, where Emaxx's answer nil or signal (scratch/r468/unb.el).
- `vectorp' (and `is_vector_value''s callers) answer t of a pseudovector
  whose type number `VectorTag::from_word' does not name, where GNU's
  VECTORP answers nil; no such object is made.
- `dump_emacs_portable_restores_context_and_reports_native_image_limit'
  fails on this machine at the base (the restored charset order above).
- `bare-symbol''s entry keeps a frame (`push', `pop') on its main path
  for `invoke_subr''s slice, where `symbol-name''s jumps to
  `invoke_unary_subr'; GNU's has a frame too, so the probe does not
  show it.

## Landing

- The review's findings: F1 (`vectorp''s comment called its body
  lisp.h's VECTORP) fixed by a324d4a6; the re-check at a324d4a6 passed
  it.  The review's log corrections: GNU's order costs 8 or 6 more (the
  "+1" holds only with the flag clear); M5's abort is types.rs's
  impossible_tag; the unbound test is 4 instructions, net 3.  The entry
  carries the corrected figures.
- Gate r468 on 3e80e7ab (non-root, gate profile): 3,916 passed,
  0 failed, 2 ignored; cli 30, cli_parity 311, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.  The dump test that failed in the
  implementer's session passed in the gate's library groups.
- Audit against 4fbf3541 at a324d4a6: no hard finding, 220 changed
  lines, tests +1, assertions +1.  Clippy clean on 3e80e7ab, rustfmt
  clean on a324d4a6.
- Landed: 1baff666 (handover entry), 5393eb37 (the CI of round 467).
- CI dispatched on 5393eb37: runs 51867971076 and 51867979245.
- CI on 5393eb37 passed on the first attempt: rust 51867971076 (3,916
  library, 376 integration, 63 binaries', doc 9 and 18); frozen
  51867979245, 7,928 of 7,928 matching, one accepted pair (eglot's
  completion-exit test timed out on Emaxx's side, the race rule), bodies
  1.026, 1.002 without process-tests and eglot.  The note is scratch's
  r468-ci.md, landing with round 469.
