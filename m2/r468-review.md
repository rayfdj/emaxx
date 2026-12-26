# Review of round 468 (D4 stage S18): `vectorp' in line, `bare-symbol''s unbound test, the positioned paths of `symbol-name', `symbol-plist' and `keywordp'

Commits 4fbf3541..3e80e7ab on wip/r468 (55e24b27, 7aaab283, 02e02028,
4a960518, 3e80e7ab).  Read: the review brief, AGENTS.md, the plan's
5.1-5.4 (S12, S18) and 5.7, briefs r468.txt and common468.txt, round
462's HANDOVER entry (R1), then the log m2/r468-log.md.  Binaries: base
bin/b468a, head bin/h468c (build.log: `3e80e7ab', 0 dirty files).  No
cargo, no worktree, nothing edited in /home/user/emaxx-r468; one
valgrind at a time; GNU under `ulimit -v 3000000' and `timeout 60',
emaxx under `timeout 120' (keep.py's valgrind runs under `timeout 60').
Scratch: /home/user/emaxx-work/scratch/r468rev/.

h468b against h468c: the two executables are byte-identical (sha256
be981261...cd9b13 both; text 13,614,689 both); their images differ in
349 bytes.  Every native and scratch probe figure I took on h468c
agrees with the log's h468b figure within 0.1 (tables below; mapcar-bc
and startup, which vary between sessions, in 6c), except `symbol-plist' of a fixnum
(s-plist-fix), 2693.8 on base and head alike here against the log's
2701.8 on both: a session difference, not a head one.

## Verdicts

| Q | Verdict |
|---|---|
| 1 Scope | PASS |
| 2 Soundness of 4a960518 | PASS |
| 3 The bodies | PASS |
| 4 Behaviour | PASS |
| 5 The guards | PASS (two notes) |
| 6 Cost | PASS (one gap in the log's account, supplied below) |
| 7 Anything else | FAIL: F1 (a comment) |

## 1. Scope: PASS

The source diff (`git diff 4fbf3541..3e80e7ab -- src/') is 3 files:
predicates.rs (the body of `vectorp' and its comment), runtime.rs (two
functions' tests removed, three comments, one test row), interactive.rs
(`symbol_with_pos_words' and its comment).  No static, OnceLock,
thread-local, cache, table, type, dispatch or attribute is added or
changed (`#[inline]' on `predicates::vectorp' and
`symbol_with_pos_words', `#[inline(always)]' / `#[inline(never)]' on the
runtime functions, all as at the base).  The type table read in the new
`vectorp' entry (h468c 0x47afa0, see 3) is `kind''s existing mapping
(`VectorTag::from_word', alloc/vectors.rs 168-205), not a new table: the
base reached the same table through `is_vector_value'.

Callers (grep, non-test):
- `predicates::vectorp': the `vectorp' arm (dispatch/predicates.rs:55)
  and `direct_native_vectorp' (runtime.rs:3549).  `is_vector_value'
  (interactive.rs:955) is `matches!(value.kind(), Kind::Vector(_))',
  exactly the new body, so neither caller can see a difference; its 61
  other call sites are untouched.
- `symbol_with_pos_words' (interactive.rs:982): `symbol_with_pos_parts'
  (967; it keeps `position.fixnum()?', so its 37 non-test callers answer
  as before), `remove_pos_from_symbol' (996: arm lists.rs:881, entry
  runtime.rs:3632), `bare_symbol_of' (1009: arm lists.rs:887, entry
  runtime.rs:3650), `symbol_with_pos_pos' (1018: arm lists.rs:873, entry
  runtime.rs:3662), `predicates::keywordp' (predicates.rs:699, the arm at
  :113).  None relied on the None for a non-fixnum position, because no
  object has one (2).  The body reaches `remove-pos-from-symbol' and
  `symbol-with-pos-pos', which are not among the five subrs; the plan's
  S18 names the body itself, and the effect there is only cost, lower:
  `remove-pos-from-symbol' of a symbol with position 72.2 to 70.1 (its
  entry 19 to 17), `symbol-with-pos-pos' 73.1 to 69.2 (entry 20 to 16).

## 2. Soundness of 4a960518: PASS

Every path that can make, copy, restore or write a PVEC_SYMBOL_WITH_POS:
- Allocation: `SymbolWithPosRef::allocate' (alloc/vectors/symbols_with_pos.rs:11)
  is the one writer of the type-6 header; its one caller is
  `Value::positioned_symbol' (types.rs:2599).  The fields are private
  (`fields()', line 39); the only setter, `initialize' (55), is
  `#[cfg(test)]'.
- `Value::positioned_symbol' outside tests: `position-symbol'
  (dispatch/lists.rs:845-870) and the reader (reader.rs:2608-2609).
  Every other call is in a test module (runtime.rs 7782, 7858, 7860,
  7913, 13300; pdumper/tests.rs:527; alloc/verifier_tests.rs:5;
  types.rs:4833) or in `ImageGraphCopier' (eval.rs:4927, the struct
  `#[cfg(test)]' at 4819, used by `deep_clone_image', `#[cfg(test)]' at
  7065), and all store a symbol (or nil) and a fixnum.
- `position-symbol': SYM is `Kind::Symbol | Kind::Nil | Kind::T', or a
  positioned symbol's sym through `symbol_with_pos_parts' (by induction
  bare); `Kind::Unbound' falls to the signal.  POS is `Kind::Integer'
  (a fixnum word; bignums are `Kind::BigInteger') or a positioned
  symbol's fixnum, stored through `Value::Integer', which stays a fixnum
  for an i64 in fixnum range (types.rs:1758).
- The reader: SYMBOL from `SymbolName::make_symbol', the function
  stream's `intern_symbol' (print.rs:1404, `intern_in_obarray') or
  `resolve_symbol' (reader.rs:1000: `intern_read_symbol' or
  `Value::symbol'); every intern path answers `Value::Symbol' of a cell
  (completion.rs 253-365), and the marker's cell is never interned
  (`define_lispsym', types/symbols.rs:1396-1411, interns nil and t
  alone).  nil is excluded (`!symbol.is_nil()', as GNU's `!NILP
  (result)').  The `#N=' substitution never writes into one
  (reader.rs:350-352 sets a `sequencep' failure instead, as GNU's
  substitute_object_recurse signals).
- The image: the dumper refuses it (pdumper/context.rs:1323, as
  pdumper.c:3121), and the loader's validation accepts no type 6
  (alloc/vectors.rs:950-963: only 1, 12, 14, 15, 18, 26, 31-35).
- Copies: `purecopy' returns it or refuses it (purecopy.rs:144, 234);
  `aset', `fillarray' and `copy-sequence' dispatch on kinds that exclude it
  (dispatch/collections.rs:988-1045 and 1055-, sequences.rs:10-25).
- The collector marks both fields (eval.rs:5855-5858) and neither moves
  nor rewrites the object (vectors.rs 1650, 1756, 1858 only count and
  free).
- Native code: the backend's sym and pos are rvalue loads only
  (backend.rs:2384; its only lvalue field accesses are a cons's car and
  cdr, 2066-2082); `symbol_with_position_pointer' (runtime.rs:6820) is
  written through only by tests (7795-7802, 7934-7938), a symbol and
  fixnums.
- No integration test or test_support.rs makes one except through
  `position-symbol' and the reader.

So in Emaxx every symbol with position holds a bare symbol other than
the marker and a fixnum, and the removed tests are cost only.  Run, to
check the reader's and `position-symbol''s objects against GNU
(scratch/r468rev/rd/rd.el: `read-positioning-symbols' of `zz-a', `:zz-k',
`#:zz-u', `t', `:', and `position-symbol' of positioned SYM and POS,
seven subrs, three callers, both flags): head and base print GNU's 126
lines except nil's plist (GNU's nil holds keyboard.c's modifier cache;
base and head alike, the reason the guard sets it).

GNU: build_symbol_with_pos (alloc.c:4004-4015) stores what it is given;
Fposition_symbol (data.c:870-887) passes Fbare_symbol (SYM), whose
BARE_SYMBOL_P takes Qunbound, so GNU can make a symbol with position of
the marker (run, unb2.el: GNU `#<symbol unbound at 3>', Emaxx signals);
lread.c:4488-4490 stores `make_fixnum (start_position)'; pdumper.c:3121
refuses it.  Emaxx's invariant (no marker) is therefore stronger than
GNU's eassume (BARE_SYMBOL_P (sym)) only because of the recorded
deviation (the marker is no symbol to Emaxx).  Were that deviation fixed
as GNU has it, the read stays sound: `SymbolName::of_word''s contract
(types.rs:214, "a symbol, nil, t or the unbound marker") admits the
marker, whose lispsym cell exists.

`SymbolName::of_word' of a word that is not a symbol's (types.rs:216-224):
it adds `lispsym_base()' to the word (wrapping) and makes the
`SymbolRef' with `NonNull::new_unchecked' (alloc/symbols.rs:1306), no
check.  The later reads (`lisp_name', `cell().plist', `interned')
dereference that address: for a heap word the sum of two addresses (a
wild pointer: a fault or arbitrary memory), for a fixnum word a
misaligned address beside lispsym (arbitrary bytes taken for a name or
plist).  Undefined behaviour, so the contract matters; it is met.

## 3. The bodies: PASS

`vectorp' (h468c `direct_native_vectorp' at b8a1c0): `mov; and $7; cmp
$5; jne -> xor; ret' (a non-vectorlike, 6), `mov -5(%rdi); mov $0x30;
bt $0x3e; jae -> ret' (a vector, 9), `shr $0x18; and $0x3f; add $-2;
cmp $0x21; ja -> t; movzbl 0x47afa0(%rcx); ret' (a pseudovector, 15).
The table's bytes are 0x30 for types 7, 19, 20 and 21 and 0 for every
type 2-35 that `VectorTag' names; types 0, 1 and 36 up answer t (the
`ja').  Fvectorp (GNU 0x1dc320): `endbr64; lea; xor; and; jne' then
`movabs; and; cmp $1; sbb; and $0x30; ret', VECTORLIKEP and the flag
alone.  Run (scratch/r468rev/vp/vp.el): `vectorp' of 36 objects (vector,
empty vector, record, bool-vector, char-table, sub-char-table read as
`#^^[3 0 ...]', symbol with position, byte-code and interpreted
closures, native and builtin subrs, native compilation unit, marker,
overlay, buffer, hash table, frame, window, terminal, window
configuration, bignum, finalizer, thread, mutex, condvar, obarray,
font-spec, process, float, string, cons, fixnum, nil, t, symbol,
keyword), both flags, from native code, byte code, the interpreter and
native `funcall' of the object and of the symbol: GNU, base and head
print the same 72 lines (t of the two vectors only).  The pseudovector
types no object of Emaxx has (0, 7, 19-21, 36+) answer t where VECTORP
answers nil: as the base, recorded outside the round.

The positioned paths (h468c native_subr_1313 at b89780, 1314 at b89800,
`keywordp_of_vectorlike' at b8d640): the symbol tag, VECTORLIKEP and
SYMBOL_WITH_POS_P's header (`movabs $0x4000000006000000; lea
0x39000000; and -5(%rdi); cmp; jne'), the flag (ACTIVE_CALL, three loads,
`cmpb $1'), then `mov 0x3(%rdi)' and the name or plist: the tests of
Fsymbol_name (GNU 0x1ded10: tag, flag, VECTORLIKEP, header, `mov
0x8(%rax)', lispsym), Fsymbol_plist and Fkeywordp (0x1dc760) in another
order, and XSYMBOL_WITH_POS_SYM's load with no test of the sym or the
position, as lisp.h:1128-1133 (`eassume (BARE_SYMBOL_P (sym))').
`bare-symbol' (1312 at b89700): `is_symbol' (tag and `cmp $0x60'), then
`symbol_with_pos_words' (tag, header) and `mov 0x3(%rax)', else
`invoke_subr': Fbare_symbol (0x1dc280) with the marker excluded.

`bare-symbol''s kept unbound test.  The path is real on both
(scratch/r468rev/unb/unb2.el: `(let ((zz-v 1)) (makunbound 'zz-v)
(backtrace--locals 1 #'zz-g))'): GNU `((zz-v . unbound))', base and head
`((zz-v . #<unbound>))'.  Handed to each subr from native code, byte
code and the interpreter, both flags: GNU's `bare-symbol' answers
`unbound', `symbol-name' "unbound", `position-symbol' a positioned
marker; Emaxx's three callers all signal `(wrong-type-argument (symbolp
symbol-with-pos-p) #<unbound>)' (base = head byte for byte).  Keeping
the test is right: dropping it would make native code's `bare-symbol'
answer the marker where Emaxx's own subr, byte code and the interpreter
signal, an answer change (the brief's stop condition); the GNU-faithful
cure is the recorded deviation's (the marker a symbol everywhere).  It
costs 3 of 5.7's allowance (3, below).

## 4. Behaviour: PASS

- 7aaab283 (`vectorp'): the same expression as `is_vector_value', in the
  arm and the entry; no signal, no frame (the entry takes no active
  call, as before), no quit point, no debugger entry, no declined call.
  Answers checked on 36 kinds (3).
- 02e02028: a comment only.
- 4a960518: removes tests of states no object has (2), so no answer,
  signal or data changes; the order (type, then flag) is the base's,
  so which words read the flag and where `with_active' could abort are
  unchanged for every object that exists; the decline paths
  (`invoke_unary_subr', `invoke_subr') and so the signals, their data,
  the frames at them and what a declined call leaves are the base's
  code.  The subr's own paths (`direct_symbol_name',
  misc_keymaps.rs:1605; `checked_symbol_identity', interactive.rs:1101)
  still test the position and the sym's kind through
  `symbol_with_pos_parts'; they differ from the entries only on objects
  no maker makes.
- Run: the round's guard (179 lines), round 462's guard (304 lines),
  rd.el, unb2.el and vp.el print the same on base and head and GNU's
  (but the marker and nil's plist, both recorded); the guard on h468c
  under EMAXX_GC_VERIFY=1 prints GNU's 179 lines.

## 5. The guards: PASS (two notes)

The cli_parity test
`native_byte_compiled_and_interpreted_vectorp_and_bare_symbol_answer_as_their_defuns'
(tests/cli_parity.rs:3600) does what its name says: `vectorp' and
`bare-symbol' of 21 objects, both flags, from nine callers (native with
and without a handler, byte code, the interpreter, native `funcall' and
`apply' by symbol and of the object, native `mapcar'); `symbol-name',
`symbol-plist' and `keywordp' of the twelve symbols bare and positioned
through the three callers stage S12's guard lacked; the two
keyword-in-the-first-slot objects from every caller; the frames at
`bare-symbol''s signal from seven callers.  Its expected output is GNU's
at run time (assert_same).  Run myself (extracted program, identical to
scratch/r468/guard.el): GNU, base and head print the same 179 lines,
exit 0; round 462's program: GNU and head the same 304 lines.

Mutation table (log 6), checked against the saved outputs
(scratch/r468/mut) diffed with my GNU runs: M1 20 lines (guard-on), M2
aborts (48 lines), M4 12 / 54 (462's), M5 4 / 4, M6 1 / 4 in the rebuilt
form (11 / 22 in the first form), M7 2 / 0, M8 aborts (50 lines); M3 is
the library row (log's message).  Each exclusion the round's paths make
has a failing row: `vectorp''s tag (M2) and flag (M1); the positioned
paths' flag (M4, M6) and header (M5, M7); the body's header (M8);
`bare-symbol''s unbound test (M3).  The tag test inside
`symbol_with_pos_ref' (unchanged) was not mutated; round 462's rows of
5, "zz" and a cons would take that path to a header read of a
non-vectorlike word.  The type-before-flag order is no exclusion: GNU's
order answers alike on every object (no row can fail), and its cost was
argued from the instructions rather than built; the argument holds (7).
The three removed tests are shown cost-only by the head itself (both
guards, the agreement tests and the library's positioned tests pass
without them, per the log; both guards re-run here).  No Emaxx code path
hands work to GNU's binary; only the test harness runs it as the oracle
(both(), without_primitive_frames).

Notes, not failures:
- scratch/r468/mutate.py still holds M6's first form (`M6 || flag &&
  keyword'); the rebuilt form is not on disk, though its outputs
  (guard-3-M6: one line, `:zz-kw' with a position, flag nil, t) are what
  the corrected mutation gives.
- The library row of 55e24b27 (runtime.rs:9908-9917) asserts
  `answer.is_err()' for `bare-symbol' of the marker: Emaxx's primitive's
  answer, not GNU's (GNU answers the marker, unb2.el).  It extends round
  462's rows for `symbol-name' and `symbol-plist' in the same loop
  (c8e77f3f, asked for by that round's review), and the guard M3 needs
  is `assert_entry_agrees'; the `is_err' pins the recorded deviation and
  has to go when it is fixed.

## 6. Cost: PASS (one gap in the log's account)

a. Native probes, 100,000 and 300,000 iterations, minimal environment,
one session (scratch/r468rev/np/main.txt, base.txt); "over" is (head -
51.1) - (GNU - 50.0), the bound 3.5 for one call into a subr:

    probe                   b468a   h468c   GNU     over   log (h468b)
    native-base              51.1    51.1   50.0     --    51.1 / 50.0
    native-vectorp           71.2    59.2   58.0    +0.1   59.2
    native-symbol-name-pos   84.1    75.1   71.0    +3.0   75.2
    native-plist-pos         84.1    75.2   71.0    +3.1   75.2
    native-bare-symbol       64.1    64.1   60.0    +3.0   64.1
    native-keywordp          67.1    67.1   64.0    +2.0   67.1
    native-symbol-name       60.1    60.1   58.0    +1.0   60.1
    native-funcall-subr     216.1   216.1  209.0    +6.0   216.1 (S11's, unchanged)

All five within 5.7's bound.  By function (cgi.py on the kept
callgrind files): the loop 26.01 on both sides and `<' 27 against Flss
26 in every probe; the entries 6/6 (`vectorp'), 22/19 (1313 and 1314),
11/8 (1312), 14/12 (`keywordp'), 7/6 (`symbol-name').

Instruction by instruction:
- `vectorp': Emaxx `mov', `cmp' against GNU's `endbr64', `lea'; net 0.
  The log names it.
- `symbol-name-pos', `plist-pos' (h468c b89780-b897e6, 22, against
  Fsymbol_name 19): the tag kept in a register (`mov; and; jne' against
  `test; je', +1); VECTORLIKEP (`cmp; jne' against `mov; sub; test; jne',
  -2); the header (5 against 6, -1); the flag (`mov %fs; nop; test; je;
  mov; mov; mov; cmpb; jne', 9, against `cmpb; je', +7: ACTIVE_CALL's
  test, branch and the interpreter pointer, 5.7's 3; the two further
  loads, the recorded three-load flag; the executed padding `nop' at
  b897bf, b8983f in 1314); the sym and the name (2 against 3, -1);
  `endbr64' (-1).  Net +3.  The log names every one.
- `bare-symbol' (11 against 8): unmatched Emaxx `mov %rdi,%rcx', `sete',
  `cmp $0x60', `setne', `test'; GNU `endbr64', `mov %rbx,%rax'.  Net +3,
  the unbound test's (strictly four instructions, `cmp', `setne', `sete',
  `test', the `sete' existing only for the combined test, against GNU's
  `endbr64'); within 5.7's 3 for a word entry (5.3 names it).  The log's
  account matches.
- `keywordp' (14 against 12): the log says only "unchanged code (round
  462's), within the bound" and names none.  They are: Emaxx's test of
  the name's tag (`mov %eax,%ecx; and $7; cmp $4; jne', 4) and the
  string's mutable-guard test (`cmpq $0,0x1c(%rax); js', 2, round 462's
  F2 fix) against GNU's `endbr64', `mov %edi,%edx', `lea lispsym', `add'
  (4); net +2, within 3.  (The gap.)

b. The slow paths, base against head, instructions an iteration
(np/slow.txt; scratch probes of round 468 and mine, r-*.el):

    vectorp:      vector 74.2->62.1, vector (flag t) 74.1->62.1, record 82.1->68.1,
                  bool-vector 82.1->68.2, byte-code 82.2->68.1, sympos nil 82.1->68.1,
                  sympos t 82.1->68.2, fixnum 68.1->59.1
    symbol-name:  fixnum nil 2593.8->2593.7, fixnum t 2605.8->2605.8,
                  vector nil 2598.8->2598.9, vector t 2618.9->2618.8,
                  sympos nil 2611.9->2607.9; nil with position, t, 84.2->75.2
    symbol-plist: fixnum nil 2693.8->2693.8, fixnum t 2714.8->2714.8,
                  vector nil 2706.8->2706.8, vector t 2719.8->2719.8,
                  sympos nil 2711.8->2707.8
    keywordp:     :foo with position t 102.1->94.1, nil 89.2->80.2, foo with
                  position t 99.2->91.1, uninterned :k with position t 102.1->94.2,
                  vector nil 72.2->72.2, t 72.1->72.2, fixnum nil 61.1->61.1,
                  t 61.2->61.1, string 61.1->61.2, :foo 70.2->70.1
    bare-symbol:  sympos nil 80.1->76.1, t 80.1->76.1, fixnum nil 2993.9->2993.8,
                  t 2993.9->2993.9, vector nil 3010.0->3010.0, t 3010.0->3010.0

None dearer.  In real instructions by function the declined paths are
identical (s-name-vec-t: entry 12 and `invoke_unary_subr' 7 on both;
s-name-fix-t: 7 and 7; r-name-vec, s-kw-vec-t, r-kw-str: no function
differs by 0.05).  Executed padding nops: on a symbol with position
1313/1314 execute one `nop' at the base (b8a1dc, in the removed position
test) and one at the head (b897bf, before the flag's `test'); 1312
executes its `nopl' (b8971b) on every word that is not a bare symbol, at
base and head alike; `keywordp_of_vectorlike' lost its (b8e0bb);
`direct_native_vectorp' has none.

c. probes.sh's mapcar-bc.  fn.py (b468a, h468c, scratch/r468rev/fn):
PAD min 33590.7 -> 33591.7 (+1.0), PAD 1000 33594.0 -> 33595.3 (+1.3).
Above 0.5 in either: `pdumper_load' +2.6 / +2.7 (it runs once a
process, so its share a unit is run-to-run variance), the obarray walk
(`StandardBuckets::lookup' +0.8, `find_interned_in_buckets' +0.6, both
environments: the AddressNames placement the log traced to
`collect_active' and `read_eval_buffer_loop', recorded at round 465);
no function of mapcar-bc's iteration rises.  unit.py, 200 and 600:
base 33588.0, 33586.1, 33587.7; head 33601.5, 33592.7, 33596.4 (larger
than the log's +4.7, so the 400-iteration span is dominated by
per-process variance: the head's total at 200 iterations is about 17k
above the base's); over 200 and 2000 iterations the head is below the
base: 66843.8 -> 66840.3 and 66843.4 -> 66840.8.  Confirmed: not a rise
of the binary's code.  Startup (env -i, two runs each): base
111,638,841 and 111,639,221, head 111,639,211 and 111,637,693; means
111,639,031 and 111,638,452, head 579 lower (the log: 983 lower, at a
level 40k below this session's): confirmed.  Text 13,614,665 ->
13,614,689, as the log says.

## 7. Anything else: FAIL (F1)

**F1. `predicates::vectorp''s comment states lisp.h's form, which the
body is not.**  dispatch/predicates.rs:719-721: "data.c:Fvectorp: VECTORP,
VECTORLIKEP and no PSEUDOVECTOR_FLAG in the header, `is_vector_value''s
test written here as lisp.h's predicate is".  The body (723-725) is
`kind''s `Kind::Vector', which for a flagged header reads the type bits
through `VectorTag''s mapping (h468c b8a1da-b8a1f1: `shr $0x18; and
$0x3f; add $-2; cmp $0x21; ja; movzbl 0x47afa0'), answering t of a
pseudovector of type 0, 1, 7, 19-21 or 36 and up, where VECTORP tests the
flag alone (Fvectorp's `movabs $0x4000000000000000; and; cmp; sbb').  The
log (3) says the same ("the arm's present expression, not a new reading
of VECTORP"; "writing GNU's VECTORP instead would be a new reading of the
macro") and the commit message says "written as the type predicates
beside it are"; the comment contradicts both and hides the recorded
deviation.  No behaviour changes.  Smallest correction, comment only:
"data.c:Fvectorp: VECTORP as `kind' reads the header (`is_vector_value''s
expression, written here as the predicates beside it are, so that the
entry native code calls takes it in line); a pseudovector of a type
`VectorTag' does not name answers t, where VECTORP answers nil."

Checked and right: `direct_native_bare_symbol''s comment
(runtime.rs:3640-3646; GNU's backtrace--locals at eval.c:4140 answers
the marker, run); `native_positioned_symbol''s comment and SAFETY
(3828-3849: GNU's SYMBOLP tests the flag first, lisp.h:1113-1117 and
the compiled Fsymbol_name; the makers as in 2); `keywordp_of_vectorlike'
(3933-3954); `symbol_with_pos_words' (interactive.rs:971-981: makers,
dumper, test stores); the test comments (runtime.rs:9900-9905,
cli_parity.rs:3601-3624); the commit messages.  No stale comment found
(grep of "position is a fixnum" and the removed tests' wording).

Log claims the evidence does not quite support (no code change needed):
- 4, the order: "8 more for a non-vectorlike word" is 8 with the flag
  set and 6 with it clear; "1 more for a vectorlike one" holds only with
  the flag clear (with it set, 8 more: the flag read before the tag and
  header the base already makes).  The conclusion (GNU's order dearer
  than the base on those paths) is stronger, not weaker.
- 6, M5: "a debug assertion of `SymbolName::of_word', types.rs 1657":
  types.rs:1657 is `impossible_tag''s `unreachable!' in `kind';
  `of_word' (216-224) asserts nothing.
- 2, the unbound test as "3 instructions": four with `sete' (6a above);
  the net +3 is right.

## Outside the round (one line each)

- Native `symbolp' of the unbound marker answers t (runtime.rs:3415-3417, the tag alone) where byte code and the interpreter answer nil, base and head alike (unb2.el); GNU t: a variant of the recorded marker item.
- `keywordp' of a symbol with position under the flag is 12 over GNU's after the loop (94.1 against 81.0: two out-of-line calls, a frame, the second tag test, the flag's loads) and `bare-symbol' of one 6 over (76.1 against 69.0); no probe of 5.1 takes either path.
- GNU's nil carries keyboard.c's modifier cache in its plist and Emaxx's does not (rd.el), as the guards already allow for.

## Re-check at a324d4a6: F1 fixed, PASS

a324d4a6 ("data.c: vectorp's comment says what `kind' answers", the
only commit after 3e80e7ab; origin/wip/r468 and HEAD both a324d4a6)
changes one file, dispatch/predicates.rs, 5 lines in and 3 out, every
changed line a `///' comment (`git diff -U0 3e80e7ab a324d4a6', the
changed lines less those starting with `///': none).  The body
(predicates.rs:725, `matches!(value.kind(), Kind::Vector(_))') and
`is_vector_value' (interactive.rs:955-957, the same expression) are
unchanged.  The new comment (719-723) says the body is VECTORP as
`kind' reads the header, `is_vector_value''s expression, and that a
pseudovector of a type `VectorTag' does not name answers t where
VECTORP answers nil.  That is true of both functions: `kind' answers
`Kind::Vector' for VectorTag::Normal, which `from_word' gives for every
type number it does not name (0, 7, 19-21, 36 and up; h468c's table in
3 shows the same), and VECTORP tests the flag alone.  The message's
lines are 72 columns or fewer and carry no attribution.  F1 is closed.
The verdict on Q7 is now PASS.
