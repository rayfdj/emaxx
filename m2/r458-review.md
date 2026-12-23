# Round 458 review: D4 S9, `assoc' and `delq' (f14bb1e8..b848f390)

Reviewer's notes.  Worktree /home/user/emaxx-r458 at b848f390, clean
before and after (nothing edited, committed, checked out or cleaned).
Base bin/b458/emaxx, head bin/r458/emaxx, GNU /home/user/emacs/src/emacs
(636f166c).  Programs and outputs: /home/user/emaxx-work/scratch/r458rev/
(run3.sh runs a program on GNU, the base and the head with LANG=C
LC_ALL=C, each under `ulimit -v 3000000' and `timeout'; X.el gives
X.gnu.out, X.base.out, X.head.out).

## Verdict

1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS.  No finding against the round.

## 1. delq

- Code: collections.rs:207-237 against fns.c:2075-2104.  PREV a word
  (214), EQ (elt, tem) (219), `list = XCDR (tail)' at the front (221),
  Fsetcdr of PREV elsewhere (223), XCDR read in the step after the body
  (228), FOR_EACH_TAIL's step with maybe_quit (229), CHECK_LIST_END
  against LIST as it now begins (233-234).
- delq.el (45 rows x native, byte, interpreted; the result, the list
  after, and which original cells make up the result): front, middle,
  end, all, none, consecutive matches (front and middle), alternating,
  a match right after an unlinked one, one cell, nil, nil elements,
  floats, strings, bignums, one shared object, dotted (front, two at
  the front, middle, none, one cell), non-lists (5, a string, a
  vector, a symbol), circular (none, middle, first of five, all of a
  two-cycle, a one-cycle, a cycle shrunk to a self-loop by the
  unlinking, 40 cells, rho shapes), 300-cell lists, symbols with
  position with the flag set and not: GNU = base = head.  Also under
  EMAXX_GC_VERIFY=1 on the head.
- TailWalk::cycled (types.rs:1558-1579) against FOR_EACH_TAIL_INTERNAL
  (lisp.h:5905-5914): `--q != 0' then the compare; else maybe_quit,
  `0 < --n'; else `q = n = max <<= 1; n >>= 16; tortoise = tail'
  (q's u16 truncation as unsigned short's).  Step for step; the quit
  is at the second step, then the sixth, and so on.
- Quit: the unlink (one store) is complete before the step, so Lisp
  run at the quit sees the list as GNU's: delqdebug0-3.el (debugger
  through debug-on-quit and debug-on-signal, returning, so the quit
  continues) sees (1 3), (2 2 3), (1 2 4), (2 1 2 1) on GNU and the
  head; the base calls no debugger.  delqquit2.el (14 rows: one cell,
  the unlink at the quit's step, dotted, circular, non-list): GNU =
  head; base differs in 7.
- b4a1d6ba's program (quittest.el, identical to delqquit.el): GNU and
  head print (quit (quit)) x3 and (returned (1 2 3)); base prints
  nothing, "Quit", exit 255.  It fails on the base, passes on the head.
- EQ: lisp_eq (values.rs:398) is symmetric, as lisp.h:1354 EQ is; rows
  with the flag set and not agree.
- Fsetcdr: Value::set_cdr (types.rs:3062) is Ok for a cons, else
  (wrong-type-argument consp PREV): CHECK_CONS's signal, unreachable
  since PREV is only ever a cons.  CHECK_IMPURE has no counterpart and
  does not fire in the pdumped GNU either: pure2.el, delq of the second
  element of vc-directory-exclusion-list (purecopy'd in preloaded
  vc-hooks.el): (12 (ok 11 nil)) on GNU and the head.  direct_setcdr
  calls the same set_cdr; no second copy.

## 2. assoc, rassoc, assq, rassq

- eq_comparable_value (lists.rs:2129-2134) against fns.c:1894-1897 and
  lisp.h:1114 (SYMBOLP): tag 0 less the unbound word (nil 0, t 48 and
  every symbol cell are tag 0; tag 1 never decodes, types.rs:1959-1980),
  or the fixnum tags, or a symbol with position while the flag is set.
  The same set as the base's Kind match.  The new order (the key test,
  then TESTFN) only changes when a pure flag read happens.
- assoc.el (48 rows; each row assoc, assoc with nil TESTFN, rassoc,
  assq, rassq x native, byte, interpreted): nil, t, interned,
  uninterned and keyword symbols, fixnums at both ends and 0, bignums
  at both ends, floats (-0.0, NaN), strings (multibyte and unibyte),
  conses, vectors, markers, symbols with position (key and alist side,
  flag set and not), non-cons elements, dotted tails (hit and miss),
  circular alists (1, 2, 3, 37 cells, rho, non-cons), non-lists, a
  circular car under `equal', 300 elements.  GNU = base = head.
- assocfn.el (31 rows): TESTFN returning nil, logging its arguments,
  non-t values, string-equal-ignore-case, eq, equal, collecting,
  allocating, wrong arity, not a function, void function, signalling,
  throwing, mutating the alist (cut, dotted, circular) during the walk,
  dotted, circular, non-list, non-cons, symbol with position.  GNU =
  base = head.  assocquit.el (17 rows, quit at the first check, all
  four): GNU = base = head.
- Split arm: assq_family::<false> is the old walk with want_car false;
  direct_rassq checks the count as the family did.  charprop.el (the
  property lookups, put-char-code-property, a dotted and a circular
  char-code-property-alist): GNU = base = head.

## 3. Form and the native entries

- Nothing invented: no static, cache, table, entry or dispatch added
  (diff touches collections.rs, lists.rs, strings.rs, cli_parity.rs).
  `#[inline(never)]' on delq (207) and assoc_family (2142) is a codegen
  attribute only.
- Head release disassembly: native_subr_1177 calls collections::delq,
  1178 assoc_family::<false>, 1179 assq_family::<false>, 1180
  assoc_family::<true>, 1176 the collections arm (delete); assq stays
  direct_native_assq.
- abi.rs each_subr_s_constant_entry_is_the_one_its_facts_resolve: ok
  (gate lib binary, fresh for b848f390); abi:: 4 passed.
- Tables: generate_native_subrs.rs compiled to scratch, --reemit of the
  Linux and Darwin tables, rustfmt: byte-identical.  Not stale.
- §4.1: rt and the tool are untouched; no added line matches the
  `call(x, "name"' pattern; anti_cheat lib tests 28 passed.

## 4. delete

delete.el (27 rows: lists, vectors, strings, bool-vector, non-sequence,
long and deep `equal', circular element): base = head; GNU = head but
for the quit row (known, outside the round).

## 5. Tests and the rest

- assert_same compares with the live GNU binary.  1ed0237e and
  b4a1d6ba precede 17b3a904 and b848f390.  Guard (77 rows): GNU = base
  = head (guard.el).  Both tests pass on the head plain and under
  EMAXX_GC_VERIFY=1 (cli_parity gate binary, ulimit -v 3000000).
- No attribution, trailer, lint suppression, test-name keying or
  forward to GNU; message lines <= 72; cargo fmt --check clean.
- round_audit.py --base f14bb1e8: HARD 0; 308 changed lines, tests
  +2/-0, assertions +2/-0.
- Library filters assoc 9, assq 12, rassq 2, delq 3, delete 34,
  member 19, native_subr 11: all pass.

## Outside the round

- `delete' of a list takes no quit in its walk (known; delete.el q row).
- `equal' takes no quit in its list walk (fns.c internal_equal's
  FOR_EACH_TAIL): `(delete (list 1 2 3) (list (list 1 2 3) 5))' with
  quit pending quits on GNU, returns on base and head.
- gnu_c_manifest_matches_fresh_regeneration fails at anti_cheat.rs:1452
  (rustfmt) when RUSTUP_TOOLCHAIN is unset; passes with it set.

## Procedure notes

- The first anti_cheat run (and one rerun of the manifest test) ran
  GNU's binary for the manifest generator (about 1 s) without the
  ulimit; every later GNU process ran under ulimit -v 3000000.
- The cli_parity runs rebuilt the gate image (tools/build-image.sh,
  forced by the harness) in the worktree's target directory.
