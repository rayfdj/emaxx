# Review of round 477: D4 stage S25 (wip/r477, 76a6bf5e..f5aff17b)

Reviewed: the nine commits 76a6bf5e..f5aff17b (HEAD f5aff17b at the
start), the plan's 5.7, 5.8, 5.9 and S25 with its result, the briefs
r477, r477b, r477c and common477, the log m2/r477-log.md and
m2/r473-ci-census.md.  GNU: /home/user/emacs (636f166c) and its binary.
Binaries: base bin/b477a, head bin/h477d (build.log: f5aff17b, 0 dirty;
its emaxx is byte-identical to bin/h477c's, `cmp', its image differs).
Nothing in /home/user/emaxx-r477 was edited, built or tested.

Measuring: scratch/r477rev/unit-t.py and fn-t.py are env/unit.py and
env/fn.py with one change, `/usr/bin/timeout' before each valgrind (120
for emaxx, 60 for GNU, which also ran under `ulimit -v 3000000'), so
that every process carries its own limit; one valgrind at a time
(scratch/r477rev/m.sh, results m.txt and fn-*.txt).  Work directories
w-bas, w-hed, w-gnu (one length); fn.py runs in fw-PROBE, both
binaries in the same directory.

| Question | Verdict |
|---|---|
| 1. Scope | PASS |
| 2. The bound against GNU | FAIL (F1) |
| 3. The readers | PASS |
| 4. The census test | PASS |
| 5. The tests | PASS |
| 6. Cost | PASS (callint and callint-p named, as the log names them) |
| 7. S25's result | PASS |
| 8. Anything else | FAIL (F2, F3) |

## 1. Scope: PASS

- No static, cache, table, thread-local, tag, fast path or dispatch is
  added: the added lines of `git diff 76a6bf5e..HEAD -- src` hold no
  `static', `thread_local', `OnceLock', map, `Cell', `#[allow', `unsafe'
  or `#[cold]'.  New items: `BUF_BYTES_MAX' (gap.rs:27, buffer.h 199-200;
  file_io.rs:667 now derives its i64 view from it, one constant),
  `make_gap_larger' (gap.rs:45-59, insdel.c 468-474), `BufferOverflow'
  (gap.rs:30-37), `BufferError::Overflow' and `MemoryFull'
  (buffer.rs:1335-1340), `Value::make_fixed_natnum' (types.rs:1774-1778).
  The test before make_gap (gap.rs:755) is insert_1_both's own
  `if (GAP_SIZE < nbytes)' (insdel.c 902-903), not a path GNU lacks.
- `BufferOverflow' is a unit struct (`Result<(), BufferOverflow>' one
  byte) standing for buffer_overflow alone, the one signal a growth can
  answer here: make_gap_in's allocation aborts, as at the base, and the
  reservation keeps `BufferError::MemoryFull' for memory_full.  Its only
  conversions are `From' into `BufferError::Overflow' and `LispError'
  (gap.rs:39-43, types.rs:3930-3936), both making `(error "Maximum
  buffer size exceeded")'.  Nothing more.
- The two `#[inline(always)]' (gap.rs:712-713, 728-729) are hints only;
  each has its one-line reason.  59213dd7's non-comment lines are
  form2b-G-always.diff's line for line (106 lines each, sorted, no
  difference), i.e. bin/f477i's code.  `BufferText::insert' is 0x74c
  bytes in the base and the head (nm), no out-of-line
  `GapText::insert' in either.  Note: the measured reason (a second
  caller, `GapText::from_str') was removed by dbb15ad2, so at the head
  `GapText::insert' has one caller again; whether the hints are still
  needed is unmeasured.  `make_fixed_natnum''s `#[inline(always)]' is
  the convention of `Value::Integer' beside it (types.rs:1757).

## 2. The bound against GNU: FAIL (F1)

Census.  The text's bytes are `GapText::beg', private to gap.rs; the
only places that enlarge it (gap.rs grep of resize, extend, reserve,
vec!, with_capacity, push, make_mut) are `from_str' (189-191),
`try_make_gap''s `try_reserve' (665-667) and `make_gap_in' (690, 695);
`Rc::make_mut' copies (627, 751, 784) keep the size.  Constructors of
`BufferText' are `from_str' (buffer.rs:637), `Default' (4741, a killed
buffer) and `Clone' (263).  So the log's G1, G2, G3 are every growth;
none is missed.  Their callers reach Lisp through hash_insert.rs (1174,
1230: the reservation), `insert_inserted', `replace_range',
`replace_char_unrecorded', `replace_text_in_place', `transpose_regions'
(whose total length cannot grow, as GNU's Ftranspose_regions never calls
make_gap) and `set_multibyte_representation'/`from_image_parts' (G3).

The cap holds: `make_gap_larger' grows by min (nbytes_added +
GAP_BYTES_DFL, BUF_BYTES_MAX - current_size) with current_size =
`beg.len()' = Z_BYTE - BEG_BYTE + GAP_SIZE, so no text, gap included,
passes BUF_BYTES_MAX; `from_str' sizes by make_gap_larger (20, len - 20),
GNU's make_gap into Fget_buffer_create's 20-byte text exactly (Z = BEG
there).  The error is GNU's: BufferError::Overflow's text through
`From<BufferError>' (types.rs:3912-3928) is file_io.rs's existing
buffer_overflow; live, GNU, base and head all answer `(error "Maximum
buffer size exceeded")' to (insert-char ?a most-positive-fixnum)
(editfns.c 1493's test, hash_insert.rs:664, unchanged), and the same
under `ulimit -v' for an insertion that exhausts memory (memory_full's
answer, alike on all three: scratch/r477rev/extra-runs.txt).
fileio.c 4262-4265 and make_gap's read-loop test are file_io.rs:877-895
(unchanged).

The size tested is not GNU's (F1): GNU's make_gap hands make_gap_larger
`max (nbytes_added, (Z - BEG) / 64)' (insdel.c 589); Emaxx's make_gap_in
and try_make_gap hand it `needed - gap_size' alone (gap.rs:658, 685).

The error's state (all unreachable: a growth needs Z_BYTE + nbytes >
2^61 - 2 bytes with both the text and the inserted string in memory):
- insertions (insert_1_both, insdel.c 898-915): GNU has run the
  before-change hooks and moved the gap, and records nothing; Emaxx the
  same (hash_insert.rs:1174 after the hooks; `insert_inserted' fails at
  buffer.rs:3573-3579, before record_insert at 3585, point, markers
  and modiff).  Same.
- replace_range: GNU has deleted and adjusted Z/ZV (insdel.c
  1486-1491) and records nothing (record_insert/record_delete at 1528-1529,
  markers 1545, modiff 1581); Emaxx has written both undo records
  (buffer.rs:3999-4000) and removed the text, ZV unadjusted (4067).
  Different (Emaxx's order of the undo records is the base's).
- set-buffer-multibyte: GNU leaves a partly converted text, PT moved by
  TEMP_SET_PT_BOTH (buffer.c 2854), MODIFF advanced by each
  insert_1_both (insdel.c 915), the flag unset (2876), undo list t
  (2721); Emaxx leaves the buffer as it was but its undo list t
  (buffer_edit.rs:940).  Different.
The new order in `set_multibyte_representation' (replace_chars first,
buffer.rs:1685) changes no answer on success: the remap reads
POSITION_MAP and the new string, `Marker::set_positions' and
`Intervals::remap' read no text (marker.rs:93-96, intervals.rs:1047-1055),
and replace_chars touches neither extended_chars nor positions.

## 3. The readers: PASS

`point', `point-min', `point-max' (buffer_edit.rs:3839-3851) are
`Value::make_fixed_natnum' (types.rs:1774-1778): `(n << 2) | TAG_INT0',
make_fixnum's word (lisp.h 1223-1226, Lisp_Int0 2, INTTYPEBITS 2), with
make_fixed_natnum's eassert (lisp.h 1339) as `debug_assert!' (live on
the gate profile, Cargo.toml:104-107).  The native entries
(runtime.rs:4001-4013 through `native_context_entry') and the subrs'
(buffer_edit.rs:3890-3915) call them.  Head listing of
`direct_native_point': `mov 0x250(%rax),%rax; lea 0x2(,%rax,4),%rax',
the base's movabs/add/shr/jne and bignum call gone.

Soundness: positions are characters, at most Z_BYTE + 1, and every
growth keeps the text within BUF_BYTES_MAX (2^61 - 2), so a position is
at most 2^61 - 1 = most-positive-fixnum.  `Vec<u8>' alone (isize::MAX)
would not bound it below the fixnum range; the bound does, as in GNU
(the address space does too, in practice).  No other path exceeds it: a
narrowed buffer's BEGV/ZV and an indirect buffer's positions lie in the
(base) text; the image's buffers are made by `from_str' (bounded) and
their positions are the image's, trusted as pdumper trusts them;
insert-file-contents grows through G1/G2.

## 4. The census test (aea54080): PASS

Programs extracted from tests.rs at aea54080^ and aea54080 (the head's
is the new one), run as `--batch -Q --eval "(prin1 PROGRAM)"', three
runs each (scratch/r477rev/census-runs.txt):

| | GNU | base | head |
|---|---|---|---|
| old | (49 100 200 5100) x3 | (49 100 200 5100) x3 | (49 100 200 5100) x3 |
| new | (49 100 200 5100) x3 | (49 100 200 5100) x3 | (49 100 200 5100) x3 |

cconv-fv walks counted by advice (walks-runs.txt): old 3 on GNU, base
and head; new 0 on all three, as the commit says.  The new program still
measures make-pipe-process's vector cells (49) and the census of a
hundred processes (200 vectors, 5,100 slots), the expected value
unchanged.  The old one's failure is r473-ci-census.md's: a stale word
of the conservatively scanned stack keeping cconv's `(lambda (fv) ...)'
closure (or its one-element constants vector) made by Ffunction's
cconv-make-interpreted-closure in a non-empty lexical environment (eval.c
611-618; cconv.el 916, 926 skip the walk when no variable is bound).

## 5. The tests: PASS

- gap.rs:963-1002 ask `try_reserve_gap' and `insert_with' for room + 1,
  room + 2, BUF_BYTES_MAX + 1 and SIZE_MAX (room = BUF_BYTES_MAX -
  Z_BYTE) of a new buffer's text, "abc" at 1, "λ€x" at byte 5 and a
  50-byte text whose gap a deletion widened to 2,050: only the size is
  tested (the reservation would answer MemoryFull, the insertion abort,
  if the test were missing: the log's base results), and `insert_with''s
  write is `unreachable!'.  The text and counts are checked unchanged.
  G3 has no test at the bound (its size is a string's length, which no
  memory holds near it); it shares `make_gap_larger'.
- Expected: `(error "Maximum buffer size exceeded")', buffer_overflow's
  (insdel.c 454), which GNU answers live through the same function
  (insert-char above); BUF_BYTES_MAX is the test's own constant (gap.rs
  926), not the code's.  For these texts (Z - BEG)/64 is 0, so GNU's
  answer is the same despite F1.
- No existing test is weakened or removed: the only removed assertion
  lines are `the_gap_starts_and_grows_as_gnu_s''s three, re-added with
  `.expect' and the same values; other changes are `.expect'/`.unwrap'
  at call sites; round 466's guard (tests/cli_parity.rs) is untouched.
  aea54080 changes one program, same expected value, GNU-checked.
- No product path hands work to GNU's binary; the census test's oracle
  call (assert_upstream_primitive_contract) is the existing pattern.

## 6. Cost: PASS (callint and callint-p named, as the log names them)

a. Instructions a unit (m.txt; fn.py lines from fn-*.txt):

| Probe | base | head | GNU | log (base / head / GNU) |
|---|---|---|---|---|
| native-point | 70.1 | 67.2 | 57.0 | 70.2 / 67.1 / 57.0 |
| native-point-min (scratch probe, point's file with point-min) | 70.1 | 67.2 | 57.0 | "the same path" |
| native-base (the loop) | 51.2 | 51.2 | 50.0 | 51.1 / 51.1 / 50.0 |
| native-current-buffer | 60.1 | 60.1 | | 60.1 / 60.2 |
| native-cons | 88.0 | 88.0 | | 88.0 / 88.0 |
| replace-match | 30,127.5 | 30,110.2 (-17.3) | | 30,110.0 / 30,095.0 (-15.0) |
| replace-match, fn.py PAD min | 30,109.5 | 30,093.5 (-16.0) | | f477i -16.5 |
| killall | 33,729.0 | 33,730.3 (+1.3; fn.py -0.4) | | 33,729.7 / 33,729.6 |
| upcase-unibyte | 6,813.8 | 6,813.9 | | 6,813.9 / 6,813.9 |

`point''s excess 67.2 - 57.0 - 1.2 = +9.0 (base +11.9), the log's +9.0.
Native probes and upcase-unibyte agree with the log within 0.5;
replace-match's absolute count moves 17 with the work directory (fn.py
in one directory: base 30,109.5, within 0.5 of the log's 30,110.0) and
its head-base difference is -16.0 to -17.3 against the log's -15.0 to
-16.5; killall's +1.3 is the directory (fn.py -0.4).

b. Startup, four runs each: base 111,495,930, 111,496,114, 111,496,343,
111,495,330; head 111,484,251, 111,481,124, 111,483,309, 111,485,259;
-12,443 on average, every head run 10,071 or more below every base run
(log: -4,673).  Not above the base.

c. Confirmed, by function, as the log places them:
- callint: unit.py -245.0 in this session (log +559.0); fn.py PAD min
  +409.2, PAD 1000 +991.1.  The rise is the obarray walk:
  `StandardBuckets::lookup' +219.0 / +483.2, `find_interned_in_buckets'
  +169.8 / +396.5, `text_key' +68.6 / +177.9, glibc memcmp +63.7 / +75.7,
  `find_interned' -36.0 / -84.0; the walk's three functions are the same
  code in both binaries (objdump, addresses masked, sizes 0x2b6, 0x3d2,
  0x483 alike), and bin/f477i against the head differs by -4.9 with no
  walk row.  The round's own rows are the log's to the decimal at both
  PADs: make_gap_in -80.0, insert_inserted +31.3,
  insert_current_buffer_with +16.0, insert_text_and_signal -8.0,
  try_reserve_insertion +4.0; point's readers -27.0, -9.0, -6.0.  As the
  log says, not layout by the strict test (insert_inserted and
  insert_current_buffer_with rise, form 2's tests after the call).
- callint-p: unit.py +5.5 (log +9.6); fn.py +5.2 at PAD min and 1000:
  glibc memcmp +4.1, `live_small_vector_holding' +1.6.  The log's "no
  function of the binary's code rising" holds for code only:
  `live_small_vector_holding' is the binary's and its count rises at
  both PADs (the conservative scan's candidate words), so by common477's
  strict test callint-p is not shown as layout either.  Both remain the
  landing side's, as named.

## 7. S25's result in the plan: PASS

- The head's listing (objdump of bin/h477d, b9ff20-b9ff60) is the
  plan's 15 instructions: push; ACTIVE_CALL's load, test, je; two record
  loads and the state's (0xf60); movabs, cmp, jae; PT's load (0x250);
  lea; pop; nop (b9ff5f); ret (b9ff60, a 32-byte boundary, where a
  one-byte ret would otherwise end).  Fpoint: endbr64, three loads, lea,
  ret (GNU's binary at 1e5e60).  P1: test, je and two record loads less
  endbr64, 3; P2 movabs/cmp/jae 3; P4 push/pop 2 (the panic call at
  b9ff6b keeps the frame; the bignum call is gone); the padding 1.
  Sum 9, the measured +9.0.
- Classes as 5.8 and 5.9: P1 the bound; P2 (c) A3.6 under 5.7's
  exception; P4 counted with A3.6's exception (5.9, `point' +8); the pad
  5.9's "the jump-erratum padding".  9.0 against 6.5 + 2 + 1 = 9.5:
  meets 5.7 as the plan says.  Stage list marked; editfns.c 902 noted
  (lines 194, 883, 902 checked).
- replace-match's forms (fn.py PAD min against bin/b477a):

| Build | plan | measured | rows |
|---|---|---|---|
| f477a, form 1 | +97.0 | +97.9 | +124.0, -60.0, +16.0, +10.0, +6.0, +3.0, -2.0, -2.0, +1.0, +1.0 |
| f477c, form 2 carried through | +85.2 | +86.1 | +124.0, -60.0, +11.0, +6.0, +4.0, +3.0, ... |
| f477e, `#[inline]' on both | +95.0 | +93.8 | `insert_with' out of line +130.0, -58.0, +11.0, ... |
| f477i, the gap test and `#[inline(always)]' | -16.5 | -16.2 | make_gap_in -40.0, +11.0, +5.0, +4.0, +3.0, ... |
| h477d, the head | | -16.0 | f477i's rows |

  Every function row is the log's; the totals differ by up to 1.2 in
  rows that vary run to run (hashbrown's seeded maps, bigint, the scan).
  .text: 10,090,280 and 10,090,440 bytes, as the plan says.

## 8. Anything else: FAIL (F2, F3)

Every new or changed comment was checked against the code and GNU.  Two
misstate (F2, F3).  One is loose: buffer.rs:3970-3972, "Like GNU's
replace_range it answers nothing but buffer_overflow's error" — GNU's
replace_range is void and can also reach memory_full through make_gap's
enlarge_buffer_text, and prepare_to_modify_buffer's errors with
PREPARE; read as "returns nothing" it is right.  The rest (gap.rs
BUF_BYTES_MAX, `BufferOverflow', `make_gap_larger', `from_str',
`try_make_gap', `make_gap_in', `try_reserve_gap', the hints, the gap
test's at 753-754; buffer.rs `MemoryFull', `named', `from_text' (every
caller is a test's), `delete_chars_each'; hash_insert.rs 1170-1173;
buffer_edit.rs 3826-3836; types.rs 1768-1773; the census test's) are
right.  caae41e5's 901 is acknowledged in the log and the plan.

## Findings

F1. The bound is not tested at the size GNU tests.  GNU's make_gap
calls `make_gap_larger (max (nbytes_added, (Z - BEG) / 64))' (insdel.c
589), so any growth of a text whose room left (BUF_BYTES_MAX less its
bytes and gap) is under a 64th of its characters overflows;
`make_gap_in' (gap.rs:685) and `try_make_gap' (658) test `needed -
gap_size' only, so Emaxx grows where GNU signals.  Unreachable in
practice (2^61 - 2 bytes) and the cap that makes make_fixed_natnum sound
holds either way, but the round states the test as GNU's: gap.rs 45-51
and the plan's S25 result ("Every growth ... tests BUF_BYTES_MAX as
make_gap_larger does"), the log's "iff Z_BYTE + nbytes > BUF_BYTES_MAX".
The floor's absence in the growth itself predates the round (gap-size,
below).  Smallest correction: say in make_gap_larger's comment and S25's
result that the size tested is the insertion's, without make_gap's
(Z - BEG)/64 floor, which the growth here has never taken; GNU's form
(make_gap_in and try_make_gap passing max (needed - gap_size, Z/64))
also changes every large buffer's gap and
`the_gap_starts_and_grows_as_gnu_s''s last assertion, so it is a change
of its own for the landing side to decide.

F2. gap.rs:982-988 (the insertion test) says "the text, its counts and
its gap stay as they were".  `insert_with' moves the gap to AT
(gap.rs:752) before the size test, as insert_1_both moves it (insdel.c
901) before make_gap: for "abc" at 1, "λ€x" at byte 5 and the widened
text at 30 the gap's position changes, and the test asserts only the
text and counts.  Correction: "the text, its counts and the gap's size
stay as they were (the gap has moved to AT, as move_gap_both moves it
before make_gap)".

F3. buffer.rs:1351-1354: `BufferError::MemoryFull''s message is
"Memory exhausted--use M-x save-some-buffers then exit Emacs"; GNU's
memory-signal-data is "Memory exhausted--use M-x save-some-buffers then
exit and restart Emacs" (alloc.c 8239-8241; Emaxx's own eval.rs:8827
has it).  Latent: both callers of the reservation hand MemoryFull to
memory_full, whose answer is GNU's (checked live); a later `?' on it
would show the wrong text.  Correction: alloc.c's string.

## Outside the round

- make_gap's (Z - BEG)/64 floor is absent from Emaxx's growth: gap-size after 400 insertions of 1,000 characters, GNU (2000 995 4439 4838 2598), base and head (2000 1000 0 2000 2000); gap.rs:910 asserts the non-GNU growth.
- Byte code's Bpoint, Bpoint_max, Bpoint_min (vm.rs:2702-2712, 3976-3987) push `Value::Integer' (make_int's range test); bytecode.c 1394-1418 pushes make_fixed_natnum.
- file_io.rs:2975 passes `size_total()' (characters) as `check_gap''s buffer_bytes; GNU's make_gap tests bytes.
- G1's failed allocation aborts (make_gap_in's vector) where GNU's enlarge_buffer_text signals memory_full; only hash_insert.rs's two reservations catch it first.
- The census test still leaves two deleted processes garbage before its first census, open to the same stale-word retention; the mutex test's `held' list beside it is the closed form.
- The plan's S25 "Files" (round 470) names src/lisp/buffer/gap.rs and buffer.rs; they are src/buffer/gap.rs and src/buffer.rs.

## Re-check (dfc7c09e, 033a0fb8 on f5aff17b; HEAD 033a0fb8)

Read only (`git show'); nothing built or run.

- F1: corrected, yes.  gap.rs:653-655 (try_make_gap) and 677-679
  (make_gap_in) say make_gap's floor of (Z - BEG) / 64 (insdel.c 589) is
  not taken and the test is on the need alone; plan 1894-1898 the same.
  The 1/64 claim is true as an "only": the answers differ only when
  need <= room < (Z - BEG)/64 (room = BUF_BYTES_MAX less bytes and gap),
  and (Z - BEG)/64 <= BUF_BYTES_MAX/64.  Loose, not false: "the gap
  grows by what is needed" leaves out GAP_BYTES_DFL, which make_gap_in's
  doc names two lines above.
- F2: corrected, yes.  gap.rs:990-994; insdel.c 900-903 is move_gap_both
  then the GAP_SIZE test and make_gap, as cited.
- F3: corrected, yes.  buffer.rs:1353 is alloc.c 8239-8241's string
  exactly.
- S25's Files: corrected, yes (plan 1859-1860, 1866: src/buffer/gap.rs,
  src/buffer.rs).

No new claim is false.  F1, F2 and F3 are closed.
