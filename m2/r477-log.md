# Round 477: D4 stage S25, a buffer bounded as GNU bounds it, and the positions made by make_fixnum

Worktree /home/user/emaxx-r477, branch wip/r477, from aea54080 (round 476's
code, 63ef49c3's release, plus one library test's Lisp program).  Base
release bin/b477a.

## 1. The census of a buffer text's growths

GNU: Fpoint is `XSETFASTINT (temp, PT)' (editfns.c 194; XSETFASTINT is
make_fixed_natnum, lisp.h 1379 and 1341, whose make_fixnum, 1226, makes
the word with no range test: an eassert each).  A buffer holds at most
BUF_BYTES_MAX bytes (buffer.h 199, min (MOST_POSITIVE_FIXNUM - 1,
SIZE_MAX, PTRDIFF_MAX), 2^61 - 2 here), tested by make_gap_larger
(insdel.c 458-469: `BUF_BYTES_MAX - current_size < nbytes_added', then
buffer_overflow, 452-455, `error ("Maximum buffer size exceeded")'; the
gap added is capped at BUF_BYTES_MAX - current_size, 473-474), which
make_gap (571-595) calls for every growth: insert_1_both 903,
insert_from_string_1 1028, insert_from_buffer_1 1259, replace_range
1503, replace_range_2 1649, set-buffer-multibyte's insert_1_both (buffer.c
2856), the coding paths' make_gap and make_gap_1 (coding.c 1014, 1019,
9693), insert-file-contents' make_gap (fileio.c 4785, 4809).  fileio.c
4239, 4265, 4839 and editfns.c 1493 test before a growth whose size is
known first.

Round 466's search repeated (every write to a text's byte vector, every
constructor of `GapText' and `BufferText', every caller of each): the
bytes (`GapText::beg') are enlarged in three places only, the rest
moving the gap (`move_gap_in'), widening it (`delete'), copying a
shared vector (`Rc::make_mut', the same size) or swapping texts
(`buffer-swap-text', `TextSlot').  Lines at 037f27c6:

| Growth | Where | Reached from | GNU's |
|---|---|---|---|
| G1 `make_gap_in' (insert_with's make_gap) | src/buffer/gap.rs:629, 679 | `GapText::insert' (665) <- `BufferText::insert' (src/buffer.rs:961) <- `insert_inserted' (3552: `insert', `insert_with', `insert_before_markers', `insert_raw_bytes' through `BufferText::insert_raw_bytes', 975), `replace_char_unrecorded' (3887), `replace_text_in_place' (3929, so `replace_region_in_place' and `transpose_regions', 3725), `replace_range' (3970), `delete_chars_each' (4119) | make_gap_larger (insdel.c 458-469) by make_gap from insert_1_both 903, insert_from_string_1 1028, insert_from_buffer_1 1259, replace_range 1503, replace_range_2 1649; casefiddle.c and transpose-regions through replace_range_2 and replace_range |
| G2 `try_make_gap' (the reservation) | src/buffer/gap.rs:608 | `try_reserve_gap' (659) <- `Buffer::try_reserve_insertion' (src/buffer.rs:3439) <- hash_insert.rs's insertion of a string or buffer text and print_finish's (the two `try_reserve_insertion' sites) | the same make_gap_larger, its enlarge_buffer_text half reaching memory_full |
| G3 `GapText::from_str' | src/buffer/gap.rs:137 | `BufferText::from_str' (src/buffer.rs:636) <- `replace_chars' (663) <- `set_multibyte_representation' (1675, set-buffer-multibyte); `from_image_parts' (4796, an image's buffers); `named' (1416, a new buffer's empty text); `from_text' (1506, tests only) | set-buffer-multibyte's insert_1_both (buffer.c 2856) and so make_gap; Fget_buffer_create's alloc_buffer_text of BUF_GAP_SIZE (no growth); pdumper's buffers (no test) |

`delete_chars_each' (decode_eol's deletion of CRs) reinserts the kept
text into the gap its removal left, which holds it: never a growth.  No
other path enlarges a text: insert-file-contents, process output,
`insert-char', the *Messages* log, casing, translation and coding all
reach G1 or G2 through the functions above.

## 2. Design

GNU signals from inside make_gap_larger (a longjmp out of every
insertion).  Here a growth answers a `Result': the plumbing commit
(037f27c6) gives G1, G2 and G3 and every function between them and
Lisp a `Result<_, BufferError>' (no new type: `BufferError::Overflow'
for buffer_overflow, its existing conversion making `(error "Maximum
buffer size exceeded")', and `BufferError::MemoryFull' for the
reservation's failure, which its callers give memory_full as before).
Behaviour-neutral, no error answered yet; it comes first so that the
tests, which must state GNU's error, build before the change.
set-buffer-multibyte makes its new text before it moves any position,
so that an error leaves the buffer as it was.  The test commit then
asks each growth for sizes at and past the bound; the change puts
make_gap_larger's test and cap in one function used by G1 and G2, and
makes G3 the insertion into Fget_buffer_create's 20-byte text, so that
G3's growth is G1's (the gap left after it is the base's: 20 - len up
to 20 bytes, else GAP_BYTES_DFL).

## 3. Commits

- 037f27c6 insdel.c: a buffer text's growths answer a Result, as
  make_gap may signal (the plumbing, behaviour-neutral; 24 files, the
  test call sites given `expect' or, in buffer.rs's tests, `unwrap').
- a8061e6a Test: a buffer text's growths past BUF_BYTES_MAX, as
  make_gap_larger (two library tests in gap.rs).
- edac80dd insdel.c: a buffer text grows within BUF_BYTES_MAX, as
  make_gap_larger.
- caae41e5 editfns.c: point, point-min and point-max make their fixnum
  by XSETFASTINT.  (Its message cites Fpoint_max's XSETFASTINT as
  editfns.c 901; it is 902.  Commits are not amended: said so here and
  in the plan's S25 result.)
- d8861fdf insdel.c: a text's growth answers buffer_overflow, its
  insertions void (brief r477c: form 2, form2b.diff, the growth's own
  one-byte error `BufferOverflow', converted where the caller speaks
  `BufferError'; the insertions `Result<(), BufferOverflow>', callers
  reading point after).
- 59213dd7 insdel.c: an insertion tests the gap's size before make_gap,
  as insert_1_both (insdel.c 902-903; `#[inline(always)]' on
  `GapText::insert' and `insert_with', each with a one-line comment:
  the base placement, measured).  With d8861fdf, form2b-G-always.diff
  (bin/f477i), code identical, comments added.
- dbb15ad2 insdel.c: a new buffer's string is copied once, as
  insert_1_both does (startup's part of the round, section 10).
- f5aff17b Plan: S25's result (the plan's "S25's result (round 477)",
  the stage list marked, the 902 said; section 11).

## 4. Tests, GNU's answers and the base's

`a_gap_reserved_past_buf_bytes_max_answers_buffer_overflow_s_error' and
`an_insertion_past_buf_bytes_max_answers_buffer_overflow_s_error'
(src/buffer/gap.rs): for a new buffer's text, "abc" at 1, "λ€x" at
byte 5 and a 50-byte text whose gap a deletion widened to 2,050, the
sizes room + 1, room + 2, BUF_BYTES_MAX + 1 and SIZE_MAX (room =
BUF_BYTES_MAX - Z_BYTE, the most make_gap_larger's test admits:
BUF_BYTES_MAX - (Z_BYTE + GAP_SIZE) < nbytes - GAP_SIZE iff Z_BYTE +
nbytes > BUF_BYTES_MAX), asked of `try_reserve_gap' and of
`insert_with' (whose write must not run); each must answer `(error
"Maximum buffer size exceeded")' (buffer_overflow, insdel.c 452-455)
through the conversion every Lisp caller uses, the text, counts and
contents unchanged.  The size at room itself passes the test and would
allocate BUF_BYTES_MAX bytes, so it is not asked.

At the base (the plumbing commit, the base's behaviour): the
reservation answers memory_full's (`MemoryFull', memory-signal-data at
the Lisp level, `(error "Memory exhausted--use M-x save-some-buffers
then exit Emacs")' through the conversion); the insertion aborts the
process, "memory allocation of 2305843009213695951 bytes failed",
SIGABRT.  At edac80dd and after: both pass, plain and under
EMAXX_GC_VERIFY=1 (6 gap tests).

## 5. Checks

- buffer:: library tests, 46 passed (edac80dd); gap tests 6 passed
  plain and under EMAXX_GC_VERIFY=1 (edac80dd and caae41e5).
- Round 466's guard (c4cf1489,
  native_byte_compiled_and_interpreted_variable_reads_purecopy_and_point_answer_as_their_defuns,
  cli_parity): passed plain (55.7 s) and under EMAXX_GC_VERIFY=1
  (49.0 s) at caae41e5.
- abi.rs's eight tests on the gate profile: passed at caae41e5.
- Library filters at caae41e5, gate profile, one thread: multibyte 33,
  insert 64, message 42, transpose 1, casif 2, upcase 2, translate 9
  passed; decode 91 passed and 1 failed,
  file_names_reach_the_host_through_encode_file_and_return_through_decode_file:
  "oracle disagreed", GNU's own binary answering `("gé")' where the
  test's stored answer has `#("gé" 0 2 (charset iso-8859-1))'; the
  comparison is GNU's output against the stored string, no Emaxx code
  runs in it: this machine's environment, outside the round.
- Clippy `--all-targets --all-features -D warnings' and rustfmt clean
  at 037f27c6 (again before hand-back).
- At 59213dd7 (brief r477c), gate profile, one test thread: the filters
  buffer::, multibyte, insert, message, translate, casing, transpose,
  casif and upcase, 196 passed plain (443 s) and under
  EMAXX_GC_VERIFY=1 (564 s), gap.rs's two growth tests among them;
  abi.rs's eight passed; round 466's guard passed plain (43.7 s) and
  under EMAXX_GC_VERIFY=1 (50.4 s); clippy -D warnings and rustfmt
  clean at d8861fdf and 59213dd7; round_audit --base 76a6bf5e HARD 0
  (R8 lists the three `the_gap_starts_and_grows_as_gnu_s' assertions,
  037f27c6's `expect' added to each, the same values).
- At dbb15ad2 (the head's code; f5aff17b changes the plan only), gate
  profile, one test thread: the same filters, 196 passed plain (316 s)
  and under EMAXX_GC_VERIFY=1 (324 s), gap.rs's two growth tests and
  `the_gap_starts_and_grows_as_gnu_s' among them; abi.rs's eight
  passed (`cargo test --profile gate -j2 --lib native_comp::abi');
  round 466's guard (c4cf1489) passed plain (33.9 s) and under
  EMAXX_GC_VERIFY=1 (46.9 s); clippy `--all-targets --all-features --
  -D warnings' and rustfmt clean; `python3 tools/round_audit.py --base
  76a6bf5e' HARD 0 (R8 the same three assertions as above).

## 6. Cost

Releases: the base bin/b477a (63ef49c3's), the head bin/h477a
(caae41e5's, relbuild.sh); directory names of one length (b477a,
h477a), work directories scratch/r477/np/w-bas77, w-hed77, w-gnu77 and
probes.sh's labels r477-b, r477-h (one length).  One session,
callgrind, the minimal environment, unit.py 100,000/300,000.

Every native probe (scratch/r477/np/np-bas77.txt, np-hed77.txt): 42 of
43 within 0.2 of the base (native-mapcar +0.2, the rest within 0.1);
native-point 70.1 -> 67.1.  GNU in the same session (np-gnu77.txt):
native-point 57.0, its loop (native-base) 50.0 against the head's 51.1.

`point''s excess, as 5.8 counts it (the loops subtracted): 67.1 - 57.0 -
1.1 = +9.0, the plan's expected figure (70.2 to 67.1, bin/s470a; at
this base 70.1 to 67.1).  Against 5.7's bound of 6.5 (3 + 0.5 + A3.6's
3) it is 2.5 over.

The head's `direct_native_point' (objdump of bin/h477a, 15 instructions
on the path; the base's 18): push %rax; ACTIVE_CALL's load, test, je;
the record's two loads and the state's; the RefCell flag's movabs, cmp,
jae; PT's load; lea 0x2(,%rax,4); pop %rcx; nop; ret.  Make_int's
movabs, add, shr $0x3e, jne are gone (P3, 4) and one executed padding
`nop' came before the `ret' (the `ret' would end at b9fc20, a 32-byte
boundary; .cargo/config.toml's -x86-branches-within-32B-boundaries and
-x86-align-branch=...+ret), as bin/s470a showed.  `point-min' and
`point-max' alike (their entries 18 to 15 instructions, the same nop).

What is left of `point''s path over Fpoint's (6 instructions), 9 in
all, named as 5.8 and 5.9 class it (nothing recorded here):
- P1 the context, 3 (ACTIVE_CALL's test and je, and the record's
  pointer against current_thread's load): 5.7's bound.
- P2 the buffer state's borrow test, 3 (movabs, cmp, jae): (c) A3.6,
  covered by 5.7's +3.
- P4 the frame, 2 (push %rax, pop %rcx), kept by P2's panic call alone
  now that make_int's bignum call is gone: (c) A3.6, counted with A3.6's
  exception by 5.9 (`point' +8 until A3.6).
- the executed padding `nop', 1: 5.8's one unshown piece of `point'
  ("the pad"), which 5.9 classes as "the jump-erratum padding", one
  deviation of the codebase by name.  No GNU form can remove it: it is
  the assembler's alignment of the `ret' under the erratum options, not
  code of the source, and Fpoint's form (make_fixed_natnum's single
  `lea') is what the head's source already is; only dropping the
  options for the whole program removes it (5.9).
3 + 3 + 2 + 1 = 9, the measured +9.0.  With 5.9's exception (P4) and
the padding's name, `point' meets 5.7 (9.0 against 6.5 + 2 + 1).

Text size (.text): base 10,090,280 bytes, head 10,089,288 (992 fewer).

probes.sh (m2/probes/r477-b.txt, r477-h.txt; base against head, a
unit): native-funcall 380.1/380.1, native-apply 380.2/380.2,
native-mapcar 2,949.9/2,950.0, native-mapcar-nat 3,048.4/3,048.4,
native-maphash-nat 1,396.1/1,396.2, native-apply-nat 424.1/424.1,
mapcar-bc 33,498.7/33,497.9, interp-ignore 2,910.6/2,910.5, lex-rec
43,468.7/43,464.5, dyn-rec 28,595.3/28,595.0, apply-11 1,256.7/1,256.7,
callint 1,159,871.3/1,160,126.2 (+254.9, past the 50), callint-p
16,046.3/16,050.1 (+3.8), string-match 2,564.6/2,564.7, killall
33,729.7/33,730.3, replace-match 30,110.6/30,209.1 (+98.5),
upcase-unibyte 6,813.8/6,814.0; startup 111,464,241/111,474,588
(+10,347, one run each).

replace-match by function (fn.py, PAD min, scratch/r477/fnw-rm):
+98.2 in all, none of it layout: `GapText::insert' is no longer in
line in `BufferText::insert' (+124.0 out of line, -60.0 in
BufferText::insert), `replace_range_current_buffer' +17.0,
`insert_inserted' +9.0, `insert_current_buffer_with' +7.0,
`modify_current_buffer' +3.0.  The plumbing's `Result<usize,
BufferError>' is 24 bytes (BufferError carries a usize, as
`InvalidPosition' already did), so the Ok value comes back through
memory where the base's usize came back in a register, and the larger
`GapText::insert' was not inlined.  (Corrected in section 8: the Result
is 16 bytes and comes back in registers; `GapText::insert' left its
caller for a second call site.)

callint-p by function (fn.py, PAD min, scratch/r477/fnw-cp): +5.2,
glibc's __memcmp_avx2_movbe +4.1 (data compared, not code of the
binary), pdumper_load +0.4; no function of the binary rises.  PAD 1000
not run.

### 6.1 At the head (brief r477c): 59213dd7 and dbb15ad2

Releases (relbuild.sh): bin/h477b (59213dd7's), bin/h477c (dbb15ad2's,
the head; built from the tree with the change before the commit, the
same sources).  Against the base bin/b477a, measured again in this
session; directory names of five characters (b477a, h477b, h477c), work
directories scratch/r477c/np/w-bas7c, w-hed7c, w-hec7c, w-gnu7c,
probes.sh's labels r477c-b, r477c-h, r477c-c (one length), startup's
sw-bas7c, sw-hed7c, sw-hec7c.  Callgrind, the minimal environment.

Every native probe (scratch/r477c/np/np-*.txt), base / h477b / h477c:
42 of 43 within 0.1 at h477b, at h477c native-mapcar +0.2 (4,656.8 to
4,657.0) and the rest within 0.1; native-point 70.2 / 67.1 / 67.1.
GNU (np-gnu7c.txt): native-point 57.0, native-base 50.0 (the head's
51.1).  `point''s excess 67.1 - 57.0 - 1.1 = +9.0 (section 6's
classes; the head's `direct_native_point', objdump of bin/h477c, the
same 15 instructions, the `ret' at b9ff60 after the padding `nop';
`point-min' and `point-max' the same at h477b).

probes.sh (m2/probes/r477c-b.txt, r477c-h.txt, r477c-c.txt), base /
h477b / h477c, a unit: native-funcall 380.1/380.2/380.1, native-apply
380.1/380.2/380.1, native-mapcar 2,949.9/2,950.0/2,950.0,
native-mapcar-nat 3,048.3/3,048.3/3,048.4, native-maphash-nat
1,396.2/1,396.1/1,396.1, native-apply-nat 424.2/424.2/424.1, mapcar-bc
33,494.8/33,484.7/33,501.2, interp-ignore 2,910.7/2,910.6/2,910.7,
lex-rec 43,489.2/43,488.9/43,493.2, dyn-rec 28,594.9/28,594.9/28,594.8,
apply-11 1,256.6/1,256.7/1,256.7, callint
1,159,869.1/1,160,425.3/1,160,428.1, callint-p
16,059.2/16,068.8/16,068.8, string-match 2,564.5/2,564.6/2,564.7,
killall 33,729.7/33,731.1/33,729.6, replace-match
30,110.0/30,093.2/30,095.0, upcase-unibyte 6,813.9/6,813.8/6,813.9.
Above the condition at h477c: callint +559.0, callint-p +9.6,
mapcar-bc +6.4, lex-rec +4.0.

By function at h477c (fn.py, base against h477c, scratch/r477c/fn-*.txt):
- callint, PAD min +476.9: StandardBuckets::lookup +231.7,
  find_interned_in_buckets +169.8, glibc memcmp +102.4, text_key +73.9,
  find_interned -36.0; the round's path make_gap_in -80.0,
  insert_inserted +31.3, insert_current_buffer_with +16.0,
  insert_text_and_signal -8.0, try_reserve_insertion +4.0;
  direct_native_point -27.0, _min -9.0, _max -6.0; DumpPrivate's
  marked_last +10.9, live_small_vector_holding -15.6.  PAD 1000
  +1,764.1: lookup +861.5, find_interned_in_buckets +679.6, text_key
  +319.8, find_interned -143.9, memcmp +93.7; the same round's figures
  (-80.0, +31.3, +16.0, -8.0) and point's (-27.0, -9.0); marked_last
  +7.0, live_small_vector_holding +10.0.  The obarray walk's three
  functions rise together (1.2 times the base's at PAD min, 1.8 at
  1000), code no commit of the round touches: as round 466 found, which
  literal names miss the symbol-name address cache (`AddressNames')
  moves with the binary and the environment.  The round's own
  functions on callint's path are 36.7 cheaper (PAD min), and point's
  readers 42.0.  Not layout by the strict test (insert_inserted and
  insert_current_buffer_with rise, form 2's error tests after the
  call, under make_gap_in's -80.0 on the same path); named here, the
  landing side's to judge.
- callint-p, PAD 1000 +9.9 and PAD min +9.5: glibc memcmp +8.0,
  live_small_vector_holding +1.6.  The memcmp is find_interned's
  (callgrind_annotate of one 6,000-iteration run each, scratch/r477c/
  fnw-cpm: 90,838 calls in the base, 90,836 in the head, 1,762,013 and
  1,778,454 inclusive): the same calls, dearer a call, the names'
  placement; live_small_vector_holding is the conservative stack scan.
- mapcar-bc, PAD min -9.9, PAD 1000 +4.2: hashbrown's
  `HashMap<String, i64, RandomState>' insert (randomly seeded each run)
  and pdumper_load (the image's load), within 5.6 either way; nothing
  else above 1.5.
- lex-rec, PAD min +6.0 (live_small_vector_holding +6.5), PAD 1000
  -1.4 (+0.7): the conservative scan's count of candidate words.

Startup, four runs each (scratch/r477c/st-*.txt): base 111,466,716,
111,470,365, 111,467,357, 111,468,229 (111,468,167 on average); h477b
111,494,132, 111,493,151, 111,490,994, 111,490,737 (111,492,254,
+24,087); h477c 111,463,855, 111,461,645, 111,463,153, 111,465,324
(111,463,494, -4,673).  probes.sh's single runs: 111,463,625,
111,493,327, 111,461,368.  h477b's rise by function in section 10.

Text size (.text): base 10,090,280, h477b 10,090,504, h477c
10,090,440 bytes (+160).

## 7. Status at hand-back (context limit)

Done and pushed (wip/r477 at caae41e5): the census, the plumbing
(037f27c6), the guard (a8061e6a), the growths' test (edac80dd), the
readers (caae41e5); the checks of section 5; every native probe and
probes.sh, base against head; fn.py of replace-match and callint-p at
PAD min.  Clippy `-D warnings' and rustfmt clean at caae41e5.

Left, in order:
1. replace-match +98.5 fails the condition and is the plumbing's
   (above).  The forms to build and measure: `GapText::insert' in line
   again (`#[inline]', its base placement), and the Ok values kept in
   registers, either the growths and insertions answering
   `Result<(), BufferError>' with callers reading point after (the
   base's `insert_inserted' answered self.pt) or a growth error no
   wider than a word.  Then probes.sh and fn.py again.
2. callint +254.9: fn.py at PAD min and 1000 (round 466 put such
   rises on the obarray walk's address-name cache: layout if no
   function of the binary rises).
3. callint-p +3.8: fn.py at PAD 1000 (PAD min shows only glibc's
   memcmp).
4. startup +10,347 (one run each): four runs each; if real, the likely
   part is `GapText::from_str' through `insert' for the image's
   buffers (a 20-byte vector grown and zero-filled before the copy,
   where the base copied the text and zeroed only the gap).
5. The round's review and the landing side's decisions (5.9's
   exception for P4, the padding's name).

## 8. Continued (brief r477b): replace-match's plumbing cost

The landing side's decision: fix replace-match at its cause, GNU's form
first (the insertions answer `Result<(), BufferError>' or the narrowest
Ok the caller needs, callers reading point after, as GNU's
insert_1_both, insert_from_string_1, replace_range and make_gap return
void); else a growth error no wider than a word with `GapText::insert'
at its base placement; land the form that meets the condition, else
stop and report both forms by function.

A correction to section 6: `Result<usize, BufferError>' is 16 bytes,
not 24 (size_of under 1.100.0: BufferError 16, `Result<usize,
BufferError>' 16 and `Result<(), BufferError>' 16, the Ok placed beside
BufferError's tag niche), so it comes back in two registers (rax, rdx),
not through memory.  The cost is elsewhere (below).

Every build is of wip/r477 at caae41e5 with the form's diff
uncommitted (relbuild.sh, directory names of five characters as
b477a's); every figure is fn.py's, replace-match 2,000/6,000, PAD min,
work directory scratch/r477b/fnw-rm, against bin/b477a, a unit.

Form 1 (bin/f477a, scratch/r477b/form1.diff): `Buffer::insert',
`insert_with', `insert_before_markers', `insert_text',
`insert_raw_bytes', `insert_inserted', `insert_char' and
`replace_range' answer `Result<(), BufferError>' (replace_range's
caller already holds FROM clamped as it clamps it, and keeps answering
it to replace_match, the narrowest Ok that caller needs);
`insert_current_buffer_with' and `insert_current_buffer_raw_bytes' read
point after the insertion.  +97.0: `GapText::insert' out of line +124.0
and `BufferText::insert' -60.0, `replace_range_current_buffer' +16.0,
`insert_current_buffer_with' +10.0 (point read again through a new
borrow), `insert_inserted' +6.0, `modify_current_buffer<replace_match>'
+3.0, `make_gap_in' -2.0, `insert_text_and_signal' -2.0,
`try_reserve_insertion' +1.0, `delete_region_with_hooks' +1.0.

Form 2, a growth's own error of one byte: `BufferOverflow' (a unit
struct, insdel.c's buffer_overflow; `From' gives
`BufferError::Overflow', and LispError through it).  It is what
make_gap_larger's test answers and so G1 (`make_gap_in',
`insert_with', `insert', `GapText::from_str'); G2 (`try_make_gap',
`try_reserve_gap') keeps `BufferError', whose `MemoryFull' carries the
size memory_full is given; G1's allocation aborts on failure as at the
base, so buffer_overflow is the only signal it makes.  `Result<(),
BufferOverflow>' is one byte (al).
- 2a (bin/f477b): the error at the gap only, `BufferText' converting:
  +98.1 (`GapText::insert' +124.0, `BufferText::insert' -58.0, +16.0,
  +10.0, +5.0, +3.0 in the callers as form 1).
- 2b (bin/f477c, form2b.diff): form 1 with the error carried through
  `BufferText' (`from_str', `replace_chars', `insert',
  `insert_raw_bytes') and every `Buffer' function whose only error is
  the growth's (the insertions, `replace_range',
  `replace_text_in_place', `replace_char_unrecorded',
  `replace_region_in_place', `transpose_regions',
  `set_multibyte_representation', `from_image_parts'), converted where
  the caller speaks `BufferError'; point read through the insertion's
  own borrow: +85.2 (`GapText::insert' +124.0, `BufferText::insert'
  -60.0, `replace_range_current_buffer' +11.0, `insert_inserted' +6.0,
  `insert_current_buffer_with' +4.0, `modify_current_buffer' +3.0).
- 2b with `#[inline]' on `GapText::insert' (bin/f477d): +94.9, the
  generic `insert_with::<insert's closure>' out of line instead
  (+130.0); with `#[inline]' on `insert_with' too (bin/f477e,
  form2b-inline.diff): +95.0, the same, LLVM keeps it out of line.

Why `GapText::insert' left `BufferText::insert': at the base it had one
caller in the binary (`BufferText::insert'; the base's `from_str' built
its text itself), and LLVM inlined the single call; edac80dd made
`GapText::from_str' an insertion (G3 through G1), a second caller, and
with two callers and the error path it stays out of line whatever the
error's width, under `#[inline]' too (below: only `#[inline(always)]'
places it).  The rest, +24 in the callers with the
one-byte error (+11, +6, +4, +3), is the error's test after each call
and the registers its path keeps: no Result form removes it, since the
base had no error to test and GNU leaves make_gap by longjmp.

Neither form meets the condition (2 a unit).

A further measurement, not a form of the brief: the base's
`make_gap_in' pushes six registers and reserves its frame before its
first test (`*gap_size >= needed', the common case), so every insertion
pays about 20 instructions for a call that does nothing (40 a unit
here); GNU's insert_1_both, insert_from_string_1 and replace_range test
`GAP_SIZE < nbytes' before they call make_gap (insdel.c 902-903,
1027-1028, 1502-1503).  2b with that test in `insert_with' (bin/f477g,
form2b-G.diff): +35.7 (`GapText::insert' +112.0, `BufferText::insert'
-60.0, `make_gap_in' -40.0, +11.0, +5.0, +4.0, +3.0).
2b with that test and `#[inline]' on `GapText::insert' and
`insert_with' (bin/f477h, form2b-G-inline.diff): +44.5, `insert_with'
still out of line (+118.0).  With `#[inline(always)]' on both
(bin/f477i, form2b-G-always.diff): -16.5, `BufferText::insert' 0x74c
bytes as at the base and its count the base's (289.0 a unit both),
`make_gap_in' -40.0, the callers +11.0, +5.0, +4.0, +3.0, +1.0, +1.0,
-2.0.  So the base placement takes `#[inline(always)]' (callers of the
out-of-line copy in bin/f477h: `BufferText::insert' and
`BufferText::from_str'), which the brief does not allow as the fix.

Form 2 at its base placement, without the call-site test (bin/f477j,
form2b-always.diff, `#[inline(always)]' on `insert' and
`insert_with'): +35.1, `BufferText::insert' +12.0 (the error's test
on the in-line path, 6 a call), `replace_range_current_buffer' +11.0,
`insert_inserted' +6.0, `insert_current_buffer_with' +4.0,
`modify_current_buffer<replace_match>' +3.0, `insert_text_and_signal'
-2.0, `make_gap_in' -2.0, `try_reserve_insertion' +1.0,
`delete_region_with_hooks' +1.0.

The result: neither form meets the condition (form 1 +97.0; form 2 at
best +35.1 at its base placement, +85.2 with LLVM's own placement).
What is left in either is the error's test after each call on the
insertion's path, +24 to +35 a unit for replace-match's two insertions
(each through `BufferText::insert', `insert_inserted' or
`replace_range_current_buffer', and the Lisp-level caller), which no
Result form removes; GNU has none, make_gap leaving by longjmp.  Only
with insert_1_both's test of GAP_SIZE before make_gap, a separate GNU
form that also takes `make_gap_in''s do-nothing call off every
insertion, and `#[inline(always)]', does replace-match come under the
base (-16.5); nothing of it is committed or recorded here: the landing
side's to decide.

Per the brief, the round stops here: no commit, wip/r477 at caae41e5,
clean and pushed (the forms' diffs in scratch/r477b, their releases in
bin/f477a to bin/f477j).  caae41e5's message cites Fpoint_max's
XSETFASTINT as editfns.c 901; it is 902 (commits cannot be amended).

## 9. Status at hand-back (brief r477b)

Done: forms 1 and 2 built and measured by function (section 8), with
the variants named there; nothing committed; the worktree restored to
caae41e5, clean, which is wip/r477's pushed head.

Left, in order, for the landing side's decision on replace-match first:
1. replace-match: the landing side's choice between the forms (form 1
   +97.0, form 2 +35.1 at its base placement) or the further form
   (insert_1_both's GAP_SIZE test, with `#[inline(always)]': -16.5),
   or another; then that form committed and pushed.
2. Then, as section 7 listed them: callint (+254.9, fn.py at PAD min
   and 1000), callint-p (+3.8, fn.py at PAD 1000), startup (+10,347,
   four runs each; `GapText::from_str' through `insert' zero-filling
   the grown vector is the suspect).
3. `point''s result in the plan under S25 ("S25's result (round
   477)"), the 902 noted there.
4. abi.rs on the gate profile, the round's library tests plain and
   under EMAXX_GC_VERIFY=1, clippy, rustfmt, round_audit --base
   76a6bf5e; the new head measured against bin/b477a (every native
   probe, probes.sh, startup four runs, fn.py above the condition,
   text size); sections 3, 5, 6 and 7 updated.

## 10. Continued (brief r477c): form 2 with insert_1_both's test landed; startup

The landing side's decision: form 2 with GNU's gap test and the base
placement (form2b-G-always.diff, bin/f477i, replace-match -16.5), in
two commits on caae41e5.  d8861fdf is form2b.diff as it stood (form 2,
the error carried through `BufferText' and `Buffer'); 59213dd7 adds
the test of GAP_SIZE before make_gap in `insert_with' (insdel.c
902-903, cited in a comment) and the two `#[inline(always)]' hints,
each with a one-line comment ("In line in `BufferText::insert', the
base's placement (measured)", "In line in `insert', so in
`BufferText::insert' as at the base (measured)").  The head's code is
form2b-G-always.diff's line for line (the diff's non-comment lines
compared).  Each commit: rustfmt, cargo check, clippy -D warnings,
pushed.

Startup at 59213dd7 (bin/h477b) was 24,087 above the base on four runs
each (section 6.1), so real.  By function (scratch/r477c/stfn.txt, one
run each, callgrind_annotate as fn.py; then the per-instruction counts
of the risers, scratch/r477c/insw, instr.py):
- pdumper_load +17,103: one executed `nopl' more in a loop run 17,832
  times (the jump-erratum padding before its `cmp $0x8f; ja', at the
  function's new address), the rest its loops' counts moving with the
  data (17,916 to 17,931, 642 to 605 iterations); code otherwise the
  base's.
- decide_file_coding +9,642: the same, one executed `nopl' more in its
  byte-counting loop (9,659 iterations).
- standard_hash_entry +7,650 against glibc memcmp -14,663: the same
  code (0x285 bytes in both), its probe loops run more times (12,757 to
  12,997, 1,046 to 1,286): the tables' data.
- direct_native_point -1,344, _max -594: the round's readers.
- The round's own part, `GapText::from_str' through `insert' (edac80dd):
  memset +2,178 (make_gap_in's memset 89,719 to 92,079, 6 calls to 7,
  from_str's own 292 gone), calloc +450, alloc_zeroed +426,
  finish_grow +258, Buffer::named +479 against BufferText::from_str
  -490: the 20-byte vector zeroed by calloc, and for a longer string
  grown by realloc and zero-filled over the string's bytes before the
  copy, where GNU's Fget_buffer_create (buffer.c 605-609,
  alloc_buffer_text's xmalloc, 4551) and insert_1_both (make_gap's
  xrealloc, copy_text) write the string's bytes once and the base
  copied the string and zeroed the gap alone.

The fix (dbb15ad2): `GapText::from_str' sizes the text by
`make_gap_larger' as insert_1_both's make_gap sizes a growth of the
20-byte text (`make_gap_larger (20, len - 20)', buffer_overflow's error
past BUF_BYTES_MAX), then makes the bytes once as the base did
(with_capacity, the string copied, the gap zeroed); the gap is
edac80dd's (20 - len up to 20 bytes, else GAP_BYTES_DFL), which
`the_gap_starts_and_grows_as_gnu_s' checks.  The comments that called
`GapText::from_str' an insertion through make_gap_in (gap.rs's
make_gap_larger and the insertion test's comment, buffer_edit.rs's
note above `point') are corrected; no assertion changed.  Startup by
function at dbb15ad2 (bin/h477c, scratch/r477c/stfn-c.txt, one run
each): -14,020 against the base, pdumper_load +172 (its padding gone at
the new address), the memset, calloc and growth rows gone,
decide_file_coding's padding still +9,642, memcmp -14,791 and
standard_hash_entry -2,022 (data).  Four runs: -4,673 on average
(section 6.1).  The jump-erratum padding in pdumper_load and
decide_file_coding moves with the binary's addresses (no commit of the
round touches either function).

Every native probe, probes.sh and fn.py were then run on bin/h477c, the
head (section 6.1).

## 11. Final status (brief r477c)

wip/r477 at f5aff17b, clean and pushed: 037f27c6, a8061e6a, edac80dd,
caae41e5 (the earlier implementer's), d8861fdf and 59213dd7 (the
landing side's replace-match form, two commits), dbb15ad2 (startup's
part of the round), f5aff17b (the plan's S25 result).  No earlier
commit rewritten or reverted.

Done: the form landed as decided; the checks of section 5 at dbb15ad2,
all passing; the head (bin/h477c) measured against bin/b477a (section
6.1): every native probe within 0.2 but `point' (70.2 to 67.1, GNU
57.0, excess +9.0), probes.sh's replace-match 30,110.0 to 30,095.0,
startup -4,673 on four runs each, text +160 bytes; S25's result written
into the plan.

Named for the landing side (nothing recorded): callint +559.0 (fn.py
+476.9 at PAD min, +1,764.1 at 1000), all of it the obarray walk's
three functions, in code the round does not touch, while the round's
functions on that path are 36.7 cheaper and `point''s readers 42.0;
not layout by the strict test, since insert_inserted (+31.3) and
insert_current_buffer_with (+16.0), form 2's tests after the call,
rise on the path make_gap_in's -80.0 pays for.  callint-p +9.6 (glibc
memcmp +8.0 on the same calls, live_small_vector_holding +1.6),
mapcar-bc +6.4 (fn.py -9.9 and +4.2) and lex-rec +4.0 (fn.py +6.0 and
-1.4): data, no function of the binary's code rising.

Outside the round: decode's
file_names_reach_the_host_through_encode_file_and_return_through_decode_file
fails on GNU's own answer (section 5), as before; the jump-erratum
padding executed in pdumper_load's and decide_file_coding's loops moves
startup by up to 27,000 instructions with the binary's addresses alone
(section 10).

Left: the round's review and the landing side's decisions on callint
and the rest named above; the full gate at landing.
