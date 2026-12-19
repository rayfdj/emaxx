# call-process: an ISO-2022 designation ending at a read block's end is lost

Found in round 434's review (15,002 characters against GNU's 15,000 for a
42 KB file); reproduced on round 441's release (bin/r441c) on 19 Dec 2026.

- mk2.el (run on GNU) writes p00.txt .. p23.txt: N bytes of `x', then
  1,500 lines "I日a本b語" encoded as iso-2022-jp (45,390 bytes each).
- cp2.el reads each with `call-process "cat"' and
  coding-system-for-read `undecided' and prints the buffer size.
  GNU 13,890 + N for every N; Emaxx one more for N = 0, 8, 9, 17, 18.
- cp3.el FILE OUT writes the decoded text as utf-8-emacs.  For p00.txt
  the first difference is line 550: GNU 語, Emaxx the two ASCII
  characters "8l".  The raw file has ESC $ B at bytes 16,381..16,383 and
  the kanji's bytes 0x38 0x6C from 16,384: the designation ends exactly
  at the first 16 KB block's end, and the next block is decoded as if
  ASCII were designated.  GNU's decoder keeps the designation in the
  coding struct across callproc.c's reads.
- The buffer's text is then not the file's; saving it writes "8l" where
  the file had 語.
