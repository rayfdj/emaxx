# Round 473's CI: the census test on the runner

`make_pipe_process_conses_process_h_s_struct' fails in the Rust gate of
round 473's CI (run 52069894620, its re-run, and runs at cb2320c0 and
36d4a11e): its census answers 199 vectors and 5,098 slots against GNU's
200 and 5,100.  The frozen run passes.

## Reproduced

The runner's own test binary (the run's retained `libtest', built under
/home/runner/work/emaxx/emaxx/emaxx) fails here too, on every run, with
the fixture image loaded (the gate's way: the first group builds the
image, the later groups load it): (49 100 198 5092).  A run that builds
the image in the same process passes, and so does this host's own build
of the same code: the answer follows the binary's layout and the
process's history, not the code's meaning.

## What is kept

Under gdb (scratch/r473ci/gdb/), the six sweeps of the test, the census
read after each:

    sweep 1  vectors 1014 slots 6019 closures 2
    sweep 2  vectors 1019 slots 6173 closures 5
    sweep 3  vectors 1019 slots 6173 closures 5
    sweep 4  vectors 1019 slots 6173 closures 5   (`before')
    sweep 5  vectors 1218 slots 11271 closures 4
    sweep 6  vectors 1218 slots 11271 closures 4  (`after')

A passing run reads 1018 / 6171 / 4 at sweeps 2 to 4.  The extra objects
are a byte-code closure of five slots (arguments 257, code "\x89\xc0\x9e\x87",
a constants vector of one element holding a cons, depth 3, doc
"\n\n(fn FV)") and that one-element vector: cconv's `(lambda (fv) ...)',
made by `make-closure' when `internal-make-interpreted-closure-function'
(cconv-make-interpreted-closure) runs for an interpreted closure made in
a non-empty lexical environment, as eval.c's Ffunction calls it; GNU runs
the same Lisp.  The closure is garbage from sweep 2 on and freed by
sweep 5.

## Who keeps it

At the `before' census one word of the test thread's stack names it:
0x7fffeca14600, an interior pointer to the closure's second slot, at
0xc48 above the stack pointer, 0x70 into the frame of
`Interpreter::funcall_value' evaluating `(funcall census)'.  The slot is
not written on that call's path: the word is left from the earlier calls
at that depth (the let* binding's `(lambda ...)' evaluation, Ffunction ->
cconv -> native code -> byte code), which round 473's byte-code arm lays
out differently.  The conservative scan (alloc.c's mark_maybe_pointer,
which accepts a pointer into a pseudovector) takes it as a root, as GNU's
would; GNU's frames do not happen to leave one there.

So the census is not wrong about the heap; the test's exact counts depend
on no dead object being named by a stale word in a live frame.
