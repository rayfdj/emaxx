#!/bin/bash
# rv_mutants.sh: two mutants of `delq_body' in the scratch worktree scratch/r480/rv (never the round's
# worktree), each built on the gate profile and run through cli_parity's filter `delq'; the file is put
# back after each.  Output: scratch/r480/rvw/t-mutant-{a,b}.txt and the mutants' diffs beside them.
#   a: CHECK_LIST_END's error names the tail it stopped at, not the list as it then begins (a wrong error).
#   b: the walk's maybe_quit is not made when the tail is neither a cons nor nil, so a dotted list's
#      wrong_type_argument is signalled before a pending quit; proper and circular lists quit as before.
W=/home/user/emaxx-work/scratch/r480/rv; R=/home/user/emaxx-work/scratch/r480/rvw
F=$W/src/lisp/primitives/dispatch/collections.rs
cp $F $R/collections.rs.orig
run() {
  diff -u $R/collections.rs.orig $F > $R/mutant-$1.diff
  ( cd $W && RUSTUP_TOOLCHAIN=1.100.0 RUST_TEST_THREADS=1 cargo test --profile gate -j2 --test cli_parity delq > $R/t-mutant-$1.txt 2>&1; echo "exit $?" >> $R/t-mutant-$1.txt )
  cp $R/collections.rs.orig $F
}
python3 - $F <<'PY'
import sys
p = sys.argv[1]; s = open(p).read()
a = '''        std::hint::cold_path();
        return Err(wrong_type_argument("listp", list));
    }
    Ok(list)'''
assert s.count(a) == 1
open(p, 'w').write(s.replace(a, a.replace('("listp", list)', '("listp", tail)')))
PY
run a
python3 - $F <<'PY'
import sys
p = sys.argv[1]; s = open(p).read()
a = '''        if walk.cycled(tail, || interp.maybe_quit(env))? {
            std::hint::cold_path();
            return Err(crate::lisp::types::circular_list(tail));'''
b = '''        if walk.cycled(tail, || {
            if tail.cons_ref().is_some() || tail.is_nil() {
                interp.maybe_quit(env)
            } else {
                Ok(())
            }
        })? {
            std::hint::cold_path();
            return Err(crate::lisp::types::circular_list(tail));'''
assert s.count(a) == 1
open(p, 'w').write(s.replace(a, b))
PY
run b
cmp $R/collections.rs.orig $F && echo MUTANTS-DONE > $R/mutants.done
