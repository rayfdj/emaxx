// rv_tagforms.rs: the two accessors of src/lisp/types.rs at 0c273f67, bodies copied, on plain words:
// `vectorlike_header' (mask and compare, then subtract) and `untag_vectorlike' (subtract, then test).
// Checks that they answer the same Option for every word tried: every word below 2^24, every word within
// 2^24 of 2^64, of 2^63 and of 2^32, each of the eight tags over 2^20 high parts spread over the word, and
// 2^26 words of a 64-bit generator (build: rustc --edition 2024 -O).  Also calls std::hint::cold_path, which needs no feature gate here.
const TAG_MASK: usize = 7;
const TAG_VECTORLIKE: usize = 5;
#[inline(never)]
fn vectorlike_header(w: usize) -> Option<*mut u8> {
    (w & TAG_MASK == TAG_VECTORLIKE).then(|| w.wrapping_sub(TAG_VECTORLIKE) as *mut u8)
}
#[inline(never)]
fn untag_vectorlike(w: usize) -> Option<*mut u8> {
    let header = w.wrapping_sub(TAG_VECTORLIKE);
    (header & TAG_MASK == 0).then_some(header as *mut u8)
}
fn check(w: usize, n: &mut u64, some: &mut u64) {
    let (a, b) = (vectorlike_header(w), untag_vectorlike(w));
    if a != b {
        std::hint::cold_path();
        panic!("differ at {w:#x}: {a:?} {b:?}");
    }
    *n += 1;
    if a.is_some() { *some += 1; }
}
fn main() {
    let (mut n, mut some) = (0u64, 0u64);
    for w in 0..(1usize << 24) {
        check(w, &mut n, &mut some);
        check(usize::MAX - w, &mut n, &mut some);
        check((1usize << 63).wrapping_add(w), &mut n, &mut some);
        check((1usize << 63).wrapping_sub(w), &mut n, &mut some);
        check((1usize << 32).wrapping_add(w), &mut n, &mut some);
        check((1usize << 32).wrapping_sub(w), &mut n, &mut some);
    }
    for hi in 0..(1usize << 20) {
        for tag in 0..8 {
            check((hi.wrapping_mul(0x9E37_79B9_7F4A_7C15) & !7) | tag, &mut n, &mut some);
        }
    }
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    for _ in 0..(1u64 << 26) {
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        check(x as usize, &mut n, &mut some);
    }
    println!("same on {n} words, {some} of them vectorlike");
}
