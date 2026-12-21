//! lread.c's obarray, GNU 30's `struct Lisp_Obarray': 2^size_bits buckets,
//! each empty or the first of the symbols whose names hash to it, the rest
//! chained through each symbol's `next' (Lisp_Symbol.u.s.next), newest
//! first.  A lookup compares each chained symbol's current name, its bytes
//! and its characters, as oblookup does: a symbol whose name string is
//! changed is found by neither name until a rehash files it anew.
//!
//! Every obarray is a PVEC_OBARRAY (`LispObarray'); the buckets are the
//! initial obarray's own (`StandardBuckets', the editor's) or a private
//! obarray's (the object's); lread.c's algorithms below serve both.

use super::{Kind, SymbolName, Value};
use std::cell::Cell;
use std::ptr::NonNull;

/// lread.c's obarray_default_bits.
pub(crate) const DEFAULT_BITS: u32 = 3;
/// lread.c's obarray_max_bits on a 64-bit host: min (32, 64 - 6) - 1.
pub(crate) const MAX_BITS: u32 = 31;
/// init_obarray_once: make_obarray (15).
pub(crate) const INITIAL_BITS: u32 = 15;

/// lisp.h's reduce_emacs_uint_to_hash_hash.
#[inline(always)]
fn reduce_to_hash_hash(x: u64) -> u32 {
    (x ^ (x >> 32)) as u32
}

/// lisp.h's knuth_hash: HASH reduced to BITS bits.
#[inline(always)]
fn knuth_hash(hash: u32, bits: u32) -> usize {
    // The 64-bit shift makes BITS = 0 the bucket 0.
    (u64::from(hash.wrapping_mul(2_654_435_769)) >> (32 - bits)) as usize
}

/// obarray_index: the bucket of a name of BYTES among 2^BITS.
#[inline]
pub(crate) fn bucket_index(bytes: &[u8], bits: u32) -> usize {
    knuth_hash(
        reduce_to_hash_hash(super::symbols::hash_string(bytes)),
        bits,
    )
}

/// The bytes and characters of a Lisp string NAME (SDATA, SCHARS), or
/// None for a name that is no string.
#[inline(always)]
fn with_name_key<R>(name: Value, body: impl FnOnce(&[u8], usize) -> R) -> Option<R> {
    let Kind::StringObject(name) = name.kind() else {
        return None;
    };
    // The comparison runs no Lisp and stores into no string.
    Some(name.with_bytes_and_chars(body))
}

/// oblookup's comparison: SYMBOL's name has NCHARS characters in BYTES.
#[inline(always)]
fn name_is(symbol: SymbolName, bytes: &[u8], nchars: usize) -> bool {
    with_name_key(symbol.lisp_name(), |name, chars| {
        chars == nchars && same_bytes(name, bytes)
    })
    .unwrap_or(false)
}

/// The bucket of SYMBOL's current name among 2^BITS.
pub(crate) fn name_bucket(symbol: SymbolName, bits: u32) -> usize {
    with_name_key(symbol.lisp_name(), |name, _| bucket_index(name, bits))
        .unwrap_or_else(|| bucket_index(b"", bits))
}

/// Whether every byte of BYTES is printable ASCII or DEL (0x20 to 0x7f): a
/// name of one byte a character that carries neither key marker, which
/// nearly every symbol's is.  Eight bytes a step: a byte at or above 0x80
/// sets its top bit, and one below 0x20 borrows into its top bit when 0x20
/// is taken from each byte (exact for the question whether any does).
/// A shorter name is read as overlapping words, the rest padded with
/// spaces.
#[inline(always)]
pub(crate) fn plain_ascii(bytes: &[u8]) -> bool {
    use super::symbols::{read_u16, read_u32, read_word};
    const LOW: u64 = 0x2020_2020_2020_2020;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let bad = |word: u64| (word | (word.wrapping_sub(LOW) & !word)) & HIGH;
    let len = bytes.len();
    if len >= 8 {
        let mut found = bad(read_word(bytes, len - 8));
        let mut at = 0;
        while at + 8 < len {
            found |= bad(read_word(bytes, at));
            at += 8;
        }
        return found == 0;
    }
    let word = if len >= 4 {
        u64::from(read_u32(bytes, 0)) | u64::from(read_u32(bytes, len - 4)) << 32
    } else if len >= 2 {
        u64::from(read_u16(bytes, 0))
            | u64::from(read_u16(bytes, len - 2)) << 16
            | 0x2020_2020_0000_0000
    } else if len == 1 {
        u64::from(bytes[0]) | 0x2020_2020_2020_2000
    } else {
        return true;
    };
    bad(word) == 0
}

/// Whether A and B, of one length, hold the same bytes: a short name's as
/// overlapping words, a longer one's by memcmp.
#[inline(always)]
fn same_bytes(a: &[u8], b: &[u8]) -> bool {
    use super::symbols::{read_u32, read_word};
    let len = a.len();
    if len != b.len() {
        return false;
    }
    match len {
        0 => true,
        1..4 => a[0] == b[0] && a[len / 2] == b[len / 2] && a[len - 1] == b[len - 1],
        4..8 => read_u32(a, 0) == read_u32(b, 0) && read_u32(a, len - 4) == read_u32(b, len - 4),
        8..=16 => {
            read_word(a, 0) == read_word(b, 0) && read_word(a, len - 8) == read_word(b, len - 8)
        }
        _ => a == b,
    }
}

/// The key of host TEXT: its bytes (UTF-8, the internal encoding of every
/// character it can hold) and its characters.
#[inline]
pub(crate) fn text_key(text: &str) -> (&[u8], usize) {
    let bytes = text.as_bytes();
    let chars = if plain_ascii(bytes) || bytes.is_ascii() {
        bytes.len()
    } else {
        text.chars().count()
    };
    (bytes, chars)
}

/// lisp.h's obarray_iter_t: the bucket a walk is at and its current
/// symbol, the next of whose chain it steps to.  It holds no copy of the
/// obarray: each advance past a chain's end reads the buckets as they are
/// then (obarray_iter_at_end), so a walk sees what DOOBARRAY sees of the
/// symbols interned, uninterned or rehashed while it runs.
#[derive(Clone, Copy, Default)]
pub(crate) struct ObarrayIter {
    /// The bucket obarray_iter_at_end reads next, idx + 1.
    next_bucket: usize,
    /// The current symbol; None at the end of a chain.
    symbol: Option<SymbolName>,
}

impl ObarrayIter {
    /// obarray_iter_at_end, then obarray_iter_symbol: the walk's current
    /// symbol, or None at its end.  Within a chain it answers at once;
    /// past a chain's end FIRST_FROM gives the first nonempty bucket at or
    /// after an index of the obarray as it is now, with its first symbol.
    #[inline(always)]
    pub(crate) fn current(
        &mut self,
        first_from: impl FnOnce(usize) -> Option<(usize, SymbolName)>,
    ) -> Option<SymbolName> {
        if let Some(symbol) = self.symbol {
            return Some(symbol);
        }
        let Some((index, symbol)) = first_from(self.next_bucket) else {
            self.next_bucket = usize::MAX;
            return None;
        };
        self.next_bucket = index + 1;
        self.symbol = Some(symbol);
        Some(symbol)
    }

    /// obarray_iter_step from SYMBOL, the current symbol: its `next', as
    /// it is now.
    #[inline(always)]
    pub(crate) fn step_from(&mut self, symbol: SymbolName) {
        self.symbol = symbol.cell().next.get();
    }
}

/// The storage of an obarray's buckets.
pub(crate) trait Buckets {
    fn size_bits(&self) -> u32;
    fn count(&self) -> u32;
    fn set_count(&mut self, count: u32);
    fn head(&self, index: usize) -> Option<SymbolName>;
    fn set_head(&mut self, index: usize, head: Option<SymbolName>);
    /// 2^BITS empty buckets in place of the present ones.
    fn reset(&mut self, bits: u32);

    /// obarray_size.
    fn size(&self) -> usize {
        1 << self.size_bits()
    }

    /// oblookup: the symbol whose name is NCHARS characters in BYTES, or
    /// the bucket where one would be.
    #[inline]
    fn lookup(&self, bytes: &[u8], nchars: usize) -> Result<SymbolName, usize> {
        let index = bucket_index(bytes, self.size_bits());
        let mut next = self.head(index);
        while let Some(symbol) = next {
            if name_is(symbol, bytes, nchars) {
                return Ok(symbol);
            }
            next = symbol.cell().next.get();
        }
        Err(index)
    }

    /// oblookup of the name of a Lisp string NAME; None for no string.
    fn lookup_name(&self, name: Value) -> Option<Result<SymbolName, usize>> {
        with_name_key(name, |bytes, chars| self.lookup(bytes, chars))
    }

    /// intern_sym's filing: SYMBOL first in bucket INDEX, and the buckets
    /// doubled once there are more symbols than buckets.  lispsym's nil
    /// and t are filed in an empty bucket (`symbols::define_lispsym'), and
    /// `grow' and the image's order file them first again, so each ends
    /// its chain in every initial obarray of the process, of which an
    /// editor has one each: its `next' is the same, none, in all of them.
    fn insert(&mut self, symbol: SymbolName, index: usize) {
        debug_assert!(
            !symbol.cell().is_c_symbol() || self.head(index).is_none(),
            "a lispsym cell ends its chain"
        );
        symbol.cell().next.set(self.head(index));
        self.set_head(index, Some(symbol));
        let count = self.count() + 1;
        self.set_count(count);
        if count as usize > self.size() {
            self.grow();
        }
    }

    /// grow_obarray: twice the buckets, every symbol filed again by its
    /// current name, in bucket and chain order; lispsym's cells first, so
    /// that each ends its chain still (`insert').
    fn grow(&mut self) {
        let bits = self.size_bits() + 1;
        assert!(bits <= MAX_BITS, "Obarray too big");
        let mut symbols = self.symbols();
        symbols.sort_by_key(|symbol| !symbol.cell().is_c_symbol());
        self.reset(bits);
        for symbol in symbols {
            let index = name_bucket(symbol, bits);
            symbol.cell().next.set(self.head(index));
            self.set_head(index, Some(symbol));
        }
    }

    /// Funintern's unlinking of SYMBOL, which bucket INDEX chains.  The
    /// symbol keeps its `next', as GNU's does.
    fn remove(&mut self, symbol: SymbolName, index: usize) {
        let head = self.head(index).expect("the symbol's bucket holds a chain");
        if head == symbol {
            self.set_head(index, symbol.cell().next.get());
        } else {
            let mut previous = head;
            loop {
                let next = previous
                    .cell()
                    .next
                    .get()
                    .expect("the bucket chains the symbol");
                if next == symbol {
                    previous.cell().next.set(symbol.cell().next.get());
                    break;
                }
                previous = next;
            }
        }
        self.set_count(self.count() - 1);
    }

    /// Fobarray_clear: the default number of empty buckets.  The symbols
    /// keep their interned state, as GNU's do.
    fn clear(&mut self) {
        self.reset(DEFAULT_BITS);
        self.set_count(0);
    }

    /// The first symbol of the first bucket at or after INDEX, with its
    /// bucket: DOOBARRAY's advance to the next nonempty bucket.
    fn first_from(&self, index: usize) -> Option<(usize, SymbolName)> {
        (index..self.size()).find_map(|index| self.head(index).map(|symbol| (index, symbol)))
    }

    /// alloc.c:mark_object's PVEC_OBARRAY (7330): BODY of each bucket's
    /// first symbol, as mark_stack_push_values pushes the bucket words; the
    /// mark of a symbol follows its `next' to the rest of the chain (7440).
    /// A lispsym cell ends its chain (`insert', `grow').
    fn for_each_head(&self, mut body: impl FnMut(SymbolName)) {
        for index in 0..self.size() {
            if let Some(head) = self.head(index) {
                body(head);
            }
        }
    }

    /// DOOBARRAY's walk: BODY of each symbol, bucket by bucket, each chain
    /// in order.
    fn for_each(&self, mut body: impl FnMut(SymbolName)) {
        for index in 0..self.size() {
            let mut next = self.head(index);
            while let Some(symbol) = next {
                body(symbol);
                next = symbol.cell().next.get();
            }
        }
    }

    /// The symbols in DOOBARRAY's order.
    fn symbols(&self) -> Vec<SymbolName> {
        let mut symbols = Vec::with_capacity(self.count() as usize);
        self.for_each(|symbol| symbols.push(symbol));
        symbols
    }

    /// Finternal__obarray_buckets: each bucket's symbols, in chain order.
    fn bucket_lists(&self) -> Vec<Vec<SymbolName>> {
        (0..self.size())
            .map(|index| {
                let mut bucket = Vec::new();
                let mut next = self.head(index);
                while let Some(symbol) = next {
                    bucket.push(symbol);
                    next = symbol.cell().next.get();
                }
                bucket
            })
            .collect()
    }
}

/// The initial obarray's buckets.
pub(crate) struct StandardBuckets {
    buckets: Vec<Option<SymbolName>>,
    size_bits: u32,
    count: u32,
    /// The size_bits of the buckets pdumper.c dumped, which lie in the
    /// dump and were never hash_table_alloc_bytes'; None when they were
    /// made here.
    dumped_bits: Option<u32>,
}

impl StandardBuckets {
    /// make_obarray (BITS).
    pub(crate) fn new(bits: u32) -> Self {
        Self {
            buckets: vec![None; 1 << bits],
            size_bits: bits,
            count: 0,
            dumped_bits: None,
        }
    }

    /// The buckets are a dump's, of 2^BITS.
    pub(crate) fn set_dumped_bits(&mut self, bits: u32) {
        self.dumped_bits = Some(bits);
    }

    /// alloc.c's `hash_table_allocated_bytes' share of these buckets:
    /// grow_obarray charges the new buckets and credits the old, so dumped
    /// buckets count only by what the obarray has grown past them.
    pub(crate) fn allocated_bytes(&self) -> usize {
        let dumped = self.dumped_bits.map_or(0, |bits| 1_usize << bits);
        self.size().saturating_sub(dumped).saturating_mul(8)
    }
}

impl Default for StandardBuckets {
    fn default() -> Self {
        Self::new(INITIAL_BITS)
    }
}

impl StandardBuckets {
    /// obarray_iter_at_end's scan past a chain's end, over the buckets as
    /// they are: the first nonempty bucket at or after START, with its
    /// first symbol.
    #[inline(always)]
    pub(crate) fn first_from(&self, start: usize) -> Option<(usize, SymbolName)> {
        let buckets = self.buckets.as_slice();
        let mut index = start;
        while index < buckets.len() {
            if let Some(symbol) = buckets[index] {
                return Some((index, symbol));
            }
            index += 1;
        }
        None
    }
}

impl Buckets for StandardBuckets {
    #[inline(always)]
    fn size_bits(&self) -> u32 {
        self.size_bits
    }

    #[inline(always)]
    fn count(&self) -> u32 {
        self.count
    }

    fn set_count(&mut self, count: u32) {
        self.count = count;
    }

    #[inline(always)]
    fn head(&self, index: usize) -> Option<SymbolName> {
        self.buckets[index]
    }

    fn set_head(&mut self, index: usize, head: Option<SymbolName>) {
        self.buckets[index] = head;
    }

    fn reset(&mut self, bits: u32) {
        // grow_obarray's hash_table_alloc_bytes of the new buckets and
        // hash_table_free_bytes of the old: the consing of the bytes
        // added.  These buckets keep their own count of the bytes alive
        // (`initial_bucket_bytes').
        let added = (1_usize << bits)
            .saturating_sub(self.size())
            .saturating_mul(8);
        crate::lisp::native_comp::note_lisp_allocation(added);
        self.buckets = vec![None; 1 << bits];
        self.size_bits = bits;
    }
}

/// A bucket word's symbol: a private obarray chains symbols of its own,
/// never the `nil' and `t' of the initial obarray.
fn bucket_symbol(value: &Value) -> Option<SymbolName> {
    match value.kind() {
        Kind::Symbol(symbol) => Some(symbol),
        Kind::Nil => Some(super::SymbolName::nil()),
        Kind::T => Some(super::SymbolName::t()),
        _ => None,
    }
}

/// lisp.h's struct Lisp_Obarray (PVEC_OBARRAY): its buckets, 2^size_bits
/// words each the first symbol of a chain or the fixnum 0, allocated
/// outside the object as hash_table_alloc_bytes allocates them, and the
/// count.  24 bytes with the header, GNU's.
///
/// lread.c's initial_obarray is such an object with no buckets of its
/// own, a null `buckets': its chains begin in the editor's
/// `StandardBuckets', whose heads include the built-in nil and t, which
/// are cells apart from the words 0 and 48 a Lisp_Object holds for them
/// until those are lispsym's (the plan's R13), so they cannot be bucket
/// words.  Its size_bits and count are those buckets', not these fields.
///
/// A private obarray of an image is mapped where the image holds it, its
/// buckets the words pdumper.c's dump_obarray_buckets wrote in the image,
/// which it keeps until it grows or is cleared and which are never freed
/// (alloc.c's xfree leaves a block of the dump).
#[repr(C)]
pub struct LispObarray {
    buckets: Cell<Option<NonNull<Cell<Value>>>>,
    size_bits: Cell<u32>,
    count: Cell<u32>,
}

/// The words of a LispObarray after its header.
pub(crate) const PAYLOAD_WORDS: usize = std::mem::size_of::<LispObarray>() / 8;

/// The word, counted from the header's, of an obarray's buckets, which
/// the dump's obarray points at its buckets with (dump_obarray's
/// dump_remember_fixup_ptr_raw).
pub(crate) const BUCKETS_WORD: usize = 1 + std::mem::offset_of!(LispObarray, buckets) / 8;

// lisp.h's layout: the buckets, then size_bits and count, 24 bytes with
// the header.
const _: () = {
    assert!(std::mem::offset_of!(LispObarray, buckets) == 0);
    assert!(std::mem::offset_of!(LispObarray, size_bits) == 8);
    assert!(std::mem::offset_of!(LispObarray, count) == 12);
    assert!(PAYLOAD_WORDS == 2);
};

impl std::fmt::Debug for LispObarray {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LispObarray")
            .field("size_bits", &self.size_bits.get())
            .field("count", &self.count.get())
            .finish()
    }
}

/// A Lisp_Object of PVEC_OBARRAY.
pub type ObarrayRef = crate::lisp::alloc::VectorlikeRef<LispObarray>;

/// The layout of 2^BITS buckets.
fn bucket_layout(bits: u32) -> std::alloc::Layout {
    std::alloc::Layout::array::<Cell<Value>>(1_usize << bits)
        .expect("obarray_max_bits bounds the buckets")
}

/// alloc.c's xfree of BUCKETS, made with LAYOUT: buckets of an image
/// (pdumper_object_p) are not freed, and stay where the image holds them.
///
/// # Safety
/// BUCKETS are an image's or the buckets `allocate_buckets' made with
/// LAYOUT, which nothing uses after.
unsafe fn free_buckets(buckets: NonNull<Cell<Value>>, layout: std::alloc::Layout) {
    if crate::lisp::alloc::DUMP.contains(buckets.as_ptr() as usize) {
        return;
    }
    // SAFETY: the caller's contract.
    unsafe { std::alloc::dealloc(buckets.as_ptr().cast(), layout) };
}

/// 2^BITS buckets, each the fixnum 0, whose bytes the caller tallies.
fn allocate_buckets(bits: u32) -> NonNull<Cell<Value>> {
    let layout = bucket_layout(bits);
    // SAFETY: the layout holds at least one word.
    let raw = unsafe { std::alloc::alloc(layout) }.cast::<Cell<Value>>();
    let Some(buckets) = NonNull::new(raw) else {
        std::alloc::handle_alloc_error(layout)
    };
    for index in 0..1_usize << bits {
        // SAFETY: INDEX is inside the new allocation.
        unsafe { buckets.add(index).write(Cell::new(Value::Integer(0))) };
    }
    buckets
}

impl LispObarray {
    /// lread.c:make_obarray (BITS): 2^BITS empty buckets.
    pub(crate) fn make(bits: u32) -> ObarrayRef {
        crate::lisp::alloc::vectors::hash_tables::hash_table_alloc_bytes(
            bucket_layout(bits).size(),
        );
        ObarrayRef::allocate(LispObarray {
            buckets: Cell::new(Some(allocate_buckets(bits))),
            size_bits: Cell::new(bits),
            count: Cell::new(0),
        })
    }

    /// init_obarray_once's initial_obarray: the object whose buckets are
    /// the editor's (`StandardBuckets'), none of its own.
    pub(crate) fn initial() -> ObarrayRef {
        ObarrayRef::allocate(LispObarray {
            buckets: Cell::new(None),
            size_bits: Cell::new(0),
            count: Cell::new(0),
        })
    }

    /// Whether this is an editor's initial obarray (lread.c's BASE_EQ
    /// (obarray, initial_obarray)), by the object alone.
    #[inline(always)]
    pub(crate) fn is_initial(&self) -> bool {
        self.buckets.get().is_none()
    }

    /// The buckets as they are now: none of the initial obarray's.
    fn bucket_cells(&self) -> &[Cell<Value>] {
        let Some(buckets) = self.buckets.get() else {
            return &[];
        };
        // SAFETY: 2^size_bits initialized buckets, replaced only by
        // `reset', which no borrow of these outlives (no Lisp runs and no
        // bucket is filed while one is read).
        unsafe { std::slice::from_raw_parts(buckets.as_ptr(), 1_usize << self.size_bits.get()) }
    }

    /// The address of the buckets, 0 for the initial obarray's.
    pub(crate) fn buckets_address(&self) -> usize {
        self.buckets
            .get()
            .map_or(0, |buckets| buckets.as_ptr() as usize)
    }

    /// Each bucket's word, as mark_object's PVEC_OBARRAY pushes them.
    pub(crate) fn each_bucket(&self, mut body: impl FnMut(&Value)) {
        for bucket in self.bucket_cells() {
            body(&bucket.get());
        }
    }

    /// An obarray as the image's test copier copies it: 2^BITS buckets
    /// filled from WORDS, each a symbol or the fixnum 0, and COUNT.
    #[cfg(test)]
    pub(crate) fn restore(&self, bits: u32, count: u32, words: &[Value]) -> bool {
        if bits > MAX_BITS || words.len() != 1_usize << bits || !words.iter().all(is_bucket_word) {
            return false;
        }
        let mut buckets = self;
        buckets.reset(bits);
        for (bucket, word) in self.bucket_cells().iter().zip(words) {
            bucket.set(*word);
        }
        self.count.set(count);
        true
    }

    /// pdumper.c's dump_obarray of a private obarray, the words after its
    /// header: its buckets zero, for the dumper to point at the words
    /// dump_obarray_buckets writes, its count and size_bits as they are
    /// (DUMP_FIELD_COPY).
    pub(crate) fn image_words(&self) -> [u64; PAYLOAD_WORDS] {
        use std::mem::offset_of;
        debug_assert!(
            !self.is_initial(),
            "the initial obarray's buckets are its editor's"
        );
        let mut bytes = [0_u8; PAYLOAD_WORDS * 8];
        let mut put = |at: usize, value: &[u8]| {
            bytes[at..at + value.len()].copy_from_slice(value);
        };
        put(
            offset_of!(LispObarray, size_bits),
            &self.size_bits.get().to_ne_bytes(),
        );
        put(
            offset_of!(LispObarray, count),
            &self.count.get().to_ne_bytes(),
        );
        std::array::from_fn(|index| {
            u64::from_ne_bytes(
                bytes[index * 8..index * 8 + 8]
                    .try_into()
                    .expect("a word's bytes"),
            )
        })
    }

    /// A mapped obarray's check, once the load has relocated its buckets
    /// where they lie: at most obarray_max_bits, and each bucket a symbol
    /// or the fixnum 0.
    pub(crate) fn mapped_buckets_are_valid(&self) -> bool {
        self.size_bits.get() <= MAX_BITS
            && self
                .bucket_cells()
                .iter()
                .all(|bucket| is_bucket_word(&bucket.get()))
    }
}

/// Whether WORD can be a bucket's: a symbol or the fixnum 0.
fn is_bucket_word(word: &Value) -> bool {
    bucket_symbol(word).is_some() || matches!(word.kind(), Kind::Integer(0))
}

impl Drop for LispObarray {
    /// cleanup_vector's PVEC_OBARRAY: hash_table_free_bytes of the
    /// buckets (the initial obarray holds none).
    fn drop(&mut self) {
        let Some(buckets) = self.buckets.get() else {
            return;
        };
        let layout = bucket_layout(self.size_bits.get());
        crate::lisp::alloc::vectors::hash_tables::hash_table_free_bytes(layout.size());
        // SAFETY: the buckets this obarray held, an image's or made with
        // this layout.
        unsafe { free_buckets(buckets, layout) };
    }
}

impl Buckets for &LispObarray {
    #[inline(always)]
    fn size_bits(&self) -> u32 {
        self.size_bits.get()
    }

    #[inline(always)]
    fn count(&self) -> u32 {
        self.count.get()
    }

    fn set_count(&mut self, count: u32) {
        self.count.set(count);
    }

    #[inline(always)]
    fn head(&self, index: usize) -> Option<SymbolName> {
        bucket_symbol(&self.bucket_cells()[index].get())
    }

    fn set_head(&mut self, index: usize, head: Option<SymbolName>) {
        self.bucket_cells()[index].set(head.map_or(Value::Integer(0), Value::Symbol));
    }

    fn reset(&mut self, bits: u32) {
        let old = self
            .buckets
            .get()
            .expect("a private obarray's buckets: the initial obarray's are the editor's");
        self.buckets.set(Some(allocate_buckets(bits)));
        let layout = bucket_layout(self.size_bits.replace(bits));
        // hash_table_alloc_bytes of the new buckets and
        // hash_table_free_bytes of the old, as grow_obarray and
        // Fobarray_clear make them: their difference.
        let made = bucket_layout(bits).size();
        if made >= layout.size() {
            crate::lisp::alloc::vectors::hash_tables::hash_table_alloc_bytes(made - layout.size());
        } else {
            crate::lisp::alloc::vectors::hash_tables::hash_table_free_bytes(layout.size() - made);
        }
        // SAFETY: the buckets this obarray held, an image's or made with
        // that layout; grow_obarray and Fobarray_clear leave a dumped
        // obarray's where they lie.
        unsafe { free_buckets(old, layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::{bucket_index, knuth_hash, plain_ascii, same_bytes};

    #[test]
    fn same_bytes_compares_every_byte_of_each_length() {
        for len in 0..40 {
            let a: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
            assert!(same_bytes(&a, &a.clone()), "{len}");
            for at in 0..len {
                let mut b = a.clone();
                b[at] ^= 0x20;
                assert!(!same_bytes(&a, &b), "{len} at {at}");
            }
        }
    }

    #[test]
    fn plain_ascii_is_every_byte_printable_ascii() {
        for (text, plain) in [
            ("", true),
            ("car", true),
            ("emacs-lisp-mode-hook", true),
            ("~!@#$%^&*()_+{}|:<>?\x7f", true),
            ("foo\u{1e}3", false),
            ("long-name-with-a-marker\u{1f}17", false),
            ("abcdefg\u{1f}", false),
            ("\u{1f}abcdefgh", false),
            ("abcdefgh\u{1}", false),
            ("λ", false),
            ("abcdefghλ", false),
            ("abc d", true),
            ("abc\td", false),
        ] {
            assert_eq!(plain_ascii(text.as_bytes()), plain, "{text:?}");
        }
        for byte in 0_u8..=255 {
            for at in 0..17 {
                let mut bytes = vec![b'a'; 17];
                bytes[at] = byte;
                assert_eq!(
                    plain_ascii(&bytes),
                    (0x20..0x80).contains(&byte),
                    "{byte} at {at}"
                );
            }
        }
    }

    #[test]
    fn bucket_indices_are_gnu_obarray_index() {
        // lread.c's obarray_index in GNU 30.2 for an obarray of 16
        // buckets: `internal--obarray-buckets' of (obarray-make) with "a"
        // to "j" interned in order.
        let mut buckets = vec![Vec::new(); 16];
        for name in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"] {
            buckets[bucket_index(name.as_bytes(), 4)].insert(0, name);
        }
        let expected: [&[&str]; 16] = [
            &[],
            &["c"],
            &["h"],
            &[],
            &["e"],
            &[],
            &["j"],
            &["b"],
            &["g"],
            &[],
            &[],
            &["d"],
            &["i"],
            &["a"],
            &["f"],
            &[],
        ];
        for (index, names) in expected.iter().enumerate() {
            assert_eq!(buckets[index], *names, "bucket {index}");
        }
        assert_eq!(knuth_hash(u32::MAX, 0), 0);
    }
}
