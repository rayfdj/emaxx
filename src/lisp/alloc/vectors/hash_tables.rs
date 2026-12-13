//! GNU hash-table allocation and its four directly owned arrays.
//! lisp.h:Lisp_Hash_Table; fns.c:make_hash_table and get_hash_table_user_test.

use super::*;

const UNUSED_KEY: usize = 7; // lisp.h:INVALID_LISP_VALUE, not Lisp nil.
/// lisp.h's `frozen_test', two bits of the flags beside the weakness:
/// the standard test of a table the dump holds frozen.
const FROZEN_TEST_SHIFT: u8 = 3;
const FROZEN_TEST: u8 = 3 << FROZEN_TEST_SHIFT;
const PURECOPY: u8 = 1 << 5;
const MUTABLE: u8 = 1 << 6;
/// A dumped table, which a GNU sweep never frees: its arrays stay in
/// `hash_table_allocated_bytes' though it dies.
const DUMPED: u8 = 1 << 7;
static EMPTY_INDEX: i32 = -1;

#[repr(C)]
pub(crate) struct HashTableTest {
    pub(crate) hash: extern "C" fn(usize, *mut LispHashTable) -> u32,
    pub(crate) compare: Option<extern "C" fn(usize, usize, *mut LispHashTable) -> usize>,
    pub(crate) user_hash: Value,
    pub(crate) user_compare: Value,
    pub(crate) name: Value,
    // Keep the GNU 40-byte ABI prefix intact. Rust function addresses are not
    // reliable identities across codegen units, so dispatch uses this byte.
    // Alignment makes each shared descriptor eight bytes larger than GNU's.
    standard: Option<crate::lisp::eval::RuntimeHashTest>,
}

/// Cells permit stores through the native ABI without outstanding references
/// to immutable fields. No array reference may span a Lisp callback or resize.
#[repr(C)]
pub(crate) struct LispHashTable {
    header: VectorHeader,
    index: Cell<*mut Cell<i32>>,
    hash: Cell<*mut Cell<u32>>,
    key_and_value: Cell<*mut Cell<usize>>,
    test: Cell<*const HashTableTest>,
    next: Cell<*mut Cell<i32>>,
    count: Cell<i32>,
    next_free: Cell<i32>,
    table_size: Cell<i32>,
    index_bits: Cell<u8>,
    flags: Cell<u8>,
    padding: [u8; 2],
    next_weak: Cell<*mut LispHashTable>,
}

const _: () = {
    assert!(std::mem::size_of::<LispHashTable>() == 72);
    assert!(std::mem::align_of::<LispHashTable>() <= ROUNDUP_SIZE);
    assert!(std::mem::offset_of!(LispHashTable, key_and_value) == 24);
    assert!(std::mem::offset_of!(LispHashTable, count) == 48);
    assert!(std::mem::offset_of!(LispHashTable, table_size) == 56);
    assert!(std::mem::offset_of!(LispHashTable, flags) == 61);
    assert!(std::mem::size_of::<HashTableTest>() == 48);
    assert!(std::mem::offset_of!(HashTableTest, name) == 32);
    assert!(std::mem::offset_of!(HashTableTest, standard) == 40);
    assert!(std::mem::size_of::<Option<crate::lisp::eval::RuntimeHashTest>>() == 1);
    assert!(FROZEN_TEST & (7 | PURECOPY | MUTABLE | DUMPED) == 0);
};

/// The words of a table after its header.
pub(crate) const PAYLOAD_WORDS: usize =
    (std::mem::size_of::<LispHashTable>() - std::mem::size_of::<VectorHeader>()) / WORD_SIZE;

/// The word, counted from the header's, of a table's key_and_value, which
/// the dump's table points at its key/value array with.
pub(crate) const KEY_AND_VALUE_WORD: usize =
    std::mem::offset_of!(LispHashTable, key_and_value) / WORD_SIZE;

/// Allocation staging owns all arrays until all four allocations succeed.
/// Once installed their only owner is LispHashTable; no host entry mirror.
struct Arrays {
    index: Box<[Cell<i32>]>,
    hash: Box<[Cell<u32>]>,
    entries: Box<[Cell<usize>]>,
    next: Box<[Cell<i32>]>,
}

/// Why fns.c:make_hash_table could not make a table of a size: an array
/// hash_table_alloc_bytes could not allocate, or an index
/// compute_hash_index_bits finds too large ("Hash table too large").
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HashTableFailure {
    Allocation(AllocationFailed),
    TooLarge,
}

/// COUNT cells, the Ith INIT (I), in storage allocated without aborting.
fn try_cells<T>(
    count: usize,
    mut init: impl FnMut(usize) -> T,
) -> Result<Box<[Cell<T>]>, AllocationFailed> {
    let bytes = count
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(AllocationFailed(usize::MAX))?;
    let mut cells = Vec::new();
    cells
        .try_reserve_exact(count)
        .map_err(|_| AllocationFailed(bytes))?;
    cells.extend((0..count).map(|index| Cell::new(init(index))));
    Ok(cells.into_boxed_slice())
}

impl Arrays {
    fn new(size: usize) -> Self {
        match Self::try_new(size, |_| {}) {
            Ok(arrays) => arrays,
            Err(failure) => panic!("hash table storage of {size}: {failure:?}"),
        }
    }

    /// fns.c:make_hash_table's arrays in its order: key_and_value, hash
    /// and next (each a hash_table_alloc_bytes, whose tally_consing
    /// CHARGE is given the bytes before the xmalloc that reaches
    /// memory_full when it fails), then compute_hash_index_bits's bound,
    /// then the index.
    fn try_new(size: usize, mut charge: impl FnMut(usize)) -> Result<Self, HashTableFailure> {
        debug_assert!(size > 0);
        // hash_table_alloc_bytes' tally_consing of a byte count the
        // ptrdiff_t product can hold; past that GNU's product overflows,
        // and nothing sensible is charged.
        let mut charge_array = |count: usize, width: usize| {
            if let Some(bytes) = count
                .checked_mul(width)
                .filter(|bytes| *bytes <= isize::MAX as usize)
            {
                charge(bytes);
            }
        };
        charge_array(size, 2 * std::mem::size_of::<Value>());
        let entries = try_cells(size.saturating_mul(2), |_| UNUSED_KEY)
            .map_err(HashTableFailure::Allocation)?;
        charge_array(size, std::mem::size_of::<u32>());
        let hash = try_cells(size, |_| 0u32).map_err(HashTableFailure::Allocation)?;
        charge_array(size, std::mem::size_of::<i32>());
        let next = try_cells(size, |i| if i + 1 == size { -1 } else { (i + 1) as i32 })
            .map_err(HashTableFailure::Allocation)?;
        if size > i32::MAX as usize / 2 {
            return Err(HashTableFailure::TooLarge);
        }
        let indices = crate::lisp::eval::gnu_hash_table_index_slots(size);
        charge_array(indices, std::mem::size_of::<i32>());
        let index = try_cells(indices, |_| -1).map_err(HashTableFailure::Allocation)?;
        Ok(Self {
            index,
            hash,
            entries,
            next,
        })
    }
}

#[repr(transparent)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct HashTableRef(NonNull<LispHashTable>);

impl HashTableRef {
    /// Descriptors are immutable and belong to the process-lifetime pool.
    pub(crate) fn new(test: &'static HashTableTest, size: usize, flags: u8) -> Self {
        Self::try_new(test, size, flags).expect("hash table storage")
    }

    /// fns.c:make_hash_table, or why it could not be made.
    pub(crate) fn try_new(
        test: &'static HashTableTest,
        size: usize,
        flags: u8,
    ) -> Result<Self, HashTableFailure> {
        let arrays = if size > 0 {
            Some(Arrays::try_new(size, hash_table_alloc_bytes)?)
        } else {
            None
        };
        let bytes = std::mem::size_of::<LispHashTable>();
        let raw = allocate_vectorlike(bytes).cast::<LispHashTable>();
        // SAFETY: fresh suitably aligned vector allocation of BYTES.
        unsafe {
            raw.write(LispHashTable {
                header: VectorHeader {
                    size: Cell::new(VectorHeader::pseudovector_slots_word(
                        VectorTag::HashTable,
                        bytes,
                        0,
                    )),
                },
                index: Cell::new(std::ptr::addr_of!(EMPTY_INDEX).cast_mut().cast()),
                hash: Cell::new(std::ptr::null_mut()),
                key_and_value: Cell::new(std::ptr::null_mut()),
                test: Cell::new(test),
                next: Cell::new(std::ptr::null_mut()),
                count: Cell::new(0),
                next_free: Cell::new(-1),
                table_size: Cell::new(0),
                index_bits: Cell::new(0),
                flags: Cell::new(flags | MUTABLE),
                padding: [0; 2],
                next_weak: Cell::new(std::ptr::null_mut()),
            });
        }
        let result = Self(unsafe { NonNull::new_unchecked(raw) });
        if let Some(arrays) = arrays {
            result.install(arrays);
            result.object().next_free.set(0);
        }
        // GNU charges the 72 header/payload bytes (the arrays were charged
        // as each was asked for, hash_table_alloc_bytes). Word-aligned
        // allocation now uses that same physical footprint, with arrays
        // owned separately.
        crate::lisp::native_comp::note_lisp_allocation(bytes);
        unsafe { census_on_allocate(raw.cast()) };
        Ok(result)
    }

    /// # Safety
    /// RAW is a live PVEC_HASH_TABLE allocation with this layout.
    pub(crate) unsafe fn from_raw(raw: *mut VectorHeader) -> Self {
        Self(unsafe { NonNull::new_unchecked(raw.cast()) })
    }

    fn object(&self) -> &LispHashTable {
        // SAFETY: the collector keeps this allocation live while the handle
        // is rooted. No shared reference escapes the borrowed handle.
        unsafe { self.0.as_ref() }
    }

    pub(crate) fn identity(&self) -> usize {
        self.0.as_ptr() as usize
    }
    pub(crate) fn mark_bit(&self) -> super::VectorMark<'_> {
        self.object().header.mark_bit()
    }
    pub(crate) fn test(&self) -> &'static HashTableTest {
        // The GNU-style descriptor pool owns descriptors for the process
        // lifetime; a table never owns or frees its descriptor.
        unsafe { &*self.object().test.get() }
    }
    pub(crate) fn test_name(&self) -> Value {
        self.test().name
    }
    #[cfg(test)]
    pub(crate) fn set_test(&self, test: &'static HashTableTest) {
        self.object().test.set(test);
    }
    pub(crate) fn weakness(&self) -> u8 {
        self.object().flags.get() & 7
    }
    pub(crate) fn set_weakness(&self, weakness: u8) {
        assert!(weakness <= 4);
        self.object()
            .flags
            .set((self.object().flags.get() & !7) | weakness);
    }
    pub(crate) fn purecopy(&self) -> bool {
        self.object().flags.get() & PURECOPY != 0
    }
    pub(crate) fn capacity(&self) -> usize {
        self.object().table_size.get() as usize
    }
    /// The address of the key/value array.
    pub(crate) fn key_and_value_address(&self) -> usize {
        self.object().key_and_value.get() as usize
    }

    /// pdumper.c's dump_hash_table of the table, as hash_table_freeze
    /// leaves it, the words after its header: no index, hash or next
    /// array (null), no test (null), the code FROZEN_TEST of its standard
    /// test in frozen_test, its count with no free entry and no size, its
    /// weakness, purecopy and mutability, and the mark of a dumped table;
    /// key_and_value is zero, for the dumper to point at the compact
    /// contents (hash_table_contents).
    pub(crate) fn image_words(&self, frozen_test: u8) -> [u64; PAYLOAD_WORDS] {
        use std::mem::offset_of;
        let o = self.object();
        let flags = (o.flags.get() & (7 | PURECOPY | MUTABLE))
            | DUMPED
            | ((frozen_test << FROZEN_TEST_SHIFT) & FROZEN_TEST);
        let mut bytes = [0_u8; PAYLOAD_WORDS * WORD_SIZE];
        let mut put = |at: usize, value: &[u8]| {
            let at = at - std::mem::size_of::<VectorHeader>();
            bytes[at..at + value.len()].copy_from_slice(value);
        };
        put(
            offset_of!(LispHashTable, count),
            &o.count.get().to_le_bytes(),
        );
        put(
            offset_of!(LispHashTable, next_free),
            &(-1_i32).to_le_bytes(),
        );
        put(offset_of!(LispHashTable, flags), &[flags]);
        let mut words = [0; PAYLOAD_WORDS];
        for (word, chunk) in words.iter_mut().zip(bytes.as_chunks::<8>().0) {
            *word = u64::from_le_bytes(*chunk);
        }
        words
    }

    /// The code `image_words' was given, of a table the dump holds.
    pub(crate) fn frozen_test(&self) -> u8 {
        (self.object().flags.get() & FROZEN_TEST) >> FROZEN_TEST_SHIFT
    }

    /// fns.c:hash_table_thaw of a table the dump holds as `image_words'
    /// left it, its key/value array relocated where it lies: TEST its
    /// descriptor (hash_table_test_from_std), the allocation minimal, no
    /// room to grow -- the hash, next and index arrays allocated
    /// (hash_table_alloc_bytes) for its count, the key/value array staying
    /// the dump's -- and each key, hashed by HASH_OF, chained in its
    /// bucket.  Only the three arrays are tallied in
    /// `hash_table_allocated_bytes' and in what the load conses.
    pub(crate) fn thaw(&self, test: &'static HashTableTest, mut hash_of: impl FnMut(Value) -> u32) {
        let o = self.object();
        o.test.set(test);
        let size = o.count.get() as usize;
        o.table_size.set(size as i32);
        o.next_free.set(-1);
        if size == 0 {
            o.key_and_value.set(std::ptr::null_mut());
            o.hash.set(std::ptr::null_mut());
            o.next.set(std::ptr::null_mut());
            o.index_bits.set(0);
            o.index
                .set(std::ptr::addr_of!(EMPTY_INDEX).cast_mut().cast());
        } else {
            let indices = crate::lisp::eval::gnu_hash_table_index_slots(size);
            let hash = (0..size).map(|_| Cell::new(0_u32)).collect::<Box<[_]>>();
            let next = (0..size).map(|_| Cell::new(-1_i32)).collect::<Box<[_]>>();
            let index = (0..indices)
                .map(|_| Cell::new(-1_i32))
                .collect::<Box<[_]>>();
            o.index_bits.set(indices.trailing_zeros() as u8);
            o.index.set(Box::into_raw(index).cast());
            o.hash.set(Box::into_raw(hash).cast());
            o.next.set(Box::into_raw(next).cast());
            for slot in 0..size {
                // SAFETY: the dump's array holds two words for each of the
                // table's COUNT entries, its keys live objects.
                let key = unsafe { Value::from_word((*o.key_and_value.get().add(2 * slot)).get()) };
                let hash = hash_of(key);
                let bucket = self.bucket(hash);
                // SAFETY: SLOT is below the size of the hash and next arrays
                // just made, BUCKET below the index's.
                unsafe {
                    (*o.hash.get().add(slot)).set(hash);
                    (*o.next.get().add(slot)).set((*o.index.get().add(bucket)).get());
                    (*o.index.get().add(bucket)).set(slot as i32);
                }
            }
        }
        o.flags.set(o.flags.get() | DUMPED);
        let made = crate::lisp::eval::gnu_hash_table_storage_bytes(size).saturating_sub(16 * size);
        raise(&LIVE_ARRAY_BYTES, made);
        THAWED_BYTES.fetch_add(made, Ordering::Relaxed);
    }
    pub(crate) fn count(&self) -> usize {
        self.object().count.get() as usize
    }
    pub(crate) fn is_mutable(&self) -> bool {
        self.object().flags.get() & MUTABLE != 0
    }
    pub(crate) fn set_mutable(&self, mutable: bool) {
        let flags = self.object().flags.get() & !MUTABLE;
        self.object()
            .flags
            .set(flags | if mutable { MUTABLE } else { 0 });
    }

    pub(crate) fn index_size(&self) -> usize {
        1usize << self.object().index_bits.get()
    }
    fn bucket(&self, hash: u32) -> usize {
        let product = u64::from(hash.wrapping_mul(2_654_435_769));
        (product >> (32 - self.object().index_bits.get())) as usize
    }

    fn install(&self, arrays: Arrays) {
        let size = arrays.hash.len();
        let bits = arrays.index.len().trailing_zeros() as u8;
        let object = self.object();
        object.index.set(Box::into_raw(arrays.index).cast());
        object.hash.set(Box::into_raw(arrays.hash).cast());
        object
            .key_and_value
            .set(Box::into_raw(arrays.entries).cast());
        object.next.set(Box::into_raw(arrays.next).cast());
        object.table_size.set(size as i32);
        object.index_bits.set(bits);
    }

    /// Copy out one entry; no Rust reference to array storage escapes.
    pub(crate) fn entry(&self, slot: usize) -> Option<(Value, Value)> {
        if slot >= self.capacity() {
            return None;
        }
        let data = self.object().key_and_value.get();
        // SAFETY: two initialized words per allocated slot. The unused
        // sentinel is checked before any Value is decoded.
        unsafe {
            let key = (*data.add(2 * slot)).get();
            if key == UNUSED_KEY {
                return None;
            }
            Some((
                Value::from_word(key),
                Value::from_word((*data.add(2 * slot + 1)).get()),
            ))
        }
    }

    pub(crate) fn entry_at_or_after(&self, minimum: usize) -> Option<(usize, Value, Value)> {
        (minimum..self.capacity()).find_map(|slot| self.entry(slot).map(|(k, v)| (slot, k, v)))
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = (usize, Value, Value)> + '_ {
        (0..self.capacity()).filter_map(|slot| self.entry(slot).map(|(k, v)| (slot, k, v)))
    }

    pub(crate) fn set_key(&self, slot: usize, key: Value) {
        assert!(slot < self.capacity());
        unsafe {
            (*self.object().key_and_value.get().add(2 * slot)).set(key.word());
        }
    }

    #[cfg(test)]
    pub(crate) fn set_stored_hash(&self, slot: usize, hash: u32) {
        assert!(slot < self.capacity());
        unsafe {
            (*self.object().hash.get().add(slot)).set(hash);
        }
    }

    /// fns.c:copy_hash_table: copy every allocated slot and both chains,
    /// including holes, without hashing keys or calling user code again.
    pub(crate) fn copy(&self) -> Self {
        let copy = Self::new(
            self.test(),
            self.capacity(),
            self.object().flags.get() & !DUMPED,
        );
        for slot in 0..self.capacity() {
            unsafe {
                (*copy.object().key_and_value.get().add(2 * slot))
                    .set((*self.object().key_and_value.get().add(2 * slot)).get());
                (*copy.object().key_and_value.get().add(2 * slot + 1))
                    .set((*self.object().key_and_value.get().add(2 * slot + 1)).get());
                (*copy.object().hash.get().add(slot))
                    .set((*self.object().hash.get().add(slot)).get());
                (*copy.object().next.get().add(slot))
                    .set((*self.object().next.get().add(slot)).get());
            }
        }
        if self.capacity() > 0 {
            for bucket in 0..self.index_size() {
                unsafe {
                    (*copy.object().index.get().add(bucket))
                        .set((*self.object().index.get().add(bucket)).get());
                }
            }
        }
        copy.object().count.set(self.object().count.get());
        copy.object().next_free.set(self.object().next_free.get());
        copy
    }

    pub(crate) fn set_value(&self, slot: usize, value: Value) {
        assert!(slot < self.capacity());
        unsafe {
            (*self.object().key_and_value.get().add(2 * slot + 1)).set(value.word());
        }
    }

    pub(crate) fn stored_hash(&self, slot: usize) -> u32 {
        assert!(slot < self.capacity());
        unsafe { (*self.object().hash.get().add(slot)).get() }
    }

    /// A caller compares candidates one at a time and must use the table's
    /// immutable callback guard. It need not clone the candidate bucket.
    pub(crate) fn first_in_bucket(&self, hash: u32) -> i32 {
        self.bucket_head(self.bucket(hash))
    }
    pub(crate) fn bucket_head(&self, bucket: usize) -> i32 {
        assert!(bucket < self.index_size());
        unsafe { (*self.object().index.get().add(bucket)).get() }
    }
    pub(crate) fn bucket_slots(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.index_size()).flat_map(move |bucket| {
            std::iter::successors(usize::try_from(self.bucket_head(bucket)).ok(), |&slot| {
                usize::try_from(self.next_in_bucket(slot)).ok()
            })
        })
    }
    pub(crate) fn next_in_bucket(&self, slot: usize) -> i32 {
        assert!(slot < self.capacity());
        unsafe { (*self.object().next.get().add(slot)).get() }
    }

    fn grow(&self) {
        let old_size = self.capacity();
        let new_size = crate::lisp::eval::gnu_hash_grown_capacity(old_size, old_size + 1);
        let arrays = Arrays::new(new_size);
        for slot in 0..old_size {
            unsafe {
                arrays.entries[2 * slot]
                    .set((*self.object().key_and_value.get().add(2 * slot)).get());
                arrays.entries[2 * slot + 1]
                    .set((*self.object().key_and_value.get().add(2 * slot + 1)).get());
                arrays.hash[slot].set((*self.object().hash.get().add(slot)).get());
                arrays.next[slot].set((*self.object().next.get().add(slot)).get());
            }
        }
        let old = unsafe { self.detach_arrays() };
        self.install(arrays);
        self.object().next_free.set(old_size as i32);
        self.rebuild_index();
        drop(old);
        // maybe_resize_hash_table's hash_table_alloc_bytes of the new
        // arrays and hash_table_free_bytes of the old: the bytes added.
        let added = crate::lisp::eval::gnu_hash_table_storage_bytes(new_size)
            - crate::lisp::eval::gnu_hash_table_storage_bytes(old_size);
        hash_table_alloc_bytes(added);
    }

    /// The stored hashes survive mutation, copy and growth. Only thaw or a
    /// relocation of identity keys is allowed to recompute them.
    pub(crate) fn rebuild_index(&self) {
        let o = self.object();
        for i in 0..self.index_size() {
            // Empty tables share an immutable static index; it is already -1.
            if self.capacity() > 0 {
                unsafe {
                    (*o.index.get().add(i)).set(-1);
                }
            }
        }
        for slot in 0..self.capacity() {
            if self.entry(slot).is_none() {
                continue;
            }
            let bucket = self.bucket(self.stored_hash(slot));
            unsafe {
                (*o.next.get().add(slot)).set((*o.index.get().add(bucket)).get());
                (*o.index.get().add(bucket)).set(slot as i32);
            }
        }
    }

    pub(crate) fn insert(&self, hash: u32, key: Value, value: Value) -> usize {
        if self.object().next_free.get() < 0 {
            self.grow();
        }
        let o = self.object();
        let slot = o.next_free.get() as usize;
        let bucket = self.bucket(hash);
        unsafe {
            o.next_free.set((*o.next.get().add(slot)).get());
            (*o.key_and_value.get().add(2 * slot)).set(key.word());
            (*o.key_and_value.get().add(2 * slot + 1)).set(value.word());
            (*o.hash.get().add(slot)).set(hash);
            (*o.next.get().add(slot)).set((*o.index.get().add(bucket)).get());
            (*o.index.get().add(bucket)).set(slot as i32);
        }
        o.count.set(o.count.get() + 1);
        slot
    }

    pub(crate) fn remove(&self, slot: usize) {
        assert!(self.entry(slot).is_some());
        let o = self.object();
        let bucket = self.bucket(self.stored_hash(slot));
        let mut link = unsafe { &*o.index.get().add(bucket) };
        while link.get() != slot as i32 {
            assert!(link.get() >= 0);
            link = unsafe { &*o.next.get().add(link.get() as usize) };
        }
        unsafe {
            link.set((*o.next.get().add(slot)).get());
            (*o.key_and_value.get().add(2 * slot)).set(UNUSED_KEY);
            (*o.key_and_value.get().add(2 * slot + 1)).set(Value::Nil.word());
            (*o.next.get().add(slot)).set(o.next_free.get());
        }
        o.next_free.set(slot as i32);
        o.count.set(o.count.get() - 1);
    }

    pub(crate) fn clear(&self) {
        // fns.c:hash_clear leaves an empty table's free chain untouched.
        if self.count() == 0 {
            return;
        }
        let o = self.object();
        let size = self.capacity();
        for slot in 0..size {
            unsafe {
                (*o.key_and_value.get().add(2 * slot)).set(UNUSED_KEY);
                (*o.key_and_value.get().add(2 * slot + 1)).set(Value::Nil.word());
                (*o.next.get().add(slot)).set(if slot + 1 == size {
                    -1
                } else {
                    (slot + 1) as i32
                });
            }
        }
        o.count.set(0);
        o.next_free.set(if size == 0 { -1 } else { 0 });
        self.rebuild_index();
    }

    /// # Safety
    /// The caller immediately replaces or destroys the header; its former
    /// pointers must not be read again while detached arrays are owned here.
    unsafe fn detach_arrays(&self) -> Option<Arrays> {
        let n = self.capacity();
        if n == 0 {
            return None;
        }
        let o = self.object();
        // A thawed table's key/value array is the dump's until the table
        // grows: alloc.c's xfree of a pdumper object frees nothing.
        let entries = if crate::lisp::alloc::DUMP.contains(o.key_and_value.get() as usize) {
            Box::default()
        } else {
            unsafe {
                Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                    o.key_and_value.get(),
                    2 * n,
                ))
            }
        };
        unsafe {
            Some(Arrays {
                index: Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                    o.index.get(),
                    self.index_size(),
                )),
                hash: Box::from_raw(std::ptr::slice_from_raw_parts_mut(o.hash.get(), n)),
                entries,
                next: Box::from_raw(std::ptr::slice_from_raw_parts_mut(o.next.get(), n)),
            })
        }
    }
}

/// # Safety
/// HEADER is an unreachable live hash table that has not been cleaned up.
pub(crate) unsafe fn cleanup(header: *mut VectorHeader) {
    let table = unsafe { HashTableRef::from_raw(header) };
    if table.object().flags.get() & DUMPED == 0 {
        LIVE_ARRAY_BYTES.store(
            live_array_bytes() - crate::lisp::eval::gnu_hash_table_storage_bytes(table.capacity()),
            Ordering::Relaxed,
        );
    }
    drop(unsafe { table.detach_arrays() });
}

static LIVE_ARRAY_BYTES: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn live_array_bytes() -> usize {
    LIVE_ARRAY_BYTES.load(Ordering::Relaxed)
}

/// alloc.c:hash_table_alloc_bytes's tallies of NBYTES, which fns.c's
/// hash tables and lread.c's obarray buckets are allocated with: the
/// consing (tally_consing) and the bytes of both alive
/// (hash_table_allocated_bytes).
pub(crate) fn hash_table_alloc_bytes(nbytes: usize) {
    crate::lisp::native_comp::note_lisp_allocation(nbytes);
    LIVE_ARRAY_BYTES.fetch_add(nbytes, Ordering::Relaxed);
}

/// alloc.c:hash_table_free_bytes's tallies of NBYTES: given back to the
/// consing (tally_consing of -NBYTES) and taken from the bytes alive.  A
/// collection's sweep frees what it frees before the collection resets
/// consing_until_gc, in GNU as here, so only a free outside one moves the
/// next collection: an obarray cleared (`reset').  A growth tallies the
/// bytes it adds (`HashTableRef::grow', `reset'), the new arrays' less
/// the old.
pub(crate) fn hash_table_free_bytes(nbytes: usize) {
    crate::lisp::native_comp::note_lisp_deallocation(nbytes);
    LIVE_ARRAY_BYTES.store(live_array_bytes().saturating_sub(nbytes), Ordering::Relaxed);
}

/// fns.c:hash_table_thaw's allocations since the last `take_thawed_bytes'
/// (`HashTableRef::thaw'): the key_and_value array stays in the dump,
/// never hash_table_alloc_bytes' (its later hash_table_free_bytes credits
/// it all the same), and only the hash, next and index arrays are
/// allocated and tallied.
static THAWED_BYTES: AtomicUsize = AtomicUsize::new(0);

/// The bytes the thawed tables allocated, which a process loading a dump
/// conses before anything else.
pub(crate) fn take_thawed_bytes() -> usize {
    THAWED_BYTES.swap(0, Ordering::Relaxed)
}

/// The books of a table GNU keeps as a Lisp hash table and Emaxx in host
/// maps (coding.c's Vcoding_system_hash_table, charset.c's
/// Vcharset_hash_table): its size and count as fns.c would have them, and
/// the bytes it holds of `hash_table_allocated_bytes'.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HostTableBooks {
    size: usize,
    count: usize,
    charged: usize,
}

impl HostTableBooks {
    /// hash_table_thaw of the dumped table of COUNT keys, in place of
    /// whatever was made before the dump was loaded.
    pub(crate) fn thaw(&mut self, count: usize) {
        LIVE_ARRAY_BYTES.store(
            live_array_bytes().saturating_sub(self.charged),
            Ordering::Relaxed,
        );
        let dumped = count.saturating_mul(16);
        self.charged =
            crate::lisp::eval::gnu_hash_table_storage_bytes(count).saturating_sub(dumped);
        self.size = count;
        self.count = count;
        LIVE_ARRAY_BYTES.fetch_add(self.charged, Ordering::Relaxed);
        THAWED_BYTES.fetch_add(self.charged, Ordering::Relaxed);
    }

    /// A table of no size (DEFAULT_HASH_SIZE) given KEYS keys.
    pub(crate) fn with_keys(keys: usize) -> Self {
        let mut books = Self::default();
        for _ in 0..keys {
            books.insert();
        }
        books
    }

    /// Fputhash of a key the table lacks: maybe_resize_hash_table when it
    /// is full, which allocates the new arrays and frees the old.
    pub(crate) fn insert(&mut self) {
        if self.count == self.size {
            let base = self.size.max(6);
            let new = if self.size == 0 {
                6
            } else if base <= 64 {
                base * 4
            } else {
                base * 2
            };
            let added = crate::lisp::eval::gnu_hash_table_storage_bytes(new)
                - crate::lisp::eval::gnu_hash_table_storage_bytes(self.size);
            raise(&LIVE_ARRAY_BYTES, added);
            crate::lisp::native_comp::note_lisp_allocation(added);
            self.charged += added;
            self.size = new;
        }
        self.count += 1;
    }
}

struct TestNode {
    test: HashTableTest,
    next: Option<&'static TestNode>,
}

const _: () = assert!(std::mem::size_of::<TestNode>() == 56);

#[derive(Default)]
pub(crate) struct DescriptorPool {
    standard: [Option<&'static HashTableTest>; 3],
    user: Option<&'static TestNode>,
}

// GNU fns.c's standard descriptors and user list refer to that Emacs
// process's symbols. An embedded editor therefore owns its descriptor pool
// with its canonical symbols. Ordinary table operations still follow the
// table's direct descriptor pointer. Descriptor allocations retain the
// existing static lifetime until their allocation ownership is migrated.

pub(crate) fn descriptor(
    name: Value,
    compare: Value,
    hash: Value,
    standard: Option<crate::lisp::eval::RuntimeHashTest>,
    same_function: impl Fn(&Value, &Value) -> bool,
) -> &'static HashTableTest {
    use crate::lisp::eval::RuntimeHashTest;
    use crate::lisp::native_comp::{
        hash_table_compare_eql, hash_table_compare_equal, hash_table_compare_user,
        hash_table_hash_eq, hash_table_hash_eql, hash_table_hash_equal, hash_table_hash_user,
    };
    crate::lisp::types::symbols::with_hash_tests(|pool| {
        let standard_index = standard.map(|test| match test {
            RuntimeHashTest::Eq => 0,
            RuntimeHashTest::Eql => 1,
            RuntimeHashTest::Equal => 2,
        });
        if let Some(index) = standard_index
            && let Some(test) = pool.standard[index]
        {
            return test;
        }
        // fns.c's built-in descriptors have fixed identities. Their first
        // Rust construction binds the editor's allocated symbol words;
        // later standard tables never traverse the custom descriptor list.
        let mut node = if standard.is_none() { pool.user } else { None };
        while let Some(current) = node {
            if current.test.name.word() == name.word()
                && same_function(&current.test.user_compare, &compare)
                && same_function(&current.test.user_hash, &hash)
            {
                return &current.test;
            }
            node = current.next;
        }
        let (hashfn, cmpfn): (
            extern "C" fn(usize, *mut LispHashTable) -> u32,
            Option<extern "C" fn(usize, usize, *mut LispHashTable) -> usize>,
        ) = match standard {
            Some(RuntimeHashTest::Eq) => (hash_table_hash_eq, None),
            Some(RuntimeHashTest::Eql) => (hash_table_hash_eql, Some(hash_table_compare_eql)),
            Some(RuntimeHashTest::Equal) => (hash_table_hash_equal, Some(hash_table_compare_equal)),
            None => (hash_table_hash_user, Some(hash_table_compare_user)),
        };
        let test = HashTableTest {
            hash: hashfn,
            compare: cmpfn,
            user_hash: hash,
            user_compare: compare,
            name,
            standard,
        };
        if let Some(index) = standard_index {
            let test = Box::leak(Box::new(test));
            pool.standard[index] = Some(test);
            return test;
        }
        let node = Box::leak(Box::new(TestNode {
            test,
            next: pool.user,
        }));
        pool.user = Some(node);
        &node.test
    })
}

impl DescriptorPool {
    pub(crate) fn mark_roots(&self, visit: &mut dyn FnMut(&Value)) {
        for test in self.standard.into_iter().flatten() {
            visit(&test.name);
        }
        let mut node = self.user;
        while let Some(current) = node {
            visit(&current.test.name);
            visit(&current.test.user_compare);
            visit(&current.test.user_hash);
            node = current.next;
        }
    }
}

impl HashTableTest {
    pub(crate) fn standard_test(&self) -> Option<crate::lisp::eval::RuntimeHashTest> {
        self.standard
    }
}

/// fns.c:hash_table_test_from_std: the descriptor of the standard TEST.
pub(crate) fn standard_descriptor(
    test: crate::lisp::eval::RuntimeHashTest,
) -> &'static HashTableTest {
    use crate::lisp::eval::RuntimeHashTest;
    let name = match test {
        RuntimeHashTest::Eq => "eq",
        RuntimeHashTest::Eql => "eql",
        RuntimeHashTest::Equal => "equal",
    };
    descriptor(
        Value::symbol(name),
        Value::Nil,
        Value::Nil,
        Some(test),
        |_, _| false,
    )
}
