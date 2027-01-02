//! alloc.c's storage for conses: cells in blocks, a free list threaded
//! through the free cells, a registry of the blocks for the conservative
//! marking of the stack, and the sweep that returns unmarked cells to the
//! free list.
//!
//! A `ConsRef' is `Lisp_Object' for a cons: a pointer the collector keeps
//! valid, copied without a reference count. The aligned block owns compact
//! mark and allocation bitmaps; the cell contains only two Lisp words. A
//! free cell's first word links the free list.
//!
//! The blocks, the free list, the bump pointer into the newest block and
//! the count of collections are the process's, as `cons_block',
//! `cons_free_list', `cons_block_index' and `gcs_done' are plain
//! globals in alloc.c: one Lisp thread runs at a time there (the global
//! lock), and here too (a template interpreter built on one thread is
//! used from another, one at a time, under a lock).  A collection sweeps
//! every block, so it presumes -- as GNU's stop-the-world collector does
//! -- that no other OS thread holds Lisp objects in registers or on its
//! stack while it runs.

use super::types::{ConsCell, Kind, Value};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::ptr::NonNull;
use std::sync::Mutex;

mod arena;
pub(crate) mod counters;
mod finalizers;
mod strings;
mod symbols;
pub(crate) use finalizers::FinalizerList;
pub use finalizers::{FinalizerRef, FinalizerState};
pub use strings::StringObjectRef;
#[cfg(test)]
pub(crate) use strings::mapped_string_cells;
#[cfg(test)]
pub(crate) use strings::string_data_census;
pub(crate) use strings::{
    CodeState, IMAGE_STRING_BLOCK_BYTES, IMAGE_STRINGS_PER_BLOCK, PendingStringData,
    STRING_DATA_ALIGNMENT, STRING_DATA_PREFIX, StringAllocation, adopt_image_string_blocks,
    allocate_string, borrowed_string_roots, code_changes, image_string_bytes, image_string_offset,
    live_string_object_census, retire_string_data, string_data_size, sweep_strings,
};
pub(crate) mod vectors;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
pub use symbols::{SymbolCell, SymbolRef};
/// The actual header cells this allocator holds, as charged to collection.
pub(crate) const SYMBOL_CELL_BYTES: usize = symbols::SYMBOL_CELL_SIZE;
pub(crate) const STRING_CELL_BYTES: usize = strings::STRING_CELL_SIZE;
#[cfg(test)]
pub(crate) use symbols::allocated_uninterned_symbols;
#[cfg(test)]
pub(crate) use symbols::mapped_symbol_cells;
pub(crate) use symbols::{
    LISPSYM_SIZE, LispFwd, LispsymContents, SymbolInterned, adopt_image_symbol_blocks,
    allocate_symbol, builtin_lisp_symbol, copy_lispsym_from_dump, free_symbols, header_forwards,
    header_kboard_offset, header_unforwarded, image_cell_words, image_header_forwards,
    image_header_forwards_to, image_header_interned, image_symbol_bytes, image_symbol_offset,
    init_lispsym, lispsym_base, lispsym_owner, lispsym_word_p, live_symbols, mark_lispsym_roots,
    set_lispsym_owner, sweep_symbols,
};
pub use vectors::{ClosureRef, VectorHeader, VectorRef, VectorTag, VectorlikeRef};
pub(crate) use vectors::{live_record_census, live_vector_census, sweep_vectors};

/// alloc.c's block geometry: the cells per block that its formulas give
/// with the C sizes (`BLOCK_ALIGN' 1 << 15 without unexec, `BLOCK_BYTES'
/// = BLOCK_ALIGN - sizeof (struct ablocks *), `MALLOC_SIZE_NEAR (1024)'
/// = 1016 under glibc's 16-byte alignment). Conses and floats have GNU's
/// 16-/8-byte payloads in 32 KiB blocks, each with one more bitmap than
/// GNU's mark bits: the allocation state.
const C_BLOCK_BYTES: usize = (1 << 15) - 8;
const CELL_SIZE: usize = std::mem::size_of::<ConsCell>();
/// The 16-byte conses after the block's metadata: two bitmaps of a bit
/// for each 16 bytes of the block (`CONS_BITMAP_WORDS'),
/// the mark and the allocation, which conservative scanning and checked
/// native decoding read.  A cell's bit is its slot's from the block's
/// address, so the marking and allocating paths take no offset; the bits
/// of the metadata's own slots are unused.  GNU's block has its mark bits alone (2,030
/// conses, CONS_BLOCK_SIZE); its free cell's car is `dead_object ()',
/// where this one's first word is the free-list link.  Ordinary reads
/// and stores never access the metadata.
pub(crate) const CELLS_PER_BLOCK: usize = ((1 << 15) - CONS_METADATA_BYTES) / CELL_SIZE;
/// Eight-byte float payloads and two bits per slot: the collection mark,
/// and allocation state for checked native-word decoding. GNU has one mark
/// bit; the allocation bit is this runtime's test of a free cell.
pub(crate) const FLOATS_PER_BLOCK: usize = ((C_BLOCK_BYTES - 8) * 8) / (8 * 8 + 2);
/// `SYMBOL_BLOCK_SIZE': (1020 - sizeof (struct symbol_block *)) /
/// sizeof (struct Lisp_Symbol), a 48-byte symbol.
pub(crate) const SYMBOLS_PER_BLOCK: usize = (1020 - 8) / 48;
/// The alignment of a symbol or string block, which the registry finds by
/// its start (alloc.c mallocs them): a cache line.
const BLOCK_ALIGN: usize = 64;

/// The bytes of a block of KIND: its cells.
fn block_bytes(kind: BlockKind) -> usize {
    match kind {
        BlockKind::Cons => std::mem::size_of::<ConsBlock>(),
        BlockKind::Float => std::mem::size_of::<FloatBlock>(),
        BlockKind::Symbol => SYMBOLS_PER_BLOCK * symbols::SYMBOL_CELL_SIZE,
        BlockKind::String => strings::STRINGS_PER_BLOCK * strings::STRING_CELL_SIZE,
        BlockKind::VectorBlock | BlockKind::LargeVector => {
            unreachable!("vector storage is allocated by its own module")
        }
    }
}

fn block_alignment(kind: BlockKind) -> usize {
    match kind {
        BlockKind::Cons => CONS_BLOCK_ALIGN,
        BlockKind::Float => FLOAT_BLOCK_ALIGN,
        _ => BLOCK_ALIGN,
    }
}

/// lisp.h's `ARRAY_MARK_FLAG' (PTRDIFF_MIN): "In a string or vector, the
/// sign bit of u.s.size is the gc mark bit", from the mark phase to the
/// object's sweep.  A vector in a block is marked in its block's bits.
pub(crate) const ARRAY_MARK_FLAG: usize = 1 << (usize::BITS - 1);

/// alloc.c's `mem_type' of a block: what its cells are.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub(crate) enum BlockKind {
    Cons,
    Float,
    /// alloc.c's `MEM_TYPE_VECTOR_BLOCK': small vectors carved by size.
    VectorBlock,
    /// alloc.c's `MEM_TYPE_VECTORLIKE': one large vector on its own.
    LargeVector,
    /// alloc.c's `MEM_TYPE_SYMBOL'.
    Symbol,
    /// alloc.c's MEM_TYPE_STRING.
    String,
}

const BLOCK_KINDS: usize = 6;
const _: () = assert!(BlockKind::String as usize == BLOCK_KINDS - 1);

/// Where a registered block's cells come from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum BlockOrigin {
    /// Allocated for the heap.
    Heap,
    /// Allocated while an image loaded (see `IMAGE_REGION_OPEN'): its
    /// objects are the image's rebuilt ones, swept but not counted.
    Image,
    /// The image's own bytes where the loader mapped them
    /// (`adopt_image_cons_blocks', `adopt_image_string_blocks',
    /// `vectors::adopt_image_vectors', `adopt_image_symbol_blocks'):
    /// pdumper's dump, which no sweep visits and nothing frees.
    Mapped,
}

/// The registered blocks.
struct BlockRegistry {
    /// Every block by start address, with its kind, for `mem_find'
    /// (alloc.c's mem tree, a red-black tree there; the map's lookup is
    /// the same order).
    all: BTreeMap<usize, BlockKind>,
    /// Each kind's blocks by start address, each with its origin.
    by_kind: [BTreeMap<usize, BlockOrigin>; BLOCK_KINDS],
}

static BLOCKS: Mutex<BlockRegistry> = Mutex::new(BlockRegistry {
    all: BTreeMap::new(),
    by_kind: [const { BTreeMap::new() }; BLOCK_KINDS],
});

/// alloc.c's `min_heap_address' and `max_heap_address': the lowest block
/// start and the highest block end registered, which `mem_find' tests
/// before it takes the registry's lock (most words a stack scan reads are
/// return addresses, stack addresses and small numbers). A block's
/// release leaves them as they are.
static HEAP_LOW: AtomicUsize = AtomicUsize::new(usize::MAX);
static HEAP_HIGH: AtomicUsize = AtomicUsize::new(0);

/// alloc.c's `mem_insert' of a block of KIND and BYTES at START.
fn register_block(start: usize, bytes: usize, kind: BlockKind) {
    let origin = if IMAGE_REGION_OPEN.load(Ordering::Relaxed) {
        BlockOrigin::Image
    } else {
        BlockOrigin::Heap
    };
    let mut blocks = BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    blocks.all.insert(start, kind);
    blocks.by_kind[kind as usize].insert(start, origin);
    drop(blocks);
    HEAP_LOW.fetch_min(start, Ordering::Relaxed);
    HEAP_HIGH.fetch_max(start + bytes, Ordering::Relaxed);
}

/// alloc.c's `mem_insert' of each of the image's mapped blocks of KIND, a
/// (start, bytes) each, under one lock: the registry's maps take them
/// built in order, where an insertion each walked them for its place.
pub(crate) fn register_image_blocks(kind: BlockKind, blocks: &[(usize, usize)]) {
    let Some(low) = blocks.iter().map(|&(start, _)| start).min() else {
        return;
    };
    let high = blocks
        .iter()
        .map(|&(start, bytes)| start + bytes)
        .max()
        .expect("a block");
    let mut registry = BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut all = blocks.iter().map(|&(start, _)| (start, kind)).collect();
    registry.all.append(&mut all);
    let mut by_kind = blocks
        .iter()
        .map(|&(start, _)| (start, BlockOrigin::Mapped))
        .collect();
    registry.by_kind[kind as usize].append(&mut by_kind);
    drop(registry);
    HEAP_LOW.fetch_min(low, Ordering::Relaxed);
    HEAP_HIGH.fetch_max(high, Ordering::Relaxed);
}

/// alloc.c's `mem_delete'.
fn unregister_block(start: usize) {
    let mut blocks = BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let removed = blocks.all.remove(&start);
    debug_assert!(removed.is_some());
    if let Some(kind) = removed {
        let origin = blocks.by_kind[kind as usize].remove(&start);
        debug_assert_ne!(
            origin,
            Some(BlockOrigin::Mapped),
            "a mapped block given back"
        );
    }
}

/// pdumper's mapped region, as this loader has it. GNU's sweeps never visit
/// dumped objects, gcstat never counts them (so `total_bytes_of_live_objects'
/// and the `garbage-collect' census are the heap's own objects), and their
/// storage is never reused. This loader maps the image's conses, strings,
/// symbols and vectors where the image holds them, and no sweep visits
/// those either (their marks are the dump's, see `dump'). It rebuilds its
/// other objects in ordinary blocks, and every block registered while an
/// image loads is an image block: the sweeps leave its objects out of the
/// census and its freed cells off the free lists. Dead objects there are
/// still cleaned, because they own host storage, and a block with nothing
/// live is still released.
static IMAGE_REGION_OPEN: AtomicBool = AtomicBool::new(false);

/// The image's rebuilt vectors (the ones in the blocks registered while
/// an image loads), for a sweep that need not read them: how many the
/// current mark phase has marked, raised as a mark first reaches one, and
/// how many the last sweep that read them left (`UNKNOWN' until one has
/// since an image load).  The mapped cells are not counted: no sweep reads
/// them.  Only a sweep frees an image cell and none is allocated outside a
/// load, so when the two agree every image cell that sweep left is marked
/// again: nothing in the image died, and the sweep passes its blocks by
/// unread, as GNU's sweeps never read its dump.
pub(crate) struct ImageCells {
    marked: AtomicUsize,
    live: AtomicUsize,
}

impl ImageCells {
    const UNKNOWN: usize = usize::MAX;

    pub(crate) const fn new() -> Self {
        Self {
            marked: AtomicUsize::new(0),
            live: AtomicUsize::new(Self::UNKNOWN),
        }
    }

    /// A mark reached an image cell not yet marked in this mark phase.
    #[inline(always)]
    pub(crate) fn note_marked(&self) {
        self.marked
            .store(self.marked.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    }

    /// True when every image cell the last reading sweep left is marked.
    fn unchanged(&self) -> bool {
        let live = self.live.load(Ordering::Relaxed);
        live != Self::UNKNOWN && self.marked.load(Ordering::Relaxed) == live
    }

    /// A sweep read every image cell and left LIVE of them (unknown while
    /// an image loads, as more are still to come).
    fn set_live(&self, live: usize) {
        let live = if IMAGE_REGION_OPEN.load(Ordering::Relaxed) {
            Self::UNKNOWN
        } else {
            live
        };
        self.live.store(live, Ordering::Relaxed);
    }
}

/// Clear the bitmap WORDS, writing only the words with a bit set (an
/// image block's marks are in its mapped pages).
fn clear_bits(words: &[Cell<usize>]) {
    for word in words {
        if word.get() != 0 {
            word.set(0);
        }
    }
}

/// A mark phase begins: no image vector is marked in it yet.
pub(crate) fn begin_image_marks() {
    DUMP.vectors.marked.store(0, Ordering::Relaxed);
}

/// True while an image loads: what is allocated now is the image's.
#[inline]
fn image_region_open() -> bool {
    IMAGE_REGION_OPEN.load(Ordering::Relaxed)
}

/// An image load in progress: blocks registered until this is dropped are
/// image blocks. Opening and closing both start every allocator on fresh
/// blocks, so no block holds both image objects and the heap's own.
pub(crate) struct ImageRegion(());

impl ImageRegion {
    pub(crate) fn open() -> Self {
        let was_open = IMAGE_REGION_OPEN.swap(true, Ordering::Relaxed);
        assert!(!was_open, "an image region is already open");
        abandon_allocation_frontiers();
        forget_image_live();
        Self(())
    }
}

impl Drop for ImageRegion {
    fn drop(&mut self) {
        abandon_allocation_frontiers();
        IMAGE_REGION_OPEN.store(false, Ordering::Relaxed);
        forget_image_live();
    }
}

/// The image's vectors change: the next sweep reads them all.
fn forget_image_live() {
    DUMP.vectors
        .live
        .store(ImageCells::UNKNOWN, Ordering::Relaxed);
}

/// Make the next allocation of every kind take a new block. The cells left
/// behind stay free and return to the free lists at the next sweep (or, in
/// an image block, stay unused); a symbol block's, which nothing has
/// written, are made free cells here.
fn abandon_allocation_frontiers() {
    FREE_LIST.set(std::ptr::null_mut());
    BUMP_NEXT.set(BUMP_END.get());
    FLOAT_FREE_LIST.set(std::ptr::null_mut());
    FLOAT_BUMP_NEXT.set(FLOAT_BUMP_END.get());
    symbols::abandon_allocation_frontier();
    strings::abandon_allocation_frontier();
    vectors::abandon_allocation_frontier();
}
/// gcstat's `total_conses' and `total_free_conses': raised by allocation
/// on any thread, set by the sweep (the heap is the process's).
static LIVE_CONSES: AtomicUsize = AtomicUsize::new(0);
static FREE_CONSES: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// alloc.c's `cons_free_list', and `cons_block' with `cons_block_index'
    /// as the bump region of the newest block: plain globals there, read
    /// and written without a lock by the thread that holds global_lock;
    /// here the cells of the OS thread that holds the runtime (see
    /// `Frontier'), reached as directly as a static.
    static FREE_LIST: Cell<*mut ConsCell> = const { Cell::new(std::ptr::null_mut()) };
    static BUMP_NEXT: Cell<usize> = const { Cell::new(0) };
    static BUMP_END: Cell<usize> = const { Cell::new(0) };
    /// alloc.c's `float_block', `float_free_list' and `float_block_index'.
    static FLOAT_FREE_LIST: Cell<*mut FloatCell> = const { Cell::new(std::ptr::null_mut()) };
    static FLOAT_BUMP_NEXT: Cell<usize> = const { Cell::new(0) };
    static FLOAT_BUMP_END: Cell<usize> = const { Cell::new(0) };
}

/// alloc.c's allocation frontier: the cons, float, symbol and string free
/// lists and the bump regions of their newest blocks, the current blocks
/// of small string data and the vector free lists.  GNU's are globals that
/// the thread holding global_lock reads and writes.  These are the
/// thread-local cells of the OS thread that holds the runtime: the runtime
/// keeps the frontier while no thread holds it, a thread that takes the
/// runtime is given it (`install'), and one that gives the runtime back
/// returns it (`take') before another thread can take the runtime.  A
/// thread without the runtime has empty cells, so its first allocation
/// reaches a new block's path (`new_block', `allocate_vector_block', a
/// large object's, the small string data's), which takes the runtime
/// before it reads any shared state.  The block that allocation then makes
/// is its own, and the bump region the thread was given is left, its cells
/// returned to the free lists at the next sweep (as
/// `abandon_allocation_frontiers' leaves one); the free lists it was given
/// are kept, and small string data goes in the newest block it was given
/// while that has room.
pub(crate) struct Frontier {
    conses: [usize; 3],
    floats: [usize; 3],
    symbols: symbols::Frontier,
    strings: strings::Frontier,
    vectors: vectors::Frontier,
}

impl Frontier {
    /// The frontier before the first block of any kind.
    pub(crate) const EMPTY: Self = Self {
        conses: [0; 3],
        floats: [0; 3],
        symbols: symbols::Frontier::EMPTY,
        strings: strings::Frontier::EMPTY,
        vectors: vectors::Frontier::EMPTY,
    };

    /// This OS thread's frontier, its cells left empty.
    pub(crate) fn take() -> Self {
        Self {
            conses: [
                FREE_LIST.replace(std::ptr::null_mut()) as usize,
                BUMP_NEXT.replace(0),
                BUMP_END.replace(0),
            ],
            floats: [
                FLOAT_FREE_LIST.replace(std::ptr::null_mut()) as usize,
                FLOAT_BUMP_NEXT.replace(0),
                FLOAT_BUMP_END.replace(0),
            ],
            symbols: symbols::Frontier::take(),
            strings: strings::Frontier::take(),
            vectors: vectors::Frontier::take(),
        }
    }

    /// Make this the frontier of this OS thread, whose cells are empty.
    pub(crate) fn install(self) {
        let [free, next, end] = self.conses;
        FREE_LIST.set(free as *mut ConsCell);
        BUMP_NEXT.set(next);
        BUMP_END.set(end);
        let [free, next, end] = self.floats;
        FLOAT_FREE_LIST.set(free as *mut FloatCell);
        FLOAT_BUMP_NEXT.set(next);
        FLOAT_BUMP_END.set(end);
        self.symbols.install();
        self.strings.install();
        self.vectors.install();
    }
}

/// What this OS thread's frontier points into: the cells it gives next of
/// every kind (each free list's head and each bump region's next cell)
/// and the current small string-data blocks; none for a thread without
/// the runtime.
#[cfg(test)]
pub(crate) fn frontier_addresses() -> Vec<usize> {
    let frontier = Frontier::take();
    let bump = |[free, next, end]: [usize; 3]| [free, if next < end { next } else { 0 }];
    let words = (bump(frontier.conses).into_iter())
        .chain(bump(frontier.floats))
        .chain(frontier.symbols.cells())
        .chain(frontier.strings.cells())
        .chain(frontier.vectors.cells().iter().copied())
        .filter(|&word| word != 0)
        .collect();
    frontier.install();
    words
}

/// The cell this OS thread's next cons is taken from, unless its frontier
/// has none (a thread without the runtime, or a full newest block).
#[cfg(test)]
pub(crate) fn next_cons_cell() -> Option<usize> {
    let head = FREE_LIST.get();
    if !head.is_null() {
        return Some(head as usize);
    }
    let next = BUMP_NEXT.get();
    (next < BUMP_END.get()).then_some(next)
}
/// gcstat's `total_floats' and `total_free_floats'.
static LIVE_FLOATS: AtomicUsize = AtomicUsize::new(0);
static FREE_FLOATS: AtomicUsize = AtomicUsize::new(0);
const FLOAT_CELL_SIZE: usize = std::mem::size_of::<FloatCell>();

/// lisp.h's `struct Lisp_Float': one double, also read directly by generated
/// code. Allocation and collection state belong to the containing block.
#[repr(C)]
pub struct FloatCell {
    value: f64,
}

const FLOAT_BLOCK_ALIGN: usize = 1 << 15;
const FLOAT_BITMAP_WORDS: usize = FLOATS_PER_BLOCK.div_ceil(usize::BITS as usize);

/// The marks start the block and the cells follow them.  The marks are
/// found from a cell's address by alignment, so the block's address is
/// computed on every allocation (and every checked read): ahead of the
/// cells, a copy of it that stays on the stack names no float, which the
/// conservative scan would otherwise keep (GNU's floats come first: outside
/// checking builds only its collector forms a block's address).
#[repr(C, align(32768))]
struct FloatBlock {
    marks: FloatMarks,
    cells: [std::mem::MaybeUninit<FloatCell>; FLOATS_PER_BLOCK],
}

/// The first float's offset in its block.
const FLOAT_CELLS: usize = std::mem::offset_of!(FloatBlock, cells);

/// The float cell INDEX of the block at START.
#[inline(always)]
fn float_cell(start: usize, index: usize) -> *mut FloatCell {
    (start + FLOAT_CELLS + index * FLOAT_CELL_SIZE) as *mut FloatCell
}

const _: () = {
    assert!(FLOAT_CELL_SIZE == 8);
    assert!(std::mem::size_of::<FloatBlock>() == FLOAT_BLOCK_ALIGN);
    assert!(std::mem::offset_of!(FloatBlock, marks) == 0);
    assert!(FLOAT_CELLS != 0);
};

/// alloc.c:float_block.gcmarkbits, with the cells' allocation bits: the
/// mark phase sets a reached float's mark bit and `sweep_floats' clears
/// every bit it reads, as alloc.c's does.  There is no allocation-state
/// load on an ordinary release-build float read.
#[repr(C)]
struct FloatMarks {
    allocated: [Cell<usize>; FLOAT_BITMAP_WORDS],
    marked: [Cell<usize>; FLOAT_BITMAP_WORDS],
}

impl FloatMarks {
    const fn new() -> Self {
        Self {
            allocated: [const { Cell::new(0) }; FLOAT_BITMAP_WORDS],
            marked: [const { Cell::new(0) }; FLOAT_BITMAP_WORDS],
        }
    }
}

pub(crate) struct FloatMark<'a> {
    block: &'a FloatMarks,
    index: usize,
}

/// The bit of a float block's last allocation word, past its last cell,
/// that says the block is one of the image's, mapped where the image's
/// cold section holds it: pdumper.c's dumped floats, which mark_object
/// never marks (pdumper_cold_object_p) and survives_gc_p counts live.
const DUMPED_FLOAT_BLOCK: usize = 1 << (usize::BITS - 1);
const _: () = assert!(FLOATS_PER_BLOCK < FLOAT_BITMAP_WORDS * usize::BITS as usize);

impl FloatMark<'_> {
    /// Whether the float is the image's (`DUMPED_FLOAT_BLOCK').
    #[inline(always)]
    fn dumped(&self) -> bool {
        self.block.allocated[FLOAT_BITMAP_WORDS - 1].get() & DUMPED_FLOAT_BLOCK != 0
    }

    #[inline(always)]
    fn bit(&self) -> (usize, usize) {
        (
            self.index / usize::BITS as usize,
            1 << (self.index % usize::BITS as usize),
        )
    }

    #[inline(always)]
    fn allocated(&self) -> bool {
        let (word, mask) = self.bit();
        self.block.allocated[word].get() & mask != 0
    }

    /// XFLOAT_MARKED_P, or a dumped float, which survives_gc_p counts live.
    #[inline]
    pub(crate) fn is_marked(&self) -> bool {
        let (word, mask) = self.bit();
        self.block.marked[word].get() & mask != 0 || self.dumped()
    }

    /// XMARK_FLOAT: true when the float was not yet marked.  A dumped float
    /// is not marked (mark_object's Lisp_Float arm), its block not written.
    pub(crate) fn mark(&self) -> bool {
        debug_assert!(self.allocated(), "marking a free float");
        if self.dumped() {
            return false;
        }
        let (word, mask) = self.bit();
        let old = self.block.marked[word].get();
        self.block.marked[word].set(old | mask);
        old & mask == 0
    }

    /// make_float's cell: allocated, and unmarked as the sweep left it.
    fn allocate(&self) {
        let (word, mask) = self.bit();
        debug_assert!(self.block.marked[word].get() & mask == 0);
        self.block.allocated[word].set(self.block.allocated[word].get() | mask);
    }
}

/// FLOAT_BLOCK/FLOAT_INDEX: derive the metadata by alignment and index,
/// without a hash table or a registry lookup.
///
/// # Safety
/// CELL is a slot of an allocated FloatBlock. It may be on its free list.
/// The caller must keep the block allocated for the returned borrow;
/// its metadata remains initialized until the entire block is released.
#[inline(always)]
unsafe fn float_mark<'a>(cell: *const FloatCell) -> FloatMark<'a> {
    let address = cell as usize;
    let base = address & !(FLOAT_BLOCK_ALIGN - 1);
    let index = (address - base - FLOAT_CELLS) / FLOAT_CELL_SIZE;
    debug_assert!(index < FLOATS_PER_BLOCK);
    // SAFETY: metadata is initialized before the block is registered, and
    // the caller keeps the block allocated for the returned borrow.
    let block = unsafe { &*std::ptr::addr_of!((*(base as *const FloatBlock)).marks) };
    FloatMark { block, index }
}

/// The image's floats, pdumper.c's dump_float's (cold, never marked):
/// float blocks the dumper writes whole and the loader maps where the
/// image's cold section holds them, each block's marks an allocation bit
/// for each of its floats and the dumped mark (`DUMPED_FLOAT_BLOCK'), its
/// cells the floats in order, the last block's unused cells zero.
pub(crate) const IMAGE_FLOAT_BLOCK_BYTES: usize = FLOAT_BLOCK_ALIGN;

/// The offset of the image's INDEXth float from its first float block.
pub(crate) fn image_float_offset(index: usize) -> usize {
    (index / FLOATS_PER_BLOCK) * FLOAT_BLOCK_ALIGN
        + FLOAT_CELLS
        + (index % FLOATS_PER_BLOCK) * FLOAT_CELL_SIZE
}

/// The index of the image's float whose cell is AT bytes from its first
/// float block, if AT is a cell's offset.
#[inline(always)]
pub(crate) fn image_float_index(at: usize) -> Option<usize> {
    let slot = (at % FLOAT_BLOCK_ALIGN).checked_sub(FLOAT_CELLS)?;
    (slot.is_multiple_of(FLOAT_CELL_SIZE) && slot / FLOAT_CELL_SIZE < FLOATS_PER_BLOCK)
        .then(|| (at / FLOAT_BLOCK_ALIGN) * FLOATS_PER_BLOCK + slot / FLOAT_CELL_SIZE)
}

/// The words of the marks of the image's float block that holds CELLS of
/// its floats, as the dumper writes them: allocation bits, then marks.
fn image_float_marks(cells: usize) -> [usize; 2 * FLOAT_BITMAP_WORDS] {
    let mut words = [0; 2 * FLOAT_BITMAP_WORDS];
    for (word, bits) in words[..FLOAT_BITMAP_WORDS].iter_mut().enumerate() {
        let first = word * usize::BITS as usize;
        *bits = match cells.saturating_sub(first) {
            0 => 0,
            rest if rest >= usize::BITS as usize => usize::MAX,
            rest => (1 << rest) - 1,
        };
    }
    words[FLOAT_BITMAP_WORDS - 1] |= DUMPED_FLOAT_BLOCK;
    words
}

/// The image's float blocks holding FLOATS (see `IMAGE_FLOAT_BLOCK_BYTES').
pub(crate) fn image_float_blocks(floats: &[f64]) -> Vec<u8> {
    let blocks = floats.len().div_ceil(FLOATS_PER_BLOCK);
    let mut bytes = vec![0_u8; blocks * FLOAT_BLOCK_ALIGN];
    for block in 0..blocks {
        let cells = (floats.len() - block * FLOATS_PER_BLOCK).min(FLOATS_PER_BLOCK);
        let base = block * FLOAT_BLOCK_ALIGN + std::mem::offset_of!(FloatBlock, marks);
        for (index, word) in image_float_marks(cells).into_iter().enumerate() {
            let at = base + index * std::mem::size_of::<usize>();
            bytes[at..at + std::mem::size_of::<usize>()].copy_from_slice(&word.to_le_bytes());
        }
    }
    for (index, float) in floats.iter().enumerate() {
        let at = image_float_offset(index);
        bytes[at..at + FLOAT_CELL_SIZE].copy_from_slice(&float.to_bits().to_le_bytes());
    }
    bytes
}

/// pdumper's mapped floats: the image's float blocks holding COUNT floats
/// at START become the allocator's, mapped where the image holds them --
/// never swept, never marked, and not written: the loader reads their
/// marks to check them as the dumper wrote them (`image_float_blocks').
///
/// # Safety
/// START is aligned to `FLOAT_BLOCK_ALIGN' and the blocks' bytes from it
/// are readable for the life of the process; no other block overlaps them.
pub(crate) unsafe fn adopt_image_float_blocks(
    start: *const u8,
    count: usize,
) -> Result<(), String> {
    let start = start as usize;
    assert!(
        start.is_multiple_of(FLOAT_BLOCK_ALIGN),
        "unaligned image floats"
    );
    let mut blocks = Vec::with_capacity(count.div_ceil(FLOATS_PER_BLOCK));
    for block in 0..count.div_ceil(FLOATS_PER_BLOCK) {
        let base = start + block * FLOAT_BLOCK_ALIGN;
        let cells = (count - block * FLOATS_PER_BLOCK).min(FLOATS_PER_BLOCK);
        // SAFETY: the caller's contract: the block's marks, read.
        let marks = unsafe {
            std::slice::from_raw_parts(
                std::ptr::addr_of!((*(base as *const FloatBlock)).marks).cast::<usize>(),
                2 * FLOAT_BITMAP_WORDS,
            )
        };
        if marks != image_float_marks(cells) {
            return Err(format!(
                "the image's float block at {base:#x} has other marks"
            ));
        }
        blocks.push((base, FLOAT_BLOCK_ALIGN));
    }
    register_image_blocks(BlockKind::Float, &blocks);
    Ok(())
}

/// `Lisp_Object' for a float: the cell's address, copied freely, valid
/// while the collector can reach the cell.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct FloatRef(NonNull<FloatCell>);

impl FloatRef {
    #[inline(always)]
    fn cell(&self) -> &FloatCell {
        // SAFETY: a `FloatRef' names an allocated cell (see `ConsRef').
        let cell = unsafe { self.0.as_ref() };
        debug_assert!(
            self.mark_bit().allocated(),
            "use of a float the collector freed"
        );
        cell
    }

    #[inline]
    pub fn get(&self) -> f64 {
        self.cell().value
    }

    /// The handle for a cell the allocator handed out (a value's word).
    ///
    /// # Safety
    /// CELL must be an allocated float cell.
    #[inline(always)]
    pub(crate) unsafe fn from_raw(cell: *mut FloatCell) -> Self {
        // SAFETY: the caller's contract.
        Self(unsafe { NonNull::new_unchecked(cell) })
    }

    pub(crate) fn identity_ptr(&self) -> usize {
        self.0.as_ptr() as usize
    }

    #[cfg(test)]
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }

    #[inline(always)]
    pub(crate) fn mark_bit(&self) -> FloatMark<'_> {
        // SAFETY: a reachable FloatRef keeps its containing block allocated.
        unsafe { float_mark(self.0.as_ptr()) }
    }
}

impl std::ops::Deref for FloatRef {
    type Target = f64;
    fn deref(&self) -> &f64 {
        &self.cell().value
    }
}

impl PartialEq for FloatRef {
    fn eq(&self, other: &Self) -> bool {
        self.get().to_bits() == other.get().to_bits()
    }
}

impl std::fmt::Debug for FloatRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.get(), f)
    }
}

impl std::fmt::Display for FloatRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.get(), f)
    }
}

impl From<f64> for FloatRef {
    fn from(value: f64) -> Self {
        crate::lisp::native_comp::note_lisp_allocation(8);
        allocate_float(value)
    }
}

struct FreeFloat {
    next: *mut FloatCell,
}

/// alloc.c:make_float: the free list's head, else the next cell of the
/// newest float block.
#[inline]
pub(crate) fn allocate_float(value: f64) -> FloatRef {
    let head = FLOAT_FREE_LIST.get();
    let slot = if head.is_null() {
        bump_float()
    } else {
        // SAFETY: a free cell's first word is the free-list link.
        let next = unsafe { (*head.cast::<FreeFloat>()).next };
        FLOAT_FREE_LIST.set(next);
        head
    };
    LIVE_FLOATS.store(LIVE_FLOATS.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    counters::tally(&counters::FLOATS_CONSED, 1);
    // SAFETY: SLOT is a free cell of a float block. Initialize its one word
    // and the block's allocation bit before publishing a handle.
    unsafe {
        std::ptr::write(slot, FloatCell { value });
        float_mark(slot).allocate();
        FloatRef(NonNull::new_unchecked(slot))
    }
}

fn bump_float() -> *mut FloatCell {
    let next = FLOAT_BUMP_NEXT.get();
    let end = FLOAT_BUMP_END.get();
    if next < end {
        FLOAT_BUMP_NEXT.set(next + FLOAT_CELL_SIZE);
        return next as *mut FloatCell;
    }
    let block = new_block(BlockKind::Float);
    let first = float_cell(block, 0);
    FLOAT_BUMP_NEXT.set(first as usize + FLOAT_CELL_SIZE);
    FLOAT_BUMP_END.set(float_cell(block, FLOATS_PER_BLOCK) as usize);
    first
}

/// alloc.c:sweep_floats, as `sweep_conses' below.
pub(crate) fn sweep_floats() -> usize {
    let bump_next = FLOAT_BUMP_NEXT.get();
    let bump_end = FLOAT_BUMP_END.get();
    let mut free_list: *mut FloatCell = std::ptr::null_mut();
    let mut num_free = 0usize;
    let mut num_used = 0usize;
    let mut released = Vec::new();
    for (start, image_block) in sweep_blocks_of(BlockKind::Float) {
        let lim = if bump_end == float_cell(start, FLOATS_PER_BLOCK) as usize {
            (bump_next - float_cell(start, 0) as usize) / FLOAT_CELL_SIZE
        } else {
            FLOATS_PER_BLOCK
        };
        let chain_before = free_list;
        let mut this_free = 0usize;
        // SAFETY: a registered float block's marks stay initialized until
        // the block is released.
        let marks = unsafe { &*std::ptr::addr_of!((*(start as *const FloatBlock)).marks) };
        // A bitmap word at a time: an unmarked cell holds no owned storage,
        // so its allocation bit is cleared (and, outside the image, it is
        // linked through its one word, in address order); the live cells
        // are unmarked (`XUNMARK_FLOAT').
        for word in 0..lim.div_ceil(usize::BITS as usize) {
            let first = word * usize::BITS as usize;
            let valid = if lim - first >= usize::BITS as usize {
                usize::MAX
            } else {
                (1usize << (lim - first)) - 1
            };
            let marked = marks.marked[word].get();
            if marked != 0 {
                marks.marked[word].set(0);
            }
            let live = marked & valid;
            let mut free = !live & valid;
            if free != 0 {
                marks.allocated[word].set(marks.allocated[word].get() & !free);
            }
            if !image_block {
                num_used += live.count_ones() as usize;
            }
            this_free += free.count_ones() as usize;
            if image_block {
                continue;
            }
            while free != 0 {
                let index = first + free.trailing_zeros() as usize;
                free &= free - 1;
                let cell = float_cell(start, index);
                // SAFETY: the cell is free; its one word is the free-list link.
                unsafe { (*cell.cast::<FreeFloat>()).next = free_list };
                free_list = cell;
            }
        }
        if image_block {
            if this_free == FLOATS_PER_BLOCK {
                released.push(start);
            }
        } else if this_free == FLOATS_PER_BLOCK && num_free > FLOATS_PER_BLOCK {
            free_list = chain_before;
            released.push(start);
        } else {
            num_free += this_free;
        }
    }
    FLOAT_FREE_LIST.set(free_list);
    for start in released {
        release_block(start, BlockKind::Float);
    }
    LIVE_FLOATS.store(num_used, Ordering::Relaxed);
    FREE_FLOATS.store(num_free, Ordering::Relaxed);
    num_used
}

pub(crate) fn live_floats() -> usize {
    // The books are the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    LIVE_FLOATS.load(Ordering::Relaxed)
}

/// A word the conservative scan resolved: the cell it names, by kind.
pub(crate) enum Found {
    Cons(*mut ConsCell),
    Float(*mut FloatCell),
    Vectorlike(*mut VectorHeader),
    Symbol(*mut SymbolCell),
    String(*mut strings::StringCell),
}

impl Found {
    /// The object's start.
    fn address(&self) -> usize {
        match *self {
            Found::Cons(cell) => cell as usize,
            Found::Float(cell) => cell as usize,
            Found::Vectorlike(header) => header as usize,
            Found::Symbol(cell) => cell as usize,
            Found::String(cell) => cell as usize,
        }
    }
}

thread_local! {
    /// The stacks of parked Lisp threads (coroutines suspended on this OS
    /// thread): base to saved stack pointer.
    static PARKED_STACKS: std::cell::RefCell<Vec<(usize, usize)>> = const { std::cell::RefCell::new(Vec::new()) };
    /// The regions of the stacks that resumed a coroutine and wait for it
    /// (alloc.c marks every thread's stack; here the driver's frames are
    /// another region of live words): stack pointer at the resume and the
    /// base of that stack.
    static DRIVER_REGIONS: std::cell::RefCell<Vec<(usize, usize)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Heap buffers of Lisp values that a Rust frame holds across a call
/// into Lisp (lisp.h's SAFE_ALLOCA_LISP, recorded on the specpdl so
/// `mark_specpdl' reaches it): the buffer's address and size in bytes,
/// scanned conservatively with the stacks.  The process's, as the
/// specpdl entries are reachable from any thread's collection (a
/// template's buffers registered on one thread, dropped on another).
struct HeapRoots {
    regions: Vec<Option<(usize, usize)>>,
    free_slots: Vec<usize>,
}

static HEAP_ROOTS: Mutex<HeapRoots> = Mutex::new(HeapRoots {
    regions: Vec::new(),
    free_slots: Vec::new(),
});

fn heap_roots() -> std::sync::MutexGuard<'static, HeapRoots> {
    HEAP_ROOTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A vector not yet registered (no buffer to scan).
const UNREGISTERED: usize = usize::MAX;

/// A vector of values (or of anything holding values) whose buffer the
/// collector scans while the vector lives: lisp.h's SAFE_ALLOCA_LISP.  A
/// `Vec' on the Rust heap is invisible to the stack scan, so a list of
/// forms read ahead of their evaluation, or the results a primitive
/// gathers between calls into Lisp, live here.  The buffer past the
/// length is kept zero (SAFE_ALLOCA_LISP's `memclear'; the specpdl is
/// marked up to `specpdl_ptr'), so the scan of the whole buffer reads
/// no word an earlier owner of the memory, or a popped element, left.
///
/// The buffer is written through cells (`cells', `set') or the vector's
/// own methods, and read through `Deref''s `&[T]'; there is no `&mut [T]'
/// to hold across a collection (see `cells').  The examples take the
/// vector as a parameter, since code outside the crate makes none; the
/// test `root_buffer_tests::cells_and_set_store_into_the_buffer' runs
/// the first one's stores:
///
/// ```
/// fn store(mut rooted: emaxx::lisp::RootedVec<i32>) {
///     rooted.cells()[0].set(4);
///     rooted.set(1, 5);
/// }
/// ```
///
/// ```compile_fail,E0596
/// fn store(mut rooted: emaxx::lisp::RootedVec<i32>) {
///     let slice: &mut [i32] = &mut rooted[..];
///     slice[0] = 4;
/// }
/// ```
///
/// ```compile_fail,E0596
/// fn bump(mut rooted: emaxx::lisp::RootedVec<i32>) {
///     for element in rooted.iter_mut() {
///         *element += 1;
///     }
/// }
/// ```
///
/// ```compile_fail,E0277
/// fn bump(mut rooted: emaxx::lisp::RootedVec<i32>) {
///     for element in &mut rooted {
///         *element += 1;
///     }
/// }
/// ```
///
/// Code outside the crate makes none: a vector made there would enter
/// its buffer in the registry every collection reads, on a thread that
/// holds no runtime.  One example a constructor, none of which compiles.
/// `new':
///
/// ```compile_fail,E0624
/// let _ = emaxx::lisp::RootedVec::<i32>::new();
/// ```
///
/// `with_capacity':
///
/// ```compile_fail,E0624
/// let _ = emaxx::lisp::RootedVec::<i32>::with_capacity(1);
/// ```
///
/// `from_vec':
///
/// ```compile_fail,E0624
/// let _ = emaxx::lisp::RootedVec::from_vec(vec![1]);
/// ```
///
/// `from_iterator':
///
/// ```compile_fail,E0624
/// let _ = emaxx::lisp::RootedVec::<i32>::from_iterator([1]);
/// ```
///
/// `Default':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::RootedVec<i32> as Default>::default();
/// ```
///
/// `From<Vec<T>>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::RootedVec<i32> as From<Vec<i32>>>::from(vec![1]);
/// ```
///
/// `FromIterator<T>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::RootedVec<i32> as FromIterator<i32>>::from_iter([1]);
/// ```
pub struct RootedVec<T> {
    inner: Vec<T>,
    slot: usize,
    /// The registered region (address, bytes): the registry is written
    /// only when the buffer moves or grows.
    region: (usize, usize),
}

impl<T> RootedVec<T> {
    /// An empty vector: no buffer, nothing registered.
    pub(crate) const fn new() -> Self {
        Self {
            inner: Vec::new(),
            slot: UNREGISTERED,
            region: (0, 0),
        }
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self::from_vec(Vec::with_capacity(capacity))
    }

    pub(crate) fn from_vec(inner: Vec<T>) -> Self {
        let mut rooted = Self {
            inner,
            slot: UNREGISTERED,
            region: (0, 0),
        };
        rooted.refresh();
        rooted
    }

    /// The values an iterator makes, each in the registered buffer as soon
    /// as it is made (`extend').
    pub(crate) fn from_iterator(iter: impl IntoIterator<Item = T>) -> Self {
        let mut rooted = Self::new();
        rooted.extend(iter);
        rooted
    }

    /// The registration follows the buffer (its whole capacity, scanned
    /// conservatively, so a push within it changes nothing); an empty
    /// vector without a buffer registers nothing (most environments stay
    /// empty).
    #[inline]
    fn refresh(&mut self) {
        if self.inner.capacity() == 0 {
            return;
        }
        let region = (
            self.inner.as_ptr() as usize,
            self.inner.capacity() * std::mem::size_of::<T>(),
        );
        if region != self.region {
            self.register(region);
        }
    }

    /// Zero the buffer past the length.
    #[inline]
    fn clear_spare(&mut self) {
        let len = self.inner.len();
        let spare = self.inner.capacity() - len;
        if spare != 0 {
            // SAFETY: the allocated buffer past the initialized elements,
            // which no element of a `Vec' occupies.
            unsafe {
                std::ptr::write_bytes(
                    self.inner.as_mut_ptr().add(len).cast::<u8>(),
                    0,
                    spare * std::mem::size_of::<T>(),
                );
            }
        }
    }

    #[inline(never)]
    fn register(&mut self, region: (usize, usize)) {
        self.clear_spare();
        self.record(region);
    }

    /// Enter REGION, the buffer whose spare room is zero, in the registry.
    /// Inlined into its two callers, `register' and `reserve's first
    /// buffer: outlined, a call of it cost each registration some 15
    /// instructions more (window-list).
    #[inline(always)]
    fn record(&mut self, region: (usize, usize)) {
        self.region = region;
        let mut roots = heap_roots();
        if self.slot == UNREGISTERED {
            self.slot = match roots.free_slots.pop() {
                Some(slot) => slot,
                None => {
                    roots.regions.push(None);
                    roots.regions.len() - 1
                }
            };
        }
        roots.regions[self.slot] = Some(region);
    }

    fn unregister(slot: usize) {
        if slot == UNREGISTERED {
            return;
        }
        let mut roots = heap_roots();
        roots.regions[slot] = None;
        roots.free_slots.push(slot);
    }

    /// The buffer as cells: the Lisp_Object array of SAFE_ALLOCA_LISP,
    /// which GNU's code writes through a pointer while it calls Lisp.  A
    /// holder that can run Lisp keeps these, never a `&mut [T]' or
    /// `&mut T': a call into Lisp can collect, and the collection reads
    /// the whole buffer through the address the registry holds, which
    /// both aliasing models (Stacked and Tree Borrows) count as a foreign
    /// read of any `&mut' to it, after which a store through that `&mut'
    /// is undefined.  The cells are made from the buffer's own pointer,
    /// the one whose address the registry holds, and not from a `&mut
    /// [T]': under Tree Borrows a shared reference to cells carries the
    /// tag it was made from, and a `&mut''s tag, once written, is frozen
    /// by the collection's read, after which the next store through the
    /// cells is undefined.  This takes `&mut self' so that no `&[T]' of
    /// `Deref' is live while the buffer is written through them.
    #[inline]
    pub fn cells(&mut self) -> &[Cell<T>] {
        let len = self.inner.len();
        // SAFETY: `Vec::as_mut_ptr' makes no reference to the buffer; its
        // pointer is non-null and aligned (dangling only when LEN is 0)
        // with LEN initialized elements behind it, and `Cell<T>' has
        // `T''s layout.  The cells borrow `self' mutably, so while they
        // live the buffer is neither moved nor freed, and no other
        // reference to it is made; the collector only reads it.
        unsafe { std::slice::from_raw_parts(self.inner.as_mut_ptr().cast::<Cell<T>>(), len) }
    }

    /// Store VALUE at INDEX, as `args[INDEX] = VALUE' stores into the
    /// SAFE_ALLOCA_LISP array.
    #[inline]
    pub fn set(&mut self, index: usize, value: T) {
        self.cells()[index].set(value);
    }

    pub fn push(&mut self, value: T) {
        // Within the capacity the buffer stays where it was registered.
        let len = self.inner.len();
        if len < self.inner.capacity() {
            // SAFETY: the slot at LEN is within the capacity just tested
            // (`Vec::push' would test it again).
            unsafe {
                self.inner.as_mut_ptr().add(len).write(value);
                self.inner.set_len(len + 1);
            }
            return;
        }
        self.inner.push(value);
        self.refresh();
    }

    /// Room for ADDITIONAL more elements, registered once. A first buffer
    /// is taken zeroed from the allocator, as SAFE_ALLOCA_LISP's xzalloc
    /// takes it: a large one comes as fresh zero pages instead of being
    /// cleared by a pass over it.
    pub fn reserve(&mut self, additional: usize) {
        if self.inner.capacity() == 0
            && additional != 0
            && std::mem::size_of::<T>() != 0
            && let Ok(layout) = std::alloc::Layout::array::<T>(additional)
        {
            // SAFETY: LAYOUT is nonzero. The buffer is the global
            // allocator's, with the layout a vector of ADDITIONAL elements
            // of T has, and holds no element yet (length 0).
            unsafe {
                let buffer = std::alloc::alloc_zeroed(layout);
                if buffer.is_null() {
                    std::alloc::handle_alloc_error(layout);
                }
                self.inner = Vec::from_raw_parts(buffer.cast::<T>(), 0, additional);
            }
            let region = (self.inner.as_ptr() as usize, layout.size());
            self.record(region);
            return;
        }
        self.inner.reserve(additional);
        self.refresh();
    }

    /// Push each of VALUES as it is made, room for as many as the
    /// iterator promises reserved first.  An iterator that runs Lisp,
    /// which can collect, finds the values it made before in the
    /// registered buffer, as GNU's C loop that gathers values between
    /// calls into Lisp keeps them where the collector scans them (its
    /// stack, or the SAFE_ALLOCA_LISP array it stores into); `Vec's
    /// own `extend' would grow an unregistered buffer while the
    /// registry still named the one it freed.
    pub fn extend(&mut self, values: impl IntoIterator<Item = T>) {
        let mut values = values.into_iter();
        let promised = values.size_hint().0;
        if promised > self.inner.capacity() - self.inner.len() {
            self.reserve(promised);
        }
        loop {
            // The room the registered buffer has, each value stored and
            // counted before the next is made.
            let buffer = self.inner.as_mut_ptr();
            let room = self.inner.capacity();
            let mut len = self.inner.len();
            while len < room {
                let Some(value) = values.next() else {
                    return;
                };
                // SAFETY: the slot at LEN is within the capacity and holds
                // no element; `Vec::as_mut_ptr's pointer stays valid across
                // `set_len', and nothing else moves the buffer meanwhile
                // (the iterator cannot reach this vector).
                unsafe {
                    buffer.add(len).write(value);
                    self.inner.set_len(len + 1);
                }
                len += 1;
            }
            // Past the room, `push' grows the buffer and registers it.
            let Some(value) = values.next() else {
                return;
            };
            self.push(value);
        }
    }

    pub fn pop(&mut self) -> Option<T> {
        let value = self.inner.pop()?;
        self.clear_popped(1);
        Some(value)
    }

    /// Zero the COUNT slots past the length that were just vacated.
    #[inline]
    fn clear_popped(&mut self, count: usize) {
        if self.slot == UNREGISTERED {
            return;
        }
        // SAFETY: slots inside the buffer past the initialized elements.
        unsafe {
            let start = self.inner.as_mut_ptr().add(self.inner.len()).cast::<u8>();
            // One slot, the usual pop, is cleared by stores of its constant
            // size; a size known only at run time is a `memset' call.
            if count == 1 {
                std::ptr::write_bytes(start, 0, std::mem::size_of::<T>());
            } else {
                std::ptr::write_bytes(start, 0, count * std::mem::size_of::<T>());
            }
        }
    }

    pub fn clear(&mut self) {
        let len = self.inner.len();
        self.inner.clear();
        self.clear_popped(len);
    }

    pub fn truncate(&mut self, len: usize) {
        let before = self.inner.len();
        self.inner.truncate(len);
        self.clear_popped(before - self.inner.len());
    }

    pub fn insert(&mut self, index: usize, value: T) {
        self.inner.insert(index, value);
        self.refresh();
    }

    pub fn remove(&mut self, index: usize) -> T {
        let value = self.inner.remove(index);
        self.clear_popped(1);
        value
    }

    /// The elements KEEP accepts, in their order.  KEEP sees a copy and
    /// the kept elements move through the cells, so no `&mut' to the
    /// buffer is live while it runs (see `cells').
    pub fn retain(&mut self, mut keep: impl FnMut(&T) -> bool)
    where
        T: Copy,
    {
        let cells = self.cells();
        let mut kept = 0;
        for cell in cells {
            let value = cell.get();
            if keep(&value) {
                cells[kept].set(value);
                kept += 1;
            }
        }
        self.truncate(kept);
    }

    pub fn reverse(&mut self) {
        self.inner.reverse();
    }

    pub fn rotate_left(&mut self, mid: usize) {
        self.inner.rotate_left(mid);
    }

    /// The drained elements, taken at once and kept rooted until consumed.
    /// The source slots they leave are zeroed before this returns.
    pub fn drain(&mut self, range: impl std::ops::RangeBounds<usize>) -> RootedIntoIter<T> {
        let before = self.inner.len();
        let drained = self.inner.drain(range).collect::<Vec<_>>();
        let drained = Self::from_vec(drained);
        self.clear_popped(before - self.inner.len());
        drained.into_iter()
    }

    /// The plain vector: no longer scanned.  For a value that is consumed
    /// at once, or whose elements are immediates.
    pub fn into_inner(mut self) -> Vec<T> {
        std::mem::take(&mut self.inner)
    }
}

impl<T: Clone> Clone for RootedVec<T> {
    fn clone(&self) -> Self {
        Self::from_vec(self.inner.clone())
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for RootedVec<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl<T: PartialEq> PartialEq for RootedVec<T> {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl<T: PartialEq> PartialEq<Vec<T>> for RootedVec<T> {
    fn eq(&self, other: &Vec<T>) -> bool {
        self.inner == *other
    }
}

impl<T> Drop for RootedVec<T> {
    fn drop(&mut self) {
        Self::unregister(self.slot);
    }
}

impl<T> std::ops::Deref for RootedVec<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.inner
    }
}

/// The remaining elements stay in the registered buffer. Consuming an
/// element clears its old bytes, like popping a RootedVec: a collection
/// cannot mistake a consumed value for a still-live buffer element.
pub struct RootedIntoIter<T> {
    buffer: RootedVec<T>,
    front: usize,
    back: usize,
}

impl<T> RootedIntoIter<T> {
    /// # Safety
    /// INDEX is an initialized element removed from the remaining range.
    unsafe fn take(&mut self, index: usize) -> T {
        // SAFETY: the Vec still owns the complete allocation, with its
        // length zero so it cannot drop moved elements. The iterator's
        // front/back indices own the initialized elements instead. Derive
        // one mutable raw pointer from the Vec, move out exactly once, and
        // clear that vacated storage without creating an aliased reference.
        unsafe {
            let slot = self.buffer.inner.as_mut_ptr().add(index);
            let value = slot.read();
            std::ptr::write_bytes(slot.cast::<u8>(), 0, std::mem::size_of::<T>());
            value
        }
    }
}

impl<T> Iterator for RootedIntoIter<T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        if self.front == self.back {
            return None;
        }
        let index = self.front;
        self.front += 1;
        // SAFETY: INDEX was the first remaining initialized element.
        Some(unsafe { self.take(index) })
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.back - self.front;
        (len, Some(len))
    }
}

impl<T> DoubleEndedIterator for RootedIntoIter<T> {
    fn next_back(&mut self) -> Option<T> {
        if self.front == self.back {
            return None;
        }
        self.back -= 1;
        // SAFETY: BACK was the last remaining initialized element.
        Some(unsafe { self.take(self.back) })
    }
}

impl<T> ExactSizeIterator for RootedIntoIter<T> {}
impl<T> std::iter::FusedIterator for RootedIntoIter<T> {}

impl<T> Drop for RootedIntoIter<T> {
    fn drop(&mut self) {
        if !std::mem::needs_drop::<T>() {
            return;
        }
        // As with Vec's owning iterator, one panicking destructor must not
        // skip the remaining destructors. The buffer stays registered until
        // this guard finishes, including any collection during a destructor.
        struct Remaining<'a, T>(&'a mut RootedIntoIter<T>);
        impl<T> Drop for Remaining<'_, T> {
            fn drop(&mut self) {
                for value in self.0.by_ref() {
                    drop(value);
                }
            }
        }
        let guard = Remaining(self);
        for value in guard.0.by_ref() {
            drop(value);
        }
    }
}

impl<T> IntoIterator for RootedVec<T> {
    type Item = T;
    type IntoIter = RootedIntoIter<T>;
    fn into_iter(mut self) -> RootedIntoIter<T> {
        let back = self.inner.len();
        // SAFETY: the owning iterator now manages every initialized
        // element. Its Drop releases them before the Vec frees the buffer.
        unsafe { self.inner.set_len(0) };
        RootedIntoIter {
            buffer: self,
            front: 0,
            back,
        }
    }
}

impl<'a, T> IntoIterator for &'a RootedVec<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> std::slice::Iter<'a, T> {
        self.inner.iter()
    }
}

#[cfg(test)]
mod root_buffer_tests {
    use super::RootedVec;
    use std::cell::RefCell;
    use std::rc::Rc;

    #[test]
    fn owning_iterator_drops_remaining_elements_and_unregisters_after_panic() {
        struct Probe {
            id: usize,
            drops: Rc<RefCell<Vec<usize>>>,
        }
        impl Drop for Probe {
            fn drop(&mut self) {
                self.drops.borrow_mut().push(self.id);
                assert_ne!(self.id, 1, "exercise a panicking element destructor");
            }
        }
        let drops = Rc::new(RefCell::new(Vec::new()));
        let roots = RootedVec::from_iterator((0..5).map(|id| Probe {
            id,
            drops: drops.clone(),
        }));
        let slot = roots.slot;
        let mut iter = roots.into_iter();
        drop(iter.next().expect("front"));
        drop(iter.next_back().expect("back"));
        assert_eq!(iter.len(), 3);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(iter)));
        assert!(panic.is_err());
        assert_eq!(&*drops.borrow(), &[0, 4, 1, 2, 3]);
        assert!(super::heap_roots().regions[slot].is_none());
    }

    #[test]
    fn owning_iterator_handles_empty_and_zero_sized_elements() {
        let mut empty = RootedVec::<()>::new().into_iter();
        assert_eq!(empty.next(), None);
        assert_eq!(empty.next_back(), None);
        let mut units = RootedVec::from_vec(vec![(); 3]).into_iter();
        assert_eq!(units.next(), Some(()));
        assert_eq!(units.next_back(), Some(()));
        assert_eq!(units.len(), 1);
        assert_eq!(units.next(), Some(()));
        assert_eq!(units.next_back(), None);
        assert_eq!(units.next(), None);
    }

    /// The stores of the first example in `RootedVec''s documentation,
    /// run: the example takes its vector as a parameter and nothing calls
    /// it, so its assertion is here.  The thread holds the runtime, so no
    /// other thread's collection reads the buffer while it is stored into.
    #[test]
    fn cells_and_set_store_into_the_buffer() {
        crate::lisp::runtime::ensure_held();
        let mut rooted = RootedVec::from_vec(vec![1, 2, 3]);
        rooted.cells()[0].set(4);
        rooted.set(1, 5);
        assert_eq!(rooted[..], [4, 5, 3]);
    }

    /// A collection while a `&mut RootedVec' is live, a protected argument
    /// of the frames that collect, the vector pushed to afterwards, past
    /// its capacity, so that its buffer moves and is registered again, and
    /// a second collection under the same borrow (aliasing-plan.md, A3).
    /// No word but the buffer's names the conses it holds: the collector's
    /// read of the buffer keeps them, and once the vector is dropped they
    /// are freed.
    #[test]
    fn a_collection_under_a_live_mut_rooted_vec_keeps_its_buffer_and_takes_pushes() {
        use crate::lisp::types::{Env, Kind, Value};
        const HIDE: usize = 0x5555_5555_5555_5555;

        #[inline(never)]
        fn push_conses(roots: &mut RootedVec<Value>, hidden: &mut Vec<usize>, count: usize) {
            for _ in 0..count {
                let value = Value::cons(Value::Integer(hidden.len() as i64), Value::Nil);
                hidden.push((value.word() & !7) ^ HIDE);
                roots.push(value);
            }
        }
        #[inline(never)]
        fn collect_then_push(
            roots: &mut RootedVec<Value>,
            hidden: &mut Vec<usize>,
            interpreter: &mut crate::lisp::eval::Interpreter,
            environment: &Env,
        ) {
            super::clobber_stack();
            crate::lisp::native_comp::begin_garbage_collection(interpreter, environment);
            let region = roots.region;
            let room = roots.inner.capacity() - roots.len();
            push_conses(roots, hidden, room + 1);
            assert_ne!(roots.region, region, "the push moved the buffer");
            super::clobber_stack();
            crate::lisp::native_comp::begin_garbage_collection(interpreter, environment);
        }
        #[inline(never)]
        fn is_live(hidden: usize) -> bool {
            // SAFETY: an address of the cons blocks, read as the scan reads.
            matches!(unsafe { super::mem_find(hidden ^ HIDE) },
                Some(super::Found::Cons(cell)) if cell as usize == hidden ^ HIDE)
        }
        #[inline(never)]
        fn check(roots: &RootedVec<Value>) {
            for (index, value) in roots.iter().enumerate() {
                let Kind::Cons(cell) = value.kind() else {
                    panic!("a cons in the buffer")
                };
                assert_eq!(cell.car.get(), Value::Integer(index as i64));
            }
        }
        let mut interpreter = crate::lisp::eval::Interpreter::new();
        let environment = Env::new();
        let mut roots = RootedVec::with_capacity(4);
        let mut hidden = Vec::new();
        push_conses(&mut roots, &mut hidden, 3);
        collect_then_push(&mut roots, &mut hidden, &mut interpreter, &environment);
        assert_eq!(roots.len(), 5);
        assert!(hidden.iter().all(|&address| is_live(address)));
        check(&roots);
        drop(roots);
        super::clobber_stack();
        crate::lisp::native_comp::begin_garbage_collection(&mut interpreter, &environment);
        assert!(
            hidden.iter().all(|&address| !is_live(address)),
            "the buffer was what kept the conses"
        );
    }

    /// `collect' into a RootedVec and its `extend', from iterators that
    /// collect midway: GNU's C loop that gathers values while it calls
    /// Lisp keeps them where the collector scans them (its stack, or the
    /// SAFE_ALLOCA_LISP array it stores into), so the values made before
    /// the collection are kept by the vector's buffer, which no other
    /// word names, and the vector holds every value intact.  One iterator
    /// knows its length, one (a filter's) does not, so that the buffer
    /// grows and moves while the values are made.
    #[test]
    fn values_an_iterator_makes_before_it_collects_are_kept_by_the_rooted_vec() {
        use crate::lisp::types::{Env, Kind, Value};
        const HIDE: usize = 0x5555_5555_5555_5555;
        const COUNT: i64 = 40;

        #[inline(never)]
        fn make(
            index: i64,
            hidden: &mut Vec<usize>,
            interpreter: &mut crate::lisp::eval::Interpreter,
            environment: &Env,
        ) -> Value {
            if index == COUNT / 2 {
                super::clobber_stack();
                crate::lisp::native_comp::begin_garbage_collection(interpreter, environment);
            }
            let value = Value::cons(Value::Integer(index), Value::Nil);
            hidden.push((value.word() & !7) ^ HIDE);
            value
        }
        #[inline(never)]
        fn collected(
            known_length: bool,
            hidden: &mut Vec<usize>,
            interpreter: &mut crate::lisp::eval::Interpreter,
            environment: &Env,
        ) -> RootedVec<Value> {
            if known_length {
                RootedVec::from_iterator(
                    (0..COUNT).map(|index| make(index, hidden, interpreter, environment)),
                )
            } else {
                RootedVec::from_iterator(
                    (0..COUNT)
                        .filter(|_| true)
                        .map(|index| make(index, hidden, interpreter, environment)),
                )
            }
        }
        #[inline(never)]
        fn extended(
            known_length: bool,
            hidden: &mut Vec<usize>,
            interpreter: &mut crate::lisp::eval::Interpreter,
            environment: &Env,
        ) -> RootedVec<Value> {
            let mut roots = RootedVec::with_capacity(2);
            roots.push(make(0, hidden, interpreter, environment));
            if known_length {
                roots.extend((1..COUNT).map(|index| make(index, hidden, interpreter, environment)));
            } else {
                roots.extend(
                    (1..COUNT)
                        .filter(|_| true)
                        .map(|index| make(index, hidden, interpreter, environment)),
                );
            }
            roots
        }
        #[inline(never)]
        fn is_live(hidden: usize) -> bool {
            // SAFETY: an address of the cons blocks, read as the scan reads.
            matches!(unsafe { super::mem_find(hidden ^ HIDE) },
                Some(super::Found::Cons(cell)) if cell as usize == hidden ^ HIDE)
        }
        #[inline(never)]
        fn check(roots: &RootedVec<Value>, hidden: &[usize]) {
            assert_eq!(roots.len(), COUNT as usize);
            assert!(
                hidden.iter().all(|&address| is_live(address)),
                "every value the iterator made is alive"
            );
            for (index, value) in roots.iter().enumerate() {
                let Kind::Cons(cell) = value.kind() else {
                    panic!("a cons in the buffer")
                };
                assert_eq!(cell.car.get(), Value::Integer(index as i64));
                assert_eq!((value.word() & !7) ^ HIDE, hidden[index]);
            }
        }
        let mut interpreter = crate::lisp::eval::Interpreter::new();
        let environment = Env::new();
        for known_length in [true, false] {
            let mut hidden = Vec::new();
            let roots = collected(known_length, &mut hidden, &mut interpreter, &environment);
            check(&roots, &hidden);
            drop(roots);
            let mut hidden = Vec::new();
            let roots = extended(known_length, &mut hidden, &mut interpreter, &environment);
            check(&roots, &hidden);
        }
    }
}

/// The interpreter states alive in the process, by the address of their
/// boxed state: a collection marks every one of them (they may share
/// objects, and a template interpreter built for the tests outlives the
/// clones that collect).
static LIVE_STATES: Mutex<Vec<usize>> = Mutex::new(Vec::new());

pub(crate) fn register_state(state: usize) {
    let mut states = LIVE_STATES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !states.contains(&state) {
        states.push(state);
    }
}

pub(crate) fn unregister_state(state: usize) {
    let mut states = LIVE_STATES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    states.retain(|&existing| existing != state);
}

pub(crate) fn live_states() -> Vec<usize> {
    LIVE_STATES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// `EMAXX_GC_STRESS': collect at every `maybe_gc', to find a reference
/// the collector cannot see.
pub(crate) fn stress_collections() -> bool {
    static STRESS: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *STRESS.get_or_init(|| std::env::var_os("EMAXX_GC_STRESS").is_some())
}

/// A coroutine parks: its stack from BASE down to SP holds live words
/// until it resumes.
pub(crate) fn note_parked_stack(base: usize, sp: usize) {
    PARKED_STACKS.with_borrow_mut(|stacks| {
        stacks.retain(|&(existing, _)| existing != base);
        stacks.push((base, sp));
    });
}

pub(crate) fn forget_parked_stack(base: usize) {
    PARKED_STACKS.with_borrow_mut(|stacks| stacks.retain(|&(existing, _)| existing != base));
}

pub(crate) fn push_driver_region(sp: usize, base: usize) {
    DRIVER_REGIONS.with_borrow_mut(|regions| regions.push((sp, base)));
}

pub(crate) fn pop_driver_region() {
    DRIVER_REGIONS.with_borrow_mut(|regions| {
        regions.pop();
    });
}

/// The base (highest address) of this OS thread's own stack.
#[cfg(target_os = "macos")]
pub(crate) fn os_stack_base() -> Option<usize> {
    // SAFETY: a query about the calling thread.
    let base = unsafe { libc::pthread_get_stackaddr_np(libc::pthread_self()) } as usize;
    (base != 0).then_some(base)
}

#[cfg(target_os = "linux")]
pub(crate) fn os_stack_base() -> Option<usize> {
    os_stack_range().map(|(_, end)| end)
}

/// This OS thread's own stack, its lowest address and its base.  GNU's
/// stack ends at a local of the thread's first frame (emacs.c:main's and
/// thread.c:run_thread's stack_bottom); a thread whose first frame is not
/// Emacs's ends where its stack does.  pthread_attr_getstack reports more:
/// glibc keeps a thread's descriptor (pthread_self) and its static TLS
/// blocks at the top of that block (allocatestack.c), the descriptor above
/// the blocks on x86-64 (TLS_TCB_AT_TP) and below them on aarch64
/// (TLS_DTV_AT_TP), so the stack ends below the lowest of them that lies in
/// the block.  The process's main thread keeps both off its stack, which
/// stays whole.
#[cfg(target_os = "linux")]
pub(crate) fn os_stack_range() -> Option<(usize, usize)> {
    // SAFETY: the pthread attribute calls on the calling thread, the
    // attribute object destroyed after the read.
    let (start, end) = unsafe {
        let mut attributes = std::mem::MaybeUninit::<libc::pthread_attr_t>::uninit();
        if libc::pthread_getattr_np(libc::pthread_self(), attributes.as_mut_ptr()) != 0 {
            return None;
        }
        let mut attributes = attributes.assume_init();
        let mut start = std::ptr::null_mut();
        let mut size = 0;
        let status = libc::pthread_attr_getstack(&attributes, &mut start, &mut size);
        libc::pthread_attr_destroy(&mut attributes);
        if status != 0 {
            return None;
        }
        (start as usize, start as usize + size)
    };
    // SAFETY: a query about the calling thread.
    let descriptor = unsafe { libc::pthread_self() } as usize;
    let mut range = (
        start,
        if descriptor > start && descriptor < end {
            descriptor
        } else {
            end
        },
    );
    /// Lower RANGE's base to a module's TLS block in this thread inside it.
    unsafe extern "C" fn below_tls_block(
        info: *mut libc::dl_phdr_info,
        _size: libc::size_t,
        range: *mut libc::c_void,
    ) -> libc::c_int {
        // SAFETY: dl_iterate_phdr's INFO for this call, and the RANGE
        // passed below.
        let (info, range) = unsafe { (&*info, &mut *range.cast::<(usize, usize)>()) };
        // dlpi_tls_data: the calling thread's block of the module, null
        // when it has none or none allocated yet.
        let block = info.dlpi_tls_data as usize;
        if block > range.0 && block < range.1 {
            range.1 = block;
        }
        0
    }
    // SAFETY: the callback reads each INFO only during its call, and RANGE
    // outlives the iteration.
    unsafe {
        libc::dl_iterate_phdr(
            Some(below_tls_block),
            std::ptr::from_mut(&mut range).cast::<libc::c_void>(),
        )
    };
    Some(range)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(crate) fn os_stack_base() -> Option<usize> {
    None
}

/// alloc.c:mark_stack and mark_threads: the running stack, the parked
/// coroutines' stacks and every live stack waiting on an alternate stack.
#[inline(never)]
pub(crate) fn mark_all_stacks(current_base: Option<usize>, mut mark: impl FnMut(Value)) {
    let base = current_base.or_else(os_stack_base);
    mark_stack(base, &mut mark);
    let parked = PARKED_STACKS.with_borrow(Clone::clone);
    for (base, sp) in parked {
        if base > sp {
            // SAFETY: a parked coroutine's stack stays mapped and unchanged
            // until it resumes, which cannot happen during a collection.
            unsafe { scan_words(sp, base, &mut mark) };
        }
    }
    let drivers = DRIVER_REGIONS.with_borrow(Clone::clone);
    for (sp, base) in drivers {
        if base > sp {
            // SAFETY: the driving stack's frames wait below the resume
            // call for the whole life of the coroutine's run.
            unsafe { scan_words(sp, base, &mut mark) };
        }
    }
    // SAFE_ALLOCA_LISP's buffers.
    let heap = heap_roots()
        .regions
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    for (address, bytes) in heap {
        if bytes != 0 {
            // SAFETY: a registered buffer is a live allocation of that size
            // (its owner refreshes the entry when the buffer moves).
            unsafe { scan_words(address, address + bytes, &mut mark) };
        }
    }
}

/// alloc.c:mark_threads marks the stack of every thread, those waiting
/// for the global lock included; `mark_all_stacks' scans the collecting OS
/// thread's.  A thread that gives the runtime up while BODY waits
/// (`runtime::release_while') enters its stacks in the heap-root registry
/// for that time: its own, from the registers spilled here to BASE (else
/// its OS stack's base), its parked coroutines' and the stacks driving
/// them.  BODY takes the runtime again before it returns.
#[cfg(test)]
#[inline(never)]
pub(crate) fn with_stacks_lent<R>(base: Option<usize>, body: impl FnOnce() -> R) -> R {
    struct Lent(Vec<usize>);
    impl Drop for Lent {
        fn drop(&mut self) {
            let mut roots = heap_roots();
            for &slot in &self.0 {
                roots.regions[slot] = None;
                roots.free_slots.push(slot);
            }
        }
    }
    let mut spill = [0usize; 16];
    spill_registers(&mut spill);
    let top = spill.as_ptr() as usize;
    let mut regions = Vec::new();
    if let Some(base) = base.or_else(os_stack_base).filter(|&base| base > top) {
        regions.push((top, base - top));
    }
    for (base, sp) in PARKED_STACKS.with_borrow(Clone::clone) {
        if base > sp {
            regions.push((sp, base - sp));
        }
    }
    for (sp, base) in DRIVER_REGIONS.with_borrow(Clone::clone) {
        if base > sp {
            regions.push((sp, base - sp));
        }
    }
    let lent = {
        let mut roots = heap_roots();
        Lent(
            regions
                .into_iter()
                .map(|region| {
                    let slot = roots.free_slots.pop().unwrap_or_else(|| {
                        roots.regions.push(None);
                        roots.regions.len() - 1
                    });
                    roots.regions[slot] = Some(region);
                    slot
                })
                .collect(),
        )
    };
    let result = body();
    drop(lent);
    std::hint::black_box(&spill);
    result
}

/// `Lisp_Object' for a cons: the cell's address, copied freely, valid
/// while the collector can reach the cell.
/// GNU's CONS_BLOCK/CONS_INDEX arithmetic: a cell's block is found by
/// alignment, and its allocation and marking there.
const CONS_BLOCK_ALIGN: usize = 1 << 15;
/// A bit for each cell-sized span of the block, metadata included: the
/// metadata then fits before the first cell.
const CONS_BITMAP_WORDS: usize = CONS_BLOCK_ALIGN / CELL_SIZE / usize::BITS as usize;
/// The metadata's bytes, to a cell's alignment: the two bitmaps.
const CONS_METADATA_BYTES: usize =
    (2 * CONS_BITMAP_WORDS * std::mem::size_of::<usize>()).next_multiple_of(CELL_SIZE);

/// The metadata starts the block and the cells follow it, as in
/// `FloatBlock': Fcons marks a new cell allocated through the block's
/// address, so a copy of that address left on the stack must name no cons.
#[repr(C, align(32768))]
struct ConsBlock {
    metadata: ConsMetadata,
    cells: ConsCells,
}

/// The cells, on a cell's alignment after the metadata.
#[repr(C, align(16))]
struct ConsCells([std::mem::MaybeUninit<ConsCell>; CELLS_PER_BLOCK]);

/// The first cell's offset in its block.
const CONS_CELLS: usize = std::mem::offset_of!(ConsBlock, cells);
/// The first cell's slot, of a cell's size from the block's address.
const CONS_FIRST_SLOT: usize = CONS_CELLS / CELL_SIZE;

/// The cell INDEX of the cons block at START.
#[inline(always)]
fn cons_cell(start: usize, index: usize) -> *mut ConsCell {
    (start + CONS_CELLS + index * CELL_SIZE) as *mut ConsCell
}

#[repr(C)]
struct ConsMetadata {
    /// A bit for each cell, by its slot from the block's address (the
    /// metadata's slots' bits unused).
    allocated: [Cell<usize>; CONS_BITMAP_WORDS],
    marked: [Cell<usize>; CONS_BITMAP_WORDS],
}

impl ConsMetadata {
    /// A new block's metadata, every cell free and unmarked: the bitmaps.
    ///
    /// # Safety
    /// METADATA is a new block's metadata, not yet in use.
    unsafe fn init(metadata: *mut Self) {
        // SAFETY: the caller's contract.
        unsafe {
            std::ptr::addr_of_mut!((*metadata).allocated)
                .write([const { Cell::new(0) }; CONS_BITMAP_WORDS]);
            std::ptr::addr_of_mut!((*metadata).marked)
                .write([const { Cell::new(0) }; CONS_BITMAP_WORDS]);
        }
    }
}

const _: () = {
    assert!(CELL_SIZE == 16);
    // The sweep frees a cell by its bits alone.
    assert!(!std::mem::needs_drop::<ConsCell>());
    assert!(std::mem::size_of::<ConsBlock>() == CONS_BLOCK_ALIGN);
    assert!(std::mem::offset_of!(ConsBlock, metadata) == 0);
    assert!(CONS_CELLS == CONS_METADATA_BYTES);
    assert!(std::mem::size_of::<ConsMetadata>() <= CONS_METADATA_BYTES);
    assert!(CONS_FIRST_SLOT + CELLS_PER_BLOCK <= CONS_BITMAP_WORDS * usize::BITS as usize);
    assert!(std::mem::offset_of!(ConsCell, car) == 0);
    assert!(std::mem::offset_of!(ConsCell, cdr) == std::mem::size_of::<Value>());
};

pub(crate) struct ConsMark<'a> {
    block: &'a ConsMetadata,
    /// The cell's slot from the block's address (`CONS_FIRST_SLOT' for
    /// the first cell).
    slot: usize,
    /// A mapped cell, whose mark is in the dump's mark_bits (`DUMP').
    dumped: bool,
}

impl ConsMark<'_> {
    #[inline]
    fn index(&self) -> usize {
        self.slot - CONS_FIRST_SLOT
    }

    #[inline(always)]
    fn bit(&self) -> (usize, usize) {
        (
            self.slot / usize::BITS as usize,
            1 << (self.slot % usize::BITS as usize),
        )
    }

    #[inline(always)]
    fn allocated(&self) -> bool {
        let (word, mask) = self.bit();
        self.block.allocated[word].get() & mask != 0
    }

    /// The cell's address.
    #[inline(always)]
    fn address(&self) -> usize {
        std::ptr::from_ref(self.block) as usize + self.slot * CELL_SIZE
    }

    #[inline]
    pub(crate) fn is_marked(&self) -> bool {
        if self.dumped {
            return self.allocated() && DUMP.is_marked(self.address());
        }
        self.allocated() && self.block.marked[self.bit().0].get() & self.bit().1 != 0
    }

    /// XMARK_CONS: true when the cons was not yet marked.
    pub(crate) fn mark(&self) -> bool {
        debug_assert!(self.allocated(), "marking a free cons");
        if self.dumped {
            return DUMP.mark(self.address());
        }
        let (word, mask) = self.bit();
        let old = self.block.marked[word].get();
        self.block.marked[word].set(old | mask);
        old & mask == 0
    }

    /// Fcons's cell: allocated, and unmarked as the sweep left it.
    #[inline(always)]
    fn allocate(&self) {
        let (word, mask) = self.bit();
        debug_assert!(self.index() < CELLS_PER_BLOCK);
        debug_assert!(self.block.marked[word].get() & mask == 0);
        // SAFETY: `cons_mark' made this mark for a payload slot: its index
        // is below CELLS_PER_BLOCK, and its word below CONS_BITMAP_WORDS.
        let allocated = unsafe { self.block.allocated.get_unchecked(word) };
        allocated.set(allocated.get() | mask);
    }

    /// `allocate' for this cell and the COUNT - 1 after it in its block,
    /// a bitmap word at a time.
    fn allocate_run(&self, count: usize) {
        debug_assert!(self.index() + count <= CELLS_PER_BLOCK);
        let bits = usize::BITS as usize;
        let mut slot = self.slot;
        let end = slot + count;
        while slot < end {
            let word = slot / bits;
            let first = slot % bits;
            let last = (end - (slot - first)).min(bits);
            let mask = (usize::MAX >> (bits - (last - first))) << first;
            let allocated = &self.block.allocated[word];
            allocated.set(allocated.get() | mask);
            slot += last - first;
        }
    }
}

/// # Safety
/// CELL is a slot in a still-allocated ConsBlock. Its metadata stays
/// initialized until the whole block is released. No registry lookup is
/// needed for the mark of a reached cons or for an allocation from a block.
#[inline(always)]
unsafe fn cons_mark<'a>(cell: *const ConsCell) -> ConsMark<'a> {
    let address = cell as usize;
    let base = address & !(CONS_BLOCK_ALIGN - 1);
    // BASE is ADDRESS with its low bits cleared.
    let slot = address.wrapping_sub(base) / CELL_SIZE;
    debug_assert!((CONS_FIRST_SLOT..CONS_FIRST_SLOT + CELLS_PER_BLOCK).contains(&slot));
    let block = unsafe { &*std::ptr::addr_of!((*(base as *const ConsBlock)).metadata) };
    ConsMark {
        block,
        slot,
        dumped: false,
    }
}

/// The bit of a cons block's first allocation word, below its first cell
/// (the metadata's own slot), that says the block is one of the image's
/// mapped ones, whose cells are marked in the dump's mark_bits.
const DUMPED_CONS_BLOCK: usize = 1;
const _: () = assert!(CONS_FIRST_SLOT > 0);

/// `cons_mark' for the collector, whose mark of a mapped cell is in the
/// dump's mark_bits (pdumper_object_p, then pdumper_set_marked).
///
/// # Safety
/// As `cons_mark'.
#[inline(always)]
unsafe fn cons_mark_for_collection<'a>(cell: *const ConsCell) -> ConsMark<'a> {
    // SAFETY: the caller's contract.
    let mut mark = unsafe { cons_mark(cell) };
    mark.dumped = mark.block.allocated[0].get() & DUMPED_CONS_BLOCK != 0;
    mark
}

#[repr(transparent)]
pub struct ConsRef(NonNull<ConsCell>);

impl Clone for ConsRef {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl Copy for ConsRef {}

impl ConsRef {
    #[inline(always)]
    pub(crate) fn as_ptr(&self) -> *const ConsCell {
        self.0.as_ptr()
    }

    #[inline(always)]
    pub(crate) fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.0 == b.0
    }

    /// The handle for a cell the allocator handed out (the loader's and
    /// the native runtime's cells included).
    ///
    /// # Safety
    /// CELL must be a cell of a cons block that is allocated.
    pub(crate) unsafe fn from_raw(cell: *const ConsCell) -> Self {
        // SAFETY: the caller's contract.
        Self(unsafe { NonNull::new_unchecked(cell.cast_mut()) })
    }

    #[inline(always)]
    pub(crate) fn mark_bit(&self) -> ConsMark<'_> {
        // SAFETY: this reached handle keeps its containing block allocated.
        unsafe { cons_mark_for_collection(self.0.as_ptr()) }
    }
}

impl std::ops::Deref for ConsRef {
    type Target = ConsCell;
    #[inline(always)]
    fn deref(&self) -> &ConsCell {
        // SAFETY: a `ConsRef' is only made for an allocated cell, and the
        // collector frees a cell only when nothing reaches it (the stack
        // and registers scanned conservatively).
        let cell = unsafe { self.0.as_ref() };
        // GC_CHECK_MARKED_OBJECTS' spirit: a reference the collector could
        // not see is caught at its first use, in a checked build.
        debug_assert!(
            self.mark_bit().allocated(),
            "use of a cons the collector freed"
        );
        cell
    }
}

impl std::fmt::Debug for ConsRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl PartialEq for ConsRef {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for ConsRef {}

impl std::hash::Hash for ConsRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self.0.as_ptr() as usize).hash(state);
    }
}

struct FreeCell {
    next: *mut ConsCell,
}

/// alloc.c:Fcons's storage: the next free cell, or a cell of a new block.
#[inline]
pub(crate) fn allocate_cons(cell: ConsCell) -> ConsRef {
    // alloc.c:Fcons: the free list's head, else the next cell of the
    // newest block.
    let head = FREE_LIST.get();
    let slot = if head.is_null() {
        let next = BUMP_NEXT.get();
        if next >= BUMP_END.get() {
            return allocate_cons_in_new_block(cell);
        }
        BUMP_NEXT.set(next + CELL_SIZE);
        next as *mut ConsCell
    } else {
        // SAFETY: a free cell's first word is the free-list link.
        let next = unsafe { (*head.cast::<FreeCell>()).next };
        FREE_LIST.set(next);
        head
    };
    // SAFETY: SLOT is a free cell of a block.
    unsafe { fill_cons(slot, cell) }
}

/// The image's conses are this allocator's cons blocks, written whole by
/// the dumper and used where the loader maps them, as pdumper.c's dump
/// holds its objects in their runtime form: a block of `CONS_BLOCK_BYTES',
/// its metadata first and its `CELLS_PER_BLOCK' cells from
/// `CONS_BLOCK_CELLS', the image's conses numbered in that order.
pub(crate) const CONS_BLOCK_BYTES: usize = CONS_BLOCK_ALIGN;
pub(crate) const CONS_BLOCK_CELLS: usize = CONS_CELLS;

/// The offset of image cons INDEX from the start of the image's blocks.
pub(crate) const fn image_cons_offset(index: usize) -> usize {
    (index / CELLS_PER_BLOCK) * CONS_BLOCK_BYTES
        + CONS_CELLS
        + (index % CELLS_PER_BLOCK) * CELL_SIZE
}

/// The bytes the image's blocks of COUNT conses take.
pub(crate) const fn image_cons_bytes(count: usize) -> usize {
    count.div_ceil(CELLS_PER_BLOCK) * CONS_BLOCK_BYTES
}

/// pdumper's mapped conses: the COUNT cells of the image's blocks at
/// START become allocated cells of image blocks, as the dump's objects
/// are the heap's once it is mapped (nothing is allocated or counted for
/// them, and the collector never frees their storage).  The cells keep
/// the words the image gave them, for the loader to relocate in place.
///
/// # Safety
/// START is aligned to `CONS_BLOCK_BYTES' and the `image_cons_bytes'
/// bytes from it are writable for the life of the process, the blocks'
/// metadata zero, and no other block overlaps them.
pub(crate) unsafe fn adopt_image_cons_blocks(start: *mut u8, count: usize) {
    let start = start as usize;
    assert!(
        start.is_multiple_of(CONS_BLOCK_ALIGN),
        "unaligned image conses"
    );
    let mut blocks = Vec::with_capacity(count.div_ceil(CELLS_PER_BLOCK));
    for block in 0..count.div_ceil(CELLS_PER_BLOCK) {
        let base = start + block * CONS_BLOCK_BYTES;
        let cells = (count - block * CELLS_PER_BLOCK).min(CELLS_PER_BLOCK);
        // SAFETY: the caller's contract: a block's storage whose metadata
        // nothing reads yet; its first CELLS cells are written, the rest
        // stay free.
        unsafe {
            ConsMetadata::init(std::ptr::addr_of_mut!((*(base as *mut ConsBlock)).metadata));
            let first = cons_mark(cons_cell(base, 0));
            first.allocate_run(cells);
            first.block.allocated[0].set(first.block.allocated[0].get() | DUMPED_CONS_BLOCK);
        }
        blocks.push((base, CONS_BLOCK_BYTES));
    }
    register_image_blocks(BlockKind::Cons, &blocks);
}

/// Fcons's `cons_block_index == CONS_BLOCK_SIZE' arm.  Out of line, and
/// reached by a tail call, so the allocation path needs no frame.
#[cold]
#[inline(never)]
fn allocate_cons_in_new_block(cell: ConsCell) -> ConsRef {
    let block = new_block(BlockKind::Cons);
    let first = cons_cell(block, 0);
    BUMP_NEXT.set(first as usize + CELL_SIZE);
    BUMP_END.set(cons_cell(block, CELLS_PER_BLOCK) as usize);
    // SAFETY: the new block's first cell is free.
    unsafe { fill_cons(first, cell) }
}

/// # Safety
/// SLOT is an uninitialized (free) cell of a block, just taken from the
/// free list or the bump region.
#[inline(always)]
unsafe fn fill_cons(slot: *mut ConsCell, cell: ConsCell) -> ConsRef {
    LIVE_CONSES.store(LIVE_CONSES.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    counters::tally(&counters::CONS_CELLS_CONSED, 1);
    // SAFETY: the caller's contract; every field is written before a
    // handle is made.
    unsafe {
        std::ptr::write(slot, cell);
        // Its mark bit is clear, as the last sweep left every cell's: a
        // collection conses nothing between its mark and its sweep, as
        // alloc.c's does not (`collect_below_stack_top' checks it).
        cons_mark(slot).allocate();
        ConsRef(NonNull::new_unchecked(slot))
    }
}

/// alloc.c's `lisp_align_free' of a block every cell of which is free
/// (the sweep found nothing live in it).
fn release_block(start: usize, kind: BlockKind) {
    unregister_block(start);
    // SAFETY: a block `new_block' allocated of this kind, unregistered
    // above; every cell is free (nothing reaches it).
    unsafe { arena::release_block(start as *mut u8, block_bytes(kind), block_alignment(kind)) };
}

/// alloc.c's `lisp_align_malloc' of a block of KIND: every cell free.
fn new_block(kind: BlockKind) -> usize {
    // A thread without the runtime has an empty frontier, so it reaches
    // here at its first allocation (see `Frontier').
    crate::lisp::runtime::ensure_held();
    let block = arena::allocate_block(block_bytes(kind), block_alignment(kind));
    assert!(!block.is_null(), "out of memory for a block");
    let start = block as usize;
    match kind {
        BlockKind::Cons => {
            // SAFETY: fresh aligned storage; no payload slot is allocated.
            unsafe {
                ConsMetadata::init(std::ptr::addr_of_mut!(
                    (*(block.cast::<ConsBlock>())).metadata
                ))
            };
        }
        BlockKind::Float => {
            // SAFETY: a fresh aligned FloatBlock allocation. The cells stay
            // uninitialized; zero allocation bits reject every unused slot.
            unsafe {
                std::ptr::addr_of_mut!((*(block.cast::<FloatBlock>())).marks)
                    .write(FloatMarks::new())
            };
        }
        // alloc.c writes nothing in a new symbol_block: the cells no
        // symbol was made in are told by symbol_block_index
        // (`symbols::live_symbol_holding').
        BlockKind::Symbol => {}
        BlockKind::String => {
            // SAFETY: the block just allocated.
            unsafe { strings::init_block(start) };
        }
        BlockKind::VectorBlock | BlockKind::LargeVector => {
            unreachable!("vectors have their own blocks (alloc/vectors.rs)")
        }
    }
    register_block(start, block_bytes(kind), kind);
    start
}

/// alloc.c:live_cons_holding: the allocated cell containing ADDRESS, or
/// None when ADDRESS is not inside a live cell of a cons block.
///
/// # Safety
/// The blocks registry is read under its lock; the cell's mark word is
/// readable in every state.
pub(crate) unsafe fn mem_find(address: usize) -> Option<Found> {
    // SAFETY: the caller's contract; the registry is locked for the
    // lookup alone.
    unsafe {
        mem_find_with(address, |address| {
            BLOCKS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .all
                .range(..=address)
                .next_back()
                .map(|(&start, &kind)| (start, kind))
        })
    }
}

/// `mem_find', with LOOKUP naming the registered block at or below an
/// address inside the heap's bounds.
///
/// # Safety
/// As `mem_find'.
#[inline(always)]
unsafe fn mem_find_with(
    address: usize,
    lookup: impl FnOnce(usize) -> Option<(usize, BlockKind)>,
) -> Option<Found> {
    if let Some(vector) = vectors::zero_vector_at(address) {
        return Some(Found::Vectorlike(vector));
    }
    if let Some(string) = strings::empty_string_at(address) {
        return Some(Found::String(string));
    }
    if address < HEAP_LOW.load(Ordering::Relaxed) || address >= HEAP_HIGH.load(Ordering::Relaxed) {
        return None;
    }
    let (start, kind) = lookup(address)?;
    let offset = address.checked_sub(start)?;
    // SAFETY: the caller's contract: START is a registered block of KIND.
    let found = unsafe { mem_find_in_block(start, offset, kind) }?;
    // pdumper_find_object_type_impl: a mapped object is one only if the
    // last collection marked it, so one that died is not reached again.
    let object = found.address();
    if DUMP.contains(object) && !DUMP.marked_last(object) {
        return None;
    }
    Some(found)
}

/// `mem_find_with' in the block of KIND at START: the allocated object at
/// OFFSET into it.
#[inline(always)]
unsafe fn mem_find_in_block(start: usize, offset: usize, kind: BlockKind) -> Option<Found> {
    let address = start + offset;
    match kind {
        BlockKind::Cons => {
            let index = offset.checked_sub(CONS_CELLS)? / CELL_SIZE;
            if index >= CELLS_PER_BLOCK {
                return None;
            }
            let cell = cons_cell(start, index);
            // SAFETY: inside a registered block.
            let mark = unsafe { cons_mark(cell) };
            mark.allocated().then_some(Found::Cons(cell))
        }
        BlockKind::Float => {
            let index = offset.checked_sub(FLOAT_CELLS)? / FLOAT_CELL_SIZE;
            if index >= FLOATS_PER_BLOCK {
                return None;
            }
            let cell = float_cell(start, index);
            // SAFETY: inside a registered float block.
            let mark = unsafe { float_mark(cell) };
            mark.allocated().then_some(Found::Float(cell))
        }
        BlockKind::VectorBlock => {
            vectors::live_small_vector_holding(start, address).map(Found::Vectorlike)
        }
        BlockKind::LargeVector => {
            vectors::live_large_vector_holding(start, address).map(Found::Vectorlike)
        }
        // SAFETY: a registered symbol block.
        BlockKind::Symbol => {
            unsafe { symbols::live_symbol_holding(start, address) }.map(Found::Symbol)
        }
        BlockKind::String => {
            // SAFETY: a registered string block.
            unsafe { strings::live_string_holding(start, address) }.map(Found::String)
        }
    }
}

/// `mem_find' for a cons cell's address (a weak reference, a native view).
///
/// # Safety
/// As `mem_find'.
pub(crate) unsafe fn mem_find_cons(address: usize) -> Option<*mut ConsCell> {
    match unsafe { mem_find(address) } {
        Some(Found::Cons(cell)) => Some(cell),
        _ => None,
    }
}

/// For tests: whether an allocated cell starts at ADDRESS.  A holder that
/// keeps a cell's address across a collection without keeping the cell
/// (a witness hidden from the conservative scan) learns whether the
/// collection freed it; that the cell there is still the same allocation
/// it knows only if no cons was allocated there since, which a witness
/// alone in its block (`cons_alone_in_new_block') and checked before the
/// next cons is allocated makes so.
#[cfg(test)]
pub(crate) fn cons_allocated_at(address: usize) -> bool {
    // The blocks are the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    // SAFETY: `mem_find' reads nothing it does not find in a block.
    unsafe { mem_find_cons(address) }.is_some_and(|cell| cell as usize == address)
}

/// For tests: whether ADDRESS is in one of the image's mapped cons blocks.
#[cfg(test)]
pub(crate) fn cons_is_mapped(address: usize) -> bool {
    crate::lisp::runtime::ensure_held();
    let start = address & !(CONS_BLOCK_ALIGN - 1);
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[BlockKind::Cons as usize]
        .get(&start)
        == Some(&BlockOrigin::Mapped)
}

/// For tests: whether ADDRESS is in a symbol block an image's load
/// allocated, one of its rebuilt blocks: neither mapped nor the heap's own.
#[cfg(test)]
pub(crate) fn symbol_is_rebuilt(address: usize) -> bool {
    crate::lisp::runtime::ensure_held();
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[BlockKind::Symbol as usize]
        .range(..=address)
        .next_back()
        .is_some_and(|(&start, &origin)| {
            address < start + block_bytes(BlockKind::Symbol) && origin == BlockOrigin::Image
        })
}

/// For tests: whether every mark bit of the cons, float and vector blocks
/// is clear, no large vector's header and no string's size word carries
/// ARRAY_MARK_FLAG and no symbol's gcmarkbit is set, as a collection's
/// sweeps leave them.
#[cfg(test)]
pub(crate) fn every_mark_bit_clear() -> bool {
    // The blocks are the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    let clear = |words: &[Cell<usize>]| words.iter().all(|word| word.get() == 0);
    blocks_of(BlockKind::Cons).into_iter().all(|start| {
        // SAFETY: a registered cons block's metadata.
        clear(&unsafe { &*std::ptr::addr_of!((*(start as *const ConsBlock)).metadata) }.marked)
    }) && blocks_of(BlockKind::Float).into_iter().all(|start| {
        // SAFETY: a registered float block's marks.
        clear(&unsafe { &*std::ptr::addr_of!((*(start as *const FloatBlock)).marks) }.marked)
    }) && vectors::every_mark_bit_clear()
        && symbols::every_mark_bit_clear()
        && strings::every_mark_bit_clear()
}

/// For tests: whether ADDRESS is in a string block an image's load
/// allocated, one of its rebuilt blocks: neither mapped nor the heap's own.
#[cfg(test)]
pub(crate) fn string_is_rebuilt(address: usize) -> bool {
    crate::lisp::runtime::ensure_held();
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[BlockKind::String as usize]
        .range(..=address)
        .next_back()
        .is_some_and(|(&start, &origin)| {
            address < start + block_bytes(BlockKind::String) && origin == BlockOrigin::Image
        })
}

/// For tests: a cons alone in a new block, with no other cons in its block
/// until the next sweep (`cons_allocated_at').
#[cfg(test)]
pub(crate) fn cons_alone_in_new_block(car: Value, cdr: Value) -> Value {
    abandon_cons_frontier();
    let cons = Value::cons(car, cdr);
    abandon_cons_frontier();
    cons
}

/// For tests: the next cons is allocated from a new block (the free cells
/// left behind return to the free list at the next sweep).
#[cfg(test)]
pub(crate) fn abandon_cons_frontier() {
    FREE_LIST.set(std::ptr::null_mut());
    BUMP_NEXT.set(BUMP_END.get());
}

/// The blocks of KIND.
fn blocks_of(kind: BlockKind) -> Vec<usize> {
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[kind as usize]
        .keys()
        .copied()
        .collect()
}

/// The blocks of KIND for a sweep, each with whether it is an image block:
/// the mapped ones are not on the list, as no sweep of alloc.c's visits a
/// dumped object.
fn sweep_blocks_of(kind: BlockKind) -> Vec<(usize, bool)> {
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[kind as usize]
        .iter()
        .filter(|&(_, &origin)| origin != BlockOrigin::Mapped)
        .map(|(&start, &origin)| (start, origin == BlockOrigin::Image))
        .collect()
}

/// The mapped blocks of KIND.
fn mapped_blocks_of(kind: BlockKind) -> Vec<usize> {
    BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .by_kind[kind as usize]
        .iter()
        .filter(|&(_, &origin)| origin == BlockOrigin::Mapped)
        .map(|(&start, _)| start)
        .collect()
}

/// pdumper.c:pdumper_clear_marks, the last step of gc_sweep: the mapped
/// objects' marks, which no sweep reads, become the last ones the
/// conservative scan reads, and the next collection's start clear (see
/// `dump').
pub(crate) fn clear_dump_marks() {
    DUMP.clear_marks();
}

/// The cons blocks, for the sweep and the checks.
fn all_blocks() -> Vec<usize> {
    blocks_of(BlockKind::Cons)
}

/// alloc.c:sweep_conses: every cell not marked is dropped and
/// put on the free list, which is rebuilt from every free cell as GNU's
/// is (`cons_free_list = 0' first), so that a block holding nothing but
/// free cells can be given back once more than a block's worth of free
/// cells is at hand.  The newest block is swept up to its bump pointer
/// (`cons_block_index'); the cells past it were never allocated.
/// Returns the number of live conses (gcstat's `total_conses').
pub(crate) fn sweep_conses() -> usize {
    let bump_next = BUMP_NEXT.get();
    let bump_end = BUMP_END.get();
    let mut free_list: *mut ConsCell = std::ptr::null_mut();
    let mut num_free = 0usize;
    let mut num_used = 0usize;
    let mut released = Vec::new();
    for (start, image_block) in sweep_blocks_of(BlockKind::Cons) {
        let lim = if bump_end == cons_cell(start, CELLS_PER_BLOCK) as usize {
            (bump_next - cons_cell(start, 0) as usize) / CELL_SIZE
        } else {
            CELLS_PER_BLOCK
        };
        let chain_before = free_list;
        let mut this_free = 0usize;
        // SAFETY: a registered block's metadata stays initialized until the
        // block is released.
        let metadata = unsafe { &*std::ptr::addr_of!((*(start as *const ConsBlock)).metadata) };
        // A bitmap word at a time, as alloc.c's sweep_conses reads its mark
        // words: a cell is live when allocated and marked, and is unmarked
        // (XUNMARK_CONS; the word cleared); an allocated cell that is not
        // becomes free (its allocation bit cleared; a cons has nothing to
        // drop); every cell that is not live goes on the free list, in
        // address order as before.  The bits are the slots'; the first
        // word's below the first cell are the metadata's.
        let word_bits = usize::BITS as usize;
        let end = CONS_FIRST_SLOT + lim;
        for word in CONS_FIRST_SLOT / word_bits..end.div_ceil(word_bits) {
            let low = (word * word_bits).max(CONS_FIRST_SLOT) - word * word_bits;
            let high = end.min((word + 1) * word_bits) - word * word_bits;
            if high <= low {
                // The newest block before its first cell is taken.
                continue;
            }
            let valid = (usize::MAX >> (word_bits - (high - low))) << low;
            // The index, from the first cell, of this word's bit 0.
            let first = (word * word_bits).wrapping_sub(CONS_FIRST_SLOT);
            let allocated = metadata.allocated[word].get();
            let marked = metadata.marked[word].get();
            if marked != 0 {
                metadata.marked[word].set(0);
            }
            let live = allocated & marked & valid;
            let dead = allocated & !live & valid;
            if dead != 0 {
                metadata.allocated[word].set(allocated & !dead);
                if cfg!(debug_assertions) {
                    let mut bits = dead;
                    while bits != 0 {
                        let index = first.wrapping_add(bits.trailing_zeros() as usize);
                        bits &= bits - 1;
                        // SAFETY: a cell of this block nothing reaches.
                        unsafe { poison(cons_cell(start, index)) };
                    }
                }
            }
            if !image_block {
                num_used += live.count_ones() as usize;
            }
            let mut free = !live & valid;
            this_free += free.count_ones() as usize;
            if image_block {
                continue;
            }
            while free != 0 {
                let index = first.wrapping_add(free.trailing_zeros() as usize);
                free &= free - 1;
                let cell = cons_cell(start, index);
                // SAFETY: a free cell's first word is the free-list link.
                unsafe { (*cell.cast::<FreeCell>()).next = free_list };
                free_list = cell;
            }
        }
        if image_block {
            if this_free == CELLS_PER_BLOCK {
                released.push(start);
            }
        } else if this_free == CELLS_PER_BLOCK && num_free > CELLS_PER_BLOCK {
            // Unhook the block's cells (the ones just linked) and give
            // the block back.
            free_list = chain_before;
            released.push(start);
        } else {
            num_free += this_free;
        }
    }
    FREE_LIST.set(free_list);
    for start in released {
        release_block(start, BlockKind::Cons);
    }
    LIVE_CONSES.store(num_used, Ordering::Relaxed);
    FREE_CONSES.store(num_free, Ordering::Relaxed);
    if verify_heap_enabled() {
        verify_heap();
    }
    num_used
}

/// `EMAXX_GC_VERIFY': scan cons blocks around the sweeps. Before them,
/// check cons-to-cons and cons-to-vectorlike mark edges; after the conses'
/// own, check cons-to-cons allocation edges. Other heap fields are not
/// verified here.
fn verify_heap_enabled() -> bool {
    static VERIFY: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *VERIFY.get_or_init(|| std::env::var_os("EMAXX_GC_VERIFY").is_some())
}

/// With the optional verifier enabled, `verify_marking' before the first
/// of gc_sweep's sweeps, the strings', which clears the marks it reads.
pub(crate) fn verify_marking_before_sweeps() {
    if verify_heap_enabled() {
        verify_marking();
    }
}

/// Before the sweeps: each cons, string or supported vectorlike named by a
/// marked cons must also be marked.
fn verify_marking() {
    for start in all_blocks() {
        for index in 0..CELLS_PER_BLOCK {
            let cell = cons_cell(start, index);
            // SAFETY: a registered cons block, including its metadata.
            let mark = unsafe { cons_mark_for_collection(cell) };
            if !mark.is_marked() {
                continue;
            }
            let live = unsafe { &*cell };
            for (which, field) in [("car", &live.car), ("cdr", &live.cdr)] {
                let value = field.get();
                assert_ne!(
                    vectorlike_is_marked(&value),
                    Some(false),
                    "marked cons {:#x} holds an unmarked vectorlike in {which}: {}",
                    cell as usize,
                    describe(&value)
                );
                if let Kind::Cons(target) = value.kind() {
                    // SAFETY: a cons field holds a Lisp object in a live block.
                    let target_mark = unsafe { cons_mark_for_collection(target.as_ptr()) };
                    assert!(
                        target_mark.is_marked(),
                        "marked cons {:#x} holds unmarked cons {:#x} (allocated {}) in {which}",
                        cell as usize,
                        target.as_ptr() as usize,
                        target_mark.allocated()
                    );
                }
            }
        }
    }
}

/// The mark state of a vectorlike the value names, for the checks.
fn vectorlike_is_marked(value: &super::types::Value) -> Option<bool> {
    match value.kind() {
        Kind::Vector(vector) => Some(vector.mark_bit().is_marked()),
        Kind::Closure(lambda) => Some(lambda.mark_bit().is_marked()),
        Kind::NativeFunction(function) => Some(function.mark_bit().is_marked()),
        Kind::NativeCompUnit(unit) => Some(unit.mark_bit().is_marked()),
        Kind::Buffer(buffer) => Some(buffer.mark_bit().is_marked()),
        Kind::Marker(marker) => Some(marker.mark_bit().is_marked()),
        Kind::Overlay(overlay) => Some(overlay.mark_bit().is_marked()),
        Kind::StringObject(state) => Some(state.mark_bit().is_marked()),
        Kind::BigInteger(integer) => Some(integer.mark_bit().is_marked()),
        Kind::CharTable(table) => Some(table.mark_bit().is_marked()),
        Kind::HashTable(table) => Some(table.mark_bit().is_marked()),
        Kind::Obarray(obarray) => Some(obarray.mark_bit().is_marked()),
        Kind::WindowConfiguration(data) => Some(data.mark_bit().is_marked()),
        Kind::Thread(thread) => Some(thread.mark_bit().is_marked()),
        Kind::Mutex(mutex) => Some(mutex.mark_bit().is_marked()),
        Kind::CondVar(condvar) => Some(condvar.mark_bit().is_marked()),
        Kind::Process(process) => Some(process.mark_bit().is_marked()),
        Kind::ModuleFunction(function) => Some(function.mark_bit().is_marked()),
        Kind::UserPtr(pointer) => Some(pointer.mark_bit().is_marked()),
        Kind::TsParser(parser) => Some(parser.mark_bit().is_marked()),
        Kind::TsNode(node) => Some(node.mark_bit().is_marked()),
        Kind::TsCompiledQuery(query) => Some(query.mark_bit().is_marked()),
        Kind::Sqlite(object) => Some(object.mark_bit().is_marked()),
        Kind::Font(font) => Some(font.mark_bit().is_marked()),
        Kind::SubCharTable(table) => Some(table.mark_bit().is_marked()),
        Kind::Frame(frame) => Some(frame.mark_bit().is_marked()),
        Kind::Terminal(terminal) => Some(terminal.mark_bit().is_marked()),
        Kind::Window(window) => Some(window.mark_bit().is_marked()),
        Kind::LispRecord(record) => Some(record.mark_bit().is_marked()),
        Kind::Finalizer(finalizer) => Some(finalizer.mark_bit().is_marked()),
        Kind::SymbolWithPos(positioned) => Some(positioned.mark_bit().is_marked()),
        _ => None,
    }
}

#[cfg(test)]
mod verifier_tests;

mod dump;
pub(crate) use dump::DUMP;

/// A word of a cell, for the reports: its kind, a symbol's name, an
/// integer, a cons's address.
fn describe(value: &super::types::Value) -> String {
    match value.kind() {
        Kind::Symbol(symbol) => format!("symbol {}", symbol.name_text()),
        Kind::Integer(n) => format!("integer {n}"),
        Kind::Cons(cell) => format!("cons {:#x}", cell.as_ptr() as usize),
        // A report made between the mark phase and the strings' sweep
        // reads a size word that may carry the mark.
        Kind::StringObject(text) => format!(
            "string {:?}",
            text.with_gc_bytes(|bytes| String::from_utf8_lossy(bytes)
                .chars()
                .take(24)
                .collect::<String>())
        ),
        other => other.value().type_name().to_string(),
    }
}

/// GC_CHECK_MARKED_OBJECTS' spirit after a sweep: no allocated cell names
/// a freed one.  A live cell that does means a reference the mark phase
/// could not see was written into it, or was reached but not traced.
fn verify_heap() {
    let mapped = mapped_blocks_of(BlockKind::Cons);
    for start in all_blocks() {
        // A mapped block is not swept: its dead cells stay allocated, and
        // only the marked ones are live (`clear_dump_marks' has not yet run).
        let dumped = mapped.binary_search(&start).is_ok();
        for index in 0..CELLS_PER_BLOCK {
            let cell = cons_cell(start, index);
            // SAFETY: inside a registered block.
            let mark = unsafe { cons_mark_for_collection(cell) };
            if !mark.allocated() || (dumped && !mark.is_marked()) {
                continue;
            }
            // SAFETY: an allocated cell.
            let live = unsafe { &*cell };
            for (which, field) in [("car", &live.car), ("cdr", &live.cdr)] {
                let value = field.get();
                if let super::types::Kind::Cons(target) = (value).kind() {
                    // SAFETY: the pointer came from a live cell; only its
                    // mark word is read.
                    if !unsafe { cons_mark(target.as_ptr()) }.allocated() {
                        panic!(
                            "after the sweep, live cons {:#x} holds freed cons {:#x} in its {which}",
                            cell as usize,
                            target.as_ptr() as usize
                        );
                    }
                }
            }
        }
    }
}

/// Fill a freed cell's words (past the free-list link) with a pattern a
/// use after free trips over.
///
/// # Safety
/// CELL is a cell of a block that has just been dropped.
unsafe fn poison(cell: *mut ConsCell) {
    // SAFETY: the caller's contract; the mark word is rewritten after.
    unsafe {
        let bytes = cell.cast::<u8>();
        std::ptr::write_bytes(
            bytes.add(std::mem::size_of::<FreeCell>()),
            0xA5,
            CELL_SIZE - std::mem::size_of::<FreeCell>(),
        );
    }
}

/// For tests: overwrite the stack below the caller's frame, so a word a
/// callee left behind (a cons handle in a dead frame or a register
/// spill) does not keep its cons through the conservative scan of the
/// collection that follows.  The caller's own frame is untouched: an
/// object it still holds in a local stays reachable, as a C local's
/// object does.  Eight megabytes: deeper than the collection that
/// follows, whose own frames' unwritten slots the scan reads too, so a
/// word an earlier collection spilled at that depth is gone.
#[cfg(test)]
#[inline(never)]
pub(crate) fn clobber_stack() {
    let mut scratch = std::mem::MaybeUninit::<[usize; 1 << 20]>::uninit();
    // SAFETY: a write of every word of the array on this frame.
    unsafe {
        std::ptr::write_bytes(scratch.as_mut_ptr().cast::<u8>(), 1, 8 << 20);
    }
    std::hint::black_box(&scratch);
}

/// gcstat's `total_conses'.  alloc.c's books are globals that the thread
/// running Lisp reads, so a census, like an allocator (`took_runtime'),
/// takes the runtime on a thread that does not hold it, which then keeps
/// it until it exits: no other OS thread allocates or sweeps between two
/// of its reads.
pub(crate) fn live_conses() -> usize {
    crate::lisp::runtime::ensure_held();
    LIVE_CONSES.load(Ordering::Relaxed)
}

/// One kind of block as the perf harness's physical record states it:
/// the blocks registered and the image's among them, a block's bytes, and
/// for a kind of fixed-size cells the cells a block holds and their size
/// (the rest of the block is its metadata and padding).
#[derive(Clone, Copy, Debug)]
pub(crate) struct BlockRecord {
    pub(crate) kind: &'static str,
    pub(crate) blocks: usize,
    pub(crate) image_blocks: usize,
    pub(crate) block_bytes: usize,
    pub(crate) cells_per_block: usize,
    pub(crate) cell_bytes: usize,
}

/// The block records of every kind, from the registry.
pub(crate) fn block_records() -> Vec<BlockRecord> {
    // The block registry is the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    let registry = BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let count = |kind: BlockKind| {
        let blocks = &registry.by_kind[kind as usize];
        (
            blocks.len(),
            blocks
                .values()
                .filter(|&&origin| origin != BlockOrigin::Heap)
                .count(),
        )
    };
    [
        (
            "cons",
            BlockKind::Cons,
            block_bytes(BlockKind::Cons),
            CELLS_PER_BLOCK,
            CELL_SIZE,
        ),
        (
            "float",
            BlockKind::Float,
            block_bytes(BlockKind::Float),
            FLOATS_PER_BLOCK,
            FLOAT_CELL_SIZE,
        ),
        (
            "symbol",
            BlockKind::Symbol,
            block_bytes(BlockKind::Symbol),
            SYMBOLS_PER_BLOCK,
            symbols::SYMBOL_CELL_SIZE,
        ),
        (
            "string",
            BlockKind::String,
            block_bytes(BlockKind::String),
            strings::STRINGS_PER_BLOCK,
            strings::STRING_CELL_SIZE,
        ),
        (
            "vector",
            BlockKind::VectorBlock,
            vectors::VECTOR_BLOCK_SIZE,
            0,
            0,
        ),
        ("large-vector", BlockKind::LargeVector, 0, 0, 0),
    ]
    .into_iter()
    .map(
        |(kind, block_kind, block_bytes, cells_per_block, cell_bytes)| {
            let (blocks, image_blocks) = count(block_kind);
            BlockRecord {
                kind,
                blocks,
                image_blocks,
                block_bytes,
                cells_per_block,
                cell_bytes,
            }
        },
    )
    .collect()
}

/// A float cell's bytes, for the physical record.
pub(crate) const FLOAT_CELL_BYTES: usize = FLOAT_CELL_SIZE;

/// gcstat's `total_free_floats': the last sweep's count (make_float does
/// not lower it).
pub(crate) fn free_floats() -> usize {
    // The books are the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    FREE_FLOATS.load(Ordering::Relaxed)
}

/// gcstat's `total_free_conses': the last sweep's count (Fcons does not
/// decrement it).
#[allow(dead_code)]
pub(crate) fn free_conses() -> usize {
    // The books are the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    FREE_CONSES.load(Ordering::Relaxed)
}

/// Physical block storage for allocator validation, including unused slots,
/// bitmaps and alignment padding. Payload charging alone is not a
/// report of retained process memory.
#[cfg(test)]
pub(crate) fn cons_storage_for_test() -> [usize; 4] {
    // The block list is the runtime's (`live_conses').
    crate::lisp::runtime::ensure_held();
    [
        all_blocks().len(),
        std::mem::size_of::<ConsBlock>(),
        CELLS_PER_BLOCK * CELL_SIZE,
        std::mem::size_of::<ConsBlock>() - CELLS_PER_BLOCK * CELL_SIZE,
    ]
}

thread_local! {
    /// `current_thread->stack_top': the frame `flush_stack_call_func'
    /// recorded at the collection's entry, zero outside a collection.
    /// The running Lisp thread's: each parked thread's is in its own
    /// execution context, which a switch exchanges with this one
    /// (`replace_stack_top').
    static STACK_TOP: Cell<usize> = const { Cell::new(0) };
}

/// alloc.c:flush_stack_call_func: the callee-saved registers spilled into
/// this frame and its address recorded as the thread's `stack_top';
/// BODY -- the collection -- runs below it, so the words its own frames
/// hold, and what an earlier collection left at the same depth, are not
/// read as roots.  Nested (the heap's collect under the runtime's
/// entry), the outer record stands.
#[inline(never)]
pub(crate) fn flush_stack_call_func<R>(body: impl FnOnce() -> R) -> R {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            STACK_TOP.with(|top| top.set(self.0));
        }
    }
    let mut spill = [0usize; 16];
    spill_registers(&mut spill);
    let previous = STACK_TOP.with(Cell::get);
    let _restore = Restore(previous);
    if previous == 0 {
        STACK_TOP.with(|top| top.set(spill.as_ptr() as usize));
    }
    let result = body();
    std::hint::black_box(&spill);
    if previous == 0 {
        clear_stack_below();
    }
    result
}

/// After a collection, zero the stack area its frames used (below this
/// frame): the marker and the sweep leave words naming cells (interior
/// pointers into the cells they read) where a later, deeper call chain
/// lays its frames, and the next collection's scan would take them as
/// roots.  GNU's alloc.c does not do this (its mark_object leaves fewer
/// such words, and its frames are smaller); the Boehm collector does
/// (`GC_clear_stack'), for the same reason.  Sixty-four kilobytes cover
/// the collection's own depth many times over.
#[inline(never)]
fn clear_stack_below() {
    let mut scratch = std::mem::MaybeUninit::<[usize; 1 << 13]>::uninit();
    // SAFETY: a write of every word of the array on this frame.
    unsafe {
        std::ptr::write_bytes(scratch.as_mut_ptr().cast::<u8>(), 0, 8 << 13);
    }
    std::hint::black_box(&scratch);
}

/// The recorded `stack_top' of the running collection, or zero.
pub(crate) fn stack_top() -> usize {
    STACK_TOP.with(Cell::get)
}

/// thread.c:post_acquire_global_lock's switch of `current_thread', for
/// its `stack_top': TOP, the record of the thread now running, becomes
/// the one collections read, and the record it replaces, the thread's
/// that stopped running, is answered for that thread to keep.
pub(crate) fn replace_stack_top(top: usize) -> usize {
    STACK_TOP.with(|cell| cell.replace(top))
}

/// alloc.c:mark_stack for the running thread: the callee-saved registers
/// spilled into a local array, then every word from the current stack
/// pointer to this stack's base that names an allocated cell marks it.
/// Waiting callers' stacks are separate regions in `mark_all_stacks`.
#[inline(never)]
pub(crate) fn mark_stack(base: Option<usize>, mut mark: impl FnMut(Value)) {
    // alloc.c:mark_c_stack from the thread's `stack_top' (the collection's
    // entry, registers spilled there); a census outside a collection
    // starts at this frame, with the registers spilled here
    // (__builtin_unwind_init).
    let mut spill = [0usize; 16];
    let mut low = stack_top();
    if low == 0 {
        spill_registers(&mut spill);
        low = spill.as_ptr() as usize;
    }
    if let Some(base) = base
        && base > low
    {
        // SAFETY: the words between a live frame and the stack base are
        // this thread's stack, readable in full.
        unsafe { scan_words(low, base, &mut mark) };
    }
    std::hint::black_box(&spill);
}

/// lisp.h's `VALMASK' complement: the three tag bits of a `Lisp_Object'.
const TAG_BITS: usize = 7;

/// alloc.c:mark_maybe_pointer. Validate a tagged word or interior pointer
/// against the shared allocator before forming a Lisp value. Both native
/// roots and conservative stack scans enter the same ordinary graph walk.
/// The first of mark_memory's tries alone, mark_maybe_pointer (WORD,
/// false): the value WORD names as a tagged word or an interior pointer.
/// The second, WORD plus lispsym for a symbol, can find another object
/// for the same word; `conservative_values' makes both.
#[cfg(test)]
pub(crate) fn conservative_value(word: usize) -> Option<Value> {
    // SAFETY: mem_find validates the allocation before any payload is read.
    value_of_found(word, unsafe { mem_find(word & !TAG_BITS) }?)
}

/// alloc.c:mark_memory's two tries of a word: mark_maybe_pointer (WORD),
/// then mark_maybe_pointer (WORD + lispsym, true), for a symbol only,
/// since a symbol's Lisp_Object is its cell's offset from lispsym
/// (make_lisp_symbol).  FIND is `mem_find', its registry locked or not.
#[inline(always)]
fn maybe_values(word: usize, find: &impl Fn(usize) -> Option<Found>, mark: &mut impl FnMut(Value)) {
    if let Some(value) = find(word & !TAG_BITS).and_then(|found| value_of_found(word, found)) {
        mark(value);
    }
    let address = word.wrapping_add(lispsym_base());
    if let Some(found @ Found::Symbol(_)) = find(address)
        && let Some(value) = value_of_found(address, found)
    {
        mark(value);
    }
}

/// mark_memory's two tries of each of WORDS (`maybe_values'), the
/// registry locked once for them all (a stack scan's thousands of words).
pub(crate) fn conservative_values(words: impl IntoIterator<Item = usize>) -> Vec<Value> {
    let blocks = BLOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let lookup = |address: usize| {
        blocks
            .all
            .range(..=address)
            .next_back()
            .map(|(&start, &kind)| (start, kind))
    };
    // SAFETY: as in `conservative_value'; nothing below takes the
    // registry's lock.
    let find = |address: usize| unsafe { mem_find_with(address, lookup) };
    let mut values = Vec::new();
    for word in words {
        maybe_values(word, &find, &mut |value| values.push(value));
    }
    values
}

/// The value WORD names, given the allocation `mem_find' found for it.
fn value_of_found(word: usize, found: Found) -> Option<Value> {
    Some(match found {
        Found::Cons(cell) => {
            // alloc.c:live_cons_holding accepts the cell, its Lisp tag,
            // or the actual cdr field address. Clearing arbitrary tag bits
            // must not turn padding or a byte-sized selector into a root.
            let offset = word.checked_sub(cell as usize)?;
            if offset != 0 && offset != 3 && offset != std::mem::offset_of!(ConsCell, cdr) {
                return None;
            }
            Value::Cons(unsafe { ConsRef::from_raw(cell) })
        }
        Found::Float(cell) => Value::Float(FloatRef(unsafe { NonNull::new_unchecked(cell) })),
        Found::Vectorlike(header) => unsafe { vectors::value_of(header) },
        Found::String(cell) => Value::StringObject(unsafe { StringObjectRef::from_raw(cell) }),
        Found::Symbol(cell) => {
            // alloc.c:live_symbol_holding accepts the object and the
            // addresses of its fields, as live_cons_holding does a cons's.
            if !symbols::ROOT_OFFSETS.contains(&word.checked_sub(cell as usize)?) {
                return None;
            }
            // SAFETY: mem_find found the allocated cell.
            Value::Symbol(super::types::SymbolName::from_ref(unsafe {
                SymbolRef::from_raw(cell)
            }))
        }
    })
}

/// Mark every cell a word of [LOW, HIGH) names (a parked coroutine's
/// stack, given its saved stack pointer and base).
///
/// # Safety
/// [LOW, HIGH) must be readable memory.
pub(crate) unsafe fn scan_words(low: usize, high: usize, mark: &mut impl FnMut(Value)) {
    let low = low & !(std::mem::size_of::<usize>() - 1);
    let mut address = low;
    while address + std::mem::size_of::<usize>() <= high {
        // SAFETY: the caller's contract.
        let word = unsafe { std::ptr::read_volatile(address as *const usize) };
        address += std::mem::size_of::<usize>();
        maybe_values(word, &|address| unsafe { mem_find(address) }, mark);
    }
}

#[cfg(target_arch = "x86_64")]
#[inline(always)]
pub(crate) fn spill_registers(spill: &mut [usize; 16]) {
    // SAFETY: reads of the callee-saved registers into the array.
    unsafe {
        std::arch::asm!(
            "mov [{s}], rbx",
            "mov [{s} + 8], rbp",
            "mov [{s} + 16], r12",
            "mov [{s} + 24], r13",
            "mov [{s} + 32], r14",
            "mov [{s} + 40], r15",
            s = in(reg) spill.as_mut_ptr(),
            options(nostack, preserves_flags)
        );
    }
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
pub(crate) fn spill_registers(spill: &mut [usize; 16]) {
    // SAFETY: reads of the callee-saved registers into the array.
    unsafe {
        std::arch::asm!(
            "stp x19, x20, [{s}]",
            "stp x21, x22, [{s}, #16]",
            "stp x23, x24, [{s}, #32]",
            "stp x25, x26, [{s}, #48]",
            "stp x27, x28, [{s}, #64]",
            "str x29, [{s}, #80]",
            s = in(reg) spill.as_mut_ptr(),
            options(nostack, preserves_flags)
        );
    }
}

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
#[inline(always)]
pub(crate) fn spill_registers(_spill: &mut [usize; 16]) {}

/// The current stack pointer, approximately: the address of a local.
#[inline(never)]
pub(crate) fn approximate_stack_pointer() -> usize {
    let marker = 0u8;
    std::hint::black_box(std::ptr::addr_of!(marker) as usize)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod stack_range_tests {
    /// The block pthread reports for the calling thread.
    fn pthread_block() -> (usize, usize) {
        // SAFETY: as in `os_stack_range'.
        unsafe {
            let mut attributes = std::mem::MaybeUninit::<libc::pthread_attr_t>::uninit();
            assert_eq!(
                libc::pthread_getattr_np(libc::pthread_self(), attributes.as_mut_ptr()),
                0
            );
            let mut attributes = attributes.assume_init();
            let mut start = std::ptr::null_mut();
            let mut size = 0;
            assert_eq!(
                libc::pthread_attr_getstack(&attributes, &mut start, &mut size),
                0
            );
            libc::pthread_attr_destroy(&mut attributes);
            (start as usize, start as usize + size)
        }
    }

    #[test]
    fn a_thread_s_stack_ends_below_its_descriptor_and_its_thread_locals() {
        // thread.c:run_thread records a local of the thread's first frame
        // as its stack bottom, and mark_c_stack scans up to it.  A thread
        // that records none is scanned up to its stack's own base, below
        // the descriptor and the static TLS blocks glibc puts at the top
        // of the block pthread reports.
        std::thread::Builder::new()
            .name("stack range".into())
            .spawn(|| {
                let first_frame_local = 0usize;
                let local = std::ptr::from_ref(&first_frame_local) as usize;
                let (start, base) = super::os_stack_range().expect("this thread's stack");
                let (block_start, block_end) = pthread_block();
                assert!(
                    start < local && local < base,
                    "the first frame's local is on the stack"
                );
                // SAFETY: queries about the calling thread.
                let descriptor = unsafe { libc::pthread_self() } as usize;
                let errno = unsafe { libc::__errno_location() } as usize;
                let own = super::STACK_TOP.with(|top| std::ptr::from_ref(top) as usize);
                for (what, address) in [
                    ("the thread's descriptor", descriptor),
                    ("this crate's thread-local", own),
                    ("libc's thread-local errno", errno),
                ] {
                    assert!(
                        (block_start..block_end).contains(&address),
                        "{what} is in the block pthread reports"
                    );
                    assert!(
                        !(start..base).contains(&address),
                        "{what} is not on the stack"
                    );
                }
                std::hint::black_box(&first_frame_local);
            })
            .expect("spawn a thread")
            .join()
            .expect("the thread's checks pass");
    }
}
