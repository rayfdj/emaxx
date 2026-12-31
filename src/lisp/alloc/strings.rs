//! alloc.c's string headers, free list and sweep. Lisp words point directly
//! at the four-word header, rather than a vector header and RefCell wrapper.
//!
//! Rust borrows still need dynamic exclusivity checks. The sixteen bytes after
//! each header hold that check, where the cell is and the verifier's state
//! of its bytes; they are allocator overhead, not part of Lisp_String. The
//! mark is lisp.h's ARRAY_MARK_FLAG in the size word and a free cell is one
//! whose data pointer is null, as alloc.c has them. Data uses GNU sblocks;
//! borrowed data blocks remain stationary until their Rust guards end.

mod data;
pub(crate) use data::{
    PendingStringData, STRING_DATA_ALIGNMENT, STRING_DATA_PREFIX, retire_string_data,
    string_data_size,
};
#[cfg(test)]
pub(crate) fn string_data_census() -> (usize, usize, usize) {
    // The books are the runtime's (`alloc::live_conses').
    crate::lisp::runtime::ensure_held();
    data::census()
}

use super::super::types::{LispError, SharedStringState, Value};
use super::{BlockKind, blocks_of, new_block, release_block, sweep_blocks_of};
use std::cell::{Cell, UnsafeCell};
use std::ops::{Deref, DerefMut};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};

#[repr(C)]
pub(crate) struct StringCell {
    state: UnsafeCell<SharedStringState>,
    borrows: Cell<isize>,
    /// Where the cell is, which is what alloc.c asks of a string's address
    /// before it reads or sets its mark: `HEAP_CELL', `DUMPED_CELL',
    /// `PURE_CELL' or `PERMANENT_CELL'.
    origin: u8,
    /// A `CodeState': whether the bytecode verifier holds a result for
    /// this string as a function's code.
    code: Cell<u8>,
}

/// A string of the heap's blocks, the ones an image's load allocated among
/// them: its mark is `ARRAY_MARK_FLAG' in its size word, set by the mark
/// phase and cleared by `sweep_strings'.
const HEAP_CELL: u8 = 0;
/// One of the image's mapped strings (pdumper_object_p), which no sweep
/// reads: its mark is in the dump's mark_bits (`DUMP').
const DUMPED_CELL: u8 = 1;
/// A string of pure storage (PURE_P): never marked, never freed.
const PURE_CELL: u8 = 2;
/// One of the two empty strings (`make_empty_string'), which is in no
/// block and so in no sweep: never marked, never freed, as GNU's, which
/// init_strings makes pure strings.
const PERMANENT_CELL: u8 = 3;

/// The bytecode verifier's view of a string (see `bytecode::verify'): no
/// result, a result for the current bytes, or results made stale by a
/// change to the string. Any exclusive borrow counts as a change.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum CodeState {
    Unverified = 0,
    Current = 1,
    Stale = 2,
}

pub(super) const STRING_CELL_SIZE: usize = std::mem::size_of::<StringCell>();
pub(super) const STRINGS_PER_BLOCK: usize = 4096 / STRING_CELL_SIZE;

const _: () = {
    assert!(STRING_CELL_SIZE == 48);
    assert!(std::mem::offset_of!(StringCell, state) == 0);
    assert!(std::mem::offset_of!(StringCell, borrows) == 32);
};

impl StringCell {
    /// A cell of the heap holding STATE, unmarked: a string is made with
    /// its size and nothing more in its size word, as alloc.c's is.
    fn new(state: SharedStringState) -> Self {
        Self {
            state: UnsafeCell::new(state),
            borrows: Cell::new(0),
            origin: HEAP_CELL,
            code: Cell::new(CodeState::Unverified as u8),
        }
    }
}

/// `u.s.data' of CELL, lisp.h's fourth word of a Lisp_String, read as a
/// word: null in a free cell and in no other.
///
/// # Safety
/// CELL is a cell of a string block, allocated or free, or one of the
/// permanent empty strings.
#[inline(always)]
unsafe fn data_word(cell: *const StringCell) -> usize {
    // SAFETY: the caller's contract; the word is a word in either state.
    unsafe { cell.cast::<usize>().add(DATA_WORD).read() }
}

/// Make CELL a free cell: its data null, as allocate_string leaves each
/// string of a new block ("Every string on a free list should have NULL
/// data pointer") and sweep_strings a string it frees ("Reset the
/// strings's `data' member so that we know it's free").
///
/// # Safety
/// CELL is a cell of a string block that holds no string.
#[inline(always)]
unsafe fn set_free(cell: *mut StringCell) {
    // SAFETY: the caller's contract.
    unsafe { cell.cast::<usize>().add(DATA_WORD).write(0) };
}

/// The index of `u.s.data' among a cell's words.
const DATA_WORD: usize = SharedStringState::DATA_OFFSET / std::mem::size_of::<usize>();

/// A Lisp string by its cell's address: a handle copied without a count,
/// which keeps nothing alive.
///
/// Code outside the crate makes none: a string made there with no
/// runtime and kept across a public entry's collection would be no root
/// of it, and would be swept under its holder.  An example for `new'
/// and one for each conversion that would make one, none of which
/// compiles; the other functions that make one are the crate's own or
/// private.  `new':
///
/// ```compile_fail,E0624
/// let _ = emaxx::lisp::StringObjectRef::new(String::new());
/// ```
///
/// `From<String>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::StringObjectRef as From<String>>::from(String::new());
/// ```
///
/// `From<&str>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::StringObjectRef as From<&str>>::from("");
/// ```
///
/// `From<&String>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::StringObjectRef as From<&String>>::from(&String::new());
/// ```
///
/// `FromIterator<char>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::StringObjectRef as FromIterator<char>>::from_iter(['a']);
/// ```
///
/// `FromIterator<&char>':
///
/// ```compile_fail,E0277
/// let _ = <emaxx::lisp::StringObjectRef as FromIterator<&char>>::from_iter(&['a']);
/// ```
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct StringObjectRef(NonNull<StringCell>);

impl std::fmt::Debug for StringObjectRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.borrow().fmt(formatter)
    }
}

/// `StringObjectRef::with_state''s assertion for
/// `StringObjectRef::first_byte_in_c_function', out of line: a C function,
/// which stops the process where its panic would unwind.
#[cold]
#[inline(never)]
extern "C" fn string_already_mutably_borrowed() -> ! {
    panic!("string already mutably borrowed")
}

impl StringObjectRef {
    /// # Safety
    /// CELL is an allocated string protected from collection by a live root.
    pub(crate) unsafe fn from_raw(cell: *mut StringCell) -> Self {
        // SAFETY: the caller supplies a live allocated cell.
        Self(unsafe { NonNull::new_unchecked(cell) })
    }

    fn cell(&self) -> &StringCell {
        // SAFETY: handles must remain rooted across collection, as with the
        // other GC handles. Mutable state is accessed only through guards.
        unsafe { self.0.as_ref() }
    }

    pub(crate) fn identity(&self) -> usize {
        self.0.as_ptr() as usize
    }

    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }

    pub(crate) fn is_pure(&self) -> bool {
        self.cell().origin == PURE_CELL
    }

    pub(crate) fn is_empty_singleton(&self) -> bool {
        empty_string_at(self.identity()).is_some()
    }

    /// data.c/fns.c CHECK_IMPURE: preserve the original Lisp object in data.
    pub(crate) fn check_impure(&self) -> Result<(), LispError> {
        if self.is_pure() {
            Err(LispError::SignalValue(Value::list([
                Value::symbol("error"),
                Value::string("Attempt to modify read-only object"),
                Value::StringObject(*self),
            ])))
        } else {
            Ok(())
        }
    }

    /// The string's state where it is now -- `SDATA', `SCHARS', `SBYTES',
    /// `STRING_MULTIBYTE', `string_intervals' -- for READ alone, with no
    /// guard counted: GNU's C reads them per statement and fetches SDATA
    /// again after anything that can collect, whose compaction moves the
    /// bytes (alloc.c's compact_small_strings).  READ runs no Lisp, so
    /// nothing collects or stores into the string while it runs.  The
    /// closure is Rust's requirement, where GNU has a convention: what
    /// READ returns cannot borrow the state (its type is chosen before
    /// the state's lifetime), so no slice of the bytes outlives READ, and
    /// none is held when a collection moves them or writes the state.  A
    /// reader whose bytes must live across a call that can collect takes
    /// a guard (`borrow'), which keeps them where they are.
    ///
    /// ```
    /// fn length(string: emaxx::lisp::StringObjectRef) -> usize {
    ///     string.with_bytes(|bytes| bytes.len())
    /// }
    /// ```
    ///
    /// The bytes do not leave READ, returned:
    ///
    /// ```compile_fail
    /// fn length(string: emaxx::lisp::StringObjectRef) -> usize {
    ///     let bytes = string.with_bytes(|bytes| bytes);
    ///     bytes.len()
    /// }
    /// ```
    ///
    /// or stored:
    ///
    /// ```compile_fail,E0521
    /// fn length(string: emaxx::lisp::StringObjectRef) -> usize {
    ///     let mut kept: &[u8] = &[];
    ///     string.with_bytes(|bytes| kept = bytes);
    ///     kept.len()
    /// }
    /// ```
    ///
    /// and neither does the state:
    ///
    /// ```compile_fail
    /// fn length(string: emaxx::lisp::StringObjectRef) -> usize {
    ///     let state = string.with_state(|state| state);
    ///     state.bytes().len()
    /// }
    /// ```
    #[inline(always)]
    pub fn with_state<R>(&self, read: impl FnOnce(&SharedStringState) -> R) -> R {
        let cell = self.cell();
        assert!(cell.borrows.get() >= 0, "string already mutably borrowed");
        Self::read_in_place(cell, read)
    }

    /// `with_state' for a comparison of `SDATA' and `SCHARS' on every
    /// lookup's way (oblookup's of a symbol's name, Fstring_equal's),
    /// which checks for a mutable guard in a debug build only.
    #[inline(always)]
    pub(crate) fn with_bytes_and_chars<R>(&self, compare: impl FnOnce(&[u8], usize) -> R) -> R {
        let cell = self.cell();
        debug_assert!(cell.borrows.get() >= 0, "string already mutably borrowed");
        Self::read_in_place(cell, |state| compare(state.bytes(), state.len()))
    }

    /// READ of CELL's state where it is, the caller having found no
    /// mutable guard alive, with a debug build's check that READ
    /// collected nothing.
    #[inline(always)]
    fn read_in_place<R>(cell: &StringCell, read: impl FnOnce(&SharedStringState) -> R) -> R {
        let collections = cfg!(debug_assertions).then(crate::lisp::types::gcs_done);
        // SAFETY: no mutable guard aliases the state, and READ runs no
        // Lisp: nothing writes the state or moves its bytes meanwhile.
        let result = read(unsafe { &*cell.state.get() });
        debug_assert!(
            collections.is_none_or(|count| count == crate::lisp::types::gcs_done()),
            "a collection ran while a string was read in place"
        );
        result
    }

    /// `with_state' of the bytes (`SDATA' for `SBYTES').
    #[inline(always)]
    pub fn with_bytes<R>(&self, read: impl FnOnce(&[u8]) -> R) -> R {
        self.with_state(|state| read(state.bytes()))
    }

    /// `with_state' of lisp.h's `SREF (string, 0)': the first byte, the
    /// terminating NUL of an empty string (`SharedStringState::first_byte').
    #[inline(always)]
    pub(crate) fn first_byte(&self) -> u8 {
        self.with_state(SharedStringState::first_byte)
    }

    /// `first_byte' for a reader inside a C function, which does not
    /// unwind (keywordp's native entry): `with_state''s test that no
    /// mutable guard is alive in line, its failure out of line in a C
    /// function that panics and stops the process, as a panic leaving the
    /// reader's own `extern "C"' frame would, so that the reader needs no
    /// frame for it.
    #[inline(always)]
    pub(crate) fn first_byte_in_c_function(&self) -> u8 {
        let cell = self.cell();
        if cell.borrows.get() < 0 {
            string_already_mutably_borrowed();
        }
        Self::read_in_place(cell, SharedStringState::first_byte)
    }

    /// lisp.h's `SDATA' as a pointer, for a reader that keeps it as
    /// bytecode.c's exec_byte_code keeps `bytestr_data': no slice is
    /// made, every read through it is the reader's own unsafe one, and
    /// the reader fetches it again after anything that can collect.
    ///
    /// ```compile_fail,E0133
    /// fn first(string: emaxx::lisp::StringObjectRef) -> u8 {
    ///     *string.data()
    /// }
    /// ```
    #[inline(always)]
    pub fn data(&self) -> *const u8 {
        let cell = self.cell();
        assert!(cell.borrows.get() >= 0, "string already mutably borrowed");
        // SAFETY: no mutable guard aliases the state while its data word
        // is read.
        unsafe { &*cell.state.get() }.data()
    }

    /// `data' for code bytes that were current when `code_changes' last
    /// read what it reads now: no mutable guard on them has been taken
    /// since (taking one counts a change), and none was alive then (the
    /// bytes would not have been current).
    ///
    /// # Safety
    /// The bytes are code as above.
    #[inline(always)]
    pub(crate) unsafe fn code_data_unchanged(&self) -> *const u8 {
        // SAFETY: as the caller's contract, no mutable guard aliases the
        // state while its data word is read.
        unsafe { &*self.cell().state.get() }.data()
    }

    /// Whether the string holds text properties, read with no guard
    /// counted: for the collector's trace, which runs while no guard is
    /// alive (a collection does not start while one is).
    #[inline(always)]
    pub(crate) fn has_properties_unguarded(&self) -> bool {
        let cell = self.cell();
        debug_assert!(cell.borrows.get() >= 0, "string mutably borrowed");
        // SAFETY: with no mutable guard alive, nothing changes the state
        // while this shared reference to it is read.
        let state = unsafe { &*cell.state.get() };
        state.props.has_properties()
    }

    /// The string's bytes for REPORT, a report the collector makes between
    /// its mark phase and the strings' sweep, when the size word may carry
    /// the mark (alloc.c's `string_bytes'): no guard is counted, and none
    /// that could store into the string is alive in a collection; the
    /// slice lives in REPORT alone, as `with_state's.
    pub(crate) fn with_gc_bytes<R>(&self, report: impl FnOnce(&[u8]) -> R) -> R {
        let cell = self.cell();
        debug_assert!(cell.borrows.get() >= 0, "string mutably borrowed");
        // SAFETY: with no mutable guard alive, nothing changes the state
        // while this shared reference to it is read.
        report(unsafe { &*cell.state.get() }.gc_bytes())
    }

    /// A guard on the string's state: its bytes stay where they are while
    /// the guard lives (a collection leaves their block out of the
    /// compaction), and no store into the string can be made.  A slice
    /// of them lives no longer than the guard:
    ///
    /// ```compile_fail,E0716
    /// fn length(string: emaxx::lisp::StringObjectRef) -> usize {
    ///     let bytes = string.borrow().bytes();
    ///     bytes.len()
    /// }
    /// ```
    pub fn borrow(&self) -> StringBorrow<'_> {
        let cell = self.cell();
        let count = cell.borrows.get();
        assert!(
            (0..isize::MAX).contains(&count),
            "string already mutably borrowed"
        );
        cell.borrows.set(count + 1);
        guard_taken();
        StringBorrow(cell)
    }

    /// Collection cannot run while this guard is alive: tracing would alias
    /// its exclusive access to the string state. The collector checks this
    /// before starting its mark phase or reclaiming any object.
    pub(crate) fn borrow_mut(&self) -> StringBorrowMut<'_> {
        let cell = self.cell();
        assert!(
            cell.origin != PURE_CELL,
            "pure string cannot be mutably borrowed"
        );
        assert_eq!(cell.borrows.get(), 0, "string already borrowed");
        cell.borrows.set(-1);
        guard_taken();
        if cell.code.get() == CodeState::Current as u8 {
            cell.code.set(CodeState::Stale as u8);
            CODE_CHANGES.store(code_changes().wrapping_add(1), Ordering::Relaxed);
        }
        StringBorrowMut(cell)
    }

    pub(crate) fn code_state(&self) -> CodeState {
        match self.cell().code.get() {
            0 => CodeState::Unverified,
            1 => CodeState::Current,
            _ => CodeState::Stale,
        }
    }

    /// The verifier now holds a result for these bytes.
    pub(crate) fn set_code_current(&self) {
        self.cell().code.set(CodeState::Current as u8);
    }

    pub(crate) fn mark_bit(&self) -> StringMark<'_> {
        StringMark(self.cell())
    }
}

pub struct StringBorrow<'a>(&'a StringCell);

impl Deref for StringBorrow<'_> {
    type Target = SharedStringState;
    fn deref(&self) -> &Self::Target {
        // SAFETY: the positive borrow count excludes all mutable guards.
        unsafe { &*self.0.state.get() }
    }
}

impl Drop for StringBorrow<'_> {
    fn drop(&mut self) {
        self.0.borrows.set(self.0.borrows.get() - 1);
        guard_released();
    }
}

pub struct StringBorrowMut<'a>(&'a StringCell);

impl Deref for StringBorrowMut<'_> {
    type Target = SharedStringState;
    fn deref(&self) -> &Self::Target {
        // SAFETY: the negative borrow count belongs to this exclusive guard.
        unsafe { &*self.0.state.get() }
    }
}

impl DerefMut for StringBorrowMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: this sole guard owns the negative borrow count. Its mutable
        // receiver also excludes references made through its own Deref.
        unsafe { &mut *self.0.state.get() }
    }
}

impl Drop for StringBorrowMut<'_> {
    fn drop(&mut self) {
        self.0.borrows.set(0);
        guard_released();
    }
}

thread_local! {
    /// The string guards alive on this thread: `borrow`'s, `borrow_mut`'s
    /// and a construction's, counted as they are made and dropped. The
    /// collector scans this thread's stack alone, as it runs with the Lisp
    /// heap to itself, and Lisp threads switch stacks on this thread, a
    /// parked one's guards included, so at a collection the count is every
    /// guard a cell can have; at zero no cell's borrow count is read.
    static LIVE_GUARDS: Cell<usize> = const { Cell::new(0) };
}

#[inline(always)]
fn guard_taken() {
    LIVE_GUARDS.set(LIVE_GUARDS.get() + 1);
}

#[inline(always)]
fn guard_released() {
    LIVE_GUARDS.set(LIVE_GUARDS.get() - 1);
}

/// Whether any string guard is alive (see `LIVE_GUARDS`).
pub(crate) fn string_guards_live() -> bool {
    LIVE_GUARDS.get() != 0
}

pub(crate) struct StringMark<'a>(&'a StringCell);

impl StringMark<'_> {
    /// The cell's state for the collector, which runs while no mutable
    /// guard is alive (`borrowed_string_roots' refuses a collection that
    /// would start under one).
    #[inline(always)]
    fn state(&self) -> &SharedStringState {
        debug_assert!(self.0.borrows.get() >= 0, "string mutably borrowed");
        // SAFETY: with no mutable guard alive, shared references to the
        // state are all there are, and its size word is a cell.
        unsafe { &*self.0.state.get() }
    }

    /// alloc.c's `string_marked_p', as survives_gc_p asks it: the size
    /// word's `ARRAY_MARK_FLAG' (XSTRING_MARKED_P), the dump's mark of a
    /// mapped string (pdumper_marked_p), and true of a string no sweep
    /// frees (survives_gc_p's `|| PURE_P').
    #[inline]
    pub(crate) fn is_marked(&self) -> bool {
        match self.0.origin {
            HEAP_CELL => self.state().gc_marked(),
            DUMPED_CELL => super::DUMP.is_marked(std::ptr::from_ref(self.0) as usize),
            origin => {
                debug_assert!(
                    origin == PURE_CELL || origin == PERMANENT_CELL,
                    "the mark of a freed string cell at {:#x} is read",
                    std::ptr::from_ref(self.0) as usize
                );
                true
            }
        }
    }

    /// alloc.c's `set_string_marked' after mark_object's test of
    /// `string_marked_p': true when the string was not yet marked.  A pure
    /// string is never marked (mark_object returns at PURE_P: it has no
    /// properties and nothing to trace), and neither is a permanent empty
    /// one, which no sweep would unmark.
    #[inline]
    pub(crate) fn mark(&self) -> bool {
        match self.0.origin {
            HEAP_CELL => {
                // mark_object's CHECK_ALLOCATED_AND_LIVE (live_string_p).
                debug_assert!(
                    // SAFETY: a cell of a string block.
                    unsafe { data_word(self.0) } != 0,
                    "a free string cell at {:#x} is marked",
                    std::ptr::from_ref(self.0) as usize
                );
                self.state().gc_mark()
            }
            DUMPED_CELL => super::DUMP.mark(std::ptr::from_ref(self.0) as usize),
            origin => {
                debug_assert!(
                    origin == PURE_CELL || origin == PERMANENT_CELL,
                    "a freed string cell at {:#x} is marked",
                    std::ptr::from_ref(self.0) as usize
                );
                false
            }
        }
    }
}

pub(super) fn empty_string_at(address: usize) -> Option<*mut StringCell> {
    (address != 0 && (address == EMPTY_UNIBYTE.get() || address == EMPTY_MULTIBYTE.get()))
        .then_some(address as *mut StringCell)
}

/// alloc.c's empty_unibyte_string and empty_multibyte_string.
#[inline]
fn empty_string(multibyte: bool) -> StringObjectRef {
    let address = if multibyte {
        EMPTY_MULTIBYTE.get()
    } else {
        EMPTY_UNIBYTE.get()
    };
    let address = if address == 0 {
        make_empty_string(multibyte)
    } else {
        address
    };
    // SAFETY: the runtime's permanent allocated empty string cell.
    unsafe { StringObjectRef::from_raw(address as *mut StringCell) }
}

/// init_strings' empty string of MULTIBYTE, made once for the runtime.  A
/// thread without the runtime has none (see `alloc::Frontier'): it takes
/// the runtime, and the runtime's empty strings, first.
#[cold]
#[inline(never)]
fn make_empty_string(multibyte: bool) -> usize {
    let slot = if multibyte {
        &EMPTY_MULTIBYTE
    } else {
        &EMPTY_UNIBYTE
    };
    if crate::lisp::runtime::took_runtime() && slot.get() != 0 {
        return slot.get();
    }
    let state = SharedStringState::empty(multibyte);
    // Dumped empty strings retain their singleton identities, but are not
    // PURE_P at runtime: the first purecopy must allocate a new header.
    let mut cell = StringCell::new(state);
    cell.origin = PERMANENT_CELL;
    let address = Box::into_raw(Box::new(cell)) as usize;
    slot.set(address);
    address
}

thread_local! {
    /// alloc.c's `string_free_list', and `string_block' with
    /// `string_block_index': the cells of the OS thread that holds the
    /// runtime (see `alloc::Frontier').
    static FREE_LIST: Cell<*mut StringCell> = const { Cell::new(std::ptr::null_mut()) };
    static BUMP_NEXT: Cell<usize> = const { Cell::new(0) };
    static BUMP_END: Cell<usize> = const { Cell::new(0) };
    /// alloc.c's staticpro'd empty_unibyte_string and
    /// empty_multibyte_string, permanent cells (0 until made), the
    /// runtime's: given and returned with the frontier, so that no OS
    /// thread without the runtime borrows them.
    static EMPTY_UNIBYTE: Cell<usize> = const { Cell::new(0) };
    static EMPTY_MULTIBYTE: Cell<usize> = const { Cell::new(0) };
}

/// The strings' share of `alloc::Frontier': the headers' and the current
/// small data blocks'.
pub(super) struct Frontier([usize; 5], data::Frontier);

impl Frontier {
    pub(super) const EMPTY: Self = Self([0; 5], data::Frontier::EMPTY);

    pub(super) fn take() -> Self {
        Self(
            [
                FREE_LIST.replace(std::ptr::null_mut()) as usize,
                BUMP_NEXT.replace(0),
                BUMP_END.replace(0),
                EMPTY_UNIBYTE.replace(0),
                EMPTY_MULTIBYTE.replace(0),
            ],
            data::Frontier::take(),
        )
    }

    /// The cells it gives next (the free list's head, the bump region's)
    /// and the current small data blocks.
    #[cfg(test)]
    pub(super) fn cells(&self) -> [usize; 5] {
        let [free, next, end, _, _] = self.0;
        let [small, pure, image] = self.1.blocks();
        [free, if next < end { next } else { 0 }, small, pure, image]
    }

    pub(super) fn install(self) {
        let [free, next, end, unibyte, multibyte] = self.0;
        FREE_LIST.set(free as *mut StringCell);
        BUMP_NEXT.set(next);
        BUMP_END.set(end);
        EMPTY_UNIBYTE.set(unibyte);
        EMPTY_MULTIBYTE.set(multibyte);
        self.1.install();
    }
}

/// How many times a string whose bytes were verified as code has been
/// borrowed to change (its state `Current' turned `Stale'): a cache of
/// programs that holds the count it was filled at holds only current code
/// while the count stays the same.
static CODE_CHANGES: AtomicUsize = AtomicUsize::new(0);

/// The count of `CODE_CHANGES'.
#[inline(always)]
pub(crate) fn code_changes() -> usize {
    CODE_CHANGES.load(Ordering::Relaxed)
}
static LIVE_STRINGS: AtomicUsize = AtomicUsize::new(0);
static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static LIVE_SPANS: AtomicUsize = AtomicUsize::new(0);

/// The next string header takes a new block (see `ImageRegion').
pub(super) fn abandon_allocation_frontier() {
    FREE_LIST.set(std::ptr::null_mut());
    BUMP_NEXT.set(BUMP_END.get());
}

/// Ordinary constructors canonicalize empties; restoration and purecopy
/// allocate distinct headers, as their GNU C paths require.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StringAllocation {
    Ordinary,
    /// An image object's copy, which is not consing: the image's own
    /// strings are adopted where it holds them
    /// (`adopt_image_string_blocks'), so only the tests' graph copier
    /// makes these.
    #[cfg_attr(not(test), allow(dead_code))]
    Restored,
    Pure,
}

/// Return an incompletely constructed header to the arena on an allocation
/// error or unwind. The content guard is dropped first, so no reference to
/// the cell remains when its first word becomes a free-list link.
struct StringConstruction(*mut StringCell);

impl Drop for StringConstruction {
    fn drop(&mut self) {
        // SAFETY: the initializer has released its exclusive guard. The
        // initialized state owns either empty data or a complete sdata entry.
        unsafe {
            let cell = self.0;
            std::ptr::drop_in_place((*cell).state.get());
            set_free(cell);
            cell.cast::<*mut StringCell>().write(FREE_LIST.get());
            FREE_LIST.set(cell);
        }
    }
}

/// Allocate the stable header before constructing its data. The initializer
/// sees the final header address and cannot move its state into host storage.
pub(crate) fn allocate_string<E>(
    characters: usize,
    multibyte: bool,
    kind: StringAllocation,
    initialize: impl FnOnce(&mut SharedStringState) -> Result<(), E>,
) -> Result<StringObjectRef, E> {
    if kind == StringAllocation::Ordinary && characters == 0 {
        return Ok(empty_string(multibyte));
    }
    let cell = take_cell();
    // SAFETY: initialize a valid empty header before exposing its final
    // address. The construction guard also rejects reentrant collection.
    unsafe { cell.write(StringCell::new(SharedStringState::empty(multibyte))) };
    let construction = StringConstruction(cell);
    let handle = unsafe {
        (*cell).borrows.set(-1);
        guard_taken();
        let mut guard = StringBorrowMut(&*cell);
        initialize(&mut guard)?;
        drop(guard);
        if kind == StringAllocation::Pure {
            (*cell).origin = PURE_CELL;
        }
        StringObjectRef::from_raw(cell)
    };
    let state = handle.borrow();
    assert_eq!(state.len(), characters);
    assert_eq!(state.is_multibyte(), multibyte);
    if kind == StringAllocation::Pure {
        assert!(
            !state.props.has_intervals(),
            "pure strings have no intervals"
        );
    } else {
        if kind == StringAllocation::Ordinary {
            // alloc.c:make_clear_multibyte_string: allocate_string's
            // `++strings_consed' and `string_chars_consed += nbytes'.
            // Restored image strings are pdumper's objects, not consing.
            super::counters::tally(&super::counters::STRINGS_CONSED, 1);
            super::counters::tally(
                &super::counters::STRING_CHARS_CONSED,
                state.storage_bytes() as i64,
            );
        }
        super::super::types::note_string_allocation(state.storage_bytes());
        LIVE_STRINGS.store(LIVE_STRINGS.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
        LIVE_BYTES.store(
            LIVE_BYTES.load(Ordering::Relaxed) + state.storage_bytes(),
            Ordering::Relaxed,
        );
        LIVE_SPANS.store(
            LIVE_SPANS.load(Ordering::Relaxed) + state.props.interval_count(),
            Ordering::Relaxed,
        );
    }
    drop(state);
    std::mem::forget(construction);
    Ok(handle)
}

/// A free cell: the free list's head, else the next cell of the newest
/// block.
#[inline(always)]
fn take_cell() -> *mut StringCell {
    let head = FREE_LIST.get();
    if head.is_null() {
        let next = BUMP_NEXT.get();
        if next < BUMP_END.get() {
            BUMP_NEXT.set(next + STRING_CELL_SIZE);
            next as *mut StringCell
        } else {
            let block = new_block(BlockKind::String);
            BUMP_NEXT.set(block + STRING_CELL_SIZE);
            BUMP_END.set(block + STRINGS_PER_BLOCK * STRING_CELL_SIZE);
            block as *mut StringCell
        }
    } else {
        // SAFETY: a free cell's first word is the free list link.
        FREE_LIST.set(unsafe { head.cast::<*mut StringCell>().read() });
        head
    }
}

/// The image's strings are this allocator's string cells, written whole by
/// the dumper and used where the loader maps them, as pdumper.c's dump
/// holds its objects in their runtime form (see `adopt_image_cons_blocks'):
/// a block of `IMAGE_STRING_BLOCK_BYTES', its `STRINGS_PER_BLOCK' cells
/// first, the image's strings numbered in that order.
pub(crate) const IMAGE_STRING_BLOCK_BYTES: usize = 4096;
pub(crate) const IMAGE_STRINGS_PER_BLOCK: usize = STRINGS_PER_BLOCK;
const _: () = assert!(STRINGS_PER_BLOCK * STRING_CELL_SIZE <= IMAGE_STRING_BLOCK_BYTES);

/// The offset of image string INDEX from the start of the image's blocks.
pub(crate) const fn image_string_offset(index: usize) -> usize {
    (index / STRINGS_PER_BLOCK) * IMAGE_STRING_BLOCK_BYTES
        + (index % STRINGS_PER_BLOCK) * STRING_CELL_SIZE
}

/// The bytes the image's blocks of COUNT strings take.
pub(crate) const fn image_string_bytes(count: usize) -> usize {
    count.div_ceil(STRINGS_PER_BLOCK) * IMAGE_STRING_BLOCK_BYTES
}

/// pdumper's mapped strings: the COUNT cells of the image's string blocks
/// at START become allocated strings of image blocks, as the dump's
/// objects are the heap's once it is mapped (nothing is allocated or
/// counted for them, and the collector never frees their storage).  STATE
/// makes each cell's state from lisp.h's four words as the dumper wrote
/// them -- the size, the byte size, and the image offsets of the
/// properties record and of the data -- or refuses the image, in which
/// case no block is adopted.  A cell's properties are empty until the
/// loader gives it its own.  The cells after the last, to the end of its
/// block, are made free cells, their data null whatever the image holds
/// there (on no free list: the image's blocks are never allocated from).
///
/// # Safety
/// START is aligned to a block and the `image_string_bytes' bytes from it
/// are writable for the life of the process, and no other block overlaps
/// them; every state STATE makes owns its data as an allocated string's
/// state does.
pub(crate) unsafe fn adopt_image_string_blocks<E>(
    start: *mut u8,
    count: usize,
    mut state: impl FnMut(usize, [u64; 4]) -> Result<SharedStringState, E>,
) -> Result<(), E> {
    let start = start as usize;
    assert!(
        start.is_multiple_of(super::BLOCK_ALIGN),
        "unaligned image strings"
    );
    for index in 0..count {
        let cell = (start + image_string_offset(index)) as *mut StringCell;
        // SAFETY: the caller's contract: a cell of the blocks, whose first
        // four words the dumper wrote, written whole once its state is
        // made.
        unsafe {
            let words = cell.cast::<[u64; 4]>().read();
            let state = state(index, words)?;
            cell.write(StringCell {
                state: UnsafeCell::new(state),
                borrows: Cell::new(0),
                origin: DUMPED_CELL,
                code: Cell::new(CodeState::Unverified as u8),
            });
        }
    }
    let mut blocks = Vec::with_capacity(count.div_ceil(STRINGS_PER_BLOCK));
    for block in 0..count.div_ceil(STRINGS_PER_BLOCK) {
        let base = start + block * IMAGE_STRING_BLOCK_BYTES;
        for index in (count - block * STRINGS_PER_BLOCK).min(STRINGS_PER_BLOCK)..STRINGS_PER_BLOCK {
            let cell = (base + index * STRING_CELL_SIZE) as *mut StringCell;
            // SAFETY: an unused cell of the block.
            unsafe { set_free(cell) };
        }
        blocks.push((base, STRINGS_PER_BLOCK * STRING_CELL_SIZE));
    }
    super::register_image_blocks(BlockKind::String, &blocks);
    Ok(())
}

/// Make every cell of a fresh block a free one, as alloc.c's
/// allocate_string does for a new string_block (`s->u.s.data = NULL').
///
/// # Safety
/// START is a newly allocated string block, with no initialized payloads.
pub(super) unsafe fn init_block(start: usize) {
    for index in 0..STRINGS_PER_BLOCK {
        // SAFETY: inside the block, which holds no string yet.
        unsafe { set_free((start + index * STRING_CELL_SIZE) as *mut StringCell) };
    }
}

/// alloc.c's `live_string_holding': the allocated cell containing
/// ADDRESS, or None (`s->u.s.data != NULL').
///
/// # Safety
/// START is a registered string block; every cell's data word is
/// initialized.
pub(super) unsafe fn live_string_holding(start: usize, address: usize) -> Option<*mut StringCell> {
    let index = (address - start) / STRING_CELL_SIZE;
    if index >= STRINGS_PER_BLOCK {
        return None;
    }
    let cell = (start + index * STRING_CELL_SIZE) as *mut StringCell;
    // SAFETY: inside the block; the data word is a word even in free cells.
    (unsafe { data_word(cell) } != 0).then_some(cell)
}

/// A Rust borrow may live in host storage outside the conservative stack.
/// Return those roots before alloc.c's mark/weak-table/sweep sequence so the
/// ordinary string tracer also retains their property values. No registry or
/// lookup is added to string access; this scan belongs to collection.
///
/// A live exclusive guard may expose an `&mut SharedStringState`. Reject the
/// collection before its mark phase begins instead of reading through that
/// reference or discovering the conflict after other objects were swept.
pub(crate) fn borrowed_string_roots() -> Vec<Value> {
    // With no guard alive no cell is borrowed: the walk below, a read of
    // every string cell, is left to checked builds, which confirm it.
    let guards_live = string_guards_live();
    if !guards_live && !cfg!(debug_assertions) {
        return Vec::new();
    }
    let mut roots = Vec::new();
    let mut inspect = |cell: *mut StringCell| {
        // SAFETY: a cell's data word is initialized even in free cells. The
        // remaining metadata is read only for allocated cells; no string
        // payload is accessed while checking for an exclusive borrow.
        unsafe {
            if data_word(cell) != 0 {
                let count = (*cell).borrows.get();
                assert!(
                    count >= 0,
                    "cannot collect while a string is mutably borrowed"
                );
                if count > 0 {
                    roots.push(Value::StringObject(StringObjectRef::from_raw(cell)));
                }
            }
        }
    };
    for start in blocks_of(BlockKind::String) {
        for index in 0..STRINGS_PER_BLOCK {
            inspect((start + index * STRING_CELL_SIZE) as *mut StringCell);
        }
    }
    for address in [EMPTY_UNIBYTE.get(), EMPTY_MULTIBYTE.get()] {
        if address != 0 {
            inspect(address as *mut StringCell);
        }
    }
    debug_assert!(
        guards_live || roots.is_empty(),
        "a borrowed string with no live guard counted"
    );
    roots
}

/// alloc.c's `sweep_strings', the first of gc_sweep's sweeps: a cell whose
/// data is null was on the free list and goes there again; a marked
/// string is kept and unmarked (XUNMARK_STRING) before its bytes are
/// counted; an unmarked one is freed, its data null from then on.  The
/// free list is rebuilt from every free cell, and a block holding nothing
/// but free cells is given back once more than a block's worth of free
/// cells is at hand.  Every block outside the image's mapped ones is read
/// at every collection, the ones an image's load allocated among them, as
/// alloc.c sweeps all that is not its dump; their strings stay out of the
/// census and their freed cells off the free list.  Then
/// free_large_strings and compact_small_strings (`data::sweep'), which
/// read sizes that carry no mark by then.  Returns gcstat's
/// `total_free_strings': the free cells of the blocks it kept.
pub(crate) fn sweep_strings() -> usize {
    let mut free_list = std::ptr::null_mut();
    let mut free_count = 0;
    let (mut strings, mut bytes, mut spans) = (0, 0, 0);
    let mut released = Vec::new();
    for (start, image_block) in sweep_blocks_of(BlockKind::String) {
        let limit = if BUMP_END.get() == start + STRINGS_PER_BLOCK * STRING_CELL_SIZE {
            (BUMP_NEXT.get() - start) / STRING_CELL_SIZE
        } else {
            STRINGS_PER_BLOCK
        };
        let previous_chain = free_list;
        let mut block_free = 0;
        for index in 0..limit {
            let cell = (start + index * STRING_CELL_SIZE) as *mut StringCell;
            // SAFETY: every cell's data word is initialized; other fields
            // are read only after confirming the cell contains an
            // allocated object, and no mutable guard is alive.
            unsafe {
                if data_word(cell) != 0 {
                    if (*cell).origin == PURE_CELL {
                        continue;
                    }
                    let state = &*(*cell).state.get();
                    if state.gc_unmark() {
                        // An image object stays out of gcstat's object
                        // totals, as a dumped one does.
                        if !image_block {
                            strings += 1;
                            bytes += state.storage_bytes();
                            spans += state.props.interval_count();
                        }
                        continue;
                    }
                    debug_assert_eq!((*cell).borrows.get(), 0, "unmarked string borrow");
                    if (*cell).code.get() != CodeState::Unverified as u8 {
                        crate::lisp::bytecode::verify::forget(cell as usize);
                    }
                    std::ptr::drop_in_place((*cell).state.get());
                    if cfg!(debug_assertions) {
                        // What a reader of the freed string would meet: a
                        // borrow count no guard can be taken on.
                        std::ptr::write_bytes(cell.cast::<u8>(), 0xA5, STRING_CELL_SIZE);
                    }
                    set_free(cell);
                }
                block_free += 1;
                if image_block {
                    continue;
                }
                cell.cast::<*mut StringCell>().write(free_list);
            }
            free_list = cell;
        }
        if image_block {
            if block_free == STRINGS_PER_BLOCK {
                released.push(start);
            }
        } else if block_free == STRINGS_PER_BLOCK && free_count > STRINGS_PER_BLOCK {
            free_list = previous_chain;
            released.push(start);
        } else {
            free_count += block_free;
        }
    }
    FREE_LIST.set(free_list);
    for start in released {
        release_block(start, BlockKind::String);
    }
    data::sweep();
    LIVE_STRINGS.store(strings, Ordering::Relaxed);
    LIVE_BYTES.store(bytes, Ordering::Relaxed);
    LIVE_SPANS.store(spans, Ordering::Relaxed);
    free_count
}

/// `super::every_mark_bit_clear' for the strings: no string of a block
/// and neither permanent empty string carries `ARRAY_MARK_FLAG' in its
/// size word.
#[cfg(test)]
pub(super) fn every_mark_bit_clear() -> bool {
    let unmarked = |cell: *const StringCell| {
        // SAFETY: a cell of a registered string block or a permanent empty
        // string: its data word is initialized, and the size word of one
        // that holds a string is read as the collector reads it.
        unsafe { data_word(cell) == 0 || !(*(*cell).state.get()).gc_marked() }
    };
    blocks_of(BlockKind::String).into_iter().all(|start| {
        (0..STRINGS_PER_BLOCK)
            .all(|index| unmarked((start + index * STRING_CELL_SIZE) as *const StringCell))
    }) && [EMPTY_UNIBYTE.get(), EMPTY_MULTIBYTE.get()]
        .into_iter()
        .all(|address| address == 0 || unmarked(address as *const StringCell))
}

/// For tests: the cells of the image's mapped string blocks that hold a
/// string, and the ones that are free.
#[cfg(test)]
pub(crate) fn mapped_string_cells() -> [usize; 2] {
    // The blocks are the runtime's (`alloc::live_conses').
    crate::lisp::runtime::ensure_held();
    let mut cells = [0; 2];
    for start in super::mapped_blocks_of(BlockKind::String) {
        for index in 0..STRINGS_PER_BLOCK {
            let address = start + index * STRING_CELL_SIZE;
            // SAFETY: a registered string block.
            let found = unsafe { live_string_holding(start, address) };
            cells[usize::from(found.is_none())] += 1;
        }
    }
    cells
}

pub(crate) fn live_string_object_census() -> (usize, usize, usize) {
    // The books are the runtime's (`alloc::live_conses').
    crate::lisp::runtime::ensure_held();
    (
        LIVE_STRINGS.load(Ordering::Relaxed),
        LIVE_BYTES.load(Ordering::Relaxed),
        LIVE_SPANS.load(Ordering::Relaxed),
    )
}

#[cfg(test)]
mod tests {
    use crate::lisp::eval::Interpreter;
    use crate::lisp::types::{Env, Kind, Value};
    use crate::lisp::{json, primitives};

    // The witnessed string is made in a frame of its own, cleared before
    // the collection that expects it dead, and kept as its word's
    // complement: no word of the test's names it.
    #[inline(never)]
    fn witnessed_string(interpreter: &mut Interpreter, table: &Value) -> usize {
        let string = primitives::call(
            interpreter,
            "make-string",
            &[Value::Integer(5), Value::Integer(120)],
            &mut Env::new(),
        )
        .expect("make a string");
        primitives::call(
            interpreter,
            "puthash",
            &[string, Value::T, *table],
            &mut Env::new(),
        )
        .expect("witness the string");
        !string.word()
    }

    #[inline(never)]
    fn witnesses_after_collection(interpreter: &mut Interpreter, table: &Value) -> usize {
        crate::lisp::alloc::clobber_stack();
        let Kind::HashTable(id) = table.kind() else {
            panic!("a hash table");
        };
        primitives::call(interpreter, "garbage-collect", &[], &mut Env::new()).expect("collect");
        id.count()
    }

    /// The word of `u.s.data', lisp.h's fourth word of a Lisp_String, in
    /// the string cell whose word's complement is COMPLEMENT, read as a
    /// word whatever the cell holds.
    #[inline(never)]
    fn data_word(complement: usize) -> usize {
        let cell = (!complement & !7) as *const usize;
        // SAFETY: a cell of a registered string block, allocated or free;
        // its first four words are words in either state.
        unsafe { cell.add(3).read() }
    }

    /// Whether the conservative scan takes that cell's word for a string
    /// (alloc.c's live_string_holding).
    #[inline(never)]
    fn scan_finds(complement: usize) -> bool {
        crate::lisp::alloc::conservative_value(!complement).is_some()
    }

    #[inline(never)]
    fn kept_string(interpreter: &mut Interpreter, table: &Value, holder: &str) {
        let string = primitives::call(
            interpreter,
            "make-string",
            &[Value::Integer(5), Value::Integer(107)],
            &mut Env::new(),
        )
        .expect("make a string");
        let Kind::StringObject(text) = string.kind() else {
            panic!("a string");
        };
        assert!(
            !text.mark_bit().is_marked(),
            "allocate_string makes a string unmarked"
        );
        primitives::call(
            interpreter,
            "puthash",
            &[string, Value::T, *table],
            &mut Env::new(),
        )
        .expect("witness the string");
        interpreter.set_global_binding(holder, string);
    }

    /// The length of the string HOLDER holds, read in a frame of its own.
    #[inline(never)]
    fn held_length(interpreter: &Interpreter, holder: &str) -> usize {
        let held = interpreter
            .global_binding_value(holder)
            .expect("the holder's value");
        let Kind::StringObject(text) = held.kind() else {
            panic!("a string");
        };
        text.borrow().len()
    }

    #[test]
    fn the_sweep_that_keeps_a_string_clears_its_mark() {
        // alloc.c:sweep_strings, of a string whose size word carries
        // ARRAY_MARK_FLAG: "String is live; unmark it and its intervals.
        // XUNMARK_STRING (s);" -- the string it keeps is unmarked again,
        // so its length reads as it was made and the next collection
        // frees it once nothing holds it.
        let _runtime = crate::Runtime::lock();
        let mut interpreter = Interpreter::new();
        let table = json::make_hash_table(&mut interpreter, "eq", Vec::new());
        let Kind::HashTable(id) = table.kind() else {
            panic!("a hash table");
        };
        id.set_weakness(1);
        interpreter.set_global_binding("kept-string-witnesses", table);
        kept_string(&mut interpreter, &table, "kept-string-holder");
        for _ in 0..2 {
            assert_eq!(
                witnesses_after_collection(&mut interpreter, &table),
                1,
                "the string a variable holds is kept"
            );
            assert!(
                crate::lisp::alloc::every_mark_bit_clear(),
                "the sweep left no string marked"
            );
            assert_eq!(
                held_length(&interpreter, "kept-string-holder"),
                5,
                "its length is as it was made"
            );
        }
        interpreter.set_global_binding("kept-string-holder", Value::Nil);
        assert_eq!(
            witnesses_after_collection(&mut interpreter, &table),
            0,
            "the string nothing holds is freed by the next collection"
        );
    }

    #[test]
    fn the_permanent_empty_strings_are_never_marked_and_always_survive() {
        // alloc.c's init_strings makes empty_unibyte_string and
        // empty_multibyte_string pure strings: mark_object returns at
        // PURE_P before it sets a mark, and survives_gc_p answers true of
        // a pure object.  The two here are in no block, so no sweep would
        // clear a mark in their size words: none is ever set, and a weak
        // table keeps the entry of one whatever else holds it.
        let _runtime = crate::Runtime::lock();
        let mut interpreter = Interpreter::new();
        let table = json::make_hash_table(&mut interpreter, "eq", Vec::new());
        let Kind::HashTable(id) = table.kind() else {
            panic!("a hash table");
        };
        id.set_weakness(1);
        interpreter.set_global_binding("empty-string-witnesses", table);
        for multibyte in [false, true] {
            let empty = Value::StringObject(super::empty_string(multibyte));
            let Kind::StringObject(text) = empty.kind() else {
                panic!("a string");
            };
            assert!(text.is_empty_singleton() && !text.is_pure());
            assert!(
                text.mark_bit().is_marked(),
                "survives_gc_p of a permanent empty string"
            );
            assert!(
                !text.mark_bit().mark(),
                "a permanent empty string is not marked"
            );
            primitives::call(
                &mut interpreter,
                "puthash",
                &[empty, Value::T, table],
                &mut Env::new(),
            )
            .expect("witness the empty string");
        }
        for _ in 0..2 {
            assert_eq!(
                witnesses_after_collection(&mut interpreter, &table),
                2,
                "both empty strings survive"
            );
            assert!(
                crate::lisp::alloc::every_mark_bit_clear(),
                "neither empty string's size word carries a mark"
            );
        }
        for multibyte in [false, true] {
            assert_eq!(super::empty_string(multibyte).borrow().len(), 0);
        }
    }

    /// The address of the bytes of the string the global NAME holds.
    fn data_of(interpreter: &Interpreter, name: &str) -> usize {
        let value = interpreter
            .global_binding_value(name)
            .expect("the variable's value");
        let Kind::StringObject(text) = value.kind() else {
            panic!("{name} holds a string");
        };
        text.borrow().bytes().as_ptr() as usize
    }

    #[test]
    fn strings_read_in_place_after_a_compaction_moved_them() {
        // alloc.c:compact_small_strings moves the data of every string
        // after a dead one, as SDATA's readers expect: each reads SDATA
        // again after anything that can collect.  The strings read here
        // were made between six hundred others, which die before the
        // collection, so their data moves; then obarray's comparison
        // (intern-soft), Fkeywordp, concat_to_string (its counts, its
        // unibyte-to-multibyte copy and its intervals), Fstring_equal,
        // Fget_buffer's comparison of names and an uninterned symbol's
        // name read them where they are now.  GNU 30.2 prints the same
        // list for this program (`emacs -Q --batch'), with dotimes and
        // push for the loops.  Run as well with EMAXX_GC_VERIFY=1.
        let _runtime = crate::Runtime::lock();
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        crate::test_support::eval_lisp(
            &mut interpreter,
            &mut environment,
            r#"(let ((n 300))
                 (setq a4-junk nil a4-junk-after nil)
                 (while (> n 0) (setq a4-junk (cons (make-string 30 ?j) a4-junk) n (1- n)))
                 (setq a4-name (concat "a4-moved-" "name")
                       a4-sym (intern a4-name)
                       a4-key-name (concat ":a4-moved-" "key")
                       a4-key (intern a4-key-name)
                       a4-uni (concat "GREEK \310SMALL\377 " "x")
                       a4-multi (string #x3b1 #x3b2)
                       a4-prop (propertize (concat "pro" "p") 'face 'bold)
                       a4-bufname (concat "a4 moved " "buffer")
                       a4-buf (get-buffer-create a4-bufname)
                       a4-uninterned-name (concat "a4-moved-" "uninterned")
                       a4-uninterned (make-symbol a4-uninterned-name)
                       n 300)
                 (while (> n 0)
                   (setq a4-junk-after (cons (make-string 30 ?k) a4-junk-after) n (1- n)))
                 (setq a4-junk nil a4-junk-after nil))"#,
        )
        .expect("make the strings");
        let watched = [
            "a4-name",
            "a4-key-name",
            "a4-uni",
            "a4-multi",
            "a4-prop",
            "a4-bufname",
            "a4-uninterned-name",
        ];
        let before = watched.map(|name| data_of(&interpreter, name));
        crate::lisp::alloc::clobber_stack();
        let result = crate::test_support::eval_lisp(
            &mut interpreter,
            &mut environment,
            r#"(progn
                 (garbage-collect)
                 (let ((both (concat a4-uni a4-multi))
                       (props (concat a4-uni a4-prop)))
                   (list (eq (intern-soft (concat "a4-moved-" "name")) a4-sym)
                         (keywordp a4-key)
                         (multibyte-string-p both) (append both nil)
                         (append props nil) (text-properties-at 15 props)
                         (text-properties-at 14 props)
                         (string-equal a4-uni (copy-sequence a4-uni))
                         (string-equal a4-multi a4-uni)
                         (eq (get-buffer (concat "a4 moved " "buffer")) a4-buf)
                         (symbol-name a4-uninterned)
                         (format "%S" a4-uninterned))))"#,
        )
        .expect("read the strings");
        let after = watched.map(|name| data_of(&interpreter, name));
        for ((name, before), after) in watched.iter().zip(before).zip(after) {
            assert_ne!(before, after, "{name}'s data moved");
        }
        assert_eq!(
            result.to_string(),
            "(t t t (71 82 69 69 75 32 4194248 83 77 65 76 76 4194303 32 120 945 946) \
             (71 82 69 69 75 32 200 83 77 65 76 76 255 32 120 112 114 111 112) (face bold) \
             nil t nil t \"a4-moved-uninterned\" \"a4-moved-uninterned\")"
        );
    }

    #[test]
    fn a_freed_string_s_data_is_null() {
        // alloc.c:sweep_strings puts an unmarked string on the free list
        // with `s->u.s.data = NULL' ("Reset the strings's `data' member so
        // that we know it's free"), allocate_string gives every string of
        // a new block the same ("Every string on a free list should have
        // NULL data pointer"), and live_string_holding takes a cell for a
        // string only if `s->u.s.data' is not null.
        // What the cell holds is read with the runtime held, so that no
        // other thread's string takes the freed cell, and judged once the
        // runtime is given back.
        let (made, freed, witnesses) = {
            let _runtime = crate::Runtime::lock();
            let mut interpreter = Interpreter::new();
            let table = json::make_hash_table(&mut interpreter, "eq", Vec::new());
            let Kind::HashTable(id) = table.kind() else {
                panic!("a hash table");
            };
            id.set_weakness(1);
            interpreter.set_global_binding("null-data-witnesses", table);
            let string = witnessed_string(&mut interpreter, &table);
            let made = (data_word(string), scan_finds(string));
            let witnesses = witnesses_after_collection(&mut interpreter, &table);
            (made, (data_word(string), scan_finds(string)), witnesses)
        };
        assert_ne!(made.0, 0, "a string's data is its bytes");
        assert!(made.1, "the live cell is found");
        assert_eq!(witnesses, 0, "the string nothing holds is freed");
        assert_eq!(freed.0, 0, "the freed cell's data is null");
        assert!(!freed.1, "live_string_holding refuses the freed cell");
    }
}
