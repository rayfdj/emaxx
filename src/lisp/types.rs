#![allow(dead_code)]

pub use crate::lisp::alloc::vectors::{NativeFunctionRef, NativeUnitRef};

pub use crate::lisp::alloc::vectors::{CharTableRef, HashTableRef, SubCharTableRef};
pub use crate::lisp::native_comp::abi::BuiltinRef;
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use std::fmt;
use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    hash::{BuildHasherDefault, Hasher},
    iter::FromIterator,
    ops::Deref,
    ptr::NonNull,
};

const UNINTERNED_SYMBOL_MARKER: &str = "\u{1F}";
/// The marker as a character: `str::contains' with a one-character pattern
/// scans with memchr, where the string pattern walked the bytes one by one
/// on every name-to-id resolution (a tenth of a tight interpreted loop).
const UNINTERNED_SYMBOL_MARKER_CHAR: char = '\u{1F}';
const OBARRAY_SYMBOL_MARKER: &str = "\u{1E}";
const OBARRAY_SYMBOL_MARKER_CHAR: char = '\u{1E}';

/// Hashes an object address or identity word for the bridge's index maps.
///
/// The key is already unique, but hashbrown takes its bucket from the low
/// bits and its control tag from the top seven: aligned heap addresses share
/// their low bits and every user-space address shares its high bits, so the
/// raw word made every entry probe the same few buckets under one tag.  The
/// finalizer mixes the word (splitmix64's) before hashbrown sees it.  This
/// is bridge indexing only; Lisp hash semantics live in the fns.c-compatible
/// primitives.
#[derive(Default)]
pub(crate) struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        // One multiply spreads a dense id or an aligned address into the
        // high bits hashbrown's control bytes read; folding them back down
        // gives the bucket index bits of a pointer's zero low bits as well.
        let mixed = self.0.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        mixed ^ (mixed >> 32)
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut value = 0_u64;
        for (index, byte) in bytes.iter().take(8).enumerate() {
            value |= u64::from(*byte) << (index * 8);
        }
        self.0 = value;
    }

    fn write_usize(&mut self, value: usize) {
        self.0 = value as u64;
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }

    fn write_u32(&mut self, value: u32) {
        self.0 = u64::from(value);
    }
}

pub(crate) type IdentityBuildHasher = BuildHasherDefault<IdentityHasher>;

/// alloc.c's `gcs_done': the collections done in the process, a count
/// that no object carries, raised when a collection's sweeps are done.
static GCS_DONE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// alloc.c's `gcs_done': two reads agree when no collection ended between
/// them.
#[inline]
pub(crate) fn gcs_done() -> u32 {
    GCS_DONE.load(std::sync::atomic::Ordering::Relaxed)
}

/// alloc.c:garbage_collect's `gcs_done++', which follows gc_sweep.
pub(crate) fn count_collection_done() {
    GCS_DONE.store(
        gcs_done().wrapping_add(1),
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// Between a mark phase and the end of its sweeps (a checked build's
/// guard: a second mark phase in between would find the first's marks
/// still set and trace nothing below them, and the sweeps would keep
/// whatever the first alone had reached).
static GC_SWEEP_PENDING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(crate) fn set_sweep_pending(pending: bool) {
    GC_SWEEP_PENDING.store(pending, std::sync::atomic::Ordering::Relaxed);
}

/// A collection's mark phase begins: no object of the heap is marked, as
/// the last collection's sweeps left them.
pub(crate) fn begin_mark_phase() {
    debug_assert!(
        !GC_SWEEP_PENDING.load(std::sync::atomic::Ordering::Relaxed),
        "a mark phase began while the previous one's sweep is pending"
    );
    crate::lisp::alloc::begin_image_marks();
}

/// A handle to the single canonical Lisp string payload. Rust text is
/// converted only at construction; variable bindings copy this handle.
pub type SharedText = StringObjectRef;

impl SharedText {
    pub fn new(text: String) -> Self {
        // Host callers still use the existing raw-byte text convention.
        // This conversion happens once, before publishing the Lisp object.
        let multibyte = !text.is_ascii()
            && text.chars().any(|ch| {
                !crate::lisp::primitives::is_raw_byte_regex_char(ch) && u32::from(ch) > 127
            });
        StringObjectRef::from_text(text, Default::default(), multibyte, Vec::new())
    }

    pub fn into_string(self) -> String {
        self.borrow().text()
    }
}

impl PartialEq for SharedText {
    fn eq(&self, other: &Self) -> bool {
        if self.ptr_eq(other) {
            return true;
        }
        let left = self.borrow();
        let right = other.borrow();
        left.contents_equal(&right)
    }
}

impl Eq for SharedText {}

impl std::hash::Hash for SharedText {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let text = self.borrow();
        std::hash::Hash::hash(&text.len(), state);
        std::hash::Hash::hash(text.bytes(), state);
    }
}

impl From<String> for SharedText {
    fn from(text: String) -> Self {
        Self::new(text)
    }
}

impl From<&str> for SharedText {
    fn from(text: &str) -> Self {
        Self::from_host_str(text)
    }
}

impl From<&String> for SharedText {
    fn from(text: &String) -> Self {
        Self::from(text.as_str())
    }
}

impl FromIterator<char> for SharedText {
    fn from_iter<T: IntoIterator<Item = char>>(iter: T) -> Self {
        String::from_iter(iter).into()
    }
}

impl<'a> FromIterator<&'a char> for SharedText {
    fn from_iter<T: IntoIterator<Item = &'a char>>(iter: T) -> Self {
        iter.into_iter().copied().collect::<String>().into()
    }
}

impl From<SharedText> for String {
    fn from(text: SharedText) -> Self {
        text.into_string()
    }
}

impl From<&SharedText> for String {
    fn from(text: &SharedText) -> Self {
        text.borrow().text()
    }
}

pub(crate) mod obarray;
pub(crate) mod symbols;

/// A symbol name shared by every live occurrence of the same interned name.
///
/// The ordinary-symbol table deliberately owns its entries for the owning
/// runtime thread's lifetime, matching the standard obarray's ownership in
/// Emaxx's single-threaded Lisp runtime.  Encoded
/// `make-symbol` names bypass the table so transient uninterned symbols are
/// still released when their last Lisp value dies.
/// A symbol: alloc.c's `struct Lisp_Symbol' in a symbol block, named by
/// its cell's address (`SymbolRef'), copied without a count.  The
/// interned ones are the obarray's (a root); an uninterned one lives
/// while something names it, and the sweep releases its registries.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct SymbolName(crate::lisp::alloc::SymbolRef);

impl SymbolName {
    /// The handle for a cell the allocator handed out (the conservative
    /// scan's).
    pub(crate) fn from_ref(cell: crate::lisp::alloc::SymbolRef) -> Self {
        Self(cell)
    }
}

/// The canonical table selected by the current editor entry. The table and
/// its Qsymbol/address references have the same owner; they cannot return an
/// object retained by a previous editor instance.
static INTERNED_SYMBOL_NAMES: symbols::InternedNames = symbols::InternedNames;

/// alloc.c's `sweep_symbols': an unmarked symbol is freed.  No table
/// maps an uninterned symbol's text back to it, so nothing else lets it go.
pub(crate) fn sweep_symbol_cells() {
    crate::lisp::alloc::sweep_symbols(|_| {});
}

impl SymbolName {
    pub fn intern(text: String) -> Self {
        Self::intern_with_lisp_name(text, None)
    }

    /// The runtime lookup key is not SYMBOL_NAME. GNU init_symbol retains
    /// the supplied Lisp string; internal C-string callers create that name
    /// only when the symbol is first allocated.
    pub(crate) fn intern_with_lisp_name(text: String, lisp_name: Option<Value>) -> Self {
        use obarray::Buckets;
        // One scan for both markers (a symbol name is short, so a plain
        // loop beats memchr's setup); a name without them, nearly every
        // one, is read for neither again.
        let marked = text.as_bytes().iter().any(|&byte| {
            byte == OBARRAY_SYMBOL_MARKER_CHAR as u8 || byte == UNINTERNED_SYMBOL_MARKER_CHAR as u8
        });
        if marked && text.contains(UNINTERNED_SYMBOL_MARKER_CHAR) {
            // An uninterned symbol is reached only through the objects that
            // hold it, as GNU's is; its marked text names no symbol.
            debug_assert!(
                false,
                "an uninterned symbol's marked text {text:?} interned"
            );
            let visible = visible_symbol_name(&text).to_owned();
            return Self::new_uninterned(
                lisp_name.unwrap_or_else(|| Value::String(SharedText::from(visible))),
                text,
            );
        }
        if marked && text.contains(OBARRAY_SYMBOL_MARKER) {
            // A private obarray's symbol is reached through its obarray's
            // buckets (`make_private'), as GNU's is; no table maps its
            // marked text back to it.
            debug_assert!(false, "a private obarray's marked text {text:?} interned");
            let lisp_name = lisp_name
                .unwrap_or_else(|| Value::String(SharedText::from(visible_symbol_name(&text))));
            return Self::make_private(text, lisp_name);
        }
        let lisp_name = lisp_name.filter(|name| matches!(name.kind(), Kind::StringObject(_)));
        INTERNED_SYMBOL_NAMES.with_borrow_mut(|names| {
            // oblookup by the bytes and characters of the Lisp name, or of
            // the text a C caller interns (intern_1, intern_c_multibyte).
            let found = match lisp_name {
                Some(name) => names.lookup_name(name).expect("a string name"),
                None => {
                    let (bytes, chars) = obarray::text_key(&text);
                    names.lookup(bytes, chars)
                }
            };
            let index = match found {
                Ok(name) => return name,
                Err(index) => index,
            };
            let lisp_name =
                lisp_name.unwrap_or_else(|| Value::String(SharedText::from(text.as_str())));
            let name = Self::allocate(text, lisp_name);
            Self::file_initial(names, name, index);
            name
        })
    }

    /// intern_sym in the initial obarray: NAME filed first in bucket INDEX.
    fn file_initial(names: &mut obarray::StandardBuckets, name: Self, index: usize) {
        use obarray::Buckets;
        name.cell()
            .set_interned(crate::lisp::alloc::SymbolInterned::InInitialObarray);
        // The name's bytes, read once: SREF (SYMBOL_NAME (sym), 0), and
        // whether this is the first symbol named nil or t.
        let (keyword, boolean) = name.with_name_bytes(|bytes| {
            let boolean = match bytes {
                b"nil" => Some(false),
                b"t" => Some(true),
                _ => None,
            };
            (bytes.first() == Some(&b':'), boolean)
        });
        if let Some(truth) = boolean {
            symbols::note_builtin_boolean(name, truth);
        }
        // lread.c:intern_sym initializes only keywords in the initial
        // obarray. Their value is this actual object, including after
        // it is removed and another symbol takes the same spelling.
        if keyword {
            name.cell().set_constant(true);
            name.cell()
                .flags
                .set(crate::lisp::eval::symbol_cell_flags::SPECIAL);
            name.cell().set_value(Value::Symbol(name));
        }
        names.insert(name, index);
    }

    /// pdumper's symbol of the initial obarray, mapped where the image
    /// holds it: filed in the bucket the lookup of its name ends at, as
    /// intern_sym files a new one.  Err with the symbol that already has
    /// the name.
    pub(crate) fn file_image(symbol: Self) -> Result<(), Self> {
        use obarray::Buckets;
        INTERNED_SYMBOL_NAMES.with_borrow_mut(|names| {
            match names
                .lookup_name(symbol.lisp_name())
                .expect("a string name")
            {
                Ok(existing) => Err(existing),
                Err(index) => {
                    symbol
                        .cell()
                        .set_interned(crate::lisp::alloc::SymbolInterned::InInitialObarray);
                    names.insert(symbol, index);
                    Ok(())
                }
            }
        })
    }

    /// The image loader's intern in the initial obarray: the symbol the
    /// Lisp string NAME names there, or a new one keeping KEY, text of the
    /// permanent image, as its host text.
    pub(crate) fn intern_image(name: Value, key: &'static str) -> Self {
        use obarray::Buckets;
        INTERNED_SYMBOL_NAMES.with_borrow_mut(|names| {
            let index = match names.lookup_name(name).expect("a string name") {
                Ok(symbol) => return symbol,
                Err(index) => index,
            };
            let symbol = Self::allocate_with_text(crate::lisp::alloc::SymbolText::image(key), name);
            Self::file_initial(names, symbol, index);
            symbol
        })
    }

    /// lread.c:intern_driver's new symbol for a private obarray, named
    /// LISP_NAME under the marked TEXT: an ordinary heap object, which the
    /// obarray's buckets hold (and the collector frees with them), never
    /// found again by its text, SYMBOL_INTERNED as intern_sym leaves it.
    pub(crate) fn make_private(text: String, lisp_name: Value) -> Self {
        let symbol = Self::allocate(text, lisp_name);
        symbol
            .cell()
            .set_interned(crate::lisp::alloc::SymbolInterned::Interned);
        symbol
    }

    /// `make_private' for a new symbol of the private obarray OBARRAY,
    /// with no host text: `host_text' builds the marked one if a reader asks
    /// (`make_fresh_obarray_symbol_name').
    pub(crate) fn make_private_pending(lisp_name: Value, obarray: u64) -> Self {
        let symbol = Self::allocate_with_text(
            crate::lisp::alloc::SymbolText::pending_private(obarray),
            lisp_name,
        );
        symbol
            .cell()
            .set_interned(crate::lisp::alloc::SymbolInterned::Interned);
        symbol
    }

    /// alloc.c's Fmake_symbol's allocation: a cell with no value, function
    /// or properties, keeping TEXT beside its LISP_NAME.
    fn allocate(text: String, lisp_name: Value) -> Self {
        Self::allocate_with_text(crate::lisp::alloc::SymbolText::owned(text), lisp_name)
    }

    pub(crate) fn allocate_with_text(
        text: crate::lisp::alloc::SymbolText,
        lisp_name: Value,
    ) -> Self {
        crate::lisp::native_comp::note_lisp_allocation(crate::lisp::eval::SYMBOL_SIZE);
        Self(crate::lisp::alloc::allocate_symbol(
            crate::lisp::alloc::SymbolCell {
                internal: text,
                lisp_name: Cell::new(lisp_name),
                function: Cell::new(Value::Nil),
                plist: Cell::new(Value::Nil),
                payload: Cell::new(Default::default()),
                next: Cell::new(None),
                flags: Cell::new(0),
                // init_symbol's SYMBOL_UNINTERNED and its gcmarkbit of 0.
                bits: Cell::new(0),
                state: Cell::new(0),
            },
        ))
    }

    /// Mark the symbol; true when it was not yet marked.
    #[inline]
    pub(crate) fn mark(&self) -> bool {
        self.0.mark()
    }

    /// alloc.c's `symbol_marked_p'.
    #[inline]
    pub(crate) fn is_marked(&self) -> bool {
        self.0.is_marked()
    }

    /// The interned symbol host TEXT names: oblookup in the initial
    /// obarray, or a private obarray's marked key among the private names;
    /// None for an uninterned key.
    #[inline]
    fn find_interned(text: &str) -> Option<Self> {
        use obarray::Buckets;
        // A primitive naming a symbol by its literal text presents the same
        // address on every call: the text is hashed once, not each time.
        // The slot's symbol answers while it is in the initial obarray:
        // Funintern leaves the slot (see `AddressNames').
        let key = (text.as_ptr() as usize) ^ (text.len() << 48);
        if let Some(symbol) = symbols::with_address_names(|cache| cache.get(key))
            && symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
            && symbol.host_text() == text
        {
            return Some(symbol);
        }
        let bytes = text.as_bytes();
        let chars = if obarray::plain_ascii(bytes) {
            bytes.len()
        } else if !is_visible_symbol_name(text) {
            return None;
        } else {
            text.chars().count()
        };
        let symbol = INTERNED_SYMBOL_NAMES.with_borrow(|names| names.lookup(bytes, chars).ok())?;
        symbols::with_address_names_mut(|cache| cache.insert(key, symbol));
        Some(symbol)
    }

    /// oblookup in the initial obarray of host TEXT; None for a marked key.
    #[inline]
    pub(crate) fn find_initial(text: &str) -> Option<Self> {
        use obarray::Buckets;
        let bytes = text.as_bytes();
        let chars = if obarray::plain_ascii(bytes) {
            bytes.len()
        } else if !is_visible_symbol_name(text) {
            return None;
        } else {
            text.chars().count()
        };
        INTERNED_SYMBOL_NAMES.with_borrow(|names| names.lookup(bytes, chars).ok())
    }

    /// The interned state for TEXT, without allocating when it exists.
    pub(crate) fn intern_str(text: &str) -> Self {
        if let Some(name) = Self::find_interned(text) {
            return name;
        }
        Self::intern(text.to_owned())
    }

    /// The existing object, without allocating: an initial-obarray
    /// symbol's.  A marked text names none: an uninterned or private
    /// obarray's symbol is reached through the objects that hold it, so a
    /// caller with such a text has lost its symbol on the way.
    pub(crate) fn find(text: &str) -> Option<Self> {
        debug_assert!(
            !text.contains(UNINTERNED_SYMBOL_MARKER_CHAR) && !text.contains(OBARRAY_SYMBOL_MARKER),
            "a marked text {text:?} looked up"
        );
        Self::find_interned(text)
    }

    /// Fintern in the initial obarray of host TEXT: oblookup, then on a
    /// miss intern_driver, which files a new symbol named by the string
    /// MAKE_NAME makes in the bucket the lookup ended at.  A marked key
    /// (a private obarray's or an uninterned symbol's) takes the general
    /// path.
    pub(crate) fn intern_initial_with(text: &str, make_name: impl FnOnce() -> Value) -> Self {
        use obarray::Buckets;
        let bytes = text.as_bytes();
        let chars = if obarray::plain_ascii(bytes) {
            bytes.len()
        } else if !is_visible_symbol_name(text) {
            return Self::intern_with_lisp_name(text.to_owned(), Some(make_name()));
        } else {
            text.chars().count()
        };
        INTERNED_SYMBOL_NAMES.with_borrow_mut(|names| {
            let index = match names.lookup(bytes, chars) {
                Ok(symbol) => return symbol,
                Err(index) => index,
            };
            let symbol = Self::allocate(text.to_owned(), make_name());
            Self::file_initial(names, symbol, index);
            symbol
        })
    }

    /// oblookup in the initial obarray of the Lisp string NAME; None for
    /// no string.
    pub(crate) fn lookup_initial(name: Value) -> Option<Result<Self, usize>> {
        use obarray::Buckets;
        INTERNED_SYMBOL_NAMES.with_borrow(|names| names.lookup_name(name))
    }

    pub(crate) fn make_uninterned(name: Value, visible: &str, id: u64) -> Self {
        Self::new_uninterned(name, make_uninterned_symbol_name(visible, id))
    }

    fn new_uninterned(lisp_name: Value, internal: String) -> Self {
        let name = Self::allocate(internal, lisp_name);
        name.cell().mark_uninterned();
        name
    }

    /// alloc.c:Fmake_symbol after its CHECK_STRING: a new uninterned
    /// symbol whose name is the string NAME itself (init_symbol).  No host
    /// text is made for it: `host_text' builds one if a reader asks.
    pub(crate) fn make_symbol(name: Value) -> Self {
        let symbol = Self::allocate_with_text(crate::lisp::alloc::SymbolText::pending(), name);
        symbol.cell().mark_uninterned();
        symbol
    }

    /// The host text; its lifetime is the symbol's, which the collector
    /// keeps while the symbol is reachable (an interned one, always).  A
    /// symbol of `make_symbol' gets its text at the first request.
    #[inline]
    pub fn host_text(&self) -> &str {
        host_text(self.cell())
    }

    /// The host text if the symbol has one yet: None for a symbol of
    /// `make_symbol' whose text no reader has asked for (the tests' view of
    /// the pending state).
    #[cfg(test)]
    pub(crate) fn host_text_if_built(&self) -> Option<&str> {
        self.0.internal.get()
    }

    /// EQ to the symbol named TEXT in the initial obarray, as C compares a
    /// symbol with its DEFSYM: the name alone does not make an uninterned
    /// symbol or a private obarray's one that symbol.  (Their host text
    /// carries a marker, so it never equals a plain name; a pending text,
    /// which would be built with the marker, is not built to say so.)
    #[inline]
    pub fn is_named(&self, text: &str) -> bool {
        self.0.internal.is(text)
    }

    /// Whether the host text starts with BYTE, a byte no marker is.  A
    /// pending text is not built for this and answers false, so the test
    /// is for a caller that goes on to compare the symbol with one a
    /// symbol of `make_symbol' never is (the walks' `&rest' and
    /// `&optional').
    #[inline(always)]
    pub(crate) fn host_text_starts_with(&self, byte: u8) -> bool {
        self.0.internal.first_byte() == Some(byte)
    }

    pub(crate) fn identity_ptr(&self) -> usize {
        self.0.identity()
    }

    pub(crate) fn lisp_name(&self) -> Value {
        self.0.lisp_name.get()
    }

    /// EQ (symbol, Qkey) of a bare symbol: whether this is the key's own
    /// object, which `unintern' leaves the key's.
    #[inline]
    pub(crate) fn is(&self, key: symbols::SymbolKey) -> bool {
        key.with(|symbol| symbol == self)
    }

    /// Whether the name's bytes are BYTES (SBYTES and SDATA compared).
    #[inline]
    pub(crate) fn name_bytes_eq(&self, bytes: &[u8]) -> bool {
        self.with_name_bytes(|name| name == bytes)
    }

    /// BODY of SDATA (SYMBOL_NAME (symbol)), for the byte tests GNU makes
    /// of a name; no bytes for a name that is no string.
    #[inline(always)]
    fn with_name_bytes<R>(&self, body: impl FnOnce(&[u8]) -> R) -> R {
        let Kind::StringObject(name) = self.lisp_name().kind() else {
            return body(&[]);
        };
        // BODY compares the bytes, which runs no Lisp and stores into no
        // string, and keeps no reference to them.
        name.with_bytes_and_chars(|bytes, _| body(bytes))
    }

    /// SDATA (SYMBOL_NAME (symbol)) as text: the Lisp-visible name, the
    /// same for an uninterned or a private obarray's symbol as for the
    /// interned one of that name.
    pub(crate) fn name_text(&self) -> String {
        self.lisp_name()
            .as_string()
            .unwrap_or_else(|_| visible_symbol_name(self.host_text()).to_owned())
    }

    /// data.c:Fkeywordp of a symbol, in the DEFUN's order: the first byte
    /// of its actual name a colon (SREF (SYMBOL_NAME (object), 0)), then
    /// SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P, the `interned' field.
    /// Constant state is separate and survives uninterning.
    pub(crate) fn is_keyword(&self) -> bool {
        let Kind::StringObject(name) = self.lisp_name().kind() else {
            return false;
        };
        // The one byte is read here and now: nothing stores into the name
        // or collects while the slice is in use.
        name.with_bytes(|bytes| bytes.first() == Some(&b':'))
            && self.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
    }

    /// The symbol's cell (for the census and the dump).
    pub(crate) fn cell(&self) -> &crate::lisp::alloc::SymbolCell {
        &self.0
    }

    /// Finish a graph-copy placeholder after recording the symbol in the memo.
    /// Its name string's properties may point back to the symbol itself.
    #[cfg(test)]
    pub(crate) fn install_copied_name(&self, name: Value) {
        self.0.lisp_name.set(name);
    }
}

/// The obarray as a root (alloc.c staticpro's `Vobarray'): every
/// interned symbol, with its name strings, whether or not any object
/// names it.
pub(crate) fn mark_interned_symbol_roots(mark: &mut dyn FnMut(&Value)) {
    symbols::mark_scope_roots(mark);
}

/// The allocated symbols that are uninterned (a census for tests).
#[cfg(test)]
pub(crate) fn census_live_uninterned_symbols() -> usize {
    crate::lisp::alloc::allocated_uninterned_symbols()
}

impl PartialEq for SymbolName {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for SymbolName {}

impl PartialOrd for SymbolName {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SymbolName {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.host_text()
            .cmp(other.host_text())
            .then_with(|| self.identity_ptr().cmp(&other.identity_ptr()))
    }
}

impl std::hash::Hash for SymbolName {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.identity_ptr(), state);
    }
}

impl fmt::Debug for SymbolName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.host_text().fmt(f)
    }
}

impl From<String> for SymbolName {
    fn from(text: String) -> Self {
        Self::intern(text)
    }
}

impl From<&str> for SymbolName {
    fn from(text: &str) -> Self {
        // An existing name is found without copying the text first.
        Self::intern_str(text)
    }
}

impl From<&String> for SymbolName {
    fn from(text: &String) -> Self {
        Self::from(text.as_str())
    }
}

impl From<SharedText> for SymbolName {
    fn from(text: SharedText) -> Self {
        Self::intern(text.into_string())
    }
}

/// `Lisp_Object' for a bignum: alloc.c's `PVEC_BIGNUM' pseudovector's
/// address, copied without a count.
#[repr(transparent)]
#[derive(Clone, Copy, Debug)]
pub struct SharedBigInt(crate::lisp::alloc::VectorlikeRef<LispBignum>);

impl PartialEq for SharedBigInt {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0) || (*self.0).0 == (*other.0).0
    }
}

impl Eq for SharedBigInt {}

impl PartialOrd for SharedBigInt {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SharedBigInt {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (*self.0).0.cmp(&(*other.0).0)
    }
}

impl std::hash::Hash for SharedBigInt {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (*self.0).0.hash(state);
    }
}

/// One allocated `struct Lisp_Bignum'; the live count is a counter.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LispBignum(BigInt);

impl SharedBigInt {
    pub(crate) fn identity_ptr(&self) -> usize {
        self.0.identity()
    }

    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }

    pub(crate) fn mark_bit(&self) -> crate::lisp::alloc::vectors::VectorMark<'_> {
        self.0.mark_bit()
    }

    /// # Safety
    /// HEADER is an allocated bignum's header.
    pub(crate) unsafe fn from_raw(header: *mut crate::lisp::alloc::VectorHeader) -> Self {
        // SAFETY: the caller's contract.
        Self(unsafe { crate::lisp::alloc::VectorlikeRef::from_raw(header) })
    }
}

impl Deref for SharedBigInt {
    type Target = BigInt;

    fn deref(&self) -> &Self::Target {
        &(*self.0).0
    }
}

impl From<BigInt> for SharedBigInt {
    fn from(value: BigInt) -> Self {
        // lisp.h:Lisp_Bignum is 24 bytes on the supported GNU ABI.
        crate::lisp::native_comp::note_lisp_allocation(24);
        Self(crate::lisp::alloc::VectorlikeRef::allocate(LispBignum(
            value,
        )))
    }
}

impl From<SharedBigInt> for BigInt {
    fn from(value: SharedBigInt) -> Self {
        (*value.0).0.clone()
    }
}

impl PartialEq<BigInt> for SharedBigInt {
    fn eq(&self, other: &BigInt) -> bool {
        (*self.0).0 == *other
    }
}

impl PartialEq<SharedBigInt> for BigInt {
    fn eq(&self, other: &SharedBigInt) -> bool {
        *self == (*other.0).0
    }
}

impl fmt::Display for SharedBigInt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (*self.0).0.fmt(f)
    }
}

/// One allocated Lisp floating-point object: alloc.c's `struct
/// Lisp_Float' in a float block, named by its address (`FloatRef').
pub type SharedFloat = crate::lisp::alloc::FloatRef;

pub type SharedCons = crate::lisp::alloc::ConsRef;
pub type ConsCells = (ConsSlot, ConsSlot);
/// Interpreted and byte-code closures share their inline GNU fields.
pub use crate::lisp::alloc::ClosureRef;

impl ClosureRef {
    #[inline]
    pub(crate) fn parameters(&self) -> Value {
        self.get(0).expect("a closure has an argument slot")
    }

    #[inline]
    pub(crate) fn body(&self) -> Value {
        self.get(1).expect("a closure has a body slot")
    }

    #[inline]
    pub(crate) fn environment_value(&self) -> Value {
        self.get(2).expect("a closure has an environment slot")
    }

    pub(crate) fn documentation(&self) -> Option<Value> {
        self.get(4)
    }

    pub(crate) fn interactive(&self) -> Option<Value> {
        self.get(5)
    }

    /// eval.c:Fmake_interpreted_closure preserves IFORM's mode-list tail.
    pub(crate) fn interactive_slot_from_iform(iform: Value) -> Result<Value, LispError> {
        let tail = iform.cdr()?;
        let modes = tail.cdr()?;
        let spec = tail.car()?;
        Ok(if modes.is_nil() {
            spec
        } else {
            Value::vector([spec, modes])
        })
    }

    /// Return the public interactive specification from GNU closure slot
    /// five.  New-style slots are vectors `[SPEC MODES]' while old-style
    /// slots contain SPEC directly.
    pub fn interactive_spec(&self) -> Option<Value> {
        self.interactive().map(|slot| match slot.kind() {
            Kind::Vector(vector) => vector.get(0).unwrap_or(slot),
            _ => slot,
        })
    }

    pub fn command_modes(&self) -> Option<Value> {
        self.interactive()
            .as_ref()
            .and_then(Self::command_modes_from_slot)
    }

    pub fn command_modes_from_slot(slot: &Value) -> Option<Value> {
        match slot.kind() {
            Kind::Vector(vector) => Some(vector.get(1).unwrap_or(Value::Nil)),
            _ => None,
        }
    }
}

pub struct BufferValue {
    pub id: u64,
    /// Weak chain, as in buffer_text.markers. It does not keep markers alive.
    /// An indirect buffer's markers are on its base's chain, the one text's.
    pub(crate) markers: Cell<Option<MarkerRef>>,
    /// buffer.h's own_text: the text of a buffer that is not indirect,
    /// which an indirect buffer of it reads too (its `text' points here);
    /// an indirect buffer's own is empty until it is killed.
    pub(crate) own_text: RefCell<crate::buffer::BufferText>,
    /// buffer.h's base_buffer: the buffer whose text an indirect buffer
    /// was made to share, kept once either is killed (Fbuffer_base_buffer
    /// of a killed buffer answers it).  A live indirect buffer's text and
    /// marker chain are its base's.
    pub(crate) base_buffer: Cell<Option<BufferRef>>,
    /// buffer.h's indirections: -1 in an indirect buffer; in another, the
    /// number of indirect buffers that share its text and are not killed.
    pub(crate) indirections: Cell<i32>,
    /// BVAR (b, syntax_table), category_table, downcase_table,
    /// upcase_table, case_canon_table and case_eqv_table: the buffer's
    /// char-tables, buffer_defaults' standard ones from
    /// reset_buffer_local_variables on.  A buffer made without it (an
    /// image's killed buffer) holds nil, read as the standard table.
    pub(crate) syntax_table: Cell<Value>,
    pub(crate) category_table: Cell<Value>,
    pub(crate) downcase_table: Cell<Value>,
    pub(crate) upcase_table: Cell<Value>,
    pub(crate) case_canon_table: Cell<Value>,
    pub(crate) case_eqv_table: Cell<Value>,
    /// BVAR (b, ts_parser_list): the parsers treesit-parser-create made for
    /// the buffer and its indirect buffers, newest first, which
    /// treesit-parser-delete and reset_buffer_local_variables take off.
    pub(crate) ts_parser_list: Cell<Value>,
    /// The editable object, not a name/id proxy for an interpreter-owned copy.
    /// Rust callers must end these borrows before entering Lisp or collecting.
    pub(crate) state: RefCell<crate::buffer::Buffer>,
    /// BUFFER_LIVE_P: GNU's non-nil BVAR (b, name), false once the buffer
    /// is killed.
    pub(crate) live: Cell<bool>,
}

/// One allocated frame object. The native boundary reads its GNU
/// pseudovector header and leading name slot; the terminal backend owns
/// the rest of the state in this allocation rather than an ID proxy.
#[repr(C)]
pub struct FrameValue {
    pub(crate) name: Cell<Value>,
    pub(crate) state: RefCell<crate::lisp::eval::FrameState>,
}

impl FrameRef {
    pub(crate) fn new(name: Value, state: crate::lisp::eval::FrameState) -> Self {
        Self::allocate(FrameValue {
            name: Cell::new(name),
            state: RefCell::new(state),
        })
    }

    pub(crate) fn borrow(&self) -> std::cell::Ref<'_, crate::lisp::eval::FrameState> {
        self.state.borrow()
    }

    pub(crate) fn borrow_mut(&self) -> std::cell::RefMut<'_, crate::lisp::eval::FrameState> {
        self.state.borrow_mut()
    }

    pub(crate) fn is_live(&self) -> bool {
        // frame.h:FRAME_LIVE_P. Terminal teardown clears its device first,
        // then deletes every frame that still has this terminal pointer.
        self.borrow().terminal.is_some()
    }
}

impl std::fmt::Debug for FrameValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameValue")
            .field("id", &self.state.try_borrow().ok().map(|s| s.id))
            .finish()
    }
}
impl std::hash::Hash for FrameRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl PartialEq for FrameRef {
    fn eq(&self, other: &Self) -> bool {
        self.ptr_eq(other)
    }
}
impl Eq for FrameRef {}

/// terminal.c's object owns its Lisp slots and the terminal device state.
/// The four leading Lisp fields follow termhooks.h's struct terminal.
#[repr(C)]
#[derive(Debug)]
pub struct TerminalValue {
    pub(crate) param_alist: Cell<Value>,
    pub(crate) charset_list: Cell<Value>,
    pub(crate) selection_alist: Cell<Value>,
    pub(crate) glyph_code_table: Cell<Value>,
    pub id: u64,
    pub(crate) state: RefCell<crate::lisp::eval::terminal::TerminalState>,
}

impl TerminalRef {
    pub(crate) fn new(id: u64, state: crate::lisp::eval::terminal::TerminalState) -> Self {
        Self::allocate(TerminalValue {
            param_alist: Cell::new(Value::Nil),
            charset_list: Cell::new(Value::Nil),
            selection_alist: Cell::new(Value::Nil),
            glyph_code_table: Cell::new(Value::Nil),
            id,
            state: RefCell::new(state),
        })
    }

    pub(crate) fn borrow(&self) -> std::cell::Ref<'_, crate::lisp::eval::terminal::TerminalState> {
        self.state.borrow()
    }

    pub(crate) fn try_borrow(
        &self,
    ) -> Result<
        std::cell::Ref<'_, crate::lisp::eval::terminal::TerminalState>,
        std::cell::BorrowError,
    > {
        self.state.try_borrow()
    }

    pub(crate) fn borrow_mut(
        &self,
    ) -> std::cell::RefMut<'_, crate::lisp::eval::terminal::TerminalState> {
        self.state.borrow_mut()
    }

    pub(crate) fn visit_lisp_values(&self, visit: &mut impl FnMut(&Value)) {
        for slot in [
            &self.param_alist,
            &self.charset_list,
            &self.selection_alist,
            &self.glyph_code_table,
        ] {
            visit(&slot.get());
        }
        let state = self.borrow();
        for value in state.kboard.values() {
            visit(&value);
        }
        if let Some(frame) = state.top_frame {
            visit(&Value::Frame(frame));
        }
    }
}

impl std::fmt::Debug for BufferValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufferValue")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl BufferRef {
    pub fn new(id: u64, buffer: crate::buffer::Buffer) -> Self {
        let object = Self::for_restore(id, buffer);
        object.borrow_mut().install_mark_object(object, None);
        object
    }

    /// Allocate the buffer identity before relocating its existing mark.
    /// Restoring an image must not create a second, temporary mark object.
    pub(crate) fn for_restore(id: u64, buffer: crate::buffer::Buffer) -> Self {
        let object = Self::allocate(BufferValue {
            id,
            markers: Cell::new(None),
            own_text: RefCell::new(crate::buffer::BufferText::default()),
            base_buffer: Cell::new(None),
            indirections: Cell::new(0),
            syntax_table: Cell::new(Value::Nil),
            category_table: Cell::new(Value::Nil),
            downcase_table: Cell::new(Value::Nil),
            upcase_table: Cell::new(Value::Nil),
            case_canon_table: Cell::new(Value::Nil),
            case_eqv_table: Cell::new(Value::Nil),
            ts_parser_list: Cell::new(Value::Nil),
            state: RefCell::new(buffer),
            live: Cell::new(true),
        });
        object.adopt_text();
        object
    }

    /// The text of the state placed in the object, taken as its
    /// own_text: the state reads it there from now on.
    pub(crate) fn adopt_text(&self) {
        let text = self.borrow_mut().take_pending_text(*self);
        if let Some(text) = text {
            *self.own_text.borrow_mut() = text;
        }
    }

    /// BUFFER_LIVE_P.
    #[inline]
    pub(crate) fn is_live(&self) -> bool {
        self.live.get()
    }

    // buffer.h's readers of a buffer's fields, BUF_PT (b) and the rest,
    // under the names the fields have there.

    /// BUF_PT: the buffer's point.
    #[inline]
    pub(crate) fn pt(&self) -> usize {
        self.borrow().point()
    }

    /// BUF_BEGV: the start of the accessible text.
    #[inline]
    pub(crate) fn begv(&self) -> usize {
        self.borrow().point_min()
    }

    /// BUF_ZV: the end of the accessible text.
    #[inline]
    pub(crate) fn zv(&self) -> usize {
        self.borrow().point_max()
    }

    /// BUF_Z: the end of the whole text, BEG (1) plus its characters.
    #[inline]
    pub(crate) fn z(&self) -> usize {
        self.borrow().size_total() + 1
    }

    /// BVAR (b, enable_multibyte_characters), non-nil.
    #[inline]
    pub(crate) fn multibyte(&self) -> bool {
        self.borrow().is_multibyte()
    }

    /// BUF_MODIFF.
    #[inline]
    pub(crate) fn modiff(&self) -> crate::buffer::ModCount {
        self.borrow().modified_tick()
    }

    /// BUF_CHARS_MODIFF.
    #[inline]
    pub(crate) fn chars_modiff(&self) -> crate::buffer::ModCount {
        self.borrow().chars_modified_tick()
    }

    /// BVAR (b, name): the Lisp string, nil once the buffer is killed.
    #[inline]
    pub(crate) fn name(&self) -> Value {
        self.borrow().name()
    }

    /// The character at POS of the accessible text, if POS is in it.
    #[inline]
    pub(crate) fn char_at(&self, pos: usize) -> Option<char> {
        self.borrow().char_at(pos)
    }

    /// The buffer's accessible text as raw parts before and after the
    /// gap, and BEGV, ZV and PT with their bytes (`Buffer::match_view'),
    /// with no guard counted: for a matcher, whose reads through the parts
    /// are its own unsafe ones, as `StringObjectRef::data' is for a
    /// string.  A mutable guard of the state alive now panics.
    #[inline(always)]
    pub(crate) fn text_halves_unguarded(&self) -> crate::buffer::MatchView {
        // SAFETY: no reference into the state outlives this call (the view
        // holds raw parts, numbers and flags), and nothing here takes a
        // mutable guard of it.
        let state =
            unsafe { self.state.try_borrow_unguarded() }.expect("buffer already mutably borrowed");
        state.match_view()
    }

    /// BVAR (b, syntax_table), when the buffer holds one.
    #[inline]
    pub(crate) fn syntax_table(&self) -> Option<CharTableRef> {
        char_table_slot(&self.syntax_table)
    }

    /// bset_syntax_table.
    #[inline]
    pub(crate) fn set_syntax_table(&self, table: CharTableRef) {
        self.syntax_table.set(Value::CharTable(table));
    }

    /// BVAR (b, category_table), when the buffer holds one.
    #[inline]
    pub(crate) fn category_table(&self) -> Option<CharTableRef> {
        char_table_slot(&self.category_table)
    }

    /// bset_category_table, of TABLE or nil.
    #[inline]
    pub(crate) fn set_category_table(&self, table: Option<CharTableRef>) {
        self.category_table
            .set(table.map_or(Value::Nil, Value::CharTable));
    }

    /// BVAR (b, case_canon_table), when the buffer holds one.
    #[inline]
    pub(crate) fn case_canon_table(&self) -> Option<CharTableRef> {
        char_table_slot(&self.case_canon_table)
    }

    /// BVAR (b, downcase_table) and the three after it, when the buffer
    /// holds them.
    #[inline]
    pub(crate) fn case_tables(&self) -> Option<crate::lisp::eval::coding::CaseTables> {
        Some(crate::lisp::eval::coding::CaseTables {
            down: char_table_slot(&self.downcase_table)?,
            up: char_table_slot(&self.upcase_table)?,
            canon: char_table_slot(&self.case_canon_table)?,
            eqv: char_table_slot(&self.case_eqv_table)?,
        })
    }

    /// bset_downcase_table and the three after it, of TABLES or nil.
    pub(crate) fn set_case_tables(&self, tables: Option<crate::lisp::eval::coding::CaseTables>) {
        let tables = tables.map(|tables| tables.each().map(Value::CharTable));
        let [down, up, canon, eqv] = tables.unwrap_or([Value::Nil; 4]);
        self.downcase_table.set(down);
        self.upcase_table.set(up);
        self.case_canon_table.set(canon);
        self.case_eqv_table.set(eqv);
    }

    /// The six char-table words, as alloc.c:mark_buffer marks them.
    pub(crate) fn char_table_words(&self) -> [Value; 6] {
        [
            &self.syntax_table,
            &self.category_table,
            &self.downcase_table,
            &self.upcase_table,
            &self.case_canon_table,
            &self.case_eqv_table,
        ]
        .map(Cell::get)
    }

    pub fn borrow(&self) -> std::cell::Ref<'_, crate::buffer::Buffer> {
        self.state.borrow()
    }

    pub fn borrow_mut(&self) -> std::cell::RefMut<'_, crate::buffer::Buffer> {
        self.state.borrow_mut()
    }

    /// Replace a host-side text snapshot, establishing its Lisp mark owner.
    /// Ordinary Lisp edits operate on the existing buffer and marker fields.
    pub(crate) fn replace_state(&self, buffer: crate::buffer::Buffer) {
        self.detach_markers();
        *self.borrow_mut() = buffer;
        self.adopt_text();
        self.borrow_mut().install_mark_object(*self, None);
    }
}

/// The char-table a buffer's table word holds, None for nil.
#[inline(always)]
fn char_table_slot(slot: &Cell<Value>) -> Option<CharTableRef> {
    slot.get().char_table_ref()
}

/// `Lisp_Object' for an ordinary vector: alloc.c's `struct Lisp_Vector'
/// in a vector block (or on its own when large), named by its address.
pub use crate::lisp::alloc::VectorRef;
/// The pseudovector kinds' handles (alloc.c's `allocate_pseudovector').
pub type BufferRef = crate::lisp::alloc::VectorlikeRef<BufferValue>;
mod marker;
pub use crate::overlay::{OverlayRef, OverlayValue};
pub use marker::{MarkerRef, MarkerValue};
pub type FrameRef = crate::lisp::alloc::VectorlikeRef<FrameValue>;
pub type TerminalRef = crate::lisp::alloc::VectorlikeRef<TerminalValue>;
pub use crate::lisp::alloc::StringObjectRef;
/// PVEC_RECORD's handle: the record's state in a vector block.
pub type RecordRef = crate::lisp::alloc::VectorlikeRef<crate::lisp::eval::RecordState>;
pub use crate::lisp::alloc::vectors::{
    BoolVectorRef, LispRecordRef, SymbolWithPosRef, WindowConfigurationRef, WindowObjectRef,
};

/// lisp.h:struct Lisp_Cons. Interpreter, bytecode and generated code read and
/// write these same two Lisp words. Allocator metadata is in the containing
/// block, with no read barrier, mirror, agreement check or per-store notice.
#[repr(C, align(8))]
#[derive(Debug)]
pub struct ConsCell {
    pub(crate) car: Cell<Value>,
    pub(crate) cdr: Cell<Value>,
}

const _: () = {
    assert!(std::mem::size_of::<ConsCell>() == 16);
    assert!(std::mem::offset_of!(ConsCell, car) == 0);
    assert!(std::mem::offset_of!(ConsCell, cdr) == 8);
};

// ===== Live-object accounting (finding 110) =====
//
// GNU's `garbage-collect' numbers come from allocator bookkeeping, not a
// heap walk; these are emaxx's equivalent books. The process-wide block
// allocator increments object counts on allocation and recomputes them
// during sweeping. A copied Value neither allocates nor retains an object
// independently of GC. Runtime serialization is required by that allocator;
// running tests serially does not itself establish public API soundness.
pub(crate) fn note_string_allocation(bytes: usize) {
    // GNU's Lisp_String header plus alloc.c's `sdata_size': an 8-byte
    // back-pointer, the bytes, a terminating NUL, at least the 16-byte free
    // form, rounded to the 8-byte sdata alignment. Both are GNU's charges,
    // not a measurement of this string's own storage.
    let sdata = 8_usize
        .saturating_add(bytes)
        .saturating_add(1)
        .max(16)
        .div_ceil(8)
        .saturating_mul(8);
    crate::lisp::native_comp::note_lisp_allocation(
        crate::lisp::eval::STRING_HEADER_SIZE.saturating_add(sdata),
    );
}

#[derive(Default)]
pub(crate) struct StringCensus {
    pub(crate) count: usize,
    pub(crate) bytes: usize,
    pub(crate) property_spans: usize,
}

#[derive(Default)]
pub(crate) struct VectorCensus {
    pub(crate) count: usize,
    pub(crate) slots: usize,
    pub(crate) representation_conses: usize,
}

pub(crate) fn census_live_conses() -> usize {
    crate::lisp::alloc::live_conses()
}

pub(crate) fn census_live_strings() -> StringCensus {
    // One allocator census for every Lisp string.
    let (objects, bytes, property_spans) = crate::lisp::alloc::live_string_object_census();
    StringCensus {
        count: objects,
        bytes,
        property_spans,
    }
}

pub(crate) fn census_live_floats() -> usize {
    crate::lisp::alloc::live_floats()
}

pub(crate) fn census_live_vectors() -> VectorCensus {
    // gcstat's total_vectors and total_vector_slots: the ordinary vectors,
    // the closures (eval.c:Fmake_interpreted_closure allocates an
    // ordinary vector and retags it PVEC_CLOSURE; the header is one word
    // beyond the Lisp-visible slots) and the bignums (three words each).
    let (count, slots) = crate::lisp::alloc::live_vector_census();
    VectorCensus {
        count,
        slots,
        representation_conses: 0,
    }
}

impl ConsCell {
    fn new(car: Value, cdr: Value) -> Self {
        crate::lisp::native_comp::note_lisp_allocation(std::mem::size_of::<Self>());
        Self {
            car: Cell::new(car),
            cdr: Cell::new(cdr),
        }
    }

    pub(crate) fn identity(cell: &SharedCons) -> usize {
        cell.as_ptr() as usize
    }

    #[inline]
    pub(crate) fn car(&self) -> usize {
        self.car.get().word()
    }

    #[inline]
    pub(crate) fn cdr(&self) -> usize {
        self.cdr.get().word()
    }

    /// # Safety
    /// VALUE is a valid, live Lisp_Object word, as for generated XSETCAR.
    #[inline]
    pub(crate) unsafe fn set_car(&self, value: usize) {
        self.car.set(unsafe { Value::from_word(value) });
    }

    /// # Safety
    /// VALUE is a valid, live Lisp_Object word, as for generated XSETCDR.
    #[inline]
    pub(crate) unsafe fn set_cdr(&self, value: usize) {
        self.cdr.set(unsafe { Value::from_word(value) });
    }
}

/// A retained reference to one mutable field of a cons.
///
/// Like GNU's address of XCAR/XCDR, this is the actual field address.
/// The collector recognizes either word of a cons as a root. There is no
/// separate selector or padded enum for an ordinary load/store to inspect.
#[repr(transparent)]
#[derive(Clone, Debug)]
pub struct ConsSlot {
    slot: NonNull<Cell<Value>>,
}

impl ConsSlot {
    #[inline]
    pub(crate) fn car(cell: &SharedCons) -> Self {
        Self {
            slot: NonNull::from(&cell.car),
        }
    }

    #[inline]
    pub(crate) fn cdr(cell: &SharedCons) -> Self {
        Self {
            slot: NonNull::from(&cell.cdr),
        }
    }

    #[inline]
    fn cell(&self) -> SharedCons {
        // ConsBlock's slots start at its aligned base and are exactly two
        // words each. Subtracting the field offset preserves provenance in
        // the same allocation; no registry lookup is needed.
        let offset = self.slot.as_ptr() as usize & (std::mem::size_of::<ConsCell>() - 1);
        debug_assert!(offset == 0 || offset == std::mem::offset_of!(ConsCell, cdr));
        // SAFETY: constructors use only the two fields of an allocated cons.
        // The retained interior pointer keeps that cons alive like ConsRef.
        unsafe { SharedCons::from_raw(self.slot.as_ptr().byte_sub(offset).cast::<ConsCell>()) }
    }

    #[inline]
    fn field(&self) -> &Cell<Value> {
        // Retain ConsRef's allocated-bit check in checked builds.
        #[cfg(debug_assertions)]
        let _ = &*self.cell();
        // SAFETY: the shared field address roots its containing cons; stores
        // use Cell's interior mutability under the runtime entry boundary.
        unsafe { self.slot.as_ref() }
    }

    #[inline]
    pub fn get(&self) -> Value {
        self.field().get()
    }

    #[inline]
    pub fn set(&self, value: Value) {
        self.field().set(value);
    }

    pub fn cell_id(&self) -> usize {
        ConsCell::identity(&self.cell())
    }

    pub fn ptr_eq(&self, other: &Self) -> bool {
        self.slot == other.slot
    }
}

/// lisp.h's EQ: BASE_EQ, or, while the running editor's
/// `symbols-with-pos-enabled' is set, BASE_EQ of the bare symbols (a
/// symbol with position standing for its symbol).  The flag is read only
/// when the words differ and one of them is vectorlike.
#[inline(always)]
pub fn eq(left: Value, right: Value) -> bool {
    left.word() == right.word()
        || ((left.is_vectorlike() || right.is_vectorlike()) && eq_with_positions(left, right))
}

/// EQ's second test: while the flag is set, the bare symbols' BASE_EQ.
#[inline(never)]
fn eq_with_positions(left: Value, right: Value) -> bool {
    symbols::symbols_with_pos_enabled() && bare_symbol_eq(left, right)
}

/// EQ (VALUE, the symbol whose word is SYMBOL_WORD) once their words
/// differ: VALUE a symbol with position of that symbol while the flag is
/// set.  A walk that compares words first calls this for a vectorlike
/// VALUE only.
#[inline(never)]
pub(crate) fn symbol_with_pos_is(value: Value, symbol_word: usize) -> bool {
    symbols::symbols_with_pos_enabled()
        && matches!(value.kind(), Kind::SymbolWithPos(symbol) if symbol.symbol().word() == symbol_word)
}

/// A text property's name: any Lisp object, compared with EQ, as
/// textprop.c compares an interval plist's names (`EQ (XCAR (tail),
/// prop)'), a symbol with position standing for its symbol while
/// `symbols-with-pos-enabled' is set.  A Rust caller's `name == "face"'
/// asks for the interned symbol `face' itself.
#[derive(Clone, Copy, Debug)]
pub struct PropertyName {
    name: Value,
}

impl PropertyName {
    /// NAME, compared with EQ.
    #[inline]
    pub fn new(name: Value) -> Self {
        Self { name }
    }

    /// The interned symbol named NAME.
    pub fn symbol(name: &str) -> Self {
        Self::new(Value::symbol(name))
    }

    #[inline]
    pub fn value(self) -> Value {
        self.name
    }

    /// The name's symbol name, for a symbol (internal markers and all).
    #[inline]
    pub fn symbol_host_text(&self) -> Option<&str> {
        self.name.symbol_host_text()
    }
}

impl PartialEq for PropertyName {
    /// EQ of the two names.
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        eq(self.name, other.name)
    }
}

impl Eq for PropertyName {}

impl PartialEq<str> for PropertyName {
    /// Whether this is EQ to the interned symbol named TEXT: an uninterned
    /// or private obarray's symbol of that name carries a marker in its
    /// own name and is not.
    #[inline]
    fn eq(&self, text: &str) -> bool {
        PropertyKey::is(text, self.name)
    }
}

impl PartialEq<&str> for PropertyName {
    #[inline]
    fn eq(&self, text: &&str) -> bool {
        *self == **text
    }
}

impl From<&str> for PropertyName {
    /// The interned symbol named NAME.
    fn from(name: &str) -> Self {
        Self::symbol(name)
    }
}

/// How a Rust caller names the property it looks up: by the property
/// object itself, compared with EQ (a Lisp caller's PROP), or by the
/// name of an interned symbol (`"face"').
pub trait PropertyKey: Copy {
    /// Whether OBJECT, a name in some plist or alist, is this property.
    fn is(self, object: Value) -> bool;

    /// Whether this property is the interned symbol named TEXT.
    fn is_named(self, text: &str) -> bool;

    #[inline]
    fn names(self, name: &PropertyName) -> bool {
        self.is(name.name)
    }
}

impl PropertyKey for PropertyName {
    #[inline]
    fn is(self, object: Value) -> bool {
        eq(self.name, object)
    }

    #[inline]
    fn is_named(self, text: &str) -> bool {
        self == *text
    }
}

/// EQ's second test with the flag set: the bare symbols' BASE_EQ, a
/// symbol with position standing for its symbol.
#[inline(never)]
pub(crate) fn bare_symbol_eq(left: Value, right: Value) -> bool {
    let bare = |value: Value| match value.kind() {
        Kind::SymbolWithPos(symbol) => symbol.symbol(),
        _ => value,
    };
    bare(left).word() == bare(right).word()
}

impl PropertyKey for &str {
    /// EQ to the interned symbol named by the text: its own word, or,
    /// while `symbols-with-pos-enabled' is set, a symbol with position
    /// of it.
    #[inline]
    fn is(self, object: Value) -> bool {
        object.symbol_host_text() == Some(self)
            || (object.is_vectorlike()
                && symbols::symbols_with_pos_enabled()
                && matches!(object.kind(), Kind::SymbolWithPos(symbol) if symbol.symbol().symbol_host_text() == Some(self)))
    }

    #[inline]
    fn is_named(self, text: &str) -> bool {
        self == text
    }
}

impl PropertyKey for symbols::SymbolKey {
    /// The key's symbol, compared with EQ.
    #[inline]
    fn is(self, object: Value) -> bool {
        self.with(|symbol| eq(Value::Symbol(*symbol), object))
    }

    #[inline]
    fn is_named(self, text: &str) -> bool {
        self.with(|symbol| symbol.host_text() == text)
    }
}

impl PropertyKey for &String {
    #[inline]
    fn is(self, object: Value) -> bool {
        self.as_str().is(object)
    }

    #[inline]
    fn is_named(self, text: &str) -> bool {
        self == text
    }
}

pub(crate) mod string_data;
pub use string_data::SharedStringState;

/// Detects circular lists during traversal with Brent's algorithm, the same
/// scheme GNU's FOR_EACH_TAIL uses: constant memory and no hashing.
pub struct CycleGuard {
    tortoise: usize,
    power: usize,
    /// The steps before the tortoise moves to the cell in hand: `power'
    /// less the steps since it last moved, counted down as FOR_EACH_TAIL
    /// counts `li.q'.
    left: usize,
}

impl CycleGuard {
    pub fn new() -> Self {
        CycleGuard {
            tortoise: 0,
            power: 1,
            left: 1,
        }
    }

    /// Advance past a cons cell; returns true when the cell closes a cycle.
    /// A step is a compare and a count; the tortoise's move, once each
    /// power of two steps, is out of line.
    #[inline]
    pub fn step(&mut self, cell_id: usize) -> bool {
        if cell_id == self.tortoise {
            return true;
        }
        if self.left == 0 {
            self.move_tortoise(cell_id);
        }
        self.left -= 1;
        false
    }

    #[cold]
    #[inline(never)]
    fn move_tortoise(&mut self, cell_id: usize) {
        self.tortoise = cell_id;
        self.power <<= 1;
        self.left = self.power;
    }
}

impl Default for CycleGuard {
    fn default() -> Self {
        CycleGuard::new()
    }
}

/// lisp.h:FOR_EACH_TAIL_INTERNAL's iterator (`struct
/// for_each_tail_internal'): Brent's teleporting tortoise on GNU's
/// schedule, so a cycle is found at the cell where GNU finds it.
pub(crate) struct TailWalk {
    tortoise: Value,
    max: isize,
    n: isize,
    q: u16,
}

impl TailWalk {
    /// `{ tail, 2, 0, 2 }' for the walk from LIST.
    #[inline]
    pub(crate) fn new(list: Value) -> Self {
        TailWalk {
            tortoise: list,
            max: 2,
            n: 0,
            q: 2,
        }
    }

    /// The loop's step after `tail = XCDR (tail)': true when TAIL closes a
    /// cycle.  QUIT runs where FOR_EACH_TAIL calls maybe_quit (the walk
    /// FOR_EACH_TAIL_SAFE makes passes a no-op).
    #[inline]
    pub(crate) fn cycled(
        &mut self,
        tail: Value,
        quit: impl FnOnce() -> Result<(), LispError>,
    ) -> Result<bool, LispError> {
        self.q = self.q.wrapping_sub(1);
        let compare = self.q != 0 || {
            quit()?;
            self.n -= 1;
            0 < self.n
        };
        if compare {
            return Ok(tail.word() == self.tortoise.word());
        }
        self.max <<= 1;
        self.n = self.max;
        self.q = self.max as u16;
        self.n >>= u16::BITS;
        self.tortoise = tail;
        Ok(false)
    }

    /// `cycled' for a walk that never quits.
    #[inline]
    pub(crate) fn cycled_no_quit(&mut self, tail: Value) -> bool {
        self.cycled(tail, || Ok(()))
            .expect("a walk without quit cannot fail")
    }
}

/// eval.c:circular_list: `(circular-list TAIL)'.
pub(crate) fn circular_list(tail: Value) -> LispError {
    LispError::SignalValue(Value::list([Value::symbol("circular-list"), tail]))
}

/// lisp.h's `Lisp_Object': one machine word, the object's address or an
/// immediate, with `enum Lisp_Type' in the low three bits (USE_LSB_TAG):
/// a symbol 0, a fixnum 2 or 6 (the value in the upper 62 bits), a cons
/// 3, a string 4, a vectorlike 5 (the kind in its header), a float 7.
/// Tag 1 (`Lisp_Type_Unused0') carries this implementation's remaining
/// immediates in bits 3 to 7: nil, t and the unbound marker, the kinds
/// still addressed by an id (bits 8 up).
/// Copied as a word, compared by `equal' (`PartialEq'), read through
/// `kind' as C reads `XTYPE' and the pseudovector header.  A pointer is
/// the word less its tag, as lisp.h's XUNTAG subtracts it: the
/// subtraction folds into the load's displacement where a mask does not.
#[repr(transparent)]
#[derive(Clone, Copy)]
pub struct Value(usize, std::marker::PhantomData<*mut ()>);

// No heap handle, editor or obarray owner is Send or Sync, so none can
// reach an OS thread that does not hold the runtime (`with_runtime'
// returns only Send results).  This resolves only while that holds:
// giving one of these types either trait adds a second implementation
// that matches it, the inference of `_' becomes ambiguous, and the build
// fails.
const _: [fn(); 10] = {
    trait ThreadBound<A> {
        fn check() {}
    }
    struct IfSend;
    struct IfSync;
    impl<T: ?Sized> ThreadBound<()> for T {}
    impl<T: ?Sized + Send> ThreadBound<IfSend> for T {}
    impl<T: ?Sized + Sync> ThreadBound<IfSync> for T {}
    [
        <Value as ThreadBound<_>>::check,
        <SymbolName as ThreadBound<_>>::check,
        <crate::lisp::eval::Interpreter as ThreadBound<_>>::check,
        <crate::lisp::alloc::ConsRef as ThreadBound<_>>::check,
        <crate::lisp::alloc::FloatRef as ThreadBound<_>>::check,
        <crate::lisp::alloc::StringObjectRef as ThreadBound<_>>::check,
        <crate::lisp::alloc::SymbolRef as ThreadBound<_>>::check,
        <crate::lisp::alloc::VectorRef as ThreadBound<_>>::check,
        <BufferRef as ThreadBound<_>>::check,
        <symbols::SymbolOwner as ThreadBound<_>>::check,
    ]
};

const TAG_MASK: usize = 7;
const TAG_SYMBOL: usize = 0;
const TAG_INT0: usize = 2;
const TAG_CONS: usize = 3;
const TAG_STRING: usize = 4;
const TAG_VECTORLIKE: usize = 5;
const TAG_FLOAT: usize = 7;

/// A tag no value carries: a panic in a debug build, and in a release
/// build the optimizer's licence to drop the arm (lisp.h reads a
/// `Lisp_Object''s tag and a pseudovector's header without a check,
/// and a checked read here would cost every inlined `kind' the header
/// load and the branch even where the site tests one immediate tag).
///
/// # Safety
/// The caller must have established that the tag cannot occur.
#[inline(always)]
unsafe fn impossible_tag(what: &'static str) -> ! {
    if cfg!(debug_assertions) {
        unreachable!("{what}");
    }
    // SAFETY: the caller's contract.
    unsafe { std::hint::unreachable_unchecked() }
}

/// What a `Value' names, as `XTYPE' and the pseudovector header tell
/// it: the object's handle or the immediate.  Read with `Value::kind';
/// the variants carry the same handles `Value''s constructors take.
#[derive(Debug, Clone, Copy)]
pub enum Kind {
    Nil,
    T,
    Integer(i64),
    BigInteger(SharedBigInt),
    Float(SharedFloat),
    StringObject(StringObjectRef),
    Symbol(SymbolName),
    /// GNU PVEC_SYMBOL_WITH_POS: the symbol and position in the allocation.
    SymbolWithPos(SymbolWithPosRef),
    Cons(SharedCons),
    /// An ordinary vector with GNU vector identity and contiguous slots.
    Vector(VectorRef),
    /// A static GNU-layout subr containing its arity and native entry point.
    BuiltinFunc(BuiltinRef),
    /// An allocated GNU-layout native subr, distinct from immutable DEFUN storage.
    NativeFunction(NativeFunctionRef),
    /// The authoritative GNU native compilation unit and owned library handle.
    NativeCompUnit(NativeUnitRef),
    /// GNU PVEC_CLOSURE: argument descriptor, code/body, constants/environment.
    Closure(ClosureRef),
    /// A buffer object: (id, name). The id is used for `eq` identity.
    Buffer(BufferRef),
    /// The canonical GNU-layout marker allocation.
    Marker(MarkerRef),
    /// The canonical GNU-layout overlay allocation.
    Overlay(OverlayRef),
    /// The canonical GNU char-table and internal radix nodes.
    CharTable(CharTableRef),
    SubCharTable(SubCharTableRef),
    /// GNU PVEC_HASH_TABLE and its canonical out-of-line entry array.
    HashTable(HashTableRef),
    /// An allocated frame with address identity and directly owned state.
    Frame(FrameRef),
    /// An allocated terminal with address identity and directly owned state.
    Terminal(TerminalRef),
    /// PVEC_OBARRAY: a private obarray.
    Obarray(obarray::ObarrayRef),
    /// PVEC_WINDOW_CONFIGURATION: window.c's struct save_window_data.
    WindowConfiguration(WindowConfigurationRef),
    /// PVEC_THREAD: thread.h's struct thread_state.
    Thread(crate::lisp::eval::ThreadRef),
    /// PVEC_MUTEX: thread.h's struct Lisp_Mutex.
    Mutex(crate::lisp::eval::MutexRef),
    /// PVEC_CONDVAR: thread.h's struct Lisp_CondVar.
    CondVar(crate::lisp::eval::CondVarRef),
    /// PVEC_PROCESS: process.h's struct Lisp_Process.
    Process(crate::lisp::eval::ProcessRef),
    /// PVEC_MODULE_FUNCTION: emacs-module.c's struct Lisp_Module_Function.
    ModuleFunction(crate::lisp::modules::ModuleFunctionRef),
    /// PVEC_USER_PTR: lisp.h's struct Lisp_User_Ptr.
    UserPtr(crate::lisp::modules::UserPtrRef),
    /// PVEC_TS_PARSER, PVEC_TS_NODE and PVEC_TS_COMPILED_QUERY: treesit.h's
    /// struct Lisp_TS_Parser, Lisp_TS_Node and Lisp_TS_Query.
    TsParser(crate::lisp::eval::treesit::TsParserRef),
    TsNode(crate::lisp::eval::treesit::TsNodeRef),
    TsCompiledQuery(crate::lisp::eval::treesit::TsQueryRef),
    /// PVEC_SQLITE: lisp.h's struct Lisp_Sqlite.
    Sqlite(crate::lisp::sqlite::SqliteRef),
    /// PVEC_FONT: font.h's struct font_spec (the one size made here).
    Font(crate::lisp::primitives::font::FontRef),
    /// GNU PVEC_WINDOW: a window, its Lisp words in the object.
    Window(WindowObjectRef),
    /// A record, or one of the pseudovector kinds this implementation
    /// keeps as records (alloc.c's PVEC_RECORD): the cell's address.
    Record(RecordRef),
    /// GNU PVEC_RECORD with its type and data slots inline.
    LispRecord(LispRecordRef),
    /// GNU PVEC_BOOL_VECTOR: the length in bits, then the bits.
    BoolVector(BoolVectorRef),
    /// GNU PVEC_FINALIZER: the object containing its callback and list links.
    Finalizer(crate::lisp::alloc::FinalizerRef),
    /// Internal marker for EIEIO slots that have not been bound.
    Unbound,
}

#[allow(non_snake_case, non_upper_case_globals)]
impl Value {
    /// A Lisp word may name mutable GC storage. The zero-sized marker keeps
    /// it local to its owning OS thread without changing the word-sized ABI.
    const fn from_bits(word: usize) -> Self {
        Self(word, std::marker::PhantomData)
    }

    /// GNU's builtin symbol words: globals.h indices 0, 1 and 2 with the
    /// supported 64-bit Lisp_Symbol size of 48 bytes. All execution modes
    /// use these words; no native boolean anchor or unbound handle exists.
    pub const Nil: Value = Value::from_bits(0);
    pub const T: Value = Value::from_bits(48);
    pub const Unbound: Value = Value::from_bits(96);

    /// lisp.h's `make_int': a fixnum for a value in `most-positive-fixnum''s
    /// range, a bignum past it.
    #[inline(always)]
    pub fn Integer(n: i64) -> Value {
        const MOST_POSITIVE: i64 = (1_i64 << 61) - 1;
        const MOST_NEGATIVE: i64 = -(1_i64 << 61);
        if (MOST_NEGATIVE..=MOST_POSITIVE).contains(&n) {
            Value::from_bits(((n << 2) as usize) | TAG_INT0)
        } else {
            Self::integer_bignum(n)
        }
    }

    // lisp.h:make_int keeps the ordinary immediate path separate from
    // make_bigint. Outlining allocation also lets each Rust caller inline
    // the range check and tagged word without the bignum construction body.
    #[cold]
    #[inline(never)]
    fn integer_bignum(n: i64) -> Value {
        Value::BigInteger(BigInt::from(n).into())
    }

    #[inline]
    pub fn BigInteger(value: SharedBigInt) -> Value {
        Value::from_bits(value.identity_ptr() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Float(value: SharedFloat) -> Value {
        Value::from_bits(value.identity_ptr() | TAG_FLOAT)
    }
    #[inline]
    pub fn String(text: SharedText) -> Value {
        Value::StringObject(text)
    }
    #[inline]
    pub fn StringObject(state: StringObjectRef) -> Value {
        Value::from_bits(state.identity() | TAG_STRING)
    }
    #[inline]
    pub fn Symbol(name: SymbolName) -> Value {
        name.cell()
            .builtin_boolean()
            .unwrap_or_else(|| Value::from_bits(name.identity_ptr() | TAG_SYMBOL))
    }
    /// `Symbol' for a name `symbol_cell' answered, or any symbol other
    /// than the built-in nil and t, whose words are not their cells':
    /// the cell's address with the symbol tag, without the test.
    #[inline(always)]
    pub(crate) fn symbol_of_cell(name: SymbolName) -> Value {
        debug_assert!(name.cell().builtin_boolean().is_none());
        Value::from_bits(name.identity_ptr() | TAG_SYMBOL)
    }
    #[inline]
    pub fn Cons(cell: SharedCons) -> Value {
        Value::from_bits(cell.as_ptr() as usize | TAG_CONS)
    }
    #[inline]
    pub fn SymbolWithPos(object: SymbolWithPosRef) -> Value {
        Value::from_bits(object.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Vector(vector: VectorRef) -> Value {
        Value::from_bits(vector.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn BuiltinFunc(subr: BuiltinRef) -> Value {
        Value::from_bits(subr.identity_ptr() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn NativeCompUnit(unit: NativeUnitRef) -> Value {
        Value::from_bits(unit.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn NativeFunction(function: NativeFunctionRef) -> Value {
        Value::from_bits(function.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Closure(lambda: ClosureRef) -> Value {
        Value::from_bits(lambda.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Buffer(buffer: BufferRef) -> Value {
        Value::from_bits(buffer.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Marker(marker: MarkerRef) -> Value {
        Value::from_bits(marker.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Overlay(overlay: OverlayRef) -> Value {
        Value::from_bits(overlay.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn CharTable(table: CharTableRef) -> Value {
        Value::from_bits(table.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn SubCharTable(table: SubCharTableRef) -> Value {
        Value::from_bits(table.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn HashTable(table: HashTableRef) -> Value {
        Value::from_bits(table.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Frame(frame: FrameRef) -> Value {
        Value::from_bits(frame.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Terminal(terminal: TerminalRef) -> Value {
        Value::from_bits(terminal.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Obarray(obarray: obarray::ObarrayRef) -> Value {
        Value::from_bits(obarray.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn WindowConfiguration(configuration: WindowConfigurationRef) -> Value {
        Value::from_bits(configuration.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Thread(thread: crate::lisp::eval::ThreadRef) -> Value {
        Value::from_bits(thread.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Mutex(mutex: crate::lisp::eval::MutexRef) -> Value {
        Value::from_bits(mutex.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn CondVar(condvar: crate::lisp::eval::CondVarRef) -> Value {
        Value::from_bits(condvar.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Process(process: crate::lisp::eval::ProcessRef) -> Value {
        Value::from_bits(process.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn ModuleFunction(function: crate::lisp::modules::ModuleFunctionRef) -> Value {
        Value::from_bits(function.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn UserPtr(pointer: crate::lisp::modules::UserPtrRef) -> Value {
        Value::from_bits(pointer.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn TsParser(parser: crate::lisp::eval::treesit::TsParserRef) -> Value {
        Value::from_bits(parser.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn TsNode(node: crate::lisp::eval::treesit::TsNodeRef) -> Value {
        Value::from_bits(node.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn TsCompiledQuery(query: crate::lisp::eval::treesit::TsQueryRef) -> Value {
        Value::from_bits(query.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Sqlite(object: crate::lisp::sqlite::SqliteRef) -> Value {
        Value::from_bits(object.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Font(font: crate::lisp::primitives::font::FontRef) -> Value {
        Value::from_bits(font.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Window(window: WindowObjectRef) -> Value {
        Value::from_bits(window.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn LispRecord(record: LispRecordRef) -> Value {
        Value::from_bits(record.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn BoolVector(vector: BoolVectorRef) -> Value {
        Value::from_bits(vector.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Record(record: RecordRef) -> Value {
        Value::from_bits(record.identity() | TAG_VECTORLIKE)
    }
    #[inline]
    pub fn Finalizer(object: crate::lisp::alloc::FinalizerRef) -> Value {
        Value::from_bits(object.identity() | TAG_VECTORLIKE)
    }

    /// The word itself (the conservative scan's and the native runtime's
    /// view of a `Lisp_Object').
    #[inline(always)]
    pub(crate) fn word(self) -> usize {
        self.0
    }

    /// A value from a word `word' produced (an object's tagged address or
    /// an immediate).
    ///
    /// # Safety
    /// WORD must have come from `word' of a value whose object is still
    /// allocated, or be an immediate.
    #[inline(always)]
    pub(crate) unsafe fn from_word(word: usize) -> Value {
        Value::from_bits(word)
    }

    /// `XTYPE' and the pseudovector header: the kind, with the handle.
    /// Always inlined, as lisp.h's type predicates are: at a site that
    /// tests one tag the optimizer keeps that mask alone and drops the
    /// rest of the switch (the header read of a vectorlike included).
    #[inline(always)]
    pub fn kind(self) -> Kind {
        let word = self.0;
        match word & TAG_MASK {
            TAG_INT0 | 6 => Kind::Integer((word as i64) >> 2),
            TAG_CONS => {
                // SAFETY: a value's cons is an allocated cell while the
                // value is reachable (the collector's contract).
                Kind::Cons(unsafe {
                    SharedCons::from_raw(word.wrapping_sub(TAG_CONS) as *const ConsCell)
                })
            }
            TAG_SYMBOL => {
                match word {
                    0 => return Kind::Nil,
                    48 => return Kind::T,
                    96 => return Kind::Unbound,
                    _ => {}
                }
                // SAFETY: as above, a symbol cell.
                Kind::Symbol(SymbolName::from_ref(unsafe {
                    crate::lisp::alloc::SymbolRef::from_raw(
                        word as *mut crate::lisp::alloc::SymbolCell,
                    )
                }))
            }
            TAG_STRING => {
                // SAFETY: every string word names its direct string header.
                Kind::StringObject(unsafe {
                    StringObjectRef::from_raw(word.wrapping_sub(TAG_STRING) as *mut _)
                })
            }
            TAG_FLOAT => {
                // SAFETY: as above, a float cell.
                Kind::Float(unsafe {
                    SharedFloat::from_raw(word.wrapping_sub(TAG_FLOAT) as *mut _)
                })
            }
            TAG_VECTORLIKE => {
                let header =
                    word.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
                // SAFETY: as above, a vector header; each kind's handle is
                // made from the header the way `alloc::vectors::value_of'
                // makes it.
                unsafe {
                    match crate::lisp::alloc::vectors::header_tag(header) {
                        crate::lisp::alloc::VectorTag::Normal => {
                            Kind::Vector(VectorRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Bignum => {
                            Kind::BigInteger(SharedBigInt::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Finalizer => {
                            Kind::Finalizer(crate::lisp::alloc::FinalizerRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::SymbolWithPos => {
                            Kind::SymbolWithPos(SymbolWithPosRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::NativeCompUnit => {
                            Kind::NativeCompUnit(NativeUnitRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Subr => {
                            if crate::lisp::alloc::vectors::subr_is_allocated(header) {
                                Kind::NativeFunction(NativeFunctionRef::from_raw(header))
                            } else {
                                Kind::BuiltinFunc(BuiltinRef::from_raw(header as usize))
                            }
                        }
                        crate::lisp::alloc::VectorTag::Buffer => {
                            Kind::Buffer(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Marker => {
                            Kind::Marker(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Overlay => {
                            Kind::Overlay(OverlayRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Frame => {
                            Kind::Frame(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::BoolVector => {
                            Kind::BoolVector(BoolVectorRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Terminal => {
                            Kind::Terminal(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Window => {
                            Kind::Window(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::CharTable => {
                            Kind::CharTable(CharTableRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::SubCharTable => {
                            Kind::SubCharTable(SubCharTableRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::HashTable => {
                            Kind::HashTable(HashTableRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Obarray => {
                            Kind::Obarray(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::WindowConfiguration => {
                            Kind::WindowConfiguration(crate::lisp::alloc::VectorlikeRef::from_raw(
                                header,
                            ))
                        }
                        crate::lisp::alloc::VectorTag::Thread => {
                            Kind::Thread(crate::lisp::eval::ThreadRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Mutex => {
                            Kind::Mutex(crate::lisp::eval::MutexRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::CondVar => {
                            Kind::CondVar(crate::lisp::eval::CondVarRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Process => {
                            Kind::Process(crate::lisp::eval::ProcessRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::ModuleFunction => Kind::ModuleFunction(
                            crate::lisp::modules::ModuleFunctionRef::from_raw(header),
                        ),
                        crate::lisp::alloc::VectorTag::UserPtr => {
                            Kind::UserPtr(crate::lisp::modules::UserPtrRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::TsParser => Kind::TsParser(
                            crate::lisp::eval::treesit::TsParserRef::from_raw(header),
                        ),
                        crate::lisp::alloc::VectorTag::TsNode => {
                            Kind::TsNode(crate::lisp::eval::treesit::TsNodeRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::TsCompiledQuery => Kind::TsCompiledQuery(
                            crate::lisp::eval::treesit::TsQueryRef::from_raw(header),
                        ),
                        crate::lisp::alloc::VectorTag::Sqlite => {
                            Kind::Sqlite(crate::lisp::sqlite::SqliteRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Font => {
                            Kind::Font(crate::lisp::primitives::font::FontRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Closure => {
                            Kind::Closure(crate::lisp::alloc::ClosureRef::from_raw(header))
                        }
                        crate::lisp::alloc::VectorTag::Record => {
                            if crate::lisp::alloc::vectors::generic_records::record_has_inline_slots(
                                header,
                            ) {
                                Kind::LispRecord(LispRecordRef::from_raw(header))
                            } else {
                                Kind::Record(crate::lisp::alloc::VectorlikeRef::from_raw(header))
                            }
                        }
                        // SAFETY: a value names no free vector (the
                        // collector's contract); C reads the header's
                        // tag without a check, and so does the release
                        // build.
                        crate::lisp::alloc::VectorTag::Free => {
                            impossible_tag("a value names no free vector")
                        }
                    }
                }
            }
            // All supported values use their GNU tag and allocated address.
            _ => unsafe { impossible_tag("a value with an unknown tag") },
        }
    }

    /// The symbol a word names when its tag is the symbol tag, read from
    /// the word alone: no memory of the object is touched, so the sweep
    /// may ask it of a dead object's field (whose target, a vectorlike,
    /// might already be freed, and whose header `kind' would read).
    #[inline]
    pub(crate) fn symbol_name_by_tag(&self) -> Option<&str> {
        if self.0 & TAG_MASK == TAG_SYMBOL && !matches!(self.0, 0 | 48 | 96) {
            // SAFETY: a symbol-tagged word names a symbol cell. Its host
            // key, once written, is immutable and the borrow cannot
            // outlive this handle.  A pending key is built from the name,
            // a string: not for a sweep, which reads
            // `built_symbol_key_by_tag'.
            let cell = unsafe { &*(self.0 as *const crate::lisp::alloc::SymbolCell) };
            Some(host_text(cell))
        } else {
            None
        }
    }

    /// The key of the symbol a word names when its tag is the symbol tag
    /// and the key is already built, read from the word and the cell's
    /// key alone.  Nothing of the symbol's name, a string, is read and no
    /// key is built, so the vector sweep may ask it of a dead record's
    /// field whatever the strings' sweep has freed.
    #[inline]
    pub(crate) fn built_symbol_key_by_tag(&self) -> Option<&str> {
        if self.0 & TAG_MASK == TAG_SYMBOL && !matches!(self.0, 0 | 48 | 96) {
            // SAFETY: a symbol-tagged word names a symbol cell, and symbol
            // cells are swept after the vectors.  A key, once written, is
            // immutable and the borrow cannot outlive this handle.
            let cell = unsafe { &*(self.0 as *const crate::lisp::alloc::SymbolCell) };
            cell.internal.get()
        } else {
            None
        }
    }

    /// lisp.h's `dead_object': `make_lisp_ptr (NULL, Lisp_String)', the
    /// word of no object, which alloc.c stores in a free symbol's function.
    #[inline(always)]
    pub(crate) const fn dead_object() -> Value {
        Value::from_bits(TAG_STRING)
    }

    /// alloc.c's `deadp'.
    #[inline(always)]
    pub(crate) fn deadp(self) -> bool {
        self.0 == TAG_STRING
    }

    /// `EQ': the same word.
    #[inline(always)]
    pub fn eq_value(self, other: Value) -> bool {
        self.0 == other.0
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind().fmt(f)
    }
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value().fmt(f)
    }
}

impl Kind {
    /// The value this kind was read from (the word again).
    #[inline(always)]
    pub fn value(self) -> Value {
        match self {
            Kind::Nil => Value::Nil,
            Kind::T => Value::T,
            Kind::Unbound => Value::Unbound,
            Kind::Integer(n) => Value::Integer(n),
            Kind::BigInteger(v) => Value::BigInteger(v),
            Kind::Float(v) => Value::Float(v),
            Kind::StringObject(v) => Value::StringObject(v),
            Kind::Symbol(v) => Value::Symbol(v),
            Kind::Cons(v) => Value::Cons(v),
            Kind::Vector(v) => Value::Vector(v),
            Kind::BuiltinFunc(v) => Value::BuiltinFunc(v),
            Kind::NativeFunction(v) => Value::NativeFunction(v),
            Kind::NativeCompUnit(v) => Value::NativeCompUnit(v),
            Kind::Closure(v) => Value::Closure(v),
            Kind::Buffer(v) => Value::Buffer(v),
            Kind::Marker(v) => Value::Marker(v),
            Kind::Overlay(v) => Value::Overlay(v),
            Kind::HashTable(v) => Value::HashTable(v),
            Kind::CharTable(v) => Value::CharTable(v),
            Kind::SubCharTable(v) => Value::SubCharTable(v),
            Kind::Frame(v) => Value::Frame(v),
            Kind::Terminal(v) => Value::Terminal(v),
            Kind::Obarray(v) => Value::Obarray(v),
            Kind::WindowConfiguration(v) => Value::WindowConfiguration(v),
            Kind::Thread(v) => Value::Thread(v),
            Kind::Mutex(v) => Value::Mutex(v),
            Kind::CondVar(v) => Value::CondVar(v),
            Kind::Process(v) => Value::Process(v),
            Kind::ModuleFunction(v) => Value::ModuleFunction(v),
            Kind::UserPtr(v) => Value::UserPtr(v),
            Kind::TsParser(v) => Value::TsParser(v),
            Kind::TsNode(v) => Value::TsNode(v),
            Kind::TsCompiledQuery(v) => Value::TsCompiledQuery(v),
            Kind::Sqlite(v) => Value::Sqlite(v),
            Kind::Font(v) => Value::Font(v),
            Kind::Window(v) => Value::Window(v),
            Kind::SymbolWithPos(v) => Value::SymbolWithPos(v),
            Kind::Record(v) => Value::Record(v),
            Kind::LispRecord(v) => Value::LispRecord(v),
            Kind::BoolVector(v) => Value::BoolVector(v),
            Kind::Finalizer(v) => Value::Finalizer(v),
        }
    }
}

impl Value {
    /// Drop a value the VM is done with.  Every kind is a cell address or
    /// an immediate now (nothing to drop); the method stays where the VM
    /// says it is done with a value.
    #[inline(always)]
    pub(crate) fn discard(self) {
        let _ = self;
    }

    /// lisp.h's `FIXNUMP' and `XFIXNUM' in one test of the tag bits, for
    /// a caller that needs no other kind.
    #[inline(always)]
    pub(crate) fn fixnum(self) -> Option<i64> {
        (self.0 & 3 == TAG_INT0).then_some((self.0 as i64) >> 2)
    }
}

/// eval.c's `Vinternal_interpreter_environment' as one scope holds it:
/// the head of the alist of `(SYMBOL . VALUE)' binding conses, with `t'
/// for a lexical scope that binds nothing and a bare symbol for a
/// variable declared locally special (Fdefvar without a value); `nil' is
/// dynamic binding.
///
/// A frame on `Env' is one specbind of `internal-interpreter-environment'
/// (Flet, FletX, funcall_lambda, Feval, readevalloop) and `Env::truncate'
/// its unbind_to; the current environment is the last frame's.  A read is
/// Fassq over it, an assignment XSETCDR on the binding found, and a
/// closure holds the head it was made under (Ffunction), sharing the
/// binding conses of every scope still live: that sharing is the whole of
/// GNU's captured-variable semantics.
#[derive(Clone, Debug)]
pub struct EnvFrame(Value);

impl EnvFrame {
    /// ENVIRONMENT itself, as `Feval' installs its LEXICAL argument and
    /// funcall_lambda a closure's.
    #[inline]
    pub fn from_alist(environment: Value) -> Self {
        Self(environment)
    }

    /// `(t)': a lexical scope binding nothing (eval.c's `list_of_t').
    pub fn lexical() -> Self {
        Self(Value::list([Value::T]))
    }

    /// Dynamic binding: `nil'.
    #[inline]
    pub fn dynamic() -> Self {
        Self(Value::Nil)
    }

    /// BINDINGS consed onto OUTER in order, as Flet conses its varlist:
    /// the last binding is the first entry, the one Fassq finds when a
    /// name repeats.
    pub fn bindings(
        bindings: impl IntoIterator<Item = (SymbolName, Value)>,
        outer: &Value,
    ) -> Self {
        let mut environment = *outer;
        for (symbol, value) in bindings {
            environment = Value::cons(Value::cons(Value::Symbol(symbol), value), environment);
        }
        Self(environment)
    }

    /// The environment alist.
    #[inline]
    pub fn environment(&self) -> &Value {
        &self.0
    }

    /// Whether the scope binds lexically (its environment is non-nil).
    #[inline]
    pub fn is_lexical(&self) -> bool {
        !self.0.is_nil()
    }
}

/// eval.c's `Vinternal_interpreter_environment' and the values `specbind'
/// saved of it: the frames a Rust scope holds live in a vector the
/// collector scans (a plain `Vec' on the Rust heap would not be).
pub type Env = crate::lisp::alloc::RootedVec<EnvFrame>;

/// The current interpreter environment: the last frame's, or `nil' with
/// no frame.
#[inline]
pub(crate) fn current_environment(env: &Env) -> Option<&Value> {
    env.last()
        .map(EnvFrame::environment)
        .filter(|e| !e.is_nil())
}

/// The current interpreter environment as a value (`nil' with no frame).
#[inline]
pub(crate) fn current_environment_value(env: &Env) -> Value {
    env.last().map_or(Value::Nil, |frame| *frame.environment())
}

/// Whether `Vinternal_interpreter_environment' is non-nil.
#[inline]
pub(crate) fn environment_is_lexical(env: &Env) -> bool {
    env.last().is_some_and(EnvFrame::is_lexical)
}

/// eval.c's `Fassq (form, Vinternal_interpreter_environment)': the
/// binding cons whose car is SYMBOL (by identity), entries that are not
/// conses passed over.  An improper alist signals `listp' and a circular
/// one `circular-list', as Fassq's FOR_EACH_TAIL does.
#[inline(always)]
pub(crate) fn assq_binding(
    environment: &Value,
    symbol: &SymbolName,
) -> Result<Option<SharedCons>, LispError> {
    // Fassq's EQ: the binding's car is the symbol's own word (its cell's
    // address with the symbol tag), or, while `symbols-with-pos-enabled'
    // is set, a symbol with position of it. nil and t, whose words are 0
    // and 48, are never bound, and their cells' addresses match no word.
    // The flag is read once: no Lisp runs in the walk.
    if symbols::symbols_with_pos_enabled() {
        return assq_binding_with_pos(environment, symbol);
    }
    assq_binding_bare(environment, symbol)
}

/// `assq_binding' while `symbols-with-pos-enabled' is nil, when EQ is
/// BASE_EQ: the binding whose car is the symbol's own word.
#[inline(always)]
pub(crate) fn assq_binding_bare(
    environment: &Value,
    symbol: &SymbolName,
) -> Result<Option<SharedCons>, LispError> {
    let target = symbol.identity_ptr() | TAG_SYMBOL;
    assq_environment(environment, |bound| bound.word() == target)
}

/// `assq_binding' while `symbols-with-pos-enabled' is set: a binding's car
/// may also be a symbol with position of the symbol whose word is TARGET.
#[cold]
#[inline(never)]
pub(crate) fn assq_binding_with_pos(
    environment: &Value,
    symbol: &SymbolName,
) -> Result<Option<SharedCons>, LispError> {
    let target = symbol.identity_ptr() | TAG_SYMBOL;
    assq_environment(environment, |bound| {
        bound.word() == target || (bound.is_vectorlike() && symbol_with_pos_is(bound, target))
    })
}

#[inline]
fn assq_environment(
    environment: &Value,
    matches: impl Fn(Value) -> bool,
) -> Result<Option<SharedCons>, LispError> {
    let mut tail = match environment.cons_ref() {
        Some(cell) => cell,
        None if environment.is_nil() => return Ok(None),
        None => return Err(improper_environment(environment, false)),
    };
    // FOR_EACH_TAIL's cycle check (Brent): the tortoise moves to the hare
    // at every power of two.
    let mut tortoise = tail.as_ptr();
    let mut steps = 0usize;
    let mut lap = 2usize;
    loop {
        {
            let entry = tail.car.get();
            if let Some(binding) = entry.cons_ref()
                && matches(binding.car.get())
            {
                return Ok(Some(binding));
            }
        }
        let rest = tail.cdr.get();
        let next = match rest.cons_ref() {
            Some(cell) => cell,
            None if rest.is_nil() => return Ok(None),
            None => return Err(improper_environment(environment, false)),
        };
        if next.as_ptr() == tortoise {
            return Err(improper_environment(environment, true));
        }
        steps += 1;
        if steps == lap {
            tortoise = next.as_ptr();
            lap <<= 1;
        }
        tail = next;
    }
}

fn improper_environment(environment: &Value, circular: bool) -> LispError {
    if circular {
        LispError::SignalValue(Value::list([
            Value::Symbol("circular-list".into()),
            *environment,
        ]))
    } else {
        LispError::WrongTypeArgument("listp".into(), *environment)
    }
}

/// Flet's `Fmemq (var, Vinternal_interpreter_environment)': whether NAME
/// is an entry of the environment itself, a bare symbol declared locally
/// special.
/// Flet's `Fmemq (var, Vinternal_interpreter_environment)': whether SYMBOL
/// itself (EQ: its word, or a symbol with position of it while
/// `symbols-with-pos-enabled' is set) is declared special in the lexical
/// environment.
#[inline]
pub(crate) fn environment_declares_special(
    environment: &Value,
    symbol: &SymbolName,
) -> Result<bool, LispError> {
    environment_declares_special_with(environment, symbol, symbols::symbols_with_pos_enabled())
}

/// `environment_declares_special' with `symbols-with-pos-enabled' as
/// WITH_POS, read once by the caller: no Lisp runs in the walk.  An
/// improper environment signals `listp' and a circular one
/// `circular-list', as Fmemq's FOR_EACH_TAIL and CHECK_LIST_END do.
#[inline(always)]
pub(crate) fn environment_declares_special_with(
    environment: &Value,
    symbol: &SymbolName,
    with_pos: bool,
) -> Result<bool, LispError> {
    let target = symbol.identity_ptr() | TAG_SYMBOL;
    if with_pos {
        return memq_environment(environment, |element| {
            element.word() == target
                || (element.is_vectorlike() && symbol_with_pos_is(element, target))
        });
    }
    memq_environment(environment, |element| element.word() == target)
}

/// fns.c:Fmemq over the lexical environment: whether an element satisfies
/// MATCHES.
#[inline]
fn memq_environment(
    environment: &Value,
    matches: impl Fn(Value) -> bool,
) -> Result<bool, LispError> {
    let mut tail = match environment.cons_ref() {
        Some(cell) => cell,
        None if environment.is_nil() => return Ok(false),
        None => return Err(improper_environment(environment, false)),
    };
    // FOR_EACH_TAIL's cycle check (Brent), as assq_environment's.
    let mut tortoise = tail.as_ptr();
    let mut steps = 0usize;
    let mut lap = 2usize;
    loop {
        if matches(tail.car.get()) {
            return Ok(true);
        }
        let rest = tail.cdr.get();
        let next = match rest.cons_ref() {
            Some(cell) => cell,
            None if rest.is_nil() => return Ok(false),
            None => return Err(improper_environment(environment, false)),
        };
        if next.as_ptr() == tortoise {
            return Err(improper_environment(environment, true));
        }
        steps += 1;
        if steps == lap {
            tortoise = next.as_ptr();
            lap <<= 1;
        }
        tail = next;
    }
}

pub(crate) fn make_uninterned_symbol_name(base: &str, id: u64) -> String {
    marked_symbol_name(base, UNINTERNED_SYMBOL_MARKER, id)
}

/// CELL's host text, built first if it is pending.
#[inline(always)]
fn host_text(cell: &crate::lisp::alloc::SymbolCell) -> &str {
    match cell.internal.get() {
        Some(text) => text,
        None => build_host_text(cell),
    }
}

/// The host text of a pending symbol: its name as the string holds it
/// now, then for one of `make_symbol' the uninterned marker and the next
/// of `make-symbol''s ids (`make_uninterned_symbol_name'), for one of
/// `make_private_pending' the private marker, its obarray's id and a
/// serial (`make_fresh_obarray_symbol_name').
#[cold]
#[inline(never)]
fn build_host_text(cell: &crate::lisp::alloc::SymbolCell) -> &str {
    let visible = match cell.lisp_name.get().kind() {
        Kind::StringObject(name) => {
            // The bytes are read and decoded here and now, a read like
            // oblookup's: nothing stores into the name or collects while
            // they are in use.
            name.with_state(|state| string_data::decode_bytes(state.bytes(), state.is_multibyte()))
                .expect("stored string bytes have the internal encoding")
                .0
        }
        _ => String::new(),
    };
    cell.internal
        .install(match cell.internal.pending_obarray() {
            Some(obarray) => make_fresh_obarray_symbol_name(&visible, obarray),
            None => make_uninterned_symbol_name(
                &visible,
                crate::lisp::primitives::next_make_symbol_id(),
            ),
        })
}

pub(crate) fn make_obarray_symbol_name(base: &str, obarray_id: u64) -> String {
    marked_symbol_name(base, OBARRAY_SYMBOL_MARKER, obarray_id)
}

/// BASE, MARKER and ID in decimal, each pushed in turn: through `format!'
/// the text cost most of a `make-symbol'.
fn marked_symbol_name(base: &str, marker: &str, id: u64) -> String {
    let mut digits = [0_u8; 20];
    let mut start = digits.len();
    let mut rest = id;
    loop {
        start -= 1;
        digits[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    let digits = &digits[start..];
    let mut name = String::with_capacity(base.len() + marker.len() + digits.len());
    name.push_str(base);
    name.push_str(marker);
    // The digits are ASCII.
    name.extend(digits.iter().map(|&digit| char::from(digit)));
    name
}

static FRESH_OBARRAY_SYMBOL_SERIAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(1);

/// lread.c:intern_driver allocates a new symbol object on every obarray
/// miss.  A private obarray's symbol is keyed by its name here, so a name
/// uninterned and interned again must not resolve to the old object with
/// its old value, function and plist: each miss gets a fresh serial.
pub(crate) fn make_fresh_obarray_symbol_name(base: &str, obarray_id: u64) -> String {
    let serial = FRESH_OBARRAY_SYMBOL_SERIAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{base}{OBARRAY_SYMBOL_MARKER}{obarray_id}.{serial}")
}

pub(crate) fn is_uninterned_symbol(symbol: &str) -> bool {
    symbol.contains(UNINTERNED_SYMBOL_MARKER_CHAR)
}

/// A symbol interned in a private obarray: its own object, whose Lisp
/// name can equal an initial-obarray symbol's.  The marker is one byte of
/// the text, a control character, so the byte scan of
/// `is_visible_symbol_name' finds it: a `&str' pattern ran the general
/// substring searcher over the name, on every `keywordp' of a symbol.
pub(crate) fn is_private_obarray_symbol(symbol: &str) -> bool {
    memchr::memchr(OBARRAY_SYMBOL_MARKER_CHAR as u8, symbol.as_bytes()).is_some()
}

/// Whether NAME carries neither marker: `visible_symbol_name' returns it
/// unchanged.  A byte scan, where the split cost every symbol of an
/// obarray walk.
pub(crate) fn is_visible_symbol_name(name: &str) -> bool {
    memchr::memchr2(
        UNINTERNED_SYMBOL_MARKER_CHAR as u8,
        OBARRAY_SYMBOL_MARKER_CHAR as u8,
        name.as_bytes(),
    )
    .is_none()
}

pub(crate) fn visible_symbol_name(symbol: &str) -> &str {
    // Character patterns: a one-character `&str' pattern runs the general
    // substring searcher on every name `mapatoms' visits.
    symbol
        .split_once(UNINTERNED_SYMBOL_MARKER_CHAR)
        .or_else(|| symbol.split_once(OBARRAY_SYMBOL_MARKER_CHAR))
        .map(|(visible, _)| visible)
        .unwrap_or(symbol)
}

/// An error datum's symbol as the message prints it: its name escaped as
/// print.c escapes a symbol's, `nil' and `t' as themselves.
fn render_error_symbol(symbol: &Value) -> String {
    match symbol.kind() {
        Kind::Symbol(symbol) => render_error_symbol_name(symbol.host_text()),
        Kind::Nil => "nil".into(),
        Kind::T => "t".into(),
        _ => format!("{symbol}"),
    }
}

fn render_error_symbol_name(symbol: &str) -> String {
    let visible = visible_symbol_name(symbol);
    if visible.is_empty() {
        return "##".into();
    }

    let mut rendered = String::new();
    for ch in visible.chars() {
        if matches!(
            ch,
            '"' | '\\' | '\'' | ';' | '#' | '(' | ')' | ',' | '`' | '[' | ']'
        ) || ch <= ' '
            || ch == '\u{00A0}'
        {
            rendered.push('\\');
        }
        rendered.push(ch);
    }
    rendered
}

pub(crate) fn interned_symbol_value(symbol: String) -> Value {
    Value::Symbol(symbol.into())
}

pub(crate) fn format_float(value: f64) -> String {
    if value.is_infinite() {
        return if value.is_sign_positive() {
            "1.0e+INF".into()
        } else {
            "-1.0e+INF".into()
        };
    }
    // print.c:float_to_string: a NaN's payload, the significand without
    // its quiet bit, as the integer before `.0e+NaN'.
    if value.is_nan() {
        let bits = value.to_bits();
        let payload = bits & 0x0007_FFFF_FFFF_FFFF;
        let sign = if bits >> 63 != 0 { "-" } else { "" };
        return format!("{sign}{payload}.0e+NaN");
    }

    // GNU's dtoastr starts at DBL_DIG significant digits (at one for a
    // subnormal, whose precision is below DBL_DIG: 5e-324, not
    // 4.94065645841247e-324) and grows only until parsing reproduces
    // the same f64.  Rust's Display instead prefers fixed notation for
    // many large integral values, which changes `read' from float to
    // bignum and breaks numeric round trips.
    let abs = value.abs();
    let mut rendered = if abs == 0.0 {
        value.to_string()
    } else {
        let exponent = abs.log10().floor() as i32;
        let first = if abs < f64::MIN_POSITIVE { 1 } else { 15 };
        (first..=17)
            .find_map(|significant| {
                let scientific = exponent < -4 || exponent >= significant;
                let candidate = if scientific {
                    let precision = (significant - 1) as usize;
                    let rendered = format!("{value:.precision$e}");
                    let (mantissa, exponent) = rendered.split_once('e')?;
                    let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
                    let exponent = exponent.parse::<i32>().ok()?;
                    // %g's exponent: a sign and at least two digits.
                    let sign = if exponent < 0 { '-' } else { '+' };
                    format!("{mantissa}e{sign}{:02}", exponent.unsigned_abs())
                } else {
                    let precision = (significant - exponent - 1).max(0) as usize;
                    format!("{value:.precision$}")
                        .trim_end_matches('0')
                        .trim_end_matches('.')
                        .to_string()
                };
                candidate
                    .parse::<f64>()
                    .ok()
                    .filter(|parsed| parsed.to_bits() == value.to_bits())
                    .map(|_| candidate)
            })
            .unwrap_or_else(|| value.to_string())
    };
    if !rendered.contains(['.', 'e', 'E']) {
        rendered.push_str(".0");
    }
    rendered
}

impl Value {
    // Constructors

    pub fn int(n: i64) -> Self {
        Value::Integer(n)
    }

    pub fn big_integer(n: BigInt) -> Self {
        Value::BigInteger(n.into())
    }

    pub fn float(value: f64) -> Self {
        Value::Float(value.into())
    }

    pub fn string(s: &str) -> Self {
        Value::String(s.into())
    }

    pub fn symbol(s: &str) -> Self {
        Value::Symbol(s.into())
    }

    #[inline]
    pub fn cons(car: Value, cdr: Value) -> Self {
        Value::Cons(crate::lisp::alloc::allocate_cons(ConsCell::new(car, cdr)))
    }

    pub(crate) fn positioned_symbol(symbol: Value, position: Value) -> Self {
        Self::SymbolWithPos(SymbolWithPosRef::allocate(symbol, position))
    }

    pub fn vector(items: impl IntoIterator<Item = Value>) -> Self {
        let slots = items.into_iter().collect::<Vec<_>>();
        if !slots.is_empty() {
            // The C footprint: the header word and a word a slot
            // (alloc.c:zero_vector is one static object, outside the
            // census).
            crate::lisp::native_comp::note_lisp_allocation(
                slots.len().saturating_add(1).saturating_mul(8),
            );
        }
        Value::Vector(VectorRef::allocate(slots))
    }

    /// Host-side construction uses the same Lisp lists as the reader and
    /// Fmake_interpreted_closure. The vectors are consumed at construction;
    /// they never become an additional representation of executable code.
    pub fn lambda(params: Vec<SymbolName>, body: Vec<Value>, env: Value) -> Self {
        let parameters = Value::list(params.into_iter().map(Value::Symbol));
        let body = if body.is_empty() {
            Value::list([Value::Nil])
        } else {
            Value::list(body)
        };
        Self::allocated_closure(&[parameters, body, env])
    }

    pub(crate) fn allocated_closure(slots: &[Value]) -> Self {
        Value::Closure(crate::lisp::alloc::ClosureRef::allocate(slots))
    }

    pub fn buffer(id: u64, name: impl Into<String>) -> Self {
        Value::Buffer(BufferRef::new(id, crate::buffer::Buffer::new(&name.into())))
    }

    /// fns.c's Flist over VALUES: a proper list of them, consed from the
    /// last, with no copy of them first.
    pub(crate) fn list_of(values: &[Value]) -> Self {
        let mut result = Value::Nil;
        for value in values.iter().rev() {
            result = Value::cons(*value, result);
        }
        result
    }

    /// Build a proper list from an iterator of values.
    pub fn list(items: impl IntoIterator<Item = Value>) -> Self {
        let items: Vec<Value> = items.into_iter().collect();
        Value::list_of(&items)
    }

    // Predicates

    /// `FLAG ? Qt : Qnil'.
    #[inline(always)]
    pub fn from_bool(flag: bool) -> Value {
        if flag { Value::T } else { Value::Nil }
    }

    /// `NILP': nil is the word zero.
    #[inline(always)]
    pub fn is_nil(&self) -> bool {
        self.0 == 0
    }

    pub fn is_truthy(&self) -> bool {
        !self.is_nil()
    }

    /// INTEGERP: FIXNUMP or BIGNUMP.
    pub fn is_integer(&self) -> bool {
        self.fixnum().is_some() || self.is_bignum()
    }

    /// BIGNUMP: PSEUDOVECTOR_TYPEP of PVEC_BIGNUM, by the tag and the
    /// header alone.
    #[inline(always)]
    pub(crate) fn is_bignum(self) -> bool {
        // SAFETY: as `kind's vectorlike arm.
        self.vectorlike_header().is_some_and(|header| unsafe {
            crate::lisp::alloc::vectors::header_is(header, crate::lisp::alloc::VectorTag::Bignum)
        })
    }

    /// SYMBOL_WITH_POS_P: PSEUDOVECTOR_TYPEP of PVEC_SYMBOL_WITH_POS, by
    /// the tag and the header alone.
    #[inline(always)]
    pub(crate) fn symbol_with_pos_ref(self) -> Option<SymbolWithPosRef> {
        let header = self.vectorlike_header()?;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            crate::lisp::alloc::vectors::header_is(
                header,
                crate::lisp::alloc::VectorTag::SymbolWithPos,
            )
            .then(|| SymbolWithPosRef::from_raw(header))
        }
    }

    /// PSEUDOVECTOR_TYPEP of PVEC_RECORD for a record this implementation
    /// keeps as a host record (`Kind::Record'), by the tag and the header
    /// alone.
    #[inline(always)]
    pub(crate) fn is_host_record(self) -> bool {
        // SAFETY: as `kind's vectorlike arm.
        self.vectorlike_header().is_some_and(|header| unsafe {
            crate::lisp::alloc::vectors::header_is(header, crate::lisp::alloc::VectorTag::Record)
                && !crate::lisp::alloc::vectors::generic_records::record_has_inline_slots(header)
        })
    }

    pub fn is_string(&self) -> bool {
        self.0 & TAG_MASK == TAG_STRING
    }

    /// SYMBOLP: nil, t or a symbol cell -- the symbol tag on any word but
    /// the unbound marker's.
    #[inline(always)]
    pub fn is_symbol(&self) -> bool {
        self.0 & TAG_MASK == TAG_SYMBOL && self.0 != Value::Unbound.0
    }

    /// The symbol a word names, without nil, t and the unbound marker:
    /// `Kind::Symbol' by the tag and one compare, since every symbol cell
    /// lies far above those small words.
    #[inline(always)]
    pub(crate) fn symbol_cell(self) -> Option<SymbolName> {
        if self.0 & TAG_MASK == TAG_SYMBOL && self.0 >= 0x80 {
            // SAFETY: a symbol-tagged word other than nil, t and unbound
            // names an allocated symbol cell, as in `kind'.
            Some(SymbolName::from_ref(unsafe {
                crate::lisp::alloc::SymbolRef::from_raw(
                    self.0 as *mut crate::lisp::alloc::SymbolCell,
                )
            }))
        } else {
            None
        }
    }

    /// nil, t or a fixnum: the immediates `eval' returns as they are.
    #[inline(always)]
    pub(crate) fn is_nil_t_or_fixnum(self) -> bool {
        self.0 == 0 || self.0 == Value::T.0 || self.0 & 3 == TAG_INT0
    }

    /// lisp.h's XTYPE, with its two fixnum tags as one.
    #[inline(always)]
    pub(crate) fn xtype(self) -> usize {
        if self.0 & 3 == TAG_INT0 {
            TAG_INT0
        } else {
            self.0 & TAG_MASK
        }
    }

    /// FIXNUMP: the tag alone.
    #[inline(always)]
    pub(crate) fn is_fixnum(self) -> bool {
        self.0 & 3 == TAG_INT0
    }

    /// `CONSP': lisp.h's TAGGEDP (x, Lisp_Cons), the tag subtracted and
    /// the low bits tested for zero.
    #[inline(always)]
    pub fn is_cons(&self) -> bool {
        self.0.wrapping_sub(TAG_CONS) & TAG_MASK == 0
    }

    /// XCONS after CONSP: the cell, by the tag alone. `kind' builds the
    /// whole classification, which a site that wants a cons or nothing
    /// does not need.
    #[inline(always)]
    pub(crate) fn cons_ref(self) -> Option<SharedCons> {
        // TAGGEDP's difference is XUNTAG's address.
        let cell = self.0.wrapping_sub(TAG_CONS);
        // SAFETY: no value's word is the cons tag alone: a cons-tagged
        // word is only made from a live cell's address (`Value::Cons'
        // from a `SharedCons', never null; `from_word' from such a word;
        // the dump's relocations and the native runtime's cells), as
        // `kind's cons arm and the arm below rely on.  Stated before the
        // test, the fact reaches the callers: LLVM, which inlines this
        // (the MIR inliner does not), folds the arm below into a select
        // and drops the assumptions of the block it speculates,
        // NonNull's among them, which left each caller to test the
        // select's answer against null.
        unsafe { std::hint::assert_unchecked(cell != 0) };
        if cell & TAG_MASK == 0 {
            // SAFETY: as `kind's cons arm.
            Some(unsafe { SharedCons::from_raw(cell as *const ConsCell) })
        } else {
            None
        }
    }

    /// SUBRP for a C primitive (not a native-compiled function), by the
    /// tag and the header alone.
    #[inline(always)]
    pub(crate) fn builtin_ref(self) -> Option<BuiltinRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            (crate::lisp::alloc::vectors::is_subr(header)
                && !crate::lisp::alloc::vectors::subr_is_allocated(header))
            .then(|| BuiltinRef::from_raw(header as usize))
        }
    }

    /// VECTORLIKEP, by the tag alone.
    #[inline(always)]
    pub(crate) fn is_vectorlike(self) -> bool {
        self.0 & TAG_MASK == TAG_VECTORLIKE
    }

    /// The mark of the vectorlike object this word names, whatever its
    /// pseudovector type.
    ///
    /// # Safety
    /// The word names an allocated vectorlike object that is no static
    /// subr (`builtin_ref'), kept while the mark is used.
    #[inline(always)]
    pub(crate) unsafe fn vectorlike_mark<'a>(self) -> crate::lisp::alloc::vectors::VectorMark<'a> {
        debug_assert!(self.is_vectorlike());
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: the caller's contract.
        unsafe { crate::lisp::alloc::vectors::header_mark(header) }
    }

    /// FLOATP, by the tag alone.
    #[inline(always)]
    pub(crate) fn is_float(self) -> bool {
        self.0 & TAG_MASK == TAG_FLOAT
    }

    /// CLOSUREP, by the tag and the header alone.
    #[inline(always)]
    pub(crate) fn closure_ref(self) -> Option<ClosureRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            crate::lisp::alloc::vectors::header_is(header, crate::lisp::alloc::VectorTag::Closure)
                .then(|| ClosureRef::from_raw(header))
        }
    }

    /// CHAR_TABLE_P, by the tag and the header alone.
    #[inline(always)]
    pub(crate) fn char_table_ref(self) -> Option<CharTableRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            crate::lisp::alloc::vectors::header_is(header, crate::lisp::alloc::VectorTag::CharTable)
                .then(|| CharTableRef::from_raw(header))
        }
    }

    /// BOOL_VECTOR_P, by the tag and the header alone.
    #[inline(always)]
    pub(crate) fn bool_vector_ref(self) -> Option<BoolVectorRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            crate::lisp::alloc::vectors::header_is(
                header,
                crate::lisp::alloc::VectorTag::BoolVector,
            )
            .then(|| BoolVectorRef::from_raw(header))
        }
    }

    /// SUB_CHAR_TABLE_P, by the tag and the header alone.
    #[inline(always)]
    pub(crate) fn sub_char_table_ref(self) -> Option<SubCharTableRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            crate::lisp::alloc::vectors::header_is(
                header,
                crate::lisp::alloc::VectorTag::SubCharTable,
            )
            .then(|| SubCharTableRef::from_raw(header))
        }
    }

    /// The header of the vectorlike object this word names (VECTORLIKEP,
    /// by the tag alone), whose size word the caller reads.
    #[inline(always)]
    pub(crate) fn vectorlike_header(self) -> Option<*mut crate::lisp::alloc::VectorHeader> {
        (self.0 & TAG_MASK == TAG_VECTORLIKE)
            .then(|| self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader)
    }

    /// NATIVE_COMP_FUNCTIONP: a subr allocated for native code, by the tag
    /// and the header alone.
    #[inline(always)]
    pub(crate) fn native_function_ref(self) -> Option<NativeFunctionRef> {
        if self.0 & TAG_MASK != TAG_VECTORLIKE {
            return None;
        }
        let header = self.0.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
        // SAFETY: as `kind's vectorlike arm.
        unsafe {
            (crate::lisp::alloc::vectors::is_subr(header)
                && crate::lisp::alloc::vectors::subr_is_allocated(header))
            .then(|| NativeFunctionRef::from_raw(header))
        }
    }

    /// `LISTP': nil or a cons (`NILP (x) || CONSP (x)'), by the word alone.
    #[inline(always)]
    pub fn is_list(&self) -> bool {
        self.0 == 0 || self.is_cons()
    }

    // Accessors

    /// GNU's `CHECK_FIXNUM', which names `fixnump' -- NOT `integerp'.
    ///
    /// `as_integer' below is the `CHECK_INTEGER' analogue and names
    /// `integerp'; the two are genuinely different predicates and GNU picks
    /// deliberately.  `(nth 'a '(1))' signals `integerp' while
    /// `(get-unused-iso-final-char 'a 94)' signals `fixnump', so a primitive
    /// mirroring CHECK_FIXNUM must use this one.
    pub fn as_fixnum(&self) -> Result<i64, LispError> {
        match self.kind() {
            Kind::Integer(n) => Ok(n),
            // A bignum is an integer but not a fixnum, which is exactly what
            // CHECK_FIXNUM rejects.
            _ => Err(LispError::WrongTypeArgument("fixnump".into(), *self)),
        }
    }

    /// `as_integer' for a caller that only asks whether the value is an
    /// integer in range: no error is built for any other value.
    #[inline]
    pub fn integer_value(&self) -> Option<i64> {
        match self.kind() {
            Kind::Integer(n) => Some(n),
            Kind::BigInteger(n) => n.to_i64(),
            _ => None,
        }
    }

    pub fn as_integer(&self) -> Result<i64, LispError> {
        // GNU's CHECK_INTEGER names `integerp'; CHECK_FIXNUM names `fixnump'
        // and is spelled `as_fixnum' above.
        match self.kind() {
            Kind::Integer(n) => Ok(n),
            Kind::BigInteger(n) => n
                .to_i64()
                .ok_or_else(|| LispError::WrongTypeArgument("fixnump".into(), *self)),
            _ => Err(LispError::WrongTypeArgument("integerp".into(), *self)),
        }
    }

    pub fn as_float(&self) -> Result<f64, LispError> {
        // Arithmetic contexts: GNU's coercion check names
        // `number-or-marker-p' ((+ 'a 1) => (number-or-marker-p a)).
        match self.kind() {
            Kind::Float(f) => Ok(f.get()),
            Kind::Integer(n) => Ok(n as f64),
            Kind::BigInteger(n) => n
                .to_f64()
                .ok_or_else(|| LispError::WrongTypeArgument("number-or-marker-p".into(), *self)),
            _ => Err(LispError::WrongTypeArgument(
                "number-or-marker-p".into(),
                *self,
            )),
        }
    }

    pub fn as_string(&self) -> Result<String, LispError> {
        match self.kind() {
            Kind::StringObject(s) => Ok(s.borrow().text()),
            _ => Err(LispError::WrongTypeArgument("stringp".into(), *self)),
        }
    }

    /// EQ (self, Qkey): whether this is the cached key's symbol.
    #[inline]
    pub(crate) fn is_key(&self, key: symbols::SymbolKey) -> bool {
        PropertyKey::is(key, *self)
    }

    /// `as_symbol_host_text' for a caller that only asks: None for a value
    /// that is no symbol, with no error built.
    #[inline]
    pub fn symbol_host_text(&self) -> Option<&str> {
        match self.kind() {
            Kind::Nil => Some("nil"),
            Kind::T => Some("t"),
            Kind::Symbol(_) => Some(self.symbol_name_by_tag().expect("symbol tag")),
            _ => None,
        }
    }

    pub fn as_symbol_host_text(&self) -> Result<&str, LispError> {
        match self.kind() {
            Kind::Nil => Ok("nil"),
            Kind::T => Ok("t"),
            Kind::Symbol(_) => Ok(self.symbol_name_by_tag().expect("symbol tag")),
            _ => Err(LispError::WrongTypeArgument("symbolp".into(), *self)),
        }
    }

    /// lisp.h:CHECK_SYMBOL: the wrong-type-argument `symbolp' error for a
    /// value that is no symbol, and nothing read of one that is.
    #[inline]
    pub fn check_symbol(&self) -> Result<(), LispError> {
        if self.is_symbol() {
            Ok(())
        } else {
            Err(LispError::WrongTypeArgument("symbolp".into(), *self))
        }
    }

    /// `car' for a caller that only asks: None for a value that is no
    /// list, with no error built.
    #[inline]
    pub fn car_if_list(&self) -> Option<Value> {
        match self.cons_ref() {
            Some(cell) => Some(cell.car.get()),
            None => self.is_nil().then_some(Value::Nil),
        }
    }

    /// `cdr' for a caller that only asks, as `car_if_list'.
    #[inline]
    pub fn cdr_if_list(&self) -> Option<Value> {
        match self.cons_ref() {
            Some(cell) => Some(cell.cdr.get()),
            None => self.is_nil().then_some(Value::Nil),
        }
    }

    pub fn car(&self) -> Result<Value, LispError> {
        match self.cons_ref() {
            Some(cell) => Ok(cell.car.get()),
            None if self.is_nil() => Ok(Value::Nil),
            None => Err(LispError::WrongTypeArgument("listp".into(), *self)),
        }
    }

    pub fn cdr(&self) -> Result<Value, LispError> {
        match self.cons_ref() {
            Some(cell) => Ok(cell.cdr.get()),
            None if self.is_nil() => Ok(Value::Nil),
            None => Err(LispError::WrongTypeArgument("listp".into(), *self)),
        }
    }

    pub fn set_car(&self, new_car: Value) -> Result<(), LispError> {
        match self.kind() {
            Kind::Cons(cell) => {
                cell.car.set(new_car);
                Ok(())
            }
            _ => Err(LispError::WrongTypeArgument("consp".into(), *self)),
        }
    }

    pub fn set_cdr(&self, new_cdr: Value) -> Result<(), LispError> {
        match self.kind() {
            Kind::Cons(cell) => {
                cell.cdr.set(new_cdr);
                Ok(())
            }
            _ => Err(LispError::WrongTypeArgument("consp".into(), *self)),
        }
    }

    pub fn cons_cells(&self) -> Option<ConsCells> {
        match self.kind() {
            Kind::Cons(cell) => Some((ConsSlot::car(&cell), ConsSlot::cdr(&cell))),
            _ => None,
        }
    }

    pub fn cons_id(&self) -> Option<usize> {
        match self.kind() {
            Kind::Cons(cell) => Some(ConsCell::identity(&cell)),
            _ => None,
        }
    }

    pub fn cons_values(&self) -> Option<(Value, Value)> {
        match self.kind() {
            Kind::Cons(cell) => Some((cell.car.get(), cell.cdr.get())),
            _ => None,
        }
    }

    /// Convert a proper list to a Vec.
    pub fn to_vec(self) -> Result<Vec<Value>, LispError> {
        let mut result = Vec::new();
        self.extend_list_elements(&mut result)?;
        Ok(result)
    }

    /// fns.c:concat_to_list's and Fcopy_sequence's walk of a list: its
    /// first element, then FOR_EACH_TAIL from its cdr (where a cycle is
    /// found from), and CHECK_LIST_END (tail, tail).
    pub(crate) fn concat_list_elements(self) -> Result<Vec<Value>, LispError> {
        let mut items = Vec::new();
        self.visit_concat_list_elements(|item| items.push(item))?;
        Ok(items)
    }

    /// `concat_list_elements` handing each element to VISIT as it is read.
    #[inline]
    pub(crate) fn visit_concat_list_elements(
        self,
        mut visit: impl FnMut(Value),
    ) -> Result<(), LispError> {
        let Some(cell) = self.cons_ref() else {
            return if self.is_nil() {
                Ok(())
            } else {
                Err(LispError::WrongTypeArgument("listp".into(), self))
            };
        };
        visit(cell.car.get());
        let mut tail = cell.cdr.get();
        let mut walk = TailWalk::new(tail);
        while let Some(cell) = tail.cons_ref() {
            visit(cell.car.get());
            tail = cell.cdr.get();
            if walk.cycled_no_quit(tail) {
                return Err(circular_list(tail));
            }
        }
        if tail.is_nil() {
            Ok(())
        } else {
            Err(LispError::WrongTypeArgument("listp".into(), tail))
        }
    }

    /// Append the elements of a proper list to an existing value buffer.
    ///
    /// Source evaluation and other callers share this path so cycle and
    /// improper-list handling cannot drift between independent list walkers.
    pub(crate) fn extend_list_elements(&self, result: &mut Vec<Value>) -> Result<(), LispError> {
        self.visit_list_elements(|value| {
            result.push(value);
            Ok(())
        })
    }

    /// Visit the actual list fields without allocating an argument copy.
    /// Retains the same cycle and improper-tail checks as `to_vec`.
    #[inline]
    pub(crate) fn visit_list_elements(
        &self,
        mut visit: impl FnMut(Value) -> Result<(), LispError>,
    ) -> Result<(), LispError> {
        let mut current = *self;
        let mut walk = TailWalk::new(current);
        // CONSP and NILP by the word, as FOR_EACH_TAIL tests them.
        while let Some(cell) = current.cons_ref() {
            visit(cell.car.get())?;
            current = cell.cdr.get();
            if walk.cycled_no_quit(current) {
                return Err(circular_list(current));
            }
        }
        if current.is_nil() {
            Ok(())
        } else {
            Err(LispError::WrongTypeArgument("listp".into(), current))
        }
    }

    pub fn type_name(&self) -> String {
        match self.kind() {
            Kind::Nil => "nil".into(),
            Kind::T => "t".into(),
            Kind::Integer(_) => "integer".into(),
            Kind::BigInteger(_) => "integer".into(),
            Kind::Float(_) => "float".into(),
            Kind::StringObject(_) => "string".into(),
            Kind::Symbol(_) => "symbol".into(),
            Kind::Cons(_) => "cons".into(),
            Kind::Vector(_) => "vector".into(),
            Kind::BuiltinFunc(name) => format!("builtin<{}>", name),
            Kind::NativeFunction(function) => format!("native-function<{}>", function.name()),
            Kind::NativeCompUnit(_) => "native-comp-unit".into(),
            Kind::Closure(closure) => if closure.is_bytecode() {
                "byte-code-function"
            } else {
                "lambda"
            }
            .into(),
            Kind::Buffer(buffer) => format!("buffer<{}>", buffer.borrow().display_name_text()),
            Kind::Marker(id) => format!("marker<{}>", id),
            Kind::Overlay(id) => format!("overlay<{}>", id),
            Kind::HashTable(table) => format!("hash-table<{:x}>", table.identity()),
            Kind::CharTable(id) => format!("char-table<{}>", id),
            Kind::SubCharTable(id) => format!("sub-char-table<{:x}>", id.identity()),
            Kind::Frame(id) => format!("frame<{}>", id.borrow().id),
            Kind::Terminal(terminal) => format!("terminal<{}>", terminal.id),
            Kind::Obarray(obarray) => format!("obarray<0x{:x}>", obarray.identity()),
            Kind::WindowConfiguration(_) => "window-configuration".into(),
            Kind::Thread(thread) => format!("thread<0x{:x}>", thread.identity()),
            Kind::Mutex(mutex) => format!("mutex<0x{:x}>", mutex.identity()),
            Kind::CondVar(condvar) => format!("condvar<0x{:x}>", condvar.identity()),
            Kind::Process(process) => format!("process<0x{:x}>", process.identity()),
            Kind::ModuleFunction(function) => {
                format!("module-function<0x{:x}>", function.identity())
            }
            Kind::UserPtr(pointer) => format!("user-ptr<0x{:x}>", pointer.identity()),
            Kind::TsParser(parser) => format!("treesit-parser<0x{:x}>", parser.identity()),
            Kind::TsNode(node) => format!("treesit-node<0x{:x}>", node.identity()),
            Kind::TsCompiledQuery(query) => {
                format!("treesit-compiled-query<0x{:x}>", query.identity())
            }
            Kind::Sqlite(object) => format!("sqlite<0x{:x}>", object.identity()),
            Kind::Font(font) => format!("font<0x{:x}>", font.identity()),
            Kind::SymbolWithPos(_) => "symbol-with-pos".into(),
            Kind::Record(record) => format!("record<{}>", record.id),
            Kind::Window(window) => format!("window<{:x}>", window.identity()),
            Kind::LispRecord(record) => format!("record<{:x}>", record.identity()),
            Kind::BoolVector(vector) => format!("bool-vector<{:x}>", vector.identity()),
            Kind::Finalizer(object) => format!("finalizer<{:x}>", object.identity()),
            Kind::Unbound => "unbound".into(),
        }
    }
}

/// The `Kind' of each of ITEMS, for slice patterns over list elements.
pub fn kinds(items: &[Value]) -> Vec<Kind> {
    items.iter().map(|v| v.kind()).collect()
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        values_equal_recursive(self, other, &mut None)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_value(self, f, &mut HashSet::new())
    }
}

fn values_equal_recursive(
    left: &Value,
    right: &Value,
    seen: &mut Option<HashSet<(usize, usize)>>,
) -> bool {
    match (left.kind(), right.kind()) {
        (Kind::Nil, Kind::Nil) => true,
        (Kind::T, Kind::T) => true,
        (Kind::Integer(a), Kind::Integer(b)) => a == b,
        (Kind::BigInteger(a), Kind::BigInteger(b)) => a == b,
        (Kind::Integer(a), Kind::BigInteger(b)) | (Kind::BigInteger(b), Kind::Integer(a)) => {
            BigInt::from(a) == *b
        }
        // fns.c internal_equal via same_float: representation equality
        // (NaN equals NaN; 0.0 differs from -0.0).
        (Kind::Float(a), Kind::Float(b)) => a.to_bits() == b.to_bits(),
        (Kind::StringObject(a), Kind::StringObject(b)) => a == b,
        (Kind::Symbol(a), Kind::Symbol(b)) => a == b,
        (Kind::Cons(a), Kind::Cons(b)) => {
            if SharedCons::ptr_eq(&a, &b) {
                return true;
            }
            let ids = (ConsCell::identity(&a), ConsCell::identity(&b));
            if !seen.get_or_insert_with(HashSet::new).insert(ids) {
                return true;
            }
            values_equal_recursive(&a.car.get(), &b.car.get(), seen)
                && values_equal_recursive(&a.cdr.get(), &b.cdr.get(), seen)
        }
        (Kind::Vector(a), Kind::Vector(b)) => {
            if a.ptr_eq(&b) {
                return true;
            }
            let ids = (a.identity(), b.identity());
            if !seen.get_or_insert_with(HashSet::new).insert(ids) {
                return true;
            }
            let a = a.slots();
            let b = b.slots();
            a.len() == b.len() && a.zip(b).all(|(a, b)| values_equal_recursive(&a, &b, seen))
        }
        (Kind::BuiltinFunc(a), Kind::BuiltinFunc(b)) => a == b,
        (Kind::NativeFunction(a), Kind::NativeFunction(b)) => a.ptr_eq(&b),
        (Kind::NativeCompUnit(a), Kind::NativeCompUnit(b)) => a.ptr_eq(&b),
        (Kind::Closure(a), Kind::Closure(b)) => {
            if a.ptr_eq(&b)
                || !seen
                    .get_or_insert_with(HashSet::new)
                    .insert((a.identity(), b.identity()))
            {
                return true;
            }
            a.public_len() == b.public_len()
                && a.slots()
                    .zip(b.slots())
                    .all(|(a, b)| values_equal_recursive(&a, &b, seen))
        }
        (Kind::Buffer(a), Kind::Buffer(b)) => a.ptr_eq(&b),
        (Kind::Marker(a), Kind::Marker(b)) => a == b,
        (Kind::Overlay(a), Kind::Overlay(b)) => a == b,
        (Kind::CharTable(a), Kind::CharTable(b)) => {
            if a == b
                || !seen
                    .get_or_insert_with(HashSet::new)
                    .insert((a.identity(), b.identity()))
            {
                return true;
            }
            a.slot_count() == b.slot_count()
                && a.slots()
                    .zip(b.slots())
                    .all(|(a, b)| values_equal_recursive(&a, &b, seen))
        }
        (Kind::SubCharTable(a), Kind::SubCharTable(b)) => {
            if a == b
                || !seen
                    .get_or_insert_with(HashSet::new)
                    .insert((a.identity(), b.identity()))
            {
                return true;
            }
            a.depth() == b.depth()
                && a.min_char() == b.min_char()
                && a.slots()
                    .zip(b.slots())
                    .all(|(a, b)| values_equal_recursive(&a, &b, seen))
        }
        (Kind::Frame(a), Kind::Frame(b)) => a == b,
        (Kind::Terminal(a), Kind::Terminal(b)) => a.ptr_eq(&b),
        (Kind::SymbolWithPos(a), Kind::SymbolWithPos(b)) => a.ptr_eq(&b),
        (Kind::HashTable(a), Kind::HashTable(b)) => a == b,
        (Kind::Record(a), Kind::Record(b)) => a.ptr_eq(&b),
        (Kind::Window(a), Kind::Window(b)) => a.ptr_eq(&b),
        (Kind::Thread(a), Kind::Thread(b)) => a == b,
        (Kind::Mutex(a), Kind::Mutex(b)) => a == b,
        (Kind::CondVar(a), Kind::CondVar(b)) => a == b,
        (Kind::Process(a), Kind::Process(b)) => a == b,
        (Kind::ModuleFunction(a), Kind::ModuleFunction(b)) => a == b,
        (Kind::UserPtr(a), Kind::UserPtr(b)) => a == b,
        (Kind::TsParser(a), Kind::TsParser(b)) => a == b,
        (Kind::TsNode(a), Kind::TsNode(b)) => a == b,
        (Kind::TsCompiledQuery(a), Kind::TsCompiledQuery(b)) => a == b,
        (Kind::Sqlite(a), Kind::Sqlite(b)) => a == b,
        (Kind::Font(a), Kind::Font(b)) => a == b,
        (Kind::LispRecord(a), Kind::LispRecord(b)) => a.ptr_eq(&b),
        (Kind::BoolVector(a), Kind::BoolVector(b)) => a.identity() == b.identity(),
        (Kind::Finalizer(a), Kind::Finalizer(b)) => a == b,
        (Kind::Unbound, Kind::Unbound) => true,
        _ => false,
    }
}

fn format_value(
    value: &Value,
    f: &mut fmt::Formatter<'_>,
    seen: &mut HashSet<usize>,
) -> fmt::Result {
    match value.kind() {
        Kind::Nil => write!(f, "nil"),
        Kind::T => write!(f, "t"),
        Kind::Integer(n) => write!(f, "{}", n),
        Kind::BigInteger(n) => write!(f, "{}", n),
        Kind::Float(v) => write!(f, "{}", format_float(v.get())),
        Kind::StringObject(state) => {
            write!(f, "\"{}\"", state.borrow().text())
        }
        Kind::Symbol(s) => write!(f, "{}", visible_symbol_name(s.host_text())),
        Kind::Vector(vector) => {
            let id = vector.identity();
            if !seen.insert(id) {
                return write!(f, "#<circular-vector>");
            }
            write!(f, "[")?;
            for (index, value) in vector.slots().enumerate() {
                if index != 0 {
                    write!(f, " ")?;
                }
                format_value(&value, f, seen)?;
            }
            seen.remove(&id);
            write!(f, "]")
        }
        Kind::Cons(cell) => {
            // GNU prints reader shorthands: (quote X) as 'X and
            // (function X) as #'X.
            if let Kind::Symbol(head) = cell.car.get().kind()
                && (head.is_named("quote") || head.is_named("function"))
                && let Kind::Cons(inner) = cell.cdr.get().kind()
                && matches!(inner.cdr.get().kind(), Kind::Nil)
            {
                write!(f, "{}", if head.is_named("quote") { "'" } else { "#'" })?;
                return format_value(&inner.car.get(), f, seen);
            }
            write!(f, "(")?;
            let mut current = *value;
            let mut first = true;
            loop {
                match current.kind() {
                    Kind::Cons(cell) => {
                        let id = ConsCell::identity(&cell);
                        if !seen.insert(id) {
                            if !first {
                                write!(f, " ")?;
                            }
                            write!(f, "#<circular-list>")?;
                            break;
                        }
                        if !first {
                            write!(f, " ")?;
                        }
                        format_value(&cell.car.get(), f, seen)?;
                        first = false;
                        current = cell.cdr.get();
                    }
                    Kind::Nil => break,
                    other => {
                        write!(f, " . ")?;
                        format_value(&other.value(), f, seen)?;
                        break;
                    }
                }
            }
            write!(f, ")")
        }
        Kind::BuiltinFunc(name) => write!(f, "#<builtin {}>", name),
        Kind::NativeFunction(function) => write!(f, "#<subr {}>", function.name()),
        Kind::NativeCompUnit(unit) => write!(f, "#<native-comp-unit {}>", unit.field(0)),
        Kind::Closure(lambda) => write!(f, "#<lambda {}>", lambda.parameters()),
        Kind::Buffer(buffer) => write!(f, "#<buffer {}>", buffer.borrow().display_name_text()),
        Kind::Marker(id) => write!(f, "#<marker id:{}>", id),
        Kind::Overlay(id) => write!(f, "#<overlay id:{}>", id),
        Kind::HashTable(table) => write!(f, "#<hash-table {:x}>", table.identity()),
        Kind::CharTable(id) => write!(f, "#<char-table {id}>"),
        Kind::SubCharTable(id) => write!(f, "#<sub-char-table {:x}>", id.identity()),
        Kind::Frame(id) => write!(f, "#<frame id:{}>", id.borrow().id),
        Kind::Terminal(terminal) => write!(f, "#<terminal id:{}>", terminal.id),
        Kind::Obarray(obarray) => write!(f, "#<obarray 0x{:x}>", obarray.identity()),
        Kind::WindowConfiguration(_) => write!(f, "#<window-configuration>"),
        Kind::Thread(thread) => write!(f, "#<thread 0x{:x}>", thread.identity()),
        Kind::Mutex(mutex) => write!(f, "#<mutex 0x{:x}>", mutex.identity()),
        Kind::CondVar(condvar) => write!(f, "#<condvar 0x{:x}>", condvar.identity()),
        Kind::Process(process) => write!(f, "#<process 0x{:x}>", process.identity()),
        Kind::ModuleFunction(function) => {
            write!(f, "#<module function 0x{:x}>", function.identity())
        }
        Kind::UserPtr(pointer) => write!(f, "#<user-ptr 0x{:x}>", pointer.identity()),
        Kind::TsParser(parser) => write!(f, "#<treesit-parser 0x{:x}>", parser.identity()),
        Kind::TsNode(node) => write!(f, "#<treesit-node 0x{:x}>", node.identity()),
        Kind::TsCompiledQuery(_) => write!(f, "#<treesit-compiled-query>"),
        Kind::Sqlite(object) => write!(f, "#<sqlite 0x{:x}>", object.identity()),
        Kind::Font(font) => write!(f, "#<font 0x{:x}>", font.identity()),
        Kind::SymbolWithPos(object) => {
            write!(f, "#<symbol {} at {}>", object.symbol(), object.position())
        }
        Kind::Record(record) => write!(f, "#<record id:{}>", record.id),
        // print.c's `#<window N', by the window's sequence number.
        Kind::Window(window) => write!(f, "#<window {}>", window.sequence_number()),
        Kind::LispRecord(record) => write!(f, "#<record {:x}>", record.identity()),
        // print.c's form of a bool vector: its length, then its bytes.
        Kind::BoolVector(vector) => {
            write!(f, "#&{}\"", vector.len())?;
            for index in 0..vector.len().div_ceil(8) {
                let byte = (vector.words()[index / 8].get() >> (8 * (index % 8))) as u8;
                match byte {
                    b'"' | b'\\' => write!(f, "\\{}", byte as char)?,
                    0x20..=0x7e => write!(f, "{}", byte as char)?,
                    _ => write!(f, "\\{byte:o}")?,
                }
            }
            write!(f, "\"")
        }
        // print.c prints a finalizer as `#<finalizer>' with no identity.
        Kind::Finalizer(_) => write!(f, "#<finalizer>"),
        Kind::Unbound => write!(f, "#<unbound>"),
    }
}

/// An orderly process termination requested by `kill-emacs`, or the
/// return to the command loop after a C stack overflow.
///
/// This is evaluator control flow, not a Lisp condition: GNU's native
/// `kill-emacs` is `noreturn`, so `condition-case`, `handler-bind`, and
/// `unwind-protect` cannot intercept it.  Neither can they intercept
/// sysdep.c:handle_sigsegv's siglongjmp to keyboard.c's command_loop,
/// which leaves every frame between without running its unwind forms or
/// restoring its bindings; `c_stack_overflow' marks that exit, which the
/// innermost command loop takes (`command_loop').
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmacsTermination {
    pub exit_code: i32,
    pub restart: bool,
    pub c_stack_overflow: bool,
}

/// Lisp errors and non-local evaluator control flow: the kind, boxed in
/// `LispError' so that `Result<Value, LispError>' is two words and comes
/// back in registers (eval_sub returns a `Lisp_Object'; a signal is a
/// non-local exit whose data is off the fast path).
#[derive(Clone, Debug)]
pub enum LispErrorKind {
    /// Type mismatch: expected, got
    TypeError(String, String),
    /// GNU's `(wrong-type-argument PREDICATE VALUE)': the predicate symbol
    /// the failed check names, and the offending value itself.  The older
    /// `TypeError' carried a type *name* instead of the value, which is
    /// visible in every condition datum and error message (finding 57);
    /// construction sites migrate here as their predicates are verified
    /// against the oracle.
    WrongTypeArgument(String, Value),
    /// eval.c's `(void-variable SYMBOL)': the symbol object itself, so a
    /// void uninterned variable's error names that symbol.
    Void(Value),
    /// data.c's `(void-function SYMBOL)': the symbol object itself.
    VoidFunction(Value),
    /// Wrong number of arguments
    WrongNumberOfArgs(String, usize),
    /// Generic error with a message (like Emacs's `error` function)
    Signal(String),
    /// Generic error with explicit condition payload.
    SignalValue(Value),
    /// Non-local exit via `throw`.
    Throw(Value, Value),
    /// Orderly, non-catchable process termination via `kill-emacs`.
    Terminate(EmacsTermination),
    /// End of input during read
    EndOfInput,
    /// Reader syntax error
    ReadError(String),
}

impl LispErrorKind {
    pub fn condition_type(&self) -> String {
        self.condition_symbol().host_text().to_owned()
    }

    /// The signaled condition: the car of a signal's data, or the symbol
    /// the C core signals for the error (a Qsymbol, by its fixed slot).
    pub fn condition_symbol(&self) -> SymbolName {
        let key = match self {
            LispErrorKind::TypeError(_, _) | LispErrorKind::WrongTypeArgument(_, _) => {
                cached_symbol!("wrong-type-argument")
            }
            LispErrorKind::Void(_) => cached_symbol!("void-variable"),
            LispErrorKind::VoidFunction(_) => cached_symbol!("void-function"),
            LispErrorKind::WrongNumberOfArgs(_, _) => cached_symbol!("wrong-number-of-arguments"),
            LispErrorKind::Signal(_) => cached_symbol!("error"),
            LispErrorKind::SignalValue(value) => match value.car_if_list().map(|v| v.kind()) {
                Some(Kind::Symbol(symbol)) => return symbol,
                _ => cached_symbol!("error"),
            },
            LispErrorKind::Throw(_, _) => cached_symbol!("no-catch"),
            LispErrorKind::Terminate(_) => {
                unreachable!("process termination is non-catchable evaluator control flow")
            }
            LispErrorKind::EndOfInput => cached_symbol!("end-of-file"),
            LispErrorKind::ReadError(_) => cached_symbol!("invalid-read-syntax"),
        };
        key.with(|symbol| *symbol)
    }
}

impl fmt::Display for LispErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LispErrorKind::TypeError(expected, got) => {
                write!(f, "Wrong type argument: {}, {}", expected, got)
            }
            LispErrorKind::WrongTypeArgument(predicate, value) => {
                write!(f, "Wrong type argument: {}, {}", predicate, value)
            }
            LispErrorKind::Void(symbol) => write!(
                f,
                "Symbol's value as variable is void: {}",
                render_error_symbol(symbol)
            ),
            LispErrorKind::VoidFunction(symbol) => {
                write!(
                    f,
                    "Symbol's function definition is void: {}",
                    render_error_symbol(symbol)
                )
            }
            LispErrorKind::WrongNumberOfArgs(name, n) => {
                write!(f, "Wrong number of arguments: {}, {}", name, n)
            }
            LispErrorKind::Signal(msg) => write!(f, "{}", msg),
            LispErrorKind::SignalValue(value) => match value.to_vec() {
                Ok(items)
                    if items.len() == 2
                        && crate::lisp::types::eq_symbol_named(items[0], "void-variable") =>
                {
                    // Preserve the host diagnostic when Fsymbol_value
                    // carries its original Lisp object instead of a name.
                    write!(f, "Symbol's value as variable is void: {}", items[1])
                }
                Ok(items)
                    if items.len() >= 2
                        && matches!(items.first().map(|v| v.kind()), Some(Kind::Symbol(kind)) if kind.is_named("search-failed")) =>
                {
                    match items[1].kind() {
                        Kind::StringObject(object) => {
                            write!(f, "{:?}", object.borrow().text())
                        }
                        value => write!(f, "{value}"),
                    }
                }
                Ok(items)
                    if items.len() >= 4
                        && matches!(items.first().map(|v| v.kind()), Some(Kind::Symbol(kind)) if kind.is_named("file-error") || kind.is_named("file-missing")) =>
                {
                    let message = match items[1].kind() {
                        Kind::StringObject(text) => text.borrow().text(),
                        _ => return write!(f, "{}", value),
                    };
                    let detail = match items[2].kind() {
                        Kind::StringObject(text) => text.borrow().text(),
                        _ => return write!(f, "{}", value),
                    };
                    let path = match items[3].kind() {
                        Kind::StringObject(text) => text.borrow().text(),
                        _ => return write!(f, "{}", value),
                    };
                    write!(f, "{}: {}, {}", message, detail, path)
                }
                Ok(items) if items.len() >= 2 => match items[1].kind() {
                    Kind::StringObject(object) => {
                        write!(f, "{}", object.borrow().text())
                    }
                    value => write!(f, "{value}"),
                },
                _ => write!(f, "{}", value),
            },
            LispErrorKind::Throw(tag, value) => write!(f, "No catch for {}: {}", tag, value),
            LispErrorKind::Terminate(termination) => {
                if termination.restart {
                    write!(
                        f,
                        "Emacs requested restart with exit code {}",
                        termination.exit_code
                    )
                } else {
                    write!(
                        f,
                        "Emacs requested exit with code {}",
                        termination.exit_code
                    )
                }
            }
            LispErrorKind::EndOfInput => write!(f, "End of file during parsing"),
            LispErrorKind::ReadError(msg) => write!(f, "Invalid read syntax: {}", msg),
        }
    }
}

/// A Lisp error: one word (the boxed kind), so that a `Result<Value,
/// LispError>' is two words and comes back in registers, as `eval_sub''s
/// `Lisp_Object' does.  The constructors keep the variants' names; a
/// site that reads the kind asks `kind' (a reference) or `into_kind'.
#[derive(Clone)]
pub struct LispError(Box<ErrorBox>);

/// A `LispError's box: the kind, and whether signal_or_quit's work for the
/// signal (`signal-hook-function', handler-bind, the debugger) is done --
/// at the first frame boundary or catch it reaches, once.
#[derive(Clone)]
struct ErrorBox {
    kind: LispErrorKind,
    signaled: bool,
    /// For a signal that left a `handler-bind' handler: the handler
    /// search that chose its catcher passed over eval.c's SKIP_CONDITIONS
    /// entries, those from the handler's own `handler-bind' form to the
    /// first signal's point, so no catcher registered at or above this
    /// index of `active_handlers' is it.
    skip_floor: Option<usize>,
    /// How Fsignal's ERROR-SYMBOL and DATA made the signal's object, which
    /// `signal-hook-function' is called with as they were.
    signal_form: SignalForm,
}

/// The form of a `signal' call's arguments, from which signal_or_quit's
/// ERROR-SYMBOL and DATA come back out of its error object.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignalForm {
    /// (ERROR-SYMBOL . DATA): the object's car and cdr.
    Cons,
    /// A nil ERROR-SYMBOL: DATA is the object.
    NilSymbol,
    /// An error object as ERROR-SYMBOL, DATA nil.
    Object,
}

#[allow(non_snake_case)]
impl LispError {
    #[inline]
    fn boxed(kind: LispErrorKind) -> Self {
        Self(Box::new(ErrorBox {
            kind,
            signaled: false,
            skip_floor: None,
            signal_form: SignalForm::Cons,
        }))
    }

    /// The signal of OBJECT that Fsignal's arguments in FORM made.
    pub(crate) fn signal_of(object: Value, form: SignalForm) -> Self {
        let mut error = Self::SignalValue(object);
        error.0.signal_form = form;
        error
    }

    /// The form of the `signal' call's arguments the object came from.
    #[inline]
    pub(crate) fn signal_form(&self) -> SignalForm {
        self.0.signal_form
    }

    #[inline]
    pub fn kind(&self) -> &LispErrorKind {
        &self.0.kind
    }

    #[inline]
    pub fn kind_mut(&mut self) -> &mut LispErrorKind {
        &mut self.0.kind
    }

    #[inline]
    pub fn into_kind(self) -> LispErrorKind {
        self.0.kind
    }

    /// Whether signal_or_quit's once-per-signal work has been done for
    /// this signal.
    #[inline]
    pub(crate) fn signaled(&self) -> bool {
        self.0.signaled
    }

    #[inline]
    pub(crate) fn mark_signaled(&mut self) {
        self.0.signaled = true;
    }

    /// Whether the catcher registered at REGISTRY in `active_handlers'
    /// is among the entries this signal's handler search skipped.
    #[inline]
    pub(crate) fn skipped_by_search(&self, registry: usize) -> bool {
        self.0.skip_floor.is_some_and(|floor| registry >= floor)
    }

    /// The entries from FLOOR up were skipped by this signal's search.
    pub(crate) fn skip_entries_from(&mut self, floor: usize) {
        self.0.skip_floor = Some(self.0.skip_floor.map_or(floor, |old| old.min(floor)));
    }

    pub fn condition_type(&self) -> String {
        self.0.kind.condition_type()
    }

    pub fn condition_symbol(&self) -> SymbolName {
        self.0.kind.condition_symbol()
    }

    /// This error's box, which it keeps while it propagates.
    #[inline]
    pub(crate) fn identity(&self) -> usize {
        &*self.0 as *const ErrorBox as usize
    }

    pub fn TypeError(a0: String, a1: String) -> Self {
        Self::boxed(LispErrorKind::TypeError(a0, a1))
    }

    pub fn WrongTypeArgument(a0: String, a1: Value) -> Self {
        Self::boxed(LispErrorKind::WrongTypeArgument(a0, a1))
    }

    pub fn Void(a0: Value) -> Self {
        Self::boxed(LispErrorKind::Void(a0))
    }

    pub fn VoidFunction(a0: Value) -> Self {
        Self::boxed(LispErrorKind::VoidFunction(a0))
    }

    pub fn WrongNumberOfArgs(a0: String, a1: usize) -> Self {
        Self::boxed(LispErrorKind::WrongNumberOfArgs(a0, a1))
    }

    pub fn Signal(a0: String) -> Self {
        Self::boxed(LispErrorKind::Signal(a0))
    }

    pub fn SignalValue(a0: Value) -> Self {
        Self::boxed(LispErrorKind::SignalValue(a0))
    }

    pub fn Throw(a0: Value, a1: Value) -> Self {
        Self::boxed(LispErrorKind::Throw(a0, a1))
    }

    pub fn Terminate(a0: EmacsTermination) -> Self {
        Self::boxed(LispErrorKind::Terminate(a0))
    }

    pub fn EndOfInput() -> Self {
        Self::boxed(LispErrorKind::EndOfInput)
    }

    pub fn ReadError(a0: String) -> Self {
        Self::boxed(LispErrorKind::ReadError(a0))
    }
}

impl From<LispErrorKind> for LispError {
    fn from(kind: LispErrorKind) -> Self {
        Self::boxed(kind)
    }
}

impl fmt::Debug for LispError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0.kind, f)
    }
}

impl fmt::Display for LispError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.kind, f)
    }
}

impl std::error::Error for LispError {}

impl From<crate::buffer::BufferError> for LispError {
    fn from(e: crate::buffer::BufferError) -> Self {
        // cmds.c signals the boundary conditions with `xsignal0': the
        // error object is `(beginning-of-buffer)' with nil data, so
        // condition-case handlers on those symbols can catch it (the
        // message comes from the condition's `error-message' property).
        match e {
            crate::buffer::BufferError::BeginningOfBuffer => {
                LispError::SignalValue(Value::list([Value::Symbol("beginning-of-buffer".into())]))
            }
            crate::buffer::BufferError::EndOfBuffer => {
                LispError::SignalValue(Value::list([Value::Symbol("end-of-buffer".into())]))
            }
            other => LispError::Signal(other.to_string()),
        }
    }
}

/// Depth- and length-bounded rendering of a LispError for host-side trace
/// lines.  The derived Debug impl recurses the full payload graph, which is
/// unbounded and cycle-blind; trace output must never be able to kill the
/// process that produces it.
pub(crate) fn bounded_error_debug(error: &LispError) -> String {
    fn render(value: &Value, depth: usize, out: &mut String) {
        if out.len() > 2048 {
            out.push('…');
            return;
        }
        if depth == 0 {
            out.push('…');
            return;
        }
        match value.kind() {
            Kind::Cons(cell) => {
                out.push('(');
                let mut cursor = Value::Cons(cell);
                let mut emitted = 0;
                while let Kind::Cons(cell) = cursor.kind() {
                    if emitted >= 8 || out.len() > 2048 {
                        out.push_str(" …");
                        break;
                    }
                    if emitted > 0 {
                        out.push(' ');
                    }
                    render(&cell.car.get().clone(), depth - 1, out);
                    emitted += 1;
                    let next = cell.cdr.get();
                    match next.kind() {
                        Kind::Nil => break,
                        Kind::Cons(_) => cursor = next,
                        other => {
                            out.push_str(" . ");
                            render(&other.value(), depth - 1, out);
                            break;
                        }
                    }
                }
                out.push(')');
            }
            Kind::StringObject(state) => {
                let text: String = state.borrow().text();
                let mut brief: String = text.chars().take(48).collect();
                if brief.len() < text.len() {
                    brief.push('…');
                }
                out.push('"');
                out.push_str(&brief);
                out.push('"');
            }
            other => {
                let _ = std::fmt::Write::write_fmt(out, format_args!("{other}"));
            }
        }
    }
    match error.kind() {
        LispErrorKind::Signal(message) => format!("Signal({message:?})"),
        LispErrorKind::SignalValue(value) => {
            let mut out = String::from("SignalValue(");
            render(value, 6, &mut out);
            out.push(')');
            out
        }
        LispErrorKind::Throw(tag, value) => {
            let mut out = String::from("Throw(");
            render(tag, 3, &mut out);
            out.push_str(", ");
            render(value, 4, &mut out);
            out.push(')');
            out
        }
        LispErrorKind::WrongTypeArgument(predicate, value) => {
            let mut out = format!("WrongTypeArgument({predicate}, ");
            render(value, 4, &mut out);
            out.push(')');
            out
        }
        other => {
            let text = format!("{other}");
            let mut brief: String = text.chars().take(256).collect();
            if brief.len() < text.len() {
                brief.push('…');
            }
            brief
        }
    }
}

/// maybe_remove_pos_from_symbol, as lisp.h's EQ and XSYMBOL see a symbol
/// with position: its bare symbol while the running editor's
/// `symbols-with-pos-enabled' is set, any other object itself.  A match
/// on the result compares as EQ (VALUE, Qfoo) does; an error still names
/// VALUE.
#[inline]
pub fn maybe_remove_pos(value: impl std::borrow::Borrow<Value>) -> Value {
    let value = *value.borrow();
    if !value.is_vectorlike() || !symbols::symbols_with_pos_enabled() {
        return value;
    }
    match value.kind() {
        Kind::SymbolWithPos(symbol) => symbol.symbol(),
        _ => value,
    }
}

/// What a dispatch on a symbol's identity matches VALUE as: EQ's bare
/// symbol for a symbol with position while `symbols-with-pos-enabled' is
/// set, except for one of nil, which NILP (BASE_EQ) never takes for nil.
#[inline]
pub fn eq_dispatch(value: impl std::borrow::Borrow<Value>) -> Value {
    let value = *value.borrow();
    let bare = maybe_remove_pos(value);
    if bare.is_nil() { value } else { bare }
}

/// EQ (VALUE, the interned symbol named NAME).
#[inline]
pub fn eq_symbol_named(value: impl std::borrow::Borrow<Value>, name: &str) -> bool {
    PropertyKey::is(name, *value.borrow())
}

/// The object types' share of `runtime::release_thread_state'.
pub(crate) fn release_thread_state() {
    symbols::release_thread_state();
    string_data::release_thread_state();
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{
        ConsCell, EnvFrame, Kind, LispError, SharedCons, StringObjectRef, SymbolName, Value,
        assq_binding, census_live_conses, census_live_floats, census_live_strings,
        census_live_uninterned_symbols, census_live_vectors, environment_declares_special,
    };
    use std::collections::HashSet;

    /// The words of conses held by address, to tell whether any changed:
    /// native code and the interpreter store into a cons directly, without
    /// a mutation epoch, watcher or store barrier.  An address does not
    /// retain an otherwise unreachable graph; a cell freed since is not
    /// current (`cons_allocated_at').  Only tests use it.
    #[derive(Debug, Clone, Default)]
    pub(crate) struct ConsMutationSnapshot {
        cells: Vec<(usize, [usize; 2])>,
    }

    impl ConsMutationSnapshot {
        fn entry(cell: &SharedCons) -> (usize, [usize; 2]) {
            (
                ConsCell::identity(cell),
                [cell.car.get().word(), cell.cdr.get().word()],
            )
        }

        pub(crate) fn cell(cell: &SharedCons) -> Self {
            Self::cells(std::iter::once(cell))
        }

        pub(crate) fn cells<'a>(cells: impl IntoIterator<Item = &'a SharedCons>) -> Self {
            let mut snapshot = Self {
                cells: cells.into_iter().map(Self::entry).collect(),
            };
            snapshot.cells.sort_unstable_by_key(|(address, _)| *address);
            snapshot.cells.dedup_by_key(|(address, _)| *address);
            snapshot
        }

        pub(crate) fn list_spine(value: &Value) -> Self {
            let mut cells = Vec::new();
            let mut seen = HashSet::new();
            let mut value = *value;
            while let Kind::Cons(cell) = value.kind() {
                if !seen.insert(ConsCell::identity(&cell)) {
                    break;
                }
                cells.push(cell);
                value = cell.cdr.get();
            }
            Self::cells(&cells)
        }

        pub(crate) fn tree(value: &Value) -> Self {
            let mut snapshot = Self::default();
            snapshot.include_tree(value);
            snapshot
        }

        pub(crate) fn include_cell(&mut self, cell: &SharedCons) {
            let entry = Self::entry(cell);
            if let Err(index) = self
                .cells
                .binary_search_by_key(&entry.0, |(address, _)| *address)
            {
                self.cells.insert(index, entry);
            }
        }

        pub(crate) fn include_tree(&mut self, value: &Value) {
            let existing_len = self.cells.len();
            let mut seen = HashSet::new();
            let mut pending = vec![*value];
            while let Some(value) = pending.pop() {
                let Kind::Cons(cell) = value.kind() else {
                    continue;
                };
                let id = ConsCell::identity(&cell);
                if !seen.insert(id) {
                    continue;
                }
                if self.cells[..existing_len]
                    .binary_search_by_key(&id, |(address, _)| *address)
                    .is_err()
                {
                    self.cells.push(Self::entry(&cell));
                }
                pending.push(cell.car.get());
                pending.push(cell.cdr.get());
            }
            self.cells.sort_unstable_by_key(|(address, _)| *address);
            self.cells.dedup_by_key(|(address, _)| *address);
        }

        pub(crate) fn is_current(&self) -> bool {
            self.cells.iter().all(|(address, words)| {
                crate::lisp::alloc::cons_allocated_at(*address) && {
                    // SAFETY: an allocated cell starts at ADDRESS.
                    let cell = unsafe { &*(*address as *const ConsCell) };
                    [cell.car.get().word(), cell.cdr.get().word()] == *words
                }
            })
        }
    }

    #[test]
    fn result_of_value_is_two_machine_words() {
        assert_eq!(
            std::mem::size_of::<Result<Value, LispError>>(),
            2 * std::mem::size_of::<usize>(),
            "eval_sub's result comes back in registers: the word, and the boxed signal",
        );
    }

    #[test]
    fn value_is_one_machine_word() {
        // This resolves only while Value is neither Send nor Sync. Giving
        // the word either trait introduces another matching implementation
        // and makes the inference ambiguous at compile time.
        trait LocalWord<A> {
            fn check() {}
        }
        struct IfSend;
        struct IfSync;
        impl<T> LocalWord<()> for T {}
        impl<T: Send> LocalWord<IfSend> for T {}
        impl<T: Sync> LocalWord<IfSync> for T {}
        <Value as LocalWord<_>>::check();
        assert_eq!(
            std::mem::size_of::<Value>(),
            std::mem::size_of::<usize>(),
            "lisp.h's Lisp_Object is one tagged word; every slot, stack cell and register copy depends on it",
        );
    }

    #[test]
    fn environment_frames_are_the_alist_head_flet_conses() {
        // Flet: `lexenv = Fcons (Fcons (var, tem), lexenv)' in varlist
        // order, so the last binding is the first entry and a repeated
        // name resolves to its later binding (the oracle's `(let ((x 1)
        // (x 2)) x)' is 2).
        let x: SymbolName = "cell".into();
        let outer = EnvFrame::lexical();
        let frame = EnvFrame::bindings(
            [(x, Value::Integer(1)), (x, Value::Integer(2))],
            outer.environment(),
        );
        assert_eq!(
            std::mem::size_of::<EnvFrame>(),
            std::mem::size_of::<Value>(),
            "a frame is the environment word"
        );
        let binding = assq_binding(frame.environment(), &x)
            .expect("proper alist")
            .expect("bound");
        assert_eq!(binding.cdr.get(), Value::Integer(2));
        // The head shares the outer scope's cells: the tail of the frame
        // is the outer environment itself.
        let mut tail = *frame.environment();
        for _ in 0..2 {
            tail = tail.cdr().expect("cons");
        }
        assert!(
            matches!(tail.kind(), Kind::Cons(cell) if matches!(outer.environment().kind(), Kind::Cons(o) if SharedCons::ptr_eq(&cell, &o)))
        );
        assert!(
            !environment_declares_special(frame.environment(), &SymbolName::intern_str("cell"))
                .expect("proper environment")
        );
    }

    #[test]
    fn vector_slots_observe_lisp_mutation_and_gc_during_iteration() {
        let mut interpreter = crate::lisp::eval::Interpreter::new();
        let mut environment = super::Env::new();
        let value = Value::vector([Value::Integer(19), Value::Nil, Value::Nil]);
        let Kind::Vector(vector) = value.kind() else {
            unreachable!("constructed vector")
        };
        let mut slots = vector.slots();
        assert_eq!(slots.next(), Some(Value::Integer(19)));

        // Keep the slot iterator alive across Lisp stores and a collection.
        // It must read the authoritative words, and may not hold &Value or
        // &mut Value references that forbid the intervening mutations.
        crate::lisp::primitives::call(
            &mut interpreter,
            "aset",
            &[value, Value::Integer(1), Value::list([Value::Integer(73)])],
            &mut environment,
        )
        .expect("store a new Lisp object");
        crate::lisp::primitives::call(
            &mut interpreter,
            "aset",
            &[value, Value::Integer(2), value],
            &mut environment,
        )
        .expect("create a shared cycle");
        crate::lisp::primitives::call(&mut interpreter, "garbage-collect", &[], &mut environment)
            .expect("collect while the iterator remains live");
        assert_eq!(slots.next().expect("updated slot").to_string(), "(73)");
        assert_eq!(slots.next_back().expect("cycle").word(), value.word());
        assert!(slots.next().is_none());
    }

    #[test]
    fn vector_gnu_payload_offsets_survive_collection_and_direct_stores() {
        use std::cell::Cell;

        let mut interpreter = crate::lisp::eval::Interpreter::new();
        let mut environment = super::Env::new();
        let lengths = [0, 1, 2, 3, 63, 251, 252, 511, 4097];
        let mut roots = crate::lisp::alloc::RootedVec::new();
        // Include the small/large allocation boundary and enough objects
        // for several blocks. A root buffer keeps every cyclic vector live.
        for index in 0..270 {
            let len = lengths[index % lengths.len()];
            let value = Value::vector(std::iter::repeat_n(Value::Integer(index as i64), len));
            let Kind::Vector(vector) = value.kind() else {
                unreachable!("constructed vector")
            };
            // lisp.h:Lisp_Vector has one size word, immediately followed
            // by Lisp_Object slots. Exercise that ABI independently of get.
            let header = vector.identity() as *const usize;
            // SAFETY: a live vector's initialized, immutable size word.
            assert_eq!(unsafe { header.read() }, len);
            if len != 0 {
                // SAFETY: the first payload word is Cell<Value>, whose
                // representation is Cell<usize>. No exclusive borrow escapes.
                unsafe { &*header.add(1).cast::<Cell<usize>>() }.set(value.word());
                assert!(vector.get(0).expect("first slot").eq_value(value));
            }
            roots.push(value);
        }

        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            crate::lisp::primitives::call(
                &mut interpreter,
                "garbage-collect",
                &[],
                &mut environment,
            )
            .expect("collect vectors across blocks and sizes");
            for (index, value) in roots.iter().enumerate() {
                let Kind::Vector(vector) = value.kind() else {
                    unreachable!("retained vector")
                };
                let len = lengths[index % lengths.len()];
                assert_eq!(vector.len(), len);
                if len != 0 {
                    assert!(vector.get(0).expect("cycle").eq_value(*value));
                }
                if len > 1 {
                    assert_eq!(vector.get(1), Some(Value::Integer(index as i64)));
                    let replacement = Value::float(index as f64 + 0.5);
                    vector.set(len - 1, replacement);
                    // SAFETY: this is the last initialized Lisp payload
                    // word, after one header word at the GNU ABI offset.
                    let last = unsafe { &*(vector.identity() as *const Cell<usize>).add(len) };
                    assert_eq!(last.get(), replacement.word());
                    // Restore the test's second slot when it is also last.
                    vector.set(len - 1, Value::Integer(index as i64));
                }
            }
        }
    }

    #[test]
    fn cloning_string_reuses_the_text_allocation() {
        let value = Value::string("shared text");
        let clone = value;
        let (Kind::StringObject(text), Kind::StringObject(cloned_text)) =
            (value.kind(), clone.kind())
        else {
            unreachable!("constructed string values")
        };

        assert!(text.ptr_eq(&cloned_text));
    }

    #[test]
    fn string_value_equality_uses_bytes_and_character_counts() {
        let from_char = |code| {
            Value::StringObject(
                StringObjectRef::from_characters(&[Value::Integer(code)])
                    .expect("valid Lisp character"),
            )
        };
        // These are the storage distinctions in the ordinary GNU string
        // comparison fixture. The Rust Value API must preserve them too.
        let unibyte = Value::StringObject(StringObjectRef::from_unibyte(vec![0x80]));
        let byte8 = from_char(0x3fff80);
        let private_use = from_char(0xe080);
        assert_ne!(unibyte, byte8);
        assert_ne!(byte8, private_use);
        assert_ne!(unibyte, private_use);

        // The bytes alone are insufficient: these same two bytes represent
        // two unibyte characters or one multibyte character (GNU SCHARS).
        let two_characters = Value::StringObject(StringObjectRef::from_unibyte(vec![0xc2, 0x80]));
        assert_ne!(two_characters, from_char(0x80));

        let ascii = Value::string("x");
        let multibyte_ascii = Value::StringObject(
            StringObjectRef::repeated_character(u32::from(b'x'), 1, true)
                .expect("valid ASCII character"),
        );
        assert_eq!(ascii, multibyte_ascii);
        assert_eq!(byte8, from_char(0x3fff80));
        assert_eq!(byte8, byte8);
    }

    #[test]
    fn deep_cons_chains_allocate_and_release_on_a_small_stack() {
        // A chain deep along either word costs no stack to allocate or to
        // let go of: the cells are the collector's (alloc.c's blocks), so
        // dropping the handle recurses into nothing.  The sweep, which
        // walks the blocks, is exercised by the evaluator's collection
        // test.
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                for along_car in [false, true] {
                    let before = census_live_conses();
                    let mut root = Value::Nil;
                    for _ in 0..100_000 {
                        root = if along_car {
                            Value::cons(root, Value::Nil)
                        } else {
                            Value::cons(Value::Nil, root)
                        };
                    }
                    assert!(census_live_conses() >= before + 100_000);
                    let _ = root;
                }
            })
            .expect("small-stack worker")
            .join()
            .expect("deep cons chains complete without stack overflow");
    }

    #[test]
    fn live_census_counts_one_gnu_vector_without_representation_conses() {
        let conses_before = census_live_conses();
        let vectors_before = census_live_vectors();
        let vector = Value::vector([Value::Integer(1), Value::Integer(2)]);
        let vectors_after = census_live_vectors();

        assert_eq!(census_live_conses(), conses_before);
        assert_eq!(vectors_after.count, vectors_before.count + 1);
        assert_eq!(vectors_after.slots, vectors_before.slots + 3);
        assert_eq!(
            vectors_after.representation_conses,
            vectors_before.representation_conses
        );

        let _ = vector;
        // A vector is freed by the sweep, not by the drop of a handle.
        let vectors_after_drop = census_live_vectors();
        assert_eq!(vectors_after_drop.count, vectors_before.count + 1);
        assert_eq!(vectors_after_drop.slots, vectors_before.slots + 3);
        assert_eq!(
            vectors_after_drop.representation_conses,
            vectors_before.representation_conses
        );
    }

    #[test]
    fn live_census_counts_float_allocations_once_across_clones() {
        let before = census_live_floats();
        let value = Value::float(1.5);
        let clone = value;
        assert_eq!(census_live_floats(), before + 1);
        let _ = value;
        assert_eq!(census_live_floats(), before + 1);
        let _ = clone;
        // A float is freed by the sweep, not by the drop of a handle
        // (`collection_frees_unreached_conses_and_expires_weak_slots').
        assert_eq!(census_live_floats(), before + 1);
    }

    #[test]
    fn every_census_read_holds_the_runtime_until_its_thread_exits() {
        // alloc.c's books are the runtime's: a thread that reads one takes
        // the runtime, as a thread that allocates does, so no other
        // thread allocates or sweeps between two of its reads.
        let readers: [fn(); 19] = [
            || {
                census_live_conses();
            },
            || {
                census_live_floats();
            },
            || {
                census_live_vectors();
            },
            || {
                census_live_strings();
            },
            || {
                census_live_uninterned_symbols();
            },
            || {
                crate::lisp::alloc::live_conses();
            },
            || {
                crate::lisp::alloc::free_conses();
            },
            || {
                crate::lisp::alloc::free_floats();
            },
            || {
                crate::lisp::alloc::free_symbols();
            },
            || {
                crate::lisp::alloc::block_records();
            },
            || {
                crate::lisp::alloc::every_mark_bit_clear();
            },
            || {
                crate::lisp::alloc::cons_allocated_at(0);
            },
            || {
                crate::lisp::alloc::live_floats();
            },
            || {
                crate::lisp::alloc::cons_storage_for_test();
            },
            || {
                crate::lisp::alloc::string_data_census();
            },
            || {
                crate::lisp::alloc::live_symbols();
            },
            || {
                crate::lisp::alloc::live_record_census();
            },
            || {
                crate::lisp::alloc::vectors::live_vector_census();
            },
            || {
                crate::lisp::alloc::vectors::live_overlay_node_bytes();
            },
        ];
        for (index, read) in readers.into_iter().enumerate() {
            let held = std::thread::spawn(move || {
                let before = crate::lisp::runtime::held();
                read();
                (before, crate::lisp::runtime::held())
            })
            .join()
            .expect("the reader's thread");
            assert_eq!(held, (false, true), "reader {index}");
        }
    }

    #[test]
    fn live_census_counts_bignums_and_interpreted_closures_as_gnu_vectors() {
        let before = census_live_vectors();
        let integer = Value::big_integer(num_bigint::BigInt::from(1_u8) << 128);
        let closure = Value::lambda(Vec::new(), vec![Value::Nil], Value::Nil);
        let after = census_live_vectors();

        assert_eq!(after.count, before.count + 2);
        // Lisp_Bignum is three words.  A noninteractive interpreted closure
        // has three visible slots plus its one-word vector header.
        assert_eq!(after.slots, before.slots + 3 + 4);

        let _ = integer;
        let _ = closure;
        // Both are freed by the sweep, not by the drop of a handle.
        let after_drop = census_live_vectors();
        assert_eq!(after_drop.count, before.count + 2);
        assert_eq!(after_drop.slots, before.slots + 3 + 4);
    }

    #[test]
    fn shared_text_equality_covers_shared_and_distinct_equal_allocations() {
        use std::hash::{Hash, Hasher};

        let shared = super::SharedText::from("same text");
        let clone = shared;
        let distinct = super::SharedText::from("same text");
        let different = super::SharedText::from("different text");

        assert!(shared.ptr_eq(&clone));
        assert!(!shared.ptr_eq(&distinct));
        assert_eq!(shared, clone);
        assert_eq!(shared, distinct);
        assert_ne!(shared, different);

        let hash = |value: &super::SharedText| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            value.hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash(&shared), hash(&distinct));
    }

    #[test]
    fn cloning_big_integer_reuses_the_integer_allocation() {
        let value = Value::big_integer(num_bigint::BigInt::from(1_u8) << 256);
        let clone = value;
        let (Kind::BigInteger(integer), Kind::BigInteger(cloned_integer)) =
            (value.kind(), clone.kind())
        else {
            unreachable!("constructed big integer values")
        };

        assert!(integer.ptr_eq(&cloned_integer));
    }

    #[test]
    fn interned_symbol_names_reuse_one_text_allocation() {
        let first = SymbolName::from("emaxx-compact-symbol-test");
        let second = SymbolName::from("emaxx-compact-symbol-test");

        assert!(first.0.ptr_eq(&second.0));
    }

    #[test]
    fn uninterned_symbols_remain_reclaimable() {
        // An uninterned symbol nothing reaches is freed by the sweep (not
        // by the drop of a handle); no table keeps it.  The stack is
        // scanned conservatively: the symbols are made out of this frame
        // and the frames below are clobbered before the collection.
        #[inline(never)]
        fn make(count: u64) {
            for id in 0..count {
                let symbol =
                    SymbolName::make_uninterned(Value::string("temporary"), "temporary", id);
                assert!(symbol.cell().is_uninterned());
            }
        }
        crate::lisp::runtime::with_runtime(|| {
            let mut interp = crate::lisp::eval::Interpreter::new();
            let mut env = super::Env::new();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            let before = census_live_uninterned_symbols();
            make(64);
            assert_eq!(census_live_uninterned_symbols(), before + 64);
            crate::lisp::alloc::clobber_stack();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            assert!(
                census_live_uninterned_symbols() <= before,
                "the unreached uninterned symbols are swept"
            );
        });
    }

    #[test]
    fn make_symbol_builds_no_host_text_until_a_reader_asks_for_one() {
        // alloc.c:Fmake_symbol: the symbol is named by the string itself,
        // and its host text is built only when a reader asks for it.
        let name = Value::string("pending");
        let first = SymbolName::make_symbol(name);
        let second = SymbolName::make_symbol(Value::string("pending"));
        assert!(first.cell().is_uninterned());
        assert!(first.host_text_if_built().is_none());
        assert!(first.lisp_name().eq_value(name), "(eq (symbol-name s) str)");
        // The pending text is no literal's: none is built to say so.
        assert!(!first.is_named("pending"));
        assert!(first.host_text_if_built().is_none());
        // The text read from the word alone is built as `host_text' builds it.
        let text = Value::Symbol(first)
            .symbol_host_text()
            .expect("a symbol's text")
            .to_owned();
        assert!(second.host_text_if_built().is_none());
        // Built, each text is its own symbol's, and stays as it was built.
        assert_eq!(first.host_text_if_built(), Some(text.as_str()));
        assert_eq!(super::visible_symbol_name(&text), "pending");
        assert_eq!(super::visible_symbol_name(second.host_text()), "pending");
        assert_ne!(first.host_text(), second.host_text());
        assert_ne!(first, second);
        assert!(!first.is_named("pending") && !second.is_named("pending"));
        assert_eq!(first.host_text(), text);
    }

    #[test]
    fn a_pending_host_text_is_built_from_the_name_as_it_is_then() {
        // GNU's symbol has the name its string has now: a text built after
        // an `aset' of the name reads the new name, one built before keeps
        // the old (until the host text goes).
        crate::lisp::runtime::with_runtime(|| {
            let mut interp = crate::lisp::eval::Interpreter::new();
            let mut env = super::Env::new();
            let mut call = |name: &str, args: &[Value]| {
                crate::lisp::primitives::call(&mut interp, name, args, &mut env)
                    .unwrap_or_else(|error| panic!("{name}: {error:?}"))
            };
            let renamed = call("copy-sequence", &[Value::string("abc")]);
            let before = call("make-symbol", &[renamed]);
            let built = call("copy-sequence", &[Value::string("abc")]);
            let after = call("make-symbol", &[built]);
            let (Kind::Symbol(before), Kind::Symbol(after)) = (before.kind(), after.kind()) else {
                panic!("make-symbol makes symbols")
            };
            assert!(before.lisp_name().eq_value(renamed));
            assert!(before.host_text_if_built().is_none());
            assert_eq!(super::visible_symbol_name(after.host_text()), "abc");
            for string in [renamed, built] {
                call(
                    "aset",
                    &[string, Value::Integer(0), Value::Integer('z' as i64)],
                );
            }
            assert_eq!(super::visible_symbol_name(before.host_text()), "zbc");
            assert_eq!(super::visible_symbol_name(after.host_text()), "abc");
            // CHECK_STRING, as before.
            let error = crate::lisp::primitives::call(
                &mut interp,
                "make-symbol",
                &[Value::symbol("abc")],
                &mut env,
            )
            .expect_err("a symbol is no name");
            assert!(matches!(
                error.kind(),
                crate::lisp::types::LispErrorKind::WrongTypeArgument(predicate, _)
                    if predicate == "stringp"
            ));
        });
    }

    #[test]
    fn pending_uninterned_symbols_remain_reclaimable() {
        // As `uninterned_symbols_remain_reclaimable', for symbols of
        // `make_symbol': those whose text was built, and those whose text
        // never was (the sweep frees no text for them).
        #[inline(never)]
        fn make(count: usize) {
            for index in 0..count {
                let symbol = SymbolName::make_symbol(Value::string("temporary"));
                assert!(symbol.cell().is_uninterned());
                if index % 2 == 0 {
                    assert_eq!(super::visible_symbol_name(symbol.host_text()), "temporary");
                }
            }
        }
        crate::lisp::runtime::with_runtime(|| {
            let mut interp = crate::lisp::eval::Interpreter::new();
            let mut env = super::Env::new();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            let before = census_live_uninterned_symbols();
            make(64);
            assert_eq!(census_live_uninterned_symbols(), before + 64);
            crate::lisp::alloc::clobber_stack();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            assert!(
                census_live_uninterned_symbols() <= before,
                "the unreached pending symbols are swept"
            );
        });
    }

    #[test]
    fn the_interned_field_follows_each_obarray_as_intern_sym_and_funintern_set_it() {
        // lisp.h's `interned', as alloc.c:init_symbol, lread.c:intern_sym
        // and Funintern write it, for each obarray, and Fkeywordp of each.
        use crate::lisp::alloc::SymbolInterned;
        crate::lisp::runtime::with_runtime(|| {
            let mut interp = crate::lisp::eval::Interpreter::new();
            let mut env = super::Env::new();
            let form = crate::lisp::reader::Reader::new(
                r#"(let* ((ob (obarray-make))
                          (private (intern ":zz-field-k" ob))
                          (removed (intern "zz-field-removed" ob))
                          (initial (intern ":zz-field-k"))
                          (gone (intern "zz-field-gone")))
                     (unintern removed ob)
                     (unintern gone obarray)
                     (vector (make-symbol ":zz-field-k") private removed initial gone
                             (intern ":zz-field-k") (intern "zz-field-removed" ob)))"#,
            )
            .read()
            .expect("the form reads")
            .expect("a form");
            let vector = interp.eval(&form, &mut env).expect("the form evaluates");
            let Kind::Vector(slots) = vector.kind() else {
                panic!("a vector")
            };
            let field = |index: usize| match slots.get(index).expect("a slot").kind() {
                Kind::Symbol(symbol) => (symbol.cell().interned(), symbol.is_keyword()),
                _ => panic!("a symbol"),
            };
            assert_eq!(field(0), (SymbolInterned::Uninterned, false));
            assert_eq!(field(1), (SymbolInterned::Interned, false));
            assert_eq!(field(2), (SymbolInterned::Uninterned, false));
            assert_eq!(field(3), (SymbolInterned::InInitialObarray, true));
            assert_eq!(field(4), (SymbolInterned::Uninterned, false));
            assert_eq!(field(5), (SymbolInterned::InInitialObarray, true));
            assert_eq!(field(6), (SymbolInterned::Interned, false));
            // A private symbol's host text is built when it is first asked
            // for, with the marker its obarray's symbols carry.
            let Kind::Symbol(fresh) = slots.get(6).expect("a slot").kind() else {
                panic!("a symbol")
            };
            assert!(fresh.host_text_if_built().is_none());
            assert!(super::is_private_obarray_symbol(fresh.host_text()));
            assert_eq!(
                super::visible_symbol_name(fresh.host_text()),
                "zz-field-removed"
            );
            assert!(!fresh.is_named("zz-field-removed"));
        });
    }

    #[test]
    fn funintern_leaves_no_address_slot_to_outlive_its_symbol() {
        // A name a primitive looks up by its literal text fills a slot of
        // the address cache.  Funintern leaves the slot, whose hit then
        // passes over the uninterned symbol; the collection empties it
        // before the sweep can free the symbol (a slot read after that
        // would read a free cell).
        const NAME: &str = "emaxx-funintern-address-slot";
        // The cell's address, complemented so that the stack's scan finds
        // no pointer to it.
        #[inline(never)]
        fn cache_and_unintern(interp: &mut crate::lisp::eval::Interpreter) -> usize {
            let symbol = SymbolName::intern_str(NAME);
            assert_eq!(SymbolName::find(NAME), Some(symbol));
            assert!(interp.unintern_standard_symbol(symbol.lisp_name(), Some(symbol)));
            assert!(symbol.cell().is_uninterned());
            assert_eq!(SymbolName::find(NAME), None);
            assert!(
                super::symbols::address_slot_names(symbol.identity_ptr()),
                "Funintern leaves the slot"
            );
            !symbol.identity_ptr()
        }
        crate::lisp::runtime::with_runtime(|| {
            let mut interp = crate::lisp::eval::Interpreter::new();
            let mut env = super::Env::new();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            let before = census_live_uninterned_symbols();
            let gone = cache_and_unintern(&mut interp);
            assert_eq!(census_live_uninterned_symbols(), before + 1);
            crate::lisp::alloc::clobber_stack();
            crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                .expect("collect");
            assert!(
                census_live_uninterned_symbols() <= before,
                "the uninterned symbol is swept"
            );
            assert!(
                !super::symbols::address_slot_names(!gone),
                "the collection emptied the slot"
            );
            assert_eq!(SymbolName::find(NAME), None);
            let again = SymbolName::intern_str(NAME);
            assert_eq!(SymbolName::find(NAME), Some(again));
            assert_eq!(
                again.cell().interned(),
                crate::lisp::alloc::SymbolInterned::InInitialObarray
            );
        });
    }

    #[test]
    fn is_keyword_finds_the_private_obarray_marker_as_the_substring_search_did() {
        // The private-obarray test as it was written, with the `&str'
        // pattern, and Fkeywordp of a symbol as `is_keyword' made it with
        // that test: the interned state first, then the name's first
        // byte read under a guard.
        let searched = |text: &str| text.contains(super::OBARRAY_SYMBOL_MARKER);
        let reference = |symbol: &SymbolName| {
            if symbol.cell().is_uninterned() || searched(symbol.host_text()) {
                return false;
            }
            let Kind::StringObject(name) = symbol.lisp_name().kind() else {
                return false;
            };
            name.borrow().bytes().first() == Some(&b':')
        };

        // The scan and the search of a text with the marker at each place
        // in it, with the uninterned symbols' marker there instead, and
        // with neither: names shorter and longer than a machine word or
        // two, and ones with characters of several bytes.
        let bases = [
            "",
            ":",
            "a",
            ":key",
            "\u{e9}",
            ":\u{e9}\u{4e2d}",
            ":fifteen-bytes!",
            ":sixteen-bytes!!",
            ":seventeen-bytes!",
            ":a-name-of-more-than-thirty-two-bytes-in-all",
        ];
        for base in bases {
            assert!(!super::is_private_obarray_symbol(base), "{base:?}");
            assert!(!searched(base), "{base:?}");
            for (place, _) in base.char_indices().chain([(base.len(), ' ')]) {
                for (marker, private) in [
                    (super::OBARRAY_SYMBOL_MARKER, true),
                    (super::UNINTERNED_SYMBOL_MARKER, false),
                ] {
                    let text = format!("{}{marker}{}", &base[..place], &base[place..]);
                    assert_eq!(super::is_private_obarray_symbol(&text), private, "{text:?}");
                    assert_eq!(searched(&text), private, "{text:?}");
                }
            }
        }

        // Fkeywordp of each kind of symbol: what it is, and that the
        // search answered the same.
        let private =
            |visible: &str, text: String| SymbolName::make_private(text, Value::string(visible));
        let symbols = [
            (SymbolName::from(":emaxx-keyword-scan"), true),
            (SymbolName::from("emaxx-keyword-scan"), false),
            (SymbolName::from(":"), true),
            (SymbolName::from(""), false),
            (
                SymbolName::from(":emaxx-keyword-scan-of-a-name-of-many-bytes"),
                true,
            ),
            (SymbolName::from(":\u{e9}maxx-keyword-scan"), true),
            (
                SymbolName::make_uninterned(Value::string(":k"), ":k", 1),
                false,
            ),
            (
                SymbolName::make_uninterned(Value::string("k"), "k", 2),
                false,
            ),
            (
                private(":x", super::make_obarray_symbol_name(":x", 7)),
                false,
            ),
            (
                private(":x", super::make_fresh_obarray_symbol_name(":x", 7)),
                false,
            ),
            (private("y", super::make_obarray_symbol_name("y", 7)), false),
            (
                private(
                    ":\u{e9}-private-name-of-many-bytes",
                    super::make_obarray_symbol_name(":\u{e9}-private-name-of-many-bytes", 8),
                ),
                false,
            ),
        ];
        for (symbol, keyword) in &symbols {
            assert_eq!(symbol.is_keyword(), *keyword, "{:?}", symbol.host_text());
            assert_eq!(reference(symbol), *keyword, "{:?}", symbol.host_text());
            // The symbol a symbol with position holds is that symbol.
            let positioned = Value::positioned_symbol(Value::Symbol(*symbol), Value::Integer(3));
            let Kind::SymbolWithPos(positioned) = positioned.kind() else {
                unreachable!("a symbol with position")
            };
            let Kind::Symbol(held) = positioned.symbol().kind() else {
                unreachable!("the symbol it was given")
            };
            assert_eq!(held.is_keyword(), *keyword, "{:?}", symbol.host_text());
        }
    }

    #[test]
    fn uninterned_symbol_keeps_its_supplied_lisp_name() {
        let name = Value::string("temporary");
        let Kind::StringObject(expected) = name.kind() else {
            unreachable!("constructed string")
        };
        let symbol = SymbolName::make_uninterned(name, "temporary", 1);
        let Kind::StringObject(actual) = symbol.lisp_name().kind() else {
            unreachable!("immutable supplied name")
        };

        assert!(actual.ptr_eq(&expected));
    }

    #[test]
    fn symbol_ids_resolve_across_serialized_host_threads() {
        // An interned symbol is the same object for every serialized host
        // entry, on whatever OS thread, and stays one after a collection a
        // later entry runs in an editor of its own.
        const INTERNED: &str = "runtime-symbol-id-thread-probe";
        let interned = std::thread::spawn(move || {
            crate::lisp::runtime::with_runtime(|| SymbolName::intern_str(INTERNED).identity_ptr())
        })
        .join()
        .expect("first serialized host entry");

        std::thread::spawn(move || {
            crate::lisp::runtime::with_runtime(|| {
                assert_eq!(
                    SymbolName::find(INTERNED).map(|symbol| symbol.identity_ptr()),
                    Some(interned)
                );
                assert_eq!(SymbolName::intern_str(INTERNED).identity_ptr(), interned);
            });
        })
        .join()
        .expect("lookup uses the allocated objects on another OS thread");

        std::thread::spawn(move || {
            crate::lisp::runtime::with_runtime(|| {
                let host = super::symbols::SymbolOwner::default();
                let mut interp = crate::lisp::eval::Interpreter::new();
                let mut env = super::Env::new();
                crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env)
                    .expect("collect after both creator threads have exited");
                // The new editor has its own canonical objects. Return to
                // the original host owner for the unchanged lifetime check.
                assert_ne!(SymbolName::intern_str(INTERNED).identity_ptr(), interned);
                let _host = host.enter();
                assert_eq!(
                    SymbolName::find(INTERNED).map(|symbol| symbol.identity_ptr()),
                    Some(interned)
                );
            });
        })
        .join()
        .expect("the interned symbol survives another editor's collection");
    }

    #[test]
    fn nil_and_t_count_as_symbols() {
        assert!(Value::Nil.is_symbol());
        assert!(Value::T.is_symbol());
        assert_eq!(
            Value::Nil.as_symbol_host_text().expect("nil is a symbol"),
            "nil"
        );
        assert_eq!(Value::T.as_symbol_host_text().expect("t is a symbol"), "t");
    }

    #[test]
    fn cloning_lambda_shares_argument_and_body_lists() {
        let lambda = Value::lambda(vec!["value".into()], Vec::new(), Value::Nil);
        let clone = lambda;

        let (Kind::Closure(lambda), Kind::Closure(cloned_lambda)) = (lambda.kind(), clone.kind())
        else {
            unreachable!("constructed lambda values")
        };
        assert!(lambda.ptr_eq(&cloned_lambda));
        assert_eq!(
            lambda.parameters().word(),
            cloned_lambda.parameters().word()
        );
        assert_eq!(lambda.body().word(), cloned_lambda.body().word());
    }

    #[test]
    fn cloning_buffer_reuses_the_buffer_descriptor() {
        let buffer = Value::buffer(7, "shared buffer");
        let clone = buffer;
        let (Kind::Buffer(buffer), Kind::Buffer(cloned_buffer)) = (buffer.kind(), clone.kind())
        else {
            unreachable!("constructed buffer values")
        };

        assert!(buffer.ptr_eq(&cloned_buffer));
    }

    #[test]
    fn consp_and_xcons_read_the_cons_tag_alone() {
        // lisp.h's CONSP is TAGGEDP (x, Lisp_Cons), true of a cons alone
        // whatever the other tags, XCONS the word less the tag, and LISTP
        // NILP or CONSP: one value of each tag (symbols, both fixnum
        // tags, a cons, a string, a vectorlike and a float), each read by
        // `is_cons', `cons_ref' and `is_list' as `kind' classifies it.
        let values = [
            Value::Nil,
            Value::T,
            Value::symbol("emaxx-test-consp"),
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(-1),
            Value::Integer(-2),
            Value::cons(Value::Integer(1), Value::Nil),
            Value::cons(Value::Nil, Value::Nil),
            Value::string("consp"),
            Value::vector([Value::Integer(3)]),
            Value::float(1.5),
        ];
        for value in values {
            let tag = value.word() & 7;
            match (value.cons_ref(), value.kind()) {
                (Some(cell), Kind::Cons(expected)) => {
                    assert!(SharedCons::ptr_eq(&cell, &expected), "{value:?}");
                    assert_eq!(cell.as_ptr() as usize, value.word() - 3, "{value:?}");
                    assert!(value.is_cons(), "{value:?}");
                    assert!(value.is_list(), "{value:?}");
                }
                (None, kind) if !matches!(kind, Kind::Cons(_)) => {
                    assert!(!value.is_cons(), "{value:?} (tag {tag})");
                    assert_eq!(value.is_list(), value.is_nil(), "{value:?} (tag {tag})");
                }
                (cell, _) => panic!("{value:?} (tag {tag}): {:?}", cell.is_some()),
            }
        }
    }

    #[test]
    fn retained_cons_fields_use_one_word_and_preserve_slot_identity() {
        assert_eq!(
            std::mem::size_of::<super::ConsSlot>(),
            std::mem::size_of::<usize>(),
            "a retained car/cdr field needs only its actual field address",
        );
        let pair = Value::cons(Value::Integer(13), Value::Integer(29));
        let (car, cdr) = pair.cons_cells().expect("cons");
        // The fields taken again from the cons are the same field slots.
        let (again_car, again_cdr) = pair.cons_cells().expect("the same cons");
        assert_eq!(car.cell_id(), pair.cons_id().expect("cell identity"));
        assert_eq!(car.cell_id(), cdr.cell_id());
        assert!(car.ptr_eq(&again_car));
        assert!(cdr.ptr_eq(&again_cdr));
        assert!(!car.ptr_eq(&cdr));
        car.set(pair);
        cdr.set(Value::Integer(53));
        let values = pair.cons_values().expect("shared fields");
        assert_eq!(values.0.word(), pair.word());
        assert_eq!(values.1, Value::Integer(53));
        assert_eq!(again_car.get().word(), pair.word());
        assert_eq!(again_cdr.get(), Value::Integer(53));
        car.set(Value::Nil);
    }

    #[test]
    fn cons_fields_share_one_cell_and_mutate_independently() {
        assert_eq!(
            std::mem::size_of::<SharedCons>(),
            std::mem::size_of::<usize>(),
            "a Value::Cons must retain exactly one shared pointer",
        );

        let pair = Value::cons(Value::Integer(1), Value::Integer(2));
        let clone = pair;
        let (car, cdr) = pair.cons_cells().expect("constructed cons");
        let (cloned_car, cloned_cdr) = clone.cons_cells().expect("cloned cons");

        assert_eq!(car.cell_id(), cdr.cell_id());
        assert!(!car.ptr_eq(&cdr), "car and cdr are distinct field handles");
        assert!(car.ptr_eq(&cloned_car));
        assert!(cdr.ptr_eq(&cloned_cdr));

        car.set(Value::Integer(3));
        cdr.set(Value::Integer(4));

        assert_eq!(clone.car().expect("car"), Value::Integer(3));
        assert_eq!(clone.cdr().expect("cdr"), Value::Integer(4));
    }

    #[test]
    fn every_cons_field_mutation_advances_the_shared_epoch() {
        // Historical selector retained: current words, not a write epoch,
        // now validate each field's derived dependencies.
        let pair = Value::cons(Value::Integer(1), Value::Integer(2));
        let before_car = ConsMutationSnapshot::list_spine(&pair);
        pair.set_car(Value::Integer(3)).expect("set car");
        assert!(!before_car.is_current());
        let before_cdr = ConsMutationSnapshot::list_spine(&pair);
        let (_, cdr) = pair.cons_cells().expect("cons");
        cdr.set(Value::Integer(4));
        assert!(!before_cdr.is_current());
    }

    #[test]
    fn cons_mutation_snapshot_ignores_unrelated_cells_and_tracks_dependencies() {
        let source = Value::list([Value::symbol("+"), Value::Integer(1)]);
        let unrelated = Value::list([Value::symbol("data"), Value::Integer(2)]);
        let snapshot = ConsMutationSnapshot::list_spine(&source);

        unrelated
            .set_cdr(Value::list([Value::Integer(3)]))
            .expect("unrelated value is a cons");
        assert!(snapshot.is_current());

        source
            .cdr()
            .expect("source has an argument spine")
            .set_car(Value::Integer(4))
            .expect("source argument spine is a cons");
        assert!(!snapshot.is_current());
    }

    #[test]
    fn watcher_compaction_preserves_live_mutation_subscriptions() {
        // Historical selector: dropping another snapshot must not discard
        // a live dependency. There is no longer a global watcher table.
        let source = Value::cons(Value::Integer(1), Value::Nil);
        let snapshot = ConsMutationSnapshot::list_spine(&source);
        let other = snapshot.clone();
        drop(snapshot);
        for _ in 0..1_024 {
            drop(ConsMutationSnapshot::list_spine(&source));
        }
        assert!(other.is_current());
        source
            .set_car(Value::Integer(2))
            .expect("mutate dependency");
        assert!(!other.is_current());
    }

    #[test]
    fn cons_mutation_bloom_collisions_only_probe_the_authoritative_watcher_map() {
        // Historical selector: exact word dependencies replace the Bloom
        // filter. Native stores need no prior crossing or notification.
        let source = Value::cons(Value::Integer(1), Value::Nil);
        let other = Value::cons(Value::Integer(3), Value::Nil);
        let snapshot = ConsMutationSnapshot::list_spine(&source);
        unsafe {
            *((other.word() & !7) as *mut usize) = Value::Integer(7).word();
        }
        assert!(snapshot.is_current());
        unsafe {
            *((source.word() & !7) as *mut usize) = Value::Integer(9).word();
        }
        assert!(!snapshot.is_current());
    }

    #[test]
    fn cons_mutation_bloom_resets_after_the_last_dead_watcher_is_drained() {
        // Historical selector: snapshot disposal leaves no registration on
        // a cell, and a fresh snapshot describes the current fields.
        let source = Value::cons(Value::Integer(1), Value::Integer(2));
        let snapshot = ConsMutationSnapshot::list_spine(&source);
        drop(snapshot);
        source.set_car(Value::Integer(3)).expect("cons car");
        source.set_cdr(Value::Integer(4)).expect("cons cdr");
        let fresh = ConsMutationSnapshot::list_spine(&source);
        assert!(fresh.is_current());
        source.set_cdr(Value::Nil).expect("later store");
        assert!(!fresh.is_current());
    }

    #[test]
    fn tree_mutation_snapshot_tracks_nested_cons_fields() {
        let nested = Value::list([Value::symbol("inner"), Value::Integer(1)]);
        let source = Value::list([Value::symbol("outer"), nested]);
        let spine_snapshot = ConsMutationSnapshot::list_spine(&source);
        let tree_snapshot = ConsMutationSnapshot::tree(&source);

        nested
            .set_car(Value::symbol("changed"))
            .expect("nested value is a cons");
        assert!(spine_snapshot.is_current());
        assert!(!tree_snapshot.is_current());
    }

    #[test]
    fn void_function_errors_print_function_symbols_readably() {
        assert_eq!(
            LispError::VoidFunction(Value::symbol("not-defined")).to_string(),
            "Symbol's function definition is void: not-defined"
        );
        assert_eq!(
            LispError::VoidFunction(Value::symbol("(setf gv-test-foo)")).to_string(),
            r"Symbol's function definition is void: \(setf\ gv-test-foo\)"
        );
    }

    #[test]
    fn signaled_string_messages_print_without_lisp_quotes() {
        assert_eq!(
            LispError::SignalValue(Value::list([
                Value::Symbol("error".into()),
                Value::String("Boo".into()),
            ]))
            .to_string(),
            "Boo"
        );
    }

    #[test]
    fn integral_floats_print_with_one_fractional_digit() {
        assert_eq!(Value::float(1.0).to_string(), "1.0");
        assert_eq!(Value::float(-10.0).to_string(), "-10.0");
        assert_eq!(Value::float(1.25).to_string(), "1.25");
    }

    #[test]
    fn float_values_preserve_lisp_object_identity() {
        let original = Value::float(f64::NAN);
        let shared = original;
        let distinct = Value::float(f64::NAN);
        let Kind::Float(original) = original.kind() else {
            unreachable!();
        };
        let Kind::Float(shared) = shared.kind() else {
            unreachable!();
        };
        let Kind::Float(distinct) = distinct.kind() else {
            unreachable!();
        };
        assert!(original.ptr_eq(&shared));
        assert!(!original.ptr_eq(&distinct));
        assert_eq!(original.to_bits(), distinct.to_bits());
    }
}

#[cfg(test)]
mod ownership_tests;
