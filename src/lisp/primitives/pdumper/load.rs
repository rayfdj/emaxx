//! pdumper.c:pdumper_load's validation and object reconstruction (the
//! part the round-trip controls need; the process-level restore is
//! D12/D13).
//!
//! The loader validates the file exactly as `pdumper_load' does (size,
//! magic, the incomplete marker, the fingerprint), then rebuilds one Rust
//! object per object-start entry and applies the relocation tables to
//! its fields, so sharing and cycles come back as they were written.
//! Character tables and their internal nodes use the same graph relocation
//! as vectors; no numeric object identity or range history is reconstructed.

use super::super::*;
use super::context::*;
use super::image::*;
use crate::lisp::alloc::vectors::VectorTag;
use crate::lisp::types::{CharTableRef, Kind, SymbolName};

/// pdumper.c:pdumper_load_result.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LoadError {
    /// PDUMPER_LOAD_FILE_NOT_FOUND belongs to the process-level loader.
    BadFileType,
    /// The incomplete marker is still set.
    FailedDump,
    /// The fingerprint is another binary's.
    VersionMismatch,
    Error(String),
}

/// One symbol record, as the image describes the symbol.
#[derive(Clone, Debug)]
pub(crate) struct LoadedSymbol {
    pub(crate) symbol: SymbolName,
    pub(crate) flags: u64,
    /// `None' is the unbound marker.
    pub(crate) value: Option<Value>,
    pub(crate) alias: Option<SymbolName>,
    pub(crate) function: Value,
    pub(crate) plist: Value,
    /// The variable or kboard word a forwarded symbol's val.fwd names in
    /// this process (dump_fwd's forward, relocated).
    pub(crate) forward: Option<crate::lisp::eval::CPlace>,
}

pub(crate) struct LoadedImage {
    /// The validated header; the tests check its section layout.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) header: DumpHeader,
    pub(crate) roots: Vec<(RootSlot, Value)>,
    pub(crate) symbols: Vec<LoadedSymbol>,
    /// The initial obarray record's symbols in image order.
    pub(crate) obarray: Vec<SymbolName>,
    /// The initial obarray's size_bits; 0 for an image without it.
    pub(crate) obarray_size_bits: u32,
    /// The emacs relocations of the C variables: each variable of this
    /// process its image word names, and the value it takes.
    pub(crate) variables: Vec<(crate::lisp::eval::CPlace, Value)>,
    /// RELOC_NATIVE_COMP_UNIT: the native compilation units, mapped, in
    /// image order, for the late phase that reopens each where it lies.
    pub(crate) native_units: Vec<crate::lisp::types::NativeUnitRef>,
    /// RELOC_NATIVE_SUBR: the image's native subrs, mapped, in image
    /// order, for the very late phase that resolves each in its unit.
    pub(crate) native_functions: Vec<crate::lisp::native_comp::DumpedNativeFunction>,
}

/// The image file's bytes, mapped as pdumper.c:pdumper_load maps the file
/// (dump_mmap_contiguous): private and writable, the pages the page
/// cache's until one is written, nothing copied or zeroed for them, where
/// reading the file into a fresh vector cost the copy and the first touch
/// of every page on each boot.  The mapping starts at a cons block's
/// alignment, so that the image's cons blocks are blocks where they lie.
/// A file the host cannot map is read into memory of the same alignment.
pub(crate) struct ImageBytes {
    address: std::ptr::NonNull<u8>,
    len: usize,
    mapped: bool,
}

/// An image whose bytes stay for the life of the process, as the mapped
/// dump does: the loaded strings' data is where the image holds it.
#[derive(Clone, Copy)]
pub(crate) struct PermanentImage {
    address: std::ptr::NonNull<u8>,
    len: usize,
}

const IMAGE_ALIGNMENT: usize = crate::lisp::alloc::CONS_BLOCK_BYTES;

/// pdumper.c's dump_mmap_contiguous at `IMAGE_ALIGNMENT': address space
/// that much larger than the file is reserved, the file mapped private and
/// writable over its first aligned address, and the rest given back.
///
/// # Safety
/// FD is an open file of at least LEN bytes, LEN nonzero.
#[cfg(unix)]
unsafe fn map_aligned(fd: std::ffi::c_int, len: usize) -> *mut std::ffi::c_void {
    // SAFETY: a fresh reservation at an address of the kernel's choosing,
    // then the file over part of it (MAP_FIXED replaces only reserved
    // pages), then the reservation's unused ends unmapped.
    unsafe {
        let reserved = len + IMAGE_ALIGNMENT;
        let base = libc::mmap(
            std::ptr::null_mut(),
            reserved,
            libc::PROT_NONE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        );
        if base == libc::MAP_FAILED {
            return base;
        }
        let start = (base as usize).next_multiple_of(IMAGE_ALIGNMENT);
        let address = libc::mmap(
            start as *mut std::ffi::c_void,
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_FIXED,
            fd,
            0,
        );
        if address == libc::MAP_FAILED {
            libc::munmap(base, reserved);
            return address;
        }
        let page = usize::try_from(libc::sysconf(libc::_SC_PAGESIZE)).unwrap_or(4096);
        let end = start + len.next_multiple_of(page);
        if start > base as usize {
            libc::munmap(base, start - base as usize);
        }
        if base as usize + reserved > end {
            libc::munmap(end as *mut std::ffi::c_void, base as usize + reserved - end);
        }
        address
    }
}

impl ImageBytes {
    pub(crate) fn open(path: &std::path::Path) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            // pdumper.c pdumper_load: an open error stays what it was
            // (ENOENT and ENOTDIR are FILE_NOT_FOUND, the rest strerror),
            // a failed fstat is FILE_NOT_FOUND, and from the size check on
            // everything that goes wrong is BAD_FILE_TYPE ("not a dump
            // file"): a directory opens and cannot be read.
            let file = crate::file_system::File::open(path)?;
            let len = usize::try_from(
                crate::file_system::file_metadata(&file)
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::NotFound, error))?
                    .len(),
            )
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "too large"))?;
            if len == 0 {
                return Ok(Self::copy(&[]));
            }
            // GNU's file mapping does not request anonymous-memory
            // prefaulting flags such as MAP_POPULATE.
            // SAFETY: a private mapping of the open file's `len' bytes at
            // the first aligned address of address space reserved for it
            // (`map_aligned'), unmapped by Drop unless it is made
            // permanent.
            let address = unsafe { map_aligned(file.as_raw_fd(), len) };
            if address == libc::MAP_FAILED {
                // A file the host cannot map (a directory, a filesystem
                // without mmap): read it, and report what the read does.
                return crate::file_system::read(path)
                    .map(|bytes| Self::copy(&bytes))
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error));
            }
            let address = std::ptr::NonNull::new(address.cast::<u8>()).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "mmap returned a null address",
                )
            })?;
            Ok(Self {
                address,
                len,
                mapped: true,
            })
        }
        #[cfg(not(unix))]
        {
            std::fs::read(path).map(|bytes| Self::copy(&bytes))
        }
    }

    /// BYTES copied into aligned memory of their own.
    pub(crate) fn copy(bytes: &[u8]) -> Self {
        if bytes.is_empty() {
            return Self {
                address: std::ptr::NonNull::<u64>::dangling().cast(),
                len: 0,
                mapped: false,
            };
        }
        let layout = std::alloc::Layout::from_size_align(bytes.len(), IMAGE_ALIGNMENT)
            .expect("image layout");
        // SAFETY: a nonzero layout; the copy fills every byte.
        let address = unsafe {
            let address = std::alloc::alloc(layout);
            if address.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), address, bytes.len());
            std::ptr::NonNull::new_unchecked(address)
        };
        Self {
            address,
            len: bytes.len(),
            mapped: false,
        }
    }

    /// pdumper.c never unmaps a loaded dump: its objects point into it.
    pub(crate) fn into_permanent(self) -> PermanentImage {
        let image = PermanentImage {
            address: self.address,
            len: self.len,
        };
        std::mem::forget(self);
        image
    }
}

impl std::ops::Deref for ImageBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the mapping or copy covers `len' readable bytes for the
        // life of this value.
        unsafe { std::slice::from_raw_parts(self.address.as_ptr(), self.len) }
    }
}

impl Drop for ImageBytes {
    fn drop(&mut self) {
        // SAFETY: the mapping or the allocation this value made, released
        // once.
        unsafe {
            if self.mapped {
                #[cfg(unix)]
                libc::munmap(self.address.as_ptr().cast(), self.len);
            } else if self.len != 0 {
                std::alloc::dealloc(
                    self.address.as_ptr(),
                    std::alloc::Layout::from_size_align(self.len, IMAGE_ALIGNMENT)
                        .expect("image layout"),
                );
            }
        }
    }
}

impl PermanentImage {
    fn bytes(&self) -> &'static [u8] {
        // SAFETY: the bytes are never released.  The load writes them,
        // through pointers made from `at' or the image's address: the
        // relocated words of the cons, vector and symbol blocks it adopts
        // where they lie, the symbol cells' names, the relocated words of
        // the cells it copies into lispsym, the hash tables it
        // thaws in place and the Cell fields of objects of those blocks;
        // after the load Lisp's stores and the collector write those
        // blocks, and `aset' and its kin a string's data.  This slice, and
        // each slice made from it (the loader's `Reader', the start and
        // relocation tables, the native subrs' names), reads only the
        // object records the start table names, the tables and the names,
        // which the dumper lays out apart from the blocks and the strings'
        // data and which nothing writes: no byte written is read through
        // it again, as Stacked and Tree Borrows require of a shared slice
        // whose bytes are written through its parent.  (Traced over a load
        // of the earlier image, whose symbol cells also had key texts read
        // through it: each of its 53,779 reads outside every adopted block
        // and unchanged since the image was mapped.)
        unsafe { std::slice::from_raw_parts(self.address.as_ptr(), self.len) }
    }

    /// The address of the byte at OFFSET, which is in the image.
    fn at(&self, offset: usize) -> std::ptr::NonNull<u8> {
        assert!(offset < self.len, "offset {offset} is outside the image");
        // SAFETY: inside the allocation, by the assertion.
        unsafe { self.address.add(offset) }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    #[inline]
    fn word(&self, offset: u32) -> Result<u64, LoadError> {
        let [word] = self.words(offset)?;
        Ok(word)
    }

    /// The N consecutive words at OFFSET.
    #[inline]
    fn words<const N: usize>(&self, offset: u32) -> Result<[u64; N], LoadError> {
        let start = offset as usize;
        let Some(bytes) = self.bytes.get(start..start + 8 * N) else {
            return Err(outside_image(offset));
        };
        let mut words = [0; N];
        for (word, bytes) in words.iter_mut().zip(bytes.as_chunks::<8>().0) {
            *word = u64::from_le_bytes(*bytes);
        }
        Ok(words)
    }

    fn u32(&self, offset: u32) -> Result<u32, LoadError> {
        let start = offset as usize;
        self.bytes
            .get(start..start + 4)
            .map(|slice| u32::from_le_bytes(slice.try_into().expect("four bytes")))
            .ok_or_else(|| {
                LoadError::Error(format!("table entry at {offset} is outside the image"))
            })
    }
}

#[cold]
fn outside_image(offset: u32) -> LoadError {
    LoadError::Error(format!("word at {offset} is outside the image"))
}

/// The validation pdumper_load performs before the point of no return.
pub(crate) fn validate_header(bytes: &[u8]) -> Result<DumpHeader, LoadError> {
    let Some(mut header) = DumpHeader::from_bytes(bytes) else {
        return Err(LoadError::BadFileType);
    };
    if header.magic != DUMP_MAGIC {
        if header.magic[0] == INCOMPLETE_MAGIC_BYTE && {
            header.magic[0] = DUMP_MAGIC[0];
            header.magic == DUMP_MAGIC
        } {
            return Err(LoadError::FailedDump);
        }
        return Err(LoadError::BadFileType);
    }
    let desired = executable_fingerprint();
    if header.fingerprint != *desired {
        if !super::dump_messages_suppressed() {
            crate::errprintln!("desired fingerprint: {}", hex(desired));
            crate::errprintln!("found fingerprint: {}", hex(&header.fingerprint));
        }
        return Err(LoadError::VersionMismatch);
    }
    Ok(header)
}

/// Load an image from BYTES, copied for the life of the process.
#[cfg(test)]
pub(crate) fn load_image(bytes: &[u8], interp: &mut Interpreter) -> Result<LoadedImage, LoadError> {
    let header = validate_header(bytes)?;
    load_permanent_image(ImageBytes::copy(bytes).into_permanent(), header, interp)
}

/// Load IMAGE, whose HEADER `validate_header' accepted.
pub(crate) fn load_permanent_image(
    image: PermanentImage,
    header: DumpHeader,
    interp: &mut Interpreter,
) -> Result<LoadedImage, LoadError> {
    let reader = Reader {
        bytes: image.bytes(),
    };
    let starts = StartTable::read(&reader, header.object_starts, "object start")?;
    let relocs = |phase: usize| RelocTable::read(&reader, header.dump_relocs[phase], "relocation");
    let mut loader = Loader {
        objects: object_slots(starts.len()),
        starts,
        relocs: relocs(EARLY_RELOCS)?,
        reloc_cursor: 0,
        reloc_last: 0,
        reloc_next: 0,
        late_relocs: relocs(LATE_RELOCS)?,
        very_late_relocs: relocs(VERY_LATE_RELOCS)?,
        conses: ImageConses::default(),
        strings: ImageStrings::default(),
        vectors: ImageVectors::default(),
        symbols: ImageSymbols::default(),
        floats: ImageFloats::default(),
        subrs: HashMap::default(),
        reader,
        image,
        interp,
    };
    loader.load(header)
}

/// N objects' slots, each `nil' until its object is installed: zero words,
/// the kernel's pages until written, as an unread page of the dump is.
/// The image records `nil', an immediate, as no object.
fn object_slots(n: usize) -> Vec<Value> {
    let mut words = std::mem::ManuallyDrop::new(vec![0_usize; n]);
    // SAFETY: a Value is a transparent word, and the zero word is `nil'.
    unsafe {
        Vec::from_raw_parts(
            words.as_mut_ptr().cast::<Value>(),
            words.len(),
            words.capacity(),
        )
    }
}

/// One of the image's tables of LEN-byte entries sorted by offset -- the
/// object starts, a phase's dump relocations -- read where the image maps
/// it, as pdumper.c reads its tables.  An entry is found by searching the
/// offsets, from a known position outward when there is one: the loader
/// reads fields in ascending order, so the entry it wants next is the
/// cursor's or a few after it.
struct ImageTable<'a, const LEN: usize> {
    entries: &'a [[u8; LEN]],
}

/// The object-start table: an object's offset and type code.
type StartTable<'a> = ImageTable<'a, TABLE_ENTRY_LEN>;
/// A relocation table: pdumper.c's `dump_reloc', the field's offset and
/// the relocation's type in one word.
type RelocTable<'a> = ImageTable<'a, RELOC_ENTRY_LEN>;

impl<'a, const LEN: usize> ImageTable<'a, LEN> {
    fn read(reader: &Reader<'a>, locator: TableLocator, what: &str) -> Result<Self, LoadError> {
        let len = locator.nr_entries as usize;
        let start = locator.offset as usize;
        let entries = start
            .checked_add(len * LEN)
            .and_then(|end| reader.bytes.get(start..end))
            .ok_or_else(|| LoadError::Error(format!("the {what} table is outside the image")))?
            .as_chunks::<LEN>()
            .0;
        let table = Self { entries };
        // Each key is an aligned image word, once: a second entry for the
        // same word would be lost.  Each check is a fold over every entry
        // (or pair), which carries nothing from one to the next, and a
        // failure is located after.
        let unaligned = entries
            .iter()
            .fold(0, |bits, entry| bits | entry_offset(entry))
            % DUMP_ALIGNMENT as u32
            != 0;
        let unordered = entries.windows(2).fold(false, |unordered, pair| {
            unordered | (entry_offset(&pair[0]) >= entry_offset(&pair[1]))
        });
        if unaligned || unordered {
            let index = (0..len)
                .find(|&index| {
                    let offset = table.offset(index);
                    !(offset as usize).is_multiple_of(DUMP_ALIGNMENT)
                        || index > 0 && table.offset(index - 1) >= offset
                })
                .unwrap_or_default();
            return Err(LoadError::Error(format!(
                "{what} table entry {index} at {} is unaligned or out of order",
                table.offset(index)
            )));
        }
        Ok(table)
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    /// The offset of entry INDEX, which is below `len'.
    #[inline(always)]
    fn offset(&self, index: usize) -> u32 {
        entry_offset(&self.entries[index])
    }

    /// The offset of entry INDEX, u32::MAX past the last.
    #[inline(always)]
    fn offset_or_end(&self, index: usize) -> u32 {
        self.entries.get(index).map_or(u32::MAX, entry_offset)
    }

    /// The code of entry INDEX, which is below `len'.
    #[inline(always)]
    fn code(&self, index: usize) -> u32 {
        entry_code(&self.entries[index])
    }

    /// The number of entries before OFFSET, searched outward from entry
    /// HINT in steps that double, then within the last step.
    fn rank_from(&self, hint: usize, offset: u32) -> usize {
        let len = self.len();
        let hint = hint.min(len);
        let (mut low, mut high) = (0, len);
        if hint < len && self.offset(hint) < offset {
            low = hint + 1;
            let mut step = 1;
            while hint + step < len {
                if self.offset(hint + step) >= offset {
                    high = hint + step;
                    break;
                }
                low = hint + step + 1;
                step *= 2;
            }
        } else {
            high = hint;
            let mut step = 1;
            while step <= hint {
                if self.offset(hint - step) < offset {
                    low = hint - step + 1;
                    break;
                }
                high = hint - step;
                step *= 2;
            }
        }
        low + self.entries[low..high].partition_point(|entry| entry_offset(entry) < offset)
    }

    /// The index of the entry at OFFSET.
    fn find(&self, offset: u32) -> Option<usize> {
        let index = self
            .entries
            .partition_point(|entry| entry_offset(entry) < offset);
        (index < self.len() && self.offset(index) == offset).then_some(index)
    }
}

/// The little-endian word AT bytes into ENTRY.
#[inline(always)]
fn entry_word<const LEN: usize>(entry: &[u8; LEN], at: usize) -> u32 {
    let word: [u8; 4] = entry[at..at + 4].try_into().expect("a word of the entry");
    u32::from_le_bytes(word)
}

/// The offset an entry is keyed by: an object start's first word, a
/// relocation's dump_reloc_get_offset.
#[inline(always)]
fn entry_offset<const LEN: usize>(entry: &[u8; LEN]) -> u32 {
    if LEN == RELOC_ENTRY_LEN {
        dump_reloc_offset(entry_word(entry, 0))
    } else {
        entry_word(entry, 0)
    }
}

/// An object start's type code, a relocation's type.
#[inline(always)]
fn entry_code<const LEN: usize>(entry: &[u8; LEN]) -> u32 {
    if LEN == RELOC_ENTRY_LEN {
        dump_reloc_type(entry_word(entry, 0))
    } else {
        entry_word(entry, 4)
    }
}

struct Loader<'a> {
    reader: Reader<'a>,
    image: PermanentImage,
    /// The object-start table: an object's number is its entry's index.
    starts: StartTable<'a>,
    /// The reconstructed objects by number; `nil' for an entry that stands
    /// for no Lisp object (text properties).
    objects: Vec<Value>,
    relocs: RelocTable<'a>,
    /// The relocations' cursor: the number of entries at or before the
    /// field read last (`reloc_last') and the offset of the next one
    /// (`reloc_next', u32::MAX past the end).  Fields are read in
    /// ascending order within a pass, so the next one's entry is looked
    /// for from here on, as pdumper.c applies its sorted relocations in
    /// order; a read elsewhere seeks through the index.
    reloc_cursor: usize,
    reloc_last: u32,
    reloc_next: u32,
    late_relocs: RelocTable<'a>,
    very_late_relocs: RelocTable<'a>,
    /// The image's cons blocks, once adopted.
    conses: ImageConses,
    /// The image's string blocks, once adopted.
    strings: ImageStrings,
    /// The image's vector blocks and large vectors, once adopted.
    vectors: ImageVectors,
    /// The image's symbol blocks, once adopted.
    symbols: ImageSymbols,
    /// The image's float blocks, once adopted.
    floats: ImageFloats,
    /// The subr each copied record of the Emacs image names.
    subrs: HashMap<
        u32,
        crate::lisp::native_comp::abi::BuiltinRef,
        crate::lisp::types::IdentityBuildHasher,
    >,
    interp: &'a mut Interpreter,
}

/// The type of RELOC_DUMP_TO_DUMP_LV naming a cons.
pub(super) const CONS_LV: u32 = RelocType::DumpToDumpCons as u32;

/// The image's cons blocks where the image is mapped: BASE the image's
/// address, START the first block's offset, COUNT the conses.
#[derive(Default)]
struct ImageConses {
    base: usize,
    start: usize,
    count: usize,
    /// Past the last cell, from START.
    end: usize,
}

impl ImageConses {
    /// The offsets of the first cell and just past the last.
    fn cells(&self) -> (u32, u32) {
        let first = self.start + crate::lisp::alloc::image_cons_offset(0);
        (first as u32, (self.start + self.end) as u32)
    }

    /// True when the word at OFFSET is in one of the cells: a block's
    /// cells, not its metadata, and no later than the last cell.
    #[inline(always)]
    fn holds(&self, offset: u32) -> bool {
        use crate::lisp::alloc::{CONS_BLOCK_BYTES, CONS_BLOCK_CELLS};
        let at = (offset as usize).wrapping_sub(self.start);
        at < self.end && at % CONS_BLOCK_BYTES >= CONS_BLOCK_CELLS
    }

    /// The cons whose cell is at OFFSET, if OFFSET is a cell of the
    /// blocks.
    #[inline(always)]
    fn cons_checked(&self, offset: u32) -> Option<Value> {
        (self.holds(offset) && offset.is_multiple_of(16)).then(|| {
            // SAFETY: an allocated cell of the adopted blocks, by the check.
            Value::Cons(unsafe {
                crate::lisp::alloc::ConsRef::from_raw(
                    (self.base + offset as usize) as *const crate::lisp::types::ConsCell,
                )
            })
        })
    }

    /// The cons whose cell is at OFFSET, which must be a cell of the
    /// blocks.
    #[inline(always)]
    fn cons_at(&self, offset: u32) -> Result<Value, LoadError> {
        self.cons_checked(offset).ok_or_else(|| {
            LoadError::Error(format!("cons at {offset} is not a cell of the cons blocks"))
        })
    }

    /// The word at OFFSET, which must be a car or cdr of the cells.
    #[inline(always)]
    fn field(&self, offset: u32) -> Result<*mut Value, LoadError> {
        if !self.holds(offset) || !offset.is_multiple_of(8) {
            return Err(LoadError::Error(format!(
                "relocation at {offset} is not a word of a cons"
            )));
        }
        Ok((self.base + offset as usize) as *mut Value)
    }
}

/// The type of RELOC_DUMP_TO_DUMP_LV naming a string.
pub(super) const STRING_LV: u32 = RelocType::DumpToDumpString as u32;

/// The image's string blocks where the image is mapped: BASE the image's
/// address, START the first block's offset, and END just past the last
/// cell, from START.
#[derive(Default)]
struct ImageStrings {
    base: usize,
    start: usize,
    end: usize,
}

impl ImageStrings {
    /// The string whose cell is at OFFSET, if OFFSET is a cell of the
    /// blocks.
    #[inline(always)]
    fn string_checked(&self, offset: u32) -> Option<Value> {
        use crate::lisp::alloc::{
            IMAGE_STRING_BLOCK_BYTES, IMAGE_STRINGS_PER_BLOCK, STRING_CELL_BYTES,
        };
        let at = (offset as usize).wrapping_sub(self.start);
        let slot = at % IMAGE_STRING_BLOCK_BYTES;
        (at < self.end
            && slot.is_multiple_of(STRING_CELL_BYTES)
            && slot < IMAGE_STRINGS_PER_BLOCK * STRING_CELL_BYTES)
            .then(|| {
                // SAFETY: an allocated cell of the adopted blocks, by the
                // check (the cells before END are the image's strings, in
                // order).
                Value::StringObject(unsafe {
                    StringObjectRef::from_raw(((self.base + offset as usize) as *mut u8).cast())
                })
            })
    }

    /// The string whose cell is at OFFSET, which must be a cell of the
    /// blocks.
    #[inline(always)]
    fn string_at(&self, offset: u32) -> Result<Value, LoadError> {
        self.string_checked(offset).ok_or_else(|| {
            LoadError::Error(format!(
                "string at {offset} is not a cell of the string blocks"
            ))
        })
    }
}

/// The type of RELOC_DUMP_TO_DUMP_LV naming a symbol of the symbol blocks.
pub(super) const SYMBOL_LV: u32 = RelocType::DumpToDumpSymbol as u32;

/// The image's symbol blocks where the image is mapped: BASE the image's
/// address, START the first block's offset, COUNT the symbols, END past
/// the last cell, from START.
#[derive(Default)]
struct ImageSymbols {
    base: usize,
    start: usize,
    count: usize,
    end: usize,
}

/// The offsets in a mapped symbol cell of its words a relocation names,
/// lisp.h's: the name, then the value, function and plist words, and
/// next.
const SYMBOL_CELL_NAME: usize = 8;
const SYMBOL_CELL_VALUE: usize = 16;
const SYMBOL_CELL_PLIST: usize = 32;
const SYMBOL_CELL_NEXT: usize = 40;

impl ImageSymbols {
    /// True when OFFSET is the start of one of the cells.
    #[inline(always)]
    fn holds(&self, offset: u32) -> bool {
        let at = (offset as usize).wrapping_sub(self.start);
        at < self.end && at.is_multiple_of(crate::lisp::alloc::SYMBOL_CELL_BYTES)
    }

    /// The symbol whose cell is at OFFSET, if it is one of them.
    #[inline(always)]
    fn symbol_checked(&self, offset: u32) -> Option<Value> {
        self.holds(offset)
            .then(|| Value::Symbol(self.symbol(offset as usize)))
    }

    /// The symbol whose cell is at OFFSET, which must be one of them.
    #[inline(always)]
    fn symbol_at(&self, offset: u32) -> Result<Value, LoadError> {
        self.symbol_checked(offset).ok_or_else(|| {
            LoadError::Error(format!(
                "symbol at {offset} is not a cell of the symbol blocks"
            ))
        })
    }

    /// The symbol whose cell is at OFFSET, a cell of the blocks.
    #[inline(always)]
    fn symbol(&self, offset: usize) -> SymbolName {
        // SAFETY: an adopted cell, by the caller's check.
        SymbolName::from_ref(unsafe {
            crate::lisp::alloc::SymbolRef::from_raw(
                (self.base + offset) as *mut crate::lisp::alloc::SymbolCell,
            )
        })
    }

    /// The word at OFFSET, which must be a word of a cell a relocation
    /// may name, and that word's place in its cell.
    #[inline(always)]
    fn field(&self, offset: u32) -> Result<(*mut u64, usize), LoadError> {
        let at = (offset as usize).wrapping_sub(self.start);
        let word = at % crate::lisp::alloc::SYMBOL_CELL_BYTES;
        if at >= self.end || !matches!(word, 8 | 16 | 24 | 32 | 40) {
            return Err(LoadError::Error(format!(
                "relocation at {offset} is not a word of a symbol"
            )));
        }
        Ok(((self.base + offset as usize) as *mut u64, word))
    }
}

/// The type of RELOC_DUMP_TO_DUMP_LV naming a float of the float blocks.
pub(super) const FLOAT_LV: u32 = RelocType::DumpToDumpFloat as u32;

/// The image's float blocks where the image is mapped: BASE the image's
/// address, START the first block's offset, COUNT the floats.
#[derive(Default)]
struct ImageFloats {
    base: usize,
    start: usize,
    count: usize,
}

impl ImageFloats {
    /// The float whose cell is at OFFSET, if it is one of the floats.
    #[inline(always)]
    fn float_checked(&self, offset: u32) -> Option<Value> {
        let index =
            crate::lisp::alloc::image_float_index((offset as usize).wrapping_sub(self.start))?;
        (index < self.count).then(|| {
            // SAFETY: an allocated cell of the adopted blocks, by the check.
            Value::Float(unsafe {
                crate::lisp::alloc::FloatRef::from_raw(
                    (self.base + offset as usize) as *mut crate::lisp::alloc::FloatCell,
                )
            })
        })
    }

    /// The float whose cell is at OFFSET, which must be one of them.
    fn float_at(&self, offset: u32) -> Result<Value, LoadError> {
        self.float_checked(offset).ok_or_else(|| {
            LoadError::Error(format!(
                "float at {offset} is not a cell of the float blocks"
            ))
        })
    }
}

/// The type of RELOC_DUMP_TO_DUMP_LV naming a vectorlike of the vector
/// blocks or the large vectors.
pub(super) const VECTORLIKE_LV: u32 = RelocType::DumpToDumpVectorlike as u32;
/// The type naming an object the loader makes, by number.
pub(super) const OBJECT_LV: u32 = RelocType::DumpToDumpObject as u32;
/// RELOC_DUMP_TO_DUMP_PTR_RAW's type.
const PTR_RAW: u32 = RelocType::DumpToDumpPtrRaw as u32;
/// RELOC_DUMP_TO_EMACS_PTR_RAW's type, of a raw pointer to a lispsym entry.
const EMACS_PTR_RAW: u32 = RelocType::DumpToEmacsPtrRaw as u32;
/// The type of a raw pointer to an object the loader makes, by number.
const OBJECT_PTR_RAW: u32 = RelocType::DumpToDumpObjectPtrRaw as u32;

/// The image's vector blocks and its large vectors after them, where the
/// image is mapped: BASE the image's address, START the first block's
/// offset, END past the last large vector's mark, from START.
#[derive(Default)]
struct ImageVectors {
    base: usize,
    start: usize,
    end: usize,
    /// A bit for each word from START, set where a vector starts.
    starts: Vec<u64>,
    /// Each vector's Lisp words, from its first to past its last, as
    /// offsets from START, in order: the words a relocation may name (a
    /// native subr's, a hash table's and an obarray's from its header, the
    /// kind saying which; Normal for a vector whose every word a
    /// relocation names is a Lisp object).
    words: Vec<(u32, u32, VectorTag)>,
    /// The closures' offsets from START, for the check of their code
    /// once their words are relocated.
    closures: Vec<u32>,
    /// The native subrs' offsets from START, for their very late
    /// relocations.
    subrs: Vec<u32>,
    /// The hash tables' offsets from START, for their thaw.
    tables: Vec<u32>,
    /// The private obarrays' offsets from START, for their buckets.
    obarrays: Vec<u32>,
}

impl ImageVectors {
    /// The vector whose header is at OFFSET, if it starts one of the
    /// image's vectors.
    #[inline(always)]
    fn vector_checked(&self, offset: u32) -> Option<Value> {
        let at = (offset as usize).wrapping_sub(self.start);
        // The bitmap covers the vectors and has a bit only at each start:
        // an offset past them finds no word or no bit.
        (at.is_multiple_of(8)
            && self
                .starts
                .get(at / 512)
                .is_some_and(|word| word & (1 << (at / 8 % 64)) != 0))
        .then(|| {
            // SAFETY: an adopted vector, by the check, whose header is
            // a vectorlike's (lisp.h's Lisp_Vectorlike tag).
            unsafe { Value::from_word((self.base + offset as usize) | 5) }
        })
    }

    /// The vector whose header is at OFFSET, which must start one of the
    /// image's vectors.
    #[inline(always)]
    fn vector_at(&self, offset: u32) -> Result<Value, LoadError> {
        self.vector_checked(offset).ok_or_else(|| {
            LoadError::Error(format!(
                "vector at {offset} is not one of the image's vectors"
            ))
        })
    }
}

impl Loader<'_> {
    fn load(&mut self, header: DumpHeader) -> Result<LoadedImage, LoadError> {
        // dump_public's start and end, and the two bitsets, before any of
        // the image's objects is adopted: the hot section, which holds
        // every block mapped where it lies.
        let hot = match header.cold_start as usize {
            0 => self.image.len,
            cold => cold,
        };
        crate::lisp::alloc::DUMP.register(
            self.image.at(0).as_ptr() as usize,
            self.image.at(0).as_ptr() as usize + hot,
        );
        // pdumper's mapped objects: the image's cons blocks are the heap's
        // where they lie, before anything names one of their conses.
        self.conses = self.adopt_cons_blocks(&header)?;
        let string_props = self.adopt_string_blocks(&header)?;
        self.adopt_vectors(&header)?;
        // The mapped symbols are the initial obarray's before anything is
        // interned by name.
        self.adopt_symbol_blocks(&header)?;
        self.adopt_float_blocks(&header)?;
        // Each object's type, and the objects by the phases that build
        // them, each list in image order: the objects that need only their
        // own bytes, and the rest; a cons is where its block holds it.
        let mut kinds = Vec::with_capacity(self.starts.len());
        let mut own_bytes_objects = Vec::new();
        let mut other_objects = Vec::new();
        for number in 0..self.starts.len() {
            let code = self.starts.code(number);
            let kind = DumpType::from_u32(code).ok_or_else(|| {
                LoadError::Error(format!("unknown object type {code} of object {number}"))
            })?;
            match kind {
                DumpType::Cons => {
                    self.objects[number] = self.conses.cons_at(self.starts.offset(number))?;
                }
                DumpType::String => {
                    return Err(LoadError::Error(format!(
                        "object {number} is a string outside the string blocks"
                    )));
                }
                DumpType::Float => {
                    return Err(LoadError::Error(format!(
                        "object {number} is a float outside the float blocks"
                    )));
                }
                DumpType::Vector
                | DumpType::Closure
                | DumpType::LispRecord
                | DumpType::Font
                | DumpType::CharTable
                | DumpType::SubCharTable
                | DumpType::BoolVector
                | DumpType::NativeSubr
                | DumpType::NativeCompUnit
                | DumpType::HashTable => {
                    return Err(LoadError::Error(format!(
                        "object {number} is a vector outside the vector blocks"
                    )));
                }
                DumpType::EmptyString | DumpType::ZeroVector | DumpType::Bignum => {
                    own_bytes_objects.push(number as u32)
                }
                _ => other_objects.push(number as u32),
            }
            kinds.push(kind);
        }
        // Phase 1: objects that need nothing but their own bytes.
        for &number in &own_bytes_objects {
            let number = number as usize;
            let kind = kinds[number];
            let offset = self.starts.offset(number);
            match kind {
                DumpType::EmptyString => {
                    self.objects[number] = self.load_empty_string(offset)?;
                }
                DumpType::ZeroVector => {
                    if self.reader.word(offset)? != 0 {
                        return Err(LoadError::Error(format!(
                            "the empty vector at {offset} has slots"
                        )));
                    }
                    self.objects[number] =
                        Value::Vector(crate::lisp::types::VectorRef::filled(0, Value::Nil));
                }
                DumpType::Bignum => {
                    let value = self.load_bignum(offset)?;
                    self.objects[number] = value;
                }
                _ => {}
            }
        }

        // Phase 2: objects whose construction needs a name, and the
        // containers as placeholders.
        let mut symbol_records = Vec::new();
        let mut obarray_records = Vec::new();
        let mut buffers = Vec::new();
        let mut markers = Vec::new();
        let mut overlays = Vec::new();
        let mut finalizers = Vec::new();
        for &number in &other_objects {
            let number = number as usize;
            let kind = kinds[number];
            let offset = self.starts.offset(number);
            match kind {
                DumpType::Symbol => {
                    let flags = self.reader.word(offset)?;
                    let name = self.value_at(offset + 8)?;
                    let symbol = match self.object(number).and_then(|value| value.symbol_cell()) {
                        Some(symbol) => symbol,
                        None => self.symbol_of_record(flags, name)?,
                    };
                    self.objects[number] = Value::Symbol(symbol);
                    symbol_records.push((offset, symbol, flags));
                }
                // dump_obarray's: lread.c's initial_obarray is the loading
                // process's own, whose buckets the image's symbols are
                // filed in once they are made.  A private obarray is one
                // of the image's vectors.
                DumpType::Obarray => {
                    if self.reader.word(offset)? == 0 {
                        return Err(LoadError::Error(format!(
                            "object {number} is a private obarray outside the vector blocks"
                        )));
                    }
                    self.objects[number] = self.interp.standard_obarray_value();
                    obarray_records.push(offset);
                }
                DumpType::Buffer => {
                    let id = self.reader.word(offset)?;
                    let flags = self.reader.word(offset + 8 * BUFFER_FLAGS)?;
                    if flags & BUFFER_FLAG_DEAD != 0 {
                        // A killed buffer: the object, not live (its name
                        // nil), and nothing to install but its id's
                        // reservation.
                        self.interp.reserve_buffer_id(id);
                        let object = crate::lisp::types::BufferRef::for_restore(
                            id,
                            crate::buffer::Buffer::named(Value::Nil),
                        );
                        object.live.set(false);
                        self.objects[number] = Value::Buffer(object);
                        continue;
                    }
                    let name = self.value_at(offset + 8 * BUFFER_NAME)?;
                    if !matches!(name.kind(), Kind::StringObject(_)) {
                        return Err(LoadError::Error("buffer name is not a string".into()));
                    }
                    self.objects[number] =
                        Value::Buffer(crate::lisp::types::BufferRef::for_restore(
                            id,
                            crate::buffer::Buffer::named(name),
                        ));
                    buffers.push((offset, number, id));
                }
                DumpType::Marker => {
                    let marker = crate::lisp::types::MarkerRef::new();
                    self.objects[number] = Value::Marker(marker);
                    markers.push((offset, marker));
                }
                DumpType::Overlay => {
                    let flags = self.reader.word(offset)?;
                    let overlay = crate::overlay::OverlayRef::new(
                        flags & OVERLAY_FRONT_ADVANCE != 0,
                        flags & OVERLAY_REAR_ADVANCE != 0,
                    );
                    self.objects[number] = Value::Overlay(overlay);
                    overlays.push((offset, overlay));
                }
                DumpType::Finalizer => {
                    let object = crate::lisp::alloc::FinalizerRef::new(Value::Nil);
                    self.objects[number] = Value::Finalizer(object);
                    finalizers.push((offset, object));
                }
                // Nilled pseudovectors: each is a dead object of its own
                // in the new process, whose live initial frame and
                // terminal were made anew (init_frame_once_for_pdumper,
                // init_tty); the dump-time id is not an identity here.
                DumpType::Frame => {
                    let id = self.interp.install_dead_frame();
                    self.objects[number] = Value::Frame(id);
                }
                DumpType::Terminal => {
                    let id = self.interp.install_dead_terminal();
                    self.objects[number] = Value::Terminal(id);
                }
                DumpType::Window => {
                    self.objects[number] = self.interp.install_dead_window().value();
                }
                // A process as dump_nilled_pseudovec wrote it: an object of
                // its own, on no Vprocess_alist (init_process_emacs), its
                // Lisp words nil and its C part zero.
                DumpType::Process => {
                    self.objects[number] = crate::lisp::eval::ProcessRef::allocate(
                        crate::lisp::eval::ProcessState::nilled(),
                    )
                    .value();
                }
                _ => {}
            }
        }

        // Phase 3: relocate the fields of the published containers.
        let mut obarray = Vec::new();
        let mut obarray_size_bits = 0;
        self.relocate_conses()?;
        self.relocate_vectors()?;
        self.relocate_symbols()?;
        let copies = self.relocate_copied_cells(&header)?;
        self.relocate_obarrays(&header)?;
        let native_units = self.native_units()?;
        let native_functions = self.native_subrs(&header)?;
        for offset in obarray_records {
            obarray_size_bits = u32::try_from(self.reader.word(offset + 8)?)
                .map_err(|_| LoadError::Error("obarray size out of range".into()))?;
            let count = self.reader.word(offset + 16)? as u32;
            for index in 0..count {
                let value = self.value_at(offset + 24 + 8 * index)?;
                obarray.push(symbol_of(value, "obarray entry")?);
            }
        }
        for (string, props_offset) in string_props {
            let intervals = self.load_text_properties(props_offset)?;
            string.borrow_mut().props.set(Some(intervals));
        }
        // The buffers with their text, then the markers into them, the
        // deleted overlays on their lists, and the finalizers in list
        // order (the `finalizers.next' root leads the chain; a finalizer
        // off the chain follows in image order).
        let mut marker_chains = Vec::with_capacity(buffers.len());
        let mut bases = Vec::with_capacity(buffers.len());
        for (offset, number, id) in buffers {
            let (buffer, chain, base) = self.load_buffer(offset, number, id)?;
            marker_chains.push((buffer, chain));
            bases.push(base);
        }
        // An indirect buffer's text and marker chain are its base's.
        let mut families = Vec::new();
        for ((buffer, _), base) in marker_chains.iter().zip(bases) {
            if let Some(base) = base.filter(|base| base.is_live()) {
                buffer.make_indirect_of(base);
                buffer.borrow_mut().share_text_of(&base.borrow());
                families.push((*buffer, base));
            }
        }
        for (offset, marker) in markers {
            self.load_marker(offset, marker)?;
        }
        // Each text's chain: its own buffer's markers, then those of each
        // indirect buffer in image order.
        let mut chains: Vec<(
            crate::lisp::types::BufferRef,
            Vec<crate::lisp::types::MarkerRef>,
        )> = Vec::with_capacity(marker_chains.len());
        for (buffer, chain) in marker_chains {
            let owner = buffer.chain_owner();
            match chains.iter_mut().find(|(text, _)| text.ptr_eq(&owner)) {
                Some((_, markers)) => markers.extend(chain),
                None => chains.push((owner, chain)),
            }
        }
        for (buffer, chain) in chains {
            if !buffer.restore_marker_order(&chain) {
                return Err(LoadError::Error(
                    "buffer marker chain does not match marker fields".into(),
                ));
            }
        }
        // Fmake_indirect_buffer's markers for the family's points and
        // bounds.
        let current_id = self.interp.current_buffer_id();
        for (buffer, base) in families {
            for object in [base, buffer] {
                let mut state = object.borrow_mut();
                if state.position_markers().is_none() {
                    let at = (state.point(), state.point_min(), state.point_max());
                    state.make_position_markers(object, at, object.id == current_id);
                }
            }
        }
        for (offset, overlay) in overlays {
            self.load_overlay(offset, overlay)?;
        }
        let mut finalizer_records = Vec::new();
        for (offset, id) in finalizers {
            let function = self.value_at(offset + 8)?;
            id.set_function(function);
            let next = match (self.value_at(offset + 24)?).kind() {
                Kind::Finalizer(next) => Some(next),
                Kind::Nil => None,
                other => {
                    return Err(LoadError::Error(format!(
                        "finalizer {id:?}'s next is not a finalizer: {other:?}"
                    )));
                }
            };
            finalizer_records.push((id, next));
        }

        // thaw_hash_tables: every table on the hash list, thawed where it
        // lies.  All object fields must be relocated before hashing keys.
        self.thaw_hash_tables(&header)?;

        // Phase 5: the symbol records.
        let mut symbols = Vec::with_capacity(symbol_records.len());
        for (offset, symbol, flags) in symbol_records {
            // A forwarded symbol's val.fwd is its forward's word, which a
            // RELOC_DUMP_TO_EMACS_PTR_RAW names (dump_field_emacs_ptr).
            let header = (flags >> RECORD_HEADER_SHIFT) as u32;
            let forward = match crate::lisp::alloc::header_forwards(header) {
                (false, false) => None,
                _ => Some(self.forward_at(offset + 16)?),
            };
            let [val, function, plist] = match forward {
                Some(_) => {
                    let [function, plist] = self.field_array(offset + 24)?;
                    [Value::Unbound, function, plist]
                }
                None => self.field_array(offset + 16)?,
            };
            // A private obarray's chain; the initial obarray's was filled as
            // its symbols were filed.
            if (flags >> SYMBOL_INTERNED_SHIFT) & 3 == SYMBOL_INTERNED {
                let next = self.value_at(offset + SYMBOL_NEXT)?;
                symbol.cell().next.set(match next.kind() {
                    Kind::Integer(0) => None,
                    _ => Some(symbol_of(next, "obarray chain")?),
                });
            }
            let (value, alias) = if flags & SYMBOL_REDIRECT_MASK == SYMBOL_VARALIAS {
                (None, Some(symbol_of(val, "alias target")?))
            } else {
                ((!matches!(val.kind(), Kind::Unbound)).then_some(val), None)
            };
            symbols.push(LoadedSymbol {
                symbol,
                flags,
                value,
                alias,
                function,
                plist,
                forward,
            });
        }

        // Phase 6: the Emacs relocations, the root slots.
        let mut roots = Vec::new();
        let mut variables = Vec::new();
        for index in 0..header.emacs_relocs.nr_entries {
            let at = header.emacs_relocs.offset + index * EMACS_RELOC_LEN as u32;
            let kind_word = self.reader.u32(at)?;
            let kind =
                EmacsRelocKind::from_u32(kind_word & ((1 << EMACS_RELOC_BASIS_SHIFT) - 1))
                    .ok_or_else(|| LoadError::Error(format!("unknown Emacs relocation at {at}")))?;
            let payload = self.reader.word(at + 8)?;
            if kind_word >> EMACS_RELOC_BASIS_SHIFT != 0 {
                let basis = u64::from((kind_word >> EMACS_RELOC_BASIS_SHIFT) - 1);
                let word = basis << 32 | u64::from(self.reader.u32(at + 4)?);
                variables.push(self.c_variable_reloc(at, word, kind, payload)?);
                continue;
            }
            let value = match kind {
                EmacsRelocKind::CopyFromDump => {
                    if index >= copies {
                        return Err(LoadError::Error(format!(
                            "the copy relocation at {at} follows another kind's"
                        )));
                    }
                    self.copy_from_dump(self.reader.u32(at + 4)?, payload)?;
                    continue;
                }
                EmacsRelocKind::Immediate => immediate_value(payload)?,
                EmacsRelocKind::DumpLv(_) => self.object_at(payload as u32).ok_or_else(|| {
                    LoadError::Error(format!("root points at no object: {payload}"))
                })?,
                EmacsRelocKind::EmacsLv(kind) => self.emacs_image_object(payload as u32, kind)?,
            };
            let slot = RootSlot::from_u32(self.reader.u32(at + 4)?)
                .ok_or_else(|| LoadError::Error(format!("unknown root slot at {at}")))?;
            roots.push((slot, value));
        }
        let mut chain = Vec::new();
        let mut cursor = roots
            .iter()
            .find_map(|(slot, value)| match (slot, value.kind()) {
                (RootSlot::FinalizersNext, Kind::Finalizer(id)) => Some(id),
                _ => None,
            });
        while let Some(id) = cursor {
            if chain.contains(&id) {
                return Err(LoadError::Error(format!("finalizer chain loops at {id:?}")));
            }
            chain.push(id);
            cursor = finalizer_records
                .iter()
                .find(|(candidate, _)| *candidate == id)
                .and_then(|(_, next)| *next);
        }
        for id in &chain {
            let Some((_, _)) = finalizer_records
                .iter()
                .find(|(candidate, _)| candidate == id)
            else {
                return Err(LoadError::Error(format!(
                    "finalizer {id:?} is on the chain but not in the image"
                )));
            };
            self.interp.install_finalizer(*id);
        }
        // The root groups: each reinstalled from its value.
        for (slot, value) in &roots {
            self.interp
                .install_root_group(*slot, value)
                .map_err(|message| LoadError::Error(format!("{slot:?}: {message}")))?;
        }

        Ok(LoadedImage {
            header,
            roots,
            symbols,
            obarray,
            obarray_size_bits,
            variables,
            native_units,
            native_functions,
        })
    }

    /// The place of this process the forward word at FIELD names: its
    /// relocation is a RELOC_DUMP_TO_EMACS_PTR_RAW whose word is a C
    /// variable's or current_kboard's image word (`eval::emacs_word').
    fn forward_at(&mut self, field: u32) -> Result<crate::lisp::eval::CPlace, LoadError> {
        let word = self.reader.word(field)?;
        let code = self.reloc_entry(field).map(|index| self.relocs.code(index));
        code.filter(|code| *code == EMACS_PTR_RAW)
            .and_then(|_| self.interp.c_place_at(word))
            .ok_or_else(|| LoadError::Error(format!("the forward at {field} names no C variable")))
    }

    /// dump_do_emacs_relocation of the C variable the image word WORD
    /// names, by the relocation at AT of KIND and PAYLOAD: the variable of
    /// this process and its value, an immediate word as the variable's
    /// kind takes it (dump_fwd_int's, dump_fwd_bool's, a Lisp object's)
    /// or a dumped object.
    fn c_variable_reloc(
        &mut self,
        at: u32,
        word: u64,
        kind: EmacsRelocKind,
        payload: u64,
    ) -> Result<(crate::lisp::eval::CPlace, Value), LoadError> {
        let place = self
            .interp
            .c_place_at(word)
            .filter(|place| !matches!(place, crate::lisp::eval::CPlace::CurrentKboard(_)))
            .ok_or_else(|| {
                LoadError::Error(format!("the Emacs relocation at {at} names no C variable"))
            })?;
        let value = match kind {
            EmacsRelocKind::Immediate if place.is_object() => immediate_value(payload)?,
            EmacsRelocKind::Immediate if place.is_bool() => Value::from_bool(payload != 0),
            EmacsRelocKind::Immediate => Value::Integer(payload as i64),
            EmacsRelocKind::DumpLv(_) if place.is_object() => {
                self.object_at(payload as u32).ok_or_else(|| {
                    LoadError::Error(format!("C variable points at no object: {payload}"))
                })?
            }
            EmacsRelocKind::EmacsLv(dump_type) if place.is_object() => {
                self.emacs_image_object(payload as u32, dump_type)?
            }
            _ => {
                return Err(LoadError::Error(format!(
                    "the Emacs relocation at {at} does not fit its C variable"
                )));
            }
        };
        Ok((place, value))
    }

    /// The hash tables of the vector at `header.hash_list', in order.
    fn hash_list_tables(
        &mut self,
        header: &DumpHeader,
    ) -> Result<Vec<crate::lisp::types::HashTableRef>, LoadError> {
        if header.hash_list == 0 {
            return Ok(Vec::new());
        }
        // A vector of the vector blocks, relocated where it is.
        let Kind::Vector(list) = self.vectors.vector_at(header.hash_list)?.kind() else {
            return Err(LoadError::Error("the hash list is not a vector".into()));
        };
        let mut ids = Vec::with_capacity(list.len());
        for entry in list.slots() {
            match entry.kind() {
                Kind::HashTable(table) => ids.push(table),
                other => {
                    return Err(LoadError::Error(format!(
                        "hash list entry is not a hash table: {other:?}"
                    )));
                }
            }
        }
        Ok(ids)
    }

    /// The object whose start is at OFFSET: a cons, a string or a vector
    /// of the blocks, or one of the object starts.
    fn object_at(&self, offset: u32) -> Option<Value> {
        match self.starts.find(offset) {
            Some(number) => self.object(number),
            None => self
                .conses
                .cons_at(offset)
                .or_else(|_| self.strings.string_at(offset))
                .or_else(|_| self.vectors.vector_at(offset))
                .or_else(|_| self.symbols.symbol_at(offset))
                .ok(),
        }
    }

    /// Object NUMBER, once made.
    #[inline]
    fn object(&self, number: usize) -> Option<Value> {
        let value = *self.objects.get(number)?;
        (!value.is_nil()).then_some(value)
    }

    /// The relocation-table entry for the word at FIELD, if it has one.
    /// A field after the one read last and at or before the next entry's
    /// -- the next read of an ascending pass -- is that entry or none.
    #[inline(always)]
    fn reloc_entry(&mut self, field: u32) -> Option<usize> {
        if field > self.reloc_last && field <= self.reloc_next {
            self.reloc_last = field;
            if field != self.reloc_next {
                return None;
            }
            let index = self.reloc_cursor;
            self.reloc_cursor = index + 1;
            self.reloc_next = self.relocs.offset_or_end(index + 1);
            return Some(index);
        }
        self.seek_reloc(field)
    }

    /// reloc_entry for a field before the last one read or past the next
    /// entry.
    #[inline(never)]
    fn seek_reloc(&mut self, field: u32) -> Option<usize> {
        let cursor = self.reloc_position(field);
        let hit = self.relocs.offset_or_end(cursor) == field;
        self.reloc_last = field;
        self.reloc_cursor = cursor + usize::from(hit);
        self.reloc_next = self.relocs.offset_or_end(self.reloc_cursor);
        hit.then_some(cursor)
    }

    /// The first relocation at or after FIELD, searched from the cursor.
    fn reloc_position(&self, field: u32) -> usize {
        self.relocs.rank_from(self.reloc_cursor, field)
    }

    /// The image's cons blocks (`DumpHeader::cons_blocks'), made the
    /// heap's blocks where the image holds them, once their place in the
    /// hot section is checked.
    fn adopt_cons_blocks(&mut self, header: &DumpHeader) -> Result<ImageConses, LoadError> {
        let start = header.cons_blocks.offset as usize;
        let count = header.cons_blocks.nr_entries as usize;
        let end = start + crate::lisp::alloc::image_cons_bytes(count);
        let conses = ImageConses {
            base: self.image.address.as_ptr() as usize,
            start,
            count,
            end: count
                .checked_sub(1)
                .map_or(0, |last| crate::lisp::alloc::image_cons_offset(last) + 16),
        };
        if count == 0 {
            return Ok(conses);
        }
        if !start.is_multiple_of(crate::lisp::alloc::CONS_BLOCK_BYTES)
            || start < HEADER_LEN
            || end > header.discardable_start as usize
            || end > self.image.len
        {
            return Err(LoadError::Error(format!(
                "the cons blocks at {start} are not in the hot section"
            )));
        }
        // SAFETY: the image is aligned to a block (`IMAGE_ALIGNMENT'), so
        // the blocks from START are, and their bytes, inside the image by
        // the check above, stay for the life of the process; the dumper
        // wrote their metadata zero, and nothing else uses those bytes.
        unsafe {
            crate::lisp::alloc::adopt_image_cons_blocks(self.image.at(start).as_ptr(), count)
        };
        Ok(conses)
    }

    /// The image's string blocks (`DumpHeader::string_blocks'), made the
    /// heap's blocks where the image holds them, once their place in the
    /// hot section is checked: each cell's data the sdata entry the image
    /// holds after it (the address the image is mapped at and the word's
    /// offset, pdumper.c's RELOC_DUMP_TO_DUMP_PTR_RAW), checked to be one
    /// and to hold the cell's characters.  The strings with text
    /// properties are returned with their properties records.
    fn adopt_string_blocks(
        &mut self,
        header: &DumpHeader,
    ) -> Result<Vec<(StringObjectRef, u32)>, LoadError> {
        use crate::lisp::alloc::{STRING_DATA_ALIGNMENT, STRING_DATA_PREFIX, string_data_size};
        let start = header.string_blocks.offset as usize;
        let count = header.string_blocks.nr_entries as usize;
        let end = start + crate::lisp::alloc::image_string_bytes(count);
        self.strings = ImageStrings {
            base: self.image.address.as_ptr() as usize,
            start,
            end: count.checked_sub(1).map_or(0, |last| {
                crate::lisp::alloc::image_string_offset(last)
                    + crate::lisp::alloc::STRING_CELL_BYTES
            }),
        };
        if count == 0 {
            return Ok(Vec::new());
        }
        if !start.is_multiple_of(crate::lisp::alloc::IMAGE_STRING_BLOCK_BYTES)
            || start < HEADER_LEN
            || end > header.discardable_start as usize
            || end > self.image.len
        {
            return Err(LoadError::Error(format!(
                "the string blocks at {start} are not in the hot section"
            )));
        }
        let image = &self.image;
        let mut props = Vec::new();
        // SAFETY: the image is aligned to a block (`IMAGE_ALIGNMENT'), so
        // the blocks from START are, and their bytes, inside the image by
        // the check above, stay for the life of the process, and nothing
        // else uses them; each state is given data checked to be an sdata
        // entry inside the image, which no other string names (the dumper
        // writes one for each).
        unsafe {
            crate::lisp::alloc::adopt_image_string_blocks(
                image.at(start).as_ptr(),
                count,
                |index, [size, size_byte, intervals, data]| {
                    let multibyte = size_byte != u64::MAX;
                    let (size, data) = (size as usize, data as usize);
                    let nbytes = if multibyte { size_byte as usize } else { size };
                    let address = if nbytes == 0 {
                        std::ptr::NonNull::dangling()
                    } else if data.is_multiple_of(STRING_DATA_ALIGNMENT)
                        && data >= STRING_DATA_PREFIX
                        && (data - STRING_DATA_PREFIX)
                            .checked_add(string_data_size(nbytes))
                            .is_some_and(|end| end <= image.len)
                    {
                        image.at(data)
                    } else {
                        return Err(LoadError::Error(format!(
                            "string data at {data} is not an entry inside the image"
                        )));
                    };
                    if intervals != 0 {
                        let record = u32::try_from(intervals).map_err(|_| {
                            LoadError::Error(format!(
                                "string properties at {intervals} are outside the image"
                            ))
                        })?;
                        let cell = start + crate::lisp::alloc::image_string_offset(index);
                        props.push((
                            StringObjectRef::from_raw(image.at(cell).as_ptr().cast()),
                            record,
                        ));
                    }
                    crate::lisp::types::SharedStringState::from_image(
                        address, nbytes, size, multibyte,
                    )
                    .map_err(|error| LoadError::Error(error.to_string()))
                },
            )?;
        }
        Ok(props)
    }

    /// The image's vector blocks and large vectors
    /// (`DumpHeader::vector_blocks', `DumpHeader::large_vectors'), made the
    /// heap's where the image holds them, once their place in the hot
    /// section is checked: each vector's start is remembered for the words
    /// that name it, its Lisp words for the relocations that name them.
    fn adopt_vectors(&mut self, header: &DumpHeader) -> Result<(), LoadError> {
        use crate::lisp::alloc::vectors::IMAGE_VECTOR_BLOCK_BYTES;
        let start = header.vector_blocks.offset as usize;
        let blocks = header.vector_blocks.nr_entries as usize;
        let large = header.large_vectors.nr_entries as usize;
        if blocks == 0 && large == 0 {
            return Ok(());
        }
        let hot_end = (header.discardable_start as usize).min(self.image.len);
        if !start.is_multiple_of(IMAGE_VECTOR_BLOCK_BYTES)
            || start < HEADER_LEN
            || start > hot_end
            || header.large_vectors.offset as usize != start + blocks * IMAGE_VECTOR_BLOCK_BYTES
        {
            return Err(LoadError::Error(format!(
                "the vector blocks at {start} are not in the hot section"
            )));
        }
        let limit = hot_end - start;
        let mut starts = vec![0_u64; limit.div_ceil(512)];
        let mut words = Vec::new();
        let mut closures = Vec::new();
        let mut subrs = Vec::new();
        let mut tables = Vec::new();
        let mut obarrays = Vec::new();
        // SAFETY: the image is aligned to a block (`IMAGE_ALIGNMENT'), so
        // the blocks from START are, and the LIMIT bytes from it, inside the
        // image by the check above, stay for the life of the process, and
        // nothing else uses them.
        let end = unsafe {
            crate::lisp::alloc::vectors::adopt_image_vectors(
                self.image.at(start).as_ptr(),
                blocks,
                large,
                limit,
                |vector| {
                    starts[vector.start / 512] |= 1 << (vector.start / 8 % 64);
                    // The kind of a vector a relocation names a word
                    // other than a Lisp object's of; Normal for the rest.
                    let mut kind = VectorTag::Normal;
                    match vector.tag {
                        VectorTag::Closure => closures.push(vector.start as u32),
                        VectorTag::Subr => {
                            subrs.push(vector.start as u32);
                            kind = VectorTag::Subr;
                        }
                        VectorTag::HashTable => {
                            tables.push(vector.start as u32);
                            kind = VectorTag::HashTable;
                        }
                        VectorTag::Obarray => {
                            obarrays.push(vector.start as u32);
                            kind = VectorTag::Obarray;
                        }
                        _ => {}
                    }
                    words.push((vector.lisp as u32, vector.end as u32, kind));
                },
            )
        }
        .map_err(LoadError::Error)?;
        self.vectors = ImageVectors {
            base: self.image.address.as_ptr() as usize,
            start,
            end,
            starts,
            words,
            closures,
            subrs,
            tables,
            obarrays,
        };
        Ok(())
    }

    /// The image's float blocks (`DumpHeader::float_blocks'), at the start
    /// of its cold section, made the heap's blocks where the image holds
    /// them once their place is checked: dump_float's floats, which the
    /// collector never marks and never frees.
    fn adopt_float_blocks(&mut self, header: &DumpHeader) -> Result<(), LoadError> {
        use crate::lisp::alloc::IMAGE_FLOAT_BLOCK_BYTES;
        let start = header.float_blocks.offset as usize;
        let count = header.float_blocks.nr_entries as usize;
        self.floats = ImageFloats {
            base: self.image.address.as_ptr() as usize,
            start,
            count,
        };
        if count == 0 {
            return Ok(());
        }
        let bytes = count.div_ceil(crate::lisp::alloc::FLOATS_PER_BLOCK) * IMAGE_FLOAT_BLOCK_BYTES;
        if !start.is_multiple_of(IMAGE_FLOAT_BLOCK_BYTES)
            || start < header.cold_start as usize
            || start + bytes > self.image.len
        {
            return Err(LoadError::Error(format!(
                "the float blocks at {start} are not in the cold section"
            )));
        }
        // SAFETY: the image is aligned to a block (`IMAGE_ALIGNMENT'), so
        // the blocks from START are, and their bytes, inside the image by
        // the check above, stay for the life of the process; nothing else
        // uses them.
        unsafe {
            crate::lisp::alloc::adopt_image_float_blocks(self.image.at(start).as_ptr(), count)
        }
        .map_err(LoadError::Error)
    }

    /// Phase 3 for the vectors: as for the conses (`relocate_conses'), each
    /// relocation in the vector area applied to the word it names, a Lisp
    /// word of a vector; then each closure's code is checked.
    fn relocate_vectors(&mut self) -> Result<(), LoadError> {
        let words = std::mem::take(&mut self.vectors.words);
        if words.is_empty() {
            return Ok(());
        }
        let (base, start) = (self.vectors.base, self.vectors.start as u32);
        let first = self.relocs.rank_from(0, start);
        let last = self
            .relocs
            .rank_from(first, start + self.vectors.end as u32);
        let entries = self.relocs.entries;
        let mut vector = 0;
        for entry in &entries[first..last] {
            let field = entry_offset(entry);
            let at = field - start;
            while words.get(vector).is_some_and(|&(_, end, _)| end <= at) {
                vector += 1;
            }
            let Some(&(lisp, _, tag)) = words.get(vector).filter(|&&(lisp, _, _)| at >= lisp)
            else {
                return Err(LoadError::Error(format!(
                    "relocation at {field} is not a Lisp word of a vector"
                )));
            };
            let slot = (base + field as usize) as *mut u64;
            // SAFETY: a word of an adopted vector, read where it is.
            let word = unsafe { slot.read() };
            let word = if tag == VectorTag::Normal {
                self.reloc_value(field, entry_code(entry), word)?.word() as u64
            } else {
                let (index, code) = ((at - lisp) as usize / 8, entry_code(entry));
                match tag {
                    VectorTag::Subr => self.subr_word(field, index, code, word)?,
                    VectorTag::HashTable => self.hash_table_word(field, index, code, word)?,
                    _ => self.obarray_word(field, index, code, word)?,
                }
            };
            // SAFETY: a word of an adopted vector a relocation names, which
            // nothing has seen.
            unsafe { slot.write(word) };
        }
        // The next field read seeks its relocation afresh.
        self.reloc_last = u32::MAX;
        for &closure in &self.vectors.closures {
            let Kind::Closure(closure) = self.vectors.vector_at(start + closure)?.kind() else {
                unreachable!("an adopted closure")
            };
            if !closure.is_bytecode() && !matches!(closure.body().kind(), Kind::Cons(_)) {
                return Err(LoadError::Error(format!(
                    "invalid closure code at {}",
                    closure.identity() - base
                )));
            }
        }
        self.vectors.closures = Vec::new();
        Ok(())
    }

    /// The relocated word INDEX of a native subr, counted from its header,
    /// which a relocation of type CODE names at FIELD: one of its Lisp
    /// fields (dump_subr's dump_field_lv), or one of its names, whose word
    /// holds the offset of a C string of the image (RELOC_DUMP_TO_DUMP_PTR_RAW;
    /// `native_subrs' checks it is a name of the image's run of names).
    fn subr_word(
        &mut self,
        field: u32,
        index: usize,
        code: u32,
        word: u64,
    ) -> Result<u64, LoadError> {
        use crate::lisp::alloc::vectors::native_functions::{IMAGE_LISP_WORDS, IMAGE_NAME_WORDS};
        if IMAGE_LISP_WORDS.contains(&index) {
            return Ok(self.reloc_value(field, code, word)?.word() as u64);
        }
        if IMAGE_NAME_WORDS.contains(&index) && code == PTR_RAW && word < self.image.len as u64 {
            return Ok(self.image.address.as_ptr() as u64 + word);
        }
        Err(LoadError::Error(format!(
            "relocation at {field} is not a Lisp field or a name of a native subr"
        )))
    }

    /// The relocated word INDEX of a hash table, counted from its header,
    /// which a relocation of type CODE names at FIELD: its key_and_value,
    /// which holds the offset of its key/value array
    /// (RELOC_DUMP_TO_DUMP_PTR_RAW; `thaw_hash_table' checks the array is
    /// in the hot section, before the blocks).
    fn hash_table_word(
        &self,
        field: u32,
        index: usize,
        code: u32,
        word: u64,
    ) -> Result<u64, LoadError> {
        use crate::lisp::alloc::vectors::hash_tables::KEY_AND_VALUE_WORD;
        if index == KEY_AND_VALUE_WORD && code == PTR_RAW && word < self.image.len as u64 {
            return Ok(self.image.address.as_ptr() as u64 + word);
        }
        Err(LoadError::Error(format!(
            "relocation at {field} is not a hash table's key/value array"
        )))
    }

    /// The relocated word INDEX of a private obarray, counted from its
    /// header, which a relocation of type CODE names at FIELD: its
    /// buckets, which hold the offset of its bucket words
    /// (RELOC_DUMP_TO_DUMP_PTR_RAW; `relocate_obarrays' checks they are in
    /// the hot section, before the blocks).
    fn obarray_word(
        &self,
        field: u32,
        index: usize,
        code: u32,
        word: u64,
    ) -> Result<u64, LoadError> {
        use crate::lisp::types::obarray::BUCKETS_WORD;
        if index == BUCKETS_WORD && code == PTR_RAW && word < self.image.len as u64 {
            return Ok(self.image.address.as_ptr() as u64 + word);
        }
        Err(LoadError::Error(format!(
            "relocation at {field} is not a private obarray's buckets"
        )))
    }

    /// pdumper.c's relocation of each private obarray's buckets, the
    /// words dump_obarray_buckets wrote in the hot section before the
    /// blocks, which its buckets word points at: relocated where they
    /// lie, once every symbol a bucket can name exists, and kept by the
    /// obarray (it allocates new buckets when it grows or is cleared, and
    /// these are never freed, as xfree leaves a block of the dump).
    fn relocate_obarrays(&mut self, header: &DumpHeader) -> Result<(), LoadError> {
        use crate::lisp::types::obarray::Buckets;
        let obarrays = std::mem::take(&mut self.vectors.obarrays);
        for offset in obarrays {
            let Kind::Obarray(obarray) = self
                .vectors
                .vector_at(self.vectors.start as u32 + offset)?
                .kind()
            else {
                unreachable!("an adopted obarray")
            };
            let at = obarray.identity() - self.vectors.base;
            let invalid = || LoadError::Error(format!("invalid private obarray at {at}"));
            let buckets: &crate::lisp::types::obarray::LispObarray = &obarray;
            let start = obarray
                .buckets_address()
                .wrapping_sub(self.image.address.as_ptr() as usize);
            let Some(end) = Some(buckets.size_bits())
                .filter(|&bits| bits <= crate::lisp::types::obarray::MAX_BITS)
                .and_then(|bits| start.checked_add(8 << bits))
                .filter(|&end| {
                    start.is_multiple_of(8)
                        && start >= HEADER_LEN
                        && end <= header.cons_blocks.offset as usize
                })
            else {
                return Err(invalid());
            };
            let (start, end) = (start as u32, end as u32);
            let first = self.relocs.rank_from(0, start);
            let last = self.relocs.rank_from(first, end);
            let entries = self.relocs.entries;
            for entry in &entries[first..last] {
                let field = entry_offset(entry);
                let slot = self.image.at(field as usize).as_ptr().cast::<u64>();
                // SAFETY: a word of the obarray's buckets, inside the image
                // by the check above, read where it is.
                let word = unsafe { slot.read() };
                let value = self.reloc_value(field, entry_code(entry), word)?;
                // SAFETY: as above; nothing has read the buckets.
                unsafe { slot.write(value.word() as u64) };
            }
            self.reloc_last = u32::MAX;
            if !obarray.mapped_buckets_are_valid() {
                return Err(invalid());
            }
        }
        Ok(())
    }

    /// thaw_hash_tables: each table on the dump's list (`hash_list'),
    /// which are the image's hash tables, each once, thawed where it lies,
    /// once every object's fields are relocated, for their keys to be
    /// hashed.
    fn thaw_hash_tables(&mut self, header: &DumpHeader) -> Result<(), LoadError> {
        let tables = self.hash_list_tables(header)?;
        let mut listed = tables
            .iter()
            .map(|table| table.identity())
            .collect::<Vec<_>>();
        listed.sort_unstable();
        let first = self.vectors.base + self.vectors.start;
        if !listed.iter().copied().eq(self
            .vectors
            .tables
            .iter()
            .map(|&table| first + table as usize))
        {
            return Err(LoadError::Error(
                "the hash list is not the image's hash tables".into(),
            ));
        }
        let mut tests = [None; 3];
        for table in tables {
            self.thaw_hash_table(table, header, &mut tests)?;
        }
        Ok(())
    }

    /// fns.c:hash_table_thaw of TABLE, a table of the image as
    /// hash_table_freeze left it: its key/value array, which its
    /// key_and_value points at in the hot section before the blocks
    /// (dump_hash_table_contents), relocated where it lies, then its test
    /// the standard one its frozen_test names (TESTS keeps the three
    /// descriptors) and its arrays made (`HashTableRef::thaw').
    fn thaw_hash_table(
        &mut self,
        table: crate::lisp::types::HashTableRef,
        header: &DumpHeader,
        tests: &mut [Option<&'static crate::lisp::alloc::vectors::hash_tables::HashTableTest>; 3],
    ) -> Result<(), LoadError> {
        use crate::lisp::eval::RuntimeHashTest;
        let invalid = |what: &str| {
            LoadError::Error(format!(
                "invalid frozen hash table at {}: {what}",
                table.identity() - self.vectors.base
            ))
        };
        let (index, test) = match u64::from(table.frozen_test()) {
            HASH_TEST_EQ => (0, RuntimeHashTest::Eq),
            HASH_TEST_EQL => (1, RuntimeHashTest::Eql),
            HASH_TEST_EQUAL => (2, RuntimeHashTest::Equal),
            _ => return Err(invalid("its frozen test")),
        };
        let count = table.count();
        if count > 0 {
            let start = table
                .key_and_value_address()
                .wrapping_sub(self.image.address.as_ptr() as usize);
            let Some(end) = count
                .checked_mul(16)
                .and_then(|bytes| start.checked_add(bytes))
                .filter(|&end| {
                    start.is_multiple_of(8)
                        && start >= HEADER_LEN
                        && end <= header.cons_blocks.offset as usize
                })
            else {
                return Err(invalid("its key/value array is not in the hot section"));
            };
            let (start, end) = (start as u32, end as u32);
            let first = self.relocs.rank_from(0, start);
            let last = self.relocs.rank_from(first, end);
            let entries = self.relocs.entries;
            for entry in &entries[first..last] {
                let field = entry_offset(entry);
                let slot = self.image.at(field as usize).as_ptr().cast::<u64>();
                // SAFETY: a word of the table's key/value array, inside the
                // image by the check above, read where it is.
                let word = unsafe { slot.read() };
                let value = self.reloc_value(field, entry_code(entry), word)?;
                // SAFETY: as above; nothing has read the array.
                unsafe { slot.write(value.word() as u64) };
            }
            self.reloc_last = u32::MAX;
        }
        let descriptor = *tests[index].get_or_insert_with(|| {
            crate::lisp::alloc::vectors::hash_tables::standard_descriptor(test)
        });
        let interp = &*self.interp;
        table.thaw(descriptor, |key| {
            crate::lisp::primitives::standard_hash_code(interp, test, &key)
        });
        Ok(())
    }

    /// pdumper.c's RELOC_NATIVE_COMP_UNIT relocations (LATE_RELOCS), once
    /// the units' words are relocated: each names one of the image's
    /// native compilation units, mapped where the image holds it, which
    /// the late phase reopens there (dump_do_dump_relocation's `comp_u =
    /// dump_ptr (dump_base, reloc_offset)'), the words comp.h does not
    /// dump zero as dump_native_comp_unit wrote them.  A unit no
    /// relocation names keeps its NULL handle, which RELOC_NATIVE_SUBR
    /// refuses for each of its subrs.
    fn native_units(&self) -> Result<Vec<crate::lisp::types::NativeUnitRef>, LoadError> {
        use crate::lisp::alloc::vectors::native_units::UNDUMPED_WORDS;
        let relocs = &self.late_relocs;
        let mut units = Vec::with_capacity(relocs.len());
        for index in 0..relocs.len() {
            let offset = relocs.offset(index);
            let unit = self
                .vectors
                .vector_checked(offset)
                .filter(|_| relocs.code(index) == RelocType::NativeCompUnit as u32)
                .and_then(|value| match value.kind() {
                    Kind::NativeCompUnit(unit) => Some(unit),
                    _ => None,
                })
                .filter(|unit| {
                    let header = unit.identity() as *const u64;
                    // SAFETY: the words of an adopted unit, inside it.
                    UNDUMPED_WORDS
                        .into_iter()
                        .all(|word| unsafe { header.add(word).read() } == 0)
                })
                .ok_or_else(|| {
                    LoadError::Error(format!(
                        "invalid native compilation unit at late relocation {offset}"
                    ))
                })?;
            units.push(unit);
        }
        Ok(units)
    }

    /// pdumper.c's RELOC_NATIVE_SUBR relocations (VERY_LATE_RELOCS), once
    /// the subrs' words are relocated: each names one of the image's
    /// native subrs, mapped where the image holds them, and every subr is
    /// named by one, whose function the relocation resolves after the
    /// units are loaded.  Each name word of each subr points at the start
    /// of a name of the image's run of names (`DumpHeader::native_names'),
    /// which is checked once to be UTF-8 ending in a NUL inside the image:
    /// every name is then a nonempty C string and a Rust string.
    fn native_subrs(
        &self,
        header: &DumpHeader,
    ) -> Result<Vec<crate::lisp::native_comp::DumpedNativeFunction>, LoadError> {
        use crate::lisp::alloc::vectors::native_functions::IMAGE_NAME_WORDS;
        let invalid = |what: &str| LoadError::Error(format!("invalid native subr image: {what}"));
        let start = header.native_names.offset as usize;
        let names = start
            .checked_add(header.native_names.nr_entries as usize)
            .and_then(|end| self.image.bytes().get(start..end))
            .filter(|names| {
                names.is_empty()
                    || names.last() == Some(&0)
                        && (names.is_ascii() || std::str::from_utf8(names).is_ok())
            })
            .ok_or_else(|| invalid("its names are not C strings of the image"))?;
        let first_name = names.as_ptr() as usize;
        let named = |address: u64| {
            let at = (address as usize).wrapping_sub(first_name);
            at < names.len() && names[at] != 0 && (at == 0 || names[at - 1] == 0)
        };
        let relocs = &self.very_late_relocs;
        if relocs.len() != self.vectors.subrs.len() {
            return Err(invalid("a native subr has no very late relocation"));
        }
        let mut functions = Vec::with_capacity(relocs.len());
        for (index, &subr) in self.vectors.subrs.iter().enumerate() {
            let offset = self.vectors.start as u32 + subr;
            if relocs.offset(index) != offset || relocs.code(index) != RelocType::NativeSubr as u32
            {
                return Err(invalid("a native subr has no very late relocation"));
            }
            let Kind::NativeFunction(function) = self.vectors.vector_at(offset)?.kind() else {
                return Err(invalid("a very late relocation names no native subr"));
            };
            let header = function.identity() as *const u64;
            // SAFETY: the name words of an adopted subr, inside it.
            if !IMAGE_NAME_WORDS
                .into_iter()
                .all(|word| named(unsafe { header.add(word).read() }))
            {
                return Err(invalid("a name is not one of the image's names"));
            }
            functions.push(crate::lisp::native_comp::DumpedNativeFunction { function });
        }
        Ok(functions)
    }

    /// The image's symbol blocks (`DumpHeader::symbol_blocks'), made the
    /// heap's image blocks where the image holds them once their place in
    /// the hot section is checked, and each of their symbols whose header
    /// says SYMBOL_INTERNED_IN_INITIAL_OBARRAY filed in the initial
    /// obarray, as pdumper.c's dumped obarray holds its symbols (an
    /// uninterned symbol is in no obarray, and a private obarray's chains
    /// run through its symbols' `next' words): each cell's name (its word
    /// at 8, a string of the string blocks) is relocated first, its other
    /// words once every object they can name exists (`relocate_symbols').
    /// The obarray is the dumped one: a builtin
    /// symbol another is filed under the name of was not in the dumping
    /// process's obarray (Funintern leaves a lispsym symbol where it is),
    /// and is uninterned; a name another symbol already has is an image
    /// this executable did not write.
    fn adopt_symbol_blocks(&mut self, header: &DumpHeader) -> Result<(), LoadError> {
        let start = header.symbol_blocks.offset as usize;
        let count = header.symbol_blocks.nr_entries as usize;
        self.symbols = ImageSymbols {
            base: self.image.address.as_ptr() as usize,
            start,
            count,
            end: count * crate::lisp::alloc::SYMBOL_CELL_BYTES,
        };
        if count == 0 {
            return Ok(());
        }
        let bytes = crate::lisp::alloc::image_symbol_bytes(count);
        if !start.is_multiple_of(64)
            || start < HEADER_LEN
            || start + bytes > header.discardable_start as usize
            || start + bytes > self.image.len
        {
            return Err(LoadError::Error(format!(
                "the symbol blocks at {start} are not in the hot section"
            )));
        }
        let (first_field, last_field) = (start as u32, (start + self.symbols.end) as u32);
        let first = self.relocs.rank_from(0, first_field);
        let last = self.relocs.rank_from(first, last_field);
        let mut names = 0;
        for index in first..last {
            let entry = &self.relocs.entries[index];
            let (slot, word) = self.symbols.field(entry_offset(entry))?;
            let code = entry_code(entry);
            // SAFETY: a word of a cell of the blocks, inside the image.
            let value = unsafe { slot.read() };
            if word == SYMBOL_CELL_NAME {
                {
                    let name = match code {
                        STRING_LV => self.strings.string_at(value as u32)?,
                        _ => {
                            return Err(LoadError::Error(format!(
                                "symbol name at {} is not a string of the blocks",
                                entry_offset(entry)
                            )));
                        }
                    };
                    // SAFETY: as above.
                    unsafe { slot.write(name.word() as u64) };
                    names += 1;
                }
            }
        }
        if names != count {
            return Err(LoadError::Error("a mapped symbol lacks its name".into()));
        }
        // SAFETY: the blocks are inside the image by the check above, the
        // image is aligned to a block and stays for the life of the
        // process; the dumper wrote the cells' layout and their names are
        // relocated.
        unsafe {
            crate::lisp::alloc::adopt_image_symbol_blocks(self.image.at(start).as_ptr(), count)
        };
        for index in 0..count {
            let symbol = self
                .symbols
                .symbol(start + crate::lisp::alloc::image_symbol_offset(index));
            if symbol.cell().interned() != crate::lisp::alloc::SymbolInterned::InInitialObarray {
                continue;
            }
            let filed = SymbolName::file_image(symbol).or_else(|existing| {
                if !existing.cell().is_builtin() {
                    return Err(existing);
                }
                self.interp
                    .unintern_standard_symbol(existing.lisp_name(), Some(existing));
                SymbolName::file_image(symbol)
            });
            if let Err(existing) = filed {
                return Err(LoadError::Error(format!(
                    "image symbol `{}' is already a symbol of this process",
                    existing.name_text()
                )));
            }
        }
        self.reloc_last = u32::MAX;
        Ok(())
    }

    /// The mapped symbols' function, plist, value and next words:
    /// pdumper.c's relocation of the dump where it is mapped, each
    /// relocation in the symbol blocks that `adopt_symbol_blocks' left
    /// applied to the word it names, in order.
    fn relocate_symbols(&mut self) -> Result<(), LoadError> {
        if self.symbols.count == 0 {
            return Ok(());
        }
        let first_field = self.symbols.start as u32;
        let last_field = (self.symbols.start + self.symbols.end) as u32;
        let first = self.relocs.rank_from(0, first_field);
        let last = self.relocs.rank_from(first, last_field);
        let entries = self.relocs.entries;
        for entry in &entries[first..last] {
            let field = entry_offset(entry);
            let (slot, word) = self.symbols.field(field)?;
            if !(SYMBOL_CELL_VALUE..=SYMBOL_CELL_PLIST).contains(&word) {
                if word == SYMBOL_CELL_NEXT {
                    self.relocate_next_symbol(field, entry_code(entry), slot)?;
                }
                continue;
            }
            // SAFETY: a word of an adopted cell, read where it is.
            let value = unsafe { slot.read() };
            let code = entry_code(entry);
            let relocated = if matches!(code, PTR_RAW | EMACS_PTR_RAW | OBJECT_PTR_RAW)
                && word == SYMBOL_CELL_VALUE
            {
                // SAFETY: the cell's header word, before its value word.
                let header = unsafe { slot.sub(SYMBOL_CELL_VALUE / 8).read() };
                if code == EMACS_PTR_RAW && crate::lisp::alloc::image_header_forwards(header) {
                    self.mapped_forward(field, header, value)?
                } else {
                    // val.alias, which dump_symbol writes with
                    // dump_field_lv_rawptr: the target's cell.
                    self.symbol_ptr_target(field, code, value)?.identity_ptr() as u64
                }
            } else {
                self.reloc_value(field, code, value)?.word() as u64
            };
            // SAFETY: a word of an adopted cell, which nothing has read.
            unsafe { slot.write(relocated) };
        }
        self.reloc_last = u32::MAX;
        Ok(())
    }

    /// A mapped symbol's val.fwd, at FIELD of the cell whose header word is
    /// HEADER: the place of this process its image word WORD names, which
    /// the header's forward kind must fit (a variable of its kind, or
    /// current_kboard for a kboard variable), as a pointer.
    #[cold]
    fn mapped_forward(&self, field: u32, header: u64, word: u64) -> Result<u64, LoadError> {
        use crate::lisp::eval::CPlace;
        let fits = |place: &CPlace| match place {
            CPlace::Variable(fwd) => {
                crate::lisp::alloc::image_header_forwards_to(header, Some(*fwd))
            }
            CPlace::CurrentKboard(_) => crate::lisp::alloc::image_header_forwards_to(header, None),
        };
        let place = self.interp.c_place_at(word).filter(fits).ok_or_else(|| {
            LoadError::Error(format!(
                "the forward at {field} names no C variable of its kind"
            ))
        })?;
        use crate::lisp::alloc::LispFwd;
        Ok(match place {
            CPlace::Variable(LispFwd::Counter(counter)) => std::ptr::from_ref(counter) as u64,
            CPlace::Variable(LispFwd::StaticBool(flag)) => std::ptr::from_ref(flag) as u64,
            CPlace::Variable(LispFwd::Int(cell)) => cell.as_ptr() as u64,
            CPlace::Variable(LispFwd::Obj(cell)) => cell.as_ptr() as u64,
            CPlace::Variable(LispFwd::Bool(cell)) => cell.as_ptr() as u64,
            CPlace::CurrentKboard(cell) => cell.as_ptr() as u64,
        })
    }

    /// A mapped symbol's next word, at FIELD in SLOT, which a relocation
    /// of type CODE names: a private obarray's chain, which dump_symbol
    /// writes with dump_field_lv_rawptr, made the next symbol's cell.
    #[cold]
    fn relocate_next_symbol(
        &mut self,
        field: u32,
        code: u32,
        slot: *mut u64,
    ) -> Result<(), LoadError> {
        if !matches!(code, PTR_RAW | EMACS_PTR_RAW | OBJECT_PTR_RAW) {
            return Err(LoadError::Error(format!(
                "the next symbol at {field} is not a raw pointer"
            )));
        }
        // SAFETY: a word of an adopted cell, read where it is.
        let value = unsafe { slot.read() };
        let next = self.symbol_ptr_target(field, code, value)?;
        // SAFETY: as above; nothing has read it.
        unsafe { slot.write(next.identity_ptr() as u64) };
        Ok(())
    }

    /// The symbol a raw pointer of the dump at FIELD points at, by its
    /// relocation CODE and WORD: a lispsym entry, any of them, by its
    /// offset from lispsym (RELOC_DUMP_TO_EMACS_PTR_RAW), a cell of the
    /// symbol blocks by its offset, or a symbol the loader made by its
    /// number; an error for a word that names no symbol.  An alias's
    /// target (`relocate_symbols', `relocate_copied_word') and the next
    /// symbol of a chain (`relocate_next_symbol') are read by it.  Out
    /// of line: inlined into `relocate_symbols', whose loop runs once a
    /// relocation of a mapped symbol's word, it made two of that loop's
    /// paths an instruction longer (20,433 instructions of a start).
    #[inline(never)]
    fn symbol_ptr_target(
        &mut self,
        field: u32,
        code: u32,
        word: u64,
    ) -> Result<SymbolName, LoadError> {
        let symbol = match code {
            EMACS_PTR_RAW if crate::lisp::alloc::lispsym_word_p(word as usize) => {
                // SAFETY: the cell at WORD bytes from lispsym, whose
                // symbol's word WORD is (lisp.h's make_lisp_symbol).
                unsafe { Value::from_word(word as usize) }.tagged_symbol()
            }
            PTR_RAW => self.symbols.symbol_at(word as u32)?.tagged_symbol(),
            OBJECT_PTR_RAW => usize::try_from(word)
                .ok()
                .and_then(|number| self.object(number))
                .and_then(Value::tagged_symbol),
            _ => None,
        };
        symbol.ok_or_else(|| {
            LoadError::Error(format!(
                "the symbol pointer at {field} points at no symbol ({code}, {word})"
            ))
        })
    }

    /// Phase 3 for the conses: pdumper.c's relocation of the dump where it
    /// is mapped, each relocation in the cons blocks applied to the word it
    /// names, in order; the other words are the heap's as the dumper wrote
    /// them.  Out of line: inlined into `load', its loop took an
    /// instruction more on each of about 270,000 relocations.
    #[inline(never)]
    fn relocate_conses(&mut self) -> Result<(), LoadError> {
        if self.conses.count == 0 {
            return Ok(());
        }
        let (start, end) = self.conses.cells();
        let first = self.relocs.rank_from(0, start);
        let last = self.relocs.rank_from(first, end);
        let entries = self.relocs.entries;
        for entry in &entries[first..last] {
            let field = entry_offset(entry);
            let slot = self.conses.field(field)?;
            // SAFETY: a word of an adopted cell, read where it is.
            let word = unsafe { slot.cast::<u64>().read() };
            let value = self.reloc_value(field, entry_code(entry), word)?;
            // SAFETY: a word of an adopted cell, which nothing has seen.
            unsafe { slot.write(value) };
        }
        // The next field read seeks its relocation afresh.
        self.reloc_last = u32::MAX;
        Ok(())
    }

    /// The values of the N consecutive fields from START: the relocations
    /// walked alongside the words, as pdumper.c applies its sorted
    /// relocations in order.
    #[inline(always)]
    fn field_array<const N: usize>(&mut self, start: u32) -> Result<[Value; N], LoadError> {
        let mut out = [Value::Nil; N];
        self.read_fields(start, &mut out)?;
        Ok(out)
    }

    #[inline(always)]
    fn read_fields(&mut self, start: u32, out: &mut [Value]) -> Result<(), LoadError> {
        if out.is_empty() {
            return Ok(());
        }
        let words = (start as usize)
            .checked_add(out.len() * 8)
            .and_then(|end| self.reader.bytes.get(start as usize..end))
            .ok_or_else(|| LoadError::Error(format!("fields at {start} are outside the image")))?;
        let (mut cursor, mut next) = if start > self.reloc_last && start <= self.reloc_next {
            (self.reloc_cursor, self.reloc_next)
        } else {
            let cursor = self.reloc_position(start);
            (cursor, self.relocs.offset_or_end(cursor))
        };
        let mut field = start;
        for (slot, word) in out.iter_mut().zip(words.as_chunks::<8>().0) {
            let word = u64::from_le_bytes(*word);
            *slot = if field == next {
                let entry = &self.relocs.entries[cursor];
                cursor += 1;
                next = self.relocs.offset_or_end(cursor);
                self.reloc_value(field, entry_code(entry), word)?
            } else {
                immediate_value(word)?
            };
            field += 8;
        }
        self.reloc_cursor = cursor;
        self.reloc_last = field - 8;
        self.reloc_next = next;
        Ok(())
    }

    /// The Lisp value a record field holds: the relocation says which
    /// object the word names, or the word is immediate. All container
    /// identities were installed before relocation, including closures.
    #[inline]
    fn value_at(&mut self, field_offset: u32) -> Result<Value, LoadError> {
        let word = self.reader.word(field_offset)?;
        let Some(reloc) = self.reloc_entry(field_offset) else {
            return immediate_value(word);
        };
        self.reloc_value(field_offset, self.relocs.code(reloc), word)
    }

    /// The value of the word WORD at FIELD that a relocation of type CODE
    /// names: pdumper.c's RELOC_DUMP_TO_DUMP_LV, a cons, a string, a symbol
    /// or a vectorlike of the blocks where the image is mapped, at the
    /// offset the word holds; an object the loader made, by the number
    /// the word holds; or what another relocation makes.
    #[inline(always)]
    fn reloc_value(&mut self, field: u32, code: u32, word: u64) -> Result<Value, LoadError> {
        if let Some(value) = self.mapped_value(code, word) {
            return Ok(value);
        }
        self.reloc_value_slow(field, code, word)
    }

    /// reloc_value's common case, pdumper.c's dump_make_lv_from_reloc: the
    /// object a RELOC_DUMP_TO_DUMP_LV names, a cell of the blocks or an
    /// object made, None for another relocation or a word naming nothing.
    #[inline(always)]
    fn mapped_value(&self, code: u32, word: u64) -> Option<Value> {
        match code {
            CONS_LV => self.conses.cons_checked(word as u32),
            STRING_LV => self.strings.string_checked(word as u32),
            SYMBOL_LV => self.symbols.symbol_checked(word as u32),
            VECTORLIKE_LV => self.vectors.vector_checked(word as u32),
            OBJECT_LV => self.object(usize::try_from(word).ok()?),
            _ => None,
        }
    }

    /// reloc_value of the relocations `mapped_value' leaves: the other
    /// types, among them a float's (the image's few floats keep their
    /// type out of the relocation passes' own test), and the errors.
    #[cold]
    #[inline(never)]
    fn reloc_value_slow(&mut self, field: u32, code: u32, word: u64) -> Result<Value, LoadError> {
        match code {
            CONS_LV => self.conses.cons_at(word as u32),
            STRING_LV => self.strings.string_at(word as u32),
            SYMBOL_LV => self.symbols.symbol_at(word as u32),
            VECTORLIKE_LV => self.vectors.vector_at(word as u32),
            FLOAT_LV => self.floats.float_at(word as u32),
            OBJECT_LV => match usize::try_from(word)
                .ok()
                .and_then(|number| self.object(number))
            {
                Some(value) => Ok(value),
                None => Err(LoadError::Error(format!(
                    "field at {field} names no object ({word})"
                ))),
            },
            _ => self.relocated_value(field, code, word),
        }
    }

    /// value_at for the relocations other than one naming an object of
    /// the dump.
    #[cold]
    fn relocated_value(
        &mut self,
        field_offset: u32,
        code: u32,
        word: u64,
    ) -> Result<Value, LoadError> {
        match RelocType::from_u32(code) {
            Some(RelocType::DumpToEmacsSubr) => {
                self.emacs_image_object(word as u32, DumpType::Subr)
            }
            Some(RelocType::DumpToEmacsMainThread) => {
                self.emacs_image_object(word as u32, DumpType::MainThread)
            }
            Some(other) => Err(LoadError::Error(format!(
                "field at {field_offset} has a non-object relocation {other:?}"
            ))),
            None => Err(LoadError::Error(format!(
                "unknown relocation {code} at {field_offset}"
            ))),
        }
    }

    /// An object of the Emacs image, reached through its copied record in
    /// the discardable section (pdumper.c relocates such a word to the
    /// Emacs address; the copied record is what names it here).
    fn emacs_image_object(&mut self, offset: u32, kind: DumpType) -> Result<Value, LoadError> {
        match kind {
            DumpType::Subr => {
                if let Some(&subr) = self.subrs.get(&offset) {
                    return Ok(Value::BuiltinFunc(subr));
                }
                let name = self.value_at(offset)?;
                let subr = match name.kind() {
                    Kind::StringObject(state) => std::str::from_utf8(state.borrow().bytes())
                        .ok()
                        .and_then(crate::lisp::native_comp::abi::find_builtin),
                    Kind::Integer(index) => usize::try_from(index).ok().and_then(|index| {
                        crate::lisp::native_comp::abi::C_VARIABLE_WATCHERS
                            .get(index)
                            .map(crate::lisp::types::BuiltinRef::from_subr)
                    }),
                    _ => None,
                }
                .ok_or_else(|| {
                    LoadError::Error(format!("subr record at {offset} names no subr"))
                })?;
                self.subrs.insert(offset, subr);
                Ok(Value::BuiltinFunc(subr))
            }
            DumpType::MainThread => Ok(self.interp.main_thread().value()),
            other => Err(LoadError::Error(format!(
                "{other:?} is not an Emacs-image object kind"
            ))),
        }
    }

    /// The symbol of a dumped record, by its name and its `interned'
    /// field.  NAME is the record's name string, itself an object of the
    /// image, which the symbol keeps, as pdumper.c's symbol points at that
    /// string: an uninterned symbol is Fmake_symbol's of it, a private
    /// obarray's (SYMBOL_INTERNED) a new one its obarray's buckets, loaded
    /// with the record, hold, and an initial obarray's the symbol Fintern
    /// of the name finds or files.
    fn symbol_of_record(&mut self, flags: u64, name: Value) -> Result<SymbolName, LoadError> {
        let interned = (flags >> SYMBOL_INTERNED_SHIFT) & 3;
        if !matches!(name.kind(), Kind::StringObject(_)) {
            return Err(LoadError::Error("symbol name is not a string".into()));
        }
        Ok(match interned {
            SYMBOL_UNINTERNED => SymbolName::make_symbol(name),
            SYMBOL_INTERNED => SymbolName::make_private(name),
            _ => SymbolName::intern_name(name),
        })
    }

    /// One of the singleton empty strings: the process's own, as each
    /// image object is its identity.
    fn load_empty_string(&mut self, offset: u32) -> Result<Value, LoadError> {
        let [size, size_byte, intervals, _] = self.reader.words(offset)?;
        let multibyte = size_byte != u64::MAX;
        if size != 0 || multibyte && size_byte != 0 || intervals != 0 {
            return Err(LoadError::Error("nonempty static empty string".into()));
        }
        StringObjectRef::from_storage_kind(
            &[],
            0,
            multibyte,
            crate::lisp::alloc::StringAllocation::Ordinary,
        )
        .map(Value::StringObject)
        .map_err(|error| LoadError::Error(error.to_string()))
    }

    /// A bignum record after its fixup: sign/limb count and the cold limbs.
    fn load_bignum(&mut self, offset: u32) -> Result<Value, LoadError> {
        let sign_limbs = self.reader.word(offset)? as i64;
        let data = self.reader.word(offset + 8)? as u32;
        let nlimbs = sign_limbs.unsigned_abs() as u32;
        let mut limbs = Vec::with_capacity(nlimbs as usize);
        for index in 0..nlimbs {
            limbs.push(self.reader.word(data + 8 * index)?);
        }
        let magnitude = num_bigint::BigUint::from_slice(
            &limbs
                .iter()
                .flat_map(|limb| [*limb as u32, (*limb >> 32) as u32])
                .collect::<Vec<_>>(),
        );
        let sign = if sign_limbs < 0 {
            num_bigint::Sign::Minus
        } else if num_traits::Zero::is_zero(&magnitude) {
            num_bigint::Sign::NoSign
        } else {
            num_bigint::Sign::Plus
        };
        let integer = num_bigint::BigInt::from_biguint(sign, magnitude);
        Ok(match i64::try_from(&integer) {
            Ok(value) if fixnum_word(value).is_none() => Value::Integer(value),
            _ => Value::big_integer(integer),
        })
    }

    /// An intervals record: the count and the text's end, then each
    /// interval's start and plist.
    fn load_text_properties(
        &mut self,
        offset: u32,
    ) -> Result<crate::intervals::Intervals, LoadError> {
        let count = self.reader.word(offset)? as usize;
        let end = self.reader.word(offset + 8)? as usize;
        let mut at = offset + 16;
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            let start = self.reader.word(at)? as usize;
            let plist = self.value_at(at + 8)?;
            at += 16;
            if items
                .last()
                .is_some_and(|last: &crate::intervals::Interval| last.start >= start)
                || start >= end
            {
                return Err(LoadError::Error("intervals out of order".into()));
            }
            items.push(crate::intervals::Interval { start, plist });
        }
        if items.is_empty() {
            return Err(LoadError::Error("an intervals record with none".into()));
        }
        Ok(crate::intervals::Intervals::from_items(items, end))
    }

    /// A buffer record: the fields `dump_buffer' wrote, the text from the
    /// cold section, the property spans, the local bindings and the syntax
    /// and case tables; the buffer is installed with its id, and returned
    /// with its marker chain and the buffer its base_buffer word names.
    fn load_buffer(
        &mut self,
        offset: u32,
        number: usize,
        id: u64,
    ) -> Result<
        (
            crate::lisp::types::BufferRef,
            Vec<crate::lisp::types::MarkerRef>,
            Option<crate::lisp::types::BufferRef>,
        ),
        LoadError,
    > {
        let word = |loader: &Self, index: u32| loader.reader.word(offset + 8 * index);
        let flags = word(self, BUFFER_FLAGS)?;
        let multibyte = flags & BUFFER_FLAG_MULTIBYTE != 0;
        // BVAR (b, name): the string object itself.
        let name = self.value_at(offset + 8 * BUFFER_NAME)?;
        if !matches!(name.kind(), Kind::StringObject(_)) {
            return Err(LoadError::Error("buffer name is not a string".into()));
        }
        let file = self.value_at(offset + 8 * BUFFER_FILE)?;
        let file_truename = self.value_at(offset + 8 * BUFFER_FILE_TRUENAME)?;
        let size = word(self, BUFFER_Z)? as usize;
        let (text, extended_chars) = self.cold_text_at(
            word(self, BUFFER_TEXT)? as u32,
            word(self, BUFFER_Z_BYTE)? as usize,
            multibyte,
        )?;
        if text.chars().count() != size {
            return Err(LoadError::Error(format!(
                "buffer {id} decodes to {} characters, record says {size}",
                text.chars().count()
            )));
        }
        let position = |word: u64| (word != NO_POSITION).then_some(word as usize);
        let stamp = if flags & BUFFER_FLAG_HAS_MODTIME != 0 {
            let secs = word(self, BUFFER_MODTIME_SECS).unwrap_or(0) as i64;
            let nanos = word(self, BUFFER_MODTIME_NANOS).unwrap_or(0) as u32;
            let duration = std::time::Duration::new(secs.unsigned_abs(), nanos);
            crate::buffer::ModtimeStamp::Time(if secs < 0 {
                std::time::UNIX_EPOCH - duration
            } else {
                std::time::UNIX_EPOCH + duration
            })
        } else if flags & BUFFER_FLAG_NONEXISTENT_MODTIME != 0 {
            crate::buffer::ModtimeStamp::Nonexistent
        } else {
            crate::buffer::ModtimeStamp::Unknown
        };
        let visited_file_modtime = crate::buffer::VisitedModtime {
            stamp,
            size: word(self, BUFFER_MODTIME_SIZE).map_or(-1, |size| size as i64),
        };
        let base = match (self.value_at(offset + 8 * BUFFER_BASE)?).kind() {
            Kind::Buffer(base) => Some(base),
            Kind::Nil => None,
            other => {
                return Err(LoadError::Error(format!(
                    "buffer {id}'s base is not a buffer: {other:?}"
                )));
            }
        };
        let intervals = word(self, BUFFER_INTERVALS)? as u32;
        let intervals = if intervals == 0 {
            None
        } else {
            Some(self.load_text_properties(intervals)?)
        };
        let mark_marker = match (self.value_at(offset + 8 * BUFFER_MARK_MARKER)?).kind() {
            Kind::Marker(marker) => Some(marker),
            Kind::Nil => None,
            other => {
                return Err(LoadError::Error(format!(
                    "buffer {id}'s mark is not a marker: {other:?}"
                )));
            }
        };
        let syntax_table = self.optional_char_table_at(offset + 8 * BUFFER_SYNTAX_TABLE)?;
        let category_table = self.optional_char_table_at(offset + 8 * BUFFER_CATEGORY_TABLE)?;
        let case_tables = match (
            self.optional_char_table_at(offset + 8 * BUFFER_CASE_TABLE)?,
            self.optional_char_table_at(offset + 8 * BUFFER_UPCASE_TABLE)?,
            self.optional_char_table_at(offset + 8 * BUFFER_CASE_CANON_TABLE)?,
            self.optional_char_table_at(offset + 8 * BUFFER_CASE_EQV_TABLE)?,
        ) {
            (Some(down), Some(up), Some(canon), Some(eqv)) => {
                Some(crate::lisp::eval::coding::CaseTables {
                    down,
                    up,
                    canon,
                    eqv,
                })
            }
            (None, None, None, None) => None,
            _ => {
                return Err(LoadError::Error(format!(
                    "buffer {id}'s case tables are incomplete"
                )));
            }
        };
        let mut at = offset + 8 * BUFFER_VARIABLE_PART;
        let nlocals = self.reader.word(at)? as usize;
        at += 8;
        let mut locals = Vec::with_capacity(nlocals);
        for _ in 0..nlocals {
            let symbol = symbol_of(self.value_at(at)?, "buffer-local variable")?;
            let value = self.value_at(at + 8)?;
            locals.push((symbol, value));
            at += 16;
        }
        let nmarkers = self.reader.word(at)? as usize;
        at += 8;
        let mut marker_chain = Vec::with_capacity(nmarkers);
        for _ in 0..nmarkers {
            let Kind::Marker(marker) = self.value_at(at)?.kind() else {
                return Err(LoadError::Error(format!(
                    "buffer {id}'s marker chain holds a non-marker"
                )));
            };
            marker_chain.push(marker);
            at += 8;
        }
        let buffer = crate::buffer::Buffer::from_image_parts(crate::buffer::BufferImage {
            name,
            text,
            pt: word(self, BUFFER_PT)? as usize,
            mark: position(word(self, BUFFER_MARK)?),
            mark_active: self.value_at(offset + 8 * BUFFER_MARK_ACTIVE)?,
            modiff: word(self, BUFFER_MODIFF)? as i64,
            chars_modiff: word(self, BUFFER_CHARS_MODIFF)? as i64,
            save_modiff: word(self, BUFFER_SAVE_MODIFF)? as i64,
            autosave_modiff: word(self, BUFFER_AUTOSAVE_MODIFF)? as i64,
            begv: word(self, BUFFER_BEGV)? as usize,
            zv: word(self, BUFFER_ZV)? as usize,
            file,
            file_truename,
            visited_file_modtime,
            undo_list: self.value_at(offset + 8 * BUFFER_UNDO_LIST)?,
            keymap: self.value_at(offset + 8 * BUFFER_KEYMAP)?,
            intervals,
            extended_chars: extended_chars
                .into_iter()
                .map(|(position, code)| (position + 1, code))
                .collect(),
            inhibit_hooks: flags & BUFFER_FLAG_INHIBIT_HOOKS != 0,
            text_conversion_style: self.value_at(offset + 8 * BUFFER_TEXT_CONVERSION_STYLE)?,
            text_conversion_style_is_local: flags & BUFFER_FLAG_LOCAL_TEXT_CONVERSION_STYLE != 0,
            multibyte,
        })
        .map_err(|error| {
            let error = crate::buffer::BufferError::from(error);
            LoadError::Error(format!("buffer {id}'s text: {error}"))
        })?;
        let Kind::Buffer(object) = self.objects[number].kind() else {
            return Err(LoadError::Error(
                "buffer relocation has the wrong object kind".into(),
            ));
        };
        object.detach_markers();
        *object.borrow_mut() = buffer;
        object.adopt_text();
        object.borrow_mut().install_mark_object(object, mark_marker);
        self.interp.install_buffer(object);
        if let Some(base) = base {
            self.interp.take_base_undo_list(id, base.id);
        }
        self.interp.install_buffer_local_cells(id, locals);
        if let Some(table) = syntax_table {
            self.interp.install_buffer_syntax_table(id, table);
        }
        if let Some(table) = category_table {
            self.interp.install_buffer_category_table(id, table);
        }
        if let Some(tables) = case_tables {
            self.interp.install_buffer_case_tables(id, tables);
        }
        Ok((object, marker_chain, base))
    }

    /// Relocate a marker into the object allocated before graph restoration.
    fn load_marker(
        &mut self,
        offset: u32,
        marker: crate::lisp::types::MarkerRef,
    ) -> Result<(), LoadError> {
        let charpos = self.reader.word(offset + 8)? as usize;
        let bytepos = self.reader.word(offset + 16)? as usize;
        marker.set_insertion_type(self.reader.word(offset + 24)? != 0);
        match self.value_at(offset)?.kind() {
            Kind::Buffer(buffer) => {
                if charpos == 0 || charpos > buffer.borrow().size_total() + 1 {
                    return Err(LoadError::Error(
                        "marker position is outside its buffer".into(),
                    ));
                }
                marker.attach(buffer, charpos, bytepos);
            }
            Kind::Nil => marker.set_positions(charpos, bytepos),
            _ => return Err(LoadError::Error("marker buffer is not a buffer".into())),
        }
        Ok(())
    }

    /// Relocate fields after all overlay identities exist, preserving cycles
    /// and shared plists without allocating a temporary object or identity ID.
    fn load_overlay(
        &mut self,
        offset: u32,
        overlay: crate::overlay::OverlayRef,
    ) -> Result<(), LoadError> {
        let beg = self.reader.word(offset + 8)? as isize;
        let end = self.reader.word(offset + 16)? as isize;
        overlay.restore_bounds(beg, end);
        overlay.set_plist(self.value_at(offset + 32)?);
        match self.value_at(offset + 24)?.kind() {
            Kind::Nil => {}
            Kind::Buffer(buffer) if 0 < beg && beg <= end => {
                overlay.move_to(buffer, beg as usize, end as usize)
            }
            _ => return Err(LoadError::Error("invalid overlay buffer or bounds".into())),
        }
        Ok(())
    }

    /// A cold text run: NBYTES of GNU's internal representation at DATA.
    fn cold_text_at(
        &mut self,
        data: u32,
        nbytes: usize,
        multibyte: bool,
    ) -> Result<(String, Vec<(usize, u32)>), LoadError> {
        let bytes = self
            .reader
            .bytes
            .get(data as usize..data as usize + nbytes)
            .ok_or_else(|| LoadError::Error(format!("text at {data} is outside the image")))?;
        decode_internal_bytes(bytes, multibyte)
    }

    /// A field that is a char-table or nil.
    fn optional_char_table_at(&mut self, field: u32) -> Result<Option<CharTableRef>, LoadError> {
        match (self.value_at(field)?).kind() {
            Kind::Nil => Ok(None),
            Kind::CharTable(id) => Ok(Some(id)),
            other => Err(LoadError::Error(format!(
                "field at {field} is not a char-table: {other:?}"
            ))),
        }
    }

    /// The dump's relocations of the cells RELOC_EMACS_COPY_FROM_DUMP
    /// copies into lispsym, applied where the dump holds the cells, with
    /// the other dump relocations and before the Emacs ones, as
    /// pdumper_load runs dump_do_all_dump_reloc_for_phase before
    /// dump_do_all_emacs_relocations (pdumper.c 5766-5767): each cell's
    /// name, value (or alias, or forward), function, plist and next
    /// words are this process's when `copy_from_dump' copies the cell.
    /// The copies are the first of the Emacs relocations, which the
    /// dumper sorts by what they set, lispsym's cells first, and each
    /// must be of whole cells, inside lispsym and inside the discardable
    /// section.  A cell whose first word says its symbol is interned
    /// must have its name made a string of the blocks by one of the
    /// relocations, as `adopt_symbol_blocks' asks of a mapped symbol:
    /// `copy_from_dump' files such a cell under its name.  It answers
    /// how many copies there are, for `load', its caller, to know the
    /// ones whose cells are relocated.
    #[inline(never)]
    fn relocate_copied_cells(&mut self, header: &DumpHeader) -> Result<u32, LoadError> {
        let cell = crate::lisp::alloc::SYMBOL_CELL_BYTES;
        let end = match header.cold_start as usize {
            0 => self.image.len,
            cold => cold.min(self.image.len),
        };
        let mut copies = 0;
        while copies < header.emacs_relocs.nr_entries {
            let at = header.emacs_relocs.offset + copies * EMACS_RELOC_LEN as u32;
            if self.reader.u32(at)? != EmacsRelocKind::CopyFromDump.to_u32() {
                break;
            }
            let entry = self.reader.u32(at + 4)? as usize;
            let payload = self.reader.word(at + 8)?;
            let (start, length) = (payload as u32 as usize, (payload >> 32) as usize);
            if length == 0
                || !length.is_multiple_of(cell)
                || !entry.is_multiple_of(cell)
                || entry + length > cell * crate::lisp::alloc::LISPSYM_SIZE
                || !start.is_multiple_of(DUMP_ALIGNMENT)
                || start < header.discardable_start as usize
                || start + length > end
            {
                return Err(LoadError::Error(format!(
                    "the copy relocation at {at} is not of cells of lispsym in the discardable section"
                )));
            }
            let first = self.relocs.rank_from(0, start as u32);
            let last = self.relocs.rank_from(first, (start + length) as u32);
            let entries = self.relocs.entries;
            let mut next = first;
            for cell_start in (start..start + length).step_by(cell) {
                let mut named = false;
                while next < last && (entry_offset(&entries[next]) as usize) < cell_start + cell {
                    let entry = &entries[next];
                    let field = entry_offset(entry);
                    let word = field as usize - cell_start;
                    let slot = self.image.at(field as usize).as_ptr().cast::<u64>();
                    self.relocate_copied_word(field, entry_code(entry), slot, word)?;
                    // `relocate_copied_word' takes a string's alone there.
                    named |= word == SYMBOL_CELL_NAME;
                    next += 1;
                }
                // SAFETY: the cell's first word, inside the image by the
                // check of the copy above and aligned as the copy is.
                let header = unsafe { self.image.at(cell_start).as_ptr().cast::<u64>().read() };
                if !named && crate::lisp::alloc::image_header_interned(header) {
                    return Err(LoadError::Error(format!(
                        "the copied symbol at {cell_start} is interned and lacks its name"
                    )));
                }
            }
            copies += 1;
        }
        self.reloc_last = u32::MAX;
        Ok(copies)
    }

    /// One relocation of `relocate_copied_cells', of type CODE: the word
    /// at FIELD, which SLOT points at, WORD bytes into its cell, made
    /// this process's as `relocate_symbols' makes a mapped cell's words
    /// (whose names `adopt_symbol_blocks' has made before it).  A name's
    /// relocation must be of a string of the blocks, as that function
    /// asks of a mapped symbol's.
    fn relocate_copied_word(
        &mut self,
        field: u32,
        code: u32,
        slot: *mut u64,
        word: usize,
    ) -> Result<(), LoadError> {
        if word == SYMBOL_CELL_NEXT {
            return self.relocate_next_symbol(field, code, slot);
        }
        if !(SYMBOL_CELL_NAME..=SYMBOL_CELL_PLIST).contains(&word) {
            return Err(LoadError::Error(format!(
                "relocation at {field} is not a word of a symbol"
            )));
        }
        if word == SYMBOL_CELL_NAME && code != STRING_LV {
            return Err(LoadError::Error(format!(
                "symbol name at {field} is not a string of the blocks"
            )));
        }
        // SAFETY: a word of a copied cell, inside the image by
        // `relocate_copied_cells'' check of its copy, read where it is.
        let value = unsafe { slot.read() };
        let relocated = if matches!(code, PTR_RAW | EMACS_PTR_RAW | OBJECT_PTR_RAW)
            && word == SYMBOL_CELL_VALUE
        {
            // SAFETY: the cell's header word, before its value word.
            let header = unsafe { slot.sub(SYMBOL_CELL_VALUE / 8).read() };
            if code == EMACS_PTR_RAW && crate::lisp::alloc::image_header_forwards(header) {
                self.mapped_forward(field, header, value)?
            } else {
                // val.alias, a raw pointer to the target's cell.
                self.symbol_ptr_target(field, code, value)?.identity_ptr() as u64
            }
        } else {
            self.reloc_value(field, code, value)?.word() as u64
        };
        // SAFETY: as above; nothing reads the word before the copy.
        unsafe { slot.write(relocated) };
        Ok(())
    }

    /// RELOC_EMACS_COPY_FROM_DUMP (pdumper.c's dump_do_emacs_relocation,
    /// 5544-5549) of the relocation whose slot field is ENTRY and whose
    /// payload is PAYLOAD: the cells of the dump at the offset its low
    /// half holds, as many bytes as its high half says, copied into
    /// lispsym at ENTRY bytes from it.  `relocate_copied_cells' checked
    /// the relocation and relocated the cells' words.  Until an image
    /// carries the initial obarray's buckets the loader files the image's
    /// symbols: each copied cell whose header says
    /// SYMBOL_INTERNED_IN_INITIAL_OBARRAY is filed under its name, as
    /// `adopt_symbol_blocks' files a mapped one.
    fn copy_from_dump(&mut self, entry: u32, payload: u64) -> Result<(), LoadError> {
        let cell = crate::lisp::alloc::SYMBOL_CELL_BYTES;
        let (start, length) = (payload as u32 as usize, (payload >> 32) as usize);
        let (first, count) = (entry as usize / cell, length / cell);
        let from = self
            .image
            .at(start)
            .as_ptr()
            .cast::<crate::lisp::alloc::SymbolCell>();
        // SAFETY: COUNT cells of the image, by `relocate_copied_cells''
        // check, as the dumper laid them out (`image_cell_words') and
        // relocated; the image stays for the life of the process.
        unsafe { crate::lisp::alloc::copy_lispsym_from_dump(first, from, count) };
        for index in first..first + count {
            let symbol = SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index));
            if symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
                && let Err(existing) = SymbolName::file_image(symbol)
            {
                return Err(LoadError::Error(format!(
                    "image symbol `{}' is already a symbol of this process",
                    existing.name_text()
                )));
            }
        }
        Ok(())
    }
}

/// A symbol record's fields: the flags, name, value, function and plist,
/// then this.
const SYMBOL_NEXT: u32 = 40;

/// A symbol-valued field: `nil' and `t' arrive as their immediate words,
/// lispsym's cells.
fn symbol_of(value: Value, what: &str) -> Result<SymbolName, LoadError> {
    value
        .bare_symbol()
        .ok_or_else(|| LoadError::Error(format!("{what} is not a symbol: {:?}", value.kind())))
}

/// A word without a relocation is self-representing: a fixnum, or the
/// word of a symbol whose cell is lispsym's, the cell's offset from
/// lispsym (pdumper.c's dump_object_self_representing_p, 736-739).
#[inline(always)]
fn immediate_value(word: u64) -> Result<Value, LoadError> {
    if let Some(fixnum) = word_fixnum(word) {
        return Ok(Value::Integer(fixnum));
    }
    // Qnil's word, lispsym's first offset, is most of the words without
    // a relocation: it is taken before the rule's division, which cost
    // nine instructions more a word.
    if word == 0 || crate::lisp::alloc::lispsym_word_p(word as usize) {
        // SAFETY: the word of the symbol whose cell is lispsym's at that
        // offset (lisp.h's make_lisp_symbol).
        return Ok(unsafe { Value::from_word(word as usize) });
    }
    Err(unknown_immediate(word))
}

#[cold]
fn unknown_immediate(word: u64) -> LoadError {
    LoadError::Error(format!("unknown immediate word {word:#x}"))
}

/// GNU's internal multibyte form back to Emaxx's text plus the
/// characters Rust cannot spell (a placeholder in the text, the code in
/// the side list); a unibyte string's octets back to its characters.
pub(crate) fn decode_internal_bytes(
    bytes: &[u8],
    multibyte: bool,
) -> Result<(String, Vec<(usize, u32)>), LoadError> {
    // The common cases decode to the bytes themselves: a unibyte string of
    // ASCII, and a multibyte string that is valid UTF-8 (Emacs's internal
    // encoding is UTF-8 for every Unicode character; the raw-byte forms
    // C0/C1 xx, the five-byte forms and the surrogates, which need the
    // loop below, are not valid UTF-8).
    if !multibyte {
        if let Ok(text) = std::str::from_utf8(bytes)
            && text.is_ascii()
        {
            return Ok((text.to_owned(), Vec::new()));
        }
    } else if let Ok(text) = std::str::from_utf8(bytes) {
        return Ok((text.to_owned(), Vec::new()));
    }
    let mut text = String::new();
    let mut extended_chars = Vec::new();
    if !multibyte {
        for &byte in bytes {
            text.push(if byte < 0x80 {
                byte as char
            } else {
                crate::lisp::primitives::case::raw_byte_regex_char(byte)
            });
        }
        return Ok((text, extended_chars));
    }
    let mut index = 0;
    let mut chars = 0;
    while index < bytes.len() {
        let lead = bytes[index];
        let (width, mut code) = match lead {
            0x00..=0x7F => (1, u32::from(lead)),
            0xC0..=0xDF => (2, u32::from(lead & 0x1F)),
            0xE0..=0xEF => (3, u32::from(lead & 0x0F)),
            0xF0..=0xF7 => (4, u32::from(lead & 0x07)),
            0xF8 => (5, 0),
            _ => {
                return Err(LoadError::Error(format!(
                    "invalid internal multibyte lead byte {lead:#x} at {index}"
                )));
            }
        };
        if index + width > bytes.len() {
            return Err(LoadError::Error(
                "truncated internal multibyte sequence".into(),
            ));
        }
        for &continuation in &bytes[index + 1..index + width] {
            if continuation & 0xC0 != 0x80 {
                return Err(LoadError::Error(format!(
                    "invalid internal multibyte continuation {continuation:#x}"
                )));
            }
            code = (code << 6) | u32::from(continuation & 0x3F);
        }
        // The two-byte C0/C1 forms carry a raw byte (0x3FFF80..0x3FFFFF).
        if width == 2 && (0xC0..=0xC1).contains(&lead) {
            code += 0x3F_FF80;
        }
        index += width;
        if (0x3F_FF80..=0x3F_FFFF).contains(&code) {
            // character.h:CHAR_TO_BYTE8: the byte is the code less 0x3FFF00.
            text.push(crate::lisp::primitives::case::raw_byte_regex_char(
                (code - 0x3F_FF00) as u8,
            ));
        } else if let Some(ch) = char::from_u32(code) {
            text.push(ch);
        } else {
            extended_chars.push((chars, code));
            text.push(crate::lisp::json::INVALID_UNICODE_SENTINEL);
        }
        chars += 1;
    }
    Ok((text, extended_chars))
}
