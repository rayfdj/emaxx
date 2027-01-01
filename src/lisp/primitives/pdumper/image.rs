//! The image file's fixed layout: pdumper.c's `dump_header', table
//! locators, relocation records and object-start records, with the word
//! encodings the records use.
//!
//! GNU's dump is a memory image of C structs whose relocations point into
//! the emacs binary; an Emaxx image is a record per Rust object with the
//! same section structure (header, hot, discardable, cold), the same
//! table kinds (dump relocations per phase, object starts, Emacs
//! relocations) and the same validation on load.  The two are not
//! byte-compatible and the fingerprint keeps each loader to its own
//! binary, exactly as GNU's does across builds.

use std::sync::OnceLock;

/// pdumper.c:dump_magic.  The first byte is `!' while a dump is being
/// written; a file that keeps it was never completed.
pub(crate) const DUMP_MAGIC: [u8; 16] = *b"DUMPEDGNUEMACS\0\0";
pub(crate) const INCOMPLETE_MAGIC_BYTE: u8 = b'!';
pub(crate) const FINGERPRINT_LEN: usize = 32;
/// max (GCALIGNMENT, DUMP_RELOCATION_ALIGNMENT).
pub(crate) const DUMP_ALIGNMENT: usize = 8;
/// `dump_off' is `int_least32_t'.
pub(crate) const DUMP_OFF_MAX: usize = i32::MAX as usize;
pub(crate) const HEADER_LEN: usize = 156;
pub(crate) const RELOC_NUM_PHASES: usize = 3;
pub(crate) const EARLY_RELOCS: usize = 0;
/// pdumper.c:reloc_phase: the native compilation units are loaded in
/// LATE_RELOCS, the native functions resolved in VERY_LATE_RELOCS.
pub(crate) const LATE_RELOCS: usize = 1;
pub(crate) const VERY_LATE_RELOCS: usize = 2;

/// lib/fingerprint.c's default `fingerprint': the bytes make-fingerprint
/// looks for in the linked executable and overwrites, in place, with the
/// executable's SHA-256 (src/Makefile.in's temacs rule; here
/// tools/build-image.sh).  Stored complemented, and read through a
/// volatile load like the fingerprint itself, so that this comparison
/// operand is not a second copy of the pattern for make-fingerprint to
/// overwrite; the one copy is `EMAXX_FINGERPRINT' below.
static DEFAULT_FINGERPRINT_COMPLEMENT: [u8; FINGERPRINT_LEN] = [
    !0xDE, !0x86, !0xBB, !0x99, !0xFF, !0xF5, !0x46, !0x9A, !0x9E, !0x3F, !0x9F, !0x5D, !0x9A,
    !0xDF, !0xF0, !0x91, !0xBD, !0xCD, !0xC1, !0xE8, !0x0C, !0x16, !0x1E, !0xAF, !0xB8, !0x6C,
    !0xE2, !0x2B, !0xB1, !0x24, !0xCE, !0xB0,
];

/// The executable's `fingerprint' array: the default pattern until
/// make-fingerprint replaces it in the file.  Read through a volatile
/// load, as GNU declares it volatile, so the compiler cannot fold the
/// initializer.
#[unsafe(no_mangle)]
#[used]
static EMAXX_FINGERPRINT: [u8; FINGERPRINT_LEN] = [
    0xDE, 0x86, 0xBB, 0x99, 0xFF, 0xF5, 0x46, 0x9A, 0x9E, 0x3F, 0x9F, 0x5D, 0x9A, 0xDF, 0xF0, 0x91,
    0xBD, 0xCD, 0xC1, 0xE8, 0x0C, 0x16, 0x1E, 0xAF, 0xB8, 0x6C, 0xE2, 0x2B, 0xB1, 0x24, 0xCE, 0xB0,
];

/// The fingerprint "unique to each build of Emacs": the bytes
/// make-fingerprint wrote into this executable at build time.  An
/// executable that was not fingerprinted (a plain `cargo build') hashes
/// itself once per process instead, so that two different such builds
/// never share a fingerprint.  `pdumper-fingerprint' prints the same
/// bytes as hex.
pub(crate) fn executable_fingerprint() -> &'static [u8; FINGERPRINT_LEN] {
    static FINGERPRINT: OnceLock<[u8; FINGERPRINT_LEN]> = OnceLock::new();
    FINGERPRINT.get_or_init(|| {
        use sha2::Digest;
        // SAFETY: a volatile read of a live static of the same type.
        let embedded = unsafe { std::ptr::read_volatile(&raw const EMAXX_FINGERPRINT) };
        // Read the complemented comparison bytes at runtime too. Folding
        // their inversion would recreate the default pattern in the file,
        // so make-fingerprint would patch the comparison operand as well.
        // SAFETY: a volatile read of a live static of the same type.
        let mut default =
            unsafe { std::ptr::read_volatile(&raw const DEFAULT_FINGERPRINT_COMPLEMENT) };
        for byte in &mut default {
            *byte = !*byte;
        }
        if embedded != default {
            return embedded;
        }
        // A failed read must never give unrelated binaries the fingerprint
        // of an empty byte string and thereby bypass image validation.
        let executable = std::env::current_exe().expect("locate executable for dump fingerprint");
        let mut file = crate::file_system::File::open(executable)
            .expect("open executable for dump fingerprint");
        let mut hasher = sha2::Sha256::new();
        // Streamed through io::copy's buffer: reading the 22 MB executable
        // into a vector cost its copy and the first touch of every page on
        // each boot.
        std::io::copy(&mut file, &mut hasher).expect("read executable for dump fingerprint");
        let digest = hasher.finalize();
        let mut out = [0_u8; FINGERPRINT_LEN];
        out.copy_from_slice(&digest);
        out
    })
}

/// dump_fingerprint's rendering: lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// pdumper.c:dump_table_locator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TableLocator {
    pub(crate) offset: u32,
    pub(crate) nr_entries: u32,
}

/// pdumper.c:dump_header in the same field order, and after it the image's
/// cons, string and vector blocks and its large vectors: these objects are
/// the allocator's blocks in the hot section, mapped where they lie (GNU's
/// dump objects are its heap's form; Emaxx's cells carry their blocks'
/// metadata), found by their offset and count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DumpHeader {
    pub(crate) magic: [u8; 16],
    pub(crate) fingerprint: [u8; FINGERPRINT_LEN],
    pub(crate) dump_relocs: [TableLocator; RELOC_NUM_PHASES],
    pub(crate) object_starts: TableLocator,
    pub(crate) emacs_relocs: TableLocator,
    pub(crate) discardable_start: u32,
    pub(crate) cold_start: u32,
    pub(crate) hash_list: u32,
    /// The first cons block's offset and the number of conses.
    pub(crate) cons_blocks: TableLocator,
    /// The first string block's offset and the number of strings.
    pub(crate) string_blocks: TableLocator,
    /// The first vector block's offset and the number of blocks.
    pub(crate) vector_blocks: TableLocator,
    /// The first large vector's offset, just past the vector blocks, and
    /// the number of large vectors.
    pub(crate) large_vectors: TableLocator,
    /// The first symbol block's offset, past the large vectors, and the
    /// number of symbols mapped in place.
    pub(crate) symbol_blocks: TableLocator,
    /// The native subrs' names in the cold section, one C string after
    /// another: the first one's offset, and their bytes.
    pub(crate) native_names: TableLocator,
    /// The first float block's offset, at the cold section's start, and
    /// the number of floats.
    pub(crate) float_blocks: TableLocator,
}

impl DumpHeader {
    pub(crate) fn incomplete() -> Self {
        let mut magic = DUMP_MAGIC;
        magic[0] = INCOMPLETE_MAGIC_BYTE;
        Self {
            magic,
            fingerprint: *executable_fingerprint(),
            dump_relocs: [TableLocator::default(); RELOC_NUM_PHASES],
            object_starts: TableLocator::default(),
            emacs_relocs: TableLocator::default(),
            discardable_start: 0,
            cold_start: 0,
            hash_list: 0,
            cons_blocks: TableLocator::default(),
            string_blocks: TableLocator::default(),
            vector_blocks: TableLocator::default(),
            large_vectors: TableLocator::default(),
            symbol_blocks: TableLocator::default(),
            native_names: TableLocator::default(),
            float_blocks: TableLocator::default(),
        }
    }

    pub(crate) fn to_bytes(&self) -> [u8; HEADER_LEN] {
        let mut out = [0_u8; HEADER_LEN];
        out[..16].copy_from_slice(&self.magic);
        out[16..48].copy_from_slice(&self.fingerprint);
        let mut at = 48;
        let mut put = |value: u32| {
            out[at..at + 4].copy_from_slice(&value.to_le_bytes());
            at += 4;
        };
        for locator in &self.dump_relocs {
            put(locator.offset);
            put(locator.nr_entries);
        }
        put(self.object_starts.offset);
        put(self.object_starts.nr_entries);
        put(self.emacs_relocs.offset);
        put(self.emacs_relocs.nr_entries);
        put(self.discardable_start);
        put(self.cold_start);
        put(self.hash_list);
        put(self.cons_blocks.offset);
        put(self.cons_blocks.nr_entries);
        put(self.string_blocks.offset);
        put(self.string_blocks.nr_entries);
        put(self.vector_blocks.offset);
        put(self.vector_blocks.nr_entries);
        put(self.large_vectors.offset);
        put(self.large_vectors.nr_entries);
        put(self.symbol_blocks.offset);
        put(self.symbol_blocks.nr_entries);
        put(self.native_names.offset);
        put(self.native_names.nr_entries);
        put(self.float_blocks.offset);
        put(self.float_blocks.nr_entries);
        out
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < HEADER_LEN {
            return None;
        }
        let mut magic = [0_u8; 16];
        magic.copy_from_slice(&bytes[..16]);
        let mut fingerprint = [0_u8; FINGERPRINT_LEN];
        fingerprint.copy_from_slice(&bytes[16..48]);
        let mut at = 48;
        let mut get = || {
            let value = u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"));
            at += 4;
            value
        };
        let mut dump_relocs = [TableLocator::default(); RELOC_NUM_PHASES];
        for locator in &mut dump_relocs {
            locator.offset = get();
            locator.nr_entries = get();
        }
        let object_starts = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let emacs_relocs = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let discardable_start = get();
        let cold_start = get();
        let hash_list = get();
        let cons_blocks = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let string_blocks = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let vector_blocks = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let large_vectors = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let symbol_blocks = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let native_names = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        let float_blocks = TableLocator {
            offset: get(),
            nr_entries: get(),
        };
        Some(Self {
            magic,
            fingerprint,
            dump_relocs,
            object_starts,
            emacs_relocs,
            discardable_start,
            cold_start,
            hash_list,
            cons_blocks,
            string_blocks,
            vector_blocks,
            large_vectors,
            symbol_blocks,
            native_names,
            float_blocks,
        })
    }
}

/// The object classes an image records, the counterpart of the
/// `Lisp_Type' a GNU object-start entry carries.  Emaxx's heap has more
/// classes than GNU's five tags, so the entry carries one of these.
/// Keep the loader's dense tag tables compact. The image writer encodes
/// these tags explicitly as u32, independently of their Rust layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum DumpType {
    Cons = 1,
    /// The common string header.
    String = 2,
    // Former string wire type 3 is unsupported: every string is type 2.
    /// One of alloc.c's two static empty-string roots, identified by its flag.
    EmptyString = 30,
    Symbol = 4,
    /// An ordinary vector of the image's vector blocks or large vectors.
    Vector = 5,
    /// alloc.c's `zero_vector': the one empty vector, an object start.
    ZeroVector = 31,
    /// A float of the image's float blocks.
    Float = 6,
    Bignum = 7,
    /// A built-in function, addressed by name (a copied object in GNU).
    Subr = 8,
    /// A native subr, a Lisp_Subr of the image's vector blocks.
    NativeSubr = 13,
    Obarray = 9,
    /// A string's text-property spans (GNU: the interval tree).
    TextProperties = 10,
    /// An interpreted or byte-code closure (`Value::Closure').
    Closure = 11,
    CharTable = 16,
    SubCharTable = 28,
    /// GNU generic record: inline type and data fields, with no host id.
    LispRecord = 29,
    /// A font-spec (PVEC_FONT) of the image's vector blocks, its Lisp
    /// words as dump_vectorlike_generic writes them.
    Font = 15,
    /// A native compilation unit, a Lisp_Native_Comp_Unit of the image's
    /// vector blocks.
    NativeCompUnit = 17,
    /// A bool-vector: bits in the cold section.
    BoolVector = 18,
    // Former type 19, the record of nil's and t's flags, function and
    // plist, is unsupported: lispsym's cells are copied from the dump
    // whole (`EmacsRelocKind::CopyFromDump'), with no object start.
    /// The main thread: an object of the running process (copied record).
    MainThread = 20,
    /// A hash table, frozen: its record, count, weakness, test and
    /// mutability, then the compact key/value contents.
    HashTable = 21,
    /// A buffer: `dump_buffer's copy of the struct, its text in the
    /// cold section.
    Buffer = 22,
    Marker = 23,
    /// An overlay (only a deleted one can be written: a live one's
    /// buffer refuses).
    Overlay = 24,
    Finalizer = 25,
    /// A frame, nilled as `dump_nilled_pseudovec' writes it.
    Frame = 26,
    /// A terminal, nilled likewise.
    Terminal = 27,
    /// A window, nilled likewise.
    Window = 12,
    /// A process, nilled likewise.
    Process = 14,
}

impl DumpType {
    /// The type of object-start code VALUE: a table lookup, as the loader
    /// asks once for each object.
    #[inline]
    pub(crate) fn from_u32(value: u32) -> Option<Self> {
        const TYPES: [Option<DumpType>; 32] = {
            let mut types = [None; 32];
            let mut code = 0;
            while code < 32 {
                types[code] = DumpType::decode(code as u32);
                code += 1;
            }
            types
        };
        TYPES.get(value as usize).copied().flatten()
    }

    const fn decode(value: u32) -> Option<Self> {
        Some(match value {
            1 => Self::Cons,
            2 => Self::String,
            30 => Self::EmptyString,
            4 => Self::Symbol,
            5 => Self::Vector,
            31 => Self::ZeroVector,
            6 => Self::Float,
            7 => Self::Bignum,
            8 => Self::Subr,
            13 => Self::NativeSubr,
            9 => Self::Obarray,
            10 => Self::TextProperties,
            11 => Self::Closure,
            16 => Self::CharTable,
            28 => Self::SubCharTable,
            29 => Self::LispRecord,
            15 => Self::Font,
            17 => Self::NativeCompUnit,
            18 => Self::BoolVector,
            20 => Self::MainThread,
            21 => Self::HashTable,
            22 => Self::Buffer,
            23 => Self::Marker,
            24 => Self::Overlay,
            25 => Self::Finalizer,
            26 => Self::Frame,
            27 => Self::Terminal,
            12 => Self::Window,
            14 => Self::Process,
            _ => return None,
        })
    }
}

/// pdumper.c:dump_reloc_type.  A relocation names a word in the dump and
/// how the loader rewrites it.  A word naming an object of the dump holds
/// the object's offset, the type giving the object's Lisp type (pdumper.c's
/// RELOC_DUMP_TO_DUMP_LV + Lisp_Type), where the object is mapped in the
/// image's blocks; the objects the loader makes are named by number
/// instead, the word their index in the object-start table.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RelocType {
    /// RELOC_DUMP_TO_DUMP_PTR_RAW: the word is an offset into the dump.
    DumpToDumpPtrRaw = 0,
    /// RELOC_BIGNUM: a bignum rebuilt from its cold limbs.
    Bignum = 1,
    /// RELOC_NATIVE_COMP_UNIT: reopen and link the unit's shared object
    /// (the late phase).
    NativeCompUnit = 2,
    /// RELOC_NATIVE_SUBR: resolve the function in its unit (the very late
    /// phase).
    NativeSubr = 3,
    /// RELOC_DUMP_TO_DUMP_LV of Lisp_Symbol: a cell of the symbol blocks.
    DumpToDumpSymbol = 4,
    /// Of Lisp_Cons: a cell of the cons blocks.
    DumpToDumpCons = 5,
    /// Of Lisp_String: a cell of the string blocks.
    DumpToDumpString = 6,
    /// Of Lisp_Vectorlike: a vector of the vector blocks or a large one.
    DumpToDumpVectorlike = 7,
    /// An object the loader makes, the word its number.
    DumpToDumpObject = 8,
    /// RELOC_DUMP_TO_EMACS_LV: a built-in function, the word the offset
    /// of its copied record.
    DumpToEmacsSubr = 9,
    /// The running process's main thread, through its copied record.
    DumpToEmacsMainThread = 10,
    /// Of Lisp_Float: a cell of the float blocks.
    DumpToDumpFloat = 11,
    /// RELOC_DUMP_TO_EMACS_PTR_RAW: the word is the offset from lispsym
    /// of the entry the field points at.
    DumpToEmacsPtrRaw = 12,
    /// A raw pointer to an object the loader makes, the word its number.
    DumpToDumpObjectPtrRaw = 13,
}

impl RelocType {
    pub(crate) fn from_u32(value: u32) -> Option<Self> {
        Some(match value {
            0 => Self::DumpToDumpPtrRaw,
            1 => Self::Bignum,
            2 => Self::NativeCompUnit,
            3 => Self::NativeSubr,
            4 => Self::DumpToDumpSymbol,
            5 => Self::DumpToDumpCons,
            6 => Self::DumpToDumpString,
            7 => Self::DumpToDumpVectorlike,
            8 => Self::DumpToDumpObject,
            9 => Self::DumpToEmacsSubr,
            10 => Self::DumpToEmacsMainThread,
            11 => Self::DumpToDumpFloat,
            12 => Self::DumpToEmacsPtrRaw,
            13 => Self::DumpToDumpObjectPtrRaw,
            _ => return None,
        })
    }
}

/// pdumper.c's DUMP_RELOC_TYPE_BITS: a relocation's type is the low bits
/// of its entry.
pub(crate) const DUMP_RELOC_TYPE_BITS: u32 = 5;
/// pdumper.c's DUMP_RELOC_ALIGNMENT_BITS: the field's offset, a word's,
/// keeps the rest of the entry without its low bits.
pub(crate) const DUMP_RELOC_ALIGNMENT_BITS: u32 = 3;
/// The offsets an entry can hold.
pub(crate) const DUMP_RELOC_OFFSET_LIMIT: u32 =
    1 << (32 - DUMP_RELOC_TYPE_BITS + DUMP_RELOC_ALIGNMENT_BITS);

/// pdumper.c's `struct dump_reloc' of the word at OFFSET, of TYPE.
pub(crate) const fn dump_reloc(offset: u32, kind: RelocType) -> u32 {
    (offset >> DUMP_RELOC_ALIGNMENT_BITS) << DUMP_RELOC_TYPE_BITS | kind as u32
}

/// dump_reloc_get_offset.
#[inline(always)]
pub(crate) const fn dump_reloc_offset(entry: u32) -> u32 {
    (entry >> DUMP_RELOC_TYPE_BITS) << DUMP_RELOC_ALIGNMENT_BITS
}

/// The type of ENTRY, a RelocType's value.
#[inline(always)]
pub(crate) const fn dump_reloc_type(entry: u32) -> u32 {
    entry & ((1 << DUMP_RELOC_TYPE_BITS) - 1)
}

/// One entry of the object-start table: the dump offset and the object
/// type.  GNU packs both into one 32-bit word; the image keeps two.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const TABLE_ENTRY_LEN: usize = 8;

/// One entry of a dump-relocation table, a `dump_reloc'.
pub(crate) const RELOC_ENTRY_LEN: usize = 4;

/// pdumper.c:emacs_reloc_type: how a slot of the running process (an
/// Emacs C variable there, a root slot of the interpreter here) is set
/// from the image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EmacsRelocKind {
    /// The slot holds the immediate word.
    Immediate,
    /// The slot holds the object at the dump offset.
    DumpLv(DumpType),
    /// The slot holds an object of the Emacs image (through its copied
    /// record at the dump offset).
    EmacsLv(DumpType),
    /// RELOC_EMACS_COPY_FROM_DUMP: the bytes of the dump at the offset
    /// the payload's low half holds, as many as its high half says
    /// (GNU's `length'), go into lispsym at the offset the slot field
    /// holds: lispsym's cells, whole, which dump_drain_copied_objects
    /// writes in the discardable section, the copies of adjacent cells
    /// merged into one (dump_merge_emacs_relocs).
    CopyFromDump,
}

impl EmacsRelocKind {
    pub(crate) fn to_u32(self) -> u32 {
        match self {
            Self::Immediate => 1,
            Self::CopyFromDump => 2,
            Self::DumpLv(kind) => 0x100 | kind as u32,
            Self::EmacsLv(kind) => 0x200 | kind as u32,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_u32(value: u32) -> Option<Self> {
        Some(match value {
            1 => Self::Immediate,
            2 => Self::CopyFromDump,
            0x100..=0x1FF => Self::DumpLv(DumpType::from_u32(value & 0xFF)?),
            0x200..=0x2FF => Self::EmacsLv(DumpType::from_u32(value & 0xFF)?),
            _ => return None,
        })
    }
}

/// The bits of an Emacs relocation's kind word above its kind: zero for
/// a root slot or a lispsym entry, else one more than the basis of the C
/// variable it stores into (`eval::EmacsBasis'), whose offset from the
/// basis the target holds (GNU's emacs_offset).
pub(crate) const EMACS_RELOC_BASIS_SHIFT: u32 = 16;

/// An Emacs relocation on disk: kind, root slot, payload (16 bytes, as
/// GNU's `struct emacs_reloc').
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const EMACS_RELOC_LEN: usize = 16;

/// The slots of the running process the image sets: pdumper.c's
/// `staticpro' roots and the built-in symbol list, which here are the
/// interpreter fields alloc.c's mark phase starts from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u32)]
pub(crate) enum RootSlot {
    /// The initial obarray (Vobarray).
    Obarray = 1,
    // Former root codes 2 to 6 (quit-flag, inhibit-quit, throw-on-input,
    // overriding-plist-environment, load-path) are unsupported: a C
    // variable's value is an emacs relocation of its address.
    /// lread.c's staticpro'd Vloads_in_progress.
    LoadsInProgress = 7,
    LocalTimeZoneRule = 8,
    FrameAndBufferState = 9,
    CurrentGlobalMap = 10,
    // Former nil and t cells root codes 11 and 12 are unsupported: their
    // cells are copied into lispsym (`EmacsRelocKind::CopyFromDump').
    /// alloc.c's `finalizers' list head: its `prev' (the last finalizer)
    /// and `next' (the first) pointers, as dump_finalizer_list_head_ptr
    /// writes them.
    FinalizersPrev = 13,
    FinalizersNext = 14,
    /// `doomed_finalizers' likewise.
    DoomedFinalizersPrev = 15,
    DoomedFinalizersNext = 16,
    // The root groups (eval/dump_roots.rs), each the Lisp value GNU
    // keeps for the group.
    BufferAlist = 17,
    ThisCommandKeys = 18,
    RawKeybuf = 19,
    RecentKeys = 20,
    DetachedForwardedVariables = 21,
    Charsets = 22,
    CharsetOrderedList = 23,
    // Former root code 24 is unsupported: `charset-list' is a C variable,
    // its value its symbol's.
    Iso2022CharsetList = 25,
    CharsetHashTable = 26,
    IsoCharsetTable = 27,
    CharsetNonPreferredHead = 28,
    SjisCodingSystem = 29,
    Big5CodingSystem = 30,
    // Former coding attributes root code 31 is unsupported: the attribute
    // vectors are Lisp vectors in their spec vectors.
    CodingSystemHashTable = 32,
    // Former coding priority root code 33 is unsupported: GNU completes
    // coding systems over `coding-system-alist'.
    CodingCategoryRepresentatives = 34,
    CodingCategoryPriorities = 35,
    CclProgramTable = 36,
    StandardSyntaxTable = 37,
    StandardCategoryTable = 38,
    StandardCaseTable = 39,
    Fontsets = 42,
    // Former Lisp faces root code 43 is unsupported: the faces are
    // face--new-frame-defaults' value.
    AlternativeFontFamilyAlist = 44,
    AlternativeFontRegistryAlist = 45,
    FringeBitmaps = 46,
    Compositions = 47,
    // Former ERT test registry root code 48 is unsupported: a test is its
    // symbol's `ert--test' property, which the obarray carries.
    LabeledRestrictions = 49,
    // Former native timer root code 50 is unsupported: GNU's timers are
    // timer.el's `timer-list'.
    LastThreadError = 51,
    FontSelectionOrder = 52,
    /// PDUMPER_REMEMBER_SCALAR: the native state a loaded session starts
    /// from (eval/dump_roots.rs).
    RememberedScalars = 54,
    // Former keymap facade root code 55 is unsupported.
    SyntaxCodeObjects = 56,
    UnicodeMenuCaseTable = 57,
    /// textprop.c's staticpro'd interval_insert_behind_hooks and
    /// interval_insert_in_front_hooks.
    IntervalInsertBehindHooks = 58,
    IntervalInsertInFrontHooks = 59,
    /// buffer.c's staticpro'd QSFundamental.
    FundamentalModeName = 60,
    /// font.c's staticpro'd font_style_table.
    FontStyleTable = 61,
    EmacsMuleCharsetList = 62,
    /// print.c's staticpro'd Vprin1_to_string_buffer.
    Prin1ToStringBuffer = 63,
    // Former root code 64 (Vminibuffer_list, which
    // init_minibuf_once_for_pdumper resets after a load) and codes 65
    // and 66 (case-fold-search and inhibit-changing-match-data) are
    // unsupported, as codes 2 to 6.
}

impl RootSlot {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_u32(value: u32) -> Option<Self> {
        Some(match value {
            1 => Self::Obarray,
            7 => Self::LoadsInProgress,
            8 => Self::LocalTimeZoneRule,
            9 => Self::FrameAndBufferState,
            10 => Self::CurrentGlobalMap,
            13 => Self::FinalizersPrev,
            14 => Self::FinalizersNext,
            15 => Self::DoomedFinalizersPrev,
            16 => Self::DoomedFinalizersNext,
            17 => Self::BufferAlist,
            18 => Self::ThisCommandKeys,
            19 => Self::RawKeybuf,
            20 => Self::RecentKeys,
            21 => Self::DetachedForwardedVariables,
            22 => Self::Charsets,
            23 => Self::CharsetOrderedList,
            25 => Self::Iso2022CharsetList,
            26 => Self::CharsetHashTable,
            27 => Self::IsoCharsetTable,
            28 => Self::CharsetNonPreferredHead,
            29 => Self::SjisCodingSystem,
            30 => Self::Big5CodingSystem,
            32 => Self::CodingSystemHashTable,
            34 => Self::CodingCategoryRepresentatives,
            35 => Self::CodingCategoryPriorities,
            36 => Self::CclProgramTable,
            37 => Self::StandardSyntaxTable,
            38 => Self::StandardCategoryTable,
            39 => Self::StandardCaseTable,
            42 => Self::Fontsets,
            44 => Self::AlternativeFontFamilyAlist,
            45 => Self::AlternativeFontRegistryAlist,
            46 => Self::FringeBitmaps,
            47 => Self::Compositions,
            49 => Self::LabeledRestrictions,
            51 => Self::LastThreadError,
            52 => Self::FontSelectionOrder,
            54 => Self::RememberedScalars,
            56 => Self::SyntaxCodeObjects,
            57 => Self::UnicodeMenuCaseTable,
            58 => Self::IntervalInsertBehindHooks,
            59 => Self::IntervalInsertInFrontHooks,
            60 => Self::FundamentalModeName,
            61 => Self::FontStyleTable,
            62 => Self::EmacsMuleCharsetList,
            63 => Self::Prin1ToStringBuffer,
            _ => return None,
        })
    }
}

// Self-representing words.  lisp.h: a fixnum is its value shifted past
// the two tag bits with Lisp_Int0 (2) in them; a built-in symbol's word
// is its cell's offset from `lispsym' (Qnil's is 0), the same in the
// image and in every process (`context::self_representing_word').
const FIXNUM_TAG: u64 = 2;
/// lisp.h: MOST_POSITIVE_FIXNUM is 2^61 - 1 on this configuration.
pub(crate) const MOST_POSITIVE_FIXNUM: i64 = (1_i64 << 61) - 1;
pub(crate) const MOST_NEGATIVE_FIXNUM: i64 = -(1_i64 << 61);

pub(crate) fn fixnum_word(value: i64) -> Option<u64> {
    (MOST_NEGATIVE_FIXNUM..=MOST_POSITIVE_FIXNUM)
        .contains(&value)
        .then_some(((value as u64) << 2) | FIXNUM_TAG)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn word_fixnum(word: u64) -> Option<i64> {
    (word & 3 == FIXNUM_TAG).then_some((word as i64) >> 2)
}

/// A placeholder for a word a fixup fills in later (pdumper.c writes
/// 0xDEADF00D there until dump_do_fixups).
pub(crate) const FIXUP_PLACEHOLDER: u64 = 0xDEAD_F00D;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_executable_holds_the_default_fingerprint_once() {
        // make-fingerprint overwrites every occurrence of the pattern in
        // the file; the comparison that tells a fingerprinted binary from
        // a plain build must therefore not be a second occurrence.  This
        // test binary is never fingerprinted, so its one copy is
        // `EMAXX_FINGERPRINT' as linked; the pattern is taken from it
        // rather than written here, which would be a copy of its own.
        // SAFETY: a volatile read of a live static of the same type.
        let pattern = unsafe { std::ptr::read_volatile(&raw const EMAXX_FINGERPRINT) };
        let executable = std::env::current_exe().expect("locate the test executable");
        let bytes = std::fs::read(executable).expect("read the test executable");
        let occurrences = bytes
            .windows(pattern.len())
            .filter(|window| *window == pattern)
            .count();
        assert_eq!(
            occurrences, 1,
            "copies of the default fingerprint in the executable"
        );
        let mut complement = [0_u8; FINGERPRINT_LEN];
        for (out, byte) in complement.iter_mut().zip(pattern) {
            *out = !byte;
        }
        assert_ne!(executable_fingerprint(), &pattern);
        assert_ne!(executable_fingerprint(), &complement);
    }

    #[test]
    fn header_round_trips_through_its_bytes() {
        let mut header = DumpHeader::incomplete();
        header.dump_relocs[EARLY_RELOCS] = TableLocator {
            offset: 1000,
            nr_entries: 7,
        };
        header.object_starts = TableLocator {
            offset: 2000,
            nr_entries: 9,
        };
        header.discardable_start = 500;
        header.cold_start = 4096;
        header.cons_blocks = TableLocator {
            offset: 32768,
            nr_entries: 3,
        };
        header.string_blocks = TableLocator {
            offset: 65536,
            nr_entries: 86,
        };
        header.vector_blocks = TableLocator {
            offset: 69632,
            nr_entries: 2,
        };
        header.large_vectors = TableLocator {
            offset: 77824,
            nr_entries: 1,
        };
        let bytes = header.to_bytes();
        assert_eq!(bytes.len(), HEADER_LEN);
        assert_eq!(&bytes[..16], b"!UMPEDGNUEMACS\0\0");
        assert_eq!(DumpHeader::from_bytes(&bytes), Some(header));
        assert!(DumpHeader::from_bytes(&bytes[..HEADER_LEN - 1]).is_none());
    }

    #[test]
    fn fixnum_words_follow_lisp_h_tagging() {
        assert_eq!(fixnum_word(0), Some(2));
        assert_eq!(fixnum_word(1), Some(6));
        assert_eq!(fixnum_word(-1), Some(!1));
        assert_eq!(
            word_fixnum(fixnum_word(-1).expect("-1 is a fixnum")),
            Some(-1)
        );
        assert_eq!(fixnum_word(MOST_POSITIVE_FIXNUM + 1), None);
        assert_eq!(fixnum_word(MOST_NEGATIVE_FIXNUM - 1), None);
        assert_eq!(
            word_fixnum(fixnum_word(MOST_NEGATIVE_FIXNUM).expect("the bound is a fixnum")),
            Some(MOST_NEGATIVE_FIXNUM)
        );
        // nil's and t's words, their cells' offsets from lispsym.
        let word = |value: crate::lisp::types::Value| value.word() as u64;
        assert_eq!(word_fixnum(word(crate::lisp::types::Value::Nil)), None);
        assert_eq!(word_fixnum(word(crate::lisp::types::Value::T)), None);
    }

    #[test]
    fn relocation_kinds_round_trip() {
        for kind in [
            RelocType::DumpToDumpPtrRaw,
            RelocType::Bignum,
            RelocType::DumpToDumpCons,
            RelocType::DumpToDumpObject,
            RelocType::DumpToEmacsMainThread,
            RelocType::DumpToDumpFloat,
            RelocType::DumpToEmacsPtrRaw,
            RelocType::DumpToDumpObjectPtrRaw,
        ] {
            let entry = dump_reloc(8 * 12_345, kind);
            assert_eq!(RelocType::from_u32(dump_reloc_type(entry)), Some(kind));
            assert_eq!(dump_reloc_offset(entry), 8 * 12_345);
        }
        let last = DUMP_RELOC_OFFSET_LIMIT - 8;
        assert_eq!(dump_reloc_offset(dump_reloc(last, RelocType::Bignum)), last);
        // Code 11 names a float of the image's float blocks, 12 and 13 a
        // symbol a raw pointer points at; past them none.
        assert_eq!(RelocType::from_u32(11), Some(RelocType::DumpToDumpFloat));
        assert_eq!(
            RelocType::from_u32(13),
            Some(RelocType::DumpToDumpObjectPtrRaw)
        );
        assert_eq!(RelocType::from_u32(14), None);
        for kind in [
            EmacsRelocKind::Immediate,
            EmacsRelocKind::DumpLv(DumpType::Obarray),
            EmacsRelocKind::EmacsLv(DumpType::Subr),
        ] {
            assert_eq!(EmacsRelocKind::from_u32(kind.to_u32()), Some(kind));
        }
    }
}
