//! pdumper.c's `dump_context': the output buffer, the object queue with
//! its link weights, the fixup and relocation lists, the object-start and
//! Emacs-relocation tables, and the per-object writers (D08).
//!
//! Each function keeps the name of the C function it follows.  The
//! object records are Emaxx's (a `ConsCell' is not a `struct Lisp_Cons'),
//! but every record is written through `dump_object_start' /
//! `dump_object_finish', every reference through `dump_field_lv', and
//! every table through the same drain.

use super::super::*;
use super::image::*;
use crate::lisp::types::{ConsCell, Kind, SymbolName};
use std::collections::{HashMap, VecDeque};

/// pdumper.c:link_weight.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LinkWeight(i32);
pub(crate) const WEIGHT_NONE: LinkWeight = LinkWeight(0);
pub(crate) const WEIGHT_NORMAL: LinkWeight = LinkWeight(1000);
pub(crate) const WEIGHT_STRONG: LinkWeight = LinkWeight(1200);

/// The identity `objects_dumped' (an `eq' hash table in GNU) is keyed by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ObjectKey {
    Cons(usize),
    /// A private obarray (PVEC_OBARRAY), by its address.
    Obarray(usize),
    String(usize),
    Symbol(usize),
    SymbolWithPos(usize),
    Vector(usize),
    Float(usize),
    Bignum(usize),
    /// An integer outside the fixnum range has no Rust identity; equal
    /// values are one bignum record.
    WideInteger(i64),
    Subr(u32),
    NativeFunction(usize),
    NativeCompUnit(usize),
    Lambda(usize),
    /// A buffer's identity is its id (`eq' compares ids): every
    /// `Value::Buffer' naming one buffer is one object.
    Buffer(u64),
    Marker(usize),
    Overlay(usize),
    CharTable(usize),
    HashTable(usize),
    SubCharTable(usize),
    Frame(usize),
    Terminal(usize),
    Window(usize),
    Process(usize),
    /// A window configuration (PVEC_WINDOW_CONFIGURATION), by its
    /// address: queued as any object is, and refused when it is written.
    WindowConfiguration(usize),
    /// A thread, a mutex or a condition variable (PVEC_THREAD,
    /// PVEC_MUTEX, PVEC_CONDVAR), by its address: the main thread is
    /// kept and the others refused when they are written.
    Thread(usize),
    Mutex(usize),
    CondVar(usize),
    /// A module function or a user pointer (PVEC_MODULE_FUNCTION,
    /// PVEC_USER_PTR), by its address: refused when it is written.
    ModuleFunction(usize),
    UserPtr(usize),
    /// A parser, a node, a compiled query or a SQLite object
    /// (PVEC_TS_PARSER, PVEC_TS_NODE, PVEC_TS_COMPILED_QUERY,
    /// PVEC_SQLITE), by its address: refused when it is written.
    TsParser(usize),
    TsNode(usize),
    TsCompiledQuery(usize),
    Sqlite(usize),
    /// A font-spec (PVEC_FONT), by its address.
    Font(usize),
    LispRecord(usize),
    BoolVector(usize),
    Finalizer(usize),
}

pub(crate) fn object_key(value: &Value) -> Option<ObjectKey> {
    Some(match value.kind() {
        Kind::Cons(cell) => ObjectKey::Cons(ConsCell::identity(&cell)),
        Kind::StringObject(state) => ObjectKey::String(state.identity()),
        Kind::Symbol(name) => ObjectKey::Symbol(name.identity_ptr()),
        Kind::Vector(vector) => ObjectKey::Vector(vector.identity()),
        Kind::SymbolWithPos(object) => ObjectKey::SymbolWithPos(object.identity()),
        Kind::Float(float) => ObjectKey::Float(float.identity_ptr()),
        Kind::BigInteger(integer) => ObjectKey::Bignum(integer.identity_ptr()),
        Kind::Integer(integer) => {
            if fixnum_word(integer).is_some() {
                return None;
            }
            ObjectKey::WideInteger(integer)
        }
        Kind::BuiltinFunc(name) => ObjectKey::Subr(name.id()),
        Kind::NativeFunction(function) => ObjectKey::NativeFunction(function.identity()),
        Kind::NativeCompUnit(unit) => ObjectKey::NativeCompUnit(unit.identity()),
        // lispsym's nil, t and Qunbound, which have kinds of their own:
        // symbols by their cells, as any other.
        Kind::Nil | Kind::T | Kind::Unbound => {
            ObjectKey::Symbol(value.tagged_symbol()?.identity_ptr())
        }
        // dump_object_needs_dumping_p: everything but a fixnum is queued,
        // and dump_object refuses what it cannot write.
        Kind::Closure(lambda) => ObjectKey::Lambda(lambda.identity()),
        Kind::Buffer(buffer) => ObjectKey::Buffer(buffer.id),
        Kind::Marker(marker) => ObjectKey::Marker(marker.identity()),
        Kind::Overlay(overlay) => ObjectKey::Overlay(overlay.identity()),
        Kind::CharTable(table) => ObjectKey::CharTable(table.identity()),
        Kind::HashTable(table) => ObjectKey::HashTable(table.identity()),
        Kind::SubCharTable(table) => ObjectKey::SubCharTable(table.identity()),
        Kind::Frame(id) => ObjectKey::Frame(id.identity()),
        Kind::Terminal(terminal) => ObjectKey::Terminal(terminal.identity()),
        Kind::Window(window) => ObjectKey::Window(window.identity()),
        Kind::Process(process) => ObjectKey::Process(process.identity()),
        Kind::Obarray(obarray) => ObjectKey::Obarray(obarray.identity()),
        Kind::WindowConfiguration(data) => ObjectKey::WindowConfiguration(data.identity()),
        Kind::Thread(thread) => ObjectKey::Thread(thread.identity()),
        Kind::Mutex(mutex) => ObjectKey::Mutex(mutex.identity()),
        Kind::CondVar(condvar) => ObjectKey::CondVar(condvar.identity()),
        Kind::ModuleFunction(function) => ObjectKey::ModuleFunction(function.identity()),
        Kind::UserPtr(pointer) => ObjectKey::UserPtr(pointer.identity()),
        Kind::TsParser(parser) => ObjectKey::TsParser(parser.identity()),
        Kind::TsNode(node) => ObjectKey::TsNode(node.identity()),
        Kind::TsCompiledQuery(query) => ObjectKey::TsCompiledQuery(query.identity()),
        Kind::Sqlite(object) => ObjectKey::Sqlite(object.identity()),
        Kind::Font(font) => ObjectKey::Font(font.identity()),
        Kind::LispRecord(record) => ObjectKey::LispRecord(record.identity()),
        Kind::BoolVector(vector) => ObjectKey::BoolVector(vector.identity()),
        Kind::Finalizer(object) => ObjectKey::Finalizer(object.identity()),
    })
}

/// pdumper.c's dump_builtin_symbol_p (726-729), SYMBOLP (object) &&
/// c_symbol_p (XSYMBOL (object)): the symbol VALUE names when its cell is
/// one of lispsym's, Qunbound's among them.
fn builtin_symbol(value: &Value) -> Option<SymbolName> {
    value
        .tagged_symbol()
        .filter(|symbol| symbol.cell().is_c_symbol())
}

/// dump_object_self_representing_p (pdumper.c 736-739): a fixnum, and a
/// symbol whose cell is lispsym's, whose word, the cell's offset from
/// lispsym, is the same in the image and in every process.
pub(crate) fn self_representing_word(value: &Value) -> Option<u64> {
    let value = crate::lisp::types::eq_dispatch(value);
    match value.kind() {
        Kind::Integer(integer) => fixnum_word(integer),
        _ => builtin_symbol(&value).map(|_| value.word() as u64),
    }
}

/// The state of a symbol the image maps in place, or None for one it
/// writes as a record: a symbol not builtin (an image names those, which
/// exist before it loads), whose name is a string of the string blocks,
/// whose state is its cell's (`SymbolCell::image_state') and which, if
/// its header says SYMBOL_INTERNED_IN_INITIAL_OBARRAY, the initial
/// obarray holds under its name (the loader files it there).  An
/// uninterned symbol and a private obarray's are mapped as pdumper.c's
/// dump_symbol writes them, their `interned' in the header.  (A lispsym
/// entry is neither: `dump_symbol' writes its cell to be copied.)
fn mapped_symbol_state(
    interp: &Interpreter,
    symbol: &crate::lisp::types::SymbolName,
) -> Option<u16> {
    if symbol.cell().is_builtin() {
        return None;
    }
    let state = symbol.cell().image_state();
    let name = symbol.lisp_name();
    let Kind::StringObject(string) = name.kind() else {
        return None;
    };
    (!string.is_empty_singleton()
        && (symbol.cell().interned() != crate::lisp::alloc::SymbolInterned::InInitialObarray
            || interp.standard_obarray_contains_object(symbol)))
    .then_some(state)
}

/// pdumper.c's DUMP_OBJECT_* states for an object `objects_dumped' knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObjectState {
    OnNormalQueue,
    OnColdQueue,
    OnCopiedQueue,
    OnHashTableQueue,
    Dumped(u32),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DumpFlags {
    pub(crate) dump_object_contents: bool,
    pub(crate) record_object_starts: bool,
    pub(crate) defer_cold_objects: bool,
    pub(crate) defer_copied_objects: bool,
    pub(crate) assert_already_seen: bool,
    pub(crate) pack_objects: bool,
    /// "We want to consolidate certain object types that we know are
    /// very likely to be modified": hash tables are written together.
    pub(crate) defer_hash_tables: bool,
}

enum Fixup {
    LispObject {
        offset: u32,
        value: Value,
    },
    /// DUMP_FIXUP_LISP_OBJECT_RAW: a raw pointer to a symbol's cell.
    LispObjectRaw {
        offset: u32,
        value: Value,
    },
    PtrDumpRaw {
        offset: u32,
        target: u32,
    },
    BignumData {
        offset: u32,
        value: Value,
    },
}

impl Fixup {
    fn offset(&self) -> u32 {
        match self {
            Fixup::LispObject { offset, .. }
            | Fixup::LispObjectRaw { offset, .. }
            | Fixup::PtrDumpRaw { offset, .. }
            | Fixup::BignumData { offset, .. } => *offset,
        }
    }
}

enum ColdOp {
    /// COLD_OP_OBJECT: a float.
    Float(Value),
    String(Value),
    Bignum(Value),
    /// COLD_OP_BUFFER: a buffer's text.
    Buffer(Value),
    /// COLD_OP_NATIVE_SUBR: a native subr's `symbol_name' and
    /// `native_c_name', which its words point at.
    NativeSubr {
        subr: Value,
        name: String,
        c_name: String,
    },
}

enum EmacsRelocPayload {
    Immediate(u64),
    Object(Value),
    /// RELOC_EMACS_COPY_FROM_DUMP: LENGTH bytes of the dump at OFFSET,
    /// lispsym's cells as `drain_copied_objects' wrote them.
    Copy {
        offset: u32,
        length: u32,
    },
}

/// What an Emacs relocation sets: a root slot, the lispsym entry at an
/// offset from lispsym (the emacs_offset of a copy), or a C variable,
/// by its image word (`eval::emacs_word', its emacs_offset).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EmacsTarget {
    Lispsym(u32),
    Root(u32),
    Variable(u64),
}

struct EmacsReloc {
    target: EmacsTarget,
    payload: EmacsRelocPayload,
}

/// pdumper.c:dump_queue: four tail queues, link weights and sequence
/// numbers.
#[derive(Default)]
struct DumpQueue {
    zero_weight_objects: VecDeque<Value>,
    one_weight_normal_objects: VecDeque<Value>,
    one_weight_strong_objects: VecDeque<Value>,
    fancy_weight_objects: VecDeque<Value>,
    /// `t' in GNU (a zero-weight object) is `None' here; otherwise the
    /// (basis, weight) pairs, newest first.
    link_weights: HashMap<ObjectKey, Option<Vec<(u32, i32)>>>,
    sequence_numbers: HashMap<ObjectKey, u32>,
    next_sequence_number: u32,
}

impl DumpQueue {
    fn new() -> Self {
        Self {
            next_sequence_number: 1,
            ..Self::default()
        }
    }

    fn is_empty(&self) -> bool {
        self.sequence_numbers.is_empty()
    }

    /// dump_queue_enqueue.
    fn enqueue(&mut self, key: ObjectKey, object: Value, basis: u32, weight: LinkWeight) {
        match self.link_weights.get_mut(&key) {
            None => {
                // Object is new.
                let weights = if weight == WEIGHT_NONE {
                    self.zero_weight_objects.push_front(object);
                    None
                } else if weight == WEIGHT_NORMAL {
                    self.one_weight_normal_objects.push_front(object);
                    Some(vec![(basis, weight.0)])
                } else {
                    self.one_weight_strong_objects.push_front(object);
                    Some(vec![(basis, weight.0)])
                };
                self.link_weights.insert(key, weights);
                self.sequence_numbers.insert(key, self.next_sequence_number);
                self.next_sequence_number += 1;
            }
            Some(weights) => {
                // Object was already on the queue.
                if weight != WEIGHT_NONE {
                    match weights {
                        None => {
                            // Previously zero weight: now a single weight,
                            // on the matching single-weight queue.
                            if weight == WEIGHT_NORMAL {
                                self.one_weight_normal_objects.push_front(object);
                            } else {
                                self.one_weight_strong_objects.push_front(object);
                            }
                            *weights = Some(vec![(basis, weight.0)]);
                        }
                        Some(list) => {
                            if list.len() == 1 {
                                self.fancy_weight_objects.push_front(object);
                            }
                            list.insert(0, (basis, weight.0));
                        }
                    }
                }
            }
        }
    }

    /// dump_calc_link_score.
    fn link_score(basis: u32, link_basis: u32, link_weight: i32) -> f32 {
        let distance = (basis - link_basis) as f32;
        let link_score = distance.powf(-0.2);
        link_score.powf(link_weight as f32 / 1000.0)
    }

    /// dump_queue_compute_score.
    fn compute_score(&self, key: ObjectKey, basis: u32) -> f32 {
        let mut score = 0.0;
        if let Some(Some(list)) = self.link_weights.get(&key) {
            for &(link_basis, link_weight) in list {
                score += Self::link_score(basis, link_basis, link_weight);
            }
        }
        score
    }

    fn sequence(&self, key: ObjectKey) -> i64 {
        self.sequence_numbers
            .get(&key)
            .map_or(-1, |sequence| i64::from(*sequence))
    }

    /// dump_queue_scan_fancy: the index of the best-scoring live entry.
    fn scan_fancy(&mut self, basis: u32) -> Option<(usize, f32)> {
        loop {
            let mut best: Option<(usize, f32)> = None;
            for (index, object) in self.fancy_weight_objects.iter().enumerate() {
                let key = object_key(object).expect("queued objects have identity");
                let score = self.compute_score(key, basis);
                if best.is_none_or(|(_, highest)| score >= highest) {
                    best = Some((index, score));
                }
            }
            let (index, score) = best?;
            let key = object_key(&self.fancy_weight_objects[index]).expect("identity");
            if self.sequence(key) < 0 {
                // Discard the stale object and scan again.
                self.fancy_weight_objects.remove(index);
                continue;
            }
            return Some((index, score));
        }
    }

    /// dump_queue_find_score_of_one_weight_queue: discards stale heads.
    fn score_of_one_weight_queue(
        queue: &mut VecDeque<Value>,
        sequences: &HashMap<ObjectKey, u32>,
        score_of: impl Fn(ObjectKey) -> f32,
    ) -> Option<(f32, i64)> {
        loop {
            let head = queue.front()?;
            let key = object_key(head).expect("queued objects have identity");
            match sequences.get(&key) {
                None => {
                    queue.pop_front();
                }
                Some(sequence) => return Some((score_of(key), i64::from(*sequence))),
            }
        }
    }

    /// dump_queue_dequeue.
    fn dequeue(&mut self, basis: u32) -> Value {
        let fancy = self.scan_fancy(basis).map(|(index, score)| {
            let key = object_key(&self.fancy_weight_objects[index]).expect("identity");
            (index, score, self.sequence(key))
        });
        let link_weights = &self.link_weights;
        let score_of = |key: ObjectKey| {
            let mut score = 0.0;
            if let Some(Some(list)) = link_weights.get(&key) {
                for &(link_basis, link_weight) in list {
                    score += Self::link_score(basis, link_basis, link_weight);
                }
            }
            score
        };
        let normal = Self::score_of_one_weight_queue(
            &mut self.one_weight_normal_objects,
            &self.sequence_numbers,
            score_of,
        );
        let strong = Self::score_of_one_weight_queue(
            &mut self.one_weight_strong_objects,
            &self.sequence_numbers,
            score_of,
        );
        let candidates = [
            fancy.map(|(_, score, sequence)| (score, sequence)),
            normal,
            strong,
        ];
        let mut best: Option<usize> = None;
        for (index, candidate) in candidates.iter().enumerate() {
            let Some((score, sequence)) = candidate else {
                continue;
            };
            let better = match best {
                None => true,
                Some(current) => {
                    let (best_score, best_sequence) = candidates[current].expect("chosen");
                    *score > best_score || (*score == best_score && *sequence < best_sequence)
                }
            };
            if better {
                best = Some(index);
            }
        }
        let result = match best {
            None => self
                .zero_weight_objects
                .pop_front()
                .expect("the dump queue is not empty"),
            Some(0) => {
                let (index, _, _) = fancy.expect("fancy candidate");
                self.fancy_weight_objects
                    .remove(index)
                    .expect("fancy entry")
            }
            Some(1) => self
                .one_weight_normal_objects
                .pop_front()
                .expect("normal head"),
            Some(_) => self
                .one_weight_strong_objects
                .pop_front()
                .expect("strong head"),
        };
        let key = object_key(&result).expect("identity");
        self.link_weights.remove(&key);
        self.sequence_numbers.remove(&key);
        result
    }
}

/// An unsupported object, reported as pdumper.c's
/// error_unsupported_dump_object does after printing the referrer paths.
pub(crate) struct UnsupportedObject {
    pub(crate) object: Value,
    pub(crate) message: String,
}

pub(crate) enum DumpError {
    Unsupported(UnsupportedObject),
    Lisp(LispError),
}

impl From<LispError> for DumpError {
    fn from(error: LispError) -> Self {
        DumpError::Lisp(error)
    }
}

pub(crate) struct DumpContext {
    pub(crate) header: DumpHeader,
    buf: Vec<u8>,
    offset: u32,
    max_offset: u32,
    objects_dumped: HashMap<ObjectKey, ObjectState>,
    dump_queue: DumpQueue,
    fixups: Vec<Fixup>,
    copied_queue: Vec<Value>,
    cold_queue: Vec<ColdOp>,
    /// Each relocation's offset and type.
    dump_relocs: [Vec<(u32, RelocType)>; RELOC_NUM_PHASES],
    object_starts: Vec<(u32, DumpType)>,
    emacs_relocs: Vec<EmacsReloc>,
    bignum_data: HashMap<ObjectKey, (u32, i64)>,
    deferred_hash_tables: Vec<Value>,
    /// Every hash table written, for the list `thaw_hash_tables' walks.
    hash_tables: Vec<Value>,
    pub(crate) flags: DumpFlags,
    /// The object being dumped (dump_object_start .. dump_object_finish).
    obj_offset: u32,
    end_heap: u32,
    pub(crate) number_hot_relocations: u32,
    pub(crate) number_discardable_relocations: u32,
    referrers: Option<HashMap<ObjectKey, Vec<Value>>>,
    current_referrer: Option<Value>,
    /// The running process's main thread (dump_object_emacs_ptr's
    /// main_thread_p): an object of the Emacs image, not the heap.
    main_thread: crate::lisp::eval::ThreadRef,
    /// The dump type each dumped object got, for the relocations that
    /// name it later (a record's type depends on its kind).
    object_types: HashMap<ObjectKey, DumpType>,
    /// The conses' words in the order they were dumped: written as the
    /// image's cons blocks once the other hot objects are
    /// (`write_cell_blocks'), each until then at its offset there plus
    /// `CONS_PROVISIONAL'.
    cons_cells: Vec<[u64; 2]>,
    /// The first cons block's offset, once the blocks are written.
    cons_blocks: Option<u32>,
    /// lisp.h's four words of each string in the order they were dumped,
    /// the singleton empty strings aside: written as the image's string
    /// blocks with the cons blocks, each until then at its offset there
    /// plus `STRING_PROVISIONAL'.
    string_cells: Vec<[u64; 4]>,
    /// The string blocks' offsets, from the first to just past the last
    /// cell, once the blocks are written.
    string_blocks: Option<(u32, u32)>,
    /// The vectors' words, as the heap holds them, where the image's
    /// vector blocks and large vectors hold them: written with the cons
    /// and string blocks, each vector until then at its offset there plus
    /// `VECTOR_PROVISIONAL' or `LARGE_VECTOR_PROVISIONAL'.
    vector_cells: crate::lisp::alloc::vectors::ImageVectorWriter,
    /// The first vector block's offset, once the vectors are written.
    vector_blocks: Option<u32>,
    /// The six words of each symbol the image maps in place, in the order
    /// they were dumped: written as the image's symbol blocks
    /// with the other blocks, each until then at its offset there plus
    /// `SYMBOL_PROVISIONAL'.
    symbol_cells: Vec<[u64; 6]>,
    /// The first symbol block's offset, once the symbols are written.
    symbol_blocks: Option<u32>,
}

/// The base of a cons's offset until the cons blocks are placed: above
/// every offset the rest of the image takes.
const CONS_PROVISIONAL: u32 = 1 << 30;
/// The base of a mapped symbol's offset until the symbol blocks are
/// placed: above every cons's provisional offset.
const SYMBOL_PROVISIONAL: u32 = CONS_PROVISIONAL + (1 << 29);
/// The base of a string's offset until the string blocks are placed:
/// above every cons's provisional offset.
const STRING_PROVISIONAL: u32 = 1 << 31;
/// The bases of a vector's offset until the vector blocks and the large
/// vectors are placed: above every string's provisional offset, each
/// below the next by `VECTOR_PROVISIONAL_SPAN'.
const VECTOR_PROVISIONAL: u32 = 3 << 30;
const LARGE_VECTOR_PROVISIONAL: u32 = VECTOR_PROVISIONAL + VECTOR_PROVISIONAL_SPAN;
const VECTOR_PROVISIONAL_SPAN: u32 = 1 << 29;

impl DumpContext {
    pub(crate) fn new(track_referrers: bool, main_thread: crate::lisp::eval::ThreadRef) -> Self {
        Self {
            header: DumpHeader::incomplete(),
            buf: Vec::new(),
            offset: 0,
            max_offset: 0,
            objects_dumped: HashMap::new(),
            dump_queue: DumpQueue::new(),
            fixups: Vec::new(),
            copied_queue: Vec::new(),
            cold_queue: Vec::new(),
            dump_relocs: [Vec::new(), Vec::new(), Vec::new()],
            object_starts: Vec::new(),
            emacs_relocs: Vec::new(),
            bignum_data: HashMap::new(),
            deferred_hash_tables: Vec::new(),
            hash_tables: Vec::new(),
            // Fdump_emacs_portable's initial flags.
            flags: DumpFlags {
                dump_object_contents: true,
                record_object_starts: true,
                defer_cold_objects: true,
                defer_copied_objects: true,
                defer_hash_tables: true,
                assert_already_seen: false,
                pack_objects: false,
            },
            obj_offset: 0,
            end_heap: 0,
            number_hot_relocations: 0,
            number_discardable_relocations: 0,
            referrers: track_referrers.then(HashMap::new),
            current_referrer: None,
            main_thread,
            object_types: HashMap::new(),
            cons_cells: Vec::new(),
            cons_blocks: None,
            string_cells: Vec::new(),
            string_blocks: None,
            vector_cells: Default::default(),
            vector_blocks: None,
            symbol_cells: Vec::new(),
            symbol_blocks: None,
        }
    }

    /// dump_object_emacs_ptr (pdumper.c 931-943): objects that live in
    /// the Emacs image rather than the Lisp heap: a built-in function, a
    /// symbol whose cell is lispsym's (dump_builtin_symbol_p) and the
    /// main thread.
    fn in_emacs_image(&self, value: &Value) -> bool {
        match value.kind() {
            Kind::BuiltinFunc(_) => true,
            Kind::Thread(thread) => thread == self.main_thread,
            _ => builtin_symbol(value).is_some(),
        }
    }

    /// The dump type an object's record got, for a relocation naming it.
    fn dump_type_of(&self, value: &Value) -> DumpType {
        if let Some(kind) = object_key(value).and_then(|key| self.object_types.get(&key)) {
            return *kind;
        }
        match value.kind() {
            Kind::Cons(_) => DumpType::Cons,
            Kind::StringObject(state) if state.is_empty_singleton() => DumpType::EmptyString,
            Kind::StringObject(_) => DumpType::String,
            Kind::Symbol(_) => DumpType::Symbol,
            Kind::Vector(vector) if vector.len() == 0 => DumpType::ZeroVector,
            Kind::Vector(_) => DumpType::Vector,
            Kind::LispRecord(_) => DumpType::LispRecord,
            Kind::Font(_) => DumpType::Font,
            Kind::Float(_) => DumpType::Float,
            Kind::BigInteger(_) | Kind::Integer(_) => DumpType::Bignum,
            Kind::BuiltinFunc(_) => DumpType::Subr,
            Kind::NativeFunction(_) => DumpType::NativeSubr,
            Kind::NativeCompUnit(_) => DumpType::NativeCompUnit,
            Kind::Closure(_) => DumpType::Closure,
            Kind::CharTable(_) => DumpType::CharTable,
            Kind::HashTable(_) => DumpType::HashTable,
            Kind::SubCharTable(_) => DumpType::SubCharTable,
            Kind::Thread(thread) if thread == self.main_thread => DumpType::MainThread,
            Kind::Obarray(_) => DumpType::Obarray,
            Kind::Buffer(_) => DumpType::Buffer,
            Kind::Marker(_) => DumpType::Marker,
            Kind::Overlay(_) => DumpType::Overlay,
            Kind::Finalizer(_) => DumpType::Finalizer,
            Kind::Frame(_) => DumpType::Frame,
            Kind::Terminal(_) => DumpType::Terminal,
            Kind::Window(_) => DumpType::Window,
            Kind::Process(_) => DumpType::Process,
            _ => panic!("no dump type recorded for {value:?}"),
        }
    }

    pub(crate) fn offset(&self) -> u32 {
        self.offset
    }

    pub(crate) fn buffer(&self) -> &[u8] {
        &self.buf[..self.max_offset as usize]
    }

    // ----- Buffer primitives -----

    /// dump_write.
    pub(crate) fn write(&mut self, bytes: &[u8]) -> Result<(), DumpError> {
        assert_eq!(self.obj_offset, 0, "dump_write during an object");
        assert!(self.flags.dump_object_contents);
        let end = self.offset as usize + bytes.len();
        if end > DUMP_OFF_MAX || end > CONS_PROVISIONAL as usize {
            return Err(LispError::Signal("dump file too large".into()).into());
        }
        if self.buf.len() < end {
            self.buf.resize(end, 0);
        }
        self.buf[self.offset as usize..end].copy_from_slice(bytes);
        self.offset = end as u32;
        self.max_offset = self.max_offset.max(self.offset);
        Ok(())
    }

    fn write_word(&mut self, word: u64) -> Result<(), DumpError> {
        self.write(&word.to_le_bytes())
    }

    /// dump_seek.
    fn seek(&mut self, offset: u32) {
        assert_eq!(self.obj_offset, 0, "dump_seek during an object");
        self.offset = offset;
    }

    /// dump_write_zero.
    fn write_zero(&mut self, nbytes: usize) -> Result<(), DumpError> {
        let zeros = vec![0_u8; nbytes];
        self.write(&zeros)
    }

    /// dump_align_output.
    pub(crate) fn align_output(&mut self, alignment: usize) -> Result<(), DumpError> {
        let rem = self.offset as usize % alignment;
        if rem != 0 {
            self.write_zero(alignment - rem)?;
        }
        Ok(())
    }

    /// dump_object_start: one object at a time, aligned unless packing.
    fn object_start(&mut self) -> Result<u32, DumpError> {
        assert_eq!(self.obj_offset, 0, "nested dump_object_start");
        let alignment = if self.flags.pack_objects {
            1
        } else {
            DUMP_ALIGNMENT
        };
        if self.flags.dump_object_contents {
            self.align_output(alignment)?;
        }
        self.obj_offset = self.offset;
        Ok(self.offset)
    }

    /// dump_object_finish: write the record words.
    fn object_finish(&mut self, words: &[u64]) -> Result<u32, DumpError> {
        let offset = self.obj_offset;
        assert!(offset > 0);
        assert_eq!(offset, self.offset, "no intervening writes");
        self.obj_offset = 0;
        if self.flags.dump_object_contents {
            let mut bytes = Vec::with_capacity(words.len() * 8);
            for word in words {
                bytes.extend_from_slice(&word.to_le_bytes());
            }
            self.write(&bytes)?;
        }
        Ok(offset)
    }

    // ----- Object bookkeeping -----

    /// dump_recall_object.
    pub(crate) fn recall_object(&self, value: &Value) -> Option<ObjectState> {
        object_key(value).and_then(|key| self.objects_dumped.get(&key).copied())
    }

    fn remember_object(&mut self, value: &Value, state: ObjectState) {
        let key = object_key(value).expect("remembered objects have identity");
        self.objects_dumped.insert(key, state);
    }

    fn tracking_referrers(&self) -> bool {
        self.referrers.is_some()
    }

    fn set_referrer(&mut self, referrer: Value) {
        if self.tracking_referrers() {
            self.current_referrer = Some(referrer);
        }
    }

    fn clear_referrer(&mut self) {
        self.current_referrer = None;
    }

    /// dump_note_reachable.
    fn note_reachable(&mut self, value: &Value) {
        let Some(referrers) = self.referrers.as_mut() else {
            return;
        };
        let Some(referrer) = self.current_referrer else {
            return;
        };
        let Some(key) = object_key(value) else {
            return;
        };
        let list = referrers.entry(key).or_default();
        if !list.iter().any(|known| values_eq(known, &referrer)) {
            list.push(referrer);
        }
    }

    /// print_paths_to_root, through the interpreter's printer.
    /// Every referrer the context recorded: GNU's ctx->referrers is a
    /// Lisp hash table in Fdump_emacs_portable's frame, which the stack's
    /// scan marks while print_paths_to_root's Fprin1_to_string runs Lisp.
    pub(crate) fn referrer_values(&self) -> Vec<Value> {
        self.referrers
            .iter()
            .flat_map(|referrers| referrers.values().flatten().copied())
            .collect()
    }

    pub(crate) fn print_paths_to_root(
        &self,
        interp: &mut Interpreter,
        env: &mut crate::lisp::types::Env,
        object: &Value,
    ) {
        // print_paths_to_root_1 recurses without a guard; a referrer cycle
        // would never end here, so each object's paths are printed once.
        fn walk(
            ctx: &DumpContext,
            interp: &mut Interpreter,
            env: &mut crate::lisp::types::Env,
            object: &Value,
            level: usize,
            visited: &mut std::collections::HashSet<ObjectKey>,
        ) {
            let Some(referrers) = ctx.referrers.as_ref() else {
                return;
            };
            let Some(key) = object_key(object) else {
                return;
            };
            if !visited.insert(key) {
                return;
            }
            let Some(list) = referrers.get(&key) else {
                return;
            };
            for referrer in list {
                let printed = crate::lisp::native_comp::call_c_primitive(
                    interp,
                    env,
                    "prin1-to-string",
                    std::slice::from_ref(referrer),
                )
                .ok()
                .and_then(|value| string_like(&value).map(|string| string.text))
                .unwrap_or_default();
                crate::errprintln!("{}{printed}", " ".repeat(level));
                walk(ctx, interp, env, referrer, level + 1, visited);
            }
        }
        walk(
            self,
            interp,
            env,
            object,
            0,
            &mut std::collections::HashSet::new(),
        );
    }

    fn unsupported(&self, object: &Value, message: &str) -> DumpError {
        DumpError::Unsupported(UnsupportedObject {
            object: *object,
            message: message.to_string(),
        })
    }

    /// dump_remember_cold_op.
    fn remember_cold_op(&mut self, op: ColdOp) {
        if self.flags.dump_object_contents {
            self.cold_queue.push(op);
        }
    }

    /// dump_reloc_dump_to_dump_ptr_raw / dump_reloc_dump_to_dump_lv /
    /// dump_reloc_dump_to_emacs_lv (early phase).
    fn push_dump_reloc(&mut self, offset: u32, kind: RelocType) {
        if self.flags.dump_object_contents {
            self.dump_relocs[EARLY_RELOCS].push((offset, kind));
        }
    }

    /// dump_remember_fixup_lv.
    fn remember_fixup_lv(&mut self, offset: u32, value: Value) {
        if self.flags.dump_object_contents {
            self.fixups.push(Fixup::LispObject { offset, value });
        }
    }

    /// dump_remember_fixup_ptr_raw.
    fn remember_fixup_ptr_raw(&mut self, offset: u32, target: u32) {
        if !self.flags.dump_object_contents {
            return;
        }
        // No relocations into the to-be-copied region.
        assert!(
            self.header.discardable_start == 0
                || target < self.header.discardable_start
                || (self.header.cold_start != 0 && target >= self.header.cold_start)
        );
        self.fixups.push(Fixup::PtrDumpRaw { offset, target });
    }

    /// dump_enqueue_object.
    fn enqueue_object(&mut self, value: &Value, weight: LinkWeight) {
        if let Some(key) = object_key(value) {
            let state = self.objects_dumped.get(&key).copied();
            let already_dumped = matches!(state, Some(ObjectState::Dumped(_)));
            if self.flags.assert_already_seen {
                // "We should have already fully scanned these objects,
                // so assert that we're not adding more entries to the
                // dump queue" (pdumper.c 3399-3401, the copied drain's;
                // the cold drain's, 3543-3546, "die if an object points
                // to something we haven't seen"): the object is one the
                // dump has seen, dumped or on whatever queue.  GNU's own
                // test is `eassert (already_dumped_object)', that is
                // state > DUMP_OBJECT_NOT_SEEN (1345-1347), which a
                // float on the cold queue, a negative state, fails in a
                // build with checking when a lispsym cell written in the
                // copied drain names it; a GNU built without checking,
                // as the release is, never runs it.  Nothing is enqueued
                // for such an object below, as GNU's code after the
                // eassert enqueues none.
                assert!(state.is_some(), "object enqueued after the scan");
            }
            if !already_dumped {
                let state = match state {
                    None => {
                        self.objects_dumped.insert(key, ObjectState::OnNormalQueue);
                        ObjectState::OnNormalQueue
                    }
                    Some(state) => state,
                };
                // Multiple enqueue calls can increase the object's weight.
                if state == ObjectState::OnNormalQueue {
                    self.dump_queue.enqueue(key, *value, self.offset, weight);
                }
            }
        }
        // Always remember the path to this object.
        self.note_reachable(value);
    }

    /// dump_emacs_reloc_to_lv: a root slot of the process, or a C
    /// variable, gets VALUE.
    fn emacs_reloc_to_lv(&mut self, target: EmacsTarget, value: &Value) {
        if let Some(word) = self_representing_word(value) {
            if self.flags.dump_object_contents {
                self.emacs_relocs.push(EmacsReloc {
                    target,
                    payload: EmacsRelocPayload::Immediate(word),
                });
            }
            return;
        }
        if self.flags.dump_object_contents {
            self.emacs_relocs.push(EmacsReloc {
                target,
                payload: EmacsRelocPayload::Object(*value),
            });
        }
        self.enqueue_object(value, WEIGHT_NONE);
    }

    /// lread.c's defvar_lisp staticpro's each DEFVAR_LISP's variable,
    /// which dump_roots writes as an emacs relocation of its address.
    fn dump_lisp_variables(&mut self, interp: &Interpreter) {
        for (offset, value) in interp.dump_lisp_variables() {
            let offset = i32::try_from(offset).expect("a C variable's offset");
            let word =
                crate::lisp::eval::emacs_word(crate::lisp::eval::EmacsBasis::Variables, offset);
            self.emacs_reloc_to_lv(EmacsTarget::Variable(word), &value);
        }
    }

    /// dump_fwd's forward of SYMBOL, whose C variable HEADER says it
    /// forwards to: the image word of the variable, or of the word holding
    /// current_kboard, which a RELOC_DUMP_TO_EMACS_PTR_RAW relocates;
    /// none for any other symbol.
    fn forward_word(
        &self,
        interp: &Interpreter,
        symbol: &crate::lisp::types::SymbolName,
        header: u32,
    ) -> Option<u64> {
        use crate::lisp::eval::CPlace;
        let place = match crate::lisp::alloc::header_forwards(header) {
            (true, _) => CPlace::Variable(symbol.cell().forward()?),
            (_, true) => CPlace::CurrentKboard(std::ptr::NonNull::from(
                interp.c_variables.current_kboard_cell(),
            )),
            _ => return None,
        };
        Some(
            interp
                .emacs_word_of(place)
                .expect("a forward names a C variable of the process or its editor"),
        )
    }

    /// dump_fwd_int and dump_fwd_bool: the value of the int or bool C
    /// variable SYMBOL forwards to, an immediate emacs relocation of the
    /// variable's address.  A DEFVAR_LISP's is staticpro'd, which
    /// dump_roots writes (dump_fwd_obj writes none for it).
    fn dump_fwd_value(&mut self, interp: &Interpreter, symbol: &crate::lisp::types::SymbolName) {
        use crate::lisp::alloc::LispFwd;
        use std::sync::atomic::Ordering;
        let Some(fwd) = symbol.cell().forward() else {
            return;
        };
        if !self.flags.dump_object_contents {
            return;
        }
        // SAFETY: a forward names a live variable (`LispFwd').
        let word = unsafe {
            match fwd {
                LispFwd::Obj(_) => return,
                LispFwd::Int(cell) => cell.as_ref().get() as u64,
                LispFwd::Counter(counter) => counter.load(Ordering::Relaxed) as u64,
                LispFwd::Bool(cell) => u64::from(cell.as_ref().get()),
                LispFwd::StaticBool(flag) => u64::from(flag.load(Ordering::Relaxed)),
            }
        };
        let target = interp
            .emacs_word_of(crate::lisp::eval::CPlace::Variable(fwd))
            .expect("a forward names a C variable of the process or its editor");
        self.emacs_relocs.push(EmacsReloc {
            target: EmacsTarget::Variable(target),
            payload: EmacsRelocPayload::Immediate(word),
        });
    }

    /// dump_field_lv: word INDEX of the record starting at START names
    /// VALUE.  Self-representing values are written directly; anything
    /// else gets a fixup resolved after the target is dumped.
    fn field_lv(
        &mut self,
        start: u32,
        words: &mut [u64],
        index: usize,
        value: &Value,
        weight: LinkWeight,
    ) {
        assert!(self.obj_offset > 0);
        if let Some(word) = self_representing_word(value) {
            words[index] = word;
            return;
        }
        words[index] = FIXUP_PLACEHOLDER;
        let field_offset = start + (index * 8) as u32;
        self.remember_fixup_lv(field_offset, *value);
        self.enqueue_object(value, weight);
    }

    /// dump_field_lv_rawptr of a field that points at the cell of the
    /// symbol VALUE: never a self-representing word, since a raw pointer
    /// to one of lispsym's cells is an address in the executable, which a
    /// relocation names (`do_fixups').
    fn field_lv_rawptr_symbol(
        &mut self,
        start: u32,
        words: &mut [u64],
        index: usize,
        value: &Value,
        weight: LinkWeight,
    ) {
        assert!(self.obj_offset > 0);
        words[index] = FIXUP_PLACEHOLDER;
        if self.flags.dump_object_contents {
            self.fixups.push(Fixup::LispObjectRaw {
                offset: start + (index * 8) as u32,
                value: *value,
            });
        }
        self.enqueue_object(value, weight);
    }

    // ----- Roots -----

    /// dump_roots: the interpreter's root slots and the obarray.
    pub(crate) fn dump_roots(&mut self, interp: &Interpreter) -> Result<(), DumpError> {
        interp
            .dump_transient_roots_check()
            .map_err(|message| DumpError::Lisp(LispError::Signal(message)))?;
        self.dump_lispsym_roots();
        self.set_referrer(Value::string("emacs root"));
        if let Some(value) = interp.modules.global_root() {
            // GNU's global-reference table contains PVEC_OTHER handles,
            // which the portable dumper refuses even for plain Lisp values.
            return Err(self.unsupported(value, "module global reference"));
        }
        for (slot, value) in interp.dump_root_values() {
            self.emacs_reloc_to_lv(EmacsTarget::Root(slot as u32), &value);
        }
        self.dump_lisp_variables(interp);
        self.set_referrer(Value::string("built-in symbol list"));
        self.emacs_reloc_to_lv(
            EmacsTarget::Root(RootSlot::Obarray as u32),
            &interp.standard_obarray_value(),
        );
        self.clear_referrer();
        self.dump_finalizer_list_heads(interp)
    }

    /// alloc.c's visit_static_gc_roots over lispsym (6381-6385), its
    /// first roots after the buffers' two, as pdumper.c's
    /// dump_root_visitor takes a GC_ROOT_C_SYMBOL (1702-1716): every
    /// entry is enqueued, to be dumped with the other objects that are
    /// copied into Emacs (`dump_object' defers it to the copied queue).
    /// `dump_roots' and `dump_explicit_roots' call it before their other
    /// roots.
    fn dump_lispsym_roots(&mut self) {
        if self.tracking_referrers() {
            self.current_referrer = Some(Value::string("built-in symbol list"));
        }
        for index in 0..crate::lisp::alloc::LISPSYM_SIZE {
            let symbol = SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index));
            self.enqueue_object(&Value::Symbol(symbol), WEIGHT_NONE);
        }
        self.clear_referrer();
    }

    /// dump_finalizer_list_head_ptr for `finalizers.prev', `.next' and
    /// the doomed list's: a head that points at a finalizer object gets a
    /// root relocation to that object's record; a head that points back
    /// at its own sentinel gets none.  `doomed_finalizers' is empty here:
    /// Fdump_emacs_portable collected until no finalizer ran.
    fn dump_finalizer_list_heads(&mut self, interp: &Interpreter) -> Result<(), DumpError> {
        if interp.doomed_finalizers_pending() {
            return Err(
                LispError::Signal("doomed finalizers are pending at dump time".into()).into(),
            );
        }
        let objects = interp.finalizer_objects();
        self.set_referrer(Value::string("emacs root"));
        if let Some(last) = objects.last() {
            self.emacs_reloc_to_lv(
                EmacsTarget::Root(RootSlot::FinalizersPrev as u32),
                &Value::Finalizer(*last),
            );
        }
        if let Some(first) = objects.first() {
            self.emacs_reloc_to_lv(
                EmacsTarget::Root(RootSlot::FinalizersNext as u32),
                &Value::Finalizer(*first),
            );
        }
        self.clear_referrer();
        Ok(())
    }

    /// dump_roots for an explicit root list (the round-trip controls): the
    /// given slots, after lispsym's entries as always.
    #[cfg(test)]
    pub(crate) fn dump_explicit_roots(
        &mut self,
        interp: &Interpreter,
        roots: &[(RootSlot, Value)],
    ) -> Result<(), DumpError> {
        self.dump_lispsym_roots();
        self.set_referrer(Value::string("emacs root"));
        for (slot, value) in roots {
            self.emacs_reloc_to_lv(EmacsTarget::Root(*slot as u32), value);
        }
        // The C variables every image carries, which a process made for
        // an image starts as static storage: the DEFVAR_LISPs' (dump_roots)
        // and the evaluator's ints and bools, as dump_fwd writes them
        // through their symbols, which these roots need not reach.
        self.dump_lisp_variables(interp);
        if self.flags.dump_object_contents {
            for (offset, word) in interp.c_variables.scalar_variables() {
                let offset = i32::try_from(offset).expect("a C variable's offset");
                let target =
                    crate::lisp::eval::emacs_word(crate::lisp::eval::EmacsBasis::Variables, offset);
                self.emacs_relocs.push(EmacsReloc {
                    target: EmacsTarget::Variable(target),
                    payload: EmacsRelocPayload::Immediate(word),
                });
            }
        }
        self.clear_referrer();
        self.dump_finalizer_list_heads(interp)
    }

    // ----- dump_object and the per-type writers -----

    /// dump_object.
    pub(crate) fn dump_object(
        &mut self,
        interp: &Interpreter,
        object: &Value,
    ) -> Result<ObjectState, DumpError> {
        if let Some(state @ ObjectState::Dumped(_)) = self.recall_object(object) {
            return Ok(state);
        }
        let state = self.recall_object(object);

        let cold = matches!(object.kind(), Kind::Float(_));
        if cold && self.flags.defer_cold_objects {
            if state != Some(ObjectState::OnColdQueue) {
                assert!(matches!(state, None | Some(ObjectState::OnNormalQueue)));
                self.remember_object(object, ObjectState::OnColdQueue);
                self.remember_cold_op(ColdOp::Float(*object));
            }
            return Ok(ObjectState::OnColdQueue);
        }

        if self.in_emacs_image(object) && self.flags.defer_copied_objects {
            if state != Some(ObjectState::OnCopiedQueue) {
                assert!(matches!(state, None | Some(ObjectState::OnNormalQueue)));
                // Scan and enqueue the referents now, dump the object later.
                let old_flags = self.flags;
                self.flags.dump_object_contents = false;
                self.flags.defer_copied_objects = false;
                self.dump_object(interp, object)?;
                self.flags = old_flags;
                self.remember_object(object, ObjectState::OnCopiedQueue);
                self.copied_queue.push(*object);
            }
            return Ok(ObjectState::OnCopiedQueue);
        }

        // dump_hash_table's deferral: scan the table's referents now, write
        // the table with the others once the normal queue is drained.
        if is_hash_table(interp, object) && self.flags.defer_hash_tables {
            if state != Some(ObjectState::OnHashTableQueue) {
                assert!(matches!(state, None | Some(ObjectState::OnNormalQueue)));
                self.clear_referrer();
                let old_flags = self.flags;
                self.flags.dump_object_contents = false;
                self.flags.defer_hash_tables = false;
                self.dump_object(interp, object)?;
                self.flags = old_flags;
                self.remember_object(object, ObjectState::OnHashTableQueue);
                self.deferred_hash_tables.push(*object);
            }
            return Ok(ObjectState::OnHashTableQueue);
        }

        // Object needs to be dumped.
        self.set_referrer(*object);
        let (offset, kind) = match object.kind() {
            Kind::StringObject(_) => self.dump_string(interp, object)?,
            Kind::Vector(vector) => self.dump_vector(&vector)?,
            // A symbol, lispsym's nil, t and Qunbound among them.
            Kind::Symbol(_) | Kind::Nil | Kind::T | Kind::Unbound => {
                (self.dump_symbol(interp, object)?, DumpType::Symbol)
            }
            Kind::Cons(cell) => (self.dump_cons(&cell)?, DumpType::Cons),
            Kind::Float(_) => unreachable!("a float is written with the float blocks"),
            Kind::BigInteger(_) | Kind::Integer(_) => (self.dump_bignum(object)?, DumpType::Bignum),
            Kind::BuiltinFunc(name) => (self.dump_subr(&name)?, DumpType::Subr),
            Kind::NativeCompUnit(unit) => {
                (self.dump_native_comp_unit(unit)?, DumpType::NativeCompUnit)
            }
            Kind::NativeFunction(function) => (
                self.dump_native_function(function, object)?,
                DumpType::NativeSubr,
            ),
            Kind::Closure(lambda) => (self.dump_closure(&lambda)?, DumpType::Closure),
            Kind::CharTable(table) => (self.dump_char_table(table)?, DumpType::CharTable),
            Kind::HashTable(table) => (self.dump_hash_table(table, object)?, DumpType::HashTable),
            Kind::SubCharTable(table) => (self.dump_sub_char_table(table)?, DumpType::SubCharTable),
            Kind::Obarray(obarray) => (self.dump_obarray(interp, obarray)?, DumpType::Obarray),
            Kind::LispRecord(record) => (self.dump_lisp_record(record)?, DumpType::LispRecord),
            // PVEC_FONT: dump_vectorlike_generic of a font-spec.
            Kind::Font(font) => {
                let props = font.props().collect::<Vec<_>>();
                (
                    self.dump_vector_cell(font.identity(), &[], &props, WEIGHT_STRONG)?,
                    DumpType::Font,
                )
            }
            Kind::BoolVector(vector) => (self.dump_bool_vector(vector)?, DumpType::BoolVector),
            Kind::Buffer(buffer) => (
                self.dump_buffer(interp, buffer.id, object)?,
                DumpType::Buffer,
            ),
            Kind::Marker(marker) => (self.dump_marker(marker)?, DumpType::Marker),
            Kind::Overlay(overlay) => (self.dump_overlay(overlay)?, DumpType::Overlay),
            Kind::Finalizer(finalizer) => (self.dump_finalizer(finalizer)?, DumpType::Finalizer),
            // PVEC_FRAME, PVEC_TERMINAL, PVEC_WINDOW: dump_nilled_pseudovec.
            Kind::Frame(_) => (self.dump_nilled_pseudovec()?, DumpType::Frame),
            Kind::Terminal(_) => (self.dump_nilled_pseudovec()?, DumpType::Terminal),
            Kind::Window(_) => (self.dump_nilled_pseudovec()?, DumpType::Window),
            // PVEC_PROCESS likewise: its header, every Lisp field nil and
            // its C part zero.
            Kind::Process(_) => (self.dump_nilled_pseudovec()?, DumpType::Process),
            // pdumper.c:dump_vectorlike rejects PVEC_SYMBOL_WITH_POS.
            Kind::SymbolWithPos(_) => return Err(self.unsupported(object, "pseudovector type 6")),
            // And PVEC_WINDOW_CONFIGURATION.
            Kind::WindowConfiguration(_) => {
                return Err(self.unsupported(object, "pseudovector type 17"));
            }
            // Its PVEC_THREAD arm keeps the main thread alone, as
            // DUMP_OBJECT_IS_RUNTIME_MAGIC; PVEC_MUTEX and PVEC_CONDVAR
            // it refuses.
            Kind::Thread(thread) if thread == self.main_thread => {
                (self.dump_main_thread()?, DumpType::MainThread)
            }
            Kind::Thread(_) => return Err(self.unsupported(object, "pseudovector type 22")),
            Kind::Mutex(_) => return Err(self.unsupported(object, "pseudovector type 23")),
            Kind::CondVar(_) => return Err(self.unsupported(object, "pseudovector type 24")),
            // And PVEC_USER_PTR and PVEC_MODULE_FUNCTION.
            Kind::UserPtr(_) => return Err(self.unsupported(object, "pseudovector type 8")),
            Kind::ModuleFunction(_) => {
                return Err(self.unsupported(object, "pseudovector type 25"));
            }
            // And PVEC_TS_PARSER, PVEC_TS_NODE, PVEC_TS_COMPILED_QUERY and
            // PVEC_SQLITE.
            Kind::TsParser(_) => return Err(self.unsupported(object, "pseudovector type 27")),
            Kind::TsNode(_) => return Err(self.unsupported(object, "pseudovector type 28")),
            Kind::TsCompiledQuery(_) => {
                return Err(self.unsupported(object, "pseudovector type 29"));
            }
            Kind::Sqlite(_) => return Err(self.unsupported(object, "pseudovector type 30")),
        };
        self.clear_referrer();

        if self.flags.dump_object_contents {
            assert_eq!(offset as usize % DUMP_ALIGNMENT, 0);
            self.remember_object(object, ObjectState::Dumped(offset));
            if let Some(key) = object_key(object) {
                self.object_types.insert(key, kind);
            }
            // A cons, a string or a vector is found by its offset in the
            // image's blocks, which the header locates (its provisional
            // offset says it is one); the starts are the other objects'.
            if self.flags.record_object_starts && offset < CONS_PROVISIONAL {
                assert!(!self.flags.pack_objects);
                self.object_starts.push((offset, kind));
            }
        }
        Ok(ObjectState::Dumped(offset))
    }

    /// dump_cons: car (strong) and cdr (normal).  The cell is the next of
    /// the image's cons blocks, whose words wait in `cons_cells' until the
    /// blocks are written after the other hot objects; until then its
    /// offset is provisional (see `CONS_PROVISIONAL').
    fn dump_cons(&mut self, cell: &crate::lisp::types::SharedCons) -> Result<u32, DumpError> {
        assert_eq!(self.obj_offset, 0, "nested dump_object_start");
        assert!(
            self.cons_blocks.is_none() || !self.flags.dump_object_contents,
            "a cons dumped after the cons blocks were written"
        );
        let index = self.cons_cells.len();
        let start = CONS_PROVISIONAL
            + u32::try_from(crate::lisp::alloc::image_cons_offset(index))
                .ok()
                .filter(|offset| *offset < SYMBOL_PROVISIONAL - CONS_PROVISIONAL)
                .ok_or_else(|| LispError::Signal("dump file too large".into()))?;
        let mut words = [0_u64; 2];
        let car = Value::Cons(*cell).car()?;
        let cdr = Value::Cons(*cell).cdr()?;
        self.obj_offset = start;
        self.field_lv(start, &mut words, 0, &car, WEIGHT_STRONG);
        self.field_lv(start, &mut words, 1, &cdr, WEIGHT_NORMAL);
        self.obj_offset = 0;
        if self.flags.dump_object_contents {
            // The cell's words as the heap holds them, a self-representing
            // word being the heap's: the loader writes only the words its
            // relocations name.
            self.cons_cells.push(words);
        }
        Ok(start)
    }

    /// The image's cons, string and vector blocks and its large vectors,
    /// at block-aligned offsets at the end of the hot section: each cons
    /// block's metadata (zero; the loader sets its bits) and cells, the last
    /// block's unused cells zero, then the strings' cells, lisp.h's four
    /// words of each (the loader makes the rest), the last block's unused
    /// cells zero, then the vector blocks, each its vectors as the heap
    /// holds them and a free vector after them (its marks zero; the loader
    /// sets them), and the large vectors after them, each with its mark's
    /// word.  Every offset remembered for one of these objects, or for a
    /// field of one, becomes its place in the image.
    pub(crate) fn write_cell_blocks(&mut self) -> Result<(), DumpError> {
        assert!(
            self.cons_blocks.is_none()
                && self.string_blocks.is_none()
                && self.vector_blocks.is_none()
                && self.symbol_blocks.is_none(),
            "cell blocks written twice"
        );
        let count = self.cons_cells.len();
        self.align_output(crate::lisp::alloc::CONS_BLOCK_BYTES)?;
        let start = self.offset;
        let bytes = crate::lisp::alloc::image_cons_bytes(count);
        if start as usize + bytes > CONS_PROVISIONAL as usize {
            return Err(LispError::Signal("dump file too large".into()).into());
        }
        let mut blocks = vec![0_u8; bytes];
        for (index, words) in self.cons_cells.iter().enumerate() {
            let at = crate::lisp::alloc::image_cons_offset(index);
            blocks[at..at + 8].copy_from_slice(&words[0].to_le_bytes());
            blocks[at + 8..at + 16].copy_from_slice(&words[1].to_le_bytes());
        }
        self.write(&blocks)?;
        self.cons_blocks = Some(start);
        self.header.cons_blocks = TableLocator {
            offset: start,
            nr_entries: u32::try_from(count).expect("cons count fits a word"),
        };
        self.cons_cells = Vec::new();

        let count = self.string_cells.len();
        self.align_output(crate::lisp::alloc::IMAGE_STRING_BLOCK_BYTES)?;
        let strings = self.offset;
        let mut blocks = vec![0_u8; crate::lisp::alloc::image_string_bytes(count)];
        for (index, words) in self.string_cells.iter().enumerate() {
            let at = crate::lisp::alloc::image_string_offset(index);
            for (word, value) in words.iter().enumerate() {
                blocks[at + 8 * word..at + 8 * (word + 1)].copy_from_slice(&value.to_le_bytes());
            }
        }
        self.write(&blocks)?;
        let cells_end = count.checked_sub(1).map_or(0, |last| {
            crate::lisp::alloc::image_string_offset(last) + crate::lisp::alloc::STRING_CELL_BYTES
        });
        self.string_blocks = Some((strings, strings + cells_end as u32));
        self.header.string_blocks = TableLocator {
            offset: strings,
            nr_entries: u32::try_from(count).expect("string count fits a word"),
        };
        self.string_cells = Vec::new();

        let (blocks, block_count, large, large_count) =
            std::mem::take(&mut self.vector_cells).finish();
        self.align_output(crate::lisp::alloc::vectors::IMAGE_VECTOR_BLOCK_BYTES)?;
        let vectors = self.offset;
        let bytes = |words: &[u64]| {
            words
                .iter()
                .flat_map(|word| word.to_le_bytes())
                .collect::<Vec<_>>()
        };
        self.write(&bytes(&blocks))?;
        let large_vectors = self.offset;
        self.write(&bytes(&large))?;
        self.vector_blocks = Some(vectors);
        self.header.vector_blocks = TableLocator {
            offset: vectors,
            nr_entries: u32::try_from(block_count).expect("block count fits a word"),
        };
        self.header.large_vectors = TableLocator {
            offset: large_vectors,
            nr_entries: u32::try_from(large_count).expect("vector count fits a word"),
        };

        // The mapped symbols' cells, lisp.h's six words each.
        let cells = std::mem::take(&mut self.symbol_cells);
        let count = cells.len();
        self.align_output(64)?;
        let symbols = self.offset;
        let blocks_bytes = crate::lisp::alloc::image_symbol_bytes(count);
        let mut blocks = vec![0_u8; blocks_bytes];
        for (index, words) in cells.into_iter().enumerate() {
            let at = crate::lisp::alloc::image_symbol_offset(index);
            for (word, value) in words.iter().enumerate() {
                blocks[at + 8 * word..at + 8 * (word + 1)].copy_from_slice(&value.to_le_bytes());
            }
        }
        self.write(&blocks)?;
        self.symbol_blocks = Some(symbols);
        self.header.symbol_blocks = TableLocator {
            offset: symbols,
            nr_entries: u32::try_from(count).expect("symbol count fits a word"),
        };
        let placed = |offset: u32| {
            if offset >= LARGE_VECTOR_PROVISIONAL {
                large_vectors + (offset - LARGE_VECTOR_PROVISIONAL)
            } else if offset >= VECTOR_PROVISIONAL {
                vectors + (offset - VECTOR_PROVISIONAL)
            } else if offset >= STRING_PROVISIONAL {
                strings + (offset - STRING_PROVISIONAL)
            } else if offset >= SYMBOL_PROVISIONAL {
                symbols + (offset - SYMBOL_PROVISIONAL)
            } else if offset >= CONS_PROVISIONAL {
                start + (offset - CONS_PROVISIONAL)
            } else {
                offset
            }
        };
        for state in self.objects_dumped.values_mut() {
            if let ObjectState::Dumped(offset) = state {
                *offset = placed(*offset);
            }
        }
        for (offset, _) in &mut self.object_starts {
            *offset = placed(*offset);
        }
        for fixup in &mut self.fixups {
            match fixup {
                Fixup::LispObject { offset, .. }
                | Fixup::LispObjectRaw { offset, .. }
                | Fixup::BignumData { offset, .. } => {
                    *offset = placed(*offset);
                }
                Fixup::PtrDumpRaw { offset, target } => {
                    *offset = placed(*offset);
                    *target = placed(*target);
                }
            }
        }
        for relocs in &mut self.dump_relocs {
            for (offset, _) in relocs.iter_mut() {
                *offset = placed(*offset);
            }
        }
        // The hash tables' list, a vector, was dumped before the blocks.
        self.header.hash_list = placed(self.header.hash_list);
        Ok(())
    }

    /// dump_string: size, size_byte, intervals, data.  The text goes to
    /// the cold section; the property spans follow the objects dumped
    /// before them, as GNU writes intervals after the string.  A string
    /// other than the singleton empty strings is the next cell of the
    /// image's string blocks, whose words wait in `string_cells' until the
    /// blocks are written after the other hot objects; until then its
    /// offset is provisional (see `STRING_PROVISIONAL').
    fn dump_string(
        &mut self,
        interp: &Interpreter,
        object: &Value,
    ) -> Result<(u32, DumpType), DumpError> {
        let Kind::StringObject(state) = object.kind() else {
            unreachable!("dumping a string")
        };
        let (size, size_byte, props) = {
            let string = state.borrow();
            let props = string.props.intervals().cloned();
            (
                string.len() as u64,
                if string.is_multibyte() {
                    string.storage_bytes() as u64
                } else {
                    u64::MAX
                },
                props,
            )
        };
        let mut words = [size, size_byte, 0, 0];
        let has_props = props.is_some();
        if has_props {
            words[2] = FIXUP_PLACEHOLDER;
        }
        words[3] = FIXUP_PLACEHOLDER;
        let (offset, kind) = if state.is_empty_singleton() {
            self.object_start()?;
            self.remember_cold_op(ColdOp::String(*object));
            (self.object_finish(&words)?, DumpType::EmptyString)
        } else {
            assert_eq!(self.obj_offset, 0, "nested dump_object_start");
            assert!(
                self.string_blocks.is_none() || !self.flags.dump_object_contents,
                "a string dumped after the string blocks were written"
            );
            let start = STRING_PROVISIONAL
                + u32::try_from(crate::lisp::alloc::image_string_offset(
                    self.string_cells.len(),
                ))
                .ok()
                .filter(|offset| *offset < CONS_PROVISIONAL)
                .ok_or_else(|| LispError::Signal("dump file too large".into()))?;
            self.remember_cold_op(ColdOp::String(*object));
            if self.flags.dump_object_contents {
                self.string_cells.push(words);
            }
            (start, DumpType::String)
        };
        if let Some(props) = &props {
            let properties = self.dump_text_properties(interp, props)?;
            self.remember_fixup_ptr_raw(offset + 16, properties);
        }
        Ok((offset, kind))
    }

    /// An object's intervals (dump_interval_tree): the count and the end of
    /// the text, then each interval's start and plist.
    fn dump_text_properties(
        &mut self,
        _interp: &Interpreter,
        intervals: &crate::intervals::Intervals,
    ) -> Result<u32, DumpError> {
        let start = self.object_start()?;
        let mut words = vec![intervals.count() as u64, intervals.end() as u64];
        let mut fields: Vec<(usize, Value, LinkWeight)> = Vec::new();
        for (interval_start, _, plist) in intervals.iter() {
            words.push(interval_start as u64);
            fields.push((words.len(), plist, WEIGHT_STRONG));
            words.push(0);
        }
        for (index, value, weight) in fields {
            self.field_lv(start, &mut words, index, &value, weight);
        }
        let offset = self.object_finish(&words)?;
        if self.flags.dump_object_contents && self.flags.record_object_starts {
            self.object_starts.push((offset, DumpType::TextProperties));
        }
        Ok(offset)
    }

    /// dump_symbol: the flags, name, value cell, function, plist and the
    /// next symbol of its bucket.
    /// `next' is a private obarray's chain (its buckets are its record's
    /// slots); the initial obarray's buckets are filled again as the
    /// loader files its symbols, and an uninterned symbol chains none.
    /// A lispsym entry (`dump_object' brings it from the copied queue)
    /// and a symbol the image maps are written as cells
    /// (`dump_symbol_cell'), any other as a record.
    fn dump_symbol(&mut self, interp: &Interpreter, object: &Value) -> Result<u32, DumpError> {
        let symbol = object.tagged_symbol().expect("dump_symbol of a symbol");
        self.dump_fwd_value(interp, &symbol);
        if symbol.cell().is_c_symbol() {
            return self.dump_symbol_cell(interp, &symbol, symbol.cell().image_state());
        }
        if let Some(state) = mapped_symbol_state(interp, &symbol) {
            return self.dump_symbol_cell(interp, &symbol, state);
        }
        let cell = interp.dump_symbol_cell(&symbol);
        let function = interp
            .raw_function_binding_symbol(&symbol, &crate::lisp::types::Env::new())
            .unwrap_or(Value::Nil);
        let plist = interp.symbol_plist_symbol(&symbol);
        let start = self.object_start()?;
        let uninterned_from_obarray = false; // Object state now owns membership.
        let mut flags = symbol_flags_word(
            &symbol,
            &cell,
            symbol.cell().is_trapped_write(),
            uninterned_from_obarray,
        );
        let mut header = symbol.cell().c_variable_header();
        // data.c:set_internal makes a forwarded symbol it voids
        // SYMBOL_PLAINVAL: a void kboard variable is dumped plain.
        if symbol.cell().is_kboard_forwarded() && cell.value.is_none() && cell.alias.is_none() {
            flags = flags & !SYMBOL_REDIRECT_MASK | SYMBOL_PLAINVAL;
            header = crate::lisp::alloc::header_unforwarded(header);
        }
        // The cell's C variable state above GNU's flags, as its mapped
        // header holds it.
        let mut words = vec![
            flags | u64::from(header) << RECORD_HEADER_SHIFT,
            0,
            0,
            0,
            0,
            0,
        ];
        self.field_lv(start, &mut words, 1, &symbol.lisp_name(), WEIGHT_STRONG);
        // A forwarded symbol's val.fwd: dump_fwd's forward, the variable's
        // address as an image word (dump_field_emacs_ptr); a kboard
        // variable's names current_kboard, its offset in the header
        // (dump_fwd_kboard_obj: the kboard's fields are not dumped, the load
        // makes the initial kboard anew).
        match self.forward_word(interp, &symbol, header) {
            Some(word) => {
                words[2] = word;
                self.push_dump_reloc(start + 16, RelocType::DumpToEmacsPtrRaw);
            }
            None => {
                let val = match &cell.alias {
                    Some(target) => Value::Symbol(*target),
                    None => cell.value.unwrap_or(Value::Unbound),
                };
                self.field_lv(start, &mut words, 2, &val, WEIGHT_NORMAL);
            }
        }
        self.field_lv(start, &mut words, 3, &function, WEIGHT_NORMAL);
        self.field_lv(start, &mut words, 4, &plist, WEIGHT_NORMAL);
        let private = symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::Interned;
        let next = match symbol.cell().next.get() {
            Some(next) if private => Value::Symbol(next),
            _ => Value::Integer(0),
        };
        self.field_lv(start, &mut words, 5, &next, WEIGHT_NORMAL);
        self.object_finish(&words)
    }

    /// pdumper.c's dump_symbol of a symbol whose cell the image holds
    /// whole, with STATE for its state: its name, function, plist, value
    /// or alias and next words as `alloc::image_cell_words' lays them out.
    /// A symbol the image maps in place (`mapped_symbol_state') is the
    /// next cell of the image's symbol blocks, waiting in `symbol_cells'
    /// until the blocks are written after the other hot objects; until
    /// then its offset is provisional (see `SYMBOL_PROVISIONAL').  A
    /// lispsym entry's cell is an object of the Emacs image
    /// (dump_object_emacs_ptr): it is written where the output stands,
    /// which is the discardable section when `drain_copied_objects' dumps
    /// it, and the load copies it into lispsym.
    fn dump_symbol_cell(
        &mut self,
        interp: &Interpreter,
        symbol: &crate::lisp::types::SymbolName,
        state: u16,
    ) -> Result<u32, DumpError> {
        assert_eq!(self.obj_offset, 0, "nested dump_object_start");
        let copied = symbol.cell().is_c_symbol();
        let start = if copied {
            self.object_start()?
        } else {
            assert!(
                self.symbol_blocks.is_none() || !self.flags.dump_object_contents,
                "a symbol dumped after the symbol blocks were written"
            );
            SYMBOL_PROVISIONAL
                + u32::try_from(crate::lisp::alloc::image_symbol_offset(
                    self.symbol_cells.len(),
                ))
                .ok()
                .filter(|offset| *offset < STRING_PROVISIONAL - SYMBOL_PROVISIONAL)
                .ok_or_else(|| LispError::Signal("dump file too large".into()))?
        };
        let cell = interp.dump_symbol_cell(symbol);
        let function = interp
            .raw_function_binding_symbol(symbol, &crate::lisp::types::Env::new())
            .unwrap_or(Value::Nil);
        let plist = interp.symbol_plist_symbol(symbol);
        // lisp.h's order: name, val, function, plist after the header.
        let mut words = [0_u64; 6];
        self.obj_offset = start;
        self.field_lv(start, &mut words, 1, &symbol.lisp_name(), WEIGHT_STRONG);
        // dump_symbol: val.alias, a struct Lisp_Symbol *, by
        // dump_field_lv_rawptr; val.value by dump_field_lv.
        match &cell.alias {
            Some(target) => self.field_lv_rawptr_symbol(
                start,
                &mut words,
                2,
                &Value::Symbol(*target),
                WEIGHT_NORMAL,
            ),
            None => self.field_lv(
                start,
                &mut words,
                2,
                &cell.value.unwrap_or(Value::Unbound),
                WEIGHT_NORMAL,
            ),
        }
        self.field_lv(start, &mut words, 3, &function, WEIGHT_NORMAL);
        self.field_lv(start, &mut words, 4, &plist, WEIGHT_NORMAL);
        // dump_symbol's `next', by dump_field_lv_rawptr: a private
        // obarray's chain.  The loader files a symbol of the initial
        // obarray in its bucket, and an uninterned one chains none.
        let interned = symbol.cell().interned();
        if interned == crate::lisp::alloc::SymbolInterned::Interned
            && let Some(next) = symbol.cell().next.get()
        {
            self.field_lv_rawptr_symbol(start, &mut words, 5, &Value::Symbol(next), WEIGHT_STRONG);
        }
        if self.flags.dump_object_contents {
            // The words after the header, a self-representing one the
            // heap's own.
            let mut lisp: [u64; 5] = std::array::from_fn(|index| words[1 + index]);
            let mut state = state;
            let mut forward_bits = symbol.cell().forward_bits();
            match self.forward_word(interp, symbol, u32::from(state)) {
                // The forward's word, which a relocation names
                // (dump_field_emacs_ptr), for the variable's value.
                Some(word) if cell.value.is_some() => {
                    lisp[1] = word;
                    self.push_dump_reloc(start + 16, RelocType::DumpToEmacsPtrRaw);
                }
                // A void kboard variable is dumped plain (data.c's
                // set_internal), as its record is.
                Some(_) => {
                    let header = crate::lisp::alloc::header_unforwarded(u32::from(state));
                    state = header as u16;
                    forward_bits = 0;
                    lisp[1] = Value::Unbound.word() as u64;
                }
                None => {}
            }
            words = crate::lisp::alloc::image_cell_words(
                lisp,
                cell.flags,
                interned,
                forward_bits,
                state,
                !copied,
            );
        }
        if copied {
            return self.object_finish(&words);
        }
        self.obj_offset = 0;
        if self.flags.dump_object_contents {
            self.symbol_cells.push(words);
        }
        Ok(start)
    }

    /// dump_vectorlike_generic for an ordinary vector: its slots.  The
    /// empty vector is alloc.c's `zero_vector', an object start of its own.
    fn dump_vector(
        &mut self,
        vector: &crate::lisp::types::VectorRef,
    ) -> Result<(u32, DumpType), DumpError> {
        if vector.len() == 0 {
            self.object_start()?;
            return Ok((self.object_finish(&[0])?, DumpType::ZeroVector));
        }
        let slots = vector.slots().collect::<Vec<_>>();
        let offset = self.dump_vector_cell(vector.identity(), &[], &slots, WEIGHT_STRONG)?;
        Ok((offset, DumpType::Vector))
    }

    /// pdumper.c:dump_vectorlike_generic writes every inline record field,
    /// including a descriptor in slot zero, through normal relocations.
    fn dump_lisp_record(
        &mut self,
        record: crate::lisp::types::LispRecordRef,
    ) -> Result<u32, DumpError> {
        let fields = record.slots().collect::<Vec<_>>();
        self.dump_vector_cell(record.identity(), &[], &fields, WEIGHT_STRONG)
    }

    /// A vector of the image's vector blocks or large vectors (see
    /// `write_cell_blocks'), whose words wait in `vector_cells' until they
    /// are written after the other hot objects: the size word of the vector
    /// at IDENTITY as the heap holds it, the non-Lisp words RAW, then a Lisp
    /// word for each of SLOTS, the immediates as the heap holds them.  Until
    /// then its offset is provisional (see `VECTOR_PROVISIONAL').
    fn dump_vector_cell(
        &mut self,
        identity: usize,
        raw: &[u64],
        slots: &[Value],
        weight: LinkWeight,
    ) -> Result<u32, DumpError> {
        let lisp = 1 + raw.len();
        let fields = slots
            .iter()
            .enumerate()
            .map(|(index, slot)| (lisp + index, *slot))
            .collect::<Vec<_>>();
        let mut words = raw.to_vec();
        words.resize(raw.len() + slots.len(), 0);
        self.dump_vectorlike_cell(identity, &words, &fields, weight)
    }

    /// `dump_vector_cell' of a vectorlike whose Lisp words lie among its
    /// other words: PAYLOAD its words after the header as the image holds
    /// them, FIELDS each Lisp word's index, counted from the header's,
    /// and value.
    fn dump_vectorlike_cell(
        &mut self,
        identity: usize,
        payload: &[u64],
        fields: &[(usize, Value)],
        weight: LinkWeight,
    ) -> Result<u32, DumpError> {
        use crate::lisp::alloc::vectors::ImageVectorPlace;
        assert_eq!(self.obj_offset, 0, "nested dump_object_start");
        assert!(
            self.vector_blocks.is_none() || !self.flags.dump_object_contents,
            "a vector dumped after the vector blocks were written"
        );
        // SAFETY: IDENTITY is the header of the live vector being dumped.
        let (size, nbytes) = unsafe { crate::lisp::alloc::vectors::header_and_footprint(identity) };
        assert_eq!(
            (1 + payload.len()) * 8,
            nbytes,
            "a vector's words are its footprint"
        );
        let start = if self.flags.dump_object_contents {
            let (base, offset) = match self.vector_cells.next_place(nbytes) {
                ImageVectorPlace::Block(offset) => (VECTOR_PROVISIONAL, offset),
                ImageVectorPlace::Large(offset) => (LARGE_VECTOR_PROVISIONAL, offset),
            };
            base + u32::try_from(offset)
                .ok()
                .filter(|offset| *offset < VECTOR_PROVISIONAL_SPAN)
                .ok_or_else(|| LispError::Signal("dump file too large".into()))?
        } else {
            VECTOR_PROVISIONAL
        };
        let mut words = Vec::with_capacity(1 + payload.len());
        words.push(size as u64);
        words.extend_from_slice(payload);
        self.obj_offset = start;
        for (index, field) in fields {
            self.field_lv(start, &mut words, *index, field, weight);
        }
        self.obj_offset = 0;
        if self.flags.dump_object_contents {
            // The vector's words as the heap holds them, a
            // self-representing word being the heap's: the loader writes
            // only the words its relocations name.
            self.vector_cells.push(&words);
        }
        Ok(start)
    }

    /// dump_float for each of FLOATS, the cold queue's: its IEEE word, a
    /// cell of the image's float blocks (`alloc::image_float_blocks') at
    /// the cold section's start, which the loader maps where they lie.
    fn dump_float_blocks(&mut self, floats: &[Value]) -> Result<(), DumpError> {
        // dump_drain_cold_data's COLD_OP_OBJECT: a cold object is dumped
        // whole, its referents already dumped, and enqueues nothing.
        assert!(self.dump_queue.is_empty());
        assert!(self.flags.dump_object_contents);
        assert!(self.header.cold_start != 0);
        assert_eq!(
            self.offset, self.header.cold_start,
            "the float blocks start the cold section"
        );
        let values = floats
            .iter()
            .map(|float| match float.kind() {
                Kind::Float(float) => float.get(),
                _ => unreachable!("a cold object is a float"),
            })
            .collect::<Vec<_>>();
        let start = self.offset;
        self.write(&crate::lisp::alloc::image_float_blocks(&values))?;
        for (index, float) in floats.iter().enumerate() {
            let offset = start + crate::lisp::alloc::image_float_offset(index) as u32;
            self.remember_object(float, ObjectState::Dumped(offset));
            self.object_types.insert(
                object_key(float).expect("a float's identity"),
                DumpType::Float,
            );
        }
        self.header.float_blocks = TableLocator {
            offset: start,
            nr_entries: u32::try_from(floats.len()).expect("float count fits a word"),
        };
        assert!(self.dump_queue.is_empty());
        Ok(())
    }

    /// dump_bignum: the record holds the sign and limb count and, through
    /// a fixup, the offset of its limbs in the cold section.
    fn dump_bignum(&mut self, object: &Value) -> Result<u32, DumpError> {
        let start = self.object_start()?;
        let words = [0, FIXUP_PLACEHOLDER];
        let offset = self.object_finish(&words)?;
        if self.flags.dump_object_contents {
            self.remember_cold_op(ColdOp::Bignum(*object));
            self.fixups.push(Fixup::BignumData {
                offset: start + 8,
                value: *object,
            });
            self.push_dump_reloc(offset, RelocType::Bignum);
        }
        Ok(offset)
    }

    /// dump_subr: a built-in function's copied record names it.
    fn dump_subr(&mut self, subr: &crate::lisp::types::BuiltinRef) -> Result<u32, DumpError> {
        let start = self.object_start()?;
        let mut words = [0_u64];
        // Defsubr already interned this name. Reuse its Lisp string on
        // every dump pass: allocating another string while writing copied
        // objects would create a graph edge after the scan has finished.
        // A subr made under no name (alloc.c's watchers) is its index.
        let name = match crate::lisp::native_comp::abi::C_VARIABLE_WATCHERS
            .iter()
            .position(|watcher| std::ptr::eq(watcher, subr.descriptor()))
        {
            Some(index) => Value::Integer(index as i64),
            None => SymbolName::intern_str(subr.as_str()).lisp_name(),
        };
        self.field_lv(start, &mut words, 0, &name, WEIGHT_STRONG);
        self.object_finish(&words)
    }

    /// dump_native_comp_unit: the unit as the heap holds it, one of the
    /// image's vectors (see `dump_vector_cell'), its Lisp words
    /// dump_pseudovector_lisp_fields's of WEIGHT_STRONG with the file the
    /// pair `load--fixup-all-elns' made of it (a string is refused as GNU
    /// refuses it) and the documentation vector nil, so it is loaded
    /// lazily; the words comp.h does not dump zero (START_DUMP_PVEC's,
    /// and `handle = NULL'); and its RELOC_NATIVE_COMP_UNIT among the
    /// late relocations, which reopens the unit where it lies.
    fn dump_native_comp_unit(
        &mut self,
        unit: crate::lisp::types::NativeUnitRef,
    ) -> Result<u32, DumpError> {
        use crate::lisp::alloc::vectors::native_units::PAYLOAD_WORDS;
        if !matches!(unit.field(0).kind(), Kind::Cons(_)) {
            return Err(DumpError::Lisp(LispError::Signal(
                "trying to dump non fixed-up eln file".into(),
            )));
        }
        let mut slots = unit.fields();
        slots[4] = Value::Nil;
        let fields = (1..).zip(slots).collect::<Vec<_>>();
        let offset = self.dump_vectorlike_cell(
            unit.identity(),
            &[0; PAYLOAD_WORDS],
            &fields,
            WEIGHT_STRONG,
        )?;
        if self.flags.dump_object_contents {
            self.dump_relocs[LATE_RELOCS].push((offset, RelocType::NativeCompUnit));
        }
        Ok(offset)
    }

    /// dump_subr for a native subr (one whose `native_comp_u' is a unit):
    /// the Lisp_Subr as the heap holds it, one of the image's vectors (see
    /// `dump_vector_cell'), its function pointer null, its Lisp fields
    /// dump_field_lv's of WEIGHT_NORMAL, its names, symbol_name and native_c_name, C
    /// strings of the cold section (COLD_OP_NATIVE_SUBR) its words point
    /// at, and its RELOC_NATIVE_SUBR among the very late relocations,
    /// which resolves the function in its reopened unit.
    fn dump_native_function(
        &mut self,
        function: crate::lisp::types::NativeFunctionRef,
        object: &Value,
    ) -> Result<u32, DumpError> {
        use crate::lisp::alloc::vectors::native_functions::IMAGE_LISP_WORDS;
        let payload = function.image_words();
        let fields = IMAGE_LISP_WORDS
            .into_iter()
            .zip(function.fields())
            .collect::<Vec<_>>();
        let offset =
            self.dump_vectorlike_cell(function.identity(), &payload, &fields, WEIGHT_NORMAL)?;
        if self.flags.dump_object_contents {
            self.dump_relocs[VERY_LATE_RELOCS].push((offset, RelocType::NativeSubr));
        }
        self.remember_cold_op(ColdOp::NativeSubr {
            subr: *object,
            name: function.name().to_owned(),
            c_name: function.c_name().to_owned(),
        });
        Ok(offset)
    }

    /// pdumper.c's dump_obarray.  A private obarray is one of the image's
    /// vectors, its size_bits and count as they are and its buckets word
    /// pointing at its buckets (dump_obarray_buckets): 2^size_bits Lisp
    /// words after the objects dumped before it in the hot section, each
    /// a symbol or the fixnum 0, whose chains run through the symbols'
    /// `next' words.  The initial obarray's buckets are its editor's
    /// (`LispObarray::is_initial'): it is an object the loader makes, its
    /// first word 1, then its size bits, its count and its words, its
    /// symbols in DOOBARRAY's order.
    fn dump_obarray(
        &mut self,
        interp: &Interpreter,
        obarray: crate::lisp::types::obarray::ObarrayRef,
    ) -> Result<u32, DumpError> {
        use crate::lisp::types::obarray::BUCKETS_WORD;
        if !obarray.is_initial() {
            let payload = obarray.image_words();
            let offset =
                self.dump_vectorlike_cell(obarray.identity(), &payload, &[], WEIGHT_STRONG)?;
            let mut buckets = Vec::new();
            obarray.each_bucket(|bucket| buckets.push(*bucket));
            // dump_align_output (ctx, DUMP_ALIGNMENT), then the words.
            let start = self.object_start()?;
            let mut words = vec![0_u64; buckets.len()];
            for (index, bucket) in buckets.iter().enumerate() {
                self.field_lv(start, &mut words, index, bucket, WEIGHT_STRONG);
            }
            self.object_finish(&words)?;
            self.remember_fixup_ptr_raw(offset + 8 * BUCKETS_WORD as u32, start);
            return Ok(offset);
        }
        let symbols = interp
            .known_symbol_names()
            .iter()
            .map(|name| Value::Symbol(SymbolName::intern_str(name)))
            .collect::<Vec<_>>();
        let start = self.object_start()?;
        let mut words = vec![
            1,
            u64::from(interp.standard_obarray_size_bits()),
            symbols.len() as u64,
        ];
        for field in &symbols {
            let index = words.len();
            words.push(0);
            self.field_lv(start, &mut words, index, field, WEIGHT_STRONG);
        }
        self.object_finish(&words)
    }

    /// dump_bool_vector: the vector's bytes as the heap holds them, its
    /// length and its words, which name nothing; a cell of the image's
    /// vector blocks, mapped where the image holds it (pdumper.c writes it
    /// in the cold section, likewise mapped).
    fn dump_bool_vector(
        &mut self,
        vector: crate::lisp::types::BoolVectorRef,
    ) -> Result<u32, DumpError> {
        let mut raw = Vec::with_capacity(1 + vector.words().len());
        raw.push(vector.len() as u64);
        raw.extend(vector.words().iter().map(|word| word.get() as u64));
        self.dump_vector_cell(vector.identity(), &raw, &[], WEIGHT_NORMAL)
    }

    /// The main thread's place in the image: DUMP_OBJECT_IS_RUNTIME_MAGIC
    /// in GNU, the running process's own thread on load.  Its one word
    /// is not read.
    fn dump_main_thread(&mut self) -> Result<u32, DumpError> {
        self.object_start()?;
        self.object_finish(&[0])
    }

    /// An interpreted closure: the GNU closure slots (parameters, body,
    /// environment, documentation, interactive) and the Emaxx fields that
    /// carry their exact Lisp objects; the parameter and body vectors and
    /// the environment are shared objects dumped through raw-pointer
    /// fixups, as intervals are.
    fn dump_closure(&mut self, lambda: &crate::lisp::types::ClosureRef) -> Result<u32, DumpError> {
        let slots = lambda.slots().collect::<Vec<_>>();
        self.dump_vector_cell(lambda.identity(), &[], &slots, WEIGHT_NORMAL)
    }

    /// Canonical root slots, including the ASCII alias and actual purpose.
    fn dump_char_table(
        &mut self,
        table: crate::lisp::types::CharTableRef,
    ) -> Result<u32, DumpError> {
        let slots = table.slots().collect::<Vec<_>>();
        self.dump_vector_cell(table.identity(), &[], &slots, WEIGHT_STRONG)
    }

    /// The packed non-Lisp word, chartab.c's depth and min_char as the
    /// heap holds them, is separate from the relocated Lisp slots.
    fn dump_sub_char_table(
        &mut self,
        table: crate::lisp::types::SubCharTableRef,
    ) -> Result<u32, DumpError> {
        let packed = u64::from(table.depth() as u32) | (u64::from(table.min_char()) << 32);
        let slots = table.slots().collect::<Vec<_>>();
        self.dump_vector_cell(table.identity(), &[packed], &slots, WEIGHT_STRONG)
    }

    /// dump_buffer: the buffer's own fields with `last_name' and the
    /// display state cleared, the text as a cold op, the property spans
    /// after the record as the interval tree is, the markers pointing
    /// into it (`own_text.markers'), the local bindings
    /// (`local_var_alist_'), the syntax and case tables (BVARs), the
    /// base buffer of an indirect one, and `undo_list_' (a BVAR).  A buffer
    /// with live overlays is refused
    /// with GNU's error.
    fn dump_buffer(
        &mut self,
        interp: &Interpreter,
        id: u64,
        object: &Value,
    ) -> Result<u32, DumpError> {
        let Some(buffer) = interp.get_buffer_by_id(id) else {
            // A killed buffer: no text (BUFFER_LIVE_P is false), its name
            // nil since kill-buffer, nothing on its lists.
            let start = self.object_start()?;
            let mut words = vec![0_u64; BUFFER_VARIABLE_PART as usize];
            words[BUFFER_ID as usize] = id;
            words[BUFFER_FLAGS as usize] = BUFFER_FLAG_DEAD;
            words[BUFFER_MARK as usize] = NO_POSITION;
            for index in [
                BUFFER_NAME,
                BUFFER_FILE,
                BUFFER_FILE_TRUENAME,
                BUFFER_BASE,
                BUFFER_MARK_MARKER,
                BUFFER_SYNTAX_TABLE,
                BUFFER_CASE_TABLE,
                BUFFER_TEXT_CONVERSION_STYLE,
                BUFFER_UPCASE_TABLE,
                BUFFER_CASE_CANON_TABLE,
                BUFFER_CASE_EQV_TABLE,
                BUFFER_MARK_ACTIVE,
                BUFFER_UNDO_LIST,
                BUFFER_CATEGORY_TABLE,
                BUFFER_KEYMAP,
            ] {
                self.field_lv(
                    start,
                    &mut words,
                    index as usize,
                    &Value::Nil,
                    WEIGHT_STRONG,
                );
            }
            // No locals or markers.
            words.extend([0, 0]);
            return self.object_finish(&words);
        };
        if buffer.overlays.iter().any(|overlay| !overlay.is_dead()) {
            // "We haven't implemented the code to dump overlays."
            return Err(LispError::Signal("dumping overlays is not yet implemented".into()).into());
        }
        let parts = buffer.image_parts();
        let extended = parts
            .extended_chars
            .iter()
            .map(|(position, code)| (position - 1, *code))
            .collect::<Vec<_>>();
        let z_byte = internal_text_bytes(&parts.text, &extended, parts.multibyte)?.len();
        let base = interp
            .buffer_base_id(id)
            .and_then(|base| interp.buffer_value(base));
        let mark_marker = interp.buffer_mark_marker_id(id).map(Value::Marker);
        let syntax_table = interp.buffer_syntax_table_id(id).map(Value::CharTable);
        let category_table = interp.buffer_category_table_id(id).map(Value::CharTable);
        let case_tables = interp.buffer_case_tables(id);
        let case_slot = |pick: fn(
            &crate::lisp::eval::coding::CaseTables,
        ) -> crate::lisp::types::CharTableRef| {
            case_tables.map_or(Value::Nil, |tables| Value::CharTable(pick(&tables)))
        };
        let locals = interp.buffer_local_cells(id);
        let markers = interp.buffer_marker_ids(id);

        let mut flags = 0;
        for (set, bit) in [
            (parts.multibyte, BUFFER_FLAG_MULTIBYTE),
            (parts.inhibit_hooks, BUFFER_FLAG_INHIBIT_HOOKS),
            (
                parts.text_conversion_style_is_local,
                BUFFER_FLAG_LOCAL_TEXT_CONVERSION_STYLE,
            ),
            (
                parts.visited_file_modtime.time().is_some(),
                BUFFER_FLAG_HAS_MODTIME,
            ),
            (
                parts.visited_file_modtime.stamp == crate::buffer::ModtimeStamp::Nonexistent,
                BUFFER_FLAG_NONEXISTENT_MODTIME,
            ),
        ] {
            if set {
                flags |= bit;
            }
        }
        let (modtime_secs, modtime_nanos) = match parts.visited_file_modtime.time() {
            Some(modified) => match modified.duration_since(std::time::UNIX_EPOCH) {
                Ok(duration) => (duration.as_secs() as i64, duration.subsec_nanos()),
                Err(before) => {
                    let duration = before.duration();
                    (-(duration.as_secs() as i64), duration.subsec_nanos())
                }
            },
            None => (0, 0),
        };
        let position_word = |position: Option<usize>| position.map_or(NO_POSITION, |p| p as u64);

        let start = self.object_start()?;
        let mut words = vec![0_u64; BUFFER_VARIABLE_PART as usize];
        words[BUFFER_ID as usize] = id;
        words[BUFFER_FLAGS as usize] = flags;
        words[BUFFER_Z as usize] = parts.text.chars().count() as u64;
        words[BUFFER_Z_BYTE as usize] = z_byte as u64;
        words[BUFFER_TEXT as usize] = FIXUP_PLACEHOLDER;
        words[BUFFER_PT as usize] = parts.pt as u64;
        words[BUFFER_MARK as usize] = position_word(parts.mark);
        words[BUFFER_BEGV as usize] = parts.begv as u64;
        words[BUFFER_ZV as usize] = parts.zv as u64;
        words[BUFFER_MODIFF as usize] = parts.modiff as u64;
        words[BUFFER_CHARS_MODIFF as usize] = parts.chars_modiff as u64;
        words[BUFFER_SAVE_MODIFF as usize] = parts.save_modiff as u64;
        words[BUFFER_AUTOSAVE_MODIFF as usize] = parts.autosave_modiff as u64;
        words[BUFFER_MODTIME_SECS as usize] = modtime_secs as u64;
        words[BUFFER_MODTIME_NANOS as usize] = u64::from(modtime_nanos);
        words[BUFFER_MODTIME_SIZE as usize] = parts.visited_file_modtime.size as u64;
        words[BUFFER_INTERVALS as usize] = if parts.intervals.is_none() {
            0
        } else {
            FIXUP_PLACEHOLDER
        };
        // The Lisp fields: dump_pseudovector_lisp_fields writes them
        // WEIGHT_STRONG; the marker chain is WEIGHT_NORMAL.
        let mut fields: Vec<(usize, Value, LinkWeight)> = vec![
            (BUFFER_NAME as usize, parts.name, WEIGHT_STRONG),
            (BUFFER_FILE as usize, parts.file, WEIGHT_STRONG),
            (
                BUFFER_FILE_TRUENAME as usize,
                parts.file_truename,
                WEIGHT_STRONG,
            ),
            (
                BUFFER_BASE as usize,
                base.unwrap_or(Value::Nil),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_MARK_MARKER as usize,
                mark_marker.unwrap_or(Value::Nil),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_SYNTAX_TABLE as usize,
                syntax_table.unwrap_or(Value::Nil),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_CATEGORY_TABLE as usize,
                category_table.unwrap_or(Value::Nil),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_CASE_TABLE as usize,
                case_slot(|tables| tables.down),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_TEXT_CONVERSION_STYLE as usize,
                parts.text_conversion_style,
                WEIGHT_STRONG,
            ),
            (
                BUFFER_UPCASE_TABLE as usize,
                case_slot(|tables| tables.up),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_CASE_CANON_TABLE as usize,
                case_slot(|tables| tables.canon),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_CASE_EQV_TABLE as usize,
                case_slot(|tables| tables.eqv),
                WEIGHT_STRONG,
            ),
            (
                BUFFER_MARK_ACTIVE as usize,
                parts.mark_active,
                WEIGHT_STRONG,
            ),
            (BUFFER_UNDO_LIST as usize, parts.undo_list, WEIGHT_STRONG),
            (BUFFER_KEYMAP as usize, parts.keymap, WEIGHT_STRONG),
        ];
        let mut props_fixups: Vec<(usize, crate::intervals::Intervals)> = Vec::new();
        if let Some(intervals) = &parts.intervals {
            props_fixups.push((BUFFER_INTERVALS as usize, intervals.clone()));
        }
        words.push(locals.len() as u64);
        for (symbol, value) in &locals {
            // dump_buffer's `buffer->display_count_ = make_fixnum (0)'
            // (2813): the loading process's windows count the showings.
            let value = if symbol.is(cached_symbol!("buffer-display-count")) {
                Value::Integer(0)
            } else {
                *value
            };
            fields.push((words.len(), Value::Symbol(*symbol), WEIGHT_STRONG));
            words.push(0);
            fields.push((words.len(), value, WEIGHT_STRONG));
            words.push(0);
        }
        words.push(markers.len() as u64);
        for marker in &markers {
            fields.push((words.len(), Value::Marker(*marker), WEIGHT_NORMAL));
            words.push(0);
        }
        for (index, value, weight) in fields {
            self.field_lv(start, &mut words, index, &value, weight);
        }
        self.remember_cold_op(ColdOp::Buffer(*object));
        let offset = self.object_finish(&words)?;
        for (index, intervals) in props_fixups {
            let properties = self.dump_text_properties(interp, &intervals)?;
            self.remember_fixup_ptr_raw(offset + 8 * index as u32, properties);
        }
        Ok(offset)
    }

    /// pdumper.c:dump_marker writes the object fields and relocates its buffer.
    /// The buffer's mark slot, rather than a reverse registry, owns that edge.
    fn dump_marker(&mut self, marker: crate::lisp::types::MarkerRef) -> Result<u32, DumpError> {
        let start = self.object_start()?;
        let mut words = [
            0,
            marker.last_position() as u64,
            marker.bytepos() as u64,
            u64::from(marker.insertion_type()),
        ];
        self.field_lv(
            start,
            &mut words,
            0,
            &marker.buffer().map(Value::Buffer).unwrap_or(Value::Nil),
            WEIGHT_NORMAL,
        );
        self.object_finish(&words)
    }

    /// pdumper.c:dump_overlay writes fields and interval bounds. A live
    /// buffer refuses dumping, so only detached overlays pass that contract.
    fn dump_overlay(&mut self, overlay: crate::overlay::OverlayRef) -> Result<u32, DumpError> {
        let flags = (u64::from(overlay.front_advance()) * OVERLAY_FRONT_ADVANCE)
            | (u64::from(overlay.rear_advance()) * OVERLAY_REAR_ADVANCE);
        let (beg, end) = overlay.bounds();
        let start = self.object_start()?;
        let mut words = vec![flags, beg as u64, end as u64, 0, 0];
        self.field_lv(
            start,
            &mut words,
            3,
            &overlay.buffer().map(Value::Buffer).unwrap_or(Value::Nil),
            WEIGHT_STRONG,
        );
        self.field_lv(start, &mut words, 4, &overlay.plist(), WEIGHT_STRONG);
        self.object_finish(&words)
    }

    /// dump_finalizer: the function with WEIGHT_NONE ("so we can give it
    /// a low weight"), then the `prev' and `next' list neighbours
    /// (dump_field_finalizer_ref: a neighbour that is the list's sentinel
    /// is an Emacs pointer, written as nil here).
    fn dump_finalizer(
        &mut self,
        object: crate::lisp::alloc::FinalizerRef,
    ) -> Result<u32, DumpError> {
        let function = object.function();
        let (prev, next) = object.neighbors();
        let prev = prev.map(Value::Finalizer);
        let next = next.map(Value::Finalizer);
        let start = self.object_start()?;
        // GNU's PVEC_FINALIZER header: one traced slot and two raw links.
        let mut words = [(1_u64 << 62) | (5 << 24) | (2 << 12) | 1, 0, 0, 0];
        self.field_lv(start, &mut words, 1, &function, WEIGHT_NONE);
        self.field_lv(
            start,
            &mut words,
            2,
            &prev.unwrap_or(Value::Nil),
            WEIGHT_NORMAL,
        );
        self.field_lv(
            start,
            &mut words,
            3,
            &next.unwrap_or(Value::Nil),
            WEIGHT_NORMAL,
        );
        self.object_finish(&words)
    }

    /// dump_nilled_pseudovec: every Lisp field nil, nothing else kept;
    /// the record has one reserved zero word for format compatibility.
    fn dump_nilled_pseudovec(&mut self) -> Result<u32, DumpError> {
        self.object_start()?;
        // Identity is the dump object's offset. No address or process-local
        // label belongs in a frame/terminal whose state is nilled on load.
        self.object_finish(&[0])
    }

    // ----- Queues -----

    /// dump_drain_normal_queue.
    pub(crate) fn drain_normal_queue(&mut self, interp: &Interpreter) -> Result<(), DumpError> {
        while !self.dump_queue.is_empty() {
            let object = self.dump_queue.dequeue(self.offset);
            self.dump_object(interp, &object)?;
        }
        Ok(())
    }

    /// dump_hash_table: the table as hash_table_freeze leaves it, one of
    /// the image's vectors (see `HashTableRef::image_words'), its standard
    /// test's code in frozen_test (a user-defined test refused, as GNU
    /// refuses it); then dump_hash_table_contents, its compact key/value
    /// array (hash_table_contents) after the objects dumped before it in
    /// the hot section, aligned Lisp words as the heap holds them, which
    /// its key_and_value points at; the table goes on the dump's list for
    /// thaw_hash_tables, which thaws it where it lies.
    fn dump_hash_table(
        &mut self,
        table: crate::lisp::types::HashTableRef,
        object: &Value,
    ) -> Result<u32, DumpError> {
        use crate::lisp::alloc::vectors::hash_tables::KEY_AND_VALUE_WORD;
        use crate::lisp::eval::RuntimeHashTest;
        let frozen_test = match table.test().standard_test() {
            Some(RuntimeHashTest::Eq) => HASH_TEST_EQ,
            Some(RuntimeHashTest::Eql) => HASH_TEST_EQL,
            Some(RuntimeHashTest::Equal) => HASH_TEST_EQUAL,
            None => {
                return Err(LispError::Signal(
                    "cannot dump hash tables with user-defined tests".into(),
                )
                .into());
            }
        };
        let entries = table
            .entries()
            .flat_map(|(_, key, value)| [key, value])
            .collect::<Vec<_>>();
        if self.flags.dump_object_contents {
            self.hash_tables.push(*object);
        }
        let payload = table.image_words(frozen_test as u8);
        let offset = self.dump_vectorlike_cell(table.identity(), &payload, &[], WEIGHT_STRONG)?;
        if entries.is_empty() {
            return Ok(offset);
        }
        // dump_align_output (ctx, DUMP_ALIGNMENT), then the words.
        let start = self.object_start()?;
        let mut words = vec![0_u64; entries.len()];
        for (index, entry) in entries.iter().enumerate() {
            self.field_lv(start, &mut words, index, entry, WEIGHT_STRONG);
        }
        self.object_finish(&words)?;
        self.remember_fixup_ptr_raw(offset + 8 * KEY_AND_VALUE_WORD as u32, start);
        Ok(offset)
    }

    /// dump_drain_deferred_hash_tables.
    pub(crate) fn drain_deferred_hash_tables(
        &mut self,
        interp: &Interpreter,
    ) -> Result<(), DumpError> {
        let old_flags = self.flags;
        self.flags.defer_hash_tables = false;
        let deferred = std::mem::take(&mut self.deferred_hash_tables);
        for table in deferred {
            self.dump_object(interp, &table)?;
        }
        self.flags = old_flags;
        Ok(())
    }

    pub(crate) fn deferred_hash_tables_is_empty(&self) -> bool {
        self.deferred_hash_tables.is_empty()
    }

    /// dump_hash_table_list: a vector of every table written, at
    /// `header.hash_list', for thaw_hash_tables.  Each table is listed
    /// once (GNU's list can repeat a table its scan pass reached; thawing
    /// twice is harmless there).
    pub(crate) fn dump_hash_table_list(&mut self, interp: &Interpreter) -> Result<u32, DumpError> {
        if self.hash_tables.is_empty() {
            return Ok(0);
        }
        let list = Value::vector(std::mem::take(&mut self.hash_tables));
        match self.dump_object(interp, &list)? {
            ObjectState::Dumped(offset) => Ok(offset),
            _ => panic!("the hash table list is an ordinary vector"),
        }
    }

    pub(crate) fn queue_is_empty(&self) -> bool {
        self.dump_queue.is_empty()
    }

    /// dump_sort_copied_objects: by the address in the Emacs image; here
    /// the main thread and the built-in functions by the built-in's name,
    /// the identity a subr has, then lispsym's cells by their offset from
    /// lispsym, so that the copies of adjacent cells stand together in
    /// the dump and merge (`emit_emacs_relocs').
    pub(crate) fn sort_copied_objects(&mut self) {
        self.copied_queue.sort_by(|a, b| {
            let key = |value: &Value| match value.kind() {
                Kind::BuiltinFunc(name) => (None, name.as_str().to_owned()),
                _ => (builtin_symbol(value).map(|_| value.word()), String::new()),
            };
            key(a).cmp(&key(b))
        });
    }

    /// dump_drain_copied_objects: the discardable section.
    pub(crate) fn drain_copied_objects(&mut self, interp: &Interpreter) -> Result<(), DumpError> {
        let copied_queue = std::mem::take(&mut self.copied_queue);
        let old_flags = self.flags;
        self.flags.assert_already_seen = true;
        self.flags.defer_copied_objects = false;
        self.flags.record_object_starts = false;
        for copied in copied_queue {
            let state = self.dump_object(interp, &copied)?;
            // "Dump the objects and generate a copy relocation for each":
            // of a lispsym entry's cell, from its start, beyond any
            // padding, to the output's end.  A built-in function and the
            // main thread are the loading process's own, found through
            // their records; nothing is copied into them.
            if builtin_symbol(&copied).is_some() {
                let ObjectState::Dumped(start) = state else {
                    panic!("a copied object was dumped");
                };
                self.emacs_reloc_copy_from_dump(start, copied.word() as u32, self.offset - start);
            }
        }
        self.flags = old_flags;
        Ok(())
    }

    /// dump_emacs_reloc_copy_from_dump (pdumper.c 1510-1528): at the
    /// load, SIZE bytes of the dump at DUMP_OFFSET are copied into
    /// lispsym at EMACS_OFFSET bytes from it.
    fn emacs_reloc_copy_from_dump(&mut self, dump_offset: u32, emacs_offset: u32, size: u32) {
        if !self.flags.dump_object_contents || size == 0 {
            return;
        }
        self.emacs_relocs.push(EmacsReloc {
            target: EmacsTarget::Lispsym(emacs_offset),
            payload: EmacsRelocPayload::Copy {
                offset: dump_offset,
                length: size,
            },
        });
    }

    /// dump_drain_cold_data.
    pub(crate) fn drain_cold_data(&mut self, interp: &Interpreter) -> Result<(), DumpError> {
        let cold_queue = std::mem::take(&mut self.cold_queue);
        let old_flags = self.flags;
        self.flags.assert_already_seen = true;
        self.flags.defer_cold_objects = false;
        let mut native_subrs = Vec::new();
        let (floats, cold_queue): (Vec<_>, Vec<_>) = cold_queue
            .into_iter()
            .partition(|op| matches!(op, ColdOp::Float(_)));
        let floats = floats
            .into_iter()
            .map(|op| match op {
                ColdOp::Float(float) => float,
                _ => unreachable!("partitioned"),
            })
            .collect::<Vec<_>>();
        self.dump_float_blocks(&floats)?;
        for op in cold_queue {
            match op {
                ColdOp::String(string) => self.dump_cold_string(&string)?,
                ColdOp::Float(_) => unreachable!("partitioned"),
                ColdOp::Bignum(object) => self.dump_cold_bignum(&object)?,
                ColdOp::Buffer(object) => self.dump_cold_buffer(interp, &object)?,
                ColdOp::NativeSubr { subr, name, c_name } => {
                    native_subrs.push((subr, name, c_name));
                }
            }
        }
        self.dump_cold_native_subrs(&native_subrs)?;
        self.flags = old_flags;
        Ok(())
    }

    /// dump_cold_buffer: the text bytes in GNU's internal representation
    /// plus the terminating NUL (GNU also writes the zeroed gap; Emaxx
    /// writes none), then the saved-text snapshot Emaxx compares
    /// against, each with the fixup that points the record at it.
    fn dump_cold_buffer(&mut self, interp: &Interpreter, object: &Value) -> Result<(), DumpError> {
        let Some(ObjectState::Dumped(buffer_offset)) = self.recall_object(object) else {
            panic!("cold buffer was dumped");
        };
        let Kind::Buffer(buffer) = object.kind() else {
            unreachable!()
        };
        let Some(buffer) = interp.get_buffer_by_id(buffer.id) else {
            panic!("a dumped buffer is live");
        };
        let parts = buffer.image_parts();
        let extended = parts
            .extended_chars
            .iter()
            .map(|(position, code)| (position - 1, *code))
            .collect::<Vec<_>>();
        let bytes = internal_text_bytes(&parts.text, &extended, parts.multibyte)?;
        if bytes.len() > DUMP_OFF_MAX - 1 {
            return Err(LispError::Signal("buffer too large".into()).into());
        }
        self.remember_fixup_ptr_raw(buffer_offset + 8 * BUFFER_TEXT, self.offset);
        self.write(&bytes)?;
        self.write(&[0])
    }

    /// dump_cold_string: the bytes in GNU's internal representation plus
    /// the terminating NUL, and the fixup that points the record at them.
    /// They are written as the sdata entry the loaded string keeps them
    /// in: an aligned owner word before them (no owner yet) and the
    /// padding after, so the loaded string's data stays in the image as
    /// GNU's stays in the mapped dump, and retiring or resizing it within
    /// its slop works as for any entry.
    fn dump_cold_string(&mut self, object: &Value) -> Result<(), DumpError> {
        let Some(ObjectState::Dumped(string_offset)) = self.recall_object(object) else {
            panic!("cold string was dumped");
        };
        let bytes = internal_string_bytes(object)?;
        if bytes.len() > DUMP_OFF_MAX - 1 {
            return Err(LispError::Signal("string too large".into()).into());
        }
        self.align_output(crate::lisp::alloc::STRING_DATA_ALIGNMENT)?;
        let entry = self.offset;
        self.write(&[0; crate::lisp::alloc::STRING_DATA_PREFIX])?;
        self.remember_fixup_ptr_raw(string_offset + 24, self.offset);
        self.write(&bytes)?;
        self.write(&[0])?;
        let end = entry + crate::lisp::alloc::string_data_size(bytes.len()) as u32;
        let padding = (end - self.offset) as usize;
        self.write(&[0; 2 * crate::lisp::alloc::STRING_DATA_ALIGNMENT][..padding])
    }

    /// dump_cold_native_subr for every native subr: each of its names
    /// with its NUL, and the fixups that point its two words at them.  GNU
    /// writes a subr's names where its cold op comes; here they are one
    /// run of C strings, located by `native_names', which the loader
    /// checks once to be UTF-8 ending inside the image, as a Rust string
    /// must be, before any subr's name is read.
    fn dump_cold_native_subrs(
        &mut self,
        subrs: &[(Value, String, String)],
    ) -> Result<(), DumpError> {
        use crate::lisp::alloc::vectors::native_functions::IMAGE_NAME_WORDS;
        let start = self.offset;
        for (subr, name, c_name) in subrs {
            let Some(ObjectState::Dumped(offset)) = self.recall_object(subr) else {
                panic!("cold native subr was dumped");
            };
            for (word, text) in IMAGE_NAME_WORDS.into_iter().zip([name, c_name]) {
                if text.as_bytes().contains(&0) {
                    return Err(LispError::Signal("NUL in a native function's name".into()).into());
                }
                self.remember_fixup_ptr_raw(offset + 8 * word as u32, self.offset);
                self.write(text.as_bytes())?;
                self.write(&[0])?;
            }
        }
        self.header.native_names = TableLocator {
            offset: start,
            nr_entries: self.offset - start,
        };
        Ok(())
    }

    /// dump_cold_bignum: the limbs, least significant first.
    fn dump_cold_bignum(&mut self, object: &Value) -> Result<(), DumpError> {
        let (negative, limbs) = bignum_limbs(object);
        self.align_output(8)?;
        let descriptor = (
            self.offset,
            if negative {
                -(limbs.len() as i64)
            } else {
                limbs.len() as i64
            },
        );
        self.bignum_data
            .insert(object_key(object).expect("bignum identity"), descriptor);
        for limb in limbs {
            self.write_word(limb)?;
        }
        Ok(())
    }

    // ----- Fixups and tables -----

    pub(crate) fn set_end_heap(&mut self) {
        self.end_heap = self.offset;
    }

    /// dump_do_fixups: in offset order.
    pub(crate) fn do_fixups(&mut self) -> Result<(), DumpError> {
        let saved_offset = self.offset;
        let mut fixups = std::mem::take(&mut self.fixups);
        fixups.sort_by_key(Fixup::offset);
        // An object the loader makes is named by its number, its place in
        // the object starts as `emit_object_starts' writes them.
        self.object_starts.sort_by_key(|(offset, _)| *offset);
        let mut previous_offset = None;
        for fixup in fixups {
            let offset = fixup.offset();
            assert_ne!(previous_offset, Some(offset), "two fixups at one offset");
            previous_offset = Some(offset);
            assert!(offset > 0 && offset < self.end_heap);
            self.seek(offset);
            match fixup {
                Fixup::LispObject { value, .. } => {
                    let Some(ObjectState::Dumped(target)) = self.recall_object(&value) else {
                        panic!("fixup target was dumped");
                    };
                    let kind = self.dump_type_of(&value);
                    let (word, reloc) = if self.in_emacs_image(&value) {
                        let reloc = match kind {
                            DumpType::Subr => RelocType::DumpToEmacsSubr,
                            DumpType::MainThread => RelocType::DumpToEmacsMainThread,
                            other => panic!("{other:?} is not an object of the Emacs image"),
                        };
                        (target, reloc)
                    } else if let Ok(number) = self
                        .object_starts
                        .binary_search_by_key(&target, |(start, _)| *start)
                    {
                        let number = u32::try_from(number).expect("object count fits a word");
                        (number, RelocType::DumpToDumpObject)
                    } else {
                        // A cell of the image's blocks, mapped where the
                        // image holds it: RELOC_DUMP_TO_DUMP_LV of its type.
                        let reloc = match kind {
                            DumpType::Symbol => RelocType::DumpToDumpSymbol,
                            DumpType::Cons => RelocType::DumpToDumpCons,
                            DumpType::String => RelocType::DumpToDumpString,
                            DumpType::Vector
                            | DumpType::Closure
                            | DumpType::LispRecord
                            | DumpType::Font
                            | DumpType::CharTable
                            | DumpType::SubCharTable
                            | DumpType::BoolVector
                            | DumpType::NativeSubr
                            | DumpType::NativeCompUnit
                            | DumpType::HashTable
                            | DumpType::Obarray => RelocType::DumpToDumpVectorlike,
                            DumpType::Float => RelocType::DumpToDumpFloat,
                            other => panic!("{other:?} at {target} is not a cell of the blocks"),
                        };
                        (target, reloc)
                    };
                    self.write_word(u64::from(word))?;
                    self.push_dump_reloc(offset, reloc);
                }
                Fixup::LispObjectRaw { value, .. } => {
                    // dump_do_fixup of DUMP_FIXUP_LISP_OBJECT_RAW: a
                    // lispsym entry by its offset from lispsym
                    // (RELOC_DUMP_TO_EMACS_PTR_RAW), a cell of the blocks
                    // by its offset (RELOC_DUMP_TO_DUMP_PTR_RAW), and a
                    // symbol the loader makes by its number.
                    let (word, reloc) = if builtin_symbol(&value).is_some() {
                        // emacs_offset (XSYMBOL (arg)): the symbol's word
                        // is its cell's offset from lispsym.
                        (value.word() as u32, RelocType::DumpToEmacsPtrRaw)
                    } else {
                        let Some(ObjectState::Dumped(target)) = self.recall_object(&value) else {
                            panic!("fixup target was dumped");
                        };
                        match self
                            .object_starts
                            .binary_search_by_key(&target, |(start, _)| *start)
                        {
                            Ok(number) => (
                                u32::try_from(number).expect("object count fits a word"),
                                RelocType::DumpToDumpObjectPtrRaw,
                            ),
                            Err(_) => (target, RelocType::DumpToDumpPtrRaw),
                        }
                    };
                    self.write_word(u64::from(word))?;
                    self.push_dump_reloc(offset, reloc);
                }
                Fixup::PtrDumpRaw { target, .. } => {
                    self.write_word(u64::from(target))?;
                    // A string cell's properties and data words are made
                    // addresses as the loader adopts the cells.
                    if !self
                        .string_blocks
                        .is_some_and(|(start, end)| (start..end).contains(&offset))
                    {
                        self.push_dump_reloc(offset, RelocType::DumpToDumpPtrRaw);
                    }
                }
                Fixup::BignumData { value, .. } => {
                    let (data_offset, sign_limbs) = self
                        .bignum_data
                        .get(&object_key(&value).expect("bignum identity"))
                        .copied()
                        .expect("bignum data was written");
                    // The record's two words: sign/limb count, data offset.
                    self.seek(offset - 8);
                    self.write_word(sign_limbs as u64)?;
                    self.write_word(u64::from(data_offset))?;
                }
            }
        }
        self.seek(saved_offset);
        Ok(())
    }

    /// drain_reloc_list for the dump relocations of PHASE.
    pub(crate) fn emit_dump_relocs(&mut self, phase: usize) -> Result<(), DumpError> {
        let mut relocs = std::mem::take(&mut self.dump_relocs[phase]);
        relocs.sort_by_key(|(offset, _)| *offset);
        self.align_output(8)?;
        let locator_offset = self.offset;
        for &(offset, kind) in &relocs {
            assert!(offset > 0 && offset < self.end_heap && offset < DUMP_RELOC_OFFSET_LIMIT);
            self.write(&dump_reloc(offset, kind).to_le_bytes())?;
            if offset < self.header.discardable_start {
                self.number_hot_relocations += 1;
            } else {
                self.number_discardable_relocations += 1;
            }
        }
        self.header.dump_relocs[phase] = TableLocator {
            offset: locator_offset,
            nr_entries: relocs.len() as u32,
        };
        Ok(())
    }

    /// drain_reloc_list for the object starts.
    pub(crate) fn emit_object_starts(&mut self) -> Result<(), DumpError> {
        let mut starts = std::mem::take(&mut self.object_starts);
        starts.sort_by_key(|(offset, _)| *offset);
        self.align_output(8)?;
        let locator_offset = self.offset;
        for (offset, kind) in &starts {
            self.write(&offset.to_le_bytes())?;
            self.write(&(*kind as u32).to_le_bytes())?;
        }
        self.header.object_starts = TableLocator {
            offset: locator_offset,
            nr_entries: starts.len() as u32,
        };
        Ok(())
    }

    /// drain_reloc_list for the Emacs relocations, sorted by what they
    /// set (lispsym's cells, then the root slots, then the C variables),
    /// with dump_merge_emacs_relocs (pdumper.c 3885-3924): two copies
    /// from adjacent chunks of the dump to adjacent chunks of lispsym
    /// become one.
    pub(crate) fn emit_emacs_relocs(&mut self) -> Result<(), DumpError> {
        let mut sorted = std::mem::take(&mut self.emacs_relocs);
        sorted.sort_by_key(|reloc| reloc.target);
        let mut relocs: Vec<EmacsReloc> = Vec::with_capacity(sorted.len());
        for reloc in sorted {
            if let (
                Some(EmacsReloc {
                    target: EmacsTarget::Lispsym(emacs_a),
                    payload:
                        EmacsRelocPayload::Copy {
                            offset: dump_a,
                            length,
                        },
                }),
                EmacsTarget::Lispsym(emacs_b),
                EmacsRelocPayload::Copy {
                    offset: dump_b,
                    length: length_b,
                },
            ) = (relocs.last_mut(), reloc.target, &reloc.payload)
                && *emacs_a + *length == emacs_b
                && *dump_a + *length == *dump_b
            {
                *length += length_b;
                continue;
            }
            relocs.push(reloc);
        }
        self.align_output(8)?;
        let locator_offset = self.offset;
        for reloc in &relocs {
            let (kind, payload) = match &reloc.payload {
                EmacsRelocPayload::Immediate(word) => (EmacsRelocKind::Immediate, *word),
                EmacsRelocPayload::Object(value) => {
                    let Some(ObjectState::Dumped(target)) = self.recall_object(value) else {
                        panic!("root object was dumped");
                    };
                    let kind = self.dump_type_of(value);
                    let kind = if self.in_emacs_image(value) {
                        EmacsRelocKind::EmacsLv(kind)
                    } else {
                        EmacsRelocKind::DumpLv(kind)
                    };
                    (kind, u64::from(target))
                }
                // The dump offset, and GNU's `length' above it.
                EmacsRelocPayload::Copy { offset, length } => (
                    EmacsRelocKind::CopyFromDump,
                    u64::from(*offset) | u64::from(*length) << 32,
                ),
            };
            // A C variable's relocation names its basis in the kind word
            // and its offset as the target.
            let (kind, target) = match reloc.target {
                EmacsTarget::Lispsym(target) | EmacsTarget::Root(target) => (kind.to_u32(), target),
                EmacsTarget::Variable(word) => {
                    let (basis, offset) = crate::lisp::eval::emacs_word_parts(word)
                        .expect("a C variable's image word");
                    (
                        kind.to_u32() | (basis as u32 + 1) << EMACS_RELOC_BASIS_SHIFT,
                        offset as u32,
                    )
                }
            };
            self.write(&kind.to_le_bytes())?;
            self.write(&target.to_le_bytes())?;
            self.write_word(payload)?;
        }
        self.header.emacs_relocs = TableLocator {
            offset: locator_offset,
            nr_entries: relocs.len() as u32,
        };
        Ok(())
    }

    /// The end-of-dump assertions Fdump_emacs_portable makes.
    pub(crate) fn assert_drained(&self) {
        assert!(self.dump_queue.is_empty());
        assert!(self.copied_queue.is_empty());
        assert!(self.cold_queue.is_empty());
        assert!(self.fixups.is_empty());
        assert!(self.dump_relocs.iter().all(Vec::is_empty));
        assert!(self.emacs_relocs.is_empty());
    }

    /// Write the header at offset 0 (the incomplete one first, the
    /// complete one at the end).
    pub(crate) fn write_header(&mut self) -> Result<(), DumpError> {
        let bytes = self.header.to_bytes();
        self.write(&bytes)
    }

    pub(crate) fn seek_to_start(&mut self) {
        self.seek(0);
    }

    pub(crate) fn mark_complete(&mut self) {
        self.header.magic = DUMP_MAGIC;
    }
}

/// `Fmemq' on the referrer list: identity.
fn values_eq(a: &Value, b: &Value) -> bool {
    match (object_key(a), object_key(b)) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

// lisp.h:hash_table_std_test: Test_eq, Test_eql, Test_equal.
pub(crate) const HASH_TEST_EQ: u64 = 0;
pub(crate) const HASH_TEST_EQL: u64 = 1;
pub(crate) const HASH_TEST_EQUAL: u64 = 2;

fn is_hash_table(_interp: &Interpreter, value: &Value) -> bool {
    matches!(value.kind(), Kind::HashTable(_))
}

/// The string's bytes as GNU stores them: the internal multibyte form for
/// a multibyte string, the raw octets for a unibyte one.
pub(crate) fn internal_string_bytes(object: &Value) -> Result<Vec<u8>, DumpError> {
    if let Kind::StringObject(state) = object.kind() {
        return Ok(state.borrow().bytes().to_vec());
    }

    let string = string_like(object).expect("a string");
    internal_codes_bytes(string.character_codes(), string.multibyte, &string.text)
}

/// Text with its out-of-Unicode side list (0-based positions) as GNU
/// stores it: buffer text and strings share the representation.
pub(crate) fn internal_text_bytes(
    text: &str,
    extended_chars: &[(usize, u32)],
    multibyte: bool,
) -> Result<Vec<u8>, DumpError> {
    let codes = text.chars().enumerate().map(|(index, ch)| {
        extended_chars
            .binary_search_by_key(&index, |(position, _)| *position)
            .ok()
            .map(|found| i64::from(extended_chars[found].1))
            .unwrap_or_else(|| {
                crate::lisp::primitives::strings::string_character_code(multibyte, ch)
            })
    });
    internal_codes_bytes(codes, multibyte, text)
}

fn internal_codes_bytes(
    codes: impl IntoIterator<Item = i64>,
    multibyte: bool,
    text: &str,
) -> Result<Vec<u8>, DumpError> {
    let mut bytes = Vec::new();
    if multibyte {
        for code in codes {
            crate::lisp::primitives::strings::push_emacs_multibyte_char(&mut bytes, code as u32)?;
        }
    } else {
        for code in codes {
            if !(0..=0xFF).contains(&code) {
                // GNU cannot hold this state: a unibyte string's bytes are
                // its characters.  A string built this way is an Emaxx
                // representation error at its construction site.
                return Err(LispError::Signal(format!(
                    "unibyte string holds character {code:#x}, not a byte: {text:?}"
                ))
                .into());
            }
            bytes.push(code as u8);
        }
    }
    Ok(bytes)
}

// The words of a buffer record before its variable part.
pub(crate) const BUFFER_ID: u32 = 0;
pub(crate) const BUFFER_FLAGS: u32 = 1;
pub(crate) const BUFFER_NAME: u32 = 2;
pub(crate) const BUFFER_FILE: u32 = 3;
pub(crate) const BUFFER_FILE_TRUENAME: u32 = 4;
/// `own_text.z': the character count.
pub(crate) const BUFFER_Z: u32 = 5;
/// `own_text.z_byte': the byte count in the internal representation.
pub(crate) const BUFFER_Z_BYTE: u32 = 6;
/// `own_text.beg': the cold text (a raw-pointer fixup).
pub(crate) const BUFFER_TEXT: u32 = 7;
pub(crate) const BUFFER_PT: u32 = 8;
pub(crate) const BUFFER_MARK: u32 = 9;
pub(crate) const BUFFER_BEGV: u32 = 10;
pub(crate) const BUFFER_ZV: u32 = 11;
pub(crate) const BUFFER_MODIFF: u32 = 12;
pub(crate) const BUFFER_CHARS_MODIFF: u32 = 13;
pub(crate) const BUFFER_SAVE_MODIFF: u32 = 14;
pub(crate) const BUFFER_MODTIME_SECS: u32 = 15;
pub(crate) const BUFFER_MODTIME_NANOS: u32 = 16;
pub(crate) const BUFFER_BASE: u32 = 17;
/// `own_text.intervals': the property spans (a raw-pointer fixup, or 0).
pub(crate) const BUFFER_INTERVALS: u32 = 18;
pub(crate) const BUFFER_MARK_MARKER: u32 = 19;
pub(crate) const BUFFER_SYNTAX_TABLE: u32 = 20;
/// The buffer's downcase_table, nil when it holds the standard four.
pub(crate) const BUFFER_CASE_TABLE: u32 = 21;
pub(crate) const BUFFER_TEXT_CONVERSION_STYLE: u32 = 22;
/// upcase_table, case_canon_table and case_eqv_table, with
/// BUFFER_CASE_TABLE.
pub(crate) const BUFFER_UPCASE_TABLE: u32 = 23;
pub(crate) const BUFFER_CASE_CANON_TABLE: u32 = 24;
pub(crate) const BUFFER_CASE_EQV_TABLE: u32 = 25;
/// BVAR (b, mark_active), any Lisp object.
pub(crate) const BUFFER_MARK_ACTIVE: u32 = 26;
/// BVAR (b, undo_list), any Lisp object.
pub(crate) const BUFFER_UNDO_LIST: u32 = 27;
/// auto_save_modified.
pub(crate) const BUFFER_AUTOSAVE_MODIFF: u32 = 28;
/// BVAR (b, category_table), nil when it is the standard table.
pub(crate) const BUFFER_CATEGORY_TABLE: u32 = 29;
/// BVAR (b, keymap), any Lisp object.
pub(crate) const BUFFER_KEYMAP: u32 = 30;
/// modtime_size: the visited file's size, -1 when unknown.
pub(crate) const BUFFER_MODTIME_SIZE: u32 = 31;
/// The variable part: the local bindings and the markers.
pub(crate) const BUFFER_VARIABLE_PART: u32 = 32;
// The flag bits of BUFFER_FLAGS.
pub(crate) const BUFFER_FLAG_MULTIBYTE: u64 = 1;
pub(crate) const BUFFER_FLAG_INHIBIT_HOOKS: u64 = 32;
pub(crate) const BUFFER_FLAG_HAS_MODTIME: u64 = 64;
/// A killed buffer (BUFFER_LIVE_P false): no text, name nil.
pub(crate) const BUFFER_FLAG_DEAD: u64 = 128;
pub(crate) const BUFFER_FLAG_LOCAL_TEXT_CONVERSION_STYLE: u64 = 256;
/// modtime is NONEXISTENT_MODTIME_NSECS.
pub(crate) const BUFFER_FLAG_NONEXISTENT_MODTIME: u64 = 512;
/// An absent position.
pub(crate) const NO_POSITION: u64 = u64::MAX;
// The flag bits of an overlay record.
pub(crate) const OVERLAY_FRONT_ADVANCE: u64 = 1;
pub(crate) const OVERLAY_REAR_ADVANCE: u64 = 2;

/// mpz_export: sign and little-endian 64-bit limbs.
pub(crate) fn bignum_limbs(object: &Value) -> (bool, Vec<u64>) {
    match object.kind() {
        Kind::BigInteger(integer) => {
            let (sign, limbs) = integer.to_u64_digits();
            (sign == num_bigint::Sign::Minus, limbs)
        }
        Kind::Integer(integer) => {
            let magnitude = integer.unsigned_abs();
            (integer < 0, vec![magnitude])
        }
        _ => panic!("not a bignum"),
    }
}

/// The first word of a symbol record: the `Lisp_Symbol' header bits
/// (redirect, trapped_write, interned, declared_special) and the Emaxx
/// cell flags that have no GNU header bit.
pub(crate) fn symbol_flags_word(
    symbol: &SymbolName,
    cell: &crate::lisp::eval::SymbolCellSnapshot,
    trapped_write: bool,
    uninterned_from_obarray: bool,
) -> u64 {
    use crate::lisp::eval::symbol_cell_flags as flags;
    // data.c: a DEFVAR_PER_BUFFER variable is SYMBOL_FORWARDED whether or
    // not a buffer has its own value; Emaxx's cell keeps LOCALIZED beside
    // FORWARDED for such a variable, and the record says so in its own bit.
    let redirect: u64 = if cell.alias.is_some() {
        SYMBOL_VARALIAS
    } else if cell.flags & flags::FORWARDED != 0 {
        SYMBOL_FORWARDED
    } else if cell.flags & flags::LOCALIZED != 0 {
        SYMBOL_LOCALIZED
    } else {
        SYMBOL_PLAINVAL
    };
    // `unintern' leaves the symbol object with SYMBOL_UNINTERNED; Emaxx
    // still keeps standard-obarray removals in a membership set, so the record
    // says both.
    let interned: u64 = match symbol.cell().interned() {
        _ if uninterned_from_obarray => SYMBOL_UNINTERNED,
        crate::lisp::alloc::SymbolInterned::Uninterned => SYMBOL_UNINTERNED,
        // lisp.h: interned in some other obarray -- a private obarray's
        // own symbol object.
        crate::lisp::alloc::SymbolInterned::Interned => SYMBOL_INTERNED,
        crate::lisp::alloc::SymbolInterned::InInitialObarray => SYMBOL_INTERNED_IN_INITIAL_OBARRAY,
    };
    let mut word = redirect | (interned << 4);
    if uninterned_from_obarray {
        word |= FLAG_UNINTERNED_FROM_OBARRAY;
    }
    if redirect != SYMBOL_LOCALIZED && cell.flags & flags::LOCALIZED != 0 {
        word |= FLAG_LOCALIZED_BESIDE_FORWARDED;
    }
    if cell.flags & flags::SPECIAL != 0 {
        word |= FLAG_DECLARED_SPECIAL;
    }
    if symbol.cell().is_constant() {
        word |= FLAG_CONSTANT;
    } else if trapped_write {
        word |= FLAG_TRAPPED_WRITE;
    }
    for (cell_flag, bit) in [
        (flags::LOCAL_IF_SET, FLAG_LOCAL_IF_SET),
        (flags::PER_BUFFER, FLAG_PER_BUFFER),
        (flags::ALWAYS_LOCAL, FLAG_ALWAYS_LOCAL),
        (flags::FWD_BOOL, FLAG_FWD_BOOL),
        (flags::FWD_INT, FLAG_FWD_INT),
    ] {
        if cell.flags & cell_flag != 0 {
            word |= bit;
        }
    }
    word
}

// lisp.h:symbol_redirect.
pub(crate) const SYMBOL_PLAINVAL: u64 = 0;
pub(crate) const SYMBOL_VARALIAS: u64 = 1;
pub(crate) const SYMBOL_LOCALIZED: u64 = 2;
pub(crate) const SYMBOL_FORWARDED: u64 = 3;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const SYMBOL_REDIRECT_MASK: u64 = 7;
// lisp.h:symbol_interned, in bits 4-5.
pub(crate) const SYMBOL_UNINTERNED: u64 = 0;
pub(crate) const SYMBOL_INTERNED: u64 = 1;
pub(crate) const SYMBOL_INTERNED_IN_INITIAL_OBARRAY: u64 = 2;
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const SYMBOL_INTERNED_SHIFT: u32 = 4;
pub(crate) const FLAG_DECLARED_SPECIAL: u64 = 1 << 3;
pub(crate) const FLAG_TRAPPED_WRITE: u64 = 1 << 6;
/// lisp.h: SYMBOL_NOWRITE is the second trapped_write state.
pub(crate) const FLAG_CONSTANT: u64 = 2 << 6;
pub(crate) const FLAG_LOCAL_IF_SET: u64 = 1 << 8;
pub(crate) const FLAG_PER_BUFFER: u64 = 1 << 9;
pub(crate) const FLAG_ALWAYS_LOCAL: u64 = 1 << 10;
pub(crate) const FLAG_FWD_BOOL: u64 = 1 << 11;
pub(crate) const FLAG_FWD_INT: u64 = 1 << 12;
/// A standard symbol `unintern' removed from the initial obarray: its
/// name is an ordinary interned name Emaxx keeps out of the obarray.
pub(crate) const FLAG_UNINTERNED_FROM_OBARRAY: u64 = 1 << 13;
/// Emaxx: the cell of a forwarded (per-buffer) variable also carries
/// LOCALIZED; GNU's redirect field holds one kind, so this bit keeps the
/// second.
pub(crate) const FLAG_LOCALIZED_BESIDE_FORWARDED: u64 = 1 << 14;
/// Emaxx: a record's bits from this shift up are its cell's C variable
/// state (`SymbolCell::c_variable_header'), which a mapped cell's header
/// holds: its slot, store and forward bits, its forward's kind or kboard
/// offset.  Bit 15 was the slot bit alone.
pub(crate) const RECORD_HEADER_SHIFT: u32 = 16;
