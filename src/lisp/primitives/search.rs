//! search.c's regexp entry points over the regex-emacs engine: the cache
//! of compiled patterns (`compile_pattern'), `looking_at_1',
//! `string_match_1' and `search_buffer_re', and the tables the matcher
//! reads through [`MatchEnv`]: case canonicalization, syntax with
//! `syntax-table' properties, categories, `word_boundary_p' and the
//! Unicode classes.  The text is matched in place: a buffer's two parts
//! on either side of its gap, or a string's bytes when they are its stored
//! form already.

use super::*;
use crate::lisp::regex_emacs::{self as rx, MatchEnv, MatchError, Pattern, Registers, Text};
use crate::lisp::types::{CharTableRef, Kind, SharedStringState};
use std::cell::{Cell, RefCell};

mod non_re;

/// REGEXP_CACHE_SIZE.
const REGEXP_CACHE_SIZE: usize = 20;

/// One compiled pattern of the cache (`struct regexp_cache').
struct CacheEntry {
    /// The pattern string's bytes in their internal encoding.
    regexp: Vec<u8>,
    multibyte: bool,
    /// The canonicalization the pattern was compiled to fold with.
    translate: Option<usize>,
    posix: bool,
    /// `search-spaces-regexp' when the pattern was compiled.
    whitespace: Option<(Vec<u8>, bool)>,
    /// The syntax table whose contents the pattern holds (`[:space:]',
    /// `[:word:]'), as GNU's `syntax_table' field: a root of every
    /// collection while cached (`mark_regexp_cache').
    syntax_table: Option<CharTableRef>,
    pattern: Pattern,
}

/// A cell of searchbufs: its compiled pattern, if any, and the next cell
/// in most-recently-used order.  A busy cell's pattern is the one the
/// search running it reads (GNU's `busy', set by compile_pattern while
/// the search reads `cp->buf'), so a search Lisp code runs inside the
/// matcher compiles its own copy into another cell.  The pattern stays in
/// its cell, held by its address (Box::leak's): the running search reads
/// it through the address while other searches' lookups pass the cell
/// over, and a Box, which claims its pointee wherever it is reached,
/// would claim the pattern the search holds into.  It is freed only while
/// its cell is not busy (`free_entry').
struct SearchBuf {
    entry: Option<std::ptr::NonNull<CacheEntry>>,
    busy: bool,
    next: Option<u8>,
}

impl Drop for SearchBuf {
    fn drop(&mut self) {
        free_entry(&mut self.entry);
    }
}

/// A pattern taken from a cell that is not busy freed, the cell empty.
fn free_entry(entry: &mut Option<std::ptr::NonNull<CacheEntry>>) {
    if let Some(entry) = entry.take() {
        // SAFETY: the address is Box::leak's, taken from its cell, which
        // is not busy: no search reads through it.
        drop(unsafe { Box::from_raw(entry.as_ptr()) });
    }
}

/// searchbufs and searchbuf_head: REGEXP_CACHE_SIZE cells linked most
/// recently used first.  Cells stay where they are; only the links move.
#[derive(Default)]
struct SearchBufs {
    cells: Vec<SearchBuf>,
    head: Option<u8>,
}

/// The compiled pattern of a busy cache cell, read by one search through
/// its address (search.c's `cp->buf'); the cell is no longer busy when
/// the search is done however it ends (GNU's unfreeze_pattern, run by an
/// unwind-protect).
struct LentPattern {
    entry: std::ptr::NonNull<CacheEntry>,
    cell: u8,
}

impl Drop for LentPattern {
    fn drop(&mut self) {
        release_cell(self.cell);
    }
}

impl std::ops::Deref for LentPattern {
    type Target = CacheEntry;
    fn deref(&self) -> &CacheEntry {
        // SAFETY: the cell is busy while this lives, so the pattern is
        // neither freed nor recompiled, and only this search uses it.
        unsafe { self.entry.as_ref() }
    }
}

impl std::ops::DerefMut for LentPattern {
    fn deref_mut(&mut self) -> &mut CacheEntry {
        // SAFETY: as `deref'; the collector reads the entry's table alone
        // (`mark_regexp_cache'), a field the search does not write.
        unsafe { self.entry.as_mut() }
    }
}

thread_local! {
    static SEARCHBUFS: RefCell<SearchBufs> = RefCell::new(SearchBufs::default());
    /// The character codes of the pattern compiled last, kept for the
    /// next compilation to read its pattern's into.
    static PATTERN_CODES: Cell<Vec<u32>> = const { Cell::new(Vec::new()) };
}

#[cfg(test)]
thread_local! {
    static COMPILES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The patterns compile_pattern has compiled on this thread.
#[cfg(test)]
pub(crate) fn elisp_regex_compile_count() -> usize {
    COMPILES.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn reset_elisp_regex_compile_count() {
    COMPILES.with(|count| count.set(0));
}

/// A string value, whether it is multibyte and its characters
/// (STRING_MULTIBYTE, SCHARS), read per statement; its bytes are read
/// where they are, as re_search reads SDATA, in `with_bytes'.
fn string_bytes(value: &Value) -> Option<(StringObjectRef, bool, usize)> {
    match value.kind() {
        Kind::StringObject(state) => {
            let (multibyte, chars) = state.with_state(|state| (state.is_multibyte(), state.len()));
            Some((state, multibyte, chars))
        }
        _ => None,
    }
}

/// The character codes of a pattern string: a multibyte string's
/// characters, a unibyte string's bytes.
fn pattern_codes(bytes: &[u8], multibyte: bool) -> Vec<u32> {
    let mut codes = Vec::new();
    pattern_codes_into(bytes, multibyte, &mut codes);
    codes
}

/// `pattern_codes' into CODES, which it empties first.
fn pattern_codes_into(bytes: &[u8], multibyte: bool, codes: &mut Vec<u32>) {
    codes.clear();
    if !multibyte || bytes.is_ascii() {
        codes.extend(bytes.iter().map(|&byte| u32::from(byte)));
        return;
    }
    codes.reserve(bytes.len());
    let mut offset = 0;
    while offset < bytes.len() {
        let (code, width) = crate::lisp::types::string_data::decode_character(&bytes[offset..])
            .expect("a string's bytes have the internal encoding");
        codes.push(code);
        offset += width;
    }
}

/// A string's text in the matcher's stored form: its own bytes when they
/// are that form already (ASCII, or multibyte UTF-8 with no character the
/// stored form reads otherwise), else the decoded text and its side table.
enum StringText {
    /// The string's data and its size, SDATA and SBYTES as search.c hands
    /// them to re_search: read where they are, through the data's own
    /// pointer, with no guard, as the match's quit checks run a quit's
    /// handlers, Lisp that may store into the string
    /// (`Text::from_data').  Its character and byte indices convert
    /// through fns.c's string_char_to_byte cache, on the string as it is
    /// when they are converted.
    InPlace(std::ptr::NonNull<u8>, usize, StringObjectRef),
    Decoded(String, Vec<(usize, u32)>),
}

/// Whether BYTES, a string's data, are the matcher's stored form.
fn stored_form_in_place(bytes: &[u8], multibyte: bool) -> bool {
    bytes.is_ascii()
        || (multibyte
            && std::str::from_utf8(bytes).is_ok_and(|text| {
                !text.chars().any(|ch| {
                    rx_storage_ambiguous(ch) && ch != crate::lisp::json::INVALID_UNICODE_SENTINEL
                })
            }))
}

impl StringText {
    /// The text of STRING, whose STATE is read in place
    /// (`StringObjectRef::with_state').
    fn new(state: &SharedStringState, string: StringObjectRef) -> Option<StringText> {
        let (bytes, multibyte, chars) = (state.bytes(), state.is_multibyte(), state.len());
        // A multibyte string of a byte a character is ASCII, and a
        // unibyte one is in place when it is; otherwise the scan is
        // remembered while the string holds the cache, as a search
        // repeated from later starts (`split-string') matches one string
        // again and again.  A short unibyte string is scanned at once,
        // for less than the cache costs: `apropos-internal' matches each
        // symbol's name once.
        const SHORT: usize = 64;
        if (multibyte && bytes.len() == chars)
            || (!multibyte && bytes.len() <= SHORT && bytes.is_ascii())
            || state.stored_text_in_place(|bytes| stored_form_in_place(bytes, multibyte))
        {
            // SAFETY: a string's data pointer is never null (an empty
            // string's is EMPTY_DATA's).
            let data = unsafe { std::ptr::NonNull::new_unchecked(state.data().cast_mut()) };
            return Some(StringText::InPlace(data, bytes.len(), string));
        }
        let (text, extended) =
            crate::lisp::types::string_data::decode_bytes(bytes, multibyte).ok()?;
        Some(StringText::Decoded(text, extended))
    }

    /// The text the matcher reads, MULTIBYTE as the string is.
    ///
    /// # Safety
    /// Nothing that could collect has run since `new' read the string's
    /// data pointer, and the match runs no Lisp but its quit checks'
    /// (`Text::from_data').
    unsafe fn text(&self, multibyte: bool) -> Text<'_> {
        match self {
            // SAFETY: the data's own pointer and size, as the caller's
            // contract keeps them.
            StringText::InPlace(data, size, _) => unsafe {
                Text::from_data(*data, *size, multibyte, false)
            },
            StringText::Decoded(text, extended) => {
                Text::from_str(text, multibyte, !extended.is_empty())
            }
        }
    }

    /// The text's length in bytes.
    fn len(&self) -> usize {
        match self {
            StringText::InPlace(_, size, _) => *size,
            StringText::Decoded(text, _) => text.len(),
        }
    }

    /// The decoded text, which the matcher's object reads positions in;
    /// none for a string read in place.
    fn decoded(&self) -> &str {
        match self {
            StringText::InPlace(..) => "",
            StringText::Decoded(text, _) => text,
        }
    }

    /// The matcher's object for this text of STRING.
    fn object(&self, string: Value) -> Object<'_> {
        match self {
            StringText::InPlace(.., in_place) => Object::String {
                text: "",
                extended: &[],
                in_place: Some(*in_place),
                string: Some(string),
            },
            StringText::Decoded(text, extended) => Object::String {
                text,
                extended,
                in_place: None,
                string: Some(string),
            },
        }
    }

    /// Whether the string read in place is still a character a byte
    /// after a match, string_byte_to_char's first test on the string as
    /// it is now.
    fn still_ascii(&self) -> bool {
        match self {
            StringText::InPlace(.., string) => {
                string.with_bytes_and_chars(|bytes, chars| bytes.len() == chars)
            }
            StringText::Decoded(..) => false,
        }
    }

    fn extended(&self) -> &[(usize, u32)] {
        match self {
            StringText::InPlace(..) => &[],
            StringText::Decoded(_, extended) => extended,
        }
    }

    /// The string read in place, whose positions convert through the cache.
    fn in_place(&self) -> Option<StringObjectRef> {
        match self {
            StringText::InPlace(.., string) => Some(*string),
            StringText::Decoded(..) => None,
        }
    }

    /// The byte offset in `text' of character INDEX.
    fn char_to_byte(&self, index: usize) -> usize {
        match self {
            StringText::InPlace(.., string) => string.with_state(|state| state.char_to_byte(index)),
            StringText::Decoded(text, _) => ropey::str_utils::char_to_byte_idx(text, index),
        }
    }

    /// The character index of byte offset OFFSET in `text'.
    fn byte_to_char(&self, offset: usize) -> usize {
        match self {
            StringText::InPlace(.., string) => {
                string.with_state(|state| state.byte_to_char_after_a_match(offset))
            }
            StringText::Decoded(text, _) => ropey::str_utils::byte_to_char_idx(text, offset),
        }
    }
}

/// Whether a character's stored form is a raw-byte marker.
fn rx_storage_ambiguous(ch: char) -> bool {
    (0xE080..=0xE0FF).contains(&(ch as u32))
}

/// What the matcher searches.
enum Object<'t> {
    /// Compiling: no text.
    None,
    Buffer {
        /// The buffer text the match reads, with BEGV and point.
        snapshot: &'t BufferSnapshot,
        /// A byte offset and its character offset, point's to begin with
        /// and then the one converted last: the position
        /// buf_bytepos_to_charpos counts a nearby one from.
        known: Cell<(usize, usize)>,
    },
    String {
        /// The string's decoded text, empty when its own data is read in
        /// place (IN_PLACE).
        text: &'t str,
        extended: &'t [(usize, u32)],
        /// The string whose own bytes the match reads, for its position
        /// cache.
        in_place: Option<StringObjectRef>,
        /// The string object (`re_match_object'), None for text without
        /// one (GNU's t).
        string: Option<Value>,
    },
}

/// The matcher's view of the interpreter (GNU's current buffer, gl_state
/// and the case and category tables).
pub(super) struct LispMatchEnv<'a, 't> {
    interp: &'a mut Interpreter,
    env: &'a mut Env,
    /// The translate table the pattern folds with, a case_canon_table
    /// (the pattern buffer's `translate'), read at each RE_TRANSLATE.
    canon: Option<CharTableRef>,
    syntax_table: CharTableRef,
    /// gl_state as RE_SETUP_SYNTAX_TABLE_FOR_OBJECT leaves it, when
    /// `parse-sexp-lookup-properties' is set; without it SYNTAX reads the
    /// buffer's table.
    gl: Option<Box<super::syntax_scan::GlState>>,
    object: Object<'t>,
    /// An error from `internal--syntax-propertize', raised at the next
    /// quit check.
    error: Option<LispError>,
    categories: Option<CharTableRef>,
    /// The buffer text the match reads in place, whose bytes are kept
    /// before the match runs what could run Lisp.
    snapshot: Option<&'t BufferSnapshot>,
}

impl Drop for LispMatchEnv<'_, '_> {
    fn drop(&mut self) {
        if let Some(gl) = self.gl.take() {
            super::syntax_scan::GlState::release(gl);
        }
    }
}

impl<'a, 't> LispMatchEnv<'a, 't> {
    /// An environment folding case with the canonicalization CANON (a
    /// case_canon_table), or not at all.
    fn new(interp: &'a mut Interpreter, env: &'a mut Env, canon: Option<CharTableRef>) -> Self {
        let syntax_table = interp.current_syntax_table_id();
        LispMatchEnv {
            interp,
            env,
            canon,
            syntax_table,
            gl: None,
            object: Object::None,
            error: None,
            categories: None,
            snapshot: None,
        }
    }

    /// The buffer text the match reads, SNAPSHOT's, kept before Lisp can
    /// run (`keep_text'): the matcher's text and point's offset in it.
    #[inline(always)]
    fn reads(&mut self, snapshot: &'t BufferSnapshot) -> (Text<'t>, usize) {
        self.snapshot = Some(snapshot);
        let (text, object, point) = snapshot.matcher_parts();
        self.object = object;
        (text, point)
    }

    /// parse_sexp_propertize's error, signaled where the syntax lookup
    /// called internal--syntax-propertize: the search that called it
    /// ends there, its registers BEFORE it (the last match's) kept as
    /// GNU's longjmp leaves search_regs.
    fn end_at_propertize_error(
        &mut self,
        registers: &mut Registers,
        before: Option<Registers>,
    ) -> Result<(), LispError> {
        match self.error.take() {
            Some(error) => {
                if let Some(before) = before {
                    *registers = before;
                }
                Err(error)
            }
            None => Ok(()),
        }
    }

    /// The bytes of the text the match reads kept from a change, before
    /// it runs what could run Lisp: a quit's handler (the debugger, the
    /// hooks of kill-emacs), a pending signal's, a syntax lookup's
    /// internal--syntax-propertize.
    #[inline]
    fn keep_text(&self) {
        if let Some(snapshot) = self.snapshot {
            snapshot.keep_text();
        }
    }

    /// BUFFER_SYNTAX: the syntax class of C in the buffer's own table.
    #[inline]
    fn plain_class(&self, c: u32) -> u8 {
        (super::syntax_scan::entry_flags(self.syntax_table.get(c)) & 0xff) as u8
    }

    /// The character position of byte offset AT in the text.
    fn charpos(&self, at: usize) -> usize {
        match &self.object {
            Object::Buffer { snapshot, known } => {
                if snapshot.ascii {
                    snapshot.begv + at
                } else {
                    snapshot.begv + snapshot.range.char_offset_from(known, at)
                }
            }
            Object::String {
                in_place: Some(state),
                ..
            } => state.borrow().byte_to_char_after_a_match(at),
            Object::String { text, .. } => ropey::str_utils::byte_to_char_idx(text, at),
            Object::None => at,
        }
    }

    /// `setup_syntax' with a gl_state to release or to make: the one left
    /// released, then, for a buffer or a string with intervals when
    /// `parse-sexp-lookup-properties' is set, update_syntax_table's at AT.
    #[inline(never)]
    fn setup_syntax_properties(&mut self, at: usize) {
        use super::syntax_scan::{GlObject, GlState};
        if let Some(gl) = self.gl.take() {
            GlState::release(gl);
        }
        let object = match &self.object {
            Object::Buffer { .. } => GlObject::Buffer,
            Object::String {
                string: Some(string),
                ..
            } if matches!(string.kind(), Kind::StringObject(state)
                    if state.borrow().props.has_intervals()) =>
            {
                GlObject::String(*string)
            }
            // Text without intervals has no `syntax-table' property:
            // update_syntax_table's interval_of finds none and returns,
            // leaving the buffer's table, which the matcher reads without
            // gl_state too.
            Object::String { .. } | Object::None => return,
        };
        if !self.interp.parse_sexp_lookup_properties() {
            return;
        }
        self.keep_text();
        let (gl, error) = GlState::for_regexp(self.interp, object, || self.charpos(at));
        if let Some(error) = error {
            self.error.get_or_insert(error);
        }
        self.gl = Some(gl);
    }

    fn category_table(&mut self) -> CharTableRef {
        if let Some(table) = self.categories {
            return table;
        }
        let table = current_category_table(self.interp);
        self.categories = Some(table);
        table
    }

    /// The `unicode-category-table' value for C, GNU's general category
    /// number.
    fn general_category(&self, c: u32) -> Option<i64> {
        general_category(self.interp, c)
    }
}

/// `unicode-category-table''s value for C: character.h's general category
/// number, or None where the entry is no fixnum.
fn general_category(interp: &Interpreter, c: u32) -> Option<i64> {
    let table = interp.symbol_value_key(cached_symbol!("unicode-category-table"))?;
    match table.kind() {
        Kind::CharTable(table) => table.get(c).integer_value(),
        _ => None,
    }
}

/// character.c:graphic_base_p: C's category is a fixnum and none of the
/// marks, separators or control, surrogate, format and unassigned codes.
pub(crate) fn graphic_base_p(interp: &Interpreter, c: u32) -> bool {
    use unicode::*;
    general_category(interp, c)
        .is_some_and(|cat| !matches!(cat, MN | MC | ME | ZS | ZL | ZP | CC | CS | CF | CN))
}

/// The current buffer's category table.
pub(super) fn current_category_table(interp: &mut Interpreter) -> CharTableRef {
    interp
        .initialized_current_category_table_id()
        .unwrap_or_else(|| interp.ensure_standard_category_table())
}

/// CATEGORY_MEMBER of a category set (a bool-vector).
pub(crate) fn category_member(set: &Value, category: u8) -> bool {
    set.bool_vector_ref()
        .is_some_and(|set| set.get(usize::from(category)) == Some(true))
}

/// The variables category.c's word_boundary_p reads:
/// `char-script-table', `word-separating-categories' and
/// `word-combining-categories'.
#[derive(Clone, Copy)]
pub(super) struct WordBoundaryVars {
    scripts: Option<CharTableRef>,
    separating: Value,
    combining: Value,
}

impl WordBoundaryVars {
    pub(super) fn read(interp: &Interpreter) -> Self {
        let scripts = match interp
            .symbol_value_key(cached_symbol!("char-script-table"))
            .map(|value| value.kind())
        {
            Some(Kind::CharTable(table)) => Some(table),
            _ => None,
        };
        let list = |key| interp.symbol_value_key(key).unwrap_or(Value::Nil);
        WordBoundaryVars {
            scripts,
            separating: list(cached_symbol!("word-separating-categories")),
            combining: list(cached_symbol!("word-combining-categories")),
        }
    }
}

/// category.c's word_boundary_p, TABLE the current category table.
pub(super) fn word_boundary_p(interp: &Interpreter, table: CharTableRef, c1: u32, c2: u32) -> bool {
    word_boundary_p_with(WordBoundaryVars::read(interp), table, c1, c2)
}

/// word_boundary_p with the variables VARS read.
pub(super) fn word_boundary_p_with(
    vars: WordBoundaryVars,
    table: CharTableRef,
    c1: u32,
    c2: u32,
) -> bool {
    let same_script = match vars.scripts {
        Some(scripts) => crate::lisp::types::eq(scripts.get(c1), scripts.get(c2)),
        None => true,
    };
    let (tail, default_result) = if same_script {
        (vars.separating, false)
    } else {
        (vars.combining, true)
    };
    let set1 = table.get(c1);
    if set1.is_nil() {
        return default_result;
    }
    let set2 = table.get(c2);
    if set2.is_nil() {
        return default_result;
    }
    if set1.word() == set2.word() {
        // One set for both characters, as modify-category-entry's
        // hash_get_category_set makes equal sets one object: a category
        // is in both or in neither, so of GNU's tests below only a pair
        // of two nils can hold.
        let mut tail = tail;
        while let Some(cell) = tail.cons_ref() {
            if let Some(elt) = cell.car.get().cons_ref()
                && elt.car.get().is_nil()
                && elt.cdr.get().is_nil()
            {
                return !default_result;
            }
            tail = cell.cdr.get();
        }
        return default_result;
    }
    // CATEGORY_MEMBER of each set, read as the bool-vector it is.
    let (set1, set2) = (set1.bool_vector_ref(), set2.bool_vector_ref());
    let member = |set: Option<crate::lisp::types::BoolVectorRef>, category: u8| {
        set.is_some_and(|set| set.get(usize::from(category)) == Some(true))
    };
    let category = |value: Value| {
        value
            .integer_value()
            .filter(|code| (0x20..0x7F).contains(code))
            .map(|code| code as u8)
    };
    let mut tail = tail;
    while let Some(cell) = tail.cons_ref() {
        if let Some(elt) = cell.car.get().cons_ref() {
            let (first, second) = (elt.car.get(), elt.cdr.get());
            // The pair's second category is tested only when its first
            // matches, as GNU's && reads them.
            if (first.is_nil()
                || category(first).is_some_and(|cat| member(set1, cat) && !member(set2, cat)))
                && (second.is_nil()
                    || category(second).is_some_and(|cat| !member(set1, cat) && member(set2, cat)))
            {
                return !default_result;
            }
        }
        tail = cell.cdr.get();
    }
    default_result
}

/// character.h's general categories the predicates test.
mod unicode {
    pub(super) const LU: i64 = 1;
    pub(super) const LL: i64 = 2;
    pub(super) const LT: i64 = 3;
    pub(super) const LM: i64 = 4;
    pub(super) const LO: i64 = 5;
    pub(super) const MN: i64 = 6;
    pub(super) const MC: i64 = 7;
    pub(super) const ME: i64 = 8;
    pub(super) const ND: i64 = 9;
    pub(super) const NL: i64 = 10;
    pub(super) const ZS: i64 = 23;
    pub(super) const ZL: i64 = 24;
    pub(super) const ZP: i64 = 25;
    pub(super) const CC: i64 = 26;
    pub(super) const CF: i64 = 27;
    pub(super) const CS: i64 = 28;
    pub(super) const CN: i64 = 30;
}

impl MatchEnv for LispMatchEnv<'_, '_> {
    #[inline]
    fn translate(&mut self, c: u32) -> u32 {
        match self.canon {
            Some(canon) => canon.translate(c),
            None => c,
        }
    }

    /// RE_SETUP_SYNTAX_TABLE_FOR_OBJECT: the buffer's syntax table, which
    /// the environment read as it began, and gl_state for the object only
    /// when `parse-sexp-lookup-properties' is set (update_syntax_table),
    /// or to release the one an earlier match of this environment left.
    #[inline]
    fn setup_syntax(&mut self, at: usize) {
        if self.gl.is_some() || self.interp.parse_sexp_lookup_properties() {
            self.setup_syntax_properties(at);
        }
    }

    fn syntax(&mut self, c: u32, at: usize) -> u8 {
        let Some(lookup) = self.gl.as_ref().map(|gl| gl.lookup_properties()) else {
            return self.plain_class(c);
        };
        if lookup {
            // RE_SYNTAX_TABLE_BYTE_TO_CHAR and UPDATE_SYNTAX_TABLE.
            let charpos = self.charpos(at);
            let gl = self.gl.as_mut().expect("gl_state was set up");
            if let Err(error) = gl.update(self.interp, self.env, charpos) {
                self.error.get_or_insert(error);
            }
        }
        self.gl.as_mut().expect("gl_state was set up").syntax(c)
    }

    fn buffer_syntax(&mut self, c: u32) -> u8 {
        self.plain_class(c)
    }

    fn buffer_syntax_ascii(&mut self) -> [u8; 128] {
        self.syntax_table
            .ascii_get_all()
            .map(|entry| (super::syntax_scan::entry_flags(entry) & 0xff) as u8)
    }

    fn has_category(&mut self, c: u32, category: u8) -> bool {
        let table = self.category_table();
        let set = table.get(c);
        category_member(&set, category)
    }

    fn word_boundary_p(&mut self, c1: u32, c2: u32) -> bool {
        let table = self.category_table();
        word_boundary_p(self.interp, table, c1, c2)
    }

    fn alphabeticp(&mut self, c: u32) -> bool {
        use unicode::*;
        matches!(
            self.general_category(c),
            Some(LU | LL | LT | LM | LO | MN | MC | ME | NL)
        )
    }

    fn alphanumericp(&mut self, c: u32) -> bool {
        use unicode::*;
        matches!(
            self.general_category(c),
            Some(LU | LL | LT | LM | LO | MN | MC | ME | NL | ND)
        )
    }

    fn graphicp(&mut self, c: u32) -> bool {
        use unicode::*;
        self.general_category(c)
            .is_some_and(|cat| !matches!(cat, ZS | ZL | ZP | CC | CS | CN))
    }

    fn printablep(&mut self, c: u32) -> bool {
        use unicode::*;
        self.general_category(c)
            .is_some_and(|cat| !matches!(cat, CC | CS | CN))
    }

    fn blankp(&mut self, c: u32) -> bool {
        self.general_category(c) == Some(unicode::ZS)
    }

    fn lowercasep(&mut self, c: u32) -> bool {
        super::case::current_case_classes(self.interp, c).0
    }

    fn uppercasep(&mut self, c: u32) -> bool {
        super::case::current_case_classes(self.interp, c).1
    }

    fn point(&self) -> Option<usize> {
        match &self.object {
            Object::Buffer { snapshot, .. } => Some(snapshot.point_byte - snapshot.begv_byte),
            _ => None,
        }
    }

    fn side_table_char(&mut self, at: usize) -> Option<u32> {
        match &self.object {
            Object::Buffer { .. } => {
                let pos = self.charpos(at);
                self.interp.buffer.borrow().extended_char_at(pos)
            }
            Object::String { extended, .. } => {
                let index = self.charpos(at);
                extended
                    .binary_search_by_key(&index, |(position, _)| *position)
                    .ok()
                    .map(|found| extended[found].1)
            }
            Object::None => None,
        }
    }

    #[inline]
    fn maybe_quit(&mut self) -> Result<bool, LispError> {
        // Tested before it is taken: the matcher asks at every failure,
        // and a take would store the empty slot back each time.
        if self.error.is_some()
            && let Some(error) = self.error.take()
        {
            return Err(error);
        }
        if self.interp.quit_check_clear() {
            return Ok(false);
        }
        self.process_quit()
    }
}

impl LispMatchEnv<'_, '_> {
    /// maybe_quit's handler, out of the matcher's way: it runs with the
    /// text kept and the match's gl_state a root; then the buffer text the
    /// match reads is read where the handler's Lisp changed it in place
    /// (`BufferSnapshot::reread_in_place').
    #[cold]
    #[inline(never)]
    fn process_quit(&mut self) -> Result<bool, LispError> {
        self.keep_text();
        match self.gl.as_deref() {
            Some(gl) => {
                let env = &mut *self.env;
                self.interp
                    .with_lisp_stack_roots(gl, |interp| interp.maybe_quit(env))
            }
            None => self.interp.maybe_quit(self.env),
        }?;
        Ok(self
            .snapshot
            .is_some_and(|snapshot| snapshot.reread_in_place()))
    }
}

fn invalid_regexp(message: &str) -> LispError {
    LispError::SignalValue(Value::list([
        Value::Symbol("invalid-regexp".into()),
        Value::String(SharedText::from_host_str(message)),
    ]))
}

/// matcher_overflow.
fn matcher_overflow() -> LispError {
    LispError::Signal("Stack overflow in regexp matcher".into())
}

fn match_error(error: MatchError) -> LispError {
    match error {
        MatchError::Overflow => matcher_overflow(),
        MatchError::Lisp(error) => error,
    }
}

/// compile_pattern: the cached compilation of REGEXP for the current
/// buffer's tables, its cell busy until `release_pattern'.  The cells are
/// looked at most recently used first; a pattern not found is compiled
/// into the first empty cell or else the least recently used one that is
/// not busy, and the cell used goes to the front.
/// Fstring_equal's test of two patterns' bytes: the lengths, then the
/// bytes.  Two empty ones are equal without memcmp: an empty pattern's
/// saved copy is an empty vector, whose pointer is a placeholder rather
/// than an address, and a zero-length memcmp through it measured some 200
/// cycles on the Xeon these numbers come from, against 5 through real
/// addresses (the `""' of `apropos-internal' paid that twice a symbol).
#[inline]
fn same_bytes(saved: &[u8], now: &[u8]) -> bool {
    saved.len() == now.len() && (saved.is_empty() || saved == now)
}

fn compile_pattern(
    menv: &mut LispMatchEnv<'_, '_>,
    regexp: &Value,
    posix: bool,
) -> Result<LentPattern, LispError> {
    // The patterns' bytes are read per statement, as compile_pattern's
    // SDATA: the lookup, the reading of their characters and the copy
    // after the compilation each run no Lisp.
    let (regexp_string, multibyte, _) = string_bytes(regexp)
        .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *regexp))?;
    let translate = menv.canon.map(CharTableRef::identity);
    let fold = translate.is_some();
    let whitespace = menv
        .interp
        .symbol_value_key(cached_symbol!("search-spaces-regexp"))
        .filter(|value| matches!(value.kind(), Kind::StringObject(_)));
    let whitespace_bytes = whitespace
        .as_ref()
        .and_then(string_bytes)
        .map(|(string, multibyte, _)| (string, multibyte));
    let syntax_table = menv.syntax_table;

    let matches = |entry: &CacheEntry, bytes: &[u8]| {
        same_bytes(&entry.regexp, bytes)
            && entry.multibyte == multibyte
            && entry.translate == translate
            && entry.posix == posix
            && entry.syntax_table.is_none_or(|table| table == syntax_table)
            && match (&entry.whitespace, whitespace_bytes) {
                (None, None) => true,
                (Some((saved, saved_multibyte)), Some((now, now_multibyte))) => {
                    now.with_bytes(|now| same_bytes(saved, now))
                        && *saved_multibyte == now_multibyte
                }
                _ => false,
            }
    };
    // The cell found or to compile into, marked busy and moved to the
    // front; with it, what it held and whether that is this pattern.
    // None when every cell is busy.
    // The regexp's bytes are read in place for the lookup, which runs no
    // Lisp; string_bytes found no mutable guard on it.
    let lent = regexp_string.with_bytes_and_chars(|bytes, _| {
        SEARCHBUFS.with(|cache| {
            let mut cache = cache.borrow_mut();
            let cache = &mut *cache;
            if cache.cells.is_empty() {
                cache.cells = (0..REGEXP_CACHE_SIZE)
                    .map(|index| SearchBuf {
                        entry: None,
                        busy: false,
                        next: (index + 1 < REGEXP_CACHE_SIZE).then_some((index + 1) as u8),
                    })
                    .collect();
                cache.head = Some(0);
            }
            let mut previous = None;
            let mut current = cache.head;
            let mut least_recent = None;
            let mut chosen = None;
            while let Some(index) = current {
                let cell = &cache.cells[usize::from(index)];
                if !cell.busy {
                    match &cell.entry {
                        None => {
                            chosen = Some((previous, index, false));
                            break;
                        }
                        // SAFETY: the cell is not busy: its pattern is
                        // no search's, and only read here.
                        Some(entry) if matches(unsafe { entry.as_ref() }, bytes) => {
                            chosen = Some((previous, index, true));
                            break;
                        }
                        Some(_) => least_recent = Some((previous, index, false)),
                    }
                }
                previous = current;
                current = cell.next;
            }
            let (previous, index, found) = chosen.or(least_recent)?;
            if let Some(previous) = previous {
                cache.cells[usize::from(previous)].next = cache.cells[usize::from(index)].next;
                cache.cells[usize::from(index)].next = cache.head;
                cache.head = Some(index);
            }
            let cell = &mut cache.cells[usize::from(index)];
            cell.busy = true;
            Some((index, cell.entry, found))
        })
    });
    let Some((cell, held, found)) = lent else {
        return Err(LispError::Signal("Too much matching reentrancy".into()));
    };
    let held = match held {
        Some(entry) if found => return Ok(LentPattern { entry, cell }),
        held => held,
    };

    #[cfg(test)]
    COMPILES.with(|count| count.set(count.get() + 1));
    // compile_pattern_1 compiles into the cell's own buffer, as this
    // compiles into the storage of the pattern the cell held.
    let mut codes = PATTERN_CODES.take();
    regexp_string.with_bytes(|bytes| pattern_codes_into(bytes, multibyte, &mut codes));
    let whitespace_codes = whitespace_bytes
        .map(|(string, multibyte)| string.with_bytes(|bytes| pattern_codes(bytes, multibyte)));
    // SAFETY: the cell is busy, so its pattern is this search's alone.
    let buffer = held
        .map(|entry| std::mem::take(unsafe { &mut (*entry.as_ptr()).pattern.buffer }))
        .unwrap_or_default();
    let compiled = rx::compile(
        &codes,
        multibyte,
        posix,
        whitespace_codes.as_deref(),
        fold,
        menv,
        buffer,
    );
    PATTERN_CODES.set(codes);
    let pattern = compiled.map_err(|error| {
        // compile_pattern_1 leaves the cell empty.
        release_emptied_cell(cell);
        invalid_regexp(error.message())
    })?;
    let syntax_table = pattern.used_syntax.then_some(syntax_table);
    let whitespace =
        whitespace_bytes.map(|(string, multibyte)| (string.with_bytes(<[u8]>::to_vec), multibyte));
    let entry = match held {
        Some(mut address) => {
            // SAFETY: as above; the pattern is compiled into in place.
            let entry = unsafe { address.as_mut() };
            entry.regexp.clear();
            regexp_string.with_bytes(|bytes| entry.regexp.extend_from_slice(bytes));
            entry.multibyte = multibyte;
            entry.translate = translate;
            entry.posix = posix;
            entry.whitespace = whitespace;
            entry.syntax_table = syntax_table;
            entry.pattern = pattern;
            address
        }
        None => {
            let entry = std::ptr::NonNull::from(Box::leak(Box::new(CacheEntry {
                regexp: regexp_string.with_bytes(<[u8]>::to_vec),
                multibyte,
                translate,
                posix,
                whitespace,
                syntax_table,
                pattern,
            })));
            SEARCHBUFS.with_borrow_mut(|cache| cache.cells[usize::from(cell)].entry = Some(entry));
            entry
        }
    };
    Ok(LentPattern { entry, cell })
}

/// search.c:clear_regexp_cache, after a syntax table changes: every
/// pattern holding syntax-table contents is compiled again, but for the
/// busy ones.
pub(crate) fn clear_regexp_cache() {
    SEARCHBUFS.with(|cache| {
        for cell in &mut cache.borrow_mut().cells {
            // SAFETY: a cell that is not busy is no search's: its pattern
            // is read here alone.
            if !cell.busy
                && cell
                    .entry
                    .is_some_and(|entry| unsafe { entry.as_ref() }.syntax_table.is_some())
            {
                free_entry(&mut cell.entry);
            }
        }
    });
}

/// syms_of_search's staticpro of each searchbufs[i].syntax_table: the
/// cached patterns' tables, a busy cell's among them, marked by every
/// collection on this thread.  The field is read alone through the
/// address: a running search holds the pattern it matches with.
pub(crate) fn mark_regexp_cache(mark: &mut dyn FnMut(&Value)) {
    SEARCHBUFS.with_borrow(|cache| {
        for cell in &cache.cells {
            // SAFETY: the address is a live pattern's (freed only once
            // taken from its cell), and its `syntax_table' field is
            // written only by the search whose cell is busy, which runs
            // no collection while it writes it.
            if let Some(entry) = cell.entry
                && let Some(table) =
                    unsafe { std::ptr::addr_of!((*entry.as_ptr()).syntax_table).read() }
            {
                mark(&Value::CharTable(table));
            }
        }
    });
}

/// A search is done with its pattern: its cell is no longer busy.
fn release_pattern(lent: LentPattern) {
    drop(lent);
}

/// CELL is not busy.
fn release_cell(cell: u8) {
    let _ = SEARCHBUFS.try_with(|cache| {
        cache.borrow_mut().cells[usize::from(cell)].busy = false;
    });
}

/// CELL, whose compilation failed, is empty and not busy.
fn release_emptied_cell(cell: u8) {
    let _ = SEARCHBUFS.try_with(|cache| {
        let cell = &mut cache.borrow_mut().cells[usize::from(cell)];
        cell.busy = false;
        free_entry(&mut cell.entry);
    });
}

/// The buffer's accessible text as the matcher reads it without holding
/// the buffer, as looking_at_1 takes BEGV_ADDR, GPT_BYTE and the rest:
/// the buffer's own bytes in place, as raw parts (`text_halves_unguarded'),
/// and the fields of the region and point.  Before the match runs anything
/// that can run Lisp it shares the bytes (`keep_text'), as
/// re_match_2_internal sets inhibit_shrinking before a syntax lookup can
/// call internal--syntax-propertize: a change of the text then copies
/// them, and the match goes on reading the bytes it started with, or the
/// changed ones where GNU's would read them (`reread_in_place',
/// `reread_text').
struct BufferSnapshot {
    /// Where the text's bytes were when the snapshot was taken, for the
    /// checks of `take's contract.
    #[cfg(debug_assertions)]
    seen: crate::buffer::GapLayout,
    /// The accessible text's parts before the gap and after it, as
    /// looking_at_1 takes BEGV_ADDR, GPT_BYTE and GAP_END_ADDR.
    range: SnapshotRange,
    /// The parts the matcher reads now: `range's, or, after a quit's Lisp
    /// changed the text where it lies, the bytes at the same offsets of
    /// the allocation (`reread_in_place').
    reading: Cell<crate::lisp::regex_emacs::GapRange>,
    /// The buffer the text is of, and the share of its bytes once kept.
    buffer: crate::lisp::types::BufferRef,
    kept: std::cell::OnceCell<crate::buffer::ScanText>,
    /// The share of the changed bytes read since a quit's Lisp changed
    /// them, and how they are read.
    reread: RefCell<Option<crate::buffer::ScanText>>,
    reread_as: Cell<Reread>,
    begv: usize,
    begv_byte: usize,
    zv: usize,
    zv_byte: usize,
    point: usize,
    /// Point's byte, as GNU's PT_BYTE: the matcher starts there.
    point_byte: usize,
    multibyte: bool,
    side: bool,
    ascii: bool,
}

/// How a snapshot reads its text after a quit's Lisp changed it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reread {
    /// It did not: the snapshot's own bytes, or the kept copy of them.
    No,
    /// The bytes at the offsets of the allocation the parts were taken
    /// at, as GNU's matcher reads them through its pointers.
    InPlace,
    /// The text as it now is, at the same byte positions, as boyer_moore
    /// reads BYTE_POS_ADDR again.
    Text,
}

/// A snapshot's accessible text as the matcher's object reads it: its
/// parts before the gap and after it, and its characters.
#[derive(Clone, Copy)]
struct SnapshotRange {
    parts: crate::lisp::regex_emacs::GapRange,
    chars: usize,
}

impl SnapshotRange {
    /// The character offset of byte offset AT, counted from the nearest
    /// of KNOWN's offset and the range's ends, as buf_bytepos_to_charpos
    /// counts from the nearest position it knows; AT is then the one
    /// known.
    fn char_offset_from(&self, known: &Cell<(usize, usize)>, at: usize) -> usize {
        let (byte, char) = [known.get(), (0, 0), (self.parts.len_bytes(), self.chars)]
            .into_iter()
            .min_by_key(|&(byte, _)| byte.abs_diff(at))
            .expect("known offsets");
        let offset = if at >= byte {
            char + self.chars_in(byte, at)
        } else {
            char - self.chars_in(at, byte)
        };
        known.set((at, offset));
        offset
    }

    /// The characters bytes FROM..TO of the range begin.
    fn chars_in(&self, from: usize, to: usize) -> usize {
        // SAFETY: the parts are the snapshot's, which its share keeps once
        // Lisp can run and nothing changes before (`BufferSnapshot::take's
        // contract).
        unsafe { self.parts.chars_between(from, to) }
    }
}

impl Drop for BufferSnapshot {
    fn drop(&mut self) {
        // `take's contract: a text read in place, its bytes not kept, saw
        // no change.
        #[cfg(debug_assertions)]
        assert!(
            self.kept.get().is_some()
                || self
                    .buffer
                    .state
                    .try_borrow()
                    .map_or(true, |buffer| buffer.text_layout() == self.seen),
            "the text changed under a match that read it in place"
        );
    }
}

impl BufferSnapshot {
    /// The current buffer's accessible text and positions, read from its
    /// fields: the caller shares the bytes at once (`keep_text') when the
    /// match can run Lisp from its start.
    ///
    /// # Safety
    /// Until `keep_text' shares the bytes, nothing changes the buffer's
    /// text: the caller runs no Lisp and no collection and makes no
    /// change, and keeps the text before it lets the matcher run what
    /// could (`LispMatchEnv::keep_text').  The snapshot's own reads of
    /// the parts rely on it.
    #[inline(always)]
    unsafe fn take(interp: &Interpreter) -> BufferSnapshot {
        let buffer = interp.buffer;
        let view = buffer.text_halves_unguarded();
        let parts = crate::lisp::regex_emacs::GapRange::from_raw_parts(view.parts);
        BufferSnapshot {
            #[cfg(debug_assertions)]
            seen: view.layout,
            range: SnapshotRange {
                parts,
                chars: view.zv - view.begv,
            },
            reading: Cell::new(parts),
            buffer,
            kept: std::cell::OnceCell::new(),
            reread: RefCell::new(None),
            reread_as: Cell::new(Reread::No),
            begv: view.begv,
            begv_byte: view.begv_byte,
            zv: view.zv,
            zv_byte: view.zv_byte,
            point: view.point,
            point_byte: view.point_byte,
            multibyte: view.multibyte,
            side: view.side,
            ascii: view.ascii,
        }
    }

    /// freeze_buffer_relocation's counterpart for a match about to run
    /// what can run Lisp: the bytes the snapshot reads shared, so that a
    /// change of the text copies them first.
    fn keep_text(&self) {
        self.kept.get_or_init(|| {
            let buffer = self.buffer.borrow();
            #[cfg(debug_assertions)]
            assert!(
                buffer.text_layout() == self.seen,
                "the text changed before its bytes were kept"
            );
            buffer.scan_text()
        });
    }

    /// After a quit's Lisp ran in the match, which kept the text first:
    /// when the Lisp changed the text where it lies (no
    /// enlarge_buffer_text: the allocation is as long as the kept one,
    /// which the change copied), the matcher reads the buffer's bytes at
    /// the offsets of the allocation its parts were taken at, as GNU's
    /// re_match_2_internal reads on through string1 and string2, and a
    /// share keeps them.  A reallocated text leaves GNU's matcher reading
    /// what the reallocation left, undefined: the match goes on reading
    /// the bytes it read.  Whether the parts it reads changed.
    #[cold]
    #[inline(never)]
    fn reread_in_place(&self) -> bool {
        let Some(kept) = self.kept.get() else {
            return false;
        };
        let Ok(now) = self
            .buffer
            .state
            .try_borrow()
            .map(|buffer| buffer.scan_text())
        else {
            return false;
        };
        let mut reread = self.reread.borrow_mut();
        if reread.as_ref().unwrap_or(kept).shares_bytes_with(&now) {
            return false;
        }
        let Some(parts) = now.raw_parts_as(kept.layout(), self.begv_byte, self.zv_byte) else {
            return false;
        };
        self.reading
            .set(crate::lisp::regex_emacs::GapRange::from_raw_parts(parts));
        *reread = Some(now);
        self.reread_as.set(Reread::InPlace);
        true
    }

    /// After boyer_moore's quit check ran Lisp, which kept the text first:
    /// when the Lisp changed the text, the text as it now is from where
    /// BEGV was, SIZE bytes of it or SIZE characters when CHARS (a unibyte
    /// buffer's, its byte positions), fewer when it ends before, as
    /// boyer_moore reads BYTE_POS_ADDR again at the same positions; with
    /// a share keeping them, and how many bytes or characters they are.
    /// GNU's reads go on to LIM_BYTE past a text that is now shorter (its
    /// terminating 0, then past its allocation): here the search reads
    /// the text there is.
    #[cold]
    #[inline(never)]
    fn reread_text(
        &self,
        size: usize,
        chars: bool,
    ) -> Option<(crate::lisp::regex_emacs::GapRange, usize)> {
        let kept = self.kept.get()?;
        let now = self.buffer.state.try_borrow().ok()?.scan_text();
        let mut reread = self.reread.borrow_mut();
        if reread.as_ref().unwrap_or(kept).layout() == now.layout() {
            return None;
        }
        let ((start, end), size) = if chars {
            let start = (self.begv - 1).min(now.chars());
            let end = (start + size).min(now.chars());
            (
                (now.char_to_byte(start), now.char_to_byte(end)),
                end - start,
            )
        } else {
            let end = (self.begv_byte + size).min(now.len());
            let start = self.begv_byte.min(end);
            ((start, end), end - start)
        };
        let parts = crate::lisp::regex_emacs::GapRange::from_raw_parts(now.raw_parts(start, end));
        *reread = Some(now);
        self.reread_as.set(Reread::Text);
        Some((parts, size))
    }

    /// CONVERT with the text the snapshot reads: the one kept with its
    /// bytes, or, while none is, the buffer's own, which nothing has
    /// changed since the snapshot was taken (`take's contract).  Out of
    /// line, so that the conversions' quick answers need no frame.
    #[inline(never)]
    fn with_text<R>(&self, convert: impl FnOnce(&crate::buffer::ScanText) -> R) -> R {
        match self.kept.get() {
            Some(kept) => convert(kept),
            None => convert(&self.buffer.borrow().scan_text()),
        }
    }

    /// The accessible text as the matcher reads it.
    #[inline(always)]
    fn range(&self) -> SnapshotRange {
        self.range
    }

    /// The char and byte offsets the snapshot knows: point's and the
    /// accessible region's ends.
    fn known(&self) -> [(usize, usize); 3] {
        [
            (self.point - 1, self.point_byte),
            (self.begv - 1, self.begv_byte),
            (self.zv - 1, self.zv_byte),
        ]
    }

    /// The text offset of buffer position POS.
    #[inline]
    fn offset(&self, pos: usize) -> usize {
        if self.ascii {
            pos - self.begv
        } else if pos == self.point {
            self.point_byte - self.begv_byte
        } else if pos == self.zv {
            self.zv_byte - self.begv_byte
        } else if pos == self.begv {
            0
        } else {
            self.with_text(|text| text.char_to_byte_near(pos - 1, self.known().into_iter()))
                - self.begv_byte
        }
    }

    /// The buffer position of text offset OFFSET.
    fn position(&self, offset: usize) -> usize {
        let byte = self.begv_byte + offset;
        if self.ascii {
            self.begv + offset
        } else if self.reread_as.get() == Reread::InPlace {
            self.position_read(offset)
        } else if byte == self.point_byte {
            self.point
        } else if byte == self.zv_byte {
            self.zv
        } else if offset == 0 {
            self.begv
        } else {
            self.with_text(|text| text.byte_to_char_near(byte, self.known().into_iter())) + 1
        }
    }

    /// `position' after `reread_in_place': the characters the match read
    /// up to OFFSET.
    #[cold]
    #[inline(never)]
    fn position_read(&self, offset: usize) -> usize {
        // SAFETY: the share `reread_in_place' took keeps the parts.
        self.begv + unsafe { self.reading.get().chars_between(0, offset) }
    }

    /// POSITION through BUFFER, the buffer this snapshot was taken of,
    /// while its text is the snapshot's (the bytes it reads, the gap
    /// where it was): the buffer's own conversion
    /// (BYTE_TO_CHAR), which starts from the positions it converted last
    /// (point's, which `take' converted, then each register's).
    fn position_in(&self, buffer: &crate::buffer::Buffer, offset: usize) -> usize {
        let byte = self.begv_byte + offset;
        // With the bytes kept, a quit's Lisp may have changed the text.
        if let Some(kept) = self.kept.get() {
            match self.reread_as.get() {
                // boyer_moore read the text as it is: BYTE_TO_CHAR in it.
                Reread::Text => {
                    return buffer
                        .storage_byte_to_position(byte + 1)
                        .unwrap_or_else(|| self.position(offset));
                }
                Reread::InPlace => return self.position(offset),
                Reread::No if buffer.text_layout() != kept.layout() => {
                    return self.position(offset);
                }
                Reread::No => {}
            }
        }
        if self.ascii {
            return self.position(offset);
        }
        if byte == self.point_byte {
            return self.point;
        }
        buffer
            .storage_byte_to_position(byte + 1)
            .unwrap_or_else(|| self.position(offset))
    }

    /// The matcher's text for this snapshot's accessible text, its object
    /// and point's offset in it, as looking_at_1 takes BEGV_ADDR, the
    /// gap's sizes and PT_BYTE once.
    #[inline]
    fn matcher_parts(&self) -> (Text<'_>, Object<'_>, usize) {
        // PT_BYTE - BEGV_BYTE.
        let point = self.point_byte - self.begv_byte;
        let text = Text::from_gap(&self.reading, self.multibyte, self.side)
            .with_latin1_bytes(!self.multibyte && !self.ascii);
        let object = Object::Buffer {
            snapshot: self,
            known: Cell::new((point, self.point - self.begv)),
        };
        (text, object, point)
    }
}

/// regex-emacs.c's RE_NREGS: the registers a match allocates at least
/// when none are allocated.
pub(crate) const RE_NREGS: usize = 30;

/// regex-emacs.c's re_match_2_internal at a match, the registers for its
/// NUM_REGS groups (the whole match one): none allocated, at least
/// RE_NREGS; too few, grown by half and at least to NUM_REGS.
fn allocate_match_registers(interp: &mut Interpreter, num_regs: usize) {
    let n = interp.search_regs_num_regs;
    interp.search_regs_num_regs = if n == 0 {
        RE_NREGS.max(num_regs)
    } else if n < num_regs {
        (n + (n >> 1)).max(num_regs)
    } else {
        n
    };
}

/// search.c's set_search_regs: two registers at least for a match that
/// is not a regexp's.
pub(super) fn allocate_plain_match_registers(interp: &mut Interpreter) {
    if interp.search_regs_num_regs == 0 {
        interp.search_regs_num_regs = 2;
    }
}

/// alloc.c:xpalloc's new size for Fset_match_data's registers, an array
/// of N0 eight-byte items needing INCR_MIN more: half again, at least a
/// small allocation's 128 bytes, at least INCR_MIN more.
pub(crate) fn xpalloc_registers(n0: usize, incr_min: usize) -> usize {
    const ITEM: usize = 8;
    const DEFAULT_MXFAST: usize = 64 * 8 / 4;
    let mut n = n0 + (n0 >> 1);
    if n * ITEM < DEFAULT_MXFAST {
        n = DEFAULT_MXFAST / ITEM;
    }
    if n - n0 < incr_min {
        n = n0 + incr_min;
    }
    n
}

/// search.c:save_search_regs, run by a search or `set-match-data' in a
/// process filter or sentinel (running_asynch_code): the match data it
/// found put aside the first time, its registers then unallocated.
pub(crate) fn save_search_regs(interp: &mut Interpreter) {
    if interp.saved_search_regs.num_regs == 0 {
        interp.saved_search_regs = crate::lisp::eval::SavedSearchRegs {
            match_data: interp.last_match_data.take(),
            num_regs: std::mem::take(&mut interp.search_regs_num_regs),
            last_thing_searched: interp.last_thing_searched.take(),
        };
    }
}

/// search.c:restore_search_regs, upon exit from a filter or sentinel:
/// the match data save_search_regs put aside, back.
pub(crate) fn restore_search_regs(interp: &mut Interpreter) {
    if interp.saved_search_regs.num_regs != 0 {
        let saved = std::mem::take(&mut interp.saved_search_regs);
        interp.last_match_data = saved.match_data;
        interp.search_regs_num_regs = saved.num_regs;
        interp.last_thing_searched = saved.last_thing_searched;
    }
}

/// Whether match data may change: search.c's
/// NILP (Vinhibit_changing_match_data).
#[inline]
fn modify_match_data_allowed(interp: &Interpreter) -> bool {
    interp.inhibit_changing_match_data().is_nil()
}

/// Store REGISTERS as the match data, through POSITION from text offsets.
fn set_search_regs(
    interp: &mut Interpreter,
    registers: &Registers,
    position: impl Fn(usize) -> usize,
    buffer: Option<crate::lisp::types::BufferRef>,
) {
    allocate_match_registers(interp, registers.regs.len());
    let mut match_data = interp.last_match_data.take().unwrap_or_default();
    match_data.clear();
    match_data.extend(
        registers
            .regs
            .iter()
            .map(|reg| reg.map(|(start, end)| (position(start), position(end)))),
    );
    interp.last_match_data = Some(match_data);
    interp.last_thing_searched = buffer;
}

/// set_search_regs for REGISTERS, offsets in SNAPSHOT's text, the current
/// buffer's when it was taken: converted by the buffer while it is still
/// current (see `BufferSnapshot::position_in'), the searched buffer the
/// snapshot's object.
fn set_buffer_search_regs(
    interp: &mut Interpreter,
    registers: &Registers,
    snapshot: &BufferSnapshot,
) {
    let searched = snapshot.buffer.is_live().then_some(snapshot.buffer);
    let buffer = interp.buffer;
    let same = buffer.ptr_eq(&snapshot.buffer);
    let buffer = buffer.borrow();
    set_search_regs(
        interp,
        registers,
        |offset| {
            if same {
                snapshot.position_in(&buffer, offset)
            } else {
                snapshot.position(offset)
            }
        },
        searched,
    );
}

/// search.c's `&search_regs' argument to the matcher: the held register
/// buffer while the match data may change (MODIFY), else none, lent by
/// its box.  Given back with `give_back_registers' however the search
/// ends.
#[inline]
fn take_registers(interp: &mut Interpreter, modify: bool) -> Option<Box<Registers>> {
    modify.then(|| held_registers(interp))
}

/// The held register buffer, a fresh one while a search holds it.
#[inline]
fn held_registers(interp: &mut Interpreter) -> Box<Registers> {
    interp.search_registers.take().unwrap_or_default()
}

#[inline]
fn give_back_registers(interp: &mut Interpreter, registers: Option<Box<Registers>>) {
    if registers.is_some() {
        interp.search_registers = registers;
    }
}

/// looking_at_1.
pub(super) fn looking_at_1(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    posix: bool,
    modify_data: bool,
) -> Result<Value, LispError> {
    if interp.running_asynch_code {
        save_search_regs(interp);
    }
    if !matches!(regexp.kind(), Kind::StringObject(_)) {
        return Err(LispError::WrongTypeArgument("stringp".into(), *regexp));
    }
    let modify_match_data = modify_match_data_allowed(interp) && modify_data;
    let case_table = interp
        .case_fold_search_active()
        .then(|| interp.current_case_canon_table());
    let snapshot;
    // The environment ends with its block, dropped where it lies.
    let (entry, registers, result, pending) = {
        let mut menv = LispMatchEnv::new(interp, env, case_table);
        let mut entry = compile_pattern(&mut menv, regexp, posix)?;
        // Do a pending quit right away, to avoid paradoxical behavior.
        if let Err(error) = menv.maybe_quit() {
            release_pattern(entry);
            return Err(error);
        }
        // The text and positions read once the quit is done, as GNU
        // reads BEGV_ADDR and PT_BYTE.
        // SAFETY: nothing runs before the match, which keeps the bytes
        // before it runs what could change them (`LispMatchEnv::reads').
        snapshot = unsafe { BufferSnapshot::take(menv.interp) };
        if menv.interp.parse_sexp_lookup_properties() {
            snapshot.keep_text();
        }
        let (text, pos) = menv.reads(&snapshot);
        let mut registers = take_registers(menv.interp, modify_match_data);
        let result = rx::re_match(
            &mut entry.pattern,
            &text,
            pos,
            text.len(),
            registers.as_deref_mut(),
            &mut menv,
        );
        (entry, registers, result, menv.error.take())
    };
    release_pattern(entry);
    let found = match (pending, result.map_err(match_error)) {
        (Some(error), _) | (None, Err(error)) => Err(error),
        (None, Ok(end)) => Ok(end.is_some()),
    };
    if let (Ok(true), Some(registers)) = (&found, &registers) {
        set_buffer_search_regs(interp, registers, &snapshot);
    }
    give_back_registers(interp, registers);
    Ok(if found? { Value::T } else { Value::Nil })
}

/// string_match_1.
pub(super) fn string_match_1(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    string: &Value,
    start: Option<&Value>,
    posix: bool,
    modify_data: bool,
) -> Result<Value, LispError> {
    let modify_match_data = modify_match_data_allowed(interp) && modify_data;
    if interp.running_asynch_code {
        save_search_regs(interp);
    }
    if !matches!(regexp.kind(), Kind::StringObject(_)) {
        return Err(LispError::WrongTypeArgument("stringp".into(), *regexp));
    }
    let Kind::StringObject(handle) = string.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *string));
    };
    // The haystack is read where it is, with no guard (`StringText').
    let (string_multibyte, chars, string_text) = handle.with_state(|state| {
        let text = StringText::new(state, handle);
        (state.is_multibyte(), state.len(), text)
    });
    let pos = match start.filter(|value| !value.is_nil()) {
        None => 0,
        Some(start) => {
            let Kind::Integer(index) = start.kind() else {
                return Err(LispError::WrongTypeArgument("fixnump".into(), *start));
            };
            let len = chars as i64;
            if index < 0 && -index <= len {
                (len + index) as usize
            } else if (0..=len).contains(&index) {
                index as usize
            } else {
                return Err(LispError::SignalValue(Value::list([
                    Value::symbol("args-out-of-range"),
                    *string,
                    *start,
                ])));
            }
        }
    };
    let case_table = interp
        .case_fold_search_active()
        .then(|| interp.current_case_canon_table());
    let string_text = string_text.expect("a string");
    let ascii = string_text.len() == chars;
    let pos_byte = if ascii {
        pos
    } else {
        string_text.char_to_byte(pos)
    };
    // SAFETY: the data pointer was read just now; compile_pattern runs no
    // Lisp.
    let text = unsafe { string_text.text(string_multibyte) };

    let (entry, registers, result) = {
        let mut menv = LispMatchEnv::new(interp, env, case_table);
        let mut entry = compile_pattern(&mut menv, regexp, posix)?;
        menv.object = string_text.object(*string);
        let mut registers = take_registers(menv.interp, modify_match_data);
        let result = rx::re_search(
            &mut entry.pattern,
            &text,
            pos_byte,
            (text.len() - pos_byte) as isize,
            text.len(),
            registers.as_deref_mut(),
            &mut menv,
        );
        (entry, registers, result)
    };
    release_pattern(entry);
    // last_thing_searched is Qt once the match data may change, whether
    // or not this search changes it.
    if modify_match_data {
        interp.last_thing_searched = None;
    }
    let start = match result {
        Ok(Some(start)) => start,
        other => {
            give_back_registers(interp, registers);
            return other.map(|_| Value::Nil).map_err(match_error);
        }
    };
    // The positions convert through the string as it is now
    // (string_byte_to_char), which a quit's Lisp may have changed.
    let ascii = ascii && string_text.still_ascii();
    let to_char = |offset: usize| {
        if ascii {
            offset
        } else {
            string_text.byte_to_char(offset)
        }
    };
    if let Some(registers) = &registers {
        set_search_regs(interp, registers, to_char, None);
    }
    give_back_registers(interp, registers);
    Ok(Value::Integer(to_char(start) as i64))
}

/// search_command: `search-forward', `re-search-forward' and the others.
/// DIRECTION is 1 or -1; RE says STRING is a regexp, POSIX that it is
/// matched with POSIX backtracking.
pub(super) fn search_command(
    interp: &mut Interpreter,
    env: &mut Env,
    args: &[Value],
    direction: i64,
    re: bool,
    posix: bool,
) -> Result<Value, LispError> {
    let string = args[0];
    let bound = args.get(1).copied().unwrap_or(Value::Nil);
    let noerror = args.get(2).copied().unwrap_or(Value::Nil);
    let count = args.get(3).copied().unwrap_or(Value::Nil);
    let mut n = direction;
    if !count.is_nil() {
        let Kind::Integer(count) = count.kind() else {
            return Err(LispError::WrongTypeArgument("fixnump".into(), count));
        };
        n *= count;
    }
    if !matches!(string.kind(), Kind::StringObject(_)) {
        return Err(LispError::WrongTypeArgument("stringp".into(), string));
    }
    let (pt, begv, zv) = {
        let buffer = interp.buffer.borrow();
        (buffer.point(), buffer.point_min(), buffer.point_max())
    };
    let lim = if bound.is_nil() {
        if n > 0 { zv } else { begv }
    } else {
        let lim = match bound.kind() {
            Kind::Integer(pos) => pos,
            Kind::Marker(_) => position_from_value(interp, &bound)? as i64,
            _ => {
                return Err(LispError::WrongTypeArgument(
                    "integer-or-marker-p".into(),
                    bound,
                ));
            }
        };
        if if n > 0 {
            lim < pt as i64
        } else {
            lim > pt as i64
        } {
            return Err(LispError::Signal(
                "Invalid search bound (wrong side of point)".into(),
            ));
        }
        lim.clamp(begv as i64, zv as i64) as usize
    };

    let np = search_buffer(interp, env, &string, pt, lim, n, re, posix)?;
    if np <= 0 {
        if noerror.is_nil() {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("search-failed"),
                string,
            ])));
        }
        if noerror != Value::T {
            interp.buffer.borrow_mut().goto_char(lim);
        }
        return Ok(Value::Nil);
    }
    interp.buffer.borrow_mut().goto_char(np as usize);
    Ok(Value::Integer(np))
}

/// search_buffer: search for the Nth occurrence of STRING in the current
/// buffer from position POS until LIM, forward when N is positive (LIM
/// past POS), else backward.  RE says to look for matches against the
/// regular expression STRING, POSIX to backtrack as POSIX does.  The
/// position at the end (searching forward) or the beginning (backward) of
/// the Nth occurrence, or -X if there are X remaining occurrences.
#[allow(clippy::too_many_arguments)]
fn search_buffer(
    interp: &mut Interpreter,
    env: &mut Env,
    string: &Value,
    pos: usize,
    lim: usize,
    n: i64,
    re: bool,
    posix: bool,
) -> Result<i64, LispError> {
    if interp.running_asynch_code {
        save_search_regs(interp);
    }
    let (pattern, _, chars) = string_bytes(string)
        .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *string))?;
    // Searching 0 times means don't move.  Null string is found at
    // starting position.
    if n == 0 || chars == 0 {
        if modify_match_data_allowed(interp) {
            allocate_plain_match_registers(interp);
            interp.last_match_data = Some(vec![Some((pos, pos))]);
            interp.last_thing_searched = Some(interp.buffer);
        }
        return Ok(pos as i64);
    }
    if re
        && !(pattern.with_bytes(non_re::trivial_regexp_p)
            && interp
                .symbol_value_key(cached_symbol!("search-spaces-regexp"))
                .is_none_or(|value| value.is_nil()))
    {
        return search_buffer_re(interp, env, string, pos, lim, n, posix);
    }
    let tables = interp
        .case_fold_search_active()
        .then(|| interp.current_case_tables());
    let trt = tables.map(|tables| tables.canon);
    let inverse_trt = tables.map(|tables| tables.eqv);
    non_re::search_buffer_non_re(interp, env, string, pos, lim, n, re, trt, inverse_trt)
}

/// search_buffer_re: search_buffer for a regexp that is not trivial.
fn search_buffer_re(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    pos: usize,
    lim: usize,
    mut n: i64,
    posix: bool,
) -> Result<i64, LispError> {
    let preserve_match_data = modify_match_data_allowed(interp);
    let case_table = interp
        .case_fold_search_active()
        .then(|| interp.current_case_canon_table());
    let share = interp.parse_sexp_lookup_properties();
    // SAFETY: nothing runs before the match, which keeps the bytes before
    // it runs what could change them (`LispMatchEnv::reads').
    let snapshot = unsafe { BufferSnapshot::take(interp) };
    if share {
        snapshot.keep_text();
    }
    // The environment ends with its block, dropped where it lies.
    let (entry, registers, found_any, outcome, pending) = {
        let mut menv = LispMatchEnv::new(interp, env, case_table);
        let (text, _) = menv.reads(&snapshot);
        let mut entry = compile_pattern(&mut menv, regexp, posix)?;
        let lim_byte = snapshot.offset(lim);
        let mut pos_byte = snapshot.offset(pos);
        // search_regs, or search_regs_1 when the match data is to stay: each
        // match needs its group 0 to go on from.
        let mut registers = held_registers(menv.interp);
        let mut found_any = false;

        // The count left, or (every match found) the last match's end, to
        // convert once the matching is done.
        let outcome = (|| -> Result<Result<i64, usize>, LispError> {
            menv.maybe_quit()?;
            while n < 0 {
                let before = (share && found_any).then(|| (*registers).clone());
                let found = rx::re_search(
                    &mut entry.pattern,
                    &text,
                    pos_byte,
                    lim_byte as isize - pos_byte as isize,
                    // Don't allow a match past the current point.
                    pos_byte,
                    Some(&mut *registers),
                    &mut menv,
                )
                .map_err(match_error)?;
                menv.end_at_propertize_error(&mut registers, before)?;
                if found.is_none() {
                    return Ok(Ok(n));
                }
                pos_byte = registers.regs[0].expect("group 0").0;
                found_any = true;
                n += 1;
                menv.maybe_quit()?;
            }
            while n > 0 {
                let before = (share && found_any).then(|| (*registers).clone());
                let found = rx::re_search(
                    &mut entry.pattern,
                    &text,
                    pos_byte,
                    lim_byte as isize - pos_byte as isize,
                    lim_byte,
                    Some(&mut *registers),
                    &mut menv,
                )
                .map_err(match_error)?;
                menv.end_at_propertize_error(&mut registers, before)?;
                if found.is_none() {
                    return Ok(Ok(-n));
                }
                pos_byte = registers.regs[0].expect("group 0").1;
                found_any = true;
                n -= 1;
                menv.maybe_quit()?;
            }
            Ok(Err(pos_byte))
        })();
        (entry, registers, found_any, outcome, menv.error.take())
    };
    release_pattern(entry);
    // Each match found updated the match data, the last one standing.
    if preserve_match_data && found_any {
        set_buffer_search_regs(interp, &registers, &snapshot);
    }
    interp.search_registers = Some(registers);
    if let Some(error) = pending {
        return Err(error);
    }
    Ok(match outcome? {
        Ok(count) => count,
        Err(end) => {
            let buffer = interp.buffer;
            let position = if buffer.ptr_eq(&snapshot.buffer) {
                snapshot.position_in(&buffer.borrow(), end)
            } else {
                snapshot.position(end)
            };
            position as i64
        }
    })
}

/// re--describe-compiled: the compiled form of REGEXP, its bytes when RAW;
/// a description needs GNU's checking build.
pub(super) fn describe_compiled(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    raw: bool,
) -> Result<Value, LispError> {
    let case_table = interp
        .case_fold_search_active()
        .then(|| interp.current_case_canon_table());
    let mut menv = LispMatchEnv::new(interp, env, case_table);
    let entry = compile_pattern(&mut menv, regexp, false)?;
    let bytes = entry.pattern.buffer.clone();
    drop(menv);
    release_pattern(entry);
    if raw {
        Ok(super::coding::bytes_to_shared_unibyte_value(&bytes))
    } else {
        Err(LispError::Signal(
            "Not available: rebuild with --enable-checking".into(),
        ))
    }
}

/// fast_string_match_internal: where REGEXP first matches STRING (a
/// character index), folding case with CASE_TABLE's canonicalization when
/// given; the match data unchanged.  GNU's -2, an overflow of the failure
/// stack, is no match to most callers and an error when SIGNAL_OVERFLOW.
pub(crate) fn fast_string_match(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    string: &Value,
    case_table: Option<CharTableRef>,
    signal_overflow: bool,
) -> Result<Option<usize>, LispError> {
    let Kind::StringObject(handle) = string.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *string));
    };
    // The haystack is read where it is, with no guard (`StringText').
    let (multibyte, string_text) =
        handle.with_state(|state| (state.is_multibyte(), StringText::new(state, handle)));
    let string_text = string_text.expect("a string");
    text_match(
        interp,
        env,
        regexp,
        Some(*string),
        string_text.in_place(),
        // SAFETY: the data pointer was read just now; compile_pattern runs
        // no Lisp.
        unsafe { string_text.text(multibyte) },
        string_text.decoded(),
        string_text.extended(),
        case_table,
        signal_overflow,
    )
}

/// `fast_string_match' on a string's text as Emaxx renders it: raw bytes
/// as U+E080..U+E0FF, characters beyond Unicode as the placeholder EXTENDED
/// lists by character index.  The text has no string object, so no text
/// properties (GNU's t as `re_match_object').
#[allow(clippy::too_many_arguments)]
pub(crate) fn fast_text_match(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    haystack: &str,
    extended: &[(usize, u32)],
    multibyte: bool,
    case_table: Option<CharTableRef>,
    signal_overflow: bool,
) -> Result<Option<usize>, LispError> {
    text_match(
        interp,
        env,
        regexp,
        None,
        None,
        Text::from_str(haystack, multibyte, !extended.is_empty()),
        haystack,
        extended,
        case_table,
        signal_overflow,
    )
}

/// fast_string_match_internal on TEXT, the text of STRING when given: its
/// own bytes when IN_PLACE names it, else HAYSTACK, decoded.
#[allow(clippy::too_many_arguments)]
fn text_match(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    string: Option<Value>,
    in_place: Option<StringObjectRef>,
    text: Text<'_>,
    haystack: &str,
    extended: &[(usize, u32)],
    case_table: Option<CharTableRef>,
    signal_overflow: bool,
) -> Result<Option<usize>, LispError> {
    let (entry, result) = {
        let mut menv = LispMatchEnv::new(interp, env, case_table);
        let mut entry = compile_pattern(&mut menv, regexp, false)?;
        menv.object = Object::String {
            text: haystack,
            extended,
            in_place,
            string,
        };
        let result = rx::re_search(
            &mut entry.pattern,
            &text,
            0,
            text.len() as isize,
            text.len(),
            None,
            &mut menv,
        );
        (entry, result)
    };
    release_pattern(entry);
    let start = match result {
        Ok(Some(start)) => start,
        Ok(None) => return Ok(None),
        Err(MatchError::Overflow) if !signal_overflow => return Ok(None),
        Err(error) => return Err(match_error(error)),
    };
    Ok(Some(match in_place {
        Some(state) => state.borrow().byte_to_char_after_a_match(start),
        None if haystack.is_ascii() => start,
        None => ropey::str_utils::byte_to_char_idx(haystack, start),
    }))
}

/// syntax.c:skip_chars's set: a fastmap of bytes (of ASCII characters
/// when the scan reads multibyte text), the non-ASCII characters by range,
/// and the `[:CLASS:]'es, each tested with re_iswctype.
struct SkipChars {
    negate: bool,
    fastmap: [bool; 256],
    ranges: Vec<(u32, u32)>,
    /// The classes named, in a fixed array as skip_chars's `classes'.
    classes: [rx::WcType; 17],
    nclasses: usize,
    /// The string's non-ASCII characters were multibyte ones; it named an
    /// eight-bit byte.
    string_multibyte: bool,
    string_has_eight_bit: bool,
}

impl SkipChars {
    /// The set a string of internal BYTES (MULTIBYTE_STRING its
    /// multibyteness) names, as skip_chars builds it before it knows the
    /// text (`finish' does the rest): a leading `^' complements it, a
    /// backslash quotes the next character, `-' between two characters is
    /// a range (an empty one when they are out of order) and `[:NAME:]' a
    /// class, an unknown NAME an error.
    fn parse(set: &mut SkipChars, bytes: &[u8], multibyte_string: bool) -> Result<(), LispError> {
        let string_multibyte = multibyte_string && !bytes.is_ascii();
        set.string_multibyte = string_multibyte;
        // A short unibyte string's codes on the stack, its bytes.
        let mut short = [0u32; 64];
        let long: Vec<u32>;
        let codes: &[u32] = if string_multibyte {
            let mut codes = Vec::with_capacity(bytes.len());
            let mut at = 0;
            while at < bytes.len() {
                let (code, len) = crate::lisp::types::string_data::decode_character(&bytes[at..])?;
                codes.push(code);
                at += len.max(1);
            }
            long = codes;
            &long
        } else if bytes.len() <= short.len() {
            for (slot, &byte) in short.iter_mut().zip(bytes) {
                *slot = u32::from(byte);
            }
            &short[..bytes.len()]
        } else {
            long = bytes.iter().map(|&byte| u32::from(byte)).collect();
            &long
        };
        let size = codes.len();
        let mut i = 0;
        if codes.first() == Some(&u32::from(b'^')) {
            set.negate = true;
            i = 1;
        }
        let mut string_has_eight_bit = false;
        while i < size {
            if let Some((class, end)) = rx::re_wctype_parse(codes, i) {
                if class == rx::WcType::Error {
                    return Err(LispError::Signal("Invalid ISO C character class".into()));
                }
                if !set.classes[..set.nclasses].contains(&class) {
                    set.classes[set.nclasses] = class;
                    set.nclasses += 1;
                }
                i = end;
                continue;
            }
            let mut c = codes[i];
            i += 1;
            if c == u32::from(b'\\') {
                if i == size {
                    break;
                }
                c = codes[i];
                i += 1;
            }
            // `-' makes a range only when another character follows.
            if i + 1 < size && codes[i] == u32::from(b'-') {
                i += 1;
                let mut c2 = codes[i];
                i += 1;
                if c2 == u32::from(b'\\') && i < size {
                    c2 = codes[i];
                    i += 1;
                }
                if c > c2 {
                    continue;
                }
                if !string_multibyte {
                    set.fastmap[c as usize..=c2 as usize].fill(true);
                    string_has_eight_bit |= c2 >= 0x80;
                } else {
                    while c <= c2 && c < 0x80 {
                        set.fastmap[c as usize] = true;
                        c += 1;
                    }
                    if c <= c2 {
                        set.ranges.push((c, c2));
                    }
                }
            } else if !string_multibyte || c < 0x80 {
                set.fastmap[c as usize] = true;
                string_has_eight_bit |= c >= 0x80;
            } else {
                set.ranges.push((c, c));
            }
        }
        set.string_has_eight_bit = string_has_eight_bit;
        Ok(())
    }

    /// The rest of the set for a scan of multibyte text (MULTIBYTE) or of
    /// bytes.
    fn finish(&mut self, multibyte: bool) {
        let set = self;
        let string_multibyte = set.string_multibyte;
        if !string_multibyte && multibyte && set.string_has_eight_bit {
            // A unibyte string's eight-bit bytes name the raw-byte
            // characters of multibyte text.
            let mut byte = 0x80;
            while byte < 0x100 {
                if !set.fastmap[byte] {
                    byte += 1;
                    continue;
                }
                let start = byte;
                while byte < 0x100 && set.fastmap[byte] {
                    set.fastmap[byte] = false;
                    byte += 1;
                }
                set.ranges.push((
                    rx::unibyte_to_char(start as u32),
                    rx::unibyte_to_char(byte as u32 - 1),
                ));
            }
        } else if string_multibyte && !multibyte && !set.ranges.is_empty() {
            // A multibyte string's raw-byte characters name bytes
            // (CHAR_TO_BYTE_SAFE); its other non-ASCII ones none.
            set.fastmap[0x80..].fill(false);
            for &(from, to) in &set.ranges {
                for c in from.max(RAW_BYTE8_BASE + 0x80)..=to.min(RAW_BYTE8_BASE + 0xFF) {
                    set.fastmap[(c - RAW_BYTE8_BASE) as usize] = true;
                }
            }
        }
        if set.negate {
            let end = if multibyte { 0x80 } else { 0x100 };
            for slot in &mut set.fastmap[..end] {
                *slot = !*slot;
            }
        }
    }

    /// in_classes: whether C is in one of the set's classes.
    fn in_classes(&self, menv: &mut LispMatchEnv, c: u32) -> bool {
        self.classes[..self.nclasses]
            .iter()
            .any(|&class| rx::re_iswctype(menv, c, class))
    }

    /// Whether the scan skips the character (multibyte) or byte C, its
    /// classes aside.
    fn admits_without_classes(&self, c: u32, multibyte: bool) -> bool {
        if !multibyte || c < 0x80 {
            self.fastmap.get(c as usize).copied().unwrap_or(false)
        } else {
            self.ranges.iter().any(|&(from, to)| from <= c && c <= to) != self.negate
        }
    }
}

/// syntax.c:skip_chars: move point forward (FORWARD) or back over the
/// characters STRING names, no farther than LIM (point-max or point-min
/// when nil, clipped to the accessible portion); the distance moved.  The
/// scan reads multibyte text when the buffer is multibyte and the span to
/// LIM holds a non-ASCII character, else bytes, which `[:CLASS:]' tests as
/// the characters of those codes.
pub(super) fn skip_chars(
    interp: &mut Interpreter,
    env: &mut Env,
    forward: bool,
    string: &Value,
    lim: Option<&Value>,
) -> Result<Value, LispError> {
    let Kind::StringObject(spec) = string.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *string));
    };
    let (start, begv, zv, buffer_multibyte) = {
        let buffer = interp.buffer.borrow();
        (
            buffer.point(),
            buffer.point_min(),
            buffer.point_max(),
            buffer.is_multibyte(),
        )
    };
    let lim = match lim.filter(|value| !value.is_nil()) {
        None if forward => zv,
        None => begv,
        Some(value) => {
            super::buffers::fix_position(interp, value)?.clamp(begv as i64, zv as i64) as usize
        }
    };
    let (from, to) = (start.min(lim), start.max(lim));
    // A forward scan with LIM before point, or a backward one with LIM
    // after it, moves nowhere (its stop is already behind it).
    let reaches = if forward { lim > start } else { lim < start };
    let mut set = SkipChars {
        negate: false,
        fastmap: [false; 256],
        ranges: Vec::new(),
        classes: [rx::WcType::Error; 17],
        nclasses: 0,
        string_multibyte: false,
        string_has_eight_bit: false,
    };
    {
        let spec = spec.borrow();
        SkipChars::parse(&mut set, spec.bytes(), spec.is_multibyte())?;
    }
    if !reaches {
        return Ok(Value::Integer(0));
    }
    // The classes read the syntax and case tables, and a character beyond
    // Unicode its code from the side table.  The text is read in place
    // while each character is decided without them (no classes, or an ASCII
    // character already tested); the first that needs them is tested with
    // the text let go, and the scan goes on after it.
    let buffer = interp.buffer;
    let mut menv = (set.nclasses > 0).then(|| LispMatchEnv::new(interp, env, None));
    let mut ascii_memo = [None::<bool>; 128];
    let mut pos = start;
    // The span's bytes, and point's as the scan moves it.
    let (from_byte, to_byte, multibyte, extended) = {
        let text = buffer.borrow();
        let (from_byte, to_byte) = text.span_bytes(from, to);
        let multibyte = buffer_multibyte && to_byte - from_byte != to - from;
        let extended = multibyte && text.has_extended_chars_in(from, to);
        (from_byte, to_byte, multibyte, extended)
    };
    set.finish(multibyte);
    let mut pos_byte = if forward { from_byte } else { to_byte };
    loop {
        let mut pending = None;
        {
            let text = buffer.borrow();
            let (first, second) = if forward {
                text.byte_halves(pos_byte, to_byte)
            } else {
                text.byte_halves(from_byte, pos_byte)
            };
            let set = &set;
            let decide = |code: u32| {
                if set.nclasses == 0 {
                    Some(set.admits_without_classes(code, multibyte))
                } else if code < 0x80 {
                    ascii_memo[code as usize].map(|classed| {
                        if classed {
                            !set.negate
                        } else {
                            set.fastmap[code as usize]
                        }
                    })
                } else {
                    None
                }
            };
            let code_of = |position: usize, ch: char| match extended
                .then(|| text.extended_char_at(position))
                .flatten()
            {
                Some(code) => code,
                None => string_character_code(multibyte, ch) as u32,
            };
            if forward {
                for ch in first.chars().chain(second.chars()) {
                    let code = code_of(pos, ch);
                    match decide(code) {
                        Some(true) => {
                            pos += 1;
                            pos_byte += ch.len_utf8();
                        }
                        Some(false) => break,
                        None => {
                            pending = Some((code, ch.len_utf8()));
                            break;
                        }
                    }
                }
            } else {
                for ch in second.chars().rev().chain(first.chars().rev()) {
                    let code = code_of(pos - 1, ch);
                    match decide(code) {
                        Some(true) => {
                            pos -= 1;
                            pos_byte -= ch.len_utf8();
                        }
                        Some(false) => break,
                        None => {
                            pending = Some((code, ch.len_utf8()));
                            break;
                        }
                    }
                }
            }
        }
        let (Some((code, width)), Some(menv)) = (pending, menv.as_mut()) else {
            break;
        };
        let classed = set.in_classes(menv, code);
        if code < 0x80 {
            ascii_memo[code as usize] = Some(classed);
        }
        let admitted = if classed {
            !set.negate
        } else {
            set.admits_without_classes(code, multibyte)
        };
        if !admitted {
            break;
        }
        if forward {
            pos += 1;
            pos_byte += width;
        } else {
            pos -= 1;
            pos_byte -= width;
        }
    }
    drop(menv);
    let mut text = buffer.borrow_mut();
    text.note_position(pos, pos_byte);
    text.goto_char(pos);
    Ok(Value::Integer(pos as i64 - start as i64))
}

/// fast_c_string_match_ignore_case: whether REGEXP matches the unibyte
/// text BYTES, folding case with the standard case table.
pub(crate) fn fast_c_string_match_ignore_case(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    bytes: &[u8],
) -> Result<bool, LispError> {
    // GNU converts the regexp with string_make_unibyte first, even when its
    // low bytes change the regexp's syntax.
    let regexp = match string_bytes(regexp) {
        Some((_, true, _)) => super::call(
            interp,
            "string-make-unibyte",
            std::slice::from_ref(regexp),
            env,
        )?,
        _ => *regexp,
    };
    let regexp = &regexp;
    let (haystack, _) = crate::lisp::types::string_data::decode_bytes(bytes, false)?;
    let text = Text::from_str(&haystack, false, false);
    // Vascii_canon_table.
    let standard = interp.standard_case_tables().canon;
    let mut menv = LispMatchEnv::new(interp, env, Some(standard));
    let mut entry = compile_pattern(&mut menv, regexp, false)?;
    menv.object = Object::String {
        text: &haystack,
        extended: &[],
        in_place: None,
        string: None,
    };
    let result = rx::re_search(
        &mut entry.pattern,
        &text,
        0,
        text.len() as isize,
        text.len(),
        None,
        &mut menv,
    );
    drop(menv);
    release_pattern(entry);
    Ok(matches!(result, Ok(Some(_))))
}

/// fast_looking_at: the length in characters of REGEXP's match at POS in
/// STRING, or in the current buffer when STRING is nil, not past LIMIT;
/// case is not folded and the match data is unchanged.
pub(crate) fn fast_looking_at(
    interp: &mut Interpreter,
    env: &mut Env,
    regexp: &Value,
    pos: usize,
    limit: usize,
    string: &Value,
) -> Result<Option<usize>, LispError> {
    if string.is_nil() {
        // SAFETY: nothing runs before the match, which keeps the bytes
        // before it runs what could change them (`LispMatchEnv::reads').
        let snapshot = unsafe { BufferSnapshot::take(interp) };
        if interp.parse_sexp_lookup_properties() {
            snapshot.keep_text();
        }
        let (entry, result) = {
            let mut menv = LispMatchEnv::new(interp, env, None);
            let (text, _) = menv.reads(&snapshot);
            let mut entry = compile_pattern(&mut menv, regexp, false)?;
            let start = snapshot.offset(pos);
            let result = rx::re_match(
                &mut entry.pattern,
                &text,
                start,
                snapshot.offset(limit),
                None,
                &mut menv,
            );
            (entry, result)
        };
        release_pattern(entry);
        let Some(end) = result.map_err(match_error)? else {
            return Ok(None);
        };
        return Ok(Some(snapshot.position(end) - pos));
    }
    let Kind::StringObject(handle) = string.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *string));
    };
    // The haystack is read where it is, with no guard (`StringText').
    let (multibyte, chars, string_text) = handle.with_state(|state| {
        let text = StringText::new(state, handle);
        (state.is_multibyte(), state.len(), text)
    });
    let string_text = string_text.expect("a string");
    let ascii = string_text.len() == chars;
    let byte = |index: usize| {
        if ascii {
            index
        } else {
            string_text.char_to_byte(index)
        }
    };
    // SAFETY: the data pointer was read just now; compile_pattern runs no
    // Lisp.
    let text = unsafe { string_text.text(multibyte) };
    let (entry, result) = {
        let mut menv = LispMatchEnv::new(interp, env, None);
        let mut entry = compile_pattern(&mut menv, regexp, false)?;
        menv.object = string_text.object(*string);
        let result = rx::re_match(
            &mut entry.pattern,
            &text,
            byte(pos),
            byte(limit),
            None,
            &mut menv,
        );
        (entry, result)
    };
    release_pattern(entry);
    let Some(end) = result.map_err(match_error)? else {
        return Ok(None);
    };
    // The end converts through the string as it is now, which a quit's
    // Lisp may have changed.
    Ok(Some(
        if ascii && string_text.still_ascii() {
            end
        } else {
            string_text.byte_to_char(end)
        } - pos,
    ))
}

#[cfg(test)]
mod in_place_text_tests {
    use super::*;
    use crate::test_support::{eval_lisp, initialized_upstream_batch_interpreter};

    #[test]
    fn a_quit_check_keeps_the_text_before_its_handler_runs() {
        // LispMatchEnv::maybe_quit: a quit pending when the matcher asks
        // runs probably_quit, whose debugger (debug-on-quit) here replaces
        // the text and collects; the bytes the match reads are kept first,
        // and the snapshot goes on reading the text it was taken of.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            r#"(progn
                 (set-buffer (get-buffer-create "in place"))
                 (insert "abc x d\u00e9f")
                 (goto-char 3)
                 (setq debug-on-quit t)
                 (setq debugger (lambda (&rest _)
                                  (erase-buffer)
                                  (insert (make-string 5000 ?z))
                                  (garbage-collect)
                                  nil)))"#,
        )
        .expect("set up the buffer and the debugger");
        // SAFETY: nothing runs before the quit check, which keeps the
        // bytes before the debugger runs.
        let snapshot = unsafe { BufferSnapshot::take(&interp) };
        assert!(snapshot.kept.get().is_none(), "no Lisp can run yet");
        assert_eq!((snapshot.point, snapshot.point_byte), (3, 2));
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        {
            let mut menv = LispMatchEnv::new(&mut interp, &mut env, None);
            menv.reads(&snapshot);
            assert!(menv.maybe_quit().is_ok(), "the debugger returned");
        }
        assert!(
            snapshot.kept.get().is_some(),
            "the quit check kept the bytes"
        );
        let range = snapshot.range();
        // SAFETY: the share the quit check took keeps the parts.
        let (first, second) = unsafe { range.parts.parts() };
        assert_eq!(
            [first, second].concat(),
            "abc x d\u{e9}f".as_bytes(),
            "the snapshot reads the text it was taken of"
        );
        assert_eq!(interp.buffer.borrow().size_total(), 5000);
        assert_eq!(snapshot.position(6), 7);
    }

    #[test]
    fn a_quit_in_a_string_match_runs_lisp_while_the_string_is_read() {
        // search.c:string_match_1 hands re_search SDATA (string) for the
        // whole match, and the matcher's maybe_quit runs a quit's
        // debugger (debug-on-quit) in the middle of it; probably_quit
        // inhibits collection meanwhile, so the debugger's
        // garbage-collect collects nothing, and its strings, made over
        // the haystack's old neighbours, leave the bytes the match reads
        // as they were.  The match goes on where the quit was noticed:
        // GNU 30.2's (string-match "b+c" (concat (make-string 40 ?a)
        // "bbc")) is 40.  Run as well with EMAXX_GC_VERIFY=1.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            r#"(let ((n 300))
                 (setq a4-junk nil a4-fill nil a4-debugged nil)
                 (while (> n 0) (setq a4-junk (cons (make-string 30 ?j) a4-junk) n (1- n)))
                 (setq a4-haystack (concat (make-string 40 ?a) "bbc") n 300)
                 (while (> n 0) (setq a4-junk (cons (make-string 30 ?k) a4-junk) n (1- n)))
                 (setq debug-on-quit t
                       debugger (lambda (&rest _)
                                  (setq a4-junk nil a4-debugged t)
                                  (garbage-collect)
                                  (let ((n 900))
                                    (while (> n 0)
                                      (setq a4-fill (cons (make-string 30 ?z) a4-fill)
                                            n (1- n))))
                                  nil)))"#,
        )
        .expect("set up the haystack and the debugger");
        let haystack = interp
            .global_binding_value("a4-haystack")
            .expect("the haystack");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        assert_eq!(
            interp.global_binding_value("a4-debugged"),
            Some(Value::T),
            "the debugger ran in the match"
        );
        assert_eq!(found, Value::Integer(40));
    }

    /// An interpreter whose `a4-haystack' is 44 a's and "bbc" (47
    /// bytes, unibyte), with quit-flag set and debug-on-quit, and a
    /// debugger that evaluates STORE once and returns nil: the matcher's
    /// first quit check runs it (string_match_1, fast_string_match and
    /// fast_looking_at make none before the matcher), and the match goes
    /// on where the quit was noticed, as eval.c's signal_or_quit returns
    /// after a quit's debugger.
    fn haystack_stored_into_at_a_quit(store: &str) -> (Interpreter, Env, Value) {
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            &format!(
                r#"(progn
                     (setq a4-haystack (concat (make-string 44 ?a) "bbc") a4-stored nil
                           debug-on-quit t
                           debugger (lambda (&rest _)
                                      (unless a4-stored (setq a4-stored t) {store})
                                      nil)))"#
            ),
        )
        .expect("set up the haystack and the debugger");
        let haystack = interp
            .global_binding_value("a4-haystack")
            .expect("the haystack");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        (interp, env, haystack)
    }

    // GNU 30.2's answers, each from a quit at the matcher's first quit
    // check: for string-match, quit-flag set by the last form but one of
    // the `progn' that gives string-match its haystack, in a file of
    // dynamic binding (the symbol's value is read with no quit check, and
    // string_match_1 makes none before re_search; the debugger's
    // backtrace shows string-match as its caller); for fast_string_match
    // and fast_looking_at, called from gdb at a breakpoint, quit-flag set
    // by Fset just before.  "b+c" compiles to "bb*c", whose first quit
    // check is the loop's `jump' after the b's at 44 and 45 are read, so
    // a store at 46 is read by the resumed match; "a*x\\|a*bbc" checks
    // at its first `jump', after the a at 0.
    //
    // A store of a character as wide as the old one changes the bytes in
    // place and the resumed match reads them.  A store that widens a
    // character (ASCII to U+03B1 makes the unibyte string multibyte, 48
    // bytes) goes through resize_string_data, which allocates new data
    // and leaves the old where it is (probably_quit inhibits collection),
    // marked free by its length written over its first eight bytes
    // (SDATA_NBYTES): the resumed match reads the old bytes, that word
    // included, and string-match's positions are converted through the
    // string as it is now.

    #[test]
    fn a_quit_s_debugger_stores_a_same_width_character_into_string_match_s_haystack() {
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit("(aset a4-haystack 46 ?x)");
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Value::Nil);
    }

    #[test]
    fn a_quit_s_debugger_widens_a_character_of_string_match_s_haystack() {
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit(r"(aset a4-haystack 46 ?\N{U+3B1})");
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Value::Integer(44));
        // The end, byte 47, is inside the alpha now at bytes 46 and 47:
        // string_byte_to_char gives that character's index, 46.
        let data = eval_lisp(
            &mut interp,
            &mut env,
            "(equal (list (match-beginning 0) (match-end 0)) '(44 46))",
        )
        .expect("the match data");
        assert_eq!(data, Value::T);
    }

    #[test]
    fn a_quit_s_debugger_stores_a_same_width_character_into_fast_string_match_s_haystack() {
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit("(aset a4-haystack 46 ?x)");
        let found = fast_string_match(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, None);
    }

    #[test]
    fn a_quit_s_debugger_widens_a_character_of_fast_string_match_s_haystack() {
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit(r"(aset a4-haystack 46 ?\N{U+3B1})");
        let found = fast_string_match(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Some(44));
    }

    #[test]
    fn a_quit_s_debugger_stores_a_same_width_character_into_fast_looking_at_s_haystack() {
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit("(aset a4-haystack 45 ?x)");
        let found = fast_looking_at(
            &mut interp,
            &mut env,
            &Value::string("a*x\\|a*bbc"),
            0,
            47,
            &haystack,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, None);
    }

    #[test]
    fn a_quit_s_debugger_widens_a_character_of_fast_looking_at_s_haystack() {
        // The old bytes' first word holds their length, 47, over the a's
        // at 0 to 7: neither alternative matches.
        let (mut interp, mut env, haystack) =
            haystack_stored_into_at_a_quit(r"(aset a4-haystack 45 ?\N{U+3B1})");
        let found = fast_looking_at(
            &mut interp,
            &mut env,
            &Value::string("a*x\\|a*bbc"),
            0,
            47,
            &haystack,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, None);
    }

    #[test]
    fn a_quit_s_signal_hook_function_widens_a_character_of_string_match_s_haystack() {
        // eval.c:signal_or_quit calls `signal-hook-function' for a quit
        // too, before the debugger.  GNU 30.2, its quit made as above, with
        // the store made by the hook (called with quit and nil) and a
        // debugger that returns nil: (aset a4-haystack 10 ?α) gives 43 and
        // the match data (43 46).  The match reads the old bytes, "bbc" at
        // 44, and its positions are converted through the string as it is
        // now, whose bytes 44 and 47 begin its characters 43 and 46.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            r#"(setq a4-haystack (concat (make-string 44 ?a) "bbc") a4-stored nil
                     debug-on-quit t
                     signal-hook-function
                     (lambda (symbol data)
                       (unless a4-stored
                         (setq a4-stored (list symbol data))
                         (aset a4-haystack 10 ?\N{U+3B1})))
                     debugger (lambda (&rest _) nil))"#,
        )
        .expect("set up the haystack and the hook");
        let haystack = interp
            .global_binding_value("a4-haystack")
            .expect("the haystack");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("b+c"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        let hooked = eval_lisp(&mut interp, &mut env, "(equal a4-stored '(quit nil))")
            .expect("the hook's arguments");
        assert_eq!(hooked, Value::T, "the hook ran for the quit");
        assert_eq!(found, Value::Integer(43));
        let data = eval_lisp(
            &mut interp,
            &mut env,
            "(equal (list (match-beginning 0) (match-end 0)) '(43 46))",
        )
        .expect("the match data");
        assert_eq!(data, Value::T);
    }

    #[test]
    fn a_quit_s_debugger_inserts_into_the_buffer_fast_looking_at_reads() {
        // A store into the searched buffer: fast_looking_at's re_match_2
        // on the current buffer, its quit made as above (GNU's
        // search_buffer_re and looking_at_1 quit before they read the
        // text's address, fast_looking_at does not), and a debugger that
        // inserts 100000 characters at the buffer's start.  GNU 30.2's
        // matcher goes on reading the two parts it was given, which the
        // gap's move and enlarge_buffer_text left elsewhere: its answer is
        // undefined (-1 when run under gdb).  Here the quit check keeps the
        // bytes the match reads before the debugger runs
        // (`LispMatchEnv::keep_text'); this asserts only that the match
        // ends.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            r#"(progn
                 (set-buffer (get-buffer-create "a4 searched"))
                 (insert (make-string 44 ?a) "bbc")
                 (goto-char 1)
                 (setq a4-stored nil debug-on-quit t
                       debugger (lambda (&rest _)
                                  (unless a4-stored
                                    (setq a4-stored t)
                                    (goto-char 1)
                                    (insert (make-string 100000 ?z)))
                                  nil)))"#,
        )
        .expect("set up the buffer and the debugger");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        fast_looking_at(
            &mut interp,
            &mut env,
            &Value::string("a*x\\|a*bbc"),
            1,
            48,
            &Value::Nil,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(interp.buffer.borrow().size_total(), 100_047);
    }

    /// fast_looking_at "a*x\\|a*bbc" at 1 of the current buffer, 44 a's
    /// and "bbc" with the gap after them, whose first quit check (the
    /// first `jump', after the a at 0 is read) runs a debugger that
    /// evaluates STORE in that buffer: the match's length and the text
    /// after it.
    fn buffer_stored_into_at_fast_looking_at_s_quit(store: &str) -> (Option<usize>, String) {
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            &format!(
                r#"(progn
                     (set-buffer (get-buffer-create "a5b searched"))
                     (insert (make-string 44 ?a) "bbc")
                     (goto-char 1)
                     (setq a5b-stored nil debug-on-quit t
                           debugger (lambda (&rest _)
                                      (unless a5b-stored
                                        (setq a5b-stored t)
                                        (with-current-buffer "a5b searched" {store}))
                                      nil)))"#
            ),
        )
        .expect("set up the buffer and the debugger");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let found = fast_looking_at(
            &mut interp,
            &mut env,
            &Value::string("a*x\\|a*bbc"),
            1,
            48,
            &Value::Nil,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a5b-stored"), Some(Value::T));
        let text = interp.buffer.borrow().buffer_string();
        (found, text)
    }

    // GNU 30.2's answers, fast_looking_at called from gdb at a breakpoint
    // with quit-flag set by Fset just before, as above, on a buffer made
    // by (insert (make-string 44 ?a) "bbc").  GNU's matcher goes on
    // reading the two parts it was given (re_match_2's string1 and
    // string2, pointers into the buffer's text): a change the debugger
    // makes with no enlarge_buffer_text is read where it lies in the
    // allocation, with what a move of the gap left there.

    #[test]
    fn a_quit_s_debugger_substitutes_a_character_fast_looking_at_reads() {
        // subst-char-in-region changes the b at 46 where it lies: GNU's
        // matcher reads "bxc" at 45, and neither alternative matches.
        let (found, text) =
            buffer_stored_into_at_fast_looking_at_s_quit("(subst-char-in-region 46 47 ?b ?x)");
        assert_eq!(text, format!("{}bxc", "a".repeat(44)));
        assert_eq!(found, None);
    }

    #[test]
    fn a_quit_s_debugger_deletes_and_inserts_where_fast_looking_at_reads() {
        // del_range_2 moves the gap to 47 (gap_left: the c goes past the
        // gap, and is left where it was too, under GNU's anchor) and
        // widens it over 46, where the insertion writes the x: the
        // matcher reads b and x at 45 and 46, and fails.
        let (found, text) = buffer_stored_into_at_fast_looking_at_s_quit(
            r#"(progn (goto-char 46) (delete-char 1) (insert "x"))"#,
        );
        assert_eq!(text, format!("{}bxc", "a".repeat(44)));
        assert_eq!(found, None);
    }

    #[test]
    fn a_quit_s_debugger_inserts_past_what_fast_looking_at_reads() {
        // An insertion at the end fills the gap past the bytes the match
        // was given: 47.
        let (found, text) = buffer_stored_into_at_fast_looking_at_s_quit(
            r#"(save-excursion (goto-char (point-max)) (insert "z"))"#,
        );
        assert_eq!(text, format!("{}bbcz", "a".repeat(44)));
        assert_eq!(found, Some(47));
    }

    #[test]
    fn a_quit_s_debugger_erases_the_buffer_fast_looking_at_reads() {
        // erase-buffer widens the gap over the text and moves no byte:
        // the matcher reads the old bytes where they still are, 47.
        let (found, text) = buffer_stored_into_at_fast_looking_at_s_quit("(erase-buffer)");
        assert_eq!(text, "");
        assert_eq!(found, Some(47));
    }

    #[test]
    fn a_quit_s_debugger_reallocates_the_text_fast_looking_at_reads() {
        // 100000 characters at the start take enlarge_buffer_text: GNU's
        // matcher reads what the reallocation left, its answer undefined
        // (-1 under gdb).  Here the match ends on the bytes kept before
        // the debugger ran, whose answer is 47.
        let (found, text) = buffer_stored_into_at_fast_looking_at_s_quit(
            "(save-excursion (goto-char 1) (insert (make-string 100000 ?z)))",
        );
        assert_eq!(text.len(), 100_047);
        assert_eq!(found, Some(47));
    }

    /// (search-forward "bbc" nil t) from 1 in a buffer of 44 a's and
    /// "bbc", whose first quit check, boyer_moore's at the head of its
    /// loop (search_buffer_non_re makes none before it), runs a debugger
    /// that evaluates STORE in that buffer: the interpreter after it, the
    /// search's value and point.
    fn buffer_stored_into_at_search_forward_s_quit(
        store: &str,
    ) -> (Interpreter, Env, Value, usize) {
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            &format!(
                r#"(progn
                     (set-buffer (get-buffer-create "a5b searched"))
                     (insert (make-string 44 ?a) "bbc")
                     (goto-char 1)
                     (setq a5b-stored nil debug-on-quit t
                           debugger (lambda (&rest _)
                                      (unless a5b-stored
                                        (setq a5b-stored t)
                                        (with-current-buffer "a5b searched" {store}))
                                      nil)))"#
            ),
        )
        .expect("set up the buffer and the debugger");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let found = search_command(
            &mut interp,
            &mut env,
            &[Value::string("bbc"), Value::Nil, Value::T],
            1,
            false,
            false,
        )
        .expect("the search");
        assert_eq!(interp.global_binding_value("a5b-stored"), Some(Value::T));
        let point = interp.buffer.borrow().point();
        (interp, env, found, point)
    }

    // GNU 30.2's answers, from a file of dynamic binding that sets
    // quit-flag in the last form of the `progn' giving search-forward its
    // string (the debugger's backtrace shows search-forward as its
    // caller).  boyer_moore reads BYTE_POS_ADDR again after each
    // maybe_quit: the text as it is then, at the same byte positions, to
    // LIM_BYTE computed before.

    #[test]
    fn a_quit_s_debugger_substitutes_a_character_search_forward_reads() {
        let (.., found, point) =
            buffer_stored_into_at_search_forward_s_quit("(subst-char-in-region 46 47 ?b ?x)");
        assert_eq!((found, point), (Value::Nil, 1));
    }

    #[test]
    fn a_quit_s_debugger_reallocates_the_text_search_forward_reads() {
        // The read after the quit is of the text as it is, wherever it
        // was reallocated to: the first 47 bytes are z's.
        let (.., found, point) = buffer_stored_into_at_search_forward_s_quit(
            "(save-excursion (goto-char 1) (insert (make-string 100000 ?z)))",
        );
        assert_eq!((found, point), (Value::Nil, 1));
    }

    #[test]
    fn a_quit_s_debugger_inserts_what_search_forward_finds_first() {
        let (mut interp, mut env, found, point) = buffer_stored_into_at_search_forward_s_quit(
            r#"(save-excursion (goto-char 1) (insert "bbc"))"#,
        );
        assert_eq!((found, point), (Value::Integer(4), 4));
        let data = eval_lisp(
            &mut interp,
            &mut env,
            "(equal (list (match-beginning 0) (match-end 0)) '(1 4))",
        )
        .expect("the match data");
        assert_eq!(data, Value::T);
    }

    #[test]
    fn a_quit_s_debugger_deletes_what_search_forward_would_find() {
        // GNU reads up to LIM_BYTE, 48, past the 44 bytes left: its hard
        // way's FETCH_BYTE reads the byte at Z, the text's terminating
        // 0, and stops at LIM_BYTE.  The search is of the text there is.
        let (.., found, point) = buffer_stored_into_at_search_forward_s_quit(
            "(save-excursion (goto-char 45) (delete-char 3))",
        );
        assert_eq!((found, point), (Value::Nil, 1));
    }

    #[test]
    fn a_quit_s_debugger_erases_the_buffer_search_forward_reads() {
        // GNU loops: the hard way's limit, from BUFFER_CEILING_OF, stays
        // below POS_BYTE and LIM_BYTE stays above it (killed after 30
        // seconds).  The search here ends, on the text there is.
        let (.., found, point) = buffer_stored_into_at_search_forward_s_quit("(erase-buffer)");
        assert_eq!((found, point), (Value::Nil, 1));
    }

    /// `haystack_stored_into_at_a_quit' with the haystack HAYSTACK makes.
    fn made_haystack_stored_into_at_a_quit(
        haystack: &str,
        store: &str,
    ) -> (Interpreter, Env, Value) {
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        eval_lisp(
            &mut interp,
            &mut env,
            &format!(
                r#"(progn
                     (setq a4-haystack {haystack} a4-stored nil
                           debug-on-quit t
                           debugger (lambda (&rest _)
                                      (unless a4-stored (setq a4-stored t) {store})
                                      nil)))"#
            ),
        )
        .expect("set up the haystack and the debugger");
        let haystack = interp
            .global_binding_value("a4-haystack")
            .expect("the haystack");
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        (interp, env, haystack)
    }

    // A store that narrows a character (a 3- or 4-byte one at 46 made an
    // a) goes through resize_string_data too: the resumed match reads the
    // old bytes to their old end, and its positions past the string's new
    // end are converted by string_byte_to_char as it is now: the byte
    // index itself when each character is a byte, else SCHARS (the walk
    // down from SBYTES stops at once).  GNU 30.2's answers, the quit made
    // as for the stores above: "[^ab]+" first checks at its loop's jump
    // after the character at 46 is read.

    #[test]
    fn a_quit_s_debugger_narrows_a_character_of_string_match_s_haystack() {
        // 44 a's, "bb" and U+20AC (3 bytes): 46, (46 49).
        let (mut interp, mut env, haystack) = made_haystack_stored_into_at_a_quit(
            r#"(concat (make-string 44 ?a) "bb" (string #x20AC))"#,
            "(aset a4-haystack 46 ?a)",
        );
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("[^ab]+"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Value::Integer(46));
        let data = eval_lisp(
            &mut interp,
            &mut env,
            "(equal (list (match-beginning 0) (match-end 0)) '(46 49))",
        )
        .expect("the match data");
        assert_eq!(data, Value::T);
    }

    #[test]
    fn a_quit_s_debugger_narrows_a_character_of_a_string_left_multibyte() {
        // 44 a's, "bb", U+1F600 (4 bytes) and U+20AC: the match ends at
        // byte 53, past the 50 bytes of the 48 characters now: 46, (46 48).
        let (mut interp, mut env, haystack) = made_haystack_stored_into_at_a_quit(
            r#"(concat (make-string 44 ?a) "bb" (string #x1F600 #x20AC))"#,
            "(aset a4-haystack 46 ?a)",
        );
        let found = string_match_1(
            &mut interp,
            &mut env,
            &Value::string("[^ab]+"),
            &haystack,
            None,
            false,
            true,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Value::Integer(46));
        let data = eval_lisp(
            &mut interp,
            &mut env,
            "(equal (list (match-beginning 0) (match-end 0)) '(46 48))",
        )
        .expect("the match data");
        assert_eq!(data, Value::T);
    }

    #[test]
    fn a_quit_s_debugger_narrows_a_character_of_fast_looking_at_s_haystack() {
        // fast_looking_at "b+[^ab]" at 44 of 44 a's, "bb" and U+20AC, its
        // first quit check at the loop's jump after the b at 45: GNU's
        // re_match_2 length, 5 bytes (44 to 49), which the string, a
        // character a byte now, makes 5 characters.
        let (mut interp, mut env, haystack) = made_haystack_stored_into_at_a_quit(
            r#"(concat (make-string 44 ?a) "bb" (string #x20AC))"#,
            "(aset a4-haystack 46 ?a)",
        );
        let found = fast_looking_at(
            &mut interp,
            &mut env,
            &Value::string("b+[^ab]"),
            44,
            47,
            &haystack,
        )
        .expect("the match");
        assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
        assert_eq!(found, Some(5));
    }

    #[test]
    fn a_quit_s_debugger_fills_a_unibyte_haystack_with_bytes_above_ascii() {
        // The haystack, unibyte, is read in place, one character a byte
        // as GNU's matcher reads a unibyte text: fillarray of U+03B1
        // stores the byte 0xB1 in each place, and the resumed match reads
        // each as that one raw byte.  GNU 30.2's answers, the quit made as
        // above, "b+" first checking at its loop's jump after the b at 45:
        // "b+c" nil, "b+." and "b+..$" 44 with the match data (44 47).
        for (regexp, expected) in [
            ("b+c", None),
            ("b+.", Some((44, 47))),
            ("b+..$", Some((44, 47))),
        ] {
            let (mut interp, mut env, haystack) =
                haystack_stored_into_at_a_quit("(fillarray a4-haystack #x3b1)");
            let found = string_match_1(
                &mut interp,
                &mut env,
                &Value::string(regexp),
                &haystack,
                None,
                false,
                true,
            )
            .expect("the match");
            assert_eq!(interp.global_binding_value("a4-stored"), Some(Value::T));
            let Some((start, end)) = expected else {
                assert_eq!(found, Value::Nil, "{regexp}");
                continue;
            };
            assert_eq!(found, Value::Integer(start), "{regexp}");
            let data = eval_lisp(
                &mut interp,
                &mut env,
                &format!("(equal (list (match-beginning 0) (match-end 0)) '({start} {end}))"),
            )
            .expect("the match data");
            assert_eq!(data, Value::T, "{regexp}");
        }
    }
}

#[cfg(test)]
mod c_string_match_tests {
    use super::*;

    #[test]
    fn c_string_match_folds_only_ascii_and_preserves_match_data() {
        let mut interp = Interpreter::new();
        interp.set_symbol_value_key(cached_symbol!("case-fold-search"), Value::Nil);
        let saved = Some(vec![Some((3, 7)), None]);
        interp.last_match_data = saved.clone();
        let saved_buffer = interp.buffer_object(interp.current_buffer_id());
        interp.last_thing_searched = saved_buffer;
        // casetab.c:init_casetab_once gives Vascii_canon_table mappings
        // only for ASCII. Every other byte must remain distinct.
        for pattern_byte in 0..=u8::MAX {
            let literal = super::super::coding::bytes_to_shared_unibyte_value(&[pattern_byte]);
            let pattern =
                super::super::call(&mut interp, "regexp-quote", &[literal], &mut Env::new())
                    .expect("quote one byte through the ordinary C primitive");
            for input_byte in 0..=u8::MAX {
                assert_eq!(
                    fast_c_string_match_ignore_case(
                        &mut interp,
                        &mut Env::new(),
                        &pattern,
                        &[input_byte]
                    )
                    .expect("search a quoted byte"),
                    pattern_byte.eq_ignore_ascii_case(&input_byte),
                    "pattern byte {pattern_byte:#x}, input byte {input_byte:#x}"
                );
            }
        }
        assert_eq!(interp.last_match_data, saved);
        assert_eq!(
            interp.last_thing_searched.map(|buffer| buffer.id),
            saved_buffer.map(|buffer| buffer.id)
        );
    }

    #[test]
    fn c_string_match_converts_the_pattern_to_unibyte_before_compilation() {
        let mut interp = Interpreter::new();
        // fns.c:string_make_unibyte / copy_text retain the low byte of
        // multibyte characters. 0x141 becomes ASCII A, not Unicode L.
        for (pattern, input, expected) in [
            ("\u{141}", b'a', true),
            ("\u{141}", b'L', false),
            ("\u{e9}", 0xe9, true),
            ("\u{e9}", 0xc9, false),
            ("[\u{141}-\u{143}]", b'b', true),
            ("[\u{c0}-\u{df}]", 0xe9, false),
        ] {
            assert_eq!(
                fast_c_string_match_ignore_case(
                    &mut interp,
                    &mut Env::new(),
                    &Value::string(pattern),
                    &[input]
                )
                .expect("compile the converted byte pattern"),
                expected,
                "pattern {pattern:?}, input byte {input:#x}"
            );
        }
    }
}

/// The runtime leaves this OS thread (`runtime::release_thread_state'):
/// the compiled patterns, which hold their patterns' translate tables, go.
pub(crate) fn release_thread_state() {
    crate::lisp::runtime::release_local(&SEARCHBUFS, |bufs| {
        if let Ok(mut bufs) = bufs.try_borrow_mut() {
            *bufs = SearchBufs::default();
        }
    });
}

#[cfg(test)]
mod cache_root_tests {
    use super::*;
    use crate::test_support::{eval_lisp, initialized_upstream_batch_interpreter};

    // Each step runs in a frame of its own, the stack below the test
    // cleared before the collection that decides, so that no stale word
    // keeps the witnessed table: only what the editor holds does.
    #[inline(never)]
    fn lisp(interp: &mut Interpreter, env: &mut Env, source: &str) -> Value {
        eval_lisp(interp, env, source).expect("evaluate the test's Lisp")
    }

    /// A match in progress, its pattern lent from the cache, whose quit
    /// check runs the debugger: it collects there.
    #[inline(never)]
    fn collect_in_a_match(interp: &mut Interpreter, env: &mut Env, at: usize) {
        crate::lisp::alloc::clobber_stack();
        // SAFETY: nothing runs Lisp before the quit check keeps the text.
        let snapshot = unsafe { BufferSnapshot::take(interp) };
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let mut menv = LispMatchEnv::new(interp, env, None);
        menv.reads(&snapshot);
        menv.setup_syntax(at);
        let lent = compile_pattern(&mut menv, &Value::string("q[[:word:]]"), false)
            .expect("compile the match's pattern");
        assert!(menv.maybe_quit().is_ok(), "the debugger returned");
        release_pattern(lent);
    }

    /// The match's syntax setup, in a frame of its own: what it reads (a
    /// `syntax-table' property's table) is left in the match's gl_state,
    /// and in this frame's words, which the caller clears when it returns.
    #[inline(never)]
    fn set_up_syntax(menv: &mut LispMatchEnv<'_, '_>, at: usize) {
        menv.setup_syntax(at);
    }

    /// A match in progress whose gl_state read the text's properties:
    /// the setup's frames cleared, its quit check runs the debugger, which
    /// collects there.
    #[inline(never)]
    fn collect_in_a_match_reading_properties(interp: &mut Interpreter, env: &mut Env) {
        crate::lisp::alloc::clobber_stack();
        // SAFETY: nothing runs Lisp before the quit check keeps the text.
        let snapshot = unsafe { BufferSnapshot::take(interp) };
        interp.set_symbol_value_key(cached_symbol!("quit-flag"), Value::T);
        let mut menv = LispMatchEnv::new(interp, env, None);
        menv.reads(&snapshot);
        set_up_syntax(&mut menv, 0);
        assert!(menv.gl.is_some(), "the match reads the text's properties");
        // No word of the setup's frames is left to name the table: the
        // match's gl_state alone holds it from here.
        crate::lisp::alloc::clobber_stack();
        assert!(menv.maybe_quit().is_ok(), "the debugger returned");
    }

    #[test]
    fn a_cached_pattern_s_syntax_table_lives_through_a_match_s_collection() {
        // search.c staticpros searchbufs[i].syntax_table: a pattern that
        // read its syntax table holds it while cached, and a collection
        // in another match (its debugger, here) keeps the table, which
        // nothing else holds.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        lisp(
            &mut interp,
            &mut env,
            r#"(progn
                 (setq cache-witness (make-hash-table :test 'eq :weakness 'key))
                 (let ((table (make-syntax-table)))
                   (modify-syntax-entry ?x " " table)
                   (puthash table t cache-witness)
                   (with-syntax-table table (string-match "[[:space:]]" "x")))
                 (set-buffer (get-buffer-create "cache root"))
                 (insert "abc")
                 (setq debug-on-quit t
                       debugger (lambda (&rest _)
                                  (garbage-collect)
                                  (setq cache-seen (hash-table-count cache-witness))
                                  nil)))"#,
        );
        collect_in_a_match(&mut interp, &mut env, 0);
        crate::lisp::alloc::clobber_stack();
        assert_eq!(
            lisp(&mut interp, &mut env, "cache-seen"),
            Value::Integer(1),
            "the cached pattern's table lived through the collection"
        );
        assert_eq!(
            lisp(
                &mut interp,
                &mut env,
                r#"(let (table)
                     (maphash (lambda (key _) (setq table key)) cache-witness)
                     (with-syntax-table table (char-syntax ?x)))"#,
            ),
            Value::Integer(i64::from(b' ')),
            "and it is intact"
        );
    }

    #[test]
    fn a_match_s_gl_state_keeps_its_syntax_table_through_a_collection() {
        // syntax.c staticpros gl_state.current_syntax_table and old_prop:
        // a match reading `syntax-table' properties holds the property's
        // table, and a collection while it runs (its debugger, which
        // first takes the property away, so that the match's gl_state in
        // use is all that holds the table) keeps the table.
        let mut interp = initialized_upstream_batch_interpreter();
        let mut env = Env::new();
        lisp(
            &mut interp,
            &mut env,
            r#"(progn
                 (setq gl-witness (make-hash-table :test 'eq :weakness 'key))
                 (set-buffer (get-buffer-create "gl root"))
                 ;; No undo entry keeps the property's table.
                 (buffer-disable-undo)
                 (insert "xyz")
                 (setq-local parse-sexp-lookup-properties t)
                 (let ((table (make-syntax-table)))
                   (modify-syntax-entry ?x "w" table)
                   (puthash table t gl-witness)
                   (put-text-property 1 4 'syntax-table table))
                 (goto-char 1)
                 (setq debug-on-quit t
                       debugger (lambda (&rest _)
                                  (let ((inhibit-modification-hooks t))
                                    (remove-text-properties 1 4 '(syntax-table nil)))
                                  (garbage-collect)
                                  (setq gl-seen (hash-table-count gl-witness))
                                  nil)))"#,
        );
        collect_in_a_match_reading_properties(&mut interp, &mut env);
        crate::lisp::alloc::clobber_stack();
        assert_eq!(
            lisp(&mut interp, &mut env, "gl-seen"),
            Value::Integer(1),
            "the match's gl_state table lived through the collection"
        );
        assert_eq!(
            lisp(
                &mut interp,
                &mut env,
                r#"(let (table)
                     (maphash (lambda (key _) (setq table key)) gl-witness)
                     (with-syntax-table table (char-syntax ?x)))"#,
            ),
            Value::Integer(i64::from(b'w')),
            "and it is intact"
        );
    }
}
