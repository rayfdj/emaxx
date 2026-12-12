//! GNU Emacs's regular expression engine, ported from regex-emacs.c.
//!
//! The compiler turns an Emacs regexp into GNU's byte code (`exactn',
//! `charset', `on_failure_jump', ...), and the matcher runs that byte code
//! against the text with GNU's backtracking machine and failure stack.  The
//! one change of representation is the text itself: GNU reads its internal
//! multibyte form in at most two contiguous strings (the buffer's text on
//! either side of the gap); this engine reads Emaxx's UTF-8 text, a string
//! or a buffer's two parts, in place.  Raw bytes are the private-use characters
//! U+E080..U+E0FF there (`raw_byte_regex_char'), and `exactn' stores its
//! characters in that same form so a literal still matches byte for byte.
//! Syntax, categories, case translation and point come from the caller
//! through [`MatchEnv`], position by position, as SYNTAX and
//! UPDATE_SYNTAX_TABLE read them in GNU.

mod analyze;
mod compile;
mod exec;
#[cfg(test)]
mod tests;

pub(crate) use compile::{WcType, compile, re_iswctype, re_wctype_parse};
pub(crate) use exec::{re_match, re_search};

/// The opcodes of a compiled pattern (regex-emacs.c's `re_opcode_t'), in
/// GNU's order.
pub(crate) mod op {
    pub(crate) const NO_OP: u8 = 0;
    pub(crate) const SUCCEED: u8 = 1;
    pub(crate) const EXACTN: u8 = 2;
    pub(crate) const ANYCHAR: u8 = 3;
    pub(crate) const CHARSET: u8 = 4;
    pub(crate) const CHARSET_NOT: u8 = 5;
    pub(crate) const START_MEMORY: u8 = 6;
    pub(crate) const STOP_MEMORY: u8 = 7;
    pub(crate) const DUPLICATE: u8 = 8;
    pub(crate) const BEGLINE: u8 = 9;
    pub(crate) const ENDLINE: u8 = 10;
    pub(crate) const BEGBUF: u8 = 11;
    pub(crate) const ENDBUF: u8 = 12;
    pub(crate) const JUMP: u8 = 13;
    pub(crate) const ON_FAILURE_JUMP: u8 = 14;
    pub(crate) const ON_FAILURE_KEEP_STRING_JUMP: u8 = 15;
    pub(crate) const ON_FAILURE_JUMP_LOOP: u8 = 16;
    pub(crate) const ON_FAILURE_JUMP_NASTYLOOP: u8 = 17;
    pub(crate) const ON_FAILURE_JUMP_SMART: u8 = 18;
    pub(crate) const SUCCEED_N: u8 = 19;
    pub(crate) const JUMP_N: u8 = 20;
    pub(crate) const SET_NUMBER_AT: u8 = 21;
    pub(crate) const WORDBEG: u8 = 22;
    pub(crate) const WORDEND: u8 = 23;
    pub(crate) const WORDBOUND: u8 = 24;
    pub(crate) const NOTWORDBOUND: u8 = 25;
    pub(crate) const SYMBEG: u8 = 26;
    pub(crate) const SYMEND: u8 = 27;
    pub(crate) const SYNTAXSPEC: u8 = 28;
    pub(crate) const NOTSYNTAXSPEC: u8 = 29;
    pub(crate) const AT_DOT: u8 = 30;
    pub(crate) const CATEGORYSPEC: u8 = 31;
    pub(crate) const NOTCATEGORYSPEC: u8 = 32;
}

/// Syntax classes as syntax.h's `enum syntaxcode' numbers them.
pub(crate) mod syntax_code {
    pub(crate) const WHITESPACE: u8 = 0;
    pub(crate) const PUNCT: u8 = 1;
    pub(crate) const WORD: u8 = 2;
    pub(crate) const SYMBOL: u8 = 3;
    pub(crate) const OPEN: u8 = 4;
    pub(crate) const CLOSE: u8 = 5;
    pub(crate) const QUOTE: u8 = 6;
    pub(crate) const STRING: u8 = 7;
    pub(crate) const MATH: u8 = 8;
    pub(crate) const ESCAPE: u8 = 9;
    pub(crate) const CHARQUOTE: u8 = 10;
    pub(crate) const COMMENT: u8 = 11;
    pub(crate) const ENDCOMMENT: u8 = 12;
    pub(crate) const INHERIT: u8 = 13;
    pub(crate) const COMMENT_FENCE: u8 = 14;
    pub(crate) const STRING_FENCE: u8 = 15;
}

/// syntax.c's `syntax_spec_code': the class a `\sC' letter names, 0377 for
/// a letter that names none (GNU compiles it without complaint, and the
/// resulting `syntaxspec' never matches).
pub(crate) fn syntax_spec_code(c: u32) -> u8 {
    use syntax_code::*;
    match c {
        0x20 | 0x2d => WHITESPACE, // ' ' '-'
        0x21 => COMMENT_FENCE,     // '!'
        0x22 => STRING,            // '"'
        0x24 => MATH,              // '$'
        0x27 => QUOTE,             // '\''
        0x28 => OPEN,              // '('
        0x29 => CLOSE,             // ')'
        0x2e => PUNCT,             // '.'
        0x2f => CHARQUOTE,         // '/'
        0x3c => COMMENT,           // '<'
        0x3e => ENDCOMMENT,        // '>'
        0x40 => INHERIT,           // '@'
        0x5f => SYMBOL,            // '_'
        0x5c => ESCAPE,            // '\\'
        0x57 | 0x77 => WORD,       // 'W' 'w'
        0x7c => STRING_FENCE,      // '|'
        _ => 0o377,
    }
}

/// regex-emacs.c's `reg_errcode_t', the errors `regex_compile' returns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegError {
    BadPat,
    ECtype,
    EEscape,
    ESubreg,
    EBrack,
    EParen,
    EBrace,
    BadBr,
    EEnd,
    ESize,
    ERParen,
    ESizeBr,
}

impl RegError {
    /// `re_error_msgid': the message `invalid-regexp' carries.
    pub(crate) fn message(self) -> &'static str {
        match self {
            RegError::BadPat => "Invalid regular expression",
            RegError::ECtype => "Invalid character class name",
            RegError::EEscape => "Trailing backslash",
            RegError::ESubreg => "Invalid back reference",
            RegError::EBrack => "Unmatched [ or [^",
            RegError::EParen => "Unmatched ( or \\(",
            RegError::EBrace => "Unmatched \\{",
            RegError::BadBr | RegError::ESizeBr => "Invalid content of \\{\\}",
            RegError::EEnd => "Premature end of regular expression",
            RegError::ESize => "Regular expression too big",
            RegError::ERParen => "Unmatched ) or \\)",
        }
    }
}

/// `re_pattern_buffer': a compiled pattern.  The matcher writes the
/// counters of `succeed_n'/`jump_n' into `buffer' as it runs and turns an
/// `on_failure_jump_smart' into the loop it chose, as GNU does, so a pattern
/// is matched through `&mut' and a cache hands each entry to one matcher at
/// a time.
#[derive(Clone, Debug)]
pub(crate) struct Pattern {
    pub(crate) buffer: Vec<u8>,
    /// Number of subexpressions found by the compiler.
    pub(crate) re_nsub: usize,
    pub(crate) fastmap: [bool; 256],
    pub(crate) fastmap_accurate: bool,
    /// The bytes the fastmap admits, counted when it is computed: an
    /// untranslated search for a pattern only one byte can start skips
    /// to that byte's next occurrence.
    pub(crate) fastmap_leads: FastmapLeads,
    /// Whether the pattern can match the empty string (only as precise as
    /// `re_search_2' needs: true means "don't use the fastmap").
    pub(crate) can_be_null: bool,
    /// Whether compiling read the syntax table (`[:space:]', `[:word:]'),
    /// so the pattern is valid for the current syntax table only.
    pub(crate) used_syntax: bool,
    /// Whether the pattern string was multibyte.
    pub(crate) multibyte: bool,
    /// Whether matching translates text characters (case folding).
    pub(crate) translate: bool,
}

/// How many bytes a pattern's fastmap admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastmapLeads {
    None,
    One(u8),
    Many,
}

/// The largest compiled pattern: jump offsets are two-byte numbers.
pub(crate) const MAX_BUF_SIZE: usize = 1 << 15;

/// The first raw-byte character, `BYTE8_TO_CHAR (0x80)'.
pub(crate) const BYTE8_FIRST: u32 = 0x3F_FF80;
/// `BYTE8_TO_CHAR (0)': raw byte B is the character BYTE8_BASE + B.
pub(crate) const BYTE8_BASE: u32 = 0x3F_FF00;
pub(crate) const MAX_CHAR: u32 = 0x3F_FFFF;
/// The private-use character a raw byte is stored as: U+E000 + byte.
pub(crate) const RAW_BYTE_STORAGE_BASE: u32 = 0xE000;
/// The placeholder stored for a character beyond Unicode, whose code a
/// side table keeps (`json::INVALID_UNICODE_SENTINEL').
pub(crate) const EXTENDED_PLACEHOLDER: char = '\u{F8FF}';

/// CHAR_BYTE8_P: whether C is a raw-byte character.
#[inline]
pub(crate) fn char_byte8_p(c: u32) -> bool {
    c >= BYTE8_FIRST
}

/// RE_CHAR_TO_UNIBYTE (CHAR_TO_BYTE_SAFE): the byte an ASCII or raw-byte
/// character is, None for any other character.
#[inline]
pub(crate) fn char_to_unibyte(c: u32) -> Option<u32> {
    if c < 0x80 {
        Some(c)
    } else if char_byte8_p(c) {
        Some(c - BYTE8_BASE)
    } else {
        None
    }
}

/// RE_CHAR_TO_MULTIBYTE (UNIBYTE_TO_CHAR): byte B as a character.
#[inline]
pub(crate) fn unibyte_to_char(b: u32) -> u32 {
    if b < 0x80 { b } else { BYTE8_BASE + b }
}

/// The Emacs character a stored character is, when no side-table entry
/// overrides it.
#[inline]
pub(crate) fn code_of_stored(ch: char) -> u32 {
    code_of_stored_code(ch as u32)
}

/// `code_of_stored' of a stored code (`decode_text'), which need not be
/// a `char'.
#[inline]
pub(crate) fn code_of_stored_code(code: u32) -> u32 {
    if (RAW_BYTE_STORAGE_BASE + 0x80..=RAW_BYTE_STORAGE_BASE + 0xFF).contains(&code) {
        BYTE8_BASE + (code - RAW_BYTE_STORAGE_BASE)
    } else {
        code
    }
}

/// Whether a stored character may stand for something else: a raw-byte
/// marker or the placeholder, which a side-table entry can override.
#[inline]
pub(crate) fn stored_char_is_ambiguous(ch: char) -> bool {
    stored_code_is_ambiguous(ch as u32)
}

/// `stored_char_is_ambiguous' of a stored code (`decode_text').
#[inline]
pub(crate) fn stored_code_is_ambiguous(code: u32) -> bool {
    code == EXTENDED_PLACEHOLDER as u32
        || (RAW_BYTE_STORAGE_BASE + 0x80..=RAW_BYTE_STORAGE_BASE + 0xFF).contains(&code)
}

/// The stored character for Emacs character C, None for one the text
/// stores only through a side table (beyond Unicode, or a real U+E080..
/// U+E0FF, which reads as a raw byte without one).
#[inline]
pub(crate) fn stored_char_of(c: u32) -> Option<char> {
    if char_byte8_p(c) {
        char::from_u32(RAW_BYTE_STORAGE_BASE + (c - BYTE8_BASE))
    } else if (RAW_BYTE_STORAGE_BASE + 0x80..=RAW_BYTE_STORAGE_BASE + 0xFF).contains(&c)
        || c == EXTENDED_PLACEHOLDER as u32
    {
        None
    } else {
        char::from_u32(c)
    }
}

/// CHAR_LEADING_CODE in the stored form: the first byte of C's encoding,
/// the byte the fastmap is indexed by.
#[inline]
pub(crate) fn leading_byte(c: u32) -> u8 {
    if c < 0x80 {
        return c as u8;
    }
    let stored = match stored_char_of(c) {
        Some(ch) => ch,
        None if c > 0x10_FFFF => EXTENDED_PLACEHOLDER,
        // A real U+E080..U+E0FF is stored as itself.
        None => char::from_u32(c).unwrap_or(EXTENDED_PLACEHOLDER),
    };
    let mut bytes = [0u8; 4];
    stored.encode_utf8(&mut bytes).as_bytes()[0]
}

/// The first and last lead bytes of a stored non-ASCII character
/// (MIN_MULTIBYTE_LEADING_CODE, MAX_MULTIBYTE_LEADING_CODE).
pub(crate) const MIN_LEADING_BYTE: u8 = 0xC2;
pub(crate) const MAX_LEADING_BYTE: u8 = 0xF4;

/// Decode the stored character at the start of BYTES, which hold whole
/// characters of valid UTF-8.
#[inline]
pub(crate) fn decode_stored(bytes: &[u8]) -> (char, usize) {
    let lead = bytes[0];
    if lead < 0x80 {
        return (lead as char, 1);
    }
    let (len, init) = if lead < 0xE0 {
        (2, u32::from(lead & 0x1F))
    } else if lead < 0xF0 {
        (3, u32::from(lead & 0x0F))
    } else {
        (4, u32::from(lead & 0x07))
    };
    let mut code = init;
    for &byte in &bytes[1..len] {
        code = (code << 6) | u32::from(byte & 0x3F);
    }
    // SAFETY: the bytes are valid UTF-8, so the scalar is a char.
    (unsafe { char::from_u32_unchecked(code) }, len)
}

/// character.h's string_char_and_length for the text a match reads: the
/// stored code of the character whose bytes begin at P, and its length,
/// whatever the bytes are.  A string's data is read in place
/// (`Text::from_data'), and the Lisp a quit runs in the middle of the
/// match may store into it or, widening a character, leave the old bytes
/// with their length written over their first word
/// (alloc.c:resize_string_data): the bytes need not be the stored form
/// the match began on.  GNU's raw-byte form, a 0xC0 or 0xC1 lead
/// (CHAR_BYTE8), reads as that byte's stored character, U+E080 to
/// U+E0FF, as `code_of_stored_code' expects it.  Any other lead is read
/// as UTF-8's, for the length BYTES_BY_CHAR_HEAD gives it as the
/// matcher's other reads do, cut at the text's end, and its code is what
/// its bits make: a surrogate's or a code past Unicode's, as GNU's
/// STRING_CHAR reads them, and no `char'.  What this cannot read as GNU
/// does: a 0xF8 lead (GNU's five bytes) and a real U+E080 to U+E0FF (a
/// raw byte in the stored form).  A unibyte text's byte above 0x7F, one
/// character to GNU, is not given to it (`TextForm::Raw').
///
/// # Safety
/// AVAIL, at least one, bytes from P on are the text's.
#[inline]
pub(crate) unsafe fn decode_text(p: *const u8, avail: usize) -> (u32, usize) {
    // SAFETY: P's first byte is one of the caller's AVAIL.
    let lead = unsafe { p.read() };
    if lead < 0x80 {
        return (u32::from(lead), 1);
    }
    let len = bytes_by_char_head(lead).min(avail);
    let mut code = u32::from(lead & (0x7F >> len));
    for k in 1..len {
        // SAFETY: K < LEN <= AVAIL.
        code = (code << 6) | u32::from(unsafe { p.add(k).read() } & 0x3F);
    }
    if (lead == 0xC0 || lead == 0xC1) && len == 2 {
        // BYTE8_STRING's two bytes: raw byte 0x80 + CODE.
        code += RAW_BYTE_STORAGE_BASE + 0x80;
    }
    (code, len)
}

/// The byte length of the stored character a lead byte starts
/// (BYTES_BY_CHAR_HEAD).
#[inline]
pub(crate) fn bytes_by_char_head(lead: u8) -> usize {
    if lead < 0x80 {
        1
    } else if lead < 0xE0 {
        2
    } else if lead < 0xF0 {
        3
    } else {
        4
    }
}

/// The text a pattern is matched against: a string or the accessible part
/// of a buffer, read in place a chunk at a time through pointers, as
/// regex-emacs.c reads `string1' and `string2'.  It holds no reference
/// into the text: the matcher's quit checks (`MatchEnv::maybe_quit') run
/// Lisp, which may store into the string being matched.  Byte offsets are
/// relative to its start (search.c's offsets from BEGV_BYTE).
#[derive(Clone, Copy)]
pub(crate) struct Text<'a> {
    source: TextSource<'a>,
    size: usize,
    /// Whether characters of the text sit in a side table, so a raw-byte
    /// marker or the placeholder must be checked against it.
    has_side_table: bool,
    /// Whether the text is multibyte (`enable-multibyte-characters', or the
    /// string's multibyteness): RE_TARGET_MULTIBYTE_P.
    pub(crate) multibyte: bool,
    /// How the text's bytes above 0x7F read (`TextForm').
    pub(super) form: TextForm,
}

/// How a text's bytes above 0x7F read, in one byte as the matcher's
/// loops keep it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TextForm {
    /// As the stored characters they begin and continue.
    Stored,
    /// A unibyte buffer's, which stores the bytes 0x80 to 0xFF as U+0080
    /// to U+00FF where a string stores raw-byte markers: the matcher reads
    /// those as the raw-byte characters, and never compares their stored
    /// bytes with a pattern's.
    Latin1,
    /// A unibyte string's bytes read in place (`Text::from_data'), one
    /// character a byte as GNU reads a unibyte text: the Lisp a quit runs
    /// may store a byte above 0x7F into it, which is one raw byte, not the
    /// lead of a stored character.
    Raw,
}

/// Where the text's bytes are: one run of the text's size at a pointer (a
/// string's data, read in place as GNU's re_search_2 reads SDATA) or a
/// buffer's text in two parts, the ones its snapshot holds now (a quit's
/// Lisp may have changed them: `MatchEnv::maybe_quit').
#[derive(Clone, Copy)]
pub(super) enum TextSource<'a> {
    Str(std::ptr::NonNull<u8>),
    Gap(&'a std::cell::Cell<GapRange>),
}

/// BEGV_BYTE to ZV_BYTE of a buffer's text: the part before the gap and
/// the part after it, read in place as re_search_2 reads its two strings,
/// a pointer and a length each (`string1' and `size1', `string2' and
/// `size2').  The parts are raw (`GapText::raw_parts'), tied to no
/// lifetime, and every read through them is unsafe: its caller says what
/// keeps the bytes, a share of them taken before Lisp could run
/// (`BufferSnapshot::keep_text') or a hold of the text no Lisp runs
/// during (the snapshot's until it keeps them).
///
/// ```compile_fail,E0133
/// fn first_len(range: emaxx::lisp::GapRange) -> usize {
///     range.parts().0.len()
/// }
/// ```
#[derive(Clone, Copy)]
pub struct GapRange {
    first: std::ptr::NonNull<[u8]>,
    second: std::ptr::NonNull<[u8]>,
}

impl GapRange {
    /// FIRST then SECOND, raw parts of whole characters of a buffer's
    /// stored text.
    #[inline(always)]
    pub(crate) fn from_raw_parts((first, second): crate::buffer::RawParts) -> Self {
        GapRange { first, second }
    }

    #[inline]
    pub(crate) fn len_bytes(&self) -> usize {
        self.first.len() + self.second.len()
    }

    /// The parts before the gap and after it, as slices for a reader that
    /// runs no Lisp while it holds them.
    ///
    /// # Safety
    /// The bytes are where they were when the parts were made and nothing
    /// writes them while the slices are used: a share of them keeps them,
    /// or nothing that could change the text runs meanwhile.
    #[inline]
    pub unsafe fn parts(&self) -> (&[u8], &[u8]) {
        // SAFETY: as the caller's contract.
        unsafe { (self.first.as_ref(), self.second.as_ref()) }
    }

    /// The part holding byte D of the range, as a pointer and a length,
    /// and the offset of its first byte; at the end, the last part.
    #[inline]
    pub(crate) fn chunk_ptr_at_byte(&self, d: usize) -> (std::ptr::NonNull<[u8]>, usize) {
        if d < self.first.len() || self.second.is_empty() {
            (self.first, 0)
        } else {
            (self.second, self.first.len())
        }
    }

    /// The character offset of byte offset D from the range's start.
    ///
    /// # Safety
    /// As `parts'.
    #[cfg(test)]
    pub(crate) unsafe fn byte_to_char(&self, d: usize) -> usize {
        // SAFETY: as the caller's contract.
        unsafe { self.chars_between(0, d) }
    }

    /// The characters bytes FROM..TO of the range begin: the bytes there
    /// that continue none, counted as they are (a quit's Lisp may have
    /// left bytes the parts' offsets cut in the middle of a character).
    ///
    /// # Safety
    /// As `parts'.
    pub(crate) unsafe fn chars_between(&self, from: usize, to: usize) -> usize {
        // SAFETY: as the caller's contract.
        let (first, second) = unsafe { self.parts() };
        let split = first.len();
        let heads = |bytes: &[u8]| bytes.iter().filter(|&&byte| byte & 0xC0 != 0x80).count();
        heads(&first[from.min(split)..to.min(split)])
            + heads(&second[from.max(split) - split..to.max(split) - split])
    }
}

impl<'a> Text<'a> {
    /// TEXT, which nothing stores into while the match runs: a copy the
    /// caller owns (a string's decoded text).
    pub(crate) fn from_str(text: &'a str, multibyte: bool, has_side_table: bool) -> Self {
        Text {
            source: TextSource::Str(std::ptr::NonNull::from(text.as_bytes()).cast()),
            size: text.len(),
            has_side_table,
            multibyte,
            form: TextForm::Stored,
        }
    }

    /// The SIZE bytes at DATA, a string's data read where it is, as
    /// search.c hands re_search SDATA (string).  The Lisp a quit check runs
    /// may store into them, and the match reads what it stored
    /// (`decode_text').
    ///
    /// What keeps the bytes where they are is GNU's: the inhibition of
    /// collection by eval.c:probably_quit (Interpreter::probably_quit in
    /// eval/core.rs), around the quit's handlers.  It suffices because a
    /// string's match runs no other Lisp (its syntax lookups run none:
    /// syntax-propertize is a buffer's), every Lisp thread runs on the
    /// interpreter whose count it raises, as on GNU's one global, and a
    /// collection asked for meanwhile, `garbage-collect' included, returns
    /// without collecting (garbage_collect_now_impl); so no compaction
    /// moves the data and no sweep frees it until the match has ended.  A
    /// store that reallocates the data (Faset's resize_string_data)
    /// retires the old entry in place, its length over its first word
    /// (retire_string_data): new entries are made at a block's free end,
    /// and only a collection's sweep compacts a small block or frees a
    /// large one (alloc/strings/data.rs), so the old bytes stay allocated
    /// until the next collection, as GNU's sblock keeps an old sdata.
    ///
    /// # Safety
    /// DATA is the string's own data pointer (`SharedStringState::data',
    /// the pointer its writers use), not one made from a reference to its
    /// bytes, which a store through the writers' pointer would leave
    /// invalid (Tree Borrows); it was read with nothing run since that
    /// could collect; and the match runs no Lisp but its quit checks'.
    pub(crate) unsafe fn from_data(
        data: std::ptr::NonNull<u8>,
        size: usize,
        multibyte: bool,
        has_side_table: bool,
    ) -> Self {
        Text {
            source: TextSource::Str(data),
            size,
            has_side_table,
            multibyte,
            form: if multibyte {
                TextForm::Stored
            } else {
                TextForm::Raw
            },
        }
    }

    /// A buffer's text in the two parts RANGE holds, which a quit's Lisp
    /// may make the snapshot read again (`MatchEnv::maybe_quit').
    pub(crate) fn from_gap(
        range: &'a std::cell::Cell<GapRange>,
        multibyte: bool,
        has_side_table: bool,
    ) -> Self {
        Text {
            size: range.get().len_bytes(),
            source: TextSource::Gap(range),
            has_side_table,
            multibyte,
            form: TextForm::Stored,
        }
    }

    /// The text of a unibyte buffer holding bytes above 0x7F (see
    /// `TextForm::Latin1').
    pub(crate) fn with_latin1_bytes(mut self, latin1_bytes: bool) -> Self {
        if latin1_bytes {
            self.form = TextForm::Latin1;
        }
        self
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.size
    }

    /// Byte offset D as a character offset.
    #[cfg(test)]
    pub(crate) fn char_offset(&self, d: usize) -> usize {
        match self.source {
            TextSource::Str(data) => {
                // SAFETY: a test's text, whose bytes are where they were.
                let bytes = unsafe { std::slice::from_raw_parts(data.as_ptr(), self.size) };
                let text = std::str::from_utf8(bytes).expect("a test's UTF-8 text");
                ropey::str_utils::byte_to_char_idx(text, d)
            }
            // SAFETY: a test's text, whose bytes are where they were.
            TextSource::Gap(range) => unsafe { range.get().byte_to_char(d) },
        }
    }

    pub(super) fn source(&self) -> TextSource<'a> {
        self.source
    }
}

/// What the matcher asks of the buffer or string it searches: GNU reads
/// these from the current buffer and `re_match_object'.
pub(crate) trait MatchEnv {
    /// RE_TRANSLATE with the pattern's table (case canonicalization).
    fn translate(&mut self, c: u32) -> u32;
    /// RE_SETUP_SYNTAX_TABLE_FOR_OBJECT: ready `syntax' for a match or
    /// search starting at byte offset AT.
    fn setup_syntax(&mut self, at: usize);
    /// SYNTAX: the syntax class of C, the character at byte offset AT, with
    /// syntax-table properties when `parse-sexp-lookup-properties' is set
    /// (UPDATE_SYNTAX_TABLE).
    fn syntax(&mut self, c: u32, at: usize) -> u8;
    /// BUFFER_SYNTAX: the syntax class of C in the buffer's own table.
    fn buffer_syntax(&mut self, c: u32) -> u8;
    /// BUFFER_SYNTAX of each ASCII character, character C's class at
    /// index C.
    fn buffer_syntax_ascii(&mut self) -> [u8; 128] {
        std::array::from_fn(|c| self.buffer_syntax(c as u32))
    }
    /// CHAR_HAS_CATEGORY.
    fn has_category(&mut self, c: u32, category: u8) -> bool;
    /// category.c's word_boundary_p.
    fn word_boundary_p(&mut self, c1: u32, c2: u32) -> bool;
    /// The `unicode-category-table' class predicates of character.c.
    fn alphabeticp(&mut self, c: u32) -> bool;
    fn alphanumericp(&mut self, c: u32) -> bool;
    fn graphicp(&mut self, c: u32) -> bool;
    fn printablep(&mut self, c: u32) -> bool;
    fn blankp(&mut self, c: u32) -> bool;
    /// buffer.h's lowercasep and uppercasep, from the case tables.
    fn lowercasep(&mut self, c: u32) -> bool;
    fn uppercasep(&mut self, c: u32) -> bool;
    /// Point's byte offset in the text, None when it is not a buffer's
    /// (`\=' then never matches).
    fn point(&self) -> Option<usize>;
    /// The side table's character at byte offset AT, for a stored
    /// character `stored_char_is_ambiguous' accepts.
    fn side_table_char(&mut self, at: usize) -> Option<u32>;
    /// maybe_quit, at the matcher's jumps and failures; true when the
    /// Lisp the quit ran changed the buffer text the match reads where it
    /// lies (GNU's matcher goes on through its pointers into the same
    /// allocation), and the text's parts (`TextSource::Gap') are the
    /// changed bytes now: the reader loads its part again.
    fn maybe_quit(&mut self) -> Result<bool, crate::lisp::types::LispError>;
}

/// re_match_2 and re_search_2's result for a match that did not overflow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Registers {
    /// Byte offsets of each group's start and end, None for a group that
    /// did not match; group 0 is the whole match.
    pub(crate) regs: Vec<Option<(usize, usize)>>,
}

/// Why a search found no answer: nothing matched, or GNU's -2 (the
/// failure stack would grow past `emacs_re_max_failures').
#[derive(Debug)]
pub(crate) enum MatchError {
    Overflow,
    Lisp(crate::lisp::types::LispError),
}

impl From<crate::lisp::types::LispError> for MatchError {
    fn from(error: crate::lisp::types::LispError) -> Self {
        MatchError::Lisp(error)
    }
}
