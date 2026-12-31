use super::*;
use crate::lisp::types::{Kind, PropertyKey, PropertyName};

/// alloc.c's `SPARE_MEMORY': a failed request larger than this, with this
/// much still to be had, is only a large request.
const SPARE_MEMORY: usize = 1 << 14;

/// alloc.c:memory_full: NBYTES could not be allocated.  Unless the request
/// was larger than SPARE_MEMORY and that much can still be allocated,
/// memory is full: `memory-full' becomes t and the next collection is due
/// within a cons block's worth of consing (with the system malloc there
/// is no spare memory to release).  Either way the signal is the current
/// `memory-signal-data', its car the error symbol (xsignal (Qnil, ...)).
pub(crate) fn memory_full(interp: &mut Interpreter, nbytes: usize) -> LispError {
    let mut enough_free_memory = false;
    if SPARE_MEMORY < nbytes {
        let layout =
            std::alloc::Layout::from_size_align(SPARE_MEMORY, 16).expect("spare memory layout");
        // SAFETY: a non-zero layout, the block freed at once.
        let probe = unsafe { std::alloc::alloc(layout) };
        if !probe.is_null() {
            // SAFETY: allocated just above with this layout.
            unsafe { std::alloc::dealloc(probe, layout) };
            enough_free_memory = true;
        }
    }
    if !enough_free_memory {
        interp.set_symbol_value_cell("memory-full", Value::T);
        crate::lisp::native_comp::lower_consing_until_gc(
            interp,
            crate::lisp::native_comp::MEMORY_FULL_CONS_THRESHOLD,
        );
    }
    LispError::SignalValue(
        interp
            .symbol_value_key(cached_symbol!("memory-signal-data"))
            .unwrap_or(Value::Nil),
    )
}

/// `string_storage_error' where only a shared interpreter is at hand (the
/// file-error data builders): a condition as it is, a failed allocation
/// as memory_full's signal data, without the `memory-full' flag and
/// consing threshold memory_full also sets, which need the interpreter
/// mutably.
pub(crate) fn string_storage_error_shared(
    interp: &Interpreter,
    error: crate::lisp::types::string_data::StringError,
) -> LispError {
    use crate::lisp::types::string_data::StringError;
    match error {
        StringError::Condition(error) => error,
        StringError::AllocationFailed(_) => LispError::SignalValue(
            interp
                .symbol_value_key(cached_symbol!("memory-signal-data"))
                .unwrap_or(Value::Nil),
        ),
    }
}

/// alloc.c:memory_full for a vector allocator's failure.
pub(crate) fn allocation_error(
    interp: &mut Interpreter,
    failed: crate::lisp::alloc::vectors::AllocationFailed,
) -> LispError {
    memory_full(interp, failed.0)
}

/// alloc.c:memory_full for a failed string allocation. Rust storage
/// builders have no interpreter, so their typed failure is resolved at the
/// primitive body, including generated direct and native dispatch.
pub(crate) fn string_storage_error(
    interp: &mut Interpreter,
    error: crate::lisp::types::string_data::StringError,
) -> LispError {
    use crate::lisp::types::string_data::StringError;
    match error {
        StringError::Condition(error) => error,
        StringError::AllocationFailed(nbytes) => memory_full(interp, nbytes),
    }
}

/// fns.c:validate_subarray checks both index types before their joint range.
pub(crate) fn validate_subarray(
    array: Value,
    from: Value,
    to: Value,
    length: usize,
) -> Result<(usize, usize), LispError> {
    let index = |value: Value, default: i64| match value.kind() {
        Kind::Nil => Ok(default),
        Kind::Integer(index) => Ok(if index < 0 {
            length as i64 + index
        } else {
            index
        }),
        _ => Err(LispError::WrongTypeArgument("integerp".into(), value)),
    };
    let start = index(from, 0)?;
    let end = index(to, length as i64)?;
    if !(0 <= start && start <= end && end <= length as i64) {
        return Err(LispError::SignalValue(Value::list([
            Value::symbol("args-out-of-range"),
            array,
            from,
            to,
        ])));
    }
    Ok((start as usize, end as usize))
}

pub(crate) fn substring_value(
    array: Value,
    from: Value,
    to: Value,
    properties: bool,
) -> Result<Value, LispError> {
    match array.kind() {
        Kind::Vector(vector) if properties => {
            let (from, to) = validate_subarray(array, from, to, vector.len())?;
            Ok(Value::vector(vector.slots().skip(from).take(to - from)))
        }
        Kind::StringObject(state) => {
            let result = {
                let state = state.borrow();
                let (from, to) = validate_subarray(array, from, to, state.len())?;
                state.substring(from, to, properties)?
            };
            Ok(Value::StringObject(result))
        }
        _ => Err(LispError::WrongTypeArgument(
            if properties { "arrayp" } else { "stringp" }.into(),
            array,
        )),
    }
}

#[derive(Clone, Debug)]
pub(crate) struct StringLike {
    pub(crate) text: String,
    /// The string's intervals (string_intervals), their plists its own.
    pub(crate) props: Option<crate::intervals::Intervals>,
    pub(crate) multibyte: bool,
    pub(crate) extended_chars: Vec<(usize, u32)>,
}

impl StringLike {
    pub(crate) fn character_codes(&self) -> Vec<i64> {
        self.character_codes_iter().collect()
    }

    pub(crate) fn character_codes_iter(&self) -> impl Iterator<Item = i64> + '_ {
        self.text.chars().enumerate().map(|(index, ch)| {
            self.extended_chars
                .binary_search_by_key(&index, |(position, _)| *position)
                .ok()
                .map(|position| i64::from(self.extended_chars[position].1))
                .unwrap_or_else(|| string_character_code(self.multibyte, ch))
        })
    }

    pub(crate) fn byte_len(&self) -> Result<usize, LispError> {
        lisp_string_byte_len(&self.text, self.multibyte, &self.extended_chars)
    }
}

pub(crate) fn lisp_string_byte_len(
    text: &str,
    multibyte: bool,
    extended_chars: &[(usize, u32)],
) -> Result<usize, LispError> {
    if !multibyte {
        return Ok(encode_raw_text_bytes(text)?.len());
    }
    text.chars()
        .enumerate()
        .try_fold(0usize, |len, (index, ch)| {
            let code = extended_chars
                .binary_search_by_key(&index, |(position, _)| *position)
                .ok()
                .map(|position| extended_chars[position].1)
                .unwrap_or_else(|| string_character_code(true, ch) as u32);
            Ok(len + emacs_multibyte_char_len(code)?)
        })
}

/// Infallible storage census counterpart of SBYTES.  Emaxx can temporarily
/// represent an unibyte character above 255 as one Rust scalar while editing;
/// it still occupies one logical Emacs byte and must not make GC fallible.
pub(crate) fn lisp_string_storage_byte_len(
    text: &str,
    multibyte: bool,
    extended_chars: &[(usize, u32)],
) -> usize {
    if !multibyte {
        return text.chars().count();
    }
    if extended_chars.is_empty() {
        // A character takes as many bytes as its UTF-8 but for those of
        // U+E000..U+E0FF, read as raw-byte codes below: two bytes for
        // U+E080..U+E0FF, five for U+E000..U+E07F.  Their UTF-8 is three
        // bytes led by 0xEE, which leads no other character's bytes but
        // U+E100..U+EFFF's.
        let bytes = text.as_bytes();
        let mut len = bytes.len();
        for at in memchr::memchr_iter(0xEE, bytes) {
            match bytes.get(at + 1) {
                Some(0x80 | 0x81) => len += 2,
                Some(0x82 | 0x83) => len -= 1,
                _ => {}
            }
        }
        return len;
    }
    text.chars()
        .enumerate()
        .map(|(index, ch)| {
            let code = extended_chars
                .binary_search_by_key(&index, |(position, _)| *position)
                .ok()
                .map(|position| extended_chars[position].1)
                .unwrap_or_else(|| string_character_code(true, ch) as u32);
            emacs_multibyte_char_len(code).unwrap_or(1)
        })
        .sum()
}

pub(crate) fn emacs_multibyte_char_len(code: u32) -> Result<usize, LispError> {
    Ok(match code {
        0x000000..=0x00007F => 1,
        0x000080..=0x0007FF => 2,
        0x000800..=0x00FFFF => 3,
        0x010000..=0x1FFFFF => 4,
        0x200000..=0x3FFF7F => 5,
        0x3FFF80..=0x3FFFFF => 2,
        _ => return Err(LispError::Signal("Invalid character".into())),
    })
}

pub(crate) fn push_emacs_multibyte_char(output: &mut Vec<u8>, code: u32) -> Result<(), LispError> {
    match emacs_multibyte_char_len(code)? {
        1 => output.push(code as u8),
        2 if code <= 0x7FF => {
            output.push(0xC0 | (code >> 6) as u8);
            output.push(0x80 | (code & 0x3F) as u8);
        }
        2 => {
            let payload = code - 0x3F_FF80;
            output.push(0xC0 | (payload >> 6) as u8);
            output.push(0x80 | (payload & 0x3F) as u8);
        }
        3 => {
            output.push(0xE0 | (code >> 12) as u8);
            output.push(0x80 | ((code >> 6) & 0x3F) as u8);
            output.push(0x80 | (code & 0x3F) as u8);
        }
        4 => {
            output.push(0xF0 | (code >> 18) as u8);
            output.push(0x80 | ((code >> 12) & 0x3F) as u8);
            output.push(0x80 | ((code >> 6) & 0x3F) as u8);
            output.push(0x80 | (code & 0x3F) as u8);
        }
        5 => {
            output.push(0xF8);
            output.push(0x80 | ((code >> 18) & 0x0F) as u8);
            output.push(0x80 | ((code >> 12) & 0x3F) as u8);
            output.push(0x80 | ((code >> 6) & 0x3F) as u8);
            output.push(0x80 | (code & 0x3F) as u8);
        }
        _ => unreachable!("validated Emacs multibyte length"),
    }
    Ok(())
}

pub(crate) fn string_character_code(multibyte: bool, ch: char) -> i64 {
    if let Some(byte) = raw_byte_from_regex_char(ch) {
        if multibyte {
            RAW_BYTE8_BASE as i64 + i64::from(byte)
        } else {
            i64::from(byte)
        }
    } else {
        ch as i64
    }
}

/// The character codes of the current buffer's text [FROM, TO), as
/// FETCH_CHAR reads them (bytes in a unibyte buffer).
pub(crate) fn buffer_region_codes(interp: &Interpreter, from: usize, to: usize) -> Vec<u32> {
    let buffer = interp.buffer.borrow();
    StringLike {
        text: buffer.buffer_substring(from, to).unwrap_or_default(),
        props: None,
        multibyte: buffer.is_multibyte(),
        extended_chars: buffer.substring_extended_chars(from, to),
    }
    .character_codes_iter()
    .map(|code| code as u32)
    .collect()
}

/// The character codes of the current buffer's text [FROM, TO) past any
/// narrowing, as fetch_char_advance reads them.
pub(crate) fn buffer_text_codes(interp: &Interpreter, from: usize, to: usize) -> Vec<u32> {
    let buffer = interp.buffer.borrow();
    StringLike {
        text: buffer.text_between(from, to),
        props: None,
        multibyte: buffer.is_multibyte(),
        extended_chars: buffer.substring_extended_chars(from, to),
    }
    .character_codes_iter()
    .map(|code| code as u32)
    .collect()
}

/// A text view and side table holding CODES, multibyte or (each code a
/// byte) unibyte.
pub(crate) fn text_from_codes(codes: &[u32], multibyte: bool) -> (String, Vec<(usize, u32)>) {
    let mut text = String::with_capacity(codes.len());
    let mut extended = Vec::new();
    for (index, &code) in codes.iter().enumerate() {
        if multibyte {
            push_character_code(&mut text, &mut extended, index, code);
        } else if code < 0x80 {
            text.push(char::from(code as u8));
        } else {
            text.push(raw_byte_regex_char(code as u8));
        }
    }
    (text, extended)
}

/// alloc.c make_specified_string with NCHARS -1: the internal BYTES as a
/// string of multibyteness MULTIBYTE, its characters counted from them.
pub(crate) fn make_specified_string(
    bytes: Vec<u8>,
    multibyte: bool,
) -> Result<Value, crate::lisp::types::string_data::StringError> {
    let characters = if multibyte {
        let mut offset = 0;
        let mut count = 0;
        while offset < bytes.len() {
            offset +=
                crate::lisp::types::string_data::multibyte_length(&bytes[offset..], true).max(1);
            count += 1;
        }
        count
    } else {
        bytes.len()
    };
    StringObjectRef::from_storage(bytes, characters, multibyte).map(Value::StringObject)
}

/// alloc.c make_string (build_string): multibyte when BYTES hold a
/// non-ASCII character and parse_str_as_multibyte finds every byte part of
/// a valid multibyte form (eight-bit forms not counted), else unibyte.
pub(crate) fn make_string(
    bytes: Vec<u8>,
) -> Result<Value, crate::lisp::types::string_data::StringError> {
    let mut offset = 0;
    let mut characters = 0;
    let mut multibyte_bytes = 0;
    while offset < bytes.len() {
        match crate::lisp::types::string_data::multibyte_length(&bytes[offset..], false) {
            0 => {
                offset += 1;
                multibyte_bytes += 2;
            }
            length => {
                offset += length;
                multibyte_bytes += length;
            }
        }
        characters += 1;
    }
    let multibyte = characters != bytes.len() && multibyte_bytes == bytes.len();
    make_specified_string(bytes, multibyte)
}

/// Append the character CODE to a Rust text view at character INDEX, as
/// string_data's decode_bytes builds one: a raw byte as its marker, and a
/// character the view cannot carry (beyond Unicode, a surrogate, a real
/// U+E000..U+E0FF) as its placeholder with an entry in EXTENDED.
pub(crate) fn push_character_code(
    text: &mut String,
    extended: &mut Vec<(usize, u32)>,
    index: usize,
    code: u32,
) {
    if (RAW_BYTE8_BASE + 0x80..=RAW_BYTE8_BASE + 0xFF).contains(&code) {
        text.push(raw_byte_regex_char((code - RAW_BYTE8_BASE) as u8));
    } else if let Some(ch) = char::from_u32(code) {
        text.push(ch);
        if raw_byte_from_regex_char(ch).is_some() {
            extended.push((index, code));
        }
    } else {
        text.push(crate::lisp::json::INVALID_UNICODE_SENTINEL);
        extended.push((index, code));
    }
}

/// Append character CODE as a buffer holds it: in a multibyte buffer as
/// push_character_code does, in a unibyte one as the byte CHAR_TO_BYTE8
/// makes of it (a raw byte's own, else the code's low byte).
pub(crate) fn push_buffer_character(
    text: &mut String,
    extended: &mut Vec<(usize, u32)>,
    index: usize,
    code: u32,
    multibyte: bool,
) {
    if multibyte {
        push_character_code(text, extended, index, code);
    } else {
        let byte = if (RAW_BYTE8_BASE + 0x80..=RAW_BYTE8_BASE + 0xFF).contains(&code) {
            code - RAW_BYTE8_BASE
        } else {
            code & 0xFF
        };
        text.push(raw_byte_regex_char(byte as u8));
    }
}

/// insdel.c:copy_text of TEXT (EXTENDED its side table) into a unibyte
/// buffer: each non-ASCII character's low byte (`c &= 0xFF', a raw byte
/// its own), or None when every character is a byte already (unibyte text).
pub(crate) fn unibyte_buffer_copy(text: &str, extended: &[(usize, u32)]) -> Option<String> {
    if extended.is_empty()
        && text
            .chars()
            .all(|ch| ch.is_ascii() || raw_byte_from_regex_char(ch).is_some())
    {
        return None;
    }
    let mut extended = extended.iter().peekable();
    Some(
        text.chars()
            .enumerate()
            .map(|(index, ch)| {
                let code = match extended.next_if(|(position, _)| *position == index) {
                    Some(&(_, code)) => code,
                    None => string_character_code(true, ch) as u32,
                };
                raw_byte_regex_char(code as u8)
            })
            .collect(),
    )
}

pub(crate) fn string_like(value: &Value) -> Option<StringLike> {
    match value.kind() {
        Kind::StringObject(state) => {
            let state = state.borrow();
            let (text, extended_chars) = state.text_parts();
            Some(StringLike {
                text,
                props: state.props.intervals().cloned(),
                multibyte: state.is_multibyte(),
                extended_chars,
            })
        }
        // lisp.h:CHECK_STRING rejects every other object class. The reader
        // already constructs StringObjects for strings with properties;
        // ordinary vectors must never be reinterpreted from their contents.
        _ => None,
    }
}

/// The character code at INDEX of a string, read in place (Faref on a
/// string: no copy of the text).  `None' for a non-string or an index past
/// the end.
pub(crate) fn string_char_code_at_in_place(value: &Value, index: usize) -> Option<i64> {
    match value.kind() {
        Kind::StringObject(state) => state.borrow().character_at(index),
        _ => None,
    }
}

/// fns.c:Fstring_equal accepts SYMBOLP arguments and reads SYMBOL_NAME,
/// which is the original Lisp string, not the symbol's host lookup key.
/// lisp.h:SYMBOLP accepts positioned symbols only while the C flag is set.
pub(crate) fn string_comparison_object(
    interp: &Interpreter,
    value: &Value,
    env: &Env,
) -> Result<crate::lisp::types::StringObjectRef, LispError> {
    let symbol = match value.kind() {
        Kind::StringObject(string) => return Ok(string),
        Kind::Nil | Kind::T | Kind::Symbol(_) | Kind::SymbolWithPos(_) => {
            checked_symbol_identity(interp, value, env)
                .map_err(|_| LispError::WrongTypeArgument("stringp".into(), *value))?
        }
        _ => return Err(LispError::WrongTypeArgument("stringp".into(), *value)),
    };
    let Kind::StringObject(string) = symbol.lisp_name().kind() else {
        unreachable!("a symbol's name is a Lisp string")
    };
    Ok(string)
}

pub(crate) fn string_text(value: &Value) -> Result<String, LispError> {
    string_like(value)
        .map(|string| string.text)
        .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *value))
}

/// The text `string_text' would copy, read in place: F gets it while the
/// string is borrowed, so F must not run Lisp.  The stored bytes are that
/// text when they are ASCII, or valid UTF-8 in a multibyte string (the
/// internal encoding of every Unicode character); only a string holding
/// raw bytes or characters beyond Unicode is decoded into a copy.  `None'
/// for any other object.
pub(crate) fn with_string_text<R>(value: &Value, f: impl FnOnce(&str) -> R) -> Option<R> {
    let Kind::StringObject(state) = value.kind() else {
        return None;
    };
    let state = state.borrow();
    let bytes = state.bytes();
    let text = if bytes.is_ascii() {
        // SAFETY: ASCII is UTF-8.
        Some(unsafe { std::str::from_utf8_unchecked(bytes) })
    } else if state.is_multibyte() {
        std::str::from_utf8(bytes).ok()
    } else {
        None
    };
    Some(match text {
        Some(text) => f(text),
        None => f(&state.text()),
    })
}

/// fns.c:Fstring_equal's test of two strings, read in place: the same
/// number of characters in the same bytes, text properties aside.  False
/// unless both are strings.
pub(crate) fn strings_equal(left: &Value, right: &Value) -> bool {
    match (left.kind(), right.kind()) {
        (Kind::StringObject(left), Kind::StringObject(right)) => {
            left.ptr_eq(&right) || {
                // fns.c:Fstring_equal: SCHARS, SBYTES and the bytes, read
                // as its SDATA reads them: the comparison runs no Lisp,
                // collects nothing and stores into neither string.
                left.with_bytes_and_chars(|left_bytes, left_chars| {
                    right.with_bytes_and_chars(|right_bytes, right_chars| {
                        left_chars == right_chars && left_bytes == right_bytes
                    })
                })
            }
        }
        _ => false,
    }
}

/// Whether VALUE is a string `string-equal' to TEXT's multibyte string:
/// TEXT's bytes in TEXT's number of characters.
pub(crate) fn string_is_text(value: &Value, text: &str) -> bool {
    let Kind::StringObject(state) = value.kind() else {
        return false;
    };
    let state = state.borrow();
    state.bytes() == text.as_bytes() && (text.is_ascii() || state.len() == text.chars().count())
}

/// SCHARS (VALUE): a string's length in characters; `None' for any other
/// object.
pub(crate) fn string_char_count(value: &Value) -> Option<usize> {
    match value.kind() {
        Kind::StringObject(state) => Some(state.borrow().len()),
        _ => None,
    }
}

/// SSDATA (VALUE) read as a C string: a string's bytes before the first
/// NUL (empty for any other object).
pub(crate) fn sdata_c_string(value: &Value) -> Vec<u8> {
    match value.kind() {
        Kind::StringObject(state) => {
            let state = state.borrow();
            let bytes = state.bytes();
            let end = bytes
                .iter()
                .position(|&byte| byte == 0)
                .unwrap_or(bytes.len());
            bytes[..end].to_vec()
        }
        _ => Vec::new(),
    }
}

/// strcmp (SSDATA (VALUE), TEXT) == 0: whether VALUE is a string whose
/// bytes before the first NUL are TEXT.
pub(crate) fn sdata_c_string_is(value: &Value, text: &[u8]) -> bool {
    matches!(value.kind(), Kind::StringObject(_)) && sdata_c_string(value) == text
}

/// SREF (STRING, 0) == BYTE: whether VALUE is a string whose first byte
/// is BYTE.
pub(crate) fn string_starts_with_byte(value: &Value, byte: u8) -> bool {
    match value.kind() {
        Kind::StringObject(state) => state.borrow().bytes().first() == Some(&byte),
        _ => false,
    }
}

/// Whether VALUE is a multibyte string, read in place; `None' for any
/// other object.
pub(crate) fn string_is_multibyte(value: &Value) -> Option<bool> {
    match value.kind() {
        Kind::StringObject(state) => Some(state.borrow().is_multibyte()),
        _ => None,
    }
}

pub(crate) fn char_from_integer(code: i64) -> Result<char, LispError> {
    if code < 0 {
        return Err(LispError::Signal("Invalid character".into()));
    }
    if (RAW_BYTE8_BASE as i64 + 0x80..=RAW_BYTE8_BASE as i64 + 0xFF).contains(&code) {
        return Ok(raw_byte_regex_char((code - RAW_BYTE8_BASE as i64) as u8));
    }
    char::from_u32(code as u32).ok_or_else(|| LispError::Signal("Invalid character".into()))
}

/// Whether a string argument (or a symbol's name, for the comparisons
/// that accept symbols) is multibyte: fns.c compares bytes, and the same
/// non-ASCII characters have different bytes in the two representations.
pub(crate) fn string_argument_multibyte(value: &Value) -> bool {
    match value.kind() {
        Kind::StringObject(state) => state.borrow().is_multibyte(),
        Kind::Symbol(name) => !name.with_name_bytes(|name| name.is_ascii()),
        _ => false,
    }
}

/// fns.c's string_cmp: two unibyte or all-ASCII strings compare bytewise;
/// otherwise character by character, a unibyte string's characters being
/// its bytes (0 to 255) and a multibyte string's its decoded characters
/// (a raw byte among them is 0x3FFF80 and above).  Symbols compare by
/// their names.
pub(crate) fn string_order(
    interp: &Interpreter,
    left: &Value,
    right: &Value,
    env: &Env,
) -> Result<std::cmp::Ordering, LispError> {
    let left = string_comparison_object(interp, left, env)?;
    let right = string_comparison_object(interp, right, env)?;
    Ok(left.borrow().compare_contents(&right.borrow()))
}

pub(crate) fn fold_string_compare_code(code: i64, ignore_case: bool) -> i64 {
    if !ignore_case {
        return code;
    }
    let Some(codepoint) = u32::try_from(code).ok() else {
        return code;
    };
    simple_upcase_char(codepoint) as i64
}

pub(crate) fn string_compare_codes(
    value: &Value,
    start: Option<&Value>,
    end: Option<&Value>,
    ignore_case: bool,
) -> Result<Vec<i64>, LispError> {
    let string =
        string_like(value).ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *value))?;
    let codes = string_sequence_values(&string)
        .into_iter()
        .map(|value| value.as_integer())
        .collect::<Result<Vec<_>, _>>()?;
    let len = codes.len() as i64;
    let start = normalize_string_index(start, 0, len)? as usize;
    let end = normalize_string_index(end, len, len)? as usize;
    if start > end {
        return Err(LispError::Signal("Args out of range".into()));
    }
    Ok(codes[start..end]
        .iter()
        .copied()
        .map(|code| fold_string_compare_code(code, ignore_case))
        .collect())
}

// Only the non-Linux string-collate fallback compares this way; the
// GNU/Linux build collates through str_collate below.
#[cfg(not(target_os = "linux"))]
pub(crate) fn string_compare_ordering(
    left: &Value,
    right: &Value,
    ignore_case: bool,
) -> Result<Ordering, LispError> {
    Ok(
        string_compare_codes(left, None, None, ignore_case)?.cmp(&string_compare_codes(
            right,
            None,
            None,
            ignore_case,
        )?),
    )
}

pub(crate) fn compare_strings_value(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut Env,
) -> Result<Value, LispError> {
    // fns.c:Fcompare_strings checks both string types before either
    // range, then clamps only too-large positive fixnum end arguments.
    // The dispatch caller has already checked the six/seven argument arity.
    let Kind::StringObject(left) = args[0].kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), args[0]));
    };
    let Kind::StringObject(right) = args[3].kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), args[3]));
    };
    let clamp_end = |end: Value, length: usize| match end.kind() {
        Kind::Integer(index) if index > length as i64 => Value::Integer(length as i64),
        _ => end,
    };
    let left_end = clamp_end(args[2], left.borrow().len());
    let right_end = clamp_end(args[5], right.borrow().len());
    let (left_start, left_end) = {
        let state = left.borrow();
        validate_subarray(args[0], args[1], left_end, state.len())?
    };
    let (right_start, right_end) = {
        let state = right.borrow();
        validate_subarray(args[3], args[4], right_end, state.len())?
    };
    let ignore_case = args.get(6).is_some_and(Value::is_truthy);
    compare_string_ranges(
        interp,
        &args[0],
        (left_start, left_end),
        &args[3],
        (right_start, right_end),
        ignore_case,
        env,
    )
}

/// The comparison of fns.c:Fcompare_strings over character ranges of two
/// strings already validated: t when they are equal, else the 1-based
/// position of the first difference, negative when LEFT is less.
pub(crate) fn compare_string_ranges(
    interp: &mut Interpreter,
    left: &Value,
    (left_start, left_end): (usize, usize),
    right: &Value,
    (right_start, right_end): (usize, usize),
    ignore_case: bool,
    env: &mut Env,
) -> Result<Value, LispError> {
    let Kind::StringObject(left) = left.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *left));
    };
    let Kind::StringObject(right) = right.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *right));
    };
    let left_length = left_end - left_start;
    let right_length = right_end - right_start;
    let common_length = left_length.min(right_length);
    // The byte cursors, found when the scan first holds the strings.
    let mut cursors = None;
    let mut matched = 0;
    loop {
        // Both strings are held through a scan up to the first character
        // that differs; nothing in it runs Lisp.
        let (mut a, mut b) = {
            let (left, right) = (left.borrow(), right.borrow());
            let (left_byte, right_byte) = cursors.get_or_insert_with(|| {
                (
                    left.byte_offset(left_start)
                        .expect("validated string index"),
                    right
                        .byte_offset(right_start)
                        .expect("validated string index"),
                )
            });
            let mut pair = None;
            while matched < common_length {
                let a = left
                    .character_as_multibyte_advance(left_byte)
                    .expect("validated string range");
                let b = right
                    .character_as_multibyte_advance(right_byte)
                    .expect("validated string range");
                matched += 1;
                if a != b {
                    pair = Some((a, b));
                    break;
                }
            }
            match pair {
                Some(pair) => pair,
                None => break,
            }
        };
        if ignore_case {
            // GNU calls Fupcase on the promoted character only after a
            // mismatch. Use the same live buffer case tables and numeric
            // casing path, the strings released before either call.
            a = casify_value(interp, &Value::Integer(a), CaseAction::Up, env)?.as_integer()?;
            b = casify_value(interp, &Value::Integer(b), CaseAction::Up, env)?.as_integer()?;
        }
        match a.cmp(&b) {
            Ordering::Less => return Ok(Value::Integer(-(matched as i64))),
            Ordering::Greater => return Ok(Value::Integer(matched as i64)),
            Ordering::Equal => {}
        }
    }
    match left_length.cmp(&right_length) {
        Ordering::Less => Ok(Value::Integer(-((common_length + 1) as i64))),
        Ordering::Greater => Ok(Value::Integer((common_length + 1) as i64)),
        Ordering::Equal => Ok(Value::T),
    }
}

// sysdep.c str_collate exists only under __STDC_ISO_10646__ (wchar_t is
// ISO 10646 code points), which GNU/Linux defines and Darwin does not:
// on Darwin GNU itself falls back to plain string-lessp/string-equal,
// which is the non-Linux path below.
#[cfg(target_os = "linux")]
mod collate_ffi {
    // glibc locale.h: LC_CTYPE is category 0 and LC_COLLATE category 3;
    // each *_MASK is 1 << category.
    pub(super) const LC_CTYPE_MASK: libc::c_int = 1 << 0;
    pub(super) const LC_COLLATE_MASK: libc::c_int = 1 << 3;
    // glibc bits/types/wint_t.h: wint_t is unsigned int.
    pub(super) type WintT = libc::c_uint;
    unsafe extern "C" {
        pub(super) fn wcscoll_l(
            left: *const libc::wchar_t,
            right: *const libc::wchar_t,
            locale: libc::locale_t,
        ) -> libc::c_int;
        pub(super) fn towlower_l(ch: WintT, locale: libc::locale_t) -> WintT;
        pub(super) fn wcscoll(
            left: *const libc::wchar_t,
            right: *const libc::wchar_t,
        ) -> libc::c_int;
        pub(super) fn towlower(ch: WintT) -> WintT;
    }
}

/// fns.c Fstring_collate_lessp/equalp: symbol arguments (nil and t
/// included) collate by their print names.
#[cfg(target_os = "linux")]
fn collate_operand_codes(value: &Value) -> Result<Vec<i64>, LispError> {
    let named;
    let value = match value.kind() {
        Kind::Symbol(name) => {
            named = name.lisp_name();
            &named
        }
        Kind::Nil => {
            named = Value::String(SharedText::from_host_str("nil"));
            &named
        }
        Kind::T => {
            named = Value::String(SharedText::from_host_str("t"));
            &named
        }
        other => &other.value(),
    };
    string_compare_codes(value, None, None, false)
}

/// sysdep.c str_collate (GNU/Linux): widen both strings to code-point
/// arrays, lowercase them with towlower_l/towlower when IGNORE-CASE, and
/// compare with wcscoll_l in LOCALE (newlocale of LC_COLLATE|LC_CTYPE;
/// an unresolvable locale signals "Invalid locale ...") or with wcscoll
/// in the process's current locale when LOCALE is nil.
#[cfg(target_os = "linux")]
pub(crate) fn str_collate(
    left: &Value,
    right: &Value,
    locale: Option<&Value>,
    ignore_case: bool,
) -> Result<Ordering, LispError> {
    let mut left_wide: Vec<libc::wchar_t> = collate_operand_codes(left)?
        .into_iter()
        .map(|code| code as libc::wchar_t)
        .chain(std::iter::once(0))
        .collect();
    let mut right_wide: Vec<libc::wchar_t> = collate_operand_codes(right)?
        .into_iter()
        .map(|code| code as libc::wchar_t)
        .chain(std::iter::once(0))
        .collect();
    // GNU's case fold walks each wide string up to its NUL terminator.
    fn fold(codes: &mut [libc::wchar_t], lower: impl Fn(collate_ffi::WintT) -> collate_ffi::WintT) {
        for code in codes {
            if *code == 0 {
                break;
            }
            *code = lower(*code as collate_ffi::WintT) as libc::wchar_t;
        }
    }
    let result = match locale.filter(|value| !value.is_nil()) {
        Some(locale_value) => {
            let Some(_) = string_like(locale_value) else {
                // fns.c: `if (!NILP (locale)) CHECK_STRING (locale)'.
                return Err(LispError::WrongTypeArgument(
                    "stringp".into(),
                    *locale_value,
                ));
            };
            let locale_text = string_text(locale_value)?;
            // C sees the bytes up to the first NUL.
            let locale_c =
                std::ffi::CString::new(locale_text.split('\0').next().unwrap_or_default())
                    .expect("NUL split above");
            let loc = unsafe {
                libc::newlocale(
                    collate_ffi::LC_COLLATE_MASK | collate_ffi::LC_CTYPE_MASK,
                    locale_c.as_ptr(),
                    std::ptr::null_mut(),
                )
            };
            if loc.is_null() {
                let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
                let strerror = unsafe { std::ffi::CStr::from_ptr(libc::strerror(errno)) };
                return Err(LispError::Signal(format!(
                    "Invalid locale {locale_text}: {}",
                    strerror.to_string_lossy()
                )));
            }
            if ignore_case {
                fold(&mut left_wide, |code| unsafe {
                    collate_ffi::towlower_l(code, loc)
                });
                fold(&mut right_wide, |code| unsafe {
                    collate_ffi::towlower_l(code, loc)
                });
            }
            let result =
                unsafe { collate_ffi::wcscoll_l(left_wide.as_ptr(), right_wide.as_ptr(), loc) };
            unsafe { libc::freelocale(loc) };
            result
        }
        None => {
            if ignore_case {
                fold(&mut left_wide, |code| unsafe {
                    collate_ffi::towlower(code)
                });
                fold(&mut right_wide, |code| unsafe {
                    collate_ffi::towlower(code)
                });
            }
            unsafe { collate_ffi::wcscoll(left_wide.as_ptr(), right_wide.as_ptr()) }
        }
    };
    Ok(result.cmp(&0))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn validate_collation_locale(locale: Option<&Value>) -> Result<(), LispError> {
    if locale.is_some_and(|value| {
        !(value.is_nil() || matches!(value.kind(), Kind::T) || string_like(value).is_some())
    }) {
        return Err(LispError::TypeError(
            "string".into(),
            locale.expect("checked above").type_name(),
        ));
    }
    Ok(())
}

/// data.c's Faset signals `args-out-of-range' with the array and the index.
fn args_out_of_range_for_aset(target: &Value, index: i64) -> LispError {
    LispError::SignalValue(Value::list([
        Value::Symbol("args-out-of-range".into()),
        *target,
        Value::Integer(index),
    ]))
}

/// data.c:Faset on a string: CHECK_IMPURE, then INDEX, then NEWELT.
pub(crate) fn aset_string_value(
    target: &Value,
    index: i64,
    new_value: &Value,
) -> Result<Value, crate::lisp::types::string_data::StringError> {
    let Kind::StringObject(state) = target.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *target).into());
    };
    state.check_impure()?;
    let mut state = state.borrow_mut();
    let Some(index) = usize::try_from(index)
        .ok()
        .filter(|&index| index < state.len())
    else {
        drop(state);
        return Err(args_out_of_range_for_aset(target, index).into());
    };
    let code = crate::lisp::types::string_data::character_code(*new_value)?;
    if !state.store_character(index, code)? {
        drop(state);
        return Err(LispError::SignalValue(Value::list([
            Value::symbol("args-out-of-range"),
            *target,
            *new_value,
        ]))
        .into());
    }
    Ok(*target)
}

pub(crate) fn make_shared_string_value_with_multibyte(
    text: String,
    props: Option<crate::intervals::Intervals>,
    multibyte: bool,
) -> Value {
    make_shared_string_value_with_extended_chars(text, props, multibyte, Vec::new())
}

pub(crate) fn make_shared_string_value_with_extended_chars(
    text: String,
    props: Option<crate::intervals::Intervals>,
    multibyte: bool,
    extended_chars: Vec<(usize, u32)>,
) -> Value {
    Value::StringObject(StringObjectRef::from_text(
        text,
        crate::lisp::types::string_data::StringProperties::new(props),
        multibyte,
        extended_chars,
    ))
}

pub(crate) fn string_like_value_with_extended_chars(
    text: String,
    props: Option<crate::intervals::Intervals>,
    multibyte: bool,
    extended_chars: Vec<(usize, u32)>,
) -> Value {
    if extended_chars.is_empty() {
        string_like_value_with_multibyte(text, props, multibyte)
    } else {
        make_shared_string_value_with_extended_chars(text, props, multibyte, extended_chars)
    }
}

pub(crate) fn string_like_value_with_multibyte(
    text: String,
    props: Option<crate::intervals::Intervals>,
    multibyte: bool,
) -> Value {
    // GNU string-producing primitives allocate mutable Lisp string objects
    // even when the result is ASCII and has no properties yet.  Collapsing
    // that case into Emaxx's immutable host-text representation breaks
    // subsequent `aset' and text-property mutation through aliases.
    make_shared_string_value_with_multibyte(text, props, multibyte)
}

pub(crate) fn string_like_value(text: String, props: Option<crate::intervals::Intervals>) -> Value {
    let multibyte = text
        .chars()
        .any(|ch| !is_raw_byte_regex_char(ch) && (ch as u32) > 0x7F);
    string_like_value_with_multibyte(text, props, multibyte)
}

/// fns.c:Freverse of a string, which Fnreverse returns too: its characters
/// in the opposite order and none of its text properties; a string whose
/// bytes are its characters (unibyte, or multibyte ASCII) gives a unibyte
/// one, any other a multibyte one of the same bytes.
pub(crate) fn reverse_string_value(
    interp: &mut Interpreter,
    value: &Value,
) -> Result<Value, LispError> {
    let Kind::StringObject(state) = value.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), *value));
    };
    let (reversed, size, multibyte) = {
        let state = state.borrow();
        let bytes = state.bytes();
        let size = state.len();
        if size == bytes.len() {
            (
                bytes.iter().rev().copied().collect::<Vec<u8>>(),
                size,
                false,
            )
        } else {
            // Each character's bytes, read from the front, written from the
            // back.
            let mut reversed = vec![0u8; bytes.len()];
            let mut p = 0;
            let mut q = bytes.len();
            while q > 0 {
                let len =
                    crate::lisp::types::string_data::multibyte_length(&bytes[p..], true).max(1);
                q -= len;
                reversed[q..q + len].copy_from_slice(&bytes[p..p + len]);
                p += len;
            }
            (reversed, size, true)
        }
    };
    StringObjectRef::from_storage(reversed, size, multibyte)
        .map(Value::StringObject)
        .map_err(|error| string_storage_error(interp, error))
}

pub(crate) fn reverse_sequence_value(
    interp: &mut Interpreter,
    value: &Value,
) -> Result<Value, LispError> {
    if matches!(value.kind(), Kind::StringObject(_)) {
        return reverse_string_value(interp, value);
    }
    if is_bool_vector_value(value) {
        let mut bits = bool_vector_bits(value)?;
        bits.reverse();
        return Ok(make_bool_vector_value(bits));
    }
    match value.kind() {
        Kind::Vector(_) => {
            let mut items = vector_items(value)?;
            items.reverse();
            Ok(Value::vector(items))
        }
        Kind::Nil | Kind::Cons(_) => {
            let mut items = value.to_vec()?;
            items.reverse();
            Ok(Value::list(items))
        }
        _ => Err(LispError::WrongTypeArgument("sequencep".into(), *value)),
    }
}

pub(crate) fn nreverse_sequence_value(
    interp: &mut Interpreter,
    value: &Value,
) -> Result<Value, LispError> {
    if matches!(value.kind(), Kind::StringObject(_)) {
        return reverse_string_value(interp, value);
    }
    // fns.c:Fnreverse: the bits swapped in place.
    if let Kind::BoolVector(vector) = value.kind() {
        let size = vector.len();
        for index in 0..size / 2 {
            let (low, high) = (vector.get(index), vector.get(size - index - 1));
            vector.set(index, high == Some(true));
            vector.set(size - index - 1, low == Some(true));
        }
        return Ok(*value);
    }
    match value.kind() {
        Kind::Vector(_) | Kind::Cons(_) if is_vector_value(value) => {
            let mut items = vector_items(value)?;
            items.reverse();
            for (index, item) in items.into_iter().enumerate() {
                aset_vector_value(value, index, item)?;
            }
            Ok(*value)
        }
        Kind::Nil | Kind::Cons(_) => nreverse_list_cells(value),
        _ => Err(LispError::WrongTypeArgument("arrayp".into(), *value)),
    }
}

/// fns.c:Fnreverse's list case: each cdr pointed back in place (Fsetcdr),
/// a cycle found when a next cell is SEQ again, and CHECK_LIST_END
/// against SEQ, by then the reversed list's last cell.
fn nreverse_list_cells(value: &Value) -> Result<Value, LispError> {
    let seq = *value;
    let mut prev = Value::Nil;
    let mut tail = seq;
    while let Some(cell) = tail.cons_ref() {
        let next = cell.cdr.get();
        if next.word() == seq.word() {
            return Err(crate::lisp::types::circular_list(seq));
        }
        tail.set_cdr(prev)?;
        prev = tail;
        tail = next;
    }
    if !tail.is_nil() {
        return Err(LispError::WrongTypeArgument("listp".into(), seq));
    }
    Ok(prev)
}

/// textprop.c:Fobject_intervals: each interval of a string or buffer as
/// (START END PLIST), counted from 0 as traverse_intervals counts them,
/// PLIST the interval's own; nil for an object without intervals.
pub(crate) fn object_intervals_value(
    interp: &mut Interpreter,
    object: &Value,
) -> Result<Value, LispError> {
    let intervals = match object.kind() {
        Kind::StringObject(state) => state.borrow().props.intervals().cloned(),
        // A killed buffer's text has no intervals left.
        Kind::Buffer(buffer) if !buffer.is_live() => None,
        Kind::Buffer(_) => {
            let buffer_id = interp.resolve_buffer_id(object)?;
            let buffer = interp
                .get_buffer_by_id(buffer_id)
                .ok_or_else(|| LispError::Signal(format!("No buffer with id {buffer_id}")))?;
            buffer.intervals().as_deref().cloned()
        }
        _ => {
            return Err(LispError::WrongTypeArgument(
                "buffer-or-string-p".into(),
                *object,
            ));
        }
    };
    let Some(intervals) = intervals else {
        return Ok(Value::Nil);
    };
    let origin = intervals.origin();
    Ok(Value::list(intervals.iter().map(|(start, end, plist)| {
        Value::list([
            Value::Integer((start - origin) as i64),
            Value::Integer((end - origin) as i64),
            plist,
        ])
    })))
}

/// intervals.c:textget, lookup_char_property for a text property: PROP's
/// value in the interval's PLIST; else the non-nil value PROP has for the
/// last `category' symbol PLIST names; else the first non-nil value in
/// PLIST of an alternative that `char-property-alias-alist' (read as the
/// C variable, in the current buffer) gives PROP; else PROP's value in
/// `default-text-properties', which an empty plist reads too.  None
/// where every one of them is nil; Fassq's error for an alias alist that
/// is not a list.
pub(crate) fn property_from_props_with_category(
    interp: &Interpreter,
    plist: Value,
    prop: impl PropertyKey,
) -> Result<Option<Value>, LispError> {
    use crate::intervals::LookupContext as _;
    let mut variables = TextPropertyVariables::new(interp);
    let category = variables.category();
    let mut fallback = Value::Nil;
    let mut seen = crate::lisp::types::CycleGuard::new();
    let mut tail = plist;
    while let Some(cell) = tail.cons_ref() {
        let tem = cell.car.get();
        let rest = cell.cdr.get().cons_ref();
        let value = rest.as_ref().map_or(Value::Nil, |rest| rest.car.get());
        if prop.is(tem) {
            return Ok(Some(value).filter(|value| !value.is_nil()));
        }
        // A category symbol gives every property but `category': Fget of
        // the symbol object itself.
        // SYMBOLP and Fget take a symbol with position while
        // `symbols-with-pos-enabled' is set.
        let symbol = crate::lisp::types::maybe_remove_pos(value);
        if crate::lisp::types::eq(tem, category) && symbol.is_symbol() {
            fallback = interp
                .get_property_of_symbol_value(symbol, prop)
                .unwrap_or(Value::Nil);
        }
        let Some(rest) = rest else {
            break;
        };
        if seen.step(crate::lisp::types::ConsCell::identity(&cell)) {
            break;
        }
        tail = rest.cdr.get();
    }
    if !fallback.is_nil() {
        return Ok(Some(fallback));
    }
    if let Some(value) = alias_property(plist, prop, variables.aliases())? {
        return Ok(Some(value));
    }
    Ok(Some(lisp_plist_get(variables.defaults(), prop)).filter(|value| !value.is_nil()))
}

/// The variables lookup_char_property reads where a plist has no PROP,
/// each read from INTERP at its first need: `char-property-alias-alist'
/// and `default-text-properties'.  One serves a caller reading many
/// plists with no Lisp run between them, `category' found once for them.
pub(crate) struct TextPropertyVariables<'a> {
    interp: &'a Interpreter,
    category: Value,
    aliases: Option<Value>,
    defaults: Option<Value>,
}

impl<'a> TextPropertyVariables<'a> {
    pub(crate) fn new(interp: &'a Interpreter) -> Self {
        Self {
            interp,
            category: cached_symbol!("category").with(|symbol| Value::Symbol(*symbol)),
            aliases: None,
            defaults: None,
        }
    }
}

impl crate::intervals::LookupContext for TextPropertyVariables<'_> {
    fn category(&mut self) -> Value {
        self.category
    }

    fn aliases(&mut self) -> Value {
        let interp = self.interp;
        *self.aliases.get_or_insert_with(|| {
            interp
                .symbol_value_key(cached_symbol!("char-property-alias-alist"))
                .unwrap_or(Value::Nil)
        })
    }

    fn defaults(&mut self) -> Value {
        let interp = self.interp;
        *self.defaults.get_or_insert_with(|| {
            interp
                .symbol_value_key(cached_symbol!("default-text-properties"))
                .unwrap_or(Value::Nil)
        })
    }
}

/// lookup_char_property's alternatives: `Fassq' of PROP in ALIASES, which
/// signals for ALIASES not a list, then the first name of its cdr with a
/// non-nil value in PLIST.  Part of lookup_char_property in each of its
/// two callers (textget's and Foverlay_get's), as in C, where Fassq of
/// the usual empty alist costs no call.
#[inline(always)]
fn alias_property(
    plist: Value,
    prop: impl PropertyKey,
    aliases: Value,
) -> Result<Option<Value>, LispError> {
    if aliases.is_nil() {
        return Ok(None);
    }
    let entry = crate::intervals::assq_by(|car| prop.is(car), aliases)?;
    let Some(entry) = entry.cons_ref() else {
        return Ok(None);
    };
    let mut seen = crate::lisp::types::CycleGuard::new();
    let mut tail = entry.cdr.get();
    while let Kind::Cons(cell) = tail.kind() {
        let value = lisp_plist_get(plist, PropertyName::new(cell.car.get()));
        if !value.is_nil() {
            return Ok(Some(value));
        }
        if seen.step(crate::lisp::types::ConsCell::identity(&cell)) {
            break;
        }
        tail = cell.cdr.get();
    }
    Ok(None)
}

/// fns.c:plist_get of PROP in the Lisp property list PLIST.
pub(crate) fn lisp_plist_get(plist: Value, prop: impl PropertyKey) -> Value {
    if !plist.is_cons() {
        return Value::Nil;
    }
    let mut seen = crate::lisp::types::CycleGuard::new();
    let mut tail = plist;
    while let Kind::Cons(cell) = tail.kind() {
        let Kind::Cons(rest) = cell.cdr.get().kind() else {
            break;
        };
        if prop.is(cell.car.get()) {
            return rest.car.get();
        }
        if seen.step(crate::lisp::types::ConsCell::identity(&cell)) {
            break;
        }
        tail = rest.cdr.get();
    }
    Value::Nil
}

pub(crate) fn buffer_property_at_with_category(
    interp: &Interpreter,
    buffer: &crate::buffer::Buffer,
    pos: usize,
    prop: impl PropertyKey,
) -> Result<Option<Value>, LispError> {
    // Out of the accessible text, or at Z, there is no interval: the
    // empty plist's textget, `default-text-properties' alone
    // (Ftext_properties_at's nil at the end).
    let value = super::hooks_overlays::textget(interp, buffer.text_plist_at(pos), prop)?;
    Ok(Some(value).filter(|value| !value.is_nil()))
}

pub(crate) fn buffer_char_property_at(
    interp: &Interpreter,
    buffer: &crate::buffer::Buffer,
    pos: usize,
    prop: impl PropertyKey,
) -> Result<Value, LispError> {
    Ok(buffer_char_property_at_with_overlay_id(interp, buffer, pos, prop)?.0)
}

pub(crate) fn buffer_char_property_at_with_overlay_id(
    interp: &Interpreter,
    buffer: &crate::buffer::Buffer,
    pos: usize,
    prop: impl PropertyKey,
) -> Result<(Value, Option<crate::overlay::OverlayRef>), LispError> {
    if let Some((value, overlay_id)) =
        highest_priority_overlay_property_with_id(interp, buffer, pos, prop, false, None)?
    {
        return Ok((value, Some(overlay_id)));
    }
    Ok((
        buffer_property_at_with_category(interp, buffer, pos, prop)?.unwrap_or(Value::Nil),
        None,
    ))
}

/// buffer.c:Foverlay_get, intervals.c:lookup_char_property over the
/// overlay's plist without `default-text-properties': PROP's value, else
/// the non-nil PROP of its `category' symbol, else the first non-nil
/// value in the plist of an alternative `char-property-alias-alist' gives
/// PROP.  None where that is nil; Fassq's error for an alias alist that
/// is not a list.
pub(crate) fn overlay_property_with_category(
    interp: &Interpreter,
    overlay: &crate::overlay::OverlayRef,
    prop: impl PropertyKey,
) -> Result<Option<Value>, LispError> {
    let plist = overlay.plist();
    let mut fallback = Value::Nil;
    let mut seen = crate::lisp::types::CycleGuard::new();
    let mut tail = plist;
    while let Kind::Cons(cell) = tail.kind() {
        let name = cell.car.get();
        let rest = cell.cdr.get();
        let value = match rest.kind() {
            Kind::Cons(rest) => rest.car.get(),
            _ => Value::Nil,
        };
        if prop.is(name) {
            return Ok(Some(value).filter(|value| !value.is_nil()));
        }
        // A category symbol gives every property but `category': Fget of
        // the symbol object itself.
        let symbol = crate::lisp::types::maybe_remove_pos(value);
        if name.is_key(cached_symbol!("category")) && symbol.is_symbol() {
            fallback = interp
                .get_property_of_symbol_value(symbol, prop)
                .unwrap_or(Value::Nil);
        }
        let Kind::Cons(rest) = rest.kind() else {
            break;
        };
        if seen.step(crate::lisp::types::ConsCell::identity(&cell)) {
            break;
        }
        tail = rest.cdr.get();
    }
    if !fallback.is_nil() {
        return Ok(Some(fallback));
    }
    let aliases = interp
        .symbol_value_key(cached_symbol!("char-property-alias-alist"))
        .unwrap_or(Value::Nil);
    alias_property(plist, prop, aliases)
}

/// The plist of the character at POS of a string, its interval's own:
/// nil past the end or without intervals.
pub(crate) fn string_plist_at(state: &crate::lisp::types::SharedStringState, pos: usize) -> Value {
    match state.props.intervals() {
        Some(intervals) if pos < state.len() => intervals.plist(intervals.find(pos)),
        _ => Value::Nil,
    }
}

pub(crate) fn string_property_at(
    value: &Value,
    pos: usize,
    prop: impl PropertyKey,
) -> Option<Value> {
    let Kind::StringObject(state) = value.kind() else {
        return None;
    };
    let plist = string_plist_at(&state.borrow(), pos);
    let mut tail = plist;
    while let Some(cell) = tail.cons_ref() {
        let rest = cell.cdr.get().cons_ref()?;
        if prop.is(cell.car.get()) {
            return Some(rest.car.get());
        }
        tail = rest.cdr.get();
    }
    None
}

pub(crate) fn string_property_at_with_category(
    interp: &Interpreter,
    value: &Value,
    pos: usize,
    prop: impl PropertyKey,
) -> Result<Option<Value>, LispError> {
    let Kind::StringObject(state) = value.kind() else {
        return Ok(None);
    };
    // A position no interval covers has the empty plist, whose textget
    // still reads `default-text-properties'.
    let plist = string_plist_at(&state.borrow(), pos);
    let value = super::hooks_overlays::textget(interp, plist, prop)?;
    Ok(Some(value).filter(|value| !value.is_nil()))
}
