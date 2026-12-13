//! The reader's borrowed text or callable character source. Function streams
//! keep only bounded lookahead, and return it through the Lisp callback.

use super::{INVALID_UNICODE_SENTINEL, encode_raw_byte};
use crate::lisp::types::{LispError, Value};
use std::marker::PhantomData;
use std::ptr::NonNull;

/// The bytes an encoded input reads in place, held as a pointer and a
/// length: a slice the reader borrows for 'a, or a Lisp string's data,
/// which lread.c's readchar reads as it reads a string, SREF (string, i)
/// a character at a time where the string has its bytes now.  No
/// reference to a string's bytes is held across a call that can run
/// Lisp, which can store into the string (a store that widens a
/// character reallocates its data) or collect (a compaction moves it):
/// a reference to them is made for the statements between two such
/// calls, and after each the reader fetches the pointer and the length
/// again (`Reader::refresh_string').
#[derive(Clone, Copy)]
pub(super) struct InPlace<'a> {
    data: NonNull<u8>,
    len: usize,
    bytes: PhantomData<&'a [u8]>,
}

impl<'a> InPlace<'a> {
    pub(super) fn of_slice(bytes: &'a [u8]) -> Self {
        Self {
            data: NonNull::from(bytes).cast(),
            len: bytes.len(),
            bytes: PhantomData,
        }
    }

    /// The LEN bytes at DATA, a Lisp string's (its SDATA, never null).
    ///
    /// # Safety
    /// They are the string's bytes where it has them now, and they are
    /// read through this only until the reader next calls into Lisp.
    pub(super) unsafe fn of_string(data: *const u8, len: usize) -> Self {
        Self {
            // SAFETY: SDATA is not null, as the caller's contract.
            data: unsafe { NonNull::new_unchecked(data.cast_mut()) },
            len,
            bytes: PhantomData,
        }
    }

    #[inline(always)]
    pub(super) fn len(self) -> usize {
        self.len
    }

    /// The byte at AT, or None past the end.
    #[inline(always)]
    pub(super) fn get(self, at: usize) -> Option<u8> {
        if at < self.len {
            // SAFETY: AT is below LEN, and the LEN bytes are readable now
            // (`of_slice', `of_string').
            Some(unsafe { *self.data.as_ptr().add(at) })
        } else {
            None
        }
    }

    /// The bytes from FROM up to TO.
    ///
    /// # Safety
    /// The slice is not held across a call that can run Lisp (for a Lisp
    /// string's bytes; a borrowed slice's live for 'a).
    #[inline(always)]
    pub(super) unsafe fn slice(self, from: usize, to: usize) -> &'a [u8] {
        assert!(from <= to && to <= self.len, "a range within the bytes");
        // SAFETY: FROM..TO is within the LEN readable bytes; the caller
        // holds the slice no longer than they stay where they are.
        unsafe { std::slice::from_raw_parts(self.data.as_ptr().add(from), to - from) }
    }
}

/// One exclusive borrow owns calls and symbol interning. A callback may
/// evaluate Lisp, collect, redefine the stream, or change the active obarray.
/// The stream is also the read's context (the objects it builds, `#$').
pub(crate) trait ReaderStream: super::ReadContext {
    fn read_character(&mut self) -> Result<Option<i64>, LispError>;
    fn unread_character(&mut self, character: i64) -> Result<(), LispError>;
    fn intern_symbol(&mut self, name: &str, shorthand: bool) -> Result<Value, LispError>;
}

#[derive(Clone, Copy, Default)]
struct Character {
    code: i64,
    bytes: [u8; 4],
    len: usize,
}

impl Character {
    fn new(code: i64) -> Self {
        let character = if (0x3fff80..=0x3fffff).contains(&code) {
            encode_raw_byte(code as u8)
        } else {
            u32::try_from(code)
                .ok()
                .and_then(char::from_u32)
                .unwrap_or(INVALID_UNICODE_SENTINEL)
        };
        let mut bytes = [0; 4];
        let len = character.encode_utf8(&mut bytes).len();
        Self { code, bytes, len }
    }
}

pub(super) struct FunctionInput<'a> {
    pub(super) stream: &'a mut dyn ReaderStream,
    // The parser looks ahead at most two bytes beyond its current byte.
    // Four characters also leave room for its one-byte syntax rewind.
    characters: [Character; 4],
    len: usize,
    first_byte: usize,
    eof: bool,
    position: i64,
}

impl FunctionInput<'_> {
    fn peek(&mut self, mut offset: usize) -> Result<Option<u8>, LispError> {
        offset += self.first_byte;
        for character in &self.characters[..self.len] {
            if offset < character.len {
                return Ok(Some(character.bytes[offset]));
            }
            offset -= character.len;
        }
        while !self.eof {
            let Some(code) = self.stream.read_character()? else {
                self.eof = true;
                break;
            };
            let character = Character::new(code);
            assert!(self.len < self.characters.len(), "reader lookahead bound");
            self.characters[self.len] = character;
            self.len += 1;
            if offset < character.len {
                return Ok(Some(character.bytes[offset]));
            }
            offset -= character.len;
        }
        Ok(None)
    }

    fn advance(&mut self) -> Result<Option<u8>, LispError> {
        let Some(byte) = self.peek(0)? else {
            return Ok(None);
        };
        self.first_byte += 1;
        if self.first_byte == self.characters[0].len {
            self.characters.copy_within(1..self.len, 0);
            self.len -= 1;
            self.first_byte = 0;
            self.position += 1;
        }
        Ok(Some(byte))
    }

    fn retreat_ascii(&mut self, byte: u8) {
        assert_eq!(self.first_byte, 0);
        assert!(byte.is_ascii() && self.len < self.characters.len());
        self.characters.copy_within(0..self.len, 1);
        self.characters[0] = Character::new(i64::from(byte));
        self.len += 1;
        self.position -= 1;
    }

    fn unread_lookahead(&mut self) -> Result<(), LispError> {
        assert_eq!(self.first_byte, 0, "unread only whole characters");
        while self.len > 0 {
            self.len -= 1;
            self.stream
                .unread_character(self.characters[self.len].code)?;
        }
        self.eof = false;
        Ok(())
    }
}

pub(super) enum Input<'a> {
    Text(&'a [u8]),
    /// The authoritative Lisp string/blob bytes, read in place. Their
    /// encoding is Emacs's full character range, not Rust UTF-8.
    Encoded {
        bytes: InPlace<'a>,
        multibyte: bool,
        /// Bytes that need not be well formed, taken as lread.c
        /// readchar's read_multibyte takes a file's: a byte that begins no
        /// whole character is the raw byte (BYTE8_TO_CHAR).
        lenient: bool,
    },
    Function(FunctionInput<'a>),
    /// A buffer's text read in place, as lread.c's readchar reads it from
    /// the buffer: the part (before the gap, after it) holding the last
    /// byte read is kept at hand.
    Buffer(BufferInput<'a>),
}

/// The text's two parts are slices of a share of the buffer's bytes (a
/// `ScanText'), which a change of the buffer copies: they live as long as
/// the reader's borrow of the share.
pub(super) struct BufferInput<'a> {
    parts: (&'a [u8], &'a [u8]),
    chunk: &'a [u8],
    chunk_start: usize,
}

impl<'a> BufferInput<'a> {
    fn byte(&mut self, position: usize) -> Option<u8> {
        if let Some(byte) = position
            .checked_sub(self.chunk_start)
            .and_then(|offset| self.chunk.get(offset))
        {
            return Some(*byte);
        }
        let (first, second) = self.parts;
        if position >= first.len() + second.len() {
            return None;
        }
        (self.chunk, self.chunk_start) = if position < first.len() || second.is_empty() {
            (first, 0)
        } else {
            (second, first.len())
        };
        self.chunk.get(position - self.chunk_start).copied()
    }

    /// The characters bytes FROM..TO of the text begin.
    pub(super) fn chars_between(&self, from: usize, to: usize) -> usize {
        let (first, second) = self.parts;
        let split = first.len();
        crate::buffer::count_chars(&first[from.min(split)..to.min(split)])
            + crate::buffer::count_chars(&second[from.max(split) - split..to.max(split) - split])
    }
}

impl<'a> Input<'a> {
    pub(super) fn buffer(parts: (&'a [u8], &'a [u8])) -> Self {
        Self::Buffer(BufferInput {
            parts,
            chunk: &[],
            chunk_start: 0,
        })
    }

    pub(super) fn function(stream: &'a mut dyn ReaderStream) -> Self {
        Self::Function(FunctionInput {
            stream,
            characters: [Character::default(); 4],
            len: 0,
            first_byte: 0,
            eof: false,
            position: 0,
        })
    }

    pub(super) fn peek(&mut self, position: usize, offset: usize) -> Result<Option<u8>, LispError> {
        match self {
            Self::Text(bytes) => Ok(bytes.get(position + offset).copied()),
            Self::Encoded { bytes, .. } => Ok(bytes.get(position + offset)),
            Self::Function(input) => input.peek(offset),
            Self::Buffer(input) => Ok(input.byte(position + offset)),
        }
    }

    pub(super) fn advance(&mut self, position: usize) -> Result<Option<u8>, LispError> {
        match self {
            Self::Text(bytes) => Ok(bytes.get(position).copied()),
            Self::Encoded { bytes, .. } => Ok(bytes.get(position)),
            Self::Function(input) => input.advance(),
            Self::Buffer(input) => Ok(input.byte(position)),
        }
    }

    /// The position just past the next newline at or after POSITION (the
    /// end when there is none), for input read in place; None for a
    /// function stream, read a character at a time.
    pub(super) fn skip_line(&mut self, position: usize) -> Option<usize> {
        match self {
            Self::Text(bytes) => {
                let rest = bytes.get(position..)?;
                Some(memchr::memchr(b'\n', rest).map_or(bytes.len(), |at| position + at + 1))
            }
            Self::Encoded { bytes, .. } => {
                if position > bytes.len() {
                    return None;
                }
                // SAFETY: searched in this statement, which runs no Lisp.
                let rest = unsafe { bytes.slice(position, bytes.len()) };
                Some(memchr::memchr(b'\n', rest).map_or(bytes.len(), |at| position + at + 1))
            }
            Self::Buffer(input) => {
                let mut position = position;
                while input.byte(position).is_some() {
                    let offset = position - input.chunk_start;
                    if let Some(at) = memchr::memchr(b'\n', &input.chunk[offset..]) {
                        return Some(position + at + 1);
                    }
                    position = input.chunk_start + input.chunk.len();
                }
                Some(position)
            }
            Self::Function(_) => None,
        }
    }

    pub(super) fn retreat_ascii(&mut self, byte: u8) {
        if let Self::Function(input) = self {
            input.retreat_ascii(byte);
        }
    }

    pub(super) fn unread_lookahead(&mut self) -> Result<(), LispError> {
        match self {
            Self::Text(_) | Self::Encoded { .. } | Self::Buffer(_) => Ok(()),
            Self::Function(input) => input.unread_lookahead(),
        }
    }

    pub(super) fn function_code(&mut self) -> Result<Option<i64>, LispError> {
        match self {
            Self::Text(_) | Self::Encoded { .. } | Self::Buffer(_) => Ok(None),
            Self::Function(input) => Ok(input.peek(0)?.map(|_| input.characters[0].code)),
        }
    }

    pub(super) fn function_position(&self) -> Option<i64> {
        match self {
            Self::Text(_) | Self::Encoded { .. } | Self::Buffer(_) => None,
            Self::Function(input) => Some(input.position),
        }
    }

    pub(super) fn encoded_character(
        &self,
        position: usize,
    ) -> Result<Option<(u32, usize)>, LispError> {
        let Self::Encoded {
            bytes,
            multibyte,
            lenient,
        } = self
        else {
            return Ok(None);
        };
        let Some(byte) = bytes.get(position) else {
            return Ok(None);
        };
        // SAFETY: one character decoded in this statement, which runs no
        // Lisp.
        let rest = unsafe { bytes.slice(position, bytes.len()) };
        if *lenient {
            Ok(Some(read_multibyte(rest)))
        } else if *multibyte {
            crate::lisp::types::string_data::decode_character(rest).map(Some)
        } else {
            Ok(Some((u32::from(byte), 1)))
        }
    }
}

/// lread.c readchar's read_multibyte over a file's bytes: an ASCII byte,
/// the character a lead byte and its BYTES_BY_CHAR_HEAD - 1 trailing
/// codes spell, or else the lead byte as a raw byte (BYTE8_TO_CHAR), the
/// bytes after it read again.  A lead STRING_CHAR cannot decode (a
/// trailing code, or one spelling a code past MAX_CHAR) is taken as a raw
/// byte too.
fn read_multibyte(bytes: &[u8]) -> (u32, usize) {
    let lead = bytes[0];
    if lead < 0x80 {
        return (u32::from(lead), 1);
    }
    crate::lisp::types::string_data::decode_character(bytes)
        .unwrap_or((0x3F_FF00 + u32::from(lead), 1))
}
