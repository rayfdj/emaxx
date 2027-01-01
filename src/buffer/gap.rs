//! insdel.c's buffer text: the text's bytes in one allocation with a gap
//! where the last change was made.  An insertion moves the gap to its
//! position and copies the new bytes into it; a deletion widens it over
//! the deleted bytes.  The text before the gap and the text after it are
//! each whole characters, as GNU keeps the gap at a character boundary,
//! and a scan reads them as re_search_2 reads its two strings.
//!
//! A scan that must not hold the buffer (Lisp may run while it reads)
//! shares the bytes: a change while one does copies them first.

use std::ptr::NonNull;
use std::rc::Rc;

use super::BufferError;

/// buffer.h GAP_BYTES_DFL: what a growth of the gap adds beyond the
/// insertion that needed it.
const GAP_BYTES_DFL: usize = 2000;

/// buffer.c:Fget_buffer_create's BUF_GAP_SIZE of a new buffer.
const NEW_BUFFER_GAP: usize = 20;

/// buffer.h BUF_BYTES_MAX: the most bytes a buffer's text holds, min
/// (MOST_POSITIVE_FIXNUM - 1, min (SIZE_MAX, PTRDIFF_MAX)), so that
/// every position in it is a fixnum (editfns.c's XSETFASTINT of PT).
/// `make_gap_larger' keeps the text, gap included, within it.
pub(crate) const BUF_BYTES_MAX: usize = (1 << 61) - 2;

/// insdel.c:buffer_overflow's error (452-455), `error ("Maximum buffer
/// size exceeded")': what make_gap_larger's test answers, and so a
/// growth of a text (`make_gap_in', `insert_with', `insert',
/// `GapText::from_str'), which callers that speak `BufferError' take as
/// `BufferError::Overflow'.  enlarge_buffer_text's memory_full is
/// `try_make_gap''s `BufferError::MemoryFull'; `make_gap_in''s vector
/// aborts on a failed allocation instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferOverflow;

impl From<BufferOverflow> for BufferError {
    fn from(_: BufferOverflow) -> Self {
        BufferError::Overflow
    }
}

/// insdel.c:make_gap_larger's test and size (458-474) for a text of
/// CURRENT_SIZE bytes, Z_BYTE - BEG_BYTE + GAP_SIZE, whose gap must grow
/// by NBYTES_ADDED: buffer_overflow's error when BUF_BYTES_MAX -
/// CURRENT_SIZE < NBYTES_ADDED, else the bytes the gap grows by,
/// NBYTES_ADDED and GAP_BYTES_DFL more as far as BUF_BYTES_MAX.
/// `make_gap_in', `try_make_gap' and `GapText::from_str' size every
/// growth of a text by it.
#[inline]
fn make_gap_larger(current_size: usize, nbytes_added: usize) -> Result<usize, BufferOverflow> {
    let room = BUF_BYTES_MAX - current_size;
    if room < nbytes_added {
        return Err(BufferOverflow);
    }
    Ok((nbytes_added + GAP_BYTES_DFL).min(room))
}

/// A buffer's text, buffer.h's struct buffer_text's beg, gpt, z,
/// gpt_byte, z_byte and gap_size: the bytes before the gap, the gap and
/// the bytes after it in one allocation, which a scan shares (GNU's
/// `inhibit_shrinking' keeps its own from moving), and the positions,
/// counted from BEG, of the gap and the end.
///
/// The text owns its bytes through the Rc.  A reader that must not hold
/// the text (a matcher, whose quit checks run Lisp) takes them as raw
/// parts made from the allocation's own pointer (`raw_parts'), as GNU's
/// search.c takes BEGV_ADDR and GAP_END_ADDR: no lifetime ties them to
/// anything, and every read through them is the reader's own unsafe one,
/// made while a share of the bytes keeps them or while nothing runs that
/// could change them.
#[derive(Clone, Copy, Default)]
pub struct GapText<B = Rc<Vec<u8>>> {
    /// BEG_ADDR's bytes, the gap included.
    beg: B,
    /// GPT - BEG: the characters before the gap.
    gpt: usize,
    /// GPT_BYTE - BEG_BYTE: where the gap starts.
    gpt_byte: usize,
    /// Z - BEG.
    z: usize,
    /// Z_BYTE - BEG_BYTE.
    z_byte: usize,
    /// GAP_SIZE.
    gap_size: usize,
}

/// Where a gap text's bytes are: its own allocation.
pub trait GapBytes {
    fn gap_bytes(&self) -> &[u8];
}

impl GapBytes for Rc<Vec<u8>> {
    #[inline(always)]
    fn gap_bytes(&self) -> &[u8] {
        self
    }
}

/// The byte offsets of a text's newlines, kept until the text changes.
/// Scans count the bytes they read; once they have read as many as the
/// text holds, one more pass records every newline and later questions
/// about lines are answered from the record.  A text that changes
/// between each question never has one made.
#[derive(Clone, Default)]
pub(crate) struct NewlineIndex {
    scanned: std::cell::Cell<usize>,
    offsets: std::cell::OnceCell<Rc<[u32]>>,
}

impl NewlineIndex {
    /// The byte offsets of TEXT's newlines when they are recorded,
    /// recording them first once the scans since the last change have
    /// read as many bytes as the text holds; None while scanning is the
    /// cheaper answer.
    pub(crate) fn offsets(&self, text: &GapText) -> Option<&[u32]> {
        if let Some(offsets) = self.offsets.get() {
            return Some(offsets);
        }
        let len = text.len();
        if self.scanned.get() < len || u32::try_from(len).is_err() {
            return None;
        }
        let (first, second) = text.halves();
        let offsets = memchr::memchr_iter(b'\n', first.as_bytes())
            .chain(memchr::memchr_iter(b'\n', second.as_bytes()).map(|at| at + first.len()))
            .map(|at| at as u32)
            .collect();
        Some(self.offsets.get_or_init(|| offsets))
    }

    /// Count BYTES read by a scan for newlines toward recording them.
    #[inline]
    pub(crate) fn note_scan(&self, bytes: usize) {
        let scanned = &self.scanned;
        scanned.set(scanned.get().saturating_add(bytes));
    }
}

/// The characters of TEXT.
#[inline]
pub(crate) fn count_chars(text: &[u8]) -> usize {
    // SAFETY: only the counts of the bytes are read; str_indices counts
    // the bytes that do not continue a character, which a slice of whole
    // characters has one of each.
    ropey::str_utils::byte_to_char_idx(unsafe { std::str::from_utf8_unchecked(text) }, text.len())
}

/// The byte offset of the character N characters into TEXT (its length
/// when it has fewer).
#[inline]
pub(crate) fn forward_bytes(text: &[u8], n: usize) -> usize {
    // SAFETY: as `count_chars'.
    ropey::str_utils::char_to_byte_idx(unsafe { std::str::from_utf8_unchecked(text) }, n)
}

/// The byte offset of the character N characters before offset AT of
/// TEXT, AT a character's start.
#[inline]
pub(crate) fn backward_bytes(text: &[u8], mut at: usize, n: usize) -> usize {
    for _ in 0..n {
        at -= 1;
        while text[at] & 0xC0 == 0x80 {
            at -= 1;
        }
    }
    at
}

impl GapText {
    /// A new buffer's text (Fget_buffer_create's 20-byte gap) with TEXT
    /// inserted as insert_1_both inserts it: its make_gap sized by
    /// `make_gap_larger', or buffer_overflow's error past BUF_BYTES_MAX,
    /// and the gap after it as make_gap_larger leaves it.  The bytes are
    /// made once, TEXT copied and only the gap zeroed: GNU's
    /// enlarge_buffer_text (xrealloc) and copy_text write TEXT's bytes
    /// once.
    pub(crate) fn from_str(text: &str) -> Result<Self, BufferOverflow> {
        let len = text.len();
        // insert_1_both's `if (GAP_SIZE < nbytes) make_gap (nbytes - GAP_SIZE)'
        // (insdel.c 902-903) in the new text, Z_BYTE 0 and GAP_SIZE 20.
        let allocated = if len <= NEW_BUFFER_GAP {
            NEW_BUFFER_GAP
        } else {
            NEW_BUFFER_GAP + make_gap_larger(NEW_BUFFER_GAP, len - NEW_BUFFER_GAP)?
        };
        let mut bytes = Vec::with_capacity(allocated);
        bytes.extend_from_slice(text.as_bytes());
        bytes.resize(allocated, 0);
        let chars = count_chars(text.as_bytes());
        Ok(GapText {
            beg: Rc::new(bytes),
            gpt: chars,
            gpt_byte: len,
            z: chars,
            z_byte: len,
            gap_size: allocated - len,
        })
    }

    /// Where the text's bytes are and how they lie (see `GapLayout').
    #[inline]
    pub(crate) fn layout(&self) -> GapLayout {
        GapLayout {
            bytes: Vec::as_ptr(&self.beg),
            allocated: self.beg.len(),
            gpt_byte: self.gpt_byte,
            gap_size: self.gap_size,
            z_byte: self.z_byte,
        }
    }

    /// Whether OTHER shares this text's allocation: a change of either
    /// since the share was taken would have copied it.
    pub(crate) fn shares_bytes_with(&self, other: &GapText) -> bool {
        Rc::ptr_eq(&self.beg, &other.beg)
    }

    /// The bytes START..END of the text as looking_at_1 takes BEGV_ADDR,
    /// GPT_BYTE and GAP_END_ADDR: the part before the gap and the part
    /// after it, either empty when the range lies on one side of the gap.
    /// They are raw parts made from the allocation's own pointer
    /// (`Vec::as_ptr', no slice made on the way: a later write through the
    /// text's own path leaves them valid), tied to no lifetime: a reader
    /// that must not hold the text (a matcher, whose quit checks run Lisp)
    /// keeps them, and each of its reads is its own unsafe one, made while
    /// a share of the bytes (a clone of the text) keeps them or while
    /// nothing runs that could change the text.
    ///
    /// ```
    /// fn first(text: &emaxx::lisp::ScanText) -> u8 {
    ///     let (before, _) = text.raw_parts(0, 1);
    ///     // SAFETY: TEXT, borrowed, does not change while this reads.
    ///     unsafe { before.as_ref()[0] }
    /// }
    /// ```
    ///
    /// A read through them is unsafe:
    ///
    /// ```compile_fail,E0133
    /// fn first(text: &emaxx::lisp::ScanText) -> u8 {
    ///     let (before, _) = text.raw_parts(0, 1);
    ///     before.as_ref()[0]
    /// }
    /// ```
    #[inline(always)]
    pub fn raw_parts(&self, start: usize, end: usize) -> RawParts {
        Self::raw_parts_in(&self.beg, (self.gpt_byte, self.gap_size), start, end)
    }

    /// `raw_parts' of START..END as EARLIER, a layout this text's bytes
    /// had, laid them out: the bytes at the same offsets of the
    /// allocation, which GNU's pointers into it read after a change made
    /// in place.  None when the allocation is not as long as EARLIER's
    /// (the gap grew: enlarge_buffer_text's reallocation).
    pub(crate) fn raw_parts_as(
        &self,
        earlier: GapLayout,
        start: usize,
        end: usize,
    ) -> Option<RawParts> {
        (self.beg.len() == earlier.allocated).then(|| {
            Self::raw_parts_in(&self.beg, (earlier.gpt_byte, earlier.gap_size), start, end)
        })
    }

    /// `raw_parts' of BYTES, the gap at GPT_BYTE of GAP_SIZE bytes.
    #[inline(always)]
    fn raw_parts_in(
        bytes: &Vec<u8>,
        (gpt_byte, gap_size): (usize, usize),
        start: usize,
        end: usize,
    ) -> RawParts {
        let ((first, first_len), (second, second_len)) = if end <= gpt_byte {
            ((start, end - start), (0, 0))
        } else if start >= gpt_byte {
            ((0, 0), (start + gap_size, end - start))
        } else {
            (
                (start, gpt_byte - start),
                (gpt_byte + gap_size, end - gpt_byte),
            )
        };
        assert!(
            start <= end && first + first_len <= bytes.len() && second + second_len <= bytes.len(),
            "a range within the text"
        );
        let base = Vec::as_ptr(bytes).cast_mut();
        // SAFETY: each run lies within the allocation (asserted), whose
        // pointer is not null.
        unsafe {
            (
                NonNull::slice_from_raw_parts(NonNull::new_unchecked(base.add(first)), first_len),
                NonNull::slice_from_raw_parts(NonNull::new_unchecked(base.add(second)), second_len),
            )
        }
    }
}

/// A text's bytes before the gap and after it as raw parts
/// (`GapText::raw_parts'), a pointer and a length each.
pub type RawParts = (NonNull<[u8]>, NonNull<[u8]>);

/// Where a text's bytes are and how they lie (`GapText::layout'): the
/// allocation's address and length and the gap's and the end's offsets,
/// which any change of the text that moves or copies its bytes changes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct GapLayout {
    bytes: *const u8,
    allocated: usize,
    gpt_byte: usize,
    gap_size: usize,
    z_byte: usize,
}

impl<B: GapBytes> GapText<B> {
    /// Z_BYTE - BEG_BYTE.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.z_byte
    }

    /// Z - BEG.
    #[inline]
    pub(crate) fn chars(&self) -> usize {
        self.z
    }

    /// Whether each character is one byte (Z == Z_BYTE).
    #[inline]
    pub(crate) fn is_ascii(&self) -> bool {
        self.z == self.z_byte
    }

    /// GPT_BYTE - BEG_BYTE.
    #[inline]
    pub(crate) fn gap_byte(&self) -> usize {
        self.gpt_byte
    }

    /// GPT - BEG.
    #[inline]
    pub(crate) fn gap_char(&self) -> usize {
        self.gpt
    }

    /// GAP_SIZE.
    #[inline]
    pub(crate) fn gap_size(&self) -> usize {
        self.gap_size
    }

    /// GAP_END_ADDR's offset: where the text after the gap starts.
    #[inline]
    fn gap_end(&self) -> usize {
        self.gpt_byte + self.gap_size
    }

    /// The text before the gap and the text after it.  A scan apart from
    /// the buffer reads them from a share of its bytes (`Buffer::
    /// scan_text'), which a change of the buffer's text copies first; they
    /// live no longer than the share:
    ///
    /// ```
    /// fn length(text: emaxx::lisp::ScanText) -> usize {
    ///     let (before, after) = text.halves();
    ///     before.len() + after.len()
    /// }
    /// ```
    ///
    /// ```compile_fail,E0505
    /// fn length(text: emaxx::lisp::ScanText) -> usize {
    ///     let (before, _) = text.halves();
    ///     drop(text);
    ///     before.len()
    /// }
    /// ```
    #[inline]
    pub fn halves(&self) -> (&str, &str) {
        let bytes = self.beg.gap_bytes();
        // SAFETY: each half holds whole characters of the valid UTF-8 the
        // text was made and changed with: the gap only ever stands at a
        // character boundary.
        unsafe {
            (
                std::str::from_utf8_unchecked(&bytes[..self.gpt_byte]),
                std::str::from_utf8_unchecked(&bytes[self.gap_end()..]),
            )
        }
    }

    /// The byte at AT.
    #[inline]
    pub(crate) fn byte(&self, at: usize) -> u8 {
        let bytes = self.beg.gap_bytes();
        if at < self.gpt_byte {
            bytes[at]
        } else {
            bytes[at + self.gap_size]
        }
    }

    /// The half holding byte AT, with the byte and character offsets of
    /// its start; for AT at the end, the half the end is in.
    #[inline]
    pub(crate) fn chunk_at_byte(&self, at: usize) -> (&str, usize, usize) {
        let (before, after) = self.halves();
        if at < before.len() || after.is_empty() {
            (before, 0, 0)
        } else {
            (after, before.len(), self.gpt)
        }
    }

    /// The half holding character INDEX, as `chunk_at_byte'.
    #[inline]
    pub(crate) fn chunk_at_char(&self, index: usize) -> (&str, usize, usize) {
        let (before, after) = self.halves();
        if index < self.gpt || after.is_empty() {
            (before, 0, 0)
        } else {
            (after, before.len(), self.gpt)
        }
    }

    /// The bytes of byte RANGE before the gap and after it.  The range's
    /// ends are character boundaries.
    #[inline]
    pub(crate) fn range_parts(&self, range: std::ops::Range<usize>) -> (&[u8], &[u8]) {
        let bytes = self.beg.gap_bytes();
        let split = self.gpt_byte;
        let gap_end = self.gap_end();
        let first = &bytes[range.start.min(split)..range.end.min(split)];
        let second = &bytes
            [gap_end + (range.start.max(split) - split)..gap_end + (range.end.max(split) - split)];
        (first, second)
    }
    /// `range_parts' as text.
    #[inline]
    pub(crate) fn range_halves(&self, range: std::ops::Range<usize>) -> (&str, &str) {
        debug_assert!(self.is_boundary(range.start) && self.is_boundary(range.end));
        let (first, second) = self.range_parts(range);
        // SAFETY: the range's ends and the gap are character boundaries of
        // the text's valid UTF-8.
        unsafe {
            (
                std::str::from_utf8_unchecked(first),
                std::str::from_utf8_unchecked(second),
            )
        }
    }

    /// Whether byte AT starts a character or ends the text.
    fn is_boundary(&self, at: usize) -> bool {
        at >= self.len() || self.byte(at) & 0xC0 != 0x80
    }

    /// The text of byte RANGE.
    pub(crate) fn string(&self, range: std::ops::Range<usize>) -> String {
        let (first, second) = self.range_halves(range);
        let mut text = String::with_capacity(first.len() + second.len());
        text.push_str(first);
        text.push_str(second);
        text
    }

    /// The characters of byte RANGE.
    pub(crate) fn chars_in(&self, range: std::ops::Range<usize>) -> usize {
        if self.is_ascii() {
            return range.len();
        }
        let (first, second) = self.range_halves(range);
        count_chars(first.as_bytes()) + count_chars(second.as_bytes())
    }

    /// The known positions conversions count from: the text's start, the
    /// gap and the end (marker.c's BEG, GPT and Z).
    #[inline]
    fn known(&self) -> [(usize, usize); 3] {
        [(0, 0), (self.gpt, self.gpt_byte), (self.z, self.z_byte)]
    }

    /// buf_charpos_to_bytepos: the byte offset of char INDEX, counted from
    /// the nearest of the known positions and the pairs of MORE.
    pub(crate) fn char_to_byte_near(
        &self,
        index: usize,
        more: impl Iterator<Item = (usize, usize)>,
    ) -> usize {
        self.char_to_byte_counting(index, more).0
    }

    /// `char_to_byte_near', and how many characters it counted: as
    /// buf_charpos_to_bytepos CONSIDERs each known position, the nearest
    /// below INDEX and above it bracket it, and when the text between them
    /// is all one-byte characters (as many bytes as characters) the
    /// offset is interpolated; else it is counted from the nearer.
    pub(crate) fn char_to_byte_counting(
        &self,
        index: usize,
        more: impl Iterator<Item = (usize, usize)>,
    ) -> (usize, usize) {
        if self.is_ascii() {
            return (index, 0);
        }
        let mut below = (0, 0);
        let mut above = (self.z, self.z_byte);
        for (char, byte) in self.known().into_iter().chain(more) {
            if char == index {
                return (byte, 0);
            } else if char > index {
                if char < above.0 {
                    above = (char, byte);
                }
            } else if char > below.0 {
                below = (char, byte);
            }
        }
        if above.0 - below.0 == above.1 - below.1 {
            return (below.1 + (index - below.0), 0);
        }
        let from = if index - below.0 < above.0 - index {
            below
        } else {
            above
        };
        (self.char_to_byte_from(from, index), index.abs_diff(from.0))
    }

    /// `char_to_byte_near' with the known positions alone.
    #[inline]
    pub(crate) fn char_to_byte(&self, index: usize) -> usize {
        self.char_to_byte_near(index, std::iter::empty())
    }

    /// The byte offset of char INDEX, counted from FROM, a known pair of
    /// a character and its byte offset.
    fn char_to_byte_from(&self, (mut from, mut from_byte): (usize, usize), index: usize) -> usize {
        let (gpt, gpt_byte) = (self.gpt, self.gpt_byte);
        let (before, after) = self.halves();
        let (before, after) = (before.as_bytes(), after.as_bytes());
        if index >= from {
            if from_byte < gpt_byte {
                if index - from <= gpt - from {
                    return from_byte + forward_bytes(&before[from_byte..], index - from);
                }
                (from, from_byte) = (gpt, gpt_byte);
            }
            let at = from_byte - gpt_byte;
            from_byte + forward_bytes(&after[at..], index - from)
        } else {
            if from_byte > gpt_byte {
                if index >= gpt {
                    let at = from_byte - gpt_byte;
                    return gpt_byte + backward_bytes(after, at, from - index);
                }
                (from, from_byte) = (gpt, gpt_byte);
            }
            backward_bytes(before, from_byte, from - index)
        }
    }

    /// buf_bytepos_to_charpos: the character byte offset BYTE starts or
    /// lies in, counted from the nearest of the known positions and the
    /// pairs of MORE.
    pub(crate) fn byte_to_char_near(
        &self,
        byte: usize,
        more: impl Iterator<Item = (usize, usize)>,
    ) -> usize {
        self.byte_to_char_counting(byte, more).0
    }

    /// `byte_to_char_near', and how many bytes it counted, bracketing BYTE
    /// as `char_to_byte_counting' brackets a character.
    pub(crate) fn byte_to_char_counting(
        &self,
        byte: usize,
        more: impl Iterator<Item = (usize, usize)>,
    ) -> (usize, usize) {
        if self.is_ascii() {
            return (byte, 0);
        }
        let mut below = (0, 0);
        let mut above = (self.z, self.z_byte);
        for (char, at) in self.known().into_iter().chain(more) {
            if at == byte {
                return (char, 0);
            } else if at > byte {
                if at < above.1 {
                    above = (char, at);
                }
            } else if at > below.1 {
                below = (char, at);
            }
        }
        if above.0 - below.0 == above.1 - below.1 {
            return (below.0 + (byte - below.1), 0);
        }
        let (from, from_byte) = if byte - below.1 < above.1 - byte {
            below
        } else {
            above
        };
        let char = if byte >= from_byte {
            from + self.chars_in(from_byte..byte)
        } else {
            from - self.chars_in(byte..from_byte)
        };
        (char, byte.abs_diff(from_byte))
    }

    /// `byte_to_char_near' with the known positions alone.
    #[inline]
    pub(crate) fn byte_to_char(&self, byte: usize) -> usize {
        self.byte_to_char_near(byte, std::iter::empty())
    }
}

impl GapText {
    /// The bytes, for a change: copied first while a scan shares them.
    #[inline]
    fn bytes_mut(&mut self) -> &mut Vec<u8> {
        Rc::make_mut(&mut self.beg)
    }

    /// gap_left and gap_right: the gap of GAP_SIZE bytes at GPT_BYTE, the
    /// character GPT, of the text's own BYTES (`bytes_mut') moved to byte
    /// AT, the character AT_CHAR.
    #[inline]
    fn move_gap_in(
        bytes: &mut [u8],
        (gpt, gpt_byte): (&mut usize, &mut usize),
        gap_size: usize,
        (at, at_char): (usize, usize),
    ) {
        let gap_end = *gpt_byte + gap_size;
        if at < *gpt_byte {
            bytes.copy_within(at..*gpt_byte, gap_end - (*gpt_byte - at));
        } else if at > *gpt_byte {
            bytes.copy_within(gap_end..gap_end + (at - *gpt_byte), *gpt_byte);
        }
        *gpt_byte = at;
        *gpt = at_char;
    }

    /// make_gap_larger for a gap of NEEDED bytes: its test, then
    /// enlarge_buffer_text's room reserved, or, when xrealloc would fail,
    /// the text's new size, which memory_full receives
    /// (`BufferError::MemoryFull').  make_gap's floor of (Z - BEG) / 64
    /// (insdel.c 589) is not taken: make_gap_larger is given what is
    /// needed, so the test is on that alone.
    fn try_make_gap(&mut self, needed: usize) -> Result<(), BufferError> {
        if self.gap_size >= needed {
            return Ok(());
        }
        let added = make_gap_larger(self.beg.len(), needed - self.gap_size)?;
        let new_nbytes = self
            .beg
            .len()
            .checked_add(added)
            .and_then(|bytes| bytes.checked_add(1))
            .ok_or(BufferError::MemoryFull(usize::MAX))?;
        self.bytes_mut()
            .try_reserve(added)
            .map_err(|_| BufferError::MemoryFull(new_nbytes))
    }

    /// make_gap_larger: the gap of GAP_SIZE bytes at GPT_BYTE of the
    /// text's own BYTES made at least NEEDED bytes, grown by what the
    /// insertion needs and GAP_BYTES_DFL (the vector's own growth keeps
    /// the reallocations few, as GNU leaves them to realloc), or
    /// buffer_overflow's error, the text unchanged, past BUF_BYTES_MAX.
    /// make_gap's floor of (Z - BEG) / 64 (insdel.c 589) is not taken:
    /// make_gap_larger is given what the insertion needs, so the test is
    /// on that alone.
    #[inline]
    fn make_gap_in(
        bytes: &mut Vec<u8>,
        gpt_byte: usize,
        gap_size: &mut usize,
        needed: usize,
    ) -> Result<(), BufferOverflow> {
        if *gap_size >= needed {
            return Ok(());
        }
        let added = make_gap_larger(bytes.len(), needed - *gap_size)?;
        let gap_end = gpt_byte + *gap_size;
        if bytes.is_empty() && bytes.capacity() < added {
            // A fresh allocation, which reads as zeros without being
            // filled.
            *bytes = vec![0; added];
            *gap_size = added;
            return Ok(());
        }
        let after = bytes.len() - gap_end;
        bytes.resize(bytes.len() + added, 0);
        // The text after the gap moves to the end of the larger space.
        bytes.copy_within(gap_end..gap_end + after, gap_end + added);
        *gap_size += added;
        Ok(())
    }

    /// insert_1_both's make_gap for an insertion of NEEDED bytes, without
    /// aborting: buffer_overflow's error past BUF_BYTES_MAX, or
    /// `BufferError::MemoryFull' with the text's new size when the room
    /// cannot be had, as enlarge_buffer_text hands it to memory_full.
    pub(crate) fn try_reserve_gap(&mut self, needed: usize) -> Result<(), BufferError> {
        self.try_make_gap(needed)
    }

    /// insert_1_both's move of the gap and copy: TEXT, of CHARS
    /// characters, inserted at byte AT, the character AT_CHAR.
    pub(crate) fn insert(
        &mut self,
        at: usize,
        at_char: usize,
        text: &str,
        chars: usize,
    ) -> Result<(), BufferOverflow> {
        self.insert_with(at, at_char, text.len(), chars, |gap| {
            gap.copy_from_slice(text.as_bytes())
        })
    }

    /// `insert' of LEN bytes of CHARS characters that WRITE puts in the
    /// gap, given that much of it.
    pub(crate) fn insert_with(
        &mut self,
        at: usize,
        at_char: usize,
        len: usize,
        chars: usize,
        write: impl FnOnce(&mut [u8]),
    ) -> Result<(), BufferOverflow> {
        if len == 0 {
            return Ok(());
        }
        debug_assert!(at <= self.len() && at_char <= self.chars());
        // The bytes taken once for the move, the growth and the copy.
        let GapText {
            beg,
            gpt,
            gpt_byte,
            z,
            z_byte,
            gap_size,
        } = self;
        let bytes = Rc::make_mut(beg);
        Self::move_gap_in(bytes, (gpt, gpt_byte), *gap_size, (at, at_char));
        // insert_1_both's `if (GAP_SIZE < nbytes) make_gap (nbytes - GAP_SIZE)'
        // (insdel.c 902-903): the call only when the gap must grow.
        if *gap_size < len {
            Self::make_gap_in(bytes, *gpt_byte, gap_size, len)?;
        }
        write(&mut bytes[*gpt_byte..*gpt_byte + len]);
        *gpt_byte += len;
        *gap_size -= len;
        *gpt += chars;
        *z += chars;
        *z_byte += len;
        Ok(())
    }

    /// del_range_2's widening of the gap over byte RANGE, the characters
    /// CHARS: the gap moved next to the range or inside it, then over it.
    /// The bytes stay where they are: a scan sharing them reads its own
    /// gap.
    pub(crate) fn delete(&mut self, range: std::ops::Range<usize>, chars: std::ops::Range<usize>) {
        if range.is_empty() {
            return;
        }
        debug_assert!(range.end <= self.len() && chars.end <= self.chars());
        let to = if self.gpt_byte < range.start {
            Some((range.start, chars.start))
        } else if self.gpt_byte > range.end {
            Some((range.end, chars.end))
        } else {
            None
        };
        if let Some(to) = to {
            let bytes = Rc::make_mut(&mut self.beg);
            Self::move_gap_in(
                bytes,
                (&mut self.gpt, &mut self.gpt_byte),
                self.gap_size,
                to,
            );
        }
        self.gap_size += range.len();
        self.gpt_byte = range.start;
        self.gpt = chars.start;
        self.z -= chars.len();
        self.z_byte -= range.len();
    }

    /// Whether a scan shares the bytes.
    #[cfg(test)]
    fn shared(&self) -> bool {
        Rc::strong_count(&self.beg) > 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(gap: &GapText) -> String {
        gap.string(0..gap.len())
    }

    #[test]
    fn insertions_and_deletions_keep_the_text_around_the_gap() {
        let mut gap = GapText::from_str("hello world").expect("within BUF_BYTES_MAX");
        gap.insert(5, 5, ",", 1).expect("within BUF_BYTES_MAX");
        assert_eq!(text(&gap), "hello, world");
        assert_eq!((gap.gap_byte(), gap.gap_char()), (6, 6));
        gap.insert(0, 0, "\u{e9}", 1).expect("within BUF_BYTES_MAX");
        assert_eq!(text(&gap), "\u{e9}hello, world");
        assert_eq!((gap.len(), gap.chars()), (14, 13));
        gap.delete(2..4, 1..3);
        assert_eq!(text(&gap), "\u{e9}llo, world");
        gap.delete(9..12, 8..11);
        assert_eq!(text(&gap), "\u{e9}llo, wo");
        let end = gap.len();
        gap.insert(end, gap.chars(), "!", 1)
            .expect("within BUF_BYTES_MAX");
        assert_eq!(text(&gap), "\u{e9}llo, wo!");
        let (before, after) = gap.halves();
        assert_eq!(format!("{before}{after}"), "\u{e9}llo, wo!");
        assert_eq!(gap.byte(0), 0xC3);
        assert_eq!(gap.byte(gap.len() - 1), b'!');
        assert_eq!(gap.range_halves(2..4), ("ll", ""));
    }

    #[test]
    fn conversions_count_across_the_gap_from_the_nearest_known_position() {
        let source = "a\u{e9}b\u{4e2d}c\u{1f600}d";
        for split in 0..=7 {
            let mut gap = GapText::from_str(source).expect("within BUF_BYTES_MAX");
            // A deletion and reinsertion that leave the gap after the
            // SPLITth character.
            let byte = source
                .char_indices()
                .nth(split)
                .map_or(source.len(), |(b, _)| b);
            let next = source[byte..].chars().next();
            if let Some(next) = next {
                let end = byte + next.len_utf8();
                gap.delete(byte..end, split..split + 1);
                gap.insert(byte, split, &source[byte..end], 1)
                    .expect("within BUF_BYTES_MAX");
                gap.delete(end..end, split + 1..split + 1);
            }
            assert_eq!(text(&gap), source);
            for (index, (at, _)) in source
                .char_indices()
                .chain([(source.len(), ' ')])
                .enumerate()
            {
                assert_eq!(gap.char_to_byte(index), at, "split {split} char {index}");
                assert_eq!(gap.byte_to_char(at), index, "split {split} byte {at}");
                for known in 0..=7 {
                    let known_byte = source
                        .char_indices()
                        .nth(known)
                        .map_or(source.len(), |(b, _)| b);
                    assert_eq!(
                        gap.char_to_byte_near(index, std::iter::once((known, known_byte))),
                        at
                    );
                    assert_eq!(
                        gap.byte_to_char_near(at, std::iter::once((known, known_byte))),
                        index
                    );
                }
            }
        }
    }

    #[test]
    fn the_gap_starts_and_grows_as_gnu_s() {
        // Fget_buffer_create's 20 bytes, then make_gap_larger's
        // GAP_BYTES_DFL beyond each insertion that needs more.
        assert_eq!(
            GapText::from_str("")
                .expect("within BUF_BYTES_MAX")
                .gap_size(),
            20
        );
        assert_eq!(
            GapText::from_str("abc")
                .expect("within BUF_BYTES_MAX")
                .gap_size(),
            17
        );
        assert_eq!(
            GapText::from_str(&"x".repeat(100))
                .expect("within BUF_BYTES_MAX")
                .gap_size(),
            2000
        );
        let mut gap = GapText::from_str("").expect("within BUF_BYTES_MAX");
        for n in 0..100_000 {
            gap.insert(n, n, "x", 1).expect("within BUF_BYTES_MAX");
        }
        assert_eq!((gap.len(), gap.chars()), (100_000, 100_000));
        assert!(gap.gap_size() <= GAP_BYTES_DFL);
    }

    #[test]
    fn a_change_while_a_scan_shares_the_bytes_copies_them() {
        let mut gap = GapText::from_str("abc").expect("within BUF_BYTES_MAX");
        let scan = gap.clone();
        assert!(gap.shared());
        gap.insert(1, 1, "x", 1).expect("within BUF_BYTES_MAX");
        assert_eq!(text(&gap), "axbc");
        assert_eq!(text(&scan), "abc");
        assert!(!gap.shared());
    }

    /// buffer.h's BUF_BYTES_MAX, min (MOST_POSITIVE_FIXNUM - 1, min
    /// (SIZE_MAX, PTRDIFF_MAX)) on a 64-bit build.
    const GNU_BUF_BYTES_MAX: usize = (1 << 61) - 2;

    /// What insdel.c's buffer_overflow (452-455) signals, `error
    /// ("Maximum buffer size exceeded")', as condition-case sees it.
    fn buffer_overflow() -> crate::lisp::types::Value {
        use crate::lisp::types::Value;
        Value::list([
            Value::symbol("error"),
            Value::string("Maximum buffer size exceeded"),
        ])
    }

    /// The error RESULT answers, as condition-case sees it once the
    /// error reaches Lisp.
    fn signalled(result: Result<(), impl Into<BufferError>>) -> crate::lisp::types::Value {
        let error: BufferError = result
            .map_err(Into::into)
            .expect_err("a growth past BUF_BYTES_MAX signals");
        crate::lisp::eval::error_condition_value(&error.into())
    }

    /// Texts of each kind a growth starts from: a new buffer's, a short
    /// one's with the insertion inside it, and one whose gap a deletion
    /// widened; and where in each (byte, character) the insertion goes.
    fn grown_texts() -> Vec<(GapText, usize, usize, String)> {
        let mut texts = Vec::new();
        for (source, at, at_char) in [("", 0, 0), ("abc", 1, 1), ("λ€x", 5, 2)] {
            let gap = GapText::from_str(source).expect("within BUF_BYTES_MAX");
            texts.push((gap, at, at_char, source.to_string()));
        }
        let mut wide = GapText::from_str(&"y".repeat(100)).expect("within BUF_BYTES_MAX");
        wide.delete(10..60, 10..60);
        texts.push((wide, 30, 30, "y".repeat(50)));
        texts
    }

    #[test]
    fn a_gap_reserved_past_buf_bytes_max_answers_buffer_overflow_s_error() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        // insert_1_both's make_gap (insdel.c 903) as hash_insert.rs's
        // insertions reserve it before they insert: make_gap_larger
        // (458-469) signals buffer_overflow when BUF_BYTES_MAX -
        // current_size < nbytes_added, before enlarge_buffer_text asks
        // for anything, so a text of Z_BYTE bytes takes BUF_BYTES_MAX -
        // Z_BYTE more at most, whatever its gap.  The sizes are only
        // asked for: no allocation of them is made.
        for (mut gap, _, _, source) in grown_texts() {
            let room = GNU_BUF_BYTES_MAX - gap.len();
            for size in [room + 1, room + 2, GNU_BUF_BYTES_MAX + 1, usize::MAX] {
                assert_eq!(signalled(gap.try_reserve_gap(size)), buffer_overflow());
            }
            assert_eq!(text(&gap), source);
        }
    }

    #[test]
    fn an_insertion_past_buf_bytes_max_answers_buffer_overflow_s_error() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        // insert_1_both's, insert_from_string_1's, replace_range's and
        // replace_range_2's make_gap (insdel.c 903, 1028, 1503, 1649):
        // `insert_with''s make_gap, which every insertion into a buffer's
        // text takes, tests the size before it grows the gap, and the
        // text and its counts stay as they were, the gap moved to the
        // insertion's position first as insert_1_both moves it (insdel.c
        // 900-903) (`GapText::from_str' sizes a new buffer's text by the
        // same make_gap_larger).
        for (mut gap, at, at_char, source) in grown_texts() {
            let room = GNU_BUF_BYTES_MAX - gap.len();
            let (len, chars) = (gap.len(), gap.chars());
            for size in [room + 1, room + 2, GNU_BUF_BYTES_MAX + 1, usize::MAX] {
                let grown = gap.insert_with(at, at_char, size, size, |_| {
                    unreachable!("no gap is made past BUF_BYTES_MAX")
                });
                assert_eq!(signalled(grown), buffer_overflow());
            }
            assert_eq!(text(&gap), source);
            assert_eq!((gap.len(), gap.chars()), (len, chars));
        }
    }
}
