//! coding.c's coding-system detection: the per-category detectors
//! (detect_coding_utf_8, _utf_16, _iso_2022, _charset, _sjis, _big5,
//! _ccl, _emacs_mule) and the two drivers built on them --
//! `detect_coding_system' behind detect-coding-string/region and
//! `detect_coding' behind a decode with an undecided coding system.
//!
//! The source is modelled as coding.c's ONE_MORE_BYTE sees it: a unit is
//! a byte (0..=255) or, when the source is multibyte text, the negated
//! character code of a multibyte character (a raw byte8 character is its
//! own byte, as the macro recovers it from its C0/C1 lead).

use super::*;
use crate::lisp::eval::coding::*;
use crate::lisp::types::Kind;

const fn mask(category: usize) -> u32 {
    1 << category
}

const MASK_ISO_7: u32 = mask(CODING_CATEGORY_ISO_7);
const MASK_ISO_7_TIGHT: u32 = mask(CODING_CATEGORY_ISO_7_TIGHT);
const MASK_ISO_8_1: u32 = mask(CODING_CATEGORY_ISO_8_1);
const MASK_ISO_8_2: u32 = mask(CODING_CATEGORY_ISO_8_2);
const MASK_ISO_7_ELSE: u32 = mask(CODING_CATEGORY_ISO_7_ELSE);
const MASK_ISO_8_ELSE: u32 = mask(CODING_CATEGORY_ISO_8_ELSE);
const MASK_UTF_8_AUTO: u32 = mask(CODING_CATEGORY_UTF_8_AUTO);
const MASK_UTF_8_NOSIG: u32 = mask(CODING_CATEGORY_UTF_8_NOSIG);
const MASK_UTF_8_SIG: u32 = mask(CODING_CATEGORY_UTF_8_SIG);
const MASK_UTF_16_AUTO: u32 = mask(CODING_CATEGORY_UTF_16_AUTO);
const MASK_UTF_16_BE: u32 = mask(CODING_CATEGORY_UTF_16_BE);
const MASK_UTF_16_LE: u32 = mask(CODING_CATEGORY_UTF_16_LE);
const MASK_UTF_16_BE_NOSIG: u32 = mask(CODING_CATEGORY_UTF_16_BE_NOSIG);
const MASK_UTF_16_LE_NOSIG: u32 = mask(CODING_CATEGORY_UTF_16_LE_NOSIG);
const MASK_CHARSET: u32 = mask(CODING_CATEGORY_CHARSET);
const MASK_SJIS: u32 = mask(CODING_CATEGORY_SJIS);
const MASK_BIG5: u32 = mask(CODING_CATEGORY_BIG5);
const MASK_CCL: u32 = mask(CODING_CATEGORY_CCL);
const MASK_EMACS_MULE: u32 = mask(CODING_CATEGORY_EMACS_MULE);
const MASK_RAW_TEXT: u32 = mask(CODING_CATEGORY_RAW_TEXT);
const MASK_ANY: u32 = (1 << CODING_CATEGORY_RAW_TEXT) - 1;
const MASK_ISO_7BIT: u32 = MASK_ISO_7 | MASK_ISO_7_TIGHT;
const MASK_ISO_8BIT: u32 = MASK_ISO_8_1 | MASK_ISO_8_2;
const MASK_ISO_ELSE: u32 = MASK_ISO_7_ELSE | MASK_ISO_8_ELSE;
const MASK_ISO_ESCAPE: u32 = MASK_ISO_7 | MASK_ISO_7_TIGHT | MASK_ISO_7_ELSE | MASK_ISO_8_ELSE;
const MASK_ISO: u32 = MASK_ISO_7BIT | MASK_ISO_8BIT | MASK_ISO_ELSE;
const MASK_UTF_16: u32 = MASK_UTF_16_AUTO
    | MASK_UTF_16_BE
    | MASK_UTF_16_LE
    | MASK_UTF_16_BE_NOSIG
    | MASK_UTF_16_LE_NOSIG;
const MASK_UTF_8: u32 = MASK_UTF_8_AUTO | MASK_UTF_8_NOSIG | MASK_UTF_8_SIG;

const ISO_CODE_SO: i32 = 0x0E;
const ISO_CODE_SI: i32 = 0x0F;
const ISO_CODE_ESC: i32 = 0x1B;
const ISO_CODE_SS2: i32 = 0x8E;
const ISO_CODE_SS3: i32 = 0x8F;
const ISO_CODE_CSI: i32 = 0x9B;
const MAX_COMPOSITION_COMPONENTS: i32 = 16;
const MAX_MULTIBYTE_LEADING_CODE: i32 = 0xF8;

pub(crate) const EOL_SEEN_NONE: u8 = 0;
pub(crate) const EOL_SEEN_LF: u8 = 1;
pub(crate) const EOL_SEEN_CR: u8 = 2;
pub(crate) const EOL_SEEN_CRLF: u8 = 4;
const MAX_EOL_CHECK_COUNT: usize = 3;

#[derive(Default, Clone, Copy)]
struct DetectInfo {
    checked: u32,
    found: u32,
    rejected: u32,
    /// coding->detected_utf8_bytes: how far detect_coding_utf_8 read the
    /// source when it accepted it.
    utf8_bytes: Option<usize>,
    /// coding->detected_utf8_chars: the characters it counted then.
    utf8_chars: usize,
    /// Each sequence it accepted is standard UTF-8 of a character other
    /// than those the text view gives raw bytes (U+E080..U+E0FF), so the
    /// bytes it read are their characters' text as they are.
    utf8_standard: bool,
}

/// The units a detector reads: a unibyte source's bytes as they are, or
/// a multibyte source's (ASCII and eight-bit characters as their bytes,
/// any other as a negative unit).
enum DetectUnits<'a> {
    Bytes(std::borrow::Cow<'a, [u8]>),
    Codes(Vec<i32>),
}

impl DetectUnits<'_> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            DetectUnits::Bytes(bytes) => bytes.len(),
            DetectUnits::Codes(codes) => codes.len(),
        }
    }

    #[inline]
    fn get(&self, index: usize) -> Option<i32> {
        match self {
            DetectUnits::Bytes(bytes) => bytes.get(index).map(|&byte| i32::from(byte)),
            DetectUnits::Codes(codes) => codes.get(index).copied(),
        }
    }

    #[inline]
    fn at(&self, index: usize) -> i32 {
        match self {
            DetectUnits::Bytes(bytes) => i32::from(bytes[index]),
            DetectUnits::Codes(codes) => codes[index],
        }
    }

    fn iter(&self) -> impl Iterator<Item = i32> + '_ {
        (0..self.len()).map(|index| self.at(index))
    }
}

/// The text under detection, as coding.c's byte reader sees it.
pub(crate) struct DetectSource<'a> {
    units: DetectUnits<'a>,
    src_bytes: usize,
    src_chars: usize,
    /// The units of a UTF-8 signature at the head, which
    /// detect_coding_utf_8 tests on the raw source (EF BB BF followed by
    /// more text): the three bytes of a unibyte source, or a multibyte
    /// one's U+FEFF character, whose internal sequence they are.
    bom_units: usize,
    /// CODING_MODE_LAST_BLOCK: the source ends here, so a sequence cut
    /// short by its end (or a UTF-16 text of an odd length) is rejected.
    /// decode_coding_gap detects before it sets the flag.
    last_block: bool,
}

impl<'a> DetectSource<'a> {
    pub(crate) fn from_bytes(bytes: &'a [u8]) -> Self {
        Self::from_byte_units(std::borrow::Cow::Borrowed(bytes))
    }

    fn from_byte_units(bytes: std::borrow::Cow<'a, [u8]>) -> Self {
        DetectSource {
            src_bytes: bytes.len(),
            src_chars: bytes.len(),
            bom_units: if bytes.len() > 3 && bytes[..3] == [0xEF, 0xBB, 0xBF] {
                3
            } else {
                0
            },
            last_block: true,
            units: DetectUnits::Bytes(bytes),
        }
    }

    /// A Lisp string's own bytes: a unibyte string is its bytes, a
    /// multibyte one contributes its internal spelling.
    pub(crate) fn from_text(text: &str, multibyte: bool) -> Self {
        if !multibyte {
            let bytes = encode_raw_text_bytes(text).unwrap_or_default();
            return Self::from_byte_units(std::borrow::Cow::Owned(bytes));
        }
        let mut units = Vec::with_capacity(text.len());
        let mut src_bytes = 0;
        let mut src_chars = 0;
        for ch in text.chars() {
            src_chars += 1;
            if let Some(byte) = raw_byte_from_regex_char(ch) {
                units.push(i32::from(byte));
                src_bytes += 2;
            } else if ch.is_ascii() {
                units.push(ch as i32);
                src_bytes += 1;
            } else {
                units.push(-(ch as i32));
                src_bytes += ch.len_utf8();
            }
        }
        let bom_units = usize::from(units.first() == Some(&-0xFEFF) && src_bytes > 3);
        DetectSource {
            units: DetectUnits::Codes(units),
            src_bytes,
            src_chars,
            bom_units,
            last_block: true,
        }
    }

    /// A multibyte text's characters (CODES, eight-bit ones as
    /// #x3FFF80..#x3FFFFF) as the byte reader sees their internal
    /// sequences: ASCII and eight-bit characters as their bytes, any other
    /// as a negative unit.
    pub(crate) fn from_codes(codes: impl Iterator<Item = i64>) -> Self {
        let mut units = Vec::new();
        let mut src_bytes = 0;
        let mut src_chars = 0;
        for code in codes {
            src_chars += 1;
            let (unit, width) = match code {
                0..0x80 => (code as i32, 1),
                0x80..0x800 => (-(code as i32), 2),
                0x800..0x10000 => (-(code as i32), 3),
                0x10000..0x20_0000 => (-(code as i32), 4),
                0x3F_FF80.. => ((code - 0x3F_FF00) as i32, 2),
                _ => (-(code as i32), 5),
            };
            units.push(unit);
            src_bytes += width;
        }
        let bom_units = usize::from(units.first() == Some(&-0xFEFF) && src_bytes > 3);
        DetectSource {
            units: DetectUnits::Codes(units),
            src_bytes,
            src_chars,
            bom_units,
            last_block: true,
        }
    }

    /// The source as decode_coding_gap's detect_coding sees it, without
    /// CODING_MODE_LAST_BLOCK.
    pub(crate) fn not_last_block(mut self) -> Self {
        self.last_block = false;
        self
    }

    /// The internal bytes, for the eol scans that read raw octets.
    fn internal_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.src_bytes);
        for unit in self.units.iter() {
            if unit >= 0 {
                bytes.push(unit as u8);
            } else if let Some(ch) = char::from_u32((-unit) as u32) {
                let mut buffer = [0u8; 4];
                bytes.extend_from_slice(ch.encode_utf8(&mut buffer).as_bytes());
            }
        }
        bytes
    }
}

/// The per-category state coding.c keeps in `coding_categories': each
/// category's representative coding system, read where the interpreter
/// keeps it, as the detectors read the C arrays.
struct Categories<'a> {
    /// Vcoding_system_hash_table, whose key at a category's id names it.
    table: crate::lisp::types::HashTableRef,
    /// coding_categories[].id.
    ids: &'a [Option<usize>],
    /// coding_priorities[].
    priorities: &'a [usize],
}

impl<'a> Categories<'a> {
    fn new(interp: &'a Interpreter) -> Self {
        Categories {
            table: interp.coding_system_hash_table(),
            ids: &interp.coding_category_representatives,
            priorities: &interp.coding_category_priorities,
        }
    }

    /// CODING_ID_NAME of the category's id.
    fn representative(&self, category: usize) -> Option<SymbolName> {
        self.table.entry(self.ids[category]?)?.0.symbol_cell()
    }

    /// The spec of the category's id, HASH_VALUE of its entry.
    fn spec(&self, category: usize) -> Option<CodingSpec> {
        CodingSpec::of(self.table.entry(self.ids[category]?)?.1)
    }

    /// CODING_ID_ATTRS of the category's id.
    fn attrs(&self, category: usize) -> Option<CodingAttrs> {
        self.spec(category).map(CodingSpec::attrs)
    }

    /// The category's coding system as a candidate of
    /// detect_coding_system: its name and its spec.
    fn candidate(&self, category: usize) -> Option<(SymbolName, Option<CodingSpec>)> {
        Some((self.representative(category)?, self.spec(category)))
    }
}

/// Vlatin_extra_code_table, read in place (AREF) while it is a vector.
fn latin_extra_code_table(interp: &Interpreter) -> Option<crate::lisp::types::VectorRef> {
    interp
        .symbol_value_key(cached_symbol!("latin-extra-code-table"))
        .and_then(|table| match table.kind() {
            Kind::Vector(vector) => Some(vector),
            _ => None,
        })
}

/// ! NILP (AREF (Vlatin_extra_code_table, C)).
fn latin_extra_code(table: &Option<crate::lisp::types::VectorRef>, c: i32) -> bool {
    table
        .as_ref()
        .and_then(|table| usize::try_from(c).ok().and_then(|index| table.get(index)))
        .is_some_and(|value| value.is_truthy())
}

fn truthy_var(interp: &Interpreter, name: crate::lisp::types::symbols::SymbolKey) -> bool {
    interp
        .symbol_value_key(name)
        .is_some_and(|value| value.is_truthy())
}

/// coding.c encode_inhibit_flag / inhibit_flag: nil never inhibits, t
/// always does, anything else (the C-defined 0) asks the variable.
fn inhibit_flag(attribute: Option<&Value>, variable: bool) -> bool {
    let encoded = match attribute.map(|v| v.kind()) {
        None | Some(Kind::Nil) => -1,
        Some(Kind::T) => 1,
        Some(_) => 0,
    };
    encoded + i32::from(variable) > 0
}

// --- The detectors -------------------------------------------------------

/// The index of the first of UNITS from FROM on that SKIP does not hold
/// for, or their end: sixteen at a time while all of them do.
#[inline]
fn next_unit_outside(units: &DetectUnits<'_>, from: usize, skip: impl Fn(i32) -> bool) -> usize {
    fn scan<T: Copy>(units: &[T], from: usize, skip: impl Fn(T) -> bool) -> usize {
        let mut i = from;
        while let Some(block) = units.get(i..i + 16) {
            if !block.iter().fold(true, |all, &c| all & skip(c)) {
                break;
            }
            i += 16;
        }
        while i < units.len() && skip(units[i]) {
            i += 1;
        }
        i
    }
    match units {
        DetectUnits::Bytes(bytes) => scan(bytes, from, |byte| skip(i32::from(byte))),
        DetectUnits::Codes(codes) => scan(codes, from, skip),
    }
}

fn detect_utf_8(src: &DetectSource, head_ascii: usize, info: &mut DetectInfo) -> bool {
    let units = &src.units;
    let mut p = head_ascii;
    let mut nchars = head_ascii;
    let mut bom_found = false;
    let mut standard = true;
    info.checked |= MASK_UTF_8;
    if p == 0 && src.bom_units > 0 {
        bom_found = true;
        p += src.bom_units;
        nchars += 1;
    }
    let src_base;
    loop {
        // An ASCII byte (or a multibyte source's character) is a
        // character, a CR before an LF one as well.
        let run_end = next_unit_outside(units, p, |c| c < 0x80);
        nchars += run_end - p;
        p = run_end;
        let base = p;
        let Some(c) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        let extra = |c: i32| c >= 0 && (c & 0xC0) == 0x80;
        let Some(c1) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if !extra(c1) {
            info.rejected |= MASK_UTF_8;
            return false;
        }
        if (c & 0xE0) == 0xC0 {
            // C0 and C1 lead an overlong sequence.
            standard &= c >= 0xC2;
            nchars += 1;
            continue;
        }
        let Some(c2) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if !extra(c2) {
            info.rejected |= MASK_UTF_8;
            return false;
        }
        if (c & 0xF0) == 0xE0 {
            // An overlong sequence, a surrogate, or U+E080..U+E0FF.
            standard &= !matches!(
                (c, c1),
                (0xE0, 0x80..=0x9F) | (0xED, 0xA0..) | (0xEE, 0x82 | 0x83)
            );
            nchars += 1;
            continue;
        }
        let Some(c3) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if !extra(c3) {
            info.rejected |= MASK_UTF_8;
            return false;
        }
        if (c & 0xF8) == 0xF0 {
            // An overlong sequence, or a code above U+10FFFF.
            standard &= !matches!((c, c1), (0xF0, 0x80..=0x8F) | (0xF4, 0x90..) | (0xF5.., _));
            nchars += 1;
            continue;
        }
        let Some(c4) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if !extra(c4) {
            info.rejected |= MASK_UTF_8;
            return false;
        }
        if (c & 0xFC) == 0xF8 && c < MAX_MULTIBYTE_LEADING_CODE {
            standard = false;
            nchars += 1;
            continue;
        }
        info.rejected |= MASK_UTF_8;
        return false;
    }
    // no_more_source.
    if src_base < p && src.last_block {
        info.rejected |= MASK_UTF_8;
        return false;
    }
    info.utf8_bytes = Some(src_base);
    info.utf8_chars = nchars;
    info.utf8_standard = standard;
    if bom_found {
        info.found |= MASK_UTF_8_AUTO | MASK_UTF_8_SIG | MASK_UTF_8_NOSIG;
    } else {
        info.rejected |= MASK_UTF_8_SIG;
        if nchars < src.src_bytes {
            info.found |= MASK_UTF_8_AUTO | MASK_UTF_8_NOSIG;
        }
    }
    true
}

/// TWO_MORE_BYTES: skip multibyte characters for the first byte, and
/// report a multibyte character in the second as -1.
fn two_more_bytes(units: &DetectUnits<'_>, p: &mut usize) -> Option<(i32, i32)> {
    let c1 = loop {
        let c = units.get(*p)?;
        *p += 1;
        if c >= 0 {
            break c;
        }
    };
    let c2 = units.get(*p)?;
    *p += 1;
    Some((c1, if c2 < 0 { -1 } else { c2 }))
}

fn detect_utf_16(src: &DetectSource, info: &mut DetectInfo) -> bool {
    let units = &src.units;
    let mut p = 0usize;
    info.checked |= MASK_UTF_16;
    if src.last_block && src.src_chars & 1 == 1 {
        info.rejected |= MASK_UTF_16;
        return false;
    }
    let Some((c1, c2)) = two_more_bytes(units, &mut p) else {
        return true;
    };
    if c1 == 0xFF && c2 == 0xFE {
        info.found |= MASK_UTF_16_LE | MASK_UTF_16_AUTO;
        info.rejected |= MASK_UTF_16_BE | MASK_UTF_16_BE_NOSIG | MASK_UTF_16_LE_NOSIG;
        true
    } else if c1 == 0xFE && c2 == 0xFF {
        info.found |= MASK_UTF_16_BE | MASK_UTF_16_AUTO;
        info.rejected |= MASK_UTF_16_LE | MASK_UTF_16_BE_NOSIG | MASK_UTF_16_LE_NOSIG;
        true
    } else if c2 < 0 {
        info.rejected |= MASK_UTF_16;
        false
    } else {
        // The dispersion of the even and odd bytes: both high means
        // binary data.
        let mut e = [false; 256];
        let mut o = [false; 256];
        let mut e_num = 1;
        let mut o_num = 1;
        e[c1 as usize] = true;
        o[c2 as usize] = true;
        info.rejected |= MASK_UTF_16_AUTO | MASK_UTF_16_BE | MASK_UTF_16_LE;
        while info.rejected & MASK_UTF_16 != MASK_UTF_16 {
            let Some((c1, c2)) = two_more_bytes(units, &mut p) else {
                return true;
            };
            if c2 < 0 {
                break;
            }
            if !e[c1 as usize] {
                e[c1 as usize] = true;
                e_num += 1;
                if e_num >= 128 {
                    info.rejected |= MASK_UTF_16_BE_NOSIG;
                }
            }
            if !o[c2 as usize] {
                o[c2 as usize] = true;
                o_num += 1;
                if o_num >= 128 {
                    info.rejected |= MASK_UTF_16_LE_NOSIG;
                }
            }
        }
        false
    }
}

fn detect_emacs_mule(
    interp: &Interpreter,
    src: &DetectSource,
    head_ascii: usize,
    info: &mut DetectInfo,
) -> bool {
    let layout = emacs_mule_layout(interp);
    let units = &src.units;
    let mut p = head_ascii;
    let mut found = 0;
    info.checked |= MASK_EMACS_MULE;
    // ONE_MORE_BYTE past the end goes to no_more_source with the start
    // of the character being read as src_base.
    let mut src_base;
    'chars: loop {
        src_base = p;
        let Some(mut_c) = units.get(p) else {
            break;
        };
        p += 1;
        let mut c = mut_c;
        if c < 0 {
            continue;
        }
        if c == 0x80 {
            // Perhaps the start of a composite character: only check that
            // it spans more than four bytes.
            loop {
                let src_start = p;
                loop {
                    let Some(next) = units.get(p) else {
                        break 'chars;
                    };
                    p += 1;
                    c = next;
                    if c < 0xA0 {
                        break;
                    }
                }
                if p - src_start <= 4 {
                    info.rejected |= MASK_EMACS_MULE;
                    return false;
                }
                found = MASK_EMACS_MULE;
                if c != 0x80 {
                    break;
                }
            }
        }
        if c < 0x80 {
            if c < 0x20 && (c == ISO_CODE_ESC || c == ISO_CODE_SI || c == ISO_CODE_SO) {
                info.rejected |= MASK_EMACS_MULE;
                return false;
            }
        } else {
            let mut more_bytes = layout.lengths[c as usize].saturating_sub(1);
            while more_bytes > 0 {
                let Some(next) = units.get(p) else {
                    break 'chars;
                };
                p += 1;
                if next < 0xA0 {
                    p -= 1;
                    break;
                }
                more_bytes -= 1;
            }
            if more_bytes != 0 {
                info.rejected |= MASK_EMACS_MULE;
                return false;
            }
            found = MASK_EMACS_MULE;
        }
    }
    if src_base < p && src.last_block {
        info.rejected |= MASK_EMACS_MULE;
        return false;
    }
    info.found |= found;
    true
}

fn detect_sjis(
    src: &DetectSource,
    head_ascii: usize,
    max_first_byte_of_2_byte_code: i32,
    info: &mut DetectInfo,
) -> bool {
    let units = &src.units;
    let mut p = head_ascii;
    let mut found = 0;
    info.checked |= MASK_SJIS;
    let src_base;
    loop {
        let base = p;
        let Some(c) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if c < 0x80 {
            continue;
        }
        if (0x81..=0x9F).contains(&c) || (0xE0..=max_first_byte_of_2_byte_code).contains(&c) {
            let Some(c2) = units.get(p) else {
                src_base = base;
                break;
            };
            p += 1;
            if c2 < 0x40 || c2 == 0x7F || c2 > 0xFC {
                info.rejected |= MASK_SJIS;
                return false;
            }
            found = MASK_SJIS;
        } else if (0xA0..0xE0).contains(&c) {
            found = MASK_SJIS;
        } else {
            info.rejected |= MASK_SJIS;
            return false;
        }
    }
    if src_base < p && src.last_block {
        info.rejected |= MASK_SJIS;
        return false;
    }
    info.found |= found;
    true
}

fn detect_big5(src: &DetectSource, head_ascii: usize, info: &mut DetectInfo) -> bool {
    let units = &src.units;
    let mut p = head_ascii;
    let mut found = 0;
    info.checked |= MASK_BIG5;
    let src_base;
    loop {
        let base = p;
        let Some(c) = units.get(p) else {
            src_base = base;
            break;
        };
        p += 1;
        if c < 0x80 {
            continue;
        }
        if c >= 0xA1 {
            let Some(c2) = units.get(p) else {
                src_base = base;
                break;
            };
            p += 1;
            if c2 < 0x40 || (0x7F..=0xA0).contains(&c2) {
                // coding.c returns without rejecting here.
                return false;
            }
            found = MASK_BIG5;
        } else {
            info.rejected |= MASK_BIG5;
            return false;
        }
    }
    if src_base < p && src.last_block {
        info.rejected |= MASK_BIG5;
        return false;
    }
    info.found |= found;
    true
}

/// CODING_ATTR_CCL_VALIDS of the ccl category's representative: 0 for
/// an invalid byte, 1 for a valid one.
fn ccl_valids(attrs: CodingAttrs) -> Option<[u8; 256]> {
    let Kind::StringObject(string) = attrs.get(coding_attr::CCL_VALIDS).kind() else {
        return None;
    };
    let mut valids = [0u8; 256];
    for (valid, byte) in valids.iter_mut().zip(string.borrow().bytes()) {
        *valid = *byte;
    }
    Some(valids)
}

fn detect_ccl(
    src: &DetectSource,
    head_ascii: usize,
    attrs: Option<CodingAttrs>,
    info: &mut DetectInfo,
) -> bool {
    info.checked |= MASK_CCL;
    let Some((attrs, valids)) =
        attrs.and_then(|attrs| ccl_valids(attrs).map(|valids| (attrs, valids)))
    else {
        info.rejected |= MASK_CCL;
        return false;
    };
    let units = &src.units;
    let mut p = if attrs.get(coding_attr::ASCII_COMPAT).is_truthy() {
        head_ascii
    } else {
        0
    };
    let mut found = 0;
    while let Some(c) = units.get(p) {
        p += 1;
        if c < 0 || valids[c as usize] == 0 {
            info.rejected |= MASK_CCL;
            return false;
        }
        if valids[c as usize] > 1 {
            found = MASK_CCL;
        }
    }
    info.found |= found;
    true
}

fn detect_charset(
    interp: &Interpreter,
    src: &DetectSource,
    head_ascii: usize,
    representative: Option<SymbolName>,
    attrs: Option<CodingAttrs>,
    latin_extra: &Option<crate::lisp::types::VectorRef>,
    info: &mut DetectInfo,
) -> bool {
    info.checked |= MASK_CHARSET;
    // A category without a coding system names none: no charset is
    // valid for it, and the text is not ASCII-compatible.
    let valids = charset_valids_of(attrs);
    // SYMBOL_NAME of the coding system, as detect_coding_charset reads it.
    let check_latin_extra = representative.is_some_and(|representative| {
        representative
            .with_name_str(|name| name.starts_with("iso-8859-") || name.starts_with("iso-latin-"))
    });
    let units = &src.units;
    let end = units.len();
    let mut p = if attrs.is_some_and(|attrs| attrs.get(coding_attr::ASCII_COMPAT).is_truthy()) {
        head_ascii
    } else {
        0
    };
    let mut found = 0;
    while let Some(c) = units.get(p) {
        p += 1;
        if c < 0 {
            continue;
        }
        let Some(charsets) = valids.get(c as usize) else {
            info.rejected |= MASK_CHARSET;
            return false;
        };
        if c >= 0x80 {
            if c < 0xA0 && check_latin_extra && !latin_extra_code(latin_extra, c) {
                info.rejected |= MASK_CHARSET;
                return false;
            }
            found = MASK_CHARSET;
        }
        // The trailing bytes must fit one of the charsets' code spaces.
        let mut idx = 1usize;
        let mut matched = false;
        for id in charsets.ids() {
            let charset = interp.charset_from_id(id);
            let dim = charset.dimension as usize;
            let bounds = charset.code_space.as_deref().unwrap_or_default();
            while idx < dim {
                if p == end {
                    // too_short
                    info.rejected |= MASK_CHARSET;
                    return false;
                }
                let c = units.at(p);
                p += 1;
                let (min, max) = bounds.get(dim - 1 - idx).copied().unwrap_or((0, 0));
                if c < min as i32 || c > max as i32 {
                    break;
                }
                idx += 1;
            }
            if idx == dim {
                matched = true;
                break;
            }
        }
        if !matched {
            info.rejected |= MASK_CHARSET;
            return false;
        }
    }
    info.found |= found;
    true
}

/// The ISO-2022 categories' systems, as detect_coding_iso_2022 reads
/// coding_categories[]: each one's attribute vector (CODING_ID_ATTRS of
/// its id), whose ISO flags and safe charsets the detector reads in place.
struct IsoCategories {
    attrs: [Option<crate::lisp::eval::CodingAttrs>; 6],
}

impl IsoCategories {
    fn new(interp: &Interpreter) -> Self {
        IsoCategories {
            attrs: std::array::from_fn(|category| {
                interp.coding_category_representatives[category]
                    .map(|id| interp.coding_spec_at(id).attrs())
            }),
        }
    }

    /// SAFE_CHARSET_P (&coding_categories[CATEGORY], ID).
    fn safe(&self, category: usize, id: Option<usize>) -> bool {
        id.zip(self.attrs[category])
            .is_some_and(|(id, attrs)| attrs.safe_charset_register(id).is_some())
    }

    /// CODING_ISO_FLAGS (&coding_categories[CATEGORY]).
    fn flags(&self, category: usize) -> u32 {
        self.attrs[category].map_or(0, |attrs| attrs.iso_flags())
    }
}

fn detect_iso_2022(
    interp: &Interpreter,
    src: &DetectSource,
    head_ascii: usize,
    iso: &IsoCategories,
    inhibit_iso_escape_detection: bool,
    latin_extra: &Option<crate::lisp::types::VectorRef>,
    info: &mut DetectInfo,
) -> bool {
    let units = &src.units;
    let end = units.len();
    let mut p = head_ascii;
    let mut single_shifting = false;
    let mut rejected: u32 = 0;
    let mut found: u32 = 0;
    let mut composition_count: i32 = -1;
    info.checked |= MASK_ISO;
    // Each category's system, a full-support one whose charset list is
    // no longer Viso_2022_charset_list, has its safe charsets made again
    // first (setup_iso_safe_charsets).
    let current = interp.iso_2022_charset_list_value();
    for attrs in iso.attrs.iter().flatten() {
        if attrs.iso_flags() & ISO_FLAG_FULL_SUPPORT != 0
            && !crate::lisp::types::eq(
                attrs.get(crate::lisp::eval::coding::coding_attr::CHARSET_LIST),
                current,
            )
        {
            crate::lisp::primitives::coding::setup_iso_safe_charsets(interp, *attrs);
        }
    }

    let designation_found = |rejected: &mut u32, found: &mut u32, charset: SymbolName| {
        *rejected |= MASK_ISO_8BIT;
        let charset = interp
            .charset_id(&charset)
            .and_then(|id| usize::try_from(id).ok());
        for (category, bit) in [
            (CODING_CATEGORY_ISO_7, MASK_ISO_7),
            (CODING_CATEGORY_ISO_7_TIGHT, MASK_ISO_7_TIGHT),
            (CODING_CATEGORY_ISO_7_ELSE, MASK_ISO_7_ELSE),
            (CODING_CATEGORY_ISO_8_ELSE, MASK_ISO_8_ELSE),
        ] {
            if iso.safe(category, charset) {
                *found |= bit;
            } else {
                *rejected |= bit;
            }
        }
    };

    macro_rules! one_more_byte {
        () => {{
            let Some(c) = units.get(p) else {
                info.rejected |= rejected;
                info.found |= found & !rejected;
                return true;
            };
            p += 1;
            c
        }};
    }

    while rejected != MASK_ISO {
        let c = one_more_byte!();
        match c {
            ISO_CODE_ESC => {
                if inhibit_iso_escape_detection {
                    continue;
                }
                single_shifting = false;
                let c = one_more_byte!();
                if c == i32::from(b'N') || c == i32::from(b'O') {
                    single_shifting = true;
                    rejected |= MASK_ISO_7BIT | MASK_ISO_8BIT;
                } else if c == i32::from(b'1') {
                    if !(0..=MAX_COMPOSITION_COMPONENTS).contains(&composition_count) {
                        continue;
                    }
                    composition_count = -1;
                    found |= MASK_ISO;
                } else if (i32::from(b'0')..=i32::from(b'4')).contains(&c) {
                    composition_count = 0;
                } else {
                    let charset = if (i32::from(b'(')..=i32::from(b'/')).contains(&c) {
                        let c1 = one_more_byte!();
                        if c1 < i32::from(b' ') || c1 >= 0x80 {
                            if c1 >= 0x80 {
                                rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                            }
                            continue;
                        }
                        match interp.iso_charset_for(1, c >= i32::from(b','), c1 as u8) {
                            Some(charset) => charset,
                            None => continue,
                        }
                    } else if c == i32::from(b'$') {
                        let c = one_more_byte!();
                        if (i32::from(b'@')..=i32::from(b'B')).contains(&c) {
                            match interp.iso_charset_for(2, false, c as u8) {
                                Some(charset) => charset,
                                None => continue,
                            }
                        } else if (i32::from(b'(')..=i32::from(b'/')).contains(&c) {
                            let c1 = one_more_byte!();
                            if c1 < i32::from(b' ') || c1 >= 0x80 {
                                if c1 >= 0x80 {
                                    rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                                }
                                continue;
                            }
                            match interp.iso_charset_for(2, c >= i32::from(b','), c1 as u8) {
                                Some(charset) => charset,
                                None => continue,
                            }
                        } else {
                            if c >= 0x80 {
                                rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                            }
                            continue;
                        }
                    } else {
                        if c >= 0x80 {
                            rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                        }
                        continue;
                    };
                    designation_found(&mut rejected, &mut found, charset);
                }
            }
            ISO_CODE_SO | ISO_CODE_SI => {
                if inhibit_iso_escape_detection {
                    continue;
                }
                single_shifting = false;
                rejected |= MASK_ISO_7BIT | MASK_ISO_8BIT;
            }
            ISO_CODE_CSI => {
                single_shifting = false;
                rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                found |= MASK_ISO_8_ELSE;
                // check_extra_latin
                if !latin_extra_code(latin_extra, c) {
                    rejected = MASK_ISO;
                    continue;
                }
                if iso.flags(CODING_CATEGORY_ISO_8_1) & ISO_FLAG_LATIN_EXTRA != 0 {
                    found |= MASK_ISO_8_1;
                } else {
                    rejected |= MASK_ISO_8_1;
                }
                rejected |= MASK_ISO_8_2;
            }
            ISO_CODE_SS2 | ISO_CODE_SS3 => {
                if inhibit_iso_escape_detection {
                    continue;
                }
                single_shifting = false;
                rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                if iso.flags(CODING_CATEGORY_ISO_8_1) & ISO_FLAG_SINGLE_SHIFT != 0 {
                    found |= MASK_ISO_8_1;
                    single_shifting = true;
                }
                if iso.flags(CODING_CATEGORY_ISO_8_2) & ISO_FLAG_SINGLE_SHIFT != 0 {
                    found |= MASK_ISO_8_2;
                    single_shifting = true;
                }
                if single_shifting {
                    continue;
                }
                // check_extra_latin
                if !latin_extra_code(latin_extra, c) {
                    rejected = MASK_ISO;
                    continue;
                }
                if iso.flags(CODING_CATEGORY_ISO_8_1) & ISO_FLAG_LATIN_EXTRA != 0 {
                    found |= MASK_ISO_8_1;
                } else {
                    rejected |= MASK_ISO_8_1;
                }
                rejected |= MASK_ISO_8_2;
            }
            _ => {
                if c < 0 {
                    continue;
                }
                if c < 0x80 {
                    if composition_count >= 0 {
                        composition_count += 1;
                    }
                    single_shifting = false;
                    continue;
                }
                rejected |= MASK_ISO_7BIT | MASK_ISO_7_ELSE;
                if c >= 0xA0 {
                    found |= MASK_ISO_8_1;
                    // The length of the run of 0xA0..0xFF codes: even
                    // runs also fit a two-byte 8-bit charset.
                    if !single_shifting && rejected & MASK_ISO_8_2 == 0 {
                        let mut len = 1;
                        while p < end {
                            let base = p;
                            let c = one_more_byte!();
                            if c < 0xA0 {
                                p = base;
                                break;
                            }
                            len += 1;
                        }
                        if len & 1 == 1 && p < end {
                            rejected |= MASK_ISO_8_2;
                            if composition_count >= 0 {
                                composition_count += len;
                            }
                        } else {
                            found |= MASK_ISO_8_2;
                            if composition_count >= 0 {
                                composition_count += len / 2;
                            }
                        }
                    }
                    continue;
                }
                // check_extra_latin
                if !latin_extra_code(latin_extra, c) {
                    rejected = MASK_ISO;
                    continue;
                }
                if iso.flags(CODING_CATEGORY_ISO_8_1) & ISO_FLAG_LATIN_EXTRA != 0 {
                    found |= MASK_ISO_8_1;
                } else {
                    rejected |= MASK_ISO_8_1;
                }
                rejected |= MASK_ISO_8_2;
            }
        }
    }
    info.rejected |= MASK_ISO;
    false
}

// --- The drivers ---------------------------------------------------------

/// The category a coding system's attributes carry, and its own
/// undecided-type detection controls.
struct UndecidedSpec {
    inhibit_nbd: bool,
    inhibit_ied: bool,
    prefer_utf_8: bool,
}

/// The undecided spec setup_coding_system reads from ATTRS, the
/// attributes of the coding id set up.
fn undecided_spec(interp: &Interpreter, attrs: Option<CodingAttrs>) -> UndecidedSpec {
    let attr = |index| attrs.map(|attrs| attrs.get(index));
    UndecidedSpec {
        inhibit_nbd: inhibit_flag(
            attr(coding_attr::UNDECIDED_INHIBIT_NULL_BYTE_DETECTION).as_ref(),
            truthy_var(interp, cached_symbol!("inhibit-null-byte-detection")),
        ),
        inhibit_ied: inhibit_flag(
            attr(coding_attr::UNDECIDED_INHIBIT_ISO_ESCAPE_DETECTION).as_ref(),
            truthy_var(interp, cached_symbol!("inhibit-iso-escape-detection")),
        ),
        prefer_utf_8: attr(coding_attr::UNDECIDED_PREFER_UTF_8).is_some_and(|v| v.is_truthy()),
    }
}

/// detect_coding_sjis's max_first_byte_of_2_byte_code from ATTRS, the
/// attributes of the coding struct the detector is given.
fn sjis_max_first_byte(attrs: Option<CodingAttrs>) -> i32 {
    let charsets = attrs.map_or(0, |attrs| attrs.charset_ids().count());
    if charsets <= 3 { 0xEF } else { 0xFC }
}

struct Detector<'a> {
    interp: &'a Interpreter,
    categories: Categories<'a>,
    iso: IsoCategories,
    latin_extra: Option<crate::lisp::types::VectorRef>,
    inhibit_iso_escape_detection: bool,
}

impl<'a> Detector<'a> {
    fn new(interp: &'a Interpreter) -> Self {
        let categories = Categories::new(interp);
        let iso = IsoCategories::new(interp);
        Detector {
            interp,
            categories,
            iso,
            latin_extra: latin_extra_code_table(interp),
            inhibit_iso_escape_detection: truthy_var(
                interp,
                cached_symbol!("inhibit-iso-escape-detection"),
            ),
        }
    }

    /// `(*(this->detector)) (coding, &detect_info)' for CATEGORY, whose
    /// representative is known to exist.  SJIS_CODING holds the attributes
    /// of the coding whose charset list bounds the two-byte lead range.
    fn run_detector(
        &self,
        category: usize,
        src: &DetectSource,
        head_ascii: usize,
        sjis_coding: Option<CodingAttrs>,
        info: &mut DetectInfo,
    ) -> bool {
        let representative = self.categories.representative(category);
        let attrs = self.categories.attrs(category);
        match category {
            CODING_CATEGORY_ISO_7
            | CODING_CATEGORY_ISO_7_TIGHT
            | CODING_CATEGORY_ISO_8_1
            | CODING_CATEGORY_ISO_8_2
            | CODING_CATEGORY_ISO_7_ELSE
            | CODING_CATEGORY_ISO_8_ELSE => detect_iso_2022(
                self.interp,
                src,
                head_ascii,
                &self.iso,
                self.inhibit_iso_escape_detection,
                &self.latin_extra,
                info,
            ),
            CODING_CATEGORY_UTF_8_AUTO
            | CODING_CATEGORY_UTF_8_NOSIG
            | CODING_CATEGORY_UTF_8_SIG => detect_utf_8(src, head_ascii, info),
            CODING_CATEGORY_UTF_16_AUTO
            | CODING_CATEGORY_UTF_16_BE
            | CODING_CATEGORY_UTF_16_LE
            | CODING_CATEGORY_UTF_16_BE_NOSIG
            | CODING_CATEGORY_UTF_16_LE_NOSIG => detect_utf_16(src, info),
            CODING_CATEGORY_CHARSET => detect_charset(
                self.interp,
                src,
                head_ascii,
                representative,
                attrs,
                &self.latin_extra,
                info,
            ),
            CODING_CATEGORY_SJIS => {
                detect_sjis(src, head_ascii, sjis_max_first_byte(sjis_coding), info)
            }
            CODING_CATEGORY_BIG5 => detect_big5(src, head_ascii, info),
            CODING_CATEGORY_CCL => detect_ccl(src, head_ascii, attrs, info),
            CODING_CATEGORY_EMACS_MULE => detect_emacs_mule(self.interp, src, head_ascii, info),
            _ => false,
        }
    }

    /// The head scan shared by both drivers: skip ASCII, note null and
    /// 8-bit bytes, and try ISO-2022 at the first ESC/SO/SI.  Returns the
    /// head_ascii count, the null/eight-bit flags and the eol bits seen.
    fn head_scan(
        &self,
        src: &DetectSource,
        spec: &UndecidedSpec,
        info: &mut DetectInfo,
        track_eol: bool,
    ) -> (usize, bool, bool, u8) {
        let units = &src.units;
        let mut head_ascii = 0usize;
        let mut null_byte_found = false;
        let mut eight_bit_found = false;
        let mut eol_seen = EOL_SEEN_NONE;
        let mut i = 0usize;
        while i < units.len() {
            let c = units.at(i);
            if (0x20..0x80).contains(&c) {
                // A run of printable ASCII changes nothing but head_ascii.
                let start = i;
                i = next_unit_outside(units, i + 1, |c| (c as u32).wrapping_sub(0x20) < 0x60);
                if !eight_bit_found {
                    head_ascii += i - start;
                }
                continue;
            }
            if eight_bit_found && (c as u32) >= 0x20 {
                // After an 8-bit byte (and no null byte, or the scan would
                // have stopped there) only a control character changes
                // anything.
                i = next_unit_outside(units, i + 1, |c| (c as u32) >= 0x20);
                continue;
            }
            if c < 0 || c & 0x80 != 0 {
                eight_bit_found = true;
                if null_byte_found {
                    break;
                }
            } else if c < 0x20 {
                if (c == ISO_CODE_ESC || c == ISO_CODE_SI || c == ISO_CODE_SO)
                    && !spec.inhibit_ied
                    && info.checked == 0
                {
                    if detect_iso_2022(
                        self.interp,
                        src,
                        head_ascii,
                        &self.iso,
                        self.inhibit_iso_escape_detection,
                        &self.latin_extra,
                        info,
                    ) {
                        // The whole data was scanned.
                        if info.rejected & MASK_ISO_7_ELSE == 0 {
                            head_ascii = src.src_bytes;
                        }
                        info.rejected |= !MASK_ISO_ESCAPE;
                        break;
                    }
                } else if c == 0 && !spec.inhibit_nbd {
                    null_byte_found = true;
                    if eight_bit_found {
                        break;
                    }
                } else if track_eol {
                    if c == i32::from(b'\r') {
                        if i + 1 < units.len() && units.at(i + 1) == i32::from(b'\n') {
                            eol_seen |= EOL_SEEN_CRLF;
                            i += 1;
                            if !eight_bit_found {
                                head_ascii += 1;
                            }
                        } else {
                            eol_seen |= EOL_SEEN_CR;
                        }
                    } else if c == i32::from(b'\n') {
                        eol_seen |= EOL_SEEN_LF;
                    }
                }
                if !eight_bit_found {
                    head_ascii += 1;
                }
            } else if !eight_bit_found {
                head_ascii += 1;
            }
            i += 1;
        }
        (head_ascii, null_byte_found, eight_bit_found, eol_seen)
    }
}

/// coding.c detect_eol for the non-UTF-16 categories.
pub(crate) fn detect_eol(bytes: &[u8]) -> u8 {
    let mut eol_seen = EOL_SEEN_NONE;
    let mut total = 0;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        i += 1;
        if c == b'\n' || c == b'\r' {
            let this_eol = if c == b'\n' {
                EOL_SEEN_LF
            } else if i >= bytes.len() || bytes[i] != b'\n' {
                EOL_SEEN_CR
            } else {
                i += 1;
                EOL_SEEN_CRLF
            };
            if eol_seen == EOL_SEEN_NONE {
                eol_seen = this_eol;
            } else if eol_seen != this_eol {
                // Allow for stray ^M characters in DOS EOL files.
                if (eol_seen == EOL_SEEN_CR && this_eol == EOL_SEEN_CRLF)
                    || (eol_seen == EOL_SEEN_CRLF && this_eol == EOL_SEEN_CR)
                {
                    eol_seen = EOL_SEEN_CRLF;
                } else {
                    eol_seen = EOL_SEEN_LF;
                    break;
                }
            }
            total += 1;
            if total == MAX_EOL_CHECK_COUNT {
                break;
            }
        }
    }
    eol_seen
}

/// detect_eol over UTF-16 code units (MSB is the even or odd byte).
fn detect_eol_utf_16(bytes: &[u8], little_endian: bool) -> u8 {
    let (msb, lsb) = if little_endian { (1, 0) } else { (0, 1) };
    let mut eol_seen = EOL_SEEN_NONE;
    let mut total = 0;
    let mut i = 0;
    while i + 1 < bytes.len() {
        let c = bytes[i + lsb];
        if bytes[i + msb] == 0 && (c == b'\n' || c == b'\r') {
            let this_eol = if c == b'\n' {
                EOL_SEEN_LF
            } else if i + 3 >= bytes.len() || bytes[i + msb + 2] != 0 || bytes[i + lsb + 2] != b'\n'
            {
                EOL_SEEN_CR
            } else {
                i += 2;
                EOL_SEEN_CRLF
            };
            if eol_seen == EOL_SEEN_NONE {
                eol_seen = this_eol;
            } else if eol_seen != this_eol {
                if (eol_seen == EOL_SEEN_CR && this_eol == EOL_SEEN_CRLF)
                    || (eol_seen == EOL_SEEN_CRLF && this_eol == EOL_SEEN_CR)
                {
                    eol_seen = EOL_SEEN_CRLF;
                } else {
                    eol_seen = EOL_SEEN_LF;
                    break;
                }
            }
            total += 1;
            if total == MAX_EOL_CHECK_COUNT {
                break;
            }
        }
        i += 2;
    }
    eol_seen
}

/// The eol type index (0 unix, 1 dos, 2 mac) adjust_coding_eol_type
/// picks for an EOL_SEEN mask, LF first.
pub(crate) fn eol_type_for_seen(eol_seen: u8) -> Option<i64> {
    if eol_seen & EOL_SEEN_LF != 0 {
        Some(0)
    } else if eol_seen & EOL_SEEN_CRLF != 0 {
        Some(1)
    } else if eol_seen & EOL_SEEN_CR != 0 {
        Some(2)
    } else {
        None
    }
}

/// The name a coding system takes once an eol convention is decided:
/// the subsidiary of an undecided-eol base, or itself.
/// SPEC is the candidate's spec (CODING_SYSTEM_SPEC), none for a name
/// that has none.
fn name_with_eol(
    interp: &Interpreter,
    coding: SymbolName,
    spec: Option<CodingSpec>,
    this_eol: u8,
) -> SymbolName {
    let Some(spec) = spec else {
        return coding;
    };
    if spec.eol_type_number().is_some() {
        return coding;
    }
    let base = spec.attrs().base_name();
    match eol_type_for_seen(this_eol) {
        Some(eol) => coding_variant_name(interp, &base, Some(eol)),
        None => coding,
    }
}

fn utf_16_category(category: usize) -> Option<bool> {
    match category {
        CODING_CATEGORY_UTF_16_BE | CODING_CATEGORY_UTF_16_BE_NOSIG => Some(false),
        CODING_CATEGORY_UTF_16_LE | CODING_CATEGORY_UTF_16_LE_NOSIG => Some(true),
        _ => None,
    }
}

/// coding.c detect_coding_system: the coding systems that may have
/// encoded SRC, in priority order (or just the best one), each named
/// with the eol convention detected for it.
pub(crate) fn detect_coding_system(
    interp: &Interpreter,
    src: &DetectSource,
    highest: bool,
    coding_system: Option<SymbolName>,
) -> Vec<SymbolName> {
    let requested = coding_system.unwrap_or_else(|| cached_symbol!("undecided").symbol());
    // setup_coding_system (coding_system, &coding): the coding id, found
    // once; its attributes and eol type are read through it.
    let id = interp.coding_id(&requested);
    let canonical = id.map_or(requested, |id| id.name);
    let coding_spec = id.map(|id| interp.coding_spec_at(id.spec));
    let attrs = coding_spec.map(CodingSpec::attrs);
    let base_category = attrs.map_or(CODING_CATEGORY_UNDECIDED, CodingAttrs::category);
    let requested_eol = coding_spec.and_then(CodingSpec::eol_type_number);
    let detector = Detector::new(interp);
    let categories = &detector.categories;
    let mut info = DetectInfo::default();
    let mut null_byte_found = false;
    // The candidates as (coding name, its spec) pairs.
    let mut val: Vec<(SymbolName, Option<CodingSpec>)> = Vec::new();

    if base_category == CODING_CATEGORY_UNDECIDED {
        let spec = undecided_spec(interp, attrs);
        let (head_ascii, null, eight_bit_found, _) =
            detector.head_scan(src, &spec, &mut info, false);
        null_byte_found = null;
        let mut category = CODING_CATEGORY_UNDECIDED;
        // `this', coding_categories + category: its name, and the category
        // whose id it is.
        let mut this: Option<SymbolName> = None;
        let mut this_category = CODING_CATEGORY_UNDECIDED;
        let mut i = 0usize;
        if null_byte_found || eight_bit_found || head_ascii < src.src_bytes || info.found != 0 {
            if head_ascii == src.src_bytes {
                // All bytes are 7-bit: only the ISO-2022 findings matter.
                while i < CODING_CATEGORY_RAW_TEXT {
                    category = categories.priorities[i];
                    this = categories.representative(category);
                    this_category = category;
                    if info.found & mask(category) != 0 {
                        break;
                    }
                    i += 1;
                }
            } else {
                if null_byte_found {
                    info.checked |= !MASK_UTF_16;
                    info.rejected |= !MASK_UTF_16;
                } else if spec.prefer_utf_8 && detect_utf_8(src, head_ascii, &mut info) {
                    info.checked |= !MASK_UTF_8;
                    info.rejected |= !MASK_UTF_8;
                }
                while i < CODING_CATEGORY_RAW_TEXT {
                    category = categories.priorities[i];
                    this = categories.representative(category);
                    this_category = category;
                    if this.is_none() {
                        info.rejected |= mask(category);
                    } else if category >= CODING_CATEGORY_RAW_TEXT {
                    } else if info.checked & mask(category) != 0 {
                        if highest && info.found & mask(category) != 0 {
                            break;
                        }
                    } else if detector.run_detector(category, src, head_ascii, attrs, &mut info)
                        && highest
                        && info.found & mask(category) != 0
                    {
                        if category == CODING_CATEGORY_UTF_16_AUTO {
                            category = if info.found & MASK_UTF_16_LE != 0 {
                                CODING_CATEGORY_UTF_16_LE
                            } else {
                                CODING_CATEGORY_UTF_16_BE
                            };
                        }
                        break;
                    }
                    i += 1;
                }
            }
        }

        if info.rejected & MASK_ANY == MASK_ANY || null_byte_found {
            info.found = MASK_RAW_TEXT;
            let name = "no-conversion".coding_symbol();
            val.push((name, interp.coding_spec(&name)));
        } else if info.rejected == 0 && info.found == 0 {
            info.found = MASK_ANY;
            val.extend(categories.candidate(CODING_CATEGORY_UNDECIDED));
        } else if highest {
            if info.found != 0 {
                info.found = mask(category);
                val.extend(this.map(|name| (name, categories.spec(this_category))));
            } else {
                for &category in &categories.priorities[..CODING_CATEGORY_RAW_TEXT] {
                    if info.rejected & mask(category) == 0 {
                        info.found = mask(category);
                        val.extend(categories.candidate(category));
                        break;
                    }
                }
            }
        } else {
            let unmasked = info.rejected | info.found;
            let mut found = 0;
            let mut unseen: Option<(SymbolName, Option<CodingSpec>)> = None;
            for &category in categories.priorities[..CODING_CATEGORY_RAW_TEXT]
                .iter()
                .rev()
            {
                if unmasked & mask(category) == 0 {
                    found |= mask(category);
                    if let Some(candidate) = categories.candidate(category) {
                        unseen = Some(candidate);
                    }
                }
            }
            val.extend(unseen);
            for &category in categories.priorities[..CODING_CATEGORY_RAW_TEXT]
                .iter()
                .rev()
            {
                if info.found & mask(category) != 0
                    && let Some(candidate) = categories.candidate(category)
                {
                    val.insert(0, candidate);
                }
            }
            info.found |= found;
        }
    } else if base_category == CODING_CATEGORY_UTF_8_AUTO {
        if detect_utf_8(src, 0, &mut info) {
            let category = if info.found & MASK_UTF_8_SIG != 0 {
                CODING_CATEGORY_UTF_8_SIG
            } else {
                CODING_CATEGORY_UTF_8_NOSIG
            };
            val.extend(categories.candidate(category));
        }
    } else if base_category == CODING_CATEGORY_UTF_16_AUTO {
        if detect_utf_16(src, &mut info) {
            let category = if info.found & MASK_UTF_16_LE != 0 {
                CODING_CATEGORY_UTF_16_LE
            } else if info.found & MASK_UTF_16_BE != 0 {
                CODING_CATEGORY_UTF_16_BE
            } else if info.rejected & MASK_UTF_16_LE_NOSIG != 0 {
                CODING_CATEGORY_UTF_16_BE_NOSIG
            } else {
                CODING_CATEGORY_UTF_16_LE_NOSIG
            };
            val.extend(categories.candidate(category));
        }
    } else {
        info.found = mask(base_category);
        val.push((canonical, coding_spec));
    }

    // Then detect the eol format where the coding system leaves it open.
    let bytes = src.internal_bytes();
    let (normal_eol, utf_16_be_eol, utf_16_le_eol) = match requested_eol {
        None => {
            let normal = if info.found & !MASK_UTF_16 != 0 {
                if null_byte_found {
                    EOL_SEEN_LF
                } else {
                    detect_eol(&bytes)
                }
            } else {
                EOL_SEEN_NONE
            };
            let be = if info.found & (MASK_UTF_16_BE | MASK_UTF_16_BE_NOSIG) != 0 {
                detect_eol_utf_16(&bytes, false)
            } else {
                EOL_SEEN_NONE
            };
            let le = if info.found & (MASK_UTF_16_LE | MASK_UTF_16_LE_NOSIG) != 0 {
                detect_eol_utf_16(&bytes, true)
            } else {
                EOL_SEEN_NONE
            };
            (normal, be, le)
        }
        Some(0) => (EOL_SEEN_LF, EOL_SEEN_LF, EOL_SEEN_LF),
        Some(1) => (EOL_SEEN_CRLF, EOL_SEEN_CRLF, EOL_SEEN_CRLF),
        Some(_) => (EOL_SEEN_CR, EOL_SEEN_CR, EOL_SEEN_CR),
    };
    let names: Vec<SymbolName> = val
        .into_iter()
        .map(|(name, spec)| {
            let category = spec.map_or(CODING_CATEGORY_UNDECIDED, |spec| spec.attrs().category());
            let this_eol = match utf_16_category(category) {
                Some(false) => utf_16_be_eol,
                Some(true) => utf_16_le_eol,
                None => normal_eol,
            };
            name_with_eol(interp, name, spec, this_eol)
        })
        .collect();
    if highest {
        names.into_iter().take(1).collect()
    } else {
        names
    }
}

/// What coding.c's detect_coding leaves behind for decode_coding_gap.
#[derive(Default)]
pub(crate) struct DetectOutcome {
    /// The coding system the text decodes with; None when nothing decided
    /// anything and the requested coding stands.
    pub(crate) found: Option<SymbolName>,
    /// coding->head_ascii was set (by undecided detection's head scan or
    /// check_ascii), with the eol bits seen then; None leaves both to
    /// decode_coding_gap's own check_ascii.
    pub(crate) eol_seen: Option<u8>,
    /// detect_coding_utf_8 accepted the source up to its end
    /// (detected_utf8_bytes == src_bytes).
    pub(crate) utf8_whole: bool,
    /// detected_utf8_chars, when it did.
    pub(crate) utf8_chars: usize,
    /// Each sequence it accepted was standard UTF-8 of a character the
    /// text view keeps as itself.
    pub(crate) utf8_standard: bool,
}

/// coding.c detect_coding, the decode-time detection: the coding system
/// the text decodes with (None when nothing decided anything, so the
/// requested coding stands).
pub(crate) fn detect_coding(
    interp: &Interpreter,
    src: &DetectSource,
    coding: &(impl CodingRef + ?Sized),
) -> Option<SymbolName> {
    detect_coding_outcome(interp, src, coding).found
}

/// check_ascii's eol bits over the ASCII head of SRC: only LF when
/// INHIBIT (`inhibit-eol-conversion', or a settled eol) holds.
fn check_ascii_eol(src: &DetectSource, inhibit: bool) -> u8 {
    let mut seen = EOL_SEEN_NONE;
    let units = &src.units;
    let mut i = 0;
    while let Some(c) = units.get(i) {
        if !(0..0x80).contains(&c) {
            break;
        }
        i += 1;
        if c == i32::from(b'\n') {
            seen |= EOL_SEEN_LF;
        } else if c == i32::from(b'\r') && !inhibit {
            if units.get(i) == Some(i32::from(b'\n')) {
                seen |= EOL_SEEN_CRLF;
                i += 1;
            } else {
                seen |= EOL_SEEN_CR;
            }
        }
    }
    seen
}

/// detect_coding with what it records for decode_coding_gap.
pub(crate) fn detect_coding_outcome(
    interp: &Interpreter,
    src: &DetectSource,
    coding: &(impl CodingRef + ?Sized),
) -> DetectOutcome {
    // The coding id the caller set up, whose attributes are read once.
    let Some(id) = interp.coding_id(coding) else {
        return DetectOutcome::default();
    };
    let Some(state) = interp.coding_system(&id) else {
        return DetectOutcome::default();
    };
    let detector = Detector::new(interp);
    let categories = &detector.categories;
    let coding_type = state.coding_type();
    // EQ (CODING_ATTR_TYPE (attrs), Qundecided), then the category.
    match coding_type {
        _ if coding_type.is(cached_symbol!("undecided")) => {}
        _ if state.category() == CODING_CATEGORY_UTF_8_AUTO => {
            // An auto-BOM utf-8: the BOM decides between the pair, after
            // check_ascii (whose eol bits the gap's fast path uses).
            let mut info = DetectInfo::default();
            let inhibit = truthy_var(interp, cached_symbol!("inhibit-eol-conversion"))
                || interp.coding_system_eol_type_value(&id).is_some();
            let mut outcome = DetectOutcome {
                eol_seen: Some(check_ascii_eol(src, inhibit)),
                ..DetectOutcome::default()
            };
            let Some(pair) = coding_attr_of(state, ":bom")
                .and_then(|bom| bom.cons_values())
                .and_then(|(sig, nosig)| Some((sig.symbol_cell()?, nosig.symbol_cell()?)))
            else {
                return outcome;
            };
            let ascii = src.units.iter().all(|unit| (0..0x80).contains(&unit));
            outcome.found = if ascii {
                Some(pair.1)
            } else if detect_utf_8(src, 0, &mut info) {
                outcome.utf8_whole = info.utf8_bytes == Some(src.units.len());
                outcome.utf8_chars = info.utf8_chars;
                outcome.utf8_standard = info.utf8_standard;
                Some(if info.found & MASK_UTF_8_SIG != 0 {
                    pair.0
                } else {
                    pair.1
                })
            } else {
                None
            };
            return outcome;
        }
        _ if state.category() == CODING_CATEGORY_UTF_16_AUTO => {
            let mut info = DetectInfo::default();
            let mut outcome = DetectOutcome {
                eol_seen: Some(EOL_SEEN_NONE),
                ..DetectOutcome::default()
            };
            let Some(pair) = coding_attr_of(state, ":bom")
                .and_then(|bom| bom.cons_values())
                .and_then(|(le, be)| Some((le.symbol_cell()?, be.symbol_cell()?)))
            else {
                return outcome;
            };
            if detect_utf_16(src, &mut info) {
                if info.found & MASK_UTF_16_LE != 0 {
                    outcome.found = Some(pair.0);
                } else if info.found & MASK_UTF_16_BE != 0 {
                    outcome.found = Some(pair.1);
                }
            }
            return outcome;
        }
        _ => return DetectOutcome::default(),
    }
    let spec = undecided_spec(interp, Some(state));
    let mut info = DetectInfo::default();
    let track_eol = !truthy_var(interp, cached_symbol!("disable-ascii-optimization"))
        && !truthy_var(interp, cached_symbol!("inhibit-eol-conversion"));
    let (head_ascii, null_byte_found, eight_bit_found, eol_seen) =
        detector.head_scan(src, &spec, &mut info, track_eol);
    let found = (|| {
        if !(null_byte_found || eight_bit_found || head_ascii < src.src_bytes || info.found != 0) {
            return None;
        }
        let mut category = CODING_CATEGORY_UNDECIDED;
        let mut this: Option<SymbolName> = None;
        let mut i = 0usize;
        if head_ascii == src.src_bytes {
            while i < CODING_CATEGORY_RAW_TEXT {
                category = categories.priorities[i];
                this = categories.representative(category);
                if info.found & mask(category) != 0 {
                    break;
                }
                i += 1;
            }
        } else {
            if null_byte_found {
                info.checked |= !MASK_UTF_16;
                info.rejected |= !MASK_UTF_16;
            } else if spec.prefer_utf_8 && detect_utf_8(src, head_ascii, &mut info) {
                info.checked |= !MASK_UTF_8;
                info.rejected |= !MASK_UTF_8;
            }
            while i < CODING_CATEGORY_RAW_TEXT {
                category = categories.priorities[i];
                this = categories.representative(category);
                if this.is_none() {
                    info.rejected |= mask(category);
                    i += 1;
                    continue;
                }
                if info.checked & mask(category) != 0 {
                    if info.found & mask(category) != 0 {
                        break;
                    }
                } else if detector.run_detector(
                    category,
                    src,
                    head_ascii,
                    categories.attrs(category),
                    &mut info,
                ) && info.found & mask(category) != 0
                {
                    break;
                }
                i += 1;
            }
        }
        if i < CODING_CATEGORY_RAW_TEXT {
            let this = this?;
            if category == CODING_CATEGORY_UTF_8_AUTO {
                if let Some((sig, nosig)) = categories
                    .attrs(category)
                    .and_then(|attrs| coding_attr_of(attrs, ":bom"))
                    .and_then(|bom| bom.cons_values())
                {
                    let pick = if info.found & MASK_UTF_8_SIG != 0 {
                        sig
                    } else {
                        nosig
                    };
                    return pick.symbol_cell().or(Some(this));
                }
                Some(this)
            } else if category == CODING_CATEGORY_UTF_16_AUTO {
                if let Some((le, be)) = categories
                    .attrs(category)
                    .and_then(|attrs| coding_attr_of(attrs, ":bom"))
                    .and_then(|bom| bom.cons_values())
                {
                    let pick = if info.found & MASK_UTF_16_LE != 0 {
                        Some(le)
                    } else if info.found & MASK_UTF_16_BE != 0 {
                        Some(be)
                    } else {
                        None
                    };
                    return pick.and_then(|value| value.symbol_cell());
                }
                Some(this)
            } else {
                Some(this)
            }
        } else if null_byte_found {
            Some("no-conversion".into())
        } else if info.rejected & MASK_ANY == MASK_ANY {
            Some(cached_symbol!("raw-text").symbol())
        } else if info.rejected != 0 {
            categories.priorities[..CODING_CATEGORY_RAW_TEXT]
                .iter()
                .find(|category| info.rejected & mask(**category) == 0)
                .and_then(|category| categories.representative(*category))
        } else {
            None
        }
    })();
    DetectOutcome {
        found,
        eol_seen: Some(eol_seen),
        utf8_whole: info.utf8_bytes == Some(src.units.len()),
        utf8_chars: info.utf8_chars,
        utf8_standard: info.utf8_standard,
    }
}
