//! fns.c:concat_to_string copies strings in their actual internal encoding.

use super::{Kind, LispError, StringError, StringObjectRef, StringProperties, Value};
use super::{StringAllocation, character_code, encode_character, string_overflow, validate_size};
use std::ptr;

fn visit_sequence(
    value: Value,
    mut visit: impl FnMut(Value) -> Result<(), LispError>,
) -> Result<(), LispError> {
    match value.kind() {
        Kind::Vector(vector) => {
            for item in vector.slots() {
                visit(item)?;
            }
            Ok(())
        }
        Kind::Nil | Kind::Cons(_) => value.visit_list_elements(visit),
        _ => Err(LispError::WrongTypeArgument("sequencep".into(), value)),
    }
}

struct Output {
    data: *mut u8,
    length: usize,
    filled: usize,
}

impl Output {
    #[inline(always)]
    fn extend(&mut self, bytes: &[u8]) {
        assert!(bytes.len() <= self.length - self.filled);
        if !bytes.is_empty() {
            // SAFETY: the constructor owns this fresh allocation, and the
            // checked range is disjoint from the input string/encoded word.
            unsafe {
                ptr::copy_nonoverlapping(bytes.as_ptr(), self.data.add(self.filled), bytes.len())
            };
        }
        self.filled += bytes.len();
    }

    fn byte(&mut self, byte: u8) {
        assert!(self.filled < self.length);
        // SAFETY: the constructor owns this fresh allocation, and the
        // checked offset lies within it.
        unsafe { *self.data.add(self.filled) = byte };
        self.filled += 1;
    }

    /// character.c:str_to_multibyte of a unibyte string's bytes: an ASCII
    /// byte as itself, any other as its raw-byte character's two bytes.
    fn unibyte_as_multibyte(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if byte < 0x80 {
                self.byte(byte);
            } else {
                self.byte(0xc0 + ((byte >> 6) & 1));
                self.byte(0x80 + (byte & 0x3f));
            }
        }
    }

    #[inline(always)]
    fn character(&mut self, code: u32, multibyte: bool) {
        if multibyte {
            let (encoded, width) = encode_character(code).expect("validated character");
            self.extend(&encoded[..width]);
        } else {
            self.extend(&[code as u8]);
        }
    }
}

/// composite.c:make_composition_value_copy: each `composition' value of
/// the plists of LIST (text_property_list's, so the source string's own
/// plists) replaced by a copy of its first cons.
fn make_composition_value_copy(list: Value) {
    let mut list = list;
    while let Some(cell) = list.cons_ref() {
        let plist = cell
            .car
            .get()
            .cons_ref()
            .and_then(|item| item.cdr.get().cons_ref())
            .and_then(|rest| rest.cdr.get().cons_ref())
            .map_or(Value::Nil, |rest| rest.car.get());
        crate::intervals::copy_composition_value(plist);
        list = cell.cdr.get();
    }
}

impl StringObjectRef {
    /// fns.c:concat_to_string.
    pub(crate) fn concatenate(args: &[Value]) -> Result<Self, StringError> {
        // Check types and compute total length in chars of arguments in
        // RESULT_LEN, length in bytes in RESULT_LEN_BYTE, and determine in
        // DEST_MULTIBYTE whether the result should be a multibyte string.
        // A string argument is read in place, as SCHARS, SBYTES and SDATA
        // read it: nothing here runs Lisp, stores into an argument or
        // collects before the result is filled.
        let mut result_len = 0usize;
        let mut result_len_byte = 0usize;
        let mut dest_multibyte = false;
        let mut some_unibyte = false;
        for &arg in args {
            let (len, arg_len_byte) = match arg.kind() {
                Kind::StringObject(string) => {
                    // As above, no store or collection while the state is
                    // read.
                    string.with_state(|state| {
                        if state.is_multibyte() {
                            dest_multibyte = true;
                        } else {
                            some_unibyte = true;
                        }
                        (state.len(), state.storage_bytes())
                    })
                }
                _ => {
                    // A list's full spine is checked before its
                    // characters, as Flength does in concat_to_string.
                    if matches!(arg.kind(), Kind::Cons(_)) {
                        arg.visit_list_elements(|_| Ok(()))?;
                    }
                    let mut count = 0usize;
                    let mut bytes = 0usize;
                    let mut flag = false;
                    visit_sequence(arg, |value| {
                        let code = character_code(value)?;
                        count += 1;
                        bytes = bytes
                            .checked_add(encode_character(code)?.1)
                            .ok_or_else(string_overflow)?;
                        flag |= (128..0x3fff80).contains(&code);
                        Ok(())
                    })?;
                    dest_multibyte |= flag;
                    (count, bytes)
                }
            };
            result_len = result_len.checked_add(len).ok_or_else(string_overflow)?;
            result_len_byte = result_len_byte
                .checked_add(arg_len_byte)
                .ok_or_else(string_overflow)?;
        }

        if dest_multibyte && some_unibyte {
            // Non-ASCII characters in unibyte strings take two bytes when
            // converted to multibyte -- count them and adjust the total.
            for &arg in args {
                if let Kind::StringObject(string) = arg.kind() {
                    // As above.
                    let nonascii = string.with_state(|state| {
                        (!state.is_multibyte()).then(|| {
                            let mut nonascii = 0usize;
                            for &byte in state.bytes() {
                                nonascii += usize::from(byte >> 7);
                            }
                            nonascii
                        })
                    });
                    if let Some(nonascii) = nonascii {
                        result_len_byte = result_len_byte
                            .checked_add(nonascii)
                            .ok_or_else(string_overflow)?;
                    }
                }
            }
        }

        if !dest_multibyte {
            result_len_byte = result_len;
        }

        validate_size(result_len_byte)?;
        // Each string argument with intervals, and where it goes.
        let mut textprops: Vec<(Value, usize)> = Vec::new();
        // Create the output object, and copy the contents of the args
        // into it.
        let result = Self::from_data(
            result_len_byte,
            result_len,
            dest_multibyte,
            StringAllocation::Ordinary,
            |data| {
                let mut bytes = Output {
                    data,
                    length: result_len_byte,
                    filled: 0,
                };
                let mut toindex = 0usize;
                for &arg in args {
                    match arg.kind() {
                        Kind::StringObject(string) => {
                            // As above; DATA is the result's new entry, no
                            // argument's.
                            string.with_state(|state| {
                                if state.props.has_intervals() {
                                    textprops.push((arg, toindex));
                                }
                                if state.is_multibyte() == dest_multibyte {
                                    // Between strings of the same kind, copy
                                    // fast.
                                    bytes.extend(state.bytes());
                                } else {
                                    // Copy a single-byte string to a
                                    // multibyte string.
                                    bytes.unibyte_as_multibyte(state.bytes());
                                }
                                toindex += state.len();
                            });
                        }
                        Kind::Vector(vector) => {
                            for item in vector.slots() {
                                bytes.character(
                                    character_code(item).expect("validated character"),
                                    dest_multibyte,
                                );
                                toindex += 1;
                            }
                        }
                        _ => {
                            let mut tail = arg;
                            while let Some(cell) = tail.cons_ref() {
                                bytes.character(
                                    character_code(cell.car.get()).expect("validated character"),
                                    dest_multibyte,
                                );
                                toindex += 1;
                                tail = cell.cdr.get();
                            }
                        }
                    }
                }
                // Every byte counted above was written, whatever the
                // sequences held; compared by value, so that the message
                // of a failure does not hold the writer in memory.
                let (filled, length) = (bytes.filled, bytes.length);
                assert_eq!(filled, length);
                debug_assert_eq!(toindex, result_len);
                StringProperties::default()
            },
        )?;
        // fns.c:concat_to_string: each argument's text_property_list added
        // to the result where the argument went, a composition value
        // copied where the previous argument with properties ended there.
        if !textprops.is_empty() {
            let mut last_to_end = None;
            let mut props = StringProperties::default();
            for (arg, to) in textprops {
                let Kind::StringObject(state) = arg.kind() else {
                    unreachable!("a string argument");
                };
                let (list, len) = {
                    let state = state.borrow();
                    let list = match state.props.intervals() {
                        Some(intervals) => crate::intervals::text_property_list(
                            intervals,
                            0,
                            state.len(),
                            Value::Nil,
                        )?,
                        None => Value::Nil,
                    };
                    (list, state.len())
                };
                if last_to_end == Some(to) {
                    make_composition_value_copy(list);
                }
                crate::intervals::add_string_text_properties_from_list(
                    &mut props, result_len, list, to,
                )?;
                last_to_end = Some(to + len);
            }
            result.borrow_mut().props = props;
        }
        Ok(result)
    }
}
