//! coding.c's coding system objects: Fdefine_coding_system_internal's
//! argument checks and attribute vector, Fcoding_system_put,
//! Fdefine_coding_system_alias and the checks CHECK_CODING_SYSTEM and
//! CHECK_CODING_SYSTEM_GET_SPEC make through Fcheck_coding_system.

use super::*;
use crate::lisp::eval::CodingAttrs;
use crate::lisp::eval::coding::coding_attr;
use crate::lisp::eval::coding::{
    CODING_CATEGORY_BIG5, CODING_CATEGORY_CCL, CODING_CATEGORY_CHARSET, CODING_CATEGORY_EMACS_MULE,
    CODING_CATEGORY_ISO_7, CODING_CATEGORY_ISO_7_ELSE, CODING_CATEGORY_ISO_7_TIGHT,
    CODING_CATEGORY_ISO_8_1, CODING_CATEGORY_ISO_8_2, CODING_CATEGORY_ISO_8_ELSE,
    CODING_CATEGORY_NAMES, CODING_CATEGORY_RAW_TEXT, CODING_CATEGORY_SJIS,
    CODING_CATEGORY_UNDECIDED, CODING_CATEGORY_UTF_8_AUTO, CODING_CATEGORY_UTF_8_NOSIG,
    CODING_CATEGORY_UTF_8_SIG, CODING_CATEGORY_UTF_16_AUTO, CODING_CATEGORY_UTF_16_BE,
    CODING_CATEGORY_UTF_16_BE_NOSIG, CODING_CATEGORY_UTF_16_LE, CODING_CATEGORY_UTF_16_LE_NOSIG,
    ISO_FLAG_FULL_SUPPORT, ISO_FLAG_LOCKING_SHIFT, ISO_FLAG_SEVEN_BITS, ISO_FLAG_SINGLE_SHIFT,
};
use crate::lisp::primitives::coding::charset_table::charset_info;
use crate::lisp::types::Kind;

// coding.c `enum define_coding_system_arg_index'.
const ARG_NAME: usize = 0;
const ARG_MNEMONIC: usize = 1;
const ARG_CODING_TYPE: usize = 2;
const ARG_CHARSET_LIST: usize = 3;
const ARG_ASCII_COMPATIBLE_P: usize = 4;
const ARG_DECODE_TRANSLATION_TABLE: usize = 5;
const ARG_ENCODE_TRANSLATION_TABLE: usize = 6;
const ARG_POST_READ_CONVERSION: usize = 7;
const ARG_PRE_WRITE_CONVERSION: usize = 8;
const ARG_DEFAULT_CHAR: usize = 9;
const ARG_FOR_UNIBYTE: usize = 10;
const ARG_PLIST: usize = 11;
const ARG_EOL_TYPE: usize = 12;
const ARG_MAX: usize = 13;
const ARG_CCL_MAX: usize = 16;
const ARG_ISO2022_MAX: usize = 17;
const ARG_UTF8_MAX: usize = 14;
const ARG_UTF16_MAX: usize = 15;
const ARG_UNDECIDED_MAX: usize = 16;

/// XSYMBOL of a value CHECK_SYMBOL passed: the symbol itself, nil and t
/// as theirs, a positioned symbol's bare one while enabled.  The
/// coding system table is an `eq' one, which finds a positioned symbol
/// the same way.
fn symbol_object(interp: &Interpreter, value: &Value) -> Option<crate::lisp::types::SymbolName> {
    crate::lisp::primitives::lisp_symbol_identity(interp, *value)
}

/// CHECK_SYMBOL.
fn check_symbol(interp: &Interpreter, value: &Value) -> Result<(), LispError> {
    symbol_object(interp, value)
        .map(|_| ())
        .ok_or_else(|| wrong_type_argument("symbolp", *value))
}

/// A translation table argument: a char-table, a cons or a symbol.
fn check_translation_table(interp: &Interpreter, value: &Value) -> Result<(), LispError> {
    if matches!(value.kind(), Kind::CharTable(_) | Kind::Cons(_)) {
        return Ok(());
    }
    check_symbol(interp, value)
}

/// The mnemonic argument: a string's first character, else
/// CHECK_CHARACTER.
fn check_mnemonic(value: &Value) -> Result<i64, LispError> {
    if let Some(text) = string_like(value) {
        return Ok(text
            .text
            .chars()
            .next()
            .map_or(0, |c| i64::from(u32::from(c))));
    }
    check_character(value).map(i64::from)
}

/// coding.c Fcheck_coding_system: a pending `coding-system-define-form'
/// is cleared and evaluated through safe_eval first; CODING-SYSTEM itself
/// when it is a coding system, else `coding-system-error'.
pub(crate) fn check_coding_system(
    interp: &mut Interpreter,
    coding_system: &Value,
    env: &mut Env,
) -> Result<Value, LispError> {
    // Fget's CHECK_SYMBOL, then the property of XSYMBOL's cell.
    let bare = crate::lisp::primitives::check_symbol(interp, *coding_system)?;
    let symbol = symbol_object(interp, &bare).expect("a symbol CHECK_SYMBOL passed");
    let define_form = interp
        .get_property_of_symbol_value(bare, cached_symbol!("coding-system-define-form"))
        .unwrap_or(Value::Nil);
    if !define_form.is_nil() {
        interp.put_symbol_property_on(
            &symbol,
            cached_symbol!("coding-system-define-form").symbol(),
            Value::Nil,
        );
        interp.safe_funcall(
            Value::Symbol(cached_symbol!("eval").symbol()),
            &[define_form],
            env,
        )?;
    }
    if crate::lisp::primitives::coding::coding_system_p(interp, coding_system) {
        return Ok(*coding_system);
    }
    Err(crate::lisp::primitives::coding::coding_system_error(
        *coding_system,
    ))
}

/// CHECK_CODING_SYSTEM_GET_SPEC: X's spec, after Fcheck_coding_system
/// when the table has none.
pub(crate) fn checked_coding_spec(
    interp: &mut Interpreter,
    x: &Value,
    env: &mut Env,
) -> Result<crate::lisp::eval::CodingSpec, LispError> {
    // Fgethash (X, Vcoding_system_hash_table): X's own word, else (a
    // positioned symbol) its bare symbol's.
    let lookup = |interp: &Interpreter| {
        interp.coding_spec_of_key(*x).or_else(|| {
            symbol_object(interp, x).and_then(|symbol| interp.coding_spec_symbol(&symbol))
        })
    };
    if let Some(spec) = lookup(interp) {
        return Ok(spec);
    }
    check_coding_system(interp, x, env)?;
    lookup(interp).ok_or_else(|| wrong_type_argument("coding-system-p", *x))
}

/// CHECK_CODING_SYSTEM.
fn check_coding_system_macro(
    interp: &mut Interpreter,
    x: &Value,
    env: &mut Env,
) -> Result<(), LispError> {
    if symbol_object(interp, x).is_some_and(|symbol| interp.has_coding_system_symbol(&symbol)) {
        return Ok(());
    }
    if check_coding_system(interp, x, env)?.is_nil() {
        return Err(wrong_type_argument("coding-system-p", *x));
    }
    Ok(())
}

/// A :bom argument of utf-8 or utf-16: nil, t, or a cons of two coding
/// systems.
fn check_bom(interp: &mut Interpreter, bom: &Value, env: &mut Env) -> Result<(), LispError> {
    if bom.is_nil() || matches!(bom.kind(), Kind::T) {
        return Ok(());
    }
    let (with, without) = bom
        .cons_values()
        .ok_or_else(|| wrong_type_argument("consp", *bom))?;
    check_coding_system_macro(interp, &with, env)?;
    check_coding_system_macro(interp, &without, env)
}

/// check_integer_range (VALUE, FROM, TO).
fn check_integer_range(value: Value, from: i64, to: i64) -> Result<i64, LispError> {
    let Some(n) = value.integer_value() else {
        return Err(wrong_type_argument("integerp", value));
    };
    if (from..=to).contains(&n) {
        Ok(n)
    } else {
        Err(LispError::SignalValue(Value::list([
            Value::symbol("args-out-of-range"),
            value,
            Value::Integer(from),
            Value::Integer(to),
        ])))
    }
}

/// CHECK_CHARSET_GET_CHARSET (X, charset): the id, dimension, ISO final
/// byte, emacs-mule id, ASCII compatibility and name of the charset the
/// symbol X names.
struct CheckedCharset {
    id: usize,
    dimension: u32,
    iso_final: bool,
    emacs_mule_id: bool,
    ascii_compatible: bool,
    name: crate::lisp::types::SymbolName,
}

fn checked_charset(interp: &Interpreter, x: &Value) -> Result<CheckedCharset, LispError> {
    let charset = charset_info(interp, x).ok_or_else(|| wrong_type_argument("charsetp", *x))?;
    Ok(charset_fields(charset))
}

fn charset_fields(
    charset: &crate::lisp::primitives::coding::charset_table::Charset,
) -> CheckedCharset {
    CheckedCharset {
        id: charset.id,
        dimension: charset.dimension,
        iso_final: charset.iso_final.is_some(),
        emacs_mule_id: charset.emacs_mule_id.is_some(),
        ascii_compatible: crate::lisp::primitives::coding::charset_info_ascii_compatible_p(charset),
        name: charset.name,
    }
}

/// CHARSET_FROM_ID (ID)'s fields.
fn charset_of_id(interp: &Interpreter, id: usize) -> CheckedCharset {
    charset_fields(interp.charset_from_id(id))
}

/// The charset id a fixnum of a charset list holds (XFIXNAT).
fn list_id(value: Value) -> usize {
    value
        .integer_value()
        .and_then(|id| usize::try_from(id).ok())
        .expect("a checked charset list holds charset ids")
}

/// The elements of a proper list, as list_length walks it.
fn list_elements(list: &Value) -> Result<Vec<Value>, LispError> {
    list.to_vec()
        .map_err(|_| wrong_type_argument("listp", *list))
}

/// error ("Dimension of charset %s is not one/two").
fn check_dimension(charset: &CheckedCharset, dimension: u32) -> Result<(), LispError> {
    if charset.dimension == dimension {
        return Ok(());
    }
    Err(LispError::Signal(format!(
        "Dimension of charset {} is not {}",
        charset.name.name_text(),
        if dimension == 1 { "one" } else { "two" }
    )))
}

/// A unibyte string of BYTES (make_uninit_string, then SSET).
fn unibyte_string(bytes: Vec<u8>) -> Value {
    Value::StringObject(crate::lisp::types::StringObjectRef::from_unibyte(bytes))
}

/// Fdefine_coding_system_internal's CODING_ATTR_CHARSET_VALIDS of a
/// `charset' coding: a vector of 256 elements, each nil (the byte is
/// invalid), the id of the one charset whose first byte it is, or a list
/// of such ids, those of smaller dimension first; a charset's
/// ASCII compatibility makes the coding's.
fn charset_valids(interp: &Interpreter, attrs: CodingAttrs, charset_list: Value) -> Value {
    let valids = crate::lisp::types::VectorRef::filled(256, Value::Nil);
    let dimension_of = |id: Value| interp.charset_from_id(list_id(id)).dimension;
    let mut tail = charset_list;
    while let Some((id, next)) = tail.cons_values() {
        let charset = interp.charset_from_id(list_id(id));
        let dim = charset.dimension;
        if crate::lisp::primitives::coding::charset_info_ascii_compatible_p(charset) {
            attrs.set(coding_attr::ASCII_COMPAT, Value::T);
        }
        let range = charset
            .code_space
            .as_ref()
            .and_then(|bounds| bounds.get(dim as usize - 1))
            .copied();
        if let Some((min, max)) = range {
            for i in min as usize..=(max as usize).min(255) {
                let tmp = valids.get(i).unwrap_or(Value::Nil);
                let tmp = if tmp.is_nil() {
                    id
                } else if tmp.integer_value().is_some() {
                    if dim < dimension_of(tmp) {
                        Value::list([id, tmp])
                    } else {
                        Value::list([tmp, id])
                    }
                } else {
                    let mut tmp2 = tmp;
                    while let Some((other, rest)) = tmp2.cons_values() {
                        if dim < dimension_of(other) {
                            break;
                        }
                        tmp2 = rest;
                    }
                    match tmp2.cons_values() {
                        // nconc2 (tmp, list1 (XCAR (tail))).
                        None => {
                            let mut last = tmp;
                            while let Some((_, rest)) = last.cons_values() {
                                if rest.cons_values().is_none() {
                                    break;
                                }
                                last = rest;
                            }
                            let _ = last.set_cdr(Value::list([id]));
                        }
                        Some((other, rest)) => {
                            let _ = tmp2.set_cdr(Value::cons(other, rest));
                            let _ = tmp2.set_car(id);
                        }
                    }
                    tmp
                };
                valids.set(i, tmp);
            }
        }
        tail = next;
    }
    Value::Vector(valids)
}

/// coding.c Fdefine_coding_system_internal.
pub(crate) fn define_coding_system_internal(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut Env,
) -> Result<Value, LispError> {
    let short_args = || {
        LispError::SignalValue(Value::cons(
            Value::symbol("wrong-number-of-arguments"),
            Value::cons(
                Value::symbol("define-coding-system-internal"),
                Value::Integer(args.len() as i64),
            ),
        ))
    };
    if args.len() < ARG_MAX {
        return Err(short_args());
    }
    let attrs = CodingAttrs::make();

    let name_value = args[ARG_NAME];
    let name_symbol = symbol_object(interp, &name_value)
        .ok_or_else(|| wrong_type_argument("symbolp", name_value))?;
    attrs.set(coding_attr::BASE_NAME, Value::Symbol(name_symbol));

    let mnemonic = check_mnemonic(&args[ARG_MNEMONIC])?;
    attrs.set(coding_attr::MNEMONIC, Value::Integer(mnemonic));

    let coding_type_value = args[ARG_CODING_TYPE];
    let coding_type_symbol = symbol_object(interp, &coding_type_value)
        .ok_or_else(|| wrong_type_argument("symbolp", coding_type_value))?;
    attrs.set(coding_attr::TYPE, Value::Symbol(coding_type_symbol));
    // EQ (coding_type, Qcharset) and the others: the type's name when
    // the symbol is one of theirs, none otherwise.
    let coding_type = crate::lisp::eval::coding::coding_type_name(coding_type_symbol);

    let invalid_charset_list = || LispError::Signal("Invalid charset-list".into());
    let charset_arg = args[ARG_CHARSET_LIST];
    let mut max_charset_id = 0;
    let charset_list = match symbol_object(interp, &charset_arg) {
        Some(symbol) => {
            // The symbols `iso-2022' and `emacs-mule' stand for those
            // lists of charset ids; any other symbol (nil included) has
            // no elements.
            let list = if symbol.is(cached_symbol!("iso-2022")) {
                if coding_type != "iso-2022" {
                    return Err(invalid_charset_list());
                }
                interp.iso_2022_charset_list_value()
            } else if symbol.is(cached_symbol!("emacs-mule")) {
                if coding_type != "emacs-mule" {
                    return Err(invalid_charset_list());
                }
                interp.emacs_mule_charset_list
            } else {
                charset_arg
            };
            let mut tail = list;
            while let Some((id, rest)) = tail.cons_values() {
                let id = id
                    .integer_value()
                    .filter(|id| (0..i64::from(i32::MAX)).contains(id))
                    .ok_or_else(invalid_charset_list)?;
                max_charset_id = max_charset_id.max(id as usize);
                tail = rest;
            }
            list
        }
        None => {
            let copy =
                crate::lisp::primitives::sequences::copy_sequence_value(interp, &charset_arg)?;
            let mut tail = copy;
            while let Some((charset, rest)) = tail.cons_values() {
                let charset = checked_charset(interp, &charset)?;
                let unhandled = match coding_type {
                    "iso-2022" => !charset.iso_final,
                    "emacs-mule" => !charset.emacs_mule_id,
                    _ => false,
                };
                if unhandled {
                    return Err(crate::lisp::primitives::values::doprnt_error(
                        interp,
                        "Can't handle charset `{}'",
                        &[&charset.name.name_text()],
                    ));
                }
                tail.set_car(Value::Integer(charset.id as i64))?;
                max_charset_id = max_charset_id.max(charset.id);
                tail = rest;
            }
            copy
        }
    };
    attrs.set(coding_attr::CHARSET_LIST, charset_list);

    let mut safe_charsets = vec![255u8; max_charset_id + 1];
    let mut tail = charset_list;
    while let Some((id, rest)) = tail.cons_values() {
        safe_charsets[list_id(id)] = 0;
        tail = rest;
    }
    attrs.set(coding_attr::SAFE_CHARSETS, unibyte_string(safe_charsets));

    attrs.set(coding_attr::ASCII_COMPAT, args[ARG_ASCII_COMPATIBLE_P]);

    let decode_table = args[ARG_DECODE_TRANSLATION_TABLE];
    check_translation_table(interp, &decode_table)?;
    attrs.set(coding_attr::DECODE_TBL, decode_table);
    let encode_table = args[ARG_ENCODE_TRANSLATION_TABLE];
    check_translation_table(interp, &encode_table)?;
    attrs.set(coding_attr::ENCODE_TBL, encode_table);
    let post_read = args[ARG_POST_READ_CONVERSION];
    check_symbol(interp, &post_read)?;
    attrs.set(coding_attr::POST_READ, post_read);
    let pre_write = args[ARG_PRE_WRITE_CONVERSION];
    check_symbol(interp, &pre_write)?;
    attrs.set(coding_attr::PRE_WRITE, pre_write);
    let default_char = if args[ARG_DEFAULT_CHAR].is_nil() {
        u32::from(b' ')
    } else {
        check_character(&args[ARG_DEFAULT_CHAR])?
    };
    attrs.set(
        coding_attr::DEFAULT_CHAR,
        Value::Integer(i64::from(default_char)),
    );
    if !args[ARG_FOR_UNIBYTE].is_nil() {
        attrs.set(coding_attr::FOR_UNIBYTE, Value::T);
    }
    let plist = args[ARG_PLIST];
    if !plist.is_nil() && plist.cons_values().is_none() {
        return Err(wrong_type_argument("listp", plist));
    }
    attrs.set(coding_attr::PLIST, plist);

    let category = match coding_type {
        "charset" => {
            let valids = charset_valids(interp, attrs, charset_list);
            attrs.set(coding_attr::CHARSET_VALIDS, valids);
            CODING_CATEGORY_CHARSET
        }
        "ccl" => {
            if args.len() < ARG_CCL_MAX {
                return Err(short_args());
            }
            let (decoder, encoder, valids) = ccl_coding_args(interp, args)?;
            attrs.set(coding_attr::CCL_DECODER, decoder);
            attrs.set(coding_attr::CCL_ENCODER, encoder);
            attrs.set(coding_attr::CCL_VALIDS, valids);
            CODING_CATEGORY_CCL
        }
        "utf-16" => {
            attrs.set(coding_attr::ASCII_COMPAT, Value::Nil);
            if args.len() < ARG_UTF16_MAX {
                return Err(short_args());
            }
            let bom = args[13];
            check_bom(interp, &bom, env)?;
            attrs.set(coding_attr::UTF_BOM, bom);
            let endian_value = args[14];
            let endian = symbol_object(interp, &endian_value)
                .ok_or_else(|| wrong_type_argument("symbolp", endian_value))?;
            let big = if endian_value.is_nil() || endian.is(cached_symbol!("big")) {
                true
            } else if endian.is(cached_symbol!("little")) {
                false
            } else {
                let endian = endian.name_text();
                return Err(LispError::Signal(format!("Invalid endian: {endian}")));
            };
            attrs.set(
                coding_attr::UTF_16_ENDIAN,
                Value::Symbol(
                    if big {
                        cached_symbol!("big")
                    } else {
                        cached_symbol!("little")
                    }
                    .symbol(),
                ),
            );
            match bom.kind() {
                Kind::Cons(_) => CODING_CATEGORY_UTF_16_AUTO,
                Kind::Nil if big => CODING_CATEGORY_UTF_16_BE_NOSIG,
                Kind::Nil => CODING_CATEGORY_UTF_16_LE_NOSIG,
                _ if big => CODING_CATEGORY_UTF_16_BE,
                _ => CODING_CATEGORY_UTF_16_LE,
            }
        }
        "iso-2022" => {
            if args.len() < ARG_ISO2022_MAX {
                return Err(short_args());
            }
            let initial =
                crate::lisp::primitives::sequences::copy_sequence_value(interp, &args[13])?;
            let Kind::Vector(designations) = initial.kind() else {
                return Err(wrong_type_argument("vectorp", initial));
            };
            for index in 0..designations.len().min(4) {
                let designation = designations.get(index).unwrap_or(Value::Nil);
                if designation.is_nil() {
                    designations.set(index, Value::Integer(-1));
                    continue;
                }
                let charset = checked_charset(interp, &designation)?;
                designations.set(index, Value::Integer(charset.id as i64));
                if index == 0 && charset.ascii_compatible {
                    attrs.set(coding_attr::ASCII_COMPAT, Value::T);
                }
            }
            let reg_usage = args[14];
            let (reg94, reg96) = reg_usage
                .cons_values()
                .ok_or_else(|| wrong_type_argument("consp", reg_usage))?;
            for usage in [reg94, reg96] {
                if !matches!(usage.kind(), Kind::Integer(_)) {
                    return Err(wrong_type_argument("fixnump", usage));
                }
            }
            let request =
                crate::lisp::primitives::sequences::copy_sequence_value(interp, &args[15])?;
            let mut tail = request;
            while let Some((element, rest)) = tail.cons_values() {
                let (charset, register) = element
                    .cons_values()
                    .ok_or_else(|| wrong_type_argument("consp", element))?;
                let id = checked_charset(interp, &charset)?.id;
                check_integer_range(register, 0, 3)?;
                // XSETCAR (val, make_fixnum (id)): the copy shares the
                // argument's element conses.
                element.set_car(Value::Integer(id as i64))?;
                tail = rest;
            }
            let flags = args[16];
            let Some(flags) = flags.integer_value().filter(|flags| *flags >= 0) else {
                return Err(wrong_type_argument("wholenump", flags));
            };
            let full_support = charset_arg.is_key(cached_symbol!("iso-2022"));
            let flags = (flags & i64::from(i32::MAX)) as u32
                | if full_support {
                    ISO_FLAG_FULL_SUPPORT
                } else {
                    0
                };
            attrs.set(coding_attr::ISO_INITIAL, initial);
            attrs.set(coding_attr::ISO_USAGE, reg_usage);
            attrs.set(coding_attr::ISO_REQUEST, request);
            attrs.set(coding_attr::ISO_FLAGS, Value::Integer(i64::from(flags)));
            crate::lisp::primitives::coding::setup_iso_safe_charsets(interp, attrs);
            let category = if flags & ISO_FLAG_SEVEN_BITS != 0 {
                if flags & (ISO_FLAG_LOCKING_SHIFT | ISO_FLAG_SINGLE_SHIFT) != 0 {
                    CODING_CATEGORY_ISO_7_ELSE
                } else if full_support {
                    CODING_CATEGORY_ISO_7
                } else {
                    CODING_CATEGORY_ISO_7_TIGHT
                }
            } else {
                let id = designations
                    .get(1)
                    .and_then(|id| id.integer_value())
                    .unwrap_or(-1);
                if flags & ISO_FLAG_LOCKING_SHIFT != 0 || full_support || id < 0 {
                    CODING_CATEGORY_ISO_8_ELSE
                } else if charset_of_id(interp, id as usize).dimension == 1 {
                    CODING_CATEGORY_ISO_8_1
                } else {
                    CODING_CATEGORY_ISO_8_2
                }
            };
            if !matches!(category, CODING_CATEGORY_ISO_8_1 | CODING_CATEGORY_ISO_8_2) {
                attrs.set(coding_attr::ASCII_COMPAT, Value::Nil);
            }
            category
        }
        "emacs-mule" => {
            if charset_arg.is_key(cached_symbol!("emacs-mule")) {
                attrs.set(coding_attr::EMACS_MULE_FULL, Value::T);
            }
            attrs.set(coding_attr::ASCII_COMPAT, Value::T);
            CODING_CATEGORY_EMACS_MULE
        }
        "shift-jis" | "big5" => {
            let ids = list_elements(&charset_list)?;
            let shift_jis = coding_type == "shift-jis";
            let counts_ok = if shift_jis {
                matches!(ids.len(), 3 | 4)
            } else {
                ids.len() == 2
            };
            if !counts_ok {
                return Err(LispError::Signal(
                    if shift_jis {
                        "There should be three or four charsets"
                    } else {
                        "There should be just two charsets"
                    }
                    .into(),
                ));
            }
            let dimensions: &[u32] = if shift_jis { &[1, 1, 2, 2] } else { &[1, 2] };
            for (index, (id, dimension)) in ids.iter().zip(dimensions).enumerate() {
                let charset = charset_of_id(interp, list_id(*id));
                check_dimension(&charset, *dimension)?;
                if index == 0 && charset.ascii_compatible {
                    attrs.set(coding_attr::ASCII_COMPAT, Value::T);
                }
            }
            if shift_jis {
                interp.sjis_coding_system = name_symbol;
                CODING_CATEGORY_SJIS
            } else {
                interp.big5_coding_system = name_symbol;
                CODING_CATEGORY_BIG5
            }
        }
        "raw-text" => {
            attrs.set(coding_attr::ASCII_COMPAT, Value::T);
            CODING_CATEGORY_RAW_TEXT
        }
        "utf-8" => {
            if args.len() < ARG_UTF8_MAX {
                return Err(short_args());
            }
            let bom = args[13];
            check_bom(interp, &bom, env)?;
            attrs.set(coding_attr::UTF_BOM, bom);
            if bom.is_nil() {
                attrs.set(coding_attr::ASCII_COMPAT, Value::T);
            }
            match bom.kind() {
                Kind::Cons(_) => CODING_CATEGORY_UTF_8_AUTO,
                Kind::Nil => CODING_CATEGORY_UTF_8_NOSIG,
                _ => CODING_CATEGORY_UTF_8_SIG,
            }
        }
        "undecided" => {
            if args.len() < ARG_UNDECIDED_MAX {
                return Err(short_args());
            }
            attrs.set(coding_attr::UNDECIDED_INHIBIT_NULL_BYTE_DETECTION, args[13]);
            attrs.set(
                coding_attr::UNDECIDED_INHIBIT_ISO_ESCAPE_DETECTION,
                args[14],
            );
            attrs.set(coding_attr::UNDECIDED_PREFER_UTF_8, args[15]);
            CODING_CATEGORY_UNDECIDED
        }
        _ => {
            let coding_type = coding_type_symbol.name_text();
            return Err(LispError::Signal(format!(
                "Invalid coding system type: {coding_type}"
            )));
        }
    };

    attrs.set(coding_attr::CATEGORY, Value::Integer(category as i64));
    // The plist gains `:category' and then `:ascii-compatible-p' in front.
    let plist = Value::cons(
        Value::symbol(":category"),
        Value::cons(
            Value::symbol(CODING_CATEGORY_NAMES[category]),
            attrs.get(coding_attr::PLIST),
        ),
    );
    attrs.set(
        coding_attr::PLIST,
        Value::cons(
            Value::symbol(":ascii-compatible-p"),
            Value::cons(attrs.get(coding_attr::ASCII_COMPAT), plist),
        ),
    );
    let eol_type = args[ARG_EOL_TYPE];
    if !(eol_type.is_nil()
        || eol_type.is_key(cached_symbol!("unix"))
        || eol_type.is_key(cached_symbol!("dos"))
        || eol_type.is_key(cached_symbol!("mac")))
    {
        return Err(LispError::Signal("Invalid eol-type".into()));
    }
    interp.define_coding_system(name_symbol, attrs, eol_type);
    Ok(Value::Nil)
}

/// Fdefine_coding_system_internal's arguments of a `ccl' coding: the
/// decoder and the encoder, each a CCL program (CHECK_CCL_PROGRAM, a
/// vector copied), and CODING_ATTR_CCL_VALIDS, a string of 256 bytes,
/// 1 for each valid byte (a byte or a (FROM . TO) range of them) and 0
/// for the others.
fn ccl_coding_args(
    interp: &Interpreter,
    args: &[Value],
) -> Result<(Value, Value, Value), LispError> {
    let program = |value: &Value| -> Result<Value, LispError> {
        if !crate::lisp::primitives::ccl::ccl_program_p(interp, value) {
            return Err(LispError::WrongTypeArgument("cclp".into(), *value));
        }
        Ok(match value.kind() {
            Kind::Vector(vector) => Value::vector(vector.slots()),
            _ => *value,
        })
    };
    let decoder = program(&args[13])?;
    let encoder = program(&args[14])?;
    let mut valids = vec![0u8; 256];
    let mut tail = args[15];
    while let Kind::Cons(cell) = tail.kind() {
        let val = cell.car.get();
        let (from, to) = match val.kind() {
            Kind::Integer(byte) => {
                if !(0..=255).contains(&byte) {
                    return Err(LispError::SignalValue(Value::list([
                        Value::symbol("args-out-of-range"),
                        val,
                        Value::Integer(0),
                        Value::Integer(255),
                    ])));
                }
                (byte, byte)
            }
            Kind::Cons(range) => {
                let from = check_integer_range(range.car.get(), 0, 255)?;
                (from, check_integer_range(range.cdr.get(), from, 255)?)
            }
            _ => return Err(LispError::WrongTypeArgument("consp".into(), val)),
        };
        for byte in from..=to {
            valids[byte as usize] = 1;
        }
        tail = cell.cdr.get();
    }
    Ok((decoder, encoder, unibyte_string(valids)))
}

/// coding.c Fcoding_system_put: the attribute PROP stands for, when it
/// is one of those `define-coding-system' sets, then the plist.
pub(crate) fn coding_system_put(
    interp: &mut Interpreter,
    coding_system: &Value,
    prop: &Value,
    val: &Value,
    env: &mut Env,
) -> Result<Value, LispError> {
    let spec = checked_coding_spec(interp, coding_system, env)?;
    let attrs = spec.attrs();
    let mut val = *val;
    if prop.is_key(cached_symbol!(":mnemonic")) {
        val = Value::Integer(check_mnemonic(&val)?);
        attrs.set(coding_attr::MNEMONIC, val);
    } else if prop.is_key(cached_symbol!(":default-char")) {
        if val.is_nil() {
            val = Value::Integer(i64::from(b' '));
        } else {
            check_character(&val)?;
        }
        attrs.set(coding_attr::DEFAULT_CHAR, val);
    } else if prop.is_key(cached_symbol!(":decode-translation-table")) {
        check_translation_table(interp, &val)?;
        attrs.set(coding_attr::DECODE_TBL, val);
    } else if prop.is_key(cached_symbol!(":encode-translation-table")) {
        check_translation_table(interp, &val)?;
        attrs.set(coding_attr::ENCODE_TBL, val);
    } else if prop.is_key(cached_symbol!(":post-read-conversion")) {
        check_symbol(interp, &val)?;
        attrs.set(coding_attr::POST_READ, val);
    } else if prop.is_key(cached_symbol!(":pre-write-conversion")) {
        check_symbol(interp, &val)?;
        attrs.set(coding_attr::PRE_WRITE, val);
    } else if prop.is_key(cached_symbol!(":ascii-compatible-p")) {
        attrs.set(coding_attr::ASCII_COMPAT, val);
    }
    let plist = attrs.get(coding_attr::PLIST);
    let plist = super::collections::plist_put_eq(interp, plist, *prop, val, env)?;
    attrs.set(coding_attr::PLIST, plist);
    Ok(val)
}

/// coding.c Fdefine_coding_system_alias.
pub(crate) fn define_coding_system_alias(
    interp: &mut Interpreter,
    alias: &Value,
    coding_system: &Value,
    env: &mut Env,
) -> Result<Value, LispError> {
    let alias =
        symbol_object(interp, alias).ok_or_else(|| wrong_type_argument("symbolp", *alias))?;
    let spec = checked_coding_spec(interp, coding_system, env)?;
    interp.define_coding_system_alias(alias, spec)?;
    Ok(Value::Nil)
}
