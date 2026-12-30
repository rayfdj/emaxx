use super::coding::coding_attr;
use super::{CodingAttrs, CodingSpec};
use crate::lisp::types::{CharTableRef, Kind, SharedText, Value};

fn symbol(name: &str) -> Value {
    Value::Symbol(name.into())
}

/// The plist coding.c's syms_of_coding hands `define-coding-system-internal'
/// for its two C-defined systems, with the `:ascii-compatible-p' and
/// `:category' entries Fdefine_coding_system_internal prepends.
fn c_defined_coding_plist(name: &str) -> Value {
    let (category, mnemonic, coding_type, tail): (&str, i64, &str, Vec<Value>) = match name {
        "no-conversion" => (
            "coding-category-raw-text",
            i64::from(b'='),
            "raw-text",
            vec![
                symbol(":default-char"),
                Value::Integer(0),
                symbol(":for-unibyte"),
                Value::T,
                symbol(":docstring"),
                Value::String(SharedText::from_host_str(
                    "Do no conversion.\n\nWhen you visit a file with this coding, the file is \
                     read into a\nunibyte buffer as is, thus each byte of a file is treated as \
                     a\ncharacter.",
                )),
                symbol(":eol-type"),
                symbol("unix"),
            ],
        ),
        _ => (
            "coding-category-undecided",
            i64::from(b'-'),
            "undecided",
            vec![
                symbol(":charset-list"),
                Value::list([symbol("ascii")]),
                symbol(":for-unibyte"),
                Value::Nil,
                symbol(":docstring"),
                Value::String(SharedText::from_host_str(
                    "No conversion on encoding, automatic conversion on decoding.",
                )),
                symbol(":eol-type"),
                Value::Nil,
            ],
        ),
    };
    Value::list(
        [
            symbol(":ascii-compatible-p"),
            Value::T,
            symbol(":category"),
            symbol(category),
            symbol(":name"),
            symbol(name),
            symbol(":mnemonic"),
            Value::Integer(mnemonic),
            symbol(":coding-type"),
            symbol(coding_type),
            symbol(":ascii-compatible-p"),
            Value::T,
        ]
        .into_iter()
        .chain(tail),
    )
}

/// syntax.c:init_syntax_once.  The shared code conses are the actual Lisp
/// descriptors, including their observable identity across syntax tables.
pub(super) fn initial_syntax_table(codes: Value) -> CharTableRef {
    let Kind::Vector(codes) = codes.kind() else {
        unreachable!()
    };
    let code = |index| codes.get(index).expect("syntax code");
    let table = CharTableRef::new(
        Value::Symbol(cached_symbol!("syntax-table").symbol()),
        code(0),
        0,
    );
    for ch in 0..32 {
        table.set(ch, code(1));
    }
    table.set(127, code(1));
    for ch in [' ', '\t', '\n', '\r', '\u{c}'] {
        table.set(ch as u32, code(0));
    }
    for (start, end) in [('a', 'z'), ('A', 'Z'), ('0', '9')] {
        for ch in start as u32..=end as u32 {
            table.set(ch, code(2));
        }
    }
    for ch in ['$', '%'] {
        table.set(ch as u32, code(2));
    }
    for (ch, class, matching) in [
        ('(', 4, ')'),
        (')', 5, '('),
        ('[', 4, ']'),
        (']', 5, '['),
        ('{', 4, '}'),
        ('}', 5, '{'),
    ] {
        table.set(
            ch as u32,
            Value::cons(Value::Integer(class), Value::Integer(matching as i64)),
        );
    }
    // GNU creates separate conses for these two initial entries.
    for (ch, class) in [('"', 7), ('\\', 9)] {
        table.set(ch as u32, Value::cons(Value::Integer(class), Value::Nil));
    }
    for ch in "_-+*/&|<>=".chars() {
        table.set(ch as u32, code(3));
    }
    for ch in ".,;:?!#@~^'`".chars() {
        table.set(ch as u32, code(1));
    }
    table.set_range(128, 0x3fffff, code(2));
    table
}

/// coding.c's syms_of_coding: Fdefine_coding_system_internal's
/// attribute vectors and the specs Vcoding_system_hash_table holds under
/// each name, in definition order, for the two systems it defines,
/// `no-conversion' with eol type `unix' and then `undecided' with its
/// three subsidiaries.  Every other coding system
/// comes from international/mule-conf.el and language/*.el.  The two
/// share one argument array, so `undecided' keeps no-conversion's
/// :default-char attribute 0 and its :ascii-compatible-p t.
pub(super) fn builtin_coding_systems() -> Vec<(crate::lisp::types::SymbolName, CodingSpec)> {
    let attributes = |name: &str, mnemonic: u8, coding_type: &str, charset_list, safe: u8| {
        let attrs = CodingAttrs::make();
        attrs.set(coding_attr::BASE_NAME, symbol(name));
        attrs.set(coding_attr::MNEMONIC, Value::Integer(i64::from(mnemonic)));
        attrs.set(coding_attr::TYPE, symbol(coding_type));
        attrs.set(coding_attr::CHARSET_LIST, charset_list);
        // make_uninit_string (max_charset_id + 1), 255 but at the ids of
        // the charset list: ascii's 0 for `undecided', none for nil.
        attrs.set(
            coding_attr::SAFE_CHARSETS,
            Value::StringObject(crate::lisp::types::StringObjectRef::from_unibyte(vec![
                safe,
            ])),
        );
        attrs.set(coding_attr::ASCII_COMPAT, Value::T);
        attrs.set(coding_attr::DEFAULT_CHAR, Value::Integer(0));
        attrs.set(coding_attr::PLIST, c_defined_coding_plist(name));
        attrs
    };
    let no_conversion = attributes("no-conversion", b'=', "raw-text", Value::Nil, 255);
    no_conversion.set(coding_attr::FOR_UNIBYTE, Value::T);
    no_conversion.set(
        coding_attr::CATEGORY,
        Value::Integer(super::coding::CODING_CATEGORY_RAW_TEXT as i64),
    );
    let undecided = attributes(
        "undecided",
        b'-',
        "undecided",
        Value::list([Value::Integer(0)]),
        0,
    );
    undecided.set(
        coding_attr::CATEGORY,
        Value::Integer(super::coding::CODING_CATEGORY_UNDECIDED as i64),
    );
    // coding.c:12292: the inhibit attributes are 0, so the
    // `inhibit-null-byte-detection' and `inhibit-iso-escape-detection'
    // variables decide.
    undecided.set(
        coding_attr::UNDECIDED_INHIBIT_NULL_BYTE_DETECTION,
        Value::Integer(0),
    );
    undecided.set(
        coding_attr::UNDECIDED_INHIBIT_ISO_ESCAPE_DETECTION,
        Value::Integer(0),
    );
    let spec = |attrs, name: &'static str, eol_type| {
        (
            name,
            CodingSpec::make(attrs, Value::list([symbol(name)]), eol_type),
        )
    };
    let named = [
        spec(no_conversion, "no-conversion", symbol("unix")),
        spec(undecided, "undecided-unix", symbol("unix")),
        spec(undecided, "undecided-dos", symbol("dos")),
        spec(undecided, "undecided-mac", symbol("mac")),
        spec(
            undecided,
            "undecided",
            Value::vector([
                symbol("undecided-unix"),
                symbol("undecided-dos"),
                symbol("undecided-mac"),
            ]),
        ),
    ];
    named
        .into_iter()
        .map(|(name, spec)| (crate::lisp::types::SymbolName::intern_str(name), spec))
        .collect()
}
