use super::*;
use crate::lisp::primitives::coding::charset_table as table;
use crate::lisp::types::CharTableRef;
use crate::lisp::types::Kind;

/// Fdelq (make_fixnum (ID), LIST): LIST without its cells holding ID.
fn list_delq_id(list: Value, id: i64) -> Value {
    let mut head = list;
    let mut prev: Option<Value> = None;
    let mut tail = list;
    while let Some((item, next)) = tail.cons_values() {
        if item.integer_value() == Some(id) {
            match prev {
                Some(prev) => {
                    let _ = prev.set_cdr(next);
                }
                None => head = next,
            }
        } else {
            prev = Some(tail);
        }
        tail = next;
    }
    head
}

/// AREF (ATTRIBUTES, INDEX) of a charset's attribute vector.
fn attribute_slot(attributes: Value, index: usize) -> Option<Value> {
    match attributes.kind() {
        Kind::Vector(slots) => slots.get(index),
        _ => None,
    }
}

// coding.c `enum coding_category', in order.
pub(crate) const CODING_CATEGORY_ISO_7: usize = 0;
pub(crate) const CODING_CATEGORY_ISO_7_TIGHT: usize = 1;
pub(crate) const CODING_CATEGORY_ISO_8_1: usize = 2;
pub(crate) const CODING_CATEGORY_ISO_8_2: usize = 3;
pub(crate) const CODING_CATEGORY_ISO_7_ELSE: usize = 4;
pub(crate) const CODING_CATEGORY_ISO_8_ELSE: usize = 5;
pub(crate) const CODING_CATEGORY_UTF_8_AUTO: usize = 6;
pub(crate) const CODING_CATEGORY_UTF_8_NOSIG: usize = 7;
pub(crate) const CODING_CATEGORY_UTF_8_SIG: usize = 8;
pub(crate) const CODING_CATEGORY_UTF_16_AUTO: usize = 9;
pub(crate) const CODING_CATEGORY_UTF_16_BE: usize = 10;
pub(crate) const CODING_CATEGORY_UTF_16_LE: usize = 11;
pub(crate) const CODING_CATEGORY_UTF_16_BE_NOSIG: usize = 12;
pub(crate) const CODING_CATEGORY_UTF_16_LE_NOSIG: usize = 13;
pub(crate) const CODING_CATEGORY_CHARSET: usize = 14;
pub(crate) const CODING_CATEGORY_SJIS: usize = 15;
pub(crate) const CODING_CATEGORY_BIG5: usize = 16;
pub(crate) const CODING_CATEGORY_CCL: usize = 17;
pub(crate) const CODING_CATEGORY_EMACS_MULE: usize = 18;
pub(crate) const CODING_CATEGORY_RAW_TEXT: usize = 19;
pub(crate) const CODING_CATEGORY_UNDECIDED: usize = 20;
pub(crate) const CODING_CATEGORY_COUNT: usize = 21;

/// The Lisp symbols of `coding-category-list', by category index.
pub(crate) const CODING_CATEGORY_NAMES: [&str; CODING_CATEGORY_COUNT] = [
    "coding-category-iso-7",
    "coding-category-iso-7-tight",
    "coding-category-iso-8-1",
    "coding-category-iso-8-2",
    "coding-category-iso-7-else",
    "coding-category-iso-8-else",
    "coding-category-utf-8-auto",
    "coding-category-utf-8",
    "coding-category-utf-8-sig",
    "coding-category-utf-16-auto",
    "coding-category-utf-16-be",
    "coding-category-utf-16-le",
    "coding-category-utf-16-be-nosig",
    "coding-category-utf-16-le-nosig",
    "coding-category-charset",
    "coding-category-sjis",
    "coding-category-big5",
    "coding-category-ccl",
    "coding-category-emacs-mule",
    "coding-category-raw-text",
    "coding-category-undecided",
];

// coding.h CODING_ISO_FLAG_*.
pub(crate) const ISO_FLAG_LONG_FORM: u32 = 0x0001;
pub(crate) const ISO_FLAG_RESET_AT_EOL: u32 = 0x0002;
pub(crate) const ISO_FLAG_RESET_AT_CNTL: u32 = 0x0004;
pub(crate) const ISO_FLAG_SEVEN_BITS: u32 = 0x0008;
pub(crate) const ISO_FLAG_LOCKING_SHIFT: u32 = 0x0010;
pub(crate) const ISO_FLAG_SINGLE_SHIFT: u32 = 0x0020;
pub(crate) const ISO_FLAG_DESIGNATION: u32 = 0x0040;
pub(crate) const ISO_FLAG_REVISION: u32 = 0x0080;
pub(crate) const ISO_FLAG_DIRECTION: u32 = 0x0100;
pub(crate) const ISO_FLAG_INIT_AT_BOL: u32 = 0x0200;
pub(crate) const ISO_FLAG_DESIGNATE_AT_BOL: u32 = 0x0400;
pub(crate) const ISO_FLAG_SAFE: u32 = 0x0800;
pub(crate) const ISO_FLAG_LATIN_EXTRA: u32 = 0x1000;
pub(crate) const ISO_FLAG_COMPOSITION: u32 = 0x2000;
pub(crate) const ISO_FLAG_USE_ROMAN: u32 = 0x8000;
pub(crate) const ISO_FLAG_USE_OLDJIS: u32 = 0x10000;
pub(crate) const ISO_FLAG_LEVEL_4: u32 = 0x20000;
pub(crate) const ISO_FLAG_FULL_SUPPORT: u32 = 0x100000;

/// The coding types, in Fdefine_coding_system_internal's order of EQ
/// tests.
const CODING_TYPES: [crate::lisp::types::symbols::SymbolKey; 10] = [
    cached_symbol!("charset"),
    cached_symbol!("ccl"),
    cached_symbol!("utf-16"),
    cached_symbol!("iso-2022"),
    cached_symbol!("emacs-mule"),
    cached_symbol!("shift-jis"),
    cached_symbol!("big5"),
    cached_symbol!("raw-text"),
    cached_symbol!("utf-8"),
    cached_symbol!("undecided"),
];

/// EQ (TYPE, Qcharset) and the others of setup_coding_system and
/// Fdefine_coding_system_internal: the type's name when TYPE is one of
/// their symbols, an empty name otherwise.
pub(crate) fn coding_type_name(coding_type: SymbolName) -> &'static str {
    crate::lisp::types::symbols::SymbolKey::position_in(&CODING_TYPES, &coding_type)
        .map_or("", |index| CODING_TYPES[index].name())
}

/// What a conversion names a coding system by: its symbol, the key of
/// Vcoding_system_hash_table; the coding id already found; or the name
/// of one C names by a string (`intern ("undecided")'), a literal, looked
/// up through the symbol interned under it.
pub(crate) trait CodingRef {
    /// CODING_SYSTEM_SPEC, by index.
    fn coding_spec_index_in(&self, interp: &Interpreter) -> Option<usize>;
    /// The coding id this names (`Interpreter::coding_id').
    fn coding_id_in(&self, interp: &Interpreter) -> Option<CodingId>;
    /// The coding system's symbol, as an error's data or a variable's
    /// value holds it: a symbol itself, a name's interned symbol (C's
    /// `intern ("...")').
    fn coding_symbol(&self) -> SymbolName;
    /// `coding_symbol' as a Lisp object.
    fn coding_value(&self) -> Value {
        Value::Symbol(self.coding_symbol())
    }
}

impl CodingRef for str {
    #[inline]
    fn coding_spec_index_in(&self, interp: &Interpreter) -> Option<usize> {
        interp.coding_spec_index(self)
    }

    fn coding_id_in(&self, interp: &Interpreter) -> Option<CodingId> {
        interp.coding_id_symbol(&SymbolName::find(self)?)
    }

    fn coding_symbol(&self) -> SymbolName {
        SymbolName::intern_str(self)
    }
}

/// A coding system symbol, the key of Vcoding_system_hash_table itself,
/// as C holds a coding system: an uninterned symbol or a private
/// obarray's is its own coding system or none, whatever its name.
impl CodingRef for SymbolName {
    #[inline]
    fn coding_spec_index_in(&self, interp: &Interpreter) -> Option<usize> {
        interp.coding_spec_index_symbol(self)
    }

    #[inline]
    fn coding_id_in(&self, interp: &Interpreter) -> Option<CodingId> {
        interp.coding_id_symbol(self)
    }

    #[inline]
    fn coding_symbol(&self) -> SymbolName {
        *self
    }
}

/// coding.c's coding id, as setup_coding_system finds it once: the spec
/// the hash table holds for a coding system symbol, and the symbol whose
/// name the conversion reads, the first name of that spec
/// (`coding_system_canonical_name_symbol').
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CodingId {
    pub(crate) spec: usize,
    pub(crate) name: SymbolName,
}

impl CodingRef for CodingId {
    #[inline]
    fn coding_spec_index_in(&self, _interp: &Interpreter) -> Option<usize> {
        Some(self.spec)
    }

    #[inline]
    fn coding_id_in(&self, _interp: &Interpreter) -> Option<CodingId> {
        Some(*self)
    }

    #[inline]
    fn coding_symbol(&self) -> SymbolName {
        self.name
    }
}

impl std::fmt::Display for CodingId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.name.with_name_str(|name| f.write_str(name))
    }
}

/// What names a charset to the registry's readers: its symbol (charset.c's
/// Vcharset_hash_table is an `eq' table), or the name of one C names by
/// a string, a literal, looked up through the symbol interned under it.
pub(crate) trait CharsetRef {
    fn charset_symbol(&self) -> Option<SymbolName>;

    /// The key Vcharset_hash_table is looked up by: the symbol's word.
    #[inline]
    fn charset_key(&self) -> Option<Value> {
        self.charset_symbol().map(Value::Symbol)
    }
}

impl CharsetRef for SymbolName {
    #[inline]
    fn charset_symbol(&self) -> Option<SymbolName> {
        Some(*self)
    }
}

impl CharsetRef for str {
    #[inline]
    fn charset_symbol(&self) -> Option<SymbolName> {
        SymbolName::find(self)
    }
}

impl CharsetRef for crate::lisp::types::symbols::SymbolKey {
    #[inline]
    fn charset_symbol(&self) -> Option<SymbolName> {
        Some(self.symbol())
    }
}

impl CharsetRef for Value {
    /// A symbol (nil and t among them) as itself, anything else none.
    #[inline]
    fn charset_symbol(&self) -> Option<SymbolName> {
        match self.kind() {
            crate::lisp::types::Kind::Nil => Some(SymbolName::intern_str("nil")),
            crate::lisp::types::Kind::T => Some(SymbolName::intern_str("t")),
            crate::lisp::types::Kind::Symbol(symbol) => Some(symbol),
            _ => None,
        }
    }

    /// SYMBOLP: a symbol (nil and t among them) is its own key.
    #[inline]
    fn charset_key(&self) -> Option<Value> {
        self.is_symbol().then_some(*self)
    }
}

/// coding.h's `enum coding_attr_index': the slots of a coding system's
/// attribute vector, coding_attr_last_index of them.
pub(crate) mod coding_attr {
    pub(crate) const BASE_NAME: usize = 0;
    pub(crate) const MNEMONIC: usize = 2;
    pub(crate) const TYPE: usize = 3;
    pub(crate) const CHARSET_LIST: usize = 4;
    pub(crate) const ASCII_COMPAT: usize = 5;
    pub(crate) const DECODE_TBL: usize = 6;
    pub(crate) const ENCODE_TBL: usize = 7;
    pub(crate) const POST_READ: usize = 9;
    pub(crate) const PRE_WRITE: usize = 10;
    pub(crate) const DEFAULT_CHAR: usize = 11;
    pub(crate) const FOR_UNIBYTE: usize = 12;
    pub(crate) const PLIST: usize = 13;
    pub(crate) const CATEGORY: usize = 14;
    pub(crate) const SAFE_CHARSETS: usize = 15;
    pub(crate) const CHARSET_VALIDS: usize = 16;
    pub(crate) const CCL_DECODER: usize = 17;
    pub(crate) const CCL_ENCODER: usize = 18;
    pub(crate) const CCL_VALIDS: usize = 19;
    pub(crate) const ISO_INITIAL: usize = 20;
    pub(crate) const ISO_USAGE: usize = 21;
    pub(crate) const ISO_REQUEST: usize = 22;
    pub(crate) const ISO_FLAGS: usize = 23;
    pub(crate) const UTF_BOM: usize = 24;
    pub(crate) const UTF_16_ENDIAN: usize = 25;
    pub(crate) const EMACS_MULE_FULL: usize = 26;
    pub(crate) const UNDECIDED_INHIBIT_NULL_BYTE_DETECTION: usize = 27;
    pub(crate) const UNDECIDED_INHIBIT_ISO_ESCAPE_DETECTION: usize = 28;
    pub(crate) const UNDECIDED_PREFER_UTF_8: usize = 29;
    pub(crate) const LAST_INDEX: usize = 30;
}

/// coding.c's attribute vector of a coding system (CODING_ID_ATTRS), a
/// Lisp vector in coding_attr_index order that
/// Fdefine_coding_system_internal makes, shared by the spec of the
/// system, its eol subsidiaries' specs and through them every alias.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CodingAttrs(crate::lisp::types::VectorRef);

impl CodingAttrs {
    /// make_nil_vector (coding_attr_last_index).
    pub(crate) fn make() -> Self {
        Self(crate::lisp::types::VectorRef::filled(
            coding_attr::LAST_INDEX,
            Value::Nil,
        ))
    }

    #[inline]
    pub(crate) fn value(self) -> Value {
        Value::Vector(self.0)
    }

    /// AREF (attrs, INDEX).
    #[inline]
    pub(crate) fn get(self, index: usize) -> Value {
        self.0.get(index).unwrap_or(Value::Nil)
    }

    /// ASET (attrs, INDEX, VALUE).
    #[inline]
    pub(crate) fn set(self, index: usize, value: Value) {
        self.0.set(index, value);
    }

    /// CODING_ATTR_BASE_NAME.
    pub(crate) fn base_name(self) -> SymbolName {
        self.get(coding_attr::BASE_NAME)
            .symbol_cell()
            .expect("a coding system's base name is a symbol")
    }

    /// CODING_ATTR_TYPE.
    pub(crate) fn coding_type(self) -> SymbolName {
        self.get(coding_attr::TYPE)
            .symbol_cell()
            .expect("a coding system's type is a symbol")
    }

    /// The name of CODING_ATTR_TYPE (attrs) as `coding_type_name' gives it.
    pub(crate) fn type_name(self) -> &'static str {
        coding_type_name(self.coding_type())
    }

    /// EQ (CODING_ATTR_TYPE (attrs), Qtype), the type's key.
    pub(crate) fn type_is(self, key: crate::lisp::types::symbols::SymbolKey) -> bool {
        self.coding_type().is(key)
    }

    /// XFIXNUM (CODING_ATTR_CATEGORY (attrs)).
    pub(crate) fn category(self) -> usize {
        self.get(coding_attr::CATEGORY)
            .integer_value()
            .and_then(|category| usize::try_from(category).ok())
            .expect("a coding system's category is an index")
    }

    /// XFIXNUM (CODING_ATTR_MNEMONIC (attrs)).
    pub(crate) fn mnemonic(self) -> i64 {
        self.get(coding_attr::MNEMONIC).integer_value().unwrap_or(0)
    }

    /// XFIXNUM (CODING_ATTR_DEFAULT_CHAR (attrs)).
    pub(crate) fn default_char(self) -> u32 {
        self.get(coding_attr::DEFAULT_CHAR)
            .integer_value()
            .and_then(|c| u32::try_from(c).ok())
            .unwrap_or(u32::from(b' '))
    }

    /// SAFE_CHARSET_P's register: CODING_ATTR_SAFE_CHARSETS' byte at the
    /// charset id ID, none past its end or at 255.
    pub(crate) fn safe_charset_register(self, id: usize) -> Option<u8> {
        let Kind::StringObject(string) = self.get(coding_attr::SAFE_CHARSETS).kind() else {
            return None;
        };
        string
            .borrow()
            .bytes()
            .get(id)
            .copied()
            .filter(|reg| *reg != 255)
    }

    /// XFIXNUM (AREF (attrs, coding_attr_iso_flags)).
    pub(crate) fn iso_flags(self) -> u32 {
        self.get(coding_attr::ISO_FLAGS)
            .integer_value()
            .map_or(0, |flags| flags as u32)
    }

    /// The charset ids CODING_ATTR_CHARSET_LIST holds.
    pub(crate) fn charset_ids(self) -> impl Iterator<Item = usize> {
        let mut tail = self.get(coding_attr::CHARSET_LIST);
        std::iter::from_fn(move || {
            let (id, next) = tail.cons_values()?;
            tail = next;
            usize::try_from(id.integer_value()?).ok()
        })
    }
}

/// coding.c's spec vector [ATTRS ALIASES EOL-TYPE] of a name
/// Fdefine_coding_system_internal defines, an alias's hash entry being
/// its target's spec itself.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CodingSpec(crate::lisp::types::VectorRef);

impl CodingSpec {
    /// make_uninit_vector (3) filled with ATTRS, ALIASES and EOL_TYPE.
    pub(crate) fn make(attrs: CodingAttrs, aliases: Value, eol_type: Value) -> Self {
        Self(crate::lisp::types::VectorRef::allocate(vec![
            attrs.value(),
            aliases,
            eol_type,
        ]))
    }

    /// The spec vector VALUE is, if it is a vector of three slots.
    #[inline]
    pub(crate) fn of(value: Value) -> Option<Self> {
        match value.kind() {
            Kind::Vector(slots) if slots.len() == 3 => Some(Self(slots)),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn value(self) -> Value {
        Value::Vector(self.0)
    }

    /// AREF (spec, 0).
    #[inline]
    pub(crate) fn attrs(self) -> CodingAttrs {
        match self.0.get(0).map(Value::kind) {
            Some(Kind::Vector(attrs)) => CodingAttrs(attrs),
            _ => unreachable!("a coding system spec holds its attribute vector"),
        }
    }

    /// AREF (spec, 1): the names of the spec, the one it was defined as
    /// first, which Fdefine_coding_system_alias extends in place.
    #[inline]
    pub(crate) fn aliases(self) -> Value {
        self.0.get(1).unwrap_or(Value::Nil)
    }

    /// AREF (spec, 2): the symbol `unix', `dos' or `mac', or the vector
    /// of the three subsidiaries an undecided eol type detects between.
    #[inline]
    pub(crate) fn eol_type(self) -> Value {
        self.0.get(2).unwrap_or(Value::Nil)
    }

    /// The eol type as Fcoding_system_eol_type numbers it, None when it
    /// is the vector of subsidiaries.
    pub(crate) fn eol_type_number(self) -> Option<i64> {
        let eol_type = self.eol_type();
        // VECTORP (eol_type): the subsidiaries of an undecided eol.
        if let Kind::Vector(_) = eol_type.kind() {
            return None;
        }
        if eol_type.is_key(cached_symbol!("unix")) {
            Some(0)
        } else if eol_type.is_key(cached_symbol!("dos")) {
            Some(1)
        } else if eol_type.is_key(cached_symbol!("mac")) {
            Some(2)
        } else {
            None
        }
    }
}

impl Interpreter {
    /// CHARSET_FROM_ID: the struct charset at ID in charset_table.
    #[inline]
    pub(crate) fn charset_from_id(
        &self,
        id: usize,
    ) -> &crate::lisp::primitives::coding::charset_table::Charset {
        &self.charset_table[id]
    }

    /// The charset an ISO-2022 designation names: DIMENSION (1 or 2), the
    /// 94/96 flavor and the final byte, through the table
    /// `define-charset-internal' and `declare-equiv-charset' fill.
    pub fn iso_charset_for(
        &self,
        dimension: i64,
        chars_96: bool,
        final_char: u8,
    ) -> Option<SymbolName> {
        self.iso_charset(
            dimension,
            if chars_96 { 96 } else { 94 },
            u32::from(final_char),
        )
    }

    /// CHARSET_SYMBOL_ID's walk: the charset CHARSET stands for in
    /// Vcharset_hash_table, an alias's target.
    pub(crate) fn charset_canonical_name(
        &self,
        charset: &(impl CharsetRef + ?Sized),
    ) -> Option<SymbolName> {
        self.charset_canonical(charset)
    }

    /// CHARSET_ATTR_NAME (CHARSET_SYMBOL_ATTRIBUTES (CHARSET)): the name
    /// of the charset CHARSET (a name or an alias) stands for.
    pub(crate) fn charset_canonical(
        &self,
        charset: &(impl CharsetRef + ?Sized),
    ) -> Option<SymbolName> {
        let attributes = self.charset_key_attributes(charset.charset_key()?)?;
        attribute_slot(attributes, table::ATTR_NAME)?.charset_symbol()
    }

    /// CHARSET_SYMBOL_ATTRIBUTES: Fgethash (SYMBOL, Vcharset_hash_table),
    /// the attribute vector of the charset SYMBOL names or aliases.
    #[inline]
    pub(crate) fn charset_symbol_attributes(&self, symbol: SymbolName) -> Option<Value> {
        self.charset_key_attributes(Value::Symbol(symbol))
    }

    /// Fgethash (KEY, Vcharset_hash_table) of a KEY that is a symbol.
    #[inline]
    fn charset_key_attributes(&self, key: Value) -> Option<Value> {
        let table = self.charset_hash_table();
        // hashfn_eq of a bare symbol.
        let hash =
            crate::lisp::primitives::reduce_hash_code(crate::lisp::primitives::hashfn_eq_bare(key));
        let mut slot = table.first_in_bucket(hash);
        while let Ok(index) = usize::try_from(slot) {
            let (stored, attributes) = table.entry(index)?;
            if stored.word() == key.word() {
                return Some(attributes);
            }
            slot = table.next_in_bucket(index);
        }
        None
    }

    pub(crate) fn has_charset(&self, charset: &(impl CharsetRef + ?Sized)) -> bool {
        self.charset_canonical(charset).is_some()
    }

    /// CHARSET_FROM_ID: the name of the charset whose id is ID.
    pub(crate) fn charset_name_of_id(&self, id: i64) -> Option<SymbolName> {
        self.charset_table
            .get(usize::try_from(id).ok()?)
            .map(|charset| charset.name)
    }

    /// CHARSET_SYMBOL_ID: the id of the charset CHARSET (a name or an
    /// alias) names.
    #[inline]
    pub(crate) fn charset_id(&self, charset: &(impl CharsetRef + ?Sized)) -> Option<i64> {
        let attributes = self.charset_key_attributes(charset.charset_key()?)?;
        attribute_slot(attributes, table::ATTR_ID)?.integer_value()
    }

    /// Fdefine_charset_internal's hash_put and charset_table entry: NAME
    /// (a known name or alias keeps its id, its hash value replaced by
    /// ATTRIBUTES; a new one gets the next id) with its struct charset
    /// made from DEFINITION and ATTRIBUTES, ATTRIBUTES' id set.
    pub(crate) fn register_charset(
        &mut self,
        name: SymbolName,
        definition: &table::CharsetDefinition,
        attributes: Value,
    ) -> (i64, bool) {
        let hash_table = self.charset_hash_table();
        let key = Value::Symbol(name);
        let hash = crate::lisp::primitives::standard_hash_code(
            self,
            crate::lisp::eval::RuntimeHashTest::Eq,
            &key,
        );
        let mut slot = hash_table.first_in_bucket(hash);
        let mut found = None;
        while let Ok(index) = usize::try_from(slot) {
            let Some((stored, old)) = hash_table.entry(index) else {
                break;
            };
            if stored.word() == key.word() {
                found = Some((index, old));
                break;
            }
            slot = hash_table.next_in_bucket(index);
        }
        let (id, new_definition) = match found {
            Some((index, old)) => {
                // id = CHARSET_SYMBOL_ID (name); set_hash_value_slot.
                hash_table.set_value(index, attributes);
                let id = attribute_slot(old, table::ATTR_ID)
                    .and_then(|id| id.integer_value())
                    .expect("a charset's attributes hold its id");
                (id, false)
            }
            None => {
                // hash_put; id = charset_table_used++.
                hash_table.insert(hash, key, attributes);
                (self.charset_table.len() as i64, true)
            }
        };
        if let Kind::Vector(slots) = attributes.kind() {
            slots.set(table::ATTR_ID, Value::Integer(id));
        }
        // charset_table[id] = charset: a definition leaves the charset
        // ununified (charset.unified_p = 0).
        let index = usize::try_from(id).expect("a charset id is an index");
        let charset = table::Charset::new(index, name, definition, attributes, false);
        if index == self.charset_table.len() {
            self.charset_table.push(charset);
        } else {
            self.charset_table[index] = charset;
        }
        (id, new_definition)
    }

    /// The rest of Fdefine_charset_internal once the charset (and a map
    /// charset's map) is in: ISO_CHARSET_TABLE and Viso_2022_charset_list,
    /// Vemacs_mule_charset_list, and for a new name `charset-list' (NAME,
    /// args[charset_arg_name], itself) and the ordered list.
    pub(crate) fn finish_charset_definition(
        &mut self,
        name: SymbolName,
        id: i64,
        new_definition: bool,
        definition: &table::CharsetDefinition,
    ) {
        let canonical = self.charset_canonical(&name).unwrap_or(name);
        let supplementary = definition.supplementary_p;
        let dimension = definition.dimension;
        let iso_chars_96 = definition.code_space[1] - definition.code_space[0] + 1 == 96;
        let iso_final = definition
            .iso_final
            .and_then(|value| u32::try_from(value).ok());
        let emacs_mule = definition.emacs_mule_id.is_some();
        if let Some(final_char) = iso_final {
            self.declare_iso_charset(
                dimension,
                if iso_chars_96 { 96 } else { 94 },
                final_char,
                canonical,
            );
            if new_definition {
                // Viso_2022_charset_list = nconc2 (Viso_2022_charset_list,
                // list1i (id)): the list keeps its first cons.
                self.iso_2022_charset_list = crate::lisp::primitives::values::nconc_values(
                    &[
                        self.iso_2022_charset_list,
                        Value::list([Value::Integer(id)]),
                    ],
                    || Ok(()),
                )
                .unwrap_or(self.iso_2022_charset_list);
            }
        }
        if emacs_mule && new_definition {
            // Vemacs_mule_charset_list = nconc2 (..., list1i (id)).
            self.emacs_mule_charset_list = crate::lisp::primitives::values::nconc_values(
                &[
                    self.emacs_mule_charset_list,
                    Value::list([Value::Integer(id)]),
                ],
                || Ok(()),
            )
            .unwrap_or(self.emacs_mule_charset_list);
        }
        if new_definition {
            self.push_charset_list(Value::Symbol(name));
            // A supplementary charset goes last in Vcharset_ordered_list,
            // any other before the first supplementary one.
            let mut tail = Value::Nil;
            if !supplementary {
                tail = self.charset_ordered_list;
                while let Some((head, next)) = tail.cons_values() {
                    if self
                        .ordered_charset(head)
                        .is_some_and(|cs| cs.supplementary_p)
                    {
                        break;
                    }
                    tail = next;
                }
            }
            if !supplementary && crate::lisp::types::eq(tail, self.charset_ordered_list) {
                self.charset_ordered_list =
                    Value::cons(Value::Integer(id), self.charset_ordered_list);
            } else if let Some((head, next)) = tail.cons_values() {
                // XSETCDR (tail, Fcons (XCAR (tail), XCDR (tail)));
                // XSETCAR (tail, make_fixnum (id)).
                let _ = tail.set_cdr(Value::cons(head, next));
                let _ = tail.set_car(Value::Integer(id));
            } else {
                self.charset_ordered_list = crate::lisp::primitives::values::nconc_values(
                    &[self.charset_ordered_list, Value::list([Value::Integer(id)])],
                    || Ok(()),
                )
                .unwrap_or(self.charset_ordered_list);
            }
        }
    }

    /// CHARSET_FROM_ID (XFIXNUM (ID)) of an id of the ordered lists.
    #[inline]
    fn ordered_charset(&self, id: Value) -> Option<&table::Charset> {
        self.charset_table
            .get(usize::try_from(id.integer_value()?).ok()?)
    }

    /// The charset ids of the Lisp list LIST.
    fn list_charset_ids(list: Value) -> Vec<i64> {
        let mut ids = Vec::new();
        let mut tail = list;
        while let Some((id, next)) = tail.cons_values() {
            ids.extend(id.integer_value());
            tail = next;
        }
        ids
    }

    /// AREF (CHARSET_ATTRIBUTES (charset), INDEX) of the struct charset
    /// CHARSET (a name or an alias) names.
    pub(crate) fn charset_attribute(
        &self,
        charset: &(impl CharsetRef + ?Sized),
        index: usize,
    ) -> Option<Value> {
        attribute_slot(self.charset_of(charset)?.attributes, index)
    }

    /// ASET (CHARSET_ATTRIBUTES (charset), INDEX, VALUE) (`unify-charset'
    /// storing its unify-map).
    pub(crate) fn set_charset_attribute(
        &mut self,
        charset: &(impl CharsetRef + ?Sized),
        index: usize,
        value: Value,
    ) {
        if let Some(charset) = self.charset_of(charset)
            && let Kind::Vector(slots) = charset.attributes.kind()
        {
            slots.set(index, value);
        }
    }

    /// charset.c Viso_2022_charset_list: the ISO-2022 designatable
    /// charsets, in priority order since the last `set-charset-priority',
    /// by their names in charset_table.
    pub(crate) fn iso_2022_charset_list(&self) -> Vec<SymbolName> {
        self.iso_2022_charset_list_ids()
            .into_iter()
            .filter_map(|id| self.charset_table.get(id))
            .map(|charset| charset.name)
            .collect()
    }

    /// Viso_2022_charset_list's charset ids.
    fn iso_2022_charset_list_ids(&self) -> Vec<usize> {
        let mut ids = Vec::new();
        let mut tail = self.iso_2022_charset_list;
        while let Some((id, next)) = tail.cons_values() {
            ids.extend(id.integer_value().and_then(|id| usize::try_from(id).ok()));
            tail = next;
        }
        ids
    }

    /// Viso_2022_charset_list itself, the Lisp list of charset ids.
    pub(crate) fn iso_2022_charset_list_value(&self) -> Value {
        self.iso_2022_charset_list
    }

    /// The (dimension, chars, final byte) slot of ISO_CHARSET_TABLE that
    /// names CHARSET, for charsets whose plist does not carry the final
    /// byte (the C-defined `ascii').
    pub(crate) fn iso_charset_entry_for(
        &self,
        charset: &(impl CharsetRef + ?Sized),
    ) -> Option<(i64, i64, u32)> {
        let canonical = self.charset_canonical(charset)?;
        self.iso_charsets
            .iter()
            .rev()
            .find(|(_, _, _, name)| *name == canonical)
            .map(|(dimension, chars, final_char, _)| (*dimension, *chars, *final_char))
    }

    /// CHARSET_FROM_ID (CHARSET_SYMBOL_ID (CHARSET)).
    #[inline]
    pub(crate) fn charset_of(
        &self,
        charset: &(impl CharsetRef + ?Sized),
    ) -> Option<&crate::lisp::primitives::coding::charset_table::Charset> {
        self.charset_table
            .get(usize::try_from(self.charset_id(charset)?).ok()?)
    }

    /// CHARSET_UNIFIED_P.
    pub(crate) fn charset_is_unified(&self, charset: &(impl CharsetRef + ?Sized)) -> bool {
        self.charset_of(charset)
            .is_some_and(|charset| charset.unified_p)
    }

    /// Funify_charset's CHARSET_UNIFIED_P (charset) = UNIFIED: the charset
    /// converts through its unify-map (its definition's) while unified.
    pub(crate) fn set_charset_unified(
        &mut self,
        charset: &(impl CharsetRef + ?Sized),
        unified: bool,
    ) {
        let Some(index) = self
            .charset_id(charset)
            .and_then(|id| usize::try_from(id).ok())
        else {
            return;
        };
        // CHARSET_UNIFIED_P (cs) = UNIFIED; the map it converts through
        // is read again.
        let old = &self.charset_table[index];
        let charset =
            table::Charset::new(index, old.name, &old.definition, old.attributes, unified);
        self.charset_table[index] = charset;
    }

    /// CHARSET_ATTR_PLIST (CHARSET_SYMBOL_ATTRIBUTES (CHARSET)).
    pub(crate) fn charset_plist_value(
        &self,
        charset: &(impl CharsetRef + ?Sized),
    ) -> Option<Value> {
        let attributes = self.charset_key_attributes(charset.charset_key()?)?;
        attribute_slot(attributes, table::ATTR_PLIST)
    }

    /// Fset_charset_plist's ASET (attrs, charset_plist, VALUE): CHARSET a
    /// known name or alias.
    pub(crate) fn set_charset_plist_value(&mut self, charset: SymbolName, value: Value) {
        if let Some(attributes) = self.charset_symbol_attributes(charset)
            && let Kind::Vector(slots) = attributes.kind()
        {
            slots.set(table::ATTR_PLIST, value);
        }
    }

    /// coding.c reset_coding_after_pdumper_load: each category's coding
    /// system set up again (setup_coding_system of CODING_ID_NAME of its
    /// id), which makes a full-support ISO-2022 one's safe charsets for
    /// the loaded Viso_2022_charset_list (setup_iso_safe_charsets).
    pub(crate) fn reset_coding_after_pdumper_load(&mut self) {
        for id in self.coding_category_representatives.iter().flatten() {
            let attrs = self.coding_spec_at(*id).attrs();
            if attrs.type_is(cached_symbol!("iso-2022")) {
                crate::lisp::primitives::coding::setup_iso_safe_charsets(self, attrs);
            }
        }
        // Fset_safe_terminal_coding_system_internal (Qus_ascii) (12330):
        // "in dumped Emacs us-ascii is restored by the above loop, and
        // mule-conf.el will not be loaded, so we set it up now".
        self.safe_terminal_coding = Some(SymbolName::intern_str("us-ascii"));
    }

    /// Fdefine_charset_alias after CHECK_CHARSET_GET_ATTR: ALIAS's hash
    /// entry is ATTRIBUTES, the target's attribute vector (a charset of
    /// that name now answers as the target, its struct staying at its
    /// id), and `charset-list' gains ALIAS itself at its head again.
    pub(crate) fn define_charset_alias(&mut self, alias: Value, attributes: Value) {
        // Fputhash (alias, attr, Vcharset_hash_table).
        let hash_table = self.charset_hash_table();
        let hash = crate::lisp::primitives::standard_hash_code(
            self,
            crate::lisp::eval::RuntimeHashTest::Eq,
            &alias,
        );
        let mut slot = hash_table.first_in_bucket(hash);
        let mut found = None;
        while let Ok(index) = usize::try_from(slot) {
            let Some((stored, _)) = hash_table.entry(index) else {
                break;
            };
            if crate::lisp::types::eq(stored, alias) {
                found = Some(index);
                break;
            }
            slot = hash_table.next_in_bucket(index);
        }
        match found {
            Some(index) => hash_table.set_value(index, attributes),
            None => {
                hash_table.insert(hash, alias, attributes);
            }
        }
        self.push_charset_list(alias);
    }

    /// Vcharset_list = Fcons (NAME, Vcharset_list): the variable's current
    /// value (a let-bound one while it is bound) gains NAME at its head.
    pub(crate) fn push_charset_list(&mut self, name: Value) {
        let current = self
            .symbol_value_symbol(&cached_symbol!("charset-list").symbol())
            .unwrap_or(Value::Nil);
        self.set_global_binding_key(cached_symbol!("charset-list"), Value::cons(name, current));
    }

    /// Vcharset_ordered_list's charsets by name (`charset-priority-list').
    pub(crate) fn charset_priority_list(&self) -> Vec<SymbolName> {
        Self::list_charset_ids(self.charset_ordered_list)
            .into_iter()
            .filter_map(|id| self.charset_name_of_id(id))
            .collect()
    }

    /// Vcharset_ordered_list itself, the Lisp list of charset ids.
    pub(crate) fn charset_ordered_list_value(&self) -> Value {
        self.charset_ordered_list
    }

    /// Vemacs_mule_charset_list's charsets by name.
    pub(crate) fn emacs_mule_charset_names(&self) -> Vec<SymbolName> {
        Self::list_charset_ids(self.emacs_mule_charset_list)
            .into_iter()
            .filter_map(|id| self.charset_name_of_id(id))
            .collect()
    }

    /// Fset_charset_priority after CHECK_CHARSET_GET_ID of each of NAMES.
    pub(crate) fn set_charset_priority(&mut self, names: &[SymbolName]) {
        // old_list = Fcopy_sequence (Vcharset_ordered_list); each given
        // charset found there is deleted from it (Fdelq) and consed onto
        // new_head.
        let mut old_list = Value::list(
            Self::list_charset_ids(self.charset_ordered_list)
                .into_iter()
                .map(Value::Integer),
        );
        let mut new_head = Value::Nil;
        for name in names {
            let Some(id) = self.charset_id(name) else {
                continue;
            };
            if !Self::list_charset_ids(old_list).contains(&id) {
                continue;
            }
            old_list = list_delq_id(old_list, id);
            new_head = Value::cons(Value::Integer(id), new_head);
        }
        // Vcharset_non_preferred_head = old_list;
        // Vcharset_ordered_list = nconc2 (Fnreverse (new_head), old_list).
        self.charset_non_preferred_head = old_list;
        let ordered = Self::list_charset_ids(new_head)
            .into_iter()
            .rev()
            .collect::<Vec<_>>();
        let mut tail = new_head;
        for id in &ordered {
            let _ = tail.set_car(Value::Integer(*id));
            tail = tail.cdr().unwrap_or(Value::Nil);
        }
        self.charset_ordered_list =
            crate::lisp::primitives::values::nconc_values(&[new_head, old_list], || Ok(()))
                .unwrap_or(old_list);
        // Viso_2022_charset_list and Vemacs_mule_charset_list consed anew
        // in the new order: each id of the ordered list memq in the old.
        let ordered = Self::list_charset_ids(self.charset_ordered_list);
        let iso_2022 = Self::list_charset_ids(self.iso_2022_charset_list);
        let emacs_mule = Self::list_charset_ids(self.emacs_mule_charset_list);
        self.iso_2022_charset_list = Value::list(
            ordered
                .iter()
                .filter(|id| iso_2022.contains(id))
                .map(|id| Value::Integer(*id)),
        );
        self.emacs_mule_charset_list = Value::list(
            ordered
                .iter()
                .filter(|id| emacs_mule.contains(id))
                .map(|id| Value::Integer(*id)),
        );
    }

    /// Vcharset_non_preferred_head, the tail of Vcharset_ordered_list.
    pub(crate) fn charset_non_preferred_head_value(&self) -> Value {
        self.charset_non_preferred_head
    }

    /// The first charset of Vcharset_non_preferred_head, by name.
    pub(crate) fn charset_non_preferred_head(&self) -> Option<SymbolName> {
        let (id, _) = self.charset_non_preferred_head.cons_values()?;
        self.charset_name_of_id(id.integer_value()?)
    }

    /// The dump boundary for charset.c's Vcharset_non_preferred_head: the
    /// variable is not staticpro'd, so the pdumper does not carry the
    /// value loadup's `set-language-environment' left in temacs, and a
    /// freshly started GNU Emacs has it nil (all-zero bits) until the
    /// first `set-charset-priority' of the session.  Under a LANG-less
    /// environment nothing calls it, and `char-charset' then walks the
    /// whole ordered list without the unicode short cut.
    pub fn forget_charset_non_preferred_head(&mut self) {
        self.charset_non_preferred_head = Value::Nil;
    }

    /// The position of CHARSET's id in Vcharset_ordered_list
    /// (Fsort_charsets' rank), usize::MAX for none.
    pub(crate) fn charset_priority_rank(&self, charset: &(impl CharsetRef + ?Sized)) -> usize {
        let Some(id) = self.charset_id(charset) else {
            return usize::MAX;
        };
        Self::list_charset_ids(self.charset_ordered_list)
            .iter()
            .position(|existing| *existing == id)
            .unwrap_or(usize::MAX)
    }

    pub(crate) fn declare_iso_charset(
        &mut self,
        dimension: i64,
        chars: i64,
        final_char: u32,
        charset: SymbolName,
    ) {
        let canonical = self.charset_canonical(&charset).unwrap_or(charset);
        match self
            .iso_charsets
            .iter_mut()
            .rev()
            .find(|(d, c, f, _)| *d == dimension && *c == chars && *f == final_char)
        {
            Some((_, _, _, existing)) => *existing = canonical,
            None => self
                .iso_charsets
                .push((dimension, chars, final_char, canonical)),
        }
    }

    pub(crate) fn iso_charset(
        &self,
        dimension: i64,
        chars: i64,
        final_char: u32,
    ) -> Option<SymbolName> {
        self.iso_charsets
            .iter()
            .rev()
            .find(|(d, c, f, _)| *d == dimension && *c == chars && *f == final_char)
            .map(|(_, _, _, charset)| *charset)
    }

    /// An interpreter copy's charset names, through COPY (each symbol to
    /// the copy's own); the plists and definitions are copied with their
    /// names by the caller.
    #[cfg(test)]
    pub(crate) fn copy_charset_symbols(&mut self, mut copy: impl FnMut(SymbolName) -> SymbolName) {
        for (_, _, _, name) in self.iso_charsets.iter_mut() {
            *name = copy(*name);
        }
        for charset in self.charset_table.iter_mut() {
            charset.copy_symbols(&mut copy);
        }
    }

    /// CODING_SYSTEM_ID: the coding id of NAME, the index of its entry in
    /// Vcoding_system_hash_table.
    pub(crate) fn coding_spec_index(&self, name: &str) -> Option<usize> {
        self.coding_spec_index_symbol(&SymbolName::find(name)?)
    }

    /// CODING_SYSTEM_ID of the symbol CODING_SYSTEM itself: hash_lookup
    /// in Vcoding_system_hash_table, an `eq' table, by the symbol's word.
    #[inline]
    pub(crate) fn coding_spec_index_symbol(&self, coding_system: &SymbolName) -> Option<usize> {
        self.coding_system_entry(Value::Symbol(*coding_system))
            .map(|(id, _)| id)
    }

    /// CODING_SYSTEM_SPEC of the symbol CODING_SYSTEM: the value of its
    /// entry, found by the same lookup.
    #[inline]
    pub(crate) fn coding_spec_symbol(&self, coding_system: &SymbolName) -> Option<CodingSpec> {
        self.coding_spec_of_key(Value::Symbol(*coding_system))
    }

    /// CODING_SYSTEM_SPEC (KEY): Fgethash of the Lisp object KEY itself.
    #[inline]
    pub(crate) fn coding_spec_of_key(&self, key: Value) -> Option<CodingSpec> {
        self.coding_system_entry(key)
            .and_then(|(_, spec)| CodingSpec::of(spec))
    }

    /// hash_lookup of KEY in Vcoding_system_hash_table, an `eq' table of
    /// symbols, by its word: its entry's index and value.
    #[inline]
    fn coding_system_entry(&self, key: Value) -> Option<(usize, Value)> {
        let table = self.coding_system_hash_table();
        // hashfn_eq of a bare symbol.
        let hash =
            crate::lisp::primitives::reduce_hash_code(crate::lisp::primitives::hashfn_eq_bare(key));
        let mut slot = table.first_in_bucket(hash);
        while let Ok(index) = usize::try_from(slot) {
            let (stored, spec) = table.entry(index)?;
            if stored.word() == key.word() {
                return Some((index, spec));
            }
            slot = table.next_in_bucket(index);
        }
        None
    }

    /// CODING_SYSTEM_SPEC of the coding id ID: HASH_VALUE of its entry.
    #[inline]
    pub(crate) fn coding_spec_at(&self, id: usize) -> CodingSpec {
        self.coding_system_hash_table()
            .entry(id)
            .and_then(|(_, spec)| CodingSpec::of(spec))
            .expect("a coding id names a spec in Vcoding_system_hash_table")
    }

    /// CODING_ID_NAME: HASH_KEY of the entry of the coding id ID.
    pub(crate) fn coding_id_name(&self, id: usize) -> Option<SymbolName> {
        self.coding_system_hash_table()
            .entry(id)
            .and_then(|(name, _)| name.symbol_cell())
    }

    /// `coding_system_canonical_name_symbol' of a Lisp value: the symbol
    /// it is (t among them); None for nil or any other object.
    pub(crate) fn coding_system_canonical_name_value(&self, value: &Value) -> Option<SymbolName> {
        let symbol = match value.kind() {
            Kind::T => crate::lisp::types::SymbolName::t(),
            _ => value.symbol_cell()?,
        };
        self.coding_system_canonical_name_symbol(&symbol)
    }

    /// CODING_SYSTEM_P's table test for the symbol CODING_SYSTEM.
    pub(crate) fn has_coding_system_symbol(&self, coding_system: &SymbolName) -> bool {
        self.coding_spec_index_symbol(coding_system).is_some()
    }

    #[inline]
    pub(crate) fn coding_spec(&self, coding: &(impl CodingRef + ?Sized)) -> Option<CodingSpec> {
        Some(self.coding_spec_at(coding.coding_spec_index_in(self)?))
    }

    /// The coding id CODING stands for: its spec, found once, and the
    /// name `coding_system_canonical_name' reads for it.
    #[inline]
    pub(crate) fn coding_id(&self, coding: &(impl CodingRef + ?Sized)) -> Option<CodingId> {
        coding.coding_id_in(self)
    }

    /// `coding_id' of the symbol CODING_SYSTEM: the first name of its
    /// spec while that name still has the spec (EQ), else the symbol
    /// itself.
    pub(crate) fn coding_id_symbol(&self, coding_system: &SymbolName) -> Option<CodingId> {
        let (spec, vector) = self.coding_system_entry(Value::Symbol(*coding_system))?;
        let name = CodingSpec::of(vector)
            .and_then(|vector| vector.aliases().cons_values())
            .and_then(|(first, _)| first.symbol_cell())
            .filter(|first| {
                first == coding_system
                    || self
                        .coding_system_entry(Value::Symbol(*first))
                        .is_some_and(|(_, spec)| spec.word() == vector.word())
            })
            .unwrap_or(*coding_system);
        Some(CodingId { spec, name })
    }

    /// The name NAME stands for: the first of its spec's names, the one
    /// the spec was defined as, while that name still has the spec (an
    /// alias made before its target's redefinition keeps the old spec,
    /// and stands for itself).
    pub(crate) fn coding_system_canonical_name(
        &self,
        coding: &(impl CodingRef + ?Sized),
    ) -> Option<SymbolName> {
        self.coding_id(coding).map(|id| id.name)
    }

    /// `coding_system_canonical_name' of the symbol CODING_SYSTEM, looked
    /// up by EQ.
    pub fn coding_system_canonical_name_symbol(
        &self,
        coding_system: &SymbolName,
    ) -> Option<SymbolName> {
        self.coding_id_symbol(coding_system).map(|id| id.name)
    }

    /// CODING_ID_ATTRS: the attribute vector of CODING's spec.
    #[inline]
    pub(crate) fn coding_system(&self, coding: &(impl CodingRef + ?Sized)) -> Option<CodingAttrs> {
        self.coding_spec(coding).map(CodingSpec::attrs)
    }

    pub(crate) fn coding_system_base_name(
        &self,
        coding: &(impl CodingRef + ?Sized),
    ) -> Option<SymbolName> {
        self.coding_system(coding).map(CodingAttrs::base_name)
    }

    /// EQ (CODING_ATTR_TYPE (attrs), Qtype) of CODING's attributes: false
    /// for no coding system.
    pub(crate) fn coding_system_type_is(
        &self,
        coding: &(impl CodingRef + ?Sized),
        key: crate::lisp::types::symbols::SymbolKey,
    ) -> bool {
        self.coding_system(coding)
            .is_some_and(|attrs| attrs.type_is(key))
    }

    /// The eol type of CODING's spec as Fcoding_system_eol_type numbers
    /// it, None when it is the vector of subsidiaries.
    pub(crate) fn coding_system_eol_type_value(
        &self,
        coding: &(impl CodingRef + ?Sized),
    ) -> Option<i64> {
        self.coding_spec(coding)?.eol_type_number()
    }

    /// Fputhash (NAME, SPEC, Vcoding_system_hash_table): NAME's entry
    /// holds SPEC, a new one made for a new NAME; its coding id.
    pub(crate) fn puthash_coding_system(&mut self, name: SymbolName, spec: CodingSpec) -> usize {
        if let Some(id) = self.coding_spec_index_symbol(&name) {
            self.coding_system_hash_table().set_value(id, spec.value());
            return id;
        }
        let key = Value::Symbol(name);
        let hash = crate::lisp::primitives::standard_hash_code(
            self,
            crate::lisp::eval::RuntimeHashTest::Eq,
            &key,
        );
        self.coding_system_hash_table()
            .insert(hash, key, spec.value())
    }

    /// coding.c:make_subsidiaries: a vector of the symbols interned from
    /// BASE's name (SYMBOL_NAME, the same for an uninterned BASE) and
    /// each of the suffixes -unix, -dos and -mac.
    fn make_subsidiaries(&mut self, base: SymbolName) -> crate::lisp::types::VectorRef {
        let subsidiaries = crate::lisp::types::VectorRef::filled(3, Value::Nil);
        let name = base.name_text();
        for (index, suffix) in ["unix", "dos", "mac"].into_iter().enumerate() {
            subsidiaries.set(
                index,
                Value::Symbol(SymbolName::intern_str(&format!("{name}-{suffix}"))),
            );
        }
        subsidiaries
    }

    /// The end of Fdefine_coding_system_internal: ATTRS, its arguments
    /// checked, become NAME's spec with EOL_TYPE (`unix', `dos', `mac'
    /// or nil), and for nil each subsidiary's with its own; the category
    /// gets NAME as its system when it has none or had NAME itself.
    pub(crate) fn define_coding_system(
        &mut self,
        name: SymbolName,
        attrs: CodingAttrs,
        eol_type: Value,
    ) {
        let category = attrs.category();
        let aliases = Value::list([Value::Symbol(name)]);
        let eol_type = if eol_type.is_nil() {
            let subsidiaries = self.make_subsidiaries(name);
            for (index, this_eol_type) in ["unix", "dos", "mac"].into_iter().enumerate() {
                let this_name = subsidiaries
                    .get(index)
                    .and_then(|name| name.symbol_cell())
                    .expect("make_subsidiaries interns three symbols");
                let spec = CodingSpec::make(
                    attrs,
                    Value::list([Value::Symbol(this_name)]),
                    Value::symbol(this_eol_type),
                );
                self.puthash_coding_system(this_name, spec);
                self.record_coding_system_name(this_name);
            }
            Value::Vector(subsidiaries)
        } else {
            eol_type
        };
        let id = self.puthash_coding_system(name, CodingSpec::make(attrs, aliases, eol_type));
        self.record_coding_system_name(name);
        // setup_coding_system (name, &coding_categories[category]) when
        // the category has no system or had NAME itself: its id NAME's.
        if self.coding_category_representatives[category]
            .is_none_or(|representative| self.coding_id_name(representative) == Some(name))
        {
            self.coding_category_representatives[category] = Some(id);
        }
    }

    /// Fdefine_coding_system_alias once ALIAS is a symbol and SPEC the
    /// spec of the coding system: ALIAS joins the end of the spec's
    /// names in place, each of ALIAS's subsidiaries becomes an alias of
    /// the matching subsidiary when the eol type is a vector of them, and
    /// ALIAS's hash entry is the spec itself.
    pub(crate) fn define_coding_system_alias(
        &mut self,
        alias: SymbolName,
        spec: CodingSpec,
    ) -> Result<(), LispError> {
        let mut aliases = spec.aliases();
        while let Some((_, rest)) = aliases.cons_values() {
            if rest.is_nil() {
                break;
            }
            aliases = rest;
        }
        aliases.set_cdr(Value::list([Value::Symbol(alias)]))?;
        let eol_type = spec.eol_type();
        if let Kind::Vector(targets) = eol_type.kind() {
            let subsidiaries = self.make_subsidiaries(alias);
            for (subsidiary, target) in subsidiaries.slots().zip(targets.slots()) {
                let subsidiary = subsidiary
                    .symbol_cell()
                    .expect("make_subsidiaries interns three symbols");
                let target_spec = target
                    .symbol_cell()
                    .and_then(|target| self.coding_spec_symbol(&target))
                    .ok_or_else(|| {
                        LispError::WrongTypeArgument("coding-system-p".into(), target)
                    })?;
                self.define_coding_system_alias(subsidiary, target_spec)?;
            }
        }
        self.puthash_coding_system(alias, spec);
        self.record_coding_system_name(alias);
        Ok(())
    }

    /// coding.c Fcoding_system_priority_list: the representative of each
    /// category that has one, in category priority order, as base names.
    pub fn coding_system_priority_list(&self) -> Vec<SymbolName> {
        self.coding_category_priorities
            .iter()
            .filter_map(|category| self.coding_category_representatives[*category])
            .map(|id| self.coding_spec_at(id).attrs().base_name())
            .collect()
    }

    /// coding.c Fset_coding_system_priority over NAMES, coding systems
    /// as given: each name's category moves to the front in the given
    /// order (later names of a category are ignored), the category's
    /// system becoming the name when it has one already, and its
    /// `coding-category-*' variable the name; the remaining categories
    /// keep their previous relative order, and `coding-category-list'
    /// follows.
    pub fn set_coding_system_categories_priority(
        &mut self,
        codings: &[SymbolName],
    ) -> Result<(), LispError> {
        let mut changed = [false; CODING_CATEGORY_COUNT];
        let mut priorities = Vec::with_capacity(CODING_CATEGORY_COUNT);
        for coding in codings {
            // CHECK_CODING_SYSTEM_GET_SPEC, by EQ.
            let spec = self.coding_spec_index_symbol(coding).ok_or_else(|| {
                LispError::WrongTypeArgument("coding-system-p".into(), Value::Symbol(*coding))
            })?;
            let attrs = self.coding_spec_at(spec).attrs();
            let category = attrs.category();
            if changed[category] {
                continue;
            }
            changed[category] = true;
            priorities.push(category);
            if self.coding_category_representatives[category]
                .is_some_and(|representative| self.coding_id_name(representative) != Some(*coding))
            {
                // setup_coding_system (args[i], &coding_categories[category]):
                // its id CODING's, and a full-support ISO-2022 coding's safe
                // charsets made again (setup_iso_safe_charsets).
                if attrs.type_is(cached_symbol!("iso-2022")) {
                    crate::lisp::primitives::coding::setup_iso_safe_charsets(self, attrs);
                }
                self.coding_category_representatives[category] = Some(spec);
            }
            self.set_symbol_value_cell(CODING_CATEGORY_NAMES[category], Value::Symbol(*coding));
        }
        for category in self.coding_category_priorities.clone() {
            if !changed[category] {
                priorities.push(category);
            }
        }
        self.coding_category_priorities = priorities;
        let list = Value::list(
            self.coding_category_priorities
                .iter()
                .map(|category| Value::Symbol(CODING_CATEGORY_NAMES[*category].into())),
        );
        self.set_symbol_value_key(cached_symbol!("coding-category-list"), list);
        Ok(())
    }

    /// Fdefine_coding_system_internal's and Fdefine_coding_system_alias's
    /// record of a name they define: pushed onto `coding-system-list'
    /// every time, and onto `coding-system-alist' as a list of the
    /// symbol's name unless an element already holds that name.
    /// The end of Fdefine_coding_system_internal and
    /// Fdefine_coding_system_alias: NAME consed onto `coding-system-list',
    /// and (SYMBOL-NAME) onto `coding-system-alist' unless a string of
    /// that name is a key there already (Fassoc).
    pub(crate) fn record_coding_system_name(&mut self, name: SymbolName) {
        let list = self
            .symbol_value_key(cached_symbol!("coding-system-list"))
            .unwrap_or(Value::Nil);
        self.set_symbol_value_key(
            cached_symbol!("coding-system-list"),
            Value::cons(Value::Symbol(name), list),
        );
        let alist = self
            .symbol_value_key(cached_symbol!("coding-system-alist"))
            .unwrap_or(Value::Nil);
        let text = name.name_text();
        let mut tail = alist;
        while let Some((element, rest)) = tail.cons_values() {
            if element
                .cons_values()
                .and_then(|(key, _)| crate::lisp::primitives::string_like(&key))
                .is_some_and(|key| key.text == text)
            {
                return;
            }
            tail = rest;
        }
        self.set_symbol_value_key(
            cached_symbol!("coding-system-alist"),
            Value::cons(Value::list([name.lisp_name()]), alist),
        );
    }

    pub fn terminal_coding_system(&self) -> Option<SymbolName> {
        self.terminal_state(self.selected_terminal_id())
            .and_then(|terminal| terminal.terminal_coding)
    }

    /// The coding system whose charsets the selected terminal's
    /// t->charset_list holds, None while it is nil.
    pub fn terminal_charset_list_coding(&self) -> Option<SymbolName> {
        self.terminal_state(self.selected_terminal_id())
            .and_then(|terminal| terminal.charset_list_coding)
    }

    /// Return the coder term.c uses when terminal output needs encoding.
    /// A nil coder and coders that do not perform an encoding conversion use
    /// GNU's safe US-ASCII fallback instead of passing multibyte text through.
    pub fn effective_terminal_coding_system(&self) -> SymbolName {
        self.terminal_coding_system()
            .filter(|coding| {
                !(self.coding_system_type_is(coding, cached_symbol!("raw-text"))
                    || self.coding_system_type_is(coding, cached_symbol!("undecided")))
            })
            .unwrap_or_else(|| {
                self.safe_terminal_coding
                    .unwrap_or_else(|| SymbolName::intern_str("us-ascii"))
            })
    }

    /// The terminal as `set-terminal-coding-system-internal' leaves it
    /// for CODING (a None coding converts nothing: ASCII glyphs alone).
    #[cfg(test)]
    pub fn set_terminal_coding_system(&mut self, coding: Option<String>) {
        let id = self.selected_terminal_id();
        let coding = coding.map(|coding| SymbolName::intern_str(&coding));
        let charset_list_coding =
            Some(coding.unwrap_or_else(|| SymbolName::intern_str("us-ascii")));
        let terminal = self
            .terminals
            .iter_mut()
            .find(|terminal| terminal.id == id)
            .expect("decoded terminal has state");
        let mut terminal = terminal.borrow_mut();
        terminal.terminal_coding = coding;
        terminal.charset_list_coding = charset_list_coding;
    }

    pub fn input_interrupt_mode(&self) -> bool {
        self.input_interrupt_mode
    }

    pub fn set_input_interrupt_mode(&mut self, enabled: bool) {
        self.input_interrupt_mode = enabled;
    }

    /// The standard category table, if one exists yet.
    pub(crate) fn standard_category_table(&self) -> Option<CharTableRef> {
        self.standard_category_table_id
    }

    pub fn ensure_standard_category_table(&mut self) -> CharTableRef {
        if let Some(id) = self.standard_category_table_id {
            return id;
        }
        let id = CharTableRef::new(Value::symbol("category-table"), Value::Nil, 2);
        id.set_default(primitives::make_bool_vector_value([false; 128]));
        id.set_extra(0, Value::vector(std::iter::repeat_n(Value::Nil, 95)));
        self.standard_category_table_id = Some(id);
        id
    }

    /// BVAR (current_buffer, category_table), None before the standard
    /// table exists.
    pub(crate) fn initialized_current_category_table_id(&self) -> Option<CharTableRef> {
        self.buffer
            .category_table()
            .or(self.standard_category_table_id)
    }

    /// Fset_category_table's bset_category_table of the current buffer.
    pub(crate) fn set_current_category_table(&mut self, table: CharTableRef) {
        self.buffer.set_category_table(Some(table));
    }

    pub fn ensure_standard_case_table(&mut self) -> CharTableRef {
        self.standard_case_tables().down
    }

    /// casetab.c's Vascii_downcase_table and its three companions, made
    /// by init_casetab_once at the first use.
    pub(crate) fn standard_case_tables(&mut self) -> CaseTables {
        if let Some(tables) = self.standard_case_tables {
            return tables;
        }
        // `Fput (Qcase_table, Qchar_table_extra_slots, make_fixnum (3))':
        // the standard case table has three extra slots.  A dumped Emacs
        // takes the tables and the property from its dump.
        self.put_symbol_property("case-table", "char-table-extra-slots", Value::Integer(3));
        let make = |interp: &mut Self| {
            let Kind::CharTable(id) = interp
                .make_char_table(Some("case-table".into()), Value::Nil)
                .kind()
            else {
                unreachable!("make_char_table returns a char-table");
            };
            id
        };
        let down_id = make(self);
        let up_id = make(self);
        let canonical_id = make(self);
        let equivalent_id = make(self);
        // casetab.c:init_casetab installs only ASCII mappings. The unchanged
        // characters.el later populates non-ASCII entries; nil entries must
        // remain nil rather than acquire implicit Unicode mappings.
        for code in 0..128u8 {
            let down = code.to_ascii_lowercase();
            let up = code.to_ascii_uppercase();
            let equivalent = if code.is_ascii_uppercase() { down } else { up };
            for (table, mapped) in [
                (down_id, down),
                (up_id, up),
                (canonical_id, down),
                (equivalent_id, equivalent),
            ] {
                self.char_table_set(table, u32::from(code), Value::Integer(i64::from(mapped)))
                    .expect("initial case-table entry");
            }
        }
        for (slot, table) in [up_id, canonical_id, equivalent_id].into_iter().enumerate() {
            self.set_char_table_extra_slot(down_id, slot, Value::CharTable(table))
                .expect("initial case-table extra slot");
        }
        self.set_char_table_extra_slot(canonical_id, 2, Value::CharTable(equivalent_id))
            .expect("initial canonical equivalence slot");
        let tables = CaseTables {
            down: down_id,
            up: up_id,
            canon: canonical_id,
            eqv: equivalent_id,
        };
        self.standard_case_tables = Some(tables);
        tables
    }

    /// BVAR (current_buffer, downcase_table).
    pub fn current_case_table_id(&mut self) -> CharTableRef {
        self.current_case_tables().down
    }

    /// The current buffer's four case tables.
    pub(crate) fn current_case_tables(&mut self) -> CaseTables {
        match self.buffer.case_tables() {
            Some(tables) => tables,
            None => self.standard_case_tables(),
        }
    }

    /// BVAR (current_buffer, case_canon_table), which a case-folding
    /// search reads alone.
    #[inline]
    pub(crate) fn current_case_canon_table(&mut self) -> CharTableRef {
        match self.buffer.case_canon_table() {
            Some(table) => table,
            None => self.standard_case_tables().canon,
        }
    }

    /// The current buffer's four case tables, unless none exist yet.
    pub(crate) fn initialized_current_case_tables(&self) -> Option<CaseTables> {
        self.buffer.case_tables().or(self.standard_case_tables)
    }

    /// casetab.c:set_case_table's final stores for the current buffer.
    pub(crate) fn set_current_case_tables(&mut self, tables: CaseTables) {
        let buffer_id = self.current_buffer_id();
        self.set_buffer_case_tables(buffer_id, tables);
    }

    /// BUFFER's four slots set to TABLES.
    pub(crate) fn set_buffer_case_tables(&mut self, buffer_id: u64, tables: CaseTables) {
        self.install_buffer_case_tables(buffer_id, tables);
    }

    pub fn standard_case_table_id(&mut self) -> CharTableRef {
        self.ensure_standard_case_table()
    }

    /// casetab.c:set_case_table's stores for the standard tables
    /// (Vascii_downcase_table and the rest).  Each buffer keeps the four
    /// it holds.
    pub(crate) fn set_standard_case_tables(&mut self, tables: CaseTables) {
        self.standard_case_tables = Some(tables);
    }

    /// Vstandard_syntax_table, which init_syntax_once or the image's load
    /// has made by the time anything reads it.
    pub fn standard_syntax_table_id(&self) -> CharTableRef {
        self.standard_syntax_table_id
            .expect("Vstandard_syntax_table before init_syntax_once or the load")
    }

    /// Vcharset_hash_table, which syms_of_charset or the image's load has
    /// made by the time anything reads it.
    #[inline]
    pub(crate) fn charset_hash_table(&self) -> crate::lisp::types::HashTableRef {
        self.charset_hash_table
            .expect("Vcharset_hash_table before syms_of_charset or the load")
    }

    /// Vcoding_system_hash_table, which syms_of_coding or the image's load
    /// has made by the time anything reads it.
    #[inline]
    pub(crate) fn coding_system_hash_table(&self) -> crate::lisp::types::HashTableRef {
        self.coding_system_hash_table
            .expect("Vcoding_system_hash_table before syms_of_coding or the load")
    }

    /// BVAR (current_buffer, syntax_table).
    #[inline]
    pub fn current_syntax_table_id(&self) -> CharTableRef {
        self.buffer
            .syntax_table()
            .unwrap_or_else(|| self.standard_syntax_table_id())
    }

    pub fn set_current_syntax_table(&mut self, id: CharTableRef) {
        self.buffer.set_syntax_table(id);
    }

    pub fn category_docstring(&self, table: CharTableRef, category: u32) -> Value {
        let Some(index) = category.checked_sub(32) else {
            return Value::Nil;
        };
        let Some(Kind::Vector(docs)) = table.extra(0).map(Value::kind) else {
            return Value::Nil;
        };
        docs.get(index as usize).unwrap_or(Value::Nil)
    }

    pub fn define_category(
        &mut self,
        table: CharTableRef,
        category: u32,
        doc: Value,
    ) -> Result<(), LispError> {
        let Kind::Vector(docs) = table.extra(0).unwrap_or(Value::Nil).kind() else {
            return Err(LispError::WrongTypeArgument(
                "category-table-p".into(),
                Value::CharTable(table),
            ));
        };
        if !self.category_docstring(table, category).is_nil() {
            return Err(crate::lisp::primitives::values::doprnt_error(
                self,
                "Category `{}' is already defined",
                &[&char::from_u32(category).unwrap_or('?')],
            ));
        }
        docs.set((category - 32) as usize, doc);
        Ok(())
    }

    pub fn detach_markers_for_buffer(&mut self, buffer_id: u64) {
        if let Some(buffer) = self.buffer_object(buffer_id) {
            buffer.detach_markers();
        }
    }

    pub fn adjust_markers_for_insert(
        &mut self,
        buffer_id: u64,
        pos: usize,
        nchars: usize,
        before_markers: bool,
    ) {
        if nchars == 0 {
            return;
        }
        // Buffer::insert adjusts every ordinary marker, the windows'
        // starts and points among them. Only insertion before
        // all markers additionally moves the nil-insertion markers at POS.
        if before_markers && let Some(buffer) = self.buffer_object(buffer_id) {
            let state = buffer.borrow();
            let bytepos = state.marker_byte_position(pos + nchars);
            for marker in buffer.markers() {
                if marker.position() == Some(pos) {
                    marker.set_positions(pos + nchars, bytepos);
                }
            }
        }
    }

    /// coding.c:decode_coding_object's and encode_coding_object's marks
    /// before they replace [FROM, TO) of the current buffer where it
    /// stands: `need_adjustment' on each marker of its text (the whole
    /// indirect family's, one text in GNU, the windows' starts and points
    /// among them) at TO, or at FROM for an insertion-type one.
    pub(crate) fn mark_markers_for_conversion(&mut self, from: usize, to: usize) {
        for marker in self.buffer.markers() {
            let at = if marker.insertion_type() { from } else { to };
            marker.set_need_adjustment(marker.position() == Some(at));
        }
    }

    /// The marked markers put back once the conversion has left its text
    /// in [FROM, END): an insertion-type one at FROM, any other at END.
    pub(crate) fn settle_markers_after_conversion(&mut self, from: usize, end: usize) {
        {
            let state = self.buffer.borrow();
            let limit = state.size_total() + 1;
            for marker in self.buffer.markers() {
                if marker.need_adjustment() {
                    marker.set_need_adjustment(false);
                    let position = if marker.insertion_type() { from } else { end };
                    let position = position.clamp(1, limit);
                    marker.set_positions(position, state.marker_byte_position(position));
                }
            }
        }
        self.family_after_in_place_edit();
    }

    #[cfg(test)]
    pub(crate) fn attached_marker_count(&self) -> usize {
        std::iter::once(&self.buffer)
            .chain(self.inactive_buffers.iter().map(|(_, buffer)| buffer))
            .map(|buffer| buffer.markers().count())
            .sum()
    }
}

/// A buffer's four case tables (buffer.h's downcase_table, upcase_table,
/// case_canon_table and case_eqv_table), or casetab.c's four
/// Vascii_*_table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CaseTables {
    pub(crate) down: CharTableRef,
    pub(crate) up: CharTableRef,
    pub(crate) canon: CharTableRef,
    pub(crate) eqv: CharTableRef,
}

impl CaseTables {
    pub(crate) fn each(&self) -> [CharTableRef; 4] {
        [self.down, self.up, self.canon, self.eqv]
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn map(self, mut f: impl FnMut(CharTableRef) -> CharTableRef) -> Self {
        CaseTables {
            down: f(self.down),
            up: f(self.up),
            canon: f(self.canon),
            eqv: f(self.eqv),
        }
    }
}
