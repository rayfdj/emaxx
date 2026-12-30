//! treesit.c: the grammars, and treesit.h's parser, node and compiled
//! query objects.

use super::*;
use crate::lisp::types::Kind;
use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

fn treesit_signal(kind: &str, data: impl IntoIterator<Item = Value>) -> LispError {
    LispError::SignalValue(Value::list([Value::symbol(kind)].into_iter().chain(data)))
}

fn load_error(kind: &str, data: impl IntoIterator<Item = Value>) -> LispError {
    treesit_signal(
        "treesit-load-language-error",
        [Value::symbol(kind)].into_iter().chain(data),
    )
}

fn value_string(value: &Value) -> Result<String, LispError> {
    primitives::string_like(value)
        .map(|string| string.text)
        .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *value))
}

fn library_suffixes(interp: &Interpreter) -> Result<Vec<String>, LispError> {
    interp
        .symbol_value_key(cached_symbol!("dynamic-library-suffixes"))
        .unwrap_or(Value::Nil)
        .to_vec()?
        .iter()
        .map(value_string)
        .collect()
}

/// treesit_find_override_name: the library and function of the entry of
/// `treesit-load-name-override-list' whose language is EQ to
/// LANGUAGE_SYMBOL.
fn language_override(
    interp: &Interpreter,
    language_symbol: Value,
) -> Result<Option<(String, String)>, LispError> {
    for entry in interp
        .symbol_value_key(cached_symbol!("treesit-load-name-override-list"))
        .unwrap_or(Value::Nil)
        .to_vec()?
    {
        let fields = entry.to_vec()?;
        let Some(entry_language) = fields.first() else {
            continue;
        };
        entry_language.check_symbol()?;
        if crate::lisp::types::eq(*entry_language, language_symbol) {
            let library = fields
                .get(1)
                .ok_or_else(|| LispError::TypeError("stringp".into(), "nil".into()))?;
            let function = fields
                .get(2)
                .ok_or_else(|| LispError::TypeError("stringp".into(), "nil".into()))?;
            return Ok(Some((value_string(library)?, value_string(function)?)));
        }
    }
    Ok(None)
}

fn library_names(base: &Path, suffixes: &[String]) -> Vec<PathBuf> {
    let mut names = Vec::new();
    for suffix in suffixes {
        let plain = PathBuf::from(format!("{}{suffix}", base.display()));
        names.push(plain.clone());
        #[cfg(not(windows))]
        {
            for abi in
                (tree_sitter::MIN_COMPATIBLE_LANGUAGE_VERSION..=tree_sitter::LANGUAGE_VERSION).rev()
            {
                names.push(PathBuf::from(format!("{}.{}.0", plain.display(), abi)));
            }
            names.push(PathBuf::from(format!("{}.0", plain.display())));
            names.push(PathBuf::from(format!("{}.0.0", plain.display())));
        }
    }
    names
}

fn language_candidates(
    interp: &Interpreter,
    library_base: &str,
) -> Result<Vec<PathBuf>, LispError> {
    let suffixes = library_suffixes(interp)?;
    let mut candidates = Vec::new();

    for directory in interp
        .symbol_value_key(cached_symbol!("treesit-extra-load-path"))
        .unwrap_or(Value::Nil)
        .to_vec()?
    {
        candidates.extend(library_names(
            &PathBuf::from(value_string(&directory)?).join(library_base),
            &suffixes,
        ));
    }

    // GNU treesit.c:668 expands `library_base' against the *value* of
    // `user-emacs-directory', so a non-string value signals there rather than
    // being skipped.  Keep that propagation.
    if let Some(user_directory) = interp.symbol_value_key(cached_symbol!("user-emacs-directory")) {
        candidates.extend(library_names(
            &PathBuf::from(value_string(&user_directory)?)
                .join("tree-sitter")
                .join(library_base),
            &suffixes,
        ));
    }
    candidates.extend(library_names(Path::new(library_base), &suffixes));
    Ok(candidates)
}

fn point_at(text: &str, byte: usize) -> tree_sitter::Point {
    let prefix = &text[..byte];
    let row = prefix.bytes().filter(|byte| *byte == b'\n').count();
    let column = prefix
        .rfind('\n')
        .map_or(prefix.len(), |newline| prefix.len() - newline - 1);
    tree_sitter::Point::new(row, column)
}

fn included_ranges(
    buffer: &crate::buffer::Buffer,
    ranges: &Value,
) -> Result<Vec<tree_sitter::Range>, LispError> {
    if ranges.is_nil() {
        return Ok(Vec::new());
    }
    let visible_text = buffer.buffer_string();
    let visible_start = buffer
        .storage_byte_position(buffer.point_min())
        .expect("point-min is a valid buffer position")
        - 1;
    let mut previous_end = buffer.point_min();
    let mut result = Vec::new();
    for range in ranges.to_vec()? {
        let start = range.car()?.as_integer()?;
        let end = range.cdr()?.as_integer()?;
        if start < 0 || end < 0 {
            return Err(treesit_signal(
                "treesit-range-invalid",
                [Value::String(SharedText::from_host_str(
                    "RANGE is either overlapping, out-of-order or out-of-range",
                ))],
            ));
        }
        let (start, end) = (start as usize, end as usize);
        if previous_end > start || start > end || end > buffer.point_max() {
            return Err(treesit_signal(
                "treesit-range-invalid",
                [Value::String(SharedText::from_host_str(
                    "RANGE is either overlapping, out-of-order or out-of-range",
                ))],
            ));
        }
        let start_byte = buffer
            .storage_byte_position(start)
            .expect("validated included-range start")
            - 1
            - visible_start;
        let end_byte = buffer
            .storage_byte_position(end)
            .expect("validated included-range end")
            - 1
            - visible_start;
        result.push(tree_sitter::Range {
            start_byte,
            end_byte,
            start_point: point_at(&visible_text, start_byte),
            end_point: point_at(&visible_text, end_byte),
        });
        previous_end = end;
    }
    Ok(result)
}

/// The vector header's size, which GNU's offsets count.
const HEADER: usize = std::mem::size_of::<crate::lisp::alloc::VectorHeader>();

/// treesit.h's `struct Lisp_TS_Parser', PVEC_TS_PARSER: its five Lisp
/// words, which mark_vectorlike traces, then the tree-sitter parser and
/// its syntax tree, which the sweep's cleanup_vector deletes
/// (treesit_delete_parser), and the state of its parses.  128 bytes with
/// the header.  Emaxx hands the parser the buffer's text rather than a
/// TSInput that reads it: the first word of `input' holds the buffer's
/// modification count at the last parse, and `visible_beg' and
/// `visible_end' the accessible region's byte positions then, as GNU's
/// (BUF_BEGV_BYTE and BUF_ZV_BYTE; here the stored text's, which the
/// tree's byte offsets count).
#[repr(C)]
pub struct LispTsParser {
    pub(crate) language_symbol: Cell<Value>,
    pub(crate) after_change_functions: Cell<Value>,
    pub(crate) tag: Cell<Value>,
    pub(crate) last_set_ranges: Cell<Value>,
    pub(crate) buffer: Cell<Value>,
    /// TSParser *: there but while a parse has it out.
    parser: Cell<Option<tree_sitter::Parser>>,
    /// TSTree *: none until the first parse.
    tree: Cell<Option<tree_sitter::Tree>>,
    parsed_tick: Cell<crate::buffer::ModCount>,
    _input: [usize; 2],
    need_reparse: Cell<bool>,
    visible_beg: Cell<usize>,
    visible_end: Cell<usize>,
    pub(crate) timestamp: Cell<u64>,
    pub(crate) deleted: Cell<bool>,
    _within_reparse: bool,
}

/// treesit.h's `struct Lisp_TS_Node', PVEC_TS_NODE: its parser, its one
/// Lisp word (which keeps the parser, and the tree the node lies in,
/// alive), the TSNode, and the parser's timestamp when it was made,
/// against which treesit_node_uptodate_p checks it before the TSNode is
/// read.  56 bytes with the header.
#[repr(C)]
pub struct LispTsNode {
    pub(crate) parser: Cell<Value>,
    node: tree_sitter::ffi::TSNode,
    timestamp: u64,
}

/// treesit.h's `struct Lisp_TS_Query', PVEC_TS_COMPILED_QUERY: its
/// language and source, its Lisp words, and the query compiled at its
/// first use, which the sweep's cleanup_vector deletes
/// (treesit_delete_query).  The compiled query is shared with the
/// captures that run it (an Rc, one pointer).  Emaxx makes a cursor for
/// each capture: GNU's `cursor' word stays zero.  40 bytes with the
/// header.
#[repr(C)]
pub struct LispTsQuery {
    pub(crate) language: Cell<Value>,
    pub(crate) source: Cell<Value>,
    query: Cell<Option<Rc<tree_sitter::Query>>>,
    _cursor: usize,
}

// The layouts gdb's `ptype /o' gives in the configured GNU build,
// counted from the vector header.
const _: () = {
    use std::mem::{offset_of, size_of};
    assert!(offset_of!(LispTsParser, language_symbol) + HEADER == 8);
    assert!(offset_of!(LispTsParser, after_change_functions) + HEADER == 16);
    assert!(offset_of!(LispTsParser, tag) + HEADER == 24);
    assert!(offset_of!(LispTsParser, last_set_ranges) + HEADER == 32);
    assert!(offset_of!(LispTsParser, buffer) + HEADER == 40);
    assert!(offset_of!(LispTsParser, parser) + HEADER == 48);
    assert!(offset_of!(LispTsParser, tree) + HEADER == 56);
    assert!(offset_of!(LispTsParser, parsed_tick) + HEADER == 64);
    assert!(offset_of!(LispTsParser, need_reparse) + HEADER == 88);
    assert!(offset_of!(LispTsParser, visible_beg) + HEADER == 96);
    assert!(offset_of!(LispTsParser, visible_end) + HEADER == 104);
    assert!(offset_of!(LispTsParser, timestamp) + HEADER == 112);
    assert!(offset_of!(LispTsParser, deleted) + HEADER == 120);
    assert!(offset_of!(LispTsParser, _within_reparse) + HEADER == 121);
    assert!(HEADER + size_of::<LispTsParser>() == 128);
    assert!(offset_of!(LispTsNode, parser) + HEADER == 8);
    assert!(offset_of!(LispTsNode, node) + HEADER == 16);
    assert!(offset_of!(LispTsNode, timestamp) + HEADER == 48);
    assert!(HEADER + size_of::<LispTsNode>() == 56);
    assert!(offset_of!(LispTsQuery, language) + HEADER == 8);
    assert!(offset_of!(LispTsQuery, source) + HEADER == 16);
    assert!(offset_of!(LispTsQuery, query) + HEADER == 24);
    assert!(offset_of!(LispTsQuery, _cursor) + HEADER == 32);
    assert!(HEADER + size_of::<LispTsQuery>() == 40);
};

impl crate::lisp::alloc::vectors::Vectorlike for LispTsParser {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::TsParser;
    /// PSEUDOVECSIZE (struct Lisp_TS_Parser, buffer).
    const LISP_SLOTS: usize = 5;
}

impl crate::lisp::alloc::vectors::Vectorlike for LispTsNode {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::TsNode;
    /// PSEUDOVECSIZE (struct Lisp_TS_Node, parser).
    const LISP_SLOTS: usize = 1;
}

impl crate::lisp::alloc::vectors::Vectorlike for LispTsQuery {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::TsCompiledQuery;
    /// PSEUDOVECSIZE (struct Lisp_TS_Query, source).
    const LISP_SLOTS: usize = 2;
}

/// A parser, XTS_PARSER of one: eq by address.
#[derive(Clone, Copy)]
pub struct TsParserRef(crate::lisp::alloc::VectorlikeRef<LispTsParser>);

/// A node, XTS_NODE of one: eq by address.
#[derive(Clone, Copy)]
pub struct TsNodeRef(crate::lisp::alloc::VectorlikeRef<LispTsNode>);

/// A compiled query, XTS_COMPILED_QUERY of one: eq by address.
#[derive(Clone, Copy)]
pub struct TsQueryRef(crate::lisp::alloc::VectorlikeRef<LispTsQuery>);

/// The handle of a pseudovector kind: HANDLE over a VectorlikeRef of
/// OBJECT, whose Lisp value is Value::VARIANT; eq by address.  The
/// tree-sitter kinds', SQLite's and the fonts'.
macro_rules! pseudovector_handle {
    ($handle:ident, $object:ty, $variant:ident) => {
        impl $handle {
            /// The object HEADER heads.
            ///
            /// # Safety
            /// HEADER is an allocated pseudovector of the handle's kind.
            #[inline]
            pub(crate) unsafe fn from_raw(header: *mut crate::lisp::alloc::VectorHeader) -> Self {
                // SAFETY: the caller's contract.
                Self(unsafe { crate::lisp::alloc::VectorlikeRef::from_raw(header) })
            }

            /// allocate_pseudovector of OBJECT, with allocate_vectorlike's
            /// tally_consing of its bytes.
            fn allocate(object: $object) -> Self {
                crate::lisp::native_comp::note_lisp_allocation(
                    std::mem::size_of::<crate::lisp::alloc::VectorHeader>()
                        + std::mem::size_of::<$object>(),
                );
                Self(crate::lisp::alloc::VectorlikeRef::allocate(object))
            }

            /// The object as a Lisp value.
            #[inline]
            pub(crate) fn value(self) -> crate::lisp::types::Value {
                crate::lisp::types::Value::$variant(self)
            }

            /// The object's address.
            #[inline]
            pub(crate) fn identity(self) -> usize {
                self.0.identity()
            }

            /// The object's mark, which the collector's checks read.
            #[inline]
            pub(crate) fn mark_bit(&self) -> crate::lisp::alloc::vectors::VectorMark<'_> {
                self.0.mark_bit()
            }
        }

        impl std::ops::Deref for $handle {
            type Target = $object;

            #[inline]
            fn deref(&self) -> &$object {
                &self.0
            }
        }

        impl PartialEq for $handle {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                self.0.ptr_eq(&other.0)
            }
        }

        impl Eq for $handle {}

        impl std::fmt::Debug for $handle {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}<0x{:x}>", stringify!($variant), self.identity())
            }
        }
    };
}
pub(crate) use pseudovector_handle;

pseudovector_handle!(TsParserRef, LispTsParser, TsParser);
pseudovector_handle!(TsNodeRef, LispTsNode, TsNode);
pseudovector_handle!(TsQueryRef, LispTsQuery, TsCompiledQuery);

impl TsParserRef {
    /// The buffer the parser was made for (XBUFFER (parser->buffer)).
    pub(crate) fn buffer_object(self) -> crate::lisp::types::BufferRef {
        match self.buffer.get().kind() {
            Kind::Buffer(buffer) => buffer,
            _ => unreachable!("a parser's buffer is a buffer"),
        }
    }

    /// The root of the parser's tree, if it has one, as a TSNode.
    pub(crate) fn root(self) -> Option<tree_sitter::ffi::TSNode> {
        let tree = self.tree.take();
        let root = tree.as_ref().map(|tree| tree.root_node().into_raw());
        self.tree.set(tree);
        root
    }
}

impl TsNodeRef {
    /// The node's parser (XTS_NODE (node)->parser).
    pub(crate) fn parser_object(self) -> TsParserRef {
        match self.parser.get().kind() {
            Kind::TsParser(parser) => parser,
            _ => unreachable!("a node's parser is a parser"),
        }
    }

    /// treesit_node_uptodate_p: the parser has not parsed again since the
    /// node was made, so its TSNode still lies in the parser's tree.
    pub(crate) fn uptodate(self) -> bool {
        self.timestamp == self.parser_object().timestamp.get()
    }

    /// The node's TSNode, which only an up-to-date node may read.
    pub(crate) fn raw(self) -> tree_sitter::ffi::TSNode {
        self.node
    }
}

impl TsQueryRef {
    /// The compiled query, if it has been compiled.
    pub(crate) fn compiled(self) -> Option<Rc<tree_sitter::Query>> {
        let query = self.query.take();
        let compiled = query.clone();
        self.query.set(query);
        compiled
    }
}

/// treesit_node_eq: ts_node_eq of the two nodes' TSNodes, their trees
/// and ids compared (nothing of either is read).
pub(crate) fn treesit_node_eq(left: TsNodeRef, right: TsNodeRef) -> bool {
    left.node.id == right.node.id && left.node.tree == right.node.tree
}

/// make_treesit_parser: a parser of LANGUAGE for BUFFER with TAG, which
/// needs a parse.
fn new_parser(
    parser: tree_sitter::Parser,
    language: Value,
    buffer: crate::lisp::types::BufferRef,
    tag: Value,
) -> TsParserRef {
    TsParserRef::allocate(LispTsParser {
        language_symbol: Cell::new(language),
        after_change_functions: Cell::new(Value::Nil),
        tag: Cell::new(tag),
        last_set_ranges: Cell::new(Value::Nil),
        buffer: Cell::new(Value::Buffer(buffer)),
        parser: Cell::new(Some(parser)),
        tree: Cell::new(None),
        parsed_tick: Cell::new(0),
        _input: [0; 2],
        need_reparse: Cell::new(true),
        visible_beg: Cell::new(0),
        visible_end: Cell::new(0),
        timestamp: Cell::new(0),
        deleted: Cell::new(false),
        _within_reparse: false,
    })
}

/// make_treesit_node: NODE of PARSER's tree as it was at TIMESTAMP.
fn new_node(parser: TsParserRef, node: tree_sitter::ffi::TSNode, timestamp: u64) -> Value {
    TsNodeRef::allocate(LispTsNode {
        parser: Cell::new(parser.value()),
        node,
        timestamp,
    })
    .value()
}

/// make_treesit_query: QUERY of LANGUAGE, compiled at its first use.
fn new_query(language: Value, source: Value) -> TsQueryRef {
    TsQueryRef::allocate(LispTsQuery {
        language: Cell::new(language),
        source: Cell::new(source),
        query: Cell::new(None),
        _cursor: 0,
    })
}

/// XTS_PARSER of VALUE, if it is a parser (TS_PARSERP).
pub(crate) fn ts_parser(value: &Value) -> Option<TsParserRef> {
    match value.kind() {
        Kind::TsParser(parser) => Some(parser),
        _ => None,
    }
}

/// XTS_NODE of VALUE, if it is a node (TS_NODEP).
pub(crate) fn ts_node(value: &Value) -> Option<TsNodeRef> {
    match value.kind() {
        Kind::TsNode(node) => Some(node),
        _ => None,
    }
}

/// XTS_COMPILED_QUERY of VALUE, if it is a compiled query
/// (TS_COMPILED_QUERY_P).
pub(crate) fn ts_query(value: &Value) -> Option<TsQueryRef> {
    match value.kind() {
        Kind::TsCompiledQuery(query) => Some(query),
        _ => None,
    }
}

/// treesit_check_parser: CHECK_TS_PARSER, and not deleted.
fn check_parser(value: &Value) -> Result<TsParserRef, LispError> {
    let parser = ts_parser(value)
        .ok_or_else(|| LispError::TypeError("treesit-parser-p".into(), value.type_name()))?;
    if parser.deleted.get() {
        return Err(treesit_signal("treesit-parser-deleted", [*value]));
    }
    Ok(parser)
}

/// CHECK_TS_NODE.
fn check_node(value: &Value) -> Result<TsNodeRef, LispError> {
    ts_node(value).ok_or_else(|| LispError::WrongTypeArgument("treesit-node-p".into(), *value))
}

/// LIST without its cells whose car is ELEMENT, unlinked in place
/// (Fdelete of a parser, which `equal' compares by identity).
fn delete_from_list(list: Value, element: Value) -> Value {
    let mut head = list;
    let mut previous: Option<crate::lisp::types::SharedCons> = None;
    let mut tail = list;
    while let Kind::Cons(cell) = tail.kind() {
        let next = cell.cdr.get();
        if cell.car.get().eq_value(element) {
            match previous {
                None => head = next,
                Some(previous) => previous.cdr.set(next),
            }
        } else {
            previous = Some(cell);
        }
        tail = next;
    }
    head
}

impl Interpreter {
    /// treesit_load_language of the symbol LANGUAGE.
    pub(crate) fn require_treesit_language(
        &mut self,
        language_symbol: Value,
    ) -> Result<tree_sitter::Language, LispError> {
        // Fsymbol_name (language_symbol), whatever obarray it is in.
        let language = language_symbol.as_symbol_object()?.name_text();
        let language = language.as_str();
        if let Some(state) = self
            .treesit_languages
            .iter()
            .find(|state| state.symbol == language)
        {
            return Ok(state.language.clone());
        }

        let default_library = format!("libtree-sitter-{language}");
        let default_function = format!("tree_sitter_{}", language.replace('-', "_"));
        let (library_base, function) = language_override(self, language_symbol)?
            .unwrap_or((default_library, default_function));
        let mut errors = Vec::new();

        for candidate in language_candidates(self, &library_base)? {
            // SAFETY: Grammar modules expose a no-argument constructor with the
            // Tree-sitter C ABI.  `Language` is repr(transparent) over that
            // pointer, and the library it lies in is never unloaded.
            let library = match unsafe { libloading::Library::new(&candidate) } {
                Ok(library) => library,
                Err(error) => {
                    errors.push(Value::String(SharedText::new(error.to_string())));
                    continue;
                }
            };
            let language_value = unsafe {
                let constructor = library
                    .get::<unsafe extern "C" fn() -> tree_sitter::Language>(function.as_bytes())
                    .map_err(|error| {
                        load_error(
                            "symbol-error",
                            [Value::String(SharedText::new(error.to_string()))],
                        )
                    })?;
                constructor()
            };
            let mut parser = tree_sitter::Parser::new();
            if parser.set_language(&language_value).is_err() {
                return Err(load_error(
                    "version-mismatch",
                    [Value::Integer(language_value.abi_version() as i64)],
                ));
            }
            // treesit_load_language's dynlib_open is never closed, and
            // this library is not either: a parser and its tree read the
            // language's tables, and the sweep's cleanup_vector deletes
            // them whenever it frees the objects, also after this
            // interpreter is gone (the allocator is the process's).
            std::mem::forget(library);
            self.treesit_languages.push(TreeSitterLanguageState {
                symbol: language.to_string(),
                language: language_value.clone(),
            });
            return Ok(language_value);
        }
        Err(load_error("not-found", errors))
    }

    #[cfg(test)]
    pub(crate) fn register_treesit_language_for_test(
        &mut self,
        symbol: &str,
        language: tree_sitter::Language,
    ) {
        self.treesit_languages.push(TreeSitterLanguageState {
            symbol: symbol.to_string(),
            language,
        });
    }

    /// Ftreesit_parser_create's reuse: the parser on LIST_BUFFER's
    /// ts_parser_list whose language and tag are LANGUAGE and TAG.
    pub(crate) fn reusable_treesit_parser(
        &self,
        language: &Value,
        list_buffer: crate::lisp::types::BufferRef,
        tag: &Value,
    ) -> Option<Value> {
        let mut tail = list_buffer.ts_parser_list.get();
        while let Some((parser, rest)) = tail.cons_values() {
            if let Some(object) = ts_parser(&parser)
                && object.tag.get().eq_value(*tag)
                && object.language_symbol.get().eq_value(*language)
            {
                return Some(parser);
            }
            tail = rest;
        }
        None
    }

    /// Ftreesit_parser_create's new parser: of LANGUAGE for BUFFER with
    /// TAG, consed onto LIST_BUFFER's ts_parser_list (BUFFER's base
    /// buffer's, or BUFFER's own).
    pub(crate) fn create_treesit_parser(
        &mut self,
        language: Value,
        buffer: crate::lisp::types::BufferRef,
        list_buffer: crate::lisp::types::BufferRef,
        tag: Value,
    ) -> Result<Value, LispError> {
        let grammar = self.require_treesit_language(language)?;
        let mut parser = tree_sitter::Parser::new();
        parser.set_language(&grammar).map_err(|_| {
            load_error(
                "version-mismatch",
                [Value::Integer(grammar.abi_version() as i64)],
            )
        })?;
        let object = new_parser(parser, language, buffer, tag).value();
        list_buffer
            .ts_parser_list
            .set(Value::cons(object, list_buffer.ts_parser_list.get()));
        Ok(object)
    }

    /// Ftreesit_parser_delete: PARSER off its buffer's ts_parser_list,
    /// and deleted.
    pub(crate) fn delete_treesit_parser(&mut self, value: &Value) -> Result<(), LispError> {
        let parser = check_parser(value)?;
        let buffer = parser.buffer_object();
        buffer
            .ts_parser_list
            .set(delete_from_list(buffer.ts_parser_list.get(), *value));
        parser.deleted.set(true);
        Ok(())
    }

    /// reset_buffer_local_variables's and reset_buffer's reset of
    /// ts_parser_list, a slot with a per-buffer index and not
    /// permanent-local: the buffer ID lists no parser, and its parsers
    /// stay parsers.
    pub(crate) fn reset_treesit_parser_list(&mut self, id: u64) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.ts_parser_list.set(Value::Nil);
        }
    }

    pub(crate) fn treesit_parser_details(
        &self,
        value: &Value,
    ) -> Result<(Value, Value, Value, Value, Vec<Value>), LispError> {
        let parser = check_parser(value)?;
        // Ftreesit_parser_notifiers: after_change_functions, which
        // treesit-parser-add-notifier conses onto, reversed.
        let mut notifiers = parser.after_change_functions.get().to_vec()?;
        notifiers.reverse();
        Ok((
            parser.buffer.get(),
            parser.language_symbol.get(),
            parser.tag.get(),
            parser.last_set_ranges.get(),
            notifiers,
        ))
    }

    /// Ftreesit_parser_add_notifier: FUNCTION consed onto the parser's
    /// after_change_functions unless it is there (Fmemq).
    pub(crate) fn add_treesit_notifier(
        &mut self,
        parser: &Value,
        function: Value,
    ) -> Result<(), LispError> {
        let parser = check_parser(parser)?;
        let functions = parser.after_change_functions.get();
        if !functions.to_vec()?.iter().any(|f| f.eq_value(function)) {
            parser
                .after_change_functions
                .set(Value::cons(function, functions));
        }
        Ok(())
    }

    /// Ftreesit_parser_remove_notifier: Fdelq of FUNCTION from the
    /// parser's after_change_functions.
    pub(crate) fn remove_treesit_notifier(
        &mut self,
        parser: &Value,
        function: &Value,
    ) -> Result<(), LispError> {
        let parser = check_parser(parser)?;
        parser.after_change_functions.set(delete_from_list(
            parser.after_change_functions.get(),
            *function,
        ));
        Ok(())
    }

    /// Ftreesit_parser_list's walk of LIST_BUFFER's ts_parser_list: the
    /// parsers of LANGUAGE (any, when none) with TAG (any, when t).
    pub(crate) fn treesit_parser_list(
        &self,
        list_buffer: crate::lisp::types::BufferRef,
        language: Option<&Value>,
        tag: &Value,
    ) -> Vec<Value> {
        let mut parsers = Vec::new();
        let mut tail = list_buffer.ts_parser_list.get();
        while let Some((parser, rest)) = tail.cons_values() {
            if let Some(object) = ts_parser(&parser)
                && language.is_none_or(|language| object.language_symbol.get().eq_value(*language))
                && (*tag == Value::T || object.tag.get().eq_value(*tag))
            {
                parsers.push(parser);
            }
            tail = rest;
        }
        parsers
    }

    /// treesit_ensure_parsed: the parser's tree made anew when the buffer
    /// changed, its accessible region moved or its ranges were set since
    /// the last parse; each new tree a new timestamp.
    pub(crate) fn ensure_treesit_parsed(&mut self, value: &Value) -> Result<(), LispError> {
        let parser = check_parser(value)?;
        let buffer_id = parser.buffer_object().id;
        let buffer = self
            .get_buffer_by_id(buffer_id)
            .ok_or_else(|| treesit_signal("treesit-parser-buffer-killed", [*value]))?;
        let tick = buffer.chars_modified_tick();
        // BUF_BEGV_BYTE and BUF_ZV_BYTE.
        let visible_region = (
            buffer
                .storage_byte_position(buffer.point_min())
                .expect("point-min is a buffer position"),
            buffer
                .storage_byte_position(buffer.point_max())
                .expect("point-max is a buffer position"),
        );
        if !parser.need_reparse.get()
            && parser.parsed_tick.get() == tick
            && (parser.visible_beg.get(), parser.visible_end.get()) == visible_region
        {
            return Ok(());
        }
        let text = buffer.buffer_string();
        let ranges = included_ranges(&buffer, &parser.last_set_ranges.get())?;
        drop(buffer);
        let mut ts_parser = parser
            .parser
            .take()
            .expect("a parser's TSParser is there between parses");
        let set = ts_parser.set_included_ranges(&ranges);
        let tree = set.is_ok().then(|| {
            ts_parser.reset();
            ts_parser.parse(&text, None)
        });
        parser.parser.set(Some(ts_parser));
        let Some(tree) = tree else {
            return Err(treesit_signal(
                "treesit-range-invalid",
                [parser.last_set_ranges.get()],
            ));
        };
        let parsed = tree.is_some();
        parser.tree.set(tree);
        if !parsed {
            return Err(treesit_signal(
                "treesit-error",
                [Value::String(SharedText::from_host_str(
                    "Tree-sitter parser returned no tree",
                ))],
            ));
        }
        parser.need_reparse.set(false);
        parser.parsed_tick.set(tick);
        parser.visible_beg.set(visible_region.0);
        parser.visible_end.set(visible_region.1);
        parser
            .timestamp
            .set(parser.timestamp.get().saturating_add(1));
        Ok(())
    }

    /// Ftreesit_parser_root_node.
    pub(crate) fn treesit_root_node(&mut self, parser: &Value) -> Result<Value, LispError> {
        self.ensure_treesit_parsed(parser)?;
        let object = check_parser(parser)?;
        let root = object
            .root()
            .expect("ensure_treesit_parsed installed a tree");
        Ok(new_node(object, root, object.timestamp.get()))
    }

    /// The node's buffer is live: treesit_node_buffer_live_p.
    fn treesit_node_buffer_live(&self, node: TsNodeRef) -> bool {
        self.has_buffer_id(node.parser_object().buffer_object().id)
    }

    pub(crate) fn treesit_node_outdated(&self, value: &Value) -> Result<bool, LispError> {
        Ok(!check_node(value)?.uptodate())
    }

    pub(crate) fn treesit_node_live(&self, value: &Value) -> Result<bool, LispError> {
        let node = check_node(value)?;
        Ok(!node.parser_object().deleted.get() && self.treesit_node_buffer_live(node))
    }

    /// treesit_check_node: VALUE a node, up to date and of a live
    /// buffer.
    fn checked_node(&self, value: &Value) -> Result<TsNodeRef, LispError> {
        let node = check_node(value)?;
        if !node.uptodate() {
            return Err(treesit_signal("treesit-node-outdated", [*value]));
        }
        if !self.treesit_node_buffer_live(node) {
            return Err(treesit_signal("treesit-node-buffer-killed", [*value]));
        }
        Ok(node)
    }

    /// treesit_check_node, then F of the node's TSNode, which lies in its
    /// parser's tree while the node is up to date, and of its parser.
    pub(crate) fn with_treesit_node<R>(
        &self,
        value: &Value,
        f: impl FnOnce(tree_sitter::Node<'_>, TsParserRef) -> R,
    ) -> Result<R, LispError> {
        let node = self.checked_node(value)?;
        // SAFETY: the node is up to date, so its parser holds the tree
        // its TSNode lies in, unchanged since the node was made; the
        // parser lives while the node, which holds it, is reached.
        let resolved = unsafe { tree_sitter::Node::from_raw(node.raw()) };
        Ok(f(resolved, node.parser_object()))
    }

    /// `with_treesit_node' with the root of the node's tree for F.
    pub(crate) fn with_treesit_tree<R>(
        &self,
        value: &Value,
        f: impl FnOnce(tree_sitter::Node<'_>, tree_sitter::Node<'_>) -> R,
    ) -> Result<R, LispError> {
        let node = self.checked_node(value)?;
        let root = node
            .parser_object()
            .root()
            .expect("an up-to-date node's parser has its tree");
        // SAFETY: as `with_treesit_node''s; ROOT is that tree's root.
        let (resolved, root) = unsafe {
            (
                tree_sitter::Node::from_raw(node.raw()),
                tree_sitter::Node::from_raw(root),
            )
        };
        Ok(f(resolved, root))
    }

    /// make_treesit_node of RELATED, a node of SOURCE's tree (nil for
    /// none), with SOURCE's parser and timestamp: Lisp run since RELATED
    /// was read (a query's predicates, a search's) may have parsed again,
    /// which leaves the new node outdated, as SOURCE is.
    pub(crate) fn related_treesit_node(
        &mut self,
        source: &Value,
        related: Option<tree_sitter::ffi::TSNode>,
    ) -> Result<Value, LispError> {
        let Some(related) = related else {
            return Ok(Value::Nil);
        };
        let source = check_node(source)?;
        Ok(new_node(source.parser_object(), related, source.timestamp))
    }

    /// treesit.c's Ftreesit_node_start and Ftreesit_node_end: the node's
    /// byte offset in its tree plus its parser's visible_beg, the
    /// accessible region's beginning when the tree was parsed, made a
    /// character position by buf_bytepos_to_charpos.  A narrowing or a
    /// change since leaves the span as the tree has it, even past the
    /// buffer's end: there buf_bytepos_to_charpos counts on from ZV, as
    /// many characters as bytes past Z (GNU's answer when ZV is Z).
    pub(crate) fn treesit_node_position(
        &self,
        node: &Value,
        start: bool,
    ) -> Result<usize, LispError> {
        self.with_treesit_node(node, |node, parser| {
            let byte = if start {
                node.start_byte()
            } else {
                node.end_byte()
            };
            let buffer = self
                .get_buffer_by_id(parser.buffer_object().id)
                .expect("node buffer liveness was checked");
            let bytepos = parser.visible_beg.get() + byte;
            let z = buffer.size_total() + 1;
            let z_byte = buffer
                .storage_byte_position(z)
                .expect("Z is a buffer position");
            if bytepos >= z_byte {
                return z + (bytepos - z_byte);
            }
            buffer
                .storage_byte_to_position(bytepos)
                .expect("a byte before Z_BYTE is the text's")
        })
    }

    pub(crate) fn treesit_node_relative_byte(
        &self,
        node: &Value,
        position: i64,
    ) -> Result<usize, LispError> {
        self.with_treesit_node(node, |_, parser| {
            let buffer = self
                .get_buffer_by_id(parser.buffer_object().id)
                .expect("node buffer liveness was checked");
            let Ok(position) = usize::try_from(position) else {
                return Err(treesit_signal(
                    "args-out-of-range",
                    [Value::Integer(position)],
                ));
            };
            if !(buffer.point_min()..=buffer.point_max()).contains(&position) {
                return Err(treesit_signal(
                    "args-out-of-range",
                    [Value::Integer(position as i64)],
                ));
            }
            let visible_start = buffer
                .storage_byte_position(buffer.point_min())
                .expect("point-min is a valid buffer position");
            Ok(buffer
                .storage_byte_position(position)
                .expect("validated buffer position")
                - visible_start)
        })?
    }

    pub(crate) fn set_treesit_included_ranges(
        &mut self,
        parser: &Value,
        ranges: Value,
    ) -> Result<(), LispError> {
        let object = check_parser(parser)?;
        let buffer = self
            .get_buffer_by_id(object.buffer_object().id)
            .ok_or_else(|| treesit_signal("treesit-parser-buffer-killed", [*parser]))?;
        included_ranges(&buffer, &ranges)?;
        drop(buffer);
        object.last_set_ranges.set(ranges);
        object.need_reparse.set(true);
        Ok(())
    }

    /// make_treesit_query: QUERY of LANGUAGE, compiled at its first use.
    pub(crate) fn create_treesit_query(&mut self, language: Value, source: Value) -> Value {
        new_query(language, source).value()
    }

    /// The query compiled from VALUE's source, stored in it for its later
    /// uses.
    pub(crate) fn cache_treesit_query(&mut self, value: TsQueryRef, query: Rc<tree_sitter::Query>) {
        value.query.set(Some(query));
    }
}

impl Interpreter {
    /// print.c's text of the parser, node or compiled query VALUE: a
    /// parser's language's name; a node's type (quoted when it is not
    /// named) and span, or `-outdated' or `-in-killed-buffer'.
    pub(crate) fn print_treesit_object(&self, value: &Value) -> String {
        match value.kind() {
            Kind::TsParser(parser) => format!(
                "#<treesit-parser for {}>",
                parser
                    .language_symbol
                    .get()
                    .as_symbol_object()
                    .map(|language| language.name_text())
                    .unwrap_or_default()
            ),
            Kind::TsNode(node) => {
                if !node.uptodate() {
                    return "#<treesit-node-outdated>".into();
                }
                if !self.treesit_node_buffer_live(node) {
                    return "#<treesit-node-in-killed-buffer>".into();
                }
                // Up to date and of a live buffer: none of these signals.
                let (kind, named) = self
                    .with_treesit_node(value, |node, _| (node.kind().to_string(), node.is_named()))
                    .expect("a checked node");
                let start = self
                    .treesit_node_position(value, true)
                    .expect("a checked node's start");
                let end = self
                    .treesit_node_position(value, false)
                    .expect("a checked node's end");
                let delimiter = if named { "" } else { "\"" };
                format!("#<treesit-node {delimiter}{kind}{delimiter} in {start}-{end}>")
            }
            _ => "#<treesit-compiled-query>".into(),
        }
    }
}
