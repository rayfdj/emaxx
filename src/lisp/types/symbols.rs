//! Canonical symbols owned by an editor entry.
//!
//! GNU's Vobarray and Qsymbol references belong to one Emacs process. An
//! embedded process may run successive editors, so their canonical objects
//! must have separate owners even while the allocator uses one serialized
//! heap. The active owner is selected at the editor boundary, not per VM
//! instruction. Interpreter states retain their owner for GC and parked calls.

use super::obarray::{Buckets, StandardBuckets, text_key};
use super::{SymbolName, Value};
use crate::lisp::alloc::vectors::hash_tables::DescriptorPool;
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;

// globals.h's defsym_name[], which lread.c compiles in (DEFINE_SYMBOLS)
// for init_obarray_once: one generated table per supported target,
// selected as the native subrs' tables are (`native_comp').  Each is the
// pinned GNU build's own list for that target, so an index is that
// build's iQfoo.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[path = "generated_lispsym_names_aarch64_apple_darwin.rs"]
mod generated_lispsym_names;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "generated_lispsym_names_x86_64_unknown_linux_gnu.rs"]
mod generated_lispsym_names;
pub(crate) use generated_lispsym_names::LISPSYM_NAMES;

#[path = "defsym_key_names.rs"]
mod defsym_key_names;
use defsym_key_names::DEFSYM_KEY_NAMES;

/// A Rust text's address with its length in the high bits a user-space
/// address leaves clear (`SymbolName::find_interned'), each in the slot
/// one multiply picks: the symbol last found for a text there.  A slot
/// answers only for its key and is checked against the symbol's own name
/// (its Lisp string's bytes; oblookup also compares the characters, which
/// the same bytes give a found name as they give the text, as
/// `find_interned' says, and a count of them at each hit cost 500
/// instructions of a call-interactively by its spec, the callint-p probe),
/// so a runtime-built text whose storage is reused merely misses; a
/// table that filled with such texts and was emptied when full (every
/// name built with `format', every resolved alias) lost the literal names
/// with them.
///
/// A slot is filled only with a symbol of the initial obarray, which the
/// obarray keeps.  Funintern leaves the slot, whose hit then requires the
/// symbol's `interned' field to be the initial obarray's; such a slot does
/// not keep its symbol, so the collection empties it before the sweep can
/// free the symbol (`release_uninterned'), once a Funintern has left one.
pub(super) struct AddressNames {
    slots: Box<[(usize, Option<SymbolName>)]>,
    /// A Funintern since the last `release_uninterned'.
    uninterned: bool,
}

const ADDRESS_SLOT_BITS: u32 = 12;

impl Default for AddressNames {
    fn default() -> Self {
        Self {
            slots: vec![(0, None); 1 << ADDRESS_SLOT_BITS].into_boxed_slice(),
            uninterned: false,
        }
    }
}

impl AddressNames {
    #[inline]
    fn slot(key: usize) -> usize {
        key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (usize::BITS - ADDRESS_SLOT_BITS)
    }

    #[inline]
    pub(super) fn get(&self, key: usize) -> Option<SymbolName> {
        match self.slots[Self::slot(key)] {
            (found, symbol) if found == key => symbol,
            _ => None,
        }
    }

    pub(super) fn insert(&mut self, key: usize, symbol: SymbolName) {
        self.slots[Self::slot(key)] = (key, Some(symbol));
    }

    /// Funintern: a slot may now name a symbol no obarray keeps.
    fn note_uninterned(&mut self) {
        self.uninterned = true;
    }

    /// The collection's pass, after a Funintern, before the sweep: empty
    /// each slot whose symbol is no longer in the initial obarray, so no
    /// slot outlives its symbol.
    fn release_uninterned(&mut self) {
        if !std::mem::take(&mut self.uninterned) {
            return;
        }
        for slot in self.slots.iter_mut() {
            if slot.1.is_some_and(|symbol| {
                symbol.cell().interned() != crate::lisp::alloc::SymbolInterned::InInitialObarray
            }) {
                *slot = (0, None);
            }
        }
    }
}

/// The obarray's hash of a name: fns.c's `hash_string', which oblookup
/// takes of the name's bytes -- the length, then a word at a time (at most
/// eight steps across a long name, and its last word), or a short name's
/// bytes in one word -- each combined by lisp.h's `sxhash_combine'.
/// `finish' spreads the result over the word: GNU reduces it modulo the
/// obarray's size, while this table takes its probe filter from the top
/// bits, which the combination leaves empty for a short name.
#[derive(Default)]
pub(crate) struct ObarrayHasher(u64);

/// lisp.h's `sxhash_combine'.
#[inline(always)]
pub(crate) fn sxhash_combine(x: u64, y: u64) -> u64 {
    (x << 4).wrapping_add(x >> (u64::BITS - 4)).wrapping_add(y)
}

/// The little-endian word at AT of BYTES, which holds it.
#[inline(always)]
pub(crate) fn read_word(bytes: &[u8], at: usize) -> u64 {
    assert!(at + 8 <= bytes.len());
    // SAFETY: the eight bytes at AT are inside BYTES.
    u64::from_le(unsafe { bytes.as_ptr().add(at).cast::<u64>().read_unaligned() })
}

#[inline(always)]
pub(crate) fn read_u32(bytes: &[u8], at: usize) -> u32 {
    assert!(at + 4 <= bytes.len());
    // SAFETY: the four bytes at AT are inside BYTES.
    u32::from_le(unsafe { bytes.as_ptr().add(at).cast::<u32>().read_unaligned() })
}

#[inline(always)]
pub(crate) fn read_u16(bytes: &[u8], at: usize) -> u16 {
    assert!(at + 2 <= bytes.len());
    // SAFETY: the two bytes at AT are inside BYTES.
    u16::from_le(unsafe { bytes.as_ptr().add(at).cast::<u16>().read_unaligned() })
}

/// fns.c's `hash_string' of BYTES.
#[inline]
pub(crate) fn hash_string(bytes: &[u8]) -> u64 {
    const WORD: usize = std::mem::size_of::<u64>();
    let len = bytes.len();
    let mut hash = len as u64;
    if len >= WORD {
        let step = WORD.max(len >> 3);
        let mut at = 0;
        while at + WORD <= len {
            hash = sxhash_combine(hash, read_word(bytes, at));
            at += step;
        }
        sxhash_combine(hash, read_word(bytes, len - WORD))
    } else {
        let mut tail = 0_u64;
        let mut at = 0;
        if len - at >= 4 {
            tail = (tail << 32) + u64::from(read_u32(bytes, at));
            at += 4;
        }
        if len - at >= 2 {
            tail = (tail << 16) + u64::from(read_u16(bytes, at));
            at += 2;
        }
        if at < len {
            tail = (tail << 8) + u64::from(bytes[at]);
        }
        sxhash_combine(hash, tail)
    }
}

impl std::hash::Hasher for ObarrayHasher {
    #[inline]
    fn finish(&self) -> u64 {
        (self.0 ^ (self.0 >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = sxhash_combine(self.0, hash_string(bytes));
    }

    /// `str's terminator, which the name's hash leaves out.
    #[inline]
    fn write_u8(&mut self, _: u8) {}
}

pub(crate) type ObarrayBuildHasher = std::hash::BuildHasherDefault<ObarrayHasher>;

/// The slot keys' names: names GNU has no DEFSYM for that Rust code reads
/// through a key (`cached_symbol!'), in the order their slots have had:
/// C variables (DEFVAR_LISP and its like, which C reads as Vfoo, BVAR or
/// KVAR), a few DEFUNs' names, keymap.c's `mouse-1' to `mouse-5' and
/// names only GNU's Lisp uses.  None is an entry of the lispsym table
/// compiled in (the check is below `SlotKey').  The DEFSYM keys' names
/// are `DEFSYM_KEY_NAMES' (defsym_key_names.rs).
const SLOT_KEY_NAMES: &[&str] = &[
    "inhibit-eol-conversion",
    "enable-character-translation",
    "standard-translation-table-for-encode",
    "standard-translation-table-for-decode",
    "last-coding-system-used",
    "disable-ascii-optimization",
    "parse-sexp-lookup-properties",
    "syntax-propertize--done",
    "parse-sexp-ignore-comments",
    "multibyte-syntax-as-symbol",
    "open-paren-in-column-0-is-defun-start",
    "comment-use-syntax-ppss",
    "words-include-escapes",
    "describe-bindings-check-shadowing-in-ranges",
    "meta-prefix-char",
    "cache-long-scans",
    "char-property-alias-alist",
    "default-text-properties",
    "text-property-default-nonsticky",
    "inhibit-field-text-motion",
    "buffer-access-fontified-property",
    "buffer-saved-size",
    "search-spaces-regexp",
    "unicode-category-table",
    "word-separating-categories",
    "word-combining-categories",
    "print-number-table",
    "print-charset-text-property",
    "print-escape-newlines",
    "print-escape-control-characters",
    "internal-make-interpreted-closure-function",
    "undo-inhibit-record-point",
    "attempt-orderly-shutdown-on-fatal-signal",
    "buffer-file-truename",
    "combine-after-change-calls",
    "char-code-property-alist",
    "last-command",
    "real-last-command",
    "keyboard-translate-table",
    "last-repeatable-command",
    "prefix-arg",
    "last-prefix-arg",
    "defining-kbd-macro",
    "last-kbd-macro",
    "system-key-alist",
    "window-system",
    "default-minibuffer-frame",
    "input-decode-map",
    "local-function-key-map",
    "quit-flag",
    "throw-on-input",
    "load-path",
    "max-lisp-eval-depth",
    "messages-buffer-name",
    "message-log-max",
    "text-conversion-style",
    "print-circle",
    "print-continuous-numbering",
    "print-gensym",
    "print-integers-as-characters",
    "print-length",
    "print-level",
    "print-quoted",
    "noninteractive",
    "clear-message-function",
    "inhibit-message",
    "find-word-boundary-function-table",
    "internal--text-quoting-flag",
    "internal--top-level-message",
    "standard-display-table",
    "buffer-backed-up",
    "buffer-auto-save-file-name",
    "major-mode",
    "local-minor-modes",
    "mode-name",
    "buffer-file-format",
    "buffer-auto-save-file-format",
    "point-before-scroll",
    "buffer-invisibility-spec",
    "buffer-display-count",
    "buffer-display-time",
    "inhibit-file-name-handlers",
    "read-symbol-shorthands",
    "memory-full",
    "face--new-frame-defaults",
    "tab-width",
    "ctl-arrow",
    "selective-display",
    "buffer-display-table",
    "text-quoting-style",
    "locale-coding-system",
    "signal-hook-function",
    "debug-on-signal",
    "mark-active",
    "integer-width",
    "overlay-arrow-variable-list",
    "minor-mode-overriding-map-alist",
    "minor-mode-map-alist",
    "emulation-mode-map-alists",
    "truncate-lines",
    "enable-multibyte-characters",
    "user-init-file",
    "after-init-time",
    "after-insert-file-functions",
    "after-load-alist",
    "auto-composition-function",
    "auto-composition-mode",
    "auto-save-include-big-deletions",
    "auto-save-list-file-name",
    "auto-save-list-file-prefix",
    "auto-save-visited-file-name",
    "bidi-display-reordering",
    "bidi-paragraph-direction",
    "build-files",
    "char-width-table",
    "charset-map-path",
    "coding-system-alist",
    "coding-system-for-read",
    "coding-system-list",
    "coding-system-require-warning",
    "command-error-function",
    "command-line-args-left",
    "comp-abi-hash",
    "comp-ctxt",
    "comp-deferred-pending-h",
    "long-line-threshold",
    "large-hscroll-threshold",
    "long-line-optimizations-region-size",
    "long-line-optimizations-bol-search-limit",
    "comp-eln-to-el-h",
    "comp-file-preloaded-p",
    "comp-installed-trampolines-h",
    "comp-loaded-comp-units-h",
    "comp-native-version-dir",
    "comp-sanitizer-active",
    "completion-ignored-extensions",
    "completion-regexp-list",
    "create-lockfiles",
    "current-prefix-arg",
    "current-time-list",
    "data-directory",
    "debug-ignored-errors",
    "debug-on-error",
    "debug-on-quit",
    "default-file-name-coding-system",
    "default-frame-alist",
    "default-process-coding-system",
    "delayed-warnings-list",
    "delete-auto-save-files",
    "delete-exited-processes",
    "display-hourglass",
    "doc-directory",
    "dump-mode",
    "dynamic-library-suffixes",
    "echo-keystrokes-help",
    "emacs-mule-charset-table",
    "eol-mnemonic-dos",
    "eol-mnemonic-mac",
    "exec-path",
    "exec-suffixes",
    "executing-kbd-macro",
    "executing-kbd-macro-index",
    "face-filters-always-match",
    "file-name-coding-system",
    "font-lock-defaults",
    "font-log",
    "fast-but-imprecise-scrolling",
    "frame-internal-parameters",
    // A DEFSYM too where nsfns.m is compiled.
    #[cfg(target_os = "linux")]
    "frame-title-format",
    "fringe-bitmaps",
    "function-key-map",
    "gc-elapsed",
    "gcs-done",
    "global-map",
    "history-add-new-input",
    "hscroll-margin",
    "hscroll-step",
    // A DEFSYM too where nsfns.m is compiled.
    #[cfg(target_os = "linux")]
    "icon-title-format",
    "indent-tabs-mode",
    "inherit-process-coding-system",
    "inhibit-interaction",
    "inhibit-load-charset-map",
    "inhibit-mouse-event-check",
    "initial-environment",
    "internal-doc-file-name",
    "invocation-directory",
    "invocation-name",
    "key-translation-map",
    "kill-buffer-delete-auto-save-files",
    "last-command-event",
    "last-input-event",
    "latin-extra-code-table",
    "load-history",
    "load-no-native",
    "load-read-function",
    "mark-even-if-inactive",
    "max-image-size",
    "max-mini-window-height",
    "resize-mini-windows",
    "maximum-scroll-margin",
    "memory-signal-data",
    "menu-bar-final-items",
    "menu-bar-mode",
    "minibuffer-auto-raise",
    "minibuffer-local-map",
    "minibuffer-prompt-properties",
    "minibuffer-scroll-window",
    "mode-line-in-non-selected-windows",
    "native-comp-eln-load-path",
    "native-comp-enable-subr-trampolines",
    "next-screen-context-lines",
    "num-input-keys",
    "num-nonmacro-input-events",
    "other-window-scroll-buffer",
    "other-window-scroll-default",
    "overlay-arrow-position",
    "pre-redisplay-function",
    "process-connection-type",
    "process-environment",
    "purify-flag",
    "read-buffer-function",
    "read-buffer-completion-ignore-case",
    "read-circle",
    "read-hide-char",
    "read-minibuffer-restore-windows",
    "recenter-redisplay",
    "region-extract-function",
    "ring-bell-function",
    "scroll-margin",
    "scroll-preserve-screen-position",
    "select-safe-coding-system-function",
    "set-auto-coding-function",
    "source-directory",
    "special-event-map",
    "tab-bar-mode",
    "temp-buffer-show-function",
    "temporary-file-directory",
    "terminal-frame",
    "this-command",
    // A DEFSYM too where xsettings.c is compiled.
    #[cfg(target_os = "macos")]
    "tool-bar-style",
    "transient-mark-mode",
    "translate-upper-case-key-bindings",
    "translation-table-for-input",
    "treesit-extra-load-path",
    "treesit-load-name-override-list",
    "treesit-thing-settings",
    "truncate-partial-width-windows",
    "undo-outer-limit",
    "undo-outer-limit-function",
    "unread-command-events",
    "use-dialog-box",
    "use-file-dialog",
    "use-short-answers",
    "user-full-name",
    "user-login-name",
    "user-real-login-name",
    "values",
    "where-is-preferred-modifier",
    "window-combination-limit",
    "window-combination-resize",
    "x-resource-class",
    "yes-or-no-prompt",
    "eol-mnemonic-undecided",
    "eol-mnemonic-unix",
    "global-mode-string",
    "fast-read-process-output",
    "gnutls-log-level",
    "process-error-pause-time",
    "process-prioritize-lower-fds",
    "process-adaptive-read-buffering",
    "unread-post-input-method-events",
    "unread-input-method-events",
    "input-method-function",
    "input-method-previous-message",
    "while-no-input-ignore-events",
    "line-number-display-limit",
    "line-number-display-limit-width",
    "mode-line-compact",
    "coding-category-list",
    "file-coding-system-alist",
    "force-load-messages",
    "last-event-frame",
    "load-file-rep-suffixes",
    "load-prefer-newer",
    "load-source-file-function",
    "load-suffixes",
    "minibuffer-allow-text-properties",
    "minibuffer-history-position",
    "minibuffer-history-variable",
    "second",
    "this-command-keys-shift-translated",
    "this-original-command",
    "abbrev-mode",
    "auto-fill-function",
    "composition-function-table",
    "display-line-numbers-current-absolute",
    "display-line-numbers-major-tick",
    "display-line-numbers-minor-tick",
    "inhibit-iso-escape-detection",
    "inhibit-null-byte-detection",
    "undo-limit",
    "undo-strong-limit",
    "network-coding-system-alist",
    "process-coding-system-alist",
    "charset-list",
    "cl-old-struct-compat-mode",
    "command-line-args",
    "exec-directory",
    "fontset-alias-alist",
    "installation-directory",
    "libgnutls-version",
    "load--bin-dest-dir",
    "load--eln-dest-dir",
    "most-negative-fixnum",
    "most-positive-fixnum",
    "system-name",
    "track-mouse",
    "translation-hash-table-vector",
    "normal-top-level-add-to-load-path",
    "read-key",
    "set-buffer-redisplay",
    "help-form",
    "minibuffer-help-form",
    "help-char",
    "help-event-list",
    "prefix-help-command",
    "minibuffer-message-timeout",
    "disable-point-adjustment",
    "global-disable-point-adjustment",
    "saved-region-selection",
    "inverse-video",
    "window-persistent-parameters",
    "overriding-local-map-menu-flag",
    "show-help-function",
    "enable-disabled-menus-and-buttons",
    "menu-updating-frame",
    "menu-prompt-more-char",
    "menu-prompting",
    "redisplay--all-windows-cause",
    "redisplay--mode-lines-cause",
    "auto-save-interval",
    "auto-save-timeout",
    "auto-save-no-message",
    "tty-menu-calls-mouse-position-function",
    "mouse-position-function",
    "defalias",
    "font-lock-multiline",
    "jit-lock-defer-multiline",
    "syntax-multiline",
    "mouse-1",
    "mouse-2",
    "mouse-3",
    "mouse-4",
    "mouse-5",
    "initial-window-system",
];

struct Symbols {
    /// Vobarray: the initial obarray's buckets.
    names: RefCell<StandardBuckets>,
    by_address: RefCell<AddressNames>,
    keys: KeySlots,
    hash_tests: RefCell<DescriptorPool>,
    /// data.c's C variable symbols_with_pos_enabled, the editor's as its
    /// obarray is: lisp.h's EQ reads it wherever it runs, and native code
    /// is given its address (comp.c's relocation), as its symbol's forward
    /// is (Lisp_Boolfwd).
    symbols_with_pos_enabled: Cell<bool>,
    /// This editor's contents of lispsym's cells while another editor's
    /// are installed there (`SymbolOwner::claim_lispsym',
    /// `follow_active_editor'); none while its own are, and none ever
    /// for an owner that is no editor's, which never has the cells.
    lispsym: RefCell<Option<crate::lisp::alloc::LispsymContents>>,
}

impl Default for Symbols {
    /// lread.c's make_obarray (15) of init_obarray_once: the initial
    /// obarray, empty.  An owner that is no editor's (a public entry's
    /// scope before its editor is made, the host's) stays without
    /// lispsym's symbols, as GNU's process is before init_obarray_once
    /// or pdumper_load; an editor's construction defines them or takes
    /// its image's (`SymbolOwner::init_obarray_once',
    /// `define_loaded_symbol').
    fn default() -> Self {
        Self {
            names: RefCell::new(StandardBuckets::default()),
            by_address: RefCell::new(AddressNames::default()),
            keys: KeySlots {
                defsyms: std::array::from_fn(|_| Cell::new(None)),
                slots: std::array::from_fn(|_| Cell::new(None)),
            },
            hash_tests: RefCell::new(DescriptorPool::default()),
            symbols_with_pos_enabled: Cell::new(false),
            lispsym: RefCell::new(None),
        }
    }
}

/// lread.c's define_symbol (4996-5010) of lispsym's INDEXth entry, whose
/// cell holds SYMBOLS' editor's contents: the name made from the entry's
/// C string (globals.h's defsym_name, `LISPSYM_NAMES'), init_symbol, and
/// with INTERN intern_sym in the bucket of SYMBOLS' initial obarray that
/// oblookup of the name ends at, which does not hold it yet (the
/// eassert).  init_obarray_once interns every entry but Qunbound
/// (5002-5004); an image's load the ones it dumped interned
/// (`define_loaded_symbol').
fn define_symbol(symbols: &Symbols, index: usize, intern: bool) {
    let symbol = SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index));
    let name = LISPSYM_NAMES[index];
    symbol.cell().init_symbol(Value::string(name));
    if intern {
        let mut names = symbols.names.borrow_mut();
        let (bytes, chars) = text_key(name);
        let bucket = names
            .lookup(bytes, chars)
            .expect_err("define_symbol's name is not interned yet");
        SymbolName::file_initial(&mut names, symbol, bucket);
    }
}

/// init_obarray_once's stores for Qnil and for Qt after the entries are
/// defined (lread.c 5460-5468): SET_SYMBOL_VAL of the symbol itself,
/// make_symbol_constant and declared_special.
fn init_nil_or_t(symbol: SymbolName) {
    let cell = symbol.cell();
    cell.set_value(Value::Symbol(symbol));
    cell.set_constant(true);
    cell.flags
        .set(cell.flags.get() | crate::lisp::eval::symbol_cell_flags::SPECIAL);
}

/// A step that ends when an image carries lispsym's cells whole (the
/// mirrors plan's B3): a process made for an image has an empty initial
/// obarray and the binary's unnamed cells until its load, and the
/// image's record of nil or t (`Loader::load_builtin_cells', its one
/// caller) carries the flags, function and plist alone.  So where the
/// load reads that record it names the cell and, where the record holds
/// it INTERNED, files it in the selected editor's initial obarray, by
/// the define_symbol and the stores init_obarray_once runs for it; the
/// cell is builtin, as an editor's construction marks the symbols it
/// made.  INDEX is nil's or t's.
pub(crate) fn define_loaded_symbol(index: usize, interned: bool) {
    with_current(|symbols| define_symbol(symbols, index, interned));
    let symbol = SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index));
    init_nil_or_t(symbol);
    symbol.cell().mark_builtin();
}

/// The obarray of internal heap operations that make no editor (editor
/// entry points always install an owner of their own below).  alloc.c's
/// Vobarray is a global under global_lock; this one is the runtime's, kept
/// with it (`runtime::with_host_symbols'), and only the OS thread that
/// holds the runtime reaches it.  Only the runtime's state makes one
/// (`new' takes its token) and holds it, lending it by reference
/// (`emaxx::Runtime::with_host_symbols' shows what that refuses).
pub struct HostSymbols(Rc<Symbols>);

// SAFETY: the runtime lock's claim, which the type cannot carry: Rc's
// count is not atomic, so it may change only on the OS thread that holds
// the runtime.  A HostSymbols moves between OS threads only inside the
// runtime's state, under its lock: only that state makes one (the token
// `new' takes is the runtime module's) and it lends it by reference
// only.  The clones `host_symbols' hands out are the holder's, and the
// runtime's release asserts that none is left (`is_unshared'), so none
// outlives a tenure.  It is not Sync: a lent reference stays on the
// holder's thread.
unsafe impl Send for HostSymbols {}

impl HostSymbols {
    pub(crate) fn new(_state: crate::lisp::runtime::RuntimeStateToken) -> Self {
        Self(Rc::default())
    }

    /// No clone of the table is alive.
    pub(crate) fn is_unshared(&self) -> bool {
        Rc::strong_count(&self.0) == 1
    }

    /// An owner that shares the table.
    #[cfg(test)]
    pub(crate) fn share(&self) -> SymbolOwner {
        SymbolOwner(Rc::clone(&self.0))
    }
}

/// The host obarray, for the OS thread that holds the runtime (taking it
/// if this thread does not).
fn host_symbols() -> Rc<Symbols> {
    crate::lisp::runtime::with_host_symbols(|host| Rc::clone(&host.0))
}

/// An editor's key slots: one for each DEFSYM key and one for each slot
/// key, each holding its key's symbol once the key was read
/// (`Key::with').
pub(crate) struct KeySlots {
    defsyms: [Cell<Option<SymbolName>>; DEFSYM_KEY_NAMES.len()],
    slots: [Cell<Option<SymbolName>>; SLOT_KEY_NAMES.len()],
}

thread_local! {
    static ACTIVE: RefCell<Option<Rc<Symbols>>> = const { RefCell::new(None) };
    /// ACTIVE's key slots, or null when no editor is selected: a key is read
    /// through it without borrowing ACTIVE.  Every store into ACTIVE stores
    /// this too (`set_active_keys'), and a table being dropped clears it, so
    /// a non-null pointer always names a live table.
    static ACTIVE_KEYS: Cell<*const KeySlots> = const { Cell::new(std::ptr::null()) };
    /// ACTIVE's symbols_with_pos_enabled, or null when no editor is
    /// selected, kept as ACTIVE_KEYS is.
    static ACTIVE_POS_FLAG: Cell<*const Cell<bool>> = const { Cell::new(std::ptr::null()) };
}

/// Record ACTIVE's key slots and C flag after a store into ACTIVE, and
/// install its editor's saved contents of lispsym's cells.
fn set_active_keys(active: &Option<Rc<Symbols>>) {
    ACTIVE_KEYS.set(
        active
            .as_ref()
            .map_or(std::ptr::null(), |symbols| &symbols.keys),
    );
    ACTIVE_POS_FLAG.set(active.as_ref().map_or(std::ptr::null(), |symbols| {
        &symbols.symbols_with_pos_enabled
    }));
    follow_active_editor(active);
}

/// lispsym's cells hold one editor's contents, each cell whole but its
/// mark bit (`alloc::LispSym'): nil's, t's and the unbound marker's
/// flags, state, name, value, function and plist, and their `interned'
/// and `next', which are of the editor's own initial obarray.
/// thread.c's unbind_for_thread_switch and rebind_for_thread_switch, at
/// a switch of the running thread, take the old thread's state out of
/// the process's symbols and put the new one's in; here an owner takes
/// the cells in two cases only.  Its editor's construction claims them
/// (`SymbolOwner::claim_lispsym').  And a store into ACTIVE of an owner
/// that holds saved contents, an editor whose cells another took,
/// installs them, the holder's being saved into its own state
/// (`Symbols::lispsym') when it lives.  An owner that is no editor's
/// never claims, so it is never the cells' owner and holds nothing
/// saved, and no store of it into ACTIVE touches the cells: while one is
/// active they hold the last editor's contents, or the binary's.  No
/// editor sees what another put there, and nothing an editor put there
/// outlives it (a dying holder resets the cells: `Drop for Symbols').
///
/// The constraint: GNU has one editor a process, so the cells are its
/// own; an Emaxx process can hold several at once (tests, the image
/// template, embedding), and each editor's native code is bound to the
/// editor (its NativeSharedState: thread cell and link table) and its
/// units are closed when it is dropped, so a native function one editor
/// put in t's cell must not be reachable from another, and an editor
/// made beside another must not destroy the other's contents, its
/// obarray's chains through the cells among them.  The cost: one
/// comparison at each store into ACTIVE (an editor's construction, a
/// public entry, a test's fixture boundary), none on any Lisp path, and
/// where the owner stored is not the cells' a call that finds it holds
/// nothing saved and returns (`install_saved_lispsym': twice in a batch
/// start, at the entry's scope and at the new owner's selection before
/// its claim).  A process with one editor stores the owner once, at the
/// claim, and saves, installs and resets nothing.
#[inline]
fn follow_active_editor(active: &Option<Rc<Symbols>>) {
    if let Some(symbols) = active {
        follow_editor(symbols);
    }
}

/// `follow_active_editor' for SYMBOLS: its saved contents installed
/// where the cells are not its own.
#[inline]
fn follow_editor(symbols: &Symbols) {
    if crate::lisp::alloc::lispsym_owner() != std::ptr::from_ref(symbols).cast() {
        install_saved_lispsym(symbols);
    }
}

/// `follow_editor' of an owner the cells are not of: the contents
/// SYMBOLS holds saved are installed, the holder's saved first; an owner
/// that holds none (no editor's) leaves the cells as they are.
#[cold]
#[inline(never)]
fn install_saved_lispsym(symbols: &Symbols) {
    let Some(contents) = symbols.lispsym.borrow_mut().take() else {
        return;
    };
    save_lispsym_holder();
    contents.install(std::ptr::from_ref(symbols).cast());
}

/// The contents of lispsym's cells saved into the editor that has them,
/// when one does, before another's replace them; whether one did.
fn save_lispsym_holder() -> bool {
    let holder = crate::lisp::alloc::lispsym_owner().cast::<Symbols>();
    if holder.is_null() {
        return false;
    }
    // SAFETY: a table being dropped clears the owner first (`Drop for
    // Symbols'), so a non-null one names a live table, which another
    // holder of the runtime may have selected (a lender's), reached
    // under the runtime lock as HostSymbols is; its saved contents are
    // borrowed only by the stores into ACTIVE, a claim, a collection's
    // marking and the test copier.
    let holder = unsafe { &*holder };
    *holder.lispsym.borrow_mut() = Some(crate::lisp::alloc::LispsymContents::save());
    true
}

/// The runtime is this OS thread's again after it lent it
/// (`runtime::release_while'): thread.c's post_acquire_global_lock,
/// which rebinds the thread's state when another ran meanwhile, whose
/// editor may have installed its contents of lispsym's cells.
#[cfg(test)]
pub(crate) fn follow_active_editor_after_lending() {
    ACTIVE.with_borrow(follow_active_editor);
}

/// The running editor's symbols_with_pos_enabled, as lisp.h's EQ reads
/// the C variable: the selected editor's, else the host owner's.
#[inline(always)]
pub(crate) fn symbols_with_pos_enabled() -> bool {
    let flag = ACTIVE_POS_FLAG.get();
    if flag.is_null() {
        return host_symbols_with_pos_enabled();
    }
    // SAFETY: a non-null pointer names the flag of the Symbols in ACTIVE,
    // which a dropping table clears first (see `Drop for Symbols').
    unsafe { (*flag).get() }
}

/// The host owner's symbols_with_pos_enabled, read with no editor selected.
#[cold]
#[inline(never)]
fn host_symbols_with_pos_enabled() -> bool {
    crate::lisp::runtime::with_host_symbols(|host| host.0.symbols_with_pos_enabled.get())
}

impl Drop for Symbols {
    fn drop(&mut self) {
        // An editor that dies while lispsym's cells hold its contents
        // leaves them as the binary has them: nothing it put there, nor
        // its closed native code, its names or its obarray's chains, is
        // left for another.
        if crate::lisp::alloc::lispsym_owner() == std::ptr::from_ref::<Symbols>(self).cast() {
            crate::lisp::alloc::init_lispsym();
        }
        let keys: *const KeySlots = &self.keys;
        if ACTIVE_KEYS.get() == keys {
            ACTIVE_KEYS.set(std::ptr::null());
        }
        let flag: *const Cell<bool> = &self.symbols_with_pos_enabled;
        if ACTIVE_POS_FLAG.get() == flag {
            ACTIVE_POS_FLAG.set(std::ptr::null());
        }
    }
}

fn with_current<R>(body: impl FnOnce(&Symbols) -> R) -> R {
    ACTIVE.with_borrow(|active| match active {
        Some(symbols) => body(symbols),
        None => {
            // Release the runtime's state before BODY can resolve another
            // symbol through the same host owner.
            let symbols = host_symbols();
            body(&symbols)
        }
    })
}

/// The interpreter retains its actual obarray owner, including when another
/// owned editor entry is nested or the interpreter is parked for collection.
#[derive(Clone)]
pub(crate) struct SymbolOwner(Rc<Symbols>);

impl Default for SymbolOwner {
    fn default() -> Self {
        ACTIVE.with_borrow(|active| {
            Self(match active {
                Some(symbols) => Rc::clone(symbols),
                None => host_symbols(),
            })
        })
    }
}

impl SymbolOwner {
    pub(crate) fn fresh() -> Self {
        Self(Rc::default())
    }

    #[cfg(test)]
    pub(crate) fn enter(&self) -> EditorSymbolScope {
        EditorSymbolScope(ACTIVE.with_borrow_mut(|active| {
            let previous = active.replace(Rc::clone(&self.0));
            set_active_keys(active);
            previous
        }))
    }

    /// Select at editor construction or a complete host fixture boundary.
    /// Public entries retain an enclosing scope that restores their caller.
    pub(crate) fn select(&self) {
        ACTIVE.with_borrow_mut(|active| {
            *active = Some(Rc::clone(&self.0));
            set_active_keys(active);
        });
    }

    /// The obarray owner of a new editor, selected: the first step of
    /// `Interpreter::construct', before any Lisp object is made.  The
    /// editor takes lispsym's cells (`claim_lispsym') and, unless it is
    /// made for an IMAGE, whose load fills them, defines their symbols in
    /// its initial obarray (`init_obarray_once').  The tests of the
    /// symbols' own storage, and one on a stack too small for an
    /// editor's construction, make an editor's owner by this step alone.
    pub(crate) fn for_new_editor(image: bool) -> Self {
        let owner = Self::fresh();
        owner.select();
        owner.claim_lispsym();
        if !image {
            owner.init_obarray_once();
        }
        owner
    }

    /// The construction of this owner's editor takes lispsym's cells
    /// (`for_new_editor' for both kinds of process, and the test copier
    /// for its clone), the one way an owner that holds no saved
    /// contents gets them: a live editor's contents are saved into its
    /// own state and the cells reset to the binary's; with none, the
    /// cells are the binary's already, a dead editor's reset among them
    /// (`Drop for Symbols'), and the owner alone is stored.  The editor
    /// then fills them: `init_obarray_once', its image's load, or the
    /// copier's copies.
    pub(crate) fn claim_lispsym(&self) {
        // An editor is made by the thread that holds the runtime
        // (`Interpreter::construct' takes it): the cells are its.
        crate::lisp::runtime::ensure_held();
        if save_lispsym_holder() {
            crate::lisp::alloc::init_lispsym();
        }
        crate::lisp::alloc::set_lispsym_owner(Rc::as_ptr(&self.0).cast());
    }

    /// lread.c's init_obarray_once (5449-5474) for the editor of this
    /// owner, which has claimed the cells and whose initial obarray is
    /// empty (emacs.c 1971 runs it first in a process that loads no
    /// image): define_symbol of every lispsym entry in index order,
    /// Qunbound left uninterned, then the stores for Qnil and Qt.
    fn init_obarray_once(&self) {
        for index in 0..crate::lisp::alloc::LISPSYM_SIZE {
            let symbol = SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index));
            // BASE_EQ (sym, Qunbound), define_symbol's test.
            let unbound = Value::Symbol(symbol).word() == Value::Unbound.word();
            define_symbol(&self.0, index, !unbound);
        }
        init_nil_or_t(SymbolName::nil());
        init_nil_or_t(SymbolName::t());
    }

    /// BODY with this owner's contents of lispsym's cells installed, for
    /// a walk of its initial obarray by an editor that may not be the
    /// active one (a dying editor's lookups, `Drop for
    /// InterpreterState'): the chains run through the cells.  The cells
    /// follow ACTIVE's owner again after it, as after the runtime was
    /// lent (`follow_active_editor_after_lending').
    pub(crate) fn with_lispsym_installed<R>(&self, body: impl FnOnce() -> R) -> R {
        follow_editor(&self.0);
        let result = body();
        crate::lisp::runtime::release_local(&ACTIVE, |active| {
            if let Ok(active) = active.try_borrow() {
                follow_active_editor(&active);
            }
        });
        result
    }

    /// BODY of the contents of lispsym's cells this owner holds saved,
    /// for the test copier, which copies the template's after its clone
    /// took the cells; None while the cells hold this owner's own.
    #[cfg(test)]
    pub(crate) fn saved_lispsym<R>(
        &self,
        body: impl FnOnce(&crate::lisp::alloc::LispsymContents) -> R,
    ) -> Option<R> {
        self.0.lispsym.borrow().as_ref().map(body)
    }

    /// lread.c's intern_sym of lispsym's cell SYMBOL in this owner's
    /// initial obarray, in the bucket oblookup of its name ends at, for
    /// the test copier: the clone's cell where the template's is
    /// interned.  Err with the symbol that already has the name.
    #[cfg(test)]
    pub(crate) fn intern_lispsym(&self, symbol: SymbolName) -> Result<(), SymbolName> {
        let mut names = self.0.names.borrow_mut();
        match names
            .lookup_name(symbol.lisp_name())
            .expect("a string name")
        {
            Ok(existing) => Err(existing),
            Err(bucket) => {
                SymbolName::file_initial(&mut names, symbol, bucket);
                Ok(())
            }
        }
    }

    /// This editor's C variable symbols_with_pos_enabled.
    #[inline]
    pub(crate) fn symbols_with_pos_enabled(&self) -> &Cell<bool> {
        &self.0.symbols_with_pos_enabled
    }

    /// The initial obarray's count.
    pub(crate) fn len(&self) -> usize {
        self.0.names.borrow().count() as usize
    }

    /// obarray_iter_at_end's scan in the initial obarray past a chain's
    /// end, on the buckets as they are: the first nonempty bucket at or
    /// after START, with its first symbol.
    #[inline(always)]
    pub(crate) fn first_in_walk(&self, start: usize) -> Option<(usize, SymbolName)> {
        // SAFETY: the reference is dropped at the scan's end, before
        // anything can intern or unintern (no Lisp runs in the scan).  A
        // mutable borrow in force would be an intern or unintern that
        // walks the obarray, which none does; it panics, as `borrow'
        // would.
        unsafe { self.0.names.try_borrow_unguarded() }
            .expect("the initial obarray is not being changed")
            .first_from(start)
    }

    pub(crate) fn contains(&self, name: &str) -> bool {
        self.find(name).is_some()
    }

    /// The symbol interned under NAME: oblookup in the initial obarray of
    /// its bytes and characters.
    pub(crate) fn find(&self, name: &str) -> Option<SymbolName> {
        let (bytes, chars) = text_key(name);
        self.0.names.borrow().lookup(bytes, chars).ok()
    }

    /// oblookup in the initial obarray of NAME's bytes and characters.
    pub(crate) fn find_initial(&self, name: &str) -> Option<SymbolName> {
        self.find(name)
    }

    /// lread.c:Funintern of the symbol the Lisp string NAME names, when it
    /// is ONLY (or any symbol, for None): oblookup by the name's bytes and
    /// characters, then the bucket's unlinking.  The object keeps its
    /// fields while it is otherwise reachable; a later miss allocates anew.
    pub(crate) fn unintern_name(
        &self,
        name: Value,
        only: Option<SymbolName>,
    ) -> Option<SymbolName> {
        let symbol = {
            let mut names = self.0.names.borrow_mut();
            let Ok(symbol) = names.lookup_name(name)? else {
                return None;
            };
            if only.is_some_and(|only| only != symbol) {
                return None;
            }
            let index = super::obarray::name_bucket(symbol, names.size_bits());
            names.remove(symbol, index);
            symbol
        };
        // Funintern's SYMBOL_UNINTERNED.  A slot of the address cache
        // may still name it (see `AddressNames').
        symbol.cell().mark_uninterned();
        self.0.by_address.borrow_mut().note_uninterned();
        Some(symbol)
    }

    /// The initial obarray's symbols in DOOBARRAY's order.
    pub(crate) fn names(&self) -> Vec<SymbolName> {
        self.0.names.borrow().symbols()
    }

    /// Finternal__obarray_buckets of the initial obarray.
    pub(crate) fn bucket_lists(&self) -> Vec<Vec<SymbolName>> {
        self.0.names.borrow().bucket_lists()
    }

    /// The initial obarray's size_bits.
    pub(crate) fn size_bits(&self) -> u32 {
        self.0.names.borrow().size_bits()
    }

    /// The initial obarray's buckets as `hash_table_allocated_bytes'
    /// counts them.
    pub(crate) fn allocated_bucket_bytes(&self) -> usize {
        self.0.names.borrow().allocated_bytes()
    }

    /// The initial obarray as pdumper.c's dumped one holds it: 2^BITS
    /// buckets whose chains DOOBARRAY walks in ORDER, lispsym's cells in
    /// their dumped places like any symbol.  A symbol the buckets hold
    /// that ORDER does not list is filed after them, as intern_sym files
    /// it.
    pub(crate) fn restore_dumped_order(&self, bits: u32, order: &[SymbolName]) {
        let mut names = self.0.names.borrow_mut();
        let present = names.symbols();
        let listed: HashSet<SymbolName> = order.iter().copied().collect();
        names.reset(bits);
        names.set_dumped_bits(bits);
        names.set_count(0);
        let mut count = 0;
        for &symbol in order.iter().rev() {
            let index = super::obarray::name_bucket(symbol, bits);
            symbol.cell().next.set(names.head(index));
            names.set_head(index, Some(symbol));
            count += 1;
        }
        names.set_count(count);
        for symbol in present {
            if !listed.contains(&symbol) {
                let index = super::obarray::name_bucket(symbol, names.size_bits());
                names.insert(symbol, index);
            }
        }
    }

    pub(crate) fn mark_roots(&self, mark: &mut dyn FnMut(&Value)) {
        mark_names(&self.0, mark);
    }
}

/// Select an editor's objects for a complete owned host entry. Holding an Rc
/// rather than a pointer into Interpreter avoids aliasing its mutable state.
/// Drop restores a nested caller's owner and releases this scope's ownership.
pub(crate) struct EditorSymbolScope(Option<Rc<Symbols>>);

impl EditorSymbolScope {
    pub(crate) fn enter() -> Self {
        Self(ACTIVE.with_borrow_mut(|active| {
            let previous = active.replace(Rc::default());
            set_active_keys(active);
            previous
        }))
    }
}

impl Drop for EditorSymbolScope {
    fn drop(&mut self) {
        ACTIVE.with_borrow_mut(|active| {
            *active = self.0.take();
            set_active_keys(active);
        });
    }
}

pub(super) struct InternedNames;

impl InternedNames {
    pub(super) fn with_borrow<R>(&self, body: impl FnOnce(&StandardBuckets) -> R) -> R {
        with_current(|symbols| body(&symbols.names.borrow()))
    }

    pub(super) fn with_borrow_mut<R>(&self, body: impl FnOnce(&mut StandardBuckets) -> R) -> R {
        with_current(|symbols| body(&mut symbols.names.borrow_mut()))
    }
}

pub(super) fn with_address_names<R>(body: impl FnOnce(&AddressNames) -> R) -> R {
    with_current(|symbols| body(&symbols.by_address.borrow()))
}

pub(super) fn with_address_names_mut<R>(body: impl FnOnce(&mut AddressNames) -> R) -> R {
    with_current(|symbols| body(&mut symbols.by_address.borrow_mut()))
}

/// Whether a slot of the current table's address cache names the symbol
/// whose cell is at IDENTITY, compared by address alone: the cell need
/// not be live.
#[cfg(test)]
pub(super) fn address_slot_names(identity: usize) -> bool {
    with_current(|symbols| {
        symbols.by_address.borrow().slots.iter().any(|slot| {
            slot.1
                .is_some_and(|symbol| symbol.identity_ptr() == identity)
        })
    })
}

pub(crate) fn with_hash_tests<R>(body: impl FnOnce(&mut DescriptorPool) -> R) -> R {
    with_current(|symbols| body(&mut symbols.hash_tests.borrow_mut()))
}

/// GNU's Qfoo, the symbol of a DEFSYM, by its place in
/// `DEFSYM_KEY_NAMES' (`symbol_key!').  Until lispsym holds every
/// DEFSYM's cell the key is a slot of the current editor; the slot
/// contains the actual canonical symbol, never a second Lisp payload.
#[derive(Clone, Copy)]
pub(crate) struct SymbolKey(usize);

/// The symbol of a name GNU has no DEFSYM for, by its place in
/// `SLOT_KEY_NAMES' (`cached_symbol!'): a slot of the current editor, which
/// contains the actual canonical symbol, the one the obarray held under
/// the name when the slot was filled.
#[derive(Clone, Copy)]
pub(crate) struct SlotKey(usize);

/// Whether two names are the same bytes, at compile time.
const fn same_name(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut byte = 0;
    while byte < left.len() && left[byte] == right[byte] {
        byte += 1;
    }
    byte == left.len()
}

/// FNV-1a of a name's bytes, at compile time.
const fn name_hash(name: &str) -> usize {
    let bytes = name.as_bytes();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut byte = 0;
    while byte < bytes.len() {
        hash ^= bytes[byte] as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
        byte += 1;
    }
    hash as usize
}

/// The buckets of the open-addressed tables the checks below put a list
/// of names in.
const NAME_BUCKETS: usize = 4096;

/// NAMES' indices in an open-addressed table, at compile time: each name
/// is compared with the ones already in its probe sequence, and the
/// build stops where a name is listed twice.
const fn hashed_names(names: &[&str]) -> [usize; NAME_BUCKETS] {
    assert!(
        names.len() * 2 <= NAME_BUCKETS,
        "the table of names needs more buckets"
    );
    let mut slots = [usize::MAX; NAME_BUCKETS];
    let mut index = 0;
    while index < names.len() {
        let mut slot = name_hash(names[index]) & (NAME_BUCKETS - 1);
        while slots[slot] != usize::MAX {
            assert!(
                !same_name(names[slots[slot]], names[index]),
                "a name is listed twice"
            );
            slot = (slot + 1) & (NAME_BUCKETS - 1);
        }
        slots[slot] = index;
        index += 1;
    }
    slots
}

/// Whether NAME is one of NAMES, whose table SLOTS is (`hashed_names').
const fn is_hashed(slots: &[usize; NAME_BUCKETS], names: &[&str], name: &str) -> bool {
    let mut slot = name_hash(name) & (NAME_BUCKETS - 1);
    while slots[slot] != usize::MAX {
        if same_name(names[slots[slot]], name) {
            return true;
        }
        slot = (slot + 1) & (NAME_BUCKETS - 1);
    }
    false
}

/// Stop the build, naming the DEFSYM key that is no entry of the lispsym
/// compiled in: on this target the name is a slot key (`cached_symbol!').
const fn defsym_key_is_no_lispsym_entry(name: &str) -> ! {
    panic!("{}", name)
}

/// Stop the build, naming the slot key that is an entry of the lispsym
/// compiled in: on this target the name is a DEFSYM key
/// (`symbol_key!').
const fn slot_key_is_a_lispsym_entry(name: &str) -> ! {
    panic!("{}", name)
}

// Each name has one slot: a second would be interned for nothing and
// never be the slot a key finds.  And a name's kind is its target's:
// every DEFSYM key is an entry of the lispsym table compiled in and no
// slot key is one, so the macro at a site says what its name is in the
// GNU build of the target the site is compiled for.
const _: () = {
    hashed_names(DEFSYM_KEY_NAMES);
    hashed_names(SLOT_KEY_NAMES);
    let lispsym = hashed_names(&LISPSYM_NAMES);
    let mut index = 0;
    while index < DEFSYM_KEY_NAMES.len() {
        if !is_hashed(&lispsym, &LISPSYM_NAMES, DEFSYM_KEY_NAMES[index]) {
            defsym_key_is_no_lispsym_entry(DEFSYM_KEY_NAMES[index]);
        }
        index += 1;
    }
    let mut index = 0;
    while index < SLOT_KEY_NAMES.len() {
        if is_hashed(&lispsym, &LISPSYM_NAMES, SLOT_KEY_NAMES[index]) {
            slot_key_is_a_lispsym_entry(SLOT_KEY_NAMES[index]);
        }
        index += 1;
    }
};

/// Where NAME is in NAMES, at compile time where NAME is a literal.
const fn index_of(names: &[&str], name: &str) -> Option<usize> {
    let mut index = 0;
    while index < names.len() {
        if same_name(names[index], name) {
            return Some(index);
        }
        index += 1;
    }
    None
}

/// A key of either kind: the selected editor's slot for a name.  The
/// functions that take a key of either kind are generic over this
/// (`Interpreter::symbol_value_key', `SymbolName::is'); a site that
/// holds a key of one kind calls that kind's own methods, which are
/// these.
pub(crate) trait Key: Copy {
    /// The key's slot among an editor's.
    fn slot(self, slots: &KeySlots) -> &Cell<Option<SymbolName>>;

    /// The name the key's symbol has.
    fn name(self) -> &'static str;

    #[inline]
    fn with<R>(self, body: impl FnOnce(&SymbolName) -> R) -> R {
        let keys = ACTIVE_KEYS.get();
        // SAFETY: a non-null pointer names the selected table's key slots,
        // which live as long as that table (its Drop clears the pointer).
        if let Some(symbol) = unsafe { keys.as_ref() }.and_then(|keys| self.slot(keys).get()) {
            return body(&symbol);
        }
        body(&intern_key(self))
    }

    /// The key's symbol where the selected table's slot holds it, as
    /// `with' reads it first; None where the slot is empty or no table's
    /// slots are held, where `with' interns it.
    fn held(self) -> Option<SymbolName> {
        let keys = ACTIVE_KEYS.get();
        // SAFETY: as in `with'.
        unsafe { keys.as_ref() }.and_then(|keys| self.slot(keys).get())
    }

    /// Where SYMBOL is in KEYS, as a chain of `EQ (symbol, Qfoo)' finds
    /// it: the index of the first key whose symbol it is.  The table's
    /// slots are read once for the walk, each compared with SYMBOL as a
    /// word; only when none is SYMBOL and a slot is still empty are the
    /// keys compared again as `with' gives them.
    #[inline(always)]
    fn position_in<const N: usize>(keys: &[Self; N], symbol: &SymbolName) -> Option<usize> {
        let slots = ACTIVE_KEYS.get();
        // SAFETY: as in `with'.
        if let Some(slots) = unsafe { slots.as_ref() } {
            if let Some(index) = keys
                .iter()
                .position(|key| key.slot(slots).get() == Some(*symbol))
            {
                return Some(index);
            }
            if all_held(keys, slots) {
                return None;
            }
        }
        position_in_cold(keys, symbol)
    }

    /// The key's symbol itself (Qsymbol).
    #[inline]
    fn symbol(self) -> SymbolName {
        self.with(|symbol| *symbol)
    }
}

/// KEY's symbol from SYMBOLS' slot, which is filled first where it is
/// empty: found or interned under the key's name in the current table.
fn filled_key<K: Key>(key: K, symbols: &Symbols) -> SymbolName {
    let slot = key.slot(&symbols.keys);
    slot.get().unwrap_or_else(|| {
        let symbol = SymbolName::intern_str(key.name());
        slot.set(Some(symbol));
        symbol
    })
}

/// The key's symbol where its slot is empty or no table's slots are
/// held: found or interned in the current table.
#[cold]
#[inline(never)]
fn intern_key<K: Key>(key: K) -> SymbolName {
    with_current(|symbols| filled_key(key, symbols))
}

/// Whether SLOTS hold the symbol of each of KEYS.
#[inline(never)]
fn all_held<K: Key, const N: usize>(keys: &[K; N], slots: &KeySlots) -> bool {
    keys.iter().all(|key| key.slot(slots).get().is_some())
}

/// `Key::position_in' when a slot is empty or no table's slots are held.
#[cold]
#[inline(never)]
fn position_in_cold<K: Key>(keys: &[K], symbol: &SymbolName) -> Option<usize> {
    keys.iter().position(|key| key.with(|key| key == symbol))
}

/// Whether SYMBOL is the symbol of one of a list of keys of both kinds,
/// written BEFORE, SLOTS, AFTER in the list's order (the DEFSYM keys on
/// either side of the slot keys): `Key::position_in' over the three
/// arrays as over one.  The table's slots are read once for all, and
/// where none is SYMBOL they are asked once whether each is held.
#[inline(always)]
pub(crate) fn is_among<const A: usize, const M: usize, const B: usize>(
    before: &[SymbolKey; A],
    slots: &[SlotKey; M],
    after: &[SymbolKey; B],
    symbol: &SymbolName,
) -> bool {
    let held = ACTIVE_KEYS.get();
    // SAFETY: as in `Key::with'.
    if let Some(held) = unsafe { held.as_ref() } {
        let is = |cell: &Cell<Option<SymbolName>>| cell.get() == Some(*symbol);
        if before.iter().any(|key| is(key.slot(held)))
            || slots.iter().any(|key| is(key.slot(held)))
            || after.iter().any(|key| is(key.slot(held)))
        {
            return true;
        }
        if each_held(before, slots, after, held) {
            return false;
        }
    }
    position_in_cold(before, symbol).is_some()
        || position_in_cold(slots, symbol).is_some()
        || position_in_cold(after, symbol).is_some()
}

/// Whether HELD holds the symbol of each key of the three arrays.
#[inline(never)]
fn each_held<const A: usize, const M: usize, const B: usize>(
    before: &[SymbolKey; A],
    slots: &[SlotKey; M],
    after: &[SymbolKey; B],
    held: &KeySlots,
) -> bool {
    before.iter().all(|key| key.slot(held).get().is_some())
        && slots.iter().all(|key| key.slot(held).get().is_some())
        && after.iter().all(|key| key.slot(held).get().is_some())
}

impl Key for SymbolKey {
    #[inline]
    fn slot(self, slots: &KeySlots) -> &Cell<Option<SymbolName>> {
        &slots.defsyms[self.0]
    }

    fn name(self) -> &'static str {
        DEFSYM_KEY_NAMES[self.0]
    }
}

impl Key for SlotKey {
    #[inline]
    fn slot(self, slots: &KeySlots) -> &Cell<Option<SymbolName>> {
        &slots.slots[self.0]
    }

    fn name(self) -> &'static str {
        SLOT_KEY_NAMES[self.0]
    }
}

impl SymbolKey {
    /// The key of NAME, which is one of `DEFSYM_KEY_NAMES': at compile
    /// time where NAME is a literal (`symbol_key!'), where any other
    /// name stops the build.
    pub(crate) const fn new(name: &str) -> Self {
        match index_of(DEFSYM_KEY_NAMES, name) {
            Some(index) => Self(index),
            None => {
                panic!("undeclared DEFSYM key (a name GNU has no DEFSYM for is a `cached_symbol!')")
            }
        }
    }

    /// `Key::with'.
    #[inline]
    pub(crate) fn with<R>(self, body: impl FnOnce(&SymbolName) -> R) -> R {
        Key::with(self, body)
    }

    /// `Key::position_in'.
    #[inline(always)]
    pub(crate) fn position_in<const N: usize>(
        keys: &[Self; N],
        symbol: &SymbolName,
    ) -> Option<usize> {
        <Self as Key>::position_in(keys, symbol)
    }

    /// `Key::symbol'.
    #[inline]
    pub(crate) fn symbol(self) -> SymbolName {
        Key::symbol(self)
    }

    /// The name the key's symbol has.
    pub(crate) const fn name(self) -> &'static str {
        DEFSYM_KEY_NAMES[self.0]
    }
}

impl SlotKey {
    /// The key of NAME, which is one of `SLOT_KEY_NAMES': at compile time
    /// where NAME is a literal (`cached_symbol!'), where any other name stops
    /// the build.
    pub(crate) const fn new(name: &str) -> Self {
        match index_of(SLOT_KEY_NAMES, name) {
            Some(index) => Self(index),
            None => panic!("undeclared slot key (a DEFSYM's name is a `symbol_key!')"),
        }
    }

    /// `Key::with'.
    #[inline]
    pub(crate) fn with<R>(self, body: impl FnOnce(&SymbolName) -> R) -> R {
        Key::with(self, body)
    }

    /// `Key::held'.
    pub(crate) fn held(self) -> Option<SymbolName> {
        Key::held(self)
    }

    /// `Key::position_in'.
    #[inline(always)]
    pub(crate) fn position_in<const N: usize>(
        keys: &[Self; N],
        symbol: &SymbolName,
    ) -> Option<usize> {
        <Self as Key>::position_in(keys, symbol)
    }

    /// `Key::symbol'.
    #[inline]
    pub(crate) fn symbol(self) -> SymbolName {
        Key::symbol(self)
    }

    /// The name the key's symbol has.
    pub(crate) const fn name(self) -> &'static str {
        SLOT_KEY_NAMES[self.0]
    }
}

/// Intern every key's symbol now, where `Key::with' would on its first
/// use.
pub(crate) fn intern_all_keys() {
    for index in 0..DEFSYM_KEY_NAMES.len() {
        SymbolKey(index).with(|_| ());
    }
    for index in 0..SLOT_KEY_NAMES.len() {
        SlotKey(index).with(|_| ());
    }
}

/// Qsymbol references belong to each editor, like GNU's process references:
/// whether SYMBOL is this editor's symbol of a KBOARD variable.  The
/// evaluator knows one by its forward (`SymbolCell::is_kboard_forwarded').
#[cfg(test)]
pub(crate) fn is_keyboard_variable(symbol: &SymbolName) -> bool {
    // `overriding-terminal-local-map' has a DEFSYM; the others are C
    // variables alone.
    const FIRST: SymbolKey = SymbolKey::new(KEYBOARD_VARIABLES[0]);
    const REST: [SlotKey; KEYBOARD_VARIABLES.len() - 1] = {
        let mut keys = [SlotKey(0); KEYBOARD_VARIABLES.len() - 1];
        let mut index = 0;
        while index < keys.len() {
            keys[index] = SlotKey::new(KEYBOARD_VARIABLES[index + 1]);
            index += 1;
        }
        keys
    };
    with_current(|symbols| {
        filled_key(FIRST, symbols) == *symbol
            || REST.iter().any(|key| filled_key(*key, symbols) == *symbol)
    })
}

/// The variables keyboard.h keeps in each terminal's KBOARD, in the order
/// of struct kboard's fields (`terminal::Kboard', whose index of each is
/// its Lisp_Kboard_Objfwd offset).
pub(crate) const KEYBOARD_VARIABLES: [&str; 14] = [
    "overriding-terminal-local-map",
    "last-command",
    "real-last-command",
    "keyboard-translate-table",
    "last-repeatable-command",
    "prefix-arg",
    "last-prefix-arg",
    "defining-kbd-macro",
    "last-kbd-macro",
    "system-key-alist",
    "window-system",
    "local-function-key-map",
    "input-decode-map",
    "default-minibuffer-frame",
];

fn mark_names(symbols: &Symbols, mark: &mut dyn FnMut(&Value)) {
    // Vobarray, staticpro'd, marked as mark_object marks an obarray: its
    // bucket words, each symbol's mark following its chain.  lispsym's nil
    // and t are immediates to the mark, which stops at one: the chain goes
    // on from the cell's `next', marked with the cells as the roots they
    // are (`mark_scope_roots') while they hold this editor's contents,
    // and with its saved contents below otherwise.
    symbols
        .names
        .borrow()
        .for_each_head(|name| mark(&Value::Symbol(name)));
    // GNU's static Qsymbol references remain roots after unintern.  One the
    // obarray's mark reached is marked already, and marking it again
    // would do nothing.
    for name in symbols
        .keys
        .defsyms
        .iter()
        .chain(&symbols.keys.slots)
        .filter_map(Cell::get)
        .filter(|name| !name.is_marked())
    {
        mark(&Value::Symbol(name));
    }
    symbols.hash_tests.borrow().mark_roots(mark);
    // The editor's contents of lispsym's cells while another's are
    // installed (`follow_active_editor'), its names and the `next' of
    // its obarray's chains among them.
    if let Some(contents) = &*symbols.lispsym.borrow() {
        contents.mark(mark);
    }
    symbols.by_address.borrow_mut().release_uninterned();
}

pub(super) fn mark_scope_roots(mark: &mut dyn FnMut(&Value)) {
    // The host obarray, which this first use makes, before anything is
    // marked.
    let host = host_symbols();
    crate::lisp::alloc::mark_lispsym_roots(mark);
    mark_names(&host, mark);
    ACTIVE.with_borrow(|active| {
        if let Some(symbols) = active {
            mark_names(symbols, mark);
        }
    });
}

/// The runtime leaves this OS thread (`runtime::release_thread_state'):
/// the selected editor's obarray, whose symbols are Lisp objects, is no
/// longer selected.
pub(crate) fn release_thread_state() {
    crate::lisp::runtime::release_local(&ACTIVE, |active| {
        if let Ok(mut active) = active.try_borrow_mut() {
            *active = None;
        }
    });
    ACTIVE_KEYS.set(std::ptr::null());
    ACTIVE_POS_FLAG.set(std::ptr::null());
}

#[cfg(test)]
mod tests {
    use super::{EditorSymbolScope, SymbolName};
    use std::collections::{BTreeSet, HashMap};

    #[test]
    fn keyboard_variable_symbols_follow_each_editors_owner() {
        // GNU's keyboard variable references belong to its editor. Embedding
        // successive editors must not reuse an earlier editor's symbol ids.
        let _outer = EditorSymbolScope::enter();
        let _outer_editor = crate::lisp::eval::Interpreter::new();
        let outer = SymbolName::intern_str("last-command");
        assert!(crate::lisp::eval::Interpreter::is_keyboard_variable(&outer));
        let private = SymbolName::make_symbol(super::Value::string("last-command"));
        assert!(!crate::lisp::eval::Interpreter::is_keyboard_variable(
            &private
        ));
        {
            let _inner = EditorSymbolScope::enter();
            let _inner_editor = crate::lisp::eval::Interpreter::new();
            let inner = SymbolName::intern_str("last-command");
            assert_ne!(outer, inner);
            assert!(crate::lisp::eval::Interpreter::is_keyboard_variable(&inner));
            assert!(!crate::lisp::eval::Interpreter::is_keyboard_variable(
                &outer
            ));
        }
        assert!(crate::lisp::eval::Interpreter::is_keyboard_variable(&outer));
    }

    #[test]
    fn nested_editors_keep_same_named_symbols_distinct_and_restore_the_caller() {
        let _outer = EditorSymbolScope::enter();
        let _outer_editor = crate::lisp::eval::Interpreter::new();
        for text in ["owner-field", "owner-hook", "owner-λ"] {
            let outer = SymbolName::intern_str(text);
            let mut values = HashMap::from([(outer, 17)]);
            let mut ordered = BTreeSet::from([outer]);
            {
                let _inner = EditorSymbolScope::enter();
                let _inner_editor = crate::lisp::eval::Interpreter::new();
                let inner = SymbolName::intern_str(text);
                assert_ne!(outer, inner);
                assert_eq!(inner, SymbolName::intern_str(text));
                assert!(values.insert(inner, 43).is_none());
                assert_eq!(values.get(&outer), Some(&17));
                assert_eq!(values.get(&inner), Some(&43));
                assert!(ordered.insert(inner));
                assert_eq!(ordered.len(), 2);
            }
            assert_eq!(SymbolName::intern_str(text), outer);
            assert_eq!(values.get(&SymbolName::intern_str(text)), Some(&17));
        }
    }

    #[test]
    fn hash_string_is_gnu_hash_string() {
        // fns.c's hash_string of each name, as GNU 30.2 computes it.
        for (name, hash) in [
            ("", 0x0000_0000_0000_0000_u64),
            ("a", 0x0000_0000_0000_0071),
            ("ab", 0x0000_0000_0000_6281),
            ("abc", 0x0000_0000_0062_6193),
            ("abcd", 0x0000_0000_6463_62a1),
            ("abcde", 0x0000_0064_6362_61b5),
            ("abcdefg", 0x0064_6362_6166_65d7),
            ("abcdefgh", 0xeedd_ccbb_aa99_9077),
            ("abcdefghi", 0xefde_cdbc_ab9a_9278),
            ("car", 0x0000_0000_0061_63a2),
            ("emacs-lisp-mode-hook", 0xadf3_29c2_61ab_110b),
            ("\u{20ac}-euro", 0x6699_cbb8_0874_b908),
            (
                "this is a long symbol name with more than sixty-four bytes in it for the stepping",
                0xe803_9a2e_8d6b_20da,
            ),
        ] {
            assert_eq!(super::hash_string(name.as_bytes()), hash, "{name:?}");
        }
    }

    #[test]
    fn intern_sym_reads_the_name_of_the_symbol_it_files() {
        // lread.c:intern_sym makes a keyword of the initial obarray by the
        // first byte of SYMBOL_NAME, and the first symbols named nil and t
        // are Qnil and Qt: the bytes read are the Lisp name's.
        let _scope = EditorSymbolScope::enter();
        let _editor = crate::lisp::eval::Interpreter::new();
        let nil = SymbolName::intern_name(super::Value::string("nil"));
        assert_eq!(SymbolName::nil(), nil);
        assert!(nil.cell().is_constant());
        let t = SymbolName::intern_name(super::Value::string("t"));
        assert_eq!(SymbolName::t(), t);
        let keyword = SymbolName::intern_name(super::Value::string(":zz-s5a-key"));
        assert!(keyword.cell().is_constant());
        assert_eq!(keyword.cell().value(), Some(super::Value::Symbol(keyword)));
        let plain = SymbolName::intern_name(super::Value::string("zz-s5a-plain"));
        assert!(!plain.cell().is_constant());
        assert_eq!(plain.cell().value(), None);
    }
}
