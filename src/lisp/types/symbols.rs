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

/// The DEFSYM keys' names: the symbols C names as Qfoo that Rust code
/// reads through a key (`cached_symbol!').  Each is an entry of the
/// lispsym table compiled in (`LISPSYM_NAMES'; the check is below
/// `SlotKey'): first the entries of both targets' tables, in lispsym's
/// order, then those of one target's table alone, each listed for that
/// target alone.  A key is still a slot of the selected editor, and its
/// place here is its slot's.
const DEFSYM_KEY_NAMES: &[&str] = &[
    "error",
    "lambda",
    "Automatic GC",
    ":advertised-binding",
    ":align-to",
    ":anchor",
    ":array-type",
    ":ascii-compatible-p",
    ":background",
    ":bold",
    ":box",
    ":buffer",
    ":button",
    ":bytesize",
    ":cipher-id",
    ":coding",
    ":color",
    ":command",
    ":complete-negotiation",
    ":connection-type",
    ":crlfiles",
    ":data",
    ":decode-translation-table",
    ":default-char",
    ":device",
    ":digest-algorithm-id",
    ":distant-foreground",
    ":documentation",
    ":enable",
    ":encode-translation-table",
    ":equal",
    ":eval",
    ":expired",
    ":extend",
    ":false",
    ":false-object",
    ":family",
    ":file",
    ":file-handler",
    ":filter",
    ":filtered",
    ":flags",
    ":flowcontrol",
    ":font",
    ":fontset",
    ":foreground",
    ":foundry",
    ":height",
    ":help",
    ":host",
    ":hostname",
    ":ignore-defface",
    ":in-place",
    ":inherit",
    ":insecure",
    ":invalid",
    ":invalid-ocsp-status",
    ":inverse-video",
    ":italic",
    ":key",
    ":key-sequence",
    ":keylist",
    ":keys",
    ":lessp",
    ":line-width",
    ":local",
    ":log",
    ":loglevel",
    ":mac-algorithm-id",
    ":match",
    ":min-prime-bits",
    ":missing-ocsp-status",
    ":mnemonic",
    ":name",
    ":no-host-match",
    ":noquery",
    ":not-activated",
    ":not-ca",
    ":nowait",
    ":null",
    ":null-object",
    ":object-type",
    ":overline",
    ":parity",
    ":pass",
    ":plist",
    ":+",
    ":port",
    ":position",
    ":post-read-conversion",
    ":pre-write-conversion",
    ":pred",
    ":priority",
    ":process",
    ":propertize",
    ":purecopy",
    ":purpose-mismatch",
    ":?",
    ":radio",
    ":rehash-size",
    ":rehash-threshold",
    ":relative-width",
    ":remote",
    ":reverse",
    ":reverse-video",
    ":revocation-data-issued-in-future",
    ":revocation-data-superseded",
    ":revoked",
    ":self-signed",
    ":sentinel",
    ":server",
    ":service",
    ":signature-failure",
    ":signer-constraints-failure",
    ":size",
    ":slant",
    ":speed",
    ":*",
    ":stderr",
    ":stipple",
    ":stop",
    ":stopbits",
    ":strike-through",
    ":style",
    ":success",
    ":summary",
    ":test",
    ":tls-parameters",
    ":toggle",
    ":trustfiles",
    ":type",
    ":underline",
    ":unknown-ca",
    ":verify-error",
    ":verify-flags",
    ":visible",
    ":volume",
    ":weakness",
    ":weight",
    ":width",
    ":window",
    "above",
    "activate-input-method",
    "activate-mark-hook",
    "activate-menubar-hook",
    "after-change-functions",
    "after-insert-file-set-coding",
    "after-pdump-load-hook",
    "after-string",
    "alist",
    "&optional",
    "&rest",
    "append",
    "apply",
    "array",
    "ascii",
    "ascii-character",
    "attrib",
    "auto-composed",
    "auto-fill-chars",
    "auto-save-coding",
    "auto-save-hook",
    "autoload",
    "autosaved",
    "background-color",
    "`",
    "bar",
    "before-change-functions",
    "before-string",
    "big",
    "big5",
    "bignum",
    "binary",
    "bold",
    "bool-vector",
    "boolean",
    "border",
    "both",
    "both-horiz",
    "bottom",
    "boundary",
    "box",
    "buffer",
    "buffer-access-fontify-functions",
    "buffer-file-coding-system",
    "buffer-file-name",
    "buffer-list",
    "buffer-list-update-hook",
    "buffer-predicate",
    "buffer-read-only",
    "buffer-undo-list",
    "buried-buffer-list",
    "byte-code-function",
    "byte-run--unescaped-character-literals-warning",
    "case-fold-search",
    "case-symbols-as-words",
    "case-table",
    "category",
    "category-table",
    "ccl",
    "ccl-program-idx",
    "ceiling",
    "center",
    "change-major-mode-hook",
    "char-code-property-table",
    "char-script-table",
    "char-table",
    "char-table-extra-slots",
    "charset",
    "child-frame-border",
    "choice",
    "circle",
    "circular-list",
    "clone-indirect-buffer-hook",
    "code-conversion-map",
    "code-conversion-map-id",
    "codeset",
    "coding-system",
    "coding-system-define-form",
    "coding-system-for-write",
    "columns",
    ",",
    ",@",
    "command-debug-status",
    "command-modes",
    "comment-end-can-be-escaped",
    "comp-libgccjit-reproducer",
    "comp-mvar",
    "comp-subr-trampoline-install",
    "completing-read-function",
    "completion-ignore-case",
    "composition",
    "condition-variable",
    "cons",
    "create",
    "current-input-method",
    "current-line",
    "current-load-list",
    "current-minibuffer-command",
    "cursor",
    "cursor-in-echo-area",
    "curve",
    "custom-delayed-init-variables",
    "dashes",
    "datagram",
    "days",
    "deactivate-mark",
    "debug",
    "debug-on-next-call",
    "debugger",
    "dedicated",
    "defalias-fset-function",
    "default",
    "default-directory",
    "defun",
    "defvaralias",
    "delayed-warnings-hook",
    "delete",
    "delete-before",
    "disable-eval",
    "disabled",
    "display",
    "display-line-numbers",
    "display-line-numbers-offset",
    "display-line-numbers-widen",
    "display-line-numbers-width",
    "display-table",
    "do-after-load-evaluation",
    "dos",
    "dots",
    "double-line",
    "down",
    "echo-area-clear-hook",
    "echo-keystrokes",
    "eight-bit",
    "emacs",
    "emacs-mule",
    "empty-box",
    "enable-recursive-minibuffers",
    "encoded",
    "end-of-file",
    "eq",
    "eql",
    "equal",
    "error-conditions",
    "eval",
    "eval-buffer-list",
    "evaporate",
    "even",
    "event-kind",
    "event-symbol-element-mask",
    "event-symbol-elements",
    "excl",
    "expand-file-name",
    "explicit",
    "extra",
    "face",
    "face-alias",
    "face-no-inherit",
    "face-remapping-alist",
    "false",
    "features",
    "field",
    "file-error",
    "file-exists-p",
    "file-missing",
    "file-name-handler-alist",
    "finalizer",
    "first-change-hook",
    "fixnum",
    "flat-button",
    "float",
    "float-output-format",
    "floor",
    "focus-in",
    "font",
    "font-entity",
    "font-lock-face",
    "font-object",
    "font-spec",
    "fontification-functions",
    "fontified",
    "foreground-color",
    "format-decode",
    "fraction",
    "frame",
    "frame-set-background-mode",
    "frame-windows-min-size",
    "fringe",
    "front-sticky",
    "full",
    "function",
    "function-documentation",
    "function-history",
    "fundamental-mode",
    "gc-cons-percentage",
    "gc-cons-threshold",
    "get-scratch-buffer-create",
    "gif",
    "glyphless-char-display",
    "gnutls-anon",
    "gnutls-code",
    "gnutls-e-again",
    "GNUTLS_PKCS_NULL_PASSWORD",
    "GNUTLS_PKCS_PBES1_DES_MD5",
    "GNUTLS_PKCS_PBES2_3DES",
    "GNUTLS_PKCS_PBES2_AES_128",
    "GNUTLS_PKCS_PBES2_AES_192",
    "GNUTLS_PKCS_PBES2_AES_256",
    "GNUTLS_PKCS_PBES2_DES",
    "GNUTLS_PKCS_PBES2_GOST_CPA",
    "GNUTLS_PKCS_PBES2_GOST_CPB",
    "GNUTLS_PKCS_PBES2_GOST_CPC",
    "GNUTLS_PKCS_PBES2_GOST_CPD",
    "GNUTLS_PKCS_PBES2_GOST_TC26Z",
    "GNUTLS_PKCS_PKCS12_3DES",
    "GNUTLS_PKCS_PKCS12_ARCFOUR",
    "GNUTLS_PKCS_PKCS12_RC2_40",
    "GNUTLS_PKCS_PLAIN",
    "gnutls-x509pki",
    "grave",
    "grow-only",
    "has-error",
    "hash-table",
    "hash-table-test",
    "hbar",
    "header-line",
    "header-line-format",
    "height",
    "help-echo",
    "help-echo-inhibit-substitution",
    "hex-code",
    "hollow",
    "horizontal-scroll-bars",
    "hw",
    "identity",
    "if-regular",
    "ignore-self-insert",
    "ignored",
    "image",
    "inhibit-changing-match-data",
    "inhibit-debugger",
    "inhibit-eval-during-redisplay",
    "inhibit-file-name-operation",
    "inhibit-free-realized-faces",
    "inhibit-menubar-update",
    "inhibit-modification-hooks",
    "inhibit-point-motion-hooks",
    "inhibit-quit",
    "inhibit-read-only",
    "inhibit-redisplay",
    "initial-major-mode",
    "insert-behind-hooks",
    "insert-file-contents",
    "insert-in-front-hooks",
    "integer",
    "integerp",
    "interactive",
    "interactive-args",
    "interactive-form",
    "internal-border",
    "internal-default-process-filter",
    "internal-default-process-sentinel",
    "internal-macroexpand-for-load",
    "internal-timer-start-idle",
    "internal-when-entered-debugger",
    "interpreted-function",
    "invalid-read-syntax",
    "invisible",
    "ipv4",
    "ipv6",
    "iso-2022",
    "iso-8859-1",
    "italic",
    "iv-auto",
    "jpeg",
    "kbd-macro-termination-hook",
    "key",
    "key-and-value",
    "key-or-value",
    "key-valid-p",
    "keymap",
    "keymap-canonicalize",
    "kill-buffer-hook",
    "kill-buffer-query-functions",
    "kill-emacs",
    "kill-emacs-hook",
    "kill-forward-chars",
    "lambda-fixup",
    "last-arrow-position",
    "last-arrow-string",
    "last-nonmenu-event",
    "latin",
    "left",
    "left-fringe",
    "left-margin",
    "let",
    "lexical-binding",
    "line",
    "line-prefix",
    "line-spacing",
    "lisp-directory",
    "list",
    "little",
    "live",
    "load",
    "load-file-name",
    "load-force-doc-strings",
    "load-in-progress",
    "load-true-file-name",
    "local",
    "local-map",
    "long",
    "long-line-optimizations-in-command-hooks",
    "long-line-optimizations-in-fontification-functions",
    "lowercase",
    "lread--unescaped-character-literals",
    "mac",
    "macro",
    "macroexp--dynvars",
    "makunbound",
    "many",
    "margin",
    "mark-for-redisplay",
    "marker",
    "md5",
    "menu",
    "menu-bar",
    "menu-bar-lines",
    "menu-bar-update-hook",
    "menu-enable",
    "menu-item",
    "message",
    "metadata",
    "min-height",
    "min-width",
    "minibuffer",
    "minibuffer-completing-file-name",
    "minibuffer-exit-hook",
    "minibuffer-history",
    "minibuffer-inactive-mode",
    "minibuffer-quit",
    "minibuffer-setup-hook",
    "-",
    "missing",
    "mode-line",
    "mode-line-active",
    "mode-line-format",
    "mode-line-inactive",
    "modeline",
    "modification-hooks",
    "modifier-cache",
    "module-function",
    "months",
    "mouse",
    "mouse-click",
    "mouse-face",
    "mouse-fixup-help-message",
    "mouse-movement",
    "mutex",
    "name",
    "named",
    "native-comp-compiler-options",
    "native-comp-driver-options",
    "native-comp-function",
    "native-comp-unit",
    "network",
    "no-catch",
    "no-conversion",
    "no-other-frame",
    "no-record",
    "noelisp",
    "non-ascii",
    "non-key-event",
    "none",
    "normal",
    "not",
    "null",
    "numberp",
    "numeric",
    "obarray",
    "odd",
    "only",
    "open",
    "open-network-stream",
    "operations",
    "or",
    "outdated",
    "overlay",
    "overlay-arrow-string",
    "overriding-local-map",
    "overriding-plist-environment",
    "overriding-terminal-local-map",
    "overwrite-mode",
    "overwrite-mode-binary",
    "paper",
    "parent-frame",
    "pbm",
    "permanent-local",
    "permanent-local-hook",
    "pipe",
    "plist",
    "+",
    "png",
    "point-entered",
    "point-left",
    "pointer",
    "poly",
    "post-command-hook",
    "post-gc-hook",
    "post-self-insert-hook",
    "pre-command-hook",
    "pressed-button",
    "primitive-function",
    "print-escape-multibyte",
    "print-escape-nonascii",
    "print-symbols-bare",
    "print-unreadable-function",
    "priority",
    "process",
    "progn",
    "pty",
    "push-window-buffer-onto-prev",
    "quit",
    "quote",
    "raise",
    "range",
    "raw-text",
    "read",
    "read-char",
    "read-only",
    "real-this-command",
    "rear-nonsticky",
    "record-window-buffer",
    "rect",
    "redisplay-dont-pause",
    "relative",
    "released-button",
    "remap",
    "replace-buffer-in-windows",
    "require",
    "reset",
    "right",
    "right-fringe",
    "right-margin",
    "right-to-left",
    "risky-local-variable",
    "run",
    "scratch",
    "scroll-bar",
    "scroll-bar-height",
    "scroll-bar-width",
    "search-failed",
    "select-window",
    "self-insert-command",
    "serial",
    "set",
    "set-buffer-multibyte",
    "sha1",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "shift-jis",
    "slice",
    "space",
    "space-width",
    "special-form",
    "special-lowercase",
    "special-titlecase",
    "special-uppercase",
    "sqlite",
    "standard-input",
    "standard-output",
    "stderr",
    "stdin",
    "stdout",
    "straight",
    "string",
    "stringp",
    "sub-char-table",
    "subfeatures",
    "subr",
    "substitute-command-keys",
    "suspend-hook",
    "suspend-resume-hook",
    "svg",
    "sw",
    "switch-frame",
    "symbol",
    "symbol-with-pos",
    "symbolp",
    "symbols-with-pos-enabled",
    "syntax-ppss-flush-cache",
    "syntax-table",
    "tab-bar",
    "tab-bar-lines",
    "tab-line",
    "tab-line-format",
    "target-idx",
    "terminal",
    "text",
    "text-image-horiz",
    "thin-space",
    "thread",
    "tiff",
    "timer-event-handler",
    "titlecase",
    "tool-bar",
    "top",
    "top-level",
    "touchscreen",
    "translation-table",
    "translation-table-id",
    "treesit-compiled-query",
    "treesit-node",
    "treesit-parser",
    "treesit-pattern-expand",
    "tty",
    "tty-color-desc",
    "tty-color-mode",
    "tty-color-standard-values",
    "tty-defined-color-alist",
    "tty-menu-exit",
    "tty-menu-ignore",
    "tty-menu-mouse-movement",
    "tty-menu-navigation-map",
    "tty-menu-next-item",
    "tty-menu-next-menu",
    "tty-menu-prev-item",
    "tty-menu-prev-menu",
    "tty-menu-select",
    "tty-set-up-initial-frame-faces",
    "tty-type",
    "undecided",
    "undefined",
    "undo-auto--last-boundary-cause",
    "undo-auto--this-command-amalgamating",
    "undo-auto--undoable-change",
    "undo-auto-amalgamate",
    "unicode",
    "uniquify--rename-buffer-advice",
    "unix",
    "unlet",
    "unspecified",
    "unsplittable",
    "uppercase",
    "user-emacs-directory",
    "user-error",
    "user-ptr",
    "utf-16",
    "utf-8",
    "utf-8-unix",
    "value",
    "value<",
    "variable-documentation",
    "vector",
    "vertical-border",
    "vertical-line",
    "vertical-scroll-bar",
    "vertical-scroll-bars",
    "visible",
    "visual",
    "void-function",
    "void-variable",
    "wall",
    "watchers",
    "wave",
    "webp",
    "when",
    "width",
    "window",
    "window-configuration",
    "window-configuration-change-hook",
    "window-divider",
    "window-divider-first-pixel",
    "window-divider-last-pixel",
    "window-point-insertion-type",
    "window-scroll-functions",
    "window-state-change-hook",
    "wrap-prefix",
    "write-region",
    "wrong-number-of-arguments",
    "wrong-type-argument",
    "x-pre-popup-menu-hook",
    "x-resource-name",
    "xbm",
    "xpm",
    "zero-width",
    // inotify.c's aspects, which `inotify_mask_from_flags' compares, and
    // xsettings.c's Qtool_bar_style: the Darwin build compiles neither
    // file.
    #[cfg(target_os = "linux")]
    "access",
    #[cfg(target_os = "linux")]
    "all-events",
    #[cfg(target_os = "linux")]
    "close",
    #[cfg(target_os = "linux")]
    "close-nowrite",
    #[cfg(target_os = "linux")]
    "close-write",
    #[cfg(target_os = "linux")]
    "delete-self",
    #[cfg(target_os = "linux")]
    "dont-follow",
    #[cfg(target_os = "linux")]
    "modify",
    #[cfg(target_os = "linux")]
    "move",
    #[cfg(target_os = "linux")]
    "move-self",
    #[cfg(target_os = "linux")]
    "moved-from",
    #[cfg(target_os = "linux")]
    "moved-to",
    #[cfg(target_os = "linux")]
    "onlydir",
    #[cfg(target_os = "linux")]
    "tool-bar-style",
    #[cfg(target_os = "linux")]
    "unmount",
    // nsfns.m's, which only the Darwin build compiles.
    #[cfg(target_os = "macos")]
    "frame-title-format",
    #[cfg(target_os = "macos")]
    "icon-title-format",
];

/// The slot keys' names: names GNU has no DEFSYM for that Rust code reads
/// through a key (`slot_key!'), in byte order: C variables (DEFVAR_LISP
/// and its like, which C reads as Vfoo, BVAR or KVAR), a few DEFUNs'
/// names, keymap.c's `mouse-1' to `mouse-5' and names only GNU's Lisp
/// uses.  None is an entry of the lispsym table compiled in (the check is
/// below `SlotKey').
const SLOT_KEY_NAMES: &[&str] = &[
    "abbrev-mode",
    "after-init-time",
    "after-insert-file-functions",
    "after-load-alist",
    "attempt-orderly-shutdown-on-fatal-signal",
    "auto-composition-function",
    "auto-composition-mode",
    "auto-fill-function",
    "auto-save-include-big-deletions",
    "auto-save-interval",
    "auto-save-list-file-name",
    "auto-save-list-file-prefix",
    "auto-save-no-message",
    "auto-save-timeout",
    "auto-save-visited-file-name",
    "bidi-display-reordering",
    "bidi-paragraph-direction",
    "buffer-access-fontified-property",
    "buffer-auto-save-file-format",
    "buffer-auto-save-file-name",
    "buffer-backed-up",
    "buffer-display-count",
    "buffer-display-table",
    "buffer-display-time",
    "buffer-file-format",
    "buffer-file-truename",
    "buffer-invisibility-spec",
    "buffer-saved-size",
    "build-files",
    "cache-long-scans",
    "char-code-property-alist",
    "char-property-alias-alist",
    "char-width-table",
    "charset-list",
    "charset-map-path",
    "cl-old-struct-compat-mode",
    "clear-message-function",
    "coding-category-list",
    "coding-system-alist",
    "coding-system-for-read",
    "coding-system-list",
    "coding-system-require-warning",
    "combine-after-change-calls",
    "command-error-function",
    "command-line-args",
    "command-line-args-left",
    "comment-use-syntax-ppss",
    "comp-abi-hash",
    "comp-ctxt",
    "comp-deferred-pending-h",
    "comp-eln-to-el-h",
    "comp-file-preloaded-p",
    "comp-installed-trampolines-h",
    "comp-loaded-comp-units-h",
    "comp-native-version-dir",
    "comp-sanitizer-active",
    "completion-ignored-extensions",
    "completion-regexp-list",
    "composition-function-table",
    "create-lockfiles",
    "ctl-arrow",
    "current-prefix-arg",
    "current-time-list",
    "data-directory",
    "debug-ignored-errors",
    "debug-on-error",
    "debug-on-quit",
    "debug-on-signal",
    "defalias",
    "default-file-name-coding-system",
    "default-frame-alist",
    "default-minibuffer-frame",
    "default-process-coding-system",
    "default-text-properties",
    "defining-kbd-macro",
    "delayed-warnings-list",
    "delete-auto-save-files",
    "delete-exited-processes",
    "describe-bindings-check-shadowing-in-ranges",
    "disable-ascii-optimization",
    "disable-point-adjustment",
    "display-hourglass",
    "display-line-numbers-current-absolute",
    "display-line-numbers-major-tick",
    "display-line-numbers-minor-tick",
    "doc-directory",
    "dump-mode",
    "dynamic-library-suffixes",
    "echo-keystrokes-help",
    "emacs-mule-charset-table",
    "emulation-mode-map-alists",
    "enable-character-translation",
    "enable-disabled-menus-and-buttons",
    "enable-multibyte-characters",
    "eol-mnemonic-dos",
    "eol-mnemonic-mac",
    "eol-mnemonic-undecided",
    "eol-mnemonic-unix",
    "exec-directory",
    "exec-path",
    "exec-suffixes",
    "executing-kbd-macro",
    "executing-kbd-macro-index",
    "face--new-frame-defaults",
    "face-filters-always-match",
    "fast-but-imprecise-scrolling",
    "fast-read-process-output",
    "file-coding-system-alist",
    "file-name-coding-system",
    "find-word-boundary-function-table",
    "font-lock-defaults",
    "font-lock-multiline",
    "font-log",
    "fontset-alias-alist",
    "force-load-messages",
    "frame-internal-parameters",
    "fringe-bitmaps",
    "function-key-map",
    "gc-elapsed",
    "gcs-done",
    "global-disable-point-adjustment",
    "global-map",
    "global-mode-string",
    "gnutls-log-level",
    "help-char",
    "help-event-list",
    "help-form",
    "history-add-new-input",
    "hscroll-margin",
    "hscroll-step",
    "indent-tabs-mode",
    "inherit-process-coding-system",
    "inhibit-eol-conversion",
    "inhibit-field-text-motion",
    "inhibit-file-name-handlers",
    "inhibit-interaction",
    "inhibit-iso-escape-detection",
    "inhibit-load-charset-map",
    "inhibit-message",
    "inhibit-mouse-event-check",
    "inhibit-null-byte-detection",
    "initial-environment",
    "initial-window-system",
    "input-decode-map",
    "input-method-function",
    "input-method-previous-message",
    "installation-directory",
    "integer-width",
    "internal--text-quoting-flag",
    "internal--top-level-message",
    "internal-doc-file-name",
    "internal-make-interpreted-closure-function",
    "inverse-video",
    "invocation-directory",
    "invocation-name",
    "jit-lock-defer-multiline",
    "key-translation-map",
    "keyboard-translate-table",
    "kill-buffer-delete-auto-save-files",
    "large-hscroll-threshold",
    "last-coding-system-used",
    "last-command",
    "last-command-event",
    "last-event-frame",
    "last-input-event",
    "last-kbd-macro",
    "last-prefix-arg",
    "last-repeatable-command",
    "latin-extra-code-table",
    "libgnutls-version",
    "line-number-display-limit",
    "line-number-display-limit-width",
    "load--bin-dest-dir",
    "load--eln-dest-dir",
    "load-file-rep-suffixes",
    "load-history",
    "load-no-native",
    "load-path",
    "load-prefer-newer",
    "load-read-function",
    "load-source-file-function",
    "load-suffixes",
    "local-function-key-map",
    "local-minor-modes",
    "locale-coding-system",
    "long-line-optimizations-bol-search-limit",
    "long-line-optimizations-region-size",
    "long-line-threshold",
    "major-mode",
    "mark-active",
    "mark-even-if-inactive",
    "max-image-size",
    "max-lisp-eval-depth",
    "max-mini-window-height",
    "maximum-scroll-margin",
    "memory-full",
    "memory-signal-data",
    "menu-bar-final-items",
    "menu-bar-mode",
    "menu-prompt-more-char",
    "menu-prompting",
    "menu-updating-frame",
    "message-log-max",
    "messages-buffer-name",
    "meta-prefix-char",
    "minibuffer-allow-text-properties",
    "minibuffer-auto-raise",
    "minibuffer-help-form",
    "minibuffer-history-position",
    "minibuffer-history-variable",
    "minibuffer-local-map",
    "minibuffer-message-timeout",
    "minibuffer-prompt-properties",
    "minibuffer-scroll-window",
    "minor-mode-map-alist",
    "minor-mode-overriding-map-alist",
    "mode-line-compact",
    "mode-line-in-non-selected-windows",
    "mode-name",
    "most-negative-fixnum",
    "most-positive-fixnum",
    "mouse-1",
    "mouse-2",
    "mouse-3",
    "mouse-4",
    "mouse-5",
    "mouse-position-function",
    "multibyte-syntax-as-symbol",
    "native-comp-eln-load-path",
    "native-comp-enable-subr-trampolines",
    "network-coding-system-alist",
    "next-screen-context-lines",
    "noninteractive",
    "normal-top-level-add-to-load-path",
    "num-input-keys",
    "num-nonmacro-input-events",
    "open-paren-in-column-0-is-defun-start",
    "other-window-scroll-buffer",
    "other-window-scroll-default",
    "overlay-arrow-position",
    "overlay-arrow-variable-list",
    "overriding-local-map-menu-flag",
    "parse-sexp-ignore-comments",
    "parse-sexp-lookup-properties",
    "point-before-scroll",
    "pre-redisplay-function",
    "prefix-arg",
    "prefix-help-command",
    "print-charset-text-property",
    "print-circle",
    "print-continuous-numbering",
    "print-escape-control-characters",
    "print-escape-newlines",
    "print-gensym",
    "print-integers-as-characters",
    "print-length",
    "print-level",
    "print-number-table",
    "print-quoted",
    "process-adaptive-read-buffering",
    "process-coding-system-alist",
    "process-connection-type",
    "process-environment",
    "process-error-pause-time",
    "process-prioritize-lower-fds",
    "purify-flag",
    "quit-flag",
    "read-buffer-completion-ignore-case",
    "read-buffer-function",
    "read-circle",
    "read-hide-char",
    "read-key",
    "read-minibuffer-restore-windows",
    "read-symbol-shorthands",
    "real-last-command",
    "recenter-redisplay",
    "redisplay--all-windows-cause",
    "redisplay--mode-lines-cause",
    "region-extract-function",
    "resize-mini-windows",
    "ring-bell-function",
    "saved-region-selection",
    "scroll-margin",
    "scroll-preserve-screen-position",
    "search-spaces-regexp",
    "second",
    "select-safe-coding-system-function",
    "selective-display",
    "set-auto-coding-function",
    "set-buffer-redisplay",
    "show-help-function",
    "signal-hook-function",
    "source-directory",
    "special-event-map",
    "standard-display-table",
    "standard-translation-table-for-decode",
    "standard-translation-table-for-encode",
    "syntax-multiline",
    "syntax-propertize--done",
    "system-key-alist",
    "system-name",
    "tab-bar-mode",
    "tab-width",
    "temp-buffer-show-function",
    "temporary-file-directory",
    "terminal-frame",
    "text-conversion-style",
    "text-property-default-nonsticky",
    "text-quoting-style",
    "this-command",
    "this-command-keys-shift-translated",
    "this-original-command",
    "throw-on-input",
    "track-mouse",
    "transient-mark-mode",
    "translate-upper-case-key-bindings",
    "translation-hash-table-vector",
    "translation-table-for-input",
    "treesit-extra-load-path",
    "treesit-load-name-override-list",
    "treesit-thing-settings",
    "truncate-lines",
    "truncate-partial-width-windows",
    "tty-menu-calls-mouse-position-function",
    "undo-inhibit-record-point",
    "undo-limit",
    "undo-outer-limit",
    "undo-outer-limit-function",
    "undo-strong-limit",
    "unicode-category-table",
    "unread-command-events",
    "unread-input-method-events",
    "unread-post-input-method-events",
    "use-dialog-box",
    "use-file-dialog",
    "use-short-answers",
    "user-full-name",
    "user-init-file",
    "user-login-name",
    "user-real-login-name",
    "values",
    "where-is-preferred-modifier",
    "while-no-input-ignore-events",
    "window-combination-limit",
    "window-combination-resize",
    "window-persistent-parameters",
    "window-system",
    "word-combining-categories",
    "word-separating-categories",
    "words-include-escapes",
    "x-resource-class",
    "yes-or-no-prompt",
    // xdisp.c's DEFVAR_LISPs, of which nsfns.m has DEFSYMs too.
    #[cfg(target_os = "linux")]
    "frame-title-format",
    #[cfg(target_os = "linux")]
    "icon-title-format",
    // xdisp.c's DEFVAR_LISP, of which xsettings.c has a DEFSYM too.
    #[cfg(target_os = "macos")]
    "tool-bar-style",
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
    /// are installed there (`follow_active_editor'); none while its own
    /// are, or before it was first active.
    lispsym: RefCell<Option<crate::lisp::alloc::LispsymContents>>,
}

impl Default for Symbols {
    /// lread.c's init_obarray_once: the initial obarray, with lispsym's
    /// nil and t filed in it first (`define_lispsym').
    fn default() -> Self {
        let mut names = StandardBuckets::default();
        define_lispsym(&mut names);
        Self {
            names: RefCell::new(names),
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

/// lread.c's define_symbol of Qnil and Qt (init_obarray_once's first
/// interning, before any other symbol): intern_sym files lispsym's cells
/// in a new initial obarray, whose buckets are empty, so each ends its
/// chain, as `Buckets::insert' keeps it.  The cells are the process's:
/// their names are made by the first obarray, and kept (every collection
/// marks them); their values, constancy and specialness are lispsym's
/// own (`alloc::LISPSYM').
fn define_lispsym(names: &mut StandardBuckets) {
    // An obarray is made by the thread that holds the runtime, as an
    // editor is (`Interpreter::construct'): the cells are its.
    crate::lisp::runtime::ensure_held();
    for (symbol, name) in [(SymbolName::nil(), "nil"), (SymbolName::t(), "t")] {
        if symbol.lisp_name().is_nil() {
            symbol.cell().lisp_name.set(Value::string(name));
        }
        symbol
            .cell()
            .set_interned(crate::lisp::alloc::SymbolInterned::InInitialObarray);
        // oblookup's bucket of define_symbol's C string.
        let index = super::obarray::bucket_index(name.as_bytes(), names.size_bits());
        names.insert(symbol, index);
    }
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
/// install its editor's contents of lispsym's cells.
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

/// lispsym's cells hold the active editor's contents: nil's, t's and
/// the unbound marker's flags, state, value, function and plist
/// (`alloc::LispSym').  thread.c's unbind_for_thread_switch and
/// rebind_for_thread_switch, at a switch of the running thread, take
/// the old thread's state out of the process's symbols and put the new
/// one's in; here, where the active editor changes to one whose
/// contents the cells do not hold, the holder's are saved into its own
/// state (`Symbols::lispsym'), when it lives, and the new editor's
/// saved ones installed, or temacs's when it has none yet
/// (`init_lispsym').  No editor sees what another put there, and
/// nothing an editor put there outlives it (a dying holder resets the
/// cells: `Drop for Symbols').
///
/// The constraint: GNU has one editor a process, so the cells are its
/// own; an Emaxx process can hold several at once (tests, the image
/// template, embedding), and each editor's native code is bound to the
/// editor (its NativeSharedState: thread cell and link table) and its
/// units are closed when it is dropped, so a native function one editor
/// put in t's cell must not be reachable from another, and an editor
/// made beside another must not destroy the other's contents.  The
/// cost: one comparison at each store into ACTIVE (an editor's
/// construction, a public entry, a test's fixture boundary), none on
/// any Lisp path; a process with one editor installs temacs's contents
/// when its first obarray is active and switches no more.  Measured
/// (callgrind, release build of 8f2ee52f): a batch start switches
/// twice, at its entry's obarray and at its editor's construction, 49
/// instructions each, and resets the cells once, when the entry's
/// obarray is dropped; a collection's test of each table it marks for
/// saved contents (`mark_names') costs lex-rec 1.7 instructions a
/// unit, no other probe more than its runs' spread.
#[inline]
fn follow_active_editor(active: &Option<Rc<Symbols>>) {
    if let Some(symbols) = active
        && crate::lisp::alloc::lispsym_owner() != Rc::as_ptr(symbols).cast()
    {
        switch_lispsym_contents(symbols);
    }
}

/// `follow_active_editor''s switch from the cells' holder to SYMBOLS.
#[cold]
#[inline(never)]
fn switch_lispsym_contents(symbols: &Symbols) {
    let holder = crate::lisp::alloc::lispsym_owner().cast::<Symbols>();
    if !holder.is_null() {
        // SAFETY: a table being dropped clears the owner first (`Drop for
        // Symbols'), so a non-null one names a live table, which another
        // holder of the runtime may have selected (a lender's), reached
        // under the runtime lock as HostSymbols is; its saved contents
        // are borrowed only here and by a collection's marking.
        let holder = unsafe { &*holder };
        *holder.lispsym.borrow_mut() = Some(crate::lisp::alloc::LispsymContents::save());
    }
    let owner = std::ptr::from_ref(symbols).cast();
    match symbols.lispsym.borrow_mut().take() {
        Some(contents) => contents.install(owner),
        None => crate::lisp::alloc::start_lispsym_contents(owner),
    }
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
        // leaves them as temacs starts them: nothing it put there, nor its
        // closed native code, is left for another.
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
    /// buckets whose chains DOOBARRAY walks in ORDER.  A symbol the
    /// buckets hold that ORDER does not list is filed after them, as
    /// intern_sym files it.
    pub(crate) fn restore_dumped_order(&self, bits: u32, order: &[SymbolName]) {
        let mut names = self.0.names.borrow_mut();
        let present = names.symbols();
        let listed: HashSet<SymbolName> = order.iter().copied().collect();
        names.reset(bits);
        names.set_dumped_bits(bits);
        names.set_count(0);
        let mut count = 0;
        // lispsym's cells first, each to end its chain (`Buckets::insert').
        let lispsym = |symbol: &&SymbolName| symbol.cell().is_c_symbol();
        let mut first: Vec<SymbolName> = present
            .iter()
            .chain(order)
            .filter(lispsym)
            .copied()
            .collect();
        first.sort_by_key(SymbolName::identity_ptr);
        first.dedup();
        for &symbol in &first {
            let index = super::obarray::name_bucket(symbol, bits);
            names.insert(symbol, index);
            count += 1;
        }
        for &symbol in order
            .iter()
            .rev()
            .filter(|symbol| !symbol.cell().is_c_symbol())
        {
            let index = super::obarray::name_bucket(symbol, bits);
            symbol.cell().next.set(names.head(index));
            names.set_head(index, Some(symbol));
            count += 1;
        }
        names.set_count(count);
        for symbol in present {
            if !listed.contains(&symbol) && !symbol.cell().is_c_symbol() {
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
/// `DEFSYM_KEY_NAMES' (`cached_symbol!').  Until lispsym holds every
/// DEFSYM's cell the key is a slot of the current editor; the slot
/// contains the actual canonical symbol, never a second Lisp payload.
#[derive(Clone, Copy)]
pub(crate) struct SymbolKey(usize);

/// The symbol of a name GNU has no DEFSYM for, by its place in
/// `SLOT_KEY_NAMES' (`slot_key!'): a slot of the current editor, which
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
/// compiled in: on this target the name is a slot key (`slot_key!').
const fn defsym_key_is_no_lispsym_entry(name: &str) -> ! {
    panic!("{}", name)
}

/// Stop the build, naming the slot key that is an entry of the lispsym
/// compiled in: on this target the name is a DEFSYM key
/// (`cached_symbol!').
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
    /// time where NAME is a literal (`cached_symbol!'), where any other
    /// name stops the build.
    pub(crate) const fn new(name: &str) -> Self {
        match index_of(DEFSYM_KEY_NAMES, name) {
            Some(index) => Self(index),
            None => panic!("undeclared DEFSYM key (a name GNU has no DEFSYM for is a `slot_key!')"),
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
    /// where NAME is a literal (`slot_key!'), where any other name stops
    /// the build.
    pub(crate) const fn new(name: &str) -> Self {
        match index_of(SLOT_KEY_NAMES, name) {
            Some(index) => Self(index),
            None => panic!("undeclared slot key (a DEFSYM's name is a `cached_symbol!')"),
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
    // and t, whose words are immediates to the mark, end their chains and
    // are marked as the roots they are (`mark_scope_roots').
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
    // installed (`follow_active_editor').
    if let Some(contents) = &*symbols.lispsym.borrow() {
        contents.mark(mark);
    }
    symbols.by_address.borrow_mut().release_uninterned();
}

pub(super) fn mark_scope_roots(mark: &mut dyn FnMut(&Value)) {
    // The host obarray made by this first use files lispsym's cells by the
    // bytes of their names, which it reads before anything is marked.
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
        let outer = SymbolName::intern_str("last-command");
        assert!(crate::lisp::eval::Interpreter::is_keyboard_variable(&outer));
        let private = SymbolName::make_symbol(super::Value::string("last-command"));
        assert!(!crate::lisp::eval::Interpreter::is_keyboard_variable(
            &private
        ));
        {
            let _inner = EditorSymbolScope::enter();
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
        for text in ["owner-field", "owner-hook", "owner-λ"] {
            let outer = SymbolName::intern_str(text);
            let mut values = HashMap::from([(outer, 17)]);
            let mut ordered = BTreeSet::from([outer]);
            {
                let _inner = EditorSymbolScope::enter();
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
        let _editor = EditorSymbolScope::enter();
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
