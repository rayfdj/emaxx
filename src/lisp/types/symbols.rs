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

const KEY_NAMES: &[&str] = &[
    "keymap",
    "inhibit-eol-conversion",
    "enable-character-translation",
    "standard-translation-table-for-encode",
    "standard-translation-table-for-decode",
    "last-coding-system-used",
    "disable-ascii-optimization",
    "parse-sexp-lookup-properties",
    "syntax-table",
    "syntax-propertize--done",
    "parse-sexp-ignore-comments",
    "comment-end-can-be-escaped",
    "multibyte-syntax-as-symbol",
    "open-paren-in-column-0-is-defun-start",
    "comment-use-syntax-ppss",
    "words-include-escapes",
    "describe-bindings-check-shadowing-in-ranges",
    "autoload",
    "lambda",
    "macro",
    "&rest",
    "&optional",
    "invisible",
    "menu-item",
    ":filter",
    "meta-prefix-char",
    "cache-long-scans",
    "char-property-alias-alist",
    "default-text-properties",
    "text-property-default-nonsticky",
    "inhibit-field-text-motion",
    "buffer-access-fontify-functions",
    "buffer-access-fontified-property",
    "buffer-saved-size",
    "buffer-undo-list",
    "search-spaces-regexp",
    "unicode-category-table",
    "char-script-table",
    "word-separating-categories",
    "word-combining-categories",
    "inhibit-changing-match-data",
    "symbol",
    "integer",
    "string",
    "cons",
    "float",
    "operations",
    "lexical-binding",
    "print-escape-nonascii",
    "print-escape-multibyte",
    "print-number-table",
    "print-charset-text-property",
    "print-escape-newlines",
    "print-escape-control-characters",
    "print-unreadable-function",
    "internal-make-interpreted-closure-function",
    "macroexp--dynvars",
    "inhibit-modification-hooks",
    "undo-inhibit-record-point",
    "attempt-orderly-shutdown-on-fatal-signal",
    "buffer-file-name",
    "buffer-file-truename",
    "combine-after-change-calls",
    "before-change-functions",
    "after-change-functions",
    "inhibit-read-only",
    "buffer-read-only",
    "read-only",
    "front-sticky",
    "rear-nonsticky",
    "category",
    "text-read-only",
    "deactivate-mark",
    "modification-hooks",
    "insert-behind-hooks",
    "insert-in-front-hooks",
    "char-code-property-alist",
    "char-code-property-table",
    "titlecase",
    "special-uppercase",
    "special-lowercase",
    "special-titlecase",
    "lowercase",
    "uppercase",
    "category-table",
    "case-fold-search",
    "undo-auto--undoable-change",
    "undo-auto-amalgamate",
    "kill-forward-chars",
    "frame-set-background-mode",
    "field",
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
    "default-minibuffer-frame",
    "input-decode-map",
    "local-function-key-map",
    "quit-flag",
    "inhibit-quit",
    "throw-on-input",
    "overriding-plist-environment",
    "load-path",
    "max-lisp-eval-depth",
    "debug-on-next-call",
    "symbols-with-pos-enabled",
    "error-conditions",
    "error",
    "wrong-type-argument",
    "void-variable",
    "void-function",
    "wrong-number-of-arguments",
    "no-catch",
    "end-of-file",
    "invalid-read-syntax",
    "messages-buffer-name",
    "message-log-max",
    "default-directory",
    "text-conversion-style",
    "print-circle",
    "print-continuous-numbering",
    "print-gensym",
    "print-integers-as-characters",
    "print-symbols-bare",
    "print-length",
    "print-level",
    "print-quoted",
    "float-output-format",
    "noninteractive",
    "clear-message-function",
    "set-message-function",
    "inhibit-message",
    "find-word-boundary-function-table",
    "apply",
    "set-buffer-multibyte",
    "explicit",
    "features",
    "current-load-list",
    "internal--text-quoting-flag",
    "internal--top-level-message",
    "standard-display-table",
    // buffer.c reset_buffer's always-local slots.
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
    "fundamental-mode",
    "quote",
    "function",
    "`",
    ",",
    ",@",
    "inhibit-file-name-operation",
    "inhibit-file-name-handlers",
    "file-name-handler-alist",
    "load",
    "file-exists-p",
    "expand-file-name",
    "require",
    "defun",
    "face-alias",
    "circular-list",
    "obarray",
    "read-symbol-shorthands",
    "lread--unescaped-character-literals",
    "let",
    "unlet",
    "set",
    "makunbound",
    "defvaralias",
    "memory-full",
    "gc-cons-threshold",
    "gc-cons-percentage",
    "choice",
    "range",
    "symbolp",
    "integerp",
    "stringp",
    "numberp",
    "fraction",
    "vertical-scroll-bar",
    "overwrite-mode",
    "identity",
    "case-symbols-as-words",
    "face--new-frame-defaults",
    "event-symbol-element-mask",
    "event-symbol-elements",
    "modifier-cache",
    "event-kind",
    "watchers",
    "tab-width",
    "ctl-arrow",
    "selective-display",
    "buffer-display-table",
    "permanent-local",
    "permanent-local-hook",
    "treesit-pattern-expand",
    "frame-windows-min-size",
    "mode-line-format",
    "header-line-format",
    "tab-line-format",
    "undo-auto--last-boundary-cause",
    "text-quoting-style",
    "coding-system-for-write",
    "locale-coding-system",
    "signal-hook-function",
    "debug-on-signal",
    ":success",
    "replace-buffer-in-windows",
    "mark-active",
    "integer-width",
    "overlay-arrow-variable-list",
    "last-arrow-position",
    "last-arrow-string",
    "composition",
    "face",
    "evaporate",
    "auto-composed",
    "inhibit-point-motion-hooks",
    "minor-mode-overriding-map-alist",
    "minor-mode-map-alist",
    "emulation-mode-map-alists",
    "overriding-local-map",
    "interactive",
    "interactive-form",
    "translation-table",
    "command-modes",
    "gnutls-code",
    "function-documentation",
    "suppress-keymap",
    "defalias-fset-function",
    "function-history",
    "byte-optimizer",
    "first-change-hook",
    "kbd-macro-termination-hook",
    "post-command-hook",
    "pre-command-hook",
    "suspend-hook",
    "suspend-resume-hook",
    "change-major-mode-hook",
    "buffer-list-update-hook",
    "window-scroll-functions",
    "kill-buffer-query-functions",
    "kill-buffer-hook",
    "minibuffer-setup-hook",
    "minibuffer-exit-hook",
    "kill-emacs-hook",
    "post-gc-hook",
    "post-self-insert-hook",
    "clone-indirect-buffer-hook",
    "delayed-warnings-hook",
    "after-pdump-load-hook",
    "window-state-change-hook",
    "auto-save-hook",
    "buffer-file-coding-system",
    "truncate-lines",
    "enable-multibyte-characters",
    "user-init-file",
    "name",
    "vertical-scroll-bars",
    "horizontal-scroll-bars",
    "line-spacing",
    "foreground-color",
    "background-color",
    "display-type",
    "background-mode",
    "font",
    "height",
    "width",
    "modeline",
    "unsplittable",
    "buffer-list",
    "buried-buffer-list",
    "menu-bar-lines",
    "tab-bar-lines",
    "buffer-predicate",
    "no-other-frame",
    "display",
    "min-width",
    "min-height",
    "minibuffer",
    "parent-frame",
    "delete-before",
    "scroll-bar-width",
    "scroll-bar-height",
    "tty-color-mode",
    "autosaved",
    "noelisp",
    "terminal",
    "tty",
    "tty-type",
    "after-init-time",
    "after-insert-file-functions",
    "after-load-alist",
    "auto-composition-function",
    "auto-composition-mode",
    "auto-fill-chars",
    "auto-save-include-big-deletions",
    "auto-save-list-file-name",
    "auto-save-list-file-prefix",
    "auto-save-visited-file-name",
    "backtrace-on-error-noninteractive",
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
    "long-line-optimizations-in-command-hooks",
    "long-line-optimizations-in-fontification-functions",
    "comp-eln-to-el-h",
    "comp-file-preloaded-p",
    "comp-installed-trampolines-h",
    "comp-libgccjit-reproducer",
    "comp-loaded-comp-units-h",
    "comp-native-version-dir",
    "comp-sanitizer-active",
    "completing-read-function",
    "completion-ignore-case",
    "completion-ignored-extensions",
    "completion-regexp-list",
    "create-lockfiles",
    "current-prefix-arg",
    "current-time-list",
    "cursor-in-echo-area",
    "custom-delayed-init-variables",
    "data-directory",
    "debug-ignored-errors",
    "debug-on-error",
    "debug-on-quit",
    "debugger",
    "default-file-name-coding-system",
    "default-frame-alist",
    "default-process-coding-system",
    "delayed-warnings-list",
    "delete-auto-save-files",
    "delete-exited-processes",
    "display-hourglass",
    "display-line-numbers",
    "display-line-numbers-width",
    "doc-directory",
    "dump-mode",
    "dynamic-library-suffixes",
    "echo-keystrokes",
    "echo-keystrokes-help",
    "emacs-mule-charset-table",
    "enable-recursive-minibuffers",
    "eol-mnemonic-dos",
    "eol-mnemonic-mac",
    "eval-buffer-list",
    "exec-path",
    "exec-suffixes",
    "executing-kbd-macro",
    "executing-kbd-macro-index",
    "face-filters-always-match",
    "face-remapping-alist",
    "file-name-coding-system",
    "font-lock-defaults",
    "font-log",
    "fast-but-imprecise-scrolling",
    "fontification-functions",
    "frame-internal-parameters",
    "frame-title-format",
    "fringe-bitmaps",
    "function-key-map",
    "gc-elapsed",
    "gcs-done",
    "global-map",
    "history-add-new-input",
    "history-length",
    "hscroll-margin",
    "hscroll-step",
    "icon-title-format",
    "indent-tabs-mode",
    "inherit-process-coding-system",
    "inhibit-debugger",
    "inhibit-interaction",
    "inhibit-load-charset-map",
    "inhibit-mouse-event-check",
    "inhibit-redisplay",
    "initial-environment",
    "initial-major-mode",
    "internal-doc-file-name",
    "invocation-directory",
    "invocation-name",
    "key-translation-map",
    "kill-buffer-delete-auto-save-files",
    "last-command-event",
    "last-input-event",
    "last-nonmenu-event",
    "latin-extra-code-table",
    "lisp-directory",
    "load-file-name",
    "load-force-doc-strings",
    "load-history",
    "load-in-progress",
    "load-no-native",
    "load-read-function",
    "load-true-file-name",
    "mark-even-if-inactive",
    "max-image-size",
    "max-mini-window-height",
    "resize-mini-windows",
    "maximum-scroll-margin",
    "memory-signal-data",
    "menu-bar-final-items",
    "menu-bar-mode",
    "minibuffer-auto-raise",
    "minibuffer-completion-predicate",
    "minibuffer-completion-table",
    "minibuffer-history",
    "minibuffer-local-map",
    "minibuffer-prompt-properties",
    "minibuffer-scroll-window",
    "mode-line-in-non-selected-windows",
    "native-comp-compiler-options",
    "native-comp-driver-options",
    "native-comp-eln-load-path",
    "native-comp-enable-subr-trampolines",
    "next-screen-context-lines",
    "num-input-keys",
    "num-nonmacro-input-events",
    "other-window-scroll-buffer",
    "other-window-scroll-default",
    "overlay-arrow-position",
    "overlay-arrow-string",
    "pre-redisplay-function",
    "process-connection-type",
    "process-environment",
    "purify-flag",
    "read-buffer-function",
    "read-buffer-completion-ignore-case",
    "read-circle",
    "read-hide-char",
    "read-minibuffer-restore-windows",
    "real-this-command",
    "recenter-redisplay",
    "region-extract-function",
    "ring-bell-function",
    "scroll-margin",
    "scroll-preserve-screen-position",
    "select-safe-coding-system-function",
    "set-auto-coding-function",
    "source-directory",
    "special-event-map",
    "standard-input",
    "standard-output",
    "tab-bar-mode",
    "temp-buffer-show-function",
    "temporary-file-directory",
    "terminal-frame",
    "this-command",
    "this-command-keys-vector",
    "timer-idle-list",
    "tool-bar-style",
    "transient-mark-mode",
    "translate-upper-case-key-bindings",
    "translation-table-for-input",
    "treesit-extra-load-path",
    "treesit-load-name-override-list",
    "treesit-thing-settings",
    "truncate-partial-width-windows",
    "tty-defined-color-alist",
    "tty-menu-navigation-map",
    "undo-outer-limit",
    "undo-outer-limit-function",
    "unread-command-events",
    "use-dialog-box",
    "use-file-dialog",
    "use-short-answers",
    "user-emacs-directory",
    "user-full-name",
    "user-login-name",
    "user-real-login-name",
    "values",
    "where-is-preferred-modifier",
    "window-combination-limit",
    "window-combination-resize",
    "x-resource-class",
    "x-resource-name",
    "yes-or-no-prompt",
    "auto-save-coding",
    "dedicated",
    "delete",
    "disable-eval",
    "down",
    "excl",
    "if-regular",
    "image",
    "lambda-fixup",
    "many",
    "margin",
    "menu-bar",
    "not",
    "or",
    "overwrite-mode-binary",
    "read-char",
    "space",
    "syntax-ppss-flush-cache",
    "tab-bar",
    "tool-bar",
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
    "activate-input-method",
    "current-input-method",
    "echo-area-clear-hook",
    "while-no-input-ignore-events",
    "activate-menubar-hook",
    "menu-bar-update-hook",
    "line-number-display-limit",
    "line-number-display-limit-width",
    "mode-line-compact",
    "unix",
    "dos",
    "mac",
    "raw-text",
    "coding-category-list",
    "file-coding-system-alist",
    "force-load-messages",
    "inhibit-eval-during-redisplay",
    "internal-when-entered-debugger",
    "last-event-frame",
    "load-file-rep-suffixes",
    "load-prefer-newer",
    "load-source-file-function",
    "load-suffixes",
    "minibuffer--require-match",
    "minibuffer-default",
    "minibuffer-completing-file-name",
    "minibuffer-allow-text-properties",
    "minibuffer-history-position",
    "minibuffer-history-variable",
    "second",
    "this-command-keys-shift-translated",
    "this-original-command",
    "undo-auto--this-command-amalgamating",
    "window-configuration-change-hook",
    "window-point-insertion-type",
    "abbrev-mode",
    "auto-fill-function",
    "composition-function-table",
    "display-line-numbers-current-absolute",
    "display-line-numbers-major-tick",
    "display-line-numbers-minor-tick",
    "display-line-numbers-offset",
    "display-line-numbers-widen",
    "inhibit-iso-escape-detection",
    "inhibit-null-byte-detection",
    "undo-limit",
    "undo-strong-limit",
    "minibuffer-local-must-match-map",
    "minibuffer-local-completion-map",
    "network-coding-system-alist",
    "process-coding-system-alist",
    "charset-list",
    "cl-old-struct-compat-mode",
    "command-debug-status",
    "command-line-args",
    "current-minibuffer-command",
    "exec-directory",
    "fontset-alias-alist",
    "glyphless-char-display",
    "installation-directory",
    "libgnutls-version",
    "load--bin-dest-dir",
    "load--eln-dest-dir",
    "most-negative-fixnum",
    "most-positive-fixnum",
    "system-name",
    "top-level",
    "track-mouse",
    "translation-hash-table-vector",
    "add-to-history",
    "after-insert-file-set-coding",
    "byte-run--unescaped-character-literals-warning",
    "command-execute",
    "comp-subr-trampoline-install",
    "completing-read-default",
    "completion-try-completion",
    "do-after-load-evaluation",
    "exit-minibuffer",
    "format-decode",
    "format-message",
    "get-scratch-buffer-create",
    "help--append-keystrokes-help",
    "internal-macroexpand-for-load",
    "internal-timer-start-idle",
    "key-valid-p",
    "minibuffer-inactive-mode",
    "normal-top-level-add-to-load-path",
    "prefix-command-update",
    "push-window-buffer-onto-prev",
    "read-key",
    "record-window-buffer",
    "set-buffer-redisplay",
    "timer-event-handler",
    "tty-color-desc",
    "tty-color-standard-values",
    "help-form",
    "minibuffer-help-form",
    "help-char",
    "help-event-list",
    "internal-echo-keystrokes-prefix",
    "prefix-help-command",
    "minibuffer-message-timeout",
    "disable-point-adjustment",
    "global-disable-point-adjustment",
    "run-hooks",
    "activate-mark-hook",
    "saved-region-selection",
    "tty-color-alist",
    "inverse-video",
    "tty-set-up-initial-frame-faces",
    "undo-auto--add-boundary",
    "uniquify--rename-buffer-advice",
    "when",
    "ascii",
    "unicode",
    "emacs",
    "eight-bit",
    "iso-8859-1",
    "iso-2022",
    "emacs-mule",
    "fringe",
    "top",
    "bottom",
    "center",
    "latin",
    // window.c's window_wants_mode_line and its relatives.
    "none",
    "stdin",
    "stdout",
    "stderr",
    // window.c's configurations.
    "window-persistent-parameters",
    "window-restore-killed-buffer-windows",
    "configuration",
    // data.c:Ftype_of's and Fcl_type_of's answers.
    "symbol-with-pos",
    "vector",
    "subr",
    "byte-code-function",
    "interpreted-function",
    "buffer",
    "marker",
    "overlay",
    "char-table",
    "hash-table",
    "sub-char-table",
    "frame",
    "bool-vector",
    "native-comp-unit",
    "finalizer",
    "process",
    "window",
    "window-configuration",
    "thread",
    "mutex",
    "condition-variable",
    "module-function",
    "user-ptr",
    "treesit-parser",
    "treesit-node",
    "treesit-compiled-query",
    "sqlite",
    "font-entity",
    "font-object",
    "font-spec",
    "record",
    "null",
    "boolean",
    "fixnum",
    "bignum",
    "special-form",
    "primitive-function",
    "native-comp-function",
    // keyboard.c menu items and menu.c.
    "help-echo-inhibit-substitution",
    "substitute-command-keys",
    "menu-enable",
    ":enable",
    ":visible",
    ":help",
    ":key-sequence",
    ":keys",
    ":button",
    ":toggle",
    ":radio",
    "keymap-canonicalize",
    "overriding-local-map-menu-flag",
    "undefined",
    "eval",
    "mouse-fixup-help-message",
    "show-help-function",
    "enable-disabled-menus-and-buttons",
    "menu-updating-frame",
    "x-pre-popup-menu-hook",
    "menu-prompt-more-char",
    "menu-prompting",
    "disabled",
    "no-record",
    "redisplay-dont-pause",
    "mark-for-redisplay",
    "redisplay--all-windows-cause",
    "redisplay--mode-lines-cause",
    "inhibit-free-realized-faces",
    "auto-save-interval",
    "auto-save-timeout",
    "auto-save-no-message",
    "tty-menu-mouse-movement",
    "tty-menu-exit",
    "tty-menu-next-menu",
    "tty-menu-prev-menu",
    "tty-menu-next-item",
    "tty-menu-prev-item",
    "tty-menu-select",
    "tty-menu-ignore",
    "inhibit-menubar-update",
    "tty-menu-calls-mouse-position-function",
    "mouse-position-function",
    "hide",
    "visible",
    // The evaluator's: eval.c's and emacs.c's.
    "kill-emacs",
    ":documentation",
    // data.c's, which the byte-code tests read fixtures by.
    "defalias",
    // doc.c's text quoting styles, and keyboard.c's and data.c's names
    // of events and conditions the command loop compares.
    "grave",
    "straight",
    "curve",
    "help-echo",
    "switch-frame",
    "select-window",
    "quit",
    "minibuffer-quit",
    // Text and overlay properties the editor reads by their DEFSYMs:
    // xdisp.c's, buffer.c's and editfns.c's.
    "cursor",
    "fontified",
    "before-string",
    "after-string",
    "priority",
    "line-prefix",
    "wrap-prefix",
    "boundary",
    // Symbol plist properties: those of fns.c, chartab.c, coding.c,
    // ccl.c, keyboard.c, keymap.c, xfaces.c, eval.c and data.c, and the
    // keywords sound.c and the sqlite and text properties read.
    "face-no-inherit",
    "char-table-extra-slots",
    "coding-system-define-form",
    "target-idx",
    "charset",
    "coding-system",
    "hash-table-test",
    "subfeatures",
    "ascii-character",
    ":advertised-binding",
    "non-key-event",
    "interactive-args",
    "translation-table-id",
    "code-conversion-map",
    "code-conversion-map-id",
    "ccl-program-idx",
    "variable-documentation",
    "risky-local-variable",
    "font-lock-face",
    ":file",
    ":data",
    ":device",
    ":volume",
    // eval.c's and profiler.c's, which the evaluator compares.
    "debug",
    "Automatic GC",
    // fns.c's hash table keywords, tests and weaknesses, and the names
    // keyboard.c, keymap.c, chartab.c, doc.c, print.c, xfaces.c and
    // fontset.c compare objects with.
    ":test",
    ":size",
    ":weakness",
    ":purecopy",
    ":rehash-size",
    ":rehash-threshold",
    "eq",
    "eql",
    "equal",
    "key",
    "value",
    "key-or-value",
    "key-and-value",
    "ignore-self-insert",
    "self-insert-command",
    "mode-line",
    "header-line",
    "non-ascii",
    "remap",
    "mouse-click",
    "touchscreen",
    "user-error",
    "default",
    "append",
    "display-table",
    "case-table",
    // xdisp.c's display specs, widths, glyphless methods and options,
    // which the terminal display compares with.
    "current-line",
    ":align-to",
    ":width",
    "left-margin",
    "right-margin",
    "left-fringe",
    "right-fringe",
    ":relative-width",
    "text",
    "left",
    "scroll-bar",
    "right",
    "-",
    "+",
    "zero-width",
    "thin-space",
    "empty-box",
    "hex-code",
    "relative",
    "visual",
    "grow-only",
    // The display primitives' and the mode line's: xdisp.c, indent.c,
    // window.c, keyboard.c, xsettings.c and image.c.
    "tab-line",
    ":color",
    ":style",
    "line",
    "double-line",
    "wave",
    "dots",
    "dashes",
    ":inherit",
    ":foreground",
    ":background",
    ":weight",
    ":slant",
    ":underline",
    ":inverse-video",
    ":strike-through",
    ":extend",
    "above",
    "box",
    "hollow",
    "bar",
    "hbar",
    "floor",
    "ceiling",
    "right-to-left",
    "both",
    "both-horiz",
    "text-image-horiz",
    "encoded",
    "slice",
    "space-width",
    "raise",
    ":eval",
    ":propertize",
    "long",
    "svg",
    "png",
    "gif",
    "tiff",
    "jpeg",
    "xpm",
    "webp",
    "xbm",
    "pbm",
    ":type",
    // xfaces.c's face attribute keywords, values and faces.
    ":family",
    ":foundry",
    ":height",
    ":overline",
    ":box",
    ":reverse-video",
    ":distant-foreground",
    ":stipple",
    ":font",
    ":fontset",
    ":bold",
    ":italic",
    ":ignore-defface",
    "reset",
    ":window",
    ":filtered",
    "normal",
    "bold",
    "italic",
    ":position",
    ":line-width",
    "pressed-button",
    "released-button",
    "flat-button",
    "border",
    "mouse",
    // coding.c's coding types, endians and operations; charset.c's
    // charsets; the keywords Fcoding_system_put compares.
    "utf-8",
    "utf-16",
    "undecided",
    "ccl",
    "shift-jis",
    "big5",
    "big",
    "little",
    "utf-8-unix",
    "insert-file-contents",
    "open-network-stream",
    "write-region",
    ":mnemonic",
    ":default-char",
    ":decode-translation-table",
    ":encode-translation-table",
    ":post-read-conversion",
    ":pre-write-conversion",
    ":ascii-compatible-p",
    // process.c's and gnutls.c's keywords, connection types, families, streams,
    // states and options; gnutls.c's credential types, key flags and warnings.
    ":buffer",
    ":bytesize",
    ":cipher-id",
    ":coding",
    ":command",
    ":complete-negotiation",
    ":connection-type",
    ":crlfiles",
    ":digest-algorithm-id",
    ":expired",
    ":file-handler",
    ":flags",
    ":flowcontrol",
    ":host",
    ":hostname",
    ":insecure",
    ":invalid",
    ":invalid-ocsp-status",
    ":keylist",
    ":local",
    ":log",
    ":loglevel",
    ":mac-algorithm-id",
    ":min-prime-bits",
    ":missing-ocsp-status",
    ":name",
    ":no-host-match",
    ":noquery",
    ":not-activated",
    ":not-ca",
    ":nowait",
    ":parity",
    ":pass",
    ":plist",
    ":port",
    ":priority",
    ":process",
    ":purpose-mismatch",
    ":remote",
    ":revocation-data-issued-in-future",
    ":revocation-data-superseded",
    ":revoked",
    ":self-signed",
    ":sentinel",
    ":server",
    ":service",
    ":signature-failure",
    ":signer-constraints-failure",
    ":speed",
    ":stderr",
    ":stop",
    ":stopbits",
    ":summary",
    ":tls-parameters",
    ":trustfiles",
    ":unknown-ca",
    ":verify-error",
    ":verify-flags",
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
    "datagram",
    "even",
    "gnutls-anon",
    "gnutls-e-again",
    "gnutls-x509pki",
    "hw",
    "internal-default-process-filter",
    "ipv4",
    "ipv6",
    "local",
    "message",
    "numeric",
    "odd",
    "open",
    "pipe",
    "pty",
    "run",
    "sw",
    // lread.c's and eval.c's heads, inotify.c's aspects, the condition
    // filelock.c handles.
    "access",
    "all-events",
    "attrib",
    "close",
    "close-nowrite",
    "close-write",
    "create",
    "delete-self",
    "dont-follow",
    "file-error",
    "ignored",
    "modify",
    "move",
    "move-self",
    "moved-from",
    "moved-to",
    "onlydir",
    "progn",
    "read",
    "unmount",
    // keyboard.c's, keymap.c's, minibuf.c's, indent.c's, fns.c's, json.c's,
    // sqlite.c's and timefns.c's keywords and values.
    ":array-type",
    ":false",
    ":false-object",
    ":in-place",
    ":key",
    ":lessp",
    ":null",
    ":null-object",
    ":object-type",
    ":reverse",
    "alist",
    "array",
    "binary",
    "columns",
    "false",
    "full",
    "list",
    "md5",
    "metadata",
    "plist",
    "sha1",
    "sha224",
    "sha256",
    "sha384",
    "sha512",
    "vertical-line",
    "wall",
    // Stage S5e: textprop.c's, xfaces.c's, keyboard.c's, sort.c's and
    // fns.c's symbols, and the text properties the layout count passes
    // over.
    "codeset",
    "days",
    "font-lock-multiline",
    "iv-auto",
    "jit-lock-defer-multiline",
    "local-map",
    "months",
    "mouse-face",
    "mouse-movement",
    "only",
    "paper",
    "point-entered",
    "point-left",
    "pointer",
    "syntax-multiline",
    "unspecified",
    "value<",
    // treesit.c's pattern keywords and node properties.
    ":*",
    ":+",
    ":?",
    ":anchor",
    ":equal",
    ":match",
    ":pred",
    "extra",
    "has-error",
    "live",
    "missing",
    "named",
    "outdated",
    // keymap.c's Vmouse_events.
    "mouse-1",
    "mouse-2",
    "mouse-3",
    "mouse-4",
    "mouse-5",
    // xfaces.c's basic faces that were not keys yet.
    "child-frame-border",
    "internal-border",
    "menu",
    "mode-line-active",
    "mode-line-inactive",
    "vertical-border",
    "window-divider",
    "window-divider-first-pixel",
    "window-divider-last-pixel",
    // xdisp.c's hot spot shapes.
    "circle",
    "poly",
    "rect",
    // The names compared through the host text until it was deleted,
    // each interned by GNU at startup: process.c's connection types and
    // default sentinel, coding.c's no-conversion,
    // keyboard.c's focus-in, frame.c's initial-window-system, search.c's
    // and fileio.c's error symbols, comp.c's mvar and scratch slot.
    "network",
    "serial",
    "internal-default-process-sentinel",
    "no-conversion",
    "focus-in",
    "initial-window-system",
    "search-failed",
    "file-missing",
    "comp-mvar",
    "scratch",
];

struct Symbols {
    /// Vobarray: the initial obarray's buckets.
    names: RefCell<StandardBuckets>,
    by_address: RefCell<AddressNames>,
    keys: [Cell<Option<SymbolName>>; KEY_NAMES.len()],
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
            keys: std::array::from_fn(|_| Cell::new(None)),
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

type KeySlots = [Cell<Option<SymbolName>>; KEY_NAMES.len()];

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

    /// Whether this initial obarray holds SYMBOL under its name.
    pub(crate) fn holds(&self, symbol: SymbolName) -> bool {
        self.0.names.borrow().lookup_name(symbol.lisp_name()) == Some(Ok(symbol))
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
        // Funintern leaves Qfoo naming its cell: the key of this name,
        // whose slot fills at its first use with the symbol the obarray
        // holds under the name, is this symbol from now on.
        if let Some(key) = symbol.with_name_bytes(SymbolKey::of_name) {
            let slot = &self.0.keys[key.0];
            if slot.get().is_none() {
                slot.set(Some(symbol));
            }
        }
        // Funintern's SYMBOL_UNINTERNED.  A slot of the address cache
        // may still name it (see `AddressNames').
        symbol.cell().mark_uninterned();
        self.0.by_address.borrow_mut().note_uninterned();
        Some(symbol)
    }

    /// The keys whose slot names a symbol the initial obarray does not
    /// hold under the key's name (one Funintern left in the slot), each
    /// with the slot's emacs_offset from this table: the slots an image
    /// writes (a key the obarray finds is filled at its first use in the
    /// loading process, with the image's symbol of its name).
    pub(crate) fn keys_apart_from_the_obarray(&self) -> Vec<(i32, SymbolName)> {
        let names = self.0.names.borrow();
        self.0
            .keys
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| {
                let symbol = slot.get()?;
                let (bytes, chars) = text_key(KEY_NAMES[index]);
                (names.lookup(bytes, chars).ok() != Some(symbol))
                    .then(|| (self.emacs_offset(std::ptr::from_ref(slot) as usize), symbol))
            })
            .collect()
    }

    /// The emacs_offset of ADDRESS, a word of this table, from the table
    /// (the image's Symbols basis).
    pub(crate) fn emacs_offset(&self, address: usize) -> i32 {
        i32::try_from(address - Rc::as_ptr(&self.0) as usize).expect("a word of the symbol table")
    }

    /// The key slot at OFFSET from this table (`emacs_offset'), if one is
    /// there.
    pub(crate) fn key_slot_at(&self, offset: i32) -> Option<&Cell<Option<SymbolName>>> {
        let first = self.emacs_offset(std::ptr::from_ref(&self.0.keys[0]) as usize);
        let size = std::mem::size_of::<Cell<Option<SymbolName>>>() as i32;
        let at = offset.checked_sub(first)?;
        (at >= 0 && at % size == 0)
            .then(|| self.0.keys.get((at / size) as usize))
            .flatten()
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

/// A Qsymbol-style reference in the current editor, with a fixed slot. The
/// slot contains the actual canonical symbol, never a second Lisp payload.
#[derive(Clone, Copy)]
pub(crate) struct SymbolKey(usize);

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
    bytes_hash(name.as_bytes())
}

/// FNV-1a of BYTES.
const fn bytes_hash(bytes: &[u8]) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut byte = 0;
    while byte < bytes.len() {
        hash ^= bytes[byte] as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
        byte += 1;
    }
    hash as usize
}

const KEY_BUCKETS: usize = 4096;

// Each name has one slot: a second would be interned for nothing and
// never be the slot a key finds.  The names go into an open-addressed
// table, each compared with the ones already in its probe sequence; the
// table finds a key by its name (`SymbolKey::of_name').
const KEY_TABLE: [u16; KEY_BUCKETS] = {
    assert!(
        KEY_NAMES.len() * 2 <= KEY_BUCKETS && KEY_NAMES.len() < u16::MAX as usize,
        "the key table needs more buckets"
    );
    let mut slots = [u16::MAX; KEY_BUCKETS];
    let mut index = 0;
    while index < KEY_NAMES.len() {
        let mut slot = name_hash(KEY_NAMES[index]) & (KEY_BUCKETS - 1);
        while slots[slot] != u16::MAX {
            assert!(
                !same_name(KEY_NAMES[slots[slot] as usize], KEY_NAMES[index]),
                "a cached symbol key's name is listed twice"
            );
            slot = (slot + 1) & (KEY_BUCKETS - 1);
        }
        slots[slot] = index as u16;
        index += 1;
    }
    slots
};

impl SymbolKey {
    pub(crate) const fn new(name: &str) -> Self {
        let mut index = 0;
        while index < KEY_NAMES.len() {
            if same_name(KEY_NAMES[index], name) {
                return Self(index);
            }
            index += 1;
        }
        panic!("undeclared editor symbol key");
    }

    fn get(self, symbols: &Symbols) -> SymbolName {
        symbols.keys[self.0].get().unwrap_or_else(|| {
            let symbol = SymbolName::intern_str(KEY_NAMES[self.0]);
            symbols.keys[self.0].set(Some(symbol));
            symbol
        })
    }

    #[inline]
    pub(crate) fn with<R>(self, body: impl FnOnce(&SymbolName) -> R) -> R {
        let keys = ACTIVE_KEYS.get();
        // SAFETY: a non-null pointer names the selected table's key slots,
        // which live as long as that table (its Drop clears the pointer).
        if let Some(symbol) = unsafe { keys.as_ref() }.and_then(|keys| keys[self.0].get()) {
            return body(&symbol);
        }
        body(&self.intern())
    }

    /// The key's symbol where its slot is empty or no table's slots are
    /// held: found or interned in the current table.
    #[cold]
    #[inline(never)]
    fn intern(self) -> SymbolName {
        with_current(|symbols| self.get(symbols))
    }

    /// Where SYMBOL is in KEYS, as a chain of `EQ (symbol, Qfoo)' finds
    /// it: the index of the first key whose symbol it is.  The table's
    /// slots are read once for the walk, each compared with SYMBOL as a
    /// word; only when none is SYMBOL and a slot is still empty are the
    /// keys compared again as `with' gives them.
    #[inline(always)]
    pub(crate) fn position_in<const N: usize>(
        keys: &[SymbolKey; N],
        symbol: &SymbolName,
    ) -> Option<usize> {
        let slots = ACTIVE_KEYS.get();
        // SAFETY: as in `with'.
        if let Some(slots) = unsafe { slots.as_ref() } {
            if let Some(index) = keys
                .iter()
                .position(|key| slots[key.0].get() == Some(*symbol))
            {
                return Some(index);
            }
            if Self::all_held(keys, slots) {
                return None;
            }
        }
        Self::position_in_cold(keys, symbol)
    }

    /// Whether SLOTS hold the symbol of each of KEYS.
    #[inline(never)]
    fn all_held<const N: usize>(keys: &[SymbolKey; N], slots: &KeySlots) -> bool {
        keys.iter().all(|key| slots[key.0].get().is_some())
    }

    /// `position_in' when a slot is empty or no table's slots are held.
    #[cold]
    #[inline(never)]
    fn position_in_cold(keys: &[SymbolKey], symbol: &SymbolName) -> Option<usize> {
        keys.iter().position(|key| key.with(|key| key == symbol))
    }

    /// The key's symbol itself (Qsymbol).
    #[inline]
    pub(crate) fn symbol(self) -> SymbolName {
        self.with(|symbol| *symbol)
    }

    /// The name the key's symbol has.
    pub(crate) const fn name(self) -> &'static str {
        KEY_NAMES[self.0]
    }

    /// The key whose name is BYTES, if one is.
    #[cold]
    #[inline(never)]
    pub(crate) fn of_name(bytes: &[u8]) -> Option<Self> {
        let mut slot = bytes_hash(bytes) & (KEY_BUCKETS - 1);
        loop {
            let index = KEY_TABLE[slot];
            if index == u16::MAX {
                return None;
            }
            if KEY_NAMES[usize::from(index)].as_bytes() == bytes {
                return Some(Self(usize::from(index)));
            }
            slot = (slot + 1) & (KEY_BUCKETS - 1);
        }
    }

    /// Whether SYMBOL is its name's key's symbol (EQ (symbol, Qfoo) for
    /// the Qfoo of its name).
    pub(crate) fn is_key_symbol(symbol: &SymbolName) -> bool {
        symbol
            .with_name_bytes(Self::of_name)
            .is_some_and(|key| key.symbol() == *symbol)
    }
}

/// Intern every cached key's symbol now, where `SymbolKey::with' would
/// on its first use: lread.c's init_obarray_once's define_symbol of each
/// of lispsym's symbols, in a process that dumps.
pub(crate) fn intern_all_keys() {
    for index in 0..KEY_NAMES.len() {
        SymbolKey(index).with(|_| ());
    }
}

/// Qsymbol references belong to each editor, like GNU's process references:
/// whether SYMBOL is this editor's symbol of a KBOARD variable.  The
/// evaluator knows one by its forward (`SymbolCell::is_kboard_forwarded').
#[cfg(test)]
pub(crate) fn is_keyboard_variable(symbol: &SymbolName) -> bool {
    const KEYS: [SymbolKey; KEYBOARD_VARIABLES.len()] = {
        let mut keys = [SymbolKey(0); KEYBOARD_VARIABLES.len()];
        let mut index = 0;
        while index < keys.len() {
            keys[index] = SymbolKey::new(KEYBOARD_VARIABLES[index]);
            index += 1;
        }
        keys
    };
    with_current(|symbols| KEYS.iter().any(|key| key.get(symbols) == *symbol))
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
        .iter()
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
