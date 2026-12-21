use crate::file_system as fs;
use crate::lisp::types::{CharTableRef, LispRecordRef};
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::path::PathBuf;
#[cfg(not(unix))]
use std::process::Child;
use std::time::SystemTime;

use super::primitives;
use super::types::{
    EmacsTermination, Env, EnvFrame, Kind, LispError, LispErrorKind, SymbolName, Value,
};
use crate::compat::DiscoveredTest;
#[cfg(test)]
use crate::compat::{BatchSummary, TestOutcome, TestStatus};
#[cfg(test)]
use regex::Regex;

mod bindings;
pub(crate) use bindings::module_suffix_values;
mod bootstrap;
mod buffers;
mod c_variables;
pub(crate) mod coding;
pub(crate) mod continuations;
mod control_forms;
mod core;
pub(crate) use core::is_backtrace_eval;
mod definitions;
mod dump_roots;
mod faces;
pub(crate) use faces::invalid_face_error;
mod image_install;
mod local_cells;
mod loops;
mod macros;
mod resource_forms;
pub(crate) mod roots;
pub(crate) mod runtime;
mod specpdl;
pub(crate) use specpdl::{LispArray, SpecpdlEntry, SpecpdlRef, UnwindAction};
pub(crate) mod terminal;
mod thread_context;
pub(crate) use c_variables::{CPlace, EmacsBasis, emacs_word, emacs_word_parts};
pub(crate) use dump_roots::{FIELDS_NOT_CARRIED, ROOTS_RESET_AFTER_LOAD, TRANSIENT_ROOTS};
pub(crate) use image_install::PdumperLoadRecord;
pub(crate) use local_cells::{FIXED_SLOTS, LoadedBindings, LocalCells};
pub(crate) use macros::LispReadContext;
mod symbol_cells;
pub(crate) use symbol_cells::{SymbolCellSnapshot, SymbolCells};
pub(crate) mod symbol_cell_flags {
    pub(crate) use super::symbol_cells::{
        ALWAYS_LOCAL, FORWARDED, FWD_BOOL, FWD_INT, LOCAL_IF_SET, LOCALIZED, PER_BUFFER, SPECIAL,
    };
}
mod threads;
pub(crate) use threads::{ChannelOutcome, WaitChannel};
pub use threads::{CondVarRef, MutexRef, ProcessRef, ThreadRef, ThreadState};
pub(crate) mod treesit;
mod variables;
use bootstrap::*;
pub(crate) use core::NativeForm;
pub(crate) use core::is_special_form_name;
mod ert;

// lread.c's complete GNU 30.2 DEFVAR_LISP/DEFVAR_BOOL contract.  C-defined
// Lisp variables are special: a `let' binding in a lexical caller must remain
// visible to separately defined functions.  Package upgrades depend on this
// for `load-path', and readers/loaders use the same contract for the rest of
// this group, so keep the source manifest together instead of adding isolated
// compatibility exceptions as tests happen to exercise them.
/// lread.c and keyboard.c clear declared_special after their DEFVAR_LISPs
/// of `values' and `top-level', and fns.c unmarks `features' with
/// Fmake_var_non_special: all stay forwarded C variables, but a lexical
/// `let' of any binds lexically.
pub(crate) const GNU_NON_SPECIAL_C_VARIABLES: [&str; 3] = ["values", "top-level", "features"];

/// The value cells syms_of_coding, syms_of_fns, syms_of_keyboard and
/// syms_of_minibuf make with Fset and nothing preloaded declares special
/// (coding.c's `coding-category-*' symbols are made the same way).
pub(crate) const GNU_C_FSET_VARIABLES: [&str; 5] = [
    "coding-system-history",
    "yes-or-no-p-history",
    "echo-area-clear-hook",
    "custom-variable-history",
    "buffer-name-history",
];

/// The startup globals GNU's -Q session leaves non-special: the C
/// variables above, the C Fset cells, and vc-hooks.el's `vc-mode', which it
/// makes buffer-local when set without a `defvar'.
pub(crate) fn gnu_non_special_startup_globals() -> impl Iterator<Item = &'static str> {
    GNU_NON_SPECIAL_C_VARIABLES
        .into_iter()
        .chain(GNU_C_FSET_VARIABLES)
        .chain(coding::CODING_CATEGORY_NAMES)
        .chain(["vc-mode"])
}

const GNU_LREAD_SPECIAL_VARIABLES: &[&str] = &[
    "obarray",
    "standard-input",
    "read-circle",
    "load-path",
    "load-suffixes",
    "module-file-suffix",
    "dynamic-library-suffixes",
    "load-file-rep-suffixes",
    "load-in-progress",
    "after-load-alist",
    "load-history",
    "load-file-name",
    "load-true-file-name",
    "user-init-file",
    "current-load-list",
    "load-read-function",
    "load-source-file-function",
    "load-force-doc-strings",
    "load-convert-to-unibyte",
    "source-directory",
    "preloaded-file-list",
    "byte-boolean-vars",
    "load-dangerous-libraries",
    "force-load-messages",
    "bytecomp-version-regexp",
    "lexical-binding",
    "eval-buffer-list",
    "lread--unescaped-character-literals",
    "load-prefer-newer",
    "load-no-native",
    "read-symbol-shorthands",
    "macroexp--dynvars",
];

// emacs.c's locale controls are native DEFVAR_LISP cells.  Startup's real
// `set-locale-environment' policy reads and dynamically binds them before
// most dumped libraries run, so they must exist independently of whichever
// Lisp package first happens to exercise locale setup.
const GNU_EMACS_LOCALE_SPECIAL_VARIABLES: &[&str] =
    &["system-messages-locale", "system-time-locale"];

const GNU_TREESIT_SPECIAL_VARIABLES: &[&str] =
    &["treesit-extra-load-path", "treesit-load-name-override-list"];

/// The startup globals the syms_of_* functions bind before the others:
/// the C variables' and the dumped Lisp variables' first values.
fn startup_global_bindings() -> Vec<(String, Value)> {
    vec![
        // GNU frame.c defines this native variable before frame.el
        // and any dumped/preloaded Lisp run.
        ("default-frame-alist".into(), Value::Nil),
        (
            "command-line-args".into(),
            primitives::command_line_args_value(),
        ),
        // emacs.c set_initial_environment builds BOTH lists once
        // from environ at startup; process-environment is an
        // ordinary Lisp list afterwards, so a let-binding plus
        // setenv-internal's delq splice one shared cons chain
        // exactly as GNU's do.  (A fresh list synthesized on every
        // lookup broke that sharing: python-tests' unset-inside-let
        // reverted on unwind where GNU's stays spliced out.)
        ("initial-environment".into(), initial_environment_list()),
        ("process-environment".into(), initial_environment_list()),
        ("cpp-font-lock-keywords".into(), Value::Nil),
        ("current-load-list".into(), Value::Nil),
        ("load-history".into(), Value::Nil),
        // doc.c publishes the object-file inventory used to map
        // native definitions back to their C sources.  The concrete
        // value is populated from the standard DOC file during the
        // reconstructed dump/startup phase.
        ("build-files".into(), Value::Nil),
        // xdisp.c publishes the complete overlay-arrow value-cell
        // cluster before loadup.el begins.  simple.el extends the
        // variable list while it is preloaded, so the list and its
        // member variables must share this native startup owner.
        ("overlay-arrow-position".into(), Value::Nil),
        ("overlay-arrow-string".into(), Value::String("=>".into())),
        (
            "overlay-arrow-variable-list".into(),
            Value::list([Value::symbol("overlay-arrow-position")]),
        ),
        ("defining-kbd-macro".into(), Value::Nil),
        ("delay-mode-hooks".into(), Value::Nil),
        ("delayed-after-hook-functions".into(), Value::Nil),
        ("delayed-mode-hooks".into(), Value::Nil),
        ("executing-kbd-macro".into(), Value::Nil),
        ("executing-kbd-macro-index".into(), Value::Integer(0)),
        ("exec-path".into(), Value::Nil),
        ("kbd-macro-termination-hook".into(), Value::Nil),
        ("last-kbd-macro".into(), Value::Nil),
        ("file-name-handler-alist".into(), Value::Nil),
        // fileio.c owns this DEFVAR_LISP cell.  The native
        // `insert-file-contents' tail reads it after either the host
        // reader or a file-name handler returns, so a lexical
        // caller's `let' must remain dynamically visible there.
        ("after-insert-file-functions".into(), Value::Nil),
        // File-less embeddings need a compact mode-selection
        // fallback.  Keep it as removable provisional state so GNU
        // files.el can replace it atomically during batch startup.
        ("inhibit-file-name-handlers".into(), Value::Nil),
        ("inhibit-file-name-operation".into(), Value::Nil),
        ("inhibit-read-only".into(), Value::Nil),
        ("kill-emacs-hook".into(), Value::Nil),
        ("delete-terminal-functions".into(), Value::Nil),
        ("null-device".into(), Value::String("/dev/null".into())),
        // coding.c syms_of_coding leaves this nil; mule-cmds.el's
        // `set-default-coding-systems' fills it in at startup.
        ("default-process-coding-system".into(), Value::Nil),
        ("process-coding-system-alist".into(), Value::Nil),
        ("network-coding-system-alist".into(), Value::Nil),
        ("delete-exited-processes".into(), Value::T),
        ("fast-read-process-output".into(), Value::T),
        ("internal--daemon-sockname".into(), Value::Nil),
        (
            "interrupt-process-functions".into(),
            Value::list([Value::symbol("internal-default-interrupt-process")]),
        ),
        ("process-adaptive-read-buffering".into(), Value::T),
        ("process-connection-type".into(), Value::T),
        ("process-error-pause-time".into(), Value::Integer(1)),
        ("inherit-process-coding-system".into(), Value::Nil),
        ("process-prioritize-lower-fds".into(), Value::Nil),
        ("read-process-output-max".into(), Value::Integer(65_536)),
        ("selection-converter-alist".into(), Value::Nil),
        (
            "signal-process-functions".into(),
            Value::list([Value::symbol("internal-default-signal-process")]),
        ),
        ("system-uses-terminfo".into(), Value::T),
        ("lread--unescaped-character-literals".into(), Value::Nil),
        (
            "standard-output".into(),
            Value::Symbol("external-debugging-output".into()),
        ),
        (
            "code-conversion-map-vector".into(),
            Value::vector(std::iter::repeat_n(Value::Nil, 16)),
        ),
        ("translation-hash-table-vector".into(), Value::Nil),
        ("font-ccl-encoder-alist".into(), Value::Nil),
        ("charset-revision-table".into(), Value::Nil),
        ("enable-character-translation".into(), Value::T),
        ("last-code-conversion-error".into(), Value::Nil),
        (
            "latin-extra-code-table".into(),
            Value::vector(std::iter::repeat_n(Value::Nil, 256)),
        ),
        ("select-safe-coding-system-function".into(), Value::Nil),
        ("standard-translation-table-for-decode".into(), Value::Nil),
        ("standard-translation-table-for-encode".into(), Value::Nil),
        ("translation-table-for-input".into(), Value::Nil),
    ]
}

/// The variables C makes special at startup beside its DEFVARs (their
/// `declared_special' bits), in declaration order.
const INITIAL_SPECIAL_VARIABLES: &[&str] = &[
    "case-fold-search",
    "executing-kbd-macro",
    "executing-kbd-macro-index",
    "defining-kbd-macro",
    "kbd-macro-termination-hook",
    "last-kbd-macro",
    "track-mouse",
    "last-input-event",
    "last-command-event",
    "last-event-frame",
    "last-nonmenu-event",
    "prefix-arg",
    "last-prefix-arg",
    "current-prefix-arg",
    "signal-hook-function",
    "command-error-function",
    "gensym-counter",
    "minor-mode-overriding-map-alist",
    "overriding-terminal-local-map",
    "overriding-local-map",
    "standard-input",
    "debug-on-error",
    "debug-on-quit",
    "inhibit-redisplay",
    "inhibit-quit",
    "quit-flag",
    "unread-command-events",
    "coding-system-alist",
    "char-code-property-alist",
    "load-read-function",
    "command-line-args",
    "current-load-list",
    "load-history",
    "default-frame-alist",
    "delay-mode-hooks",
    "delayed-after-hook-functions",
    "delayed-mode-hooks",
    "display-hourglass",
    "exec-path",
    "file-name-handler-alist",
    "gc-cons-threshold",
    "inhibit-read-only",
    "inhibit-file-name-handlers",
    "inhibit-file-name-operation",
    "indent-tabs-mode",
    "initial-window-system",
    "last-coding-system-used",
    "coding-system-for-read",
    "coding-system-for-write",
    "file-coding-system-alist",
    "process-coding-system-alist",
    "network-coding-system-alist",
    "line-spacing",
    "left-margin",
    "last-command",
    "load-force-doc-strings",
    "load-read-function",
    "null-device",
    "overwrite-mode",
    "default-process-coding-system",
    "delete-exited-processes",
    "fast-read-process-output",
    "internal--daemon-sockname",
    "interrupt-process-functions",
    "process-adaptive-read-buffering",
    "process-connection-type",
    "process-error-pause-time",
    "inherit-process-coding-system",
    "process-environment",
    "process-prioritize-lower-fds",
    "read-process-output-max",
    "selection-converter-alist",
    "signal-process-functions",
    "window-system",
    "scroll-preserve-screen-position",
    "scroll-up-aggressively",
    "standard-output",
    "vertical-scroll-bar",
    "vc-directory-exclusion-list",
];

// image.c's native image variables exist before image.el or shr.el load and
// retain dynamic binding semantics under lexical binding.  Keep the complete
// feature-independent group together; `imagemagick-render-type' is omitted
// because GNU only defines it when built with ImageMagick support.
fn gnu_image_special_variables() -> [(&'static str, Value); 6] {
    [
        // syms_of_image conses each type on as it registers it: pbm, xbm,
        // xpm, jpeg, tiff, gif, png, webp, then svg.
        (
            "image-types",
            Value::list([
                Value::Symbol(cached_symbol!("svg").symbol()),
                Value::Symbol(cached_symbol!("webp").symbol()),
                Value::Symbol(cached_symbol!("png").symbol()),
                Value::Symbol(cached_symbol!("gif").symbol()),
                Value::Symbol(cached_symbol!("tiff").symbol()),
                Value::Symbol(cached_symbol!("jpeg").symbol()),
                Value::Symbol(cached_symbol!("xpm").symbol()),
                Value::Symbol(cached_symbol!("xbm").symbol()),
                Value::Symbol(cached_symbol!("pbm").symbol()),
            ]),
        ),
        ("max-image-size", Value::float(10.0)),
        ("cross-disabled-images", Value::Nil),
        (
            "x-bitmap-file-path",
            Value::list([Value::String(".".into())]),
        ),
        ("image-cache-eviction-delay", Value::Integer(300)),
        ("image-scaling-factor", Value::symbol("auto")),
    ]
}

// buffer.c and insdel.c publish the change-hook controls as native DEFVARs.
// They are process-wide value cells (modes may make the hook variables local),
// and lexical `let' must still bind them dynamically across helper calls.
const GNU_CHANGE_HOOK_SPECIAL_VARIABLES: &[&str] = &[
    "before-change-functions",
    "after-change-functions",
    "first-change-hook",
    "combine-after-change-calls",
    "inhibit-modification-hooks",
];

#[derive(Clone, Copy)]
struct StartupFeature {
    name: &'static str,
    subfeatures: Option<fn() -> Value>,
}

impl StartupFeature {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            subfeatures: None,
        }
    }

    const fn with_subfeatures(mut self, subfeatures: fn() -> Value) -> Self {
        self.subfeatures = Some(subfeatures);
        self
    }
}

fn make_network_process_subfeatures() -> Value {
    let pair = |key: &str, value: Value| Value::list([Value::Symbol(key.into()), value]);
    Value::list([
        Value::Symbol(":reuseaddr".into()),
        Value::Symbol(":priority".into()),
        Value::Symbol(":oobinline".into()),
        Value::Symbol(":linger".into()),
        Value::Symbol(":keepalive".into()),
        Value::Symbol(":dontroute".into()),
        Value::Symbol(":broadcast".into()),
        Value::Symbol(":bindtodevice".into()),
        pair(":server", Value::T),
        pair(":service", Value::T),
        pair(":family", Value::Symbol("ipv6".into())),
        pair(":family", Value::Symbol("ipv4".into())),
        pair(":family", Value::Symbol("local".into())),
        pair(":type", Value::Symbol("seqpacket".into())),
        pair(":type", Value::Symbol("datagram".into())),
        pair(":nowait", Value::T),
    ])
}

// One manifest owns startup feature membership and capability metadata.
// A feature with subfeatures must not require its name to be repeated in a
// separate property-registration block.  These are the features the C code
// provides before any Lisp runs, as `features' lists them: fns.c starts the
// list as (emacs) and each later Fprovide conses onto it, so the newest
// comes first.  bindings.el provides `base64', `md5', `sha1', `overlay'
// and `text-properties' when loadup loads it.
const STARTUP_FEATURES: &[StartupFeature] = &[
    // thread.c:syms_of_threads.
    StartupFeature::new("threads"),
    #[cfg(target_os = "macos")]
    StartupFeature::new("kqueue"),
    #[cfg(target_os = "linux")]
    StartupFeature::new("inotify"),
    StartupFeature::new("lcms2"),
    // terminal.c:syms_of_terminal, in every build.
    StartupFeature::new("multi-tty"),
    StartupFeature::new("make-network-process").with_subfeatures(make_network_process_subfeatures),
    // GNU provides this when its comp.c backend is built, independently of
    // whether libgccjit can be opened at runtime.  This build contains the
    // corresponding Rust backend; `native-comp-available-p' performs the
    // separate dynamic-library availability check.
    StartupFeature::new("native-compile"),
    StartupFeature::new("emacs"),
];

#[derive(Clone, Copy)]
enum StaticStartupValue {
    T,
    Integer(i64),
}

impl StaticStartupValue {
    fn value(self) -> Value {
        match self {
            Self::T => Value::T,
            Self::Integer(value) => Value::Integer(value),
        }
    }
}

#[derive(Clone, Copy)]
struct NativeGlobalVariable {
    name: &'static str,
    default: StaticStartupValue,
}

// xdisp.c owns these value cells and their startup defaults.  GNU Elisp
// consumers such as simple.el and ert.el use them, but do not own or recreate
// them.  Keep each native name, value, and special declaration in one entry.
const GNU_XDISP_GLOBAL_VARIABLES: &[NativeGlobalVariable] = &[
    NativeGlobalVariable {
        name: "auto-hscroll-mode",
        default: StaticStartupValue::T,
    },
    NativeGlobalVariable {
        name: "hscroll-margin",
        default: StaticStartupValue::Integer(5),
    },
    NativeGlobalVariable {
        name: "hscroll-step",
        default: StaticStartupValue::Integer(0),
    },
    NativeGlobalVariable {
        name: "scroll-minibuffer-conservatively",
        default: StaticStartupValue::T,
    },
    NativeGlobalVariable {
        name: "truncate-partial-width-windows",
        default: StaticStartupValue::Integer(50),
    },
    NativeGlobalVariable {
        name: "message-log-max",
        default: StaticStartupValue::Integer(1000),
    },
];

// buffer.c's complete GNU 30.2 DEFVAR_PER_BUFFER contract.  These variables
// are both special under lexical binding and automatically local to the
// current buffer when assigned.  Keeping the manifest together prevents a
// newly exercised preloaded variable from accidentally behaving like an
// ordinary Emaxx global (the fill-column/string-fill regression did exactly
// that after lexical closure boundaries became correct).
#[derive(Clone, Copy)]
struct NativePerBufferVariable {
    name: &'static str,
    always_local: bool,
    permanent: bool,
}

impl NativePerBufferVariable {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            always_local: false,
            permanent: false,
        }
    }

    const fn always_local(mut self) -> Self {
        self.always_local = true;
        self
    }

    const fn permanent(mut self) -> Self {
        self.permanent = true;
        self
    }
}

// This is also the single source for buffer.c's always-local slots (those
// absent from buffer_local_flags), buffer_permanent_local_flags, and the
// permanent-local properties that dumped bindings.el adds to native slots.
// Encoding those properties on the owning entry makes it impossible to add a
// name to one registry while forgetting its matching entry in another.
const GNU_NATIVE_PER_BUFFER_VARIABLES: &[NativePerBufferVariable] = &[
    NativePerBufferVariable::new("abbrev-mode"),
    NativePerBufferVariable::new("auto-fill-function"),
    NativePerBufferVariable::new("bidi-display-reordering"),
    NativePerBufferVariable::new("bidi-paragraph-direction"),
    NativePerBufferVariable::new("bidi-paragraph-separate-re"),
    NativePerBufferVariable::new("bidi-paragraph-start-re"),
    NativePerBufferVariable::new("buffer-auto-save-file-format")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-auto-save-file-name")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-backed-up")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-display-count")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-display-table"),
    NativePerBufferVariable::new("buffer-display-time")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-file-coding-system").permanent(),
    NativePerBufferVariable::new("buffer-file-format")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-file-name")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-file-truename")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-invisibility-spec").always_local(),
    NativePerBufferVariable::new("buffer-read-only")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-saved-size")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("buffer-undo-list")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("cache-long-scans"),
    NativePerBufferVariable::new("ctl-arrow"),
    NativePerBufferVariable::new("cursor-in-non-selected-windows"),
    NativePerBufferVariable::new("cursor-type"),
    NativePerBufferVariable::new("default-directory")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("enable-multibyte-characters")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("fill-column"),
    NativePerBufferVariable::new("fringe-cursor-alist"),
    NativePerBufferVariable::new("fringe-indicator-alist"),
    NativePerBufferVariable::new("fringes-outside-margins"),
    NativePerBufferVariable::new("header-line-format"),
    NativePerBufferVariable::new("horizontal-scroll-bar"),
    NativePerBufferVariable::new("indicate-buffer-boundaries"),
    NativePerBufferVariable::new("indicate-empty-lines"),
    NativePerBufferVariable::new("left-fringe-width"),
    NativePerBufferVariable::new("left-margin"),
    NativePerBufferVariable::new("left-margin-width"),
    NativePerBufferVariable::new("line-spacing"),
    NativePerBufferVariable::new("local-abbrev-table"),
    NativePerBufferVariable::new("local-minor-modes").always_local(),
    NativePerBufferVariable::new("major-mode").always_local(),
    NativePerBufferVariable::new("mark-active")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("mode-line-format"),
    NativePerBufferVariable::new("mode-name").always_local(),
    NativePerBufferVariable::new("overwrite-mode"),
    NativePerBufferVariable::new("point-before-scroll")
        .always_local()
        .permanent(),
    NativePerBufferVariable::new("right-fringe-width"),
    NativePerBufferVariable::new("right-margin-width"),
    NativePerBufferVariable::new("scroll-bar-height"),
    NativePerBufferVariable::new("scroll-bar-width"),
    NativePerBufferVariable::new("scroll-down-aggressively"),
    NativePerBufferVariable::new("scroll-up-aggressively"),
    NativePerBufferVariable::new("selective-display"),
    NativePerBufferVariable::new("selective-display-ellipses"),
    NativePerBufferVariable::new("tab-line-format"),
    NativePerBufferVariable::new("tab-width"),
    NativePerBufferVariable::new("text-conversion-style"),
    NativePerBufferVariable::new("truncate-lines").permanent(),
    NativePerBufferVariable::new("vertical-scroll-bar"),
    NativePerBufferVariable::new("word-wrap"),
];

/// The DEFVAR_PER_BUFFER slots but `buffer-undo-list', in the order
/// buffer.c:Fbuffer_local_variables lists them: FOR_EACH_PER_BUFFER_OBJECT_AT
/// walks struct buffer's fields and conses each local one onto the front,
/// so the last field comes first.
pub(crate) const BUFFER_LOCAL_VARIABLES_ORDER: &[&str] = &[
    "cursor-in-non-selected-windows",
    "text-conversion-style",
    "line-spacing",
    "cursor-type",
    "scroll-down-aggressively",
    "scroll-up-aggressively",
    "buffer-display-time",
    "fringe-cursor-alist",
    "fringe-indicator-alist",
    "indicate-buffer-boundaries",
    "indicate-empty-lines",
    "horizontal-scroll-bar",
    "vertical-scroll-bar",
    "scroll-bar-height",
    "scroll-bar-width",
    "fringes-outside-margins",
    "right-fringe-width",
    "left-fringe-width",
    "right-margin-width",
    "left-margin-width",
    "buffer-display-count",
    "buffer-invisibility-spec",
    "buffer-file-truename",
    "point-before-scroll",
    "cache-long-scans",
    "buffer-auto-save-file-format",
    "buffer-file-format",
    "buffer-file-coding-system",
    "enable-multibyte-characters",
    "mark-active",
    "buffer-display-table",
    "abbrev-mode",
    "overwrite-mode",
    "selective-display-ellipses",
    "selective-display",
    "bidi-paragraph-start-re",
    "bidi-paragraph-separate-re",
    "bidi-paragraph-direction",
    "bidi-display-reordering",
    "ctl-arrow",
    "word-wrap",
    "truncate-lines",
    "auto-fill-function",
    "left-margin",
    "fill-column",
    "tab-width",
    "local-abbrev-table",
    "tab-line-format",
    "header-line-format",
    "mode-line-format",
    "mode-name",
    "local-minor-modes",
    "major-mode",
    "buffer-read-only",
    "buffer-auto-save-file-name",
    "buffer-saved-size",
    "buffer-backed-up",
    "default-directory",
    "buffer-file-name",
];

/// A DEFVAR_PER_BUFFER slot (BUFFER_OBJFWD) as buffer.c treats it:
/// whether its buffer_local_flags index is -1 (always local) and whether
/// buffer_permanent_local_flags keeps it (an indexed slot only).
#[derive(Clone, Copy)]
pub(crate) struct PerBufferSlot {
    pub(crate) always_local: bool,
    pub(crate) permanent: bool,
}

/// SYMBOL's DEFVAR_PER_BUFFER slot, read from the symbol: its
/// buffer_local_flags index is -1 when it is always local, and
/// buffer_permanent_local_flags marks two indexed slots permanent.
pub(crate) fn native_per_buffer_slot(symbol: &SymbolName) -> Option<PerBufferSlot> {
    if !symbol.cell().is_native_buffer_slot() {
        return None;
    }
    let always_local = symbol.cell().flags.get() & symbol_cell_flags::ALWAYS_LOCAL != 0;
    let permanent = cached_symbol!("buffer-file-coding-system").with(|key| key == symbol)
        || cached_symbol!("truncate-lines").with(|key| key == symbol);
    Some(PerBufferSlot {
        always_local,
        permanent,
    })
}

fn builtin_error_symbol_properties() -> Vec<(String, Vec<(String, Value)>)> {
    let definitions: &[(&str, &[&str], &str)] = &[
        ("error", &["error"], "error"),
        ("quit", &["quit"], "Quit"),
        ("minibuffer-quit", &["minibuffer-quit", "quit"], "Quit"),
        ("user-error", &["user-error", "error"], ""),
        (
            "wrong-length-argument",
            &["wrong-length-argument", "error"],
            "Wrong length argument",
        ),
        (
            "wrong-type-argument",
            &["wrong-type-argument", "error"],
            "Wrong type argument",
        ),
        (
            "type-mismatch",
            &["type-mismatch", "error"],
            "Types do not match",
        ),
        (
            "args-out-of-range",
            &["args-out-of-range", "error"],
            "Args out of range",
        ),
        (
            "void-function",
            &["void-function", "error"],
            "Symbol's function definition is void",
        ),
        (
            "cyclic-function-indirection",
            &["cyclic-function-indirection", "error"],
            "Symbol's chain of function indirections contains a loop",
        ),
        (
            "cyclic-variable-indirection",
            &["cyclic-variable-indirection", "error"],
            "Symbol's chain of variable indirections contains a loop",
        ),
        (
            "circular-list",
            &["circular-list", "error"],
            "List contains a loop",
        ),
        (
            "void-variable",
            &["void-variable", "error"],
            "Symbol's value as variable is void",
        ),
        (
            "setting-constant",
            &["setting-constant", "error"],
            "Attempt to set a constant symbol",
        ),
        (
            "trapping-constant",
            &["trapping-constant", "error"],
            "Attempt to trap writes to a constant symbol",
        ),
        (
            "invalid-read-syntax",
            &["invalid-read-syntax", "error"],
            "Invalid read syntax",
        ),
        (
            "invalid-function",
            &["invalid-function", "error"],
            "Invalid function",
        ),
        (
            "wrong-number-of-arguments",
            &["wrong-number-of-arguments", "error"],
            "Wrong number of arguments",
        ),
        ("no-catch", &["no-catch", "error"], "No catch for tag"),
        (
            "end-of-file",
            &["end-of-file", "error"],
            "End of file during parsing",
        ),
        ("arith-error", &["arith-error", "error"], "Arithmetic error"),
        (
            "beginning-of-buffer",
            &["beginning-of-buffer", "error"],
            "Beginning of buffer",
        ),
        (
            "end-of-buffer",
            &["end-of-buffer", "error"],
            "End of buffer",
        ),
        (
            "buffer-read-only",
            &["buffer-read-only", "error"],
            "Buffer is read-only",
        ),
        (
            "text-read-only",
            &["text-read-only", "buffer-read-only", "error"],
            "Text is read-only",
        ),
        (
            "protected-field",
            &["protected-field", "error"],
            "Attempt to modify a protected field",
        ),
        (
            "inhibited-interaction",
            &["inhibited-interaction", "error"],
            "User interaction while inhibited",
        ),
        (
            "domain-error",
            &["domain-error", "arith-error", "error"],
            "Arithmetic domain error",
        ),
        (
            "range-error",
            &["range-error", "arith-error", "error"],
            "Arithmetic range error",
        ),
        (
            "singularity-error",
            &["singularity-error", "domain-error", "arith-error", "error"],
            "Arithmetic singularity error",
        ),
        (
            "overflow-error",
            &["overflow-error", "range-error", "arith-error", "error"],
            "Arithmetic overflow error",
        ),
        (
            "underflow-error",
            &["underflow-error", "range-error", "arith-error", "error"],
            "Arithmetic underflow error",
        ),
        (
            "recursion-error",
            &["recursion-error", "error"],
            "Excessive recursive calling error",
        ),
        (
            "excessive-lisp-nesting",
            &["excessive-lisp-nesting", "recursion-error", "error"],
            "Lisp nesting exceeds `max-lisp-eval-depth'",
        ),
        (
            "excessive-variable-binding",
            &["excessive-variable-binding", "recursion-error", "error"],
            "Variable binding depth exceeds max-specpdl-size",
        ),
        ("file-error", &["file-error", "error"], "File error"),
        (
            "file-already-exists",
            &["file-already-exists", "file-error", "error"],
            "File already exists",
        ),
        (
            "file-date-error",
            &["file-date-error", "file-error", "error"],
            "Cannot set file date",
        ),
        (
            "file-missing",
            &["file-missing", "file-error", "error"],
            "File is missing",
        ),
        (
            "permission-denied",
            &["permission-denied", "file-error", "error"],
            "Cannot access file or directory",
        ),
        (
            "file-notify-error",
            &["file-notify-error", "file-error", "error"],
            "File notification error",
        ),
        (
            "remote-file-error",
            &["remote-file-error", "file-error", "error"],
            "Remote file error",
        ),
        (
            "search-failed",
            &["search-failed", "error"],
            "Search failed",
        ),
        (
            "user-search-failed",
            &["user-search-failed", "user-error", "search-failed", "error"],
            "Search failed",
        ),
        (
            "invalid-regexp",
            &["invalid-regexp", "error"],
            "Invalid regexp",
        ),
        (
            "coding-system-error",
            &["coding-system-error", "error"],
            "Invalid coding system",
        ),
        ("scan-error", &["scan-error", "error"], "Scan error"),
        (
            "module-load-failed",
            &["module-load-failed", "error"],
            "Module load failed",
        ),
        (
            "module-open-failed",
            &["module-open-failed", "module-load-failed", "error"],
            "Module could not be opened",
        ),
        (
            "module-not-gpl-compatible",
            &["module-not-gpl-compatible", "module-load-failed", "error"],
            "Module is not GPL compatible",
        ),
        (
            "missing-module-init-function",
            &[
                "missing-module-init-function",
                "module-load-failed",
                "error",
            ],
            "Module does not export an initialization function",
        ),
        (
            "module-init-failed",
            &["module-init-failed", "module-load-failed", "error"],
            "Module initialization failed",
        ),
        (
            "invalid-arity",
            &["invalid-arity", "error"],
            "Invalid function arity",
        ),
        // sqlite.c defines these condition hierarchies even when a caller
        // never loads sqlite.el.  Generic condition consumers such as ERT's
        // `should-error' inspect the symbol properties after the native
        // primitive signals.
        ("sqlite-error", &["sqlite-error", "error"], "Database error"),
        (
            "sqlite-locked-error",
            &["sqlite-locked-error", "sqlite-error", "error"],
            "Database locked",
        ),
        // json.c installs these native condition symbols independently of
        // json.el.  Parsers signal the leaf condition and generic consumers
        // such as `condition-case' and ERT match through this hierarchy.
        ("json-error", &["json-error", "error"], "generic JSON error"),
        (
            "json-out-of-memory",
            &["json-out-of-memory", "json-error", "error"],
            "not enough memory for creating JSON object",
        ),
        (
            "json-parse-error",
            &["json-parse-error", "json-error", "error"],
            "could not parse JSON stream",
        ),
        (
            "json-end-of-file",
            &[
                "json-end-of-file",
                "json-parse-error",
                "json-error",
                "error",
            ],
            "end of JSON stream",
        ),
        (
            "json-trailing-content",
            &[
                "json-trailing-content",
                "json-parse-error",
                "json-error",
                "error",
            ],
            "trailing content after JSON stream",
        ),
        (
            "json-object-too-deep",
            &["json-object-too-deep", "json-error", "error"],
            "object cyclic or Lisp evaluation too deep",
        ),
        (
            "json-utf8-decode-error",
            &["json-utf8-decode-error", "json-error", "error"],
            "invalid utf-8 encoding",
        ),
        (
            "json-invalid-surrogate-error",
            &["json-invalid-surrogate-error", "json-error", "error"],
            "invalid surrogate pair",
        ),
        (
            "json-number-out-of-range-error",
            &["json-number-out-of-range-error", "json-error", "error"],
            "number out of range",
        ),
        (
            "json-escape-sequence-error",
            &[
                "json-escape-sequence-error",
                "json-parse-error",
                "json-error",
                "error",
            ],
            "invalid escape sequence",
        ),
        // comp.c registers the native compiler and loader condition tree in
        // C, independently of comp.el.  Keep that ownership here: these are
        // the exact `error-conditions' and `error-message' values installed
        // by syms_of_comp.
        (
            "native-compiler-error",
            &["native-compiler-error", "error"],
            "Native compiler error",
        ),
        (
            "native-ice",
            &["native-ice", "native-compiler-error", "error"],
            "Internal native compiler error",
        ),
        (
            "native-lisp-load-failed",
            &["native-lisp-load-failed", "error"],
            "Native elisp load failed",
        ),
        (
            "native-lisp-wrong-reloc",
            &[
                "native-lisp-wrong-reloc",
                "native-lisp-load-failed",
                "error",
            ],
            "Primitive redefined or wrong relocation",
        ),
        (
            "wrong-register-subr-call",
            &[
                "wrong-register-subr-call",
                "native-lisp-load-failed",
                "error",
            ],
            "comp--register-subr can only be called during native lisp load phase.",
        ),
        (
            "native-lisp-file-inconsistent",
            &[
                "native-lisp-file-inconsistent",
                "native-lisp-load-failed",
                "error",
            ],
            "eln file inconsistent with current runtime configuration, please recompile",
        ),
        (
            "comp-sanitizer-error",
            &["comp-sanitizer-error", "error"],
            "Native code sanitizer runtime error",
        ),
        // treesit.c likewise owns these condition registrations.
        (
            "treesit-buffer-too-large",
            &["treesit-buffer-too-large", "treesit-error", "error"],
            "Buffer too large (> 4GiB)",
        ),
        (
            "treesit-error",
            &["treesit-error", "error"],
            "Generic tree-sitter error",
        ),
        (
            "treesit-invalid-predicate",
            &["treesit-invalid-predicate", "treesit-error", "error"],
            "Invalid predicate, see `treesit-thing-settings' for valid forms for a predicate",
        ),
        (
            "treesit-load-language-error",
            &["treesit-load-language-error", "treesit-error", "error"],
            "Cannot load language definition",
        ),
        (
            "treesit-node-buffer-killed",
            &["treesit-node-buffer-killed", "treesit-error", "error"],
            "The buffer associated with this node is killed",
        ),
        (
            "treesit-node-outdated",
            &["treesit-node-outdated", "treesit-error", "error"],
            "This node is outdated, please retrieve a new one",
        ),
        (
            "treesit-parse-error",
            &["treesit-parse-error", "treesit-error", "error"],
            "Parse failed",
        ),
        (
            "treesit-parser-deleted",
            &["treesit-parser-deleted", "treesit-error", "error"],
            "This parser is deleted and cannot be used",
        ),
        (
            "treesit-query-error",
            &["treesit-query-error", "treesit-error", "error"],
            "Query pattern is malformed",
        ),
        (
            "treesit-range-invalid",
            &["treesit-range-invalid", "treesit-error", "error"],
            "RANGES are invalid: they have to be ordered and should not overlap",
        ),
    ];

    definitions
        .iter()
        .map(|(name, conditions, message)| {
            (
                (*name).to_string(),
                vec![
                    (
                        "error-conditions".to_string(),
                        Value::list(
                            conditions
                                .iter()
                                .map(|condition| Value::Symbol((*condition).to_string().into())),
                        ),
                    ),
                    (
                        "error-message".to_string(),
                        Value::String((*message).to_string().into()),
                    ),
                ],
            )
        })
        .collect()
}

fn builtin_symbol_properties() -> Vec<(String, Value)> {
    // byte-run.el, subr.el and lisp-mode.el put the definition forms'
    // `doc-string-elt' and Edebug specs as they are loaded.
    let mut properties: Vec<(String, Vec<(String, Value)>)> = builtin_error_symbol_properties();
    // buffer.c:syms_of_buffer's Fput calls: plain plist entries.
    properties.push((
        "vertical-scroll-bar".to_string(),
        vec![(
            "choice".to_string(),
            Value::list([
                Value::Nil,
                Value::T,
                Value::symbol("left"),
                Value::symbol("right"),
            ]),
        )],
    ));
    properties.push((
        "fraction".to_string(),
        vec![(
            "range".to_string(),
            Value::cons(Value::float(0.0), Value::float(1.0)),
        )],
    ));
    properties.push((
        "overwrite-mode".to_string(),
        vec![(
            "choice".to_string(),
            Value::list([
                Value::Nil,
                Value::symbol("overwrite-mode-textual"),
                Value::symbol("overwrite-mode-binary"),
            ]),
        )],
    ));
    properties.extend(
        [
            ("gnutls-e-interrupted", -52),
            ("gnutls-e-again", -28),
            ("gnutls-e-invalid-session", -10),
            ("gnutls-e-not-ready-for-handshake", -65_500),
        ]
        .into_iter()
        .map(|(symbol, code)| {
            (
                symbol.to_string(),
                vec![("gnutls-code".to_string(), Value::Integer(code))],
            )
        }),
    );
    properties.extend(c_initializer_properties());
    // Each entry is a run of Fput calls: a symbol's properties are put in
    // the order they come, a property put again keeping its place.
    let mut merged: Vec<(String, Vec<(String, Value)>)> = Vec::new();
    for (symbol, puts) in properties {
        let index = match merged.iter().position(|(name, _)| *name == symbol) {
            Some(index) => index,
            None => {
                merged.push((symbol, Vec::new()));
                merged.len() - 1
            }
        };
        let plist = &mut merged[index].1;
        for (property, value) in puts {
            match plist.iter_mut().find(|(name, _)| *name == property) {
                Some(existing) => existing.1 = value,
                None => plist.push((property, value)),
            }
        }
    }
    merged
        .into_iter()
        .map(|(symbol, properties)| {
            let plist = properties
                .into_iter()
                .flat_map(|(property, value)| [Value::Symbol(property.into()), value]);
            (symbol, Value::list(plist))
        })
        .collect()
}

/// The Fput calls of the syms_of_* initializers that give a symbol a
/// property C code reads back.
fn c_initializer_properties() -> Vec<(String, Vec<(String, Value)>)> {
    let mut properties = Vec::new();
    let mut put = |symbol: &str, property: &str, value: Value| {
        properties.push((symbol.to_string(), vec![(property.to_string(), value)]));
    };
    // coding.c: the argument of each I/O operation that
    // find-operation-coding-system looks up.
    for (operation, index) in [
        ("insert-file-contents", 0),
        ("write-region", 2),
        ("call-process", 0),
        ("call-process-region", 2),
        ("start-process", 2),
        ("open-network-stream", 3),
    ] {
        put(operation, "target-idx", Value::Integer(index));
    }
    // buffer.c.
    put("erase-buffer", "disabled", Value::T);
    // window.c: window_scroll's `scroll-preserve-screen-position' test.
    put("scroll-up", "scroll-command", Value::T);
    put("scroll-down", "scroll-command", Value::T);
    // emacs.c.
    put("dynamic-library-alist", "risky-local-variable", Value::T);
    // keyboard.c's head_table: each event head's kind, and the head as its
    // own (unmodified) elements.
    for (head, kind) in [
        ("mouse-movement", "mouse-movement"),
        ("scroll-bar-movement", "mouse-movement"),
        ("switch-frame", "switch-frame"),
        ("focus-in", "focus-in"),
        ("focus-out", "focus-out"),
        ("move-frame", "move-frame"),
        ("delete-frame", "delete-frame"),
        ("iconify-frame", "iconify-frame"),
        ("make-frame-visible", "make-frame-visible"),
        ("select-window", "switch-frame"),
        ("touchscreen-begin", "touchscreen"),
        ("touchscreen-end", "touchscreen"),
    ] {
        put(head, "event-kind", Value::symbol(kind));
        put(
            head,
            "event-symbol-elements",
            Value::list([Value::symbol(head)]),
        );
    }
    properties
}

// keyboard.c keeps these as one kboard-owned input state.  Keeping the same
// ownership boundary here prevents command-key, raw-key, lossage, focus, and
// dribble primitives from drifting into unrelated Lisp-variable shims.
#[derive(Clone, Debug, Default)]
pub(crate) struct KeyboardInputState {
    pub(crate) command_keys: Vec<Value>,
    pub(crate) single_command_start: usize,
    pub(crate) raw_keys: Vec<Value>,
    pub(crate) recent_keys: Vec<Value>,
    pub(crate) dribble_file: Option<PathBuf>,
    pub(crate) internal_last_event_frame: Option<Value>,
    // keyboard.c's num_input_events: every event read_char returned,
    // from the terminal, `unread-command-events' or a keyboard macro.
    pub(crate) num_input_events: u64,
    // read_char's `reread': the event just taken came from
    // `unread-command-events' (not as (t . EVENT)), so it joins
    // this-command-keys only as their first.  The consumer clears it.
    pub(crate) last_event_reread: bool,
    // The kboard's echo_string_ and echo_prompt_ (None for nil) and
    // immediate_echo, and keyboard.c's echoing, ok_to_echo_at_next_pause
    // and echo_kboard (whether they are this kboard).
    pub(crate) echo_string: Option<Value>,
    pub(crate) echo_prompt: Option<Value>,
    pub(crate) immediate_echo: bool,
    pub(crate) echoing: bool,
    pub(crate) ok_to_echo_at_next_pause: bool,
    pub(crate) echo_kboard: bool,
    // minibuf.c's minibuf_save_list, the values each active minibuffer
    // read saved for read_minibuf_unwind to restore: MINIBUF_SAVE_SLOTS
    // per level, the outermost first.
    pub(crate) minibuf_save_list: Vec<Value>,
    // keyboard.c's unread_switch_frame: the switch-frame event
    // read_key_sequence delayed, which read_char returns next.
    pub(crate) unread_switch_frame: Option<Value>,
    // The kboard's kbd_queue, the events read_key_sequence puts back
    // when read_char returns -2, and kbd_queue_has_data, without which
    // read_char does not read them (no one sets it with one kboard).
    pub(crate) kbd_queue: Vec<Value>,
    pub(crate) kbd_queue_has_data: bool,
}

// One active `ert-with-message-capture` scope.  When the capture variable is
// special it stays dynamically bound for the body, so helpers called from the
// body observe every message as soon as it is issued, like the upstream
// `message' advice does.
#[derive(Clone, Debug)]
pub struct MessageCapture {
    pub text: String,
    pub live_var: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ErtTestDefinition {
    pub name: String,
    #[cfg(test)]
    pub body: Value,
    #[cfg(test)]
    pub source_file: Option<String>,
    pub tags: Vec<String>,
    pub expected_result: String,
}

impl ErtTestDefinition {
    fn discovered(&self) -> DiscoveredTest {
        DiscoveredTest {
            name: self.name.clone(),
            tags: self.tags.clone(),
            expected_result: self.expected_result.clone(),
        }
    }
}

/// A transient range produced from the current radix leaves.
#[derive(Clone, Debug)]
pub struct CharTableEntry {
    pub start: u32,
    pub end: u32,
    pub value: Value,
}

pub(crate) fn gnu_hash_grown_capacity(mut capacity: usize, high_water: usize) -> usize {
    while capacity < high_water {
        if capacity == 0 {
            capacity = 6;
            continue;
        }
        let base = capacity.max(6);
        capacity = if base <= 64 {
            base.saturating_mul(4)
        } else {
            base.saturating_mul(2)
        };
        if capacity == usize::MAX {
            break;
        }
    }
    capacity
}

pub(crate) fn gnu_hash_table_storage_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let rounded = capacity.checked_next_power_of_two().unwrap_or(usize::MAX);
    let index_slots = if rounded == capacity {
        rounded.saturating_mul(2)
    } else {
        rounded
    };
    // fns.c: two Lisp_Object array words per entry, one u32 hash, one i32
    // next link, and a power-of-two i32 bucket index.
    capacity
        .saturating_mul(24)
        .saturating_add(index_slots.saturating_mul(4))
}

pub(crate) fn gnu_hash_table_index_slots(capacity: usize) -> usize {
    if capacity == 0 {
        return 1;
    }
    let rounded = capacity.checked_next_power_of_two().unwrap_or(usize::MAX);
    if rounded == capacity {
        rounded.saturating_mul(2)
    } else {
        rounded
    }
}

/// alloc.c queues all doomed objects before marking any finalizer list.
/// The shared allocator can also sweep objects owned by parked interpreters.
/// Keep their doomed objects until their own evaluator can run the callbacks.
fn prepare_finalizers_in_live_states(active: &Interpreter, marked: &mut LispReachability) {
    let active_state = std::ptr::from_ref::<InterpreterState>(active) as usize;
    let states = crate::lisp::alloc::live_states();
    active.queue_doomed_finalizers();
    for &state in &states {
        if state != active_state {
            // SAFETY: the registered state is parked during serialized GC.
            let other = unsafe { Interpreter::registered_gc_view(state, active) };
            other.queue_doomed_finalizers();
        }
    }
    // SAFETY: the list stays intact while tracing; callbacks run after GC.
    for object in unsafe { active.doomed_finalizers.iter() } {
        marked.mark(active, &Value::Finalizer(object));
    }
    for state in states {
        if state != active_state {
            // SAFETY: as above; only Lisp marks are updated in this phase.
            let other = unsafe { Interpreter::registered_gc_view(state, active) };
            let mut other_marked = LispReachability::in_collection();
            other.mark_doomed_finalizers(&mut other_marked);
        }
    }
}

/// Image-template clone semantics (see ProcessState::clone): a pristine
/// template has loaded no grammar, so cloning one is a caller bug.
impl Clone for TreeSitterLanguageState {
    fn clone(&self) -> Self {
        panic!("image-template clone with a loaded tree-sitter language");
    }
}

/// A grammar treesit_load_language loaded, under its language's name.
/// Its library is never unloaded, as dynlib.c's never is: parsers and
/// their trees, which the sweep frees whenever it finds them unreached,
/// read the language's tables.
pub(crate) struct TreeSitterLanguageState {
    pub(crate) symbol: String,
    pub(crate) language: tree_sitter::Language,
}

pub(crate) use coding::{CodingAttrs, CodingSpec};

#[derive(Clone, Debug, PartialEq, Eq)]
enum SpecialBindingScope {
    Global,
    BufferLocal(u64),
}

/// data.c's `enum symbol_redirect' of a variable that is no alias, with
/// SYMBOL_FORWARDED told apart by the slot it forwards to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Redirect {
    /// SYMBOL_PLAINVAL.
    Plain,
    /// SYMBOL_LOCALIZED: made buffer-local in some buffer, or when set.
    Localized,
    /// SYMBOL_FORWARDED to a buffer's slot (BUFFER_OBJFWDP).
    BufferSlot,
    /// SYMBOL_FORWARDED to a keyboard's slot (KBOARD_OBJFWDP).
    KeyboardSlot,
    /// SYMBOL_FORWARDED to a C variable.
    Forwarded,
}

/// eval.c's `union specbinding' let member in four words, as GNU's:
/// the symbol, the value saved, `where' and the kind, with the backtrace
/// depth and the flags beside the kind.
#[derive(Clone, Debug)]
pub(crate) struct SpecialBindingRestore {
    /// The bound symbol, its alias chain resolved; the cells are read
    /// and written by its id on the way out as on the way in.
    name: SymbolName,
    /// The value the binding saved, while `BINDING_HAS_PREVIOUS' says
    /// there was one (a void global binding saves none).
    previous: Value,
    /// The specpdl record's `where': the id of the buffer current when
    /// the binding was made, or for a keyboard's slot its terminal's
    /// (`BINDING_KEYBOARD').
    place: u64,
    /// The number of backtrace frames when the binding was made: it was
    /// made by the frame at this depth, the innermost one then, as the
    /// specpdl entry lies above that frame's record and below the next
    /// one's (`backtrace--locals').
    frame_depth: u32,
    kind: BindingKind,
    flags: u8,
}

/// The kind of a binding's record, eval.c's SPECPDL_LET, SPECPDL_LET_LOCAL
/// and SPECPDL_LET_DEFAULT.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BindingKind {
    Let,
    /// A binding of the buffer's own cell: `place' is the buffer.
    LetLocal,
    /// The symbol was localized (or a buffer's slot) without a cell in
    /// the binding buffer, so the binding wrote the default and the
    /// unbind writes it back through set_default_internal.
    LetDefault,
}

/// `SpecialBindingRestore::previous' holds the value saved.
const BINDING_HAS_PREVIOUS: u8 = 1;
/// The symbol was local when set in the binding buffer, `place'.
const BINDING_LOCAL_IF_SET: u8 = 2;
/// `place' is a keyboard's terminal, the binding of its slot.
const BINDING_KEYBOARD: u8 = 4;
/// `kill-all-local-variables' removed the buffer-local value while the
/// binding of it was active: the binding stops taking part in lookup and
/// assignment, and on unwind GNU restores the old local value only if
/// code made a new local cell meanwhile.
const BINDING_LOCAL_KILLED: u8 = 8;

impl SpecialBindingRestore {
    /// A record of NAME's binding, of the global value when KIND is not
    /// LetLocal, made with the buffer WHERE current at backtrace depth
    /// FRAME_DEPTH, saving PREVIOUS.
    #[inline(always)]
    fn new(
        name: SymbolName,
        kind: BindingKind,
        previous: Option<Value>,
        where_buffer_id: u64,
        frame_depth: usize,
    ) -> Self {
        debug_assert!(u32::try_from(frame_depth).is_ok());
        Self {
            name,
            previous: previous.unwrap_or(Value::Nil),
            place: where_buffer_id,
            frame_depth: frame_depth as u32,
            kind,
            flags: if previous.is_some() {
                BINDING_HAS_PREVIOUS
            } else {
                0
            },
        }
    }

    /// This record, its symbol local when set in its buffer.
    fn local_if_set(mut self, local_if_set: bool) -> Self {
        if local_if_set {
            self.flags |= BINDING_LOCAL_IF_SET;
        }
        self
    }

    /// This record, of a keyboard's slot in TERMINAL's keyboard if some.
    fn keyboard(mut self, terminal: Option<u64>) -> Self {
        if let Some(terminal) = terminal {
            debug_assert_eq!(self.kind, BindingKind::Let);
            self.place = terminal;
            self.flags |= BINDING_KEYBOARD;
        }
        self
    }

    #[inline(always)]
    fn previous(&self) -> Option<Value> {
        (self.flags & BINDING_HAS_PREVIOUS != 0).then_some(self.previous)
    }

    #[inline(always)]
    fn set_previous(&mut self, previous: Option<Value>) {
        match previous {
            Some(value) => {
                self.previous = value;
                self.flags |= BINDING_HAS_PREVIOUS;
            }
            None => {
                self.previous = Value::Nil;
                self.flags &= !BINDING_HAS_PREVIOUS;
            }
        }
    }

    fn take_previous(&mut self) -> Option<Value> {
        let previous = self.previous();
        self.set_previous(None);
        previous
    }

    /// The buffer whose cell a LetLocal record binds, or none for a
    /// binding of the global value.
    #[inline(always)]
    fn scope(&self) -> SpecialBindingScope {
        if self.kind == BindingKind::LetLocal {
            SpecialBindingScope::BufferLocal(self.place)
        } else {
            SpecialBindingScope::Global
        }
    }

    #[inline(always)]
    fn let_default(&self) -> bool {
        self.kind == BindingKind::LetDefault
    }

    /// The buffer current when the binding was made (a keyboard slot's
    /// record, which is never LetDefault, keeps its terminal instead).
    #[inline(always)]
    fn where_buffer_id(&self) -> u64 {
        debug_assert_eq!(self.flags & BINDING_KEYBOARD, 0);
        self.place
    }

    /// The binding buffer, when the symbol was local when set there.
    fn binding_buffer_id(&self) -> Option<u64> {
        (self.flags & BINDING_LOCAL_IF_SET != 0).then_some(self.place)
    }

    #[inline(always)]
    fn keyboard_terminal_id(&self) -> Option<u64> {
        (self.flags & BINDING_KEYBOARD != 0).then_some(self.place)
    }

    #[inline(always)]
    fn local_binding_killed(&self) -> bool {
        self.flags & BINDING_LOCAL_KILLED != 0
    }

    fn kill_local_binding(&mut self) {
        self.flags |= BINDING_LOCAL_KILLED;
    }

    #[inline(always)]
    fn frame_depth(&self) -> usize {
        self.frame_depth as usize
    }
}

/// eval.c's `union specbinding' backtrace member in its four words:
/// function, args, nargs with the debug-on-exit flag, and what else a
/// frame can carry (`detail'), so the frame of a byte-code or primitive
/// call costs what GNU's does.
///
/// record_in_backtrace stores the caller's argument vector by address
/// (`specpdl->bt.args = args`) for the life of the frame, and so does
/// `args': the activation's Lisp values, or a native Ffuncall's machine
/// words (decoded only if Lisp inspects the frame); eval_sub's
/// unevaluated frame (`record_in_backtrace (original_fun, &original_args,
/// UNEVALLED)') holds the address of its caller's copy of the form's cdr,
/// one value, until set_backtrace_args gives it the evaluated arguments
/// or the frame is popped.  A frame that
/// outlives its activation (one retained explicitly, or a copy of an
/// interpreter) holds its arguments in its detail, `args' addressing them
/// there; a frame without a detail owns nothing and leaves as a specpdl
/// entry does, by the length moving back.
///
/// Borrowed frames are private to the scoped backtrace helpers, which remove
/// them on return and panic before the arguments expire. A parked Lisp thread
/// keeps its whole coroutine stack alive, so its frames stay valid too.
#[derive(Debug)]
struct BacktraceFrame {
    /// bt.function: the called function; for eval_sub's unevaluated frame
    /// (nargs UNEVALLED) original_fun, the form's car as it was at the
    /// call.  Written by the push and never again while the frame is on
    /// the backtrace (S-SIGPROF: the one word the profiler reads).
    function: Value,
    /// bt.args: Lisp values, or machine words under FRAME_NATIVE_WORDS;
    /// for an unevaluated frame &original_args, its count 1 (the word
    /// mark_specpdl marks for UNEVALLED).
    args: *const usize,
    /// bt.nargs below FRAME_NARGS, the frame's flags above it.
    shape: usize,
    detail: Option<Box<FrameDetail>>,
}

/// The argument words are a native Ffuncall's, not Lisp values.
const FRAME_NATIVE_WORDS: usize = 1 << 63;
/// eval.c's evaluated frame (nargs not UNEVALLED).
const FRAME_EVALD: usize = 1 << 62;
/// bt.debug_on_exit.
const FRAME_DEBUG_ON_EXIT: usize = 1 << 61;
/// The count below the flags: a slice of words is far shorter.
const FRAME_NARGS: usize = FRAME_DEBUG_ON_EXIT - 1;

impl BacktraceFrame {
    /// The shape word of NARGS arguments (Lisp values, or native words if
    /// NATIVE) in an evaluated frame if EVALD, debug-on-exit clear.
    #[inline(always)]
    const fn shape(nargs: usize, native: bool, evald: bool) -> usize {
        nargs | if native { FRAME_NATIVE_WORDS } else { 0 } | if evald { FRAME_EVALD } else { 0 }
    }

    #[inline(always)]
    fn evald(&self) -> bool {
        self.shape & FRAME_EVALD != 0
    }

    #[inline(always)]
    fn debug_on_exit(&self) -> bool {
        self.shape & FRAME_DEBUG_ON_EXIT != 0
    }

    /// Whether dropping the frame releases nothing: no detail, which holds
    /// whatever a frame owns (the frame of an ordinary call).
    #[inline(always)]
    fn owns_nothing(&self) -> bool {
        self.detail.is_none()
    }

    /// The Lisp arguments of an evaluator frame; None for native words.
    pub(crate) fn lisp_values(&self) -> Option<&[Value]> {
        if self.shape & FRAME_NATIVE_WORDS != 0 {
            return None;
        }
        // SAFETY: see the type comment: the owning activation (or the
        // frame's detail) holds the words for every instant this frame is
        // on a backtrace, and a value is its word.
        Some(unsafe {
            std::slice::from_raw_parts(self.args.cast::<Value>(), self.shape & FRAME_NARGS)
        })
    }

    pub(crate) fn native_words(&self) -> Option<&[usize]> {
        if self.shape & FRAME_NATIVE_WORDS == 0 {
            return None;
        }
        // SAFETY: as above; native Ffuncall pops the frame before its
        // argument vector goes away.
        Some(unsafe { std::slice::from_raw_parts(self.args, self.shape & FRAME_NARGS) })
    }

    /// The frame's arguments become VALUES, held in its detail.
    fn own_lisp_values(&mut self, values: Vec<Value>) {
        let flags = self.shape & (FRAME_EVALD | FRAME_DEBUG_ON_EXIT);
        self.shape = values.len() | flags;
        let detail = self.detail_mut();
        detail.owned_words = Vec::new();
        detail.owned_values = values;
        self.args = detail.owned_values.as_ptr().cast();
    }

    /// The frame's arguments become the native WORDS, held in its detail.
    fn own_native_words(&mut self, words: Vec<usize>) {
        let flags = self.shape & (FRAME_EVALD | FRAME_DEBUG_ON_EXIT);
        self.shape = words.len() | FRAME_NATIVE_WORDS | flags;
        let detail = self.detail_mut();
        detail.owned_values = Vec::new();
        detail.owned_words = words;
        self.args = detail.owned_words.as_ptr();
    }

    /// The Lisp arguments the frame's detail holds, for an interpreter's
    /// copy to replace in place.
    #[cfg(test)]
    fn owned_lisp_values_mut(&mut self) -> Option<&mut [Value]> {
        if self.shape & FRAME_NATIVE_WORDS != 0 {
            return None;
        }
        let detail = self.detail.as_mut()?;
        (detail.owned_values.as_ptr().cast() == self.args).then_some(&mut detail.owned_values[..])
    }
}

impl Clone for BacktraceFrame {
    /// A copy of a frame may outlive the activation, so it owns its
    /// arguments (native words decoded while a runtime is active).
    fn clone(&self) -> Self {
        let mut copy = BacktraceFrame {
            function: self.function,
            args: std::ptr::NonNull::dangling().as_ptr(),
            shape: self.shape & (FRAME_EVALD | FRAME_DEBUG_ON_EXIT),
            detail: self.detail.as_ref().map(|detail| {
                Box::new(FrameDetail {
                    lexical_context: detail.lexical_context.clone(),
                    owned_values: Vec::new(),
                    owned_words: Vec::new(),
                })
            }),
        };
        if let Some(words) = self.native_words() {
            match crate::lisp::native_comp::decode_active_backtrace_arguments(words) {
                Some(Ok(values)) => copy.own_lisp_values(values),
                _ => copy.own_native_words(words.to_vec()),
            }
        } else {
            copy.own_lisp_values(self.lisp_values().unwrap_or(&[]).to_vec());
        }
        copy
    }
}

#[derive(Clone, Debug, Default)]
struct FrameDetail {
    /// Snapshot of the evaluator environment at this activation while a
    /// debugger is active.  Frames retain their identity stamps so
    /// `backtrace-eval' assignments can update the suspended lexical cells.
    lexical_context: Option<Env>,
    /// The arguments of a frame that owns them, which its `args' addresses.
    owned_values: Vec<Value>,
    owned_words: Vec<usize>,
}

impl BacktraceFrame {
    fn lexical_context(&self) -> Option<&Env> {
        self.detail.as_ref()?.lexical_context.as_ref()
    }

    fn detail_mut(&mut self) -> &mut FrameDetail {
        self.detail.get_or_insert_with(take_frame_detail)
    }
}

/// A detail for a frame: a released one, else a new one.
fn take_frame_detail() -> Box<FrameDetail> {
    FRAME_DETAIL_POOL
        .try_with(|pool| pool.try_borrow_mut().ok()?.pop())
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// Released details are kept here for the next frame that needs one (a
/// debugger's context capture, a frame built with its form).
const FRAME_DETAIL_POOL_LIMIT: usize = 64;

thread_local! {
    // The boxes themselves are what a frame's `detail' reuses.
    #[allow(clippy::vec_box)]
    static FRAME_DETAIL_POOL: RefCell<Vec<Box<FrameDetail>>> = const { RefCell::new(Vec::new()) };
}

impl Drop for BacktraceFrame {
    fn drop(&mut self) {
        let Some(mut detail) = self.detail.take() else {
            return;
        };
        detail.lexical_context = None;
        detail.owned_values = Vec::new();
        detail.owned_words = Vec::new();
        let _ = FRAME_DETAIL_POOL.try_with(|pool| {
            if let Ok(mut pool) = pool.try_borrow_mut()
                && pool.len() < FRAME_DETAIL_POOL_LIMIT
            {
                pool.push(detail);
            }
        });
    }
}

/// eval.c's specpdl as its backtrace records (record_in_backtrace's
/// SPECPDL_BACKTRACE entries) and specpdl_ptr: one block, `BacktraceBlock',
/// whose header holds the length and the capacity and is followed by the
/// frames.  The state holds the block's address alone.
///
/// S-SIGPROF: profiler.c's SIGPROF handler and the allocator's
/// malloc_probe record the backtrace where they interrupt the Lisp thread
/// (`profiler::BACKTRACE' names the block of the Lisp thread that runs, as
/// GNU's handler reads current_thread's specpdl).  Rust allows them to
/// read the frames only where no data race and no live unique reference
/// meets their reads, so: no reference to the interpreter covers the block
/// (a separate allocation); a push writes the frame into the room past the
/// length and then, after a Release compiler fence, stores the length, so
/// a frame is complete before the length that covers it is seen (the
/// handler loads it with Acquire, and reads only below it); a push's
/// writes into a slot come after every earlier write (a Release compiler
/// fence before them), the store of the shorter length that freed the slot
/// among them, so no reader that loads a length covering the slot meets it
/// being rewritten; of a frame the readers read only `function', which
/// they load atomically and which no store changes while the length
/// covers it (an unevaluated frame's is eval_sub's original_fun, the
/// form's car as it was at the call, never the form, whose car Lisp may
/// store: set_backtrace_args stores the arguments and their count, as
/// GNU's does, and not the function), and which they return without
/// following it (no car of a cons is taken), so that no order of the
/// stores into a frame's words leads them to a heap object that Lisp
/// may change; its other words, which no reader reads, are changed only
/// through the block's own pointer with plain stores (a `&mut' of one
/// field at most, never of a frame); a frame's detail is allocated
/// before the frame is touched, so no frame is half-changed where an
/// allocation can run the probe; and a full block is copied into a new
/// one, which the profiler is pointed to (an AcqRel exchange: the copy
/// before it, the free after it) before the old one is freed, so a reader
/// sees the old block whole or the new one, never one freed.
struct Backtrace(std::ptr::NonNull<BacktraceBlock>);

/// The block of a `Backtrace': the header, then CAPACITY frames, the first
/// LEN written.
#[repr(C)]
pub(crate) struct BacktraceBlock {
    /// specpdl_ptr's count of backtrace records: the frames below it are
    /// written, and the profiler's readers read no other.
    len: std::sync::atomic::AtomicUsize,
    capacity: usize,
    frames: [BacktraceFrame; 0],
}

impl Backtrace {
    fn new() -> Self {
        Self::with_capacity(0)
    }

    fn layout(capacity: usize) -> std::alloc::Layout {
        std::alloc::Layout::new::<BacktraceBlock>()
            .extend(std::alloc::Layout::array::<BacktraceFrame>(capacity).expect("backtrace size"))
            .expect("backtrace size")
            .0
            .pad_to_align()
    }

    fn with_capacity(capacity: usize) -> Self {
        let layout = Self::layout(capacity);
        // SAFETY: the layout has the header's size, which is not zero.
        let block = unsafe { std::alloc::alloc(layout) }.cast::<BacktraceBlock>();
        let Some(block) = std::ptr::NonNull::new(block) else {
            std::alloc::handle_alloc_error(layout)
        };
        // SAFETY: the allocation is the block's, the header uninitialized.
        unsafe {
            block.as_ptr().write(BacktraceBlock {
                len: std::sync::atomic::AtomicUsize::new(0),
                capacity,
                frames: [],
            });
        }
        Self(block)
    }

    /// The block, for the profiler's pointer to it (`profiler::BACKTRACE').
    #[inline(always)]
    fn block(&self) -> *mut BacktraceBlock {
        self.0.as_ptr()
    }

    #[inline(always)]
    fn frames_ptr(&self) -> *mut BacktraceFrame {
        // SAFETY: the block is allocated; a place, no reference.
        unsafe { (&raw mut (*self.0.as_ptr()).frames).cast() }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        // SAFETY: the block is allocated.  This thread alone stores the
        // length (the readers only load it), so its own read of it races
        // with nothing and need not be atomic, and stays a plain load the
        // optimizer can share.
        unsafe { *(*self.0.as_ptr()).len.as_ptr() }
    }

    #[inline(always)]
    fn capacity(&self) -> usize {
        // SAFETY: the block is allocated; only growth writes the capacity,
        // in a block no reader has been shown yet.
        unsafe { (*self.0.as_ptr()).capacity }
    }

    /// record_in_backtrace's stores into `specpdl_ptr' and grow_specpdl:
    /// the frame FUNCTION, ARGS, SHAPE and no detail pushed.
    #[inline(always)]
    fn push(&mut self, function: Value, args: *const usize, shape: usize) {
        let len = self.len();
        if len == self.capacity() {
            self.grow();
        }
        // SAFETY: the room past LEN, the length, was made above.
        unsafe { self.push_in_room(len, function, args, shape) }
    }

    /// `push' into the room past LEN, which the caller found.
    ///
    /// # Safety
    /// LEN is the length, and the capacity is above it.
    #[inline(always)]
    unsafe fn push_in_room(
        &mut self,
        len: usize,
        function: Value,
        args: *const usize,
        shape: usize,
    ) {
        debug_assert!(len == self.len() && len < self.capacity());
        let block = self.0.as_ptr();
        // S-SIGPROF: a Release compiler fence keeps every earlier write, the
        // pop's store of the length that freed the slot among them, before
        // the slot's writes, so a reader that loads a length covering the
        // slot runs before them.
        std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::Release);
        // SAFETY: the slot past the length is in the block and no reader
        // reads it (above); every field is written before the length covers
        // it, the second fence keeping the writes before the length's store.
        unsafe {
            let slot = (&raw mut (*block).frames).cast::<BacktraceFrame>().add(len);
            (&raw mut (*slot).function).write(function);
            (&raw mut (*slot).args).write(args);
            (&raw mut (*slot).shape).write(shape);
            (&raw mut (*slot).detail).write(None);
            std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::Release);
            (*block)
                .len
                .store(len + 1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// grow_specpdl_allocation: a block of twice the room (four at
    /// least), the frames moved into it, the profiler pointed to it, the
    /// old one freed (S-SIGPROF: a reader sees one block or the other).
    #[cold]
    #[inline(never)]
    fn grow(&mut self) {
        let len = self.len();
        let old_capacity = self.capacity();
        let grown =
            Self::with_capacity(old_capacity.checked_mul(2).expect("backtrace size").max(4));
        // SAFETY: the LEN frames are moved into the new block's room, which
        // no reader reads before the profiler is pointed to it.
        unsafe {
            std::ptr::copy_nonoverlapping(self.frames_ptr(), grown.frames_ptr(), len);
            (*grown.0.as_ptr())
                .len
                .store(len, std::sync::atomic::Ordering::Relaxed);
        }
        crate::lisp::primitives::profiler::backtrace_moved(self.block(), grown.block());
        let old = std::mem::replace(&mut self.0, grown.0);
        std::mem::forget(grown);
        // SAFETY: the old block's frames were moved out, and no reader can
        // be pointed to it any more (`backtrace_moved's exchange, whose
        // Acquire half keeps this free after it).
        unsafe { std::alloc::dealloc(old.as_ptr().cast(), Self::layout(old_capacity)) };
    }

    /// The frames from LEN on forgotten: their records hold nothing to
    /// release, and the length moves back, as specpdl_ptr does.
    ///
    /// # Safety
    /// LEN is at most the length, and no frame above it owns anything.
    #[inline(always)]
    unsafe fn set_len(&mut self, len: usize) {
        debug_assert!(len <= self.len());
        let block = self.0.as_ptr();
        // SAFETY: the block is allocated.
        unsafe {
            (*block)
                .len
                .store(len, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The frames from LEN on popped and dropped, the length first.
    fn truncate(&mut self, len: usize) {
        let old = self.len();
        if len >= old {
            return;
        }
        // SAFETY: LEN is below the length; the frames above it are
        // written, and once the length is LEN no reader reads them.
        unsafe {
            self.set_len(len);
            for index in len..old {
                std::ptr::drop_in_place(self.frames_ptr().add(index));
            }
        }
    }

    /// The frame at INDEX, which the caller knows is below the length.
    ///
    /// # Safety
    /// INDEX is below the length.
    #[inline(always)]
    unsafe fn get_unchecked(&self, index: usize) -> &BacktraceFrame {
        debug_assert!(index < self.len());
        // SAFETY: the caller's; the frame is written.
        unsafe { &*self.frames_ptr().add(index) }
    }

    /// The frame at INDEX's `shape' word, which no reader reads.
    fn shape_mut(&mut self, index: usize) -> &mut usize {
        assert!(index < self.len(), "a frame of the backtrace");
        // SAFETY: the frame is in the block and written; the reference is
        // to its `shape' field alone, which no reader reads (S-SIGPROF).
        unsafe { &mut (*self.frames_ptr().add(index)).shape }
    }

    /// eval.c's set_backtrace_args on the innermost frame, which eval_sub
    /// recorded before the arguments were evaluated: the ARGS words and
    /// NARGS evaluated arguments, debug-on-exit kept.  The function word,
    /// the original_fun the push wrote, stays as it is.
    #[inline(always)]
    fn set_top_args(&mut self, args: *const usize, nargs: usize) {
        let Some(top) = self.len().checked_sub(1) else {
            return;
        };
        // SAFETY: TOP is below the length; its `args' and `shape' words,
        // which no reader reads (S-SIGPROF), are stored through the
        // block's pointer.
        unsafe {
            let slot = self.frames_ptr().add(top);
            (&raw mut (*slot).args).write(args);
            let shape = &raw mut (*slot).shape;
            let flags = *shape & FRAME_DEBUG_ON_EXIT;
            shape.write(BacktraceFrame::shape(nargs, false, true) | flags);
        }
    }

    /// eval.c:set_backtrace_debug_on_exit of the frame at INDEX.
    fn set_debug_on_exit(&mut self, index: usize, enabled: bool) {
        let shape = self.shape_mut(index);
        let word = *shape;
        let word = if enabled {
            word | FRAME_DEBUG_ON_EXIT
        } else {
            word & !FRAME_DEBUG_ON_EXIT
        };
        *shape = word;
    }

    /// The detail of the frame at INDEX, made first if it has none: the
    /// allocation comes before anything of the frame is changed.
    fn detail_mut(&mut self, index: usize) -> &mut FrameDetail {
        assert!(index < self.len(), "a frame of the backtrace");
        let slot = self.frames_ptr().wrapping_add(index);
        // SAFETY: SLOT is a written frame of the block; the reference is to
        // its `detail' field alone, which no reader reads.
        let detail = unsafe { &mut (*slot).detail };
        if detail.is_none() {
            *detail = Some(take_frame_detail());
        }
        detail.as_deref_mut().expect("the detail made above")
    }

    /// The frame at INDEX's arguments become VALUES, held in its detail
    /// (`BacktraceFrame::own_lisp_values' of a frame the length covers).
    fn own_lisp_values(&mut self, index: usize, values: Vec<Value>) {
        let nargs = values.len();
        let detail = self.detail_mut(index);
        detail.owned_words = Vec::new();
        detail.owned_values = values;
        let args = detail.owned_values.as_ptr().cast::<usize>();
        // SAFETY: as `set_top_args'; INDEX is below the length (above).
        unsafe { (&raw mut (*self.frames_ptr().add(index)).args).write(args) };
        let shape = self.shape_mut(index);
        let flags = *shape & (FRAME_EVALD | FRAME_DEBUG_ON_EXIT);
        *shape = nargs | flags;
    }

    /// The frame at INDEX's argument words become ARGS (Fapply's store into
    /// its own frame's vector), which no reader reads.
    fn set_args(&mut self, index: usize, args: *const usize) {
        assert!(index < self.len(), "a frame of the backtrace");
        // SAFETY: a written frame's `args' field, which no reader reads.
        unsafe { (&raw mut (*self.frames_ptr().add(index)).args).write(args) };
    }

    /// The frames as a slice the caller may change, for a backtrace the
    /// profiler is not pointed to (an interpreter's copy).
    #[cfg(test)]
    fn frames_mut(&mut self) -> &mut [BacktraceFrame] {
        debug_assert!(!crate::lisp::primitives::profiler::reads_backtrace(
            self.block()
        ));
        // SAFETY: the LEN frames are written, and no reader reads them.
        unsafe { std::slice::from_raw_parts_mut(self.frames_ptr(), self.len()) }
    }
}

impl std::ops::Deref for Backtrace {
    type Target = [BacktraceFrame];

    #[inline(always)]
    fn deref(&self) -> &[BacktraceFrame] {
        // SAFETY: the frames below the length are written; readers only
        // read them, and they change only through `&mut self'.
        unsafe { std::slice::from_raw_parts(self.frames_ptr(), self.len()) }
    }
}

impl Default for Backtrace {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for Backtrace {
    fn clone(&self) -> Self {
        let mut copy = Self::with_capacity(self.len());
        for frame in self.iter() {
            let frame = frame.clone();
            let len = copy.len();
            // SAFETY: the copy has room for every frame; the frame's words
            // are moved into it.
            unsafe {
                copy.frames_ptr().add(len).write(frame);
                copy.set_len_grown(len + 1);
            }
        }
        copy
    }
}

impl Backtrace {
    /// The length raised over a frame written in place.
    ///
    /// # Safety
    /// The frames below LEN are written.
    unsafe fn set_len_grown(&mut self, len: usize) {
        // SAFETY: the block is allocated.
        unsafe {
            (*self.0.as_ptr())
                .len
                .store(len, std::sync::atomic::Ordering::Release);
        }
    }
}

impl std::fmt::Debug for Backtrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl Drop for Backtrace {
    fn drop(&mut self) {
        crate::lisp::primitives::profiler::backtrace_freed(self.block());
        self.truncate(0);
        // SAFETY: the frames are dropped and no reader is pointed to the
        // block.
        unsafe { std::alloc::dealloc(self.0.as_ptr().cast(), Self::layout(self.capacity())) };
    }
}

/// eval.c:get_backtrace and backtrace_top_function for profiler.c's
/// record (S-SIGPROF, see `Backtrace'): the backtrace of BLOCK read as
/// SIGPROF's handler and malloc_probe may read it, on the thread whose
/// backtrace it is, whatever that thread was doing: the length loaded with
/// Acquire, and of each frame below it only its function word, atomically.
pub(crate) struct BacktraceReader(*const BacktraceBlock);

impl BacktraceReader {
    /// # Safety
    /// BLOCK is null or the block of a live `Backtrace' of the Lisp thread
    /// that runs on this OS thread, which the caller interrupts or runs in
    /// the middle of an allocation.
    pub(crate) unsafe fn new(block: *const BacktraceBlock) -> Self {
        Self(block)
    }

    fn len(&self) -> usize {
        if self.0.is_null() {
            return 0;
        }
        // SAFETY: the block is live (`new').
        unsafe { (*self.0).len.load(std::sync::atomic::Ordering::Acquire) }
    }

    /// backtrace_function of the frame at INDEX (below the length): its
    /// function word as it is, which for eval_sub's unevaluated frame is
    /// original_fun.  No other word of the frame is read, and the word is
    /// followed nowhere: whatever it holds (a lambda list's cons among the
    /// rest) is returned as the word, so no order of the stores into a
    /// frame's words, and no state of the frame between two of them, leads
    /// this reader into a heap object (the reader that took a cons's car
    /// when the shape said unevaluated is gone with that read).
    fn function(&self, index: usize) -> Value {
        // SAFETY: the block is live and the frame below the length written
        // before the length was stored; its function word, which no store
        // changes while the length covers it, is loaded atomically, as a
        // signal handler reads the memory of the code it interrupts.  The
        // word is returned unread: no cons, symbol or other object it
        // names is dereferenced here (the record's one read of an object,
        // a closure's CLOSURE_CODE in profiler::closure_code, is of a slot
        // set at the closure's making and never written).
        unsafe {
            let slot = (&raw const (*self.0).frames)
                .cast::<BacktraceFrame>()
                .add(index)
                .cast_mut();
            let word = std::sync::atomic::AtomicUsize::from_ptr((&raw mut (*slot).function).cast())
                .load(std::sync::atomic::Ordering::Relaxed);
            Value::from_word(word)
        }
    }

    /// backtrace_top_function: the innermost frame's function, or nil.
    pub(crate) fn top_function(&self) -> Value {
        match self.len().checked_sub(1) {
            Some(top) => self.function(top),
            None => Value::Nil,
        }
    }

    /// get_backtrace: ARRAY filled with the functions, innermost first,
    /// and padded with nil.
    pub(crate) fn fill(&self, array: &mut [Value]) {
        let len = self.len();
        for (i, slot) in array.iter_mut().enumerate() {
            *slot = match len.checked_sub(i + 1) {
                Some(index) => self.function(index),
                None => Value::Nil,
            };
        }
    }
}

/// A signaled condition's `error-conditions' (see `error_condition_names').
pub(crate) type ConditionNames = smallvec::SmallVec<[SymbolName; 8]>;

/// A lexical environment interpreted code installed (eval.c's specbind of
/// `internal-interpreter-environment' by funcall_lambda, Flet, FletX, a
/// condition-case handler or Feval), which `backtrace--locals' and the
/// debugger's frame context report, kept on a stack beside the frames and
/// the binding stack: FRAME is the index in `backtrace_frames' of the frame
/// that installed it, SPECPDL the binding stack's length then (its place
/// among the frame's dynamic bindings), and ENVIRONMENT the alist.  The
/// installer removes its entry when the environment goes, so the frame
/// owns nothing and leaves as an ordinary call's does.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FrameEnvironment {
    frame: usize,
    specpdl: usize,
    environment: Value,
}

/// What a blocked thread waits on, thread.h's wait_condvar: a pointer
/// mark_object does not follow (the object it names is the thread's
/// event_object, or held by the waiting frames).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ThreadBlocker {
    Mutex(MutexRef),
    ConditionVariable(CondVarRef),
    Thread(ThreadRef),
    /// condition-wait clears event_object before reacquiring its mutex.
    ReacquireMutex(MutexRef),
    Sleep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ThreadStatus {
    Runnable,
    Blocked(ThreadBlocker),
    Finished,
}

#[derive(Clone, Debug)]
pub(crate) struct CombinedAfterChangeState {
    pub(crate) buffer_id: u64,
    /// (unchanged chars before, unchanged chars after, inserted - deleted)
    pub(crate) changes: Vec<(i64, i64, i64)>,
}

/// One marker-tracked entry in editfns.c's labeled restriction stack.
///
/// The sentinel is represented structurally because GNU uses an uninterned
/// symbol for it; ordinary labels retain their Lisp identity and are compared
/// with `eq', not by their printed names.
#[derive(Clone, Debug)]
pub(crate) struct LabeledRestriction {
    buffer_id: u64,
    label: Option<Value>,
    beg_marker_id: crate::lisp::types::MarkerRef,
    end_marker_id: crate::lisp::types::MarkerRef,
}

/// Rust representation of the state saved by GNU C's
/// `record_unwind_protect_excursion`/`save_excursion_save` pair.
#[derive(Clone, Debug)]
pub(crate) struct SavedExcursion {
    buffer_id: u64,
    point: usize,
    marker_id: crate::lisp::types::MarkerRef,
}

/// Rust representation of the state saved by GNU C's
/// `save_restriction_save`.  Marker-backed bounds retain their position
/// across edits exactly like the interpreter's `save-restriction` path.
#[derive(Clone, Debug)]
pub(crate) struct SavedRestriction {
    buffer_id: u64,
    bounds: SavedRestrictionBounds,
    labeled: Vec<LabeledRestriction>,
}

#[derive(Clone, Debug)]
enum SavedRestrictionBounds {
    Wide,
    Narrow {
        beginning: usize,
        end: usize,
        beginning_marker_id: crate::lisp::types::MarkerRef,
        end_marker_id: crate::lisp::types::MarkerRef,
    },
}

/// A Bcall callee the byte-code loop calls itself when the call is plain
/// (see `InterpreterState::plain_bcall_callee').
pub(crate) enum PlainCallee {
    Native(crate::lisp::types::NativeFunctionRef),
    Subr(crate::lisp::types::BuiltinRef),
}

/// What Bcall does with its callee (see `Interpreter::bcall_callee').
pub(crate) enum BcallCallee {
    ByteCode(crate::lisp::bytecode::ByteCodeObject, Value),
    Native(crate::lisp::types::NativeFunctionRef),
    Subr(crate::lisp::types::BuiltinRef),
    Funcall,
}

/// How a symbol callee resolved: eval_sub's reading of the function cell.
#[derive(Clone)]
pub(crate) enum FunctionResolution {
    /// A classified subr carried directly to dispatch. The call evaluator
    /// also normalizes UNEVALLED subrs to this representation.
    DirectBuiltin(crate::lisp::types::BuiltinRef),
    /// The name resolved to this exact function value.
    Resolved(Value),
}

/// The standard tests use the same allocated arrays as user-defined tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum RuntimeHashTest {
    Eq,
    /// GNU's default `make-hash-table' test.
    #[default]
    Eql,
    Equal,
}

/// A sockaddr as connect_network_socket gives it to socket, bind and
/// connect: conv_lisp_to_sockaddr's bytes and their length, which may
/// pass a sockaddr_storage's for a (FAMILY . VECTOR) address (up to
/// MAX_ALLOCA), in a buffer aligned as sockaddr_storage is.
#[cfg(unix)]
#[derive(Clone)]
pub(crate) struct RawSockaddr {
    words: Vec<libc::sockaddr_storage>,
    pub(crate) length: libc::socklen_t,
}

#[cfg(unix)]
impl RawSockaddr {
    /// A zeroed address of LENGTH bytes.
    pub(crate) fn zeroed(length: usize) -> Self {
        let unit = std::mem::size_of::<libc::sockaddr_storage>();
        // SAFETY: an all-zero sockaddr_storage is an empty address.
        let zero: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        Self {
            words: vec![zero; length.div_ceil(unit).max(1)],
            length: length as libc::socklen_t,
        }
    }

    /// The bytes at RAW, LENGTH of them.
    pub(crate) fn copied(raw: *const libc::sockaddr, length: usize) -> Self {
        let mut address = Self::zeroed(length);
        // SAFETY: RAW holds LENGTH bytes, and the zeroed buffer at least as
        // many; the two do not overlap.
        unsafe {
            std::ptr::copy_nonoverlapping(raw.cast::<u8>(), address.as_mut_ptr().cast(), length);
        }
        address
    }

    pub(crate) fn as_ptr(&self) -> *const libc::sockaddr {
        self.words.as_ptr().cast()
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut libc::sockaddr {
        self.words.as_mut_ptr().cast()
    }

    /// The bytes the buffer holds, LENGTH or more.
    pub(crate) fn capacity(&self) -> usize {
        self.words.len() * std::mem::size_of::<libc::sockaddr_storage>()
    }

    /// SA's sa_family.
    pub(crate) fn family(&self) -> libc::c_int {
        libc::c_int::from(self.words[0].ss_family)
    }

    pub(crate) fn set_family(&mut self, family: libc::sa_family_t) {
        self.words[0].ss_family = family;
    }

    /// The first sockaddr_storage of the buffer, as a sockaddr of type T
    /// (sockaddr_in, sockaddr_in6, sockaddr_un), which it holds and aligns.
    pub(crate) fn view_mut<T>(&mut self) -> &mut T {
        assert!(std::mem::size_of::<T>() <= std::mem::size_of::<libc::sockaddr_storage>());
        // SAFETY: the first word is a sockaddr_storage, which holds and
        // aligns any sockaddr type that fits it, as checked.
        unsafe { &mut *self.words.as_mut_ptr().cast::<T>() }
    }

    pub(crate) fn view<T>(&self) -> &T {
        assert!(std::mem::size_of::<T>() <= std::mem::size_of::<libc::sockaddr_storage>());
        // SAFETY: as for view_mut.
        unsafe { &*self.words.as_ptr().cast::<T>() }
    }

    /// The bytes of the address, LENGTH of them.
    pub(crate) fn bytes(&self) -> &[u8] {
        // SAFETY: the buffer is plain bytes, and LENGTH never exceeds it.
        unsafe {
            std::slice::from_raw_parts(
                self.as_ptr().cast::<u8>(),
                (self.length as usize).min(self.capacity()),
            )
        }
    }

    /// The whole buffer's bytes, for writing.
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        let capacity = self.capacity();
        // SAFETY: the buffer is plain bytes of CAPACITY.
        unsafe { std::slice::from_raw_parts_mut(self.as_mut_ptr().cast::<u8>(), capacity) }
    }
}

#[cfg(unix)]
impl PartialEq for RawSockaddr {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

#[cfg(unix)]
impl Eq for RawSockaddr {}

#[cfg(unix)]
impl std::fmt::Debug for RawSockaddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawSockaddr")
            .field("family", &self.family())
            .field("length", &self.length)
            .finish()
    }
}

/// One of Fmake_network_process's ADDRINFOS, (PROTOCOL . ADDRESS): the
/// family get_lisp_to_sockaddr_size reads of the address's Lisp form,
/// which the socket is made with, and the sockaddr conv_lisp_to_sockaddr
/// makes of it (whose own sa_family a (FAMILY . VECTOR) form leaves 0).
#[cfg(unix)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NetworkAddrinfo {
    pub(crate) protocol: libc::c_int,
    pub(crate) family: libc::c_int,
    pub(crate) address: RawSockaddr,
}

#[cfg(not(unix))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NetworkAddrinfo;

/// What Fmake_network_process records of a connection for
/// connect_network_socket: p->socktype, p->is_server,
/// p->is_non_blocking_client and p->backlog.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct NetworkSetup {
    pub(crate) socktype: i32,
    pub(crate) is_server: bool,
    pub(crate) non_blocking_client: bool,
    pub(crate) backlog: i32,
}

#[cfg(not(unix))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawSockaddr;

/// getaddrinfo's answer to a name lookup: its addresses, or its error.
pub(crate) type DnsAnswer = Result<Vec<NetworkAddrinfo>, i32>;

/// p->dns_request: getaddrinfo_a's request for HOST, whose answer the
/// resolving thread leaves in SLOT (getaddrinfo's addresses, or its
/// error); check_for_dns takes it.
#[derive(Clone)]
pub(crate) struct DnsRequest {
    pub(crate) host: Vec<u8>,
    pub(crate) slot: std::sync::Arc<std::sync::Mutex<Option<DnsAnswer>>>,
}

impl std::fmt::Debug for DnsRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DnsRequest").finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ProcessStatus {
    Run,
    Stop,
    Exit,
    /// Subprocess terminated by an operating-system signal.
    Signal,
    /// process.c's (connect . ADDRINFOS): a non-blocking connect under
    /// way, or an asynchronous name lookup, and the addresses to try
    /// after it.
    Connect(Vec<NetworkAddrinfo>),
    /// Network connection established (client or accepted server child).
    Open,
    /// Network connection closed.
    Closed,
    /// Network connection or TLS negotiation failed.
    Failed,
    /// Network server accepting connections.
    Listen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessKind {
    Real,
    Pipe,
    Network,
    Serial,
}

impl ProcessStatus {
    fn symbol(&self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Stop => "stop",
            Self::Exit => "exit",
            Self::Signal => "signal",
            Self::Connect(_) => "connect",
            Self::Open => "open",
            Self::Closed => "closed",
            Self::Failed => "failed",
            Self::Listen => "listen",
        }
    }

    fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Run | Self::Stop | Self::Connect(_) | Self::Open | Self::Listen
        )
    }
}

/// A network process's OS-level object (GNU process.c network processes).
pub(crate) enum NetworkRuntime {
    Listener(std::net::TcpListener),
    Stream(std::net::TcpStream),
    /// A datagram socket, and process.c's datagram_address for its
    /// channel: where its sends go and where recvfrom leaves the sender.
    Datagram {
        socket: std::net::UdpSocket,
        address: RawSockaddr,
    },
    /// `:family local' — unix domain sockets (erc-d's direct tests).
    UnixListener(std::os::unix::net::UnixListener),
    UnixStream(std::os::unix::net::UnixStream),
}

/// What server_accept_connection found on a listener.
pub(crate) enum AcceptedConnection {
    /// A connection, with its peer's address for an inet listener.
    Stream(NetworkRuntime, Option<std::net::SocketAddr>),
    /// An accept that failed with this errno.
    Failed(i32),
}

impl std::fmt::Debug for NetworkRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NetworkRuntime").finish_non_exhaustive()
    }
}

/// A serial descriptor is a process connection, but neither a subprocess nor
/// a network socket.  Keep it separate so type checks cannot accidentally
/// grant network-only operations to serial processes.
pub(crate) struct SerialRuntime {
    pub(crate) port: serialport::TTYPort,
}

impl std::fmt::Debug for SerialRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SerialRuntime").finish_non_exhaustive()
    }
}

/// handle_child_signal's record of one child: the pid the SIGCHLD handler
/// asks waitpid about while the child is alive (p->alive), its negation
/// once the handler has reaped it, 0 for a slot no child holds; and the
/// newest status it found that the interpreter has not taken
/// (p->raw_status with p->raw_status_new), as PID << 32 | the raw status,
/// 0 for none.  A slot is an asynchronous process's child (the walk of
/// Vprocess_alist) or a deleted one (deleted_pid_list's entry, `deleted'),
/// which nothing observes: the handler reaps it and unlinks its file.
/// Slots are never freed, only reused, so the handler walks them without
/// taking a lock.
#[cfg(unix)]
pub(crate) struct ChildSlot {
    pid: std::sync::atomic::AtomicI32,
    record: std::sync::atomic::AtomicU64,
    /// One poller at a time: the handler, or a thread that polls for a
    /// signal it cannot count on, or the Lisp thread changing the slot
    /// (`hold'), as GNU's block_child_signal holds the handler off.  A
    /// poll that finds another under way leaves `again' for it to poll
    /// once more.
    busy: std::sync::atomic::AtomicBool,
    again: std::sync::atomic::AtomicBool,
    /// deleted_pid_list's (PID . FILENAME): a child asked for its end
    /// alone (child_status_changed (PID, 0, 0)).
    deleted: std::sync::atomic::AtomicBool,
    /// FILENAME: the NUL-terminated name the handler unlinks at a deleted
    /// child's end, or null.  The Lisp thread made it, and frees it when
    /// it sweeps the reaped slot (record_deleted_pid's Fdelq (Qnil, ...)).
    file: std::sync::atomic::AtomicPtr<libc::c_char>,
    next: std::sync::atomic::AtomicPtr<ChildSlot>,
}

#[cfg(unix)]
static CHILD_SLOTS: std::sync::atomic::AtomicPtr<ChildSlot> =
    std::sync::atomic::AtomicPtr::new(std::ptr::null_mut());

/// Whether child_signal_init installed handle_child_signal as SIGCHLD's
/// action, which then alone reaps the children it watches.
#[cfg(unix)]
pub(crate) static CHILD_SIGNAL_HANDLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(unix)]
fn errno_location() -> *mut libc::c_int {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    // SAFETY: returns this thread's errno slot.
    unsafe {
        libc::__errno_location()
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    // SAFETY: returns this thread's errno slot.
    unsafe {
        libc::__error()
    }
}

#[cfg(unix)]
impl ChildSlot {
    /// child_status_changed (PID, &status, WUNTRACED | WCONTINUED) of the
    /// slot's child: a change found is the slot's newest status, and an
    /// end reaps the child.  Async-signal-safe.
    fn poll(&self) {
        use std::sync::atomic::Ordering;
        loop {
            if self
                .busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                self.again.store(true, Ordering::Release);
                // The poller under way polls again when it lets the slot go;
                // one that let it go before seeing AGAIN leaves it free, and
                // this poll takes it.
                if self.busy.load(Ordering::Acquire) {
                    return;
                }
                continue;
            }
            let pid = self.pid.load(Ordering::Acquire);
            if pid > 0 {
                // A deleted child's stops are nobody's: only its end.
                let deleted = self.deleted.load(Ordering::Acquire);
                let options = if deleted {
                    libc::WNOHANG
                } else {
                    libc::WNOHANG | libc::WUNTRACED | libc::WCONTINUED
                };
                loop {
                    let mut status = 0;
                    // SAFETY: waitpid is async-signal-safe; PID is this slot's
                    // unreaped child and STATUS writable storage.
                    let result = unsafe { libc::waitpid(pid, &mut status, options) };
                    // SAFETY: this thread's errno.
                    if result < 0 && unsafe { *errno_location() } == libc::EINTR {
                        continue;
                    }
                    // A deleted child's entry goes at any answer but "no
                    // change": child_status_changed's -1 (ECHILD, the child
                    // not this process's to wait for) counts as one.
                    if deleted && result != 0 {
                        // unlink (SSDATA (XCDR (head))); XSETCAR (tail, Qnil).
                        let file = self.file.load(Ordering::Acquire);
                        if !file.is_null() {
                            // SAFETY: unlink is async-signal-safe; FILE is the
                            // NUL-terminated name the slot owns until swept.
                            unsafe { libc::unlink(file) };
                        }
                        self.pid.store(-pid, Ordering::Release);
                        break;
                    }
                    if result == pid {
                        self.record.store(
                            (u64::from(pid as u32) << 32) | u64::from(status as u32),
                            Ordering::Release,
                        );
                        // Reaped: no longer asked about.  A slot the
                        // interpreter released since (its end taken at once)
                        // stays as it made it.
                        if libc::WIFEXITED(status) || libc::WIFSIGNALED(status) {
                            let _ = self.pid.compare_exchange(
                                pid,
                                -pid,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            );
                        }
                        break;
                    }
                    // No change, or ECHILD: "the status is lost".
                    break;
                }
            }
            self.busy.store(false, Ordering::Release);
            if !self.again.swap(false, Ordering::AcqRel) {
                return;
            }
        }
    }

    /// p->raw_status_new of PID: the newest status recorded since it was
    /// last taken.
    fn take(&self, pid: i32) -> Option<i32> {
        let record = self.record.swap(0, std::sync::atomic::Ordering::AcqRel);
        (record != 0 && (record >> 32) as u32 as i32 == pid).then_some(record as u32 as i32)
    }

    /// Whether handle_child_signal has reaped the slot's child.
    fn reaped(&self) -> bool {
        self.pid.load(std::sync::atomic::Ordering::Acquire) < 0
    }

    /// The slot given up, its child reaped and its end taken.
    fn release(&self) {
        use std::sync::atomic::Ordering;
        self.record.store(0, Ordering::Release);
        self.pid.store(0, Ordering::Release);
    }
}

/// process.c:handle_child_signal, SIGCHLD's action: every watched child
/// asked for its change of status, which is kept until the interpreter
/// takes it.  Async-signal-safe; errno is preserved.
#[cfg(unix)]
pub(crate) fn handle_child_signal() {
    let errno = errno_location();
    // SAFETY: this thread's errno, restored below.
    let saved = unsafe { *errno };
    let mut slot = CHILD_SLOTS.load(std::sync::atomic::Ordering::Acquire);
    while !slot.is_null() {
        // SAFETY: slots are leaked once made and never freed.
        let current = unsafe { &*slot };
        current.poll();
        slot = current.next.load(std::sync::atomic::Ordering::Acquire);
    }
    // SAFETY: as above.
    unsafe { *errno = saved };
}

/// SIGCHLD's action around a libgccjit compile in the test binary, whose
/// interpreters share one process: GCC's driver sets SIGCHLD to SIG_DFL
/// for its own waits.  Once the call returns, a replaced action is put
/// back and every watched child asked as a SIGCHLD would have it asked,
/// since one that came meanwhile was lost.  An Emacs keeps the driver's
/// SIG_DFL, as GNU's does.
#[cfg(all(unix, test))]
pub(crate) struct ChildSignalGuard {
    saved: libc::sigaction,
}

#[cfg(all(unix, test))]
impl ChildSignalGuard {
    pub(crate) fn new() -> Self {
        // SAFETY: querying the action writes only SAVED.
        let mut saved: libc::sigaction = unsafe { std::mem::zeroed() };
        unsafe { libc::sigaction(libc::SIGCHLD, std::ptr::null(), &mut saved) };
        Self { saved }
    }
}

#[cfg(all(unix, test))]
impl Drop for ChildSignalGuard {
    fn drop(&mut self) {
        if !CHILD_SIGNAL_HANDLED.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        // SAFETY: as above; the saved action is the one the process had.
        let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
        unsafe { libc::sigaction(libc::SIGCHLD, std::ptr::null(), &mut current) };
        if current.sa_sigaction != self.saved.sa_sigaction {
            // SAFETY: restores the action read before the call.
            unsafe { libc::sigaction(libc::SIGCHLD, &self.saved, std::ptr::null_mut()) };
            handle_child_signal();
        }
    }
}

/// create_process's p->alive = 1, made with SIGCHLD blocked: PID's slot,
/// watched by handle_child_signal from now on, and polled at once, as
/// the SIGCHLD the blocked mask held back would be delivered then.
#[cfg(unix)]
fn watch_child(pid: i32) -> &'static ChildSlot {
    let slot = claim_child_slot(pid);
    slot.let_go();
    slot
}

/// A slot for PID, held (`ChildSlot::hold'): a free one, the deleted
/// children the handler has reaped swept first (record_deleted_pid's
/// Fdelq (Qnil, deleted_pid_list)), else a new one.
#[cfg(unix)]
fn claim_child_slot(pid: i32) -> &'static ChildSlot {
    use std::sync::atomic::Ordering;
    let free = |slot: &ChildSlot| {
        slot.pid.load(Ordering::Acquire) == 0 && slot.record.load(Ordering::Acquire) == 0
    };
    let mut slot = CHILD_SLOTS.load(Ordering::Acquire);
    while !slot.is_null() {
        // SAFETY: slots are leaked once made and never freed.
        let current: &'static ChildSlot = unsafe { &*slot };
        current.sweep();
        if free(current)
            && current
                .busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            if free(current) {
                current.pid.store(pid, Ordering::Release);
                return current;
            }
            current.busy.store(false, Ordering::Release);
        }
        slot = current.next.load(Ordering::Acquire);
    }
    let slot: &'static ChildSlot = Box::leak(Box::new(ChildSlot {
        pid: std::sync::atomic::AtomicI32::new(pid),
        record: std::sync::atomic::AtomicU64::new(0),
        busy: std::sync::atomic::AtomicBool::new(true),
        again: std::sync::atomic::AtomicBool::new(false),
        deleted: std::sync::atomic::AtomicBool::new(false),
        file: std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()),
        next: std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()),
    }));
    let pointer = std::ptr::from_ref(slot).cast_mut();
    let mut head = CHILD_SLOTS.load(Ordering::Acquire);
    loop {
        slot.next.store(head, Ordering::Release);
        match CHILD_SLOTS.compare_exchange(head, pointer, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => break,
            Err(current) => head = current,
        }
    }
    slot
}

#[cfg(unix)]
impl ChildSlot {
    /// block_child_signal, for this slot: the handler, on any thread, finds
    /// it busy and leaves it to `let_go'.  The handler never waits, so
    /// the hold waits only for a poll under way on another thread.
    fn hold(&self) {
        use std::sync::atomic::Ordering;
        while self
            .busy
            .compare_exchange_weak(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            std::hint::spin_loop();
        }
    }

    /// unblock_child_signal: the slot let go and asked waitpid at once, as
    /// the SIGCHLD the hold kept back would be handled then.
    fn let_go(&self) {
        self.busy.store(false, std::sync::atomic::Ordering::Release);
        self.poll();
    }

    /// A deleted child the handler reaped, its entry dropped: its file's
    /// name freed and the slot free again.  A slot busy now waits for the
    /// next sweep.
    fn sweep(&self) {
        use std::sync::atomic::Ordering;
        if !self.deleted.load(Ordering::Acquire)
            || self.pid.load(Ordering::Acquire) >= 0
            || self
                .busy
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        if self.deleted.load(Ordering::Acquire) && self.pid.load(Ordering::Acquire) < 0 {
            free_child_file(self.file.swap(std::ptr::null_mut(), Ordering::AcqRel));
            self.deleted.store(false, Ordering::Release);
            self.release();
        }
        self.busy.store(false, Ordering::Release);
    }
}

/// A deleted child's file name, made by `CString::into_raw', freed.
#[cfg(unix)]
fn free_child_file(file: *mut libc::c_char) {
    if !file.is_null() {
        // SAFETY: FILE came from CString::into_raw and nothing else holds
        // it: the handler reads it only while the child is unreaped.
        drop(unsafe { std::ffi::CString::from_raw(file) });
    }
}

/// A subprocess callproc.c:emacs_spawn started: its pid, the parent's ends
/// of the pipes it was given, and its status once waitpid has reaped it.
/// Unlike std's `Child', a status the process pump reaps (with waitpid's
/// job-control flags) is kept, so the child is never waited for again.
#[cfg(unix)]
pub(crate) struct SpawnedChild {
    pid: u32,
    status: Option<std::process::ExitStatus>,
    /// handle_child_signal's slot, for an asynchronous child (`watch').
    slot: Option<&'static ChildSlot>,
    /// Whether status_change has given the end.
    end_reported: bool,
    /// Given to deleted_pid_list (`record_deleted_pid'): no longer this
    /// owner's to wait for or to signal.
    deleted: bool,
    pub(crate) stdin: Option<fs::File>,
    pub(crate) stdout: Option<fs::File>,
    pub(crate) stderr: Option<fs::File>,
}

#[cfg(not(unix))]
pub(crate) type SpawnedChild = Child;

#[cfg(unix)]
impl SpawnedChild {
    pub(crate) fn new(
        pid: u32,
        stdin: Option<fs::File>,
        stdout: Option<fs::File>,
        stderr: Option<fs::File>,
    ) -> Self {
        Self {
            pid,
            status: None,
            slot: None,
            end_reported: false,
            deleted: false,
            stdin,
            stdout,
            stderr,
        }
    }

    /// create_process's p->alive = 1: the child watched by
    /// handle_child_signal, which alone reaps it from now on (once
    /// child_signal_init has installed it).
    pub(crate) fn watch(&mut self) {
        if self.slot.is_none()
            && self.status.is_none()
            && CHILD_SIGNAL_HANDLED.load(std::sync::atomic::Ordering::Acquire)
        {
            self.slot = Some(watch_child(self.pid as i32));
        }
    }

    /// The child's change of status since it was last asked, as waitpid
    /// reports it with WUNTRACED | WCONTINUED: handle_child_signal's
    /// newest record of a watched child (p->raw_status_new), else
    /// waitpid's answer now; an end, once, which is kept.
    pub(crate) fn status_change(&mut self) -> std::io::Result<Option<i32>> {
        use std::os::unix::process::ExitStatusExt;
        if self.deleted {
            return Ok(None);
        }
        if let Some(status) = self.status {
            // An end try_wait or wait reaped.
            if self.end_reported {
                return Ok(None);
            }
            self.end_reported = true;
            return Ok(Some(status.into_raw()));
        }
        let raw = if let Some(slot) = self.slot {
            let Some(raw) = slot.take(self.pid as i32) else {
                return Ok(None);
            };
            raw
        } else {
            loop {
                let mut raw = 0;
                // SAFETY: the pid is this child's and has not been reaped;
                // RAW is writable caller storage.
                let result = unsafe {
                    libc::waitpid(
                        self.pid as libc::pid_t,
                        &mut raw,
                        libc::WNOHANG | libc::WUNTRACED | libc::WCONTINUED,
                    )
                };
                if result == 0 {
                    return Ok(None);
                }
                if result < 0 {
                    let error = std::io::Error::last_os_error();
                    if error.kind() == ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(error);
                }
                break raw;
            }
        };
        if libc::WIFEXITED(raw) || libc::WIFSIGNALED(raw) {
            self.status = Some(std::process::ExitStatus::from_raw(raw));
            self.end_reported = true;
            if let Some(slot) = self.slot.take() {
                slot.release();
            }
        }
        Ok(Some(raw))
    }

    /// process_send_signal's `if (p->alive) kill (PID, SIGNAL)'.
    pub(crate) fn signal_while_alive(&self, pid: libc::pid_t, signal: libc::c_int) {
        if self.unreaped() {
            // SAFETY: a signal to this unreaped child's group or pid.
            unsafe {
                libc::kill(pid, signal);
            }
        }
    }

    /// Whether the pid is still this child's: not reaped, by this owner or
    /// by handle_child_signal.
    fn unreaped(&self) -> bool {
        !self.deleted && self.status.is_none() && !self.slot.is_some_and(ChildSlot::reaped)
    }

    /// process.c:record_deleted_pid (PID, FILE): the child put on
    /// deleted_pid_list, which handle_child_signal walks: it reaps the child
    /// at its end and unlinks FILE then.  Nothing here waits for it.
    pub(crate) fn record_deleted_pid(&mut self, file: Option<std::ffi::CString>) {
        self.give_to_deleted_list(file, false);
    }

    /// process.c:record_kill_process (P, FILE): while the child is alive
    /// (p->alive), record_deleted_pid and SIGKILL to the process group it
    /// leads, with the handler held off its slot meanwhile, as GNU blocks
    /// SIGCHLD, so the group signalled is still this child's.
    pub(crate) fn record_kill_process(&mut self, file: Option<std::ffi::CString>) {
        self.give_to_deleted_list(file, true);
    }

    /// The child of a process the sweep frees (`ProcessState::
    /// release_for_sweep'): one handle_child_signal watches put on
    /// deleted_pid_list without a signal (record_deleted_pid), which the
    /// handler reaps at its end; one no handler watches left alone.  Its
    /// slot exists already, so this allocates nothing; holding it waits
    /// only for a poll under way, and its poll is waitpid's WNOHANG.
    pub(crate) fn give_watched_child_to_reaper(&mut self) {
        if self.slot.is_some() {
            self.record_deleted_pid(None);
        }
    }

    fn give_to_deleted_list(&mut self, file: Option<std::ffi::CString>, kill: bool) {
        use std::sync::atomic::Ordering;
        let pid = self.pid as i32;
        let alive = self.unreaped();
        self.deleted = true;
        let slot = match self.slot.take() {
            Some(slot) => {
                slot.hold();
                slot
            }
            None if alive => claim_child_slot(pid),
            None => {
                // Reaped already: its end has come, and its file can go.
                if let Some(file) = file {
                    // SAFETY: FILE is a NUL-terminated name.
                    unsafe { libc::unlink(file.as_ptr()) };
                }
                return;
            }
        };
        if slot.pid.load(Ordering::Acquire) == pid {
            slot.file.store(
                file.map_or(std::ptr::null_mut(), std::ffi::CString::into_raw),
                Ordering::Release,
            );
            slot.deleted.store(true, Ordering::Release);
            if kill {
                // SAFETY: a signal to the group of this child, unreaped
                // while its slot is held.
                unsafe { libc::kill(-pid, libc::SIGKILL) };
            }
        } else {
            // The handler reaped it before the hold: p->alive is 0, and
            // the status it recorded is nobody's now.
            slot.release();
            if let Some(file) = file {
                // SAFETY: as above.
                unsafe { libc::unlink(file.as_ptr()) };
            }
        }
        slot.let_go();
    }

    /// A child std's `Command' started, reaped from here on by pid.
    pub(crate) fn from_std(mut child: std::process::Child) -> Self {
        use std::os::fd::OwnedFd;
        let stdin = child
            .stdin
            .take()
            .map(|pipe| fs::File::from(OwnedFd::from(pipe)));
        let stdout = child
            .stdout
            .take()
            .map(|pipe| fs::File::from(OwnedFd::from(pipe)));
        let stderr = child
            .stderr
            .take()
            .map(|pipe| fs::File::from(OwnedFd::from(pipe)));
        // Dropping std's handle neither signals nor waits for the child.
        Self::new(child.id(), stdin, stdout, stderr)
    }

    pub(crate) fn id(&self) -> u32 {
        self.pid
    }

    fn reap(&mut self, options: libc::c_int) -> std::io::Result<Option<std::process::ExitStatus>> {
        use std::os::unix::process::ExitStatusExt;
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        if self.deleted {
            // handle_child_signal's to reap: "not a child" of this owner.
            return Err(std::io::Error::from_raw_os_error(libc::ECHILD));
        }
        if let Some(slot) = self.slot {
            // handle_child_signal alone reaps a watched child; a blocking
            // wait polls as a SIGCHLD would, in case none comes.
            let mut pause = std::time::Duration::from_millis(1);
            loop {
                if slot.reaped() {
                    let raw = slot.take(self.pid as i32);
                    slot.release();
                    self.slot = None;
                    let Some(raw) =
                        raw.filter(|raw| libc::WIFEXITED(*raw) || libc::WIFSIGNALED(*raw))
                    else {
                        return Err(std::io::Error::from_raw_os_error(libc::ECHILD));
                    };
                    let status = std::process::ExitStatus::from_raw(raw);
                    self.status = Some(status);
                    return Ok(Some(status));
                }
                if options & libc::WNOHANG != 0 {
                    return Ok(None);
                }
                slot.poll();
                if !slot.reaped() {
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(std::time::Duration::from_millis(50));
                }
            }
        }
        loop {
            let mut raw = 0;
            // SAFETY: the pid is this child's and has not been reaped; RAW
            // is writable caller storage.
            let result = unsafe { libc::waitpid(self.pid as libc::pid_t, &mut raw, options) };
            if result == 0 {
                return Ok(None);
            }
            if result < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(error);
            }
            let status = std::process::ExitStatus::from_raw(raw);
            self.status = Some(status);
            return Ok(Some(status));
        }
    }

    pub(crate) fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.reap(libc::WNOHANG)
    }

    /// try_wait for an owner tearing the child down, which no Lisp
    /// observes: a watched child asked waitpid first, as a SIGCHLD would
    /// have it asked, so a signal lost (one that came while another
    /// library held SIGCHLD at its default) cannot leave it unreaped.
    pub(crate) fn try_wait_polling(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        if let Some(slot) = self.slot {
            slot.poll();
        }
        self.reap(libc::WNOHANG)
    }

    /// Close the child's input, as `Child::wait' does, and wait for it.
    pub(crate) fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        drop(self.stdin.take());
        self.reap(0)
            .map(|status| status.expect("waitpid without WNOHANG reaps"))
    }

    /// SIGKILL, unless the child has been reaped (its pid may be reused).
    pub(crate) fn kill(&mut self) -> std::io::Result<()> {
        if !self.unreaped() {
            return Ok(());
        }
        // SAFETY: a signal to this unreaped child's pid.
        if unsafe { libc::kill(self.pid as libc::pid_t, libc::SIGKILL) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

pub(crate) struct RunningProcess {
    pub(crate) child: SpawnedChild,
    /// Embedded owners terminate and reap children when dropped. A leaving
    /// Unix CLI instead sends GNU's SIGHUP and leaves reaping to the host.
    pub(crate) terminate_on_drop: bool,
    /// Writable master for a pseudo-terminal connected to child stdin.
    pub(crate) pty_input: Option<std::sync::Arc<fs::File>>,
    /// Readable master for a pseudo-terminal connected to child output.
    pub(crate) pty_output: Option<std::sync::Arc<fs::File>>,
    /// The pty slave's device path ("/dev/ttysNNN"), when this process runs
    /// on a pseudo-terminal.  `process-tty-name' reports it; python.el's
    /// send path branches on it to route long lines through a temp file
    /// instead of overflowing the canonical 1024-byte line buffer.
    pub(crate) pty_slave_name: Option<String>,
    /// A read of the output (stderr) pipe found its end: the pipe is no
    /// longer waited on, as the child's exit, not more input, is what can
    /// follow.
    pub(crate) stdout_at_end: bool,
    /// handle_child_signal found the child's end: p->alive is 0, and
    /// delete_read_fd took its output out of the select mask.
    pub(crate) child_ended: bool,
}

impl RunningProcess {
    #[cfg(unix)]
    pub(crate) fn hang_up_for_process_exit(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            // process.c:kill_buffer_processes uses CURRENT-GROUP=nil:
            // signal the child's process group, not the tty foreground
            // group. GNU neither waits nor escalates an ignored SIGHUP.
            // SAFETY: this unreaped Child owns the PID; configure_emacs_spawn
            // made the child lead its own process group.
            unsafe {
                libc::kill(-(self.child.id() as libc::pid_t), libc::SIGHUP);
            }
        }
        self.terminate_on_drop = false;
    }
}

impl Drop for RunningProcess {
    fn drop(&mut self) {
        if !self.terminate_on_drop {
            // Child and the remaining fields still close their descriptors.
            return;
        }
        // `Child' closes its pipe handles but deliberately leaves a running
        // child alive.  Every RunningProcess is owned by one interpreter, so
        // dropping an uninstalled runtime after a later setup error -- or
        // dropping the interpreter itself -- must terminate and reap it.
        //
        // This returning owner must not leave children or zombies behind
        // in an embedding process. Hangup goes first, followed by bounded
        // termination/reaping. The process-owning CLI instead uses
        // hang_up_for_process_exit and disarms this guard, matching GNU.
        // Reaping here proceeds in a bounded order: the terminal's master ends
        // close before the wait, so a child stuck on the terminal (a REPL
        // reading its input, output nobody drains any more) is released,
        // and the wait is bounded -- a child not reaped by then is left to
        // the init process, as GNU leaves every child.  A Darwin run of
        // python-tests.el sat in an unbounded wait here, the terminal still
        // open, for the harness's whole timeout.
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let pid = self.child.id() as libc::pid_t;
            let mut group = pid;
            if let Some(input) = self.pty_input.as_ref() {
                let mut foreground_group: libc::pid_t = -1;
                // SAFETY: input is a live PTY descriptor and ioctl writes one
                // pid_t into initialized caller-owned storage.
                if unsafe {
                    libc::ioctl(
                        input.as_raw_fd(),
                        libc::TIOCGPGRP,
                        &mut foreground_group as *mut libc::pid_t,
                    )
                } == 0
                    && foreground_group > 0
                {
                    group = foreground_group;
                }
            }
            if let Ok(None) = self.child.try_wait() {
                // SAFETY: a signal to the child's own process group, which
                // `setsid' made it lead, or the terminal's foreground group
                // when present; the pid is this Child's, unreaped.
                unsafe {
                    libc::kill(-group, libc::SIGHUP);
                }
            }
        }
        drop(self.pty_input.take());
        drop(self.pty_output.take());
        match self.child.try_wait() {
            Ok(Some(_)) => return,
            // The Unix status pump uses waitpid directly so it can observe
            // stop/continue transitions.  ECHILD here means that pump has
            // already reaped this PID; never signal a potentially reused PID.
            Err(error) if error.raw_os_error() == Some(libc::ECHILD) => return,
            Ok(None) | Err(_) => {}
        }
        let _ = self.child.kill();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        #[cfg(unix)]
        let mut reaped = || self.child.try_wait_polling();
        #[cfg(not(unix))]
        let mut reaped = || self.child.try_wait();
        while let Ok(None) = reaped() {
            if std::time::Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
}

impl std::fmt::Debug for RunningProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunningProcess").finish_non_exhaustive()
    }
}

/// process.c's process_tick: incremented for each change of a process's
/// status, which then holds it as its tick.
static PROCESS_TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// ++process_tick.
pub(crate) fn next_process_tick() -> u64 {
    PROCESS_TICK.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
}

/// process_tick now.
pub(crate) fn current_process_tick() -> u64 {
    PROCESS_TICK.load(std::sync::atomic::Ordering::Relaxed)
}

/// gnutls.h's gnutls_initstage_t stages.
pub(crate) const GNUTLS_STAGE_EMPTY: i64 = 0;
pub(crate) const GNUTLS_STAGE_CRED_ALLOC: i64 = 1;
pub(crate) const GNUTLS_STAGE_FILES: i64 = 2;
pub(crate) const GNUTLS_STAGE_CALLBACKS: i64 = 3;
pub(crate) const GNUTLS_STAGE_INIT: i64 = 4;
pub(crate) const GNUTLS_STAGE_PRIORITY: i64 = 5;
pub(crate) const GNUTLS_STAGE_CRED_SET: i64 = 6;
pub(crate) const GNUTLS_STAGE_TRANSPORT_POINTERS_SET: i64 = 7;
pub(crate) const GNUTLS_STAGE_HANDSHAKE_TRIED: i64 = 8;
pub(crate) const GNUTLS_STAGE_READY: i64 = 9;
/// gnutls.h's error codes the transport tells apart.
const GNUTLS_E_AGAIN: std::ffi::c_int = -28;
const GNUTLS_E_LARGE_PACKET: std::ffi::c_int = -7;
const GNUTLS_E_PUSH_ERROR: std::ffi::c_int = -53;
const GNUTLS_E_PREMATURE_TERMINATION: std::ffi::c_int = -110;
const GNUTLS_E_WARNING_ALERT_RECEIVED: std::ffi::c_int = -16;
const GNUTLS_E_FATAL_ALERT_RECEIVED: std::ffi::c_int = -12;
/// GNUTLS_E_INTERRUPTED and GNUTLS_E_UNEXPECTED_PACKET_LENGTH as
/// gnutls_record_recv and gnutls_record_send return them (ssize_t).
const GNUTLS_E_INTERRUPTED_LEN: isize = -52;
const GNUTLS_E_UNEXPECTED_PACKET_LENGTH_LEN: isize = -9;

pub(crate) type GnuTlsDeinit = unsafe extern "C" fn(*mut std::ffi::c_void);
pub(crate) type GnuTlsRecordRecv =
    unsafe extern "C" fn(*mut std::ffi::c_void, *mut std::ffi::c_void, usize) -> isize;
pub(crate) type GnuTlsRecordSend =
    unsafe extern "C" fn(*mut std::ffi::c_void, *const std::ffi::c_void, usize) -> isize;
pub(crate) type GnuTlsRecordCheckPending = unsafe extern "C" fn(*mut std::ffi::c_void) -> usize;
pub(crate) type GnuTlsHandshake = unsafe extern "C" fn(*mut std::ffi::c_void) -> std::ffi::c_int;
pub(crate) type GnuTlsBye =
    unsafe extern "C" fn(*mut std::ffi::c_void, std::ffi::c_int) -> std::ffi::c_int;
pub(crate) type GnuTlsErrorIsFatal = unsafe extern "C" fn(std::ffi::c_int) -> std::ffi::c_int;
pub(crate) type GnuTlsStrerror = unsafe extern "C" fn(std::ffi::c_int) -> *const std::ffi::c_char;
pub(crate) type GnuTlsAlertGet = unsafe extern "C" fn(*mut std::ffi::c_void) -> std::ffi::c_int;

/// A gnutls.c `message' made where no Lisp may run (in a GnuTLS
/// callback, or in a session's read, write or handshake), which
/// flush_gnutls_log shows before any Lisp runs next.
pub(crate) enum GnuTlsLogEntry {
    /// One whose level was weighed as it was made.
    Shown(Vec<u8>),
    /// emacs_gnutls_handle_error's: its level against
    /// `gnutls-log-level', which no Lisp has changed since.
    AtGlobalLevel(i32, Vec<u8>),
    /// gnutls_audit_log_function's: shown when `gnutls-log-level' is at
    /// least 1.
    Audit(Vec<u8>),
}

static GNUTLS_LOG: std::sync::Mutex<Vec<GnuTlsLogEntry>> = std::sync::Mutex::new(Vec::new());
static GNUTLS_LOG_PENDING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub(crate) fn push_gnutls_log(entry: GnuTlsLogEntry) {
    let mut log = GNUTLS_LOG
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    log.push(entry);
    GNUTLS_LOG_PENDING.store(true, std::sync::atomic::Ordering::Release);
}

/// The messages pushed since the last take, oldest first.
pub(crate) fn take_gnutls_log() -> Vec<GnuTlsLogEntry> {
    if !GNUTLS_LOG_PENDING.load(std::sync::atomic::Ordering::Acquire) {
        return Vec::new();
    }
    let mut log = GNUTLS_LOG
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    GNUTLS_LOG_PENDING.store(false, std::sync::atomic::Ordering::Release);
    std::mem::take(&mut *log)
}

/// gnutls.c:gnutls_log_function2's "gnutls.c: [LEVEL] (Emacs) STRING
/// EXTRA", as GNUTLS_LOG2 makes it.
fn gnutls_log2_text(level: i32, string: &str, extra: &[u8]) -> Vec<u8> {
    let mut text = format!("gnutls.c: [{level}] (Emacs) {string} ").into_bytes();
    text.extend_from_slice(extra);
    text
}

/// gnutls.h:GNUTLS_LOG: gnutls_log_function's "gnutls.c: [LEVEL]
/// (Emacs) STRING" when LEVEL is at most MAX.
pub(crate) fn gnutls_log(level: i32, max: i32, string: &str) {
    if level <= max {
        push_gnutls_log(GnuTlsLogEntry::Shown(
            format!("gnutls.c: [{level}] (Emacs) {string}").into_bytes(),
        ));
    }
}

/// gnutls.h:GNUTLS_LOG2: gnutls_log_function2 of STRING and EXTRA when
/// LEVEL is at most MAX.
pub(crate) fn gnutls_log2(level: i32, max: i32, string: &str, extra: &[u8]) {
    if level <= max {
        push_gnutls_log(GnuTlsLogEntry::Shown(gnutls_log2_text(
            level, string, extra,
        )));
    }
}

/// gnutls.h:GNUTLS_LOG2i: "gnutls.c: [LEVEL] STRING EXTRA" when LEVEL is
/// at most MAX.
pub(crate) fn gnutls_log2i(level: i32, max: i32, string: &str, extra: i32) {
    if level <= max {
        push_gnutls_log(GnuTlsLogEntry::Shown(
            format!("gnutls.c: [{level}] {string} {extra}").into_bytes(),
        ));
    }
}

/// GNUTLS_LOG2 against `gnutls-log-level', emacs_gnutls_handle_error's
/// MAX_LOG_LEVEL.
fn gnutls_log2_global(level: i32, string: &str, extra: &[u8]) {
    push_gnutls_log(GnuTlsLogEntry::AtGlobalLevel(
        level,
        gnutls_log2_text(level, string, extra),
    ));
}

fn gnutls_c_text(pointer: *const std::ffi::c_char) -> Option<Vec<u8>> {
    // SAFETY: GnuTLS's names and error strings are null or static
    // NUL-terminated strings.
    (!pointer.is_null()).then(|| {
        unsafe { std::ffi::CStr::from_ptr(pointer) }
            .to_bytes()
            .to_vec()
    })
}

pub(crate) struct GnuTlsSessionApi {
    pub(crate) session_deinit: GnuTlsDeinit,
    pub(crate) credential_deinit: GnuTlsDeinit,
    pub(crate) record_recv: GnuTlsRecordRecv,
    pub(crate) record_send: GnuTlsRecordSend,
    pub(crate) record_check_pending: GnuTlsRecordCheckPending,
    pub(crate) handshake: GnuTlsHandshake,
    pub(crate) bye: GnuTlsBye,
    pub(crate) error_is_fatal: GnuTlsErrorIsFatal,
    pub(crate) strerror: GnuTlsStrerror,
    pub(crate) alert_get: GnuTlsAlertGet,
    pub(crate) alert_get_name: GnuTlsStrerror,
}

pub(crate) struct ProcessGnuTlsSession {
    // Keep the library alive until every session and credential destructor has
    // run; all stored function pointers belong to this shared library.
    _library: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    state: *mut std::ffi::c_void,
    credential: *mut std::ffi::c_void,
    /// Whether CREDENTIAL is p->gnutls_x509_cred, not p->gnutls_anon_cred.
    credential_is_x509: bool,
    api: GnuTlsSessionApi,
    ready: bool,
}

/// p->gnutls_certificates: the peer's chain gnutls_verify_boot imported,
/// each handle (null where gnutls_x509_crt_init failed) freed with the
/// chain, as gnutls_deinit_certificates frees it.
pub(crate) struct GnuTlsCertificates {
    _library: std::sync::Arc<dyn std::any::Any + Send + Sync>,
    handles: Vec<*mut std::ffi::c_void>,
    deinit: GnuTlsDeinit,
}

impl GnuTlsCertificates {
    pub(crate) fn new(
        library: std::sync::Arc<dyn std::any::Any + Send + Sync>,
        handles: Vec<*mut std::ffi::c_void>,
        deinit: GnuTlsDeinit,
    ) -> Self {
        Self {
            _library: library,
            handles,
            deinit,
        }
    }

    pub(crate) fn handles(&self) -> &[*mut std::ffi::c_void] {
        &self.handles
    }
}

impl Drop for GnuTlsCertificates {
    fn drop(&mut self) {
        for handle in self.handles.drain(..) {
            if !handle.is_null() {
                // SAFETY: Each handle was initialized by gnutls_x509_crt_init
                // and is uniquely owned by this chain.
                unsafe { (self.deinit)(handle) };
            }
        }
    }
}

impl ProcessGnuTlsSession {
    pub(crate) fn new(
        library: std::sync::Arc<dyn std::any::Any + Send + Sync>,
        state: *mut std::ffi::c_void,
        credential: *mut std::ffi::c_void,
        credential_is_x509: bool,
        api: GnuTlsSessionApi,
        ready: bool,
    ) -> Self {
        Self {
            _library: library,
            state,
            credential,
            credential_is_x509,
            api,
            ready,
        }
    }

    /// gnutls.c:emacs_gnutls_record_check_pending: decrypted bytes GnuTLS
    /// holds that no select on the socket would report.
    pub(crate) fn has_pending_records(&self) -> bool {
        // SAFETY: STATE is live until this owner is dropped.
        self.ready && unsafe { (self.api.record_check_pending)(self.state) } > 0
    }

    /// One gnutls_handshake: 0 once the negotiation is done, which makes
    /// the session READY, else GnuTLS's error, which
    /// emacs_gnutls_handle_error reports; and whether that was fatal.
    pub(crate) fn handshake_step(&mut self) -> (std::ffi::c_int, bool) {
        // SAFETY: STATE is live until this owner is dropped.
        let result = unsafe { (self.api.handshake)(self.state) };
        if result == 0 {
            self.ready = true;
        }
        if result < 0 {
            return (result, self.handle_error(result).0);
        }
        (result, false)
    }

    /// gnutls_error_is_fatal.
    pub(crate) fn error_is_fatal(&self, code: std::ffi::c_int) -> bool {
        // SAFETY: Every C integer is accepted by this classifier.
        unsafe { (self.api.error_is_fatal)(code) != 0 }
    }

    /// gnutls.c:emacs_gnutls_handle_error of CODE: its report against
    /// `gnutls-log-level' ("fatal error:" at 1, at 3 for a premature
    /// termination; else "retry:" at 3 for GNUTLS_E_AGAIN, then
    /// "non-fatal error:" at 1; and a received alert's name at 0 when it
    /// was fatal, else at 1); whether CODE is fatal (its 0), and the
    /// errno it sets: EAGAIN for GNUTLS_E_AGAIN, EMSGSIZE for a large
    /// packet or a push error, ECONNRESET for a premature termination
    /// (each when not fatal), else EINVAL.
    fn handle_error(&self, code: std::ffi::c_int) -> (bool, i32) {
        // SAFETY: gnutls_strerror takes any code.
        let text = gnutls_c_text(unsafe { (self.api.strerror)(code) })
            .unwrap_or_else(|| b"unknown".to_vec());
        let fatal = self.error_is_fatal(code);
        let mut errno = libc::EINVAL;
        if fatal {
            let level = if code == GNUTLS_E_PREMATURE_TERMINATION {
                3
            } else {
                1
            };
            gnutls_log2_global(level, "fatal error:", &text);
        } else {
            if code == GNUTLS_E_AGAIN {
                gnutls_log2_global(3, "retry:", &text);
            }
            gnutls_log2_global(1, "non-fatal error:", &text);
            errno = match code {
                GNUTLS_E_AGAIN => libc::EAGAIN,
                GNUTLS_E_LARGE_PACKET | GNUTLS_E_PUSH_ERROR => libc::EMSGSIZE,
                GNUTLS_E_PREMATURE_TERMINATION => libc::ECONNRESET,
                _ => libc::EINVAL,
            };
        }
        if code == GNUTLS_E_WARNING_ALERT_RECEIVED || code == GNUTLS_E_FATAL_ALERT_RECEIVED {
            // SAFETY: STATE is live; alert names are static or null.
            let alert = unsafe { (self.api.alert_get)(self.state) };
            let name = gnutls_c_text(unsafe { (self.api.alert_get_name)(alert) })
                .unwrap_or_else(|| b"unknown".to_vec());
            let level = if code == GNUTLS_E_FATAL_ALERT_RECEIVED {
                0
            } else {
                1
            };
            gnutls_log2_global(level, "Received alert: ", &name);
        }
        (fatal, errno)
    }

    /// p->gnutls_x509_cred rather than p->gnutls_anon_cred.
    pub(crate) fn credential_is_x509(&self) -> bool {
        self.credential_is_x509
    }

    /// gnutls.c emacs_gnutls_read: one gnutls_record_recv of at most
    /// NBYTE bytes (retried when interrupted); the bytes it read, or EOF
    /// for a closed peer or a fatal error.
    pub(crate) fn receive(&mut self, nbyte: usize) -> Result<(Vec<u8>, bool), LispError> {
        if !self.ready {
            // gnutls.c:emacs_gnutls_read reports EAGAIN until negotiation
            // is complete. The process event loop owns the handshake and
            // must update initstage and run the open sentinel together.
            return Ok((Vec::new(), false));
        }
        let mut chunk = vec![0_u8; nbyte];
        loop {
            // SAFETY: STATE is live and CHUNK is writable for its full length.
            let result = unsafe {
                (self.api.record_recv)(self.state, chunk.as_mut_ptr().cast(), chunk.len())
            };
            match result {
                0 => return Ok((Vec::new(), true)),
                length if length > 0 => {
                    chunk.truncate(length as usize);
                    return Ok((chunk, false));
                }
                GNUTLS_E_INTERRUPTED_LEN => continue,
                // GNUTLS_E_UNEXPECTED_PACKET_LENGTH: the peer closed the
                // connection, read as 0.
                GNUTLS_E_UNEXPECTED_PACKET_LENGTH_LEN => return Ok((Vec::new(), true)),
                error => {
                    // emacs_gnutls_handle_error: 0 (the end) for a fatal
                    // error, else -1 with its errno, which only EAGAIN
                    // leaves to the next read; wait_reading_process_output
                    // takes any other as the connection's end.
                    let (fatal, errno) = self.handle_error(error as std::ffi::c_int);
                    return Ok((Vec::new(), fatal || errno != libc::EAGAIN));
                }
            }
        }
    }

    /// gnutls.c emacs_gnutls_write: nothing, with EAGAIN, before the
    /// session is READY; else gnutls_record_send (repeated while
    /// interrupted) until INPUT is sent or one fails, whose
    /// emacs_gnutls_handle_error errno comes back with the bytes sent.
    pub(crate) fn send(&mut self, input: &[u8]) -> (usize, i32) {
        if !self.ready {
            return (0, libc::EAGAIN);
        }
        let mut written = 0;
        while written < input.len() {
            let result = loop {
                // SAFETY: STATE is live and the remaining input is borrowed
                // for this call only.
                let result = unsafe {
                    (self.api.record_send)(
                        self.state,
                        input[written..].as_ptr().cast(),
                        input.len() - written,
                    )
                };
                if result != GNUTLS_E_INTERRUPTED_LEN {
                    break result;
                }
            };
            if result < 0 {
                return (written, self.handle_error(result as std::ffi::c_int).1);
            }
            written += result as usize;
        }
        (written, 0)
    }

    pub(crate) fn bye(&mut self, continue_transport: bool) -> std::ffi::c_int {
        // SAFETY: STATE is live.  GnuTLS defines 0 as SHUT_RDWR and 1 as
        // SHUT_WR, matching GNU's CONT mapping.
        unsafe { (self.api.bye)(self.state, if continue_transport { 1 } else { 0 }) }
    }

    pub(crate) fn raw_state(&self) -> *mut std::ffi::c_void {
        self.state
    }
}

impl Drop for ProcessGnuTlsSession {
    fn drop(&mut self) {
        // SAFETY: The constructor receives one live session and one live
        // credential, each uniquely owned and released exactly once here.
        unsafe {
            (self.api.session_deinit)(self.state);
            (self.api.credential_deinit)(self.credential);
        }
    }
}

/// Clone panics on a live TLS session (image-template semantics).
impl Clone for ProcessGnuTlsState {
    fn clone(&self) -> Self {
        if self.session.is_some() || self.certificates.is_some() {
            panic!("image-template clone with a live gnutls session");
        }
        Self {
            initstage: self.initstage,
            session: None,
            certificates: None,
            peer_verification: self.peer_verification,
            extra_peer_verification: self.extra_peer_verification,
            log_level: self.log_level,
            gnutls_p: self.gnutls_p,
            complete_negotiation_p: self.complete_negotiation_p,
            handshakes_tried: self.handshakes_tried,
        }
    }
}

#[derive(Default)]
struct ProcessGnuTlsState {
    initstage: i64,
    session: Option<ProcessGnuTlsSession>,
    /// p->gnutls_certificates, which gnutls_verify_boot stores and
    /// emacs_gnutls_deinit and `gnutls-bye' free.
    certificates: Option<GnuTlsCertificates>,
    /// p->gnutls_peer_verification, which only gnutls_verify_boot sets.
    peer_verification: u32,
    /// p->gnutls_extra_peer_verification: CERTIFICATE_NOT_MATCHING once
    /// a gnutls_verify_boot found the host certificate not matching,
    /// never cleared.
    extra_peer_verification: u32,
    /// p->gnutls_log_level: an integer `:loglevel' of the last
    /// `gnutls-boot' that had one, clipped to an int.
    log_level: i32,
    /// p->gnutls_p: reads and sends go through the session, set by a
    /// non-blocking gnutls_try_handshake or a gnutls_verify_boot that
    /// passed, cleared by emacs_gnutls_deinit.
    gnutls_p: bool,
    /// p->gnutls_complete_negotiation_p: `:complete-negotiation'.
    complete_negotiation_p: bool,
    /// p->gnutls_handshakes_tried: wait_reading_process_output's tries.
    handshakes_tried: u32,
}

/// Image-template clone semantics: an interpreter holding live external
/// resources (child processes, sqlite handles, tree-sitter parsers) is not
/// a valid template; cloning one is a caller bug and panics rather than
/// silently sharing or dropping a live handle.
impl Clone for ProcessHost {
    fn clone(&self) -> Self {
        if self.runtime.is_some() || self.network.is_some() || self.serial.is_some() {
            panic!("image-template clone with a live process runtime");
        }
        Self {
            buffer_id: self.buffer_id,
            status: self.status.clone(),
            pending_status: None,
            traffic_stopped: self.traffic_stopped,
            failed_message: self.failed_message.clone(),
            dns_request: None,
            network_setup: self.network_setup,
            non_blocking_connect_fd: self.non_blocking_connect_fd,
            write_queue: self.write_queue.clone(),
            exit_code: self.exit_code,
            exit_signal: self.exit_signal,
            core_dumped: self.core_dumped,
            os_pid: self.os_pid,
            runtime: None,
            network: None,
            serial: None,
            module_pipe: None,
            pipe_input: None,
            contact_host: self.contact_host.clone(),
            contact_service: self.contact_service,
            remote: self.remote.clone(),
            pending_stdout: self.pending_stdout.clone(),
            pending_stderr: self.pending_stderr.clone(),
            output_delivery_count: self.output_delivery_count,
            gnutls: self.gnutls.clone(),
            // A template's processes have no channel left to read.
            decoder: Default::default(),
            stdout_eof: self.stdout_eof,
            stderr_eof: self.stderr_eof,
            encoder: Default::default(),
            output_to_null: self.output_to_null,
            null_output: None,
            in_alist: self.in_alist,
            childless_pid: self.childless_pid,
            outfd_stale: self.outfd_stale,
            waiting_thread: None,
            read_output_delay: self.read_output_delay,
            read_fd_deleted: self.read_fd_deleted,
        }
    }
}

/// process.h's `struct Lisp_Process', PVEC_PROCESS: a subprocess or a
/// network, serial or pipe connection, its fields in process.h's order.
/// The 21 Lisp words come first, which mark_object traces
/// (PSEUDOVECSIZE (struct Lisp_Process, thread)); then the C part, which
/// keeps at its places the counts and flags process.h keeps there, and,
/// in the word of `dns_request', one pointer to what the process holds
/// of the operating system and what Rust keeps in types larger than
/// GNU's C fields (`ProcessHost').  360 bytes with the header, VECSIZE
/// 45 words, as GNU's.  The object is reached through its handle
/// (`ProcessRef'), whose borrows are the interpreter's.
#[repr(C)]
pub(crate) struct ProcessState {
    /// p->tty_name: the name of the terminal the child was given, kept
    /// after it exits; nil without one.
    tty_name: Value,
    /// p->name: the Lisp string `process-name' returns and Vprocess_alist
    /// pairs the process with.
    name: Value,
    /// p->command: Fmake_process's copy of its `:command' list (nil for
    /// create_pty's and the connections'), which `process-command' answers
    /// but t while a connection is stopped (`traffic_stopped').
    command: Value,
    /// p->filter: `internal-default-process-filter' unless set.
    filter: Value,
    /// p->sentinel: `internal-default-process-sentinel' unless set.
    sentinel: Value,
    /// p->log: a network server's :log function (server connection
    /// events), nil for none.
    log: Value,
    /// p->buffer: nil or the buffer given, which stays the process's
    /// buffer when it is killed.  Its id while it is live is the host
    /// part's `buffer_id' (an id until the buffers' holders hold the
    /// object), never this word.
    buffer: Value,
    /// p->childp: t for a real child process; for a network process the
    /// full keyword contact plist as make-network-process received it,
    /// with :service resolved and :local/:remote address vectors appended
    /// (process-contact with KEY t).
    contact: Value,
    /// p->plist: the process property list (process-put/process-get).
    plist: Value,
    /// p->type: `real', `network', `serial' or `pipe' (`kind').
    process_type: Value,
    /// p->mark: the marker at the end of the process's last output.
    mark: Value,
    /// p->status, of which this word holds what a status carries as a
    /// Lisp object: the data of a (failed DATA) status (an errno,
    /// get_file_errno_data's list, or "Name lookup of HOST failed"), nil
    /// for any other.  `process-exit-status' answers it.  The status
    /// itself, its code and its signal are the host part's `status'.
    status_data: Value,
    /// p->decode_coding_system.
    decoding: Value,
    /// p->decoding_buf: nil; the decoder's carryover is the host part's
    /// `decoder'.
    decoding_buf: Value,
    /// p->encode_coding_system.
    encoding: Value,
    /// p->encoding_buf: nil; the host part's `encoder'.
    encoding_buf: Value,
    /// p->write_queue: nil; what send_process has yet to write is the
    /// host part's `write_queue'.
    write_queue_list: Value,
    /// p->gnutls_cred_type: nil; the session holds its credential.
    gnutls_cred_type: Value,
    /// p->gnutls_boot_parameters: `gnutls-boot''s parameters, which
    /// gnutls_try_handshake reads once the connection is made.
    gnutls_boot_parameters: Value,
    /// p->stderrproc: the pipe process receiving this child's standard
    /// error (`:stderr'), nil for none.
    stderrproc: Value,
    /// p->thread: the thread whose event loop owns this process's
    /// descriptors; nil means any thread may service it.
    thread: Value,
    /// pid and infd: the host part's `os_pid', `childless_pid' and
    /// channels.
    _pid_infd: [i32; 2],
    /// p->nbytes_read: what read_process_output has read from the
    /// process's channel.
    nbytes_read: u64,
    /// outfd and open_fd: the host part's channels.
    _fds: [i32; 8],
    /// p->tick: the process_tick of its last change of status.
    tick: u64,
    /// p->update_tick: the tick status_notify last reported.
    update_tick: u64,
    /// decoding_carryover and read_output_delay: the host part's
    /// `decoder' and `read_output_delay'.
    _carryover_delay: [i32; 2],
    /// p->adaptive_read_buffering: 0, 1 (t) or 2 (another non-nil value),
    /// as `process-adaptive-read-buffering' was when Fmake_process or
    /// Fmake_pipe_process made the process; 0 for any other.
    adaptive_read_buffering: u8,
    /// p->read_output_skip.
    read_output_skip: bool,
    _bits: [u8; 6],
    /// p->readmax: `read-process-output-max' when the process was made,
    /// the most one read takes.
    readmax: usize,
    /// p->kill_without_query: the inverse of `process-query-on-exit-flag'.
    kill_without_query: bool,
    /// p->pty_in and p->pty_out: which of the child's streams use the
    /// terminal `tty_name' names.
    pty_in: bool,
    pty_out: bool,
    /// p->inherit_coding_system_flag.  This is independent from the
    /// process coding pair and can be toggled after process creation.
    inherit_coding_system_flag: bool,
    /// alive, raw_status_new, is_non_blocking_client, is_server,
    /// raw_status, backlog, port and socktype: the host part's.
    _status: [i32; 5],
    /// dns_request: the host part, owned by the object (sweep_vectors'
    /// cleanup_vector frees it, as alloc.c frees a font's driver data).
    /// One pointer for the Rust types that own the process's operating
    /// system handles, which are dropped, not freed by hand.
    host: Box<ProcessHost>,
    /// gnutls_initstage to gnutls_complete_negotiation_p: the host part's
    /// `gnutls', the session's handles among them.
    _gnutls: [usize; 8],
}

/// PSEUDOVECSIZE (struct Lisp_Process, thread).
const PROCESS_LISP_WORDS: usize = (std::mem::offset_of!(ProcessState, thread)
    + std::mem::size_of::<usize>())
    / std::mem::size_of::<usize>();

// process.h's layout, as gdb's `ptype /o struct Lisp_Process' gives it in
// the configured GNU build, counted from the vector header.
const _: () = {
    use std::mem::{offset_of, size_of};
    const HEADER: usize = size_of::<crate::lisp::alloc::VectorHeader>();
    assert!(offset_of!(ProcessState, tty_name) + HEADER == 8);
    assert!(offset_of!(ProcessState, name) + HEADER == 16);
    assert!(offset_of!(ProcessState, command) + HEADER == 24);
    assert!(offset_of!(ProcessState, filter) + HEADER == 32);
    assert!(offset_of!(ProcessState, sentinel) + HEADER == 40);
    assert!(offset_of!(ProcessState, log) + HEADER == 48);
    assert!(offset_of!(ProcessState, buffer) + HEADER == 56);
    assert!(offset_of!(ProcessState, contact) + HEADER == 64);
    assert!(offset_of!(ProcessState, plist) + HEADER == 72);
    assert!(offset_of!(ProcessState, process_type) + HEADER == 80);
    assert!(offset_of!(ProcessState, mark) + HEADER == 88);
    assert!(offset_of!(ProcessState, status_data) + HEADER == 96);
    assert!(offset_of!(ProcessState, decoding) + HEADER == 104);
    assert!(offset_of!(ProcessState, decoding_buf) + HEADER == 112);
    assert!(offset_of!(ProcessState, encoding) + HEADER == 120);
    assert!(offset_of!(ProcessState, encoding_buf) + HEADER == 128);
    assert!(offset_of!(ProcessState, write_queue_list) + HEADER == 136);
    assert!(offset_of!(ProcessState, gnutls_cred_type) + HEADER == 144);
    assert!(offset_of!(ProcessState, gnutls_boot_parameters) + HEADER == 152);
    assert!(offset_of!(ProcessState, stderrproc) + HEADER == 160);
    assert!(offset_of!(ProcessState, thread) + HEADER == 168);
    assert!(offset_of!(ProcessState, _pid_infd) + HEADER == 176);
    assert!(offset_of!(ProcessState, nbytes_read) + HEADER == 184);
    assert!(offset_of!(ProcessState, _fds) + HEADER == 192);
    assert!(offset_of!(ProcessState, tick) + HEADER == 224);
    assert!(offset_of!(ProcessState, update_tick) + HEADER == 232);
    assert!(offset_of!(ProcessState, _carryover_delay) + HEADER == 240);
    assert!(offset_of!(ProcessState, adaptive_read_buffering) + HEADER == 248);
    assert!(offset_of!(ProcessState, read_output_skip) + HEADER == 249);
    assert!(offset_of!(ProcessState, readmax) + HEADER == 256);
    assert!(offset_of!(ProcessState, kill_without_query) + HEADER == 264);
    assert!(offset_of!(ProcessState, pty_in) + HEADER == 265);
    assert!(offset_of!(ProcessState, pty_out) + HEADER == 266);
    assert!(offset_of!(ProcessState, inherit_coding_system_flag) + HEADER == 267);
    assert!(offset_of!(ProcessState, _status) + HEADER == 268);
    assert!(offset_of!(ProcessState, host) + HEADER == 288);
    assert!(offset_of!(ProcessState, _gnutls) + HEADER == 296);
    assert!(HEADER + size_of::<ProcessState>() == 360);
    assert!(PROCESS_LISP_WORDS == 21);
};

impl crate::lisp::alloc::vectors::Vectorlike for ProcessState {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::Process;
    const LISP_SLOTS: usize = PROCESS_LISP_WORDS;
}

impl ProcessState {
    /// make_process's process named NAME of TYPE (`real', `network',
    /// `serial' or `pipe'): status `run', its MARK, the thread THREAD,
    /// filter and sentinel the default ones, every other Lisp word nil,
    /// `read-process-output-max' READMAX, and HOST its host part.
    fn new(
        name: Value,
        process_type: Value,
        mark: Value,
        thread: Value,
        readmax: usize,
        host: ProcessHost,
    ) -> Self {
        Self {
            tty_name: Value::Nil,
            name,
            command: Value::Nil,
            filter: Value::symbol("internal-default-process-filter"),
            sentinel: Value::symbol("internal-default-process-sentinel"),
            log: Value::Nil,
            buffer: Value::Nil,
            contact: Value::Nil,
            plist: Value::Nil,
            process_type,
            mark,
            status_data: Value::Nil,
            decoding: Value::Nil,
            decoding_buf: Value::Nil,
            encoding: Value::Nil,
            encoding_buf: Value::Nil,
            write_queue_list: Value::Nil,
            gnutls_cred_type: Value::Nil,
            gnutls_boot_parameters: Value::Nil,
            stderrproc: Value::Nil,
            thread,
            _pid_infd: [0; 2],
            nbytes_read: 0,
            _fds: [0; 8],
            tick: 0,
            update_tick: 0,
            _carryover_delay: [0; 2],
            adaptive_read_buffering: 0,
            read_output_skip: false,
            _bits: [0; 6],
            readmax,
            kill_without_query: false,
            pty_in: false,
            pty_out: false,
            inherit_coding_system_flag: false,
            _status: [0; 5],
            host: Box::new(host),
            _gnutls: [0; 8],
        }
    }

    /// A process as dump_nilled_pseudovec writes it: every Lisp word nil
    /// and the C part zero, its host part holding nothing.
    pub(crate) fn nilled() -> Self {
        Self {
            filter: Value::Nil,
            sentinel: Value::Nil,
            ..Self::new(
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                0,
                ProcessHost {
                    in_alist: false,
                    ..ProcessHost::new(ProcessStatus::Run)
                },
            )
        }
    }

    /// The kind p->type names: NETCONN_P, SERIALCONN_P and PIPECONN_P
    /// test it, and a process none of them is reads as real.
    fn kind(&self) -> ProcessKind {
        match self.process_type.kind() {
            Kind::Symbol(symbol) if symbol.is(cached_symbol!("network")) => ProcessKind::Network,
            Kind::Symbol(symbol) if symbol.is(cached_symbol!("serial")) => ProcessKind::Serial,
            Kind::Symbol(symbol) if symbol.is(cached_symbol!("pipe")) => ProcessKind::Pipe,
            _ => ProcessKind::Real,
        }
    }

    /// p->filter, None for `internal-default-process-filter', which the
    /// event pump runs without calling it.
    fn filter(&self) -> Option<Value> {
        default_function(
            self.filter,
            cached_symbol!("internal-default-process-filter"),
        )
    }

    /// p->sentinel, None for `internal-default-process-sentinel'.
    fn sentinel(&self) -> Option<Value> {
        default_function(
            self.sentinel,
            cached_symbol!("internal-default-process-sentinel"),
        )
    }

    /// p->log, None for nil.
    fn log(&self) -> Option<Value> {
        (!self.log.is_nil()).then_some(self.log)
    }

    /// p->mark's marker (XMARKER (p->mark)); none for a nilled process.
    fn mark_marker(&self) -> Option<crate::lisp::types::MarkerRef> {
        match self.mark.kind() {
            Kind::Marker(marker) => Some(marker),
            _ => None,
        }
    }

    /// What the sweep does to the operating system before it drops the
    /// host part of a process nothing reaches: nothing but the closing of
    /// the descriptors the drop does.  alloc.c's cleanup_vector has no
    /// PVEC_PROCESS arm, so GNU never signals or waits for the child of a
    /// collected process (status_notify takes a process off
    /// Vprocess_alist when a write or read fails while its child runs
    /// on), and neither does this sweep: the runtime's terminate-on-drop
    /// (an embedding's end of the children it owns) is disarmed, and no
    /// signal, wait, allocation or Lisp happens here.  The child is left
    /// as GNU leaves it, but for one thing nothing Lisp sees can tell: a
    /// child handle_child_signal watches is put on deleted_pid_list,
    /// without a signal, as Fdelete_process's record_deleted_pid puts one
    /// (`SpawnedChild::give_watched_child_to_reaper'), so the handler,
    /// which reaps it at its end either way, also frees its slot; GNU's
    /// pid, on neither of handle_child_signal's lists, stays a zombie.
    /// That is better in every respect: no zombie and no slot held for
    /// good, and no signal or wait either way.
    pub(crate) fn release_for_sweep(&mut self) {
        if let Some(runtime) = self.host.runtime.as_mut() {
            runtime.terminate_on_drop = false;
            #[cfg(unix)]
            runtime.child.give_watched_child_to_reaper();
        }
    }

    /// The Lisp words, in process.h's order (mark_vectorlike's).
    #[cfg(test)]
    fn lisp_words(&self) -> [Value; PROCESS_LISP_WORDS] {
        [
            self.tty_name,
            self.name,
            self.command,
            self.filter,
            self.sentinel,
            self.log,
            self.buffer,
            self.contact,
            self.plist,
            self.process_type,
            self.mark,
            self.status_data,
            self.decoding,
            self.decoding_buf,
            self.encoding,
            self.encoding_buf,
            self.write_queue_list,
            self.gnutls_cred_type,
            self.gnutls_boot_parameters,
            self.stderrproc,
            self.thread,
        ]
    }
}

#[cfg(test)]
impl ProcessState {
    /// The image template's copy of the process: its C part and its host
    /// part (whose clone panics on a live child or channel), its Lisp
    /// words nil until the copier sets them.
    fn template_copy(&self) -> ProcessRef {
        ProcessRef::allocate(Self {
            nbytes_read: self.nbytes_read,
            tick: self.tick,
            update_tick: self.update_tick,
            adaptive_read_buffering: self.adaptive_read_buffering,
            read_output_skip: self.read_output_skip,
            kill_without_query: self.kill_without_query,
            pty_in: self.pty_in,
            pty_out: self.pty_out,
            inherit_coding_system_flag: self.inherit_coding_system_flag,
            ..Self::new(
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                self.readmax,
                (*self.host).clone(),
            )
        })
    }
}

#[cfg(test)]
impl ProcessRef {
    /// The copier's store of the copied Lisp words WORDS.
    fn set_lisp_words(self, words: [Value; PROCESS_LISP_WORDS]) {
        // SAFETY: the copier's own new object, which nothing else reads.
        let process = unsafe { &mut *self.as_ptr() };
        [
            process.tty_name,
            process.name,
            process.command,
            process.filter,
            process.sentinel,
            process.log,
            process.buffer,
            process.contact,
            process.plist,
            process.process_type,
            process.mark,
            process.status_data,
            process.decoding,
            process.decoding_buf,
            process.encoding,
            process.encoding_buf,
            process.write_queue_list,
            process.gnutls_cred_type,
            process.gnutls_boot_parameters,
            process.stderrproc,
            process.thread,
        ] = words;
    }
}

/// FUNCTION, None when it is the symbol DEFAULT.
fn default_function(
    function: Value,
    default: crate::lisp::types::symbols::SymbolKey,
) -> Option<Value> {
    match function.kind() {
        Kind::Symbol(symbol) if symbol.is(default) => None,
        _ => Some(function),
    }
}

/// What a process holds outside process.h's fields: its child, its
/// channels and its TLS session, the operating system's handles, and
/// what Rust keeps in types larger than the C fields that hold it in
/// GNU (the status with its addresses, the queues, the coding state).
/// The process object owns it through one pointer (`ProcessState::host').
struct ProcessHost {
    buffer_id: Option<u64>,
    status: ProcessStatus,
    /// p->raw_status with p->raw_status_new: the change of the child's
    /// status handle_child_signal recorded and update_status has not yet
    /// made the status.
    pending_status: Option<threads::ChildStatusEvent>,
    /// GNU reuses p->command = t to stop traffic on connection records.
    /// Keep that flow-control bit separate from the real subprocess argv.
    traffic_stopped: bool,
    /// status_message's "failed with code %s\n" of a (failed DATA) status
    /// whose DATA is no fixnum, Fformat'd when the status was set.
    failed_message: Option<String>,
    /// p->dns_request: a `:nowait' connection's name lookup still pending.
    dns_request: Option<DnsRequest>,
    /// connect_network_socket's settings for a connection.
    network_setup: NetworkSetup,
    /// NON_BLOCKING_CONNECT_FD of the connection's channel: its connect
    /// under way, which wait_reading_process_output's write mask checks
    /// (add_non_blocking_write_fd), until delete_write_fd or
    /// deactivate_process clears it.  Only a live socket has it.
    non_blocking_connect_fd: bool,
    /// p->write_queue: what send_process has yet to write, each entry
    /// the bytes of one batch, the front written first.
    write_queue: std::collections::VecDeque<Vec<u8>>,
    /// Child exit code, or fatal signal number for signaled termination.
    exit_code: Option<i32>,
    /// Fatal signal number when the OS reports signaled termination.
    exit_signal: Option<i32>,
    /// WCOREDUMP of that termination: the third element of GNU's
    /// (signal SIG CORE) status.
    core_dumped: bool,
    /// OS pid retained after the Child handle is reaped; nil for pipe and
    /// network process records.
    os_pid: Option<u32>,
    runtime: Option<RunningProcess>,
    network: Option<NetworkRuntime>,
    serial: Option<SerialRuntime>,
    /// A pipe process's channels (Fmake_pipe_process): the pipe it reads
    /// (READ_FROM_SUBPROCESS, SUBPROCESS_STDOUT), which a module's
    /// `open-channel' writes into, and the one its sends go to
    /// (SUBPROCESS_STDIN, WRITE_TO_SUBPROCESS), which create_process
    /// closes once the process is another's standard error.  That
    /// child is given SUBPROCESS_STDOUT, and the parent's copy closed.
    module_pipe: Option<(std::sync::Arc<fs::File>, Option<fs::File>)>,
    /// A pipe process's SUBPROCESS_STDIN and WRITE_TO_SUBPROCESS, or a
    /// childless pty's slave, when create_pty opens it, and its master.
    pipe_input: Option<(Option<fs::File>, std::sync::Arc<fs::File>)>,
    /// Network :host/:service as given at creation (process-contact).
    contact_host: Option<String>,
    contact_service: Option<i64>,
    /// A server child's peer address (process-contact :remote-ish info
    /// and sentinel event strings).
    remote: Option<String>,
    /// Output drained from the pipes when the child's exit was noticed
    /// before the pump ran; delivered by the next poll so no tail output
    /// is lost (epg reads gpg's final status lines this way).
    pending_stdout: Vec<u8>,
    pending_stderr: Vec<u8>,
    /// Monotonic count of nonempty output deliveries.  A targeted
    /// `accept-process-output' may service other processes while it waits,
    /// but only a change to the requested process satisfies that wait.
    output_delivery_count: u64,
    /// Private GnuTLS setup/session state, separate from the public process
    /// property list just as it is in GNU's `Lisp_Process`.
    gnutls: ProcessGnuTlsState,
    /// proc_decode_coding_system[] for the process's input channel with
    /// p->decoding_buf: the decoder state and carryover one read leaves
    /// the next.
    decoder: crate::lisp::primitives::coding::BlockDecoder,
    /// A read of the output (stderr) pipe found its end, and the decoder's
    /// carryover is yet to be flushed.
    stdout_eof: bool,
    stderr_eof: bool,
    /// proc_encode_coding_system[] for the output channel.
    encoder: crate::lisp::primitives::coding::EncoderSpec,
    /// Fprocess_send_eof reopened the output channel on the null device
    /// (p->outfd): what is sent after the EOF goes nowhere.
    output_to_null: bool,
    /// That null device, open_fd[WRITE_TO_SUBPROCESS], when no channel
    /// slot of the process holds it: a connection's, or a pipe process's
    /// whose writer went to another process's standard error.
    /// deactivate_process closes it.
    null_output: Option<fs::File>,
    /// The process is on Vprocess_alist: remove_process, the unwind of a
    /// make-process or make-pipe-process that signaled, takes it off.
    in_alist: bool,
    /// p->pid of a process without a child: -2 for create_pty's.
    childless_pid: Option<i32>,
    /// create_process closed this `:stderr' pipe process's input but its
    /// p->outfd still names the descriptor: a send is EBADF.
    outfd_stale: bool,
    /// fd_callback_info[p->infd].waiting_thread: the thread whose
    /// wait_reading_process_output put the channel in its select mask,
    /// until that wait ends (clear_waiting_thread_state).
    waiting_thread: Option<ThreadRef>,
    /// p->read_output_delay, in nanoseconds.
    read_output_delay: i64,
    /// delete_read_fd of a childless pty's master after its EIO: the
    /// channel stays open but leaves the select mask.
    read_fd_deleted: bool,
}

impl ProcessHost {
    /// make_process's host part: STATUS, no buffer, channel, child or
    /// TLS session, on Vprocess_alist.
    fn new(status: ProcessStatus) -> Self {
        Self {
            buffer_id: None,
            status,
            pending_status: None,
            traffic_stopped: false,
            failed_message: None,
            dns_request: None,
            network_setup: Default::default(),
            non_blocking_connect_fd: false,
            write_queue: Default::default(),
            exit_code: None,
            exit_signal: None,
            core_dumped: false,
            os_pid: None,
            runtime: None,
            network: None,
            serial: None,
            module_pipe: None,
            pipe_input: None,
            contact_host: None,
            contact_service: None,
            remote: None,
            pending_stdout: Vec::new(),
            pending_stderr: Vec::new(),
            output_delivery_count: 0,
            gnutls: ProcessGnuTlsState::default(),
            decoder: Default::default(),
            stdout_eof: false,
            stderr_eof: false,
            encoder: Default::default(),
            output_to_null: false,
            null_output: None,
            in_alist: true,
            childless_pid: None,
            outfd_stale: false,
            waiting_thread: None,
            read_output_delay: 0,
            read_fd_deleted: false,
        }
    }
}

struct FileNotifyWatch {
    descriptor: Value,
    path: Option<String>,
    flags: Vec<String>,
    callback: Value,
    active: bool,
    backend: FileNotifyBackend,
    fingerprint: Option<FileNotifyFingerprint>,
    directory_snapshot: Option<Vec<FileNotifyDirectoryEntry>>,
    #[cfg(target_os = "macos")]
    host_handle: Option<std::sync::Arc<std::os::fd::OwnedFd>>,
    #[cfg(target_os = "linux")]
    host_watch_descriptor: Option<i32>,
    #[cfg(target_os = "linux")]
    host_mask: u32,
}

/// Image templates may carry inert/remote watches, but sharing a live kernel
/// watch between two interpreters would let either clone consume the other's
/// events and close its descriptors.  Match the live-process clone contract:
/// reject such a template loudly instead of manufacturing independence.
impl Clone for FileNotifyWatch {
    fn clone(&self) -> Self {
        #[cfg(target_os = "macos")]
        if self.host_handle.is_some() {
            panic!("image-template clone with a live kqueue watch");
        }
        #[cfg(target_os = "linux")]
        if self.host_watch_descriptor.is_some() {
            panic!("image-template clone with a live inotify watch");
        }
        Self {
            descriptor: self.descriptor,
            path: self.path.clone(),
            flags: self.flags.clone(),
            callback: self.callback,
            active: self.active,
            backend: self.backend,
            fingerprint: self.fingerprint.clone(),
            directory_snapshot: self.directory_snapshot.clone(),
            #[cfg(target_os = "macos")]
            host_handle: None,
            #[cfg(target_os = "linux")]
            host_watch_descriptor: None,
            #[cfg(target_os = "linux")]
            host_mask: self.host_mask,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FileNotifyBackend {
    /// File-name handlers and the non-kernel compatibility surface use the
    /// kqueue event shape already consumed by filenotify.el.
    SyntheticKqueue,
    #[cfg(target_os = "macos")]
    Kqueue,
    #[cfg(target_os = "linux")]
    Inotify,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
struct FileNotifyHostQueue(std::sync::Arc<std::os::fd::OwnedFd>);

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Clone for FileNotifyHostQueue {
    fn clone(&self) -> Self {
        panic!("image-template clone with a live file-notification queue");
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum FileNotifyFingerprint {
    Missing,
    Present {
        modified: Option<SystemTime>,
        len: u64,
        is_directory: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct FileNotifyDirectoryEntry {
    name: String,
    inode: u64,
    modified: Option<SystemTime>,
    status_changed: Option<(i64, i64)>,
    len: u64,
}

#[derive(Clone)]
struct PendingFileNotification {
    path: String,
    secondary_path: Option<String>,
    action: String,
    callbacks: Vec<(Value, Value)>,
    /// inotify already supplies the complete low-level event, including its
    /// aspect list, basename, and rename cookie.  kqueue notifications are
    /// assembled from the path/action fields above.
    raw_event: Option<Value>,
}

#[derive(Clone, Debug)]
/// fringe.c's fringe_bitmaps[ID] and fringe_faces[ID]: a bitmap is found
/// by the number its symbol's `fringe' property holds.
pub(crate) struct FringeBitmapState {
    pub(crate) id: i64,
    pub(crate) standard: bool,
    pub(crate) definition: Option<Value>,
    pub(crate) face: Value,
}

#[derive(Clone, Debug)]
pub(crate) struct CompositionState {
    pub(crate) components: Value,
    pub(crate) relative: bool,
    pub(crate) width: i64,
}

/// composite.c composition_hash_table's lookup of `composition_states'
/// by their keys' `equal' hashes, built from the states it has not yet
/// seen.
#[derive(Clone, Debug, Default)]
pub(crate) struct CompositionIndex {
    pub(crate) by_hash: HashMap<u32, Vec<usize>>,
    pub(crate) indexed: usize,
}

/// composite.c's glyph-strings for automatic composition: gstring_work,
/// the vector `composition-get-gstring' fills and returns when nothing is
/// cached for the header, kept from call to call (its glyph vectors
/// reused); gstring_work_headers, the headers it reuses for one to eight
/// characters; and gstring_hash_table, the glyph-strings cached by their
/// headers (`equal'), a glyph-string's id its place in the table.
#[derive(Clone, Debug, Default)]
pub(crate) struct GstringCache {
    pub(crate) work: Option<Value>,
    pub(crate) work_headers: Vec<Value>,
    pub(crate) entries: Vec<(Value, Value)>,
    pub(crate) by_hash: HashMap<u32, Vec<usize>>,
}

pub(crate) const LFACE_VECTOR_SIZE: usize = 20;

#[derive(Clone, Debug)]
pub(crate) struct FrameState {
    pub(crate) terminal: Option<crate::lisp::types::TerminalRef>,
    /// frame.h's face_hash_table: the frame's own face definitions, an
    /// `eq' table of each face's symbol to its lface vector.
    pub(crate) face_hash_table: Option<Value>,
    pub(crate) root_window: Option<primitives::WindowRef>,
    pub(crate) selected_window: Option<primitives::WindowRef>,
    pub(crate) minibuffer_window: Option<primitives::WindowRef>,
    pub(crate) old_selected_window: Option<primitives::WindowRef>,
    pub(crate) tty_sized: bool,
    pub(crate) id: u64,
    /// frame.h's text_cols, total_cols and pixel_width, one value on a
    /// text frame (no border, fringe or scroll bar; a one-pixel cell).
    pub(crate) width: i64,
    /// frame.h's pixel_height and total_lines: every line, the menu and
    /// tab bars included.
    pub(crate) height: i64,
    /// frame.h's text_lines (FRAME_LINES): the lines below the bars.
    pub(crate) text_height: i64,
    /// frame.h's menu_bar_lines and tab_bar_lines (FRAME_TOP_MARGIN).
    pub(crate) menu_bar_lines: i64,
    pub(crate) tab_bar_lines: i64,
    /// frame.h's new_width, new_height and new_size_p: a native size
    /// change_frame_size queued for do_pending_window_change (-1 for
    /// none).
    pub(crate) new_width: i64,
    pub(crate) new_height: i64,
    pub(crate) new_size_p: bool,
    /// frame.h's param_alist: the parameters store_frame_param keeps,
    /// newest first (the buffer lists live apart).
    pub(crate) param_alist: Value,
    pub(crate) focus_frame_id: Option<crate::lisp::types::FrameRef>,
    pub(crate) left: i64,
    pub(crate) top: i64,
    pub(crate) window_state_change: bool,
    /// window.c's change_stamp and number_of_windows, as
    /// window_change_record last left them.
    pub(crate) change_stamp: i64,
    pub(crate) number_of_windows: usize,
    pub(crate) after_make_frame: bool,
    pub(crate) pointer_invisible: bool,
    pub(crate) was_invisible: bool,
    /// frame.h's buffer_list and buried_buffer_list, by buffer id: the
    /// buffers selected in the frame, most recent first (record_buffer),
    /// and those buried from it, most recent first
    /// (Fbury_buffer_internal). A killed buffer leaves both
    /// (frames_discard_buffer).
    pub(crate) buffer_list: Vec<u64>,
    pub(crate) buried_buffer_list: Vec<u64>,
    /// frame.h's menu_bar_items: keyboard.c:menu_bar_items' vector of
    /// (KEY NAME DEFS COLUMN) quadruples, the columns display_menu_bar
    /// placed them at (nil before the first update_menu_bar).
    pub(crate) menu_bar_items: Value,
    /// frame.h's redisplay: the frame's windows must all be redisplayed
    /// (fset_redisplay), until redisplay_internal updates it.
    pub(crate) redisplay: bool,
    /// frame.h's face_change: a face definition of the frame changed, so
    /// the next init_iterator on one of its windows frees its realized
    /// faces.
    pub(crate) face_change: bool,
    /// How many times the frame's realized faces were freed
    /// (free_realized_faces), which a cache of them is valid for.
    pub(crate) realized_faces_epoch: u64,
    /// FRAME_FACE_CACHE: the frame's realized faces, by face and
    /// remapping; free_realized_faces empties it.
    pub(crate) face_cache: std::collections::HashMap<String, crate::lisp::primitives::TtyFaceAttrs>,
}

fn empty_lisp_face_vector() -> Value {
    Value::vector(
        std::iter::once(Value::Symbol(cached_symbol!("face").symbol())).chain(std::iter::repeat_n(
            Value::Symbol(cached_symbol!("unspecified").symbol()),
            LFACE_VECTOR_SIZE - 1,
        )),
    )
}

/// The `default' face of a text frame as xfaces.c:realize_default_face
/// completes it: one "default" string for the family and foundry, a
/// normal width, weight and slant, a height of 1, the unspecified
/// colors and every flag, the stipple and the fontset nil (the font,
/// inheritance and distant foreground stay unspecified).
fn tty_default_lisp_face_vector() -> Value {
    let mut attributes =
        vec![Value::Symbol(cached_symbol!("unspecified").symbol()); LFACE_VECTOR_SIZE];
    attributes[0] = Value::Symbol(cached_symbol!("face").symbol());
    let family = Value::String("default".into());
    attributes[1] = family;
    attributes[2] = family;
    for index in [3, 5, 6] {
        attributes[index] = Value::symbol("normal");
    }
    attributes[4] = Value::Integer(1);
    attributes[9] = Value::String("unspecified-fg".into());
    attributes[10] = Value::String("unspecified-bg".into());
    for index in [7, 8, 11, 12, 13, 14, 17, 19] {
        attributes[index] = Value::Nil;
    }
    Value::vector(attributes)
}

type BufferLocalBindings = HashMap<u64, LocalCells, crate::lisp::types::IdentityBuildHasher>;

#[derive(Clone, Debug, Default)]
pub(crate) struct MinibufferRuntimeState {
    active_buffer_id: Option<u64>,
    /// minibuf.c's minibuf_window while the read is active.
    active_window: Option<primitives::WindowRef>,
    activation_id: Option<u64>,
    depth: usize,
    prompt: Option<String>,
    /// The command loop level each active minibuffer was read from, the
    /// outermost first.
    command_loop_levels: Vec<usize>,
}

/// The interpreter state: holds the global environment, the current buffer,
/// and ERT test results.
/// Issue #11: a graph-preserving deep copy of every Lisp value reachable
/// from an image-template interpreter.  `Interpreter::clone' copies the
/// host-side tables but SHARES the Rc value graphs, so interior mutation
/// (setcar on a preloaded list, put-text-property on a preloaded string, a
/// closure environment assignment) would bleed between the template and
/// its clones -- the eval_02 validation run caught exactly that.  The
/// copier rebuilds each mutable node once (memo per Rc identity, so
/// sharing *inside* the clone is preserved) and leaves immutable
/// representations (pure strings and big integers) shared. Symbols are
/// relocated with their mutable name strings into the clone's own obarray.
#[cfg(test)]
struct ImageGraphCopier {
    symbols: std::collections::HashMap<usize, SymbolName>,
    cons: std::collections::HashMap<usize, Value>,
    vectors: std::collections::HashMap<usize, Value>,
    strings: std::collections::HashMap<usize, Value>,
    lambdas: std::collections::HashMap<usize, Value>,
    records: std::collections::HashMap<usize, Value>,
    finalizers: std::collections::HashMap<usize, Value>,
    buffers: std::collections::HashMap<usize, Value>,
    markers: std::collections::HashMap<usize, Value>,
    overlays: std::collections::HashMap<usize, Value>,
    terminals: std::collections::HashMap<usize, Value>,
    frame_objects: std::collections::HashMap<usize, Value>,
    positioned_symbols: std::collections::HashMap<usize, Value>,
    hash_tables: Vec<crate::lisp::types::HashTableRef>,
}

#[cfg(test)]
impl ImageGraphCopier {
    fn new() -> Self {
        Self {
            symbols: Default::default(),
            cons: Default::default(),
            vectors: Default::default(),
            strings: Default::default(),
            lambdas: Default::default(),
            records: Default::default(),
            finalizers: Default::default(),
            buffers: Default::default(),
            markers: Default::default(),
            overlays: Default::default(),
            terminals: Default::default(),
            frame_objects: Default::default(),
            positioned_symbols: Default::default(),
            hash_tables: Vec::new(),
        }
    }

    fn copy_symbol(&mut self, symbol: SymbolName) -> SymbolName {
        // lispsym's nil and t are the process's, which the copy's obarray
        // files as its own (`symbols::define_lispsym').
        if symbol.cell().is_c_symbol() {
            return symbol;
        }
        if let Some(copied) = self.symbols.get(&symbol.identity_ptr()) {
            return *copied;
        }
        // The copy's name is a string from the first, a placeholder until
        // the copied name replaces it.
        let copied = match symbol.cell().interned() {
            crate::lisp::alloc::SymbolInterned::Uninterned => {
                SymbolName::make_symbol(Value::string(""))
            }
            // A private obarray's symbol: the copied obarray's buckets
            // hold the copy.
            crate::lisp::alloc::SymbolInterned::Interned => {
                SymbolName::make_private(Value::string(""))
            }
            crate::lisp::alloc::SymbolInterned::InInitialObarray => {
                SymbolName::intern_str(&symbol.name_text())
            }
        };
        // Record the object before following its name: a name's properties
        // can point back to this symbol, or share any other copied object.
        self.symbols.insert(symbol.identity_ptr(), copied);
        copied.install_copied_name(self.copy(&symbol.lisp_name()));
        if let Some(alias) = symbol.cell().alias() {
            copied.cell().set_alias(self.copy_symbol(alias));
        } else if let Some(fwd @ crate::lisp::alloc::LispFwd::Counter(_)) = symbol.cell().forward()
        {
            // The copy forwards to the same process-wide word; copying its
            // current integer would freeze the counter in the new editor.
            // An editor's own C variables are the copy's: its forwards are
            // made with them (`connect_forwarded_eval_cells').
            copied.cell().forward_to(fwd);
        } else if let Some(value) = symbol.cell().value() {
            copied.cell().set_value(self.copy(&value));
        }
        copied.cell().flags.set(symbol.cell().flags.get());
        copied.cell().set_constant(symbol.cell().is_constant());
        copied
            .cell()
            .set_trapped_write(symbol.cell().is_trapped_write());
        copied.cell().set_c_slot(symbol.cell().has_c_slot());
        copied.cell().set_plain_store(symbol.cell().plain_store());
        if symbol.cell().is_builtin() {
            copied.cell().mark_builtin();
        }
        copied
            .cell()
            .function
            .set(self.copy(&symbol.cell().function.get()));
        copied
            .cell()
            .plist
            .set(self.copy(&symbol.cell().plist.get()));
        copied
    }

    fn copy(&mut self, value: &Value) -> Value {
        match value.kind() {
            Kind::Symbol(symbol) => Value::Symbol(self.copy_symbol(symbol)),
            Kind::Cons(_) => self.copy_cons_chain(value),
            Kind::SymbolWithPos(object) => {
                if let Some(copied) = self.positioned_symbols.get(&object.identity()) {
                    return *copied;
                }
                let copied = Value::positioned_symbol(Value::Nil, Value::Integer(0));
                self.positioned_symbols.insert(object.identity(), copied);
                let Kind::SymbolWithPos(copy) = copied.kind() else {
                    unreachable!("positioned symbol allocation")
                };
                copy.initialize(self.copy(&object.symbol()), self.copy(&object.position()));
                copied
            }
            Kind::Frame(frame) => {
                if let Some(copied) = self.frame_objects.get(&frame.identity()) {
                    return *copied;
                }
                let copied =
                    crate::lisp::types::FrameRef::new(frame.name.get(), frame.borrow().clone());
                let value = Value::Frame(copied);
                self.frame_objects.insert(frame.identity(), value);
                copied.name.set(self.copy(&frame.name.get()));
                let mut state = copied.borrow_mut();
                let state = &mut *state;
                for window in [
                    &mut state.root_window,
                    &mut state.selected_window,
                    &mut state.minibuffer_window,
                    &mut state.old_selected_window,
                ] {
                    if let Some(source) = *window {
                        let Some(copied) =
                            primitives::WindowRef::from_value(&self.copy(&source.value()))
                        else {
                            unreachable!()
                        };
                        *window = Some(copied);
                    }
                }
                if let Some(terminal) = state.terminal {
                    let Kind::Terminal(terminal) = self.copy(&Value::Terminal(terminal)).kind()
                    else {
                        unreachable!()
                    };
                    state.terminal = Some(terminal);
                }
                if let Some(target) = state.focus_frame_id {
                    let Kind::Frame(target) = self.copy(&Value::Frame(target)).kind() else {
                        unreachable!()
                    };
                    state.focus_frame_id = Some(target);
                }
                if let Some(table) = state.face_hash_table {
                    state.face_hash_table = Some(self.copy(&table));
                }
                state.param_alist = self.copy(&state.param_alist);
                state.menu_bar_items = self.copy(&state.menu_bar_items);
                value
            }
            Kind::Terminal(terminal) => {
                if let Some(copied) = self.terminals.get(&terminal.identity()) {
                    return *copied;
                }
                let copied =
                    crate::lisp::types::TerminalRef::new(terminal.id, terminal.borrow().clone());
                let value = Value::Terminal(copied);
                self.terminals.insert(terminal.identity(), value);
                {
                    let mut state = copied.borrow_mut();
                    let state = &mut *state;
                    for coding in [
                        &mut state.terminal_coding,
                        &mut state.charset_list_coding,
                        &mut state.keyboard_coding,
                    ]
                    .into_iter()
                    .flatten()
                    {
                        *coding = self.copy_symbol(*coding);
                    }
                }
                for (source, target) in [
                    (&terminal.param_alist, &copied.param_alist),
                    (&terminal.charset_list, &copied.charset_list),
                    (&terminal.selection_alist, &copied.selection_alist),
                    (&terminal.glyph_code_table, &copied.glyph_code_table),
                ] {
                    target.set(self.copy(&source.get()));
                }
                let top = copied.borrow().top_frame;
                if let Some(top) = top {
                    let Kind::Frame(top) = self.copy(&Value::Frame(top)).kind() else {
                        unreachable!()
                    };
                    copied.borrow_mut().top_frame = Some(top);
                }
                // The copy's KBOARD holds copies of the objects.
                let kboard = std::rc::Rc::clone(&copied.borrow().kboard);
                let kboard = kboard.copied(|value| self.copy(value));
                copied.borrow_mut().kboard = std::rc::Rc::new(kboard);
                value
            }
            Kind::Marker(marker) => {
                if let Some(copied) = self.markers.get(&marker.identity()) {
                    return *copied;
                }
                let copied = crate::lisp::types::MarkerRef::new();
                let value = Value::Marker(copied);
                self.markers.insert(marker.identity(), value);
                copied.set_insertion_type(marker.insertion_type());
                if let Some(buffer) = marker.buffer() {
                    let Kind::Buffer(buffer) = self.copy(&Value::Buffer(buffer)).kind() else {
                        unreachable!()
                    };
                    copied.attach(buffer, marker.last_position(), marker.bytepos());
                } else {
                    copied.set_positions(marker.last_position(), marker.bytepos());
                }
                value
            }
            Kind::Overlay(overlay) => {
                if let Some(copied) = self.overlays.get(&overlay.identity()) {
                    return *copied;
                }
                let copied = crate::overlay::OverlayRef::new(
                    overlay.front_advance(),
                    overlay.rear_advance(),
                );
                let value = Value::Overlay(copied);
                self.overlays.insert(overlay.identity(), value);
                let (beg, end) = overlay.bounds();
                copied.restore_bounds(beg, end);
                copied.set_plist(self.copy(&overlay.plist()));
                if let Some(buffer) = overlay.buffer() {
                    let Kind::Buffer(buffer) = self.copy(&Value::Buffer(buffer)).kind() else {
                        unreachable!()
                    };
                    copied.move_to(buffer, beg as usize, end as usize);
                }
                value
            }
            Kind::Buffer(buffer) => {
                if let Some(copied) = self.buffers.get(&buffer.identity()) {
                    return *copied;
                }
                let object =
                    crate::lisp::types::BufferRef::for_restore(buffer.id, buffer.borrow().clone());
                // A killed buffer's copy is killed too.
                object.live.set(buffer.is_live());
                let copied = Value::Buffer(object);
                self.buffers.insert(buffer.identity(), copied);
                object
                    .ts_parser_list
                    .set(self.copy(&buffer.ts_parser_list.get()));
                for (slot, table) in [
                    (&object.syntax_table, &buffer.syntax_table),
                    (&object.category_table, &buffer.category_table),
                    (&object.downcase_table, &buffer.downcase_table),
                    (&object.upcase_table, &buffer.upcase_table),
                    (&object.case_canon_table, &buffer.case_canon_table),
                    (&object.case_eqv_table, &buffer.case_eqv_table),
                ] {
                    slot.set(self.copy(&table.get()));
                }
                if let Some(mark) = buffer.mark_object() {
                    let Kind::Marker(mark) = self.copy(&Value::Marker(mark)).kind() else {
                        unreachable!()
                    };
                    object.borrow_mut().install_mark_object(object, Some(mark));
                }

                object
                    .borrow_mut()
                    .rewrite_lisp_values(&mut |child| self.copy(child));
                for overlay in buffer.borrow().overlays.iter() {
                    let Kind::Overlay(copy) = self.copy(&Value::Overlay(overlay)).kind() else {
                        unreachable!()
                    };
                    // The graph may reach this overlay before its buffer.
                    // Linking here also completes that recursive case.
                    copy.move_to(object, overlay.beg(), overlay.end());
                }
                copied
            }
            Kind::Finalizer(object) => {
                if let Some(copied) = self.finalizers.get(&object.identity()) {
                    return *copied;
                }
                let new_object = crate::lisp::alloc::FinalizerRef::new(Value::Nil);
                let copied = Value::Finalizer(new_object);
                self.finalizers.insert(object.identity(), copied);
                new_object.set_function(self.copy(&object.function()));
                copied
            }
            Kind::CharTable(table) => {
                if let Some(copy) = self.vectors.get(&table.identity()) {
                    return *copy;
                }
                let copy = CharTableRef::new(Value::Nil, Value::Nil, table.extra_count());
                self.vectors
                    .insert(table.identity(), Value::CharTable(copy));
                for (index, value) in table.slots().enumerate() {
                    copy.set_slot(index, self.copy(&value));
                }
                Value::CharTable(copy)
            }
            Kind::SubCharTable(table) => {
                if let Some(copy) = self.vectors.get(&table.identity()) {
                    return *copy;
                }
                let copy = crate::lisp::types::SubCharTableRef::new(
                    table.depth(),
                    table.min_char(),
                    Value::Nil,
                );
                self.vectors
                    .insert(table.identity(), Value::SubCharTable(copy));
                for (index, value) in table.slots().enumerate() {
                    copy.set_slot(index, self.copy(&value));
                }
                Value::SubCharTable(copy)
            }
            Kind::Vector(vector) => {
                if vector.len() == 0 {
                    return *value;
                }
                let key = vector.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let copied = Value::vector(std::iter::repeat_n(Value::Nil, vector.len()));
                self.vectors.insert(key, copied);
                let Kind::Vector(copied_vector) = copied.kind() else {
                    unreachable!("nonempty vector copy has vector storage")
                };
                for (index, slot) in vector.slots().enumerate() {
                    copied_vector.set(index, self.copy(&slot));
                }
                copied
            }
            Kind::HashTable(table) => {
                let identity = table.identity();
                if let Some(value) = self.vectors.get(&identity) {
                    return *value;
                }
                let copy = table.copy();
                let value = Value::HashTable(copy);
                self.vectors.insert(identity, value);
                self.hash_tables.push(copy);
                for (slot, key, entry) in table.entries() {
                    copy.set_key(slot, self.copy(&key));
                    copy.set_value(slot, self.copy(&entry));
                }
                let test = table.test();
                let name = self.copy(&test.name);
                let compare = self.copy(&test.user_compare);
                let hash = self.copy(&test.user_hash);
                copy.set_test(crate::lisp::alloc::vectors::hash_tables::descriptor(
                    name,
                    compare,
                    hash,
                    test.standard_test(),
                    |left, right| left.word() == right.word(),
                ));
                copy.set_mutable(table.is_mutable());
                value
            }
            Kind::StringObject(state) => {
                // Pure strings are immutable and contain no Lisp children;
                // the two permanent empty roots also retain their identities.
                if state.is_pure() || state.is_empty_singleton() {
                    return *value;
                }
                let key = state.identity();
                if let Some(copied) = self.strings.get(&key) {
                    return *copied;
                }
                let copied = Value::StringObject(
                    state
                        .borrow()
                        .copy_without_properties(crate::lisp::alloc::StringAllocation::Restored),
                );
                self.strings.insert(key, copied);
                let mut intervals = state.borrow().props.intervals().cloned();
                if let Some(intervals) = intervals.as_mut() {
                    intervals.rewrite_plists(|plist| self.copy(&plist));
                }
                if let Kind::StringObject(new_state) = copied.kind() {
                    new_state.borrow_mut().props.set(intervals);
                }
                copied
            }
            Kind::NativeCompUnit(unit) => {
                assert!(
                    !unit.is_loaded(),
                    "cannot clone live native relocation pointers"
                );
                let key = unit.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let copy = crate::lisp::types::NativeUnitRef::new();
                let copied = Value::NativeCompUnit(copy);
                self.vectors.insert(key, copied);
                copy.set_fields(unit.fields().map(|field| self.copy(&field)));
                copied
            }
            Kind::NativeFunction(function) => {
                let key = function.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let copy = crate::lisp::types::NativeFunctionRef::new(
                    crate::lisp::alloc::vectors::native_functions::NativeFunctionSpec {
                        target: function.target(),
                        min_args: function.min_args(),
                        max_args: function.max_args_word(),
                        doc: function.doc_index(),
                        name: std::ffi::CString::new(function.name()).expect("valid stored C name"),
                        c_name: std::ffi::CString::new(function.c_name())
                            .expect("valid stored C name"),
                        fields: [Value::Nil; 5],
                    },
                );
                let copied = Value::NativeFunction(copy);
                self.vectors.insert(key, copied);
                copy.set_fields(function.fields().map(|field| self.copy(&field)));
                copied
            }
            Kind::BoolVector(vector) => {
                let key = vector.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let copied = Value::BoolVector(crate::lisp::types::BoolVectorRef::copy(vector));
                self.vectors.insert(key, copied);
                copied
            }
            Kind::LispRecord(record) => {
                let key = record.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let object = LispRecordRef::filled(Value::Nil, record.len() - 1, Value::Nil);
                let copied = Value::LispRecord(object);
                self.vectors.insert(key, copied);
                for (index, field) in record.slots().enumerate() {
                    object.set(index, self.copy(&field));
                }
                copied
            }
            Kind::Obarray(obarray) => {
                // The clone's own private obarray, its buckets copied once
                // it is on record (a bucket's symbol can reach it); the
                // clone's own initial obarray, whose buckets are its
                // editor's.
                use crate::lisp::types::obarray::{Buckets, LispObarray};
                let key = obarray.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                if obarray.is_initial() {
                    let copied = Value::Obarray(LispObarray::initial());
                    self.vectors.insert(key, copied);
                    return copied;
                }
                let object = LispObarray::make(0);
                let copied = Value::Obarray(object);
                self.vectors.insert(key, copied);
                let mut words = Vec::new();
                obarray.each_bucket(|bucket| words.push(*bucket));
                let words: Vec<Value> = words.iter().map(|word| self.copy(word)).collect();
                let buckets: &LispObarray = &obarray;
                let restored = object.restore(buckets.size_bits(), buckets.count(), &words);
                assert!(restored, "a private obarray's buckets copy as buckets");
                copied
            }
            Kind::WindowConfiguration(data) => {
                // The clone's own struct save_window_data, its Lisp
                // fields copied once it is on record.
                use crate::lisp::alloc::vectors::windows::SaveWindowData;
                let key = data.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let nil = || std::cell::Cell::new(Value::Nil);
                let object = SaveWindowData::allocate(SaveWindowData {
                    selected_frame: nil(),
                    current_window: nil(),
                    f_current_buffer: nil(),
                    minibuf_scroll_window: nil(),
                    minibuf_selected_window: nil(),
                    root_window: nil(),
                    focus_frame: nil(),
                    saved_windows: nil(),
                    ..*data
                });
                let copied = Value::WindowConfiguration(object);
                self.vectors.insert(key, copied);
                object.set_lisp_values(data.lisp_values().map(|field| self.copy(&field)));
                copied
            }
            Kind::Thread(thread) => {
                // The clone's own struct thread_state, its Lisp words and
                // all_threads' link copied once it is on record.  A
                // template copied between top-level forms parks no
                // context in any thread (Interpreter's Clone refuses
                // suspended ones).
                let key = thread.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                assert!(
                    thread.with_context(|context| context.is_none()),
                    "a copied thread has no parked context"
                );
                let object = ThreadRef::allocate(threads::ThreadState::new(
                    Value::Nil,
                    Value::Nil,
                    thread.buffer_id.get(),
                ));
                let copied = object.value();
                self.vectors.insert(key, copied);
                for (to, from) in [
                    (&object.m_last_thing_searched, &thread.m_last_thing_searched),
                    (
                        &object.m_saved_last_thing_searched,
                        &thread.m_saved_last_thing_searched,
                    ),
                    (&object.name, &thread.name),
                    (&object.function, &thread.function),
                    (&object.result, &thread.result),
                    (&object.error_symbol, &thread.error_symbol),
                    (&object.error_data, &thread.error_data),
                    (&object.event_object, &thread.event_object),
                ] {
                    to.set(self.copy(&from.get()));
                }
                object.status.set(thread.status.get());
                object.wake_at.set(thread.wake_at.get());
                object
                    .waiting_for_user_input
                    .set(thread.waiting_for_user_input.get());
                if let Some(next) = thread.next_thread.get() {
                    let Kind::Thread(next) = self.copy(&next.value()).kind() else {
                        unreachable!("a thread's copy is a thread");
                    };
                    object.next_thread.set(Some(next));
                }
                copied
            }
            Kind::Mutex(mutex) => {
                let key = mutex.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let owner = mutex.owner.get().map(|owner| {
                    let Kind::Thread(owner) = self.copy(&owner.value()).kind() else {
                        unreachable!("a thread's copy is a thread");
                    };
                    owner
                });
                let object = MutexRef::allocate(threads::LispMutex::new(Value::Nil));
                object.owner.set(owner);
                object.count.set(mutex.count.get());
                let copied = object.value();
                self.vectors.insert(key, copied);
                object.name.set(self.copy(&mutex.name.get()));
                copied
            }
            Kind::CondVar(condvar) => {
                let key = condvar.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let object =
                    CondVarRef::allocate(threads::LispCondVar::new(Value::Nil, Value::Nil));
                let copied = object.value();
                self.vectors.insert(key, copied);
                object.mutex.set(self.copy(&condvar.mutex.get()));
                object.name.set(self.copy(&condvar.name.get()));
                copied
            }
            // Interpreter templates precede module loading, as
            // ModuleState's clone asserts: no module object is copied.
            Kind::ModuleFunction(_) | Kind::UserPtr(_) => {
                panic!("cannot clone a live module object")
            }
            // Nor do they hold a database or a grammar's objects, whose
            // library handles a copy could not share.
            Kind::Sqlite(_) => panic!("image-template clone with a live sqlite object"),
            Kind::TsParser(_) | Kind::TsNode(_) | Kind::TsCompiledQuery(_) => {
                panic!("image-template clone with a live tree-sitter object")
            }
            Kind::Font(font) => {
                // The clone's own font-spec, its properties copied once it
                // is on record.
                let key = font.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let object = crate::lisp::primitives::font::FontRef::make_spec(
                    [Value::Nil; crate::lisp::primitives::font::FONT_SPEC_MAX],
                );
                let copied = object.value();
                self.vectors.insert(key, copied);
                for index in 0..crate::lisp::primitives::font::FONT_SPEC_MAX {
                    object.set_prop(index, self.copy(&font.prop(index)));
                }
                copied
            }
            Kind::Process(process) => {
                // The clone's own struct Lisp_Process: its C part and its
                // host part copied (a live child or channel panics there),
                // its Lisp words copied once the object is on record (a
                // process can reach itself through its plist).
                let key = process.identity();
                if let Some(copied) = self.vectors.get(&key) {
                    return *copied;
                }
                let object = process.object().template_copy();
                let copied = object.value();
                self.vectors.insert(key, copied);
                let words = process.object().lisp_words().map(|word| self.copy(&word));
                object.set_lisp_words(words);
                copied
            }
            Kind::Window(window) => {
                // The clone's own window; its Lisp fields copied after the
                // window is on record (a window reaches itself through its
                // frame and its siblings).
                let key = window.identity();
                if let Some(copied) = self.records.get(&key) {
                    return *copied;
                }
                let copied_window = crate::lisp::types::WindowObjectRef::new();
                let copied = Value::Window(copied_window);
                self.records.insert(key, copied);
                copied_window.set_use_time(window.use_time());
                copied_window.set_sequence_number(window.sequence_number());
                copied_window.set_change_stamp(window.change_stamp());
                copied_window.set_pixel_left(window.pixel_left());
                copied_window.set_pixel_top(window.pixel_top());
                copied_window.set_left_col(window.left_col());
                copied_window.set_top_line(window.top_line());
                copied_window.set_pixel_width(window.pixel_width());
                copied_window.set_pixel_height(window.pixel_height());
                copied_window.set_old_pixel_width(window.old_pixel_width());
                copied_window.set_old_pixel_height(window.old_pixel_height());
                copied_window.set_old_body_pixel_width(window.old_body_pixel_width());
                copied_window.set_old_body_pixel_height(window.old_body_pixel_height());
                copied_window.set_total_cols(window.total_cols());
                copied_window.set_total_lines(window.total_lines());
                copied_window.set_hscroll(window.hscroll());
                copied_window.set_min_hscroll(window.min_hscroll());
                copied_window.set_last_modified(window.last_modified());
                copied_window.set_last_overlay_modified(window.last_overlay_modified());
                copied_window.set_last_point(window.last_point());
                copied_window.set_column_number_displayed(window.column_number_displayed());
                copied_window.set_left_margin_cols(window.left_margin_cols());
                copied_window.set_right_margin_cols(window.right_margin_cols());
                copied_window.set_window_end_pos(window.window_end_pos());
                copied_window.set_mini(window.mini());
                copied_window.set_horizontal(window.horizontal());
                copied_window.set_update_mode_line(window.update_mode_line());
                copied_window.set_last_had_star(window.last_had_star());
                copied_window.set_start_at_line_beg(window.start_at_line_beg());
                copied_window.set_force_start(window.force_start());
                copied_window.set_optional_new_start(window.optional_new_start());
                copied_window.set_cursor_off_p(window.cursor_off_p());
                copied_window.set_window_end_valid(window.window_end_valid());
                copied_window.set_redisplay(window.redisplay());
                copied_window.set_suspend_auto_hscroll(window.suspend_auto_hscroll());
                copied_window.set_base_line_number(window.base_line_number());
                copied_window.set_base_line_pos(window.base_line_pos());
                copied_window.copy_display_fields(&window);
                copied_window.set_lisp_values(window.lisp_values().map(|value| self.copy(&value)));
                copied
            }
            Kind::Closure(lambda) => {
                let key = lambda.identity();
                if let Some(copied) = self.lambdas.get(&key) {
                    return *copied;
                }
                // Publish identity before copying any slot: every slot
                // can reach this closure through the stored Lisp graph.
                let copied = Value::Closure(crate::lisp::alloc::ClosureRef::filled(
                    lambda.public_len(),
                    Value::Nil,
                ));
                self.lambdas.insert(key, copied);
                let Kind::Closure(destination) = copied.kind() else {
                    unreachable!()
                };
                for (index, value) in lambda.slots().enumerate() {
                    destination.initialize_slot(index, self.copy(&value));
                }
                copied
            }
            other => other.value(),
        }
    }

    /// Copy a cons chain iteratively along the cdr spine: preloaded lists
    /// run to tens of thousands of elements, far past the stack budget a
    /// naive recursive copy would need.
    fn copy_cons_chain(&mut self, head: &Value) -> Value {
        let mut spine = Vec::new();
        let mut cursor = *head;
        while let Kind::Cons(cell) = cursor.kind() {
            let key = crate::lisp::types::ConsCell::identity(&cell);
            if self.cons.contains_key(&key) {
                break;
            }
            let placeholder = Value::cons(Value::Nil, Value::Nil);
            self.cons.insert(key, placeholder);
            spine.push((cell, placeholder));
            let next = cell.cdr.get();
            cursor = next;
        }
        for (source, copied) in spine.into_iter().rev() {
            let car = source.car.get();
            let cdr = source.cdr.get();
            let copied_car = self.copy(&car);
            let copied_cdr = self.copy(&cdr);
            let Kind::Cons(cell) = copied.kind() else {
                unreachable!("cons placeholder is a cons")
            };
            cell.car.set(copied_car);
            cell.cdr.set(copied_cdr);
        }
        self.copy_known(head)
    }

    fn copy_known(&mut self, value: &Value) -> Value {
        if let Kind::Cons(cell) = value.kind() {
            let key = crate::lisp::types::ConsCell::identity(&cell);
            if let Some(copied) = self.cons.get(&key) {
                return *copied;
            }
        }
        self.copy(value)
    }
}

/// Finding 110: the live-object counts behind `garbage-collect'.
///
/// Allocator books count conses, strings, floats and vector allocations.
/// Migrated pseudovectors include their rounded payload; hash-table arrays
/// and overlay nodes add their actual separately allocated bytes.
///
/// This GNU-compatible collection census is not complete physical memory
/// accounting. Each pseudovector contributes the words of its object,
/// and `intervals' counts property spans rather than GNU interval nodes.
/// Host ownership metadata and process-lifetime hash descriptors are not
/// included in the collection total.
#[derive(Default)]
pub(crate) struct LiveObjectCensus {
    pub(crate) conses: usize,
    pub(crate) symbols: usize,
    pub(crate) strings: usize,
    pub(crate) string_bytes: usize,
    pub(crate) vectors: usize,
    pub(crate) vector_slots: usize,
    pub(crate) floats: usize,
    pub(crate) intervals: usize,
    pub(crate) buffers: usize,
    pub(crate) hash_table_bytes: usize,
    pub(crate) overlay_node_bytes: usize,
    /// gcstat's free counts, as the sweeps count them: the free cells of
    /// the blocks a sweep kept (a wholly free block it gives back is not
    /// counted), and the words of the vector blocks' free runs.
    pub(crate) free: FreeObjectCensus,
}

/// The `garbage-collect' report's free columns, gcstat's
/// `total_free_conses', `total_free_symbols', `total_free_strings',
/// `total_free_vector_slots', `total_free_floats' and
/// `total_free_intervals'.  Intervals are no objects here (a string's or
/// buffer's properties are a sequence of spans), so none is free.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FreeObjectCensus {
    pub(crate) conses: usize,
    pub(crate) symbols: usize,
    pub(crate) strings: usize,
    pub(crate) vector_slots: usize,
    pub(crate) floats: usize,
    pub(crate) intervals: usize,
}

impl FreeObjectCensus {
    /// The counts the sweeps just made: the cons, float and symbol sweeps
    /// keep theirs (gcstat's words, the process's), the string and vector
    /// sweeps return FREE_STRINGS and FREE_VECTOR_SLOTS.
    pub(crate) fn of_sweeps(free_strings: usize, free_vector_slots: usize) -> Self {
        Self {
            conses: crate::lisp::alloc::free_conses(),
            symbols: crate::lisp::alloc::free_symbols(),
            strings: free_strings,
            vector_slots: free_vector_slots,
            floats: crate::lisp::alloc::free_floats(),
            intervals: 0,
        }
    }
}

// alloc.c:total_bytes_of_live_objects, tally_consing and Fgarbage_collect's
// report use the GNU C layouts of the supported 64-bit targets:
// `header_size + word_size' is the size of a one-slot vector row, and a
// symbol or string header is GNU's Lisp_Symbol (48 bytes) or Lisp_String
// (32), not this allocator's cell, so collections fall where GNU's do.
pub(crate) const GNU_CONS_SIZE: usize = 16;
pub(crate) const SYMBOL_SIZE: usize = 48;
pub(crate) const STRING_HEADER_SIZE: usize = 32;
pub(crate) const GNU_VECTOR_SIZE: usize = 16;
pub(crate) const GNU_VECTOR_SLOT_SIZE: usize = 8;
pub(crate) const GNU_FLOAT_SIZE: usize = 8;
pub(crate) const GNU_INTERVAL_SIZE: usize = 56;
pub(crate) const GNU_BUFFER_SIZE: usize = 992;
// Allocator-owned frame, buffer and terminal objects contribute their actual
// rounded cell sizes to vector totals; their typed public rows are additional.

pub(crate) struct LispReachability {
    /// Mark before enqueueing so cycles terminate. Drain every root's reachable
    /// graph before the weak-table fixed point or either heap can be swept.
    /// alloc.c's `mark_stk': the objects marked and not yet traced, copied
    /// as words (an object that holds nothing to trace is marked alone).
    pending: Vec<Value>,
    weak_tables: Vec<crate::lisp::types::HashTableRef>,
    /// The retention pass after the live sets are taken: every slot of
    /// every record is traced, a weak table's actual entries included, so
    /// the objects a never-swept record holds stay allocated.
    retaining: bool,
}

impl LispReachability {
    /// A marker for an interpreter state's roots in the collection under
    /// way.  The marks are on the objects, the process's: a cons, float or
    /// vector in a block is marked in its block's bits, a large vector and
    /// a string by ARRAY_MARK_FLAG in its size word and a symbol by its
    /// gcmarkbit, which the sweeps clear.  The work list and the weak
    /// tables the marker finds are its own.
    pub(crate) fn in_collection() -> Self {
        Self {
            pending: Vec::new(),
            weak_tables: Vec::new(),
            retaining: false,
        }
    }

    /// A collection's mark phase starts (`weak_hash_reachability', which
    /// only the collector runs, and its sweeps follow): no object of the
    /// heap is marked, as the last collection's sweeps left them.
    fn for_collection() -> Self {
        crate::lisp::types::begin_mark_phase();
        Self::in_collection()
    }
}

pub(crate) struct WeakHashReachability {
    pub(crate) tables: Vec<WeakHashTableReachability>,
}

pub(crate) type WeakHashTableReachability = (crate::lisp::types::HashTableRef, Vec<usize>);

impl LispReachability {
    fn contains(&self, value: &Value) -> bool {
        match value.kind() {
            Kind::Nil | Kind::T | Kind::Integer(_) | Kind::Unbound => true,
            Kind::BuiltinFunc(_)
            | Kind::BigInteger(_)
            | Kind::Vector(_)
            | Kind::Closure(_)
            | Kind::NativeFunction(_)
            | Kind::NativeCompUnit(_)
            | Kind::Buffer(_)
            | Kind::Marker(_)
            | Kind::Overlay(_)
            | Kind::HashTable(_)
            | Kind::CharTable(_)
            | Kind::SubCharTable(_)
            | Kind::Frame(_)
            | Kind::Terminal(_)
            | Kind::Obarray(_)
            | Kind::WindowConfiguration(_)
            | Kind::Thread(_)
            | Kind::Mutex(_)
            | Kind::CondVar(_)
            | Kind::Process(_)
            | Kind::ModuleFunction(_)
            | Kind::UserPtr(_)
            | Kind::TsParser(_)
            | Kind::TsNode(_)
            | Kind::TsCompiledQuery(_)
            | Kind::Sqlite(_)
            | Kind::Font(_)
            | Kind::Window(_)
            | Kind::SymbolWithPos(_)
            | Kind::LispRecord(_)
            | Kind::BoolVector(_)
            | Kind::Finalizer(_) => {
                // alloc.c:survives_gc_p's vector_marked_p, whatever the
                // pseudovector's type, and a static subr live.
                // SAFETY: a vectorlike of the heap, the image or the binary.
                unsafe { value.vectorlike_mark() }.is_marked()
            }
            Kind::Float(value) => value.mark_bit().is_marked(),
            Kind::StringObject(value) => value.mark_bit().is_marked(),
            // alloc.c:survives_gc_p tests the symbol's mark. A live owner's
            // obarray marks its symbols; a retired owner's names are not roots.
            Kind::Symbol(symbol) => symbol.is_marked(),
            Kind::Cons(value) => value.mark_bit().is_marked(),
        }
    }

    /// Mark ENV's frames' graphs.  The interpreter is not read: the
    /// trace follows the objects alone, as alloc.c's mark_object does.
    fn mark_env(&mut self, _interp: &Interpreter, env: &Env) {
        self.enqueue_env(env);
        self.trace_pending();
    }

    /// The interpreter environments on the stack: each frame's alist (the
    /// specpdl entries of `internal-interpreter-environment' are roots).
    fn enqueue_env(&mut self, env: &Env) {
        for frame in env {
            self.enqueue(frame.environment());
        }
    }

    /// Mark VALUE's graph.  The interpreter is not read: the trace
    /// follows the objects alone, as alloc.c's mark_object does.
    pub(crate) fn mark(&mut self, _interp: &Interpreter, value: &Value) {
        self.enqueue(value);
        self.trace_pending();
    }

    /// alloc.c:process_mark_stack: pop an object and push what it holds.
    /// Nothing records whether an object was marked: the weak tables'
    /// fixed point asks survives_gc_p before it marks, as fns.c's
    /// sweep_weak_table does.
    fn trace_pending(&mut self) {
        while let Some(value) = self.pending.pop() {
            self.trace_fields(&value);
        }
    }

    /// Mark VALUE's object, and queue it to be traced when it holds
    /// anything: alloc.c's mark_object tests the mark before it looks
    /// inside, so an object reached again (a symbol named by many lists)
    /// costs neither a push nor a pop. Nothing for an immediate.
    #[inline(always)]
    fn enqueue(&mut self, value: &Value) {
        if !self.mark_object(value) {
            return;
        }
        let holds_nothing = match value.kind() {
            Kind::BigInteger(_) | Kind::Float(_) | Kind::Marker(_) => true,
            Kind::StringObject(string) => !string.has_properties_unguarded(),
            _ => false,
        };
        if !holds_nothing {
            self.pending.push(*value);
        }
    }

    /// alloc.c's mark on the object: true when VALUE's object was not yet
    /// marked in this collection.
    #[inline(always)]
    fn mark_object(&mut self, value: &Value) -> bool {
        match value.kind() {
            Kind::Nil | Kind::T | Kind::Integer(_) | Kind::Unbound => false,
            Kind::BuiltinFunc(_)
            | Kind::BigInteger(_)
            | Kind::Vector(_)
            | Kind::Closure(_)
            | Kind::NativeFunction(_)
            | Kind::NativeCompUnit(_)
            | Kind::Buffer(_)
            | Kind::Marker(_)
            | Kind::Overlay(_)
            | Kind::HashTable(_)
            | Kind::CharTable(_)
            | Kind::SubCharTable(_)
            | Kind::Frame(_)
            | Kind::Terminal(_)
            | Kind::Obarray(_)
            | Kind::WindowConfiguration(_)
            | Kind::Thread(_)
            | Kind::Mutex(_)
            | Kind::CondVar(_)
            | Kind::Process(_)
            | Kind::ModuleFunction(_)
            | Kind::UserPtr(_)
            | Kind::TsParser(_)
            | Kind::TsNode(_)
            | Kind::TsCompiledQuery(_)
            | Kind::Sqlite(_)
            | Kind::Font(_)
            | Kind::Window(_)
            | Kind::SymbolWithPos(_)
            | Kind::LispRecord(_)
            | Kind::BoolVector(_)
            | Kind::Finalizer(_) => {
                // alloc.c:process_mark_stack tests vector_marked_p and sets
                // the mark before it reads the pseudovector's type, and
                // vector_marked_p asks pdumper_object_p first: a mapped
                // vector already marked is passed without a read of its
                // header.  A static subr is never marked (mark_object's
                // PVEC_SUBR marks a native one alone).
                // SAFETY: a vectorlike of the heap, the image or the binary.
                unsafe { value.vectorlike_mark() }.mark()
            }
            Kind::Float(value) => value.mark_bit().mark(),
            Kind::StringObject(value) => value.mark_bit().mark(),
            Kind::Symbol(symbol) => symbol.mark(),
            Kind::Cons(value) => value.mark_bit().mark(),
        }
    }

    #[inline(always)]
    fn trace_fields(&mut self, value: &Value) {
        match value.kind() {
            Kind::NativeCompUnit(unit) => {
                for field in unit.fields() {
                    self.enqueue(&field);
                }
            }
            Kind::NativeFunction(function) => {
                for field in function.fields() {
                    self.enqueue(&field);
                }
            }
            Kind::SymbolWithPos(object) => {
                self.enqueue(&object.position());
                self.enqueue(&object.symbol());
            }
            Kind::Symbol(symbol) => {
                // alloc.c:mark_objects traces SYMBOL_NAME and its intervals.
                self.enqueue(&symbol.lisp_name());
                if let Some(root) = symbol.cell().value_or_alias_root() {
                    self.enqueue(&root);
                }
                self.enqueue(&symbol.cell().function.get());
                self.enqueue(&symbol.cell().plist.get());
                // mark_object follows the symbol's obarray chain.
                if let Some(next) = symbol.cell().next.get() {
                    self.enqueue(&Value::Symbol(next));
                }
            }
            Kind::Finalizer(object) => {
                // alloc.c traces the function in the reached object itself.
                // The prev/next links never make other finalizers reachable.
                self.enqueue(&object.function());
            }
            Kind::StringObject(value) => {
                let state = value.borrow();
                if let Some(intervals) = state.props.intervals() {
                    for plist in intervals.plists() {
                        self.enqueue(&plist);
                    }
                }
            }
            Kind::Cons(cell) => {
                // The two words, read in place.
                self.enqueue(&cell.cdr.get());
                self.enqueue(&cell.car.get());
            }
            Kind::Vector(vector) => {
                // Slot by slot, in place; a large vector's size word
                // carries its mark by now (lisp.h's gc_asize).
                for child in vector.gc_slots() {
                    self.enqueue(&child);
                }
            }
            Kind::Closure(lambda) => {
                for value in lambda.slots() {
                    self.enqueue(&value);
                }
            }
            Kind::Buffer(buffer) => {
                // alloc.c:mark_buffer: the buffer's Lisp words (its six
                // char-tables among them) and its base_buffer.
                buffer
                    .borrow()
                    .visit_lisp_values(&mut |child| self.enqueue(child));
                for table in buffer.char_table_words() {
                    self.enqueue(&table);
                }
                if let Some(base) = buffer.base_buffer() {
                    self.enqueue(&Value::Buffer(base));
                }
                // Its ts_parser_list.
                self.enqueue(&buffer.ts_parser_list.get());
            }
            Kind::Terminal(terminal) => {
                terminal.visit_lisp_values(&mut |child| self.enqueue(child));
            }
            Kind::Obarray(obarray) => {
                // mark_object's PVEC_OBARRAY: each bucket's word, whose
                // symbol marks the rest of its chain.
                obarray.each_bucket(|bucket| self.enqueue(bucket));
            }
            Kind::WindowConfiguration(data) => {
                // mark_object's mark_vectorlike: the eight Lisp fields
                // of the struct save_window_data, the saved windows'
                // vector among them.
                for child in data.lisp_values() {
                    self.enqueue(&child);
                }
            }
            Kind::Window(window) => {
                // alloc.c:mark_window: every Lisp word of the window, its
                // three markers, which nothing else holds, among them.
                window.visit_lisp_values(&mut |child| self.enqueue(child));
            }
            Kind::Overlay(overlay) => {
                // alloc.c:mark_overlay traces only the strong plist slot.
                self.enqueue(&overlay.plist());
            }
            Kind::CharTable(table) => {
                for value in table.slots() {
                    self.enqueue(&value);
                }
            }
            Kind::SubCharTable(table) => {
                // alloc.c:mark_char_table skips the packed depth/min_char word.
                for value in table.slots() {
                    self.enqueue(&value);
                }
            }
            Kind::Frame(frame) => {
                self.enqueue(&frame.name.get());
                let state = frame.borrow();
                for window in [
                    state.root_window,
                    state.selected_window,
                    state.minibuffer_window,
                    state.old_selected_window,
                ]
                .into_iter()
                .flatten()
                {
                    self.enqueue(&window.value());
                }
                if let Some(target) = state.focus_frame_id {
                    self.enqueue(&Value::Frame(target));
                }
                if let Some(terminal) = state.terminal {
                    self.enqueue(&Value::Terminal(terminal));
                }
                if let Some(table) = state.face_hash_table {
                    self.enqueue(&table);
                }
                self.enqueue(&state.param_alist);
                self.enqueue(&state.menu_bar_items);
            }
            Kind::HashTable(table) => {
                // alloc.c traces strong arrays in place and defers weak
                // arrays to fns.c's fixed point. Descriptors have their own
                // process-lifetime roots, also visited before this phase.
                if table.weakness() != 0 && !self.retaining {
                    self.weak_tables.push(table);
                } else {
                    for (_, key, value) in table.entries() {
                        self.enqueue(&key);
                        self.enqueue(&value);
                    }
                }
            }
            Kind::LispRecord(record) => {
                for field in record.slots() {
                    self.enqueue(&field);
                }
            }
            // font.h's struct font_spec: its FONT_SPEC_MAX Lisp words, as
            // mark_vectorlike traces a PVEC_FONT's.
            Kind::Font(font) => {
                for prop in font.props() {
                    self.enqueue(&prop);
                }
            }
            // thread.h's three structs, process.h's and emacs-module.c's,
            // which the trace meets rarely: their Lisp words, out of its
            // loop.
            Kind::Thread(_)
            | Kind::Mutex(_)
            | Kind::CondVar(_)
            | Kind::Process(_)
            | Kind::ModuleFunction(_)
            | Kind::TsParser(_)
            | Kind::TsNode(_)
            | Kind::TsCompiledQuery(_) => self.trace_thread_object(value),
            Kind::Nil
            | Kind::T
            | Kind::Integer(_)
            | Kind::BigInteger(_)
            | Kind::Float(_)
            | Kind::BuiltinFunc(_)
            | Kind::Marker(_)
            // alloc.c:mark_object marks a bool vector, a user pointer and
            // a SQLite object and has nothing in them to follow.
            | Kind::BoolVector(_)
            | Kind::UserPtr(_)
            | Kind::Sqlite(_)
            | Kind::Unbound => {}
        }
    }

    /// mark_object's mark_vectorlike of a PVEC_THREAD, PVEC_MUTEX,
    /// PVEC_CONDVAR, PVEC_PROCESS, PVEC_MODULE_FUNCTION, PVEC_TS_PARSER,
    /// PVEC_TS_NODE or PVEC_TS_COMPILED_QUERY: the Lisp words of
    /// thread.h's, process.h's, emacs-module.c's or treesit.h's struct.
    #[cold]
    #[inline(never)]
    fn trace_thread_object(&mut self, value: &Value) {
        match value.kind() {
            Kind::Thread(thread) => {
                // mark_object's mark_vectorlike: the eight Lisp words of
                // the struct thread_state.  A dead thread is no longer a
                // root (run_thread unlinked it from all_threads); its
                // result and injected error are its object's while the
                // object is reached.
                for child in [
                    &thread.m_last_thing_searched,
                    &thread.m_saved_last_thing_searched,
                    &thread.name,
                    &thread.function,
                    &thread.result,
                    &thread.error_symbol,
                    &thread.error_data,
                    &thread.event_object,
                ] {
                    self.enqueue(&child.get());
                }
            }
            Kind::Mutex(mutex) => {
                // The struct Lisp_Mutex's one Lisp word; its owner is a
                // thread pointer, which mark_object does not follow.
                self.enqueue(&mutex.name.get());
            }
            Kind::CondVar(condvar) => {
                // The struct Lisp_CondVar's two Lisp words: its mutex
                // and its name.
                self.enqueue(&condvar.mutex.get());
                self.enqueue(&condvar.name.get());
            }
            Kind::Process(process) => {
                // The struct Lisp_Process's 21 Lisp words, the buffer
                // word a buffer object (or nil) and never its id.
                let process = process.object();
                for child in [
                    &process.tty_name,
                    &process.name,
                    &process.command,
                    &process.filter,
                    &process.sentinel,
                    &process.log,
                    &process.buffer,
                    &process.contact,
                    &process.plist,
                    &process.process_type,
                    &process.mark,
                    &process.status_data,
                    &process.decoding,
                    &process.decoding_buf,
                    &process.encoding,
                    &process.encoding_buf,
                    &process.write_queue_list,
                    &process.gnutls_cred_type,
                    &process.gnutls_boot_parameters,
                    &process.stderrproc,
                    &process.thread,
                ] {
                    self.enqueue(child);
                }
            }
            Kind::ModuleFunction(function) => {
                // The struct Lisp_Module_Function's three Lisp words.
                for child in [
                    &function.documentation,
                    &function.interactive_form,
                    &function.command_modes,
                ] {
                    self.enqueue(&child.get());
                }
            }
            Kind::TsParser(parser) => {
                // The struct Lisp_TS_Parser's five Lisp words.
                for child in [
                    &parser.language_symbol,
                    &parser.after_change_functions,
                    &parser.tag,
                    &parser.last_set_ranges,
                    &parser.buffer,
                ] {
                    self.enqueue(&child.get());
                }
            }
            Kind::TsNode(node) => {
                // The struct Lisp_TS_Node's one: its parser, which keeps
                // the tree the node lies in.
                self.enqueue(&node.parser.get());
            }
            Kind::TsCompiledQuery(query) => {
                // The struct Lisp_TS_Query's two.
                for child in [&query.language, &query.source] {
                    self.enqueue(&child.get());
                }
            }
            _ => {}
        }
    }
}

impl LiveObjectCensus {
    /// alloc.c:total_bytes_of_live_objects, with the GNU C layouts' sizes
    /// throughout: Lisp_Cons 16, Lisp_Symbol 48, Lisp_String 32, a vector
    /// word 8, Lisp_Float 8 and an interval 56, as the report prints them;
    /// not this allocator's cells (a symbol's is 64 bytes, a string's 48),
    /// so that the threshold `gc-cons-percentage' sets and the memory
    /// profiler's samples come from GNU's numbers.  The perf harness's
    /// physical record states the cells' own sizes.
    pub(crate) fn total_bytes_of_live_objects(&self) -> usize {
        self.conses
            .saturating_mul(GNU_CONS_SIZE)
            .saturating_add(self.symbols.saturating_mul(SYMBOL_SIZE))
            .saturating_add(self.string_bytes)
            .saturating_add(self.vector_slots.saturating_mul(GNU_VECTOR_SLOT_SIZE))
            .saturating_add(self.floats.saturating_mul(GNU_FLOAT_SIZE))
            .saturating_add(self.intervals.saturating_mul(GNU_INTERVAL_SIZE))
            .saturating_add(self.strings.saturating_mul(STRING_HEADER_SIZE))
            .saturating_add(self.hash_table_bytes)
            .saturating_add(self.overlay_node_bytes)
    }
}

/// callproc.c:set_initial_environment reads environ once at process startup.
/// Keep host strings rather than Lisp objects so each interpreter owns its
/// ordinary mutable lists, without inheriting later library driver changes.
/// Low-level compiler users also capture this before entering libgccjit.
pub(crate) fn initial_process_environment() -> &'static [(std::ffi::OsString, std::ffi::OsString)] {
    static INITIAL: std::sync::OnceLock<Vec<(std::ffi::OsString, std::ffi::OsString)>> =
        std::sync::OnceLock::new();
    INITIAL.get_or_init(|| std::env::vars_os().collect())
}

/// The startup environment as callproc.c:set_initial_environment lists
/// it: each NAME=VALUE entry through build_string, whose make_string
/// makes a multibyte string of valid multibyte text and a unibyte one of
/// anything else, consed on in environ's order, so the list runs from
/// environ's last entry to its first.
pub(crate) fn initial_environment_list() -> Value {
    use std::os::unix::ffi::OsStrExt;
    Value::list(
        initial_process_environment()
            .iter()
            .rev()
            .map(|(name, value)| {
                let mut entry = name.as_bytes().to_vec();
                entry.push(b'=');
                entry.extend_from_slice(value.as_bytes());
                match std::str::from_utf8(&entry) {
                    Ok(text) => Value::String(text.into()),
                    Err(_) => primitives::bytes_to_unibyte_value(&entry),
                }
            })
            .collect::<Vec<_>>(),
    )
}

impl Interpreter {
    /// pdumper.c:dump_roots for the interpreter's staticpro'd slots: the
    /// single-value fields the mark phase above starts from, then the
    /// root groups of `dump_roots.rs' (each the Lisp value GNU keeps for
    /// it).  The obarray and the finalizer list heads are dumped
    /// separately; the groups GNU resets after a load are listed in
    /// `dump_roots::ROOTS_RESET_AFTER_LOAD'.
    pub(crate) fn dump_root_values(
        &self,
    ) -> Vec<(crate::lisp::primitives::pdumper::image::RootSlot, Value)> {
        use crate::lisp::primitives::pdumper::image::RootSlot;
        // The C variables' values are emacs relocations of their
        // addresses (`DumpContext::dump_roots', dump_fwd_value).
        let mut roots = vec![
            (RootSlot::LoadsInProgress, self.loads_in_progress),
            (RootSlot::LocalTimeZoneRule, self.local_time_zone_rule),
            (RootSlot::FrameAndBufferState, self.frame_and_buffer_state),
            (
                RootSlot::CurrentGlobalMap,
                self.current_global_map.unwrap_or(Value::Unbound),
            ),
        ];
        roots.extend(self.dump_root_groups());
        roots
    }

    /// pdumper.c:dump_symbol reads the Lisp_Symbol's value cell.
    pub(crate) fn dump_symbol_cell(&self, symbol: &SymbolName) -> SymbolCellSnapshot {
        self.globals.snapshot(symbol)
    }

    /// Vobarray: the initial obarray object.
    pub(crate) fn standard_obarray_value(&self) -> Value {
        Value::Obarray(self.standard_obarray)
    }

    // ----- pdumper.c:dump_buffer and its neighbours: what the writer reads
    // of a buffer, a marker, an overlay and the finalizer list, and what
    // the loader installs.

    /// The Lisp object naming buffer ID, if it is live.
    pub(crate) fn buffer_value(&self, id: u64) -> Option<Value> {
        self.buffer_object(id).map(Value::Buffer)
    }

    /// `own_text.markers': the weak chain of markers pointing into this buffer.
    /// The markers of buffer ID in its text's chain order: the markers
    /// of the rest of an indirect family, which share the chain, and the
    /// point and bounds markers, which a loaded family makes anew, left
    /// out.
    pub(crate) fn buffer_marker_ids(&self, id: u64) -> Vec<crate::lisp::types::MarkerRef> {
        let Some(buffer) = self.buffer_object(id) else {
            return Vec::new();
        };
        let positions = buffer.borrow().position_markers();
        buffer
            .markers()
            .filter(|marker| marker.buffer().is_some_and(|owner| owner.ptr_eq(&buffer)))
            .filter(|marker| {
                positions
                    .is_none_or(|markers| ![markers.pt, markers.begv, markers.zv].contains(marker))
            })
            .collect()
    }

    pub(crate) fn buffer_mark_marker_id(&self, id: u64) -> Option<crate::lisp::types::MarkerRef> {
        self.buffer_object(id)
            .and_then(|buffer| buffer.mark_object())
    }

    /// `local_var_alist_': the buffer's local bindings in first-binding
    /// order, a void local as `Value::Unbound'.
    pub(crate) fn buffer_local_cells(&self, id: u64) -> Vec<(SymbolName, Value)> {
        self.buffer_locals
            .get(&id)
            .map(|cells| {
                cells
                    .iter()
                    .map(|(symbol, value)| (*symbol, value))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The symbols of the buffer's `local_var_alist' alone (its local
    /// bindings but the always-local slots it was made with, struct
    /// buffer's fields), in first-binding order.
    pub(crate) fn buffer_alist_symbols(&self, id: u64) -> Vec<SymbolName> {
        self.buffer_locals
            .get(&id)
            .map(|cells| cells.alist_symbols().copied().collect())
            .unwrap_or_default()
    }

    /// SYMBOL's binding in the buffer's `local_var_alist' as it stands
    /// (XCDR of its cell), a void local as `Value::Unbound'; None when
    /// the alist has none.
    pub(crate) fn buffer_alist_value(&self, id: u64, symbol: &SymbolName) -> Option<Value> {
        self.buffer_locals.get(&id)?.alist_value(symbol)
    }

    /// BVAR (b, syntax_table) of buffer ID.
    pub(crate) fn buffer_syntax_table_id(&self, id: u64) -> Option<CharTableRef> {
        self.buffer_object(id)?.syntax_table()
    }

    /// reset_buffer_local_variables's syntax table: BUFFER's slot returns
    /// to buffer_defaults' (the standard table).
    pub(crate) fn reset_buffer_syntax_table(&mut self, id: u64) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.set_syntax_table(self.standard_syntax_table_id);
        }
    }

    /// BVAR (b, category_table) of buffer ID.
    pub(crate) fn buffer_category_table_id(&self, id: u64) -> Option<CharTableRef> {
        self.buffer_object(id)?.category_table()
    }

    /// reset_buffer_local_variables's category table: as the syntax
    /// table's, BUFFER's slot returns to buffer_defaults' (none before the
    /// standard table is made).
    pub(crate) fn reset_buffer_category_table(&mut self, id: u64) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.set_category_table(self.standard_category_table_id);
        }
    }

    /// BVAR (b, downcase_table) and the three after it, of buffer ID.
    pub(crate) fn buffer_case_tables(&self, id: u64) -> Option<coding::CaseTables> {
        self.buffer_object(id)?.case_tables()
    }

    /// alloc.c's `finalizers' list in order (head.next first).
    pub(crate) fn finalizer_objects(&self) -> Vec<crate::lisp::alloc::FinalizerRef> {
        // SAFETY: copying handles neither invokes Lisp nor changes the list.
        unsafe { self.finalizers.iter() }.collect()
    }

    /// Whether `doomed_finalizers' holds functions still to run.
    pub(crate) fn doomed_finalizers_pending(&self) -> bool {
        !self.doomed_finalizers.is_empty()
    }

    /// Keep a killed buffer's id, which the image carries with the
    /// object, from any buffer made after the load: a buffer's id is its
    /// `eq' identity.
    pub(crate) fn reserve_buffer_id(&mut self, id: u64) {
        self.next_buffer_id = self.next_buffer_id.max(id + 1);
    }

    /// Install a buffer with the id the image gave it, replacing a buffer
    /// with that id.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn install_buffer(&mut self, buffer: crate::lisp::types::BufferRef) {
        let id = buffer.id;
        let name = buffer.borrow().name();
        // The buffer it replaces, this process's own (its *scratch* or
        // *Messages*), leaves the registry and is no live buffer: nothing
        // of the loaded session names it.
        let replaced = |old: crate::lisp::types::BufferRef| {
            if !old.ptr_eq(&buffer) {
                old.live.set(false);
            }
        };
        if id == self.current_buffer_id {
            replaced(std::mem::replace(&mut self.buffer, buffer));
        } else {
            self.inactive_buffers.retain(|(buffer_id, old)| {
                let kept = *buffer_id != id;
                if !kept {
                    replaced(*old);
                }
                kept
            });
            self.inactive_buffers.push((id, buffer));
        }
        match self
            .buffer_list
            .iter_mut()
            .find(|(buffer_id, _)| *buffer_id == id)
        {
            Some(entry) => entry.1 = name,
            None => self.buffer_list.push((id, name)),
        }
        self.next_buffer_id = self.next_buffer_id.max(id + 1);
    }

    /// Install an image object's actual finalizer at the end of the list.
    pub(crate) fn install_finalizer(&mut self, object: crate::lisp::alloc::FinalizerRef) {
        self.finalizers.append(object);
    }

    /// A frame the image nilled (pdumper.c:dump_nilled_pseudovec): a dead
    /// frame object of its own, beside the live initial frame the new
    /// process made (frame.c:init_frame_once_for_pdumper).
    pub(crate) fn install_dead_frame(&mut self) -> crate::lisp::types::FrameRef {
        let id = self.next_frame_id;
        self.next_frame_id += 1;
        crate::lisp::types::FrameRef::new(
            Value::Nil,
            FrameState {
                terminal: None,
                face_hash_table: None,
                root_window: None,
                selected_window: None,
                minibuffer_window: None,
                old_selected_window: None,
                tty_sized: false,
                id,
                width: 0,
                height: 0,
                text_height: 0,
                menu_bar_lines: 0,
                tab_bar_lines: 0,
                new_width: -1,
                new_height: -1,
                new_size_p: false,
                param_alist: Value::Nil,
                focus_frame_id: None,
                left: 0,
                top: 0,
                window_state_change: false,
                change_stamp: 0,
                number_of_windows: 0,
                // frame.c:make_initial_frame: the initial frame is made.
                after_make_frame: true,
                pointer_invisible: false,
                was_invisible: false,
                buffer_list: Vec::new(),
                buried_buffer_list: Vec::new(),
                menu_bar_items: Value::Nil,
                // make_frame: `f->redisplay = true'.
                redisplay: true,
                face_change: false,
                realized_faces_epoch: 0,
                face_cache: std::collections::HashMap::new(),
            },
        )
    }

    /// A window the image held, which pdumper.c:dump_nilled_pseudovec
    /// wrote with every Lisp field nil and the rest zero: a deleted
    /// window of the new process (w->contents nil, its bits clear), on
    /// no frame and with no sequence number, an object of its own beside
    /// the windows this process made.
    pub(crate) fn install_dead_window(&mut self) -> primitives::WindowRef {
        primitives::WindowRef::from_object(crate::lisp::types::WindowObjectRef::new())
    }

    /// A terminal the image nilled: a dead terminal object of its own,
    /// beside the initial terminal init_tty made for the new process.
    pub(crate) fn install_dead_terminal(&mut self) -> crate::lisp::types::TerminalRef {
        let id = self.alloc_terminal_id();
        let mut state = terminal::TerminalState::initial();
        state.live = false;
        state.name.clear();
        state.keyboard_coding = None;
        state.top_frame = None;
        crate::lisp::types::TerminalRef::new(id, state)
    }

    /// Install a buffer's local bindings as its `local_var_alist_'.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn install_buffer_local_cells(&mut self, id: u64, cells: Vec<(SymbolName, Value)>) {
        let mut locals = LocalCells::default();
        for (symbol, value) in cells {
            self.globals.set_flag(&symbol, symbol_cell_flags::LOCALIZED);
            locals.insert(&symbol, value, &self.loaded_bindings);
        }
        self.remove_buffer_locals(id);
        // The C variables take the current buffer's bindings once the
        // image's symbols are installed and its detached C variables
        // known (install_image's `refresh_forwarded_eval_cells').
        if !locals.is_empty() {
            self.buffer_locals.insert(id, locals);
        }
    }

    pub(crate) fn install_buffer_syntax_table(&mut self, id: u64, table: CharTableRef) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.set_syntax_table(table);
        }
    }

    pub(crate) fn install_buffer_category_table(&mut self, id: u64, table: CharTableRef) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.set_category_table(Some(table));
        }
    }

    pub(crate) fn install_buffer_case_tables(&mut self, id: u64, tables: coding::CaseTables) {
        if let Some(buffer) = self.buffer_object(id) {
            buffer.set_case_tables(Some(tables));
        }
    }

    /// Mark actual roots, then iterate weak-table reachability to a fixed
    /// point. Both native and interpreter roots enter this one graph walk
    /// (the native ones with the strings Rust borrows, which the collector
    /// checked before this mark phase began).
    pub(crate) fn weak_hash_reachability(
        &self,
        env: &Env,
        native_roots: &[Value],
    ) -> WeakHashReachability {
        let mut marked = LispReachability::for_collection();
        marked.mark_env(self, env);
        for value in native_roots {
            marked.mark(self, value);
        }
        self.stack_roots.mark(self, &mut marked);
        // alloc.c:mark_stack: every word of the running stack (and the
        // registers) that names a cons cell marks it; the parked threads'
        // stacks with it.
        crate::lisp::alloc::mark_all_stacks(
            continuations::current_stack_base().map(|base| base as usize),
            |value| {
                marked.mark(self, &value);
            },
        );
        // The other interpreter states alive in the process (a test's
        // template, a second interpreter of a test): their roots too, or a
        // sweep here would free what they still hold.
        let this_state = std::ptr::from_ref::<InterpreterState>(self) as usize;
        for state in crate::lisp::alloc::live_states() {
            if state == this_state {
                continue;
            }
            // SAFETY: the registered allocation stays alive and parked
            // while this collection reads its roots. The view owns no box.
            let other = unsafe { Interpreter::registered_gc_view(state, self) };
            // Its own marker (its work list and the weak tables it finds),
            // the marks on the objects themselves, the process's; every
            // record it keeps is retained as this state's are below.
            // Nothing sweeps that state's weak tables in this collection,
            // so their entries are held as strongly as the rest: retaining
            // from the first root.
            let mut other_marked = LispReachability::in_collection();
            // These roots share the allocator and this collection's marks.
            other_marked.retaining = true;
            other.mark_static_roots_into(&mut other_marked);
        }
        // The thread's bytecode stack (alloc.c marks it with the thread;
        // its activations' specpdl entries are the static roots').
        roots::mark_source(self, &mut marked, &self.bc_stack);
        for thread in self.all_threads() {
            thread.with_context(|context| {
                if let Some(context) = context {
                    roots::mark_source(self, &mut marked, &**context);
                }
            });
        }

        self.mark_static_roots_into(&mut marked);
        // alloc.c marks doomed functions before its weak-table fixed point.
        prepare_finalizers_in_live_states(self, &mut marked);

        loop {
            let mut changed = false;
            let mut index = 0;
            // Marking a retained value can discover another weak table.
            // Read the growing work list one handle at a time.
            while index < marked.weak_tables.len() {
                let table = marked.weak_tables[index];
                for (_, key, value) in table.entries() {
                    let strong_key = marked.contains(&key);
                    let strong_value = marked.contains(&value);
                    let keep = match table.weakness() {
                        1 => strong_key,
                        2 => strong_value,
                        3 => strong_key || strong_value,
                        4 => strong_key && strong_value,
                        _ => true,
                    };
                    // fns.c's sweep_weak_table: a kept entry's key and value
                    // each marked if it was not known to survive, and the
                    // tables walked again (mark_and_sweep_weak_table_contents).
                    if keep {
                        if !strong_key {
                            marked.mark(self, &key);
                            changed = true;
                        }
                        if !strong_value {
                            marked.mark(self, &value);
                            changed = true;
                        }
                    }
                }
                index += 1;
            }
            if !changed {
                break;
            }
        }
        let tables = marked
            .weak_tables
            .iter()
            .map(|&table| {
                let remove = table
                    .bucket_slots()
                    .filter(|&slot| {
                        let (key, value) = table.entry(slot).expect("live collision chain");
                        !marked.contains(&key) || !marked.contains(&value)
                    })
                    .collect();
                (table, remove)
            })
            .collect();
        WeakHashReachability { tables }
    }

    /// The windows this state's C-side structures hold and that the
    /// other loops of `mark_static_roots_into' do not reach (those mark
    /// the process list, the live threads, the standard obarray, the
    /// selected window and each live frame's windows, as process.c,
    /// thread.c, lread.c and window.c mark theirs): the windows the
    /// minibuffer state remembers (`minibuf_selected_window',
    /// `minibuf_window') and the previously selected window
    /// (`old_selected_window'), each staticpro'd in C and held here as
    /// the object. Native units are reached through actual Lisp roots,
    /// as the loaded-units table has weak values in GNU.
    /// A mutex, a condition variable, a tree-sitter object or a module
    /// function is not held here: C collects them when nothing reaches
    /// them, and the side tables that know them by id are purged with
    /// them.
    fn mark_record_holders(&self, mark: &mut impl FnMut(&Value)) {
        for window in [
            self.old_selected_window,
            self.minibuffer_selected_window,
            self.minibuf_window,
            self.minibuffer_runtime.active_window,
        ]
        .into_iter()
        .flatten()
        {
            mark(&window.value());
        }
    }

    /// The staticpro'd roots of this state (pdumper.c:dump_roots' slots,
    /// eval.c's specpdl and the C-side object lists), marked into MARKED:
    /// the mark phase's own, and any other state alive in the process.
    pub(crate) fn mark_static_roots_into(&self, marked: &mut LispReachability) {
        let mut mark = |value: &Value| {
            marked.mark(self, value);
        };
        self.globals.mark_symbol_roots(&mut mark);
        // The test image template's copy of nil's and t's cells.
        #[cfg(test)]
        if let Some(kept) = &self.kept_lispsym {
            for cells in kept {
                mark(&cells.function);
                mark(&cells.plist);
            }
        }
        crate::lisp::primitives::profiler::mark_profiler(&mut mark);
        crate::lisp::primitives::atimer::mark_atimers(&mut mark);
        // The obarray's entries are the process's interned symbols, a root
        // of every collection (`mark_interned_symbol_roots'); the
        // enumeration of every symbol a table of this state keys by was
        // marked here too, and rebuilt as string sets on every collection
        // in which a table had changed, for interned names only: the
        // obarray root's own members.
        self.mark_record_holders(&mut mark);
        for bindings in self.buffer_locals.values() {
            for symbol in bindings.symbols() {
                mark(&Value::Symbol(*symbol));
            }
        }
        // lread.c:defvar_lisp static-protects the C variable, which holds
        // the value of a symbol forwarded to it, and which keeps its own
        // after makunbound has made the symbol plain.
        for value in self.c_variables.objects() {
            mark(&value);
        }
        // keyboard.c's mark_kboards: current_kboard's, which its terminal
        // holds as well.
        for value in self.c_variables.current_kboard().values() {
            mark(&value);
        }
        mark(&self.loads_in_progress);
        for feature in &self.require_nesting {
            mark(&Value::Symbol(*feature));
        }
        for value in self.detached_forwarded_variables.values() {
            mark(value);
        }
        // alloc.c:mark_finalizer_list: retain each doomed object and its
        // function until the callback has run, including nested collections.
        // SAFETY: marking invokes no Lisp and does not mutate these links.
        for object in unsafe { self.doomed_finalizers.iter() } {
            mark(&Value::Finalizer(object));
        }
        for value in self.modules.roots() {
            mark(value);
        }
        for event in &self.pending_thread_events {
            mark(event);
        }
        for bindings in self.buffer_locals.values() {
            for (_, value) in bindings.iter() {
                mark(&value);
            }
        }
        for value in &self.kbd_macro_definition {
            mark(value);
        }
        mark(&self.local_time_zone_rule);
        mark(&self.signaling_function);
        mark(&self.autoload_queue);
        if let Some(value) = &self.current_global_map {
            mark(value);
        }
        mark(&self.frame_and_buffer_state);
        let searched = &self.last_thing_searched;
        let saved = &self.saved_search_regs.last_thing_searched;
        for buffer in searched.iter().chain(saved) {
            mark(&Value::Buffer(*buffer));
        }
        for call in &self.pending_funcalls {
            mark(call);
        }
        for terminal in &self.terminals {
            mark(&Value::Terminal(*terminal));
        }
        mark(&self.syntax_code_objects);
        mark(&self.unicode_menu_case_table);
        mark(&self.where_is_cache);
        mark(&self.where_is_cache_keymaps);
        self.menu.mark(&mut mark);
        mark(&self.font_style_table);
        mark(&self.fontset_table);
        mark(&Value::CharTable(self.standard_syntax_table_id));
        for table in self.standard_category_table_id.into_iter().chain(
            self.standard_case_tables
                .iter()
                .flat_map(|tables| tables.each()),
        ) {
            mark(&Value::CharTable(table));
        }
        // charset.c: Vcharset_hash_table, staticpro'd, and mark_charset's
        // attributes of each struct charset.
        mark(&Value::HashTable(self.charset_hash_table));
        for charset in &self.charset_table {
            mark(&charset.attributes);
        }
        mark(&self.iso_2022_charset_list);
        mark(&self.emacs_mule_charset_list);
        mark(&self.charset_ordered_list);
        mark(&self.charset_non_preferred_head);
        mark(&self.ccl_program_table);
        for event in self
            .keyboard_input
            .command_keys
            .iter()
            .chain(&self.keyboard_input.raw_keys)
            .chain(&self.keyboard_input.recent_keys)
            .chain(&self.keyboard_input.minibuf_save_list)
            .chain(&self.keyboard_input.kbd_queue)
        {
            mark(event);
        }
        if let Some(value) = &self.keyboard_input.internal_last_event_frame {
            mark(value);
        }
        for value in self
            .keyboard_input
            .echo_string
            .iter()
            .chain(&self.keyboard_input.echo_prompt)
            .chain(&self.keyboard_input.unread_switch_frame)
        {
            mark(value);
        }
        for frame in &self.frame_states {
            mark(&Value::Frame(*frame));
        }
        for frame in self.selected_frame.iter().chain(&self.old_selected_frame) {
            mark(&Value::Frame(*frame));
        }
        // coding.c: Vcoding_system_hash_table, staticpro'd.
        mark(&Value::HashTable(self.coding_system_hash_table));
        mark(&self.alternative_font_family_alist);
        mark(&self.alternative_font_registry_alist);
        if let Some(value) = &self.last_thread_error {
            mark(value);
        }
        for hooks in &self.interval_insert_hooks {
            mark(hooks);
        }
        for (functions, overlay) in &self.last_overlay_modification_hooks {
            mark(functions);
            mark(&Value::Overlay(*overlay));
        }
        mark(&self.fundamental_mode_name);
        for notification in &self.pending_file_notifications {
            if let Some(event) = &notification.raw_event {
                mark(event);
            }
            for (descriptor, callback) in &notification.callbacks {
                mark(descriptor);
                mark(callback);
            }
        }
        for watch in self.file_notify_watches.values() {
            mark(&watch.descriptor);
            mark(&watch.callback);
        }
        for frame in self.backtrace_frames.iter() {
            mark(&frame.function);
            for argument in frame.lisp_values().unwrap_or(&[]) {
                mark(argument);
            }
            if let Some(context) = frame.lexical_context() {
                for lexical_frame in context {
                    mark(lexical_frame.environment());
                }
            }
        }
        for installed in &self.frame_environments {
            mark(&installed.environment);
        }
        for handler in &self.active_handlers {
            match handler {
                ActiveHandler::Module | ActiveHandler::Internal(_) | ActiveHandler::Skip(_) => {}
                ActiveHandler::Bind(conditions, function, _) => {
                    mark(conditions);
                    mark(function);
                }
                ActiveHandler::Catch(function) => mark(function),
                ActiveHandler::Case(heads) => {
                    for head in heads.iter() {
                        mark(head);
                    }
                }
            }
        }
        for face in &self.lface_id_to_name {
            mark(face);
        }
        for bitmap in &self.fringe_bitmap_states {
            if let Some(value) = &bitmap.definition {
                mark(value);
            }
            mark(&bitmap.face);
        }
        for composition in &self.composition_states {
            mark(&composition.components);
        }
        if let Some(work) = &self.gstrings.work {
            mark(work);
        }
        for header in &self.gstrings.work_headers {
            mark(header);
        }
        for (header, gstring) in &self.gstrings.entries {
            mark(header);
            mark(gstring);
        }
        for entry in &self.specpdl {
            entry.mark_values(&mut mark);
        }
        // editfns.c keeps a buffer's labeled restrictions (`with-restriction'
        // with a label) in `labeled_restrictions', an alist of the buffer,
        // its labels and its bound markers, which the mark phase reaches
        // through the alist.  The bounds are markers here as there: reach
        // them, or the sweep detaches them and the next edit leaves the
        // restriction where it was.
        for restriction in &self.labeled_restrictions {
            if let Some(value) = &restriction.label {
                mark(value);
            }
            mark(&Value::Marker(restriction.beg_marker_id));
            mark(&Value::Marker(restriction.end_marker_id));
        }
        // process.c's staticpro'd Vprocess_alist: its processes, and
        // through their objects what each holds.
        mark(&self.process_alist);
        // thread.c's mark_threads: every thread of all_threads.
        for thread in self.all_threads() {
            mark(&thread.value());
        }
        mark(&Value::Buffer(self.buffer));
        for (_, buffer) in &self.inactive_buffers {
            mark(&Value::Buffer(*buffer));
        }
        for (_, name) in &self.buffer_list {
            mark(name);
        }
        for buffer in &self.minibuffer_list {
            mark(buffer);
        }
        mark(&Value::Obarray(self.standard_obarray));
        if let Some(window) = self.selected_window {
            mark(&window.value());
        }
        // The thread's Lisp values outside any interpreter (xdisp.c's
        // staticpro'd echo area; a tag cache).
        crate::lisp::primitives::mark_thread_local_roots(&mut mark);
    }

    /// The allocated state is a root set for every collection in the process
    /// while it lives (`alloc::LIVE_STATES').
    pub(crate) fn register_state_as_root(&self) {
        // Preserve the allocation's original writable pointer provenance.
        // Deriving this from an &InterpreterState would only grant shared
        // access, while the sweep must later clean up freed-record indexes.
        // The cast exposes that provenance, and `registered_gc_view's cast
        // back takes it up: the collector's pointer is the owner's.
        let state = self.state.as_ref().expect("active interpreter state");
        crate::lisp::alloc::register_state(state.0.as_ptr() as usize);
    }

    /// alloc.c:garbage_collect's tail: `Vgc_elapsed' accumulates the
    /// collection's time and `gcs_done' counts it, before post-gc-hook.
    /// Both are forwarded C variables, so the value cells are the state.
    pub(crate) fn note_collection_done(&mut self, elapsed: std::time::Duration) {
        // alloc.c accumulates its own timespec and stores the total, so a
        // value Lisp stored in `gc-elapsed' is replaced by the true total.
        if self
            .symbol_value_cell("gc-elapsed")
            .is_ok_and(|value| matches!(value.kind(), Kind::Float(_)))
        {
            self.gc_elapsed_total += elapsed.as_secs_f64();
            self.set_symbol_value_cell("gc-elapsed", Value::float(self.gc_elapsed_total));
        }
        // `gcs_done++' on the C int the variable forwards to.
        let done = match self.forwarded_c_value("gcs-done").map(|v| v.kind()) {
            Some(Kind::Integer(done)) => done.saturating_add(1),
            _ => 1,
        };
        self.set_symbol_value_cell("gcs-done", Value::Integer(done));
    }

    /// Assemble the live-object census from the allocation books (see
    /// `LiveObjectCensus' and types.rs's live-object accounting).  This is
    /// O(live strings), never a graph walk: loadup.el runs
    /// `garbage-collect' after every file it loads, so the census is on
    /// the boot path.
    pub(crate) fn live_object_census(&self) -> LiveObjectCensus {
        let strings = crate::lisp::types::census_live_strings();
        let vectors = crate::lisp::types::census_live_vectors();
        // gcstat's total_symbols: the symbol cells the sweep counted, raised
        // by allocation (the process's, as C's are).
        let symbols = crate::lisp::alloc::live_symbols();
        let mut vector_count = vectors.count;
        let mut vector_slots = vectors.slots;
        // The records are vectors of the sweep's count (alloc.c counts a
        // record among the vectors).
        let (record_count, record_slots) = crate::lisp::alloc::live_record_census();
        vector_count = vector_count.saturating_add(record_count);
        vector_slots = vector_slots.saturating_add(record_slots);
        let mut census = LiveObjectCensus {
            conses: crate::lisp::types::census_live_conses()
                .saturating_sub(vectors.representation_conses),
            symbols,
            strings: strings.count,
            string_bytes: strings.bytes,
            vectors: vector_count,
            vector_slots,
            floats: crate::lisp::types::census_live_floats(),
            intervals: strings.property_spans,
            // alloc.c:sweep_buffers counts FOR_EACH_LIVE_BUFFER, the
            // buffers of Vbuffer_alist: not a killed buffer still
            // referenced, nor the hidden prin1 buffer.
            buffers: self.buffer_list.len(),
            hash_table_bytes: self.gnu_hash_storage_bytes(),
            overlay_node_bytes: crate::lisp::alloc::vectors::live_overlay_node_bytes(),
            free: self.sweeps_free_counts,
        };
        census.intervals += self.buffer.borrow().text_property_span_count();
        for (_, buffer) in &self.inactive_buffers {
            census.intervals += buffer.borrow().text_property_span_count();
        }
        census
    }

    /// The sweeps' free counts of the collection that just swept, for the
    /// census (alloc.c's gcstat, which each sweep sets).
    pub(crate) fn note_sweeps_free_counts(
        &mut self,
        free_strings: usize,
        free_vector_slots: usize,
    ) {
        self.sweeps_free_counts = FreeObjectCensus::of_sweeps(free_strings, free_vector_slots);
    }

    /// gcstat's free counts from the last collection's sweeps.
    #[cfg(test)]
    pub(crate) fn sweeps_free_counts(&self) -> FreeObjectCensus {
        self.sweeps_free_counts
    }

    /// The perf harness's physical record (`EMAXX_PERF_PHYSICAL_RECORD'),
    /// never a Lisp variable: each kind's census count at GNU's size, as
    /// `garbage-collect' reports it, and at this allocator's cell size;
    /// each kind of block with its count, bytes and cells, the rest of a
    /// block being its metadata (the cons blocks' mark and allocation
    /// bitmaps, the float blocks' bitmaps, the vector blocks' marks); and
    /// the image's bytes.
    pub(crate) fn physical_record(&self) -> serde_json::Value {
        let census = self.live_object_census();
        let kind = |name: &str, count: usize, gnu: usize, actual: usize| {
            serde_json::json!({
                "kind": name,
                "count": count,
                "gnu_bytes": count * gnu,
                "cell_bytes": count * actual,
            })
        };
        let blocks = crate::lisp::alloc::block_records()
            .into_iter()
            .map(|record| {
                serde_json::json!({
                    "kind": record.kind,
                    "blocks": record.blocks,
                    "image_blocks": record.image_blocks,
                    "block_bytes": record.block_bytes,
                    "cells_per_block": record.cells_per_block,
                    "cell_bytes": record.cell_bytes,
                    "metadata_bytes": if record.cells_per_block == 0 {
                        0
                    } else {
                        record.block_bytes - record.cells_per_block * record.cell_bytes
                    },
                })
            })
            .collect::<Vec<_>>();
        serde_json::json!({
            "kinds": [
                kind("conses", census.conses, GNU_CONS_SIZE, GNU_CONS_SIZE),
                kind("symbols", census.symbols, SYMBOL_SIZE, crate::lisp::alloc::SYMBOL_CELL_BYTES),
                kind("strings", census.strings, STRING_HEADER_SIZE, crate::lisp::alloc::STRING_CELL_BYTES),
                kind("string-bytes", census.string_bytes, 1, 1),
                kind("vector-slots", census.vector_slots, GNU_VECTOR_SLOT_SIZE, GNU_VECTOR_SLOT_SIZE),
                kind("floats", census.floats, GNU_FLOAT_SIZE, crate::lisp::alloc::FLOAT_CELL_BYTES),
            ],
            "blocks": blocks,
            "hash_table_bytes": census.hash_table_bytes,
            "image_bytes": self.pdumper_loaded.as_ref().map_or(0, |record| record.dump_size),
        })
    }

    fn gnu_hash_storage_bytes(&self) -> usize {
        // The tally (hash_table_alloc_bytes) holds the hash tables' arrays
        // and the private obarrays' buckets; the initial obarray, whose
        // object holds none, keeps its own.
        debug_assert!(
            self.standard_obarray.is_initial(),
            "the initial obarray's object holds buckets of the tally"
        );
        crate::lisp::alloc::vectors::hash_tables::live_array_bytes()
            .saturating_add(self.globals.initial_bucket_bytes())
    }

    /// Issue #11: clone this interpreter for use as an independent image.
    /// `Interpreter::clone' shares every Rc-backed Lisp value with the
    /// original; this method then rewrites all Lisp values reachable from
    /// interpreter state through one memoized graph copy, so mutating a
    /// preloaded object in the clone (setcar, put-text-property, closure
    /// variable assignment, puthash) can never leak back into the
    /// template.  Identity-keyed caches are dropped because the copied
    /// cells have new identities; they repopulate on use.
    #[cfg(test)]
    pub fn deep_clone_image(&self) -> Interpreter {
        crate::lisp::runtime::ensure_held();
        assert!(
            self.terminals
                .iter()
                .all(|terminal| terminal.borrow().device.is_none()),
            "cannot clone an interpreter with live terminal devices"
        );
        let symbol_owner = crate::lisp::types::symbols::SymbolOwner::fresh();
        // The copy's own C flag, as the image holds the variable's value.
        symbol_owner
            .symbols_with_pos_enabled()
            .set(self.symbols_with_positions_enabled());
        let symbol_scope = symbol_owner.enter();
        let mut clone = self.clone();
        clone.finalizers = crate::lisp::alloc::FinalizerList::default();
        clone.doomed_finalizers = crate::lisp::alloc::FinalizerList::default();
        clone.handler_search_memo = None;
        let mut copier = ImageGraphCopier::new();
        {
            let c = &mut copier;
            // Include canonical symbols without fields.
            for symbol in self.globals.symbol_owner().names() {
                c.copy_symbol(symbol);
            }
            clone
                .globals
                .map_symbols(symbol_owner, |symbol| c.copy_symbol(symbol));
            let Kind::Buffer(buffer) = c.copy(&Value::Buffer(self.buffer)).kind() else {
                unreachable!("a buffer copy has buffer storage")
            };
            clone.buffer = buffer;
            for (_, buffer) in &mut clone.inactive_buffers {
                let Kind::Buffer(copied) = c.copy(&Value::Buffer(*buffer)).kind() else {
                    unreachable!("a buffer copy has buffer storage")
                };
                *buffer = copied;
            }
            for (_, name) in &mut clone.buffer_list {
                *name = c.copy(name);
            }
            for restriction in &mut clone.labeled_restrictions {
                let Kind::Marker(beginning) =
                    c.copy(&Value::Marker(restriction.beg_marker_id)).kind()
                else {
                    unreachable!()
                };
                let Kind::Marker(end) = c.copy(&Value::Marker(restriction.end_marker_id)).kind()
                else {
                    unreachable!()
                };
                restriction.beg_marker_id = beginning;
                restriction.end_marker_id = end;
            }
            // SAFETY: graph copying invokes no Lisp and changes only the
            // new lists; the template's list links remain untouched.
            for object in unsafe { self.finalizers.iter() } {
                let Kind::Finalizer(copied) = c.copy(&Value::Finalizer(object)).kind() else {
                    unreachable!("a finalizer copy has finalizer storage")
                };
                clone.finalizers.append(copied);
            }
            // SAFETY: the same non-reentrant graph copy for the doomed list.
            for object in unsafe { self.doomed_finalizers.iter() } {
                let Kind::Finalizer(copied) = c.copy(&Value::Finalizer(object)).kind() else {
                    unreachable!("a finalizer copy has finalizer storage")
                };
                clone.doomed_finalizers.append(copied);
            }
            // The copy's own C variables hold copies of the objects (a
            // symbol forwarded to one is copied as a plain value, which
            // `connect_forwarded_eval_cells' below makes a forward again;
            // makunbound may have made the two independent).
            let (from, to) = (&self.c_variables, &clone.c_variables);
            for (source, target) in [
                (&from.quit_flag, &to.quit_flag),
                (&from.inhibit_quit, &to.inhibit_quit),
                (&from.throw_on_input, &to.throw_on_input),
                (&from.case_fold_search, &to.case_fold_search),
                (
                    &from.inhibit_changing_match_data,
                    &to.inhibit_changing_match_data,
                ),
                (
                    &from.overriding_plist_environment,
                    &to.overriding_plist_environment,
                ),
                (&from.load_path, &to.load_path),
            ] {
                target.set(c.copy(&source.get()));
            }
            clone.loads_in_progress = c.copy(&self.loads_in_progress);
            for feature in &mut clone.require_nesting {
                *feature = c.copy_symbol(*feature);
            }
            // The C slots are the clone's symbols' own.
            clone.detached_forwarded_variables =
                std::mem::take(&mut clone.detached_forwarded_variables)
                    .into_iter()
                    .map(|(symbol, value)| (c.copy_symbol(symbol), c.copy(&value)))
                    .collect();
            for call in &mut clone.pending_funcalls {
                *call = c.copy(call);
            }
            for event in &mut clone.pending_thread_events {
                *event = c.copy(event);
            }
            for bindings in clone.buffer_locals.values_mut() {
                bindings.map_symbols(|symbol| c.copy_symbol(symbol));
                for value in bindings.values_mut() {
                    *value = c.copy(value);
                }
            }
            for value in &mut clone.kbd_macro_definition {
                *value = c.copy(value);
            }
            clone.local_time_zone_rule = c.copy(&clone.local_time_zone_rule.clone());
            clone.signaling_function = c.copy(&clone.signaling_function);
            clone.autoload_queue = c.copy(&clone.autoload_queue);
            if let Some(map) = &clone.current_global_map {
                clone.current_global_map = Some(c.copy(map));
            }
            clone.frame_and_buffer_state = c.copy(&clone.frame_and_buffer_state.clone());
            for frame in &mut clone.frame_states {
                let Kind::Frame(copied) = c.copy(&Value::Frame(*frame)).kind() else {
                    unreachable!()
                };
                *frame = copied;
            }
            let clone_state = &mut *clone;
            for frame in [
                &mut clone_state.selected_frame,
                &mut clone_state.old_selected_frame,
            ]
            .into_iter()
            .flatten()
            {
                let Kind::Frame(copied) = c.copy(&Value::Frame(*frame)).kind() else {
                    unreachable!()
                };
                *frame = copied;
            }
            // The windows the state holds as objects, each the copy's.
            let clone_state = &mut *clone;
            for window in [
                &mut clone_state.selected_window,
                &mut clone_state.minibuffer_selected_window,
                &mut clone_state.minibuf_window,
                &mut clone_state.old_selected_window,
                &mut clone_state.minibuffer_runtime.active_window,
            ] {
                if let Some(source) = *window {
                    *window = primitives::WindowRef::from_value(&c.copy(&source.value()));
                }
            }
            for terminal in &mut clone.terminals {
                let Kind::Terminal(copied) = c.copy(&Value::Terminal(*terminal)).kind() else {
                    unreachable!("terminal copy keeps its object kind")
                };
                *terminal = copied;
            }
            let copy_table = |c: &mut ImageGraphCopier, table: CharTableRef| {
                let Kind::CharTable(copy) = c.copy(&Value::CharTable(table)).kind() else {
                    unreachable!()
                };
                copy
            };
            clone.syntax_code_objects = c.copy(&clone.syntax_code_objects);
            clone.unicode_menu_case_table = c.copy(&clone.unicode_menu_case_table);
            // A reverse-map cache is rebuilt on demand.
            clone.where_is_cache = Value::Nil;
            clone.where_is_cache_keymaps = Value::T;
            // No menu is being built or shown in the image.
            clone.menu = Default::default();
            clone.font_style_table = c.copy(&clone.font_style_table);
            clone.fontset_table = c.copy(&clone.fontset_table);
            clone.standard_syntax_table_id = copy_table(c, clone.standard_syntax_table_id);
            clone.standard_category_table_id = clone
                .standard_category_table_id
                .map(|table| copy_table(c, table));
            clone.standard_case_tables = clone
                .standard_case_tables
                .map(|tables| tables.map(|table| copy_table(c, table)));
            let Kind::HashTable(charset_hash_table) =
                c.copy(&Value::HashTable(clone.charset_hash_table)).kind()
            else {
                unreachable!("a hash table copies to a hash table")
            };
            clone.charset_hash_table = charset_hash_table;
            for charset in &mut clone.charset_table {
                charset.attributes = c.copy(&charset.attributes);
            }
            clone.copy_charset_symbols(|name| c.copy_symbol(name));
            clone.iso_2022_charset_list = c.copy(&clone.iso_2022_charset_list);
            clone.emacs_mule_charset_list = c.copy(&clone.emacs_mule_charset_list);
            clone.charset_ordered_list = c.copy(&clone.charset_ordered_list);
            clone.charset_non_preferred_head = c.copy(&clone.charset_non_preferred_head);
            clone.ccl_program_table = c.copy(&clone.ccl_program_table);
            let Kind::Obarray(standard_obarray) =
                c.copy(&Value::Obarray(clone.standard_obarray)).kind()
            else {
                unreachable!("an obarray copies to an obarray")
            };
            clone.standard_obarray = standard_obarray;
            for event in &mut clone.keyboard_input.command_keys {
                *event = c.copy(event);
            }
            let input = &mut clone.keyboard_input;
            for value in input
                .echo_string
                .iter_mut()
                .chain(&mut input.echo_prompt)
                .chain(&mut input.unread_switch_frame)
            {
                *value = c.copy(value);
            }
            for event in &mut clone.keyboard_input.raw_keys {
                *event = c.copy(event);
            }
            for event in &mut clone.keyboard_input.recent_keys {
                *event = c.copy(event);
            }
            for value in &mut clone.keyboard_input.minibuf_save_list {
                *value = c.copy(value);
            }
            for event in &mut clone.keyboard_input.kbd_queue {
                *event = c.copy(event);
            }
            if let Some(frame) = &clone.keyboard_input.internal_last_event_frame {
                clone.keyboard_input.internal_last_event_frame = Some(c.copy(frame));
            }
            let Kind::HashTable(coding_system_hash_table) = c
                .copy(&Value::HashTable(clone.coding_system_hash_table))
                .kind()
            else {
                unreachable!("a hash table copies to a hash table")
            };
            clone.coding_system_hash_table = coding_system_hash_table;
            clone.sjis_coding_system = c.copy_symbol(clone.sjis_coding_system);
            clone.big5_coding_system = c.copy_symbol(clone.big5_coding_system);
            if let Some(coding) = clone.safe_terminal_coding {
                clone.safe_terminal_coding = Some(c.copy_symbol(coding));
            }
            clone.alternative_font_family_alist =
                c.copy(&clone.alternative_font_family_alist.clone());
            clone.alternative_font_registry_alist =
                c.copy(&clone.alternative_font_registry_alist.clone());
            if let Some(error) = &clone.last_thread_error {
                clone.last_thread_error = Some(c.copy(error));
            }
            // The clone's own main thread, all_threads' head, and its
            // current thread.
            let main = c.copy(&clone.main_thread.value());
            let current = c.copy(&clone.current_thread.value());
            let (Kind::Thread(main), Kind::Thread(current)) = (main.kind(), current.kind()) else {
                unreachable!("a thread's copy is a thread");
            };
            clone.main_thread = main;
            clone.current_thread = current;
            for hooks in &mut clone.interval_insert_hooks {
                *hooks = c.copy(hooks);
            }
            // No change is being made in the image.
            clone.last_overlay_modification_hooks = Vec::new();
            clone.fundamental_mode_name = c.copy(&clone.fundamental_mode_name);
            for notification in &mut clone.pending_file_notifications {
                if let Some(event) = &notification.raw_event {
                    notification.raw_event = Some(c.copy(event));
                }
                for (descriptor, callback) in &mut notification.callbacks {
                    *descriptor = c.copy(descriptor);
                    *callback = c.copy(callback);
                }
            }
            for watch in clone.file_notify_watches.values_mut() {
                watch.descriptor = c.copy(&watch.descriptor.clone());
                watch.callback = c.copy(&watch.callback.clone());
            }
            for frame in clone.backtrace_frames.frames_mut() {
                frame.function = c.copy(&frame.function);
                // The clone's frames own their arguments (`clone').
                if let Some(values) = frame.owned_lisp_values_mut() {
                    for arg in values {
                        *arg = c.copy(arg);
                    }
                }
            }
            for installed in &mut clone.frame_environments {
                installed.environment = c.copy(&installed.environment);
            }
            for handler in &mut clone.active_handlers {
                match handler {
                    ActiveHandler::Module | ActiveHandler::Internal(_) | ActiveHandler::Skip(_) => {
                    }
                    ActiveHandler::Bind(conditions, function, _) => {
                        *conditions = c.copy(&conditions.clone());
                        *function = c.copy(&function.clone());
                    }
                    ActiveHandler::Catch(function) => *function = c.copy(&function.clone()),
                    ActiveHandler::Case(heads) => {
                        *heads = heads.iter().map(|head| c.copy(head)).collect();
                    }
                }
            }
            for face in &mut clone.lface_id_to_name {
                *face = c.copy(face);
            }
            for bitmap in &mut clone.fringe_bitmap_states {
                if let Some(definition) = &bitmap.definition {
                    bitmap.definition = Some(c.copy(definition));
                }
                bitmap.face = c.copy(&bitmap.face.clone());
            }
            for composition in &mut clone.composition_states {
                composition.components = c.copy(&composition.components.clone());
            }
            clone.composition_index = CompositionIndex::default();
            if let Some(work) = &mut clone.gstrings.work {
                *work = c.copy(&work.clone());
            }
            for header in &mut clone.gstrings.work_headers {
                *header = c.copy(&header.clone());
            }
            for (header, gstring) in &mut clone.gstrings.entries {
                *header = c.copy(&header.clone());
                *gstring = c.copy(&gstring.clone());
            }
            // A template is copied between top-level forms: its specpdl
            // holds bindings alone, no native activation being under way.
            clone
                .specpdl
                .retain(|entry| matches!(entry, SpecpdlEntry::Let(_)));
            for restore in clone.let_records_mut() {
                restore.name = c.copy_symbol(restore.name);
                if let Some(previous) = restore.previous() {
                    restore.set_previous(Some(c.copy(&previous)));
                }
            }
            for restriction in &mut clone.labeled_restrictions {
                if let Some(label) = &restriction.label {
                    restriction.label = Some(c.copy(label));
                }
            }
            clone.process_alist = c.copy(&clone.process_alist);
            // The template's nil and t as it kept them, copies of what they
            // held installed in lispsym's cells, as a load installs what
            // an image carries of them.
            clone.kept_lispsym = None;
            if let Some(kept) = self.kept_lispsym {
                for cells in kept {
                    clone.install_lispsym_cells(&image_install::LispsymCells {
                        function: c.copy(&cells.function),
                        plist: c.copy(&cells.plist),
                        ..cells
                    });
                }
            }
        }

        // Identity-keyed caches: the copied cells have fresh identities, so
        // every cached verdict keyed by (or holding) template cells is
        // stale.  All of these repopulate lazily.
        clone.bc_stack = crate::lisp::bytecode::vm::BcStack::new();
        clone.bc_frames = Default::default();
        clone.bc_handlers = Default::default();

        // Identity-bearing keys acquire new addresses in the test image.
        // Rehash only after the complete graph is relocated, preserving
        // cycles and sharing through the copier memo. A private template
        // may also have a user hash callback; invoke its real function on
        // the copied key. Never retain a template address-derived hash.
        // The production dumper still rejects user-defined hash tests, as
        // GNU pdumper.c does. This is the host fixture's graph-copy boundary.
        clone.inhibit_garbage_collection();
        for table in copier.hash_tables {
            for (slot, key, _) in table.entries() {
                let hash = crate::lisp::primitives::hash_table_hash_code(
                    &mut clone,
                    table,
                    &key,
                    &mut Env::new(),
                )
                .expect("copied hash table's function must accept its existing keys");
                table.set_stored_hash(slot, hash);
            }
            table.rebuild_index();
        }
        clone.allow_garbage_collection();
        // A copied buffer starts with no windows counted; the copied
        // windows show the copies.
        clone.recount_buffer_windows();
        // The copy's symbols forward to its own C variables and to the
        // kboard of its selected frame's terminal.
        clone.select_current_kboard();
        clone.connect_forwarded_eval_cells();
        clone.connect_kboard_variables();

        drop(symbol_scope);
        clone.select_symbol_owner();
        clone
    }

    /// Select a private editor at the host fixture boundary before reading
    /// forms or constructing expected Lisp objects. Ordinary interpreter/VM
    /// execution does not perform this selection on individual operations.
    #[cfg(test)]
    pub(crate) fn select_symbol_owner(&self) {
        self.globals.symbol_owner().select();
    }
}

/// Counts live template-derived interpreters (issue #11).  The image
/// template shares Rc graphs with its clones, which is sound only while
/// uses never overlap across threads; the token's Drop keeps this count
/// honest so the template path can refuse concurrent use loudly instead
/// of racing.
pub(crate) static IMAGE_TEMPLATE_ACTIVE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub(crate) struct ImageTemplateToken;

impl Drop for ImageTemplateToken {
    fn drop(&mut self) {
        IMAGE_TEMPLATE_ACTIVE.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// An execution shell owning the editor state while it is active.
///
/// Keeping the payload separate allows a suspension boundary to transfer its
/// ownership to another shell without aliasing the parked shell's mutable
/// references. A parked shell must not be dereferenced until its state returns.
pub struct Interpreter {
    state: Option<InterpreterStateOwner>,
}

/// Own one stable allocation by the raw pointer `Box::into_raw' gave.
/// Moving this owner makes no uniqueness assertion about what it points to,
/// and every reference into the allocation is made from that one pointer,
/// as is any place of it another module publishes (`as_ptr').  Only its
/// final Drop restores the Box.  It owns the editor state
/// (`InterpreterStateOwner') and the native runtime's shared state and
/// thread state (native_comp/runtime.rs), for the same reason.
///
/// The editor state: the root registry and suspended continuations retain
/// raw pointers into it, and its Drop comes after execution and borrowed
/// GC views have ended.
///
/// The pointer is the one `Box::into_raw' gave, and every reference into
/// the state is made from it: the shell's `Deref' and `DerefMut' for the
/// interpreter that owns it, `registered_gc_view' for a collection in
/// another (the registry keeps this pointer's address, its provenance
/// exposed).  They are siblings, so each must be dead before the next is
/// made and used: the owner's end with the statement that borrows the
/// shell, and the collector's are made only while the owner is not
/// executing (see `registered_gc_view').  A Box here instead would be
/// retagged as unique at every move of the owner, and a collector's
/// access through the registry's older pointer would then conflict with
/// the Box's next use.
pub(crate) struct StateOwner<T>(std::ptr::NonNull<T>);

type InterpreterStateOwner = StateOwner<InterpreterState>;

impl<T> StateOwner<T> {
    pub(crate) fn new(state: T) -> Self {
        Self(std::ptr::NonNull::new(Box::into_raw(Box::new(state))).expect("allocated state"))
    }

    /// The allocation's own pointer, for a place of it made with no
    /// reference between (`&raw mut (*pointer).field').
    #[inline(always)]
    pub(crate) fn as_ptr(&self) -> *mut T {
        self.0.as_ptr()
    }
}

impl<T: Clone> Clone for StateOwner<T> {
    fn clone(&self) -> Self {
        Self::new((**self).clone())
    }
}

impl<T> std::ops::Deref for StateOwner<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        // SAFETY: the active owner or a scoped GC view keeps the allocation
        // alive. Callers must finish field borrows before resuming execution.
        unsafe { self.0.as_ref() }
    }
}

impl<T> std::ops::DerefMut for StateOwner<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: execution is serialized; ownership transfers leave the
        // old shell parked. GC's mutable view is restricted to sweep cleanup.
        unsafe { self.0.as_mut() }
    }
}

impl<T> Drop for StateOwner<T> {
    fn drop(&mut self) {
        // SAFETY: new consumes exactly one Box. Continuations transfer this
        // owner, Clone allocates a distinct state, and GC views never drop it.
        unsafe { drop(Box::from_raw(self.0.as_ptr())) };
    }
}

impl Interpreter {
    /// Borrow a registered state for the collector without creating a second
    /// Box or transferring ownership from its execution shell.
    ///
    /// # Safety
    /// STATE must remain registered and allocated for the entire view. The
    /// caller may only read roots or perform serialized sweep cleanup, must
    /// respect outstanding field borrows, and must not take or drop the state.
    ///
    /// The view's references are made from the owner's own pointer
    /// (`register_state_as_root'), beside the owner's.  That is sound
    /// while no reference the owner made is used again after the view's:
    /// while the interpreter that owns STATE is not executing.  It is
    /// another interpreter's than COLLECTOR, the collecting one (the Lisp
    /// threads of one interpreter share its state), so it is either idle
    /// on this OS thread (the tests' image template, a test's second
    /// interpreter) or belongs to an OS thread that waits for the runtime,
    /// which this one holds for the whole collection, as thread.c's
    /// mark_threads reads the thread_state of threads that wait for
    /// global_lock.  Such a thread may wait in the middle of its Lisp, its
    /// lisp_eval_depth above 0, as a GNU thread does in thread_select or
    /// sys_cond_wait: it runs nothing until it holds the runtime again.
    /// What would be executing is an interpreter whose evaluation is
    /// under way on this OS thread, below
    /// the collection.  Checked builds assert that neither is so: the
    /// runtime held, and every native call active on this thread
    /// COLLECTOR's, the only way another interpreter's Lisp runs under
    /// this one's (`native_comp::native_calls_are_all').
    unsafe fn registered_gc_view(
        state: usize,
        collector: *const Interpreter,
    ) -> std::mem::ManuallyDrop<Self> {
        let pointer = std::ptr::NonNull::new(state as *mut InterpreterState)
            .expect("registered state is non-null");
        // Construct all potentially fallible fields before the non-owning
        // owner-shaped reference, so unwinding cannot drop the live state.
        let view = std::mem::ManuallyDrop::new(Self {
            state: Some(StateOwner(pointer)),
        });
        debug_assert!(
            crate::lisp::runtime::held(),
            "a collection views another state only while its OS thread holds the runtime"
        );
        debug_assert!(
            crate::lisp::native_comp::native_calls_are_all(collector),
            "a collection views another interpreter's state only while no other \
             interpreter's evaluation is under way on its OS thread"
        );
        view
    }
}

impl Clone for Interpreter {
    /// A copy's state is a root set of its own from the moment it exists.
    fn clone(&self) -> Self {
        crate::lisp::runtime::ensure_held();
        assert!(
            self.state.is_none() || self.all_threads().all(|thread| !thread.has_stack()),
            "cannot clone an editor with suspended threads"
        );
        let clone = Self {
            state: self.state.clone(),
        };
        if clone.state.is_some() {
            clone.register_state_as_root();
        }
        clone
    }
}

impl Drop for InterpreterState {
    fn drop(&mut self) {
        // The profiler reads no frame of a state going away (S-SIGPROF).
        crate::lisp::primitives::profiler::backtrace_freed(self.backtrace_frames.block());
        // The stacks of the threads that never ran go with the state; the
        // shutdown ran the others to their ends
        // (`unwind_suspended_threads_for_shutdown').
        for thread in self.all_threads() {
            drop(thread.continuation.take());
        }
        // What its processes hold of the operating system goes with it,
        // as the side table of their states went: an embedding's children
        // terminated and reaped, their descriptors closed.
        self.release_process_hosts(false);
        // Its C variables go with it; a symbol forwarded to one, which a
        // later reader can still name, keeps the value in its cell.
        self.disconnect_forwarded_eval_cells();
        crate::lisp::alloc::unregister_state(std::ptr::from_mut::<InterpreterState>(self) as usize);
    }
}

impl std::ops::Deref for Interpreter {
    type Target = InterpreterState;

    /// Every field access of the shell comes through here (and DerefMut);
    /// the checked unwrap's test at each was about 4% of an interpreted
    /// call. Builds with debug assertions (the gate profile) keep it.
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        debug_assert!(self.state.is_some(), "interpreter shell is parked");
        // SAFETY: a shell is parked only while its payload is away: the
        // thread and continuation drivers and `suspend_payload' take the
        // state, hand it to a continuation (or the driving stack) and put
        // the returned state back before the shell is used again. Nothing
        // reaches a parked shell in between: the payload runs under its
        // own shell, and the collector and the resume scope hold the state,
        // not the shell.
        unsafe { self.state.as_deref().unwrap_unchecked() }
    }
}

impl std::ops::DerefMut for Interpreter {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        debug_assert!(self.state.is_some(), "interpreter shell is parked");
        // SAFETY: as Deref's.
        unsafe { self.state.as_deref_mut().unwrap_unchecked() }
    }
}

/// search.c's saved_search_regs with saved_last_thing_searched: the
/// match data save_search_regs put aside, none while NUM_REGS is 0.
#[derive(Clone, Debug, Default)]
pub struct SavedSearchRegs {
    pub match_data: Option<Vec<Option<(usize, usize)>>>,
    pub num_regs: usize,
    pub last_thing_searched: Option<crate::lisp::types::BufferRef>,
}

/// The uniquely owned editor payload. Thread switching must also save and
/// restore the per-thread execution fields; moving this allocation alone does
/// not implement a scheduler. This type is public only as the Deref target.
#[derive(Clone)]
pub struct InterpreterState {
    /// Present only on interpreters cloned from the test image template.
    /// Never read: it exists for its Drop, which decrements the live-clone
    /// counter that keeps template use single-threaded.
    #[allow(dead_code)]
    pub(crate) image_template_token: Option<std::sync::Arc<ImageTemplateToken>>,
    /// The test image template's nil and t as it was made, which each of
    /// its clones installs in lispsym's cells (`keep_lispsym_cells'), as
    /// a load installs an image's (pdumper's RELOC_EMACS_COPY_FROM_DUMP).
    #[cfg(test)]
    pub(crate) kept_lispsym: Option<[image_install::LispsymCells; 2]>,
    /// The symbols' value cells, alias redirects and `declared_special' /
    /// `SYMBOL_LOCALIZED' flags, indexed by symbol id (data.c's
    /// `Lisp_Symbol' fields, per interpreter).  Bound values enumerate in
    /// first-binding order.
    globals: SymbolCells,
    /// The C variables the evaluator reads (globals.h's emacs_globals),
    /// which their symbols forward to: each one's value is there alone
    /// while its symbol is neither localized nor detached by `makunbound'.
    /// The image carries them as root slots (the DEFVAR_LISPs) and through
    /// their symbols' values (the rest), which install_image stores back.
    pub(crate) c_variables: c_variables::CVariables,
    /// eval.c's Vrun_hooks cleared: shut_down_emacs has begun, and no hook
    /// runs from then on.
    pub(crate) hooks_cleared: bool,
    /// process.c's inhibit_sentinels, set by shut_down_emacs: exec_sentinel
    /// runs no sentinel from then on.
    pub(crate) inhibit_sentinels: bool,
    /// process.c's fd_callback_info[fd].thread: the descriptors
    /// `set-process-thread' locked to a thread, which no other thread's
    /// wait selects on; a descriptor keeps its lock until the thread dies.
    pub(crate) fd_thread_locks: std::collections::HashMap<i32, ThreadRef>,
    /// Ffuncall's depth bound for a call that does nothing else on its way
    /// in (`plain_bcall_entry'): MAX_LISP_EVAL_DEPTH, or below every depth
    /// while a quit or a termination is pending, calls are profiled or
    /// the debugger is to be entered at the next call (debug_on_next_call,
    /// which the full entries' do_debug_on_call answers).  Every store of
    /// those refreshes it (`refresh_call_depth_gate').
    call_depth_gate: i64,
    /// eval.c's Vsignaling_function: the function signal_or_quit found
    /// below `signal''s frame (and `error''s), for cmd_error to report.
    pub(crate) signaling_function: Value,
    /// eval.c's Vautoload_queue: nil, or while an autoload's or
    /// `require''s file loads t followed by the definitions `defalias'
    /// replaced and the `features' lists `provide' replaced, newest first,
    /// for un_autoload to put back if the load signals.
    pub(crate) autoload_queue: Value,
    /// emacs.c's clearing of gflags.will_dump_ before the error an
    /// autoload or `require' in the dumping process signals.
    pub(crate) will_dump_reported: bool,
    /// coding.c's Vcode_conversion_reused_workbuf: the id of the
    /// " *code-conversion-work*" buffer code_conversion_save made, which
    /// is never killed by a conversion.
    pub(crate) code_conversion_reused_workbuf: Option<u64>,
    /// coding.c's reused_workbuf_in_use.
    pub(crate) reused_workbuf_in_use: bool,
    /// print.c's Vprin1_to_string_buffer: the id of the " prin1" buffer
    /// buffer.c's init_buffer_once makes with its hooks inhibited and keeps
    /// out of the buffer list; made when first printed into.
    pub(crate) prin1_to_string_buffer: Option<u64>,
    /// print.c's Vprint__unreadable_callback_buffer: the buffer current
    /// when the innermost print_prepare ran, where
    /// `print-unreadable-function' is called.
    pub(crate) print_unreadable_callback_buffer: Option<u64>,
    /// macros.c's C `executing_kbd_macro', the macro most recently started:
    /// unlike `executing-kbd-macro' it outlives an error that unwinds the
    /// macro, so cmd_error can say how far the macro got.
    pub(crate) executing_kbd_macro: bool,
    /// macros.c's executing_kbd_macro_iterations.
    pub(crate) kbd_macro_iterations: i64,
    /// data.c set_internal: storing void into a variable forwarded to a C
    /// slot (DEFVAR_LISP/BOOL/INT) detaches the symbol from that slot and
    /// leaves it void, so `boundp' reads nil and the built-in fallback no
    /// longer answers for it.  A later store makes a plain, uncoerced
    /// variable while native readers still use the C slot. The direct
    /// evaluator fields above own their values and use nil markers here;
    /// other forwarded slots retain their detached values in this map.
    pub(crate) detached_forwarded_variables:
        HashMap<SymbolName, Value, crate::lisp::types::IdentityBuildHasher>,
    /// THREAD_EVENTs `thread-signal' queued for the main thread
    /// (keyboard.c kbd_buffer_store_event), delivered by the input reader
    /// through `special-event-map'.
    pub(crate) pending_thread_events: Vec<Value>,
    pub(crate) pending_funcalls: Vec<Value>,
    /// What keyboard.c:timer_check last returned: how long until the first
    /// timer of its copied lists still waiting is ripe, None with none.
    pub(crate) timer_check_delay: Option<std::time::Duration>,
    pub(crate) lisp_eval_depth: usize,
    /// alloc.c's nesting counter.  Hash-table user tests enter this section
    /// so arbitrary callback Lisp cannot collect the table being probed.
    garbage_collection_inhibited: usize,
    pub(crate) kbd_macro_definition: Vec<Value>,
    pub(crate) kbd_macro_committed_len: usize,
    pub(crate) keyboard_input: KeyboardInputState,
    pub(crate) command_loop_recursion_depth: usize,
    minibuffer_runtime: MinibufferRuntimeState,
    /// minibuf.c's Vminibuffer_list: the buffer get_minibuffer made for
    /// each depth (nil where none has been), a killed one kept until
    /// get_minibuffer replaces it.
    pub(crate) minibuffer_list: Vec<Value>,
    /// Monotonic identity for a read-minibuffer activation.  The TTY uses
    /// it to distinguish a new read from another redraw of the same reused
    /// ` *Minibuf-N*' buffer, so grow-only height does not leak between
    /// consecutive or nested reads.
    minibuffer_activation_count: u64,
    /// Scoped module handles, global references and retained libraries.
    pub(crate) modules: crate::lisp::modules::ModuleState,
    /// The live libgccjit arena and runtime ABI state owned by GNU's `comp.c`
    /// in the reference implementation.  All compiler policy and LIMPLE
    /// remain in the unchanged `comp.el` frontend.
    pub(crate) native_compiler: crate::lisp::native_comp::NativeCompilerState,
    /// fileio.c `realmask': the complement of `default-file-modes', read
    /// from the process umask at startup (init_fileio) and kept in step
    /// with it by `set-default-file-modes', which sets the process umask
    /// as GNU does so that every file and directory the runtime creates
    /// (and every subprocess) sees it.
    pub(crate) default_file_modes: i64,
    /// GNU's process-local time-zone rule.  Keep it interpreter-local here:
    /// Rust tests run interpreters concurrently in one host process, so
    /// mutating the host `TZ' would leak state between otherwise isolated
    /// Emacs instances.
    pub(crate) local_time_zone_rule: Value,
    /// lread.c's initial_obarray, Vobarray's first value: a PVEC_OBARRAY
    /// whose buckets are this editor's (`globals', `StandardBuckets').
    standard_obarray: crate::lisp::types::obarray::ObarrayRef,
    /// The current buffer being operated on.
    pub buffer: crate::lisp::types::BufferRef,
    /// Keymap selected by `use-global-map'.  GNU keeps this independently
    /// from the Lisp variable `global-map'.
    current_global_map: Option<Value>,
    /// The ID of the current buffer.
    current_buffer_id: u64,
    /// window.c's selected_window: none only while the first frame's
    /// windows are being made.
    selected_window: Option<primitives::WindowRef>,
    /// minibuf.c's minibuf_selected_window: the window selected when the
    /// minibuffer was entered.
    minibuffer_selected_window: Option<primitives::WindowRef>,
    /// window.c's minibuf_window: the minibuffer window a read uses, the
    /// selected frame's at each frame switch (move_minibuffers_onto_frame)
    /// and at a read's start and end (choose_minibuf_frame), or the one
    /// `set-minibuffer-window' named since.  None only while the first
    /// frame's windows are being made.
    minibuf_window: Option<primitives::WindowRef>,
    /// window.c's old_selected_window: the window selected when the last
    /// window-change cycle completed.
    pub(crate) old_selected_window: Option<primitives::WindowRef>,
    /// Monotonic selection stamp used by `window-use-time'.
    window_select_count: i64,
    /// xdisp.c's windows_or_buffers_changed: nonzero when the next
    /// redisplay must consider every window, REDISPLAY_SOME (2) for those
    /// wset_redisplay, fset_redisplay and bset_redisplay marked, another
    /// value (the number of the site that set it, which
    /// `redisplay--all-windows-cause' counts) for all of them.  The
    /// initial frame starts garbaged.
    pub(crate) windows_or_buffers_changed: i32,
    /// xdisp.c's update_mode_lines: nonzero when the next redisplay must
    /// display mode lines, REDISPLAY_SOME for those of the windows marked
    /// (bset_update_mode_line), another value for every window's.
    pub(crate) update_mode_lines: i32,
    /// xfaces.c's face_change: a face definition every frame's realized
    /// faces depend on changed, so the next init_iterator frees them all,
    /// and redisplay_internal considers every window.
    pub(crate) face_change: bool,
    /// frame.c's live frame list. A frame owns its state and graph; deleting
    /// it removes this root, while escaped Lisp references retain the object.
    pub(crate) frame_states: Vec<crate::lisp::types::FrameRef>,
    pub(crate) next_frame_id: u64,
    /// frame.c's tty_frame_count: the number in the F<num> name of the
    /// last terminal frame named, the initial frame's 1 to start.
    pub(crate) tty_frame_count: i64,
    /// frame.c's selected_frame and old_selected_frame, nil until
    /// make_initial_frame makes the first frame.
    pub(crate) selected_frame: Option<crate::lisp::types::FrameRef>,
    pub(crate) old_selected_frame: Option<crate::lisp::types::FrameRef>,
    /// dispnew.c's internal frame/buffer menu state vector.
    frame_and_buffer_state: Value,
    pub(crate) terminals: Vec<crate::lisp::types::TerminalRef>,
    next_terminal_id: u64,
    /// Inactive buffers keyed by ID.
    inactive_buffers: Vec<(u64, crate::lisp::types::BufferRef)>,
    /// buffer.c's Vbuffer_alist: each live buffer's id with its name, the
    /// buffer's own BVAR (b, name) object, in buffer-list order.
    pub buffer_list: Vec<(u64, Value)>,
    /// Next buffer ID for identity tracking.
    next_buffer_id: u64,
    /// charset.c's Vcharset_hash_table (staticpro'd): an eq hash table of
    /// each charset's attribute vector (charset_attr_index's slots) under
    /// its name and each alias (Fdefine_charset_alias).
    pub(crate) charset_hash_table: crate::lisp::types::HashTableRef,
    /// charset.c Vemacs_mule_charset_list (staticpro'd): a Lisp list of the
    /// ids of the charsets with an emacs-mule id, in definition order until
    /// `set-charset-priority' conses it anew in priority order.
    pub(crate) emacs_mule_charset_list: Value,
    /// charset.c Vcharset_ordered_list (staticpro'd): a Lisp list of every
    /// charset's id in priority order, the supplementary charsets last.
    charset_ordered_list: Value,
    /// coding.c's Vsjis_coding_system: the most recently defined
    /// shift-jis-type coding system.  decode-sjis-char/encode-sjis-char
    /// convert through ITS charset list -- japanese.el defines
    /// japanese-shift-jis-2004 after japanese-shift-jis, so the
    /// primitives answer through the JIS X 0213 charsets while the
    /// `sjis' string codec stays on JIS X 0208.
    pub(crate) sjis_coding_system: SymbolName,
    /// coding.c's Vbig5_coding_system, same contract as sjis above.
    pub(crate) big5_coding_system: SymbolName,
    /// charset.c's charset_table: each charset's struct charset at its id
    /// (CHARSET_FROM_ID), made by `define-charset-internal'.
    pub(crate) charset_table: Vec<crate::lisp::primitives::coding::charset_table::Charset>,
    /// ISO charset associations keyed by (dimension, chars, final).
    iso_charsets: Vec<(i64, i64, u32, SymbolName)>,
    /// charset.c Viso_2022_charset_list (staticpro'd): a Lisp list of the
    /// ids of the charsets with an ISO final byte, which a definition
    /// extends in place (nconc2) and `set-charset-priority' conses anew in
    /// priority order; a full-support ISO-2022 coding holds the list it was
    /// set up for (setup_iso_safe_charsets' EQ test).
    iso_2022_charset_list: Value,
    /// charset.c Vcharset_non_preferred_head: the tail of the ordered list
    /// that `set-charset-priority' did not move to the front; char_charset
    /// answers `unicode' for a Unicode character on reaching it (EQ).
    charset_non_preferred_head: Value,
    /// coding.c's Vcoding_system_hash_table (staticpro'd): an eq hash
    /// table of each coding system name's spec vector [ATTRS ALIASES
    /// EOL-TYPE], an alias another key to its target's spec; a coding id
    /// is the index of a name's entry (CODING_SYSTEM_ID).
    pub(crate) coding_system_hash_table: crate::lisp::types::HashTableRef,
    /// ccl.c's Vccl_program_table: a vector whose slots are nil or a
    /// registered program's [NAME CCL_PROG RESOLVEDP UPDATEDP]; a symbol
    /// names its slot by its `ccl-program-idx' property.
    pub(crate) ccl_program_table: Value,
    /// ccl.c's statics, the running process's.
    pub(crate) ccl_statics: crate::lisp::primitives::ccl::CclStatics,
    /// coding.c's `coding_categories[].id': the id of the coding system
    /// standing for each category in detection (CODING_ID_NAME of it the
    /// symbol it was set up as), by `enum coding_category' index.
    pub(crate) coding_category_representatives: Vec<Option<usize>>,
    /// coding.c's `coding_priorities': the categories in detection order.
    pub(crate) coding_category_priorities: Vec<usize>,
    pub(crate) safe_terminal_coding: Option<SymbolName>,
    input_interrupt_mode: bool,
    /// Shared standard category table.
    standard_category_table_id: Option<CharTableRef>,
    /// casetab.c's Vascii_downcase_table, Vascii_upcase_table,
    /// Vascii_canon_table and Vascii_eqv_table.
    standard_case_tables: Option<coding::CaseTables>,
    /// alloc.c's private `gc_elapsed' timespec: the total the Lisp
    /// variable is recomputed from after every collection.
    gc_elapsed_total: f64,
    /// Recycled operand stacks for the byte-code VM: one Vec per active
    /// nesting level, reused across calls to avoid per-call allocation.
    /// bytecode.c's per-thread bytecode stack, its activations' specpdl
    /// entries, and the constants of the activations entered from Rust:
    /// roots for as long as the activations run (alloc.c:mark_threads).
    pub(crate) bc_stack: crate::lisp::bytecode::vm::BcStack,
    /// The suspended callers of the running thread's byte-code
    /// activations, innermost last: each activation's lie above where its
    /// entry found the list (bytecode.c keeps them as frames on the
    /// byte-code stack itself).
    pub(crate) bc_frames: crate::lisp::bytecode::vm::BcFrames,
    /// The catch and condition-case handlers those activations pushed,
    /// innermost last (their part of eval.c's handlerlist; the tags and
    /// clauses are rooted by the registries of active catches and
    /// handlers).
    pub(crate) bc_handlers: crate::lisp::bytecode::vm::BcHandlers,
    /// Live Rust-owned operand/context roots, independent of the reusable pool.
    stack_roots: roots::StackRoots,
    /// Recycled argument buffers for backtrace frames, same idea.
    /// The grammars loaded, by language (their libraries never unloaded).
    treesit_languages: Vec<TreeSitterLanguageState>,
    /// alloc.c's intrusive active and doomed lists. Each callback lives in
    /// its finalizer object, with no id table or copied callback queue.
    finalizers: crate::lisp::alloc::FinalizerList,
    doomed_finalizers: crate::lisp::alloc::FinalizerList,
    /// alloc.c:number_finalizers_run.
    pub(crate) finalizers_run: u64,
    /// Set while startup reconstructs the image by running loadup.el: the
    /// dump call there is the point where temacs would write the file,
    /// and this process hands off instead of writing one.
    pub(crate) image_reconstruction_handoff: bool,
    /// pdumper.c's `dump_private': the image this process loaded, if any
    /// (`dump_loaded_p'), with what `pdumper-stats' reports of it.
    pdumper_loaded: Option<PdumperLoadRecord>,
    /// gcstat's free counts from the last collection's sweeps, which
    /// `garbage-collect' reports.
    sweeps_free_counts: FreeObjectCensus,
    /// Buffer-local variable cells grouped by buffer, in per-buffer insertion
    /// order.  GNU's buffer slot lookup is constant-time; mode-heavy code must
    /// not scan every other live buffer's locals on each variable read.
    buffer_locals: BufferLocalBindings,
    /// Each plain buffer-local variable's binding last read or stored, by
    /// buffer (data.c's blv `where' and `valcell').
    loaded_bindings: LoadedBindings,
    /// eval.c's specpdl: the dynamic bindings and native code's unwind
    /// records, innermost last.
    specpdl: Vec<SpecpdlEntry>,
    /// Marker-tracked labeled restrictions, with the innermost entry last.
    labeled_restrictions: Vec<LabeledRestriction>,
    /// GNU connect_counter: numbers accepted server-child connections
    /// (unix children are named "NAME <N>" from it).
    pub(crate) network_connect_counter: u64,
    /// File currently being loaded, if any.
    current_load_file: Option<String>,
    /// Physical standard-Lisp source prefix and the build-tree prefix GNU's
    /// dumped load path exposes for that source.  File reads stay isolated;
    /// observable load provenance follows the image/runtime contract.
    load_source_provenance_remap: Option<(PathBuf, PathBuf)>,
    // File the currently-running ERT test was defined in; used by
    // `ert-resource-directory' without making `load-file-name' non-nil
    // during test bodies (it is nil there in GNU).
    #[cfg(test)]
    pub(crate) ert_test_source_file: Option<String>,
    #[cfg(test)]
    pub(crate) current_ert_test_name: Option<String>,
    /// Results from the most recent ERT run.
    #[cfg(test)]
    pub test_results: Vec<TestOutcome>,
    /// Selected test names from the most recent ERT run.
    #[cfg(test)]
    pub last_selected_tests: Vec<String>,
    /// A `kill-emacs` request waiting for the process-owning batch boundary.
    /// Keeping it explicit prevents an internal error-demotion path from
    /// accidentally turning the native noreturn primitive into a catchable
    /// Lisp condition.
    pending_termination: Option<EmacsTermination>,
    /// Set while the exit after a C stack overflow (`c_stack_overflow')
    /// travels to the command loop: the frames it leaves pop their specpdl
    /// entries without undoing them, as the siglongjmp past them and
    /// init_eval's `specpdl_ptr = specpdl' do in GNU.
    pub(crate) c_stack_overflow_exit: bool,
    /// The lowest Lisp depth at which a call entry tests the C stack
    /// (continuations::c_stack_safe_depth of the smallest stack seen): the
    /// call gate is no higher, so the fast entries never need the test.
    c_stack_safe_depth: i64,
    /// keyboard.c's return_to_command_loop, set: how many command loops
    /// are running, so that a C stack overflow has one to return to.
    pub(crate) command_loops_entered: usize,
    /// The latest regexp match data in buffer coordinates.
    pub last_match_data: Option<Vec<Option<(usize, usize)>>>,
    /// search.c's last_thing_searched when it is a buffer: the buffer
    /// object the match data's positions are in, kept (and printed in
    /// `match-data') after the buffer is killed; string searches leave
    /// this unset.
    pub last_thing_searched: Option<crate::lisp::types::BufferRef>,
    /// search.c's search_regs.num_regs: the registers allocated for the
    /// match data, 0 before any search, grown as regex-emacs.c and
    /// Fset_match_data grow them and never shrunk.
    pub search_regs_num_regs: usize,
    /// search.c's saved_search_regs and saved_last_thing_searched: the
    /// match data a process filter or sentinel found, put aside by its
    /// first search.
    pub saved_search_regs: SavedSearchRegs,
    /// emacs.c's running_asynch_code: a process filter or sentinel runs.
    pub running_asynch_code: bool,
    /// indent.c's last_known_column, last_known_column_point and
    /// last_known_column_modified: the column `current-column' answers
    /// while point and the buffer's modiff stay as they were (a point of
    /// 0, no position, when invalid).
    pub(crate) last_known_column: (usize, usize, crate::buffer::ModCount),
    /// keyboard.c's buffer_before_last_command_or_undo: the buffer whose
    /// point the last command or `undo-boundary' recorded, which alone
    /// holds that point (`point_before_last_command_or_undo').
    pub(crate) buffer_before_last_command_or_undo: Option<u64>,
    /// The matcher's registers in text offsets (search.c's search_regs
    /// before a search converts them to positions), held between searches
    /// so their allocation serves every search: lent to a search by their
    /// box, none while one holds them (a search inside it has its own).
    pub(crate) search_registers: Option<Box<crate::lisp::regex_emacs::Registers>>,
    pub message_capture_stack: Vec<MessageCapture>,
    /// Last character written to the batch `standard-output' stream.
    ///
    /// GNU's `terpri' keeps this process-local printer state so ENSURE can
    /// decide whether stdout is already at the beginning of a line.  Keep it
    /// interpreter-local because Rust tests run independent interpreters in
    /// parallel inside one host process.
    pub(crate) batch_standard_output_last_char: Option<u32>,
    /// xdisp.c `noninteractive_need_newline': set by every batch write to
    /// stdout (print.c printchar/strout), cleared by `message', which
    /// first emits a newline on stderr when it is set.
    pub(crate) batch_stdout_need_newline: bool,
    /// Largest `#N=' label allocated by GNU's native printer.  print.c keeps
    /// this counter separately from the dynamically bound
    /// `print-number-table': `print--preprocess' resets it even when its
    /// temporary table is later unwound, and continuous printer calls reuse
    /// it while their public table remains non-nil.
    pub(crate) print_number_index: usize,
    /// print.c's `print_depth', `being_printed', `new_backquote_output'
    /// and `print_buffer'.
    pub(crate) print_globals: crate::lisp::primitives::print::PrintGlobals,
    /// window.c's `sequence_number': the last one given a window, which
    /// keeps its own (struct window's `sequence_number').
    pub(crate) window_sequence_number: i64,
    pub lossage_size: i64,
    interactive_call_depth: usize,
    /// xfaces.c's lface_id_to_name: each Lisp face's symbol at its id.
    pub(crate) lface_id_to_name: Vec<Value>,
    pub(crate) font_selection_order: [String; 4],
    pub(crate) alternative_font_family_alist: Value,
    pub(crate) alternative_font_registry_alist: Value,
    pub(crate) tty_suppress_bold_inverse_default_colors: bool,
    /// fontset.c's staticpro'd Vfontset_table: the fontsets by id, each a
    /// char-table of purpose `fontset' (FONTSET_ID, FONTSET_NAME,
    /// FONTSET_ASCII, FONTSET_BASE, FONTSET_FRAME, FONTSET_NOFONT_FACE,
    /// FONTSET_DEFAULT and FONTSET_FALLBACK in its extra slots), the
    /// default fontset at id 0; nil until the purpose's extra slots are
    /// known at construction.
    pub(crate) fontset_table: Value,
    pub(crate) fringe_bitmap_states: Vec<FringeBitmapState>,
    pub(crate) composition_states: Vec<CompositionState>,
    pub(crate) composition_index: CompositionIndex,
    pub(crate) gstrings: GstringCache,
    /// Raw etc/DOC byte offsets installed in built-in subroutine objects by
    /// `Snarf-documentation`, keyed by the canonical native function name.
    pub(crate) builtin_doc_offsets: HashMap<String, i64>,
    syntax_code_objects: Value,
    /// keymap.c's staticpro'd unicode_case_table belongs to one editor.
    /// Keeping it with that state also isolates successive embedded editors.
    pub(crate) unicode_menu_case_table: Value,
    /// keymap.c's staticpro'd where_is_cache (a hash table from bindings to
    /// their sequences, for where-is-internal without menus) and
    /// where_is_cache_keymaps (the keymaps it was built for, t while it is
    /// being filled).
    pub(crate) where_is_cache: Value,
    pub(crate) where_is_cache_keymaps: Value,
    /// keyboard.c's item_properties and menu_bar_items' vector, and
    /// menu.c's menu_items with its bookkeeping (staticpro'd there).
    pub(crate) menu: crate::lisp::primitives::menu::MenuState,
    /// font.c's staticpro'd font_style_table: a vector of the weight,
    /// slant and width tables, at first the values of `font-weight-table',
    /// `font-slant-table' and `font-width-table' themselves (nil until a
    /// font property is first read), and a longer copy of one after
    /// font_style_to_value registers a style name it lacked.
    pub(crate) font_style_table: Value,
    standard_syntax_table_id: CharTableRef,
    /// lread.c's static-protected Vloads_in_progress, not a Lisp variable.
    pub(crate) loads_in_progress: Value,
    /// Features whose `require' loads are active, innermost last.  This is
    /// GNU's `require_nesting_list', not an alternate source of provided
    /// features: bounded recursive requires are part of the loader contract.
    require_nesting: Vec<SymbolName>,
    lambda_capture_overrides: Vec<bool>,
    combined_after_change: Option<CombinedAfterChangeState>,
    /// textprop.c's interval_insert_behind_hooks and
    /// interval_insert_in_front_hooks: the hooks the last insertion check
    /// in a buffer with intervals found beside the insertion, run after
    /// each insertion until another check replaces them.
    pub(crate) interval_insert_hooks: [Value; 2],
    /// buffer.c's staticpro'd last_overlay_modification_hooks, its used
    /// part: each hook list report_overlay_modification found before the
    /// last change of a buffer with overlays, with its overlay
    /// (add_overlay_mod_hooklist's pair), run before that change and
    /// after whichever change next asks.
    pub(crate) last_overlay_modification_hooks: Vec<(Value, crate::overlay::OverlayRef)>,
    /// buffer.c's staticpro'd QSFundamental: the "Fundamental" every
    /// buffer's `mode-name' starts as (reset_buffer_local_variables).
    pub(crate) fundamental_mode_name: Value,
    /// process.c's Vprocess_alist: (NAME . PROCESS) for each process not
    /// yet removed, the newest first.  A process taken off it is alive
    /// while something else reaches it.
    process_alist: Value,
    /// process.c's update_tick: process_tick when status_notify last
    /// began, which its callers compare process_tick with.
    process_update_tick: u64,
    pending_file_notifications: Vec<PendingFileNotification>,
    file_notify_watches: HashMap<i64, FileNotifyWatch>,
    #[cfg(target_os = "macos")]
    file_notify_kqueue: Option<FileNotifyHostQueue>,
    #[cfg(target_os = "linux")]
    file_notify_inotify: Option<FileNotifyHostQueue>,
    /// thread.c's main_thread, the head of all_threads: the threads not
    /// yet ended, the main thread first and then each in the order made,
    /// linked through their next_thread (`all_threads').
    main_thread: ThreadRef,
    /// thread.c's current_thread.
    current_thread: ThreadRef,
    last_thread_error: Option<Value>,
    backtrace_frames: Backtrace,
    /// The lexical environments interpreted code installed, by frame (see
    /// `FrameEnvironment').
    frame_environments: Vec<FrameEnvironment>,
    active_handlers: Vec<ActiveHandler>,
    /// Counts the pushes onto `active_handlers' and the thread switches
    /// that exchange it: while it holds, the stack has only lost entries.
    handler_generation: u64,
    handler_search_memo: Option<HandlerSearch>,
}

/// One entry in the dynamic handler stack, mirroring GNU's handlerlist.
/// `signal' walks this innermost-first: a matching `condition-case' clause
/// stops the search before any outer `handler-bind' functions run, while
/// matching `handler-bind' functions run at the signal point (pre-unwind).
/// One signal's search of the handlers (`HandlerWalk') from the innermost
/// entry.  signal_or_quit searches once per signal; Emaxx asks at every
/// frame boundary the error unwinds through, so the answer is kept while
/// the same error (its box and condition) meets the same stack, or one
/// that lost only entries inside the ones the search stopped at, and the
/// list holds no native record.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HandlerSearch {
    error: usize,
    condition: usize,
    generation: u64,
    /// The collections done when the search was made (`gcs_done'): a
    /// collection since may have freed the condition's symbol and made
    /// another in its cell.
    collections: u32,
    /// The innermost module boundary or matching entry, when it is a
    /// registration; the search stops at the innermost matching
    /// `condition-case'.  None when there is none, or it is a native
    /// record: a condition-case native code pushed.
    pub(crate) decisive: Option<usize>,
}

#[derive(Clone, Debug)]
pub(crate) enum ActiveHandler {
    /// The GNU module API catches every signal and throw at its boundary.
    Module,
    /// One CONDITIONS/HANDLER pair from `handler-bind' (push_handler_bind):
    /// CONDITIONS the object itself, a condition or a list of them that
    /// find_handler_clause walks at each signal, so a handler whose list
    /// holds a child condition and one of its parents runs once.  The
    /// count is Fhandler_bind_1's `bytecode_dest': how many pairs of the
    /// same form lie below this one.
    Bind(Value, Value, u32),
    /// The clause heads of an active `condition-case' (minus :success).
    Case(CaseHeads),
    /// An internal_condition_case of the C core: HANDLERS that are no list
    /// (find_handler_clause answers them for any condition), t or `error';
    /// `error' lets the debugger in (signal_or_quit's `EQ (clause,
    /// Qerror)').
    Internal(InternalHandlers),
    /// eval.c's SKIP_CONDITIONS, pushed while a `handler-bind' handler
    /// runs: a handler search reaching it passes over this many entries
    /// below it, the handler's own form and those between it and the
    /// signal that called the handler.
    Skip(usize),
    /// A CATCHER of TAG (`catch', internal_catch, Bpushcatch): no signal
    /// stops at it, but the search counts it, and `throw' looks for it.
    Catch(Value),
}

/// The clause heads of an active `condition-case': the one of a
/// Bpushconditioncase handler, held as it is, or an interpreted form's,
/// shared as `signal''s copy of the stack shares them.
#[derive(Clone, Debug)]
pub(crate) enum CaseHeads {
    One(Value),
    Many(std::rc::Rc<[Value]>),
}

impl std::ops::Deref for CaseHeads {
    type Target = [Value];

    fn deref(&self) -> &[Value] {
        match self {
            Self::One(head) => std::slice::from_ref(head),
            Self::Many(heads) => heads,
        }
    }
}

impl From<Vec<Value>> for CaseHeads {
    fn from(heads: Vec<Value>) -> Self {
        Self::Many(heads.into())
    }
}

impl FromIterator<Value> for CaseHeads {
    fn from_iter<I: IntoIterator<Item = Value>>(heads: I) -> Self {
        let mut heads = heads.into_iter().collect::<Vec<_>>();
        if heads.len() == 1 {
            Self::One(heads.pop().expect("one head"))
        } else {
            heads.into()
        }
    }
}

/// The two kinds of `ActiveHandler::Internal'.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InternalHandlers {
    /// Qt: the catch-all.
    All,
    /// Qerror: catches as Qt does, and lets the debugger in.
    Error,
}

impl Default for Interpreter {
    fn default() -> Self {
        Self::new()
    }
}

impl Interpreter {
    pub(crate) fn request_termination(&mut self, termination: EmacsTermination) {
        self.pending_termination = Some(termination);
        self.refresh_call_depth_gate();
    }

    pub(crate) fn pending_termination(&self) -> Option<&EmacsTermination> {
        self.pending_termination.as_ref()
    }

    pub(crate) fn take_pending_termination(&mut self) -> Option<EmacsTermination> {
        let termination = self.pending_termination.take();
        self.refresh_call_depth_gate();
        termination
    }

    pub fn new() -> Self {
        Self::construct(false)
    }

    /// The state a process that loads an image starts from: emacs.c:main
    /// runs init_*_once and the syms_of_* functions only `if
    /// (!initialized)', since the dump carries the subrs, DEFSYMs, DEFVAR
    /// values, tables and properties they make, so none of it is made
    /// here (`init_once_and_syms_of'); this process's terminal, frame,
    /// windows, buffers and kboard, the C variables' forwards and the
    /// cached keys are made as `new' makes them.  A process whose image
    /// does not load starts again from `new'.
    pub(crate) fn for_image() -> Self {
        Self::construct(true)
    }

    fn construct(image: bool) -> Self {
        // Only the OS thread that holds the runtime builds an editor: one
        // that does not takes it here and keeps it until it exits, as
        // run_thread takes global_lock before its thread's first Lisp.
        crate::lisp::runtime::ensure_held();
        // Each editor owns the symbols whose fields it will initialize.
        // Select once before constructing any Lisp object; the public entry
        // scope restores its caller on exit. Lisp thread state transfers do
        // not construct a new editor or change this owner.  The selection
        // saves the editor active before, whose contents lispsym's nil and
        // t hold, into its own state, and starts this one's as temacs
        // starts them (an image's load installs its own over them).
        crate::lisp::types::symbols::SymbolOwner::fresh().select();
        primitives::install_user_signal_handlers();
        let initial_terminal =
            crate::lisp::types::TerminalRef::new(0, terminal::TerminalState::initial());
        // thread.c's main_thread, a struct thread_state of its own.
        let main_thread = ThreadRef::allocate(threads::ThreadState::new(Value::Nil, Value::Nil, 0));
        // lread.c:init_obarray_once's initial_obarray.
        let standard_obarray = crate::lisp::types::obarray::LispObarray::initial();
        let syntax_code_objects =
            Value::vector((0..16).map(|code| Value::cons(Value::Integer(code), Value::Nil)));
        let standard_syntax_table_id = initial_syntax_table(syntax_code_objects);
        let local_time_zone_rule = std::env::var("TZ")
            .map(|value| Value::String(value.into()))
            .unwrap_or_else(|_| Value::Symbol("wall".into()));
        let frame_name =
            primitives::make_shared_string_value_with_multibyte("F1".into(), None, true);
        let fringe_bitmap_states = primitives::STANDARD_FRINGE_BITMAPS
            .iter()
            .enumerate()
            .map(|(index, _)| FringeBitmapState {
                id: (index + 1) as i64,
                standard: true,
                definition: None,
                face: Value::Nil,
            })
            .collect();
        let initial_frame = crate::lisp::types::FrameRef::new(
            frame_name,
            FrameState {
                terminal: Some(initial_terminal),
                face_hash_table: None,
                root_window: None,
                selected_window: None,
                minibuffer_window: None,
                old_selected_window: None,
                tty_sized: false,
                id: 1,
                // frame.c:make_frame's 80x25, then make_initial_frame's
                // set_menu_bar_lines (f, 1): the menu bar's line, its
                // change_frame_size delayed until do_pending_window_change.
                width: 80,
                height: 25,
                text_height: 25,
                menu_bar_lines: 1,
                tab_bar_lines: 0,
                new_width: 80,
                new_height: 25,
                new_size_p: true,
                // make_frame's store_frame_param (f, Qminibuffer, Qt).
                param_alist: Value::list([Value::cons(Value::symbol("minibuffer"), Value::T)]),
                focus_frame_id: None,
                left: 0,
                top: 0,
                window_state_change: false,
                change_stamp: 0,
                number_of_windows: 0,
                after_make_frame: true,
                pointer_invisible: false,
                was_invisible: false,
                // frame.c:make_frame: `list1 (buf)', the buffer its root
                // window shows (*scratch*, buffer 0).
                buffer_list: vec![0],
                buried_buffer_list: Vec::new(),
                menu_bar_items: Value::Nil,
                // make_frame: `f->redisplay = true'.
                redisplay: true,
                face_change: false,
                realized_faces_epoch: 0,
                face_cache: std::collections::HashMap::new(),
            },
        );
        initial_terminal.borrow_mut().top_frame = Some(initial_frame);
        let state = InterpreterState {
            image_template_token: None,
            #[cfg(test)]
            kept_lispsym: None,
            detached_forwarded_variables: HashMap::default(),
            pending_thread_events: Vec::new(),
            pending_funcalls: Vec::new(),
            timer_check_delay: None,
            globals: SymbolCells::from_bindings(vec![
                ("main-thread".into(), main_thread.value()),
                ("obarray".into(), Value::Obarray(standard_obarray)),
            ]),
            // The C variables as static storage starts them in a process
            // that loads an image, whose relocations set them; with the
            // syms_of_* steps' values in one that dumps.
            c_variables: if image {
                c_variables::CVariables::static_storage(std::rc::Rc::clone(
                    &initial_terminal.borrow().kboard,
                ))
            } else {
                c_variables::CVariables::new(std::rc::Rc::clone(&initial_terminal.borrow().kboard))
            },
            hooks_cleared: false,
            inhibit_sentinels: false,
            fd_thread_locks: std::collections::HashMap::new(),
            call_depth_gate: if core::profiling() { i64::MIN } else { 1600 },
            signaling_function: Value::Nil,
            autoload_queue: Value::Nil,
            will_dump_reported: false,
            code_conversion_reused_workbuf: None,
            reused_workbuf_in_use: false,
            prin1_to_string_buffer: None,
            print_unreadable_callback_buffer: None,
            executing_kbd_macro: false,
            kbd_macro_iterations: 0,
            lisp_eval_depth: 0,
            garbage_collection_inhibited: 0,
            kbd_macro_definition: Vec::new(),
            kbd_macro_committed_len: 0,
            keyboard_input: KeyboardInputState::default(),
            command_loop_recursion_depth: 0,
            minibuffer_runtime: MinibufferRuntimeState::default(),
            minibuffer_list: Vec::new(),
            minibuffer_activation_count: 0,
            modules: crate::lisp::modules::ModuleState::default(),
            native_compiler: crate::lisp::native_comp::NativeCompilerState::default(),
            default_file_modes: initial_default_file_modes(),
            local_time_zone_rule,
            standard_obarray,
            buffer: crate::lisp::types::BufferRef::new(0, crate::buffer::Buffer::new("*scratch*")),
            current_global_map: None,
            current_buffer_id: 0,
            selected_window: None,
            minibuffer_selected_window: None,
            minibuf_window: None,
            old_selected_window: None,
            window_select_count: 1,
            windows_or_buffers_changed: 1,
            update_mode_lines: 0,
            face_change: false,
            frame_states: vec![initial_frame],
            next_frame_id: 2,
            tty_frame_count: 1,
            selected_frame: Some(initial_frame),
            old_selected_frame: Some(initial_frame),
            frame_and_buffer_state: Value::Nil,
            terminals: vec![initial_terminal],
            next_terminal_id: 1,
            inactive_buffers: vec![(
                1,
                crate::lisp::types::BufferRef::new(1, crate::buffer::Buffer::new("*Messages*")),
            )],
            // GNU's batch `buffer-list' is (*scratch* " *Minibuf-0*"
            // *Messages*); *Messages* joins the list once the minibuffer
            // buffer exists, below.
            buffer_list: Vec::new(),
            next_buffer_id: 2,
            // syms_of_charset: CALLN (Fmake_hash_table, QCtest, Qeq), filled
            // with the five C charsets below, once the state is.
            charset_hash_table: crate::lisp::types::HashTableRef::new(
                crate::lisp::alloc::vectors::hash_tables::standard_descriptor(
                    crate::lisp::eval::RuntimeHashTest::Eq,
                ),
                0,
                0,
            ),
            // The lists and names syms_of_charset and syms_of_coding make
            // (init_once_and_syms_of), which a dumped Emacs takes from its
            // dump (their root groups): init_charset_once's empty tables
            // and syms_of_coding's nil coding systems until then.
            charset_ordered_list: Value::Nil,
            charset_table: Vec::new(),
            sjis_coding_system: SymbolName::nil(),
            big5_coding_system: SymbolName::nil(),
            iso_charsets: Vec::new(),
            iso_2022_charset_list: Value::Nil,
            emacs_mule_charset_list: Value::Nil,
            charset_non_preferred_head: Value::Nil,
            // syms_of_coding: CALLN (Fmake_hash_table, QCtest, Qeq), filled
            // with the two C coding systems below, once the state is.
            coding_system_hash_table: crate::lisp::types::HashTableRef::new(
                crate::lisp::alloc::vectors::hash_tables::standard_descriptor(
                    crate::lisp::eval::RuntimeHashTest::Eq,
                ),
                0,
                0,
            ),
            ccl_program_table: crate::lisp::primitives::ccl::initial_program_table(),
            ccl_statics: Default::default(),
            coding_category_representatives: vec![None; coding::CODING_CATEGORY_COUNT],
            coding_category_priorities: (0..coding::CODING_CATEGORY_COUNT).collect(),
            safe_terminal_coding: Some(SymbolName::intern_str("us-ascii")),
            input_interrupt_mode: true,
            standard_category_table_id: None,
            standard_case_tables: None,
            gc_elapsed_total: 0.0,
            bc_stack: crate::lisp::bytecode::vm::BcStack::new(),
            bc_frames: Default::default(),
            bc_handlers: Default::default(),
            stack_roots: roots::StackRoots::default(),
            treesit_languages: Vec::new(),
            finalizers: crate::lisp::alloc::FinalizerList::default(),
            doomed_finalizers: crate::lisp::alloc::FinalizerList::default(),
            finalizers_run: 0,
            image_reconstruction_handoff: false,
            pdumper_loaded: None,
            sweeps_free_counts: FreeObjectCensus::default(),
            buffer_locals: HashMap::default(),
            loaded_bindings: LoadedBindings::default(),
            specpdl: Vec::new(),
            labeled_restrictions: Vec::new(),
            network_connect_counter: 0,
            current_load_file: None,
            load_source_provenance_remap: None,
            #[cfg(test)]
            ert_test_source_file: None,
            #[cfg(test)]
            current_ert_test_name: None,
            #[cfg(test)]
            test_results: Vec::new(),
            #[cfg(test)]
            last_selected_tests: Vec::new(),
            pending_termination: None,
            c_stack_overflow_exit: false,
            c_stack_safe_depth: continuations::c_stack_safe_depth(),
            command_loops_entered: 0,
            last_match_data: None,
            last_thing_searched: None,
            search_regs_num_regs: 0,
            saved_search_regs: SavedSearchRegs::default(),
            running_asynch_code: false,
            last_known_column: (0, 0, 0),
            buffer_before_last_command_or_undo: None,
            search_registers: None,
            message_capture_stack: Vec::new(),
            batch_standard_output_last_char: None,
            batch_stdout_need_newline: false,
            print_number_index: 0,
            print_globals: Default::default(),
            window_sequence_number: 0,
            lossage_size: 300,
            interactive_call_depth: 0,
            lface_id_to_name: Vec::new(),
            font_selection_order: [
                ":width".into(),
                ":height".into(),
                ":weight".into(),
                ":slant".into(),
            ],
            alternative_font_family_alist: Value::Nil,
            alternative_font_registry_alist: Value::Nil,
            tty_suppress_bold_inverse_default_colors: false,
            fontset_table: Value::Nil,
            fringe_bitmap_states,
            composition_states: Vec::new(),
            composition_index: CompositionIndex::default(),
            gstrings: GstringCache::default(),
            builtin_doc_offsets: HashMap::new(),
            syntax_code_objects,
            unicode_menu_case_table: Value::Nil,
            where_is_cache: Value::Nil,
            where_is_cache_keymaps: Value::T,
            menu: Default::default(),
            font_style_table: Value::Nil,
            standard_syntax_table_id,
            loads_in_progress: Value::Nil,
            require_nesting: Vec::new(),
            lambda_capture_overrides: Vec::new(),
            combined_after_change: None,
            interval_insert_hooks: [Value::Nil, Value::Nil],
            last_overlay_modification_hooks: Vec::new(),
            fundamental_mode_name: Value::Nil,
            process_alist: Value::Nil,
            process_update_tick: 0,
            pending_file_notifications: Vec::new(),
            file_notify_watches: HashMap::new(),
            #[cfg(target_os = "macos")]
            file_notify_kqueue: None,
            #[cfg(target_os = "linux")]
            file_notify_inotify: None,
            main_thread,
            current_thread: main_thread,
            last_thread_error: None,
            backtrace_frames: Backtrace::new(),
            frame_environments: Vec::new(),
            active_handlers: Vec::new(),
            handler_generation: 0,
            handler_search_memo: None,
        };
        let mut interp = Interpreter {
            state: Some(InterpreterStateOwner::new(state)),
        };
        // init_buffer_once's Vbuffer_alist entry for *scratch*, whose car
        // is the buffer's own name.
        let scratch_name = interp.current_buffer().name();
        interp.buffer_list.push((0, scratch_name));
        // casetab.c:init_casetab_once's Fput of `char-table-extra-slots':
        // the standard case table has three extra slots.  create_buffer
        // makes it for the first buffer it makes, the minibuffer below.
        interp.put_symbol_property("case-table", "char-table-extra-slots", Value::Integer(3));
        interp.register_state_as_root();
        interp.initialize_initial_frame_faces();
        // keyboard.c:init_kboard makes the first keyboard's maps, its
        // fields (kset_input_decode_map, kset_local_function_key_map); the
        // local function key map's parent is function-key-map, which
        // syms_of_keyboard makes in a process that dumps, and which a
        // load sets after the image is in (init_kboard_after_load).
        for name in ["input-decode-map", "local-function-key-map"] {
            let map = primitives::make_runtime_keymap(&mut interp, Value::Nil);
            let offset = crate::lisp::types::symbols::KEYBOARD_VARIABLES
                .iter()
                .position(|variable| *variable == name)
                .expect("a kboard field");
            interp.c_variables.current_kboard().set(offset, map);
        }
        // lisp.h's lispsym: every symbol interned before the syms_of_*
        // steps, the cached keys' among them, is builtin. An image refers
        // to such a symbol by name, which a process that loads it has made
        // by now (`for_image' makes what `new' makes up to here); it maps
        // the others where it holds them.
        crate::lisp::types::symbols::intern_all_keys();
        for symbol in interp.globals.names() {
            symbol.cell().mark_builtin();
        }
        // emacs.c:main's `if (!initialized)' blocks (1967-2019, 2033,
        // 2313-2530): what the init_*_once and syms_of_* functions make,
        // which a dumped Emacs takes from its dump, is made in the dumping
        // process alone, after the mark, so that an image maps it.
        if !image {
            Self::init_once_and_syms_of(&mut interp);
        }
        // The initial frame's windows, made after the syms_of_* steps as a
        // dumped Emacs makes them after its load (window.c's
        // init_window_once_for_pdumper): the current buffer in the root
        // window, the minibuffer made for the minibuffer window.
        let buffer_start = interp.current_buffer().begv();
        let selected_window_geometry = (
            interp.frame_width(),
            interp.frame_height().saturating_sub(1).max(1),
            0,
            0,
        );
        let selected_window_buffer = interp.current_buffer_id;
        let selected_window = primitives::make_leaf_window(
            &mut interp,
            selected_window_buffer,
            buffer_start,
            false,
            selected_window_geometry,
        );
        interp.set_selected_window(Some(selected_window));
        interp.set_root_window(Some(selected_window));
        interp.old_selected_window = Some(selected_window);
        selected_window.set_use_time(1);
        // frame.c:make_frame shows the current buffer in the root window
        // through set_window_buffer, and the minibuffer in the minibuffer
        // window.
        interp.stamp_buffer_display(interp.current_buffer_id);
        let minibuffer_buffer_id = primitives::get_minibuffer(&mut interp, 0);
        interp.stamp_buffer_display(minibuffer_buffer_id);
        let messages_name = interp
            .buffer_object(1)
            .map_or(Value::Nil, |buffer| buffer.borrow().name());
        interp.buffer_list.push((1, messages_name));
        let minibuffer_window_geometry = (
            interp.frame_width(),
            1,
            0,
            interp.frame_height().saturating_sub(1).max(1),
        );
        // make_frame: `mw->mini = 1'.
        let minibuffer_window = primitives::make_leaf_window(
            &mut interp,
            minibuffer_buffer_id,
            1,
            true,
            minibuffer_window_geometry,
        );
        // make_frame: `wset_next (rw, mini_window); wset_prev (mw,
        // root_window)'.
        selected_window.set_next_sibling(Some(minibuffer_window));
        minibuffer_window.set_prev_sibling(Some(selected_window));
        interp.set_minibuffer_window(Some(minibuffer_window));
        // init_window: `minibuf_window = f->minibuffer_window'.
        interp.set_minibuf_window(Some(minibuffer_window));
        // The two windows show their buffers from the start.
        interp.recount_buffer_windows();
        // editfns.c:init_editfns: emacs.c:main computes the user names
        // once in every process.
        interp.init_editfns();
        interp
    }

    /// The init_*_once and syms_of_* steps of a process that dumps
    /// (emacs.c 1967-2019's and 2313-2530's `if (!initialized)' blocks,
    /// and syms_of_comp at 2033): the variables and their values, the
    /// keymaps and char-tables made for them, the C charsets and coding
    /// systems, the standard tables, the symbols' properties and the
    /// watchers.  A dumped Emacs takes all of it from its dump.
    fn init_once_and_syms_of(interp: &mut Self) {
        // lread.c's defvar_* of every C variable, as the syms_of_* steps
        // define them: each symbol's redirect kind, its forward to its
        // variable (the evaluator's, the counters, the kboard's fields).
        interp.mark_forwarded_variables();
        // buffer.c's DEFVAR_PER_BUFFER: each variable's forward to its
        // field of the buffer (BUFFER_OBJFWD), made with the C variables'
        // other forwards.
        for variable in GNU_NATIVE_PER_BUFFER_VARIABLES {
            SymbolName::intern_str(variable.name)
                .cell()
                .mark_native_buffer_slot();
        }
        for (name, value) in startup_global_bindings() {
            interp.globals.insert(&SymbolName::intern_str(&name), value);
        }
        // charset.c's C-level definitions, in definition order: the
        // ordered list keeps non-supplementary charsets first (`emacs' and
        // `eight-bit' are supplementary), and `charset-list' holds
        // newest-first.
        interp.charset_ordered_list = Value::list(C_CHARSETS.map(|(_, id)| Value::Integer(id)));
        interp.sjis_coding_system = SymbolName::intern_str("sjis");
        interp.big5_coding_system = SymbolName::intern_str("big5");
        interp.iso_charsets = vec![(1, 94, 'B' as u32, SymbolName::intern_str("ascii"))];
        // syms_of_charset's define_charset_internal of ascii, whose final
        // byte is `B': nconc2 (Qnil, list1i (charset_ascii)).
        interp.iso_2022_charset_list = Value::list([Value::Integer(0)]);
        // ascii's emacs-mule id is 0.
        interp.emacs_mule_charset_list = Value::list([Value::Integer(0)]);
        // syms_of_charset's define_charset_internal calls: each charset's
        // attribute vector under its name in Vcharset_hash_table and its
        // struct charset at its id.
        let mut definitions = [
            c_charset_def(
                1,
                [0, 127, 0, 0, 0, 0, 0, 0],
                (0, 127),
                (Some(66), -1, Some(0)),
            ),
            c_charset_def(1, [0, 255, 0, 0, 0, 0, 0, 0], (0, 255), (None, -1, None)),
            c_charset_def(
                3,
                [0, 255, 0, 255, 0, 16, 0, 0],
                (0, 0x10_ffff),
                (None, 0, None),
            ),
            c_charset_def(
                3,
                [0, 255, 0, 255, 0, 63, 0, 0],
                (0, 0x3f_ff7f),
                (None, 0, None),
            ),
            c_charset_def(1, [128, 255, 0, 0, 0, 0, 0, 0], (128, 255), (None, 0, None)),
        ];
        // `emacs' and `eight-bit' are supplementary; eight-bit is neither
        // ASCII-compatible nor at offset 0.
        let [_, _, _, emacs, eight_bit] = &mut definitions;
        emacs.supplementary_p = true;
        eight_bit.supplementary_p = true;
        eight_bit.ascii_compatible_p = false;
        eight_bit.code_offset = Some(0x3f_ff80);
        for ((name, _), definition) in C_CHARSETS.iter().zip(&definitions) {
            use crate::lisp::primitives::coding::charset_table as table;
            let symbol = SymbolName::intern_str(name);
            let mut attributes = [Value::Nil; table::ATTR_MAX];
            attributes[table::ATTR_NAME] = Value::Symbol(symbol);
            attributes[table::ATTR_PLIST] = c_charset_plist(name, definition);
            interp.register_charset(symbol, definition, Value::vector(attributes));
        }
        // syms_of_coding's two Fdefine_coding_system_internal calls: each
        // name's spec under it in Vcoding_system_hash_table, in definition
        // order, and the category of each of the two defined names set up
        // for it (its coding id).
        for (name, spec) in builtin_coding_systems() {
            let id = interp.puthash_coding_system(name, spec);
            if name.is(cached_symbol!("no-conversion")) || name.is(cached_symbol!("undecided")) {
                interp.coding_category_representatives[spec.attrs().category()] = Some(id);
            }
        }
        for (purpose, extras) in [
            ("category-table", 2),
            ("char-code-property-table", 5),
            ("char-script-table", 1),
            ("glyphless-char-display", 1),
            ("translation-table", 2),
            ("fontset", 8),
            ("fontset-info", 1),
            ("syntax-table", 0),
            ("keymap", 0),
        ] {
            interp.put_symbol_property(purpose, "char-table-extra-slots", Value::Integer(extras));
        }
        // fontset.c:syms_of_fontset: Vfontset_table with the default
        // fontset at id 0.
        interp.fontset_table = crate::lisp::primitives::fontset::make_fontset_table(interp);
        // buffer.c:init_buffer_once, after init_syntax_once and
        // init_casetab_once: the first buffers' char-tables are the
        // standard ones (reset_buffer_local_variables).
        let first_buffers = std::iter::once(interp.current_buffer_id)
            .chain(interp.inactive_buffers.iter().map(|(id, _)| *id))
            .collect::<Vec<_>>();
        for id in first_buffers {
            interp.reset_buffer_char_tables(id);
        }

        for (name, plist) in builtin_symbol_properties() {
            interp
                .globals
                .set_plist(&SymbolName::intern_str(&name), plist);
        }
        // Startup globals are dumped `defvar'/DEFVAR value cells, hence
        // intrinsically special.  Fold declarations and values through one
        // registration path so a new startup global cannot require a shadow
        // entry in `special_variables'; this also removes duplicate names.
        let startup_globals = interp
            .globals
            .iter()
            .map(|(symbol, _)| symbol)
            .collect::<Vec<_>>();
        for name in INITIAL_SPECIAL_VARIABLES {
            interp.mark_special_variable(name);
        }
        for symbol in startup_globals {
            interp.mark_special_variable_symbol(&symbol);
        }
        interp.initialize_native_face_variables();
        // alloc.c:syms_of_alloc's Fadd_variable_watcher calls.
        for (variable, watcher) in ["gc-cons-threshold", "gc-cons-percentage"]
            .into_iter()
            .zip(&crate::lisp::native_comp::abi::C_VARIABLE_WATCHERS)
        {
            interp
                .add_variable_watcher(
                    &SymbolName::intern_str(variable),
                    Value::BuiltinFunc(crate::lisp::types::BuiltinRef::from_subr(watcher)),
                )
                .expect("a C variable takes a watcher");
        }
        // gnutls.c publishes both variables before preloading gnutls.el,
        // the version as the one the build was configured with.  A build
        // that found no GnuTLS keeps GNU's -1 until `gnutls-available-p'
        // loads the shared library and reads that library's version.
        interp.define_special_variable(
            "libgnutls-version",
            Value::Integer(
                option_env!("EMAXX_GNUTLS_VERSION")
                    .and_then(|version| version.parse().ok())
                    .unwrap_or(-1),
            ),
        );
        interp.define_special_variable("gnutls-log-level", Value::Integer(0));
        // alloc.c exposes the allocator's emergency state before jit-lock.el
        // and every fontification client.  JIT lock only reads this native
        // cell; its policy remains in the upstream Lisp owner.
        interp.define_special_variable("memory-full", Value::Nil);
        interp.define_special_variable(
            "memory-signal-data",
            Value::list([
                Value::symbol("error"),
                Value::String(
                    "Memory exhausted--use M-x save-some-buffers then exit and restart Emacs"
                        .into(),
                ),
            ]),
        );
        // data.c exposes the symbol-position comparison switch as a native
        // DEFVAR_BOOL.  It is globally bound to nil and intrinsically
        // special before bytecomp.el loads; the compiler dynamically binds
        // it around `eq', whose C contract then treats positioned symbols as
        // their bare symbols.
        interp.define_special_variable("symbols-with-pos-enabled", Value::Nil);
        // fns.c's compile-time plist shadow: bytecomp's top-level
        // `function-put'/`define-symbol-prop' handler pushes entries here and
        // `get' consults it before the symbol's own plist.
        interp.define_special_variable("overriding-plist-environment", Value::Nil);
        // The remaining minibuf.c DEFVARs.  `minibuffer-setup-hook' and
        // `minibuffer-exit-hook' matter beyond their values: without the C
        // declaration a `let' on them under lexical binding is lexical, so
        // minibuffer.el's own `minibuffer-with-setup-hook' machinery (which
        // installs the completion session with `setq-local') silently never
        // runs.
        interp.define_special_variable("minibuffer-setup-hook", Value::Nil);
        interp.define_special_variable("minibuffer-exit-hook", Value::Nil);
        interp.define_special_variable("minibuffer-follows-selected-frame", Value::T);
        interp.define_special_variable("read-buffer-completion-ignore-case", Value::Nil);
        interp.define_special_variable("read-hide-char", Value::Nil);
        // emacs.c's session-mode flag: nil in the dumped default; batch
        // startup flips it to t.
        interp.define_special_variable("noninteractive", Value::Nil);
        // xdisp.c's trailing-whitespace highlight switch, read by dumped
        // simple.el commands like `kill-line'.
        interp.define_special_variable("show-trailing-whitespace", Value::Nil);
        // indent.c:2486 DEFVAR_BOOL, initialised to 1.  This must be a real
        // binding, not a `builtin_var_value' fallback: simple.el's
        // `define-minor-mode indent-tabs-mode' supplies no :init-value, so its
        // defcustom keeps whatever the variable already holds — and a fallback
        // that `defvar' cannot see is indistinguishable from unbound, which
        // let preloaded Lisp overwrite GNU's C default with nil.
        interp.define_special_variable("indent-tabs-mode", Value::T);

        // Install every C-owned DEFVAR as a real binding (finding 37 made
        // general; the list is verified against the pinned checkout's
        // DEFVAR_* declarations).  `defvar'/`defcustom' in preloaded Lisp
        // then see these bound, exactly as they see GNU's C state.

        // Second DEFVAR completeness tranche (finding 69): the remaining
        // oracle-bound C DEFVARs.  These construction values belong to the
        // corresponding syms_of_* initializers.  Later C init_* phases and
        // unchanged GNU Lisp loadup own their subsequent mutations; folding
        // an observed dumped value into this layer skips behavior.
        let frame_title_format = Value::list([
            Value::symbol("multiple-frames"),
            Value::string("%b"),
            Value::list([
                Value::string(""),
                Value::string("%b - GNU Emacs at "),
                Value::symbol("system-name"),
            ]),
        ]);
        for (name, value) in [
            ("after-delete-frame-functions", Value::Nil),
            ("alternate-fontname-alist", Value::Nil),
            ("attempt-orderly-shutdown-on-fatal-signal", Value::T),
            ("attempt-stack-overflow-recovery", Value::T),
            ("auto-composition-mode", Value::T),
            ("auto-save-include-big-deletions", Value::Nil),
            ("auto-save-list-file-name", Value::Nil),
            ("backtrace-on-redisplay-error", Value::Nil),
            ("bidi-inhibit-bpa", Value::Nil),
            ("binary-as-unsigned", Value::Nil),
            ("buffer-access-fontified-property", Value::Nil),
            ("buffer-access-fontify-functions", Value::Nil),
            ("buffer-list-update-hook", Value::Nil),
            ("cannot-suspend", Value::Nil),
            ("change-major-mode-hook", Value::Nil),
            ("clone-indirect-buffer-hook", Value::Nil),
            ("coding-system-require-warning", Value::Nil),
            ("command-debug-status", Value::Nil),
            ("command-history", Value::Nil),
            ("comment-end-can-be-escaped", Value::Nil),
            ("comment-use-syntax-ppss", Value::T),
            // The live Rust comp.c replacement initializes its ABI hash,
            // native version directory, and runtime tables after the base
            // startup values below.  Never seed another executable's own
            // build identity here (2026-08-23 audit finding 77).
            ("comp-ctxt", Value::Nil),
            ("comp-file-preloaded-p", Value::Nil),
            ("comp-sanitizer-active", Value::Nil),
            (
                "compose-chars-after-function",
                Value::symbol("compose-chars-after"),
            ),
            // The *-consed counters are alloc.c's own words, forwarded by
            // `mark_forwarded_variables', not values stored here.
            ("current-key-remap-sequence", Value::Nil),
            ("current-time-list", Value::T),
            ("cursor-in-echo-area", Value::Nil),
            ("debug-on-message", Value::Nil),
            // frame.c: a window-system build without a GTK toolkit, as the
            // contracted oracle is, puts the scroll bars on the left.
            ("default-frame-scroll-bars", Value::symbol("left")),
            ("default-minibuffer-frame", Value::Nil),
            ("default-text-properties", Value::Nil),
            ("delayed-warnings-list", Value::Nil),
            ("delete-frame-functions", Value::Nil),
            ("describe-bindings-check-shadowing-in-ranges", Value::Nil),
            ("disable-ascii-optimization", Value::Nil),
            ("disable-inhibit-text-conversion", Value::Nil),
            ("disable-point-adjustment", Value::Nil),
            ("display-line-numbers-offset", Value::Integer(0)),
            ("display-monitors-changed-functions", Value::Nil),
            ("display-pixels-per-inch", Value::float(72.0)),
            ("dynamic-library-alist", Value::Nil),
            (
                "emacs-copyright",
                Value::String(primitives::EMACS_COPYRIGHT.into()),
            ),
            ("emulation-mode-map-alists", Value::Nil),
            ("enable-disabled-menus-and-buttons", Value::Nil),
            ("extra-keyboard-modifiers", Value::Integer(0)),
            ("float-output-format", Value::Nil),
            // font.c:5965; init_font later applies EMACS_FONT_LOG policy.
            ("font-log", Value::Nil),
            ("fontification-functions", Value::Nil),
            ("frame-alpha-lower-limit", Value::Integer(20)),
            ("frame-size-history", Value::Nil),
            ("frame-title-format", frame_title_format),
            ("global-disable-point-adjustment", Value::Nil),
            ("global-mode-string", Value::Nil),
            ("glyph-table", Value::Nil),
            // xdisp.c assigns the very same Lisp object to both variables.
            ("icon-title-format", frame_title_format),
            ("iconify-child-frame", Value::symbol("iconify-top-level")),
            ("inhibit--record-char", Value::Nil),
            ("inhibit-bidi-mirroring", Value::Nil),
            ("inhibit-compacting-font-caches", Value::Nil),
            ("inhibit-debugger", Value::Nil),
            ("inhibit-eval-during-redisplay", Value::Nil),
            ("inhibit-free-realized-faces", Value::Nil),
            ("inhibit-menubar-update", Value::Nil),
            ("inhibit-mouse-event-check", Value::Nil),
            ("input-method-previous-message", Value::Nil),
            ("input-pending-p-filter-events", Value::T),
            ("integer-width", Value::Integer(65536)),
            (
                "internal--top-level-message",
                Value::String("Back to top level".into()),
            ),
            // eval.c initializes this to nil.  Unchanged GNU loadup.el sets
            // it to `cconv-make-interpreted-closure' only after loading the
            // compiled cconv and macroexp libraries.
            ("internal-make-interpreted-closure-function", Value::Nil),
            ("internal-when-entered-debugger", Value::Integer(-1)),
            ("large-hscroll-threshold", Value::Integer(10000)),
            ("last-command-event", Value::Nil),
            ("line-prefix", Value::Nil),
            ("lisp-eval-depth-reserve", Value::Integer(200)),
            (
                "long-line-optimizations-bol-search-limit",
                Value::Integer(128),
            ),
            (
                "long-line-optimizations-region-size",
                Value::Integer(500000),
            ),
            ("long-line-threshold", Value::Integer(50000)),
            ("make-window-start-visible", Value::Nil),
            ("max-redisplay-ticks", Value::Integer(0)),
            ("menu-prompt-more-char", Value::Integer(32)),
            ("menu-updating-frame", Value::Nil),
            ("message-truncate-lines", Value::Nil),
            ("messages-buffer-name", Value::String("*Messages*".into())),
            ("mouse-fine-grained-tracking", Value::Nil),
            ("mouse-leave-buffer-hook", Value::Nil),
            ("mouse-position-function", Value::Nil),
            ("move-frame-functions", Value::Nil),
            ("multiple-frames", Value::Nil),
            ("mwheel-coalesce-scroll-events", Value::T),
            // comp.c leaves the zero-initialized Lisp_Object nil.  GNU's
            // unchanged loadup.el enables this immediately before pdump.
            ("native-comp-enable-subr-trampolines", Value::Nil),
            ("native-comp-jit-compilation", Value::T),
            ("nobreak-char-ascii-display", Value::Nil),
            ("nobreak-char-display", Value::T),
            // editfns.c:140 fills this from `uname'.  It was transcribed as
            // this host's own `uname -r' output (audit finding 101), which is
            // copied build identity rather than a computed value.
            (
                "operating-system-release",
                crate::lisp::primitives::uname_field(crate::lisp::primitives::UnameField::Release)
                    .map(|release| Value::String(release.into()))
                    .unwrap_or(Value::Nil),
            ),
            ("overriding-local-map-menu-flag", Value::Nil),
            // pdumper.c documents `pdumper-fingerprint' as "unique to each
            // build of Emacs"; the value is computed lazily from THIS
            // executable in builtin_var_value, never copied from the
            // oracle's binary (2026-08-23 audit finding 77).
            ("post-command-hook", Value::Nil),
            ("post-gc-hook", Value::Nil),
            ("post-select-region-hook", Value::Nil),
            ("pre-command-hook", Value::Nil),
            ("print-escape-control-characters", Value::Nil),
            ("print-escape-multibyte", Value::Nil),
            ("print-escape-newlines", Value::Nil),
            ("print-escape-nonascii", Value::Nil),
            ("print-number-table", Value::Nil),
            ("print-unreadable-function", Value::Nil),
            ("profiler-log-size", Value::Integer(10000)),
            ("profiler-max-stack-depth", Value::Integer(16)),
            ("pure-bytes-used", Value::Integer(32)),
            ("query-all-font-backends", Value::Nil),
            ("redisplay-adhoc-scroll-in-resize-mini-windows", Value::T),
            ("redisplay-dont-pause", Value::T),
            ("redisplay-skip-fontification-on-input", Value::Nil),
            ("redisplay-skip-initial-frame", Value::T),
            (
                "report-emacs-bug-address",
                Value::String("bug-gnu-emacs@gnu.org".into()),
            ),
            ("resume-tty-functions", Value::Nil),
            ("scroll-bar-adjust-thumb-portion", Value::T),
            ("shared-game-score-directory", Value::Nil),
            ("show-help-function", Value::Nil),
            ("suspend-tty-functions", Value::Nil),
            ("system-key-alist", Value::Nil),
            ("tab-bar--dragging-in-progress", Value::Nil),
            ("tab-bar-separator-image-expression", Value::Nil),
            ("throw-on-input", Value::Nil),
            ("tool-bar-separator-image-expression", Value::Nil),
            ("treesit-thing-settings", Value::Nil),
            ("tty-erase-char", Value::Nil),
            ("tty-menu-calls-mouse-position-function", Value::Nil),
            ("undo-inhibit-record-point", Value::Nil),
            ("unread-input-method-events", Value::Nil),
            ("unread-post-input-method-events", Value::Nil),
            ("use-default-font-for-symbols", Value::T),
            ("where-is-preferred-modifier", Value::Nil),
            ("wrap-prefix", Value::Nil),
            ("write-region-annotate-functions", Value::Nil),
            ("write-region-annotations-so-far", Value::Nil),
            ("write-region-inhibit-fsync", Value::T),
            ("write-region-post-annotation-function", Value::Nil),
            ("x-max-tooltip-size", Value::Nil),
            ("x-pre-popup-menu-hook", Value::Nil),
            ("x-resource-class", Value::String("Emacs".into())),
            ("x-resource-name", Value::Nil),
            ("x-show-tooltip-timeout", Value::Integer(5)),
            ("x-stretch-cursor", Value::Nil),
            // xterm.c: the toolkit's name under USE_TOOLKIT_SCROLL_BARS,
            // else nil, which the Linux oracle (built without an X
            // toolkit) has and scroll-bar.el reads to choose the
            // scroll-bar bindings it puts in the global map; nsterm.m
            // sets t.
            (
                "x-toolkit-scroll-bars",
                if cfg!(target_os = "macos") {
                    Value::T
                } else {
                    Value::Nil
                },
            ),
            ("xft-ignore-color-fonts", Value::T),
        ] {
            interp.define_special_variable(name, value);
        }

        // Portable list-valued DEFVARs from the same completeness sweep.
        // The live native-comp backend initializes its comp-*-h tables and
        // comp-subr-list separately.
        for (name, value) in [
            (
                // coding.c syms_of_coding: the categories in enum order;
                // `set-coding-system-priority' reorders the list.
                "coding-category-list",
                Value::list(
                    coding::CODING_CATEGORY_NAMES
                        .iter()
                        .map(|name| Value::symbol(name)),
                ),
            ),
            (
                "selection-inhibit-update-commands",
                Value::list([
                    Value::symbol("handle-switch-frame"),
                    Value::symbol("handle-select-window"),
                ]),
            ),
            (
                "while-no-input-ignore-events",
                Value::list([
                    Value::symbol("thread-event"),
                    Value::symbol("file-notify"),
                    Value::symbol("select-window"),
                    Value::Symbol(cached_symbol!("help-echo").symbol()),
                    Value::symbol("move-frame"),
                    Value::symbol("iconify-frame"),
                    Value::symbol("make-frame-visible"),
                    Value::symbol("focus-in"),
                    Value::symbol("focus-out"),
                    Value::symbol("config-changed-event"),
                    Value::symbol("selection-request"),
                ]),
            ),
            (
                "fontset-alias-alist",
                Value::list([Value::cons(
                    Value::String("-*-*-*-*-*-*-*-*-*-*-*-*-fontset-default".into()),
                    Value::String("fontset-default".into()),
                )]),
            ),
        ] {
            interp.define_special_variable(name, value);
        }
        // frame.c exposes the initial stdout frame itself, not a copied
        // description or a nil placeholder.
        interp.define_special_variable("terminal-frame", Value::Frame(interp.selected_frame()));
        // xdisp.c creates both diagnostic counters as ordinary default-test
        // hash tables.  They are live Lisp objects and therefore participate
        // in the same GC graph as every other C-owned table.
        for name in [
            "redisplay--all-windows-cause",
            "redisplay--mode-lines-cause",
        ] {
            let table = crate::lisp::json::make_hash_table(interp, "eql", Vec::new());
            interp.define_special_variable(name, table);
        }
        // coding.c syms_of_coding: every `coding-category-XXX' symbol starts
        // out set to `no-conversion'; `set-coding-system-priority' is what
        // assigns the prioritized coding systems.
        for name in coding::CODING_CATEGORY_NAMES {
            interp.set_symbol_value_cell(name, Value::symbol("no-conversion"));
        }
        // The history lists and hook the other syms_of_* functions Fset.
        for name in GNU_C_FSET_VARIABLES {
            interp.set_global_binding(name, Value::Nil);
        }
        // Its two Fdefine_coding_system_internal calls, for `no-conversion'
        // and then `undecided' with its eol subsidiaries, record their names.
        for name in [
            "no-conversion",
            "undecided-unix",
            "undecided-dos",
            "undecided-mac",
            "undecided",
        ] {
            interp.record_coding_system_name(SymbolName::intern_str(name));
        }

        for name in crate::lisp::eval::bindings::C_OWNED_DEFVAR_NAMES {
            if let Some(value) = interp.builtin_var_value(name) {
                interp.define_special_variable(name, value);
            }
        }
        // minibuf.c's history controls, read by subr.el's `add-to-history'.
        interp.define_special_variable("history-length", Value::Integer(100));
        interp.define_special_variable("history-delete-duplicates", Value::Nil);
        interp.define_special_variable("history-add-new-input", Value::T);
        for variable in GNU_XDISP_GLOBAL_VARIABLES {
            interp.define_special_variable(variable.name, variable.default.value());
        }
        // coding.c's end-of-line mnemonics.  startup.el later replaces the
        // non-native platform labels; keep that Lisp-owned transition out of
        // the C construction layer.
        interp.define_special_variable("eol-mnemonic-unix", Value::String(":".into()));
        interp.define_special_variable("eol-mnemonic-dos", Value::String("\\".into()));
        interp.define_special_variable("eol-mnemonic-mac", Value::String("/".into()));
        interp.define_special_variable("eol-mnemonic-undecided", Value::String(":".into()));
        // fringe.c starts `fringe-bitmaps' empty; fringe.el pushes the
        // standard bitmaps' names and gives each its `fringe' number.
        interp.define_special_variable("fringe-bitmaps", Value::Nil);
        for name in GNU_LREAD_SPECIAL_VARIABLES {
            interp.mark_special_variable(name);
        }
        for name in GNU_EMACS_LOCALE_SPECIAL_VARIABLES {
            interp.define_special_variable(name, Value::Nil);
        }
        for name in GNU_TREESIT_SPECIAL_VARIABLES {
            interp.define_special_variable(name, Value::Nil);
        }
        for (name, value) in gnu_image_special_variables() {
            interp.define_special_variable(name, value);
        }
        for name in GNU_CHANGE_HOOK_SPECIAL_VARIABLES {
            interp.define_special_variable(name, Value::Nil);
        }
        for variable in GNU_NATIVE_PER_BUFFER_VARIABLES {
            if variable.always_local {
                interp.mark_always_buffer_local_special(variable.name);
            } else {
                interp.mark_per_buffer_special(variable.name);
            }
            if variable.permanent {
                interp.put_symbol_property(variable.name, "permanent-local", Value::T);
            }
        }
        // buffer.c init_buffer_once makes the first buffer with its slots,
        // init_buffer gives it the working directory.
        interp.fundamental_mode_name = Value::string("Fundamental");
        interp.reset_always_local_slots(0, Value::String(primitives::default_directory().into()));
        // fns.c's DEFVAR_LISP `features', holding what the C code provides
        // (Fmake_var_non_special unmarks it with the others below).
        let features = interp.features_value();
        interp.define_special_variable("features", features);
        for feature in STARTUP_FEATURES {
            if let Some(subfeatures) = feature.subfeatures {
                interp.put_symbol_property(feature.name, "subfeatures", subfeatures());
            }
        }
        // GNU's C creates no global-map/esc-map/ctl-x-map/menu variables:
        // subr.el and its preloaded successors own every one of them
        // (keymap.c staticpros only `current_global_map').  Pre-seeding
        // native maps here made subr.el's `defvar' keep the incomplete
        // native objects, silently dropping dumped bindings like
        // `C-x b' -> `switch-to-buffer' from the reconstructed image.
        // keymap.c's own DEFVAR_LISP map is the one exception.
        let minibuffer_local_map = primitives::make_runtime_keymap(interp, Value::Nil);
        interp.define_special_variable("minibuffer-local-map", minibuffer_local_map);
        // keyboard.c creates these identity-bearing translation/event maps
        // before bindings.el is dumped.  Keep the native map family together
        // so loading the owning Lisp bindings never depends on ad-hoc nil
        // placeholders.
        for name in [
            "special-event-map",
            "function-key-map",
            "key-translation-map",
        ] {
            let keymap = primitives::make_runtime_keymap(interp, Value::Nil);
            interp.define_special_variable(name, keymap);
        }
        // init_kboard's Fset_keymap_parent (keyboard.c 12600): the first
        // keyboard's local-function-key-map inherits function-key-map,
        // which syms_of_keyboard makes (13637).
        let function_key_map = interp
            .symbol_value_key(cached_symbol!("function-key-map"))
            .expect("initial function-key-map");
        let local_function_key_map = interp
            .symbol_value_key(cached_symbol!("local-function-key-map"))
            .expect("the first keyboard's local-function-key-map");
        primitives::set_keymap_parent(
            interp,
            local_function_key_map,
            function_key_map,
            &mut crate::lisp::types::Env::new(),
        )
        .expect("fresh local-function-key-map parent");
        // keyboard.c keys_of_keyboard's initial_define_lispy_key entries, in
        // its order: no D-Bus (HAVE_DBUS) or w32 events, threads and inotify
        // file notification as in this build, and no `select-window' (GNU
        // keeps that one commented out).
        if let Some(special_event_map) =
            interp.symbol_value_key(cached_symbol!("special-event-map"))
        {
            for (event, command) in [
                ("delete-frame", "handle-delete-frame"),
                ("ns-put-working-text", "ns-put-working-text"),
                ("ns-unput-working-text", "ns-unput-working-text"),
                ("iconify-frame", "ignore"),
                ("make-frame-visible", "ignore"),
                ("save-session", "handle-save-session"),
                ("thread-event", "thread-handle-event"),
                ("file-notify", "file-notify-handle-event"),
                ("config-changed-event", "ignore"),
                ("focus-in", "handle-focus-in"),
                ("focus-out", "handle-focus-out"),
                ("move-frame", "handle-move-frame"),
            ] {
                // initial_define_lispy_key: store_in_keymap of the event.
                let _ = primitives::store_in_keymap(
                    interp,
                    special_event_map,
                    Value::symbol(event),
                    Value::symbol(command),
                    false,
                    &crate::lisp::types::Env::new(),
                );
            }
        }
        // keymap.c: DEFVAR_LISP's nil.  subr.el and simple.el's
        // `define-minor-mode' forms fill this and `minor-mode-list'.
        interp.set_global_binding_key(cached_symbol!("minor-mode-map-alist"), Value::Nil);
        interp.define_per_buffer_special("font-lock-mode", Value::Nil);
        interp.define_per_buffer_special("font-lock-fontified", Value::Nil);
        // buffer_defaults' slots (every buffer has its own; see
        // `reset_always_local_slots').
        interp.set_global_binding_key(
            cached_symbol!("major-mode"),
            Value::Symbol("fundamental-mode".into()),
        );
        interp.set_global_binding_key(cached_symbol!("mode-name"), Value::Nil);
        // buffer.c:4794 seeds the C default as the string "%-", with the
        // comment "real setup is done in bindings.el"; that preloaded file
        // installs the real spec and its `standard-value'.  Transcribing
        // bindings.el here made the bare host claim a dumped image it does
        // not have.
        interp.define_per_buffer_special("mode-line-format", Value::String("%-".into()));
        for name in ["header-line-format", "tab-line-format"] {
            interp.define_per_buffer_special(name, Value::Nil);
        }
        // bindings.el owns `mode-line-buffer-identification' via defvar-local,
        // and its value carries text properties from
        // `propertized-buffer-identification'.  Pre-seeding a plain ("%12b")
        // here made that defvar keep the native value, exactly as the
        // pre-seeded keymaps did.
        let glyphless_char_display =
            interp.make_char_table(Some("glyphless-char-display".into()), Value::Nil);
        interp.set_global_binding_key(
            cached_symbol!("glyphless-char-display"),
            glyphless_char_display,
        );
        let char_script_table =
            interp.make_char_table(Some("char-script-table".into()), Value::Nil);
        interp.define_special_variable("char-script-table", char_script_table);
        let auto_fill_chars = interp.make_char_table(Some("auto-fill-chars".into()), Value::Nil);
        if let Kind::CharTable(table_id) = auto_fill_chars.kind() {
            interp
                .char_table_set(table_id, ' ' as u32, Value::T)
                .expect("initialize auto-fill-chars space entry");
            interp
                .char_table_set(table_id, '\n' as u32, Value::T)
                .expect("initialize auto-fill-chars newline entry");
            interp.define_special_variable("auto-fill-chars", Value::CharTable(table_id));
        }
        let char_width_table = interp.make_char_table(None, Value::Integer(1));
        if let Kind::CharTable(table_id) = char_width_table.kind() {
            interp
                .char_table_set_range(table_id, 0x80, 0x9f, Value::Integer(4))
                .expect("initialize C1 character widths");
            // character.c also gives raw-byte characters
            // (MAX_5_BYTE_CHAR + 1 .. MAX_CHAR) width 4.
            interp
                .char_table_set_range(table_id, 0x3f_ff80, 0x3f_ffff, Value::Integer(4))
                .expect("initialize raw-byte character widths");
            interp.define_special_variable("char-width-table", Value::CharTable(table_id));
        }
        let ambiguous_width_chars = interp.make_char_table(None, Value::Nil);
        interp.define_special_variable("ambiguous-width-chars", ambiguous_width_chars);
        let printable_chars = interp.make_char_table(None, Value::Nil);
        if let Kind::CharTable(table_id) = printable_chars.kind() {
            interp
                .char_table_set_range(table_id, 32, 126, Value::T)
                .expect("initialize ASCII printable characters");
            // character.c: 160 up to MAX_5_BYTE_CHAR; raw bytes are not
            // printable.
            interp
                .char_table_set_range(table_id, 160, 0x3f_ff7f, Value::T)
                .expect("initialize multibyte printable characters");
            interp.define_special_variable("printable-chars", Value::CharTable(table_id));
        }
        interp.define_special_variable("script-representative-chars", Value::Nil);
        interp.define_special_variable("unicode-category-table", Value::Nil);
        interp.define_special_variable("auto-composition-function", Value::Nil);
        let composition_function_table = interp.make_char_table(None, Value::Nil);
        interp.define_special_variable("composition-function-table", composition_function_table);
        interp.define_special_variable("auto-composition-emoji-eligible-codepoints", Value::Nil);
        // GNU defines this C variable as both special and automatically
        // buffer-local.  A dynamic binding therefore belongs to the buffer
        // where it was made and must not make a newly selected buffer read-only.
        interp.define_always_buffer_local_special("buffer-read-only", Value::Nil);
        interp.define_special_variable("dump-mode", Value::Nil);
        // charset.c:init_charset: the character map files' directory.
        let charset_map_path = interp
            .charset_map_path()
            .expect("charset.c:init_charset's charset-map-path");
        interp.define_special_variable("charset-map-path", charset_map_path);
        interp.define_special_variable("inhibit-load-charset-map", Value::Nil);
        interp.define_special_variable("current-iso639-language", Value::Nil);
        // charset.c's Vcharset_list, the C charsets newest first.
        interp.define_special_variable(
            "charset-list",
            Value::list(
                ["eight-bit", "emacs", "unicode", "iso-8859-1", "ascii"]
                    .into_iter()
                    .map(Value::symbol),
            ),
        );
        for (name, value) in [
            ("delete-auto-save-files", Value::T),
            ("kill-buffer-delete-auto-save-files", Value::Nil),
        ] {
            interp.define_special_variable(name, value);
        }
        // No `lisp-indent-function' properties are seeded here.  GNU's C never
        // sets that property (zero occurrences in src/*.c); every one comes from
        // `(declare (indent N))' processed by byte-run.el, `lisp-mode.el''s
        // `put' forms, or loaddefs.el's `function-put' forms as those files
        // load.  Seeding them made the bare host claim a dumped image it does
        // not have.
        // Defaults not synthesized by `builtin_var_value'; locality and
        // permanence come exclusively from GNU_NATIVE_PER_BUFFER_VARIABLES.
        for name in ["buffer-auto-save-file-name", "selective-display"] {
            interp.set_global_binding(name, Value::Nil);
        }
        // emacs.c defines this host flag with DEFVAR_BOOL.  Batch tests may
        // dynamically bind it around separately defined interactive code
        // (Viper does); lexical isolation must not hide that binding.
        interp.mark_special_variable("noninteractive");
        interp.mark_special_variable("delete-terminal-functions");
        // dispnew.c publishes this DEFVAR_INT before isearch.el is dumped.
        // Batch terminals have no output baud rate, represented by zero.
        interp.define_special_variable("baud-rate", Value::Integer(0));
        // keyboard.c installs `list' as the pass-through input method before
        // dumped Lisp loads.  Isearch saves and buffer-locally suppresses it.
        interp.define_special_variable("input-method-function", Value::Symbol("list".into()));
        // GNU 30.2 lread.c defines the global cell and then calls
        // `make-variable-buffer-local': fresh buffers inherit nil and only
        // acquire a local binding when a file cookie or explicit assignment
        // sets one.  Treating it as an always-local buffer slot makes
        // `local-variable-p' lie and suppresses bytecomp's missing-cookie
        // warning.
        interp.define_special_variable("lexical-binding", Value::Nil);
        // GNU preloads files.el, where this defcustom is globally bound.
        // abbrev.el consumes it without requiring files.el itself.
        interp.define_special_variable("save-abbrevs", Value::T);
        // callproc.c defines both as DEFVAR_LISP variables before dumped
        // Lisp is loaded.  Keep their host-computed defaults in bindings.rs,
        // but record the special declaration here so lexical callers can
        // dynamically override the shell used by separately defined code.
        interp.mark_special_variable("shell-file-name");
        interp.mark_special_variable("shell-command-switch");
        interp.mark_special_variable("exec-path");
        // doc.c defines this as a native Lisp variable.  Help's quoting
        // policy calls the C accessor from separately defined Lisp, so a
        // lexical caller's `let' must establish a dynamic binding.
        interp.mark_special_variable("text-quoting-style");
        // doc.c:733 defines this alongside it as a DEFVAR_BOOL, so a `let'
        // on it must establish a dynamic binding too.  GNU's own Lisp only
        // ever `setq's it (startup.el:1466 forces it to t in a non-batch
        // session, where the grave fallback then comes from the
        // standard-display-table branch instead).
        //
        // This must be a REAL binding rather than a `builtin_var_value'
        // fallback: `default-boundp' answers from the globals map, and GNU
        // reports t for it.  The VALUE is still computed, never asserted --
        // emacs.c:1665 sets it from `using_utf8 ()' at startup, and the
        // OnceLock behind `locale_uses_utf8' gives the same once-per-process
        // semantics.
        interp.define_special_variable(
            "internal--text-quoting-flag",
            if crate::lisp::primitives::values::locale_uses_utf8() {
                Value::T
            } else {
                Value::Nil
            },
        );
        // fns.c initializes this true.  subr.el consumes the C-owned policy
        // but does not replace its value during loadup.
        interp.define_special_variable("use-dialog-box", Value::T);
        interp.define_special_variable("use-short-answers", Value::Nil);
        // fileio.c exposes this as a dynamically scoped DEFVAR_LISP.  Temp
        // helpers are defined separately and must observe callers' let-bindings.
        interp.mark_special_variable("temporary-file-directory");
        // editfns.c defines this before paragraphs.el is dumped.  Paragraph
        // and line motion bind it around calls into separately defined
        // functions, so a lexical binding here would silently leave field
        // constraints enabled (most visibly at non-sticky shell prompts).
        interp.define_special_variable("inhibit-field-text-motion", Value::Nil);
        // GNU print.c installs these primitive DEFVARs before Lisp startup.
        // Keep the declaration and default together: printer helpers such as
        // cl-print dynamically bind the limits in one function and expect the
        // primitive printer called through another function to observe them.
        for (name, value) in [
            ("standard-output", Value::T),
            ("print-circle", Value::Nil),
            ("print-continuous-numbering", Value::Nil),
            ("print-gensym", Value::Nil),
            ("print-integers-as-characters", Value::Nil),
            // GNU print.c owns this DEFVAR_BOOL.  The byte compiler binds it
            // while source-position symbols are enabled so diagnostics and
            // generated output contain ordinary symbol names.
            ("print-symbols-bare", Value::Nil),
            (
                "print-charset-text-property",
                Value::Symbol("default".into()),
            ),
            ("print-length", Value::Nil),
            ("print-level", Value::Nil),
            ("print-quoted", Value::T),
        ] {
            interp.define_special_variable(name, value);
        }
        interp.define_special_variable("char-property-alias-alist", Value::Nil);
        // syntax.c exposes both scanner switches as primitive DEFVAR_BOOLs.
        // They must be special so a caller's lexical `let' remains visible
        // through separately defined Lisp helpers such as `syntax-after'.
        for name in ["parse-sexp-ignore-comments", "parse-sexp-lookup-properties"] {
            interp.define_special_variable(name, Value::Nil);
        }
        // syntax.c owns this function table as a native DEFVAR_LISP.  Word
        // modes install buffer-local tables, then dynamically bind an empty
        // table while their boundary callback calls ordinary word motion to
        // avoid reentrancy.  Keep the value and special declaration atomic.
        let word_boundary_table = interp.make_char_table(None, Value::Nil);
        interp.define_special_variable("find-word-boundary-function-table", word_boundary_table);
        // syntax.c also owns this scanner policy switch.  Its default is t,
        // and Lisp navigation/indentation code dynamically binds it while
        // calling separately defined helpers.
        interp.define_special_variable("open-paren-in-column-0-is-defun-start", Value::T);
        // textprop.c supplies syntax-table and display, composite.c conses
        // composition on, and fill.el adds fill-space as loadup loads it.
        // `insert-and-inherit' consults this process-wide special when
        // deciding which adjacent properties may propagate onto newly
        // inserted text.
        interp.define_special_variable(
            "text-property-default-nonsticky",
            Value::list([
                Value::cons(Value::Symbol("composition".into()), Value::T),
                Value::cons(
                    Value::Symbol(cached_symbol!("syntax-table").symbol()),
                    Value::T,
                ),
                Value::cons(Value::Symbol("display".into()), Value::T),
            ]),
        );
        // buffer.c syms_of_buffer: `Fput (Qkill_buffer_hook,
        // Qpermanent_local, Qt)' -- a buffer-local kill hook survives major
        // mode changes (erc-d's canned-dialog buffers register their
        // cleanup before switching to lisp-data-mode).
        interp.put_symbol_property("kill-buffer-hook", "permanent-local", Value::T);
        // json.c syms_of_json: json-serialize and json-parse-string are
        // pure and side-effect-free, so the byte compiler may fold them.
        for name in ["json-serialize", "json-parse-string"] {
            interp.put_symbol_property(name, "pure", Value::T);
            interp.put_symbol_property(name, "side-effect-free", Value::T);
        }
        // files.el's `defvar-local' hooks.  `write-file-functions',
        // `buffer-offer-save' and `backup-inhibited' are its own, with their
        // `permanent-local' put after their documentation.
        interp.define_per_buffer_special("local-write-file-hooks", Value::Nil);
        interp.put_symbol_property("local-write-file-hooks", "permanent-local", Value::T);
        interp.define_per_buffer_special("write-contents-functions", Value::Nil);
        interp.define_per_buffer_special("buffer-save-without-query", Value::Nil);
        for (name, value) in [
            ("save-some-buffers-default-predicate", Value::Nil),
            ("save-some-buffers-functions", Value::Nil),
            ("kill-emacs-query-functions", Value::Nil),
            ("confirm-kill-emacs", Value::Nil),
            ("confirm-kill-processes", Value::T),
        ] {
            interp.define_special_variable(name, value);
        }
        interp.define_special_variable("require-final-newline", Value::Nil);
        // mule.el's `buffer-file-coding-system-explicit' and vc-hooks.el's
        // `vc-mode' (buffer-local with no `defvar') are theirs as well.
        for (name, value) in [
            (
                "uniquify-buffer-name-style",
                Value::Symbol("post-forward-angle-brackets".into()),
            ),
            ("uniquify-separator", Value::Nil),
            ("uniquify-trailing-separator-p", Value::Nil),
        ] {
            interp.define_special_variable(name, value);
        }
        // callproc.c publishes this complete host-program manifest before
        // any Lisp is loaded.  Gnus and the preloaded tag/VC libraries read
        // different members directly, and DEFVAR_LISP makes every member
        // dynamically scoped.  Their values live in `default_var_value'
        // (emacsclient has a compatibility-tree-aware default there).
        for name in [
            "ctags-program-name",
            "etags-program-name",
            "hexl-program-name",
            "emacsclient-program-name",
            "movemail-program-name",
            "ebrowse-program-name",
            "rcs2log-program-name",
        ] {
            interp.mark_special_variable(name);
        }
        // Native minibuffer variables likewise exist before Lisp is loaded
        // and are consumed by preloaded prompt helpers.
        interp.define_special_variable(
            "minibuffer-prompt-properties",
            Value::list([
                Value::Symbol(cached_symbol!("read-only").symbol()),
                Value::T,
            ]),
        );
        interp.define_special_variable("minibuffer-auto-raise", Value::Nil);
        // minibuf.c defines this host boolean beside the native minibuffer
        // state.  Its dynamic scope is observable through dumped Elisp such
        // as subr.el's `y-or-n-p', which calls the native reader from a
        // separately defined function.
        interp.define_special_variable("inhibit-interaction", Value::Nil);
        // keyboard.c defines this before minibuffer.el.  Completion callers
        // dynamically shorten it, so both the native default and special
        // binding contract must exist before their lexical code is loaded.
        interp.define_special_variable("minibuffer-message-timeout", Value::Integer(2));
        // minibuf.c owns `read-expression-history' and
        // `read-buffer-function' (minibuffer.el defvars
        // `read-file-name-function').  Each DEFVAR_LISP exists before dumped
        // Lisp runs and declares the value cell special, so lexical callers
        // can dynamically bind it around separately defined prompt code.
        for name in ["read-expression-history", "read-buffer-function"] {
            interp.define_special_variable(name, Value::Nil);
        }
        interp.define_special_variable(
            "exec-directory",
            Value::String(
                primitives::current_invocation_directory()
                    .unwrap_or_else(primitives::default_directory)
                    .into(),
            ),
        );
        crate::startup::initialize_exec_path(interp).expect("callproc.c:init_callproc's exec-path");
        // callint.c DEFVAR_KBOARD/DEFVAR_LISP variables.  Command helpers
        // dynamically bind these around calls into separately defined
        // functions, so lexical code must still observe the active prefix.
        interp.set_global_binding_key(cached_symbol!("prefix-arg"), Value::Nil);
        interp.set_global_binding_key(cached_symbol!("last-prefix-arg"), Value::Nil);
        interp.set_global_binding_key(cached_symbol!("current-prefix-arg"), Value::Nil);
        // keyboard.c exposes command-loop state through DEFVAR_LISP and
        // DEFVAR_KBOARD.  Those C definitions are special declarations just
        // like Lisp `defvar': a lexical `let' around a call must be visible
        // inside the separately defined callee.  Keep this as one coherent
        // group so new command clients do not each need a compatibility shim.
        for (name, value) in [
            ("last-command", Value::Nil),
            ("real-last-command", Value::Nil),
            ("last-repeatable-command", Value::Nil),
            ("this-command", Value::Nil),
            ("real-this-command", Value::Nil),
            ("current-minibuffer-command", Value::Nil),
            ("this-command-keys-shift-translated", Value::Nil),
            ("this-original-command", Value::Nil),
            ("auto-save-interval", Value::Integer(300)),
            ("auto-save-no-message", Value::Nil),
            ("auto-save-timeout", Value::Integer(30)),
            ("echo-keystrokes", Value::Integer(1)),
            ("echo-keystrokes-help", Value::T),
            ("polling-period", Value::float(2.0)),
            ("double-click-time", Value::Integer(500)),
            ("double-click-fuzz", Value::Integer(3)),
            ("num-input-keys", Value::Integer(0)),
            ("num-nonmacro-input-events", Value::Integer(0)),
            ("last-event-frame", Value::Nil),
            ("last-event-device", Value::Nil),
            ("help-char", Value::Integer(8)),
            ("help-event-list", Value::Nil),
            ("help-form", Value::Nil),
            ("prefix-help-command", Value::Nil),
        ] {
            interp.define_special_variable(name, value);
        }
        // eval.c defines the debugger controls before loading dumped Lisp.
        // Their special declarations are part of the evaluator boundary:
        // ERT, Edebug, and command-loop code let-bind `debugger' or its
        // policy in one lexical function and expect separately defined error
        // handlers to observe the active binding.  Keep eval.c's initial
        // `debug-early' value here; unchanged loaddefs.el replaces it with
        // `debug' while building the Lisp image.
        for (name, value) in [
            ("debugger", Value::Symbol("debug-early".into())),
            ("debug-on-error", Value::Nil),
            ("debug-on-quit", Value::Nil),
            ("debug-on-signal", Value::Nil),
            ("debugger-may-continue", Value::T),
            ("debug-on-next-call", Value::Nil),
            ("backtrace-on-error-noninteractive", Value::T),
        ] {
            interp.define_special_variable(name, value);
        }
        // minibuf.c plus the dumped minibuffer.el provide the completion
        // variables consumed by the native completion engine.  They are not
        // mere fallback constants: each DEFVAR/defcustom also declares the
        // name special, so callers can let-bind policy around a completion
        // function defined elsewhere (Completion Preview does exactly this).
        interp.define_special_variable("completion-ignore-case", Value::Nil);
        interp.define_special_variable("completion-regexp-list", Value::Nil);
        interp.define_special_variable("completion-auto-help", Value::T);
        interp.define_special_variable("completion-extra-properties", Value::Nil);
        interp.define_special_variable("enable-recursive-minibuffers", Value::Nil);
        // minibuf.c also publishes the per-read completion session before
        // minibuffer.el is dumped.  Completion-in-region users (including
        // Eshell) legitimately call the dumped helpers outside an active
        // minibuffer, where these variables remain bound to nil.
        for name in [
            "minibuffer-completion-table",
            "minibuffer-completion-predicate",
            "minibuffer-completion-confirm",
            "minibuffer-help-form",
            "minibuffer-history-position",
            "minibuffer-allow-text-properties",
        ] {
            interp.define_special_variable(name, Value::Nil);
        }
        interp.define_special_variable("minibuffer-history-variable", Value::Integer(0));
        for name in ["completion-styles", "completion-styles-alist"] {
            interp.mark_special_variable(name);
        }
        // callproc.c/lread.c publish the installation-directory values as C
        // DEFVARs.  Tests and startup helpers deliberately let-bind these
        // around calls into preloaded functions (for example, a `t' entry in
        // `custom-theme-load-path' expands relative to `data-directory').
        for name in [
            "source-directory",
            "data-directory",
            "doc-directory",
            "internal-doc-file-name",
            "configure-info-directory",
        ] {
            interp.mark_special_variable(name);
        }
        // GNU loadup.el preloads eldoc.el before the dumped image is used.
        // descr-text.el intentionally consumes this option without requiring
        // ElDoc itself, so preserve both the dumped default and defcustom's
        // special declaration at the runtime boundary.
        interp.define_special_variable(
            "eldoc-echo-area-use-multiline-p",
            Value::Symbol("truncate-sym-name-if-fit".into()),
        );
        interp.define_special_variable("max-lisp-eval-depth", Value::Integer(1600));
        // search.c primitive DEFVARs.  Search helpers bind these around
        // calls into separately defined code, so both are dynamic specials.
        interp.define_special_variable("search-spaces-regexp", Value::Nil);
        interp.define_special_variable("inhibit-changing-match-data", Value::Nil);
        // GNU preloads window.el, whose `defcustom' both initializes this
        // user action table and declares it special.  Buffer-display policy
        // is commonly let-bound in a lexical caller and consumed by a
        // separately defined display function (ERC does exactly this), so a
        // merely lexical Emaxx binding silently loses the user action.
        interp.define_special_variable("display-buffer-alist", Value::Nil);
        // window.c establishes this complete variable family before dumped
        // window.el.  These are native dynamic variables, not optional Lisp
        // defaults: separately defined display and scrolling functions
        // routinely let-bind them across function boundaries.
        for name in [
            "temp-buffer-show-function",
            "minibuffer-completing-file-name",
            "minibuffer-scroll-window",
            "other-window-scroll-buffer",
            "other-window-scroll-default",
            "scroll-preserve-screen-position",
            "window-point-insertion-type",
            "window-buffer-change-functions",
            "window-size-change-functions",
            "window-selection-change-functions",
            "window-state-change-functions",
            "window-state-change-hook",
            "window-configuration-change-hook",
            "window-restore-killed-buffer-windows",
            "window-scroll-functions",
            "window-combination-resize",
            "window-resize-pixelwise",
            "fast-but-imprecise-scrolling",
        ] {
            interp.define_special_variable(name, Value::Nil);
        }
        for name in ["mode-line-in-non-selected-windows", "auto-window-vscroll"] {
            interp.define_special_variable(name, Value::T);
        }
        // keyboard.c's dumped translation table default; simple.el reads it
        // during interactive input handling.
        interp.define_special_variable("keyboard-translate-table", Value::Nil);
        // C-owned DEFVARs (xdisp.c, frame.c, dispnew.c, keyboard.c, undo.c,
        // callint.c, minibuf.c, alloc.c, emacs.c, terminal.c, term.c,
        // fringe.c, syntax.c, fns.c) restored as real construction bindings
        // with their C initialization values: the step-5 reclassification
        // dropped them as if Lisp-owned, but GNU's C defines every one
        // before loadup, and preloaded Lisp reads them unconditionally
        // (simple.el's line-move reads `scroll-conservatively' on every
        // interactive C-p, which is how the tty battery caught the gap).
        for (name, value) in [
            ("blink-cursor-alist", Value::Nil),
            ("composition-break-at-point", Value::Nil),
            ("debug-on-event", Value::Symbol("sigusr2".into())),
            ("display-fill-column-indicator", Value::Nil),
            ("display-fill-column-indicator-character", Value::Nil),
            ("display-fill-column-indicator-column", Value::T),
            ("display-line-numbers", Value::Nil),
            ("display-line-numbers-current-absolute", Value::T),
            ("display-line-numbers-major-tick", Value::Integer(0)),
            ("display-line-numbers-minor-tick", Value::Integer(0)),
            ("display-line-numbers-widen", Value::Nil),
            ("display-line-numbers-width", Value::Nil),
            ("display-raw-bytes-as-hex", Value::Nil),
            ("focus-follows-mouse", Value::Nil),
            // frame.c: a window-system build without GTK, as the
            // contracted oracle is, keeps the frame size when either bar
            // comes or goes.
            (
                "frame-inhibit-implied-resize",
                Value::list([
                    Value::Symbol("tab-bar-lines".into()),
                    Value::Symbol("tool-bar-lines".into()),
                ]),
            ),
            ("frame-resize-pixelwise", Value::Nil),
            ("garbage-collection-messages", Value::Nil),
            // alloc.c:8191.  emacs.c changes this later at executable startup:
            // an initialized batch process gets 1.0, while temacs/loadup and
            // interactive processes keep this C default.
            ("gc-cons-percentage", Value::float(0.1)),
            ("highlight-nonselected-windows", Value::Nil),
            ("hourglass-delay", Value::Integer(1)),
            (
                "iconify-child-frame",
                Value::Symbol("iconify-top-level".into()),
            ),
            ("inverse-video", Value::Nil),
            ("line-number-display-limit", Value::Nil),
            ("line-number-display-limit-width", Value::Integer(200)),
            ("make-cursor-line-fully-visible", Value::T),
            ("make-pointer-invisible", Value::T),
            ("mark-even-if-inactive", Value::T),
            ("maximum-scroll-margin", Value::float(0.25)),
            ("menu-bar-mode", Value::T),
            ("menu-prompting", Value::T),
            ("minibuffer-follows-selected-frame", Value::T),
            ("mode-line-compact", Value::Nil),
            ("mouse-autoselect-window", Value::Nil),
            ("mouse-highlight", Value::T),
            ("mouse-prefer-closest-glyph", Value::Nil),
            ("no-redraw-on-reenter", Value::Nil),
            ("overflow-newline-into-fringe", Value::T),
            ("overline-margin", Value::Integer(2)),
            ("read-buffer-completion-ignore-case", Value::Nil),
            ("record-all-keys", Value::Nil),
            (
                "report-emacs-bug-address",
                Value::String("bug-gnu-emacs@gnu.org".into()),
            ),
            ("resize-mini-frames", Value::Nil),
            ("ring-bell-function", Value::Nil),
            ("scroll-conservatively", Value::Integer(0)),
            ("scroll-step", Value::Integer(0)),
            ("show-trailing-whitespace", Value::Nil),
            ("tab-bar-position", Value::Nil),
            ("tool-bar-max-label-size", Value::Integer(14)),
            ("tool-bar-mode", Value::T),
            ("tool-bar-style", Value::Nil),
            ("tooltip-reuse-hidden-frame", Value::Nil),
            ("translate-upper-case-key-bindings", Value::T),
            ("underline-minimum-offset", Value::Integer(1)),
            ("undo-limit", Value::Integer(160000)),
            // undo.c:474.  emacs.c changes this to nil when it processes the
            // batch switch; keep the C initializer at the construction layer.
            ("undo-outer-limit", Value::Integer(24_000_000)),
            ("undo-strong-limit", Value::Integer(240000)),
            ("unibyte-display-via-language-environment", Value::Nil),
            ("use-system-tooltips", Value::T),
            ("visible-bell", Value::Nil),
            ("visible-cursor", Value::T),
            ("void-text-area-pointer", Value::Symbol("arrow".into())),
            ("word-wrap-by-category", Value::Nil),
            ("words-include-escapes", Value::Nil),
            ("x-underline-at-descent-line", Value::Nil),
            // xterm.c sets this DEFVAR_BOOL true and nsterm.m false.
            (
                "x-use-underline-position-properties",
                if cfg!(target_os = "macos") {
                    Value::Nil
                } else {
                    Value::T
                },
            ),
            ("yes-or-no-prompt", Value::String("(yes or no) ".into())),
            // syntax.c: forward-comment's backward scan anchors its
            // recovery parse through `syntax-ppss' by default, and the
            // escaped-ender rule is a bound (buffer-local-capable) nil,
            // not an absent variable.
            ("comment-use-syntax-ppss", Value::T),
            ("comment-end-can-be-escaped", Value::Nil),
        ] {
            interp.define_special_variable(name, value);
        }
        // syntax.c:3797 Fmake_variable_buffer_local: a setq must localize,
        // never leak into the global default.
        interp.mark_auto_buffer_local("comment-end-can-be-escaped");
        // The other C variables the syms_of_* functions make buffer-local
        // when set: buffer.c's `case-fold-search', syntax.c's
        // `syntax-propertize--done' and lread.c's `lexical-binding' (a
        // DEFVAR_LISP, a DEFVAR_INT and a DEFVAR_LISP, not BUFFER_OBJFWD
        // slots, so their lets, watchers and make-local-variable take the
        // SYMBOL_LOCALIZED paths), keyboard.c's
        // `deactivate-mark' (a command's request stays with the buffer it
        // ran in), casefiddle.c's, and xdisp.c's display controls.
        for name in [
            "case-fold-search",
            "syntax-propertize--done",
            "lexical-binding",
            "deactivate-mark",
            "case-symbols-as-words",
            "make-window-start-visible",
            "fontification-functions",
            "wrap-prefix",
            "line-prefix",
            "display-line-numbers",
            "display-line-numbers-width",
            "display-line-numbers-widen",
            "display-line-numbers-offset",
            "display-fill-column-indicator",
            "display-fill-column-indicator-column",
            "display-fill-column-indicator-character",
        ] {
            interp.mark_auto_buffer_local(name);
        }
        for (name, value) in [
            ("next-screen-context-lines", Value::Integer(2)),
            ("eol-mnemonic-unix", Value::String(":".into())),
            ("eol-mnemonic-dos", Value::String("\\".into())),
            ("eol-mnemonic-mac", Value::String("/".into())),
            ("eol-mnemonic-undecided", Value::String(":".into())),
            ("recenter-redisplay", Value::Symbol("tty".into())),
            (
                "window-combination-limit",
                Value::Symbol("window-size".into()),
            ),
            (
                "window-persistent-parameters",
                Value::list([Value::cons(Value::Symbol("clone-of".into()), Value::T)]),
            ),
        ] {
            interp.define_special_variable(name, value);
        }
        crate::lisp::native_comp::initialize_runtime(interp);
        interp.define_oracle_printed_defaults();
        // data.c, buffer.c and font.c call make_symbol_constant on these
        // actual C-created objects once each is bound (font.c 5933-5954
        // binds each style table, then makes it constant). Reusing their
        // names does not recreate either the constant bit or the
        // dedicated C slot.
        for name in [
            "most-positive-fixnum",
            "most-negative-fixnum",
            "enable-multibyte-characters",
            "font-weight-table",
            "font-slant-table",
            "font-width-table",
        ] {
            SymbolName::intern_str(name).cell().set_constant(true);
        }
        interp.define_static_symbols();
        for name in gnu_non_special_startup_globals() {
            interp.unmark_special_variable(name);
        }
    }

    /// The DEFVAR_* slots of the contracted oracle build whose C owners
    /// have no Emaxx counterpart (X11, Cairo, font tables, text
    /// conversion): each bound as the oracle binds it at `-Q --batch',
    /// read back from the oracle's own printed value.
    fn define_oracle_printed_defaults(&mut self) {
        for (name, printed) in crate::lisp::primitives::gnu_c_forwarded_defaults() {
            if self.default_value(name).is_some() {
                continue;
            }
            let read = crate::lisp::primitives::call(
                self,
                "read-from-string",
                &[Value::string(printed)],
                &mut crate::lisp::types::Env::new(),
            );
            let value = match read.map(|v| v.kind()) {
                Ok(Kind::Cons(cell)) => cell.car.get(),
                _ => panic!("the oracle's printed default for `{name}' does not read back"),
            };
            self.define_special_variable(name, value);
        }
    }

    /// The syms_of_* definitions an image's symbols carry: every global
    /// made so far is special, each configured C primitive is in its
    /// symbol's function cell, and every DEFSYM is interned.
    fn define_static_symbols(&mut self) {
        let completed_startup_globals = self
            .globals
            .iter()
            .map(|(symbol, _)| symbol)
            .collect::<Vec<_>>();
        for symbol in completed_startup_globals {
            self.mark_special_variable_symbol(&symbol);
        }
        // lread.c:defsubr interns each configured C primitive and stores
        // its actual subr in the function cell. The same registration
        // objects define availability, identity and the native ABI.
        for subr in crate::lisp::native_comp::abi::native_subrs() {
            self.intern_symbol_name(subr.name);
            let symbol = SymbolName::intern_str(subr.name);
            self.globals.set_function(
                &symbol,
                Some(Value::BuiltinFunc(
                    crate::lisp::types::BuiltinRef::from_subr(subr),
                )),
            );
        }
        // GNU's syms_of_* initializers likewise intern every DEFSYM
        // (lisp.h:DEFSYM -> staticpro'd intern_c_string), covering names
        // with neither a function nor a variable cell: process-attribute
        // keys (`comm', `ctime'), GnuTLS constants, font keywords.  The
        // DEFSYM manifest is a source contract over all of src/*.c; which
        // files this image "compiles" comes from the DEFUN manifest's
        // availability facts: a file registers its DEFSYMs when at least
        // one of its DEFUNs is available in the oracle build.  Sources of
        // other window systems (android*/w32*/haiku*/pgtk*, xfns.c,
        // xmenu.c) reach that set only through DEFUN names shared across
        // platforms, so they are excluded by name — the same platform
        // taxonomy as docs/oracle-build-contract.md.
        {
            let compiled_files: std::collections::HashSet<&'static str> =
                primitives::GNU_C_PRIMITIVES
                    .iter()
                    .filter(|contract| contract.arity.is_some())
                    .flat_map(|contract| contract.origins.split(", "))
                    .filter(|file| {
                        !(file.starts_with("android")
                            || file.starts_with("w32")
                            || file.starts_with("haiku")
                            || file.starts_with("pgtk")
                            || *file == "xfns.c"
                            || *file == "xmenu.c")
                    })
                    .collect();
            // lread.c:define_symbol leaves Qunbound out of the obarray, and
            // syms_of_eval, syms_of_editfns and syms_of_print unintern the
            // symbol each keeps to itself.
            const NOT_INTERNED: [&str; 4] = [
                "unbound",
                "internal-interpreter-environment",
                "outermost-restriction",
                "print--unreadable-callback-buffer",
            ];
            for defsym in primitives::GNU_C_DEFSYMS {
                if !NOT_INTERNED.contains(&defsym.name)
                    && defsym
                        .origins
                        .split(", ")
                        .any(|file| compiled_files.contains(file))
                {
                    self.intern_symbol_name(defsym.name);
                }
            }
        }
        // Names syms_of_* interns with intern_c_string outside DEFSYM:
        // syms_of_keyboard's modifier_symbols and syms_of_callint's
        // preserved_fns.
        for name in [
            "up", "down", "drag", "click", "double", "triple", "alt", "super", "hyper", "shift",
            "control", "meta",
        ] {
            self.intern_symbol_name(name);
        }
        for name in ["region-beginning", "region-end", "point", "mark"] {
            self.intern_symbol_name(name);
        }
    }

    pub fn current_global_map_value(&self) -> Value {
        self.current_global_map
            .or_else(|| self.symbol_value_key(cached_symbol!("global-map")))
            .unwrap_or(Value::Nil)
    }

    pub fn set_current_global_map_value(&mut self, keymap: Value) {
        self.current_global_map = Some(keymap);
    }

    pub fn set_load_path(&mut self, load_path: Vec<PathBuf>) {
        let value = Value::list(
            load_path
                .into_iter()
                .map(|path| Value::String(path.display().to_string().into())),
        );
        self.set_load_path_value(value);
    }

    pub(crate) fn set_load_path_value(&mut self, value: Value) {
        self.c_variables.load_path.set(value);
        // init_lread writes the C slot. After makunbound that slot is
        // independent of the now-plain Lisp symbol (data.c:set_internal).
        if !self.forwarded_variable_detached(&cached_symbol!("load-path").symbol()) {
            self.set_symbol_value_cell("load-path", value);
        }
    }

    pub(crate) fn configured_load_path(&self) -> Vec<PathBuf> {
        // Host path consumers project the current Lisp object on demand;
        // this vector is never stored or used as a second source of truth.
        self.c_variables
            .load_path
            .get()
            .to_vec()
            .unwrap_or_default()
            .iter()
            .filter_map(|entry| primitives::string_text(entry).ok().map(PathBuf::from))
            .collect()
    }

    pub(crate) fn push_lambda_eval_context(&mut self, capture: bool) {
        self.lambda_capture_overrides.push(capture);
    }

    pub(crate) fn with_lambda_eval_context<T>(
        &mut self,
        capture: bool,
        operation: impl FnOnce(&mut Self) -> T,
    ) -> T {
        self.push_lambda_eval_context(capture);
        let result = operation(self);
        self.pop_lambda_capture_override();
        result
    }

    pub(crate) fn pop_lambda_capture_override(&mut self) {
        self.lambda_capture_overrides.pop();
    }

    pub(crate) fn lambda_capture_override(&self) -> Option<bool> {
        self.lambda_capture_overrides.last().copied()
    }

    // Append echo-area output to the active `ert-with-message-capture'
    // scope, keeping a dynamically bound capture variable current.
    pub fn append_message_capture(&mut self, text: &str, newline: bool) {
        let live_update = if let Some(capture) = self.message_capture_stack.last_mut() {
            capture.text.push_str(text);
            if newline {
                capture.text.push('\n');
            }
            capture
                .live_var
                .clone()
                .map(|var| (var, capture.text.clone()))
        } else {
            None
        };
        if let Some((var, captured)) = live_update {
            self.set_symbol_value_cell(&var, Value::String(captured.into()));
        }
    }

    pub(crate) fn push_interactive_call(&mut self) {
        self.interactive_call_depth += 1;
    }

    pub(crate) fn pop_interactive_call(&mut self) {
        self.interactive_call_depth = self.interactive_call_depth.saturating_sub(1);
    }

    pub(crate) fn in_interactive_call(&self) -> bool {
        self.interactive_call_depth > 0
    }
}

/// The charsets charset.c defines before dumped Lisp runs, with their IDs.
const C_CHARSETS: [(&str, i64); 5] = [
    ("ascii", 0),
    ("iso-8859-1", 1),
    ("unicode", 2),
    ("emacs", 3),
    ("eight-bit", 4),
];

/// charset.c:define_charset_internal's arguments from DIMENSION on, for a
/// charset defined in C, as Fdefine_charset_internal sets its struct
/// charset's fields: the code space, the (min, max) codes and the ISO
/// final byte, ISO revision and emacs-mule id; ASCII-compatible, not
/// supplementary, at code offset 0.
fn c_charset_def(
    dimension: i64,
    code_space: [i64; 8],
    (min_code, max_code): (i64, i64),
    (iso_final, iso_revision, emacs_mule_id): (Option<i64>, i64, Option<i64>),
) -> crate::lisp::primitives::coding::charset_table::CharsetDefinition {
    crate::lisp::primitives::coding::charset_table::CharsetDefinition {
        dimension,
        code_space,
        min_code,
        max_code,
        iso_final,
        iso_revision,
        emacs_mule_id,
        ascii_compatible_p: true,
        supplementary_p: false,
        // Fdefine_charset_internal's invalid code for a nil :invalid-code.
        invalid_code: if min_code > 0 { 0 } else { max_code + 1 },
        code_offset: Some(0),
    }
}

/// charset.c:define_charset_internal's plist for the charset NAME defined
/// in C with DEFINITION.
fn c_charset_plist(
    name: &str,
    definition: &crate::lisp::primitives::coding::charset_table::CharsetDefinition,
) -> Value {
    Value::list([
        Value::symbol(":name"),
        Value::symbol(name),
        Value::symbol(":dimension"),
        Value::Integer(definition.dimension),
        Value::symbol(":code-space"),
        Value::vector(definition.code_space.map(Value::Integer)),
        Value::symbol(":iso-final-char"),
        definition.iso_final.map_or(Value::Nil, Value::Integer),
        Value::symbol(":emacs-mule-id"),
        definition.emacs_mule_id.map_or(Value::Nil, Value::Integer),
        Value::symbol(":ascii-compatible-p"),
        if definition.ascii_compatible_p {
            Value::T
        } else {
            Value::Nil
        },
        Value::symbol(":code-offset"),
        definition.code_offset.map_or(Value::Nil, Value::Integer),
    ])
}

#[cfg(test)]
fn symbol_name(value: &Value) -> Option<String> {
    match value.kind() {
        Kind::Symbol(name) => Some(name.name_text()),
        _ => None,
    }
}

pub(crate) fn error_condition_value(error: &LispError) -> Value {
    match error.kind() {
        LispErrorKind::TypeError(expected, got) => Value::list([
            Value::Symbol("wrong-type-argument".into()),
            Value::Symbol(expected.clone().into()),
            match got.as_str() {
                "nil" => Value::Nil,
                _ => Value::String(got.clone().into()),
            },
        ]),
        // GNU's datum: the predicate symbol and the offending value itself.
        LispErrorKind::WrongTypeArgument(predicate, value) => Value::list([
            Value::Symbol("wrong-type-argument".into()),
            Value::Symbol(predicate.clone().into()),
            *value,
        ]),
        LispErrorKind::Void(symbol) => Value::list([
            Value::Symbol(cached_symbol!("void-variable").symbol()),
            *symbol,
        ]),
        LispErrorKind::VoidFunction(symbol) => {
            Value::list([Value::Symbol("void-function".into()), *symbol])
        }
        LispErrorKind::WrongNumberOfArgs(name, count) => Value::list([
            Value::Symbol("wrong-number-of-arguments".into()),
            Value::Symbol(name.clone().into()),
            Value::Integer(*count as i64),
        ]),
        // lread.c:end_of_file_error outside a load: no data.
        LispErrorKind::EndOfInput => Value::list([Value::Symbol("end-of-file".into())]),
        LispErrorKind::ReadError(message) => Value::list([
            Value::Symbol("invalid-read-syntax".into()),
            Value::String(message.clone().into()),
        ]),
        LispErrorKind::Signal(message) => Value::list([
            Value::Symbol("error".into()),
            Value::String(message.clone().into()),
        ]),
        LispErrorKind::Throw(tag, value) => {
            Value::list([Value::Symbol("no-catch".into()), *tag, *value])
        }
        LispErrorKind::Terminate(_) => {
            unreachable!("process termination cannot be converted to a Lisp condition")
        }
        LispErrorKind::SignalValue(value) => *value,
    }
}

fn is_lambda_form(interp: &Interpreter, value: &Value, env: &Env) -> bool {
    value.to_vec().ok().is_some_and(|items| {
        items.first().is_some_and(|head| {
            head.is_key(cached_symbol!("lambda"))
                || (crate::lisp::primitives::symbols_with_pos_enabled(interp, env)
                    && matches!(
                        crate::lisp::primitives::symbol_with_pos_parts(interp, head).map(|(a0, a1)| (a0.kind(), a1)),
                        Some((Kind::Symbol(name), _)) if name.is(cached_symbol!("lambda"))
                    ))
        })
    })
}

fn wrong_type_argument(predicate: &str, value: Value) -> LispError {
    LispError::SignalValue(Value::list([
        Value::Symbol("wrong-type-argument".into()),
        Value::Symbol(predicate.into()),
        value,
    ]))
}

fn invalid_function(value: Value) -> LispError {
    LispError::SignalValue(Value::list([
        Value::Symbol("invalid-function".into()),
        value,
    ]))
}

// GNU pcase--funcall for `app' patterns: a call form may name the object
// with `_'; without a placeholder the object becomes the last argument.

fn build_signal_value(condition: Value, data: Value) -> Value {
    // Fsignal keeps the original DATA object, including its list identity.
    Value::cons(condition, data)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;

/// fileio.c init_fileio: `realmask = umask (0); umask (realmask);' -- the
/// process's creation mask at startup, reported through
/// `default-file-modes' as its complement.
fn initial_default_file_modes() -> i64 {
    #[cfg(unix)]
    {
        // SAFETY: umask only exchanges the process's creation mask; the
        // original value is restored at once.
        let mask = unsafe {
            let mask = libc::umask(0);
            libc::umask(mask);
            mask
        };
        i64::from(!mask & 0o777)
    }
    #[cfg(not(unix))]
    {
        0o755
    }
}

#[cfg(test)]
mod function_cell_tests;

/// The runtime leaves this OS thread (`runtime::release_thread_state'):
/// the pooled frame details, which held Lisp objects, go.
pub(crate) fn release_thread_state() {
    crate::lisp::runtime::release_local(&FRAME_DETAIL_POOL, |pool| {
        if let Ok(mut pool) = pool.try_borrow_mut() {
            pool.clear();
        }
    });
}
