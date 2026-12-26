//! Generated from GNU Emacs C `syms_of_*`/`defsubr` order.
//! Regenerate with `tools/generate_native_subrs.rs`; do not hand edit.

use super::abi::{NativeMaxArgs, NativeSubr, SubrDefinition};
use crate::lisp::primitives::{DirectPrimitive, UnevalledPrimitive};

// These are inputs to comp.c:hash_native_abi for the C build whose
// active subroutine table is emitted below.  They describe the .eln
// ABI target, not Emaxx's user-visible host configuration.
pub(crate) const NATIVE_ABI_VERSION: &str = "6";
pub(crate) const NATIVE_ABI_SYSTEM_CONFIGURATION: &str = "x86_64-pc-linux-gnu";
pub(crate) const NATIVE_ABI_SYSTEM_CONFIGURATION_OPTIONS: &str = "--with-native-compilation --with-x --with-x-toolkit=no --with-tree-sitter --without-imagemagick --with-lcms2 --with-harfbuzz --without-libotf --without-m17n-flt";

const SUBR_DEFINITIONS: &[SubrDefinition; 1455] = &[
    SubrDefinition::new(
        c"json-parse-buffer",
        0,
        NativeMaxArgs::Many,
        native_subr_0000 as *const std::ffi::c_void,
        0,
    ),
    SubrDefinition::new(
        c"json-parse-string",
        1,
        NativeMaxArgs::Many,
        native_subr_0001 as *const std::ffi::c_void,
        1,
    ),
    SubrDefinition::new(
        c"json-insert",
        1,
        NativeMaxArgs::Many,
        native_subr_0002 as *const std::ffi::c_void,
        2,
    ),
    SubrDefinition::new(
        c"json-serialize",
        1,
        NativeMaxArgs::Many,
        native_subr_0003 as *const std::ffi::c_void,
        3,
    ),
    SubrDefinition::new(
        c"pdumper-stats",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0004 as *const std::ffi::c_void,
        4,
    ),
    SubrDefinition::new(
        c"dump-emacs-portable--sort-predicate-copied",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0005 as *const std::ffi::c_void,
        5,
    ),
    SubrDefinition::new(
        c"dump-emacs-portable--sort-predicate",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0006 as *const std::ffi::c_void,
        6,
    ),
    SubrDefinition::new(
        c"dump-emacs-portable",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0007 as *const std::ffi::c_void,
        7,
    ),
    SubrDefinition::new(
        c"profiler-memory-log",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0008 as *const std::ffi::c_void,
        8,
    ),
    SubrDefinition::new(
        c"profiler-memory-running-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0009 as *const std::ffi::c_void,
        9,
    ),
    SubrDefinition::new(
        c"profiler-memory-stop",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0010 as *const std::ffi::c_void,
        10,
    ),
    SubrDefinition::new(
        c"profiler-memory-start",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0011 as *const std::ffi::c_void,
        11,
    ),
    SubrDefinition::new(
        c"profiler-cpu-log",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0012 as *const std::ffi::c_void,
        12,
    ),
    SubrDefinition::new(
        c"profiler-cpu-running-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0013 as *const std::ffi::c_void,
        13,
    ),
    SubrDefinition::new(
        c"profiler-cpu-stop",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0014 as *const std::ffi::c_void,
        14,
    ),
    SubrDefinition::new(
        c"profiler-cpu-start",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0015 as *const std::ffi::c_void,
        15,
    ),
    SubrDefinition::new(
        c"function-equal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0016 as *const std::ffi::c_void,
        16,
    ),
    SubrDefinition::new(
        c"thread-last-error",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0017 as *const std::ffi::c_void,
        17,
    ),
    SubrDefinition::new(
        c"condition-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0018 as *const std::ffi::c_void,
        18,
    ),
    SubrDefinition::new(
        c"condition-mutex",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0019 as *const std::ffi::c_void,
        19,
    ),
    SubrDefinition::new(
        c"condition-notify",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0020 as *const std::ffi::c_void,
        20,
    ),
    SubrDefinition::new(
        c"condition-wait",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0021 as *const std::ffi::c_void,
        21,
    ),
    SubrDefinition::new(
        c"make-condition-variable",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0022 as *const std::ffi::c_void,
        22,
    ),
    SubrDefinition::new(
        c"mutex-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0023 as *const std::ffi::c_void,
        23,
    ),
    SubrDefinition::new(
        c"mutex-unlock",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0024 as *const std::ffi::c_void,
        24,
    ),
    SubrDefinition::new(
        c"mutex-lock",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0025 as *const std::ffi::c_void,
        25,
    ),
    SubrDefinition::new(
        c"make-mutex",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0026 as *const std::ffi::c_void,
        26,
    ),
    SubrDefinition::new(
        c"all-threads",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0027 as *const std::ffi::c_void,
        27,
    ),
    SubrDefinition::new(
        c"thread--blocker",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0028 as *const std::ffi::c_void,
        28,
    ),
    SubrDefinition::new(
        c"thread-join",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0029 as *const std::ffi::c_void,
        29,
    ),
    SubrDefinition::new(
        c"thread-live-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0030 as *const std::ffi::c_void,
        30,
    ),
    SubrDefinition::new(
        c"thread-signal",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0031 as *const std::ffi::c_void,
        31,
    ),
    SubrDefinition::new(
        c"thread-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0032 as *const std::ffi::c_void,
        32,
    ),
    SubrDefinition::new(
        c"current-thread",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0033 as *const std::ffi::c_void,
        33,
    ),
    SubrDefinition::new(
        c"make-thread",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0034 as *const std::ffi::c_void,
        34,
    ),
    SubrDefinition::new(
        c"thread-yield",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0035 as *const std::ffi::c_void,
        35,
    ),
    SubrDefinition::new(
        c"inotify-valid-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0036 as *const std::ffi::c_void,
        36,
    ),
    SubrDefinition::new(
        c"inotify-rm-watch",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0037 as *const std::ffi::c_void,
        37,
    ),
    SubrDefinition::new(
        c"inotify-add-watch",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0038 as *const std::ffi::c_void,
        38,
    ),
    SubrDefinition::new(
        c"gnutls-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0039 as *const std::ffi::c_void,
        39,
    ),
    SubrDefinition::new(
        c"gnutls-symmetric-decrypt",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0040 as *const std::ffi::c_void,
        40,
    ),
    SubrDefinition::new(
        c"gnutls-symmetric-encrypt",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0041 as *const std::ffi::c_void,
        41,
    ),
    SubrDefinition::new(
        c"gnutls-hash-digest",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0042 as *const std::ffi::c_void,
        42,
    ),
    SubrDefinition::new(
        c"gnutls-hash-mac",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0043 as *const std::ffi::c_void,
        43,
    ),
    SubrDefinition::new(
        c"gnutls-digests",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0044 as *const std::ffi::c_void,
        44,
    ),
    SubrDefinition::new(
        c"gnutls-macs",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0045 as *const std::ffi::c_void,
        45,
    ),
    SubrDefinition::new(
        c"gnutls-ciphers",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0046 as *const std::ffi::c_void,
        46,
    ),
    SubrDefinition::new(
        c"gnutls-format-certificate",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0047 as *const std::ffi::c_void,
        47,
    ),
    SubrDefinition::new(
        c"gnutls-peer-status-warning-describe",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0048 as *const std::ffi::c_void,
        48,
    ),
    SubrDefinition::new(
        c"gnutls-peer-status",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0049 as *const std::ffi::c_void,
        49,
    ),
    SubrDefinition::new(
        c"gnutls-bye",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0050 as *const std::ffi::c_void,
        50,
    ),
    SubrDefinition::new(
        c"gnutls-deinit",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0051 as *const std::ffi::c_void,
        51,
    ),
    SubrDefinition::new(
        c"gnutls-boot",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0052 as *const std::ffi::c_void,
        52,
    ),
    SubrDefinition::new(
        c"gnutls-error-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0053 as *const std::ffi::c_void,
        53,
    ),
    SubrDefinition::new(
        c"gnutls-error-fatalp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0054 as *const std::ffi::c_void,
        54,
    ),
    SubrDefinition::new(
        c"gnutls-errorp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0055 as *const std::ffi::c_void,
        55,
    ),
    SubrDefinition::new(
        c"gnutls-asynchronous-parameters",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0056 as *const std::ffi::c_void,
        56,
    ),
    SubrDefinition::new(
        c"gnutls-get-initstage",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0057 as *const std::ffi::c_void,
        57,
    ),
    SubrDefinition::new(
        c"menu-bar-menu-at-x-y",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0058 as *const std::ffi::c_void,
        58,
    ),
    SubrDefinition::new(
        c"x-popup-dialog",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0059 as *const std::ffi::c_void,
        59,
    ),
    SubrDefinition::new(
        c"x-popup-menu",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0060 as *const std::ffi::c_void,
        60,
    ),
    SubrDefinition::new(
        c"zlib-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0061 as *const std::ffi::c_void,
        61,
    ),
    SubrDefinition::new(
        c"zlib-decompress-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0062 as *const std::ffi::c_void,
        62,
    ),
    SubrDefinition::new(
        c"lcms-temp->white-point",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0063 as *const std::ffi::c_void,
        63,
    ),
    SubrDefinition::new(
        c"lcms2-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0064 as *const std::ffi::c_void,
        64,
    ),
    SubrDefinition::new(
        c"lcms-cam02-ucs",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0065 as *const std::ffi::c_void,
        65,
    ),
    SubrDefinition::new(
        c"lcms-jab->jch",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0066 as *const std::ffi::c_void,
        66,
    ),
    SubrDefinition::new(
        c"lcms-jch->jab",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0067 as *const std::ffi::c_void,
        67,
    ),
    SubrDefinition::new(
        c"lcms-jch->xyz",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0068 as *const std::ffi::c_void,
        68,
    ),
    SubrDefinition::new(
        c"lcms-xyz->jch",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0069 as *const std::ffi::c_void,
        69,
    ),
    SubrDefinition::new(
        c"lcms-cie-de2000",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0070 as *const std::ffi::c_void,
        70,
    ),
    SubrDefinition::new(
        c"libxml-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0071 as *const std::ffi::c_void,
        71,
    ),
    SubrDefinition::new(
        c"libxml-parse-xml-region",
        0,
        NativeMaxArgs::Fixed(4),
        native_subr_0072 as *const std::ffi::c_void,
        72,
    ),
    SubrDefinition::new(
        c"libxml-parse-html-region",
        0,
        NativeMaxArgs::Fixed(4),
        native_subr_0073 as *const std::ffi::c_void,
        73,
    ),
    SubrDefinition::new(
        c"x-get-local-selection",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0074 as *const std::ffi::c_void,
        74,
    ),
    SubrDefinition::new(
        c"x-register-dnd-atom",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0075 as *const std::ffi::c_void,
        75,
    ),
    SubrDefinition::new(
        c"x-send-client-message",
        6,
        NativeMaxArgs::Fixed(6),
        native_subr_0076 as *const std::ffi::c_void,
        76,
    ),
    SubrDefinition::new(
        c"x-get-atom-name",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0077 as *const std::ffi::c_void,
        77,
    ),
    SubrDefinition::new(
        c"x-selection-exists-p",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0078 as *const std::ffi::c_void,
        78,
    ),
    SubrDefinition::new(
        c"x-selection-owner-p",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0079 as *const std::ffi::c_void,
        79,
    ),
    SubrDefinition::new(
        c"x-disown-selection-internal",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0080 as *const std::ffi::c_void,
        80,
    ),
    SubrDefinition::new(
        c"x-own-selection-internal",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0081 as *const std::ffi::c_void,
        81,
    ),
    SubrDefinition::new(
        c"x-get-selection-internal",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0082 as *const std::ffi::c_void,
        82,
    ),
    SubrDefinition::new(
        c"handle-save-session",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0083 as *const std::ffi::c_void,
        83,
    ),
    SubrDefinition::new(
        c"tool-bar-get-system-style",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0084 as *const std::ffi::c_void,
        84,
    ),
    SubrDefinition::new(
        c"font-get-system-normal-font",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0085 as *const std::ffi::c_void,
        85,
    ),
    SubrDefinition::new(
        c"font-get-system-font",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0086 as *const std::ffi::c_void,
        86,
    ),
    SubrDefinition::new(
        c"fontset-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0087 as *const std::ffi::c_void,
        87,
    ),
    SubrDefinition::new(
        c"fontset-font",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0088 as *const std::ffi::c_void,
        88,
    ),
    SubrDefinition::new(
        c"fontset-info",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0089 as *const std::ffi::c_void,
        89,
    ),
    SubrDefinition::new(
        c"set-fontset-font",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_0090 as *const std::ffi::c_void,
        90,
    ),
    SubrDefinition::new(
        c"new-fontset",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0091 as *const std::ffi::c_void,
        91,
    ),
    SubrDefinition::new(
        c"query-fontset",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0092 as *const std::ffi::c_void,
        92,
    ),
    SubrDefinition::new(
        c"menu-or-popup-active-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0093 as *const std::ffi::c_void,
        93,
    ),
    SubrDefinition::new(
        c"x-export-frames",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0094 as *const std::ffi::c_void,
        94,
    ),
    SubrDefinition::new(
        c"x-internal-focus-input-context",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0095 as *const std::ffi::c_void,
        95,
    ),
    SubrDefinition::new(
        c"x-uses-old-gtk-dialog",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0096 as *const std::ffi::c_void,
        96,
    ),
    SubrDefinition::new(
        c"x-get-modifier-masks",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0097 as *const std::ffi::c_void,
        97,
    ),
    SubrDefinition::new(
        c"x-translate-coordinates",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0098 as *const std::ffi::c_void,
        98,
    ),
    SubrDefinition::new(
        c"x-display-set-last-user-time",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0099 as *const std::ffi::c_void,
        99,
    ),
    SubrDefinition::new(
        c"x-begin-drag",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0100 as *const std::ffi::c_void,
        100,
    ),
    SubrDefinition::new(
        c"x-double-buffered-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0101 as *const std::ffi::c_void,
        101,
    ),
    SubrDefinition::new(
        c"x-hide-tip",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0102 as *const std::ffi::c_void,
        102,
    ),
    SubrDefinition::new(
        c"x-show-tip",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0103 as *const std::ffi::c_void,
        103,
    ),
    SubrDefinition::new(
        c"x-backspace-delete-keys-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0104 as *const std::ffi::c_void,
        104,
    ),
    SubrDefinition::new(
        c"x-synchronize",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0105 as *const std::ffi::c_void,
        105,
    ),
    SubrDefinition::new(
        c"x-display-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0106 as *const std::ffi::c_void,
        106,
    ),
    SubrDefinition::new(
        c"x-close-connection",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0107 as *const std::ffi::c_void,
        107,
    ),
    SubrDefinition::new(
        c"x-open-connection",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0108 as *const std::ffi::c_void,
        108,
    ),
    SubrDefinition::new(
        c"x-create-frame",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0109 as *const std::ffi::c_void,
        109,
    ),
    SubrDefinition::new(
        c"x-wm-set-size-hint",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0110 as *const std::ffi::c_void,
        110,
    ),
    SubrDefinition::new(
        c"x-set-mouse-absolute-pixel-position",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0111 as *const std::ffi::c_void,
        111,
    ),
    SubrDefinition::new(
        c"x-mouse-absolute-pixel-position",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0112 as *const std::ffi::c_void,
        112,
    ),
    SubrDefinition::new(
        c"x-frame-restack",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0113 as *const std::ffi::c_void,
        113,
    ),
    SubrDefinition::new(
        c"x-frame-list-z-order",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0114 as *const std::ffi::c_void,
        114,
    ),
    SubrDefinition::new(
        c"x-frame-edges",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0115 as *const std::ffi::c_void,
        115,
    ),
    SubrDefinition::new(
        c"x-frame-geometry",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0116 as *const std::ffi::c_void,
        116,
    ),
    SubrDefinition::new(
        c"x-display-monitor-attributes-list",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0117 as *const std::ffi::c_void,
        117,
    ),
    SubrDefinition::new(
        c"x-display-save-under",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0118 as *const std::ffi::c_void,
        118,
    ),
    SubrDefinition::new(
        c"x-display-backing-store",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0119 as *const std::ffi::c_void,
        119,
    ),
    SubrDefinition::new(
        c"x-display-visual-class",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0120 as *const std::ffi::c_void,
        120,
    ),
    SubrDefinition::new(
        c"x-display-color-cells",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0121 as *const std::ffi::c_void,
        121,
    ),
    SubrDefinition::new(
        c"x-display-planes",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0122 as *const std::ffi::c_void,
        122,
    ),
    SubrDefinition::new(
        c"x-display-screens",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0123 as *const std::ffi::c_void,
        123,
    ),
    SubrDefinition::new(
        c"x-display-mm-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0124 as *const std::ffi::c_void,
        124,
    ),
    SubrDefinition::new(
        c"x-display-mm-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0125 as *const std::ffi::c_void,
        125,
    ),
    SubrDefinition::new(
        c"x-display-pixel-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0126 as *const std::ffi::c_void,
        126,
    ),
    SubrDefinition::new(
        c"x-display-pixel-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0127 as *const std::ffi::c_void,
        127,
    ),
    SubrDefinition::new(
        c"x-server-input-extension-version",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0128 as *const std::ffi::c_void,
        128,
    ),
    SubrDefinition::new(
        c"x-server-version",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0129 as *const std::ffi::c_void,
        129,
    ),
    SubrDefinition::new(
        c"x-server-vendor",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0130 as *const std::ffi::c_void,
        130,
    ),
    SubrDefinition::new(
        c"x-server-max-request-size",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0131 as *const std::ffi::c_void,
        131,
    ),
    SubrDefinition::new(
        c"xw-color-values",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0132 as *const std::ffi::c_void,
        132,
    ),
    SubrDefinition::new(
        c"xw-color-defined-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0133 as *const std::ffi::c_void,
        133,
    ),
    SubrDefinition::new(
        c"x-display-grayscale-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0134 as *const std::ffi::c_void,
        134,
    ),
    SubrDefinition::new(
        c"xw-display-color-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0135 as *const std::ffi::c_void,
        135,
    ),
    SubrDefinition::new(
        c"x-window-property-attributes",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0136 as *const std::ffi::c_void,
        136,
    ),
    SubrDefinition::new(
        c"x-window-property",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0137 as *const std::ffi::c_void,
        137,
    ),
    SubrDefinition::new(
        c"x-delete-window-property",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0138 as *const std::ffi::c_void,
        138,
    ),
    SubrDefinition::new(
        c"x-change-window-property",
        2,
        NativeMaxArgs::Fixed(7),
        native_subr_0139 as *const std::ffi::c_void,
        139,
    ),
    SubrDefinition::new(
        c"image-transforms-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0140 as *const std::ffi::c_void,
        140,
    ),
    SubrDefinition::new(
        c"imagep",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0141 as *const std::ffi::c_void,
        141,
    ),
    SubrDefinition::new(
        c"image-cache-size",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0142 as *const std::ffi::c_void,
        142,
    ),
    SubrDefinition::new(
        c"image-metadata",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0143 as *const std::ffi::c_void,
        143,
    ),
    SubrDefinition::new(
        c"image-mask-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0144 as *const std::ffi::c_void,
        144,
    ),
    SubrDefinition::new(
        c"image-size",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0145 as *const std::ffi::c_void,
        145,
    ),
    SubrDefinition::new(
        c"image-flush",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0146 as *const std::ffi::c_void,
        146,
    ),
    SubrDefinition::new(
        c"clear-image-cache",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0147 as *const std::ffi::c_void,
        147,
    ),
    SubrDefinition::new(
        c"init-image-library",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0148 as *const std::ffi::c_void,
        148,
    ),
    SubrDefinition::new(
        c"set-fringe-bitmap-face",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0149 as *const std::ffi::c_void,
        149,
    ),
    SubrDefinition::new(
        c"fringe-bitmaps-at-pos",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0150 as *const std::ffi::c_void,
        150,
    ),
    SubrDefinition::new(
        c"define-fringe-bitmap",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0151 as *const std::ffi::c_void,
        151,
    ),
    SubrDefinition::new(
        c"destroy-fringe-bitmap",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0152 as *const std::ffi::c_void,
        152,
    ),
    SubrDefinition::new(
        c"font-info",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0153 as *const std::ffi::c_void,
        153,
    ),
    SubrDefinition::new(
        c"frame-font-cache",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0154 as *const std::ffi::c_void,
        154,
    ),
    SubrDefinition::new(
        c"font-at",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0155 as *const std::ffi::c_void,
        155,
    ),
    SubrDefinition::new(
        c"font-match-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0156 as *const std::ffi::c_void,
        156,
    ),
    SubrDefinition::new(
        c"font-has-char-p",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0157 as *const std::ffi::c_void,
        157,
    ),
    SubrDefinition::new(
        c"font-get-glyphs",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0158 as *const std::ffi::c_void,
        158,
    ),
    SubrDefinition::new(
        c"query-font",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0159 as *const std::ffi::c_void,
        159,
    ),
    SubrDefinition::new(
        c"close-font",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0160 as *const std::ffi::c_void,
        160,
    ),
    SubrDefinition::new(
        c"open-font",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0161 as *const std::ffi::c_void,
        161,
    ),
    SubrDefinition::new(
        c"internal-char-font",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0162 as *const std::ffi::c_void,
        162,
    ),
    SubrDefinition::new(
        c"font-variation-glyphs",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0163 as *const std::ffi::c_void,
        163,
    ),
    SubrDefinition::new(
        c"font-shape-gstring",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0164 as *const std::ffi::c_void,
        164,
    ),
    SubrDefinition::new(
        c"clear-font-cache",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0165 as *const std::ffi::c_void,
        165,
    ),
    SubrDefinition::new(
        c"font-xlfd-name",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0166 as *const std::ffi::c_void,
        166,
    ),
    SubrDefinition::new(
        c"find-font",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0167 as *const std::ffi::c_void,
        167,
    ),
    SubrDefinition::new(
        c"font-family-list",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0168 as *const std::ffi::c_void,
        168,
    ),
    SubrDefinition::new(
        c"list-fonts",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0169 as *const std::ffi::c_void,
        169,
    ),
    SubrDefinition::new(
        c"font-put",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0170 as *const std::ffi::c_void,
        170,
    ),
    SubrDefinition::new(
        c"font-face-attributes",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0171 as *const std::ffi::c_void,
        171,
    ),
    SubrDefinition::new(
        c"font-get",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0172 as *const std::ffi::c_void,
        172,
    ),
    SubrDefinition::new(
        c"font-spec",
        0,
        NativeMaxArgs::Many,
        native_subr_0173 as *const std::ffi::c_void,
        173,
    ),
    SubrDefinition::new(
        c"fontp",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0174 as *const std::ffi::c_void,
        174,
    ),
    SubrDefinition::new(
        c"sqlite-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0175 as *const std::ffi::c_void,
        175,
    ),
    SubrDefinition::new(
        c"sqlitep",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0176 as *const std::ffi::c_void,
        176,
    ),
    SubrDefinition::new(
        c"sqlite-version",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0177 as *const std::ffi::c_void,
        177,
    ),
    SubrDefinition::new(
        c"sqlite-finalize",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0178 as *const std::ffi::c_void,
        178,
    ),
    SubrDefinition::new(
        c"sqlite-more-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0179 as *const std::ffi::c_void,
        179,
    ),
    SubrDefinition::new(
        c"sqlite-columns",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0180 as *const std::ffi::c_void,
        180,
    ),
    SubrDefinition::new(
        c"sqlite-next",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0181 as *const std::ffi::c_void,
        181,
    ),
    SubrDefinition::new(
        c"sqlite-load-extension",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0182 as *const std::ffi::c_void,
        182,
    ),
    SubrDefinition::new(
        c"sqlite-pragma",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0183 as *const std::ffi::c_void,
        183,
    ),
    SubrDefinition::new(
        c"sqlite-rollback",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0184 as *const std::ffi::c_void,
        184,
    ),
    SubrDefinition::new(
        c"sqlite-commit",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0185 as *const std::ffi::c_void,
        185,
    ),
    SubrDefinition::new(
        c"sqlite-transaction",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0186 as *const std::ffi::c_void,
        186,
    ),
    SubrDefinition::new(
        c"sqlite-execute-batch",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0187 as *const std::ffi::c_void,
        187,
    ),
    SubrDefinition::new(
        c"sqlite-select",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0188 as *const std::ffi::c_void,
        188,
    ),
    SubrDefinition::new(
        c"sqlite-execute",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0189 as *const std::ffi::c_void,
        189,
    ),
    SubrDefinition::new(
        c"sqlite-close",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0190 as *const std::ffi::c_void,
        190,
    ),
    SubrDefinition::new(
        c"sqlite-open",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0191 as *const std::ffi::c_void,
        191,
    ),
    SubrDefinition::new(
        c"bidi-resolved-levels",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0192 as *const std::ffi::c_void,
        192,
    ),
    SubrDefinition::new(
        c"long-line-optimizations-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0193 as *const std::ffi::c_void,
        193,
    ),
    SubrDefinition::new(
        c"get-display-property",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0194 as *const std::ffi::c_void,
        194,
    ),
    SubrDefinition::new(
        c"display--line-is-continued-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0195 as *const std::ffi::c_void,
        195,
    ),
    SubrDefinition::new(
        c"bidi-find-overridden-directionality",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0196 as *const std::ffi::c_void,
        196,
    ),
    SubrDefinition::new(
        c"move-point-visually",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0197 as *const std::ffi::c_void,
        197,
    ),
    SubrDefinition::new(
        c"buffer-text-pixel-size",
        0,
        NativeMaxArgs::Fixed(4),
        native_subr_0198 as *const std::ffi::c_void,
        198,
    ),
    SubrDefinition::new(
        c"window-text-pixel-size",
        0,
        NativeMaxArgs::Fixed(7),
        native_subr_0199 as *const std::ffi::c_void,
        199,
    ),
    SubrDefinition::new(
        c"current-bidi-paragraph-direction",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0200 as *const std::ffi::c_void,
        200,
    ),
    SubrDefinition::new(
        c"invisible-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0201 as *const std::ffi::c_void,
        201,
    ),
    SubrDefinition::new(
        c"format-mode-line",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0202 as *const std::ffi::c_void,
        202,
    ),
    SubrDefinition::new(
        c"line-pixel-height",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0203 as *const std::ffi::c_void,
        203,
    ),
    SubrDefinition::new(
        c"lookup-image-map",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0204 as *const std::ffi::c_void,
        204,
    ),
    SubrDefinition::new(
        c"tool-bar-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0205 as *const std::ffi::c_void,
        205,
    ),
    SubrDefinition::new(
        c"tab-bar-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0206 as *const std::ffi::c_void,
        206,
    ),
    SubrDefinition::new(
        c"set-buffer-redisplay",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_0207 as *const std::ffi::c_void,
        207,
    ),
    SubrDefinition::new(
        c"set-window-cursor-type",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0208 as *const std::ffi::c_void,
        208,
    ),
    SubrDefinition::new(
        c"window-cursor-type",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0209 as *const std::ffi::c_void,
        209,
    ),
    SubrDefinition::new(
        c"set-window-parameter",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0210 as *const std::ffi::c_void,
        210,
    ),
    SubrDefinition::new(
        c"window-parameter",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0211 as *const std::ffi::c_void,
        211,
    ),
    SubrDefinition::new(
        c"window-parameters",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0212 as *const std::ffi::c_void,
        212,
    ),
    SubrDefinition::new(
        c"set-window-next-buffers",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0213 as *const std::ffi::c_void,
        213,
    ),
    SubrDefinition::new(
        c"window-next-buffers",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0214 as *const std::ffi::c_void,
        214,
    ),
    SubrDefinition::new(
        c"set-window-prev-buffers",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0215 as *const std::ffi::c_void,
        215,
    ),
    SubrDefinition::new(
        c"window-prev-buffers",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0216 as *const std::ffi::c_void,
        216,
    ),
    SubrDefinition::new(
        c"window-list-1",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0217 as *const std::ffi::c_void,
        217,
    ),
    SubrDefinition::new(
        c"window-list",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0218 as *const std::ffi::c_void,
        218,
    ),
    SubrDefinition::new(
        c"window-bump-use-time",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0219 as *const std::ffi::c_void,
        219,
    ),
    SubrDefinition::new(
        c"window-configuration-equal-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0220 as *const std::ffi::c_void,
        220,
    ),
    SubrDefinition::new(
        c"set-window-vscroll",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0221 as *const std::ffi::c_void,
        221,
    ),
    SubrDefinition::new(
        c"window-vscroll",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0222 as *const std::ffi::c_void,
        222,
    ),
    SubrDefinition::new(
        c"window-scroll-bars",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0223 as *const std::ffi::c_void,
        223,
    ),
    SubrDefinition::new(
        c"set-window-scroll-bars",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0224 as *const std::ffi::c_void,
        224,
    ),
    SubrDefinition::new(
        c"window-fringes",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0225 as *const std::ffi::c_void,
        225,
    ),
    SubrDefinition::new(
        c"set-window-fringes",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0226 as *const std::ffi::c_void,
        226,
    ),
    SubrDefinition::new(
        c"window-margins",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0227 as *const std::ffi::c_void,
        227,
    ),
    SubrDefinition::new(
        c"set-window-margins",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0228 as *const std::ffi::c_void,
        228,
    ),
    SubrDefinition::new(
        c"current-window-configuration",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0229 as *const std::ffi::c_void,
        229,
    ),
    SubrDefinition::new(
        c"set-window-configuration",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0230 as *const std::ffi::c_void,
        230,
    ),
    SubrDefinition::new(
        c"window-configuration-frame",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0231 as *const std::ffi::c_void,
        231,
    ),
    SubrDefinition::new(
        c"window-configuration-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0232 as *const std::ffi::c_void,
        232,
    ),
    SubrDefinition::new(
        c"move-to-window-line",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0233 as *const std::ffi::c_void,
        233,
    ),
    SubrDefinition::new(
        c"window-text-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0234 as *const std::ffi::c_void,
        234,
    ),
    SubrDefinition::new(
        c"window-text-width",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0235 as *const std::ffi::c_void,
        235,
    ),
    SubrDefinition::new(
        c"recenter",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0236 as *const std::ffi::c_void,
        236,
    ),
    SubrDefinition::new(
        c"minibuffer-selected-window",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0237 as *const std::ffi::c_void,
        237,
    ),
    SubrDefinition::new(
        c"other-window-for-scrolling",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0238 as *const std::ffi::c_void,
        238,
    ),
    SubrDefinition::new(
        c"scroll-right",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0239 as *const std::ffi::c_void,
        239,
    ),
    SubrDefinition::new(
        c"scroll-left",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0240 as *const std::ffi::c_void,
        240,
    ),
    SubrDefinition::new(
        c"scroll-down",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0241 as *const std::ffi::c_void,
        241,
    ),
    SubrDefinition::new(
        c"scroll-up",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0242 as *const std::ffi::c_void,
        242,
    ),
    SubrDefinition::new(
        c"split-window-internal",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_0243 as *const std::ffi::c_void,
        243,
    ),
    SubrDefinition::new(
        c"force-window-update",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0244 as *const std::ffi::c_void,
        244,
    ),
    SubrDefinition::new(
        c"select-window",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0245 as *const std::ffi::c_void,
        245,
    ),
    SubrDefinition::new(
        c"run-window-scroll-functions",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0246 as *const std::ffi::c_void,
        246,
    ),
    SubrDefinition::new(
        c"run-window-configuration-change-hook",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0247 as *const std::ffi::c_void,
        247,
    ),
    SubrDefinition::new(
        c"set-window-buffer",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0248 as *const std::ffi::c_void,
        248,
    ),
    SubrDefinition::new(
        c"resize-mini-window-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0249 as *const std::ffi::c_void,
        249,
    ),
    SubrDefinition::new(
        c"delete-window-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0250 as *const std::ffi::c_void,
        250,
    ),
    SubrDefinition::new(
        c"delete-other-windows-internal",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0251 as *const std::ffi::c_void,
        251,
    ),
    SubrDefinition::new(
        c"get-buffer-window",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0252 as *const std::ffi::c_void,
        252,
    ),
    SubrDefinition::new(
        c"previous-window",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0253 as *const std::ffi::c_void,
        253,
    ),
    SubrDefinition::new(
        c"next-window",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0254 as *const std::ffi::c_void,
        254,
    ),
    SubrDefinition::new(
        c"set-window-display-table",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0255 as *const std::ffi::c_void,
        255,
    ),
    SubrDefinition::new(
        c"window-display-table",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0256 as *const std::ffi::c_void,
        256,
    ),
    SubrDefinition::new(
        c"set-window-dedicated-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0257 as *const std::ffi::c_void,
        257,
    ),
    SubrDefinition::new(
        c"window-lines-pixel-dimensions",
        0,
        NativeMaxArgs::Fixed(6),
        native_subr_0258 as *const std::ffi::c_void,
        258,
    ),
    SubrDefinition::new(
        c"window-dedicated-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0259 as *const std::ffi::c_void,
        259,
    ),
    SubrDefinition::new(
        c"set-window-start",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0260 as *const std::ffi::c_void,
        260,
    ),
    SubrDefinition::new(
        c"set-window-point",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0261 as *const std::ffi::c_void,
        261,
    ),
    SubrDefinition::new(
        c"window-end",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0262 as *const std::ffi::c_void,
        262,
    ),
    SubrDefinition::new(
        c"window-start",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0263 as *const std::ffi::c_void,
        263,
    ),
    SubrDefinition::new(
        c"window-old-point",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0264 as *const std::ffi::c_void,
        264,
    ),
    SubrDefinition::new(
        c"window-point",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0265 as *const std::ffi::c_void,
        265,
    ),
    SubrDefinition::new(
        c"window-at",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0266 as *const std::ffi::c_void,
        266,
    ),
    SubrDefinition::new(
        c"coordinates-in-window-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0267 as *const std::ffi::c_void,
        267,
    ),
    SubrDefinition::new(
        c"window-scroll-bar-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0268 as *const std::ffi::c_void,
        268,
    ),
    SubrDefinition::new(
        c"window-scroll-bar-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0269 as *const std::ffi::c_void,
        269,
    ),
    SubrDefinition::new(
        c"window-bottom-divider-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0270 as *const std::ffi::c_void,
        270,
    ),
    SubrDefinition::new(
        c"window-right-divider-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0271 as *const std::ffi::c_void,
        271,
    ),
    SubrDefinition::new(
        c"window-tab-line-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0272 as *const std::ffi::c_void,
        272,
    ),
    SubrDefinition::new(
        c"window-header-line-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0273 as *const std::ffi::c_void,
        273,
    ),
    SubrDefinition::new(
        c"window-mode-line-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0274 as *const std::ffi::c_void,
        274,
    ),
    SubrDefinition::new(
        c"set-window-hscroll",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0275 as *const std::ffi::c_void,
        275,
    ),
    SubrDefinition::new(
        c"window-hscroll",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0276 as *const std::ffi::c_void,
        276,
    ),
    SubrDefinition::new(
        c"window-body-width",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0277 as *const std::ffi::c_void,
        277,
    ),
    SubrDefinition::new(
        c"window-body-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0278 as *const std::ffi::c_void,
        278,
    ),
    SubrDefinition::new(
        c"window-resize-apply-total",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0279 as *const std::ffi::c_void,
        279,
    ),
    SubrDefinition::new(
        c"window-resize-apply",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0280 as *const std::ffi::c_void,
        280,
    ),
    SubrDefinition::new(
        c"set-window-new-normal",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0281 as *const std::ffi::c_void,
        281,
    ),
    SubrDefinition::new(
        c"set-window-new-total",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0282 as *const std::ffi::c_void,
        282,
    ),
    SubrDefinition::new(
        c"set-window-new-pixel",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0283 as *const std::ffi::c_void,
        283,
    ),
    SubrDefinition::new(
        c"window-top-line",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0284 as *const std::ffi::c_void,
        284,
    ),
    SubrDefinition::new(
        c"window-left-column",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0285 as *const std::ffi::c_void,
        285,
    ),
    SubrDefinition::new(
        c"window-pixel-top",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0286 as *const std::ffi::c_void,
        286,
    ),
    SubrDefinition::new(
        c"window-pixel-left",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0287 as *const std::ffi::c_void,
        287,
    ),
    SubrDefinition::new(
        c"window-new-normal",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0288 as *const std::ffi::c_void,
        288,
    ),
    SubrDefinition::new(
        c"window-new-total",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0289 as *const std::ffi::c_void,
        289,
    ),
    SubrDefinition::new(
        c"window-new-pixel",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0290 as *const std::ffi::c_void,
        290,
    ),
    SubrDefinition::new(
        c"window-normal-size",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0291 as *const std::ffi::c_void,
        291,
    ),
    SubrDefinition::new(
        c"window-total-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0292 as *const std::ffi::c_void,
        292,
    ),
    SubrDefinition::new(
        c"window-total-width",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0293 as *const std::ffi::c_void,
        293,
    ),
    SubrDefinition::new(
        c"window-old-body-pixel-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0294 as *const std::ffi::c_void,
        294,
    ),
    SubrDefinition::new(
        c"window-old-body-pixel-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0295 as *const std::ffi::c_void,
        295,
    ),
    SubrDefinition::new(
        c"window-old-pixel-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0296 as *const std::ffi::c_void,
        296,
    ),
    SubrDefinition::new(
        c"window-old-pixel-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0297 as *const std::ffi::c_void,
        297,
    ),
    SubrDefinition::new(
        c"window-pixel-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0298 as *const std::ffi::c_void,
        298,
    ),
    SubrDefinition::new(
        c"window-pixel-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0299 as *const std::ffi::c_void,
        299,
    ),
    SubrDefinition::new(
        c"window-use-time",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0300 as *const std::ffi::c_void,
        300,
    ),
    SubrDefinition::new(
        c"set-window-combination-limit",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0301 as *const std::ffi::c_void,
        301,
    ),
    SubrDefinition::new(
        c"window-combination-limit",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0302 as *const std::ffi::c_void,
        302,
    ),
    SubrDefinition::new(
        c"window-prev-sibling",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0303 as *const std::ffi::c_void,
        303,
    ),
    SubrDefinition::new(
        c"window-next-sibling",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0304 as *const std::ffi::c_void,
        304,
    ),
    SubrDefinition::new(
        c"window-left-child",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0305 as *const std::ffi::c_void,
        305,
    ),
    SubrDefinition::new(
        c"window-top-child",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0306 as *const std::ffi::c_void,
        306,
    ),
    SubrDefinition::new(
        c"window-parent",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0307 as *const std::ffi::c_void,
        307,
    ),
    SubrDefinition::new(
        c"window-old-buffer",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0308 as *const std::ffi::c_void,
        308,
    ),
    SubrDefinition::new(
        c"window-buffer",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0309 as *const std::ffi::c_void,
        309,
    ),
    SubrDefinition::new(
        c"window-line-height",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0310 as *const std::ffi::c_void,
        310,
    ),
    SubrDefinition::new(
        c"pos-visible-in-window-p",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0311 as *const std::ffi::c_void,
        311,
    ),
    SubrDefinition::new(
        c"set-frame-selected-window",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0312 as *const std::ffi::c_void,
        312,
    ),
    SubrDefinition::new(
        c"frame-old-selected-window",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0313 as *const std::ffi::c_void,
        313,
    ),
    SubrDefinition::new(
        c"frame-selected-window",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0314 as *const std::ffi::c_void,
        314,
    ),
    SubrDefinition::new(
        c"frame-first-window",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0315 as *const std::ffi::c_void,
        315,
    ),
    SubrDefinition::new(
        c"frame-root-window",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0316 as *const std::ffi::c_void,
        316,
    ),
    SubrDefinition::new(
        c"window-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0317 as *const std::ffi::c_void,
        317,
    ),
    SubrDefinition::new(
        c"window-live-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0318 as *const std::ffi::c_void,
        318,
    ),
    SubrDefinition::new(
        c"window-valid-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0319 as *const std::ffi::c_void,
        319,
    ),
    SubrDefinition::new(
        c"windowp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0320 as *const std::ffi::c_void,
        320,
    ),
    SubrDefinition::new(
        c"window-minibuffer-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0321 as *const std::ffi::c_void,
        321,
    ),
    SubrDefinition::new(
        c"minibuffer-window",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0322 as *const std::ffi::c_void,
        322,
    ),
    SubrDefinition::new(
        c"old-selected-window",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0323 as *const std::ffi::c_void,
        323,
    ),
    SubrDefinition::new(
        c"selected-window",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_selected_window as *const std::ffi::c_void,
        324,
    ),
    SubrDefinition::new(
        c"composition-sort-rules",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0325 as *const std::ffi::c_void,
        325,
    ),
    SubrDefinition::new(
        c"clear-composition-cache",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0326 as *const std::ffi::c_void,
        326,
    ),
    SubrDefinition::new(
        c"composition-get-gstring",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_0327 as *const std::ffi::c_void,
        327,
    ),
    SubrDefinition::new(
        c"find-composition-internal",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_0328 as *const std::ffi::c_void,
        328,
    ),
    SubrDefinition::new(
        c"compose-string-internal",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_0329 as *const std::ffi::c_void,
        329,
    ),
    SubrDefinition::new(
        c"compose-region-internal",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0330 as *const std::ffi::c_void,
        330,
    ),
    SubrDefinition::new(
        c"text-property-not-all",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0331 as *const std::ffi::c_void,
        331,
    ),
    SubrDefinition::new(
        c"text-property-any",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0332 as *const std::ffi::c_void,
        332,
    ),
    SubrDefinition::new(
        c"remove-list-of-text-properties",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0333 as *const std::ffi::c_void,
        333,
    ),
    SubrDefinition::new(
        c"remove-text-properties",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0334 as *const std::ffi::c_void,
        334,
    ),
    SubrDefinition::new(
        c"add-face-text-property",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_0335 as *const std::ffi::c_void,
        335,
    ),
    SubrDefinition::new(
        c"set-text-properties",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0336 as *const std::ffi::c_void,
        336,
    ),
    SubrDefinition::new(
        c"put-text-property",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0337 as *const std::ffi::c_void,
        337,
    ),
    SubrDefinition::new(
        c"add-text-properties",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0338 as *const std::ffi::c_void,
        338,
    ),
    SubrDefinition::new(
        c"previous-single-property-change",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0339 as *const std::ffi::c_void,
        339,
    ),
    SubrDefinition::new(
        c"previous-property-change",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0340 as *const std::ffi::c_void,
        340,
    ),
    SubrDefinition::new(
        c"next-single-property-change",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0341 as *const std::ffi::c_void,
        341,
    ),
    SubrDefinition::new(
        c"next-property-change",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0342 as *const std::ffi::c_void,
        342,
    ),
    SubrDefinition::new(
        c"previous-single-char-property-change",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0343 as *const std::ffi::c_void,
        343,
    ),
    SubrDefinition::new(
        c"next-single-char-property-change",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0344 as *const std::ffi::c_void,
        344,
    ),
    SubrDefinition::new(
        c"previous-char-property-change",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0345 as *const std::ffi::c_void,
        345,
    ),
    SubrDefinition::new(
        c"next-char-property-change",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0346 as *const std::ffi::c_void,
        346,
    ),
    SubrDefinition::new(
        c"get-char-property-and-overlay",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0347 as *const std::ffi::c_void,
        347,
    ),
    SubrDefinition::new(
        c"get-char-property",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0348 as *const std::ffi::c_void,
        348,
    ),
    SubrDefinition::new(
        c"get-text-property",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0349 as *const std::ffi::c_void,
        349,
    ),
    SubrDefinition::new(
        c"text-properties-at",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0350 as *const std::ffi::c_void,
        350,
    ),
    SubrDefinition::new(
        c"play-sound-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0351 as *const std::ffi::c_void,
        351,
    ),
    SubrDefinition::new(
        c"treesit-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0352 as *const std::ffi::c_void,
        352,
    ),
    SubrDefinition::new(
        c"treesit-subtree-stat",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0353 as *const std::ffi::c_void,
        353,
    ),
    SubrDefinition::new(
        c"treesit-node-match-p",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0354 as *const std::ffi::c_void,
        354,
    ),
    SubrDefinition::new(
        c"treesit-induce-sparse-tree",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0355 as *const std::ffi::c_void,
        355,
    ),
    SubrDefinition::new(
        c"treesit-search-forward",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0356 as *const std::ffi::c_void,
        356,
    ),
    SubrDefinition::new(
        c"treesit-search-subtree",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0357 as *const std::ffi::c_void,
        357,
    ),
    SubrDefinition::new(
        c"treesit-query-capture",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0358 as *const std::ffi::c_void,
        358,
    ),
    SubrDefinition::new(
        c"treesit-query-compile",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0359 as *const std::ffi::c_void,
        359,
    ),
    SubrDefinition::new(
        c"treesit-query-expand",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0360 as *const std::ffi::c_void,
        360,
    ),
    SubrDefinition::new(
        c"treesit-pattern-expand",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0361 as *const std::ffi::c_void,
        361,
    ),
    SubrDefinition::new(
        c"treesit-node-eq",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0362 as *const std::ffi::c_void,
        362,
    ),
    SubrDefinition::new(
        c"treesit-node-descendant-for-range",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0363 as *const std::ffi::c_void,
        363,
    ),
    SubrDefinition::new(
        c"treesit-node-first-child-for-pos",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0364 as *const std::ffi::c_void,
        364,
    ),
    SubrDefinition::new(
        c"treesit-node-prev-sibling",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0365 as *const std::ffi::c_void,
        365,
    ),
    SubrDefinition::new(
        c"treesit-node-next-sibling",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0366 as *const std::ffi::c_void,
        366,
    ),
    SubrDefinition::new(
        c"treesit-node-child-by-field-name",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0367 as *const std::ffi::c_void,
        367,
    ),
    SubrDefinition::new(
        c"treesit-node-child-count",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0368 as *const std::ffi::c_void,
        368,
    ),
    SubrDefinition::new(
        c"treesit-node-field-name-for-child",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0369 as *const std::ffi::c_void,
        369,
    ),
    SubrDefinition::new(
        c"treesit-node-check",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0370 as *const std::ffi::c_void,
        370,
    ),
    SubrDefinition::new(
        c"treesit-node-child",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0371 as *const std::ffi::c_void,
        371,
    ),
    SubrDefinition::new(
        c"treesit-node-parent",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0372 as *const std::ffi::c_void,
        372,
    ),
    SubrDefinition::new(
        c"treesit-node-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0373 as *const std::ffi::c_void,
        373,
    ),
    SubrDefinition::new(
        c"treesit-node-end",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0374 as *const std::ffi::c_void,
        374,
    ),
    SubrDefinition::new(
        c"treesit-node-start",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0375 as *const std::ffi::c_void,
        375,
    ),
    SubrDefinition::new(
        c"treesit-node-type",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0376 as *const std::ffi::c_void,
        376,
    ),
    SubrDefinition::new(
        c"treesit-parser-remove-notifier",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0377 as *const std::ffi::c_void,
        377,
    ),
    SubrDefinition::new(
        c"treesit-parser-add-notifier",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0378 as *const std::ffi::c_void,
        378,
    ),
    SubrDefinition::new(
        c"treesit-parser-notifiers",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0379 as *const std::ffi::c_void,
        379,
    ),
    SubrDefinition::new(
        c"treesit-parser-included-ranges",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0380 as *const std::ffi::c_void,
        380,
    ),
    SubrDefinition::new(
        c"treesit-parser-set-included-ranges",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0381 as *const std::ffi::c_void,
        381,
    ),
    SubrDefinition::new(
        c"treesit-parser-root-node",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0382 as *const std::ffi::c_void,
        382,
    ),
    SubrDefinition::new(
        c"treesit-parser-tag",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0383 as *const std::ffi::c_void,
        383,
    ),
    SubrDefinition::new(
        c"treesit-parser-language",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0384 as *const std::ffi::c_void,
        384,
    ),
    SubrDefinition::new(
        c"treesit-parser-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0385 as *const std::ffi::c_void,
        385,
    ),
    SubrDefinition::new(
        c"treesit-parser-list",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0386 as *const std::ffi::c_void,
        386,
    ),
    SubrDefinition::new(
        c"treesit-parser-delete",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0387 as *const std::ffi::c_void,
        387,
    ),
    SubrDefinition::new(
        c"treesit-parser-create",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0388 as *const std::ffi::c_void,
        388,
    ),
    SubrDefinition::new(
        c"treesit-node-parser",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0389 as *const std::ffi::c_void,
        389,
    ),
    SubrDefinition::new(
        c"treesit-query-language",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0390 as *const std::ffi::c_void,
        390,
    ),
    SubrDefinition::new(
        c"treesit-query-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0391 as *const std::ffi::c_void,
        391,
    ),
    SubrDefinition::new(
        c"treesit-compiled-query-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0392 as *const std::ffi::c_void,
        392,
    ),
    SubrDefinition::new(
        c"treesit-node-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0393 as *const std::ffi::c_void,
        393,
    ),
    SubrDefinition::new(
        c"treesit-parser-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0394 as *const std::ffi::c_void,
        394,
    ),
    SubrDefinition::new(
        c"treesit-language-abi-version",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0395 as *const std::ffi::c_void,
        395,
    ),
    SubrDefinition::new(
        c"treesit-library-abi-version",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0396 as *const std::ffi::c_void,
        396,
    ),
    SubrDefinition::new(
        c"treesit-language-available-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0397 as *const std::ffi::c_void,
        397,
    ),
    SubrDefinition::new(
        c"module-load",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0398 as *const std::ffi::c_void,
        398,
    ),
    SubrDefinition::new(
        c"undo-boundary",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0399 as *const std::ffi::c_void,
        399,
    ),
    SubrDefinition::new(
        c"tty--output-buffer-size",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0400 as *const std::ffi::c_void,
        400,
    ),
    SubrDefinition::new(
        c"tty--set-output-buffer-size",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0401 as *const std::ffi::c_void,
        401,
    ),
    SubrDefinition::new(
        c"resume-tty",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0402 as *const std::ffi::c_void,
        402,
    ),
    SubrDefinition::new(
        c"suspend-tty",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0403 as *const std::ffi::c_void,
        403,
    ),
    SubrDefinition::new(
        c"tty-top-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0404 as *const std::ffi::c_void,
        404,
    ),
    SubrDefinition::new(
        c"controlling-tty-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0405 as *const std::ffi::c_void,
        405,
    ),
    SubrDefinition::new(
        c"tty-type",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0406 as *const std::ffi::c_void,
        406,
    ),
    SubrDefinition::new(
        c"tty-no-underline",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0407 as *const std::ffi::c_void,
        407,
    ),
    SubrDefinition::new(
        c"tty-display-color-cells",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0408 as *const std::ffi::c_void,
        408,
    ),
    SubrDefinition::new(
        c"tty-display-color-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0409 as *const std::ffi::c_void,
        409,
    ),
    SubrDefinition::new(
        c"set-terminal-parameter",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0410 as *const std::ffi::c_void,
        410,
    ),
    SubrDefinition::new(
        c"terminal-parameter",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0411 as *const std::ffi::c_void,
        411,
    ),
    SubrDefinition::new(
        c"terminal-parameters",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0412 as *const std::ffi::c_void,
        412,
    ),
    SubrDefinition::new(
        c"terminal-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0413 as *const std::ffi::c_void,
        413,
    ),
    SubrDefinition::new(
        c"terminal-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0414 as *const std::ffi::c_void,
        414,
    ),
    SubrDefinition::new(
        c"terminal-live-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0415 as *const std::ffi::c_void,
        415,
    ),
    SubrDefinition::new(
        c"frame-terminal",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0416 as *const std::ffi::c_void,
        416,
    ),
    SubrDefinition::new(
        c"delete-terminal",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0417 as *const std::ffi::c_void,
        417,
    ),
    SubrDefinition::new(
        c"parse-partial-sexp",
        2,
        NativeMaxArgs::Fixed(6),
        native_subr_0418 as *const std::ffi::c_void,
        418,
    ),
    SubrDefinition::new(
        c"backward-prefix-chars",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0419 as *const std::ffi::c_void,
        419,
    ),
    SubrDefinition::new(
        c"scan-sexps",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0420 as *const std::ffi::c_void,
        420,
    ),
    SubrDefinition::new(
        c"scan-lists",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0421 as *const std::ffi::c_void,
        421,
    ),
    SubrDefinition::new(
        c"forward-comment",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0422 as *const std::ffi::c_void,
        422,
    ),
    SubrDefinition::new(
        c"skip-syntax-backward",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0423 as *const std::ffi::c_void,
        423,
    ),
    SubrDefinition::new(
        c"skip-syntax-forward",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0424 as *const std::ffi::c_void,
        424,
    ),
    SubrDefinition::new(
        c"skip-chars-backward",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0425 as *const std::ffi::c_void,
        425,
    ),
    SubrDefinition::new(
        c"skip-chars-forward",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0426 as *const std::ffi::c_void,
        426,
    ),
    SubrDefinition::new(
        c"forward-word",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0427 as *const std::ffi::c_void,
        427,
    ),
    SubrDefinition::new(
        c"internal-describe-syntax-value",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0428 as *const std::ffi::c_void,
        428,
    ),
    SubrDefinition::new(
        c"modify-syntax-entry",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0429 as *const std::ffi::c_void,
        429,
    ),
    SubrDefinition::new(
        c"string-to-syntax",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0430 as *const std::ffi::c_void,
        430,
    ),
    SubrDefinition::new(
        c"matching-paren",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0431 as *const std::ffi::c_void,
        431,
    ),
    SubrDefinition::new(
        c"syntax-class-to-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0432 as *const std::ffi::c_void,
        432,
    ),
    SubrDefinition::new(
        c"char-syntax",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0433 as *const std::ffi::c_void,
        433,
    ),
    SubrDefinition::new(
        c"set-syntax-table",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0434 as *const std::ffi::c_void,
        434,
    ),
    SubrDefinition::new(
        c"copy-syntax-table",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0435 as *const std::ffi::c_void,
        435,
    ),
    SubrDefinition::new(
        c"standard-syntax-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0436 as *const std::ffi::c_void,
        436,
    ),
    SubrDefinition::new(
        c"syntax-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0437 as *const std::ffi::c_void,
        437,
    ),
    SubrDefinition::new(
        c"syntax-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0438 as *const std::ffi::c_void,
        438,
    ),
    SubrDefinition::new(
        c"reconsider-frame-fonts",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0439 as *const std::ffi::c_void,
        439,
    ),
    SubrDefinition::new(
        c"x-parse-geometry",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0440 as *const std::ffi::c_void,
        440,
    ),
    SubrDefinition::new(
        c"x-get-resource",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0441 as *const std::ffi::c_void,
        441,
    ),
    SubrDefinition::new(
        c"frame-scale-factor",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0442 as *const std::ffi::c_void,
        442,
    ),
    SubrDefinition::new(
        c"set-frame-window-state-change",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0443 as *const std::ffi::c_void,
        443,
    ),
    SubrDefinition::new(
        c"frame-window-state-change",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0444 as *const std::ffi::c_void,
        444,
    ),
    SubrDefinition::new(
        c"frame--set-was-invisible",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0445 as *const std::ffi::c_void,
        445,
    ),
    SubrDefinition::new(
        c"frame-pointer-visible-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0446 as *const std::ffi::c_void,
        446,
    ),
    SubrDefinition::new(
        c"set-frame-position",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0447 as *const std::ffi::c_void,
        447,
    ),
    SubrDefinition::new(
        c"frame-position",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0448 as *const std::ffi::c_void,
        448,
    ),
    SubrDefinition::new(
        c"set-frame-size",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0449 as *const std::ffi::c_void,
        449,
    ),
    SubrDefinition::new(
        c"set-frame-width",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0450 as *const std::ffi::c_void,
        450,
    ),
    SubrDefinition::new(
        c"set-frame-height",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0451 as *const std::ffi::c_void,
        451,
    ),
    SubrDefinition::new(
        c"tool-bar-pixel-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0452 as *const std::ffi::c_void,
        452,
    ),
    SubrDefinition::new(
        c"frame-bottom-divider-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0453 as *const std::ffi::c_void,
        453,
    ),
    SubrDefinition::new(
        c"frame-right-divider-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0454 as *const std::ffi::c_void,
        454,
    ),
    SubrDefinition::new(
        c"frame-internal-border-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0455 as *const std::ffi::c_void,
        455,
    ),
    SubrDefinition::new(
        c"frame-child-frame-border-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0456 as *const std::ffi::c_void,
        456,
    ),
    SubrDefinition::new(
        c"frame-fringe-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0457 as *const std::ffi::c_void,
        457,
    ),
    SubrDefinition::new(
        c"frame-scroll-bar-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0458 as *const std::ffi::c_void,
        458,
    ),
    SubrDefinition::new(
        c"frame-scroll-bar-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0459 as *const std::ffi::c_void,
        459,
    ),
    SubrDefinition::new(
        c"frame-text-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0460 as *const std::ffi::c_void,
        460,
    ),
    SubrDefinition::new(
        c"frame-text-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0461 as *const std::ffi::c_void,
        461,
    ),
    SubrDefinition::new(
        c"frame-total-lines",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0462 as *const std::ffi::c_void,
        462,
    ),
    SubrDefinition::new(
        c"frame-total-cols",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0463 as *const std::ffi::c_void,
        463,
    ),
    SubrDefinition::new(
        c"frame-text-lines",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0464 as *const std::ffi::c_void,
        464,
    ),
    SubrDefinition::new(
        c"frame-text-cols",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0465 as *const std::ffi::c_void,
        465,
    ),
    SubrDefinition::new(
        c"frame-native-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0466 as *const std::ffi::c_void,
        466,
    ),
    SubrDefinition::new(
        c"frame-native-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0467 as *const std::ffi::c_void,
        467,
    ),
    SubrDefinition::new(
        c"frame-char-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0468 as *const std::ffi::c_void,
        468,
    ),
    SubrDefinition::new(
        c"frame-char-height",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0469 as *const std::ffi::c_void,
        469,
    ),
    SubrDefinition::new(
        c"modify-frame-parameters",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0470 as *const std::ffi::c_void,
        470,
    ),
    SubrDefinition::new(
        c"frame-parameter",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0471 as *const std::ffi::c_void,
        471,
    ),
    SubrDefinition::new(
        c"frame-parameters",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0472 as *const std::ffi::c_void,
        472,
    ),
    SubrDefinition::new(
        c"frame-focus",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0473 as *const std::ffi::c_void,
        473,
    ),
    SubrDefinition::new(
        c"redirect-frame-focus",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0474 as *const std::ffi::c_void,
        474,
    ),
    SubrDefinition::new(
        c"frame-after-make-frame",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0475 as *const std::ffi::c_void,
        475,
    ),
    SubrDefinition::new(
        c"x-focus-frame",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0476 as *const std::ffi::c_void,
        476,
    ),
    SubrDefinition::new(
        c"lower-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0477 as *const std::ffi::c_void,
        477,
    ),
    SubrDefinition::new(
        c"raise-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0478 as *const std::ffi::c_void,
        478,
    ),
    SubrDefinition::new(
        c"visible-frame-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0479 as *const std::ffi::c_void,
        479,
    ),
    SubrDefinition::new(
        c"frame-visible-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0480 as *const std::ffi::c_void,
        480,
    ),
    SubrDefinition::new(
        c"iconify-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0481 as *const std::ffi::c_void,
        481,
    ),
    SubrDefinition::new(
        c"make-frame-invisible",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0482 as *const std::ffi::c_void,
        482,
    ),
    SubrDefinition::new(
        c"make-frame-visible",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0483 as *const std::ffi::c_void,
        483,
    ),
    SubrDefinition::new(
        c"set-mouse-pixel-position",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0484 as *const std::ffi::c_void,
        484,
    ),
    SubrDefinition::new(
        c"set-mouse-position",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0485 as *const std::ffi::c_void,
        485,
    ),
    SubrDefinition::new(
        c"mouse-pixel-position",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0486 as *const std::ffi::c_void,
        486,
    ),
    SubrDefinition::new(
        c"mouse-position",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0487 as *const std::ffi::c_void,
        487,
    ),
    SubrDefinition::new(
        c"delete-frame",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0488 as *const std::ffi::c_void,
        488,
    ),
    SubrDefinition::new(
        c"last-nonminibuffer-frame",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0489 as *const std::ffi::c_void,
        489,
    ),
    SubrDefinition::new(
        c"previous-frame",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0490 as *const std::ffi::c_void,
        490,
    ),
    SubrDefinition::new(
        c"next-frame",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0491 as *const std::ffi::c_void,
        491,
    ),
    SubrDefinition::new(
        c"frame-ancestor-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0492 as *const std::ffi::c_void,
        492,
    ),
    SubrDefinition::new(
        c"frame-parent",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0493 as *const std::ffi::c_void,
        493,
    ),
    SubrDefinition::new(
        c"frame-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0494 as *const std::ffi::c_void,
        494,
    ),
    SubrDefinition::new(
        c"old-selected-frame",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0495 as *const std::ffi::c_void,
        495,
    ),
    SubrDefinition::new(
        c"selected-frame",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_selected_frame as *const std::ffi::c_void,
        496,
    ),
    SubrDefinition::new(
        c"handle-switch-frame",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0497 as *const std::ffi::c_void,
        497,
    ),
    SubrDefinition::new(
        c"select-frame",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0498 as *const std::ffi::c_void,
        498,
    ),
    SubrDefinition::new(
        c"make-terminal-frame",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0499 as *const std::ffi::c_void,
        499,
    ),
    SubrDefinition::new(
        c"frame-windows-min-size",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_0500 as *const std::ffi::c_void,
        500,
    ),
    SubrDefinition::new(
        c"window-system",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0501 as *const std::ffi::c_void,
        501,
    ),
    SubrDefinition::new(
        c"frame-live-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0502 as *const std::ffi::c_void,
        502,
    ),
    SubrDefinition::new(
        c"framep",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0503 as *const std::ffi::c_void,
        503,
    ),
    SubrDefinition::new(
        c"set-time-zone-rule",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0504 as *const std::ffi::c_void,
        504,
    ),
    SubrDefinition::new(
        c"current-time-zone",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0505 as *const std::ffi::c_void,
        505,
    ),
    SubrDefinition::new(
        c"current-time-string",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0506 as *const std::ffi::c_void,
        506,
    ),
    SubrDefinition::new(
        c"encode-time",
        1,
        NativeMaxArgs::Many,
        native_subr_0507 as *const std::ffi::c_void,
        507,
    ),
    SubrDefinition::new(
        c"decode-time",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0508 as *const std::ffi::c_void,
        508,
    ),
    SubrDefinition::new(
        c"float-time",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0509 as *const std::ffi::c_void,
        509,
    ),
    SubrDefinition::new(
        c"format-time-string",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0510 as *const std::ffi::c_void,
        510,
    ),
    SubrDefinition::new(
        c"time-equal-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0511 as *const std::ffi::c_void,
        511,
    ),
    SubrDefinition::new(
        c"time-less-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0512 as *const std::ffi::c_void,
        512,
    ),
    SubrDefinition::new(
        c"time-subtract",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0513 as *const std::ffi::c_void,
        513,
    ),
    SubrDefinition::new(
        c"time-add",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0514 as *const std::ffi::c_void,
        514,
    ),
    SubrDefinition::new(
        c"time-convert",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0515 as *const std::ffi::c_void,
        515,
    ),
    SubrDefinition::new(
        c"current-cpu-time",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0516 as *const std::ffi::c_void,
        516,
    ),
    SubrDefinition::new(
        c"current-time",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0517 as *const std::ffi::c_void,
        517,
    ),
    SubrDefinition::new(
        c"get-internal-run-time",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0518 as *const std::ffi::c_void,
        518,
    ),
    SubrDefinition::new(
        c"re--describe-compiled",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0519 as *const std::ffi::c_void,
        519,
    ),
    SubrDefinition::new(
        c"newline-cache-check",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0520 as *const std::ffi::c_void,
        520,
    ),
    SubrDefinition::new(
        c"regexp-quote",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0521 as *const std::ffi::c_void,
        521,
    ),
    SubrDefinition::new(
        c"match-data--translate",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0522 as *const std::ffi::c_void,
        522,
    ),
    SubrDefinition::new(
        c"set-match-data",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0523 as *const std::ffi::c_void,
        523,
    ),
    SubrDefinition::new(
        c"match-data",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0524 as *const std::ffi::c_void,
        524,
    ),
    SubrDefinition::new(
        c"match-end",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0525 as *const std::ffi::c_void,
        525,
    ),
    SubrDefinition::new(
        c"match-beginning",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0526 as *const std::ffi::c_void,
        526,
    ),
    SubrDefinition::new(
        c"replace-match",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_0527 as *const std::ffi::c_void,
        527,
    ),
    SubrDefinition::new(
        c"posix-search-backward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0528 as *const std::ffi::c_void,
        528,
    ),
    SubrDefinition::new(
        c"posix-search-forward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0529 as *const std::ffi::c_void,
        529,
    ),
    SubrDefinition::new(
        c"re-search-backward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0530 as *const std::ffi::c_void,
        530,
    ),
    SubrDefinition::new(
        c"re-search-forward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0531 as *const std::ffi::c_void,
        531,
    ),
    SubrDefinition::new(
        c"search-backward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0532 as *const std::ffi::c_void,
        532,
    ),
    SubrDefinition::new(
        c"search-forward",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0533 as *const std::ffi::c_void,
        533,
    ),
    SubrDefinition::new(
        c"posix-string-match",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0534 as *const std::ffi::c_void,
        534,
    ),
    SubrDefinition::new(
        c"string-match",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0535 as *const std::ffi::c_void,
        535,
    ),
    SubrDefinition::new(
        c"posix-looking-at",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0536 as *const std::ffi::c_void,
        536,
    ),
    SubrDefinition::new(
        c"looking-at",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0537 as *const std::ffi::c_void,
        537,
    ),
    SubrDefinition::new(
        c"signal-names",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0538 as *const std::ffi::c_void,
        538,
    ),
    SubrDefinition::new(
        c"num-processors",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0539 as *const std::ffi::c_void,
        539,
    ),
    SubrDefinition::new(
        c"process-attributes",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0540 as *const std::ffi::c_void,
        540,
    ),
    SubrDefinition::new(
        c"list-system-processes",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0541 as *const std::ffi::c_void,
        541,
    ),
    SubrDefinition::new(
        c"process-inherit-coding-system-flag",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0542 as *const std::ffi::c_void,
        542,
    ),
    SubrDefinition::new(
        c"get-buffer-process",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0543 as *const std::ffi::c_void,
        543,
    ),
    SubrDefinition::new(
        c"process-coding-system",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0544 as *const std::ffi::c_void,
        544,
    ),
    SubrDefinition::new(
        c"set-process-coding-system",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0545 as *const std::ffi::c_void,
        545,
    ),
    SubrDefinition::new(
        c"internal-default-process-filter",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0546 as *const std::ffi::c_void,
        546,
    ),
    SubrDefinition::new(
        c"internal-default-process-sentinel",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0547 as *const std::ffi::c_void,
        547,
    ),
    SubrDefinition::new(
        c"process-type",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0548 as *const std::ffi::c_void,
        548,
    ),
    SubrDefinition::new(
        c"waiting-for-user-input-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0549 as *const std::ffi::c_void,
        549,
    ),
    SubrDefinition::new(
        c"signal-process",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0550 as *const std::ffi::c_void,
        550,
    ),
    SubrDefinition::new(
        c"internal-default-signal-process",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0551 as *const std::ffi::c_void,
        551,
    ),
    SubrDefinition::new(
        c"process-send-eof",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0552 as *const std::ffi::c_void,
        552,
    ),
    SubrDefinition::new(
        c"process-running-child-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0553 as *const std::ffi::c_void,
        553,
    ),
    SubrDefinition::new(
        c"continue-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0554 as *const std::ffi::c_void,
        554,
    ),
    SubrDefinition::new(
        c"stop-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0555 as *const std::ffi::c_void,
        555,
    ),
    SubrDefinition::new(
        c"quit-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0556 as *const std::ffi::c_void,
        556,
    ),
    SubrDefinition::new(
        c"kill-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0557 as *const std::ffi::c_void,
        557,
    ),
    SubrDefinition::new(
        c"interrupt-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0558 as *const std::ffi::c_void,
        558,
    ),
    SubrDefinition::new(
        c"internal-default-interrupt-process",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0559 as *const std::ffi::c_void,
        559,
    ),
    SubrDefinition::new(
        c"process-send-string",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0560 as *const std::ffi::c_void,
        560,
    ),
    SubrDefinition::new(
        c"process-send-region",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0561 as *const std::ffi::c_void,
        561,
    ),
    SubrDefinition::new(
        c"accept-process-output",
        0,
        NativeMaxArgs::Fixed(4),
        native_subr_0562 as *const std::ffi::c_void,
        562,
    ),
    SubrDefinition::new(
        c"set-process-datagram-address",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0563 as *const std::ffi::c_void,
        563,
    ),
    SubrDefinition::new(
        c"process-datagram-address",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0564 as *const std::ffi::c_void,
        564,
    ),
    SubrDefinition::new(
        c"network-interface-info",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0565 as *const std::ffi::c_void,
        565,
    ),
    SubrDefinition::new(
        c"network-interface-list",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0566 as *const std::ffi::c_void,
        566,
    ),
    SubrDefinition::new(
        c"network-lookup-address-info",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0567 as *const std::ffi::c_void,
        567,
    ),
    SubrDefinition::new(
        c"format-network-address",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0568 as *const std::ffi::c_void,
        568,
    ),
    SubrDefinition::new(
        c"make-network-process",
        0,
        NativeMaxArgs::Many,
        native_subr_0569 as *const std::ffi::c_void,
        569,
    ),
    SubrDefinition::new(
        c"set-network-process-option",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0570 as *const std::ffi::c_void,
        570,
    ),
    SubrDefinition::new(
        c"make-serial-process",
        0,
        NativeMaxArgs::Many,
        native_subr_0571 as *const std::ffi::c_void,
        571,
    ),
    SubrDefinition::new(
        c"serial-process-configure",
        0,
        NativeMaxArgs::Many,
        native_subr_0572 as *const std::ffi::c_void,
        572,
    ),
    SubrDefinition::new(
        c"make-pipe-process",
        0,
        NativeMaxArgs::Many,
        native_subr_0573 as *const std::ffi::c_void,
        573,
    ),
    SubrDefinition::new(
        c"make-process",
        0,
        NativeMaxArgs::Many,
        native_subr_0574 as *const std::ffi::c_void,
        574,
    ),
    SubrDefinition::new(
        c"process-list",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0575 as *const std::ffi::c_void,
        575,
    ),
    SubrDefinition::new(
        c"set-process-plist",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0576 as *const std::ffi::c_void,
        576,
    ),
    SubrDefinition::new(
        c"process-plist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0577 as *const std::ffi::c_void,
        577,
    ),
    SubrDefinition::new(
        c"process-contact",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0578 as *const std::ffi::c_void,
        578,
    ),
    SubrDefinition::new(
        c"process-query-on-exit-flag",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0579 as *const std::ffi::c_void,
        579,
    ),
    SubrDefinition::new(
        c"set-process-query-on-exit-flag",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0580 as *const std::ffi::c_void,
        580,
    ),
    SubrDefinition::new(
        c"set-process-inherit-coding-system-flag",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0581 as *const std::ffi::c_void,
        581,
    ),
    SubrDefinition::new(
        c"set-process-window-size",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0582 as *const std::ffi::c_void,
        582,
    ),
    SubrDefinition::new(
        c"process-thread",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0583 as *const std::ffi::c_void,
        583,
    ),
    SubrDefinition::new(
        c"set-process-thread",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0584 as *const std::ffi::c_void,
        584,
    ),
    SubrDefinition::new(
        c"process-sentinel",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0585 as *const std::ffi::c_void,
        585,
    ),
    SubrDefinition::new(
        c"set-process-sentinel",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0586 as *const std::ffi::c_void,
        586,
    ),
    SubrDefinition::new(
        c"process-filter",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0587 as *const std::ffi::c_void,
        587,
    ),
    SubrDefinition::new(
        c"set-process-filter",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0588 as *const std::ffi::c_void,
        588,
    ),
    SubrDefinition::new(
        c"process-mark",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0589 as *const std::ffi::c_void,
        589,
    ),
    SubrDefinition::new(
        c"process-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0590 as *const std::ffi::c_void,
        590,
    ),
    SubrDefinition::new(
        c"set-process-buffer",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0591 as *const std::ffi::c_void,
        591,
    ),
    SubrDefinition::new(
        c"process-command",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0592 as *const std::ffi::c_void,
        592,
    ),
    SubrDefinition::new(
        c"process-tty-name",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0593 as *const std::ffi::c_void,
        593,
    ),
    SubrDefinition::new(
        c"process-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0594 as *const std::ffi::c_void,
        594,
    ),
    SubrDefinition::new(
        c"process-id",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0595 as *const std::ffi::c_void,
        595,
    ),
    SubrDefinition::new(
        c"process-exit-status",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0596 as *const std::ffi::c_void,
        596,
    ),
    SubrDefinition::new(
        c"process-status",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0597 as *const std::ffi::c_void,
        597,
    ),
    SubrDefinition::new(
        c"delete-process",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0598 as *const std::ffi::c_void,
        598,
    ),
    SubrDefinition::new(
        c"get-process",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0599 as *const std::ffi::c_void,
        599,
    ),
    SubrDefinition::new(
        c"processp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0600 as *const std::ffi::c_void,
        600,
    ),
    SubrDefinition::new(
        c"completing-read",
        2,
        NativeMaxArgs::Fixed(8),
        native_subr_0601 as *const std::ffi::c_void,
        601,
    ),
    SubrDefinition::new(
        c"assoc-string",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0602 as *const std::ffi::c_void,
        602,
    ),
    SubrDefinition::new(
        c"test-completion",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0603 as *const std::ffi::c_void,
        603,
    ),
    SubrDefinition::new(
        c"all-completions",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0604 as *const std::ffi::c_void,
        604,
    ),
    SubrDefinition::new(
        c"try-completion",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0605 as *const std::ffi::c_void,
        605,
    ),
    SubrDefinition::new(
        c"minibuffer-contents-no-properties",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0606 as *const std::ffi::c_void,
        606,
    ),
    SubrDefinition::new(
        c"minibuffer-contents",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0607 as *const std::ffi::c_void,
        607,
    ),
    SubrDefinition::new(
        c"minibuffer-prompt-end",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0608 as *const std::ffi::c_void,
        608,
    ),
    SubrDefinition::new(
        c"abort-minibuffers",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0609 as *const std::ffi::c_void,
        609,
    ),
    SubrDefinition::new(
        c"minibuffer-innermost-command-loop-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0610 as *const std::ffi::c_void,
        610,
    ),
    SubrDefinition::new(
        c"innermost-minibuffer-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0611 as *const std::ffi::c_void,
        611,
    ),
    SubrDefinition::new(
        c"minibufferp",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0612 as *const std::ffi::c_void,
        612,
    ),
    SubrDefinition::new(
        c"minibuffer-prompt",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0613 as *const std::ffi::c_void,
        613,
    ),
    SubrDefinition::new(
        c"minibuffer-depth",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0614 as *const std::ffi::c_void,
        614,
    ),
    SubrDefinition::new(
        c"read-buffer",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_0615 as *const std::ffi::c_void,
        615,
    ),
    SubrDefinition::new(
        c"internal-complete-buffer",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0616 as *const std::ffi::c_void,
        616,
    ),
    SubrDefinition::new(
        c"read-variable",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0617 as *const std::ffi::c_void,
        617,
    ),
    SubrDefinition::new(
        c"read-command",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0618 as *const std::ffi::c_void,
        618,
    ),
    SubrDefinition::new(
        c"read-string",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_0619 as *const std::ffi::c_void,
        619,
    ),
    SubrDefinition::new(
        c"read-from-minibuffer",
        1,
        NativeMaxArgs::Fixed(7),
        native_subr_0620 as *const std::ffi::c_void,
        620,
    ),
    SubrDefinition::new(
        c"set-minibuffer-window",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0621 as *const std::ffi::c_void,
        621,
    ),
    SubrDefinition::new(
        c"active-minibuffer-window",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0622 as *const std::ffi::c_void,
        622,
    ),
    SubrDefinition::new(
        c"set-marker-insertion-type",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0623 as *const std::ffi::c_void,
        623,
    ),
    SubrDefinition::new(
        c"marker-insertion-type",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0624 as *const std::ffi::c_void,
        624,
    ),
    SubrDefinition::new(
        c"copy-marker",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0625 as *const std::ffi::c_void,
        625,
    ),
    SubrDefinition::new(
        c"set-marker",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0626 as *const std::ffi::c_void,
        626,
    ),
    SubrDefinition::new(
        c"marker-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0627 as *const std::ffi::c_void,
        627,
    ),
    SubrDefinition::new(
        c"marker-last-position",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0628 as *const std::ffi::c_void,
        628,
    ),
    SubrDefinition::new(
        c"marker-position",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0629 as *const std::ffi::c_void,
        629,
    ),
    SubrDefinition::new(
        c"store-kbd-macro-event",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0630 as *const std::ffi::c_void,
        630,
    ),
    SubrDefinition::new(
        c"cancel-kbd-macro-events",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0631 as *const std::ffi::c_void,
        631,
    ),
    SubrDefinition::new(
        c"execute-kbd-macro",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0632 as *const std::ffi::c_void,
        632,
    ),
    SubrDefinition::new(
        c"call-last-kbd-macro",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0633 as *const std::ffi::c_void,
        633,
    ),
    SubrDefinition::new(
        c"end-kbd-macro",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0634 as *const std::ffi::c_void,
        634,
    ),
    SubrDefinition::new(
        c"start-kbd-macro",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0635 as *const std::ffi::c_void,
        635,
    ),
    SubrDefinition::new(
        c"combine-after-change-execute",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0636 as *const std::ffi::c_void,
        636,
    ),
    SubrDefinition::new(
        c"compute-motion",
        7,
        NativeMaxArgs::Fixed(7),
        native_subr_0637 as *const std::ffi::c_void,
        637,
    ),
    SubrDefinition::new(
        c"vertical-motion",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0638 as *const std::ffi::c_void,
        638,
    ),
    SubrDefinition::new(
        c"line-number-display-width",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0639 as *const std::ffi::c_void,
        639,
    ),
    SubrDefinition::new(
        c"move-to-column",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0640 as *const std::ffi::c_void,
        640,
    ),
    SubrDefinition::new(
        c"current-column",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0641 as *const std::ffi::c_void,
        641,
    ),
    SubrDefinition::new(
        c"indent-to",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0642 as *const std::ffi::c_void,
        642,
    ),
    SubrDefinition::new(
        c"current-indentation",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0643 as *const std::ffi::c_void,
        643,
    ),
    SubrDefinition::new(
        c"file-locked-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0644 as *const std::ffi::c_void,
        644,
    ),
    SubrDefinition::new(
        c"unlock-buffer",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0645 as *const std::ffi::c_void,
        645,
    ),
    SubrDefinition::new(
        c"lock-buffer",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0646 as *const std::ffi::c_void,
        646,
    ),
    SubrDefinition::new(
        c"unlock-file",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0647 as *const std::ffi::c_void,
        647,
    ),
    SubrDefinition::new(
        c"lock-file",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0648 as *const std::ffi::c_void,
        648,
    ),
    SubrDefinition::new(
        c"daemon-initialized",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0649 as *const std::ffi::c_void,
        649,
    ),
    SubrDefinition::new(
        c"daemonp",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0650 as *const std::ffi::c_void,
        650,
    ),
    SubrDefinition::new(
        c"invocation-directory",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0651 as *const std::ffi::c_void,
        651,
    ),
    SubrDefinition::new(
        c"invocation-name",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0652 as *const std::ffi::c_void,
        652,
    ),
    SubrDefinition::new(
        c"kill-emacs",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0653 as *const std::ffi::c_void,
        653,
    ),
    SubrDefinition::new(
        c"transpose-regions",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0654 as *const std::ffi::c_void,
        654,
    ),
    SubrDefinition::new(
        c"save-restriction",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0655 as *const std::ffi::c_void,
        655,
    ),
    SubrDefinition::new(
        c"internal--labeled-widen",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0656 as *const std::ffi::c_void,
        656,
    ),
    SubrDefinition::new(
        c"internal--labeled-narrow-to-region",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0657 as *const std::ffi::c_void,
        657,
    ),
    SubrDefinition::new(
        c"narrow-to-region",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0658 as *const std::ffi::c_void,
        658,
    ),
    SubrDefinition::new(
        c"widen",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0659 as *const std::ffi::c_void,
        659,
    ),
    SubrDefinition::new(
        c"delete-and-extract-region",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0660 as *const std::ffi::c_void,
        660,
    ),
    SubrDefinition::new(
        c"delete-region",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0661 as *const std::ffi::c_void,
        661,
    ),
    SubrDefinition::new(
        c"translate-region-internal",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0662 as *const std::ffi::c_void,
        662,
    ),
    SubrDefinition::new(
        c"subst-char-in-region",
        4,
        NativeMaxArgs::Fixed(5),
        native_subr_0663 as *const std::ffi::c_void,
        663,
    ),
    SubrDefinition::new(
        c"replace-buffer-contents",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0664 as *const std::ffi::c_void,
        664,
    ),
    SubrDefinition::new(
        c"compare-buffer-substrings",
        6,
        NativeMaxArgs::Fixed(6),
        native_subr_0665 as *const std::ffi::c_void,
        665,
    ),
    SubrDefinition::new(
        c"insert-buffer-substring",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0666 as *const std::ffi::c_void,
        666,
    ),
    SubrDefinition::new(
        c"format-message",
        1,
        NativeMaxArgs::Many,
        native_subr_0667 as *const std::ffi::c_void,
        667,
    ),
    SubrDefinition::new(
        c"format",
        1,
        NativeMaxArgs::Many,
        native_subr_0668 as *const std::ffi::c_void,
        668,
    ),
    SubrDefinition::new(
        c"current-message",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0669 as *const std::ffi::c_void,
        669,
    ),
    SubrDefinition::new(
        c"message-or-box",
        1,
        NativeMaxArgs::Many,
        native_subr_0670 as *const std::ffi::c_void,
        670,
    ),
    SubrDefinition::new(
        c"message-box",
        1,
        NativeMaxArgs::Many,
        native_subr_0671 as *const std::ffi::c_void,
        671,
    ),
    SubrDefinition::new(
        c"message",
        1,
        NativeMaxArgs::Many,
        native_subr_0672 as *const std::ffi::c_void,
        672,
    ),
    SubrDefinition::new(
        c"system-name",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0673 as *const std::ffi::c_void,
        673,
    ),
    SubrDefinition::new(
        c"emacs-pid",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0674 as *const std::ffi::c_void,
        674,
    ),
    SubrDefinition::new(
        c"user-full-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0675 as *const std::ffi::c_void,
        675,
    ),
    SubrDefinition::new(
        c"group-real-gid",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0676 as *const std::ffi::c_void,
        676,
    ),
    SubrDefinition::new(
        c"group-gid",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0677 as *const std::ffi::c_void,
        677,
    ),
    SubrDefinition::new(
        c"user-real-uid",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0678 as *const std::ffi::c_void,
        678,
    ),
    SubrDefinition::new(
        c"user-uid",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0679 as *const std::ffi::c_void,
        679,
    ),
    SubrDefinition::new(
        c"user-real-login-name",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0680 as *const std::ffi::c_void,
        680,
    ),
    SubrDefinition::new(
        c"group-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0681 as *const std::ffi::c_void,
        681,
    ),
    SubrDefinition::new(
        c"user-login-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0682 as *const std::ffi::c_void,
        682,
    ),
    SubrDefinition::new(
        c"ngettext",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0683 as *const std::ffi::c_void,
        683,
    ),
    SubrDefinition::new(
        c"insert-byte",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0684 as *const std::ffi::c_void,
        684,
    ),
    SubrDefinition::new(
        c"insert-char",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0685 as *const std::ffi::c_void,
        685,
    ),
    SubrDefinition::new(
        c"insert-before-markers-and-inherit",
        0,
        NativeMaxArgs::Many,
        native_subr_0686 as *const std::ffi::c_void,
        686,
    ),
    SubrDefinition::new(
        c"insert-and-inherit",
        0,
        NativeMaxArgs::Many,
        native_subr_0687 as *const std::ffi::c_void,
        687,
    ),
    SubrDefinition::new(
        c"insert-before-markers",
        0,
        NativeMaxArgs::Many,
        native_subr_0688 as *const std::ffi::c_void,
        688,
    ),
    SubrDefinition::new(
        c"insert",
        0,
        NativeMaxArgs::Many,
        native_subr_0689 as *const std::ffi::c_void,
        689,
    ),
    SubrDefinition::new(
        c"char-before",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0690 as *const std::ffi::c_void,
        690,
    ),
    SubrDefinition::new(
        c"char-after",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0691 as *const std::ffi::c_void,
        691,
    ),
    SubrDefinition::new(
        c"preceding-char",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_preceding_char as *const std::ffi::c_void,
        692,
    ),
    SubrDefinition::new(
        c"following-char",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_following_char as *const std::ffi::c_void,
        693,
    ),
    SubrDefinition::new(
        c"eolp",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_eolp as *const std::ffi::c_void,
        694,
    ),
    SubrDefinition::new(
        c"bolp",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_bolp as *const std::ffi::c_void,
        695,
    ),
    SubrDefinition::new(
        c"eobp",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_eobp as *const std::ffi::c_void,
        696,
    ),
    SubrDefinition::new(
        c"bobp",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_bobp as *const std::ffi::c_void,
        697,
    ),
    SubrDefinition::new(
        c"byte-to-position",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0698 as *const std::ffi::c_void,
        698,
    ),
    SubrDefinition::new(
        c"position-bytes",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0699 as *const std::ffi::c_void,
        699,
    ),
    SubrDefinition::new(
        c"gap-size",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0700 as *const std::ffi::c_void,
        700,
    ),
    SubrDefinition::new(
        c"gap-position",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0701 as *const std::ffi::c_void,
        701,
    ),
    SubrDefinition::new(
        c"point-max-marker",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0702 as *const std::ffi::c_void,
        702,
    ),
    SubrDefinition::new(
        c"point-min-marker",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0703 as *const std::ffi::c_void,
        703,
    ),
    SubrDefinition::new(
        c"point-min",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_point_min as *const std::ffi::c_void,
        704,
    ),
    SubrDefinition::new(
        c"point-max",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_point_max as *const std::ffi::c_void,
        705,
    ),
    SubrDefinition::new(
        c"buffer-size",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0706 as *const std::ffi::c_void,
        706,
    ),
    SubrDefinition::new(
        c"save-current-buffer",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0707 as *const std::ffi::c_void,
        707,
    ),
    SubrDefinition::new(
        c"save-excursion",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0708 as *const std::ffi::c_void,
        708,
    ),
    SubrDefinition::new(
        c"pos-eol",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0709 as *const std::ffi::c_void,
        709,
    ),
    SubrDefinition::new(
        c"pos-bol",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0710 as *const std::ffi::c_void,
        710,
    ),
    SubrDefinition::new(
        c"line-end-position",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0711 as *const std::ffi::c_void,
        711,
    ),
    SubrDefinition::new(
        c"line-beginning-position",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0712 as *const std::ffi::c_void,
        712,
    ),
    SubrDefinition::new(
        c"constrain-to-field",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0713 as *const std::ffi::c_void,
        713,
    ),
    SubrDefinition::new(
        c"delete-field",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0714 as *const std::ffi::c_void,
        714,
    ),
    SubrDefinition::new(
        c"field-string-no-properties",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0715 as *const std::ffi::c_void,
        715,
    ),
    SubrDefinition::new(
        c"field-string",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0716 as *const std::ffi::c_void,
        716,
    ),
    SubrDefinition::new(
        c"field-end",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0717 as *const std::ffi::c_void,
        717,
    ),
    SubrDefinition::new(
        c"field-beginning",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0718 as *const std::ffi::c_void,
        718,
    ),
    SubrDefinition::new(
        c"region-end",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0719 as *const std::ffi::c_void,
        719,
    ),
    SubrDefinition::new(
        c"region-beginning",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0720 as *const std::ffi::c_void,
        720,
    ),
    SubrDefinition::new(
        c"point",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_point as *const std::ffi::c_void,
        721,
    ),
    SubrDefinition::new(
        c"mark-marker",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0722 as *const std::ffi::c_void,
        722,
    ),
    SubrDefinition::new(
        c"point-marker",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0723 as *const std::ffi::c_void,
        723,
    ),
    SubrDefinition::new(
        c"get-pos-property",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0724 as *const std::ffi::c_void,
        724,
    ),
    SubrDefinition::new(
        c"buffer-string",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0725 as *const std::ffi::c_void,
        725,
    ),
    SubrDefinition::new(
        c"buffer-substring-no-properties",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0726 as *const std::ffi::c_void,
        726,
    ),
    SubrDefinition::new(
        c"buffer-substring",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0727 as *const std::ffi::c_void,
        727,
    ),
    SubrDefinition::new(
        c"byte-to-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0728 as *const std::ffi::c_void,
        728,
    ),
    SubrDefinition::new(
        c"char-to-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0729 as *const std::ffi::c_void,
        729,
    ),
    SubrDefinition::new(
        c"string-to-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0730 as *const std::ffi::c_void,
        730,
    ),
    SubrDefinition::new(
        c"goto-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0731 as *const std::ffi::c_void,
        731,
    ),
    SubrDefinition::new(
        c"char-equal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0732 as *const std::ffi::c_void,
        732,
    ),
    SubrDefinition::new(
        c"propertize",
        1,
        NativeMaxArgs::Many,
        native_subr_0733 as *const std::ffi::c_void,
        733,
    ),
    SubrDefinition::new(
        c"text-quoting-style",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0734 as *const std::ffi::c_void,
        734,
    ),
    SubrDefinition::new(
        c"Snarf-documentation",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0735 as *const std::ffi::c_void,
        735,
    ),
    SubrDefinition::new(
        c"documentation-property",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0736 as *const std::ffi::c_void,
        736,
    ),
    SubrDefinition::new(
        c"internal-subr-documentation",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0737 as *const std::ffi::c_void,
        737,
    ),
    SubrDefinition::new(
        c"documentation",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0738 as *const std::ffi::c_void,
        738,
    ),
    SubrDefinition::new(
        c"documentation-stringp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0739 as *const std::ffi::c_void,
        739,
    ),
    SubrDefinition::new(
        c"internal-show-cursor-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0740 as *const std::ffi::c_void,
        740,
    ),
    SubrDefinition::new(
        c"internal-show-cursor",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0741 as *const std::ffi::c_void,
        741,
    ),
    SubrDefinition::new(
        c"send-string-to-terminal",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0742 as *const std::ffi::c_void,
        742,
    ),
    SubrDefinition::new(
        c"sleep-for",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0743 as *const std::ffi::c_void,
        743,
    ),
    SubrDefinition::new(
        c"redisplay",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0744 as *const std::ffi::c_void,
        744,
    ),
    SubrDefinition::new(
        c"ding",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0745 as *const std::ffi::c_void,
        745,
    ),
    SubrDefinition::new(
        c"open-termscript",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0746 as *const std::ffi::c_void,
        746,
    ),
    SubrDefinition::new(
        c"frame-or-buffer-changed-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0747 as *const std::ffi::c_void,
        747,
    ),
    SubrDefinition::new(
        c"display--update-for-mouse-movement",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0748 as *const std::ffi::c_void,
        748,
    ),
    SubrDefinition::new(
        c"redraw-display",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0749 as *const std::ffi::c_void,
        749,
    ),
    SubrDefinition::new(
        c"redraw-frame",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0750 as *const std::ffi::c_void,
        750,
    ),
    SubrDefinition::new(
        c"system-groups",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0751 as *const std::ffi::c_void,
        751,
    ),
    SubrDefinition::new(
        c"system-users",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0752 as *const std::ffi::c_void,
        752,
    ),
    SubrDefinition::new(
        c"file-attributes-lessp",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0753 as *const std::ffi::c_void,
        753,
    ),
    SubrDefinition::new(
        c"file-attributes",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0754 as *const std::ffi::c_void,
        754,
    ),
    SubrDefinition::new(
        c"file-name-all-completions",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0755 as *const std::ffi::c_void,
        755,
    ),
    SubrDefinition::new(
        c"file-name-completion",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0756 as *const std::ffi::c_void,
        756,
    ),
    SubrDefinition::new(
        c"directory-files-and-attributes",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_0757 as *const std::ffi::c_void,
        757,
    ),
    SubrDefinition::new(
        c"directory-files",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_0758 as *const std::ffi::c_void,
        758,
    ),
    SubrDefinition::new(
        c"self-insert-command",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0759 as *const std::ffi::c_void,
        759,
    ),
    SubrDefinition::new(
        c"delete-char",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0760 as *const std::ffi::c_void,
        760,
    ),
    SubrDefinition::new(
        c"end-of-line",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0761 as *const std::ffi::c_void,
        761,
    ),
    SubrDefinition::new(
        c"beginning-of-line",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0762 as *const std::ffi::c_void,
        762,
    ),
    SubrDefinition::new(
        c"forward-line",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0763 as *const std::ffi::c_void,
        763,
    ),
    SubrDefinition::new(
        c"backward-char",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0764 as *const std::ffi::c_void,
        764,
    ),
    SubrDefinition::new(
        c"forward-char",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0765 as *const std::ffi::c_void,
        765,
    ),
    SubrDefinition::new(
        c"get-byte",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0766 as *const std::ffi::c_void,
        766,
    ),
    SubrDefinition::new(
        c"char-resolve-modifiers",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0767 as *const std::ffi::c_void,
        767,
    ),
    SubrDefinition::new(
        c"unibyte-string",
        0,
        NativeMaxArgs::Many,
        native_subr_0768 as *const std::ffi::c_void,
        768,
    ),
    SubrDefinition::new(
        c"string",
        0,
        NativeMaxArgs::Many,
        native_subr_0769 as *const std::ffi::c_void,
        769,
    ),
    SubrDefinition::new(
        c"string-width",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0770 as *const std::ffi::c_void,
        770,
    ),
    SubrDefinition::new(
        c"char-width",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0771 as *const std::ffi::c_void,
        771,
    ),
    SubrDefinition::new(
        c"multibyte-char-to-unibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0772 as *const std::ffi::c_void,
        772,
    ),
    SubrDefinition::new(
        c"unibyte-char-to-multibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0773 as *const std::ffi::c_void,
        773,
    ),
    SubrDefinition::new(
        c"characterp",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0774 as *const std::ffi::c_void,
        774,
    ),
    SubrDefinition::new(
        c"max-char",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0775 as *const std::ffi::c_void,
        775,
    ),
    SubrDefinition::new(
        c"register-code-conversion-map",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0776 as *const std::ffi::c_void,
        776,
    ),
    SubrDefinition::new(
        c"register-ccl-program",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0777 as *const std::ffi::c_void,
        777,
    ),
    SubrDefinition::new(
        c"ccl-execute-on-string",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_0778 as *const std::ffi::c_void,
        778,
    ),
    SubrDefinition::new(
        c"ccl-execute",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0779 as *const std::ffi::c_void,
        779,
    ),
    SubrDefinition::new(
        c"ccl-program-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0780 as *const std::ffi::c_void,
        780,
    ),
    SubrDefinition::new(
        c"modify-category-entry",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0781 as *const std::ffi::c_void,
        781,
    ),
    SubrDefinition::new(
        c"category-set-mnemonics",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0782 as *const std::ffi::c_void,
        782,
    ),
    SubrDefinition::new(
        c"char-category-set",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0783 as *const std::ffi::c_void,
        783,
    ),
    SubrDefinition::new(
        c"set-category-table",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0784 as *const std::ffi::c_void,
        784,
    ),
    SubrDefinition::new(
        c"make-category-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0785 as *const std::ffi::c_void,
        785,
    ),
    SubrDefinition::new(
        c"copy-category-table",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0786 as *const std::ffi::c_void,
        786,
    ),
    SubrDefinition::new(
        c"standard-category-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0787 as *const std::ffi::c_void,
        787,
    ),
    SubrDefinition::new(
        c"category-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0788 as *const std::ffi::c_void,
        788,
    ),
    SubrDefinition::new(
        c"category-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0789 as *const std::ffi::c_void,
        789,
    ),
    SubrDefinition::new(
        c"get-unused-category",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0790 as *const std::ffi::c_void,
        790,
    ),
    SubrDefinition::new(
        c"category-docstring",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0791 as *const std::ffi::c_void,
        791,
    ),
    SubrDefinition::new(
        c"define-category",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0792 as *const std::ffi::c_void,
        792,
    ),
    SubrDefinition::new(
        c"make-category-set",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0793 as *const std::ffi::c_void,
        793,
    ),
    SubrDefinition::new(
        c"set-standard-case-table",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0794 as *const std::ffi::c_void,
        794,
    ),
    SubrDefinition::new(
        c"set-case-table",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0795 as *const std::ffi::c_void,
        795,
    ),
    SubrDefinition::new(
        c"standard-case-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0796 as *const std::ffi::c_void,
        796,
    ),
    SubrDefinition::new(
        c"current-case-table",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0797 as *const std::ffi::c_void,
        797,
    ),
    SubrDefinition::new(
        c"case-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0798 as *const std::ffi::c_void,
        798,
    ),
    SubrDefinition::new(
        c"capitalize-word",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0799 as *const std::ffi::c_void,
        799,
    ),
    SubrDefinition::new(
        c"downcase-word",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0800 as *const std::ffi::c_void,
        800,
    ),
    SubrDefinition::new(
        c"upcase-word",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0801 as *const std::ffi::c_void,
        801,
    ),
    SubrDefinition::new(
        c"upcase-initials-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0802 as *const std::ffi::c_void,
        802,
    ),
    SubrDefinition::new(
        c"capitalize-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0803 as *const std::ffi::c_void,
        803,
    ),
    SubrDefinition::new(
        c"downcase-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0804 as *const std::ffi::c_void,
        804,
    ),
    SubrDefinition::new(
        c"upcase-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0805 as *const std::ffi::c_void,
        805,
    ),
    SubrDefinition::new(
        c"upcase-initials",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0806 as *const std::ffi::c_void,
        806,
    ),
    SubrDefinition::new(
        c"capitalize",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0807 as *const std::ffi::c_void,
        807,
    ),
    SubrDefinition::new(
        c"downcase",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0808 as *const std::ffi::c_void,
        808,
    ),
    SubrDefinition::new(
        c"upcase",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0809 as *const std::ffi::c_void,
        809,
    ),
    SubrDefinition::new(
        c"prefix-numeric-value",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0810 as *const std::ffi::c_void,
        810,
    ),
    SubrDefinition::new(
        c"funcall-interactively",
        1,
        NativeMaxArgs::Many,
        native_subr_0811 as *const std::ffi::c_void,
        811,
    ),
    SubrDefinition::new(
        c"call-interactively",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0812 as *const std::ffi::c_void,
        812,
    ),
    SubrDefinition::new(
        c"interactive",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0813 as *const std::ffi::c_void,
        813,
    ),
    SubrDefinition::new(
        c"internal-stack-stats",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0814 as *const std::ffi::c_void,
        814,
    ),
    SubrDefinition::new(
        c"byte-code",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0815 as *const std::ffi::c_void,
        815,
    ),
    SubrDefinition::new(
        c"restore-buffer-modified-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0816 as *const std::ffi::c_void,
        816,
    ),
    SubrDefinition::new(
        c"overlay-put",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0817 as *const std::ffi::c_void,
        817,
    ),
    SubrDefinition::new(
        c"overlay-get",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0818 as *const std::ffi::c_void,
        818,
    ),
    SubrDefinition::new(
        c"overlay-lists",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0819 as *const std::ffi::c_void,
        819,
    ),
    SubrDefinition::new(
        c"overlay-recenter",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0820 as *const std::ffi::c_void,
        820,
    ),
    SubrDefinition::new(
        c"previous-overlay-change",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0821 as *const std::ffi::c_void,
        821,
    ),
    SubrDefinition::new(
        c"next-overlay-change",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0822 as *const std::ffi::c_void,
        822,
    ),
    SubrDefinition::new(
        c"overlays-in",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0823 as *const std::ffi::c_void,
        823,
    ),
    SubrDefinition::new(
        c"overlays-at",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0824 as *const std::ffi::c_void,
        824,
    ),
    SubrDefinition::new(
        c"overlay-properties",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0825 as *const std::ffi::c_void,
        825,
    ),
    SubrDefinition::new(
        c"overlay-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0826 as *const std::ffi::c_void,
        826,
    ),
    SubrDefinition::new(
        c"overlay-end",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0827 as *const std::ffi::c_void,
        827,
    ),
    SubrDefinition::new(
        c"overlay-start",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0828 as *const std::ffi::c_void,
        828,
    ),
    SubrDefinition::new(
        c"move-overlay",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_0829 as *const std::ffi::c_void,
        829,
    ),
    SubrDefinition::new(
        c"delete-all-overlays",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0830 as *const std::ffi::c_void,
        830,
    ),
    SubrDefinition::new(
        c"delete-overlay",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0831 as *const std::ffi::c_void,
        831,
    ),
    SubrDefinition::new(
        c"make-overlay",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0832 as *const std::ffi::c_void,
        832,
    ),
    SubrDefinition::new(
        c"overlayp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0833 as *const std::ffi::c_void,
        833,
    ),
    SubrDefinition::new(
        c"kill-all-local-variables",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0834 as *const std::ffi::c_void,
        834,
    ),
    SubrDefinition::new(
        c"set-buffer-multibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0835 as *const std::ffi::c_void,
        835,
    ),
    SubrDefinition::new(
        c"buffer-swap-text",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0836 as *const std::ffi::c_void,
        836,
    ),
    SubrDefinition::new(
        c"erase-buffer",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0837 as *const std::ffi::c_void,
        837,
    ),
    SubrDefinition::new(
        c"barf-if-buffer-read-only",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0838 as *const std::ffi::c_void,
        838,
    ),
    SubrDefinition::new(
        c"set-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0839 as *const std::ffi::c_void,
        839,
    ),
    SubrDefinition::new(
        c"current-buffer",
        0,
        NativeMaxArgs::Fixed(0),
        super::runtime::direct_native_current_buffer as *const std::ffi::c_void,
        840,
    ),
    SubrDefinition::new(
        c"set-buffer-major-mode",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0841 as *const std::ffi::c_void,
        841,
    ),
    SubrDefinition::new(
        c"bury-buffer-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0842 as *const std::ffi::c_void,
        842,
    ),
    SubrDefinition::new(
        c"kill-buffer",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0843 as *const std::ffi::c_void,
        843,
    ),
    SubrDefinition::new(
        c"buffer-enable-undo",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0844 as *const std::ffi::c_void,
        844,
    ),
    SubrDefinition::new(
        c"other-buffer",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0845 as *const std::ffi::c_void,
        845,
    ),
    SubrDefinition::new(
        c"rename-buffer",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0846 as *const std::ffi::c_void,
        846,
    ),
    SubrDefinition::new(
        c"buffer-chars-modified-tick",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0847 as *const std::ffi::c_void,
        847,
    ),
    SubrDefinition::new(
        c"internal--set-buffer-modified-tick",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0848 as *const std::ffi::c_void,
        848,
    ),
    SubrDefinition::new(
        c"buffer-modified-tick",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0849 as *const std::ffi::c_void,
        849,
    ),
    SubrDefinition::new(
        c"set-buffer-modified-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0850 as *const std::ffi::c_void,
        850,
    ),
    SubrDefinition::new(
        c"force-mode-line-update",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0851 as *const std::ffi::c_void,
        851,
    ),
    SubrDefinition::new(
        c"buffer-modified-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0852 as *const std::ffi::c_void,
        852,
    ),
    SubrDefinition::new(
        c"buffer-local-variables",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0853 as *const std::ffi::c_void,
        853,
    ),
    SubrDefinition::new(
        c"buffer-local-value",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0854 as *const std::ffi::c_void,
        854,
    ),
    SubrDefinition::new(
        c"buffer-base-buffer",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0855 as *const std::ffi::c_void,
        855,
    ),
    SubrDefinition::new(
        c"buffer-file-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0856 as *const std::ffi::c_void,
        856,
    ),
    SubrDefinition::new(
        c"buffer-last-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0857 as *const std::ffi::c_void,
        857,
    ),
    SubrDefinition::new(
        c"buffer-name",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0858 as *const std::ffi::c_void,
        858,
    ),
    SubrDefinition::new(
        c"generate-new-buffer-name",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0859 as *const std::ffi::c_void,
        859,
    ),
    SubrDefinition::new(
        c"make-indirect-buffer",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0860 as *const std::ffi::c_void,
        860,
    ),
    SubrDefinition::new(
        c"get-buffer-create",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0861 as *const std::ffi::c_void,
        861,
    ),
    SubrDefinition::new(
        c"find-buffer",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0862 as *const std::ffi::c_void,
        862,
    ),
    SubrDefinition::new(
        c"get-truename-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0863 as *const std::ffi::c_void,
        863,
    ),
    SubrDefinition::new(
        c"get-file-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0864 as *const std::ffi::c_void,
        864,
    ),
    SubrDefinition::new(
        c"get-buffer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0865 as *const std::ffi::c_void,
        865,
    ),
    SubrDefinition::new(
        c"buffer-list",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0866 as *const std::ffi::c_void,
        866,
    ),
    SubrDefinition::new(
        c"buffer-live-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0867 as *const std::ffi::c_void,
        867,
    ),
    SubrDefinition::new(
        c"truncate",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0868 as *const std::ffi::c_void,
        868,
    ),
    SubrDefinition::new(
        c"round",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0869 as *const std::ffi::c_void,
        869,
    ),
    SubrDefinition::new(
        c"floor",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0870 as *const std::ffi::c_void,
        870,
    ),
    SubrDefinition::new(
        c"ceiling",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0871 as *const std::ffi::c_void,
        871,
    ),
    SubrDefinition::new(
        c"logb",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0872 as *const std::ffi::c_void,
        872,
    ),
    SubrDefinition::new(
        c"float",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0873 as *const std::ffi::c_void,
        873,
    ),
    SubrDefinition::new(
        c"abs",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0874 as *const std::ffi::c_void,
        874,
    ),
    SubrDefinition::new(
        c"sqrt",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0875 as *const std::ffi::c_void,
        875,
    ),
    SubrDefinition::new(
        c"log",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0876 as *const std::ffi::c_void,
        876,
    ),
    SubrDefinition::new(
        c"expt",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0877 as *const std::ffi::c_void,
        877,
    ),
    SubrDefinition::new(
        c"exp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0878 as *const std::ffi::c_void,
        878,
    ),
    SubrDefinition::new(
        c"ftruncate",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0879 as *const std::ffi::c_void,
        879,
    ),
    SubrDefinition::new(
        c"fround",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0880 as *const std::ffi::c_void,
        880,
    ),
    SubrDefinition::new(
        c"ffloor",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0881 as *const std::ffi::c_void,
        881,
    ),
    SubrDefinition::new(
        c"fceiling",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0882 as *const std::ffi::c_void,
        882,
    ),
    SubrDefinition::new(
        c"ldexp",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0883 as *const std::ffi::c_void,
        883,
    ),
    SubrDefinition::new(
        c"frexp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0884 as *const std::ffi::c_void,
        884,
    ),
    SubrDefinition::new(
        c"copysign",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0885 as *const std::ffi::c_void,
        885,
    ),
    SubrDefinition::new(
        c"isnan",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0886 as *const std::ffi::c_void,
        886,
    ),
    SubrDefinition::new(
        c"tan",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0887 as *const std::ffi::c_void,
        887,
    ),
    SubrDefinition::new(
        c"sin",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0888 as *const std::ffi::c_void,
        888,
    ),
    SubrDefinition::new(
        c"cos",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0889 as *const std::ffi::c_void,
        889,
    ),
    SubrDefinition::new(
        c"atan",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0890 as *const std::ffi::c_void,
        890,
    ),
    SubrDefinition::new(
        c"asin",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0891 as *const std::ffi::c_void,
        891,
    ),
    SubrDefinition::new(
        c"acos",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0892 as *const std::ffi::c_void,
        892,
    ),
    SubrDefinition::new(
        c"functionp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_functionp as *const std::ffi::c_void,
        893,
    ),
    SubrDefinition::new(
        c"special-variable-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0894 as *const std::ffi::c_void,
        894,
    ),
    SubrDefinition::new(
        c"backtrace--locals",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0895 as *const std::ffi::c_void,
        895,
    ),
    SubrDefinition::new(
        c"backtrace-eval",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0896 as *const std::ffi::c_void,
        896,
    ),
    SubrDefinition::new(
        c"backtrace--frames-from-thread",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0897 as *const std::ffi::c_void,
        897,
    ),
    SubrDefinition::new(
        c"backtrace-frame--internal",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0898 as *const std::ffi::c_void,
        898,
    ),
    SubrDefinition::new(
        c"mapbacktrace",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0899 as *const std::ffi::c_void,
        899,
    ),
    SubrDefinition::new(
        c"backtrace-debug",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0900 as *const std::ffi::c_void,
        900,
    ),
    SubrDefinition::new(
        c"run-hook-wrapped",
        2,
        NativeMaxArgs::Many,
        native_subr_0901 as *const std::ffi::c_void,
        901,
    ),
    SubrDefinition::new(
        c"run-hook-with-args-until-failure",
        1,
        NativeMaxArgs::Many,
        native_subr_0902 as *const std::ffi::c_void,
        902,
    ),
    SubrDefinition::new(
        c"run-hook-with-args-until-success",
        1,
        NativeMaxArgs::Many,
        native_subr_0903 as *const std::ffi::c_void,
        903,
    ),
    SubrDefinition::new(
        c"run-hook-with-args",
        1,
        NativeMaxArgs::Many,
        native_subr_0904 as *const std::ffi::c_void,
        904,
    ),
    SubrDefinition::new(
        c"run-hooks",
        0,
        NativeMaxArgs::Many,
        native_subr_0905 as *const std::ffi::c_void,
        905,
    ),
    SubrDefinition::new(
        c"func-arity",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0906 as *const std::ffi::c_void,
        906,
    ),
    SubrDefinition::new(
        c"funcall",
        1,
        NativeMaxArgs::Many,
        super::runtime::direct_native_funcall as *const std::ffi::c_void,
        907,
    ),
    SubrDefinition::new(
        c"apply",
        1,
        NativeMaxArgs::Many,
        native_subr_0908 as *const std::ffi::c_void,
        908,
    ),
    SubrDefinition::new(
        c"eval",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0909 as *const std::ffi::c_void,
        909,
    ),
    SubrDefinition::new(
        c"autoload-do-load",
        1,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_autoload_do_load as *const std::ffi::c_void,
        910,
    ),
    SubrDefinition::new(
        c"autoload",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_0911 as *const std::ffi::c_void,
        911,
    ),
    SubrDefinition::new(
        c"commandp",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0912 as *const std::ffi::c_void,
        912,
    ),
    SubrDefinition::new(
        c"signal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0913 as *const std::ffi::c_void,
        913,
    ),
    SubrDefinition::new(
        c"handler-bind-1",
        1,
        NativeMaxArgs::Many,
        native_subr_0914 as *const std::ffi::c_void,
        914,
    ),
    SubrDefinition::new(
        c"condition-case",
        2,
        NativeMaxArgs::Unevalled,
        native_subr_0915 as *const std::ffi::c_void,
        915,
    ),
    SubrDefinition::new(
        c"unwind-protect",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0916 as *const std::ffi::c_void,
        916,
    ),
    SubrDefinition::new(
        c"throw",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0917 as *const std::ffi::c_void,
        917,
    ),
    SubrDefinition::new(
        c"catch",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0918 as *const std::ffi::c_void,
        918,
    ),
    SubrDefinition::new(
        c"macroexpand",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0919 as *const std::ffi::c_void,
        919,
    ),
    SubrDefinition::new(
        c"funcall-with-delayed-message",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0920 as *const std::ffi::c_void,
        920,
    ),
    SubrDefinition::new(
        c"while",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0921 as *const std::ffi::c_void,
        921,
    ),
    SubrDefinition::new(
        c"let*",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0922 as *const std::ffi::c_void,
        922,
    ),
    SubrDefinition::new(
        c"let",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0923 as *const std::ffi::c_void,
        923,
    ),
    SubrDefinition::new(
        c"internal-make-var-non-special",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0924 as *const std::ffi::c_void,
        924,
    ),
    SubrDefinition::new(
        c"internal--define-uninitialized-variable",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0925 as *const std::ffi::c_void,
        925,
    ),
    SubrDefinition::new(
        c"defconst-1",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0926 as *const std::ffi::c_void,
        926,
    ),
    SubrDefinition::new(
        c"defconst",
        2,
        NativeMaxArgs::Unevalled,
        native_subr_0927 as *const std::ffi::c_void,
        927,
    ),
    SubrDefinition::new(
        c"defvaralias",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0928 as *const std::ffi::c_void,
        928,
    ),
    SubrDefinition::new(
        c"defvar-1",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_0929 as *const std::ffi::c_void,
        929,
    ),
    SubrDefinition::new(
        c"defvar",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0930 as *const std::ffi::c_void,
        930,
    ),
    SubrDefinition::new(
        c"set-default-toplevel-value",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0931 as *const std::ffi::c_void,
        931,
    ),
    SubrDefinition::new(
        c"default-toplevel-value",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0932 as *const std::ffi::c_void,
        932,
    ),
    SubrDefinition::new(
        c"make-interpreted-closure",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_0933 as *const std::ffi::c_void,
        933,
    ),
    SubrDefinition::new(
        c"function",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0934 as *const std::ffi::c_void,
        934,
    ),
    SubrDefinition::new(
        c"quote",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0935 as *const std::ffi::c_void,
        935,
    ),
    SubrDefinition::new(
        c"setq",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0936 as *const std::ffi::c_void,
        936,
    ),
    SubrDefinition::new(
        c"prog1",
        1,
        NativeMaxArgs::Unevalled,
        native_subr_0937 as *const std::ffi::c_void,
        937,
    ),
    SubrDefinition::new(
        c"progn",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0938 as *const std::ffi::c_void,
        938,
    ),
    SubrDefinition::new(
        c"cond",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0939 as *const std::ffi::c_void,
        939,
    ),
    SubrDefinition::new(
        c"if",
        2,
        NativeMaxArgs::Unevalled,
        native_subr_0940 as *const std::ffi::c_void,
        940,
    ),
    SubrDefinition::new(
        c"and",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0941 as *const std::ffi::c_void,
        941,
    ),
    SubrDefinition::new(
        c"or",
        0,
        NativeMaxArgs::Unevalled,
        native_subr_0942 as *const std::ffi::c_void,
        942,
    ),
    SubrDefinition::new(
        c"flush-standard-output",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0943 as *const std::ffi::c_void,
        943,
    ),
    SubrDefinition::new(
        c"print--preprocess",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0944 as *const std::ffi::c_void,
        944,
    ),
    SubrDefinition::new(
        c"redirect-debugging-output",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0945 as *const std::ffi::c_void,
        945,
    ),
    SubrDefinition::new(
        c"write-char",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0946 as *const std::ffi::c_void,
        946,
    ),
    SubrDefinition::new(
        c"terpri",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_0947 as *const std::ffi::c_void,
        947,
    ),
    SubrDefinition::new(
        c"print",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0948 as *const std::ffi::c_void,
        948,
    ),
    SubrDefinition::new(
        c"princ",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0949 as *const std::ffi::c_void,
        949,
    ),
    SubrDefinition::new(
        c"error-message-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0950 as *const std::ffi::c_void,
        950,
    ),
    SubrDefinition::new(
        c"prin1-to-string",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0951 as *const std::ffi::c_void,
        951,
    ),
    SubrDefinition::new(
        c"prin1",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0952 as *const std::ffi::c_void,
        952,
    ),
    SubrDefinition::new(
        c"obarray-clear",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0953 as *const std::ffi::c_void,
        953,
    ),
    SubrDefinition::new(
        c"obarrayp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0954 as *const std::ffi::c_void,
        954,
    ),
    SubrDefinition::new(
        c"obarray-make",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0955 as *const std::ffi::c_void,
        955,
    ),
    SubrDefinition::new(
        c"internal--obarray-buckets",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0956 as *const std::ffi::c_void,
        956,
    ),
    SubrDefinition::new(
        c"locate-file-internal",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0957 as *const std::ffi::c_void,
        957,
    ),
    SubrDefinition::new(
        c"mapatoms",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0958 as *const std::ffi::c_void,
        958,
    ),
    SubrDefinition::new(
        c"read-event",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0959 as *const std::ffi::c_void,
        959,
    ),
    SubrDefinition::new(
        c"read-char-exclusive",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0960 as *const std::ffi::c_void,
        960,
    ),
    SubrDefinition::new(
        c"read-char",
        0,
        NativeMaxArgs::Fixed(3),
        native_subr_0961 as *const std::ffi::c_void,
        961,
    ),
    SubrDefinition::new(
        c"eval-region",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_0962 as *const std::ffi::c_void,
        962,
    ),
    SubrDefinition::new(
        c"eval-buffer",
        0,
        NativeMaxArgs::Fixed(5),
        native_subr_0963 as *const std::ffi::c_void,
        963,
    ),
    SubrDefinition::new(
        c"load",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_0964 as *const std::ffi::c_void,
        964,
    ),
    SubrDefinition::new(
        c"get-load-suffixes",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0965 as *const std::ffi::c_void,
        965,
    ),
    SubrDefinition::new(
        c"unintern",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0966 as *const std::ffi::c_void,
        966,
    ),
    SubrDefinition::new(
        c"intern-soft",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0967 as *const std::ffi::c_void,
        967,
    ),
    SubrDefinition::new(
        c"intern",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0968 as *const std::ffi::c_void,
        968,
    ),
    SubrDefinition::new(
        c"lread--substitute-object-in-subtree",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0969 as *const std::ffi::c_void,
        969,
    ),
    SubrDefinition::new(
        c"read-from-string",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_0970 as *const std::ffi::c_void,
        970,
    ),
    SubrDefinition::new(
        c"read-positioning-symbols",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0971 as *const std::ffi::c_void,
        971,
    ),
    SubrDefinition::new(
        c"read",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_0972 as *const std::ffi::c_void,
        972,
    ),
    SubrDefinition::new(
        c"put-unicode-property-internal",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0973 as *const std::ffi::c_void,
        973,
    ),
    SubrDefinition::new(
        c"get-unicode-property-internal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0974 as *const std::ffi::c_void,
        974,
    ),
    SubrDefinition::new(
        c"unicode-property-table-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0975 as *const std::ffi::c_void,
        975,
    ),
    SubrDefinition::new(
        c"map-char-table",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0976 as *const std::ffi::c_void,
        976,
    ),
    SubrDefinition::new(
        c"optimize-char-table",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0977 as *const std::ffi::c_void,
        977,
    ),
    SubrDefinition::new(
        c"set-char-table-range",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0978 as *const std::ffi::c_void,
        978,
    ),
    SubrDefinition::new(
        c"char-table-range",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0979 as *const std::ffi::c_void,
        979,
    ),
    SubrDefinition::new(
        c"set-char-table-extra-slot",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_0980 as *const std::ffi::c_void,
        980,
    ),
    SubrDefinition::new(
        c"char-table-extra-slot",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_char_table_extra_slot as *const std::ffi::c_void,
        981,
    ),
    SubrDefinition::new(
        c"set-char-table-parent",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0982 as *const std::ffi::c_void,
        982,
    ),
    SubrDefinition::new(
        c"char-table-subtype",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0983 as *const std::ffi::c_void,
        983,
    ),
    SubrDefinition::new(
        c"char-table-parent",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0984 as *const std::ffi::c_void,
        984,
    ),
    SubrDefinition::new(
        c"make-char-table",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0985 as *const std::ffi::c_void,
        985,
    ),
    SubrDefinition::new(
        c"call-process-region",
        3,
        NativeMaxArgs::Many,
        native_subr_0986 as *const std::ffi::c_void,
        986,
    ),
    SubrDefinition::new(
        c"getenv-internal",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0987 as *const std::ffi::c_void,
        987,
    ),
    SubrDefinition::new(
        c"call-process",
        1,
        NativeMaxArgs::Many,
        native_subr_0988 as *const std::ffi::c_void,
        988,
    ),
    SubrDefinition::new(
        c"native-comp-available-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0989 as *const std::ffi::c_void,
        989,
    ),
    SubrDefinition::new(
        c"native-elisp-load",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_0990 as *const std::ffi::c_void,
        990,
    ),
    SubrDefinition::new(
        c"comp--late-register-subr",
        7,
        NativeMaxArgs::Fixed(7),
        native_subr_0991 as *const std::ffi::c_void,
        991,
    ),
    SubrDefinition::new(
        c"comp--register-subr",
        7,
        NativeMaxArgs::Fixed(7),
        native_subr_0992 as *const std::ffi::c_void,
        992,
    ),
    SubrDefinition::new(
        c"comp--register-lambda",
        7,
        NativeMaxArgs::Fixed(7),
        native_subr_0993 as *const std::ffi::c_void,
        993,
    ),
    SubrDefinition::new(
        c"comp-libgccjit-version",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0994 as *const std::ffi::c_void,
        994,
    ),
    SubrDefinition::new(
        c"comp--compile-ctxt-to-file0",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_0995 as *const std::ffi::c_void,
        995,
    ),
    SubrDefinition::new(
        c"comp--release-ctxt",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0996 as *const std::ffi::c_void,
        996,
    ),
    SubrDefinition::new(
        c"comp--init-ctxt",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0997 as *const std::ffi::c_void,
        997,
    ),
    SubrDefinition::new(
        c"comp--install-trampoline",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_0998 as *const std::ffi::c_void,
        998,
    ),
    SubrDefinition::new(
        c"comp-native-compiler-options-effective-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_0999 as *const std::ffi::c_void,
        999,
    ),
    SubrDefinition::new(
        c"comp-native-driver-options-effective-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1000 as *const std::ffi::c_void,
        1000,
    ),
    SubrDefinition::new(
        c"comp-el-to-eln-filename",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1001 as *const std::ffi::c_void,
        1001,
    ),
    SubrDefinition::new(
        c"comp-el-to-eln-rel-filename",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1002 as *const std::ffi::c_void,
        1002,
    ),
    SubrDefinition::new(
        c"comp--subr-signature",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1003 as *const std::ffi::c_void,
        1003,
    ),
    SubrDefinition::new(
        c"set-text-conversion-style",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1004 as *const std::ffi::c_void,
        1004,
    ),
    SubrDefinition::new(
        c"coding-system-priority-list",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1005 as *const std::ffi::c_void,
        1005,
    ),
    SubrDefinition::new(
        c"coding-system-eol-type",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1006 as *const std::ffi::c_void,
        1006,
    ),
    SubrDefinition::new(
        c"coding-system-aliases",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1007 as *const std::ffi::c_void,
        1007,
    ),
    SubrDefinition::new(
        c"coding-system-plist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1008 as *const std::ffi::c_void,
        1008,
    ),
    SubrDefinition::new(
        c"coding-system-base",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1009 as *const std::ffi::c_void,
        1009,
    ),
    SubrDefinition::new(
        c"coding-system-put",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1010 as *const std::ffi::c_void,
        1010,
    ),
    SubrDefinition::new(
        c"define-coding-system-alias",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1011 as *const std::ffi::c_void,
        1011,
    ),
    SubrDefinition::new(
        c"define-coding-system-internal",
        13,
        NativeMaxArgs::Many,
        native_subr_1012 as *const std::ffi::c_void,
        1012,
    ),
    SubrDefinition::new(
        c"set-coding-system-priority",
        0,
        NativeMaxArgs::Many,
        native_subr_1013 as *const std::ffi::c_void,
        1013,
    ),
    SubrDefinition::new(
        c"find-operation-coding-system",
        1,
        NativeMaxArgs::Many,
        native_subr_1014 as *const std::ffi::c_void,
        1014,
    ),
    SubrDefinition::new(
        c"keyboard-coding-system",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1015 as *const std::ffi::c_void,
        1015,
    ),
    SubrDefinition::new(
        c"set-keyboard-coding-system-internal",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1016 as *const std::ffi::c_void,
        1016,
    ),
    SubrDefinition::new(
        c"terminal-coding-system",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1017 as *const std::ffi::c_void,
        1017,
    ),
    SubrDefinition::new(
        c"set-safe-terminal-coding-system-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1018 as *const std::ffi::c_void,
        1018,
    ),
    SubrDefinition::new(
        c"set-terminal-coding-system-internal",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1019 as *const std::ffi::c_void,
        1019,
    ),
    SubrDefinition::new(
        c"encode-big5-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1020 as *const std::ffi::c_void,
        1020,
    ),
    SubrDefinition::new(
        c"decode-big5-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1021 as *const std::ffi::c_void,
        1021,
    ),
    SubrDefinition::new(
        c"encode-sjis-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1022 as *const std::ffi::c_void,
        1022,
    ),
    SubrDefinition::new(
        c"decode-sjis-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1023 as *const std::ffi::c_void,
        1023,
    ),
    SubrDefinition::new(
        c"encode-coding-string",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1024 as *const std::ffi::c_void,
        1024,
    ),
    SubrDefinition::new(
        c"decode-coding-string",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1025 as *const std::ffi::c_void,
        1025,
    ),
    SubrDefinition::new(
        c"encode-coding-region",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1026 as *const std::ffi::c_void,
        1026,
    ),
    SubrDefinition::new(
        c"decode-coding-region",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1027 as *const std::ffi::c_void,
        1027,
    ),
    SubrDefinition::new(
        c"check-coding-systems-region",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1028 as *const std::ffi::c_void,
        1028,
    ),
    SubrDefinition::new(
        c"unencodable-char-position",
        3,
        NativeMaxArgs::Fixed(5),
        native_subr_1029 as *const std::ffi::c_void,
        1029,
    ),
    SubrDefinition::new(
        c"find-coding-systems-region-internal",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1030 as *const std::ffi::c_void,
        1030,
    ),
    SubrDefinition::new(
        c"detect-coding-string",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1031 as *const std::ffi::c_void,
        1031,
    ),
    SubrDefinition::new(
        c"detect-coding-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1032 as *const std::ffi::c_void,
        1032,
    ),
    SubrDefinition::new(
        c"check-coding-system",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1033 as *const std::ffi::c_void,
        1033,
    ),
    SubrDefinition::new(
        c"read-non-nil-coding-system",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1034 as *const std::ffi::c_void,
        1034,
    ),
    SubrDefinition::new(
        c"read-coding-system",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1035 as *const std::ffi::c_void,
        1035,
    ),
    SubrDefinition::new(
        c"coding-system-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1036 as *const std::ffi::c_void,
        1036,
    ),
    SubrDefinition::new(
        c"sort-charsets",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1037 as *const std::ffi::c_void,
        1037,
    ),
    SubrDefinition::new(
        c"charset-id-internal",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1038 as *const std::ffi::c_void,
        1038,
    ),
    SubrDefinition::new(
        c"set-charset-priority",
        1,
        NativeMaxArgs::Many,
        native_subr_1039 as *const std::ffi::c_void,
        1039,
    ),
    SubrDefinition::new(
        c"charset-priority-list",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1040 as *const std::ffi::c_void,
        1040,
    ),
    SubrDefinition::new(
        c"clear-charset-maps",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1041 as *const std::ffi::c_void,
        1041,
    ),
    SubrDefinition::new(
        c"iso-charset",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1042 as *const std::ffi::c_void,
        1042,
    ),
    SubrDefinition::new(
        c"charset-after",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1043 as *const std::ffi::c_void,
        1043,
    ),
    SubrDefinition::new(
        c"char-charset",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1044 as *const std::ffi::c_void,
        1044,
    ),
    SubrDefinition::new(
        c"make-char",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_1045 as *const std::ffi::c_void,
        1045,
    ),
    SubrDefinition::new(
        c"split-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1046 as *const std::ffi::c_void,
        1046,
    ),
    SubrDefinition::new(
        c"encode-char",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1047 as *const std::ffi::c_void,
        1047,
    ),
    SubrDefinition::new(
        c"decode-char",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1048 as *const std::ffi::c_void,
        1048,
    ),
    SubrDefinition::new(
        c"find-charset-string",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1049 as *const std::ffi::c_void,
        1049,
    ),
    SubrDefinition::new(
        c"find-charset-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1050 as *const std::ffi::c_void,
        1050,
    ),
    SubrDefinition::new(
        c"declare-equiv-charset",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_1051 as *const std::ffi::c_void,
        1051,
    ),
    SubrDefinition::new(
        c"get-unused-iso-final-char",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1052 as *const std::ffi::c_void,
        1052,
    ),
    SubrDefinition::new(
        c"unify-charset",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1053 as *const std::ffi::c_void,
        1053,
    ),
    SubrDefinition::new(
        c"set-charset-plist",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1054 as *const std::ffi::c_void,
        1054,
    ),
    SubrDefinition::new(
        c"charset-plist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1055 as *const std::ffi::c_void,
        1055,
    ),
    SubrDefinition::new(
        c"define-charset-alias",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1056 as *const std::ffi::c_void,
        1056,
    ),
    SubrDefinition::new(
        c"define-charset-internal",
        17,
        NativeMaxArgs::Many,
        native_subr_1057 as *const std::ffi::c_void,
        1057,
    ),
    SubrDefinition::new(
        c"map-charset-chars",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_1058 as *const std::ffi::c_void,
        1058,
    ),
    SubrDefinition::new(
        c"charsetp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1059 as *const std::ffi::c_void,
        1059,
    ),
    SubrDefinition::new(
        c"external-debugging-output",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1060 as *const std::ffi::c_void,
        1060,
    ),
    SubrDefinition::new(
        c"malloc-trim",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1061 as *const std::ffi::c_void,
        1061,
    ),
    SubrDefinition::new(
        c"malloc-info",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1062 as *const std::ffi::c_void,
        1062,
    ),
    SubrDefinition::new(
        c"memory-use-counts",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1063 as *const std::ffi::c_void,
        1063,
    ),
    SubrDefinition::new(
        c"memory-info",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1064 as *const std::ffi::c_void,
        1064,
    ),
    SubrDefinition::new(
        c"garbage-collect-maybe",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1065 as *const std::ffi::c_void,
        1065,
    ),
    SubrDefinition::new(
        c"garbage-collect",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1066 as *const std::ffi::c_void,
        1066,
    ),
    SubrDefinition::new(
        c"purecopy",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1067 as *const std::ffi::c_void,
        1067,
    ),
    SubrDefinition::new(
        c"make-finalizer",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1068 as *const std::ffi::c_void,
        1068,
    ),
    SubrDefinition::new(
        c"make-marker",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1069 as *const std::ffi::c_void,
        1069,
    ),
    SubrDefinition::new(
        c"make-symbol",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1070 as *const std::ffi::c_void,
        1070,
    ),
    SubrDefinition::new(
        c"make-bool-vector",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1071 as *const std::ffi::c_void,
        1071,
    ),
    SubrDefinition::new(
        c"make-string",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1072 as *const std::ffi::c_void,
        1072,
    ),
    SubrDefinition::new(
        c"make-record",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1073 as *const std::ffi::c_void,
        1073,
    ),
    SubrDefinition::new(
        c"make-vector",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1074 as *const std::ffi::c_void,
        1074,
    ),
    SubrDefinition::new(
        c"make-list",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1075 as *const std::ffi::c_void,
        1075,
    ),
    SubrDefinition::new(
        c"make-closure",
        1,
        NativeMaxArgs::Many,
        super::runtime::direct_native_make_closure as *const std::ffi::c_void,
        1076,
    ),
    SubrDefinition::new(
        c"make-byte-code",
        4,
        NativeMaxArgs::Many,
        native_subr_1077 as *const std::ffi::c_void,
        1077,
    ),
    SubrDefinition::new(
        c"bool-vector",
        0,
        NativeMaxArgs::Many,
        native_subr_1078 as *const std::ffi::c_void,
        1078,
    ),
    SubrDefinition::new(
        c"record",
        1,
        NativeMaxArgs::Many,
        native_subr_1079 as *const std::ffi::c_void,
        1079,
    ),
    SubrDefinition::new(
        c"vector",
        0,
        NativeMaxArgs::Many,
        native_subr_1080 as *const std::ffi::c_void,
        1080,
    ),
    SubrDefinition::new(
        c"list",
        0,
        NativeMaxArgs::Many,
        super::runtime::direct_native_list as *const std::ffi::c_void,
        1081,
    ),
    SubrDefinition::new(
        c"cons",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1082 as *const std::ffi::c_void,
        1082,
    ),
    SubrDefinition::new(
        c"unix-sync",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1083 as *const std::ffi::c_void,
        1083,
    ),
    SubrDefinition::new(
        c"file-system-info",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1084 as *const std::ffi::c_void,
        1084,
    ),
    SubrDefinition::new(
        c"set-binary-mode",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1085 as *const std::ffi::c_void,
        1085,
    ),
    SubrDefinition::new(
        c"next-read-file-uses-dialog-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1086 as *const std::ffi::c_void,
        1086,
    ),
    SubrDefinition::new(
        c"recent-auto-save-p",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1087 as *const std::ffi::c_void,
        1087,
    ),
    SubrDefinition::new(
        c"clear-buffer-auto-save-failure",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1088 as *const std::ffi::c_void,
        1088,
    ),
    SubrDefinition::new(
        c"set-buffer-auto-saved",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1089 as *const std::ffi::c_void,
        1089,
    ),
    SubrDefinition::new(
        c"do-auto-save",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_1090 as *const std::ffi::c_void,
        1090,
    ),
    SubrDefinition::new(
        c"set-visited-file-modtime",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1091 as *const std::ffi::c_void,
        1091,
    ),
    SubrDefinition::new(
        c"visited-file-modtime",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1092 as *const std::ffi::c_void,
        1092,
    ),
    SubrDefinition::new(
        c"verify-visited-file-modtime",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1093 as *const std::ffi::c_void,
        1093,
    ),
    SubrDefinition::new(
        c"car-less-than-car",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1094 as *const std::ffi::c_void,
        1094,
    ),
    SubrDefinition::new(
        c"write-region",
        3,
        NativeMaxArgs::Fixed(7),
        native_subr_1095 as *const std::ffi::c_void,
        1095,
    ),
    SubrDefinition::new(
        c"insert-file-contents",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_1096 as *const std::ffi::c_void,
        1096,
    ),
    SubrDefinition::new(
        c"file-newer-than-file-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1097 as *const std::ffi::c_void,
        1097,
    ),
    SubrDefinition::new(
        c"default-file-modes",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1098 as *const std::ffi::c_void,
        1098,
    ),
    SubrDefinition::new(
        c"set-default-file-modes",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1099 as *const std::ffi::c_void,
        1099,
    ),
    SubrDefinition::new(
        c"set-file-selinux-context",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1100 as *const std::ffi::c_void,
        1100,
    ),
    SubrDefinition::new(
        c"set-file-acl",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1101 as *const std::ffi::c_void,
        1101,
    ),
    SubrDefinition::new(
        c"file-acl",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1102 as *const std::ffi::c_void,
        1102,
    ),
    SubrDefinition::new(
        c"file-selinux-context",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1103 as *const std::ffi::c_void,
        1103,
    ),
    SubrDefinition::new(
        c"set-file-times",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1104 as *const std::ffi::c_void,
        1104,
    ),
    SubrDefinition::new(
        c"set-file-modes",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1105 as *const std::ffi::c_void,
        1105,
    ),
    SubrDefinition::new(
        c"file-modes",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1106 as *const std::ffi::c_void,
        1106,
    ),
    SubrDefinition::new(
        c"file-regular-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1107 as *const std::ffi::c_void,
        1107,
    ),
    SubrDefinition::new(
        c"file-accessible-directory-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1108 as *const std::ffi::c_void,
        1108,
    ),
    SubrDefinition::new(
        c"file-directory-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1109 as *const std::ffi::c_void,
        1109,
    ),
    SubrDefinition::new(
        c"file-symlink-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1110 as *const std::ffi::c_void,
        1110,
    ),
    SubrDefinition::new(
        c"access-file",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1111 as *const std::ffi::c_void,
        1111,
    ),
    SubrDefinition::new(
        c"file-writable-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1112 as *const std::ffi::c_void,
        1112,
    ),
    SubrDefinition::new(
        c"file-readable-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1113 as *const std::ffi::c_void,
        1113,
    ),
    SubrDefinition::new(
        c"file-executable-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1114 as *const std::ffi::c_void,
        1114,
    ),
    SubrDefinition::new(
        c"file-exists-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1115 as *const std::ffi::c_void,
        1115,
    ),
    SubrDefinition::new(
        c"file-name-absolute-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1116 as *const std::ffi::c_void,
        1116,
    ),
    SubrDefinition::new(
        c"make-symbolic-link",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1117 as *const std::ffi::c_void,
        1117,
    ),
    SubrDefinition::new(
        c"add-name-to-file",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1118 as *const std::ffi::c_void,
        1118,
    ),
    SubrDefinition::new(
        c"rename-file",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1119 as *const std::ffi::c_void,
        1119,
    ),
    SubrDefinition::new(
        c"file-name-case-insensitive-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1120 as *const std::ffi::c_void,
        1120,
    ),
    SubrDefinition::new(
        c"delete-file-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1121 as *const std::ffi::c_void,
        1121,
    ),
    SubrDefinition::new(
        c"delete-directory-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1122 as *const std::ffi::c_void,
        1122,
    ),
    SubrDefinition::new(
        c"make-directory-internal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1123 as *const std::ffi::c_void,
        1123,
    ),
    SubrDefinition::new(
        c"copy-file",
        2,
        NativeMaxArgs::Fixed(6),
        native_subr_1124 as *const std::ffi::c_void,
        1124,
    ),
    SubrDefinition::new(
        c"substitute-in-file-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1125 as *const std::ffi::c_void,
        1125,
    ),
    SubrDefinition::new(
        c"expand-file-name",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1126 as *const std::ffi::c_void,
        1126,
    ),
    SubrDefinition::new(
        c"file-name-concat",
        1,
        NativeMaxArgs::Many,
        native_subr_1127 as *const std::ffi::c_void,
        1127,
    ),
    SubrDefinition::new(
        c"make-temp-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1128 as *const std::ffi::c_void,
        1128,
    ),
    SubrDefinition::new(
        c"make-temp-file-internal",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_1129 as *const std::ffi::c_void,
        1129,
    ),
    SubrDefinition::new(
        c"directory-file-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1130 as *const std::ffi::c_void,
        1130,
    ),
    SubrDefinition::new(
        c"directory-name-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1131 as *const std::ffi::c_void,
        1131,
    ),
    SubrDefinition::new(
        c"file-name-as-directory",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1132 as *const std::ffi::c_void,
        1132,
    ),
    SubrDefinition::new(
        c"unhandled-file-name-directory",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1133 as *const std::ffi::c_void,
        1133,
    ),
    SubrDefinition::new(
        c"file-name-nondirectory",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1134 as *const std::ffi::c_void,
        1134,
    ),
    SubrDefinition::new(
        c"file-name-directory",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1135 as *const std::ffi::c_void,
        1135,
    ),
    SubrDefinition::new(
        c"find-file-name-handler",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1136 as *const std::ffi::c_void,
        1136,
    ),
    SubrDefinition::new(
        c"buffer-line-statistics",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1137 as *const std::ffi::c_void,
        1137,
    ),
    SubrDefinition::new(
        c"locale-info",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1138 as *const std::ffi::c_void,
        1138,
    ),
    SubrDefinition::new(
        c"buffer-hash",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1139 as *const std::ffi::c_void,
        1139,
    ),
    SubrDefinition::new(
        c"secure-hash",
        2,
        NativeMaxArgs::Fixed(5),
        native_subr_1140 as *const std::ffi::c_void,
        1140,
    ),
    SubrDefinition::new(
        c"secure-hash-algorithms",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1141 as *const std::ffi::c_void,
        1141,
    ),
    SubrDefinition::new(
        c"md5",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_1142 as *const std::ffi::c_void,
        1142,
    ),
    SubrDefinition::new(
        c"base64url-encode-string",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1143 as *const std::ffi::c_void,
        1143,
    ),
    SubrDefinition::new(
        c"base64url-encode-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1144 as *const std::ffi::c_void,
        1144,
    ),
    SubrDefinition::new(
        c"base64-decode-string",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1145 as *const std::ffi::c_void,
        1145,
    ),
    SubrDefinition::new(
        c"base64-encode-string",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1146 as *const std::ffi::c_void,
        1146,
    ),
    SubrDefinition::new(
        c"base64-decode-region",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1147 as *const std::ffi::c_void,
        1147,
    ),
    SubrDefinition::new(
        c"base64-encode-region",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1148 as *const std::ffi::c_void,
        1148,
    ),
    SubrDefinition::new(
        c"widget-apply",
        2,
        NativeMaxArgs::Many,
        native_subr_1149 as *const std::ffi::c_void,
        1149,
    ),
    SubrDefinition::new(
        c"widget-get",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1150 as *const std::ffi::c_void,
        1150,
    ),
    SubrDefinition::new(
        c"widget-put",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1151 as *const std::ffi::c_void,
        1151,
    ),
    SubrDefinition::new(
        c"plist-member",
        2,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_plist_member as *const std::ffi::c_void,
        1152,
    ),
    SubrDefinition::new(
        c"provide",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1153 as *const std::ffi::c_void,
        1153,
    ),
    SubrDefinition::new(
        c"require",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1154 as *const std::ffi::c_void,
        1154,
    ),
    SubrDefinition::new(
        c"featurep",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1155 as *const std::ffi::c_void,
        1155,
    ),
    SubrDefinition::new(
        c"load-average",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1156 as *const std::ffi::c_void,
        1156,
    ),
    SubrDefinition::new(
        c"yes-or-no-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1157 as *const std::ffi::c_void,
        1157,
    ),
    SubrDefinition::new(
        c"mapconcat",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1158 as *const std::ffi::c_void,
        1158,
    ),
    SubrDefinition::new(
        c"mapcan",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1159 as *const std::ffi::c_void,
        1159,
    ),
    SubrDefinition::new(
        c"mapc",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1160 as *const std::ffi::c_void,
        1160,
    ),
    SubrDefinition::new(
        c"mapcar",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1161 as *const std::ffi::c_void,
        1161,
    ),
    SubrDefinition::new(
        c"nconc",
        0,
        NativeMaxArgs::Many,
        super::runtime::direct_native_nconc as *const std::ffi::c_void,
        1162,
    ),
    SubrDefinition::new(
        c"clear-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1163 as *const std::ffi::c_void,
        1163,
    ),
    SubrDefinition::new(
        c"fillarray",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1164 as *const std::ffi::c_void,
        1164,
    ),
    SubrDefinition::new(
        c"value<",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1165 as *const std::ffi::c_void,
        1165,
    ),
    SubrDefinition::new(
        c"equal-including-properties",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1166 as *const std::ffi::c_void,
        1166,
    ),
    SubrDefinition::new(
        c"equal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1167 as *const std::ffi::c_void,
        1167,
    ),
    SubrDefinition::new(
        c"eql",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_eql as *const std::ffi::c_void,
        1168,
    ),
    SubrDefinition::new(
        c"put",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1169 as *const std::ffi::c_void,
        1169,
    ),
    SubrDefinition::new(
        c"plist-put",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1170 as *const std::ffi::c_void,
        1170,
    ),
    SubrDefinition::new(
        c"get",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_get as *const std::ffi::c_void,
        1171,
    ),
    SubrDefinition::new(
        c"plist-get",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1172 as *const std::ffi::c_void,
        1172,
    ),
    SubrDefinition::new(
        c"sort",
        1,
        NativeMaxArgs::Many,
        native_subr_1173 as *const std::ffi::c_void,
        1173,
    ),
    SubrDefinition::new(
        c"reverse",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1174 as *const std::ffi::c_void,
        1174,
    ),
    SubrDefinition::new(
        c"nreverse",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_nreverse as *const std::ffi::c_void,
        1175,
    ),
    SubrDefinition::new(
        c"delete",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1176 as *const std::ffi::c_void,
        1176,
    ),
    SubrDefinition::new(
        c"delq",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_delq as *const std::ffi::c_void,
        1177,
    ),
    SubrDefinition::new(
        c"rassoc",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1178 as *const std::ffi::c_void,
        1178,
    ),
    SubrDefinition::new(
        c"rassq",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1179 as *const std::ffi::c_void,
        1179,
    ),
    SubrDefinition::new(
        c"assoc",
        2,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_assoc as *const std::ffi::c_void,
        1180,
    ),
    SubrDefinition::new(
        c"assq",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_assq as *const std::ffi::c_void,
        1181,
    ),
    SubrDefinition::new(
        c"memql",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1182 as *const std::ffi::c_void,
        1182,
    ),
    SubrDefinition::new(
        c"memq",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_memq as *const std::ffi::c_void,
        1183,
    ),
    SubrDefinition::new(
        c"member",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1184 as *const std::ffi::c_void,
        1184,
    ),
    SubrDefinition::new(
        c"elt",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1185 as *const std::ffi::c_void,
        1185,
    ),
    SubrDefinition::new(
        c"nth",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1186 as *const std::ffi::c_void,
        1186,
    ),
    SubrDefinition::new(
        c"nthcdr",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1187 as *const std::ffi::c_void,
        1187,
    ),
    SubrDefinition::new(
        c"ntake",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1188 as *const std::ffi::c_void,
        1188,
    ),
    SubrDefinition::new(
        c"take",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1189 as *const std::ffi::c_void,
        1189,
    ),
    SubrDefinition::new(
        c"substring-no-properties",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1190 as *const std::ffi::c_void,
        1190,
    ),
    SubrDefinition::new(
        c"substring",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1191 as *const std::ffi::c_void,
        1191,
    ),
    SubrDefinition::new(
        c"copy-alist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1192 as *const std::ffi::c_void,
        1192,
    ),
    SubrDefinition::new(
        c"string-to-unibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1193 as *const std::ffi::c_void,
        1193,
    ),
    SubrDefinition::new(
        c"string-to-multibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1194 as *const std::ffi::c_void,
        1194,
    ),
    SubrDefinition::new(
        c"string-as-unibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1195 as *const std::ffi::c_void,
        1195,
    ),
    SubrDefinition::new(
        c"string-as-multibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1196 as *const std::ffi::c_void,
        1196,
    ),
    SubrDefinition::new(
        c"string-make-unibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1197 as *const std::ffi::c_void,
        1197,
    ),
    SubrDefinition::new(
        c"string-make-multibyte",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1198 as *const std::ffi::c_void,
        1198,
    ),
    SubrDefinition::new(
        c"copy-sequence",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1199 as *const std::ffi::c_void,
        1199,
    ),
    SubrDefinition::new(
        c"vconcat",
        0,
        NativeMaxArgs::Many,
        native_subr_1200 as *const std::ffi::c_void,
        1200,
    ),
    SubrDefinition::new(
        c"concat",
        0,
        NativeMaxArgs::Many,
        native_subr_1201 as *const std::ffi::c_void,
        1201,
    ),
    SubrDefinition::new(
        c"append",
        0,
        NativeMaxArgs::Many,
        native_subr_1202 as *const std::ffi::c_void,
        1202,
    ),
    SubrDefinition::new(
        c"string-collate-equalp",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1203 as *const std::ffi::c_void,
        1203,
    ),
    SubrDefinition::new(
        c"string-collate-lessp",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1204 as *const std::ffi::c_void,
        1204,
    ),
    SubrDefinition::new(
        c"string-version-lessp",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1205 as *const std::ffi::c_void,
        1205,
    ),
    SubrDefinition::new(
        c"string-lessp",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1206 as *const std::ffi::c_void,
        1206,
    ),
    SubrDefinition::new(
        c"compare-strings",
        6,
        NativeMaxArgs::Fixed(7),
        native_subr_1207 as *const std::ffi::c_void,
        1207,
    ),
    SubrDefinition::new(
        c"string-equal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1208 as *const std::ffi::c_void,
        1208,
    ),
    SubrDefinition::new(
        c"string-distance",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1209 as *const std::ffi::c_void,
        1209,
    ),
    SubrDefinition::new(
        c"string-bytes",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1210 as *const std::ffi::c_void,
        1210,
    ),
    SubrDefinition::new(
        c"proper-list-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1211 as *const std::ffi::c_void,
        1211,
    ),
    SubrDefinition::new(
        c"length=",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1212 as *const std::ffi::c_void,
        1212,
    ),
    SubrDefinition::new(
        c"length>",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1213 as *const std::ffi::c_void,
        1213,
    ),
    SubrDefinition::new(
        c"length<",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1214 as *const std::ffi::c_void,
        1214,
    ),
    SubrDefinition::new(
        c"safe-length",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1215 as *const std::ffi::c_void,
        1215,
    ),
    SubrDefinition::new(
        c"length",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_length as *const std::ffi::c_void,
        1216,
    ),
    SubrDefinition::new(
        c"random",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1217 as *const std::ffi::c_void,
        1217,
    ),
    SubrDefinition::new(
        c"identity",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_identity as *const std::ffi::c_void,
        1218,
    ),
    SubrDefinition::new(
        c"line-number-at-pos",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_1219 as *const std::ffi::c_void,
        1219,
    ),
    SubrDefinition::new(
        c"object-intervals",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1220 as *const std::ffi::c_void,
        1220,
    ),
    SubrDefinition::new(
        c"string-search",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1221 as *const std::ffi::c_void,
        1221,
    ),
    SubrDefinition::new(
        c"internal--hash-table-index-size",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1222 as *const std::ffi::c_void,
        1222,
    ),
    SubrDefinition::new(
        c"internal--hash-table-buckets",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1223 as *const std::ffi::c_void,
        1223,
    ),
    SubrDefinition::new(
        c"internal--hash-table-histogram",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1224 as *const std::ffi::c_void,
        1224,
    ),
    SubrDefinition::new(
        c"define-hash-table-test",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1225 as *const std::ffi::c_void,
        1225,
    ),
    SubrDefinition::new(
        c"maphash",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1226 as *const std::ffi::c_void,
        1226,
    ),
    SubrDefinition::new(
        c"remhash",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1227 as *const std::ffi::c_void,
        1227,
    ),
    SubrDefinition::new(
        c"puthash",
        3,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_puthash as *const std::ffi::c_void,
        1228,
    ),
    SubrDefinition::new(
        c"gethash",
        2,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_gethash as *const std::ffi::c_void,
        1229,
    ),
    SubrDefinition::new(
        c"clrhash",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1230 as *const std::ffi::c_void,
        1230,
    ),
    SubrDefinition::new(
        c"hash-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1231 as *const std::ffi::c_void,
        1231,
    ),
    SubrDefinition::new(
        c"hash-table-weakness",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1232 as *const std::ffi::c_void,
        1232,
    ),
    SubrDefinition::new(
        c"hash-table-test",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1233 as *const std::ffi::c_void,
        1233,
    ),
    SubrDefinition::new(
        c"hash-table-size",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1234 as *const std::ffi::c_void,
        1234,
    ),
    SubrDefinition::new(
        c"hash-table-rehash-threshold",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1235 as *const std::ffi::c_void,
        1235,
    ),
    SubrDefinition::new(
        c"hash-table-rehash-size",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1236 as *const std::ffi::c_void,
        1236,
    ),
    SubrDefinition::new(
        c"hash-table-count",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1237 as *const std::ffi::c_void,
        1237,
    ),
    SubrDefinition::new(
        c"copy-hash-table",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1238 as *const std::ffi::c_void,
        1238,
    ),
    SubrDefinition::new(
        c"make-hash-table",
        0,
        NativeMaxArgs::Many,
        native_subr_1239 as *const std::ffi::c_void,
        1239,
    ),
    SubrDefinition::new(
        c"sxhash-equal-including-properties",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1240 as *const std::ffi::c_void,
        1240,
    ),
    SubrDefinition::new(
        c"sxhash-equal",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1241 as *const std::ffi::c_void,
        1241,
    ),
    SubrDefinition::new(
        c"sxhash-eql",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1242 as *const std::ffi::c_void,
        1242,
    ),
    SubrDefinition::new(
        c"sxhash-eq",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1243 as *const std::ffi::c_void,
        1243,
    ),
    SubrDefinition::new(
        c"get-variable-watchers",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1244 as *const std::ffi::c_void,
        1244,
    ),
    SubrDefinition::new(
        c"remove-variable-watcher",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1245 as *const std::ffi::c_void,
        1245,
    ),
    SubrDefinition::new(
        c"add-variable-watcher",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1246 as *const std::ffi::c_void,
        1246,
    ),
    SubrDefinition::new(
        c"bool-vector-count-population",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1247 as *const std::ffi::c_void,
        1247,
    ),
    SubrDefinition::new(
        c"bool-vector-count-consecutive",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1248 as *const std::ffi::c_void,
        1248,
    ),
    SubrDefinition::new(
        c"bool-vector-subsetp",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1249 as *const std::ffi::c_void,
        1249,
    ),
    SubrDefinition::new(
        c"bool-vector-not",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1250 as *const std::ffi::c_void,
        1250,
    ),
    SubrDefinition::new(
        c"bool-vector-set-difference",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1251 as *const std::ffi::c_void,
        1251,
    ),
    SubrDefinition::new(
        c"bool-vector-intersection",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1252 as *const std::ffi::c_void,
        1252,
    ),
    SubrDefinition::new(
        c"bool-vector-union",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1253 as *const std::ffi::c_void,
        1253,
    ),
    SubrDefinition::new(
        c"bool-vector-exclusive-or",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1254 as *const std::ffi::c_void,
        1254,
    ),
    SubrDefinition::new(
        c"user-ptrp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1255 as *const std::ffi::c_void,
        1255,
    ),
    SubrDefinition::new(
        c"native-comp-unit-set-file",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1256 as *const std::ffi::c_void,
        1256,
    ),
    SubrDefinition::new(
        c"native-comp-unit-file",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1257 as *const std::ffi::c_void,
        1257,
    ),
    SubrDefinition::new(
        c"subr-native-comp-unit",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1258 as *const std::ffi::c_void,
        1258,
    ),
    SubrDefinition::new(
        c"subr-type",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1259 as *const std::ffi::c_void,
        1259,
    ),
    SubrDefinition::new(
        c"subr-native-lambda-list",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1260 as *const std::ffi::c_void,
        1260,
    ),
    SubrDefinition::new(
        c"native-comp-function-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1261 as *const std::ffi::c_void,
        1261,
    ),
    SubrDefinition::new(
        c"subr-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1262 as *const std::ffi::c_void,
        1262,
    ),
    SubrDefinition::new(
        c"subr-arity",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1263 as *const std::ffi::c_void,
        1263,
    ),
    SubrDefinition::new(
        c"byteorder",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1264 as *const std::ffi::c_void,
        1264,
    ),
    SubrDefinition::new(
        c"lognot",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1265 as *const std::ffi::c_void,
        1265,
    ),
    SubrDefinition::new(
        c"1-",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1266 as *const std::ffi::c_void,
        1266,
    ),
    SubrDefinition::new(
        c"1+",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1267 as *const std::ffi::c_void,
        1267,
    ),
    SubrDefinition::new(
        c"ash",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1268 as *const std::ffi::c_void,
        1268,
    ),
    SubrDefinition::new(
        c"logcount",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1269 as *const std::ffi::c_void,
        1269,
    ),
    SubrDefinition::new(
        c"logxor",
        0,
        NativeMaxArgs::Many,
        native_subr_1270 as *const std::ffi::c_void,
        1270,
    ),
    SubrDefinition::new(
        c"logior",
        0,
        NativeMaxArgs::Many,
        native_subr_1271 as *const std::ffi::c_void,
        1271,
    ),
    SubrDefinition::new(
        c"logand",
        0,
        NativeMaxArgs::Many,
        native_subr_1272 as *const std::ffi::c_void,
        1272,
    ),
    SubrDefinition::new(
        c"min",
        1,
        NativeMaxArgs::Many,
        native_subr_1273 as *const std::ffi::c_void,
        1273,
    ),
    SubrDefinition::new(
        c"max",
        1,
        NativeMaxArgs::Many,
        native_subr_1274 as *const std::ffi::c_void,
        1274,
    ),
    SubrDefinition::new(
        c"mod",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1275 as *const std::ffi::c_void,
        1275,
    ),
    SubrDefinition::new(
        c"%",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1276 as *const std::ffi::c_void,
        1276,
    ),
    SubrDefinition::new(
        c"/",
        1,
        NativeMaxArgs::Many,
        native_subr_1277 as *const std::ffi::c_void,
        1277,
    ),
    SubrDefinition::new(
        c"*",
        0,
        NativeMaxArgs::Many,
        native_subr_1278 as *const std::ffi::c_void,
        1278,
    ),
    SubrDefinition::new(
        c"-",
        0,
        NativeMaxArgs::Many,
        native_subr_1279 as *const std::ffi::c_void,
        1279,
    ),
    SubrDefinition::new(
        c"+",
        0,
        NativeMaxArgs::Many,
        native_subr_1280 as *const std::ffi::c_void,
        1280,
    ),
    SubrDefinition::new(
        c"/=",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1281 as *const std::ffi::c_void,
        1281,
    ),
    SubrDefinition::new(
        c">=",
        1,
        NativeMaxArgs::Many,
        native_subr_1282 as *const std::ffi::c_void,
        1282,
    ),
    SubrDefinition::new(
        c"<=",
        1,
        NativeMaxArgs::Many,
        native_subr_1283 as *const std::ffi::c_void,
        1283,
    ),
    SubrDefinition::new(
        c">",
        1,
        NativeMaxArgs::Many,
        native_subr_1284 as *const std::ffi::c_void,
        1284,
    ),
    SubrDefinition::new(
        c"<",
        1,
        NativeMaxArgs::Many,
        native_subr_1285 as *const std::ffi::c_void,
        1285,
    ),
    SubrDefinition::new(
        c"=",
        1,
        NativeMaxArgs::Many,
        native_subr_1286 as *const std::ffi::c_void,
        1286,
    ),
    SubrDefinition::new(
        c"string-to-number",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1287 as *const std::ffi::c_void,
        1287,
    ),
    SubrDefinition::new(
        c"number-to-string",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1288 as *const std::ffi::c_void,
        1288,
    ),
    SubrDefinition::new(
        c"aset",
        3,
        NativeMaxArgs::Fixed(3),
        super::runtime::direct_native_aset as *const std::ffi::c_void,
        1289,
    ),
    SubrDefinition::new(
        c"aref",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_aref as *const std::ffi::c_void,
        1290,
    ),
    SubrDefinition::new(
        c"variable-binding-locus",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1291 as *const std::ffi::c_void,
        1291,
    ),
    SubrDefinition::new(
        c"local-variable-if-set-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1292 as *const std::ffi::c_void,
        1292,
    ),
    SubrDefinition::new(
        c"local-variable-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1293 as *const std::ffi::c_void,
        1293,
    ),
    SubrDefinition::new(
        c"kill-local-variable",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1294 as *const std::ffi::c_void,
        1294,
    ),
    SubrDefinition::new(
        c"make-local-variable",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1295 as *const std::ffi::c_void,
        1295,
    ),
    SubrDefinition::new(
        c"make-variable-buffer-local",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1296 as *const std::ffi::c_void,
        1296,
    ),
    SubrDefinition::new(
        c"set-default",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1297 as *const std::ffi::c_void,
        1297,
    ),
    SubrDefinition::new(
        c"default-value",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1298 as *const std::ffi::c_void,
        1298,
    ),
    SubrDefinition::new(
        c"default-boundp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1299 as *const std::ffi::c_void,
        1299,
    ),
    SubrDefinition::new(
        c"set",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1300 as *const std::ffi::c_void,
        1300,
    ),
    SubrDefinition::new(
        c"symbol-value",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_symbol_value as *const std::ffi::c_void,
        1301,
    ),
    SubrDefinition::new(
        c"setplist",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1302 as *const std::ffi::c_void,
        1302,
    ),
    SubrDefinition::new(
        c"defalias",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1303 as *const std::ffi::c_void,
        1303,
    ),
    SubrDefinition::new(
        c"fset",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1304 as *const std::ffi::c_void,
        1304,
    ),
    SubrDefinition::new(
        c"fboundp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_fboundp as *const std::ffi::c_void,
        1305,
    ),
    SubrDefinition::new(
        c"boundp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1306 as *const std::ffi::c_void,
        1306,
    ),
    SubrDefinition::new(
        c"fmakunbound",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1307 as *const std::ffi::c_void,
        1307,
    ),
    SubrDefinition::new(
        c"makunbound",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1308 as *const std::ffi::c_void,
        1308,
    ),
    SubrDefinition::new(
        c"position-symbol",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1309 as *const std::ffi::c_void,
        1309,
    ),
    SubrDefinition::new(
        c"remove-pos-from-symbol",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_remove_pos_from_symbol as *const std::ffi::c_void,
        1310,
    ),
    SubrDefinition::new(
        c"symbol-with-pos-pos",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1311 as *const std::ffi::c_void,
        1311,
    ),
    SubrDefinition::new(
        c"bare-symbol",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1312 as *const std::ffi::c_void,
        1312,
    ),
    SubrDefinition::new(
        c"symbol-name",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1313 as *const std::ffi::c_void,
        1313,
    ),
    SubrDefinition::new(
        c"symbol-plist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1314 as *const std::ffi::c_void,
        1314,
    ),
    SubrDefinition::new(
        c"indirect-function",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1315 as *const std::ffi::c_void,
        1315,
    ),
    SubrDefinition::new(
        c"symbol-function",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_symbol_function as *const std::ffi::c_void,
        1316,
    ),
    SubrDefinition::new(
        c"setcdr",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1317 as *const std::ffi::c_void,
        1317,
    ),
    SubrDefinition::new(
        c"setcar",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1318 as *const std::ffi::c_void,
        1318,
    ),
    SubrDefinition::new(
        c"cdr-safe",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_cdr_safe as *const std::ffi::c_void,
        1319,
    ),
    SubrDefinition::new(
        c"car-safe",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_car_safe as *const std::ffi::c_void,
        1320,
    ),
    SubrDefinition::new(
        c"cdr",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_cdr as *const std::ffi::c_void,
        1321,
    ),
    SubrDefinition::new(
        c"car",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_car as *const std::ffi::c_void,
        1322,
    ),
    SubrDefinition::new(
        c"condition-variable-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1323 as *const std::ffi::c_void,
        1323,
    ),
    SubrDefinition::new(
        c"mutexp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1324 as *const std::ffi::c_void,
        1324,
    ),
    SubrDefinition::new(
        c"threadp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1325 as *const std::ffi::c_void,
        1325,
    ),
    SubrDefinition::new(
        c"char-or-string-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_char_or_string_p as *const std::ffi::c_void,
        1326,
    ),
    SubrDefinition::new(
        c"module-function-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1327 as *const std::ffi::c_void,
        1327,
    ),
    SubrDefinition::new(
        c"closurep",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_closurep as *const std::ffi::c_void,
        1328,
    ),
    SubrDefinition::new(
        c"interpreted-function-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_interpreted_function_p as *const std::ffi::c_void,
        1329,
    ),
    SubrDefinition::new(
        c"byte-code-function-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_byte_code_function_p as *const std::ffi::c_void,
        1330,
    ),
    SubrDefinition::new(
        c"subrp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_subrp as *const std::ffi::c_void,
        1331,
    ),
    SubrDefinition::new(
        c"markerp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_markerp as *const std::ffi::c_void,
        1332,
    ),
    SubrDefinition::new(
        c"bufferp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_bufferp as *const std::ffi::c_void,
        1333,
    ),
    SubrDefinition::new(
        c"sequencep",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1334 as *const std::ffi::c_void,
        1334,
    ),
    SubrDefinition::new(
        c"arrayp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_arrayp as *const std::ffi::c_void,
        1335,
    ),
    SubrDefinition::new(
        c"bool-vector-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1336 as *const std::ffi::c_void,
        1336,
    ),
    SubrDefinition::new(
        c"vector-or-char-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1337 as *const std::ffi::c_void,
        1337,
    ),
    SubrDefinition::new(
        c"char-table-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1338 as *const std::ffi::c_void,
        1338,
    ),
    SubrDefinition::new(
        c"recordp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_recordp as *const std::ffi::c_void,
        1339,
    ),
    SubrDefinition::new(
        c"vectorp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_vectorp as *const std::ffi::c_void,
        1340,
    ),
    SubrDefinition::new(
        c"multibyte-string-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1341 as *const std::ffi::c_void,
        1341,
    ),
    SubrDefinition::new(
        c"stringp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_stringp as *const std::ffi::c_void,
        1342,
    ),
    SubrDefinition::new(
        c"keywordp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_keywordp as *const std::ffi::c_void,
        1343,
    ),
    SubrDefinition::new(
        c"symbolp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_symbolp as *const std::ffi::c_void,
        1344,
    ),
    SubrDefinition::new(
        c"symbol-with-pos-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_symbol_with_pos_p as *const std::ffi::c_void,
        1345,
    ),
    SubrDefinition::new(
        c"bare-symbol-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_bare_symbol_p as *const std::ffi::c_void,
        1346,
    ),
    SubrDefinition::new(
        c"natnump",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_natnump as *const std::ffi::c_void,
        1347,
    ),
    SubrDefinition::new(
        c"floatp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_floatp as *const std::ffi::c_void,
        1348,
    ),
    SubrDefinition::new(
        c"number-or-marker-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_number_or_marker_p as *const std::ffi::c_void,
        1349,
    ),
    SubrDefinition::new(
        c"numberp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_numberp as *const std::ffi::c_void,
        1350,
    ),
    SubrDefinition::new(
        c"integer-or-marker-p",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_integer_or_marker_p as *const std::ffi::c_void,
        1351,
    ),
    SubrDefinition::new(
        c"integerp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_integerp as *const std::ffi::c_void,
        1352,
    ),
    SubrDefinition::new(
        c"atom",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_atom as *const std::ffi::c_void,
        1353,
    ),
    SubrDefinition::new(
        c"consp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_consp as *const std::ffi::c_void,
        1354,
    ),
    SubrDefinition::new(
        c"nlistp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_nlistp as *const std::ffi::c_void,
        1355,
    ),
    SubrDefinition::new(
        c"listp",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_listp as *const std::ffi::c_void,
        1356,
    ),
    SubrDefinition::new(
        c"cl-type-of",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1357 as *const std::ffi::c_void,
        1357,
    ),
    SubrDefinition::new(
        c"type-of",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_type_of as *const std::ffi::c_void,
        1358,
    ),
    SubrDefinition::new(
        c"null",
        1,
        NativeMaxArgs::Fixed(1),
        super::runtime::direct_native_null as *const std::ffi::c_void,
        1359,
    ),
    SubrDefinition::new(
        c"eq",
        2,
        NativeMaxArgs::Fixed(2),
        super::runtime::direct_native_eq as *const std::ffi::c_void,
        1360,
    ),
    SubrDefinition::new(
        c"command-modes",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1361 as *const std::ffi::c_void,
        1361,
    ),
    SubrDefinition::new(
        c"interactive-form",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1362 as *const std::ffi::c_void,
        1362,
    ),
    SubrDefinition::new(
        c"indirect-variable",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1363 as *const std::ffi::c_void,
        1363,
    ),
    SubrDefinition::new(
        c"posn-at-x-y",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1364 as *const std::ffi::c_void,
        1364,
    ),
    SubrDefinition::new(
        c"posn-at-point",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_1365 as *const std::ffi::c_void,
        1365,
    ),
    SubrDefinition::new(
        c"current-input-mode",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1366 as *const std::ffi::c_void,
        1366,
    ),
    SubrDefinition::new(
        c"set-input-mode",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1367 as *const std::ffi::c_void,
        1367,
    ),
    SubrDefinition::new(
        c"set-quit-char",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1368 as *const std::ffi::c_void,
        1368,
    ),
    SubrDefinition::new(
        c"set-input-meta-mode",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1369 as *const std::ffi::c_void,
        1369,
    ),
    SubrDefinition::new(
        c"set-output-flow-control",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1370 as *const std::ffi::c_void,
        1370,
    ),
    SubrDefinition::new(
        c"set-input-interrupt-mode",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1371 as *const std::ffi::c_void,
        1371,
    ),
    SubrDefinition::new(
        c"open-dribble-file",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1372 as *const std::ffi::c_void,
        1372,
    ),
    SubrDefinition::new(
        c"discard-input",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1373 as *const std::ffi::c_void,
        1373,
    ),
    SubrDefinition::new(
        c"top-level",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1374 as *const std::ffi::c_void,
        1374,
    ),
    SubrDefinition::new(
        c"command-error-default-function",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1375 as *const std::ffi::c_void,
        1375,
    ),
    SubrDefinition::new(
        c"recursion-depth",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1376 as *const std::ffi::c_void,
        1376,
    ),
    SubrDefinition::new(
        c"exit-recursive-edit",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1377 as *const std::ffi::c_void,
        1377,
    ),
    SubrDefinition::new(
        c"abort-recursive-edit",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1378 as *const std::ffi::c_void,
        1378,
    ),
    SubrDefinition::new(
        c"suspend-emacs",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1379 as *const std::ffi::c_void,
        1379,
    ),
    SubrDefinition::new(
        c"clear-this-command-keys",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1380 as *const std::ffi::c_void,
        1380,
    ),
    SubrDefinition::new(
        c"set--this-command-keys",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1381 as *const std::ffi::c_void,
        1381,
    ),
    SubrDefinition::new(
        c"this-single-command-raw-keys",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1382 as *const std::ffi::c_void,
        1382,
    ),
    SubrDefinition::new(
        c"this-single-command-keys",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1383 as *const std::ffi::c_void,
        1383,
    ),
    SubrDefinition::new(
        c"this-command-keys-vector",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1384 as *const std::ffi::c_void,
        1384,
    ),
    SubrDefinition::new(
        c"this-command-keys",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1385 as *const std::ffi::c_void,
        1385,
    ),
    SubrDefinition::new(
        c"recent-keys",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1386 as *const std::ffi::c_void,
        1386,
    ),
    SubrDefinition::new(
        c"lossage-size",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1387 as *const std::ffi::c_void,
        1387,
    ),
    SubrDefinition::new(
        c"input-pending-p",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1388 as *const std::ffi::c_void,
        1388,
    ),
    SubrDefinition::new(
        c"internal--track-mouse",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1389 as *const std::ffi::c_void,
        1389,
    ),
    SubrDefinition::new(
        c"recursive-edit",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1390 as *const std::ffi::c_void,
        1390,
    ),
    SubrDefinition::new(
        c"read-key-sequence-vector",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_1391 as *const std::ffi::c_void,
        1391,
    ),
    SubrDefinition::new(
        c"read-key-sequence",
        1,
        NativeMaxArgs::Fixed(6),
        native_subr_1392 as *const std::ffi::c_void,
        1392,
    ),
    SubrDefinition::new(
        c"internal-handle-focus-in",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1393 as *const std::ffi::c_void,
        1393,
    ),
    SubrDefinition::new(
        c"event-convert-list",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1394 as *const std::ffi::c_void,
        1394,
    ),
    SubrDefinition::new(
        c"internal-event-symbol-parse-modifiers",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1395 as *const std::ffi::c_void,
        1395,
    ),
    SubrDefinition::new(
        c"current-idle-time",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1396 as *const std::ffi::c_void,
        1396,
    ),
    SubrDefinition::new(
        c"describe-buffer-bindings",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1397 as *const std::ffi::c_void,
        1397,
    ),
    SubrDefinition::new(
        c"where-is-internal",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_1398 as *const std::ffi::c_void,
        1398,
    ),
    SubrDefinition::new(
        c"text-char-description",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1399 as *const std::ffi::c_void,
        1399,
    ),
    SubrDefinition::new(
        c"single-key-description",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1400 as *const std::ffi::c_void,
        1400,
    ),
    SubrDefinition::new(
        c"describe-vector",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1401 as *const std::ffi::c_void,
        1401,
    ),
    SubrDefinition::new(
        c"help--describe-vector",
        7,
        NativeMaxArgs::Fixed(7),
        native_subr_1402 as *const std::ffi::c_void,
        1402,
    ),
    SubrDefinition::new(
        c"keymap--get-keyelt",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1403 as *const std::ffi::c_void,
        1403,
    ),
    SubrDefinition::new(
        c"key-description",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1404 as *const std::ffi::c_void,
        1404,
    ),
    SubrDefinition::new(
        c"accessible-keymaps",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1405 as *const std::ffi::c_void,
        1405,
    ),
    SubrDefinition::new(
        c"current-active-maps",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_1406 as *const std::ffi::c_void,
        1406,
    ),
    SubrDefinition::new(
        c"current-minor-mode-maps",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1407 as *const std::ffi::c_void,
        1407,
    ),
    SubrDefinition::new(
        c"current-global-map",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1408 as *const std::ffi::c_void,
        1408,
    ),
    SubrDefinition::new(
        c"current-local-map",
        0,
        NativeMaxArgs::Fixed(0),
        native_subr_1409 as *const std::ffi::c_void,
        1409,
    ),
    SubrDefinition::new(
        c"use-local-map",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1410 as *const std::ffi::c_void,
        1410,
    ),
    SubrDefinition::new(
        c"use-global-map",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1411 as *const std::ffi::c_void,
        1411,
    ),
    SubrDefinition::new(
        c"lookup-key",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1412 as *const std::ffi::c_void,
        1412,
    ),
    SubrDefinition::new(
        c"define-key",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1413 as *const std::ffi::c_void,
        1413,
    ),
    SubrDefinition::new(
        c"minor-mode-key-binding",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1414 as *const std::ffi::c_void,
        1414,
    ),
    SubrDefinition::new(
        c"key-binding",
        1,
        NativeMaxArgs::Fixed(4),
        native_subr_1415 as *const std::ffi::c_void,
        1415,
    ),
    SubrDefinition::new(
        c"command-remapping",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1416 as *const std::ffi::c_void,
        1416,
    ),
    SubrDefinition::new(
        c"copy-keymap",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1417 as *const std::ffi::c_void,
        1417,
    ),
    SubrDefinition::new(
        c"map-keymap",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1418 as *const std::ffi::c_void,
        1418,
    ),
    SubrDefinition::new(
        c"map-keymap-internal",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1419 as *const std::ffi::c_void,
        1419,
    ),
    SubrDefinition::new(
        c"make-sparse-keymap",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1420 as *const std::ffi::c_void,
        1420,
    ),
    SubrDefinition::new(
        c"make-keymap",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1421 as *const std::ffi::c_void,
        1421,
    ),
    SubrDefinition::new(
        c"set-keymap-parent",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1422 as *const std::ffi::c_void,
        1422,
    ),
    SubrDefinition::new(
        c"keymap-prompt",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1423 as *const std::ffi::c_void,
        1423,
    ),
    SubrDefinition::new(
        c"keymap-parent",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1424 as *const std::ffi::c_void,
        1424,
    ),
    SubrDefinition::new(
        c"keymapp",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1425 as *const std::ffi::c_void,
        1425,
    ),
    SubrDefinition::new(
        c"color-values-from-color-spec",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1426 as *const std::ffi::c_void,
        1426,
    ),
    SubrDefinition::new(
        c"x-family-fonts",
        0,
        NativeMaxArgs::Fixed(2),
        native_subr_1427 as *const std::ffi::c_void,
        1427,
    ),
    SubrDefinition::new(
        c"internal-face-x-get-resource",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1428 as *const std::ffi::c_void,
        1428,
    ),
    SubrDefinition::new(
        c"x-list-fonts",
        1,
        NativeMaxArgs::Fixed(5),
        native_subr_1429 as *const std::ffi::c_void,
        1429,
    ),
    SubrDefinition::new(
        c"bitmap-spec-p",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1430 as *const std::ffi::c_void,
        1430,
    ),
    SubrDefinition::new(
        c"tty-suppress-bold-inverse-default-colors",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1431 as *const std::ffi::c_void,
        1431,
    ),
    SubrDefinition::new(
        c"clear-face-cache",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1432 as *const std::ffi::c_void,
        1432,
    ),
    SubrDefinition::new(
        c"face-attributes-as-vector",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1433 as *const std::ffi::c_void,
        1433,
    ),
    SubrDefinition::new(
        c"internal-set-alternative-font-registry-alist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1434 as *const std::ffi::c_void,
        1434,
    ),
    SubrDefinition::new(
        c"internal-set-alternative-font-family-alist",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1435 as *const std::ffi::c_void,
        1435,
    ),
    SubrDefinition::new(
        c"internal-set-font-selection-order",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1436 as *const std::ffi::c_void,
        1436,
    ),
    SubrDefinition::new(
        c"color-distance",
        2,
        NativeMaxArgs::Fixed(4),
        native_subr_1437 as *const std::ffi::c_void,
        1437,
    ),
    SubrDefinition::new(
        c"display-supports-face-attributes-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1438 as *const std::ffi::c_void,
        1438,
    ),
    SubrDefinition::new(
        c"frame--face-hash-table",
        0,
        NativeMaxArgs::Fixed(1),
        native_subr_1439 as *const std::ffi::c_void,
        1439,
    ),
    SubrDefinition::new(
        c"face-font",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1440 as *const std::ffi::c_void,
        1440,
    ),
    SubrDefinition::new(
        c"internal-merge-in-global-face",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1441 as *const std::ffi::c_void,
        1441,
    ),
    SubrDefinition::new(
        c"internal-copy-lisp-face",
        4,
        NativeMaxArgs::Fixed(4),
        native_subr_1442 as *const std::ffi::c_void,
        1442,
    ),
    SubrDefinition::new(
        c"internal-lisp-face-empty-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1443 as *const std::ffi::c_void,
        1443,
    ),
    SubrDefinition::new(
        c"internal-lisp-face-equal-p",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1444 as *const std::ffi::c_void,
        1444,
    ),
    SubrDefinition::new(
        c"internal-lisp-face-attribute-values",
        1,
        NativeMaxArgs::Fixed(1),
        native_subr_1445 as *const std::ffi::c_void,
        1445,
    ),
    SubrDefinition::new(
        c"internal-get-lisp-face-attribute",
        2,
        NativeMaxArgs::Fixed(3),
        native_subr_1446 as *const std::ffi::c_void,
        1446,
    ),
    SubrDefinition::new(
        c"merge-face-attribute",
        3,
        NativeMaxArgs::Fixed(3),
        native_subr_1447 as *const std::ffi::c_void,
        1447,
    ),
    SubrDefinition::new(
        c"face-attribute-relative-p",
        2,
        NativeMaxArgs::Fixed(2),
        native_subr_1448 as *const std::ffi::c_void,
        1448,
    ),
    SubrDefinition::new(
        c"color-supported-p",
        1,
        NativeMaxArgs::Fixed(3),
        native_subr_1449 as *const std::ffi::c_void,
        1449,
    ),
    SubrDefinition::new(
        c"color-gray-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1450 as *const std::ffi::c_void,
        1450,
    ),
    SubrDefinition::new(
        c"internal-set-lisp-face-attribute-from-resource",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1451 as *const std::ffi::c_void,
        1451,
    ),
    SubrDefinition::new(
        c"internal-set-lisp-face-attribute",
        3,
        NativeMaxArgs::Fixed(4),
        native_subr_1452 as *const std::ffi::c_void,
        1452,
    ),
    SubrDefinition::new(
        c"internal-lisp-face-p",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1453 as *const std::ffi::c_void,
        1453,
    ),
    SubrDefinition::new(
        c"internal-make-lisp-face",
        1,
        NativeMaxArgs::Fixed(2),
        native_subr_1454 as *const std::ffi::c_void,
        1454,
    ),
];

const ENTRY_0000: Option<DirectPrimitive> = SUBR_DEFINITIONS[0].entry();
const ENTRY_0001: Option<DirectPrimitive> = SUBR_DEFINITIONS[1].entry();
const ENTRY_0002: Option<DirectPrimitive> = SUBR_DEFINITIONS[2].entry();
const ENTRY_0003: Option<DirectPrimitive> = SUBR_DEFINITIONS[3].entry();
const ENTRY_0004: Option<DirectPrimitive> = SUBR_DEFINITIONS[4].entry();
const ENTRY_0005: Option<DirectPrimitive> = SUBR_DEFINITIONS[5].entry();
const ENTRY_0006: Option<DirectPrimitive> = SUBR_DEFINITIONS[6].entry();
const ENTRY_0007: Option<DirectPrimitive> = SUBR_DEFINITIONS[7].entry();
const ENTRY_0008: Option<DirectPrimitive> = SUBR_DEFINITIONS[8].entry();
const ENTRY_0009: Option<DirectPrimitive> = SUBR_DEFINITIONS[9].entry();
const ENTRY_0010: Option<DirectPrimitive> = SUBR_DEFINITIONS[10].entry();
const ENTRY_0011: Option<DirectPrimitive> = SUBR_DEFINITIONS[11].entry();
const ENTRY_0012: Option<DirectPrimitive> = SUBR_DEFINITIONS[12].entry();
const ENTRY_0013: Option<DirectPrimitive> = SUBR_DEFINITIONS[13].entry();
const ENTRY_0014: Option<DirectPrimitive> = SUBR_DEFINITIONS[14].entry();
const ENTRY_0015: Option<DirectPrimitive> = SUBR_DEFINITIONS[15].entry();
const ENTRY_0016: Option<DirectPrimitive> = SUBR_DEFINITIONS[16].entry();
const ENTRY_0017: Option<DirectPrimitive> = SUBR_DEFINITIONS[17].entry();
const ENTRY_0018: Option<DirectPrimitive> = SUBR_DEFINITIONS[18].entry();
const ENTRY_0019: Option<DirectPrimitive> = SUBR_DEFINITIONS[19].entry();
const ENTRY_0020: Option<DirectPrimitive> = SUBR_DEFINITIONS[20].entry();
const ENTRY_0021: Option<DirectPrimitive> = SUBR_DEFINITIONS[21].entry();
const ENTRY_0022: Option<DirectPrimitive> = SUBR_DEFINITIONS[22].entry();
const ENTRY_0023: Option<DirectPrimitive> = SUBR_DEFINITIONS[23].entry();
const ENTRY_0024: Option<DirectPrimitive> = SUBR_DEFINITIONS[24].entry();
const ENTRY_0025: Option<DirectPrimitive> = SUBR_DEFINITIONS[25].entry();
const ENTRY_0026: Option<DirectPrimitive> = SUBR_DEFINITIONS[26].entry();
const ENTRY_0027: Option<DirectPrimitive> = SUBR_DEFINITIONS[27].entry();
const ENTRY_0028: Option<DirectPrimitive> = SUBR_DEFINITIONS[28].entry();
const ENTRY_0029: Option<DirectPrimitive> = SUBR_DEFINITIONS[29].entry();
const ENTRY_0030: Option<DirectPrimitive> = SUBR_DEFINITIONS[30].entry();
const ENTRY_0031: Option<DirectPrimitive> = SUBR_DEFINITIONS[31].entry();
const ENTRY_0032: Option<DirectPrimitive> = SUBR_DEFINITIONS[32].entry();
const ENTRY_0033: Option<DirectPrimitive> = SUBR_DEFINITIONS[33].entry();
const ENTRY_0034: Option<DirectPrimitive> = SUBR_DEFINITIONS[34].entry();
const ENTRY_0035: Option<DirectPrimitive> = SUBR_DEFINITIONS[35].entry();
const ENTRY_0036: Option<DirectPrimitive> = SUBR_DEFINITIONS[36].entry();
const ENTRY_0037: Option<DirectPrimitive> = SUBR_DEFINITIONS[37].entry();
const ENTRY_0038: Option<DirectPrimitive> = SUBR_DEFINITIONS[38].entry();
const ENTRY_0039: Option<DirectPrimitive> = SUBR_DEFINITIONS[39].entry();
const ENTRY_0040: Option<DirectPrimitive> = SUBR_DEFINITIONS[40].entry();
const ENTRY_0041: Option<DirectPrimitive> = SUBR_DEFINITIONS[41].entry();
const ENTRY_0042: Option<DirectPrimitive> = SUBR_DEFINITIONS[42].entry();
const ENTRY_0043: Option<DirectPrimitive> = SUBR_DEFINITIONS[43].entry();
const ENTRY_0044: Option<DirectPrimitive> = SUBR_DEFINITIONS[44].entry();
const ENTRY_0045: Option<DirectPrimitive> = SUBR_DEFINITIONS[45].entry();
const ENTRY_0046: Option<DirectPrimitive> = SUBR_DEFINITIONS[46].entry();
const ENTRY_0047: Option<DirectPrimitive> = SUBR_DEFINITIONS[47].entry();
const ENTRY_0048: Option<DirectPrimitive> = SUBR_DEFINITIONS[48].entry();
const ENTRY_0049: Option<DirectPrimitive> = SUBR_DEFINITIONS[49].entry();
const ENTRY_0050: Option<DirectPrimitive> = SUBR_DEFINITIONS[50].entry();
const ENTRY_0051: Option<DirectPrimitive> = SUBR_DEFINITIONS[51].entry();
const ENTRY_0052: Option<DirectPrimitive> = SUBR_DEFINITIONS[52].entry();
const ENTRY_0053: Option<DirectPrimitive> = SUBR_DEFINITIONS[53].entry();
const ENTRY_0054: Option<DirectPrimitive> = SUBR_DEFINITIONS[54].entry();
const ENTRY_0055: Option<DirectPrimitive> = SUBR_DEFINITIONS[55].entry();
const ENTRY_0056: Option<DirectPrimitive> = SUBR_DEFINITIONS[56].entry();
const ENTRY_0057: Option<DirectPrimitive> = SUBR_DEFINITIONS[57].entry();
const ENTRY_0058: Option<DirectPrimitive> = SUBR_DEFINITIONS[58].entry();
const ENTRY_0059: Option<DirectPrimitive> = SUBR_DEFINITIONS[59].entry();
const ENTRY_0060: Option<DirectPrimitive> = SUBR_DEFINITIONS[60].entry();
const ENTRY_0061: Option<DirectPrimitive> = SUBR_DEFINITIONS[61].entry();
const ENTRY_0062: Option<DirectPrimitive> = SUBR_DEFINITIONS[62].entry();
const ENTRY_0063: Option<DirectPrimitive> = SUBR_DEFINITIONS[63].entry();
const ENTRY_0064: Option<DirectPrimitive> = SUBR_DEFINITIONS[64].entry();
const ENTRY_0065: Option<DirectPrimitive> = SUBR_DEFINITIONS[65].entry();
const ENTRY_0066: Option<DirectPrimitive> = SUBR_DEFINITIONS[66].entry();
const ENTRY_0067: Option<DirectPrimitive> = SUBR_DEFINITIONS[67].entry();
const ENTRY_0068: Option<DirectPrimitive> = SUBR_DEFINITIONS[68].entry();
const ENTRY_0069: Option<DirectPrimitive> = SUBR_DEFINITIONS[69].entry();
const ENTRY_0070: Option<DirectPrimitive> = SUBR_DEFINITIONS[70].entry();
const ENTRY_0071: Option<DirectPrimitive> = SUBR_DEFINITIONS[71].entry();
const ENTRY_0072: Option<DirectPrimitive> = SUBR_DEFINITIONS[72].entry();
const ENTRY_0073: Option<DirectPrimitive> = SUBR_DEFINITIONS[73].entry();
const ENTRY_0074: Option<DirectPrimitive> = SUBR_DEFINITIONS[74].entry();
const ENTRY_0075: Option<DirectPrimitive> = SUBR_DEFINITIONS[75].entry();
const ENTRY_0076: Option<DirectPrimitive> = SUBR_DEFINITIONS[76].entry();
const ENTRY_0077: Option<DirectPrimitive> = SUBR_DEFINITIONS[77].entry();
const ENTRY_0078: Option<DirectPrimitive> = SUBR_DEFINITIONS[78].entry();
const ENTRY_0079: Option<DirectPrimitive> = SUBR_DEFINITIONS[79].entry();
const ENTRY_0080: Option<DirectPrimitive> = SUBR_DEFINITIONS[80].entry();
const ENTRY_0081: Option<DirectPrimitive> = SUBR_DEFINITIONS[81].entry();
const ENTRY_0082: Option<DirectPrimitive> = SUBR_DEFINITIONS[82].entry();
const ENTRY_0083: Option<DirectPrimitive> = SUBR_DEFINITIONS[83].entry();
const ENTRY_0084: Option<DirectPrimitive> = SUBR_DEFINITIONS[84].entry();
const ENTRY_0085: Option<DirectPrimitive> = SUBR_DEFINITIONS[85].entry();
const ENTRY_0086: Option<DirectPrimitive> = SUBR_DEFINITIONS[86].entry();
const ENTRY_0087: Option<DirectPrimitive> = SUBR_DEFINITIONS[87].entry();
const ENTRY_0088: Option<DirectPrimitive> = SUBR_DEFINITIONS[88].entry();
const ENTRY_0089: Option<DirectPrimitive> = SUBR_DEFINITIONS[89].entry();
const ENTRY_0090: Option<DirectPrimitive> = SUBR_DEFINITIONS[90].entry();
const ENTRY_0091: Option<DirectPrimitive> = SUBR_DEFINITIONS[91].entry();
const ENTRY_0092: Option<DirectPrimitive> = SUBR_DEFINITIONS[92].entry();
const ENTRY_0093: Option<DirectPrimitive> = SUBR_DEFINITIONS[93].entry();
const ENTRY_0094: Option<DirectPrimitive> = SUBR_DEFINITIONS[94].entry();
const ENTRY_0095: Option<DirectPrimitive> = SUBR_DEFINITIONS[95].entry();
const ENTRY_0096: Option<DirectPrimitive> = SUBR_DEFINITIONS[96].entry();
const ENTRY_0097: Option<DirectPrimitive> = SUBR_DEFINITIONS[97].entry();
const ENTRY_0098: Option<DirectPrimitive> = SUBR_DEFINITIONS[98].entry();
const ENTRY_0099: Option<DirectPrimitive> = SUBR_DEFINITIONS[99].entry();
const ENTRY_0100: Option<DirectPrimitive> = SUBR_DEFINITIONS[100].entry();
const ENTRY_0101: Option<DirectPrimitive> = SUBR_DEFINITIONS[101].entry();
const ENTRY_0102: Option<DirectPrimitive> = SUBR_DEFINITIONS[102].entry();
const ENTRY_0103: Option<DirectPrimitive> = SUBR_DEFINITIONS[103].entry();
const ENTRY_0104: Option<DirectPrimitive> = SUBR_DEFINITIONS[104].entry();
const ENTRY_0105: Option<DirectPrimitive> = SUBR_DEFINITIONS[105].entry();
const ENTRY_0106: Option<DirectPrimitive> = SUBR_DEFINITIONS[106].entry();
const ENTRY_0107: Option<DirectPrimitive> = SUBR_DEFINITIONS[107].entry();
const ENTRY_0108: Option<DirectPrimitive> = SUBR_DEFINITIONS[108].entry();
const ENTRY_0109: Option<DirectPrimitive> = SUBR_DEFINITIONS[109].entry();
const ENTRY_0110: Option<DirectPrimitive> = SUBR_DEFINITIONS[110].entry();
const ENTRY_0111: Option<DirectPrimitive> = SUBR_DEFINITIONS[111].entry();
const ENTRY_0112: Option<DirectPrimitive> = SUBR_DEFINITIONS[112].entry();
const ENTRY_0113: Option<DirectPrimitive> = SUBR_DEFINITIONS[113].entry();
const ENTRY_0114: Option<DirectPrimitive> = SUBR_DEFINITIONS[114].entry();
const ENTRY_0115: Option<DirectPrimitive> = SUBR_DEFINITIONS[115].entry();
const ENTRY_0116: Option<DirectPrimitive> = SUBR_DEFINITIONS[116].entry();
const ENTRY_0117: Option<DirectPrimitive> = SUBR_DEFINITIONS[117].entry();
const ENTRY_0118: Option<DirectPrimitive> = SUBR_DEFINITIONS[118].entry();
const ENTRY_0119: Option<DirectPrimitive> = SUBR_DEFINITIONS[119].entry();
const ENTRY_0120: Option<DirectPrimitive> = SUBR_DEFINITIONS[120].entry();
const ENTRY_0121: Option<DirectPrimitive> = SUBR_DEFINITIONS[121].entry();
const ENTRY_0122: Option<DirectPrimitive> = SUBR_DEFINITIONS[122].entry();
const ENTRY_0123: Option<DirectPrimitive> = SUBR_DEFINITIONS[123].entry();
const ENTRY_0124: Option<DirectPrimitive> = SUBR_DEFINITIONS[124].entry();
const ENTRY_0125: Option<DirectPrimitive> = SUBR_DEFINITIONS[125].entry();
const ENTRY_0126: Option<DirectPrimitive> = SUBR_DEFINITIONS[126].entry();
const ENTRY_0127: Option<DirectPrimitive> = SUBR_DEFINITIONS[127].entry();
const ENTRY_0128: Option<DirectPrimitive> = SUBR_DEFINITIONS[128].entry();
const ENTRY_0129: Option<DirectPrimitive> = SUBR_DEFINITIONS[129].entry();
const ENTRY_0130: Option<DirectPrimitive> = SUBR_DEFINITIONS[130].entry();
const ENTRY_0131: Option<DirectPrimitive> = SUBR_DEFINITIONS[131].entry();
const ENTRY_0132: Option<DirectPrimitive> = SUBR_DEFINITIONS[132].entry();
const ENTRY_0133: Option<DirectPrimitive> = SUBR_DEFINITIONS[133].entry();
const ENTRY_0134: Option<DirectPrimitive> = SUBR_DEFINITIONS[134].entry();
const ENTRY_0135: Option<DirectPrimitive> = SUBR_DEFINITIONS[135].entry();
const ENTRY_0136: Option<DirectPrimitive> = SUBR_DEFINITIONS[136].entry();
const ENTRY_0137: Option<DirectPrimitive> = SUBR_DEFINITIONS[137].entry();
const ENTRY_0138: Option<DirectPrimitive> = SUBR_DEFINITIONS[138].entry();
const ENTRY_0139: Option<DirectPrimitive> = SUBR_DEFINITIONS[139].entry();
const ENTRY_0140: Option<DirectPrimitive> = SUBR_DEFINITIONS[140].entry();
const ENTRY_0141: Option<DirectPrimitive> = SUBR_DEFINITIONS[141].entry();
const ENTRY_0142: Option<DirectPrimitive> = SUBR_DEFINITIONS[142].entry();
const ENTRY_0143: Option<DirectPrimitive> = SUBR_DEFINITIONS[143].entry();
const ENTRY_0144: Option<DirectPrimitive> = SUBR_DEFINITIONS[144].entry();
const ENTRY_0145: Option<DirectPrimitive> = SUBR_DEFINITIONS[145].entry();
const ENTRY_0146: Option<DirectPrimitive> = SUBR_DEFINITIONS[146].entry();
const ENTRY_0147: Option<DirectPrimitive> = SUBR_DEFINITIONS[147].entry();
const ENTRY_0148: Option<DirectPrimitive> = SUBR_DEFINITIONS[148].entry();
const ENTRY_0149: Option<DirectPrimitive> = SUBR_DEFINITIONS[149].entry();
const ENTRY_0150: Option<DirectPrimitive> = SUBR_DEFINITIONS[150].entry();
const ENTRY_0151: Option<DirectPrimitive> = SUBR_DEFINITIONS[151].entry();
const ENTRY_0152: Option<DirectPrimitive> = SUBR_DEFINITIONS[152].entry();
const ENTRY_0153: Option<DirectPrimitive> = SUBR_DEFINITIONS[153].entry();
const ENTRY_0154: Option<DirectPrimitive> = SUBR_DEFINITIONS[154].entry();
const ENTRY_0155: Option<DirectPrimitive> = SUBR_DEFINITIONS[155].entry();
const ENTRY_0156: Option<DirectPrimitive> = SUBR_DEFINITIONS[156].entry();
const ENTRY_0157: Option<DirectPrimitive> = SUBR_DEFINITIONS[157].entry();
const ENTRY_0158: Option<DirectPrimitive> = SUBR_DEFINITIONS[158].entry();
const ENTRY_0159: Option<DirectPrimitive> = SUBR_DEFINITIONS[159].entry();
const ENTRY_0160: Option<DirectPrimitive> = SUBR_DEFINITIONS[160].entry();
const ENTRY_0161: Option<DirectPrimitive> = SUBR_DEFINITIONS[161].entry();
const ENTRY_0162: Option<DirectPrimitive> = SUBR_DEFINITIONS[162].entry();
const ENTRY_0163: Option<DirectPrimitive> = SUBR_DEFINITIONS[163].entry();
const ENTRY_0164: Option<DirectPrimitive> = SUBR_DEFINITIONS[164].entry();
const ENTRY_0165: Option<DirectPrimitive> = SUBR_DEFINITIONS[165].entry();
const ENTRY_0166: Option<DirectPrimitive> = SUBR_DEFINITIONS[166].entry();
const ENTRY_0167: Option<DirectPrimitive> = SUBR_DEFINITIONS[167].entry();
const ENTRY_0168: Option<DirectPrimitive> = SUBR_DEFINITIONS[168].entry();
const ENTRY_0169: Option<DirectPrimitive> = SUBR_DEFINITIONS[169].entry();
const ENTRY_0170: Option<DirectPrimitive> = SUBR_DEFINITIONS[170].entry();
const ENTRY_0171: Option<DirectPrimitive> = SUBR_DEFINITIONS[171].entry();
const ENTRY_0172: Option<DirectPrimitive> = SUBR_DEFINITIONS[172].entry();
const ENTRY_0173: Option<DirectPrimitive> = SUBR_DEFINITIONS[173].entry();
const ENTRY_0174: Option<DirectPrimitive> = SUBR_DEFINITIONS[174].entry();
const ENTRY_0175: Option<DirectPrimitive> = SUBR_DEFINITIONS[175].entry();
const ENTRY_0176: Option<DirectPrimitive> = SUBR_DEFINITIONS[176].entry();
const ENTRY_0177: Option<DirectPrimitive> = SUBR_DEFINITIONS[177].entry();
const ENTRY_0178: Option<DirectPrimitive> = SUBR_DEFINITIONS[178].entry();
const ENTRY_0179: Option<DirectPrimitive> = SUBR_DEFINITIONS[179].entry();
const ENTRY_0180: Option<DirectPrimitive> = SUBR_DEFINITIONS[180].entry();
const ENTRY_0181: Option<DirectPrimitive> = SUBR_DEFINITIONS[181].entry();
const ENTRY_0182: Option<DirectPrimitive> = SUBR_DEFINITIONS[182].entry();
const ENTRY_0183: Option<DirectPrimitive> = SUBR_DEFINITIONS[183].entry();
const ENTRY_0184: Option<DirectPrimitive> = SUBR_DEFINITIONS[184].entry();
const ENTRY_0185: Option<DirectPrimitive> = SUBR_DEFINITIONS[185].entry();
const ENTRY_0186: Option<DirectPrimitive> = SUBR_DEFINITIONS[186].entry();
const ENTRY_0187: Option<DirectPrimitive> = SUBR_DEFINITIONS[187].entry();
const ENTRY_0188: Option<DirectPrimitive> = SUBR_DEFINITIONS[188].entry();
const ENTRY_0189: Option<DirectPrimitive> = SUBR_DEFINITIONS[189].entry();
const ENTRY_0190: Option<DirectPrimitive> = SUBR_DEFINITIONS[190].entry();
const ENTRY_0191: Option<DirectPrimitive> = SUBR_DEFINITIONS[191].entry();
const ENTRY_0192: Option<DirectPrimitive> = SUBR_DEFINITIONS[192].entry();
const ENTRY_0193: Option<DirectPrimitive> = SUBR_DEFINITIONS[193].entry();
const ENTRY_0194: Option<DirectPrimitive> = SUBR_DEFINITIONS[194].entry();
const ENTRY_0195: Option<DirectPrimitive> = SUBR_DEFINITIONS[195].entry();
const ENTRY_0196: Option<DirectPrimitive> = SUBR_DEFINITIONS[196].entry();
const ENTRY_0197: Option<DirectPrimitive> = SUBR_DEFINITIONS[197].entry();
const ENTRY_0198: Option<DirectPrimitive> = SUBR_DEFINITIONS[198].entry();
const ENTRY_0199: Option<DirectPrimitive> = SUBR_DEFINITIONS[199].entry();
const ENTRY_0200: Option<DirectPrimitive> = SUBR_DEFINITIONS[200].entry();
const ENTRY_0201: Option<DirectPrimitive> = SUBR_DEFINITIONS[201].entry();
const ENTRY_0202: Option<DirectPrimitive> = SUBR_DEFINITIONS[202].entry();
const ENTRY_0203: Option<DirectPrimitive> = SUBR_DEFINITIONS[203].entry();
const ENTRY_0204: Option<DirectPrimitive> = SUBR_DEFINITIONS[204].entry();
const ENTRY_0205: Option<DirectPrimitive> = SUBR_DEFINITIONS[205].entry();
const ENTRY_0206: Option<DirectPrimitive> = SUBR_DEFINITIONS[206].entry();
const ENTRY_0207: Option<DirectPrimitive> = SUBR_DEFINITIONS[207].entry();
const ENTRY_0208: Option<DirectPrimitive> = SUBR_DEFINITIONS[208].entry();
const ENTRY_0209: Option<DirectPrimitive> = SUBR_DEFINITIONS[209].entry();
const ENTRY_0210: Option<DirectPrimitive> = SUBR_DEFINITIONS[210].entry();
const ENTRY_0211: Option<DirectPrimitive> = SUBR_DEFINITIONS[211].entry();
const ENTRY_0212: Option<DirectPrimitive> = SUBR_DEFINITIONS[212].entry();
const ENTRY_0213: Option<DirectPrimitive> = SUBR_DEFINITIONS[213].entry();
const ENTRY_0214: Option<DirectPrimitive> = SUBR_DEFINITIONS[214].entry();
const ENTRY_0215: Option<DirectPrimitive> = SUBR_DEFINITIONS[215].entry();
const ENTRY_0216: Option<DirectPrimitive> = SUBR_DEFINITIONS[216].entry();
const ENTRY_0217: Option<DirectPrimitive> = SUBR_DEFINITIONS[217].entry();
const ENTRY_0218: Option<DirectPrimitive> = SUBR_DEFINITIONS[218].entry();
const ENTRY_0219: Option<DirectPrimitive> = SUBR_DEFINITIONS[219].entry();
const ENTRY_0220: Option<DirectPrimitive> = SUBR_DEFINITIONS[220].entry();
const ENTRY_0221: Option<DirectPrimitive> = SUBR_DEFINITIONS[221].entry();
const ENTRY_0222: Option<DirectPrimitive> = SUBR_DEFINITIONS[222].entry();
const ENTRY_0223: Option<DirectPrimitive> = SUBR_DEFINITIONS[223].entry();
const ENTRY_0224: Option<DirectPrimitive> = SUBR_DEFINITIONS[224].entry();
const ENTRY_0225: Option<DirectPrimitive> = SUBR_DEFINITIONS[225].entry();
const ENTRY_0226: Option<DirectPrimitive> = SUBR_DEFINITIONS[226].entry();
const ENTRY_0227: Option<DirectPrimitive> = SUBR_DEFINITIONS[227].entry();
const ENTRY_0228: Option<DirectPrimitive> = SUBR_DEFINITIONS[228].entry();
const ENTRY_0229: Option<DirectPrimitive> = SUBR_DEFINITIONS[229].entry();
const ENTRY_0230: Option<DirectPrimitive> = SUBR_DEFINITIONS[230].entry();
const ENTRY_0231: Option<DirectPrimitive> = SUBR_DEFINITIONS[231].entry();
const ENTRY_0232: Option<DirectPrimitive> = SUBR_DEFINITIONS[232].entry();
const ENTRY_0233: Option<DirectPrimitive> = SUBR_DEFINITIONS[233].entry();
const ENTRY_0234: Option<DirectPrimitive> = SUBR_DEFINITIONS[234].entry();
const ENTRY_0235: Option<DirectPrimitive> = SUBR_DEFINITIONS[235].entry();
const ENTRY_0236: Option<DirectPrimitive> = SUBR_DEFINITIONS[236].entry();
const ENTRY_0237: Option<DirectPrimitive> = SUBR_DEFINITIONS[237].entry();
const ENTRY_0238: Option<DirectPrimitive> = SUBR_DEFINITIONS[238].entry();
const ENTRY_0239: Option<DirectPrimitive> = SUBR_DEFINITIONS[239].entry();
const ENTRY_0240: Option<DirectPrimitive> = SUBR_DEFINITIONS[240].entry();
const ENTRY_0241: Option<DirectPrimitive> = SUBR_DEFINITIONS[241].entry();
const ENTRY_0242: Option<DirectPrimitive> = SUBR_DEFINITIONS[242].entry();
const ENTRY_0243: Option<DirectPrimitive> = SUBR_DEFINITIONS[243].entry();
const ENTRY_0244: Option<DirectPrimitive> = SUBR_DEFINITIONS[244].entry();
const ENTRY_0245: Option<DirectPrimitive> = SUBR_DEFINITIONS[245].entry();
const ENTRY_0246: Option<DirectPrimitive> = SUBR_DEFINITIONS[246].entry();
const ENTRY_0247: Option<DirectPrimitive> = SUBR_DEFINITIONS[247].entry();
const ENTRY_0248: Option<DirectPrimitive> = SUBR_DEFINITIONS[248].entry();
const ENTRY_0249: Option<DirectPrimitive> = SUBR_DEFINITIONS[249].entry();
const ENTRY_0250: Option<DirectPrimitive> = SUBR_DEFINITIONS[250].entry();
const ENTRY_0251: Option<DirectPrimitive> = SUBR_DEFINITIONS[251].entry();
const ENTRY_0252: Option<DirectPrimitive> = SUBR_DEFINITIONS[252].entry();
const ENTRY_0253: Option<DirectPrimitive> = SUBR_DEFINITIONS[253].entry();
const ENTRY_0254: Option<DirectPrimitive> = SUBR_DEFINITIONS[254].entry();
const ENTRY_0255: Option<DirectPrimitive> = SUBR_DEFINITIONS[255].entry();
const ENTRY_0256: Option<DirectPrimitive> = SUBR_DEFINITIONS[256].entry();
const ENTRY_0257: Option<DirectPrimitive> = SUBR_DEFINITIONS[257].entry();
const ENTRY_0258: Option<DirectPrimitive> = SUBR_DEFINITIONS[258].entry();
const ENTRY_0259: Option<DirectPrimitive> = SUBR_DEFINITIONS[259].entry();
const ENTRY_0260: Option<DirectPrimitive> = SUBR_DEFINITIONS[260].entry();
const ENTRY_0261: Option<DirectPrimitive> = SUBR_DEFINITIONS[261].entry();
const ENTRY_0262: Option<DirectPrimitive> = SUBR_DEFINITIONS[262].entry();
const ENTRY_0263: Option<DirectPrimitive> = SUBR_DEFINITIONS[263].entry();
const ENTRY_0264: Option<DirectPrimitive> = SUBR_DEFINITIONS[264].entry();
const ENTRY_0265: Option<DirectPrimitive> = SUBR_DEFINITIONS[265].entry();
const ENTRY_0266: Option<DirectPrimitive> = SUBR_DEFINITIONS[266].entry();
const ENTRY_0267: Option<DirectPrimitive> = SUBR_DEFINITIONS[267].entry();
const ENTRY_0268: Option<DirectPrimitive> = SUBR_DEFINITIONS[268].entry();
const ENTRY_0269: Option<DirectPrimitive> = SUBR_DEFINITIONS[269].entry();
const ENTRY_0270: Option<DirectPrimitive> = SUBR_DEFINITIONS[270].entry();
const ENTRY_0271: Option<DirectPrimitive> = SUBR_DEFINITIONS[271].entry();
const ENTRY_0272: Option<DirectPrimitive> = SUBR_DEFINITIONS[272].entry();
const ENTRY_0273: Option<DirectPrimitive> = SUBR_DEFINITIONS[273].entry();
const ENTRY_0274: Option<DirectPrimitive> = SUBR_DEFINITIONS[274].entry();
const ENTRY_0275: Option<DirectPrimitive> = SUBR_DEFINITIONS[275].entry();
const ENTRY_0276: Option<DirectPrimitive> = SUBR_DEFINITIONS[276].entry();
const ENTRY_0277: Option<DirectPrimitive> = SUBR_DEFINITIONS[277].entry();
const ENTRY_0278: Option<DirectPrimitive> = SUBR_DEFINITIONS[278].entry();
const ENTRY_0279: Option<DirectPrimitive> = SUBR_DEFINITIONS[279].entry();
const ENTRY_0280: Option<DirectPrimitive> = SUBR_DEFINITIONS[280].entry();
const ENTRY_0281: Option<DirectPrimitive> = SUBR_DEFINITIONS[281].entry();
const ENTRY_0282: Option<DirectPrimitive> = SUBR_DEFINITIONS[282].entry();
const ENTRY_0283: Option<DirectPrimitive> = SUBR_DEFINITIONS[283].entry();
const ENTRY_0284: Option<DirectPrimitive> = SUBR_DEFINITIONS[284].entry();
const ENTRY_0285: Option<DirectPrimitive> = SUBR_DEFINITIONS[285].entry();
const ENTRY_0286: Option<DirectPrimitive> = SUBR_DEFINITIONS[286].entry();
const ENTRY_0287: Option<DirectPrimitive> = SUBR_DEFINITIONS[287].entry();
const ENTRY_0288: Option<DirectPrimitive> = SUBR_DEFINITIONS[288].entry();
const ENTRY_0289: Option<DirectPrimitive> = SUBR_DEFINITIONS[289].entry();
const ENTRY_0290: Option<DirectPrimitive> = SUBR_DEFINITIONS[290].entry();
const ENTRY_0291: Option<DirectPrimitive> = SUBR_DEFINITIONS[291].entry();
const ENTRY_0292: Option<DirectPrimitive> = SUBR_DEFINITIONS[292].entry();
const ENTRY_0293: Option<DirectPrimitive> = SUBR_DEFINITIONS[293].entry();
const ENTRY_0294: Option<DirectPrimitive> = SUBR_DEFINITIONS[294].entry();
const ENTRY_0295: Option<DirectPrimitive> = SUBR_DEFINITIONS[295].entry();
const ENTRY_0296: Option<DirectPrimitive> = SUBR_DEFINITIONS[296].entry();
const ENTRY_0297: Option<DirectPrimitive> = SUBR_DEFINITIONS[297].entry();
const ENTRY_0298: Option<DirectPrimitive> = SUBR_DEFINITIONS[298].entry();
const ENTRY_0299: Option<DirectPrimitive> = SUBR_DEFINITIONS[299].entry();
const ENTRY_0300: Option<DirectPrimitive> = SUBR_DEFINITIONS[300].entry();
const ENTRY_0301: Option<DirectPrimitive> = SUBR_DEFINITIONS[301].entry();
const ENTRY_0302: Option<DirectPrimitive> = SUBR_DEFINITIONS[302].entry();
const ENTRY_0303: Option<DirectPrimitive> = SUBR_DEFINITIONS[303].entry();
const ENTRY_0304: Option<DirectPrimitive> = SUBR_DEFINITIONS[304].entry();
const ENTRY_0305: Option<DirectPrimitive> = SUBR_DEFINITIONS[305].entry();
const ENTRY_0306: Option<DirectPrimitive> = SUBR_DEFINITIONS[306].entry();
const ENTRY_0307: Option<DirectPrimitive> = SUBR_DEFINITIONS[307].entry();
const ENTRY_0308: Option<DirectPrimitive> = SUBR_DEFINITIONS[308].entry();
const ENTRY_0309: Option<DirectPrimitive> = SUBR_DEFINITIONS[309].entry();
const ENTRY_0310: Option<DirectPrimitive> = SUBR_DEFINITIONS[310].entry();
const ENTRY_0311: Option<DirectPrimitive> = SUBR_DEFINITIONS[311].entry();
const ENTRY_0312: Option<DirectPrimitive> = SUBR_DEFINITIONS[312].entry();
const ENTRY_0313: Option<DirectPrimitive> = SUBR_DEFINITIONS[313].entry();
const ENTRY_0314: Option<DirectPrimitive> = SUBR_DEFINITIONS[314].entry();
const ENTRY_0315: Option<DirectPrimitive> = SUBR_DEFINITIONS[315].entry();
const ENTRY_0316: Option<DirectPrimitive> = SUBR_DEFINITIONS[316].entry();
const ENTRY_0317: Option<DirectPrimitive> = SUBR_DEFINITIONS[317].entry();
const ENTRY_0318: Option<DirectPrimitive> = SUBR_DEFINITIONS[318].entry();
const ENTRY_0319: Option<DirectPrimitive> = SUBR_DEFINITIONS[319].entry();
const ENTRY_0320: Option<DirectPrimitive> = SUBR_DEFINITIONS[320].entry();
const ENTRY_0321: Option<DirectPrimitive> = SUBR_DEFINITIONS[321].entry();
const ENTRY_0322: Option<DirectPrimitive> = SUBR_DEFINITIONS[322].entry();
const ENTRY_0323: Option<DirectPrimitive> = SUBR_DEFINITIONS[323].entry();
const ENTRY_0324: Option<DirectPrimitive> = SUBR_DEFINITIONS[324].entry();
const ENTRY_0325: Option<DirectPrimitive> = SUBR_DEFINITIONS[325].entry();
const ENTRY_0326: Option<DirectPrimitive> = SUBR_DEFINITIONS[326].entry();
const ENTRY_0327: Option<DirectPrimitive> = SUBR_DEFINITIONS[327].entry();
const ENTRY_0328: Option<DirectPrimitive> = SUBR_DEFINITIONS[328].entry();
const ENTRY_0329: Option<DirectPrimitive> = SUBR_DEFINITIONS[329].entry();
const ENTRY_0330: Option<DirectPrimitive> = SUBR_DEFINITIONS[330].entry();
const ENTRY_0331: Option<DirectPrimitive> = SUBR_DEFINITIONS[331].entry();
const ENTRY_0332: Option<DirectPrimitive> = SUBR_DEFINITIONS[332].entry();
const ENTRY_0333: Option<DirectPrimitive> = SUBR_DEFINITIONS[333].entry();
const ENTRY_0334: Option<DirectPrimitive> = SUBR_DEFINITIONS[334].entry();
const ENTRY_0335: Option<DirectPrimitive> = SUBR_DEFINITIONS[335].entry();
const ENTRY_0336: Option<DirectPrimitive> = SUBR_DEFINITIONS[336].entry();
const ENTRY_0337: Option<DirectPrimitive> = SUBR_DEFINITIONS[337].entry();
const ENTRY_0338: Option<DirectPrimitive> = SUBR_DEFINITIONS[338].entry();
const ENTRY_0339: Option<DirectPrimitive> = SUBR_DEFINITIONS[339].entry();
const ENTRY_0340: Option<DirectPrimitive> = SUBR_DEFINITIONS[340].entry();
const ENTRY_0341: Option<DirectPrimitive> = SUBR_DEFINITIONS[341].entry();
const ENTRY_0342: Option<DirectPrimitive> = SUBR_DEFINITIONS[342].entry();
const ENTRY_0343: Option<DirectPrimitive> = SUBR_DEFINITIONS[343].entry();
const ENTRY_0344: Option<DirectPrimitive> = SUBR_DEFINITIONS[344].entry();
const ENTRY_0345: Option<DirectPrimitive> = SUBR_DEFINITIONS[345].entry();
const ENTRY_0346: Option<DirectPrimitive> = SUBR_DEFINITIONS[346].entry();
const ENTRY_0347: Option<DirectPrimitive> = SUBR_DEFINITIONS[347].entry();
const ENTRY_0348: Option<DirectPrimitive> = SUBR_DEFINITIONS[348].entry();
const ENTRY_0349: Option<DirectPrimitive> = SUBR_DEFINITIONS[349].entry();
const ENTRY_0350: Option<DirectPrimitive> = SUBR_DEFINITIONS[350].entry();
const ENTRY_0351: Option<DirectPrimitive> = SUBR_DEFINITIONS[351].entry();
const ENTRY_0352: Option<DirectPrimitive> = SUBR_DEFINITIONS[352].entry();
const ENTRY_0353: Option<DirectPrimitive> = SUBR_DEFINITIONS[353].entry();
const ENTRY_0354: Option<DirectPrimitive> = SUBR_DEFINITIONS[354].entry();
const ENTRY_0355: Option<DirectPrimitive> = SUBR_DEFINITIONS[355].entry();
const ENTRY_0356: Option<DirectPrimitive> = SUBR_DEFINITIONS[356].entry();
const ENTRY_0357: Option<DirectPrimitive> = SUBR_DEFINITIONS[357].entry();
const ENTRY_0358: Option<DirectPrimitive> = SUBR_DEFINITIONS[358].entry();
const ENTRY_0359: Option<DirectPrimitive> = SUBR_DEFINITIONS[359].entry();
const ENTRY_0360: Option<DirectPrimitive> = SUBR_DEFINITIONS[360].entry();
const ENTRY_0361: Option<DirectPrimitive> = SUBR_DEFINITIONS[361].entry();
const ENTRY_0362: Option<DirectPrimitive> = SUBR_DEFINITIONS[362].entry();
const ENTRY_0363: Option<DirectPrimitive> = SUBR_DEFINITIONS[363].entry();
const ENTRY_0364: Option<DirectPrimitive> = SUBR_DEFINITIONS[364].entry();
const ENTRY_0365: Option<DirectPrimitive> = SUBR_DEFINITIONS[365].entry();
const ENTRY_0366: Option<DirectPrimitive> = SUBR_DEFINITIONS[366].entry();
const ENTRY_0367: Option<DirectPrimitive> = SUBR_DEFINITIONS[367].entry();
const ENTRY_0368: Option<DirectPrimitive> = SUBR_DEFINITIONS[368].entry();
const ENTRY_0369: Option<DirectPrimitive> = SUBR_DEFINITIONS[369].entry();
const ENTRY_0370: Option<DirectPrimitive> = SUBR_DEFINITIONS[370].entry();
const ENTRY_0371: Option<DirectPrimitive> = SUBR_DEFINITIONS[371].entry();
const ENTRY_0372: Option<DirectPrimitive> = SUBR_DEFINITIONS[372].entry();
const ENTRY_0373: Option<DirectPrimitive> = SUBR_DEFINITIONS[373].entry();
const ENTRY_0374: Option<DirectPrimitive> = SUBR_DEFINITIONS[374].entry();
const ENTRY_0375: Option<DirectPrimitive> = SUBR_DEFINITIONS[375].entry();
const ENTRY_0376: Option<DirectPrimitive> = SUBR_DEFINITIONS[376].entry();
const ENTRY_0377: Option<DirectPrimitive> = SUBR_DEFINITIONS[377].entry();
const ENTRY_0378: Option<DirectPrimitive> = SUBR_DEFINITIONS[378].entry();
const ENTRY_0379: Option<DirectPrimitive> = SUBR_DEFINITIONS[379].entry();
const ENTRY_0380: Option<DirectPrimitive> = SUBR_DEFINITIONS[380].entry();
const ENTRY_0381: Option<DirectPrimitive> = SUBR_DEFINITIONS[381].entry();
const ENTRY_0382: Option<DirectPrimitive> = SUBR_DEFINITIONS[382].entry();
const ENTRY_0383: Option<DirectPrimitive> = SUBR_DEFINITIONS[383].entry();
const ENTRY_0384: Option<DirectPrimitive> = SUBR_DEFINITIONS[384].entry();
const ENTRY_0385: Option<DirectPrimitive> = SUBR_DEFINITIONS[385].entry();
const ENTRY_0386: Option<DirectPrimitive> = SUBR_DEFINITIONS[386].entry();
const ENTRY_0387: Option<DirectPrimitive> = SUBR_DEFINITIONS[387].entry();
const ENTRY_0388: Option<DirectPrimitive> = SUBR_DEFINITIONS[388].entry();
const ENTRY_0389: Option<DirectPrimitive> = SUBR_DEFINITIONS[389].entry();
const ENTRY_0390: Option<DirectPrimitive> = SUBR_DEFINITIONS[390].entry();
const ENTRY_0391: Option<DirectPrimitive> = SUBR_DEFINITIONS[391].entry();
const ENTRY_0392: Option<DirectPrimitive> = SUBR_DEFINITIONS[392].entry();
const ENTRY_0393: Option<DirectPrimitive> = SUBR_DEFINITIONS[393].entry();
const ENTRY_0394: Option<DirectPrimitive> = SUBR_DEFINITIONS[394].entry();
const ENTRY_0395: Option<DirectPrimitive> = SUBR_DEFINITIONS[395].entry();
const ENTRY_0396: Option<DirectPrimitive> = SUBR_DEFINITIONS[396].entry();
const ENTRY_0397: Option<DirectPrimitive> = SUBR_DEFINITIONS[397].entry();
const ENTRY_0398: Option<DirectPrimitive> = SUBR_DEFINITIONS[398].entry();
const ENTRY_0399: Option<DirectPrimitive> = SUBR_DEFINITIONS[399].entry();
const ENTRY_0400: Option<DirectPrimitive> = SUBR_DEFINITIONS[400].entry();
const ENTRY_0401: Option<DirectPrimitive> = SUBR_DEFINITIONS[401].entry();
const ENTRY_0402: Option<DirectPrimitive> = SUBR_DEFINITIONS[402].entry();
const ENTRY_0403: Option<DirectPrimitive> = SUBR_DEFINITIONS[403].entry();
const ENTRY_0404: Option<DirectPrimitive> = SUBR_DEFINITIONS[404].entry();
const ENTRY_0405: Option<DirectPrimitive> = SUBR_DEFINITIONS[405].entry();
const ENTRY_0406: Option<DirectPrimitive> = SUBR_DEFINITIONS[406].entry();
const ENTRY_0407: Option<DirectPrimitive> = SUBR_DEFINITIONS[407].entry();
const ENTRY_0408: Option<DirectPrimitive> = SUBR_DEFINITIONS[408].entry();
const ENTRY_0409: Option<DirectPrimitive> = SUBR_DEFINITIONS[409].entry();
const ENTRY_0410: Option<DirectPrimitive> = SUBR_DEFINITIONS[410].entry();
const ENTRY_0411: Option<DirectPrimitive> = SUBR_DEFINITIONS[411].entry();
const ENTRY_0412: Option<DirectPrimitive> = SUBR_DEFINITIONS[412].entry();
const ENTRY_0413: Option<DirectPrimitive> = SUBR_DEFINITIONS[413].entry();
const ENTRY_0414: Option<DirectPrimitive> = SUBR_DEFINITIONS[414].entry();
const ENTRY_0415: Option<DirectPrimitive> = SUBR_DEFINITIONS[415].entry();
const ENTRY_0416: Option<DirectPrimitive> = SUBR_DEFINITIONS[416].entry();
const ENTRY_0417: Option<DirectPrimitive> = SUBR_DEFINITIONS[417].entry();
const ENTRY_0418: Option<DirectPrimitive> = SUBR_DEFINITIONS[418].entry();
const ENTRY_0419: Option<DirectPrimitive> = SUBR_DEFINITIONS[419].entry();
const ENTRY_0420: Option<DirectPrimitive> = SUBR_DEFINITIONS[420].entry();
const ENTRY_0421: Option<DirectPrimitive> = SUBR_DEFINITIONS[421].entry();
const ENTRY_0422: Option<DirectPrimitive> = SUBR_DEFINITIONS[422].entry();
const ENTRY_0423: Option<DirectPrimitive> = SUBR_DEFINITIONS[423].entry();
const ENTRY_0424: Option<DirectPrimitive> = SUBR_DEFINITIONS[424].entry();
const ENTRY_0425: Option<DirectPrimitive> = SUBR_DEFINITIONS[425].entry();
const ENTRY_0426: Option<DirectPrimitive> = SUBR_DEFINITIONS[426].entry();
const ENTRY_0427: Option<DirectPrimitive> = SUBR_DEFINITIONS[427].entry();
const ENTRY_0428: Option<DirectPrimitive> = SUBR_DEFINITIONS[428].entry();
const ENTRY_0429: Option<DirectPrimitive> = SUBR_DEFINITIONS[429].entry();
const ENTRY_0430: Option<DirectPrimitive> = SUBR_DEFINITIONS[430].entry();
const ENTRY_0431: Option<DirectPrimitive> = SUBR_DEFINITIONS[431].entry();
const ENTRY_0432: Option<DirectPrimitive> = SUBR_DEFINITIONS[432].entry();
const ENTRY_0433: Option<DirectPrimitive> = SUBR_DEFINITIONS[433].entry();
const ENTRY_0434: Option<DirectPrimitive> = SUBR_DEFINITIONS[434].entry();
const ENTRY_0435: Option<DirectPrimitive> = SUBR_DEFINITIONS[435].entry();
const ENTRY_0436: Option<DirectPrimitive> = SUBR_DEFINITIONS[436].entry();
const ENTRY_0437: Option<DirectPrimitive> = SUBR_DEFINITIONS[437].entry();
const ENTRY_0438: Option<DirectPrimitive> = SUBR_DEFINITIONS[438].entry();
const ENTRY_0439: Option<DirectPrimitive> = SUBR_DEFINITIONS[439].entry();
const ENTRY_0440: Option<DirectPrimitive> = SUBR_DEFINITIONS[440].entry();
const ENTRY_0441: Option<DirectPrimitive> = SUBR_DEFINITIONS[441].entry();
const ENTRY_0442: Option<DirectPrimitive> = SUBR_DEFINITIONS[442].entry();
const ENTRY_0443: Option<DirectPrimitive> = SUBR_DEFINITIONS[443].entry();
const ENTRY_0444: Option<DirectPrimitive> = SUBR_DEFINITIONS[444].entry();
const ENTRY_0445: Option<DirectPrimitive> = SUBR_DEFINITIONS[445].entry();
const ENTRY_0446: Option<DirectPrimitive> = SUBR_DEFINITIONS[446].entry();
const ENTRY_0447: Option<DirectPrimitive> = SUBR_DEFINITIONS[447].entry();
const ENTRY_0448: Option<DirectPrimitive> = SUBR_DEFINITIONS[448].entry();
const ENTRY_0449: Option<DirectPrimitive> = SUBR_DEFINITIONS[449].entry();
const ENTRY_0450: Option<DirectPrimitive> = SUBR_DEFINITIONS[450].entry();
const ENTRY_0451: Option<DirectPrimitive> = SUBR_DEFINITIONS[451].entry();
const ENTRY_0452: Option<DirectPrimitive> = SUBR_DEFINITIONS[452].entry();
const ENTRY_0453: Option<DirectPrimitive> = SUBR_DEFINITIONS[453].entry();
const ENTRY_0454: Option<DirectPrimitive> = SUBR_DEFINITIONS[454].entry();
const ENTRY_0455: Option<DirectPrimitive> = SUBR_DEFINITIONS[455].entry();
const ENTRY_0456: Option<DirectPrimitive> = SUBR_DEFINITIONS[456].entry();
const ENTRY_0457: Option<DirectPrimitive> = SUBR_DEFINITIONS[457].entry();
const ENTRY_0458: Option<DirectPrimitive> = SUBR_DEFINITIONS[458].entry();
const ENTRY_0459: Option<DirectPrimitive> = SUBR_DEFINITIONS[459].entry();
const ENTRY_0460: Option<DirectPrimitive> = SUBR_DEFINITIONS[460].entry();
const ENTRY_0461: Option<DirectPrimitive> = SUBR_DEFINITIONS[461].entry();
const ENTRY_0462: Option<DirectPrimitive> = SUBR_DEFINITIONS[462].entry();
const ENTRY_0463: Option<DirectPrimitive> = SUBR_DEFINITIONS[463].entry();
const ENTRY_0464: Option<DirectPrimitive> = SUBR_DEFINITIONS[464].entry();
const ENTRY_0465: Option<DirectPrimitive> = SUBR_DEFINITIONS[465].entry();
const ENTRY_0466: Option<DirectPrimitive> = SUBR_DEFINITIONS[466].entry();
const ENTRY_0467: Option<DirectPrimitive> = SUBR_DEFINITIONS[467].entry();
const ENTRY_0468: Option<DirectPrimitive> = SUBR_DEFINITIONS[468].entry();
const ENTRY_0469: Option<DirectPrimitive> = SUBR_DEFINITIONS[469].entry();
const ENTRY_0470: Option<DirectPrimitive> = SUBR_DEFINITIONS[470].entry();
const ENTRY_0471: Option<DirectPrimitive> = SUBR_DEFINITIONS[471].entry();
const ENTRY_0472: Option<DirectPrimitive> = SUBR_DEFINITIONS[472].entry();
const ENTRY_0473: Option<DirectPrimitive> = SUBR_DEFINITIONS[473].entry();
const ENTRY_0474: Option<DirectPrimitive> = SUBR_DEFINITIONS[474].entry();
const ENTRY_0475: Option<DirectPrimitive> = SUBR_DEFINITIONS[475].entry();
const ENTRY_0476: Option<DirectPrimitive> = SUBR_DEFINITIONS[476].entry();
const ENTRY_0477: Option<DirectPrimitive> = SUBR_DEFINITIONS[477].entry();
const ENTRY_0478: Option<DirectPrimitive> = SUBR_DEFINITIONS[478].entry();
const ENTRY_0479: Option<DirectPrimitive> = SUBR_DEFINITIONS[479].entry();
const ENTRY_0480: Option<DirectPrimitive> = SUBR_DEFINITIONS[480].entry();
const ENTRY_0481: Option<DirectPrimitive> = SUBR_DEFINITIONS[481].entry();
const ENTRY_0482: Option<DirectPrimitive> = SUBR_DEFINITIONS[482].entry();
const ENTRY_0483: Option<DirectPrimitive> = SUBR_DEFINITIONS[483].entry();
const ENTRY_0484: Option<DirectPrimitive> = SUBR_DEFINITIONS[484].entry();
const ENTRY_0485: Option<DirectPrimitive> = SUBR_DEFINITIONS[485].entry();
const ENTRY_0486: Option<DirectPrimitive> = SUBR_DEFINITIONS[486].entry();
const ENTRY_0487: Option<DirectPrimitive> = SUBR_DEFINITIONS[487].entry();
const ENTRY_0488: Option<DirectPrimitive> = SUBR_DEFINITIONS[488].entry();
const ENTRY_0489: Option<DirectPrimitive> = SUBR_DEFINITIONS[489].entry();
const ENTRY_0490: Option<DirectPrimitive> = SUBR_DEFINITIONS[490].entry();
const ENTRY_0491: Option<DirectPrimitive> = SUBR_DEFINITIONS[491].entry();
const ENTRY_0492: Option<DirectPrimitive> = SUBR_DEFINITIONS[492].entry();
const ENTRY_0493: Option<DirectPrimitive> = SUBR_DEFINITIONS[493].entry();
const ENTRY_0494: Option<DirectPrimitive> = SUBR_DEFINITIONS[494].entry();
const ENTRY_0495: Option<DirectPrimitive> = SUBR_DEFINITIONS[495].entry();
const ENTRY_0496: Option<DirectPrimitive> = SUBR_DEFINITIONS[496].entry();
const ENTRY_0497: Option<DirectPrimitive> = SUBR_DEFINITIONS[497].entry();
const ENTRY_0498: Option<DirectPrimitive> = SUBR_DEFINITIONS[498].entry();
const ENTRY_0499: Option<DirectPrimitive> = SUBR_DEFINITIONS[499].entry();
const ENTRY_0500: Option<DirectPrimitive> = SUBR_DEFINITIONS[500].entry();
const ENTRY_0501: Option<DirectPrimitive> = SUBR_DEFINITIONS[501].entry();
const ENTRY_0502: Option<DirectPrimitive> = SUBR_DEFINITIONS[502].entry();
const ENTRY_0503: Option<DirectPrimitive> = SUBR_DEFINITIONS[503].entry();
const ENTRY_0504: Option<DirectPrimitive> = SUBR_DEFINITIONS[504].entry();
const ENTRY_0505: Option<DirectPrimitive> = SUBR_DEFINITIONS[505].entry();
const ENTRY_0506: Option<DirectPrimitive> = SUBR_DEFINITIONS[506].entry();
const ENTRY_0507: Option<DirectPrimitive> = SUBR_DEFINITIONS[507].entry();
const ENTRY_0508: Option<DirectPrimitive> = SUBR_DEFINITIONS[508].entry();
const ENTRY_0509: Option<DirectPrimitive> = SUBR_DEFINITIONS[509].entry();
const ENTRY_0510: Option<DirectPrimitive> = SUBR_DEFINITIONS[510].entry();
const ENTRY_0511: Option<DirectPrimitive> = SUBR_DEFINITIONS[511].entry();
const ENTRY_0512: Option<DirectPrimitive> = SUBR_DEFINITIONS[512].entry();
const ENTRY_0513: Option<DirectPrimitive> = SUBR_DEFINITIONS[513].entry();
const ENTRY_0514: Option<DirectPrimitive> = SUBR_DEFINITIONS[514].entry();
const ENTRY_0515: Option<DirectPrimitive> = SUBR_DEFINITIONS[515].entry();
const ENTRY_0516: Option<DirectPrimitive> = SUBR_DEFINITIONS[516].entry();
const ENTRY_0517: Option<DirectPrimitive> = SUBR_DEFINITIONS[517].entry();
const ENTRY_0518: Option<DirectPrimitive> = SUBR_DEFINITIONS[518].entry();
const ENTRY_0519: Option<DirectPrimitive> = SUBR_DEFINITIONS[519].entry();
const ENTRY_0520: Option<DirectPrimitive> = SUBR_DEFINITIONS[520].entry();
const ENTRY_0521: Option<DirectPrimitive> = SUBR_DEFINITIONS[521].entry();
const ENTRY_0522: Option<DirectPrimitive> = SUBR_DEFINITIONS[522].entry();
const ENTRY_0523: Option<DirectPrimitive> = SUBR_DEFINITIONS[523].entry();
const ENTRY_0524: Option<DirectPrimitive> = SUBR_DEFINITIONS[524].entry();
const ENTRY_0525: Option<DirectPrimitive> = SUBR_DEFINITIONS[525].entry();
const ENTRY_0526: Option<DirectPrimitive> = SUBR_DEFINITIONS[526].entry();
const ENTRY_0527: Option<DirectPrimitive> = SUBR_DEFINITIONS[527].entry();
const ENTRY_0528: Option<DirectPrimitive> = SUBR_DEFINITIONS[528].entry();
const ENTRY_0529: Option<DirectPrimitive> = SUBR_DEFINITIONS[529].entry();
const ENTRY_0530: Option<DirectPrimitive> = SUBR_DEFINITIONS[530].entry();
const ENTRY_0531: Option<DirectPrimitive> = SUBR_DEFINITIONS[531].entry();
const ENTRY_0532: Option<DirectPrimitive> = SUBR_DEFINITIONS[532].entry();
const ENTRY_0533: Option<DirectPrimitive> = SUBR_DEFINITIONS[533].entry();
const ENTRY_0534: Option<DirectPrimitive> = SUBR_DEFINITIONS[534].entry();
const ENTRY_0535: Option<DirectPrimitive> = SUBR_DEFINITIONS[535].entry();
const ENTRY_0536: Option<DirectPrimitive> = SUBR_DEFINITIONS[536].entry();
const ENTRY_0537: Option<DirectPrimitive> = SUBR_DEFINITIONS[537].entry();
const ENTRY_0538: Option<DirectPrimitive> = SUBR_DEFINITIONS[538].entry();
const ENTRY_0539: Option<DirectPrimitive> = SUBR_DEFINITIONS[539].entry();
const ENTRY_0540: Option<DirectPrimitive> = SUBR_DEFINITIONS[540].entry();
const ENTRY_0541: Option<DirectPrimitive> = SUBR_DEFINITIONS[541].entry();
const ENTRY_0542: Option<DirectPrimitive> = SUBR_DEFINITIONS[542].entry();
const ENTRY_0543: Option<DirectPrimitive> = SUBR_DEFINITIONS[543].entry();
const ENTRY_0544: Option<DirectPrimitive> = SUBR_DEFINITIONS[544].entry();
const ENTRY_0545: Option<DirectPrimitive> = SUBR_DEFINITIONS[545].entry();
const ENTRY_0546: Option<DirectPrimitive> = SUBR_DEFINITIONS[546].entry();
const ENTRY_0547: Option<DirectPrimitive> = SUBR_DEFINITIONS[547].entry();
const ENTRY_0548: Option<DirectPrimitive> = SUBR_DEFINITIONS[548].entry();
const ENTRY_0549: Option<DirectPrimitive> = SUBR_DEFINITIONS[549].entry();
const ENTRY_0550: Option<DirectPrimitive> = SUBR_DEFINITIONS[550].entry();
const ENTRY_0551: Option<DirectPrimitive> = SUBR_DEFINITIONS[551].entry();
const ENTRY_0552: Option<DirectPrimitive> = SUBR_DEFINITIONS[552].entry();
const ENTRY_0553: Option<DirectPrimitive> = SUBR_DEFINITIONS[553].entry();
const ENTRY_0554: Option<DirectPrimitive> = SUBR_DEFINITIONS[554].entry();
const ENTRY_0555: Option<DirectPrimitive> = SUBR_DEFINITIONS[555].entry();
const ENTRY_0556: Option<DirectPrimitive> = SUBR_DEFINITIONS[556].entry();
const ENTRY_0557: Option<DirectPrimitive> = SUBR_DEFINITIONS[557].entry();
const ENTRY_0558: Option<DirectPrimitive> = SUBR_DEFINITIONS[558].entry();
const ENTRY_0559: Option<DirectPrimitive> = SUBR_DEFINITIONS[559].entry();
const ENTRY_0560: Option<DirectPrimitive> = SUBR_DEFINITIONS[560].entry();
const ENTRY_0561: Option<DirectPrimitive> = SUBR_DEFINITIONS[561].entry();
const ENTRY_0562: Option<DirectPrimitive> = SUBR_DEFINITIONS[562].entry();
const ENTRY_0563: Option<DirectPrimitive> = SUBR_DEFINITIONS[563].entry();
const ENTRY_0564: Option<DirectPrimitive> = SUBR_DEFINITIONS[564].entry();
const ENTRY_0565: Option<DirectPrimitive> = SUBR_DEFINITIONS[565].entry();
const ENTRY_0566: Option<DirectPrimitive> = SUBR_DEFINITIONS[566].entry();
const ENTRY_0567: Option<DirectPrimitive> = SUBR_DEFINITIONS[567].entry();
const ENTRY_0568: Option<DirectPrimitive> = SUBR_DEFINITIONS[568].entry();
const ENTRY_0569: Option<DirectPrimitive> = SUBR_DEFINITIONS[569].entry();
const ENTRY_0570: Option<DirectPrimitive> = SUBR_DEFINITIONS[570].entry();
const ENTRY_0571: Option<DirectPrimitive> = SUBR_DEFINITIONS[571].entry();
const ENTRY_0572: Option<DirectPrimitive> = SUBR_DEFINITIONS[572].entry();
const ENTRY_0573: Option<DirectPrimitive> = SUBR_DEFINITIONS[573].entry();
const ENTRY_0574: Option<DirectPrimitive> = SUBR_DEFINITIONS[574].entry();
const ENTRY_0575: Option<DirectPrimitive> = SUBR_DEFINITIONS[575].entry();
const ENTRY_0576: Option<DirectPrimitive> = SUBR_DEFINITIONS[576].entry();
const ENTRY_0577: Option<DirectPrimitive> = SUBR_DEFINITIONS[577].entry();
const ENTRY_0578: Option<DirectPrimitive> = SUBR_DEFINITIONS[578].entry();
const ENTRY_0579: Option<DirectPrimitive> = SUBR_DEFINITIONS[579].entry();
const ENTRY_0580: Option<DirectPrimitive> = SUBR_DEFINITIONS[580].entry();
const ENTRY_0581: Option<DirectPrimitive> = SUBR_DEFINITIONS[581].entry();
const ENTRY_0582: Option<DirectPrimitive> = SUBR_DEFINITIONS[582].entry();
const ENTRY_0583: Option<DirectPrimitive> = SUBR_DEFINITIONS[583].entry();
const ENTRY_0584: Option<DirectPrimitive> = SUBR_DEFINITIONS[584].entry();
const ENTRY_0585: Option<DirectPrimitive> = SUBR_DEFINITIONS[585].entry();
const ENTRY_0586: Option<DirectPrimitive> = SUBR_DEFINITIONS[586].entry();
const ENTRY_0587: Option<DirectPrimitive> = SUBR_DEFINITIONS[587].entry();
const ENTRY_0588: Option<DirectPrimitive> = SUBR_DEFINITIONS[588].entry();
const ENTRY_0589: Option<DirectPrimitive> = SUBR_DEFINITIONS[589].entry();
const ENTRY_0590: Option<DirectPrimitive> = SUBR_DEFINITIONS[590].entry();
const ENTRY_0591: Option<DirectPrimitive> = SUBR_DEFINITIONS[591].entry();
const ENTRY_0592: Option<DirectPrimitive> = SUBR_DEFINITIONS[592].entry();
const ENTRY_0593: Option<DirectPrimitive> = SUBR_DEFINITIONS[593].entry();
const ENTRY_0594: Option<DirectPrimitive> = SUBR_DEFINITIONS[594].entry();
const ENTRY_0595: Option<DirectPrimitive> = SUBR_DEFINITIONS[595].entry();
const ENTRY_0596: Option<DirectPrimitive> = SUBR_DEFINITIONS[596].entry();
const ENTRY_0597: Option<DirectPrimitive> = SUBR_DEFINITIONS[597].entry();
const ENTRY_0598: Option<DirectPrimitive> = SUBR_DEFINITIONS[598].entry();
const ENTRY_0599: Option<DirectPrimitive> = SUBR_DEFINITIONS[599].entry();
const ENTRY_0600: Option<DirectPrimitive> = SUBR_DEFINITIONS[600].entry();
const ENTRY_0601: Option<DirectPrimitive> = SUBR_DEFINITIONS[601].entry();
const ENTRY_0602: Option<DirectPrimitive> = SUBR_DEFINITIONS[602].entry();
const ENTRY_0603: Option<DirectPrimitive> = SUBR_DEFINITIONS[603].entry();
const ENTRY_0604: Option<DirectPrimitive> = SUBR_DEFINITIONS[604].entry();
const ENTRY_0605: Option<DirectPrimitive> = SUBR_DEFINITIONS[605].entry();
const ENTRY_0606: Option<DirectPrimitive> = SUBR_DEFINITIONS[606].entry();
const ENTRY_0607: Option<DirectPrimitive> = SUBR_DEFINITIONS[607].entry();
const ENTRY_0608: Option<DirectPrimitive> = SUBR_DEFINITIONS[608].entry();
const ENTRY_0609: Option<DirectPrimitive> = SUBR_DEFINITIONS[609].entry();
const ENTRY_0610: Option<DirectPrimitive> = SUBR_DEFINITIONS[610].entry();
const ENTRY_0611: Option<DirectPrimitive> = SUBR_DEFINITIONS[611].entry();
const ENTRY_0612: Option<DirectPrimitive> = SUBR_DEFINITIONS[612].entry();
const ENTRY_0613: Option<DirectPrimitive> = SUBR_DEFINITIONS[613].entry();
const ENTRY_0614: Option<DirectPrimitive> = SUBR_DEFINITIONS[614].entry();
const ENTRY_0615: Option<DirectPrimitive> = SUBR_DEFINITIONS[615].entry();
const ENTRY_0616: Option<DirectPrimitive> = SUBR_DEFINITIONS[616].entry();
const ENTRY_0617: Option<DirectPrimitive> = SUBR_DEFINITIONS[617].entry();
const ENTRY_0618: Option<DirectPrimitive> = SUBR_DEFINITIONS[618].entry();
const ENTRY_0619: Option<DirectPrimitive> = SUBR_DEFINITIONS[619].entry();
const ENTRY_0620: Option<DirectPrimitive> = SUBR_DEFINITIONS[620].entry();
const ENTRY_0621: Option<DirectPrimitive> = SUBR_DEFINITIONS[621].entry();
const ENTRY_0622: Option<DirectPrimitive> = SUBR_DEFINITIONS[622].entry();
const ENTRY_0623: Option<DirectPrimitive> = SUBR_DEFINITIONS[623].entry();
const ENTRY_0624: Option<DirectPrimitive> = SUBR_DEFINITIONS[624].entry();
const ENTRY_0625: Option<DirectPrimitive> = SUBR_DEFINITIONS[625].entry();
const ENTRY_0626: Option<DirectPrimitive> = SUBR_DEFINITIONS[626].entry();
const ENTRY_0627: Option<DirectPrimitive> = SUBR_DEFINITIONS[627].entry();
const ENTRY_0628: Option<DirectPrimitive> = SUBR_DEFINITIONS[628].entry();
const ENTRY_0629: Option<DirectPrimitive> = SUBR_DEFINITIONS[629].entry();
const ENTRY_0630: Option<DirectPrimitive> = SUBR_DEFINITIONS[630].entry();
const ENTRY_0631: Option<DirectPrimitive> = SUBR_DEFINITIONS[631].entry();
const ENTRY_0632: Option<DirectPrimitive> = SUBR_DEFINITIONS[632].entry();
const ENTRY_0633: Option<DirectPrimitive> = SUBR_DEFINITIONS[633].entry();
const ENTRY_0634: Option<DirectPrimitive> = SUBR_DEFINITIONS[634].entry();
const ENTRY_0635: Option<DirectPrimitive> = SUBR_DEFINITIONS[635].entry();
const ENTRY_0636: Option<DirectPrimitive> = SUBR_DEFINITIONS[636].entry();
const ENTRY_0637: Option<DirectPrimitive> = SUBR_DEFINITIONS[637].entry();
const ENTRY_0638: Option<DirectPrimitive> = SUBR_DEFINITIONS[638].entry();
const ENTRY_0639: Option<DirectPrimitive> = SUBR_DEFINITIONS[639].entry();
const ENTRY_0640: Option<DirectPrimitive> = SUBR_DEFINITIONS[640].entry();
const ENTRY_0641: Option<DirectPrimitive> = SUBR_DEFINITIONS[641].entry();
const ENTRY_0642: Option<DirectPrimitive> = SUBR_DEFINITIONS[642].entry();
const ENTRY_0643: Option<DirectPrimitive> = SUBR_DEFINITIONS[643].entry();
const ENTRY_0644: Option<DirectPrimitive> = SUBR_DEFINITIONS[644].entry();
const ENTRY_0645: Option<DirectPrimitive> = SUBR_DEFINITIONS[645].entry();
const ENTRY_0646: Option<DirectPrimitive> = SUBR_DEFINITIONS[646].entry();
const ENTRY_0647: Option<DirectPrimitive> = SUBR_DEFINITIONS[647].entry();
const ENTRY_0648: Option<DirectPrimitive> = SUBR_DEFINITIONS[648].entry();
const ENTRY_0649: Option<DirectPrimitive> = SUBR_DEFINITIONS[649].entry();
const ENTRY_0650: Option<DirectPrimitive> = SUBR_DEFINITIONS[650].entry();
const ENTRY_0651: Option<DirectPrimitive> = SUBR_DEFINITIONS[651].entry();
const ENTRY_0652: Option<DirectPrimitive> = SUBR_DEFINITIONS[652].entry();
const ENTRY_0653: Option<DirectPrimitive> = SUBR_DEFINITIONS[653].entry();
const ENTRY_0654: Option<DirectPrimitive> = SUBR_DEFINITIONS[654].entry();
const ENTRY_0655: UnevalledPrimitive = SUBR_DEFINITIONS[655].special_form_entry();
const ENTRY_0656: Option<DirectPrimitive> = SUBR_DEFINITIONS[656].entry();
const ENTRY_0657: Option<DirectPrimitive> = SUBR_DEFINITIONS[657].entry();
const ENTRY_0658: Option<DirectPrimitive> = SUBR_DEFINITIONS[658].entry();
const ENTRY_0659: Option<DirectPrimitive> = SUBR_DEFINITIONS[659].entry();
const ENTRY_0660: Option<DirectPrimitive> = SUBR_DEFINITIONS[660].entry();
const ENTRY_0661: Option<DirectPrimitive> = SUBR_DEFINITIONS[661].entry();
const ENTRY_0662: Option<DirectPrimitive> = SUBR_DEFINITIONS[662].entry();
const ENTRY_0663: Option<DirectPrimitive> = SUBR_DEFINITIONS[663].entry();
const ENTRY_0664: Option<DirectPrimitive> = SUBR_DEFINITIONS[664].entry();
const ENTRY_0665: Option<DirectPrimitive> = SUBR_DEFINITIONS[665].entry();
const ENTRY_0666: Option<DirectPrimitive> = SUBR_DEFINITIONS[666].entry();
const ENTRY_0667: Option<DirectPrimitive> = SUBR_DEFINITIONS[667].entry();
const ENTRY_0668: Option<DirectPrimitive> = SUBR_DEFINITIONS[668].entry();
const ENTRY_0669: Option<DirectPrimitive> = SUBR_DEFINITIONS[669].entry();
const ENTRY_0670: Option<DirectPrimitive> = SUBR_DEFINITIONS[670].entry();
const ENTRY_0671: Option<DirectPrimitive> = SUBR_DEFINITIONS[671].entry();
const ENTRY_0672: Option<DirectPrimitive> = SUBR_DEFINITIONS[672].entry();
const ENTRY_0673: Option<DirectPrimitive> = SUBR_DEFINITIONS[673].entry();
const ENTRY_0674: Option<DirectPrimitive> = SUBR_DEFINITIONS[674].entry();
const ENTRY_0675: Option<DirectPrimitive> = SUBR_DEFINITIONS[675].entry();
const ENTRY_0676: Option<DirectPrimitive> = SUBR_DEFINITIONS[676].entry();
const ENTRY_0677: Option<DirectPrimitive> = SUBR_DEFINITIONS[677].entry();
const ENTRY_0678: Option<DirectPrimitive> = SUBR_DEFINITIONS[678].entry();
const ENTRY_0679: Option<DirectPrimitive> = SUBR_DEFINITIONS[679].entry();
const ENTRY_0680: Option<DirectPrimitive> = SUBR_DEFINITIONS[680].entry();
const ENTRY_0681: Option<DirectPrimitive> = SUBR_DEFINITIONS[681].entry();
const ENTRY_0682: Option<DirectPrimitive> = SUBR_DEFINITIONS[682].entry();
const ENTRY_0683: Option<DirectPrimitive> = SUBR_DEFINITIONS[683].entry();
const ENTRY_0684: Option<DirectPrimitive> = SUBR_DEFINITIONS[684].entry();
const ENTRY_0685: Option<DirectPrimitive> = SUBR_DEFINITIONS[685].entry();
const ENTRY_0686: Option<DirectPrimitive> = SUBR_DEFINITIONS[686].entry();
const ENTRY_0687: Option<DirectPrimitive> = SUBR_DEFINITIONS[687].entry();
const ENTRY_0688: Option<DirectPrimitive> = SUBR_DEFINITIONS[688].entry();
const ENTRY_0689: Option<DirectPrimitive> = SUBR_DEFINITIONS[689].entry();
const ENTRY_0690: Option<DirectPrimitive> = SUBR_DEFINITIONS[690].entry();
const ENTRY_0691: Option<DirectPrimitive> = SUBR_DEFINITIONS[691].entry();
const ENTRY_0692: Option<DirectPrimitive> = SUBR_DEFINITIONS[692].entry();
const ENTRY_0693: Option<DirectPrimitive> = SUBR_DEFINITIONS[693].entry();
const ENTRY_0694: Option<DirectPrimitive> = SUBR_DEFINITIONS[694].entry();
const ENTRY_0695: Option<DirectPrimitive> = SUBR_DEFINITIONS[695].entry();
const ENTRY_0696: Option<DirectPrimitive> = SUBR_DEFINITIONS[696].entry();
const ENTRY_0697: Option<DirectPrimitive> = SUBR_DEFINITIONS[697].entry();
const ENTRY_0698: Option<DirectPrimitive> = SUBR_DEFINITIONS[698].entry();
const ENTRY_0699: Option<DirectPrimitive> = SUBR_DEFINITIONS[699].entry();
const ENTRY_0700: Option<DirectPrimitive> = SUBR_DEFINITIONS[700].entry();
const ENTRY_0701: Option<DirectPrimitive> = SUBR_DEFINITIONS[701].entry();
const ENTRY_0702: Option<DirectPrimitive> = SUBR_DEFINITIONS[702].entry();
const ENTRY_0703: Option<DirectPrimitive> = SUBR_DEFINITIONS[703].entry();
const ENTRY_0704: Option<DirectPrimitive> = SUBR_DEFINITIONS[704].entry();
const ENTRY_0705: Option<DirectPrimitive> = SUBR_DEFINITIONS[705].entry();
const ENTRY_0706: Option<DirectPrimitive> = SUBR_DEFINITIONS[706].entry();
const ENTRY_0707: UnevalledPrimitive = SUBR_DEFINITIONS[707].special_form_entry();
const ENTRY_0708: UnevalledPrimitive = SUBR_DEFINITIONS[708].special_form_entry();
const ENTRY_0709: Option<DirectPrimitive> = SUBR_DEFINITIONS[709].entry();
const ENTRY_0710: Option<DirectPrimitive> = SUBR_DEFINITIONS[710].entry();
const ENTRY_0711: Option<DirectPrimitive> = SUBR_DEFINITIONS[711].entry();
const ENTRY_0712: Option<DirectPrimitive> = SUBR_DEFINITIONS[712].entry();
const ENTRY_0713: Option<DirectPrimitive> = SUBR_DEFINITIONS[713].entry();
const ENTRY_0714: Option<DirectPrimitive> = SUBR_DEFINITIONS[714].entry();
const ENTRY_0715: Option<DirectPrimitive> = SUBR_DEFINITIONS[715].entry();
const ENTRY_0716: Option<DirectPrimitive> = SUBR_DEFINITIONS[716].entry();
const ENTRY_0717: Option<DirectPrimitive> = SUBR_DEFINITIONS[717].entry();
const ENTRY_0718: Option<DirectPrimitive> = SUBR_DEFINITIONS[718].entry();
const ENTRY_0719: Option<DirectPrimitive> = SUBR_DEFINITIONS[719].entry();
const ENTRY_0720: Option<DirectPrimitive> = SUBR_DEFINITIONS[720].entry();
const ENTRY_0721: Option<DirectPrimitive> = SUBR_DEFINITIONS[721].entry();
const ENTRY_0722: Option<DirectPrimitive> = SUBR_DEFINITIONS[722].entry();
const ENTRY_0723: Option<DirectPrimitive> = SUBR_DEFINITIONS[723].entry();
const ENTRY_0724: Option<DirectPrimitive> = SUBR_DEFINITIONS[724].entry();
const ENTRY_0725: Option<DirectPrimitive> = SUBR_DEFINITIONS[725].entry();
const ENTRY_0726: Option<DirectPrimitive> = SUBR_DEFINITIONS[726].entry();
const ENTRY_0727: Option<DirectPrimitive> = SUBR_DEFINITIONS[727].entry();
const ENTRY_0728: Option<DirectPrimitive> = SUBR_DEFINITIONS[728].entry();
const ENTRY_0729: Option<DirectPrimitive> = SUBR_DEFINITIONS[729].entry();
const ENTRY_0730: Option<DirectPrimitive> = SUBR_DEFINITIONS[730].entry();
const ENTRY_0731: Option<DirectPrimitive> = SUBR_DEFINITIONS[731].entry();
const ENTRY_0732: Option<DirectPrimitive> = SUBR_DEFINITIONS[732].entry();
const ENTRY_0733: Option<DirectPrimitive> = SUBR_DEFINITIONS[733].entry();
const ENTRY_0734: Option<DirectPrimitive> = SUBR_DEFINITIONS[734].entry();
const ENTRY_0735: Option<DirectPrimitive> = SUBR_DEFINITIONS[735].entry();
const ENTRY_0736: Option<DirectPrimitive> = SUBR_DEFINITIONS[736].entry();
const ENTRY_0737: Option<DirectPrimitive> = SUBR_DEFINITIONS[737].entry();
const ENTRY_0738: Option<DirectPrimitive> = SUBR_DEFINITIONS[738].entry();
const ENTRY_0739: Option<DirectPrimitive> = SUBR_DEFINITIONS[739].entry();
const ENTRY_0740: Option<DirectPrimitive> = SUBR_DEFINITIONS[740].entry();
const ENTRY_0741: Option<DirectPrimitive> = SUBR_DEFINITIONS[741].entry();
const ENTRY_0742: Option<DirectPrimitive> = SUBR_DEFINITIONS[742].entry();
const ENTRY_0743: Option<DirectPrimitive> = SUBR_DEFINITIONS[743].entry();
const ENTRY_0744: Option<DirectPrimitive> = SUBR_DEFINITIONS[744].entry();
const ENTRY_0745: Option<DirectPrimitive> = SUBR_DEFINITIONS[745].entry();
const ENTRY_0746: Option<DirectPrimitive> = SUBR_DEFINITIONS[746].entry();
const ENTRY_0747: Option<DirectPrimitive> = SUBR_DEFINITIONS[747].entry();
const ENTRY_0748: Option<DirectPrimitive> = SUBR_DEFINITIONS[748].entry();
const ENTRY_0749: Option<DirectPrimitive> = SUBR_DEFINITIONS[749].entry();
const ENTRY_0750: Option<DirectPrimitive> = SUBR_DEFINITIONS[750].entry();
const ENTRY_0751: Option<DirectPrimitive> = SUBR_DEFINITIONS[751].entry();
const ENTRY_0752: Option<DirectPrimitive> = SUBR_DEFINITIONS[752].entry();
const ENTRY_0753: Option<DirectPrimitive> = SUBR_DEFINITIONS[753].entry();
const ENTRY_0754: Option<DirectPrimitive> = SUBR_DEFINITIONS[754].entry();
const ENTRY_0755: Option<DirectPrimitive> = SUBR_DEFINITIONS[755].entry();
const ENTRY_0756: Option<DirectPrimitive> = SUBR_DEFINITIONS[756].entry();
const ENTRY_0757: Option<DirectPrimitive> = SUBR_DEFINITIONS[757].entry();
const ENTRY_0758: Option<DirectPrimitive> = SUBR_DEFINITIONS[758].entry();
const ENTRY_0759: Option<DirectPrimitive> = SUBR_DEFINITIONS[759].entry();
const ENTRY_0760: Option<DirectPrimitive> = SUBR_DEFINITIONS[760].entry();
const ENTRY_0761: Option<DirectPrimitive> = SUBR_DEFINITIONS[761].entry();
const ENTRY_0762: Option<DirectPrimitive> = SUBR_DEFINITIONS[762].entry();
const ENTRY_0763: Option<DirectPrimitive> = SUBR_DEFINITIONS[763].entry();
const ENTRY_0764: Option<DirectPrimitive> = SUBR_DEFINITIONS[764].entry();
const ENTRY_0765: Option<DirectPrimitive> = SUBR_DEFINITIONS[765].entry();
const ENTRY_0766: Option<DirectPrimitive> = SUBR_DEFINITIONS[766].entry();
const ENTRY_0767: Option<DirectPrimitive> = SUBR_DEFINITIONS[767].entry();
const ENTRY_0768: Option<DirectPrimitive> = SUBR_DEFINITIONS[768].entry();
const ENTRY_0769: Option<DirectPrimitive> = SUBR_DEFINITIONS[769].entry();
const ENTRY_0770: Option<DirectPrimitive> = SUBR_DEFINITIONS[770].entry();
const ENTRY_0771: Option<DirectPrimitive> = SUBR_DEFINITIONS[771].entry();
const ENTRY_0772: Option<DirectPrimitive> = SUBR_DEFINITIONS[772].entry();
const ENTRY_0773: Option<DirectPrimitive> = SUBR_DEFINITIONS[773].entry();
const ENTRY_0774: Option<DirectPrimitive> = SUBR_DEFINITIONS[774].entry();
const ENTRY_0775: Option<DirectPrimitive> = SUBR_DEFINITIONS[775].entry();
const ENTRY_0776: Option<DirectPrimitive> = SUBR_DEFINITIONS[776].entry();
const ENTRY_0777: Option<DirectPrimitive> = SUBR_DEFINITIONS[777].entry();
const ENTRY_0778: Option<DirectPrimitive> = SUBR_DEFINITIONS[778].entry();
const ENTRY_0779: Option<DirectPrimitive> = SUBR_DEFINITIONS[779].entry();
const ENTRY_0780: Option<DirectPrimitive> = SUBR_DEFINITIONS[780].entry();
const ENTRY_0781: Option<DirectPrimitive> = SUBR_DEFINITIONS[781].entry();
const ENTRY_0782: Option<DirectPrimitive> = SUBR_DEFINITIONS[782].entry();
const ENTRY_0783: Option<DirectPrimitive> = SUBR_DEFINITIONS[783].entry();
const ENTRY_0784: Option<DirectPrimitive> = SUBR_DEFINITIONS[784].entry();
const ENTRY_0785: Option<DirectPrimitive> = SUBR_DEFINITIONS[785].entry();
const ENTRY_0786: Option<DirectPrimitive> = SUBR_DEFINITIONS[786].entry();
const ENTRY_0787: Option<DirectPrimitive> = SUBR_DEFINITIONS[787].entry();
const ENTRY_0788: Option<DirectPrimitive> = SUBR_DEFINITIONS[788].entry();
const ENTRY_0789: Option<DirectPrimitive> = SUBR_DEFINITIONS[789].entry();
const ENTRY_0790: Option<DirectPrimitive> = SUBR_DEFINITIONS[790].entry();
const ENTRY_0791: Option<DirectPrimitive> = SUBR_DEFINITIONS[791].entry();
const ENTRY_0792: Option<DirectPrimitive> = SUBR_DEFINITIONS[792].entry();
const ENTRY_0793: Option<DirectPrimitive> = SUBR_DEFINITIONS[793].entry();
const ENTRY_0794: Option<DirectPrimitive> = SUBR_DEFINITIONS[794].entry();
const ENTRY_0795: Option<DirectPrimitive> = SUBR_DEFINITIONS[795].entry();
const ENTRY_0796: Option<DirectPrimitive> = SUBR_DEFINITIONS[796].entry();
const ENTRY_0797: Option<DirectPrimitive> = SUBR_DEFINITIONS[797].entry();
const ENTRY_0798: Option<DirectPrimitive> = SUBR_DEFINITIONS[798].entry();
const ENTRY_0799: Option<DirectPrimitive> = SUBR_DEFINITIONS[799].entry();
const ENTRY_0800: Option<DirectPrimitive> = SUBR_DEFINITIONS[800].entry();
const ENTRY_0801: Option<DirectPrimitive> = SUBR_DEFINITIONS[801].entry();
const ENTRY_0802: Option<DirectPrimitive> = SUBR_DEFINITIONS[802].entry();
const ENTRY_0803: Option<DirectPrimitive> = SUBR_DEFINITIONS[803].entry();
const ENTRY_0804: Option<DirectPrimitive> = SUBR_DEFINITIONS[804].entry();
const ENTRY_0805: Option<DirectPrimitive> = SUBR_DEFINITIONS[805].entry();
const ENTRY_0806: Option<DirectPrimitive> = SUBR_DEFINITIONS[806].entry();
const ENTRY_0807: Option<DirectPrimitive> = SUBR_DEFINITIONS[807].entry();
const ENTRY_0808: Option<DirectPrimitive> = SUBR_DEFINITIONS[808].entry();
const ENTRY_0809: Option<DirectPrimitive> = SUBR_DEFINITIONS[809].entry();
const ENTRY_0810: Option<DirectPrimitive> = SUBR_DEFINITIONS[810].entry();
const ENTRY_0811: Option<DirectPrimitive> = SUBR_DEFINITIONS[811].entry();
const ENTRY_0812: Option<DirectPrimitive> = SUBR_DEFINITIONS[812].entry();
const ENTRY_0813: UnevalledPrimitive = SUBR_DEFINITIONS[813].special_form_entry();
const ENTRY_0814: Option<DirectPrimitive> = SUBR_DEFINITIONS[814].entry();
const ENTRY_0815: Option<DirectPrimitive> = SUBR_DEFINITIONS[815].entry();
const ENTRY_0816: Option<DirectPrimitive> = SUBR_DEFINITIONS[816].entry();
const ENTRY_0817: Option<DirectPrimitive> = SUBR_DEFINITIONS[817].entry();
const ENTRY_0818: Option<DirectPrimitive> = SUBR_DEFINITIONS[818].entry();
const ENTRY_0819: Option<DirectPrimitive> = SUBR_DEFINITIONS[819].entry();
const ENTRY_0820: Option<DirectPrimitive> = SUBR_DEFINITIONS[820].entry();
const ENTRY_0821: Option<DirectPrimitive> = SUBR_DEFINITIONS[821].entry();
const ENTRY_0822: Option<DirectPrimitive> = SUBR_DEFINITIONS[822].entry();
const ENTRY_0823: Option<DirectPrimitive> = SUBR_DEFINITIONS[823].entry();
const ENTRY_0824: Option<DirectPrimitive> = SUBR_DEFINITIONS[824].entry();
const ENTRY_0825: Option<DirectPrimitive> = SUBR_DEFINITIONS[825].entry();
const ENTRY_0826: Option<DirectPrimitive> = SUBR_DEFINITIONS[826].entry();
const ENTRY_0827: Option<DirectPrimitive> = SUBR_DEFINITIONS[827].entry();
const ENTRY_0828: Option<DirectPrimitive> = SUBR_DEFINITIONS[828].entry();
const ENTRY_0829: Option<DirectPrimitive> = SUBR_DEFINITIONS[829].entry();
const ENTRY_0830: Option<DirectPrimitive> = SUBR_DEFINITIONS[830].entry();
const ENTRY_0831: Option<DirectPrimitive> = SUBR_DEFINITIONS[831].entry();
const ENTRY_0832: Option<DirectPrimitive> = SUBR_DEFINITIONS[832].entry();
const ENTRY_0833: Option<DirectPrimitive> = SUBR_DEFINITIONS[833].entry();
const ENTRY_0834: Option<DirectPrimitive> = SUBR_DEFINITIONS[834].entry();
const ENTRY_0835: Option<DirectPrimitive> = SUBR_DEFINITIONS[835].entry();
const ENTRY_0836: Option<DirectPrimitive> = SUBR_DEFINITIONS[836].entry();
const ENTRY_0837: Option<DirectPrimitive> = SUBR_DEFINITIONS[837].entry();
const ENTRY_0838: Option<DirectPrimitive> = SUBR_DEFINITIONS[838].entry();
const ENTRY_0839: Option<DirectPrimitive> = SUBR_DEFINITIONS[839].entry();
const ENTRY_0840: Option<DirectPrimitive> = SUBR_DEFINITIONS[840].entry();
const ENTRY_0841: Option<DirectPrimitive> = SUBR_DEFINITIONS[841].entry();
const ENTRY_0842: Option<DirectPrimitive> = SUBR_DEFINITIONS[842].entry();
const ENTRY_0843: Option<DirectPrimitive> = SUBR_DEFINITIONS[843].entry();
const ENTRY_0844: Option<DirectPrimitive> = SUBR_DEFINITIONS[844].entry();
const ENTRY_0845: Option<DirectPrimitive> = SUBR_DEFINITIONS[845].entry();
const ENTRY_0846: Option<DirectPrimitive> = SUBR_DEFINITIONS[846].entry();
const ENTRY_0847: Option<DirectPrimitive> = SUBR_DEFINITIONS[847].entry();
const ENTRY_0848: Option<DirectPrimitive> = SUBR_DEFINITIONS[848].entry();
const ENTRY_0849: Option<DirectPrimitive> = SUBR_DEFINITIONS[849].entry();
const ENTRY_0850: Option<DirectPrimitive> = SUBR_DEFINITIONS[850].entry();
const ENTRY_0851: Option<DirectPrimitive> = SUBR_DEFINITIONS[851].entry();
const ENTRY_0852: Option<DirectPrimitive> = SUBR_DEFINITIONS[852].entry();
const ENTRY_0853: Option<DirectPrimitive> = SUBR_DEFINITIONS[853].entry();
const ENTRY_0854: Option<DirectPrimitive> = SUBR_DEFINITIONS[854].entry();
const ENTRY_0855: Option<DirectPrimitive> = SUBR_DEFINITIONS[855].entry();
const ENTRY_0856: Option<DirectPrimitive> = SUBR_DEFINITIONS[856].entry();
const ENTRY_0857: Option<DirectPrimitive> = SUBR_DEFINITIONS[857].entry();
const ENTRY_0858: Option<DirectPrimitive> = SUBR_DEFINITIONS[858].entry();
const ENTRY_0859: Option<DirectPrimitive> = SUBR_DEFINITIONS[859].entry();
const ENTRY_0860: Option<DirectPrimitive> = SUBR_DEFINITIONS[860].entry();
const ENTRY_0861: Option<DirectPrimitive> = SUBR_DEFINITIONS[861].entry();
const ENTRY_0862: Option<DirectPrimitive> = SUBR_DEFINITIONS[862].entry();
const ENTRY_0863: Option<DirectPrimitive> = SUBR_DEFINITIONS[863].entry();
const ENTRY_0864: Option<DirectPrimitive> = SUBR_DEFINITIONS[864].entry();
const ENTRY_0865: Option<DirectPrimitive> = SUBR_DEFINITIONS[865].entry();
const ENTRY_0866: Option<DirectPrimitive> = SUBR_DEFINITIONS[866].entry();
const ENTRY_0867: Option<DirectPrimitive> = SUBR_DEFINITIONS[867].entry();
const ENTRY_0868: Option<DirectPrimitive> = SUBR_DEFINITIONS[868].entry();
const ENTRY_0869: Option<DirectPrimitive> = SUBR_DEFINITIONS[869].entry();
const ENTRY_0870: Option<DirectPrimitive> = SUBR_DEFINITIONS[870].entry();
const ENTRY_0871: Option<DirectPrimitive> = SUBR_DEFINITIONS[871].entry();
const ENTRY_0872: Option<DirectPrimitive> = SUBR_DEFINITIONS[872].entry();
const ENTRY_0873: Option<DirectPrimitive> = SUBR_DEFINITIONS[873].entry();
const ENTRY_0874: Option<DirectPrimitive> = SUBR_DEFINITIONS[874].entry();
const ENTRY_0875: Option<DirectPrimitive> = SUBR_DEFINITIONS[875].entry();
const ENTRY_0876: Option<DirectPrimitive> = SUBR_DEFINITIONS[876].entry();
const ENTRY_0877: Option<DirectPrimitive> = SUBR_DEFINITIONS[877].entry();
const ENTRY_0878: Option<DirectPrimitive> = SUBR_DEFINITIONS[878].entry();
const ENTRY_0879: Option<DirectPrimitive> = SUBR_DEFINITIONS[879].entry();
const ENTRY_0880: Option<DirectPrimitive> = SUBR_DEFINITIONS[880].entry();
const ENTRY_0881: Option<DirectPrimitive> = SUBR_DEFINITIONS[881].entry();
const ENTRY_0882: Option<DirectPrimitive> = SUBR_DEFINITIONS[882].entry();
const ENTRY_0883: Option<DirectPrimitive> = SUBR_DEFINITIONS[883].entry();
const ENTRY_0884: Option<DirectPrimitive> = SUBR_DEFINITIONS[884].entry();
const ENTRY_0885: Option<DirectPrimitive> = SUBR_DEFINITIONS[885].entry();
const ENTRY_0886: Option<DirectPrimitive> = SUBR_DEFINITIONS[886].entry();
const ENTRY_0887: Option<DirectPrimitive> = SUBR_DEFINITIONS[887].entry();
const ENTRY_0888: Option<DirectPrimitive> = SUBR_DEFINITIONS[888].entry();
const ENTRY_0889: Option<DirectPrimitive> = SUBR_DEFINITIONS[889].entry();
const ENTRY_0890: Option<DirectPrimitive> = SUBR_DEFINITIONS[890].entry();
const ENTRY_0891: Option<DirectPrimitive> = SUBR_DEFINITIONS[891].entry();
const ENTRY_0892: Option<DirectPrimitive> = SUBR_DEFINITIONS[892].entry();
const ENTRY_0893: Option<DirectPrimitive> = SUBR_DEFINITIONS[893].entry();
const ENTRY_0894: Option<DirectPrimitive> = SUBR_DEFINITIONS[894].entry();
const ENTRY_0895: Option<DirectPrimitive> = SUBR_DEFINITIONS[895].entry();
const ENTRY_0896: Option<DirectPrimitive> = SUBR_DEFINITIONS[896].entry();
const ENTRY_0897: Option<DirectPrimitive> = SUBR_DEFINITIONS[897].entry();
const ENTRY_0898: Option<DirectPrimitive> = SUBR_DEFINITIONS[898].entry();
const ENTRY_0899: Option<DirectPrimitive> = SUBR_DEFINITIONS[899].entry();
const ENTRY_0900: Option<DirectPrimitive> = SUBR_DEFINITIONS[900].entry();
const ENTRY_0901: Option<DirectPrimitive> = SUBR_DEFINITIONS[901].entry();
const ENTRY_0902: Option<DirectPrimitive> = SUBR_DEFINITIONS[902].entry();
const ENTRY_0903: Option<DirectPrimitive> = SUBR_DEFINITIONS[903].entry();
const ENTRY_0904: Option<DirectPrimitive> = SUBR_DEFINITIONS[904].entry();
const ENTRY_0905: Option<DirectPrimitive> = SUBR_DEFINITIONS[905].entry();
const ENTRY_0906: Option<DirectPrimitive> = SUBR_DEFINITIONS[906].entry();
const ENTRY_0907: Option<DirectPrimitive> = SUBR_DEFINITIONS[907].entry();
const ENTRY_0908: Option<DirectPrimitive> = SUBR_DEFINITIONS[908].entry();
const ENTRY_0909: Option<DirectPrimitive> = SUBR_DEFINITIONS[909].entry();
const ENTRY_0910: Option<DirectPrimitive> = SUBR_DEFINITIONS[910].entry();
const ENTRY_0911: Option<DirectPrimitive> = SUBR_DEFINITIONS[911].entry();
const ENTRY_0912: Option<DirectPrimitive> = SUBR_DEFINITIONS[912].entry();
const ENTRY_0913: Option<DirectPrimitive> = SUBR_DEFINITIONS[913].entry();
const ENTRY_0914: Option<DirectPrimitive> = SUBR_DEFINITIONS[914].entry();
const ENTRY_0915: UnevalledPrimitive = SUBR_DEFINITIONS[915].special_form_entry();
const ENTRY_0916: UnevalledPrimitive = SUBR_DEFINITIONS[916].special_form_entry();
const ENTRY_0917: Option<DirectPrimitive> = SUBR_DEFINITIONS[917].entry();
const ENTRY_0918: UnevalledPrimitive = SUBR_DEFINITIONS[918].special_form_entry();
const ENTRY_0919: Option<DirectPrimitive> = SUBR_DEFINITIONS[919].entry();
const ENTRY_0920: Option<DirectPrimitive> = SUBR_DEFINITIONS[920].entry();
const ENTRY_0921: UnevalledPrimitive = SUBR_DEFINITIONS[921].special_form_entry();
const ENTRY_0922: UnevalledPrimitive = SUBR_DEFINITIONS[922].special_form_entry();
const ENTRY_0923: UnevalledPrimitive = SUBR_DEFINITIONS[923].special_form_entry();
const ENTRY_0924: Option<DirectPrimitive> = SUBR_DEFINITIONS[924].entry();
const ENTRY_0925: Option<DirectPrimitive> = SUBR_DEFINITIONS[925].entry();
const ENTRY_0926: Option<DirectPrimitive> = SUBR_DEFINITIONS[926].entry();
const ENTRY_0927: UnevalledPrimitive = SUBR_DEFINITIONS[927].special_form_entry();
const ENTRY_0928: Option<DirectPrimitive> = SUBR_DEFINITIONS[928].entry();
const ENTRY_0929: Option<DirectPrimitive> = SUBR_DEFINITIONS[929].entry();
const ENTRY_0930: UnevalledPrimitive = SUBR_DEFINITIONS[930].special_form_entry();
const ENTRY_0931: Option<DirectPrimitive> = SUBR_DEFINITIONS[931].entry();
const ENTRY_0932: Option<DirectPrimitive> = SUBR_DEFINITIONS[932].entry();
const ENTRY_0933: Option<DirectPrimitive> = SUBR_DEFINITIONS[933].entry();
const ENTRY_0934: UnevalledPrimitive = SUBR_DEFINITIONS[934].special_form_entry();
const ENTRY_0935: UnevalledPrimitive = SUBR_DEFINITIONS[935].special_form_entry();
const ENTRY_0936: UnevalledPrimitive = SUBR_DEFINITIONS[936].special_form_entry();
const ENTRY_0937: UnevalledPrimitive = SUBR_DEFINITIONS[937].special_form_entry();
const ENTRY_0938: UnevalledPrimitive = SUBR_DEFINITIONS[938].special_form_entry();
const ENTRY_0939: UnevalledPrimitive = SUBR_DEFINITIONS[939].special_form_entry();
const ENTRY_0940: UnevalledPrimitive = SUBR_DEFINITIONS[940].special_form_entry();
const ENTRY_0941: UnevalledPrimitive = SUBR_DEFINITIONS[941].special_form_entry();
const ENTRY_0942: UnevalledPrimitive = SUBR_DEFINITIONS[942].special_form_entry();
const ENTRY_0943: Option<DirectPrimitive> = SUBR_DEFINITIONS[943].entry();
const ENTRY_0944: Option<DirectPrimitive> = SUBR_DEFINITIONS[944].entry();
const ENTRY_0945: Option<DirectPrimitive> = SUBR_DEFINITIONS[945].entry();
const ENTRY_0946: Option<DirectPrimitive> = SUBR_DEFINITIONS[946].entry();
const ENTRY_0947: Option<DirectPrimitive> = SUBR_DEFINITIONS[947].entry();
const ENTRY_0948: Option<DirectPrimitive> = SUBR_DEFINITIONS[948].entry();
const ENTRY_0949: Option<DirectPrimitive> = SUBR_DEFINITIONS[949].entry();
const ENTRY_0950: Option<DirectPrimitive> = SUBR_DEFINITIONS[950].entry();
const ENTRY_0951: Option<DirectPrimitive> = SUBR_DEFINITIONS[951].entry();
const ENTRY_0952: Option<DirectPrimitive> = SUBR_DEFINITIONS[952].entry();
const ENTRY_0953: Option<DirectPrimitive> = SUBR_DEFINITIONS[953].entry();
const ENTRY_0954: Option<DirectPrimitive> = SUBR_DEFINITIONS[954].entry();
const ENTRY_0955: Option<DirectPrimitive> = SUBR_DEFINITIONS[955].entry();
const ENTRY_0956: Option<DirectPrimitive> = SUBR_DEFINITIONS[956].entry();
const ENTRY_0957: Option<DirectPrimitive> = SUBR_DEFINITIONS[957].entry();
const ENTRY_0958: Option<DirectPrimitive> = SUBR_DEFINITIONS[958].entry();
const ENTRY_0959: Option<DirectPrimitive> = SUBR_DEFINITIONS[959].entry();
const ENTRY_0960: Option<DirectPrimitive> = SUBR_DEFINITIONS[960].entry();
const ENTRY_0961: Option<DirectPrimitive> = SUBR_DEFINITIONS[961].entry();
const ENTRY_0962: Option<DirectPrimitive> = SUBR_DEFINITIONS[962].entry();
const ENTRY_0963: Option<DirectPrimitive> = SUBR_DEFINITIONS[963].entry();
const ENTRY_0964: Option<DirectPrimitive> = SUBR_DEFINITIONS[964].entry();
const ENTRY_0965: Option<DirectPrimitive> = SUBR_DEFINITIONS[965].entry();
const ENTRY_0966: Option<DirectPrimitive> = SUBR_DEFINITIONS[966].entry();
const ENTRY_0967: Option<DirectPrimitive> = SUBR_DEFINITIONS[967].entry();
const ENTRY_0968: Option<DirectPrimitive> = SUBR_DEFINITIONS[968].entry();
const ENTRY_0969: Option<DirectPrimitive> = SUBR_DEFINITIONS[969].entry();
const ENTRY_0970: Option<DirectPrimitive> = SUBR_DEFINITIONS[970].entry();
const ENTRY_0971: Option<DirectPrimitive> = SUBR_DEFINITIONS[971].entry();
const ENTRY_0972: Option<DirectPrimitive> = SUBR_DEFINITIONS[972].entry();
const ENTRY_0973: Option<DirectPrimitive> = SUBR_DEFINITIONS[973].entry();
const ENTRY_0974: Option<DirectPrimitive> = SUBR_DEFINITIONS[974].entry();
const ENTRY_0975: Option<DirectPrimitive> = SUBR_DEFINITIONS[975].entry();
const ENTRY_0976: Option<DirectPrimitive> = SUBR_DEFINITIONS[976].entry();
const ENTRY_0977: Option<DirectPrimitive> = SUBR_DEFINITIONS[977].entry();
const ENTRY_0978: Option<DirectPrimitive> = SUBR_DEFINITIONS[978].entry();
const ENTRY_0979: Option<DirectPrimitive> = SUBR_DEFINITIONS[979].entry();
const ENTRY_0980: Option<DirectPrimitive> = SUBR_DEFINITIONS[980].entry();
const ENTRY_0981: Option<DirectPrimitive> = SUBR_DEFINITIONS[981].entry();
const ENTRY_0982: Option<DirectPrimitive> = SUBR_DEFINITIONS[982].entry();
const ENTRY_0983: Option<DirectPrimitive> = SUBR_DEFINITIONS[983].entry();
const ENTRY_0984: Option<DirectPrimitive> = SUBR_DEFINITIONS[984].entry();
const ENTRY_0985: Option<DirectPrimitive> = SUBR_DEFINITIONS[985].entry();
const ENTRY_0986: Option<DirectPrimitive> = SUBR_DEFINITIONS[986].entry();
const ENTRY_0987: Option<DirectPrimitive> = SUBR_DEFINITIONS[987].entry();
const ENTRY_0988: Option<DirectPrimitive> = SUBR_DEFINITIONS[988].entry();
const ENTRY_0989: Option<DirectPrimitive> = SUBR_DEFINITIONS[989].entry();
const ENTRY_0990: Option<DirectPrimitive> = SUBR_DEFINITIONS[990].entry();
const ENTRY_0991: Option<DirectPrimitive> = SUBR_DEFINITIONS[991].entry();
const ENTRY_0992: Option<DirectPrimitive> = SUBR_DEFINITIONS[992].entry();
const ENTRY_0993: Option<DirectPrimitive> = SUBR_DEFINITIONS[993].entry();
const ENTRY_0994: Option<DirectPrimitive> = SUBR_DEFINITIONS[994].entry();
const ENTRY_0995: Option<DirectPrimitive> = SUBR_DEFINITIONS[995].entry();
const ENTRY_0996: Option<DirectPrimitive> = SUBR_DEFINITIONS[996].entry();
const ENTRY_0997: Option<DirectPrimitive> = SUBR_DEFINITIONS[997].entry();
const ENTRY_0998: Option<DirectPrimitive> = SUBR_DEFINITIONS[998].entry();
const ENTRY_0999: Option<DirectPrimitive> = SUBR_DEFINITIONS[999].entry();
const ENTRY_1000: Option<DirectPrimitive> = SUBR_DEFINITIONS[1000].entry();
const ENTRY_1001: Option<DirectPrimitive> = SUBR_DEFINITIONS[1001].entry();
const ENTRY_1002: Option<DirectPrimitive> = SUBR_DEFINITIONS[1002].entry();
const ENTRY_1003: Option<DirectPrimitive> = SUBR_DEFINITIONS[1003].entry();
const ENTRY_1004: Option<DirectPrimitive> = SUBR_DEFINITIONS[1004].entry();
const ENTRY_1005: Option<DirectPrimitive> = SUBR_DEFINITIONS[1005].entry();
const ENTRY_1006: Option<DirectPrimitive> = SUBR_DEFINITIONS[1006].entry();
const ENTRY_1007: Option<DirectPrimitive> = SUBR_DEFINITIONS[1007].entry();
const ENTRY_1008: Option<DirectPrimitive> = SUBR_DEFINITIONS[1008].entry();
const ENTRY_1009: Option<DirectPrimitive> = SUBR_DEFINITIONS[1009].entry();
const ENTRY_1010: Option<DirectPrimitive> = SUBR_DEFINITIONS[1010].entry();
const ENTRY_1011: Option<DirectPrimitive> = SUBR_DEFINITIONS[1011].entry();
const ENTRY_1012: Option<DirectPrimitive> = SUBR_DEFINITIONS[1012].entry();
const ENTRY_1013: Option<DirectPrimitive> = SUBR_DEFINITIONS[1013].entry();
const ENTRY_1014: Option<DirectPrimitive> = SUBR_DEFINITIONS[1014].entry();
const ENTRY_1015: Option<DirectPrimitive> = SUBR_DEFINITIONS[1015].entry();
const ENTRY_1016: Option<DirectPrimitive> = SUBR_DEFINITIONS[1016].entry();
const ENTRY_1017: Option<DirectPrimitive> = SUBR_DEFINITIONS[1017].entry();
const ENTRY_1018: Option<DirectPrimitive> = SUBR_DEFINITIONS[1018].entry();
const ENTRY_1019: Option<DirectPrimitive> = SUBR_DEFINITIONS[1019].entry();
const ENTRY_1020: Option<DirectPrimitive> = SUBR_DEFINITIONS[1020].entry();
const ENTRY_1021: Option<DirectPrimitive> = SUBR_DEFINITIONS[1021].entry();
const ENTRY_1022: Option<DirectPrimitive> = SUBR_DEFINITIONS[1022].entry();
const ENTRY_1023: Option<DirectPrimitive> = SUBR_DEFINITIONS[1023].entry();
const ENTRY_1024: Option<DirectPrimitive> = SUBR_DEFINITIONS[1024].entry();
const ENTRY_1025: Option<DirectPrimitive> = SUBR_DEFINITIONS[1025].entry();
const ENTRY_1026: Option<DirectPrimitive> = SUBR_DEFINITIONS[1026].entry();
const ENTRY_1027: Option<DirectPrimitive> = SUBR_DEFINITIONS[1027].entry();
const ENTRY_1028: Option<DirectPrimitive> = SUBR_DEFINITIONS[1028].entry();
const ENTRY_1029: Option<DirectPrimitive> = SUBR_DEFINITIONS[1029].entry();
const ENTRY_1030: Option<DirectPrimitive> = SUBR_DEFINITIONS[1030].entry();
const ENTRY_1031: Option<DirectPrimitive> = SUBR_DEFINITIONS[1031].entry();
const ENTRY_1032: Option<DirectPrimitive> = SUBR_DEFINITIONS[1032].entry();
const ENTRY_1033: Option<DirectPrimitive> = SUBR_DEFINITIONS[1033].entry();
const ENTRY_1034: Option<DirectPrimitive> = SUBR_DEFINITIONS[1034].entry();
const ENTRY_1035: Option<DirectPrimitive> = SUBR_DEFINITIONS[1035].entry();
const ENTRY_1036: Option<DirectPrimitive> = SUBR_DEFINITIONS[1036].entry();
const ENTRY_1037: Option<DirectPrimitive> = SUBR_DEFINITIONS[1037].entry();
const ENTRY_1038: Option<DirectPrimitive> = SUBR_DEFINITIONS[1038].entry();
const ENTRY_1039: Option<DirectPrimitive> = SUBR_DEFINITIONS[1039].entry();
const ENTRY_1040: Option<DirectPrimitive> = SUBR_DEFINITIONS[1040].entry();
const ENTRY_1041: Option<DirectPrimitive> = SUBR_DEFINITIONS[1041].entry();
const ENTRY_1042: Option<DirectPrimitive> = SUBR_DEFINITIONS[1042].entry();
const ENTRY_1043: Option<DirectPrimitive> = SUBR_DEFINITIONS[1043].entry();
const ENTRY_1044: Option<DirectPrimitive> = SUBR_DEFINITIONS[1044].entry();
const ENTRY_1045: Option<DirectPrimitive> = SUBR_DEFINITIONS[1045].entry();
const ENTRY_1046: Option<DirectPrimitive> = SUBR_DEFINITIONS[1046].entry();
const ENTRY_1047: Option<DirectPrimitive> = SUBR_DEFINITIONS[1047].entry();
const ENTRY_1048: Option<DirectPrimitive> = SUBR_DEFINITIONS[1048].entry();
const ENTRY_1049: Option<DirectPrimitive> = SUBR_DEFINITIONS[1049].entry();
const ENTRY_1050: Option<DirectPrimitive> = SUBR_DEFINITIONS[1050].entry();
const ENTRY_1051: Option<DirectPrimitive> = SUBR_DEFINITIONS[1051].entry();
const ENTRY_1052: Option<DirectPrimitive> = SUBR_DEFINITIONS[1052].entry();
const ENTRY_1053: Option<DirectPrimitive> = SUBR_DEFINITIONS[1053].entry();
const ENTRY_1054: Option<DirectPrimitive> = SUBR_DEFINITIONS[1054].entry();
const ENTRY_1055: Option<DirectPrimitive> = SUBR_DEFINITIONS[1055].entry();
const ENTRY_1056: Option<DirectPrimitive> = SUBR_DEFINITIONS[1056].entry();
const ENTRY_1057: Option<DirectPrimitive> = SUBR_DEFINITIONS[1057].entry();
const ENTRY_1058: Option<DirectPrimitive> = SUBR_DEFINITIONS[1058].entry();
const ENTRY_1059: Option<DirectPrimitive> = SUBR_DEFINITIONS[1059].entry();
const ENTRY_1060: Option<DirectPrimitive> = SUBR_DEFINITIONS[1060].entry();
const ENTRY_1061: Option<DirectPrimitive> = SUBR_DEFINITIONS[1061].entry();
const ENTRY_1062: Option<DirectPrimitive> = SUBR_DEFINITIONS[1062].entry();
const ENTRY_1063: Option<DirectPrimitive> = SUBR_DEFINITIONS[1063].entry();
const ENTRY_1064: Option<DirectPrimitive> = SUBR_DEFINITIONS[1064].entry();
const ENTRY_1065: Option<DirectPrimitive> = SUBR_DEFINITIONS[1065].entry();
const ENTRY_1066: Option<DirectPrimitive> = SUBR_DEFINITIONS[1066].entry();
const ENTRY_1067: Option<DirectPrimitive> = SUBR_DEFINITIONS[1067].entry();
const ENTRY_1068: Option<DirectPrimitive> = SUBR_DEFINITIONS[1068].entry();
const ENTRY_1069: Option<DirectPrimitive> = SUBR_DEFINITIONS[1069].entry();
const ENTRY_1070: Option<DirectPrimitive> = SUBR_DEFINITIONS[1070].entry();
const ENTRY_1071: Option<DirectPrimitive> = SUBR_DEFINITIONS[1071].entry();
const ENTRY_1072: Option<DirectPrimitive> = SUBR_DEFINITIONS[1072].entry();
const ENTRY_1073: Option<DirectPrimitive> = SUBR_DEFINITIONS[1073].entry();
const ENTRY_1074: Option<DirectPrimitive> = SUBR_DEFINITIONS[1074].entry();
const ENTRY_1075: Option<DirectPrimitive> = SUBR_DEFINITIONS[1075].entry();
const ENTRY_1076: Option<DirectPrimitive> = SUBR_DEFINITIONS[1076].entry();
const ENTRY_1077: Option<DirectPrimitive> = SUBR_DEFINITIONS[1077].entry();
const ENTRY_1078: Option<DirectPrimitive> = SUBR_DEFINITIONS[1078].entry();
const ENTRY_1079: Option<DirectPrimitive> = SUBR_DEFINITIONS[1079].entry();
const ENTRY_1080: Option<DirectPrimitive> = SUBR_DEFINITIONS[1080].entry();
const ENTRY_1081: Option<DirectPrimitive> = SUBR_DEFINITIONS[1081].entry();
const ENTRY_1082: Option<DirectPrimitive> = SUBR_DEFINITIONS[1082].entry();
const ENTRY_1083: Option<DirectPrimitive> = SUBR_DEFINITIONS[1083].entry();
const ENTRY_1084: Option<DirectPrimitive> = SUBR_DEFINITIONS[1084].entry();
const ENTRY_1085: Option<DirectPrimitive> = SUBR_DEFINITIONS[1085].entry();
const ENTRY_1086: Option<DirectPrimitive> = SUBR_DEFINITIONS[1086].entry();
const ENTRY_1087: Option<DirectPrimitive> = SUBR_DEFINITIONS[1087].entry();
const ENTRY_1088: Option<DirectPrimitive> = SUBR_DEFINITIONS[1088].entry();
const ENTRY_1089: Option<DirectPrimitive> = SUBR_DEFINITIONS[1089].entry();
const ENTRY_1090: Option<DirectPrimitive> = SUBR_DEFINITIONS[1090].entry();
const ENTRY_1091: Option<DirectPrimitive> = SUBR_DEFINITIONS[1091].entry();
const ENTRY_1092: Option<DirectPrimitive> = SUBR_DEFINITIONS[1092].entry();
const ENTRY_1093: Option<DirectPrimitive> = SUBR_DEFINITIONS[1093].entry();
const ENTRY_1094: Option<DirectPrimitive> = SUBR_DEFINITIONS[1094].entry();
const ENTRY_1095: Option<DirectPrimitive> = SUBR_DEFINITIONS[1095].entry();
const ENTRY_1096: Option<DirectPrimitive> = SUBR_DEFINITIONS[1096].entry();
const ENTRY_1097: Option<DirectPrimitive> = SUBR_DEFINITIONS[1097].entry();
const ENTRY_1098: Option<DirectPrimitive> = SUBR_DEFINITIONS[1098].entry();
const ENTRY_1099: Option<DirectPrimitive> = SUBR_DEFINITIONS[1099].entry();
const ENTRY_1100: Option<DirectPrimitive> = SUBR_DEFINITIONS[1100].entry();
const ENTRY_1101: Option<DirectPrimitive> = SUBR_DEFINITIONS[1101].entry();
const ENTRY_1102: Option<DirectPrimitive> = SUBR_DEFINITIONS[1102].entry();
const ENTRY_1103: Option<DirectPrimitive> = SUBR_DEFINITIONS[1103].entry();
const ENTRY_1104: Option<DirectPrimitive> = SUBR_DEFINITIONS[1104].entry();
const ENTRY_1105: Option<DirectPrimitive> = SUBR_DEFINITIONS[1105].entry();
const ENTRY_1106: Option<DirectPrimitive> = SUBR_DEFINITIONS[1106].entry();
const ENTRY_1107: Option<DirectPrimitive> = SUBR_DEFINITIONS[1107].entry();
const ENTRY_1108: Option<DirectPrimitive> = SUBR_DEFINITIONS[1108].entry();
const ENTRY_1109: Option<DirectPrimitive> = SUBR_DEFINITIONS[1109].entry();
const ENTRY_1110: Option<DirectPrimitive> = SUBR_DEFINITIONS[1110].entry();
const ENTRY_1111: Option<DirectPrimitive> = SUBR_DEFINITIONS[1111].entry();
const ENTRY_1112: Option<DirectPrimitive> = SUBR_DEFINITIONS[1112].entry();
const ENTRY_1113: Option<DirectPrimitive> = SUBR_DEFINITIONS[1113].entry();
const ENTRY_1114: Option<DirectPrimitive> = SUBR_DEFINITIONS[1114].entry();
const ENTRY_1115: Option<DirectPrimitive> = SUBR_DEFINITIONS[1115].entry();
const ENTRY_1116: Option<DirectPrimitive> = SUBR_DEFINITIONS[1116].entry();
const ENTRY_1117: Option<DirectPrimitive> = SUBR_DEFINITIONS[1117].entry();
const ENTRY_1118: Option<DirectPrimitive> = SUBR_DEFINITIONS[1118].entry();
const ENTRY_1119: Option<DirectPrimitive> = SUBR_DEFINITIONS[1119].entry();
const ENTRY_1120: Option<DirectPrimitive> = SUBR_DEFINITIONS[1120].entry();
const ENTRY_1121: Option<DirectPrimitive> = SUBR_DEFINITIONS[1121].entry();
const ENTRY_1122: Option<DirectPrimitive> = SUBR_DEFINITIONS[1122].entry();
const ENTRY_1123: Option<DirectPrimitive> = SUBR_DEFINITIONS[1123].entry();
const ENTRY_1124: Option<DirectPrimitive> = SUBR_DEFINITIONS[1124].entry();
const ENTRY_1125: Option<DirectPrimitive> = SUBR_DEFINITIONS[1125].entry();
const ENTRY_1126: Option<DirectPrimitive> = SUBR_DEFINITIONS[1126].entry();
const ENTRY_1127: Option<DirectPrimitive> = SUBR_DEFINITIONS[1127].entry();
const ENTRY_1128: Option<DirectPrimitive> = SUBR_DEFINITIONS[1128].entry();
const ENTRY_1129: Option<DirectPrimitive> = SUBR_DEFINITIONS[1129].entry();
const ENTRY_1130: Option<DirectPrimitive> = SUBR_DEFINITIONS[1130].entry();
const ENTRY_1131: Option<DirectPrimitive> = SUBR_DEFINITIONS[1131].entry();
const ENTRY_1132: Option<DirectPrimitive> = SUBR_DEFINITIONS[1132].entry();
const ENTRY_1133: Option<DirectPrimitive> = SUBR_DEFINITIONS[1133].entry();
const ENTRY_1134: Option<DirectPrimitive> = SUBR_DEFINITIONS[1134].entry();
const ENTRY_1135: Option<DirectPrimitive> = SUBR_DEFINITIONS[1135].entry();
const ENTRY_1136: Option<DirectPrimitive> = SUBR_DEFINITIONS[1136].entry();
const ENTRY_1137: Option<DirectPrimitive> = SUBR_DEFINITIONS[1137].entry();
const ENTRY_1138: Option<DirectPrimitive> = SUBR_DEFINITIONS[1138].entry();
const ENTRY_1139: Option<DirectPrimitive> = SUBR_DEFINITIONS[1139].entry();
const ENTRY_1140: Option<DirectPrimitive> = SUBR_DEFINITIONS[1140].entry();
const ENTRY_1141: Option<DirectPrimitive> = SUBR_DEFINITIONS[1141].entry();
const ENTRY_1142: Option<DirectPrimitive> = SUBR_DEFINITIONS[1142].entry();
const ENTRY_1143: Option<DirectPrimitive> = SUBR_DEFINITIONS[1143].entry();
const ENTRY_1144: Option<DirectPrimitive> = SUBR_DEFINITIONS[1144].entry();
const ENTRY_1145: Option<DirectPrimitive> = SUBR_DEFINITIONS[1145].entry();
const ENTRY_1146: Option<DirectPrimitive> = SUBR_DEFINITIONS[1146].entry();
const ENTRY_1147: Option<DirectPrimitive> = SUBR_DEFINITIONS[1147].entry();
const ENTRY_1148: Option<DirectPrimitive> = SUBR_DEFINITIONS[1148].entry();
const ENTRY_1149: Option<DirectPrimitive> = SUBR_DEFINITIONS[1149].entry();
const ENTRY_1150: Option<DirectPrimitive> = SUBR_DEFINITIONS[1150].entry();
const ENTRY_1151: Option<DirectPrimitive> = SUBR_DEFINITIONS[1151].entry();
const ENTRY_1152: Option<DirectPrimitive> = SUBR_DEFINITIONS[1152].entry();
const ENTRY_1153: Option<DirectPrimitive> = SUBR_DEFINITIONS[1153].entry();
const ENTRY_1154: Option<DirectPrimitive> = SUBR_DEFINITIONS[1154].entry();
const ENTRY_1155: Option<DirectPrimitive> = SUBR_DEFINITIONS[1155].entry();
const ENTRY_1156: Option<DirectPrimitive> = SUBR_DEFINITIONS[1156].entry();
const ENTRY_1157: Option<DirectPrimitive> = SUBR_DEFINITIONS[1157].entry();
const ENTRY_1158: Option<DirectPrimitive> = SUBR_DEFINITIONS[1158].entry();
const ENTRY_1159: Option<DirectPrimitive> = SUBR_DEFINITIONS[1159].entry();
const ENTRY_1160: Option<DirectPrimitive> = SUBR_DEFINITIONS[1160].entry();
const ENTRY_1161: Option<DirectPrimitive> = SUBR_DEFINITIONS[1161].entry();
const ENTRY_1162: Option<DirectPrimitive> = SUBR_DEFINITIONS[1162].entry();
const ENTRY_1163: Option<DirectPrimitive> = SUBR_DEFINITIONS[1163].entry();
const ENTRY_1164: Option<DirectPrimitive> = SUBR_DEFINITIONS[1164].entry();
const ENTRY_1165: Option<DirectPrimitive> = SUBR_DEFINITIONS[1165].entry();
const ENTRY_1166: Option<DirectPrimitive> = SUBR_DEFINITIONS[1166].entry();
const ENTRY_1167: Option<DirectPrimitive> = SUBR_DEFINITIONS[1167].entry();
const ENTRY_1168: Option<DirectPrimitive> = SUBR_DEFINITIONS[1168].entry();
const ENTRY_1169: Option<DirectPrimitive> = SUBR_DEFINITIONS[1169].entry();
const ENTRY_1170: Option<DirectPrimitive> = SUBR_DEFINITIONS[1170].entry();
const ENTRY_1171: Option<DirectPrimitive> = SUBR_DEFINITIONS[1171].entry();
const ENTRY_1172: Option<DirectPrimitive> = SUBR_DEFINITIONS[1172].entry();
const ENTRY_1173: Option<DirectPrimitive> = SUBR_DEFINITIONS[1173].entry();
const ENTRY_1174: Option<DirectPrimitive> = SUBR_DEFINITIONS[1174].entry();
const ENTRY_1175: Option<DirectPrimitive> = SUBR_DEFINITIONS[1175].entry();
const ENTRY_1176: Option<DirectPrimitive> = SUBR_DEFINITIONS[1176].entry();
const ENTRY_1177: Option<DirectPrimitive> = SUBR_DEFINITIONS[1177].entry();
const ENTRY_1178: Option<DirectPrimitive> = SUBR_DEFINITIONS[1178].entry();
const ENTRY_1179: Option<DirectPrimitive> = SUBR_DEFINITIONS[1179].entry();
const ENTRY_1180: Option<DirectPrimitive> = SUBR_DEFINITIONS[1180].entry();
const ENTRY_1181: Option<DirectPrimitive> = SUBR_DEFINITIONS[1181].entry();
const ENTRY_1182: Option<DirectPrimitive> = SUBR_DEFINITIONS[1182].entry();
const ENTRY_1183: Option<DirectPrimitive> = SUBR_DEFINITIONS[1183].entry();
const ENTRY_1184: Option<DirectPrimitive> = SUBR_DEFINITIONS[1184].entry();
const ENTRY_1185: Option<DirectPrimitive> = SUBR_DEFINITIONS[1185].entry();
const ENTRY_1186: Option<DirectPrimitive> = SUBR_DEFINITIONS[1186].entry();
const ENTRY_1187: Option<DirectPrimitive> = SUBR_DEFINITIONS[1187].entry();
const ENTRY_1188: Option<DirectPrimitive> = SUBR_DEFINITIONS[1188].entry();
const ENTRY_1189: Option<DirectPrimitive> = SUBR_DEFINITIONS[1189].entry();
const ENTRY_1190: Option<DirectPrimitive> = SUBR_DEFINITIONS[1190].entry();
const ENTRY_1191: Option<DirectPrimitive> = SUBR_DEFINITIONS[1191].entry();
const ENTRY_1192: Option<DirectPrimitive> = SUBR_DEFINITIONS[1192].entry();
const ENTRY_1193: Option<DirectPrimitive> = SUBR_DEFINITIONS[1193].entry();
const ENTRY_1194: Option<DirectPrimitive> = SUBR_DEFINITIONS[1194].entry();
const ENTRY_1195: Option<DirectPrimitive> = SUBR_DEFINITIONS[1195].entry();
const ENTRY_1196: Option<DirectPrimitive> = SUBR_DEFINITIONS[1196].entry();
const ENTRY_1197: Option<DirectPrimitive> = SUBR_DEFINITIONS[1197].entry();
const ENTRY_1198: Option<DirectPrimitive> = SUBR_DEFINITIONS[1198].entry();
const ENTRY_1199: Option<DirectPrimitive> = SUBR_DEFINITIONS[1199].entry();
const ENTRY_1200: Option<DirectPrimitive> = SUBR_DEFINITIONS[1200].entry();
const ENTRY_1201: Option<DirectPrimitive> = SUBR_DEFINITIONS[1201].entry();
const ENTRY_1202: Option<DirectPrimitive> = SUBR_DEFINITIONS[1202].entry();
const ENTRY_1203: Option<DirectPrimitive> = SUBR_DEFINITIONS[1203].entry();
const ENTRY_1204: Option<DirectPrimitive> = SUBR_DEFINITIONS[1204].entry();
const ENTRY_1205: Option<DirectPrimitive> = SUBR_DEFINITIONS[1205].entry();
const ENTRY_1206: Option<DirectPrimitive> = SUBR_DEFINITIONS[1206].entry();
const ENTRY_1207: Option<DirectPrimitive> = SUBR_DEFINITIONS[1207].entry();
const ENTRY_1208: Option<DirectPrimitive> = SUBR_DEFINITIONS[1208].entry();
const ENTRY_1209: Option<DirectPrimitive> = SUBR_DEFINITIONS[1209].entry();
const ENTRY_1210: Option<DirectPrimitive> = SUBR_DEFINITIONS[1210].entry();
const ENTRY_1211: Option<DirectPrimitive> = SUBR_DEFINITIONS[1211].entry();
const ENTRY_1212: Option<DirectPrimitive> = SUBR_DEFINITIONS[1212].entry();
const ENTRY_1213: Option<DirectPrimitive> = SUBR_DEFINITIONS[1213].entry();
const ENTRY_1214: Option<DirectPrimitive> = SUBR_DEFINITIONS[1214].entry();
const ENTRY_1215: Option<DirectPrimitive> = SUBR_DEFINITIONS[1215].entry();
const ENTRY_1216: Option<DirectPrimitive> = SUBR_DEFINITIONS[1216].entry();
const ENTRY_1217: Option<DirectPrimitive> = SUBR_DEFINITIONS[1217].entry();
const ENTRY_1218: Option<DirectPrimitive> = SUBR_DEFINITIONS[1218].entry();
const ENTRY_1219: Option<DirectPrimitive> = SUBR_DEFINITIONS[1219].entry();
const ENTRY_1220: Option<DirectPrimitive> = SUBR_DEFINITIONS[1220].entry();
const ENTRY_1221: Option<DirectPrimitive> = SUBR_DEFINITIONS[1221].entry();
const ENTRY_1222: Option<DirectPrimitive> = SUBR_DEFINITIONS[1222].entry();
const ENTRY_1223: Option<DirectPrimitive> = SUBR_DEFINITIONS[1223].entry();
const ENTRY_1224: Option<DirectPrimitive> = SUBR_DEFINITIONS[1224].entry();
const ENTRY_1225: Option<DirectPrimitive> = SUBR_DEFINITIONS[1225].entry();
const ENTRY_1226: Option<DirectPrimitive> = SUBR_DEFINITIONS[1226].entry();
const ENTRY_1227: Option<DirectPrimitive> = SUBR_DEFINITIONS[1227].entry();
const ENTRY_1228: Option<DirectPrimitive> = SUBR_DEFINITIONS[1228].entry();
const ENTRY_1229: Option<DirectPrimitive> = SUBR_DEFINITIONS[1229].entry();
const ENTRY_1230: Option<DirectPrimitive> = SUBR_DEFINITIONS[1230].entry();
const ENTRY_1231: Option<DirectPrimitive> = SUBR_DEFINITIONS[1231].entry();
const ENTRY_1232: Option<DirectPrimitive> = SUBR_DEFINITIONS[1232].entry();
const ENTRY_1233: Option<DirectPrimitive> = SUBR_DEFINITIONS[1233].entry();
const ENTRY_1234: Option<DirectPrimitive> = SUBR_DEFINITIONS[1234].entry();
const ENTRY_1235: Option<DirectPrimitive> = SUBR_DEFINITIONS[1235].entry();
const ENTRY_1236: Option<DirectPrimitive> = SUBR_DEFINITIONS[1236].entry();
const ENTRY_1237: Option<DirectPrimitive> = SUBR_DEFINITIONS[1237].entry();
const ENTRY_1238: Option<DirectPrimitive> = SUBR_DEFINITIONS[1238].entry();
const ENTRY_1239: Option<DirectPrimitive> = SUBR_DEFINITIONS[1239].entry();
const ENTRY_1240: Option<DirectPrimitive> = SUBR_DEFINITIONS[1240].entry();
const ENTRY_1241: Option<DirectPrimitive> = SUBR_DEFINITIONS[1241].entry();
const ENTRY_1242: Option<DirectPrimitive> = SUBR_DEFINITIONS[1242].entry();
const ENTRY_1243: Option<DirectPrimitive> = SUBR_DEFINITIONS[1243].entry();
const ENTRY_1244: Option<DirectPrimitive> = SUBR_DEFINITIONS[1244].entry();
const ENTRY_1245: Option<DirectPrimitive> = SUBR_DEFINITIONS[1245].entry();
const ENTRY_1246: Option<DirectPrimitive> = SUBR_DEFINITIONS[1246].entry();
const ENTRY_1247: Option<DirectPrimitive> = SUBR_DEFINITIONS[1247].entry();
const ENTRY_1248: Option<DirectPrimitive> = SUBR_DEFINITIONS[1248].entry();
const ENTRY_1249: Option<DirectPrimitive> = SUBR_DEFINITIONS[1249].entry();
const ENTRY_1250: Option<DirectPrimitive> = SUBR_DEFINITIONS[1250].entry();
const ENTRY_1251: Option<DirectPrimitive> = SUBR_DEFINITIONS[1251].entry();
const ENTRY_1252: Option<DirectPrimitive> = SUBR_DEFINITIONS[1252].entry();
const ENTRY_1253: Option<DirectPrimitive> = SUBR_DEFINITIONS[1253].entry();
const ENTRY_1254: Option<DirectPrimitive> = SUBR_DEFINITIONS[1254].entry();
const ENTRY_1255: Option<DirectPrimitive> = SUBR_DEFINITIONS[1255].entry();
const ENTRY_1256: Option<DirectPrimitive> = SUBR_DEFINITIONS[1256].entry();
const ENTRY_1257: Option<DirectPrimitive> = SUBR_DEFINITIONS[1257].entry();
const ENTRY_1258: Option<DirectPrimitive> = SUBR_DEFINITIONS[1258].entry();
const ENTRY_1259: Option<DirectPrimitive> = SUBR_DEFINITIONS[1259].entry();
const ENTRY_1260: Option<DirectPrimitive> = SUBR_DEFINITIONS[1260].entry();
const ENTRY_1261: Option<DirectPrimitive> = SUBR_DEFINITIONS[1261].entry();
const ENTRY_1262: Option<DirectPrimitive> = SUBR_DEFINITIONS[1262].entry();
const ENTRY_1263: Option<DirectPrimitive> = SUBR_DEFINITIONS[1263].entry();
const ENTRY_1264: Option<DirectPrimitive> = SUBR_DEFINITIONS[1264].entry();
const ENTRY_1265: Option<DirectPrimitive> = SUBR_DEFINITIONS[1265].entry();
const ENTRY_1266: Option<DirectPrimitive> = SUBR_DEFINITIONS[1266].entry();
const ENTRY_1267: Option<DirectPrimitive> = SUBR_DEFINITIONS[1267].entry();
const ENTRY_1268: Option<DirectPrimitive> = SUBR_DEFINITIONS[1268].entry();
const ENTRY_1269: Option<DirectPrimitive> = SUBR_DEFINITIONS[1269].entry();
const ENTRY_1270: Option<DirectPrimitive> = SUBR_DEFINITIONS[1270].entry();
const ENTRY_1271: Option<DirectPrimitive> = SUBR_DEFINITIONS[1271].entry();
const ENTRY_1272: Option<DirectPrimitive> = SUBR_DEFINITIONS[1272].entry();
const ENTRY_1273: Option<DirectPrimitive> = SUBR_DEFINITIONS[1273].entry();
const ENTRY_1274: Option<DirectPrimitive> = SUBR_DEFINITIONS[1274].entry();
const ENTRY_1275: Option<DirectPrimitive> = SUBR_DEFINITIONS[1275].entry();
const ENTRY_1276: Option<DirectPrimitive> = SUBR_DEFINITIONS[1276].entry();
const ENTRY_1277: Option<DirectPrimitive> = SUBR_DEFINITIONS[1277].entry();
const ENTRY_1278: Option<DirectPrimitive> = SUBR_DEFINITIONS[1278].entry();
const ENTRY_1279: Option<DirectPrimitive> = SUBR_DEFINITIONS[1279].entry();
const ENTRY_1280: Option<DirectPrimitive> = SUBR_DEFINITIONS[1280].entry();
const ENTRY_1281: Option<DirectPrimitive> = SUBR_DEFINITIONS[1281].entry();
const ENTRY_1282: Option<DirectPrimitive> = SUBR_DEFINITIONS[1282].entry();
const ENTRY_1283: Option<DirectPrimitive> = SUBR_DEFINITIONS[1283].entry();
const ENTRY_1284: Option<DirectPrimitive> = SUBR_DEFINITIONS[1284].entry();
const ENTRY_1285: Option<DirectPrimitive> = SUBR_DEFINITIONS[1285].entry();
const ENTRY_1286: Option<DirectPrimitive> = SUBR_DEFINITIONS[1286].entry();
const ENTRY_1287: Option<DirectPrimitive> = SUBR_DEFINITIONS[1287].entry();
const ENTRY_1288: Option<DirectPrimitive> = SUBR_DEFINITIONS[1288].entry();
const ENTRY_1289: Option<DirectPrimitive> = SUBR_DEFINITIONS[1289].entry();
const ENTRY_1290: Option<DirectPrimitive> = SUBR_DEFINITIONS[1290].entry();
const ENTRY_1291: Option<DirectPrimitive> = SUBR_DEFINITIONS[1291].entry();
const ENTRY_1292: Option<DirectPrimitive> = SUBR_DEFINITIONS[1292].entry();
const ENTRY_1293: Option<DirectPrimitive> = SUBR_DEFINITIONS[1293].entry();
const ENTRY_1294: Option<DirectPrimitive> = SUBR_DEFINITIONS[1294].entry();
const ENTRY_1295: Option<DirectPrimitive> = SUBR_DEFINITIONS[1295].entry();
const ENTRY_1296: Option<DirectPrimitive> = SUBR_DEFINITIONS[1296].entry();
const ENTRY_1297: Option<DirectPrimitive> = SUBR_DEFINITIONS[1297].entry();
const ENTRY_1298: Option<DirectPrimitive> = SUBR_DEFINITIONS[1298].entry();
const ENTRY_1299: Option<DirectPrimitive> = SUBR_DEFINITIONS[1299].entry();
const ENTRY_1300: Option<DirectPrimitive> = SUBR_DEFINITIONS[1300].entry();
const ENTRY_1301: Option<DirectPrimitive> = SUBR_DEFINITIONS[1301].entry();
const ENTRY_1302: Option<DirectPrimitive> = SUBR_DEFINITIONS[1302].entry();
const ENTRY_1303: Option<DirectPrimitive> = SUBR_DEFINITIONS[1303].entry();
const ENTRY_1304: Option<DirectPrimitive> = SUBR_DEFINITIONS[1304].entry();
const ENTRY_1305: Option<DirectPrimitive> = SUBR_DEFINITIONS[1305].entry();
const ENTRY_1306: Option<DirectPrimitive> = SUBR_DEFINITIONS[1306].entry();
const ENTRY_1307: Option<DirectPrimitive> = SUBR_DEFINITIONS[1307].entry();
const ENTRY_1308: Option<DirectPrimitive> = SUBR_DEFINITIONS[1308].entry();
const ENTRY_1309: Option<DirectPrimitive> = SUBR_DEFINITIONS[1309].entry();
const ENTRY_1310: Option<DirectPrimitive> = SUBR_DEFINITIONS[1310].entry();
const ENTRY_1311: Option<DirectPrimitive> = SUBR_DEFINITIONS[1311].entry();
const ENTRY_1312: Option<DirectPrimitive> = SUBR_DEFINITIONS[1312].entry();
const ENTRY_1313: Option<DirectPrimitive> = SUBR_DEFINITIONS[1313].entry();
const ENTRY_1314: Option<DirectPrimitive> = SUBR_DEFINITIONS[1314].entry();
const ENTRY_1315: Option<DirectPrimitive> = SUBR_DEFINITIONS[1315].entry();
const ENTRY_1316: Option<DirectPrimitive> = SUBR_DEFINITIONS[1316].entry();
const ENTRY_1317: Option<DirectPrimitive> = SUBR_DEFINITIONS[1317].entry();
const ENTRY_1318: Option<DirectPrimitive> = SUBR_DEFINITIONS[1318].entry();
const ENTRY_1319: Option<DirectPrimitive> = SUBR_DEFINITIONS[1319].entry();
const ENTRY_1320: Option<DirectPrimitive> = SUBR_DEFINITIONS[1320].entry();
const ENTRY_1321: Option<DirectPrimitive> = SUBR_DEFINITIONS[1321].entry();
const ENTRY_1322: Option<DirectPrimitive> = SUBR_DEFINITIONS[1322].entry();
const ENTRY_1323: Option<DirectPrimitive> = SUBR_DEFINITIONS[1323].entry();
const ENTRY_1324: Option<DirectPrimitive> = SUBR_DEFINITIONS[1324].entry();
const ENTRY_1325: Option<DirectPrimitive> = SUBR_DEFINITIONS[1325].entry();
const ENTRY_1326: Option<DirectPrimitive> = SUBR_DEFINITIONS[1326].entry();
const ENTRY_1327: Option<DirectPrimitive> = SUBR_DEFINITIONS[1327].entry();
const ENTRY_1328: Option<DirectPrimitive> = SUBR_DEFINITIONS[1328].entry();
const ENTRY_1329: Option<DirectPrimitive> = SUBR_DEFINITIONS[1329].entry();
const ENTRY_1330: Option<DirectPrimitive> = SUBR_DEFINITIONS[1330].entry();
const ENTRY_1331: Option<DirectPrimitive> = SUBR_DEFINITIONS[1331].entry();
const ENTRY_1332: Option<DirectPrimitive> = SUBR_DEFINITIONS[1332].entry();
const ENTRY_1333: Option<DirectPrimitive> = SUBR_DEFINITIONS[1333].entry();
const ENTRY_1334: Option<DirectPrimitive> = SUBR_DEFINITIONS[1334].entry();
const ENTRY_1335: Option<DirectPrimitive> = SUBR_DEFINITIONS[1335].entry();
const ENTRY_1336: Option<DirectPrimitive> = SUBR_DEFINITIONS[1336].entry();
const ENTRY_1337: Option<DirectPrimitive> = SUBR_DEFINITIONS[1337].entry();
const ENTRY_1338: Option<DirectPrimitive> = SUBR_DEFINITIONS[1338].entry();
const ENTRY_1339: Option<DirectPrimitive> = SUBR_DEFINITIONS[1339].entry();
const ENTRY_1340: Option<DirectPrimitive> = SUBR_DEFINITIONS[1340].entry();
const ENTRY_1341: Option<DirectPrimitive> = SUBR_DEFINITIONS[1341].entry();
const ENTRY_1342: Option<DirectPrimitive> = SUBR_DEFINITIONS[1342].entry();
const ENTRY_1343: Option<DirectPrimitive> = SUBR_DEFINITIONS[1343].entry();
const ENTRY_1344: Option<DirectPrimitive> = SUBR_DEFINITIONS[1344].entry();
const ENTRY_1345: Option<DirectPrimitive> = SUBR_DEFINITIONS[1345].entry();
const ENTRY_1346: Option<DirectPrimitive> = SUBR_DEFINITIONS[1346].entry();
const ENTRY_1347: Option<DirectPrimitive> = SUBR_DEFINITIONS[1347].entry();
const ENTRY_1348: Option<DirectPrimitive> = SUBR_DEFINITIONS[1348].entry();
const ENTRY_1349: Option<DirectPrimitive> = SUBR_DEFINITIONS[1349].entry();
const ENTRY_1350: Option<DirectPrimitive> = SUBR_DEFINITIONS[1350].entry();
const ENTRY_1351: Option<DirectPrimitive> = SUBR_DEFINITIONS[1351].entry();
const ENTRY_1352: Option<DirectPrimitive> = SUBR_DEFINITIONS[1352].entry();
const ENTRY_1353: Option<DirectPrimitive> = SUBR_DEFINITIONS[1353].entry();
const ENTRY_1354: Option<DirectPrimitive> = SUBR_DEFINITIONS[1354].entry();
const ENTRY_1355: Option<DirectPrimitive> = SUBR_DEFINITIONS[1355].entry();
const ENTRY_1356: Option<DirectPrimitive> = SUBR_DEFINITIONS[1356].entry();
const ENTRY_1357: Option<DirectPrimitive> = SUBR_DEFINITIONS[1357].entry();
const ENTRY_1358: Option<DirectPrimitive> = SUBR_DEFINITIONS[1358].entry();
const ENTRY_1359: Option<DirectPrimitive> = SUBR_DEFINITIONS[1359].entry();
const ENTRY_1360: Option<DirectPrimitive> = SUBR_DEFINITIONS[1360].entry();
const ENTRY_1361: Option<DirectPrimitive> = SUBR_DEFINITIONS[1361].entry();
const ENTRY_1362: Option<DirectPrimitive> = SUBR_DEFINITIONS[1362].entry();
const ENTRY_1363: Option<DirectPrimitive> = SUBR_DEFINITIONS[1363].entry();
const ENTRY_1364: Option<DirectPrimitive> = SUBR_DEFINITIONS[1364].entry();
const ENTRY_1365: Option<DirectPrimitive> = SUBR_DEFINITIONS[1365].entry();
const ENTRY_1366: Option<DirectPrimitive> = SUBR_DEFINITIONS[1366].entry();
const ENTRY_1367: Option<DirectPrimitive> = SUBR_DEFINITIONS[1367].entry();
const ENTRY_1368: Option<DirectPrimitive> = SUBR_DEFINITIONS[1368].entry();
const ENTRY_1369: Option<DirectPrimitive> = SUBR_DEFINITIONS[1369].entry();
const ENTRY_1370: Option<DirectPrimitive> = SUBR_DEFINITIONS[1370].entry();
const ENTRY_1371: Option<DirectPrimitive> = SUBR_DEFINITIONS[1371].entry();
const ENTRY_1372: Option<DirectPrimitive> = SUBR_DEFINITIONS[1372].entry();
const ENTRY_1373: Option<DirectPrimitive> = SUBR_DEFINITIONS[1373].entry();
const ENTRY_1374: Option<DirectPrimitive> = SUBR_DEFINITIONS[1374].entry();
const ENTRY_1375: Option<DirectPrimitive> = SUBR_DEFINITIONS[1375].entry();
const ENTRY_1376: Option<DirectPrimitive> = SUBR_DEFINITIONS[1376].entry();
const ENTRY_1377: Option<DirectPrimitive> = SUBR_DEFINITIONS[1377].entry();
const ENTRY_1378: Option<DirectPrimitive> = SUBR_DEFINITIONS[1378].entry();
const ENTRY_1379: Option<DirectPrimitive> = SUBR_DEFINITIONS[1379].entry();
const ENTRY_1380: Option<DirectPrimitive> = SUBR_DEFINITIONS[1380].entry();
const ENTRY_1381: Option<DirectPrimitive> = SUBR_DEFINITIONS[1381].entry();
const ENTRY_1382: Option<DirectPrimitive> = SUBR_DEFINITIONS[1382].entry();
const ENTRY_1383: Option<DirectPrimitive> = SUBR_DEFINITIONS[1383].entry();
const ENTRY_1384: Option<DirectPrimitive> = SUBR_DEFINITIONS[1384].entry();
const ENTRY_1385: Option<DirectPrimitive> = SUBR_DEFINITIONS[1385].entry();
const ENTRY_1386: Option<DirectPrimitive> = SUBR_DEFINITIONS[1386].entry();
const ENTRY_1387: Option<DirectPrimitive> = SUBR_DEFINITIONS[1387].entry();
const ENTRY_1388: Option<DirectPrimitive> = SUBR_DEFINITIONS[1388].entry();
const ENTRY_1389: Option<DirectPrimitive> = SUBR_DEFINITIONS[1389].entry();
const ENTRY_1390: Option<DirectPrimitive> = SUBR_DEFINITIONS[1390].entry();
const ENTRY_1391: Option<DirectPrimitive> = SUBR_DEFINITIONS[1391].entry();
const ENTRY_1392: Option<DirectPrimitive> = SUBR_DEFINITIONS[1392].entry();
const ENTRY_1393: Option<DirectPrimitive> = SUBR_DEFINITIONS[1393].entry();
const ENTRY_1394: Option<DirectPrimitive> = SUBR_DEFINITIONS[1394].entry();
const ENTRY_1395: Option<DirectPrimitive> = SUBR_DEFINITIONS[1395].entry();
const ENTRY_1396: Option<DirectPrimitive> = SUBR_DEFINITIONS[1396].entry();
const ENTRY_1397: Option<DirectPrimitive> = SUBR_DEFINITIONS[1397].entry();
const ENTRY_1398: Option<DirectPrimitive> = SUBR_DEFINITIONS[1398].entry();
const ENTRY_1399: Option<DirectPrimitive> = SUBR_DEFINITIONS[1399].entry();
const ENTRY_1400: Option<DirectPrimitive> = SUBR_DEFINITIONS[1400].entry();
const ENTRY_1401: Option<DirectPrimitive> = SUBR_DEFINITIONS[1401].entry();
const ENTRY_1402: Option<DirectPrimitive> = SUBR_DEFINITIONS[1402].entry();
const ENTRY_1403: Option<DirectPrimitive> = SUBR_DEFINITIONS[1403].entry();
const ENTRY_1404: Option<DirectPrimitive> = SUBR_DEFINITIONS[1404].entry();
const ENTRY_1405: Option<DirectPrimitive> = SUBR_DEFINITIONS[1405].entry();
const ENTRY_1406: Option<DirectPrimitive> = SUBR_DEFINITIONS[1406].entry();
const ENTRY_1407: Option<DirectPrimitive> = SUBR_DEFINITIONS[1407].entry();
const ENTRY_1408: Option<DirectPrimitive> = SUBR_DEFINITIONS[1408].entry();
const ENTRY_1409: Option<DirectPrimitive> = SUBR_DEFINITIONS[1409].entry();
const ENTRY_1410: Option<DirectPrimitive> = SUBR_DEFINITIONS[1410].entry();
const ENTRY_1411: Option<DirectPrimitive> = SUBR_DEFINITIONS[1411].entry();
const ENTRY_1412: Option<DirectPrimitive> = SUBR_DEFINITIONS[1412].entry();
const ENTRY_1413: Option<DirectPrimitive> = SUBR_DEFINITIONS[1413].entry();
const ENTRY_1414: Option<DirectPrimitive> = SUBR_DEFINITIONS[1414].entry();
const ENTRY_1415: Option<DirectPrimitive> = SUBR_DEFINITIONS[1415].entry();
const ENTRY_1416: Option<DirectPrimitive> = SUBR_DEFINITIONS[1416].entry();
const ENTRY_1417: Option<DirectPrimitive> = SUBR_DEFINITIONS[1417].entry();
const ENTRY_1418: Option<DirectPrimitive> = SUBR_DEFINITIONS[1418].entry();
const ENTRY_1419: Option<DirectPrimitive> = SUBR_DEFINITIONS[1419].entry();
const ENTRY_1420: Option<DirectPrimitive> = SUBR_DEFINITIONS[1420].entry();
const ENTRY_1421: Option<DirectPrimitive> = SUBR_DEFINITIONS[1421].entry();
const ENTRY_1422: Option<DirectPrimitive> = SUBR_DEFINITIONS[1422].entry();
const ENTRY_1423: Option<DirectPrimitive> = SUBR_DEFINITIONS[1423].entry();
const ENTRY_1424: Option<DirectPrimitive> = SUBR_DEFINITIONS[1424].entry();
const ENTRY_1425: Option<DirectPrimitive> = SUBR_DEFINITIONS[1425].entry();
const ENTRY_1426: Option<DirectPrimitive> = SUBR_DEFINITIONS[1426].entry();
const ENTRY_1427: Option<DirectPrimitive> = SUBR_DEFINITIONS[1427].entry();
const ENTRY_1428: Option<DirectPrimitive> = SUBR_DEFINITIONS[1428].entry();
const ENTRY_1429: Option<DirectPrimitive> = SUBR_DEFINITIONS[1429].entry();
const ENTRY_1430: Option<DirectPrimitive> = SUBR_DEFINITIONS[1430].entry();
const ENTRY_1431: Option<DirectPrimitive> = SUBR_DEFINITIONS[1431].entry();
const ENTRY_1432: Option<DirectPrimitive> = SUBR_DEFINITIONS[1432].entry();
const ENTRY_1433: Option<DirectPrimitive> = SUBR_DEFINITIONS[1433].entry();
const ENTRY_1434: Option<DirectPrimitive> = SUBR_DEFINITIONS[1434].entry();
const ENTRY_1435: Option<DirectPrimitive> = SUBR_DEFINITIONS[1435].entry();
const ENTRY_1436: Option<DirectPrimitive> = SUBR_DEFINITIONS[1436].entry();
const ENTRY_1437: Option<DirectPrimitive> = SUBR_DEFINITIONS[1437].entry();
const ENTRY_1438: Option<DirectPrimitive> = SUBR_DEFINITIONS[1438].entry();
const ENTRY_1439: Option<DirectPrimitive> = SUBR_DEFINITIONS[1439].entry();
const ENTRY_1440: Option<DirectPrimitive> = SUBR_DEFINITIONS[1440].entry();
const ENTRY_1441: Option<DirectPrimitive> = SUBR_DEFINITIONS[1441].entry();
const ENTRY_1442: Option<DirectPrimitive> = SUBR_DEFINITIONS[1442].entry();
const ENTRY_1443: Option<DirectPrimitive> = SUBR_DEFINITIONS[1443].entry();
const ENTRY_1444: Option<DirectPrimitive> = SUBR_DEFINITIONS[1444].entry();
const ENTRY_1445: Option<DirectPrimitive> = SUBR_DEFINITIONS[1445].entry();
const ENTRY_1446: Option<DirectPrimitive> = SUBR_DEFINITIONS[1446].entry();
const ENTRY_1447: Option<DirectPrimitive> = SUBR_DEFINITIONS[1447].entry();
const ENTRY_1448: Option<DirectPrimitive> = SUBR_DEFINITIONS[1448].entry();
const ENTRY_1449: Option<DirectPrimitive> = SUBR_DEFINITIONS[1449].entry();
const ENTRY_1450: Option<DirectPrimitive> = SUBR_DEFINITIONS[1450].entry();
const ENTRY_1451: Option<DirectPrimitive> = SUBR_DEFINITIONS[1451].entry();
const ENTRY_1452: Option<DirectPrimitive> = SUBR_DEFINITIONS[1452].entry();
const ENTRY_1453: Option<DirectPrimitive> = SUBR_DEFINITIONS[1453].entry();
const ENTRY_1454: Option<DirectPrimitive> = SUBR_DEFINITIONS[1454].entry();

pub(crate) static NATIVE_SUBRS: [NativeSubr; 1455] = [
    NativeSubr::new(SUBR_DEFINITIONS[0], ENTRY_0000),
    NativeSubr::new(SUBR_DEFINITIONS[1], ENTRY_0001),
    NativeSubr::new(SUBR_DEFINITIONS[2], ENTRY_0002),
    NativeSubr::new(SUBR_DEFINITIONS[3], ENTRY_0003),
    NativeSubr::new(SUBR_DEFINITIONS[4], ENTRY_0004),
    NativeSubr::new(SUBR_DEFINITIONS[5], ENTRY_0005),
    NativeSubr::new(SUBR_DEFINITIONS[6], ENTRY_0006),
    NativeSubr::new(SUBR_DEFINITIONS[7], ENTRY_0007),
    NativeSubr::new(SUBR_DEFINITIONS[8], ENTRY_0008),
    NativeSubr::new(SUBR_DEFINITIONS[9], ENTRY_0009),
    NativeSubr::new(SUBR_DEFINITIONS[10], ENTRY_0010),
    NativeSubr::new(SUBR_DEFINITIONS[11], ENTRY_0011),
    NativeSubr::new(SUBR_DEFINITIONS[12], ENTRY_0012),
    NativeSubr::new(SUBR_DEFINITIONS[13], ENTRY_0013),
    NativeSubr::new(SUBR_DEFINITIONS[14], ENTRY_0014),
    NativeSubr::new(SUBR_DEFINITIONS[15], ENTRY_0015),
    NativeSubr::new(SUBR_DEFINITIONS[16], ENTRY_0016),
    NativeSubr::new(SUBR_DEFINITIONS[17], ENTRY_0017),
    NativeSubr::new(SUBR_DEFINITIONS[18], ENTRY_0018),
    NativeSubr::new(SUBR_DEFINITIONS[19], ENTRY_0019),
    NativeSubr::new(SUBR_DEFINITIONS[20], ENTRY_0020),
    NativeSubr::new(SUBR_DEFINITIONS[21], ENTRY_0021),
    NativeSubr::new(SUBR_DEFINITIONS[22], ENTRY_0022),
    NativeSubr::new(SUBR_DEFINITIONS[23], ENTRY_0023),
    NativeSubr::new(SUBR_DEFINITIONS[24], ENTRY_0024),
    NativeSubr::new(SUBR_DEFINITIONS[25], ENTRY_0025),
    NativeSubr::new(SUBR_DEFINITIONS[26], ENTRY_0026),
    NativeSubr::new(SUBR_DEFINITIONS[27], ENTRY_0027),
    NativeSubr::new(SUBR_DEFINITIONS[28], ENTRY_0028),
    NativeSubr::new(SUBR_DEFINITIONS[29], ENTRY_0029),
    NativeSubr::new(SUBR_DEFINITIONS[30], ENTRY_0030),
    NativeSubr::new(SUBR_DEFINITIONS[31], ENTRY_0031),
    NativeSubr::new(SUBR_DEFINITIONS[32], ENTRY_0032),
    NativeSubr::new(SUBR_DEFINITIONS[33], ENTRY_0033),
    NativeSubr::new(SUBR_DEFINITIONS[34], ENTRY_0034),
    NativeSubr::new(SUBR_DEFINITIONS[35], ENTRY_0035),
    NativeSubr::new(SUBR_DEFINITIONS[36], ENTRY_0036),
    NativeSubr::new(SUBR_DEFINITIONS[37], ENTRY_0037),
    NativeSubr::new(SUBR_DEFINITIONS[38], ENTRY_0038),
    NativeSubr::new(SUBR_DEFINITIONS[39], ENTRY_0039),
    NativeSubr::new(SUBR_DEFINITIONS[40], ENTRY_0040),
    NativeSubr::new(SUBR_DEFINITIONS[41], ENTRY_0041),
    NativeSubr::new(SUBR_DEFINITIONS[42], ENTRY_0042),
    NativeSubr::new(SUBR_DEFINITIONS[43], ENTRY_0043),
    NativeSubr::new(SUBR_DEFINITIONS[44], ENTRY_0044),
    NativeSubr::new(SUBR_DEFINITIONS[45], ENTRY_0045),
    NativeSubr::new(SUBR_DEFINITIONS[46], ENTRY_0046),
    NativeSubr::new(SUBR_DEFINITIONS[47], ENTRY_0047),
    NativeSubr::new(SUBR_DEFINITIONS[48], ENTRY_0048),
    NativeSubr::new(SUBR_DEFINITIONS[49], ENTRY_0049),
    NativeSubr::new(SUBR_DEFINITIONS[50], ENTRY_0050),
    NativeSubr::new(SUBR_DEFINITIONS[51], ENTRY_0051),
    NativeSubr::new(SUBR_DEFINITIONS[52], ENTRY_0052),
    NativeSubr::new(SUBR_DEFINITIONS[53], ENTRY_0053),
    NativeSubr::new(SUBR_DEFINITIONS[54], ENTRY_0054),
    NativeSubr::new(SUBR_DEFINITIONS[55], ENTRY_0055),
    NativeSubr::new(SUBR_DEFINITIONS[56], ENTRY_0056),
    NativeSubr::new(SUBR_DEFINITIONS[57], ENTRY_0057),
    NativeSubr::new(SUBR_DEFINITIONS[58], ENTRY_0058),
    NativeSubr::new(SUBR_DEFINITIONS[59], ENTRY_0059),
    NativeSubr::new(SUBR_DEFINITIONS[60], ENTRY_0060),
    NativeSubr::new(SUBR_DEFINITIONS[61], ENTRY_0061),
    NativeSubr::new(SUBR_DEFINITIONS[62], ENTRY_0062),
    NativeSubr::new(SUBR_DEFINITIONS[63], ENTRY_0063),
    NativeSubr::new(SUBR_DEFINITIONS[64], ENTRY_0064),
    NativeSubr::new(SUBR_DEFINITIONS[65], ENTRY_0065),
    NativeSubr::new(SUBR_DEFINITIONS[66], ENTRY_0066),
    NativeSubr::new(SUBR_DEFINITIONS[67], ENTRY_0067),
    NativeSubr::new(SUBR_DEFINITIONS[68], ENTRY_0068),
    NativeSubr::new(SUBR_DEFINITIONS[69], ENTRY_0069),
    NativeSubr::new(SUBR_DEFINITIONS[70], ENTRY_0070),
    NativeSubr::new(SUBR_DEFINITIONS[71], ENTRY_0071),
    NativeSubr::new(SUBR_DEFINITIONS[72], ENTRY_0072),
    NativeSubr::new(SUBR_DEFINITIONS[73], ENTRY_0073),
    NativeSubr::new(SUBR_DEFINITIONS[74], ENTRY_0074),
    NativeSubr::new(SUBR_DEFINITIONS[75], ENTRY_0075),
    NativeSubr::new(SUBR_DEFINITIONS[76], ENTRY_0076),
    NativeSubr::new(SUBR_DEFINITIONS[77], ENTRY_0077),
    NativeSubr::new(SUBR_DEFINITIONS[78], ENTRY_0078),
    NativeSubr::new(SUBR_DEFINITIONS[79], ENTRY_0079),
    NativeSubr::new(SUBR_DEFINITIONS[80], ENTRY_0080),
    NativeSubr::new(SUBR_DEFINITIONS[81], ENTRY_0081),
    NativeSubr::new(SUBR_DEFINITIONS[82], ENTRY_0082),
    NativeSubr::new(SUBR_DEFINITIONS[83], ENTRY_0083),
    NativeSubr::new(SUBR_DEFINITIONS[84], ENTRY_0084),
    NativeSubr::new(SUBR_DEFINITIONS[85], ENTRY_0085),
    NativeSubr::new(SUBR_DEFINITIONS[86], ENTRY_0086),
    NativeSubr::new(SUBR_DEFINITIONS[87], ENTRY_0087),
    NativeSubr::new(SUBR_DEFINITIONS[88], ENTRY_0088),
    NativeSubr::new(SUBR_DEFINITIONS[89], ENTRY_0089),
    NativeSubr::new(SUBR_DEFINITIONS[90], ENTRY_0090),
    NativeSubr::new(SUBR_DEFINITIONS[91], ENTRY_0091),
    NativeSubr::new(SUBR_DEFINITIONS[92], ENTRY_0092),
    NativeSubr::new(SUBR_DEFINITIONS[93], ENTRY_0093),
    NativeSubr::new(SUBR_DEFINITIONS[94], ENTRY_0094),
    NativeSubr::new(SUBR_DEFINITIONS[95], ENTRY_0095),
    NativeSubr::new(SUBR_DEFINITIONS[96], ENTRY_0096),
    NativeSubr::new(SUBR_DEFINITIONS[97], ENTRY_0097),
    NativeSubr::new(SUBR_DEFINITIONS[98], ENTRY_0098),
    NativeSubr::new(SUBR_DEFINITIONS[99], ENTRY_0099),
    NativeSubr::new(SUBR_DEFINITIONS[100], ENTRY_0100),
    NativeSubr::new(SUBR_DEFINITIONS[101], ENTRY_0101),
    NativeSubr::new(SUBR_DEFINITIONS[102], ENTRY_0102),
    NativeSubr::new(SUBR_DEFINITIONS[103], ENTRY_0103),
    NativeSubr::new(SUBR_DEFINITIONS[104], ENTRY_0104),
    NativeSubr::new(SUBR_DEFINITIONS[105], ENTRY_0105),
    NativeSubr::new(SUBR_DEFINITIONS[106], ENTRY_0106),
    NativeSubr::new(SUBR_DEFINITIONS[107], ENTRY_0107),
    NativeSubr::new(SUBR_DEFINITIONS[108], ENTRY_0108),
    NativeSubr::new(SUBR_DEFINITIONS[109], ENTRY_0109),
    NativeSubr::new(SUBR_DEFINITIONS[110], ENTRY_0110),
    NativeSubr::new(SUBR_DEFINITIONS[111], ENTRY_0111),
    NativeSubr::new(SUBR_DEFINITIONS[112], ENTRY_0112),
    NativeSubr::new(SUBR_DEFINITIONS[113], ENTRY_0113),
    NativeSubr::new(SUBR_DEFINITIONS[114], ENTRY_0114),
    NativeSubr::new(SUBR_DEFINITIONS[115], ENTRY_0115),
    NativeSubr::new(SUBR_DEFINITIONS[116], ENTRY_0116),
    NativeSubr::new(SUBR_DEFINITIONS[117], ENTRY_0117),
    NativeSubr::new(SUBR_DEFINITIONS[118], ENTRY_0118),
    NativeSubr::new(SUBR_DEFINITIONS[119], ENTRY_0119),
    NativeSubr::new(SUBR_DEFINITIONS[120], ENTRY_0120),
    NativeSubr::new(SUBR_DEFINITIONS[121], ENTRY_0121),
    NativeSubr::new(SUBR_DEFINITIONS[122], ENTRY_0122),
    NativeSubr::new(SUBR_DEFINITIONS[123], ENTRY_0123),
    NativeSubr::new(SUBR_DEFINITIONS[124], ENTRY_0124),
    NativeSubr::new(SUBR_DEFINITIONS[125], ENTRY_0125),
    NativeSubr::new(SUBR_DEFINITIONS[126], ENTRY_0126),
    NativeSubr::new(SUBR_DEFINITIONS[127], ENTRY_0127),
    NativeSubr::new(SUBR_DEFINITIONS[128], ENTRY_0128),
    NativeSubr::new(SUBR_DEFINITIONS[129], ENTRY_0129),
    NativeSubr::new(SUBR_DEFINITIONS[130], ENTRY_0130),
    NativeSubr::new(SUBR_DEFINITIONS[131], ENTRY_0131),
    NativeSubr::new(SUBR_DEFINITIONS[132], ENTRY_0132),
    NativeSubr::new(SUBR_DEFINITIONS[133], ENTRY_0133),
    NativeSubr::new(SUBR_DEFINITIONS[134], ENTRY_0134),
    NativeSubr::new(SUBR_DEFINITIONS[135], ENTRY_0135),
    NativeSubr::new(SUBR_DEFINITIONS[136], ENTRY_0136),
    NativeSubr::new(SUBR_DEFINITIONS[137], ENTRY_0137),
    NativeSubr::new(SUBR_DEFINITIONS[138], ENTRY_0138),
    NativeSubr::new(SUBR_DEFINITIONS[139], ENTRY_0139),
    NativeSubr::new(SUBR_DEFINITIONS[140], ENTRY_0140),
    NativeSubr::new(SUBR_DEFINITIONS[141], ENTRY_0141),
    NativeSubr::new(SUBR_DEFINITIONS[142], ENTRY_0142),
    NativeSubr::new(SUBR_DEFINITIONS[143], ENTRY_0143),
    NativeSubr::new(SUBR_DEFINITIONS[144], ENTRY_0144),
    NativeSubr::new(SUBR_DEFINITIONS[145], ENTRY_0145),
    NativeSubr::new(SUBR_DEFINITIONS[146], ENTRY_0146),
    NativeSubr::new(SUBR_DEFINITIONS[147], ENTRY_0147),
    NativeSubr::new(SUBR_DEFINITIONS[148], ENTRY_0148),
    NativeSubr::new(SUBR_DEFINITIONS[149], ENTRY_0149),
    NativeSubr::new(SUBR_DEFINITIONS[150], ENTRY_0150),
    NativeSubr::new(SUBR_DEFINITIONS[151], ENTRY_0151),
    NativeSubr::new(SUBR_DEFINITIONS[152], ENTRY_0152),
    NativeSubr::new(SUBR_DEFINITIONS[153], ENTRY_0153),
    NativeSubr::new(SUBR_DEFINITIONS[154], ENTRY_0154),
    NativeSubr::new(SUBR_DEFINITIONS[155], ENTRY_0155),
    NativeSubr::new(SUBR_DEFINITIONS[156], ENTRY_0156),
    NativeSubr::new(SUBR_DEFINITIONS[157], ENTRY_0157),
    NativeSubr::new(SUBR_DEFINITIONS[158], ENTRY_0158),
    NativeSubr::new(SUBR_DEFINITIONS[159], ENTRY_0159),
    NativeSubr::new(SUBR_DEFINITIONS[160], ENTRY_0160),
    NativeSubr::new(SUBR_DEFINITIONS[161], ENTRY_0161),
    NativeSubr::new(SUBR_DEFINITIONS[162], ENTRY_0162),
    NativeSubr::new(SUBR_DEFINITIONS[163], ENTRY_0163),
    NativeSubr::new(SUBR_DEFINITIONS[164], ENTRY_0164),
    NativeSubr::new(SUBR_DEFINITIONS[165], ENTRY_0165),
    NativeSubr::new(SUBR_DEFINITIONS[166], ENTRY_0166),
    NativeSubr::new(SUBR_DEFINITIONS[167], ENTRY_0167),
    NativeSubr::new(SUBR_DEFINITIONS[168], ENTRY_0168),
    NativeSubr::new(SUBR_DEFINITIONS[169], ENTRY_0169),
    NativeSubr::new(SUBR_DEFINITIONS[170], ENTRY_0170),
    NativeSubr::new(SUBR_DEFINITIONS[171], ENTRY_0171),
    NativeSubr::new(SUBR_DEFINITIONS[172], ENTRY_0172),
    NativeSubr::new(SUBR_DEFINITIONS[173], ENTRY_0173),
    NativeSubr::new(SUBR_DEFINITIONS[174], ENTRY_0174),
    NativeSubr::new(SUBR_DEFINITIONS[175], ENTRY_0175),
    NativeSubr::new(SUBR_DEFINITIONS[176], ENTRY_0176),
    NativeSubr::new(SUBR_DEFINITIONS[177], ENTRY_0177),
    NativeSubr::new(SUBR_DEFINITIONS[178], ENTRY_0178),
    NativeSubr::new(SUBR_DEFINITIONS[179], ENTRY_0179),
    NativeSubr::new(SUBR_DEFINITIONS[180], ENTRY_0180),
    NativeSubr::new(SUBR_DEFINITIONS[181], ENTRY_0181),
    NativeSubr::new(SUBR_DEFINITIONS[182], ENTRY_0182),
    NativeSubr::new(SUBR_DEFINITIONS[183], ENTRY_0183),
    NativeSubr::new(SUBR_DEFINITIONS[184], ENTRY_0184),
    NativeSubr::new(SUBR_DEFINITIONS[185], ENTRY_0185),
    NativeSubr::new(SUBR_DEFINITIONS[186], ENTRY_0186),
    NativeSubr::new(SUBR_DEFINITIONS[187], ENTRY_0187),
    NativeSubr::new(SUBR_DEFINITIONS[188], ENTRY_0188),
    NativeSubr::new(SUBR_DEFINITIONS[189], ENTRY_0189),
    NativeSubr::new(SUBR_DEFINITIONS[190], ENTRY_0190),
    NativeSubr::new(SUBR_DEFINITIONS[191], ENTRY_0191),
    NativeSubr::new(SUBR_DEFINITIONS[192], ENTRY_0192),
    NativeSubr::new(SUBR_DEFINITIONS[193], ENTRY_0193),
    NativeSubr::new(SUBR_DEFINITIONS[194], ENTRY_0194),
    NativeSubr::new(SUBR_DEFINITIONS[195], ENTRY_0195),
    NativeSubr::new(SUBR_DEFINITIONS[196], ENTRY_0196),
    NativeSubr::new(SUBR_DEFINITIONS[197], ENTRY_0197),
    NativeSubr::new(SUBR_DEFINITIONS[198], ENTRY_0198),
    NativeSubr::new(SUBR_DEFINITIONS[199], ENTRY_0199),
    NativeSubr::new(SUBR_DEFINITIONS[200], ENTRY_0200),
    NativeSubr::new(SUBR_DEFINITIONS[201], ENTRY_0201),
    NativeSubr::new(SUBR_DEFINITIONS[202], ENTRY_0202),
    NativeSubr::new(SUBR_DEFINITIONS[203], ENTRY_0203),
    NativeSubr::new(SUBR_DEFINITIONS[204], ENTRY_0204),
    NativeSubr::new(SUBR_DEFINITIONS[205], ENTRY_0205),
    NativeSubr::new(SUBR_DEFINITIONS[206], ENTRY_0206),
    NativeSubr::new(SUBR_DEFINITIONS[207], ENTRY_0207),
    NativeSubr::new(SUBR_DEFINITIONS[208], ENTRY_0208),
    NativeSubr::new(SUBR_DEFINITIONS[209], ENTRY_0209),
    NativeSubr::new(SUBR_DEFINITIONS[210], ENTRY_0210),
    NativeSubr::new(SUBR_DEFINITIONS[211], ENTRY_0211),
    NativeSubr::new(SUBR_DEFINITIONS[212], ENTRY_0212),
    NativeSubr::new(SUBR_DEFINITIONS[213], ENTRY_0213),
    NativeSubr::new(SUBR_DEFINITIONS[214], ENTRY_0214),
    NativeSubr::new(SUBR_DEFINITIONS[215], ENTRY_0215),
    NativeSubr::new(SUBR_DEFINITIONS[216], ENTRY_0216),
    NativeSubr::new(SUBR_DEFINITIONS[217], ENTRY_0217),
    NativeSubr::new(SUBR_DEFINITIONS[218], ENTRY_0218),
    NativeSubr::new(SUBR_DEFINITIONS[219], ENTRY_0219),
    NativeSubr::new(SUBR_DEFINITIONS[220], ENTRY_0220),
    NativeSubr::new(SUBR_DEFINITIONS[221], ENTRY_0221),
    NativeSubr::new(SUBR_DEFINITIONS[222], ENTRY_0222),
    NativeSubr::new(SUBR_DEFINITIONS[223], ENTRY_0223),
    NativeSubr::new(SUBR_DEFINITIONS[224], ENTRY_0224),
    NativeSubr::new(SUBR_DEFINITIONS[225], ENTRY_0225),
    NativeSubr::new(SUBR_DEFINITIONS[226], ENTRY_0226),
    NativeSubr::new(SUBR_DEFINITIONS[227], ENTRY_0227),
    NativeSubr::new(SUBR_DEFINITIONS[228], ENTRY_0228),
    NativeSubr::new(SUBR_DEFINITIONS[229], ENTRY_0229),
    NativeSubr::new(SUBR_DEFINITIONS[230], ENTRY_0230),
    NativeSubr::new(SUBR_DEFINITIONS[231], ENTRY_0231),
    NativeSubr::new(SUBR_DEFINITIONS[232], ENTRY_0232),
    NativeSubr::new(SUBR_DEFINITIONS[233], ENTRY_0233),
    NativeSubr::new(SUBR_DEFINITIONS[234], ENTRY_0234),
    NativeSubr::new(SUBR_DEFINITIONS[235], ENTRY_0235),
    NativeSubr::new(SUBR_DEFINITIONS[236], ENTRY_0236),
    NativeSubr::new(SUBR_DEFINITIONS[237], ENTRY_0237),
    NativeSubr::new(SUBR_DEFINITIONS[238], ENTRY_0238),
    NativeSubr::new(SUBR_DEFINITIONS[239], ENTRY_0239),
    NativeSubr::new(SUBR_DEFINITIONS[240], ENTRY_0240),
    NativeSubr::new(SUBR_DEFINITIONS[241], ENTRY_0241),
    NativeSubr::new(SUBR_DEFINITIONS[242], ENTRY_0242),
    NativeSubr::new(SUBR_DEFINITIONS[243], ENTRY_0243),
    NativeSubr::new(SUBR_DEFINITIONS[244], ENTRY_0244),
    NativeSubr::new(SUBR_DEFINITIONS[245], ENTRY_0245),
    NativeSubr::new(SUBR_DEFINITIONS[246], ENTRY_0246),
    NativeSubr::new(SUBR_DEFINITIONS[247], ENTRY_0247),
    NativeSubr::new(SUBR_DEFINITIONS[248], ENTRY_0248),
    NativeSubr::new(SUBR_DEFINITIONS[249], ENTRY_0249),
    NativeSubr::new(SUBR_DEFINITIONS[250], ENTRY_0250),
    NativeSubr::new(SUBR_DEFINITIONS[251], ENTRY_0251),
    NativeSubr::new(SUBR_DEFINITIONS[252], ENTRY_0252),
    NativeSubr::new(SUBR_DEFINITIONS[253], ENTRY_0253),
    NativeSubr::new(SUBR_DEFINITIONS[254], ENTRY_0254),
    NativeSubr::new(SUBR_DEFINITIONS[255], ENTRY_0255),
    NativeSubr::new(SUBR_DEFINITIONS[256], ENTRY_0256),
    NativeSubr::new(SUBR_DEFINITIONS[257], ENTRY_0257),
    NativeSubr::new(SUBR_DEFINITIONS[258], ENTRY_0258),
    NativeSubr::new(SUBR_DEFINITIONS[259], ENTRY_0259),
    NativeSubr::new(SUBR_DEFINITIONS[260], ENTRY_0260),
    NativeSubr::new(SUBR_DEFINITIONS[261], ENTRY_0261),
    NativeSubr::new(SUBR_DEFINITIONS[262], ENTRY_0262),
    NativeSubr::new(SUBR_DEFINITIONS[263], ENTRY_0263),
    NativeSubr::new(SUBR_DEFINITIONS[264], ENTRY_0264),
    NativeSubr::new(SUBR_DEFINITIONS[265], ENTRY_0265),
    NativeSubr::new(SUBR_DEFINITIONS[266], ENTRY_0266),
    NativeSubr::new(SUBR_DEFINITIONS[267], ENTRY_0267),
    NativeSubr::new(SUBR_DEFINITIONS[268], ENTRY_0268),
    NativeSubr::new(SUBR_DEFINITIONS[269], ENTRY_0269),
    NativeSubr::new(SUBR_DEFINITIONS[270], ENTRY_0270),
    NativeSubr::new(SUBR_DEFINITIONS[271], ENTRY_0271),
    NativeSubr::new(SUBR_DEFINITIONS[272], ENTRY_0272),
    NativeSubr::new(SUBR_DEFINITIONS[273], ENTRY_0273),
    NativeSubr::new(SUBR_DEFINITIONS[274], ENTRY_0274),
    NativeSubr::new(SUBR_DEFINITIONS[275], ENTRY_0275),
    NativeSubr::new(SUBR_DEFINITIONS[276], ENTRY_0276),
    NativeSubr::new(SUBR_DEFINITIONS[277], ENTRY_0277),
    NativeSubr::new(SUBR_DEFINITIONS[278], ENTRY_0278),
    NativeSubr::new(SUBR_DEFINITIONS[279], ENTRY_0279),
    NativeSubr::new(SUBR_DEFINITIONS[280], ENTRY_0280),
    NativeSubr::new(SUBR_DEFINITIONS[281], ENTRY_0281),
    NativeSubr::new(SUBR_DEFINITIONS[282], ENTRY_0282),
    NativeSubr::new(SUBR_DEFINITIONS[283], ENTRY_0283),
    NativeSubr::new(SUBR_DEFINITIONS[284], ENTRY_0284),
    NativeSubr::new(SUBR_DEFINITIONS[285], ENTRY_0285),
    NativeSubr::new(SUBR_DEFINITIONS[286], ENTRY_0286),
    NativeSubr::new(SUBR_DEFINITIONS[287], ENTRY_0287),
    NativeSubr::new(SUBR_DEFINITIONS[288], ENTRY_0288),
    NativeSubr::new(SUBR_DEFINITIONS[289], ENTRY_0289),
    NativeSubr::new(SUBR_DEFINITIONS[290], ENTRY_0290),
    NativeSubr::new(SUBR_DEFINITIONS[291], ENTRY_0291),
    NativeSubr::new(SUBR_DEFINITIONS[292], ENTRY_0292),
    NativeSubr::new(SUBR_DEFINITIONS[293], ENTRY_0293),
    NativeSubr::new(SUBR_DEFINITIONS[294], ENTRY_0294),
    NativeSubr::new(SUBR_DEFINITIONS[295], ENTRY_0295),
    NativeSubr::new(SUBR_DEFINITIONS[296], ENTRY_0296),
    NativeSubr::new(SUBR_DEFINITIONS[297], ENTRY_0297),
    NativeSubr::new(SUBR_DEFINITIONS[298], ENTRY_0298),
    NativeSubr::new(SUBR_DEFINITIONS[299], ENTRY_0299),
    NativeSubr::new(SUBR_DEFINITIONS[300], ENTRY_0300),
    NativeSubr::new(SUBR_DEFINITIONS[301], ENTRY_0301),
    NativeSubr::new(SUBR_DEFINITIONS[302], ENTRY_0302),
    NativeSubr::new(SUBR_DEFINITIONS[303], ENTRY_0303),
    NativeSubr::new(SUBR_DEFINITIONS[304], ENTRY_0304),
    NativeSubr::new(SUBR_DEFINITIONS[305], ENTRY_0305),
    NativeSubr::new(SUBR_DEFINITIONS[306], ENTRY_0306),
    NativeSubr::new(SUBR_DEFINITIONS[307], ENTRY_0307),
    NativeSubr::new(SUBR_DEFINITIONS[308], ENTRY_0308),
    NativeSubr::new(SUBR_DEFINITIONS[309], ENTRY_0309),
    NativeSubr::new(SUBR_DEFINITIONS[310], ENTRY_0310),
    NativeSubr::new(SUBR_DEFINITIONS[311], ENTRY_0311),
    NativeSubr::new(SUBR_DEFINITIONS[312], ENTRY_0312),
    NativeSubr::new(SUBR_DEFINITIONS[313], ENTRY_0313),
    NativeSubr::new(SUBR_DEFINITIONS[314], ENTRY_0314),
    NativeSubr::new(SUBR_DEFINITIONS[315], ENTRY_0315),
    NativeSubr::new(SUBR_DEFINITIONS[316], ENTRY_0316),
    NativeSubr::new(SUBR_DEFINITIONS[317], ENTRY_0317),
    NativeSubr::new(SUBR_DEFINITIONS[318], ENTRY_0318),
    NativeSubr::new(SUBR_DEFINITIONS[319], ENTRY_0319),
    NativeSubr::new(SUBR_DEFINITIONS[320], ENTRY_0320),
    NativeSubr::new(SUBR_DEFINITIONS[321], ENTRY_0321),
    NativeSubr::new(SUBR_DEFINITIONS[322], ENTRY_0322),
    NativeSubr::new(SUBR_DEFINITIONS[323], ENTRY_0323),
    NativeSubr::new(SUBR_DEFINITIONS[324], ENTRY_0324),
    NativeSubr::new(SUBR_DEFINITIONS[325], ENTRY_0325),
    NativeSubr::new(SUBR_DEFINITIONS[326], ENTRY_0326),
    NativeSubr::new(SUBR_DEFINITIONS[327], ENTRY_0327),
    NativeSubr::new(SUBR_DEFINITIONS[328], ENTRY_0328),
    NativeSubr::new(SUBR_DEFINITIONS[329], ENTRY_0329),
    NativeSubr::new(SUBR_DEFINITIONS[330], ENTRY_0330),
    NativeSubr::new(SUBR_DEFINITIONS[331], ENTRY_0331),
    NativeSubr::new(SUBR_DEFINITIONS[332], ENTRY_0332),
    NativeSubr::new(SUBR_DEFINITIONS[333], ENTRY_0333),
    NativeSubr::new(SUBR_DEFINITIONS[334], ENTRY_0334),
    NativeSubr::new(SUBR_DEFINITIONS[335], ENTRY_0335),
    NativeSubr::new(SUBR_DEFINITIONS[336], ENTRY_0336),
    NativeSubr::new(SUBR_DEFINITIONS[337], ENTRY_0337),
    NativeSubr::new(SUBR_DEFINITIONS[338], ENTRY_0338),
    NativeSubr::new(SUBR_DEFINITIONS[339], ENTRY_0339),
    NativeSubr::new(SUBR_DEFINITIONS[340], ENTRY_0340),
    NativeSubr::new(SUBR_DEFINITIONS[341], ENTRY_0341),
    NativeSubr::new(SUBR_DEFINITIONS[342], ENTRY_0342),
    NativeSubr::new(SUBR_DEFINITIONS[343], ENTRY_0343),
    NativeSubr::new(SUBR_DEFINITIONS[344], ENTRY_0344),
    NativeSubr::new(SUBR_DEFINITIONS[345], ENTRY_0345),
    NativeSubr::new(SUBR_DEFINITIONS[346], ENTRY_0346),
    NativeSubr::new(SUBR_DEFINITIONS[347], ENTRY_0347),
    NativeSubr::new(SUBR_DEFINITIONS[348], ENTRY_0348),
    NativeSubr::new(SUBR_DEFINITIONS[349], ENTRY_0349),
    NativeSubr::new(SUBR_DEFINITIONS[350], ENTRY_0350),
    NativeSubr::new(SUBR_DEFINITIONS[351], ENTRY_0351),
    NativeSubr::new(SUBR_DEFINITIONS[352], ENTRY_0352),
    NativeSubr::new(SUBR_DEFINITIONS[353], ENTRY_0353),
    NativeSubr::new(SUBR_DEFINITIONS[354], ENTRY_0354),
    NativeSubr::new(SUBR_DEFINITIONS[355], ENTRY_0355),
    NativeSubr::new(SUBR_DEFINITIONS[356], ENTRY_0356),
    NativeSubr::new(SUBR_DEFINITIONS[357], ENTRY_0357),
    NativeSubr::new(SUBR_DEFINITIONS[358], ENTRY_0358),
    NativeSubr::new(SUBR_DEFINITIONS[359], ENTRY_0359),
    NativeSubr::new(SUBR_DEFINITIONS[360], ENTRY_0360),
    NativeSubr::new(SUBR_DEFINITIONS[361], ENTRY_0361),
    NativeSubr::new(SUBR_DEFINITIONS[362], ENTRY_0362),
    NativeSubr::new(SUBR_DEFINITIONS[363], ENTRY_0363),
    NativeSubr::new(SUBR_DEFINITIONS[364], ENTRY_0364),
    NativeSubr::new(SUBR_DEFINITIONS[365], ENTRY_0365),
    NativeSubr::new(SUBR_DEFINITIONS[366], ENTRY_0366),
    NativeSubr::new(SUBR_DEFINITIONS[367], ENTRY_0367),
    NativeSubr::new(SUBR_DEFINITIONS[368], ENTRY_0368),
    NativeSubr::new(SUBR_DEFINITIONS[369], ENTRY_0369),
    NativeSubr::new(SUBR_DEFINITIONS[370], ENTRY_0370),
    NativeSubr::new(SUBR_DEFINITIONS[371], ENTRY_0371),
    NativeSubr::new(SUBR_DEFINITIONS[372], ENTRY_0372),
    NativeSubr::new(SUBR_DEFINITIONS[373], ENTRY_0373),
    NativeSubr::new(SUBR_DEFINITIONS[374], ENTRY_0374),
    NativeSubr::new(SUBR_DEFINITIONS[375], ENTRY_0375),
    NativeSubr::new(SUBR_DEFINITIONS[376], ENTRY_0376),
    NativeSubr::new(SUBR_DEFINITIONS[377], ENTRY_0377),
    NativeSubr::new(SUBR_DEFINITIONS[378], ENTRY_0378),
    NativeSubr::new(SUBR_DEFINITIONS[379], ENTRY_0379),
    NativeSubr::new(SUBR_DEFINITIONS[380], ENTRY_0380),
    NativeSubr::new(SUBR_DEFINITIONS[381], ENTRY_0381),
    NativeSubr::new(SUBR_DEFINITIONS[382], ENTRY_0382),
    NativeSubr::new(SUBR_DEFINITIONS[383], ENTRY_0383),
    NativeSubr::new(SUBR_DEFINITIONS[384], ENTRY_0384),
    NativeSubr::new(SUBR_DEFINITIONS[385], ENTRY_0385),
    NativeSubr::new(SUBR_DEFINITIONS[386], ENTRY_0386),
    NativeSubr::new(SUBR_DEFINITIONS[387], ENTRY_0387),
    NativeSubr::new(SUBR_DEFINITIONS[388], ENTRY_0388),
    NativeSubr::new(SUBR_DEFINITIONS[389], ENTRY_0389),
    NativeSubr::new(SUBR_DEFINITIONS[390], ENTRY_0390),
    NativeSubr::new(SUBR_DEFINITIONS[391], ENTRY_0391),
    NativeSubr::new(SUBR_DEFINITIONS[392], ENTRY_0392),
    NativeSubr::new(SUBR_DEFINITIONS[393], ENTRY_0393),
    NativeSubr::new(SUBR_DEFINITIONS[394], ENTRY_0394),
    NativeSubr::new(SUBR_DEFINITIONS[395], ENTRY_0395),
    NativeSubr::new(SUBR_DEFINITIONS[396], ENTRY_0396),
    NativeSubr::new(SUBR_DEFINITIONS[397], ENTRY_0397),
    NativeSubr::new(SUBR_DEFINITIONS[398], ENTRY_0398),
    NativeSubr::new(SUBR_DEFINITIONS[399], ENTRY_0399),
    NativeSubr::new(SUBR_DEFINITIONS[400], ENTRY_0400),
    NativeSubr::new(SUBR_DEFINITIONS[401], ENTRY_0401),
    NativeSubr::new(SUBR_DEFINITIONS[402], ENTRY_0402),
    NativeSubr::new(SUBR_DEFINITIONS[403], ENTRY_0403),
    NativeSubr::new(SUBR_DEFINITIONS[404], ENTRY_0404),
    NativeSubr::new(SUBR_DEFINITIONS[405], ENTRY_0405),
    NativeSubr::new(SUBR_DEFINITIONS[406], ENTRY_0406),
    NativeSubr::new(SUBR_DEFINITIONS[407], ENTRY_0407),
    NativeSubr::new(SUBR_DEFINITIONS[408], ENTRY_0408),
    NativeSubr::new(SUBR_DEFINITIONS[409], ENTRY_0409),
    NativeSubr::new(SUBR_DEFINITIONS[410], ENTRY_0410),
    NativeSubr::new(SUBR_DEFINITIONS[411], ENTRY_0411),
    NativeSubr::new(SUBR_DEFINITIONS[412], ENTRY_0412),
    NativeSubr::new(SUBR_DEFINITIONS[413], ENTRY_0413),
    NativeSubr::new(SUBR_DEFINITIONS[414], ENTRY_0414),
    NativeSubr::new(SUBR_DEFINITIONS[415], ENTRY_0415),
    NativeSubr::new(SUBR_DEFINITIONS[416], ENTRY_0416),
    NativeSubr::new(SUBR_DEFINITIONS[417], ENTRY_0417),
    NativeSubr::new(SUBR_DEFINITIONS[418], ENTRY_0418),
    NativeSubr::new(SUBR_DEFINITIONS[419], ENTRY_0419),
    NativeSubr::new(SUBR_DEFINITIONS[420], ENTRY_0420),
    NativeSubr::new(SUBR_DEFINITIONS[421], ENTRY_0421),
    NativeSubr::new(SUBR_DEFINITIONS[422], ENTRY_0422),
    NativeSubr::new(SUBR_DEFINITIONS[423], ENTRY_0423),
    NativeSubr::new(SUBR_DEFINITIONS[424], ENTRY_0424),
    NativeSubr::new(SUBR_DEFINITIONS[425], ENTRY_0425),
    NativeSubr::new(SUBR_DEFINITIONS[426], ENTRY_0426),
    NativeSubr::new(SUBR_DEFINITIONS[427], ENTRY_0427),
    NativeSubr::new(SUBR_DEFINITIONS[428], ENTRY_0428),
    NativeSubr::new(SUBR_DEFINITIONS[429], ENTRY_0429),
    NativeSubr::new(SUBR_DEFINITIONS[430], ENTRY_0430),
    NativeSubr::new(SUBR_DEFINITIONS[431], ENTRY_0431),
    NativeSubr::new(SUBR_DEFINITIONS[432], ENTRY_0432),
    NativeSubr::new(SUBR_DEFINITIONS[433], ENTRY_0433),
    NativeSubr::new(SUBR_DEFINITIONS[434], ENTRY_0434),
    NativeSubr::new(SUBR_DEFINITIONS[435], ENTRY_0435),
    NativeSubr::new(SUBR_DEFINITIONS[436], ENTRY_0436),
    NativeSubr::new(SUBR_DEFINITIONS[437], ENTRY_0437),
    NativeSubr::new(SUBR_DEFINITIONS[438], ENTRY_0438),
    NativeSubr::new(SUBR_DEFINITIONS[439], ENTRY_0439),
    NativeSubr::new(SUBR_DEFINITIONS[440], ENTRY_0440),
    NativeSubr::new(SUBR_DEFINITIONS[441], ENTRY_0441),
    NativeSubr::new(SUBR_DEFINITIONS[442], ENTRY_0442),
    NativeSubr::new(SUBR_DEFINITIONS[443], ENTRY_0443),
    NativeSubr::new(SUBR_DEFINITIONS[444], ENTRY_0444),
    NativeSubr::new(SUBR_DEFINITIONS[445], ENTRY_0445),
    NativeSubr::new(SUBR_DEFINITIONS[446], ENTRY_0446),
    NativeSubr::new(SUBR_DEFINITIONS[447], ENTRY_0447),
    NativeSubr::new(SUBR_DEFINITIONS[448], ENTRY_0448),
    NativeSubr::new(SUBR_DEFINITIONS[449], ENTRY_0449),
    NativeSubr::new(SUBR_DEFINITIONS[450], ENTRY_0450),
    NativeSubr::new(SUBR_DEFINITIONS[451], ENTRY_0451),
    NativeSubr::new(SUBR_DEFINITIONS[452], ENTRY_0452),
    NativeSubr::new(SUBR_DEFINITIONS[453], ENTRY_0453),
    NativeSubr::new(SUBR_DEFINITIONS[454], ENTRY_0454),
    NativeSubr::new(SUBR_DEFINITIONS[455], ENTRY_0455),
    NativeSubr::new(SUBR_DEFINITIONS[456], ENTRY_0456),
    NativeSubr::new(SUBR_DEFINITIONS[457], ENTRY_0457),
    NativeSubr::new(SUBR_DEFINITIONS[458], ENTRY_0458),
    NativeSubr::new(SUBR_DEFINITIONS[459], ENTRY_0459),
    NativeSubr::new(SUBR_DEFINITIONS[460], ENTRY_0460),
    NativeSubr::new(SUBR_DEFINITIONS[461], ENTRY_0461),
    NativeSubr::new(SUBR_DEFINITIONS[462], ENTRY_0462),
    NativeSubr::new(SUBR_DEFINITIONS[463], ENTRY_0463),
    NativeSubr::new(SUBR_DEFINITIONS[464], ENTRY_0464),
    NativeSubr::new(SUBR_DEFINITIONS[465], ENTRY_0465),
    NativeSubr::new(SUBR_DEFINITIONS[466], ENTRY_0466),
    NativeSubr::new(SUBR_DEFINITIONS[467], ENTRY_0467),
    NativeSubr::new(SUBR_DEFINITIONS[468], ENTRY_0468),
    NativeSubr::new(SUBR_DEFINITIONS[469], ENTRY_0469),
    NativeSubr::new(SUBR_DEFINITIONS[470], ENTRY_0470),
    NativeSubr::new(SUBR_DEFINITIONS[471], ENTRY_0471),
    NativeSubr::new(SUBR_DEFINITIONS[472], ENTRY_0472),
    NativeSubr::new(SUBR_DEFINITIONS[473], ENTRY_0473),
    NativeSubr::new(SUBR_DEFINITIONS[474], ENTRY_0474),
    NativeSubr::new(SUBR_DEFINITIONS[475], ENTRY_0475),
    NativeSubr::new(SUBR_DEFINITIONS[476], ENTRY_0476),
    NativeSubr::new(SUBR_DEFINITIONS[477], ENTRY_0477),
    NativeSubr::new(SUBR_DEFINITIONS[478], ENTRY_0478),
    NativeSubr::new(SUBR_DEFINITIONS[479], ENTRY_0479),
    NativeSubr::new(SUBR_DEFINITIONS[480], ENTRY_0480),
    NativeSubr::new(SUBR_DEFINITIONS[481], ENTRY_0481),
    NativeSubr::new(SUBR_DEFINITIONS[482], ENTRY_0482),
    NativeSubr::new(SUBR_DEFINITIONS[483], ENTRY_0483),
    NativeSubr::new(SUBR_DEFINITIONS[484], ENTRY_0484),
    NativeSubr::new(SUBR_DEFINITIONS[485], ENTRY_0485),
    NativeSubr::new(SUBR_DEFINITIONS[486], ENTRY_0486),
    NativeSubr::new(SUBR_DEFINITIONS[487], ENTRY_0487),
    NativeSubr::new(SUBR_DEFINITIONS[488], ENTRY_0488),
    NativeSubr::new(SUBR_DEFINITIONS[489], ENTRY_0489),
    NativeSubr::new(SUBR_DEFINITIONS[490], ENTRY_0490),
    NativeSubr::new(SUBR_DEFINITIONS[491], ENTRY_0491),
    NativeSubr::new(SUBR_DEFINITIONS[492], ENTRY_0492),
    NativeSubr::new(SUBR_DEFINITIONS[493], ENTRY_0493),
    NativeSubr::new(SUBR_DEFINITIONS[494], ENTRY_0494),
    NativeSubr::new(SUBR_DEFINITIONS[495], ENTRY_0495),
    NativeSubr::new(SUBR_DEFINITIONS[496], ENTRY_0496),
    NativeSubr::new(SUBR_DEFINITIONS[497], ENTRY_0497),
    NativeSubr::new(SUBR_DEFINITIONS[498], ENTRY_0498),
    NativeSubr::new(SUBR_DEFINITIONS[499], ENTRY_0499),
    NativeSubr::new(SUBR_DEFINITIONS[500], ENTRY_0500),
    NativeSubr::new(SUBR_DEFINITIONS[501], ENTRY_0501),
    NativeSubr::new(SUBR_DEFINITIONS[502], ENTRY_0502),
    NativeSubr::new(SUBR_DEFINITIONS[503], ENTRY_0503),
    NativeSubr::new(SUBR_DEFINITIONS[504], ENTRY_0504),
    NativeSubr::new(SUBR_DEFINITIONS[505], ENTRY_0505),
    NativeSubr::new(SUBR_DEFINITIONS[506], ENTRY_0506),
    NativeSubr::new(SUBR_DEFINITIONS[507], ENTRY_0507),
    NativeSubr::new(SUBR_DEFINITIONS[508], ENTRY_0508),
    NativeSubr::new(SUBR_DEFINITIONS[509], ENTRY_0509),
    NativeSubr::new(SUBR_DEFINITIONS[510], ENTRY_0510),
    NativeSubr::new(SUBR_DEFINITIONS[511], ENTRY_0511),
    NativeSubr::new(SUBR_DEFINITIONS[512], ENTRY_0512),
    NativeSubr::new(SUBR_DEFINITIONS[513], ENTRY_0513),
    NativeSubr::new(SUBR_DEFINITIONS[514], ENTRY_0514),
    NativeSubr::new(SUBR_DEFINITIONS[515], ENTRY_0515),
    NativeSubr::new(SUBR_DEFINITIONS[516], ENTRY_0516),
    NativeSubr::new(SUBR_DEFINITIONS[517], ENTRY_0517),
    NativeSubr::new(SUBR_DEFINITIONS[518], ENTRY_0518),
    NativeSubr::new(SUBR_DEFINITIONS[519], ENTRY_0519),
    NativeSubr::new(SUBR_DEFINITIONS[520], ENTRY_0520),
    NativeSubr::new(SUBR_DEFINITIONS[521], ENTRY_0521),
    NativeSubr::new(SUBR_DEFINITIONS[522], ENTRY_0522),
    NativeSubr::new(SUBR_DEFINITIONS[523], ENTRY_0523),
    NativeSubr::new(SUBR_DEFINITIONS[524], ENTRY_0524),
    NativeSubr::new(SUBR_DEFINITIONS[525], ENTRY_0525),
    NativeSubr::new(SUBR_DEFINITIONS[526], ENTRY_0526),
    NativeSubr::new(SUBR_DEFINITIONS[527], ENTRY_0527),
    NativeSubr::new(SUBR_DEFINITIONS[528], ENTRY_0528),
    NativeSubr::new(SUBR_DEFINITIONS[529], ENTRY_0529),
    NativeSubr::new(SUBR_DEFINITIONS[530], ENTRY_0530),
    NativeSubr::new(SUBR_DEFINITIONS[531], ENTRY_0531),
    NativeSubr::new(SUBR_DEFINITIONS[532], ENTRY_0532),
    NativeSubr::new(SUBR_DEFINITIONS[533], ENTRY_0533),
    NativeSubr::new(SUBR_DEFINITIONS[534], ENTRY_0534),
    NativeSubr::new(SUBR_DEFINITIONS[535], ENTRY_0535),
    NativeSubr::new(SUBR_DEFINITIONS[536], ENTRY_0536),
    NativeSubr::new(SUBR_DEFINITIONS[537], ENTRY_0537),
    NativeSubr::new(SUBR_DEFINITIONS[538], ENTRY_0538),
    NativeSubr::new(SUBR_DEFINITIONS[539], ENTRY_0539),
    NativeSubr::new(SUBR_DEFINITIONS[540], ENTRY_0540),
    NativeSubr::new(SUBR_DEFINITIONS[541], ENTRY_0541),
    NativeSubr::new(SUBR_DEFINITIONS[542], ENTRY_0542),
    NativeSubr::new(SUBR_DEFINITIONS[543], ENTRY_0543),
    NativeSubr::new(SUBR_DEFINITIONS[544], ENTRY_0544),
    NativeSubr::new(SUBR_DEFINITIONS[545], ENTRY_0545),
    NativeSubr::new(SUBR_DEFINITIONS[546], ENTRY_0546),
    NativeSubr::new(SUBR_DEFINITIONS[547], ENTRY_0547),
    NativeSubr::new(SUBR_DEFINITIONS[548], ENTRY_0548),
    NativeSubr::new(SUBR_DEFINITIONS[549], ENTRY_0549),
    NativeSubr::new(SUBR_DEFINITIONS[550], ENTRY_0550),
    NativeSubr::new(SUBR_DEFINITIONS[551], ENTRY_0551),
    NativeSubr::new(SUBR_DEFINITIONS[552], ENTRY_0552),
    NativeSubr::new(SUBR_DEFINITIONS[553], ENTRY_0553),
    NativeSubr::new(SUBR_DEFINITIONS[554], ENTRY_0554),
    NativeSubr::new(SUBR_DEFINITIONS[555], ENTRY_0555),
    NativeSubr::new(SUBR_DEFINITIONS[556], ENTRY_0556),
    NativeSubr::new(SUBR_DEFINITIONS[557], ENTRY_0557),
    NativeSubr::new(SUBR_DEFINITIONS[558], ENTRY_0558),
    NativeSubr::new(SUBR_DEFINITIONS[559], ENTRY_0559),
    NativeSubr::new(SUBR_DEFINITIONS[560], ENTRY_0560),
    NativeSubr::new(SUBR_DEFINITIONS[561], ENTRY_0561),
    NativeSubr::new(SUBR_DEFINITIONS[562], ENTRY_0562),
    NativeSubr::new(SUBR_DEFINITIONS[563], ENTRY_0563),
    NativeSubr::new(SUBR_DEFINITIONS[564], ENTRY_0564),
    NativeSubr::new(SUBR_DEFINITIONS[565], ENTRY_0565),
    NativeSubr::new(SUBR_DEFINITIONS[566], ENTRY_0566),
    NativeSubr::new(SUBR_DEFINITIONS[567], ENTRY_0567),
    NativeSubr::new(SUBR_DEFINITIONS[568], ENTRY_0568),
    NativeSubr::new(SUBR_DEFINITIONS[569], ENTRY_0569),
    NativeSubr::new(SUBR_DEFINITIONS[570], ENTRY_0570),
    NativeSubr::new(SUBR_DEFINITIONS[571], ENTRY_0571),
    NativeSubr::new(SUBR_DEFINITIONS[572], ENTRY_0572),
    NativeSubr::new(SUBR_DEFINITIONS[573], ENTRY_0573),
    NativeSubr::new(SUBR_DEFINITIONS[574], ENTRY_0574),
    NativeSubr::new(SUBR_DEFINITIONS[575], ENTRY_0575),
    NativeSubr::new(SUBR_DEFINITIONS[576], ENTRY_0576),
    NativeSubr::new(SUBR_DEFINITIONS[577], ENTRY_0577),
    NativeSubr::new(SUBR_DEFINITIONS[578], ENTRY_0578),
    NativeSubr::new(SUBR_DEFINITIONS[579], ENTRY_0579),
    NativeSubr::new(SUBR_DEFINITIONS[580], ENTRY_0580),
    NativeSubr::new(SUBR_DEFINITIONS[581], ENTRY_0581),
    NativeSubr::new(SUBR_DEFINITIONS[582], ENTRY_0582),
    NativeSubr::new(SUBR_DEFINITIONS[583], ENTRY_0583),
    NativeSubr::new(SUBR_DEFINITIONS[584], ENTRY_0584),
    NativeSubr::new(SUBR_DEFINITIONS[585], ENTRY_0585),
    NativeSubr::new(SUBR_DEFINITIONS[586], ENTRY_0586),
    NativeSubr::new(SUBR_DEFINITIONS[587], ENTRY_0587),
    NativeSubr::new(SUBR_DEFINITIONS[588], ENTRY_0588),
    NativeSubr::new(SUBR_DEFINITIONS[589], ENTRY_0589),
    NativeSubr::new(SUBR_DEFINITIONS[590], ENTRY_0590),
    NativeSubr::new(SUBR_DEFINITIONS[591], ENTRY_0591),
    NativeSubr::new(SUBR_DEFINITIONS[592], ENTRY_0592),
    NativeSubr::new(SUBR_DEFINITIONS[593], ENTRY_0593),
    NativeSubr::new(SUBR_DEFINITIONS[594], ENTRY_0594),
    NativeSubr::new(SUBR_DEFINITIONS[595], ENTRY_0595),
    NativeSubr::new(SUBR_DEFINITIONS[596], ENTRY_0596),
    NativeSubr::new(SUBR_DEFINITIONS[597], ENTRY_0597),
    NativeSubr::new(SUBR_DEFINITIONS[598], ENTRY_0598),
    NativeSubr::new(SUBR_DEFINITIONS[599], ENTRY_0599),
    NativeSubr::new(SUBR_DEFINITIONS[600], ENTRY_0600),
    NativeSubr::new(SUBR_DEFINITIONS[601], ENTRY_0601),
    NativeSubr::new(SUBR_DEFINITIONS[602], ENTRY_0602),
    NativeSubr::new(SUBR_DEFINITIONS[603], ENTRY_0603),
    NativeSubr::new(SUBR_DEFINITIONS[604], ENTRY_0604),
    NativeSubr::new(SUBR_DEFINITIONS[605], ENTRY_0605),
    NativeSubr::new(SUBR_DEFINITIONS[606], ENTRY_0606),
    NativeSubr::new(SUBR_DEFINITIONS[607], ENTRY_0607),
    NativeSubr::new(SUBR_DEFINITIONS[608], ENTRY_0608),
    NativeSubr::new(SUBR_DEFINITIONS[609], ENTRY_0609),
    NativeSubr::new(SUBR_DEFINITIONS[610], ENTRY_0610),
    NativeSubr::new(SUBR_DEFINITIONS[611], ENTRY_0611),
    NativeSubr::new(SUBR_DEFINITIONS[612], ENTRY_0612),
    NativeSubr::new(SUBR_DEFINITIONS[613], ENTRY_0613),
    NativeSubr::new(SUBR_DEFINITIONS[614], ENTRY_0614),
    NativeSubr::new(SUBR_DEFINITIONS[615], ENTRY_0615),
    NativeSubr::new(SUBR_DEFINITIONS[616], ENTRY_0616),
    NativeSubr::new(SUBR_DEFINITIONS[617], ENTRY_0617),
    NativeSubr::new(SUBR_DEFINITIONS[618], ENTRY_0618),
    NativeSubr::new(SUBR_DEFINITIONS[619], ENTRY_0619),
    NativeSubr::new(SUBR_DEFINITIONS[620], ENTRY_0620),
    NativeSubr::new(SUBR_DEFINITIONS[621], ENTRY_0621),
    NativeSubr::new(SUBR_DEFINITIONS[622], ENTRY_0622),
    NativeSubr::new(SUBR_DEFINITIONS[623], ENTRY_0623),
    NativeSubr::new(SUBR_DEFINITIONS[624], ENTRY_0624),
    NativeSubr::new(SUBR_DEFINITIONS[625], ENTRY_0625),
    NativeSubr::new(SUBR_DEFINITIONS[626], ENTRY_0626),
    NativeSubr::new(SUBR_DEFINITIONS[627], ENTRY_0627),
    NativeSubr::new(SUBR_DEFINITIONS[628], ENTRY_0628),
    NativeSubr::new(SUBR_DEFINITIONS[629], ENTRY_0629),
    NativeSubr::new(SUBR_DEFINITIONS[630], ENTRY_0630),
    NativeSubr::new(SUBR_DEFINITIONS[631], ENTRY_0631),
    NativeSubr::new(SUBR_DEFINITIONS[632], ENTRY_0632),
    NativeSubr::new(SUBR_DEFINITIONS[633], ENTRY_0633),
    NativeSubr::new(SUBR_DEFINITIONS[634], ENTRY_0634),
    NativeSubr::new(SUBR_DEFINITIONS[635], ENTRY_0635),
    NativeSubr::new(SUBR_DEFINITIONS[636], ENTRY_0636),
    NativeSubr::new(SUBR_DEFINITIONS[637], ENTRY_0637),
    NativeSubr::new(SUBR_DEFINITIONS[638], ENTRY_0638),
    NativeSubr::new(SUBR_DEFINITIONS[639], ENTRY_0639),
    NativeSubr::new(SUBR_DEFINITIONS[640], ENTRY_0640),
    NativeSubr::new(SUBR_DEFINITIONS[641], ENTRY_0641),
    NativeSubr::new(SUBR_DEFINITIONS[642], ENTRY_0642),
    NativeSubr::new(SUBR_DEFINITIONS[643], ENTRY_0643),
    NativeSubr::new(SUBR_DEFINITIONS[644], ENTRY_0644),
    NativeSubr::new(SUBR_DEFINITIONS[645], ENTRY_0645),
    NativeSubr::new(SUBR_DEFINITIONS[646], ENTRY_0646),
    NativeSubr::new(SUBR_DEFINITIONS[647], ENTRY_0647),
    NativeSubr::new(SUBR_DEFINITIONS[648], ENTRY_0648),
    NativeSubr::new(SUBR_DEFINITIONS[649], ENTRY_0649),
    NativeSubr::new(SUBR_DEFINITIONS[650], ENTRY_0650),
    NativeSubr::new(SUBR_DEFINITIONS[651], ENTRY_0651),
    NativeSubr::new(SUBR_DEFINITIONS[652], ENTRY_0652),
    NativeSubr::new(SUBR_DEFINITIONS[653], ENTRY_0653),
    NativeSubr::new(SUBR_DEFINITIONS[654], ENTRY_0654),
    NativeSubr::special_form(SUBR_DEFINITIONS[655], ENTRY_0655),
    NativeSubr::new(SUBR_DEFINITIONS[656], ENTRY_0656),
    NativeSubr::new(SUBR_DEFINITIONS[657], ENTRY_0657),
    NativeSubr::new(SUBR_DEFINITIONS[658], ENTRY_0658),
    NativeSubr::new(SUBR_DEFINITIONS[659], ENTRY_0659),
    NativeSubr::new(SUBR_DEFINITIONS[660], ENTRY_0660),
    NativeSubr::new(SUBR_DEFINITIONS[661], ENTRY_0661),
    NativeSubr::new(SUBR_DEFINITIONS[662], ENTRY_0662),
    NativeSubr::new(SUBR_DEFINITIONS[663], ENTRY_0663),
    NativeSubr::new(SUBR_DEFINITIONS[664], ENTRY_0664),
    NativeSubr::new(SUBR_DEFINITIONS[665], ENTRY_0665),
    NativeSubr::new(SUBR_DEFINITIONS[666], ENTRY_0666),
    NativeSubr::new(SUBR_DEFINITIONS[667], ENTRY_0667),
    NativeSubr::new(SUBR_DEFINITIONS[668], ENTRY_0668),
    NativeSubr::new(SUBR_DEFINITIONS[669], ENTRY_0669),
    NativeSubr::new(SUBR_DEFINITIONS[670], ENTRY_0670),
    NativeSubr::new(SUBR_DEFINITIONS[671], ENTRY_0671),
    NativeSubr::new(SUBR_DEFINITIONS[672], ENTRY_0672),
    NativeSubr::new(SUBR_DEFINITIONS[673], ENTRY_0673),
    NativeSubr::new(SUBR_DEFINITIONS[674], ENTRY_0674),
    NativeSubr::new(SUBR_DEFINITIONS[675], ENTRY_0675),
    NativeSubr::new(SUBR_DEFINITIONS[676], ENTRY_0676),
    NativeSubr::new(SUBR_DEFINITIONS[677], ENTRY_0677),
    NativeSubr::new(SUBR_DEFINITIONS[678], ENTRY_0678),
    NativeSubr::new(SUBR_DEFINITIONS[679], ENTRY_0679),
    NativeSubr::new(SUBR_DEFINITIONS[680], ENTRY_0680),
    NativeSubr::new(SUBR_DEFINITIONS[681], ENTRY_0681),
    NativeSubr::new(SUBR_DEFINITIONS[682], ENTRY_0682),
    NativeSubr::new(SUBR_DEFINITIONS[683], ENTRY_0683),
    NativeSubr::new(SUBR_DEFINITIONS[684], ENTRY_0684),
    NativeSubr::new(SUBR_DEFINITIONS[685], ENTRY_0685),
    NativeSubr::new(SUBR_DEFINITIONS[686], ENTRY_0686),
    NativeSubr::new(SUBR_DEFINITIONS[687], ENTRY_0687),
    NativeSubr::new(SUBR_DEFINITIONS[688], ENTRY_0688),
    NativeSubr::new(SUBR_DEFINITIONS[689], ENTRY_0689),
    NativeSubr::new(SUBR_DEFINITIONS[690], ENTRY_0690),
    NativeSubr::new(SUBR_DEFINITIONS[691], ENTRY_0691),
    NativeSubr::new(SUBR_DEFINITIONS[692], ENTRY_0692),
    NativeSubr::new(SUBR_DEFINITIONS[693], ENTRY_0693),
    NativeSubr::new(SUBR_DEFINITIONS[694], ENTRY_0694),
    NativeSubr::new(SUBR_DEFINITIONS[695], ENTRY_0695),
    NativeSubr::new(SUBR_DEFINITIONS[696], ENTRY_0696),
    NativeSubr::new(SUBR_DEFINITIONS[697], ENTRY_0697),
    NativeSubr::new(SUBR_DEFINITIONS[698], ENTRY_0698),
    NativeSubr::new(SUBR_DEFINITIONS[699], ENTRY_0699),
    NativeSubr::new(SUBR_DEFINITIONS[700], ENTRY_0700),
    NativeSubr::new(SUBR_DEFINITIONS[701], ENTRY_0701),
    NativeSubr::new(SUBR_DEFINITIONS[702], ENTRY_0702),
    NativeSubr::new(SUBR_DEFINITIONS[703], ENTRY_0703),
    NativeSubr::new(SUBR_DEFINITIONS[704], ENTRY_0704),
    NativeSubr::new(SUBR_DEFINITIONS[705], ENTRY_0705),
    NativeSubr::new(SUBR_DEFINITIONS[706], ENTRY_0706),
    NativeSubr::special_form(SUBR_DEFINITIONS[707], ENTRY_0707),
    NativeSubr::special_form(SUBR_DEFINITIONS[708], ENTRY_0708),
    NativeSubr::new(SUBR_DEFINITIONS[709], ENTRY_0709),
    NativeSubr::new(SUBR_DEFINITIONS[710], ENTRY_0710),
    NativeSubr::new(SUBR_DEFINITIONS[711], ENTRY_0711),
    NativeSubr::new(SUBR_DEFINITIONS[712], ENTRY_0712),
    NativeSubr::new(SUBR_DEFINITIONS[713], ENTRY_0713),
    NativeSubr::new(SUBR_DEFINITIONS[714], ENTRY_0714),
    NativeSubr::new(SUBR_DEFINITIONS[715], ENTRY_0715),
    NativeSubr::new(SUBR_DEFINITIONS[716], ENTRY_0716),
    NativeSubr::new(SUBR_DEFINITIONS[717], ENTRY_0717),
    NativeSubr::new(SUBR_DEFINITIONS[718], ENTRY_0718),
    NativeSubr::new(SUBR_DEFINITIONS[719], ENTRY_0719),
    NativeSubr::new(SUBR_DEFINITIONS[720], ENTRY_0720),
    NativeSubr::new(SUBR_DEFINITIONS[721], ENTRY_0721),
    NativeSubr::new(SUBR_DEFINITIONS[722], ENTRY_0722),
    NativeSubr::new(SUBR_DEFINITIONS[723], ENTRY_0723),
    NativeSubr::new(SUBR_DEFINITIONS[724], ENTRY_0724),
    NativeSubr::new(SUBR_DEFINITIONS[725], ENTRY_0725),
    NativeSubr::new(SUBR_DEFINITIONS[726], ENTRY_0726),
    NativeSubr::new(SUBR_DEFINITIONS[727], ENTRY_0727),
    NativeSubr::new(SUBR_DEFINITIONS[728], ENTRY_0728),
    NativeSubr::new(SUBR_DEFINITIONS[729], ENTRY_0729),
    NativeSubr::new(SUBR_DEFINITIONS[730], ENTRY_0730),
    NativeSubr::new(SUBR_DEFINITIONS[731], ENTRY_0731),
    NativeSubr::new(SUBR_DEFINITIONS[732], ENTRY_0732),
    NativeSubr::new(SUBR_DEFINITIONS[733], ENTRY_0733),
    NativeSubr::new(SUBR_DEFINITIONS[734], ENTRY_0734),
    NativeSubr::new(SUBR_DEFINITIONS[735], ENTRY_0735),
    NativeSubr::new(SUBR_DEFINITIONS[736], ENTRY_0736),
    NativeSubr::new(SUBR_DEFINITIONS[737], ENTRY_0737),
    NativeSubr::new(SUBR_DEFINITIONS[738], ENTRY_0738),
    NativeSubr::new(SUBR_DEFINITIONS[739], ENTRY_0739),
    NativeSubr::new(SUBR_DEFINITIONS[740], ENTRY_0740),
    NativeSubr::new(SUBR_DEFINITIONS[741], ENTRY_0741),
    NativeSubr::new(SUBR_DEFINITIONS[742], ENTRY_0742),
    NativeSubr::new(SUBR_DEFINITIONS[743], ENTRY_0743),
    NativeSubr::new(SUBR_DEFINITIONS[744], ENTRY_0744),
    NativeSubr::new(SUBR_DEFINITIONS[745], ENTRY_0745),
    NativeSubr::new(SUBR_DEFINITIONS[746], ENTRY_0746),
    NativeSubr::new(SUBR_DEFINITIONS[747], ENTRY_0747),
    NativeSubr::new(SUBR_DEFINITIONS[748], ENTRY_0748),
    NativeSubr::new(SUBR_DEFINITIONS[749], ENTRY_0749),
    NativeSubr::new(SUBR_DEFINITIONS[750], ENTRY_0750),
    NativeSubr::new(SUBR_DEFINITIONS[751], ENTRY_0751),
    NativeSubr::new(SUBR_DEFINITIONS[752], ENTRY_0752),
    NativeSubr::new(SUBR_DEFINITIONS[753], ENTRY_0753),
    NativeSubr::new(SUBR_DEFINITIONS[754], ENTRY_0754),
    NativeSubr::new(SUBR_DEFINITIONS[755], ENTRY_0755),
    NativeSubr::new(SUBR_DEFINITIONS[756], ENTRY_0756),
    NativeSubr::new(SUBR_DEFINITIONS[757], ENTRY_0757),
    NativeSubr::new(SUBR_DEFINITIONS[758], ENTRY_0758),
    NativeSubr::new(SUBR_DEFINITIONS[759], ENTRY_0759),
    NativeSubr::new(SUBR_DEFINITIONS[760], ENTRY_0760),
    NativeSubr::new(SUBR_DEFINITIONS[761], ENTRY_0761),
    NativeSubr::new(SUBR_DEFINITIONS[762], ENTRY_0762),
    NativeSubr::new(SUBR_DEFINITIONS[763], ENTRY_0763),
    NativeSubr::new(SUBR_DEFINITIONS[764], ENTRY_0764),
    NativeSubr::new(SUBR_DEFINITIONS[765], ENTRY_0765),
    NativeSubr::new(SUBR_DEFINITIONS[766], ENTRY_0766),
    NativeSubr::new(SUBR_DEFINITIONS[767], ENTRY_0767),
    NativeSubr::new(SUBR_DEFINITIONS[768], ENTRY_0768),
    NativeSubr::new(SUBR_DEFINITIONS[769], ENTRY_0769),
    NativeSubr::new(SUBR_DEFINITIONS[770], ENTRY_0770),
    NativeSubr::new(SUBR_DEFINITIONS[771], ENTRY_0771),
    NativeSubr::new(SUBR_DEFINITIONS[772], ENTRY_0772),
    NativeSubr::new(SUBR_DEFINITIONS[773], ENTRY_0773),
    NativeSubr::new(SUBR_DEFINITIONS[774], ENTRY_0774),
    NativeSubr::new(SUBR_DEFINITIONS[775], ENTRY_0775),
    NativeSubr::new(SUBR_DEFINITIONS[776], ENTRY_0776),
    NativeSubr::new(SUBR_DEFINITIONS[777], ENTRY_0777),
    NativeSubr::new(SUBR_DEFINITIONS[778], ENTRY_0778),
    NativeSubr::new(SUBR_DEFINITIONS[779], ENTRY_0779),
    NativeSubr::new(SUBR_DEFINITIONS[780], ENTRY_0780),
    NativeSubr::new(SUBR_DEFINITIONS[781], ENTRY_0781),
    NativeSubr::new(SUBR_DEFINITIONS[782], ENTRY_0782),
    NativeSubr::new(SUBR_DEFINITIONS[783], ENTRY_0783),
    NativeSubr::new(SUBR_DEFINITIONS[784], ENTRY_0784),
    NativeSubr::new(SUBR_DEFINITIONS[785], ENTRY_0785),
    NativeSubr::new(SUBR_DEFINITIONS[786], ENTRY_0786),
    NativeSubr::new(SUBR_DEFINITIONS[787], ENTRY_0787),
    NativeSubr::new(SUBR_DEFINITIONS[788], ENTRY_0788),
    NativeSubr::new(SUBR_DEFINITIONS[789], ENTRY_0789),
    NativeSubr::new(SUBR_DEFINITIONS[790], ENTRY_0790),
    NativeSubr::new(SUBR_DEFINITIONS[791], ENTRY_0791),
    NativeSubr::new(SUBR_DEFINITIONS[792], ENTRY_0792),
    NativeSubr::new(SUBR_DEFINITIONS[793], ENTRY_0793),
    NativeSubr::new(SUBR_DEFINITIONS[794], ENTRY_0794),
    NativeSubr::new(SUBR_DEFINITIONS[795], ENTRY_0795),
    NativeSubr::new(SUBR_DEFINITIONS[796], ENTRY_0796),
    NativeSubr::new(SUBR_DEFINITIONS[797], ENTRY_0797),
    NativeSubr::new(SUBR_DEFINITIONS[798], ENTRY_0798),
    NativeSubr::new(SUBR_DEFINITIONS[799], ENTRY_0799),
    NativeSubr::new(SUBR_DEFINITIONS[800], ENTRY_0800),
    NativeSubr::new(SUBR_DEFINITIONS[801], ENTRY_0801),
    NativeSubr::new(SUBR_DEFINITIONS[802], ENTRY_0802),
    NativeSubr::new(SUBR_DEFINITIONS[803], ENTRY_0803),
    NativeSubr::new(SUBR_DEFINITIONS[804], ENTRY_0804),
    NativeSubr::new(SUBR_DEFINITIONS[805], ENTRY_0805),
    NativeSubr::new(SUBR_DEFINITIONS[806], ENTRY_0806),
    NativeSubr::new(SUBR_DEFINITIONS[807], ENTRY_0807),
    NativeSubr::new(SUBR_DEFINITIONS[808], ENTRY_0808),
    NativeSubr::new(SUBR_DEFINITIONS[809], ENTRY_0809),
    NativeSubr::new(SUBR_DEFINITIONS[810], ENTRY_0810),
    NativeSubr::new(SUBR_DEFINITIONS[811], ENTRY_0811),
    NativeSubr::new(SUBR_DEFINITIONS[812], ENTRY_0812),
    NativeSubr::special_form(SUBR_DEFINITIONS[813], ENTRY_0813),
    NativeSubr::new(SUBR_DEFINITIONS[814], ENTRY_0814),
    NativeSubr::new(SUBR_DEFINITIONS[815], ENTRY_0815),
    NativeSubr::new(SUBR_DEFINITIONS[816], ENTRY_0816),
    NativeSubr::new(SUBR_DEFINITIONS[817], ENTRY_0817),
    NativeSubr::new(SUBR_DEFINITIONS[818], ENTRY_0818),
    NativeSubr::new(SUBR_DEFINITIONS[819], ENTRY_0819),
    NativeSubr::new(SUBR_DEFINITIONS[820], ENTRY_0820),
    NativeSubr::new(SUBR_DEFINITIONS[821], ENTRY_0821),
    NativeSubr::new(SUBR_DEFINITIONS[822], ENTRY_0822),
    NativeSubr::new(SUBR_DEFINITIONS[823], ENTRY_0823),
    NativeSubr::new(SUBR_DEFINITIONS[824], ENTRY_0824),
    NativeSubr::new(SUBR_DEFINITIONS[825], ENTRY_0825),
    NativeSubr::new(SUBR_DEFINITIONS[826], ENTRY_0826),
    NativeSubr::new(SUBR_DEFINITIONS[827], ENTRY_0827),
    NativeSubr::new(SUBR_DEFINITIONS[828], ENTRY_0828),
    NativeSubr::new(SUBR_DEFINITIONS[829], ENTRY_0829),
    NativeSubr::new(SUBR_DEFINITIONS[830], ENTRY_0830),
    NativeSubr::new(SUBR_DEFINITIONS[831], ENTRY_0831),
    NativeSubr::new(SUBR_DEFINITIONS[832], ENTRY_0832),
    NativeSubr::new(SUBR_DEFINITIONS[833], ENTRY_0833),
    NativeSubr::new(SUBR_DEFINITIONS[834], ENTRY_0834),
    NativeSubr::new(SUBR_DEFINITIONS[835], ENTRY_0835),
    NativeSubr::new(SUBR_DEFINITIONS[836], ENTRY_0836),
    NativeSubr::new(SUBR_DEFINITIONS[837], ENTRY_0837),
    NativeSubr::new(SUBR_DEFINITIONS[838], ENTRY_0838),
    NativeSubr::new(SUBR_DEFINITIONS[839], ENTRY_0839),
    NativeSubr::new(SUBR_DEFINITIONS[840], ENTRY_0840),
    NativeSubr::new(SUBR_DEFINITIONS[841], ENTRY_0841),
    NativeSubr::new(SUBR_DEFINITIONS[842], ENTRY_0842),
    NativeSubr::new(SUBR_DEFINITIONS[843], ENTRY_0843),
    NativeSubr::new(SUBR_DEFINITIONS[844], ENTRY_0844),
    NativeSubr::new(SUBR_DEFINITIONS[845], ENTRY_0845),
    NativeSubr::new(SUBR_DEFINITIONS[846], ENTRY_0846),
    NativeSubr::new(SUBR_DEFINITIONS[847], ENTRY_0847),
    NativeSubr::new(SUBR_DEFINITIONS[848], ENTRY_0848),
    NativeSubr::new(SUBR_DEFINITIONS[849], ENTRY_0849),
    NativeSubr::new(SUBR_DEFINITIONS[850], ENTRY_0850),
    NativeSubr::new(SUBR_DEFINITIONS[851], ENTRY_0851),
    NativeSubr::new(SUBR_DEFINITIONS[852], ENTRY_0852),
    NativeSubr::new(SUBR_DEFINITIONS[853], ENTRY_0853),
    NativeSubr::new(SUBR_DEFINITIONS[854], ENTRY_0854),
    NativeSubr::new(SUBR_DEFINITIONS[855], ENTRY_0855),
    NativeSubr::new(SUBR_DEFINITIONS[856], ENTRY_0856),
    NativeSubr::new(SUBR_DEFINITIONS[857], ENTRY_0857),
    NativeSubr::new(SUBR_DEFINITIONS[858], ENTRY_0858),
    NativeSubr::new(SUBR_DEFINITIONS[859], ENTRY_0859),
    NativeSubr::new(SUBR_DEFINITIONS[860], ENTRY_0860),
    NativeSubr::new(SUBR_DEFINITIONS[861], ENTRY_0861),
    NativeSubr::new(SUBR_DEFINITIONS[862], ENTRY_0862),
    NativeSubr::new(SUBR_DEFINITIONS[863], ENTRY_0863),
    NativeSubr::new(SUBR_DEFINITIONS[864], ENTRY_0864),
    NativeSubr::new(SUBR_DEFINITIONS[865], ENTRY_0865),
    NativeSubr::new(SUBR_DEFINITIONS[866], ENTRY_0866),
    NativeSubr::new(SUBR_DEFINITIONS[867], ENTRY_0867),
    NativeSubr::new(SUBR_DEFINITIONS[868], ENTRY_0868),
    NativeSubr::new(SUBR_DEFINITIONS[869], ENTRY_0869),
    NativeSubr::new(SUBR_DEFINITIONS[870], ENTRY_0870),
    NativeSubr::new(SUBR_DEFINITIONS[871], ENTRY_0871),
    NativeSubr::new(SUBR_DEFINITIONS[872], ENTRY_0872),
    NativeSubr::new(SUBR_DEFINITIONS[873], ENTRY_0873),
    NativeSubr::new(SUBR_DEFINITIONS[874], ENTRY_0874),
    NativeSubr::new(SUBR_DEFINITIONS[875], ENTRY_0875),
    NativeSubr::new(SUBR_DEFINITIONS[876], ENTRY_0876),
    NativeSubr::new(SUBR_DEFINITIONS[877], ENTRY_0877),
    NativeSubr::new(SUBR_DEFINITIONS[878], ENTRY_0878),
    NativeSubr::new(SUBR_DEFINITIONS[879], ENTRY_0879),
    NativeSubr::new(SUBR_DEFINITIONS[880], ENTRY_0880),
    NativeSubr::new(SUBR_DEFINITIONS[881], ENTRY_0881),
    NativeSubr::new(SUBR_DEFINITIONS[882], ENTRY_0882),
    NativeSubr::new(SUBR_DEFINITIONS[883], ENTRY_0883),
    NativeSubr::new(SUBR_DEFINITIONS[884], ENTRY_0884),
    NativeSubr::new(SUBR_DEFINITIONS[885], ENTRY_0885),
    NativeSubr::new(SUBR_DEFINITIONS[886], ENTRY_0886),
    NativeSubr::new(SUBR_DEFINITIONS[887], ENTRY_0887),
    NativeSubr::new(SUBR_DEFINITIONS[888], ENTRY_0888),
    NativeSubr::new(SUBR_DEFINITIONS[889], ENTRY_0889),
    NativeSubr::new(SUBR_DEFINITIONS[890], ENTRY_0890),
    NativeSubr::new(SUBR_DEFINITIONS[891], ENTRY_0891),
    NativeSubr::new(SUBR_DEFINITIONS[892], ENTRY_0892),
    NativeSubr::new(SUBR_DEFINITIONS[893], ENTRY_0893),
    NativeSubr::new(SUBR_DEFINITIONS[894], ENTRY_0894),
    NativeSubr::new(SUBR_DEFINITIONS[895], ENTRY_0895),
    NativeSubr::new(SUBR_DEFINITIONS[896], ENTRY_0896),
    NativeSubr::new(SUBR_DEFINITIONS[897], ENTRY_0897),
    NativeSubr::new(SUBR_DEFINITIONS[898], ENTRY_0898),
    NativeSubr::new(SUBR_DEFINITIONS[899], ENTRY_0899),
    NativeSubr::new(SUBR_DEFINITIONS[900], ENTRY_0900),
    NativeSubr::new(SUBR_DEFINITIONS[901], ENTRY_0901),
    NativeSubr::new(SUBR_DEFINITIONS[902], ENTRY_0902),
    NativeSubr::new(SUBR_DEFINITIONS[903], ENTRY_0903),
    NativeSubr::new(SUBR_DEFINITIONS[904], ENTRY_0904),
    NativeSubr::new(SUBR_DEFINITIONS[905], ENTRY_0905),
    NativeSubr::new(SUBR_DEFINITIONS[906], ENTRY_0906),
    NativeSubr::new(SUBR_DEFINITIONS[907], ENTRY_0907),
    NativeSubr::new(SUBR_DEFINITIONS[908], ENTRY_0908),
    NativeSubr::new(SUBR_DEFINITIONS[909], ENTRY_0909),
    NativeSubr::new(SUBR_DEFINITIONS[910], ENTRY_0910),
    NativeSubr::new(SUBR_DEFINITIONS[911], ENTRY_0911),
    NativeSubr::new(SUBR_DEFINITIONS[912], ENTRY_0912),
    NativeSubr::new(SUBR_DEFINITIONS[913], ENTRY_0913),
    NativeSubr::new(SUBR_DEFINITIONS[914], ENTRY_0914),
    NativeSubr::special_form(SUBR_DEFINITIONS[915], ENTRY_0915),
    NativeSubr::special_form(SUBR_DEFINITIONS[916], ENTRY_0916),
    NativeSubr::new(SUBR_DEFINITIONS[917], ENTRY_0917),
    NativeSubr::special_form(SUBR_DEFINITIONS[918], ENTRY_0918),
    NativeSubr::new(SUBR_DEFINITIONS[919], ENTRY_0919),
    NativeSubr::new(SUBR_DEFINITIONS[920], ENTRY_0920),
    NativeSubr::special_form(SUBR_DEFINITIONS[921], ENTRY_0921),
    NativeSubr::special_form(SUBR_DEFINITIONS[922], ENTRY_0922),
    NativeSubr::special_form(SUBR_DEFINITIONS[923], ENTRY_0923),
    NativeSubr::new(SUBR_DEFINITIONS[924], ENTRY_0924),
    NativeSubr::new(SUBR_DEFINITIONS[925], ENTRY_0925),
    NativeSubr::new(SUBR_DEFINITIONS[926], ENTRY_0926),
    NativeSubr::special_form(SUBR_DEFINITIONS[927], ENTRY_0927),
    NativeSubr::new(SUBR_DEFINITIONS[928], ENTRY_0928),
    NativeSubr::new(SUBR_DEFINITIONS[929], ENTRY_0929),
    NativeSubr::special_form(SUBR_DEFINITIONS[930], ENTRY_0930),
    NativeSubr::new(SUBR_DEFINITIONS[931], ENTRY_0931),
    NativeSubr::new(SUBR_DEFINITIONS[932], ENTRY_0932),
    NativeSubr::new(SUBR_DEFINITIONS[933], ENTRY_0933),
    NativeSubr::special_form(SUBR_DEFINITIONS[934], ENTRY_0934),
    NativeSubr::special_form(SUBR_DEFINITIONS[935], ENTRY_0935),
    NativeSubr::special_form(SUBR_DEFINITIONS[936], ENTRY_0936),
    NativeSubr::special_form(SUBR_DEFINITIONS[937], ENTRY_0937),
    NativeSubr::special_form(SUBR_DEFINITIONS[938], ENTRY_0938),
    NativeSubr::special_form(SUBR_DEFINITIONS[939], ENTRY_0939),
    NativeSubr::special_form(SUBR_DEFINITIONS[940], ENTRY_0940),
    NativeSubr::special_form(SUBR_DEFINITIONS[941], ENTRY_0941),
    NativeSubr::special_form(SUBR_DEFINITIONS[942], ENTRY_0942),
    NativeSubr::new(SUBR_DEFINITIONS[943], ENTRY_0943),
    NativeSubr::new(SUBR_DEFINITIONS[944], ENTRY_0944),
    NativeSubr::new(SUBR_DEFINITIONS[945], ENTRY_0945),
    NativeSubr::new(SUBR_DEFINITIONS[946], ENTRY_0946),
    NativeSubr::new(SUBR_DEFINITIONS[947], ENTRY_0947),
    NativeSubr::new(SUBR_DEFINITIONS[948], ENTRY_0948),
    NativeSubr::new(SUBR_DEFINITIONS[949], ENTRY_0949),
    NativeSubr::new(SUBR_DEFINITIONS[950], ENTRY_0950),
    NativeSubr::new(SUBR_DEFINITIONS[951], ENTRY_0951),
    NativeSubr::new(SUBR_DEFINITIONS[952], ENTRY_0952),
    NativeSubr::new(SUBR_DEFINITIONS[953], ENTRY_0953),
    NativeSubr::new(SUBR_DEFINITIONS[954], ENTRY_0954),
    NativeSubr::new(SUBR_DEFINITIONS[955], ENTRY_0955),
    NativeSubr::new(SUBR_DEFINITIONS[956], ENTRY_0956),
    NativeSubr::new(SUBR_DEFINITIONS[957], ENTRY_0957),
    NativeSubr::new(SUBR_DEFINITIONS[958], ENTRY_0958),
    NativeSubr::new(SUBR_DEFINITIONS[959], ENTRY_0959),
    NativeSubr::new(SUBR_DEFINITIONS[960], ENTRY_0960),
    NativeSubr::new(SUBR_DEFINITIONS[961], ENTRY_0961),
    NativeSubr::new(SUBR_DEFINITIONS[962], ENTRY_0962),
    NativeSubr::new(SUBR_DEFINITIONS[963], ENTRY_0963),
    NativeSubr::new(SUBR_DEFINITIONS[964], ENTRY_0964),
    NativeSubr::new(SUBR_DEFINITIONS[965], ENTRY_0965),
    NativeSubr::new(SUBR_DEFINITIONS[966], ENTRY_0966),
    NativeSubr::new(SUBR_DEFINITIONS[967], ENTRY_0967),
    NativeSubr::new(SUBR_DEFINITIONS[968], ENTRY_0968),
    NativeSubr::new(SUBR_DEFINITIONS[969], ENTRY_0969),
    NativeSubr::new(SUBR_DEFINITIONS[970], ENTRY_0970),
    NativeSubr::new(SUBR_DEFINITIONS[971], ENTRY_0971),
    NativeSubr::new(SUBR_DEFINITIONS[972], ENTRY_0972),
    NativeSubr::new(SUBR_DEFINITIONS[973], ENTRY_0973),
    NativeSubr::new(SUBR_DEFINITIONS[974], ENTRY_0974),
    NativeSubr::new(SUBR_DEFINITIONS[975], ENTRY_0975),
    NativeSubr::new(SUBR_DEFINITIONS[976], ENTRY_0976),
    NativeSubr::new(SUBR_DEFINITIONS[977], ENTRY_0977),
    NativeSubr::new(SUBR_DEFINITIONS[978], ENTRY_0978),
    NativeSubr::new(SUBR_DEFINITIONS[979], ENTRY_0979),
    NativeSubr::new(SUBR_DEFINITIONS[980], ENTRY_0980),
    NativeSubr::new(SUBR_DEFINITIONS[981], ENTRY_0981),
    NativeSubr::new(SUBR_DEFINITIONS[982], ENTRY_0982),
    NativeSubr::new(SUBR_DEFINITIONS[983], ENTRY_0983),
    NativeSubr::new(SUBR_DEFINITIONS[984], ENTRY_0984),
    NativeSubr::new(SUBR_DEFINITIONS[985], ENTRY_0985),
    NativeSubr::new(SUBR_DEFINITIONS[986], ENTRY_0986),
    NativeSubr::new(SUBR_DEFINITIONS[987], ENTRY_0987),
    NativeSubr::new(SUBR_DEFINITIONS[988], ENTRY_0988),
    NativeSubr::new(SUBR_DEFINITIONS[989], ENTRY_0989),
    NativeSubr::new(SUBR_DEFINITIONS[990], ENTRY_0990),
    NativeSubr::new(SUBR_DEFINITIONS[991], ENTRY_0991),
    NativeSubr::new(SUBR_DEFINITIONS[992], ENTRY_0992),
    NativeSubr::new(SUBR_DEFINITIONS[993], ENTRY_0993),
    NativeSubr::new(SUBR_DEFINITIONS[994], ENTRY_0994),
    NativeSubr::new(SUBR_DEFINITIONS[995], ENTRY_0995),
    NativeSubr::new(SUBR_DEFINITIONS[996], ENTRY_0996),
    NativeSubr::new(SUBR_DEFINITIONS[997], ENTRY_0997),
    NativeSubr::new(SUBR_DEFINITIONS[998], ENTRY_0998),
    NativeSubr::new(SUBR_DEFINITIONS[999], ENTRY_0999),
    NativeSubr::new(SUBR_DEFINITIONS[1000], ENTRY_1000),
    NativeSubr::new(SUBR_DEFINITIONS[1001], ENTRY_1001),
    NativeSubr::new(SUBR_DEFINITIONS[1002], ENTRY_1002),
    NativeSubr::new(SUBR_DEFINITIONS[1003], ENTRY_1003),
    NativeSubr::new(SUBR_DEFINITIONS[1004], ENTRY_1004),
    NativeSubr::new(SUBR_DEFINITIONS[1005], ENTRY_1005),
    NativeSubr::new(SUBR_DEFINITIONS[1006], ENTRY_1006),
    NativeSubr::new(SUBR_DEFINITIONS[1007], ENTRY_1007),
    NativeSubr::new(SUBR_DEFINITIONS[1008], ENTRY_1008),
    NativeSubr::new(SUBR_DEFINITIONS[1009], ENTRY_1009),
    NativeSubr::new(SUBR_DEFINITIONS[1010], ENTRY_1010),
    NativeSubr::new(SUBR_DEFINITIONS[1011], ENTRY_1011),
    NativeSubr::new(SUBR_DEFINITIONS[1012], ENTRY_1012),
    NativeSubr::new(SUBR_DEFINITIONS[1013], ENTRY_1013),
    NativeSubr::new(SUBR_DEFINITIONS[1014], ENTRY_1014),
    NativeSubr::new(SUBR_DEFINITIONS[1015], ENTRY_1015),
    NativeSubr::new(SUBR_DEFINITIONS[1016], ENTRY_1016),
    NativeSubr::new(SUBR_DEFINITIONS[1017], ENTRY_1017),
    NativeSubr::new(SUBR_DEFINITIONS[1018], ENTRY_1018),
    NativeSubr::new(SUBR_DEFINITIONS[1019], ENTRY_1019),
    NativeSubr::new(SUBR_DEFINITIONS[1020], ENTRY_1020),
    NativeSubr::new(SUBR_DEFINITIONS[1021], ENTRY_1021),
    NativeSubr::new(SUBR_DEFINITIONS[1022], ENTRY_1022),
    NativeSubr::new(SUBR_DEFINITIONS[1023], ENTRY_1023),
    NativeSubr::new(SUBR_DEFINITIONS[1024], ENTRY_1024),
    NativeSubr::new(SUBR_DEFINITIONS[1025], ENTRY_1025),
    NativeSubr::new(SUBR_DEFINITIONS[1026], ENTRY_1026),
    NativeSubr::new(SUBR_DEFINITIONS[1027], ENTRY_1027),
    NativeSubr::new(SUBR_DEFINITIONS[1028], ENTRY_1028),
    NativeSubr::new(SUBR_DEFINITIONS[1029], ENTRY_1029),
    NativeSubr::new(SUBR_DEFINITIONS[1030], ENTRY_1030),
    NativeSubr::new(SUBR_DEFINITIONS[1031], ENTRY_1031),
    NativeSubr::new(SUBR_DEFINITIONS[1032], ENTRY_1032),
    NativeSubr::new(SUBR_DEFINITIONS[1033], ENTRY_1033),
    NativeSubr::new(SUBR_DEFINITIONS[1034], ENTRY_1034),
    NativeSubr::new(SUBR_DEFINITIONS[1035], ENTRY_1035),
    NativeSubr::new(SUBR_DEFINITIONS[1036], ENTRY_1036),
    NativeSubr::new(SUBR_DEFINITIONS[1037], ENTRY_1037),
    NativeSubr::new(SUBR_DEFINITIONS[1038], ENTRY_1038),
    NativeSubr::new(SUBR_DEFINITIONS[1039], ENTRY_1039),
    NativeSubr::new(SUBR_DEFINITIONS[1040], ENTRY_1040),
    NativeSubr::new(SUBR_DEFINITIONS[1041], ENTRY_1041),
    NativeSubr::new(SUBR_DEFINITIONS[1042], ENTRY_1042),
    NativeSubr::new(SUBR_DEFINITIONS[1043], ENTRY_1043),
    NativeSubr::new(SUBR_DEFINITIONS[1044], ENTRY_1044),
    NativeSubr::new(SUBR_DEFINITIONS[1045], ENTRY_1045),
    NativeSubr::new(SUBR_DEFINITIONS[1046], ENTRY_1046),
    NativeSubr::new(SUBR_DEFINITIONS[1047], ENTRY_1047),
    NativeSubr::new(SUBR_DEFINITIONS[1048], ENTRY_1048),
    NativeSubr::new(SUBR_DEFINITIONS[1049], ENTRY_1049),
    NativeSubr::new(SUBR_DEFINITIONS[1050], ENTRY_1050),
    NativeSubr::new(SUBR_DEFINITIONS[1051], ENTRY_1051),
    NativeSubr::new(SUBR_DEFINITIONS[1052], ENTRY_1052),
    NativeSubr::new(SUBR_DEFINITIONS[1053], ENTRY_1053),
    NativeSubr::new(SUBR_DEFINITIONS[1054], ENTRY_1054),
    NativeSubr::new(SUBR_DEFINITIONS[1055], ENTRY_1055),
    NativeSubr::new(SUBR_DEFINITIONS[1056], ENTRY_1056),
    NativeSubr::new(SUBR_DEFINITIONS[1057], ENTRY_1057),
    NativeSubr::new(SUBR_DEFINITIONS[1058], ENTRY_1058),
    NativeSubr::new(SUBR_DEFINITIONS[1059], ENTRY_1059),
    NativeSubr::new(SUBR_DEFINITIONS[1060], ENTRY_1060),
    NativeSubr::new(SUBR_DEFINITIONS[1061], ENTRY_1061),
    NativeSubr::new(SUBR_DEFINITIONS[1062], ENTRY_1062),
    NativeSubr::new(SUBR_DEFINITIONS[1063], ENTRY_1063),
    NativeSubr::new(SUBR_DEFINITIONS[1064], ENTRY_1064),
    NativeSubr::new(SUBR_DEFINITIONS[1065], ENTRY_1065),
    NativeSubr::new(SUBR_DEFINITIONS[1066], ENTRY_1066),
    NativeSubr::new(SUBR_DEFINITIONS[1067], ENTRY_1067),
    NativeSubr::new(SUBR_DEFINITIONS[1068], ENTRY_1068),
    NativeSubr::new(SUBR_DEFINITIONS[1069], ENTRY_1069),
    NativeSubr::new(SUBR_DEFINITIONS[1070], ENTRY_1070),
    NativeSubr::new(SUBR_DEFINITIONS[1071], ENTRY_1071),
    NativeSubr::new(SUBR_DEFINITIONS[1072], ENTRY_1072),
    NativeSubr::new(SUBR_DEFINITIONS[1073], ENTRY_1073),
    NativeSubr::new(SUBR_DEFINITIONS[1074], ENTRY_1074),
    NativeSubr::new(SUBR_DEFINITIONS[1075], ENTRY_1075),
    NativeSubr::new(SUBR_DEFINITIONS[1076], ENTRY_1076),
    NativeSubr::new(SUBR_DEFINITIONS[1077], ENTRY_1077),
    NativeSubr::new(SUBR_DEFINITIONS[1078], ENTRY_1078),
    NativeSubr::new(SUBR_DEFINITIONS[1079], ENTRY_1079),
    NativeSubr::new(SUBR_DEFINITIONS[1080], ENTRY_1080),
    NativeSubr::new(SUBR_DEFINITIONS[1081], ENTRY_1081),
    NativeSubr::new(SUBR_DEFINITIONS[1082], ENTRY_1082),
    NativeSubr::new(SUBR_DEFINITIONS[1083], ENTRY_1083),
    NativeSubr::new(SUBR_DEFINITIONS[1084], ENTRY_1084),
    NativeSubr::new(SUBR_DEFINITIONS[1085], ENTRY_1085),
    NativeSubr::new(SUBR_DEFINITIONS[1086], ENTRY_1086),
    NativeSubr::new(SUBR_DEFINITIONS[1087], ENTRY_1087),
    NativeSubr::new(SUBR_DEFINITIONS[1088], ENTRY_1088),
    NativeSubr::new(SUBR_DEFINITIONS[1089], ENTRY_1089),
    NativeSubr::new(SUBR_DEFINITIONS[1090], ENTRY_1090),
    NativeSubr::new(SUBR_DEFINITIONS[1091], ENTRY_1091),
    NativeSubr::new(SUBR_DEFINITIONS[1092], ENTRY_1092),
    NativeSubr::new(SUBR_DEFINITIONS[1093], ENTRY_1093),
    NativeSubr::new(SUBR_DEFINITIONS[1094], ENTRY_1094),
    NativeSubr::new(SUBR_DEFINITIONS[1095], ENTRY_1095),
    NativeSubr::new(SUBR_DEFINITIONS[1096], ENTRY_1096),
    NativeSubr::new(SUBR_DEFINITIONS[1097], ENTRY_1097),
    NativeSubr::new(SUBR_DEFINITIONS[1098], ENTRY_1098),
    NativeSubr::new(SUBR_DEFINITIONS[1099], ENTRY_1099),
    NativeSubr::new(SUBR_DEFINITIONS[1100], ENTRY_1100),
    NativeSubr::new(SUBR_DEFINITIONS[1101], ENTRY_1101),
    NativeSubr::new(SUBR_DEFINITIONS[1102], ENTRY_1102),
    NativeSubr::new(SUBR_DEFINITIONS[1103], ENTRY_1103),
    NativeSubr::new(SUBR_DEFINITIONS[1104], ENTRY_1104),
    NativeSubr::new(SUBR_DEFINITIONS[1105], ENTRY_1105),
    NativeSubr::new(SUBR_DEFINITIONS[1106], ENTRY_1106),
    NativeSubr::new(SUBR_DEFINITIONS[1107], ENTRY_1107),
    NativeSubr::new(SUBR_DEFINITIONS[1108], ENTRY_1108),
    NativeSubr::new(SUBR_DEFINITIONS[1109], ENTRY_1109),
    NativeSubr::new(SUBR_DEFINITIONS[1110], ENTRY_1110),
    NativeSubr::new(SUBR_DEFINITIONS[1111], ENTRY_1111),
    NativeSubr::new(SUBR_DEFINITIONS[1112], ENTRY_1112),
    NativeSubr::new(SUBR_DEFINITIONS[1113], ENTRY_1113),
    NativeSubr::new(SUBR_DEFINITIONS[1114], ENTRY_1114),
    NativeSubr::new(SUBR_DEFINITIONS[1115], ENTRY_1115),
    NativeSubr::new(SUBR_DEFINITIONS[1116], ENTRY_1116),
    NativeSubr::new(SUBR_DEFINITIONS[1117], ENTRY_1117),
    NativeSubr::new(SUBR_DEFINITIONS[1118], ENTRY_1118),
    NativeSubr::new(SUBR_DEFINITIONS[1119], ENTRY_1119),
    NativeSubr::new(SUBR_DEFINITIONS[1120], ENTRY_1120),
    NativeSubr::new(SUBR_DEFINITIONS[1121], ENTRY_1121),
    NativeSubr::new(SUBR_DEFINITIONS[1122], ENTRY_1122),
    NativeSubr::new(SUBR_DEFINITIONS[1123], ENTRY_1123),
    NativeSubr::new(SUBR_DEFINITIONS[1124], ENTRY_1124),
    NativeSubr::new(SUBR_DEFINITIONS[1125], ENTRY_1125),
    NativeSubr::new(SUBR_DEFINITIONS[1126], ENTRY_1126),
    NativeSubr::new(SUBR_DEFINITIONS[1127], ENTRY_1127),
    NativeSubr::new(SUBR_DEFINITIONS[1128], ENTRY_1128),
    NativeSubr::new(SUBR_DEFINITIONS[1129], ENTRY_1129),
    NativeSubr::new(SUBR_DEFINITIONS[1130], ENTRY_1130),
    NativeSubr::new(SUBR_DEFINITIONS[1131], ENTRY_1131),
    NativeSubr::new(SUBR_DEFINITIONS[1132], ENTRY_1132),
    NativeSubr::new(SUBR_DEFINITIONS[1133], ENTRY_1133),
    NativeSubr::new(SUBR_DEFINITIONS[1134], ENTRY_1134),
    NativeSubr::new(SUBR_DEFINITIONS[1135], ENTRY_1135),
    NativeSubr::new(SUBR_DEFINITIONS[1136], ENTRY_1136),
    NativeSubr::new(SUBR_DEFINITIONS[1137], ENTRY_1137),
    NativeSubr::new(SUBR_DEFINITIONS[1138], ENTRY_1138),
    NativeSubr::new(SUBR_DEFINITIONS[1139], ENTRY_1139),
    NativeSubr::new(SUBR_DEFINITIONS[1140], ENTRY_1140),
    NativeSubr::new(SUBR_DEFINITIONS[1141], ENTRY_1141),
    NativeSubr::new(SUBR_DEFINITIONS[1142], ENTRY_1142),
    NativeSubr::new(SUBR_DEFINITIONS[1143], ENTRY_1143),
    NativeSubr::new(SUBR_DEFINITIONS[1144], ENTRY_1144),
    NativeSubr::new(SUBR_DEFINITIONS[1145], ENTRY_1145),
    NativeSubr::new(SUBR_DEFINITIONS[1146], ENTRY_1146),
    NativeSubr::new(SUBR_DEFINITIONS[1147], ENTRY_1147),
    NativeSubr::new(SUBR_DEFINITIONS[1148], ENTRY_1148),
    NativeSubr::new(SUBR_DEFINITIONS[1149], ENTRY_1149),
    NativeSubr::new(SUBR_DEFINITIONS[1150], ENTRY_1150),
    NativeSubr::new(SUBR_DEFINITIONS[1151], ENTRY_1151),
    NativeSubr::new(SUBR_DEFINITIONS[1152], ENTRY_1152),
    NativeSubr::new(SUBR_DEFINITIONS[1153], ENTRY_1153),
    NativeSubr::new(SUBR_DEFINITIONS[1154], ENTRY_1154),
    NativeSubr::new(SUBR_DEFINITIONS[1155], ENTRY_1155),
    NativeSubr::new(SUBR_DEFINITIONS[1156], ENTRY_1156),
    NativeSubr::new(SUBR_DEFINITIONS[1157], ENTRY_1157),
    NativeSubr::new(SUBR_DEFINITIONS[1158], ENTRY_1158),
    NativeSubr::new(SUBR_DEFINITIONS[1159], ENTRY_1159),
    NativeSubr::new(SUBR_DEFINITIONS[1160], ENTRY_1160),
    NativeSubr::new(SUBR_DEFINITIONS[1161], ENTRY_1161),
    NativeSubr::new(SUBR_DEFINITIONS[1162], ENTRY_1162),
    NativeSubr::new(SUBR_DEFINITIONS[1163], ENTRY_1163),
    NativeSubr::new(SUBR_DEFINITIONS[1164], ENTRY_1164),
    NativeSubr::new(SUBR_DEFINITIONS[1165], ENTRY_1165),
    NativeSubr::new(SUBR_DEFINITIONS[1166], ENTRY_1166),
    NativeSubr::new(SUBR_DEFINITIONS[1167], ENTRY_1167),
    NativeSubr::new(SUBR_DEFINITIONS[1168], ENTRY_1168),
    NativeSubr::new(SUBR_DEFINITIONS[1169], ENTRY_1169),
    NativeSubr::new(SUBR_DEFINITIONS[1170], ENTRY_1170),
    NativeSubr::new(SUBR_DEFINITIONS[1171], ENTRY_1171),
    NativeSubr::new(SUBR_DEFINITIONS[1172], ENTRY_1172),
    NativeSubr::new(SUBR_DEFINITIONS[1173], ENTRY_1173),
    NativeSubr::new(SUBR_DEFINITIONS[1174], ENTRY_1174),
    NativeSubr::new(SUBR_DEFINITIONS[1175], ENTRY_1175),
    NativeSubr::new(SUBR_DEFINITIONS[1176], ENTRY_1176),
    NativeSubr::new(SUBR_DEFINITIONS[1177], ENTRY_1177),
    NativeSubr::new(SUBR_DEFINITIONS[1178], ENTRY_1178),
    NativeSubr::new(SUBR_DEFINITIONS[1179], ENTRY_1179),
    NativeSubr::new(SUBR_DEFINITIONS[1180], ENTRY_1180),
    NativeSubr::new(SUBR_DEFINITIONS[1181], ENTRY_1181),
    NativeSubr::new(SUBR_DEFINITIONS[1182], ENTRY_1182),
    NativeSubr::new(SUBR_DEFINITIONS[1183], ENTRY_1183),
    NativeSubr::new(SUBR_DEFINITIONS[1184], ENTRY_1184),
    NativeSubr::new(SUBR_DEFINITIONS[1185], ENTRY_1185),
    NativeSubr::new(SUBR_DEFINITIONS[1186], ENTRY_1186),
    NativeSubr::new(SUBR_DEFINITIONS[1187], ENTRY_1187),
    NativeSubr::new(SUBR_DEFINITIONS[1188], ENTRY_1188),
    NativeSubr::new(SUBR_DEFINITIONS[1189], ENTRY_1189),
    NativeSubr::new(SUBR_DEFINITIONS[1190], ENTRY_1190),
    NativeSubr::new(SUBR_DEFINITIONS[1191], ENTRY_1191),
    NativeSubr::new(SUBR_DEFINITIONS[1192], ENTRY_1192),
    NativeSubr::new(SUBR_DEFINITIONS[1193], ENTRY_1193),
    NativeSubr::new(SUBR_DEFINITIONS[1194], ENTRY_1194),
    NativeSubr::new(SUBR_DEFINITIONS[1195], ENTRY_1195),
    NativeSubr::new(SUBR_DEFINITIONS[1196], ENTRY_1196),
    NativeSubr::new(SUBR_DEFINITIONS[1197], ENTRY_1197),
    NativeSubr::new(SUBR_DEFINITIONS[1198], ENTRY_1198),
    NativeSubr::new(SUBR_DEFINITIONS[1199], ENTRY_1199),
    NativeSubr::new(SUBR_DEFINITIONS[1200], ENTRY_1200),
    NativeSubr::new(SUBR_DEFINITIONS[1201], ENTRY_1201),
    NativeSubr::new(SUBR_DEFINITIONS[1202], ENTRY_1202),
    NativeSubr::new(SUBR_DEFINITIONS[1203], ENTRY_1203),
    NativeSubr::new(SUBR_DEFINITIONS[1204], ENTRY_1204),
    NativeSubr::new(SUBR_DEFINITIONS[1205], ENTRY_1205),
    NativeSubr::new(SUBR_DEFINITIONS[1206], ENTRY_1206),
    NativeSubr::new(SUBR_DEFINITIONS[1207], ENTRY_1207),
    NativeSubr::new(SUBR_DEFINITIONS[1208], ENTRY_1208),
    NativeSubr::new(SUBR_DEFINITIONS[1209], ENTRY_1209),
    NativeSubr::new(SUBR_DEFINITIONS[1210], ENTRY_1210),
    NativeSubr::new(SUBR_DEFINITIONS[1211], ENTRY_1211),
    NativeSubr::new(SUBR_DEFINITIONS[1212], ENTRY_1212),
    NativeSubr::new(SUBR_DEFINITIONS[1213], ENTRY_1213),
    NativeSubr::new(SUBR_DEFINITIONS[1214], ENTRY_1214),
    NativeSubr::new(SUBR_DEFINITIONS[1215], ENTRY_1215),
    NativeSubr::new(SUBR_DEFINITIONS[1216], ENTRY_1216),
    NativeSubr::new(SUBR_DEFINITIONS[1217], ENTRY_1217),
    NativeSubr::new(SUBR_DEFINITIONS[1218], ENTRY_1218),
    NativeSubr::new(SUBR_DEFINITIONS[1219], ENTRY_1219),
    NativeSubr::new(SUBR_DEFINITIONS[1220], ENTRY_1220),
    NativeSubr::new(SUBR_DEFINITIONS[1221], ENTRY_1221),
    NativeSubr::new(SUBR_DEFINITIONS[1222], ENTRY_1222),
    NativeSubr::new(SUBR_DEFINITIONS[1223], ENTRY_1223),
    NativeSubr::new(SUBR_DEFINITIONS[1224], ENTRY_1224),
    NativeSubr::new(SUBR_DEFINITIONS[1225], ENTRY_1225),
    NativeSubr::new(SUBR_DEFINITIONS[1226], ENTRY_1226),
    NativeSubr::new(SUBR_DEFINITIONS[1227], ENTRY_1227),
    NativeSubr::new(SUBR_DEFINITIONS[1228], ENTRY_1228),
    NativeSubr::new(SUBR_DEFINITIONS[1229], ENTRY_1229),
    NativeSubr::new(SUBR_DEFINITIONS[1230], ENTRY_1230),
    NativeSubr::new(SUBR_DEFINITIONS[1231], ENTRY_1231),
    NativeSubr::new(SUBR_DEFINITIONS[1232], ENTRY_1232),
    NativeSubr::new(SUBR_DEFINITIONS[1233], ENTRY_1233),
    NativeSubr::new(SUBR_DEFINITIONS[1234], ENTRY_1234),
    NativeSubr::new(SUBR_DEFINITIONS[1235], ENTRY_1235),
    NativeSubr::new(SUBR_DEFINITIONS[1236], ENTRY_1236),
    NativeSubr::new(SUBR_DEFINITIONS[1237], ENTRY_1237),
    NativeSubr::new(SUBR_DEFINITIONS[1238], ENTRY_1238),
    NativeSubr::new(SUBR_DEFINITIONS[1239], ENTRY_1239),
    NativeSubr::new(SUBR_DEFINITIONS[1240], ENTRY_1240),
    NativeSubr::new(SUBR_DEFINITIONS[1241], ENTRY_1241),
    NativeSubr::new(SUBR_DEFINITIONS[1242], ENTRY_1242),
    NativeSubr::new(SUBR_DEFINITIONS[1243], ENTRY_1243),
    NativeSubr::new(SUBR_DEFINITIONS[1244], ENTRY_1244),
    NativeSubr::new(SUBR_DEFINITIONS[1245], ENTRY_1245),
    NativeSubr::new(SUBR_DEFINITIONS[1246], ENTRY_1246),
    NativeSubr::new(SUBR_DEFINITIONS[1247], ENTRY_1247),
    NativeSubr::new(SUBR_DEFINITIONS[1248], ENTRY_1248),
    NativeSubr::new(SUBR_DEFINITIONS[1249], ENTRY_1249),
    NativeSubr::new(SUBR_DEFINITIONS[1250], ENTRY_1250),
    NativeSubr::new(SUBR_DEFINITIONS[1251], ENTRY_1251),
    NativeSubr::new(SUBR_DEFINITIONS[1252], ENTRY_1252),
    NativeSubr::new(SUBR_DEFINITIONS[1253], ENTRY_1253),
    NativeSubr::new(SUBR_DEFINITIONS[1254], ENTRY_1254),
    NativeSubr::new(SUBR_DEFINITIONS[1255], ENTRY_1255),
    NativeSubr::new(SUBR_DEFINITIONS[1256], ENTRY_1256),
    NativeSubr::new(SUBR_DEFINITIONS[1257], ENTRY_1257),
    NativeSubr::new(SUBR_DEFINITIONS[1258], ENTRY_1258),
    NativeSubr::new(SUBR_DEFINITIONS[1259], ENTRY_1259),
    NativeSubr::new(SUBR_DEFINITIONS[1260], ENTRY_1260),
    NativeSubr::new(SUBR_DEFINITIONS[1261], ENTRY_1261),
    NativeSubr::new(SUBR_DEFINITIONS[1262], ENTRY_1262),
    NativeSubr::new(SUBR_DEFINITIONS[1263], ENTRY_1263),
    NativeSubr::new(SUBR_DEFINITIONS[1264], ENTRY_1264),
    NativeSubr::new(SUBR_DEFINITIONS[1265], ENTRY_1265),
    NativeSubr::new(SUBR_DEFINITIONS[1266], ENTRY_1266),
    NativeSubr::new(SUBR_DEFINITIONS[1267], ENTRY_1267),
    NativeSubr::new(SUBR_DEFINITIONS[1268], ENTRY_1268),
    NativeSubr::new(SUBR_DEFINITIONS[1269], ENTRY_1269),
    NativeSubr::new(SUBR_DEFINITIONS[1270], ENTRY_1270),
    NativeSubr::new(SUBR_DEFINITIONS[1271], ENTRY_1271),
    NativeSubr::new(SUBR_DEFINITIONS[1272], ENTRY_1272),
    NativeSubr::new(SUBR_DEFINITIONS[1273], ENTRY_1273),
    NativeSubr::new(SUBR_DEFINITIONS[1274], ENTRY_1274),
    NativeSubr::new(SUBR_DEFINITIONS[1275], ENTRY_1275),
    NativeSubr::new(SUBR_DEFINITIONS[1276], ENTRY_1276),
    NativeSubr::new(SUBR_DEFINITIONS[1277], ENTRY_1277),
    NativeSubr::new(SUBR_DEFINITIONS[1278], ENTRY_1278),
    NativeSubr::new(SUBR_DEFINITIONS[1279], ENTRY_1279),
    NativeSubr::new(SUBR_DEFINITIONS[1280], ENTRY_1280),
    NativeSubr::new(SUBR_DEFINITIONS[1281], ENTRY_1281),
    NativeSubr::new(SUBR_DEFINITIONS[1282], ENTRY_1282),
    NativeSubr::new(SUBR_DEFINITIONS[1283], ENTRY_1283),
    NativeSubr::new(SUBR_DEFINITIONS[1284], ENTRY_1284),
    NativeSubr::new(SUBR_DEFINITIONS[1285], ENTRY_1285),
    NativeSubr::new(SUBR_DEFINITIONS[1286], ENTRY_1286),
    NativeSubr::new(SUBR_DEFINITIONS[1287], ENTRY_1287),
    NativeSubr::new(SUBR_DEFINITIONS[1288], ENTRY_1288),
    NativeSubr::new(SUBR_DEFINITIONS[1289], ENTRY_1289),
    NativeSubr::new(SUBR_DEFINITIONS[1290], ENTRY_1290),
    NativeSubr::new(SUBR_DEFINITIONS[1291], ENTRY_1291),
    NativeSubr::new(SUBR_DEFINITIONS[1292], ENTRY_1292),
    NativeSubr::new(SUBR_DEFINITIONS[1293], ENTRY_1293),
    NativeSubr::new(SUBR_DEFINITIONS[1294], ENTRY_1294),
    NativeSubr::new(SUBR_DEFINITIONS[1295], ENTRY_1295),
    NativeSubr::new(SUBR_DEFINITIONS[1296], ENTRY_1296),
    NativeSubr::new(SUBR_DEFINITIONS[1297], ENTRY_1297),
    NativeSubr::new(SUBR_DEFINITIONS[1298], ENTRY_1298),
    NativeSubr::new(SUBR_DEFINITIONS[1299], ENTRY_1299),
    NativeSubr::new(SUBR_DEFINITIONS[1300], ENTRY_1300),
    NativeSubr::new(SUBR_DEFINITIONS[1301], ENTRY_1301),
    NativeSubr::new(SUBR_DEFINITIONS[1302], ENTRY_1302),
    NativeSubr::new(SUBR_DEFINITIONS[1303], ENTRY_1303),
    NativeSubr::new(SUBR_DEFINITIONS[1304], ENTRY_1304),
    NativeSubr::new(SUBR_DEFINITIONS[1305], ENTRY_1305),
    NativeSubr::new(SUBR_DEFINITIONS[1306], ENTRY_1306),
    NativeSubr::new(SUBR_DEFINITIONS[1307], ENTRY_1307),
    NativeSubr::new(SUBR_DEFINITIONS[1308], ENTRY_1308),
    NativeSubr::new(SUBR_DEFINITIONS[1309], ENTRY_1309),
    NativeSubr::new(SUBR_DEFINITIONS[1310], ENTRY_1310),
    NativeSubr::new(SUBR_DEFINITIONS[1311], ENTRY_1311),
    NativeSubr::new(SUBR_DEFINITIONS[1312], ENTRY_1312),
    NativeSubr::new(SUBR_DEFINITIONS[1313], ENTRY_1313),
    NativeSubr::new(SUBR_DEFINITIONS[1314], ENTRY_1314),
    NativeSubr::new(SUBR_DEFINITIONS[1315], ENTRY_1315),
    NativeSubr::new(SUBR_DEFINITIONS[1316], ENTRY_1316),
    NativeSubr::new(SUBR_DEFINITIONS[1317], ENTRY_1317),
    NativeSubr::new(SUBR_DEFINITIONS[1318], ENTRY_1318),
    NativeSubr::new(SUBR_DEFINITIONS[1319], ENTRY_1319),
    NativeSubr::new(SUBR_DEFINITIONS[1320], ENTRY_1320),
    NativeSubr::new(SUBR_DEFINITIONS[1321], ENTRY_1321),
    NativeSubr::new(SUBR_DEFINITIONS[1322], ENTRY_1322),
    NativeSubr::new(SUBR_DEFINITIONS[1323], ENTRY_1323),
    NativeSubr::new(SUBR_DEFINITIONS[1324], ENTRY_1324),
    NativeSubr::new(SUBR_DEFINITIONS[1325], ENTRY_1325),
    NativeSubr::new(SUBR_DEFINITIONS[1326], ENTRY_1326),
    NativeSubr::new(SUBR_DEFINITIONS[1327], ENTRY_1327),
    NativeSubr::new(SUBR_DEFINITIONS[1328], ENTRY_1328),
    NativeSubr::new(SUBR_DEFINITIONS[1329], ENTRY_1329),
    NativeSubr::new(SUBR_DEFINITIONS[1330], ENTRY_1330),
    NativeSubr::new(SUBR_DEFINITIONS[1331], ENTRY_1331),
    NativeSubr::new(SUBR_DEFINITIONS[1332], ENTRY_1332),
    NativeSubr::new(SUBR_DEFINITIONS[1333], ENTRY_1333),
    NativeSubr::new(SUBR_DEFINITIONS[1334], ENTRY_1334),
    NativeSubr::new(SUBR_DEFINITIONS[1335], ENTRY_1335),
    NativeSubr::new(SUBR_DEFINITIONS[1336], ENTRY_1336),
    NativeSubr::new(SUBR_DEFINITIONS[1337], ENTRY_1337),
    NativeSubr::new(SUBR_DEFINITIONS[1338], ENTRY_1338),
    NativeSubr::new(SUBR_DEFINITIONS[1339], ENTRY_1339),
    NativeSubr::new(SUBR_DEFINITIONS[1340], ENTRY_1340),
    NativeSubr::new(SUBR_DEFINITIONS[1341], ENTRY_1341),
    NativeSubr::new(SUBR_DEFINITIONS[1342], ENTRY_1342),
    NativeSubr::new(SUBR_DEFINITIONS[1343], ENTRY_1343),
    NativeSubr::new(SUBR_DEFINITIONS[1344], ENTRY_1344),
    NativeSubr::new(SUBR_DEFINITIONS[1345], ENTRY_1345),
    NativeSubr::new(SUBR_DEFINITIONS[1346], ENTRY_1346),
    NativeSubr::new(SUBR_DEFINITIONS[1347], ENTRY_1347),
    NativeSubr::new(SUBR_DEFINITIONS[1348], ENTRY_1348),
    NativeSubr::new(SUBR_DEFINITIONS[1349], ENTRY_1349),
    NativeSubr::new(SUBR_DEFINITIONS[1350], ENTRY_1350),
    NativeSubr::new(SUBR_DEFINITIONS[1351], ENTRY_1351),
    NativeSubr::new(SUBR_DEFINITIONS[1352], ENTRY_1352),
    NativeSubr::new(SUBR_DEFINITIONS[1353], ENTRY_1353),
    NativeSubr::new(SUBR_DEFINITIONS[1354], ENTRY_1354),
    NativeSubr::new(SUBR_DEFINITIONS[1355], ENTRY_1355),
    NativeSubr::new(SUBR_DEFINITIONS[1356], ENTRY_1356),
    NativeSubr::new(SUBR_DEFINITIONS[1357], ENTRY_1357),
    NativeSubr::new(SUBR_DEFINITIONS[1358], ENTRY_1358),
    NativeSubr::new(SUBR_DEFINITIONS[1359], ENTRY_1359),
    NativeSubr::new(SUBR_DEFINITIONS[1360], ENTRY_1360),
    NativeSubr::new(SUBR_DEFINITIONS[1361], ENTRY_1361),
    NativeSubr::new(SUBR_DEFINITIONS[1362], ENTRY_1362),
    NativeSubr::new(SUBR_DEFINITIONS[1363], ENTRY_1363),
    NativeSubr::new(SUBR_DEFINITIONS[1364], ENTRY_1364),
    NativeSubr::new(SUBR_DEFINITIONS[1365], ENTRY_1365),
    NativeSubr::new(SUBR_DEFINITIONS[1366], ENTRY_1366),
    NativeSubr::new(SUBR_DEFINITIONS[1367], ENTRY_1367),
    NativeSubr::new(SUBR_DEFINITIONS[1368], ENTRY_1368),
    NativeSubr::new(SUBR_DEFINITIONS[1369], ENTRY_1369),
    NativeSubr::new(SUBR_DEFINITIONS[1370], ENTRY_1370),
    NativeSubr::new(SUBR_DEFINITIONS[1371], ENTRY_1371),
    NativeSubr::new(SUBR_DEFINITIONS[1372], ENTRY_1372),
    NativeSubr::new(SUBR_DEFINITIONS[1373], ENTRY_1373),
    NativeSubr::new(SUBR_DEFINITIONS[1374], ENTRY_1374),
    NativeSubr::new(SUBR_DEFINITIONS[1375], ENTRY_1375),
    NativeSubr::new(SUBR_DEFINITIONS[1376], ENTRY_1376),
    NativeSubr::new(SUBR_DEFINITIONS[1377], ENTRY_1377),
    NativeSubr::new(SUBR_DEFINITIONS[1378], ENTRY_1378),
    NativeSubr::new(SUBR_DEFINITIONS[1379], ENTRY_1379),
    NativeSubr::new(SUBR_DEFINITIONS[1380], ENTRY_1380),
    NativeSubr::new(SUBR_DEFINITIONS[1381], ENTRY_1381),
    NativeSubr::new(SUBR_DEFINITIONS[1382], ENTRY_1382),
    NativeSubr::new(SUBR_DEFINITIONS[1383], ENTRY_1383),
    NativeSubr::new(SUBR_DEFINITIONS[1384], ENTRY_1384),
    NativeSubr::new(SUBR_DEFINITIONS[1385], ENTRY_1385),
    NativeSubr::new(SUBR_DEFINITIONS[1386], ENTRY_1386),
    NativeSubr::new(SUBR_DEFINITIONS[1387], ENTRY_1387),
    NativeSubr::new(SUBR_DEFINITIONS[1388], ENTRY_1388),
    NativeSubr::new(SUBR_DEFINITIONS[1389], ENTRY_1389),
    NativeSubr::new(SUBR_DEFINITIONS[1390], ENTRY_1390),
    NativeSubr::new(SUBR_DEFINITIONS[1391], ENTRY_1391),
    NativeSubr::new(SUBR_DEFINITIONS[1392], ENTRY_1392),
    NativeSubr::new(SUBR_DEFINITIONS[1393], ENTRY_1393),
    NativeSubr::new(SUBR_DEFINITIONS[1394], ENTRY_1394),
    NativeSubr::new(SUBR_DEFINITIONS[1395], ENTRY_1395),
    NativeSubr::new(SUBR_DEFINITIONS[1396], ENTRY_1396),
    NativeSubr::new(SUBR_DEFINITIONS[1397], ENTRY_1397),
    NativeSubr::new(SUBR_DEFINITIONS[1398], ENTRY_1398),
    NativeSubr::new(SUBR_DEFINITIONS[1399], ENTRY_1399),
    NativeSubr::new(SUBR_DEFINITIONS[1400], ENTRY_1400),
    NativeSubr::new(SUBR_DEFINITIONS[1401], ENTRY_1401),
    NativeSubr::new(SUBR_DEFINITIONS[1402], ENTRY_1402),
    NativeSubr::new(SUBR_DEFINITIONS[1403], ENTRY_1403),
    NativeSubr::new(SUBR_DEFINITIONS[1404], ENTRY_1404),
    NativeSubr::new(SUBR_DEFINITIONS[1405], ENTRY_1405),
    NativeSubr::new(SUBR_DEFINITIONS[1406], ENTRY_1406),
    NativeSubr::new(SUBR_DEFINITIONS[1407], ENTRY_1407),
    NativeSubr::new(SUBR_DEFINITIONS[1408], ENTRY_1408),
    NativeSubr::new(SUBR_DEFINITIONS[1409], ENTRY_1409),
    NativeSubr::new(SUBR_DEFINITIONS[1410], ENTRY_1410),
    NativeSubr::new(SUBR_DEFINITIONS[1411], ENTRY_1411),
    NativeSubr::new(SUBR_DEFINITIONS[1412], ENTRY_1412),
    NativeSubr::new(SUBR_DEFINITIONS[1413], ENTRY_1413),
    NativeSubr::new(SUBR_DEFINITIONS[1414], ENTRY_1414),
    NativeSubr::new(SUBR_DEFINITIONS[1415], ENTRY_1415),
    NativeSubr::new(SUBR_DEFINITIONS[1416], ENTRY_1416),
    NativeSubr::new(SUBR_DEFINITIONS[1417], ENTRY_1417),
    NativeSubr::new(SUBR_DEFINITIONS[1418], ENTRY_1418),
    NativeSubr::new(SUBR_DEFINITIONS[1419], ENTRY_1419),
    NativeSubr::new(SUBR_DEFINITIONS[1420], ENTRY_1420),
    NativeSubr::new(SUBR_DEFINITIONS[1421], ENTRY_1421),
    NativeSubr::new(SUBR_DEFINITIONS[1422], ENTRY_1422),
    NativeSubr::new(SUBR_DEFINITIONS[1423], ENTRY_1423),
    NativeSubr::new(SUBR_DEFINITIONS[1424], ENTRY_1424),
    NativeSubr::new(SUBR_DEFINITIONS[1425], ENTRY_1425),
    NativeSubr::new(SUBR_DEFINITIONS[1426], ENTRY_1426),
    NativeSubr::new(SUBR_DEFINITIONS[1427], ENTRY_1427),
    NativeSubr::new(SUBR_DEFINITIONS[1428], ENTRY_1428),
    NativeSubr::new(SUBR_DEFINITIONS[1429], ENTRY_1429),
    NativeSubr::new(SUBR_DEFINITIONS[1430], ENTRY_1430),
    NativeSubr::new(SUBR_DEFINITIONS[1431], ENTRY_1431),
    NativeSubr::new(SUBR_DEFINITIONS[1432], ENTRY_1432),
    NativeSubr::new(SUBR_DEFINITIONS[1433], ENTRY_1433),
    NativeSubr::new(SUBR_DEFINITIONS[1434], ENTRY_1434),
    NativeSubr::new(SUBR_DEFINITIONS[1435], ENTRY_1435),
    NativeSubr::new(SUBR_DEFINITIONS[1436], ENTRY_1436),
    NativeSubr::new(SUBR_DEFINITIONS[1437], ENTRY_1437),
    NativeSubr::new(SUBR_DEFINITIONS[1438], ENTRY_1438),
    NativeSubr::new(SUBR_DEFINITIONS[1439], ENTRY_1439),
    NativeSubr::new(SUBR_DEFINITIONS[1440], ENTRY_1440),
    NativeSubr::new(SUBR_DEFINITIONS[1441], ENTRY_1441),
    NativeSubr::new(SUBR_DEFINITIONS[1442], ENTRY_1442),
    NativeSubr::new(SUBR_DEFINITIONS[1443], ENTRY_1443),
    NativeSubr::new(SUBR_DEFINITIONS[1444], ENTRY_1444),
    NativeSubr::new(SUBR_DEFINITIONS[1445], ENTRY_1445),
    NativeSubr::new(SUBR_DEFINITIONS[1446], ENTRY_1446),
    NativeSubr::new(SUBR_DEFINITIONS[1447], ENTRY_1447),
    NativeSubr::new(SUBR_DEFINITIONS[1448], ENTRY_1448),
    NativeSubr::new(SUBR_DEFINITIONS[1449], ENTRY_1449),
    NativeSubr::new(SUBR_DEFINITIONS[1450], ENTRY_1450),
    NativeSubr::new(SUBR_DEFINITIONS[1451], ENTRY_1451),
    NativeSubr::new(SUBR_DEFINITIONS[1452], ENTRY_1452),
    NativeSubr::new(SUBR_DEFINITIONS[1453], ENTRY_1453),
    NativeSubr::new(SUBR_DEFINITIONS[1454], ENTRY_1454),
];

// eval.c's Sbacktrace_eval: the index of its entry above.
pub(crate) const SBACKTRACE_EVAL: usize = 896;

// eval.c's Squote: the index of its entry above.
pub(crate) const SQUOTE: usize = 935;

// eval.c's Sfunction: the index of its entry above.
pub(crate) const SFUNCTION: usize = 934;

// data.c's Scar: the index of its entry above.
pub(crate) const SCAR: usize = 1322;

// data.c's Scdr: the index of its entry above.
pub(crate) const SCDR: usize = 1321;

// data.c's Stype_of: the index of its entry above.
pub(crate) const STYPE_OF: usize = 1358;

// data.c's Ssymbol_value: the index of its entry above.
pub(crate) const SSYMBOL_VALUE: usize = 1301;

// fns.c's Snreverse: the index of its entry above.
pub(crate) const SNREVERSE: usize = 1175;

// eval.c's Sfuncall: the index of its entry above.
pub(crate) const SFUNCALL: usize = 907;

// fns.c's Slength: the index of its entry above.
pub(crate) const SLENGTH: usize = 1216;

// data.c's Sfboundp: the index of its entry above.
pub(crate) const SFBOUNDP: usize = 1305;

// data.c's Saref: the index of its entry above.
pub(crate) const SAREF: usize = 1290;

// chartab.c's Schar_table_extra_slot: the index of its entry above.
pub(crate) const SCHAR_TABLE_EXTRA_SLOT: usize = 981;

// data.c's Saset: the index of its entry above.
pub(crate) const SASET: usize = 1289;

// eval.c's Sautoload_do_load: the index of its entry above.
pub(crate) const SAUTOLOAD_DO_LOAD: usize = 910;

// data.c's Ssymbol_function: the index of its entry above.
pub(crate) const SSYMBOL_FUNCTION: usize = 1316;

pub(crate) fn native_subr_address(index: usize) -> *mut std::ffi::c_void {
    NATIVE_SUBRS
        .get(index)
        .map_or(std::ptr::null_mut(), |subr| subr.function.cast_mut())
}

unsafe extern "C" fn native_subr_0000(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(0, 0, ENTRY_0000, nargs, args) }
}

unsafe extern "C" fn native_subr_0001(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1, 1, ENTRY_0001, nargs, args) }
}

unsafe extern "C" fn native_subr_0002(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(2, 1, ENTRY_0002, nargs, args) }
}

unsafe extern "C" fn native_subr_0003(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(3, 1, ENTRY_0003, nargs, args) }
}

extern "C" fn native_subr_0004() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(4, ENTRY_0004, [])
}

extern "C" fn native_subr_0005(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(5, ENTRY_0005, [arg_0, arg_1])
}

extern "C" fn native_subr_0006(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(6, ENTRY_0006, [arg_0, arg_1])
}

extern "C" fn native_subr_0007(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(7, ENTRY_0007, [arg_0, arg_1])
}

extern "C" fn native_subr_0008() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(8, ENTRY_0008, [])
}

extern "C" fn native_subr_0009() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(9, ENTRY_0009, [])
}

extern "C" fn native_subr_0010() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(10, ENTRY_0010, [])
}

extern "C" fn native_subr_0011() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(11, ENTRY_0011, [])
}

extern "C" fn native_subr_0012() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(12, ENTRY_0012, [])
}

extern "C" fn native_subr_0013() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(13, ENTRY_0013, [])
}

extern "C" fn native_subr_0014() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(14, ENTRY_0014, [])
}

extern "C" fn native_subr_0015(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(15, ENTRY_0015, [arg_0])
}

extern "C" fn native_subr_0016(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(16, ENTRY_0016, [arg_0, arg_1])
}

extern "C" fn native_subr_0017(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(17, ENTRY_0017, [arg_0])
}

extern "C" fn native_subr_0018(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(18, ENTRY_0018, [arg_0])
}

extern "C" fn native_subr_0019(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(19, ENTRY_0019, [arg_0])
}

extern "C" fn native_subr_0020(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(20, ENTRY_0020, [arg_0, arg_1])
}

extern "C" fn native_subr_0021(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(21, ENTRY_0021, [arg_0])
}

extern "C" fn native_subr_0022(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(22, ENTRY_0022, [arg_0, arg_1])
}

extern "C" fn native_subr_0023(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(23, ENTRY_0023, [arg_0])
}

extern "C" fn native_subr_0024(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(24, ENTRY_0024, [arg_0])
}

extern "C" fn native_subr_0025(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(25, ENTRY_0025, [arg_0])
}

extern "C" fn native_subr_0026(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(26, ENTRY_0026, [arg_0])
}

extern "C" fn native_subr_0027() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(27, ENTRY_0027, [])
}

extern "C" fn native_subr_0028(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(28, ENTRY_0028, [arg_0])
}

extern "C" fn native_subr_0029(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(29, ENTRY_0029, [arg_0])
}

extern "C" fn native_subr_0030(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(30, ENTRY_0030, [arg_0])
}

extern "C" fn native_subr_0031(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(31, ENTRY_0031, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0032(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(32, ENTRY_0032, [arg_0])
}

extern "C" fn native_subr_0033() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(33, ENTRY_0033, [])
}

extern "C" fn native_subr_0034(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(34, ENTRY_0034, [arg_0, arg_1])
}

extern "C" fn native_subr_0035() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(35, ENTRY_0035, [])
}

extern "C" fn native_subr_0036(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(36, ENTRY_0036, [arg_0])
}

extern "C" fn native_subr_0037(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(37, ENTRY_0037, [arg_0])
}

extern "C" fn native_subr_0038(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(38, ENTRY_0038, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0039() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(39, ENTRY_0039, [])
}

extern "C" fn native_subr_0040(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(40, ENTRY_0040, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0041(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(41, ENTRY_0041, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0042(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(42, ENTRY_0042, [arg_0, arg_1])
}

extern "C" fn native_subr_0043(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(43, ENTRY_0043, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0044() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(44, ENTRY_0044, [])
}

extern "C" fn native_subr_0045() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(45, ENTRY_0045, [])
}

extern "C" fn native_subr_0046() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(46, ENTRY_0046, [])
}

extern "C" fn native_subr_0047(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(47, ENTRY_0047, [arg_0])
}

extern "C" fn native_subr_0048(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(48, ENTRY_0048, [arg_0])
}

extern "C" fn native_subr_0049(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(49, ENTRY_0049, [arg_0])
}

extern "C" fn native_subr_0050(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(50, ENTRY_0050, [arg_0, arg_1])
}

extern "C" fn native_subr_0051(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(51, ENTRY_0051, [arg_0])
}

extern "C" fn native_subr_0052(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(52, ENTRY_0052, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0053(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(53, ENTRY_0053, [arg_0])
}

extern "C" fn native_subr_0054(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(54, ENTRY_0054, [arg_0])
}

extern "C" fn native_subr_0055(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(55, ENTRY_0055, [arg_0])
}

extern "C" fn native_subr_0056(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(56, ENTRY_0056, [arg_0, arg_1])
}

extern "C" fn native_subr_0057(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(57, ENTRY_0057, [arg_0])
}

extern "C" fn native_subr_0058(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(58, ENTRY_0058, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0059(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(59, ENTRY_0059, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0060(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(60, ENTRY_0060, [arg_0, arg_1])
}

extern "C" fn native_subr_0061() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(61, ENTRY_0061, [])
}

extern "C" fn native_subr_0062(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(62, ENTRY_0062, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0063(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(63, ENTRY_0063, [arg_0])
}

extern "C" fn native_subr_0064() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(64, ENTRY_0064, [])
}

extern "C" fn native_subr_0065(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(65, ENTRY_0065, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0066(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(66, ENTRY_0066, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0067(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(67, ENTRY_0067, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0068(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(68, ENTRY_0068, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0069(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(69, ENTRY_0069, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0070(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(70, ENTRY_0070, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0071() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(71, ENTRY_0071, [])
}

extern "C" fn native_subr_0072(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(72, ENTRY_0072, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0073(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(73, ENTRY_0073, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0074(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(74, ENTRY_0074, [arg_0, arg_1])
}

extern "C" fn native_subr_0075(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(75, ENTRY_0075, [arg_0, arg_1])
}

extern "C" fn native_subr_0076(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(76, ENTRY_0076, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0077(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(77, ENTRY_0077, [arg_0, arg_1])
}

extern "C" fn native_subr_0078(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(78, ENTRY_0078, [arg_0, arg_1])
}

extern "C" fn native_subr_0079(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(79, ENTRY_0079, [arg_0, arg_1])
}

extern "C" fn native_subr_0080(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(80, ENTRY_0080, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0081(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(81, ENTRY_0081, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0082(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(82, ENTRY_0082, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0083(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(83, ENTRY_0083, [arg_0])
}

extern "C" fn native_subr_0084() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(84, ENTRY_0084, [])
}

extern "C" fn native_subr_0085() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(85, ENTRY_0085, [])
}

extern "C" fn native_subr_0086() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(86, ENTRY_0086, [])
}

extern "C" fn native_subr_0087() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(87, ENTRY_0087, [])
}

extern "C" fn native_subr_0088(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(88, ENTRY_0088, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0089(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(89, ENTRY_0089, [arg_0, arg_1])
}

extern "C" fn native_subr_0090(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(90, ENTRY_0090, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0091(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(91, ENTRY_0091, [arg_0, arg_1])
}

extern "C" fn native_subr_0092(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(92, ENTRY_0092, [arg_0, arg_1])
}

extern "C" fn native_subr_0093() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(93, ENTRY_0093, [])
}

extern "C" fn native_subr_0094(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(94, ENTRY_0094, [arg_0, arg_1])
}

extern "C" fn native_subr_0095(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(95, ENTRY_0095, [arg_0])
}

extern "C" fn native_subr_0096() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(96, ENTRY_0096, [])
}

extern "C" fn native_subr_0097(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(97, ENTRY_0097, [arg_0])
}

extern "C" fn native_subr_0098(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(98, ENTRY_0098, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0099(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(99, ENTRY_0099, [arg_0, arg_1])
}

extern "C" fn native_subr_0100(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(100, ENTRY_0100, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0101(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(101, ENTRY_0101, [arg_0])
}

extern "C" fn native_subr_0102() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(102, ENTRY_0102, [])
}

extern "C" fn native_subr_0103(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(103, ENTRY_0103, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0104(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(104, ENTRY_0104, [arg_0])
}

extern "C" fn native_subr_0105(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(105, ENTRY_0105, [arg_0, arg_1])
}

extern "C" fn native_subr_0106() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(106, ENTRY_0106, [])
}

extern "C" fn native_subr_0107(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(107, ENTRY_0107, [arg_0])
}

extern "C" fn native_subr_0108(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(108, ENTRY_0108, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0109(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(109, ENTRY_0109, [arg_0])
}

extern "C" fn native_subr_0110(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(110, ENTRY_0110, [arg_0])
}

extern "C" fn native_subr_0111(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(111, ENTRY_0111, [arg_0, arg_1])
}

extern "C" fn native_subr_0112() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(112, ENTRY_0112, [])
}

extern "C" fn native_subr_0113(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(113, ENTRY_0113, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0114(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(114, ENTRY_0114, [arg_0])
}

extern "C" fn native_subr_0115(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(115, ENTRY_0115, [arg_0, arg_1])
}

extern "C" fn native_subr_0116(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(116, ENTRY_0116, [arg_0])
}

extern "C" fn native_subr_0117(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(117, ENTRY_0117, [arg_0])
}

extern "C" fn native_subr_0118(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(118, ENTRY_0118, [arg_0])
}

extern "C" fn native_subr_0119(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(119, ENTRY_0119, [arg_0])
}

extern "C" fn native_subr_0120(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(120, ENTRY_0120, [arg_0])
}

extern "C" fn native_subr_0121(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(121, ENTRY_0121, [arg_0])
}

extern "C" fn native_subr_0122(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(122, ENTRY_0122, [arg_0])
}

extern "C" fn native_subr_0123(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(123, ENTRY_0123, [arg_0])
}

extern "C" fn native_subr_0124(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(124, ENTRY_0124, [arg_0])
}

extern "C" fn native_subr_0125(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(125, ENTRY_0125, [arg_0])
}

extern "C" fn native_subr_0126(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(126, ENTRY_0126, [arg_0])
}

extern "C" fn native_subr_0127(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(127, ENTRY_0127, [arg_0])
}

extern "C" fn native_subr_0128(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(128, ENTRY_0128, [arg_0])
}

extern "C" fn native_subr_0129(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(129, ENTRY_0129, [arg_0])
}

extern "C" fn native_subr_0130(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(130, ENTRY_0130, [arg_0])
}

extern "C" fn native_subr_0131(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(131, ENTRY_0131, [arg_0])
}

extern "C" fn native_subr_0132(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(132, ENTRY_0132, [arg_0, arg_1])
}

extern "C" fn native_subr_0133(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(133, ENTRY_0133, [arg_0, arg_1])
}

extern "C" fn native_subr_0134(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(134, ENTRY_0134, [arg_0])
}

extern "C" fn native_subr_0135(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(135, ENTRY_0135, [arg_0])
}

extern "C" fn native_subr_0136(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(136, ENTRY_0136, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0137(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(137, ENTRY_0137, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0138(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(138, ENTRY_0138, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0139(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        139,
        ENTRY_0139,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0140(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(140, ENTRY_0140, [arg_0])
}

extern "C" fn native_subr_0141(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(141, ENTRY_0141, [arg_0])
}

extern "C" fn native_subr_0142() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(142, ENTRY_0142, [])
}

extern "C" fn native_subr_0143(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(143, ENTRY_0143, [arg_0, arg_1])
}

extern "C" fn native_subr_0144(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(144, ENTRY_0144, [arg_0, arg_1])
}

extern "C" fn native_subr_0145(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(145, ENTRY_0145, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0146(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(146, ENTRY_0146, [arg_0, arg_1])
}

extern "C" fn native_subr_0147(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(147, ENTRY_0147, [arg_0, arg_1])
}

extern "C" fn native_subr_0148(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(148, ENTRY_0148, [arg_0])
}

extern "C" fn native_subr_0149(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(149, ENTRY_0149, [arg_0, arg_1])
}

extern "C" fn native_subr_0150(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(150, ENTRY_0150, [arg_0, arg_1])
}

extern "C" fn native_subr_0151(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(151, ENTRY_0151, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0152(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(152, ENTRY_0152, [arg_0])
}

extern "C" fn native_subr_0153(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(153, ENTRY_0153, [arg_0, arg_1])
}

extern "C" fn native_subr_0154(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(154, ENTRY_0154, [arg_0])
}

extern "C" fn native_subr_0155(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(155, ENTRY_0155, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0156(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(156, ENTRY_0156, [arg_0, arg_1])
}

extern "C" fn native_subr_0157(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(157, ENTRY_0157, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0158(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(158, ENTRY_0158, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0159(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(159, ENTRY_0159, [arg_0])
}

extern "C" fn native_subr_0160(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(160, ENTRY_0160, [arg_0, arg_1])
}

extern "C" fn native_subr_0161(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(161, ENTRY_0161, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0162(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(162, ENTRY_0162, [arg_0, arg_1])
}

extern "C" fn native_subr_0163(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(163, ENTRY_0163, [arg_0, arg_1])
}

extern "C" fn native_subr_0164(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(164, ENTRY_0164, [arg_0, arg_1])
}

extern "C" fn native_subr_0165() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(165, ENTRY_0165, [])
}

extern "C" fn native_subr_0166(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(166, ENTRY_0166, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0167(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(167, ENTRY_0167, [arg_0, arg_1])
}

extern "C" fn native_subr_0168(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(168, ENTRY_0168, [arg_0])
}

extern "C" fn native_subr_0169(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(169, ENTRY_0169, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0170(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(170, ENTRY_0170, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0171(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(171, ENTRY_0171, [arg_0, arg_1])
}

extern "C" fn native_subr_0172(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(172, ENTRY_0172, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0173(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(173, 0, ENTRY_0173, nargs, args) }
}

extern "C" fn native_subr_0174(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(174, ENTRY_0174, [arg_0, arg_1])
}

extern "C" fn native_subr_0175() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(175, ENTRY_0175, [])
}

extern "C" fn native_subr_0176(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(176, ENTRY_0176, [arg_0])
}

extern "C" fn native_subr_0177() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(177, ENTRY_0177, [])
}

extern "C" fn native_subr_0178(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(178, ENTRY_0178, [arg_0])
}

extern "C" fn native_subr_0179(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(179, ENTRY_0179, [arg_0])
}

extern "C" fn native_subr_0180(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(180, ENTRY_0180, [arg_0])
}

extern "C" fn native_subr_0181(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(181, ENTRY_0181, [arg_0])
}

extern "C" fn native_subr_0182(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(182, ENTRY_0182, [arg_0, arg_1])
}

extern "C" fn native_subr_0183(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(183, ENTRY_0183, [arg_0, arg_1])
}

extern "C" fn native_subr_0184(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(184, ENTRY_0184, [arg_0])
}

extern "C" fn native_subr_0185(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(185, ENTRY_0185, [arg_0])
}

extern "C" fn native_subr_0186(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(186, ENTRY_0186, [arg_0])
}

extern "C" fn native_subr_0187(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(187, ENTRY_0187, [arg_0, arg_1])
}

extern "C" fn native_subr_0188(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(188, ENTRY_0188, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0189(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(189, ENTRY_0189, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0190(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(190, ENTRY_0190, [arg_0])
}

extern "C" fn native_subr_0191(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(191, ENTRY_0191, [arg_0])
}

extern "C" fn native_subr_0192(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(192, ENTRY_0192, [arg_0])
}

extern "C" fn native_subr_0193() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(193, ENTRY_0193, [])
}

extern "C" fn native_subr_0194(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(194, ENTRY_0194, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0195() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(195, ENTRY_0195, [])
}

extern "C" fn native_subr_0196(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(196, ENTRY_0196, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0197(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(197, ENTRY_0197, [arg_0])
}

extern "C" fn native_subr_0198(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(198, ENTRY_0198, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0199(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        199,
        ENTRY_0199,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0200(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(200, ENTRY_0200, [arg_0])
}

extern "C" fn native_subr_0201(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(201, ENTRY_0201, [arg_0])
}

extern "C" fn native_subr_0202(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(202, ENTRY_0202, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0203() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(203, ENTRY_0203, [])
}

extern "C" fn native_subr_0204(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(204, ENTRY_0204, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0205(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(205, ENTRY_0205, [arg_0, arg_1])
}

extern "C" fn native_subr_0206(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(206, ENTRY_0206, [arg_0, arg_1])
}

extern "C" fn native_subr_0207(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(207, ENTRY_0207, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0208(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(208, ENTRY_0208, [arg_0, arg_1])
}

extern "C" fn native_subr_0209(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(209, ENTRY_0209, [arg_0])
}

extern "C" fn native_subr_0210(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(210, ENTRY_0210, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0211(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(211, ENTRY_0211, [arg_0, arg_1])
}

extern "C" fn native_subr_0212(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(212, ENTRY_0212, [arg_0])
}

extern "C" fn native_subr_0213(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(213, ENTRY_0213, [arg_0, arg_1])
}

extern "C" fn native_subr_0214(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(214, ENTRY_0214, [arg_0])
}

extern "C" fn native_subr_0215(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(215, ENTRY_0215, [arg_0, arg_1])
}

extern "C" fn native_subr_0216(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(216, ENTRY_0216, [arg_0])
}

extern "C" fn native_subr_0217(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(217, ENTRY_0217, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0218(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(218, ENTRY_0218, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0219(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(219, ENTRY_0219, [arg_0])
}

extern "C" fn native_subr_0220(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(220, ENTRY_0220, [arg_0, arg_1])
}

extern "C" fn native_subr_0221(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(221, ENTRY_0221, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0222(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(222, ENTRY_0222, [arg_0, arg_1])
}

extern "C" fn native_subr_0223(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(223, ENTRY_0223, [arg_0])
}

extern "C" fn native_subr_0224(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(224, ENTRY_0224, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0225(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(225, ENTRY_0225, [arg_0])
}

extern "C" fn native_subr_0226(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(226, ENTRY_0226, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0227(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(227, ENTRY_0227, [arg_0])
}

extern "C" fn native_subr_0228(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(228, ENTRY_0228, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0229(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(229, ENTRY_0229, [arg_0])
}

extern "C" fn native_subr_0230(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(230, ENTRY_0230, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0231(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(231, ENTRY_0231, [arg_0])
}

extern "C" fn native_subr_0232(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(232, ENTRY_0232, [arg_0])
}

extern "C" fn native_subr_0233(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(233, ENTRY_0233, [arg_0])
}

extern "C" fn native_subr_0234(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(234, ENTRY_0234, [arg_0, arg_1])
}

extern "C" fn native_subr_0235(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(235, ENTRY_0235, [arg_0, arg_1])
}

extern "C" fn native_subr_0236(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(236, ENTRY_0236, [arg_0, arg_1])
}

extern "C" fn native_subr_0237() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(237, ENTRY_0237, [])
}

extern "C" fn native_subr_0238() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(238, ENTRY_0238, [])
}

extern "C" fn native_subr_0239(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(239, ENTRY_0239, [arg_0, arg_1])
}

extern "C" fn native_subr_0240(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(240, ENTRY_0240, [arg_0, arg_1])
}

extern "C" fn native_subr_0241(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(241, ENTRY_0241, [arg_0])
}

extern "C" fn native_subr_0242(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(242, ENTRY_0242, [arg_0])
}

extern "C" fn native_subr_0243(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(243, ENTRY_0243, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0244(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(244, ENTRY_0244, [arg_0])
}

extern "C" fn native_subr_0245(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(245, ENTRY_0245, [arg_0, arg_1])
}

extern "C" fn native_subr_0246(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(246, ENTRY_0246, [arg_0])
}

extern "C" fn native_subr_0247(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(247, ENTRY_0247, [arg_0])
}

extern "C" fn native_subr_0248(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(248, ENTRY_0248, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0249(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(249, ENTRY_0249, [arg_0])
}

extern "C" fn native_subr_0250(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(250, ENTRY_0250, [arg_0])
}

extern "C" fn native_subr_0251(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(251, ENTRY_0251, [arg_0, arg_1])
}

extern "C" fn native_subr_0252(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(252, ENTRY_0252, [arg_0, arg_1])
}

extern "C" fn native_subr_0253(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(253, ENTRY_0253, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0254(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(254, ENTRY_0254, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0255(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(255, ENTRY_0255, [arg_0, arg_1])
}

extern "C" fn native_subr_0256(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(256, ENTRY_0256, [arg_0])
}

extern "C" fn native_subr_0257(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(257, ENTRY_0257, [arg_0, arg_1])
}

extern "C" fn native_subr_0258(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(258, ENTRY_0258, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0259(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(259, ENTRY_0259, [arg_0])
}

extern "C" fn native_subr_0260(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(260, ENTRY_0260, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0261(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(261, ENTRY_0261, [arg_0, arg_1])
}

extern "C" fn native_subr_0262(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(262, ENTRY_0262, [arg_0, arg_1])
}

extern "C" fn native_subr_0263(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(263, ENTRY_0263, [arg_0])
}

extern "C" fn native_subr_0264(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(264, ENTRY_0264, [arg_0])
}

extern "C" fn native_subr_0265(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(265, ENTRY_0265, [arg_0])
}

extern "C" fn native_subr_0266(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(266, ENTRY_0266, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0267(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(267, ENTRY_0267, [arg_0, arg_1])
}

extern "C" fn native_subr_0268(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(268, ENTRY_0268, [arg_0])
}

extern "C" fn native_subr_0269(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(269, ENTRY_0269, [arg_0])
}

extern "C" fn native_subr_0270(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(270, ENTRY_0270, [arg_0])
}

extern "C" fn native_subr_0271(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(271, ENTRY_0271, [arg_0])
}

extern "C" fn native_subr_0272(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(272, ENTRY_0272, [arg_0])
}

extern "C" fn native_subr_0273(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(273, ENTRY_0273, [arg_0])
}

extern "C" fn native_subr_0274(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(274, ENTRY_0274, [arg_0])
}

extern "C" fn native_subr_0275(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(275, ENTRY_0275, [arg_0, arg_1])
}

extern "C" fn native_subr_0276(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(276, ENTRY_0276, [arg_0])
}

extern "C" fn native_subr_0277(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(277, ENTRY_0277, [arg_0, arg_1])
}

extern "C" fn native_subr_0278(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(278, ENTRY_0278, [arg_0, arg_1])
}

extern "C" fn native_subr_0279(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(279, ENTRY_0279, [arg_0, arg_1])
}

extern "C" fn native_subr_0280(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(280, ENTRY_0280, [arg_0, arg_1])
}

extern "C" fn native_subr_0281(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(281, ENTRY_0281, [arg_0, arg_1])
}

extern "C" fn native_subr_0282(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(282, ENTRY_0282, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0283(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(283, ENTRY_0283, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0284(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(284, ENTRY_0284, [arg_0])
}

extern "C" fn native_subr_0285(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(285, ENTRY_0285, [arg_0])
}

extern "C" fn native_subr_0286(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(286, ENTRY_0286, [arg_0])
}

extern "C" fn native_subr_0287(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(287, ENTRY_0287, [arg_0])
}

extern "C" fn native_subr_0288(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(288, ENTRY_0288, [arg_0])
}

extern "C" fn native_subr_0289(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(289, ENTRY_0289, [arg_0])
}

extern "C" fn native_subr_0290(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(290, ENTRY_0290, [arg_0])
}

extern "C" fn native_subr_0291(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(291, ENTRY_0291, [arg_0, arg_1])
}

extern "C" fn native_subr_0292(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(292, ENTRY_0292, [arg_0, arg_1])
}

extern "C" fn native_subr_0293(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(293, ENTRY_0293, [arg_0, arg_1])
}

extern "C" fn native_subr_0294(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(294, ENTRY_0294, [arg_0])
}

extern "C" fn native_subr_0295(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(295, ENTRY_0295, [arg_0])
}

extern "C" fn native_subr_0296(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(296, ENTRY_0296, [arg_0])
}

extern "C" fn native_subr_0297(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(297, ENTRY_0297, [arg_0])
}

extern "C" fn native_subr_0298(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(298, ENTRY_0298, [arg_0])
}

extern "C" fn native_subr_0299(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(299, ENTRY_0299, [arg_0])
}

extern "C" fn native_subr_0300(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(300, ENTRY_0300, [arg_0])
}

extern "C" fn native_subr_0301(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(301, ENTRY_0301, [arg_0, arg_1])
}

extern "C" fn native_subr_0302(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(302, ENTRY_0302, [arg_0])
}

extern "C" fn native_subr_0303(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(303, ENTRY_0303, [arg_0])
}

extern "C" fn native_subr_0304(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(304, ENTRY_0304, [arg_0])
}

extern "C" fn native_subr_0305(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(305, ENTRY_0305, [arg_0])
}

extern "C" fn native_subr_0306(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_window_top_child(306, arg_0)
}

extern "C" fn native_subr_0307(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(307, ENTRY_0307, [arg_0])
}

extern "C" fn native_subr_0308(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(308, ENTRY_0308, [arg_0])
}

extern "C" fn native_subr_0309(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_window_buffer(309, arg_0)
}

extern "C" fn native_subr_0310(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(310, ENTRY_0310, [arg_0, arg_1])
}

extern "C" fn native_subr_0311(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(311, ENTRY_0311, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0312(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(312, ENTRY_0312, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0313(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(313, ENTRY_0313, [arg_0])
}

extern "C" fn native_subr_0314(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(314, ENTRY_0314, [arg_0])
}

extern "C" fn native_subr_0315(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(315, ENTRY_0315, [arg_0])
}

extern "C" fn native_subr_0316(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(316, ENTRY_0316, [arg_0])
}

extern "C" fn native_subr_0317(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_window_frame(317, arg_0)
}

extern "C" fn native_subr_0318(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(318, ENTRY_0318, [arg_0])
}

extern "C" fn native_subr_0319(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(319, ENTRY_0319, [arg_0])
}

extern "C" fn native_subr_0320(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(320, ENTRY_0320, [arg_0])
}

extern "C" fn native_subr_0321(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(321, ENTRY_0321, [arg_0])
}

extern "C" fn native_subr_0322(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(322, ENTRY_0322, [arg_0])
}

extern "C" fn native_subr_0323() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(323, ENTRY_0323, [])
}

extern "C" fn native_subr_0325(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(325, ENTRY_0325, [arg_0])
}

extern "C" fn native_subr_0326() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(326, ENTRY_0326, [])
}

extern "C" fn native_subr_0327(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(327, ENTRY_0327, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0328(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(328, ENTRY_0328, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0329(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(329, ENTRY_0329, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0330(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(330, ENTRY_0330, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0331(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(331, ENTRY_0331, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0332(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(332, ENTRY_0332, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0333(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(333, ENTRY_0333, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0334(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(334, ENTRY_0334, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0335(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(335, ENTRY_0335, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0336(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(336, ENTRY_0336, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0337(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(337, ENTRY_0337, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0338(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(338, ENTRY_0338, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0339(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(339, ENTRY_0339, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0340(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(340, ENTRY_0340, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0341(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(341, ENTRY_0341, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0342(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(342, ENTRY_0342, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0343(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(343, ENTRY_0343, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0344(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(344, ENTRY_0344, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0345(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(345, ENTRY_0345, [arg_0, arg_1])
}

extern "C" fn native_subr_0346(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(346, ENTRY_0346, [arg_0, arg_1])
}

extern "C" fn native_subr_0347(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(347, ENTRY_0347, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0348(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(348, ENTRY_0348, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0349(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(349, ENTRY_0349, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0350(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(350, ENTRY_0350, [arg_0, arg_1])
}

extern "C" fn native_subr_0351(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(351, ENTRY_0351, [arg_0])
}

extern "C" fn native_subr_0352() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(352, ENTRY_0352, [])
}

extern "C" fn native_subr_0353(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(353, ENTRY_0353, [arg_0])
}

extern "C" fn native_subr_0354(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(354, ENTRY_0354, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0355(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(355, ENTRY_0355, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0356(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(356, ENTRY_0356, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0357(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(357, ENTRY_0357, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0358(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(358, ENTRY_0358, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0359(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(359, ENTRY_0359, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0360(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(360, ENTRY_0360, [arg_0])
}

extern "C" fn native_subr_0361(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(361, ENTRY_0361, [arg_0])
}

extern "C" fn native_subr_0362(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(362, ENTRY_0362, [arg_0, arg_1])
}

extern "C" fn native_subr_0363(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(363, ENTRY_0363, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0364(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(364, ENTRY_0364, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0365(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(365, ENTRY_0365, [arg_0, arg_1])
}

extern "C" fn native_subr_0366(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(366, ENTRY_0366, [arg_0, arg_1])
}

extern "C" fn native_subr_0367(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(367, ENTRY_0367, [arg_0, arg_1])
}

extern "C" fn native_subr_0368(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(368, ENTRY_0368, [arg_0, arg_1])
}

extern "C" fn native_subr_0369(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(369, ENTRY_0369, [arg_0, arg_1])
}

extern "C" fn native_subr_0370(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(370, ENTRY_0370, [arg_0, arg_1])
}

extern "C" fn native_subr_0371(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(371, ENTRY_0371, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0372(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(372, ENTRY_0372, [arg_0])
}

extern "C" fn native_subr_0373(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(373, ENTRY_0373, [arg_0])
}

extern "C" fn native_subr_0374(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(374, ENTRY_0374, [arg_0])
}

extern "C" fn native_subr_0375(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(375, ENTRY_0375, [arg_0])
}

extern "C" fn native_subr_0376(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(376, ENTRY_0376, [arg_0])
}

extern "C" fn native_subr_0377(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(377, ENTRY_0377, [arg_0, arg_1])
}

extern "C" fn native_subr_0378(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(378, ENTRY_0378, [arg_0, arg_1])
}

extern "C" fn native_subr_0379(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(379, ENTRY_0379, [arg_0])
}

extern "C" fn native_subr_0380(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(380, ENTRY_0380, [arg_0])
}

extern "C" fn native_subr_0381(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(381, ENTRY_0381, [arg_0, arg_1])
}

extern "C" fn native_subr_0382(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(382, ENTRY_0382, [arg_0])
}

extern "C" fn native_subr_0383(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(383, ENTRY_0383, [arg_0])
}

extern "C" fn native_subr_0384(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(384, ENTRY_0384, [arg_0])
}

extern "C" fn native_subr_0385(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(385, ENTRY_0385, [arg_0])
}

extern "C" fn native_subr_0386(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(386, ENTRY_0386, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0387(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(387, ENTRY_0387, [arg_0])
}

extern "C" fn native_subr_0388(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(388, ENTRY_0388, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0389(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(389, ENTRY_0389, [arg_0])
}

extern "C" fn native_subr_0390(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(390, ENTRY_0390, [arg_0])
}

extern "C" fn native_subr_0391(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(391, ENTRY_0391, [arg_0])
}

extern "C" fn native_subr_0392(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(392, ENTRY_0392, [arg_0])
}

extern "C" fn native_subr_0393(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(393, ENTRY_0393, [arg_0])
}

extern "C" fn native_subr_0394(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(394, ENTRY_0394, [arg_0])
}

extern "C" fn native_subr_0395(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(395, ENTRY_0395, [arg_0])
}

extern "C" fn native_subr_0396(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(396, ENTRY_0396, [arg_0])
}

extern "C" fn native_subr_0397(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(397, ENTRY_0397, [arg_0, arg_1])
}

extern "C" fn native_subr_0398(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(398, ENTRY_0398, [arg_0])
}

extern "C" fn native_subr_0399() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(399, ENTRY_0399, [])
}

extern "C" fn native_subr_0400(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(400, ENTRY_0400, [arg_0])
}

extern "C" fn native_subr_0401(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(401, ENTRY_0401, [arg_0, arg_1])
}

extern "C" fn native_subr_0402(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(402, ENTRY_0402, [arg_0])
}

extern "C" fn native_subr_0403(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(403, ENTRY_0403, [arg_0])
}

extern "C" fn native_subr_0404(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(404, ENTRY_0404, [arg_0])
}

extern "C" fn native_subr_0405(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(405, ENTRY_0405, [arg_0])
}

extern "C" fn native_subr_0406(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(406, ENTRY_0406, [arg_0])
}

extern "C" fn native_subr_0407(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(407, ENTRY_0407, [arg_0])
}

extern "C" fn native_subr_0408(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(408, ENTRY_0408, [arg_0])
}

extern "C" fn native_subr_0409(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(409, ENTRY_0409, [arg_0])
}

extern "C" fn native_subr_0410(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(410, ENTRY_0410, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0411(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(411, ENTRY_0411, [arg_0, arg_1])
}

extern "C" fn native_subr_0412(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(412, ENTRY_0412, [arg_0])
}

extern "C" fn native_subr_0413(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(413, ENTRY_0413, [arg_0])
}

extern "C" fn native_subr_0414() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(414, ENTRY_0414, [])
}

extern "C" fn native_subr_0415(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(415, ENTRY_0415, [arg_0])
}

extern "C" fn native_subr_0416(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(416, ENTRY_0416, [arg_0])
}

extern "C" fn native_subr_0417(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(417, ENTRY_0417, [arg_0, arg_1])
}

extern "C" fn native_subr_0418(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(418, ENTRY_0418, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0419() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(419, ENTRY_0419, [])
}

extern "C" fn native_subr_0420(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(420, ENTRY_0420, [arg_0, arg_1])
}

extern "C" fn native_subr_0421(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(421, ENTRY_0421, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0422(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(422, ENTRY_0422, [arg_0])
}

extern "C" fn native_subr_0423(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(423, ENTRY_0423, [arg_0, arg_1])
}

extern "C" fn native_subr_0424(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(424, ENTRY_0424, [arg_0, arg_1])
}

extern "C" fn native_subr_0425(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(425, ENTRY_0425, [arg_0, arg_1])
}

extern "C" fn native_subr_0426(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(426, ENTRY_0426, [arg_0, arg_1])
}

extern "C" fn native_subr_0427(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(427, ENTRY_0427, [arg_0])
}

extern "C" fn native_subr_0428(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(428, ENTRY_0428, [arg_0])
}

extern "C" fn native_subr_0429(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(429, ENTRY_0429, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0430(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(430, ENTRY_0430, [arg_0])
}

extern "C" fn native_subr_0431(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(431, ENTRY_0431, [arg_0])
}

extern "C" fn native_subr_0432(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(432, ENTRY_0432, [arg_0])
}

extern "C" fn native_subr_0433(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(433, ENTRY_0433, [arg_0])
}

extern "C" fn native_subr_0434(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(434, ENTRY_0434, [arg_0])
}

extern "C" fn native_subr_0435(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(435, ENTRY_0435, [arg_0])
}

extern "C" fn native_subr_0436() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(436, ENTRY_0436, [])
}

extern "C" fn native_subr_0437() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(437, ENTRY_0437, [])
}

extern "C" fn native_subr_0438(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(438, ENTRY_0438, [arg_0])
}

extern "C" fn native_subr_0439(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(439, ENTRY_0439, [arg_0])
}

extern "C" fn native_subr_0440(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(440, ENTRY_0440, [arg_0])
}

extern "C" fn native_subr_0441(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(441, ENTRY_0441, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0442(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(442, ENTRY_0442, [arg_0])
}

extern "C" fn native_subr_0443(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(443, ENTRY_0443, [arg_0, arg_1])
}

extern "C" fn native_subr_0444(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(444, ENTRY_0444, [arg_0])
}

extern "C" fn native_subr_0445(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(445, ENTRY_0445, [arg_0, arg_1])
}

extern "C" fn native_subr_0446(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(446, ENTRY_0446, [arg_0])
}

extern "C" fn native_subr_0447(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(447, ENTRY_0447, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0448(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(448, ENTRY_0448, [arg_0])
}

extern "C" fn native_subr_0449(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(449, ENTRY_0449, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0450(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(450, ENTRY_0450, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0451(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(451, ENTRY_0451, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0452(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(452, ENTRY_0452, [arg_0])
}

extern "C" fn native_subr_0453(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(453, ENTRY_0453, [arg_0])
}

extern "C" fn native_subr_0454(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(454, ENTRY_0454, [arg_0])
}

extern "C" fn native_subr_0455(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(455, ENTRY_0455, [arg_0])
}

extern "C" fn native_subr_0456(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(456, ENTRY_0456, [arg_0])
}

extern "C" fn native_subr_0457(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(457, ENTRY_0457, [arg_0])
}

extern "C" fn native_subr_0458(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(458, ENTRY_0458, [arg_0])
}

extern "C" fn native_subr_0459(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(459, ENTRY_0459, [arg_0])
}

extern "C" fn native_subr_0460(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(460, ENTRY_0460, [arg_0])
}

extern "C" fn native_subr_0461(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(461, ENTRY_0461, [arg_0])
}

extern "C" fn native_subr_0462(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(462, ENTRY_0462, [arg_0])
}

extern "C" fn native_subr_0463(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(463, ENTRY_0463, [arg_0])
}

extern "C" fn native_subr_0464(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(464, ENTRY_0464, [arg_0])
}

extern "C" fn native_subr_0465(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(465, ENTRY_0465, [arg_0])
}

extern "C" fn native_subr_0466(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(466, ENTRY_0466, [arg_0])
}

extern "C" fn native_subr_0467(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(467, ENTRY_0467, [arg_0])
}

extern "C" fn native_subr_0468(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(468, ENTRY_0468, [arg_0])
}

extern "C" fn native_subr_0469(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(469, ENTRY_0469, [arg_0])
}

extern "C" fn native_subr_0470(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(470, ENTRY_0470, [arg_0, arg_1])
}

extern "C" fn native_subr_0471(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(471, ENTRY_0471, [arg_0, arg_1])
}

extern "C" fn native_subr_0472(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(472, ENTRY_0472, [arg_0])
}

extern "C" fn native_subr_0473(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(473, ENTRY_0473, [arg_0])
}

extern "C" fn native_subr_0474(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(474, ENTRY_0474, [arg_0, arg_1])
}

extern "C" fn native_subr_0475(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(475, ENTRY_0475, [arg_0, arg_1])
}

extern "C" fn native_subr_0476(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(476, ENTRY_0476, [arg_0, arg_1])
}

extern "C" fn native_subr_0477(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(477, ENTRY_0477, [arg_0])
}

extern "C" fn native_subr_0478(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(478, ENTRY_0478, [arg_0])
}

extern "C" fn native_subr_0479() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(479, ENTRY_0479, [])
}

extern "C" fn native_subr_0480(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(480, ENTRY_0480, [arg_0])
}

extern "C" fn native_subr_0481(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(481, ENTRY_0481, [arg_0])
}

extern "C" fn native_subr_0482(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(482, ENTRY_0482, [arg_0, arg_1])
}

extern "C" fn native_subr_0483(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(483, ENTRY_0483, [arg_0])
}

extern "C" fn native_subr_0484(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(484, ENTRY_0484, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0485(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(485, ENTRY_0485, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0486() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(486, ENTRY_0486, [])
}

extern "C" fn native_subr_0487() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(487, ENTRY_0487, [])
}

extern "C" fn native_subr_0488(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(488, ENTRY_0488, [arg_0, arg_1])
}

extern "C" fn native_subr_0489() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(489, ENTRY_0489, [])
}

extern "C" fn native_subr_0490(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(490, ENTRY_0490, [arg_0, arg_1])
}

extern "C" fn native_subr_0491(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(491, ENTRY_0491, [arg_0, arg_1])
}

extern "C" fn native_subr_0492(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(492, ENTRY_0492, [arg_0, arg_1])
}

extern "C" fn native_subr_0493(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(493, ENTRY_0493, [arg_0])
}

extern "C" fn native_subr_0494() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(494, ENTRY_0494, [])
}

extern "C" fn native_subr_0495() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(495, ENTRY_0495, [])
}

extern "C" fn native_subr_0497(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(497, ENTRY_0497, [arg_0])
}

extern "C" fn native_subr_0498(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(498, ENTRY_0498, [arg_0, arg_1])
}

extern "C" fn native_subr_0499(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(499, ENTRY_0499, [arg_0])
}

extern "C" fn native_subr_0500(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(500, ENTRY_0500, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0501(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(501, ENTRY_0501, [arg_0])
}

extern "C" fn native_subr_0502(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(502, ENTRY_0502, [arg_0])
}

extern "C" fn native_subr_0503(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(503, ENTRY_0503, [arg_0])
}

extern "C" fn native_subr_0504(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(504, ENTRY_0504, [arg_0])
}

extern "C" fn native_subr_0505(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(505, ENTRY_0505, [arg_0, arg_1])
}

extern "C" fn native_subr_0506(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(506, ENTRY_0506, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0507(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(507, 1, ENTRY_0507, nargs, args) }
}

extern "C" fn native_subr_0508(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(508, ENTRY_0508, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0509(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(509, ENTRY_0509, [arg_0])
}

extern "C" fn native_subr_0510(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(510, ENTRY_0510, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0511(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(511, ENTRY_0511, [arg_0, arg_1])
}

extern "C" fn native_subr_0512(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(512, ENTRY_0512, [arg_0, arg_1])
}

extern "C" fn native_subr_0513(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(513, ENTRY_0513, [arg_0, arg_1])
}

extern "C" fn native_subr_0514(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(514, ENTRY_0514, [arg_0, arg_1])
}

extern "C" fn native_subr_0515(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(515, ENTRY_0515, [arg_0, arg_1])
}

extern "C" fn native_subr_0516() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(516, ENTRY_0516, [])
}

extern "C" fn native_subr_0517() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(517, ENTRY_0517, [])
}

extern "C" fn native_subr_0518() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(518, ENTRY_0518, [])
}

extern "C" fn native_subr_0519(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(519, ENTRY_0519, [arg_0, arg_1])
}

extern "C" fn native_subr_0520(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(520, ENTRY_0520, [arg_0])
}

extern "C" fn native_subr_0521(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(521, ENTRY_0521, [arg_0])
}

extern "C" fn native_subr_0522(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(522, ENTRY_0522, [arg_0])
}

extern "C" fn native_subr_0523(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(523, ENTRY_0523, [arg_0, arg_1])
}

extern "C" fn native_subr_0524(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(524, ENTRY_0524, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0525(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(525, ENTRY_0525, [arg_0])
}

extern "C" fn native_subr_0526(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(526, ENTRY_0526, [arg_0])
}

extern "C" fn native_subr_0527(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(527, ENTRY_0527, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0528(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(528, ENTRY_0528, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0529(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(529, ENTRY_0529, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0530(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(530, ENTRY_0530, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0531(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(531, ENTRY_0531, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0532(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(532, ENTRY_0532, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0533(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(533, ENTRY_0533, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0534(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(534, ENTRY_0534, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0535(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(535, ENTRY_0535, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0536(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(536, ENTRY_0536, [arg_0, arg_1])
}

extern "C" fn native_subr_0537(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(537, ENTRY_0537, [arg_0, arg_1])
}

extern "C" fn native_subr_0538() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(538, ENTRY_0538, [])
}

extern "C" fn native_subr_0539(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(539, ENTRY_0539, [arg_0])
}

extern "C" fn native_subr_0540(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(540, ENTRY_0540, [arg_0])
}

extern "C" fn native_subr_0541() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(541, ENTRY_0541, [])
}

extern "C" fn native_subr_0542(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(542, ENTRY_0542, [arg_0])
}

extern "C" fn native_subr_0543(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(543, ENTRY_0543, [arg_0])
}

extern "C" fn native_subr_0544(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(544, ENTRY_0544, [arg_0])
}

extern "C" fn native_subr_0545(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(545, ENTRY_0545, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0546(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(546, ENTRY_0546, [arg_0, arg_1])
}

extern "C" fn native_subr_0547(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(547, ENTRY_0547, [arg_0, arg_1])
}

extern "C" fn native_subr_0548(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(548, ENTRY_0548, [arg_0])
}

extern "C" fn native_subr_0549() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(549, ENTRY_0549, [])
}

extern "C" fn native_subr_0550(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(550, ENTRY_0550, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0551(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(551, ENTRY_0551, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0552(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(552, ENTRY_0552, [arg_0])
}

extern "C" fn native_subr_0553(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(553, ENTRY_0553, [arg_0])
}

extern "C" fn native_subr_0554(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(554, ENTRY_0554, [arg_0, arg_1])
}

extern "C" fn native_subr_0555(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(555, ENTRY_0555, [arg_0, arg_1])
}

extern "C" fn native_subr_0556(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(556, ENTRY_0556, [arg_0, arg_1])
}

extern "C" fn native_subr_0557(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(557, ENTRY_0557, [arg_0, arg_1])
}

extern "C" fn native_subr_0558(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(558, ENTRY_0558, [arg_0, arg_1])
}

extern "C" fn native_subr_0559(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(559, ENTRY_0559, [arg_0, arg_1])
}

extern "C" fn native_subr_0560(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(560, ENTRY_0560, [arg_0, arg_1])
}

extern "C" fn native_subr_0561(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(561, ENTRY_0561, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0562(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(562, ENTRY_0562, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0563(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(563, ENTRY_0563, [arg_0, arg_1])
}

extern "C" fn native_subr_0564(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(564, ENTRY_0564, [arg_0])
}

extern "C" fn native_subr_0565(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(565, ENTRY_0565, [arg_0])
}

extern "C" fn native_subr_0566(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(566, ENTRY_0566, [arg_0, arg_1])
}

extern "C" fn native_subr_0567(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(567, ENTRY_0567, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0568(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(568, ENTRY_0568, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0569(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(569, 0, ENTRY_0569, nargs, args) }
}

extern "C" fn native_subr_0570(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(570, ENTRY_0570, [arg_0, arg_1, arg_2, arg_3])
}

unsafe extern "C" fn native_subr_0571(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(571, 0, ENTRY_0571, nargs, args) }
}

unsafe extern "C" fn native_subr_0572(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(572, 0, ENTRY_0572, nargs, args) }
}

unsafe extern "C" fn native_subr_0573(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(573, 0, ENTRY_0573, nargs, args) }
}

unsafe extern "C" fn native_subr_0574(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(574, 0, ENTRY_0574, nargs, args) }
}

extern "C" fn native_subr_0575() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(575, ENTRY_0575, [])
}

extern "C" fn native_subr_0576(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(576, ENTRY_0576, [arg_0, arg_1])
}

extern "C" fn native_subr_0577(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(577, ENTRY_0577, [arg_0])
}

extern "C" fn native_subr_0578(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(578, ENTRY_0578, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0579(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(579, ENTRY_0579, [arg_0])
}

extern "C" fn native_subr_0580(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(580, ENTRY_0580, [arg_0, arg_1])
}

extern "C" fn native_subr_0581(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(581, ENTRY_0581, [arg_0, arg_1])
}

extern "C" fn native_subr_0582(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(582, ENTRY_0582, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0583(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(583, ENTRY_0583, [arg_0])
}

extern "C" fn native_subr_0584(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(584, ENTRY_0584, [arg_0, arg_1])
}

extern "C" fn native_subr_0585(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(585, ENTRY_0585, [arg_0])
}

extern "C" fn native_subr_0586(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(586, ENTRY_0586, [arg_0, arg_1])
}

extern "C" fn native_subr_0587(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(587, ENTRY_0587, [arg_0])
}

extern "C" fn native_subr_0588(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(588, ENTRY_0588, [arg_0, arg_1])
}

extern "C" fn native_subr_0589(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(589, ENTRY_0589, [arg_0])
}

extern "C" fn native_subr_0590(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(590, ENTRY_0590, [arg_0])
}

extern "C" fn native_subr_0591(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(591, ENTRY_0591, [arg_0, arg_1])
}

extern "C" fn native_subr_0592(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(592, ENTRY_0592, [arg_0])
}

extern "C" fn native_subr_0593(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(593, ENTRY_0593, [arg_0, arg_1])
}

extern "C" fn native_subr_0594(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(594, ENTRY_0594, [arg_0])
}

extern "C" fn native_subr_0595(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(595, ENTRY_0595, [arg_0])
}

extern "C" fn native_subr_0596(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(596, ENTRY_0596, [arg_0])
}

extern "C" fn native_subr_0597(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(597, ENTRY_0597, [arg_0])
}

extern "C" fn native_subr_0598(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(598, ENTRY_0598, [arg_0])
}

extern "C" fn native_subr_0599(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(599, ENTRY_0599, [arg_0])
}

extern "C" fn native_subr_0600(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(600, ENTRY_0600, [arg_0])
}

extern "C" fn native_subr_0601(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
    arg_7: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        601,
        ENTRY_0601,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6, arg_7],
    )
}

extern "C" fn native_subr_0602(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(602, ENTRY_0602, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0603(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(603, ENTRY_0603, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0604(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(604, ENTRY_0604, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0605(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(605, ENTRY_0605, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0606() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(606, ENTRY_0606, [])
}

extern "C" fn native_subr_0607() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(607, ENTRY_0607, [])
}

extern "C" fn native_subr_0608() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(608, ENTRY_0608, [])
}

extern "C" fn native_subr_0609() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(609, ENTRY_0609, [])
}

extern "C" fn native_subr_0610(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(610, ENTRY_0610, [arg_0])
}

extern "C" fn native_subr_0611(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(611, ENTRY_0611, [arg_0])
}

extern "C" fn native_subr_0612(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(612, ENTRY_0612, [arg_0, arg_1])
}

extern "C" fn native_subr_0613() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(613, ENTRY_0613, [])
}

extern "C" fn native_subr_0614() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(614, ENTRY_0614, [])
}

extern "C" fn native_subr_0615(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(615, ENTRY_0615, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0616(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(616, ENTRY_0616, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0617(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(617, ENTRY_0617, [arg_0, arg_1])
}

extern "C" fn native_subr_0618(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(618, ENTRY_0618, [arg_0, arg_1])
}

extern "C" fn native_subr_0619(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(619, ENTRY_0619, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0620(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        620,
        ENTRY_0620,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0621(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(621, ENTRY_0621, [arg_0])
}

extern "C" fn native_subr_0622() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(622, ENTRY_0622, [])
}

extern "C" fn native_subr_0623(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(623, ENTRY_0623, [arg_0, arg_1])
}

extern "C" fn native_subr_0624(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(624, ENTRY_0624, [arg_0])
}

extern "C" fn native_subr_0625(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(625, ENTRY_0625, [arg_0, arg_1])
}

extern "C" fn native_subr_0626(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(626, ENTRY_0626, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0627(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(627, ENTRY_0627, [arg_0])
}

extern "C" fn native_subr_0628(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(628, ENTRY_0628, [arg_0])
}

extern "C" fn native_subr_0629(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(629, ENTRY_0629, [arg_0])
}

extern "C" fn native_subr_0630(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(630, ENTRY_0630, [arg_0])
}

extern "C" fn native_subr_0631() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(631, ENTRY_0631, [])
}

extern "C" fn native_subr_0632(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(632, ENTRY_0632, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0633(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(633, ENTRY_0633, [arg_0, arg_1])
}

extern "C" fn native_subr_0634(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(634, ENTRY_0634, [arg_0, arg_1])
}

extern "C" fn native_subr_0635(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(635, ENTRY_0635, [arg_0, arg_1])
}

extern "C" fn native_subr_0636() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(636, ENTRY_0636, [])
}

extern "C" fn native_subr_0637(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        637,
        ENTRY_0637,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0638(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(638, ENTRY_0638, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0639(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(639, ENTRY_0639, [arg_0])
}

extern "C" fn native_subr_0640(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(640, ENTRY_0640, [arg_0, arg_1])
}

extern "C" fn native_subr_0641() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(641, ENTRY_0641, [])
}

extern "C" fn native_subr_0642(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(642, ENTRY_0642, [arg_0, arg_1])
}

extern "C" fn native_subr_0643() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(643, ENTRY_0643, [])
}

extern "C" fn native_subr_0644(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(644, ENTRY_0644, [arg_0])
}

extern "C" fn native_subr_0645() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(645, ENTRY_0645, [])
}

extern "C" fn native_subr_0646(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(646, ENTRY_0646, [arg_0])
}

extern "C" fn native_subr_0647(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(647, ENTRY_0647, [arg_0])
}

extern "C" fn native_subr_0648(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(648, ENTRY_0648, [arg_0])
}

extern "C" fn native_subr_0649() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(649, ENTRY_0649, [])
}

extern "C" fn native_subr_0650() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(650, ENTRY_0650, [])
}

extern "C" fn native_subr_0651() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(651, ENTRY_0651, [])
}

extern "C" fn native_subr_0652() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(652, ENTRY_0652, [])
}

extern "C" fn native_subr_0653(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(653, ENTRY_0653, [arg_0, arg_1])
}

extern "C" fn native_subr_0654(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(654, ENTRY_0654, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0655(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(655, &[args])
}

extern "C" fn native_subr_0656(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(656, ENTRY_0656, [arg_0])
}

extern "C" fn native_subr_0657(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(657, ENTRY_0657, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0658(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(658, ENTRY_0658, [arg_0, arg_1])
}

extern "C" fn native_subr_0659() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(659, ENTRY_0659, [])
}

extern "C" fn native_subr_0660(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(660, ENTRY_0660, [arg_0, arg_1])
}

extern "C" fn native_subr_0661(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(661, ENTRY_0661, [arg_0, arg_1])
}

extern "C" fn native_subr_0662(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(662, ENTRY_0662, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0663(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(663, ENTRY_0663, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0664(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(664, ENTRY_0664, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0665(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(665, ENTRY_0665, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0666(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(666, ENTRY_0666, [arg_0, arg_1, arg_2])
}

unsafe extern "C" fn native_subr_0667(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(667, 1, ENTRY_0667, nargs, args) }
}

unsafe extern "C" fn native_subr_0668(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(668, 1, ENTRY_0668, nargs, args) }
}

extern "C" fn native_subr_0669() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(669, ENTRY_0669, [])
}

unsafe extern "C" fn native_subr_0670(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(670, 1, ENTRY_0670, nargs, args) }
}

unsafe extern "C" fn native_subr_0671(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(671, 1, ENTRY_0671, nargs, args) }
}

unsafe extern "C" fn native_subr_0672(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(672, 1, ENTRY_0672, nargs, args) }
}

extern "C" fn native_subr_0673() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(673, ENTRY_0673, [])
}

extern "C" fn native_subr_0674() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(674, ENTRY_0674, [])
}

extern "C" fn native_subr_0675(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(675, ENTRY_0675, [arg_0])
}

extern "C" fn native_subr_0676() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(676, ENTRY_0676, [])
}

extern "C" fn native_subr_0677() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(677, ENTRY_0677, [])
}

extern "C" fn native_subr_0678() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(678, ENTRY_0678, [])
}

extern "C" fn native_subr_0679() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(679, ENTRY_0679, [])
}

extern "C" fn native_subr_0680() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(680, ENTRY_0680, [])
}

extern "C" fn native_subr_0681(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(681, ENTRY_0681, [arg_0])
}

extern "C" fn native_subr_0682(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(682, ENTRY_0682, [arg_0])
}

extern "C" fn native_subr_0683(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(683, ENTRY_0683, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0684(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(684, ENTRY_0684, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0685(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(685, ENTRY_0685, [arg_0, arg_1, arg_2])
}

unsafe extern "C" fn native_subr_0686(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(686, 0, ENTRY_0686, nargs, args) }
}

unsafe extern "C" fn native_subr_0687(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(687, 0, ENTRY_0687, nargs, args) }
}

unsafe extern "C" fn native_subr_0688(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(688, 0, ENTRY_0688, nargs, args) }
}

unsafe extern "C" fn native_subr_0689(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(689, 0, ENTRY_0689, nargs, args) }
}

extern "C" fn native_subr_0690(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(690, ENTRY_0690, [arg_0])
}

extern "C" fn native_subr_0691(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(691, ENTRY_0691, [arg_0])
}

extern "C" fn native_subr_0698(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(698, ENTRY_0698, [arg_0])
}

extern "C" fn native_subr_0699(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(699, ENTRY_0699, [arg_0])
}

extern "C" fn native_subr_0700() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(700, ENTRY_0700, [])
}

extern "C" fn native_subr_0701() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(701, ENTRY_0701, [])
}

extern "C" fn native_subr_0702() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(702, ENTRY_0702, [])
}

extern "C" fn native_subr_0703() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(703, ENTRY_0703, [])
}

extern "C" fn native_subr_0706(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(706, ENTRY_0706, [arg_0])
}

extern "C" fn native_subr_0707(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(707, &[args])
}

extern "C" fn native_subr_0708(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(708, &[args])
}

extern "C" fn native_subr_0709(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(709, ENTRY_0709, [arg_0])
}

extern "C" fn native_subr_0710(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(710, ENTRY_0710, [arg_0])
}

extern "C" fn native_subr_0711(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(711, ENTRY_0711, [arg_0])
}

extern "C" fn native_subr_0712(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(712, ENTRY_0712, [arg_0])
}

extern "C" fn native_subr_0713(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(713, ENTRY_0713, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0714(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(714, ENTRY_0714, [arg_0])
}

extern "C" fn native_subr_0715(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(715, ENTRY_0715, [arg_0])
}

extern "C" fn native_subr_0716(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(716, ENTRY_0716, [arg_0])
}

extern "C" fn native_subr_0717(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(717, ENTRY_0717, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0718(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(718, ENTRY_0718, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0719() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(719, ENTRY_0719, [])
}

extern "C" fn native_subr_0720() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(720, ENTRY_0720, [])
}

extern "C" fn native_subr_0722() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(722, ENTRY_0722, [])
}

extern "C" fn native_subr_0723() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(723, ENTRY_0723, [])
}

extern "C" fn native_subr_0724(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(724, ENTRY_0724, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0725() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(725, ENTRY_0725, [])
}

extern "C" fn native_subr_0726(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(726, ENTRY_0726, [arg_0, arg_1])
}

extern "C" fn native_subr_0727(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(727, ENTRY_0727, [arg_0, arg_1])
}

extern "C" fn native_subr_0728(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(728, ENTRY_0728, [arg_0])
}

extern "C" fn native_subr_0729(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(729, ENTRY_0729, [arg_0])
}

extern "C" fn native_subr_0730(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(730, ENTRY_0730, [arg_0])
}

extern "C" fn native_subr_0731(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(731, ENTRY_0731, [arg_0])
}

extern "C" fn native_subr_0732(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(732, ENTRY_0732, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0733(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(733, 1, ENTRY_0733, nargs, args) }
}

extern "C" fn native_subr_0734() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(734, ENTRY_0734, [])
}

extern "C" fn native_subr_0735(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(735, ENTRY_0735, [arg_0])
}

extern "C" fn native_subr_0736(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(736, ENTRY_0736, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0737(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(737, ENTRY_0737, [arg_0])
}

extern "C" fn native_subr_0738(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(738, ENTRY_0738, [arg_0, arg_1])
}

extern "C" fn native_subr_0739(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(739, ENTRY_0739, [arg_0])
}

extern "C" fn native_subr_0740(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(740, ENTRY_0740, [arg_0])
}

extern "C" fn native_subr_0741(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(741, ENTRY_0741, [arg_0, arg_1])
}

extern "C" fn native_subr_0742(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(742, ENTRY_0742, [arg_0, arg_1])
}

extern "C" fn native_subr_0743(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(743, ENTRY_0743, [arg_0, arg_1])
}

extern "C" fn native_subr_0744(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(744, ENTRY_0744, [arg_0])
}

extern "C" fn native_subr_0745(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(745, ENTRY_0745, [arg_0])
}

extern "C" fn native_subr_0746(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(746, ENTRY_0746, [arg_0])
}

extern "C" fn native_subr_0747(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(747, ENTRY_0747, [arg_0])
}

extern "C" fn native_subr_0748(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(748, ENTRY_0748, [arg_0, arg_1])
}

extern "C" fn native_subr_0749() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(749, ENTRY_0749, [])
}

extern "C" fn native_subr_0750(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(750, ENTRY_0750, [arg_0])
}

extern "C" fn native_subr_0751() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(751, ENTRY_0751, [])
}

extern "C" fn native_subr_0752() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(752, ENTRY_0752, [])
}

extern "C" fn native_subr_0753(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(753, ENTRY_0753, [arg_0, arg_1])
}

extern "C" fn native_subr_0754(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(754, ENTRY_0754, [arg_0, arg_1])
}

extern "C" fn native_subr_0755(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(755, ENTRY_0755, [arg_0, arg_1])
}

extern "C" fn native_subr_0756(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(756, ENTRY_0756, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0757(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(757, ENTRY_0757, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_0758(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(758, ENTRY_0758, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0759(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(759, ENTRY_0759, [arg_0, arg_1])
}

extern "C" fn native_subr_0760(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(760, ENTRY_0760, [arg_0, arg_1])
}

extern "C" fn native_subr_0761(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(761, ENTRY_0761, [arg_0])
}

extern "C" fn native_subr_0762(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(762, ENTRY_0762, [arg_0])
}

extern "C" fn native_subr_0763(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(763, ENTRY_0763, [arg_0])
}

extern "C" fn native_subr_0764(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(764, ENTRY_0764, [arg_0])
}

extern "C" fn native_subr_0765(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(765, ENTRY_0765, [arg_0])
}

extern "C" fn native_subr_0766(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(766, ENTRY_0766, [arg_0, arg_1])
}

extern "C" fn native_subr_0767(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(767, ENTRY_0767, [arg_0])
}

unsafe extern "C" fn native_subr_0768(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(768, 0, ENTRY_0768, nargs, args) }
}

unsafe extern "C" fn native_subr_0769(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(769, 0, ENTRY_0769, nargs, args) }
}

extern "C" fn native_subr_0770(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(770, ENTRY_0770, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0771(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(771, ENTRY_0771, [arg_0])
}

extern "C" fn native_subr_0772(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(772, ENTRY_0772, [arg_0])
}

extern "C" fn native_subr_0773(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(773, ENTRY_0773, [arg_0])
}

extern "C" fn native_subr_0774(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(774, ENTRY_0774, [arg_0, arg_1])
}

extern "C" fn native_subr_0775(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(775, ENTRY_0775, [arg_0])
}

extern "C" fn native_subr_0776(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(776, ENTRY_0776, [arg_0, arg_1])
}

extern "C" fn native_subr_0777(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(777, ENTRY_0777, [arg_0, arg_1])
}

extern "C" fn native_subr_0778(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(778, ENTRY_0778, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0779(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(779, ENTRY_0779, [arg_0, arg_1])
}

extern "C" fn native_subr_0780(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(780, ENTRY_0780, [arg_0])
}

extern "C" fn native_subr_0781(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(781, ENTRY_0781, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0782(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(782, ENTRY_0782, [arg_0])
}

extern "C" fn native_subr_0783(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(783, ENTRY_0783, [arg_0])
}

extern "C" fn native_subr_0784(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(784, ENTRY_0784, [arg_0])
}

extern "C" fn native_subr_0785() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(785, ENTRY_0785, [])
}

extern "C" fn native_subr_0786(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(786, ENTRY_0786, [arg_0])
}

extern "C" fn native_subr_0787() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(787, ENTRY_0787, [])
}

extern "C" fn native_subr_0788() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(788, ENTRY_0788, [])
}

extern "C" fn native_subr_0789(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(789, ENTRY_0789, [arg_0])
}

extern "C" fn native_subr_0790(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(790, ENTRY_0790, [arg_0])
}

extern "C" fn native_subr_0791(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(791, ENTRY_0791, [arg_0, arg_1])
}

extern "C" fn native_subr_0792(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(792, ENTRY_0792, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0793(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(793, ENTRY_0793, [arg_0])
}

extern "C" fn native_subr_0794(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(794, ENTRY_0794, [arg_0])
}

extern "C" fn native_subr_0795(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(795, ENTRY_0795, [arg_0])
}

extern "C" fn native_subr_0796() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(796, ENTRY_0796, [])
}

extern "C" fn native_subr_0797() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(797, ENTRY_0797, [])
}

extern "C" fn native_subr_0798(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(798, ENTRY_0798, [arg_0])
}

extern "C" fn native_subr_0799(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(799, ENTRY_0799, [arg_0])
}

extern "C" fn native_subr_0800(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(800, ENTRY_0800, [arg_0])
}

extern "C" fn native_subr_0801(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(801, ENTRY_0801, [arg_0])
}

extern "C" fn native_subr_0802(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(802, ENTRY_0802, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0803(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(803, ENTRY_0803, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0804(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(804, ENTRY_0804, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0805(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(805, ENTRY_0805, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0806(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(806, ENTRY_0806, [arg_0])
}

extern "C" fn native_subr_0807(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(807, ENTRY_0807, [arg_0])
}

extern "C" fn native_subr_0808(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(808, ENTRY_0808, [arg_0])
}

extern "C" fn native_subr_0809(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(809, ENTRY_0809, [arg_0])
}

extern "C" fn native_subr_0810(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(810, ENTRY_0810, [arg_0])
}

unsafe extern "C" fn native_subr_0811(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(811, 1, ENTRY_0811, nargs, args) }
}

extern "C" fn native_subr_0812(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(812, ENTRY_0812, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0813(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(813, &[args])
}

extern "C" fn native_subr_0814() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(814, ENTRY_0814, [])
}

extern "C" fn native_subr_0815(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(815, ENTRY_0815, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0816(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(816, ENTRY_0816, [arg_0])
}

extern "C" fn native_subr_0817(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(817, ENTRY_0817, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0818(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(818, ENTRY_0818, [arg_0, arg_1])
}

extern "C" fn native_subr_0819() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(819, ENTRY_0819, [])
}

extern "C" fn native_subr_0820(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(820, ENTRY_0820, [arg_0])
}

extern "C" fn native_subr_0821(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(821, ENTRY_0821, [arg_0])
}

extern "C" fn native_subr_0822(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(822, ENTRY_0822, [arg_0])
}

extern "C" fn native_subr_0823(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(823, ENTRY_0823, [arg_0, arg_1])
}

extern "C" fn native_subr_0824(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(824, ENTRY_0824, [arg_0, arg_1])
}

extern "C" fn native_subr_0825(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(825, ENTRY_0825, [arg_0])
}

extern "C" fn native_subr_0826(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(826, ENTRY_0826, [arg_0])
}

extern "C" fn native_subr_0827(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(827, ENTRY_0827, [arg_0])
}

extern "C" fn native_subr_0828(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(828, ENTRY_0828, [arg_0])
}

extern "C" fn native_subr_0829(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(829, ENTRY_0829, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0830(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(830, ENTRY_0830, [arg_0])
}

extern "C" fn native_subr_0831(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(831, ENTRY_0831, [arg_0])
}

extern "C" fn native_subr_0832(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(832, ENTRY_0832, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0833(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(833, ENTRY_0833, [arg_0])
}

extern "C" fn native_subr_0834(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(834, ENTRY_0834, [arg_0])
}

extern "C" fn native_subr_0835(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(835, ENTRY_0835, [arg_0])
}

extern "C" fn native_subr_0836(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(836, ENTRY_0836, [arg_0])
}

extern "C" fn native_subr_0837() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(837, ENTRY_0837, [])
}

extern "C" fn native_subr_0838(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(838, ENTRY_0838, [arg_0])
}

extern "C" fn native_subr_0839(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(839, ENTRY_0839, [arg_0])
}

extern "C" fn native_subr_0841(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(841, ENTRY_0841, [arg_0])
}

extern "C" fn native_subr_0842(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(842, ENTRY_0842, [arg_0])
}

extern "C" fn native_subr_0843(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(843, ENTRY_0843, [arg_0])
}

extern "C" fn native_subr_0844(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(844, ENTRY_0844, [arg_0])
}

extern "C" fn native_subr_0845(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(845, ENTRY_0845, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0846(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(846, ENTRY_0846, [arg_0, arg_1])
}

extern "C" fn native_subr_0847(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(847, ENTRY_0847, [arg_0])
}

extern "C" fn native_subr_0848(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(848, ENTRY_0848, [arg_0, arg_1])
}

extern "C" fn native_subr_0849(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(849, ENTRY_0849, [arg_0])
}

extern "C" fn native_subr_0850(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(850, ENTRY_0850, [arg_0])
}

extern "C" fn native_subr_0851(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(851, ENTRY_0851, [arg_0])
}

extern "C" fn native_subr_0852(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(852, ENTRY_0852, [arg_0])
}

extern "C" fn native_subr_0853(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(853, ENTRY_0853, [arg_0])
}

extern "C" fn native_subr_0854(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(854, ENTRY_0854, [arg_0, arg_1])
}

extern "C" fn native_subr_0855(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(855, ENTRY_0855, [arg_0])
}

extern "C" fn native_subr_0856(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(856, ENTRY_0856, [arg_0])
}

extern "C" fn native_subr_0857(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(857, ENTRY_0857, [arg_0])
}

extern "C" fn native_subr_0858(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(858, ENTRY_0858, [arg_0])
}

extern "C" fn native_subr_0859(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(859, ENTRY_0859, [arg_0, arg_1])
}

extern "C" fn native_subr_0860(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(860, ENTRY_0860, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0861(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(861, ENTRY_0861, [arg_0, arg_1])
}

extern "C" fn native_subr_0862(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(862, ENTRY_0862, [arg_0, arg_1])
}

extern "C" fn native_subr_0863(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(863, ENTRY_0863, [arg_0])
}

extern "C" fn native_subr_0864(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(864, ENTRY_0864, [arg_0])
}

extern "C" fn native_subr_0865(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(865, ENTRY_0865, [arg_0])
}

extern "C" fn native_subr_0866(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(866, ENTRY_0866, [arg_0])
}

extern "C" fn native_subr_0867(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(867, ENTRY_0867, [arg_0])
}

extern "C" fn native_subr_0868(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(868, ENTRY_0868, [arg_0, arg_1])
}

extern "C" fn native_subr_0869(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(869, ENTRY_0869, [arg_0, arg_1])
}

extern "C" fn native_subr_0870(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(870, ENTRY_0870, [arg_0, arg_1])
}

extern "C" fn native_subr_0871(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(871, ENTRY_0871, [arg_0, arg_1])
}

extern "C" fn native_subr_0872(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(872, ENTRY_0872, [arg_0])
}

extern "C" fn native_subr_0873(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(873, ENTRY_0873, [arg_0])
}

extern "C" fn native_subr_0874(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(874, ENTRY_0874, [arg_0])
}

extern "C" fn native_subr_0875(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(875, ENTRY_0875, [arg_0])
}

extern "C" fn native_subr_0876(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(876, ENTRY_0876, [arg_0, arg_1])
}

extern "C" fn native_subr_0877(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(877, ENTRY_0877, [arg_0, arg_1])
}

extern "C" fn native_subr_0878(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(878, ENTRY_0878, [arg_0])
}

extern "C" fn native_subr_0879(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(879, ENTRY_0879, [arg_0])
}

extern "C" fn native_subr_0880(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(880, ENTRY_0880, [arg_0])
}

extern "C" fn native_subr_0881(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(881, ENTRY_0881, [arg_0])
}

extern "C" fn native_subr_0882(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(882, ENTRY_0882, [arg_0])
}

extern "C" fn native_subr_0883(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(883, ENTRY_0883, [arg_0, arg_1])
}

extern "C" fn native_subr_0884(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(884, ENTRY_0884, [arg_0])
}

extern "C" fn native_subr_0885(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(885, ENTRY_0885, [arg_0, arg_1])
}

extern "C" fn native_subr_0886(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(886, ENTRY_0886, [arg_0])
}

extern "C" fn native_subr_0887(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(887, ENTRY_0887, [arg_0])
}

extern "C" fn native_subr_0888(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(888, ENTRY_0888, [arg_0])
}

extern "C" fn native_subr_0889(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(889, ENTRY_0889, [arg_0])
}

extern "C" fn native_subr_0890(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(890, ENTRY_0890, [arg_0, arg_1])
}

extern "C" fn native_subr_0891(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(891, ENTRY_0891, [arg_0])
}

extern "C" fn native_subr_0892(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(892, ENTRY_0892, [arg_0])
}

extern "C" fn native_subr_0894(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(894, ENTRY_0894, [arg_0])
}

extern "C" fn native_subr_0895(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(895, ENTRY_0895, [arg_0, arg_1])
}

extern "C" fn native_subr_0896(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(896, ENTRY_0896, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0897(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(897, ENTRY_0897, [arg_0])
}

extern "C" fn native_subr_0898(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(898, ENTRY_0898, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0899(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(899, ENTRY_0899, [arg_0, arg_1])
}

extern "C" fn native_subr_0900(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(900, ENTRY_0900, [arg_0, arg_1, arg_2])
}

unsafe extern "C" fn native_subr_0901(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(901, 2, ENTRY_0901, nargs, args) }
}

unsafe extern "C" fn native_subr_0902(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(902, 1, ENTRY_0902, nargs, args) }
}

unsafe extern "C" fn native_subr_0903(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(903, 1, ENTRY_0903, nargs, args) }
}

unsafe extern "C" fn native_subr_0904(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(904, 1, ENTRY_0904, nargs, args) }
}

unsafe extern "C" fn native_subr_0905(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(905, 0, ENTRY_0905, nargs, args) }
}

extern "C" fn native_subr_0906(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(906, ENTRY_0906, [arg_0])
}

unsafe extern "C" fn native_subr_0908(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::direct_native_apply(908, nargs, args) }
}

extern "C" fn native_subr_0909(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(909, ENTRY_0909, [arg_0, arg_1])
}

extern "C" fn native_subr_0911(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(911, ENTRY_0911, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0912(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(912, ENTRY_0912, [arg_0, arg_1])
}

extern "C" fn native_subr_0913(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(913, ENTRY_0913, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0914(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(914, 1, ENTRY_0914, nargs, args) }
}

extern "C" fn native_subr_0915(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(915, &[args])
}

extern "C" fn native_subr_0916(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(916, &[args])
}

extern "C" fn native_subr_0917(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(917, ENTRY_0917, [arg_0, arg_1])
}

extern "C" fn native_subr_0918(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(918, &[args])
}

extern "C" fn native_subr_0919(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(919, ENTRY_0919, [arg_0, arg_1])
}

extern "C" fn native_subr_0920(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(920, ENTRY_0920, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0921(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(921, &[args])
}

extern "C" fn native_subr_0922(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(922, &[args])
}

extern "C" fn native_subr_0923(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(923, &[args])
}

extern "C" fn native_subr_0924(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(924, ENTRY_0924, [arg_0])
}

extern "C" fn native_subr_0925(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(925, ENTRY_0925, [arg_0, arg_1])
}

extern "C" fn native_subr_0926(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(926, ENTRY_0926, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0927(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(927, &[args])
}

extern "C" fn native_subr_0928(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(928, ENTRY_0928, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0929(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(929, ENTRY_0929, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0930(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(930, &[args])
}

extern "C" fn native_subr_0931(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(931, ENTRY_0931, [arg_0, arg_1])
}

extern "C" fn native_subr_0932(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(932, ENTRY_0932, [arg_0])
}

extern "C" fn native_subr_0933(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(933, ENTRY_0933, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0934(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(934, &[args])
}

extern "C" fn native_subr_0935(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(935, &[args])
}

extern "C" fn native_subr_0936(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(936, &[args])
}

extern "C" fn native_subr_0937(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(937, &[args])
}

extern "C" fn native_subr_0938(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(938, &[args])
}

extern "C" fn native_subr_0939(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(939, &[args])
}

extern "C" fn native_subr_0940(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(940, &[args])
}

extern "C" fn native_subr_0941(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(941, &[args])
}

extern "C" fn native_subr_0942(args: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::invoke_subr(942, &[args])
}

extern "C" fn native_subr_0943() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(943, ENTRY_0943, [])
}

extern "C" fn native_subr_0944(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(944, ENTRY_0944, [arg_0])
}

extern "C" fn native_subr_0945(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(945, ENTRY_0945, [arg_0, arg_1])
}

extern "C" fn native_subr_0946(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(946, ENTRY_0946, [arg_0, arg_1])
}

extern "C" fn native_subr_0947(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(947, ENTRY_0947, [arg_0, arg_1])
}

extern "C" fn native_subr_0948(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(948, ENTRY_0948, [arg_0, arg_1])
}

extern "C" fn native_subr_0949(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(949, ENTRY_0949, [arg_0, arg_1])
}

extern "C" fn native_subr_0950(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(950, ENTRY_0950, [arg_0])
}

extern "C" fn native_subr_0951(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(951, ENTRY_0951, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0952(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(952, ENTRY_0952, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0953(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(953, ENTRY_0953, [arg_0])
}

extern "C" fn native_subr_0954(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(954, ENTRY_0954, [arg_0])
}

extern "C" fn native_subr_0955(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(955, ENTRY_0955, [arg_0])
}

extern "C" fn native_subr_0956(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(956, ENTRY_0956, [arg_0])
}

extern "C" fn native_subr_0957(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(957, ENTRY_0957, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0958(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(958, ENTRY_0958, [arg_0, arg_1])
}

extern "C" fn native_subr_0959(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(959, ENTRY_0959, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0960(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(960, ENTRY_0960, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0961(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(961, ENTRY_0961, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0962(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(962, ENTRY_0962, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_0963(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(963, ENTRY_0963, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0964(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(964, ENTRY_0964, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_0965() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(965, ENTRY_0965, [])
}

extern "C" fn native_subr_0966(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(966, ENTRY_0966, [arg_0, arg_1])
}

extern "C" fn native_subr_0967(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(967, ENTRY_0967, [arg_0, arg_1])
}

extern "C" fn native_subr_0968(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(968, ENTRY_0968, [arg_0, arg_1])
}

extern "C" fn native_subr_0969(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(969, ENTRY_0969, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0970(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(970, ENTRY_0970, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0971(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(971, ENTRY_0971, [arg_0])
}

extern "C" fn native_subr_0972(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(972, ENTRY_0972, [arg_0])
}

extern "C" fn native_subr_0973(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(973, ENTRY_0973, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0974(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(974, ENTRY_0974, [arg_0, arg_1])
}

extern "C" fn native_subr_0975(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(975, ENTRY_0975, [arg_0])
}

extern "C" fn native_subr_0976(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(976, ENTRY_0976, [arg_0, arg_1])
}

extern "C" fn native_subr_0977(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(977, ENTRY_0977, [arg_0, arg_1])
}

extern "C" fn native_subr_0978(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(978, ENTRY_0978, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0979(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(979, ENTRY_0979, [arg_0, arg_1])
}

extern "C" fn native_subr_0980(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(980, ENTRY_0980, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_0982(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(982, ENTRY_0982, [arg_0, arg_1])
}

extern "C" fn native_subr_0983(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(983, ENTRY_0983, [arg_0])
}

extern "C" fn native_subr_0984(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(984, ENTRY_0984, [arg_0])
}

extern "C" fn native_subr_0985(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(985, ENTRY_0985, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0986(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(986, 3, ENTRY_0986, nargs, args) }
}

extern "C" fn native_subr_0987(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(987, ENTRY_0987, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_0988(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(988, 1, ENTRY_0988, nargs, args) }
}

extern "C" fn native_subr_0989() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(989, ENTRY_0989, [])
}

extern "C" fn native_subr_0990(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(990, ENTRY_0990, [arg_0, arg_1])
}

extern "C" fn native_subr_0991(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        991,
        ENTRY_0991,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0992(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        992,
        ENTRY_0992,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0993(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        993,
        ENTRY_0993,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_0994() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(994, ENTRY_0994, [])
}

extern "C" fn native_subr_0995(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(995, ENTRY_0995, [arg_0])
}

extern "C" fn native_subr_0996() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(996, ENTRY_0996, [])
}

extern "C" fn native_subr_0997() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(997, ENTRY_0997, [])
}

extern "C" fn native_subr_0998(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(998, ENTRY_0998, [arg_0, arg_1])
}

extern "C" fn native_subr_0999() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(999, ENTRY_0999, [])
}

extern "C" fn native_subr_1000() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1000, ENTRY_1000, [])
}

extern "C" fn native_subr_1001(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1001, ENTRY_1001, [arg_0, arg_1])
}

extern "C" fn native_subr_1002(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1002, ENTRY_1002, [arg_0])
}

extern "C" fn native_subr_1003(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1003, ENTRY_1003, [arg_0])
}

extern "C" fn native_subr_1004(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1004, ENTRY_1004, [arg_0, arg_1])
}

extern "C" fn native_subr_1005(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1005, ENTRY_1005, [arg_0])
}

extern "C" fn native_subr_1006(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1006, ENTRY_1006, [arg_0])
}

extern "C" fn native_subr_1007(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1007, ENTRY_1007, [arg_0])
}

extern "C" fn native_subr_1008(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1008, ENTRY_1008, [arg_0])
}

extern "C" fn native_subr_1009(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1009, ENTRY_1009, [arg_0])
}

extern "C" fn native_subr_1010(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1010, ENTRY_1010, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1011(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1011, ENTRY_1011, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1012(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1012, 13, ENTRY_1012, nargs, args) }
}

unsafe extern "C" fn native_subr_1013(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1013, 0, ENTRY_1013, nargs, args) }
}

unsafe extern "C" fn native_subr_1014(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1014, 1, ENTRY_1014, nargs, args) }
}

extern "C" fn native_subr_1015(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1015, ENTRY_1015, [arg_0])
}

extern "C" fn native_subr_1016(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1016, ENTRY_1016, [arg_0, arg_1])
}

extern "C" fn native_subr_1017(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1017, ENTRY_1017, [arg_0])
}

extern "C" fn native_subr_1018(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1018, ENTRY_1018, [arg_0])
}

extern "C" fn native_subr_1019(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1019, ENTRY_1019, [arg_0, arg_1])
}

extern "C" fn native_subr_1020(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1020, ENTRY_1020, [arg_0])
}

extern "C" fn native_subr_1021(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1021, ENTRY_1021, [arg_0])
}

extern "C" fn native_subr_1022(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1022, ENTRY_1022, [arg_0])
}

extern "C" fn native_subr_1023(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1023, ENTRY_1023, [arg_0])
}

extern "C" fn native_subr_1024(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1024, ENTRY_1024, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1025(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1025, ENTRY_1025, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1026(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1026, ENTRY_1026, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1027(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1027, ENTRY_1027, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1028(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1028, ENTRY_1028, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1029(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1029, ENTRY_1029, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1030(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1030, ENTRY_1030, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1031(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1031, ENTRY_1031, [arg_0, arg_1])
}

extern "C" fn native_subr_1032(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1032, ENTRY_1032, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1033(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1033, ENTRY_1033, [arg_0])
}

extern "C" fn native_subr_1034(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1034, ENTRY_1034, [arg_0])
}

extern "C" fn native_subr_1035(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1035, ENTRY_1035, [arg_0, arg_1])
}

extern "C" fn native_subr_1036(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1036, ENTRY_1036, [arg_0])
}

extern "C" fn native_subr_1037(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1037, ENTRY_1037, [arg_0])
}

extern "C" fn native_subr_1038(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1038, ENTRY_1038, [arg_0])
}

unsafe extern "C" fn native_subr_1039(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1039, 1, ENTRY_1039, nargs, args) }
}

extern "C" fn native_subr_1040(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1040, ENTRY_1040, [arg_0])
}

extern "C" fn native_subr_1041() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1041, ENTRY_1041, [])
}

extern "C" fn native_subr_1042(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1042, ENTRY_1042, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1043(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1043, ENTRY_1043, [arg_0])
}

extern "C" fn native_subr_1044(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1044, ENTRY_1044, [arg_0, arg_1])
}

extern "C" fn native_subr_1045(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1045, ENTRY_1045, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1046(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1046, ENTRY_1046, [arg_0])
}

extern "C" fn native_subr_1047(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1047, ENTRY_1047, [arg_0, arg_1])
}

extern "C" fn native_subr_1048(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1048, ENTRY_1048, [arg_0, arg_1])
}

extern "C" fn native_subr_1049(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1049, ENTRY_1049, [arg_0, arg_1])
}

extern "C" fn native_subr_1050(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1050, ENTRY_1050, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1051(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1051, ENTRY_1051, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1052(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1052, ENTRY_1052, [arg_0, arg_1])
}

extern "C" fn native_subr_1053(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1053, ENTRY_1053, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1054(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1054, ENTRY_1054, [arg_0, arg_1])
}

extern "C" fn native_subr_1055(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1055, ENTRY_1055, [arg_0])
}

extern "C" fn native_subr_1056(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1056, ENTRY_1056, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1057(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1057, 17, ENTRY_1057, nargs, args) }
}

extern "C" fn native_subr_1058(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1058, ENTRY_1058, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1059(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1059, ENTRY_1059, [arg_0])
}

extern "C" fn native_subr_1060(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1060, ENTRY_1060, [arg_0])
}

extern "C" fn native_subr_1061(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1061, ENTRY_1061, [arg_0])
}

extern "C" fn native_subr_1062() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1062, ENTRY_1062, [])
}

extern "C" fn native_subr_1063() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1063, ENTRY_1063, [])
}

extern "C" fn native_subr_1064() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1064, ENTRY_1064, [])
}

extern "C" fn native_subr_1065(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1065, ENTRY_1065, [arg_0])
}

extern "C" fn native_subr_1066() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1066, ENTRY_1066, [])
}

extern "C" fn native_subr_1067(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_purecopy(1067, arg_0)
}

extern "C" fn native_subr_1068(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1068, ENTRY_1068, [arg_0])
}

extern "C" fn native_subr_1069() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1069, ENTRY_1069, [])
}

extern "C" fn native_subr_1070(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1070, ENTRY_1070, [arg_0])
}

extern "C" fn native_subr_1071(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1071, ENTRY_1071, [arg_0, arg_1])
}

extern "C" fn native_subr_1072(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1072, ENTRY_1072, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1073(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1073, ENTRY_1073, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1074(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1074, ENTRY_1074, [arg_0, arg_1])
}

extern "C" fn native_subr_1075(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1075, ENTRY_1075, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1077(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1077, 4, ENTRY_1077, nargs, args) }
}

unsafe extern "C" fn native_subr_1078(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1078, 0, ENTRY_1078, nargs, args) }
}

unsafe extern "C" fn native_subr_1079(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1079, 1, ENTRY_1079, nargs, args) }
}

unsafe extern "C" fn native_subr_1080(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1080, 0, ENTRY_1080, nargs, args) }
}

extern "C" fn native_subr_1082(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::invoke_cons(arg_0, arg_1)
}

extern "C" fn native_subr_1083() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1083, ENTRY_1083, [])
}

extern "C" fn native_subr_1084(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1084, ENTRY_1084, [arg_0])
}

extern "C" fn native_subr_1085(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1085, ENTRY_1085, [arg_0, arg_1])
}

extern "C" fn native_subr_1086() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1086, ENTRY_1086, [])
}

extern "C" fn native_subr_1087() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1087, ENTRY_1087, [])
}

extern "C" fn native_subr_1088() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1088, ENTRY_1088, [])
}

extern "C" fn native_subr_1089() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1089, ENTRY_1089, [])
}

extern "C" fn native_subr_1090(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1090, ENTRY_1090, [arg_0, arg_1])
}

extern "C" fn native_subr_1091(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1091, ENTRY_1091, [arg_0])
}

extern "C" fn native_subr_1092() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1092, ENTRY_1092, [])
}

extern "C" fn native_subr_1093(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1093, ENTRY_1093, [arg_0])
}

extern "C" fn native_subr_1094(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1094, ENTRY_1094, [arg_0, arg_1])
}

extern "C" fn native_subr_1095(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        1095,
        ENTRY_1095,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_1096(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1096, ENTRY_1096, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1097(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1097, ENTRY_1097, [arg_0, arg_1])
}

extern "C" fn native_subr_1098() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1098, ENTRY_1098, [])
}

extern "C" fn native_subr_1099(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1099, ENTRY_1099, [arg_0])
}

extern "C" fn native_subr_1100(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1100, ENTRY_1100, [arg_0, arg_1])
}

extern "C" fn native_subr_1101(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1101, ENTRY_1101, [arg_0, arg_1])
}

extern "C" fn native_subr_1102(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1102, ENTRY_1102, [arg_0])
}

extern "C" fn native_subr_1103(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1103, ENTRY_1103, [arg_0])
}

extern "C" fn native_subr_1104(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1104, ENTRY_1104, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1105(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1105, ENTRY_1105, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1106(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1106, ENTRY_1106, [arg_0, arg_1])
}

extern "C" fn native_subr_1107(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1107, ENTRY_1107, [arg_0])
}

extern "C" fn native_subr_1108(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1108, ENTRY_1108, [arg_0])
}

extern "C" fn native_subr_1109(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1109, ENTRY_1109, [arg_0])
}

extern "C" fn native_subr_1110(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1110, ENTRY_1110, [arg_0])
}

extern "C" fn native_subr_1111(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1111, ENTRY_1111, [arg_0, arg_1])
}

extern "C" fn native_subr_1112(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1112, ENTRY_1112, [arg_0])
}

extern "C" fn native_subr_1113(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1113, ENTRY_1113, [arg_0])
}

extern "C" fn native_subr_1114(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1114, ENTRY_1114, [arg_0])
}

extern "C" fn native_subr_1115(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1115, ENTRY_1115, [arg_0])
}

extern "C" fn native_subr_1116(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1116, ENTRY_1116, [arg_0])
}

extern "C" fn native_subr_1117(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1117, ENTRY_1117, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1118(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1118, ENTRY_1118, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1119(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1119, ENTRY_1119, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1120(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1120, ENTRY_1120, [arg_0])
}

extern "C" fn native_subr_1121(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1121, ENTRY_1121, [arg_0])
}

extern "C" fn native_subr_1122(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1122, ENTRY_1122, [arg_0])
}

extern "C" fn native_subr_1123(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1123, ENTRY_1123, [arg_0])
}

extern "C" fn native_subr_1124(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1124, ENTRY_1124, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_1125(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1125, ENTRY_1125, [arg_0])
}

extern "C" fn native_subr_1126(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1126, ENTRY_1126, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1127(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1127, 1, ENTRY_1127, nargs, args) }
}

extern "C" fn native_subr_1128(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1128, ENTRY_1128, [arg_0])
}

extern "C" fn native_subr_1129(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1129, ENTRY_1129, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1130(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1130, ENTRY_1130, [arg_0])
}

extern "C" fn native_subr_1131(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1131, ENTRY_1131, [arg_0])
}

extern "C" fn native_subr_1132(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1132, ENTRY_1132, [arg_0])
}

extern "C" fn native_subr_1133(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1133, ENTRY_1133, [arg_0])
}

extern "C" fn native_subr_1134(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1134, ENTRY_1134, [arg_0])
}

extern "C" fn native_subr_1135(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1135, ENTRY_1135, [arg_0])
}

extern "C" fn native_subr_1136(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1136, ENTRY_1136, [arg_0, arg_1])
}

extern "C" fn native_subr_1137(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1137, ENTRY_1137, [arg_0])
}

extern "C" fn native_subr_1138(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1138, ENTRY_1138, [arg_0])
}

extern "C" fn native_subr_1139(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1139, ENTRY_1139, [arg_0])
}

extern "C" fn native_subr_1140(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1140, ENTRY_1140, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1141() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1141, ENTRY_1141, [])
}

extern "C" fn native_subr_1142(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1142, ENTRY_1142, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1143(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1143, ENTRY_1143, [arg_0, arg_1])
}

extern "C" fn native_subr_1144(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1144, ENTRY_1144, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1145(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1145, ENTRY_1145, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1146(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1146, ENTRY_1146, [arg_0, arg_1])
}

extern "C" fn native_subr_1147(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1147, ENTRY_1147, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1148(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1148, ENTRY_1148, [arg_0, arg_1, arg_2])
}

unsafe extern "C" fn native_subr_1149(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1149, 2, ENTRY_1149, nargs, args) }
}

extern "C" fn native_subr_1150(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1150, ENTRY_1150, [arg_0, arg_1])
}

extern "C" fn native_subr_1151(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1151, ENTRY_1151, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1153(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1153, ENTRY_1153, [arg_0, arg_1])
}

extern "C" fn native_subr_1154(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1154, ENTRY_1154, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1155(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1155, ENTRY_1155, [arg_0, arg_1])
}

extern "C" fn native_subr_1156(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1156, ENTRY_1156, [arg_0])
}

extern "C" fn native_subr_1157(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1157, ENTRY_1157, [arg_0])
}

extern "C" fn native_subr_1158(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1158, ENTRY_1158, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1159(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1159, ENTRY_1159, [arg_0, arg_1])
}

extern "C" fn native_subr_1160(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1160, ENTRY_1160, [arg_0, arg_1])
}

extern "C" fn native_subr_1161(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_mapcar(1161, arg_0, arg_1)
}

extern "C" fn native_subr_1163(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1163, ENTRY_1163, [arg_0])
}

extern "C" fn native_subr_1164(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1164, ENTRY_1164, [arg_0, arg_1])
}

extern "C" fn native_subr_1165(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1165, ENTRY_1165, [arg_0, arg_1])
}

extern "C" fn native_subr_1166(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1166, ENTRY_1166, [arg_0, arg_1])
}

extern "C" fn native_subr_1167(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1167, ENTRY_1167, [arg_0, arg_1])
}

extern "C" fn native_subr_1169(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1169, ENTRY_1169, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1170(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1170, ENTRY_1170, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1172(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1172, ENTRY_1172, [arg_0, arg_1, arg_2])
}

unsafe extern "C" fn native_subr_1173(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1173, 1, ENTRY_1173, nargs, args) }
}

extern "C" fn native_subr_1174(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1174, ENTRY_1174, [arg_0])
}

extern "C" fn native_subr_1176(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1176, ENTRY_1176, [arg_0, arg_1])
}

extern "C" fn native_subr_1178(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1178, ENTRY_1178, [arg_0, arg_1])
}

extern "C" fn native_subr_1179(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1179, ENTRY_1179, [arg_0, arg_1])
}

extern "C" fn native_subr_1182(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1182, ENTRY_1182, [arg_0, arg_1])
}

extern "C" fn native_subr_1184(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_member(1184, arg_0, arg_1)
}

extern "C" fn native_subr_1185(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1185, ENTRY_1185, [arg_0, arg_1])
}

extern "C" fn native_subr_1186(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_nth(1186, arg_0, arg_1)
}

extern "C" fn native_subr_1187(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1187, ENTRY_1187, [arg_0, arg_1])
}

extern "C" fn native_subr_1188(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1188, ENTRY_1188, [arg_0, arg_1])
}

extern "C" fn native_subr_1189(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1189, ENTRY_1189, [arg_0, arg_1])
}

extern "C" fn native_subr_1190(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1190, ENTRY_1190, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1191(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1191, ENTRY_1191, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1192(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1192, ENTRY_1192, [arg_0])
}

extern "C" fn native_subr_1193(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1193, ENTRY_1193, [arg_0])
}

extern "C" fn native_subr_1194(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1194, ENTRY_1194, [arg_0])
}

extern "C" fn native_subr_1195(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1195, ENTRY_1195, [arg_0])
}

extern "C" fn native_subr_1196(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1196, ENTRY_1196, [arg_0])
}

extern "C" fn native_subr_1197(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1197, ENTRY_1197, [arg_0])
}

extern "C" fn native_subr_1198(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1198, ENTRY_1198, [arg_0])
}

extern "C" fn native_subr_1199(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1199, ENTRY_1199, [arg_0])
}

unsafe extern "C" fn native_subr_1200(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1200, 0, ENTRY_1200, nargs, args) }
}

unsafe extern "C" fn native_subr_1201(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1201, 0, ENTRY_1201, nargs, args) }
}

unsafe extern "C" fn native_subr_1202(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1202, 0, ENTRY_1202, nargs, args) }
}

extern "C" fn native_subr_1203(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1203, ENTRY_1203, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1204(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1204, ENTRY_1204, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1205(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1205, ENTRY_1205, [arg_0, arg_1])
}

extern "C" fn native_subr_1206(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1206, ENTRY_1206, [arg_0, arg_1])
}

extern "C" fn native_subr_1207(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        1207,
        ENTRY_1207,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_1208(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1208, ENTRY_1208, [arg_0, arg_1])
}

extern "C" fn native_subr_1209(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1209, ENTRY_1209, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1210(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1210, ENTRY_1210, [arg_0])
}

extern "C" fn native_subr_1211(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1211, ENTRY_1211, [arg_0])
}

extern "C" fn native_subr_1212(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1212, ENTRY_1212, [arg_0, arg_1])
}

extern "C" fn native_subr_1213(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1213, ENTRY_1213, [arg_0, arg_1])
}

extern "C" fn native_subr_1214(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1214, ENTRY_1214, [arg_0, arg_1])
}

extern "C" fn native_subr_1215(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1215, ENTRY_1215, [arg_0])
}

extern "C" fn native_subr_1217(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1217, ENTRY_1217, [arg_0])
}

extern "C" fn native_subr_1219(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1219, ENTRY_1219, [arg_0, arg_1])
}

extern "C" fn native_subr_1220(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1220, ENTRY_1220, [arg_0])
}

extern "C" fn native_subr_1221(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1221, ENTRY_1221, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1222(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1222, ENTRY_1222, [arg_0])
}

extern "C" fn native_subr_1223(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1223, ENTRY_1223, [arg_0])
}

extern "C" fn native_subr_1224(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1224, ENTRY_1224, [arg_0])
}

extern "C" fn native_subr_1225(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1225, ENTRY_1225, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1226(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_maphash(1226, arg_0, arg_1)
}

extern "C" fn native_subr_1227(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1227, ENTRY_1227, [arg_0, arg_1])
}

extern "C" fn native_subr_1230(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1230, ENTRY_1230, [arg_0])
}

extern "C" fn native_subr_1231(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1231, ENTRY_1231, [arg_0])
}

extern "C" fn native_subr_1232(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1232, ENTRY_1232, [arg_0])
}

extern "C" fn native_subr_1233(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1233, ENTRY_1233, [arg_0])
}

extern "C" fn native_subr_1234(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1234, ENTRY_1234, [arg_0])
}

extern "C" fn native_subr_1235(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1235, ENTRY_1235, [arg_0])
}

extern "C" fn native_subr_1236(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1236, ENTRY_1236, [arg_0])
}

extern "C" fn native_subr_1237(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1237, ENTRY_1237, [arg_0])
}

extern "C" fn native_subr_1238(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1238, ENTRY_1238, [arg_0])
}

unsafe extern "C" fn native_subr_1239(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1239, 0, ENTRY_1239, nargs, args) }
}

extern "C" fn native_subr_1240(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1240, ENTRY_1240, [arg_0])
}

extern "C" fn native_subr_1241(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1241, ENTRY_1241, [arg_0])
}

extern "C" fn native_subr_1242(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1242, ENTRY_1242, [arg_0])
}

extern "C" fn native_subr_1243(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1243, ENTRY_1243, [arg_0])
}

extern "C" fn native_subr_1244(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1244, ENTRY_1244, [arg_0])
}

extern "C" fn native_subr_1245(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1245, ENTRY_1245, [arg_0, arg_1])
}

extern "C" fn native_subr_1246(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1246, ENTRY_1246, [arg_0, arg_1])
}

extern "C" fn native_subr_1247(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1247, ENTRY_1247, [arg_0])
}

extern "C" fn native_subr_1248(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1248, ENTRY_1248, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1249(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1249, ENTRY_1249, [arg_0, arg_1])
}

extern "C" fn native_subr_1250(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1250, ENTRY_1250, [arg_0, arg_1])
}

extern "C" fn native_subr_1251(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1251, ENTRY_1251, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1252(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1252, ENTRY_1252, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1253(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1253, ENTRY_1253, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1254(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1254, ENTRY_1254, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1255(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1255, ENTRY_1255, [arg_0])
}

extern "C" fn native_subr_1256(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1256, ENTRY_1256, [arg_0, arg_1])
}

extern "C" fn native_subr_1257(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1257, ENTRY_1257, [arg_0])
}

extern "C" fn native_subr_1258(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1258, ENTRY_1258, [arg_0])
}

extern "C" fn native_subr_1259(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1259, ENTRY_1259, [arg_0])
}

extern "C" fn native_subr_1260(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1260, ENTRY_1260, [arg_0])
}

extern "C" fn native_subr_1261(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1261, ENTRY_1261, [arg_0])
}

extern "C" fn native_subr_1262(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1262, ENTRY_1262, [arg_0])
}

extern "C" fn native_subr_1263(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1263, ENTRY_1263, [arg_0])
}

extern "C" fn native_subr_1264() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1264, ENTRY_1264, [])
}

extern "C" fn native_subr_1265(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1265, ENTRY_1265, [arg_0])
}

extern "C" fn native_subr_1266(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1266, ENTRY_1266, [arg_0])
}

extern "C" fn native_subr_1267(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1267, ENTRY_1267, [arg_0])
}

extern "C" fn native_subr_1268(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1268, ENTRY_1268, [arg_0, arg_1])
}

extern "C" fn native_subr_1269(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1269, ENTRY_1269, [arg_0])
}

unsafe extern "C" fn native_subr_1270(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1270, 0, ENTRY_1270, nargs, args) }
}

unsafe extern "C" fn native_subr_1271(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1271, 0, ENTRY_1271, nargs, args) }
}

unsafe extern "C" fn native_subr_1272(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::direct_native_logand(1272, nargs, args) }
}

unsafe extern "C" fn native_subr_1273(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_fixnum_arithmetic(
            1273,
            super::runtime::FixnumArithmetic::Min,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1274(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_fixnum_arithmetic(
            1274,
            super::runtime::FixnumArithmetic::Max,
            nargs,
            args,
        )
    }
}

extern "C" fn native_subr_1275(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1275, ENTRY_1275, [arg_0, arg_1])
}

extern "C" fn native_subr_1276(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1276, ENTRY_1276, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1277(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::direct_native_quo(1277, nargs, args) }
}

unsafe extern "C" fn native_subr_1278(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe { super::runtime::call_many_subr(1278, 0, ENTRY_1278, nargs, args) }
}

unsafe extern "C" fn native_subr_1279(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_fixnum_arithmetic(
            1279,
            super::runtime::FixnumArithmetic::Minus,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1280(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_fixnum_arithmetic(
            1280,
            super::runtime::FixnumArithmetic::Plus,
            nargs,
            args,
        )
    }
}

extern "C" fn native_subr_1281(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1281, ENTRY_1281, [arg_0, arg_1])
}

unsafe extern "C" fn native_subr_1282(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_numeric_comparison(
            1282,
            super::runtime::FixnumComparison::GreaterOrEqual,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1283(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_numeric_comparison(
            1283,
            super::runtime::FixnumComparison::LessOrEqual,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1284(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_numeric_comparison(
            1284,
            super::runtime::FixnumComparison::Greater,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1285(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_numeric_comparison(
            1285,
            super::runtime::FixnumComparison::Less,
            nargs,
            args,
        )
    }
}

unsafe extern "C" fn native_subr_1286(
    nargs: isize,
    args: *const super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    unsafe {
        super::runtime::invoke_numeric_comparison(
            1286,
            super::runtime::FixnumComparison::Equal,
            nargs,
            args,
        )
    }
}

extern "C" fn native_subr_1287(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1287, ENTRY_1287, [arg_0, arg_1])
}

extern "C" fn native_subr_1288(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1288, ENTRY_1288, [arg_0])
}

extern "C" fn native_subr_1291(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1291, ENTRY_1291, [arg_0])
}

extern "C" fn native_subr_1292(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1292, ENTRY_1292, [arg_0, arg_1])
}

extern "C" fn native_subr_1293(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_local_variable_p(1293, arg_0, arg_1)
}

extern "C" fn native_subr_1294(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1294, ENTRY_1294, [arg_0])
}

extern "C" fn native_subr_1295(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1295, ENTRY_1295, [arg_0])
}

extern "C" fn native_subr_1296(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1296, ENTRY_1296, [arg_0])
}

extern "C" fn native_subr_1297(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::direct_native_set_default(1297, arg_0, arg_1)
}

extern "C" fn native_subr_1298(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_default_value(1298, arg_0)
}

extern "C" fn native_subr_1299(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_default_boundp(1299, arg_0)
}

extern "C" fn native_subr_1300(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1300, ENTRY_1300, [arg_0, arg_1])
}

extern "C" fn native_subr_1302(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1302, ENTRY_1302, [arg_0, arg_1])
}

extern "C" fn native_subr_1303(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1303, ENTRY_1303, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1304(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1304, ENTRY_1304, [arg_0, arg_1])
}

extern "C" fn native_subr_1306(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_boundp(1306, arg_0)
}

extern "C" fn native_subr_1307(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1307, ENTRY_1307, [arg_0])
}

extern "C" fn native_subr_1308(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1308, ENTRY_1308, [arg_0])
}

extern "C" fn native_subr_1309(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1309, ENTRY_1309, [arg_0, arg_1])
}

extern "C" fn native_subr_1311(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_symbol_with_pos_pos(1311, arg_0)
}

extern "C" fn native_subr_1312(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_bare_symbol(1312, arg_0)
}

extern "C" fn native_subr_1313(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_symbol_name(1313, arg_0)
}

extern "C" fn native_subr_1314(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::direct_native_symbol_plist(1314, arg_0)
}

extern "C" fn native_subr_1315(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1315, ENTRY_1315, [arg_0, arg_1])
}

extern "C" fn native_subr_1317(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1317, ENTRY_1317, [arg_0, arg_1])
}

extern "C" fn native_subr_1318(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1318, ENTRY_1318, [arg_0, arg_1])
}

extern "C" fn native_subr_1323(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1323, ENTRY_1323, [arg_0])
}

extern "C" fn native_subr_1324(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1324, ENTRY_1324, [arg_0])
}

extern "C" fn native_subr_1325(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1325, ENTRY_1325, [arg_0])
}

extern "C" fn native_subr_1327(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1327, ENTRY_1327, [arg_0])
}

extern "C" fn native_subr_1334(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1334, ENTRY_1334, [arg_0])
}

extern "C" fn native_subr_1336(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1336, ENTRY_1336, [arg_0])
}

extern "C" fn native_subr_1337(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1337, ENTRY_1337, [arg_0])
}

extern "C" fn native_subr_1338(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1338, ENTRY_1338, [arg_0])
}

extern "C" fn native_subr_1341(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1341, ENTRY_1341, [arg_0])
}

extern "C" fn native_subr_1357(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1357, ENTRY_1357, [arg_0])
}

extern "C" fn native_subr_1361(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1361, ENTRY_1361, [arg_0])
}

extern "C" fn native_subr_1362(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1362, ENTRY_1362, [arg_0])
}

extern "C" fn native_subr_1363(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1363, ENTRY_1363, [arg_0])
}

extern "C" fn native_subr_1364(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1364, ENTRY_1364, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1365(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1365, ENTRY_1365, [arg_0, arg_1])
}

extern "C" fn native_subr_1366() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1366, ENTRY_1366, [])
}

extern "C" fn native_subr_1367(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1367, ENTRY_1367, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1368(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1368, ENTRY_1368, [arg_0])
}

extern "C" fn native_subr_1369(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1369, ENTRY_1369, [arg_0, arg_1])
}

extern "C" fn native_subr_1370(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1370, ENTRY_1370, [arg_0, arg_1])
}

extern "C" fn native_subr_1371(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1371, ENTRY_1371, [arg_0])
}

extern "C" fn native_subr_1372(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1372, ENTRY_1372, [arg_0])
}

extern "C" fn native_subr_1373() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1373, ENTRY_1373, [])
}

extern "C" fn native_subr_1374() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1374, ENTRY_1374, [])
}

extern "C" fn native_subr_1375(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1375, ENTRY_1375, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1376() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1376, ENTRY_1376, [])
}

extern "C" fn native_subr_1377() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1377, ENTRY_1377, [])
}

extern "C" fn native_subr_1378() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1378, ENTRY_1378, [])
}

extern "C" fn native_subr_1379(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1379, ENTRY_1379, [arg_0])
}

extern "C" fn native_subr_1380(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1380, ENTRY_1380, [arg_0])
}

extern "C" fn native_subr_1381(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1381, ENTRY_1381, [arg_0])
}

extern "C" fn native_subr_1382() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1382, ENTRY_1382, [])
}

extern "C" fn native_subr_1383() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1383, ENTRY_1383, [])
}

extern "C" fn native_subr_1384() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1384, ENTRY_1384, [])
}

extern "C" fn native_subr_1385() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1385, ENTRY_1385, [])
}

extern "C" fn native_subr_1386(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1386, ENTRY_1386, [arg_0])
}

extern "C" fn native_subr_1387(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1387, ENTRY_1387, [arg_0])
}

extern "C" fn native_subr_1388(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1388, ENTRY_1388, [arg_0])
}

extern "C" fn native_subr_1389(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1389, ENTRY_1389, [arg_0])
}

extern "C" fn native_subr_1390() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1390, ENTRY_1390, [])
}

extern "C" fn native_subr_1391(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1391, ENTRY_1391, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_1392(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1392, ENTRY_1392, [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5])
}

extern "C" fn native_subr_1393(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1393, ENTRY_1393, [arg_0])
}

extern "C" fn native_subr_1394(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1394, ENTRY_1394, [arg_0])
}

extern "C" fn native_subr_1395(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1395, ENTRY_1395, [arg_0])
}

extern "C" fn native_subr_1396() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1396, ENTRY_1396, [])
}

extern "C" fn native_subr_1397(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1397, ENTRY_1397, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1398(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1398, ENTRY_1398, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1399(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1399, ENTRY_1399, [arg_0])
}

extern "C" fn native_subr_1400(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1400, ENTRY_1400, [arg_0, arg_1])
}

extern "C" fn native_subr_1401(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1401, ENTRY_1401, [arg_0, arg_1])
}

extern "C" fn native_subr_1402(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
    arg_5: super::runtime::NativeWord,
    arg_6: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(
        1402,
        ENTRY_1402,
        [arg_0, arg_1, arg_2, arg_3, arg_4, arg_5, arg_6],
    )
}

extern "C" fn native_subr_1403(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1403, ENTRY_1403, [arg_0, arg_1])
}

extern "C" fn native_subr_1404(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1404, ENTRY_1404, [arg_0, arg_1])
}

extern "C" fn native_subr_1405(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1405, ENTRY_1405, [arg_0, arg_1])
}

extern "C" fn native_subr_1406(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1406, ENTRY_1406, [arg_0, arg_1])
}

extern "C" fn native_subr_1407() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1407, ENTRY_1407, [])
}

extern "C" fn native_subr_1408() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1408, ENTRY_1408, [])
}

extern "C" fn native_subr_1409() -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1409, ENTRY_1409, [])
}

extern "C" fn native_subr_1410(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1410, ENTRY_1410, [arg_0])
}

extern "C" fn native_subr_1411(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1411, ENTRY_1411, [arg_0])
}

extern "C" fn native_subr_1412(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1412, ENTRY_1412, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1413(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1413, ENTRY_1413, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1414(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1414, ENTRY_1414, [arg_0, arg_1])
}

extern "C" fn native_subr_1415(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1415, ENTRY_1415, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1416(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1416, ENTRY_1416, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1417(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1417, ENTRY_1417, [arg_0])
}

extern "C" fn native_subr_1418(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1418, ENTRY_1418, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1419(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1419, ENTRY_1419, [arg_0, arg_1])
}

extern "C" fn native_subr_1420(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1420, ENTRY_1420, [arg_0])
}

extern "C" fn native_subr_1421(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1421, ENTRY_1421, [arg_0])
}

extern "C" fn native_subr_1422(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1422, ENTRY_1422, [arg_0, arg_1])
}

extern "C" fn native_subr_1423(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1423, ENTRY_1423, [arg_0])
}

extern "C" fn native_subr_1424(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1424, ENTRY_1424, [arg_0])
}

extern "C" fn native_subr_1425(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1425, ENTRY_1425, [arg_0])
}

extern "C" fn native_subr_1426(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1426, ENTRY_1426, [arg_0])
}

extern "C" fn native_subr_1427(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1427, ENTRY_1427, [arg_0, arg_1])
}

extern "C" fn native_subr_1428(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1428, ENTRY_1428, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1429(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
    arg_4: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1429, ENTRY_1429, [arg_0, arg_1, arg_2, arg_3, arg_4])
}

extern "C" fn native_subr_1430(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1430, ENTRY_1430, [arg_0])
}

extern "C" fn native_subr_1431(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1431, ENTRY_1431, [arg_0])
}

extern "C" fn native_subr_1432(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1432, ENTRY_1432, [arg_0])
}

extern "C" fn native_subr_1433(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1433, ENTRY_1433, [arg_0])
}

extern "C" fn native_subr_1434(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1434, ENTRY_1434, [arg_0])
}

extern "C" fn native_subr_1435(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1435, ENTRY_1435, [arg_0])
}

extern "C" fn native_subr_1436(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1436, ENTRY_1436, [arg_0])
}

extern "C" fn native_subr_1437(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1437, ENTRY_1437, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1438(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1438, ENTRY_1438, [arg_0, arg_1])
}

extern "C" fn native_subr_1439(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1439, ENTRY_1439, [arg_0])
}

extern "C" fn native_subr_1440(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1440, ENTRY_1440, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1441(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1441, ENTRY_1441, [arg_0, arg_1])
}

extern "C" fn native_subr_1442(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1442, ENTRY_1442, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1443(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1443, ENTRY_1443, [arg_0, arg_1])
}

extern "C" fn native_subr_1444(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1444, ENTRY_1444, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1445(arg_0: super::runtime::NativeWord) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1445, ENTRY_1445, [arg_0])
}

extern "C" fn native_subr_1446(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1446, ENTRY_1446, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1447(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1447, ENTRY_1447, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1448(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1448, ENTRY_1448, [arg_0, arg_1])
}

extern "C" fn native_subr_1449(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1449, ENTRY_1449, [arg_0, arg_1, arg_2])
}

extern "C" fn native_subr_1450(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1450, ENTRY_1450, [arg_0, arg_1])
}

extern "C" fn native_subr_1451(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1451, ENTRY_1451, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1452(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
    arg_2: super::runtime::NativeWord,
    arg_3: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1452, ENTRY_1452, [arg_0, arg_1, arg_2, arg_3])
}

extern "C" fn native_subr_1453(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1453, ENTRY_1453, [arg_0, arg_1])
}

extern "C" fn native_subr_1454(
    arg_0: super::runtime::NativeWord,
    arg_1: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::call_fixed_subr(1454, ENTRY_1454, [arg_0, arg_1])
}
