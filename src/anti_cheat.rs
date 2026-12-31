use crate::lisp::cached_symbol;
use crate::lisp::types::LispErrorKind;
use std::fs;
use std::path::Path;

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn rust_files_below(relative: &str) -> Vec<std::path::PathBuf> {
    fn visit(directory: &Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in fs::read_dir(directory).expect("read anti-cheat source directory") {
            let path = entry.expect("read anti-cheat directory entry").path();
            if path.is_dir() {
                visit(&path, files);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    visit(&repo_root().join(relative), &mut files);
    files.sort();
    files
}

/// Every Rust file the facade/spelling gates must scan.  The Lisp runtime
/// tree plus the frontends and binaries: silent fallbacks have historically
/// hidden in src/tty.rs, which sat outside the original src/lisp scope.
fn facade_gate_files() -> Vec<std::path::PathBuf> {
    let mut files = rust_files_below("src/lisp");
    files.extend(rust_files_below("src/bin"));
    for extra in [
        "src/tty.rs",
        "src/batch.rs",
        "src/startup.rs",
        "src/buffer.rs",
        "src/overlay.rs",
        "src/compat.rs",
    ] {
        let path = repo_root().join(extra);
        if path.exists() {
            files.push(path);
        }
    }
    files
}

pub(crate) fn repo_does_not_define_batch_report_delegation() {
    let delegation_files = ["src/compat.rs", "src/batch.rs", "src/bin/compat-harness.rs"];
    let banned_tokens = [
        concat!("ORACLE_BATCH_", "REPORT_OVERRIDES"),
        concat!("should_delegate_", "batch_report("),
        concat!("maybe_delegate_", "batch_report("),
        concat!("delegated_", "emaxx_artifacts("),
        concat!("compat-harness ", "delegated"),
        concat!("ORACLE_BATCH_", "REPORT_BRIDGES"),
        concat!("should_bridge_", "batch_report("),
        concat!("maybe_bridge_", "batch_report("),
        concat!("bridge_", "batch_report("),
        concat!("oracle batch ", "delegation"),
    ];

    for relative in delegation_files {
        let text =
            fs::read_to_string(repo_root().join(relative)).expect("read anti-cheat source file");
        for banned in banned_tokens {
            assert!(
                !text.contains(banned),
                "{relative} unexpectedly contains banned delegation token `{banned}`"
            );
        }
    }
}

fn batch_production_source(text: &str) -> &str {
    // An inline cfg(test) on a local binding is not the end of production
    // code. Stop only at the trailing test module: the earlier spelling
    // skipped the startup/load-path code after the bootstrap permit.
    text.split_once("\n#[cfg(test)]\nmod tests {")
        .expect("batch driver must have an explicit trailing test-module boundary")
        .0
}

pub(crate) fn production_batch_driver_can_only_call_audited_compat_helpers() {
    let text =
        fs::read_to_string(repo_root().join("src/batch.rs")).expect("read production batch driver");
    let production = batch_production_source(&text);
    let allowed = [
        "BATCH_RESULT_FILE_ENV",
        "DUMP_SOURCE_DIRECTORY_ENV",
        "boot_environment_read_guard",
        "canonicalize_path",
        // Like project_root, this only wraps a compile-time env! value in
        // PathBuf. It neither consults oracle configuration nor executes
        // another editor; the configured path is part of the built binary.
        "configured_gnu_source_root",
        "project_root",
        "relative_test_path",
    ];
    let reference =
        regex::Regex::new(r"compat::([A-Za-z0-9_]+)").expect("compile compat-reference pattern");
    for capture in reference.captures_iter(production) {
        let helper = &capture[1];
        assert!(
            allowed.contains(&helper),
            "production batch driver calls unaudited compat helper `{helper}`"
        );
    }
    for banned in [
        concat!("load_oracle_", "local_config"),
        concat!("oracle_helper_", "path"),
        concat!("emacs_", "binary"),
        concat!("Command::", "new"),
    ] {
        assert!(
            !production.contains(banned),
            "production batch driver contains oracle execution token `{banned}`"
        );
    }
}

pub(crate) fn runtime_code_does_not_shell_out_to_oracle_emacs() {
    let runtime_files = [
        "src/lisp/eval.rs",
        "src/lisp/primitives.rs",
        "src/buffer.rs",
        "src/main.rs",
        "src/startup.rs",
        "src/lib.rs",
    ];
    let banned_tokens = [
        concat!("load_oracle_", "local_config()"),
        concat!("load_oracle_", "local_config("),
        concat!("oracle_helper_", "path("),
        concat!("lcms_", "oracle("),
        concat!("compat_lcms2_", "available("),
        concat!("Command::new", "(&local.emacs_binary)"),
        concat!("provided_features.push", "(\"lcms2\")"),
    ];

    for relative in runtime_files {
        let text =
            fs::read_to_string(repo_root().join(relative)).expect("read runtime anti-cheat file");
        for banned in banned_tokens {
            assert!(
                !text.contains(banned),
                "{relative} unexpectedly contains banned oracle-runtime token `{banned}`"
            );
        }
    }
}

pub(crate) fn runtime_does_not_publish_generated_or_compat_loaddefs() {
    let runtime_files = [
        "src/lisp/eval.rs",
        "src/lisp/eval/bindings.rs",
        "src/lisp/eval/macros.rs",
        "src/lisp/eval/runtime.rs",
        "src/lisp/primitives/dispatch.rs",
    ];
    let banned_tokens = [
        concat!("mod generated_", "autoloads"),
        concat!("generated_loaddefs_", "available"),
        concat!("generated_dumped_", "autoload("),
        concat!("generated_dumped_", "function("),
        concat!("generated_dumped_", "variable("),
        concat!("visible_builtin_", "autoload_function"),
        concat!("is_compat_", "preloaded_feature"),
    ];
    for relative in runtime_files {
        let text = fs::read_to_string(repo_root().join(relative))
            .expect("read loaddefs anti-cheat source file");
        for banned in banned_tokens {
            assert!(
                !text.contains(banned),
                "{relative} unexpectedly contains generated-loaddefs runtime token `{banned}`"
            );
        }
    }
}

pub(crate) fn runtime_keeps_interpreter_metadata_out_of_lisp_symbol_plists() {
    let banned_properties = [
        concat!("emaxx-", "struct-slot"),
        concat!("emaxx-", "struct-type"),
        concat!("emaxx-", "struct-slots"),
        concat!("emaxx-", "struct-defaults"),
        concat!("emaxx-", "struct-slot-descs"),
        concat!("emaxx-", "struct-sequence-type"),
        concat!("emaxx-", "struct-accessors"),
        concat!("emaxx-", "gv-setter"),
        concat!("emaxx-", "gv-setter-handler"),
        concat!("emaxx-", "function-arglist"),
        concat!("emaxx-", "cl-defgeneric-implicit"),
        concat!("emaxx-", "cl-defgeneric-lambda-list"),
        concat!("emaxx-", "cl-defgeneric-documentation"),
        concat!("emaxx-", "cl-defgeneric-argument-precedence-order"),
        concat!("emaxx-", "cl-defmethod-specializers"),
        concat!("emaxx-", "cl-defmethod-introspection"),
        concat!("emaxx-", "cl-defmethod-documentation"),
    ];

    for path in facade_gate_files() {
        if path
            .components()
            .any(|component| component.as_os_str() == "tests")
            || path.file_name().is_some_and(|name| name == "tests.rs")
        {
            continue;
        }
        let text = fs::read_to_string(&path).expect("read Lisp runtime source file");
        for property in banned_properties {
            let property_pattern = regex::Regex::new(&format!(
                r"(?:^|[^A-Za-z0-9_-]){}(?:[^A-Za-z0-9_-]|$)",
                regex::escape(property)
            ))
            .expect("compile internal-property pattern");
            assert!(
                !property_pattern.is_match(&text),
                "{} exposes interpreter metadata through Lisp property `{property}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }

    assert!(
        !repo_root().join("src/lisp/eval/preload.rs").exists(),
        "the deleted compatibility preload module must not return"
    );
}

pub(crate) fn runtime_does_not_reintroduce_removed_private_lisp_state() {
    let banned_names = [
        concat!("emaxx", "--visited-remote-prefix"),
        concat!("emaxx", "--active-minibuffer"),
        concat!("emaxx", "--active-minibuffer-window"),
        concat!("emaxx", "--minibuffer-depth"),
        concat!("emaxx", "--minibuffer-prompt"),
        concat!("emaxx-", "root-window"),
        concat!("emaxx-", "minibuffer-window"),
        concat!("emaxx-", "minibuffer-selected-window"),
        concat!("emaxx", "--treesit-linecol-cache"),
        concat!("emaxx", "--buffer-menu-entries"),
        concat!("emaxx", "--default-region-extract-function"),
        concat!("emaxx-default-region-", "insert-function"),
        concat!("emaxx", "--default-revert-buffer-function"),
    ];

    for path in facade_gate_files() {
        if path
            .components()
            .any(|component| component.as_os_str() == "tests")
            || path.file_name().is_some_and(|name| name == "tests.rs")
        {
            continue;
        }
        let text = fs::read_to_string(&path).expect("read Lisp runtime source file");
        for name in banned_names {
            assert!(
                !text.contains(name),
                "{} reintroduces removed private Lisp state `{name}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }
}

pub(crate) fn runtime_contains_no_project_private_lisp_namespace() {
    // This spelling gate is deliberately paired with the semantic ownership
    // gates: every native dispatch arm must be GNU C-owned, and the project
    // may ship no replacement Elisp.  A different prefix therefore cannot
    // turn a renamed bridge into an allowed implementation.
    let banned_namespaces = [concat!("emaxx", "--"), concat!("__", "emaxx")];
    for path in facade_gate_files() {
        if path
            .components()
            .any(|component| component.as_os_str() == "tests")
            || path.file_name().is_some_and(|name| name == "tests.rs")
        {
            continue;
        }
        let text = fs::read_to_string(&path).expect("read Lisp runtime source file");
        for namespace in banned_namespaces {
            assert!(
                !text.contains(namespace),
                "{} contains forbidden project-private Lisp namespace `{namespace}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }
}

pub(crate) fn runtime_does_not_reintroduce_removed_elisp_or_non_gnu_dispatch() {
    let banned_arms = [
        concat!("\"list-", "buffers\" =>"),
        concat!("\"list-buffers-", "noselect\" =>"),
        concat!("\"Buffer-menu-", "buffer\" =>"),
        concat!("\"treesit--linecol-", "cache\" =>"),
        concat!("\"treesit--linecol-cache-", "set\" =>"),
        concat!("\"treesit--linecol-", "at\" =>"),
        concat!("\"revert-", "buffer\" =>"),
        concat!("\"buffer-stale--default-", "function\" =>"),
        concat!("\"save-", "buffer\" =>"),
        concat!("\"ask-user-about-supersession-", "threat\" =>"),
        concat!("\"rename-visited-", "file\" =>"),
        concat!("\"file-name-", "split\" =>"),
        concat!("\"file-name-sans-", "extension\" =>"),
        concat!("\"file-name-sans-", "versions\" =>"),
        concat!("\"file-name-", "base\" =>"),
        concat!("\"file-name-", "extension\" =>"),
        concat!("\"make-temp-", "file\" =>"),
        concat!("\"advice-", "add\" =>"),
        concat!("\"advice-", "remove\" =>"),
        concat!("\"advice-member-", "p\" =>"),
        concat!("\"add-", "function\" =>"),
        concat!("\"remove-", "function\" =>"),
        concat!("\"define-", "advice\" =>"),
        concat!("\"emaxx", "--apply-around-advice\" =>"),
        concat!("\"emaxx", "--apply-after-advice\" =>"),
        concat!("\"emaxx", "--cl-generic-remove-loadhist-method\" =>"),
        concat!("\"get-char-code-", "property\" =>"),
        concat!("\"put-char-code-", "property\" =>"),
        concat!("\"char-code-property-", "description\" =>"),
        concat!("\"emaxx", "--general-category-description\" =>"),
    ];

    for path in facade_gate_files() {
        if path
            .components()
            .any(|component| component.as_os_str() == "tests")
            || path.file_name().is_some_and(|name| name == "tests.rs")
        {
            continue;
        }
        let text = fs::read_to_string(&path).expect("read Lisp runtime source file");
        for arm in banned_arms {
            assert!(
                !text.contains(arm),
                "{} reintroduces forbidden native dispatch arm `{arm}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }
}

pub(crate) fn runtime_native_dispatch_calls_only_configured_gnu_c_primitives() {
    // Calling `primitives::call` bypasses the ordinary Lisp function cell.
    // It is therefore valid only for a configured GNU C primitive.  This
    // gate specifically prevents repeats of the old timer scheduler calling
    // GNU-Elisp-owned `timerp` through the native dispatcher.
    // Match every spelling that reaches the native dispatcher with a literal
    // name: `primitives::call(`, `super::call(`, bare `call(` under a glob
    // import, and any future `.call(` method route.  The old pattern only
    // knew the fully-qualified spelling, so a dispatch module's
    // `super::call(interp, "buffer-narrowed-p", ...)` -- a Lisp-owned name
    // natively dispatched in the mode-line path -- sat in its blind spot
    // (finding 67, reported by the second audit).
    let direct_native_call = regex::Regex::new(r#"(?s)\bcall\s*\(\s*[^,()]+,\s*"([^"]+)""#)
        .expect("compile direct-native-call pattern");

    for path in facade_gate_files() {
        if path
            .components()
            .any(|component| component.as_os_str() == "tests")
            || path.file_name().is_some_and(|name| name == "tests.rs")
        {
            continue;
        }
        let source = fs::read_to_string(&path).expect("read Lisp runtime source file");
        for capture in direct_native_call.captures_iter(&source) {
            let name = &capture[1];
            assert_eq!(
                crate::lisp::primitives::generated_gnu_c_primitive_available(name),
                Some(true),
                "{} bypasses the Lisp function cell for non-C owner `{name}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }
}

#[derive(Clone, Copy)]
struct NativeCFastPathContract {
    primitive: &'static str,
    owner: &'static str,
    contract_test: &'static str,
}

const EXACT_NATIVE_C_FAST_PATHS: &[NativeCFastPathContract] = &[
    NativeCFastPathContract {
        primitive: "+",
        owner: "data.c:Fplus",
        contract_test: "native_arithmetic_follows_data_c_fixnum_and_fallback_paths",
    },
    NativeCFastPathContract {
        primitive: "-",
        owner: "data.c:Fminus",
        contract_test: "native_arithmetic_follows_data_c_fixnum_and_fallback_paths",
    },
    NativeCFastPathContract {
        primitive: "stringp",
        owner: "data.c:Fstringp",
        contract_test: "native_stringp_is_a_tag_test_without_an_active_runtime",
    },
    NativeCFastPathContract {
        primitive: "<",
        owner: "data.c:Flss",
        contract_test: "native_numeric_comparisons_follow_data_c_fixnum_path",
    },
    NativeCFastPathContract {
        primitive: "<=",
        owner: "data.c:Fleq",
        contract_test: "native_numeric_comparisons_follow_data_c_fixnum_path",
    },
    NativeCFastPathContract {
        primitive: "=",
        owner: "data.c:Feqlsign",
        contract_test: "native_numeric_comparisons_follow_data_c_fixnum_path",
    },
    NativeCFastPathContract {
        primitive: ">",
        owner: "data.c:Fgtr",
        contract_test: "native_numeric_comparisons_follow_data_c_fixnum_path",
    },
    NativeCFastPathContract {
        primitive: ">=",
        owner: "data.c:Fgeq",
        contract_test: "native_numeric_comparisons_follow_data_c_fixnum_path",
    },
    NativeCFastPathContract {
        primitive: "apply",
        owner: "eval.c:Fapply",
        contract_test: "native_apply_spreads_the_final_list_into_funcall_words",
    },
    NativeCFastPathContract {
        primitive: "aref",
        owner: "data.c:Faref",
        contract_test: "native_aref_aset_type_of_and_autoload_do_load_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "aset",
        owner: "data.c:Faset",
        contract_test: "native_aref_aset_type_of_and_autoload_do_load_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "assq",
        owner: "fns.c:Fassq",
        contract_test: "native_assq_uses_the_fns_c_cons_walk",
    },
    NativeCFastPathContract {
        primitive: "atom",
        owner: "data.c:Fatom",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "autoload-do-load",
        owner: "eval.c:Fautoload_do_load",
        contract_test: "native_aref_aset_type_of_and_autoload_do_load_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "bare-symbol-p",
        owner: "data.c:Fbare_symbol_p",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "car",
        owner: "data.c:Fcar",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "car-safe",
        owner: "data.c:Fcar_safe",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "cdr",
        owner: "data.c:Fcdr",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "cdr-safe",
        owner: "data.c:Fcdr_safe",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "char-table-extra-slot",
        owner: "chartab.c:Fchar_table_extra_slot",
        contract_test: "native_char_table_reads_and_functionp_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "cons",
        owner: "alloc.c:Fcons",
        contract_test: "native_cons_uses_one_two_word_body",
    },
    NativeCFastPathContract {
        primitive: "consp",
        owner: "data.c:Fconsp",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "eq",
        owner: "data.c:Feq",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "eql",
        owner: "fns.c:Feql",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "fboundp",
        owner: "data.c:Ffboundp",
        contract_test: "native_symbol_tests_and_function_cell_reads_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "funcall",
        owner: "eval.c:Ffuncall",
        contract_test: "native_funcall_dispatches_builtin_on_the_word_abi",
    },
    NativeCFastPathContract {
        primitive: "functionp",
        owner: "eval.c:Ffunctionp",
        contract_test: "native_char_table_reads_and_functionp_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "get",
        owner: "fns.c:Fget",
        contract_test: "native_get_follows_fns_c_word_path",
    },
    NativeCFastPathContract {
        primitive: "gethash",
        owner: "fns.c:Fgethash",
        contract_test: "native_gethash_and_puthash_use_the_subrs_own_lookup",
    },
    NativeCFastPathContract {
        primitive: "identity",
        owner: "fns.c:Fidentity",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "length",
        owner: "fns.c:Flength",
        contract_test: "native_length_uses_fns_c_list_traversal",
    },
    NativeCFastPathContract {
        primitive: "list",
        owner: "alloc.c:Flist",
        contract_test: "native_list_is_the_alloc_c_reverse_cons_loop",
    },
    NativeCFastPathContract {
        primitive: "listp",
        owner: "data.c:Flistp",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "make-closure",
        owner: "alloc.c:Fmake_closure",
        contract_test: "native_make_closure_follows_alloc_c_copy_contract",
    },
    NativeCFastPathContract {
        primitive: "mapcar",
        owner: "fns.c:Fmapcar",
        contract_test: "native_mapcar_follows_fns_c_list_branch",
    },
    NativeCFastPathContract {
        primitive: "maphash",
        owner: "fns.c:Fmaphash",
        contract_test: "native_maphash_calls_each_live_slot_through_funcall",
    },
    NativeCFastPathContract {
        primitive: "max",
        owner: "data.c:Fmax",
        contract_test: "native_string_length_and_fixnum_extrema_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "memq",
        owner: "fns.c:Fmemq",
        contract_test: "native_memq_uses_the_fns_c_cons_walk",
    },
    NativeCFastPathContract {
        primitive: "min",
        owner: "data.c:Fmin",
        contract_test: "native_string_length_and_fixnum_extrema_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "nconc",
        owner: "fns.c:Fnconc",
        contract_test: "native_nconc_follows_fns_c_nconc",
    },
    NativeCFastPathContract {
        primitive: "nlistp",
        owner: "data.c:Fnlistp",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "nreverse",
        owner: "fns.c:Fnreverse",
        contract_test: "native_nreverse_follows_fns_c_list_branch",
    },
    NativeCFastPathContract {
        primitive: "null",
        owner: "data.c:Fnull",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "plist-member",
        owner: "fns.c:Fplist_member",
        contract_test: "native_plist_member_follows_fns_c_pair_traversal",
    },
    NativeCFastPathContract {
        primitive: "puthash",
        owner: "fns.c:Fputhash",
        contract_test: "native_gethash_and_puthash_use_the_subrs_own_lookup",
    },
    NativeCFastPathContract {
        primitive: "symbol-function",
        owner: "data.c:Fsymbol_function",
        contract_test: "native_symbol_tests_and_function_cell_reads_answer_as_their_subrs",
    },
    NativeCFastPathContract {
        primitive: "symbol-value",
        owner: "data.c:Fsymbol_value",
        contract_test: "native_symbol_value_and_type_of_follow_data_c",
    },
    NativeCFastPathContract {
        primitive: "symbolp",
        owner: "data.c:Fsymbolp",
        contract_test: "direct_word_subrs_use_the_gnu_c_fast_and_error_paths",
    },
    NativeCFastPathContract {
        primitive: "type-of",
        owner: "data.c:Ftype_of",
        contract_test: "native_symbol_value_and_type_of_follow_data_c",
    },
    NativeCFastPathContract {
        primitive: "boundp",
        owner: "data.c:Fboundp",
        contract_test: "native_variable_subrs_answer_as_data_c_does",
    },
    NativeCFastPathContract {
        primitive: "default-boundp",
        owner: "data.c:Fdefault_boundp",
        contract_test: "native_variable_subrs_answer_as_data_c_does",
    },
    NativeCFastPathContract {
        primitive: "default-value",
        owner: "data.c:Fdefault_value",
        contract_test: "native_variable_subrs_answer_as_data_c_does",
    },
    NativeCFastPathContract {
        primitive: "local-variable-p",
        owner: "data.c:Flocal_variable_p",
        contract_test: "native_variable_subrs_answer_as_data_c_does",
    },
    NativeCFastPathContract {
        primitive: "set-default",
        owner: "data.c:Fset_default",
        contract_test: "native_variable_subrs_answer_as_data_c_does",
    },
    NativeCFastPathContract {
        primitive: "member",
        owner: "fns.c:Fmember",
        contract_test: "native_member_follows_the_fns_c_walks",
    },
    NativeCFastPathContract {
        primitive: "symbol-with-pos-p",
        owner: "data.c:Fsymbol_with_pos_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "vectorp",
        owner: "data.c:Fvectorp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "bufferp",
        owner: "data.c:Fbufferp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "markerp",
        owner: "data.c:Fmarkerp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "subrp",
        owner: "data.c:Fsubrp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "closurep",
        owner: "data.c:Fclosurep",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "byte-code-function-p",
        owner: "data.c:Fbyte_code_function_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "interpreted-function-p",
        owner: "data.c:Finterpreted_function_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "floatp",
        owner: "data.c:Ffloatp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "integerp",
        owner: "data.c:Fintegerp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "numberp",
        owner: "data.c:Fnumberp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "natnump",
        owner: "data.c:Fnatnump",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "integer-or-marker-p",
        owner: "data.c:Finteger_or_marker_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "number-or-marker-p",
        owner: "data.c:Fnumber_or_marker_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "char-or-string-p",
        owner: "data.c:Fchar_or_string_p",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "arrayp",
        owner: "data.c:Farrayp",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "remove-pos-from-symbol",
        owner: "data.c:Fremove_pos_from_symbol",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "bare-symbol",
        owner: "data.c:Fbare_symbol",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "symbol-with-pos-pos",
        owner: "data.c:Fsymbol_with_pos_pos",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "symbol-name",
        owner: "data.c:Fsymbol_name",
        contract_test: "symbol_name_and_symbol_plist_entries_agree_over_the_samples",
    },
    NativeCFastPathContract {
        primitive: "symbol-plist",
        owner: "data.c:Fsymbol_plist",
        contract_test: "symbol_name_and_symbol_plist_entries_agree_over_the_samples",
    },
    NativeCFastPathContract {
        primitive: "keywordp",
        owner: "data.c:Fkeywordp",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "nth",
        owner: "fns.c:Fnth",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "recordp",
        owner: "data.c:Frecordp",
        contract_test: "word_level_entries_answer_as_gnu_does",
    },
    NativeCFastPathContract {
        primitive: "point",
        owner: "editfns.c:Fpoint",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "point-min",
        owner: "editfns.c:Fpoint_min",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "point-max",
        owner: "editfns.c:Fpoint_max",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "following-char",
        owner: "editfns.c:Ffollowing_char",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "preceding-char",
        owner: "editfns.c:Fprevious_char",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "bolp",
        owner: "editfns.c:Fbolp",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "eolp",
        owner: "editfns.c:Feolp",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "bobp",
        owner: "editfns.c:Fbobp",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "eobp",
        owner: "editfns.c:Feobp",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "current-buffer",
        owner: "buffer.c:Fcurrent_buffer",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "selected-window",
        owner: "window.c:Fselected_window",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "selected-frame",
        owner: "frame.c:Fselected_frame",
        contract_test: "context_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "window-buffer",
        owner: "window.c:Fwindow_buffer",
        contract_test: "window_buffer_and_window_frame_entries_agree_over_the_windows",
    },
    NativeCFastPathContract {
        primitive: "window-frame",
        owner: "window.c:Fwindow_frame",
        contract_test: "window_buffer_and_window_frame_entries_agree_over_the_windows",
    },
    NativeCFastPathContract {
        primitive: "window-top-child",
        owner: "window.c:Fwindow_top_child",
        contract_test: "window_top_child_entry_agrees_over_the_windows",
    },
    NativeCFastPathContract {
        primitive: "/",
        owner: "data.c:Fquo",
        contract_test: "many_entries_answer_as_invoke_subr",
    },
    NativeCFastPathContract {
        primitive: "logand",
        owner: "data.c:Flogand",
        contract_test: "many_entries_answer_as_invoke_subr",
    },
    NativeCFastPathContract {
        primitive: "assoc",
        owner: "fns.c:Fassoc",
        contract_test: "word_level_entries_agree_with_their_primitives",
    },
    NativeCFastPathContract {
        primitive: "delq",
        owner: "fns.c:Fdelq",
        contract_test: "fixed_entries_answer_as_invoke_subr",
    },
    NativeCFastPathContract {
        primitive: "purecopy",
        owner: "alloc.c:Fpurecopy",
        contract_test: "context_entries_agree_with_their_primitives",
    },
];

/// Deliberate semantic differences from GNU C require Ray's explicit approval
/// plus a regression test and a defensible written reason.  This list is empty
/// by default; adding an entry makes the exception visible to code review and
/// to the executable gate instead of hiding it inside a fast path.
struct ApprovedNativeCDeviation {
    primitive: &'static str,
    approval: &'static str,
    justification: &'static str,
    contract_test: &'static str,
}

const APPROVED_NATIVE_C_DEVIATIONS: &[ApprovedNativeCDeviation] = &[];

pub(crate) fn native_comp_fast_paths_are_audited_against_gnu_c() {
    use std::collections::BTreeSet;

    // Executable negative controls: a source inventory alone did not catch
    // the old parameter-name and vector-shape false positives.
    use crate::lisp::types::{Env, Value};
    let mut interpreter = crate::lisp::eval::Interpreter::new();
    let mut environment = Env::new();
    let lambda = Value::lambda(
        ["vals", "start", "end"].map(Into::into).to_vec(),
        Vec::new(),
        Value::Nil,
    );
    let vector = Value::vector([
        Value::string("x"),
        Value::Integer(0),
        Value::Integer(1),
        Value::Nil,
    ]);
    assert!(
        crate::lisp::primitives::string_like(&vector).is_none(),
        "CHECK_STRING must not reinterpret an ordinary vector as a string",
    );
    for (name, value, expected) in [
        ("byte-code-function-p", lambda, Value::Nil),
        ("stringp", vector, Value::Nil),
        ("documentation-stringp", vector, Value::Nil),
        ("char-or-string-p", Value::Integer(0x11_0000), Value::T),
    ] {
        assert_eq!(
            crate::lisp::primitives::call(&mut interpreter, name, &[value], &mut environment,)
                .expect("GNU C type predicate"),
            expected,
            "{name} must inspect GNU object tags, not names or payload shapes",
        );
    }

    // This audit also runs outside cfg(test). Exercise the ordinary C-owned
    // entry points here: an existing decoded program must observe an aset
    // store into its original constants vector, not retain an old snapshot.
    let constants = Value::vector([Value::Integer(11)]);
    let code = crate::lisp::primitives::make_shared_string_value_with_multibyte(
        "\u{c0}\u{87}".to_owned(),
        None,
        false,
    );
    let function = crate::lisp::primitives::call(
        &mut interpreter,
        "make-byte-code",
        &[Value::Integer(0), code, constants, Value::Integer(1)],
        &mut environment,
    )
    .expect("alloc.c:Fmake_byte_code");
    assert_eq!(
        interpreter
            .call_function_value(function, None, &[], &mut environment)
            .expect("first bytecode execution"),
        Value::Integer(11),
    );
    crate::lisp::primitives::call(
        &mut interpreter,
        "aset",
        &[constants, Value::Integer(0), Value::Integer(29)],
        &mut environment,
    )
    .expect("data.c:Faset");
    assert_eq!(
        interpreter
            .call_function_value(function, None, &[], &mut environment)
            .expect("bytecode execution after constants-vector mutation"),
        Value::Integer(29),
        "bytecode.c:exec_byte_code must read the original constant vector",
    );

    let runtime_path = repo_root().join("src/lisp/native_comp/runtime.rs");
    let runtime = fs::read_to_string(&runtime_path).expect("read native runtime source");
    let comments =
        regex::Regex::new(r"(?s:/\*.*?\*/)|(?m://.*$)").expect("compile Rust-comment pattern");
    let production = comments.replace_all(&runtime, "");
    let string_literal =
        regex::Regex::new(r#""([^"\\]+)""#).expect("compile native fast-path literal pattern");

    let mut audited_source = String::new();
    for (start, end) in [
        ("fn invoke_context_free_subr", "pub(crate) fn invoke_subr"),
        ("pub(crate) fn invoke_subr", "fn slow_unary_subr"),
        ("fn native_subr_address", "enum DirectFuncallTarget"),
    ] {
        let body = production
            .split_once(start)
            .unwrap_or_else(|| panic!("native runtime lost audited boundary `{start}`"))
            .1
            .split_once(end)
            .unwrap_or_else(|| panic!("native runtime lost audited boundary `{end}`"))
            .0;
        audited_source.push_str(body);
    }
    // Direct subr targets now live in the generated registration objects.
    // Audit the generator's selection as well as runtime dispatch; the ABI
    // regeneration gate checks the emitted table against this generator.
    let generator = fs::read_to_string(repo_root().join("tools/generate_native_subrs.rs"))
        .expect("read native subr generator");
    let generator = comments.replace_all(&generator, "");
    let direct_targets = generator
        .split_once("fn direct_native_target")
        .expect("native generator lost direct target selection")
        .1
        .split_once("fn read_min_arg_constants")
        .expect("native generator lost direct target boundary")
        .0;
    audited_source.push_str(direct_targets);
    let actual = string_literal
        .captures_iter(&audited_source)
        .map(|capture| capture[1].to_owned())
        .filter(|name| {
            crate::lisp::primitives::generated_gnu_c_primitive_available(name) == Some(true)
        })
        .collect::<BTreeSet<_>>();

    let gnu_root = repo_root().join("../emacs/src");
    for test in [
        "native_symbol_value_errors_preserve_the_original_symbol",
        // Symbols now use their interpreter word in every native heap. The
        // former handle-cache lifetime tests are replaced by direct identity,
        // checked decoding, cross-heap lifetime and reclamation contracts.
        "native_symbols_and_immediates_share_the_interpreter_word_across_heaps",
        "live_symbol_access_follows_xsymbol_without_reverse_lookup",
        "native_gc_traces_canonical_symbols_and_reclaims_unreachable_symbols",
        "native_gc_uninterned_symbols_are_weak_across_collectors",
        "native_type_of_leaves_old_struct_policy_to_elisp_advice",
        "native_cl_type_of_uses_object_tags_not_fixnum_variable_cells",
        "native_eq_does_not_materialize_unrelated_cons_fields",
        "native_and_ordinary_eq_preserve_allocated_bignum_identity",
        "native_eq_unwraps_only_positioned_symbols_and_preserves_identity",
        "native_eq_observes_position_flag_enabled_inside_native_call",
        "native_eq_observes_position_flag_disabled_inside_native_call",
        "native_eq_observes_position_flag_set_inside_native_call",
        "native_and_ordinary_position_flag_readers_ignore_lexical_and_detached_cells",
        "native_assq_preserves_uninterned_lexical_binding_identity",
        "native_symbol_value_checks_symbol_before_reading_the_cell",
        "native_byte_code_function_p_checks_closure_and_code_tags",
        "native_string_type_predicates_do_not_read_payloads",
        "native_string_type_predicates_reject_vector_spoofing",
        "native_string_type_predicates_follow_gnu_array_and_character_classes",
        "native_gc_traces_vector_contents_before_sweeping_cons_storage",
        "native_gc_marks_current_cons_fields_car_first",
        "native_gc_ordinary_subr_route_preserves_vector_element_identity",
        "native_gc_traces_unencoded_vectors_and_native_cycles",
        "native_gc_traces_interpreter_roots_and_current_native_fields",
        "native_gc_finishes_weak_table_marking_before_sweeping",
        "native_gc_weak_tables_reach_a_fixed_point_before_sweeping",
    ] {
        assert!(
            runtime.contains(&format!("fn {test}")),
            "native runtime lost its required GNU C contract `{test}`"
        );
    }
    let mut declared = BTreeSet::new();
    for (file, tests) in [
        (
            "src/lisp/eval/symbol_cells.rs",
            &[
                "a_symbol_and_its_name_address_one_cell",
                "two_uninterned_symbols_of_one_name_are_two_variables",
                "bound_values_enumerate_in_first_binding_order_and_a_rebinding_moves_last",
                "a_cloned_table_does_not_share_cells_and_flags_follow_the_symbol",
                "a_cells_native_word_is_cleared_by_every_data_c_write_transition",
            ][..],
        ),
        (
            "src/lisp/primitives/search.rs",
            &[
                "c_string_match_folds_only_ascii_and_preserves_match_data",
                "c_string_match_converts_the_pattern_to_unibyte_before_compilation",
            ][..],
        ),
        (
            "src/lisp/primitives/loading/tests.rs",
            &[
                "eval_buffer_uses_the_supplied_history_filename_without_visiting_it",
                "eval_buffer_checks_a_non_nil_history_filename_even_for_an_empty_buffer",
                "eval_buffer_loads_unchanged_gnu_source_before_the_macroexpander_is_defined",
                "eval_buffer_uses_the_history_suffix_to_disable_eager_macroexpansion",
                "eval_buffer_nil_filename_records_an_independent_nil_history_entry",
                "load_source_callback_receives_gnu_arguments_and_owns_the_return_value",
                "load_source_callback_observes_and_restores_the_outer_c_bindings",
                "load_source_callback_nonlocal_exit_unwinds_even_with_noerror",
                "load_source_callback_reads_the_detached_c_slot",
                "load_recursion_limit_counts_only_the_same_file_and_restores_the_stack",
                "load_search_does_not_rewrite_a_missing_repeated_directory_filename",
                "load_search_obeys_the_gnu_suffix_list_instead_of_a_private_vm_preference",
                "load_search_expands_home_from_the_lisp_process_environment",
                "load_search_nil_path_uses_the_current_buffers_default_directory",
                "openp_t_predicate_opens_the_file_instead_of_calling_t_as_a_function",
                "openp_function_predicate_skips_a_directory_without_dir_ok",
                "openp_directory_predicate_must_return_the_dir_ok_symbol",
                "openp_validates_all_suffix_cars_but_does_not_require_a_proper_list",
                "load_suffix_product_reads_c_slots_and_obeys_gnu_tail_iteration",
                "load_search_newer_stays_in_first_directory_and_preserves_suffix_ties",
            ][..],
        ),
        (
            "src/lisp/primitives/loading/file.rs",
            &[
                "source_handoff_closes_the_selected_descriptor_before_calling_elisp",
                "direct_load_keeps_the_selected_inode_when_its_filename_is_replaced",
            ][..],
        ),
        (
            "src/lisp/eval/core.rs",
            &[
                "position_flag_relocation_tracks_alias_bindings_and_buffer_selection",
                "position_flag_relocation_survives_moves_and_clones_independently",
                "load_path_forwarding_preserves_the_original_list",
                "load_path_forwarding_exposes_spliced_directories",
                "load_path_forwarding_tracks_binding_restore_and_buffer_selection",
                "load_path_forwarding_keeps_detached_c_roots_without_stale_snapshots",
                "load_path_forwarding_loader_uses_the_c_slot_after_makunbound",
            ][..],
        ),
        (
            "src/batch.rs",
            &[
                "load_path_forwarding_supports_unchanged_gnu_startup_splicing",
                "batch_top_level_uses_the_form_installed_by_gnu_startup",
                "startup_process_modes_preserve_gnu_initialization_phases",
                "session_path_does_not_discover_the_gnu_test_tree",
            ][..],
        ),
        (
            "src/lisp/primitives/dispatch/display.rs",
            &[
                "clear_message_keeps_current_and_last_displayed_flags_independent",
                "clear_message_callback_preserves_only_current_and_sees_dynamic_guards",
                "clear_message_skips_callbacks_when_gc_or_redisplay_evaluation_is_inhibited",
                "clear_message_logs_callback_signals_without_emitting_another_message",
                "clear_message_unwinds_guards_and_propagates_nonlocal_exits",
                "clear_message_during_minibuffer_entry_observes_activation_before_keymap",
                "clear_message_nonlocal_exit_restores_minibuffer_entry_state",
                "clear_message_reads_the_c_slot_after_lexical_shadowing_and_detachment",
            ][..],
        ),
        (
            "src/startup.rs",
            &[
                "decode_env_path_retains_the_unibyte_environment_bytes",
                "decode_env_path_quotes_only_unsafe_file_handlers",
                "initialize_load_path_uses_gnu_empty_entry_and_dump_phase_rules",
                "default_load_path_follows_uninstalled_and_out_of_tree_rules",
                "startup_directory_check_uses_search_permission_and_preserves_errno",
            ][..],
        ),
        (
            "src/lisp/bytecode/vm.rs",
            &[
                "bytecode_reads_original_constants_after_vector_mutation",
                "bytecode_reads_original_constants_during_vector_mutation",
                "bytecode_constant_storage_does_not_retain_removed_values",
            ][..],
        ),
        (
            "src/lisp/primitives/tests.rs",
            &[
                "intern_retains_the_supplied_name_and_does_not_replace_it_on_a_hit",
                "intern_uses_gnu_name_copy_and_type_check_boundaries",
                "internal_char_font_accepts_gnu_characters_and_checks_position_first",
                "keymap_parent_primitives_keep_constructor_object_identity",
                "keymap_parent_replacement_keeps_lookup_and_mutation_shared",
            ][..],
        ),
        (
            "src/lisp/eval/tests/eval_03.rs",
            &[
                "eval_lambda_trims_unused_lexical_context_unless_marker_requests_it",
                "interpreted_closure_print_circle_tracks_the_closure_identity",
            ][..],
        ),
    ] {
        let source = fs::read_to_string(repo_root().join(file)).expect("read C contract tests");
        for test in tests {
            assert!(
                source.contains(&format!("fn {test}")),
                "missing C contract {test}"
            );
        }
    }
    for contract in EXACT_NATIVE_C_FAST_PATHS {
        assert!(
            declared.insert(contract.primitive),
            "native C fast-path contract is duplicated for `{}`",
            contract.primitive
        );
        assert_eq!(
            crate::lisp::primitives::generated_gnu_c_primitive_available(contract.primitive),
            Some(true),
            "native fast path `{}` is not an available GNU C primitive",
            contract.primitive
        );
        let (file, function) = contract.owner.split_once(':').unwrap_or_else(|| {
            panic!(
                "native fast path `{}` has malformed GNU owner `{}`",
                contract.primitive, contract.owner
            )
        });
        let owner = fs::read_to_string(gnu_root.join(file)).unwrap_or_else(|error| {
            panic!(
                "read GNU owner {} for `{}`: {error}",
                contract.owner, contract.primitive
            )
        });
        assert!(
            owner.contains(function),
            "GNU owner {} for native fast path `{}` no longer exists",
            contract.owner,
            contract.primitive
        );
        assert!(
            runtime.contains(&format!("fn {}", contract.contract_test)),
            "native fast path `{}` lacks declared contract test `{}`",
            contract.primitive,
            contract.contract_test
        );
    }
    for exception in APPROVED_NATIVE_C_DEVIATIONS {
        assert!(
            declared.insert(exception.primitive),
            "approved native C deviation duplicates `{}`",
            exception.primitive
        );
        assert!(
            exception.approval.starts_with("Ray approved "),
            "native C deviation `{}` lacks Ray's explicit dated approval",
            exception.primitive
        );
        assert!(
            !exception.justification.trim().is_empty(),
            "native C deviation `{}` lacks a written justification",
            exception.primitive
        );
        assert!(
            runtime.contains(&format!("fn {}", exception.contract_test)),
            "native C deviation `{}` lacks regression test `{}`",
            exception.primitive,
            exception.contract_test
        );
    }
    let expected = declared
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        actual, expected,
        "native C fast paths changed without updating the exact-contract or explicitly-approved-deviation inventory"
    );
}

pub(crate) fn bare_runtime_does_not_fabricate_gnu_elisp_owned_variable_values() {
    use crate::lisp::eval::Interpreter;
    use crate::lisp::types::Value;

    let interpreter = Interpreter::new();
    assert_eq!(
        interpreter.symbol_value_key(cached_symbol!("region-extract-function")),
        Some(Value::Nil),
        "casefiddle.c creates region-extract-function as nil before simple.el loads"
    );
    for elisp_owned in [
        "region-insert-function",
        "redisplay-highlight-region-function",
        "redisplay-unhighlight-region-function",
        "url-configuration-directory",
        "url-redirect-buffer",
        "url-retrieve-number-of-calls",
        "url-asynchronous",
        "url-dead-buffer-list",
    ] {
        assert_eq!(
            interpreter.symbol_value(elisp_owned),
            None,
            "bare runtime fabricated GNU Elisp-owned variable `{elisp_owned}`"
        );
    }
}

pub(crate) fn bare_runtime_rejects_gnu_elisp_owned_definition_forms() {
    use crate::lisp::eval::Interpreter;
    use crate::lisp::reader::Reader;
    use crate::lisp::types::{Env, LispError};

    let bare = Interpreter::new();
    assert!(
        !bare.has_feature("ert"),
        "bare runtime pre-provided the GNU emacs-lisp/ert.el feature"
    );
    assert!(
        matches!(
            bare.lookup_function_key(cached_symbol!("read-key"), &Env::new()).map_err(LispError::into_kind),
            Err(LispErrorKind::VoidFunction(missing))
                if matches!(missing.kind(), crate::lisp::types::Kind::Symbol(missing) if missing.name_bytes_eq(b"read-key"))
        ),
        "bare runtime unexpectedly owned GNU subr.el function `read-key`"
    );

    // GNU 30.2 owns these callables in byte-run.el, subr.el, env.el, help.el,
    // files.el, minibuffer.el, keymap.el, emacs-lisp/lisp.el, cc-mode.el, custom.el,
    // cl-macs.el, cl-generic.el, ert.el, ert-x.el, and eieio.el.  A bare host may expose
    // only the GNU C primitives needed to load those files; it must not supply
    // an alternate Rust definition or a pre-provided feature that suppresses
    // the real owner.
    for (name, source) in [
        ("defun", "(defun ownership-probe () nil)"),
        ("when", "(when t nil)"),
        ("rassq-delete-all", "(rassq-delete-all nil nil)"),
        ("assq-delete-all", "(assq-delete-all nil nil)"),
        ("assoc-delete-all", "(assoc-delete-all nil nil)"),
        ("version<=", "(version<= \"1\" \"2\")"),
        ("copy-tree", "(copy-tree nil)"),
        ("flatten-tree", "(flatten-tree nil)"),
        ("split-string", "(split-string \"\")"),
        ("string-trim-left", "(string-trim-left \"\")"),
        ("string-trim-right", "(string-trim-right \"\")"),
        ("shell-quote-argument", "(shell-quote-argument \"x\")"),
        ("setenv", "(setenv \"OWNERSHIP_PROBE\" \"x\")"),
        ("format-prompt", "(format-prompt \"Prompt\" nil)"),
        ("file-relative-name", "(file-relative-name \"a\")"),
        ("locate-user-emacs-file", "(locate-user-emacs-file \"a\")"),
        ("substitute-command-keys", "(substitute-command-keys \"x\")"),
        (
            "display-warning",
            "(display-warning 'ownership-probe \"x\")",
        ),
        ("keymap-set-after", "(keymap-set-after nil \"x\" nil)"),
        (
            "defvar-keymap",
            "(defvar-keymap ownership-probe-map :doc \"ownership probe\")",
        ),
        ("down-list", "(down-list)"),
        ("up-list", "(up-list)"),
        ("beginning-of-defun", "(beginning-of-defun)"),
        ("end-of-defun", "(end-of-defun)"),
        ("region-active-p", "(region-active-p)"),
        ("deactivate-mark", "(deactivate-mark)"),
        ("c-mode", "(c-mode)"),
        ("seq-subseq", "(seq-subseq nil 0)"),
        ("seq-some", "(seq-some #'identity nil)"),
        ("visual-line-mode", "(visual-line-mode)"),
        ("forward-sexp", "(forward-sexp)"),
        ("font-lock-add-keywords", "(font-lock-add-keywords nil nil)"),
        ("facep", "(facep 'default)"),
        ("face-list", "(face-list)"),
        ("face-attribute", "(face-attribute 'default :foreground)"),
        (
            "set-face-attribute",
            "(set-face-attribute 'default nil :foreground \"black\")",
        ),
        ("face-equal", "(face-equal 'default 'default)"),
        (
            "face-differs-from-default-p",
            "(face-differs-from-default-p 'default)",
        ),
        ("emacs-version", "(emacs-version)"),
        (
            "defcustom",
            "(defcustom ownership-probe nil \"ownership probe\")",
        ),
        (
            "custom-declare-variable",
            "(custom-declare-variable 'ownership-probe nil \"ownership probe\")",
        ),
        ("defface", "(defface ownership-probe-face nil \"probe\")"),
        (
            "define-obsolete-face-alias",
            "(define-obsolete-face-alias 'old-probe-face 'default \"30.2\")",
        ),
        ("cl--find-class", "(cl--find-class 'ownership-probe)"),
        ("cl-functionp", "(cl-functionp nil)"),
        ("cl-proclaim", "(cl-proclaim '(special ownership-probe))"),
        ("cl-defstruct", "(cl-defstruct ownership-probe value)"),
        ("cl-deftype", "(cl-deftype ownership-probe () t)"),
        ("cl-typep", "(cl-typep nil t)"),
        (
            "cl-symbol-macrolet",
            "(cl-symbol-macrolet ((ownership-probe nil)) ownership-probe)",
        ),
        ("cl-letf", "(cl-letf ((ownership-probe nil)) nil)"),
        ("cl-struct-define", "(cl-struct-define)"),
        (
            "cl-old-struct-compat-mode",
            "(cl-old-struct-compat-mode -1)",
        ),
        ("cl-prin1", "(cl-prin1 nil)"),
        ("cl-defgeneric", "(cl-defgeneric ownership-probe (value))"),
        ("pcase", "(pcase nil (_ nil))"),
        ("ert-deftest", "(ert-deftest ownership-probe () nil)"),
        ("should-error", "(should-error nil)"),
        ("ert-simulate-command", "(ert-simulate-command '(ignore))"),
        ("defclass", "(defclass ownership-probe nil nil)"),
    ] {
        let form = Reader::new(source)
            .read()
            .expect("parse ownership probe")
            .expect("ownership probe contains one form");
        let result = Interpreter::new().eval(&form, &mut Env::new());
        assert!(
            matches!(result.as_ref().map_err(LispError::kind), Err(LispErrorKind::VoidFunction(missing)) if matches!(missing.kind(), crate::lisp::types::Kind::Symbol(missing) if missing.name_bytes_eq(name.as_bytes()))),
            "bare runtime unexpectedly owned GNU Elisp form `{name}`: {result:?}"
        );
    }
}

pub(crate) fn tty_frontend_does_not_reintroduce_silent_fallback_fabrications() {
    // Removed 2026-08-18: a native file visit that papered over a broken
    // `find-file', and a hand-painted GNU-shaped mode line covering render
    // failures.  Both kept the screen plausible while hiding breakage.
    let banned = [
        concat!("visit_file_", "directly"),
        concat!("-UUU:", "{modified}-"),
    ];
    for path in facade_gate_files() {
        if path.file_name().is_some_and(|name| name == "anti_cheat.rs") {
            continue;
        }
        let text = fs::read_to_string(&path).expect("read gate source file");
        for token in banned {
            assert!(
                !text.contains(token),
                "{} reintroduces a silent fallback fabrication `{token}`",
                path.strip_prefix(repo_root()).unwrap_or(&path).display()
            );
        }
    }
}

/// The oracle's reported `system-configuration'.
fn oracle_reported_configuration(oracle: &Path) -> String {
    crate::compat::oracle_reported_configuration(oracle).expect("query oracle system-configuration")
}

/// The committed C-primitive manifest that is authoritative for the
/// oracle build in front of us.  Each supported platform pins its own
/// (docs/oracle-build-contract.md): the Darwin NS build's surface and a
/// Linux no-window-system build's surface genuinely differ (ns-*, image
/// and GUI subrs), so byte identity is only meaningful per platform.  An
/// oracle from any other configuration is out of contract until its
/// manifest is generated and pinned here.
fn platform_c_manifest(reported_configuration: &str) -> &'static str {
    if reported_configuration.contains("apple-darwin") {
        "src/lisp/primitives/generated_gnu_c_primitives.rs"
    } else if reported_configuration.contains("linux-gnu") {
        "src/lisp/primitives/generated_gnu_c_primitives_linux.rs"
    } else {
        panic!(
            "no pinned manifest for an oracle reporting \
             `{reported_configuration}'; supported contracts are the Darwin \
             NS build and the Linux build -- see docs/oracle-build-contract.md"
        );
    }
}

pub(crate) fn gnu_c_manifest_matches_fresh_regeneration() {
    // A hand edit to the generated manifest could reclassify an Elisp-owned
    // name as C-owned and unlock a native dispatch arm.  Regenerate from the
    // pinned sibling checkout and require byte identity against THIS
    // platform's committed manifest.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the manifest regeneration gate"
    );
    let reported_configuration = oracle_reported_configuration(&oracle);
    let committed_manifest = platform_c_manifest(&reported_configuration);
    let fresh_path =
        std::env::temp_dir().join(format!("emaxx-manifest-regen-{}.rs", std::process::id()));
    let status = std::process::Command::new(&oracle)
        .current_dir(root)
        .args([
            "-Q",
            "--batch",
            "-l",
            "compat/generate_gnu_c_primitive_manifest.el",
            "--eval",
            &format!(
                "(emaxx-generate-gnu-c-primitive-manifest \"../emacs/src\" {:?})",
                fresh_path.display().to_string()
            ),
        ])
        .status()
        .expect("run the GNU C manifest generator with the oracle binary");
    assert!(status.success(), "manifest generator failed");
    let fmt = std::process::Command::new("rustfmt")
        .args(["--edition", "2024"])
        .arg(&fresh_path)
        .status()
        .expect("run rustfmt on the regenerated manifest");
    assert!(fmt.success(), "rustfmt failed on the regenerated manifest");
    let fresh = fs::read_to_string(&fresh_path).expect("read regenerated manifest");
    let committed = fs::read_to_string(root.join(committed_manifest))
        .unwrap_or_else(|error| panic!("read committed manifest {committed_manifest}: {error}"));
    assert_eq!(
        fresh, committed,
        "committed GNU C manifest {committed_manifest} does not match fresh \
         regeneration from the pinned checkout ({reported_configuration})"
    );
    let _ = fs::remove_file(&fresh_path);
}

pub(crate) fn gnu_c_defsym_manifest_matches_fresh_regeneration() {
    // DEFSYM names are interned into the production obarray during image
    // construction.  A hand edit could therefore fabricate a GNU-owned
    // symbol even though the DEFUN manifest and native-dispatch gates stay
    // clean.  Regenerate the source-level inventory from the pinned sibling
    // checkout and require byte identity.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the DEFSYM manifest regeneration gate"
    );
    let fresh_path =
        std::env::temp_dir().join(format!("emaxx-defsym-regen-{}.rs", std::process::id()));
    let status = std::process::Command::new(&oracle)
        .current_dir(root)
        .args([
            "-Q",
            "--batch",
            "-l",
            "compat/generate_gnu_c_defsym_manifest.el",
            "--eval",
            &format!(
                "(emaxx-generate-gnu-c-defsym-manifest \"../emacs/src\" {:?})",
                fresh_path.display().to_string()
            ),
        ])
        .status()
        .expect("run the GNU C DEFSYM manifest generator with the oracle binary");
    assert!(status.success(), "DEFSYM manifest generator failed");
    let fresh = fs::read_to_string(&fresh_path).expect("read regenerated DEFSYM manifest");
    let committed = fs::read_to_string(root.join("src/lisp/primitives/generated_gnu_c_defsyms.rs"))
        .expect("read committed DEFSYM manifest");
    assert_eq!(
        fresh, committed,
        "committed GNU C DEFSYM manifest does not match fresh regeneration from the pinned checkout"
    );
    let _ = fs::remove_file(&fresh_path);
}

/// The target this build's table of lispsym's names is for, as its files
/// are named (`types::symbols' selects the table by the same conditions).
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
const LISPSYM_TARGET: &str = "aarch64_apple_darwin";
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
const LISPSYM_TARGET: &str = "x86_64_unknown_linux_gnu";

/// The words of `$(doc_obj)' in MAKEFILE, a configured src/Makefile:
/// the variable's value with each `$(NAME)' it reaches replaced by that
/// variable's value, and `$(if CONDITION,THEN)' by THEN where CONDITION
/// expands to something.  That is all of make's language doc_obj's
/// values use in the pinned tree; the gate fails on anything else: a
/// variable not assigned exactly once by `=' outside every conditional,
/// a comment in a value, another function.
fn makefile_doc_obj(makefile: &str) -> Vec<String> {
    fn value<'a>(text: &'a str, name: &str) -> &'a str {
        let mut conditionals = 0_usize;
        let mut found = None;
        for line in text.lines() {
            let word = line.split_whitespace().next().unwrap_or("");
            if matches!(word, "ifeq" | "ifneq" | "ifdef" | "ifndef") {
                conditionals += 1;
            } else if word == "endif" {
                conditionals -= 1;
            }
            let Some(rest) = line.strip_prefix(name).map(str::trim_start) else {
                continue;
            };
            if [":=", "::=", "+=", "?=", "!="]
                .iter()
                .any(|operator| rest.starts_with(operator))
            {
                panic!("src/Makefile assigns {name} by another operator than `='");
            }
            let Some(assigned) = rest.strip_prefix('=') else {
                continue;
            };
            assert!(
                found.is_none() && conditionals == 0,
                "src/Makefile assigns {name} twice or under a conditional"
            );
            assert!(
                !assigned.contains('#'),
                "src/Makefile has a comment in the value of {name}"
            );
            found = Some(assigned);
        }
        found.unwrap_or_else(|| panic!("src/Makefile does not assign {name}"))
    }

    fn expand(text: &str, input: &str, depth: usize) -> String {
        assert!(depth < 16, "src/Makefile: $(doc_obj) refers to itself");
        let mut output = String::new();
        let mut rest = input;
        while let Some(dollar) = rest.find('$') {
            output.push_str(&rest[..dollar]);
            let reference = &rest[dollar + 1..];
            assert!(
                reference.starts_with('('),
                "src/Makefile: a `$' that opens no `$(' in {input:?}"
            );
            let mut level = 0_usize;
            let close = reference
                .char_indices()
                .find_map(|(index, character)| {
                    match character {
                        '(' => level += 1,
                        ')' => level -= 1,
                        _ => {}
                    }
                    (level == 0).then_some(index)
                })
                .unwrap_or_else(|| panic!("src/Makefile: an open `$(' in {input:?}"));
            let body = &reference[1..close];
            if let Some(arguments) = body.strip_prefix("if ") {
                let (condition, then) = arguments
                    .split_once(',')
                    .unwrap_or_else(|| panic!("src/Makefile: $({body}) has no THEN part"));
                assert!(
                    !then.contains(','),
                    "src/Makefile: $({body}) has an ELSE part"
                );
                if !expand(text, condition, depth + 1).trim().is_empty() {
                    output.push_str(&expand(text, then, depth + 1));
                }
            } else {
                assert!(
                    body.bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
                    "src/Makefile: $({body}) is neither a variable nor an $(if)"
                );
                output.push_str(&expand(text, value(text, body), depth + 1));
            }
            rest = &reference[close + 1..];
        }
        output.push_str(rest);
        output
    }

    // A backslash before a newline continues the line.
    let text = makefile.replace("\\\n", " ");
    expand(&text, "$(doc_obj)", 0)
        .split_whitespace()
        .map(str::to_owned)
        .collect()
}

/// The names of defsym_name[] in GLOBALS, a globals.h as make-docfile
/// writes it, in order.
fn globals_defsym_names(globals: &str) -> Vec<&str> {
    let (_, after) = globals
        .split_once("static char const *const defsym_name[] = {\n")
        .expect("globals.h declares defsym_name[]");
    let (names, _) = after
        .split_once("};\n")
        .expect("globals.h closes defsym_name[]");
    names
        .lines()
        .map(|line| {
            line.strip_prefix("\t\"")
                .and_then(|line| line.strip_suffix("\","))
                .unwrap_or_else(|| panic!("defsym_name[] has the line {line:?}"))
        })
        .collect()
}

pub(crate) fn lispsym_names_match_fresh_regeneration() {
    // LISPSYM_NAMES is the list of the symbols C names (GNU's Qfoo), each
    // at its index, so a hand edit could add a symbol GNU's build lacks,
    // drop one or move one.  Three checks against the pinned sibling
    // checkout, for the target this build is for: the committed table is
    // what the generator writes from the committed object list (GNU's
    // own make-docfile over it); that list is the configured build's
    // $(doc_obj); and the table compiled in is the defsym_name[] of the
    // globals.h that build made.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the lispsym names regeneration gate"
    );
    let objects_file = format!("compat/lispsym_objects_{LISPSYM_TARGET}.txt");
    let table_file = format!("src/lisp/types/generated_lispsym_names_{LISPSYM_TARGET}.rs");
    let fresh_path =
        std::env::temp_dir().join(format!("emaxx-lispsym-regen-{}.rs", std::process::id()));
    let status = std::process::Command::new(&oracle)
        .current_dir(root)
        .args([
            "-Q",
            "--batch",
            "-l",
            "compat/generate_lispsym_names.el",
            "--eval",
            &format!(
                "(emaxx-generate-lispsym-names \"../emacs\" {objects_file:?} {:?})",
                fresh_path.display().to_string()
            ),
        ])
        .status()
        .expect("run the lispsym names generator with the oracle binary");
    assert!(status.success(), "lispsym names generator failed");
    let fresh = fs::read_to_string(&fresh_path).expect("read regenerated lispsym names");
    let committed = fs::read_to_string(root.join(&table_file))
        .unwrap_or_else(|error| panic!("read committed table {table_file}: {error}"));
    assert_eq!(
        fresh, committed,
        "committed table {table_file} does not match fresh regeneration from \
         {objects_file} and the pinned checkout"
    );
    let _ = fs::remove_file(&fresh_path);

    let objects = fs::read_to_string(root.join(&objects_file))
        .unwrap_or_else(|error| panic!("read committed object list {objects_file}: {error}"));
    let listed: Vec<&str> = objects
        .lines()
        .filter(|line| !line.starts_with('#'))
        .flat_map(str::split_whitespace)
        .collect();
    let makefile = fs::read_to_string(root.join("../emacs/src/Makefile"))
        .expect("read the sibling checkout's configured src/Makefile");
    assert_eq!(
        listed,
        makefile_doc_obj(&makefile),
        "{objects_file} is not $(doc_obj) of the sibling checkout's src/Makefile"
    );

    let globals = fs::read_to_string(root.join("../emacs/src/globals.h"))
        .expect("read the sibling checkout's src/globals.h");
    assert_eq!(
        crate::lisp::types::symbols::LISPSYM_NAMES[..],
        globals_defsym_names(&globals)[..],
        "{table_file} is not defsym_name[] of the sibling checkout's src/globals.h"
    );
}

pub(crate) fn gnu_c_bool_variable_manifest_matches_fresh_regeneration() {
    // This inventory controls data.c-style coercion in every variable store
    // path.  A hand edit could silently make an ordinary Lisp variable act
    // C-forwarded (or stop a real DEFVAR_BOOL from doing so), so compatibility
    // measurements must regenerate it from the pinned GNU sources first.
    let source_root = repo_root().join("../emacs/src");
    assert!(
        source_root.is_dir(),
        "pinned GNU sibling checkout required for the DEFVAR_BOOL manifest regeneration gate"
    );
    let pattern = regex::Regex::new(r#"DEFVAR_BOOL\s*\("([^"]+)""#)
        .expect("compile DEFVAR_BOOL source pattern");
    let mut names = std::collections::BTreeSet::new();
    for entry in fs::read_dir(&source_root).expect("read pinned GNU src directory") {
        let path = entry.expect("read pinned GNU src entry").path();
        if path.extension().is_some_and(|extension| extension == "c") {
            // A few GNU C sources contain non-UTF-8 bytes in comments.
            let bytes = fs::read(&path).expect("read pinned GNU C source");
            let text = String::from_utf8_lossy(&bytes);
            for capture in pattern.captures_iter(&text) {
                names.insert(capture[1].to_string());
            }
        }
    }
    let fresh = names.into_iter().collect::<Vec<_>>();
    assert_eq!(
        crate::lisp::primitives::generated_gnu_c_bool_variables::GNU_C_BOOL_VARIABLES,
        fresh.as_slice(),
        "committed GNU C DEFVAR_BOOL manifest does not match fresh regeneration from the pinned checkout"
    );
}

/// The oracle's own answer to "is this symbol forwarded?", for every
/// DEFVAR_* name in the pinned sources: eval.c:Fdefvaralias refuses a
/// `SYMBOL_FORWARDED' new-alias ("Cannot make a built-in variable an
/// alias") and a forwarded symbol Lisp has localized ("Don't know how to
/// make a buffer-local variable an alias").  A constant candidate
/// (`enable-multibyte-characters', DEFVAR_PER_BUFFER then
/// make_symbol_constant) is refused before either check and is kept on the
/// source's word.  Names it aliases without complaint are plain in this
/// build.
fn probe_oracle_forwarded_variables(
    oracle: &Path,
    candidates: &[String],
) -> (Vec<String>, Vec<String>) {
    let listing = std::env::temp_dir().join(format!(
        "emaxx-forwarded-candidates-{}.txt",
        std::process::id()
    ));
    fs::write(&listing, candidates.join("\n")).expect("write DEFVAR candidate listing");
    let program = format!(
        "(with-temp-buffer (insert-file-contents {:?}) \
         (dolist (name (split-string (buffer-string) \"\\n\" t)) \
           (condition-case e (progn (defvaralias (intern name) 'emaxx--forwarded-probe) \
                                    (princ (format \"PLAIN %s\\n\" name))) \
             (error (princ (format \"%s %s\\n\" \
                (cond ((string-prefix-p \"Cannot make a built-in\" (format \"%s\" (cadr e))) \
                       \"FORWARDED\") \
                      ((string-prefix-p \"Don't know how to make a buffer-local\" \
                                        (format \"%s\" (cadr e))) \
                       \"LOCALIZED\") \
                      ((string-prefix-p \"Cannot make a constant\" (format \"%s\" (cadr e))) \
                       \"CONSTANT\") \
                      (t \"OTHER\")) \
                name))))))",
        listing.display().to_string()
    );
    let output = std::process::Command::new(oracle)
        // Classify C's diagnostics, not locale-dependent quote typography.
        .env("LANG", "C")
        .env("LC_ALL", "C")
        .args(["-Q", "--batch", "--eval", &program])
        .output()
        .expect("run the forwarded-variable probe with the oracle binary");
    let _ = fs::remove_file(&listing);
    assert!(output.status.success(), "forwarded-variable probe failed");
    let text = String::from_utf8_lossy(&output.stdout);
    let mut forwarded = std::collections::BTreeSet::new();
    let mut localized = std::collections::BTreeSet::new();
    for line in text.lines() {
        let Some((kind, name)) = line.split_once(' ') else {
            continue;
        };
        assert_ne!(kind, "OTHER", "unexpected defvaralias outcome for `{name}'");
        if kind != "PLAIN" {
            forwarded.insert(name.to_owned());
        }
        if kind == "LOCALIZED" {
            localized.insert(name.to_owned());
        }
    }
    (
        forwarded.into_iter().collect(),
        localized.into_iter().collect(),
    )
}

/// pdumper.c:dump_roots / alloc.c:garbage_collect: every Lisp object the
/// interpreter holds directly is either a marked root or documented as
/// not one.  A `Value'-typed field of `Interpreter' that the mark phase
/// never visits would be a hidden root: alive in Rust, invisible to weak
/// tables, finalizers and a future image writer.  This scans the struct
/// definition and requires each such field to appear in the root-marking
/// function or in the explicit list below with its GNU reason.
pub(crate) fn interpreter_value_fields_are_gc_roots_or_documented() {
    let source =
        fs::read_to_string(repo_root().join("src/lisp/eval.rs")).expect("read src/lisp/eval.rs");
    let struct_start = source
        .find("pub struct InterpreterState {")
        .expect("InterpreterState payload definition");
    let struct_end = source[struct_start..]
        .find("\n}\n")
        .map(|offset| struct_start + offset)
        .expect("end of InterpreterState payload");
    let field_pattern =
        regex::Regex::new(r"(?m)^    (?:pub(?:\((?:crate|super)\))? )?([a-z_0-9]+): (.+),$")
            .expect("compile field pattern");
    let roots_start = source
        .find("pub(crate) fn weak_hash_reachability(")
        .expect("root-marking function");
    let roots_end = source[roots_start..]
        .find("\n    }\n")
        .map(|offset| roots_start + offset)
        .expect("end of root-marking function");
    // The static roots are marked by a function of their own (every state
    // alive in the process is marked through it); scan both.
    let static_start = source
        .find("pub(crate) fn mark_static_roots_into")
        .expect("static root-marking function");
    let static_end = source[static_start..]
        .find("\n    }\n")
        .map(|offset| static_start + offset)
        .expect("end of static root-marking function");
    let roots = format!(
        "{}\n{}",
        &source[roots_start..roots_end],
        &source[static_start..static_end]
    );
    let roots = roots.as_str();
    assert!(
        field_pattern
            .captures_iter(&source[struct_start..struct_end])
            .any(|field| &field[1] == "globals"),
        "the inventory must inspect the editor payload, not an empty execution shell"
    );
    assert!(roots.contains("self.stack_roots.mark("));
    assert!(roots.contains("roots::mark_source(self, &mut marked, &**context)"));
    assert!(roots.contains("for value in native_roots"));
    assert!(roots.contains("marked.mark(self, value)"));
    // Fields that hold Lisp objects but are not GNU roots, each with the
    // C reason.
    let documented: &[(&str, &str)] = &[
        (
            "vm_stack_pool",
            "released bytecode stacks, cleared before pooling",
        ),
        (
            "finalizers",
            "alloc.c marks a live finalizer's function only through the reached object; an unreached one is doomed and then rooted",
        ),
    ];
    let mut undocumented = Vec::new();
    for capture in field_pattern.captures_iter(&source[struct_start..struct_end]) {
        let (name, kind) = (&capture[1], &capture[2]);
        let holds_objects = ["Value", "SymbolCells", "LocalCells", "BufferLocalBindings"]
            .iter()
            .any(|marker| kind.contains(marker));
        if !holds_objects {
            continue;
        }
        let marked = roots.contains(&format!("self.{name}"));
        let listed = documented.iter().any(|(listed, _)| *listed == name);
        if marked && listed {
            undocumented.push(format!("{name}: both marked and listed as not a root"));
        } else if !marked && !listed {
            undocumented.push(format!("{name}: {kind}"));
        }
    }
    // Parked stacks keep their dynamic bindings, handlers and backtraces in
    // a separate context. Follow those aggregate owners as well as direct
    // Value fields; scanning only InterpreterState would miss this boundary.
    let context = fs::read_to_string(repo_root().join("src/lisp/eval/thread_context.rs"))
        .expect("read parked thread context");
    let definition = context
        .split_once("struct ThreadExecutionContext {")
        .expect("thread context definition")
        .1
        .split_once("\n}")
        .expect("end of thread context")
        .0;
    let trace = context
        .split_once("impl TraceLispRoots for ThreadExecutionContext {")
        .expect("parked context root visitor")
        .1
        .split_once("\n}\n")
        .expect("end of context root visitor")
        .0;
    for field in field_pattern.captures_iter(definition) {
        let (name, kind) = (&field[1], &field[2]);
        if ![
            "Value",
            "SpecialBindingRestore",
            "BacktraceFrame",
            "ActiveHandler",
        ]
        .iter()
        .any(|owner| kind.contains(owner))
        {
            continue;
        }
        if !trace.contains(&format!("self.{name}")) {
            undocumented.push(format!("ThreadExecutionContext::{name}: {kind}"));
        }
    }
    // Signal DATA remains owned even when its condition is nil. Inventory
    // direct Lisp fields in the thread object independently of live stacks:
    // each Lisp field of thread.h's three structs, of process.h's struct
    // Lisp_Process, of emacs-module.c's struct Lisp_Module_Function, of
    // treesit.h's three structs and of font.h's struct font_spec is one
    // that the mark phase's arm for its pseudovector type visits
    // (trace_fields hands eight of the types to trace_thread_object,
    // which follows it, and traces a font's words itself).
    let threads = fs::read_to_string(repo_root().join("src/lisp/eval/threads.rs"))
        .expect("read the thread objects");
    let modules = fs::read_to_string(repo_root().join("src/lisp/modules/mod.rs"))
        .expect("read the module objects");
    let treesit = fs::read_to_string(repo_root().join("src/lisp/eval/treesit.rs"))
        .expect("read the tree-sitter objects");
    let fonts = fs::read_to_string(repo_root().join("src/lisp/primitives/font.rs"))
        .expect("read the font objects");
    let visitor = source
        .split_once("    fn trace_fields(&mut self, value: &Value) {")
        .expect("the mark phase's visitor")
        .1;
    for (objects, object, holder, arm, next_arm) in [
        (
            &threads,
            "pub struct ThreadState",
            "thread",
            "Kind::Thread(thread) => {",
            "Kind::Mutex(mutex) => {",
        ),
        (
            &threads,
            "pub struct LispMutex",
            "mutex",
            "Kind::Mutex(mutex) => {",
            "Kind::CondVar(condvar) => {",
        ),
        (
            &threads,
            "pub struct LispCondVar",
            "condvar",
            "Kind::CondVar(condvar) => {",
            "Kind::Process(process) => {",
        ),
        (
            &source,
            "pub(crate) struct ProcessState",
            "process",
            "Kind::Process(process) => {",
            "Kind::ModuleFunction(function) => {",
        ),
        (
            &modules,
            "pub struct LispModuleFunction",
            "function",
            "Kind::ModuleFunction(function) => {",
            "Kind::TsParser(parser) => {",
        ),
        (
            &treesit,
            "pub struct LispTsParser",
            "parser",
            "Kind::TsParser(parser) => {",
            "Kind::TsNode(node) => {",
        ),
        (
            &treesit,
            "pub struct LispTsNode",
            "node",
            "Kind::TsNode(node) => {",
            "Kind::TsCompiledQuery(query) => {",
        ),
        (
            &treesit,
            "pub struct LispTsQuery",
            "query",
            "Kind::TsCompiledQuery(query) => {",
            "_ => {}",
        ),
        (
            &fonts,
            "pub struct FontSpec",
            "font",
            "Kind::Font(font) => {",
            "Kind::Thread(_)",
        ),
    ] {
        let definition = objects
            .split_once(&format!("{object} {{"))
            .unwrap_or_else(|| panic!("{object} definition"))
            .1
            .split_once("\n}")
            .unwrap_or_else(|| panic!("end of {object}"))
            .0;
        let trace = visitor
            .split_once(arm)
            .unwrap_or_else(|| panic!("reachable {object} visitor"))
            .1
            .split_once(next_arm)
            .unwrap_or_else(|| panic!("end of {object} visitor"))
            .0;
        for field in field_pattern.captures_iter(definition) {
            let (name, kind) = (&field[1], &field[2]);
            if kind.contains("Value") && !trace.contains(&format!("{holder}.{name}")) {
                undocumented.push(format!("{object}::{name}: {kind}"));
            }
        }
    }
    assert!(
        undocumented.is_empty(),
        "interpreter fields holding Lisp objects that the mark phase neither visits nor documents: {undocumented:?}"
    );
}

/// The text of the brace-balanced item whose header starts at START (its
/// first `{' and the matching `}').
fn balanced_block(text: &str, start: usize) -> Option<&str> {
    let open = start + text[start..].find('{')?;
    let mut depth = 0usize;
    for (offset, byte) in text[open..].bytes().enumerate() {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&text[start..=open + offset]);
                }
            }
            _ => {}
        }
    }
    None
}

/// The argument list of the call whose name ends where TEXT starts (its
/// first `(' and the matching `)').
fn call_arguments(text: &str) -> Option<&str> {
    let open = text.find('(')?;
    let mut depth = 0usize;
    for (offset, byte) in text[open..].bytes().enumerate() {
        match byte {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&text[open..=open + offset]);
                }
            }
            _ => {}
        }
    }
    None
}

/// SOURCE as the compiler reads its code: comments (line, block and doc
/// comments) blanked, string and character literals emptied, newlines
/// kept.  A gate that matches code by its text reads this, so that a
/// commented-out call or a name in a string is not taken for code.
fn code_only(source: &str) -> String {
    let bytes = source.as_bytes();
    let word = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let mut out = String::with_capacity(source.len());
    let mut at = 0;
    while at < bytes.len() {
        let byte = bytes[at];
        let next = bytes.get(at + 1).copied();
        if byte == b'/' && next == Some(b'/') {
            while at < bytes.len() && bytes[at] != b'\n' {
                at += 1;
            }
            continue;
        }
        if byte == b'/' && next == Some(b'*') {
            let mut depth = 0usize;
            while at < bytes.len() {
                if bytes[at] == b'/' && bytes.get(at + 1) == Some(&b'*') {
                    depth += 1;
                    at += 2;
                } else if bytes[at] == b'*' && bytes.get(at + 1) == Some(&b'/') {
                    depth -= 1;
                    at += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    if bytes[at] == b'\n' {
                        out.push('\n');
                    }
                    at += 1;
                }
            }
            out.push(' ');
            continue;
        }
        // A raw string: r"..", r#".."#, br"..".
        if (byte == b'r' || (byte == b'b' && next == Some(b'r')))
            && (at == 0 || !word(bytes[at - 1]))
        {
            let mut quote = at + if byte == b'b' { 2 } else { 1 };
            let mut hashes = 0;
            while bytes.get(quote) == Some(&b'#') {
                hashes += 1;
                quote += 1;
            }
            if bytes.get(quote) == Some(&b'"') {
                let mut end = quote + 1;
                while end < bytes.len()
                    && !(bytes[end] == b'"'
                        && bytes[end + 1..].iter().take_while(|&&c| c == b'#').count() >= hashes)
                {
                    if bytes[end] == b'\n' {
                        out.push('\n');
                    }
                    end += 1;
                }
                out.push_str("\"\"");
                at = end + 1 + hashes;
                continue;
            }
        }
        if byte == b'"' {
            let mut end = at + 1;
            while end < bytes.len() && bytes[end] != b'"' {
                if bytes[end] == b'\\' {
                    end += 1;
                } else if bytes[end] == b'\n' {
                    out.push('\n');
                }
                end += 1;
            }
            out.push_str("\"\"");
            at = end + 1;
            continue;
        }
        if byte == b'\'' {
            // A character literal ('x', '\n', '\u{..}'); else a lifetime.
            if next == Some(b'\\') {
                let mut end = at + 3;
                while end < bytes.len() && bytes[end] != b'\'' {
                    end += 1;
                }
                out.push_str("' '");
                at = end + 1;
                continue;
            }
            if let Some(character) = source[at + 1..].chars().next() {
                let after = at + 1 + character.len_utf8();
                if bytes.get(after) == Some(&b'\'') {
                    out.push_str("' '");
                    at = after + 1;
                    continue;
                }
            }
        }
        let character = source[at..]
            .chars()
            .next()
            .expect("a character at a boundary");
        out.push(character);
        at += character.len_utf8();
    }
    out
}

/// The items of the `thread_local!' block BLOCK (its braces included), as
/// the macro reads them: each `static NAME: TYPE = INIT;' item's name and
/// type, whatever its layout, or the text of an item that is not one.
fn thread_local_items(block: &str) -> Vec<Result<(String, String), String>> {
    let item = regex::Regex::new(
        r"^(?s)(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?static\s+([A-Z][A-Z0-9_]*)\s*:\s*([^=]+?)\s*=",
    )
    .expect("compile thread-local item pattern");
    let inner = &block[block.find('{').map_or(0, |open| open + 1)..block.len().saturating_sub(1)];
    let mut items = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (offset, byte) in inner.bytes().enumerate() {
        match byte {
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b';' if depth == 0 => {
                items.push(inner[start..offset].trim());
                start = offset + 1;
            }
            _ => {}
        }
    }
    items.push(inner[start..].trim());
    items
        .into_iter()
        .filter(|text| !text.is_empty())
        .map(|text| match item.captures(text) {
            Some(found) => Ok((
                found[1].to_owned(),
                found[2].split_whitespace().collect::<Vec<_>>().join(" "),
            )),
            None => Err(text.to_owned()),
        })
        .collect()
}

/// Whether TEXT calls PATH with no arguments, as a token: `PATH()' not
/// inside a longer name (for a bare name, not a path's last segment).
fn calls_with_no_arguments(text: &str, path: &str) -> bool {
    let before = if path.contains("::") {
        r"[^\w]"
    } else {
        r"[^\w:]"
    };
    regex::Regex::new(&format!(
        r"(?:^|{before}){}\s*\(\s*\)",
        regex::escape(path).replace("::", r"\s*::\s*")
    ))
    .expect("compile call pattern")
    .is_match(text)
}

/// SOURCE without its `#[cfg(test)]' modules (inline or declared).
fn without_test_modules(source: &str) -> String {
    let module = regex::Regex::new(
        r"(?m)^[ \t]*#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\(crate\))?\s+)?mod\s+[a-z_0-9]+\s*(;|\{)",
    )
    .expect("compile test module pattern");
    let mut kept = String::new();
    let mut rest = source;
    while let Some(found) = module.captures(rest) {
        let whole = found.get(0).expect("the module header");
        kept.push_str(&rest[..whole.start()]);
        let skip = if &found[1] == ";" {
            whole.end()
        } else {
            whole.start()
                + balanced_block(&rest[whole.start()..], 0)
                    .map_or(rest.len() - whole.start(), str::len)
        };
        rest = &rest[skip..];
    }
    kept.push_str(rest);
    kept
}

/// A thread-local that holds Lisp objects must not outlive the runtime's
/// stay on its OS thread: such a root is marked only by a collection on
/// that thread (`mark_static_roots_into' reads the collecting thread's
/// thread-locals), so one left behind names objects another thread's
/// collection frees.  Every `thread_local!' of the runtime (src/, less
/// binaries, test modules and test support) is therefore reset by its
/// module's `release_thread_state' (reached from the runtime's, which every
/// release of the runtime runs) or by the allocation frontier's `take'
/// (which the runtime's release calls), or is listed below with the reason
/// it is the OS thread's own.
///
/// What it checks, on the sources with comments and literals removed:
/// every item of every `thread_local!' block (parsed as the macro's items,
/// whatever their layout; an item it cannot read fails), in a file that is
/// not a test file; that Tenure's Drop and `let_go', where a thread's
/// last hold goes, call `release_thread_state()' and the runtime's release
/// calls `crate::lisp::alloc::Frontier::take()', as tokens; that the Drops
/// of a `Runtime' handle and of a scoped entry call `let_go'; that the
/// runtime is released (`RUNTIME.release(') only in `let_go', Tenure's
/// Drop, a lend (`release_while') and an acquire refused before it
/// recorded a hold (`lock', `Scope::enter'); that each module's
/// `release_thread_state' (and each `Frontier::take') is called, as a
/// token, from another one's; that each item is either reset in its own
/// file's release (or take) body by a write of its whole value, or listed,
/// and not both; that each listed name is an item of that file; and that a
/// type naming a Lisp handle (a Lisp word or handle type, a closure, or a
/// crate type naming one, three levels down) is listed only in the second
/// table.
///
/// What it does not prove: that control reaches a call it finds (a call
/// under a condition counts); that a reset value is the initial one; that a
/// listed reason is true; that a type holds no Lisp object when it keeps one
/// as an integer or a raw pointer (`usize', `*const T'), which the type names
/// do not show, or through a type more than three levels down or outside
/// the crate.  Those rest on the listed reasons and on review.
pub(crate) fn thread_locals_are_released_with_the_runtime_or_per_os_thread() {
    // Not editor state, and no Lisp object in it.
    const PER_OS_THREAD: &[(&str, &str, &str)] = &[
        (
            "src/allocator.rs",
            "SMALL_BLOCKS",
            "the host allocator's per-thread free lists",
        ),
        (
            "src/allocator.rs",
            "FLUSH_AT_EXIT",
            "returns the host allocator's blocks when the thread exits",
        ),
        (
            "src/compat.rs",
            "BOOT_ENV_WRITE_HELD",
            "this thread holds the boot-environment write guard",
        ),
        (
            "src/tty.rs",
            "TERMINAL_GONE",
            "the frontend's terminal hangup flag, no Lisp object",
        ),
        (
            "src/tty.rs",
            "PAINT_TERMINAL",
            "the frontend's terminal colors and sent strings, no Lisp object",
        ),
        (
            "src/lisp/alloc.rs",
            "PARKED_STACKS",
            "this OS thread's parked coroutine stacks",
        ),
        (
            "src/lisp/alloc.rs",
            "DRIVER_REGIONS",
            "this OS thread's stacks driving coroutines",
        ),
        (
            "src/lisp/alloc.rs",
            "STACK_TOP",
            "this OS thread's collection's stack top",
        ),
        (
            "src/lisp/alloc/strings.rs",
            "LIVE_GUARDS",
            "the string guards alive on this OS thread's stacks",
        ),
        (
            "src/lisp/runtime.rs",
            "ENTERED",
            "how this OS thread holds the runtime",
        ),
        (
            "src/lisp/runtime.rs",
            "TENURE",
            "gives this OS thread's tenure back at its exit",
        ),
        (
            "src/lisp/reader.rs",
            "INFILE_LOADS",
            "a count of nested loads, no Lisp object",
        ),
        (
            "src/lisp/modules/mod.rs",
            "MODULE_GC",
            "set during a module call's collection",
        ),
        (
            "src/lisp/bytecode/verify.rs",
            "CACHE",
            "verified code by address, checked against CODE_CHANGES and VECTOR_SWEEPS",
        ),
        (
            "src/lisp/bytecode/verify.rs",
            "VERIFIED",
            "verified code by address, checked against CODE_CHANGES and VECTOR_SWEEPS",
        ),
        (
            "src/lisp/bytecode/verify.rs",
            "CLOSURES_SWEPT",
            "the VECTOR_SWEEPS count CLOSURES was filled at",
        ),
        (
            "src/lisp/native_comp/loader.rs",
            "ACTIVE_COMPILER",
            "set during a native compilation call",
        ),
        (
            "src/lisp/native_comp/runtime.rs",
            "ACTIVE_GC",
            "set during a native call's collection",
        ),
        (
            "src/lisp/native_comp/runtime.rs",
            "ACTIVE_GC_TRIGGER",
            "a native call's collection counter",
        ),
        (
            "src/lisp/primitives/accessors_random.rs",
            "RANDOM",
            "the random state, a C global without Lisp objects",
        ),
        (
            "src/lisp/primitives/file_io.rs",
            "AUTO_SAVING",
            "fileio.c's auto_saving, a C flag",
        ),
        (
            "src/lisp/primitives/file_io.rs",
            "AUTO_SAVE_MODE_BITS",
            "fileio.c's auto_save_mode_bits, a C int",
        ),
        (
            "src/lisp/primitives/file_io.rs",
            "AUTO_SAVE_ERROR_OCCURRED",
            "fileio.c's auto_save_error_occurred, a C flag",
        ),
        (
            "src/lisp/primitives/file_io.rs",
            "AUTO_SAVING_DIR_UMASK",
            "fileio.c's auto_saving_dir_umask, a C int",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "SYMBOL_WITH_POS_FLAG_READ_COUNT",
            "a count of flag reads, no Lisp object",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "TTY_CURSOR_IN_ECHO_AREA",
            "a C flag of the tty cursor",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "TTY_READ_END_TIME",
            "the tty read's deadline, a time",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "RAW_EVENT_READ",
            "a C flag of the tty read",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "TTY_IDLE_START",
            "keyboard.c's timer_idleness_start_time, a time",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "TTY_LAST_IDLE_START",
            "keyboard.c's timer_last_idleness_start_time, a time",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "READ_CHAR_RETRY",
            "a C flag of read_char",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "READ_RECORDED",
            "a C flag of read_char",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "READ_USED_MOUSE_MENU",
            "a C flag of read_char",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "READ_MENU_EXIT",
            "a C flag of read_char",
        ),
        (
            "src/lisp/primitives/interactive.rs",
            "LAST_EVENT_SOURCE",
            "where the last event came from, an enumeration",
        ),
        (
            "src/lisp/primitives/search.rs",
            "PATTERN_CODES",
            "the compiler's scratch codes",
        ),
        (
            "src/lisp/primitives/search.rs",
            "COMPILES",
            "a count of compiled patterns",
        ),
        (
            "src/lisp/primitives/tz.rs",
            "TZFILES",
            "time zone files by name, host data",
        ),
        (
            "src/lisp/primitives/tz.rs",
            "ZONES",
            "time zones by name, host data",
        ),
        (
            "src/lisp/primitives/window.rs",
            "INTERACTIVE_WINDOW_METRICS",
            "the frontend's window end, a position",
        ),
        (
            "src/lisp/primitives/window.rs",
            "SCROLL_PRESERVE",
            "window.c's scroll positions, two integers",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "KEYBOARD_WAITING_THREAD",
            "a thread id",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "FORCE_QUIT_COUNT",
            "keyboard.c's force_quit_count, a C int",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "WAITING_FOR_INPUT",
            "keyboard.c's waiting_for_input, a C flag",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "QUIT_THROWN_TO_READ_CHAR",
            "a C flag of read_char",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "QUIT_CHAR",
            "keyboard.c's quit_char, a C int",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "TTY_INPUT_MODES",
            "the terminal's input modes, host data",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "FRAME_GARBAGED",
            "frame_garbaged, a C flag",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "TTY_SHOWING_MENU",
            "a C flag of the tty menu",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "INPUT_WAS_PENDING",
            "keyboard.c's input_was_pending, a C flag",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "REDISPLAY_INPUT_PENDING",
            "a C flag of redisplay",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "LAST_AUTO_SAVE",
            "keyboard.c's last_auto_save, a C int",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "LAST_NON_MINIBUF_SIZE",
            "keyboard.c's last_non_minibuf_size, a C int",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "REDISPLAYING_P",
            "xdisp.c's redisplaying_p, a C flag",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "DEV_TTY",
            "whether the terminal is /dev/tty, a flag",
        ),
        (
            "src/lisp/primitives/interactive/kbd_input.rs",
            "TTY_ERASE_CHAR",
            "the terminal's erase character, a byte",
        ),
        (
            "src/lisp/primitives/dispatch/display.rs",
            "ECHO_PRESERVE_REDISPLAY",
            "a C flag of the echo area",
        ),
        (
            "src/lisp/primitives/dispatch/display.rs",
            "ECHO_FROM_PRINT",
            "a C flag of the echo area",
        ),
        (
            "src/lisp/primitives/dispatch/display.rs",
            "MESSAGE_LOG_NEED_NEWLINE",
            "xdisp.c's message_log_need_newline, a C flag",
        ),
        (
            "src/lisp/primitives/dispatch/display.rs",
            "ECHO_MESSAGE_TICK",
            "a count of echo-area messages",
        ),
        (
            "src/lisp/primitives/dispatch/misc.rs",
            "DOC_FILE_CACHE",
            "documentation text by file, host data",
        ),
        (
            "src/lisp/primitives/dispatch/misc.rs",
            "LISP_SOURCE_DOC_CACHE",
            "documentation text by file, host data",
        ),
        (
            "src/lisp/primitives/dispatch/display/mode_line.rs",
            "LINE_NUMBER_DISPLAYED",
            "xdisp.c's line_number_displayed, a C flag",
        ),
        (
            "src/lisp/primitives/print/object.rs",
            "PRINT_OBJECTS",
            "a count of print calls",
        ),
        (
            "src/lisp/eval/continuations.rs",
            "CURRENT_STACK_BASE",
            "this OS thread's stack base",
        ),
        (
            "src/lisp/eval/continuations.rs",
            "CURRENT_STACK_LIMIT",
            "this OS thread's stack limit",
        ),
        (
            "src/lisp/eval/continuations.rs",
            "C_STACK_FLOOR",
            "this OS thread's stack floor",
        ),
        (
            "src/lisp/eval/core.rs",
            "PROFILE_CHILD_STACK",
            "the host profiler's timings",
        ),
        (
            "src/lisp/eval/core.rs",
            "PROFILE_TABLE",
            "the host profiler's table",
        ),
        (
            "src/lisp/eval/core.rs",
            "PROFILE_DUMP_COUNTDOWN",
            "the host profiler's countdown",
        ),
        (
            "src/lisp/eval/terminal.rs",
            "DEFAULT_TTY_COLORS",
            "terminal color strings, host data",
        ),
        (
            "src/lisp/eval/terminal.rs",
            "TPUTS_OUTPUT",
            "tputs's output buffer, bytes",
        ),
        (
            "src/lisp/eval/threads.rs",
            "READ_BUFFER",
            "a read buffer, bytes",
        ),
        (
            "src/lisp/regex_emacs/compile.rs",
            "WORK",
            "the regex compiler's scratch",
        ),
        (
            "src/lisp/regex_emacs/exec.rs",
            "SPARE_STATE",
            "the matcher's scratch",
        ),
        (
            "src/lisp/native_comp/loader.rs",
            "ACTIVE_REGISTERED_RUNTIME",
            "the native runtime of a load, set only during it: a pointer (its handler records \
             keep their words in records of their own, no Lisp object)",
        ),
    ];
    // Lisp words or handles that are not editor state: each is set only
    // for the length of a call (and empty between calls, when the runtime
    // can go), or is checked against a global epoch before use.
    const LISP_PER_OS_THREAD: &[(&str, &str, &str)] = &[
        (
            "src/lisp/primitives/dispatch.rs",
            "NAME_FACTS",
            "facts found from a primitive's name (flags, arities, function pointers whose \
             signatures name Lisp types): no Lisp object, the same in every editor",
        ),
        (
            "src/lisp/modules/mod.rs",
            "ACTIVE_ENVS",
            "a module call's activations, set only during the call",
        ),
        (
            "src/lisp/modules/mod.rs",
            "ACTIVE_RUNTIMES",
            "a module call's environments, set only during the call",
        ),
        (
            "src/lisp/bytecode/verify.rs",
            "CLOSURES",
            "closure entries by address, rebuilt when VECTOR_SWEEPS changes",
        ),
        (
            "src/lisp/bytecode/verify.rs",
            "CLOSURE_TABLE",
            "closure entries by address, rebuilt when VECTOR_SWEEPS changes",
        ),
        (
            "src/lisp/native_comp/runtime.rs",
            "ACTIVE_CALL",
            "the running native call, set only during it",
        ),
        (
            "src/lisp/eval/continuations.rs",
            "CURRENT_RESUME",
            "the running coroutine's resume context, set only while it runs",
        ),
    ];
    let lisp_handle = regex::Regex::new(
        r"\b(Value|FrameRef|TerminalRef|WindowRef|BufferRef|SymbolName|ConsRef|StringObjectRef|VectorRef|CharTableRef|RecordRef|MarkerRef|OverlayRef|Env|Symbols|SharedStringState)\b|dyn\s+Fn",
    )
    .expect("compile Lisp handle pattern");
    let definition = regex::Regex::new(
        r"(?m)^\s*(?:pub(?:\((?:crate|super)\))?\s+)?(?:struct|enum|type)\s+([A-Z][A-Za-z0-9_]*)\b",
    )
    .expect("compile definition pattern");
    let identifier =
        regex::Regex::new(r"\b[A-Z][A-Za-z0-9_]*\b").expect("compile identifier pattern");
    let root = repo_root();
    let sources: Vec<(String, String)> = rust_files_below("src")
        .into_iter()
        .map(|path| {
            let relative = path
                .strip_prefix(root)
                .expect("a source below the repository")
                .to_string_lossy()
                .replace('\\', "/");
            let text = fs::read_to_string(&path).expect("read a runtime source");
            (relative, without_test_modules(&code_only(&text)))
        })
        .collect();
    // Crate definitions by name, for the types a thread-local's names.
    let mut definitions: std::collections::HashMap<String, Vec<String>> = Default::default();
    for (_, text) in &sources {
        for found in definition.captures_iter(text) {
            let whole = found.get(0).expect("the definition");
            let rest = &text[whole.end()..];
            let body = match (rest.find(';'), rest.find('{')) {
                (Some(semi), Some(brace)) if brace < semi => {
                    balanced_block(rest, 0).unwrap_or(&rest[..semi])
                }
                (Some(semi), _) => &rest[..semi],
                (None, Some(_)) => balanced_block(rest, 0).unwrap_or(rest),
                (None, None) => rest,
            };
            definitions
                .entry(found[1].to_owned())
                .or_default()
                .push(body.to_owned());
        }
    }
    fn holds_lisp(
        kind: &str,
        depth: usize,
        seen: &mut std::collections::BTreeSet<String>,
        handle: &regex::Regex,
        identifier: &regex::Regex,
        definitions: &std::collections::HashMap<String, Vec<String>>,
    ) -> bool {
        if handle.is_match(kind) {
            return true;
        }
        depth > 0
            && identifier.find_iter(kind).any(|name| {
                seen.insert(name.as_str().to_owned())
                    && definitions.get(name.as_str()).is_some_and(|bodies| {
                        bodies.iter().any(|body| {
                            holds_lisp(body, depth - 1, seen, handle, identifier, definitions)
                        })
                    })
            })
    }
    let runtime_file = |path: &str| {
        !(path.starts_with("src/bin/")
            || path.ends_with("/tests.rs")
            || path.ends_with("_tests.rs")
            || path.contains("/tests/")
            || path == "src/test_support.rs"
            || path == "src/anti_cheat.rs")
    };
    let function_body = |text: &str, header: &str| -> Option<String> {
        let at = text.find(header)?;
        balanced_block(text, at).map(str::to_owned)
    };
    let stem = |path: &str| {
        let file = path.rsplit('/').next().unwrap_or(path);
        file.trim_end_matches(".rs").to_owned()
    };
    // The release path: runtime.rs's release, run at every release.
    let runtime = &sources
        .iter()
        .find(|(path, _)| path == "src/lisp/runtime.rs")
        .expect("the runtime's source")
        .1;
    for (owner, call) in [
        ("impl Drop for Tenure {", "release_thread_state"),
        ("fn let_go(poison: bool) {", "release_thread_state"),
        (
            "fn release(&self, poison: bool) {",
            "crate::lisp::alloc::Frontier::take",
        ),
    ] {
        let body =
            function_body(runtime, owner).unwrap_or_else(|| panic!("{owner} in the runtime"));
        assert!(
            calls_with_no_arguments(&body, call),
            "{owner} must call {call}()"
        );
    }
    // A thread gives the runtime back at its last hold alone.
    for owner in ["impl Drop for Runtime {", "impl Drop for Scope {"] {
        let body =
            function_body(runtime, owner).unwrap_or_else(|| panic!("{owner} in the runtime"));
        assert!(body.contains("let_go("), "{owner} must let its hold go");
    }
    let releases = runtime.matches("RUNTIME.release(").count();
    let allowed: usize = [
        "fn let_go(poison: bool) {",
        "impl Drop for Tenure {",
        "fn release_while<R>(",
        "pub fn lock() -> Self {",
        "fn enter() -> Self {",
    ]
    .iter()
    .map(|owner| {
        function_body(runtime, owner).map_or(0, |body| body.matches("RUNTIME.release(").count())
    })
    .sum();
    assert_eq!(
        releases, allowed,
        "the runtime is released elsewhere than at a thread's last hold, a tenure's end, a lend \
         or a refused acquire"
    );
    let release_bodies: Vec<(String, String)> = sources
        .iter()
        .filter(|(path, _)| runtime_file(path))
        .filter_map(|(path, text)| {
            function_body(text, "fn release_thread_state() {").map(|body| (path.clone(), body))
        })
        .collect();
    let frontier_bodies: Vec<(String, String)> = sources
        .iter()
        .filter(|(path, _)| runtime_file(path))
        .filter_map(|(path, text)| {
            let frontier = text.find("impl Frontier {")?;
            function_body(&text[frontier..], "fn take() -> Self {").map(|body| (path.clone(), body))
        })
        .collect();
    let called = |path: &str, call: &str| {
        release_bodies
            .iter()
            .chain(&frontier_bodies)
            .any(|(caller, body)| caller != path && calls_with_no_arguments(body, call))
            || (path == "src/lisp/alloc.rs"
                && function_body(runtime, "fn release(&self, poison: bool) {")
                    .is_some_and(|body| calls_with_no_arguments(&body, "alloc::Frontier::take")))
    };
    let mut violations = Vec::new();
    for (path, _) in &release_bodies {
        if path != "src/lisp/runtime.rs"
            && !called(path, &format!("{}::release_thread_state", stem(path)))
        {
            violations.push(format!("{path}: its release_thread_state is not called"));
        }
    }
    for (path, _) in &frontier_bodies {
        if !called(path, &format!("{}::Frontier::take", stem(path))) {
            violations.push(format!("{path}: its Frontier::take is not called"));
        }
    }
    let mut found = std::collections::BTreeSet::new();
    // A release replaces the thread-local's whole value: it sets,
    // replaces or takes the key's cell, or it passes the key to
    // `release_local' (or reads it with `with') in a closure that assigns
    // a whole binding (`*value = ..'), or sets, replaces, takes or clears a
    // binding itself; a write to a field (`value.field.clear()') is not
    // one.
    let whole = regex::Regex::new(
        r"(?:^|[^\w.])(?:\*\s*\w+\s*=[^=]|\w+\s*\.\s*(?:set|replace|take|clear)\s*\()",
    )
    .expect("compile whole-value write pattern");
    let resets = |text: &str, name: &str| {
        let direct = regex::Regex::new(&format!(
            r"(?:^|[^\w.]){name}\s*\.\s*(?:replace|set|take)\s*\("
        ))
        .expect("compile direct write pattern");
        let call = regex::Regex::new(&format!(
            r"(?:^|[^\w.])(?:release_local\s*\(\s*&\s*{name}\s*,|{name}\s*\.\s*with\s*\()"
        ))
        .expect("compile release call pattern");
        direct.is_match(text)
            || call.find_iter(text).any(|at| {
                call_arguments(&text[at.start()..])
                    .is_some_and(|arguments| whole.is_match(arguments))
            })
    };
    let block_start = regex::Regex::new(r"\bthread_local!\s*\{").expect("compile block pattern");
    for (path, text) in sources.iter().filter(|(path, _)| runtime_file(path)) {
        let mut rest = text.as_str();
        while let Some(at) = block_start.find(rest).map(|found| found.start()) {
            let block = balanced_block(rest, at).expect("a thread_local! block");
            for item in thread_local_items(block) {
                let (name, kind) = match &item {
                    Ok((name, kind)) => (name.as_str(), kind.as_str()),
                    Err(text) => {
                        violations.push(format!(
                            "{path}: a thread_local! item the gate cannot read: {text}"
                        ));
                        continue;
                    }
                };
                found.insert((path.clone(), name.to_owned()));
                let released = release_bodies
                    .iter()
                    .chain(&frontier_bodies)
                    .any(|(owner, body)| owner == path && resets(body, name));
                let plain = PER_OS_THREAD
                    .iter()
                    .any(|(file, listed, _)| file == path && *listed == name);
                let lisp_listed = LISP_PER_OS_THREAD
                    .iter()
                    .any(|(file, listed, _)| file == path && *listed == name);
                let lisp = holds_lisp(
                    kind,
                    3,
                    &mut Default::default(),
                    &lisp_handle,
                    &identifier,
                    &definitions,
                );
                match (released, plain, lisp_listed, lisp) {
                    (true, false, false, _) | (false, true, false, false) | (false, false, true, true) => {}
                    (false, false, false, _) => violations.push(format!(
                        "{path}: {name}: {kind} is neither released with the runtime nor the OS thread's own"
                    )),
                    (false, true, false, true) => violations.push(format!(
                        "{path}: {name}: {kind} holds Lisp objects: release it, or list why it is not editor state"
                    )),
                    (false, false, true, false) => violations.push(format!(
                        "{path}: {name}: {kind} holds no Lisp object: list it with the plain entries"
                    )),
                    _ => violations.push(format!("{path}: {name}: both released and listed")),
                }
            }
            rest = &rest[at + block.len()..];
        }
    }
    for (file, name, reason) in PER_OS_THREAD.iter().chain(LISP_PER_OS_THREAD) {
        assert!(!reason.is_empty(), "{file}: {name}: give the reason");
        if !found.contains(&((*file).to_owned(), (*name).to_owned())) {
            violations.push(format!(
                "{file}: {name}: listed but not a thread-local there"
            ));
        }
    }
    assert!(
        found.len() > 100,
        "the inventory must find the runtime's thread-locals, found {}",
        found.len()
    );
    assert!(
        violations.is_empty(),
        "thread-locals not released with the runtime nor documented as the OS thread's own: {violations:#?}"
    );
}

/// A thread the runtime starts is a host helper made by
/// `processes::spawn_helper_thread', with the signals a process receives
/// blocked as glibc blocks them in its own helpers, so they go to a thread
/// that runs Lisp (sysdep.c:deliver_process_signal).  This checks, on the
/// runtime's sources with comments and literals removed (test modules and
/// test files left out), that no other function calls `thread::spawn',
/// `thread::Builder' or `thread::scope'.  It does not see a spawn through a
/// renamed import or a crate that spawns threads of its own.
pub(crate) fn runtime_threads_start_with_process_signals_blocked() {
    let spawn = regex::Regex::new(r"\bthread\s*::\s*(?:spawn|Builder|scope)\b")
        .expect("compile spawn pattern");
    let root = repo_root();
    let mut violations = Vec::new();
    let mut helper_found = false;
    for path in rust_files_below("src") {
        let relative = path
            .strip_prefix(root)
            .expect("a source below the repository")
            .to_string_lossy()
            .replace('\\', "/");
        if relative.starts_with("src/bin/")
            || relative.ends_with("/tests.rs")
            || relative.ends_with("_tests.rs")
            || relative.contains("/tests/")
            || relative == "src/test_support.rs"
            || relative == "src/anti_cheat.rs"
        {
            continue;
        }
        let text = without_test_modules(&code_only(
            &fs::read_to_string(&path).expect("read a runtime source"),
        ));
        let helper = text
            .find("pub(crate) fn spawn_helper_thread(")
            .and_then(|at| balanced_block(&text, at).map(|body| (at, at + body.len())));
        helper_found |= helper.is_some() && relative == "src/lisp/primitives/processes.rs";
        for found in spawn.find_iter(&text) {
            if helper.is_some_and(|(start, end)| start < found.start() && found.start() < end) {
                continue;
            }
            let line = text[..found.start()].matches('\n').count() + 1;
            violations.push(format!("{relative}:{line}: {}", found.as_str()));
        }
    }
    assert!(helper_found, "processes.rs's spawn_helper_thread");
    assert!(
        violations.is_empty(),
        "threads the runtime starts without spawn_helper_thread: {violations:#?}"
    );
}

/// The calls by which native code's helpers signal, `remember_helper_error'
/// and `remember_active_helper_error', longjmp past the Rust frames between
/// them and the handler or escape record they jump to (`jump_nonlocal'), as
/// eval.c:unwind_to_catch longjmps past C frames.  Those frames must own
/// nothing live: a destructor skipped there is storage never freed or state
/// never restored.  Every call into native code from Rust makes an escape
/// record in the calling frame, and every call into Lisp returns its error
/// as an `Err', so the frames a jump passes are the helpers' own: those
/// from an entry native code calls down to the jumping call.
///
/// What it checks, on the runtime's sources with comments and literals
/// removed (test modules and test files left out):
/// - the jumping functions: those that call either helper, or a function
///   defined only under src/lisp/native_comp that is one, to a fixed point;
/// - in each, at every call of a helper or of a jumping function, that no
///   local of an owning type is live (Vec, SmallVec, String, Box, Rc, a Ref
///   or RefMut, a MutexGuard: its type or its initializer's own level
///   naming one, or a call making one; bound before the call in a block
///   that encloses it, and not given to `drop' in a block that does), and
///   that no parameter has such a type;
/// - that a helper's call ends its arm or block, nothing following it
///   there but a trivial value (`0', `false', `None', `Some(0)', a null
///   pointer, or a `return' of one);
/// - that a crate function a jumping call is passed to inside a closure
///   (`with_active') declares no local or parameter of an owning type;
/// - that `jump_nonlocal' has no caller but `remember_helper_error', so
///   that every jump is a helper's: a Rust caller of Lisp that jumped on
///   its own would pass the frames of the Lisp's own callers, as the
///   evaluator's collection did (a2-design.md 16).
///
/// What it does not prove: that a type it cannot see (an inferred one
/// whose initializer names none of those at its own level, or one with a
/// destructor of its own under another name) owns nothing; that frames of
/// the standard library a jumping closure runs in (`LocalKey::with',
/// `unwrap_or_else') hold nothing, which they do not; that a call reached
/// only through a function pointer or a name defined outside
/// src/lisp/native_comp is seen; or that the call is on an error path.
/// Those rest on `jump_nonlocal''s rule and on review.
pub(crate) fn native_helper_errors_leave_plain_frames() {
    let helper = regex::Regex::new(r"^remember_(?:active_)?helper_error$")
        .expect("compile helper name pattern");
    let call = regex::Regex::new(r"(?:^|[^\w:])(\w+)\s*(?:::\s*<[^>]*>\s*)?\(")
        .expect("compile call pattern");
    let header =
        regex::Regex::new(r"\bfn\s+(\w+)\s*(?:<[^>{]*>)?\s*\(").expect("compile fn pattern");
    let binding = regex::Regex::new(r"\blet\s+(?:mut\s+)?").expect("compile let pattern");
    let owning = regex::Regex::new(
        r"\b(?:Vec|SmallVec|String|Box|Rc|Ref|RefMut|MutexGuard)\b|smallvec::|\bvec!|\bformat!|\.to_string\s*\(|\.to_owned\s*\(|\.to_vec\s*\(|\.collect\b|\.borrow(?:_mut)?\s*\(\s*\)\s*;$|\.lock\s*\(\s*\)",
    )
    .expect("compile owning type pattern");
    let owning_parameter = regex::Regex::new(
        r"\b\w+\s*:\s*(?:Vec|SmallVec|String|Box|Rc|MutexGuard)\b|\b\w+\s*:\s*smallvec::",
    )
    .expect("compile owning parameter pattern");
    let trivial = regex::Regex::new(
        r"^\s*(?:return\b\s*)?(?:0|false|None|Some\s*\(\s*0\s*\)|std::ptr::null_mut\s*\(\s*\))?\s*;?\s*$",
    )
    .expect("compile trivial tail pattern");
    struct Function {
        name: String,
        path: String,
        parameters: String,
        start: usize,
        end: usize,
    }
    let root = repo_root();
    let mut texts = std::collections::BTreeMap::new();
    let mut functions = Vec::new();
    for path in rust_files_below("src") {
        let relative = path
            .strip_prefix(root)
            .expect("a source below the repository")
            .to_string_lossy()
            .replace('\\', "/");
        if relative.starts_with("src/bin/")
            || relative.ends_with("/tests.rs")
            || relative.ends_with("_tests.rs")
            || relative.contains("/tests/")
            || relative == "src/test_support.rs"
            || relative == "src/anti_cheat.rs"
        {
            continue;
        }
        let text = without_test_modules(&code_only(
            &fs::read_to_string(&path).expect("read a runtime source"),
        ));
        for found in header.captures_iter(&text) {
            let whole = found.get(0).expect("the header");
            let Some(parameters) = call_arguments(&text[whole.end() - 1..]) else {
                continue;
            };
            let after = whole.end() - 1 + parameters.len();
            let Some(open) = text[after..].find('{').map(|open| after + open) else {
                continue;
            };
            if text[after..open].contains(';') {
                continue;
            }
            let Some(block) = balanced_block(&text, open) else {
                continue;
            };
            functions.push(Function {
                name: found[1].to_owned(),
                path: relative.clone(),
                parameters: parameters.to_owned(),
                start: open,
                end: open + block.len(),
            });
        }
        texts.insert(relative, text);
    }
    // A function's calls, by name, at their offsets in its body; a nested
    // item's are its own.
    let calls_of = |function: &Function| -> Vec<(String, usize)> {
        let text = &texts[&function.path];
        let body = &text[function.start..function.end];
        let nested: Vec<(usize, usize)> = functions
            .iter()
            .filter(|other| {
                other.path == function.path
                    && function.start < other.start
                    && other.start < function.end
            })
            .map(|other| (other.start - function.start, other.end - function.start))
            .collect();
        call.captures_iter(body)
            .filter_map(|found| {
                let name = found.get(1).expect("the called name");
                let inside_nested = nested
                    .iter()
                    .any(|(start, end)| *start < name.start() && name.start() < *end);
                (!inside_nested && !body[..name.start()].trim_end().ends_with("fn"))
                    .then(|| (name.as_str().to_owned(), name.start()))
            })
            .collect()
    };
    let native_only: std::collections::BTreeSet<&str> = functions
        .iter()
        .map(|function| function.name.as_str())
        .filter(|name| {
            functions
                .iter()
                .filter(|function| function.name == *name)
                .all(|function| function.path.starts_with("src/lisp/native_comp/"))
        })
        .collect();
    let calls: Vec<Vec<(String, usize)>> = functions
        .iter()
        .map(|function| {
            calls_of(function)
                .into_iter()
                .filter(|(name, _)| helper.is_match(name) || native_only.contains(name.as_str()))
                .collect()
        })
        .collect();
    let mut jumping = std::collections::BTreeSet::new();
    loop {
        let before = jumping.len();
        for (index, function) in functions.iter().enumerate() {
            if calls[index].iter().any(|(name, _)| {
                helper.is_match(name)
                    || native_only.contains(name.as_str()) && jumping.contains(name.as_str())
            }) {
                jumping.insert(function.name.clone());
            }
        }
        if jumping.len() == before {
            break;
        }
    }
    let jumps =
        |name: &str| helper.is_match(name) || native_only.contains(name) && jumping.contains(name);
    // The owning locals of BODY live at OFFSET: bound before it in a
    // block that encloses it, not dropped in one that does.
    let live_owners = |body: &str, offset: usize| -> Vec<String> {
        let mut owners = Vec::new();
        for local in binding.find_iter(body) {
            if local.start() >= offset {
                break;
            }
            let mut depth = 0usize;
            let mut statement_end = body.len();
            for (index, byte) in body[local.start()..].bytes().enumerate() {
                match byte {
                    b'(' | b'[' | b'{' => depth += 1,
                    b')' | b']' | b'}' => depth = depth.saturating_sub(1),
                    b';' if depth == 0 => {
                        statement_end = local.start() + index + 1;
                        break;
                    }
                    _ => {}
                }
            }
            if statement_end > offset {
                continue;
            }
            let statement = &body[local.start()..statement_end];
            let mut level = String::new();
            let mut depth = 0usize;
            for character in statement.chars() {
                match character {
                    '{' => depth += 1,
                    '}' => depth = depth.saturating_sub(1),
                    _ if depth == 0 => level.push(character),
                    _ => {}
                }
            }
            if !owning.is_match(&level) {
                continue;
            }
            let encloses = |from: usize| {
                let mut depth = 0usize;
                for byte in body[from..offset].bytes() {
                    match byte {
                        b'{' => depth += 1,
                        b'}' => {
                            if depth == 0 {
                                return false;
                            }
                            depth -= 1;
                        }
                        _ => {}
                    }
                }
                true
            };
            if !encloses(local.start()) {
                continue;
            }
            let bound = body[local.end()..]
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .next()
                .unwrap_or_default();
            let dropped = !bound.is_empty()
                && body[statement_end..offset]
                    .match_indices(&format!("drop({bound})"))
                    .any(|(at, _)| encloses(statement_end + at));
            if !dropped {
                owners.push(level.split_whitespace().collect::<Vec<_>>().join(" "));
            }
        }
        owners
    };
    let mut violations = Vec::new();
    let mut helper_calls = 0usize;
    let mut checked = std::collections::BTreeSet::new();
    for (index, function) in functions.iter().enumerate() {
        if function.name == "remember_helper_error" {
            continue;
        }
        let text = &texts[&function.path];
        let body = &text[function.start..function.end];
        let line = |offset: usize| text[..function.start + offset].matches('\n').count() + 1;
        let name = &function.name;
        let relative = &function.path;
        for (called, offset) in &calls[index] {
            if !jumps(called) {
                continue;
            }
            let at_line = line(*offset);
            checked.insert(name.clone());
            if owning_parameter.is_match(&function.parameters) {
                violations.push(format!(
                    "{relative}:{at_line}: {name}: a parameter of an owning type"
                ));
            }
            for owner in live_owners(body, *offset) {
                violations.push(format!(
                    "{relative}:{at_line}: {name}: `{owner}' is live across {called}"
                ));
            }
            if !helper.is_match(called) {
                continue;
            }
            helper_calls += 1;
            let arguments = call_arguments(&body[*offset..]).expect("the call's arguments");
            let after =
                &body[*offset + body[*offset..].find('(').expect("a call") + arguments.len()..];
            let after = after.trim_start_matches(|c: char| c == ')' || c.is_whitespace());
            let ends = after.starts_with(',')
                || after.starts_with('}')
                || after.starts_with(';')
                    && after[1..]
                        .find('}')
                        .is_some_and(|close| trivial.is_match(&after[1..1 + close]));
            if !ends {
                violations.push(format!(
                    "{relative}:{at_line}: {name}: the call does not end its arm or block"
                ));
            }
            // The crate functions this call runs inside, passed a closure
            // holding it: the enclosing calls up to the function's body.
            let mut depth = 0usize;
            for (back, byte) in body[..*offset].bytes().enumerate().rev() {
                match byte {
                    b')' => depth += 1,
                    b'(' if depth > 0 => depth -= 1,
                    b'(' => {
                        let head = body[..back].trim_end();
                        let callee = head
                            .rsplit(|c: char| !(c.is_alphanumeric() || c == '_'))
                            .next()
                            .unwrap_or_default();
                        for runner in functions.iter().filter(|other| other.name == callee) {
                            let runner_body = &texts[&runner.path][runner.start..runner.end];
                            let owners =
                                live_owners(runner_body, runner_body.len().saturating_sub(1));
                            if !owners.is_empty() || owning_parameter.is_match(&runner.parameters) {
                                violations.push(format!(
                                    "{relative}:{at_line}: {name}: {callee}, which runs the call, owns {owners:?}"
                                ));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(
        helper_calls > 45,
        "the gate must find the helpers' callers, found {helper_calls}"
    );
    assert!(
        checked.len() > helper_calls / 2,
        "the gate must find the jumping functions' callers too, found {}",
        checked.len()
    );
    let mut jump_callers = 0usize;
    for (index, function) in functions.iter().enumerate() {
        if !calls[index]
            .iter()
            .any(|(called, _)| called == "jump_nonlocal")
        {
            continue;
        }
        jump_callers += 1;
        if function.name != "remember_helper_error" {
            violations.push(format!(
                "{}: {}: calls jump_nonlocal, whose one caller is remember_helper_error",
                function.path, function.name
            ));
        }
    }
    assert!(
        jump_callers > 0,
        "the gate must find remember_helper_error's call of jump_nonlocal"
    );
    violations.sort();
    violations.dedup();
    assert!(
        violations.is_empty(),
        "frames a native helper's jump passes that own something: {violations:#?}"
    );
}

/// pdumper.c:dump_roots visits every staticpro'd slot.  Every root the
/// mark phase visits (the `self.<field>' references of the root-marking
/// function) must be written by the image (`dump_root_values' or
/// `dump_roots.rs' reads it) or listed in `ROOTS_RESET_AFTER_LOAD' with
/// the GNU reason it is re-created after a load, or be one of the
/// transient groups the writer requires empty.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn interpreter_roots_are_dumped_or_documented() {
    let source =
        fs::read_to_string(repo_root().join("src/lisp/eval.rs")).expect("read src/lisp/eval.rs");
    let roots_start = source
        .find("pub(crate) fn weak_hash_reachability(")
        .expect("root-marking function");
    let roots_end = source[roots_start..]
        .find("\n    }\n")
        .map(|offset| roots_start + offset)
        .expect("end of root-marking function");
    // The static roots are marked by a function of their own (every state
    // alive in the process is marked through it); scan both.
    let static_start = source
        .find("pub(crate) fn mark_static_roots_into")
        .expect("static root-marking function");
    let static_end = source[static_start..]
        .find("\n    }\n")
        .map(|offset| static_start + offset)
        .expect("end of static root-marking function");
    let marking = format!(
        "{}\n{}",
        &source[roots_start..roots_end],
        &source[static_start..static_end]
    );
    let marking = marking.as_str();
    let dump_values_start = source
        .find("pub(crate) fn dump_root_values")
        .expect("dump_root_values");
    let dump_values_end = source[dump_values_start..]
        .find("\n    }\n")
        .map(|offset| dump_values_start + offset)
        .expect("end of dump_root_values");
    let dump_values = &source[dump_values_start..dump_values_end];
    let dump_roots = fs::read_to_string(repo_root().join("src/lisp/eval/dump_roots.rs"))
        .expect("read src/lisp/eval/dump_roots.rs");
    // A field read (`self.field'), not a method call (`self.method(').
    let field_pattern =
        regex::Regex::new(r"self\.([a-z_0-9]+)[^a-z_0-9(]").expect("compile field pattern");
    let mut fields = std::collections::BTreeSet::new();
    for capture in field_pattern.captures_iter(marking) {
        fields.insert(capture[1].to_string());
    }
    let mut missing = Vec::new();
    for field in fields {
        let read = format!("self.{field}");
        let documented = crate::lisp::eval::ROOTS_RESET_AFTER_LOAD
            .iter()
            .any(|(name, _)| *name == field)
            || crate::lisp::eval::TRANSIENT_ROOTS.contains(&field.as_str());
        let covered = dump_values.contains(&read)
            || dump_roots.contains(&read)
            || documented
            // The buffers are written through the buffer alist.
            || matches!(field.as_str(), "buffer" | "inactive_buffers");
        if !covered {
            missing.push(field);
        }
    }
    assert!(
        missing.is_empty(),
        "roots the mark phase visits that the image neither writes nor documents: {missing:?}"
    );
}

/// pdumper.c:dump_drain_user_remembered_data and the static roots cover
/// every C global of the process; every field of `Interpreter' must be
/// written or installed by the image code (`dump_roots.rs',
/// `image_install.rs', the loader) or listed in `FIELDS_NOT_CARRIED' or
/// `ROOTS_RESET_AFTER_LOAD' with its reason.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn interpreter_fields_are_carried_or_documented() {
    let source =
        fs::read_to_string(repo_root().join("src/lisp/eval.rs")).expect("read src/lisp/eval.rs");
    // The `Interpreter' shell and the `InterpreterState' payload it owns.
    let declarations = ["pub struct Interpreter {", "pub struct InterpreterState {"]
        .iter()
        .map(|header| {
            let start = source.find(header).expect("struct definition");
            let end = start + source[start..].find("\n}\n").expect("end of struct");
            &source[start..end]
        })
        .collect::<Vec<_>>()
        .join("\n");
    let field_pattern =
        regex::Regex::new(r"(?m)^    (?:pub(?:\((?:crate|super)\))? )?([a-z_0-9]+): (.+),$")
            .expect("compile field pattern");
    assert!(
        field_pattern
            .captures_iter(&declarations)
            .any(|field| &field[1] == "globals"),
        "the inventory must inspect the editor payload, not an empty execution shell"
    );
    let dump_values_start = source
        .find("pub(crate) fn dump_root_values")
        .expect("dump_root_values");
    let dump_values_end = source[dump_values_start..]
        .find("\n    }\n")
        .map(|offset| dump_values_start + offset)
        .expect("end of dump_root_values");
    let dump_values = &source[dump_values_start..dump_values_end];
    let image_code = [
        "src/lisp/eval/dump_roots.rs",
        "src/lisp/eval/image_install.rs",
    ]
    .iter()
    .map(|path| fs::read_to_string(repo_root().join(path)).expect("read image code"))
    .collect::<Vec<_>>()
    .join("\n");
    let mut missing = Vec::new();
    for capture in field_pattern.captures_iter(&declarations) {
        let name = &capture[1];
        let read = format!("self.{name}");
        let documented = crate::lisp::eval::FIELDS_NOT_CARRIED
            .iter()
            .chain(crate::lisp::eval::ROOTS_RESET_AFTER_LOAD.iter())
            .any(|(field, _)| *field == name)
            || crate::lisp::eval::TRANSIENT_ROOTS.contains(&name);
        if !(dump_values.contains(&read) || image_code.contains(&read) || documented) {
            missing.push(name.to_string());
        }
    }
    assert!(
        missing.is_empty(),
        "Interpreter fields the image neither carries nor documents: {missing:?}"
    );
}

pub(crate) fn gnu_c_int_variable_manifest_matches_fresh_regeneration() {
    // This inventory makes a store into a DEFVAR_INT slot CHECK_INTEGER and
    // range-check as data.c:store_symval_forwarding does; regenerate it from
    // the pinned GNU sources exactly like the DEFVAR_BOOL manifest.
    let source_root = repo_root().join("../emacs/src");
    assert!(
        source_root.is_dir(),
        "pinned GNU sibling checkout required for the DEFVAR_INT manifest regeneration gate"
    );
    let pattern = regex::Regex::new(r#"DEFVAR_INT\s*\("([^"]+)""#)
        .expect("compile DEFVAR_INT source pattern");
    let mut names = std::collections::BTreeSet::new();
    for entry in fs::read_dir(&source_root).expect("read pinned GNU src directory") {
        let path = entry.expect("read pinned GNU src entry").path();
        if path.extension().is_some_and(|extension| extension == "c") {
            let bytes = fs::read(&path).expect("read pinned GNU C source");
            let text = String::from_utf8_lossy(&bytes);
            for capture in pattern.captures_iter(&text) {
                names.insert(capture[1].to_string());
            }
        }
    }
    let fresh = names.into_iter().collect::<Vec<_>>();
    assert_eq!(
        crate::lisp::primitives::generated_gnu_c_int_variables::GNU_C_INT_VARIABLES,
        fresh.as_slice(),
        "committed GNU C DEFVAR_INT manifest does not match fresh regeneration from the pinned checkout"
    );
}

pub(crate) fn gnu_c_forwarded_defaults_manifest_matches_fresh_regeneration() {
    // The values Emaxx binds the oracle-only forwarded variables to are the
    // oracle's own printed `-Q --batch' values; re-print every listed name
    // from the pinned oracle and require byte identity.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the forwarded-defaults manifest gate"
    );
    let defaults = crate::lisp::primitives::gnu_c_forwarded_defaults();
    if defaults.is_empty() {
        return;
    }
    let names = defaults
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(" ");
    let program = format!(
        "(let ((print-length nil) (print-level nil) (print-circle nil) (print-escape-newlines t)) \
           (dolist (n (list {names})) \
             (princ (format \"%s %s\\n\" n (prin1-to-string (default-value (intern n)))))))"
    );
    let output = std::process::Command::new(&oracle)
        .args(["-Q", "--batch", "--eval", &program])
        .output()
        .expect("run the forwarded-defaults probe with the oracle binary");
    assert!(output.status.success(), "forwarded-defaults probe failed");
    let text = String::from_utf8_lossy(&output.stdout);
    let fresh = text
        .lines()
        .filter_map(|line| line.split_once(' '))
        .map(|(name, printed)| (name.to_owned(), printed.to_owned()))
        .collect::<Vec<_>>();
    let committed = defaults
        .iter()
        .map(|(name, printed)| ((*name).to_owned(), (*printed).to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        committed, fresh,
        "committed GNU C forwarded-defaults manifest does not match fresh regeneration from the pinned oracle"
    );
}

pub(crate) fn gnu_c_forwarded_variable_manifest_matches_fresh_regeneration() {
    // eval.c:Fdefvaralias refuses a built-in variable; the manifest that
    // decides "built-in" in Emaxx is regenerated from the pinned sources
    // (every DEFVAR_* name) filtered by the pinned oracle binary (only the
    // names this build actually forwards), and must match byte for byte.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the forwarded-variable manifest gate"
    );
    let reported_configuration = oracle_reported_configuration(&oracle);
    if !reported_configuration.contains("linux-gnu")
        && !reported_configuration.contains("apple-darwin")
    {
        // Other platforms have not yet been probed.
        return;
    }
    let source_root = root.join("../emacs/src");
    let pattern = regex::Regex::new(r#"DEFVAR_[A-Z_]+\s*\("([^"]+)""#)
        .expect("compile DEFVAR source pattern");
    let mut candidates = std::collections::BTreeSet::new();
    for entry in fs::read_dir(&source_root).expect("read pinned GNU src directory") {
        let path = entry.expect("read pinned GNU src entry").path();
        if path.extension().is_some_and(|extension| extension == "c") {
            let bytes = fs::read(&path).expect("read pinned GNU C source");
            let text = String::from_utf8_lossy(&bytes);
            for capture in pattern.captures_iter(&text) {
                candidates.insert(capture[1].to_string());
            }
        }
    }
    let candidates = candidates.into_iter().collect::<Vec<_>>();
    let (fresh_forwarded, fresh_localized) = probe_oracle_forwarded_variables(&oracle, &candidates);
    assert_eq!(
        crate::lisp::primitives::gnu_c_forwarded_variables(),
        fresh_forwarded.as_slice(),
        "committed GNU C forwarded-variable manifest does not match fresh regeneration from the pinned oracle"
    );
    assert_eq!(
        crate::lisp::primitives::gnu_c_localized_forwarded_variables(),
        fresh_localized.as_slice(),
        "committed GNU C localized-forwarded manifest does not match fresh regeneration from the pinned oracle"
    );
}

pub(crate) fn gnu_byte_boolean_vars_manifest_matches_fresh_regeneration() {
    // `byte-boolean-vars' tells byte-opt.el which variables are always t
    // or nil; its members and order are the oracle build's own (see the
    // manifest's header), so re-print it from the pinned oracle and
    // require byte identity.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the byte-boolean-vars manifest gate"
    );
    let committed = crate::lisp::primitives::gnu_byte_boolean_variables();
    if committed.is_empty() {
        return;
    }
    let output = std::process::Command::new(&oracle)
        .args([
            "-Q",
            "--batch",
            "--eval",
            "(princ (mapconcat #'symbol-name byte-boolean-vars \"\\n\"))",
        ])
        .output()
        .expect("run the byte-boolean-vars probe with the oracle binary");
    assert!(output.status.success(), "byte-boolean-vars probe failed");
    let text = String::from_utf8_lossy(&output.stdout);
    let fresh = text.lines().collect::<Vec<_>>();
    assert_eq!(
        committed,
        fresh.as_slice(),
        "committed GNU byte-boolean-vars manifest does not match fresh regeneration from the pinned oracle"
    );
}

pub(crate) fn builtin_arities_match_fresh_regeneration() {
    // The arities manifest feeds native dispatch arity checks and
    // interactive forms.  A hand edit could widen an arity or forge an
    // interactive spec, so regenerate from the committed C manifest plus
    // the pinned oracle and require byte identity, exactly like the C
    // manifest's own gate above.
    let root = repo_root();
    let oracle = root.join("../emacs/src/emacs");
    assert!(
        oracle.exists(),
        "pinned GNU sibling checkout required for the arities regeneration gate"
    );
    // The arities manifest is shared across the platform contracts: the
    // names emaxx dispatches carry identical arities on the Darwin NS and
    // Linux oracle builds (verified by generating from both and comparing
    // byte-for-byte).  Regenerate against whichever contracted oracle is
    // present and require identity with the one committed file; if the
    // platforms ever drift, this gate fails loudly on one of them and the
    // manifest splits per platform at that moment.  An oracle from any
    // other configuration stays out of contract.
    let reported_configuration = oracle_reported_configuration(&oracle);
    assert!(
        reported_configuration.contains("apple-darwin")
            || reported_configuration.contains("linux-gnu"),
        "arities regeneration requires a contracted oracle build (Darwin NS \
         or Linux); this oracle reports `{reported_configuration}'.  See \
         docs/oracle-build-contract.md"
    );
    let fresh_path =
        std::env::temp_dir().join(format!("emaxx-arities-regen-{}.rs", std::process::id()));
    let status = std::process::Command::new(&oracle)
        .current_dir(root)
        .args([
            "-Q",
            "--batch",
            "-l",
            "compat/generate_builtin_arities.el",
            "--eval",
            &format!(
                "(emaxx-generate-builtin-arities \"src/lisp\" {:?})",
                fresh_path.display().to_string()
            ),
        ])
        .status()
        .expect("run the arities generator with the oracle binary");
    assert!(status.success(), "arities generator failed");
    let fresh = fs::read_to_string(&fresh_path).expect("read regenerated arities");
    let committed =
        fs::read_to_string(root.join("src/lisp/primitives/generated_builtin_arities.rs"))
            .expect("read committed arities");
    assert_eq!(
        fresh, committed,
        "committed arities manifest does not match fresh regeneration from the pinned oracle"
    );
    let _ = fs::remove_file(&fresh_path);
}

/// Run every anti-cheat gate and collect the violations.  The gates were
/// once only `#[cfg(test)]' tests, so a measured run could be produced
/// from a tree that had never passed them; the compat harness now calls
/// this before it will write a summary (finding 24).  Each gate still has
/// a thin `#[test]' wrapper below, so `cargo test anti_cheat' behaves as
/// before.
pub fn enforce_all(_runtime: &crate::Runtime) -> Result<(), Vec<String>> {
    crate::lisp::runtime::with_runtime(enforce_all_owned)
}

fn enforce_all_owned() -> Result<(), Vec<String>> {
    let gates: &[(&str, fn())] = &[
        (
            "repo_does_not_define_batch_report_delegation",
            repo_does_not_define_batch_report_delegation as fn(),
        ),
        (
            "production_batch_driver_can_only_call_audited_compat_helpers",
            production_batch_driver_can_only_call_audited_compat_helpers as fn(),
        ),
        (
            "runtime_code_does_not_shell_out_to_oracle_emacs",
            runtime_code_does_not_shell_out_to_oracle_emacs as fn(),
        ),
        (
            "runtime_does_not_publish_generated_or_compat_loaddefs",
            runtime_does_not_publish_generated_or_compat_loaddefs as fn(),
        ),
        (
            "runtime_keeps_interpreter_metadata_out_of_lisp_symbol_plists",
            runtime_keeps_interpreter_metadata_out_of_lisp_symbol_plists as fn(),
        ),
        (
            "runtime_does_not_reintroduce_removed_private_lisp_state",
            runtime_does_not_reintroduce_removed_private_lisp_state as fn(),
        ),
        (
            "runtime_contains_no_project_private_lisp_namespace",
            runtime_contains_no_project_private_lisp_namespace as fn(),
        ),
        (
            "runtime_does_not_reintroduce_removed_elisp_or_non_gnu_dispatch",
            runtime_does_not_reintroduce_removed_elisp_or_non_gnu_dispatch as fn(),
        ),
        (
            "runtime_native_dispatch_calls_only_configured_gnu_c_primitives",
            runtime_native_dispatch_calls_only_configured_gnu_c_primitives as fn(),
        ),
        (
            "native_comp_fast_paths_are_audited_against_gnu_c",
            native_comp_fast_paths_are_audited_against_gnu_c as fn(),
        ),
        (
            "bare_runtime_does_not_fabricate_gnu_elisp_owned_variable_values",
            bare_runtime_does_not_fabricate_gnu_elisp_owned_variable_values as fn(),
        ),
        (
            "bare_runtime_rejects_gnu_elisp_owned_definition_forms",
            bare_runtime_rejects_gnu_elisp_owned_definition_forms as fn(),
        ),
        (
            "tty_frontend_does_not_reintroduce_silent_fallback_fabrications",
            tty_frontend_does_not_reintroduce_silent_fallback_fabrications as fn(),
        ),
        (
            "gnu_c_manifest_matches_fresh_regeneration",
            gnu_c_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "gnu_c_defsym_manifest_matches_fresh_regeneration",
            gnu_c_defsym_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "lispsym_names_match_fresh_regeneration",
            lispsym_names_match_fresh_regeneration as fn(),
        ),
        (
            "gnu_c_bool_variable_manifest_matches_fresh_regeneration",
            gnu_c_bool_variable_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "gnu_c_forwarded_variable_manifest_matches_fresh_regeneration",
            gnu_c_forwarded_variable_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "gnu_c_int_variable_manifest_matches_fresh_regeneration",
            gnu_c_int_variable_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "interpreter_value_fields_are_gc_roots_or_documented",
            interpreter_value_fields_are_gc_roots_or_documented as fn(),
        ),
        (
            "thread_locals_are_released_with_the_runtime_or_per_os_thread",
            thread_locals_are_released_with_the_runtime_or_per_os_thread as fn(),
        ),
        (
            "native_helper_errors_leave_plain_frames",
            native_helper_errors_leave_plain_frames as fn(),
        ),
        (
            "runtime_threads_start_with_process_signals_blocked",
            runtime_threads_start_with_process_signals_blocked as fn(),
        ),
        (
            "gnu_c_forwarded_defaults_manifest_matches_fresh_regeneration",
            gnu_c_forwarded_defaults_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "gnu_byte_boolean_vars_manifest_matches_fresh_regeneration",
            gnu_byte_boolean_vars_manifest_matches_fresh_regeneration as fn(),
        ),
        (
            "builtin_arities_match_fresh_regeneration",
            builtin_arities_match_fresh_regeneration as fn(),
        ),
    ];
    let mut violations = Vec::new();
    for (name, gate) in gates {
        if let Err(panic) = std::panic::catch_unwind(gate) {
            let message = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
                .unwrap_or_else(|| "gate panicked without a message".into());
            violations.push(format!("{name}: {message}"));
        }
    }
    if violations.is_empty() {
        Ok(())
    } else {
        Err(violations)
    }
}

#[cfg(test)]
mod gate_tests {
    #[test]
    fn batch_source_audit_keeps_code_after_inline_test_attributes() {
        let source = concat!(
            "fn initialize() {\n",
            "    #[cfg(test)]\n",
            "    let permit = acquire_permit();\n",
            "    compat::unaudited_startup_probe();\n",
            "}\n",
            "\n#[cfg(test)]\nmod tests {\n",
            "    fn fixture_only() {}\n",
            "}\n",
        );
        let production = super::batch_production_source(source);
        assert!(production.contains("compat::unaudited_startup_probe()"));
        assert!(!production.contains("fn fixture_only()"));
        let actual = std::fs::read_to_string(super::repo_root().join("src/batch.rs"))
            .expect("read actual production driver");
        assert!(
            super::batch_production_source(&actual).contains("fn installation_lisp_load_path("),
            "the actual startup path must be inside the audited source"
        );
    }

    #[test]
    fn repo_does_not_define_batch_report_delegation() {
        super::repo_does_not_define_batch_report_delegation();
    }
    #[test]
    fn production_batch_driver_can_only_call_audited_compat_helpers() {
        super::production_batch_driver_can_only_call_audited_compat_helpers();
    }
    #[test]
    fn runtime_code_does_not_shell_out_to_oracle_emacs() {
        super::runtime_code_does_not_shell_out_to_oracle_emacs();
    }
    #[test]
    fn runtime_does_not_publish_generated_or_compat_loaddefs() {
        super::runtime_does_not_publish_generated_or_compat_loaddefs();
    }
    #[test]
    fn runtime_keeps_interpreter_metadata_out_of_lisp_symbol_plists() {
        super::runtime_keeps_interpreter_metadata_out_of_lisp_symbol_plists();
    }
    #[test]
    fn runtime_does_not_reintroduce_removed_private_lisp_state() {
        super::runtime_does_not_reintroduce_removed_private_lisp_state();
    }
    #[test]
    fn runtime_contains_no_project_private_lisp_namespace() {
        super::runtime_contains_no_project_private_lisp_namespace();
    }
    #[test]
    fn runtime_does_not_reintroduce_removed_elisp_or_non_gnu_dispatch() {
        super::runtime_does_not_reintroduce_removed_elisp_or_non_gnu_dispatch();
    }
    #[test]
    fn runtime_native_dispatch_calls_only_configured_gnu_c_primitives() {
        super::runtime_native_dispatch_calls_only_configured_gnu_c_primitives();
    }
    #[test]
    fn native_comp_fast_paths_are_audited_against_gnu_c() {
        super::native_comp_fast_paths_are_audited_against_gnu_c();
    }
    #[test]
    fn bare_runtime_does_not_fabricate_gnu_elisp_owned_variable_values() {
        super::bare_runtime_does_not_fabricate_gnu_elisp_owned_variable_values();
    }
    #[test]
    fn bare_runtime_rejects_gnu_elisp_owned_definition_forms() {
        super::bare_runtime_rejects_gnu_elisp_owned_definition_forms();
    }
    #[test]
    fn tty_frontend_does_not_reintroduce_silent_fallback_fabrications() {
        super::tty_frontend_does_not_reintroduce_silent_fallback_fabrications();
    }
    #[test]
    fn gnu_c_manifest_matches_fresh_regeneration() {
        super::gnu_c_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn gnu_c_defsym_manifest_matches_fresh_regeneration() {
        super::gnu_c_defsym_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn lispsym_names_match_fresh_regeneration() {
        super::lispsym_names_match_fresh_regeneration();
    }

    #[test]
    fn gnu_c_bool_variable_manifest_matches_fresh_regeneration() {
        super::gnu_c_bool_variable_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn gnu_c_forwarded_variable_manifest_matches_fresh_regeneration() {
        super::gnu_c_forwarded_variable_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn gnu_c_int_variable_manifest_matches_fresh_regeneration() {
        super::gnu_c_int_variable_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn interpreter_value_fields_are_gc_roots_or_documented() {
        super::interpreter_value_fields_are_gc_roots_or_documented();
    }

    #[test]
    fn thread_locals_are_released_with_the_runtime_or_per_os_thread() {
        super::thread_locals_are_released_with_the_runtime_or_per_os_thread();
    }

    #[test]
    fn native_helper_errors_leave_plain_frames() {
        super::native_helper_errors_leave_plain_frames();
    }

    #[test]
    fn runtime_threads_start_with_process_signals_blocked() {
        super::runtime_threads_start_with_process_signals_blocked();
    }

    #[test]
    fn interpreter_roots_are_dumped_or_documented() {
        super::interpreter_roots_are_dumped_or_documented();
    }

    #[test]
    fn interpreter_fields_are_carried_or_documented() {
        super::interpreter_fields_are_carried_or_documented();
    }

    #[test]
    fn gnu_c_forwarded_defaults_manifest_matches_fresh_regeneration() {
        super::gnu_c_forwarded_defaults_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn gnu_byte_boolean_vars_manifest_matches_fresh_regeneration() {
        super::gnu_byte_boolean_vars_manifest_matches_fresh_regeneration();
    }

    #[test]
    fn builtin_arities_match_fresh_regeneration() {
        super::builtin_arities_match_fresh_regeneration();
    }
}
