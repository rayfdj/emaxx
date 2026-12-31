//! pdumper.c:pdumper_load's point of no return, on the interpreter side
//! (D12): the objects the loader rebuilt are installed as this process's
//! state -- the symbols in the initial obarray's order, the cells of
//! `nil' and `t', the staticpro'd root slots -- and the load is recorded
//! for `pdumper-stats'.  The heap objects, records, buffers, markers,
//! finalizers and root groups were installed by the loader as it read
//! them; this is the symbol table and the static roots.

use super::*;
use crate::lisp::primitives::pdumper::context::FLAG_TRAPPED_WRITE;
use crate::lisp::primitives::pdumper::image::RootSlot;
use crate::lisp::primitives::pdumper::load::{LoadedImage, LoadedSymbol};
use crate::lisp::types::{IdentityHasher, Kind};

/// What pdumper.c keeps of a load: `dump_private.dump_filename' and
/// `load_time', for `pdumper-stats'.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PdumperLoadRecord {
    pub(crate) filename: String,
    pub(crate) load_time: std::time::Duration,
    pub(crate) dump_size: u64,
}

/// One of lispsym's nil and t as an image carries it, pdumper's copied
/// record of the entry (dump_drain_copied_objects): its function, its
/// plist and its trapped_write; its name and value are lispsym's own.
#[derive(Clone, Copy)]
pub(crate) struct LispsymCells {
    pub(crate) symbol: SymbolName,
    pub(crate) function: Value,
    pub(crate) plist: Value,
    pub(crate) trapped_write: bool,
}

impl Interpreter {
    /// RELOC_EMACS_COPY_FROM_DUMP of a lispsym entry: what an image
    /// carries of nil or t, installed in the process's cell.
    pub(crate) fn install_lispsym_cells(&mut self, cells: &LispsymCells) {
        self.install_function_cell(&cells.symbol, &cells.function);
        self.install_plist(&cells.symbol, &cells.plist);
        cells.symbol.cell().set_trapped_write(cells.trapped_write);
    }

    /// The test harness's image template keeps nil's and t's cells as it
    /// was made, as a dump keeps them, for each of its clones to install
    /// (`deep_clone_image'): the cells are the process's, and an editor
    /// before a clone may have left anything in them.
    #[cfg(test)]
    pub(crate) fn keep_lispsym_cells(&mut self) {
        // The cells hold this editor's contents while it is active.
        self.select_symbol_owner();
        self.kept_lispsym = Some(
            [SymbolName::nil(), SymbolName::t()].map(|symbol| LispsymCells {
                symbol,
                function: symbol.cell().function.get(),
                plist: symbol.cell().plist.get(),
                trapped_write: symbol.cell().is_trapped_write(),
            }),
        );
    }

    /// charset.c:init_charset's `charset-map-path': the "charsets"
    /// directory under `data-directory'.
    pub(crate) fn charset_map_path(&mut self) -> Result<Value, LispError> {
        let data_directory = self.global_value("data-directory").unwrap_or(Value::Nil);
        let directory = primitives::call(
            self,
            "expand-file-name",
            &[Value::string("charsets"), data_directory],
            &mut crate::lisp::types::Env::new(),
        )?;
        Ok(Value::list([directory]))
    }

    /// dump_loaded_p.
    pub(crate) fn dump_loaded_p(&self) -> bool {
        self.pdumper_loaded.is_some()
    }

    pub(crate) fn pdumper_load_record(&self) -> Option<&PdumperLoadRecord> {
        self.pdumper_loaded.as_ref()
    }

    /// Install the image's symbols and static roots, then record the load.
    /// A symbol record is found by the symbol's identity, as pdumper.c's
    /// records are the symbols themselves.
    pub(crate) fn install_image(
        &mut self,
        image: &LoadedImage,
        record: PdumperLoadRecord,
    ) -> Result<(), String> {
        let mut records: HashMap<SymbolName, usize, std::hash::BuildHasherDefault<IdentityHasher>> =
            HashMap::with_capacity_and_hasher(image.symbols.len(), Default::default());
        for (index, symbol) in image.symbols.iter().enumerate() {
            records.insert(symbol.symbol, index);
        }
        let builtin = |symbol: &SymbolName| symbol.cell().is_c_symbol();
        // Restore membership in the actual owner. Mutable fields do not
        // determine which symbols the obarray enumerates; the loader
        // interned each of them as it read its record.
        let mut installed = vec![false; image.symbols.len()];
        for name in &image.obarray {
            if builtin(name) {
                continue;
            }
            if let Some(&index) = records.get(name) {
                self.install_symbol(&image.symbols[index]);
                installed[index] = true;
            }
        }
        // Symbols the obarray does not list: one `unintern' removed keeps
        // its name out of the obarray; a made-uninterned one has its own
        // identity; one interned in another obarray keeps its own cells
        // under its internal name (the obarray record lists the object);
        // any other interned symbol belongs in the obarray, as every
        // interned symbol does in GNU (the writer's obarray list can miss
        // a symbol whose only mention is an autoload not yet read into
        // its function cell).
        for (index, symbol) in image.symbols.iter().enumerate() {
            if installed[index] || builtin(&symbol.symbol) {
                continue;
            }
            if symbol.symbol.cell().interned()
                == crate::lisp::alloc::SymbolInterned::InInitialObarray
            {
                self.intern_symbol_name(&symbol.symbol.name_text());
            }
            self.install_symbol(symbol);
        }
        for cells in &image.builtin_cells {
            self.install_lispsym_cells(&LispsymCells {
                symbol: cells.symbol,
                function: cells.function,
                plist: cells.plist,
                trapped_write: cells.flags & FLAG_TRAPPED_WRITE != 0,
            });
        }
        for (slot, value) in &image.roots {
            self.install_root_slot(*slot, value);
        }
        // dump_do_emacs_relocation of the editor's C variables; the
        // process's are stored when its counters stop for the load
        // (`pdumper::load_image_file').
        for (place, value) in &image.variables {
            if !place.is_static() {
                place.store(*value);
            }
        }
        // What the stores reach beyond the variables: Ffuncall's depth
        // gate, and the buffers' copies of undo-inhibit-record-point.
        self.refresh_call_depth_gate();
        self.set_undo_inhibit_record_point(self.c_variables.undo_inhibit_record_point.get());
        // The loader interned the symbols in the order it read their
        // cells; the buckets are filed again as the dumped obarray held
        // them, so `mapatoms' walks them in the same order.
        if image.obarray_size_bits != 0 {
            self.globals
                .restore_initial_order(image.obarray_size_bits, &image.obarray);
        }
        // The forwarded C variables hold the current buffer's bindings, its
        // own (installed with the buffer, before the symbols' defaults) or
        // the default.
        self.refresh_forwarded_eval_cells();
        self.pdumper_loaded = Some(record);
        Ok(())
    }

    /// pdumper_load's dump_hooks (pdumper.c 5784-5785), once every
    /// relocation is done, in the order the dumping process registered
    /// them (pdumper_do_now_and_after_load, emacs.c 1967-2019): minibuf.c
    /// 2274's, keyboard.c 13897's, coding.c 12301's and frame.c 6294's.
    /// (alloc.c's, pdumper.c's thaw_hash_tables and eval.c's have their
    /// counterparts in the loader and the editor's construction.)
    pub(crate) fn run_dump_hooks(&mut self) -> Result<(), LispError> {
        self.init_minibuf_once_for_pdumper();
        self.syms_of_keyboard_for_pdumper()?;
        self.reset_coding_after_pdumper_load();
        self.init_frame_once_for_pdumper();
        Ok(())
    }

    /// pdumper_load's dump_late_hooks (5798-5799), after the late
    /// relocations: window.c 8507's.
    pub(crate) fn run_late_dump_hooks(&mut self) -> Result<(), LispError> {
        self.init_window_once_for_pdumper()
    }

    /// minibuf.c:init_minibuf_once_for_pdumper (2280): "pdumper doesn't
    /// try to preserve frames, windows, and so on, so reset everything
    /// related here": Vminibuffer_list, which the image does not carry,
    /// as no root GNU resets after a load (ROOTS_RESET_AFTER_LOAD); the
    /// levels and the command loop's list are no image's
    /// (`minibuffer_runtime', FIELDS_NOT_CARRIED).
    fn init_minibuf_once_for_pdumper(&mut self) {
        self.minibuffer_list.clear();
    }

    /// frame.c:init_frame_once_for_pdumper (6298): Vframe_list and
    /// selected_frame nil.
    fn init_frame_once_for_pdumper(&mut self) {
        self.frame_states.clear();
        self.selected_frame = None;
    }

    /// editfns.c:init_editfns: the user names of this process, computed
    /// once and kept in their variables (Vuser_real_login_name from the
    /// real uid's account, Vuser_login_name from LOGNAME or USER, else
    /// the effective uid's account, Vuser_full_name from NAME, else the
    /// account the login name claims, with "unknown" where GNU answers
    /// it), then Voperating_system_release from uname(2)'s release
    /// (136-146).  emacs.c:main runs it in every process, dumped or not,
    /// so a loaded image answers this process's names and kernel, not
    /// the dump builder's; a name looked up again on every reference
    /// answered differently when one account lookup failed under load
    /// (the 2026-09-10 gate).
    pub(crate) fn init_editfns(&mut self) {
        for (name, value) in editfns_identity() {
            self.set_global_binding(name, value);
        }
        self.set_global_binding(
            "operating-system-release",
            primitives::uname_field(primitives::UnameField::Release)
                .map(|release| Value::String(SharedText::new(release)))
                .unwrap_or(Value::Nil),
        );
    }

    /// emacs.c:main after load_pdump: the process state the image does
    /// not carry is set from the new process.  `Interpreter::new' takes
    /// these from the process once as GNU's `init_*' functions do; after
    /// a load the image's dump-time values have replaced them, and this
    /// is the second application GNU makes in an initialized process.
    pub(crate) fn init_after_pdump_load(&mut self) -> Result<(), LispError> {
        // emacs.c:main calls macros.c:init_macros in the new process.
        // A saved Lisp array remains in the image, but execution does not
        // resume merely because it was the active macro at dump time.
        self.set_global_binding_key(cached_symbol!("executing-kbd-macro"), Value::Nil);
        // emacs.c:main computes this after load_pdump, from this process's
        // locale rather than the locale under which the image was built.
        self.set_global_binding_key(
            cached_symbol!("internal--text-quoting-flag"),
            if primitives::values::locale_uses_utf8() {
                Value::T
            } else {
                Value::Nil
            },
        );
        // callproc.c:set_initial_environment fills both lists from
        // environ (Fdump_emacs_portable dumped `process-environment' as
        // nil for exactly this).
        self.set_global_binding_key(
            cached_symbol!("initial-environment"),
            initial_environment_list(),
        );
        self.set_global_binding_key(
            cached_symbol!("process-environment"),
            initial_environment_list(),
        );
        // xfaces.c:init_xfaces: lface_id_to_name from the loaded
        // face--new-frame-defaults.
        self.rebuild_lface_id_to_name();
        // editfns.c:init_editfns, which emacs.c:main runs in every process
        // after load_pdump: the user names are this process's.
        self.init_editfns();
        // buffer.c:init_buffer selects *scratch* and initializes its and
        // the first minibuffer's directory from this process's cwd. Other
        // saved buffers retain their own directories.
        let scratch = self
            .find_buffer("*scratch*")
            .map(|(id, _)| id)
            .unwrap_or_else(|| self.create_buffer("*scratch*").0);
        self.set_current_buffer_id(scratch)?;
        let mut directory =
            primitives::bytes_to_shared_unibyte_value(&primitives::default_directory_bytes());
        let handler = primitives::call(
            self,
            "find-file-name-handler",
            &[directory, Value::T],
            &mut crate::lisp::types::Env::new(),
        )?;
        if handler.is_truthy() && primitives::string_text(&directory)? != "/" {
            directory = primitives::call(
                self,
                "concat",
                &[Value::string("/:"), directory],
                &mut crate::lisp::types::Env::new(),
            )?;
        }
        self.set_buffer_local_value_key(scratch, cached_symbol!("default-directory"), directory);
        let minibuffer = primitives::get_minibuffer(self, 0);
        self.set_buffer_local_value_key(minibuffer, cached_symbol!("default-directory"), directory);
        // emacs.c:init_cmdargs.
        self.set_global_binding_key(
            cached_symbol!("command-line-args"),
            primitives::command_line_args_value(),
        );
        for name in [
            "invocation-name",
            "invocation-directory",
            "installation-directory",
        ] {
            if let Some(value) = self.builtin_var_value(name) {
                self.set_global_binding(name, value);
            }
        }
        // callproc.c:init_callproc.
        for name in ["shell-file-name", "data-directory", "doc-directory"] {
            if let Some(value) = self.builtin_var_value(name) {
                self.set_global_binding(name, value);
            }
        }
        self.set_global_binding_key(
            cached_symbol!("exec-directory"),
            Value::string(
                &primitives::current_invocation_directory()
                    .unwrap_or_else(primitives::default_directory),
            ),
        );
        crate::startup::initialize_exec_path(self)?;
        // charset.c:init_charset.
        let charset_map_path = self.charset_map_path()?;
        self.set_global_binding_key(cached_symbol!("charset-map-path"), charset_map_path);
        // timefns.c:init_timefns takes the new process's TZ.
        self.local_time_zone_rule = std::env::var("TZ")
            .map(|value| Value::String(SharedText::new(value)))
            .unwrap_or_else(|_| Value::Symbol("wall".into()));
        // emacs.c: "Erase any pre-dump messages in the message log, to
        // avoid confusion" (message_dolog with message-log-max 0).
        if let Some(buffer_id) = self.find_buffer("*Messages*").map(|(id, _)| id)
            && let Some(mut buffer) = self.get_buffer_by_id_mut(buffer_id)
        {
            let end = buffer.point_max();
            let _ = buffer.delete_region(1, end);
        }
        // keyboard.c:init_keyboard (emacs.c 2555): initial_kboard current,
        // made again with window-system nil.
        self.init_keyboard()?;
        Ok(())
    }

    /// One symbol record: the value cell with its redirect and flags, the
    /// function cell, the plist (the variable's watchers among it).
    fn install_symbol(&mut self, symbol: &LoadedSymbol) {
        use crate::lisp::primitives::pdumper::context::{
            FLAG_ALWAYS_LOCAL, FLAG_CONSTANT, FLAG_DECLARED_SPECIAL, FLAG_FWD_BOOL, FLAG_FWD_INT,
            FLAG_LOCAL_IF_SET, FLAG_LOCALIZED_BESIDE_FORWARDED, FLAG_PER_BUFFER,
            RECORD_HEADER_SHIFT, SYMBOL_FORWARDED, SYMBOL_LOCALIZED, SYMBOL_REDIRECT_MASK,
        };
        let name = symbol.symbol;
        let redirect = symbol.flags & SYMBOL_REDIRECT_MASK;
        let mut flags = 0_u8;
        if redirect == SYMBOL_LOCALIZED || symbol.flags & FLAG_LOCALIZED_BESIDE_FORWARDED != 0 {
            flags |= symbol_cell_flags::LOCALIZED;
        }
        if redirect == SYMBOL_FORWARDED {
            flags |= symbol_cell_flags::FORWARDED;
        }
        for (bit, flag) in [
            (FLAG_DECLARED_SPECIAL, symbol_cell_flags::SPECIAL),
            (FLAG_LOCAL_IF_SET, symbol_cell_flags::LOCAL_IF_SET),
            (FLAG_PER_BUFFER, symbol_cell_flags::PER_BUFFER),
            (FLAG_ALWAYS_LOCAL, symbol_cell_flags::ALWAYS_LOCAL),
            (FLAG_FWD_BOOL, symbol_cell_flags::FWD_BOOL),
            (FLAG_FWD_INT, symbol_cell_flags::FWD_INT),
        ] {
            if symbol.flags & bit != 0 {
                flags |= flag;
            }
        }
        self.globals.install_cell(
            &name,
            SymbolCellSnapshot {
                value: symbol.value,
                alias: symbol.alias,
                flags,
            },
        );
        name.cell().set_constant(symbol.flags & FLAG_CONSTANT != 0);
        // pdumper.c dumps the symbol's redirect as it is, its forward
        // relocated (dump_fwd): the C variable's slot and store bits and
        // its forward, as the record carries them, are the symbol's here,
        // which this process made as a cached key and no C variable (one
        // `makunbound' detached is a plain record, its C variable left as
        // the image's relocations set it).
        let header = (symbol.flags >> RECORD_HEADER_SHIFT) as u32;
        name.cell().install_c_variable_header(header);
        match symbol.forward {
            Some(crate::lisp::eval::CPlace::Variable(fwd)) => name.cell().forward_to(fwd),
            Some(crate::lisp::eval::CPlace::CurrentKboard(current)) => name
                .cell()
                .forward_to_kboard(current, crate::lisp::alloc::header_kboard_offset(header)),
            None => {}
        }
        if let Some(value) = &symbol.value
            && name.cell().has_c_slot()
        {
            self.note_installed_value(&name, value);
        }
        self.install_function_cell(&name, &symbol.function);
        self.install_plist(&name, &symbol.plist);
        // The watchers are in the plist; their symbol's stores are trapped.
        name.cell()
            .set_trapped_write(symbol.flags & FLAG_TRAPPED_WRITE != 0);
    }

    /// The derived state a value carries beside its cell: the forwarded C
    /// slots (`set_global_binding' keeps them too).
    fn note_installed_value(&mut self, symbol: &SymbolName, value: &Value) {
        self.update_forwarded_eval_cell(symbol, value);
    }

    /// Restore the actual function cell, including a voided builtin.
    fn install_function_cell(&mut self, symbol: &SymbolName, function: &Value) {
        self.set_function_binding_symbol(symbol, (!function.is_nil()).then_some(*function));
    }

    fn install_plist(&mut self, symbol: &SymbolName, plist: &Value) {
        if plist.is_nil() && self.symbol_plist_symbol(symbol).is_nil() {
            return;
        }
        // The restored symbol owns the same live plist read by every caller.
        let _ = self.set_symbol_plist_symbol(symbol, *plist);
    }

    /// The inverse of `dump_root_values' for the single slots; the
    /// obarray, the built-in cells, the finalizer heads and the groups
    /// are installed elsewhere.
    fn install_root_slot(&mut self, slot: RootSlot, value: &Value) {
        match slot {
            RootSlot::LoadsInProgress => self.loads_in_progress = *value,
            RootSlot::LocalTimeZoneRule => self.local_time_zone_rule = *value,
            RootSlot::FrameAndBufferState => self.frame_and_buffer_state = *value,
            RootSlot::CurrentGlobalMap => {
                self.current_global_map =
                    (!matches!(value.kind(), Kind::Unbound)).then_some(*value);
            }
            _ => {}
        }
    }
}

/// init_editfns's three values, in the order it computes them.
pub(crate) fn editfns_identity() -> [(&'static str, Value); 3] {
    let real_login = primitives::current_real_user_login_name().unwrap_or_else(|| "unknown".into());
    let login = primitives::current_user_login_name().unwrap_or_else(|| "unknown".into());
    // If the user name claimed in the environment vars differs from the
    // real uid, use the claimed name to find the full name.
    let full_name = std::env::var("NAME")
        .ok()
        .or_else(|| {
            if login == real_login {
                primitives::user_full_name_from_login(&login)
            } else {
                primitives::current_user_id()
                    .ok()
                    .and_then(primitives::user_full_name_from_uid)
            }
        })
        .unwrap_or_else(|| "unknown".into());
    [
        (
            "user-real-login-name",
            Value::String(SharedText::new(real_login)),
        ),
        ("user-login-name", Value::String(SharedText::new(login))),
        ("user-full-name", Value::String(SharedText::new(full_name))),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restored_process_replaces_the_dump_builders_quoting_locale() {
        let mut interpreter = Interpreter::new();
        let utf8 = primitives::values::locale_uses_utf8();
        // Simulate a dump from the opposite locale. The ordinary process
        // control also loads a real C-locale image under C and en_US.UTF-8.
        interpreter.set_global_binding_key(
            cached_symbol!("internal--text-quoting-flag"),
            if utf8 { Value::Nil } else { Value::T },
        );
        interpreter
            .init_after_pdump_load()
            .expect("initialize the restored process");
        assert_eq!(
            interpreter
                .symbol_value_cell("internal--text-quoting-flag")
                .expect("restored quoting flag"),
            if utf8 { Value::T } else { Value::Nil },
        );
        assert_eq!(
            primitives::call(&mut interpreter, "text-quoting-style", &[], &mut Env::new(),)
                .expect("process quoting style"),
            Value::symbol(if utf8 { "curve" } else { "grave" }),
        );
    }

    #[test]
    fn restored_process_replaces_the_dump_builders_operating_system_release() {
        // editfns.c:init_editfns (136-146), which emacs.c:main runs in
        // every process after load_pdump, sets `operating-system-release'
        // from uname(2): an image built under one kernel and loaded under
        // another answers the second kernel's release.
        let mut interpreter = Interpreter::new();
        interpreter.set_global_binding(
            "operating-system-release",
            Value::String(SharedText::from_host_str("zz-dump-builders-release")),
        );
        interpreter
            .init_after_pdump_load()
            .expect("initialize the restored process");
        let expected = primitives::uname_field(primitives::UnameField::Release)
            .map(|release| Value::String(SharedText::new(release)))
            .unwrap_or(Value::Nil);
        assert_eq!(
            interpreter
                .symbol_value_cell("operating-system-release")
                .expect("restored release"),
            expected,
        );
    }

    #[test]
    fn restored_process_replaces_build_paths_and_preserves_other_buffers() {
        // emacs.c:init_cmdargs, callproc.c:init_callproc and
        // buffer.c:init_buffer recreate these values after loading an image.
        let mut interpreter = Interpreter::new();
        let names = [
            "invocation-name",
            "invocation-directory",
            "installation-directory",
            "shell-file-name",
            "data-directory",
            "doc-directory",
            "exec-directory",
        ];
        let expected = names.map(|name| {
            interpreter
                .symbol_value_cell(name)
                .expect("the process initializer installed the variable")
        });
        for name in names {
            interpreter.set_global_binding(name, Value::string("/dump-builder/"));
        }
        let other = interpreter.create_buffer("saved-other-buffer").0;
        interpreter.set_buffer_local_value_key(
            other,
            cached_symbol!("default-directory"),
            Value::string("/saved/"),
        );
        interpreter
            .set_current_buffer_id(other)
            .expect("select saved buffer");
        interpreter
            .init_after_pdump_load()
            .expect("initialize the restored process");
        for (name, expected) in names.into_iter().zip(expected) {
            assert_eq!(
                interpreter
                    .symbol_value_cell(name)
                    .expect("restored variable"),
                expected,
                "{name} retained the builder's value"
            );
        }
        assert_eq!(interpreter.buffer.borrow().name_text(), "*scratch*");
        assert_eq!(
            interpreter.symbol_value_key(cached_symbol!("default-directory")),
            Some(Value::string(&primitives::default_directory()))
        );
        interpreter
            .set_current_buffer_id(other)
            .expect("select the retained buffer");
        assert_eq!(
            interpreter.symbol_value_key(cached_symbol!("default-directory")),
            Some(Value::string("/saved/"))
        );
    }
}
