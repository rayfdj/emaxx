use super::local_cells::live;
use super::symbol_cells::{
    ALWAYS_LOCAL, FORWARDED, FWD_BOOL, FWD_INT, LOCAL_IF_SET, LOCALIZED, PER_BUFFER, SPECIAL,
};
use super::*;
use crate::lisp::types::Kind;
use crate::lisp::types::LispErrorKind;
use crate::lisp::types::SymbolName;
use std::sync::atomic::Ordering;

/// The C variables the evaluator reads, each in `c_variables' (or the
/// symbol table's or the fault handler's), which its symbol forwards to
/// (`connect_forwarded_eval_cells'): the six whose symbols GNU has
/// DEFSYMs for.  `FORWARDED_EVAL_SLOTS' has the other seven; a
/// variable's index (`forwarded_eval_cell_fwd') is its place in the two
/// lists taken as one, this one first.
const FORWARDED_EVAL_DEFSYMS: [crate::lisp::types::symbols::SymbolKey; 6] = [
    symbol_key!("inhibit-quit"),
    symbol_key!("overriding-plist-environment"),
    symbol_key!("debug-on-next-call"),
    symbol_key!("symbols-with-pos-enabled"),
    symbol_key!("case-fold-search"),
    symbol_key!("inhibit-changing-match-data"),
];

/// The C variables the evaluator reads that C names as variables alone
/// (Vquit_flag, max_lisp_eval_depth): the rest of
/// `FORWARDED_EVAL_DEFSYMS'' list.
const FORWARDED_EVAL_SLOTS: [crate::lisp::types::symbols::SlotKey; 7] = [
    cached_symbol!("quit-flag"),
    cached_symbol!("throw-on-input"),
    cached_symbol!("load-path"),
    cached_symbol!("max-lisp-eval-depth"),
    cached_symbol!("undo-inhibit-record-point"),
    cached_symbol!("attempt-orderly-shutdown-on-fatal-signal"),
    cached_symbol!("parse-sexp-lookup-properties"),
];

/// The names of the thirteen variables, by index.
fn forwarded_eval_names() -> impl Iterator<Item = &'static str> {
    FORWARDED_EVAL_DEFSYMS
        .into_iter()
        .map(crate::lisp::types::symbols::SymbolKey::name)
        .chain(
            FORWARDED_EVAL_SLOTS
                .into_iter()
                .map(crate::lisp::types::symbols::SlotKey::name),
        )
}

/// The selected editor's symbols of the thirteen variables, by index,
/// each key read as the walk reaches it.
fn forwarded_eval_symbols() -> impl Iterator<Item = SymbolName> {
    FORWARDED_EVAL_DEFSYMS
        .into_iter()
        .map(crate::lisp::types::symbols::SymbolKey::symbol)
        .chain(
            FORWARDED_EVAL_SLOTS
                .into_iter()
                .map(crate::lisp::types::symbols::SlotKey::symbol),
        )
}

/// Whether SYMBOL is one of the variables whose C variables the evaluator
/// reads, which hold the current buffer's binding.
pub(super) fn is_forwarded_eval_cell(symbol: &SymbolName) -> bool {
    // The names first, by the length and bytes of SYMBOL_NAME: a symbol
    // named like none of them is none of them, and the editor's key table
    // is read only for one that is, in the list its name is of.
    let defsym = symbol.with_name_bytes(|name| match name {
        b"inhibit-quit"
        | b"overriding-plist-environment"
        | b"debug-on-next-call"
        | b"symbols-with-pos-enabled"
        | b"case-fold-search"
        | b"inhibit-changing-match-data" => Some(true),
        b"quit-flag"
        | b"throw-on-input"
        | b"load-path"
        | b"max-lisp-eval-depth"
        | b"undo-inhibit-record-point"
        | b"attempt-orderly-shutdown-on-fatal-signal"
        | b"parse-sexp-lookup-properties" => Some(false),
        _ => None,
    });
    match defsym {
        Some(true) => {
            crate::lisp::types::symbols::SymbolKey::position_in(&FORWARDED_EVAL_DEFSYMS, symbol)
                .is_some()
        }
        Some(false) => {
            crate::lisp::types::symbols::SlotKey::position_in(&FORWARDED_EVAL_SLOTS, symbol)
                .is_some()
        }
        None => false,
    }
}

/// Whether SYMBOL's bindings may be loaded (`LoadedBindings'): a
/// buffer-local variable whose bindings the buffers' cells hold, not one
/// whose value the evaluator mirrors or a buffer holds itself
/// (`text-conversion-style', `buffer-undo-list').
pub(super) fn loadable(symbol: &SymbolName) -> bool {
    symbol.cell().has_local_value_cells()
        && !is_forwarded_eval_cell(symbol)
        && !symbol.is(cached_symbol!("text-conversion-style"))
        && !symbol.is(symbol_key!("buffer-undo-list"))
}

impl BacktraceFrame {
    /// backtrace_function: the frame's function word (an unevaluated
    /// frame's original_fun).
    pub(super) fn function_snapshot(&self) -> Value {
        self.function
    }

    /// An UNEVALLED frame's `*backtrace_args (pdl)': original_args, the
    /// form's cdr as it was at the call; None for an evaluated frame.
    fn original_args(&self) -> Option<Value> {
        if self.evald() {
            return None;
        }
        self.lisp_values()?.first().copied()
    }

    pub(super) fn args_snapshot(&self) -> Vec<Value> {
        if let Some(words) = self.native_words() {
            return crate::lisp::native_comp::decode_active_backtrace_arguments(words)
                .expect("a native backtrace frame is inspected only during its activation")
                .expect("a native backtrace frame contains valid Lisp words");
        }
        let Some(tail) = self.original_args() else {
            return self.lisp_values().unwrap_or(&[]).to_vec();
        };
        tail.to_vec().unwrap_or_else(|_| vec![tail])
    }

    /// backtrace_frame_apply's ARGS: an UNEVALLED frame's argument list
    /// itself (original_args), else a fresh list of the arguments.
    pub(super) fn args_list(&self) -> Value {
        if let Some(tail) = self.original_args() {
            return tail;
        }
        Value::list(self.args_snapshot())
    }
}

/// The always-local slots a buffer made with `reset_always_local_slots'
/// holds in its bindings' fixed block, in that block's order.
pub(crate) const FIXED_SLOT_NAMES: [&str; FIXED_SLOTS] = [
    "default-directory",
    "buffer-backed-up",
    "buffer-saved-size",
    "buffer-auto-save-file-name",
    "buffer-read-only",
    "major-mode",
    "local-minor-modes",
    "mode-name",
    "buffer-file-format",
    "buffer-auto-save-file-format",
    "point-before-scroll",
    "buffer-invisibility-spec",
    "buffer-display-count",
    "buffer-display-time",
];

impl InterpreterState {
    /// data.c's C variable symbols_with_pos_enabled: the one this editor's
    /// symbol table holds, which lisp.h's EQ reads where no interpreter is
    /// at hand (`types::eq').
    #[inline]
    pub(crate) fn symbols_with_positions_enabled(&self) -> bool {
        self.globals.symbols_with_pos_enabled().get()
    }

    /// `NILP (Vquit_flag)': Ffuncall's depth gate is below every depth
    /// while the quit flag is set (every store of it refreshes the gate,
    /// `refresh_call_depth_gate'), so a gate of zero or more answers for
    /// it without a read of the variable.
    #[inline]
    pub(crate) fn quit_flag_is_nil(&self) -> bool {
        self.call_depth_gate >= 0 || self.c_variables.quit_flag.get().is_nil()
    }

    #[inline]
    pub(crate) fn max_lisp_eval_depth_value(&self) -> i64 {
        self.c_variables.max_lisp_eval_depth.get()
    }

    /// eval.c's debug_on_next_call, as the call entries read it: Ffuncall's
    /// depth gate is below every depth while it is set (every store of it
    /// refreshes the gate, `refresh_call_depth_gate'), so a gate of zero or
    /// more answers for it without a read of the variable.
    #[inline]
    pub(crate) fn debug_on_next_call(&self) -> bool {
        self.call_depth_gate < 0 && self.c_variables.debug_on_next_call.get()
    }

    /// The forwards of this editor's symbols into its own C variables
    /// undone, each symbol keeping the value it reads
    /// (`SymbolCell::unforward'), for a state going away: its symbols can
    /// outlive it, held by the table selected last.
    pub(super) fn disconnect_forwarded_eval_cells(&self) {
        for name in forwarded_eval_names() {
            let Some(symbol) = self.globals.find_initial_name(name) else {
                continue;
            };
            let address = match symbol.cell().forward() {
                Some(crate::lisp::alloc::LispFwd::Obj(variable)) => variable.as_ptr() as usize,
                Some(crate::lisp::alloc::LispFwd::Int(variable)) => variable.as_ptr() as usize,
                Some(crate::lisp::alloc::LispFwd::Bool(variable)) => variable.as_ptr() as usize,
                _ => continue,
            };
            if self.c_variables.holds(address) {
                symbol.cell().unforward();
            }
        }
        for name in crate::lisp::types::symbols::KEYBOARD_VARIABLES {
            if let Some(symbol) = self.globals.find_initial_name(name) {
                symbol.cell().unforward_kboard();
            }
        }
    }
}

impl Interpreter {
    pub(crate) fn begin_minibuffer_runtime(
        &mut self,
        buffer_id: u64,
        window: primitives::WindowRef,
        prompt: String,
    ) -> MinibufferRuntimeState {
        let previous = self.minibuffer_runtime.clone();
        self.minibuffer_activation_count = self.minibuffer_activation_count.saturating_add(1);
        // read_minibuf's Vcommand_loop_level_list.
        let mut command_loop_levels = previous.command_loop_levels.clone();
        command_loop_levels.push(self.command_loop_recursion_depth);
        self.minibuffer_runtime = MinibufferRuntimeState {
            active_buffer_id: Some(buffer_id),
            active_window: Some(window),
            activation_id: Some(self.minibuffer_activation_count),
            depth: previous.depth.saturating_add(1),
            prompt: Some(prompt),
            command_loop_levels,
        };
        previous
    }

    pub(crate) fn restore_minibuffer_runtime(&mut self, state: MinibufferRuntimeState) {
        self.minibuffer_runtime = state;
    }

    pub(crate) fn active_minibuffer_buffer_id(&self) -> Option<u64> {
        self.minibuffer_runtime.active_buffer_id
    }

    pub(crate) fn active_minibuffer_window_value(&self) -> Option<Value> {
        self.minibuffer_runtime
            .active_window
            .map(primitives::WindowRef::value)
    }

    pub(crate) fn active_minibuffer_activation_id(&self) -> Option<u64> {
        self.minibuffer_runtime.activation_id
    }

    pub(crate) fn minibuffer_depth(&self) -> usize {
        self.minibuffer_runtime.depth
    }

    /// minibuf.c:minibuf_c_loop_level: the command loop level the
    /// minibuffer at DEPTH was read from.
    pub(crate) fn minibuffer_command_loop_level(&self, depth: usize) -> Option<usize> {
        depth
            .checked_sub(1)
            .and_then(|index| self.minibuffer_runtime.command_loop_levels.get(index))
            .copied()
    }

    pub(crate) fn minibuffer_prompt_text(&self) -> Option<&str> {
        self.minibuffer_runtime.prompt.as_deref()
    }

    /// Set the current buffer's visited name together with metadata derived
    /// from that name.  `buffer-file-name' is one logical state transition:
    /// callers must not have to remember a second remote-visit registration
    /// for modification-time, locking, or supersession policy to work.
    pub(crate) fn set_current_buffer_file_name(&mut self, file: Value) {
        self.buffer.borrow_mut().set_file_name(file);
    }

    /// SYMBOL is `text-conversion-style', still forwarded to buffer.h's
    /// native field.
    pub(crate) fn has_native_text_conversion_style(&self, symbol: &SymbolName) -> bool {
        cached_symbol!("text-conversion-style").with(|key| key == symbol)
            && self.globals.has_flag(symbol, FORWARDED)
    }

    /// The C default survives disconnection of its Lisp symbol. The existing
    /// detached-slot storage then owns that default, not a buffer field copy.
    pub(crate) fn native_text_conversion_style_default(&self) -> Value {
        if let Some(value) = cached_symbol!("text-conversion-style")
            .with(|symbol| self.detached_forwarded_variables.get(symbol))
        {
            return *value;
        }
        // Not a KBOARD variable: the global cell, by the symbol held
        // interned (each new buffer reads it).
        cached_symbol!("text-conversion-style")
            .with(|symbol| self.globals.value(symbol))
            .unwrap_or(Value::Nil)
    }

    /// The always-local slot SYMBOL forwards to that the buffer record
    /// holds: the flag first.
    fn buffer_field_slot_of(&self, symbol: &SymbolName) -> Option<BufferFieldSlot> {
        if !self.globals.has_flag(symbol, ALWAYS_LOCAL) {
            return None;
        }
        buffer_field_slot(symbol)
    }

    /// BVAR (BUFFER, SLOT); None for no live buffer.
    fn buffer_field_value(&self, buffer_id: u64, slot: BufferFieldSlot) -> Option<Value> {
        let buffer = self.get_buffer_by_id(buffer_id)?;
        Some(buffer_field_of(&buffer, slot))
    }

    /// bset_* of SLOT in BUFFER.  `enable-multibyte-characters' is a
    /// constant only `set-buffer-multibyte' changes.
    fn set_buffer_field_value(&mut self, buffer_id: u64, slot: BufferFieldSlot, value: Value) {
        if matches!(value.kind(), Kind::Unbound) {
            return;
        }
        let Some(mut buffer) = self.get_buffer_by_id_mut(buffer_id) else {
            return;
        };
        match slot {
            BufferFieldSlot::FileName => buffer.set_file_name(value),
            BufferFieldSlot::FileTruename => buffer.set_file_truename(value),
            BufferFieldSlot::MarkActive => buffer.set_mark_active_value(value),
            BufferFieldSlot::Multibyte => {}
            BufferFieldSlot::UndoList => buffer.set_undo_list(value),
        }
    }

    /// buffer.c reset_buffer and reset_buffer_local_variables: the always-
    /// local slots (buffer_local_flags index -1) a buffer starts with, each
    /// its own from the start, DIRECTORY the creating buffer's; the slots
    /// on the buffer record are reset with it.
    pub(crate) fn reset_always_local_slots(&mut self, buffer_id: u64, directory: Value) {
        // In FIXED_SLOT_NAMES' order.
        let symbols: [SymbolName; super::local_cells::FIXED_SLOTS] = [
            symbol_key!("default-directory").symbol(),
            cached_symbol!("buffer-backed-up").symbol(),
            cached_symbol!("buffer-saved-size").symbol(),
            cached_symbol!("buffer-auto-save-file-name").symbol(),
            symbol_key!("buffer-read-only").symbol(),
            cached_symbol!("major-mode").symbol(),
            cached_symbol!("local-minor-modes").symbol(),
            cached_symbol!("mode-name").symbol(),
            cached_symbol!("buffer-file-format").symbol(),
            cached_symbol!("buffer-auto-save-file-format").symbol(),
            cached_symbol!("point-before-scroll").symbol(),
            cached_symbol!("buffer-invisibility-spec").symbol(),
            cached_symbol!("buffer-display-count").symbol(),
            cached_symbol!("buffer-display-time").symbol(),
        ];
        debug_assert!(
            symbols
                .iter()
                .zip(FIXED_SLOT_NAMES)
                .all(|(symbol, name)| symbol.name_bytes_eq(name.as_bytes()))
        );
        let values = [
            directory,
            Value::Nil,
            Value::Integer(0),
            Value::Nil,
            Value::Nil,
            Value::Symbol(symbol_key!("fundamental-mode").with(Clone::clone)),
            Value::Nil,
            self.fundamental_mode_name,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::T,
            Value::Integer(0),
            Value::Nil,
        ];
        // A buffer just made has no bindings yet: its slots are made at
        // once, each with its symbol.
        if !self.buffer_locals.contains_key(&buffer_id) {
            for symbol in &symbols {
                self.globals.set_flag(symbol, LOCALIZED);
            }
            self.buffer_locals.insert(
                buffer_id,
                super::LocalCells::with_fixed_slots(symbols, values),
            );
            return;
        }
        for (symbol, value) in symbols.iter().zip(values) {
            self.set_buffer_local_value_symbol(buffer_id, symbol, value);
        }
    }

    /// reset_buffer_local_variables's own assignments, which every
    /// `kill-all-local-variables' repeats.
    pub(crate) fn reset_major_mode_slots(&mut self, buffer_id: u64) {
        for (key, value) in [
            (
                cached_symbol!("major-mode"),
                Value::Symbol(symbol_key!("fundamental-mode").with(Clone::clone)),
            ),
            (cached_symbol!("mode-name"), self.fundamental_mode_name),
            (cached_symbol!("buffer-invisibility-spec"), Value::T),
        ] {
            let symbol = key.with(Clone::clone);
            self.set_buffer_local_value_symbol(buffer_id, &symbol, value);
        }
    }

    fn reset_buffer_text_conversion_style(&mut self, buffer_id: u64) {
        let default = self.native_text_conversion_style_default();
        if let Some(mut buffer) = self.get_buffer_by_id_mut(buffer_id) {
            buffer.text_conversion_style = default;
            buffer.text_conversion_style_is_local = false;
        }
    }

    /// The bound value of a native field or local alist cell.
    /// Callers that need the locality flag use `buffer_local_binding'.
    /// `buffer_local_value' of the cached key's symbol.
    pub(crate) fn buffer_local_value_key(
        &self,
        buffer_id: u64,
        key: impl crate::lisp::types::symbols::Key,
    ) -> Option<Value> {
        key.with(|symbol| self.buffer_local_value_symbol(buffer_id, symbol))
    }

    pub fn buffer_local_value(&self, buffer_id: u64, name: &str) -> Option<Value> {
        SymbolName::find(name).and_then(|symbol| self.buffer_local_value_symbol(buffer_id, &symbol))
    }

    /// `buffer_local_value' of the symbol in hand: `text-conversion-style'
    /// answers its field whether or not it is local.
    pub(crate) fn buffer_local_value_symbol(
        &self,
        buffer_id: u64,
        symbol: &SymbolName,
    ) -> Option<Value> {
        if self.has_native_text_conversion_style(symbol) {
            return self
                .get_buffer_by_id(buffer_id)
                .map(|buffer| buffer.text_conversion_style);
        }
        if let Some(slot) = self.buffer_field_slot_of(symbol) {
            return self.buffer_field_value(buffer_id, slot);
        }
        self.buffer_locals
            .get(&buffer_id)
            .and_then(|locals| locals.binding(symbol))
            .flatten()
    }

    /// `assq_no_quit (symbol, BVAR (buffer, local_var_alist))': `Some(None)'
    /// is a binding whose value is void.
    pub(crate) fn buffer_local_binding(&self, buffer_id: u64, name: &str) -> Option<Option<Value>> {
        let symbol = SymbolName::find(name)?;
        if self.has_native_text_conversion_style(&symbol) {
            return self.get_buffer_by_id(buffer_id).and_then(|buffer| {
                buffer
                    .text_conversion_style_is_local
                    .then_some(Some(buffer.text_conversion_style))
            });
        }
        if let Some(slot) = self.buffer_field_slot_of(&symbol) {
            return self.buffer_field_value(buffer_id, slot).map(Some);
        }
        self.buffer_locals
            .get(&buffer_id)
            .and_then(|locals| locals.binding(&symbol))
    }

    pub(crate) fn buffer_local_binding_symbol(
        &self,
        buffer_id: u64,
        symbol: &SymbolName,
    ) -> Option<Option<Value>> {
        // The binding loaded for BUFFER, while it still is (data.c's blv
        // with `where' the buffer).
        if let Some(loaded) = self.loaded_bindings.get(symbol, buffer_id) {
            return loaded.map(|value| live(value.get()));
        }
        if self.has_native_text_conversion_style(symbol) {
            return self.get_buffer_by_id(buffer_id).and_then(|buffer| {
                buffer
                    .text_conversion_style_is_local
                    .then_some(Some(buffer.text_conversion_style))
            });
        }
        if let Some(slot) = self.buffer_field_slot_of(symbol) {
            return self.buffer_field_value(buffer_id, slot).map(Some);
        }
        // Each buffer-local cell is made after its symbol is flagged
        // LOCALIZED (make-local-variable's SYMBOL_LOCALIZED), so a symbol
        // without the flag has none in any buffer.
        if !self.globals.has_flag(symbol, LOCALIZED) {
            return None;
        }
        let binding = self
            .buffer_locals
            .get(&buffer_id)
            .and_then(|locals| locals.binding_cell(symbol));
        if loadable(symbol) {
            self.loaded_bindings.load(symbol, buffer_id, binding);
        }
        binding.map(|value| live(value.get()))
    }

    pub(crate) fn has_buffer_local_binding(&self, buffer_id: u64, name: &str) -> bool {
        self.buffer_local_binding(buffer_id, name).is_some()
    }

    /// `has_buffer_local_binding' for a symbol in hand: no name to find.
    pub(crate) fn has_buffer_local_binding_symbol(
        &self,
        buffer_id: u64,
        symbol: &SymbolName,
    ) -> bool {
        self.buffer_local_binding_symbol(buffer_id, symbol)
            .is_some()
    }

    /// `set_buffer_local_value' of the cached key's symbol.
    pub(crate) fn set_buffer_local_value_key(
        &mut self,
        buffer_id: u64,
        key: impl crate::lisp::types::symbols::Key,
        value: Value,
    ) {
        self.set_buffer_local_value_symbol(buffer_id, &key.symbol(), value);
    }

    pub fn set_buffer_local_value(&mut self, buffer_id: u64, name: &str, value: Value) {
        self.set_buffer_local_value_symbol(buffer_id, &SymbolName::intern_str(name), value);
    }

    /// `set_buffer_local_value' for the symbol in hand: the flag and the
    /// buffer's cell by id, the forwarded C cell only for a symbol that
    /// has one.
    pub(crate) fn set_buffer_local_value_symbol(
        &mut self,
        buffer_id: u64,
        symbol: &SymbolName,
        value: Value,
    ) {
        if self.has_native_text_conversion_style(symbol) {
            if let Some(mut buffer) = self.get_buffer_by_id_mut(buffer_id) {
                buffer.text_conversion_style = value;
                buffer.text_conversion_style_is_local = true;
            }
            return;
        }
        if let Some(slot) = self.buffer_field_slot_of(symbol) {
            self.set_buffer_field_value(buffer_id, slot, value);
            return;
        }
        self.globals.set_flag(symbol, LOCALIZED);
        let value = if matches!(value.kind(), Kind::Unbound) {
            value
        } else if self.has_c_slot_symbol(symbol) {
            let value = self.normalize_forwarded_eval_cell(symbol, value);
            if buffer_id == self.current_buffer_id() {
                self.update_forwarded_eval_cell(symbol, &value);
            }
            value
        } else {
            value
        };
        let state = &mut **self;
        state.buffer_locals.entry(buffer_id).or_default().insert(
            symbol,
            value,
            &state.loaded_bindings,
        );
    }

    /// The binding of SYMBOL in BUFFER_ID killed: its alist cell, or the
    /// `text-conversion-style' field's flag; a slot on the buffer record is
    /// never unmade (buffer_local_flags index -1: always local).
    pub(crate) fn remove_buffer_local_value_symbol(&mut self, buffer_id: u64, symbol: &SymbolName) {
        if self.has_native_text_conversion_style(symbol) {
            self.reset_buffer_text_conversion_style(buffer_id);
        }
        if self.buffer_field_slot_of(symbol).is_some() {
            return;
        }
        let state = &mut **self;
        let remove_buffer = state
            .buffer_locals
            .get_mut(&buffer_id)
            .is_some_and(|locals| {
                locals.remove(symbol, &state.loaded_bindings);
                locals.is_empty()
            });
        if remove_buffer {
            self.buffer_locals.remove(&buffer_id);
        }
        if buffer_id == self.current_buffer_id()
            && let Some(value) = self.global_binding_value_symbol(symbol)
        {
            self.update_forwarded_eval_cell(symbol, &value);
        }
    }

    pub fn clear_buffer_local_state(&mut self, buffer_id: u64) {
        self.reset_buffer_text_conversion_style(buffer_id);
        self.remove_buffer_alist_locals(buffer_id);
        crate::lisp::primitives::casetab::reset_buffer_case_tables(self, buffer_id);
        self.reset_buffer_syntax_table(buffer_id);
        self.reset_buffer_category_table(buffer_id);
        self.reset_buffer_keymap(buffer_id);
        self.reset_treesit_parser_list(buffer_id);
    }

    /// reset_buffer_local_variables's bset_keymap (b, Qnil).
    fn reset_buffer_keymap(&mut self, buffer_id: u64) {
        if let Some(mut buffer) = self.get_buffer_by_id_mut(buffer_id) {
            buffer.set_keymap(Value::Nil);
        }
    }

    /// Drop every local binding of BUFFER_ID. A current buffer's evaluator
    /// cells return to the global values, as GNU's swap_in_global_binding
    /// does for each killed local.
    pub(super) fn remove_buffer_locals(&mut self, buffer_id: u64) {
        let refresh =
            buffer_id == self.current_buffer_id() && self.has_forwarded_eval_local(buffer_id);
        if let Some(locals) = self.buffer_locals.remove(&buffer_id) {
            locals.discard(&self.loaded_bindings);
        }
        if refresh {
            self.refresh_forwarded_eval_cells();
        }
    }

    /// reset_buffer_local_variables's reset of BUFFER_ID's local_var_alist:
    /// its bindings go, the always-local slots made with the buffer (struct
    /// buffer's fields) stay. A current buffer's evaluator cells return to
    /// the global values.
    fn remove_buffer_alist_locals(&mut self, buffer_id: u64) {
        let refresh =
            buffer_id == self.current_buffer_id() && self.has_forwarded_eval_local(buffer_id);
        let state = &mut **self;
        if let Some(locals) = state.buffer_locals.get_mut(&buffer_id) {
            locals.discard_cells(&state.loaded_bindings);
            if locals.is_empty() {
                self.buffer_locals.remove(&buffer_id);
            }
        }
        if refresh {
            self.refresh_forwarded_eval_cells();
        }
    }

    /// reset_buffer_local_variables' splice of BUFFER_ID's local_var_alist
    /// after its walk: the bindings of KILLED deleted, those of KEPT where
    /// they stand (`LocalCells::splice').  A current buffer's evaluator
    /// cells then load what it sees.
    fn splice_buffer_alist_locals(
        &mut self,
        buffer_id: u64,
        killed: &[SymbolName],
        kept: &[SymbolName],
    ) {
        let refresh =
            buffer_id == self.current_buffer_id() && self.has_forwarded_eval_local(buffer_id);
        let state = &mut **self;
        if let Some(locals) = state.buffer_locals.get_mut(&buffer_id) {
            locals.splice(killed, kept, &state.loaded_bindings);
            if locals.is_empty() {
                self.buffer_locals.remove(&buffer_id);
            }
        }
        if refresh {
            self.refresh_forwarded_eval_cells();
        }
    }

    /// reset_buffer_local_variables after the walk of the local_var_alist,
    /// whose bindings KILLED are deleted and KEPT stay, and the slots reset.
    pub fn clear_buffer_local_state_for_mode_change(
        &mut self,
        buffer_id: u64,
        killed: &[SymbolName],
        kept: &[SymbolName],
    ) {
        self.reset_buffer_text_conversion_style(buffer_id);
        self.splice_buffer_alist_locals(buffer_id, killed, kept);
        crate::lisp::primitives::casetab::reset_buffer_case_tables(self, buffer_id);
        // The syntax and category tables' per-buffer indices are not
        // permanent (buffer_permanent_local_flags), so they return to the
        // defaults.
        self.reset_buffer_syntax_table(buffer_id);
        self.reset_buffer_category_table(buffer_id);
        self.reset_buffer_keymap(buffer_id);
        // So is ts_parser_list's.
        self.reset_treesit_parser_list(buffer_id);
    }

    pub fn clone_buffer_local_state(&mut self, from_buffer_id: u64, to_buffer_id: u64) {
        let style = self.get_buffer_by_id(from_buffer_id).map(|buffer| {
            (
                buffer.text_conversion_style,
                buffer.text_conversion_style_is_local,
            )
        });
        if let Some((value, local)) = style
            && let Some(mut buffer) = self.get_buffer_by_id_mut(to_buffer_id)
        {
            buffer.text_conversion_style = value;
            buffer.text_conversion_style_is_local = local;
        }
        let locals = self
            .buffer_locals
            .get(&from_buffer_id)
            .into_iter()
            .flat_map(|locals| locals.iter())
            .map(|(symbol, value)| (*symbol, value))
            .collect::<Vec<_>>();
        for (symbol, value) in locals {
            self.set_buffer_local_value_symbol(to_buffer_id, &symbol, value);
        }

        if let Some(tables) = self.buffer_case_tables(from_buffer_id) {
            self.install_buffer_case_tables(to_buffer_id, tables);
        }
        // clone_per_buffer_values copies BVAR (from, syntax_table) and
        // BVAR (from, category_table) too.
        if let Some(table) = self.buffer_syntax_table_id(from_buffer_id) {
            self.install_buffer_syntax_table(to_buffer_id, table);
        }
        if let Some(table) = self.buffer_category_table_id(from_buffer_id) {
            self.install_buffer_category_table(to_buffer_id, table);
        }
        // And BVAR (from, keymap).
        let keymap = self
            .get_buffer_by_id(from_buffer_id)
            .map_or(Value::Nil, |buffer| buffer.keymap());
        if let Some(mut buffer) = self.get_buffer_by_id_mut(to_buffer_id) {
            buffer.set_keymap(keymap);
        }
    }

    /// Run the native `make-indirect-buffer' clone hook in the new buffer
    /// while restoring the caller's buffer even when a hook signals.
    pub(crate) fn run_clone_indirect_buffer_hook(
        &mut self,
        new_buffer_id: u64,
        env: &mut Env,
    ) -> Result<(), LispError> {
        let saved_buffer_id = self.current_buffer_id();
        self.set_current_buffer_id(new_buffer_id)?;
        let result = crate::lisp::primitives::run_hook(
            self,
            &symbol_key!("clone-indirect-buffer-hook").symbol(),
            env,
        );
        let restore = self.set_current_buffer_id(saved_buffer_id);
        match (result, restore) {
            (Err(error), _) => Err(error),
            (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    /// Every local binding of BUFFER_ID in first-binding order; a void
    /// local carries `Value::Unbound'.
    #[cfg(test)]
    pub fn buffer_local_variables(&self, buffer_id: u64) -> Vec<(String, Value)> {
        let mut values = self
            .buffer_alist_local_variables(buffer_id)
            .into_iter()
            .map(|(symbol, value)| (symbol.name_text(), value))
            .collect::<Vec<_>>();
        if let Some(style) = self.text_conversion_style_slot(buffer_id) {
            values.insert(0, ("text-conversion-style".into(), style));
        }
        values
    }

    /// The cells of BUFFER_ID's local_var_alist and the slots kept with
    /// them, in first-binding order, without the `text-conversion-style'
    /// field.
    pub(crate) fn buffer_alist_local_variables(&self, buffer_id: u64) -> Vec<(SymbolName, Value)> {
        self.buffer_locals
            .get(&buffer_id)
            .map(|locals| {
                locals
                    .iter()
                    .map(|(symbol, value)| (*symbol, value))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// BUFFER_ID's `text-conversion-style' field while its local flag is
    /// set, whatever the symbol's redirect: makunbound leaves a forwarded
    /// symbol plain (data.c:set_internal's voide case) but the slot and
    /// its flag as they were.
    pub(crate) fn text_conversion_style_slot(&self, buffer_id: u64) -> Option<Value> {
        self.get_buffer_by_id(buffer_id).and_then(|buffer| {
            buffer
                .text_conversion_style_is_local
                .then_some(buffer.text_conversion_style)
        })
    }

    /// `blv->local_if_set = 1' (data.c:Fmake_variable_buffer_local).
    pub fn mark_auto_buffer_local(&mut self, name: &str) {
        self.globals
            .set_flag_by_name(name, LOCAL_IF_SET | LOCALIZED);
    }

    /// `mark_auto_buffer_local' of the symbol in hand.
    pub(crate) fn mark_auto_buffer_local_symbol(&mut self, symbol: &SymbolName) {
        self.globals.set_flag(symbol, LOCAL_IF_SET | LOCALIZED);
    }

    pub(crate) fn is_auto_buffer_local_symbol(&self, symbol: &SymbolName) -> bool {
        self.globals.has_flag(symbol, LOCAL_IF_SET)
    }

    /// Define a global value cell and its dynamic-binding contract together.
    /// Native DEFVAR-style startup state must never require two coordinated
    /// calls at the definition site.
    pub fn define_special_variable(&mut self, name: &str, value: Value) {
        SymbolName::intern_str(name).cell().set_c_slot(true);
        self.set_global_binding(name, value);
        self.mark_special_variable(name);
    }

    /// Define a native per-buffer value and its locality metadata atomically.
    pub fn define_per_buffer_special(&mut self, name: &str, value: Value) {
        SymbolName::intern_str(name).cell().set_c_slot(true);
        self.set_global_binding(name, value);
        self.mark_per_buffer_special(name);
    }

    /// Define a native always-buffer-local value and its locality metadata.
    pub fn define_always_buffer_local_special(&mut self, name: &str, value: Value) {
        SymbolName::intern_str(name).cell().set_c_slot(true);
        self.set_global_binding(name, value);
        self.mark_always_buffer_local_special(name);
    }

    /// Mark a native DEFVAR_PER_BUFFER variable that inherits its default
    /// until assigned locally (a positive buffer_local_flags index in GNU).
    pub fn mark_per_buffer_special(&mut self, name: &str) {
        SymbolName::intern_str(name).cell().set_c_slot(true);
        self.mark_auto_buffer_local(name);
        self.mark_special_variable(name);
        self.globals.set_flag_by_name(name, PER_BUFFER);
    }

    /// Mark a native DEFVAR_PER_BUFFER variable whose GNU buffer slot has
    /// index -1 and is therefore always local.  A dynamic binding made in one
    /// buffer must not forward into another buffer for this subset.
    pub fn mark_always_buffer_local_special(&mut self, name: &str) {
        self.mark_per_buffer_special(name);
        self.globals.set_flag_by_name(name, ALWAYS_LOCAL);
    }

    #[cfg(test)]
    pub fn is_per_buffer_special(&self, name: &str) -> bool {
        SymbolName::find(name).is_some_and(|symbol| self.globals.has_flag(&symbol, PER_BUFFER))
    }

    pub(crate) fn is_always_buffer_local_symbol(&self, symbol: &SymbolName) -> bool {
        self.globals.has_flag(symbol, ALWAYS_LOCAL)
    }

    /// buffer.c:reset_buffer_local_variables (B, 1) as Fkill_buffer leaves
    /// a killed BUFFER's slots: the always-local ones as they were, but
    /// for its mode, mode name and invisibility spec, in
    /// Fbuffer_local_variables' order (Unbound for a void one).
    pub(crate) fn killed_buffer_local_slots(
        &self,
        buffer: &crate::buffer::Buffer,
    ) -> Vec<(&'static str, Value)> {
        BUFFER_LOCAL_VARIABLES_ORDER
            .iter()
            .filter(|name| {
                SymbolName::find(name)
                    .and_then(|symbol| native_per_buffer_slot(&symbol))
                    .is_some_and(|slot| slot.always_local)
            })
            .filter_map(|name| {
                let value = match *name {
                    "major-mode" => Value::symbol("fundamental-mode"),
                    "mode-name" => self.fundamental_mode_name,
                    "buffer-invisibility-spec" => Value::T,
                    "mark-active" => buffer.killed_locals.as_ref()?[FIXED_SLOTS]?,
                    _ => match FIXED_SLOT_NAMES.iter().position(|fixed| fixed == name) {
                        Some(slot) => buffer.killed_locals.as_ref()?[slot]?,
                        None => {
                            buffer_field_of(buffer, buffer_field_slot(&SymbolName::find(name)?)?)
                        }
                    },
                };
                Some((*name, value))
            })
            .collect()
    }

    /// A per-buffer slot's symbol (data.c's BUFFER_OBJFWD forwarding).
    pub(crate) fn is_per_buffer_symbol(&self, symbol: &SymbolName) -> bool {
        self.globals.has_flag(symbol, PER_BUFFER)
    }

    /// A buffer.c DEFVAR_PER_BUFFER slot (BUFFER_OBJFWD), as opposed to a
    /// variable C or Lisp made buffer-local when set (SYMBOL_LOCALIZED),
    /// which Emaxx may also keep per buffer.
    pub(crate) fn is_buffer_objfwd_symbol(&self, symbol: &SymbolName) -> bool {
        symbol.cell().has_c_slot()
            && self.globals.has_flag(symbol, PER_BUFFER)
            && super::native_per_buffer_slot(symbol).is_some()
    }

    /// data.c's SYMBOL_LOCALIZED redirect: SYMBOL has been made
    /// buffer-local, in some buffer or when set.
    pub(crate) fn is_localized_symbol(&self, symbol: &SymbolName) -> bool {
        self.globals.has_flag(symbol, LOCALIZED)
    }

    /// The redirect of SYMBOL, a variable that is no alias: how its value
    /// is held, which decides the record specbind makes and which of
    /// set_internal and set_default_internal tell its watchers of a store.
    pub(crate) fn symbol_redirect(&self, symbol: &SymbolName) -> super::Redirect {
        use super::Redirect;
        let cell = symbol.cell();
        if !cell.has_c_slot() {
            return if self.globals.has_flag(symbol, LOCALIZED) {
                Redirect::Localized
            } else {
                Redirect::Plain
            };
        }
        // A buffer's slot stays SYMBOL_FORWARDED when made local
        // (Fmake_local_variable sets its flag alone); Emaxx flags it
        // LOCALIZED once a buffer holds a value of its own.
        if self.globals.has_flag(symbol, PER_BUFFER | ALWAYS_LOCAL)
            || self.has_native_text_conversion_style(symbol)
        {
            Redirect::BufferSlot
        } else if self.globals.has_flag(symbol, LOCALIZED) {
            Redirect::Localized
        } else if cell.is_kboard_forwarded() {
            Redirect::KeyboardSlot
        } else {
            Redirect::Forwarded
        }
    }

    /// data.c:Flocal_variable_if_set_p of SYMBOL, no alias, in BUFFER_ID:
    /// a buffer's slot always is, a localized variable when it is local
    /// if set or has a binding there, any other never.
    pub(crate) fn local_variable_if_set_p(&self, symbol: &SymbolName, buffer_id: u64) -> bool {
        use super::Redirect;
        match self.symbol_redirect(symbol) {
            Redirect::Plain | Redirect::KeyboardSlot | Redirect::Forwarded => false,
            Redirect::BufferSlot => true,
            Redirect::Localized => {
                self.globals.has_flag(symbol, LOCAL_IF_SET)
                    || self.has_buffer_local_binding_symbol(buffer_id, symbol)
            }
        }
    }

    /// eval.c:let_shadows_buffer_binding_p: a SPECPDL_LET_DEFAULT
    /// record of SYMBOL itself (`symbol == let_bound_symbol') made in the
    /// current buffer (not LET_LOCAL).
    pub(crate) fn let_shadows_buffer_binding(&self, symbol: &SymbolName) -> bool {
        let current = self.current_buffer_id();
        self.let_records().any(|restore| {
            restore.name == *symbol
                && restore.let_default()
                && matches!(restore.scope(), SpecialBindingScope::Global)
                && restore.where_buffer_id() == current
        })
    }

    pub fn mark_special_variable(&mut self, name: &str) {
        self.mark_special_variable_symbol(&SymbolName::intern_str(name));
    }

    /// The symbol's `declared_special' bit, set.
    pub(crate) fn mark_special_variable_symbol(&mut self, symbol: &SymbolName) {
        self.globals.set_flag(symbol, SPECIAL);
    }

    /// eval.c:Finternal_make_var_non_special: clear `declared_special'.
    pub fn unmark_special_variable(&mut self, name: &str) {
        self.globals.clear_flag_by_name(name, SPECIAL);
    }

    /// eval.c:Finternal_make_var_non_special: `XSYMBOL
    /// (symbol)->u.s.declared_special = false' of the symbol in hand.
    pub(crate) fn unmark_special_variable_symbol(&mut self, symbol: &SymbolName) {
        self.globals.clear_flag(symbol, SPECIAL);
    }

    /// Fdefvar without a value under lexical binding:
    /// `Vinternal_interpreter_environment = Fcons (sym, ...)' -- SYM as
    /// the caller gave it (a symbol with position kept) stored into the
    /// current environment, no specpdl entry, so the declaration lasts to
    /// the end of the enclosing scope (the file, at top level).  `let's of
    /// the name in that scope bind dynamically (Flet's Fmemq) without the
    /// global special flag.
    pub(crate) fn push_local_special_declaration(&mut self, given: Value, env: &mut Env) {
        let declared = Value::cons(given, crate::lisp::types::current_environment_value(env));
        match env.cells().last() {
            Some(frame) => frame.set(EnvFrame::from_alist(declared)),
            None => env.push(EnvFrame::from_alist(declared)),
        }
    }

    /// Flet's `!NILP (Fmemq (var, Vinternal_interpreter_environment))':
    /// whether NAME is declared locally special in the current
    /// environment. The Lisp environment itself is authoritative, including
    /// bare symbols installed or mutated after a closure was constructed.
    pub(crate) fn local_special_active(
        &self,
        symbol: &SymbolName,
        env: &Env,
    ) -> Result<bool, LispError> {
        match crate::lisp::types::current_environment(env) {
            Some(environment) => crate::lisp::types::environment_declares_special_with(
                environment,
                symbol,
                self.symbols_with_positions_enabled(),
            ),
            None => Ok(false),
        }
    }

    /// Whether GNU's hidden `internal-interpreter-environment' is non-nil.
    /// Explicit evaluator entry points carry the dialect in the override;
    /// direct internal evaluation uses a nonempty typed environment as its
    /// lexical marker.
    pub(crate) fn interpreter_environment_is_lexical(&self, env: &Env) -> bool {
        self.lambda_capture_override()
            .unwrap_or_else(|| crate::lisp::types::environment_is_lexical(env))
    }

    /// eval.c:Fspecial_variable_p reads this object's declared_special bit.
    pub(crate) fn is_special_variable_symbol(&self, symbol: &SymbolName) -> bool {
        self.globals.has_flag(symbol, SPECIAL)
    }

    /// Whether a binding form must use GNU's dynamic value-cell semantics.
    /// `(eval FORM)' supplies a nil lexical environment, so bindings made
    /// directly by FORM are dynamic even for undeclared symbols.  Existing
    /// lexical functions called by FORM mask this override at their boundary.
    pub(crate) fn binding_is_dynamic_symbol(
        &self,
        symbol: &SymbolName,
        env: &Env,
    ) -> Result<bool, LispError> {
        // Flet: `!NILP (lexenv) && SYMBOLP (var) && !declared_special &&
        // NILP (Fmemq (var, Vinternal_interpreter_environment))', the
        // Fmemq (and its errors) only once the others have not decided.
        if self.lambda_capture_override() == Some(false) || self.is_special_variable_symbol(symbol)
        {
            return Ok(true);
        }
        self.local_special_active(symbol, env)
    }

    /// Only the object registered by a C initializer owns its dedicated slot.
    /// Ordinary queries do not classify names or maintain a negative cache.
    pub(crate) fn has_c_slot_symbol(&self, symbol: &SymbolName) -> bool {
        symbol.cell().has_c_slot()
    }

    /// fns.c:Fget's plist_get on the symbol's own plist: SYMBOL addresses
    /// its plist directly and PROPERTY is compared as a symbol.
    pub fn get_symbol_property_of(
        &self,
        symbol: &SymbolName,
        property: &SymbolName,
    ) -> Option<Value> {
        let plist = self.globals.plist(symbol);
        // An empty plist answers before PROPERTY's word is made.
        if !plist.is_cons() {
            return None;
        }
        self.plist_get(plist, Value::Symbol(*property))
    }

    /// fns.c:plist_get: the value after the first key of PLIST that is
    /// EQ to PROP, a symbol's word (nil and t among them), as Fget calls it
    /// with the word it was given.
    #[inline(always)]
    pub(crate) fn plist_get(&self, plist: Value, prop: Value) -> Option<Value> {
        // fns.c:plist_get: the walk reads each cell in place -- no Lisp
        // object is copied per pair (a clone of every car and cdr made the
        // walk three refcount round trips a pair) -- with
        // FOR_EACH_TAIL_SAFE's Brent cycle check on the cell identities.
        let mut cell = match plist.kind() {
            Kind::Cons(cell) => cell,
            _ => return None,
        };
        let mut tortoise = crate::lisp::types::ConsCell::identity(&cell);
        let (mut power, mut steps) = (2usize, 0usize);
        // EQ (XCAR (tail), prop): the words, or, while
        // `symbols-with-pos-enabled' is set, a key that is a symbol with
        // position standing for its symbol.
        let with_pos = self.symbols_with_positions_enabled();
        let prop = prop.word();
        loop {
            let key = cell.car.get();
            let matches = key.word() == prop
                || (with_pos
                    && matches!(key.kind(), Kind::SymbolWithPos(positioned) if positioned.symbol().word() == prop));
            let next = {
                let rest = cell.cdr.get();
                let Kind::Cons(value_cell) = (rest).kind() else {
                    return None;
                };
                if matches {
                    return Some(value_cell.car.get());
                }
                let after = value_cell.cdr.get();
                match (after).kind() {
                    Kind::Cons(next) => next,
                    _ => return None,
                }
            };
            cell = next;
            steps += 1;
            let identity = crate::lisp::types::ConsCell::identity(&cell);
            if identity == tortoise {
                return None;
            }
            if steps == power {
                tortoise = identity;
                power <<= 1;
                steps = 0;
            }
        }
    }

    /// The tests' Fget by the names of the symbol and the property;
    /// the editor's C-side readers name a property by its key.
    #[cfg(test)]
    pub fn get_symbol_property(&self, name: &str, property: &str) -> Option<Value> {
        // The symbols NAME and PROPERTY name, as C's intern of a string
        // finds them: no symbol has a property whose name is no symbol's.
        let property = SymbolName::find(property)?;
        self.symbol_plist_find(
            name,
            |key| matches!(key.kind(), Kind::Symbol(key) if key == property),
        )
    }

    /// fns.c:Fget of SYMBOL, a symbol object (nil and t among them), with
    /// PROPERTY compared as plist_get compares it; None for a non-symbol.
    pub(crate) fn get_property_of_symbol_value(
        &self,
        symbol: Value,
        property: impl crate::lisp::types::PropertyKey,
    ) -> Option<Value> {
        let symbol = match symbol.kind() {
            Kind::Symbol(symbol) => symbol,
            Kind::Nil => crate::lisp::types::SymbolName::nil(),
            Kind::T => crate::lisp::types::SymbolName::t(),
            _ => return None,
        };
        self.plist_find(self.globals.plist(&symbol), |key| property.is(key))
    }

    #[cfg(test)]
    fn symbol_plist_find(&self, name: &str, matches: impl Fn(Value) -> bool) -> Option<Value> {
        self.plist_find(self.globals.plist_by_name(name), matches)
    }

    fn plist_find(&self, plist: Value, matches: impl Fn(Value) -> bool) -> Option<Value> {
        let mut tail = plist;
        // fns.c:plist_get walks with FOR_EACH_TAIL_SAFE: Brent's cycle
        // detection (a tortoise moved at powers of two), no allocation.
        let mut tortoise = Brent::new(&tail);
        while let Kind::Cons(cell) = tail.kind() {
            let rest = cell.cdr.get();
            let (value_cell, next_cell) = rest.cons_cells()?;
            if matches(cell.car.get()) {
                return Some(value_cell.get());
            }
            tail = next_cell.get();
            if tortoise.cycle(&tail) {
                return None;
            }
        }
        None
    }

    pub fn put_symbol_property(&mut self, name: &str, property: &str, value: Value) {
        self.put_symbol_property_on(
            &SymbolName::intern_str(name),
            SymbolName::intern_str(property),
            value,
        );
    }

    /// Fput (SYMBOL, PROPERTY, VALUE) on the symbol itself: plist_put
    /// compares the names with PROPERTY by EQ.
    pub(crate) fn put_symbol_property_on(
        &mut self,
        symbol: &SymbolName,
        property: SymbolName,
        value: Value,
    ) {
        let symbol = *symbol;
        let plist = self.globals.plist(&symbol);
        let mut tail = plist;
        let mut tortoise = Brent::new(&tail);
        while let Kind::Cons(cell) = tail.kind() {
            let rest = cell.cdr.get();
            let Some((value_cell, next_cell)) = rest.cons_cells() else {
                return;
            };
            if matches!(cell.car.get().kind(), Kind::Symbol(key) if key == property) {
                value_cell.set(value);
                return;
            }
            let next = next_cell.get();
            if next.is_nil() {
                next_cell.set(Value::list([Value::Symbol(property), value]));
                return;
            }
            tail = next;
            if tortoise.cycle(&tail) {
                return;
            }
        }
        if plist.is_nil() {
            self.globals
                .set_plist(&symbol, Value::list([Value::Symbol(property), value]));
        }
    }

    pub fn intern_symbol_name(&mut self, name: &str) {
        SymbolName::intern_str(name);
    }

    /// Funintern from the initial obarray of the symbol the Lisp string
    /// NAME names there, when it is ONLY (any, for None).
    pub(crate) fn unintern_standard_symbol(
        &mut self,
        name: Value,
        only: Option<SymbolName>,
    ) -> bool {
        self.globals.unintern_name(name, only).is_some()
    }

    #[cfg(test)]
    pub fn symbol_plist(&self, name: &str) -> Value {
        self.globals.plist_by_name(name)
    }

    pub(crate) fn symbol_plist_symbol(&self, symbol: &SymbolName) -> Value {
        self.globals.plist(symbol)
    }

    pub(crate) fn set_symbol_plist_symbol(
        &mut self,
        symbol: &SymbolName,
        plist: Value,
    ) -> Result<Value, LispError> {
        self.globals.set_plist(symbol, plist);
        Ok(plist)
    }

    /// The `watchers' property in which data.c keeps a variable's watch
    /// functions, newest first.
    fn watchers_property(&self, symbol: &SymbolName) -> Value {
        symbol_key!("watchers")
            .with(|property| self.get_symbol_property_of(symbol, property))
            .unwrap_or(Value::Nil)
    }

    /// data.c:Fget_variable_watchers: the variable's watchers while its
    /// stores are trapped (not while they are being notified).
    pub(crate) fn variable_watchers(&self, symbol: &SymbolName) -> Result<Value, LispError> {
        let symbol = self.resolve_variable_symbol(symbol)?;
        Ok(if symbol.cell().is_trapped_write() {
            self.watchers_property(&symbol)
        } else {
            Value::Nil
        })
    }

    /// data.c:Fadd_variable_watcher: the variable's stores are trapped, and
    /// WATCHER goes in front of its watchers unless one is `equal' to it.
    pub(crate) fn add_variable_watcher(
        &mut self,
        symbol: &SymbolName,
        watcher: Value,
    ) -> Result<(), LispError> {
        let symbol = self.resolve_variable_symbol(symbol)?;
        set_symbol_trapped_write(&symbol)?;
        symbol.cell().set_trapped_write(true);
        self.globals.set_plain_store(&symbol, false);
        let watchers = self.watchers_property(&symbol);
        let member =
            crate::lisp::primitives::call(self, "member", &[watcher, watchers], &mut Env::new())?;
        if member.is_nil() {
            self.put_symbol_property_on(
                &symbol,
                symbol_key!("watchers").symbol(),
                Value::cons(watcher, watchers),
            );
        }
        Ok(())
    }

    /// data.c:Fremove_variable_watcher: WATCHER is deleted from the
    /// variable's watchers, and with the last of them its stores are no
    /// longer trapped.
    pub(crate) fn remove_variable_watcher(
        &mut self,
        symbol: &SymbolName,
        watcher: &Value,
    ) -> Result<(), LispError> {
        let symbol = self.resolve_variable_symbol(symbol)?;
        let watchers = self.watchers_property(&symbol);
        let watchers =
            crate::lisp::primitives::call(self, "delete", &[*watcher, watchers], &mut Env::new())?;
        if watchers.is_nil() {
            set_symbol_trapped_write(&symbol)?;
            symbol.cell().set_trapped_write(false);
        }
        self.put_symbol_property_on(&symbol, symbol_key!("watchers").symbol(), watchers);
        Ok(())
    }

    /// data.c:notify_variable_watchers of the variable that is SYMBOL
    /// itself (no alias), nothing to do unless its stores are trapped:
    /// BUFFER_ID is the WHERE its caller passes, and none, but for a
    /// `set_default' or a `makunbound', is the current buffer when SYMBOL
    /// is local there if set; a `set_default' is told as `set'.
    pub(crate) fn notify_variable_watchers_symbol(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        action: &str,
        buffer_id: Option<u64>,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if !symbol.cell().is_trapped_write() {
            return Ok(());
        }
        let buffer_id = match buffer_id {
            None if action != "set_default"
                && action != "makunbound"
                && self.local_variable_if_set_p(symbol, self.current_buffer_id()) =>
            {
                Some(self.current_buffer_id())
            }
            buffer_id => buffer_id,
        };
        let action = if action == "set_default" {
            "set"
        } else {
            action
        };
        // Avoid recursion: a watcher's own stores to the variable notify
        // no one.  restore_symbol_trapped_write traps it again however the
        // watchers return, and a store made meanwhile learned no plain path
        // around them.
        symbol.cell().set_trapped_write(false);
        let result = self.call_variable_watchers(symbol, value, action, buffer_id, env);
        symbol.cell().set_trapped_write(true);
        self.globals.set_plain_store(symbol, false);
        result
    }

    fn call_variable_watchers(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        action: &str,
        buffer_id: Option<u64>,
        env: &mut Env,
    ) -> Result<(), LispError> {
        let buffer = buffer_id
            .and_then(|id| self.buffer_identity_value(id))
            .unwrap_or(Value::Nil);
        let operation = watcher_operation(action);
        let mut watchers = self.watchers_property(symbol);
        while let Some((watcher, rest)) = watchers.cons_values() {
            self.with_lisp_stack_roots(&(rest, (value, buffer)), |interp| {
                interp.call_function_value(
                    watcher,
                    None,
                    &[Value::Symbol(*symbol), value, operation, buffer],
                    env,
                )
            })?;
            watchers = rest;
        }
        Ok(())
    }

    /// data.c:set_internal's notifications of Fset's store of VALUE into
    /// SYMBOL (no alias), before any is made: `set', then, for a buffer's
    /// slot that is not always local and not local in the current buffer
    /// under a let made for it there, set_default_internal's.
    pub(crate) fn notify_assignment_symbol(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if !symbol.cell().is_trapped_write() {
            return Ok(());
        }
        self.notify_variable_watchers_symbol(symbol, value, "set", None, env)?;
        if self.symbol_redirect(symbol) == super::Redirect::BufferSlot
            && !self.globals.has_flag(symbol, ALWAYS_LOCAL)
            && !self.has_buffer_local_binding_symbol(self.current_buffer_id(), symbol)
            && self.let_shadows_buffer_binding(symbol)
        {
            self.notify_variable_watchers_symbol(symbol, value, "set_default", None, env)?;
        }
        Ok(())
    }

    pub fn resolve_variable_name(&self, name: &str) -> Result<String, LispError> {
        // The symbol interned under NAME, its alias chain followed by
        // symbol (`resolve_variable_symbol'); no symbol of that name is
        // no alias.
        let Some(symbol) = SymbolName::find(name) else {
            return Ok(name.to_string());
        };
        if symbol.cell().alias().is_none() {
            return Ok(name.to_string());
        }
        Ok(self.resolve_variable_symbol(&symbol)?.name_text())
    }

    /// `resolve_variable_name' for a symbol in hand: the alias chain is
    /// followed by the symbols' ids, no name hashed and no text copied.
    /// An assignment used to resolve its variable's name to its id seven
    /// times over, hashing the text each time, and copy the name three
    /// times; the symbol-keyed path below reads every cell by id.
    pub(crate) fn resolve_variable_symbol(
        &self,
        symbol: &SymbolName,
    ) -> Result<SymbolName, LispError> {
        let Some(first) = self.globals.alias(symbol) else {
            return Ok(*symbol);
        };
        let mut seen = vec![*symbol, first];
        let mut current = first;
        while let Some(target) = self.globals.alias(&current) {
            if seen.contains(&target) {
                return Err(LispError::SignalValue(Value::list([
                    Value::Symbol("cyclic-variable-indirection".into()),
                    Value::Symbol(*symbol),
                ])));
            }
            seen.push(target);
            current = target;
        }
        Ok(current)
    }

    /// eval.c:Fdefvaralias's non-circularity loop: walk BASE's redirect
    /// chain, and signal with BASE if it reaches ALIAS.
    pub(crate) fn check_variable_alias_cycle_symbol(
        &self,
        alias: &SymbolName,
        base: &SymbolName,
    ) -> Result<(), LispError> {
        let mut current = *base;
        loop {
            if current == *alias {
                return Err(LispError::SignalValue(Value::list([
                    Value::Symbol("cyclic-variable-indirection".into()),
                    Value::Symbol(*base),
                ])));
            }
            match self.globals.alias(&current) {
                Some(next) => current = next,
                None => return Ok(()),
            }
        }
    }

    /// `SET_SYMBOL_ALIAS (sym, XSYMBOL (base_variable))': the redirect
    /// names BASE itself, not the end of BASE's chain, so re-pointing BASE
    /// later re-points every alias of it (data.c:indirect_variable walks
    /// the chain on each read).
    pub(crate) fn set_variable_alias_symbol(
        &mut self,
        alias: &SymbolName,
        target: &SymbolName,
    ) -> Result<(), LispError> {
        self.check_variable_alias_cycle_symbol(alias, target)?;
        self.globals.set_alias(alias, *target);
        // eval.c:Fdefvaralias copies trapped_write from BASE itself, not
        // from the end of its chain. Later re-aliasing BASE does not rewrite
        // the headers of aliases that already refer to it.
        alias.cell().set_constant(target.cell().is_constant());
        Ok(())
    }

    /// `SYMBOL_CONSTANT_P': `trapped_write == SYMBOL_NOWRITE'.  nil, t and
    /// keywords are made constant at intern; every other C-made constant is
    /// a `make_symbol_constant' call in the pinned sources (data.c's fixnum
    /// bounds, buffer.c's `enable-multibyte-characters', font.c's three
    /// tables).
    pub(crate) fn is_constant_symbol(&self, symbol: &SymbolName) -> bool {
        symbol.cell().is_constant()
    }

    /// `SYMBOL_FORWARDED': a DEFVAR_* the pinned oracle build carries, and
    /// that `makunbound' has not detached from its C slot.
    /// lread.c:defvar_lisp/defvar_bool/defvar_int at interpreter
    /// construction: every name the contracted oracle build forwards gets
    /// its redirect kind in the symbol cell, so stores coerce or check as
    /// data.c:store_symval_forwarding does for that kind.
    pub(crate) fn mark_forwarded_variables(&mut self) {
        for name in crate::lisp::primitives::gnu_c_forwarded_variables() {
            let symbol = SymbolName::intern_str(name);
            symbol.cell().set_c_slot(true);
            let mut flags = FORWARDED | SPECIAL;
            if crate::lisp::primitives::generated_gnu_c_bool_variables::is_gnu_c_bool_variable(name)
            {
                flags |= FWD_BOOL;
            }
            if crate::lisp::primitives::generated_gnu_c_int_variables::is_gnu_c_int_variable(name) {
                flags |= FWD_INT;
            }
            self.globals.set_flag(&symbol, flags);
        }
        // alloc.c's DEFVAR_INT counters: reads, stores and bindings of these
        // symbols act on the allocator's own words.
        for (name, counter) in &crate::lisp::alloc::counters::FORWARDED_COUNTERS {
            SymbolName::intern_str(name)
                .cell()
                .forward_to(crate::lisp::alloc::LispFwd::Counter(counter));
        }
        // The C variables the evaluator reads and the KBOARD's: each
        // symbol's value is its variable's from here on.
        self.connect_forwarded_eval_cells();
        self.connect_kboard_variables();
    }

    /// data.c:set_internal storing Qunbound into a forwarded symbol:
    /// `sym->u.s.redirect = SYMBOL_PLAINVAL' -- later stores cannot
    /// reconnect it to the C variable.
    pub(crate) fn detach_forwarded_variable_symbol(
        &mut self,
        symbol: &SymbolName,
        slot_value: Value,
    ) {
        symbol.cell().set_c_slot(false);
        if self.has_native_text_conversion_style(symbol) {
            // The symbol becomes plain; the buffer's actual C field and its
            // local flag continue to exist independently of that redirect.
            self.globals
                .clear_flag(symbol, LOCALIZED | LOCAL_IF_SET | PER_BUFFER);
        }
        self.globals
            .clear_flag(symbol, FORWARDED | FWD_BOOL | FWD_INT);
        self.detached_forwarded_variables
            .insert(*symbol, slot_value);
    }

    /// A forwarded name the oracle build already reports `SYMBOL_LOCALIZED'
    /// at `-Q --batch' (buffer.c/keyboard.c localize it at initialization).
    pub(crate) fn is_localized_at_startup_in_gnu(&self, name: &str) -> bool {
        crate::lisp::primitives::gnu_c_localized_forwarded_variables()
            .binary_search(&name)
            .is_ok()
    }

    /// Whether a `SPECPDL_LET*' record for NAME is on the binding stack.
    pub(crate) fn is_let_bound_special(&self, name: &SymbolName) -> bool {
        self.let_records().any(|restore| restore.name == *name)
    }

    #[cfg(test)]
    pub fn remove_variable_alias(&mut self, name: &str) -> bool {
        self.globals.clear_alias_by_name(name)
    }

    pub(super) fn global_value(&self, name: &str) -> Option<Value> {
        self.global_binding_value(name)
    }

    /// `default_value' of the cached key's symbol.
    pub(crate) fn default_value_key(
        &self,
        key: impl crate::lisp::types::symbols::Key,
    ) -> Option<Value> {
        key.with(|symbol| self.default_value_symbol(symbol).ok().flatten())
    }

    pub fn default_value(&self, name: &str) -> Option<Value> {
        self.default_value_symbol(&SymbolName::intern_str(name))
            .ok()
            .flatten()
    }

    pub(crate) fn default_value_symbol(
        &self,
        symbol: &SymbolName,
    ) -> Result<Option<Value>, LispError> {
        let resolved = self.resolve_variable_symbol(symbol)?;
        Ok(self
            .global_binding_value_symbol(&resolved)
            .or_else(|| {
                // buffer_defaults' slot is reached through the symbol
                // buffer.c's DEFVAR_PER_BUFFER forwarded, never through
                // another of its name.
                resolved
                    .cell()
                    .is_native_buffer_slot()
                    .then(|| resolved.with_name_str(buffer_defaults_value))
                    .flatten()
            })
            .or_else(|| self.builtin_symbol_value(&resolved)))
    }

    #[cfg(test)]
    pub fn remove_global_binding(&mut self, name: &str) {
        self.globals.remove(&SymbolName::intern_str(name));
    }

    /// `remove_global_binding' for a symbol in hand: a KBOARD variable's
    /// symbol is void on every terminal after it.
    pub(crate) fn remove_global_binding_symbol(&mut self, symbol: &SymbolName) {
        self.globals.remove(symbol);
    }

    /// data.c:store_symval_forwarding's conversion of VALUE for SYMBOL's
    /// slot kind, for the forwarded slots the evaluator holds.
    fn normalize_forwarded_eval_cell(&self, symbol: &SymbolName, value: Value) -> Value {
        // lread.c:defvar_bool exposes only t or nil from the forwarded
        // C bool even when Lisp stores an arbitrary non-nil object.
        if (symbol.is(symbol_key!("debug-on-next-call"))
            || symbol.is(symbol_key!("symbols-with-pos-enabled")))
            && !self.forwarded_variable_detached(symbol)
        {
            return if value.is_nil() { Value::Nil } else { Value::T };
        }
        // data.c:store_symval_forwarding stores an intmax_t and
        // do_symval_forwarding recreates the corresponding Lisp integer.
        if symbol.is(cached_symbol!("max-lisp-eval-depth"))
            && !self.forwarded_variable_detached(symbol)
        {
            return value
                .as_integer()
                .map(crate::lisp::primitives::normalize_integer_value)
                .unwrap_or(value);
        }
        value
    }

    /// The forward of the INDEXth variable of `FORWARDED_EVAL_DEFSYMS'
    /// and `FORWARDED_EVAL_SLOTS': lisp.h's Lisp_Objfwd, Lisp_Intfwd or
    /// Lisp_Boolfwd of its C variable.
    fn forwarded_eval_cell_fwd(&self, index: usize) -> crate::lisp::alloc::LispFwd {
        use crate::lisp::alloc::LispFwd;
        use std::ptr::NonNull;
        let c = &self.c_variables;
        // In FORWARDED_EVAL_DEFSYMS' order, then FORWARDED_EVAL_SLOTS'.
        match index {
            0 => LispFwd::Obj(NonNull::from(&c.inhibit_quit)),
            1 => LispFwd::Obj(NonNull::from(&c.overriding_plist_environment)),
            2 => LispFwd::Bool(NonNull::from(&c.debug_on_next_call)),
            3 => LispFwd::Bool(NonNull::from(self.globals.symbols_with_pos_enabled())),
            4 => LispFwd::Obj(NonNull::from(&c.case_fold_search)),
            5 => LispFwd::Obj(NonNull::from(&c.inhibit_changing_match_data)),
            6 => LispFwd::Obj(NonNull::from(&c.quit_flag)),
            7 => LispFwd::Obj(NonNull::from(&c.throw_on_input)),
            8 => LispFwd::Obj(NonNull::from(&c.load_path)),
            9 => LispFwd::Int(NonNull::from(&c.max_lisp_eval_depth)),
            10 => LispFwd::Bool(NonNull::from(&c.undo_inhibit_record_point)),
            11 => LispFwd::StaticBool(crate::lisp::primitives::attempt_orderly_shutdown_variable()),
            12 => LispFwd::Bool(NonNull::from(&c.parse_sexp_lookup_properties)),
            _ => unreachable!("the two lists have thirteen entries"),
        }
    }

    /// lread.c's defvar_lisp, defvar_int and defvar_bool of the variables
    /// of `forwarded_eval_symbols': each symbol forwards to its C variable,
    /// which takes the value the symbol holds.  A symbol made local in a
    /// buffer keeps its default in its cell (data.c's make_blv), and one
    /// `makunbound' detached stays plain; the C variables of those hold
    /// the binding the current buffer sees (`refresh_forwarded_eval_cells').
    pub(crate) fn connect_forwarded_eval_cells(&mut self) {
        for (index, symbol) in forwarded_eval_symbols().enumerate() {
            let cell = symbol.cell();
            if cell.forward().is_some()
                || cell.alias().is_some()
                || !cell.has_c_slot()
                || self.globals.has_flag(&symbol, LOCALIZED)
                || self.forwarded_variable_detached(&symbol)
            {
                continue;
            }
            if let Some(value) = cell.value() {
                self.update_forwarded_eval_cell(&symbol, &value);
            }
            cell.forward_to(self.forwarded_eval_cell_fwd(index));
        }
    }

    /// The store into the C variable of SYMBOL's binding loaded for the
    /// current buffer, as data.c:store_symval_forwarding makes it, with
    /// the store's own effect: Ffuncall's depth gate for quit-flag,
    /// max-lisp-eval-depth and debug-on-next-call, the buffers' copies of
    /// undo-inhibit-record-point.  A symbol forwarded to its C variable has
    /// stored it already; a localized one keeps the binding in its cell or
    /// the buffer's too (`SymbolCell::localize_forward').  The variables of
    /// `forwarded_eval_symbols'.
    pub(super) fn update_forwarded_eval_cell(&mut self, symbol: &SymbolName, value: &Value) {
        // data.c:set_internal turns a voided forwarded symbol into a plain
        // symbol. Later stores cannot reconnect it to the C variable.
        if self.forwarded_variable_detached(symbol) {
            return;
        }
        let Some(index) = forwarded_eval_symbols().position(|key| key == *symbol) else {
            return;
        };
        let truth = value.is_truthy();
        let c = &self.c_variables;
        // In FORWARDED_EVAL_DEFSYMS' order, then FORWARDED_EVAL_SLOTS'.
        match index {
            0 => c.inhibit_quit.set(*value),
            1 => c.overriding_plist_environment.set(*value),
            2 => c.debug_on_next_call.set(truth),
            3 => self.globals.symbols_with_pos_enabled().set(truth),
            4 => c.case_fold_search.set(*value),
            5 => c.inhibit_changing_match_data.set(*value),
            6 => c.quit_flag.set(*value),
            7 => c.throw_on_input.set(*value),
            8 => c.load_path.set(*value),
            9 => {
                if let Ok(depth) = value.as_integer() {
                    c.max_lisp_eval_depth.set(depth);
                }
            }
            10 => self.set_undo_inhibit_record_point(truth),
            11 => crate::lisp::primitives::attempt_orderly_shutdown_variable()
                .store(truth, Ordering::Relaxed),
            12 => c.parse_sexp_lookup_properties.set(truth),
            _ => unreachable!("the two lists have thirteen entries"),
        }
        // debug-on-next-call, quit-flag and max-lisp-eval-depth.
        if matches!(index, 2 | 6 | 9) {
            self.refresh_call_depth_gate();
        }
    }

    pub(crate) fn forwarded_eval_cell_value(&self, name: &str) -> Option<Value> {
        let truth = |flag: bool| if flag { Value::T } else { Value::Nil };
        let c = &self.c_variables;
        match name {
            "quit-flag" => Some(c.quit_flag.get()),
            "inhibit-quit" => Some(c.inhibit_quit.get()),
            "throw-on-input" => Some(c.throw_on_input.get()),
            "overriding-plist-environment" => Some(c.overriding_plist_environment.get()),
            "load-path" => Some(c.load_path.get()),
            "max-lisp-eval-depth" => Some(crate::lisp::primitives::normalize_integer_value(
                self.max_lisp_eval_depth_value(),
            )),
            "debug-on-next-call" => Some(truth(c.debug_on_next_call.get())),
            "symbols-with-pos-enabled" => Some(truth(self.symbols_with_positions_enabled())),
            "undo-inhibit-record-point" => Some(truth(c.undo_inhibit_record_point.get())),
            "attempt-orderly-shutdown-on-fatal-signal" => {
                Some(truth(crate::lisp::primitives::attempt_orderly_shutdown()))
            }
            "case-fold-search" => Some(c.case_fold_search.get()),
            "parse-sexp-lookup-properties" => Some(truth(c.parse_sexp_lookup_properties.get())),
            "inhibit-changing-match-data" => Some(c.inhibit_changing_match_data.get()),
            _ => None,
        }
    }

    pub(super) fn refresh_forwarded_eval_cells(&mut self) {
        for key in FORWARDED_EVAL_DEFSYMS {
            self.refresh_forwarded_eval_cell(key.symbol());
        }
        for key in FORWARDED_EVAL_SLOTS {
            self.refresh_forwarded_eval_cell(key.symbol());
        }
    }

    /// `refresh_forwarded_eval_cells' for one of the thirteen.
    #[inline(always)]
    fn refresh_forwarded_eval_cell(&mut self, symbol: SymbolName) {
        if let Some(value) = self
            .buffer_local_value_symbol(self.current_buffer_id(), &symbol)
            .or_else(|| self.global_binding_value_symbol(&symbol))
        {
            self.update_forwarded_eval_cell(&symbol, &value);
        }
    }

    /// Whether BUFFER_ID has a local binding of a variable whose evaluator
    /// cell holds the current buffer's value.
    pub(super) fn has_forwarded_eval_local(&self, buffer_id: u64) -> bool {
        self.buffer_locals
            .get(&buffer_id)
            .is_some_and(super::local_cells::LocalCells::has_forwarded_eval_binding)
    }

    /// set_buffer_internal_2's walk of the new buffer's local_var_alist,
    /// then of the one PREVIOUS has, for the bindings of variables whose
    /// binding forwards into C: each such variable's C variable loads the
    /// binding the current buffer now sees (swap_in_symval_forwarding),
    /// its own or the default.  A variable bound in neither buffer holds
    /// the same binding before and after.
    #[inline]
    pub(super) fn refresh_forwarded_eval_cells_after_switch(&mut self, previous: u64) {
        let current = self.current_buffer_id();
        if self.has_forwarded_eval_local(previous) || self.has_forwarded_eval_local(current) {
            self.load_forwarded_bindings(previous, current);
        }
    }

    /// `refresh_forwarded_eval_cells_after_switch''s walk.
    #[inline(never)]
    fn load_forwarded_bindings(&mut self, previous: u64, current: u64) {
        for key in FORWARDED_EVAL_DEFSYMS {
            self.load_forwarded_binding(previous, current, key.symbol());
        }
        for key in FORWARDED_EVAL_SLOTS {
            self.load_forwarded_binding(previous, current, key.symbol());
        }
    }

    /// `load_forwarded_bindings' for one of the thirteen.
    #[inline(always)]
    fn load_forwarded_binding(&mut self, previous: u64, current: u64, symbol: SymbolName) {
        let bound = |locals: Option<&super::LocalCells>, symbol: &SymbolName| {
            locals.is_some_and(|locals| locals.binding_cell(symbol).is_some())
        };
        if !bound(self.buffer_locals.get(&current), &symbol)
            && !bound(self.buffer_locals.get(&previous), &symbol)
        {
            return;
        }
        if let Some(value) = self
            .buffer_local_value_symbol(current, &symbol)
            .or_else(|| self.global_binding_value_symbol(&symbol))
        {
            self.update_forwarded_eval_cell(&symbol, &value);
        }
    }

    /// undo.c's `undo_inhibit_record_point', which record_point reads in
    /// whichever buffer it records: every buffer holds the C variable's
    /// value, the current one again at each switch (a buffer made since
    /// the last store learns it there).
    pub(super) fn set_undo_inhibit_record_point(&mut self, inhibit: bool) {
        self.c_variables.undo_inhibit_record_point.set(inhibit);
        for buffer in std::iter::once(self.buffer)
            .chain(self.inactive_buffers.iter().map(|(_, buffer)| *buffer))
        {
            buffer.borrow_mut().set_undo_inhibit_record_point(inhibit);
        }
    }

    /// undo.c's undo_inhibit_record_point, as record_point reads it.
    pub(crate) fn undo_inhibit_record_point(&self) -> bool {
        self.c_variables.undo_inhibit_record_point.get()
    }

    /// comp.c connects loaded code directly to the same bool that
    /// store_symval_forwarding changes. There is no per-native-call snapshot.
    pub(crate) fn symbols_with_positions_relocation(&self) -> *mut bool {
        self.globals.symbols_with_pos_enabled().as_ptr()
    }

    pub(crate) fn quit_flag_value(&self) -> Value {
        self.c_variables.quit_flag.get()
    }

    pub(crate) fn inhibit_quit_is_truthy(&self) -> bool {
        self.c_variables.inhibit_quit.get().is_truthy()
    }

    pub(crate) fn throw_on_input_value(&self) -> Value {
        self.c_variables.throw_on_input.get()
    }

    /// search.c's Vinhibit_changing_match_data, whichever binding of
    /// `inhibit-changing-match-data' is in place.
    #[inline]
    pub(crate) fn inhibit_changing_match_data(&self) -> Value {
        self.c_variables.inhibit_changing_match_data.get()
    }

    pub(crate) fn overriding_plist_environment_value(&self) -> Value {
        self.c_variables.overriding_plist_environment.get()
    }

    /// fns.c:Fget's `NILP (Voverriding_plist_environment)' read.
    #[inline]
    pub(crate) fn overriding_plist_environment_is_nil(&self) -> bool {
        self.c_variables.overriding_plist_environment.get().is_nil()
    }

    /// `max_lisp_eval_depth = DEPTH' in C: the C variable, whichever
    /// binding of the symbol is in place, and the depth gate.
    pub(crate) fn set_max_lisp_eval_depth_in_place(&mut self, depth: i64) {
        self.c_variables.max_lisp_eval_depth.set(depth);
        self.refresh_call_depth_gate();
    }

    /// eval.c:call_debugger clears the forwarded C flag before invoking the
    /// debugger, so the debugger itself does not immediately re-enter.
    pub(crate) fn clear_debug_on_next_call(&mut self) {
        // The C variable is the Lisp value: the store goes through the
        // symbol's current binding, as process_quit_flag's of quit-flag,
        // unless the symbol was detached from it.
        if !self.debug_on_next_call() {
            return;
        }
        if self.forwarded_variable_detached(&symbol_key!("debug-on-next-call").symbol()) {
            self.c_variables.debug_on_next_call.set(false);
            self.refresh_call_depth_gate();
        } else {
            self.set_symbol_value_cell("debug-on-next-call", Value::Nil);
        }
    }

    pub(crate) fn global_binding_value(&self, name: &str) -> Option<Value> {
        SymbolName::find(name).and_then(|symbol| self.global_binding_value_symbol(&symbol))
    }

    /// The global value of NAME: a KBOARD variable's is its field of
    /// current_kboard, which its symbol forwards to.
    pub(crate) fn global_binding_value_symbol(&self, name: &SymbolName) -> Option<Value> {
        self.globals.value(name)
    }

    /// A C assignment of a DEFVAR_LISP variable (keyboard.c's
    /// `Vdeactivate_mark = Qnil'): the binding loaded for the current
    /// buffer, its own if it has one and the default otherwise; never a new
    /// local, which only Fset's `local_if_set' makes.
    pub(crate) fn set_c_variable(&mut self, name: &str, value: Value) {
        let buffer_id = self.current_buffer_id();
        if self.has_buffer_local_binding(buffer_id, name) {
            self.set_buffer_local_value(buffer_id, name, value);
        } else {
            self.set_global_binding(name, value);
        }
    }

    /// `set_global_binding' of the cached key's symbol, its alias chain
    /// resolved as there.
    pub(crate) fn set_global_binding_key(
        &mut self,
        key: impl crate::lisp::types::symbols::Key,
        value: Value,
    ) {
        let symbol = key.symbol();
        let resolved = self.resolve_variable_symbol(&symbol).unwrap_or(symbol);
        self.set_global_binding_resolved(&resolved, value);
    }

    pub fn set_global_binding(&mut self, name: &str, value: Value) {
        let name = self
            .resolve_variable_name(name)
            .unwrap_or_else(|_| name.to_string());
        let symbol = SymbolName::intern_str(&name);
        self.set_global_binding_resolved(&symbol, value);
    }

    /// `set_global_binding' for a symbol whose alias chain is resolved:
    /// the buffer-local and global cells are read and written by id.
    pub(crate) fn set_global_binding_resolved(&mut self, symbol: &SymbolName, value: Value) {
        if !symbol.cell().has_c_slot() {
            self.globals.insert(symbol, value);
            return;
        }
        // A C variable whose value lives in its cell alone (most of them,
        // such as inhibit-modification-hooks): no name decides more.
        if !symbol.cell().has_store_effect() {
            if !self.globals.replace_bound_value(symbol, value) {
                self.globals.insert(symbol, value);
            }
            return;
        }
        let value = self.normalize_forwarded_eval_cell(symbol, value);
        if self.has_native_text_conversion_style(symbol) {
            // data.c:set_default_internal updates every live buffer whose
            // independent local flag is clear, including earlier C stores.
            for buffer in std::iter::once(self.buffer)
                .chain(self.inactive_buffers.iter().map(|(_, buffer)| *buffer))
            {
                let mut buffer = buffer.borrow_mut();
                if !buffer.text_conversion_style_is_local {
                    buffer.text_conversion_style = value;
                }
            }
        }
        if self
            .buffer_locals
            .get(&self.current_buffer_id())
            .and_then(|locals| locals.binding(symbol))
            .flatten()
            .is_none()
        {
            self.update_forwarded_eval_cell(symbol, &value);
        }
        if !self.globals.replace_bound_value(symbol, value) {
            self.globals.insert(symbol, value);
        }
    }

    pub fn buffer_identity_value(&self, buffer_id: u64) -> Option<Value> {
        self.buffer_value(buffer_id)
    }

    /// eval.c:let_shadows_buffer_binding_p, the one way data.c:set_internal
    /// consults the specpdl: a SPECPDL_LET_DEFAULT of NAME made while the
    /// current buffer was current keeps a local-if-set store in the
    /// default (Some (Global)).  Any other binding, a buffer-local one made
    /// in another buffer included, leaves the store to the current
    /// buffer's own binding or the default.
    /// The restore records carry symbols, so the match is by identity.
    pub(super) fn active_special_assignment_scope(
        &self,
        symbol: &SymbolName,
    ) -> Option<SpecialBindingScope> {
        let current = self.current_buffer_id();
        self.let_records()
            .any(|restore| {
                restore.let_default()
                    && restore.where_buffer_id() == current
                    && restore.name == *symbol
            })
            .then_some(SpecialBindingScope::Global)
    }

    /// Return the active global special binding as seen from the current
    /// buffer.  GNU's ordinary SPECPDL_LET already lives in the symbol's
    /// current value cell, so looking through the restore stack would only
    /// rediscover the global value.  The bridge-specific scan is needed solely
    /// for always-buffer-local slots when the current buffer differs from the
    /// buffer that established a global restore record.
    /// The flag and the records go by the symbol's identity.
    pub(super) fn active_global_special_value_symbol(
        &self,
        symbol: &SymbolName,
    ) -> Option<Option<Value>> {
        if !self.globals.has_flag(symbol, ALWAYS_LOCAL) {
            return None;
        }
        let mut value = self.global_binding_value_symbol(symbol);
        let current_buffer_id = self.current_buffer_id();
        let mut found = false;
        for restore in self.let_records().rev().filter(|restore| {
            !restore.local_binding_killed()
                && restore.name == *symbol
                && matches!(restore.scope(), SpecialBindingScope::Global)
        }) {
            found = true;
            if restore
                .binding_buffer_id()
                .is_some_and(|buffer_id| buffer_id != current_buffer_id)
            {
                value = restore.previous();
            } else {
                break;
            }
        }
        found.then_some(value)
    }

    /// eval.c:default_toplevel_binding of SYMBOL: what the outermost
    /// `let' of the symbol itself saved, None of it for a void variable.
    pub(super) fn active_global_toplevel_value(
        &self,
        symbol: &SymbolName,
    ) -> Option<Option<Value>> {
        self.let_records()
            .find(|restore| {
                !restore.local_binding_killed()
                    && restore.name == *symbol
                    && matches!(restore.scope(), SpecialBindingScope::Global)
            })
            .map(|restore| restore.previous())
    }

    pub fn default_toplevel_value(&self, name: &str) -> Option<Value> {
        self.default_toplevel_value_symbol(&SymbolName::intern_str(name))
            .ok()
            .flatten()
    }

    pub(crate) fn default_toplevel_value_symbol(
        &self,
        symbol: &SymbolName,
    ) -> Result<Option<Value>, LispError> {
        // eval.c:default_toplevel_binding matches the original symbol in
        // the specpdl. Only the fallback default_value follows aliases.
        if let Some(restore) = self.let_records().find(|restore| {
            !restore.local_binding_killed()
                && restore.name == *symbol
                && matches!(restore.scope(), SpecialBindingScope::Global)
        }) {
            return Ok(restore.previous());
        }
        self.default_value_symbol(symbol)
    }

    pub(crate) fn set_active_toplevel_value_symbol(
        &mut self,
        symbol: &SymbolName,
        value: Value,
    ) -> bool {
        let Some(restore) = self.let_records_mut().find(|restore| {
            !restore.local_binding_killed()
                && restore.name == *symbol
                && matches!(restore.scope(), SpecialBindingScope::Global)
        }) else {
            return false;
        };
        restore.set_previous((!matches!(value.kind(), Kind::Unbound)).then_some(value));
        true
    }

    pub fn buffer_local_toplevel_value(&self, buffer_id: u64, name: &str) -> Option<Value> {
        self.buffer_local_toplevel_value_symbol(buffer_id, &SymbolName::intern_str(name))
    }

    /// `buffer_local_toplevel_value' of the symbol in hand: its alias
    /// chain followed and the `let' records searched by the object.
    pub(crate) fn buffer_local_toplevel_value_symbol(
        &self,
        buffer_id: u64,
        symbol: &SymbolName,
    ) -> Option<Value> {
        let resolved = self.resolve_variable_symbol(symbol).unwrap_or(*symbol);
        if let Some(restore) = self.let_records().find(|restore| {
            !restore.local_binding_killed()
                && restore.name == resolved
                && matches!(restore.scope(), SpecialBindingScope::BufferLocal(id) if id == buffer_id)
        }) {
            return restore.previous();
        }
        self.buffer_local_value_symbol(buffer_id, &resolved)
    }

    /// The scope a store to RESOLVED, a symbol whose alias chain is
    /// resolved, lands in.  data.c:set_internal SYMBOL_LOCALIZED: an
    /// existing alist cell (bound or void) receives the store; otherwise a
    /// let made for this buffer keeps the default, and only then does
    /// local_if_set create a cell.
    pub(super) fn assignment_scope(&self, resolved: &SymbolName) -> Option<SpecialBindingScope> {
        let buffer_id = self.current_buffer_id();
        if self.has_native_text_conversion_style(resolved)
            && self.buffer.borrow().text_conversion_style_is_local
        {
            return Some(SpecialBindingScope::BufferLocal(buffer_id));
        }
        // data.c:set_internal dispatches on the redirect tag: only a
        // SYMBOL_LOCALIZED symbol can have a buffer-local binding, so the
        // buffer's binding table is probed for those alone (the read path
        // gates the same way).
        if self.globals.has_flag(resolved, LOCALIZED)
            && self
                .buffer_locals
                .get(&buffer_id)
                .is_some_and(|locals| locals.binding(resolved).is_some())
        {
            return Some(SpecialBindingScope::BufferLocal(buffer_id));
        }
        if let Some(scope) = self.active_special_assignment_scope(resolved) {
            return Some(scope);
        }
        if self.globals.has_flag(resolved, LOCAL_IF_SET) {
            return Some(SpecialBindingScope::BufferLocal(buffer_id));
        }
        None
    }

    /// set_internal/set_default_internal check the original symbol before
    /// following aliases. An allowed keyword assignment is already done.
    pub(crate) fn check_constant_assignment_symbol(
        &self,
        symbol: &SymbolName,
        value: Value,
    ) -> Result<bool, LispError> {
        self.check_constant_assignment_given(symbol, Value::Symbol(*symbol), value)
    }

    /// set_internal's SYMBOL_NOWRITE case for SYMBOL, the bare symbol of
    /// GIVEN, the object the caller passed: a keyword set to its own
    /// value is no change, any other store `(setting-constant GIVEN)'.
    pub(crate) fn check_constant_assignment_given(
        &self,
        symbol: &SymbolName,
        given: Value,
        value: Value,
    ) -> Result<bool, LispError> {
        if !symbol.cell().is_constant() {
            return Ok(false);
        }
        // `!EQ (newval, Fsymbol_value (symbol))'.
        if symbol.is_keyword()
            && crate::lisp::types::eq(self.symbol_value_cell_symbol(symbol)?, value)
        {
            return Ok(true);
        }
        Err(LispError::SignalValue(Value::list([
            Value::symbol("setting-constant"),
            given,
        ])))
    }

    pub(crate) fn prepare_forwarded_assignment_symbol(
        &self,
        symbol: &SymbolName,
        value: Value,
    ) -> Result<Value, LispError> {
        if !symbol.cell().has_c_slot() {
            return Ok(value);
        }
        self.prepare_variable_assignment_with(symbol, value, |flag| {
            self.globals.has_flag(symbol, flag)
        })
    }

    fn prepare_variable_assignment_with(
        &self,
        symbol: &SymbolName,
        value: Value,
        has_flag: impl Fn(u8) -> bool,
    ) -> Result<Value, LispError> {
        // CHECK_SYMBOL/constant checks still apply, but the symbol no longer
        // forwards through a typed C slot after data.c:set_internal voids it.
        if self.forwarded_variable_detached(symbol) {
            return Ok(value);
        }
        // data.c:store_symval_forwarding by the slot's kind.  Lisp_Fwd_Int:
        // CHECK_INTEGER, then integer_to_intmax or `overflow-error'.
        if has_flag(FWD_INT) {
            return match value.as_integer() {
                Ok(_) => Ok(value),
                Err(_) if value.is_integer() => Err(LispError::SignalValue(Value::list([
                    Value::Symbol("overflow-error".into()),
                    value,
                ]))),
                Err(_) => Err(wrong_type_argument("integerp", value)),
            };
        }
        // Lisp_Fwd_Bool: `!NILP (newval)', so every store path (setq, set,
        // set-default, let) reads back t or nil.
        if has_flag(FWD_BOOL) {
            return Ok(if value.is_nil() { Value::Nil } else { Value::T });
        }
        // One name converts its value here; another's is stored as it is.
        // (A per-buffer variable's predicate is set_internal's check,
        // `check_per_buffer_predicate'.)
        if symbol.is(cached_symbol!("display-hourglass")) {
            return Ok(if value.is_nil() { Value::Nil } else { Value::T });
        }
        Ok(value)
    }

    /// data.c:store_symval_forwarding's check of a Lisp_Fwd_Buffer_Obj
    /// variable's predicate (buffer.c's DEFVAR_PER_BUFFER), for the stores
    /// set_internal makes, not set_default_internal's: nil always passes;
    /// a `choice' property of the predicate symbol lists the values
    /// allowed, a `range' property bounds a number between its car and
    /// cdr, and otherwise a function predicate must answer non-nil.
    pub(crate) fn check_per_buffer_predicate(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if value.is_nil() || !symbol.cell().has_c_slot() {
            return Ok(());
        }
        let Some(predicate) = symbol.with_name_str(per_buffer_predicate) else {
            return Ok(());
        };
        // Fget of the predicate's `choice' and `range' properties, read
        // from its plist as the C function reads it.
        let predicate_symbol = predicate.with(Clone::clone);
        let predicate = Value::Symbol(predicate_symbol);
        let choice = symbol_key!("choice")
            .with(|property| self.get_symbol_property_of(&predicate_symbol, property))
            .unwrap_or(Value::Nil);
        if !choice.is_nil() {
            let allowed = crate::lisp::primitives::call(self, "memq", &[value, choice], env)?;
            if allowed.is_nil() {
                return Err(wrong_choice(self, choice, value, env)?);
            }
            return Ok(());
        }
        let range = symbol_key!("range")
            .with(|property| self.get_symbol_property_of(&predicate_symbol, property))
            .unwrap_or(Value::Nil);
        if let Some((min, max)) = range.cons_values() {
            let within = crate::lisp::primitives::call(self, "numberp", &[value], env)?.is_truthy()
                && crate::lisp::primitives::call(self, "<=", &[min, value, max], env)?.is_truthy();
            if !within {
                let min_text =
                    crate::lisp::primitives::call(self, "number-to-string", &[min], env)?;
                let max_text =
                    crate::lisp::primitives::call(self, "number-to-string", &[max], env)?;
                let message = crate::lisp::primitives::call(
                    self,
                    "concat",
                    &[
                        Value::string("Value should be from "),
                        min_text,
                        Value::string(" to "),
                        max_text,
                    ],
                    env,
                )?;
                return Err(LispError::SignalValue(Value::list([
                    Value::symbol("error"),
                    message,
                    value,
                ])));
            }
            return Ok(());
        }
        if crate::lisp::primitives::function_value_p(self, &predicate, env)
            && crate::lisp::primitives::call_function_value(self, &predicate, &[value], env)?
                .is_nil()
        {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("wrong-type-argument"),
                predicate,
                value,
            ])));
        }
        Ok(())
    }

    /// set_internal's SET of VALUE into SYMBOL, checked as
    /// store_symval_forwarding checks a per-buffer variable: what
    /// set_internal did before the check stays done when it fails.  A
    /// variable local when set but not local here was made local (with
    /// the value it had), or, under a `let' of its default made in this
    /// buffer, had VALUE stored as the default first.
    pub(crate) fn check_per_buffer_set(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        let Err(error) = self.check_per_buffer_predicate(symbol, value, env) else {
            return Ok(());
        };
        let variable = Value::Symbol(*symbol);
        if crate::lisp::primitives::call(self, "local-variable-p", &[variable], env)?.is_nil() {
            if self.let_shadows_buffer_binding(symbol) {
                crate::lisp::primitives::call(self, "set-default", &[variable, value], env)?;
            } else {
                crate::lisp::primitives::call(self, "make-local-variable", &[variable], env)?;
            }
        }
        Err(error)
    }

    /// `bind_special_variable' of the cached key's symbol (specbind of
    /// Qname from C).
    pub(crate) fn bind_special_key(
        &mut self,
        key: impl crate::lisp::types::symbols::Key,
        value: Value,
        env: &mut Env,
    ) -> Result<SpecpdlRef, LispError> {
        self.bind_special_symbol(&key.symbol(), value, env)
    }

    pub(crate) fn bind_special_variable(
        &mut self,
        name: &str,
        value: Value,
        env: &mut Env,
    ) -> Result<SpecpdlRef, LispError> {
        self.bind_special_symbol(&SymbolName::intern_str(name), value, env)
    }

    /// `case-fold-search' as search.c reads it: `!NILP
    /// (Vcase_fold_search)', the C variable set_buffer_internal_2 loads
    /// with the current buffer's binding.
    #[inline]
    pub(crate) fn case_fold_search_active(&self) -> bool {
        self.c_variables.case_fold_search.get().is_truthy()
    }

    /// syntax.c's parse_sexp_lookup_properties, as the scanners read it.
    #[inline]
    pub(crate) fn parse_sexp_lookup_properties(&self) -> bool {
        self.c_variables.parse_sexp_lookup_properties.get()
    }

    /// Learn whether SYMBOL's assignments are a plain store (data.c's
    /// SYMBOL_PLAINVAL, untrapped): no alias, none of the localizing or
    /// forwarding flags, no watcher, no constant bit or dedicated C slot.
    /// Recorded on the cell after a full assignment has run once, read by
    /// the fast paths of `set_internal_symbol', `bind_special_symbol' and
    /// `restore_special_binding'.
    /// data.c:set_default_internal of SYMBOL to VALUE when it has nothing
    /// to signal or notify: no alias, constant or watcher, a value the
    /// slot's kind takes (converted as it converts it), and a store that
    /// reaches the default cell alone (no C variable whose store does
    /// more).  `set_default_internal_symbol''s store; false, with nothing
    /// changed, for any other case.
    pub(crate) fn store_default_value(&mut self, symbol: &SymbolName, value: Value) -> bool {
        let cell = symbol.cell();
        if cell.alias().is_some()
            || cell.is_constant()
            || cell.is_trapped_write()
            || (cell.has_c_slot() && cell.has_store_effect())
        {
            return false;
        }
        let Ok(stored) = self.prepare_forwarded_assignment_symbol(symbol, value) else {
            return false;
        };
        self.set_global_binding_resolved(symbol, stored);
        // A C variable's slot is never plain (`learn_plain_store').
        if !cell.plain_store() && !cell.has_c_slot() {
            self.learn_plain_store(symbol);
        }
        true
    }

    pub(crate) fn learn_plain_store(&mut self, symbol: &SymbolName) {
        let plain = self.globals.alias(symbol).is_none()
            && !self.globals.has_flag(
                symbol,
                LOCALIZED
                    | LOCAL_IF_SET
                    | PER_BUFFER
                    | ALWAYS_LOCAL
                    | FORWARDED
                    | FWD_BOOL
                    | FWD_INT,
            )
            && !symbol.cell().is_trapped_write()
            && !self.forwarded_variable_detached(symbol)
            && !symbol.cell().is_constant()
            && !symbol.cell().has_c_slot();
        self.globals.set_plain_store(symbol, plain);
    }

    /// data.c:set_internal's SYMBOL_LOCALIZED store of a plain buffer-local
    /// variable (`loadable'): into the current buffer's binding, loaded
    /// first if another is; with none here, into a new one when the
    /// variable is local when set and no `let' of its default is in effect
    /// (let_shadows_buffer_binding_p), as `blv->local_if_set' makes it.
    /// False, with nothing done, when the store is the default's or the
    /// variable is not plain.
    pub(crate) fn assign_loaded_local(&mut self, symbol: &SymbolName, value: Value) -> bool {
        if !symbol.cell().is_plain_localized() {
            return false;
        }
        let buffer_id = self.current_buffer_id();
        let binding = match self.loaded_bindings.get(symbol, buffer_id) {
            Some(loaded) => loaded,
            None => {
                if !loadable(symbol) {
                    return false;
                }
                let binding = self
                    .buffer_locals
                    .get(&buffer_id)
                    .and_then(|locals| locals.binding_cell(symbol));
                self.loaded_bindings.load(symbol, buffer_id, binding);
                binding
            }
        };
        if let Some(binding) = binding {
            binding.set(value);
            return true;
        }
        if !self.globals.has_flag(symbol, LOCAL_IF_SET)
            || self.active_special_assignment_scope(symbol).is_some()
        {
            return false;
        }
        let state = &mut **self;
        let locals = state.buffer_locals.entry(buffer_id).or_default();
        locals.insert(symbol, value, &state.loaded_bindings);
        state
            .loaded_bindings
            .load(symbol, buffer_id, locals.binding_cell(symbol));
        true
    }

    /// data.c:set_internal's SYMBOL_PLAINVAL store for a symbol known to be
    /// plain, or its SYMBOL_FORWARDED store into a C variable whose cell
    /// holds its value (`plain_c_slot_value'): the value (as the slot stores
    /// it) into the cell, nothing else read or notified.  False when the
    /// symbol is neither or is void (the full path creates the binding and
    /// learns).
    #[inline]
    pub(crate) fn assign_plain_global(&mut self, symbol: &SymbolName, value: Value) -> bool {
        if self.globals.plain_store(symbol) {
            return self.globals.replace_bound_value(symbol, value);
        }
        self.plain_c_slot_value(symbol, value)
            .is_some_and(|stored| self.globals.replace_bound_value(symbol, stored))
    }

    /// eval.c's specbind for the symbol in hand: the record is left on
    /// the binding stack and nothing is returned; the caller unwinds to
    /// the index it took with `unbind_to' (a copy of the record was
    /// handed back and searched for on the way out before).
    #[inline]
    pub(crate) fn specbind_symbol(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        // SAFETY: a symbol's word.
        unsafe { self.specbind(Value::Symbol(*symbol), value, env) }
    }

    /// eval.c's unbind_to: every entry above COUNT popped and undone,
    /// innermost first; the first error is reported after all have run.
    pub(crate) fn unbind_to(&mut self, count: usize, env: &mut Env) -> Result<(), LispError> {
        while self.specpdl.len() > count {
            let entry = self.specpdl.pop().expect("above count");
            if let Err(error) = self.undo_specpdl_entry(entry, env) {
                return self.unbind_to_after_error(count, error, env);
            }
        }
        Ok(())
    }

    /// `unbind_to' from the entry whose undo signalled ERROR: the rest
    /// undone with ERROR a root, as GNU's unwind_to_catch goes on unbinding
    /// with the signal's data held by the handler; later errors are
    /// dropped.
    #[cold]
    #[inline(never)]
    fn unbind_to_after_error(
        &mut self,
        count: usize,
        error: LispError,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if self.specpdl.len() > count {
            self.with_lisp_stack_roots(&error, |interpreter| {
                while interpreter.specpdl.len() > count {
                    let entry = interpreter.specpdl.pop().expect("above count");
                    let _ = interpreter.undo_specpdl_entry(entry, env);
                }
            });
        }
        Err(error)
    }

    /// eval.c's unbind_to (COUNT, VALUE) for a caller that returns RESULT,
    /// its value or the signal or throw on its way out, once the entries
    /// above COUNT are undone.  GNU's signal data is then the handler's and
    /// the signalling frames', where the collector finds it.  A
    /// `LispError' keeps its data in its box, which no collection reads, so
    /// the error is a root while an entry whose undo can run Lisp is undone
    /// (`unbind_to_with_error').  A value is left to the caller, as it was:
    /// a Value word of its frame is read by the collector's scan of the
    /// stack.
    #[inline(always)]
    pub(crate) fn unbind_to_carrying<T>(
        &mut self,
        count: usize,
        result: &Result<T, LispError>,
        env: &mut Env,
    ) -> Result<(), LispError> {
        match result {
            Ok(_) => self.unbind_to(count, env),
            Err(error) => self.unbind_to_with_error(count, error, env),
        }
    }

    /// `unbind_to' while ERROR is on its way out: the bindings whose undo
    /// is a plain store (`unbind_plain_innermost') undone, then from the
    /// first entry whose undo can run Lisp (a watcher, a binding more than
    /// plain, an unwind record) the rest, with ERROR a root.  While the
    /// exit after a C stack overflow travels, `undo_specpdl_entry' drops
    /// every entry undone, so none is taken as plain.
    #[cold]
    #[inline(never)]
    pub(crate) fn unbind_to_with_error(
        &mut self,
        count: usize,
        error: &LispError,
        env: &mut Env,
    ) -> Result<(), LispError> {
        while self.specpdl.len() > count {
            if self.c_stack_overflow_exit || !self.unbind_plain_innermost() {
                return self
                    .with_lisp_stack_roots(error, |interpreter| interpreter.unbind_to(count, env));
            }
        }
        Ok(())
    }

    /// Whether RESTORE undoes a plain symbol's SPECPDL_LET: the saved value
    /// back into the cell (a watcher added since cleared the bit).  A plain
    /// C variable's restore is the same store: its saved value is one its
    /// slot holds, and it has no watcher to hear `unlet'.
    #[inline]
    pub(super) fn is_plain_restore(&self, restore: &SpecialBindingRestore) -> bool {
        matches!(restore.scope(), SpecialBindingScope::Global)
            && restore.keyboard_terminal_id().is_none()
            && (self.globals.plain_store(&restore.name)
                || (restore.previous().is_some() && restore.name.cell().is_plain_c_slot()))
    }

    /// The store of a restore `is_plain_restore' accepts.
    #[inline]
    fn store_plain_restore(&mut self, restore: SpecialBindingRestore) {
        self.store_plain_value(&restore.name, restore.previous());
    }

    /// `store_plain_restore's store of PREVIOUS, the value a plain binding
    /// of NAME saved (None for a void one), back into NAME's cell.
    #[inline(always)]
    pub(super) fn store_plain_value(&mut self, name: &SymbolName, previous: Option<Value>) {
        // The usual restore: a saved value into a cell that holds one.
        if let Some(value) = previous
            && self.globals.replace_bound_value(name, value)
        {
            return;
        }
        self.store_plain_value_into_cell(name, previous);
    }

    /// `store_plain_value' into a cell that holds no value, or of a void
    /// one's PREVIOUS.
    #[inline(never)]
    fn store_plain_value_into_cell(&mut self, name: &SymbolName, previous: Option<Value>) {
        match previous {
            Some(value) => {
                self.globals.insert(name, value);
            }
            None => self.remove_global_binding_symbol(name),
        }
    }

    pub(crate) fn bind_special_symbol(
        &mut self,
        symbol: &SymbolName,
        value: Value,
        env: &mut Env,
    ) -> Result<SpecpdlRef, LispError> {
        let count = SpecpdlRef(self.specpdl_index());
        // SAFETY: a symbol's word.
        unsafe { self.specbind(Value::Symbol(*symbol), value, env) }?;
        Ok(count)
    }

    /// The value a `let' or `set' of SYMBOL stores, when SYMBOL is a C
    /// variable whose cell holds its value (`SymbolCell::is_plain_c_slot'),
    /// its store converting nothing but a DEFVAR_BOOL's to t or nil, and no
    /// C variable is detached from its slot; None for any other symbol.
    #[inline(always)]
    fn plain_c_slot_value(&self, symbol: &SymbolName, value: Value) -> Option<Value> {
        let cell = symbol.cell();
        if !cell.is_plain_c_slot() || !self.detached_forwarded_variables.is_empty() {
            return None;
        }
        Some(if cell.flags.get() & FWD_BOOL == 0 {
            value
        } else if value.is_nil() {
            Value::Nil
        } else {
            Value::T
        })
    }

    /// SPECPDL_LET on a plain symbol, or on a C variable whose cell holds
    /// its value (the value as its slot stores it): the cell saved in the
    /// binding stack's record, the value stored, nothing notified or run.
    /// None, with nothing done, for any other symbol, which
    /// `specbind' binds.
    #[inline(always)]
    pub(crate) fn specbind_plain(&mut self, symbol: &SymbolName, value: Value) -> bool {
        let value = if self.globals.plain_store(symbol) {
            value
        } else {
            // eval.c:specbind's let of a KBOARD variable records its
            // kboard (`specbind').
            if symbol.cell().is_kboard_forwarded() {
                return false;
            }
            match self.plain_c_slot_value(symbol, value) {
                Some(value) => value,
                None => return false,
            }
        };
        self.specbind_plain_store(symbol, value);
        true
    }

    /// `specbind_plain' of SYMBOL, whose cell holds its value
    /// (`plain_store'), to VALUE: the store and the record.
    #[inline(always)]
    pub(crate) fn specbind_plain_store(&mut self, symbol: &SymbolName, value: Value) {
        let previous = self.globals.value(symbol);
        if !self.globals.replace_bound_value(symbol, value) {
            self.globals.insert(symbol, value);
        }
        let where_buffer_id = self.current_buffer_id();
        let frame_depth = self.backtrace_frames.len();
        self.specpdl
            .push(SpecpdlEntry::Let(SpecialBindingRestore::new(
                *symbol,
                super::BindingKind::Let,
                previous,
                where_buffer_id,
                frame_depth,
            )));
    }

    /// eval.c:specbind (SYMBOL, VALUE) of a bare symbol's word, whose
    /// XSYMBOL forms the cell where the symbol is read: the alias chain,
    /// the forwarding flags, the buffer-local cell and the global cell
    /// are read and written by id; the record, holding the symbol, is
    /// pushed on the specpdl.
    ///
    /// # Safety
    /// SYMBOL is a bare symbol (BARE_SYMBOL_P): nil's, t's or a symbol
    /// cell's word.
    pub(crate) unsafe fn specbind(
        &mut self,
        symbol: Value,
        value: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        debug_assert!(symbol.is_symbol(), "specbind of a bare symbol");
        // SAFETY: the caller's contract.
        let symbol = &unsafe { SymbolName::of_word(symbol.word()) };
        if self.specbind_plain(symbol, value) {
            return Ok(());
        }
        let resolved = self.resolve_variable_symbol(symbol)?;
        let unaliased = resolved == *symbol;
        self.check_constant_assignment_symbol(&resolved, value)?;
        let buffer_id = self.current_buffer_id();
        let frame_depth = self.backtrace_frames.len();
        let undo_list =
            resolved.cell().has_c_slot() && resolved.is(symbol_key!("buffer-undo-list"));
        // eval.c:specbind: a binding cell in this buffer, bound or void,
        // makes the let SPECPDL_LET_LOCAL; else a localized symbol or a
        // buffer's slot makes it SPECPDL_LET_DEFAULT, and any other
        // SPECPDL_LET.  The value saved is find_symbol_value's, which for
        // a buffer's slot without a value here may differ from its
        // default after a bset.
        let local = if undo_list {
            Some(Some(crate::lisp::primitives::buffer_undo_list_value(
                &self.buffer.borrow(),
            )))
        } else {
            self.buffer_local_binding_symbol(buffer_id, &resolved)
        };
        let restore = if let Some(local) = local {
            SpecialBindingRestore::new(
                resolved,
                super::BindingKind::LetLocal,
                Some(local.unwrap_or(Value::Unbound)),
                buffer_id,
                frame_depth,
            )
        } else {
            let previous = if self.has_native_text_conversion_style(&resolved) {
                Some(self.buffer.borrow().text_conversion_style)
            } else {
                self.global_binding_value_symbol(&resolved)
            };
            let kind = if self.globals.has_flag(
                &resolved,
                LOCALIZED | LOCAL_IF_SET | ALWAYS_LOCAL | PER_BUFFER,
            ) {
                super::BindingKind::LetDefault
            } else {
                super::BindingKind::Let
            };
            // eval.c:specbind's SYMBOL_FORWARDED KBOARD case remembers the
            // keyboard the binding was made on.
            let keyboard = resolved
                .cell()
                .is_kboard_forwarded()
                .then(|| self.selected_terminal_id());
            SpecialBindingRestore::new(resolved, kind, previous, buffer_id, frame_depth)
                .local_if_set(self.globals.has_flag(&resolved, LOCAL_IF_SET))
                .keyboard(keyboard)
        };
        let scope = restore.scope();
        // do_specbind runs once the record is made: a store that signals
        // (a watcher, or store_symval_forwarding's check of a C variable's
        // value) leaves it for the unwind to undo, its watchers told.
        // set_internal tells them `let' (WHERE nil), but a buffer's slot
        // bound for its default stores through set_default_internal.
        let action = if restore.let_default()
            && resolved.cell().is_trapped_write()
            && self.symbol_redirect(&resolved) == super::Redirect::BufferSlot
        {
            "set_default"
        } else {
            "let"
        };
        self.specpdl.push(SpecpdlEntry::Let(restore));
        self.notify_variable_watchers_symbol(&resolved, value, action, None, env)?;
        let stored = self.prepare_forwarded_assignment_symbol(&resolved, value)?;
        match scope {
            _ if undo_list => self.set_symbol_value_cell_resolved(&resolved, stored),
            SpecialBindingScope::BufferLocal(buffer_id) => {
                // SPECPDL_LET_LOCAL's set_internal checks a per-buffer
                // variable's predicate (a let of its default does not).
                self.check_per_buffer_predicate(&resolved, stored, env)?;
                self.set_buffer_local_value_symbol(buffer_id, &resolved, stored);
            }
            SpecialBindingScope::Global => self.set_global_binding_resolved(&resolved, stored),
        }
        if unaliased {
            self.learn_plain_store(symbol);
        }
        Ok(())
    }

    /// Public wrappers so primitives outside the eval module can make
    /// real dynamic bindings (GNU specbind) instead of pushing lexical
    /// frames for special variables.
    pub(crate) fn bind_special_dynamic(
        &mut self,
        name: &str,
        value: Value,
        env: &mut Env,
    ) -> Result<SpecpdlRef, LispError> {
        self.bind_special_variable(name, value, env)
    }

    pub(crate) fn restore_special_dynamic(
        &mut self,
        count: SpecpdlRef,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.restore_special_binding(count, env)
    }

    /// Detach every active dynamic binding from a local cell removed by
    /// `kill-all-local-variables'.  The restore record remains on the stack:
    /// if the body creates a fresh local cell before unwinding, GNU restores
    /// the pre-binding value into that cell; otherwise unwind is a no-op.
    pub(crate) fn mark_buffer_local_special_binding_killed(
        &mut self,
        buffer_id: u64,
        symbol: &SymbolName,
    ) {
        for restore in self.let_records_mut() {
            if restore.name == *symbol
                && restore.scope() == SpecialBindingScope::BufferLocal(buffer_id)
            {
                restore.kill_local_binding();
            }
        }
        for thread in self.all_threads() {
            thread.with_context(|context| {
                let Some(context) = context else {
                    return;
                };
                for restore in context
                    .specpdl
                    .iter_mut()
                    .filter_map(SpecpdlEntry::as_let_mut)
                {
                    if restore.name == *symbol
                        && restore.scope() == SpecialBindingScope::BufferLocal(buffer_id)
                    {
                        restore.kill_local_binding();
                    }
                }
            });
        }
    }

    /// GNU `unbind_for_thread_switch' / `rebind_for_thread_switch'
    /// (thread.c:87-100): each thread owns its dynamic bindings, so before
    /// another thread's body runs, every live special binding is SWAPPED out
    /// -- the cell gets the pre-binding value back, and the binding record
    /// keeps the current cell value for the swap back.  The swap is two-way
    /// on purpose: a child `setq' writes the real global, and when the
    /// parent's `let' later exits, the value it restores is whatever the
    /// child left there (probed: GNU's cell ends `child-wrote', not the
    /// pre-let value).  The unbind reads the live stack entry, so updating
    /// `previous' in place is exactly what let-exit will consult.
    ///
    /// GNU performs these swaps with SET_INTERNAL_THREAD_SWITCH, which skips
    /// variable watchers; cells are therefore written directly here.
    /// Only records from START onward are swapped: those below belong to
    /// already-suspended ancestor threads, whose values must stay swapped out
    /// while a descendant runs.  GNU gets this for free by walking one
    /// thread's own specpdl (thread.c:94-100); the shared stack needs the
    /// boundary made explicit.
    pub(crate) fn swap_special_bindings_for_thread_switch(&mut self, start: usize, rebind: bool) {
        let mut records = std::mem::take(&mut self.specpdl);
        let end = records.len();
        let start = start.min(end);
        let indices: Vec<usize> = if rebind {
            (start..end).collect()
        } else {
            (start..end).rev().collect()
        };
        for index in indices {
            let SpecpdlEntry::Let(record) = &mut records[index] else {
                continue;
            };
            if record.local_binding_killed() {
                continue;
            }
            if let Some(terminal) = record.keyboard_terminal_id() {
                let current = self.keyboard_binding_value_on(terminal, &record.name);
                let previous = record.take_previous().unwrap_or(Value::Unbound);
                self.set_keyboard_binding_on(terminal, &record.name, previous);
                record.set_previous(current);
                continue;
            }
            match record.scope() {
                SpecialBindingScope::Global => {
                    let current = self.global_binding_value_symbol(&record.name);
                    match record.take_previous() {
                        Some(value) => self.set_global_binding_resolved(&record.name, value),
                        None => {
                            self.remove_global_binding_symbol(&record.name);
                        }
                    }
                    record.set_previous(current);
                }
                SpecialBindingScope::BufferLocal(buffer_id) => {
                    let current = self.buffer_local_value_symbol(buffer_id, &record.name);
                    match record.take_previous() {
                        Some(value) => {
                            self.set_buffer_local_value_symbol(buffer_id, &record.name, value)
                        }
                        None => self.remove_buffer_local_value_symbol(buffer_id, &record.name),
                    }
                    record.set_previous(current);
                }
            }
        }
        self.specpdl = records;
    }

    /// unbind_to (COUNT): the binding the bind that answered COUNT made
    /// undone, and whatever was bound or recorded above it, innermost
    /// first, as a C caller's `unbind_to (count, val)' undoes what it
    /// specbound since SPECPDL_INDEX.
    pub(crate) fn restore_special_binding(
        &mut self,
        count: SpecpdlRef,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.unbind_to(count.0, env)
    }

    /// `restore_special_binding' for a caller that returns RESULT once the
    /// bindings are undone (`unbind_to_carrying').
    pub(crate) fn restore_special_binding_carrying<T>(
        &mut self,
        count: SpecpdlRef,
        result: &Result<T, LispError>,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.unbind_to_carrying(count.0, result, env)
    }

    /// `restore_special_binding' for a caller that holds ERROR, the signal
    /// or throw it returns once the bindings are undone
    /// (`unbind_to_with_error').
    pub(crate) fn restore_special_binding_with_error(
        &mut self,
        count: SpecpdlRef,
        error: &LispError,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.unbind_to_with_error(count.0, error, env)
    }

    /// The unbind of one record taken off the binding stack.
    pub(super) fn apply_special_restore(
        &mut self,
        restore: SpecialBindingRestore,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if self.is_plain_restore(&restore) {
            self.store_plain_restore(restore);
            return Ok(());
        }
        if restore.name.is(cached_symbol!("text-conversion-style"))
            && matches!(restore.scope(), SpecialBindingScope::BufferLocal(buffer_id)
                if !self.has_buffer_local_binding_symbol(buffer_id, &restore.name))
        {
            // SPECPDL_LET_LOCAL restores only if Flocal_variable_p still
            // holds; the raw field alone is not a local Lisp binding.
            return Ok(());
        }
        if restore.local_binding_killed()
            && matches!(restore.scope(), SpecialBindingScope::BufferLocal(buffer_id)
                if self.buffer_local_value_symbol(buffer_id, &restore.name).is_none())
        {
            return Ok(());
        }
        match restore.scope() {
            SpecialBindingScope::Global => {
                // eval.c:do_one_unbind: a SPECPDL_LET of a symbol that is
                // still SYMBOL_PLAINVAL restores through set_internal, whose
                // watchers hear `unlet'; any other record, and a let of one
                // made local since, through set_default_internal, whose
                // watchers hear `set' and which for a plain one or a C
                // variable stores through set_internal again.
                if restore.name.cell().is_trapped_write() {
                    let previous = restore.previous().unwrap_or(Value::Nil);
                    let redirect = self.symbol_redirect(&restore.name);
                    if redirect != super::Redirect::Plain {
                        self.notify_variable_watchers_symbol(
                            &restore.name,
                            previous,
                            "set_default",
                            None,
                            env,
                        )?;
                    }
                    if matches!(
                        redirect,
                        super::Redirect::Plain | super::Redirect::Forwarded
                    ) {
                        self.notify_variable_watchers_symbol(
                            &restore.name,
                            previous,
                            "unlet",
                            None,
                            env,
                        )?;
                    }
                }
                if let Some(terminal) = restore.keyboard_terminal_id() {
                    self.set_keyboard_binding_on(
                        terminal,
                        &restore.name,
                        restore.previous().unwrap_or(Value::Unbound),
                    );
                } else if let Some(value) = restore.previous() {
                    self.set_global_binding_resolved(&restore.name, value);
                } else {
                    self.remove_global_binding_symbol(&restore.name);
                }
            }
            SpecialBindingScope::BufferLocal(buffer_id) => {
                // eval.c:unbind_to's SPECPDL_LET_LOCAL sets the old value
                // back, its watchers hearing `unlet', only while
                // Flocal_variable_p holds in the binding's buffer: a local
                // killed meanwhile stays killed.
                if self
                    .buffer_local_binding_symbol(buffer_id, &restore.name)
                    .is_none()
                {
                    return Ok(());
                }
                self.notify_variable_watchers_symbol(
                    &restore.name,
                    restore.previous().unwrap_or(Value::Nil),
                    "unlet",
                    Some(buffer_id),
                    env,
                )?;
                if let Some(value) = restore.previous() {
                    self.set_buffer_local_value_symbol(buffer_id, &restore.name, value);
                } else {
                    self.remove_buffer_local_value_symbol(buffer_id, &restore.name);
                }
            }
        }
        Ok(())
    }

    /// An explicitly retained frame owns its arguments. Callers of this
    /// public API may release ARGS before popping the frame.
    #[inline]
    pub fn push_backtrace_frame(&mut self, function: Value, args: &[Value]) {
        self.push_owned_backtrace_frame(function, args.to_vec(), true);
    }

    /// eval.c:record_in_backtrace borrows the activation's arguments.
    /// Keep that borrow inside this scope, including Rust panic unwinding.
    /// Production calls write and pop their frame in place (a Rust panic
    /// ends the process: the batch driver reports it and the module ABI
    /// aborts); this scoped form, which also pops on a caught unwind, is
    /// kept for the tests that unwind through a borrowed frame.
    #[cfg(test)]
    pub(crate) fn with_backtrace_frame<R>(
        &mut self,
        function: Value,
        args: &[Value],
        body: impl FnOnce(&mut Self) -> R,
    ) -> R {
        let depth = self.backtrace_frames.len();
        self.push_backtrace_frame_borrowed(function, args);
        // The frame is popped on every exit, a Rust unwind included, by a
        // guard's drop rather than a catch_unwind around the body (the
        // catch cost a call of its own on every Lisp call).
        struct FramePop {
            interpreter: *mut Interpreter,
            depth: usize,
        }
        impl Drop for FramePop {
            fn drop(&mut self) {
                // SAFETY: the guard lives inside this method's borrow of
                // `self' and is dropped before the borrow ends; the body's
                // reborrow has ended by then (normally or by unwinding).
                unsafe { &mut *self.interpreter }.truncate_backtrace_frames(self.depth);
            }
        }
        let guard = FramePop {
            interpreter: std::ptr::from_mut(self),
            depth,
        };
        let result = body(self);
        drop(guard);
        result
    }

    /// A frame of FUNCTION that owns its ARGS (see `BacktraceFrame').
    fn push_owned_backtrace_frame(&mut self, function: Value, args: Vec<Value>, evald: bool) {
        Self::write_backtrace_frame(
            &mut self.backtrace_frames,
            function,
            std::ptr::NonNull::dangling().as_ptr(),
            BacktraceFrame::shape(0, false, evald),
        );
        let top = self.backtrace_frames.len() - 1;
        self.backtrace_frames.own_lisp_values(top, args);
    }

    /// alloc.c:garbage_collect's record_in_backtrace (QAutomatic_GC, 0, 0):
    /// the frame a collection runs under, for the profiler.  Returns the
    /// depth that pops it.
    pub(crate) fn push_automatic_gc_frame(&mut self) -> usize {
        let depth = self.backtrace_frames.len();
        let function = Value::Symbol(symbol_key!("Automatic GC").symbol());
        self.push_backtrace_frame_borrowed(function, &[]);
        depth
    }

    /// record_in_backtrace's stores into `specpdl_ptr': the frame's four
    /// words written into the vector's next slot (a frame built on the
    /// stack and copied in was a stall per interpreted call): FUNCTION,
    /// the argument words ARGS and SHAPE (`BacktraceFrame::shape'), and
    /// no detail.
    #[inline(always)]
    fn write_backtrace_frame(
        frames: &mut Backtrace,
        function: Value,
        args: *const usize,
        shape: usize,
    ) {
        frames.push(function, args, shape);
    }

    /// The frame native Ffuncall records: FUNCTION with the native words.
    #[inline(always)]
    pub(crate) fn push_native_backtrace_frame(&mut self, function: Value, args: &[usize]) {
        Self::write_backtrace_frame(
            &mut self.backtrace_frames,
            function,
            args.as_ptr(),
            BacktraceFrame::shape(args.len(), true, true),
        );
    }

    /// A frame that outlives the scope holding its arguments (a byte op
    /// recording itself for handlers that run after the op's step) owns them.
    pub fn push_backtrace_frame_with_evald(
        &mut self,
        function: Value,
        args: Vec<Value>,
        evald: bool,
    ) {
        self.push_owned_backtrace_frame(function, args, evald);
    }

    /// record_in_backtrace for a byte-code call whose arguments stay on
    /// the thread's bytecode stack: the frame holds them by address.
    #[inline(always)]
    pub(crate) fn push_backtrace_frame_borrowed(&mut self, function: Value, args: &[Value]) {
        Self::write_backtrace_frame(
            &mut self.backtrace_frames,
            function,
            args.as_ptr().cast(),
            BacktraceFrame::shape(args.len(), false, true),
        );
    }

    /// eval.c's set_backtrace_args on the frame eval_sub recorded before
    /// the arguments were evaluated: the frame now holds the evaluated
    /// ARGS and their count (nargs no longer UNEVALLED); its function,
    /// original_fun, stays.
    #[inline(always)]
    pub(super) fn set_backtrace_args(&mut self, args: &[Value]) {
        // Arguments the frame's detail held, if any, stay there unused
        // until the frame goes.
        self.backtrace_frames
            .set_top_args(args.as_ptr().cast(), args.len());
    }

    /// eval.c:eval_sub's `record_in_backtrace (original_fun,
    /// &original_args, UNEVALLED)': the frame names ORIGINAL_FUN, the
    /// form's car as it was at the call, and holds ORIGINAL_ARGS, the
    /// caller's copy of the form's cdr then, by address (one value), as
    /// GNU's frame holds its local; neither is the form's own cell, which
    /// Lisp may store while the frame lives.  The caller keeps its copy
    /// until it pops the frame or gives it the evaluated arguments
    /// (`set_backtrace_args'), as eval_sub's local outlives its frame.
    #[inline(always)]
    pub(super) fn push_unevaluated_backtrace_frame(
        &mut self,
        original_fun: Value,
        original_args: &Value,
    ) {
        Self::write_backtrace_frame(
            &mut self.backtrace_frames,
            original_fun,
            std::ptr::from_ref(original_args).cast(),
            BacktraceFrame::shape(1, false, false),
        );
    }

    /// Preserve the current evaluator environment for debugger operations.
    ///
    /// Cloning every environment at every call would be prohibitively
    /// expensive.  GNU only needs this context while a debugger is active;
    /// `backtrace-eval' itself also captures its immediate caller so direct
    /// users of that primitive get the same activation semantics.
    /// Cheap probe for the debugger flag consulted on every builtin call.
    /// `edebug-entered' can only carry a dynamic binding once edebug's
    /// defvar has marked it special, so until then a set-membership check
    /// replaces the full variable lookup (whose builtin-variable fallback
    /// tables are a measurable per-call cost); with edebug loaded, the
    /// special variable's value is read as find_symbol_value reads it,
    /// buffer-local bindings included: no lexical binding can hold it.
    #[inline(always)]
    fn edebug_entered_active(&self, _env: &Env) -> bool {
        // GNU's Qsymbol belongs to the editor that owns its value and
        // declared-special flag. Keep a direct reference in this owner;
        // neither a process-wide id nor a name/TLS lookup is needed here.
        self.globals
            .special_edebug_entered()
            .and_then(|symbol| self.symbol_value_symbol(&symbol))
            .is_some_and(|value| value.is_truthy())
    }

    #[inline(always)]
    pub fn capture_current_backtrace_context(
        &mut self,
        function_name: Option<&str>,
        env: &Env,
        activation_frame: Option<&EnvFrame>,
    ) {
        if !self.edebug_entered_active(env)
            && !function_name.is_some_and(super::core::is_backtrace_eval_name)
        {
            return;
        }
        self.capture_backtrace_context(env, activation_frame);
    }

    /// `capture_current_backtrace_context' of a call, whose function is
    /// eval.c's backtrace-eval when BACKTRACE_EVAL answers so: it is asked
    /// only when Edebug is not entered, and compares the function in place
    /// with the subr.
    #[inline(always)]
    pub(crate) fn capture_call_backtrace_context(
        &mut self,
        backtrace_eval: impl FnOnce() -> bool,
        env: &Env,
    ) {
        if !self.edebug_entered_active(env) && !backtrace_eval() {
            return;
        }
        self.capture_backtrace_context(env, None);
    }

    #[cold]
    fn capture_backtrace_context(&mut self, env: &Env, activation_frame: Option<&EnvFrame>) {
        let mut context = env.clone();
        if let Some(frame) = activation_frame {
            context.push(frame.clone());
        }
        if let Some(top) = self.backtrace_frames.len().checked_sub(1) {
            self.backtrace_frames.detail_mut(top).lexical_context = Some(context);
        }
    }

    /// eval.c:Fapply's `args[nargs - 1] = XCAR (spread_arg)', a store into
    /// the vector apply's own frame records: when the innermost frame
    /// holds ORIGINAL (the evaluated arguments of this call), it holds
    /// SPREAD, of the same length, until `restore_backtrace_args'.  False,
    /// and nothing changed, when the innermost frame is another's.
    pub(crate) fn respread_backtrace_args(&mut self, original: &[Value], spread: &[Value]) -> bool {
        match self.backtrace_frames.last() {
            Some(frame)
                if std::ptr::eq(frame.args, original.as_ptr().cast())
                    && frame.shape & FRAME_NATIVE_WORDS == 0
                    && frame.shape & FRAME_NARGS == original.len()
                    && spread.len() == original.len() =>
            {
                let top = self.backtrace_frames.len() - 1;
                self.backtrace_frames.set_args(top, spread.as_ptr().cast());
                true
            }
            _ => false,
        }
    }

    /// The frame `respread_backtrace_args' changed holds ORIGINAL again,
    /// before SPREAD goes.
    pub(crate) fn restore_backtrace_args(&mut self, spread: &[Value], original: &[Value]) {
        if let Some(frame) = self.backtrace_frames.last()
            && std::ptr::eq(frame.args, spread.as_ptr().cast())
        {
            let top = self.backtrace_frames.len() - 1;
            self.backtrace_frames
                .set_args(top, original.as_ptr().cast());
        }
    }

    #[inline]
    pub fn pop_backtrace_frame(&mut self) {
        if let Some(len) = self.backtrace_frames.len().checked_sub(1) {
            self.truncate_backtrace_frames(len);
        }
    }

    pub fn backtrace_frames_len(&self) -> usize {
        self.backtrace_frames.len()
    }

    /// The block of the running Lisp thread's backtrace, which profiler.c's
    /// handler and probe read (S-SIGPROF, `Backtrace').
    pub(crate) fn backtrace_block(&self) -> *mut BacktraceBlock {
        self.backtrace_frames.block()
    }
}

/// The frame record's steps that touch nothing but the state: callers
/// holding the shell reach them through its Deref, and a caller that
/// already holds the state (the byte-code VM's call and return) pays
/// the shell's parked test once.
impl InterpreterState {
    /// The index of the innermost backtrace record, the one the innermost
    /// call made: bytecode.c's `specpdl_ptr - 1' at Breturn.
    #[inline(always)]
    pub(crate) fn innermost_backtrace_record(&self) -> usize {
        self.backtrace_frames.len() - 1
    }

    /// Whether SYMBOL is a forwarded variable `makunbound' detached from
    /// its C slot (data.c:set_internal).  The table is empty unless one
    /// was, so a store asks that first.
    #[inline(always)]
    pub(crate) fn forwarded_variable_detached(&self, symbol: &SymbolName) -> bool {
        !self.detached_forwarded_variables.is_empty()
            && self.detached_forwarded_variables.contains_key(symbol)
    }

    /// record_in_backtrace and Ffuncall's depth for a call that does
    /// nothing else on its way in (see `plain_bcall_entry'). Returns
    /// the frame depth `leave_plain_funcall' restores.
    #[inline(always)]
    pub(crate) fn enter_plain_funcall(&mut self, function: Value, args: &[Value]) -> usize {
        self.enter_plain_funcall_at(function, args).0
    }

    /// `enter_plain_funcall', answering Ffuncall's depth after the call's
    /// count as well.
    #[inline(always)]
    pub(crate) fn enter_plain_funcall_at(
        &mut self,
        function: Value,
        args: &[Value],
    ) -> (usize, usize) {
        let lisp_eval_depth = self.lisp_eval_depth + 1;
        self.lisp_eval_depth = lisp_eval_depth;
        let depth = self.backtrace_frames.len();
        Interpreter::write_backtrace_frame(
            &mut self.backtrace_frames,
            function,
            args.as_ptr().cast(),
            BacktraceFrame::shape(args.len(), false, true),
        );
        (depth, lisp_eval_depth)
    }

    /// `enter_plain_funcall' with no call on its way: the record written
    /// into the room the backtrace has for it (`write_backtrace_frame's
    /// out-of-line growth not needed), or None with nothing done.  Ffuncall from Rust
    /// (`Interpreter::funcall_value') passes its arguments on unmoved.
    #[inline(always)]
    pub(crate) fn enter_fitting_funcall(
        &mut self,
        function: Value,
        args: &[Value],
    ) -> Option<usize> {
        let depth = self.backtrace_frames.len();
        if depth == self.backtrace_frames.capacity() {
            return None;
        }
        self.lisp_eval_depth += 1;
        // SAFETY: DEPTH is the length and the capacity is above it, tested
        // above.
        unsafe {
            self.backtrace_frames.push_in_room(
                depth,
                function,
                args.as_ptr().cast(),
                BacktraceFrame::shape(args.len(), false, true),
            );
        }
        Some(depth)
    }

    /// `enter_plain_funcall' for native code's Ffuncall, whose frame holds
    /// the caller's argument words (`push_native_backtrace_frame').
    #[inline(always)]
    pub(crate) fn enter_plain_native_funcall(&mut self, function: Value, args: &[usize]) -> usize {
        self.lisp_eval_depth += 1;
        let depth = self.backtrace_frames.len();
        Interpreter::write_backtrace_frame(
            &mut self.backtrace_frames,
            function,
            args.as_ptr(),
            BacktraceFrame::shape(args.len(), true, true),
        );
        depth
    }

    /// The frame pop and depth restore of a call's normal return.
    #[inline(always)]
    pub(crate) fn leave_plain_funcall(&mut self, backtrace_depth: usize) {
        self.truncate_backtrace_frames(backtrace_depth);
        // Ffuncall's `lisp_eval_depth--': `enter_plain_funcall' counted
        // this call, and an exit through it restores the count it left.
        self.lisp_eval_depth -= 1;
    }

    /// The end of a call that returned, whose record, at RECORD, is the
    /// innermost: Ffuncall's `backtrace_debug_on_exit (count)', and when
    /// the record is not marked, its `specpdl_ptr--' and
    /// `lisp_eval_depth--', the frame read once for the mark and for what
    /// it owns, and no test of the length the call's activation left.
    /// False, with nothing changed, for a marked record, whose debugger
    /// the caller enters.
    #[inline(always)]
    pub(crate) fn leave_innermost_funcall(&mut self, record: usize) -> bool {
        debug_assert_eq!(
            self.backtrace_frames.len(),
            record + 1,
            "the call's record is innermost"
        );
        if record >= self.backtrace_frames.len() {
            return false;
        }
        // SAFETY: RECORD is within the backtrace, as just tested.
        unsafe { self.leave_returned_funcall(record) }
    }

    /// `leave_innermost_funcall' without its test of RECORD against the
    /// backtrace's length, for a caller that knows RECORD is an index of
    /// the backtrace: `leave_innermost_funcall' after that test, and
    /// `RecordedCall''s return, where the backtrace was just seen
    /// RECORD + 1 frames long, the activation entered from the call
    /// having returned with nothing of its own left (`run_entered_then''s
    /// compare).
    ///
    /// # Safety
    /// RECORD is an index of the backtrace.
    #[inline(always)]
    pub(crate) unsafe fn leave_returned_funcall(&mut self, record: usize) -> bool {
        debug_assert_eq!(
            self.backtrace_frames.len(),
            record + 1,
            "the call's record is innermost"
        );
        // SAFETY: the caller's.
        let frame = unsafe { self.backtrace_frames.get_unchecked(record) };
        if frame.debug_on_exit() {
            return false;
        }
        let owns_nothing = frame.owns_nothing();
        if owns_nothing {
            // SAFETY: the frames from RECORD on are the call's record
            // alone, which holds no allocation: forgetting it releases
            // nothing.
            unsafe { self.backtrace_frames.set_len(record) };
        } else {
            self.truncate_backtrace_frames_to(record);
        }
        self.lisp_eval_depth -= 1;
        true
    }

    /// eval.c:backtrace_debug_on_exit of the frame a call recorded at
    /// DEPTH (its index), which `backtrace-debug' or do_debug_on_call
    /// marked.
    #[inline(always)]
    pub(crate) fn frame_debug_on_exit(&self, depth: usize) -> bool {
        self.backtrace_frames
            .get(depth)
            .is_some_and(|frame| frame.debug_on_exit())
    }

    /// eval.c:set_backtrace_debug_on_exit of the frame at DEPTH.
    pub(crate) fn set_frame_debug_on_exit(&mut self, depth: usize, enabled: bool) {
        if depth < self.backtrace_frames.len() {
            self.backtrace_frames.set_debug_on_exit(depth, enabled);
        }
    }

    /// Pop frames down to LEN.  The bytecode VM records a signaling byte
    /// op as a frame (bytecode.c's record_in_backtrace) that outlives the
    /// op itself; the VM balances the stack with this once the signal has
    /// been dispatched.
    #[inline(always)]
    pub fn truncate_backtrace_frames(&mut self, len: usize) {
        // Lisp words need no destructor, but copied frames can own argument
        // vectors even when their function is immediate and detail is empty.
        // Dropping every removed frame releases those Rust allocations; a
        // frame that owns nothing leaves as a specpdl entry does, by the
        // length moving back. A call's own frame is the usual one.
        let frames = &mut self.backtrace_frames;
        // SAFETY: LEN is below the length when the length is LEN + 1.
        if frames.len() == len.wrapping_add(1)
            && unsafe { frames.get_unchecked(len) }.owns_nothing()
        {
            // SAFETY: the frame holds no allocation and its Drop would do
            // nothing; forgetting it releases nothing.
            unsafe { frames.set_len(len) };
            return;
        }
        if frames.len() > len {
            self.truncate_backtrace_frames_to(len);
        }
    }

    #[inline(never)]
    fn truncate_backtrace_frames_to(&mut self, len: usize) {
        let frames = &mut self.backtrace_frames;
        while frames.len() > len {
            let last = frames.len() - 1;
            if frames[last].owns_nothing() {
                // SAFETY: the frame holds no allocation and its Drop would
                // do nothing; forgetting it releases nothing.
                unsafe { frames.set_len(last) };
            } else {
                frames.truncate(last);
            }
        }
    }
}

impl Interpreter {
    /// eval.c:backtrace_debug_on_exit reads the flag on the active
    /// Ffuncall frame after the callee returns.
    pub(crate) fn current_backtrace_debug_on_exit(&self) -> bool {
        self.backtrace_frames
            .last()
            .is_some_and(|frame| frame.debug_on_exit())
    }

    #[cfg(test)]
    pub fn current_backtrace_frame(&self) -> Option<(bool, Value, Vec<Value>, bool)> {
        self.backtrace_frames.last().map(|frame| {
            (
                frame.evald(),
                frame.function_snapshot(),
                frame.args_snapshot(),
                frame.debug_on_exit(),
            )
        })
    }

    pub fn backtrace_frames_snapshot(&self) -> Vec<(bool, Value, Vec<Value>, bool)> {
        self.backtrace_frames
            .iter()
            .rev()
            .map(|frame| {
                (
                    frame.evald(),
                    frame.function_snapshot(),
                    frame.args_snapshot(),
                    frame.debug_on_exit(),
                )
            })
            .collect()
    }

    /// eval.c:get_backtrace_frame: the index of the frame NFRAMES out
    /// from the one get_backtrace_starting_at finds for BASE -- the
    /// innermost for nil, else the innermost whose function, through
    /// INDIRECT (Findirect_function), is BASE's, then OFFSET more frames
    /// out.  None past the outermost frame.
    pub(crate) fn backtrace_frame_index(
        &self,
        nframes: usize,
        base: Value,
        offset: i64,
        indirect: impl Fn(Value) -> Value,
    ) -> Option<usize> {
        let mut frames = self.backtrace_frames.iter().enumerate().rev().peekable();
        if !base.is_nil() {
            let base = indirect(base);
            while frames
                .next_if(|(_, frame)| {
                    !crate::lisp::types::eq(indirect(frame.function_snapshot()), base)
                })
                .is_some()
            {}
            let mut offset = offset;
            while offset > 0 && frames.next().is_some() {
                offset -= 1;
            }
        }
        frames.nth(nframes).map(|(index, _)| index)
    }

    /// `backtrace_frame_index's frame as backtrace_frame_apply reads it:
    /// (EVALD FUNCTION ARGS DEBUG-ON-EXIT).  Only that frame's arguments
    /// are read.
    pub(crate) fn backtrace_frame_at(
        &self,
        nframes: usize,
        base: Value,
        offset: i64,
        indirect: impl Fn(Value) -> Value,
    ) -> Option<(bool, Value, Value, bool)> {
        let frame =
            &self.backtrace_frames[self.backtrace_frame_index(nframes, base, offset, indirect)?];
        Some((
            frame.evald(),
            frame.function_snapshot(),
            frame.args_list(),
            frame.debug_on_exit(),
        ))
    }

    /// eval.c:Fbacktrace__locals of the frame at INDEX in `backtrace_frames'
    /// (found by `backtrace_frame_index'): the bindings on the specpdl
    /// between its record and the next frame's, oldest first, each paired
    /// with the value it bound -- what backtrace_eval_unrewind reads back:
    /// the old value the next binding of the variable saved, or the value
    /// now if none has -- and a lexical environment the frame installed
    /// (the binding of `internal-interpreter-environment') read as its
    /// bindings, a bare symbol in it passed over.
    pub(crate) fn backtrace_frame_locals(&self, index: usize) -> Value {
        let depth = index + 1;
        let restores = &self.specpdl;
        let installed = self.frame_environments_of(index);
        // The entries newest first, each consed in front, as the C walks
        // from the next frame's record down to this one's.
        let mut result = Value::Nil;
        let mut record = restores.len();
        let mut environment = installed.len();
        loop {
            // An environment installed when the stack held SPECPDL records
            // lies above record SPECPDL - 1.
            if environment > 0 && installed[environment - 1].specpdl >= record {
                environment -= 1;
                let mut tail = installed[environment].environment;
                while let Some(cell) = tail.cons_ref() {
                    if let Some(binding) = cell.car.get().cons_ref() {
                        result =
                            Value::cons(Value::cons(binding.car.get(), binding.cdr.get()), result);
                    }
                    tail = cell.cdr.get();
                }
                continue;
            }
            let Some(below) = record.checked_sub(1) else {
                break;
            };
            record = below;
            let Some(restore) = restores[record].as_let() else {
                continue;
            };
            if restore.frame_depth() != depth {
                continue;
            }
            let value = restores[record + 1..]
                .iter()
                .filter_map(SpecpdlEntry::as_let)
                .find(|later| later.name == restore.name && later.scope() == restore.scope())
                .map_or_else(
                    || match restore.scope() {
                        SpecialBindingScope::Global => {
                            self.global_binding_value_symbol(&restore.name)
                        }
                        SpecialBindingScope::BufferLocal(buffer_id) => {
                            self.buffer_local_value_symbol(buffer_id, &restore.name)
                        }
                    },
                    |later| later.previous(),
                )
                .unwrap_or(Value::Unbound);
            result = Value::cons(Value::cons(Value::Symbol(restore.name), value), result);
        }
        result
    }

    /// The environments the frame at FRAME installed (see
    /// `FrameEnvironment'): the stack is ordered by frame, each frame's
    /// run in the order they were installed.
    fn frame_environments_of(&self, frame: usize) -> &[FrameEnvironment] {
        let begin = self
            .frame_environments
            .partition_point(|installed| installed.frame < frame);
        let end = self
            .frame_environments
            .partition_point(|installed| installed.frame <= frame);
        &self.frame_environments[begin..end]
    }

    /// eval.c's specbind of `internal-interpreter-environment' to
    /// ENVIRONMENT by the innermost frame (see `FrameEnvironment'); the
    /// answer is the mark `uninstall_frame_environments' takes.
    #[inline]
    pub(crate) fn install_frame_environment(&mut self, environment: Value) -> usize {
        let mark = self.frame_environments.len();
        let frame = self.backtrace_frames.len().wrapping_sub(1);
        let specpdl = self.specpdl.len();
        self.frame_environments.push(FrameEnvironment {
            frame,
            specpdl,
            environment,
        });
        mark
    }

    /// FletX's store into `internal-interpreter-environment' after its
    /// first lexical binding: the environment the entry at MARK installed
    /// is now ENVIRONMENT.
    pub(crate) fn update_frame_environment(&mut self, mark: usize, environment: Value) {
        if let Some(installed) = self.frame_environments.get_mut(mark) {
            installed.environment = environment;
        }
    }

    /// The installed environments from MARK on go, as their unbind_to
    /// restores the variable.
    #[inline]
    pub(crate) fn uninstall_frame_environments(&mut self, mark: usize) {
        self.frame_environments.truncate(mark);
    }

    /// eval.c:Fbacktrace_eval of FORM at the frame at INDEX in
    /// `backtrace_frames' (found by `backtrace_frame_index'): the bindings
    /// made since the frame's record undone (backtrace_eval_unrewind, the
    /// swap a thread switch makes) while FORM runs, then made again, and
    /// FORM evaluated in the lexical environment in effect when the frame
    /// was entered.
    pub(crate) fn backtrace_eval_at(
        &mut self,
        index: usize,
        form: &Value,
    ) -> Result<Value, LispError> {
        let mut context = self.backtrace_frame_context(index);
        let depth = index + 1;
        let start = self
            .specpdl
            .iter()
            .rposition(|entry| {
                entry
                    .as_let()
                    .is_some_and(|restore| restore.frame_depth() < depth)
            })
            .map_or(0, |below| below + 1);
        self.swap_special_bindings_for_thread_switch(start, false);
        // eval_sub under the frame's Vinternal_interpreter_environment:
        // lexical binding when that is non-nil, whatever the function
        // `backtrace-eval' was called from is written in.
        let lexical = !crate::lisp::types::current_environment_value(&context).is_nil();
        let result =
            self.with_lambda_eval_context(lexical, |interp| interp.eval(form, &mut context));
        self.swap_special_bindings_for_thread_switch(start, true);
        result
    }

    // The lexical context in effect when the frame at INDEX was entered.
    // While Edebug is active this is the evaluator environment captured at
    // the call boundary, including active `let' frames and their identity
    // stamps.  Otherwise it is the environment last installed by a frame
    // outside it (see `FrameEnvironment').
    fn backtrace_frame_context(&self, index: usize) -> Env {
        if let Some(context) = self
            .backtrace_frames
            .get(index)
            .and_then(|frame| frame.lexical_context().cloned())
        {
            return context;
        }
        let environment = self
            .frame_environments
            .iter()
            .rev()
            .find(|installed| installed.frame < index)
            .map_or(Value::Nil, |installed| installed.environment);
        crate::lisp::types::Env::from_vec(vec![EnvFrame::from_alist(environment)])
    }

    /// Fhandler_bind_1's push_handler_bind of each CONDITIONS/HANDLER
    /// pair in BINDINGS, innermost last, each counting the pairs below it.
    pub fn push_handler_bindings(&mut self, bindings: &[(Value, Value)]) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.extend(bindings.iter().enumerate().map(
            |(below, (conditions, handler))| {
                ActiveHandler::Bind(*conditions, *handler, below as u32)
            },
        ));
        start
    }

    /// signal_or_quit's `push_handler (make_fixnum (skip +
    /// h->bytecode_dest), SKIP_CONDITIONS)' before a `handler-bind'
    /// handler runs: the COUNT entries below it are skipped by a search.
    fn push_skip_conditions(&mut self, count: usize) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.push(ActiveHandler::Skip(count));
        start
    }

    pub(crate) fn push_condition_case_handler(
        &mut self,
        heads: impl Into<crate::lisp::eval::CaseHeads>,
    ) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.push(ActiveHandler::Case(heads.into()));
        start
    }

    /// internal_condition_case's catch of the C core with HANDLERS t
    /// (`InternalHandlers::All') or `error' (`InternalHandlers::Error'):
    /// every signal stops the handler search here.
    pub(crate) fn push_internal_condition_case(&mut self, handlers: InternalHandlers) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.push(ActiveHandler::Internal(handlers));
        start
    }

    /// eval.c:push_handler_nosignal of a native record: the count of
    /// registrations, the record's place among them (`HandlerWalk'), and
    /// a search's memo let go, as a registration's push lets it go.
    pub(crate) fn note_native_handler_push(&mut self) -> usize {
        self.handler_generation += 1;
        self.active_handlers.len()
    }

    pub(crate) fn push_module_handler(&mut self) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.push(ActiveHandler::Module);
        start
    }

    pub fn pop_handler_bindings(&mut self, start: usize) {
        self.active_handlers.truncate(start);
    }

    /// The `error-conditions' of CONDITION, or empty when undefined.
    /// CONDITION's `error-conditions', the symbols of the property's
    /// list in order (none for a circular or dotted list), read in place:
    /// a signal's handler walk asks for them each time.
    pub(crate) fn error_condition_names(&mut self, condition: &str) -> ConditionNames {
        match SymbolName::find(condition) {
            Some(symbol) => self.error_condition_names_of(&symbol),
            None => ConditionNames::new(),
        }
    }

    /// CONDITION's `error-conditions' (Fget of the property's Qsymbol).
    pub(crate) fn error_condition_names_of(&mut self, condition: &SymbolName) -> ConditionNames {
        let mut names = ConditionNames::new();
        let Some(value) = symbol_key!("error-conditions")
            .with(|property| self.get_symbol_property_of(condition, property))
        else {
            return names;
        };
        let mut push = |item: Value| match item.kind() {
            Kind::Symbol(name) => names.push(name),
            Kind::Nil => names.push(crate::lisp::types::SymbolName::nil()),
            Kind::T => names.push(crate::lisp::types::SymbolName::t()),
            _ => {}
        };
        if matches!(value.kind(), Kind::Vector(_)) {
            // A vector reads as `to_vec' gives it, marker first.
            value.to_vec().into_iter().flatten().for_each(push);
            return names;
        }
        if value
            .visit_list_elements(|item| {
                push(item);
                Ok(())
            })
            .is_err()
        {
            return ConditionNames::new();
        }
        names
    }

    /// find_handler_clause for one clause's condition HEAD: `t', or a
    /// symbol `memq' (EQ) in CONDITION_LIST, the signaled symbol's
    /// `error-conditions'; a list of them matches by any element, walked
    /// as FOR_EACH_TAIL's CONSP loop walks it.
    pub(crate) fn clause_head_matches(head: &Value, condition_list: &[SymbolName]) -> bool {
        let element_matches = |element: Value| match element.kind() {
            Kind::T => true,
            Kind::Symbol(symbol) => condition_list.contains(&symbol),
            Kind::Nil => condition_list.contains(&crate::lisp::types::SymbolName::nil()),
            _ => false,
        };
        let mut tail = *head;
        if !tail.is_cons() {
            return element_matches(tail);
        }
        while let Some(cell) = tail.cons_ref() {
            if element_matches(cell.car.get()) {
                return true;
            }
            tail = cell.cdr.get();
        }
        false
    }

    /// Whether an active `condition-case'/`handler-bind' frame would catch
    /// an error of this condition type.  The EMAXX_TRACE_LOAD_ERRORS
    /// diagnostic consults this: an error a live handler is about to
    /// absorb is invisible in GNU, so the trace must stay silent for it
    /// too and speak only for errors that will reach the toplevel report.
    pub(crate) fn some_active_handler_matches(&mut self, error: &LispError) -> bool {
        if matches!(
            error.kind(),
            LispErrorKind::Throw(_, _) | LispErrorKind::Terminate(_)
        ) {
            return true;
        }
        let condition_list = self.error_condition_names_of(&error.condition_symbol());
        let mut walk = HandlerWalk::new(
            self.active_handlers.len(),
            crate::lisp::native_comp::NativeHandlers::of(self),
        );
        while let Some(unit) = walk.search_step(&self.active_handlers) {
            let matches = match unit {
                HandlerUnit::Native(record) => {
                    record.is_condition_case()
                        && Self::clause_head_matches(&record.tag(), &condition_list)
                }
                HandlerUnit::Registration(_, entry) => match entry {
                    ActiveHandler::Module | ActiveHandler::Internal(_) => true,
                    ActiveHandler::Case(heads) => heads
                        .iter()
                        .any(|head| Self::clause_head_matches(head, &condition_list)),
                    ActiveHandler::Bind(conditions, _, _) => {
                        Self::clause_head_matches(conditions, &condition_list)
                    }
                    ActiveHandler::Skip(_) | ActiveHandler::Catch(_) => false,
                },
            };
            if matches {
                return true;
            }
        }
        false
    }

    /// ERROR's search of the handlers (see `HandlerSearch'): the error's
    /// condition names and each entry's match, once per signal.
    fn handler_search(
        &mut self,
        error: &LispError,
        native: crate::lisp::native_comp::NativeHandlers,
    ) -> HandlerSearch {
        let error_symbol = error.condition_symbol();
        let identity = error.identity();
        let condition = error_symbol.identity_ptr();
        let collections = crate::lisp::types::gcs_done();
        let depth = self.active_handlers.len();
        // A search is kept only while there is no native record: native
        // code pops its records with no registration to count.
        let registrations_alone = native.top().is_none();
        if registrations_alone
            && let Some(memo) = self.handler_search_memo
            && memo.error == identity
            && memo.condition == condition
            && memo.generation == self.handler_generation
            && memo.collections == collections
            && memo.decisive.is_none_or(|index| index < depth)
        {
            return memo;
        }
        let condition_list = self.error_condition_names_of(&error_symbol);
        // With no native record, the registrations alone are the list.
        let decisive = if registrations_alone {
            Self::decisive_unit(
                handler_search_order(&self.active_handlers)
                    .map(|(index, entry)| HandlerUnit::Registration(index, entry)),
                &condition_list,
            )
        } else {
            let mut walk = HandlerWalk::new(depth, native);
            Self::decisive_unit(
                std::iter::from_fn(|| walk.search_step(&self.active_handlers)),
                &condition_list,
            )
        };
        let search = HandlerSearch {
            error: identity,
            condition,
            generation: self.handler_generation,
            collections,
            decisive,
        };
        self.handler_search_memo = registrations_alone.then_some(search);
        search
    }

    /// `handler_search's walk of UNITS: the innermost module boundary or
    /// matching entry when it is a registration, the walk stopping at the
    /// innermost matching `condition-case'.
    #[inline(always)]
    fn decisive_unit<'a>(
        units: impl Iterator<Item = HandlerUnit<'a>>,
        condition_list: &[SymbolName],
    ) -> Option<usize> {
        let mut decisive = None;
        for unit in units {
            let (matches, catching) = match unit {
                // A native record that matches is a condition-case: the
                // search stops there, and no handler-bind is decisive.
                HandlerUnit::Native(record) => {
                    let catches = record.is_condition_case()
                        && Self::clause_head_matches(&record.tag(), condition_list);
                    (catches, catches)
                }
                HandlerUnit::Registration(_, entry) => match entry {
                    ActiveHandler::Module => (true, false),
                    ActiveHandler::Internal(_) => (true, true),
                    ActiveHandler::Case(heads) => {
                        let catches = heads
                            .iter()
                            .any(|head| Self::clause_head_matches(head, condition_list));
                        (catches, catches)
                    }
                    ActiveHandler::Bind(conditions, _, _) => {
                        (Self::clause_head_matches(conditions, condition_list), false)
                    }
                    ActiveHandler::Skip(_) | ActiveHandler::Catch(_) => (false, false),
                },
            };
            if matches && decisive.is_none() {
                decisive = Some(match unit {
                    HandlerUnit::Registration(index, _) => Some(index),
                    HandlerUnit::Native(_) => None,
                });
            }
            if catching {
                break;
            }
        }
        decisive.flatten()
    }

    /// eval.c:signal_or_quit's work for a signal, done once
    /// (`LispError::signaled') where the signal first reaches a frame
    /// boundary or a catch, the handlers it met still active:
    /// `signal-hook-function', the `handler-bind' handlers the search
    /// meets before the catching clause (`dispatch_handler_bindings'), and
    /// the debugger when that clause lets it in (`signal_debugger').  A
    /// signal or throw out of any of them leaves in place of this one.
    pub(crate) fn signal_or_quit(&mut self, error: LispError, env: &mut Env) -> LispError {
        self.signal_or_quit_entering(error, env).0
    }

    /// `signal_or_quit', with whether the debugger was entered for the
    /// signal (signal_or_quit's `debugger_called', which continues a quit).
    pub(crate) fn signal_or_quit_entering(
        &mut self,
        mut error: LispError,
        env: &mut Env,
    ) -> (LispError, bool) {
        // A signal inside a `handler-bind' handler is a signal of its
        // own, its search skipping the handler's form and the entries
        // between it and the first signal (`ActiveHandler::Skip').
        if error.signaled()
            || matches!(
                error.kind(),
                LispErrorKind::Throw(_, _) | LispErrorKind::Terminate(_)
            )
        {
            return (error, false);
        }
        error.mark_signaled();
        // `if (! NILP (Vsignal_hook_function) && !oom)': edebug's hook,
        // with room for it on the stack.
        let hook = self
            .symbol_value_key(cached_symbol!("signal-hook-function"))
            .unwrap_or(Value::Nil);
        // A nil ERROR-SYMBOL is the memory-full form (`oom'): no hook, and
        // no signaling function.
        let oom = error.signal_form() == crate::lisp::types::SignalForm::NilSymbol;
        if !hook.is_nil() && !oom {
            // call2 (Vsignal_hook_function, error_symbol, data): the
            // arguments `signal' was given.
            let object = super::error_condition_value(&error);
            let (symbol, data) = match (error.signal_form(), object.cons_ref()) {
                (crate::lisp::types::SignalForm::Cons, Some(cell)) => {
                    (cell.car.get(), cell.cdr.get())
                }
                _ => (object, Value::Nil),
            };
            let result = self.with_lisp_stack_roots(&object, |interp| {
                interp.with_ensured_room(20, |interp| {
                    interp.call_function_value(hook, None, &[symbol, data], env)
                })
            });
            if let Err(next) = result {
                return (next, false);
            }
        }
        // Remember from where signal was called: the frame below the
        // innermost (`signal''s own), or below `error''s when that called
        // `signal'.
        self.signaling_function = if oom {
            Value::Nil
        } else {
            let mut frames = self.backtrace_frames.iter().rev().skip(1);
            let mut frame = frames.next();
            if frame.is_some_and(|frame| frame.function_snapshot().is_key(symbol_key!("error"))) {
                frame = frames.next();
            }
            frame.map_or(Value::Nil, |frame| frame.function_snapshot())
        };
        let identity = error.identity();
        // The running thread's native records, read once for the walks
        // below: a handler they run leaves the list as it found it.
        let native = crate::lisp::native_comp::NativeHandlers::of(self);
        let mut error = match self.dispatch_handler_bindings(error, native, env) {
            Err(error) => error,
            Ok(_) => unreachable!("handler-bind handlers return to signal"),
        };
        // A handler's throw or `kill-emacs' leaves signal_or_quit at once,
        // as its longjmp does, and a handler's own signal was settled as
        // its own.
        if matches!(
            error.kind(),
            LispErrorKind::Throw(_, _) | LispErrorKind::Terminate(_)
        ) || (error.identity() != identity && error.signaled())
        {
            return (error, false);
        }
        error.mark_signaled();
        match self.signal_debugger(&error, native, env) {
            Ok(entered) => (error, entered),
            Err(next) => (next, false),
        }
    }

    /// signal_or_quit's test of the clause that catches ERROR, then
    /// maybe_call_debugger: `debug-on-signal', no catching clause, a
    /// `debug' among its conditions, or the C core's `error' handler.
    fn signal_debugger(
        &mut self,
        error: &LispError,
        native: crate::lisp::native_comp::NativeHandlers,
        env: &mut Env,
    ) -> Result<bool, LispError> {
        let clause = self.catching_clause(error, native);
        let debug_on_signal = self
            .symbol_value_key(cached_symbol!("debug-on-signal"))
            .is_some_and(|value| value.is_truthy());
        if !debug_on_signal
            && !matches!(
                clause,
                CatchingClause::None | CatchingClause::Debug | CatchingClause::CoreError
            )
        {
            return Ok(false);
        }
        self.maybe_call_debugger(error, env)
    }

    /// The clause the handler search (signal_or_quit's loop) stops at for
    /// ERROR: the innermost condition-case clause matching it (the first
    /// of a `condition-case''s clauses), a catch-all, or none.
    fn catching_clause(
        &mut self,
        error: &LispError,
        native: crate::lisp::native_comp::NativeHandlers,
    ) -> CatchingClause {
        let error_symbol = error.condition_symbol();
        let condition_list = self.error_condition_names_of(&error_symbol);
        // With no native record, the registrations alone are the list.
        if native.top().is_none() {
            return Self::catching_unit(
                handler_search_order(&self.active_handlers)
                    .map(|(index, entry)| HandlerUnit::Registration(index, entry)),
                &condition_list,
            );
        }
        let mut walk = HandlerWalk::new(self.active_handlers.len(), native);
        Self::catching_unit(
            std::iter::from_fn(|| walk.search_step(&self.active_handlers)),
            &condition_list,
        )
    }

    /// `catching_clause's walk of UNITS.
    #[inline(always)]
    fn catching_unit<'a>(
        units: impl Iterator<Item = HandlerUnit<'a>>,
        condition_list: &[SymbolName],
    ) -> CatchingClause {
        // The clause HEAD that names the condition: `debug' among its
        // conditions lets the debugger in.
        let clause = |head: &Value| {
            let debug = head.to_vec().is_ok_and(|items| {
                items.iter().any(|item| {
                    item.symbol_cell()
                        .is_some_and(|symbol| symbol.is(symbol_key!("debug")))
                })
            });
            if debug {
                CatchingClause::Debug
            } else {
                CatchingClause::All
            }
        };
        for unit in units {
            let entry = match unit {
                HandlerUnit::Native(record) => {
                    let head = record.tag();
                    if record.is_condition_case()
                        && Self::clause_head_matches(&head, condition_list)
                    {
                        return clause(&head);
                    }
                    continue;
                }
                HandlerUnit::Registration(_, entry) => entry,
            };
            match entry {
                ActiveHandler::Module => return CatchingClause::All,
                ActiveHandler::Internal(InternalHandlers::All) => return CatchingClause::All,
                ActiveHandler::Internal(InternalHandlers::Error) => {
                    return CatchingClause::CoreError;
                }
                ActiveHandler::Case(heads) => {
                    if let Some(head) = heads
                        .iter()
                        .find(|head| Self::clause_head_matches(head, condition_list))
                    {
                        return clause(head);
                    }
                }
                ActiveHandler::Bind(..) | ActiveHandler::Skip(_) | ActiveHandler::Catch(_) => {}
            }
        }
        CatchingClause::None
    }

    /// eval.c:maybe_call_debugger: the debugger entered with (error ERROR)
    /// when `inhibit-debugger' is nil, `debug-on-quit' (for a quit) or
    /// `debug-on-error' wants this signal (wants_debugger), it is not one
    /// of `debug-ignored-errors' (skip_debugger), and no debugger was
    /// entered since the last input event.  Whether it was entered.
    fn maybe_call_debugger(&mut self, error: &LispError, env: &mut Env) -> Result<bool, LispError> {
        if self
            .symbol_value_key(symbol_key!("inhibit-debugger"))
            .is_some_and(|value| value.is_truthy())
        {
            return Ok(false);
        }
        let object = super::error_condition_value(error);
        let error_symbol = error.condition_symbol();
        let conditions = self.error_condition_names_of(&error_symbol);
        let quit = error_symbol.is(symbol_key!("quit"))
            || conditions.iter().any(|name| name.is(symbol_key!("quit")));
        let wanted = if quit {
            self.symbol_value_key(cached_symbol!("debug-on-quit"))
                .is_some_and(|value| value.is_truthy())
        } else {
            let list = self
                .symbol_value_key(cached_symbol!("debug-on-error"))
                .unwrap_or(Value::Nil);
            wants_debugger(list, &conditions)
        };
        if !wanted {
            return Ok(false);
        }
        // signal_or_quit's CONDITIONS, the list itself: skip_debugger
        // walks it after Ferror_message_string's Lisp, a stack word that
        // keeps it and its symbols.
        let conditions = symbol_key!("error-conditions")
            .with(|property| self.get_symbol_property_of(&error_symbol, property))
            .unwrap_or(Value::Nil);
        if self.skip_debugger(conditions, object, env)? {
            return Ok(false);
        }
        let integer = |interp: &mut Self, name: &str| {
            interp
                .symbol_value(name)
                .and_then(|value| value.as_integer().ok())
                .unwrap_or(0)
        };
        let entered = integer(self, "internal-when-entered-debugger");
        let events = integer(self, "num-nonmacro-input-events");
        if entered >= events {
            return Ok(false);
        }
        self.call_debugger(Value::list([Value::symbol("error"), object]), env)?;
        Ok(true)
    }

    /// eval.c:skip_debugger: whether `debug-ignored-errors' names one of
    /// the list CONDITIONS or holds a regexp matching the error's message.
    fn skip_debugger(
        &mut self,
        conditions: Value,
        object: Value,
        env: &mut Env,
    ) -> Result<bool, LispError> {
        let ignored = self
            .symbol_value_key(cached_symbol!("debug-ignored-errors"))
            .unwrap_or(Value::Nil);
        let mut message = None;
        let mut tail = ignored;
        while let Some(cell) = tail.cons_ref() {
            let item = cell.car.get();
            tail = cell.cdr.get();
            if item.is_string() {
                let message = match message {
                    Some(message) => message,
                    None => {
                        let string = crate::lisp::primitives::call(
                            self,
                            "error-message-string",
                            &[object],
                            env,
                        )?;
                        message = Some(string);
                        string
                    }
                };
                if crate::lisp::primitives::fast_string_match(
                    self, env, &item, &message, None, false,
                )?
                .is_some()
                {
                    return Ok(true);
                }
            } else {
                let mut contail = conditions;
                while let Some(cell) = contail.cons_ref() {
                    if crate::lisp::types::eq(item, cell.car.get()) {
                        return Ok(true);
                    }
                    contail = cell.cdr.get();
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn dispatch_handler_bindings(
        &mut self,
        error: LispError,
        native: crate::lisp::native_comp::NativeHandlers,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if matches!(
            error.kind(),
            LispErrorKind::Terminate(_) | LispErrorKind::Throw(_, _)
        ) {
            return Err(error);
        }
        if !self
            .active_handlers
            .iter()
            .any(|handler| matches!(handler, ActiveHandler::Bind(..)))
        {
            return Err(error);
        }
        // The search up to the first handler it would call, in place and
        // once per signal: most signals meet their `condition-case' first,
        // and then neither the stack's copy nor the handlers' argument is
        // made.
        let Some(innermost) = self
            .handler_search(&error, native)
            .decisive
            .filter(|&index| matches!(self.active_handlers[index], ActiveHandler::Bind(..)))
        else {
            return Err(error);
        };
        let error_symbol = error.condition_symbol();
        let condition_list = self.error_condition_names_of(&error_symbol);
        let error_value = error_condition_value(&error);
        let mut handled = false;
        // signal_or_quit walks the live handler list: a handler pushes and
        // pops only above the entry the walk is at, so the entries below
        // stay as they were, the native records among them, and no copy is
        // made (a handler signaling again in each nested call costs a
        // stack, not a copy a level).
        let mut walk = HandlerWalk::new(self.active_handlers.len(), native);
        while let Some(unit) = walk.search_step(&self.active_handlers) {
            let (index, entry) = match unit {
                // A native condition-case that names the condition handles
                // the error itself, as a registered one does below.
                HandlerUnit::Native(record) => {
                    if record.place() <= innermost
                        && record.is_condition_case()
                        && Self::clause_head_matches(&record.tag(), &condition_list)
                    {
                        break;
                    }
                    continue;
                }
                HandlerUnit::Registration(index, entry) => (index, entry),
            };
            if index > innermost {
                continue;
            }
            let entry = entry.clone();
            match &entry {
                ActiveHandler::Module | ActiveHandler::Internal(_) => break,
                ActiveHandler::Skip(_) => unreachable!("the search passes over its markers"),
                ActiveHandler::Catch(_) => {}
                // A matching `condition-case' between the signal point and
                // any outer `handler-bind' handles the error itself; stop
                // searching like GNU's signal_or_quit.
                ActiveHandler::Case(heads) => {
                    if heads
                        .iter()
                        .any(|head| Self::clause_head_matches(head, &condition_list))
                    {
                        break;
                    }
                }
                ActiveHandler::Bind(conditions, handler, below) => {
                    if !Self::clause_head_matches(conditions, &condition_list) {
                        continue;
                    }
                    // signal_or_quit's HANDLER_BIND case: a SKIP_CONDITIONS
                    // entry for `skip + h->bytecode_dest', and
                    // max_ensure_room (20) for the handler, both given back
                    // by its unbind_to (so that a handler for
                    // `excessive-lisp-nesting' runs).  SKIP counts the
                    // loop's steps to the handler, a marker passed on the
                    // way one step whatever it covered, so the entries the
                    // new marker covers are the handler's form and those
                    // between it and the signal only when the walk met no
                    // marker; else fewer, and the search sees the rest
                    // again, as GNU's does.
                    // The entries are counted as signal_or_quit's loop
                    // counts them, the native records among them, and
                    // FORM_START is the units below the ones covered.
                    let skip = handler_search_steps(&self.active_handlers, native, index);
                    let units = self.active_handlers.len() + native.len();
                    let covered = (skip + *below as usize + 1).min(units);
                    let form_start = units - covered;
                    let handler = *handler;
                    let marker = self.push_skip_conditions(covered);
                    let mut call = |interp: &mut Self| {
                        interp.with_ensured_room(20, |interp| {
                            interp
                                .call_function_value(
                                    handler,
                                    None,
                                    std::slice::from_ref(&error_value),
                                    env,
                                )
                                // The handler's own signal is searched with
                                // the marker in place, wherever it settles.
                                .map_err(|next| interp.signal_or_quit(next, env))
                        })
                    };
                    // signal_or_quit's CONDITIONS, the error symbol's
                    // `error-conditions' list in a frame word, is read by
                    // the walk after each handler's Lisp; past eight the
                    // names are on the heap, and are kept as roots across
                    // the handler.
                    let result = if condition_list.spilled() {
                        let roots: Vec<Value> = condition_list
                            .iter()
                            .map(|name| Value::Symbol(*name))
                            .collect();
                        self.with_lisp_stack_roots(&roots, call)
                    } else {
                        call(self)
                    };
                    self.pop_handler_bindings(marker);
                    match result {
                        Ok(_) => handled = true,
                        Err(mut next) => {
                            // A signal out of the handler was searched past
                            // the skipped entries: the `condition-case's
                            // between the first signal and the form, which
                            // it now unwinds through, are not its catcher.
                            if !matches!(
                                next.kind(),
                                LispErrorKind::Throw(_, _) | LispErrorKind::Terminate(_)
                            ) {
                                next.skip_entries_from(form_start);
                            }
                            return Err(next);
                        }
                    }
                }
            }
        }
        if handled {
            Err(LispError::SignalValue(error_value))
        } else {
            Err(error)
        }
    }

    /// editfns.c:labeled_restrictions_peek_label: BUFFER_ID's innermost
    /// labeled restriction's label, Some(None) for the outermost
    /// restriction (Qoutermost_restriction); None for a buffer with none,
    /// or a killed one.
    fn labeled_restrictions_peek(&self, buffer_id: u64) -> Option<Option<Value>> {
        if !self.has_buffer_id(buffer_id) {
            return None;
        }
        self.labeled_restrictions
            .iter()
            .rev()
            .find(|restriction| restriction.buffer_id == buffer_id)
            .map(|restriction| restriction.label)
    }

    /// EQ (labeled_restrictions_peek_label (BUFFER_ID), LABEL): lisp.h's EQ,
    /// under which a symbol with position is its symbol while
    /// symbols-with-pos-enabled.  The outermost restriction's label is the
    /// uninterned Qoutermost_restriction, which no LABEL is.
    pub(crate) fn labeled_restriction_label_is(&self, buffer_id: u64, label: Value) -> bool {
        match self.labeled_restrictions_peek(buffer_id) {
            None => crate::lisp::primitives::lisp_eq(self, &Value::Nil, &label),
            Some(None) => false,
            Some(Some(innermost)) => crate::lisp::primitives::lisp_eq(self, &innermost, &label),
        }
    }

    /// BUFFER_ID's innermost labeled restriction where its label is not
    /// nil (a nil label is no labeled restriction to the callers of
    /// labeled_restrictions_peek_label): the label (None for the outermost
    /// restriction, the bounds current when the first was entered) and
    /// labeled_restrictions_get_bound's bounds.
    pub(crate) fn innermost_labeled_restriction(
        &self,
        buffer_id: u64,
    ) -> Option<(Option<Value>, usize, usize)> {
        let label = self.labeled_restrictions_peek(buffer_id)?;
        if label.is_some_and(|label| label.is_nil()) {
            return None;
        }
        let restriction = self
            .labeled_restrictions
            .iter()
            .rev()
            .find(|restriction| restriction.buffer_id == buffer_id)?;
        Some((
            label,
            self.marker_position(restriction.beg_marker_id)?,
            self.marker_position(restriction.end_marker_id)?,
        ))
    }

    /// editfns.c:labeled_restrictions_pop: BUFFER_ID's innermost labeled
    /// restriction removed, all of them once it is the outermost one.
    pub(crate) fn pop_labeled_restriction(&mut self, buffer_id: u64) {
        let Some(top) = self
            .labeled_restrictions
            .iter()
            .rposition(|restriction| restriction.buffer_id == buffer_id)
        else {
            return;
        };
        if self.labeled_restrictions[top].label.is_none() {
            self.labeled_restrictions
                .retain(|restriction| restriction.buffer_id != buffer_id);
        } else {
            self.labeled_restrictions.remove(top);
        }
    }

    pub(crate) fn labeled_restrictions_snapshot(&self, buffer_id: u64) -> Vec<LabeledRestriction> {
        self.labeled_restrictions
            .iter()
            .filter(|restriction| restriction.buffer_id == buffer_id)
            .cloned()
            .collect()
    }

    pub(crate) fn restore_labeled_restrictions(
        &mut self,
        buffer_id: u64,
        snapshot: Vec<LabeledRestriction>,
    ) {
        self.labeled_restrictions
            .retain(|restriction| restriction.buffer_id != buffer_id);
        self.labeled_restrictions.extend(snapshot);
    }

    pub(crate) fn push_labeled_restriction(
        &mut self,
        buffer_id: u64,
        label: Value,
        start: usize,
        end: usize,
        outermost: (usize, usize),
    ) -> Result<(), LispError> {
        // NILP (labeled_restrictions_peek_label (buf)): the outermost
        // restriction first.
        if self.innermost_labeled_restriction(buffer_id).is_none() {
            let (beg_marker_id, end_marker_id) =
                self.labeled_restriction_markers(buffer_id, outermost.0, outermost.1)?;
            self.labeled_restrictions.push(LabeledRestriction {
                buffer_id,
                label: None,
                beg_marker_id,
                end_marker_id,
            });
        }
        let (beg_marker_id, end_marker_id) =
            self.labeled_restriction_markers(buffer_id, start, end)?;
        self.labeled_restrictions.push(LabeledRestriction {
            buffer_id,
            label: Some(label),
            beg_marker_id,
            end_marker_id,
        });
        Ok(())
    }

    fn labeled_restriction_markers(
        &mut self,
        buffer_id: u64,
        start: usize,
        end: usize,
    ) -> Result<(crate::lisp::types::MarkerRef, crate::lisp::types::MarkerRef), LispError> {
        let Kind::Marker(beg_marker_id) = self.make_marker().kind() else {
            unreachable!("make_marker returns a marker")
        };
        let Kind::Marker(end_marker_id) = self.make_marker().kind() else {
            unreachable!("make_marker returns a marker")
        };
        self.set_marker(beg_marker_id, Some(start), Some(buffer_id))?;
        self.set_marker(end_marker_id, Some(end), Some(buffer_id))?;
        // editfns.c's Finternal__labeled_narrow_to_region records
        // `point-min-marker' and `point-max-marker': plain markers, so an
        // insertion at the end bound falls outside the restriction.  (Only
        // save_restriction_save's end marker has insertion type t.)
        Ok((beg_marker_id, end_marker_id))
    }
}

/// lisp.h's FOR_EACH_TAIL_INTERNAL cycle detection (Brent's algorithm):
/// the tortoise is moved to the current cell at every power-of-two step
/// count, and a tail that is `eq' to it closes a cycle.
struct Brent {
    tortoise: Value,
    power: usize,
    steps: usize,
}

impl Brent {
    fn new(head: &Value) -> Self {
        Self {
            tortoise: *head,
            power: 2,
            steps: 0,
        }
    }

    /// Note one step to TAIL; true when TAIL is the tortoise's cell.
    fn cycle(&mut self, tail: &Value) -> bool {
        self.steps += 1;
        if let (Kind::Cons(a), Kind::Cons(b)) = (tail.kind(), self.tortoise.kind())
            && crate::lisp::types::SharedCons::ptr_eq(&a, &b)
        {
            return true;
        }
        if self.steps == self.power {
            self.tortoise = *tail;
            self.power <<= 1;
            self.steps = 0;
        }
        false
    }
}

/// buffer.c init_buffer_once's buffer_defaults slots of the always-local
/// per-buffer variables no global binding stands for: data.c
/// default_value reads per_buffer_default, not the current buffer's.
/// (`mode-name' is nil there: reset_buffer_local_variables runs on
/// buffer_defaults before QSFundamental is made.)
fn buffer_defaults_value(name: &str) -> Option<Value> {
    match name {
        "buffer-file-name"
        | "default-directory"
        | "buffer-backed-up"
        | "buffer-auto-save-file-name"
        | "buffer-read-only"
        | "local-minor-modes"
        | "mode-name"
        | "buffer-undo-list"
        | "mark-active"
        | "buffer-file-format"
        | "point-before-scroll"
        | "buffer-file-truename"
        | "buffer-display-time" => Some(Value::Nil),
        "buffer-saved-size" | "buffer-display-count" => Some(Value::Integer(0)),
        "major-mode" => Some(Value::symbol("fundamental-mode")),
        "enable-multibyte-characters"
        | "buffer-auto-save-file-format"
        | "buffer-invisibility-spec" => Some(Value::T),
        _ => None,
    }
}

/// The always-local slots Emaxx keeps on the buffer record rather than as
/// a cell in each buffer's local bindings.
#[derive(Clone, Copy)]
enum BufferFieldSlot {
    FileName,
    FileTruename,
    MarkActive,
    Multibyte,
    UndoList,
}

/// BVAR (BUFFER, SLOT) of a slot held as a Buffer field.
fn buffer_field_of(buffer: &crate::buffer::Buffer, slot: BufferFieldSlot) -> Value {
    match slot {
        BufferFieldSlot::FileName => buffer.file_name(),
        BufferFieldSlot::FileTruename => buffer.file_truename(),
        BufferFieldSlot::MarkActive => buffer.mark_active_value(),
        BufferFieldSlot::Multibyte => {
            if buffer.is_multibyte() {
                Value::T
            } else {
                Value::Nil
            }
        }
        BufferFieldSlot::UndoList => buffer.undo_list(),
    }
}

/// The buffer-record field SYMBOL's slot is held in, by its symbol.
fn buffer_field_slot(symbol: &SymbolName) -> Option<BufferFieldSlot> {
    if symbol.is(symbol_key!("buffer-file-name")) {
        Some(BufferFieldSlot::FileName)
    } else if symbol.is(cached_symbol!("buffer-file-truename")) {
        Some(BufferFieldSlot::FileTruename)
    } else if symbol.is(cached_symbol!("mark-active")) {
        Some(BufferFieldSlot::MarkActive)
    } else if symbol.is(cached_symbol!("enable-multibyte-characters")) {
        Some(BufferFieldSlot::Multibyte)
    } else if symbol.is(symbol_key!("buffer-undo-list")) {
        Some(BufferFieldSlot::UndoList)
    } else {
        None
    }
}

/// What the handler search stops at for a signal (`catching_clause').
enum CatchingClause {
    /// No handler catches it.
    None,
    /// A clause that keeps the debugger out: a condition-case clause with
    /// no `debug', the C core's catch-all t, a module boundary.
    All,
    /// A condition-case clause whose conditions include `debug'.
    Debug,
    /// The C core's internal_condition_case with `error'.
    CoreError,
}

/// eval.c:wants_debugger: LIST non-nil and no list, or a list holding one
/// of CONDITIONS.
fn wants_debugger(list: Value, conditions: &[SymbolName]) -> bool {
    if list.is_nil() {
        return false;
    }
    if !list.is_cons() {
        return true;
    }
    conditions.iter().any(|condition| {
        let mut tail = list;
        while let Some(cell) = tail.cons_ref() {
            if cell.car.get().symbol_cell() == Some(*condition) {
                return true;
            }
            tail = cell.cdr.get();
        }
        false
    })
}

/// buffer.c's DEFVAR_PER_BUFFER predicates other than nil, by variable.
fn per_buffer_predicate(name: &str) -> Option<crate::lisp::types::symbols::SymbolKey> {
    Some(match name {
        "major-mode" => symbol_key!("symbolp"),
        "fill-column"
        | "left-margin"
        | "tab-width"
        | "buffer-saved-size"
        | "left-margin-width"
        | "right-margin-width"
        | "left-fringe-width"
        | "right-fringe-width"
        | "scroll-bar-width"
        | "scroll-bar-height"
        | "buffer-display-count" => symbol_key!("integerp"),
        "default-directory"
        | "buffer-file-name"
        | "buffer-file-truename"
        | "buffer-auto-save-file-name" => symbol_key!("stringp"),
        "overwrite-mode" => symbol_key!("overwrite-mode"),
        "vertical-scroll-bar" => symbol_key!("vertical-scroll-bar"),
        "scroll-up-aggressively" | "scroll-down-aggressively" => symbol_key!("fraction"),
        "line-spacing" => symbol_key!("numberp"),
        _ => return None,
    })
}

/// data.c:wrong_choice: (error "One of A, B or C should be specified" WRONG).
fn wrong_choice(
    interp: &mut Interpreter,
    choice: Value,
    wrong: Value,
    env: &mut Env,
) -> Result<LispError, LispError> {
    let mut message = String::from("One of ");
    let mut tail = choice;
    while let Some((item, rest)) = tail.cons_values() {
        let name = crate::lisp::primitives::call(interp, "symbol-name", &[item], env)?;
        if let Some(text) = crate::lisp::primitives::string_like(&name) {
            message.push_str(&text.text);
        }
        message.push_str(if rest.is_nil() {
            " should be specified"
        } else if rest.cons_values().is_some_and(|(_, after)| after.is_nil()) {
            " or "
        } else {
            ", "
        });
        tail = rest;
    }
    Ok(LispError::SignalValue(Value::list([
        Value::symbol("error"),
        Value::string(&message),
        wrong,
    ])))
}

/// data.c:set_symbol_trapped_write's refusal: a constant's writes
/// (SYMBOL_NOWRITE) cannot be trapped or untrapped.
fn set_symbol_trapped_write(symbol: &SymbolName) -> Result<(), LispError> {
    if symbol.cell().is_constant() {
        return Err(LispError::SignalValue(Value::list([
            Value::symbol("trapping-constant"),
            Value::Symbol(*symbol),
        ])));
    }
    Ok(())
}

/// The OPERATION notify_variable_watchers passes, data.c's Qlet, Qunlet,
/// Qset, Qmakunbound or Qdefvaralias, without interning its name.
fn watcher_operation(action: &str) -> Value {
    let key = match action {
        "set" => symbol_key!("set"),
        "let" => symbol_key!("let"),
        "unlet" => symbol_key!("unlet"),
        "makunbound" => symbol_key!("makunbound"),
        "defvaralias" => symbol_key!("defvaralias"),
        other => return Value::symbol(other),
    };
    Value::Symbol(key.with(Clone::clone))
}

/// signal_or_quit's `skip' when its walk of ACTIVE and NATIVE's records
/// reaches the registration at TARGET: the loop's steps before it, each
/// entry it looks at one and each SKIP_CONDITIONS marker one, the entries
/// the marker covers none.
fn handler_search_steps(
    active: &[ActiveHandler],
    native: crate::lisp::native_comp::NativeHandlers,
    target: usize,
) -> usize {
    let mut steps = 0;
    let mut walk = HandlerWalk::new(active.len(), native);
    while walk.above(target) {
        if let Some(HandlerUnit::Registration(_, ActiveHandler::Skip(count))) = walk.step(active) {
            walk.skip(active, *count);
        }
        steps += 1;
    }
    steps
}

/// signal_or_quit's walk of the handler list when it holds no native
/// record: ACTIVE from the innermost entry outward, the entries a
/// SKIP_CONDITIONS marker (`ActiveHandler::Skip') covers passed over.
fn handler_search_order(
    active: &[ActiveHandler],
) -> impl Iterator<Item = (usize, &ActiveHandler)> + '_ {
    let mut next = active.len();
    std::iter::from_fn(move || {
        while next > 0 {
            next -= 1;
            match &active[next] {
                ActiveHandler::Skip(count) => next = next.saturating_sub(*count),
                entry => return Some((next, entry)),
            }
        }
        None
    })
}

/// One entry of eval.c's handlerlist, which Emaxx keeps in two places:
/// the interpreter's registrations (`active_handlers'), an index of
/// theirs and the entry, and the native handler list's records
/// (`NativeHandlers').
#[derive(Clone, Copy)]
pub(crate) enum HandlerUnit<'a> {
    Registration(usize, &'a ActiveHandler),
    Native(crate::lisp::native_comp::NativeHandlerRecord),
}

/// signal_or_quit's walk of handlerlist from the innermost entry
/// outward, over both: a native record of place P lies above the
/// registration at P - 1 and below the one at P (its place is the count
/// of registrations at its push, which outlive it, and a callee's are
/// gone before native code pushes again).  It holds no borrow of the
/// registrations: a handler-bind handler runs between two steps, pushing
/// and popping above the point reached, which leaves the rest in place.
#[derive(Clone, Copy)]
pub(crate) struct HandlerWalk {
    /// The registrations not yet passed, those below this index.
    next: usize,
    /// The next native record.
    record: Option<crate::lisp::native_comp::NativeHandlerRecord>,
}

impl HandlerWalk {
    pub(crate) fn new(
        registrations: usize,
        native: crate::lisp::native_comp::NativeHandlers,
    ) -> Self {
        Self {
            next: registrations,
            record: native.top(),
        }
    }

    /// The next entry of ACTIVE's walk, a SKIP_CONDITIONS marker as any
    /// other.
    fn step<'a>(&mut self, active: &'a [ActiveHandler]) -> Option<HandlerUnit<'a>> {
        if let Some(record) = self.record
            && record.place() >= self.next
        {
            self.record = record.next();
            return Some(HandlerUnit::Native(record));
        }
        let index = self.next.checked_sub(1)?;
        self.next = index;
        Some(HandlerUnit::Registration(index, active.get(index)?))
    }

    /// Whether the next entry lies above the registration at INDEX.
    fn above(&self, index: usize) -> bool {
        match self.record {
            Some(record) if record.place() >= self.next => record.place() > index,
            _ => self.next > index + 1,
        }
    }

    /// signal_or_quit's SKIP_CONDITIONS case: the COUNT entries below
    /// the marker passed over.
    fn skip(&mut self, active: &[ActiveHandler], count: usize) {
        for _ in 0..count {
            if self.step(active).is_none() {
                break;
            }
        }
    }

    /// The next entry of ACTIVE's walk the search considers: a marker's
    /// entries passed over (`ActiveHandler::Skip').
    pub(crate) fn search_step<'a>(
        &mut self,
        active: &'a [ActiveHandler],
    ) -> Option<HandlerUnit<'a>> {
        loop {
            match self.step(active)? {
                HandlerUnit::Registration(_, ActiveHandler::Skip(count)) => {
                    self.skip(active, *count)
                }
                unit => return Some(unit),
            }
        }
    }
}

#[cfg(test)]
mod forwarded_eval_cell_tests {
    use super::{forwarded_eval_names, forwarded_eval_symbols, is_forwarded_eval_cell};
    use crate::lisp::alloc::LispFwd;
    use crate::lisp::eval::Interpreter;
    use crate::lisp::primitives;
    use crate::lisp::types::{Env, Kind, SymbolName, Value};

    /// The address of the C variable FWD names.
    fn address(fwd: LispFwd) -> usize {
        match fwd {
            LispFwd::Counter(counter) => std::ptr::from_ref(counter) as usize,
            LispFwd::Int(variable) => variable.as_ptr() as usize,
            LispFwd::Obj(variable) => variable.as_ptr() as usize,
            LispFwd::Bool(variable) => variable.as_ptr() as usize,
            LispFwd::StaticBool(variable) => std::ptr::from_ref(variable) as usize,
        }
    }

    #[test]
    fn the_evaluators_c_variables_hold_their_symbols_values_alone() {
        // lread.c's defvar_lisp, defvar_int and defvar_bool: each symbol
        // forwards to its C variable, so a Lisp store is the variable's
        // and a C store is what Lisp reads; case-fold-search, made local
        // when set (Fmake_variable_buffer_local), keeps its default in its
        // cell and its C variable holds the current buffer's binding.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        for (name, symbol) in forwarded_eval_names().zip(forwarded_eval_symbols()) {
            let localized = interp
                .globals
                .has_flag(&symbol, crate::lisp::eval::symbol_cell_flags::LOCALIZED);
            match symbol.cell().forward() {
                Some(fwd) => {
                    assert!(!localized, "{name}");
                    let address = address(fwd);
                    assert!(
                        interp.c_variables.holds(address)
                            || address
                                == std::ptr::from_ref(interp.globals.symbols_with_pos_enabled())
                                    as usize
                            || address
                                == std::ptr::from_ref(
                                    primitives::attempt_orderly_shutdown_variable(),
                                ) as usize,
                        "{name} forwards to its editor's C variable"
                    );
                }
                None => assert!(localized, "{name} forwards to its C variable"),
            }
        }
        assert!(
            symbol_key!("case-fold-search")
                .symbol()
                .cell()
                .forward()
                .is_none()
        );
        let set = |interp: &mut Interpreter, env: &mut Env, name: &str, value: Value| {
            primitives::call(interp, "set", &[Value::symbol(name), value], env)
                .expect("a store of the C variable");
        };
        set(
            &mut interp,
            &mut env,
            "inhibit-quit",
            Value::symbol("r1-lisp"),
        );
        assert_eq!(
            interp.c_variables.inhibit_quit.get(),
            Value::symbol("r1-lisp")
        );
        interp.c_variables.inhibit_quit.set(Value::Integer(7));
        assert_eq!(interp.symbol_value("inhibit-quit"), Some(Value::Integer(7)));
        set(
            &mut interp,
            &mut env,
            "max-lisp-eval-depth",
            Value::Integer(1234),
        );
        assert_eq!(interp.max_lisp_eval_depth_value(), 1234);
        set(
            &mut interp,
            &mut env,
            "undo-inhibit-record-point",
            Value::symbol("yes"),
        );
        assert!(interp.undo_inhibit_record_point());
        assert_eq!(
            interp.symbol_value("undo-inhibit-record-point"),
            Some(Value::T)
        );
        set(&mut interp, &mut env, "case-fold-search", Value::Nil);
        assert!(!interp.case_fold_search_active());
        set(&mut interp, &mut env, "inhibit-quit", Value::Nil);
    }

    #[inline(never)]
    fn hold_a_load_path(
        interp: &mut Interpreter,
        env: &mut Env,
    ) -> crate::lisp::types::HashTableRef {
        let table = primitives::call(
            interp,
            "make-hash-table",
            &[
                Value::symbol(":test"),
                Value::symbol("eq"),
                Value::symbol(":weakness"),
                Value::symbol("key"),
            ],
            env,
        )
        .expect("a weak-key table");
        let Kind::HashTable(table) = table.kind() else {
            panic!("a hash table")
        };
        interp.set_global_binding("r1-weak-table", Value::HashTable(table));
        let path = Value::list([Value::string("/r1-held"), Value::string("qqq")]);
        let control = Value::cons(Value::Integer(0), Value::Nil);
        for (key, value) in [(path, 1), (control, 0)] {
            primitives::call(
                interp,
                "puthash",
                &[key, Value::Integer(value), Value::HashTable(table)],
                env,
            )
            .expect("a weak entry");
        }
        primitives::call(interp, "set", &[Value::symbol("load-path"), path], env)
            .expect("a store of load-path");
        table
    }

    /// The values of TABLE's entries a collection keeps: those left after
    /// one (alloc.c's sweep_weak_hash_tables drops the others).
    #[inline(never)]
    fn kept(
        interp: &mut Interpreter,
        env: &Env,
        table: crate::lisp::types::HashTableRef,
    ) -> Vec<Value> {
        crate::test_support::weak_tags_after_collection(interp, env, table)
    }

    #[test]
    fn a_load_path_held_by_its_c_variable_alone_is_a_root() {
        // lread.c:defvar_lisp staticpro's Vload_path: the list the
        // variable holds, which its symbol's cell does not (the cell
        // forwards to the variable), survives collections, and is
        // reclaimed once another list replaces it.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        let table = hold_a_load_path(&mut interp, &mut env);
        assert!(matches!(
            cached_symbol!("load-path").symbol().cell().forward(),
            Some(LispFwd::Obj(variable))
                if std::ptr::eq(variable.as_ptr(), &interp.c_variables.load_path)
        ));
        crate::lisp::alloc::clobber_stack();
        assert_eq!(kept(&mut interp, &env, table), [Value::Integer(1)]);
        for _ in 0..3 {
            primitives::call(&mut interp, "garbage-collect", &[], &mut env).expect("a collection");
        }
        let held = interp.c_variables.load_path.get();
        let texts = held
            .to_vec()
            .expect("a list")
            .iter()
            .map(|entry| primitives::string_text(entry).expect("a string"))
            .collect::<Vec<_>>();
        assert_eq!(texts, ["/r1-held", "qqq"]);
        assert_eq!(table.entries().count(), 1);
        primitives::call(
            &mut interp,
            "set",
            &[
                Value::symbol("load-path"),
                Value::list([Value::string("/r1-new")]),
            ],
            &mut env,
        )
        .expect("a store of load-path");
        crate::lisp::alloc::clobber_stack();
        assert_eq!(kept(&mut interp, &env, table), Vec::<Value>::new());
    }

    #[test]
    fn an_image_copy_forwards_to_its_own_c_variables() {
        // A copy of an editor has C variables of its own, which its own
        // symbols forward to: a store in either is that editor's alone.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        primitives::call(
            &mut interp,
            "set",
            &[
                Value::symbol("throw-on-input"),
                Value::symbol("r1-template"),
            ],
            &mut env,
        )
        .expect("a store");
        let mut copy = interp.deep_clone_image();
        let symbol = cached_symbol!("throw-on-input").symbol();
        assert!(matches!(
            symbol.cell().forward(),
            Some(LispFwd::Obj(variable))
                if std::ptr::eq(variable.as_ptr(), &copy.c_variables.throw_on_input)
        ));
        assert_eq!(
            copy.symbol_value("throw-on-input"),
            Some(Value::symbol("r1-template"))
        );
        primitives::call(
            &mut copy,
            "set",
            &[Value::symbol("throw-on-input"), Value::symbol("r1-copy")],
            &mut env,
        )
        .expect("a store in the copy");
        drop(copy);
        interp.select_symbol_owner();
        assert_eq!(
            interp.c_variables.throw_on_input.get(),
            Value::symbol("r1-template")
        );
        assert_eq!(
            interp.symbol_value("throw-on-input"),
            Some(Value::symbol("r1-template"))
        );
    }

    #[test]
    fn a_dropped_editors_symbols_keep_the_values_of_its_c_variables() {
        // The symbols of an editor can outlive it (the symbol table
        // selected last holds them): with its C variables gone, each
        // forwarded symbol holds the value its variable had.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        primitives::call(
            &mut interp,
            "set",
            &[Value::symbol("overriding-plist-environment"), Value::Nil],
            &mut env,
        )
        .expect("a store");
        interp.c_variables.inhibit_quit.set(Value::T);
        let owner = interp.globals.symbol_owner();
        drop(interp);
        for (name, value) in [
            ("inhibit-quit", Value::T),
            ("max-lisp-eval-depth", Value::Integer(1600)),
        ] {
            let symbol = owner.find_initial(name).expect("the symbol");
            assert!(symbol.cell().forward().is_none(), "{name}");
            assert_eq!(symbol.cell().value(), Some(value), "{name}");
        }
    }

    /// A second terminal with a frame of its own, the initial frame's
    /// state on it.
    fn second_terminal(
        interp: &mut Interpreter,
    ) -> (
        crate::lisp::types::TerminalRef,
        crate::lisp::types::FrameRef,
    ) {
        let id = interp.alloc_terminal_id();
        let terminal = crate::lisp::types::TerminalRef::new(
            id,
            crate::lisp::eval::terminal::TerminalState::initial(),
        );
        interp.terminals.push(terminal);
        let mut state = interp.selected_frame().borrow().clone();
        state.terminal = Some(terminal);
        let frame = crate::lisp::types::FrameRef::new(Value::string("F-r2"), state);
        (terminal, frame)
    }

    #[test]
    fn the_kboard_variables_are_the_current_kboards_fields() {
        // keyboard.c's DEFVAR_KBOARD: each symbol forwards to its field
        // (Lisp_Kboard_Objfwd's offset, in struct kboard's order) of
        // current_kboard, the selected frame's terminal's; a second
        // terminal has its own, and a let made on one kboard is undone
        // into it (specbind's where.kbd) whichever is current then.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        for (offset, name) in crate::lisp::types::symbols::KEYBOARD_VARIABLES
            .iter()
            .enumerate()
        {
            let symbol = SymbolName::intern_str(name);
            assert_eq!(symbol.cell().kboard_offset(), Some(offset), "{name}");
            assert!(symbol.cell().forward().is_none(), "{name}");
        }
        let initial = interp.terminals[0];
        assert_eq!(initial.id, 0);
        assert!(
            interp
                .c_variables
                .is_current_kboard(&initial.borrow().kboard)
        );
        let set = |interp: &mut Interpreter, env: &mut Env, value: &str| {
            primitives::call(
                interp,
                "set",
                &[Value::symbol("last-command"), Value::symbol(value)],
                env,
            )
            .expect("a store of last-command");
        };
        let last_command = crate::lisp::eval::terminal::Kboard::offset("last-command");
        set(&mut interp, &mut env, "r2-one");
        assert_eq!(
            initial.borrow().kboard.get(last_command),
            Value::symbol("r2-one")
        );
        initial
            .borrow()
            .kboard
            .set(last_command, Value::symbol("r2-c"));
        assert_eq!(
            interp.symbol_value("last-command"),
            Some(Value::symbol("r2-c"))
        );
        let first = interp.selected_frame();
        let (second, frame) = second_terminal(&mut interp);
        interp.note_selected_frame(frame);
        assert!(
            interp
                .c_variables
                .is_current_kboard(&second.borrow().kboard)
        );
        assert_eq!(interp.symbol_value("last-command"), Some(Value::Nil));
        set(&mut interp, &mut env, "r2-two");
        let count = interp
            .bind_special_dynamic("last-command", Value::symbol("r2-let"), &mut env)
            .expect("a let of last-command");
        interp.note_selected_frame(first);
        assert_eq!(
            interp.symbol_value("last-command"),
            Some(Value::symbol("r2-c"))
        );
        interp
            .restore_special_binding(count, &mut env)
            .expect("the let undone");
        assert_eq!(
            interp.symbol_value("last-command"),
            Some(Value::symbol("r2-c"))
        );
        assert_eq!(
            second.borrow().kboard.get(last_command),
            Value::symbol("r2-two")
        );
        interp.note_selected_frame(frame);
        assert_eq!(
            interp.symbol_value("last-command"),
            Some(Value::symbol("r2-two"))
        );
        interp.note_selected_frame(first);
    }

    #[inline(never)]
    fn hold_in_a_second_kboard(
        interp: &mut Interpreter,
        env: &mut Env,
    ) -> crate::lisp::types::HashTableRef {
        let table = primitives::call(
            interp,
            "make-hash-table",
            &[
                Value::symbol(":test"),
                Value::symbol("eq"),
                Value::symbol(":weakness"),
                Value::symbol("key"),
            ],
            env,
        )
        .expect("a weak-key table");
        let Kind::HashTable(table) = table.kind() else {
            panic!("a hash table")
        };
        interp.set_global_binding("r2-weak-table", Value::HashTable(table));
        let held = Value::cons(Value::Integer(2), Value::Nil);
        let control = Value::cons(Value::Integer(0), Value::Nil);
        for (key, value) in [(held, 1), (control, 0)] {
            primitives::call(
                interp,
                "puthash",
                &[key, Value::Integer(value), Value::HashTable(table)],
                env,
            )
            .expect("a weak entry");
        }
        let first = interp.selected_frame();
        let (_, frame) = second_terminal(interp);
        interp.note_selected_frame(frame);
        primitives::call(interp, "set", &[Value::symbol("prefix-arg"), held], env)
            .expect("a store of prefix-arg");
        interp.note_selected_frame(first);
        table
    }

    #[test]
    fn a_value_held_by_another_terminals_kboard_alone_is_a_root() {
        // alloc.c's mark_terminals marks each terminal's kboard
        // (mark_kboards): a value only a terminal's kboard holds, the
        // terminal not current, is kept.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        let table = hold_in_a_second_kboard(&mut interp, &mut env);
        crate::lisp::alloc::clobber_stack();
        assert_eq!(kept(&mut interp, &env, table), [Value::Integer(1)]);
    }

    #[test]
    fn a_dropped_editors_kboard_variables_keep_their_values() {
        // As its C variables, its kboards go with an editor: each KBOARD
        // variable's symbol keeps the value of its field.
        let mut interp = Interpreter::new();
        let mut env = Env::new();
        primitives::call(
            &mut interp,
            "set",
            &[Value::symbol("last-command"), Value::symbol("r2-dropped")],
            &mut env,
        )
        .expect("a store");
        let owner = interp.globals.symbol_owner();
        drop(interp);
        let symbol = owner.find_initial("last-command").expect("the symbol");
        assert!(!symbol.cell().is_kboard_forwarded());
        assert_eq!(symbol.cell().value(), Some(Value::symbol("r2-dropped")));
    }

    #[test]
    fn every_forwarded_eval_cell_is_recognized_by_name_and_object() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        for (name, symbol) in forwarded_eval_names().zip(forwarded_eval_symbols()) {
            assert!(is_forwarded_eval_cell(&symbol), "{name}");
        }
        let twin = SymbolName::make_symbol(crate::lisp::types::Value::string("quit-flag"));
        assert!(!is_forwarded_eval_cell(&twin));
        assert!(!is_forwarded_eval_cell(&SymbolName::intern_str(
            "deactivate-mark"
        )));
    }
}
