use super::*;

mod buffer_edit;
pub(crate) use buffer_edit::{
    bobp, bolp, current_column, eobp, eolp, insert_string, point, point_max, point_min,
};
mod buffer_meta;
pub(crate) use buffer_meta::current_buffer;
mod coding_systems;
mod collections;
pub(crate) use collections::delq_body;
pub(super) use collections::map_char_table_with;
mod comp;
pub(crate) use comp::{comp_el_to_eln_rel_filename, native_elisp_load};
mod composition;
pub(crate) use composition::{
    CHECK_ALL, CHECK_BORDER, CHECK_HEAD, CHECK_INSIDE, CHECK_TAIL, CompositionIterator,
    StringCompositions, check_point_in_composition, composition_adjust_point, update_compositions,
};
pub(crate) mod display;
mod emacs_module;
mod faces;
pub(crate) mod files_process;
pub(crate) use files_process::file_attributes;
mod fonts;
mod frames;
pub(crate) use frames::frame_display_parameter;
pub(crate) use frames::realize_basic_faces;
pub(crate) mod gnutls;
mod gui_actions;
pub(super) mod lists;
pub(super) mod misc;
pub(crate) use misc::unibyte_doc_string;
pub(crate) use misc::{set_default_internal_symbol, set_internal_symbol};
mod misc_keymaps;
mod numeric;
pub(crate) use numeric::{logand, quo};

pub(crate) use buffer_edit::{
    interactive_motion, interactive_screen_line, iterator_first_visible, row_index_of,
    screen_row_starts, visual_line_bounds, visual_segment_starts, visual_vertical_motion,
    window_text_geometry,
};
#[cfg(test)]
pub(crate) use display::WindowList;
#[cfg(test)]
pub(crate) use display::echo_area_message_with_spans;
#[cfg(test)]
pub(crate) use display::render_mode_line_glass;
#[cfg(test)]
pub(crate) use display::resolve_tty_face_attrs;
#[cfg(test)]
pub(crate) use display::set_echo_area_message;
pub(crate) use display::{
    EchoSpans, FACE_NO_UNDERLINE, FACE_TTY_DEFAULT_BG_COLOR, FACE_TTY_DEFAULT_COLOR,
    FACE_TTY_DEFAULT_FG_COLOR, FACE_UNDERLINE_SINGLE, LineNumberLayout, LineNumberMode,
    ModeLineCells, TtyFaceAttrs, WindowRenderInfo, adjust_frame_size, all_frames_window_cycle,
    apply_staged_root_window_height, begin_display_mode_lines, change_frame_size,
    do_pending_window_change, end_display_mode_lines, foreach_frame_window, frame_top_margin,
    frame_windows_for_deletion, frames_window_list, render_window_header_line,
    render_window_mode_line, render_window_tab_line, replace_buffer_in_windows_safely,
    resolve_tty_face_attrs_remapped, run_window_change_functions, set_window_buffer,
    store_window_hscroll_state, string_face_spans, window_base_line_pos, window_face_spans,
    window_hscroll_state, window_line_number_layout, window_render_layout,
    window_text_area_columns, window_total_columns,
};
pub(crate) use display::{
    clear_message, echo_area_message, echo_area_message_tick, echo_area_message_value,
    echo_area_print_logged, echo_area_print_logged_as, echo_display_message, set_echo_area_display,
    setup_echo_area_for_printing,
};
pub(crate) use display::{following_char, preceding_char};
pub(crate) use lists::native_assoc;
pub(crate) use lists::{
    event_array, next_kbd_macro_event, pop_kbd_macro, recursive_edit_exit_value,
};
pub(crate) use misc_keymaps::restore_unicode_menu_case_table;
mod overlays;
pub(crate) mod predicates;
mod search_coding;
pub(crate) mod strings;
mod terminals;
mod treesit;

/// Memoized per-name facts.  Every predicate cached here is a pure
/// function of the name (giant static `matches!` lists), but they are
/// consulted on every form evaluation — the linear string matching was
/// a top profile entry under erc's message-processing load.
/// A primitive's body as a function pointer: what a Lisp_Subr's `function'
/// field is.  A name with one is called through it, not through its
/// module's name match.
pub(crate) type DirectPrimitive =
    fn(&mut Interpreter, &[Value], &mut crate::lisp::types::Env) -> Result<Value, LispError>;

/// A special form's body: lisp.h's `aUNEVALLED' member of a subr's
/// `function' union, which takes the argument list unevaluated (eval.c's
/// Fquote, Fif and the rest), as eval_sub calls it (2548-2549).
pub(crate) type UnevalledPrimitive =
    fn(&mut Interpreter, Value, &mut crate::lisp::types::Env) -> Result<Value, LispError>;

/// The primitives with a function pointer: the list, plist, symbol and
/// predicate primitives the byte code and compiled Lisp call most.  A
/// table of constants, so that a subr's entry is a constant of its name
/// (`subr_entry').
const DIRECT_PRIMITIVES: &[(&str, DirectPrimitive)] = &[
    ("null", predicates::direct_null),
    ("integerp", predicates::direct_integerp),
    ("numberp", predicates::direct_numberp),
    ("stringp", predicates::direct_stringp),
    ("symbolp", predicates::direct_symbolp),
    ("listp", predicates::direct_listp),
    ("car-safe", lists::direct_car_safe),
    ("cdr-safe", lists::direct_cdr_safe),
    ("nth", lists::direct_nth),
    ("nthcdr", lists::direct_nthcdr),
    ("elt", lists::direct_elt),
    ("length", lists::direct_length),
    ("memq", lists::direct_memq),
    ("memql", lists::direct_memql),
    ("member", lists::direct_member),
    ("assq", lists::direct_assq),
    ("rassq", lists::direct_rassq),
    ("setcar", collections::direct_setcar),
    ("setcdr", collections::direct_setcdr),
    ("get", misc::direct_get),
    ("symbol-value", misc::direct_symbol_value),
    ("symbol-function", misc_keymaps::direct_symbol_function),
    ("garbage-collect", misc_keymaps::direct_garbage_collect),
    ("symbol-name", misc_keymaps::direct_symbol_name),
    ("equal", numeric::direct_equal),
    ("string-match", strings::direct_string_match),
    ("string-match-p", strings::direct_string_match_p),
    // The buffer and search primitives the byte code of a mode calls
    // per character or per token.
    ("point", buffer_edit::direct_point),
    ("point-min", buffer_edit::direct_point_min),
    ("point-max", buffer_edit::direct_point_max),
    ("bolp", buffer_edit::direct_bolp),
    ("eolp", buffer_edit::direct_eolp),
    ("bobp", buffer_edit::direct_bobp),
    ("eobp", buffer_edit::direct_eobp),
    ("goto-char", buffer_edit::direct_goto_char),
    ("forward-char", buffer_edit::direct_forward_char),
    ("backward-char", buffer_edit::direct_backward_char),
    ("char-after", buffer_edit::direct_char_after),
    ("char-before", buffer_edit::direct_char_before),
    ("skip-chars-forward", buffer_edit::direct_skip_chars_forward),
    (
        "skip-chars-backward",
        buffer_edit::direct_skip_chars_backward,
    ),
    (
        "skip-syntax-forward",
        buffer_edit::direct_skip_syntax_forward,
    ),
    (
        "skip-syntax-backward",
        buffer_edit::direct_skip_syntax_backward,
    ),
    ("beginning-of-line", buffer_edit::direct_beginning_of_line),
    ("end-of-line", buffer_edit::direct_end_of_line),
    ("forward-line", buffer_edit::direct_forward_line),
    ("re-search-forward", buffer_edit::direct_re_search_forward),
    ("re-search-backward", buffer_edit::direct_re_search_backward),
    ("search-forward", buffer_edit::direct_search_forward),
    ("search-backward", buffer_edit::direct_search_backward),
    ("buffer-substring", buffer_edit::direct_buffer_substring),
    (
        "buffer-substring-no-properties",
        buffer_edit::direct_buffer_substring_no_properties,
    ),
    ("insert", buffer_edit::direct_insert),
    ("delete-region", buffer_edit::direct_delete_region),
    ("looking-at", search_coding::direct_looking_at),
    ("posix-looking-at", search_coding::direct_posix_looking_at),
    ("match-beginning", search_coding::direct_match_beginning),
    ("match-end", search_coding::direct_match_end),
    ("following-char", display::direct_following_char),
    ("preceding-char", display::direct_preceding_char),
    // The arithmetic, comparison and list primitives of interpreted
    // loops (data.c's arith_driver family, Fcons, Fcar, Fcdr, Feq).
    ("+", numeric::direct_plus),
    ("-", numeric::direct_minus),
    ("*", numeric::direct_times),
    ("=", numeric::direct_num_eq),
    ("<", numeric::direct_lt),
    (">", numeric::direct_gt),
    ("<=", numeric::direct_le),
    (">=", numeric::direct_ge),
    ("1+", numeric::direct_add1),
    ("1-", numeric::direct_sub1),
    ("eq", numeric::direct_eq),
    ("cons", lists::direct_cons),
    ("car", lists::direct_car),
    ("cdr", lists::direct_cdr),
];

fn direct_primitive(name: &str) -> Option<DirectPrimitive> {
    entry_named(DIRECT_PRIMITIVES, name)
}

/// Whether LEFT and RIGHT are the same name, compared byte for byte, as
/// a constant can be.
pub(crate) const fn same_name(left: &str, right: &str) -> bool {
    same_bytes(left.as_bytes(), right.as_bytes())
}

const fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// The body TABLE gives NAME, the first of its pairs that names it.  A
/// constant's evaluation pays for every call it makes, so each pair costs
/// two calls, its name's bytes and their length, unless that length is
/// NAME's.
const fn entry_named(table: &[(&str, DirectPrimitive)], name: &str) -> Option<DirectPrimitive> {
    let (count, wanted) = (table.len(), name.as_bytes());
    let length = wanted.len();
    let mut index = 0;
    while index < count {
        let candidate = table[index].0.as_bytes();
        if candidate.len() == length && same_bytes(candidate, wanted) {
            return Some(table[index].1);
        }
        index += 1;
    }
    None
}

/// lisp.h's DEFUN: the C function a subr's `function' field holds, here
/// the body NAME's subr is called through, as a constant of its name --
/// the hand list's, else none for a fileio.c operation (its handler
/// search precedes its body; `call_with_facts_general'), else the first
/// module's lifted arm in dispatch order.  It is what the subr's facts
/// resolve at run time (`NameFacts::ordinary_direct'), the generated
/// entries' constant, as comp.c's freloc slot holds `subr->function.a0'.
pub(crate) const fn subr_entry(name: &str) -> Option<DirectPrimitive> {
    if let Some(direct) = entry_named(DIRECT_PRIMITIVES, name) {
        return Some(direct);
    }
    if is_file_name_handler_operation(name) {
        return None;
    }
    let mut module = 0;
    while module < LIFTED_TABLES.len() {
        if let Some(lifted) = entry_named(LIFTED_TABLES[module], name) {
            return Some(lifted);
        }
        module += 1;
    }
    None
}

#[derive(Clone, Copy)]
pub(crate) struct NameFacts {
    pub(crate) builtin: bool,
    pub(crate) special_form: bool,
    file_name_handler: Option<FileNameHandlerOperation>,
    module: DispatchModule,
    /// The body as a function pointer, for the names that have one.
    direct: Option<DirectPrimitive>,
    /// The GNU subr's minimum, checked before source arguments are evaluated.
    pub(crate) min_args: u16,
    /// The GNU subr's declared maximum argument count; None for MANY,
    /// UNEVALLED, and names outside the generated C manifest.
    pub(crate) max_args: Option<u16>,
    /// A special form's DEFUN, found once by name.
    pub(crate) native_form: Option<UnevalledPrimitive>,
}

impl NameFacts {
    /// The body `call_with_facts_arity_checked' calls straight away: the
    /// direct entry of a builtin that is no special form.  Each subr
    /// carries it as a constant (`subr_entry'); the agreement test reads
    /// it here.
    #[cfg(test)]
    pub(crate) fn ordinary_direct(&self) -> Option<DirectPrimitive> {
        self.direct.filter(|_| self.builtin && !self.special_form)
    }
}

macro_rules! define_dispatch_modules {
    (
        call($interp:ident, $name:ident, $args:ident, $env:ident);
        $(
            $variant:ident => $module:ident => $call:expr
        ),+ $(,)?
    ) => {
        #[derive(Clone, Copy, PartialEq)]
        enum DispatchModule {
            $($variant,)+
            None,
        }

        /// Each module's lifted bodies, in the order `for_name' tries
        /// the modules.
        const LIFTED_TABLES: &[&[(&str, DirectPrimitive)]] = &[$($module::LIFTED_PRIMITIVES,)+];

        impl DispatchModule {
            fn for_name(name: &str) -> Self {
                $(
                    if $module::handles(name) {
                        return Self::$variant;
                    }
                )+
                Self::None
            }

            #[cfg(test)]
            fn prefer_builtin(self, name: &str) -> bool {
                match self {
                    $(Self::$variant => $module::prefer_builtin(name),)+
                    Self::None => false,
                }
            }

            /// The module's lifted body for NAME: lisp.h's subr, found
            /// once per symbol when its facts are learned.
            fn lifted(self, name: &str) -> Option<DirectPrimitive> {
                let table: &[(&str, DirectPrimitive)] = match self {
                    $(Self::$variant => $module::LIFTED_PRIMITIVES,)+
                    Self::None => &[],
                };
                table
                    .iter()
                    .find(|(lifted, _)| *lifted == name)
                    .map(|(_, body)| *body)
            }

            fn call(
                self,
                $interp: &mut Interpreter,
                $name: &str,
                $args: &[Value],
                $env: &mut crate::lisp::types::Env,
            ) -> Result<Value, LispError> {
                match self {
                    $(Self::$variant => $call,)+
                    Self::None => Err(LispError::Signal(format!(
                        "Unknown function: {}",
                        $name
                    ))),
                }
            }
        }

        #[cfg(test)]
        pub(crate) fn visit_handled_patterns(
            visitor: &mut impl FnMut(&'static str, &'static str),
        ) {
            $($module::visit_handled_patterns(&mut |pattern| {
                visitor(stringify!($module), pattern)
            });)+
        }
    };
}

define_dispatch_modules! {
    call(interp, name, args, env);
    Sqlite => sqlite => sqlite::call(interp, name, args, env),
    Time => numeric_time => call_time_builtin(interp, name, args, env),
    Lcms => color_lcms => call_lcms_builtin(name, args),
    Ccl => ccl => ccl::call(interp, name, args, env),
    Numeric => numeric => numeric::call(interp, name, args, env),
    Fonts => fonts => fonts::call(interp, name, args, env),
    Frames => frames => frames::call(interp, name, args, env),
    Terminals => terminals => terminals::call(interp, name, args, env),
    Treesit => treesit => treesit::call(interp, name, args, env),
    Gnutls => gnutls => gnutls::call(interp, name, args, env),
    GuiActions => gui_actions => gui_actions::call(interp, name, args, env),
    Comp => comp => comp::call(interp, name, args, env),
    Predicates => predicates => predicates::call(interp, name, args, env),
    Lists => lists => lists::call(interp, name, args, env),
    Composition => composition => composition::call(interp, name, args, env),
    Strings => strings => strings::call(interp, name, args, env),
    BufferEdit => buffer_edit => buffer_edit::call(interp, name, args, env),
    BufferMeta => buffer_meta => buffer_meta::call(interp, name, args, env),
    FilesProcess => files_process => files_process::call(interp, name, args, env),
    Display => display => display::call(interp, name, args, env),
    EmacsModule => emacs_module => emacs_module::call(interp, name, args, env),
    Faces => faces => faces::call(interp, name, args, env),
    Misc => misc => misc::call(interp, name, args, env),
    MiscKeymaps => misc_keymaps => misc_keymaps::call(interp, name, args, env),
    Overlays => overlays => overlays::call(interp, name, args, env),
    Collections => collections => collections::call(interp, name, args, env),
    SearchCoding => search_coding => search_coding::call(interp, name, args, env),
}

pub(crate) fn compute_name_facts(name: &str) -> NameFacts {
    let module = DispatchModule::for_name(name);
    // GNU defsubr's configured registrations own the native boundary.
    // A dispatch arm alone cannot turn an Elisp function into a C subr.
    let subr = crate::lisp::native_comp::abi::find_builtin(name);
    let native_owner = subr.is_some();
    // A callable native route is the builtin contract.  Keeping a
    // second list of the same names made every new primitive require
    // two coordinated edits and allowed function lookup to drift from
    // dispatch.
    let builtin = module != DispatchModule::None && native_owner;
    // Only a builtin the module owns is called through its pointer;
    // an overriding Lisp definition or a non-native owner keeps the
    // module's own routing.
    //
    // fileio.c's primitives look their handler up inside their own
    // bodies; here the lookup runs in call_with_facts before the
    // module's arm, so a name with a handler specification keeps
    // that route instead of a lifted pointer that would skip it.
    let direct = if builtin {
        direct_primitive(name).or_else(|| {
            if file_name_handler_operation(name).is_some() {
                None
            } else {
                module.lifted(name)
            }
        })
    } else {
        None
    };
    // The configured subr object is the arity authority for every execution
    // mode. The static dispatch descriptor is prepared once from its fields.
    let min_args = subr.map_or(0, |subr| subr.descriptor().min_args);
    let max_args = subr.and_then(|subr| match subr.descriptor().max_args() {
        crate::lisp::native_comp::abi::NativeMaxArgs::Fixed(maximum) => Some(maximum),
        crate::lisp::native_comp::abi::NativeMaxArgs::Many
        | crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled => None,
    });
    // The facts are cached and copied into the frame of every call: the
    // bytes no field's value covers (the padding, the words a `None'
    // leaves unspecified) are zero, not what the frame that computed
    // them held, since the collector reads every frame's words
    // conservatively and would keep a cons whose address a stale byte
    // pattern reproduced on every call.
    let mut facts = std::mem::MaybeUninit::<NameFacts>::zeroed();
    // SAFETY: every field is written before the value is read; the
    // zeroed bytes outside the fields' values are never read as a field.
    unsafe {
        let facts_ptr = facts.as_mut_ptr();
        (&raw mut (*facts_ptr).builtin).write(builtin);
        (&raw mut (*facts_ptr).special_form).write(subr.is_some_and(|subr| {
            subr.descriptor().max_args() == crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled
        }));
        (&raw mut (*facts_ptr).file_name_handler).write(file_name_handler_operation(name));
        (&raw mut (*facts_ptr).module).write(module);
        (&raw mut (*facts_ptr).direct).write(direct);
        (&raw mut (*facts_ptr).min_args).write(min_args);
        (&raw mut (*facts_ptr).max_args).write(max_args);
        (&raw mut (*facts_ptr).native_form).write(crate::lisp::eval::special_form_entry(name));
        facts.assume_init()
    }
}

/// FNV-1a, keyed by short primitive names: far cheaper than SipHash for
/// the per-call cache lookups below, and DoS resistance is irrelevant for
/// a cache of function-name metadata.
#[derive(Default)]
pub(crate) struct FnvHasher(u64);

impl std::hash::Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = if self.0 == 0 {
            0xcbf2_9ce4_8422_2325
        } else {
            self.0
        };
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.0 = hash;
    }
}

pub(crate) type FnvBuildHasher = std::hash::BuildHasherDefault<FnvHasher>;

pub(crate) fn name_facts(name: &str) -> NameFacts {
    thread_local! {
        static NAME_FACTS: std::cell::RefCell<
            std::collections::HashMap<String, NameFacts, FnvBuildHasher>,
        > = std::cell::RefCell::new(std::collections::HashMap::default());
    }
    NAME_FACTS.with(|cache| {
        if let Some(facts) = cache.borrow().get(name) {
            return *facts;
        }
        let facts = compute_name_facts(name);
        cache.borrow_mut().insert(name.to_string(), facts);
        facts
    })
}

pub fn is_builtin(name: &str) -> bool {
    name_facts(name).builtin
}

#[cfg(test)]
pub(crate) fn has_dispatch_handler(name: &str) -> bool {
    name_facts(name).module != DispatchModule::None
}

#[cfg(test)]
pub(crate) fn has_builtin_override(name: &str) -> bool {
    DispatchModule::for_name(name).prefer_builtin(name)
}

/// Dispatch a builtin function call.
pub fn call(
    interp: &mut Interpreter,
    name: &str,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    call_with_facts(interp, name, &name_facts(name), args, env)
}

/// `call' for callers that already fetched the name's facts this call.
#[inline(always)]
pub(crate) fn call_with_facts(
    interp: &mut Interpreter,
    name: &str,
    facts: &NameFacts,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    // funcall_subr's usual case: an ordinary subr with a function pointer
    // and the arguments within its arity.
    if facts.builtin
        && !facts.special_form
        && args.len() >= usize::from(facts.min_args)
        && facts
            .max_args
            .is_none_or(|maximum| args.len() <= usize::from(maximum))
        && let Some(direct) = facts.direct
    {
        return direct(interp, args, env);
    }
    call_with_facts_general(interp, name, facts, args, env)
}

/// `call_with_facts' for a subr whose arity the caller checked against
/// its descriptor, the facts' arity authority (eval_sub's test before it
/// evaluates the arguments).
#[inline(always)]
pub(crate) fn call_with_facts_arity_checked(
    interp: &mut Interpreter,
    name: &str,
    facts: &NameFacts,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    if facts.builtin
        && !facts.special_form
        && let Some(direct) = facts.direct
    {
        return direct(interp, args, env);
    }
    call_with_facts_general(interp, name, facts, args, env)
}

#[inline(never)]
fn call_with_facts_general(
    interp: &mut Interpreter,
    name: &str,
    facts: &NameFacts,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    if !facts.builtin && !facts.special_form {
        return Err(LispError::Signal(format!("Unknown function: {name}")));
    }
    // eval.c's funcall_subr checks both arity bounds before the body runs.
    if !facts.special_form
        && (args.len() < usize::from(facts.min_args)
            || facts
                .max_args
                .is_some_and(|maximum| args.len() > usize::from(maximum)))
    {
        return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
    }
    // The subr's function pointer, past the arity check.
    if let Some(direct) = facts.direct {
        return direct(interp, args, env);
    }
    if let Some(specification) = facts.file_name_handler {
        match dispatch_file_name_handler(interp, env, name, specification, args)? {
            FileNameDispatch::Handled(result) => return Ok(result),
            // fileio.c's copy family runs its native body on the names it
            // expanded for the handler lookup (Fexpand_file_name and
            // expand_cp_target go through handlers), not on the raw
            // arguments; a handler that rewrites names during expansion
            // and then declines the operation must see its rewrite honored.
            FileNameDispatch::Native(Some(normalized)) => {
                return facts.module.call(interp, name, &normalized, env);
            }
            FileNameDispatch::Native(None) => {}
        }
    }

    facts.module.call(interp, name, args, env)
}

/// The thread's Lisp values held outside any interpreter (xdisp.c's
/// staticpro'd echo area; the include-tag cache; read_char's local kept
/// between the steps of a read; search.c's and syntax.c's staticpro'd
/// regexp cache and gl_state): roots of every collection.
pub(crate) fn mark_thread_local_roots(mark: &mut dyn FnMut(&Value)) {
    crate::lisp::eval::terminal::mark_frame_route(mark);
    crate::lisp::types::mark_interned_symbol_roots(mark);
    display::mark_echo_area_roots(mark);
    super::interactive::mark_read_char_roots(mark);
    super::search::mark_regexp_cache(mark);
    super::syntax_scan::mark_kept_gl_state(mark);
}

/// decode_live_frame for the primitives outside dispatch: nil the
/// selected frame, else a live frame.
pub(crate) fn decode_live_frame(
    interp: &Interpreter,
    value: Option<&Value>,
) -> Result<crate::lisp::types::FrameRef, LispError> {
    frames::decode_live_frame(interp, value, true)
}

/// The dispatchers' share of `runtime::release_thread_state'.
pub(crate) fn release_thread_state() {
    display::release_thread_state();
}
