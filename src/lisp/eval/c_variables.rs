//! globals.h's `struct emacs_globals', the part of it the evaluator reads:
//! the storage of the C variables eval.c, lread.c, fns.c, keyboard.c,
//! undo.c, buffer.c and syntax.c define with DEFVAR_LISP, DEFVAR_INT and
//! DEFVAR_BOOL, each the place its symbol forwards to (lisp.h's
//! Lisp_Objfwd, Lisp_Intfwd and Lisp_Boolfwd, `SymbolCell::forward_to').
//! symbols_with_pos_enabled is the symbol table's, which lisp.h's EQ reads
//! (`types::symbols'), and attempt_orderly_shutdown_on_fatal_signal the
//! fault handler's (primitives/interactive.rs).
//!
//! The variables are an editor's, as its symbols are.  They live in an
//! allocation of their own that the editor's state holds, not in the state
//! itself, so that a symbol's forward reads and writes them through a
//! shared reference while the state is borrowed; a copy of the state has
//! copies of them (`Clone').

use super::super::types::Value;
use super::terminal::Kboard;
use crate::lisp::alloc::LispFwd;
use std::cell::{Cell, RefCell};
use std::ptr::NonNull;
use std::rc::Rc;

pub(crate) struct CVariableCells {
    /// eval.c's Vquit_flag.
    pub(crate) quit_flag: Cell<Value>,
    /// eval.c's Vinhibit_quit.
    pub(crate) inhibit_quit: Cell<Value>,
    /// keyboard.c's Vthrow_on_input.
    pub(crate) throw_on_input: Cell<Value>,
    /// fns.c's Voverriding_plist_environment.
    pub(crate) overriding_plist_environment: Cell<Value>,
    /// lread.c's Vload_path.
    pub(crate) load_path: Cell<Value>,
    /// eval.c's DEFVAR_INT max_lisp_eval_depth.
    pub(crate) max_lisp_eval_depth: Cell<i64>,
    /// eval.c's DEFVAR_BOOL debug_on_next_call.
    pub(crate) debug_on_next_call: Cell<bool>,
    /// undo.c's DEFVAR_BOOL undo_inhibit_record_point, which the buffers
    /// hold as well (`Interpreter::set_undo_inhibit_record_point').
    pub(crate) undo_inhibit_record_point: Cell<bool>,
    /// buffer.c's Vcase_fold_search and syntax.c's DEFVAR_BOOL
    /// parse_sexp_lookup_properties, both made buffer-local when set: the
    /// current buffer's values, which set_buffer_internal_2 loads, as the
    /// matcher and the scanners read them.
    pub(crate) case_fold_search: Cell<Value>,
    pub(crate) parse_sexp_lookup_properties: Cell<bool>,
    /// search.c's Vinhibit_changing_match_data, which looking_at_1,
    /// string_match_1 and search_buffer read before they match.
    pub(crate) inhibit_changing_match_data: Cell<Value>,
    /// keyboard.c's current_kboard, which the KBOARD variables' symbols
    /// forward to (Lisp_Kboard_Objfwd), and the kboard it names, which
    /// its terminal shares; `set_current_kboard' sets both.  None, static
    /// storage's NULL, until a kboard is made current (init_keyboard).
    current_kboard: CurrentKboard,
    current_kboard_owner: RefCell<Option<Rc<Kboard>>>,
}

/// keyboard.c's `KBOARD *current_kboard'.
pub(crate) type CurrentKboard = Cell<Option<NonNull<Kboard>>>;

/// An editor's `CVariableCells'.
pub(crate) struct CVariables(Rc<CVariableCells>);

impl CVariables {
    /// The values the C initializers give: syms_of_eval's
    /// max_lisp_eval_depth of 1600, syms_of_buffer's Vcase_fold_search of
    /// Qt, nil and false for the others; no kboard current yet.
    pub(crate) fn new() -> Self {
        Self(Rc::new(CVariableCells {
            quit_flag: Cell::new(Value::Nil),
            inhibit_quit: Cell::new(Value::Nil),
            throw_on_input: Cell::new(Value::Nil),
            overriding_plist_environment: Cell::new(Value::Nil),
            load_path: Cell::new(Value::Nil),
            max_lisp_eval_depth: Cell::new(1600),
            debug_on_next_call: Cell::new(false),
            undo_inhibit_record_point: Cell::new(false),
            case_fold_search: Cell::new(Value::T),
            parse_sexp_lookup_properties: Cell::new(false),
            inhibit_changing_match_data: Cell::new(Value::Nil),
            current_kboard: Cell::new(None),
            current_kboard_owner: RefCell::new(None),
        }))
    }

    /// The variables as static storage starts them, every one zero (nil,
    /// 0, false), in a process that loads an image: its emacs relocations
    /// set those the image carries (pdumper.c's dump_do_emacs_relocation),
    /// and one whose symbol makunbound detached before the dump is not
    /// dumped (dump_fwd is reached only through a forwarded symbol).
    pub(crate) fn static_storage() -> Self {
        let variables = Self::new();
        variables.max_lisp_eval_depth.set(0);
        variables.case_fold_search.set(Value::Nil);
        variables
    }

    /// current_kboard = KBOARD.
    pub(crate) fn set_current_kboard(&self, kboard: Rc<Kboard>) {
        self.current_kboard.set(Some(NonNull::from(&*kboard)));
        *self.current_kboard_owner.borrow_mut() = Some(kboard);
    }

    /// current_kboard, which a process has from init_keyboard on.
    pub(crate) fn current_kboard(&self) -> &Kboard {
        self.current_kboard_if_any()
            .expect("current_kboard before init_keyboard")
    }

    /// current_kboard, none before init_keyboard (mark_kboards' walk).
    pub(crate) fn current_kboard_if_any(&self) -> Option<&Kboard> {
        // SAFETY: the pointer is the owner's, which lives while it is.
        self.current_kboard
            .get()
            .map(|kboard| unsafe { kboard.as_ref() })
    }

    /// Whether KBOARD is current_kboard.
    pub(crate) fn is_current_kboard(&self, kboard: &Rc<Kboard>) -> bool {
        self.current_kboard
            .get()
            .is_some_and(|current| std::ptr::eq(current.as_ptr(), Rc::as_ptr(kboard)))
    }

    /// The word holding current_kboard, which a KBOARD variable's forward
    /// names.
    pub(crate) fn current_kboard_cell(&self) -> &CurrentKboard {
        &self.current_kboard
    }

    /// Whether ADDRESS is inside these variables' storage: a forward made
    /// to one of them.
    pub(crate) fn holds(&self, address: usize) -> bool {
        let start = Rc::as_ptr(&self.0) as usize;
        (start..start + std::mem::size_of::<CVariableCells>()).contains(&address)
    }

    /// The C variable or the word at OFFSET of this storage, as an
    /// image names it (`EmacsBasis::Variables').
    fn place_at(&self, offset: usize) -> Option<CPlace> {
        use std::mem::offset_of;
        let object = |cell: &Cell<Value>| CPlace::Variable(LispFwd::Obj(NonNull::from(cell)));
        let boolean = |cell: &Cell<bool>| CPlace::Variable(LispFwd::Bool(NonNull::from(cell)));
        Some(match offset {
            o if o == offset_of!(CVariableCells, quit_flag) => object(&self.quit_flag),
            o if o == offset_of!(CVariableCells, inhibit_quit) => object(&self.inhibit_quit),
            o if o == offset_of!(CVariableCells, throw_on_input) => object(&self.throw_on_input),
            o if o == offset_of!(CVariableCells, overriding_plist_environment) => {
                object(&self.overriding_plist_environment)
            }
            o if o == offset_of!(CVariableCells, load_path) => object(&self.load_path),
            o if o == offset_of!(CVariableCells, max_lisp_eval_depth) => {
                CPlace::Variable(LispFwd::Int(NonNull::from(&self.max_lisp_eval_depth)))
            }
            o if o == offset_of!(CVariableCells, debug_on_next_call) => {
                boolean(&self.debug_on_next_call)
            }
            o if o == offset_of!(CVariableCells, undo_inhibit_record_point) => {
                boolean(&self.undo_inhibit_record_point)
            }
            o if o == offset_of!(CVariableCells, case_fold_search) => {
                object(&self.case_fold_search)
            }
            o if o == offset_of!(CVariableCells, parse_sexp_lookup_properties) => {
                boolean(&self.parse_sexp_lookup_properties)
            }
            o if o == offset_of!(CVariableCells, inhibit_changing_match_data) => {
                object(&self.inhibit_changing_match_data)
            }
            o if o == offset_of!(CVariableCells, current_kboard) => {
                CPlace::CurrentKboard(NonNull::from(&self.current_kboard))
            }
            _ => return None,
        })
    }

    /// The DEFVAR_LISPs' variables with their offsets in this storage, as
    /// pdumper.c's dump_roots writes each staticpro'd variable (lread.c's
    /// defvar_lisp staticpro's it): an emacs relocation of its address.
    pub(crate) fn lisp_variables(&self) -> [(usize, Value); 7] {
        use std::mem::offset_of;
        [
            (offset_of!(CVariableCells, quit_flag), self.quit_flag.get()),
            (
                offset_of!(CVariableCells, inhibit_quit),
                self.inhibit_quit.get(),
            ),
            (
                offset_of!(CVariableCells, throw_on_input),
                self.throw_on_input.get(),
            ),
            (
                offset_of!(CVariableCells, overriding_plist_environment),
                self.overriding_plist_environment.get(),
            ),
            (offset_of!(CVariableCells, load_path), self.load_path.get()),
            (
                offset_of!(CVariableCells, case_fold_search),
                self.case_fold_search.get(),
            ),
            (
                offset_of!(CVariableCells, inhibit_changing_match_data),
                self.inhibit_changing_match_data.get(),
            ),
        ]
    }

    /// The int and bool variables with their offsets in this storage and
    /// their words, as dump_fwd_int and dump_fwd_bool write them.
    #[cfg(test)]
    pub(crate) fn scalar_variables(&self) -> [(usize, u64); 4] {
        use std::mem::offset_of;
        [
            (
                offset_of!(CVariableCells, max_lisp_eval_depth),
                self.max_lisp_eval_depth.get() as u64,
            ),
            (
                offset_of!(CVariableCells, debug_on_next_call),
                u64::from(self.debug_on_next_call.get()),
            ),
            (
                offset_of!(CVariableCells, undo_inhibit_record_point),
                u64::from(self.undo_inhibit_record_point.get()),
            ),
            (
                offset_of!(CVariableCells, parse_sexp_lookup_properties),
                u64::from(self.parse_sexp_lookup_properties.get()),
            ),
        ]
    }

    /// The Lisp objects the variables hold, for the mark phase: GNU's
    /// staticpro of each DEFVAR_LISP's C variable (lread.c:defvar_lisp).
    pub(crate) fn objects(&self) -> [Value; 7] {
        [
            self.quit_flag.get(),
            self.inhibit_quit.get(),
            self.throw_on_input.get(),
            self.overriding_plist_environment.get(),
            self.load_path.get(),
            self.case_fold_search.get(),
            self.inhibit_changing_match_data.get(),
        ]
    }
}

/// The basis an image word naming a C variable is relative to: pdumper.c
/// writes a variable's address less emacs_basis (emacs_offset), every C
/// variable being the executable's.  Emaxx's lie in three places, each a
/// basis: the process's statics, relative to lispsym as GNU's are to
/// emacs_basis (alloc.c's counters, the fault handler's bool, lispsym's
/// entries); an editor's `CVariableCells', relative to its storage; and
/// the editor's symbol table, relative to it: its
/// symbols_with_pos_enabled, which lisp.h's EQ reads, and its keys'
/// slots (lisp.h's Qfoo, lispsym's entries in GNU).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EmacsBasis {
    Statics = 0,
    Variables = 1,
    Symbols = 2,
}

/// The image word of OFFSET from BASIS: the basis in the high half, the
/// offset, signed, in the low.
pub(crate) fn emacs_word(basis: EmacsBasis, offset: i32) -> u64 {
    u64::from(basis as u32) << 32 | u64::from(offset as u32)
}

/// `emacs_word''s basis and offset, none for a word of no basis.
pub(crate) fn emacs_word_parts(word: u64) -> Option<(EmacsBasis, i32)> {
    let basis = match word >> 32 {
        0 => EmacsBasis::Statics,
        1 => EmacsBasis::Variables,
        2 => EmacsBasis::Symbols,
        _ => return None,
    };
    Some((basis, word as u32 as i32))
}

/// The offset of a static at ADDRESS from lispsym, GNU's emacs_offset.
fn statics_offset(address: usize) -> Option<i32> {
    i32::try_from(address.wrapping_sub(crate::lisp::alloc::lispsym_base()) as isize).ok()
}

/// What an image word names in a process (`emacs_word'): a C variable,
/// which a symbol forwards to and an emacs relocation stores into, the
/// word holding current_kboard, which a KBOARD variable's forward names,
/// or a key's slot, lisp.h's Qfoo, into which an emacs relocation copies
/// the dumped symbol (RELOC_EMACS_COPY_FROM_DUMP of lispsym's entry).
#[derive(Clone, Copy, Debug)]
pub(crate) enum CPlace {
    Variable(LispFwd),
    CurrentKboard(NonNull<CurrentKboard>),
    Key(NonNull<std::cell::Cell<Option<crate::lisp::types::SymbolName>>>),
}

impl CPlace {
    /// Whether the place is the process's rather than an editor's.
    pub(crate) fn is_static(&self) -> bool {
        matches!(
            self,
            CPlace::Variable(LispFwd::Counter(_) | LispFwd::StaticBool(_))
        )
    }

    /// pdumper.c's dump_do_emacs_relocation into the variable: an object
    /// as it is, an integer's or a bool's word (dump_fwd_int,
    /// dump_fwd_bool) as the variable's kind takes it.
    pub(crate) fn store(&self, value: Value) {
        use std::sync::atomic::Ordering;
        // SAFETY: a place names a live variable of the process or of the
        // editor whose image word it was resolved against
        // (`Interpreter::c_place_at'), which outlives the store.
        unsafe {
            match self {
                CPlace::Variable(LispFwd::Obj(cell)) => cell.as_ref().set(value),
                CPlace::Variable(LispFwd::Int(cell)) => {
                    cell.as_ref().set(value.as_integer().unwrap_or(0));
                }
                CPlace::Variable(LispFwd::Bool(cell)) => cell.as_ref().set(!value.is_nil()),
                CPlace::Variable(LispFwd::Counter(counter)) => {
                    counter.store(value.as_integer().unwrap_or(0), Ordering::Relaxed);
                }
                CPlace::Variable(LispFwd::StaticBool(flag)) => {
                    flag.store(!value.is_nil(), Ordering::Relaxed);
                }
                CPlace::CurrentKboard(_) => {}
                CPlace::Key(slot) => slot.as_ref().set(value.bare_symbol()),
            }
        }
    }

    /// Whether the variable holds a Lisp object (a DEFVAR_LISP's, or a
    /// key's slot).
    pub(crate) fn is_object(&self) -> bool {
        matches!(self, CPlace::Variable(LispFwd::Obj(_)) | CPlace::Key(_))
    }

    /// Whether the variable is a bool (a DEFVAR_BOOL's).
    pub(crate) fn is_bool(&self) -> bool {
        matches!(
            self,
            CPlace::Variable(LispFwd::Bool(_) | LispFwd::StaticBool(_))
        )
    }
}

impl super::Interpreter {
    /// The image word naming PLACE, pdumper.c's emacs_offset of the
    /// pointer (dump_field_emacs_ptr), none for a place of no basis.
    pub(crate) fn emacs_word_of(&self, place: CPlace) -> Option<u64> {
        let address = match place {
            CPlace::Variable(LispFwd::Counter(counter)) => {
                return statics_offset(std::ptr::from_ref(counter) as usize)
                    .map(|offset| emacs_word(EmacsBasis::Statics, offset));
            }
            CPlace::Variable(LispFwd::StaticBool(flag)) => {
                return statics_offset(std::ptr::from_ref(flag) as usize)
                    .map(|offset| emacs_word(EmacsBasis::Statics, offset));
            }
            CPlace::Variable(LispFwd::Obj(cell)) => cell.as_ptr() as usize,
            CPlace::Variable(LispFwd::Int(cell)) => cell.as_ptr() as usize,
            CPlace::Variable(LispFwd::Bool(cell)) => cell.as_ptr() as usize,
            CPlace::CurrentKboard(cell) => cell.as_ptr() as usize,
            CPlace::Key(slot) => {
                return Some(emacs_word(
                    EmacsBasis::Symbols,
                    self.globals.symbols_emacs_offset(slot.as_ptr() as usize),
                ));
            }
        };
        if self.c_variables.holds(address) {
            let offset = address - Rc::as_ptr(&self.c_variables.0) as usize;
            return Some(emacs_word(EmacsBasis::Variables, offset as i32));
        }
        (address == self.globals.symbols_with_pos_enabled().as_ptr() as usize).then(|| {
            emacs_word(
                EmacsBasis::Symbols,
                self.globals.symbols_emacs_offset(address),
            )
        })
    }

    /// The keys an image writes (`keys_apart_from_the_obarray'): each
    /// slot's image word with the symbol it names.
    pub(crate) fn dumped_key_slots(&self) -> Vec<(u64, crate::lisp::types::SymbolName)> {
        self.globals
            .keys_apart_from_the_obarray()
            .into_iter()
            .map(|(offset, symbol)| (emacs_word(EmacsBasis::Symbols, offset), symbol))
            .collect()
    }

    /// The place of this process an image word names (`emacs_word_of'),
    /// none for a word that names no C variable here.
    pub(crate) fn c_place_at(&self, word: u64) -> Option<CPlace> {
        let (basis, offset) = emacs_word_parts(word)?;
        match basis {
            EmacsBasis::Statics => {
                let flag = crate::lisp::primitives::attempt_orderly_shutdown_variable();
                if statics_offset(std::ptr::from_ref(flag) as usize) == Some(offset) {
                    return Some(CPlace::Variable(LispFwd::StaticBool(flag)));
                }
                crate::lisp::alloc::counters::FORWARDED_COUNTERS
                    .iter()
                    .find(|(_, counter)| {
                        statics_offset(std::ptr::from_ref(*counter) as usize) == Some(offset)
                    })
                    .map(|(_, counter)| CPlace::Variable(LispFwd::Counter(counter)))
            }
            EmacsBasis::Variables => self.c_variables.place_at(usize::try_from(offset).ok()?),
            EmacsBasis::Symbols => {
                let flag = self.globals.symbols_with_pos_enabled();
                if offset == self.globals.symbols_emacs_offset(flag.as_ptr() as usize) {
                    return Some(CPlace::Variable(LispFwd::Bool(NonNull::from(flag))));
                }
                self.globals
                    .key_slot_at(offset)
                    .map(|slot| CPlace::Key(NonNull::from(slot)))
            }
        }
    }
}

impl std::ops::Deref for CVariables {
    type Target = CVariableCells;

    #[inline(always)]
    fn deref(&self) -> &CVariableCells {
        &self.0
    }
}

/// A copy of an editor's state has variables of its own, holding the same
/// values until the copier replaces the objects with its copies.
impl Clone for CVariables {
    fn clone(&self) -> Self {
        Self(Rc::new(CVariableCells {
            quit_flag: self.quit_flag.clone(),
            inhibit_quit: self.inhibit_quit.clone(),
            throw_on_input: self.throw_on_input.clone(),
            overriding_plist_environment: self.overriding_plist_environment.clone(),
            load_path: self.load_path.clone(),
            max_lisp_eval_depth: self.max_lisp_eval_depth.clone(),
            debug_on_next_call: self.debug_on_next_call.clone(),
            undo_inhibit_record_point: self.undo_inhibit_record_point.clone(),
            case_fold_search: self.case_fold_search.clone(),
            parse_sexp_lookup_properties: self.parse_sexp_lookup_properties.clone(),
            inhibit_changing_match_data: self.inhibit_changing_match_data.clone(),
            current_kboard: self.current_kboard.clone(),
            current_kboard_owner: RefCell::new(self.current_kboard_owner.borrow().clone()),
        }))
    }
}
