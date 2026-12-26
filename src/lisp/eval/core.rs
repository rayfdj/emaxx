use super::*;
use crate::lisp::native_comp::abi::{NativeMaxArgs, backtrace_eval_subr};
use crate::lisp::types::Kind;
use crate::lisp::types::LispErrorKind;
use crate::lisp::types::SharedCons;
use crate::lisp::types::SymbolName;

// eval_sub's CHECK_LIST signals through a separate error path. Keep the
// owned predicate string and boxed error payload out of ordinary eval's
// frame: inactive slots there otherwise become conservative GC roots.
#[cold]
#[inline(never)]
fn eval_list_type_error(value: Value) -> LispError {
    LispError::WrongTypeArgument("listp".into(), value)
}

// ── Dev-only flat profiler (EMAXX_PROFILE=<path>) ──
// Per-name call counts, cumulative and self wall time; the report file is
// rewritten every few thousand calls.  Zero cost unless the variable is
// set (one byte tested per call, `profiling').

fn profile_path() -> Option<&'static str> {
    static PATH: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    PATH.get_or_init(|| std::env::var("EMAXX_PROFILE").ok())
        .as_deref()
}

/// `profile_path().is_some()' as one byte once known (1 off, 2 on, 0
/// before the first test): the calls that test it on every call read
/// the byte, not the OnceLock's state and then its Option.
static PROFILING: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

#[inline(always)]
pub(super) fn profiling() -> bool {
    match PROFILING.load(std::sync::atomic::Ordering::Relaxed) {
        1 => false,
        2 => true,
        _ => profiling_first(),
    }
}

#[cold]
#[inline(never)]
fn profiling_first() -> bool {
    let on = profile_path().is_some();
    PROFILING.store(1 + u8::from(on), std::sync::atomic::Ordering::Relaxed);
    on
}

struct ProfileEntry {
    count: u64,
    total: std::time::Duration,
    self_time: std::time::Duration,
}

thread_local! {
    static PROFILE_CHILD_STACK: std::cell::RefCell<Vec<std::time::Duration>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static PROFILE_TABLE: std::cell::RefCell<std::collections::HashMap<String, ProfileEntry>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
    static PROFILE_DUMP_COUNTDOWN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// The Lisp identity of a named call when the caller still has it.
///
/// Source evaluation starts from an interned `SymbolName`; preserving that
/// handle through dispatch avoids allocating and re-interning the same name
/// merely to expose it in a backtrace.  Native callers that only have text
/// can retain the existing API without manufacturing a symbol eagerly.
#[derive(Clone, Copy, Debug)]
enum CallName<'a> {
    Symbol(&'a SymbolName),
    Text(&'a str),
}

impl<'a> CallName<'a> {
    /// The name, for the profile's table: a symbol's SYMBOL_NAME.
    fn name_text(self) -> String {
        match self {
            Self::Symbol(name) => name.name_text(),
            Self::Text(name) => name.to_owned(),
        }
    }

    /// The name of the subr a call by this name stands for when its
    /// autoload finds no file: a native caller's, or the name of the
    /// symbol called if it is one interned when the editor was made, as
    /// defsubr's symbol of a subr is (`unintern' leaves it that symbol,
    /// and no symbol interned since is one).
    fn subr_name(self) -> Option<String> {
        match self {
            Self::Symbol(name) => name.cell().is_builtin().then(|| name.name_text()),
            Self::Text(name) => Some(name.to_owned()),
        }
    }

    fn original_symbol_value(self) -> Value {
        match self {
            Self::Symbol(name) => Value::Symbol(*name),
            Self::Text(name) => Value::Symbol(name.into()),
        }
    }
}

fn profile_enter() {
    PROFILE_CHILD_STACK.with(|stack| stack.borrow_mut().push(std::time::Duration::ZERO));
}

fn profile_leave(name: Option<String>, elapsed: std::time::Duration, path: &str) {
    let child_time = PROFILE_CHILD_STACK
        .with(|stack| stack.borrow_mut().pop())
        .unwrap_or_default();
    PROFILE_CHILD_STACK.with(|stack| {
        if let Some(parent) = stack.borrow_mut().last_mut() {
            *parent += elapsed;
        }
    });
    let name = name.as_deref().unwrap_or("<anonymous>");
    PROFILE_TABLE.with(|table| {
        let mut table = table.borrow_mut();
        let entry = table.entry(name.to_string()).or_insert(ProfileEntry {
            count: 0,
            total: std::time::Duration::ZERO,
            self_time: std::time::Duration::ZERO,
        });
        entry.count += 1;
        entry.total += elapsed;
        entry.self_time += elapsed.saturating_sub(child_time);
    });
    let due = PROFILE_DUMP_COUNTDOWN.with(|countdown| {
        let remaining = countdown.get();
        if remaining == 0 {
            countdown.set(50_000);
            true
        } else {
            countdown.set(remaining - 1);
            false
        }
    });
    if due {
        PROFILE_TABLE.with(|table| {
            let table = table.borrow();
            let mut rows: Vec<_> = table.iter().collect();
            rows.sort_by_key(|(_, entry)| std::cmp::Reverse(entry.self_time));
            let mut out = String::new();
            for (name, entry) in rows.iter().take(80) {
                out.push_str(&format!(
                    "{:9} calls  self {:9.3}ms  total {:9.3}ms  {}\n",
                    entry.count,
                    entry.self_time.as_secs_f64() * 1000.0,
                    entry.total.as_secs_f64() * 1000.0,
                    name
                ));
            }
            let _ = std::fs::write(path, out);
        });
    }
}

/// Define each special form's DEFUN: eval.c's Fquote, Fif and the rest,
/// which eval_sub's UNEVALLED arm calls with the argument list
/// unevaluated (`XSUBR (fun)->function.aUNEVALLED (args_left)', 2549),
/// once the frame is recorded and the list counted.  Each is its subr's
/// constant entry, found by name when the table's constants are
/// evaluated (`special_form_entry'), as the other subrs' bodies are.
///
/// This list is limited to the generated GNU C special-form surface.
/// GNU Elisp macros enter through their real function cells and have no
/// body here.
macro_rules! define_special_forms {
    ($($function:ident => $name:literal => |$interp:ident, $args:ident, $env:ident| $body:expr;)+) => {
        /// The special forms' DEFUNs.
        pub(crate) mod special_forms {
            use super::*;
            $(
                // Out of line, a function of its own as each DEFUN is: a
                // small function is otherwise copied into each codegen
                // unit that takes its address, the generated table's
                // among them, where LLVM folds a copy into another body
                // of the same code (`interactive''s Ok(nil) into a
                // lifted arm's), and its address is no longer this
                // function's (abi.rs's `one_function').
                #[doc = concat!("The DEFUN of `", $name, "', taking its argument list unevaluated.")]
                #[inline(never)]
                pub(crate) fn $function(
                    $interp: &mut Interpreter,
                    $args: Value,
                    $env: &mut Env,
                ) -> Result<Value, LispError> {
                    $body
                }
            )+
        }

        /// The DEFUN of the special form NAME, as a constant of its name:
        /// what an UNEVALLED subr's `function' field holds.
        pub(crate) const fn special_form_entry(
            name: &str,
        ) -> Option<crate::lisp::primitives::UnevalledPrimitive> {
            $(
                if crate::lisp::primitives::same_name(name, $name) {
                    return Some(special_forms::$function);
                }
            )+
            None
        }
    };
}

define_special_forms! {
    quote => "quote" => |interp, args, env| interp.sf_quote(&args, env);
    r#if => "if" => |interp, args, env| interp.sf_if(&args, env);
    and => "and" => |interp, args, env| interp.sf_and(&args, env);
    or => "or" => |interp, args, env| interp.sf_or(&args, env);
    cond => "cond" => |interp, args, env| interp.sf_cond(&args, env);
    progn => "progn" => |interp, args, env| interp.progn_list(&args, env);
    prog1 => "prog1" => |interp, args, env| interp.sf_prog1(&args, env);
    r#let => "let" => |interp, args, env| interp.sf_let(&args, env);
    let_star => "let*" => |interp, args, env| interp.sf_letstar(&args, env);
    setq => "setq" => |interp, args, env| interp.sf_setq(&args, env);
    defvar => "defvar" => |interp, args, env| interp.sf_defvar(&args, env);
    defconst => "defconst" => |interp, args, env| interp.sf_defconst(&args, env);
    function => "function" => |interp, args, env| interp.sf_function(&args, env);
    // Finteractive: `return Qnil;'.
    interactive => "interactive" => |_interp, _args, _env| Ok(Value::Nil);
    r#while => "while" => |interp, args, env| interp.sf_while(&args, env);
    unwind_protect => "unwind-protect" => |interp, args, env| interp.sf_unwind_protect(&args, env);
    condition_case => "condition-case" => |interp, args, env| interp.sf_condition_case(&args, env);
    catch => "catch" => |interp, args, env| interp.sf_catch(&args, env);
    save_current_buffer => "save-current-buffer" => |interp, args, env| interp.sf_save_current_buffer(&args, env);
    save_excursion => "save-excursion" => |interp, args, env| interp.sf_save_excursion(&args, env);
    save_restriction => "save-restriction" => |interp, args, env| interp.sf_save_restriction(&args, env);
}

/// The cell after CELL, when its cdr is one (`CONSP (XCDR (tail))').
#[inline]
pub(super) fn next_cons(cell: &crate::lisp::types::ConsCell) -> Option<SharedCons> {
    cell.cdr.get().cons_ref()
}

/// A walk over a list's elements by its cells (eval_sub's `while (CONSP
/// (args_left))'): each cell is held by its shared pointer while its
/// element is copied out, so the walk itself takes no value copies.
pub(super) struct ListForms(Option<SharedCons>);

/// The elements of LIST, from its first cell.
#[inline]
pub(super) fn list_forms(list: &Value) -> ListForms {
    ListForms(list.cons_ref())
}

impl Iterator for ListForms {
    type Item = Value;

    #[inline]
    fn next(&mut self) -> Option<Value> {
        let cell = self.0.take()?;
        let form = cell.car.get();
        self.0 = next_cons(&cell);
        Some(form)
    }
}

/// XCAR and XCDR of a list cell: the element and the rest, or None at
/// the end of the list (a non-cons tail ends the walk, as `CONSP (tail)'
/// loops do).
#[inline]
pub(super) fn list_next(tail: &Value) -> Option<(Value, Value)> {
    tail.cons_ref().map(|cell| (cell.car.get(), cell.cdr.get()))
}

/// Fcar of a list: the first element, nil for nil.
#[inline]
pub(super) fn list_car(list: &Value) -> Value {
    list.cons_ref().map_or(Value::Nil, |cell| cell.car.get())
}

/// Fcdr of a list: the rest, nil for nil.
#[inline]
pub(super) fn list_cdr(list: &Value) -> Value {
    list.cons_ref().map_or(Value::Nil, |cell| cell.cdr.get())
}

/// Fnth: the Nth element, nil past the end.
pub(super) fn list_nth(list: &Value, n: usize) -> Value {
    let mut tail = *list;
    for _ in 0..n {
        tail = list_cdr(&tail);
    }
    list_car(&tail)
}

/// The number of conses in LIST (list_length without the circularity
/// check; the walks here read what they count).
pub(super) fn list_cons_count(list: &Value) -> usize {
    let mut count = 0;
    let mut tail = *list;
    while let Some((_, next)) = list_next(&tail) {
        count += 1;
        tail = next;
    }
    count
}

pub(crate) fn is_special_form_name(name: &str) -> bool {
    crate::lisp::primitives::generated_gnu_c_primitive_special_form(name)
}

impl Interpreter {
    /// GNU treats a symbol-with-position in function position as its bare
    /// symbol while `symbols-with-pos-enabled' is non-nil.  The byte compiler
    /// enables that mode while macroexpanding source forms, so this is part of
    /// ordinary evaluator dispatch rather than merely a predicate detail.
    pub(crate) fn callable_symbol_name(&self, value: &Value, env: &Env) -> Option<SymbolName> {
        if let Some(name) = value.symbol_cell() {
            return Some(name);
        }
        if crate::lisp::primitives::symbols_with_pos_enabled(self, env)
            && let Some((symbol, _)) = crate::lisp::primitives::symbol_with_pos_parts(self, value)
            && let Ok(name) = symbol.as_symbol_object()
        {
            return Some(name);
        }
        None
    }

    /// eval_sub. A symbol or a self-evaluating immediate returns before
    /// the quit, collection and depth steps; below the outermost
    /// evaluation that test is inlined into every caller, so an argument
    /// that is a variable or a constant costs its lookup alone and a form
    /// takes the out-of-line path.
    #[inline(always)]
    pub fn eval(&mut self, expr: &Value, env: &mut Env) -> Result<Value, LispError> {
        if self.lisp_eval_depth != 0 {
            return self.eval_nested(expr, env);
        }
        self.eval_sub(*expr, env)
    }

    /// `eval' below the outermost evaluation (a form's argument, whose
    /// form counted the depth): a form goes to eval_sub with no other
    /// test, and a symbol or immediate takes its fast way.
    #[inline(always)]
    fn eval_nested(&mut self, expr: &Value, env: &mut Env) -> Result<Value, LispError> {
        let state: &InterpreterState = self;
        if !expr.is_cons() && state.pending_termination.is_none() {
            if let Some(name) = expr.symbol_cell() {
                // SAFETY: `symbol_cell' answered for EXPR.
                if let Some(result) = unsafe { state.lookup_symbol_plain(*expr, env) } {
                    return result;
                }
                return self.lookup_symbol_global(&name);
            }
            if expr.is_nil_t_or_fixnum() {
                return Ok(*expr);
            }
        }
        self.eval_sub(*expr, env)
    }

    /// The form is taken, and handed to the helpers inlined here, as the
    /// word it is (eval_sub's `Lisp_Object form'): by reference it stays
    /// in a register only when the compiler promotes the argument for
    /// every caller, and each evaluation stores and reloads it when it
    /// does not.  The out-of-line entries are given a copy's address.
    #[inline(never)]
    fn eval_sub(&mut self, expr: Value, env: &mut Env) -> Result<Value, LispError> {
        // A form below the call gate (no termination or quit pending, the
        // depth within its bound): the entry tests read the state through
        // one borrow, and every other case takes the general entry.
        let state: &mut InterpreterState = self;
        if state.lisp_eval_depth as i64 >= state.call_depth_gate {
            let form = expr;
            return self.eval_sub_general(&form, env);
        }
        let Some(cell) = expr.cons_ref() else {
            let form = expr;
            return self.eval_inner(&form, env);
        };
        // eval.c:2502's maybe_gc, then the depth increment (see
        // `eval_sub_general').
        crate::lisp::native_comp::maybe_gc(self, env)?;
        let state: &mut InterpreterState = self;
        state.lisp_eval_depth += 1;
        // The depth counts frames on this stack, far below i64::MAX: the
        // compare is GNU's intmax_t one without a saturating conversion.
        // The gate is at most max_lisp_eval_depth (or below every depth),
        // refreshed by every store of it, so a depth within the gate is
        // within the bound; past it, `lisp_eval_depth_exceeded' compares
        // with max_lisp_eval_depth itself (a hook maybe_gc ran may have
        // stored it).
        if state.lisp_eval_depth as i64 > state.call_depth_gate && self.lisp_eval_depth_exceeded() {
            return Err(self.excessive_lisp_nesting(env));
        }
        let result = self.eval_cons(cell, env);
        self.lisp_eval_depth -= 1;
        result
    }

    /// eval_sub at the call gate, or with a termination or a quit pending.
    #[inline(never)]
    fn eval_sub_general(&mut self, expr: &Value, env: &mut Env) -> Result<Value, LispError> {
        if self.pending_termination.is_some() {
            return Err(LispError::Terminate(
                self.pending_termination()
                    .cloned()
                    .expect("checked pending termination"),
            ));
        }
        // eval_sub: a symbol or a self-evaluating object returns before the
        // quit, collection and depth tests; the body below is inlined here,
        // one function as eval_sub is (its result crossed two frames before).
        if !expr.is_cons() {
            return self.eval_inner(expr, env);
        }
        // eval.c:eval_sub checks for a pending quit after the symbol/scalar
        // fast paths and before GC, depth accounting, or form dispatch.
        self.maybe_quit(env)?;
        // eval.c:2502 calls maybe_gc after maybe_quit and before the depth
        // increment.  An active native call owns the conservative stack
        // scan; the ordinary interpreter collects when its consing counter
        // says alloc.c would.
        crate::lisp::native_comp::maybe_gc(self, env)?;
        let state: &mut InterpreterState = self;
        state.lisp_eval_depth += 1;
        let deeper = i64::try_from(state.lisp_eval_depth).unwrap_or(i64::MAX)
            > state.max_lisp_eval_depth_value();
        // eval.c:2504-2509.  GNU increments separately in `eval_sub' and
        // `Ffuncall'; this is the eval_sub half.  Public
        // `call_function_value' below owns the Ffuncall half, while direct
        // source dispatch stays on `call_function_value_named'.
        //   if (++lisp_eval_depth > max_lisp_eval_depth) {
        //     if (max_lisp_eval_depth < 100) max_lisp_eval_depth = 100;
        //     if (lisp_eval_depth > max_lisp_eval_depth)
        //       xsignal1 (Qexcessive_lisp_nesting, make_fixnum (lisp_eval_depth));
        //   }
        // Three things were wrong here (audit finding 105).  The limit came
        // from the GLOBAL cell, so `(let ((max-lisp-eval-depth 100)) ...)'
        // was invisible and a runaway recursion under a deliberately small
        // binding ran to completion.  It was multiplied by 384 and floored at
        // 307200, so the variable could not lower the limit at all.  And it
        // raised a plain `error' where GNU raises `excessive-lisp-nesting'
        // carrying the depth -- a condition this tree already defines
        // (eval.rs:732) and never signalled.
        if deeper && self.lisp_eval_depth_exceeded() {
            return Err(self.excessive_lisp_nesting(env));
        }
        if self.c_stack_test_due() && continuations::c_stack_overflowed() {
            self.lisp_eval_depth -= 1;
            return Err(self.c_stack_overflow(env));
        }
        let result = self.eval_inner(expr, env);
        self.lisp_eval_depth -= 1;
        result
    }

    /// eval.c's literal post-increment depth check.  DEFVAR_INT makes the
    /// limit an intmax_t field, so the evaluator reads it directly; only a
    /// depth that already exceeds a sub-100 value raises that live cell to
    /// 100 before deciding whether to signal.
    #[inline(always)]
    fn lisp_eval_depth_exceeded(&mut self) -> bool {
        let depth = i64::try_from(self.lisp_eval_depth).unwrap_or(i64::MAX);
        if depth <= self.max_lisp_eval_depth_value() {
            return false;
        }
        self.lisp_eval_depth_exceeded_slow(depth)
    }

    #[cold]
    fn lisp_eval_depth_exceeded_slow(&mut self, depth: i64) -> bool {
        if self.max_lisp_eval_depth_value() < 100 {
            if self.forwarded_variable_detached(&cached_symbol!("max-lisp-eval-depth").symbol()) {
                self.set_max_lisp_eval_depth_in_place(100);
            } else {
                self.set_symbol_value_cell("max-lisp-eval-depth", Value::Integer(100));
            }
        }
        depth > self.max_lisp_eval_depth_value()
    }

    #[inline(always)]
    fn eval_inner(&mut self, expr: &Value, env: &mut Env) -> Result<Value, LispError> {
        match expr.kind() {
            Kind::Nil
            | Kind::T
            | Kind::Integer(_)
            | Kind::BigInteger(_)
            | Kind::Float(_)
            | Kind::StringObject(_) => Ok(*expr),

            // lread.c constructs every nested object before eval_sub.
            // A vector is self-evaluating and keeps its reader identity.
            Kind::Vector(_) | Kind::LispRecord(_) | Kind::HashTable(_) | Kind::BoolVector(_) => {
                Ok(*expr)
            }

            Kind::SymbolWithPos(_)
                if crate::lisp::primitives::symbols_with_pos_enabled(self, env)
                    && crate::lisp::primitives::symbol_with_pos_parts(self, expr).is_some() =>
            {
                let Some((symbol, _)) = crate::lisp::primitives::symbol_with_pos_parts(self, expr)
                else {
                    return Ok(*expr);
                };
                let name = match symbol.kind() {
                    Kind::T => return Ok(Value::T),
                    Kind::Nil => return Ok(Value::Nil),
                    Kind::Symbol(name) => name,
                    _ => return Err(LispError::WrongTypeArgument("symbolp".into(), *expr)),
                };
                self.lookup_positioned_symbol(&name, expr, env)
            }

            Kind::BuiltinFunc(_)
            | Kind::NativeFunction(_)
            | Kind::Closure(_)
            | Kind::Buffer(_)
            | Kind::Marker(_)
            | Kind::Overlay(_)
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
            | Kind::NativeCompUnit(_)
            | Kind::Finalizer(_)
            | Kind::Unbound => Ok(*expr),

            Kind::Symbol(name) => self.lookup_symbol(&name, env),

            Kind::Cons(cell) => self.eval_cons(cell, env),
        }
    }

    /// eval_sub's form, whose cell is CELL.
    #[inline(always)]
    fn eval_cons(&mut self, cell: SharedCons, env: &mut Env) -> Result<Value, LispError> {
        // eval_sub: XCAR (form) read for its symbol (copied only
        // when it is something else), XCDR (form) held by its
        // cell, CHECK_LIST (original_args).
        let head = cell.car.get();
        let tail = cell.cdr.get();
        let args_cell: Option<SharedCons> = if tail.is_nil() {
            None
        } else if let Some(args) = tail.cons_ref() {
            Some(args)
        } else {
            return Err(eval_list_type_error(tail));
        };
        // eval_sub's SUBRP branch, for a head whose function cell holds a
        // C primitive itself: no resolution loop and no classification of
        // the cell beyond the subr's own arity.  The head is tested for a
        // symbol after CHECK_LIST, and its cell formed where its function
        // is read (`XSYMBOL (fun)->u.s.function').
        if let Some(name) = head.symbol_cell()
            && let Some(subr) = self.globals.function(&name).and_then(Value::builtin_ref)
        {
            match subr.descriptor().max_args_word() {
                maximum @ 0..=8 => {
                    return self.eval_fixed_subr(head, subr, maximum as usize, tail, env);
                }
                -1 => {
                    // SAFETY: max_args is UNEVALLED (the arm), so the
                    // subr holds its union's `unevalled'.
                    let body = unsafe { subr.descriptor().unevalled_entry() };
                    return self.eval_special_form(head, subr, body, tail, env);
                }
                -2 => {
                    return self.eval_many_subr(head, subr, tail, args_cell, env);
                }
                _ => {}
            }
        }
        self.eval_cons_call(head, args_cell, env)
    }

    /// eval_cons past the C primitives: a native-compiled function of
    /// fixed arity, or the general call. Out of line, so that eval_sub's
    /// register allocation is the subr arms' alone.
    #[inline(never)]
    fn eval_cons_call(
        &mut self,
        head: Value,
        args_cell: Option<SharedCons>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let head_symbol = head.symbol_cell();
        // A native-compiled function with lexical binding is a subr to
        // eval_sub too (SUBRP, not SUBR_NATIVE_COMPILED_DYNP), of fixed
        // arity or MANY, when the profiler, which times calls by name, is
        // off (see `finish_eval_call').
        if let Some(name) = head_symbol
            && let Some(native) = self
                .globals
                .function(&name)
                .and_then(Value::native_function_ref)
            && (native.register_counts() != 0 || native.many_registers())
            && !profiling()
        {
            if native.register_counts() != 0 {
                let tail = args_cell.map_or(Value::Nil, Value::Cons);
                return self.eval_fixed_native(head, native, tail, env);
            }
            // eval_sub reads the function cell after do_debug_on_call, so
            // that the definition the debugger left is the one called: a
            // call the debugger is to be entered at takes the general
            // call below, which resolves the cell there.
            if !self.debug_on_next_call() {
                return self.eval_many_native(head, native, args_cell, env);
            }
        }
        // eval_sub's `SYMBOLP (fun)': the head's word when it is a symbol
        // (nil excepted, which the call below quotes), a symbol with
        // position's symbol while the flag is set; the cell is formed
        // where the function cell is read (`XSYMBOL (fun)').
        let callable = if head_symbol.is_some() || head.word() == Value::T.word() {
            Some(head)
        } else {
            self.callable_symbol_name(&head, env).map(Value::Symbol)
        };
        // Regular function call
        self.eval_call(head, callable, args_cell, env)
    }

    /// `eval_call' for a form whose head NAME holds SUBR, a C primitive of
    /// at most eight fixed arguments (MAXIMUM): the frame recorded with the
    /// form's head and tail, the arguments counted and checked against both
    /// bounds, and MAXIMUM positions evaluated in order into eight slots
    /// (Fcar before and Fcdr after each evaluation, as eval_sub does, so
    /// a position past the list's end evaluates nil, and one the list
    /// grew to during an earlier argument's evaluation is evaluated too),
    /// and the subr's body called with them.
    #[inline(always)]
    fn eval_fixed_subr(
        &mut self,
        original_function: Value,
        subr: crate::lisp::types::BuiltinRef,
        maximum: usize,
        original_args: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let depth = self.backtrace_frames.len();
        self.push_unevaluated_backtrace_frame(original_function, &original_args);
        // eval_sub's do_debug_on_call (Qt) once its frame is recorded.
        if let Err(error) = self.debug_on_call_entry(false, depth, env) {
            return self.eval_call_argument_error(depth, true, error, env);
        }
        let nargs = match self.short_list_length(original_args, env) {
            Ok(count) => count,
            Err(error) => return self.eval_call_argument_error(depth, true, error, env),
        };
        if nargs < usize::from(subr.descriptor().min_args) || maximum < nargs {
            let error = LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                original_function,
                Value::Integer(nargs as i64),
            ]));
            return self.eval_call_argument_error(depth, true, error, env);
        }
        // eval_sub's `Lisp_Object argvals[8]': the slots past MAXIMUM are
        // never read, and each of the first MAXIMUM is written before the
        // arguments are read (the stack's scan, conservative, reads any
        // word).
        let mut argvals = [std::mem::MaybeUninit::<Value>::uninit(); 8];
        let mut args_left = original_args;
        // Each slot written through a cell once its evaluation returned,
        // as eval_sub stores `argvals[i]': an evaluation can collect, and
        // the collection reads the array (the stack's scan), a foreign
        // read of a `&mut' to a slot after which a store through it is
        // undefined under both aliasing models; shared cells survive it.
        let slots = std::cell::Cell::from_mut(&mut argvals[..]).as_slice_of_cells();
        for slot in &slots[..maximum] {
            let cell = args_left.cons_ref();
            let form = match cell {
                Some(cell) => cell.car.get(),
                None if args_left.is_nil() => Value::Nil,
                None => {
                    let error = LispError::WrongTypeArgument("listp".into(), args_left);
                    return self.eval_call_argument_error(depth, true, error, env);
                }
            };
            slot.set(std::mem::MaybeUninit::new(
                match self.eval_nested(&form, env) {
                    Ok(value) => value,
                    Err(error) => return self.eval_call_argument_error(depth, true, error, env),
                },
            ));
            args_left = cell.map_or(Value::Nil, |cell| cell.cdr.get());
        }
        // SAFETY: the loop wrote the first MAXIMUM slots.
        let argvals: &[Value] =
            unsafe { std::slice::from_raw_parts(argvals.as_ptr().cast::<Value>(), maximum) };
        self.set_backtrace_args(&argvals[..nargs]);
        self.capture_call_backtrace_context(|| subr == backtrace_eval_subr(), env);
        let args = argvals;
        // SAFETY: max_args is 0 to 8 (eval_cons's arm), so the subr holds
        // its union's `direct'.
        let result = match unsafe { subr.descriptor().evaluated_entry() } {
            Some(direct) => direct(self, args, env),
            None => self.call_resolved_subr(subr, args, env),
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_fixed_subr' for NATIVE, a native-compiled function in NAME's
    /// cell that takes its at most six fixed arguments in registers
    /// (`register_counts'): eval_sub's SUBRP branch, which checks the
    /// arity before any argument is evaluated, evaluates the maximum's
    /// positions into the slots and calls the function with them all (a
    /// missing optional nil, as funcall_subr pads it), the frame showing
    /// the arguments given. Inline in `eval_cons_call', out of eval_sub.
    #[inline(always)]
    fn eval_fixed_native(
        &mut self,
        original_function: Value,
        native: crate::lisp::types::NativeFunctionRef,
        original_args: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        // `register_counts' admits only an arity of zero to six.
        let maximum = native.max_args_word() as usize;
        let depth = self.backtrace_frames.len();
        self.push_unevaluated_backtrace_frame(original_function, &original_args);
        // eval_sub's do_debug_on_call (Qt) once its frame is recorded.
        if let Err(error) = self.debug_on_call_entry(false, depth, env) {
            return self.eval_call_argument_error(depth, true, error, env);
        }
        let nargs = match self.short_list_length(original_args, env) {
            Ok(count) => count,
            Err(error) => return self.eval_call_argument_error(depth, true, error, env),
        };
        if nargs < native.min_args() as usize || maximum < nargs {
            let error = LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                original_function,
                Value::Integer(nargs as i64),
            ]));
            return self.eval_call_argument_error(depth, true, error, env);
        }
        // As `eval_fixed_subr's slots.
        let mut argvals = [std::mem::MaybeUninit::<Value>::uninit(); 8];
        let mut args_left = original_args;
        // Each slot written through a cell once its evaluation returned,
        // as eval_sub stores `argvals[i]': an evaluation can collect, and
        // the collection reads the array (the stack's scan), a foreign
        // read of a `&mut' to a slot after which a store through it is
        // undefined under both aliasing models; shared cells survive it.
        let slots = std::cell::Cell::from_mut(&mut argvals[..]).as_slice_of_cells();
        for slot in &slots[..maximum] {
            let cell = args_left.cons_ref();
            let form = match cell {
                Some(cell) => cell.car.get(),
                None if args_left.is_nil() => Value::Nil,
                None => {
                    let error = LispError::WrongTypeArgument("listp".into(), args_left);
                    return self.eval_call_argument_error(depth, true, error, env);
                }
            };
            slot.set(std::mem::MaybeUninit::new(
                match self.eval_nested(&form, env) {
                    Ok(value) => value,
                    Err(error) => return self.eval_call_argument_error(depth, true, error, env),
                },
            ));
            args_left = cell.map_or(Value::Nil, |cell| cell.cdr.get());
        }
        // SAFETY: the loop wrote the first MAXIMUM slots.
        let argvals: &[Value] =
            unsafe { std::slice::from_raw_parts(argvals.as_ptr().cast::<Value>(), maximum) };
        self.set_backtrace_args(&argvals[..nargs]);
        // The callee is compiled Lisp, never eval.c's backtrace-eval.
        self.capture_call_backtrace_context(|| false, env);
        let result = crate::lisp::native_comp::call_function_inline(self, env, native, argvals);
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_call' for a form whose head NAME holds SUBR, a C primitive
    /// that takes any number of arguments (MANY): the frame recorded with
    /// the form's head and tail, the arguments counted and the minimum checked,
    /// and at most eight evaluated in order into eight slots (Fcdr before
    /// each evaluation, as eval_sub does, so a list an earlier argument's
    /// evaluation cut short ends the arguments there), and the subr's body
    /// called with those evaluated.  More arguments take the
    /// general call's rooted slots.
    #[inline(always)]
    fn eval_many_subr(
        &mut self,
        original_function: Value,
        subr: crate::lisp::types::BuiltinRef,
        original_args: Value,
        args_list: Option<SharedCons>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let depth = self.backtrace_frames.len();
        self.push_unevaluated_backtrace_frame(original_function, &original_args);
        // eval_sub's do_debug_on_call (Qt) once its frame is recorded.
        if let Err(error) = self.debug_on_call_entry(false, depth, env) {
            return self.eval_call_argument_error(depth, true, error, env);
        }
        let nargs = match self.short_list_length(original_args, env) {
            Ok(count) => count,
            Err(error) => return self.eval_call_argument_error(depth, true, error, env),
        };
        if nargs < usize::from(subr.descriptor().min_args) {
            let error = LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                original_function,
                Value::Integer(nargs as i64),
            ]));
            return self.eval_call_argument_error(depth, true, error, env);
        }
        if nargs > 8 {
            let prepared = FunctionResolution::DirectBuiltin(subr);
            return self.eval_call_rooted(
                depth,
                Some(original_function),
                prepared,
                args_list,
                nargs,
                env,
            );
        }
        // As `eval_fixed_subr's: only the slots evaluated are read.
        let mut argvals = [std::mem::MaybeUninit::<Value>::uninit(); 8];
        let mut args_left = original_args;
        let mut argnum = 0;
        // Written through cells, as `eval_fixed_subr's.
        let slots = std::cell::Cell::from_mut(&mut argvals[..]).as_slice_of_cells();
        for slot in &slots[..nargs] {
            let Some(cell) = args_left.cons_ref() else {
                break;
            };
            args_left = cell.cdr.get();
            slot.set(std::mem::MaybeUninit::new(
                match self.eval_nested(&cell.car.get(), env) {
                    Ok(value) => value,
                    Err(error) => return self.eval_call_argument_error(depth, true, error, env),
                },
            ));
            argnum += 1;
        }
        // SAFETY: the loop wrote the first ARGNUM slots.
        let args: &[Value] =
            unsafe { std::slice::from_raw_parts(argvals.as_ptr().cast::<Value>(), argnum) };
        self.set_backtrace_args(args);
        self.capture_call_backtrace_context(|| subr == backtrace_eval_subr(), env);
        // SAFETY: max_args is MANY (eval_cons's arm), so the subr holds
        // its union's `direct'.
        let result = match unsafe { subr.descriptor().evaluated_entry() } {
            Some(direct) => direct(self, args, env),
            None => self.call_resolved_subr(subr, args, env),
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_many_subr' for NATIVE, a native-compiled function in NAME's
    /// cell that takes its arguments as a vector (`many_registers', the
    /// arity of a lexical function with `&rest'): eval_sub's SUBRP branch
    /// for MANY, which checks the minimum before any argument is
    /// evaluated, evaluates at most the counted arguments (Fcdr before
    /// each evaluation, so a list an earlier argument's evaluation cut
    /// short ends the arguments there) and calls the function with those
    /// evaluated.  More than eight take the general call's rooted slots.
    /// The caller found the debugger not due at this call
    /// (debug_on_next_call), so the frame is recorded with no entry to it.
    #[inline(never)]
    fn eval_many_native(
        &mut self,
        original_function: Value,
        native: crate::lisp::types::NativeFunctionRef,
        args_list: Option<SharedCons>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let original_args = args_list.map_or(Value::Nil, Value::Cons);
        let depth = self.backtrace_frames.len();
        debug_assert!(!self.debug_on_next_call());
        self.push_unevaluated_backtrace_frame(original_function, &original_args);
        let nargs = match self.short_list_length(original_args, env) {
            Ok(count) => count,
            Err(error) => return self.eval_call_argument_error(depth, true, error, env),
        };
        if nargs < native.min_args() as usize {
            let error = LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                original_function,
                Value::Integer(nargs as i64),
            ]));
            return self.eval_call_argument_error(depth, true, error, env);
        }
        if nargs > 8 {
            let prepared = FunctionResolution::Resolved(Value::NativeFunction(native));
            return self.eval_call_rooted(
                depth,
                Some(original_function),
                prepared,
                args_list,
                nargs,
                env,
            );
        }
        // As `eval_fixed_subr's: only the slots evaluated are read.
        let mut argvals = [std::mem::MaybeUninit::<Value>::uninit(); 8];
        let mut args_left = original_args;
        let mut argnum = 0;
        // Written through cells, as `eval_fixed_subr's.
        let slots = std::cell::Cell::from_mut(&mut argvals[..]).as_slice_of_cells();
        for slot in &slots[..nargs] {
            let Some(cell) = args_left.cons_ref() else {
                break;
            };
            args_left = cell.cdr.get();
            slot.set(std::mem::MaybeUninit::new(
                match self.eval_nested(&cell.car.get(), env) {
                    Ok(value) => value,
                    Err(error) => return self.eval_call_argument_error(depth, true, error, env),
                },
            ));
            argnum += 1;
        }
        // eval_sub's `vals', which the frame records and the function is
        // given (`set_backtrace_args (..., vals, argnum)', `aMANY (argnum,
        // vals)').
        let vals = argvals.as_mut_ptr().cast::<Value>();
        // SAFETY: the loop wrote the first ARGNUM slots.
        let args: &[Value] = unsafe { std::slice::from_raw_parts(vals, argnum) };
        self.set_backtrace_args(args);
        // The callee is compiled Lisp, never eval.c's backtrace-eval.
        self.capture_call_backtrace_context(|| false, env);
        // SAFETY: VALS is this frame's array, its first ARGNUM slots
        // written, and ARGS is not used again; the backtrace frame keeps
        // the array's address, as GNU's does, and reads through it only.
        let result = unsafe {
            crate::lisp::native_comp::call_function_vector(self, env, native, (argnum, vals))
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_call' for a form whose head holds SUBR, a special form whose
    /// DEFUN is BODY: the frame recorded, the arguments counted and the
    /// minimum checked, and BODY called with the unevaluated arguments.
    #[inline(always)]
    fn eval_special_form(
        &mut self,
        original_function: Value,
        subr: crate::lisp::types::BuiltinRef,
        body: crate::lisp::primitives::UnevalledPrimitive,
        original_args: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        // Fquote of its one argument, and Ffunction of one that is no
        // lambda list, return it and run nothing: no frame of theirs can
        // be seen, so none is recorded, and one argument needs no count --
        // unless the debugger is to be entered at this call, on its frame.
        let quote = subr == crate::lisp::native_comp::abi::quote_subr();
        if (quote || subr == crate::lisp::native_comp::abi::function_subr())
            && !self.debug_on_next_call()
            && let Some(args) = original_args.cons_ref()
            && args.cdr.get().is_nil()
        {
            let argument = args.car.get();
            if quote || !argument.is_cons() {
                return Ok(argument);
            }
        }
        let depth = self.backtrace_frames.len();
        self.push_unevaluated_backtrace_frame(original_function, &original_args);
        // eval_sub's do_debug_on_call (Qt) once its frame is recorded.
        if let Err(error) = self.debug_on_call_entry(false, depth, env) {
            return self.eval_call_argument_error(depth, true, error, env);
        }
        let nargs = match self.short_list_length(original_args, env) {
            Ok(count) => count,
            Err(error) => return self.eval_call_argument_error(depth, true, error, env),
        };
        if nargs < usize::from(subr.descriptor().min_args) {
            let error = LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                original_function,
                Value::Integer(nargs as i64),
            ]));
            return self.eval_call_argument_error(depth, true, error, env);
        }
        let result = body(self, original_args, env);
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_list_length' of a form's arguments, inline for the usual
    /// zero to two elements. FOR_EACH_TAIL's one comparison before the
    /// second element can find a cycle only in a cell that is its own cdr,
    /// whose cdr is no nil; its quit check comes after the second element.
    #[inline(always)]
    fn short_list_length(&mut self, list: Value, env: &mut Env) -> Result<usize, LispError> {
        if list.is_nil() {
            return Ok(0);
        }
        if let Some(first) = list.cons_ref() {
            let rest = first.cdr.get();
            if rest.is_nil() {
                return Ok(1);
            }
            if let Some(second) = rest.cons_ref()
                && second.cdr.get().is_nil()
            {
                self.maybe_quit(env)?;
                return Ok(2);
            }
        }
        self.eval_list_length(list, env)
    }

    /// fns.c:list_length, including lisp.h:FOR_EACH_TAIL's cycle and
    /// quit checks.  No array of forms is allocated while counting.
    pub(super) fn eval_list_length(
        &mut self,
        mut tail: Value,
        env: &mut Env,
    ) -> Result<usize, LispError> {
        let mut length = 0;
        let mut tortoise = tail;
        let mut maximum = 2usize;
        let mut remaining = 0isize;
        let mut quit_count = 2u16;
        while let Some(cell) = tail.cons_ref() {
            length += 1;
            tail = cell.cdr.get();
            quit_count = quit_count.wrapping_sub(1);
            let compare = if quit_count != 0 {
                true
            } else {
                self.maybe_quit(env)?;
                remaining -= 1;
                remaining > 0
            };
            if compare {
                if tail.word() == tortoise.word() {
                    return Err(LispError::SignalValue(Value::list([
                        Value::symbol("circular-list"),
                        tail,
                    ])));
                }
            } else {
                maximum <<= 1;
                quit_count = maximum as u16;
                remaining = (maximum >> u16::BITS) as isize;
                tortoise = tail;
            }
        }
        if tail.is_nil() {
            Ok(length)
        } else {
            Err(LispError::WrongTypeArgument("listp".into(), tail))
        }
    }

    /// eval_sub's general call of the form whose head is
    /// ORIGINAL_FUNCTION: CALLABLE is the bare symbol's word when the
    /// head is SYMBOLP (nil aside), None for a head Ffunction quotes.
    #[inline(always)]
    pub(super) fn eval_call(
        &mut self,
        original_function: Value,
        callable: Option<Value>,
        args_list: Option<SharedCons>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        // GNU resolves the function cell before evaluating any argument.
        // Keep that observable ordering while retaining a direct native
        // verdict instead of materializing `BuiltinFunc' on every ordinary
        // source call.
        //
        // eval_sub records the call, with its unevaluated argument forms,
        // before it resolves the function cell and while the arguments
        // evaluate: a void function or an error inside an argument reaches
        // `handler-bind' handlers and backtraces with this frame innermost.
        let depth = self.backtrace_frames.len();
        let unevald_frame = callable.is_some();
        let original_args = args_list.map_or(Value::Nil, Value::Cons);
        if unevald_frame {
            self.push_unevaluated_backtrace_frame(original_function, &original_args);
            if let Err(error) = self.debug_on_call_entry(false, depth, env) {
                return self.eval_call_argument_error(depth, true, error, env);
            }
        }
        let prepared = loop {
            let resolution = if let Some(symbol) = callable {
                // SAFETY: CALLABLE is a bare symbol's word.
                let name = unsafe { SymbolName::of_word(symbol.word()) };
                self.resolve_symbol_call(&name, env)
            } else {
                // eval_sub quotes a non-symbol function with Ffunction;
                // evaluating an arbitrary form here would execute code in
                // function position that GNU never executes.
                self.sf_function(&Value::list([original_function]), env)
                    .map(FunctionResolution::Resolved)
            };
            let resolution = match resolution {
                Ok(resolution) => resolution,
                Err(error) => {
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
            };
            let FunctionResolution::Resolved(function) = resolution else {
                break resolution;
            };
            // eval_sub classifies the resolved function BEFORE list_length
            // or any argument evaluation.  Invalid function cells report
            // the original callee, not the object found in that cell.
            match function.kind() {
                Kind::BuiltinFunc(subr) => break FunctionResolution::DirectBuiltin(subr),
                Kind::Closure(_) | Kind::NativeFunction(_) | Kind::ModuleFunction(_) => {
                    break resolution;
                }
                Kind::Cons(cell) => match function_head(cell.car.get()) {
                    FunctionHead::Lambda => break resolution,
                    FunctionHead::Autoload => {
                        let result = primitives::call(
                            self,
                            "autoload-do-load",
                            &[function, original_function, Value::Nil],
                            env,
                        );
                        if let Err(error) = result {
                            return self.eval_call_argument_error(depth, unevald_frame, error, env);
                        }
                        // GNU retries the original callee after loading:
                        // the file can define a subr alias, lambda or macro.
                    }
                    FunctionHead::Macro => {
                        let result = self.with_macro_lexical_binding(
                            super::macros::MacroCaller::EvalSub,
                            env,
                            |interp, env| {
                                // apply1 spreads the unevaluated forms only
                                // after the macro's dynamic bindings exist.
                                let nargs = interp.eval_list_length(original_args, env)?;
                                let args: smallvec::SmallVec<[Value; 8]> =
                                    list_forms(&original_args).take(nargs).collect();
                                // Past eight the forms are on the heap,
                                // recorded for the collector as Fapply's
                                // SAFE_ALLOCA_LISP array is.
                                if args.spilled() {
                                    let forms = args.as_slice();
                                    return interp.with_lisp_stack_roots(&forms, |interp| {
                                        interp.call_function_value(cell.cdr.get(), None, forms, env)
                                    });
                                }
                                interp.call_function_value(cell.cdr.get(), None, &args, env)
                            },
                        );
                        let result = result.and_then(|expanded| self.eval(&expanded, env));
                        let result = self.settle_call_result(depth, result, env);
                        self.truncate_backtrace_frames(depth);
                        return result;
                    }
                    FunctionHead::Other => {
                        return self.eval_call_argument_error(
                            depth,
                            unevald_frame,
                            invalid_function(original_function),
                            env,
                        );
                    }
                },
                Kind::Nil => {
                    let error = LispError::SignalValue(Value::list([
                        Value::symbol("void-function"),
                        original_function,
                    ]));
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
                _ => {
                    return self.eval_call_argument_error(
                        depth,
                        unevald_frame,
                        invalid_function(original_function),
                        env,
                    );
                }
            }
        };
        let mut args_left = original_args;
        let nargs = match self.short_list_length(args_left, env) {
            Ok(count) => count,
            Err(error) => {
                return self.eval_call_argument_error(depth, unevald_frame, error, env);
            }
        };
        // eval_sub reads arity from the actual subr object. The resolution
        // loop has classified it already, including UNEVALLED subrs. Keep
        // that single pointer instead of reconstructing an optional copy of
        // NameFacts and decoding the same function value a second time.
        // Besides extra work, the copied optional metadata left a one-byte
        // spill beside stale pointer bytes across collecting special forms.
        let subr = match &prepared {
            FunctionResolution::DirectBuiltin(subr) => Some(*subr),
            FunctionResolution::Resolved(_) => None,
        };
        // eval_sub checks both bounds before evaluating a subr's arguments.
        if let Some(subr) = subr {
            let descriptor = subr.descriptor();
            if nargs < usize::from(descriptor.min_args)
                || matches!(descriptor.max_args(), NativeMaxArgs::Fixed(maximum)
                    if usize::from(maximum) < nargs)
            {
                let error = LispError::SignalValue(Value::list([
                    Value::symbol("wrong-number-of-arguments"),
                    original_function,
                    Value::Integer(nargs as i64),
                ]));
                return self.eval_call_argument_error(depth, unevald_frame, error, env);
            }
            if descriptor.max_args_word() == -1 {
                // SAFETY: max_args is UNEVALLED (the test), so the subr
                // holds its union's `unevalled'.
                let body = unsafe { descriptor.unevalled_entry() };
                let result = body(self, original_args, env);
                let result = self.settle_call_result(depth, result, env);
                self.truncate_backtrace_frames(depth);
                return result;
            }
        } else if let FunctionResolution::Resolved(function) = &prepared
            && let Some(native) = function.native_function_ref()
            && !native.is_dynamic()
        {
            // A native-compiled function is a subr there too (SUBRP), with
            // a negative maximum for MANY; one compiled with dynamic
            // binding (SUBR_NATIVE_COMPILED_DYNP) is apply_lambda's, which
            // checks after the arguments.
            let maximum = native.max_args_word();
            if (nargs as i64) < i64::from(native.min_args())
                || (maximum >= 0 && i64::from(maximum) < nargs as i64)
            {
                let error = LispError::SignalValue(Value::list([
                    Value::symbol("wrong-number-of-arguments"),
                    original_function,
                    Value::Integer(nargs as i64),
                ]));
                return self.eval_call_argument_error(depth, unevald_frame, error, env);
            }
        }
        let fixed_max = subr.and_then(|subr| match subr.descriptor().max_args() {
            NativeMaxArgs::Fixed(maximum) if maximum <= 8 => Some(maximum),
            _ => None,
        });
        if nargs > 8 {
            return self.eval_call_rooted(depth, callable, prepared, args_list, nargs, env);
        }
        // eval_sub has eight stack slots for fixed subrs; apply_lambda and
        // MANY subrs are bounded by the count taken before evaluation.  All
        // slots are initialized, and mutable source lists cannot grow this
        // storage.  Values in the array remain visible to the stack scan.
        let mut argvals = [Value::Nil; 8];
        let limit = fixed_max.map_or(nargs, usize::from);
        let mut argnum = 0usize;
        // Written through cells, as `eval_fixed_subr's.
        let slots = std::cell::Cell::from_mut(&mut argvals[..]).as_slice_of_cells();
        for slot in &slots[..limit] {
            let cell = match args_left.cons_ref() {
                Some(cell) => Some(cell),
                None if subr.is_some() && fixed_max.is_none() => break,
                None if args_left.is_nil() => None,
                None => {
                    let error = LispError::WrongTypeArgument("listp".into(), args_left);
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
            };
            let form = cell.map_or(Value::Nil, |cell| cell.car.get());
            // MANY and apply_lambda advance before evaluation.  Fixed
            // subrs advance afterwards and evaluate all optional positions.
            if fixed_max.is_none() {
                args_left = cell.map_or(Value::Nil, |cell| cell.cdr.get());
            }
            slot.set(match self.eval(&form, env) {
                Ok(value) => value,
                Err(error) => {
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
            });
            if fixed_max.is_some() {
                args_left = cell.map_or(Value::Nil, |cell| cell.cdr.get());
            }
            argnum += 1;
        }
        let backtrace_argc = if fixed_max.is_some() { nargs } else { argnum };
        self.finish_eval_call(
            depth,
            callable,
            prepared,
            &argvals[..argnum],
            backtrace_argc,
            env,
        )
    }

    /// `finish_eval_call' for a native-compiled function or a byte-code
    /// function: the frame recorded for the call takes the evaluated
    /// arguments, the function runs under it, and the frame is popped.
    #[inline(never)]
    fn eval_call_compiled(
        &mut self,
        depth: usize,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        self.set_backtrace_args(args);
        // The callee is compiled Lisp, never eval.c's backtrace-eval.
        self.capture_call_backtrace_context(|| false, env);
        // A native callee is tested first: the closure's test is not made
        // for it, and its usual call is made here.
        let result = if let Some(native) = func.native_function_ref() {
            crate::lisp::native_comp::call_function_inline(self, env, native, args)
        } else if let Some(closure) = func.closure_ref() {
            self.execute_bytecode_funcall_body(closure, args, env)
        } else {
            unreachable!("a native-compiled or byte-code function")
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `eval_call' past eight arguments: SAFE_ALLOCA_LISP's array.
    #[inline(never)]
    fn eval_call_rooted(
        &mut self,
        depth: usize,
        callable: Option<Value>,
        prepared: FunctionResolution,
        args_list: Option<SharedCons>,
        nargs: usize,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let unevald_frame = callable.is_some();
        // eval_sub's vector of evaluated arguments (a subr that is MANY or
        // takes more than eight) stops where the list ends; a
        // native-compiled function with lexical binding is such a subr
        // (SUBRP, not SUBR_NATIVE_COMPILED_DYNP).  apply_lambda evaluates
        // Fcar of the list for every counted position.
        let many = match &prepared {
            FunctionResolution::DirectBuiltin(_) => true,
            FunctionResolution::Resolved(func) => match func.kind() {
                Kind::BuiltinFunc(_) => true,
                Kind::NativeFunction(native) => !native.is_dynamic(),
                _ => false,
            },
        };
        let mut args = crate::lisp::alloc::RootedVec::with_capacity(nargs);
        let mut args_left = args_list.map_or(Value::Nil, Value::Cons);
        for _ in 0..nargs {
            let form = match args_left.kind() {
                Kind::Cons(cell) => {
                    args_left = cell.cdr.get();
                    cell.car.get()
                }
                _ if many => break,
                Kind::Nil => Value::Nil,
                _ => {
                    let error = LispError::WrongTypeArgument("listp".into(), args_left);
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
            };
            match self.eval(&form, env) {
                Ok(value) => args.push(value),
                Err(error) => {
                    return self.eval_call_argument_error(depth, unevald_frame, error, env);
                }
            }
        }
        self.finish_eval_call(depth, callable, prepared, &args, args.len(), env)
    }

    /// An argument's evaluation signaled: the frame recorded before the
    /// arguments settles the error and is popped.
    #[cold]
    fn eval_call_argument_error(
        &mut self,
        depth: usize,
        unevald_frame: bool,
        error: LispError,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if unevald_frame {
            let result = self.settle_frame_result(Err(error), env);
            self.truncate_backtrace_frames(depth);
            return result;
        }
        Err(error)
    }

    #[inline(always)]
    fn finish_eval_call(
        &mut self,
        depth: usize,
        callable: Option<Value>,
        prepared: FunctionResolution,
        args: &[Value],
        backtrace_argc: usize,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let builtin = match &prepared {
            FunctionResolution::DirectBuiltin(subr) => Some(*subr),
            FunctionResolution::Resolved(func) => func.builtin_ref(),
        };
        if let Some(subr) = builtin {
            if callable.is_some() {
                self.set_backtrace_args(&args[..backtrace_argc]);
            } else {
                self.push_backtrace_frame_borrowed(
                    Value::BuiltinFunc(subr),
                    &args[..backtrace_argc],
                );
            }
            self.capture_call_backtrace_context(|| subr == backtrace_eval_subr(), env);
            let result = self.call_resolved_subr(subr, args, env).map_err(|error| {
                Self::builtin_call_error(subr.as_str(), backtrace_argc, false, error)
            });
            let result = self.settle_call_result(depth, result, env);
            self.truncate_backtrace_frames(depth);
            return result;
        }
        match (callable, prepared) {
            // eval_sub's apply_lambda for an interpreted closure: the frame
            // recorded for the call takes the evaluated arguments, and
            // funcall_lambda runs under it.
            (Some(_), FunctionResolution::Resolved(func))
                if matches!(func.kind(), Kind::Closure(closure) if !closure.is_bytecode())
                    && self.pending_termination().is_none()
                    && !profiling() =>
            {
                self.set_backtrace_args(args);
                // An interpreted closure is never eval.c's backtrace-eval.
                self.capture_call_backtrace_context(|| false, env);
                let result = self.funcall_interpreted_lambda(func, args, env);
                let result = self.settle_call_result(depth, result, env);
                self.truncate_backtrace_frames(depth);
                result
            }
            // eval_sub's own call of a native-compiled subr (funcall_subr)
            // or, through apply_lambda, of a byte-code function: the frame
            // recorded for the call takes the evaluated arguments, as for
            // a subr or an interpreted closure above.
            (Some(_), FunctionResolution::Resolved(func))
                if (func.native_function_ref().is_some()
                    || func
                        .closure_ref()
                        .is_some_and(|closure| closure.is_bytecode()))
                    && self.pending_termination().is_none()
                    && !profiling() =>
            {
                self.eval_call_compiled(depth, func, args, env)
            }
            (Some(symbol), FunctionResolution::Resolved(func)) => {
                // The call's own frame takes the place of eval_sub's, and
                // the debug-on-exit mark do_debug_on_call left on it.
                let marked = self.frame_debug_on_exit(depth);
                self.pop_backtrace_frame();
                // SAFETY: CALLABLE is a bare symbol's word.
                let name = unsafe { SymbolName::of_word(symbol.word()) };
                let name = Some(CallName::Symbol(&name));
                self.call_function_value_named(func, name, args, env, false, marked)
            }
            (None, FunctionResolution::Resolved(func)) => {
                self.call_function_value_named(func, None, args, env, false, false)
            }
            (_, FunctionResolution::DirectBuiltin(_)) => {
                unreachable!("subrs were dispatched above")
            }
        }
    }

    pub fn call_function_value(
        &mut self,
        func: Value,
        original_name: Option<&str>,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        match original_name {
            None => self.funcall_value(func, args, env),
            Some(_) => self.call_function_value_general(func, original_name, args, env),
        }
    }

    /// eval.c:Ffuncall of FUNC on ARGS from Rust, with no call name to
    /// record (mapcar1's `call1', a hook's function): the call's two words
    /// and the environment Rust passes beside them, in the argument
    /// registers, as Ffuncall takes NARGS and ARGS.  When nothing else
    /// happens on the way in, `plain_funcall's two ways are taken here with
    /// every test of the way settled without a call, so that the
    /// arguments stay where they came until they are passed on.  The
    /// collection gate is settled first, as maybe_gc's test whatever runs
    /// (`plain_collection_cannot_be_due'); then a byte-code closure whose
    /// entry the thread's table holds (`cached_entry_program') is run at
    /// once, and a subr or a native-compiled function called as Bcall's
    /// `call_plain' calls them, each with its record written into the
    /// room the backtrace has for it (`enter_fitting_funcall').  A case
    /// those tests leave open (a collection maybe due, a runtime lent to a
    /// loader callback, collections stressed, the entry not yet found, no
    /// room for the record) goes on out of line
    /// (`funcall_value_otherwise'), from where it began.
    pub(crate) fn funcall_value(
        &mut self,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if !self.plain_collection_cannot_be_due() {
            return self.funcall_value_otherwise(func, args, env);
        }
        let name = func.symbol_cell();
        let function = match name {
            Some(name) => name.cell().function.get(),
            None => func,
        };
        if let Some(closure) = function.closure_ref() {
            if !closure.is_bytecode() || !self.plain_bcall_entry() {
                return self.call_function_value_general(func, None, args, env);
            }
            if let Some(entry) = crate::lisp::bytecode::verify::cached_entry_program(closure)
                && let Some(depth) = self.enter_fitting_funcall(func, args)
            {
                // The call and Ffuncall's exit of it, the record popped.
                return crate::lisp::bytecode::vm::funcall_entry_recorded(
                    self,
                    closure,
                    Some(entry),
                    args,
                    env,
                    depth,
                );
            }
        } else if let Some(callee) = self.plain_bcall_callee(function) {
            if let Some(depth) = self.enter_fitting_funcall(func, args) {
                let result = match callee {
                    super::PlainCallee::Native(native) => {
                        crate::lisp::native_comp::call_function(self, env, native, args)
                    }
                    // SAFETY: plain_bcall_callee takes no special form.
                    super::PlainCallee::Subr(subr) => unsafe {
                        self.call_subr(subr, args, env, true)
                    },
                };
                let result = self.settle_call_result(depth, result, env);
                self.leave_plain_funcall(depth);
                return result;
            }
        } else {
            return self.call_function_value_general(func, None, args, env);
        }
        self.funcall_value_otherwise(func, args, env)
    }

    /// `funcall_value' where a test of its way in was left open: the way
    /// taken again from the start with the tests that call
    /// (`plain_funcall'), and Ffuncall's general way past it.
    #[cold]
    #[inline(never)]
    fn funcall_value_otherwise(
        &mut self,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if let Some(result) = self.plain_funcall(func, args, env) {
            return result;
        }
        self.call_function_value_general(func, None, args, env)
    }

    /// `call_function_value' past its plain funcall: out of line, so that
    /// the plain call's caller saves only the registers that call uses.
    #[inline(never)]
    fn call_function_value_general(
        &mut self,
        func: Value,
        original_name: Option<&str>,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        self.begin_funcall(env)?;
        let result = match original_name {
            None => self.funcall_unnamed(func, args, env),
            Some(name) => self.call_function_value_named(
                func,
                Some(CallName::Text(name)),
                args,
                env,
                true,
                false,
            ),
        };
        self.end_funcall();
        result
    }

    /// Ffuncall from Rust when nothing else happens on the way in, as
    /// Bcall finds it (`plain_bcall_entry', whose gate holds the
    /// debugger's stop at the next call; no fatal signal for maybe_quit
    /// and no collection due): a byte-code closure (FUNC, or the one in
    /// its function cell) run at once, as `funcall_unnamed' would reach
    /// it, its frame entered in this one (`funcall_closure_in_place'),
    /// and a subr or a native-compiled function called as Bcall's
    /// `call_plain' calls them, the frame recorded around the call.
    /// None, with nothing changed, for any other case.
    #[inline(always)]
    fn plain_funcall(
        &mut self,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Option<Result<Value, LispError>> {
        let name = func.symbol_cell();
        let function = match name {
            Some(name) => name.cell().function.get(),
            None => func,
        };
        if let Some(closure) = function.closure_ref() {
            if !closure.is_bytecode()
                || !self.plain_bcall_entry()
                || !crate::lisp::native_comp::collection_cannot_be_due(self)
            {
                return None;
            }
            let depth = self.enter_plain_funcall(func, args);
            // The call and Ffuncall's exit of it, the record popped.
            return Some(crate::lisp::bytecode::vm::funcall_closure_recorded(
                self, closure, args, env, depth,
            ));
        }
        let callee = self.plain_bcall_callee(function)?;
        if !crate::lisp::native_comp::collection_cannot_be_due(self) {
            return None;
        }
        let depth = self.enter_plain_funcall(func, args);
        let result = match callee {
            super::PlainCallee::Native(native) => {
                crate::lisp::native_comp::call_function(self, env, native, args)
            }
            // SAFETY: plain_bcall_callee takes no special form.
            super::PlainCallee::Subr(subr) => unsafe { self.call_subr(subr, args, env, true) },
        };
        let result = self.settle_call_result(depth, result, env);
        self.leave_plain_funcall(depth);
        Some(result)
    }

    /// Ffuncall with no call name to record (mapcar, apply, sort and
    /// funcall itself): the frame names FUNC with the borrowed arguments,
    /// as `call_function_value_named' records it, written and popped in
    /// place, then maybe_gc and funcall_general on the live cell.
    #[inline(always)]
    fn funcall_unnamed(
        &mut self,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if self.pending_termination().is_some() {
            return Err(LispError::Terminate(
                self.pending_termination()
                    .cloned()
                    .expect("checked pending termination"),
            ));
        }
        let depth = self.backtrace_frames.len();
        self.push_backtrace_frame_borrowed(func, args);
        self.capture_current_backtrace_context(None, env, None);
        let entry = crate::lisp::native_comp::maybe_gc(self, env)
            .and_then(|()| self.debug_on_call_entry(true, depth, env));
        let result = match entry {
            Err(error) => Err(error),
            Ok(()) => match self.call_subr_directly(&func, args, env, true) {
                Some(result) => result,
                None => self.call_function_body(func, None, args, env, true),
            },
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// `call_function_value' with the call's name as a symbol in hand: the
    /// frame records that symbol, where a text name was interned again
    /// for every call (each macro expansion of interpreted code).
    /// `call_function_value' of FUNC named by the symbol NAME when there
    /// is one (Ffuncall's ORIGINAL_FUN), as `call_function_value_as'.
    pub(crate) fn call_function_value_named_by(
        &mut self,
        func: Value,
        name: Option<SymbolName>,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        match name {
            Some(name) => self.call_function_value_as(func, &name, args, env),
            None => self.call_function_value(func, None, args, env),
        }
    }

    pub(crate) fn call_function_value_as(
        &mut self,
        func: Value,
        name: &SymbolName,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        self.begin_funcall(env)?;
        let result = self.call_function_value_named(
            func,
            Some(CallName::Symbol(name)),
            args,
            env,
            true,
            false,
        );
        self.end_funcall();
        result
    }

    /// The debugger a marked frame enters as its call returns VALUE: the
    /// call's `lisp_eval_depth--' comes first, and the debugger's value
    /// is the call's (`val = call_debugger (list2 (Qexit, val))').
    #[cold]
    #[inline(never)]
    pub(crate) fn call_exit_debugger(
        &mut self,
        value: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let depth = self.lisp_eval_depth;
        self.lisp_eval_depth = depth.saturating_sub(1);
        let result = self.call_debugger(Value::list([Value::symbol("exit"), value]), env);
        self.lisp_eval_depth = depth;
        result
    }

    /// eval.c's `if (debug_on_next_call) do_debug_on_call (code, count)'
    /// once a call has recorded its frame at DEPTH: eval_sub's code is t,
    /// Ffuncall's and Bcall's `lambda'.  The gate sends every call to the
    /// entries that make this test while the flag is set
    /// (`refresh_call_depth_gate').
    #[inline(always)]
    pub(crate) fn debug_on_call_entry(
        &mut self,
        funcall: bool,
        depth: usize,
        env: &mut Env,
    ) -> Result<(), LispError> {
        if self.debug_on_next_call() {
            return self.do_debug_on_call(funcall, depth, env);
        }
        Ok(())
    }

    /// eval.c:do_debug_on_call: the flag cleared, the call's frame marked
    /// to enter the debugger again on exit, and the debugger entered with
    /// (CODE); its value is ignored.
    #[cold]
    #[inline(never)]
    fn do_debug_on_call(
        &mut self,
        funcall: bool,
        depth: usize,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.clear_debug_on_next_call();
        self.set_frame_debug_on_exit(depth, true);
        let code = if funcall {
            Value::Symbol(cached_symbol!("lambda").symbol())
        } else {
            Value::T
        };
        self.call_debugger(Value::list([code]), env).map(drop)
    }

    /// eval.c:max_ensure_room: ROOM more levels below max-lisp-eval-depth
    /// for F, taken from lisp-eval-depth-reserve and given back after it
    /// (restore_stack_limits).
    pub(crate) fn with_ensured_room<T>(&mut self, room: i64, f: impl FnOnce(&mut Self) -> T) -> T {
        let integer = |interp: &Self, name: &str| {
            interp
                .global_binding_value(name)
                .and_then(|value| value.as_integer().ok())
                .unwrap_or(0)
        };
        let old_depth = self.max_lisp_eval_depth_value();
        let reserve = integer(self, "lisp-eval-depth-reserve");
        let sum = (self.lisp_eval_depth as i64).saturating_add(room);
        let diff = (sum - old_depth).min(reserve);
        if diff <= 0 {
            return f(self);
        }
        self.store_stack_limits(old_depth + diff, reserve - diff);
        let result = f(self);
        let reserve = integer(self, "lisp-eval-depth-reserve");
        let raised = self.max_lisp_eval_depth_value();
        self.store_stack_limits(old_depth, reserve + raised - old_depth);
        result
    }

    /// max-lisp-eval-depth and lisp-eval-depth-reserve stored as the C
    /// core's assignments do.
    fn store_stack_limits(&mut self, depth: i64, reserve: i64) {
        if self.forwarded_variable_detached(&cached_symbol!("max-lisp-eval-depth").symbol()) {
            self.set_max_lisp_eval_depth_in_place(depth);
        } else {
            self.set_symbol_value_cell("max-lisp-eval-depth", Value::Integer(depth));
        }
        self.set_symbol_value_cell("lisp-eval-depth-reserve", Value::Integer(reserve));
    }

    /// eval.c:call_debugger.  The C path specbinds the debugger control
    /// variables around apply1(Vdebugger, arg); keep those bindings in the
    /// same dynamic scope for native Ffuncall exits.  The debugger gets
    /// room for its printing (max_ensure_room (100)), and the input event
    /// count it was entered at is kept (`internal-when-entered-debugger').
    pub(crate) fn call_debugger(&mut self, arg: Value, env: &mut Env) -> Result<Value, LispError> {
        self.with_ensured_room(100, |interp| interp.call_debugger_with_room(arg, env))
    }

    fn call_debugger_with_room(&mut self, arg: Value, env: &mut Env) -> Result<Value, LispError> {
        self.clear_debug_on_next_call();
        let events = self
            .symbol_value_key(cached_symbol!("num-nonmacro-input-events"))
            .unwrap_or(Value::Integer(0));
        self.set_symbol_value_key(cached_symbol!("internal-when-entered-debugger"), events);
        let mut restores = Vec::with_capacity(4);
        for (name, value) in [
            ("debugger-may-continue", Value::T),
            ("inhibit-redisplay", Value::Nil),
            ("inhibit-debugger", Value::T),
            ("inhibit-changing-match-data", Value::Nil),
        ] {
            match self.bind_special_dynamic(name, value, env) {
                Ok(restore) => restores.push(restore),
                Err(error) => {
                    for restore in restores.into_iter().rev() {
                        let _ = self.restore_special_binding_with_error(restore, &error, env);
                    }
                    return Err(error);
                }
            }
        }

        let debugger = self
            .symbol_value_key(cached_symbol!("debugger"))
            .unwrap_or(Value::Nil);
        // apply1 (Vdebugger, arg): ARG's elements are the debugger's
        // arguments, as debug.el's (debug &rest ARGS) reads them.
        let args: smallvec::SmallVec<[Value; 4]> = list_forms(&arg).collect();
        // Past four on the heap, recorded for the collector as Fapply's
        // SAFE_ALLOCA_LISP array is.
        let result = if args.spilled() {
            let values = args.as_slice();
            self.with_lisp_stack_roots(&values, |interp| {
                interp.call_function_value(debugger, None, values, env)
            })
        } else {
            self.call_function_value(debugger, None, &args, env)
        };
        for restore in restores.into_iter().rev() {
            self.restore_special_binding_carrying(restore, &result, env)?;
        }
        result
    }

    /// eval.c:Ffuncall's entry sequence.  Generated code uses the same
    /// boundary before it dispatches an already encoded Lisp_Object vector.
    #[inline(always)]
    pub(crate) fn begin_funcall(&mut self, env: &mut Env) -> Result<(), LispError> {
        self.maybe_quit(env)?;
        self.lisp_eval_depth += 1;
        if self.lisp_eval_depth_exceeded() {
            return Err(self.excessive_lisp_nesting(env));
        }
        if self.c_stack_test_due() && continuations::c_stack_overflowed() {
            self.lisp_eval_depth -= 1;
            return Err(self.c_stack_overflow(env));
        }
        Ok(())
    }

    /// eval_sub's and Ffuncall's `xsignal1 (Qexcessive_lisp_nesting,
    /// make_fixnum (lisp_eval_depth))': signal_or_quit runs at the depth
    /// reached, so a `handler-bind' handler's max_ensure_room counts from
    /// it, and the depth goes back as the signal leaves the call.
    #[cold]
    #[inline(never)]
    fn excessive_lisp_nesting(&mut self, env: &mut Env) -> LispError {
        let reached = self.lisp_eval_depth;
        let error = self.signal_or_quit(
            LispError::SignalValue(Value::list([
                Value::symbol("excessive-lisp-nesting"),
                Value::Integer(reached as i64),
            ])),
            env,
        );
        self.lisp_eval_depth -= 1;
        error
    }

    /// bytecode.c's Bcall entry: maybe_quit, then the depth test, which
    /// signals a plain `error' where Ffuncall's signals
    /// `excessive-lisp-nesting'.
    #[inline(always)]
    pub(crate) fn begin_bytecode_call(&mut self, env: &mut Env) -> Result<(), LispError> {
        self.maybe_quit(env)?;
        self.lisp_eval_depth += 1;
        if self.lisp_eval_depth_exceeded() {
            self.lisp_eval_depth -= 1;
            return Err(crate::lisp::primitives::values::doprnt_error(
                self,
                "Lisp nesting exceeds `max-lisp-eval-depth'",
                &[],
            ));
        }
        if self.c_stack_test_due() && continuations::c_stack_overflowed() {
            self.lisp_eval_depth -= 1;
            return Err(self.c_stack_overflow(env));
        }
        Ok(())
    }

    /// eval.c:maybe_quit/probably_quit/process_quit_flag for the Lisp-visible
    /// quit state.  Platform pending-signal delivery remains owned by the
    /// process/terminal layer; once it sets quit-flag, this is the exact C
    /// dispatch among kill-emacs, throw-on-input, and ordinary quit.
    #[inline(always)]
    pub(crate) fn maybe_quit(&mut self, env: &mut Env) -> Result<(), LispError> {
        // lisp.h:maybe_quit first reads Vquit_flag directly and returns on
        // the overwhelmingly common nil case.  These are eval.c's forwarded
        // cells, not symbol-name lookups.
        if self.quit_check_clear() {
            return Ok(());
        }
        self.probably_quit(env)
    }

    /// maybe_quit's first test: no quit and no signal pending, nothing
    /// for probably_quit to run.
    #[inline(always)]
    pub(crate) fn quit_check_clear(&self) -> bool {
        self.quit_flag_is_nil() && !primitives::atimer::signals_pending()
    }

    /// eval.c:probably_quit: a fatal signal's terminate_due_to_signal (whose
    /// handler here left it to this check), then process_quit_flag for a
    /// quit not inhibited, else process_pending_signals for what the
    /// handlers left (`pending_signals', which a quit leaves set).  Both
    /// run between inhibit_garbage_collection and its unbinding: a caller
    /// of maybe_quit may hold a string's data or a buffer's text in place
    /// (the regexp matcher does), and the debugger a quit enters is Lisp,
    /// whose collection would move them.
    #[cold]
    pub(crate) fn probably_quit(&mut self, env: &mut Env) -> Result<(), LispError> {
        let pending = primitives::atimer::take_pending_signals();
        if primitives::fatal_signal_pending() {
            primitives::run_pending_fatal_signal(self, env)?;
        }
        if !self.quit_flag_is_nil() && !self.inhibit_quit_is_truthy() {
            if pending {
                primitives::atimer::note_pending_signal();
            }
            self.inhibit_garbage_collection();
            let result = self.process_quit_flag(env);
            self.allow_garbage_collection();
            return result;
        }
        if pending {
            // probably_quit's inhibit_garbage_collection around it.
            self.inhibit_garbage_collection();
            primitives::atimer::process_pending_signals(self, env);
            self.allow_garbage_collection();
        }
        Ok(())
    }

    /// `Vquit_flag = Qnil': the store into the C variable, whichever
    /// binding of `quit-flag' is in place, not a detached plain Lisp
    /// binding with the same name.
    pub(crate) fn clear_quit_flag_in_place(&mut self) {
        if self.forwarded_variable_detached(&cached_symbol!("quit-flag").symbol()) {
            self.c_variables.quit_flag.set(Value::Nil);
            self.refresh_call_depth_gate();
        } else {
            self.set_symbol_value_cell("quit-flag", Value::Nil);
        }
    }

    /// eval.c:process_quit_flag, reached only with a non-nil quit-flag
    /// that `inhibit-quit' does not hold back.
    #[cold]
    fn process_quit_flag(&mut self, env: &mut Env) -> Result<(), LispError> {
        let flag = self.quit_flag_value();
        self.clear_quit_flag_in_place();
        if flag.is_key(cached_symbol!("kill-emacs")) {
            return primitives::call(self, "kill-emacs", &[Value::Nil, Value::Nil], env).map(drop);
        }

        let throw_on_input = self.throw_on_input_value();
        if primitives::values_eq_in_env(self, &throw_on_input, &flag, env) {
            Err(LispError::Throw(throw_on_input, Value::T))
        } else {
            // quit's signal_or_quit (Qquit, Qnil, true): a quit the
            // debugger was entered for goes on where it was noticed.
            let quit = LispError::SignalValue(Value::list([Value::symbol("quit")]));
            match self.signal_or_quit_entering(quit, env) {
                (_, true) => Ok(()),
                (error, false) => Err(error),
            }
        }
    }

    #[inline(always)]
    fn call_function_value_named(
        &mut self,
        func: Value,
        original_name: Option<CallName<'_>>,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
        marked: bool,
    ) -> Result<Value, LispError> {
        if self.pending_termination().is_some() {
            return Err(LispError::Terminate(
                self.pending_termination()
                    .cloned()
                    .expect("checked pending termination"),
            ));
        }
        let backtrace_function = original_name
            .map(CallName::original_symbol_value)
            .unwrap_or(func);
        // The frame is written and popped in place, as eval_sub's is.
        let depth = self.backtrace_frames.len();
        self.push_backtrace_frame_borrowed(backtrace_function, args);
        self.capture_call_backtrace_context(|| is_backtrace_eval(func), env);
        if marked {
            self.set_frame_debug_on_exit(depth, true);
        }
        // eval.c:Ffuncall records the unresolved callee and its arguments,
        // then collects before looking at the live function cell, and then
        // makes the debug-on-next-call test. Source evaluation already
        // collected before evaluating its arguments.
        let entry = if funcall {
            crate::lisp::native_comp::maybe_gc(self, env)
                .and_then(|()| self.debug_on_call_entry(true, depth, env))
        } else {
            Ok(())
        };
        let result = match entry {
            Err(error) => Err(error),
            Ok(()) => match self.call_subr_directly(&func, args, env, funcall) {
                Some(result) => result,
                None => self.call_function_body(func, original_name, args, env, funcall),
            },
        };
        let result = self.settle_call_result(depth, result, env);
        self.truncate_backtrace_frames(depth);
        result
    }

    /// eval.c:funcall_general's first tests: a symbol whose live function
    /// cell is a subr (or a native-compiled function) is called through
    /// funcall_subr at once, and a closure, given or in that cell, through
    /// funcall_lambda. Anything else (an alias, an autoload, a special
    /// form, a lambda list, a void cell) takes `call_function_body', which
    /// reaches the same calls for these after its general checks.
    #[inline(always)]
    fn call_subr_directly(
        &mut self,
        func: &Value,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
    ) -> Option<Result<Value, LispError>> {
        if self.pending_termination().is_some() || profiling() {
            return None;
        }
        // The callee and its function cell are tested by tag and header,
        // as funcall_general's SUBRP and CLOSUREP tests are.
        let Some(name) = func.symbol_cell() else {
            // funcall_lambda for a closure called as a value, and
            // funcall_general's funcall_subr for a subr (`sort's
            // predicate after resolve_fun).
            return match func.closure_ref() {
                Some(closure) if closure.is_bytecode() => {
                    Some(self.funcall_bytecode_closure(closure, args, env))
                }
                Some(_) => Some(self.funcall_interpreted_lambda(*func, args, env)),
                None => match func.builtin_ref() {
                    Some(subr)
                        if subr.descriptor().max_args()
                            != crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled =>
                    {
                        // SAFETY: the guard's test: no special form.
                        Some(unsafe { self.call_subr(subr, args, env, funcall) })
                    }
                    _ => None,
                },
            };
        };
        let function = self.globals.function(&name)?;
        if let Some(subr) = function.builtin_ref() {
            if subr.descriptor().max_args()
                == crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled
            {
                return None;
            }
            // SAFETY: the test above: no special form.
            return Some(unsafe { self.call_subr(subr, args, env, funcall) });
        }
        if let Some(native) = function.native_function_ref() {
            return Some(crate::lisp::native_comp::call_function(
                self, env, native, args,
            ));
        }
        match function.closure_ref() {
            Some(closure) if closure.is_bytecode() => {
                Some(self.funcall_bytecode_closure(closure, args, env))
            }
            Some(_) => Some(self.funcall_interpreted_lambda(function, args, env)),
            None => None,
        }
    }

    /// funcall_lambda's exec_byte_code branch for a byte-code closure
    /// found by `call_subr_directly': `mapatoms', `mapcar' and every
    /// other call from Rust reach the VM here, where they went on through
    /// `call_function_body' and `call_function_value_inner', whose tests
    /// this one had already made.
    #[inline(always)]
    fn funcall_bytecode_closure(
        &mut self,
        closure: crate::lisp::types::ClosureRef,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        crate::lisp::bytecode::vm::funcall_closure(self, closure, args, env)
    }

    /// eval.c:funcall_subr: a subr (not a special form) found in the live
    /// function cell, called with its arguments.
    ///
    /// # Safety
    /// SUBR's max_args is not UNEVALLED, as the caller has tested
    /// (`NativeSubr::call_evaluating').
    #[inline(always)]
    pub(crate) unsafe fn call_subr(
        &mut self,
        subr: crate::lisp::types::BuiltinRef,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
    ) -> Result<Value, LispError> {
        // SAFETY: the caller's.
        unsafe { subr.descriptor().call_evaluating(self, args, env) }
            .map_err(|error| Self::builtin_call_error(subr.as_str(), args.len(), funcall, error))
    }

    /// funcall_general after Ffuncall/Bcall has established depth, roots and
    /// its backtrace frame and run maybe_gc. Reuse that entry for VM/native
    /// fallbacks instead of constructing another frame or collecting twice.
    pub(crate) fn funcall_body(
        &mut self,
        func: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        self.call_function_body(func, None, args, env, true)
    }

    fn call_function_body(
        &mut self,
        func: Value,
        original_name: Option<CallName<'_>>,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
    ) -> Result<Value, LispError> {
        if let Some(termination) = self.pending_termination().cloned() {
            return Err(LispError::Terminate(termination));
        }
        // Dev-only flat profiler: EMAXX_PROFILE=<path> accumulates per-name
        // call counts and self-time, periodically rewriting <path>.
        if let Some(path) = profile_path() {
            return self.call_function_value_profiled(
                func,
                original_name,
                args,
                env,
                funcall,
                path,
            );
        }
        self.call_function_value_inner(func, original_name, args, env, funcall)
    }

    #[cold]
    fn call_function_value_profiled(
        &mut self,
        func: Value,
        original_name: Option<CallName<'_>>,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
        path: &'static str,
    ) -> Result<Value, LispError> {
        let started = std::time::Instant::now();
        profile_enter();
        let result = self.call_function_value_inner(func, original_name, args, env, funcall);
        profile_leave(
            original_name.map(CallName::name_text),
            started.elapsed(),
            path,
        );
        result
    }

    /// Resolve the live function cell at the caller's GNU entry boundary.
    ///
    /// Source calls, bytecode Bcall and symbolic funcall all read the live
    /// function cell. Aliases and redefinitions therefore select the actual
    /// callable before any subr metadata is consulted. Ffuncall and Bcall do
    /// this after collection; source evaluation does it before its arguments.
    #[inline]
    fn resolve_symbol_call(
        &mut self,
        name: &SymbolName,
        env: &Env,
    ) -> Result<FunctionResolution, LispError> {
        let function = self.lookup_function_symbol(name, env)?;
        Ok(match function.builtin_ref() {
            Some(subr)
                if subr.descriptor().max_args()
                    != crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled =>
            {
                FunctionResolution::DirectBuiltin(subr)
            }
            _ => FunctionResolution::Resolved(function),
        })
    }

    /// eval.c:funcall_subr for SUBR from the interpreter's calls of a subr
    /// it resolved (eval_call's general path, Ffuncall's and the calls
    /// of a function value), each of which has taken a special form to
    /// its own path first: the subr's body, its constant entry, for a
    /// count its fields admit (min_args, max_args); any other count the
    /// error those calls report by the subr's name, which
    /// `builtin_call_error' turns into funcall_subr's, the subr itself,
    /// where Ffuncall makes it.
    #[inline(always)]
    fn call_resolved_subr(
        &mut self,
        subr: crate::lisp::types::BuiltinRef,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        match subr.descriptor().direct_admitting(args.len()) {
            Some(direct) => direct(self, args, env),
            None => Err(LispError::WrongNumberOfArgs(
                subr.as_str().into(),
                args.len(),
            )),
        }
    }

    // eval.c:funcall_subr reports the resolved subr object. eval_sub
    // reports the source callee instead. Translate before signaling to
    // handler-bind, while the callee's backtrace frame is still live.
    fn builtin_call_error(name: &str, nargs: usize, funcall: bool, error: LispError) -> LispError {
        match error.kind() {
            LispErrorKind::WrongNumberOfArgs(failed_name, count)
                if funcall
                    && failed_name == name
                    && *count == nargs
                    && primitives::GNU_C_PRIMITIVES
                        .binary_search_by_key(&name, |contract| contract.name)
                        .ok()
                        .and_then(|index| primitives::GNU_C_PRIMITIVES[index].arity)
                        .is_some_and(|(minimum, maximum)| {
                            nargs < minimum as usize || (maximum >= 0 && nargs > maximum as usize)
                        }) =>
            {
                LispError::SignalValue(Value::list([
                    Value::symbol("wrong-number-of-arguments"),
                    Value::BuiltinFunc(name.into()),
                    Value::Integer(*count as i64),
                ]))
            }
            _ => error,
        }
    }

    /// What every backtrace frame does with an error on its way out, while
    /// the frame is still live.  GNU's signal_or_quit runs `handler-bind'
    /// handlers from `signal' itself, with the signaling frames intact;
    /// Emaxx runs them at the innermost frame boundary that sees the error
    /// (the dispatch remembers the object, so the outer boundaries pass it
    /// on), then records the batch backtrace snapshot.  Special forms,
    /// interpreted lambdas, byte-code, native code and primitives all pass
    /// through here, so an error the evaluator itself signals -- a void
    /// function or variable, a wrong arity -- reaches the handlers with the
    /// same innermost frame GNU shows.
    ///
    /// A normal return settles nothing (eval_sub's `unbind_to' and the
    /// frame pop are all that happen in C); the error path is out of line.
    #[inline(always)]
    pub(crate) fn settle_frame_result(
        &mut self,
        result: Result<Value, LispError>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        match result {
            Ok(value) => Ok(value),
            Err(error) => self.settle_frame_error(error, env),
        }
    }

    /// The end of a call whose frame is still recorded at DEPTH: eval.c's
    /// `if (backtrace_debug_on_exit (pdl)) val = call_debugger (list2
    /// (Qexit, val))' for a value the call returns (eval_sub, Ffuncall,
    /// apply_lambda, Bcall), then `settle_frame_result'.
    #[inline(always)]
    pub(crate) fn settle_call_result(
        &mut self,
        depth: usize,
        result: Result<Value, LispError>,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let result = match result {
            Ok(value) if self.frame_debug_on_exit(depth) => self.call_exit_debugger(value, env),
            result => result,
        };
        self.settle_frame_result(result, env)
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn settle_frame_error(
        &mut self,
        error: LispError,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        Err(self.signal_or_quit(error, env))
    }

    /// eval.c:funcall_lambda's two `exec_byte_code' calls.  The caller
    /// owns Ffuncall's depth and backtrace entry; this supplies only the
    /// byte-code activation boundary shared by source and native callers.
    /// A FIXNUMP template's arguments go to exec_byte_code with no
    /// specbind: the code runs under the caller's environment, which byte
    /// code itself never reads (Bvarref is Fsymbol_value's) and the subrs
    /// it calls read as GNU's do.  A dynamic-binding function's formals are
    /// bound and then the environment to its nil lexenv
    /// (`funcall_closure').
    #[inline(always)]
    pub(crate) fn execute_bytecode_funcall_body(
        &mut self,
        closure: crate::lisp::types::ClosureRef,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        crate::lisp::bytecode::vm::funcall_closure(self, closure, args, env)
    }

    /// Bcall's callee, read after maybe_gc as bytecode.c reads it: a
    /// symbol's function cell, or the function itself. A lexical byte-code
    /// closure gets its frame set up in place (`goto setup_frame'); a
    /// native-compiled function is called directly, as funcall_general
    /// calls a SUBR through funcall_subr; anything else (an alias, an
    /// autoload, a subr, an interpreted function, a void cell) goes
    /// through funcall.
    #[inline(always)]
    pub(crate) fn bcall_callee(&self, func: &Value) -> BcallCallee {
        // A termination maybe_gc left pending is funcall's to report.
        if self.pending_termination().is_some() || profiling() {
            return BcallCallee::Funcall;
        }
        let function = match func.symbol_cell() {
            Some(name) => match self.globals.function(&name) {
                Some(function) => function,
                None => return BcallCallee::Funcall,
            },
            None => *func,
        };
        if let Some(closure) = function.closure_ref() {
            return match crate::lisp::bytecode::ByteCodeObject::for_call(closure) {
                Some(program) => BcallCallee::ByteCode(program, function),
                None => BcallCallee::Funcall,
            };
        }
        if let Some(native) = function.native_function_ref() {
            return BcallCallee::Native(native);
        }
        match function.builtin_ref() {
            Some(subr)
                if subr.descriptor().max_args()
                    != crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled =>
            {
                BcallCallee::Subr(subr)
            }
            _ => BcallCallee::Funcall,
        }
    }

    fn call_function_value_inner(
        &mut self,
        func: Value,
        original_name: Option<CallName<'_>>,
        args: &[Value],
        env: &mut Env,
        funcall: bool,
    ) -> Result<Value, LispError> {
        // A closure, by the tag and the header (funcall_general's
        // CLOSUREP): no symbol to strip, resolve or autoload.
        if let Some(closure) = func.closure_ref() {
            if closure.is_bytecode() {
                return self.execute_bytecode_funcall_body(closure, args, env);
            }
            return self.funcall_interpreted_lambda(func, args, env);
        }
        // eval.c/bytecode.c use XBARE_SYMBOL for a positioned callee while
        // the byte compiler's symbol-position mode is active.  This covers
        // explicit `funcall'/`apply' as well as ordinary source dispatch.
        // funcall_general's errors name ORIGINAL_FUN, the object called.
        let original_fun = func;
        let func = if func.is_symbol() {
            func
        } else {
            self.callable_symbol_name(&func, env)
                .map(Value::Symbol)
                .unwrap_or(func)
        };
        if let Kind::Closure(closure) = func.kind()
            && closure.is_bytecode()
        {
            return self.execute_bytecode_funcall_body(closure, args, env);
        }
        let mut owned_name: Option<SymbolName> = None;
        // `t' is a symbol too: funcall_general reads its function cell,
        // void unless `fset' gave it one.
        let symbol = match func.kind() {
            Kind::Symbol(name) => Some(name),
            Kind::T => Some(crate::lisp::types::SymbolName::t()),
            _ => None,
        };
        let func = match symbol {
            Some(name) => match self.resolve_symbol_call(&name, env).map_err(|error| {
                // `xsignal1 (Qvoid_function, original_fun)'.
                if original_fun.word() != func.word()
                    && matches!(
                        error.kind(),
                        crate::lisp::types::LispErrorKind::VoidFunction(_)
                    )
                {
                    LispError::VoidFunction(original_fun)
                } else {
                    error
                }
            })? {
                FunctionResolution::DirectBuiltin(subr) => {
                    return self.call_resolved_subr(subr, args, env).map_err(|error| {
                        Self::builtin_call_error(subr.as_str(), args.len(), funcall, error)
                    });
                }
                FunctionResolution::Resolved(value) if matches!(value.kind(), Kind::Closure(closure) if closure.is_bytecode()) =>
                {
                    let Kind::Closure(closure) = value.kind() else {
                        unreachable!("matched above")
                    };
                    return self.execute_bytecode_funcall_body(closure, args, env);
                }
                FunctionResolution::Resolved(value) => {
                    if original_name.is_none() {
                        owned_name = Some(name);
                    }
                    value
                }
            },
            None => func,
        };
        let original_name = original_name.or_else(|| owned_name.as_ref().map(CallName::Symbol));
        // A symbol's interpreted closure, as one called directly above.
        if let Some(closure) = func.closure_ref()
            && !closure.is_bytecode()
        {
            return self.funcall_interpreted_lambda(func, args, env);
        }
        let func = match func.kind() {
            Kind::Cons(_) => {
                if crate::lisp::primitives::autoload_parts(&func).is_some() {
                    let Some(call_name) = original_name else {
                        return Err(LispError::SignalValue(Value::list([
                            Value::Symbol("invalid-function".into()),
                            func,
                        ])));
                    };
                    // The arguments are held here, in no Lisp object, while
                    // the file loads and runs: a collection inside the
                    // load must reach them (GNU's conservative stack scan
                    // does; `set-auto-mode' called a search with a marker
                    // bound through an autoload, and the marker was
                    // unchained by the load's collection).
                    let loaded = self.with_lisp_stack_roots(&args, |interp| {
                        interp.autoload_do_load(
                            func,
                            call_name.original_symbol_value(),
                            Value::Nil,
                            env,
                        )
                    });
                    match loaded {
                        // The symbol called, not its name: an uninterned
                        // one's new definition is its own.
                        Ok(_) => match call_name {
                            CallName::Symbol(symbol) => self.lookup_function_symbol(symbol, env)?,
                            CallName::Text(name) => self.lookup_function(name, env)?,
                        },
                        // Only a genuinely file-less environment (unit tests
                        // with no resolvable Lisp tree) may fall back to a
                        // native arm.  An error raised while EVALUATING a
                        // found file must propagate like GNU's
                        // Fautoload_do_load; anything else would make a
                        // broken .el invisible for every native-armed name.
                        Err(error) => {
                            if error.condition_symbol().is(cached_symbol!("file-missing"))
                                && let Some(name) = call_name.subr_name()
                                && crate::lisp::primitives::is_builtin(&name)
                            {
                                Value::BuiltinFunc(name.as_str().into())
                            } else {
                                return Err(error);
                            }
                        }
                    }
                } else {
                    func
                }
            }
            other => other.value(),
        };

        match func.kind() {
            Kind::BuiltinFunc(ref name) if name == "selected-window" && args.is_empty() => {
                Ok(self.selected_window_value())
            }
            Kind::BuiltinFunc(ref name) => {
                if name.descriptor().max_args()
                    == crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled
                {
                    // eval.c:funcall_subr rejects special forms before arity.
                    Err(LispError::SignalValue(Value::list([
                        Value::symbol("invalid-function"),
                        func,
                    ])))
                } else {
                    self.call_resolved_subr(*name, args, env)
                        .map_err(|error| Self::builtin_call_error(name, args.len(), funcall, error))
                }
            }
            Kind::NativeFunction(function) => {
                crate::lisp::native_comp::call_function(self, env, function, args)
            }
            Kind::ModuleFunction(function) => crate::lisp::modules::call(self, env, function, args),
            Kind::Closure(closure) if closure.is_bytecode() => {
                self.execute_bytecode_funcall_body(closure, args, env)
            }
            Kind::Closure(_) => self.funcall_interpreted_lambda(func, args, env),
            Kind::Cons(_) if is_lambda_form(self, &func, env) => {
                self.funcall_interpreted_lambda(func, args, env)
            }
            Kind::Nil => Err(LispError::SignalValue(Value::list([
                Value::Symbol("void-function".into()),
                Value::Nil,
            ]))),
            // eval.c:funcall_general: a cons that is no lambda or
            // autoload, and any other object that is no function, signal
            // with ORIGINAL_FUN, the symbol called when there was one.
            _ => Err(invalid_function(
                original_name.map_or(func, CallName::original_symbol_value),
            )),
        }
    }

    /// eval.c:funcall_lambda walks the stored parameter list once, binds
    /// arguments as it encounters them, and executes the stored body list.
    /// No arity prepass or cached parameter/body vector intervenes.
    fn funcall_interpreted_lambda(
        &mut self,
        function: Value,
        args: &[Value],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let (mut parameters, mut lexical_environment) = match function.closure_ref() {
            Some(lambda) => (lambda.parameters(), lambda.environment_value()),
            None => match function.cons_ref().map(|cell| cell.cdr.get().cons_ref()) {
                Some(Some(tail)) => (tail.car.get(), Value::Nil),
                Some(None) => {
                    return self.settle_frame_result(Err(invalid_function(function)), env);
                }
                None => unreachable!("an interpreted lambda was selected"),
            },
        };
        let lexical = !lexical_environment.is_nil();
        let override_capture = self.lambda_capture_override() != Some(lexical);
        if override_capture {
            self.push_lambda_eval_context(lexical);
        }
        let depth = env.len();
        let count = self.specpdl_index();
        let installed = self.frame_environments.len();
        let result = (|| {
            let mut index = 0;
            let mut optional = false;
            let mut rest = false;
            let mut previous_rest = false;
            while let Some(cell) = parameters.cons_ref() {
                self.maybe_quit(env)?;
                // `next = maybe_remove_pos_from_symbol (XCAR (syms_left))',
                // then BARE_SYMBOL_P: the parameter's word, a symbol with
                // position's symbol while the flag is set.
                let Some(next) = crate::lisp::primitives::lisp_symbol(self, cell.car.get()) else {
                    return Err(invalid_function(function));
                };
                // BASE_EQ (next, Qand_rest) and (next, Qand_optional).
                if cached_symbol!("&rest").with(|key| Value::Symbol(*key).word() == next.word()) {
                    if rest || previous_rest {
                        return Err(invalid_function(function));
                    }
                    rest = true;
                    previous_rest = true;
                } else if cached_symbol!("&optional")
                    .with(|key| Value::Symbol(*key).word() == next.word())
                {
                    if optional || rest || previous_rest {
                        return Err(invalid_function(function));
                    }
                    optional = true;
                } else {
                    let argument = if rest {
                        let remaining = Value::list_of(&args[index..]);
                        index = args.len();
                        remaining
                    } else if let Some(argument) = args.get(index) {
                        index += 1;
                        *argument
                    } else if optional {
                        Value::Nil
                    } else {
                        return Err(LispError::SignalValue(Value::list([
                            Value::symbol("wrong-number-of-arguments"),
                            function,
                            Value::Integer(args.len() as i64),
                        ])));
                    };
                    // Dynamic specbind can run variable watchers. Bind
                    // immediately, retaining GNU's order and the live
                    // parameter cell until its cdr is read below:
                    // `Fcons (Fcons (next, arg), lexenv)' or `specbind
                    // (next, arg)', which forms the cell where it reads it.
                    if lexical {
                        lexical_environment =
                            Value::cons(Value::cons(next, argument), lexical_environment);
                    } else {
                        // SAFETY: NEXT is a bare symbol (`lisp_symbol').
                        unsafe { self.specbind(next, argument, env) }?;
                    }
                    previous_rest = false;
                }
                parameters = cell.cdr.get();
            }
            if !parameters.is_nil() || previous_rest {
                return Err(invalid_function(function));
            }
            if index < args.len() {
                return Err(LispError::SignalValue(Value::list([
                    Value::symbol("wrong-number-of-arguments"),
                    function,
                    Value::Integer(args.len() as i64),
                ])));
            }
            if crate::lisp::types::current_environment_value(env).word()
                != lexical_environment.word()
            {
                env.push(EnvFrame::from_alist(lexical_environment));
                self.install_frame_environment(lexical_environment);
            }
            // An interpreted lambda is never eval.c's backtrace-eval.
            self.capture_call_backtrace_context(|| false, env);
            let body = match function.kind() {
                Kind::Closure(lambda) => lambda.body(),
                _ => function.cdr()?.cdr()?,
            };
            self.progn_list(&body, env)
        })();
        // GNU signals before unbinding: handlers can inspect partial
        // dynamic argument bindings and the signaling call's frame.
        let result = self.settle_frame_result(result, env);
        // The environment leaves with the call; its frame, which the
        // caller pops, reports none after this.
        self.uninstall_frame_environments(installed);
        env.truncate(depth);
        let unbind = self.unbind_to_carrying(count, &result, env);
        if override_capture {
            self.pop_lambda_capture_override();
        }
        match result {
            Ok(value) => unbind.map(|()| value),
            Err(error) => Err(error),
        }
    }

    // ── Special forms ──
}

impl InterpreterState {
    #[inline(always)]
    pub(crate) fn end_funcall(&mut self) {
        self.lisp_eval_depth = self
            .lisp_eval_depth
            .checked_sub(1)
            .expect("Ffuncall depth is balanced");
    }

    /// Bcall's way to a native-compiled function or a subr that evaluates
    /// its arguments when nothing else happens on the way in
    /// (`plain_bcall_entry'): FUNCTION, the function in the called
    /// symbol's live cell (or the function called), which the caller has
    /// read.  eval.c's backtrace-eval is not called this way.
    #[inline(always)]
    pub(crate) fn plain_bcall_callee(&self, function: Value) -> Option<super::PlainCallee> {
        let callee = if let Some(native) = function.native_function_ref() {
            super::PlainCallee::Native(native)
        } else {
            let subr = function.builtin_ref()?;
            if subr.descriptor().max_args()
                == crate::lisp::native_comp::abi::NativeMaxArgs::Unevalled
                || subr == backtrace_eval_subr()
            {
                return None;
            }
            super::PlainCallee::Subr(subr)
        };
        self.plain_bcall_entry().then_some(callee)
    }

    /// The entry tests of a Bcall when nothing else happens on the way
    /// in: Ffuncall's maybe_quit finds no quit and no signal a handler
    /// left pending (an atimer's, a fatal one's), the depth stays within
    /// max-lisp-eval-depth, no termination is pending, the debugger is not
    /// to be entered at this call (debug_on_next_call), no debugger context
    /// is captured (Edebug is not entered; a caller whose callee may be a
    /// subr tests that it is not eval.c's `backtrace-eval'), and calls are
    /// not being profiled. Reads only: the full Call arm takes every other
    /// case from the same state.
    #[inline(always)]
    pub(crate) fn plain_bcall_entry(&self) -> bool {
        // The depth counts frames on this stack, far below i64::MAX (as
        // eval_sub's compare); the gate holds the quit, termination,
        // debug-on-next-call and profiler tests.
        (self.lisp_eval_depth as i64) < self.call_depth_gate
            && !primitives::atimer::signals_pending()
            && !self.edebug_may_be_entered()
    }

    /// alloc.c:maybe_gc's test as Ffuncall from Rust reads it on its way
    /// in, with no call (`Interpreter::funcall_value'): true when a
    /// collection cannot be due.  The active native call's record is read
    /// for one thing there, whose collector's counters apply, its trigger
    /// kept in one word (`active_collection_cannot_be_due').  With no
    /// runtime lent to a call (`current_runtime' null: no native call
    /// active, as in a Lisp thread's body, and no loader callback) the
    /// counters are this interpreter's own heap's, which the full test
    /// (`collection_cannot_be_due') reads then, as GNU's maybe_gc
    /// compares consing_until_gc whatever runs.  False wherever that test
    /// would read further: a runtime lent, or collections stressed.
    #[inline(always)]
    pub(crate) fn plain_collection_cannot_be_due(&self) -> bool {
        if crate::lisp::native_comp::active_collection_cannot_be_due() {
            return true;
        }
        // No native call active: the editor's calls from Rust mostly run
        // under one, so this branch is kept off their way.
        std::hint::cold_path();
        crate::lisp::native_comp::current_runtime().is_null()
            && !crate::lisp::alloc::stress_collections()
            && self.native_compiler.garbage_collection_cannot_be_due()
    }

    /// Whether a call may have to record its frame's lexical context for
    /// Edebug: `edebug-entered' is special (edebug is loaded) and its cell
    /// does not hold nil in place.  A localized or redirected value counts
    /// as maybe; the full Call arm reads it as find_symbol_value does.
    #[inline(always)]
    fn edebug_may_be_entered(&self) -> bool {
        self.globals.edebug_may_be_entered()
    }

    /// `call_depth_gate' after a store of the quit flag, a pending
    /// termination, max-lisp-eval-depth or debug-on-next-call.
    pub(crate) fn refresh_call_depth_gate(&mut self) {
        self.c_stack_safe_depth = self
            .c_stack_safe_depth
            .min(continuations::c_stack_safe_depth());
        self.call_depth_gate = if !self.c_variables.quit_flag.get().is_nil()
            || self.pending_termination.is_some()
            || self.c_variables.debug_on_next_call.get()
            || profiling()
        {
            i64::MIN
        } else {
            self.max_lisp_eval_depth_value()
                .min(self.c_stack_safe_depth)
        };
    }

    /// Whether a call entry at the current depth tests the C stack: at or
    /// past the depth below which no call can reach the stack's floor
    /// (`c_stack_safe_depth'), which the call gate keeps the fast entries
    /// under.
    #[inline(always)]
    fn c_stack_test_due(&self) -> bool {
        self.lisp_eval_depth as i64 > self.c_stack_safe_depth
    }
}

/// The stack the fatal error after a C stack overflow is handled on, as
/// GNU's on its sigaltstack: room for shut_down_emacs's Lisp (the
/// auto-save) and the backtrace.
#[cfg(unix)]
const FATAL_SIGNAL_STACK_BYTES: usize = 16 * 1024 * 1024;

impl Interpreter {
    /// sysdep.c:handle_sigsegv for the overflow a call entry found
    /// (`continuations::c_stack_overflowed'): the siglongjmp to
    /// keyboard.c's command_loop, as an exit nothing between catches and
    /// whose frames pop their specpdl entries undone
    /// (`c_stack_overflow_exit'), the pending termination keeping any Lisp
    /// from running on the way.  The overflow is fatal, as GNU's
    /// deliver_fatal_thread_signal makes it, on a thread other than the
    /// main one, with `attempt-stack-overflow-recovery' nil (stack_overflow
    /// answers false), or with no command loop to return to.  (GNU's other
    /// fatal case, a fault during garbage collection, cannot arise: the
    /// collector runs no Lisp and no call entry.)
    #[cold]
    #[inline(never)]
    pub(crate) fn c_stack_overflow(&mut self, env: &mut Env) -> LispError {
        let recover = self.current_thread_is_main()
            && self.command_loops_entered > 0
            && self
                .forwarded_c_value("attempt-stack-overflow-recovery")
                .is_some_and(|value| value.is_truthy());
        if !recover {
            #[cfg(unix)]
            {
                if !self.current_thread_is_main() {
                    // sysdep.c:deliver_thread_signal on another thread: the
                    // signal at its default action, sent for the main
                    // thread, which dies of it without the fatal error's
                    // shutdown.
                    // SAFETY: setting a disposition has no other effect.
                    unsafe {
                        libc::signal(libc::SIGSEGV, libc::SIG_DFL);
                    }
                    primitives::raise_unblocked(libc::SIGSEGV);
                }
                // handle_sigsegv's deliver_fatal_signal runs on the
                // alternate signal stack, so the shutdown has the room this
                // exhausted stack lacks: it runs on a fresh stack of its
                // own.
                if let Ok(stack) = corosensei::stack::DefaultStack::new(FATAL_SIGNAL_STACK_BYTES)
                    && let Err(error) = continuations::on_stack(stack, || {
                        primitives::deliver_fatal_signal(self, libc::SIGSEGV, env)
                    })
                {
                    return error;
                }
            }
            std::process::abort();
        }
        let termination = EmacsTermination {
            exit_code: 0,
            restart: false,
            c_stack_overflow: true,
        };
        self.c_stack_overflow_exit = true;
        self.request_termination(termination.clone());
        LispError::Terminate(termination)
    }
}

/// What eval_sub finds at the head FUNCAR of a cons function.
enum FunctionHead {
    Lambda,
    Autoload,
    Macro,
    Other,
}

/// eval_sub's tests of a cons function's head: EQ (funcar, Qlambda),
/// Qautoload or Qmacro.  Out of line: the keys' lookups inlined into
/// `eval_call' took registers from every call it evaluates.
#[inline(never)]
fn function_head(funcar: Value) -> FunctionHead {
    let Kind::Symbol(name) = crate::lisp::types::eq_dispatch(funcar).kind() else {
        return FunctionHead::Other;
    };
    if name.is(cached_symbol!("lambda")) {
        FunctionHead::Lambda
    } else if name.is(cached_symbol!("autoload")) {
        FunctionHead::Autoload
    } else if name.is(cached_symbol!("macro")) {
        FunctionHead::Macro
    } else {
        FunctionHead::Other
    }
}

/// Whether NAME is `backtrace-eval': its fourteen bytes compared as an
/// array of known size, two loads rather than a call to memcmp.
#[inline(always)]
pub(crate) fn is_backtrace_eval_name(name: &str) -> bool {
    <&[u8; 14]>::try_from(name.as_bytes()).is_ok_and(|bytes| bytes == b"backtrace-eval")
}

/// Whether FUNCTION is eval.c's backtrace-eval, the subr object itself
/// (`Sbacktrace_eval'): one compare of its word with the subr's tagged
/// address, which the link fixes.
#[inline(always)]
pub(crate) fn is_backtrace_eval(function: Value) -> bool {
    function.word() == Value::BuiltinFunc(backtrace_eval_subr()).word()
}

#[cfg(test)]
mod eval_value_buffer_tests {
    use super::*;

    #[test]
    fn load_path_forwarding_preserves_the_original_list() {
        let mut interpreter = Interpreter::new();
        interpreter.set_load_path(vec![PathBuf::from("/source/lisp")]);
        let first = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        let second = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        assert_eq!(
            primitives::call(&mut interpreter, "eq", &[first, second], &mut Env::new())
                .expect("ordinary primitive succeeds"),
            Value::T,
            "lread.c Vload_path and data.c Lisp_Fwd_Obj return the stored list"
        );
    }

    #[test]
    fn load_path_forwarding_exposes_spliced_directories() {
        let mut interpreter = Interpreter::new();
        interpreter.set_load_path(vec![PathBuf::from("/source/lisp")]);
        let original = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        let tail = Value::list([Value::string("/source/lisp/emacs-lisp")]);
        primitives::call(
            &mut interpreter,
            "setcdr",
            &[original, tail],
            &mut Env::new(),
        )
        .expect("ordinary primitive succeeds");
        let current = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        assert_eq!(
            primitives::call(
                &mut interpreter,
                "eq",
                &[current.cdr().expect("load-path is a cons"), tail],
                &mut Env::new(),
            )
            .expect("ordinary primitive succeeds"),
            Value::T,
            "GNU startup.el splices subdirectories into the live Vload_path list"
        );
        assert_eq!(
            interpreter.configured_load_path(),
            [
                PathBuf::from("/source/lisp"),
                PathBuf::from("/source/lisp/emacs-lisp")
            ]
        );
    }

    #[test]
    fn load_path_forwarding_tracks_binding_restore_and_buffer_selection() {
        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        interpreter.set_load_path(vec![PathBuf::from("/source/lisp")]);
        let original = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        let temporary = Value::list([Value::string("/temporary")]);
        let restore = interpreter
            .bind_special_dynamic("load-path", temporary, &mut env)
            .expect("bind forwarded load-path");
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &temporary,
            &env
        ));
        interpreter
            .restore_special_dynamic(restore, &mut env)
            .expect("restore forwarded load-path");
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &original,
            &env
        ));

        let first_buffer = interpreter.current_buffer_id();
        let (second_buffer, _) = interpreter.create_buffer(" *load-path forwarding*");
        interpreter.set_buffer_local_value_key(
            first_buffer,
            cached_symbol!("load-path"),
            temporary,
        );
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &temporary,
            &env
        ));
        interpreter
            .set_current_buffer_id(second_buffer)
            .expect("select default-path buffer");
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &original,
            &env
        ));
        interpreter
            .set_current_buffer_id(first_buffer)
            .expect("select local-path buffer");
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &temporary,
            &env
        ));
        interpreter.remove_buffer_local_value_symbol(first_buffer, &"load-path".into());
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter.c_variables.load_path.get(),
            &original,
            &env
        ));
    }

    #[test]
    fn load_path_forwarding_keeps_detached_c_roots_without_stale_snapshots() {
        // The old root is a Rust local of the frame that holds it (the
        // conservative scan reads it as a C local): that frame is the
        // helper's, dead and cleared before the census that expects the
        // root released.
        #[inline(never)]
        fn before_replacement(interpreter: &mut Interpreter) -> (Value, Value) {
            let mut env = Env::new();
            let original = interpreter
                .symbol_value_cell("load-path")
                .expect("load-path is bound");
            let table = primitives::call(
                interpreter,
                "make-hash-table",
                &[
                    Value::symbol(":test"),
                    Value::symbol("eq"),
                    Value::symbol(":weakness"),
                    Value::symbol("key"),
                ],
                &mut env,
            )
            .expect("ordinary primitive succeeds");
            interpreter.set_global_binding("weak-table-root", table);
            // The negative control is consed in a frame of its own and the
            // stack under it cleared, or the conservative scan would read
            // it (a C local's object).
            #[inline(never)]
            fn insert_keys(interpreter: &mut Interpreter, table: &Value, original: &Value) {
                for key in [*original, Value::cons(Value::Integer(7), Value::Nil)] {
                    primitives::call(
                        interpreter,
                        "puthash",
                        &[key, Value::T, *table],
                        &mut Env::new(),
                    )
                    .expect("ordinary primitive succeeds");
                }
            }
            insert_keys(interpreter, &table, &original);
            crate::lisp::alloc::clobber_stack();
            primitives::call(
                interpreter,
                "makunbound",
                &[Value::symbol("load-path")],
                &mut env,
            )
            .expect("ordinary primitive succeeds");
            assert!(interpreter.symbol_value_cell("load-path").is_err());
            let plain = Value::list([Value::string("/plain")]);
            interpreter.set_symbol_value_cell("load-path", plain);
            assert!(primitives::values_eq_in_env(
                interpreter,
                &interpreter.c_variables.load_path.get(),
                &original,
                &env
            ));
            let Kind::HashTable(id) = table.kind() else {
                panic!("hash table")
            };
            assert_eq!(
                id.entries().count(),
                2,
                "rooted key and unrooted negative control"
            );
            // A collection keeps the entry of the rooted key and drops the
            // negative control's (alloc.c's sweep_weak_hash_tables).
            crate::lisp::native_comp::begin_garbage_collection(interpreter, &env);
            let retained = id.entries().map(|(_, key, _)| key).collect::<Vec<_>>();
            assert_eq!(retained.len(), 1);
            assert!(primitives::values_eq_in_env(
                interpreter,
                &retained[0],
                &original,
                &env
            ));
            (table, plain)
        }
        let mut interpreter = Interpreter::new();
        let env = Env::new();
        interpreter.set_load_path(vec![PathBuf::from("/source/lisp")]);
        let (table, plain) = before_replacement(&mut interpreter);
        crate::lisp::alloc::clobber_stack();
        interpreter.set_load_path(vec![PathBuf::from("/replacement")]);
        assert!(primitives::values_eq_in_env(
            &interpreter,
            &interpreter
                .symbol_value_cell("load-path")
                .expect("load-path is bound"),
            &plain,
            &env
        ));
        let Kind::HashTable(id) = table.kind() else {
            panic!("hash table")
        };
        assert_eq!(id.entries().count(), 1);
        crate::lisp::native_comp::begin_garbage_collection(&mut interpreter, &env);
        assert_eq!(
            id.entries().count(),
            0,
            "C replacement releases the old root"
        );
    }

    #[test]
    fn load_path_forwarding_image_copy_preserves_sharing_without_sharing_the_template() {
        let mut interpreter = Interpreter::new();
        interpreter.set_load_path(vec![PathBuf::from("/source/lisp")]);
        let original = interpreter
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        interpreter.set_global_binding("saved-load-path", original);
        let copied = interpreter.deep_clone_image();
        let copied_path = copied
            .symbol_value_cell("load-path")
            .expect("load-path is bound");
        assert!(primitives::values_eq_in_env(
            &copied,
            &copied_path,
            &copied.c_variables.load_path.get(),
            &Env::new()
        ));
        assert!(primitives::values_eq_in_env(
            &copied,
            &copied_path,
            &copied
                .symbol_value_cell("saved-load-path")
                .expect("saved list is bound"),
            &Env::new()
        ));
        assert!(!primitives::values_eq_in_env(
            &copied,
            &copied_path,
            &original,
            &Env::new()
        ));
        copied_path
            .set_cdr(Value::list([Value::string("/extra")]))
            .expect("mutate copied list");
        assert!(original.cdr().expect("load-path is a cons").is_nil());
        // This checks the existing in-process fixture copier only, not pdumper.
    }

    #[test]
    fn load_path_forwarding_loader_uses_the_c_slot_after_makunbound() {
        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../emacs/lisp/emacs-lisp")
            .canonicalize()
            .expect("GNU fixture directory");
        let source = root.join("seq.el");
        assert!(source.is_file(), "unchanged GNU fixture must exist");
        interpreter.set_load_path(vec![root]);
        interpreter.set_symbol_value_key(
            cached_symbol!("load-suffixes"),
            Value::list([Value::string(".el")]),
        );
        for detached in [false, true] {
            if detached {
                primitives::call(
                    &mut interpreter,
                    "makunbound",
                    &[Value::symbol("load-path")],
                    &mut env,
                )
                .expect("ordinary primitive succeeds");
                interpreter.set_symbol_value_cell(
                    "load-path",
                    Value::list([Value::string("/not-the-c-path")]),
                );
            }
            assert_eq!(
                primitives::resolve_load_target_in_env(&mut interpreter, "seq", &env)
                    .expect("resolve GNU source"),
                Some(source.clone()),
                "lread.c:Fload passes Vload_path to openp, detached={detached}"
            );
        }
    }

    #[test]
    fn lexical_binding_symbols_are_gc_roots_before_closure_projection() {
        // A collection keeps an uninterned symbol a lexical binding holds,
        // with its name, then the same symbol a closure's parameter list
        // holds, and frees it once neither does: the symbol and its name
        // are a weak table's keys, and they are taken in frames of their
        // own, cleared before each collection.
        #[inline(never)]
        fn bind(
            interpreter: &mut Interpreter,
        ) -> (crate::lisp::types::Env, crate::lisp::types::HashTableRef) {
            let lisp_name = Value::string("binding");
            let name = SymbolName::make_symbol(lisp_name);
            let key = Value::Symbol(name);
            let env = crate::lisp::types::Env::from_vec(vec![EnvFrame::bindings(
                [(name, Value::Integer(7))],
                &Value::Nil,
            )]);
            let table = crate::test_support::weak_witness_table(
                interpreter,
                "lexical-binding-witnesses",
                &[
                    (key, Value::symbol("symbol")),
                    (lisp_name, Value::symbol("name")),
                ],
            );
            (env, table)
        }
        // The closure over the symbol the table names, the global
        // `lexical-binding-function's value.
        #[inline(never)]
        fn close_over(interpreter: &mut Interpreter, table: crate::lisp::types::HashTableRef) {
            let Some(Kind::Symbol(name)) = table
                .entries()
                .find(|(_, _, tag)| *tag == Value::symbol("symbol"))
                .map(|(_, key, _)| key.kind())
            else {
                panic!("the binding's symbol")
            };
            let function = Value::lambda(vec![name], vec![Value::Nil], Value::Nil);
            interpreter.set_global_binding("lexical-binding-function", function);
        }
        let mut interpreter = Interpreter::new();
        let (env, table) = bind(&mut interpreter);
        crate::lisp::alloc::clobber_stack();
        let marked = crate::test_support::weak_tags_after_collection(&mut interpreter, &env, table);
        assert!(
            marked.contains(&Value::symbol("symbol")),
            "alloc.c marks the symbol car of a lexical binding"
        );
        assert!(
            marked.contains(&Value::symbol("name")),
            "alloc.c marks SYMBOL_NAME"
        );

        close_over(&mut interpreter, table);
        drop(env);
        let env = crate::lisp::types::Env::new();
        crate::lisp::alloc::clobber_stack();
        let marked = crate::test_support::weak_tags_after_collection(&mut interpreter, &env, table);
        assert!(
            marked.contains(&Value::symbol("symbol")),
            "closure parameters retain their symbol objects"
        );
        interpreter.set_global_binding("lexical-binding-function", Value::Nil);
        crate::lisp::alloc::clobber_stack();
        assert!(
            !crate::test_support::weak_tags_after_collection(&mut interpreter, &env, table)
                .contains(&Value::symbol("symbol"))
        );
    }

    #[test]
    fn eval_depth_limit_follows_eval_c_post_increment_floor() {
        let mut interpreter = Interpreter::new();
        interpreter.set_symbol_value_cell("max-lisp-eval-depth", Value::Integer(50));

        interpreter.lisp_eval_depth = 50;
        assert!(!interpreter.lisp_eval_depth_exceeded());
        assert_eq!(
            interpreter
                .symbol_value_cell("max-lisp-eval-depth")
                .expect("forwarded depth cell"),
            Value::Integer(50)
        );

        interpreter.lisp_eval_depth = 51;
        assert!(!interpreter.lisp_eval_depth_exceeded());
        assert_eq!(
            interpreter
                .symbol_value_cell("max-lisp-eval-depth")
                .expect("raised forwarded depth cell"),
            Value::Integer(100)
        );

        interpreter.lisp_eval_depth = 101;
        assert!(interpreter.lisp_eval_depth_exceeded());
    }

    #[test]
    fn funcall_depth_limit_follows_eval_c_post_increment_floor() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter.set_symbol_value_cell("max-lisp-eval-depth", Value::Integer(50));

        interpreter.lisp_eval_depth = 50;
        interpreter
            .begin_funcall(&mut environment)
            .expect("eval.c raises a sub-100 limit before rejecting the call");
        assert_eq!(interpreter.lisp_eval_depth, 51);
        assert_eq!(interpreter.max_lisp_eval_depth_value(), 100);
        interpreter.end_funcall();
        assert_eq!(interpreter.lisp_eval_depth, 50);

        interpreter.lisp_eval_depth = 100;
        let error = interpreter
            .begin_funcall(&mut environment)
            .expect_err("eval.c rejects the first call beyond the raised limit");
        assert_eq!(error.condition_type(), "excessive-lisp-nesting");
        assert_eq!(interpreter.lisp_eval_depth, 100);
    }

    #[test]
    fn eval_sub_processes_quit_before_form_dispatch() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter.set_symbol_value_cell("quit-flag", Value::T);
        let form = Value::list([Value::symbol("quote"), Value::symbol("unreached")]);

        match interpreter
            .eval(&form, &mut environment)
            .map_err(LispError::into_kind)
        {
            Err(LispErrorKind::SignalValue(value)) => {
                assert_eq!(value, Value::list([Value::symbol("quit")]))
            }
            other => panic!("eval_sub must process the pending quit first, got {other:?}"),
        }
        assert_eq!(interpreter.lisp_eval_depth, 0);
        assert_eq!(
            interpreter
                .symbol_value_cell("quit-flag")
                .expect("forwarded quit cell"),
            Value::Nil
        );
    }

    #[test]
    fn forwarded_eval_cells_follow_current_buffer() {
        let mut interpreter = Interpreter::new();
        let original_buffer = interpreter.current_buffer_id();
        let (other_buffer, _) = interpreter.create_buffer(" *forwarded-cell-test*");

        interpreter.set_buffer_local_value_key(
            original_buffer,
            cached_symbol!("debug-on-next-call"),
            Value::symbol("non-nil"),
        );
        assert!(interpreter.debug_on_next_call());
        assert_eq!(
            interpreter
                .symbol_value_cell("debug-on-next-call")
                .expect("localized bool cell"),
            Value::T
        );

        interpreter
            .set_current_buffer_id(other_buffer)
            .expect("switch to buffer using the default cell");
        assert!(!interpreter.debug_on_next_call());

        interpreter
            .set_current_buffer_id(original_buffer)
            .expect("switch back to buffer using the local cell");
        assert!(interpreter.debug_on_next_call());
        interpreter.remove_buffer_local_value_symbol(original_buffer, &"debug-on-next-call".into());
        assert!(!interpreter.debug_on_next_call());
    }

    #[test]
    fn position_flag_relocation_tracks_alias_bindings_and_buffer_selection() {
        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        let flag = Value::symbol("symbols-with-pos-enabled");
        let relocation = interpreter.symbols_with_positions_relocation();
        // comp.c gives native code this address. The interpreter owns the
        // boxed cell for the whole test; all reads are on this same thread.
        let relocated_value = || unsafe { relocation.read() };
        assert!(
            !relocated_value(),
            "data.c initializes the raw C flag false"
        );
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::Integer(17));
        assert!(relocated_value());
        assert_eq!(
            interpreter
                .symbol_value_cell("symbols-with-pos-enabled")
                .expect("a forwarded bool reads back its normalized value"),
            Value::T
        );
        primitives::call(
            &mut interpreter,
            "set-default",
            &[flag, Value::Nil],
            &mut env,
        )
        .expect("store directly through the forwarded default");
        assert!(!relocated_value());
        let alias = Value::symbol("position-flag-alias");
        primitives::call(&mut interpreter, "defvaralias", &[alias, flag], &mut env)
            .expect("alias an ordinary symbol to the forwarded variable");
        let restore = interpreter
            .bind_special_dynamic("position-flag-alias", Value::Integer(19), &mut env)
            .expect("specbind resolves the alias before binding the C cell");
        assert!(relocated_value());
        interpreter
            .restore_special_dynamic(restore, &mut env)
            .expect("unbind restores the original forwarded value");
        assert!(!relocated_value());

        let original = interpreter.current_buffer_id();
        let (other, _) = interpreter.create_buffer(" *position-flag-local*");
        primitives::call(
            &mut interpreter,
            "make-local-variable",
            std::slice::from_ref(&flag),
            &mut env,
        )
        .expect("localize the forwarded cell");
        primitives::call(&mut interpreter, "set", &[alias, Value::T], &mut env)
            .expect("set the selected local value through its alias");
        assert!(relocated_value());
        interpreter
            .set_current_buffer_id(other)
            .expect("select the buffer using the default cell");
        assert!(!relocated_value(), "the other buffer selects the default");
        interpreter.set_buffer_local_value_key(
            original,
            cached_symbol!("symbols-with-pos-enabled"),
            Value::Nil,
        );
        assert!(
            !relocated_value(),
            "an inactive local cell is not the C cell"
        );
        interpreter
            .set_current_buffer_id(original)
            .expect("select the buffer with a local cell");
        assert!(!relocated_value());
        primitives::call(&mut interpreter, "set-default", &[flag, Value::T], &mut env)
            .expect("store the non-selected default without changing the local");
        assert!(!relocated_value());
        interpreter
            .set_current_buffer_id(other)
            .expect("select the changed default");
        assert!(relocated_value());
        interpreter
            .set_current_buffer_id(original)
            .expect("select the unchanged local value");
        assert!(!relocated_value());
        primitives::call(&mut interpreter, "kill-local-variable", &[flag], &mut env)
            .expect("removing the local binding reloads the default into C");
        assert!(relocated_value());
        assert_eq!(relocation, interpreter.symbols_with_positions_relocation());
    }

    #[test]
    fn position_flag_relocation_survives_moves_and_clones_independently() {
        let mut interpreter = Interpreter::new();
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::T);
        let original = interpreter.symbols_with_positions_relocation();
        let moved = Box::new(interpreter);
        assert_eq!(original, moved.symbols_with_positions_relocation());
        // A shallow copy shares its editor's symbol table, and with it the
        // C flag, as it shares the obarray and the symbols' value cells.
        let shared = moved.as_ref().clone();
        assert_eq!(original, shared.symbols_with_positions_relocation());
        let mut cloned = moved.as_ref().deep_clone_image();
        let copied = cloned.symbols_with_positions_relocation();
        assert_ne!(original, copied);
        // All three interpreters remain alive; an image copy is an editor
        // of its own, whose C slot is not the original's.
        assert!(unsafe { original.read() && copied.read() });
        cloned.set_symbol_value_cell("symbols-with-pos-enabled", Value::Nil);
        assert!(unsafe { original.read() });
        assert!(!unsafe { copied.read() });
    }

    #[test]
    fn makunbound_disconnects_all_direct_eval_fields() {
        for (name, initial, c_value) in [
            ("quit-flag", Value::Integer(17), Value::Integer(17)),
            ("inhibit-quit", Value::Integer(17), Value::Integer(17)),
            ("throw-on-input", Value::Integer(17), Value::Integer(17)),
            (
                "overriding-plist-environment",
                Value::Integer(17),
                Value::Integer(17),
            ),
            (
                "max-lisp-eval-depth",
                Value::Integer(50),
                Value::Integer(50),
            ),
            ("debug-on-next-call", Value::Integer(17), Value::T),
            ("symbols-with-pos-enabled", Value::Integer(17), Value::T),
        ] {
            let mut interpreter = Interpreter::new();
            let mut env = Env::new();
            let symbol = Value::symbol(name);
            interpreter.set_symbol_value_cell(name, initial);
            for _ in 0..2 {
                primitives::call(
                    &mut interpreter,
                    "makunbound",
                    std::slice::from_ref(&symbol),
                    &mut env,
                )
                .expect("data.c detaches the symbol without changing its C slot");
                assert!(interpreter.symbol_value_cell(name).is_err(), "{name}");
                assert_eq!(interpreter.forwarded_c_value(name), Some(c_value));
                let plain = Value::string("uncoerced plain value");
                primitives::call(&mut interpreter, "set", &[symbol, plain], &mut env)
                    .expect("a detached plain symbol has no forwarded type restriction");
                interpreter.refresh_forwarded_eval_cells();
                assert_eq!(
                    interpreter.symbol_value_cell(name).expect("plain binding"),
                    plain
                );
                assert_eq!(interpreter.forwarded_c_value(name), Some(c_value));
                assert_eq!(
                    interpreter
                        .detached_forwarded_variables
                        .get(&SymbolName::intern_str(name)),
                    Some(&Value::Nil)
                );
            }
        }
    }

    #[test]
    fn c_eval_writes_do_not_overwrite_detached_lisp_bindings() {
        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        for (name, value) in [
            ("quit-flag", Value::T),
            ("max-lisp-eval-depth", Value::Integer(50)),
        ] {
            interpreter.set_symbol_value_cell(name, value);
            primitives::call(
                &mut interpreter,
                "makunbound",
                &[Value::symbol(name)],
                &mut env,
            )
            .expect("detach forwarded symbol");
            primitives::call(
                &mut interpreter,
                "set",
                &[Value::symbol(name), Value::string("plain")],
                &mut env,
            )
            .expect("store plain value");
        }
        match interpreter
            .maybe_quit(&mut env)
            .map_err(LispError::into_kind)
        {
            Err(LispErrorKind::SignalValue(value)) => {
                assert_eq!(value, Value::list([Value::symbol("quit")]));
            }
            other => panic!("process_quit_flag must consume the C flag: {other:?}"),
        }
        interpreter.maybe_quit(&mut env).expect("C flag is now nil");
        assert_eq!(interpreter.forwarded_c_value("quit-flag"), Some(Value::Nil));
        interpreter.lisp_eval_depth = 51;
        assert!(!interpreter.lisp_eval_depth_exceeded());
        assert_eq!(interpreter.max_lisp_eval_depth_value(), 100);
        for name in ["quit-flag", "max-lisp-eval-depth"] {
            assert_eq!(
                interpreter.symbol_value_cell(name).expect("plain value"),
                Value::string("plain")
            );
        }
    }

    #[test]
    fn c_slot_and_incoming_main_objects_are_gc_roots() {
        // GNU alloc.c:mark_c_stack includes live C locals. Finish setup's
        // frame before asking whether a key has only the intended roots;
        // keeping `keys` and the last `puthash` argument here made the
        // supposedly unrooted control an actual conservative stack root.
        #[inline(never)]
        fn setup(interpreter: &mut Interpreter, env: &mut Env) -> crate::lisp::types::HashTableRef {
            let table = primitives::call(
                interpreter,
                "make-hash-table",
                &[
                    Value::symbol(":test"),
                    Value::symbol("eq"),
                    Value::symbol(":weakness"),
                    Value::symbol("key"),
                ],
                env,
            )
            .expect("weak-key table");
            let Kind::HashTable(table_id) = table.kind() else {
                panic!("hash table record")
            };
            interpreter.set_global_binding("weak-table-root", Value::HashTable(table_id));
            let keys: Vec<Value> = (0..9)
                .map(|n| Value::cons(Value::Integer(n), Value::Nil))
                .collect();
            for (index, key) in keys.iter().enumerate() {
                primitives::call(
                    interpreter,
                    "puthash",
                    &[
                        *key,
                        Value::Integer(index as i64),
                        Value::HashTable(table_id),
                    ],
                    env,
                )
                .expect("weak entry");
            }
            for (name, key) in [
                "quit-flag",
                "inhibit-quit",
                "throw-on-input",
                "overriding-plist-environment",
            ]
            .into_iter()
            .zip(&keys)
            {
                interpreter.set_symbol_value_cell(name, *key);
                primitives::call(interpreter, "makunbound", &[Value::symbol(name)], env)
                    .expect("C slot remains independently rooted");
            }
            interpreter
                .detached_forwarded_variables
                .insert(SymbolName::intern_str("text-quoting-style"), keys[4]);
            interpreter.pending_thread_events.push(keys[5]);
            let attrs = interpreter.coding_spec_at(0).attrs();
            attrs.set(coding::coding_attr::CHARSET_LIST, keys[6]);
            attrs.set(coding::coding_attr::UTF_BOM, keys[7]);
            table_id
        }

        // A collection, after which the table holds the entries of the keys
        // it kept (alloc.c's sweep_weak_hash_tables drops the others): ENTRIES
        // before it.
        #[inline(never)]
        fn check(
            interpreter: &mut Interpreter,
            env: &Env,
            table_id: crate::lisp::types::HashTableRef,
            entries: usize,
            quit_live: bool,
        ) {
            assert_eq!(table_id.entries().count(), entries);
            crate::lisp::native_comp::begin_garbage_collection(interpreter, env);
            let kept = table_id
                .entries()
                .map(|(_, _, index)| index)
                .collect::<Vec<_>>();
            for index in (0..9).map(Value::Integer) {
                assert_eq!(
                    kept.contains(&index),
                    index != Value::Integer(8) && (quit_live || index != Value::Integer(0)),
                    "all live roots must survive and unrooted controls must be rejected"
                );
            }
        }

        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        let table_id = setup(&mut interpreter, &mut env);
        crate::lisp::alloc::clobber_stack();
        check(&mut interpreter, &env, table_id, 9, true);

        // Once C clears the quit slot, no detachment snapshot may keep its
        // former object alive. The other seven independently rooted keys stay.
        interpreter.c_variables.quit_flag.set(Value::Nil);
        interpreter.refresh_call_depth_gate();
        crate::lisp::alloc::clobber_stack();
        check(&mut interpreter, &env, table_id, 8, false);
    }

    #[test]
    fn image_copy_preserves_detached_c_slots_and_new_main_children() {
        let mut interpreter = Interpreter::new();
        let mut env = Env::new();
        let c_value = Value::cons(Value::Integer(1), Value::Nil);
        let plain = Value::cons(Value::Integer(2), Value::Nil);
        interpreter.set_symbol_value_cell("quit-flag", c_value);
        primitives::call(
            &mut interpreter,
            "makunbound",
            &[Value::symbol("quit-flag")],
            &mut env,
        )
        .expect("detach C field");
        interpreter.set_symbol_value_cell("quit-flag", plain);
        interpreter.set_symbol_value_cell("inhibit-quit", c_value);
        interpreter
            .detached_forwarded_variables
            .insert(SymbolName::intern_str("text-quoting-style"), c_value);
        interpreter.pending_thread_events.push(c_value);
        let attrs = interpreter.coding_spec_at(0).attrs();
        attrs.set(coding::coding_attr::CHARSET_LIST, c_value);
        attrs.set(coding::coding_attr::UTF_BOM, c_value);
        let mut copied = interpreter.deep_clone_image();
        let copied_c = copied.quit_flag_value();
        assert!(!primitives::values_eq_in_env(
            &copied, &copied_c, &c_value, &env
        ));
        assert_eq!(copied_c, c_value);
        for child in [
            copied.c_variables.inhibit_quit.get(),
            copied
                .symbol_value_cell("inhibit-quit")
                .expect("still forwarded"),
            *copied
                .detached_forwarded_variables
                .iter()
                .find_map(|(symbol, value)| {
                    symbol.name_bytes_eq(b"text-quoting-style").then_some(value)
                })
                .expect("the clone's detached slot"),
            copied.pending_thread_events[0],
            copied
                .coding_spec_at(0)
                .attrs()
                .get(coding::coding_attr::CHARSET_LIST),
            copied
                .coding_spec_at(0)
                .attrs()
                .get(coding::coding_attr::UTF_BOM),
        ] {
            assert!(
                primitives::values_eq_in_env(&copied, &copied_c, &child, &env),
                "copied graph must preserve aliasing"
            );
        }
        let copied_plain = copied
            .symbol_value_cell("quit-flag")
            .expect("independent Lisp binding");
        assert_eq!(copied_plain, plain);
        assert!(!primitives::values_eq_in_env(
            &copied,
            &copied_plain,
            &plain,
            &env
        ));
        assert!(!primitives::values_eq_in_env(
            &copied,
            &copied_plain,
            &copied_c,
            &env
        ));
        primitives::call(
            &mut copied,
            "setcar",
            &[copied_c, Value::Integer(9)],
            &mut env,
        )
        .expect("mutate copied C graph");
        assert_eq!(c_value, Value::cons(Value::Integer(1), Value::Nil));
        assert_eq!(copied_plain, plain);
    }
}
