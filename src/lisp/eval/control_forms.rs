use super::core::{list_cdr, list_forms, list_next};
use super::*;
use crate::lisp::types::Kind;
use crate::lisp::types::LispErrorKind;
impl Interpreter {
    pub(super) fn sf_quote(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        // eval.c:Fquote returns the object already constructed by the
        // reader. Evaluation neither walks it nor retains a cached copy.
        let Some((value, rest)) = list_next(args) else {
            return Err(LispError::WrongNumberOfArgs("quote".into(), 0));
        };
        if !rest.is_nil() {
            let length = self.eval_list_length(*args, env)?;
            return Err(LispError::WrongNumberOfArgs("quote".into(), length));
        }
        Ok(value)
    }

    pub(super) fn sf_if(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        // Fif: eval_sub (XCAR (args)); then Fcar (XCDR (args)) or Fprogn
        // (Fcdr (XCDR (args))).
        let Some((test_form, rest)) = list_next(args) else {
            return Ok(Value::Nil);
        };
        let cond = self.eval(&test_form, env)?;
        if cond.is_truthy() {
            match list_next(&rest) {
                Some((then_form, _)) => self.eval(&then_form, env),
                None => Ok(Value::Nil),
            }
        } else {
            self.progn_list(&list_cdr(&rest), env)
        }
    }

    pub(super) fn sf_cond(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        // eval.c:Fcond reads each clause in place: `Fcar' of it evaluated
        // (a clause that is no list signals), and when that is true, its
        // cdr, read after the test ran, run by Fprogn unless it is nil.
        let mut value = Value::Nil;
        let mut tail = *args;
        while let Some(cell) = tail.cons_ref() {
            let clause = cell.car.get();
            value = self.eval(&clause.car()?, env)?;
            if value.is_truthy() {
                let body = list_cdr(&clause);
                if !body.is_nil() {
                    value = self.progn_list(&body, env)?;
                }
                break;
            }
            tail = cell.cdr.get();
        }
        Ok(value)
    }

    pub(super) fn sf_and(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        let mut result = Value::T;
        for form in list_forms(args) {
            result = self.eval(&form, env)?;
            if result.is_nil() {
                return Ok(Value::Nil);
            }
        }
        Ok(result)
    }

    pub(super) fn sf_or(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        for form in list_forms(args) {
            let val = self.eval(&form, env)?;
            if val.is_truthy() {
                return Ok(val);
            }
        }
        Ok(Value::Nil)
    }

    /// Fprogn over a body list: each form evaluated in place, the last
    /// one's value returned.
    pub(super) fn progn_list(&mut self, body: &Value, env: &mut Env) -> Result<Value, LispError> {
        let mut result = Value::Nil;
        for form in list_forms(body) {
            result = self.eval(&form, env)?;
        }
        Ok(result)
    }

    pub(super) fn sf_catch(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        let Some((tag_form, body)) = list_next(args) else {
            return Err(LispError::WrongNumberOfArgs("catch".into(), 0));
        };
        let tag = self.eval(&tag_form, env)?;
        let depth = env.len();
        let catcher = self.push_active_catch_tag(tag);
        let result = self.progn_list(&body, env);
        self.pop_handler_bindings(catcher);
        // A non-local exit unwinds any binding frames pushed between the
        // catch and the throw, like GNU's unbind_to at the catch point.
        if env.len() > depth {
            env.truncate(depth);
        }
        // Any other exit passes on as it came: a signal keeps its search
        // (signal_or_quit ran once for it) and what that search skipped.
        let error = match result {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if let LispErrorKind::Throw(thrown_tag, value) = error.kind() {
            let (thrown_tag, value) = (*thrown_tag, *value);
            if crate::lisp::primitives::values_eq_in_env(self, &thrown_tag, &tag, env) {
                return Ok(value);
            }
        }
        Err(error)
    }

    /// push_handler (TAG, CATCHER): a catch of TAG on the handler list,
    /// where `throw' finds it and a signal's search counts it; its index,
    /// for `pop_handler_bindings'.
    pub(crate) fn push_active_catch_tag(&mut self, tag: Value) -> usize {
        let start = self.active_handlers.len();
        self.handler_generation += 1;
        self.active_handlers.push(ActiveHandler::Catch(tag));
        start
    }

    pub(crate) fn throw_value(
        &mut self,
        tag: Value,
        value: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        // Fthrow looks for a catcher only when TAG is not nil: a nil tag
        // reaches no catch and no catch-all, and signals `no-catch'.  It
        // walks the handler list for a CATCHER_ALL or a CATCHER of TAG:
        // the registrations, then the native records (which catch is
        // innermost is the frames' to find as the throw unwinds them).
        if !tag.is_nil()
            && (self
                .active_handlers
                .iter()
                .rev()
                .any(|handler| match handler {
                    ActiveHandler::Module => true,
                    ActiveHandler::Catch(candidate) => crate::lisp::types::eq(*candidate, tag),
                    _ => false,
                })
                || crate::lisp::native_comp::NativeHandlers::of(self).catches(tag))
        {
            Err(LispError::Throw(tag, value))
        } else {
            Err(self.signal_or_quit(
                LispError::SignalValue(Value::list([Value::Symbol("no-catch".into()), tag, value])),
                env,
            ))
        }
    }

    pub(super) fn sf_prog1(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        let Some((first, _)) = list_next(args) else {
            return Ok(Value::Nil);
        };
        // Fprog1 saves the first value and reads the body after evaluating
        // FIRST. Rebinding a variable in BODY cannot replace that value.
        let result = self.eval(&first, env)?;
        self.progn_list(&args.cdr()?, env)?;
        Ok(result)
    }

    /// eval.c's reading of one list element of a `let' varlist: the
    /// symbol and its value form.  A second value form signals as
    /// signal_error does (`error', the message, the element's own
    /// elements); a dotted element signals listp on its tail, as Fcar of
    /// Fcdr does.
    fn let_binding_parts(binding: &Value) -> Result<(Value, Option<Value>), LispError> {
        let Some(cell) = binding.cons_ref() else {
            return Err(wrong_type_argument("listp", *binding));
        };
        let name = cell.car.get();
        let rest = cell.cdr.get();
        if rest.is_nil() {
            return Ok((name, None));
        }
        match rest.kind() {
            Kind::Cons(second) => {
                if !second.cdr.get().is_nil() {
                    return Err(LispError::SignalValue(Value::cons(
                        Value::symbol("error"),
                        Value::cons(
                            Value::String(SharedText::new(String::from(
                                "`let' bindings can have only one value-form",
                            ))),
                            *binding,
                        ),
                    )));
                }
                Ok((name, Some(second.car.get())))
            }
            other => Err(wrong_type_argument("listp", other.value())),
        }
    }

    pub(super) fn sf_let(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        // eval.c:Flet uses a Lisp-word array for values, then rereads the
        // binding list. Every inline word is initialized, including slots
        // outside the active slice that a conservative stack scan can see.
        let mut inline_values = [Value::Nil; 8];
        let Some((varlist, _)) = list_next(args) else {
            return Err(LispError::WrongNumberOfArgs("let".into(), 0));
        };
        let length = self.eval_list_length(varlist, env)?;
        if length > inline_values.len() {
            let mut values = crate::lisp::alloc::RootedVec::from_vec(vec![Value::Nil; length]);
            self.let_with_values(*args, values.cells(), env)
        } else {
            let values = std::cell::Cell::from_mut(&mut inline_values[..length]);
            self.let_with_values(*args, values.as_slice_of_cells(), env)
        }
    }

    /// Flet's body with its `temps', reached as cells as GNU writes them
    /// through a pointer: the value forms can collect, and the collection
    /// reads the array (the RootedVec's buffer, or the stack array by the
    /// conservative scan), which under the aliasing models (Stacked and
    /// Tree Borrows) is a foreign read of a `&mut' to it that a store
    /// through it after the call makes undefined; shared cells survive it.
    fn let_with_values(
        &mut self,
        args: Value,
        values: &[std::cell::Cell<Value>],
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let count = self.specpdl_index();
        let mut lexical_scope_depth = None;
        let result = (|| {
            // Flet computes every initializer before validating or binding
            // variable names. Initializers may mutate the original varlist;
            // its initial length bounds this walk, as it bounds GNU's temps.
            let mut tail = args.car()?;
            let mut initialized = 0;
            for slot in values {
                let Kind::Cons(cell) = tail.kind() else {
                    break;
                };
                self.maybe_quit(env)?;
                let binding = cell.car.get();
                tail = cell.cdr.get();
                let symbol = binding.is_symbol()
                    || (matches!(binding.kind(), Kind::SymbolWithPos(_))
                        && crate::lisp::primitives::symbols_with_pos_enabled(self, env)
                        && crate::lisp::primitives::symbol_with_pos_parts(self, &binding)
                            .is_some());
                slot.set(if symbol {
                    Value::Nil
                } else {
                    match Self::let_binding_parts(&binding)?.1 {
                        Some(form) => self.eval(&form, env)?,
                        None => Value::Nil,
                    }
                });
                initialized += 1;
            }

            // GNU takes lexenv after the initializers and reads each variable
            // name again. A name or special declaration changed by an
            // initializer must affect binding, while initializer lookup stays
            // in the enclosing environment throughout the first walk.
            let mut lexenv = crate::lisp::types::current_environment_value(env);
            tail = args.car()?;
            for value in &values[..initialized] {
                let Kind::Cons(cell) = tail.kind() else {
                    break;
                };
                let binding = cell.car.get();
                tail = cell.cdr.get();
                let symbol = binding.is_symbol()
                    || (matches!(binding.kind(), Kind::SymbolWithPos(_))
                        && crate::lisp::primitives::symbols_with_pos_enabled(self, env)
                        && crate::lisp::primitives::symbol_with_pos_parts(self, &binding)
                            .is_some());
                let name_value = if symbol { binding } else { binding.car()? };
                let name =
                    crate::lisp::primitives::checked_symbol_identity(self, &name_value, env)?;
                if self.binding_is_dynamic_symbol(&name, env)? {
                    self.specbind_symbol(&name, value.get(), env)?;
                } else {
                    lexenv = Self::cons_binding(name, value.get(), lexenv);
                }
            }
            // Flet compares the constructed environment with the current
            // one. A separate boolean duplicates that state and can leave
            // pointer bits in the rest of a machine-word stack spill.
            if !Self::same_environment(&lexenv, &crate::lisp::types::current_environment_value(env))
            {
                lexical_scope_depth = Some((env.len(), self.install_frame_environment(lexenv)));
                env.push(EnvFrame::from_alist(lexenv));
            }
            self.progn_list(&args.cdr()?, env)
        })();
        if let Some((depth, installed)) = lexical_scope_depth {
            self.uninstall_frame_environments(installed);
            env.truncate(depth);
        }
        let unbind = self.unbind_to_carrying(count, &result, env);
        match result {
            Ok(value) => unbind.map(|()| value),
            Err(error) => Err(error),
        }
    }

    pub(super) fn sf_letstar(&mut self, args: &Value, env: &mut Env) -> Result<Value, LispError> {
        // eval.c FletX: FOR_EACH_TAIL (varlist) -- a non-list signals
        // wrong-type-argument listp.
        let Some((varlist, _)) = list_next(args) else {
            return Err(LispError::WrongNumberOfArgs("let*".into(), 0));
        };
        if !matches!(varlist.kind(), Kind::Nil | Kind::Cons(_)) {
            return Err(wrong_type_argument("listp", varlist));
        }
        // FletX: `lexenv' is the environment at entry; the first lexical
        // binding saves it on the specpdl (a frame), the later ones store
        // the extended alist into the variable.
        let original_depth = env.len();
        let lexenv = crate::lisp::types::current_environment_value(env);
        let mut lexical_restore_depth = None;
        let mut installed = None;
        let count = self.specpdl_index();
        let setup = (|| -> Result<(), LispError> {
            // The varlist and each element read in place (FletX's
            // FOR_EACH_TAIL).
            let mut tail = varlist;
            let mut tortoise = tail;
            let mut maximum = 2usize;
            let mut remaining = 0isize;
            let mut quit_count = 2u16;
            while let Kind::Cons(cell) = tail.kind() {
                let binding = cell.car.get();
                let symbol = binding.is_symbol()
                    || (matches!(binding.kind(), Kind::SymbolWithPos(_))
                        && crate::lisp::primitives::symbols_with_pos_enabled(self, env)
                        && crate::lisp::primitives::symbol_with_pos_parts(self, &binding)
                            .is_some());
                let (name_value, init) = if symbol {
                    (binding, None)
                } else {
                    Self::let_binding_parts(&binding)?
                };
                // FletX reads the name before evaluating its initializer,
                // but validates that name only after evaluation succeeds.
                let value = match init {
                    Some(form) => self.eval(&form, env)?,
                    None => Value::Nil,
                };
                let name =
                    crate::lisp::primitives::checked_symbol_identity(self, &name_value, env)?;
                if self.binding_is_dynamic_symbol(&name, env)? {
                    self.specbind_symbol(&name, value, env)?;
                } else {
                    let newenv = Self::cons_binding(
                        name,
                        value,
                        crate::lisp::types::current_environment_value(env),
                    );
                    // `EQ (Vinternal_interpreter_environment, lexenv)': the
                    // environment is still the one at entry (no lexical
                    // binding yet, no bare defvar in an initializer), so
                    // this binding saves it on the specpdl; otherwise the
                    // variable is stored into.  A bare defvar in the first
                    // initializer thus makes the following bindings live
                    // for the rest of the enclosing scope, as in GNU.
                    if lexical_restore_depth.is_none()
                        && env.len() == original_depth
                        && Self::same_environment(
                            &crate::lisp::types::current_environment_value(env),
                            &lexenv,
                        )
                    {
                        lexical_restore_depth = Some(original_depth);
                        installed = Some(self.install_frame_environment(newenv));
                        env.push(EnvFrame::from_alist(newenv));
                    } else if let Some(frame) = env.cells().last() {
                        frame.set(EnvFrame::from_alist(newenv));
                        if let Some(mark) = installed {
                            self.update_frame_environment(mark, newenv);
                        }
                    } else {
                        env.push(EnvFrame::from_alist(newenv));
                    }
                }
                // FOR_EACH_TAIL reads the cdr after the body, then applies
                // Brent's cycle and quit checks. An initializer may shorten
                // this list; counting it before evaluation would differ.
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
            if !tail.is_nil() {
                return Err(wrong_type_argument("listp", args.car()?));
            }
            Ok(())
        })();

        let result = match setup {
            Ok(()) => args.cdr().and_then(|body| self.progn_list(&body, env)),
            Err(error) => Err(error),
        };
        if let Some(mark) = installed {
            self.uninstall_frame_environments(mark);
        }
        if let Some(depth) = lexical_restore_depth {
            env.truncate(depth);
        }
        let unbind = self.unbind_to_carrying(count, &result, env);
        match result {
            Ok(value) => unbind.map(|()| value),
            Err(error) => Err(error),
        }
    }
    /// Flet's `Fcons (Fcons (var, tem), lexenv)'.
    #[inline]
    pub(crate) fn cons_binding(symbol: SymbolName, value: Value, lexenv: Value) -> Value {
        Value::cons(Value::cons(Value::Symbol(symbol), value), lexenv)
    }

    /// GNU's `EQ' of two internal interpreter environments.
    pub(crate) fn same_environment(a: &Value, b: &Value) -> bool {
        a.word() == b.word()
    }
}
