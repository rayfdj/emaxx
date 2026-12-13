//! Execution state belonging to one GNU Lisp thread, not the shared editor.
//! Ordinary unwind actions do not run during a switch (eval.c:specpdl_unrewind
//! with vars_only); only the thread's dynamic variable bindings are exchanged.

use super::roots::{LispRootMarker, TraceLispRoots};
use super::*;
use crate::lisp::types::LispErrorKind;

#[derive(Clone, Debug, Default)]
pub(super) struct ThreadExecutionContext {
    lisp_eval_depth: usize,
    current_load_file: Option<String>,
    last_match_data: Option<Vec<Option<(usize, usize)>>>,
    last_thing_searched: Option<crate::lisp::types::BufferRef>,
    search_regs_num_regs: usize,
    saved_search_regs: SavedSearchRegs,
    interactive_call_depth: usize,
    lambda_capture_overrides: Vec<bool>,
    pub(super) specpdl: Vec<SpecpdlEntry>,
    bc_stack: crate::lisp::bytecode::vm::BcStack,
    bc_frames: crate::lisp::bytecode::vm::BcFrames,
    bc_handlers: crate::lisp::bytecode::vm::BcHandlers,
    pub(super) backtrace_frames: Backtrace,
    frame_environments: Vec<FrameEnvironment>,
    active_handlers: Vec<ActiveHandler>,
    /// thread.h's `stack_top' of a thread not running: the record of its
    /// collection's entry (alloc.c:flush_stack_call_func1) when it parked
    /// inside the collection, as a watcher of its unbinding or its
    /// post-gc-hook can park it, else zero.  The running thread's is
    /// alloc.rs's `STACK_TOP'.
    stack_top: usize,
}

impl ThreadExecutionContext {
    fn exchange(&mut self, interpreter: &mut Interpreter) {
        macro_rules! exchange {
            ($($field:ident),* $(,)?) => {
                $(std::mem::swap(&mut self.$field, &mut interpreter.$field);)*
            };
        }
        exchange!(
            lisp_eval_depth,
            current_load_file,
            last_match_data,
            last_thing_searched,
            search_regs_num_regs,
            saved_search_regs,
            interactive_call_depth,
            lambda_capture_overrides,
            specpdl,
            bc_stack,
            bc_frames,
            bc_handlers,
            backtrace_frames,
            frame_environments,
            active_handlers
        );
        // thread.c's current_thread changes: the profiler reads the
        // incoming thread's backtrace (S-SIGPROF).
        crate::lisp::primitives::profiler::backtrace_moved(
            self.backtrace_frames.block(),
            interpreter.backtrace_frames.block(),
        );
        // Each collection reads its own thread's stack top, as
        // mark_one_thread does: a thread that comes to run must not take
        // the parked one's record for a collection of its own underway.
        self.stack_top = crate::lisp::alloc::replace_stack_top(self.stack_top);
        interpreter.handler_generation += 1;
    }
}

impl TraceLispRoots for ThreadExecutionContext {
    fn trace_lisp_roots(&self, marker: &mut LispRootMarker<'_>) {
        for entry in &self.specpdl {
            entry.trace_lisp_roots(marker);
        }
        self.bc_stack.trace_lisp_roots(marker);
        for frame in self.backtrace_frames.iter() {
            marker.value(&frame.function);
            if let Some(arguments) = frame.lisp_values() {
                arguments.trace_lisp_roots(marker);
            }
            if let Some(form) = frame.source_form() {
                marker.value(&form);
            }
            if let Some(environment) = frame.lexical_context() {
                marker.environment(environment);
            }
        }
        for installed in &self.frame_environments {
            marker.value(&installed.environment);
        }
        for buffer in self
            .last_thing_searched
            .iter()
            .chain(&self.saved_search_regs.last_thing_searched)
        {
            marker.value(&Value::Buffer(*buffer));
        }
        for handler in &self.active_handlers {
            match handler {
                ActiveHandler::Module | ActiveHandler::Internal(_) | ActiveHandler::Skip(_) => {}
                ActiveHandler::Bind(conditions, value, _) => {
                    marker.value(conditions);
                    marker.value(value);
                }
                ActiveHandler::Catch(value) => marker.value(value),
                ActiveHandler::Case(values) => values.trace_lisp_roots(marker),
            }
        }
    }
}

impl Interpreter {
    pub(super) fn materialize_native_backtrace_arguments(&mut self) -> Result<(), LispError> {
        for index in 0..self.backtrace_frames.len() {
            let Some(words) = self.backtrace_frames[index].native_words() else {
                continue;
            };
            let arguments = crate::lisp::native_comp::decode_active_backtrace_arguments(words)
                .ok_or_else(|| LispError::Signal("Native backtrace has no active runtime".into()))?
                .map_err(LispError::Signal)?;
            self.backtrace_frames.own_lisp_values(index, arguments);
        }
        Ok(())
    }

    pub(super) fn park_thread_context(&mut self) {
        let current = self.current_thread();
        let buffer_id = self.current_buffer_id();
        self.swap_special_bindings_for_thread_switch(0, false);
        let mut context = Box::<ThreadExecutionContext>::default();
        context.exchange(self);
        let parked = current.context.replace(Some(context));
        assert!(parked.is_none(), "running thread owns the active context");
        current.buffer_id.set(buffer_id);
    }

    pub(super) fn activate_thread_context(&mut self, thread: ThreadRef) -> Result<(), LispError> {
        let buffer_id = thread.buffer_id.get();
        let mut context = thread.context.take().expect("parked execution context");
        self.current_thread = thread;
        // Emaxx moves the selected Buffer into a direct slot. Select it
        // before rebinding buffer-local variables or the saved undo state.
        if self.has_buffer_id(buffer_id) {
            self.set_current_buffer_id(buffer_id)?;
        }
        context.exchange(self);
        self.swap_special_bindings_for_thread_switch(0, true);
        Ok(())
    }
}

impl Interpreter {
    /// emacs.c:shut_down_emacs's reset_all_sys_modes: each terminal's
    /// modes restored.
    pub(crate) fn reset_terminals_for_shutdown(&mut self) {
        if self.state.is_some() {
            self.terminals.clear();
        }
    }

    /// Release resources with external effects before the batch CLI exits.
    /// The OS reclaims Lisp storage; embedded callers still drop it normally.
    /// Once shut_down_emacs has run (inhibit_sentinels set), its
    /// kill_buffer_processes has hung up each subprocess whose channel was
    /// open, and Fkill_emacs's exit leaves every child as it is, the
    /// descriptors Emacs holds to it closed by the kernel as the process
    /// ends, not before: a child that writes as its SIGHUP comes still
    /// has a reader until then.  A run that ended without `kill-emacs'
    /// hangs its live children up here.
    pub(crate) fn release_external_resources_for_exit(&mut self) {
        self.unwind_suspended_threads_for_shutdown();
        if self.state.is_some() {
            if !self.inhibit_sentinels {
                #[cfg(unix)]
                for process in self.alist_processes() {
                    let process = process.get_mut(self);
                    if let Some(runtime) = &mut process.host.runtime {
                        runtime.hang_up_for_process_exit();
                    }
                }
            }
            let forget = self.inhibit_sentinels;
            self.release_process_hosts(forget);
            self.terminals.clear();
        }
    }

    fn unwind_suspended_threads_for_shutdown(&mut self) {
        // The driving shell runs the suspended threads: not one a resume
        // runs on a thread's stack, nor a shell without the state.
        if self.state.is_none()
            || continuations::can_suspend(self)
            || !self.all_threads().any(|thread| thread.suspended())
        {
            return;
        }
        if self.pending_termination.is_none() {
            self.request_termination(EmacsTermination {
                exit_code: 0,
                restart: false,
                c_stack_overflow: false,
            });
        }
        while let Some(thread) = self.all_threads().find(|thread| thread.suspended()) {
            match self
                .step_thread(thread, &mut Env::new())
                .map_err(LispError::into_kind)
            {
                Ok(()) | Err(LispErrorKind::Terminate(_)) => {}
                Err(error) => panic!("Unable to unwind suspended Lisp thread: {error}"),
            }
        }
    }
}

impl Drop for Interpreter {
    fn drop(&mut self) {
        self.unwind_suspended_threads_for_shutdown();
    }
}
