//! Owned, same-OS-thread continuations for Lisp thread execution.
//!
//! The main execution shell owns these stacks outside the movable editor
//! payload. A resume transfers that actual payload to the child shell; a
//! suspension transfers it back without aliasing the parked shell.

use super::{Env, Interpreter, InterpreterState, InterpreterStateOwner, LispError, Value};
use corosensei::stack::{DefaultStack, Stack};
use corosensei::{Coroutine, CoroutineResult, Yielder};
use std::any::Any;
use std::cell::Cell;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

type EditorState = InterpreterStateOwner;
type ThreadYielder = Yielder<EditorState, EditorState>;

// Rust evaluator frames are larger than GNU's C frames. Reserve address space
// consistently with the existing optimized host-test stack; pages are committed
// only as used, and corosensei retains an inaccessible overflow guard page.
const LISP_THREAD_STACK_BYTES: usize = 128 * 1024 * 1024;

pub(super) struct ThreadCompletion {
    pub(super) state: EditorState,
    pub(super) result: Result<Result<Value, LispError>, Box<dyn Any + Send>>,
}

pub(super) struct ThreadContinuation {
    coroutine: Coroutine<EditorState, EditorState, ThreadCompletion>,
    yielder: Rc<Cell<*const ThreadYielder>>,
    stack_base: usize,
    stack_limit: usize,
}

/// Each resume has its own scope on the driving stack. In particular, a
/// continuation never retains a pointer to a previous resume's caller frame.
struct ResumeContext {
    editor: *const InterpreterState,
    yielder: Rc<Cell<*const ThreadYielder>>,
}

thread_local! {
    static CURRENT_RESUME: Cell<*const ResumeContext> = const { Cell::new(std::ptr::null()) };
    static CURRENT_STACK_BASE: Cell<Option<*const usize>> = const { Cell::new(None) };
    /// The lowest address of the owned stack running now, its guard page
    /// included; 0 on the OS thread's own stack.
    static CURRENT_STACK_LIMIT: Cell<usize> = const { Cell::new(0) };
    /// The address below which the running stack counts as overflowed
    /// (`c_stack_overflowed'): C_STACK_MARGIN above its lowest usable
    /// address; 0 when that is not known.
    static C_STACK_FLOOR: Cell<usize> = const { Cell::new(0) };
}

/// What a stack keeps below its floor: room for the Rust frames between two
/// of the Lisp call entries that test the floor (a primitive's own frames,
/// the printer's or `equal''s bounded recursion).  GNU's guard page is the
/// stack's end; a Rust frame cannot be unwound from a fault, so Emaxx stops
/// this far before it, or a quarter of a smaller stack's size before it.
pub(crate) const C_STACK_MARGIN: usize = 1 << 20;

/// The floor of a stack whose lowest usable address is LOWEST, below BASE:
/// `C_STACK_MARGIN' above LOWEST, or a quarter of the stack above it when
/// the stack is smaller than four margins.  0 (no floor) for no stack.
fn stack_floor(lowest: usize, base: usize) -> usize {
    if lowest == 0 || lowest >= base {
        return 0;
    }
    lowest + C_STACK_MARGIN.min((base - lowest) / 4)
}

/// The most stack one level of Lisp evaluation (one `lisp_eval_depth')
/// takes, Rust frames between the call entries included: measured at about
/// 600 bytes interpreted and 1.8 KB byte-compiled, with room for the heavier
/// primitives that call back into Lisp.  Below the depth this bound gives
/// for a stack (`c_stack_safe_depth') no call can reach its floor.
const C_STACK_BYTES_PER_LEVEL: usize = 8 * 1024;

struct ResumeGuard(*const ResumeContext);
pub(crate) struct StackBaseGuard(Option<*const usize>, usize, usize);

impl StackBaseGuard {
    /// A boundary on the OS thread's own stack, which the kernel maps only
    /// as deep as it has been used.
    pub(crate) fn enter(base: usize) -> Self {
        let floor = os_stack_floor(base);
        Self(
            CURRENT_STACK_BASE.replace(Some(base as *const usize)),
            CURRENT_STACK_LIMIT.replace(0),
            C_STACK_FLOOR.replace(floor),
        )
    }

    /// An owned stack reserved from LIMIT (its guard page included) up to
    /// BASE.
    fn enter_owned(base: usize, limit: usize) -> Self {
        Self(
            CURRENT_STACK_BASE.replace(Some(base as *const usize)),
            CURRENT_STACK_LIMIT.replace(limit),
            C_STACK_FLOOR.replace(stack_floor(limit, base)),
        )
    }
}

impl Drop for StackBaseGuard {
    fn drop(&mut self) {
        CURRENT_STACK_BASE.set(self.0);
        CURRENT_STACK_LIMIT.set(self.1);
        C_STACK_FLOOR.set(self.2);
    }
}

/// The floor of the OS thread's stack above BASE.  The process's main
/// thread grows its stack down to RLIMIT_STACK's soft limit below the top
/// of its stack mapping (emacs.c's main raised it), which lies above the
/// arguments, the environment and the auxiliary vector the kernel put
/// there; another thread's stack is the size pthread gave it.  0 (no
/// floor) when the limit is unlimited or not known.  GNU's Linux seccomp
/// policy permits getrlimit and gettid, not pthread_getattr_np's affinity
/// query, so the main thread asks only those and reads the auxiliary
/// vector.
fn os_stack_floor(base: usize) -> usize {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: getpid and gettid have no preconditions.
        let main_thread =
            unsafe { libc::getpid() as libc::c_long == libc::syscall(libc::SYS_gettid) };
        let lowest = if main_thread {
            let mut rlim = std::mem::MaybeUninit::<libc::rlimit>::uninit();
            // SAFETY: getrlimit fills RLIM on success, the only case read.
            if unsafe { libc::getrlimit(libc::RLIMIT_STACK, rlim.as_mut_ptr()) } != 0 {
                return 0;
            }
            // SAFETY: initialized by the successful getrlimit above.
            let rlim = unsafe { rlim.assume_init() };
            if rlim.rlim_cur == libc::RLIM_INFINITY {
                return 0;
            }
            main_stack_top()
                .unwrap_or(base)
                .saturating_sub(usize::try_from(rlim.rlim_cur).unwrap_or(usize::MAX))
        } else {
            match crate::lisp::alloc::os_stack_range() {
                Some((start, _)) => start,
                None => return 0,
            }
        };
        stack_floor(lowest, base)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = base;
        0
    }
}

/// The end of the main thread's stack mapping: the page above the exec
/// file name, which the kernel copied to the mapping's top before the
/// environment and argument strings (`getauxval (AT_EXECFN)').
#[cfg(target_os = "linux")]
fn main_stack_top() -> Option<usize> {
    // SAFETY: getauxval reads the auxiliary vector; AT_EXECFN, when
    // present, is the address of a NUL-terminated string on the stack.
    let execfn = unsafe { libc::getauxval(libc::AT_EXECFN) } as usize;
    if execfn == 0 {
        return None;
    }
    // SAFETY: as above, a NUL-terminated string; sysconf reads a value.
    let end = execfn + unsafe { libc::strlen(execfn as *const libc::c_char) } + 1;
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    Some(end.div_ceil(page) * page)
}

/// Whether the running stack has reached its floor: sysdep.c's
/// stack_overflow, tested before the stack is exhausted rather than in the
/// SIGSEGV handler of the fault past it.
#[inline]
pub(crate) fn c_stack_overflowed() -> bool {
    let floor = C_STACK_FLOOR.get();
    floor != 0 && crate::lisp::alloc::approximate_stack_pointer() < floor
}

/// The Lisp depth below which no call can reach the running stack's floor
/// (`C_STACK_BYTES_PER_LEVEL' a level from its base), so the call entries'
/// fast paths need not test it; i64::MAX when the stack has no floor.
pub(crate) fn c_stack_safe_depth() -> i64 {
    let floor = C_STACK_FLOOR.get();
    match CURRENT_STACK_BASE.get() {
        Some(base) if floor != 0 => {
            i64::try_from((base as usize).saturating_sub(floor) / C_STACK_BYTES_PER_LEVEL)
                .unwrap_or(i64::MAX)
        }
        _ => i64::MAX,
    }
}

/// Before an abort's core dump: the owned stack's pages below the stack
/// pointer are left out of it. The stack is a 128 MB reservation of which
/// a run touches little, where the process stack GNU runs on is mapped
/// only as deep as it has been used, and a core written to a pipe (a
/// crash collector) carries every untouched page as zeros: a module
/// assertion's core was 190 MB against GNU's 44 MB. A crash by a signal
/// still dumps the whole stack.
pub(crate) fn leave_unused_stack_out_of_core() {
    #[cfg(target_os = "linux")]
    {
        let limit = CURRENT_STACK_LIMIT.get();
        if limit == 0 {
            return;
        }
        // SAFETY: sysconf reads a configuration value.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
        // This call's frame and the red zone below it stay.
        let end =
            crate::lisp::alloc::approximate_stack_pointer().saturating_sub(page) & !(page - 1);
        if end > limit {
            // SAFETY: [LIMIT, END) lies in the running owned stack's
            // mapping, below every live frame; MADV_DONTDUMP changes only
            // what a core dump includes.
            unsafe {
                libc::madvise(limit as *mut libc::c_void, end - limit, libc::MADV_DONTDUMP);
            }
        }
    }
}

/// The caller's actual stack remains live during either an on-stack call
/// or a coroutine resume. Nested calls can have an alternate stack as their
/// caller, so pthread's OS-stack bound is only the outermost fallback.
/// Remove the range on return and panic before its stack can be released.
#[inline]
fn with_driving_stack<R>(body: impl FnOnce() -> R) -> R {
    struct DriverRegionGuard;
    impl Drop for DriverRegionGuard {
        fn drop(&mut self) {
            crate::lisp::alloc::pop_driver_region();
        }
    }

    let base = CURRENT_STACK_BASE
        .get()
        .map(|base| base as usize)
        .or_else(crate::lisp::alloc::os_stack_base)
        .unwrap_or(0);
    // alloc.c:flush_stack_call_func: expose the callee-saved registers
    // inside the region before the switch saves them below its boundary.
    let mut spill = [0usize; 16];
    crate::lisp::alloc::spill_registers(&mut spill);
    crate::lisp::alloc::push_driver_region(crate::lisp::alloc::approximate_stack_pointer(), base);
    let guard = DriverRegionGuard;
    let result = body();
    std::hint::black_box(&spill);
    drop(guard);
    result
}

/// Run on an owned stack while publishing its physical upper bound to native
/// collection. The OS thread's pthread stack attributes describe its original
/// stack, so they cannot be used while an alternate stack is active.
pub(crate) fn on_stack<R>(stack: DefaultStack, body: impl FnOnce() -> R) -> R {
    let (base, limit) = (stack.base().get(), stack.limit().get());
    with_driving_stack(|| {
        corosensei::on_stack(stack, || {
            let _guard = StackBaseGuard::enter_owned(base, limit);
            body()
        })
    })
}

impl Drop for ResumeGuard {
    fn drop(&mut self) {
        CURRENT_RESUME.set(self.0);
    }
}

impl ThreadContinuation {
    pub(super) fn new(function: Value) -> std::io::Result<Self> {
        Self::with_body(move |interpreter| {
            interpreter.call_function_value(function, None, &[], &mut Env::new())
        })
    }

    fn with_body(
        body: impl FnOnce(&mut Interpreter) -> Result<Value, LispError> + 'static,
    ) -> std::io::Result<Self> {
        let stack = DefaultStack::new(LISP_THREAD_STACK_BYTES)?;
        let (stack_base, stack_limit) = (stack.base().get(), stack.limit().get());
        let yielder = Rc::new(Cell::new(std::ptr::null()));
        let entry_yielder = Rc::clone(&yielder);
        let coroutine = Coroutine::with_stack(stack, move |yielder, state| {
            entry_yielder.set(std::ptr::from_ref(yielder));
            let mut interpreter = Interpreter {
                state: Some(state),
                continuations: ThreadContinuations::default(),
            };
            // Recover the editor payload before propagating a Rust panic to
            // the driving shell, so that it can perform orderly stack teardown.
            let result = catch_unwind(AssertUnwindSafe(|| body(&mut interpreter)));
            ThreadCompletion {
                state: interpreter
                    .state
                    .take()
                    .expect("returning thread owns editor state"),
                result,
            }
        });
        Ok(Self {
            coroutine,
            yielder,
            stack_base,
            stack_limit,
        })
    }

    pub(super) fn resume(
        &mut self,
        state: EditorState,
    ) -> CoroutineResult<EditorState, ThreadCompletion> {
        let context = ResumeContext {
            editor: std::ptr::from_ref(&*state),
            yielder: Rc::clone(&self.yielder),
        };
        let _guard = ResumeGuard(CURRENT_RESUME.replace(std::ptr::from_ref(&context)));
        with_driving_stack(|| {
            crate::lisp::alloc::forget_parked_stack(self.stack_base);
            let _stack_guard = StackBaseGuard::enter_owned(self.stack_base, self.stack_limit);
            self.coroutine.resume(state)
        })
    }

    pub(super) fn done(&self) -> bool {
        self.coroutine.done()
    }
}

#[derive(Default)]
pub(super) struct ThreadContinuations {
    pub(super) threads: HashMap<u64, ThreadContinuation>,
}

impl Clone for ThreadContinuations {
    fn clone(&self) -> Self {
        assert!(
            self.threads.is_empty(),
            "cannot clone an editor with suspended threads"
        );
        Self::default()
    }
}

pub(super) fn can_suspend(interpreter: &Interpreter) -> bool {
    CURRENT_RESUME.with(|current| {
        let context = current.get();
        // SAFETY: only resume installs this scope, and its private guard
        // clears/restores the pointer before that caller frame returns.
        !context.is_null() && unsafe { (*context).editor == std::ptr::from_ref(&**interpreter) }
    })
}

pub(crate) fn suspend(interpreter: &mut Interpreter) -> Result<(), LispError> {
    interpreter.materialize_native_backtrace_arguments()?;
    crate::lisp::native_comp::with_thread_suspended(interpreter, suspend_payload)?;
    // During editor teardown, leave native/Rust frames through ordinary
    // non-catchable Lisp termination, never a forced Rust unwind through C.
    interpreter.check_thread_termination()
}

fn suspend_payload(interpreter: &mut Interpreter) {
    let yielder = CURRENT_RESUME.with(|current| {
        let context = current.get();
        assert!(
            !context.is_null(),
            "thread suspension needs a live resume scope"
        );
        // SAFETY: the private resume scope is live throughout this call.
        let context = unsafe { &*context };
        assert_eq!(context.editor, std::ptr::from_ref(&**interpreter));
        context.yielder.get()
    });
    assert!(
        !yielder.is_null(),
        "coroutine entry installs its actual yielder"
    );
    let state = interpreter
        .state
        .take()
        .expect("suspending thread owns editor state");
    // This coroutine's stack parks from its base down to here: the
    // callee-saved registers spilled into this frame first, as a thread
    // blocking inside flush_stack_call_func has them in the scanned
    // range (the switch saves them below the top recorded here).
    let mut spill = [0usize; 16];
    crate::lisp::alloc::spill_registers(&mut spill);
    if let Some(base) = CURRENT_STACK_BASE.get() {
        crate::lisp::alloc::note_parked_stack(
            base as usize,
            crate::lisp::alloc::approximate_stack_pointer(),
        );
    }
    // SAFETY: the yielder is borrowed by the coroutine's entry function and
    // remains live until that function returns. It is used only while this
    // same continuation is active; no Send implementation is introduced.
    let state = unsafe { &*yielder }.suspend(state);
    std::hint::black_box(&spill);
    interpreter.state = Some(state);
}

pub(crate) fn current_stack_base() -> Option<*const usize> {
    CURRENT_STACK_BASE.get()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lisp::types::Kind;
    use crate::lisp::types::LispErrorKind;

    /// The VmFlags of the mapping holding ADDRESS in /proc/self/smaps.
    #[cfg(target_os = "linux")]
    fn mapping_flags(address: usize) -> String {
        let smaps = std::fs::read_to_string("/proc/self/smaps").expect("read smaps");
        let mut inside = false;
        for line in smaps.lines() {
            if let Some((range, _)) = line.split_once(' ')
                && let Some((start, end)) = range.split_once('-')
                && let (Ok(start), Ok(end)) = (
                    usize::from_str_radix(start, 16),
                    usize::from_str_radix(end, 16),
                )
            {
                inside = (start..end).contains(&address);
            } else if inside && let Some(flags) = line.strip_prefix("VmFlags:") {
                return flags.trim().to_string();
            }
        }
        panic!("no mapping holds {address:#x}")
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_abort_leaves_the_owned_stack_below_its_frames_out_of_the_core() {
        let stack = DefaultStack::new(8 * 1024 * 1024).expect("owned stack");
        let limit = stack.limit().get();
        let page = 4096;
        on_stack(stack, || {
            let frame = crate::lisp::alloc::approximate_stack_pointer();
            leave_unused_stack_out_of_core();
            let excluded = |address| mapping_flags(address).split(' ').any(|flag| flag == "dd");
            // The untouched reservation, guard page included, is out of a
            // dump; the live frames (and this one's) stay in it.
            assert!(excluded(limit + page));
            assert!(excluded(frame - 16 * page));
            assert!(!excluded(frame));
        });
        // The OS thread's own stack is left as it is.
        leave_unused_stack_out_of_core();
        let frame = crate::lisp::alloc::approximate_stack_pointer();
        assert!(!mapping_flags(frame).split(' ').any(|flag| flag == "dd"));
    }

    #[test]
    fn alternate_stack_bounds_restore_after_nested_resume_and_panic() {
        assert!(current_stack_base().is_none());
        let stack = DefaultStack::new(LISP_THREAD_STACK_BYTES).expect("outer stack");
        let base = stack.base().get() as *const usize;
        on_stack(stack, || {
            assert_eq!(current_stack_base(), Some(base));
            let nested = DefaultStack::new(LISP_THREAD_STACK_BYTES).expect("nested stack");
            let nested_base = nested.base().get() as *const usize;
            assert!(
                catch_unwind(AssertUnwindSafe(|| on_stack(nested, || {
                    assert_eq!(current_stack_base(), Some(nested_base));
                    panic!("restore the caller's stack bound");
                })))
                .is_err()
            );
            assert_eq!(current_stack_base(), Some(base));
            let mut interpreter = Interpreter::new();
            let mut continuation = ThreadContinuation::with_body(|interpreter| {
                let child_base = current_stack_base().expect("resumed stack bound");
                suspend(interpreter)?;
                assert_eq!(current_stack_base(), Some(child_base));
                Ok(Value::Nil)
            })
            .expect("resumable stack");
            assert_ne!(continuation.stack_base, base as usize);
            let state = interpreter.state.take().expect("driver owns state");
            let CoroutineResult::Yield(state) = continuation.resume(state) else {
                panic!("child must suspend");
            };
            assert_eq!(current_stack_base(), Some(base));
            let CoroutineResult::Return(completion) = continuation.resume(state) else {
                panic!("child must return");
            };
            interpreter.state = Some(completion.state);
            assert_eq!(
                completion.result.expect("no panic").expect("Lisp result"),
                Value::Nil
            );
            assert_eq!(current_stack_base(), Some(base));
        });
        assert!(current_stack_base().is_none());
    }

    #[test]
    fn dropping_editor_resumes_suspended_native_and_rust_frames_to_termination() {
        struct FrameGuard(Rc<Cell<usize>>);
        impl Drop for FrameGuard {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        let dropped = Rc::new(Cell::new(0));
        let terminated = Rc::new(Cell::new(0));
        let mut interpreter = Interpreter::new();
        let table = crate::lisp::json::make_hash_table(&mut interpreter, "eq", Vec::new());
        interpreter.set_global_binding("native-suspension-weak-table", table);
        for native in [false, true] {
            let Kind::Record(id) = interpreter
                .make_thread(Value::symbol("ignore"), Value::Nil)
                .expect("create registered thread")
                .kind()
            else {
                panic!("thread record")
            };
            let dropped = Rc::clone(&dropped);
            let terminated = Rc::clone(&terminated);
            let continuation = ThreadContinuation::with_body(move |interpreter| {
                let _guard = FrameGuard(dropped);
                let result = if native {
                    crate::lisp::native_comp::invoke_suspension_probe(interpreter)
                } else {
                    suspend(interpreter).map(|()| Value::Nil)
                };
                if matches!(
                    result.as_ref().map_err(LispError::kind),
                    Err(LispErrorKind::Terminate(_))
                ) {
                    terminated.set(terminated.get() + 1);
                }
                result
            })
            .expect("actual owned execution stack");
            interpreter
                .new_thread_continuations
                .threads
                .insert(id.id, continuation);
            interpreter
                .step_thread(
                    crate::lisp::eval::ThreadRef::from_record_id(id.id),
                    &mut Env::new(),
                )
                .expect("suspend original execution frames");
            assert!(interpreter.thread_live(crate::lisp::eval::ThreadRef::from_record_id(id.id)));
        }
        assert_eq!(interpreter.continuations.threads.len(), 2);
        assert_eq!(dropped.get(), 0);
        assert_eq!(terminated.get(), 0);
        drop(interpreter);
        assert_eq!(terminated.get(), 2, "both original frames resumed normally");
        assert_eq!(dropped.get(), 2, "both Rust frame guards were released");
        assert!(current_stack_base().is_none());

        // A leaked TLS owner would misdirect this fresh interpreter's
        // ordinary native call.
        let mut fresh = Interpreter::new();
        assert_eq!(
            crate::lisp::native_comp::invoke_suspension_companion(&mut fresh)
                .expect("fresh native invocation after editor teardown"),
            Value::Integer(42)
        );
    }

    #[test]
    fn native_continuations_can_return_in_non_lifo_order() {
        let mut interpreter = Interpreter::new();
        // A weak table for each probe's key. With one table, the second
        // probe's `puthash' reads the first key, and a copy of it that a
        // returned callee left in its stack, under a frame still live when
        // the second stack parks, keeps it through the conservative scan of
        // that parked stack after the first stack has returned.
        let tables = [(); 2].map(|()| {
            let table = crate::lisp::json::make_hash_table(&mut interpreter, "eq", Vec::new());
            let Kind::HashTable(table_id) = table.kind() else {
                panic!("weak table record")
            };
            table_id.set_weakness(1);
            table_id
        });
        let mut first =
            ThreadContinuation::with_body(crate::lisp::native_comp::invoke_suspension_probe)
                .expect("first native stack");
        let mut second =
            ThreadContinuation::with_body(crate::lisp::native_comp::invoke_suspension_probe)
                .expect("second native stack");
        for (continuation, table_id) in [(&mut first, tables[0]), (&mut second, tables[1])] {
            interpreter
                .set_global_binding("native-suspension-weak-table", Value::HashTable(table_id));
            let CoroutineResult::Yield(state) =
                continuation.resume(interpreter.state.take().expect("state"))
            else {
                panic!("both actual native frames must suspend");
            };
            interpreter.state = Some(state);
        }
        for (continuation, roots, enabled) in [
            (&mut first, [1, 1], Value::T),
            (&mut second, [0, 1], Value::Nil),
        ] {
            // Earlier collections can leave pointer words in returned
            // driver frames. Clear only dead stack space: both suspended
            // native stacks and every live caller remain GC roots.
            crate::lisp::alloc::clobber_stack();
            crate::lisp::primitives::call(
                &mut interpreter,
                "garbage-collect",
                &[],
                &mut Env::new(),
            )
            .expect("collect all suspended machine stacks");
            assert_eq!(tables.map(|table_id| table_id.count()), roots);
            interpreter.set_global_binding_key(cached_symbol!("symbols-with-pos-enabled"), enabled);
            let CoroutineResult::Return(completion) =
                continuation.resume(interpreter.state.take().expect("state"))
            else {
                panic!("each original native frame resumes then returns");
            };
            interpreter.state = Some(completion.state);
            assert_eq!(
                completion.result.expect("no panic").expect("native result"),
                Value::list([Value::Integer(17)])
            );
            assert!(continuation.done());
        }
        crate::lisp::alloc::clobber_stack();
        crate::lisp::primitives::call(&mut interpreter, "garbage-collect", &[], &mut Env::new())
            .expect("collect after both native stacks return");
        assert_eq!(tables.map(|table_id| table_id.count()), [0, 0]);
    }

    #[test]
    fn native_machine_frame_and_unwind_roots_survive_an_actual_stack_switch() {
        let mut interpreter = Interpreter::new();
        let table = crate::lisp::json::make_hash_table(&mut interpreter, "eq", Vec::new());
        let Kind::HashTable(table_id) = table.kind() else {
            panic!("weak table record");
        };
        table_id.set_weakness(1);
        interpreter.set_global_binding("native-suspension-weak-table", Value::HashTable(table_id));
        let mut continuation =
            ThreadContinuation::with_body(crate::lisp::native_comp::invoke_suspension_probe)
                .expect("guarded native stack");
        let CoroutineResult::Yield(state) =
            continuation.resume(interpreter.state.take().expect("state"))
        else {
            panic!("native callback must suspend its actual machine frame");
        };
        interpreter.state = Some(state);
        crate::lisp::primitives::call(&mut interpreter, "garbage-collect", &[], &mut Env::new())
            .expect("real GC while native code is suspended");
        assert_eq!(
            table_id.count(),
            1,
            "the suspended native unwind action owns the weak key"
        );
        // A separate native invocation on the driving stack must use this
        // same heap.
        assert_eq!(
            crate::lisp::native_comp::invoke_suspension_companion(&mut interpreter)
                .expect("independent native activation"),
            Value::Integer(42)
        );
        let CoroutineResult::Return(completion) =
            continuation.resume(interpreter.state.take().expect("state"))
        else {
            panic!("native frame must return after resuming");
        };
        interpreter.state = Some(completion.state);
        assert_eq!(
            completion
                .result
                .expect("no Rust panic")
                .expect("native result"),
            Value::list([Value::Integer(17)]),
            "native-only word survived the other stack's collection"
        );
        assert!(continuation.done());
        crate::lisp::alloc::clobber_stack();
        crate::lisp::primitives::call(&mut interpreter, "garbage-collect", &[], &mut Env::new())
            .expect("collect after native frame exits");
        assert!(
            (table_id.count() == 0),
            "completed native unwind roots must be removed"
        );
    }

    #[test]
    fn owned_continuation_resumes_the_actual_nested_rust_frame() {
        fn nested(interpreter: &mut Interpreter) -> Result<Value, LispError> {
            let mut local = vec![Value::list([Value::Integer(11)])];
            let table = interpreter
                .symbol_value("continuation-table")
                .expect("weak table");
            crate::lisp::primitives::call(
                interpreter,
                "puthash",
                &[local[0], Value::T, table],
                &mut Env::new(),
            )?;
            let address = local.as_ptr();
            assert!(can_suspend(interpreter));
            interpreter.with_lisp_stack_roots(&local, suspend)?;
            assert_eq!(local.as_ptr(), address);
            local.push(
                interpreter
                    .symbol_value("continuation-write")
                    .expect("parent write"),
            );
            interpreter.with_lisp_stack_roots(&local, suspend)?;
            Ok(Value::list(local))
        }
        // The driver's frame holds the child's result (the weak key in
        // it) until it returns: a frame of its own, the stack under the
        // test cleared before the collection that expects the key gone.
        #[inline(never)]
        fn drive(
            interpreter: &mut Interpreter,
            table_id: crate::lisp::types::HashTableRef,
            payload: usize,
        ) {
            let mut continuation =
                ThreadContinuation::with_body(nested).expect("guarded coroutine stack");
            assert!(current_stack_base().is_none());
            for index in 0..2 {
                let state = interpreter.state.take().expect("driver owns the payload");
                let CoroutineResult::Yield(state) = continuation.resume(state) else {
                    panic!("nested function must suspend before returning");
                };
                interpreter.state = Some(state);
                assert_eq!(std::ptr::from_ref(&**interpreter) as usize, payload);
                assert!(
                    current_stack_base().is_none(),
                    "resume scope removed on parent stack"
                );
                crate::lisp::primitives::call(interpreter, "garbage-collect", &[], &mut Env::new())
                    .expect("collect while the actual child frame is suspended");
                assert_eq!(table_id.count(), 1);
                if index == 0 {
                    interpreter.set_global_binding("continuation-write", Value::Integer(29));
                }
            }
            let CoroutineResult::Return(completion) =
                continuation.resume(interpreter.state.take().expect("driver owns payload"))
            else {
                panic!("nested function must now return");
            };
            interpreter.state = Some(completion.state);
            assert_eq!(
                completion
                    .result
                    .expect("no Rust panic")
                    .expect("Lisp result"),
                Value::list([Value::list([Value::Integer(11)]), Value::Integer(29)])
            );
            assert!(continuation.done());
            assert_eq!(std::ptr::from_ref(&**interpreter) as usize, payload);
        }
        let mut interpreter = Interpreter::new();
        let table = crate::lisp::json::make_hash_table(&mut interpreter, "eq", Vec::new());
        let Kind::HashTable(table_id) = table.kind() else {
            panic!("hash table must be a record")
        };
        table_id.set_weakness(1);
        interpreter.set_global_binding("continuation-table", Value::HashTable(table_id));
        let payload = std::ptr::from_ref(&*interpreter) as usize;
        drive(&mut interpreter, table_id, payload);
        crate::lisp::alloc::clobber_stack();
        crate::lisp::primitives::call(&mut interpreter, "garbage-collect", &[], &mut Env::new())
            .expect("collect after the child frame and result are released");
        assert!((table_id.count() == 0));
    }
}
