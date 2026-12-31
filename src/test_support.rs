use crate::lisp::cached_symbol;
use std::cell::RefCell;
use std::sync::{Condvar, Mutex, OnceLock};

use crate::lisp::eval::Interpreter;
use crate::lisp::types::{Env, LispError, Value};

const MAX_CONCURRENT_HOST_HEAVY_TESTS: usize = 2;

#[derive(Default)]
struct HostTestState {
    shared_active: usize,
    exclusive_active: bool,
    exclusive_waiters: usize,
}

struct HostTestGate {
    state: Mutex<HostTestState>,
    available: Condvar,
}

impl HostTestGate {
    const fn new() -> Self {
        Self {
            state: Mutex::new(HostTestState {
                shared_active: 0,
                exclusive_active: false,
                exclusive_waiters: 0,
            }),
            available: Condvar::new(),
        }
    }

    fn acquire_shared(&'static self) -> HostTestPermit {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while state.exclusive_active
            || state.exclusive_waiters > 0
            || state.shared_active >= MAX_CONCURRENT_HOST_HEAVY_TESTS
        {
            state = self
                .available
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        state.shared_active += 1;
        HostTestPermit {
            gate: self,
            kind: HostTestPermitKind::Shared,
            process: false,
        }
    }

    /// The exclusive permit if no permit is held or wanted now.
    fn try_acquire_exclusive(&'static self) -> Option<HostTestPermit> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.exclusive_active || state.shared_active > 0 || state.exclusive_waiters > 0 {
            return None;
        }
        state.exclusive_active = true;
        Some(HostTestPermit {
            gate: self,
            kind: HostTestPermitKind::Exclusive,
            process: false,
        })
    }

    fn acquire_exclusive(&'static self) -> HostTestPermit {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.exclusive_waiters += 1;
        while state.exclusive_active || state.shared_active > 0 {
            state = self
                .available
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        state.exclusive_waiters -= 1;
        state.exclusive_active = true;
        HostTestPermit {
            gate: self,
            kind: HostTestPermitKind::Exclusive,
            process: false,
        }
    }
}

enum HostTestPermitKind {
    Shared,
    Exclusive,
    /// This thread already holds a real permit (a large-stack wrapper moved
    /// one in), so a nested acquisition must not book a second slot: with
    /// MAX_CONCURRENT_HOST_HEAVY_TESTS = 2, two tests each holding one
    /// permit and each waiting for a second deadlock the whole suite.  The
    /// gdb-verified hang: `run_with_large_stack' moves its permit into the
    /// big-stack thread, whose `upstream_batch_interpreter_with_features'
    /// then calls `acquire_host_test_permit' again.  An inherited permit
    /// keeps the invariant "one slot per concurrently-running marked test"
    /// and releases nothing on drop.
    Inherited,
}

thread_local! {
    static HOST_PERMIT_HELD_BY_THIS_THREAD: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Permit for tests that deliberately share scarce or process-wide host
/// resources. Dropping it releases the next marked test; unmarked Rust tests
/// continue to use the test runner's ordinary parallelism.
pub(crate) struct HostTestPermit {
    gate: &'static HostTestGate,
    kind: HostTestPermitKind,
    /// Whether the test's thread held the process-test permit when it
    /// took this one.
    process: bool,
}

impl HostTestPermit {
    /// The permit, moved to the OS thread a test goes on on (the
    /// large-stack wrappers call this from the spawned thread before the
    /// test body).  The test's permits are its continuation's while its
    /// own thread waits for it: a host permit asked for there is
    /// inherited, and so is the process-test permit, when the test's
    /// thread holds it.
    pub(crate) fn moved_to_this_thread(self) -> Self {
        HOST_PERMIT_HELD_BY_THIS_THREAD.with(|held| held.set(true));
        if self.process {
            PROCESS_TEST_PERMIT.with(|slot| {
                slot.borrow_mut().get_or_insert(HostTestPermit {
                    gate: process_test_gate(),
                    kind: HostTestPermitKind::Inherited,
                    process: false,
                });
            });
        }
        self
    }
}

impl Drop for HostTestPermit {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.kind {
            HostTestPermitKind::Shared => state.shared_active -= 1,
            HostTestPermitKind::Exclusive => state.exclusive_active = false,
            HostTestPermitKind::Inherited => {}
        }
        self.gate.available.notify_all();
    }
}

fn host_test_gate() -> &'static HostTestGate {
    static GATE: OnceLock<HostTestGate> = OnceLock::new();
    GATE.get_or_init(HostTestGate::new)
}

fn process_test_gate() -> &'static HostTestGate {
    static GATE: OnceLock<HostTestGate> = OnceLock::new();
    GATE.get_or_init(HostTestGate::new)
}

/// Source reconstruction tree-walks and macroexpands the entire GNU preload
/// image.  Running several copies at once only multiplies wall time and makes
/// libtest's 60-second warning look like a product hang.  Serialize that
/// setup phase while leaving both compiled startup and the test bodies under
/// the ordinary bounded-parallel scheduler.
pub(crate) fn acquire_batch_source_bootstrap_permit() -> std::sync::MutexGuard<'static, ()> {
    static GATE: OnceLock<Mutex<()>> = OnceLock::new();
    GATE.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

thread_local! {
    /// Held until libtest tears down the current test thread. This makes the
    /// process boundary the single owner of process-test serialization: a new
    /// test cannot forget an annotation, while repeated process calls in one
    /// test do not deadlock by trying to acquire the gate again.
    static PROCESS_TEST_PERMIT: RefCell<Option<HostTestPermit>> = const { RefCell::new(None) };
}

/// Preserve the existing bounded parallelism for ordinary host-heavy tests.
/// A thread that already holds a moved-in permit gets an inherited no-op
/// permit instead of booking a second slot (see HostTestPermitKind), and so
/// does a thread that holds the Lisp runtime: host permits come before the
/// runtime, which already keeps every other Lisp test out, and a slot it
/// waited for here could be held by a test waiting for its runtime.  They
/// come before the process-test permit too, which every boot takes: a
/// thread that holds that permit is inherited one as well, since a slot
/// it waited for could be held by a test waiting to boot.
pub(crate) fn acquire_host_test_permit() -> HostTestPermit {
    let process = holds_process_test_permit();
    let mut permit = if HOST_PERMIT_HELD_BY_THIS_THREAD.with(std::cell::Cell::get)
        || crate::lisp::runtime::held()
        || process
    {
        HostTestPermit {
            gate: host_test_gate(),
            kind: HostTestPermitKind::Inherited,
            process: false,
        }
    } else {
        host_test_gate().acquire_shared()
    };
    permit.process = process;
    permit
}

/// Isolate a test proven sensitive to competition from other host-heavy tests.
/// It waits for every shared permit, whose holders may be waiting for the
/// runtime, so a thread holding the runtime may not ask for it.
pub(crate) fn acquire_exclusive_host_test_permit() -> HostTestPermit {
    assert!(
        !crate::lisp::runtime::held(),
        "take the exclusive permit before the first Lisp use"
    );
    let mut permit = host_test_gate().acquire_exclusive();
    permit.process = holds_process_test_permit();
    permit
}

/// Serialize tests that cross Emaxx's host-process boundary.
///
/// The permit deliberately belongs to a separate gate from the bounded
/// host-heavy gate. Large-stack tests acquire the latter before their body
/// runs, so sharing a gate here would make nested process calls self-deadlock.
///
/// The permit comes before the Lisp runtime: no thread waits for it while
/// it holds the runtime.  A test may run GNU on its own thread, which takes
/// the permit and no runtime, and then join a thread of its own that builds
/// an editor; a thread that holds the runtime and finds the permit taken
/// lends the runtime while it waits (`runtime::release_while', as
/// thread-join gives global_lock up), so the two orders cannot meet.  The
/// permit is its thread's until the thread exits, and its large-stack
/// continuation's while it waits for one (`moved_to_this_thread').  Every
/// boot takes it (`batch::initialize_interpreter'): the image an editor
/// starts from is the process's one dump.
pub(crate) fn mark_process_test() {
    PROCESS_TEST_PERMIT.with(|slot| {
        if slot.borrow().is_none() {
            let permit = process_test_gate()
                .try_acquire_exclusive()
                .unwrap_or_else(|| {
                    crate::lisp::runtime::release_while(|| process_test_gate().acquire_exclusive())
                });
            *slot.borrow_mut() = Some(permit);
        }
    });
}

/// Whether this test thread holds the process-test permit, its own or
/// its waiting test's (`HostTestPermit::moved_to_this_thread').
pub(crate) fn holds_process_test_permit() -> bool {
    PROCESS_TEST_PERMIT.with(|slot| slot.borrow().is_some())
}

/// Initialize GNU's early Lisp owners in their `loadup.el` order.
///
/// This is the smallest honest runtime for tests whose subject executes
/// portable definitions from subr.el (for example, compiled expansions of
/// `with-temp-buffer`).  Tests of the file-less C/Rust host must continue to
/// construct `Interpreter::new` directly.
pub(crate) fn initialized_gnu_early_lisp_interpreter() -> Interpreter {
    let upstream = crate::compat::project_root().join("../emacs");
    let mut interpreter = Interpreter::new();
    interpreter.set_load_path(
        crate::compat::emaxx_upstream_load_path(&upstream)
            .expect("resolve upstream GNU Lisp load path"),
    );
    for library in [
        "emacs-lisp/debug-early",
        "emacs-lisp/byte-run",
        "emacs-lisp/backquote",
        "subr",
    ] {
        interpreter
            .load_target(library)
            .unwrap_or_else(|error| panic!("load GNU early owner {library}: {error}"));
    }
    // This deliberately-small fixture represents a running dumped Emacs,
    // not the raw temacs state from `Interpreter::new'.  The production
    // image builder reaches this transition by executing unchanged
    // loadup.el, whose final pre-dump assignment clears `purify-flag'.
    // Materialize that already-established phase boundary here so runtime
    // definitions are not recursively copied into simulated pure storage.
    interpreter.set_global_binding_key(cached_symbol!("purify-flag"), Value::Nil);
    configure_embedded_native_compilation(&mut interpreter);
    interpreter
}

/// The early-Lisp runtime carried on through loadup.el's owners up to
/// window.el, for tests whose subject waits (wait_reading_process_output
/// applies the initial frame's queued menu-bar resize) or resizes a frame:
/// adjust_frame_size calls window.el's `frame-windows-min-size',
/// `window--resize-root-window' and `window--pixel-to-total', which every
/// running GNU Emacs has preloaded.
pub(crate) fn initialized_gnu_window_lisp_interpreter() -> Interpreter {
    initialized_gnu_early_lisp_interpreter_with(&[
        "keymap",
        "version",
        "widget",
        "custom",
        "emacs-lisp/map-ynp",
        "international/mule",
        "international/mule-conf",
        "env",
        "format",
        "bindings",
        "window",
    ])
}

/// comp.el's `comp--final' compiles in a child editor started as
/// `invocation-name -no-comp-spawn -Q --batch -l TEMP', and data.c's
/// `fset' of a primitive asks comp-run.el to compile a trampoline the same
/// way.  A Rust test process is its own `invocation-name', and libtest
/// cannot act as that child ("Unrecognized option: 'n'"), so the fixtures
/// use GNU's batch-compilation mode, which emits code in this process.
/// `comp-no-spawn' must remain nil: setting it skips ordinary compilation,
/// including a missing advice trampoline. Keep subr trampolines enabled as
/// startup left them. Only deferred compilation of loaded files is disabled;
/// foreground native compilation and missing trampolines still run. The CLI
/// keeps GNU's defaults.
pub(crate) fn configure_embedded_native_compilation(interpreter: &mut Interpreter) {
    eval_lisp(
        interpreter,
        &mut crate::lisp::types::Env::new(),
        "(setq comp-no-spawn nil comp-running-batch-compilation t
               native-comp-jit-compilation nil)",
    )
    .expect("configure embedded native compilation");
}

/// Replace a bare test interpreter with the same GNU Lisp image used by
/// normal Emaxx batch startup.
///
/// Tests must exercise the upstream Lisp owners directly.  In particular,
/// they must not load project-local compatibility facades that can mask a
/// missing primitive or move policy across the GNU C/Elisp boundary.
pub(crate) fn replace_with_gnu_batch_runtime(interpreter: &mut Interpreter) {
    let emacs_repo = crate::compat::project_root().join("../emacs");
    let options = crate::batch::BatchRunOptions {
        load_path: crate::compat::emaxx_upstream_load_path(&emacs_repo)
            .expect("resolve upstream GNU Lisp load path"),
        ..Default::default()
    };
    // Retire the previous session before loading another session's .eln
    // files. dlopen reuses live library handles, whose static relocation
    // words belong to the previous interpreter's native heap.
    drop(std::mem::take(interpreter));
    *interpreter = crate::batch::initialize_batch_interpreter(&options)
        .expect("reconstruct compiled GNU batch Lisp image");
    configure_embedded_native_compilation(interpreter);
}

/// Initialize the same GNU-owned Lisp environment used by Emaxx batch mode.
/// Ownership-sensitive tests use this instead of rebuilding partial load
/// paths or quietly calling a dormant native dispatch arm.
/// The early-Lisp runtime plus additional GNU-owned libraries loaded from
/// the pinned checkout (help.el, keymap.el, cl-lib, ...), for tests whose
/// programs use those owners without paying for the full batch image.
pub(crate) fn initialized_gnu_early_lisp_interpreter_with(libraries: &[&str]) -> Interpreter {
    let mut interpreter = initialized_gnu_early_lisp_interpreter();
    for library in libraries {
        // loadup.el loads pcase with eager macro-expansion suspended: the
        // file's own pcase uses cannot expand until the file finishes.
        if *library == "emacs-lisp/pcase" {
            eval_lisp(
                &mut interpreter,
                &mut crate::lisp::types::Env::new(),
                "(let ((macroexp--pending-eager-loads '(skip))) (load \"emacs-lisp/pcase\"))",
            )
            .unwrap_or_else(|error| panic!("load GNU library {library}: {error}"));
            continue;
        }
        interpreter
            .load_target(library)
            .unwrap_or_else(|error| panic!("load GNU library {library}: {error}"));
    }
    interpreter
}

/// Run the production C entry and unchanged GNU interactive startup. Quick
/// startup skips init files, but still reads GNU's normal abbrev file. Run
/// this fixture in a process with an isolated HOME; -Q alone is not isolation.
pub(crate) fn initialized_upstream_interactive_interpreter() -> Interpreter {
    let mut interpreter =
        crate::batch::initialize_interactive_interpreter(&crate::batch::BatchRunOptions {
            no_site_lisp: true,
            defer_delayed_custom_init: true,
            ..Default::default()
        })
        .expect("reconstruct interactive runtime");
    crate::batch::initialize_initial_frame_faces(&mut interpreter).expect("initialize frame faces");
    crate::batch::safe_run_hooks(
        &mut interpreter,
        &crate::lisp::types::symbols::SymbolKey::new("after-pdump-load-hook").symbol(),
    )
    .expect("run the initialized session's hook");
    crate::lisp::primitives::set_initial_minibuffer_mode(&mut interpreter)
        .expect("level-0 minibuffer takes its inactive mode");
    crate::batch::run_startup_top_level(&mut interpreter, &["emaxx".into(), "-Q".into()])
        .expect("GNU interactive startup completes");
    assert!(interpreter.take_pending_termination().is_none());
    interpreter
}

pub(crate) fn initialized_upstream_batch_interpreter() -> Interpreter {
    // EMAXX_IMAGE_TEMPLATE=1: reconstruct the image once per test process
    // and clone it per test (issue #11).  The clone shares immutable Rc
    // structure; interpreter-owned tables are per-clone.  Validation
    // criterion: identical results to the reconstruct-per-test path,
    // stage for stage.
    if std::env::var("EMAXX_IMAGE_TEMPLATE").is_ok() {
        // A normal startup may load system .eln files. Their descriptors,
        // relocation words and heap belong to one interpreter and cannot be
        // copied with the Lisp template. Reconstruct fresh in that case.
        static FRESH_REQUIRED: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        if FRESH_REQUIRED.load(std::sync::atomic::Ordering::Relaxed) {
            return build_upstream_batch_interpreter();
        }
        // Process-global template.  Interpreter holds Rc graphs, which are
        // sound across threads only when uses never overlap.  The template
        // is built and cloned, and its clones are used and dropped, only by
        // the OS thread that holds the runtime, which it takes here (before
        // the template's lock) and keeps until it exits: another thread's
        // request waits until this thread's clones have been dropped, the
        // shared counts included.  The ACTIVE counter still makes one
        // thread's second request panic while its first clone is alive.
        // The template is a boot's image, the process's, so the request
        // takes the boot's permit first, and keeps it as its thread keeps
        // the runtime: a test lent the runtime while a clone lives waits
        // for the permit, and a boot under the template's lock never waits
        // for it while a thread that holds the runtime waits for the lock.
        mark_process_test();
        crate::lisp::runtime::ensure_held();
        struct AssertSend<T>(T);
        // SAFETY: what TEMPLATE holds is reached only under its lock, by
        // the thread that holds the runtime (above); its Rc graph, which
        // the clones share, is touched only by that thread until the
        // thread exits, and its clones are dropped by then.
        unsafe impl<T> Send for AssertSend<T> {}
        static TEMPLATE: std::sync::Mutex<Option<AssertSend<Interpreter>>> =
            std::sync::Mutex::new(None);
        use crate::lisp::eval::{IMAGE_TEMPLATE_ACTIVE, ImageTemplateToken};
        let mut slot = TEMPLATE.lock().expect("image template lock");
        if IMAGE_TEMPLATE_ACTIVE.load(std::sync::atomic::Ordering::SeqCst) != 0 {
            panic!(
                "EMAXX_IMAGE_TEMPLATE: a second template-derived interpreter \
                 was requested while this thread's first is live"
            );
        }
        if slot.is_none() {
            let started = std::time::Instant::now();
            let mut interpreter = build_upstream_batch_interpreter();
            if !interpreter.native_compiler.can_clone_image() {
                FRESH_REQUIRED.store(true, std::sync::atomic::Ordering::Relaxed);
                return interpreter;
            }
            // A dump keeps nil's and t's cells as they are now; the
            // template keeps them so for its clones.
            interpreter.keep_lispsym_cells();
            *slot = Some(AssertSend(interpreter));
            if std::env::var("EMAXX_DEBUG_TEMPLATE").is_ok() {
                eprintln!("TEMPLATE build {:?}", started.elapsed());
            }
        }
        let started = std::time::Instant::now();
        let mut clone = slot
            .as_ref()
            .expect("image template built")
            .0
            .deep_clone_image();
        if std::env::var("EMAXX_DEBUG_TEMPLATE").is_ok() {
            eprintln!("TEMPLATE clone {:?}", started.elapsed());
        }
        IMAGE_TEMPLATE_ACTIVE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        clone.image_template_token = Some(std::sync::Arc::new(ImageTemplateToken));
        return clone;
    }
    build_upstream_batch_interpreter()
}

fn build_upstream_batch_interpreter() -> Interpreter {
    let upstream = crate::compat::project_root().join("../emacs");
    let options = crate::batch::BatchRunOptions {
        load_path: crate::compat::emaxx_upstream_load_path(&upstream)
            .expect("upstream GNU Emacs load path"),
        ..Default::default()
    };
    let mut interpreter = crate::batch::initialize_batch_interpreter(&options)
        .expect("initialize compiled GNU-compatible batch interpreter");
    configure_embedded_native_compilation(&mut interpreter);
    interpreter
}

pub(crate) fn eval_lisp(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    source: &str,
) -> Result<Value, LispError> {
    interpreter.select_symbol_owner();
    let mut offset = 0;
    let mut result = Value::Nil;
    while let Some(form) =
        crate::lisp::read_next_load_form(interpreter, source, &mut offset, environment)?
    {
        result = interpreter.eval(&form, environment)?;
    }
    Ok(result)
}

pub(crate) fn call_lisp_function(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    name: &str,
    arguments: &[Value],
) -> Result<Value, LispError> {
    interpreter.select_symbol_owner();
    let function = interpreter.lookup_function(name, environment)?;
    interpreter.call_function_value(function, Some(name), arguments, environment)
}

pub(crate) fn run_with_large_stack(test: impl FnOnce() + Send + 'static) {
    let permit = acquire_host_test_permit();
    let continuation = std::thread::Builder::new()
        .stack_size(128 * 1024 * 1024)
        .spawn(move || {
            let _permit = permit.moved_to_this_thread();
            test();
        })
        .expect("spawn large-stack test thread");
    // The test goes on on the large stack: lend it this thread's runtime
    // while waiting, as thread-join gives global_lock up.
    crate::lisp::runtime::release_while(|| continuation.join())
        .expect("join large-stack test thread");
}

/// Rewrite PROGRAM so every non-ASCII character becomes a `\N{U+XXXX}'
/// escape, keeping the text safe to hand the oracle through `--eval'.
///
/// GNU decodes command-line arguments with the locale's coding system, so a
/// program containing literal non-ASCII is corrupted under LANG=C -- often
/// badly enough that the reader rejects it outright with
/// `Invalid read syntax: "?"'.  LANG=C is exactly the environment the
/// compatibility harness runs its children in, so an oracle contract checked
/// through a literal `--eval' argument is checked in an environment where it
/// cannot work.
///
/// Loading the program from a file instead would fix the decoding but change
/// what is being measured: `-l FILE' leaves `last-coding-system-used' as
/// `prefer-utf-8-unix' in BOTH locales where `--eval' leaves it
/// `no-conversion' under LANG=C (and `utf-8-unix' under a UTF-8 locale), which
/// coding-sensitive contracts observe.  Escaping keeps the evaluation context
/// byte-for-byte identical to the original `--eval' call.  Verified against
/// the oracle: the escaped form yields identical output under both LANG=C and
/// a UTF-8 locale, and leaves each locale's own coding state untouched.
///
/// The escape is only valid where the Lisp reader accepts one -- inside a
/// string or after `?'.  That covers every non-ASCII character in these
/// contract programs; a non-ASCII SYMBOL name would need a different scheme.
pub(crate) fn oracle_program_ascii(program: &str) -> String {
    if program.is_ascii() {
        return program.to_string();
    }
    let mut escaped = String::with_capacity(program.len());
    let mut in_string = false;
    let mut in_comment = false;
    let mut previous = '\0';
    let mut before_previous = '\0';
    for character in program.chars() {
        if character.is_ascii() {
            match character {
                '\n' => in_comment = false,
                ';' if !in_string => in_comment = true,
                '"' if !in_comment && previous != '\\' => in_string = !in_string,
                _ => {}
            }
            escaped.push(character);
        } else {
            // Escaping is only MEANING-PRESERVING where the reader takes a
            // `\N{...}' escape.  Two positions would change the program
            // silently rather than fail: a non-ASCII character in a SYMBOL
            // name (`a\u{2018}b' reads as the symbol `aN{U+2018}b'), and one
            // preceded by a backslash inside a string (`"x\\\u{2018}y"' reads
            // as a literal backslash followed by the escape text).  Refuse
            // both loudly -- an oracle handed a subtly different question is
            // exactly the kind of defect this helper exists to prevent.
            let after_question = previous == '?' || (previous == '\\' && before_previous == '?');
            let escapable =
                in_comment || (in_string && previous != '\\') || (!in_string && previous == '?');
            assert!(
                escapable && !(after_question && previous == '\\'),
                "non-ASCII {character:?} (U+{:04X}) sits where a \\N{{U+XXXX}} escape would                  change the program's meaning; spell it explicitly or extend this helper.                  Context: {:?}",
                character as u32,
                program
                    .split(character)
                    .next()
                    .map(|head| head.chars().rev().take(40).collect::<String>())
                    .unwrap_or_default()
            );
            escaped.push_str(&format!("\\N{{U+{:04X}}}", character as u32));
        }
        before_previous = previous;
        previous = character;
    }
    escaped
}

/// A module (emacs-module.h's ABI, built against the configured GNU
/// checkout's header) that both editors load: `r9-user-ptr' N makes a
/// user pointer to N, `r9-user-ptr-get' reads it, `r9-function' N makes
/// a module function of zero or one argument answering its argument or
/// N, with a docstring and an interactive spec (strings only it holds),
/// and `r9-finalized' answers the counts of the user pointers and of the
/// functions whose finalizers ran, and the sum of the finalized pointers'
/// numbers.  Each finalizer frees its data: one run twice double-frees.
pub(crate) struct ModuleFixture {
    directory: std::path::PathBuf,
    library: std::path::PathBuf,
}

const MODULE_FIXTURE_SOURCE: &str = r#"#include <emacs-module.h>
#include <stdlib.h>
int plugin_is_GPL_compatible;
static long counts[3];
static void finalize_pointer (void *data)
{ counts[0]++; counts[2] += *(long *) data; free (data); }
static void finalize_function (void *data) { counts[1]++; free (data); }
static emacs_value user_ptr (emacs_env *env, ptrdiff_t n, emacs_value *args, void *data)
{ long *p = malloc (sizeof *p); *p = env->extract_integer (env, args[0]);
  return env->make_user_ptr (env, finalize_pointer, p); }
static emacs_value user_ptr_get (emacs_env *env, ptrdiff_t n, emacs_value *args, void *data)
{ return env->make_integer (env, *(long *) env->get_user_ptr (env, args[0])); }
static emacs_value identity (emacs_env *env, ptrdiff_t n, emacs_value *args, void *data)
{ return n ? args[0] : env->make_integer (env, *(long *) data); }
static emacs_value function (emacs_env *env, ptrdiff_t n, emacs_value *args, void *data)
{ long *p = malloc (sizeof *p); *p = n ? env->extract_integer (env, args[0]) : 0;
  emacs_value f = env->make_function (env, 0, 1, identity,
                                      "Answer ARG, or the number made with.", p);
  env->set_function_finalizer (env, f, finalize_function);
  emacs_value chars[] = {env->make_integer (env, 'P'), env->make_integer (env, 'p')};
  env->make_interactive (env, f, env->funcall (env, env->intern (env, "string"), 2, chars));
  return f; }
static emacs_value finalized (emacs_env *env, ptrdiff_t n, emacs_value *args, void *data)
{ emacs_value v[3];
  for (int i = 0; i < 3; i++) v[i] = env->make_integer (env, counts[i]);
  return env->funcall (env, env->intern (env, "list"), 3, v); }
static void bind (emacs_env *env, const char *name, emacs_function f, ptrdiff_t min,
                  ptrdiff_t max)
{ emacs_value args[] = {env->intern (env, name),
                        env->make_function (env, min, max, f, NULL, NULL)};
  env->funcall (env, env->intern (env, "defalias"), 2, args); }
int emacs_module_init (struct emacs_runtime *runtime)
{ emacs_env *env = runtime->get_environment (runtime);
  bind (env, "r9-user-ptr", user_ptr, 1, 1);
  bind (env, "r9-user-ptr-get", user_ptr_get, 1, 1);
  bind (env, "r9-function", function, 0, 1);
  bind (env, "r9-finalized", finalized, 0, 0);
  return 0; }
"#;

impl ModuleFixture {
    /// The fixture compiled into a directory of its own.
    pub(crate) fn build() -> Self {
        let directory = std::env::temp_dir().join(format!(
            "emaxx-module-fixture-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("current time")
                .as_nanos()
        ));
        std::fs::create_dir(&directory).expect("module fixture directory");
        let source = directory.join("r9mod.c");
        std::fs::write(&source, MODULE_FIXTURE_SOURCE).expect("module fixture source");
        let library = directory.join("r9mod.so");
        let include = crate::compat::configured_gnu_source_root().join("src");
        let compiler = std::env::var_os("CC").unwrap_or_else(|| "cc".into());
        let status = std::process::Command::new(compiler)
            .env_clear()
            .envs(
                crate::lisp::eval::initial_process_environment()
                    .iter()
                    .cloned(),
            )
            .args(["-shared", "-fPIC", "-I"])
            .arg(&include)
            .arg(&source)
            .arg("-o")
            .arg(&library)
            .status()
            .expect("compile the module fixture");
        assert!(status.success(), "the module fixture compiles");
        Self { directory, library }
    }

    /// `(module-load "LIBRARY")', the form that loads the fixture.
    pub(crate) fn load_form(&self) -> String {
        format!("(module-load {:?})", self.library.to_string_lossy())
    }

    /// The fixture's directory removed, once both editors are done.
    pub(crate) fn remove(self) {
        std::fs::remove_dir_all(&self.directory).expect("remove the module fixture");
    }
}

/// tree-sitter-json's grammar, the one the tests link, built as the
/// shared library both editors load: `libtree-sitter-json.so' in a
/// directory of its own for `treesit-extra-load-path'.  Neither editor has
/// a grammar installed, and GNU's treesit_load_language loads one only
/// from a file, so the fixture compiles the crate's own C source, which
/// Cargo keeps in its registry.
pub(crate) struct TreesitGrammarFixture {
    directory: std::path::PathBuf,
}

/// The tree-sitter-json version Cargo.toml pins for the tests.
const TREESIT_JSON_CRATE: &str = "tree-sitter-json-0.24.8";

impl TreesitGrammarFixture {
    /// The grammar compiled into a directory of its own.
    pub(crate) fn build() -> Self {
        let source = treesit_json_source();
        let directory = std::env::temp_dir().join(format!(
            "emaxx-treesit-fixture-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("current time")
                .as_nanos()
        ));
        std::fs::create_dir(&directory).expect("grammar fixture directory");
        let compiler = std::env::var_os("CC").unwrap_or_else(|| "cc".into());
        let status = std::process::Command::new(compiler)
            .env_clear()
            .envs(
                crate::lisp::eval::initial_process_environment()
                    .iter()
                    .cloned(),
            )
            .args(["-shared", "-fPIC", "-O2", "-I"])
            .arg(&source)
            .arg(source.join("parser.c"))
            .arg("-o")
            .arg(directory.join("libtree-sitter-json.so"))
            .status()
            .expect("compile the grammar fixture");
        assert!(status.success(), "the grammar fixture compiles");
        Self { directory }
    }

    /// The form that puts the grammar's directory on
    /// `treesit-extra-load-path'.
    pub(crate) fn load_path_form(&self) -> String {
        format!(
            "(setq treesit-extra-load-path (list {:?}))",
            self.directory.to_string_lossy()
        )
    }

    /// The fixture's directory removed, once both editors are done.
    pub(crate) fn remove(self) {
        std::fs::remove_dir_all(&self.directory).expect("remove the grammar fixture");
    }
}

/// The directory of tree-sitter-json's parser.c in Cargo's registry
/// (`$CARGO_HOME', by default ~/.cargo).
fn treesit_json_source() -> std::path::PathBuf {
    let cargo_home = std::env::var_os("CARGO_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::PathBuf::from(std::env::var_os("HOME").expect("HOME is set")).join(".cargo")
        });
    let registry = cargo_home.join("registry").join("src");
    std::fs::read_dir(&registry)
        .unwrap_or_else(|error| panic!("read {}: {error}", registry.display()))
        .filter_map(Result::ok)
        .map(|index| index.path().join(TREESIT_JSON_CRATE).join("src"))
        .find(|source| source.join("parser.c").is_file())
        .unwrap_or_else(|| panic!("{TREESIT_JSON_CRATE}'s source in {}", registry.display()))
}

/// A weak-key `eq' table, the value of the global NAME, holding each of
/// ENTRIES' keys with its tag: the tags a collection leaves in it name the
/// keys that collection kept (`weak_tags_after_collection'), as alloc.c's
/// sweep_weak_hash_tables removes the entry of every key it did not mark.
/// The caller makes the keys in a frame of its own and clears the stack
/// under it (`clobber_stack') before the collection, or the conservative
/// scan keeps them as a C local's objects.
pub(crate) fn weak_witness_table(
    interpreter: &mut Interpreter,
    name: &str,
    entries: &[(Value, Value)],
) -> crate::lisp::types::HashTableRef {
    let mut environment = Env::new();
    let table = crate::lisp::primitives::call(
        interpreter,
        "make-hash-table",
        &[
            Value::symbol(":test"),
            Value::symbol("eq"),
            Value::symbol(":weakness"),
            Value::symbol("key"),
        ],
        &mut environment,
    )
    .expect("a weak-key table");
    let crate::lisp::types::Kind::HashTable(id) = table.kind() else {
        panic!("a hash table")
    };
    interpreter.set_global_binding(name, table);
    for &(key, tag) in entries {
        crate::lisp::primitives::call(interpreter, "puthash", &[key, tag, table], &mut environment)
            .expect("a weak entry");
    }
    id
}

/// A collection, and the tags TABLE (`weak_witness_table') holds after it,
/// in the order they were put.
pub(crate) fn weak_tags_after_collection(
    interpreter: &mut Interpreter,
    environment: &Env,
    table: crate::lisp::types::HashTableRef,
) -> Vec<Value> {
    crate::lisp::native_comp::begin_garbage_collection(interpreter, environment);
    table.entries().map(|(_, _, tag)| tag).collect()
}

/// The function symbols of the running test binary, from its own ELF
/// symbol table, to tell whether two code addresses are one function.
/// rustc makes a copy of a small leaf function in each codegen unit that
/// takes its address (the gate profile has sixteen), so one function can
/// have two addresses; each copy keeps the function's symbol name, which
/// no other function has (LLVM's `.llvm.N' suffix on a promoted local
/// aside), and LLVM may give one address to two identical functions, as
/// aliases.  Where symbols are not read (any other system) an address is
/// its function, as `std::ptr::fn_addr_eq' takes it.
pub(crate) struct FunctionSymbols {
    /// Each function symbol's runtime start: its names (aliases share a
    /// start) with its size.
    #[cfg(target_os = "linux")]
    starts: std::collections::HashMap<usize, Vec<(String, usize)>>,
}

impl FunctionSymbols {
    /// The function symbols of /proc/self/exe, placed where the program
    /// was loaded (its PT_PHDR against the auxiliary vector's AT_PHDR).
    pub(crate) fn of_this_binary() -> Self {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::FileExt;
            let file = std::fs::File::open("/proc/self/exe").expect("open the test binary");
            let read = |offset: usize, length: usize| {
                let mut bytes = vec![0; length];
                file.read_exact_at(&mut bytes, offset as u64)
                    .expect("read the test binary");
                bytes
            };
            let word = |bytes: &[u8], at: usize, width: usize| {
                bytes[at..at + width]
                    .iter()
                    .rev()
                    .fold(0_usize, |value, byte| (value << 8) | usize::from(*byte))
            };
            let header = read(0, 64);
            assert_eq!(
                &header[..6],
                b"\x7fELF\x02\x01",
                "a little-endian ELF64 binary"
            );
            let (phoff, shoff) = (word(&header, 0x20, 8), word(&header, 0x28, 8));
            let (phentsize, phnum) = (word(&header, 0x36, 2), word(&header, 0x38, 2));
            let (shentsize, shnum) = (word(&header, 0x3a, 2), word(&header, 0x3c, 2));
            let programs = read(phoff, phentsize * phnum);
            let phdr = (0..phnum)
                .map(|program| program * phentsize)
                .find(|&at| word(&programs, at, 4) == 6)
                .map(|at| word(&programs, at + 16, 8))
                .expect("a PT_PHDR program header");
            // SAFETY: getauxval reads the process's auxiliary vector.
            let loaded =
                usize::try_from(unsafe { libc::getauxval(libc::AT_PHDR) }).expect("an address");
            let bias = loaded.wrapping_sub(phdr);
            let sections = read(shoff, shentsize * shnum);
            let symtab = (0..shnum)
                .map(|section| section * shentsize)
                .find(|&at| word(&sections, at + 4, 4) == 2)
                .expect("a symbol table (SHT_SYMTAB)");
            let strings_at = word(&sections, symtab + 40, 4) * shentsize;
            let symbols = read(
                word(&sections, symtab + 24, 8),
                word(&sections, symtab + 32, 8),
            );
            let strings = read(
                word(&sections, strings_at + 24, 8),
                word(&sections, strings_at + 32, 8),
            );
            let entry_size = word(&sections, symtab + 56, 8);
            let mut starts = std::collections::HashMap::<usize, Vec<(String, usize)>>::new();
            for at in (0..symbols.len()).step_by(entry_size) {
                let size = word(&symbols, at + 16, 8);
                // STT_FUNC, with a size.
                if symbols[at + 4] & 0xf != 2 || size == 0 {
                    continue;
                }
                let name_at = word(&symbols, at, 4);
                let length = strings[name_at..]
                    .iter()
                    .position(|byte| *byte == 0)
                    .expect("a terminated name");
                let name = String::from_utf8_lossy(&strings[name_at..name_at + length]);
                // LLVM's suffix on a local it promoted is not the
                // function's name.
                let name = match name.rsplit_once(".llvm.") {
                    Some((name, suffix)) if suffix.bytes().all(|byte| byte.is_ascii_digit()) => {
                        name.to_owned()
                    }
                    _ => name.into_owned(),
                };
                starts
                    .entry(word(&symbols, at + 8, 8).wrapping_add(bias))
                    .or_default()
                    .push((name, size));
            }
            Self { starts }
        }
        #[cfg(not(target_os = "linux"))]
        Self {}
    }

    /// Whether FIRST and SECOND, two functions' addresses, are one
    /// function: one address, or the starts of two copies of it, with a
    /// symbol name and size in common and the same machine code over that
    /// whole size.  Two different functions are never one: no other
    /// function has a function's name.
    pub(crate) fn one_function(&self, first: usize, second: usize) -> bool {
        if first == second {
            return true;
        }
        #[cfg(target_os = "linux")]
        {
            let (Some(left), Some(right)) = (self.starts.get(&first), self.starts.get(&second))
            else {
                return false;
            };
            left.iter().any(|(name, size)| {
                right.contains(&(name.clone(), *size))
                    // SAFETY: each address starts a function symbol of SIZE
                    // bytes of the loaded program's code.
                    && unsafe {
                        std::slice::from_raw_parts(first as *const u8, *size)
                            == std::slice::from_raw_parts(second as *const u8, *size)
                    }
            })
        }
        #[cfg(not(target_os = "linux"))]
        false
    }
}

#[cfg(test)]
mod tests {
    use super::{
        HostTestGate, HostTestPermitKind, acquire_batch_source_bootstrap_permit,
        holds_process_test_permit, mark_process_test,
    };
    use crate::lisp::eval::Interpreter;
    use crate::lisp::types::{Env, Value};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn host_test_gate_keeps_shared_capacity_and_exclusive_isolation() {
        static GATE: HostTestGate = HostTestGate::new();

        let first = GATE.acquire_shared();
        let second = GATE.acquire_shared();
        let (started_tx, started_rx) = mpsc::channel();
        let (entered_tx, entered_rx) = mpsc::channel();
        let third = thread::spawn(move || {
            started_tx.send(()).expect("announce shared waiter");
            let _permit = GATE.acquire_shared();
            entered_tx.send(()).expect("announce shared permit");
        });
        started_rx.recv().expect("shared waiter should start");
        assert!(entered_rx.recv_timeout(Duration::from_millis(25)).is_err());
        drop(first);
        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("third shared test should enter at capacity");
        third.join().expect("shared waiter should finish");

        let (exclusive_started_tx, exclusive_started_rx) = mpsc::channel();
        let (exclusive_entered_tx, exclusive_entered_rx) = mpsc::channel();
        let exclusive = thread::spawn(move || {
            exclusive_started_tx
                .send(())
                .expect("announce exclusive waiter");
            let _permit = GATE.acquire_exclusive();
            exclusive_entered_tx
                .send(())
                .expect("announce exclusive permit");
        });
        exclusive_started_rx
            .recv()
            .expect("exclusive waiter should start");
        assert!(
            exclusive_entered_rx
                .recv_timeout(Duration::from_millis(25))
                .is_err()
        );
        drop(second);
        exclusive_entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("exclusive test should enter alone");
        exclusive.join().expect("exclusive waiter should finish");
    }

    #[test]
    fn batch_source_bootstrap_gate_serializes_only_the_setup_region() {
        let first = acquire_batch_source_bootstrap_permit();
        let (started_tx, started_rx) = mpsc::channel();
        let (entered_tx, entered_rx) = mpsc::channel();
        let waiter = thread::spawn(move || {
            started_tx.send(()).expect("announce bootstrap waiter");
            let _permit = acquire_batch_source_bootstrap_permit();
            entered_tx.send(()).expect("announce bootstrap permit");
        });
        started_rx.recv().expect("bootstrap waiter should start");
        assert!(entered_rx.recv_timeout(Duration::from_millis(25)).is_err());
        drop(first);
        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("bootstrap waiter should enter after setup releases");
        waiter.join().expect("bootstrap waiter should finish");
    }

    #[test]
    fn process_test_permit_lives_until_the_marked_thread_exits() {
        let (first_entered_tx, first_entered_rx) = mpsc::channel();
        let (release_first_tx, release_first_rx) = mpsc::channel();
        let first = thread::spawn(move || {
            mark_process_test();
            first_entered_tx.send(()).expect("announce first permit");
            release_first_rx.recv().expect("release first permit");
        });
        first_entered_rx
            .recv()
            .expect("first process test should enter");

        let (second_entered_tx, second_entered_rx) = mpsc::channel();
        let second = thread::spawn(move || {
            mark_process_test();
            second_entered_tx.send(()).expect("announce second permit");
        });
        assert!(
            second_entered_rx
                .recv_timeout(Duration::from_millis(25))
                .is_err()
        );

        release_first_tx
            .send(())
            .expect("release first process test");
        first.join().expect("first process test should finish");
        second_entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("second process test should enter after thread teardown");
        second.join().expect("second process test should finish");
    }

    #[test]
    fn host_permits_asked_for_under_the_runtime_follow_the_lock_order() {
        // Host permits come before the runtime.  A thread holding the
        // runtime already keeps every other Lisp test out, so its shared
        // permit books no slot (a slot it waited for could belong to a
        // test waiting for this thread's runtime), and an exclusive one,
        // which waits for every shared holder, is refused.
        thread::spawn(|| {
            crate::lisp::runtime::ensure_held();
            let permit = super::acquire_host_test_permit();
            assert!(matches!(permit.kind, HostTestPermitKind::Inherited));
        })
        .join()
        .expect("a shared permit under the runtime is inherited");
        let refused = thread::spawn(|| {
            crate::lisp::runtime::ensure_held();
            drop(super::acquire_exclusive_host_test_permit());
        })
        .join()
        .expect_err("an exclusive permit under the runtime is refused");
        let message = refused
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| refused.downcast_ref::<String>().map(String::as_str))
            .unwrap_or_default();
        assert!(
            message.contains("take the exclusive permit before the first Lisp use"),
            "{message}"
        );
    }

    #[test]
    fn a_large_stack_continuation_is_lent_its_callers_runtime() {
        // A caller that built an editor holds the runtime until it exits.
        // The large-stack thread it continues the test on builds one too,
        // which it could not if the caller kept the runtime while it waits.
        thread::spawn(|| {
            drop(Interpreter::new());
            assert!(crate::lisp::runtime::held());
            super::run_with_large_stack(|| {
                let mut interp = Interpreter::new();
                let value = super::eval_lisp(&mut interp, &mut Env::new(), "(+ 1 2)")
                    .expect("evaluate on the large stack");
                assert_eq!(value, Value::Integer(3));
            });
            assert!(
                crate::lisp::runtime::held(),
                "the caller holds the runtime again"
            );
        })
        .join()
        .expect("the test and its continuation complete");
    }

    #[test]
    fn a_template_clone_lives_inside_one_tenure() {
        // A batch editor (a clone of the image template under
        // EMAXX_IMAGE_TEMPLATE) is made under the runtime, which its
        // thread then holds until it exits: a second thread's request
        // waits for that, and so never clones the template while the first
        // clone's shared graph is in use or being dropped.
        use crate::lisp::eval::IMAGE_TEMPLATE_ACTIVE;
        use std::sync::atomic::Ordering;
        let (built_tx, built_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = mpsc::channel::<()>();
        let first = thread::spawn(move || {
            let mut interp = super::initialized_upstream_batch_interpreter();
            // 1 for a template clone, 0 for an editor built afresh.
            let live = IMAGE_TEMPLATE_ACTIVE.load(Ordering::SeqCst);
            built_tx.send(live).expect("announce the first editor");
            finish_rx.recv().expect("wait to finish");
            let value = super::eval_lisp(
                &mut interp,
                &mut Env::new(),
                "(progn (garbage-collect) (length (make-list 3 'first)))",
            )
            .expect("evaluate in the first editor");
            assert_eq!(value, Value::Integer(3));
        });
        let live = built_rx.recv().expect("the first editor is made");
        assert!(live <= 1, "{live}");
        let (second_tx, second_rx) = mpsc::channel();
        let second = thread::spawn(move || {
            let mut interp = super::initialized_upstream_batch_interpreter();
            second_tx
                .send(IMAGE_TEMPLATE_ACTIVE.load(Ordering::SeqCst))
                .expect("announce the second editor");
            let value = super::eval_lisp(
                &mut interp,
                &mut Env::new(),
                "(progn (garbage-collect) (length (make-list 4 'second)))",
            )
            .expect("evaluate in the second editor");
            assert_eq!(value, Value::Integer(4));
        });
        assert!(
            second_rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "the second editor waits while the first one's thread lives"
        );
        finish_tx.send(()).expect("let the first editor finish");
        first.join().expect("the first editor's thread");
        assert_eq!(
            second_rx
                .recv_timeout(Duration::from_secs(600))
                .expect("the second editor is made once the first thread has exited"),
            live,
            "the first clone was dropped before the second was made"
        );
        second.join().expect("the second editor's thread");
        assert_eq!(IMAGE_TEMPLATE_ACTIVE.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_boot_waits_while_a_booted_editor_lends_the_runtime() {
        // One dump a process (comp.c loads a dumped unit once): an editor
        // booted from the image keeps its boot's permit while its thread
        // lends the runtime (a join, a permit wait), so another test's
        // boot waits for that thread to exit rather than load the dumped
        // units a second time.
        let (booted_tx, booted_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = mpsc::channel::<()>();
        let first = thread::spawn(move || {
            let mut interp = super::initialized_upstream_batch_interpreter();
            booted_tx.send(()).expect("announce the first editor");
            crate::lisp::runtime::release_while(|| finish_rx.recv()).expect("wait to finish");
            super::eval_lisp(
                &mut interp,
                &mut Env::new(),
                "(length (make-list 3 'first))",
            )
            .expect("evaluate in the first editor")
                == Value::Integer(3)
        });
        booted_rx.recv().expect("the first editor is booted");
        let (second_tx, second_rx) = mpsc::channel();
        let second = thread::spawn(move || {
            let mut interp = super::initialized_upstream_batch_interpreter();
            second_tx.send(()).expect("announce the second editor");
            super::eval_lisp(
                &mut interp,
                &mut Env::new(),
                "(length (make-list 4 'second))",
            )
            .expect("evaluate in the second editor")
                == Value::Integer(4)
        });
        assert!(
            second_rx.recv_timeout(Duration::from_millis(500)).is_err(),
            "the second boot waits while the first editor's thread lends the runtime"
        );
        finish_tx.send(()).expect("let the first editor finish");
        assert!(first.join().expect("the first editor's thread"));
        second_rx
            .recv_timeout(Duration::from_secs(600))
            .expect("the second editor boots once the first thread has exited");
        assert!(second.join().expect("the second editor's thread"));
    }

    #[test]
    fn a_large_stack_continuation_holds_its_tests_process_permit() {
        // The test goes on on the large stack while its thread waits: the
        // permit the thread holds is the continuation's, so a boot or a
        // process call there does not wait for the thread waiting for it,
        // and a host permit asked for there books no slot.
        let inherited = thread::spawn(|| {
            mark_process_test();
            let host = super::acquire_host_test_permit();
            let host_inherited = matches!(host.kind, HostTestPermitKind::Inherited);
            drop(host);
            let (held_tx, held_rx) = mpsc::channel();
            super::run_with_large_stack(move || {
                let held = holds_process_test_permit();
                if held {
                    mark_process_test();
                }
                held_tx
                    .send(held)
                    .expect("report the continuation's permit");
            });
            (
                host_inherited,
                held_rx.recv().expect("the continuation's permit"),
            )
        })
        .join()
        .expect("the test's thread");
        assert_eq!(inherited, (true, true));
    }

    #[test]
    fn the_process_test_permit_comes_before_the_runtime() {
        // A thread that holds the permit and no runtime joins a thread that
        // needs the runtime, while a thread that holds the runtime asks for
        // the permit: it lends the runtime while it waits, so both finish.
        let (marked_tx, marked_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let permit_holder = thread::spawn(move || {
            mark_process_test();
            marked_tx.send(()).expect("announce the permit");
            go_rx.recv().expect("wait for the runtime's holder");
            thread::spawn(|| {
                let mut interp = Interpreter::new();
                super::eval_lisp(&mut interp, &mut Env::new(), "(+ 1 2)").expect("evaluate")
                    == Value::Integer(3)
            })
            .join()
            .expect("the editor's thread")
        });
        marked_rx.recv().expect("the permit is taken");
        let (holding_tx, holding_rx) = mpsc::channel();
        let runtime_holder = thread::spawn(move || {
            crate::lisp::runtime::ensure_held();
            holding_tx.send(()).expect("announce the runtime");
            mark_process_test();
            crate::lisp::runtime::held() && holds_process_test_permit()
        });
        holding_rx.recv().expect("the runtime is taken");
        go_tx.send(()).expect("let the permit holder go on");
        assert!(permit_holder.join().expect("the permit holder"));
        assert!(runtime_holder.join().expect("the runtime holder"));
    }
}
