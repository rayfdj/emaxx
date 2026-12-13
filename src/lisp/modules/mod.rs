//! GNU's public module API over Rust-owned Lisp values.
//!
//! Each foreign call has an activation and scoped value handles. Global
//! references retain their values independently; functions and user pointers
//! are pseudovectors laid out as GNU's (struct Lisp_Module_Function and
//! struct Lisp_User_Ptr), traced and swept as alloc.c's are. No Rust
//! representation is exposed through emacs_value.
mod abi;
mod callbacks;
#[cfg(test)]
mod tests;

use super::eval::Interpreter;
use super::primitives;
use super::types::{Env, LispError, LispErrorKind, Value};
use abi::*;
use callbacks::*;
use libloading::Library;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::rc::Rc;

/// emacs-module.c's `struct Lisp_Module_Function', PVEC_MODULE_FUNCTION:
/// its three Lisp words, which mark_vectorlike traces, then the arity,
/// the module's function, its data and its finalizer, which the sweep's
/// cleanup_vector calls (module_finalize_function).  72 bytes with the
/// header.
#[repr(C)]
pub struct LispModuleFunction {
    pub(crate) documentation: Cell<Value>,
    pub(crate) interactive_form: Cell<Value>,
    pub(crate) command_modes: Cell<Value>,
    pub(crate) min_arity: isize,
    pub(crate) max_arity: isize,
    subr: Function,
    data: *mut c_void,
    finalizer: Cell<Finalizer>,
}

/// lisp.h's `struct Lisp_User_Ptr', PVEC_USER_PTR: the finalizer the
/// sweep's cleanup_vector calls with the pointer, and the pointer.  No
/// Lisp word (ALLOCATE_PLAIN_PSEUDOVECTOR).  24 bytes with the header.
#[repr(C)]
pub struct LispUserPtr {
    finalizer: Cell<Finalizer>,
    p: Cell<*mut c_void>,
}

/// The vector header's size, which GNU's offsets count.
const HEADER: usize = std::mem::size_of::<crate::lisp::alloc::VectorHeader>();

// The layouts gdb's `ptype /o' gives in the configured GNU build,
// counted from the vector header.
const _: () = {
    use std::mem::{offset_of, size_of};
    assert!(offset_of!(LispModuleFunction, documentation) + HEADER == 8);
    assert!(offset_of!(LispModuleFunction, interactive_form) + HEADER == 16);
    assert!(offset_of!(LispModuleFunction, command_modes) + HEADER == 24);
    assert!(offset_of!(LispModuleFunction, min_arity) + HEADER == 32);
    assert!(offset_of!(LispModuleFunction, max_arity) + HEADER == 40);
    assert!(offset_of!(LispModuleFunction, subr) + HEADER == 48);
    assert!(offset_of!(LispModuleFunction, data) + HEADER == 56);
    assert!(offset_of!(LispModuleFunction, finalizer) + HEADER == 64);
    assert!(HEADER + size_of::<LispModuleFunction>() == 72);
    assert!(offset_of!(LispUserPtr, finalizer) + HEADER == 8);
    assert!(offset_of!(LispUserPtr, p) + HEADER == 16);
    assert!(HEADER + size_of::<LispUserPtr>() == 24);
};

impl crate::lisp::alloc::vectors::Vectorlike for LispModuleFunction {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::ModuleFunction;
    /// PSEUDOVECSIZE (struct Lisp_Module_Function, command_modes).
    const LISP_SLOTS: usize = 3;
}

impl crate::lisp::alloc::vectors::Vectorlike for LispUserPtr {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::UserPtr;
}

macro_rules! module_object_handle {
    ($handle:ident, $object:ty, $variant:ident) => {
        impl $handle {
            /// The object HEADER heads.
            ///
            /// # Safety
            /// HEADER is an allocated pseudovector of the handle's kind.
            #[inline]
            pub(crate) unsafe fn from_raw(header: *mut crate::lisp::alloc::VectorHeader) -> Self {
                // SAFETY: the caller's contract.
                Self(unsafe { crate::lisp::alloc::VectorlikeRef::from_raw(header) })
            }

            /// allocate_pseudovector of OBJECT, with allocate_vectorlike's
            /// tally_consing of its bytes.
            fn allocate(object: $object) -> Self {
                crate::lisp::native_comp::note_lisp_allocation(
                    HEADER + std::mem::size_of::<$object>(),
                );
                Self(crate::lisp::alloc::VectorlikeRef::allocate(object))
            }

            /// The object as a Lisp value.
            #[inline]
            pub(crate) fn value(self) -> Value {
                Value::$variant(self)
            }

            /// The object's address.
            #[inline]
            pub(crate) fn identity(self) -> usize {
                self.0.identity()
            }

            /// The object's mark, which the collector's checks read.
            #[inline]
            pub(crate) fn mark_bit(&self) -> crate::lisp::alloc::vectors::VectorMark<'_> {
                self.0.mark_bit()
            }
        }

        impl std::ops::Deref for $handle {
            type Target = $object;

            #[inline]
            fn deref(&self) -> &$object {
                &self.0
            }
        }

        impl PartialEq for $handle {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                self.0.ptr_eq(&other.0)
            }
        }

        impl Eq for $handle {}

        impl std::fmt::Debug for $handle {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}<0x{:x}>", stringify!($variant), self.identity())
            }
        }
    };
}

/// A module function, XMODULE_FUNCTION of one: eq by address.
#[derive(Clone, Copy)]
pub struct ModuleFunctionRef(crate::lisp::alloc::VectorlikeRef<LispModuleFunction>);

/// A user pointer, XUSER_PTR of one: eq by address.
#[derive(Clone, Copy)]
pub struct UserPtrRef(crate::lisp::alloc::VectorlikeRef<LispUserPtr>);

module_object_handle!(ModuleFunctionRef, LispModuleFunction, ModuleFunction);
module_object_handle!(UserPtrRef, LispUserPtr, UserPtr);

impl ModuleFunctionRef {
    /// The arity as func-arity answers it: (MIN . MAX), MAX `many' for
    /// emacs_variadic_function.
    pub(crate) fn arity_value(self) -> Value {
        Value::cons(
            Value::Integer(self.min_arity as i64),
            if self.max_arity == -2 {
                Value::symbol("many")
            } else {
                Value::Integer(self.max_arity as i64)
            },
        )
    }
}

/// alloc.c's cleanup_vector of a PVEC_USER_PTR nothing reaches: its
/// finalizer, if any, called with its pointer, once.
///
/// # Safety
/// HEADER is a user pointer the sweep is freeing.
pub(crate) unsafe fn cleanup_user_ptr(header: *mut crate::lisp::alloc::VectorHeader) {
    // SAFETY: the caller's contract.
    let pointer = unsafe { UserPtrRef::from_raw(header) };
    // SAFETY: the module's finalizer, given for this pointer.
    unsafe { finalize(pointer.finalizer.get(), pointer.p.get()) }
}

/// alloc.c's cleanup_vector of a PVEC_MODULE_FUNCTION nothing reaches:
/// module_finalize_function, its finalizer, if any, called with its
/// data, once.
///
/// # Safety
/// HEADER is a module function the sweep is freeing.
pub(crate) unsafe fn cleanup_module_function(header: *mut crate::lisp::alloc::VectorHeader) {
    // SAFETY: the caller's contract.
    let function = unsafe { ModuleFunctionRef::from_raw(header) };
    // SAFETY: the module's finalizer, given for this function's data.
    unsafe { finalize(function.finalizer.get(), function.data) }
}

/// FINALIZER, if any, called with DATA during the sweep.  GNU forbids a
/// module to call Emacs from a finalizer during a collection; the API
/// aborts if one does (MODULE_GC: module_assert_thread's check, made
/// always, as the sweep runs in no environment).
///
/// # Safety
/// FINALIZER is the module's for DATA; its library stays mapped (`load'
/// never closes one).
unsafe fn finalize(finalizer: Finalizer, data: *mut c_void) {
    if let Some(finalizer) = finalizer {
        let previous = MODULE_GC.replace(true);
        // SAFETY: the module gave FINALIZER for DATA; its library is
        // mapped for good.
        unsafe { finalizer(data) };
        MODULE_GC.set(previous);
    }
}

/// A module function and a user pointer made as module_make_function and
/// make_user_ptr make them, with no data and no finalizer, for the tests
/// that need an object of each kind and no module library.  The
/// function answers no value: calling it aborts.
#[cfg(test)]
pub(crate) fn sample_objects() -> [Value; 2] {
    unsafe extern "C" fn answer_nothing(
        _env: *mut ModuleEnv,
        _nargs: isize,
        _args: *mut Handle,
        _data: *mut c_void,
    ) -> Handle {
        std::ptr::null_mut()
    }
    let function = ModuleFunctionRef::allocate(LispModuleFunction {
        documentation: Cell::new(Value::Nil),
        interactive_form: Cell::new(Value::Nil),
        command_modes: Cell::new(Value::Nil),
        min_arity: 0,
        max_arity: 0,
        subr: answer_nothing,
        data: std::ptr::null_mut(),
        finalizer: Cell::new(None),
    });
    let pointer = UserPtrRef::allocate(LispUserPtr {
        finalizer: Cell::new(None),
        p: Cell::new(std::ptr::null_mut()),
    });
    [function.value(), pointer.value()]
}

#[derive(Default)]
pub(crate) struct ModuleState {
    pub assertions: bool,
    // Boxes keep the opaque addresses stable when these maps grow.
    values: HashMap<usize, Box<Value>>,
    globals: HashMap<usize, usize>,
    // These allocations retain their addresses, not just their contents:
    // assertion mode must distinguish expired handles from later objects.
    #[allow(clippy::vec_box)]
    retired_values: Vec<Box<Value>>,
    #[allow(clippy::vec_box)]
    retired_envs: Vec<Box<ModuleEnv>>,
    #[allow(clippy::vec_box)]
    retired_runtimes: Vec<Box<Runtime>>,
    libraries: Vec<Rc<Library>>,
}

impl std::fmt::Debug for ModuleState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModuleState")
            .field("libraries", &self.libraries.len())
            .finish_non_exhaustive()
    }
}

impl Clone for ModuleState {
    fn clone(&self) -> Self {
        // Interpreter templates precede module loading. A live foreign
        // activation or global handle cannot be copied into another runtime.
        assert!(
            self.libraries.is_empty(),
            "cannot clone a live module runtime"
        );
        Self {
            assertions: self.assertions,
            ..Self::default()
        }
    }
}

impl ModuleState {
    pub fn roots(&self) -> impl Iterator<Item = &Value> {
        self.values.values().map(Box::as_ref)
    }

    pub fn global_root(&self) -> Option<&Value> {
        self.globals
            .keys()
            .next()
            .map(|key| self.values[key].as_ref())
    }

    fn allocate(&mut self, value: Value) -> Handle {
        let mut value = Box::new(value);
        let handle = (&mut *value as *mut Value).cast();
        self.values.insert(handle as usize, value);
        handle
    }

    fn release(&mut self, handle: usize) {
        if let Some(mut value) = self.values.remove(&handle)
            && self.assertions
        {
            // Assertion mode never reuses a handle address, as required
            // to distinguish a stale local from a new live value.
            *value = Value::Nil;
            self.retired_values.push(value);
        }
    }
}

thread_local! {
    // Register before entering foreign code, remove on return. Looking up
    // before dereferencing also rejects callbacks from a foreign OS thread.
    static ACTIVE_ENVS: RefCell<HashMap<usize, *const Activation>> = RefCell::new(HashMap::new());
    static ACTIVE_RUNTIMES: RefCell<HashMap<usize, *mut ModuleEnv>> = RefCell::new(HashMap::new());
    static MODULE_GC: Cell<bool> = const { Cell::new(false) };
}

struct Activation {
    interpreter: *mut Interpreter,
    environment: *mut Env,
    public: Box<ModuleEnv>,
    locals: RefCell<Vec<usize>>,
    pending: RefCell<Option<LispError>>,
    exit_values: Cell<(Handle, Handle)>,
}

impl Activation {
    fn new(interpreter: &mut Interpreter, environment: &mut Env) -> Rc<Self> {
        let activation = Rc::new(Self {
            interpreter,
            environment,
            public: Box::new(ModuleEnv::new()),
            locals: RefCell::new(Vec::new()),
            pending: RefCell::new(None),
            exit_values: Cell::new((std::ptr::null_mut(), std::ptr::null_mut())),
        });
        ACTIVE_ENVS.with_borrow_mut(|envs| {
            envs.insert(activation.public_ptr() as usize, Rc::as_ptr(&activation));
        });
        activation
    }

    fn public_ptr(&self) -> *mut ModuleEnv {
        // Public API tables are read-only to the module, despite the C API
        // accepting a non-const pointer. All mutable state is Rust-owned.
        (&*self.public as *const ModuleEnv).cast_mut()
    }
}

/// Each API invocation has its own context. A module may call Lisp which
/// reenters the module using the same environment: only the activation is
/// shared, and none of its RefCell borrows cross a Lisp or foreign call.
struct Context<'a>(&'a Activation);

impl std::ops::Deref for Context<'_> {
    type Target = Activation;

    fn deref(&self) -> &Activation {
        self.0
    }
}

impl Context<'_> {
    fn interpreter(&self) -> &Interpreter {
        // SAFETY: the activation cannot outlive its caller's interpreter.
        unsafe { &*self.interpreter }
    }

    fn interpreter_mut(&mut self) -> &mut Interpreter {
        // SAFETY: callbacks run synchronously on the interpreter thread.
        // No state-map borrow is kept while calling Lisp or foreign code.
        unsafe { &mut *self.interpreter }
    }

    fn value(&self, handle: Handle) -> Value {
        self.interpreter()
            .modules
            .values
            .get(&(handle as usize))
            .map(|value| **value)
            .unwrap_or_else(|| {
                let count = self.interpreter().modules.values.len();
                let environments = ACTIVE_ENVS.with_borrow(HashMap::len);
                abort(&format!(
                    "Emacs value not found in {count} values of {environments} environments"
                ))
            })
    }

    fn make(&mut self, value: Value) -> Handle {
        let handle = self.interpreter_mut().modules.allocate(value);
        self.locals.borrow_mut().push(handle as usize);
        handle
    }

    fn primitive(&mut self, name: &str, args: &[Value]) -> Result<Value, LispError> {
        // SAFETY: both pointers are the current activation's exclusive call
        // context. They are only borrowed during this synchronous operation.
        unsafe { primitives::call(&mut *self.interpreter, name, args, &mut *self.environment) }
    }

    fn set_pending(&mut self, error: LispError) {
        if self.pending.borrow().is_some() {
            return;
        }
        let (symbol, data) = match error.kind() {
            LispErrorKind::Throw(tag, value) => (*tag, *value),
            _ => {
                let condition = super::eval::error_condition_value(&error);
                (
                    condition.car().unwrap_or(Value::Nil),
                    condition.cdr().unwrap_or(Value::Nil),
                )
            }
        };
        let exit_values = (self.make(symbol), self.make(data));
        self.exit_values.set(exit_values);
        *self.pending.borrow_mut() = Some(error);
    }

    fn exit_kind(&self) -> c_int {
        match self.pending.borrow().as_ref().map(LispError::kind) {
            None => 0,
            Some(LispErrorKind::Throw(_, _)) => 2,
            Some(_) => 1,
        }
    }

    fn finish(&mut self, result: Handle) -> Result<Value, LispError> {
        // GNU checks quits before the module's saved signal/throw.
        unsafe {
            (&mut *self.interpreter).maybe_quit(&mut *self.environment)?;
        }
        self.propagate_exit()?;
        Ok(self.value(result))
    }

    fn propagate_exit(&mut self) -> Result<(), LispError> {
        let Some(error) = self.pending.borrow_mut().take() else {
            return Ok(());
        };
        match error.kind() {
            LispErrorKind::Throw(tag, value) => {
                let (tag, value) = (*tag, *value);
                // GNU rethrows through Fthrow after leaving the foreign
                // callback's catch-all boundary, including no-catch checking.
                unsafe {
                    (&mut *self.interpreter).throw_value(tag, value, &mut *self.environment)?;
                }
                Ok(())
            }
            // A signal passes on as it came, its search done.
            _ => Err(error),
        }
    }
}

impl Drop for Activation {
    fn drop(&mut self) {
        let public = self.public_ptr() as usize;
        ACTIVE_ENVS.with_borrow_mut(|envs| {
            envs.remove(&public);
        });
        let locals = self.locals.take();
        // SAFETY: all foreign calls have returned before this activation
        // is dropped; the caller's interpreter is still live.
        let modules = &mut unsafe { &mut *self.interpreter }.modules;
        for handle in locals {
            modules.release(handle);
        }
        if modules.assertions {
            let mut public = std::mem::replace(&mut self.public, Box::new(ModuleEnv::new()));
            public.private_members = std::ptr::null_mut();
            modules.retired_envs.push(public);
        }
    }
}

/// emacs-module.c:module_abort, then emacs_abort's core dump.
fn abort(message: &str) -> ! {
    crate::errprintln!("Emacs module assertion: {message}");
    crate::lisp::eval::continuations::leave_unused_stack_out_of_core();
    std::process::abort()
}

fn activation(env: *mut ModuleEnv) -> *const Activation {
    if MODULE_GC.get() {
        abort("Module function called during garbage collection");
    }
    ACTIVE_ENVS
        .with_borrow(|envs| envs.get(&(env as usize)).copied())
        .unwrap_or_else(|| {
            abort("Module function called outside a live environment on the current Lisp thread")
        })
}

fn api<T: Copy>(
    env: *mut ModuleEnv,
    default: T,
    body: impl FnOnce(&mut Context<'_>) -> Result<T, LispError>,
) -> T {
    let activation = activation(env);
    // SAFETY: checked against the thread-local live activation registry.
    let mut context = Context(unsafe { &*activation });
    if context.pending.borrow().is_some() {
        return default;
    }
    // Like GNU's CATCHER_ALL, this handler belongs to the current Lisp
    // thread. A module may suspend it by calling Lisp's thread-yield.
    let handlers = context.interpreter_mut().push_module_handler();
    // A Rust panic must never unwind through the public C ABI.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(&mut context)));
    context.interpreter_mut().pop_handler_bindings(handlers);
    match result {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => {
            context.set_pending(error);
            default
        }
        Err(_) => abort("Rust panic in module API callback"),
    }
}

fn condition(name: &str, values: impl IntoIterator<Item = Value>) -> LispError {
    LispError::SignalValue(Value::list(
        std::iter::once(Value::symbol(name)).chain(values),
    ))
}

unsafe extern "C" fn get_environment(runtime: *mut Runtime) -> *mut ModuleEnv {
    ACTIVE_RUNTIMES
        .with_borrow(|runtimes| runtimes.get(&(runtime as usize)).copied())
        .unwrap_or_else(|| abort("Runtime pointer is not live"))
}

pub(crate) fn load(
    interpreter: &mut Interpreter,
    file: &Value,
    environment: &mut Env,
) -> Result<Value, LispError> {
    let super::types::Kind::StringObject(state) = file.kind() else {
        return Err(primitives::wrong_type_argument("stringp", *file));
    };
    // dynlib_open (SSDATA (file)): the string's own bytes, up to a NUL.
    #[cfg(unix)]
    let library = {
        let bytes = state.borrow().bytes().to_vec();
        let end = bytes
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(bytes.len());
        let name = std::ffi::CString::new(&bytes[..end]).expect("bytes up to the first NUL");
        // dynlib.c uses global symbols for modules, unlike native Lisp
        // units.  SAFETY: module-load explicitly loads caller-selected
        // native code; dlerror's message is read before any other dl call.
        let handle = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_LAZY | libc::RTLD_GLOBAL) };
        if handle.is_null() {
            // build_string (dynlib_error ()): the message's bytes.
            let message = unsafe { libc::dlerror() };
            let message = if message.is_null() {
                Vec::new()
            } else {
                unsafe { CStr::from_ptr(message) }.to_bytes().to_vec()
            };
            let message = primitives::make_string(message).unwrap_or_else(|_| Value::string(""));
            return Err(condition("module-open-failed", [*file, message]));
        }
        // SAFETY: HANDLE is the live handle dlopen just returned.
        Library::from(unsafe { libloading::os::unix::Library::from_raw(handle) })
    };
    #[cfg(not(unix))]
    let library = {
        let path = state.borrow().text();
        unsafe { Library::new(&path) }.map_err(|error| {
            condition(
                "module-open-failed",
                [*file, Value::string(&error.to_string())],
            )
        })?
    };
    let library = Rc::new(library);
    // Fmodule_load retains every opened library, even when a later GPL,
    // entry-point or initialization check signals. Its symbols stay visible.
    interpreter.modules.libraries.push(Rc::clone(&library));
    // dynlib.c never closes a module, and neither does this: a user
    // pointer's or module function's finalizer is the module's code, which
    // the sweep calls whenever it frees the object, also after this
    // interpreter is gone (the allocator is the process's).  The library
    // stays mapped while any object can still call into it.
    std::mem::forget(Rc::clone(&library));
    // SAFETY: symbol types are the documented emacs-module.h declarations.
    let init = unsafe {
        library
            .get::<*mut c_void>(b"plugin_is_GPL_compatible")
            .map_err(|_| condition("module-not-gpl-compatible", [*file]))?;
        *library
            .get::<unsafe extern "C" fn(*mut Runtime) -> c_int>(b"emacs_module_init")
            .map_err(|_| condition("missing-module-init-function", [*file]))?
    };
    let activation = Activation::new(interpreter, environment);
    let mut runtime = Box::new(Runtime {
        size: std::mem::size_of::<Runtime>() as isize,
        private_members: activation.public_ptr(),
        get_environment,
    });
    let runtime_ptr = &mut *runtime as *mut Runtime;
    ACTIVE_RUNTIMES.with_borrow_mut(|runtimes| {
        runtimes.insert(runtime_ptr as usize, activation.public_ptr());
    });
    // SAFETY: the public runtime/environment and every handle remain live
    // throughout initialization. The foreign library implements its ABI.
    let status = unsafe { init(runtime_ptr) };
    ACTIVE_RUNTIMES.with_borrow_mut(|runtimes| {
        runtimes.remove(&(runtime_ptr as usize));
    });
    let mut context = Context(&activation);
    if context.interpreter().modules.assertions {
        context
            .interpreter_mut()
            .modules
            .retired_runtimes
            .push(runtime);
    }
    // SAFETY: foreign initialization has returned. Borrow the caller through
    // the activation's pointers, which are also used by synchronous callbacks.
    unsafe {
        (&mut *context.interpreter).maybe_quit(&mut *context.environment)?;
    }
    if status != 0 {
        return Err(condition(
            "module-init-failed",
            [*file, Value::Integer(status as i64)],
        ));
    }
    context.propagate_exit()?;
    Ok(Value::T)
}

/// emacs-module.c's funcall_module: FUNCTION's arity checked, its C
/// function called with ARGS in a new environment.
pub(crate) fn call(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: ModuleFunctionRef,
    args: &[Value],
) -> Result<Value, LispError> {
    // The words read from the object before the module runs: no reference
    // into it is kept across the call, which can run Lisp.
    let (min, max, subr, data) = (
        function.min_arity,
        function.max_arity,
        function.subr,
        function.data,
    );
    if args.len() < min as usize || (max >= 0 && args.len() > max as usize) {
        return Err(condition(
            "wrong-number-of-arguments",
            [function.value(), Value::Integer(args.len() as i64)],
        ));
    }
    let activation = Activation::new(interpreter, environment);
    // GNU's live C call frame keeps the function reachable. A named Lisp
    // backtrace alone cannot do that after its symbol is rebound, so root
    // the function with this activation until foreign execution returns.
    Context(&activation).make(function.value());
    let mut handles: Vec<_> = args
        .iter()
        .map(|arg| Context(&activation).make(*arg))
        .collect();
    let arguments = if handles.is_empty() {
        std::ptr::null_mut()
    } else {
        handles.as_mut_ptr()
    };
    // SAFETY: the library is retained; its function and data were registered
    // by make_function. The activation roots every argument during callbacks.
    let result = unsafe {
        subr(
            activation.public_ptr(),
            args.len() as isize,
            arguments,
            data,
        )
    };
    Context(&activation).finish(result)
}

/// print.c's PVEC_MODULE_FUNCTION: `#<module function NAME from FILE>',
/// or its address, and its data.
pub(crate) fn print_function(function: ModuleFunctionRef) -> String {
    let address = function.subr as *const () as *const c_void;
    let mut description = format!("at {address:p}");
    let mut library = None;
    #[cfg(unix)]
    {
        let mut info = std::mem::MaybeUninit::<libc::Dl_info>::uninit();
        // SAFETY: dladdr inspects a live function address and initializes INFO.
        if unsafe { libc::dladdr(address, info.as_mut_ptr()) } != 0 {
            let info = unsafe { info.assume_init() };
            // GNU's dynlib_addr publishes both names only when both exist.
            // ELF libraries often have a file name but no dynamic symbol
            // for a static module function; print only its address then.
            if !info.dli_sname.is_null() && !info.dli_fname.is_null() {
                description = unsafe { CStr::from_ptr(info.dli_sname) }
                    .to_string_lossy()
                    .into_owned();
                library = Some(
                    unsafe { CStr::from_ptr(info.dli_fname) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    if !function.data.is_null() {
        description.push_str(&format!(" with data {:p}", function.data));
    }
    if let Some(library) = library {
        description.push_str(&format!(" from {library}"));
    }
    format!("#<module function {description}>")
}

/// print.c's PVEC_USER_PTR: `#<user-ptr ptr=P finalizer=F>'.
pub(crate) fn print_user_pointer(pointer: UserPtrRef) -> String {
    let finalizer = pointer
        .finalizer
        .get()
        .map_or(std::ptr::null(), |f| f as *const () as *const c_void);
    let mut output = [0 as c_char; 128];
    // GNU print.c uses the host's %p spelling, including its null-pointer
    // spelling. The fixed format and two pointer arguments fit this buffer.
    unsafe {
        libc::snprintf(
            output.as_mut_ptr(),
            output.len(),
            c"#<user-ptr ptr=%p finalizer=%p>".as_ptr(),
            pointer.p.get(),
            finalizer,
        );
        CStr::from_ptr(output.as_ptr())
            .to_string_lossy()
            .into_owned()
    }
}
