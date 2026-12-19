//! `.eln` loading and native subroutine ownership.
//!
//! This is the Rust implementation of `comp.c`'s dynamic-loader boundary.
//! The shared object contains only code emitted from GNU's unchanged
//! `comp.el` input; all runtime addresses installed below point into Emaxx's
//! Rust runtime or the loaded compilation unit itself.

use super::backend::{
    COMP_UNIT_SYM, CURRENT_THREAD_RELOC_SYM, Compiler, DATA_RELOC_EPHEMERAL_SYM,
    DATA_RELOC_IMPURE_SYM, DATA_RELOC_SYM, F_SYMBOLS_WITH_POS_ENABLED_RELOC_SYM,
    FUNC_LINK_TABLE_SYM, LINK_TABLE_HASH_SYM, PURE_RELOC_SYM, TEXT_DATA_RELOC_EPHEMERAL_SYM,
    TEXT_DATA_RELOC_IMPURE_SYM, TEXT_DATA_RELOC_SYM, TEXT_FDOC_SYM, TEXT_OPTIM_QLY_SYM,
};
use super::runtime::{NativeCallingConvention, NativeRuntime, NativeWord};
use crate::lisp::alloc::vectors::native_functions::NativeFunctionSpec;
use crate::lisp::eval::Interpreter;
use crate::lisp::primitives::{
    check_hash_table, hash_table_lookup, hash_table_put, is_vector_value, read_from_lisp_source,
    string_like, string_storage_error, values_equal,
};
use crate::lisp::types::{Env, Kind, LispError, NativeFunctionRef, NativeUnitRef, Value};
use libloading::Library;
use std::cell::{Cell, RefCell};
use std::ffi::{CString, c_void};
use std::path::Path;
use std::rc::Rc;

const TOP_LEVEL_RUN_SYM: &str = "top_level_run";
const LATE_TOP_LEVEL_RUN_SYM: &str = "late_top_level_run";
#[repr(C)]
struct StaticObjectHeader {
    len: isize,
}

pub(crate) type UnitLibrary = Library;
pub(super) type SharedCompiler = Rc<RefCell<Option<Compiler>>>;

struct EphemeralRelocations {
    _guard: Value,
    start: *const NativeWord,
    len: usize,
}

/// GNU clears an ELN's saved compilation-unit word before its owning unit is
/// finalized and the dynamic library is closed.  Until first-load validation
/// succeeds, provide the same guarantee on every Rust error return.
struct SavedUnitRollback {
    saved_unit: *mut NativeWord,
    armed: bool,
}

impl SavedUnitRollback {
    fn new(saved_unit: *mut NativeWord) -> Self {
        Self {
            saved_unit,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for SavedUnitRollback {
    fn drop(&mut self) {
        if self.armed {
            unsafe { std::ptr::write(self.saved_unit, 0) };
        }
    }
}

#[derive(Clone, Copy)]
struct NativeFunction {
    target: *const c_void,
    convention: NativeCallingConvention,
    min_args: usize,
    max_args: Option<usize>,
    dynamic: bool,
}

/// The function-pointer and arity portion of a non-dynamic native subr.
/// eval.c:funcall_general sends these through funcall_subr, whereas dynamic
/// native functions follow funcall_lambda and therefore stay on the general
/// evaluator path.
#[derive(Clone, Copy)]
pub(crate) struct DirectNativeFunction {
    pub(crate) target: *const c_void,
    pub(crate) convention: NativeCallingConvention,
    pub(crate) min_args: usize,
    pub(crate) max_args: Option<usize>,
}

/// make_subr's arity fields from `comp--register-subr's MINARG and MAXARG
/// (MAXARG is `many' or a count; a dynamic function's are the car and cdr
/// of one cons), and the calling convention they select.
fn native_arity(
    dynamic: bool,
    min_args: i64,
    max_value: &Value,
) -> Result<(usize, NativeCallingConvention, Option<usize>), LispError> {
    let min_args = usize::try_from(min_args)
        .map_err(|_| super::lisp::native_ice("negative native minimum arity"))?;
    let (convention, max_args) = match crate::lisp::types::eq_dispatch(max_value).kind() {
        Kind::Integer(maximum) => {
            let maximum = usize::try_from(maximum)
                .map_err(|_| super::lisp::native_ice("negative native maximum arity"))?;
            native_function_signature(dynamic, maximum)
        }
        Kind::Symbol(name) if name.is(cached_symbol!("many")) => (
            if dynamic {
                NativeCallingConvention::Fixed
            } else {
                NativeCallingConvention::Many
            },
            None,
        ),
        other => {
            return Err(crate::lisp::primitives::wrong_type_argument(
                "integer-or-many-p",
                other.value(),
            ));
        }
    };
    Ok((min_args, convention, max_args))
}

fn native_function_signature(
    dynamic: bool,
    maximum: usize,
) -> (NativeCallingConvention, Option<usize>) {
    // eval.c:funcall_subr's fixed switch covers only a0..a8.  A non-dynamic
    // native function with a finite max_args above eight is the aMANY case,
    // so the finite value is not an upper-bound check.  Dynamic functions
    // use funcall_lambda's lambda-list arity rules and retain their bound.
    if dynamic || maximum <= 8 {
        (NativeCallingConvention::Fixed, Some(maximum))
    } else {
        (NativeCallingConvention::Many, None)
    }
}

/// What a load is given: the compiler, and the runtime as a pointer, from
/// which the loader makes a reference for each statement.  A load runs
/// Lisp (its top-level code, the reader's quit test, the hash calls), and
/// native code that Lisp calls makes its own references to the runtime
/// from the active call's record or the registered pointer, the one this
/// was made from (S-DERIVED).
pub(super) struct LoaderState<'a> {
    compiler: &'a SharedCompiler,
    runtime: *mut NativeRuntime,
}

impl<'a> LoaderState<'a> {
    pub(super) fn new(compiler: &'a SharedCompiler, runtime: *mut NativeRuntime) -> Self {
        Self { compiler, runtime }
    }
}

thread_local! {
    static ACTIVE_REGISTERED_RUNTIME: Cell<*mut NativeRuntime> =
        const { Cell::new(std::ptr::null_mut()) };
    static ACTIVE_COMPILER: Cell<*const SharedCompiler> =
        const { Cell::new(std::ptr::null()) };
}

struct NativeStateGuard {
    previous_runtime: *mut NativeRuntime,
    previous_compiler: *const SharedCompiler,
}

impl Drop for NativeStateGuard {
    fn drop(&mut self) {
        ACTIVE_REGISTERED_RUNTIME.set(self.previous_runtime);
        ACTIVE_COMPILER.set(self.previous_compiler);
    }
}

/// Register RUNTIME and COMPILER as the ones Lisp run by BODY reaches
/// while no native call is active (`with_active_registered_runtime'), and
/// run BODY with the runtime's pointer.  The pointer is made once from
/// RUNTIME, which is not used again: BODY and the registered pointer's
/// users make their references from that one pointer, none of them held
/// across another's.  A reference BODY were given instead would be
/// protected for its frame, beside the registered pointer.
pub(super) fn with_native_state<R>(
    compiler: &SharedCompiler,
    runtime: &mut NativeRuntime,
    body: impl FnOnce(*mut NativeRuntime) -> R,
) -> R {
    let runtime = std::ptr::from_mut(runtime);
    let previous_runtime = ACTIVE_REGISTERED_RUNTIME.replace(runtime);
    let previous_compiler = ACTIVE_COMPILER.replace(compiler);
    let _guard = NativeStateGuard {
        previous_runtime,
        previous_compiler,
    };
    body(runtime)
}

/// Park a paused loader/backend frame while another Lisp thread runs. The
/// compiler RefCell itself is shared, so a live backend borrow continues to
/// exclude re-entry even while this thread is suspended.
pub(super) fn with_suspended_state<R>(
    interpreter: &mut Interpreter,
    body: impl FnOnce(&mut Interpreter, *mut NativeRuntime) -> R,
) -> R {
    let runtime = ACTIVE_REGISTERED_RUNTIME.replace(std::ptr::null_mut());
    let compiler = ACTIVE_COMPILER.replace(std::ptr::null());
    let _guard = NativeStateGuard {
        previous_runtime: runtime,
        previous_compiler: compiler,
    };
    let placeholder_compiler = if compiler.is_null() {
        None
    } else {
        Some(std::mem::replace(
            &mut interpreter.native_compiler.compiler,
            Rc::clone(unsafe { &*compiler }),
        ))
    };
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| body(interpreter, runtime)));
    if let Some(placeholder) = placeholder_compiler {
        interpreter.native_compiler.compiler = placeholder;
    }
    match result {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

pub(super) fn with_active_registered_runtime<R>(
    body: impl FnOnce(&mut NativeRuntime) -> R,
) -> Option<R> {
    ACTIVE_REGISTERED_RUNTIME.with(|runtime| {
        let runtime = runtime.get();
        (!runtime.is_null()).then(|| {
            // SAFETY: `with_native_state` installs this pointer only
            // while the owning compiler state remains live.  Native and
            // backend callbacks are synchronous on the Lisp thread.
            body(unsafe { &mut *runtime })
        })
    })
}

/// The runtime `with_active_registered_runtime' lends, or null.
#[inline(always)]
pub(super) fn active_registered_runtime() -> *mut NativeRuntime {
    ACTIVE_REGISTERED_RUNTIME.with(Cell::get)
}

pub(super) fn with_active_compiler<R>(body: impl FnOnce(&SharedCompiler) -> R) -> Option<R> {
    ACTIVE_COMPILER.with(|compiler| {
        let compiler = compiler.get();
        (!compiler.is_null()).then(|| {
            // SAFETY: `with_native_state` installs a pointer to the compiler
            // cell only while its owning NativeCompilerState is live.  The
            // RefCell enforces the compiler context's non-reentrant mutable
            // access independently of the active runtime.
            body(unsafe { &*compiler })
        })
    })
}

#[cfg(test)]
mod suspension_tests {
    use super::*;

    #[test]
    fn collections_in_loader_scope_retain_native_relocations_until_scope_teardown() {
        const HIDE: usize = 0x5555_5555_5555_5555;

        #[inline(never)]
        fn relocation(runtime: &mut NativeRuntime) -> (Vec<NativeWord>, usize) {
            let value = Value::buffer(731, "loader-collection-root");
            let words = runtime.encode_relocations(&[value]).expect("encode buffer");
            runtime.push_ephemeral_root_range(words.as_ptr(), words.len());
            (words, value.word() ^ HIDE)
        }

        #[inline(never)]
        fn allocation_is_live(hidden: usize) -> bool {
            let address = (hidden ^ HIDE) & !7;
            matches!(
                unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Buffer
            )
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let compiler = SharedCompiler::default();
        let mut runtime = NativeRuntime::default();
        let (words, hidden) = relocation(&mut runtime);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            with_native_state(&compiler, &mut runtime, |_runtime| {
                // The loader/backend can run Lisp and collect before any
                // generated function installs an ACTIVE_CALL frame.
                super::super::begin_garbage_collection(&mut interpreter, &environment);
                assert!(
                    allocation_is_live(hidden),
                    "a loader-scoped native relocation lost its exact Lisp allocation"
                );
            });
        }
        drop(runtime);
        drop(words);
        crate::lisp::alloc::clobber_stack();
        super::super::begin_garbage_collection(&mut interpreter, &environment);
        assert!(
            !allocation_is_live(hidden),
            "a relocation must cease retaining its object after runtime teardown"
        );
    }

    #[test]
    fn suspended_loader_restores_owners_and_tls_after_a_rust_panic() {
        let mut interpreter = Interpreter::new();
        let compiler = SharedCompiler::default();
        let mut runtime = NativeRuntime::default();
        let before = NativeUnitRef::new();
        before.set_field(0, Value::string("before-suspension"));
        before.install_library(
            libloading::os::unix::Library::this().into(),
            std::ptr::null_mut(),
        );
        let suspended = NativeUnitRef::new();
        suspended.set_field(0, Value::string("during-suspension"));
        suspended.install_library(
            libloading::os::unix::Library::this().into(),
            std::ptr::null_mut(),
        );
        let owners = [
            Value::NativeCompUnit(before),
            Value::NativeCompUnit(suspended),
        ];
        interpreter.with_lisp_stack_roots(&owners.as_slice(), |interpreter| {
            with_native_state(&compiler, &mut runtime, |_runtime| {
                let runtime_pointer = ACTIVE_REGISTERED_RUNTIME.get();
                let compiler_pointer = ACTIVE_COMPILER.get();
                let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    super::super::runtime::with_thread_suspended(interpreter, |interpreter| {
                        assert!(ACTIVE_REGISTERED_RUNTIME.get().is_null());
                        assert!(ACTIVE_COMPILER.get().is_null());
                        assert!(Rc::ptr_eq(&interpreter.native_compiler.compiler, &compiler));
                        super::super::begin_garbage_collection(interpreter, &Env::new());
                        assert!(before.is_loaded());
                        assert!(suspended.is_loaded());
                        suspended.set_field(1, Value::Integer(29));
                        panic!("loader-suspension-test");
                    })
                }))
                .expect_err("the Rust panic must propagate after owner restoration");
                assert_eq!(
                    panic.downcast_ref::<&str>(),
                    Some(&"loader-suspension-test")
                );
                assert_eq!(ACTIVE_REGISTERED_RUNTIME.get(), runtime_pointer);
                assert_eq!(ACTIVE_COMPILER.get(), compiler_pointer);
            });
            assert_eq!(
                before.field(0).as_string().expect("unit file"),
                "before-suspension"
            );
            assert_eq!(
                suspended.field(0).as_string().expect("unit file"),
                "during-suspension"
            );
            assert_eq!(suspended.field(1), Value::Integer(29));
            assert!(before.is_loaded() && suspended.is_loaded());
        });
        assert!(runtime.is_pristine());
        assert!(ACTIVE_REGISTERED_RUNTIME.get().is_null());
        assert!(ACTIVE_COMPILER.get().is_null());
    }
}

fn inconsistent(file: &Value) -> LispError {
    LispError::SignalValue(Value::list([
        Value::symbol("native-lisp-file-inconsistent"),
        *file,
    ]))
}

fn load_failed(file: &Value, message: impl Into<String>) -> LispError {
    LispError::SignalValue(Value::list([
        Value::symbol("native-lisp-load-failed"),
        *file,
        Value::String(message.into().into()),
    ]))
}

unsafe fn data_symbol<T>(library: &Library, name: &str) -> Result<*mut T, String> {
    let symbol = unsafe { library.get::<*mut T>(name.as_bytes()) }
        .map_err(|error| format!("missing `{name}`: {error}"))?;
    Ok(*symbol)
}

unsafe fn function_symbol(library: &Library, name: &str) -> Result<*const c_void, String> {
    let symbol = unsafe { library.get::<unsafe extern "C" fn()>(name.as_bytes()) }
        .map_err(|error| format!("missing `{name}`: {error}"))?;
    Ok((*symbol as *const ()).cast())
}

unsafe fn read_static_object(
    library: &Library,
    file: &Value,
    name: &str,
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<Value, LispError> {
    let blob_name = format!("{name}_blob");
    let blob = match unsafe { data_symbol::<StaticObjectHeader>(library, &blob_name) } {
        Ok(blob) => blob,
        Err(_) => {
            let function = unsafe {
                library.get::<unsafe extern "C" fn() -> *mut StaticObjectHeader>(name.as_bytes())
            }
            .map_err(|_| inconsistent(file))?;
            unsafe { function() }
        }
    };
    if blob.is_null() {
        return Err(inconsistent(file));
    }
    let len = unsafe { std::ptr::read_unaligned(std::ptr::addr_of!((*blob).len)) };
    let len = usize::try_from(len).map_err(|_| inconsistent(file))?;
    let bytes = if len == 0 {
        &[]
    } else {
        unsafe {
            std::slice::from_raw_parts(
                blob.cast::<u8>()
                    .add(std::mem::size_of::<StaticObjectHeader>()),
                len,
            )
        }
    };
    // comp.c:load_static_obj passes make_string(blob->data, blob->len) to
    // Fread. Allocate that real temporary string, preserving GNU internal
    // bytes and ordinary allocation/rooting instead of charging a fictional
    // allocation and converting the blob to lossy host UTF-8.
    let source = crate::lisp::types::StringObjectRef::from_c_bytes(bytes)
        .map(Value::StringObject)
        .map_err(|error| string_storage_error(interpreter, error))?;
    read_from_lisp_source(interpreter, &source, environment)
}

fn vector_values(value: &Value) -> Result<Vec<Value>, LispError> {
    crate::lisp::primitives::vector_items(value)
        .map_err(|_| super::lisp::native_ice("serialized native relocation data is not a vector"))
}

fn comp_unit_relocations_match(
    unit: NativeUnitRef,
    runtime: &mut NativeRuntime,
    interpreter: &Interpreter,
    environment: &Env,
) -> bool {
    let Ok(data_values) = vector_values(&unit.field(5)) else {
        return false;
    };
    let Some(library) = unit.library() else {
        return false;
    };
    let Ok(data_relocations) = (unsafe { data_symbol::<NativeWord>(&library, DATA_RELOC_SYM) })
    else {
        return false;
    };
    for (index, expected) in data_values.iter().enumerate() {
        let word = unsafe { std::ptr::read(data_relocations.add(index)) };
        let Ok(actual) = runtime.decode_relocation(word) else {
            return false;
        };
        if !crate::lisp::primitives::values_eq_in_env(interpreter, &actual, expected, environment) {
            return false;
        }
    }

    let Ok(impure_values) = vector_values(&unit.field(6)) else {
        return false;
    };
    let guard = unit.field(2);
    for (index, expected) in impure_values.iter().enumerate() {
        let word = unsafe { std::ptr::read(unit.impure_relocations().add(index)) };
        let Ok(actual) = runtime.decode_relocation(word) else {
            return false;
        };
        if actual.is_key(cached_symbol!("lambda-fixup")) {
            return false;
        }
        let native_function = matches!(actual.kind(), Kind::NativeFunction(_));
        if native_function {
            let Kind::HashTable(guard_id) = guard.kind() else {
                return false;
            };
            if !matches!(
                interpreter.equal_hash_lookup(guard_id, &actual, environment),
                Ok(Some(Some(_)))
            ) {
                return false;
            }
        } else if !crate::lisp::primitives::values_eq_in_env(
            interpreter,
            &actual,
            expected,
            environment,
        ) {
            return false;
        }
    }
    true
}

unsafe fn initialize_pointer<T>(
    library: &Library,
    name: &str,
    value: *mut T,
) -> Result<(), String> {
    let destination = unsafe { data_symbol::<*mut T>(library, name) }?;
    if destination.is_null() {
        return Err(format!("null relocation symbol `{name}`"));
    }
    unsafe { std::ptr::write(destination, value) };
    Ok(())
}

/// # Safety
///
/// RUNTIME is live, with no reference made from it live in the caller;
/// the unit's NAME array has room for VALUES.
unsafe fn fill_relocations(
    library: &Library,
    name: &str,
    runtime: *mut NativeRuntime,
    values: &[Value],
) -> Result<*mut NativeWord, LispError> {
    let destination = unsafe { data_symbol::<NativeWord>(library, name) }
        .map_err(|error| super::lisp::native_ice(&error))?;
    if destination.is_null() && !values.is_empty() {
        return Err(super::lisp::native_ice("null native relocation array"));
    }
    // SAFETY: the caller's; the reference ends with the statement.
    let encoded = unsafe { &mut *runtime }.encode_relocations(values)?;
    if !encoded.is_empty() {
        unsafe { std::ptr::copy_nonoverlapping(encoded.as_ptr(), destination, encoded.len()) };
    }
    Ok(destination)
}

/// comp.c:dynlib_open_for_eln.  `file` is the name the unit is known by;
/// `path` is what the dynamic loader opens, which `native-elisp-load` may
/// have renamed to force a fresh handle.
pub(crate) fn open_unit(file: &Value, path: &str) -> Result<Library, LispError> {
    open_unit_library(path).map_err(|message| load_failed(file, message))
}

/// comp.c's dynlib_open_for_eln of PATH: the handle, or dynlib_error ()'s
/// text, from which `unit_load_failed' makes the error when it is
/// signalled.
pub(crate) fn open_unit_library(path: &str) -> Result<Library, String> {
    unsafe { Library::new(Path::new(path)) }.map_err(|error| error.to_string())
}

/// Fnative_elisp_load's xsignal2 (Qnative_lisp_load_failed, filename,
/// build_string (dynlib_error ())).
pub(crate) fn unit_load_failed(file: &Value, message: String) -> LispError {
    load_failed(file, message)
}

/// comp.c:load_comp_unit for an in-process (non-dump) load.
/// comp.c:load_comp_unit.
///
/// # Safety
///
/// STATE's runtime is live for the load, with no reference made from it
/// live in the caller.
pub(super) unsafe fn load(
    state: LoaderState<'_>,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    filename: &Value,
    library: Library,
    candidate_unit: &Value,
    late: bool,
) -> Result<Value, LispError> {
    let LoaderState { compiler, runtime } = state;
    let saved_unit = unsafe { data_symbol::<NativeWord>(&library, COMP_UNIT_SYM) }
        .map_err(|_| inconsistent(filename))?;
    if saved_unit.is_null() {
        return Err(inconsistent(filename));
    }
    let saved_word = unsafe { std::ptr::read(saved_unit) };

    let (unit, top_level) = if saved_word != 0 {
        // The dynamic loader handed back a unit this session already loaded
        // (dlopen returns the same handle for the same file).  Its static
        // relocations may be live in running frames and are never touched
        // again; only the top-level code runs.
        // SAFETY (each `&*runtime' and `&mut *runtime' of this function):
        // the caller's; each reference ends with its statement.
        let Kind::NativeCompUnit(unit) = unsafe { &mut *runtime }
            .decode_relocation(saved_word)?
            .kind()
        else {
            return Err(inconsistent(filename));
        };
        // Unlike GNU's one editor per process, two Rust editors may be
        // alive in this host. Their dlopen image still has only one runtime
        // relocation. Preserve the former registry's owner check using that
        // actual field before running code or changing any unit state.
        if !unit.belongs_to_runtime(unsafe { &*runtime }.current_thread_relocation_address()) {
            return Err(inconsistent(filename));
        }
        unit.loaded_once.set(true);
        let unit_file = unit.field(0);
        let top_level_name = if late {
            LATE_TOP_LEVEL_RUN_SYM
        } else {
            TOP_LEVEL_RUN_SYM
        };
        let top_level = unsafe { function_symbol(&library, top_level_name) }
            .map_err(|_| inconsistent(&unit_file))?;
        (unit, top_level)
    } else {
        // SAFETY: the caller's.
        unsafe {
            first_load(
                runtime,
                interpreter,
                environment,
                FirstLoadInput {
                    library,
                    saved_unit,
                    candidate_unit,
                    late,
                },
            )?
        }
    };

    let unit_value = Value::NativeCompUnit(unit);
    interpreter.with_lisp_stack_roots(&unit_value, |interpreter| {
        let recursive_load = unit.load_ongoing.replace(true);
        let unit_file = unit.field(0);
        let library = unit
            .library()
            .expect("unit owns its handle before top-level code");
        let ephemeral = if recursive_load {
            // Another load of this unit is active on the stack and holds the
            // ephemeral data; rewriting it would clobber objects in use.
            Ok(None)
        } else {
            // SAFETY: the caller's.
            unsafe {
                fill_ephemeral_relocations(&library, &unit_file, runtime, interpreter, environment)
            }
        };
        let result = match ephemeral {
            Ok(ephemeral) => {
                if let Some(ephemeral) = &ephemeral {
                    unsafe { &mut *runtime }
                        .push_ephemeral_root_range(ephemeral.start, ephemeral.len);
                }
                // The call's record is made from the reference the call is
                // given: everything under it is its child.
                let result = with_native_state(compiler, unsafe { &mut *runtime }, |runtime| {
                    unsafe { &mut *runtime }.invoke(
                        interpreter,
                        environment,
                        top_level,
                        NativeCallingConvention::Fixed,
                        std::slice::from_ref(&unit_value),
                    )
                });
                // comp.c keeps data_ephemeral_vec in the load_comp_unit frame
                // until top_level_run returns.  The explicit drop is Rust's
                // counterpart of GNU's post-call volatile self-assignment.
                if let Some(ephemeral) = &ephemeral {
                    unsafe { &mut *runtime }.pop_ephemeral_root_range(ephemeral.len);
                }
                result
            }
            Err(error) => Err(error),
        };
        if result.is_ok() {
            debug_assert!(comp_unit_relocations_match(
                unit,
                unsafe { &mut *runtime },
                interpreter,
                environment,
            ));
        }
        if !recursive_load {
            unit.load_ongoing.set(false);
        }
        let result = result?;
        // comp.c:register_native_comp_unit.
        let loaded_units = interpreter
            .symbol_value_key(cached_symbol!("comp-loaded-comp-units-h"))
            .unwrap_or(Value::Nil);
        super::lisp::call_c_primitive(
            interpreter,
            environment,
            "puthash",
            &[unit_file, unit_value, loaded_units],
        )?;
        Ok(result)
    })
}

/// The `!loaded_once` half of comp.c:load_comp_unit: verify the ABI hash,
/// materialize the unit's static data, and install every runtime pointer
/// and data relocation the generated code addresses.
struct FirstLoadInput<'a> {
    library: Library,
    saved_unit: *mut NativeWord,
    candidate_unit: &'a Value,
    late: bool,
}

/// # Safety
///
/// As `load's: RUNTIME is live, with no reference made from it live in the
/// caller.
unsafe fn first_load(
    runtime: *mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    input: FirstLoadInput<'_>,
) -> Result<(NativeUnitRef, *const c_void), LispError> {
    let FirstLoadInput {
        library,
        saved_unit,
        candidate_unit,
        late,
    } = input;
    let Kind::NativeCompUnit(unit) = candidate_unit.kind() else {
        unreachable!("native load candidate is a native compilation unit")
    };
    let file = unit.field(0);
    let unit_word = candidate_unit.word();
    unsafe { std::ptr::write(saved_unit, unit_word) };
    let mut saved_unit_rollback = SavedUnitRollback::new(saved_unit);

    let top_level_name = if late {
        LATE_TOP_LEVEL_RUN_SYM
    } else {
        TOP_LEVEL_RUN_SYM
    };
    let top_level =
        unsafe { function_symbol(&library, top_level_name) }.map_err(|_| inconsistent(&file))?;

    // load_comp_unit verifies the complete relocation surface before it
    // allocates the temporary ABI-hash reader string.
    for symbol in [
        CURRENT_THREAD_RELOC_SYM,
        F_SYMBOLS_WITH_POS_ENABLED_RELOC_SYM,
        PURE_RELOC_SYM,
        DATA_RELOC_SYM,
        DATA_RELOC_IMPURE_SYM,
        DATA_RELOC_EPHEMERAL_SYM,
        FUNC_LINK_TABLE_SYM,
    ] {
        let pointer =
            unsafe { data_symbol::<u8>(&library, symbol) }.map_err(|_| inconsistent(&file))?;
        if pointer.is_null() {
            return Err(inconsistent(&file));
        }
    }

    let abi_hash = unsafe {
        read_static_object(
            &library,
            &file,
            LINK_TABLE_HASH_SYM,
            interpreter,
            environment,
        )?
    };
    let expected_hash = interpreter
        .symbol_value_key(cached_symbol!("comp-abi-hash"))
        .unwrap_or(Value::Nil);
    if !super::lisp::call_c_primitive(
        interpreter,
        environment,
        "string-equal",
        &[abi_hash, expected_hash],
    )?
    .is_truthy()
    {
        return Err(inconsistent(&file));
    }

    unsafe {
        initialize_pointer(
            &library,
            CURRENT_THREAD_RELOC_SYM,
            (*runtime).current_thread_relocation(),
        )
        .map_err(|_| inconsistent(&file))?;
        initialize_pointer(
            &library,
            F_SYMBOLS_WITH_POS_ENABLED_RELOC_SYM,
            interpreter.symbols_with_positions_relocation(),
        )
        .map_err(|_| inconsistent(&file))?;
        initialize_pointer(&library, PURE_RELOC_SYM, (*runtime).pure_relocation())
            .map_err(|_| inconsistent(&file))?;
        initialize_pointer(
            &library,
            FUNC_LINK_TABLE_SYM,
            (*runtime).function_link_table(),
        )
        .map_err(|_| inconsistent(&file))?;
    }

    let optimization_qualities = unsafe {
        read_static_object(
            &library,
            &file,
            TEXT_OPTIM_QLY_SYM,
            interpreter,
            environment,
        )?
    };
    unit.set_field(1, optimization_qualities);
    let mut data = unsafe {
        read_static_object(
            &library,
            &file,
            TEXT_DATA_RELOC_SYM,
            interpreter,
            environment,
        )?
    };
    unit.set_field(5, data);
    let impure_data = unsafe {
        read_static_object(
            &library,
            &file,
            TEXT_DATA_RELOC_IMPURE_SYM,
            interpreter,
            environment,
        )?
    };
    unit.set_field(6, impure_data);
    if interpreter
        .symbol_value_key(cached_symbol!("purify-flag"))
        .is_some_and(|value| value.is_truthy())
    {
        data = crate::lisp::primitives::purecopy_value(interpreter, &data, environment)?;
        unit.set_field(5, data);
    }
    let data_values = vector_values(&data)?;
    let impure_values = vector_values(&impure_data)?;
    unsafe { fill_relocations(&library, DATA_RELOC_SYM, runtime, &data_values)? };
    let impure_relocations =
        unsafe { fill_relocations(&library, DATA_RELOC_IMPURE_SYM, runtime, &impure_values)? };
    unit.install_library(library, impure_relocations);
    saved_unit_rollback.disarm();
    Ok((unit, top_level))
}

/// Ephemeral data is read and installed on every non-recursive load; GNU
/// keeps it alive only for the duration of the top-level run.
///
/// # Safety
///
/// As `load's for RUNTIME.
unsafe fn fill_ephemeral_relocations(
    library: &Library,
    filename: &Value,
    runtime: *mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<Option<EphemeralRelocations>, LispError> {
    let ephemeral_data = unsafe {
        read_static_object(
            library,
            filename,
            TEXT_DATA_RELOC_EPHEMERAL_SYM,
            interpreter,
            environment,
        )?
    };
    let ephemeral_values = vector_values(&ephemeral_data)?;
    let start = unsafe {
        fill_relocations(
            library,
            DATA_RELOC_EPHEMERAL_SYM,
            runtime,
            &ephemeral_values,
        )?
    };
    Ok(Some(EphemeralRelocations {
        _guard: ephemeral_data,
        start,
        len: ephemeral_values.len(),
    }))
}

/// Load a compilation unit into the native state already executing on this
/// thread.  A unit's top-level function can run arbitrary Lisp, including a
/// `require' that loads another `.eln'.  GNU's `comp.c' has one process-wide
/// loader/runtime state, so that nested unit must join the active compiler and
/// heap rather than a temporary default state on `Interpreter'.
pub(crate) fn load_active(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    filename: &Value,
    library: Library,
    candidate_unit: &Value,
    late: bool,
) -> Result<Result<Value, LispError>, Library> {
    if ACTIVE_COMPILER.with(Cell::get).is_null() {
        return Err(library);
    }
    Ok(with_active_compiler(|compiler| {
        // The runtime's pointer, not a reference: the load's Lisp nests
        // native calls in the active call, which make their own from it.
        let runtime = super::runtime::current_runtime();
        if runtime.is_null() {
            return Err(super::lisp::native_ice(
                "active loader has no active runtime",
            ));
        }
        // SAFETY: the runtime the active call or the loader lends, live
        // for this synchronous load; no reference to it is live here.
        unsafe {
            load(
                LoaderState::new(compiler, runtime),
                interpreter,
                environment,
                filename,
                library,
                candidate_unit,
                late,
            )
        }
    })
    .expect("active compiler checked above"))
}

#[derive(Clone, Copy)]
pub(crate) enum RegistrationKind {
    Lambda,
    Subroutine,
    LateSubroutine,
}

/// comp.c:Fcomp__register_lambda and Fcomp__register_subr.
///
/// # Safety
///
/// RUNTIME is live, with no reference made from it live in the caller.
pub(super) unsafe fn register_with_state(
    runtime: *mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    arguments: &[Value],
    kind: RegistrationKind,
) -> Result<Value, LispError> {
    if arguments.len() != 7 {
        return Err(LispError::WrongNumberOfArgs(
            "comp--register-subr".into(),
            arguments.len(),
        ));
    }
    let late_pending_table = if matches!(kind, RegistrationKind::LateSubroutine) {
        let table = interpreter
            .symbol_value_key(cached_symbol!("comp-deferred-pending-h"))
            .unwrap_or(Value::Nil);
        let pending = super::lisp::call_c_primitive(
            interpreter,
            environment,
            "gethash",
            &[arguments[0], table, Value::Nil],
        )?;
        let symbol = arguments[0]
            .as_symbol_host_text()
            .map(str::to_owned)
            .or_else(|_| {
                crate::lisp::primitives::symbols_with_pos_enabled(interpreter, environment)
                    .then(|| {
                        crate::lisp::primitives::symbol_with_pos_parts(interpreter, &arguments[0])
                    })
                    .flatten()
                    .and_then(|(symbol, _)| symbol.symbol_host_text().map(str::to_owned))
                    .ok_or_else(|| {
                        crate::lisp::primitives::wrong_type_argument("symbolp", arguments[0])
                    })
            })?;
        let current = interpreter
            .logical_function_binding(&symbol, &Env::new())
            .unwrap_or(Value::Nil);
        if !values_equal(interpreter, &current, &pending)? {
            super::lisp::call_c_primitive(
                interpreter,
                environment,
                "remhash",
                &[arguments[0], table],
            )?;
            return Ok(Value::Nil);
        }
        Some(table)
    } else {
        None
    };
    let c_name = string_like(&arguments[1])
        .map(|string| string.text)
        .ok_or_else(|| crate::lisp::primitives::wrong_type_argument("stringp", arguments[1]))?;
    let dynamic = matches!(arguments[2].kind(), Kind::Cons(_));
    let (min_args, max_value, lambda_list) = if dynamic {
        (
            arguments[2].car()?.as_integer()?,
            arguments[2].cdr()?,
            arguments[3],
        )
    } else {
        (arguments[2].as_integer()?, arguments[3], Value::Nil)
    };
    let (min_args, _, _) = native_arity(dynamic, min_args, &max_value)?;
    let Kind::NativeCompUnit(unit) = arguments[6].kind() else {
        return Err(crate::lisp::primitives::wrong_type_argument(
            "native-comp-unit-p",
            arguments[6],
        ));
    };

    let registered = (|| {
        let library = unit.library().ok_or_else(|| {
            LispError::SignalValue(Value::list([Value::symbol("wrong-register-subr-call")]))
        })?;
        if matches!(kind, RegistrationKind::Lambda) && unit.loaded_once.get() {
            return Ok(Value::Nil);
        }
        let target = unsafe { function_symbol(&library, &c_name) }
            .map_err(|error| super::lisp::native_ice(&error))?;
        let symbol_name = if matches!(kind, RegistrationKind::Lambda) {
            c_name.clone()
        } else {
            arguments[0].as_symbol_host_text()?.to_string()
        };
        let rest = arguments[5].to_vec()?;
        let function = Value::NativeFunction(NativeFunctionRef::new(NativeFunctionSpec {
            target,
            min_args: min_args as i16,
            max_args: max_value.as_integer().map_or(-2, |n| n as i16),
            // comp.c:make_subr uses xstrdup(SSDATA(symbol_name)): an
            // embedded NUL terminates the subr's C name, not the Lisp symbol.
            name: CString::new(symbol_name.split('\0').next().unwrap_or_default())
                .expect("C name prefix contains no NUL"),
            c_name: CString::new(c_name)
                .map_err(|_| super::lisp::native_ice("NUL in native C name"))?,
            doc: rest.first().copied().unwrap_or(Value::Nil).as_integer()? as isize,
            fields: [
                rest.get(1).copied().unwrap_or(Value::Nil),
                rest.get(2).copied().unwrap_or(Value::Nil),
                arguments[6],
                lambda_list,
                arguments[4],
            ],
        }));
        // Registration can call Lisp before fset or the unit lambda guard owns
        // the subr. Keep the actual object rooted for that publication interval.
        let mut roots = crate::lisp::alloc::RootedVec::new();
        roots.push(function);

        if matches!(kind, RegistrationKind::Lambda) {
            let lambda_guard = unit.field(2);
            let lambda_name_index = unit.field(3);
            super::lisp::call_c_primitive(
                interpreter,
                environment,
                "puthash",
                &[function, Value::T, lambda_guard],
            )?;
            let old_index = super::lisp::call_c_primitive(
                interpreter,
                environment,
                "gethash",
                &[arguments[1], lambda_name_index, Value::Nil],
            )?;
            if old_index.is_truthy() {
                return Err(super::lisp::native_ice(
                    "duplicate anonymous native function C name",
                ));
            }
            super::lisp::call_c_primitive(
                interpreter,
                environment,
                "puthash",
                &[arguments[1], arguments[0], lambda_name_index],
            )?;
            let relocation = usize::try_from(arguments[0].as_integer()?)
                .map_err(|_| super::lisp::native_ice("negative lambda relocation index"))?;
            // SAFETY: the caller's; the reference ends with the statement.
            let word =
                unsafe { &mut *runtime }.encode_relocations(std::slice::from_ref(&function))?[0];
            if relocation >= unit.impure_relocation_count() {
                return Err(super::lisp::native_ice(
                    "native lambda relocation index is out of range",
                ));
            }
            unsafe { std::ptr::write(unit.impure_relocations().add(relocation), word) };
        } else {
            interpreter.defalias_value(&[arguments[0], function, Value::Nil], environment)?;
        }
        Ok(function)
    })()?;

    if let Some(table) = late_pending_table {
        super::lisp::call_c_primitive(interpreter, environment, "remhash", &[arguments[0], table])?;
        Ok(Value::Nil)
    } else {
        Ok(registered)
    }
}

pub(crate) fn register_active(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    arguments: &[Value],
    kind: RegistrationKind,
) -> Option<Result<Value, LispError>> {
    if ACTIVE_COMPILER.with(Cell::get).is_null() {
        return None;
    }
    // As `load_active's runtime.
    let runtime = super::runtime::current_runtime();
    if runtime.is_null() {
        return Some(Err(super::lisp::native_ice(
            "active loader has no active runtime",
        )));
    }
    // SAFETY: as `load_active's.
    Some(unsafe { register_with_state(runtime, interpreter, environment, arguments, kind) })
}

/// `call_active_function' for the usual callee, a lexical function of
/// fixed arity (eval.c:funcall_subr's a0 to a8) given a count it
/// accepts: the runtime found once and the call made by `invoke_fixed'.
/// None for any other callee or count, or with no runtime to lend, which
/// the general path handles (and signals for).
#[inline(always)]
pub(crate) fn call_fixed_function(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    native: NativeFunctionRef,
    arguments: &[Value],
) -> Option<Result<Value, LispError>> {
    let count = arguments.len();
    // A call nested in the active call of this interpreter runs in that
    // call's activation (`invoke_nested_fixed', as a Bcall's does): the
    // thread is activated and the heap's depth counted already.  The
    // caller made maybe_gc's test (eval_sub's, Ffuncall's).  The register
    // counts hold `descriptor' and `check_arity's tests for this case.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if count <= 6
        && native.register_counts() & (1 << count) != 0
        && let Some(nested) = super::runtime::NestedCall::of(interpreter)
    {
        let target = native.target();
        let depths = (
            interpreter.lisp_eval_depth,
            interpreter.backtrace_frames_len(),
        );
        // SAFETY: the active call lends its runtime for this synchronous
        // call, as `current_runtime' does; NESTED is its call, and TARGET
        // takes at most six arguments, among them ARGUMENTS.
        return Some(unsafe {
            NativeRuntime::invoke_nested_fixed(
                nested,
                interpreter,
                environment,
                target,
                arguments,
                depths,
            )
        });
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if native.many_registers() {
        return call_many_function(interpreter, environment, native, arguments);
    }
    // `descriptor' and `check_arity' for this case.
    let maximum = native.max_args_word();
    if native.is_dynamic()
        || !(0..=8).contains(&maximum)
        || count > maximum as usize
        || i64::try_from(count).ok()? < i64::from(native.min_args())
    {
        return None;
    }
    let target = native.target();
    if target.is_null() {
        return None;
    }
    let runtime = super::runtime::current_runtime();
    if runtime.is_null() {
        return None;
    }
    // SAFETY: as `with_current_runtime's loan of the runtime, for this
    // synchronous call.
    let runtime = unsafe { &mut *runtime };
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if maximum <= 6 {
        return Some(runtime.invoke_fixed_registers(interpreter, environment, target, arguments));
    }
    Some(runtime.invoke_fixed(interpreter, environment, target, arguments))
}

/// `call_fixed_function' for a lexical function that takes its arguments
/// as a vector (`many_registers': eval.c:funcall_subr's `aMANY (numargs,
/// args)'), given at least its minimum and at most the eight this call
/// copies beside its frame (`ManyArguments'), by `call_many_vector'.
/// None for any other count, or with no runtime to lend, which the
/// general path handles (and signals for).
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn call_many_function(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    native: NativeFunctionRef,
    arguments: &[Value],
) -> Option<Result<Value, LispError>> {
    if arguments.len() > super::runtime::MANY_REGISTER_ARGUMENTS {
        return None;
    }
    let mut copy = super::runtime::ManyArguments::of(arguments);
    // SAFETY: the copy is this frame's, live and unshared until the call
    // returns.
    unsafe { call_many_vector(interpreter, environment, native, copy.vector()) }
}

/// The call of NATIVE, a lexical function that takes its arguments as a
/// vector (`many_registers'), with the COUNT arguments at ADDRESS, at
/// least its minimum: nested in the active call of this interpreter as
/// `invoke_nested_many' makes it, else by `invoke_many_registers'.  None,
/// with nothing done, for any other function or a count below the
/// minimum, or with no runtime to lend; the general path handles those
/// (and signals for them).
///
/// # Safety
///
/// ADDRESS addresses COUNT arguments that the callee may read and write
/// until the call returns, no reference to them being used meanwhile.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
pub(crate) unsafe fn call_many_vector(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    native: NativeFunctionRef,
    (count, address): (usize, *mut Value),
) -> Option<Result<Value, LispError>> {
    if !native.many_registers() || count < native.min_args() as usize {
        return None;
    }
    let target = native.target();
    if let Some(nested) = super::runtime::NestedCall::of(interpreter) {
        let depths = (
            interpreter.lisp_eval_depth,
            interpreter.backtrace_frames_len(),
        );
        // SAFETY: as `call_fixed_function's nested call: the active call
        // lends its runtime, NESTED is its call, and TARGET takes a count
        // and a vector, the caller's.
        return Some(unsafe {
            NativeRuntime::invoke_nested_many(
                nested,
                interpreter,
                environment,
                target,
                (count, address),
                depths,
            )
        });
    }
    let runtime = super::runtime::current_runtime();
    if runtime.is_null() {
        return None;
    }
    // SAFETY: as `with_current_runtime's loan of the runtime, for this
    // synchronous call; the vector is the caller's.
    let runtime = unsafe { &mut *runtime };
    Some(unsafe { runtime.invoke_many_registers(interpreter, environment, target, count, address) })
}

/// `call_many_vector' where native code makes no register call: None,
/// for the general path.
///
/// # Safety
///
/// None of its own; the signature is the register call's.
#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
#[inline(always)]
pub(crate) unsafe fn call_many_vector(
    _interpreter: &mut Interpreter,
    _environment: &mut Env,
    _native: NativeFunctionRef,
    _vector: (usize, *mut Value),
) -> Option<Result<Value, LispError>> {
    None
}

pub(crate) fn call_active_function(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    native: NativeFunctionRef,
    arguments: &[Value],
) -> Option<Result<Value, LispError>> {
    let function = descriptor(native);
    // As `load_active's runtime: the call's specbinds run watchers.
    let runtime = super::runtime::current_runtime();
    if runtime.is_null() {
        return None;
    }
    Some(
        check_arity(native, function, arguments.len()).and_then(|()| {
            // SAFETY: as `load_active's.
            unsafe {
                invoke_function(
                    function,
                    native,
                    runtime,
                    interpreter,
                    environment,
                    arguments,
                )
            }
        }),
    )
}

pub(crate) fn call_function(
    compiler: &SharedCompiler,
    runtime: &mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    native: NativeFunctionRef,
    arguments: &[Value],
) -> Result<Value, LispError> {
    let function = descriptor(native);
    check_arity(native, function, arguments.len())?;
    with_native_state(compiler, runtime, |runtime| {
        // SAFETY: the registered runtime, live for the body; no reference
        // to it is live here.
        unsafe {
            invoke_function(
                function,
                native,
                runtime,
                interpreter,
                environment,
                arguments,
            )
        }
    })
}

/// # Safety
///
/// RUNTIME is live, with no reference made from it live in the caller.
#[inline]
unsafe fn invoke_function(
    function: NativeFunction,
    native: NativeFunctionRef,
    runtime: *mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    arguments: &[Value],
) -> Result<Value, LispError> {
    if !function.dynamic {
        // SAFETY: the caller's; the call's record is made from this
        // reference, so everything under it is its child.
        return unsafe { &mut *runtime }.invoke(
            interpreter,
            environment,
            function.target,
            function.convention,
            arguments,
        );
    }
    // SAFETY: the caller's.
    unsafe {
        invoke_dynamic_function(
            function,
            native,
            runtime,
            interpreter,
            environment,
            arguments,
        )
    }
}

/// `invoke_function' for a function compiled with dynamic binding.  The
/// bindings and their undoing run watchers, Lisp: the runtime is reached
/// through RUNTIME for the call alone.
///
/// # Safety
///
/// As `invoke_function's.
#[inline(never)]
unsafe fn invoke_dynamic_function(
    function: NativeFunction,
    native: NativeFunctionRef,
    runtime: *mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    arguments: &[Value],
) -> Result<Value, LispError> {
    // eval.c:funcall_lambda owns the calling convention for Lisp/d native
    // functions.  It binds the recorded lambda list dynamically and enters
    // the generated function through its zero-argument machine entry.
    let lambda_list = native.lambda_list();
    let parameters = lambda_list.to_vec()?;
    let mut argument_index = 0;
    let mut optional = false;
    let mut rest = false;
    let mut previous_rest = false;
    // The depth before the first parameter's binding, funcall_lambda's
    // `count'.
    let mut outermost = None;
    let setup = (|| -> Result<(), LispError> {
        for parameter in parameters {
            let parameter = crate::lisp::primitives::symbol_with_pos_parts(interpreter, &parameter)
                .map(|(symbol, _)| symbol)
                .unwrap_or(parameter);
            // The parameter symbol itself (an uninterned one among them):
            // funcall_lambda's specbind of the lambda list's symbol.
            let symbol = match parameter.kind() {
                Kind::Symbol(symbol) => symbol,
                Kind::Nil => crate::lisp::types::symbols::builtin_boolean(false),
                Kind::T => crate::lisp::types::symbols::builtin_boolean(true),
                _ => return Err(invalid_function(Value::NativeFunction(native))),
            };
            // funcall_lambda's EQ (next, Qand_rest) and EQ (next,
            // Qand_optional).
            if symbol.is(cached_symbol!("&rest")) {
                if rest || previous_rest {
                    return Err(invalid_function(Value::NativeFunction(native)));
                }
                rest = true;
                previous_rest = true;
            } else if symbol.is(cached_symbol!("&optional")) {
                if optional || rest || previous_rest {
                    return Err(invalid_function(Value::NativeFunction(native)));
                }
                optional = true;
            } else {
                let value = if rest {
                    let value = Value::list(
                        arguments
                            .get(argument_index..)
                            .unwrap_or_default()
                            .iter()
                            .cloned(),
                    );
                    argument_index = arguments.len();
                    value
                } else if let Some(value) = arguments.get(argument_index) {
                    argument_index += 1;
                    *value
                } else if optional {
                    Value::Nil
                } else {
                    return Err(wrong_number_of_arguments(native, arguments.len()));
                };
                let count = interpreter.bind_special_symbol(&symbol, value, environment)?;
                outermost.get_or_insert(count);
                previous_rest = false;
            }
        }
        if previous_rest {
            return Err(invalid_function(Value::NativeFunction(native)));
        }
        if argument_index < arguments.len() {
            return Err(wrong_number_of_arguments(native, arguments.len()));
        }
        Ok(())
    })();

    let result = match setup {
        // SAFETY: as `invoke_function's call.
        Ok(()) => unsafe { &mut *runtime }.invoke(
            interpreter,
            environment,
            function.target,
            NativeCallingConvention::Fixed,
            &[],
        ),
        Err(error) => Err(error),
    };
    // funcall_lambda's `unbind_to (count, val)': the parameters unbound
    // innermost first.  Their watchers are Lisp that can collect while the
    // call's signal is on its way out, so it is a root while one runs, as
    // GNU's signal data is the handler's and the signalling frames' during
    // unbind_to (`unbind_to_carrying').
    let unbound = match outermost {
        Some(count) => interpreter.restore_special_binding_carrying(count, &result, environment),
        None => Ok(()),
    };
    match result {
        Ok(value) => unbound.map(|()| value),
        Err(error) => Err(error),
    }
}

fn invalid_function(function: Value) -> LispError {
    LispError::SignalValue(Value::list([Value::symbol("invalid-function"), function]))
}

fn check_arity(
    native: NativeFunctionRef,
    function: NativeFunction,
    count: usize,
) -> Result<(), LispError> {
    if count < function.min_args || function.max_args.is_some_and(|maximum| count > maximum) {
        return Err(wrong_number_of_arguments(native, count));
    }
    Ok(())
}

/// funcall_subr's and funcall_lambda's signal for NATIVE called with
/// COUNT arguments: the function object itself, `#<subr NAME>'.
#[cold]
#[inline(never)]
fn wrong_number_of_arguments(native: NativeFunctionRef, count: usize) -> LispError {
    LispError::SignalValue(Value::list([
        Value::symbol("wrong-number-of-arguments"),
        Value::NativeFunction(native),
        Value::Integer(count as i64),
    ]))
}

fn descriptor(function: NativeFunctionRef) -> NativeFunction {
    let dynamic = function.is_dynamic();
    let maximum = function.max_args_word();
    let (convention, max_args) = if maximum < 0 {
        (
            if dynamic {
                NativeCallingConvention::Fixed
            } else {
                NativeCallingConvention::Many
            },
            None,
        )
    } else {
        native_function_signature(dynamic, maximum as usize)
    };
    NativeFunction {
        target: function.target(),
        convention,
        min_args: function.min_args() as usize,
        max_args,
        dynamic,
    }
}

pub(crate) fn function_target(
    function: NativeFunctionRef,
) -> (*mut c_void, NativeCallingConvention) {
    let descriptor = descriptor(function);
    (descriptor.target.cast_mut(), descriptor.convention)
}

/// pdumper.c:dump_do_dump_relocation's `installation_state': whether the
/// preloaded units are found where an installed Emacs keeps them (the
/// car of each unit's file pair) or where the build left them (the cdr),
/// decided once by the first unit.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum InstallationState {
    #[default]
    Unknown,
    LocalBuild,
    Installed,
}

fn dump_load_error(message: String) -> LispError {
    LispError::Signal(message)
}

/// pdumper.c:dump_do_dump_relocation for RELOC_NATIVE_COMP_UNIT, then
/// comp.c:load_comp_unit with `loading_dump' true: the unit's file
/// resolved against the executable's directory, the shared object
/// opened, the runtime pointers linked, the data relocations filled from
/// the dumped data vectors (no serialized object is read again, no
/// top-level code runs), the unit registered.
pub(super) fn load_dumped_unit(
    runtime: &mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    unit: NativeUnitRef,
    execdir: &str,
    installation_state: &mut InstallationState,
) -> Result<(), LispError> {
    let unit_value = Value::NativeCompUnit(unit);
    let file = unit.field(0);
    let lambda_guard = crate::lisp::json::make_hash_table(interpreter, "eq", Vec::new());
    unit.set_field(2, lambda_guard);
    if let Some(text) = string_like(&file).map(|string| string.text) {
        return Err(dump_load_error(format!(
            "trying to load incoherent dumped eln file {text}"
        )));
    }
    let Kind::Cons(_) = file.kind() else {
        return Err(dump_load_error(
            "incoherent compilation unit for dump was dumped".into(),
        ));
    };
    let relative = |value: Value| -> Result<String, LispError> {
        string_like(&value)
            .map(|string| string.text)
            .ok_or_else(|| {
                dump_load_error("incoherent compilation unit for dump was dumped".into())
            })
    };
    let cu_file1 = relative(file.car()?)?;
    let cu_file2 = relative(file.cdr()?)?;
    // Check just once if this is a local build or Emacs was installed.
    let eln_fname = if *installation_state == InstallationState::Unknown {
        let installed = format!("{execdir}{cu_file1}");
        let eln_fname = if crate::file_system::file_exists(&installed) {
            *installation_state = InstallationState::Installed;
            installed
        } else {
            *installation_state = InstallationState::LocalBuild;
            format!("{execdir}{cu_file2}")
        };
        fixup_eln_load_path(interpreter, environment, &eln_fname)?;
        eln_fname
    } else if *installation_state == InstallationState::Installed {
        format!("{execdir}{cu_file1}")
    } else {
        format!("{execdir}{cu_file2}")
    };
    let eln_file = Value::string(&eln_fname);
    unit.set_field(0, eln_file);
    let library = match unsafe { Library::new(Path::new(&eln_fname)) } {
        Ok(library) => library,
        Err(error) => {
            crate::errprintln!("Error using execdir {execdir}:");
            return Err(dump_load_error(error.to_string()));
        }
    };

    // load_comp_unit (comp_u, true, false).
    let saved_unit = unsafe { data_symbol::<NativeWord>(&library, COMP_UNIT_SYM) }
        .map_err(|_| inconsistent(&eln_file))?;
    if saved_unit.is_null() {
        return Err(inconsistent(&eln_file));
    }
    // eassert (!(loading_dump && comp_u->loaded_once)): a unit the process
    // already holds cannot be the one the image describes.
    if unsafe { std::ptr::read(saved_unit) } != 0 {
        return Err(dump_load_error(format!(
            "dumped compilation unit {eln_fname} is already loaded in this process"
        )));
    }
    let unit_word = unit_value.word();
    unsafe { std::ptr::write(saved_unit, unit_word) };
    let mut saved_unit_rollback = SavedUnitRollback::new(saved_unit);
    for symbol in [
        CURRENT_THREAD_RELOC_SYM,
        F_SYMBOLS_WITH_POS_ENABLED_RELOC_SYM,
        PURE_RELOC_SYM,
        DATA_RELOC_SYM,
        DATA_RELOC_IMPURE_SYM,
        DATA_RELOC_EPHEMERAL_SYM,
        FUNC_LINK_TABLE_SYM,
    ] {
        let pointer =
            unsafe { data_symbol::<u8>(&library, symbol) }.map_err(|_| inconsistent(&eln_file))?;
        if pointer.is_null() {
            return Err(inconsistent(&eln_file));
        }
    }
    unsafe { function_symbol(&library, TOP_LEVEL_RUN_SYM) }.map_err(|_| inconsistent(&eln_file))?;
    let abi_hash = unsafe {
        read_static_object(
            &library,
            &eln_file,
            LINK_TABLE_HASH_SYM,
            interpreter,
            environment,
        )?
    };
    let expected_hash = interpreter
        .symbol_value_key(cached_symbol!("comp-abi-hash"))
        .unwrap_or(Value::Nil);
    if !super::lisp::call_c_primitive(
        interpreter,
        environment,
        "string-equal",
        &[abi_hash, expected_hash],
    )?
    .is_truthy()
    {
        return Err(inconsistent(&eln_file));
    }
    unsafe {
        initialize_pointer(
            &library,
            CURRENT_THREAD_RELOC_SYM,
            runtime.current_thread_relocation(),
        )
        .map_err(|_| inconsistent(&eln_file))?;
        initialize_pointer(
            &library,
            F_SYMBOLS_WITH_POS_ENABLED_RELOC_SYM,
            interpreter.symbols_with_positions_relocation(),
        )
        .map_err(|_| inconsistent(&eln_file))?;
        initialize_pointer(&library, PURE_RELOC_SYM, runtime.pure_relocation())
            .map_err(|_| inconsistent(&eln_file))?;
        initialize_pointer(&library, FUNC_LINK_TABLE_SYM, runtime.function_link_table())
            .map_err(|_| inconsistent(&eln_file))?;
    }
    // Imported data: the dumped data_vec and data_impure_vec, not the
    // serialized objects (`if (!loading_dump)' skips load_static_obj).
    let data_values = vector_values(&unit.field(5))?;
    let impure_values = vector_values(&unit.field(6))?;
    unsafe { fill_relocations(&library, DATA_RELOC_SYM, runtime, &data_values)? };
    let impure_relocations =
        unsafe { fill_relocations(&library, DATA_RELOC_IMPURE_SYM, runtime, &impure_values)? };
    unit.install_library(library, impure_relocations);
    saved_unit_rollback.disarm();
    // comp.c:register_native_comp_unit.
    let loaded_units = interpreter
        .symbol_value_key(cached_symbol!("comp-loaded-comp-units-h"))
        .unwrap_or(Value::Nil);
    super::lisp::call_c_primitive(
        interpreter,
        environment,
        "puthash",
        &[eln_file, unit_value, loaded_units],
    )?;
    Ok(())
}

/// comp.c:fixup_eln_load_path: the system eln-cache directory, the last
/// entry of `native-comp-eln-load-path', is the directory one level (two
/// for a preloaded unit) above the unit's own.
fn fixup_eln_load_path(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    eln_filename: &str,
) -> Result<(), LispError> {
    let load_path = interpreter
        .symbol_value_key(cached_symbol!("native-comp-eln-load-path"))
        .unwrap_or(Value::Nil);
    let mut last_cell = Value::Nil;
    let mut tail = load_path;
    while let Kind::Cons(_) = tail.kind() {
        last_cell = tail;
        tail = tail.cdr()?;
    }
    fn directory(
        interpreter: &mut Interpreter,
        environment: &mut Env,
        value: &Value,
    ) -> Result<Value, LispError> {
        super::lisp::call_c_primitive(
            interpreter,
            environment,
            "file-name-directory",
            std::slice::from_ref(value),
        )
    }
    let mut eln_cache_sys = directory(interpreter, environment, &Value::string(eln_filename))?;
    let preloaded =
        string_like(&eln_cache_sys).is_some_and(|string| string.text.ends_with("/preloaded/"));
    // One or two directories up...
    for _ in 0..if preloaded { 2 } else { 1 } {
        let shorter = super::lisp::call_c_primitive(
            interpreter,
            environment,
            "substring-no-properties",
            &[eln_cache_sys, Value::Nil, Value::Integer(-1)],
        )?;
        eln_cache_sys = directory(interpreter, environment, &shorter)?;
    }
    if let Kind::Cons(_) = last_cell.kind() {
        last_cell.set_car(eln_cache_sys)?;
    }
    Ok(())
}

/// The names the portable dumper keeps for a native function: GNU's
/// Lisp_Subr.symbol_name and native_c_name, both C strings.
pub(crate) struct DumpedNativeFunction {
    pub(crate) function: NativeFunctionRef,
}

/// pdumper.c:dump_do_dump_relocation for RELOC_NATIVE_SUBR: the function
/// pointer resolved by its C name in the unit's shared object; an
/// anonymous lambda additionally replaces its `lambda-fixup' impure
/// relocation and enters the unit's GC guard.
pub(super) fn resolve_dumped_function(
    runtime: &mut NativeRuntime,
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: &DumpedNativeFunction,
) -> Result<(), LispError> {
    let function = function.function;
    let Kind::NativeCompUnit(unit) = function.unit().kind() else {
        return Err(dump_load_error(
            "dumped native function has no compilation unit".into(),
        ));
    };
    let unit_file = || {
        string_like(&unit.field(0))
            .map(|string| string.text)
            .unwrap_or_default()
    };
    let library = unit.library().ok_or_else(|| {
        dump_load_error(format!("NULL handle in compilation unit {}", unit_file()))
    })?;
    let c_name = function.c_name();
    // dynlib_sym (comp_u->handle, c_name): the name with its NUL, as the
    // record keeps it.
    let target = unsafe {
        library.get::<unsafe extern "C" fn()>(function.c_name_c_str().to_bytes_with_nul())
    }
    .map(|symbol| (*symbol as *const ()).cast::<c_void>())
    .map_err(|_| {
        dump_load_error(format!(
            "can't find function \"{c_name}\" in compilation unit {}",
            unit_file()
        ))
    })?;
    function.set_target(target);

    let lambda_guard = unit.field(2);
    // Fgethash (build_string (c_name), comp_u->lambda_c_name_idx_h, Qnil).
    let lambda_name_index = check_hash_table(&unit.field(3))?;
    let (_, slot) = hash_table_lookup(
        interpreter,
        lambda_name_index,
        &Value::string(c_name),
        environment,
    )?;
    let lambda_data_index = slot
        .and_then(|slot| lambda_name_index.entry(slot))
        .map_or(Value::Nil, |(_, value)| value);
    if lambda_data_index.is_truthy() {
        // This is an anonymous lambda.  We must fixup d_reloc_imp so the
        // lambda can be referenced by code.
        let index = usize::try_from(lambda_data_index.as_integer()?)
            .map_err(|_| super::lisp::native_ice("negative lambda relocation index"))?;
        if index >= unit.impure_relocation_count() {
            return Err(super::lisp::native_ice(
                "native lambda relocation index is out of range",
            ));
        }
        let current = runtime
            .decode_relocation(unsafe { std::ptr::read(unit.impure_relocations().add(index)) })?;
        if !current.is_key(cached_symbol!("lambda-fixup")) {
            return Err(super::lisp::native_ice(
                "dumped lambda relocation is not a lambda-fixup placeholder",
            ));
        }
        let subr = Value::NativeFunction(function);
        let word = runtime.encode_relocations(std::slice::from_ref(&subr))?[0];
        unsafe { std::ptr::write(unit.impure_relocations().add(index), word) };
        // Fputhash (tem, Qt, comp_u->lambda_gc_guard_h).
        hash_table_put(
            interpreter,
            check_hash_table(&lambda_guard)?,
            subr,
            Value::T,
            environment,
        )?;
    }
    Ok(())
}

/// comp.c:native_function_doc's lazy static-object load.  The returned
/// vector is installed in the compilation unit before its indexed element is
/// read, so every later request reuses the same Lisp object.
pub(crate) fn unit_documentation(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    unit: NativeUnitRef,
) -> Result<Value, LispError> {
    interpreter.with_lisp_stack_roots(&Value::NativeCompUnit(unit), |interpreter| {
        let library = unit
            .library()
            .ok_or_else(|| super::lisp::native_ice("native compilation unit is not loaded"))?;
        let file = unit.field(0);
        let docs = unsafe {
            read_static_object(&library, &file, TEXT_FDOC_SYM, interpreter, environment)?
        };
        if !is_vector_value(&docs) {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("native-lisp-file-inconsistent"),
                file,
                Value::string("missing documentation vector"),
            ])));
        }
        unit.set_field(4, docs);
        Ok(docs)
    })
}

pub(crate) fn direct_function(native: NativeFunctionRef) -> Option<DirectNativeFunction> {
    let function = descriptor(native);
    (!function.dynamic).then_some(DirectNativeFunction {
        target: function.target,
        convention: function.convention,
        min_args: function.min_args,
        max_args: function.max_args,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_unit_reloads_preserve_the_owning_runtime_until_its_shutdown() {
        // GNU has one editor per process. Emaxx's host can retain two editor
        // instances, but one dlopen image still has only one set of runtime
        // relocations. Reject a foreign live owner before top_level_run,
        // retaining the old loader registry's ownership contract.
        assert!(super::super::NativeCompilerState::available());
        let directory =
            std::env::temp_dir().join(format!("emaxx-native-unit-owner-{}", std::process::id()));
        std::fs::create_dir(&directory).expect("fresh native owner fixture directory");
        let source = directory.join("owner-worker.el");
        let eln = directory.join("owner-worker.eln");
        std::fs::write(&source,
            ";; -*- lexical-binding: t; -*-\n(defun runtime-unit-owner-worker (input) (garbage-collect) (+ input 41))\n"
        ).expect("write native owner worker");
        let mut first = crate::test_support::initialized_upstream_batch_interpreter();
        let mut first_env = Env::new();
        let function = crate::test_support::eval_lisp(&mut first, &mut first_env,
            &format!("(progn (require 'comp) (native-compile {:?} {:?}) (load {:?} nil t) (symbol-function 'runtime-unit-owner-worker))",
                source.display(), eln.display(), eln.display()))
            .expect("first editor compiles and loads its unit");
        let Kind::NativeFunction(native) = function.kind() else {
            panic!("worker must execute native code")
        };
        let Kind::NativeCompUnit(unit) = native.unit().kind() else {
            panic!("worker must own an actual native unit")
        };
        let mut roots = crate::lisp::alloc::RootedVec::new();
        roots.push(function);
        // Loading a second dump would independently reject its preloaded
        // ELNs before this control reaches the worker under examination.
        // A fresh C runtime already supplies the native ABI and loader; no
        // additional GNU Lisp is needed to load and call this simple unit.
        let mut second = Interpreter::new();
        second.set_global_binding_key(cached_symbol!("purify-flag"), Value::Nil);
        let mut second_env = Env::new();
        let outcome = crate::test_support::eval_lisp(
            &mut second,
            &mut second_env,
            &format!(
                "(condition-case data (progn (load {:?} nil t) 'accepted) (error (car data)))",
                eln.display()
            ),
        )
        .expect("foreign-owner load returns a Lisp outcome");
        assert_eq!(
            outcome,
            Value::symbol("native-lisp-file-inconsistent"),
            "a live unit cannot adopt the second editor's runtime"
        );
        assert_eq!(
            crate::test_support::eval_lisp(
                &mut second,
                &mut second_env,
                "(fboundp 'runtime-unit-owner-worker)"
            )
            .expect("check foreign publication"),
            Value::Nil
        );
        assert_eq!(
            crate::test_support::eval_lisp(
                &mut first,
                &mut first_env,
                &format!(
                    "(progn (load {:?} nil t) (runtime-unit-owner-worker 23))",
                    eln.display()
                )
            )
            .expect("original owner reloads and executes after collection"),
            Value::Integer(64)
        );
        assert!(unit.is_loaded());
        drop(first);
        assert!(
            !unit.is_loaded(),
            "host shutdown closes its live library reference"
        );
        assert_eq!(
            crate::test_support::eval_lisp(
                &mut second,
                &mut second_env,
                &format!(
                    "(progn (load {:?} nil t) (runtime-unit-owner-worker 79))",
                    eln.display()
                )
            )
            .expect("new editor loads the released image with its own relocations"),
            Value::Integer(120)
        );
        drop(second);
        drop(roots);
        std::fs::remove_dir_all(directory).expect("remove native owner fixture");
    }

    #[test]
    fn native_unit_relocations_decode_the_actual_allocation_without_a_registry() {
        let unit = NativeUnitRef::new();
        let value = Value::NativeCompUnit(unit);
        let mut runtime = NativeRuntime::default();
        let words = runtime
            .encode_relocations(&[value])
            .expect("encode actual unit");
        assert_eq!(words, [value.word()]);
        assert!(
            runtime
                .decode_relocation(words[0])
                .expect("decode actual unit")
                .eq_value(value)
        );
        unit.set_field(0, Value::string("changed-unit-file"));
        let decoded = runtime
            .decode_relocation(words[0])
            .expect("decode after field store");
        let Kind::NativeCompUnit(same) = decoded.kind() else {
            panic!("native unit kind")
        };
        assert!(same.ptr_eq(&unit));
        assert_eq!(
            same.field(0).as_string().expect("current unit file"),
            "changed-unit-file"
        );
    }

    #[test]
    fn native_subr_calls_read_actual_target_and_arity_fields() {
        extern "C" fn first(left: NativeWord, _right: NativeWord) -> NativeWord {
            left
        }
        extern "C" fn second(_left: NativeWord, right: NativeWord) -> NativeWord {
            right
        }
        let native = NativeFunctionRef::new(NativeFunctionSpec {
            target: first as *const c_void,
            min_args: 1,
            max_args: 2,
            name: CString::new("native-direct-fields").expect("NUL-free fixture name"),
            c_name: CString::new("Fnative_direct_fields_37").expect("NUL-free fixture C name"),
            doc: 0,
            fields: [Value::Nil; 5],
        });
        let value = Value::NativeFunction(native);
        let mut roots = crate::lisp::alloc::RootedVec::new();
        roots.push(value);
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let compiler = SharedCompiler::default();
        let mut runtime = NativeRuntime::default();
        let words = runtime
            .encode_relocations(&[value])
            .expect("encode actual subr");
        assert_eq!(words, [value.word()]);
        assert!(
            runtime
                .decode_relocation(words[0])
                .expect("actual subr relocation")
                .eq_value(value)
        );
        let arguments = [Value::Integer(23), Value::Integer(79)];
        for (target, expected) in [
            (first as *const c_void, arguments[0]),
            (second as *const c_void, arguments[1]),
        ] {
            native.set_target(target);
            assert_eq!(
                call_function(
                    &compiler,
                    &mut runtime,
                    &mut interpreter,
                    &mut environment,
                    native,
                    &arguments
                )
                .expect("native call reads its current target"),
                expected
            );
            assert_eq!(
                direct_function(native)
                    .expect("non-dynamic native descriptor")
                    .target,
                target
            );
        }
        native.set_arity(2, 2);
        let error = call_function(
            &compiler,
            &mut runtime,
            &mut interpreter,
            &mut environment,
            native,
            &arguments[..1],
        )
        .expect_err("one argument of two must signal");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-number-of-arguments"),
                Value::NativeFunction(native),
                Value::Integer(1),
            ]),
            "funcall_subr reports the native function object"
        );
        assert_eq!(
            direct_function(native)
                .expect("non-dynamic native descriptor")
                .min_args,
            2
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
    }

    #[test]
    fn finite_native_nadic_signature_matches_funcall_subr() {
        let (convention, maximum) = native_function_signature(false, 8);
        assert!(matches!(convention, NativeCallingConvention::Fixed));
        assert_eq!(maximum, Some(8));

        let (convention, maximum) = native_function_signature(false, 9);
        assert!(matches!(convention, NativeCallingConvention::Many));
        assert_eq!(maximum, None);

        let (convention, maximum) = native_function_signature(true, 9);
        assert!(matches!(convention, NativeCallingConvention::Fixed));
        assert_eq!(maximum, Some(9));
    }
}
