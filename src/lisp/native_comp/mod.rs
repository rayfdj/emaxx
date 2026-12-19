//! Native Lisp compiler backend.
//!
//! GNU's `comp.el` remains the frontend and owns byte compilation, LIMPLE,
//! optimization, and relocation classification.  This module owns the same
//! backend boundary as GNU's `comp.c`: libgccjit code generation, `.eln`
//! artifacts, relocation, loading, and native subroutine lifetime.

pub(crate) mod abi;
mod backend;
mod gccjit;
// One generated table per supported target.  Each is the pinned GNU
// reference build's C subroutine registration order for that target and
// carries the configuration strings that feed comp.c:hash_native_abi.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[path = "generated_native_subrs_aarch64_apple_darwin.rs"]
mod generated_native_subrs;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "generated_native_subrs_x86_64_unknown_linux_gnu.rs"]
mod generated_native_subrs;
mod lisp;
mod loader;
mod runtime;
mod state;

pub(crate) use loader::{
    DumpedNativeFunction, RegistrationKind, UnitLibrary, open_unit, open_unit_library,
    unit_load_failed,
};
pub(crate) use runtime::with_thread_suspended;
pub(crate) use runtime::{
    MEMORY_FULL_CONS_THRESHOLD, active_collection_cannot_be_due, bump_consing_until_gc,
    collection_cannot_be_due, current_runtime, decode_active_backtrace_arguments,
    garbage_collection_maybe_due, gc_tuning, lower_consing_until_gc, maybe_gc,
    native_calls_are_all, note_lisp_allocation, note_lisp_deallocation,
};
pub(crate) use runtime::{NativeHandlerRecord, NativeHandlers};
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) use runtime::{NativeRuntime, NestedCall};
pub(crate) use runtime::{
    hash_table_compare_eql, hash_table_compare_equal, hash_table_compare_user, hash_table_hash_eq,
    hash_table_hash_eql, hash_table_hash_equal, hash_table_hash_user,
};
#[cfg(test)]
pub(crate) use runtime::{invoke_suspension_companion, invoke_suspension_probe};
pub(crate) use state::NativeCompilerState;

use crate::lisp::eval::Interpreter;
use crate::lisp::types::{Env, Kind, LispError, Value};

pub(crate) fn initialize_runtime(interpreter: &mut Interpreter) {
    let subrs = abi::native_subrs();
    let mut signatures = String::new();
    for subr in subrs {
        let maximum = match subr.max_args() {
            abi::NativeMaxArgs::Fixed(maximum) => maximum.to_string(),
            abi::NativeMaxArgs::Many => "many".to_string(),
            abi::NativeMaxArgs::Unevalled => "unevalled".to_string(),
        };
        signatures.push_str(subr.name);
        signatures.push('(');
        signatures.push_str(&subr.min_args.to_string());
        signatures.push_str(" . ");
        signatures.push_str(&maximum);
        signatures.push(')');
    }
    let identity = format!(
        "{}{}{}{}{}",
        generated_native_subrs::NATIVE_ABI_VERSION,
        crate::lisp::primitives::emacs_version_value(),
        generated_native_subrs::NATIVE_ABI_SYSTEM_CONFIGURATION,
        generated_native_subrs::NATIVE_ABI_SYSTEM_CONFIGURATION_OPTIONS,
        signatures,
    );
    let abi_hash = crate::lisp::md5::md5_hex(identity.as_bytes())[..8].to_string();
    let version_directory = format!(
        "{}-{abi_hash}",
        crate::lisp::primitives::emacs_version_value()
    );
    interpreter.define_special_variable(
        "comp-subr-list",
        Value::list(
            subrs
                .iter()
                .map(|subr| Value::BuiltinFunc(abi::BuiltinRef::from_subr(subr))),
        ),
    );
    interpreter.define_special_variable("comp-abi-hash", Value::string(&abi_hash));
    interpreter
        .define_special_variable("comp-native-version-dir", Value::string(&version_directory));
    for (name, test) in [
        ("comp-deferred-pending-h", "eq"),
        ("comp-eln-to-el-h", "equal"),
        ("comp-installed-trampolines-h", "eql"),
        ("comp-no-native-file-h", "equal"),
        ("comp-loaded-comp-units-h", "equal"),
        ("comp-subr-arities-h", "equal"),
    ] {
        let table = crate::lisp::json::make_hash_table(interpreter, test, Vec::new());
        if name == "comp-loaded-comp-units-h" {
            let Kind::HashTable(table) = table.kind() else {
                unreachable!("native compiler hash tables use hash-table allocations")
            };
            // comp.c:5926 uses `:weakness value'.  This is observable through
            // hash-table-weakness and controls whether compilation units keep
            // their Lisp values alive.
            table.set_weakness(2);
        }
        interpreter.define_special_variable(name, table);
    }
    interpreter.define_special_variable(
        "native-comp-eln-load-path",
        Value::list([Value::string("../native-lisp/")]),
    );
    // comp.c leaves this nil.  GNU's unchanged loadup.el enables it at the
    // portable-dump boundary once compiler bootstrap has completed.
    interpreter.define_special_variable("native-comp-enable-subr-trampolines", Value::Nil);
}

pub(crate) fn load(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    filename: &Value,
    library: UnitLibrary,
    candidate_unit: &Value,
    late: bool,
) -> Result<Value, LispError> {
    let library = match loader::load_active(
        interpreter,
        environment,
        filename,
        library,
        candidate_unit,
        late,
    ) {
        Ok(result) => return result,
        Err(library) => library,
    };
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    let result = state.load(
        interpreter,
        environment,
        filename,
        library,
        candidate_unit,
        late,
    );
    interpreter.native_compiler = state;
    result
}

#[inline]
pub(crate) fn call_function(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: crate::lisp::types::NativeFunctionRef,
    arguments: &[Value],
) -> Result<Value, LispError> {
    call_function_inline(interpreter, environment, function, arguments)
}

/// `call_function', inline in its caller: the usual callee's call made
/// there (`call_fixed_function'), the general entry out of line.
#[inline(always)]
pub(crate) fn call_function_inline(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: crate::lisp::types::NativeFunctionRef,
    arguments: &[Value],
) -> Result<Value, LispError> {
    if let Some(result) = loader::call_fixed_function(interpreter, environment, function, arguments)
    {
        return result;
    }
    call_function_general(interpreter, environment, function, arguments)
}

/// `call_function_inline' for a function that takes its arguments as a
/// vector (MANY), called with the COUNT arguments its caller holds at
/// ADDRESS in an array of its own (eval_sub's `vals'): the register call
/// with that array, or the general entry with its copy of them.
///
/// # Safety
///
/// ADDRESS addresses COUNT initialized arguments that the callee may read
/// and write until the call returns, no reference to them being used
/// meanwhile.
#[inline(always)]
pub(crate) unsafe fn call_function_vector(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: crate::lisp::types::NativeFunctionRef,
    (count, address): (usize, *mut Value),
) -> Result<Value, LispError> {
    // SAFETY: the caller's.
    if let Some(result) =
        unsafe { loader::call_many_vector(interpreter, environment, function, (count, address)) }
    {
        return result;
    }
    // SAFETY: the caller's: COUNT initialized arguments, which the general
    // entry copies.
    let arguments = unsafe { std::slice::from_raw_parts(address, count) };
    call_function_general(interpreter, environment, function, arguments)
}

#[inline(never)]
fn call_function_general(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: crate::lisp::types::NativeFunctionRef,
    arguments: &[Value],
) -> Result<Value, LispError> {
    if let Some(result) =
        loader::call_active_function(interpreter, environment, function, arguments)
    {
        return result;
    }
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    let result = state.call_function(interpreter, environment, function, arguments);
    interpreter.native_compiler = state;
    result
}

pub(crate) fn function_documentation(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    function: crate::lisp::types::NativeFunctionRef,
) -> Result<Value, LispError> {
    let index = usize::try_from(function.doc_index())
        .map_err(|_| lisp::native_ice("negative native documentation index"))?;
    let Kind::NativeCompUnit(unit) = function.unit().kind() else {
        return Err(lisp::native_ice("native function has no compilation unit"));
    };
    let docs = unit.field(4);
    let docs = if docs.is_nil() {
        loader::unit_documentation(interpreter, environment, unit)?
    } else {
        docs
    };
    let docs = crate::lisp::primitives::vector_items(&docs)
        .map_err(|_| lisp::native_ice("native compilation unit documentation is not a vector"))?;
    docs.get(index)
        .cloned()
        .ok_or_else(|| lisp::native_ice("native documentation index is out of range"))
}

/// pdumper.c:pdumper_load's late and very-late relocation phases for the
/// native compilation units and native functions of a loaded image.
pub(crate) fn load_dumped_code(
    interpreter: &mut Interpreter,
    units: &[crate::lisp::types::NativeUnitRef],
    functions: &[loader::DumpedNativeFunction],
) -> Result<(), LispError> {
    let mut environment = Env::new();
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    let result = state.load_dumped_code(interpreter, &mut environment, units, functions);
    interpreter.native_compiler = state;
    result
}

pub(crate) fn register(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    arguments: &[Value],
    kind: RegistrationKind,
) -> Result<Value, LispError> {
    if let Some(result) = loader::register_active(interpreter, environment, arguments, kind) {
        return result;
    }
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    let result = state.register(interpreter, environment, arguments, kind);
    interpreter.native_compiler = state;
    result
}

pub(crate) fn subroutine_index(name: &str) -> Option<usize> {
    abi::native_subrs()
        .iter()
        .position(|subroutine| subroutine.name == name)
}

pub(crate) fn install_trampoline(
    interpreter: &mut Interpreter,
    subroutine_index: usize,
    function: crate::lisp::types::NativeFunctionRef,
) -> Result<(), LispError> {
    if let Some(result) = runtime::with_current_runtime(|runtime| {
        runtime.install_trampoline(subroutine_index, function.target().cast_mut())
    }) {
        return result.map_err(|error| lisp::native_ice(&error));
    }
    interpreter
        .native_compiler
        .install_trampoline(subroutine_index, function)
}

pub(crate) fn call_lisp(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    name: &str,
    arguments: &[Value],
) -> Result<Value, LispError> {
    lisp::call(interpreter, environment, name, arguments)
}

pub(crate) fn call_c_primitive(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    name: &str,
    arguments: &[Value],
) -> Result<Value, LispError> {
    lisp::call_c_primitive(interpreter, environment, name, arguments)
}

pub(crate) fn garbage_collection_finished(
    interpreter: &mut Interpreter,
    live_bytes: usize,
    threshold: i64,
    percentage: Option<f64>,
) {
    if runtime::with_current_runtime(|runtime| {
        runtime.garbage_collection_finished(live_bytes, threshold, percentage);
    })
    .is_some()
    {
        return;
    }
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    state.garbage_collection_finished(live_bytes, threshold, percentage);
    interpreter.native_compiler = state;
}

/// alloc.c:garbage_collect for the ordinary interpreter: the native heap's
/// collection, the live census that GNU's mark phase produces, the counter
/// reset, then `post-gc-hook' (safe_run_hooks: an error there is not the
/// caller's).  None of it happens while `garbage-collect' is inhibited.
pub(crate) fn garbage_collect_now(
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<Option<crate::lisp::eval::LiveObjectCensus>, LispError> {
    garbage_collect_now_impl(interpreter, environment, false)
}

/// alloc.c:Fgarbage_collect's temporary `symbols-with-pos-enabled' binding
/// surrounds garbage_collect, including finalizers and post-GC hooks. Restore
/// the caller's binding after the complete collection before returning gcstat.
pub(crate) fn garbage_collect_now_with_symbols_disabled(
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<Option<crate::lisp::eval::LiveObjectCensus>, LispError> {
    garbage_collect_now_impl(interpreter, environment, true)
}

fn garbage_collect_now_impl(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    symbols_with_pos_disabled: bool,
) -> Result<Option<crate::lisp::eval::LiveObjectCensus>, LispError> {
    if interpreter.garbage_collection_is_inhibited() {
        return Ok(None);
    }
    // alloc.c:garbage_collect: the stack top is taken at the collection's
    // entry (`flush_stack_call_func'), so the collector's own frames --
    // this one holds several hundred bytes of locals, and a slot it has
    // not written yet may still carry a word an earlier, deeper call left
    // -- lie below the scanned region.  The inner marker inside the
    // runtime's entry keeps this top.
    crate::lisp::alloc::flush_stack_call_func(|| {
        garbage_collect_now_below_top(interpreter, environment, symbols_with_pos_disabled)
    })
}

#[inline(never)]
fn garbage_collect_now_below_top(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    symbols_with_pos_disabled: bool,
) -> Result<Option<crate::lisp::eval::LiveObjectCensus>, LispError> {
    let symbols_with_pos_restore = if symbols_with_pos_disabled {
        Some(interpreter.bind_special_dynamic(
            "symbols-with-pos-enabled",
            Value::Nil,
            environment,
        )?)
    } else {
        None
    };
    // alloc.c:garbage_collect: "Record this function, so it appears on
    // the profiler's backtraces."
    let gc_frame = interpreter.push_automatic_gc_frame();
    // "Don't keep undo information around forever.  Do this early on, so
    // it is no problem if the user quits."
    if let Err(error) = interpreter.compact_buffers(environment) {
        interpreter.truncate_backtrace_frames(gc_frame);
        if let Some(restore) = symbols_with_pos_restore {
            interpreter.restore_special_binding_with_error(restore, &error, environment)?;
        }
        return Err(error);
    }
    let tot_before = crate::lisp::primitives::profiler::collection_tot_before();
    let started = std::time::Instant::now();
    begin_garbage_collection(interpreter, environment);
    interpreter.truncate_backtrace_frames(gc_frame);
    let result = finish_garbage_collection(interpreter, environment, started, tot_before).map(Some);
    if let Some(restore) = symbols_with_pos_restore {
        // unbind_to (count, val): an exit (a throw out of post-gc-hook or
        // a finalizer) is a root while the unbinding runs, taken out of
        // the result so that the census stays where it was put.
        if let Err(error) = result {
            interpreter.restore_special_binding_with_error(restore, &error, environment)?;
            return Err(error);
        }
        interpreter.restore_special_dynamic(restore, environment)?;
    }
    result
}

/// alloc.c:garbage_collect after marking/sweeping. Both automatic native
/// collections and explicit/interpreted collections must run this same tail.
/// Reset the allocation allowance before finalizers can allocate or collect;
/// report the completed collection before invoking the inhibited post-GC hook.
pub(super) fn finish_garbage_collection(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    started: std::time::Instant,
    tot_before: Option<usize>,
) -> Result<crate::lisp::eval::LiveObjectCensus, LispError> {
    let census = interpreter.live_object_census();
    let tot_after = census.total_bytes_of_live_objects();
    crate::lisp::primitives::profiler::note_live_bytes(tot_after);
    let (threshold, percentage) = gc_tuning(interpreter);
    garbage_collection_finished(interpreter, tot_after, threshold, percentage);
    interpreter.run_doomed_finalizers(environment)?;
    interpreter.note_collection_done(started.elapsed());
    // "Collect profiling data."
    crate::lisp::primitives::profiler::probe_collection(tot_before, tot_after);
    // GNU inhibits collection, including explicit garbage-collect, for the
    // hook's dynamic extent. Hook errors follow the existing safe-run path.
    if interpreter
        .symbol_value_key(cached_symbol!("post-gc-hook"))
        .is_some_and(|hook| hook.is_truthy())
    {
        interpreter.inhibit_garbage_collection();
        let result = crate::lisp::primitives::safe_run_hooks(
            interpreter,
            &cached_symbol!("post-gc-hook").symbol(),
            environment,
        );
        interpreter.allow_garbage_collection();
        result?;
    }
    Ok(census)
}

pub(crate) fn begin_garbage_collection(interpreter: &mut Interpreter, environment: &Env) {
    if runtime::with_current_runtime(|runtime| {
        runtime.begin_garbage_collection(interpreter, environment)
    })
    .is_some()
    {
        return;
    }
    let mut state = std::mem::take(&mut interpreter.native_compiler);
    state.begin_garbage_collection(interpreter, environment);
    interpreter.native_compiler = state;
}
