//! GNU-compatible one-word values at the generated-code boundary.
//!
//! Every Lisp value is the interpreter's canonical word. Generated code and
//! Rust primitives share the same mutable object fields and GC graph.

mod suspension;
pub(crate) use suspension::with_thread_suspended;
#[cfg(test)]
pub(crate) use suspension::{invoke_suspension_companion, invoke_suspension_probe};

use super::abi::{
    HANDLER_JMP_OFFSET, HANDLER_NEXT_OFFSET, HANDLER_SIZE, HANDLER_VALUE_OFFSET, SYS_JMP_BUF_SIZE,
    THREAD_HANDLERLIST_OFFSET, THREAD_STATE_SIZE,
};
use super::generated_native_subrs::{
    SAREF, SASET, SAUTOLOAD_DO_LOAD, SCAR, SCDR, SCHAR_TABLE_EXTRA_SLOT, SFBOUNDP, SFUNCALL,
    SLENGTH, SNREVERSE, SSYMBOL_FUNCTION, SSYMBOL_VALUE, STYPE_OF,
};
use crate::lisp::eval::UnwindAction;
use crate::lisp::primitives::{predicates, wrong_type_argument};
#[cfg(test)]
use crate::lisp::types::SharedCons;
use crate::lisp::types::{ConsCell, Kind, LispErrorKind, SymbolName, Value};
use crate::lisp::{
    eval::Interpreter,
    types::{Env, LispError},
};
use std::cell::{Cell, UnsafeCell};
use std::ffi::c_void;
use std::marker::PhantomData;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::mem::{ManuallyDrop, MaybeUninit};
use std::sync::atomic::{AtomicPtr, Ordering};

pub(crate) type NativeWord = usize;

#[inline]
fn native_boolean(value: bool) -> NativeWord {
    if value {
        Value::T.word()
    } else {
        Value::Nil.word()
    }
}

#[inline(always)]
fn native_type_symbol_word(index: usize) -> NativeWord {
    // These are references to the actual interned symbols, like GNU's
    // Qsymbol/Qinteger constants, rather than separate native identities.
    let symbol = match index {
        NATIVE_TYPE_SYMBOL => symbol_key!("symbol"),
        NATIVE_TYPE_INTEGER => symbol_key!("integer"),
        NATIVE_TYPE_STRING => symbol_key!("string"),
        NATIVE_TYPE_CONS => symbol_key!("cons"),
        NATIVE_TYPE_FLOAT => symbol_key!("float"),
        _ => unreachable!("a scalar type has one of the declared symbols"),
    };
    symbol.with(|symbol| Value::Symbol(*symbol).word())
}

#[derive(Clone, Copy)]
pub(crate) enum NativeCallingConvention {
    Fixed,
    Many,
}

/// lisp.h:Lisp_Subr's `function' union: the one address of a function of
/// the machine-word ABI, read as the member for a call's convention and
/// count, as eval.c:funcall_subr reads `a0'..`a8' and `aMANY'.  The
/// address is the word comp.c's dynlib_sym or defsubr stores; which
/// member it is a function of is the caller's to say (`call_word_target').
#[repr(C)]
#[derive(Clone, Copy)]
union SubrFunction {
    address: *const c_void,
    a0: unsafe extern "C" fn() -> NativeWord,
    a1: unsafe extern "C" fn(NativeWord) -> NativeWord,
    a2: unsafe extern "C" fn(NativeWord, NativeWord) -> NativeWord,
    a3: unsafe extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord,
    a4: unsafe extern "C" fn(NativeWord, NativeWord, NativeWord, NativeWord) -> NativeWord,
    a5: unsafe extern "C" fn(
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
    ) -> NativeWord,
    a6: unsafe extern "C" fn(
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
    ) -> NativeWord,
    a7: unsafe extern "C" fn(
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
    ) -> NativeWord,
    a8: unsafe extern "C" fn(
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
        NativeWord,
    ) -> NativeWord,
    many: unsafe extern "C" fn(isize, *const NativeWord) -> NativeWord,
}

// Every member is the one address word GNU's union holds.
const _: () = assert!(std::mem::size_of::<SubrFunction>() == std::mem::size_of::<*const c_void>());

/// Ffuncall's `nargs' and `args': a native caller's argument words as an
/// address and a count.  The words are the caller's (its frame's array, or
/// a SAFE_ALLOCA_LISP one), and a non-local exit from below a call made
/// with them can free them while the frames between are jumped over; a
/// reference passed as an argument is protected for the whole of its
/// call under both aliasing models (Stacked and Tree Borrows), so the
/// frames of the native funcall path hold the address alone, as GNU's pass
/// `nargs' and `args', and a slice is made only for a call that returns.
#[derive(Clone, Copy)]
struct NativeArgs {
    address: *const NativeWord,
    count: usize,
}

impl NativeArgs {
    /// WORDS' address and count.
    #[inline(always)]
    fn of(words: &[NativeWord]) -> Self {
        Self {
            address: words.as_ptr(),
            count: words.len(),
        }
    }

    #[inline(always)]
    fn len(self) -> usize {
        self.count
    }

    /// The first word, Ffuncall's FUNCTION, and the words after it.
    #[inline(always)]
    fn split_first(self) -> Option<(NativeWord, Self)> {
        if self.count == 0 {
            return None;
        }
        // SAFETY: COUNT is not zero.
        Some(unsafe { self.split_first_unchecked() })
    }

    /// Ffuncall's `args[0]' and the NARGS - 1 words at `args + 1', read
    /// as Ffuncall reads them, with no test of the count.
    ///
    /// # Safety
    /// The count is at least one.
    #[inline(always)]
    unsafe fn split_first_unchecked(self) -> (NativeWord, Self) {
        // SAFETY: the caller's COUNT words, the first among them; the
        // rest start one word on (at the end when there is none).
        unsafe {
            (
                *self.address,
                Self {
                    address: self.address.add(1),
                    count: self.count - 1,
                },
            )
        }
    }

    /// Word INDEX.
    ///
    /// # Safety
    /// INDEX is below the count, and the words are live.
    #[inline(always)]
    unsafe fn word(self, index: usize) -> NativeWord {
        // SAFETY: the caller's.
        unsafe { *self.address.add(index) }
    }

    /// The words as a slice, for a call that returns.
    ///
    /// # Safety
    /// The words stay live and unwritten while the slice is used.
    #[inline(always)]
    unsafe fn slice<'a>(self) -> &'a [NativeWord] {
        // SAFETY: the caller's; the address is a slice's, never null.
        unsafe { std::slice::from_raw_parts(self.address, self.count) }
    }
}

/// Call the same machine-word ABI that eval.c:funcall_subr calls directly.
/// The surrounding native activation owns non-local-exit handling; this call
/// must not interpose another setjmp frame between Ffuncall and the subr.
///
/// # Safety
/// TARGET is a function of CONVENTION taking ARGUMENTS' count (MANY: any),
/// the member of `SubrFunction' read for them, and the words are live.
unsafe fn call_word_target(
    target: *const c_void,
    convention: NativeCallingConvention,
    arguments: NativeArgs,
) -> NativeWord {
    // SAFETY: the caller's.
    unsafe {
        match convention {
            NativeCallingConvention::Many => call_many_target(target, arguments),
            NativeCallingConvention::Fixed => {
                switch_on_max_args(target, arguments.count, arguments)
            }
        }
    }
}

/// eval.c:funcall_subr's switch on max_args (3156-3176) for the subr arm
/// (`invoke_plain_builtin_funcall'), a function of its own, as the switch
/// is funcall_subr's, not Ffuncall's: the stack words of `a7' and `a8'
/// are its frame's, not its callers' (in line, they grew
/// direct_native_funcall's frame and moved its code), and the subr is its
/// tail call for a maximum of at most six.
///
/// # Safety
/// As `switch_on_max_args'.
#[inline(never)]
unsafe fn call_fixed_target(target: *const c_void, maximum: usize, a: NativeArgs) -> NativeWord {
    // SAFETY: the caller's.
    unsafe { switch_on_max_args(target, maximum, a) }
}

/// eval.c:funcall_subr's switch on max_args (3156-3176): TARGET called as
/// `function.aN' for N, MAXIMUM, with the first MAXIMUM words of A, the
/// caller's words or funcall_subr's argbuf.  In line in its three
/// callers: `call_fixed_target', the subr arm's; `call_word_target', for
/// a fixed convention; and a native function's call
/// (`RegisteredNative::call'), whose maximum is at most six.
///
/// # Safety
/// TARGET is a function of MAXIMUM words, at most eight, the member of
/// `SubrFunction' read for them, and A holds MAXIMUM live words.
#[inline(always)]
unsafe fn switch_on_max_args(target: *const c_void, maximum: usize, a: NativeArgs) -> NativeWord {
    let function = SubrFunction { address: target };
    // SAFETY: the caller's: FUNCTION is a function of the member read,
    // each word read below MAXIMUM.
    unsafe {
        let word = |index| a.word(index);
        match maximum {
            0 => (function.a0)(),
            1 => (function.a1)(word(0)),
            2 => (function.a2)(word(0), word(1)),
            3 => (function.a3)(word(0), word(1), word(2)),
            4 => (function.a4)(word(0), word(1), word(2), word(3)),
            5 => (function.a5)(word(0), word(1), word(2), word(3), word(4)),
            6 => (function.a6)(word(0), word(1), word(2), word(3), word(4), word(5)),
            7 => (function.a7)(
                word(0),
                word(1),
                word(2),
                word(3),
                word(4),
                word(5),
                word(6),
            ),
            8 => (function.a8)(
                word(0),
                word(1),
                word(2),
                word(3),
                word(4),
                word(5),
                word(6),
                word(7),
            ),
            _ => unreachable!("fixed native functions have at most eight arguments"),
        }
    }
}

/// eval.c:funcall_subr's `aMANY (numargs, args)' (3183-3184): TARGET
/// called with ARGUMENTS' count and address.
///
/// # Safety
/// TARGET is a MANY function, and the words are live.
#[inline(always)]
unsafe fn call_many_target(target: *const c_void, arguments: NativeArgs) -> NativeWord {
    let function = SubrFunction { address: target };
    // SAFETY: the caller's.
    unsafe { (function.many)(arguments.count as isize, arguments.address) }
}

#[repr(C, align(16))]
struct NativeInvocation {
    target: *const c_void,
    arguments: [NativeWord; 8],
    result: NativeWord,
    /// Written by the trampoline's `_setjmp` before anything can jump to
    /// it, as GNU's handler jmp_buf is: never read uninitialized.
    jump_buffer: MaybeUninit<[u8; SYS_JMP_BUF_SIZE]>,
}

impl NativeInvocation {
    #[cfg(test)]
    fn new(target: *const c_void) -> Self {
        Self {
            target,
            arguments: [0; 8],
            result: 0,
            jump_buffer: MaybeUninit::uninit(),
        }
    }

    /// `new' written into SLOT where it stays, with ARGUMENTS' words in
    /// its register slots and zero past them, the nil of a missing
    /// optional argument as funcall_subr pads it: the slots cleared at
    /// once and a store for each argument, chosen by the count (a copy
    /// loop becomes a `memcpy' call).  At most eight.
    #[inline(always)]
    fn init<'a>(
        slot: &'a mut MaybeUninit<Self>,
        target: *const c_void,
        arguments: &[Value],
    ) -> &'a mut Self {
        let invocation = slot.as_mut_ptr();
        // SAFETY: every field but the jump buffer, itself MaybeUninit, is
        // written before the record is used; the argument slots written are
        // within the eight.
        unsafe {
            std::ptr::addr_of_mut!((*invocation).target).write(target);
            let slots = std::ptr::addr_of_mut!((*invocation).arguments).cast::<NativeWord>();
            slots.write_bytes(0, 8);
            let store = |index: usize, argument: &Value| slots.add(index).write(argument.word());
            match arguments {
                [] => {}
                [a] => store(0, a),
                [a, b] => {
                    store(0, a);
                    store(1, b);
                }
                [a, b, c] => {
                    store(0, a);
                    store(1, b);
                    store(2, c);
                }
                [a, b, c, d] => {
                    store(0, a);
                    store(1, b);
                    store(2, c);
                    store(3, d);
                }
                arguments => {
                    assert!(arguments.len() <= 8, "at most eight native arguments");
                    for (index, argument) in arguments.iter().enumerate() {
                        store(index, argument);
                    }
                }
            }
            std::ptr::addr_of_mut!((*invocation).result).write(0);
            slot.assume_init_mut()
        }
    }

    fn jump_buffer(&mut self) -> *mut c_void {
        self.jump_buffer.as_mut_ptr().cast()
    }
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
core::arch::global_asm!(
    r#"
    .section __TEXT,__text,regular,pure_instructions
    .p2align 2
    .private_extern _native_call_trampoline
_native_call_trampoline:
    stp x29, x30, [sp, #-32]!
    stp x19, x20, [sp, #16]
    mov x29, sp
    mov x19, x0
    add x0, x19, #{jump_buffer}
    bl __setjmp
    cbnz w0, 1f
    ldr x8, [x19, #{target}]
    ldp x0, x1, [x19, #{arguments}]
    ldp x2, x3, [x19, #{arguments} + 16]
    ldp x4, x5, [x19, #{arguments} + 32]
    ldp x6, x7, [x19, #{arguments} + 48]
    blr x8
    str x0, [x19, #{result}]
    mov w0, #0
    b 2f
1:
    mov w0, #1
2:
    ldp x19, x20, [sp, #16]
    ldp x29, x30, [sp], #32
    ret
    "#,
    target = const std::mem::offset_of!(NativeInvocation, target),
    arguments = const std::mem::offset_of!(NativeInvocation, arguments),
    result = const std::mem::offset_of!(NativeInvocation, result),
    jump_buffer = const std::mem::offset_of!(NativeInvocation, jump_buffer),
);

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
unsafe extern "C" {
    fn native_call_trampoline(invocation: *mut NativeInvocation) -> std::ffi::c_int;
}

// alloc.c:flush_stack_call_func forces every callee-saved register onto the
// machine stack before conservative GC scans it.  Rust has no equivalent
// intrinsic, so keep that ABI boundary explicit for generated AArch64 code.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
core::arch::global_asm!(
    r#"
    .section __TEXT,__text,regular,pure_instructions
    .p2align 2
    .private_extern _emaxx_native_gc_trampoline
_emaxx_native_gc_trampoline:
    sub sp, sp, #96
    stp x29, x30, [sp]
    stp x19, x20, [sp, #16]
    stp x21, x22, [sp, #32]
    stp x23, x24, [sp, #48]
    stp x25, x26, [sp, #64]
    stp x27, x28, [sp, #80]
    mov x29, sp
    mov x0, sp
    bl _emaxx_native_gc_collect
    ldp x27, x28, [sp, #80]
    ldp x25, x26, [sp, #64]
    ldp x23, x24, [sp, #48]
    ldp x21, x22, [sp, #32]
    ldp x19, x20, [sp, #16]
    ldp x29, x30, [sp]
    add sp, sp, #96
    ret
    "#,
);

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
unsafe extern "C" {
    fn emaxx_native_gc_trampoline();
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
unsafe fn invoke_platform(invocation: *mut NativeInvocation) -> Result<bool, String> {
    Ok(unsafe { native_call_trampoline(invocation) } != 0)
}

/// The word at offset 64 of an invocation's escape buffer: the
/// trampoline's own record (see `emaxx_native_longjmp'), where glibc's
/// `_setjmp' stores `__mask_was_saved', which it always sets to 0.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
const NATIVE_ESCAPE_MARKER: u32 = 0x454d_4158;

// System V x86-64: the first six words travel in registers and the last two
// on the stack.  The escape buffer records what `_setjmp' would for a
// return through `emaxx_native_longjmp': the callee-saved registers (`rbx'
// is the invocation pointer), the stack pointer below the saved registers
// and the resume address, then the marker. A `longjmp' resumes at 1 with
// the trampoline's frame as it was.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
core::arch::global_asm!(
    r#"
    .text
    .p2align 4
    .globl native_call_trampoline
    .hidden native_call_trampoline
    .type native_call_trampoline, @function
native_call_trampoline:
    push rbp
    mov rbp, rsp
    push rbx
    push r12
    mov rbx, rdi
    mov [rbx + {jump_buffer}], rbx
    mov [rbx + {jump_buffer} + 8], rbp
    mov [rbx + {jump_buffer} + 16], r12
    mov [rbx + {jump_buffer} + 24], r13
    mov [rbx + {jump_buffer} + 32], r14
    mov [rbx + {jump_buffer} + 40], r15
    mov [rbx + {jump_buffer} + 48], rsp
    lea rax, [rip + 1f]
    mov [rbx + {jump_buffer} + 56], rax
    mov dword ptr [rbx + {jump_buffer} + 64], {marker}
    mov rax, [rbx + {target}]
    mov rdi, [rbx + {arguments}]
    mov rsi, [rbx + {arguments} + 8]
    mov rdx, [rbx + {arguments} + 16]
    mov rcx, [rbx + {arguments} + 24]
    mov r8, [rbx + {arguments} + 32]
    mov r9, [rbx + {arguments} + 40]
    push qword ptr [rbx + {arguments} + 56]
    push qword ptr [rbx + {arguments} + 48]
    call rax
    add rsp, 16
    mov [rbx + {result}], rax
    xor eax, eax
    jmp 2f
1:
    mov eax, 1
2:
    pop r12
    pop rbx
    pop rbp
    ret
    .size native_call_trampoline, .-native_call_trampoline

    .p2align 4
    .globl emaxx_native_longjmp
    .hidden emaxx_native_longjmp
    .type emaxx_native_longjmp, @function
emaxx_native_longjmp:
    mov rbx, [rdi]
    mov rbp, [rdi + 8]
    mov r12, [rdi + 16]
    mov r13, [rdi + 24]
    mov r14, [rdi + 32]
    mov r15, [rdi + 40]
    mov rsp, [rdi + 48]
    jmp qword ptr [rdi + 56]
    .size emaxx_native_longjmp, .-emaxx_native_longjmp
    "#,
    target = const std::mem::offset_of!(NativeInvocation, target),
    arguments = const std::mem::offset_of!(NativeInvocation, arguments),
    result = const std::mem::offset_of!(NativeInvocation, result),
    jump_buffer = const std::mem::offset_of!(NativeInvocation, jump_buffer),
    marker = const NATIVE_ESCAPE_MARKER,
);

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe extern "C" {
    fn native_call_trampoline(invocation: *mut NativeInvocation) -> std::ffi::c_int;
    /// longjmp to an invocation's escape buffer (the trampoline's record).
    fn emaxx_native_longjmp(buffer: *mut c_void) -> !;
}

/// The word `call_fixed_registers' answers for a call that escaped: tag
/// 1, lisp.h's `Lisp_Type_Unused0', which no Lisp object has.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
const ESCAPED_WORD: NativeWord = 1;

/// The escape record of a call made by `call_fixed_registers': the
/// trampoline's jump buffer, in the calling frame.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[repr(C, align(16))]
struct EscapeBuffer(MaybeUninit<[u8; 72]>);

/// The call `call_fixed_registers' and `call_many_registers' make: the
/// escape record written to BUFFER (r10), TARGET (r11) called with the
/// named registers, and its word left in RESULT.
///
/// SAFETY: the stack pointer is aligned for a call at an asm block
/// without `nostack'.  On an ordinary return the callee preserved the
/// callee-saved registers; on an escape `emaxx_native_longjmp' restores
/// the ones stored here, so both ways out leave them as the block found
/// them, and only the caller-saved registers (`clobber_abi') change.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
macro_rules! register_call {
    ($buffer:expr, $target:expr, $result:ident, $($register:tt = $value:expr),*) => {
        std::arch::asm!(
            "mov [r10], rbx",
            "mov [r10 + 8], rbp",
            "mov [r10 + 16], r12",
            "mov [r10 + 24], r13",
            "mov [r10 + 32], r14",
            "mov [r10 + 40], r15",
            "mov [r10 + 48], rsp",
            "lea rax, [rip + 2f]",
            "mov [r10 + 56], rax",
            "mov dword ptr [r10 + 64], {marker}",
            "call r11",
            "3:",
            ".pushsection .text.unlikely.emaxx_native_escape, \"ax\", @progbits",
            "2:",
            "mov eax, {escaped}",
            "jmp 3b",
            ".popsection",
            marker = const NATIVE_ESCAPE_MARKER,
            escaped = const ESCAPED_WORD,
            in("r10") $buffer,
            in("r11") $target,
            $(in($register) $value,)*
            lateout("rax") $result,
            clobber_abi("C"),
        )
    };
}

/// The trampoline's call of a fixed-arity TARGET whose arguments all
/// travel in registers (at most six), made from the calling frame itself:
/// the same escape record (`emaxx_native_longjmp' restores the
/// callee-saved registers and the stack pointer stored here and resumes
/// at the second label) without the trampoline's frame and the
/// invocation record it reads the registers from.  A register past
/// ARGUMENTS holds 0, nil, as funcall_subr pads a missing optional.  The
/// answer is the callee's word and whether it escaped: the resume label
/// (2) lies out of line and leaves `ESCAPED_WORD' as the word, so that an
/// ordinary return goes on from the call with no flag of its own.
///
/// # Safety
///
/// TARGET is a generated function taking at most six arguments, and
/// BUFFER is the active call frame's escape buffer, live until this
/// returns.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
unsafe fn call_fixed_registers(
    target: *const c_void,
    arguments: &[Value],
    buffer: *mut EscapeBuffer,
) -> (NativeWord, bool) {
    let word = |index: usize| arguments.get(index).map_or(0, |value| value.word());
    // By the count, so that each register is a load or a zero and not a
    // bounds test.
    let (a0, a1, a2, a3, a4, a5) = match *arguments {
        [] => (0, 0, 0, 0, 0, 0),
        [a] => (a.word(), 0, 0, 0, 0, 0),
        [a, b] => (a.word(), b.word(), 0, 0, 0, 0),
        [a, b, c] => (a.word(), b.word(), c.word(), 0, 0, 0),
        _ => (word(0), word(1), word(2), word(3), word(4), word(5)),
    };
    let result: NativeWord;
    // SAFETY: as `register_call's.
    unsafe {
        register_call!(
            buffer,
            target,
            result,
            "rdi" = a0,
            "rsi" = a1,
            "rdx" = a2,
            "rcx" = a3,
            "r8" = a4,
            "r9" = a5
        );
    }
    (result, result == ESCAPED_WORD)
}

/// `call_fixed_registers' for a TARGET that takes its arguments as a
/// vector (MANY, `Lisp_Object (*) (ptrdiff_t, Lisp_Object *)'): COUNT
/// and the address of the first of them, two registers.
///
/// # Safety
///
/// TARGET is a generated function of that type, ARGUMENTS addresses
/// COUNT arguments it may read and write until it returns, and BUFFER is
/// the active call frame's escape buffer, live until this returns.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
unsafe fn call_many_registers(
    target: *const c_void,
    count: usize,
    arguments: *mut Value,
    buffer: *mut EscapeBuffer,
) -> (NativeWord, bool) {
    let result: NativeWord;
    // SAFETY: as `register_call's.
    unsafe {
        register_call!(buffer, target, result, "rdi" = count, "rsi" = arguments);
    }
    (result, result == ESCAPED_WORD)
}

/// One register call (`call_fixed_registers' or `call_many_registers')
/// for the frame setup the two share (`invoke_registers',
/// `invoke_nested'), which is compiled once for each.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
trait RegisterCall {
    /// The call, its escape record written to BUFFER.
    ///
    /// # Safety
    ///
    /// BUFFER is the active call frame's escape buffer, live until this
    /// returns, and the record's target and arguments are as its maker
    /// (`invoke_fixed_registers' and the rest) was promised.
    unsafe fn call(self, buffer: *mut EscapeBuffer) -> (NativeWord, bool);
}

/// A fixed-arity target and its arguments, at most six.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
struct FixedRegisters<'a>(*const c_void, &'a [Value]);

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl RegisterCall for FixedRegisters<'_> {
    #[inline(always)]
    unsafe fn call(self, buffer: *mut EscapeBuffer) -> (NativeWord, bool) {
        // SAFETY: the caller's.
        unsafe { call_fixed_registers(self.0, self.1, buffer) }
    }
}

/// A MANY target, the count of its arguments and their address.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
struct ManyRegisters(*const c_void, usize, *mut Value);

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl RegisterCall for ManyRegisters {
    #[inline(always)]
    unsafe fn call(self, buffer: *mut EscapeBuffer) -> (NativeWord, bool) {
        // SAFETY: the caller's.
        unsafe { call_many_registers(self.0, self.1, self.2, buffer) }
    }
}

/// The most arguments a MANY call copies beside its frame
/// (`ManyArguments'): eval_sub's eight slots.  A longer call takes the
/// general entry.
pub(crate) const MANY_REGISTER_ARGUMENTS: usize = 8;

/// The argument vector of a MANY call whose caller holds its arguments
/// in a shared slice (Ffuncall's `args + 1' on the byte-code stack or in
/// a Rust caller's array): the call's own copy of them, so that the
/// address the callee is given, through which C may also store, aliases
/// no shared slice.  The copy lies in the calling frame, where the
/// stack's scan finds the arguments while the callee runs.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) struct ManyArguments {
    slots: [MaybeUninit<Value>; MANY_REGISTER_ARGUMENTS],
    count: usize,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl ManyArguments {
    /// ARGUMENTS, at most `MANY_REGISTER_ARGUMENTS' of them.
    #[inline(always)]
    pub(crate) fn of(arguments: &[Value]) -> Self {
        let mut slots = [MaybeUninit::uninit(); MANY_REGISTER_ARGUMENTS];
        let count = arguments.len().min(MANY_REGISTER_ARGUMENTS);
        for (slot, argument) in slots.iter_mut().zip(&arguments[..count]) {
            slot.write(*argument);
        }
        Self { slots, count }
    }

    /// The count and the address of the first argument, for the callee.
    #[inline(always)]
    pub(crate) fn vector(&mut self) -> (usize, *mut Value) {
        (self.count, self.slots.as_mut_ptr().cast())
    }
}

// System V counterpart of alloc.c:flush_stack_call_func.  The generated
// caller already preserves live caller-saved registers around a C call; this
// spills every callee-saved register before the collector scans the stack.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
core::arch::global_asm!(
    r#"
    .text
    .p2align 4
    .globl emaxx_native_gc_trampoline
    .hidden emaxx_native_gc_trampoline
    .type emaxx_native_gc_trampoline, @function
emaxx_native_gc_trampoline:
    push rbp
    push rbx
    push r12
    push r13
    push r14
    push r15
    sub rsp, 8
    mov rdi, rsp
    call emaxx_native_gc_collect
    add rsp, 8
    pop r15
    pop r14
    pop r13
    pop r12
    pop rbx
    pop rbp
    ret
    .size emaxx_native_gc_trampoline, .-emaxx_native_gc_trampoline
    "#,
);

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe extern "C" {
    fn emaxx_native_gc_trampoline();
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe fn invoke_platform(invocation: *mut NativeInvocation) -> Result<bool, String> {
    Ok(unsafe { native_call_trampoline(invocation) } != 0)
}

/// The active call's record: what native code's helpers reach the
/// thread through, as GNU's reach it through current_thread.
///
/// The fields are laid out as written, the runtime between the two a
/// nested call writes.  Side by side, the two stores of `invoke_nested'
/// are merged into one of 16 bytes, whose operand (the interpreter and
/// the environment as a pair) the byte-code machine then assembles in
/// its frame each time it is entered, for a native call it may never
/// make.
#[repr(C)]
struct ActiveCall {
    /// A call nested in this one names its own interpreter and
    /// environment here while it runs (`invoke_nested'), the helpers of
    /// either reading them.  The interpreter is the same one by another
    /// pointer, the nested call's own (S-DERIVED).
    interpreter: Cell<*mut Interpreter>,
    runtime: *mut NativeRuntime,
    environment: Cell<*mut Env>,
    /// The record of the call this one nests in, or null: the active
    /// call when this one began, which it makes the active call again
    /// when it ends.  The calls active on an OS thread are thus a chain
    /// from `ACTIVE_CALL' (`native_calls_are_all').
    previous: *mut ActiveCall,
}

// S-DERIVED.  A `&mut' parameter is protected for its callee's whole frame:
// while the frame lasts, its bytes may be reached only through pointers
// derived from it.  The evaluator's and the byte-code machine's frames
// take the interpreter as `&mut Interpreter', and a thread switch writes
// the interpreter's shell (the state taken and stored).  So what a helper
// of native code makes its reference from must be derived from the Rust
// frame that entered that native code, not from an outer call's record.
// GNU has no such rule: every frame reads the global current_thread.
// The same holds for a collection the evaluator starts under an active
// call (`maybe_gc_active'), whose frames the collection's Lisp runs under.
// Keeps: at a native call nested in an active call (`invoke_nested'), the
// load of the record's interpreter pointer, the store of the entering
// frame's own and the store back when the callee returns (3; the address
// stored is the one loaded, the derivation is what differs), and a
// register for the loaded pointer across the callee, where none is free
// (2): at the byte-code machine's call (run_verified) the pointer is
// saved in the frame and reloaded; at eval's (eval_cons_call) it takes
// the register of the environment's pointer, which is then reloaded from
// the frame for its store and after the call.  Measured instruction by
// instruction against the record without it: 6 at the byte-code
// machine's (bc-to-native), the sixth the loop's own layout around the
// call (two alignment no-ops and two register copies more, a spill and
// two reloads fewer); 5 at eval's (interp-to-native), with a constant
// made once more and an alignment no-op fewer.

#[cfg(target_os = "macos")]
fn current_native_stack_bottom() -> *const NativeWord {
    if let Some(base) = crate::lisp::eval::continuations::current_stack_base() {
        return base;
    }
    unsafe { libc::pthread_get_stackaddr_np(libc::pthread_self()).cast() }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn current_native_stack_bottom() -> *const NativeWord {
    if let Some(base) = crate::lisp::eval::continuations::current_stack_base() {
        return base;
    }
    unsafe {
        let mut attributes = MaybeUninit::<libc::pthread_attr_t>::uninit();
        if libc::pthread_getattr_np(libc::pthread_self(), attributes.as_mut_ptr()) != 0 {
            return std::ptr::null();
        }
        let mut attributes = attributes.assume_init();
        let mut start = std::ptr::null_mut();
        let mut size = 0;
        let status = libc::pthread_attr_getstack(&attributes, &mut start, &mut size);
        libc::pthread_attr_destroy(&mut attributes);
        if status == 0 {
            start.cast::<u8>().add(size).cast()
        } else {
            std::ptr::null()
        }
    }
}

thread_local! {
    static ACTIVE_CALL: Cell<*mut ActiveCall> = const { Cell::new(std::ptr::null_mut()) };
    /// The active call's collector (its runtime's heap's), or null: the one
    /// whose trigger `ACTIVE_GC_TRIGGER' holds.
    static ACTIVE_GC: Cell<*const NativeGcState> = const { Cell::new(std::ptr::null()) };
    /// `trigger_allocated_bytes' of `ACTIVE_GC', for lisp.h:maybe_gc's one
    /// compare where the active call's runtime would be read through its
    /// record; 0 with no active call, which sends the test its full way.
    static ACTIVE_GC_TRIGGER: Cell<u64> = const { Cell::new(0) };
}

/// The collector `ACTIVE_GC' names while a call is active, as
/// `ActiveCallGuard' and the suspension save and restore it with the call.
#[derive(Clone, Copy)]
struct ActiveGc(*const NativeGcState);

impl ActiveGc {
    /// Make GC the active collector, answering the one it replaces.
    #[inline(always)]
    fn replace(gc: *const NativeGcState) -> Self {
        // SAFETY: a collector named here is its heap's, live while its
        // call is active (the callers' contract).
        let trigger = if gc.is_null() {
            0
        } else {
            unsafe { (*gc).trigger_allocated_bytes }
        };
        ACTIVE_GC_TRIGGER.set(trigger);
        Self(ACTIVE_GC.replace(gc))
    }

    /// Make this the active collector again, its trigger as it stands now.
    #[inline(always)]
    fn restore(self) {
        Self::replace(self.0);
    }
}

/// maybe_gc's test on the active call's counters: true when a collection
/// cannot be due.  False with no active call, or past the trigger, where
/// the callers' full tests decide.
#[inline(always)]
pub(crate) fn active_collection_cannot_be_due() -> bool {
    lisp_allocated_bytes() < ACTIVE_GC_TRIGGER.get()
}

// The native heap of the active call, for the allocation helpers: the
// runtime's, as GNU's globals are, and read and written only by the OS
// thread that holds the runtime (`runtime::held'), which serializes native
// code between OS threads as global_lock does.  Native code runs only for
// an editor, and an editor is used only by the runtime's holder.
static ACTIVE_NATIVE_HEAP: AtomicPtr<NativeHeap> = AtomicPtr::new(std::ptr::null_mut());

struct ActiveCallGuard {
    /// The call's record, whose `previous' is the active call again.
    record: *mut ActiveCall,
    previous_gc: ActiveGc,
    previous_heap: *mut NativeHeap,
    heap: *mut NativeHeap,
    previous_stack_bottom: *const NativeWord,
}

impl Drop for ActiveCallGuard {
    fn drop(&mut self) {
        // The owned shared payload has returned to this activation before
        // its scope exits. Restore the physical stack, not another fiber's.
        unsafe { (*self.heap).native_stack_bottom = self.previous_stack_bottom };
        // SAFETY: the record is in the call's frame until this guard,
        // declared after it, has gone.
        ACTIVE_CALL.set(unsafe { (*self.record).previous });
        self.previous_gc.restore();
        ACTIVE_NATIVE_HEAP.store(self.previous_heap, Ordering::Relaxed);
    }
}

#[inline(always)]
pub(crate) fn with_active_call<R>(
    interpreter: &mut Interpreter,
    environment: &mut Env,
    runtime: &mut NativeRuntime,
    body: impl FnOnce() -> R,
) -> R {
    let outermost = ACTIVE_CALL.with(|active| active.get().is_null());
    // The heap, read from the runtime before the record's pointer is made
    // from it: a place of the shared state's own pointer, as the
    // collector's below is, with no reference to either.
    let heap = runtime.heap_pointer();
    // The record's pointers, each made once from its parameter, which is
    // not used again while the call lasts: every reference a helper makes
    // from them is derived from this frame's.
    let mut active = ActiveCall {
        interpreter: Cell::new(interpreter),
        environment: Cell::new(environment),
        runtime,
        previous: ACTIVE_CALL.get(),
    };
    let record = std::ptr::from_mut(&mut active);
    ACTIVE_CALL.set(record);
    // SAFETY: HEAP is the runtime's live heap.
    let previous_gc = ActiveGc::replace(unsafe { &raw const (*heap).gc });
    // Every store to the heap pointer is made by the runtime's holder, so a
    // load and a store exchange it: a swap is a locked `xchg' on x86, about
    // 20 cycles on each native call.
    let previous_heap = ACTIVE_NATIVE_HEAP.load(Ordering::Relaxed);
    ACTIVE_NATIVE_HEAP.store(heap, Ordering::Relaxed);
    // SAFETY: as above; no reference to the heap is live here.
    let previous_stack_bottom = unsafe { (*heap).native_stack_bottom };
    if outermost {
        // SAFETY: as above; the reference ends with the statement.
        unsafe { (*heap).set_stack_bottom(current_native_stack_bottom()) };
    }
    let _guard = ActiveCallGuard {
        record,
        previous_gc,
        previous_heap,
        heap,
        previous_stack_bottom,
    };
    body()
}

/// Whether a call by RUNTIME for INTERPRETER is nested in PREVIOUS, the
/// active call, of the same runtime and interpreter.  Every change of
/// stack clears the active call (`with_thread_suspended'), so that call
/// is on this stack and returns after this one: the heap pointer is its
/// runtime's and the stack's bottom is set,
/// and a nested call changes only the active call's record.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn is_nested_call(
    previous: *mut ActiveCall,
    runtime: *const NativeRuntime,
    interpreter: *const Interpreter,
) -> bool {
    // SAFETY: a non-null active call is live for its synchronous extent,
    // which contains this one.
    !previous.is_null()
        && unsafe {
            std::ptr::eq((*previous).runtime, runtime)
                && std::ptr::eq((*previous).interpreter.get(), interpreter)
        }
}

/// The active call a call by INTERPRETER would nest in
/// (`is_nested_call'), to be restored after it.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[derive(Clone, Copy)]
pub(crate) struct NestedCall(*mut ActiveCall);

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
impl NestedCall {
    /// The active call when it is INTERPRETER's: None outside an active
    /// call or in another interpreter's.
    #[inline(always)]
    pub(crate) fn of(interpreter: &Interpreter) -> Option<Self> {
        let previous = ACTIVE_CALL.get();
        // SAFETY: a non-null active call is live for its synchronous
        // extent, which contains this one.
        (!previous.is_null() && unsafe { std::ptr::eq((*previous).interpreter.get(), interpreter) })
            .then_some(Self(previous))
    }

    /// The runtime the active call lends, which a nested call runs on.
    #[inline(always)]
    pub(crate) fn runtime(self) -> *mut NativeRuntime {
        // SAFETY: as `of's read.
        unsafe { (*self.0).runtime }
    }
}

#[inline(always)]
fn with_active_heap<R>(body: impl FnOnce(&mut NativeHeap) -> R) -> R {
    let heap = ACTIVE_NATIVE_HEAP.load(Ordering::Relaxed);
    if heap.is_null() {
        std::process::abort();
    }
    body(unsafe { &mut *heap })
}

#[inline(always)]
fn with_active<R>(body: impl FnOnce(&ActiveCall) -> R) -> R {
    ACTIVE_CALL.with(|active| {
        let active = active.get();
        if active.is_null() {
            std::process::abort();
        }
        // SAFETY: `with_active_call` installs this pointer only for the
        // synchronous extent in which all pointees remain alive.  Shared:
        // a nested call writes the environment while this one's helper
        // waits on it.
        body(unsafe { &*active })
    })
}

/// Whether every native call active on this OS thread, the active call and
/// the calls it nests in, is INTERPRETER's: whether no other interpreter's
/// evaluation is under way on this thread.  Lisp reaches another
/// interpreter's evaluation only through Rust code a native call ran
/// (generated code, a test's function as generated code): a builtin or a
/// module function acts on the interpreter that called it.  The calls are
/// those of the stack running now: a thread switch clears the active call
/// while another stack runs (`with_thread_suspended').  Only the records'
/// pointers are compared; no interpreter is reached through them.
pub(crate) fn native_calls_are_all(interpreter: *const Interpreter) -> bool {
    let mut call = ACTIVE_CALL.get();
    while !call.is_null() {
        // SAFETY: a record on the chain is in the frame of its call, which
        // returns after every call nested in it.
        let record = unsafe { &*call };
        if !std::ptr::eq(record.interpreter.get(), interpreter) {
            return false;
        }
        call = record.previous;
    }
    true
}

/// GNU has one process-wide `consing_until_gc', a plain global the one
/// running Lisp thread decrements.  The monotonic byte total here is the
/// process's too (a relaxed load and store, no locked operation per
/// cons), so an interpreter built on one thread and used from another
/// reads the same counter it was tuned against.
static LISP_ALLOCATED_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline]
fn lisp_allocated_bytes() -> u64 {
    LISP_ALLOCATED_BYTES.load(std::sync::atomic::Ordering::Relaxed)
}

/// alloc.c:tally_consing for actual Lisp objects.  Rust bridge wrappers must
/// not call this: GNU has no corresponding Lisp allocation for them.
#[inline]
pub(crate) fn note_lisp_allocation(bytes: usize) {
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    LISP_ALLOCATED_BYTES.store(
        lisp_allocated_bytes().saturating_add(bytes),
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// alloc.c:tally_consing of a negative count, which
/// hash_table_free_bytes makes of the bytes it frees: they are given back
/// to the count, so a collection is as far off as it was before they were
/// allocated.
pub(crate) fn note_lisp_deallocation(bytes: usize) {
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    LISP_ALLOCATED_BYTES.store(
        lisp_allocated_bytes().saturating_sub(bytes),
        std::sync::atomic::Ordering::Relaxed,
    );
}

pub(crate) fn with_current_runtime<R>(body: impl FnOnce(&mut NativeRuntime) -> R) -> Option<R> {
    ACTIVE_CALL.with(|active| {
        let active = active.get();
        if active.is_null() {
            // comp.c can invoke Lisp while the loader/backend owns the
            // native state, before generated code installs an active call.
            // Its relocations and GC counters still belong to that runtime;
            // the interpreter's temporarily empty compiler is not an owner.
            super::loader::with_active_registered_runtime(body)
        } else {
            // SAFETY: The active call owns the runtime for this synchronous
            // callback. Nested native invocations use the same owner.
            Some(body(unsafe { &mut *(*active).runtime }))
        }
    })
}

/// The runtime `with_current_runtime' lends, or null when it lends none.
/// The caller may use it for a synchronous call, as that function's body
/// does.
#[inline(always)]
pub(crate) fn current_runtime() -> *mut NativeRuntime {
    let active = ACTIVE_CALL.with(Cell::get);
    if active.is_null() {
        super::loader::active_registered_runtime()
    } else {
        // SAFETY: as `with_current_runtime's read of the active call.
        unsafe { (*active).runtime }
    }
}

/// eval.c:lisp.h:maybe_gc's active native boundary, for a frame of the
/// evaluator that holds INTERPRETER and ENVIRONMENT. The assembly trampoline
/// spills callee-saved registers before the conservative collector scans the
/// stack, exactly as the generated native call path does.
///
/// The collection makes its references from the active call's record, and
/// INTERPRETER and ENVIRONMENT, protected in the evaluator's frames for as
/// long as it lasts, are derived from what the record named when native
/// code entered the evaluator.  So the record names them while the
/// collection runs, and the outer call's are put back after, as a nested
/// call names its own (`invoke_nested', S-DERIVED).
fn maybe_gc_active(interpreter: &mut Interpreter, environment: &mut Env) -> Result<(), LispError> {
    if active_collection_cannot_be_due() {
        return Ok(());
    }
    let active = ACTIVE_CALL.with(Cell::get);
    if active.is_null() {
        return Ok(());
    }
    // lisp.h:maybe_gc's inline `consing_until_gc < 0' guard: the trampoline
    // spills the registers for the collector only once the active runtime's
    // trigger is reached. Below it the collector's own first test returns
    // without changing anything.
    // SAFETY: the active call's runtime outlives the activation, and this
    // reads one counter without holding the reference across a call.
    if unsafe { &*(*active).runtime }
        .heap
        .collection_cannot_be_due()
    {
        return Ok(());
    }
    // SAFETY: a non-null active call is live for its synchronous extent,
    // which contains this one.
    collect_naming(unsafe { &*active }, interpreter, environment)
}

/// `maybe_gc_active's collection, the record naming INTERPRETER and
/// ENVIRONMENT while it runs.  Out of line, as alloc.c:garbage_collect is:
/// inlined in the evaluator's hot frames, the naming moved their blocks,
/// and alignment no-ops came to lie on the path every form takes
/// (interp-to-native +22.0, conses +26.0 an iteration).
///
/// A non-local exit out of the collection's Lisp (a throw from post-gc-hook
/// or a finalizer, a signal or a throw from undo-outer-limit-function, a
/// quit) is returned once the outer pointers are back, for the evaluator's
/// frame that asked for the collection to propagate as any error of its
/// form.  eval.c:unwind_to_catch longjmps from here to the catch over C
/// frames that own nothing; the frames between here and the catch are the
/// evaluator's or byte code's, whose catches, cleanups and bindings are
/// their own frames' work, and Rust defines a longjmp only over frames
/// with nothing to drop.  So the exit travels as an Err, each frame doing
/// its part, to a catch of theirs or to the helper that entered them,
/// which takes the jump to the active call's targets from its own frame
/// (a2-design.md 16).
#[cold]
#[inline(never)]
fn collect_naming(
    record: &ActiveCall,
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<(), LispError> {
    // Another interpreter's call (only a test makes one, see
    // `native_calls_are_all'): the collection is that call's, as it stands.
    let own = std::ptr::eq(record.interpreter.get(), interpreter);
    let outer = own.then(|| {
        (
            record.interpreter.replace(interpreter),
            record.environment.replace(environment),
        )
    });
    // The registers spilled and the stack top taken as the trampoline does
    // for generated code (`emaxx_native_gc_trampoline').
    let collected = suspension::with_spilled_registers(collect_active);
    if let Some((outer_interpreter, outer_environment)) = outer {
        // Every call nested in the collection put this frame's back.
        debug_assert!(std::ptr::eq(record.interpreter.get(), interpreter));
        debug_assert!(std::ptr::eq(record.environment.get(), environment));
        record.interpreter.set(outer_interpreter);
        record.environment.set(outer_environment);
    }
    collected
}

/// maybe_gc's tests, reading only: true when maybe_gc would return
/// without collecting or touching the counters.  A caller that finds a
/// collection possible takes the path that runs maybe_gc itself.
#[inline(always)]
pub(crate) fn collection_cannot_be_due(interpreter: &crate::lisp::eval::InterpreterState) -> bool {
    active_collection_cannot_be_due() || collection_cannot_be_due_slow(interpreter)
}

/// `collection_cannot_be_due' once the active call's trigger is reached
/// or no call is active.
#[inline(never)]
fn collection_cannot_be_due_slow(interpreter: &crate::lisp::eval::InterpreterState) -> bool {
    let active = ACTIVE_CALL.with(Cell::get);
    if !active.is_null() {
        // SAFETY: as maybe_gc_active's read of the active runtime.
        return unsafe { &*(*active).runtime }
            .heap
            .collection_cannot_be_due();
    }
    if crate::lisp::alloc::stress_collections() {
        return false;
    }
    super::loader::with_active_registered_runtime(|runtime| runtime.heap.collection_cannot_be_due())
        .unwrap_or_else(|| {
            interpreter
                .native_compiler
                .garbage_collection_cannot_be_due()
        })
}

/// alloc.c:Fgarbage_collect_maybe's threshold test: `since_gc >
/// gc_threshold / factor' on the counters as the last collection left them,
/// for the active native heap or the interpreter's ordinary state.
pub(crate) fn garbage_collection_maybe_due(interpreter: &mut Interpreter, factor: i64) -> bool {
    if let Some(due) = with_current_runtime(|runtime| runtime.heap.collection_maybe_due(factor)) {
        return due;
    }
    interpreter
        .native_compiler
        .garbage_collection_maybe_due(factor)
}

/// alloc.c's `Vmemory_full' as `consing_threshold' reads it: noted each
/// time the GC variables are read for a retuning, which is when the
/// threshold is next computed.
static MEMORY_FULL: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// alloc.c's `memory_full_cons_threshold': sizeof (struct cons_block) with
/// BLOCK_ALIGN 1 << 15, its 2,030 conses, 32 mark words and the link.
pub(crate) const MEMORY_FULL_CONS_THRESHOLD: i64 = 32_744;

/// The `gc-cons-threshold' and `gc-cons-percentage' values alloc.c reads
/// when it retunes the consing counter.
pub(crate) fn gc_tuning(interpreter: &Interpreter) -> (i64, Option<f64>) {
    // Vmemory_full, gc_cons_threshold and Vgc_cons_percentage: the C
    // variables' current values, read from their symbols.
    MEMORY_FULL.store(
        interpreter
            .symbol_value_key(cached_symbol!("memory-full"))
            .is_some_and(|value| !value.is_nil()),
        std::sync::atomic::Ordering::Relaxed,
    );
    let threshold = interpreter
        .symbol_value_key(symbol_key!("gc-cons-threshold"))
        .and_then(|value| value.integer_value())
        .unwrap_or(NATIVE_GC_DEFAULT_THRESHOLD);
    let percentage = match interpreter
        .symbol_value_key(symbol_key!("gc-cons-percentage"))
        .map(|v| v.kind())
    {
        Some(Kind::Float(value)) => Some(value.get()),
        _ => None,
    };
    (threshold, percentage)
}

/// lisp.h:maybe_gc at eval_sub for the ordinary interpreter: when the
/// consing counter has gone negative, alloc.c:maybe_garbage_collect retunes
/// it from the Lisp variables and collects if it is still negative.  An
/// active native call takes the conservative trampoline instead.
/// lisp.h:maybe_gc: the threshold compare inline at every call site, the
/// collection itself out of line.
///
/// An exit out of the collection's Lisp is the caller's to propagate, as
/// any error of the form, the op or the read it is at (`collect_naming').
#[inline(always)]
pub(crate) fn maybe_gc(
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<(), LispError> {
    if active_collection_cannot_be_due() {
        return Ok(());
    }
    if !ACTIVE_CALL.with(|active| active.get().is_null()) {
        return maybe_gc_active(interpreter, environment);
    }
    // lisp.h:maybe_gc's `consing_until_gc < 0' on the owning runtime.
    // A loader/backend callback temporarily takes that owner out of the
    // interpreter, but still charges allocations to the same GC counter.
    let might_be_due = super::loader::with_active_registered_runtime(|runtime| {
        runtime.garbage_collection_might_be_due()
    })
    .unwrap_or_else(|| {
        interpreter
            .native_compiler
            .garbage_collection_might_be_due()
    });
    if !might_be_due && !crate::lisp::alloc::stress_collections() {
        return Ok(());
    }
    maybe_garbage_collect(interpreter, environment)
}

/// alloc.c:maybe_garbage_collect.
#[cold]
#[inline(never)]
/// alloc.c:bump_consing_until_gc for a watcher of the GC variables: the
/// counter retuned for THRESHOLD and PERCENTAGE at once, on the active
/// native heap or the interpreter's.
pub(crate) fn bump_consing_until_gc(
    interpreter: &mut Interpreter,
    threshold: i64,
    percentage: Option<f64>,
) {
    if with_current_runtime(|runtime| runtime.bump_consing_until_gc(threshold, percentage))
        .is_none()
    {
        interpreter
            .native_compiler
            .bump_consing_until_gc(threshold, percentage);
    }
}

/// alloc.c:memory_full's `consing_until_gc = min (consing_until_gc,
/// memory_full_cons_threshold)', on the active native heap or the
/// interpreter's.
pub(crate) fn lower_consing_until_gc(interpreter: &mut Interpreter, limit: i64) {
    if with_current_runtime(|runtime| runtime.lower_consing_until_gc(limit)).is_none() {
        interpreter.native_compiler.lower_consing_until_gc(limit);
    }
}

fn maybe_garbage_collect(
    interpreter: &mut Interpreter,
    environment: &mut Env,
) -> Result<(), LispError> {
    if interpreter.garbage_collection_is_inhibited() {
        return Ok(());
    }
    let (threshold, percentage) = gc_tuning(interpreter);
    let due = with_current_runtime(|runtime| runtime.garbage_collection_due(threshold, percentage))
        .unwrap_or_else(|| {
            interpreter
                .native_compiler
                .garbage_collection_due(threshold, percentage)
        });
    if !due && !crate::lisp::alloc::stress_collections() {
        return Ok(());
    }
    super::garbage_collect_now(interpreter, environment).map(drop)
}

pub(crate) fn decode_active_backtrace_arguments(
    words: &[NativeWord],
) -> Option<Result<Vec<Value>, String>> {
    with_current_runtime(|runtime| {
        words
            .iter()
            .map(|word| runtime.heap.decode(*word))
            .collect()
    })
}

// GNU declares `struct thread_state` GCALIGNED, eight bytes; a wider Rust
// alignment would pad the size past the C `sizeof` on targets where that
// size is not a multiple of sixteen.
#[repr(C, align(8))]
struct NativeThreadState {
    bytes: [u8; THREAD_STATE_SIZE],
}

impl Default for NativeThreadState {
    fn default() -> Self {
        Self {
            bytes: [0; THREAD_STATE_SIZE],
        }
    }
}

impl NativeThreadState {
    fn handler(&self) -> *mut NativeHandler {
        // GNU's field is naturally pointer-aligned at the pinned offset.
        unsafe {
            std::ptr::read(
                self.bytes
                    .as_ptr()
                    .add(THREAD_HANDLERLIST_OFFSET)
                    .cast::<*mut NativeHandler>(),
            )
        }
    }

    fn set_handler(&mut self, handler: *mut NativeHandler) {
        unsafe {
            std::ptr::write(
                self.bytes
                    .as_mut_ptr()
                    .add(THREAD_HANDLERLIST_OFFSET)
                    .cast::<*mut NativeHandler>(),
                handler,
            );
        }
    }
}

#[repr(C, align(16))]
struct NativeHandler {
    bytes: [u8; HANDLER_SIZE],
}

/// eval.c's handler types native code pushes (comp.c's push_handler of
/// `catcher' and `condition-case').
const CATCHER: i32 = 0;
const CONDITION_CASE: i32 = 1;

/// struct handler's `type', `tag_or_ch' and `nextfree', at the offsets
/// GNU's layout gives them on every supported target (before the jump
/// buffer, whose size is the target's).
const HANDLER_TYPE_OFFSET: usize = 0;
const HANDLER_TAG_OFFSET: usize = 8;
const HANDLER_NEXTFREE_OFFSET: usize = 40;
/// The words after the jump buffer: GNU's `f_lisp_eval_depth' and
/// `pdlcount', which push_handler_nosignal records and unwind_to_catch
/// restores, then two of Emaxx's own where GNU keeps `act_rec' and the C
/// core's counters, which Emaxx's runtime has no use for: the depth of
/// the backtrace (GNU's frames are specpdl entries, which `pdlcount'
/// covers; Emaxx's backtrace is a stack of its own) and the record's
/// place among the interpreter's registrations (`HandlerPlace').
const HANDLER_LISP_EVAL_DEPTH_OFFSET: usize =
    (HANDLER_JMP_OFFSET + SYS_JMP_BUF_SIZE).next_multiple_of(std::mem::size_of::<NativeWord>());
const HANDLER_PDLCOUNT_OFFSET: usize = HANDLER_LISP_EVAL_DEPTH_OFFSET + 8;
const HANDLER_BACKTRACE_DEPTH_OFFSET: usize = HANDLER_PDLCOUNT_OFFSET + 8;
const HANDLER_PLACE_OFFSET: usize = HANDLER_BACKTRACE_DEPTH_OFFSET + 8;
const _: () = assert!(HANDLER_PLACE_OFFSET + 8 <= HANDLER_SIZE);

/// A record of a runtime shell's handler list, read and written through
/// its own pointer, which native code holds too (its `_setjmp' writes the
/// jump buffer, its pop reads `next', its fetch_handler `val'): no
/// reference to a record is made.
///
/// # Safety (each function)
///
/// RECORD is one of a live shell's records (`HandlerRecords'), which stay
/// allocated until the shell is dropped.
impl NativeHandler {
    unsafe fn word(record: *const Self, offset: usize) -> NativeWord {
        // SAFETY: the caller's; OFFSET is a field's within the record.
        unsafe {
            record
                .cast::<u8>()
                .add(offset)
                .cast::<NativeWord>()
                .read_unaligned()
        }
    }

    unsafe fn set_word(record: *mut Self, offset: usize, value: NativeWord) {
        // SAFETY: as `word's.
        unsafe {
            record
                .cast::<u8>()
                .add(offset)
                .cast::<NativeWord>()
                .write_unaligned(value)
        }
    }

    /// `next': the record below this one on the list.
    unsafe fn next(record: *const Self) -> *mut Self {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_NEXT_OFFSET) as *mut Self }
    }

    /// `nextfree': the record a push above this one reuses.
    unsafe fn next_free(record: *const Self) -> *mut Self {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_NEXTFREE_OFFSET) as *mut Self }
    }

    /// `type': CATCHER or CONDITION_CASE.
    unsafe fn kind(record: *const Self) -> i32 {
        // SAFETY: as `word's; GNU's `enum handlertype' is an int.
        unsafe {
            record
                .cast::<u8>()
                .add(HANDLER_TYPE_OFFSET)
                .cast::<i32>()
                .read_unaligned()
        }
    }

    /// `tag_or_ch': a catch's tag, a condition-case clause's conditions.
    unsafe fn tag(record: *const Self) -> NativeWord {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_TAG_OFFSET) }
    }

    unsafe fn set_value(record: *mut Self, value: NativeWord) {
        // SAFETY: the caller's (`word's).
        unsafe { Self::set_word(record, HANDLER_VALUE_OFFSET, value) }
    }

    unsafe fn value(record: *const Self) -> NativeWord {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_VALUE_OFFSET) }
    }

    /// `pdlcount': the specpdl's depth at the push.
    unsafe fn unwind_depth(record: *const Self) -> usize {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_PDLCOUNT_OFFSET) }
    }

    /// `f_lisp_eval_depth'.
    unsafe fn lisp_eval_depth(record: *const Self) -> usize {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_LISP_EVAL_DEPTH_OFFSET) }
    }

    unsafe fn backtrace_depth(record: *const Self) -> usize {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_BACKTRACE_DEPTH_OFFSET) }
    }

    unsafe fn place(record: *const Self) -> usize {
        // SAFETY: the caller's (`word's).
        unsafe { Self::word(record, HANDLER_PLACE_OFFSET) }
    }

    /// eval.c:push_handler_nosignal's stores into a record it pushes
    /// onto NEXT: the type, the tag, `val' nil and `next'.
    unsafe fn fill(record: *mut Self, kind: i32, tag: NativeWord, next: *mut Self) {
        // SAFETY: as `word's; the type is GNU's int.
        unsafe {
            record
                .cast::<u8>()
                .add(HANDLER_TYPE_OFFSET)
                .cast::<i32>()
                .write_unaligned(kind);
            Self::set_word(record, HANDLER_TAG_OFFSET, tag);
            Self::set_word(record, HANDLER_VALUE_OFFSET, 0);
            Self::set_word(record, HANDLER_NEXT_OFFSET, next as NativeWord);
        }
    }

    /// push_handler_nosignal's `f_lisp_eval_depth' and `pdlcount', and
    /// Emaxx's two words.
    unsafe fn set_depths(
        record: *mut Self,
        lisp_eval_depth: usize,
        unwind_depth: usize,
        backtrace_depth: usize,
        place: usize,
    ) {
        // SAFETY: the caller's (`word's).
        unsafe {
            Self::set_word(record, HANDLER_LISP_EVAL_DEPTH_OFFSET, lisp_eval_depth);
            Self::set_word(record, HANDLER_PDLCOUNT_OFFSET, unwind_depth);
            Self::set_word(record, HANDLER_BACKTRACE_DEPTH_OFFSET, backtrace_depth);
            Self::set_word(record, HANDLER_PLACE_OFFSET, place);
        }
    }
}

/// A shell's handler records, GNU's way: each is pushed where the one
/// below it keeps it (`nextfree'; the first where GNU's
/// handlerlist_sentinel keeps it, `first'), made the first time, and
/// reused at every later push at its depth, so a record native code pops
/// inline (`m_handlerlist = m_handlerlist->next') stays reachable from
/// the one below it, with nothing of it kept anywhere else.  They are
/// freed with the shell (thread.c frees a thread's the same way).
struct HandlerRecords {
    first: *mut NativeHandler,
}

impl HandlerRecords {
    /// The place of the record a push onto HEAD reuses: HEAD's
    /// `nextfree', or `first' for an empty list.
    ///
    /// # Safety
    ///
    /// HEAD is null or one of these records.
    unsafe fn free_slot(&mut self, head: *mut NativeHandler) -> *mut *mut NativeHandler {
        if head.is_null() {
            &raw mut self.first
        } else {
            // SAFETY: the caller's; the field is pointer-aligned in GNU's
            // layout, as `next' is.
            unsafe {
                head.cast::<u8>()
                    .add(HANDLER_NEXTFREE_OFFSET)
                    .cast::<*mut NativeHandler>()
            }
        }
    }

    /// A record to push onto HEAD: the one kept there, or a new one kept
    /// there now (push_handler_nosignal's `handlerlist->nextfree').
    ///
    /// # Safety
    ///
    /// As `free_slot's.
    unsafe fn record_above(&mut self, head: *mut NativeHandler) -> *mut NativeHandler {
        // SAFETY: the caller's.
        let slot = unsafe { self.free_slot(head) };
        // SAFETY: SLOT is `first' or a live record's field.
        let record = unsafe { slot.read() };
        if !record.is_null() {
            return record;
        }
        let record = Box::into_raw(Box::new(NativeHandler {
            bytes: [0; HANDLER_SIZE],
        }));
        // SAFETY: as above; the new record's `nextfree' is null.
        unsafe { slot.write(record) };
        record
    }
}

impl Drop for HandlerRecords {
    fn drop(&mut self) {
        let mut record = self.first;
        while !record.is_null() {
            // SAFETY: each record was made by `record_above' from a Box
            // and is reached once, from the one below it; native code
            // holds none once its shell is dropped.
            let next = unsafe { NativeHandler::next_free(record) };
            drop(unsafe { Box::from_raw(record) });
            record = next;
        }
    }
}

/// The running Lisp thread's native handler list as the interpreter's
/// searches read it (eval.c has one handlerlist, which Fthrow and
/// signal_or_quit walk): the records native code pushed and has not
/// popped, innermost first, read where they are.  Each record has its
/// place among the interpreter's registrations (`active_handlers'): it
/// lies above the registration below that index and below the one at it
/// (`HandlerPlace').  None outside a native call of the interpreter.
#[derive(Clone, Copy)]
pub(crate) struct NativeHandlers {
    head: *mut NativeHandler,
}

/// A record of the running list, read through its pointer while it is
/// on the list: a walk that runs Lisp (a handler-bind handler) keeps only
/// records below the point it reached, which the handler's own pushes
/// and pops leave in place.
#[derive(Clone, Copy)]
pub(crate) struct NativeHandlerRecord {
    record: *mut NativeHandler,
}

impl NativeHandlers {
    pub(crate) fn none() -> Self {
        Self {
            head: std::ptr::null_mut(),
        }
    }

    /// The list of the active call's runtime shell (S-ACTIVE: GNU's
    /// current_thread), when the call is INTERPRETER's: a thread's shell
    /// holds its own list, and a switch parks it (`with_thread_suspended').
    pub(crate) fn of(interpreter: &Interpreter) -> Self {
        let active = ACTIVE_CALL.get();
        if active.is_null() {
            return Self::none();
        }
        // SAFETY: `with_active_call' installs the pointer only for the
        // synchronous extent in which its pointees live; the runtime is
        // reached for this statement alone.
        let active = unsafe { &*active };
        if !std::ptr::eq(active.interpreter.get(), interpreter) {
            return Self::none();
        }
        Self {
            head: unsafe { &*active.runtime }.thread.handler(),
        }
    }

    pub(crate) fn top(self) -> Option<NativeHandlerRecord> {
        (!self.head.is_null()).then_some(NativeHandlerRecord { record: self.head })
    }

    /// How many records the list holds.
    pub(crate) fn len(self) -> usize {
        std::iter::successors(self.top(), |record| record.next()).count()
    }

    /// How many records lie below the registration at INDEX: those
    /// placed at or below it.
    pub(crate) fn below_registration(self, index: usize) -> usize {
        std::iter::successors(self.top(), |record| record.next())
            .find(|record| record.place() <= index)
            .map_or(0, NativeHandlerRecord::depth)
    }

    /// Fthrow's search of the records: a CATCHER whose tag is TAG.
    pub(crate) fn catches(self, tag: Value) -> bool {
        std::iter::successors(self.top(), |record| record.next())
            .any(|record| !record.is_condition_case() && crate::lisp::types::eq(record.tag(), tag))
    }
}

impl NativeHandlerRecord {
    /// A CONDITION_CASE, else a CATCHER.
    pub(crate) fn is_condition_case(self) -> bool {
        // SAFETY: the record is on the running list (the type's doc).
        unsafe { NativeHandler::kind(self.record) == CONDITION_CASE }
    }

    /// `tag_or_ch': the catch's tag or the clause's conditions.
    pub(crate) fn tag(self) -> Value {
        // SAFETY: as `is_condition_case's; a pushed record's tag is a live
        // Lisp_Object, which the collector marks while it is on the list.
        unsafe { Value::from_word(NativeHandler::tag(self.record)) }
    }

    /// Its place among the registrations: their count at its push.
    pub(crate) fn place(self) -> usize {
        // SAFETY: as `is_condition_case's.
        unsafe { NativeHandler::place(self.record) }
    }

    /// The record below it.
    pub(crate) fn next(self) -> Option<Self> {
        // SAFETY: as `is_condition_case's.
        let next = unsafe { NativeHandler::next(self.record) };
        (!next.is_null()).then_some(Self { record: next })
    }

    /// The records at and below it.
    fn depth(self) -> usize {
        std::iter::successors(Some(self), |record| record.next()).count()
    }

    /// How many entries of the one list lie below it: the registrations
    /// below its place and the records below it.
    pub(crate) fn units_below(self) -> usize {
        self.place() + self.depth() - 1
    }
}

/// Whether the handler search that ERROR's signal made (a handler-bind
/// handler's own) passed over RECORD: eval.c's SKIP_CONDITIONS entries
/// hide the handlers from the handler's form up.
///
/// # Safety
///
/// RECORD is on the running list.
unsafe fn native_record_skipped(error: &LispError, record: *mut NativeHandler) -> bool {
    error.skipped_unit(|| NativeHandlerRecord { record }.units_below())
}

/// Native execution shell. The shared allocation can move to a different
/// shell at a suspension boundary while this thread's live call state stays
/// with its Rust/native frames. The scheduler must also switch TLS and roots;
/// transferring this payload alone is not a native context switch.
pub(crate) struct NativeRuntime {
    /// Owned by its allocation's raw pointer, not by a Box: the heap's and
    /// the collector's pointers the active call publishes are places of
    /// that pointer (`heap_pointer'), which the references `Deref' and
    /// `DerefMut' make for a statement do not end, nor does the owner's
    /// move between shells at a thread switch.  A Box would be borrowed
    /// anew at each `DerefMut' and retagged at each move.
    shared: Option<crate::lisp::eval::StateOwner<NativeSharedState>>,
    /// Owned by its allocation's raw pointer, which is the one generated
    /// code is given (`activate_thread'), as GNU's current_thread is the
    /// one pointer C and generated code reach the thread through: every
    /// reference made here for a statement is made from it.  Through a
    /// Box, each such reference would end the pointer generated code holds.
    thread: crate::lisp::eval::StateOwner<NativeThreadState>,
    /// The records of the thread's handler list (its m_handlerlist), the
    /// only place a native handler is kept.
    handler_records: HandlerRecords,
    /// The innermost call's record (`NativeCallFrame'), or null.
    call: *const NativeCallFrame,
    ephemeral_root_ranges: Vec<NativeRootRange>,
}

/// One editor's native heap and loaded-code relocation storage. GNU's
/// current-thread relocation points to a stable cell shared by all units;
/// changing threads updates that cell, not the machine code's relocation.
pub(crate) struct NativeSharedState {
    heap: NativeHeap,
    /// comp.c's `&current_thread': the cell every loaded unit's
    /// current_thread_reloc holds, owned by that pointer (StateOwner) and
    /// written through it, as `thread' is owned by the pointer in the cell.
    thread_pointer: crate::lisp::eval::StateOwner<*mut NativeThreadState>,
    /// comp.c's freloc.link_table: lent to the units and written only
    /// through `Vec::as_mut_ptr', which makes no reference to the entries,
    /// so that every unit's pointer and every write are of one pointer.
    link_table: Vec<*mut c_void>,
    linked_code: bool,
    suspended_stacks: suspension::SuspendedNativeStacks,
}

impl Drop for NativeSharedState {
    fn drop(&mut self) {
        if self.linked_code {
            // Only the final shared owner runs this, after native frames have
            // ended. Empty parked/default shells have no attached code.
            crate::lisp::alloc::vectors::close_native_units_for_runtime(
                self.thread_pointer.as_ptr().cast(),
            );
        }
    }
}

impl std::ops::Deref for NativeRuntime {
    type Target = NativeSharedState;

    /// The native call path reaches the heap, the thread cell and the link
    /// table through here several times a call; the test stays a debug
    /// assertion, as for the interpreter's shell.
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        debug_assert!(self.shared.is_some(), "native runtime shell is parked");
        // SAFETY: every runtime is built with its shared state (`Default'),
        // and only a test moves it from one shell to another (as a thread
        // switch would), using neither shell while it has none.
        unsafe { self.shared.as_deref().unwrap_unchecked() }
    }
}

impl std::ops::DerefMut for NativeRuntime {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        debug_assert!(self.shared.is_some(), "native runtime shell is parked");
        // SAFETY: as Deref's.
        unsafe { self.shared.as_deref_mut().unwrap_unchecked() }
    }
}

/// The record of a native call made from Rust, in the calling Rust frame
/// for as long as the call lasts and linked to the call it nests in
/// (`NativeRuntime::call').  GNU needs none: a C frame can be left by
/// longjmp, and each handler and specpdl entry carries what an exit to it
/// restores.  Generated code can be left only to the Rust frame that
/// called it, through ESCAPE_BUFFER.  The call's first push on the
/// handler list, unwind or root stack records that stack's depth, the
/// list's head (`note_call_push'), and until then each is as the call
/// found it,
/// so a call that pushes nothing on any of them has nothing to settle
/// when it returns: its STATE is 0.
struct NativeCallFrame {
    previous: *const NativeCallFrame,
    escape_buffer: *mut c_void,
    lisp_eval_depth: usize,
    backtrace_depth: usize,
    /// `PUSHED_HANDLERS', `PUSHED_UNWIND' and `PUSHED_ROOTS' for the
    /// stacks whose depths below are recorded, and `PENDING_ERROR' once
    /// PENDING_ERROR holds the call's signal.
    state: Cell<u8>,
    /// The thread's handler list as the call's first push found it: the
    /// call's own records are those above it.
    handler_base: Cell<*mut NativeHandler>,
    unwind_depth: Cell<usize>,
    ephemeral_root_depth: Cell<usize>,
    /// Written by `remember_error' and taken by `settle_call_frame',
    /// which every call's end reaches while it is set: the record needs
    /// no drop of its own.
    pending_error: ManuallyDrop<UnsafeCell<Option<LispError>>>,
}

const PUSHED_HANDLERS: u8 = 1;
const PUSHED_UNWIND: u8 = 2;
const PUSHED_ROOTS: u8 = 4;
const PENDING_ERROR: u8 = 8;

impl NativeCallFrame {
    /// The record of a call nested in PREVIOUS (null for none), left
    /// through ESCAPE_BUFFER to a caller at the interpreter's
    /// LISP_EVAL_DEPTH and BACKTRACE_DEPTH (its frame count).
    #[inline(always)]
    fn new(
        previous: *const NativeCallFrame,
        escape_buffer: *mut c_void,
        lisp_eval_depth: usize,
        backtrace_depth: usize,
    ) -> Self {
        Self {
            previous,
            escape_buffer,
            lisp_eval_depth,
            backtrace_depth,
            state: Cell::new(0),
            handler_base: Cell::new(std::ptr::null_mut()),
            unwind_depth: Cell::new(0),
            ephemeral_root_depth: Cell::new(0),
            pending_error: ManuallyDrop::new(UnsafeCell::new(None)),
        }
    }

    /// The depth of the stack that KIND (`PUSHED_UNWIND' or
    /// `PUSHED_ROOTS') names when the call began: the one recorded at its
    /// first push there, else LEN, the stack's own.
    #[inline(always)]
    fn depth(&self, kind: u8, len: usize) -> usize {
        debug_assert_ne!(kind, PUSHED_HANDLERS);
        if self.state.get() & kind == 0 {
            return len;
        }
        match kind {
            PUSHED_UNWIND => self.unwind_depth.get(),
            _ => self.ephemeral_root_depth.get(),
        }
    }

    /// The handler list's head when the call began: the one its first
    /// push found, else HEAD, the list's own.
    #[inline(always)]
    fn handler_base(&self, head: *mut NativeHandler) -> *mut NativeHandler {
        if self.state.get() & PUSHED_HANDLERS == 0 {
            return head;
        }
        self.handler_base.get()
    }

    fn pending_error(&self) -> Option<&LispError> {
        if self.state.get() & PENDING_ERROR == 0 {
            return None;
        }
        // SAFETY: only `remember_error' and `take_pending_error' change
        // the slot, and neither runs while this reference is held: both
        // are steps of the one thread that owns the call.
        unsafe { (*self.pending_error.get()).as_ref() }
    }

    fn take_pending_error(&self) -> Option<LispError> {
        self.state.set(self.state.get() & !PENDING_ERROR);
        // SAFETY: as `pending_error's.
        unsafe { (*self.pending_error.get()).take() }
    }
}

/// The call records of a runtime from the innermost out
/// (`NativeRuntime::call_frames').
#[derive(Clone, Copy)]
struct CallFrames<'a> {
    next: *const NativeCallFrame,
    _call: PhantomData<&'a NativeCallFrame>,
}

impl<'a> CallFrames<'a> {
    /// The records from the innermost, HEAD (`NativeRuntime::call'),
    /// borrowed so that none is unlinked while they are read.
    fn of(head: &'a *const NativeCallFrame) -> Self {
        Self {
            next: *head,
            _call: PhantomData,
        }
    }
}

impl<'a> Iterator for CallFrames<'a> {
    type Item = &'a NativeCallFrame;

    fn next(&mut self) -> Option<Self::Item> {
        // SAFETY: a linked record stays in its caller's frame until it is
        // unlinked (`finish_frame'), which the borrow of the head excludes.
        let frame = unsafe { self.next.as_ref() }?;
        self.next = frame.previous;
        Some(frame)
    }
}

#[derive(Clone, Copy)]
struct NativeRootRange {
    start: *const NativeWord,
    len: usize,
}

impl Default for NativeRuntime {
    fn default() -> Self {
        let thread = crate::lisp::eval::StateOwner::new(NativeThreadState::default());
        let thread_pointer = crate::lisp::eval::StateOwner::new(thread.as_ptr());
        Self {
            shared: Some(crate::lisp::eval::StateOwner::new(NativeSharedState {
                heap: NativeHeap::new(),
                thread_pointer,
                link_table: runtime_link_table(),
                linked_code: false,
                suspended_stacks: suspension::SuspendedNativeStacks::default(),
            })),
            thread,
            handler_records: HandlerRecords {
                first: std::ptr::null_mut(),
            },
            call: std::ptr::null(),
            ephemeral_root_ranges: Vec::new(),
        }
    }
}

impl NativeRuntime {
    /// The heap as a place of the shared state's own pointer, for the
    /// active call to publish (`with_active_call'): no reference to the
    /// shared state is made on the way.
    #[inline(always)]
    fn heap_pointer(&self) -> *mut NativeHeap {
        debug_assert!(self.shared.is_some(), "native runtime shell is parked");
        // SAFETY: as Deref's: the shell holds its shared state, whose
        // pointer is its live allocation's.
        unsafe { &raw mut (*self.shared.as_ref().unwrap_unchecked().as_ptr()).heap }
    }

    pub(crate) fn is_pristine(&self) -> bool {
        self.call.is_null()
            && !self.linked_code
            && self.ephemeral_root_ranges.is_empty()
            && self.suspended_stacks.is_empty()
            && self.thread.handler().is_null()
            && self.heap.is_empty()
    }

    /// thread.c's `current_thread = self': this shell's thread state is
    /// the one the loaded units' current_thread_reloc reaches.
    fn activate_thread(&mut self) {
        *self.thread_pointer = self.thread.as_ptr();
    }

    /// The record of a call made now from INTERPRETER, left through
    /// ESCAPE_BUFFER, for `begin_call'.
    #[inline(always)]
    fn new_call_frame(
        &self,
        escape_buffer: *mut c_void,
        interpreter: &Interpreter,
    ) -> NativeCallFrame {
        NativeCallFrame::new(
            self.call,
            escape_buffer,
            interpreter.lisp_eval_depth,
            interpreter.backtrace_frames_len(),
        )
    }

    /// The start of the call that FRAME records (`new_call_frame'), which
    /// stays where it is until `finish_call' or `finish_escaped_call'
    /// ends the call.
    #[inline(always)]
    fn begin_call(&mut self, frame: &NativeCallFrame) {
        self.activate_thread();
        self.heap.begin_call();
        self.link_call_frame(frame);
    }

    /// `begin_call's link alone, for a call nested in an active call of
    /// this runtime (`invoke_nested_fixed').
    #[inline(always)]
    fn link_call_frame(&mut self, frame: &NativeCallFrame) {
        debug_assert!(std::ptr::eq(frame.previous, self.call));
        self.call = frame;
    }

    /// The innermost call's record.
    #[inline(always)]
    fn current_call(&self) -> Option<&NativeCallFrame> {
        // SAFETY: as `CallFrames::next's.
        unsafe { self.call.as_ref() }
    }

    fn call_frames(&self) -> CallFrames<'_> {
        CallFrames::of(&self.call)
    }

    /// The handler list's head when the innermost call began
    /// (`NativeCallFrame::handler_base'), or the head with no call: the
    /// call's own records are those above it.
    fn call_handler_base(&self) -> *mut NativeHandler {
        let head = self.thread.handler();
        self.current_call()
            .map_or(head, |call| call.handler_base(head))
    }

    /// The depth of INTERPRETER's specpdl when the innermost call began:
    /// its entries lie above it.
    fn call_specpdl_depth(&self, interpreter: &Interpreter) -> usize {
        let len = interpreter.specpdl_index();
        self.current_call()
            .map_or(len, |call| call.depth(PUSHED_UNWIND, len))
    }

    /// Before a push on the stack that KIND (a `PUSHED_' bit) names:
    /// the stack's depth, or the handler list's head, if this is the
    /// innermost call's first push there.
    #[inline(always)]
    fn note_call_push(&self, kind: u8) {
        let Some(call) = self.current_call() else {
            return;
        };
        let state = call.state.get();
        if state & kind != 0 {
            return;
        }
        call.state.set(state | kind);
        match kind {
            PUSHED_HANDLERS => call.handler_base.set(self.thread.handler()),
            _ => call
                .ephemeral_root_depth
                .set(self.ephemeral_root_ranges.len()),
        }
    }

    /// `note_call_push' before a push on INTERPRETER's specpdl: its depth,
    /// if this is the innermost call's first entry there.
    #[inline(always)]
    fn note_specpdl_push(&self, interpreter: &Interpreter) {
        let Some(call) = self.current_call() else {
            return;
        };
        let state = call.state.get();
        if state & PUSHED_UNWIND != 0 {
            return;
        }
        call.state.set(state | PUSHED_UNWIND);
        call.unwind_depth.set(interpreter.specpdl_index());
    }

    fn collect_native_heap_now(
        &mut self,
        stack_top: *const NativeWord,
        interpreter: &mut Interpreter,
        environment: &Env,
    ) {
        // Persistent native data is reached through each live unit's seven
        // Lisp fields, as in comp.c. Only active ephemeral load ranges and
        // active/suspended execution stacks are additional native roots;
        // the handler list's records are marked as Lisp roots
        // (thread.c:mark_one_thread).
        let mut roots = Vec::new();
        for range in &self.ephemeral_root_ranges {
            if range.len != 0 {
                roots.extend(unsafe { std::slice::from_raw_parts(range.start, range.len) });
            }
        }
        self.suspended_stacks.append_words(&mut roots);
        let lisp_roots = suspension::NativeLispRoots {
            handlers: self.thread.handler(),
            calls: CallFrames::of(&self.call),
        };
        let heap = &mut self
            .shared
            .as_mut()
            .expect("the collecting runtime owns its shared heap")
            .heap;
        interpreter.with_lisp_stack_roots(&lisp_roots, |interpreter| {
            heap.collect(stack_top, &roots, interpreter, environment)
        })
    }

    pub(crate) fn begin_garbage_collection(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &Env,
    ) {
        // alloc.c:flush_stack_call_func at the collection's entry: the
        // stack top for both the native word scan and the Lisp mark.
        crate::lisp::alloc::flush_stack_call_func(|| {
            let stack_top = crate::lisp::alloc::stack_top() as *const NativeWord;
            self.collect_native_heap_now(stack_top, interpreter, environment)
        })
    }

    pub(crate) fn garbage_collection_maybe_due(&mut self, factor: i64) -> bool {
        self.heap.collection_maybe_due(factor)
    }

    /// lisp.h:maybe_gc's counter test for the ordinary interpreter.
    pub(crate) fn garbage_collection_might_be_due(&mut self) -> bool {
        self.heap.collection_might_be_due()
    }

    pub(crate) fn garbage_collection_cannot_be_due(&self) -> bool {
        self.heap.collection_cannot_be_due()
    }

    /// The counters of a process that starts from a dump, once the image
    /// is loaded (see `NativeGcState::baseline_after_image_load').
    pub(crate) fn garbage_collection_baseline_after_image_load(&mut self) {
        self.heap.baseline_after_image_load();
    }

    /// alloc.c:maybe_garbage_collect's retuned test for the ordinary
    /// interpreter.
    pub(crate) fn garbage_collection_due(
        &mut self,
        threshold: i64,
        percentage: Option<f64>,
    ) -> bool {
        self.heap.collection_due(threshold, percentage)
    }

    pub(crate) fn bump_consing_until_gc(&mut self, threshold: i64, percentage: Option<f64>) {
        self.heap.bump_consing_until_gc(threshold, percentage);
    }

    pub(crate) fn lower_consing_until_gc(&mut self, limit: i64) {
        self.heap.lower_consing_until_gc(limit);
    }

    pub(crate) fn garbage_collection_finished(
        &mut self,
        live_bytes: usize,
        threshold: i64,
        percentage: Option<f64>,
    ) {
        self.heap
            .collection_finished(live_bytes, threshold, percentage);
    }

    pub(crate) fn push_ephemeral_root_range(&mut self, start: *const NativeWord, len: usize) {
        if len != 0 {
            self.note_call_push(PUSHED_ROOTS);
            self.ephemeral_root_ranges
                .push(NativeRootRange { start, len });
        }
    }

    pub(crate) fn pop_ephemeral_root_range(&mut self, len: usize) {
        if len != 0 {
            self.ephemeral_root_ranges
                .pop()
                .expect("ephemeral native root range stack is balanced");
        }
    }

    pub(crate) fn current_thread_relocation_address(&self) -> *const c_void {
        self.thread_pointer.as_ptr().cast_const().cast()
    }

    pub(crate) fn current_thread_relocation(&mut self) -> *mut c_void {
        // Rust image templates cannot duplicate live machine-code pointers
        // into this stable runtime cell. This is a host clone constraint,
        // not an object registry or a GC root.
        self.linked_code = true;
        self.thread_pointer.as_ptr().cast()
    }

    pub(crate) fn pure_relocation(&self) -> *mut c_void {
        usize::MAX as *mut c_void
    }

    pub(crate) fn function_link_table(&mut self) -> *mut c_void {
        self.link_table.as_mut_ptr().cast()
    }

    pub(crate) fn install_trampoline(
        &mut self,
        subroutine_index: usize,
        target: *mut c_void,
    ) -> Result<(), String> {
        const HELPER_COUNT: usize = 15;
        let slot = HELPER_COUNT
            .checked_add(subroutine_index)
            .ok_or_else(|| "native trampoline link-table index overflow".to_string())?;
        if slot >= self.link_table.len() {
            return Err("native trampoline subroutine is outside the runtime ABI".to_string());
        }
        // SAFETY: SLOT is in the table, whose buffer never moves (it never
        // grows); written in place through the pointer the units hold, as
        // comp.c writes freloc.link_table.
        unsafe { self.link_table.as_mut_ptr().add(slot).write(target) };
        Ok(())
    }

    /// The value a relocation word written by `encode_relocations` stands
    /// for, as comp.c reads `*saved_cu` back from an already loaded unit.
    pub(crate) fn decode_relocation(&mut self, word: NativeWord) -> Result<Value, LispError> {
        self.heap
            .decode(word)
            .map_err(|error| super::lisp::native_ice(&error))
    }

    pub(crate) fn encode_relocations(
        &mut self,
        values: &[Value],
    ) -> Result<Vec<NativeWord>, LispError> {
        values
            .iter()
            .map(|value| {
                self.heap
                    .encode(value)
                    .map_err(|error| super::lisp::native_ice(&error))
            })
            .collect()
    }

    pub(crate) fn invoke(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        convention: NativeCallingConvention,
        arguments: &[Value],
    ) -> Result<Value, LispError> {
        if target.is_null() {
            return Err(super::lisp::native_ice(
                "attempted to call a null native function",
            ));
        }
        if matches!(convention, NativeCallingConvention::Fixed) {
            if arguments.len() > 8 {
                return Err(super::lisp::native_ice(
                    "fixed native function exceeds the eight-register ABI",
                ));
            }
            return self.invoke_fixed(interpreter, environment, target, arguments);
        }

        let mut slot = MaybeUninit::uninit();
        let invocation = NativeInvocation::init(&mut slot, target, &[]);
        let frame = self.new_call_frame(invocation.jump_buffer(), interpreter);
        self.begin_call(&frame);

        // MANY retains owned, writable argument storage for its pointer ABI;
        // no native pointer aliases the caller's shared Rust Value slice.
        let mut encoded = smallvec::SmallVec::<[NativeWord; 8]>::new();
        for argument in arguments {
            let word = match self.heap.encode(argument) {
                Ok(word) => word,
                Err(error) => {
                    let finish = self.finish_call(interpreter, &frame);
                    finish?;
                    return Err(super::lisp::native_ice(&error));
                }
            };
            encoded.push(word);
        }
        invocation.arguments[0] = encoded.len();
        invocation.arguments[1] = encoded.as_ptr() as NativeWord;
        self.run_invocation(interpreter, environment, invocation, &frame)
    }

    /// `invoke' of a fixed-arity TARGET, not null, with at most eight
    /// ARGUMENTS.  eval.c:funcall_subr passes the authoritative
    /// Lisp_Object words directly to a fixed-arity entry: `init' fills
    /// the trampoline's register slots with them.
    #[inline(never)]
    pub(crate) fn invoke_fixed(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        arguments: &[Value],
    ) -> Result<Value, LispError> {
        let mut slot = MaybeUninit::uninit();
        let invocation = NativeInvocation::init(&mut slot, target, arguments);
        let frame = self.new_call_frame(invocation.jump_buffer(), interpreter);
        self.begin_call(&frame);
        self.run_invocation(interpreter, environment, invocation, &frame)
    }

    /// `invoke_fixed' of a TARGET whose arguments all travel in registers
    /// (at most six, its maximum among them): the call made from this
    /// frame by `call_fixed_registers', its escape record here.  A call
    /// nested in an active call of this runtime and interpreter, on its
    /// stack, changes only the active call's record (`is_nested_call').
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(never)]
    pub(crate) fn invoke_fixed_registers(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        arguments: &[Value],
    ) -> Result<Value, LispError> {
        // SAFETY: the caller's maximum is at most six, and the frame
        // `invoke_registers' links holds the buffer until it is unlinked.
        unsafe {
            self.invoke_registers(interpreter, environment, FixedRegisters(target, arguments))
        }
    }

    /// `invoke_fixed_registers' of a TARGET that takes its arguments as a
    /// vector (MANY): eval.c:funcall_subr's `aMANY (numargs, args)', the
    /// COUNT arguments at ADDRESS.
    ///
    /// # Safety
    ///
    /// TARGET is a generated function taking a count and a vector, and
    /// ADDRESS addresses COUNT arguments that it may read and write until
    /// the call returns, no reference to them being used meanwhile.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(never)]
    pub(crate) unsafe fn invoke_many_registers(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        count: usize,
        address: *mut Value,
    ) -> Result<Value, LispError> {
        // SAFETY: the caller's; the buffer as in `invoke_fixed_registers'.
        unsafe {
            self.invoke_registers(
                interpreter,
                environment,
                ManyRegisters(target, count, address),
            )
        }
    }

    /// The frame, the active call and the escape record around CALL,
    /// one register call (`invoke_fixed_registers',
    /// `invoke_many_registers').
    ///
    /// # Safety
    ///
    /// CALL's target and arguments are as `RegisterCall::call' requires.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(always)]
    unsafe fn invoke_registers(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        call: impl RegisterCall,
    ) -> Result<Value, LispError> {
        let mut escape = EscapeBuffer(MaybeUninit::uninit());
        let buffer = std::ptr::from_mut(&mut escape);
        let frame = self.new_call_frame(buffer.cast(), interpreter);
        self.begin_call(&frame);
        let previous = ACTIVE_CALL.get();
        let (word, escaped) = if is_nested_call(previous, self, interpreter) {
            let mut active = ActiveCall {
                interpreter: Cell::new(interpreter),
                environment: Cell::new(environment),
                runtime: self,
                previous,
            };
            ACTIVE_CALL.set(&mut active);
            // SAFETY: the caller's, and the frame linked above holds
            // BUFFER until it is unlinked below.
            let answer = unsafe { call.call(buffer) };
            ACTIVE_CALL.set(previous);
            answer
        } else {
            // SAFETY: as in the nested case.
            with_active_call(interpreter, environment, self, || unsafe {
                call.call(buffer)
            })
        };
        if escaped {
            return self.finish_escaped_call(interpreter, &frame);
        }
        // SAFETY: as `decode_result's: the returned word still belongs to
        // the protected activation.
        let result = unsafe { Value::from_word(word) };
        self.finish_call_inline(interpreter, &frame)?;
        Ok(result)
    }

    /// `invoke_fixed_registers' for a call NESTED in the active call of
    /// this runtime (`NestedCall::runtime'), inline in its caller: the
    /// frame linked, the active call's record naming ENVIRONMENT while
    /// the callee runs, the frame unlinked.  The thread is activated and
    /// the heap's depth counted by the active call already.
    ///
    /// # Safety
    ///
    /// NESTED is the active call of this runtime and INTERPRETER, and
    /// TARGET a generated function taking at most six arguments, among
    /// them ARGUMENTS.  DEPTHS are INTERPRETER's Ffuncall depth and
    /// backtrace frame count.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(always)]
    pub(crate) unsafe fn invoke_nested_fixed(
        nested: NestedCall,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        arguments: &[Value],
        depths: (usize, usize),
    ) -> Result<Value, LispError> {
        // SAFETY: as the caller's; the frame `invoke_nested' links holds
        // the buffer until it is unlinked.
        unsafe {
            Self::invoke_nested(
                nested,
                interpreter,
                environment,
                depths,
                FixedRegisters(target, arguments),
            )
        }
    }

    /// `invoke_nested_fixed' of a TARGET that takes its arguments as a
    /// vector (MANY): the COUNT arguments at ADDRESS.
    ///
    /// # Safety
    ///
    /// As `invoke_nested_fixed's, TARGET a generated function taking a
    /// count and a vector; ADDRESS addresses COUNT arguments that it may
    /// read and write until the call returns, no reference to them being
    /// used meanwhile.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(always)]
    pub(crate) unsafe fn invoke_nested_many(
        nested: NestedCall,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        target: *const c_void,
        (count, address): (usize, *mut Value),
        depths: (usize, usize),
    ) -> Result<Value, LispError> {
        // SAFETY: as the caller's.
        unsafe {
            Self::invoke_nested(
                nested,
                interpreter,
                environment,
                depths,
                ManyRegisters(target, count, address),
            )
        }
    }

    /// The frame and the active call's record around CALL, one register
    /// call (`invoke_nested_fixed', `invoke_nested_many').
    ///
    /// # Safety
    ///
    /// NESTED is the active call of INTERPRETER, DEPTHS are INTERPRETER's
    /// Ffuncall depth and backtrace frame count, and CALL's target and
    /// arguments are as `RegisterCall::call' requires.
    ///
    /// The runtime is NESTED's, reached through its pointer for each
    /// statement: the callee's helpers make their own references from that
    /// pointer, so none is held here across the call (S-DERIVED).
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[inline(always)]
    unsafe fn invoke_nested(
        nested: NestedCall,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        depths: (usize, usize),
        call: impl RegisterCall,
    ) -> Result<Value, LispError> {
        let mut escape = EscapeBuffer(MaybeUninit::uninit());
        let buffer = std::ptr::from_mut(&mut escape);
        let runtime = nested.runtime();
        // SAFETY: the active call's runtime, live for its extent; no
        // reference to it is live in this frame.
        let frame = NativeCallFrame::new(
            unsafe { (*runtime).call },
            buffer.cast(),
            depths.0,
            depths.1,
        );
        unsafe { &mut *runtime }.link_call_frame(&frame);
        // The active call already names this runtime: the callee's record
        // is that one naming this frame's INTERPRETER and ENVIRONMENT,
        // written in place while the callee runs, the active call being
        // suspended in it.  The interpreter is the one it named, by this
        // frame's own pointer (S-DERIVED).
        // SAFETY: as `NestedCall::of's read.
        let record = unsafe { &*nested.0 };
        let outer_environment = record.environment.replace(environment);
        let outer_interpreter = record.interpreter.replace(interpreter);
        // SAFETY: the caller's; the frame linked above holds BUFFER until
        // it is unlinked below.
        let (word, escaped) = unsafe { call.call(buffer) };
        // Every call nested in the callee put this frame's pointers back.
        debug_assert!(std::ptr::eq(record.interpreter.get(), interpreter));
        debug_assert!(std::ptr::eq(record.environment.get(), environment));
        record.interpreter.set(outer_interpreter);
        record.environment.set(outer_environment);
        // SAFETY: as above, after the call.
        if escaped {
            return unsafe { &mut *runtime }.finish_escaped_frame(interpreter, &frame, false);
        }
        // SAFETY: as `decode_result's: the returned word still belongs to
        // the protected activation.
        let result = unsafe { Value::from_word(word) };
        unsafe { &mut *runtime }.finish_frame(interpreter, &frame, false)?;
        Ok(result)
    }

    /// The rest of `invoke' once FRAME is linked: the trampoline's call
    /// through INVOCATION and the frame's unlinking.
    #[inline(always)]
    fn run_invocation(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        invocation: &mut NativeInvocation,
        frame: &NativeCallFrame,
    ) -> Result<Value, LispError> {
        let escaped = with_active_call(interpreter, environment, self, || unsafe {
            invoke_platform(invocation)
        });
        let escaped = match escaped {
            Ok(escaped) => escaped,
            Err(error) => {
                let finish = self.finish_call(interpreter, frame);
                finish?;
                return Err(super::lisp::native_ice(&error));
            }
        };
        if escaped {
            return self.finish_escaped_call(interpreter, frame);
        }
        let result = self
            .heap
            .decode_result(invocation.result)
            .map_err(|error| super::lisp::native_ice(&error));
        let finish = self.finish_call_inline(interpreter, frame);
        let result = result?;
        finish?;
        Ok(result)
    }

    /// `finish_call' after a jump to the trampoline's escape record, which
    /// leaves the signal in the frame's pending error.
    #[cold]
    #[inline(never)]
    fn finish_escaped_call(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
    ) -> Result<Value, LispError> {
        self.finish_escaped_frame(interpreter, frame, true)
    }

    /// `finish_escaped_call', the heap's depth left alone unless
    /// HEAP_CALL (`begin_call').
    #[cold]
    #[inline(never)]
    fn finish_escaped_frame(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
        heap_call: bool,
    ) -> Result<Value, LispError> {
        match self.finish_frame(interpreter, frame, heap_call) {
            Err(error) => Err(error),
            Ok(()) => Err(super::lisp::native_ice(
                "native function escaped without a pending Lisp error",
            )),
        }
    }

    /// The end of the call that FRAME records (`begin_call').
    #[inline(never)]
    fn finish_call(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
    ) -> Result<(), LispError> {
        self.finish_call_inline(interpreter, frame)
    }

    /// `finish_call', inline in an ordinary return.
    #[inline(always)]
    fn finish_call_inline(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
    ) -> Result<(), LispError> {
        self.finish_frame(interpreter, frame, true)
    }

    /// `finish_call', the heap's depth left alone unless HEAP_CALL
    /// (`begin_call').  FRAME is unlinked; a call that pushed on none of
    /// the stacks and has no pending error (its state 0) has left them as
    /// it found them, the native handler list included, and the rest is
    /// `settle_call_frame's.
    #[inline(always)]
    fn finish_frame(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
        heap_call: bool,
    ) -> Result<(), LispError> {
        debug_assert!(
            std::ptr::eq(self.call, frame),
            "native call records end innermost first"
        );
        self.call = frame.previous;
        let state = frame.state.get();
        let result = if state == 0 {
            Ok(())
        } else {
            self.settle_call_frame(interpreter, frame, state)
        };
        if heap_call {
            self.heap.end_call();
        }
        result
    }

    /// `finish_frame' of a call whose STATE records pushes or a pending
    /// error: the root ranges cut back to the call's depth, the handler
    /// list and the unwind stack checked at theirs, and the pending error
    /// answered.
    #[inline(never)]
    fn settle_call_frame(
        &mut self,
        interpreter: &mut Interpreter,
        frame: &NativeCallFrame,
        state: u8,
    ) -> Result<(), LispError> {
        if state & PUSHED_ROOTS != 0 {
            self.ephemeral_root_ranges
                .truncate(frame.ephemeral_root_depth.get());
        }
        let head = self.thread.handler();
        let specpdl = interpreter.specpdl_index();
        if frame.handler_base(head) != head || frame.depth(PUSHED_UNWIND, specpdl) != specpdl {
            return Err(super::lisp::native_ice(
                "generated function returned with an unbalanced dynamic stack",
            ));
        }
        match frame.take_pending_error() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn remember_error(&mut self, error: LispError) {
        let Some(call) = self.current_call() else {
            std::process::abort();
        };
        if call.state.get() & PENDING_ERROR == 0 {
            // SAFETY: as `NativeCallFrame::pending_error's.
            unsafe { *call.pending_error.get() = Some(error) };
            call.state.set(call.state.get() | PENDING_ERROR);
        }
    }

    /// The innermost of the innermost call's handlers that ERROR exits
    /// to: eval.c:Fthrow's CATCHER of the thrown tag, signal_or_quit's
    /// CONDITION_CASE whose conditions name the signal's (find_handler_clause),
    /// one its search passed over (a handler-bind handler's signal)
    /// excepted.  The call's records are those above the head its first
    /// push found (`call_handler_base').
    fn matching_handler(
        &mut self,
        interpreter: &mut Interpreter,
        environment: &Env,
        error: &LispError,
    ) -> Option<*mut NativeHandler> {
        let is_throw = matches!(error.kind(), LispErrorKind::Throw(_, _));
        let terminate = matches!(error.kind(), LispErrorKind::Terminate(_));
        let conditions = if is_throw || terminate {
            crate::lisp::eval::ConditionNames::new()
        } else {
            interpreter.error_condition_names_of(&error.condition_symbol())
        };
        let base = self.call_handler_base();
        let mut record = self.thread.handler();
        while record != base {
            // SAFETY: a record above the call's base is on the thread's
            // list, one of this shell's.
            let (kind, tag) = unsafe { (NativeHandler::kind(record), NativeHandler::tag(record)) };
            // SAFETY: a pushed record's tag is a live Lisp_Object, which
            // the collector marks while the record is on the list.
            let tag = unsafe { Value::from_word(tag) };
            let matches = match (kind, error.kind()) {
                (CATCHER, LispErrorKind::Throw(thrown, _)) => {
                    crate::lisp::primitives::values_eq_in_env(
                        interpreter,
                        &tag,
                        thrown,
                        environment,
                    )
                }
                (CONDITION_CASE, _) if !is_throw && !terminate => {
                    // SAFETY: as above.
                    !unsafe { native_record_skipped(error, record) }
                        && Interpreter::clause_head_matches(&tag, &conditions)
                }
                _ => false,
            };
            if matches {
                return Some(record);
            }
            // SAFETY: as above.
            record = unsafe { NativeHandler::next(record) };
        }
        None
    }

    /// Prepare GNU's `unwind_to_catch` transition and return the exact jmp
    /// buffer that the generated `_setjmp` initialized.  A null result means
    /// the outer native-call escape is not installed yet; capability remains
    /// disabled in that state.
    ///
    /// The runtime is reached through RUNTIME for each statement: an undo
    /// between them can run Lisp, and native code it calls makes its own
    /// references from the active call's pointer (S-DERIVED).  INTERPRETER
    /// and ENVIRONMENT are the undo's: every frame under it is theirs.
    ///
    /// # Safety
    ///
    /// RUNTIME is the active call's runtime, live for the call, with no
    /// reference made from it live in the caller.
    unsafe fn prepare_nonlocal_exit(
        runtime: *mut NativeRuntime,
        interpreter: &mut Interpreter,
        environment: &mut Env,
        mut error: LispError,
    ) -> *mut c_void {
        // SAFETY (each `&*runtime' and `&mut *runtime' below): the
        // caller's; the reference ends with its statement, or before the
        // next undo.
        let Some((lisp_eval_depth, backtrace_depth, escape_buffer)) =
            unsafe { &*runtime }.current_call().map(|call| {
                (
                    call.lisp_eval_depth,
                    call.backtrace_depth,
                    call.escape_buffer,
                )
            })
        else {
            std::process::abort();
        };
        // The call's records are those above BASE: generated code may
        // have popped some (`m_handlerlist = m_handlerlist->next'), and
        // the list is read as it is now, as GNU searches it.
        let base = unsafe { &*runtime }.call_handler_base();
        let unwind_depth = unsafe { &*runtime }.call_specpdl_depth(interpreter);
        'dispatch: loop {
            let target =
                unsafe { &mut *runtime }.matching_handler(interpreter, environment, &error);
            // eval.c:unwind_to_catch unbinds to EACH handler's pdlcount
            // before removing that handler. Cleanup may throw or signal to
            // an inner handler that the original exit was going to bypass.
            // Removing all inner handlers first changes that control flow.
            loop {
                let head = unsafe { &*runtime }.thread.handler();
                if head == base || Some(head) == target {
                    break;
                }
                // SAFETY: HEAD is above the call's base, a record on the
                // list; an undo's pushes and pops above it are balanced.
                let boundary = unsafe { NativeHandler::unwind_depth(head) };
                while interpreter.specpdl_index() > boundary {
                    // The error is not in pending_error or handler storage
                    // yet. Cleanup can collect its boxed Lisp payload.
                    let result = interpreter.with_lisp_stack_roots(&error, |interpreter| {
                        Self::unwind_one(interpreter, environment)
                    });
                    if let Err(unwind_error) = result {
                        error = unwind_error;
                        continue 'dispatch;
                    }
                }
                // SAFETY: as above.
                let next = unsafe { NativeHandler::next(head) };
                unsafe { &mut *runtime }.thread.set_handler(next);
            }
            // SAFETY: TARGET is the head, a record on the list.
            let boundary = target.map_or(unwind_depth, |record| unsafe {
                NativeHandler::unwind_depth(record)
            });
            while interpreter.specpdl_index() > boundary {
                let result = interpreter.with_lisp_stack_roots(&error, |interpreter| {
                    Self::unwind_one(interpreter, environment)
                });
                if let Err(unwind_error) = result {
                    error = unwind_error;
                    continue 'dispatch;
                }
            }
            // No undo is left: the rest runs no Lisp.
            let shell = unsafe { &mut *runtime };
            let Some(target) = target else {
                interpreter.lisp_eval_depth = lisp_eval_depth;
                interpreter.truncate_backtrace_frames(backtrace_depth);
                shell.remember_error(error);
                return escape_buffer;
            };
            let value = match error.kind() {
                LispErrorKind::Throw(_, value) => value,
                LispErrorKind::Terminate(_) => unreachable!("termination cannot match a handler"),
                _ => &crate::lisp::eval::error_condition_value(&error),
            };
            let encoded = match shell.heap.encode(value) {
                Ok(encoded) => encoded,
                Err(encode_error) => {
                    shell.remember_error(super::lisp::native_ice(&encode_error));
                    return escape_buffer;
                }
            };
            // SAFETY: TARGET is the list's head, a record of the call
            // (unwind_to_catch: `catch->val = value', the depths restored,
            // then the jump to `catch->jmp').
            unsafe {
                interpreter.lisp_eval_depth = NativeHandler::lisp_eval_depth(target);
                interpreter.truncate_backtrace_frames(NativeHandler::backtrace_depth(target));
                NativeHandler::set_value(target, encoded);
                return target.cast::<u8>().add(HANDLER_JMP_OFFSET).cast();
            }
        }
    }

    /// record_unwind_protect and its kin: ACTION on INTERPRETER's
    /// specpdl, where the call's bindings are.
    fn record_unwind(&mut self, interpreter: &mut Interpreter, action: UnwindAction) {
        self.note_specpdl_push(interpreter);
        interpreter.record_unwind(action);
    }

    /// unbind_to's step over the innermost entry of INTERPRETER's specpdl,
    /// one of the call's own.  The undo can run Lisp, so it is given no
    /// runtime: native code under it reaches the active call's own.
    fn unwind_one(interpreter: &mut Interpreter, environment: &mut Env) -> Result<(), LispError> {
        let Some(entry) = interpreter.pop_specpdl_entry() else {
            return Err(super::lisp::native_ice(
                "native byte-unbind exceeded the dynamic binding stack",
            ));
        };
        // GNU's specpdl interleaves backtraces and unwind records. Retire
        // younger activations before a cleanup or variable watcher runs.
        interpreter.truncate_backtrace_frames(entry.backtrace_depth());
        interpreter.undo_specpdl_entry(entry, environment)
    }
}

/// The subr at INDEX called with ARGUMENTS through its own entry, its
/// `function' field, as native code calls it through comp.c's freloc
/// slot, with no active call: for a subr of fixed arity whose entry reads
/// nothing but its argument words.  None past the table.
#[cfg(test)]
fn invoke_context_free_subr(index: usize, arguments: &[NativeWord]) -> Option<NativeWord> {
    let subroutine = super::abi::native_subrs().get(index)?;
    // SAFETY: the caller's: a subr of fixed arity given as many words,
    // whose entry reads nothing else.
    Some(unsafe {
        call_word_target(
            subroutine.function.get(),
            NativeCallingConvention::Fixed,
            NativeArgs::of(arguments),
        )
    })
}

/// data.c:Fsymbol_function's read of a symbol's function cell (nil when
/// void), for a word naming a symbol cell; nil, t, a positioned symbol and
/// a wrong type take the general path.
#[inline(always)]
fn symbol_function_cell(word: NativeWord) -> Option<NativeWord> {
    // SAFETY: the caller's argument word is live.
    unsafe { Value::from_word(word) }
        .symbol_cell()
        .map(|symbol| symbol.cell().function.get().word())
}

/// The subr at INDEX of the ABI's table called with ARGUMENTS by its own
/// path (`invoke_other_subr'), as funcall_subr calls a subr: the
/// UNEVALLED entries and the cases the entries of their own decline.
/// Out of line, so that a caller's loop (mapcar1's) keeps its registers
/// for the usual case.
#[inline(never)]
pub(crate) fn invoke_subr(index: usize, arguments: &[NativeWord]) -> NativeWord {
    let Some(subroutine) = super::abi::native_subrs().get(index) else {
        return invoke_subr_outside_abi();
    };
    invoke_other_subr(subroutine, arguments)
}

/// `invoke_subr' of a subr outside the defsubr table, whose entry passes
/// itself.
pub(crate) fn invoke_subr_object(
    subroutine: &'static super::abi::NativeSubr,
    arguments: &[NativeWord],
) -> NativeWord {
    invoke_other_subr(subroutine, arguments)
}

/// `invoke_subr' of SUBROUTINE: its own entry.  The usual call -- the
/// subr's body (its constant direct entry) taking this many arguments --
/// holds nothing across the subr but its result, as native code's call
/// through the freloc table does, so it saves no registers: any other
/// case is `invoke_other_subr_slow's, and a signal finds the active call
/// again.
#[inline(never)]
fn invoke_other_subr(
    subroutine: &'static super::abi::NativeSubr,
    arguments: &[NativeWord],
) -> NativeWord {
    let active = ACTIVE_CALL.get();
    if active.is_null() {
        std::process::abort();
    }
    // SAFETY: `with_active_call' installs the pointer only for the
    // synchronous extent in which its pointees live.
    let active = unsafe { &*active };
    let Some(direct) = subroutine.direct_admitting(arguments.len()) else {
        return invoke_other_subr_slow(subroutine, arguments);
    };
    // SAFETY: generated code passes live Lisp_Object words.
    let values = unsafe { live_values(arguments) };
    match direct(unsafe { &mut *active.interpreter.get() }, values, unsafe {
        &mut *active.environment.get()
    }) {
        Ok(value) => value.word(),
        Err(error) => remember_active_helper_error(error),
    }
}

/// `invoke_other_subr' through DIRECT, a subr's body: the constant of a
/// general entry, or the function an entry of its own calls, the one its
/// subr's arm calls too (`direct_native_quo').
#[inline(always)]
fn invoke_direct_subr(
    direct: impl FnOnce(&mut Interpreter, &[Value], &mut Env) -> Result<Value, LispError>,
    arguments: &[NativeWord],
) -> NativeWord {
    let active = ACTIVE_CALL.get();
    if active.is_null() {
        std::process::abort();
    }
    // SAFETY: as `invoke_other_subr'.
    let active = unsafe { &*active };
    // SAFETY: generated code passes live Lisp_Object words.
    let values = unsafe { live_values(arguments) };
    match direct(unsafe { &mut *active.interpreter.get() }, values, unsafe {
        &mut *active.environment.get()
    }) {
        Ok(value) => value.word(),
        Err(error) => remember_active_helper_error(error),
    }
}

/// The generated entry of a subr of N fixed arguments with no entry of its
/// own, INDEX its place in the table and ENTRY its body (`subr_entry'):
/// as native code's call through comp.c's freloc slot reaches the subr's C
/// function, ENTRY called with ARGUMENTS (`invoke_direct_subr'), the
/// index, the count and the entry being constants of the generated entry.
/// A subr with no entry is `invoke_subr''s, out of line.
#[inline(always)]
pub(crate) fn call_fixed_subr<const N: usize>(
    index: usize,
    entry: Option<crate::lisp::primitives::DirectPrimitive>,
    arguments: [NativeWord; N],
) -> NativeWord {
    debug_assert!(
        super::abi::native_subrs()
            .get(index)
            .is_some_and(|subroutine| N as isize == isize::from(subroutine.max_args_word())),
        "the entry of subr {index} passes its whole arity, {N}"
    );
    match entry {
        Some(direct) => invoke_direct_subr(direct, &arguments),
        None => invoke_subr(index, &arguments),
    }
}

/// The generated entry of a subr of any number of arguments with no entry
/// of its own, INDEX its place in the table, MINIMUM its least count
/// (lisp.h's min_args) and ENTRY its body (`subr_entry'): as native code's
/// call through comp.c's freloc slot (emit_call_ref) reaches the subr's C
/// function with the count and the vector at once, ENTRY called with the
/// caller's ARGUMENT_COUNT words at ARGUMENTS (`invoke_direct_subr'), the
/// index, the minimum and the entry being constants of the generated
/// entry.  A count below the minimum (a negative one among them), a null
/// vector, and a subr with no entry are `invoke_subr_many''s, out of line.
///
/// # Safety
/// As `invoke_subr_many''s: generated code's MANY count and vector.
#[inline(always)]
pub(crate) unsafe fn call_many_subr(
    index: usize,
    minimum: i16,
    entry: Option<crate::lisp::primitives::DirectPrimitive>,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    debug_assert!(
        super::abi::native_subrs()
            .get(index)
            .is_some_and(|subroutine| {
                subroutine.max_args_word() == -2
                    && i32::from(subroutine.min_args) == i32::from(minimum)
            }),
        "the entry of subr {index} takes {minimum} or more arguments"
    );
    if let Some(direct) = entry
        && argument_count >= isize::from(minimum)
        && !arguments.is_null()
    {
        // SAFETY: generated code's count, not negative since the minimum
        // is not, and its vector of live words.
        return invoke_direct_subr(direct, unsafe {
            std::slice::from_raw_parts(arguments, argument_count.cast_unsigned())
        });
    }
    // SAFETY: the caller's.
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// data.c:Fquo for the subr at INDEX, as `call_many_subr' calls a
/// general subr's body, but the body a function rather than the
/// constant's pointer: of the caller's count, at least Fquo's minimum of
/// one, and vector, `primitives::quo' in line (the function of the
/// subr's arm takes it in line too), as native code's call through
/// comp.c's freloc slot reaches Fquo itself, its test of no argument
/// folded under this entry's count test.  An error leaves through
/// `invoke_direct_subr''s `remember_active_helper_error', as the general
/// entry's does, after the body has returned it.  A count below one (a
/// negative one among them) is `invoke_subr_many''s.  The vector is not
/// tested: with a count of one or more no caller passes null (comp.c's
/// emit_limple_call_ref and backend.rs's `call_ref' and `named_call_ref'
/// pass a frame slot's or a local array's address, the Rust callers a
/// slice's), as `direct_native_apply' tests none.
///
/// # Safety
/// As comp.c's call: ARGUMENT_COUNT live words at ARGUMENTS, an address
/// that is not null when the count is one or more.
#[inline(always)]
pub(super) unsafe fn direct_native_quo(
    index: usize,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count >= 1 {
        // SAFETY: generated code's count, at least one, and its vector of
        // live words, at an address that is not null (above).
        let arguments =
            unsafe { std::slice::from_raw_parts(arguments, argument_count.cast_unsigned()) };
        return invoke_direct_subr(
            |interpreter, values, _| crate::lisp::primitives::quo(interpreter, values),
            arguments,
        );
    }
    // SAFETY: the caller's.
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// data.c:Flogand for the subr at INDEX, as `direct_native_quo' is of
/// Fquo: of any count of words in a vector, `primitives::logand', the
/// function the subr's arm also calls.  A negative count or a null
/// vector is `invoke_subr_many''s: GNU's MANY ABI may pass null for no
/// argument, and a slice's address is never null.
///
/// # Safety
/// As `invoke_subr_many''s: generated code's MANY count and vector.
#[inline(always)]
pub(super) unsafe fn direct_native_logand(
    index: usize,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count >= 0 && !arguments.is_null() {
        // SAFETY: generated code's count, not negative, and its vector of
        // live words.
        let arguments =
            unsafe { std::slice::from_raw_parts(arguments, argument_count.cast_unsigned()) };
        return invoke_direct_subr(
            |interpreter, values, _| crate::lisp::primitives::logand(interpreter, values),
            arguments,
        );
    }
    // SAFETY: the caller's.
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// `invoke_other_subr' when the subr has no direct entry for this many
/// arguments.
#[cold]
#[inline(never)]
fn invoke_other_subr_slow(
    subroutine: &'static super::abi::NativeSubr,
    arguments: &[NativeWord],
) -> NativeWord {
    with_active(|active| invoke_subr_entry(active, subroutine, arguments))
}

/// `remember_helper_error' of the active call, for a caller that holds
/// none: the word native code reads when it returns at all.
#[cold]
#[inline(never)]
fn remember_active_helper_error(error: LispError) -> NativeWord {
    with_active(|active| remember_helper_error(active, error));
    0
}

#[cold]
#[inline(never)]
fn invoke_subr_outside_abi() -> NativeWord {
    with_active(|active| {
        remember_helper_error(
            active,
            super::lisp::native_ice("native subroutine index is outside the runtime ABI"),
        );
        0
    })
}

/// The subrs of data.c that `native_variable_entry' answers for, each
/// its entry's const parameter: each entry is then a body of its own, as
/// each subr is a DEFUN of its own, and no test of which subr it is runs.
const BOUNDP: u8 = 0;
const DEFAULT_BOUNDP: u8 = 1;
const DEFAULT_VALUE: u8 = 2;
const LOCAL_VARIABLE_P: u8 = 3;
const SET_DEFAULT: u8 = 4;

/// Fboundp, Fdefault_boundp, Fdefault_value and Flocal_variable_p (of the
/// current buffer) of a plain variable, read from its value cell before
/// anything else, as data.c's SYMBOL_PLAINVAL cases read SYMBOL_VAL with
/// no other state: t, the value and nil.  CHECK_SYMBOL's bare symbol is
/// the tag alone, so nil's, t's and the unbound marker's lispsym cells
/// are read too, and their state declines them (nil and t are constants,
/// for which no store is learned plain; the marker's cell is void).  The
/// cell is plain when `SymbolCell::plain_value''s one test of its state,
/// the evaluator's for a variable it reads, finds a store learned plain
/// (`learn_plain_store', which refuses an alias, a buffer-local or
/// forwarded variable, a watched one, a constant and a C variable's slot)
/// and the value in the cell.  Fset_default's store into a plain
/// variable is set_internal's alone, as `setq''s is.  Nothing here
/// allocates or signals, so before the subr is looked up.  Any other
/// variable that is no alias, nil and t among them for the four reads
/// (CHECK_SYMBOL's symbols, by `native_bare_symbol'), is answered after
/// them by the lookups the subrs make (`native_variable_subr'), and the
/// rest take the subr's own entry, the unbound marker's and
/// `set-default''s of nil and t among them.
#[inline(always)]
fn native_variable_entry<const SUBR: u8>(index: usize, arguments: &[NativeWord]) -> NativeWord {
    let word = arguments[0];
    if SUBR != SET_DEFAULT && word & TAG_MASK == TAG_SYMBOL {
        // SAFETY: the caller's argument word is live, and a symbol-tagged
        // word is the offset of its cell from lispsym, nil's, t's and the
        // unbound marker's among them.
        if let Some(value) = unsafe { SymbolName::of_word(word) }.cell().plain_value() {
            match (SUBR, &arguments[1..]) {
                (DEFAULT_VALUE, []) => return value.word(),
                (BOUNDP | DEFAULT_BOUNDP, []) => return native_boolean(true),
                (LOCAL_VARIABLE_P, [] | [0]) => return native_boolean(false),
                _ => {}
            }
        }
    }
    // SAFETY: as above.
    let object = unsafe { Value::from_word(word) };
    let symbol = if SUBR == SET_DEFAULT {
        object.symbol_cell()
    } else {
        native_bare_symbol(word)
    };
    with_active(|active| {
        if let Some(symbol) = &symbol {
            match (SUBR, &arguments[1..]) {
                // Fset_default of a plain variable is set_internal's store
                // alone, as `setq''s is (no watcher, constant, alias or
                // forwarding).
                (SET_DEFAULT, [value])
                    if unsafe { &*active.interpreter.get() }
                        .store_plain_variable(symbol, unsafe { Value::from_word(*value) }) =>
                {
                    return *value;
                }
                _ => {}
            }
        }
        let Some(subroutine) = entered_subr(active, index) else {
            return 0;
        };
        symbol
            .and_then(|symbol| {
                native_variable_subr::<SUBR>(
                    unsafe { &mut *active.interpreter.get() },
                    &symbol,
                    arguments,
                )
            })
            .unwrap_or_else(|| invoke_subr_entry(active, subroutine, arguments))
    })
}

/// data.c's Fboundp, Fdefault_boundp, Fdefault_value, Flocal_variable_p
/// (of the current buffer) and Fset_default of SYMBOL, the first of
/// ARGUMENTS, when it is no alias: find_symbol_value, default_value,
/// blv_found and set_default_internal, by the lookups the subrs make
/// without their dispatch, for a C variable's slot or a buffer-local
/// variable as for any other.  None, with nothing done, for a case the
/// subr signals or that runs Lisp (a void `default-value', a constant, a
/// watched variable, a conversion that fails), which its entry takes.
fn native_variable_subr<const SUBR: u8>(
    interpreter: &mut Interpreter,
    symbol: &SymbolName,
    arguments: &[NativeWord],
) -> Option<NativeWord> {
    if symbol.cell().alias().is_some() {
        return None;
    }
    match (SUBR, &arguments[1..]) {
        (BOUNDP, []) => Some(native_boolean(
            interpreter.dynamic_value_symbol(symbol).ok()?.is_some(),
        )),
        (DEFAULT_BOUNDP, []) => Some(native_boolean(
            interpreter.default_value_symbol(symbol).ok()?.is_some(),
        )),
        (DEFAULT_VALUE, []) => interpreter
            .default_value_symbol(symbol)
            .ok()?
            .map(|value| value.word()),
        (LOCAL_VARIABLE_P, [] | [0]) => Some(native_boolean(
            interpreter.has_buffer_local_binding_symbol(interpreter.current_buffer_id(), symbol)
                || interpreter.is_always_buffer_local_symbol(symbol),
        )),
        (SET_DEFAULT, [value]) => interpreter
            .store_default_value(symbol, unsafe { Value::from_word(*value) })
            .then_some(*value),
        _ => None,
    }
}

/// The subr at INDEX in the ABI's table, or None (the error remembered)
/// for an index past the table.
#[inline(always)]
fn entered_subr(active: &ActiveCall, index: usize) -> Option<&'static super::abi::NativeSubr> {
    let Some(subroutine) = super::abi::native_subrs().get(index) else {
        remember_helper_error(
            active,
            super::lisp::native_ice("native subroutine index is outside the runtime ABI"),
        );
        return None;
    };
    Some(subroutine)
}

/// eval.c:funcall_subr for a subr native code called with ARGUMENTS: the
/// subr's own entry, the caller's words its values.
#[inline(always)]
fn invoke_subr_entry(
    active: &ActiveCall,
    subroutine: &'static super::abi::NativeSubr,
    arguments: &[NativeWord],
) -> NativeWord {
    // SAFETY: generated code passes live Lisp_Object words.
    let values = unsafe { live_values(arguments) };
    match subroutine.call(unsafe { &mut *active.interpreter.get() }, values, unsafe {
        &mut *active.environment.get()
    }) {
        Ok(value) => value.word(),
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    }
}

/// The Lisp values a native caller's argument words are, as
/// `NativeHeap::decode_live' reads each: a Value is the word itself.
///
/// # Safety
/// Each word of ARGUMENTS is a live Lisp_Object.
#[inline(always)]
unsafe fn live_values(arguments: &[NativeWord]) -> &[Value] {
    // SAFETY: Value is a transparent machine word; the caller's contract.
    unsafe { std::slice::from_raw_parts(arguments.as_ptr().cast::<Value>(), arguments.len()) }
}

/// The subr at INDEX, one of the table's `S' constants, called with
/// ARGUMENT by its own path (`invoke_subr').
fn slow_unary_subr(index: usize, argument: NativeWord) -> NativeWord {
    invoke_subr(index, &[argument])
}

pub(super) extern "C" fn direct_native_null(value: NativeWord) -> NativeWord {
    native_boolean(value == 0)
}

pub(super) extern "C" fn direct_native_consp(value: NativeWord) -> NativeWord {
    native_boolean(native_consp(value))
}

pub(super) extern "C" fn direct_native_atom(value: NativeWord) -> NativeWord {
    native_boolean(!native_consp(value))
}

pub(super) extern "C" fn direct_native_bare_symbol_p(value: NativeWord) -> NativeWord {
    native_boolean(value & TAG_MASK == TAG_SYMBOL)
}

/// data.c:Fsymbolp: lisp.h:SYMBOLP's bare symbol, or while
/// `symbols-with-pos-enabled' is set a symbol with position, which is
/// vectorlike; every other tag answers from the word.
pub(super) extern "C" fn direct_native_symbolp(value: NativeWord) -> NativeWord {
    if value & TAG_MASK != TAG_VECTORLIKE {
        return native_boolean(value & TAG_MASK == TAG_SYMBOL);
    }
    with_active(|active| match native_symbolp(active, value) {
        Ok(is_symbol) => native_boolean(is_symbol),
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    })
}

/// data.c:Ffboundp on a symbol cell's function, read in place; nil, t, a
/// symbol with position and a wrong type take the subr's own path.
pub(super) extern "C" fn direct_native_fboundp(symbol: NativeWord) -> NativeWord {
    match symbol_function_cell(symbol) {
        Some(function) => native_boolean(function != 0),
        None => slow_unary_subr(SFBOUNDP, symbol),
    }
}

/// eval.c:Ffunctionp: FUNCTIONP, which neither signals nor allocates, so
/// the handlers need not be brought up to date for it.
pub(super) extern "C" fn direct_native_functionp(object: NativeWord) -> NativeWord {
    with_active(|active| {
        // SAFETY: the caller's argument word is live.
        let object = unsafe { Value::from_word(object) };
        native_boolean(crate::lisp::primitives::function_value_p(
            unsafe { &*active.interpreter.get() },
            &object,
            unsafe { &*active.environment.get() },
        ))
    })
}

/// chartab.c:Fchar_table_extra_slot of a char-table at a fixnum within
/// its extras, read in place; anything else takes the subr's own path,
/// which signals.
pub(super) extern "C" fn direct_native_char_table_extra_slot(
    table: NativeWord,
    n: NativeWord,
) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    if let Some(char_table) = unsafe { Value::from_word(table) }.char_table_ref()
        && let Some(value) = decode_fixnum(n)
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|slot| char_table.extra(slot))
    {
        return value.word();
    }
    invoke_subr(SCHAR_TABLE_EXTRA_SLOT, &[table, n])
}

/// data.c:Fsymbol_function, as `direct_native_fboundp' reads the cell.
pub(super) extern "C" fn direct_native_symbol_function(symbol: NativeWord) -> NativeWord {
    symbol_function_cell(symbol).unwrap_or_else(|| slow_unary_subr(SSYMBOL_FUNCTION, symbol))
}

pub(super) extern "C" fn direct_native_car(value: NativeWord) -> NativeWord {
    if native_consp(value) {
        unsafe { native_car(value) }
    } else if value == 0 {
        0
    } else {
        slow_unary_subr(SCAR, value)
    }
}

pub(super) extern "C" fn direct_native_car_safe(value: NativeWord) -> NativeWord {
    if native_consp(value) {
        unsafe { native_car(value) }
    } else {
        0
    }
}

pub(super) extern "C" fn direct_native_cdr(value: NativeWord) -> NativeWord {
    if native_consp(value) {
        unsafe { native_cdr(value) }
    } else if value == 0 {
        0
    } else {
        slow_unary_subr(SCDR, value)
    }
}

pub(super) extern "C" fn direct_native_cdr_safe(value: NativeWord) -> NativeWord {
    if native_consp(value) {
        unsafe { native_cdr(value) }
    } else {
        0
    }
}

pub(super) extern "C" fn direct_native_listp(value: NativeWord) -> NativeWord {
    native_boolean(value == 0 || native_consp(value))
}

pub(super) extern "C" fn direct_native_nlistp(value: NativeWord) -> NativeWord {
    native_boolean(value != 0 && !native_consp(value))
}

pub(super) extern "C" fn direct_native_identity(value: NativeWord) -> NativeWord {
    value
}

pub(super) extern "C" fn direct_native_stringp(value: NativeWord) -> NativeWord {
    // data.c:Fstringp / lisp.h:STRINGP never reads the pointed-to payload.
    native_boolean(value & TAG_MASK == TAG_STRING)
}

/// A type predicate of data.c asked of a native caller's argument word, as
/// its DEFUN is called through the freloc table: the word is the value, and
/// PREDICATE the test the dispatch arm makes of it.  The predicates below
/// read the object alone and neither signal nor allocate, so their entries
/// take no active call and leave the handlers as native code left them.
#[inline(always)]
fn native_type_predicate(predicate: impl Fn(&Value) -> bool, word: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    native_boolean(predicate(&unsafe { Value::from_word(word) }))
}

/// data.c:Fsymbol_with_pos_p.
pub(super) extern "C" fn direct_native_symbol_with_pos_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::symbol_with_pos_p, value)
}

/// data.c:Fvectorp.
pub(super) extern "C" fn direct_native_vectorp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::vectorp, value)
}

/// data.c:Fbufferp.
pub(super) extern "C" fn direct_native_bufferp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::bufferp, value)
}

/// data.c:Fmarkerp.
pub(super) extern "C" fn direct_native_markerp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::markerp, value)
}

/// data.c:Frecordp.
pub(super) extern "C" fn direct_native_recordp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::recordp, value)
}

/// data.c:Fsubrp.
pub(super) extern "C" fn direct_native_subrp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::subrp, value)
}

/// data.c:Fclosurep.
pub(super) extern "C" fn direct_native_closurep(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::closurep, value)
}

/// data.c:Fbyte_code_function_p.
pub(super) extern "C" fn direct_native_byte_code_function_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::byte_code_function_p, value)
}

/// data.c:Finterpreted_function_p.
pub(super) extern "C" fn direct_native_interpreted_function_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::interpreted_function_p, value)
}

/// data.c:Ffloatp.
pub(super) extern "C" fn direct_native_floatp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::floatp, value)
}

/// data.c:Fintegerp.
pub(super) extern "C" fn direct_native_integerp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::integerp, value)
}

/// data.c:Fnumberp.
pub(super) extern "C" fn direct_native_numberp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::numberp, value)
}

/// data.c:Fnatnump.
pub(super) extern "C" fn direct_native_natnump(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::natnump, value)
}

/// data.c:Finteger_or_marker_p.
pub(super) extern "C" fn direct_native_integer_or_marker_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::integer_or_marker_p, value)
}

/// data.c:Fnumber_or_marker_p.
pub(super) extern "C" fn direct_native_number_or_marker_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::number_or_marker_p, value)
}

/// data.c:Fchar_or_string_p.
pub(super) extern "C" fn direct_native_char_or_string_p(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::char_or_string_p, value)
}

/// data.c:Farrayp.
pub(super) extern "C" fn direct_native_arrayp(value: NativeWord) -> NativeWord {
    native_type_predicate(predicates::arrayp, value)
}

/// data.c:Fremove_pos_from_symbol: the symbol of a symbol with position,
/// any other word as it came.  The object alone answers, as it answers
/// the type predicates above, so this entry takes no active call either.
pub(super) extern "C" fn direct_native_remove_pos_from_symbol(value: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    crate::lisp::primitives::remove_pos_from_symbol(&unsafe { Value::from_word(value) }).word()
}

/// data.c:Fbare_symbol for the subr at INDEX of the ABI's table, a
/// constant of the generated entry this is inlined into.  A bare symbol
/// and a symbol with position answer from the word with no active call,
/// as `direct_native_remove_pos_from_symbol' answers; any other argument
/// is the subr's own call, as the generated entry made it of every
/// argument, and that call signals.  The unbound marker, which GNU's
/// BARE_SYMBOL_P takes for a symbol and `Value::is_symbol' does not, is
/// that call's too, as it is byte code's and the interpreter's: Lisp can
/// hold it (`backtrace--locals' answers it for a let-bound variable made
/// void, as GNU's does), so native code can pass it, and the entry makes
/// the test `bare_symbol_of' makes, recorded by name as "bare-symbol's
/// entry keeps the unbound test".
#[inline(always)]
pub(super) fn direct_native_bare_symbol(index: usize, symbol: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    match crate::lisp::primitives::bare_symbol_of(&unsafe { Value::from_word(symbol) }) {
        Some(bare) => bare.word(),
        None => invoke_subr(index, &[symbol]),
    }
}

/// data.c:Fsymbol_with_pos_pos, as `direct_native_bare_symbol' is: the
/// position of a symbol with position from the word, the subr's own
/// call, which signals, of any other argument.
#[inline(always)]
pub(super) fn direct_native_symbol_with_pos_pos(index: usize, sympos: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    match crate::lisp::primitives::symbol_with_pos_pos(&unsafe { Value::from_word(sympos) }) {
        Some(position) => position.word(),
        None => invoke_subr(index, &[sympos]),
    }
}

/// data.c:Fsymbol_name for the subr at INDEX, as `direct_native_bare_symbol'
/// is given its index: CHECK_SYMBOL and XSYMBOL (`native_checked_symbol')
/// give a bare symbol's cell (nil and t are lispsym's cells, named as any
/// other) or, while symbols_with_pos_enabled is set, a symbol with
/// position's sym's cell, and the entry answers its SYMBOL_NAME; any other
/// word is the subr's own call, which signals wrong-type-argument as
/// CHECK_SYMBOL does.  The unbound marker, a symbol to GNU's
/// BARE_SYMBOL_P, is left to that call, as `Value::bare_symbol' leaves it
/// out.
#[inline(always)]
pub(super) fn direct_native_symbol_name(index: usize, symbol: NativeWord) -> NativeWord {
    match native_checked_symbol(symbol) {
        Some(cell) => cell.lisp_name().word(),
        None => invoke_unary_subr(symbol, index),
    }
}

/// data.c:Fsymbol_plist for the subr at INDEX, as
/// `direct_native_symbol_name' is: the checked symbol's cell answers its
/// plist (u.s.plist), any other word is the subr's own call.
#[inline(always)]
pub(super) fn direct_native_symbol_plist(index: usize, symbol: NativeWord) -> NativeWord {
    match native_checked_symbol(symbol) {
        Some(cell) => cell.cell().plist.get().word(),
        None => invoke_unary_subr(symbol, index),
    }
}

/// window.c:Fwindow_buffer for the subr at INDEX, as
/// `direct_native_symbol_name' is given its index.  decode_any_window's
/// window, the window a window word names (WINDOWP: live, internal or
/// deleted) or for nil the selected one (`native_selected_window'),
/// answers from its contents, WINDOW_LEAF_P's buffer, live or not
/// (`WindowRef::leaf_buffer'), else nil.  Any other word is refused as
/// CHECK_WINDOW refuses it, out of line (`window_buffer_wrong_type', as
/// GNU's compiler puts the signal in Fwindow_buffer.cold); nil while no
/// window is selected is the subr's own call.
#[inline(always)]
pub(super) fn direct_native_window_buffer(index: usize, window: NativeWord) -> NativeWord {
    let w = if window != Value::Nil.word() {
        // SAFETY: the caller's argument word is live.
        match crate::lisp::primitives::WindowRef::from_value(&unsafe { Value::from_word(window) }) {
            Some(w) => w,
            None => return window_buffer_wrong_type(window),
        }
    } else {
        // Laid out after the window's path, which then runs straight on
        // to the contents, as GNU's Fwindow_buffer lays it out.
        std::hint::cold_path();
        match native_selected_window() {
            Some(w) => w,
            None => return invoke_unary_subr(window, index),
        }
    };
    w.leaf_buffer().word()
}

/// window.c:Fwindow_frame for the subr at INDEX, as
/// `direct_native_window_buffer' is: decode_valid_window's window
/// (`native_valid_window'), answers its frame field as it holds it.
#[inline(always)]
pub(super) fn direct_native_window_frame(index: usize, window: NativeWord) -> NativeWord {
    match native_valid_window(index, window) {
        Ok(w) => w.frame_value().word(),
        Err(answer) => answer,
    }
}

/// window.c:Fwindow_top_child for the subr at INDEX, as
/// `direct_native_window_frame' is: decode_valid_window's window
/// answers WINDOW_VERTICAL_COMBINATION_P's contents, else nil
/// (`WindowRef::top_child_value').
#[inline(always)]
pub(super) fn direct_native_window_top_child(index: usize, window: NativeWord) -> NativeWord {
    match native_valid_window(index, window) {
        Ok(w) => w.top_child_value().word(),
        Err(answer) => answer,
    }
}

/// window.c's decode_valid_window for the entries of the subr at INDEX
/// that take it (`window-frame', `window-top-child'): the window a
/// window word names where it is valid (WINDOW_VALID_P: its contents
/// not nil), or for nil the selected one.  Any other word, a deleted
/// window among them, is refused as CHECK_VALID_WINDOW refuses it, out
/// of line (`valid_window_wrong_type', GNU's Fwindow_frame.cold and
/// Fwindow_top_child.cold), and nil while no window is selected is the
/// subr's own call: either answer is the entry's.
fn native_valid_window(
    index: usize,
    window: NativeWord,
) -> Result<crate::lisp::primitives::WindowRef, NativeWord> {
    if window != Value::Nil.word() {
        // SAFETY: the caller's argument word is live.
        match crate::lisp::primitives::WindowRef::from_value(&unsafe { Value::from_word(window) }) {
            Some(w) if w.is_valid() => Ok(w),
            _ => Err(valid_window_wrong_type(window)),
        }
    } else {
        native_selected_window().ok_or_else(|| invoke_unary_subr(window, index))
    }
}

/// decode_any_window's and decode_valid_window's `XWINDOW
/// (selected_window)' for nil, read through the active call as
/// `current-buffer' reads its buffer: none only while make_initial_frame
/// makes the first frame's windows, before any native code runs.
#[inline(always)]
fn native_selected_window() -> Option<crate::lisp::primitives::WindowRef> {
    with_active(|active| unsafe { &*active.interpreter.get() }.selected_window())
}

/// CHECK_WINDOW's signal of WORD, GNU's Fwindow_buffer.cold: the error
/// the subr's own call makes of it (`check_window_error'), remembered for
/// native code as that call's is.  A C function, which does not unwind,
/// so that the entry calls it last and keeps no frame; its answer is
/// opaque to the entry (`black_box'), which would otherwise know it to
/// be 0, return 0 itself after the call and keep a frame for it.
#[cold]
#[inline(never)]
extern "C" fn window_buffer_wrong_type(word: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    let window = unsafe { Value::from_word(word) };
    std::hint::black_box(remember_active_helper_error(
        crate::lisp::primitives::check_window_error(window),
    ))
}

/// CHECK_VALID_WINDOW's signal of WORD, decode_valid_window's, GNU's
/// Fwindow_frame.cold and Fwindow_top_child.cold, as
/// `window_buffer_wrong_type' is (`check_valid_window_error').
#[cold]
#[inline(never)]
extern "C" fn valid_window_wrong_type(word: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    let window = unsafe { Value::from_word(word) };
    std::hint::black_box(remember_active_helper_error(
        crate::lisp::primitives::check_valid_window_error(window),
    ))
}

/// lisp.h's CHECK_SYMBOL, then XSYMBOL, of a live argument word for the
/// entries above, where they do not signal: a bare symbol's cell
/// (`native_bare_symbol'), else a symbol with position's sym's cell while
/// symbols_with_pos_enabled is set (lisp.h:SYMBOLP), as GNU's Fsymbol_name
/// answers it in its main body.  The variable is read through the active
/// call, as `direct_native_symbolp' reads it, only for a symbol with
/// position: SYMBOLP's conjunction has no side effect, and the object's
/// type is the cheaper test here.  None of any other word, the unbound
/// marker's among them, whose answer is the subr's own.
#[inline(always)]
fn native_checked_symbol(word: NativeWord) -> Option<SymbolName> {
    if word & TAG_MASK != TAG_SYMBOL {
        std::hint::cold_path();
        return native_positioned_symbol(word);
    }
    native_bare_symbol(word)
}

/// `native_checked_symbol' of a word without the symbol tag: XSYMBOL of
/// a symbol with position (SYMBOL_WITH_POS_P, the tag and the header)
/// while symbols_with_pos_enabled is set, its sym's cell, as
/// XSYMBOL_WITH_POS_SYM loads it with no test (`eassume (BARE_SYMBOL_P
/// (sym))').  The object's type is tested before the flag, which GNU
/// tests first: "the positioned path tests the type before the flag",
/// since Emaxx's flag is three dependent loads behind the active call
/// where GNU's is a byte of its globals, and every word this path
/// declines, a symbol with position while the flag is clear excepted,
/// would read it.
#[inline(always)]
fn native_positioned_symbol(word: NativeWord) -> Option<SymbolName> {
    // SAFETY: the caller's argument word is live.
    let object = unsafe { Value::from_word(word) }.symbol_with_pos_ref()?;
    if !with_active(|active| unsafe { &*active.interpreter.get() }.symbols_with_positions_enabled())
    {
        return None;
    }
    // SAFETY: a symbol with position's sym is a bare symbol other than
    // the unbound marker, which names its cell: `position-symbol' and the
    // reader, its only makers, store nothing else, and nothing else is
    // stored into it after (`symbol_with_pos_words').
    Some(unsafe { SymbolName::of_word(object.symbol().word()) })
}

/// `Value::bare_symbol' of a live word: the symbol tag, then the word
/// not the unbound marker's, each test a branch of its own taken rarely.
#[inline(always)]
fn native_bare_symbol(word: NativeWord) -> Option<SymbolName> {
    if word & TAG_MASK != TAG_SYMBOL {
        std::hint::cold_path();
        return None;
    }
    if word == Value::Unbound.word() {
        std::hint::cold_path();
        return None;
    }
    // SAFETY: a symbol-tagged word other than the unbound marker's is the
    // offset of its cell from lispsym, as `Value::bare_symbol' has it.
    Some(unsafe { SymbolName::of_word(word) })
}

/// `invoke_subr' of the subr at INDEX with the one word ARGUMENT (in the
/// register the entry was given it in), out of line, for what an entry
/// of one argument declines: the words CHECK_SYMBOL refuses, whose signal
/// GNU's compiler puts in the function's `.cold' part
/// (Fsymbol_name.cold), and the unbound marker; a window argument the
/// window accessors decline; `purecopy' while `purify-flag' is not nil,
/// or while its key slot is empty.
/// A C function, which does not unwind, so that an entry calls it last
/// with no frame of its own.
#[cold]
#[inline(never)]
extern "C" fn invoke_unary_subr(argument: NativeWord, index: usize) -> NativeWord {
    invoke_subr(index, &[argument])
}

/// data.c:Fkeywordp.  A word with the symbol tag (lisp.h:BARE_SYMBOL_P,
/// the tag alone) names a cell, lispsym's for nil, t and the unbound
/// marker, and answers from its name's first byte and its `interned'
/// field (`native_keywordp_of_cell'); the unbound marker's cell has no
/// string for a name and answers nil, as `kind' had it answer.  Any other
/// word is `keywordp_of_another_word''s: a symbol with position is one
/// only while symbols_with_pos_enabled is set (lisp.h:SYMBOLP), so for
/// that object alone the variable is read, through the active call, as
/// `direct_native_symbolp' reads it.  Nothing here signals, allocates or
/// runs Lisp, so the handlers stay as native code left them.
pub(super) extern "C" fn direct_native_keywordp(object: NativeWord) -> NativeWord {
    if object & TAG_MASK == TAG_SYMBOL {
        // SAFETY: a symbol-tagged word is the offset of its cell from
        // lispsym, nil's, t's and the unbound marker's among them.
        return native_boolean(native_keywordp_of_cell(unsafe {
            SymbolName::of_word(object)
        }));
    }
    keywordp_of_another_word(object)
}

/// Fkeywordp's body of a symbol's cell, `SymbolName::is_keyword''s test in
/// this C function, which does not unwind: the name's first byte read by
/// `StringObjectRef::first_byte_in_c_function', whose test of a mutable
/// guard stops the process where the panic would have left the entry's
/// `extern "C"' frame, as it stopped it there before.
#[inline(always)]
fn native_keywordp_of_cell(symbol: SymbolName) -> bool {
    let Some(name) = symbol.lisp_name().string_ref() else {
        return false;
    };
    name.first_byte_in_c_function() == b':'
        && symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
}

/// `direct_native_keywordp' of a word without the symbol tag, out of line
/// after Fkeywordp's first test, SYMBOLP's bare symbol tag, and a C
/// function, which does not unwind, so that the entry calls it last: a
/// word that is not vectorlike answers nil from its tag, as
/// `predicates::keywordp' answers it, with no frame; a vectorlike one is
/// `keywordp_of_vectorlike''s.
#[inline(never)]
extern "C" fn keywordp_of_another_word(object: NativeWord) -> NativeWord {
    if object & TAG_MASK != TAG_VECTORLIKE {
        return native_boolean(false);
    }
    keywordp_of_vectorlike(object)
}

/// `keywordp_of_another_word' of a vectorlike word.  Only a symbol with
/// position can be a keyword, and only while symbols_with_pos_enabled is
/// set, read through the active call for that object alone, as
/// `direct_native_symbolp' reads it (the type before the flag, as
/// `native_positioned_symbol' tests them); then its sym's cell, which
/// XSYMBOL_WITH_POS_SYM gives with no test, answers as a bare symbol's
/// does (`native_keywordp_of_cell').  Every other object answers nil.
#[inline(never)]
extern "C" fn keywordp_of_vectorlike(object: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument word is live.
    let Some(positioned) = unsafe { Value::from_word(object) }.symbol_with_pos_ref() else {
        return native_boolean(false);
    };
    native_boolean(
        with_active(|active| {
            unsafe { &*active.interpreter.get() }.symbols_with_positions_enabled()
        })
            // SAFETY: a symbol with position's sym is a bare symbol other
            // than the unbound marker (`native_positioned_symbol').
            && native_keywordp_of_cell(unsafe { SymbolName::of_word(positioned.symbol().word()) }),
    )
}

/// fns.c:Fnth for the subr at INDEX, as `direct_native_bare_symbol' is
/// given its index.  A small count of a list that neither Fnthcdr nor
/// Fcar complains of (`small_count_nth') answers from the words with no
/// active call; any other N or LIST is the subr's own call, as the
/// generated entry made it of every pair: a longer walk with its quit
/// checks, or the signal with GNU's datum.
#[inline(always)]
pub(super) fn direct_native_nth(index: usize, n: NativeWord, list: NativeWord) -> NativeWord {
    // SAFETY: the caller's argument words are live.
    let (count, elements) = unsafe { (Value::from_word(n), Value::from_word(list)) };
    match crate::lisp::primitives::small_count_nth(&count, &elements) {
        Some(element) => element.word(),
        None => invoke_subr(index, &[n, list]),
    }
}

/// The entry of a subr whose answer READ makes of the interpreter's state
/// and which, on this path, neither signals, allocates a Lisp object nor
/// runs Lisp: the active call's interpreter, through a shared reference,
/// as `direct_native_functionp' reads it, with no handler sync and no
/// `Result'.  Nothing READ does can observe a handler native code popped,
/// so the next general entry reconciles it, as it would have here.
#[inline(always)]
fn native_context_entry(read: impl FnOnce(&Interpreter) -> Value) -> NativeWord {
    with_active(|active| read(unsafe { &*active.interpreter.get() }).word())
}

/// editfns.c:Fpoint.
pub(super) extern "C" fn direct_native_point() -> NativeWord {
    native_context_entry(crate::lisp::primitives::point)
}

/// editfns.c:Fpoint_min.
pub(super) extern "C" fn direct_native_point_min() -> NativeWord {
    native_context_entry(crate::lisp::primitives::point_min)
}

/// editfns.c:Fpoint_max.
pub(super) extern "C" fn direct_native_point_max() -> NativeWord {
    native_context_entry(crate::lisp::primitives::point_max)
}

/// editfns.c:Ffollowing_char.
pub(super) extern "C" fn direct_native_following_char() -> NativeWord {
    native_context_entry(crate::lisp::primitives::following_char)
}

/// editfns.c:Fprevious_char, `preceding-char'.
pub(super) extern "C" fn direct_native_preceding_char() -> NativeWord {
    native_context_entry(crate::lisp::primitives::preceding_char)
}

/// editfns.c:Fbolp.
pub(super) extern "C" fn direct_native_bolp() -> NativeWord {
    native_context_entry(crate::lisp::primitives::bolp)
}

/// editfns.c:Feolp.
pub(super) extern "C" fn direct_native_eolp() -> NativeWord {
    native_context_entry(crate::lisp::primitives::eolp)
}

/// editfns.c:Fbobp.
pub(super) extern "C" fn direct_native_bobp() -> NativeWord {
    native_context_entry(crate::lisp::primitives::bobp)
}

/// editfns.c:Feobp.
pub(super) extern "C" fn direct_native_eobp() -> NativeWord {
    native_context_entry(crate::lisp::primitives::eobp)
}

/// buffer.c:Fcurrent_buffer.
pub(super) extern "C" fn direct_native_current_buffer() -> NativeWord {
    native_context_entry(crate::lisp::primitives::current_buffer)
}

/// window.c:Fselected_window: the interpreter's selected window, found
/// in its registry of windows, which a lookup's cache aside it reads.
pub(super) extern "C" fn direct_native_selected_window() -> NativeWord {
    native_context_entry(Interpreter::selected_window_value)
}

/// frame.c:Fselected_frame.
pub(super) extern "C" fn direct_native_selected_frame() -> NativeWord {
    native_context_entry(Interpreter::selected_frame_value)
}

/// alloc.c:Fpurecopy for the subr at INDEX, as `direct_native_nth' is
/// given its index.  While `purify-flag' is nil the DEFUN returns its
/// argument before anything else, and so does this entry, having read
/// the variable's cell as `symbol_value_symbol' reads it first, from the
/// symbol the editor's key slot holds (`purify_flag_symbol'), with no
/// active call.  A variable whose cell does not hold its value is read
/// through the active call (`purecopy_of_redirected_flag'), and any other
/// value, or a key slot the editor has not filled yet, is the subr's own
/// call (`invoke_unary_subr'), as the generated entry made it of every
/// argument: C functions out of line, which the entry calls last with no
/// frame of its own.
#[inline(always)]
pub(super) fn direct_native_purecopy(index: usize, obj: NativeWord) -> NativeWord {
    let Some(symbol) = crate::lisp::primitives::purify_flag_symbol() else {
        return invoke_unary_subr(obj, index);
    };
    match symbol.cell().unlocalized_value() {
        Some(flag) if flag.is_nil() => obj,
        Some(_) => invoke_unary_subr(obj, index),
        None => purecopy_of_redirected_flag(obj, index, symbol.identity_ptr()),
    }
}

/// `direct_native_purecopy' of OBJ when `purify-flag', the symbol whose
/// cell is at FLAG, is a variable whose cell does not hold its value:
/// `purify_flag''s read completed through the active call's interpreter,
/// as `native_context_entry' reads it, then OBJ while the value is nil
/// or void, else the subr's own call.
#[cold]
#[inline(never)]
extern "C" fn purecopy_of_redirected_flag(
    obj: NativeWord,
    index: usize,
    flag: usize,
) -> NativeWord {
    // SAFETY: FLAG is the address of `purify-flag''s cell, which the
    // editor's key slot holds.
    let symbol = SymbolName::from_ref(unsafe {
        crate::lisp::alloc::SymbolRef::from_raw(flag as *mut crate::lisp::alloc::SymbolCell)
    });
    let unpurified = with_active(|active| {
        unsafe { &*active.interpreter.get() }
            .symbol_value_redirected(&symbol)
            .is_none_or(|value| value.is_nil())
    });
    if unpurified {
        obj
    } else {
        invoke_subr(index, &[obj])
    }
}

/// fns.c:Fmapcar for the subr at INDEX, as `direct_native_apply' is given
/// its index: `invoke_native_mapcar' of a proper list, then the subr's own
/// entry for any other sequence.
#[inline(always)]
pub(super) fn direct_native_mapcar(
    index: usize,
    function: NativeWord,
    sequence: NativeWord,
) -> NativeWord {
    let arguments = [function, sequence];
    with_active(|active| {
        let Some(subroutine) = entered_subr(active, index) else {
            return 0;
        };
        invoke_native_mapcar(active, &arguments)
            .unwrap_or_else(|| invoke_subr_entry(active, subroutine, &arguments))
    })
}

/// fns.c:Fmaphash for the subr at INDEX, as `direct_native_mapcar' is:
/// `invoke_native_maphash', then the subr's own entry.
#[inline(always)]
pub(super) fn direct_native_maphash(
    index: usize,
    function: NativeWord,
    table: NativeWord,
) -> NativeWord {
    let arguments = [function, table];
    with_active(|active| {
        let Some(subroutine) = entered_subr(active, index) else {
            return 0;
        };
        invoke_native_maphash(active, &arguments)
            .unwrap_or_else(|| invoke_subr_entry(active, subroutine, &arguments))
    })
}

/// fns.c:Fmember for the subr at INDEX, as `direct_native_mapcar' is: an
/// ELT that eq_comparable_value admits and that is a fixnum or a bare
/// symbol is Fmemq's (`native_memq'), and any other ELT the subr's own
/// entry.
#[inline(always)]
pub(super) fn direct_native_member(index: usize, elt: NativeWord, list: NativeWord) -> NativeWord {
    with_active(|active| {
        let Some(subroutine) = entered_subr(active, index) else {
            return 0;
        };
        if elt & TAG_MASK == TAG_SYMBOL || decode_fixnum(elt).is_some() {
            native_memq(active, elt, list)
        } else {
            invoke_subr_entry(active, subroutine, &[elt, list])
        }
    })
}

/// data.c:Fboundp for the subr at INDEX: `native_variable_entry' with
/// the subr its const parameter.
#[inline(always)]
pub(super) fn direct_native_boundp(index: usize, symbol: NativeWord) -> NativeWord {
    native_variable_entry::<BOUNDP>(index, &[symbol])
}

/// data.c:Fdefault_boundp, as `direct_native_boundp' is.
#[inline(always)]
pub(super) fn direct_native_default_boundp(index: usize, symbol: NativeWord) -> NativeWord {
    native_variable_entry::<DEFAULT_BOUNDP>(index, &[symbol])
}

/// data.c:Fdefault_value, as `direct_native_boundp' is.
#[inline(always)]
pub(super) fn direct_native_default_value(index: usize, symbol: NativeWord) -> NativeWord {
    native_variable_entry::<DEFAULT_VALUE>(index, &[symbol])
}

/// data.c:Flocal_variable_p, as `direct_native_boundp' is.
#[inline(always)]
pub(super) fn direct_native_local_variable_p(
    index: usize,
    variable: NativeWord,
    buffer: NativeWord,
) -> NativeWord {
    native_variable_entry::<LOCAL_VARIABLE_P>(index, &[variable, buffer])
}

/// data.c:Fset_default, as `direct_native_boundp' is.
#[inline(always)]
pub(super) fn direct_native_set_default(
    index: usize,
    symbol: NativeWord,
    value: NativeWord,
) -> NativeWord {
    native_variable_entry::<SET_DEFAULT>(index, &[symbol, value])
}

pub(super) extern "C" fn direct_native_eq(left: NativeWord, right: NativeWord) -> NativeWord {
    if left == right {
        return native_boolean(true);
    }
    with_active(|active| match native_eq(active, left, right) {
        Ok(equal) => native_boolean(equal),
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    })
}

pub(super) extern "C" fn direct_native_eql(left: NativeWord, right: NativeWord) -> NativeWord {
    if left == right {
        return native_boolean(true);
    }
    with_active(|active| match native_eql(active, left, right) {
        Ok(equal) => native_boolean(equal),
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    })
}

pub(super) extern "C" fn direct_native_type_of(value: NativeWord) -> NativeWord {
    if let Some(word) = native_scalar_type_word(value) {
        return word;
    }
    // A record's type, Fcl_type_of's PVEC_RECORD case, read in place.
    // SAFETY: the caller's argument word is live.
    if let Kind::LispRecord(record) = unsafe { Value::from_word(value) }.kind() {
        return crate::lisp::primitives::record_type_of(record).word();
    }
    slow_unary_subr(STYPE_OF, value)
}

/// data.c:Faref's AREF of a vector or a record at a fixnum index within
/// it, its character of a string and its CHAR_TABLE_REF of a char-table
/// at a character, read in place as the VM's Baref reads them; any other
/// array or index takes the subr's own path.
pub(super) extern "C" fn direct_native_aref(array: NativeWord, index: NativeWord) -> NativeWord {
    if let Some(slot) = decode_fixnum(index).and_then(|index| usize::try_from(index).ok())
        // SAFETY: the caller's argument word is live.
        && let Some(value) =
            crate::lisp::primitives::vector_aref_fast(&unsafe { Value::from_word(array) }, slot)
    {
        return value.word();
    }
    invoke_subr(SAREF, &[array, index])
}

/// data.c:Faset's ASET of a vector or a record at a fixnum index within
/// it, stored in place; any other array or index takes the subr's own
/// path.
pub(super) extern "C" fn direct_native_aset(
    array: NativeWord,
    index: NativeWord,
    value: NativeWord,
) -> NativeWord {
    if let Some(slot) = decode_fixnum(index).and_then(|index| usize::try_from(index).ok()) {
        // SAFETY: the caller's argument words are live.
        let new_value = unsafe { Value::from_word(value) };
        let stored = match unsafe { Value::from_word(array) }.kind() {
            Kind::Vector(vector) if slot < vector.len() => {
                vector.set(slot, new_value);
                true
            }
            Kind::LispRecord(record) => record.set(slot, new_value),
            _ => false,
        };
        if stored {
            return value;
        }
    }
    invoke_subr(SASET, &[array, index, value])
}

/// fns.c:Fgethash at the native ABI: the subr's own lookup, without its
/// generic entry's dispatch.
pub(super) extern "C" fn direct_native_gethash(
    key: NativeWord,
    table: NativeWord,
    default: NativeWord,
) -> NativeWord {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let result = (|| {
            // SAFETY: the caller's argument words are live.
            let table =
                crate::lisp::primitives::check_hash_table(&unsafe { Value::from_word(table) })?;
            let (_, slot) = crate::lisp::primitives::hash_table_lookup(
                interpreter,
                table,
                &unsafe { Value::from_word(key) },
                unsafe { &mut *active.environment.get() },
            )?;
            Ok(slot
                .and_then(|slot| table.entry(slot))
                .map_or(default, |(_, value)| value.word()))
        })();
        match result {
            Ok(word) => word,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

/// fns.c:Fputhash at the native ABI, as `direct_native_gethash' is.
pub(super) extern "C" fn direct_native_puthash(
    key: NativeWord,
    value: NativeWord,
    table: NativeWord,
) -> NativeWord {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let result = (|| {
            // SAFETY: the caller's argument words are live.
            let table =
                crate::lisp::primitives::check_hash_table(&unsafe { Value::from_word(table) })?;
            crate::lisp::primitives::hash_table_put(
                interpreter,
                table,
                unsafe { Value::from_word(key) },
                unsafe { Value::from_word(value) },
                unsafe { &mut *active.environment.get() },
            )
        })();
        match result {
            Ok(()) => value,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

/// eval.c:Fautoload_do_load's first two tests: a FUNDEF that is no cons
/// whose car is `autoload', and an autoload whose TYPE (Fnth 4) is neither
/// t nor `macro' when MACRO-ONLY is `macro', are returned as they are.
/// lisp.h:EQ makes another word of only a symbol with position, which is
/// vectorlike and takes the subr's own path, as does an improper FUNDEF.
pub(super) extern "C" fn direct_native_autoload_do_load(
    fundef: NativeWord,
    funname: NativeWord,
    macro_only: NativeWord,
) -> NativeWord {
    if !native_consp(fundef) {
        return fundef;
    }
    let head = unsafe { native_car(fundef) };
    if head & TAG_MASK != TAG_VECTORLIKE
        && head != symbol_key!("autoload").with(|symbol| Value::Symbol(*symbol).word())
    {
        return fundef;
    }
    let macro_word = symbol_key!("macro").with(|symbol| Value::Symbol(*symbol).word());
    if head & TAG_MASK != TAG_VECTORLIKE && macro_only == macro_word {
        let mut tail = fundef;
        for _ in 0..4 {
            if !native_consp(tail) {
                break;
            }
            tail = unsafe { native_cdr(tail) };
        }
        let kind = if native_consp(tail) {
            Some(unsafe { native_car(tail) })
        } else {
            (tail == 0).then_some(0)
        };
        if let Some(kind) = kind
            && kind & TAG_MASK != TAG_VECTORLIKE
            && kind != native_boolean(true)
            && kind != macro_word
        {
            return fundef;
        }
    }
    invoke_subr(SAUTOLOAD_DO_LOAD, &[fundef, funname, macro_only])
}

pub(super) extern "C" fn direct_native_symbol_value(symbol: NativeWord) -> NativeWord {
    // data.c:find_symbol_value's SYMBOL_PLAINVAL case: a bound symbol cell
    // that is no alias, no forwarded or buffer-held variable and localized
    // in no buffer holds its value, which needs neither the handlers nor
    // the interpreter.
    // SAFETY: the caller's argument word is live.
    if let Some(value) = unsafe { Value::from_word(symbol) }
        .symbol_cell()
        .and_then(|symbol| symbol.cell().unlocalized_value())
    {
        return value.word();
    }
    with_active(|active| {
        if let Some(result) = invoke_native_symbol_value(active, symbol) {
            result
        } else {
            slow_unary_subr(SSYMBOL_VALUE, symbol)
        }
    })
}

/// eval.c:Ffuncall at the MANY ABI, as native code calls it through its
/// relocation entry: ARGUMENT_COUNT words at ARGUMENTS, the function
/// first.  comp.c's emit_limple_call_ref passes the address of a frame
/// slot or of a local array, never null, so the address is not tested.
/// The count is: native code calls Ffuncall with no word for a funcall
/// whose value is discarded and whose function is found to be `funcall'
/// (comp--dead-code leaves a bare `(callref funcall F)', comp--call-optim's
/// trampoline removal makes it `(callref funcall)', and comp--fwprop-call,
/// which stops the compilation of the same call kept as a value, sees
/// only a `set'): Ffuncall (0, &frame[0]).  GNU's Ffuncall reads frame[0]
/// there as the function with -1 arguments, against funcall_subr's
/// `eassume (numargs >= 0)', and answers by what the frame holds; here
/// that call is funcall's own path, whose arity check answers as
/// funcall_subr's does for funcall itself (comp.c passes no negative
/// count; `invoke_subr_many' takes one as a native-ice).  So is a call
/// the direct path does not take (the debugger's next-call stop, an
/// undecodable word).  Emaxx's callers of a subr's function word test its
/// minimum first, as funcall_subr does.
///
/// # Safety
/// As comp.c's call: ARGUMENT_COUNT live words at ARGUMENTS, a valid
/// address when there is none.
pub(super) unsafe extern "C" fn direct_native_funcall(
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count >= 1 {
        let words = NativeArgs {
            address: arguments,
            count: argument_count as usize,
        };
        // SAFETY: the caller's words, the function among them.
        return with_active(|active| {
            match unsafe { plain_native_funcall::<true>(active, words) } {
                Some(word) => word,
                None => invoke_native_funcall(active, words).unwrap_or_else(|| {
                    // SAFETY: as the caller's.
                    unsafe { invoke_subr_many(SFUNCALL, argument_count, arguments) }
                }),
            }
        });
    }
    // SAFETY: as the caller's.
    unsafe { invoke_subr_many(SFUNCALL, argument_count, arguments) }
}

/// eval.c:Fapply at the MANY ABI for the subr at INDEX, as native code
/// calls it through its relocation entry, which passes the index as
/// `direct_native_nth' is given its own: the handlers brought to the ABI's
/// state, then `invoke_native_apply', and the subr's own entry for a call
/// that does not take (a list that is not proper, a call the full
/// Ffuncall makes).  comp.c's emit_limple_call_ref passes the address of
/// a frame slot or of a local array, never null (backend.rs's
/// `named_call_ref' alike), so the address is not tested, as
/// `direct_native_funcall' does not test it.  A count of zero (a
/// compiled `(apply)', a discarded funcall of a variable holding `apply')
/// is `invoke_subr_many's, which signals wrong-number-of-arguments where
/// GNU's Fapply reads args[-1], the deviation round 461 recorded by name;
/// a negative count, which comp.c never passes, is its native-ice.
///
/// # Safety
/// As comp.c's call: ARGUMENT_COUNT live words at ARGUMENTS, a valid
/// address when there is none.
#[inline(always)]
pub(super) unsafe fn direct_native_apply(
    index: usize,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count >= 1 {
        // SAFETY: generated code supplies the GNU MANY count/pointer pair,
        // the address a frame slot's or a local array's.
        let words = unsafe { std::slice::from_raw_parts(arguments, argument_count as usize) };
        return with_active(|active| {
            let Some(subroutine) = entered_subr(active, index) else {
                return 0;
            };
            invoke_native_apply(active, words)
                .unwrap_or_else(|| invoke_subr_entry(active, subroutine, words))
        });
    }
    // SAFETY: as the caller's.
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// alloc.c:Flist at the MANY ABI: the cells consed from the last argument
/// back.  Every non-positive count is the empty list, as in C.
pub(super) unsafe extern "C" fn direct_native_list(
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    let count = usize::try_from(argument_count).unwrap_or(0);
    if count != 0 && arguments.is_null() {
        return invoke_subr_error("native subroutine arguments are null");
    }
    let values: &[NativeWord] = if count == 0 {
        &[]
    } else {
        // SAFETY: generated code supplies the GNU MANY count/pointer pair;
        // the nonempty pointer was checked above.
        unsafe { std::slice::from_raw_parts(arguments, count) }
    };
    with_active(|active| {
        let heap = &mut unsafe { &mut *active.runtime }.heap;
        values
            .iter()
            .rev()
            .fold(0, |tail, value| heap.cons(*value, tail))
    })
}

/// fns.c:Fnconc at the MANY ABI, without the subr's own entry.
pub(super) unsafe extern "C" fn direct_native_nconc(
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    let count = usize::try_from(argument_count).unwrap_or(0);
    if count != 0 && arguments.is_null() {
        return invoke_subr_error("native subroutine arguments are null");
    }
    let values: &[NativeWord] = if count == 0 {
        &[]
    } else {
        // SAFETY: generated code supplies the GNU MANY count/pointer pair;
        // the nonempty pointer was checked above.
        unsafe { std::slice::from_raw_parts(arguments, count) }
    };
    with_active(|active| {
        // SAFETY: generated code passes live Lisp_Object words.
        let values = unsafe { live_values(values) };
        match crate::lisp::primitives::nconc_values(values, || {
            unsafe { &mut *active.interpreter.get() }
                .maybe_quit(unsafe { &mut *active.environment.get() })
        }) {
            Ok(value) => value.word(),
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

/// fns.c:Fdelq, which native code calls through its freloc slot with
/// nothing between: `primitives::delq_body', the body the subr's arm
/// calls through `delq', in line, through `invoke_direct_subr''s path,
/// the general entry's own (the ACTIVE_CALL test, and an error left
/// through `remember_active_helper_error' after the body has returned
/// it, the cells it unlinked before the signal left unlinked, as Fdelq
/// leaves them).
pub(super) extern "C" fn direct_native_delq(elt: NativeWord, list: NativeWord) -> NativeWord {
    invoke_direct_subr(
        |interpreter, values, environment| {
            crate::lisp::primitives::delq_body(interpreter, values[0], values[1], environment)
        },
        &[elt, list],
    )
}

/// fns.c:Fassoc, which native code calls through its freloc slot with
/// nothing between, as `direct_native_delq' is of Fdelq: Fassoc's first
/// line (`primitives::native_assoc') in line, Fassq's walk or the rest of
/// Fassoc's body out of line.  The subr's arm calls the whole body.
pub(super) extern "C" fn direct_native_assoc(
    key: NativeWord,
    alist: NativeWord,
    testfn: NativeWord,
) -> NativeWord {
    invoke_direct_subr(
        |interpreter, values, environment| {
            crate::lisp::primitives::native_assoc(
                interpreter,
                values[0],
                values[1],
                values[2],
                environment,
            )
        },
        &[key, alist, testfn],
    )
}

pub(super) extern "C" fn direct_native_memq(element: NativeWord, list: NativeWord) -> NativeWord {
    with_active(|active| native_memq(active, element, list))
}

pub(super) extern "C" fn direct_native_assq(key: NativeWord, list: NativeWord) -> NativeWord {
    with_active(|active| native_assq(active, key, list))
}

pub(super) extern "C" fn direct_native_get(symbol: NativeWord, property: NativeWord) -> NativeWord {
    with_active(|active| invoke_native_get(active, symbol, property))
}

pub(super) extern "C" fn direct_native_nreverse(sequence: NativeWord) -> NativeWord {
    with_active(|active| {
        invoke_native_nreverse(active, sequence)
            .unwrap_or_else(|| slow_unary_subr(SNREVERSE, sequence))
    })
}

pub(super) extern "C" fn direct_native_length(sequence: NativeWord) -> NativeWord {
    with_active(|active| {
        invoke_native_length(active, sequence).unwrap_or_else(|| slow_unary_subr(SLENGTH, sequence))
    })
}

pub(super) extern "C" fn direct_native_plist_member(
    plist: NativeWord,
    property: NativeWord,
    predicate: NativeWord,
) -> NativeWord {
    with_active(|active| native_plist_member(active, plist, property, predicate))
}

pub(super) unsafe extern "C" fn direct_native_make_closure(
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    let Ok(argument_count) = usize::try_from(argument_count) else {
        return invoke_subr_error("negative make-closure argument count");
    };
    if argument_count == 0 || arguments.is_null() {
        return invoke_subr_error("make-closure native ABI requires a prototype");
    }
    let arguments = unsafe { std::slice::from_raw_parts(arguments, argument_count) };
    with_active(|active| invoke_native_make_closure(active, arguments))
}

fn native_subr_address(index: usize) -> *mut c_void {
    super::generated_native_subrs::native_subr_address(index)
}

#[derive(Clone, Copy)]
enum DirectFuncallTarget {
    Builtin(crate::lisp::types::BuiltinRef),
    Native {
        native: crate::lisp::types::NativeFunctionRef,
        function: super::loader::DirectNativeFunction,
    },
    ByteCode {
        closure: crate::lisp::types::ClosureRef,
    },
}

fn builtin_call_signature(
    maximum: super::abi::NativeMaxArgs,
) -> (NativeCallingConvention, Option<usize>) {
    match maximum {
        // eval.c:funcall_subr's fixed switch covers only a0..a8.
        super::abi::NativeMaxArgs::Fixed(maximum) if maximum <= 8 => {
            (NativeCallingConvention::Fixed, Some(maximum as usize))
        }
        // GNU dispatches larger finite max_args through aMANY and does not
        // apply the finite value as an upper-bound check.
        super::abi::NativeMaxArgs::Fixed(_) | super::abi::NativeMaxArgs::Many => {
            (NativeCallingConvention::Many, None)
        }
        super::abi::NativeMaxArgs::Unevalled => unreachable!("handled before dispatch"),
    }
}

impl DirectFuncallTarget {
    fn apply_padded_argument_count(self, argument_count: usize) -> usize {
        let (minimum, maximum) = match self {
            Self::Builtin(subr) => (
                usize::from(subr.descriptor().min_args),
                match subr.descriptor().max_args() {
                    // eval.c:funcall_subr only pads finite C subrs in the
                    // a0..a8 branch.  A finite max_args above eight is
                    // dispatched through aMANY and receives the original
                    // vector unchanged.
                    super::abi::NativeMaxArgs::Fixed(maximum) if maximum <= 8 => {
                        Some(maximum as usize)
                    }
                    super::abi::NativeMaxArgs::Fixed(_)
                    | super::abi::NativeMaxArgs::Many
                    | super::abi::NativeMaxArgs::Unevalled => None,
                },
            ),
            Self::Native { function, .. } => (function.min_args, function.max_args),
            Self::ByteCode { .. } => return argument_count,
        };
        maximum
            .filter(|maximum| argument_count >= minimum && argument_count < *maximum)
            .unwrap_or(argument_count)
    }

    fn invoke(self, active: &ActiveCall, arguments: NativeArgs) -> Result<NativeWord, LispError> {
        if let Self::ByteCode { closure } = self {
            // SAFETY: Ffuncall's argument vector belongs to the native
            // caller, which keeps each Lisp_Object live, as XUNTAG reads it
            // without a reverse map; byte code returns to this frame.
            let values = unsafe { live_values(arguments.slice()) };
            let result = unsafe { &mut *active.interpreter.get() }.execute_bytecode_funcall_body(
                closure,
                values,
                unsafe { &mut *active.environment.get() },
            );

            return result.and_then(|value| {
                unsafe { &mut *active.runtime }
                    .heap
                    .encode(&value)
                    .map_err(|error| super::lisp::native_ice(&error))
            });
        }

        let (target, convention, minimum, maximum, function_value) = match self {
            Self::Builtin(subr) => {
                let descriptor = subr.descriptor();
                let maximum = descriptor.max_args();
                if matches!(maximum, super::abi::NativeMaxArgs::Unevalled) {
                    return Err(LispError::SignalValue(Value::list([
                        Value::symbol("invalid-function"),
                        Value::BuiltinFunc(subr),
                    ])));
                }
                let (convention, maximum) = builtin_call_signature(maximum);
                (
                    descriptor.function.get(),
                    convention,
                    usize::from(descriptor.min_args),
                    maximum,
                    Value::BuiltinFunc(subr),
                )
            }
            Self::Native { native, function } => (
                function.target,
                function.convention,
                function.min_args,
                function.max_args,
                Value::NativeFunction(native),
            ),
            Self::ByteCode { .. } => unreachable!("handled above"),
        };

        if arguments.len() < minimum || maximum.is_some_and(|maximum| arguments.len() > maximum) {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("wrong-number-of-arguments"),
                function_value,
                Value::Integer(arguments.len() as i64),
            ])));
        }

        if matches!(convention, NativeCallingConvention::Fixed) {
            let maximum = maximum.expect("a fixed subr has a finite maximum arity");
            // eval.c:funcall_subr copies only to supply omitted optional
            // arguments. Fully supplied fixed calls use the original words.
            if arguments.len() < maximum {
                // funcall_subr's argbuf: a fixed target takes at most eight.
                let mut padded = [0; 8];
                // SAFETY: the caller's live words, fewer than eight.
                padded[..arguments.len()].copy_from_slice(unsafe { arguments.slice() });
                let padded = NativeArgs {
                    address: padded.as_ptr(),
                    count: maximum,
                };
                return Ok(unsafe { call_word_target(target, convention, padded) });
            }
        }
        Ok(unsafe { call_word_target(target, convention, arguments) })
    }
}

fn direct_funcall_target(
    interpreter: &Interpreter,
    environment: &Env,
    function: &Value,
) -> Option<DirectFuncallTarget> {
    // Ffuncall/indirect_function follows the symbol's actual function
    // cell. The word already names that symbol; do not resolve its text
    // back through the interned-name cache on every native call. The
    // classes are read by the tag and the header (SUBRP, CLOSUREP), not
    // by the whole classification of the word.
    let resolved = match function.symbol_cell() {
        Some(name) => interpreter
            .lookup_function_symbol(&name, environment)
            .ok()?,
        None => *function,
    };
    funcall_target_of(resolved)
}

/// The class of a resolved funcall target (SUBRP, a native function,
/// CLOSUREP), by the tag and the header.
#[inline(always)]
fn funcall_target_of(resolved: Value) -> Option<DirectFuncallTarget> {
    if let Some(subr) = resolved.builtin_ref() {
        return Some(DirectFuncallTarget::Builtin(subr));
    }
    if let Some(native) = resolved.native_function_ref() {
        return super::loader::direct_function(native)
            .map(|function| DirectFuncallTarget::Native { native, function });
    }
    resolved
        .closure_ref()
        .filter(|closure| closure.is_bytecode())
        .map(|closure| DirectFuncallTarget::ByteCode { closure })
}

/// A native function a funcall resolved to.  Its register counts
/// (`refresh_register_counts') admit the call when its target is not
/// dynamic and takes at most six fixed arguments, the count among them;
/// it is then called as funcall_subr calls it.
#[derive(Clone, Copy)]
struct RegisteredNative(crate::lisp::types::NativeFunctionRef);

impl RegisteredNative {
    /// funcall_subr's arity test: COUNT lies in the function's range.
    #[inline(always)]
    fn admits(self, count: usize) -> bool {
        count <= 6 && self.0.register_counts() & (1 << count) != 0
    }

    /// funcall_subr's test for a MANY function: at least its minimum.
    #[inline(always)]
    fn admits_many(self, count: usize) -> bool {
        self.0.many_registers() && count >= self.0.min_args() as usize
    }

    /// The target called with ARGUMENTS and nil for each omitted optional
    /// argument, as funcall_subr pads them: through funcall_subr's switch
    /// in line when SWITCH_IN_LINE, else through `call_word_target'
    /// (`plain_native_funcall' says where).  The maximum is at most six,
    /// as funcall_subr's `eassume (maxargs <= 8)' says its bound.
    ///
    /// # Safety
    /// `admits' holds for the number of ARGUMENTS.
    #[inline(always)]
    unsafe fn call<const SWITCH_IN_LINE: bool>(self, arguments: NativeArgs) -> NativeWord {
        let target = self.0.target();
        let maximum = self.0.max_args_word() as usize;
        // SAFETY: `admits' holds, so `refresh_register_counts' found the
        // maximum within 0..=6.
        unsafe { std::hint::assert_unchecked(maximum <= 6) };
        if arguments.len() == maximum {
            // SAFETY: as the caller's: a fixed target of MAXIMUM arguments.
            return unsafe {
                if SWITCH_IN_LINE {
                    switch_on_max_args(target, maximum, arguments)
                } else {
                    call_word_target(target, NativeCallingConvention::Fixed, arguments)
                }
            };
        }
        let mut padded = [0; 6];
        // SAFETY: the caller's live words, which `admits' bounds by six.
        padded[..arguments.len()].copy_from_slice(unsafe { arguments.slice() });
        let padded = NativeArgs {
            address: padded.as_ptr(),
            count: maximum,
        };
        // SAFETY: as above, with the omitted arguments nil.
        unsafe {
            if SWITCH_IN_LINE {
                switch_on_max_args(target, maximum, padded)
            } else {
                call_word_target(target, NativeCallingConvention::Fixed, padded)
            }
        }
    }
}

/// funcall_general's first step in one read: FUNCTION itself, or a
/// symbol's function cell.  A cell that is a symbol (an alias) is the
/// start of the chain `direct_funcall_target' walks; `None' for a void
/// cell.
#[inline(always)]
fn funcall_function_cell(
    interpreter: &Interpreter,
    environment: &Env,
    function: Value,
) -> Option<Value> {
    match function.symbol_cell() {
        Some(name) => interpreter.raw_function_binding_symbol(&name, environment),
        None => Some(function),
    }
}

/// eval.c:Ffuncall's call of funcall_general for the words of a native
/// Ffuncall call, the function first: the symbol's function cell read
/// once (FUNCTION itself when it is no symbol), then the object's type
/// once, SUBRP and then CLOSUREP, and the one arm that type selects,
/// given what was found: a native function `invoke_plain_native_funcall',
/// a C subr `invoke_plain_builtin_funcall', a closure
/// `invoke_plain_bytecode_funcall'.  The call's word, or its error
/// remembered and 0.  None, with nothing changed, for
/// `invoke_native_funcall': when the arm declines, and for any other
/// callee (a symbol in the cell, a void cell, a list), which
/// funcall_general follows, loads or signals for.
///
/// The arms are in line in every caller.  SWITCH_IN_LINE says how a
/// native function's fixed call (`RegisteredNative::call') reaches
/// funcall_subr's switch: in line (`switch_on_max_args') in Ffuncall's
/// own entry (`direct_native_funcall') and in the subrs that call
/// Ffuncall with call1's and call2's words (mapcar1's call1, Fmaphash's
/// and Fplist_member's call2), through `call_word_target' in Fapply, a
/// per-call-site choice: in line there, it made native `apply' of a
/// byte-compiled function 6 instructions a call dearer than round 471's.
/// Native `maphash' of a byte-compiled function is one instruction an
/// entry dearer than round 471's: the byte-code arm's answer jumps past
/// the subr arm's entry tests, which LLVM lays before the full path's
/// call.  With the arms a call in Fmaphash, as GNU's Fmaphash calls
/// Ffuncall, the jump went, but a natively compiled callee paid 30
/// instructions an entry.
///
/// # Safety
/// ARGUMENTS hold the function at least and are live: `funcall''s entry
/// tests its count first, Fapply's count is at least one, and call1's
/// and call2's arrays hold the function.
#[inline(always)]
unsafe fn plain_native_funcall<const SWITCH_IN_LINE: bool>(
    active: &ActiveCall,
    arguments: NativeArgs,
) -> Option<NativeWord> {
    // SAFETY: the caller's: at least the function.
    let (function_word, call_arguments) = unsafe { arguments.split_first_unchecked() };
    // SAFETY: the caller's live word.
    let function = unsafe { Value::from_word(function_word) };
    // funcall_general's read of the live cell.
    let callee = match function.symbol_cell() {
        Some(name) => name.cell().function.get(),
        None => function,
    };
    let header = callee.untag_vectorlike()?;
    // SAFETY: a vectorlike word names an allocated vector, as in `kind's
    // vectorlike arm, and each arm is given the object as the type its
    // header was found to be: an allocated PVEC_SUBR is a native
    // function, a static one a DEFUN's NativeSubr at the same address.
    unsafe {
        if crate::lisp::alloc::vectors::is_subr(header) {
            if crate::lisp::alloc::vectors::subr_is_allocated(header) {
                let native =
                    RegisteredNative(crate::lisp::types::NativeFunctionRef::from_raw(header));
                invoke_plain_native_funcall::<SWITCH_IN_LINE>(
                    active,
                    function,
                    native,
                    call_arguments,
                )
            } else {
                let subr = crate::lisp::types::BuiltinRef::from_raw(header as usize);
                invoke_plain_builtin_funcall(active, function, subr, call_arguments)
            }
        } else if crate::lisp::alloc::vectors::header_is(
            header,
            crate::lisp::alloc::VectorTag::Closure,
        ) {
            invoke_plain_bytecode_funcall(
                active,
                function,
                crate::lisp::types::ClosureRef::from_raw(header),
                call_arguments,
            )
        } else {
            None
        }
    }
}

/// eval.c:Ffuncall -> funcall_subr of NATIVE, FUNCTION's own native
/// function or the one in its function cell, when nothing else happens
/// on the way in: maybe_quit finds no quit and no fatal signal, the depth
/// stays within max-lisp-eval-depth, no termination is pending, the
/// debugger is not to stop at this call, Edebug is not entered, calls are
/// not profiled (`plain_bcall_entry') and no collection is due
/// (lisp.h:maybe_gc's test as `active_collection_cannot_be_due' makes it,
/// on the trigger of the active call's collector, which is the heap's of
/// ACTIVE's runtime: `with_active_call' names the record and the
/// collector together, a call nested in an active call runs on that
/// call's runtime (`invoke_nested', `invoke_registers'), and a thread
/// switch saves and restores both, `with_thread_suspended').  The frame
/// is recorded and the function called with ARGUMENTS as the full path
/// below would call it.  The call's word, or its error remembered and 0,
/// after the frame's pop.  None, with nothing changed, when any of that
/// does not hold or the function does not take this many arguments.
///
/// The callee runs in this activation and its helpers make their
/// references from ACTIVE's pointers, so this frame holds none across the
/// call: each is made from the pointer for the statement that uses it
/// (S-DERIVED).
#[inline(always)]
fn invoke_plain_native_funcall<const SWITCH_IN_LINE: bool>(
    active: &ActiveCall,
    function: Value,
    native: RegisteredNative,
    arguments: NativeArgs,
) -> Option<NativeWord> {
    let interpreter = active.interpreter.get();
    let fixed = native.admits(arguments.len());
    // SAFETY: the activation's pointees outlive this call, and no other
    // reference to them is live in this frame.
    if !(fixed || native.admits_many(arguments.len()))
        || !unsafe { &*interpreter }.plain_bcall_entry()
        || !active_collection_cannot_be_due()
    {
        return None;
    }
    // SAFETY: the frame records the words' address and count, as GNU's
    // record_in_backtrace does; the call returns.
    let depth = unsafe { (*interpreter).enter_plain_native_funcall(function, arguments.slice()) };
    let word = if fixed {
        // SAFETY: the register counts admit this many arguments for the
        // native function's fixed-arity target.
        unsafe { native.call::<SWITCH_IN_LINE>(arguments) }
    } else {
        // SAFETY: a MANY target, given the calling native frame's own
        // argument vector, as funcall_subr's `aMANY (numargs, args)'.
        unsafe { call_many_target(native.0.target(), arguments) }
    };
    // SAFETY: the activation's pointers, after the call.
    Some(unsafe { leave_plain_native_funcall(active, interpreter, depth, word) })
}

/// eval.c:Ffuncall's exit for a call the plain native arms recorded at
/// DEPTH (its index): `backtrace_debug_on_exit (specpdl_ref_to_ptr
/// (count))', the record read at the index it was made at, and when it
/// is not marked, `lisp_eval_depth--' and the pop, which drops any frame
/// a signalling byte op left above the record (`truncate_backtrace_frames'),
/// and WORD.  A marked record's debugger is out of line, as Ffuncall's
/// call_debugger is.
///
/// # Safety
/// INTERPRETER is ACTIVE's, with no reference made from it live in the
/// caller.
#[inline(always)]
unsafe fn leave_plain_native_funcall(
    active: &ActiveCall,
    interpreter: *mut Interpreter,
    depth: usize,
    word: NativeWord,
) -> NativeWord {
    // SAFETY: the caller's; a reference for each statement.
    if unsafe { &*interpreter }.frame_debug_on_exit(depth) {
        return unsafe { leave_marked_native_funcall(active, interpreter, depth, word) };
    }
    unsafe { &mut *interpreter }.leave_plain_funcall(depth);
    word
}

/// `leave_plain_native_funcall' for a record `backtrace-debug' marked
/// (the plain arms decline while debug-on-next-call is set, so
/// do_debug_on_call marks none of their records): Ffuncall's
/// `call_debugger (list2 (Qexit, val))', whose value is the call's, then
/// the pop; the debugger's error remembered and 0, after the pop.
///
/// # Safety
/// As `leave_plain_native_funcall's.
#[cold]
#[inline(never)]
unsafe fn leave_marked_native_funcall(
    active: &ActiveCall,
    interpreter: *mut Interpreter,
    depth: usize,
    word: NativeWord,
) -> NativeWord {
    // SAFETY: the caller's; the debugger's pointers are the activation's.
    let result = unsafe {
        native_funcall_exit_debugger(interpreter, active.runtime, active.environment.get(), word)
    };
    unsafe { &mut *interpreter }.leave_plain_funcall(depth);
    result.unwrap_or_else(|error| {
        remember_helper_error(active, error);
        0
    })
}

/// eval.c:Ffuncall -> funcall_subr of SUBR, FUNCTION's own C subr or the
/// one in its function cell, under the conditions of
/// `invoke_plain_native_funcall' on the way in: the frame recorded, then
/// funcall_subr's one test of the count against min_args and max_args
/// (3139-3147), a fixed subr of at most eight arguments called by the
/// switch on its maximum with nil for each omitted optional argument
/// (funcall_subr's argbuf), a MANY subr or one of more than eight with the
/// words as they are, and any other count signalled from inside the frame
/// (`signal_plain_funcall_arity').  The call's word, or its error
/// remembered and 0, after the frame's pop.  None, with nothing changed,
/// when an entry test fails and for `backtrace-eval', whose frame the
/// full path records with the evaluator's environment for it (S6).
#[inline(always)]
fn invoke_plain_builtin_funcall(
    active: &ActiveCall,
    function: Value,
    subr: crate::lisp::types::BuiltinRef,
    arguments: NativeArgs,
) -> Option<NativeWord> {
    if subr == crate::lisp::native_comp::abi::backtrace_eval_subr() {
        return None;
    }
    let interpreter = active.interpreter.get();
    // SAFETY: as `invoke_plain_native_funcall's: a reference for each
    // statement, none across the subr's call.
    if !unsafe { &*interpreter }.plain_bcall_entry() || !active_collection_cannot_be_due() {
        return None;
    }
    let depth = unsafe { (*interpreter).enter_plain_native_funcall(function, arguments.slice()) };
    let descriptor = subr.descriptor();
    let count = arguments.len();
    let target = descriptor.function.get();
    'arity: {
        if count < usize::from(descriptor.min_args) {
            break 'arity;
        }
        // UNEVALLED is -1 and MANY -2.  `numargs <= maxargs && maxargs <=
        // 8' with funcall_subr's `eassume (numargs >= 0)': the maximum, a
        // count from 0 to 8, then the count against it.
        let maximum = descriptor.max_args_word();
        let word = if maximum as u16 <= 8 && count <= maximum as usize {
            let maximum = maximum as usize;
            let mut argbuf = MaybeUninit::<[NativeWord; 8]>::uninit();
            let a = if count < maximum {
                let a = argbuf.as_mut_ptr().cast::<NativeWord>();
                // SAFETY: funcall_subr's memcpy of the caller's COUNT live
                // words and memclear of the rest up to MAXIMUM, at most
                // eight, into the buffer.
                unsafe {
                    std::ptr::copy_nonoverlapping(arguments.address, a, count);
                    a.add(count).write_bytes(0, maximum - count);
                }
                NativeArgs {
                    address: a,
                    count: maximum,
                }
            } else {
                arguments
            };
            // SAFETY: the descriptor's target is a function of MAXIMUM
            // words, at most eight, and A holds as many.
            unsafe { call_fixed_target(target, maximum, a) }
        } else if maximum == -2 || maximum > 8 {
            // SAFETY: a MANY target, or one of more than eight called as
            // funcall_subr calls it, given the caller's words.
            unsafe { call_many_target(target, arguments) }
        } else {
            break 'arity;
        };
        // SAFETY: the activation's pointers, after the call.
        return Some(unsafe { leave_plain_native_funcall(active, interpreter, depth, word) });
    }
    // SAFETY: as above.
    Some(unsafe { signal_plain_funcall_arity(active, interpreter, subr, count, depth) })
}

/// funcall_subr's `Anything else is an error' (3186-3193) for SUBR given
/// COUNT words, from inside the frame recorded at DEPTH, as xsignal is:
/// invalid-function for a special form, wrong-number-of-arguments with the
/// count for the rest, settled by signal_or_quit with the frame on the
/// backtrace (handler-bind and the debugger see it), then the frame's pop
/// and the error remembered, and 0.
///
/// # Safety
/// INTERPRETER is ACTIVE's, with no reference made from it live in the
/// caller.
#[cold]
#[inline(never)]
unsafe fn signal_plain_funcall_arity(
    active: &ActiveCall,
    interpreter: *mut Interpreter,
    subr: crate::lisp::types::BuiltinRef,
    count: usize,
    depth: usize,
) -> NativeWord {
    let function = Value::BuiltinFunc(subr);
    let error = LispError::SignalValue(if subr.descriptor().max_args_word() == -1 {
        Value::list([Value::symbol("invalid-function"), function])
    } else {
        Value::list([
            Value::symbol("wrong-number-of-arguments"),
            function,
            Value::Integer(count as i64),
        ])
    });
    // SAFETY: the caller's; a reference for each statement, the debugger
    // signal_or_quit can run making its own.
    let error = unsafe { &mut *interpreter }
        .signal_or_quit(error, unsafe { &mut *active.environment.get() });
    unsafe { &mut *interpreter }.leave_plain_funcall(depth);
    remember_helper_error(active, error);
    0
}

/// eval.c:Ffuncall -> funcall_general -> funcall_lambda -> exec_byte_code
/// of CLOSURE, FUNCTION's own closure or the one in its function cell,
/// when it is byte code, under the conditions of
/// `invoke_plain_native_funcall', as `plain_funcall' runs one for Rust:
/// the frame recorded, then the closure's activation entered in this
/// frame with the record's depth (`funcall_closure_recorded', which
/// counts the arguments as funcall_lambda does), whose ends take
/// Ffuncall's `backtrace_debug_on_exit (count)' and the frame's pop: a
/// return of the verified loop that left the specpdl and the backtrace
/// as long as at its entry (`run_entered_then's compare) by
/// `RecordedCall', which then reads the record at its index unchecked,
/// every other end by `leave_recorded_call'.  The callee can run
/// Lisp, which can switch threads: the references to the interpreter
/// and the environment the call is given are made from the activation's
/// pointers before it and serve its exit, as `plain_funcall's own do,
/// and this frame makes none after it but for an error remembered
/// (S-DERIVED).  Out of line, as exec_byte_code is below Ffuncall, so
/// that the native and subr arms keep the registers they had.  The
/// call's word, or its error remembered and 0, after the frame's pop.
/// None, with nothing changed, for an interpreted closure
/// (funcall_lambda's other case) or when an entry test fails.
#[inline(never)]
fn invoke_plain_bytecode_funcall(
    active: &ActiveCall,
    function: Value,
    closure: crate::lisp::types::ClosureRef,
    arguments: NativeArgs,
) -> Option<NativeWord> {
    // SAFETY: the activation's pointees outlive this call.
    if !closure.is_bytecode()
        || !unsafe { &*active.interpreter.get() }.plain_bcall_entry()
        || !active_collection_cannot_be_due()
    {
        return None;
    }
    let depth = unsafe { &mut *active.interpreter.get() }
        .enter_plain_native_funcall(function, unsafe { arguments.slice() });
    // SAFETY: Ffuncall's argument vector belongs to the native caller,
    // which keeps each word live until the call returns; byte code
    // returns to this frame.
    let values = unsafe { live_values(arguments.slice()) };
    // The call and Ffuncall's exit of it, the record popped, as
    // `plain_funcall's closure arm takes them.
    let result = crate::lisp::bytecode::vm::funcall_closure_recorded(
        unsafe { &mut *active.interpreter.get() },
        closure,
        values,
        unsafe { &mut *active.environment.get() },
        depth,
    );
    Some(match result {
        Ok(value) => value.word(),
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    })
}

/// eval.c:Ffuncall's call_debugger with (exit VALUE) before it drops its
/// backtrace record, when backtrace-debug marked the frame.  The native
/// word stays live until the debugger receives the same Lisp object; the
/// debugger's return value is the call's.
///
/// The debugger is Lisp, and native code it runs makes its own reference
/// to the runtime: the one made here ends before the debugger runs and
/// another is made after it (S-DERIVED).
///
/// # Safety
/// The three pointers are the active call's, with no reference made from
/// them live in the caller.
#[cold]
#[inline(never)]
unsafe fn native_funcall_exit_debugger(
    interpreter: *mut Interpreter,
    runtime: *mut NativeRuntime,
    environment: *mut Env,
    word: NativeWord,
) -> Result<NativeWord, LispError> {
    // SAFETY: the caller's; each reference is made for one statement.
    let value = unsafe { &mut *runtime }
        .heap
        .decode(word)
        .map_err(|error| super::lisp::native_ice(&error))?;
    let value =
        unsafe { &mut *interpreter }.call_exit_debugger(value, unsafe { &mut *environment })?;
    unsafe { &mut *runtime }
        .heap
        .encode(&value)
        .map_err(|error| super::lisp::native_ice(&error))
}

/// eval.c:Ffuncall -> funcall_general -> funcall_subr for targets whose
/// argument vector can remain in GNU's machine-word ABI.  Unsupported
/// callable classes take the ordinary evaluator path; supported builtins and
/// non-dynamic native subrs are called directly in the current activation,
/// with the same optional-argument rules as their C counterparts.
#[inline(never)]
fn invoke_native_funcall(active: &ActiveCall, arguments: NativeArgs) -> Option<NativeWord> {
    let (function_word, call_arguments) = arguments.split_first()?;
    // The active call's pointers, which a call below leaves as they are (a
    // nested call puts the environment back).  A reference made from one
    // ends at each call that can run Lisp: native code under it makes its
    // own from the same pointers, and a thread switch there writes the
    // interpreter's shell.  After such a call it is made again from the
    // pointer, as `emaxx_native_gc_collect' makes its own.
    let (interpreter_pointer, environment_pointer, runtime_pointer) = (
        active.interpreter.get(),
        active.environment.get(),
        active.runtime,
    );
    let runtime = unsafe { &mut *runtime_pointer };
    let interpreter = unsafe { &mut *interpreter_pointer };
    let environment = unsafe { &mut *environment_pointer };
    let original_function = unsafe { runtime.heap.decode_live(function_word) }.ok()?;

    // do_debug_on_call needs the full debugger/specpdl path.  Keep that cold
    // state on the general evaluator path until that C lifecycle is shared by
    // both entries; the normal raw path below is otherwise the literal
    // Ffuncall order.
    if interpreter.debug_on_next_call() {
        return None;
    }

    if let Err(error) = interpreter.begin_funcall(environment) {
        remember_helper_error(active, error);
        return Some(0);
    }
    // begin_funcall's maybe_quit can run the debugger for a quit.
    let runtime = unsafe { &mut *runtime_pointer };
    let interpreter = unsafe { &mut *interpreter_pointer };
    let environment = unsafe { &mut *environment_pointer };
    // The frame is written and popped in place, as eval_sub's is.
    let depth = interpreter.backtrace_frames_len();
    // SAFETY: the frame records the words' address and count; the call
    // returns.
    interpreter.push_native_backtrace_frame(original_function, unsafe { call_arguments.slice() });
    let result = {
        interpreter.capture_current_backtrace_context(None, environment, None);

        // Ffuncall calls maybe_gc after record_in_backtrace and before
        // dispatch; the registers are spilled for the collector only
        // once the trigger is reached (`maybe_gc_active').
        if !runtime.heap.collection_cannot_be_due() {
            unsafe { emaxx_native_gc_trampoline() };
        }
        let interpreter = unsafe { &mut *interpreter_pointer };
        let environment = unsafe { &mut *environment_pointer };
        // The collection's hooks/finalizers may replace the function cell.
        // Resolve it only after collection, including changes of callable
        // kind. The fallback reuses this same Ffuncall frame and depth.
        // A native function is never a symbol: the cell is tested for one
        // before it is tested for an alias.
        let cell = funcall_function_cell(interpreter, environment, original_function);
        let registered = cell
            .and_then(Value::native_function_ref)
            .map(RegisteredNative)
            .filter(|native| native.admits(call_arguments.len()));
        let target = || match cell.filter(|cell| cell.symbol_cell().is_none()) {
            Some(resolved) => funcall_target_of(resolved),
            None => direct_funcall_target(interpreter, environment, &original_function),
        };
        let result = match registered {
            // SAFETY: the register counts admit this many arguments for
            // the native function's fixed-arity target.
            Some(native) => Ok(unsafe { native.call::<true>(call_arguments) }),
            None => match target() {
                Some(target) => target.invoke(active, call_arguments),
                None => {
                    // SAFETY: as the byte-code case's: the caller's live
                    // words, for a call that returns.
                    let values = unsafe { live_values(call_arguments.slice()) };
                    interpreter
                        .funcall_body(original_function, values, environment)
                        .and_then(|value| {
                            unsafe { &mut *runtime_pointer }
                                .heap
                                .encode(&value)
                                .map_err(|error| super::lisp::native_ice(&error))
                        })
                }
            },
        };
        let interpreter = unsafe { &mut *interpreter_pointer };
        let environment = unsafe { &mut *environment_pointer };
        // The error keeps its box: signal_or_quit marks a signal it has
        // settled there.
        match result {
            // SAFETY: the active call's pointers; this frame's references
            // made from them are not used after this.
            Ok(word) if interpreter.current_backtrace_debug_on_exit() => unsafe {
                native_funcall_exit_debugger(
                    interpreter_pointer,
                    runtime_pointer,
                    environment_pointer,
                    word,
                )
            },
            Ok(word) => Ok(word),
            Err(error) => Err(interpreter.signal_or_quit(error, environment)),
        }
    };
    let interpreter = unsafe { &mut *interpreter_pointer };
    interpreter.truncate_backtrace_frames(depth);
    interpreter.end_funcall();

    Some(match result {
        Ok(word) => word,
        Err(error) => {
            remember_helper_error(active, error);
            0
        }
    })
}

/// eval.c:Fapply.  GNU counts the final proper list, copies the fixed
/// arguments and its elements into one Ffuncall vector, and, for a spread
/// list of two elements or more, pads with nil the call of a SUBRP
/// (`apply_padded_count').  Keep that vector in native words so
/// Lisp_Object arguments do not cross through the typed evaluator merely
/// to be handed back to generated code.
fn invoke_native_apply(active: &ActiveCall, arguments: &[NativeWord]) -> Option<NativeWord> {
    let (&spread, fixed) = arguments.split_last()?;
    let spread_length = match native_proper_list_length(active, spread) {
        Ok(Some(length)) => length,
        Ok(None) => return None,
        Err(()) => return Some(0),
    };
    let given = fixed.len().saturating_add(spread_length);
    // Fapply's single nil argument becomes Ffuncall's nil function.
    let mut total = given.max(1);
    // Fapply's FUN is its first argument: with a single one, the spread
    // list itself, which no SUBRP is, so that its call is not padded.
    if spread_length > 1
        && let Some(&function) = fixed.first()
    {
        let padded = apply_padded_count(
            active,
            // SAFETY: the caller's function word, live in its activation.
            unsafe { Value::from_word(function) },
            given - 1,
        )?;
        total = total.max(padded + 1);
    }
    // SAFE_ALLOCA_LISP (funcall_args, ...): a call of the function below
    // may signal, jumping past this frame.
    let mut inline = [0; 8];
    let words = NativeWords::take(active, &mut inline, total);
    // Fapply's copies into funcall_args, stores through the words'
    // pointer (`NativeWords::store'); the call reads them as its arguments.
    words.store(0, fixed);
    let mut tail = spread;
    words.store_each(fixed.len()..given, || {
        let car = unsafe { native_car(tail) };
        tail = unsafe { native_cdr(tail) };
        car
    });
    let funcall_arguments = NativeArgs::of(words.stored());
    // SAFETY: Fapply's funcall_nargs, TOTAL, is at least one.
    let result = unsafe { plain_native_funcall::<false>(active, funcall_arguments) }
        .or_else(|| invoke_native_funcall(active, funcall_arguments));
    words.release(active);
    result
}

/// eval.c:Fapply's count of the arguments of its Ffuncall of FUNCTION,
/// given COUNT of them (2728-2747): a symbol's function cell read once
/// ("Optimize for no indirection"), the chain followed when the cell
/// holds a symbol (nil among them; t is answered as itself, where
/// indirect_function follows t's cell), then the object's header
/// tested once, SUBRP and inside it the allocated area
/// bits for a native function against a DEFUN's static subr; a SUBRP
/// whose maximum exceeds COUNT and whose minimum COUNT meets is called
/// with its maximum, the rest nil, as
/// `DirectFuncallTarget::apply_padded_argument_count' counts it; COUNT
/// for any other function.  None for a native function with dynamic
/// binding, whose apply the subr's own entry makes.
#[inline(always)]
fn apply_padded_count(active: &ActiveCall, function: Value, count: usize) -> Option<usize> {
    let function = match function.symbol_cell() {
        Some(name) => {
            // Fapply's `fun = XSYMBOL (fun)->u.s.function'.
            let cell = name.cell().function.get();
            if cell.word() & TAG_MASK == TAG_SYMBOL {
                // `fun = indirect_function (fun)' and `if (NILP (fun)) fun
                // = args[0]' (2730-2734): the chain as
                // `lookup_function_symbol' follows it, or FUNCTION itself
                // for a void chain.
                // SAFETY: the activation's pointees, for this statement.
                unsafe { &*active.interpreter.get() }
                    .lookup_function_symbol(&name, unsafe { &*active.environment.get() })
                    .unwrap_or(function)
            } else {
                cell
            }
        }
        None => function,
    };
    let Some(header) = function.untag_vectorlike() else {
        return Some(count);
    };
    // SAFETY: a vectorlike word names an allocated vector, as in `kind's
    // vectorlike arm, and each arm is given the object as the type its
    // header was found to be: an allocated PVEC_SUBR is a native
    // function, a static one a DEFUN's NativeSubr at the same address.
    unsafe {
        if !crate::lisp::alloc::vectors::is_subr(header) {
            return Some(count);
        }
        if !crate::lisp::alloc::vectors::subr_is_allocated(header) {
            let subr = crate::lisp::types::BuiltinRef::from_raw(header as usize);
            return Some(DirectFuncallTarget::Builtin(subr).apply_padded_argument_count(count));
        }
        let native = crate::lisp::types::NativeFunctionRef::from_raw(header);
        super::loader::direct_function(native).map(|target| {
            DirectFuncallTarget::Native {
                native,
                function: target,
            }
            .apply_padded_argument_count(count)
        })
    }
}

/// eval.c:Ffuncall of ARGUMENTS (the function first) from inside a subr
/// native code called (mapcar1, Fmaphash, Fplist_member): the native
/// paths, `plain_native_funcall' then `invoke_native_funcall', and for a
/// call both decline (debug-on-next-call, an undecodable word) funcall's
/// own path, FUNCALL being its index.  ARGUMENTS are call1's or call2's
/// array, never empty.
#[inline(always)]
fn native_funcall_in_subr<const N: usize>(
    active: &ActiveCall,
    funcall: usize,
    arguments: &[NativeWord; N],
) -> NativeWord {
    const { assert!(N >= 1) };
    // SAFETY: N words, the function among them.
    match unsafe { plain_native_funcall::<true>(active, NativeArgs::of(arguments)) } {
        Some(word) => word,
        None => invoke_native_funcall(active, NativeArgs::of(arguments))
            .unwrap_or_else(|| invoke_subr(funcall, arguments)),
    }
}

/// fns.c:Fmapcar/mapcar1 for a proper list, a function of its own as the
/// DEFUN is (with one caller it would be inlined into the entry, whose
/// loop then spills more).  The length is established before
/// the first call, but each cdr is read after its callback so destructive
/// shortening has GNU's observable effect.  Other sequence types remain on
/// the general primitive path.
#[inline(never)]
fn invoke_native_mapcar(active: &ActiveCall, arguments: &[NativeWord]) -> Option<NativeWord> {
    let [function, sequence] = arguments else {
        return None;
    };
    let length = match native_proper_list_length(active, *sequence) {
        Ok(Some(length)) => length,
        Ok(None) => return None,
        Err(()) => return Some(0),
    };
    if length == 0 {
        return Some(0);
    }

    let funcall = SFUNCALL;
    // SAFE_ALLOCA_LISP (args, leni): up to 32 results on the stack, the
    // rest in the specpdl's vector; a callback may signal, jumping past
    // this frame.
    let mut inline = [0; 32];
    let results = NativeWords::take(active, &mut inline, length);
    // mapcar1 writes `vals[i]' for i < leni, the array's length: the range
    // asserted once, each store below unchecked.
    assert!(length <= results.count);
    let mut tail = *sequence;
    let mut mapped_count = 0;
    while mapped_count < length && native_consp(tail) {
        let item = unsafe { native_car(tail) };
        // mapcar1's Ffuncall.
        let mapped = native_funcall_in_subr(active, funcall, &[*function, item]);
        // mapcar1's `vals[i] = dummy', after the call.
        // SAFETY: mapped_count < length <= count, by the loop's test and
        // the assertion above.
        unsafe { results.set_unchecked(mapped_count, mapped) };
        if native_call_has_pending_error(active) {
            results.release(active);
            return Some(0);
        }
        mapped_count += 1;
        tail = unsafe { native_cdr(tail) };
    }
    // Fmapcar's Flist (nmapped, args), which allocates and runs no Lisp.
    let result = results.stored()[..mapped_count]
        .iter()
        .rev()
        .fold(0, |tail, value| {
            unsafe { &mut *active.runtime }.heap.cons(*value, tail)
        });
    results.release(active);
    Some(result)
}

/// lisp.h:SAFE_ALLOCA_LISP for a native helper's COUNT words: the
/// helper's INLINE array when they fit, rooted as an ephemeral range, else
/// a vector the specpdl holds (`UnwindAction::Array'), which marks them
/// and which its unbind or a non-local exit's unwinding frees.  A signal
/// below the helper jumps past its frame (`jump_nonlocal'), which owns
/// neither; `release' is SAFE_FREE, on the paths that return.
#[derive(Clone, Copy)]
struct NativeWords {
    address: *mut NativeWord,
    count: usize,
    in_specpdl: bool,
}

impl NativeWords {
    /// COUNT nil words, in INLINE when they fit.
    #[inline(always)]
    fn take<const N: usize>(
        active: &ActiveCall,
        inline: &mut [NativeWord; N],
        count: usize,
    ) -> Self {
        if count > N {
            return Self::take_from_specpdl(active, count);
        }
        let address = inline.as_mut_ptr();
        unsafe { &mut *active.runtime }.push_ephemeral_root_range(address, count);
        Self {
            address,
            count,
            in_specpdl: false,
        }
    }

    /// record_unwind_protect_array of a fresh heap vector.
    #[cold]
    #[inline(never)]
    fn take_from_specpdl(active: &ActiveCall, count: usize) -> Self {
        let array = crate::lisp::eval::LispArray::new(count);
        let address = array.as_mut_ptr().cast::<NativeWord>();
        unsafe { &mut *active.runtime }.record_unwind(
            unsafe { &mut *active.interpreter.get() },
            UnwindAction::Array(std::mem::ManuallyDrop::new(array)),
        );
        Self {
            address,
            count,
            in_specpdl: true,
        }
    }

    /// Store WORD as the word at INDEX: mapcar1's `vals[i] = dummy' and
    /// Fapply's copies, stores through the SAFE_ALLOCA_LISP pointer.  The
    /// collector reads the words through that same pointer during any
    /// call that can collect (the ephemeral root range in
    /// `collect_native_heap_now', the specpdl vector in its entry's
    /// `mark_values'), so a helper holds no reference to them across
    /// such a call: a `&mut' slice kept across it is what both aliasing
    /// models forbid, the collector's read being a foreign read of the
    /// memory it covers, after which a store through it is undefined.
    /// Each store is one write through the pointer, made by no reference,
    /// and checked by the caller's assertion of its whole range, as
    /// mapcar1 stores `vals[i]' for i < leni unchecked.
    ///
    /// # Safety
    /// INDEX is less than the count of words taken.
    #[inline(always)]
    unsafe fn set_unchecked(self, index: usize, word: NativeWord) {
        debug_assert!(index < self.count);
        // SAFETY: one of the COUNT words (the caller's), which stay where
        // they are until `release' or the unwinding past the helper.
        unsafe { self.address.add(index).write(word) }
    }

    /// Store WORDS from INDEX on, as `set_unchecked' stores one: Fapply's copy of
    /// its fixed arguments, the range asserted once as the slice's copy
    /// asserted it.
    #[inline(always)]
    fn store(self, index: usize, words: &[NativeWord]) {
        assert!(index <= self.count && words.len() <= self.count - index);
        // SAFETY: inside the COUNT words, by the assertion; WORDS are the
        // caller's, which no word of the helper's overlaps.
        unsafe {
            std::ptr::copy_nonoverlapping(words.as_ptr(), self.address.add(index), words.len());
        }
    }

    /// Store at each index of RANGE the word NEXT makes, as `set_unchecked' stores
    /// one: Fapply's walk of its spread list into funcall_args, the range
    /// asserted once as the slice's walk asserted it.  NEXT runs no Lisp.
    #[inline(always)]
    fn store_each(self, range: std::ops::Range<usize>, mut next: impl FnMut() -> NativeWord) {
        assert!(range.start <= range.end && range.end <= self.count);
        for index in range {
            // SAFETY: inside the COUNT words, by the assertion.
            unsafe { self.address.add(index).write(next()) }
        }
    }

    /// The words, all stored, as a shared slice: for the call Fapply makes
    /// with them, through which nothing is stored while it is held (the
    /// collector's reads during the call leave it valid), and for
    /// Fmapcar's Flist, which runs no Lisp while it reads them.
    #[inline(always)]
    fn stored<'a>(self) -> &'a [NativeWord] {
        // SAFETY: COUNT words that stay where they are until `release' or
        // the unwinding past the helper; no store is made to them while
        // the slice is held.
        unsafe { std::slice::from_raw_parts(self.address, self.count) }
    }

    /// SAFE_FREE: the words given back on a path that returns.
    #[inline(always)]
    fn release(self, active: &ActiveCall) {
        if self.in_specpdl {
            Self::release_specpdl(active, self.address);
        } else {
            unsafe { &mut *active.runtime }.pop_ephemeral_root_range(self.count);
        }
    }

    /// SAFE_FREE's safe_free (sa_count): the vector's entry, which is the
    /// innermost, popped and freed.  GNU's safe_free pops to sa_count and
    /// asserts (eassert: a checking build alone) that each entry it frees
    /// is SAFE_ALLOCA's own; a plain build frees whatever lies there.  A
    /// vector no entry records, or entries an unbalanced callee left above
    /// its own, is that impossible state; here it stops the process in
    /// every build, as emacs_abort does, since the path is the cold one and
    /// freeing or running what is not the vector's would hide it.
    #[cold]
    #[inline(never)]
    fn release_specpdl(active: &ActiveCall, address: *mut NativeWord) {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let innermost = interpreter.specpdl_index().checked_sub(1);
        if innermost.is_none()
            || interpreter.array_entry_depth(address.cast::<Value>().cast_const()) != innermost
        {
            crate::lisp::primitives::batch_stdout::stderr_write(
                b"emaxx: SAFE_FREE of a vector that is not the innermost specpdl entry\n",
            );
            std::process::abort();
        }
        if let Some(entry) = interpreter.pop_specpdl_entry() {
            // The vector's entry runs nothing but its free.
            let undone =
                interpreter.undo_specpdl_entry(entry, unsafe { &mut *active.environment.get() });
            debug_assert!(undone.is_ok());
        }
    }
}

// Descriptor callbacks are real GNU ABI function pointers, including user
// callbacks and nonlocal-error propagation through the existing native frame.
fn hash_table_native_hash(
    key: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
    standard: Option<crate::lisp::eval::RuntimeHashTest>,
) -> u32 {
    with_active(|active| {
        let table = unsafe { crate::lisp::types::HashTableRef::from_raw(table.cast()) };
        let key = unsafe { Value::from_word(key) };
        if let Some(test) = standard {
            return crate::lisp::primitives::standard_hash_code(
                unsafe { &*active.interpreter.get() },
                test,
                &key,
            );
        }
        match crate::lisp::primitives::hash_table_hash_code(
            unsafe { &mut *active.interpreter.get() },
            table,
            &key,
            unsafe { &mut *active.environment.get() },
        ) {
            Ok(hash) => hash,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

pub(crate) extern "C" fn hash_table_hash_eq(
    key: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> u32 {
    hash_table_native_hash(key, table, Some(crate::lisp::eval::RuntimeHashTest::Eq))
}
pub(crate) extern "C" fn hash_table_hash_eql(
    key: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> u32 {
    hash_table_native_hash(key, table, Some(crate::lisp::eval::RuntimeHashTest::Eql))
}
pub(crate) extern "C" fn hash_table_hash_equal(
    key: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> u32 {
    hash_table_native_hash(key, table, Some(crate::lisp::eval::RuntimeHashTest::Equal))
}
pub(crate) extern "C" fn hash_table_hash_user(
    key: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> u32 {
    hash_table_native_hash(key, table, None)
}

fn hash_table_native_compare(
    left: usize,
    right: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> usize {
    with_active(|active| {
        let table = unsafe { crate::lisp::types::HashTableRef::from_raw(table.cast()) };
        let left = unsafe { Value::from_word(left) };
        let right = unsafe { Value::from_word(right) };
        match crate::lisp::primitives::hash_table_key_matches(
            unsafe { &mut *active.interpreter.get() },
            table,
            &left,
            &right,
            unsafe { &mut *active.environment.get() },
        ) {
            Ok(equal) => native_boolean(equal),
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}
pub(crate) extern "C" fn hash_table_compare_eql(
    left: usize,
    right: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> usize {
    hash_table_native_compare(left, right, table)
}
pub(crate) extern "C" fn hash_table_compare_equal(
    left: usize,
    right: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> usize {
    hash_table_native_compare(left, right, table)
}
pub(crate) extern "C" fn hash_table_compare_user(
    left: usize,
    right: usize,
    table: *mut crate::lisp::alloc::vectors::hash_tables::LispHashTable,
) -> usize {
    hash_table_native_compare(left, right, table)
}

/// fns.c:Fmaphash/DOHASH_SAFE.  The table's numeric slot order is re-read
/// after every callback because GNU permits replacing or removing the current
/// entry.  Keep the callback and its arguments in Lisp_Object words so a
/// native or byte-code target follows Ffuncall without first round-tripping
/// the entire table through the generic primitive dispatcher.
fn invoke_native_maphash(active: &ActiveCall, arguments: &[NativeWord]) -> Option<NativeWord> {
    let [function, table] = arguments else {
        return None;
    };
    let table_value = match unsafe { (&mut *active.runtime).heap.decode_live(*table) } {
        Ok(value) => value,
        Err(error) => {
            remember_helper_error(active, super::lisp::native_ice(&error));
            return Some(0);
        }
    };
    let Kind::HashTable(table_id) = table_value.kind() else {
        return None;
    };

    let funcall = SFUNCALL;
    let mut slot = 0;
    loop {
        let capacity = table_id.capacity();
        if slot >= capacity {
            break;
        }
        let Some((entry_slot, key, value)) = table_id.entry_at_or_after(slot) else {
            break;
        };
        if entry_slot >= capacity {
            break;
        }
        slot = entry_slot + 1;

        let key = match unsafe { &mut *active.runtime }.heap.encode(&key) {
            Ok(word) => word,
            Err(error) => {
                remember_helper_error(active, super::lisp::native_ice(&error));
                return Some(0);
            }
        };
        let value = match unsafe { &mut *active.runtime }.heap.encode(&value) {
            Ok(word) => word,
            Err(error) => {
                remember_helper_error(active, super::lisp::native_ice(&error));
                return Some(0);
            }
        };
        native_funcall_in_subr(active, funcall, &[*function, key, value]);
        if native_call_has_pending_error(active) {
            return Some(0);
        }
    }
    Some(0)
}

/// alloc.c:Fmake_closure copies a closure prototype and substitutes the
/// supplied Lisp_Object words at the front of a fresh constants vector.
/// Decode only because Emaxx's record arena owns typed Values; do not route
/// this C primitive through name lookup and the general evaluator dispatcher.
fn invoke_native_make_closure(active: &ActiveCall, arguments: &[NativeWord]) -> NativeWord {
    let Some((prototype, closure_vars)) = arguments.split_first() else {
        remember_helper_error(
            active,
            super::lisp::native_ice("make-closure native ABI requires a prototype"),
        );
        return 0;
    };
    let prototype = match decode_word(active, *prototype) {
        Ok(prototype) => prototype,
        Err(error) => {
            remember_helper_error(active, error);
            return 0;
        }
    };
    // The decoded words live in this block alone: a signal below jumps
    // past this frame, which then holds nothing to drop (`jump_nonlocal').
    let closure = {
        let mut decoded_vars = smallvec::SmallVec::<[Value; 8]>::new();
        closure_vars
            .iter()
            .try_for_each(|closure_var| {
                decoded_vars.push(decode_word(active, *closure_var)?);
                Ok(())
            })
            .and_then(|()| {
                unsafe { &mut *active.interpreter.get() }.make_closure(&prototype, &decoded_vars)
            })
    };
    let closure = match closure {
        Ok(closure) => closure,
        Err(error) => {
            remember_helper_error(active, error);
            return 0;
        }
    };
    match unsafe { &mut *active.runtime }.heap.encode(&closure) {
        Ok(word) => word,
        Err(error) => {
            remember_helper_error(active, super::lisp::native_ice(&error));
            0
        }
    }
}

/// fns.c:Fnreverse's list branch.  GNU rewrites each cons cdr in place,
/// reports a cycle when traversal comes back to the original head, and checks
/// the final tail only after those writes.  Other sequence kinds stay on the
/// general primitive path.
fn invoke_native_nreverse(active: &ActiveCall, sequence: NativeWord) -> Option<NativeWord> {
    if sequence == 0 {
        return Some(0);
    }
    if !native_consp(sequence) {
        return None;
    }

    let mut previous = 0;
    let mut tail = sequence;
    while native_consp(tail) {
        let next = unsafe { native_cdr(tail) };
        if next == sequence {
            let error = decode_word(active, sequence).map(|sequence| {
                LispError::SignalValue(Value::list([Value::symbol("circular-list"), sequence]))
            });
            remember_helper_error(active, error.unwrap_or_else(|error| error));
            return Some(0);
        }
        unsafe {
            (*(tail.wrapping_sub(TAG_CONS) as *const NativeCons)).set_cdr(previous);
        }
        previous = tail;
        tail = next;
    }

    if tail != 0 {
        let error =
            decode_word(active, sequence).map(|sequence| wrong_type_argument("listp", sequence));
        remember_helper_error(active, error.unwrap_or_else(|error| error));
        return Some(0);
    }
    Some(previous)
}

/// fns.c:Flength/list_length for a proper cons list.  GNU uses the same
/// FOR_EACH_TAIL traversal as `native_proper_list_length`; malformed lists
/// and non-list sequence types stay on the general path so its exact Lisp
/// error and pseudovector handling remain authoritative.
fn invoke_native_length(active: &ActiveCall, sequence: NativeWord) -> Option<NativeWord> {
    if sequence == 0 {
        return Some(TAG_FIXNUM_LOW);
    }
    if sequence & TAG_MASK == TAG_STRING {
        // fns.c:Flength's SCHARS, read in place.
        // SAFETY: the caller's argument word is live.
        let Kind::StringObject(state) = unsafe { Value::from_word(sequence) }.kind() else {
            return None;
        };
        let length = state.borrow().len();
        return Some(
            length
                .wrapping_shl(FIXNUM_BITS)
                .wrapping_add(TAG_FIXNUM_LOW),
        );
    }
    if !native_consp(sequence) {
        return None;
    }
    match native_proper_list_length(active, sequence) {
        Ok(Some(length)) => Some(
            length
                .wrapping_shl(FIXNUM_BITS)
                .wrapping_add(TAG_FIXNUM_LOW),
        ),
        Ok(None) => None,
        Err(()) => Some(0),
    }
}

fn native_call_has_pending_error(active: &ActiveCall) -> bool {
    unsafe { &*active.runtime }
        .current_call()
        .is_some_and(|call| call.state.get() & PENDING_ERROR != 0)
}

/// fns.c:list_length, including lisp.h:FOR_EACH_TAIL's Brent cycle check and
/// maybe_quit cadence, for Fapply's count, Fmapcar's Flength and Flength's
/// own.  Ok(None) leaves the signal of a dotted or circular list to each
/// caller's subr (`wrong-type-argument listp' with the list's end, or
/// `circular-list' with the tail at which the cycle is found); Err means
/// maybe_quit has already installed the non-local exit in the active
/// native call.
fn native_proper_list_length(active: &ActiveCall, list: NativeWord) -> Result<Option<usize>, ()> {
    let mut length = 0_usize;
    let mut tail = list;
    let mut tortoise = tail;
    let mut maximum = 2_isize;
    let mut remaining_high = 0_isize;
    let mut remaining_low = 2_u16;
    while native_consp(tail) {
        // list_length's `i++', with no test: every cell is a distinct
        // allocation of 16 bytes or more, and a cycle ends the walk at the
        // tortoise long before the count could reach usize::MAX.
        length += 1;
        tail = unsafe { native_cdr(tail) };
        remaining_low = remaining_low.wrapping_sub(1);
        let mut compare_tortoise = remaining_low != 0;
        if !compare_tortoise {
            // lisp.h:maybe_quit: probably_quit only for a quit or a
            // signal pending.
            if !unsafe { &*active.interpreter.get() }.quit_check_clear() {
                runtime_maybe_quit();
                if native_call_has_pending_error(active) {
                    return Err(());
                }
            }
            remaining_high = remaining_high.wrapping_sub(1);
            compare_tortoise = remaining_high > 0;
        }
        if !compare_tortoise {
            maximum = maximum.wrapping_shl(1);
            remaining_high = maximum;
            remaining_low = maximum as u16;
            remaining_high >>= u16::BITS;
            tortoise = tail;
        } else if tail == tortoise {
            return Ok(None);
        }
    }
    Ok((tail == 0).then_some(length))
}

/// data.c:SYMBOLP: bare symbols always qualify; positioned symbols qualify
/// only while the process-wide compatibility flag is enabled.
fn native_symbolp(active: &ActiveCall, word: NativeWord) -> Result<bool, LispError> {
    if word & TAG_MASK == TAG_SYMBOL {
        return Ok(true);
    }
    if !unsafe { &*active.interpreter.get() }.symbols_with_positions_enabled() {
        return Ok(false);
    }
    let value = decode_word(active, word)?;
    Ok(matches!(value.kind(), Kind::SymbolWithPos(_)))
}

/// The non-vectorlike portion of data.c:Ftype_of is a pure tag dispatch.
/// Pseudovectors stay on the general path because GNU inspects their precise
/// subtype (including records, closures, and native subrs).
fn native_scalar_type_word(word: NativeWord) -> Option<NativeWord> {
    let type_index = if word & TAG_MASK == TAG_SYMBOL {
        NATIVE_TYPE_SYMBOL
    } else if word & 3 == TAG_FIXNUM_LOW {
        NATIVE_TYPE_INTEGER
    } else {
        match word & TAG_MASK {
            TAG_STRING => NATIVE_TYPE_STRING,
            TAG_CONS => NATIVE_TYPE_CONS,
            TAG_FLOAT => NATIVE_TYPE_FLOAT,
            TAG_VECTORLIKE => return None,
            _ => return None,
        }
    };
    Some(native_type_symbol_word(type_index))
}

/// data.c:Fsymbol_value reads the global symbol value cell, not the current
/// lexical environment.  Restrict this raw-word path to bare symbols; GNU's
/// conditional symbol-with-position handling remains in the general path.
fn invoke_native_symbol_value(active: &ActiveCall, word: NativeWord) -> Option<NativeWord> {
    if word & TAG_MASK != TAG_SYMBOL {
        return None;
    }
    let symbol = unsafe { (&*active.runtime).heap.bare_symbol_value_state(word) }?;
    if let Some(value) =
        unsafe { &*active.interpreter.get() }.plain_global_binding_value_symbol(&symbol)
    {
        return Some(value.word());
    }
    let value = unsafe { &*active.interpreter.get() }.symbol_value_cell_symbol(&symbol);
    let value = value.map_err(|error| match error.kind() {
        // data.c:Fsymbol_value uses the original SYMBOL in xsignal1,
        // not the name of the final cell reached through a variable alias.
        LispErrorKind::Void(_) => LispError::SignalValue(Value::list([
            Value::Symbol(symbol_key!("void-variable").symbol()),
            Value::Symbol(symbol),
        ])),
        _ => error,
    });
    Some(
        match value.and_then(|value| {
            unsafe { &mut *active.runtime }
                .heap
                .encode(&value)
                .map_err(|error| super::lisp::native_ice(&error))
        }) {
            Ok(word) => word,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        },
    )
}

#[inline(always)]
fn native_consp(value: NativeWord) -> bool {
    value & TAG_MASK == TAG_CONS
}

#[inline(always)]
unsafe fn native_car(value: NativeWord) -> NativeWord {
    debug_assert!(native_consp(value));
    unsafe { (*(value.wrapping_sub(TAG_CONS) as *const NativeCons)).car() }
}

#[inline(always)]
unsafe fn native_cdr(value: NativeWord) -> NativeWord {
    debug_assert!(native_consp(value));
    unsafe { (*(value.wrapping_sub(TAG_CONS) as *const NativeCons)).cdr() }
}

/// lisp.h:maybe_remove_pos_from_symbol after the caller checked the C flag.
/// PSEUDOVECTORP only reads the subtype; it never traverses an unrelated
/// cons or vector. Only a positioned symbol needs its bare-symbol field.
fn native_remove_symbol_position(word: NativeWord) -> NativeWord {
    if word & TAG_MASK != TAG_VECTORLIKE {
        return word;
    }
    let header = word.wrapping_sub(TAG_VECTORLIKE) as *mut crate::lisp::alloc::VectorHeader;
    // SAFETY: the active native argument roots this live allocation. Inspect
    // only its header before selecting the positioned-symbol field layout.
    if unsafe { crate::lisp::alloc::vectors::header_tag(header) }
        != crate::lisp::alloc::VectorTag::SymbolWithPos
    {
        return word;
    }
    let object = unsafe { crate::lisp::types::SymbolWithPosRef::from_raw(header) };
    object.symbol().word()
}

fn native_eq(active: &ActiveCall, left: NativeWord, right: NativeWord) -> Result<bool, LispError> {
    Ok(native_eq_word(active, left, right))
}

/// lisp.h:EQ: one word is one object, and while `symbols-with-pos-enabled'
/// is set a symbol with position (vectorlike) is its bare symbol.
#[inline(always)]
fn native_eq_word(active: &ActiveCall, left: NativeWord, right: NativeWord) -> bool {
    if left == right {
        return true;
    }
    if !unsafe { &*active.interpreter.get() }.symbols_with_positions_enabled() {
        return false;
    }
    if left & TAG_MASK != TAG_VECTORLIKE && right & TAG_MASK != TAG_VECTORLIKE {
        return false;
    }
    native_remove_symbol_position(left) == native_remove_symbol_position(right)
}

/// eval.c:circular_list at TAIL, for a native walk to return from.
#[cold]
#[inline(never)]
fn native_circular_list(active: &ActiveCall, tail: NativeWord) -> NativeWord {
    let error = decode_word(active, tail)
        .map(|tail| LispError::SignalValue(Value::list([Value::symbol("circular-list"), tail])));
    remember_helper_error(active, error.unwrap_or_else(|error| error));
    0
}

/// data.c:wrong_type_argument (PREDICATE, OBJECT), for a native walk to
/// return from.
#[cold]
#[inline(never)]
fn native_wrong_type_argument(
    active: &ActiveCall,
    predicate: &'static str,
    object: NativeWord,
) -> NativeWord {
    let error = decode_word(active, object).map(|object| wrong_type_argument(predicate, object));
    remember_helper_error(active, error.unwrap_or_else(|error| error));
    0
}

/// fns.c:Feql only inspects float and bignum payloads; every other object
/// delegates to EQ.  Wide `Value::Integer`s use Emaxx's bignum-tagged bridge,
/// so they follow the same value-comparison branch as GNU bignums.
fn native_eql(active: &ActiveCall, left: NativeWord, right: NativeWord) -> Result<bool, LispError> {
    if left == right {
        return Ok(true);
    }
    if !matches!(left & TAG_MASK, TAG_FLOAT | TAG_VECTORLIKE) {
        return native_eq(active, left, right);
    }
    let left_value = decode_word(active, left)?;
    if !matches!(
        left_value.kind(),
        Kind::Float(_) | Kind::Integer(_) | Kind::BigInteger(_) | Kind::SymbolWithPos(_)
    ) {
        return Ok(false);
    }
    let right_value = decode_word(active, right)?;
    if matches!(
        left_value.kind(),
        Kind::Float(_) | Kind::Integer(_) | Kind::BigInteger(_)
    ) {
        Ok(crate::lisp::primitives::values_eql(
            &left_value,
            &right_value,
        ))
    } else if unsafe { &*active.interpreter.get() }.symbols_with_positions_enabled() {
        Ok(crate::lisp::primitives::values_eq_in_env(
            unsafe { &*active.interpreter.get() },
            &left_value,
            &right_value,
            unsafe { &*active.environment.get() },
        ))
    } else {
        Ok(false)
    }
}

/// Rust translation of fns.c:Fassq and lisp.h:FOR_EACH_TAIL.
fn native_assq(active: &ActiveCall, key: NativeWord, alist: NativeWord) -> NativeWord {
    let mut tail = alist;
    let mut tortoise = tail;
    let mut max = 2_isize;
    let mut n = 0_isize;
    let mut q = 2_u16;

    while native_consp(tail) {
        let entry = unsafe { native_car(tail) };
        if native_consp(entry) && native_eq_word(active, unsafe { native_car(entry) }, key) {
            return entry;
        }

        tail = unsafe { native_cdr(tail) };
        q = q.wrapping_sub(1);
        let mut compare_tortoise = q != 0;
        if !compare_tortoise {
            native_maybe_quit(active);
            n = n.wrapping_sub(1);
            compare_tortoise = n > 0;
        }
        if !compare_tortoise {
            max = max.wrapping_shl(1);
            n = max;
            q = max as u16;
            n >>= u16::BITS;
            tortoise = tail;
        } else if tail == tortoise {
            return native_circular_list(active, tail);
        }
    }

    if tail != 0 {
        return native_wrong_type_argument(active, "listp", alist);
    }
    0
}

/// fns.c:plist_get and lisp.h:FOR_EACH_TAIL_SAFE on native Lisp_Object
/// words.  A malformed tail or a cycle returns nil without signaling or
/// checking for quit, exactly as the C helper does.
fn native_plist_get(active: &ActiveCall, mut tail: NativeWord, property: NativeWord) -> NativeWord {
    let mut tortoise = tail;
    let mut max = 2_isize;
    let mut n = 0_isize;
    let mut q = 2_u16;

    while native_consp(tail) {
        let rest = unsafe { native_cdr(tail) };
        if !native_consp(rest) {
            break;
        }
        if native_eq_word(active, unsafe { native_car(tail) }, property) {
            return unsafe { native_car(rest) };
        }

        // plist_get advances once in its loop body and FOR_EACH_TAIL_SAFE
        // advances once more in the iterator expression.
        tail = unsafe { native_cdr(rest) };
        q = q.wrapping_sub(1);
        let mut compare_tortoise = q != 0;
        if !compare_tortoise {
            n = n.wrapping_sub(1);
            compare_tortoise = n > 0;
        }
        if !compare_tortoise {
            max = max.wrapping_shl(1);
            n = max;
            q = max as u16;
            n >>= u16::BITS;
            tortoise = tail;
        } else if tail == tortoise {
            return 0;
        }
    }
    0
}

/// fns.c:Fplist_member/plist_member and lisp.h:FOR_EACH_TAIL.  The current
/// property cell is returned unchanged, the value cell is skipped, and the
/// second cdr plus Brent cycle check happen in the loop increment exactly as
/// in GNU.  A non-nil predicate is called through the ordinary Ffuncall path.
fn native_plist_member(
    active: &ActiveCall,
    plist: NativeWord,
    property: NativeWord,
    predicate: NativeWord,
) -> NativeWord {
    let mut tail = plist;
    let mut tortoise = tail;
    let mut max = 2_isize;
    let mut n = 0_isize;
    let mut q = 2_u16;

    while native_consp(tail) {
        let matches = if predicate == 0 {
            match native_eq(active, unsafe { native_car(tail) }, property) {
                Ok(matches) => matches,
                Err(error) => {
                    remember_helper_error(active, error);
                    return 0;
                }
            }
        } else {
            let funcall = SFUNCALL;
            let result = native_funcall_in_subr(
                active,
                funcall,
                &[predicate, unsafe { native_car(tail) }, property],
            );
            if native_call_has_pending_error(active) {
                return 0;
            }
            result != 0
        };
        if matches {
            return tail;
        }

        tail = unsafe { native_cdr(tail) };
        if !native_consp(tail) {
            break;
        }

        tail = unsafe { native_cdr(tail) };
        q = q.wrapping_sub(1);
        let mut compare_tortoise = q != 0;
        if !compare_tortoise {
            native_maybe_quit(active);
            if native_call_has_pending_error(active) {
                return 0;
            }
            n = n.wrapping_sub(1);
            compare_tortoise = n > 0;
        }
        if !compare_tortoise {
            max = max.wrapping_shl(1);
            n = max;
            q = max as u16;
            n >>= u16::BITS;
            tortoise = tail;
        } else if tail == tortoise {
            let error = decode_word(active, tail).map(|tail| {
                LispError::SignalValue(Value::list([Value::symbol("circular-list"), tail]))
            });
            remember_helper_error(active, error.unwrap_or_else(|error| error));
            return 0;
        }
    }

    if tail != 0 {
        let error = decode_word(active, plist).map(|plist| {
            LispError::SignalValue(Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("plistp"),
                plist,
            ]))
        });
        remember_helper_error(active, error.unwrap_or_else(|error| error));
    }
    0
}

fn native_get_symbol_name(
    active: &ActiveCall,
    symbol: NativeWord,
) -> Result<SymbolName, LispError> {
    if symbol & TAG_MASK == TAG_SYMBOL
        && let Some(name) = unsafe { (&*active.runtime).heap.bare_symbol_value_state(symbol) }
    {
        return Ok(name);
    }

    let value = decode_word(active, symbol)?;
    crate::lisp::primitives::checked_symbol_identity(
        unsafe { &*active.interpreter.get() },
        &value,
        unsafe { &*active.environment.get() },
    )
}

/// fns.c:Fget: CHECK_SYMBOL, the overriding-plist Fassq/plist_get pair, and
/// finally the symbol's own plist.  All list traversal and EQ comparisons
/// stay on the same native words consumed by generated code.
fn invoke_native_get(active: &ActiveCall, symbol: NativeWord, property: NativeWord) -> NativeWord {
    let symbol_name = match native_get_symbol_name(active, symbol) {
        Ok(name) => name,
        Err(error) => {
            remember_helper_error(active, error);
            return 0;
        }
    };

    let interpreter = unsafe { &*active.interpreter.get() };
    if !interpreter.overriding_plist_environment_is_nil() {
        let entry = native_assq(
            active,
            symbol,
            interpreter.overriding_plist_environment_value().word(),
        );
        if native_call_has_pending_error(active) {
            return 0;
        }
        let overriding_plist = if native_consp(entry) {
            unsafe { native_cdr(entry) }
        } else {
            0
        };
        let value = native_plist_get(active, overriding_plist, property);
        if value != 0 {
            return value;
        }
    }
    // Fassq's maybe_quit can run the debugger for a quit, and Lisp run
    // there may switch threads, which writes the interpreter's shell: the
    // reference made above ends at that call, and this is another.
    let interpreter = unsafe { &*active.interpreter.get() };
    native_plist_get(
        active,
        interpreter.symbol_plist_symbol(&symbol_name).word(),
        property,
    )
}

/// Rust translation of fns.c:Fmemq and lisp.h:FOR_EACH_TAIL.
fn native_memq(active: &ActiveCall, element: NativeWord, list: NativeWord) -> NativeWord {
    let mut tail = list;
    let mut tortoise = tail;
    let mut max = 2_isize;
    let mut n = 0_isize;
    let mut q = 2_u16;

    while native_consp(tail) {
        if native_eq_word(active, unsafe { native_car(tail) }, element) {
            return tail;
        }

        tail = unsafe { native_cdr(tail) };
        q = q.wrapping_sub(1);
        let mut compare_tortoise = q != 0;
        if !compare_tortoise {
            native_maybe_quit(active);
            n = n.wrapping_sub(1);
            compare_tortoise = n > 0;
        }
        if !compare_tortoise {
            max = max.wrapping_shl(1);
            n = max;
            q = max as u16;
            n >>= u16::BITS;
            tortoise = tail;
        } else if tail == tortoise {
            return native_circular_list(active, tail);
        }
    }

    if tail != 0 {
        return native_wrong_type_argument(active, "listp", list);
    }
    0
}

#[derive(Clone, Copy)]
pub(crate) enum FixnumComparison {
    Less,
    Greater,
    LessOrEqual,
    GreaterOrEqual,
    Equal,
}

/// Fast half of the MANY numeric-comparison ABI from data.c.  GNU performs
/// the same immediate-tag test before entering its general number tower; the
/// overwhelmingly common two-fixnum case must not allocate Rust `Value`s or
/// pass through string-named primitive dispatch.
pub(crate) unsafe fn invoke_numeric_comparison(
    index: usize,
    comparison: FixnumComparison,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count == 2 && !arguments.is_null() {
        let left = unsafe { *arguments };
        let right = unsafe { *arguments.add(1) };
        if let (Some(left), Some(right)) = (decode_fixnum(left), decode_fixnum(right)) {
            let result = match comparison {
                FixnumComparison::Less => left < right,
                FixnumComparison::Greater => left > right,
                FixnumComparison::LessOrEqual => left <= right,
                FixnumComparison::GreaterOrEqual => left >= right,
                FixnumComparison::Equal => left == right,
            };
            return native_boolean(result);
        }
    }
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// The operation of data.c's arithmetic at the MANY ABI that
/// `invoke_fixnum_arithmetic' answers: arith_driver's Aadd (Fplus) and
/// Asub (Fminus), minmax_driver's ARITH_GRTR (Fmax) and ARITH_LESS (Fmin).
#[derive(Clone, Copy)]
pub(crate) enum FixnumArithmetic {
    Plus,
    Minus,
    Max,
    Min,
}

/// data.c:Fplus, Fminus, Fmax and Fmin at the MANY ABI, as
/// `invoke_numeric_comparison' is of the comparisons.  Of two fixnums,
/// arith_driver keeps the operation in its intmax_t accumulator, which
/// two fixnums cannot overflow, and make_int returns a fixnum when the
/// result is one; minmax_driver returns the winning argument itself, the
/// first of two equal ones.  Those answers are made of the words here;
/// every other count, operand or result (a bignum, a float, a marker, a
/// signal) is the subr's own call through `invoke_subr_many'.
///
/// # Safety
/// As `invoke_subr_many's: generated code's MANY count and vector.
pub(crate) unsafe fn invoke_fixnum_arithmetic(
    index: usize,
    operation: FixnumArithmetic,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    if argument_count == 2 && !arguments.is_null() {
        let (first, second) = unsafe { (*arguments, *arguments.add(1)) };
        if let (Some(left), Some(right)) = (decode_fixnum(first), decode_fixnum(second)) {
            let result = match operation {
                FixnumArithmetic::Plus => left + right,
                FixnumArithmetic::Minus => left - right,
                FixnumArithmetic::Max => return if right > left { second } else { first },
                FixnumArithmetic::Min => return if right < left { second } else { first },
            };
            if (MOST_NEGATIVE_FIXNUM..=MOST_POSITIVE_FIXNUM).contains(&result) {
                return ((result as NativeWord) << FIXNUM_BITS) | TAG_FIXNUM_LOW;
            }
        }
    }
    unsafe { invoke_subr_many(index, argument_count, arguments) }
}

/// alloc.c:Fcons is a two-word allocation and cannot inspect its operands.
/// Its generated ABI entry therefore bypasses the generic primitive router.
#[inline(always)]
pub(crate) fn invoke_cons(car: NativeWord, cdr: NativeWord) -> NativeWord {
    with_active_heap(|heap| heap.cons(car, cdr))
}

pub(crate) unsafe fn invoke_subr_many(
    index: usize,
    argument_count: isize,
    arguments: *const NativeWord,
) -> NativeWord {
    let argument_count = if argument_count < 0
        && super::abi::native_subrs()
            .get(index)
            .is_some_and(|subroutine| subroutine.name == "list")
    {
        // alloc.c:Flist intentionally treats every non-positive ptrdiff_t
        // count as the empty list.  comp.c relies on that exact C behavior
        // in the optional-&rest fallback, where `nargs - nonrest` is -1.
        0
    } else if let Ok(argument_count) = usize::try_from(argument_count) {
        argument_count
    } else {
        return invoke_subr_error("negative native subroutine argument count");
    };
    if argument_count != 0 && arguments.is_null() {
        return invoke_subr_error("native subroutine arguments are null");
    }
    let arguments = if argument_count == 0 {
        // GNU's MANY ABI may supply null for no arguments. Even an empty
        // Rust slice must have a nonnull aligned address.
        &[]
    } else {
        // SAFETY: Generated code supplies the GNU MANY count/pointer pair;
        // the nonempty pointer was checked above.
        unsafe { std::slice::from_raw_parts(arguments, argument_count) }
    };
    invoke_subr(index, arguments)
}

fn invoke_subr_error(message: &str) -> NativeWord {
    with_active(|active| {
        remember_helper_error(active, super::lisp::native_ice(message));
        0
    })
}

#[inline]
fn decode_fixnum(word: NativeWord) -> Option<i64> {
    (word & 3 == TAG_FIXNUM_LOW).then_some((word as isize >> FIXNUM_BITS) as i64)
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    #[link_name = "_longjmp"]
    fn platform_longjmp(buffer: *mut c_void, value: std::ffi::c_int) -> !;
}

#[cfg(not(target_os = "macos"))]
unsafe extern "C" {
    #[link_name = "longjmp"]
    fn platform_longjmp(buffer: *mut c_void, value: std::ffi::c_int) -> !;
}

/// longjmp to BUFFER: a handler's buffer, which generated code filled
/// with `_setjmp', or an invocation's escape buffer.
///
/// The rule for a non-local exit past Rust frames.  eval.c:unwind_to_catch
/// longjmps past C frames, which own nothing; a Rust frame this jump
/// leaves is not unwound, so every frame between the call and BUFFER's
/// `_setjmp' (the helper's, the closures `with_active' runs, the subr
/// dispatch's and the shim's) must be a plain old frame: nothing in it has
/// a destructor that would run later (no Vec, SmallVec, String, Box, Rc,
/// borrow or lock guard is live in it), and nothing after the jumping call
/// in it remains to be done.  A helper signals by calling
/// `remember_helper_error' or `remember_active_helper_error' as the last
/// thing on its error path, with what it owned already dropped; a Lisp
/// error inside Rust is an `Err' until then, and a Rust panic never
/// reaches native frames (an `extern "C"' boundary aborts on one).
/// Storage a helper keeps across a call that may signal is SAFE_ALLOCA's
/// (`NativeWords'): on its own stack, or held by the specpdl, whose
/// unwinding before the jump frees it.  Every call from Rust into native
/// code makes its own escape record, so a jump never passes the frame that
/// made the call, and Rust code that calls Lisp jumps on none of its exits
/// (an exit is an `Err' it returns, as the evaluator's collection returns
/// its Lisp's, `collect_naming'): the frames a jump passes are those of the
/// helper native code called, from its entry down to the jumping call,
/// which the gate `native_helper_errors_leave_plain_frames' checks, and
/// remember_helper_error is this function's one caller.
unsafe fn jump_nonlocal(buffer: *mut c_void) -> ! {
    // SAFETY: both kinds of buffer are larger than 68 bytes, and glibc's
    // `_setjmp' wrote the word at 64 of a handler's.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if unsafe { buffer.cast::<u8>().add(64).cast::<u32>().read_unaligned() } == NATIVE_ESCAPE_MARKER
    {
        unsafe { emaxx_native_longjmp(buffer) }
    }
    unsafe { platform_longjmp(buffer, 1) }
}

fn remember_helper_error(active: &ActiveCall, error: LispError) {
    let jump_buffer = prepare_helper_exit(active, error);
    if !jump_buffer.is_null() {
        unsafe { jump_nonlocal(jump_buffer) };
    }
}

/// `remember_helper_error' but its jump: ERROR settled, the handlers
/// searched and the specpdl unwound to the target (eval.c:signal_or_quit,
/// unwind_to_catch), whose buffer is answered for the caller to jump to,
/// or null.
#[inline(always)]
fn prepare_helper_exit(active: &ActiveCall, error: LispError) -> *mut c_void {
    // signal_or_quit runs handler-bind before unwind_to_catch removes the
    // signaling activations. Native helpers can signal without entering
    // Ffuncall, so settling only at that outer boundary loses their frames.
    let interpreter = unsafe { &mut *active.interpreter.get() };
    let environment = unsafe { &mut *active.environment.get() };
    let error = interpreter.signal_or_quit(error, environment);
    // SAFETY: the active call's runtime, no reference to it live here.
    unsafe {
        NativeRuntime::prepare_nonlocal_exit(
            active.runtime,
            &mut *active.interpreter.get(),
            &mut *active.environment.get(),
            error,
        )
    }
}

fn decode_word(active: &ActiveCall, word: NativeWord) -> Result<Value, LispError> {
    unsafe { (&mut *active.runtime).heap.decode_live(word) }
        .map_err(|error| super::lisp::native_ice(&error))
}

extern "C" fn runtime_wrong_type_argument(predicate: NativeWord, value: NativeWord) {
    with_active(|active| {
        let result = (|| {
            let predicate = decode_word(active, predicate)?;
            let value = decode_word(active, value)?;
            // wrong_type_argument (predicate, value): the predicate
            // symbol itself is the datum.
            predicate
                .check_symbol()
                .map_err(|_| wrong_type_argument("symbolp", predicate))?;
            Err::<(), _>(LispError::SignalValue(Value::list([
                Value::Symbol(symbol_key!("wrong-type-argument").symbol()),
                predicate,
                value,
            ])))
        })();
        if let Err(error) = result {
            remember_helper_error(active, error);
        }
    });
}

extern "C" fn runtime_pseudovector_typep(value: NativeWord, code: i32) -> bool {
    with_active(|active| match decode_word(active, value) {
        Ok(value) => match code {
            2 => {
                matches!(value.kind(), Kind::BigInteger(_))
                    || matches!(value.kind(), Kind::Integer(integer)
                            if !(MOST_NEGATIVE_FIXNUM..=MOST_POSITIVE_FIXNUM).contains(&integer))
            }
            6 => matches!(value.kind(), Kind::SymbolWithPos(_)),
            _ => false,
        },
        Err(error) => {
            remember_helper_error(active, error);
            false
        }
    })
}

extern "C" fn runtime_pure_write_error(value: NativeWord) {
    with_active(|active| match decode_word(active, value) {
        Ok(value) => remember_helper_error(
            active,
            LispError::SignalValue(Value::list([
                Value::symbol("error"),
                Value::string("Attempt to modify read-only object"),
                value,
            ])),
        ),
        Err(error) => remember_helper_error(active, error),
    });
}

/// eval.c:push_handler, as native code calls it through freloc: a record
/// of KIND (CATCHER or CONDITION_CASE) for TAG, from this thread's records
/// (push_handler_nosignal), on its list; native code pops it inline.
extern "C" fn runtime_push_handler(tag: NativeWord, kind: i32) -> *mut NativeHandler {
    with_active(|active| {
        if !matches!(kind, CATCHER | CONDITION_CASE) {
            remember_helper_error(
                active,
                super::lisp::native_ice("native push_handler received an unknown handler type"),
            );
            return std::ptr::null_mut();
        }
        let interpreter = unsafe { &mut *active.interpreter.get() };
        // A search's memo of the list is of the list it read.
        let place = interpreter.note_native_handler_push();
        let runtime = unsafe { &mut *active.runtime };
        let head = runtime.thread.handler();
        // SAFETY: HEAD is null or the list's head, one of the shell's
        // records; the record answered is the one kept above it, on no
        // list until the store below.
        let record = unsafe { runtime.handler_records.record_above(head) };
        // SAFETY: RECORD is one of the shell's records, which native code
        // reaches only once it is on the list (the store below): no other
        // pointer to it is in use while it is filled.
        unsafe {
            NativeHandler::fill(record, kind, tag, head);
            NativeHandler::set_depths(
                record,
                interpreter.lisp_eval_depth,
                interpreter.specpdl_index(),
                interpreter.backtrace_frames_len(),
                place,
            );
        }
        runtime.note_call_push(PUSHED_HANDLERS);
        runtime.thread.set_handler(record);
        record
    })
}

extern "C" fn runtime_record_unwind_protect_excursion() {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let saved = interpreter.save_excursion_state();
        unsafe { &mut *active.runtime }.record_unwind(interpreter, UnwindAction::Excursion(saved));
    });
}

extern "C" fn runtime_unbind_n(count: NativeWord) -> NativeWord {
    with_active(|active| {
        let result = (|| {
            let count = match decode_fixnum(count) {
                Some(count) => count,
                None => decode_word(active, count)?.as_integer()?,
            };
            let count = usize::try_from(count).map_err(|_| {
                super::lisp::native_ice("native byte-unbind received a negative count")
            })?;
            let interpreter = unsafe { &mut *active.interpreter.get() };
            // eval.c:unbind_to (SPECPDL_INDEX () - COUNT): the call's own
            // entries on the specpdl, innermost first.  A plain binding's
            // unbind is a store that runs nothing.
            let mut left = count;
            while left > 0 && interpreter.unbind_plain_innermost() {
                left -= 1;
            }
            if left > 0 {
                unbind_n_running(active, left)?;
            }
            Ok(0)
        })();
        match result {
            Ok(value) => value,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

/// `runtime_unbind_n' from the first of COUNT entries whose undo can run
/// Lisp: a watcher, a cleanup, or a store more than plain.
#[inline(never)]
fn unbind_n_running(active: &ActiveCall, count: usize) -> Result<(), LispError> {
    for _ in 0..count {
        // An entry's undo can run Lisp (a cleanup, a watcher), whose
        // native code makes its own references from these pointers and
        // which may switch threads: each entry is undone through
        // references of its own, and with none to the runtime.
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let environment = unsafe { &mut *active.environment.get() };
        if !interpreter.unbind_plain_innermost() {
            NativeRuntime::unwind_one(interpreter, environment)?;
        }
    }
    Ok(())
}

extern "C" fn runtime_save_restriction() {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let saved = interpreter.save_restriction_state();
        unsafe { &mut *active.runtime }
            .record_unwind(interpreter, UnwindAction::Restriction(Box::new(saved)));
    });
}

// comp.c:helper_GET_SYMBOL_WITH_POSITION returns the actual untagged object.
fn symbol_with_position_pointer(value: &Value) -> Result<*mut c_void, LispError> {
    let Kind::SymbolWithPos(object) = value.kind() else {
        return Err(wrong_type_argument("wrong-type-argument", *value));
    };
    Ok(object.identity() as *mut c_void)
}

extern "C" fn runtime_get_symbol_with_position(value: NativeWord) -> *mut c_void {
    with_active(|active| {
        let result = (|| {
            let value = decode_word(active, value)?;
            symbol_with_position_pointer(&value)
        })();
        match result {
            Ok(pointer) => pointer,
            Err(error) => {
                remember_helper_error(active, error);
                std::ptr::null_mut()
            }
        }
    })
}

extern "C" fn runtime_sanitizer_assert(value: NativeWord, kind: NativeWord) -> NativeWord {
    with_active(|active| {
        let result = (|| {
            let value = decode_word(active, value)?;
            let kind = decode_word(active, kind)?;
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            if !interpreter
                .symbol_value_key(cached_symbol!("comp-sanitizer-active"))
                .is_some_and(|active| active.is_truthy())
            {
                return Ok(0);
            }
            let valid = super::lisp::call(interpreter, environment, "cl-typep", &[value, kind])?;
            if valid.is_truthy() {
                return Ok(0);
            }
            // Each call below runs Lisp, whose native code makes its own
            // references from the active call's pointers and which may
            // switch threads: the references end at it and are made again.
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            let _ = super::lisp::call_c_primitive(
                interpreter,
                environment,
                "message",
                &[
                    Value::string("Comp sanitizer FAIL for %s with type %s"),
                    value,
                    kind,
                ],
            )?;
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            let _ = super::lisp::call(interpreter, environment, "backtrace", &[])?;
            Err(LispError::SignalValue(Value::list([
                Value::symbol("comp-sanitizer-error"),
                value,
                kind,
            ])))
        })();
        match result {
            Ok(value) => value,
            Err(error) => {
                remember_helper_error(active, error);
                0
            }
        }
    })
}

extern "C" fn runtime_record_unwind_current_buffer() {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        let buffer_id = interpreter.current_buffer_id();
        unsafe { &mut *active.runtime }
            .record_unwind(interpreter, UnwindAction::CurrentBuffer(buffer_id));
    });
}

extern "C" fn runtime_set_internal(
    symbol: NativeWord,
    value: NativeWord,
    where_: NativeWord,
    bind_kind: i32,
) {
    // data.c:set_internal's SYMBOL_PLAINVAL, untrapped case, which reads
    // no context: the store alone, as Bvarset's in the verified loop.
    if where_ == 0 && bind_kind == 0 {
        // SAFETY: generated code passes live Lisp_Object words.
        let (name, new) = unsafe { (Value::from_word(symbol), Value::from_word(value)) };
        if name
            .symbol_cell()
            .is_some_and(|symbol| symbol.cell().store_plain_value(new))
        {
            return;
        }
    }
    with_active(|active| {
        let result = (|| {
            let symbol = decode_word(active, symbol)?;
            let value = decode_word(active, value)?;
            let where_ = decode_word(active, where_)?;
            if !where_.is_nil() || bind_kind != 0 {
                return Err(super::lisp::native_ice(
                    "compiled set_internal used a nonstandard context",
                ));
            }
            // GNU's native code calls set_internal itself, not Fset by name.
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            let symbol = crate::lisp::primitives::checked_symbol_identity(
                interpreter,
                &symbol,
                environment,
            )?;
            crate::lisp::primitives::set_internal_symbol(interpreter, &symbol, value, environment)?;
            Ok(())
        })();
        if let Err(error) = result {
            remember_helper_error(active, error);
        }
    });
}

extern "C" fn runtime_unwind_protect(value: NativeWord) {
    with_active(|active| {
        let result = (|| {
            let value = decode_word(active, value)?;
            let function = crate::lisp::primitives::call(
                unsafe { &mut *active.interpreter.get() },
                "functionp",
                std::slice::from_ref(&value),
                unsafe { &mut *active.environment.get() },
            )?
            .is_truthy();
            unsafe { &mut *active.runtime }.record_unwind(
                unsafe { &mut *active.interpreter.get() },
                UnwindAction::Cleanup { function, value },
            );
            Ok(())
        })();
        if let Err(error) = result {
            remember_helper_error(active, error);
        }
    });
}

extern "C" fn runtime_specbind(symbol: NativeWord, value: NativeWord) {
    with_active(|active| {
        let interpreter = unsafe { &mut *active.interpreter.get() };
        // The binding's record goes on the specpdl, where the call's
        // entries begin at the depth noted at its first.
        unsafe { &*active.runtime }.note_specpdl_push(interpreter);
        // eval.c:specbind's plain SPECPDL_LET of a symbol cell: the old
        // value saved in the record and the new one stored, nothing
        // notified or run (`Interpreter::specbind_plain').
        // SAFETY: generated code passes live Lisp_Object words.
        if let Some(name) = unsafe { Value::from_word(symbol) }.symbol_cell()
            && interpreter.specbind_plain(&name, unsafe { Value::from_word(value) })
        {
            return;
        }
        let result = (|| {
            let symbol = decode_word(active, symbol)?;
            let value = decode_word(active, value)?;
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            match symbol.symbol_cell() {
                Some(name) => {
                    interpreter.specbind_symbol(&name, value, environment)?;
                }
                None => {
                    let name = symbol
                        .as_symbol_object()
                        .map_err(|_| wrong_type_argument("symbolp", symbol))?;
                    interpreter.bind_special_symbol(&name, value, environment)?;
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            remember_helper_error(active, error);
        }
    });
}

/// alloc.c:garbage_collect for generated code, through the trampoline
/// that spills its registers: an error of the collection's Lisp leaves as
/// a helper's does.
#[unsafe(no_mangle)]
extern "C" fn emaxx_native_gc_collect(stack_top: *const NativeWord) {
    if let Err(error) = collect_active(stack_top) {
        with_active(|active| remember_helper_error(active, error));
    }
}

/// The collection of the active call's heap below STACK_TOP, the registers
/// spilled above it, for generated code (`emaxx_native_gc_collect') and
/// for the evaluator (`collect_naming').  An error of its Lisp (the
/// compaction's undo-outer-limit-function, a finalizer, post-gc-hook) is
/// answered, not taken: the caller makes the exit.
fn collect_active(stack_top: *const NativeWord) -> Result<(), LispError> {
    // Do not hold an ActiveCall or NativeRuntime reference across callbacks:
    // finalizers/hooks can reenter native Lisp in this same activation.
    // The record names the frame that asked for the collection: generated
    // code's call, or the evaluator's (`collect_naming').
    let (interpreter, environment, runtime) = with_active(|active| {
        (
            active.interpreter.get(),
            active.environment.get(),
            active.runtime,
        )
    });
    let due = {
        // SAFETY: the synchronous native activation owns these pointers. This
        // scope ends before compact_buffers can invoke Lisp.
        let interpreter = unsafe { &mut *interpreter };
        if interpreter.garbage_collection_is_inhibited() {
            return Ok(());
        }
        let runtime = unsafe { &mut *runtime };
        if !runtime.heap.collection_might_be_due() {
            return Ok(());
        }
        let threshold = interpreter
            .symbol_value_cell("gc-cons-threshold")
            .ok()
            .and_then(|value| value.integer_value())
            .unwrap_or(NATIVE_GC_DEFAULT_THRESHOLD);
        let percentage = match interpreter
            .symbol_value_cell("gc-cons-percentage")
            .map(|v| v.kind())
        {
            Ok(Kind::Float(value)) => Some(value.get()),
            _ => None,
        };
        runtime.heap.collection_due(threshold, percentage)
    };
    if !due {
        return Ok(());
    }
    // alloc.c:garbage_collect records its `Automatic GC' frame, then
    // makes its compact_buffer pass, before the marking.
    // SAFETY: as above; no reference into the activation is held across it.
    let gc_frame = unsafe { (*interpreter).push_automatic_gc_frame() };
    let compacted = unsafe { (*interpreter).compact_buffers(&mut *environment) };
    if let Err(error) = compacted {
        // SAFETY: as above.
        unsafe { (*interpreter).truncate_backtrace_frames(gc_frame) };
        return Err(error);
    }
    let tot_before = crate::lisp::primitives::profiler::collection_tot_before();
    let started = {
        // SAFETY: as above. This scope ends before the shared completion
        // path can invoke Lisp.
        let interpreter = unsafe { &mut *interpreter };
        let runtime = unsafe { &mut *runtime };
        let started = std::time::Instant::now();
        runtime.collect_native_heap_now(stack_top, interpreter, unsafe { &*environment });
        interpreter.truncate_backtrace_frames(gc_frame);
        started
    };
    // SAFETY: these are the same owning activation's pointers, reborrowed
    // after the collecting runtime reference has ended.
    unsafe {
        super::finish_garbage_collection(&mut *interpreter, &mut *environment, started, tot_before)
    }
    .map(drop)
}

/// lisp.h:maybe_quit in a helper of native code that holds the active
/// call's record ACTIVE: quit-flag read through the record's interpreter
/// and the pending signals from the process-wide PENDING_SIGNALS, as
/// GNU's pending_signals is a global (`delq_body''s walk reads them alike,
/// quit-flag through the interpreter it holds), and only when one is set
/// probably_quit, given the record's environment, its error remembered
/// through the record.  The debugger a quit enters runs Lisp, under which
/// a nested call names its own pointers in the record and a thread switch
/// writes the interpreter's shell (S-DERIVED): a caller holds no
/// reference made from the record across this, and reads the record's
/// pointers again after it.
#[inline(always)]
fn native_maybe_quit(active: &ActiveCall) {
    if unsafe { &*active.interpreter.get() }.quit_check_clear() {
        return;
    }
    if let Err(error) = unsafe { &mut *active.interpreter.get() }
        .probably_quit(unsafe { &mut *active.environment.get() })
    {
        remember_helper_error(active, error);
    }
}

/// lisp.h:maybe_quit out of line, `native_maybe_quit' of the active
/// call: the link table's, for native code's own checks, which hold no
/// record, and native_proper_list_length's, which tests the flags
/// through its record first and calls it in probably_quit's place.
extern "C" fn runtime_maybe_quit() {
    with_active(native_maybe_quit);
}

/// GNU's function relocation array: the 15 non-subr C helpers followed by
/// the C registration order of every primitive.  Every address here names
/// Rust code in this process; none resolves into GNU Emacs.
pub(crate) fn runtime_link_table() -> Vec<*mut c_void> {
    let mut table = Vec::with_capacity(15 + super::abi::native_subrs().len());
    table.extend([
        runtime_wrong_type_argument as *mut c_void,
        runtime_pseudovector_typep as *mut c_void,
        runtime_pure_write_error as *mut c_void,
        runtime_push_handler as *mut c_void,
        runtime_record_unwind_protect_excursion as *mut c_void,
        runtime_unbind_n as *mut c_void,
        runtime_save_restriction as *mut c_void,
        runtime_get_symbol_with_position as *mut c_void,
        runtime_sanitizer_assert as *mut c_void,
        runtime_record_unwind_current_buffer as *mut c_void,
        runtime_set_internal as *mut c_void,
        runtime_unwind_protect as *mut c_void,
        runtime_specbind as *mut c_void,
        emaxx_native_gc_trampoline as *mut c_void,
        runtime_maybe_quit as *mut c_void,
    ]);
    table.extend((0..super::abi::native_subrs().len()).map(native_subr_address));
    table
}

const TAG_MASK: usize = 7;
const TAG_SYMBOL: usize = 0;
const TAG_FIXNUM_LOW: usize = 2;
const TAG_CONS: usize = 3;
const TAG_STRING: usize = 4;
const TAG_VECTORLIKE: usize = 5;
const TAG_FLOAT: usize = 7;
const FIXNUM_BITS: u32 = 2;
const MOST_POSITIVE_FIXNUM: i64 = (1_i64 << 61) - 1;
const MOST_NEGATIVE_FIXNUM: i64 = -(1_i64 << 61);
const NATIVE_TYPE_SYMBOL: usize = 0;
const NATIVE_TYPE_INTEGER: usize = 1;
const NATIVE_TYPE_STRING: usize = 2;
const NATIVE_TYPE_CONS: usize = 3;
const NATIVE_TYPE_FLOAT: usize = 4;

type NativeCons = ConsCell;

const NATIVE_GC_DEFAULT_THRESHOLD: i64 = 800_000;
const NATIVE_GC_MINIMUM_THRESHOLD: i64 = 80_000;
const NATIVE_GC_HIGH_THRESHOLD: i64 = i64::MAX / 2;
struct NativeGcState {
    /// alloc.c's `consing_until_gc'.  Lisp allocation subtracts bytes; GNU
    /// only enters `maybe_garbage_collect' after this becomes negative.
    consing_until_gc: i64,
    /// alloc.c's `gc_threshold', retained separately because rebinding either
    /// public threshold variable adjusts the remaining allowance by the
    /// difference between the old and new effective thresholds.
    gc_threshold: i64,
    /// The allocator census captured by the most recent collection: the
    /// `gcstat' input to `total_bytes_of_live_objects'. As in GNU, where a
    /// dumped object is in pdumper's mapped region and never in a swept
    /// block, the image's objects are not in it: they are in the
    /// allocator's image blocks, which the sweeps leave out of the census
    /// (see `alloc::ImageRegion').
    live_bytes: usize,
    /// Last point consumed from LISP_ALLOCATED_BYTES.  The source is the
    /// process's, so allocations outside native activation are visible
    /// here; it falls only by bytes given back (`note_lisp_deallocation').
    observed_allocated_bytes: u64,
    /// The allocation total at which `consing_until_gc' turns negative:
    /// lisp.h's maybe_gc is one compare against it, and the counters are
    /// consumed only past it (they were synchronized on every form).
    trigger_allocated_bytes: u64,
    /// Internal evidence for placement tests; not a Lisp-visible counter.
    collections: usize,
}

impl Default for NativeGcState {
    /// A new runtime starts where the process's counter stands (a new
    /// process's `consing_until_gc' counts from its start): the bytes
    /// allocated before it are not its consing.
    fn default() -> Self {
        let mut state = Self {
            consing_until_gc: 0,
            gc_threshold: 0,
            live_bytes: 0,
            observed_allocated_bytes: lisp_allocated_bytes(),
            trigger_allocated_bytes: 0,
            collections: 0,
        };
        state.publish_trigger();
        state
    }
}

impl NativeGcState {
    fn tally_consing(&mut self, bytes: usize) {
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        self.consing_until_gc = self.consing_until_gc.saturating_sub(bytes);
        self.publish_trigger();
    }

    /// The total past which a collection might be due, from the counters
    /// as they stand.
    fn publish_trigger(&mut self) {
        self.trigger_allocated_bytes = if self.consing_until_gc < 0 {
            0
        } else {
            self.observed_allocated_bytes
                .saturating_add(self.consing_until_gc as u64)
        };
        if std::ptr::eq(ACTIVE_GC.get(), self) {
            ACTIVE_GC_TRIGGER.set(self.trigger_allocated_bytes);
        }
    }

    fn synchronize_allocations(&mut self) {
        let current = lisp_allocated_bytes();
        if current < self.observed_allocated_bytes {
            // More was given back than was consed since the last point
            // consumed (tally_consing of a negative count):
            // consing_until_gc rises by the difference.
            let given_back = self.observed_allocated_bytes - current;
            self.observed_allocated_bytes = current;
            self.consing_until_gc = self
                .consing_until_gc
                .saturating_add(i64::try_from(given_back).unwrap_or(i64::MAX));
            self.publish_trigger();
            return;
        }
        let allocated = current - self.observed_allocated_bytes;
        self.observed_allocated_bytes = current;
        self.tally_consing(usize::try_from(allocated).unwrap_or(usize::MAX));
    }

    /// alloc.c's state in a process that starts from a dump:
    /// `consing_until_gc', `gc_threshold' and `gcstat' are plain globals
    /// the image does not carry, zero until the first
    /// `maybe_garbage_collect' retunes the counters from the Lisp
    /// variables, and pdumper's objects are not consing.  The bytes the
    /// loader allocated are the baseline from here on.
    fn baseline_after_image_load(&mut self) {
        self.consing_until_gc = 0;
        self.gc_threshold = 0;
        self.live_bytes = 0;
        self.observed_allocated_bytes = lisp_allocated_bytes();
        self.publish_trigger();
    }

    /// lisp.h:maybe_gc's inline fast guard.  Threshold Lisp variables are
    /// consulted only after this counter becomes negative.
    fn collection_might_be_due(&mut self) -> bool {
        // lisp.h:maybe_gc's `consing_until_gc < 0': one compare on the
        // common path; the counters are consumed only when it may hold.
        if lisp_allocated_bytes() < self.trigger_allocated_bytes {
            return false;
        }
        self.synchronize_allocations();
        self.consing_until_gc < 0
    }

    /// alloc.c:consing_threshold: a cons block's worth while memory is
    /// full, else THRESHOLD (at least a tenth of the default) or, larger,
    /// PERCENTAGE of what is live.
    fn consing_threshold(&self, threshold: i64, percentage: Option<f64>, since_gc: i64) -> i64 {
        if MEMORY_FULL.load(std::sync::atomic::Ordering::Relaxed) {
            return MEMORY_FULL_CONS_THRESHOLD;
        }
        let mut threshold = threshold.max(NATIVE_GC_MINIMUM_THRESHOLD);
        if let Some(percentage) = percentage {
            let total = percentage * (self.live_bytes as f64 + since_gc as f64);
            if (threshold as f64) < total {
                threshold = if total < NATIVE_GC_HIGH_THRESHOLD as f64 {
                    total as i64
                } else {
                    NATIVE_GC_HIGH_THRESHOLD
                };
            }
        }
        threshold.min(NATIVE_GC_HIGH_THRESHOLD)
    }

    /// alloc.c:bump_consing_until_gc.
    fn bump_consing_until_gc(&mut self, threshold: i64, percentage: Option<f64>) -> i64 {
        // GNU deliberately assumes half of the bytes allocated since the
        // previous collection are still live while reconsidering the
        // percentage threshold.
        let since_gc = self.gc_threshold.saturating_sub(self.consing_until_gc) >> 1;
        let new_gc_threshold = self.consing_threshold(threshold, percentage, since_gc);
        self.consing_until_gc = self
            .consing_until_gc
            .saturating_add(new_gc_threshold.saturating_sub(self.gc_threshold));
        self.gc_threshold = new_gc_threshold;
        self.publish_trigger();
        self.consing_until_gc
    }

    /// lisp.h:maybe_gc followed by alloc.c:maybe_garbage_collect.
    fn collection_due(&mut self, threshold: i64, percentage: Option<f64>) -> bool {
        self.collection_might_be_due() && self.bump_consing_until_gc(threshold, percentage) < 0
    }

    /// The post-sweep reset at the end of alloc.c:garbage_collect.
    fn collection_finished(&mut self, live_bytes: usize, threshold: i64, percentage: Option<f64>) {
        self.collections += 1;
        self.observed_allocated_bytes = lisp_allocated_bytes();
        self.live_bytes = live_bytes;
        self.gc_threshold = self.consing_threshold(threshold, percentage, 0);
        self.consing_until_gc = self.gc_threshold;
        self.publish_trigger();
    }
}

/// Native activation and GC tuning state. Lisp objects themselves belong to
/// the shared allocator: no ownership map, mirror, conversion work or read
/// barrier can be required to reach an ordinary Lisp field.
pub(crate) struct NativeHeap {
    gc: NativeGcState,
    native_call_depth: usize,
    native_stack_bottom: *const NativeWord,
}

/// A collection between its first mark and its last sweep.  alloc.c meets
/// an inconsistency in a collection with emacs_abort, and nothing unwinds
/// through garbage_collect; here a Rust panic could unwind out of it and
/// be caught (batch.rs:with_batch_stack), leaving the mark bits the next
/// collection trusts, so that it would free what is reachable.  Dropped
/// by an unwind, this ends the process as emacs_abort does: SIGABRT, which
/// the fatal-signal handler, where it is installed, reports as GNU's
/// ("Fatal error 6", the backtrace).  The collection's normal end forgets
/// it.
struct CollectionUnderway;

impl Drop for CollectionUnderway {
    fn drop(&mut self) {
        std::process::abort();
    }
}

impl NativeHeap {
    fn new() -> Self {
        Self {
            gc: NativeGcState::default(),
            native_call_depth: 0,
            native_stack_bottom: std::ptr::null(),
        }
    }

    fn is_empty(&self) -> bool {
        self.native_call_depth == 0
    }

    #[inline(always)]
    pub(crate) fn begin_call(&mut self) {
        self.native_call_depth += 1;
    }

    fn set_stack_bottom(&mut self, stack_bottom: *const NativeWord) {
        self.native_stack_bottom = stack_bottom;
    }

    fn collection_due(&mut self, threshold: i64, percentage: Option<f64>) -> bool {
        self.gc.synchronize_allocations();
        self.gc.collection_due(threshold, percentage)
    }

    fn bump_consing_until_gc(&mut self, threshold: i64, percentage: Option<f64>) {
        self.gc.synchronize_allocations();
        self.gc.bump_consing_until_gc(threshold, percentage);
    }

    fn lower_consing_until_gc(&mut self, limit: i64) {
        self.gc.synchronize_allocations();
        self.gc.consing_until_gc = self.gc.consing_until_gc.min(limit);
        self.gc.publish_trigger();
    }

    fn collection_might_be_due(&mut self) -> bool {
        self.gc.collection_might_be_due()
    }

    /// `collection_might_be_due's first test alone, which reads only.
    fn collection_cannot_be_due(&self) -> bool {
        lisp_allocated_bytes() < self.gc.trigger_allocated_bytes
    }

    fn baseline_after_image_load(&mut self) {
        self.gc.baseline_after_image_load();
    }

    /// alloc.c:Fgarbage_collect_maybe reads `gc_threshold' and
    /// `consing_until_gc' as the last collection left them; only
    /// maybe_garbage_collect retunes them from the Lisp variables.
    fn collection_maybe_due(&mut self, factor: i64) -> bool {
        if factor < 1 {
            return false;
        }
        self.gc.synchronize_allocations();
        let since_gc = self
            .gc
            .gc_threshold
            .saturating_sub(self.gc.consing_until_gc);
        since_gc > self.gc.gc_threshold / factor
    }

    fn collection_finished(
        &mut self,
        rust_live_bytes: usize,
        threshold: i64,
        percentage: Option<f64>,
    ) {
        // Every cons, generated or evaluator-allocated, is one ConsCell in
        // the Rust census, so the live bytes need no separate arena term.
        self.gc
            .collection_finished(rust_live_bytes, threshold, percentage);
    }

    fn collect(
        &mut self,
        stack_top: *const NativeWord,
        runtime_roots: &[NativeWord],
        interpreter: &mut Interpreter,
        environment: &Env,
    ) {
        crate::lisp::alloc::flush_stack_call_func(|| {
            self.collect_below_stack_top(stack_top, runtime_roots, interpreter, environment)
        })
    }

    fn collect_below_stack_top(
        &mut self,
        stack_top: *const NativeWord,
        runtime_roots: &[NativeWord],
        interpreter: &mut Interpreter,
        environment: &Env,
    ) {
        let mut pending = Vec::with_capacity(runtime_roots.len());
        pending.extend_from_slice(runtime_roots);

        if !self.native_stack_bottom.is_null() {
            let start = (stack_top as usize).min(self.native_stack_bottom as usize);
            let end = (stack_top as usize).max(self.native_stack_bottom as usize);
            let alignment = std::mem::align_of::<NativeWord>();
            let mut current = start.div_ceil(alignment) * alignment;
            pending.reserve(end.saturating_sub(current) / alignment);
            while current.saturating_add(std::mem::size_of::<NativeWord>()) <= end {
                pending.push(unsafe { std::ptr::read(current as *const NativeWord) });
                current += alignment;
            }
        }

        // A cons, float, vector, symbol or string is made unmarked (the
        // sweeps clear the marks they read, and allocation sets none), so
        // one made after the mark phase starts and before its kind's sweep
        // would be freed there.  alloc.c relies on garbage_collect making
        // none between its first mark and gc_sweep's end, and asserts
        // nothing of it in its allocators: input is blocked, gc_in_progress
        // is set, and a signal or a module's call in between aborts
        // (signal_or_quit, emacs-module.c's module_assert_thread).  This
        // collector makes none either, which alloc.c's counters of them
        // show (a checked build's guard).
        let consed = || {
            use crate::lisp::alloc::counters::{
                CONS_CELLS_CONSED, FLOATS_CONSED, STRINGS_CONSED, SYMBOLS_CONSED,
                VECTOR_CELLS_CONSED,
            };
            [
                &CONS_CELLS_CONSED,
                &FLOATS_CONSED,
                &VECTOR_CELLS_CONSED,
                &SYMBOLS_CONSED,
                &STRINGS_CONSED,
            ]
            .map(|counter| counter.load(std::sync::atomic::Ordering::Relaxed))
        };
        let before_marks = consed();
        let mut lisp_roots = crate::lisp::alloc::conservative_values(pending);
        // Exclusive Rust string borrows are checked before the mark phase
        // begins, so that a collection they refuse has marked nothing;
        // shared guards are roots even when held off the scanned stacks.
        lisp_roots.extend(crate::lisp::alloc::borrowed_string_roots());
        // From its first mark to its last sweep the collection has no way
        // out but its end, as alloc.c:garbage_collect has none but its
        // return: an unwind ends the process (`CollectionUnderway').
        let underway = CollectionUnderway;
        let reachability = interpreter.weak_hash_reachability(environment, &lisp_roots);
        // From here to the end of the sweeps, no other mark phase may begin
        // (a checked build's guard; see `begin_mark_phase').
        crate::lisp::types::set_sweep_pending(true);
        // The mark pass queued and traced doomed finalizers before the
        // weak-table fixed point, as alloc.c does. Sweep weak entries before
        // reclaiming any object storage.
        crate::lisp::primitives::sweep_weak_hash_tables(reachability);
        crate::lisp::alloc::verify_marking_before_sweeps();
        // alloc.c:gc_sweep, after the weak entries are gone: sweep_strings
        // first, so that the strings the collection keeps have their sizes
        // back (XUNMARK_STRING) before any other sweep runs, and no later
        // sweep reads a string, which this one may have freed.
        debug_assert_eq!(
            consed()[4],
            before_marks[4],
            "a string made in a collection"
        );
        let free_strings = crate::lisp::alloc::sweep_strings();
        debug_assert_eq!(consed()[0], before_marks[0], "a cons made in a collection");
        crate::lisp::alloc::sweep_conses();
        debug_assert_eq!(consed()[1], before_marks[1], "a float made in a collection");
        crate::lisp::alloc::sweep_floats();
        debug_assert_eq!(
            consed()[2],
            before_marks[2],
            "a vector made in a collection"
        );
        let free_vector_slots = crate::lisp::alloc::sweep_vectors();
        debug_assert_eq!(
            consed()[3],
            before_marks[3],
            "a symbol made in a collection"
        );
        crate::lisp::types::sweep_symbol_cells();
        crate::lisp::alloc::clear_dump_marks();
        crate::lisp::types::set_sweep_pending(false);
        interpreter.note_sweeps_free_counts(free_strings, free_vector_slots);
        // The collection is complete, and counted: alloc.c's `gcs_done++',
        // which follows gc_sweep.  Before any Lisp runs again (alloc.c
        // counts after run_finalizers, and nothing of its reads the count
        // in between): the handlers' memo reads it to learn that no sweep
        // has freed the symbol it names.
        crate::lisp::types::count_collection_done();
        std::mem::forget(underway);
    }

    #[inline(always)]
    fn end_call(&mut self) {
        assert!(
            self.native_call_depth > 0,
            "native heap call stack underflow"
        );
        self.native_call_depth -= 1;
        if self.native_call_depth == 0 {
            self.native_stack_bottom = std::ptr::null();
        }
    }

    #[inline]
    pub(crate) fn encode(&mut self, value: &Value) -> Result<NativeWord, String> {
        Ok(value.word())
    }

    /// Read the symbol object reached directly by `lisp.h:XSYMBOL`: the
    /// cell lispsym's offset WORD is, nil's and t's lispsym's own; None for
    /// any other word and the unbound marker.
    ///
    /// # Safety
    ///
    /// `word` must name an object kept live by the active generated stack
    /// or an explicit root, as for `decode_live`.
    unsafe fn bare_symbol_value_state(&self, word: NativeWord) -> Option<SymbolName> {
        // SAFETY: the caller protects the canonical symbol word.
        unsafe { Value::from_word(word) }.bare_symbol()
    }

    #[inline(always)]
    fn cons(&mut self, car_word: NativeWord, cdr_word: NativeWord) -> NativeWord {
        // The native ABI supplies two live Lisp_Object words. Fcons uses the
        // ordinary allocator and initializes both authoritative fields once.
        Value::cons(unsafe { Value::from_word(car_word) }, unsafe {
            Value::from_word(cdr_word)
        })
        .word()
    }

    #[cfg(test)]
    fn native_cons_is_live(&self, native: *const NativeCons) -> bool {
        matches!(unsafe { crate::lisp::alloc::mem_find_cons(native as usize) },
                 Some(cell) if std::ptr::eq(cell, native))
    }

    pub(crate) fn decode(&mut self, word: NativeWord) -> Result<Value, String> {
        self.decode_word(word, false)
    }

    /// # Safety
    /// WORD is a live Lisp_Object protected by the native activation or an
    /// explicit root. The generated ABI has the same precondition as XUNTAG.
    #[inline]
    unsafe fn decode_live(&mut self, word: NativeWord) -> Result<Value, String> {
        Ok(unsafe { Value::from_word(word) })
    }

    fn decode_result(&mut self, word: NativeWord) -> Result<Value, String> {
        // The native return still belongs to the protected activation.
        unsafe { self.decode_live(word) }
    }

    fn decode_word(&mut self, word: NativeWord, live_word: bool) -> Result<Value, String> {
        if word == 0 {
            return Ok(Value::Nil);
        }
        if word == native_boolean(true) {
            return Ok(Value::T);
        }
        if word == Value::Unbound.word() {
            return Ok(Value::Unbound);
        }
        if word & 3 == TAG_FIXNUM_LOW {
            return Ok(Value::Integer((word as isize >> FIXNUM_BITS) as i64));
        }
        if word & TAG_MASK == TAG_CONS {
            let address = word & !TAG_MASK;
            if !live_word
                && !matches!(
                    unsafe { crate::lisp::alloc::mem_find_cons(address) },
                    Some(cell) if cell as usize == address
                )
            {
                return Err(format!("unknown native cons word 0x{word:x}"));
            }
            return Ok(unsafe { Value::from_word(word) });
        }

        let tag = word & TAG_MASK;
        let address = word.wrapping_sub(tag);
        if tag == TAG_SYMBOL {
            // XBARE_SYMBOL: the cell is lispsym's offset WORD from it.
            let address = word.wrapping_add(crate::lisp::alloc::lispsym_base());
            if !live_word
                && !matches!(
                    unsafe { crate::lisp::alloc::mem_find(address) },
                    Some(crate::lisp::alloc::Found::Symbol(cell)) if cell as usize == address
                )
            {
                return Err(format!("unknown native symbol word 0x{word:x}"));
            }
            // SAFETY: an active generated stack/root protects the word,
            // or the checked boundary just identified its allocated cell.
            return Ok(unsafe { Value::from_word(word) });
        }
        if tag == TAG_FLOAT {
            if !live_word
                && !matches!(
                    unsafe { crate::lisp::alloc::mem_find(address) },
                    Some(crate::lisp::alloc::Found::Float(cell)) if cell as usize == address
                )
            {
                return Err(format!("unknown native float word 0x{word:x}"));
            }
            // SAFETY: an active generated stack/root protects the word,
            // or the checked boundary just identified its allocated cell.
            return Ok(unsafe { Value::from_word(word) });
        }
        if tag == TAG_STRING {
            if !live_word {
                let allocated = match unsafe { crate::lisp::alloc::mem_find(address) } {
                    Some(crate::lisp::alloc::Found::String(cell)) => cell as usize == address,
                    _ => false,
                };
                if !allocated {
                    return Err(format!("unknown native string word 0x{word:x}"));
                }
            }
            // SAFETY: a native root protects the string or the checked
            // boundary just validated its exact allocated address.
            return Ok(unsafe { Value::from_word(word) });
        }
        if tag == TAG_VECTORLIKE {
            if live_word {
                // SAFETY: the native root protects the canonical object.
                // GNU XUNTAG reaches this same address without a reverse map.
                return Ok(unsafe { Value::from_word(word) });
            } else if let Some(subr) = super::abi::builtin_at_address(address) {
                return Ok(Value::BuiltinFunc(subr));
            } else if let Some(crate::lisp::alloc::Found::Vectorlike(header)) =
                unsafe { crate::lisp::alloc::mem_find(address) }
                && header as usize == address
                && !matches!(
                    unsafe { crate::lisp::alloc::vectors::header_tag(header) },
                    crate::lisp::alloc::VectorTag::Free
                )
            {
                // SAFETY: the checked boundary found this allocated object's
                // exact header, of any pseudovector kind (a free vector's is
                // none), including the permanent zero-length vector.
                return Ok(unsafe { Value::from_word(word) });
            }
        }
        Err(format!("unknown native Lisp word 0x{word:x}"))
    }

    #[cfg(test)]
    fn finish_call(&mut self) -> Result<(), String> {
        self.end_call();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lisp::primitives::symbol_with_pos_parts;

    #[test]
    fn positioned_symbol_fields_use_the_public_native_word_without_preparation() {
        let mut interpreter = Interpreter::new();
        let symbol = Value::symbol("unprepared-positioned-field");
        let value = crate::lisp::primitives::call(
            &mut interpreter,
            "position-symbol",
            &[symbol, Value::Integer(43)],
            &mut Env::new(),
        )
        .expect("position-symbol");
        let address = value.word() & !TAG_MASK;
        // lisp.h:Lisp_Symbol_With_Pos, allocated by build_symbol_with_pos.
        let words = address as *const usize;
        let header = unsafe { words.read() };
        assert_eq!((header >> 24) & 0x3f, 6, "GNU PVEC_SYMBOL_WITH_POS");
        assert_eq!(header & 0xfff, 2, "exactly two traced Lisp fields");
        assert_eq!(
            (header >> 12) & 0xfff,
            0,
            "allocator padding is not a Lisp field"
        );
        assert_eq!(unsafe { words.add(1).read() }, symbol.word());
        assert_eq!(unsafe { words.add(2).read() }, Value::Integer(43).word());
        let holder = Value::vector([Value::cons(value, Value::Nil)]);
        let mut heap = NativeHeap::new();
        assert_eq!(
            heap.encode(&holder).expect("unchanged holder word"),
            holder.word()
        );
        assert_eq!(heap.decode(value.word()).expect("shared object"), value);
    }

    #[test]
    fn positioned_symbol_native_helper_returns_the_actual_allocation() {
        let mut first = Interpreter::new();
        let mut second = Interpreter::new();
        let left = crate::lisp::primitives::call(
            &mut first,
            "position-symbol",
            &[Value::symbol("first-positioned-object"), Value::Integer(17)],
            &mut Env::new(),
        )
        .expect("first positioned symbol");
        let right = crate::lisp::primitives::call(
            &mut second,
            "position-symbol",
            &[
                Value::symbol("second-positioned-object"),
                Value::Integer(61),
            ],
            &mut Env::new(),
        )
        .expect("second positioned symbol");
        assert_ne!(left.word(), right.word());
        let mut heap = NativeHeap::new();
        assert_eq!(heap.encode(&left).expect("first heap"), left.word());
        let left_pointer = symbol_with_position_pointer(&left).expect("left");
        let right_pointer = symbol_with_position_pointer(&right).expect("right");
        assert_eq!(left_pointer as usize, left.word() & !TAG_MASK);
        assert_eq!(right_pointer as usize, right.word() & !TAG_MASK);
        assert_ne!(left_pointer, right_pointer);
        let mut other_heap = NativeHeap::new();
        let decoded = other_heap
            .decode(heap.encode(&left).expect("encode"))
            .expect("another activation");
        assert_eq!(
            symbol_with_position_pointer(&decoded).expect("another activation"),
            left_pointer
        );
    }

    #[test]
    fn positioned_symbol_raw_stores_are_visible_to_lisp_and_native_readers() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::T);
        let old_symbol = Value::symbol("positioned-original");
        let new_symbol = Value::symbol("positioned-replacement");
        let object = Value::positioned_symbol(old_symbol, Value::Integer(11));
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[object, old_symbol],
                )
                .expect("initial native field"),
            Value::T
        );
        let fields = symbol_with_position_pointer(&object)
            .expect("actual payload")
            .cast::<usize>();
        // Both stores name valid Lisp words. Cell<Value> owns these exact
        // locations; no Rust borrow of a field spans the native mutation.
        unsafe {
            fields.add(1).write(new_symbol.word());
            fields.add(2).write(Value::Integer(59).word());
        }
        assert_eq!(
            symbol_with_pos_parts(&interpreter, &object),
            Some((new_symbol, 59))
        );
        for (symbol, expected) in [(old_symbol, Value::Nil), (new_symbol, Value::T)] {
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        direct_native_eq as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[object, symbol],
                    )
                    .expect("current native field"),
                expected
            );
        }
    }

    #[test]
    fn positioned_symbol_native_helper_checks_the_object_tag() {
        let mut interpreter = Interpreter::new();
        let named_record =
            interpreter.create_record("symbol-with-pos", vec![Value::T, Value::Integer(7)]);
        for value in [
            Value::Nil,
            Value::T,
            Value::Integer(7),
            Value::vector([Value::T, Value::Integer(7)]),
            named_record,
        ] {
            let error = symbol_with_position_pointer(&value).expect_err("not PVEC_SYMBOL_WITH_POS");
            assert_eq!(
                crate::lisp::eval::error_condition_value(&error),
                Value::list([
                    Value::symbol("wrong-type-argument"),
                    Value::symbol("wrong-type-argument"),
                    value
                ])
            );
        }
    }

    #[test]
    fn positioned_symbol_native_roots_keep_only_reachable_objects_and_names() {
        #[inline(never)]
        fn make_roots(runtime: &mut NativeRuntime) -> (Box<[NativeWord; 1]>, [usize; 4]) {
            let name = |text| {
                Value::Symbol(crate::lisp::types::SymbolName::make_symbol(Value::string(
                    text,
                )))
            };
            let live_symbol = name("positioned-live-root");
            let live = Value::positioned_symbol(live_symbol, Value::Integer(37));
            let dead_symbol = name("positioned-dead-control");
            let dead = Value::positioned_symbol(dead_symbol, Value::Integer(71));
            symbol_with_position_pointer(&live).expect("expose live native fields");
            symbol_with_position_pointer(&dead).expect("expose unreachable native fields");
            let words = [live, live_symbol, dead, dead_symbol].map(Value::word);
            let roots = Box::new([words[0]]);
            runtime.push_ephemeral_root_range(roots.as_ptr(), roots.len());
            (roots, words.map(|word| word ^ HIDE))
        }

        #[inline(never)]
        fn collect_and_check(
            runtime: &mut NativeRuntime,
            interpreter: &mut Interpreter,
            environment: &Env,
            hidden: [usize; 4],
            keep: bool,
        ) {
            let marker = 0;
            runtime.collect_native_heap_now(std::ptr::from_ref(&marker), interpreter, environment);
            for (index, hidden_word) in hidden.into_iter().enumerate() {
                let value = runtime.heap.decode(hidden_word ^ HIDE);
                assert_eq!(
                    value.is_ok(),
                    keep && index < 2,
                    "object {index}, keep = {keep}"
                );
                if keep && index == 0 {
                    let object = value.expect("live wrapper");
                    let (symbol, position) =
                        symbol_with_pos_parts(interpreter, &object).expect("actual fields");
                    assert_eq!(symbol.word(), hidden[1] ^ HIDE);
                    assert_eq!(position, 37);
                }
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let (mut roots, hidden) = make_roots(&mut runtime);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            collect_and_check(&mut runtime, &mut interpreter, &environment, hidden, true);
        }
        roots[0] = Value::Nil.word();
        crate::lisp::alloc::clobber_stack();
        collect_and_check(&mut runtime, &mut interpreter, &environment, hidden, false);
    }

    #[test]
    fn positioned_symbol_graph_copy_preserves_sharing_with_distinct_storage() {
        let mut source = Interpreter::new();
        let symbol = Value::symbol("copied-positioned-symbol");
        let object = Value::positioned_symbol(symbol, Value::Integer(79));
        source.set_symbol_value_cell("positioned-copy-root", Value::vector([object, object]));
        let copied = source.deep_clone_image();
        let root = copied
            .symbol_value_cell("positioned-copy-root")
            .expect("copied root");
        let Kind::Vector(vector) = root.kind() else {
            panic!("root vector")
        };
        let first = vector.get(0).expect("first reference");
        assert_eq!(
            first.word(),
            vector.get(1).expect("shared reference").word()
        );
        assert_ne!(first.word(), object.word());
        let copied_symbol = Value::symbol("copied-positioned-symbol");
        assert_ne!(copied_symbol.word(), symbol.word());
        assert_eq!(
            symbol_with_pos_parts(&copied, &first),
            Some((copied_symbol, 79))
        );
        let original = symbol_with_position_pointer(&object)
            .expect("original storage")
            .cast::<usize>();
        unsafe {
            original.add(2).write(Value::Integer(83).word());
        }
        assert_eq!(symbol_with_pos_parts(&source, &object), Some((symbol, 83)));
        assert_eq!(
            symbol_with_pos_parts(&copied, &first),
            Some((copied_symbol, 79))
        );
    }

    #[test]
    fn cons_payload_is_exactly_two_lisp_words() {
        assert_eq!(std::mem::size_of::<ConsCell>(), 16);
        assert_eq!(std::mem::offset_of!(ConsCell, car), 0);
        assert_eq!(std::mem::offset_of!(ConsCell, cdr), 8);
    }

    #[test]
    fn unprepared_cons_fields_share_native_and_interpreter_stores() {
        let text = Value::string("fresh cons payload");
        let pair = Value::cons(text, Value::Integer(47));
        let words = (pair.word() & !TAG_MASK) as *mut usize;
        // No encode, decode, native activation or graph preparation has run.
        unsafe {
            assert_eq!(*words, text.word());
            assert_eq!(*words.add(1), Value::Integer(47).word());
        }
        pair.set_car(Value::Integer(53)).expect("ordinary store");
        unsafe {
            assert_eq!(*words, Value::Integer(53).word());
            *words = text.word();
            *words.add(1) = pair.word();
        }
        assert_eq!(pair.car().expect("native car store").word(), text.word());
        assert_eq!(pair.cdr().expect("native cycle store").word(), pair.word());
        pair.set_cdr(Value::Nil).expect("ordinary cycle removal");
        assert_eq!(unsafe { *words.add(1) }, Value::Nil.word());
    }

    #[test]
    fn conses_share_one_word_across_live_native_heaps() {
        let value = Value::cons(Value::Integer(71), Value::Nil);
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        let word = first.encode(&value).expect("first heap");
        assert_eq!(second.encode(&value).expect("second live heap"), word);
        assert_eq!(first.decode(word).expect("first reader").word(), word);
        assert_eq!(second.decode(word).expect("second reader").word(), word);
    }

    #[test]
    fn retained_cons_field_addresses_survive_collection_and_then_reclaim() {
        #[inline(never)]
        fn make_field(cdr: bool) -> (crate::lisp::types::ConsSlot, usize) {
            let pair = Value::cons(Value::Integer(37), Value::Integer(59));
            let (car_slot, cdr_slot) = pair.cons_cells().expect("cons");
            (if cdr { cdr_slot } else { car_slot }, pair.word() ^ HIDE)
        }

        #[inline(never)]
        fn use_field(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_top: *const NativeWord,
            cdr: bool,
        ) -> usize {
            let (slot, hidden) = make_field(cdr);
            crate::lisp::alloc::clobber_stack();
            heap.collect(stack_top, &[], interpreter, environment);
            assert_eq!(slot.get(), Value::Integer(if cdr { 59 } else { 37 }));
            slot.set(Value::Integer(71));
            assert_eq!(slot.get(), Value::Integer(71));
            assert!(hidden_cons_is_live(heap, hidden));
            hidden
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        for cdr in [false, true] {
            let hidden = use_field(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                cdr,
            );
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            assert!(
                !hidden_cons_is_live(&heap, hidden),
                "released field must not retain its cons"
            );
        }
    }

    #[test]
    fn conservative_cons_roots_accept_only_gnu_field_and_tag_offsets() {
        // alloc.c:live_cons_holding accepts the object, its Lisp tag and
        // the cdr field. Arbitrary bytes inside a cons are not roots.
        for contents in [0, 17, -91, 4097] {
            let pair = Value::cons(Value::Integer(contents), Value::Integer(contents + 1));
            let base = pair.word() & !TAG_MASK;
            for offset in 0..std::mem::size_of::<crate::lisp::types::ConsCell>() {
                let found = crate::lisp::alloc::conservative_value(base + offset);
                if [0, TAG_CONS, std::mem::size_of::<Value>()].contains(&offset) {
                    assert_eq!(found.map(|value| value.word()), Some(pair.word()));
                } else {
                    assert!(
                        found.is_none(),
                        "non-pointer byte offset {offset} retained a cons"
                    );
                }
            }
            std::hint::black_box(pair);
        }
    }

    #[test]
    fn cons_interior_pointers_root_the_cell_but_are_not_valid_lisp_words() {
        let pair = Value::cons(Value::Integer(17), Value::Integer(31));
        let cdr_address = (pair.word() & !TAG_MASK) + 8;
        let mut heap = NativeHeap::new();
        assert_eq!(
            crate::lisp::alloc::conservative_value(cdr_address)
                .expect("interior C pointer keeps the cons")
                .word(),
            pair.word()
        );
        assert!(heap.decode(cdr_address | TAG_CONS).is_err());
        assert!(!crate::lisp::alloc::cons_allocated_at(cdr_address));
    }

    #[test]
    fn raw_cons_store_changes_a_warmed_macro_verdict() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let definition = Value::cons(Value::symbol("ordinary"), Value::symbol("list"));
        let form = Value::list([
            Value::symbol("mutable-macro-probe"),
            Value::Integer(17),
            Value::symbol("payload"),
        ]);
        interpreter.set_function_binding("mutable-macro-probe", Some(definition));
        for _ in 0..2 {
            assert_eq!(
                interpreter
                    .macroexpand_1_form_with_environment(&form, None, &mut environment)
                    .expect("initial non-macro"),
                form
            );
        }
        // Generated XSETCAR has no Rust primitive call or cache notification.
        unsafe {
            ((definition.word() & !TAG_MASK) as *mut NativeWord)
                .write(Value::symbol("macro").word());
        }
        assert_eq!(
            interpreter
                .macroexpand_1_form_with_environment(&form, None, &mut environment)
                .expect("the current function cell is a macro"),
            Value::list([Value::Integer(17), Value::symbol("payload")])
        );
    }

    #[test]
    fn raw_cons_store_changes_keymap_parent_and_char_table_readers() {
        let mut interpreter = Interpreter::new();
        let child = crate::lisp::primitives::make_runtime_keymap(&mut interpreter, Value::Nil);
        let parent = crate::lisp::primitives::make_runtime_keymap(&mut interpreter, Value::Nil);
        let table = interpreter.make_char_table(Some("keymap".into()), Value::Nil);
        assert!(crate::lisp::primitives::keymap_parent_values(&interpreter, &child).is_empty());
        assert!(crate::lisp::primitives::keymap_char_table_value(&interpreter, &child).is_none());
        let tail = Value::cons(table, parent);
        unsafe {
            ((child.word() & !TAG_MASK) as *mut NativeWord)
                .add(1)
                .write(tail.word());
        }
        // Internal readers see the same native-written words directly.
        assert_eq!(
            crate::lisp::primitives::keymap_parent_values(&interpreter, &child),
            vec![parent]
        );
        assert_eq!(
            crate::lisp::primitives::keymap_char_table_value(&interpreter, &child),
            Some(table)
        );
        child
            .set_car(Value::symbol("no-longer-a-keymap"))
            .expect("ordinary field store");
        assert_eq!(
            child.car().expect("native cons head"),
            Value::symbol("no-longer-a-keymap")
        );
        assert!(!crate::lisp::primitives::is_keymap_value(
            &interpreter,
            &child
        ));
    }

    #[test]
    fn cons_weak_snapshots_reject_reused_slots_with_identical_fields() {
        use crate::lisp::types::tests::ConsMutationSnapshot;
        // A snapshot keeps addresses, not cells, and a weak-key table's
        // entry goes with its cons: what GNU's Lisp observes.  A cell
        // later allocated at the swept one's address with the same words
        // is no key of the table.
        #[inline(never)]
        fn make_objects(
            interpreter: &mut Interpreter,
            table: Value,
        ) -> (Value, usize, ConsMutationSnapshot) {
            // Find two slots in the same block even when the old free list
            // has isolated holes. Root one so the victim's block stays mapped.
            let mut cells = Vec::new();
            let mut blocks = std::collections::HashSet::new();
            let victim = loop {
                let value = Value::cons(Value::Integer(29), Value::Nil);
                if !blocks.insert((value.word() & !TAG_MASK) / (1 << 15)) {
                    break value;
                }
                cells.push(value);
            };
            let Kind::Cons(cell) = victim.kind() else {
                unreachable!("new cons")
            };
            let roots = Value::vector(cells);
            let snapshot = ConsMutationSnapshot::cell(&cell);
            assert!(snapshot.is_current());
            crate::lisp::primitives::call(
                interpreter,
                "puthash",
                &[victim, Value::T, table],
                &mut Env::new(),
            )
            .expect("puthash");
            (roots, victim.word() ^ HIDE, snapshot)
        }
        #[inline(never)]
        fn check_reclamation_and_reuse(
            interpreter: &mut Interpreter,
            table: Value,
            snapshot: &ConsMutationSnapshot,
            hidden: usize,
        ) {
            // Keep every temporary unhidden pointer out of the caller's
            // collection frame, including those an optimizer can otherwise
            // hoist from assertions that follow the collection.
            assert!(
                !snapshot.is_current(),
                "a weak dependency does not root its cons"
            );
            let count = |interpreter: &mut Interpreter| {
                crate::lisp::primitives::call(
                    interpreter,
                    "hash-table-count",
                    &[table],
                    &mut Env::new(),
                )
                .expect("hash-table-count")
            };
            assert_eq!(count(interpreter), Value::Integer(0));
            let free = crate::lisp::alloc::free_conses();
            let mut replacements = crate::lisp::alloc::RootedVec::new();
            for _ in 0..free {
                let replacement = Value::cons(Value::Integer(29), Value::Nil);
                replacements.push(replacement);
                if replacement.word() ^ HIDE == hidden {
                    assert!(
                        crate::lisp::primitives::call(
                            interpreter,
                            "gethash",
                            &[replacement, table],
                            &mut Env::new(),
                        )
                        .expect("gethash")
                        .is_nil(),
                        "a reused address is a different allocation"
                    );
                    assert_eq!(
                        count(interpreter),
                        Value::Integer(0),
                        "identical words cannot revive a weak table's key"
                    );
                    assert_eq!(
                        replacement.car().expect("live reused cell"),
                        Value::Integer(29)
                    );
                    return;
                }
            }
            panic!("the retained block's freed slot must be reused from the free list");
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let table = crate::lisp::primitives::call(
            &mut interpreter,
            "make-hash-table",
            &[
                Value::symbol(":test"),
                Value::symbol("eq"),
                Value::symbol(":weakness"),
                Value::symbol("key"),
            ],
            &mut Env::new(),
        )
        .expect("make-hash-table");
        interpreter.set_global_binding("native-weak-reuse-table", table);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (roots, hidden, snapshot) = make_objects(&mut interpreter, table);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[roots.word()],
            &mut interpreter,
            &environment,
        );
        check_reclamation_and_reuse(&mut interpreter, table, &snapshot, hidden);
    }

    #[test]
    fn native_gc_keeps_cons_arrays_across_blocks_and_reclaims_them() {
        #[inline(never)]
        fn make_array(interpreter: &mut Interpreter, table: Value, count: usize) -> usize {
            let root = Value::vector((0..count).map(|index| {
                let value = Value::cons(Value::Integer(index as i64), Value::Nil);
                crate::lisp::primitives::call(
                    interpreter,
                    "puthash",
                    &[value, Value::T, table],
                    &mut Env::new(),
                )
                .expect("puthash");
                value
            }));
            root.word() ^ HIDE
        }
        #[inline(never)]
        fn collect_live(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            top: *const NativeWord,
            hidden: usize,
            count: usize,
        ) {
            let root = hidden ^ HIDE;
            heap.collect(top, &[root], interpreter, environment);
            let Kind::Vector(vector) = heap.decode(root).expect("rooted array").kind() else {
                panic!("root is a vector")
            };
            assert_eq!(vector.len(), count);
            for (index, value) in vector.slots().enumerate() {
                assert_eq!(
                    value.car().expect("surviving cons"),
                    Value::Integer(index as i64)
                );
                assert_eq!(value.cdr().expect("unchanged cdr"), Value::Nil);
            }
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        // Each cons is a key of a weak-key table: its entry goes when the
        // cons does, as GNU's Lisp observes it.
        let table = crate::lisp::primitives::call(
            &mut interpreter,
            "make-hash-table",
            &[
                Value::symbol(":test"),
                Value::symbol("eq"),
                Value::symbol(":weakness"),
                Value::symbol("key"),
            ],
            &mut Env::new(),
        )
        .expect("make-hash-table");
        interpreter.set_global_binding("native-weak-array-table", table);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        let top = std::ptr::from_ref(&stack_marker);
        heap.set_stack_bottom(top);
        crate::lisp::alloc::clobber_stack();
        heap.collect(top, &[], &mut interpreter, &environment);
        let before = crate::lisp::alloc::cons_storage_for_test();
        let count =
            crate::lisp::alloc::free_conses() + crate::lisp::alloc::CELLS_PER_BLOCK * 4 + 17;
        let hidden = make_array(&mut interpreter, table, count);
        let allocated = crate::lisp::alloc::cons_storage_for_test();
        assert!(allocated[0] >= before[0] + 4);
        assert_eq!(allocated[1], 32768);
        assert_eq!(allocated[2], crate::lisp::alloc::CELLS_PER_BLOCK * 16);
        assert_eq!(allocated[2] + allocated[3], allocated[1]);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            collect_live(
                &mut heap,
                &mut interpreter,
                &environment,
                top,
                hidden,
                count,
            );
        }
        crate::lisp::alloc::clobber_stack();
        heap.collect(top, &[], &mut interpreter, &environment);
        assert!(
            heap.decode(hidden ^ HIDE).is_err(),
            "the dropped root is swept too"
        );
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "hash-table-count",
                &[table],
                &mut Env::new()
            )
            .expect("hash-table-count"),
            Value::Integer(0),
            "every unrooted cons must be reclaimed"
        );
        let after = crate::lisp::alloc::cons_storage_for_test();
        assert!(
            after[0] < allocated[0],
            "empty blocks are returned to the allocator"
        );
        crate::errprintln!(
            "cons blocks before/during/after={}/{}/{}; block bytes={} payload capacity={} metadata and padding={}",
            before[0],
            allocated[0],
            after[0],
            after[1],
            after[2],
            after[3]
        );
    }

    #[test]
    fn native_gc_preserves_roots_on_registered_alternate_stack() {
        extern "C" fn collect_with_native_only_root() -> NativeWord {
            let word = std::hint::black_box(with_active_heap(|heap| {
                heap.cons((73 << FIXNUM_BITS) | TAG_FIXNUM_LOW, 0)
            }));
            with_active(|active| {
                let runtime = unsafe { &mut *active.runtime };
                runtime.heap.collect(
                    std::ptr::from_ref(&word),
                    &[],
                    unsafe { &mut *active.interpreter.get() },
                    unsafe { &*active.environment.get() },
                );
                if runtime
                    .heap
                    .native_cons_is_live(word.wrapping_sub(TAG_CONS) as *const NativeCons)
                {
                    word
                } else {
                    0
                }
            })
        }

        const STACK_BYTES: usize = 4 * 1024 * 1024;
        let stack = corosensei::stack::DefaultStack::new(STACK_BYTES).expect("owned stack");
        let original_base = current_native_stack_bottom();
        crate::lisp::eval::continuations::on_stack(stack, || {
            let marker = 0_usize;
            let marker_address = std::ptr::from_ref(&marker) as usize;
            let base = current_native_stack_bottom() as usize;
            assert!(base > marker_address && base - marker_address < STACK_BYTES);
            assert_ne!(base, original_base as usize);
            let mut interpreter = Interpreter::new();
            let mut runtime = NativeRuntime::default();
            let result = runtime
                .invoke(
                    &mut interpreter,
                    &mut Env::new(),
                    collect_with_native_only_root as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[],
                )
                .expect("native collection on the active physical stack");
            assert_eq!(result, Value::list([Value::Integer(73)]));
        });
        assert_eq!(current_native_stack_bottom(), original_base);
    }

    /// FUNCTION's fixnum result for 41, called as native code by an editor
    /// of this OS thread.
    fn native_call_here(function: *const c_void) -> Option<i64> {
        let mut interpreter = Interpreter::new();
        let mut runtime = NativeRuntime::default();
        let value = runtime
            .invoke(
                &mut interpreter,
                &mut Env::new(),
                function,
                NativeCallingConvention::Fixed,
                &[Value::Integer(41)],
            )
            .ok()?;
        match value.kind() {
            Kind::Integer(number) => Some(number),
            _ => None,
        }
    }

    fn native_add_one_here() -> Option<i64> {
        native_call_here(add_one_fixnum as *const c_void)
    }

    /// Native code that lends the runtime while another OS thread runs
    /// native code: VALUE plus one when that thread's call answered 42.
    extern "C" fn add_one_after_another_threads_native_call(value: NativeWord) -> NativeWord {
        let other =
            crate::lisp::runtime::release_while(|| std::thread::spawn(native_add_one_here).join());
        if matches!(other, Ok(Some(42))) {
            value.wrapping_add(1 << FIXNUM_BITS)
        } else {
            value
        }
    }

    /// This process's resident set, in bytes (/proc/self/statm's second
    /// field, in pages).
    #[cfg(target_os = "linux")]
    fn resident_bytes() -> usize {
        let statm = std::fs::read_to_string("/proc/self/statm").expect("read statm");
        let pages: usize = statm
            .split_whitespace()
            .nth(1)
            .and_then(|field| field.parse().ok())
            .expect("statm's resident field");
        // SAFETY: sysconf reads a constant.
        pages * usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).expect("page size")
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_signalling_native_many_call_leaks_nothing() {
        // make-closure, a MANY subr, given more words than SmallVec keeps
        // inline (the call's own arguments and the decoded closure
        // variables both spill), signals wrong-type-argument through
        // `remember_helper_error', whose jump passes the helper's frame:
        // nothing it owned may be left behind (`jump_nonlocal').
        std::thread::spawn(|| {
            let mut interpreter = Interpreter::new();
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let arguments: Vec<Value> = (1..=12).map(Value::Integer).collect();
            let mut signal = |interpreter: &mut Interpreter, environment: &mut Env| {
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        direct_native_make_closure as *const c_void,
                        NativeCallingConvention::Many,
                        &arguments,
                    )
                    .expect_err("a fixnum is no closure prototype")
                    .condition_type()
                    == "wrong-type-argument"
            };
            let collect = |interpreter: &mut Interpreter, environment: &mut Env| {
                crate::lisp::primitives::call(interpreter, "garbage-collect", &[], environment)
                    .expect("collect");
            };
            for _ in 0..2_000 {
                assert!(signal(&mut interpreter, &mut environment));
            }
            collect(&mut interpreter, &mut environment);
            let before = resident_bytes();
            for round in 0..100_000 {
                assert!(signal(&mut interpreter, &mut environment));
                if round % 5_000 == 4_999 {
                    collect(&mut interpreter, &mut environment);
                }
            }
            collect(&mut interpreter, &mut environment);
            let grown = resident_bytes().saturating_sub(before);
            assert!(
                grown <= 1 << 20,
                "100,000 signalling calls grew the resident set by {grown} bytes"
            );
        })
        .join()
        .expect("the signalling calls' thread");
    }

    /// The resident set's growth over 100,000 calls of SIGNAL, each of
    /// which must answer true, with a collection every 5,000 calls so the
    /// Lisp heap is reused.
    #[cfg(target_os = "linux")]
    fn resident_growth_over_signals(
        mut signal: impl FnMut(&mut Interpreter, &mut Env, &mut NativeRuntime) -> bool,
    ) -> usize {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let collect = |interpreter: &mut Interpreter, environment: &mut Env| {
            crate::lisp::primitives::call(interpreter, "garbage-collect", &[], environment)
                .expect("collect");
        };
        for _ in 0..2_000 {
            assert!(signal(&mut interpreter, &mut environment, &mut runtime));
        }
        collect(&mut interpreter, &mut environment);
        let before = resident_bytes();
        for round in 0..100_000 {
            assert!(signal(&mut interpreter, &mut environment, &mut runtime));
            if round % 5_000 == 4_999 {
                collect(&mut interpreter, &mut environment);
            }
        }
        collect(&mut interpreter, &mut environment);
        resident_bytes().saturating_sub(before)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_signal_through_native_apply_leaks_nothing() {
        // Fapply's SAFE_ALLOCA_LISP: twelve words, more than its stack
        // keeps, given to a function that signals (car called with twelve
        // arguments); the jump passes apply's frame, and the specpdl's
        // unwinding frees the words.
        let grown = std::thread::spawn(|| {
            let arguments = Value::list((1..=12).map(Value::Integer));
            resident_growth_over_signals(|interpreter, environment, runtime| {
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        call_apply_two as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::symbol("car"), arguments],
                    )
                    .expect_err("car takes one argument")
                    .condition_type()
                    == "wrong-number-of-arguments"
            })
        })
        .join()
        .expect("the signalling calls' thread");
        assert!(
            grown <= 1 << 20,
            "100,000 signals through apply grew the resident set by {grown} bytes"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_signal_through_native_mapcar_leaks_nothing() {
        // Fmapcar's SAFE_ALLOCA_LISP: forty results, more than its stack
        // keeps, for a function that signals on the first (car of a
        // fixnum); the jump passes mapcar's frame.
        let grown = std::thread::spawn(|| {
            let sequence = Value::list((1..=40).map(Value::Integer));
            resident_growth_over_signals(|interpreter, environment, runtime| {
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        call_mapcar as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::symbol("car"), sequence],
                    )
                    .expect_err("a fixnum has no car")
                    .condition_type()
                    == "wrong-type-argument"
            })
        })
        .join()
        .expect("the signalling calls' thread");
        assert!(
            grown <= 1 << 20,
            "100,000 signals through mapcar grew the resident set by {grown} bytes"
        );
    }

    extern "C" fn call_sort(sequence: NativeWord, predicate: NativeWord) -> NativeWord {
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "sort")
            .expect("sort belongs to the native ABI");
        invoke_subr(index, &[sequence, predicate])
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_signal_through_a_rust_primitive_called_from_native_code_leaks_nothing() {
        // A primitive written in Rust (Fsort, its forty elements in a Vec)
        // receives its predicate's signal as an Err and returns, its frame
        // dropping what it owns; only the subr dispatch's plain frames are
        // passed by the jump that follows.
        let grown = std::thread::spawn(|| {
            let sequence = Value::list((1..=40).map(Value::Integer));
            resident_growth_over_signals(|interpreter, environment, runtime| {
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        call_sort as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[sequence, Value::symbol("car")],
                    )
                    .expect_err("car takes one argument")
                    .condition_type()
                    == "wrong-number-of-arguments"
            })
        })
        .join()
        .expect("the signalling calls' thread");
        assert!(
            grown <= 1 << 20,
            "100,000 signals through sort grew the resident set by {grown} bytes"
        );
    }

    #[test]
    fn native_activation_requires_no_second_lock() {
        // The runtime alone serializes native code between OS threads, as
        // global_lock does in GNU.  Two threads take turns through scoped
        // entries, and a thread whose native activation lends the runtime
        // lets another run native code meanwhile.
        let (to_second, from_first) = std::sync::mpsc::channel::<()>();
        let (to_first, from_second) = std::sync::mpsc::channel::<()>();
        let first = std::thread::spawn(move || {
            let mut answers = Vec::new();
            for _ in 0..3 {
                answers.push(crate::lisp::runtime::with_runtime(native_add_one_here));
                to_second.send(()).expect("hand the turn over");
                from_second.recv().expect("wait for the turn");
            }
            answers
        });
        let second = std::thread::spawn(move || {
            let mut answers = Vec::new();
            for _ in 0..3 {
                from_first.recv().expect("wait for the turn");
                answers.push(crate::lisp::runtime::with_runtime(native_add_one_here));
                to_first.send(()).expect("hand the turn over");
            }
            answers
        });
        for answers in [first.join(), second.join()] {
            assert_eq!(answers.expect("a turn-taking thread"), vec![Some(42); 3]);
        }
        let lender = std::thread::spawn(|| {
            native_call_here(add_one_after_another_threads_native_call as *const c_void)
        });
        assert_eq!(
            lender.join().expect("the lending thread"),
            Some(42),
            "the other thread's native call ran while this one's was active"
        );
    }

    extern "C" fn add_one_fixnum(value: NativeWord) -> NativeWord {
        value.wrapping_add(1 << FIXNUM_BITS)
    }

    /// t when every argument past the first is nil (the zero word).
    #[allow(clippy::too_many_arguments)]
    extern "C" fn rest_arguments_are_nil(
        _first: NativeWord,
        second: NativeWord,
        third: NativeWord,
        fourth: NativeWord,
        fifth: NativeWord,
        sixth: NativeWord,
        seventh: NativeWord,
        eighth: NativeWord,
    ) -> NativeWord {
        native_boolean(second | third | fourth | fifth | sixth | seventh | eighth == 0)
    }

    extern "C" fn call_maybe_quit() -> NativeWord {
        runtime_maybe_quit();
        0
    }

    extern "C" fn eval_form_triggers_maybe_gc() -> NativeWord {
        with_active(|active| {
            let runtime = unsafe { &mut *active.runtime };
            let interpreter = unsafe { &mut *active.interpreter.get() };
            runtime
                .heap
                .gc
                .collection_finished(0, NATIVE_GC_DEFAULT_THRESHOLD, None);
            for _ in 0..52_000 {
                runtime.heap.cons(TAG_FIXNUM_LOW, 0);
            }
            let form = Value::list([Value::symbol("identity"), Value::Nil]);
            let result = interpreter
                .eval(&form, unsafe { &mut *active.environment.get() })
                .expect("the probe form evaluates");
            runtime.heap.encode(&result).expect("probe result encodes")
        })
    }

    extern "C" fn garbage_collect_maybe_uses_gnu_factor() -> NativeWord {
        with_active(|active| {
            let runtime = unsafe { &mut *active.runtime };
            let interpreter = unsafe { &mut *active.interpreter.get() };
            let environment = unsafe { &mut *active.environment.get() };
            runtime
                .heap
                .gc
                .collection_finished(0, NATIVE_GC_DEFAULT_THRESHOLD, None);
            for _ in 0..52_000 {
                runtime.heap.cons(TAG_FIXNUM_LOW, 0);
            }
            let result = crate::lisp::native_comp::call_c_primitive(
                interpreter,
                environment,
                "garbage-collect-maybe",
                &[Value::Integer(1)],
            )
            .expect("garbage-collect-maybe primitive succeeds");
            runtime.heap.encode(&result).expect("GC result encodes")
        })
    }

    extern "C" fn raise_wrong_type(predicate: NativeWord, value: NativeWord) -> NativeWord {
        runtime_wrong_type_argument(predicate, value);
        0
    }

    extern "C" fn replace_cons_cdr(pair: NativeWord, cdr: NativeWord) -> NativeWord {
        if pair & TAG_MASK != TAG_CONS {
            return 0;
        }
        let native = pair.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_cdr(cdr);
        }
        native_boolean(true)
    }

    extern "C" fn mutate_cons_then_compare_records(
        pair: NativeWord,
        car: NativeWord,
        left: NativeWord,
        right: NativeWord,
    ) -> NativeWord {
        if pair & TAG_MASK != TAG_CONS {
            return 0;
        }
        let native = pair.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(car);
        }
        let equal = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "equal")
            .expect("equal belongs to the native ABI");
        invoke_subr(equal, &[left, right])
    }

    extern "C" fn vectorlike_tag_p(value: NativeWord) -> NativeWord {
        native_boolean(value & TAG_MASK == TAG_VECTORLIKE)
    }

    extern "C" fn call_assq(key: NativeWord, alist: NativeWord) -> NativeWord {
        fixed_entry_2("assq")(key, alist)
    }

    extern "C" fn call_byte_code_function_p(value: NativeWord) -> NativeWord {
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "byte-code-function-p")
            .expect("byte-code-function-p belongs to the native ABI");
        invoke_subr(index, &[value])
    }

    extern "C" fn call_unary_subr_by_index(index: NativeWord, value: NativeWord) -> NativeWord {
        let index = decode_fixnum(index).expect("test subr index") as usize;
        // Exercise the installed link-table target, including direct C-word
        // entries, not just the general Rust primitive router.
        unsafe {
            call_word_target(
                native_subr_address(index).cast_const(),
                NativeCallingConvention::Fixed,
                NativeArgs::of(&[value]),
            )
        }
    }

    #[test]
    fn native_stringp_is_a_tag_test_without_an_active_runtime() {
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "stringp")
            .expect("stringp belongs to the native ABI");
        // Its own entry, which native code calls, is the tag test itself:
        // one function, whichever codegen unit's copy each address is
        // (`FunctionSymbols::one_function').
        let symbols = crate::test_support::FunctionSymbols::of_this_binary();
        assert!(symbols.one_function(
            native_subr_address(index) as usize,
            direct_native_stringp as *const c_void as usize
        ));
        // GNU STRINGP only inspects the tag: these words need no pointed-to
        // storage, interpreter, GC registration, or payload decoding.
        for tag in 0..=TAG_MASK {
            let word = 0x1000 | tag;
            let expected = native_boolean(tag == TAG_STRING);
            assert_eq!(invoke_context_free_subr(index, &[word]), Some(expected));
            assert_eq!(direct_native_stringp(word), expected);
            assert_eq!(
                unsafe {
                    call_word_target(
                        native_subr_address(index).cast_const(),
                        NativeCallingConvention::Fixed,
                        NativeArgs::of(&[word]),
                    )
                },
                expected,
            );
        }
    }

    /// The predicates of a wrong-type-argument that a subr of GNU's makes
    /// anew at each signal, so that two signals of it hold two lists:
    /// data.c:Fbare_symbol's list2 (Qsymbolp, Qsymbol_with_pos_p).  Every
    /// other condition the compared entries signal holds a predicate
    /// symbol and the argument complained of.
    const FRESH_PREDICATE_LISTS: &[&[&str]] = &[&["symbolp", "symbol-with-pos-p"]];

    /// Whether two conditions are one signal: lists of the same objects,
    /// the datum a subr complains of among them.  The one exception is
    /// the predicate of a wrong-type-argument, its second element, where
    /// both are the same list of `FRESH_PREDICATE_LISTS'.
    fn same_condition(left: Value, right: Value) -> bool {
        let listed = |predicate: Value, names: &[&str]| {
            predicate.to_vec().is_ok_and(|symbols| {
                symbols.len() == names.len()
                    && symbols
                        .iter()
                        .zip(names)
                        .all(|(symbol, name)| symbol.eq_value(Value::symbol(name)))
            })
        };
        let fresh_predicates = |left: Value, right: Value| {
            FRESH_PREDICATE_LISTS
                .iter()
                .any(|names| listed(left, names) && listed(right, names))
        };
        match (left.to_vec(), right.to_vec()) {
            (Ok(left), Ok(right)) => {
                let wrong_type = left
                    .first()
                    .is_some_and(|symbol| symbol.eq_value(Value::symbol("wrong-type-argument")));
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(&right)
                        .enumerate()
                        .all(|(place, (left, right))| {
                            left.eq_value(*right)
                                || (place == 1 && wrong_type && fresh_predicates(*left, *right))
                        })
            }
            _ => left.eq_value(right),
        }
    }

    #[test]
    fn same_condition_takes_a_new_predicate_list_only_where_gnu_makes_one() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let symbol = Value::symbol;
        let datum = Value::Integer(5);
        let condition =
            |error: &str, predicate: Value| Value::list([symbol(error), predicate, datum]);
        let bare_symbol = || Value::list([symbol("symbolp"), symbol("symbol-with-pos-p")]);
        // Fbare_symbol's condition, its list made at each signal.
        assert!(same_condition(
            condition("wrong-type-argument", bare_symbol()),
            condition("wrong-type-argument", bare_symbol()),
        ));
        // One list is one object.
        let shared = Value::list([symbol("a"), symbol("b")]);
        assert!(same_condition(
            condition("wrong-type-argument", shared),
            condition("wrong-type-argument", shared),
        ));
        // Lists GNU makes at no signal, the list of another condition, and
        // the list in another place are each two objects.
        let other = || Value::list([symbol("a"), symbol("b")]);
        let reversed = || Value::list([symbol("symbol-with-pos-p"), symbol("symbolp")]);
        let longer = || {
            Value::list([
                symbol("symbolp"),
                symbol("symbol-with-pos-p"),
                symbol("symbolp"),
            ])
        };
        for (left, right) in [
            (
                condition("wrong-type-argument", other()),
                condition("wrong-type-argument", other()),
            ),
            (
                condition("wrong-type-argument", reversed()),
                condition("wrong-type-argument", reversed()),
            ),
            (
                condition("wrong-type-argument", longer()),
                condition("wrong-type-argument", longer()),
            ),
            (
                condition("wrong-type-argument", bare_symbol()),
                condition("wrong-type-argument", symbol("symbolp")),
            ),
            (
                condition("error", bare_symbol()),
                condition("error", bare_symbol()),
            ),
            (
                Value::list([
                    symbol("wrong-type-argument"),
                    symbol("symbolp"),
                    bare_symbol(),
                ]),
                Value::list([
                    symbol("wrong-type-argument"),
                    symbol("symbolp"),
                    bare_symbol(),
                ]),
            ),
            (
                condition("wrong-type-argument", bare_symbol()),
                Value::list([
                    symbol("wrong-type-argument"),
                    bare_symbol(),
                    Value::Integer(6),
                ]),
            ),
        ] {
            assert!(!same_condition(left, right), "{left:?} and {right:?}");
        }
    }

    /// NAME's primitive and its link-table entry, each given ARGUMENTS:
    /// the same word from both, or the same condition signalled by both.
    /// Their answer, a signal as its condition.
    fn assert_entry_agrees(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
        name: &str,
        arguments: &[Value],
    ) -> Result<Value, Value> {
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == name)
            .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
        let ordinary = crate::lisp::primitives::call(interpreter, name, arguments, environment);
        // The installed link-table target, given the words themselves as
        // native code's freloc call gives them.
        let native = runtime.invoke(
            interpreter,
            environment,
            native_subr_address(index).cast_const(),
            NativeCallingConvention::Fixed,
            arguments,
        );
        match (ordinary, native) {
            (Ok(ordinary), Ok(native)) => {
                assert_eq!(
                    native.word(),
                    ordinary.word(),
                    "{name} of {arguments:?}: its entry answers {native:?}, the primitive {ordinary:?}",
                );
                Ok(ordinary)
            }
            (Err(ordinary), Err(native)) => {
                let ordinary = crate::lisp::eval::error_condition_value(&ordinary);
                let native = crate::lisp::eval::error_condition_value(&native);
                assert!(
                    same_condition(ordinary, native),
                    "{name} of {arguments:?}: its entry signals {native:?}, the primitive {ordinary:?}",
                );
                Err(ordinary)
            }
            (ordinary, native) => panic!(
                "{name} of {arguments:?}: the primitive answers {ordinary:?}, its entry {native:?}"
            ),
        }
    }

    /// The place of VALUE's kind in `Kind', by a match the compiler keeps
    /// complete: a kind added there needs a sample below.
    fn kind_ordinal(value: Value) -> usize {
        match value.kind() {
            Kind::Nil => 0,
            Kind::T => 1,
            Kind::Integer(_) => 2,
            Kind::BigInteger(_) => 3,
            Kind::Float(_) => 4,
            Kind::StringObject(_) => 5,
            Kind::Symbol(_) => 6,
            Kind::SymbolWithPos(_) => 7,
            Kind::Cons(_) => 8,
            Kind::Vector(_) => 9,
            Kind::BuiltinFunc(_) => 10,
            Kind::NativeFunction(_) => 11,
            Kind::NativeCompUnit(_) => 12,
            Kind::Closure(_) => 13,
            Kind::Buffer(_) => 14,
            Kind::Marker(_) => 15,
            Kind::Overlay(_) => 16,
            Kind::CharTable(_) => 17,
            Kind::SubCharTable(_) => 18,
            Kind::HashTable(_) => 19,
            Kind::Frame(_) => 20,
            Kind::Terminal(_) => 21,
            Kind::Window(_) => 22,
            Kind::LispRecord(_) => 23,
            Kind::BoolVector(_) => 24,
            Kind::Finalizer(_) => 25,
            Kind::Obarray(_) => 26,
            Kind::WindowConfiguration(_) => 27,
            Kind::Thread(_) => 28,
            Kind::Mutex(_) => 29,
            Kind::CondVar(_) => 30,
            Kind::Process(_) => 31,
            Kind::ModuleFunction(_) => 32,
            Kind::UserPtr(_) => 33,
            Kind::TsParser(_) => 34,
            Kind::TsNode(_) => 35,
            Kind::TsCompiledQuery(_) => 36,
            Kind::Sqlite(_) => 37,
            Kind::Font(_) => 38,
            Kind::Unbound => UNBOUND_ORDINAL,
        }
    }

    /// The unbound marker's place, after every kind of object: it is the
    /// one kind with no sample, being no object a subr is given.
    const UNBOUND_ORDINAL: usize = 39;

    /// The samples as `sample_objects' gathers them.
    struct Samples<'a> {
        interpreter: &'a mut Interpreter,
        environment: &'a mut Env,
        objects: crate::lisp::alloc::RootedVec<(&'static str, Value)>,
    }

    impl Samples<'_> {
        /// VALUE as the sample NAME.
        fn add(&mut self, name: &'static str, value: Value) -> Value {
            self.objects.push((name, value));
            value
        }

        /// What the primitive CONSTRUCTOR answers of ARGUMENTS.
        fn primitive(&mut self, constructor: &str, arguments: &[Value]) -> Value {
            crate::lisp::primitives::call(
                self.interpreter,
                constructor,
                arguments,
                self.environment,
            )
            .unwrap_or_else(|error| panic!("{constructor} for a sample: {error:?}"))
        }

        /// That answer as the sample NAME.
        fn make(&mut self, name: &'static str, constructor: &str, arguments: &[Value]) -> Value {
            let value = self.primitive(constructor, arguments);
            self.add(name, value)
        }
    }

    /// One live value of every kind of object, and within a kind the cases
    /// a type predicate tells apart, each with a name for a failed
    /// assertion.  The collector scans the vector.
    fn sample_objects(
        interpreter: &mut Interpreter,
        environment: &mut Env,
    ) -> crate::lisp::alloc::RootedVec<(&'static str, Value)> {
        use crate::lisp::alloc::vectors::native_functions::NativeFunctionSpec;
        use crate::lisp::types::{CharTableRef, NativeFunctionRef, NativeUnitRef};
        extern "C" fn sample_subr(value: NativeWord) -> NativeWord {
            value
        }
        let string = |text: &str, multibyte| {
            crate::lisp::primitives::make_shared_string_value_with_multibyte(
                text.to_owned(),
                None,
                multibyte,
            )
        };
        let fixnum = Value::Integer;
        let mut s = Samples {
            interpreter,
            environment,
            objects: crate::lisp::alloc::RootedVec::new(),
        };

        s.add("nil", Value::Nil);
        s.add("t", Value::T);
        s.add("0", fixnum(0));
        s.add("-1", fixnum(-1));
        s.add("most-positive-fixnum", fixnum(MOST_POSITIVE_FIXNUM));
        s.add("most-negative-fixnum", fixnum(-MOST_POSITIVE_FIXNUM - 1));
        s.add("the last character", fixnum(0x3F_FFFF));
        s.add("the fixnum after the last character", fixnum(0x40_0000));
        s.add("a positive bignum", Value::Integer(i64::MAX));
        s.add("a negative bignum", Value::Integer(i64::MIN));
        s.add("a float", Value::float(1.5));
        s.add("a NaN", Value::float(f64::NAN));
        s.add("a unibyte string", string("unibyte", false));
        s.add("a multibyte string", string("multibyte \u{e9}", true));
        s.add("an empty string", string("", false));

        let function = s.primitive("symbol-function", &[Value::symbol("car")]);
        let symbol = s.add("an interned symbol", Value::symbol("word-level-sample"));
        let defined = s.add(
            "an interned symbol with a function",
            Value::symbol("word-level-sample-function"),
        );
        s.primitive("fset", &[defined, function]);
        let keyword = s.add("a keyword", Value::symbol(":word-level-sample"));
        let name = string(":k", false);
        s.make(
            "an uninterned symbol named as a keyword",
            "make-symbol",
            &[name],
        );
        let obarray = s.make("an obarray", "obarray-make", &[]);
        let name = string("word-level-private", false);
        s.make("a symbol of a private obarray", "intern", &[name, obarray]);
        s.make(
            "a symbol with position",
            "position-symbol",
            &[defined, fixnum(7)],
        );
        s.make(
            "a keyword with position",
            "position-symbol",
            &[keyword, fixnum(9)],
        );
        s.make(
            "nil with position",
            "position-symbol",
            &[Value::Nil, fixnum(5)],
        );
        let empty = string("", false);
        s.make(
            "an uninterned symbol whose name is empty",
            "make-symbol",
            &[empty],
        );
        let empty = string("", false);
        s.make(
            "the interned symbol whose name is empty",
            "intern",
            &[empty],
        );

        s.add("a list", Value::list([symbol, fixnum(2)]));
        s.add("a dotted pair", Value::cons(symbol, fixnum(2)));
        s.add("an empty vector", Value::vector([]));
        s.add("a vector", Value::vector([symbol, fixnum(2)]));
        s.make("a record", "record", &[symbol, Value::T]);
        s.make(
            "a bool-vector",
            "make-bool-vector",
            &[fixnum(2), Value::Nil],
        );
        s.make("a char-table", "make-char-table", &[Value::Nil, Value::Nil]);
        let table = CharTableRef::new(symbol, Value::Nil, 0);
        table.set(65, fixnum(19));
        s.add("a char-table with a sub-table", Value::CharTable(table));
        s.add("a sub-char-table", table.slot(3));
        s.make("the standard syntax table", "standard-syntax-table", &[]);
        s.make("a category table", "make-category-table", &[]);
        s.make("the standard case table", "standard-case-table", &[]);
        s.make("a hash table", "make-hash-table", &[]);

        let name = string("word-level-live", false);
        s.make("a live buffer", "get-buffer-create", &[name]);
        let name = string("word-level-killed", false);
        let killed = s.make("a killed buffer", "get-buffer-create", &[name]);
        s.primitive("kill-buffer", &[killed]);
        s.make("a marker in a buffer", "point-marker", &[]);
        s.make("a marker in no buffer", "make-marker", &[]);
        s.make("an overlay", "make-overlay", &[fixnum(1), fixnum(1)]);
        let window = s.make("a live window", "selected-window", &[]);
        s.make(
            "a window configuration",
            "current-window-configuration",
            &[],
        );
        // window.c's split-window-internal after `split-window's staging:
        // the old window's new size is what the split leaves it.
        let height = s
            .primitive("window-pixel-height", &[window])
            .as_integer()
            .expect("the selected window's height");
        s.primitive(
            "set-window-new-pixel",
            &[window, fixnum(height - height / 2)],
        );
        let deleted = s.make(
            "a deleted window",
            "split-window-internal",
            &[window, fixnum(height / 2), Value::Nil, Value::float(0.5)],
        );
        // And delete-window-internal after `delete-window's: the sibling
        // and the parent staged at the whole height.
        let parent = s.primitive("window-parent", &[window]);
        s.primitive("set-window-new-pixel", &[parent, fixnum(height)]);
        s.primitive("set-window-new-pixel", &[window, fixnum(height)]);
        s.primitive("delete-window-internal", &[deleted]);
        s.make("a frame", "selected-frame", &[]);
        s.make("a terminal", "frame-terminal", &[]);

        s.add("a builtin subr", function);
        s.make("a special form", "symbol-function", &[Value::symbol("if")]);
        let c_name = |name: &str| std::ffi::CString::new(name).expect("a name without NUL");
        s.add(
            "an allocated subr",
            Value::NativeFunction(NativeFunctionRef::new(NativeFunctionSpec {
                target: sample_subr as *const c_void,
                min_args: 1,
                max_args: 1,
                name: c_name("word-level-sample-subr"),
                c_name: c_name("Fword_level_sample_subr_0"),
                doc: 0,
                fields: [Value::Nil; 5],
            })),
        );
        s.add(
            "a native compilation unit",
            Value::NativeCompUnit(NativeUnitRef::new()),
        );
        let code = string("\u{c0}\u{87}", false);
        let constants = Value::vector([fixnum(11)]);
        s.make(
            "a byte-code function",
            "make-byte-code",
            &[fixnum(0), code, constants, fixnum(1)],
        );
        let (parameters, body) = (Value::list([symbol]), Value::list([symbol]));
        s.make(
            "an interpreted function",
            "make-interpreted-closure",
            &[parameters, body, Value::list([Value::T])],
        );
        s.make("a finalizer", "make-finalizer", &[function]);

        let name = string("word-level-sample", false);
        s.make(
            "a process",
            "make-pipe-process",
            &[
                Value::symbol(":name"),
                name,
                Value::symbol(":noquery"),
                Value::T,
            ],
        );
        s.make("a thread", "current-thread", &[]);
        let mutex = s.make("a mutex", "make-mutex", &[]);
        s.make("a condition variable", "make-condition-variable", &[mutex]);
        let [function, pointer] = crate::lisp::modules::sample_objects();
        s.add("a module function", function);
        s.add("a user pointer", pointer);
        s.make("a font-spec", "font-spec", &[]);
        let database = s.make("a database", "sqlite-open", &[]);
        let query = string("select 1", false);
        s.make(
            "a set",
            "sqlite-select",
            &[database, query, Value::Nil, Value::symbol("set")],
        );
        s.interpreter
            .register_treesit_language_for_test("json", tree_sitter_json::LANGUAGE.into());
        let json = Value::symbol("json");
        let parser = s.make("a tree-sitter parser", "treesit-parser-create", &[json]);
        s.make("a tree-sitter node", "treesit-parser-root-node", &[parser]);
        let source = string("(number) @n", false);
        s.make(
            "a compiled tree-sitter query",
            "treesit-query-compile",
            &[json, source],
        );
        // The initial obarray, a PVEC_OBARRAY whose buckets are its
        // editor's.
        s.make(
            "the initial obarray",
            "symbol-value",
            &[Value::symbol("obarray")],
        );
        s.objects
    }

    fn assert_string_type_predicates(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
        value: &Value,
        expected: [bool; 5],
    ) {
        for (name, expected) in [
            "stringp",
            "arrayp",
            "sequencep",
            "char-or-string-p",
            "documentation-stringp",
        ]
        .into_iter()
        .zip(expected)
        {
            let expected = if expected { Value::T } else { Value::Nil };
            assert_eq!(
                crate::lisp::primitives::call(
                    interpreter,
                    name,
                    std::slice::from_ref(value),
                    environment,
                )
                .expect("ordinary type predicate"),
                expected,
                "ordinary {name}",
            );
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("type predicate belongs to the native ABI");
            assert_eq!(
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        call_unary_subr_by_index as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::Integer(index as i64), *value],
                    )
                    .expect("native type predicate"),
                expected,
                "native {name}",
            );
            let agreed = assert_entry_agrees(
                interpreter,
                runtime,
                environment,
                name,
                std::slice::from_ref(value),
            )
            .expect("a type predicate does not signal");
            assert!(agreed.eq_value(expected), "{name}: one word from both");
        }
    }

    #[test]
    fn native_string_type_predicates_do_not_read_payloads() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let string = crate::lisp::primitives::make_shared_string_value_with_multibyte(
            "x".repeat(1 << 18),
            None,
            true,
        );
        let Kind::StringObject(state) = string.kind() else {
            panic!("mutable string")
        };
        let _payload = state.borrow_mut();
        assert_string_type_predicates(
            &mut interpreter,
            &mut runtime,
            &mut environment,
            &string,
            [true; 5],
        );

        let vector = Value::vector(std::iter::repeat_n(Value::T, 4096));
        let Kind::Vector(state) = vector.kind() else {
            panic!("ordinary vector")
        };
        state.set(0, vector);
        assert!(crate::lisp::primitives::string_like(&vector).is_none());
        assert_string_type_predicates(
            &mut interpreter,
            &mut runtime,
            &mut environment,
            &vector,
            [false, true, true, false, false],
        );
    }

    #[test]
    fn native_string_type_predicates_reject_vector_spoofing() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        // An ordinary vector does not become a string because its elements
        // resemble the reader syntax for a string with text properties.
        let vector = Value::vector([
            Value::string("x"),
            Value::Integer(0),
            Value::Integer(1),
            Value::Nil,
        ]);
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "string-bytes")
            .expect("string-bytes belongs to the native ABI");
        for native in [false, true] {
            let error = if native {
                runtime.invoke(
                    &mut interpreter,
                    &mut environment,
                    call_unary_subr_by_index as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::Integer(index as i64), vector],
                )
            } else {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "string-bytes",
                    std::slice::from_ref(&vector),
                    &mut environment,
                )
            }
            .expect_err("fns.c:Fstring_bytes requires a string, not a shaped vector");
            let LispErrorKind::WrongTypeArgument(predicate, original) = error.kind() else {
                panic!("CHECK_STRING must preserve its original argument: {error:?}")
            };
            assert_eq!(predicate, "stringp");
            assert!(crate::lisp::primitives::values_eq_in_env(
                &interpreter,
                original,
                &vector,
                &environment,
            ));
        }
        for (value, expected) in [
            (vector, [false, true, true, false, false]),
            (
                Value::cons(vector, Value::Integer(1)),
                [false, false, true, false, false],
            ),
            (
                Value::cons(Value::string("file.elc"), Value::Integer(1)),
                [false, false, true, false, true],
            ),
        ] {
            assert_string_type_predicates(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                &value,
                expected,
            );
        }
    }

    #[test]
    fn native_string_type_predicates_follow_gnu_array_and_character_classes() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        for code in [-1, 0, 0x10_FFFF, 0x11_0000, 0x3F_FFFF, 0x40_0000] {
            assert_string_type_predicates(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                &Value::Integer(code),
                [false, false, false, (0..=0x3F_FFFF).contains(&code), true],
            );
        }
        for (constructor, args) in [
            ("make-char-table", [Value::Nil, Value::Nil]),
            ("make-bool-vector", [Value::Integer(2), Value::Nil]),
        ] {
            let value = crate::lisp::primitives::call(
                &mut interpreter,
                constructor,
                &args,
                &mut environment,
            )
            .expect("real GNU array class");
            assert_string_type_predicates(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                &value,
                [false, true, true, false, false],
            );
        }
    }

    /// A link-table entry the samples are given to: the subr's name, how
    /// many arguments its entry takes, and whether it is a predicate,
    /// answering t or nil.
    struct WordLevelEntry {
        name: &'static str,
        arguments: usize,
        predicate: bool,
    }

    const fn word_entry(name: &'static str, arguments: usize, predicate: bool) -> WordLevelEntry {
        WordLevelEntry {
            name,
            arguments,
            predicate,
        }
    }

    const WORD_LEVEL_ENTRIES: &[WordLevelEntry] = &[
        word_entry("null", 1, true),
        word_entry("consp", 1, true),
        word_entry("atom", 1, true),
        word_entry("listp", 1, true),
        word_entry("nlistp", 1, true),
        word_entry("bare-symbol-p", 1, true),
        word_entry("symbolp", 1, true),
        word_entry("stringp", 1, true),
        word_entry("eq", 2, true),
        word_entry("fboundp", 1, true),
        word_entry("symbol-function", 1, false),
        word_entry("identity", 1, false),
        word_entry("car", 1, false),
        word_entry("car-safe", 1, false),
        word_entry("cdr", 1, false),
        word_entry("cdr-safe", 1, false),
        word_entry("symbol-with-pos-p", 1, true),
        word_entry("vectorp", 1, true),
        word_entry("bufferp", 1, true),
        word_entry("markerp", 1, true),
        word_entry("subrp", 1, true),
        word_entry("closurep", 1, true),
        word_entry("byte-code-function-p", 1, true),
        word_entry("interpreted-function-p", 1, true),
        word_entry("floatp", 1, true),
        word_entry("integerp", 1, true),
        word_entry("numberp", 1, true),
        word_entry("natnump", 1, true),
        word_entry("integer-or-marker-p", 1, true),
        word_entry("number-or-marker-p", 1, true),
        word_entry("char-or-string-p", 1, true),
        word_entry("arrayp", 1, true),
        word_entry("remove-pos-from-symbol", 1, false),
        word_entry("bare-symbol", 1, false),
        word_entry("symbol-with-pos-pos", 1, false),
        word_entry("symbol-name", 1, false),
        word_entry("symbol-plist", 1, false),
        word_entry("keywordp", 1, true),
        word_entry("nth", 2, false),
        word_entry("recordp", 1, true),
    ];

    /// The generator's targets that read the interpreter or walk their
    /// arguments and neither store into them, make a new object each call
    /// nor call Lisp: compared with their primitives over the samples as
    /// the entries above are, but for the reader's forms, a third
    /// argument nil.  Each also has a contract test of its own.
    const READING_ENTRIES: &[WordLevelEntry] = &[
        word_entry("eql", 2, true),
        word_entry("type-of", 1, false),
        word_entry("symbol-value", 1, false),
        word_entry("get", 2, false),
        word_entry("memq", 2, false),
        word_entry("assq", 2, false),
        word_entry("aref", 2, false),
        word_entry("char-table-extra-slot", 2, false),
        word_entry("functionp", 1, true),
        word_entry("gethash", 3, false),
        word_entry("length", 1, false),
        word_entry("plist-member", 3, false),
        word_entry("member", 2, false),
        word_entry("assoc", 3, false),
        word_entry("boundp", 1, true),
        word_entry("default-boundp", 1, true),
        word_entry("default-value", 1, false),
        // No sample is a variable local to the current buffer, so this
        // predicate answers nil of every symbol among them.
        word_entry("local-variable-p", 2, false),
        // nil reads the selected window.
        word_entry("window-buffer", 1, false),
        word_entry("window-frame", 1, false),
        word_entry("window-top-child", 1, false),
    ];

    /// The generator's targets that this harness cannot compare with
    /// their primitives, with the arity of each entry (-2 for MANY's
    /// count and vector).  Each has a contract test of its own.
    const UNCOMPARED_ENTRIES: &[(&str, i32)] = &[
        // MANY, which the harness does not call, and they call Lisp.
        ("apply", -2),
        ("funcall", -2),
        // MANY, and each call makes a new list, so that two answers are
        // never one object.
        ("list", -2),
        // MANY, and it stores into its arguments.
        ("nconc", -2),
        // MANY, and each call makes a new closure.
        ("make-closure", -2),
        // It stores into its argument, which would change the samples.
        ("nreverse", 1),
        // It stores into its list.
        ("delq", 2),
        // It stores into its first argument.
        ("aset", 3),
        // It stores into its table.
        ("puthash", 3),
        // It loads a file, which runs Lisp.
        ("autoload-do-load", 3),
        // MANY: data.c's comparisons and arithmetic, each the driver its
        // DEFUN calls with an operation.
        ("<", -2),
        (">", -2),
        ("<=", -2),
        (">=", -2),
        ("=", -2),
        ("+", -2),
        ("-", -2),
        ("/", -2),
        ("logand", -2),
        ("max", -2),
        ("min", -2),
        // Each call makes a new cons.
        ("cons", 2),
        // They call Lisp.
        ("mapcar", 2),
        ("maphash", 2),
        // It stores into its variable, and can run a watcher's Lisp.
        ("set-default", 2),
    ];

    #[test]
    fn word_level_entries_agree_with_their_primitives() {
        use std::collections::BTreeSet;

        // The names here are the names the generator gives a target of
        // their own, read from its selection as the fast-path inventory
        // reads it, each with the arity of its entry (after the driver's
        // operation where there is one), which the generator asserts of
        // GNU's subr: a name added there is compared here, or named above
        // with the reason it is not, at that arity.
        let generator = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tools/generate_native_subrs.rs"
        ))
        .expect("read the native subr generator");
        let comments =
            regex::Regex::new(r"(?s:/\*.*?\*/)|(?m://.*$)").expect("compile the comment pattern");
        let generator = comments.replace_all(&generator, "");
        let selection = generator
            .split_once("fn direct_native_target")
            .expect("the generator's target selection")
            .1
            .split_once("fn read_min_arg_constants")
            .expect("the end of the generator's target selection")
            .0;
        let names = regex::Regex::new(r#""([^"\\]+)"\s*=>"#)
            .expect("compile the selection pattern")
            .captures_iter(selection)
            .count();
        let selected = regex::Regex::new(
            r#""([^"\\]+)"\s*=>\s*\(\s*"[^"\\]+"\s*,\s*(?:"[^"\\]+"\s*,\s*)?(-?\d+)\s*,?\s*\)"#,
        )
        .expect("compile the selection pattern")
        .captures_iter(selection)
        .map(|capture| {
            let arity = capture[2].parse::<i32>().expect("an arity");
            (capture[1].to_owned(), arity)
        })
        .collect::<BTreeSet<_>>();
        assert_eq!(selected.len(), names, "each selected name has an arity");
        // `purecopy' takes its object, the other context entries nothing.
        let listed = WORD_LEVEL_ENTRIES
            .iter()
            .chain(READING_ENTRIES)
            .map(|entry| (entry.name, entry.arguments as i32))
            .chain(
                CONTEXT_ENTRIES
                    .iter()
                    .map(|name| (*name, i32::from(*name == "purecopy"))),
            )
            .chain(UNCOMPARED_ENTRIES.iter().copied())
            .map(|(name, arity)| (name.to_owned(), arity))
            .collect::<BTreeSet<_>>();
        let listed_names = listed.iter().map(|(name, _)| name).collect::<BTreeSet<_>>();
        assert_eq!(
            (listed.len(), listed_names.len()),
            (
                WORD_LEVEL_ENTRIES.len()
                    + READING_ENTRIES.len()
                    + CONTEXT_ENTRIES.len()
                    + UNCOMPARED_ENTRIES.len(),
                listed.len()
            ),
            "an entry is listed once"
        );
        assert_eq!(selected, listed);

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let samples = sample_objects(&mut interpreter, &mut environment);
        let mut kinds = [false; UNBOUND_ORDINAL];
        for (_, value) in samples.iter() {
            kinds[kind_ordinal(*value)] = true;
        }
        assert_eq!(kinds, [true; UNBOUND_ORDINAL], "a sample of every kind");

        // (t answered, nil answered) of each entry over the samples.
        let compared = || WORD_LEVEL_ENTRIES.iter().chain(READING_ENTRIES);
        let mut answers = vec![(false, false); compared().count()];
        for enabled in [Value::Nil, Value::T] {
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", enabled);
            for (entry, answered) in compared().zip(&mut answers) {
                let mut agree = |names: &[&str], arguments: &[Value]| {
                    let answer = assert_entry_agrees(
                        &mut interpreter,
                        &mut runtime,
                        &mut environment,
                        entry.name,
                        arguments,
                    );
                    let Ok(answer) = answer else {
                        return;
                    };
                    answered.0 |= answer.eq_value(Value::T);
                    answered.1 |= answer.is_nil();
                    if entry.predicate {
                        assert!(
                            answer.eq_value(Value::T) || answer.is_nil(),
                            "{} of {names:?} answers {answer:?}",
                            entry.name
                        );
                    }
                };
                match entry.arguments {
                    1 => {
                        for (name, value) in samples.iter() {
                            agree(&[name], &[*value]);
                        }
                    }
                    2 => {
                        for (left_name, left) in samples.iter() {
                            for (right_name, right) in samples.iter() {
                                agree(&[left_name, right_name], &[*left, *right]);
                            }
                        }
                    }
                    3 => {
                        for (left_name, left) in samples.iter() {
                            for (right_name, right) in samples.iter() {
                                agree(
                                    &[left_name, right_name, "nil"],
                                    &[*left, *right, Value::Nil],
                                );
                            }
                        }
                    }
                    count => panic!("{} takes {count} arguments", entry.name),
                }
            }
        }
        for (entry, answered) in compared().zip(&answers) {
            if entry.predicate {
                assert_eq!(
                    *answered,
                    (true, true),
                    "{} answers t of some sample and nil of some",
                    entry.name
                );
            }
        }

        // The pipe process's descriptors go with the test.
        for (name, value) in samples.iter() {
            if *name == "a process" {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "delete-process",
                    &[*value],
                    &mut environment,
                )
                .expect("delete the sample process");
            }
        }
    }

    /// `symbol-name' and `symbol-plist', which read a symbol's cell (data.c's
    /// Fsymbol_name and Fsymbol_plist), of every sample with
    /// `symbols-with-pos-enabled' nil and then t: their entries answer and
    /// signal as their primitives, as each symbol among the samples has
    /// its plist of before, then after `put', then after `setplist'.
    #[test]
    fn symbol_name_and_symbol_plist_entries_agree_over_the_samples() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let samples = sample_objects(&mut interpreter, &mut environment);
        let key = Value::symbol("word-level-key");
        for step in 0..3 {
            for (name, value) in samples.iter() {
                if !value.is_symbol() {
                    continue;
                }
                let stored = match step {
                    0 => continue,
                    1 => crate::lisp::primitives::call(
                        &mut interpreter,
                        "put",
                        &[*value, key, Value::Integer(1)],
                        &mut environment,
                    ),
                    _ => {
                        let plist = Value::list([key, Value::Integer(2)]);
                        crate::lisp::primitives::call(
                            &mut interpreter,
                            "setplist",
                            &[*value, plist],
                            &mut environment,
                        )
                    }
                };
                stored.unwrap_or_else(|error| panic!("a plist for {name}: {error:?}"));
            }
            for enabled in [Value::Nil, Value::T] {
                interpreter.set_symbol_value_cell("symbols-with-pos-enabled", enabled);
                for subr in ["symbol-name", "symbol-plist"] {
                    for (name, value) in samples.iter() {
                        let answer = assert_entry_agrees(
                            &mut interpreter,
                            &mut runtime,
                            &mut environment,
                            subr,
                            &[*value],
                        );
                        // A bare symbol has a name, and after the first
                        // step a plist.
                        if value.is_symbol() && (step > 0 || subr == "symbol-name") {
                            assert!(
                                answer.is_ok_and(|answer| !answer.is_nil()),
                                "{subr} of {name} at step {step}"
                            );
                        }
                    }
                }
            }
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::Nil);
        }
        // The unbound marker, lispsym's third cell, which no sample is: a
        // symbol to GNU's BARE_SYMBOL_P, not to `kind'.  These entries and
        // `bare-symbol''s leave it to the subr's own call, which signals
        // as the primitive does, and `keywordp' answers nil of it, with
        // either setting.  Lisp can hold it: `backtrace--locals' answers
        // it for a let-bound variable made void, as GNU's does.
        for enabled in [Value::Nil, Value::T] {
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", enabled);
            for subr in ["symbol-name", "symbol-plist", "bare-symbol"] {
                let answer = assert_entry_agrees(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    subr,
                    &[Value::Unbound],
                );
                assert!(answer.is_err(), "{subr} of the unbound marker signals");
            }
            let answer = assert_entry_agrees(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                "keywordp",
                &[Value::Unbound],
            );
            assert!(
                answer.is_ok_and(|answer| answer.is_nil()),
                "keywordp of the unbound marker answers nil"
            );
        }
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::Nil);

        // The pipe process's descriptors go with the test.
        for (name, value) in samples.iter() {
            if *name == "a process" {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "delete-process",
                    &[*value],
                    &mut environment,
                )
                .expect("delete the sample process");
            }
        }
    }

    /// `window-buffer' and `window-frame' (window.c's Fwindow_buffer and
    /// Fwindow_frame) of every sample, and of the windows a session makes:
    /// the first window as it starts (no set-window-buffer yet), its
    /// minibuffer window, a split's old and new leaves and their parent,
    /// a window an image held (pdumper.c's dump_nilled_pseudovec: no
    /// contents and no frame), then the first window and the new leaf
    /// after set-window-buffer, after kill-buffer of the buffer both
    /// show, and the leaf deleted: their entries answer and signal as
    /// their primitives, nil reading the selected window; no window
    /// answers a killed buffer at any of these steps.  Then a deleted
    /// window given a killed buffer, as set-window-configuration's
    /// restore gives one, which `window-buffer' answers, as GNU's
    /// Fwindow_buffer answers its contents.
    #[test]
    fn window_buffer_and_window_frame_entries_agree_over_the_windows() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut samples = sample_objects(&mut interpreter, &mut environment);
        // A split as `split-window' stages window.c's split-window-internal
        // (the old window's new size what the split leaves it), as
        // `sample_objects' makes its deleted window.
        let first = interpreter.selected_window_value();
        let mini = eval_form(&mut interpreter, &mut environment, "(minibuffer-window)");
        let leaf = eval_form(
            &mut interpreter,
            &mut environment,
            "(let* ((w (selected-window)) (h (window-pixel-height w)))
               (set-window-new-pixel w (- h (/ h 2)))
               (split-window-internal w (/ h 2) nil 0.5))",
        );
        let parent = eval_form(&mut interpreter, &mut environment, "(window-parent)");
        let dead = interpreter.install_dead_window().value();
        for (name, window) in [
            ("the first window", first),
            ("the minibuffer window", mini),
            ("a split's new leaf", leaf),
            ("a split's parent", parent),
            ("a window an image held", dead),
        ] {
            samples.push((name, window));
        }
        let buffer = eval_form(
            &mut interpreter,
            &mut environment,
            r#"(get-buffer-create "window-entry-sample")"#,
        );
        let mut agree = |interpreter: &mut Interpreter,
                         environment: &mut Env,
                         step: &str,
                         samples: &[(&'static str, Value)]| {
            for subr in ["window-buffer", "window-frame"] {
                for (name, value) in samples {
                    let answer = assert_entry_agrees(
                        interpreter,
                        &mut runtime,
                        environment,
                        subr,
                        &[*value],
                    );
                    if subr == "window-buffer"
                        && let Ok(Kind::Buffer(shown)) = answer.map(|answer| answer.kind())
                    {
                        assert!(shown.is_live(), "{subr} of {name} {step}: a live buffer");
                    }
                }
            }
        };
        agree(&mut interpreter, &mut environment, "as made", &samples);
        for step in [
            "(set-window-buffer (selected-window) window-entry-buffer)",
            "(set-window-buffer (window-next-sibling) window-entry-buffer)",
            "(kill-buffer window-entry-buffer)",
            // delete-window-internal as `delete-window' stages it: the
            // sibling and the parent at the whole height.
            "(let* ((w (selected-window)) (h (window-pixel-height (window-parent w))))
               (set-window-new-pixel (window-parent w) h)
               (set-window-new-pixel w h)
               (delete-window-internal (window-next-sibling w)))",
        ] {
            interpreter.set_global_binding("window-entry-buffer", buffer);
            eval_form(&mut interpreter, &mut environment, step);
            agree(&mut interpreter, &mut environment, step, &samples);
        }
        // A window holding a killed buffer: Fset_window_configuration's
        // restore gives a deleted window the buffer its combination limit
        // kept ("If we squirreled away the buffer, restore it now"), which
        // can have been killed since, until other_buffer_safely's buffer,
        // which can run Lisp, replaces it.  Fwindow_buffer answers the
        // window's contents, the killed buffer (WINDOW_LEAF_P is BUFFERP
        // alone), and so does the entry.
        let held = crate::lisp::primitives::WindowRef::from_value(&leaf).expect("the leaf");
        interpreter.wset_buffer(held, buffer);
        for subr in ["window-buffer", "window-frame"] {
            let answer = assert_entry_agrees(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                subr,
                &[leaf],
            );
            if subr == "window-buffer" {
                assert!(
                    answer.is_ok_and(|answer| answer.word() == buffer.word()),
                    "{subr} of a window holding a killed buffer answers that buffer"
                );
            }
        }
        interpreter.wset_buffer(held, Value::Nil);

        // The pipe process's descriptors go with the test.
        for (name, value) in samples.iter() {
            if *name == "a process" {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "delete-process",
                    &[*value],
                    &mut environment,
                )
                .expect("delete the sample process");
            }
        }
    }

    /// `window-top-child' (window.c's Fwindow_top_child, 685-695:
    /// decode_valid_window, then `WINDOW_VERTICAL_COMBINATION_P (w) ?
    /// w->contents : Qnil') of every sample and of the windows a session
    /// makes: the first window, a leaf whose contents are a buffer, its
    /// minibuffer window, a vertical combination's parent, whose first
    /// child it answers, a horizontal combination's, of which it answers
    /// nil, and a window an image held (no contents): its entry answers
    /// and signals as its primitive, nil reading the selected window.
    /// The leaves and the horizontal parent answer nil, the vertical
    /// parent its first child, and the deleted windows signal.
    #[test]
    fn window_top_child_entry_agrees_over_the_windows() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut samples = sample_objects(&mut interpreter, &mut environment);
        // A split below the first window, then one beside the new leaf,
        // each as `split-window' stages window.c's split-window-internal
        // (the old window's new size what the split leaves it).
        let first = interpreter.selected_window_value();
        let mini = eval_form(&mut interpreter, &mut environment, "(minibuffer-window)");
        let below = eval_form(
            &mut interpreter,
            &mut environment,
            "(let* ((w (selected-window)) (h (window-pixel-height w)))
               (set-window-new-pixel w (- h (/ h 2)))
               (split-window-internal w (/ h 2) nil 0.5))",
        );
        let vertical = eval_form(&mut interpreter, &mut environment, "(window-parent)");
        interpreter.set_global_binding("window-entry-below", below);
        let beside = eval_form(
            &mut interpreter,
            &mut environment,
            "(let* ((w window-entry-below) (x (window-pixel-width w)))
               (set-window-new-pixel w (- x (/ x 2)))
               (split-window-internal w (/ x 2) 'right 0.5))",
        );
        let horizontal = eval_form(
            &mut interpreter,
            &mut environment,
            "(window-parent window-entry-below)",
        );
        let dead = interpreter.install_dead_window().value();
        for (name, window) in [
            ("the first window", first),
            ("the minibuffer window", mini),
            ("a leaf below", below),
            ("a leaf beside it", beside),
            ("a vertical combination's parent", vertical),
            ("a horizontal combination's parent", horizontal),
            ("a window an image held", dead),
        ] {
            samples.push((name, window));
        }
        let mut answers = Vec::new();
        for (name, value) in samples.iter() {
            let answer = assert_entry_agrees(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                "window-top-child",
                &[*value],
            );
            answers.push((*name, answer));
        }
        let answer = |name: &str| {
            answers
                .iter()
                .find(|(sample, _)| *sample == name)
                .map(|(_, answer)| *answer)
                .unwrap_or_else(|| panic!("{name} is a sample"))
        };
        for name in [
            "the first window",
            "the minibuffer window",
            "a leaf below",
            "a leaf beside it",
            "a horizontal combination's parent",
        ] {
            assert!(
                answer(name).is_ok_and(|answer| answer.is_nil()),
                "window-top-child of {name} answers nil"
            );
        }
        assert!(
            answer("a vertical combination's parent")
                .is_ok_and(|answer| answer.word() == first.word()),
            "window-top-child of a vertical combination's parent answers its first child"
        );
        for name in ["a deleted window", "a window an image held"] {
            assert!(answer(name).is_err(), "window-top-child of {name} signals");
        }

        // The pipe process's descriptors go with the test.
        for (name, value) in samples.iter() {
            if *name == "a process" {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "delete-process",
                    &[*value],
                    &mut environment,
                )
                .expect("delete the sample process");
            }
        }
    }

    /// The value of the Lisp form SOURCE.
    fn eval_form(interpreter: &mut Interpreter, environment: &mut Env, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .unwrap_or_else(|error| panic!("{source} parses: {error:?}"))
            .unwrap_or_else(|| panic!("{source} is a form"));
        interpreter
            .eval(&form, environment)
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }

    /// VALUE as `prin1-to-string' prints it.
    fn printed(interpreter: &mut Interpreter, environment: &mut Env, value: Value) -> String {
        crate::lisp::primitives::call(interpreter, "prin1-to-string", &[value], environment)
            .and_then(|text| text.as_string())
            .unwrap_or_else(|error| panic!("print {value:?}: {error:?}"))
    }

    /// NAME given the arguments the form ARGUMENTS lists, called with
    /// `symbols-with-pos-enabled' ENABLED: its entry and its primitive
    /// answer alike (`assert_entry_agrees'), and their answer is
    /// EXPECTED: a value as it prints, or "signal: " and the condition
    /// signalled as it prints.  The arguments are made and the answer is
    /// printed with the variable nil.
    fn assert_printed_answer(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
        name: &str,
        arguments: &str,
        enabled: bool,
        expected: &str,
    ) {
        let flag = |interpreter: &mut Interpreter, enabled: bool| {
            let value = if enabled { Value::T } else { Value::Nil };
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", value);
        };
        flag(interpreter, false);
        // The collector scans the vector.
        let mut rooted = crate::lisp::alloc::RootedVec::new();
        rooted.push(eval_form(interpreter, environment, arguments));
        let values = rooted[0].to_vec().expect("a list of arguments");
        flag(interpreter, enabled);
        let answer = assert_entry_agrees(interpreter, runtime, environment, name, &values);
        flag(interpreter, false);
        let (prefix, answer) = match answer {
            Ok(value) => ("", value),
            Err(condition) => ("signal: ", condition),
        };
        rooted.push(answer);
        assert_eq!(
            format!("{prefix}{}", printed(interpreter, environment, answer)),
            expected,
            "{name} of {arguments} with symbols-with-pos-enabled {enabled}"
        );
    }

    /// GNU Emacs 30.2's answers of the subrs below: each row is a subr,
    /// the form whose value is the list of its arguments, and what it
    /// answers of them with `symbols-with-pos-enabled' nil and then t:
    /// the value as `prin1-to-string' prints it, or "signal: " and the
    /// condition it signals printed the same way.  The answers are GNU's
    /// own output: its batch run applied each subr to these forms' values
    /// and printed the rows.  Every form uses C primitives alone.
    const GNU_WORD_ENTRY_ANSWERS: &[(&str, &str, &str, &str)] = &[
        ("remove-pos-from-symbol", "(list 'foo)", "foo", "foo"),
        (
            "remove-pos-from-symbol",
            "(list (position-symbol 'foo 7))",
            "foo",
            "foo",
        ),
        ("remove-pos-from-symbol", "(list nil)", "nil", "nil"),
        ("remove-pos-from-symbol", "(list t)", "t", "t"),
        (
            "remove-pos-from-symbol",
            "(list (position-symbol nil 3))",
            "nil",
            "nil",
        ),
        ("remove-pos-from-symbol", "(list :key)", ":key", ":key"),
        (
            "remove-pos-from-symbol",
            "(list (position-symbol :key 9))",
            ":key",
            ":key",
        ),
        ("remove-pos-from-symbol", "(list 5)", "5", "5"),
        ("remove-pos-from-symbol", "(list \"s\")", "\"s\"", "\"s\""),
        (
            "remove-pos-from-symbol",
            "(list '(a . b))",
            "(a . b)",
            "(a . b)",
        ),
        ("remove-pos-from-symbol", "(list [a])", "[a]", "[a]"),
        ("bare-symbol", "(list 'foo)", "foo", "foo"),
        (
            "bare-symbol",
            "(list (position-symbol 'foo 7))",
            "foo",
            "foo",
        ),
        ("bare-symbol", "(list nil)", "nil", "nil"),
        ("bare-symbol", "(list t)", "t", "t"),
        (
            "bare-symbol",
            "(list (position-symbol nil 3))",
            "nil",
            "nil",
        ),
        ("bare-symbol", "(list :key)", ":key", ":key"),
        (
            "bare-symbol",
            "(list (position-symbol :key 9))",
            ":key",
            ":key",
        ),
        (
            "bare-symbol",
            "(list 5)",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) 5)",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) 5)",
        ),
        (
            "bare-symbol",
            "(list \"s\")",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) \"s\")",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) \"s\")",
        ),
        (
            "bare-symbol",
            "(list '(a . b))",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) (a . b))",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) (a . b))",
        ),
        (
            "bare-symbol",
            "(list [a])",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) [a])",
            "signal: (wrong-type-argument (symbolp symbol-with-pos-p) [a])",
        ),
        (
            "symbol-with-pos-pos",
            "(list 'foo)",
            "signal: (wrong-type-argument symbol-with-pos-p foo)",
            "signal: (wrong-type-argument symbol-with-pos-p foo)",
        ),
        (
            "symbol-with-pos-pos",
            "(list (position-symbol 'foo 7))",
            "7",
            "7",
        ),
        (
            "symbol-with-pos-pos",
            "(list nil)",
            "signal: (wrong-type-argument symbol-with-pos-p nil)",
            "signal: (wrong-type-argument symbol-with-pos-p nil)",
        ),
        (
            "symbol-with-pos-pos",
            "(list t)",
            "signal: (wrong-type-argument symbol-with-pos-p t)",
            "signal: (wrong-type-argument symbol-with-pos-p t)",
        ),
        (
            "symbol-with-pos-pos",
            "(list (position-symbol nil 3))",
            "3",
            "3",
        ),
        (
            "symbol-with-pos-pos",
            "(list :key)",
            "signal: (wrong-type-argument symbol-with-pos-p :key)",
            "signal: (wrong-type-argument symbol-with-pos-p :key)",
        ),
        (
            "symbol-with-pos-pos",
            "(list (position-symbol :key 9))",
            "9",
            "9",
        ),
        (
            "symbol-with-pos-pos",
            "(list 5)",
            "signal: (wrong-type-argument symbol-with-pos-p 5)",
            "signal: (wrong-type-argument symbol-with-pos-p 5)",
        ),
        (
            "symbol-with-pos-pos",
            "(list \"s\")",
            "signal: (wrong-type-argument symbol-with-pos-p \"s\")",
            "signal: (wrong-type-argument symbol-with-pos-p \"s\")",
        ),
        (
            "symbol-with-pos-pos",
            "(list '(a . b))",
            "signal: (wrong-type-argument symbol-with-pos-p (a . b))",
            "signal: (wrong-type-argument symbol-with-pos-p (a . b))",
        ),
        (
            "symbol-with-pos-pos",
            "(list [a])",
            "signal: (wrong-type-argument symbol-with-pos-p [a])",
            "signal: (wrong-type-argument symbol-with-pos-p [a])",
        ),
        ("keywordp", "(list :foo)", "t", "t"),
        ("keywordp", "(list 'foo)", "nil", "nil"),
        ("keywordp", "(list nil)", "nil", "nil"),
        ("keywordp", "(list t)", "nil", "nil"),
        ("keywordp", "(list (intern \":\"))", "t", "t"),
        ("keywordp", "(list (intern \"\"))", "nil", "nil"),
        ("keywordp", "(list (intern \":é\"))", "t", "t"),
        ("keywordp", "(list (make-symbol \":k\"))", "nil", "nil"),
        ("keywordp", "(list (make-symbol \"k\"))", "nil", "nil"),
        (
            "keywordp",
            "(list (intern \":x\" (obarray-make)))",
            "nil",
            "nil",
        ),
        (
            "keywordp",
            "(list (intern \"y\" (obarray-make)))",
            "nil",
            "nil",
        ),
        (
            "keywordp",
            "(list (let ((gone (intern \":d4-gone\"))) (unintern gone obarray) gone))",
            "nil",
            "nil",
        ),
        ("keywordp", "(list (position-symbol :foo 3))", "nil", "t"),
        ("keywordp", "(list (position-symbol 'foo 3))", "nil", "nil"),
        (
            "keywordp",
            "(list (position-symbol (make-symbol \":k\") 3))",
            "nil",
            "nil",
        ),
        (
            "keywordp",
            "(list (position-symbol (intern \":x\" (obarray-make)) 3))",
            "nil",
            "nil",
        ),
        ("keywordp", "(list \":s\")", "nil", "nil"),
        ("keywordp", "(list 5)", "nil", "nil"),
        ("keywordp", "(list '(:foo))", "nil", "nil"),
        ("keywordp", "(list [:foo])", "nil", "nil"),
        ("recordp", "(list (record 'foo 1))", "t", "t"),
        ("recordp", "(list (make-record 'foo 0 nil))", "t", "t"),
        ("recordp", "(list [foo 1])", "nil", "nil"),
        ("recordp", "(list nil)", "nil", "nil"),
        ("recordp", "(list 'foo)", "nil", "nil"),
        ("recordp", "(list \"s\")", "nil", "nil"),
        ("recordp", "(list '(foo 1))", "nil", "nil"),
        ("recordp", "(list (make-bool-vector 2 nil))", "nil", "nil"),
        ("recordp", "(list (make-char-table 'foo))", "nil", "nil"),
        ("recordp", "(list (make-hash-table))", "nil", "nil"),
        ("recordp", "(list (symbol-function 'car))", "nil", "nil"),
        (
            "recordp",
            "(list (car (read-from-string \"#s(foo 1)\")))",
            "t",
            "t",
        ),
        (
            "recordp",
            "(list (car (read-from-string \"#s(hash-table data (a 1))\")))",
            "nil",
            "nil",
        ),
    ];

    /// The counts of GNU_NTH_ANSWERS' columns, as forms.
    const GNU_NTH_COUNTS: [&str; 11] = [
        "-1",
        "0",
        "1",
        "2",
        "3",
        "127",
        "128",
        "(1+ most-positive-fixnum)",
        "(1- most-negative-fixnum)",
        "1.0",
        "nil",
    ];

    /// GNU 30.2's answers of `nth', as GNU_WORD_ENTRY_ANSWERS gives them:
    /// each row is a form whose value is the list, then for each count of
    /// GNU_NTH_COUNTS what `nth' answers of that count and the list with
    /// `symbols-with-pos-enabled' nil and then t.
    const GNU_NTH_ANSWERS: &[(&str, [(&str, &str); 11])] = &[
        (
            "nil",
            [
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "'(a b c)",
            [
                ("a", "a"),
                ("a", "a"),
                ("b", "b"),
                ("c", "c"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("nil", "nil"),
                ("a", "a"),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "'(a b . c)",
            [
                ("a", "a"),
                ("a", "a"),
                ("b", "b"),
                (
                    "signal: (wrong-type-argument listp c)",
                    "signal: (wrong-type-argument listp c)",
                ),
                (
                    "signal: (wrong-type-argument listp (a b . c))",
                    "signal: (wrong-type-argument listp (a b . c))",
                ),
                (
                    "signal: (wrong-type-argument listp (a b . c))",
                    "signal: (wrong-type-argument listp (a b . c))",
                ),
                (
                    "signal: (wrong-type-argument listp (a b . c))",
                    "signal: (wrong-type-argument listp (a b . c))",
                ),
                (
                    "signal: (wrong-type-argument listp (a b . c))",
                    "signal: (wrong-type-argument listp (a b . c))",
                ),
                ("a", "a"),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "'x",
            [
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument listp x)",
                    "signal: (wrong-type-argument listp x)",
                ),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "5",
            [
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument listp 5)",
                    "signal: (wrong-type-argument listp 5)",
                ),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "(position-symbol nil 3)",
            [
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                    "signal: (wrong-type-argument listp #<symbol nil at 3>)",
                ),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "(append (make-vector 127 'a) '(b c))",
            [
                ("a", "a"),
                ("a", "a"),
                ("a", "a"),
                ("a", "a"),
                ("a", "a"),
                ("b", "b"),
                ("c", "c"),
                ("nil", "nil"),
                ("a", "a"),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
        (
            "(let ((ring (list 1 2 3))) (nconc ring ring))",
            [
                ("1", "1"),
                ("1", "1"),
                ("2", "2"),
                ("3", "3"),
                ("1", "1"),
                ("2", "2"),
                ("3", "3"),
                ("3", "3"),
                ("1", "1"),
                (
                    "signal: (wrong-type-argument integerp 1.0)",
                    "signal: (wrong-type-argument integerp 1.0)",
                ),
                (
                    "signal: (wrong-type-argument integerp nil)",
                    "signal: (wrong-type-argument integerp nil)",
                ),
            ],
        ),
    ];

    /// The link-table entries that read the interpreter's state and, on
    /// the path they take, neither signal, allocate nor run Lisp: the nine
    /// readers of GNU_CONTEXT_ANSWERS in its order, the three of the
    /// current buffer, window and frame, and `purecopy', whose one
    /// argument is answered while `purify-flag' is nil.
    const CONTEXT_ENTRIES: &[&str] = &[
        "point",
        "point-min",
        "point-max",
        "following-char",
        "preceding-char",
        "bolp",
        "eolp",
        "bobp",
        "eobp",
        "current-buffer",
        "selected-window",
        "selected-frame",
        "purecopy",
    ];

    /// GNU 30.2's answers of the first nine CONTEXT_ENTRIES: each row is a
    /// form that makes a buffer and leaves it current, then for each
    /// position from its point-min to its point-max the list of the nine
    /// answers there, as `prin1-to-string' prints it.  The buffers are an
    /// empty one, a multibyte one with newlines, characters of two and
    /// three bytes and raw bytes, the same text narrowed, and a unibyte
    /// one.  Every form uses C primitives alone.
    const GNU_CONTEXT_ANSWERS: &[(&str, &[&str])] = &[
        (
            "(progn (set-buffer (get-buffer-create \"d4-context-empty\")) (erase-buffer))",
            &["(1 1 1 0 0 t t t t)"],
        ),
        (
            "(progn (set-buffer (get-buffer-create \"d4-context-text\")) (erase-buffer) (insert \"ab\\nc\\351\\n\\n中d\") (insert (unibyte-string 233)) (insert \"\\n\"))",
            &[
                "(1 1 12 97 0 t nil t nil)",
                "(2 1 12 98 97 nil nil nil nil)",
                "(3 1 12 10 98 nil t nil nil)",
                "(4 1 12 99 10 t nil nil nil)",
                "(5 1 12 4194281 99 nil nil nil nil)",
                "(6 1 12 10 4194281 nil t nil nil)",
                "(7 1 12 10 10 t t nil nil)",
                "(8 1 12 20013 10 t nil nil nil)",
                "(9 1 12 100 20013 nil nil nil nil)",
                "(10 1 12 4194281 100 nil nil nil nil)",
                "(11 1 12 10 4194281 nil t nil nil)",
                "(12 1 12 0 10 t t nil t)",
            ],
        ),
        (
            "(progn (set-buffer (get-buffer-create \"d4-context-narrowed\")) (erase-buffer) (insert \"ab\\nc\\351\\n\\n中d\\n\") (narrow-to-region 3 8))",
            &[
                "(3 3 8 10 0 t t t nil)",
                "(4 3 8 99 10 t nil nil nil)",
                "(5 3 8 4194281 99 nil nil nil nil)",
                "(6 3 8 10 4194281 nil t nil nil)",
                "(7 3 8 10 10 t t nil nil)",
                "(8 3 8 0 10 t t nil t)",
            ],
        ),
        (
            "(progn (set-buffer (get-buffer-create \"d4-context-unibyte\")) (erase-buffer) (set-buffer-multibyte nil) (insert (unibyte-string 97 10 233 98 10)))",
            &[
                "(1 1 6 97 0 t nil t nil)",
                "(2 1 6 10 97 nil t nil nil)",
                "(3 1 6 233 10 t nil nil nil)",
                "(4 1 6 98 233 nil nil nil nil)",
                "(5 1 6 10 98 nil t nil nil)",
                "(6 1 6 0 10 t t nil t)",
            ],
        ),
    ];

    /// Each of CONTEXT_ENTRIES that takes no argument, asked of the
    /// interpreter as it is: its entry and its primitive answer alike,
    /// and neither signals.  The answers, in CONTEXT_ENTRIES' order.
    fn context_answers(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
    ) -> Vec<Value> {
        CONTEXT_ENTRIES
            .iter()
            .filter(|name| **name != "purecopy")
            .map(|name| {
                assert_entry_agrees(interpreter, runtime, environment, name, &[])
                    .unwrap_or_else(|condition| panic!("{name} signals {condition:?}"))
            })
            .collect()
    }

    #[test]
    fn context_entries_agree_with_their_primitives() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        // At each position of each buffer, the readers answer as their
        // primitives and as GNU does, and the buffer entry answers the
        // buffer the form made current: each form begins with `set-buffer'.
        let mut buffers = crate::lisp::alloc::RootedVec::new();
        for (form, rows) in GNU_CONTEXT_ANSWERS {
            eval_form(&mut interpreter, &mut environment, form);
            buffers.push(eval_form(
                &mut interpreter,
                &mut environment,
                "(current-buffer)",
            ));
            let start = eval_form(&mut interpreter, &mut environment, "(point-min)")
                .as_integer()
                .expect("point-min");
            let end = eval_form(&mut interpreter, &mut environment, "(point-max)")
                .as_integer()
                .expect("point-max");
            assert_eq!(
                rows.len() as i64,
                end - start + 1,
                "a row for each position of {form}"
            );
            for (position, expected) in (start..).zip(rows.iter()) {
                eval_form(
                    &mut interpreter,
                    &mut environment,
                    &format!("(goto-char {position})"),
                );
                let answers = context_answers(&mut interpreter, &mut runtime, &mut environment);
                assert!(
                    answers[9].eq_value(buffers[buffers.len() - 1]),
                    "current-buffer of {form}"
                );
                // The collector scans the vector.
                let mut readers = crate::lisp::alloc::RootedVec::new();
                readers.push(Value::list(answers[..9].iter().copied()));
                assert_eq!(
                    printed(&mut interpreter, &mut environment, readers[0]),
                    *expected,
                    "{form} at {position}"
                );
            }
        }
        // Back in each buffer by `set-buffer', the entries follow it, at
        // the point it kept.
        for index in 0..buffers.len() {
            let buffer = buffers[index];
            crate::lisp::primitives::call(
                &mut interpreter,
                "set-buffer",
                &[buffer],
                &mut environment,
            )
            .expect("set-buffer");
            let answers = context_answers(&mut interpreter, &mut runtime, &mut environment);
            assert!(
                answers[9].eq_value(buffer),
                "current-buffer after set-buffer"
            );
        }

        // `purecopy': with `purify-flag' nil the argument itself, the
        // entry's own answer.  With an `equal' hash table there, the
        // subr's own call, which copies the object once and finds that
        // copy again in the table.
        let mut objects = crate::lisp::alloc::RootedVec::new();
        for form in [
            "nil",
            "5",
            "'context-entry",
            "(list 1 \"two\" (list 3))",
            "\"text\"",
            "1.5",
            "(point-marker)",
        ] {
            objects.push(eval_form(&mut interpreter, &mut environment, form));
        }
        for flag in ["nil", "(make-hash-table :test 'equal)"] {
            eval_form(
                &mut interpreter,
                &mut environment,
                &format!("(setq purify-flag {flag})"),
            );
            for index in 0..objects.len() {
                let object = objects[index];
                let answer = assert_entry_agrees(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    "purecopy",
                    &[object],
                )
                .expect("purecopy does not signal");
                assert!(
                    flag != "nil" || answer.eq_value(object),
                    "purecopy of {object:?} with purify-flag nil"
                );
            }
        }
        eval_form(&mut interpreter, &mut environment, "(setq purify-flag nil)");

        // A handler native code pushed and then popped by its own store
        // (comp.c's pop_handler): nothing of it is left but the record the
        // next push reuses (`nextfree').  Each entry answers as its
        // primitive does and leaves the list as native code left it.
        let frame = runtime.new_call_frame(std::ptr::null_mut(), &interpreter);
        runtime.begin_call(&frame);
        let condition = runtime
            .heap
            .encode(&Value::symbol("error"))
            .expect("condition word");
        let handler = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            runtime_push_handler(condition, 1)
        });
        assert!(!handler.is_null());
        runtime.thread.set_handler(std::ptr::null_mut());
        assert!(
            runtime.handler_records.first == handler
                && unsafe { NativeHandler::next_free(handler) }.is_null(),
            "the popped record is the list's first, reached from nowhere else"
        );
        let object = Value::symbol("context-entry");
        for name in CONTEXT_ENTRIES {
            let arguments: &[Value] = if *name == "purecopy" {
                std::slice::from_ref(&object)
            } else {
                &[]
            };
            let ordinary =
                crate::lisp::primitives::call(&mut interpreter, name, arguments, &mut environment)
                    .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == *name)
                .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
            let words = arguments
                .iter()
                .map(|value| value.word())
                .collect::<Vec<_>>();
            let native = with_active_call(
                &mut interpreter,
                &mut environment,
                &mut runtime,
                || unsafe {
                    call_word_target(
                        native_subr_address(index).cast_const(),
                        NativeCallingConvention::Fixed,
                        NativeArgs::of(&words),
                    )
                },
            );
            assert_eq!(native, ordinary.word(), "{name} with a popped handler");
            assert!(
                runtime.thread.handler().is_null() && runtime.handler_records.first == handler,
                "{name} leaves the list as native code left it"
            );
        }
        let again = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            runtime_push_handler(condition, 1)
        });
        assert_eq!(again, handler, "the next push reuses the popped record");
        runtime.thread.set_handler(std::ptr::null_mut());
        runtime
            .finish_call(&mut interpreter, &frame)
            .expect("the call ends with its handlers popped");
        assert!(runtime.thread.handler().is_null() && runtime.call.is_null());
    }

    /// The agreement of an entry with its primitive shows one function
    /// behind both; these rows show that the function is GNU's.
    #[test]
    fn word_level_entries_answer_as_gnu_does() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        for (name, arguments, disabled, enabled) in GNU_WORD_ENTRY_ANSWERS {
            for (flag, expected) in [(false, disabled), (true, enabled)] {
                assert_printed_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    arguments,
                    flag,
                    expected,
                );
            }
        }
        for (list, answers) in GNU_NTH_ANSWERS {
            for (count, (disabled, enabled)) in GNU_NTH_COUNTS.iter().zip(answers) {
                let arguments = format!("(list {count} {list})");
                for (flag, expected) in [(false, disabled), (true, enabled)] {
                    assert_printed_answer(
                        &mut interpreter,
                        &mut runtime,
                        &mut environment,
                        "nth",
                        &arguments,
                        flag,
                        expected,
                    );
                }
            }
        }
    }

    #[test]
    fn native_byte_code_function_p_checks_closure_and_code_tags() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let classify = |interpreter: &mut Interpreter,
                        runtime: &mut NativeRuntime,
                        environment: &mut Env,
                        value: Value,
                        expected: Value| {
            assert_eq!(
                crate::lisp::primitives::call(
                    interpreter,
                    "byte-code-function-p",
                    std::slice::from_ref(&value),
                    environment,
                )
                .expect("ordinary C predicate"),
                expected,
            );
            assert_eq!(
                runtime
                    .invoke(
                        interpreter,
                        environment,
                        call_byte_code_function_p as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[value],
                    )
                    .expect("native C predicate"),
                expected,
            );
        };
        // data.c never recognizes an interpreted lambda by parameter names.
        for names in [vec!["vals", "start", "end"], vec!["value"], vec![]] {
            let lambda = Value::lambda(
                names.into_iter().map(SymbolName::from).collect(),
                Vec::new(),
                Value::Nil,
            );
            classify(
                &mut interpreter,
                &mut runtime,
                &mut environment,
                lambda,
                Value::Nil,
            );
        }
        // The public predicate checks CLOSUREP and STRINGP only, not the
        // argspec, constants, stack depth, instruction validity, or type name.
        let slots = vec![
            Value::T,
            Value::string("not executable"),
            Value::Nil,
            Value::Nil,
        ];
        let ordinary = interpreter.create_record("byte-code-function", slots.clone());
        let closure = Value::allocated_closure(&slots);
        classify(
            &mut interpreter,
            &mut runtime,
            &mut environment,
            ordinary,
            Value::Nil,
        );
        classify(
            &mut interpreter,
            &mut runtime,
            &mut environment,
            closure,
            Value::T,
        );
        let Kind::Closure(fields) = closure.kind() else {
            panic!("closure is a pseudovector")
        };
        assert!(fields.is_bytecode());
        fields.initialize_slot(1, Value::list([Value::Integer(42)]));
        assert!(!fields.is_bytecode());
        classify(
            &mut interpreter,
            &mut runtime,
            &mut environment,
            closure,
            Value::Nil,
        );
    }

    extern "C" fn call_memq(element: NativeWord, list: NativeWord) -> NativeWord {
        fixed_entry_2("memq")(element, list)
    }

    extern "C" fn call_list3(
        first: NativeWord,
        second: NativeWord,
        third: NativeWord,
    ) -> NativeWord {
        many_entry_call("list", &[first, second, third])
    }

    /// General fixed-arity subrs of every arity from 0 to 8, and `delq'
    /// and `assoc', whose entries are their own, each with the arguments a
    /// native call passes (all of them, an absent optional one nil) as a Lisp list:
    /// answers, wrong-type arguments, bodies that run Lisp, and bodies
    /// that collect (`mapc''s and `mapconcat''s function calls
    /// `garbage-collect' while the entry's arguments are live).
    const FIXED_ENTRY_CALLS: &[(&str, &str)] = &[
        ("point-min-marker", "(list)"),
        ("buffer-string", "(list)"),
        ("byteorder", "(list)"),
        ("recursion-depth", "(list)"),
        ("symbol-name", "(list 'foo)"),
        ("symbol-name", "(list 5)"),
        ("symbol-plist", "(list 'car)"),
        ("copy-sequence", "(list (list 1 2 3))"),
        ("safe-length", "(list (cons 1 (cons 2 3)))"),
        ("1+", "(list most-positive-fixnum)"),
        ("abs", "(list -5)"),
        ("char-to-string", "(list ?\\x100)"),
        ("upcase", "(list \"abc\")"),
        ("proper-list-p", "(list (cons 1 2))"),
        ("float", "(list 3)"),
        ("logcount", "(list 'x)"),
        ("delq", "(list 'a (list 'a 'b 'a 'c))"),
        ("delq", "(list 'a 5)"),
        ("nthcdr", "(list 2 (list 1 2 3))"),
        ("elt", "(list (vector 'a 'b) 5)"),
        ("string-equal", "(list \"a\" 'a)"),
        ("rassq", "(list 2 (list (cons 'a 1) (cons 'b 2)))"),
        ("memql", "(list 1.0 (list 1 1.0 2))"),
        ("ash", "(list 1 70)"),
        ("make-list", "(list 3 'x)"),
        (
            "mapc",
            "(list (lambda (x) (garbage-collect) x) (list (list 1) (list 2)))",
        ),
        (
            "assoc",
            "(list \"b\" (list (cons \"a\" 1) (cons \"b\" 2)) nil)",
        ),
        ("assoc", "(list 3 (list (cons 1 'a) (cons 4 'b)) #'<)"),
        ("substring", "(list \"hello\" 1 9)"),
        ("plist-get", "(list (list 'a 1 'b 2) 'b nil)"),
        (
            "mapconcat",
            "(list (lambda (x) (garbage-collect) (number-to-string x)) (list 1 2 3) \"-\")",
        ),
        ("string-search", "(list \"lo\" \"hello\" nil)"),
        ("string-match", "(list \"l+\" \"hello\" nil nil)"),
        ("string-match", "(list 5 \"hello\" nil nil)"),
        ("plist-put", "(list (list 'a 1) 'b 2 nil)"),
        ("md5", "(list \"abc\" nil nil nil nil)"),
        (
            "text-property-any",
            "(list 0 3 'face 'bold (propertize \"abc\" 'face 'bold))",
        ),
        ("compare-buffer-substrings", "(list nil 1 3 nil 2 4)"),
        (
            "compare-strings",
            "(list \"abc\" nil nil \"abd\" nil nil nil)",
        ),
        ("compare-strings", "(list 'a nil nil \"b\" nil nil nil)"),
        (
            "completing-read",
            "(list \"p\" (list \"a\") nil nil \"i\" nil \"d\" nil)",
        ),
    ];

    /// What NAME answers of the arguments FORM's list evaluates to: through
    /// `primitives::call' (ORDINARY) or through its link-table entry, as a
    /// native function calls it.  A signal answers its condition.
    fn fixed_entry_answer(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
        name: &str,
        form: &str,
        ordinary: bool,
    ) -> Result<Value, Value> {
        let mut arguments = crate::lisp::alloc::RootedVec::new();
        let list = eval_form(interpreter, environment, form);
        for argument in list.to_vec().expect("an argument list") {
            arguments.push(argument);
        }
        let subroutine = super::super::abi::native_subrs()
            .iter()
            .find(|subroutine| subroutine.name == name)
            .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
        assert_eq!(
            subroutine.max_args(),
            super::super::abi::NativeMaxArgs::Fixed(
                u16::try_from(arguments.len()).expect("a count")
            ),
            "{name} is given its whole arity",
        );
        let answer = if ordinary {
            crate::lisp::primitives::call(interpreter, name, &arguments, environment)
        } else {
            runtime.invoke(
                interpreter,
                environment,
                link_table_entry(name).cast_const(),
                NativeCallingConvention::Fixed,
                &arguments,
            )
        };
        answer.map_err(|error| crate::lisp::eval::error_condition_value(&error))
    }

    /// Calls of subrs whose native paths are their own, as (name,
    /// arguments): answers, wrong types, conditions from inside the subr,
    /// functions that run Lisp and collect, and buffer-local and default
    /// bindings of the variables.
    const OWN_PATH_CALLS: &[(&str, &str)] = &[
        ("+", "(list 1 2)"),
        ("+", "(list most-positive-fixnum 1)"),
        ("+", "(list 1 1.5)"),
        ("+", "(list (point-min-marker) 1)"),
        ("+", "(list 'x 1)"),
        ("+", "(list 1 2 3)"),
        ("+", "(list)"),
        ("-", "(list most-negative-fixnum 1)"),
        ("-", "(list 5)"),
        ("-", "(list \"s\" 1)"),
        ("min", "(list 1 1.0)"),
        ("max", "(list 1.0 1)"),
        ("max", "(list 'x 1)"),
        ("max", "(list 1 5 2)"),
        ("<", "(list 1 1.5)"),
        ("<", "(list 'x 1)"),
        (">", "(list 3 2 1)"),
        ("<=", "(list 1.0 1)"),
        (">=", "(list 1 2.0)"),
        ("=", "(list 1 1.0)"),
        ("=", "(list 1)"),
        ("funcall", "(list #'+ 1 2)"),
        ("funcall", "(list 'zz-own-no-function 1)"),
        (
            "funcall",
            "(list (lambda (x) (garbage-collect) (list x)) 1)",
        ),
        ("apply", "(list #'+ '(1 2))"),
        ("apply", "(list '(+ 1 2))"),
        ("apply", "(list #'+ '(1 . 2))"),
        ("apply", "(list #'+ 5)"),
        ("cons", "(list 1 2)"),
        ("eq", "(list 'a 'a)"),
        ("eq", "(list 1.0 1.0)"),
        ("null", "(list nil)"),
        ("consp", "(list '(1 . 2))"),
        ("atom", "(list \"s\")"),
        ("bare-symbol-p", "(list 'a)"),
        ("symbolp", "(list 5)"),
        ("stringp", "(list \"s\")"),
        ("listp", "(list 'a)"),
        ("nlistp", "(list nil)"),
        ("identity", "(list [1])"),
        ("car-safe", "(list 5)"),
        ("cdr-safe", "(list '(1 . 2))"),
        ("car", "(list '(1 . 2))"),
        ("car", "(list nil)"),
        ("car", "(list 'x)"),
        ("cdr", "(list 5)"),
        ("list", "(list 1 2)"),
        ("list", "(list)"),
        ("type-of", "(list 1)"),
        ("type-of", "(list (record 'zz-own-record 1))"),
        ("type-of", "(list (make-bool-vector 2 t))"),
        ("type-of", "(list (point-min-marker))"),
        ("symbol-value", "(list 'zz-own-bound)"),
        ("symbol-value", "(list 'zz-own-local)"),
        ("symbol-value", "(list 'zz-own-void)"),
        ("symbol-value", "(list 5)"),
        ("assq", "(list 'b '((a . 1) (b . 2)))"),
        ("assq", "(list 'b 5)"),
        ("memq", "(list 'b '(a . b))"),
        ("get", "(list 'zz-own-bound 'zz-own-property)"),
        ("get", "(list 5 'p)"),
        ("mapcar", "(list #'1+ '(1 2))"),
        ("mapcar", "(list #'identity [a b])"),
        ("mapcar", "(list #'identity 5)"),
        ("mapcar", "(list #'identity '(1 . 2))"),
        (
            "mapcar",
            "(list (lambda (x) (garbage-collect) (list x)) '(1 2))",
        ),
        ("maphash", "(list #'ignore (make-hash-table))"),
        ("maphash", "(list #'ignore 5)"),
        (
            "maphash",
            "(list (lambda (_k _v) (garbage-collect)) (let ((h (make-hash-table))) (puthash 1 2 h) h))",
        ),
        ("nreverse", "(list (list 1 2 3))"),
        ("nreverse", "(list (vector 1 2))"),
        ("nreverse", "(list (cons 1 2))"),
        ("nreverse", "(list 'x)"),
        ("length", "(list '(1 2))"),
        ("length", "(list '(1 . 2))"),
        ("length", "(list [1 2])"),
        ("length", "(list 'x)"),
        ("plist-member", "(list '(a 1 b 2) 'b nil)"),
        ("plist-member", "(list '(\"a\" 1) \"a\" #'equal)"),
        ("plist-member", "(list '(a 1 . 2) 'z nil)"),
        ("symbol-function", "(list 'car)"),
        ("symbol-function", "(list nil)"),
        ("symbol-function", "(list 5)"),
        ("fboundp", "(list 'zz-own-no-function)"),
        ("fboundp", "(list 5)"),
        ("boundp", "(list 'zz-own-bound)"),
        ("boundp", "(list 'zz-own-void)"),
        ("boundp", "(list 'zz-own-local)"),
        ("boundp", "(list 'fill-column)"),
        ("boundp", "(list 5)"),
        ("default-boundp", "(list 'zz-own-void)"),
        ("default-boundp", "(list 'fill-column)"),
        ("default-value", "(list 'zz-own-local)"),
        ("default-value", "(list 'zz-own-special)"),
        ("default-value", "(list 'zz-own-void)"),
        ("default-value", "(list 5)"),
        ("local-variable-p", "(list 'zz-own-local)"),
        ("local-variable-p", "(list 'zz-own-bound nil)"),
        ("local-variable-p", "(list 'fill-column nil)"),
        ("local-variable-p", "(list 5)"),
        ("local-variable-p", "(list 'zz-own-local 5)"),
        ("set-default", "(list 'zz-own-bound 2)"),
        ("set-default", "(list 'zz-own-local 'set)"),
        ("set-default", "(list nil 1)"),
        ("set-default", "(list 5 1)"),
        ("member", "(list \"b\" '(\"a\" \"b\"))"),
        ("member", "(list 1.0 '(1 1.0))"),
        ("member", "(list 'a 5)"),
    ];

    /// The subr at INDEX called with the words of the list ARGUMENTS as
    /// native code calls it: through its link-table entry, a fixed one
    /// given its whole arity (nil for each absent argument), or through
    /// `invoke_subr', its own path out of line, when OUT_OF_LINE is not
    /// nil.
    extern "C" fn call_subr_at(
        index: NativeWord,
        arguments: NativeWord,
        out_of_line: NativeWord,
    ) -> NativeWord {
        let index =
            usize::try_from(decode_fixnum(index).expect("a fixnum index")).expect("an index");
        let mut words: [NativeWord; 8] = [0; 8];
        let mut length = 0;
        let mut tail = arguments;
        while native_consp(tail) {
            // SAFETY: TAIL is a cons of a live list.
            words[length] = unsafe { native_car(tail) };
            tail = unsafe { native_cdr(tail) };
            length += 1;
        }
        let (convention, count) = match super::super::abi::native_subrs()[index].max_args() {
            super::super::abi::NativeMaxArgs::Fixed(maximum) => {
                (NativeCallingConvention::Fixed, usize::from(maximum))
            }
            _ => (NativeCallingConvention::Many, length),
        };
        let words = &words[..count];
        if out_of_line != 0 {
            return invoke_subr(index, words);
        }
        // SAFETY: the subr's own entry, of its arity's convention, given
        // as many live words as it takes.
        unsafe {
            call_word_target(
                native_subr_address(index).cast_const(),
                convention,
                NativeArgs::of(words),
            )
        }
    }

    /// Each subr whose native calls answer on a path of their own answers
    /// alike through its link-table entry, the path native code takes,
    /// and through `invoke_subr', the path the entries' declined cases and
    /// the general entries' none take; and, where the count lies in its
    /// range, as the primitive does: the same value (`equal', for a new
    /// object) or the same condition.
    #[test]
    fn each_subr_s_own_path_answers_as_its_entry_and_its_primitive() {
        let mut interpreter = crate::test_support::initialized_upstream_batch_interpreter();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        eval_form(
            &mut interpreter,
            &mut environment,
            "(progn (defvar zz-own-bound 1) (put 'zz-own-bound 'zz-own-property 'here)
                    (defvar zz-own-void) (makunbound 'zz-own-void)
                    (defvar-local zz-own-local 'default) (setq zz-own-local 'local)
                    (defvar zz-own-special 'global))",
        );
        let depth = interpreter.specpdl_index();
        let special = Value::symbol("zz-own-special")
            .symbol_cell()
            .expect("a symbol");
        interpreter
            .specbind_symbol(&special, Value::symbol("let-bound"), &mut environment)
            .expect("bind zz-own-special");
        let equal = |interpreter: &mut Interpreter, left: Value, right: Value| {
            crate::lisp::primitives::call(interpreter, "equal", &[left, right], &mut Env::new())
                .expect("equal")
                .is_truthy()
        };
        for (name, form) in OWN_PATH_CALLS {
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == *name)
                .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
            let subroutine = &super::super::abi::native_subrs()[index];
            let mut answer = |how: Option<bool>| {
                let list = eval_form(&mut interpreter, &mut environment, form);
                let result = match how {
                    None => {
                        let mut arguments = crate::lisp::alloc::RootedVec::new();
                        for argument in list.to_vec().expect("an argument list") {
                            arguments.push(argument);
                        }
                        crate::lisp::primitives::call(
                            &mut interpreter,
                            name,
                            &arguments,
                            &mut environment,
                        )
                    }
                    Some(out_of_line) => runtime.invoke(
                        &mut interpreter,
                        &mut environment,
                        call_subr_at as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[
                            Value::Integer(i64::try_from(index).expect("an index")),
                            list,
                            Value::from_bool(out_of_line),
                        ],
                    ),
                };
                (
                    list.to_vec().expect("an argument list").len(),
                    result.map_err(|error| crate::lisp::eval::error_condition_value(&error)),
                )
            };
            let (count, entry) = answer(Some(false));
            let (_, own) = answer(Some(true));
            let (_, primitive) = answer(None);
            let in_range = count >= usize::from(subroutine.min_args)
                && match subroutine.max_args() {
                    super::super::abi::NativeMaxArgs::Fixed(maximum) => {
                        count <= usize::from(maximum)
                    }
                    _ => true,
                };
            let mut answers = vec![("its own path", own)];
            if in_range {
                answers.push(("the primitive", primitive));
            }
            for (path, other) in answers {
                match (&entry, other) {
                    (Ok(left), Ok(right)) | (Err(left), Err(right)) => assert!(
                        equal(&mut interpreter, *left, right),
                        "{name} of {form}: its entry answers {left:?}, {path} {right:?}"
                    ),
                    (entry, other) => {
                        panic!("{name} of {form}: its entry answers {entry:?}, {path} {other:?}")
                    }
                }
            }
        }
        interpreter
            .unbind_to(depth, &mut environment)
            .expect("unbind zz-own-special");
    }

    /// A general entry's helper given the index of one subr and the body of
    /// another, so that its answer says which path it took: the body in
    /// line, or the index's subr out of line (`invoke_subr',
    /// `invoke_subr_many').  CASE 0: call_fixed_subr of `1-''s index with
    /// `1+''s body, of 5; 1: of `string-lessp''s with `string-equal''s, of a
    /// and b; 2 to 4: call_many_subr of `logior''s index (minimum 0) with
    /// `logand''s body, of no argument in a vector, of 12 and 10, and of no
    /// argument with a null vector; 5: of `/''s index (minimum 1) with
    /// `*''s body, of no argument.
    extern "C" fn call_general_entry_with_another_body(case: NativeWord) -> NativeWord {
        let index = |name: &str| {
            super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .unwrap_or_else(|| panic!("{name} belongs to the native ABI"))
        };
        let body = crate::lisp::primitives::subr_entry;
        let fixnum = |value: i64| Value::Integer(value).word();
        let numbers = [fixnum(12), fixnum(10)];
        match decode_fixnum(case).expect("a case") {
            0 => call_fixed_subr(index("1-"), body("1+"), [fixnum(5)]),
            1 => call_fixed_subr(
                index("string-lessp"),
                body("string-equal"),
                [Value::symbol("a").word(), Value::symbol("b").word()],
            ),
            // SAFETY (each MANY call): a count and a vector of live words,
            // or a null vector with no argument.
            2 => unsafe { call_many_subr(index("logior"), 0, body("logand"), 0, numbers.as_ptr()) },
            3 => unsafe { call_many_subr(index("logior"), 0, body("logand"), 2, numbers.as_ptr()) },
            4 => unsafe { call_many_subr(index("logior"), 0, body("logand"), 0, std::ptr::null()) },
            _ => unsafe { call_many_subr(index("/"), 1, body("*"), 0, numbers.as_ptr()) },
        }
    }

    /// A general entry's call in range reaches the body its constant names
    /// in line and passes no out-of-line path, which would call the subr of
    /// its index (`call_general_entry_with_another_body'): a fixed entry,
    /// and a MANY entry at its minimum and above it.  A call the MANY entry
    /// does not take in line, with a null vector or below the minimum,
    /// answers as the index's subr.
    #[test]
    fn general_entries_call_their_constant_body_in_line() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut answer = |case: i64| {
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_general_entry_with_another_body as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::Integer(case)],
                )
                .map_err(|error| crate::lisp::eval::error_condition_value(&error))
        };
        // `1+' of 5, where `1-''s own path answers 4.
        assert_eq!(answer(0), Ok(Value::Integer(6)));
        // `string-equal' of a and b, where `string-lessp''s answers t.
        assert_eq!(answer(1), Ok(Value::Nil));
        // `logand' of no argument, where `logior''s answers 0.
        assert_eq!(answer(2), Ok(Value::Integer(-1)));
        // `logand' of 12 and 10, where `logior''s answers 14.
        assert_eq!(answer(3), Ok(Value::Integer(8)));
        // A null vector goes out of line, to `logior''s own path.
        assert_eq!(answer(4), Ok(Value::Integer(0)));
        // Below `/''s minimum, out of line: funcall_subr's condition for
        // `/', where `*''s body answers 1.
        let condition = answer(5).expect_err("`/' of no argument signals");
        assert_eq!(
            condition.car().expect("a condition"),
            Value::symbol("wrong-number-of-arguments")
        );
    }

    /// Each general fixed-arity subr's link-table entry answers as the
    /// primitive does: the same value (`equal', for a new object), or the
    /// same condition, on its first call and the later ones.  The entry
    /// calls the subr's constant entry (`subr_entry'), the body the subr
    /// carries; a throw from inside such a subr is caught by a native
    /// function's own catch.
    #[test]
    fn fixed_entries_answer_as_invoke_subr() {
        let mut interpreter = crate::test_support::initialized_upstream_batch_interpreter();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        eval_form(
            &mut interpreter,
            &mut environment,
            "(insert \"hello world\")",
        );
        // Fcompleting_read calls the value of `completing-read-function'
        // with its eight arguments: `list' answers them.
        let depth = interpreter.specpdl_index();
        let reader = Value::symbol("completing-read-function")
            .symbol_cell()
            .expect("a symbol");
        interpreter
            .specbind_symbol(&reader, Value::symbol("list"), &mut environment)
            .expect("bind completing-read-function");
        let mut arities = std::collections::BTreeSet::new();
        for (name, form) in FIXED_ENTRY_CALLS {
            let subroutine = super::super::abi::native_subrs()
                .iter()
                .find(|subroutine| subroutine.name == *name)
                .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
            arities.insert(subroutine.max_args_word());
            for call in 0..3 {
                let ordinary = fixed_entry_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    form,
                    true,
                );
                let native = fixed_entry_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    form,
                    false,
                );
                let equal = |interpreter: &mut Interpreter, left: Value, right: Value| {
                    crate::lisp::primitives::call(
                        interpreter,
                        "equal",
                        &[left, right],
                        &mut Env::new(),
                    )
                    .expect("equal")
                    .is_truthy()
                };
                match (ordinary, native) {
                    (Ok(left), Ok(right)) | (Err(left), Err(right)) => assert!(
                        equal(&mut interpreter, left, right),
                        "{name} of {form}, call {call}: the primitive answers {left:?}, its entry {right:?}"
                    ),
                    (ordinary, native) => panic!(
                        "{name} of {form}, call {call}: the primitive answers {ordinary:?}, its entry {native:?}"
                    ),
                }
            }
            // The entry's constant is the body the subr carries.
            assert!(
                match (
                    crate::lisp::primitives::subr_entry(name),
                    subroutine.direct_entry()
                ) {
                    (Some(constant), Some(direct)) => std::ptr::fn_addr_eq(constant, direct),
                    (constant, direct) => constant.is_none() && direct.is_none(),
                },
                "{name}"
            );
        }
        assert_eq!(
            arities,
            (0..=8).collect::<std::collections::BTreeSet<i16>>(),
            "every fixed arity"
        );
        interpreter
            .unbind_to(depth, &mut environment)
            .expect("unbind completing-read-function");
        // A throw from inside a general fixed subr (Fthrow itself, and
        // Fmapc's function) to a native function's catch, and a signal from
        // one to its condition-case: the answers of the same function
        // interpreted, which are GNU's.
        let answers = eval_form(
            &mut interpreter,
            &mut environment,
            "(progn
               (require 'comp)
               (let* ((comp-no-spawn nil) (comp-running-batch-compilation t)
                      (native-comp-jit-compilation nil)
                      (source '(lambda (tag f l x)
                                 (list (catch tag (throw tag 'thrown))
                                       (catch tag (mapc f l) 'completed)
                                       (condition-case e (symbol-name x)
                                         (wrong-type-argument (list 'caught e))))))
                      (native (native-compile source))
                      (f (lambda (x) (if (eq x 'b) (throw 'zz-tag (list 'from x)) x))))
                 (list (native-comp-function-p native)
                       (funcall native 'zz-tag f (list 'a 'b 'c) 5)
                       (funcall (eval source t) 'zz-tag f (list 'a 'b 'c) 5))))",
        );
        assert_eq!(
            printed(&mut interpreter, &mut environment, answers),
            "(t (thrown (from b) (caught (wrong-type-argument symbolp 5))) \
             (thrown (from b) (caught (wrong-type-argument symbolp 5))))"
        );
    }

    /// General MANY subrs of minimum 0, 1 and 2, each with the arguments
    /// of a native call as a Lisp list: counts at the minimum, above it
    /// and below it, answers, wrong-type and range arguments, bodies that
    /// run Lisp (the hooks, `sort''s predicate, `widget-apply''s function)
    /// and bodies that collect (the predicate, the hook's function and
    /// `run-hook-wrapped''s wrapper call `garbage-collect' while the
    /// entry's vector is live).
    const MANY_ENTRY_CALLS: &[(&str, &str)] = &[
        ("concat", "(list)"),
        ("concat", "(list \"ab\" (list ?c) [?d])"),
        ("concat", "(list \"a\" 5)"),
        ("vector", "(list)"),
        ("vector", "(list 1 'a \"b\")"),
        ("vconcat", "(list (list 1 2) \"ab\" [c])"),
        ("append", "(list (list 1) [2] \"c\" 'd)"),
        ("append", "(list 5 nil)"),
        ("string", "(list ?a ?\\x100)"),
        ("string", "(list 'x)"),
        ("logand", "(list)"),
        ("logand", "(list 7 12)"),
        ("logand", "(list 7 'x)"),
        ("logior", "(list 1 2 4)"),
        ("*", "(list most-positive-fixnum 4)"),
        ("*", "(list 2 1.5)"),
        ("run-hooks", "(list)"),
        ("run-hooks", "(list 'zz-many-hook 'zz-many-hook)"),
        ("format", "(list)"),
        ("format", "(list \"x\")"),
        ("format", "(list \"%s-%d\" 'a 5)"),
        ("format", "(list 5)"),
        ("/", "(list)"),
        ("/", "(list 8)"),
        ("/", "(list 7 2 2)"),
        ("/", "(list 7 0)"),
        ("/", "(list 7 2)"),
        ("/", "(list most-negative-fixnum -1)"),
        ("/", "(list (expt 2 70) 3)"),
        ("/", "(list 7 2.0)"),
        ("/", "(list 7 2 0.5)"),
        ("/", "(list 5.0)"),
        ("/", "(list (copy-marker (point-max)) 2)"),
        ("/", "(list 2 (make-marker))"),
        ("/", "(list 2 'x)"),
        ("logand", "(list 7)"),
        ("logand", "(list (expt 2 70) -1)"),
        ("logand", "(list 7 1.5)"),
        ("logand", "(list (copy-marker (point-max)) 3)"),
        ("logand", "(list 7 12 14)"),
        ("record", "(list)"),
        ("record", "(list 'zz-record 1 2)"),
        ("propertize", "(list \"ab\" 'face 'bold)"),
        ("propertize", "(list \"ab\" 'face)"),
        ("file-name-concat", "(list \"a\" \"b/\" \"c\")"),
        (
            "run-hook-with-args-until-success",
            "(list 'zz-many-hook 1 2)",
        ),
        (
            "sort",
            "(list (list 3 1 2) (lambda (a b) (garbage-collect) (< a b)))",
        ),
        ("sort", "(list 5 #'<)"),
        ("run-hook-wrapped", "(list 'zz-many-hook)"),
        (
            "run-hook-wrapped",
            "(list 'zz-many-hook (lambda (f &rest a) (garbage-collect) (list f a)) 3)",
        ),
        ("widget-apply", "(list nil)"),
        (
            "widget-apply",
            "(list (list 'zz-widget :zz-fn #'list) :zz-fn 1 2)",
        ),
        ("widget-apply", "(list 5 :zz-fn)"),
    ];

    /// How `many_entry_answer' calls a MANY subr.
    #[derive(Clone, Copy)]
    enum ManyCall {
        /// `primitives::call', as eval.c:funcall_subr's caller.
        Primitive,
        /// The subr's link-table entry, as a native function calls it:
        /// its count, and the vector or a null one.
        Entry { count: isize, null: bool },
        /// `invoke_subr_many' itself, called with the same.
        OutOfLine { count: isize, null: bool },
    }

    /// What NAME answers of the arguments FORM's list evaluates to, called
    /// as CALL says.  A signal answers its condition.
    fn many_entry_answer(
        interpreter: &mut Interpreter,
        runtime: &mut NativeRuntime,
        environment: &mut Env,
        name: &str,
        form: &str,
        call: ManyCall,
    ) -> Result<Value, Value> {
        let mut arguments = crate::lisp::alloc::RootedVec::new();
        let list = eval_form(interpreter, environment, form);
        for argument in list.to_vec().expect("an argument list") {
            arguments.push(argument);
        }
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == name)
            .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
        let (count, null, out_of_line) = match call {
            ManyCall::Primitive => {
                return crate::lisp::primitives::call(interpreter, name, &arguments, environment)
                    .map_err(|error| crate::lisp::eval::error_condition_value(&error));
            }
            ManyCall::Entry { count, null } => (count, null, false),
            ManyCall::OutOfLine { count, null } => (count, null, true),
        };
        let index = Value::Integer(i64::try_from(index).expect("an index"));
        let count = Value::Integer(i64::try_from(count).expect("a count"));
        runtime
            .invoke(
                interpreter,
                environment,
                call_many_entry as *const c_void,
                NativeCallingConvention::Fixed,
                &[
                    index,
                    count,
                    list,
                    Value::from_bool(null),
                    Value::from_bool(out_of_line),
                ],
            )
            .map_err(|error| crate::lisp::eval::error_condition_value(&error))
    }

    /// The MANY subr at INDEX called with COUNT and a vector in this frame
    /// of the words of the list ARGUMENTS, or a null vector when NULL is
    /// not nil: through its link-table entry, as a native function calls
    /// it, or through `invoke_subr_many' when OUT_OF_LINE is not nil.
    extern "C" fn call_many_entry(
        index: NativeWord,
        count: NativeWord,
        arguments: NativeWord,
        null: NativeWord,
        out_of_line: NativeWord,
    ) -> NativeWord {
        let index =
            usize::try_from(decode_fixnum(index).expect("a fixnum index")).expect("an index");
        let count =
            isize::try_from(decode_fixnum(count).expect("a fixnum count")).expect("a count");
        let mut words: [NativeWord; 8] = [0; 8];
        let mut length = 0;
        let mut tail = arguments;
        while native_consp(tail) {
            // SAFETY: TAIL is a cons of a live list.
            words[length] = unsafe { native_car(tail) };
            tail = unsafe { native_cdr(tail) };
            length += 1;
        }
        let vector = if null == 0 {
            words.as_ptr()
        } else {
            std::ptr::null()
        };
        if out_of_line != 0 {
            // SAFETY: a MANY count and vector, as generated code passes them.
            return unsafe { invoke_subr_many(index, count, vector) };
        }
        // SAFETY: INDEX names a MANY subr, whose entry takes a count and a
        // vector.
        let entry = unsafe {
            std::mem::transmute::<
                *mut c_void,
                unsafe extern "C" fn(isize, *const NativeWord) -> NativeWord,
            >(native_subr_address(index))
        };
        // SAFETY: as above.
        unsafe { entry(count, vector) }
    }

    /// Each MANY subr's link-table entry, a general one or one of its own
    /// that calls its arm's function (`/', `logand'), answers as the primitive
    /// does, the same value (`equal', for a new object) or the same
    /// condition, from its first call on: at its minimum count and above
    /// it, with no arguments and a null vector, and below its minimum,
    /// where the condition is funcall_subr's (eval.c),
    /// wrong-number-of-arguments with the subr and the count.  A negative
    /// count answers as `invoke_subr_many' does.  The entry's constant
    /// (`subr_entry') is the body the subr carries.
    #[test]
    fn many_entries_answer_as_invoke_subr() {
        let mut interpreter = crate::test_support::initialized_upstream_batch_interpreter();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        eval_form(
            &mut interpreter,
            &mut environment,
            "(progn (defvar zz-many-hook nil)
                    (setq zz-many-hook (list (lambda (&rest a) (garbage-collect) a))))",
        );
        let equal = |interpreter: &mut Interpreter, left: Value, right: Value| {
            crate::lisp::primitives::call(interpreter, "equal", &[left, right], &mut Env::new())
                .expect("equal")
                .is_truthy()
        };
        let mut minimums = std::collections::BTreeSet::new();
        let mut names = std::collections::BTreeSet::new();
        for (name, form) in MANY_ENTRY_CALLS {
            let subroutine = super::super::abi::native_subrs()
                .iter()
                .find(|subroutine| subroutine.name == *name)
                .unwrap_or_else(|| panic!("{name} belongs to the native ABI"));
            assert_eq!(
                subroutine.max_args(),
                super::super::abi::NativeMaxArgs::Many,
                "{name} takes any number of arguments"
            );
            minimums.insert(subroutine.min_args);
            names.insert(*name);
            let count = isize::try_from(
                eval_form(&mut interpreter, &mut environment, form)
                    .to_vec()
                    .expect("an argument list")
                    .len(),
            )
            .expect("a count");
            // Below its minimum the answer is funcall_subr's condition
            // (eval.c), the subr and the count, as Ffuncall's of the subr
            // is; else the primitive's.
            let below = count < isize::try_from(subroutine.min_args).expect("a minimum");
            for call in 0..3 {
                let native = many_entry_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    form,
                    ManyCall::Entry { count, null: false },
                );
                let mut natives = vec![native];
                if count == 0 {
                    natives.push(many_entry_answer(
                        &mut interpreter,
                        &mut runtime,
                        &mut environment,
                        name,
                        form,
                        ManyCall::Entry { count, null: true },
                    ));
                }
                let expected = if below {
                    Err(eval_form(
                        &mut interpreter,
                        &mut environment,
                        &format!(
                            "(list 'wrong-number-of-arguments (symbol-function '{name}) {count})"
                        ),
                    ))
                } else {
                    many_entry_answer(
                        &mut interpreter,
                        &mut runtime,
                        &mut environment,
                        name,
                        form,
                        ManyCall::Primitive,
                    )
                };
                for native in natives {
                    match (&expected, native) {
                        (Ok(left), Ok(right)) | (Err(left), Err(right)) => assert!(
                            equal(&mut interpreter, *left, right),
                            "{name} of {form}, call {call}: expected {left:?}, its entry answers {right:?}"
                        ),
                        (expected, native) => panic!(
                            "{name} of {form}, call {call}: expected {expected:?}, its entry answers {native:?}"
                        ),
                    }
                }
            }
            // A negative count is invoke_subr_many's, the vector given or
            // null.
            for null in [false, true] {
                let native = many_entry_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    form,
                    ManyCall::Entry { count: -1, null },
                );
                let out_of_line = many_entry_answer(
                    &mut interpreter,
                    &mut runtime,
                    &mut environment,
                    name,
                    form,
                    ManyCall::OutOfLine { count: -1, null },
                );
                match (native, out_of_line) {
                    (Err(left), Err(right)) => assert!(
                        equal(&mut interpreter, left, right),
                        "{name} of -1 arguments: its entry signals {left:?}, invoke_subr_many {right:?}"
                    ),
                    (native, out_of_line) => panic!(
                        "{name} of -1 arguments: its entry answers {native:?}, invoke_subr_many {out_of_line:?}"
                    ),
                }
            }
        }
        assert_eq!(
            minimums,
            std::collections::BTreeSet::from([0, 1, 2]),
            "minimums 0, 1 and 2"
        );
        // Each has a direct entry, its entry's constant, so that its calls
        // in range are the entry's own.
        for name in names {
            let subroutine = super::super::abi::native_subrs()
                .iter()
                .find(|subroutine| subroutine.name == name)
                .expect("a subr of the table");
            let direct = subroutine.direct_entry();
            assert!(direct.is_some(), "{name}");
            assert!(
                crate::lisp::primitives::subr_entry(name)
                    .zip(direct)
                    .is_some_and(|(constant, direct)| std::ptr::fn_addr_eq(constant, direct)),
                "{name}"
            );
        }
    }

    /// The subr's link-table entry, the function native code calls (comp.c's
    /// freloc slot), as the generated table declares it.
    fn link_table_entry(name: &str) -> *mut c_void {
        native_subr_address(
            super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("the subr belongs to the native ABI"),
        )
    }

    fn fixed_entry_1(name: &str) -> extern "C" fn(NativeWord) -> NativeWord {
        // SAFETY: the callers name subrs of one fixed argument.
        unsafe { std::mem::transmute(link_table_entry(name)) }
    }

    fn fixed_entry_2(name: &str) -> extern "C" fn(NativeWord, NativeWord) -> NativeWord {
        // SAFETY: the callers name subrs whose most arguments are two.
        unsafe { std::mem::transmute(link_table_entry(name)) }
    }

    extern "C" fn call_maphash(function: NativeWord, table: NativeWord) -> NativeWord {
        fixed_entry_2("maphash")(function, table)
    }

    extern "C" fn call_mapcar(function: NativeWord, sequence: NativeWord) -> NativeWord {
        fixed_entry_2("mapcar")(function, sequence)
    }

    extern "C" fn call_nreverse(sequence: NativeWord) -> NativeWord {
        direct_native_nreverse(sequence)
    }

    extern "C" fn call_length(sequence: NativeWord) -> NativeWord {
        direct_native_length(sequence)
    }

    extern "C" fn call_plist_member(
        plist: NativeWord,
        property: NativeWord,
        predicate: NativeWord,
    ) -> NativeWord {
        direct_native_plist_member(plist, property, predicate)
    }

    extern "C" fn call_symbol_value(symbol: NativeWord) -> NativeWord {
        direct_native_symbol_value(symbol)
    }

    extern "C" fn call_boundp(symbol: NativeWord) -> NativeWord {
        fixed_entry_1("boundp")(symbol)
    }

    extern "C" fn call_default_boundp(symbol: NativeWord) -> NativeWord {
        fixed_entry_1("default-boundp")(symbol)
    }

    extern "C" fn call_default_value(symbol: NativeWord) -> NativeWord {
        fixed_entry_1("default-value")(symbol)
    }

    extern "C" fn call_local_variable_p(symbol: NativeWord) -> NativeWord {
        // Native code passes nil for an omitted optional argument.
        fixed_entry_2("local-variable-p")(symbol, Value::Nil.word())
    }

    extern "C" fn call_set_default(symbol: NativeWord, value: NativeWord) -> NativeWord {
        fixed_entry_2("set-default")(symbol, value)
    }

    extern "C" fn call_member(element: NativeWord, list: NativeWord) -> NativeWord {
        fixed_entry_2("member")(element, list)
    }

    extern "C" fn call_symbol_value_by_subr(symbol: NativeWord) -> NativeWord {
        fixed_entry_1("symbol-value")(symbol)
    }

    extern "C" fn call_type_of(value: NativeWord) -> NativeWord {
        direct_native_type_of(value)
    }

    extern "C" fn call_cl_type_of_by_subr(value: NativeWord) -> NativeWord {
        let index = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "cl-type-of")
            .expect("cl-type-of belongs to the native ABI");
        invoke_subr(index, &[value])
    }

    extern "C" fn call_eq_by_subr(left: NativeWord, right: NativeWord) -> NativeWord {
        fixed_entry_2("eq")(left, right)
    }

    extern "C" fn eq_native_cons_and_object(object: NativeWord, reverse: NativeWord) -> NativeWord {
        let pair = invoke_cons(TAG_FIXNUM_LOW, 0);
        if reverse == 0 {
            direct_native_eq(pair, object)
        } else {
            direct_native_eq(object, pair)
        }
    }

    extern "C" fn eq_across_position_flag_binding(
        flag: NativeWord,
        value: NativeWord,
        bare: NativeWord,
        positioned: NativeWord,
    ) -> NativeWord {
        let before = direct_native_eq(bare, positioned);
        runtime_specbind(flag, value);
        let during = direct_native_eq(bare, positioned);
        runtime_unbind_n((1 << FIXNUM_BITS) + TAG_FIXNUM_LOW);
        let after = direct_native_eq(bare, positioned);
        invoke_cons(before, invoke_cons(during, invoke_cons(after, 0)))
    }

    extern "C" fn set_position_flag_then_eq(
        flag: NativeWord,
        value: NativeWord,
        bare: NativeWord,
        positioned: NativeWord,
    ) -> NativeWord {
        let set = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "set")
            .expect("set belongs to the native ABI");
        invoke_subr(set, &[flag, value]);
        call_eq_by_subr(bare, positioned)
    }

    /// The MANY subr NAME called with ARGUMENTS through its link-table
    /// entry, as native code calls it: the count and the vector.
    fn many_entry_call(name: &str, arguments: &[NativeWord]) -> NativeWord {
        // SAFETY: NAME is a MANY subr, given the words of a live frame.
        unsafe {
            call_word_target(
                link_table_entry(name).cast_const(),
                NativeCallingConvention::Many,
                NativeArgs::of(arguments),
            )
        }
    }

    extern "C" fn cons_then_funcall_car(function: NativeWord, value: NativeWord) -> NativeWord {
        let list = invoke_cons(value, 0);
        many_entry_call("funcall", &[function, list])
    }

    extern "C" fn call_funcall_zero(function: NativeWord) -> NativeWord {
        many_entry_call("funcall", &[function])
    }

    extern "C" fn call_funcall_one(function: NativeWord, value: NativeWord) -> NativeWord {
        many_entry_call("funcall", &[function, value])
    }

    extern "C" fn call_funcall_two(
        function: NativeWord,
        first: NativeWord,
        second: NativeWord,
    ) -> NativeWord {
        many_entry_call("funcall", &[function, first, second])
    }

    extern "C" fn call_apply_one(arguments: NativeWord) -> NativeWord {
        many_entry_call("apply", &[arguments])
    }

    extern "C" fn call_apply_two(function: NativeWord, arguments: NativeWord) -> NativeWord {
        many_entry_call("apply", &[function, arguments])
    }

    #[test]
    fn runtime_link_table_has_exact_helper_prefix_and_subr_tail() {
        let table = runtime_link_table();
        assert_eq!(table.len(), 15 + super::super::abi::native_subrs().len());
        assert_eq!(table[0], runtime_wrong_type_argument as *mut c_void);
        assert_eq!(table[3], runtime_push_handler as *mut c_void);
        assert_eq!(table[14], runtime_maybe_quit as *mut c_void);
        assert_eq!(
            table[15],
            super::super::generated_native_subrs::native_subr_address(0)
        );
        assert!(table.iter().all(|address| !address.is_null()));
    }

    #[test]
    fn native_maybe_quit_follows_eval_c_process_quit_flag() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        interpreter.set_symbol_value_cell("quit-flag", Value::T);
        match runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_maybe_quit as *const c_void,
                NativeCallingConvention::Fixed,
                &[],
            )
            .map_err(LispError::into_kind)
        {
            Err(LispErrorKind::SignalValue(value)) => {
                assert_eq!(value, Value::list([Value::symbol("quit")]))
            }
            other => panic!("ordinary quit must signal (quit), got {other:?}"),
        }
        assert_eq!(
            interpreter
                .symbol_value_cell("quit-flag")
                .expect("quit-flag value cell"),
            Value::Nil
        );

        interpreter.set_symbol_value_cell("quit-flag", Value::T);
        interpreter.set_symbol_value_cell("inhibit-quit", Value::T);
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_maybe_quit as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[],
                )
                .expect("inhibit-quit suppresses processing"),
            Value::Nil
        );
        assert_eq!(
            interpreter
                .symbol_value_cell("quit-flag")
                .expect("suppressed quit remains pending"),
            Value::T
        );

        let tag = Value::symbol("native-quit-tag");
        interpreter.set_symbol_value_cell("inhibit-quit", Value::Nil);
        interpreter.set_symbol_value_cell("throw-on-input", tag);
        interpreter.set_symbol_value_cell("quit-flag", tag);
        match runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_maybe_quit as *const c_void,
                NativeCallingConvention::Fixed,
                &[],
            )
            .map_err(LispError::into_kind)
        {
            Err(LispErrorKind::Throw(actual_tag, value)) => {
                assert_eq!(actual_tag, tag);
                assert_eq!(value, Value::T);
            }
            other => panic!("throw-on-input must receive t, got {other:?}"),
        }
    }

    #[test]
    fn native_get_follows_fns_c_word_path() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let symbol = Value::symbol("native-get-symbol");
        let property = Value::symbol("native-get-property");

        interpreter.put_symbol_property(
            "native-get-symbol",
            "native-get-property",
            Value::Integer(41),
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_get as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[symbol, property],
                )
                .expect("get from the symbol plist"),
            Value::Integer(41)
        );

        interpreter.set_global_binding_key(
            symbol_key!("overriding-plist-environment"),
            Value::list([Value::cons(
                symbol,
                Value::list([property, Value::Integer(99)]),
            )]),
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_get as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[symbol, property],
                )
                .expect("non-nil overriding plist value"),
            Value::Integer(99)
        );

        interpreter.set_global_binding_key(
            symbol_key!("overriding-plist-environment"),
            Value::list([Value::cons(symbol, Value::list([property, Value::Nil]))]),
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_get as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[symbol, property],
                )
                .expect("nil override falls through to the real plist"),
            Value::Integer(41)
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                direct_native_get as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::Integer(1), Value::symbol("anything")],
            )
            .expect_err("Fget checks that its first argument is a symbol");
        assert_eq!(error.condition_type(), "wrong-type-argument");
    }

    #[test]
    fn native_make_closure_follows_alloc_c_copy_contract() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let retained = Value::cons(Value::symbol("retained"), Value::Nil);
        let prototype_constants = Value::vector([Value::symbol("placeholder"), retained]);
        let prototype = Value::allocated_closure(&[
            Value::Nil,
            Value::string("bytecode"),
            prototype_constants,
            Value::Integer(2),
        ]);
        let captured = Value::cons(Value::symbol("captured"), Value::Nil);
        let closure = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                direct_native_make_closure as *const c_void,
                NativeCallingConvention::Many,
                &[prototype, captured],
            )
            .expect("copy closure");

        assert_ne!(closure, prototype);
        let Kind::Closure(closure) = closure.kind() else {
            panic!("make-closure returns an inline closure")
        };
        assert!(closure.is_bytecode());
        let constants_value = closure.get(2).expect("constant field");
        let constants = crate::lisp::primitives::vector_items(&constants_value)
            .expect("fresh constants vector");
        assert_eq!(constants, vec![captured, retained]);
        let (Kind::Vector(closure_constants), Kind::Vector(prototype_constants_identity)) =
            (constants_value.kind(), prototype_constants.kind())
        else {
            panic!("make-closure constants remain ordinary vectors")
        };
        assert!(!closure_constants.ptr_eq(&prototype_constants_identity));
        assert_eq!(
            crate::lisp::primitives::vector_items(&prototype_constants)
                .expect("prototype constants remain unchanged"),
            vec![Value::symbol("placeholder"), constants[1]]
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                direct_native_make_closure as *const c_void,
                NativeCallingConvention::Many,
                &[Value::Integer(1)],
            )
            .expect_err("prototype must be a byte-code closure");
        assert_eq!(error.condition_type(), "wrong-type-argument");
    }

    #[test]
    fn native_maphash_calls_each_live_slot_through_funcall() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let table = crate::lisp::primitives::call(
            &mut interpreter,
            "make-hash-table",
            &[],
            &mut environment,
        )
        .expect("make hash table");
        for (key, value) in [("native-map-a", 11), ("native-map-b", 22)] {
            crate::lisp::primitives::call(
                &mut interpreter,
                "puthash",
                &[Value::symbol(key), Value::Integer(value), table],
                &mut environment,
            )
            .expect("populate hash table");
        }

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_maphash as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::BuiltinFunc("set".into()), table],
                )
                .expect("native maphash"),
            Value::Nil
        );
        assert_eq!(
            interpreter.symbol_value("native-map-a"),
            Some(Value::Integer(11))
        );
        assert_eq!(
            interpreter.symbol_value("native-map-b"),
            Some(Value::Integer(22))
        );

        let destructive_table = crate::lisp::primitives::call(
            &mut interpreter,
            "make-hash-table",
            &[],
            &mut environment,
        )
        .expect("make destructive hash table");
        for key in ["native-remove-a", "native-remove-b"] {
            crate::lisp::primitives::call(
                &mut interpreter,
                "puthash",
                &[Value::symbol(key), destructive_table, destructive_table],
                &mut environment,
            )
            .expect("populate destructive hash table");
        }
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_maphash as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::BuiltinFunc("remhash".into()), destructive_table,],
                )
                .expect("maphash may remove its current entry"),
            Value::Nil
        );
        for key in ["native-remove-a", "native-remove-b"] {
            assert_eq!(
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "gethash",
                    &[Value::symbol(key), destructive_table],
                    &mut environment,
                )
                .expect("removed hash lookup"),
                Value::Nil
            );
        }
    }

    #[test]
    fn native_mapcar_follows_fns_c_list_branch() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let sequence = Value::list([Value::Integer(1), Value::symbol("two"), Value::Integer(3)]);

        let mapped = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_mapcar as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("identity"), sequence],
            )
            .expect("mapcar over a proper list");
        assert_eq!(
            mapped.to_vec().expect("fresh result list"),
            sequence.to_vec().expect("proper input list")
        );
        assert_ne!(mapped.cons_id(), sequence.cons_id());

        let vector = Value::vector([Value::Integer(4), Value::Integer(5)]);
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_mapcar as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("identity"), vector],
                )
                .expect("non-list sequences use the ordinary Fmapcar path"),
            Value::list([Value::Integer(4), Value::Integer(5)])
        );
    }

    #[test]
    fn native_nconc_follows_fns_c_nconc() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut nconc = |arguments: &[Value]| {
            runtime.invoke(
                &mut interpreter,
                &mut environment,
                direct_native_nconc as *const c_void,
                NativeCallingConvention::Many,
                arguments,
            )
        };

        // A nil argument stands for the cons before it in its turn.
        let first = Value::list([Value::Integer(1)]);
        let second = Value::list([Value::Integer(2)]);
        let joined = nconc(&[Value::Nil, first, Value::Nil, second]).expect("lists");
        assert_eq!(joined.word(), first.word());
        assert_eq!(
            joined.to_vec().expect("joined proper list"),
            vec![Value::Integer(1), Value::Integer(2)]
        );
        // The last argument is stored as it is, list or not.
        let dotted = nconc(&[Value::list([Value::Integer(1)]), Value::Integer(2)]).expect("dotted");
        assert_eq!(dotted.cons_values().expect("cons").1, Value::Integer(2));
        assert_eq!(
            nconc(&[Value::Nil, Value::Integer(5)]).expect("atom"),
            Value::Integer(5)
        );
        assert_eq!(nconc(&[]).expect("no arguments"), Value::Nil);

        // An argument before the last must be a cons; the cons before it
        // already holds it when CHECK_CONS signals.
        let head = Value::list([Value::Integer(1)]);
        let error = nconc(&[head, Value::Integer(2), Value::list([Value::Integer(3)])])
            .expect_err("a middle atom");
        assert_eq!(error.condition_type(), "wrong-type-argument");
        assert_eq!(head.cons_values().expect("head").1, Value::Integer(2));

        let cycle = Value::cons(Value::symbol("cycle"), Value::Nil);
        cycle.set_cdr(cycle).expect("create self cycle");
        let error = nconc(&[cycle, Value::Nil]).expect_err("a circular argument");
        assert_eq!(error.condition_type(), "circular-list");
    }

    #[test]
    fn native_nreverse_follows_fns_c_list_branch() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        let head = Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3)]);
        let second = head.cons_values().expect("first cell").1;
        let third = second.cons_values().expect("second cell").1;
        let reversed = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_nreverse as *const c_void,
                NativeCallingConvention::Fixed,
                std::slice::from_ref(&head),
            )
            .expect("proper list");
        assert_eq!(reversed.cons_id(), third.cons_id());
        assert_eq!(
            reversed.to_vec().expect("reversed proper list"),
            vec![Value::Integer(3), Value::Integer(2), Value::Integer(1)]
        );
        assert_eq!(
            head.to_vec().expect("original head is now the final cell"),
            vec![Value::Integer(1)]
        );

        let improper = Value::cons(Value::Integer(1), Value::Integer(2));
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_nreverse as *const c_void,
                NativeCallingConvention::Fixed,
                std::slice::from_ref(&improper),
            )
            .expect_err("improper list");
        assert_eq!(error.condition_type(), "wrong-type-argument");
        assert_eq!(
            improper
                .cons_values()
                .expect("improper head remains a cons")
                .1,
            Value::Nil,
            "GNU checks the improper tail only after reversing the first cell"
        );

        let cycle = Value::cons(Value::symbol("cycle"), Value::Nil);
        cycle.set_cdr(cycle).expect("create self cycle");
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_nreverse as *const c_void,
                NativeCallingConvention::Fixed,
                &[cycle],
            )
            .expect_err("circular list");
        assert_eq!(error.condition_type(), "circular-list");

        let vector = Value::vector([Value::Integer(1), Value::Integer(2), Value::Integer(3)]);
        let reversed = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_nreverse as *const c_void,
                NativeCallingConvention::Fixed,
                std::slice::from_ref(&vector),
            )
            .expect("vector fallback");
        assert_eq!(reversed.cons_id(), vector.cons_id());
        assert_eq!(
            crate::lisp::primitives::vector_items(&vector).expect("mutated vector"),
            vec![Value::Integer(3), Value::Integer(2), Value::Integer(1)]
        );
    }

    #[test]
    fn native_length_uses_fns_c_list_traversal() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let invoke = |runtime: &mut NativeRuntime,
                      interpreter: &mut Interpreter,
                      environment: &mut Env,
                      value: Value| {
            runtime.invoke(
                interpreter,
                environment,
                call_length as *const c_void,
                NativeCallingConvention::Fixed,
                &[value],
            )
        };

        assert_eq!(
            invoke(&mut runtime, &mut interpreter, &mut environment, Value::Nil,)
                .expect("nil length"),
            Value::Integer(0)
        );
        assert_eq!(
            invoke(
                &mut runtime,
                &mut interpreter,
                &mut environment,
                Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3)]),
            )
            .expect("proper list length"),
            Value::Integer(3)
        );

        let vector = Value::vector([Value::Integer(1), Value::Integer(2)]);
        assert_eq!(
            invoke(&mut runtime, &mut interpreter, &mut environment, vector,)
                .expect("vector fallback"),
            Value::Integer(2)
        );

        let improper = Value::cons(Value::Integer(1), Value::Integer(2));
        let error = invoke(&mut runtime, &mut interpreter, &mut environment, improper)
            .expect_err("improper list");
        assert_eq!(error.condition_type(), "wrong-type-argument");

        let cycle = Value::cons(Value::symbol("cycle"), Value::Nil);
        cycle.set_cdr(cycle).expect("create self cycle");
        let error = invoke(&mut runtime, &mut interpreter, &mut environment, cycle)
            .expect_err("circular list");
        assert_eq!(error.condition_type(), "circular-list");
    }

    #[test]
    fn native_plist_member_follows_fns_c_pair_traversal() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let invoke = |runtime: &mut NativeRuntime,
                      interpreter: &mut Interpreter,
                      environment: &mut Env,
                      arguments: &[Value]| {
            runtime.invoke(
                interpreter,
                environment,
                call_plist_member as *const c_void,
                NativeCallingConvention::Fixed,
                arguments,
            )
        };

        let plist = Value::list([
            Value::symbol("a"),
            Value::Integer(1),
            Value::symbol("b"),
            Value::Integer(2),
        ]);
        let expected_tail = plist
            .cons_values()
            .expect("a property cell")
            .1
            .cons_values()
            .expect("a value cell")
            .1;
        let found = invoke(
            &mut runtime,
            &mut interpreter,
            &mut environment,
            &[plist, Value::symbol("b"), Value::Nil],
        )
        .expect("existing property");
        assert_eq!(found.cons_id(), expected_tail.cons_id());
        assert_eq!(
            invoke(
                &mut runtime,
                &mut interpreter,
                &mut environment,
                &[plist, Value::symbol("missing"), Value::Nil],
            )
            .expect("missing property"),
            Value::Nil
        );

        let strings = Value::list([Value::string("a"), Value::Integer(1)]);
        let found = invoke(
            &mut runtime,
            &mut interpreter,
            &mut environment,
            &[
                strings,
                Value::string("a"),
                Value::BuiltinFunc("equal".into()),
            ],
        )
        .expect("custom predicate");
        assert_eq!(found.cons_id(), strings.cons_id());

        let improper = Value::cons(
            Value::symbol("a"),
            Value::cons(Value::Integer(1), Value::symbol("tail")),
        );
        let error = invoke(
            &mut runtime,
            &mut interpreter,
            &mut environment,
            &[improper, Value::symbol("missing"), Value::Nil],
        )
        .expect_err("improper plist");
        assert_eq!(error.condition_type(), "wrong-type-argument");

        let property = Value::cons(Value::symbol("a"), Value::Nil);
        let value = Value::cons(Value::Integer(1), property);
        property.set_cdr(value).expect("create plist cycle");
        let error = invoke(
            &mut runtime,
            &mut interpreter,
            &mut environment,
            &[property, Value::symbol("missing"), Value::Nil],
        )
        .expect_err("circular plist");
        assert_eq!(error.condition_type(), "circular-list");
    }

    #[test]
    fn runtime_layout_matches_the_generated_handler_and_thread_types() {
        assert_eq!(
            std::mem::size_of::<NativeCons>(),
            2 * std::mem::size_of::<NativeWord>()
        );
        assert_eq!(std::mem::size_of::<NativeHandler>(), HANDLER_SIZE);
        assert_eq!(std::mem::size_of::<NativeThreadState>(), THREAD_STATE_SIZE);
        assert!(HANDLER_VALUE_OFFSET + std::mem::size_of::<NativeWord>() <= HANDLER_NEXT_OFFSET);
        const { assert!(HANDLER_JMP_OFFSET < HANDLER_SIZE) };

        // GNU's own words lie before the jump buffer, Emaxx's after it.
        const {
            assert!(HANDLER_NEXTFREE_OFFSET + 8 <= HANDLER_JMP_OFFSET);
            assert!(HANDLER_LISP_EVAL_DEPTH_OFFSET >= HANDLER_JMP_OFFSET + SYS_JMP_BUF_SIZE);
        };
        // struct handler's f_lisp_eval_depth and pdlcount on the pinned
        // x86-64 reference build.
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        assert_eq!(
            (HANDLER_LISP_EVAL_DEPTH_OFFSET, HANDLER_PDLCOUNT_OFFSET),
            (264, 272)
        );

        let mut records = HandlerRecords {
            first: std::ptr::null_mut(),
        };
        // SAFETY: the records are this test's; none is on a list.
        let handler = unsafe { records.record_above(std::ptr::null_mut()) };
        unsafe { NativeHandler::set_value(handler, 0x1234) };
        let stored = unsafe {
            handler
                .cast::<u8>()
                .add(HANDLER_VALUE_OFFSET)
                .cast::<NativeWord>()
                .read_unaligned()
        };
        assert_eq!(stored, 0x1234);
        assert_eq!(
            unsafe { records.record_above(std::ptr::null_mut()) },
            handler
        );
    }

    #[test]
    fn a_fixed_call_passes_nil_for_the_arguments_it_omits() {
        // funcall_subr pads a call to a fixed-arity entry with nil up to
        // its maximum: an optional argument the caller omits reads as nil,
        // whatever the slots held before.
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut call = |arguments: &[Value]| {
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    rest_arguments_are_nil as *const c_void,
                    NativeCallingConvention::Fixed,
                    arguments,
                )
                .expect("ordinary native return")
        };
        // Each call with all eight non-nil leaves its words where the next
        // call's record goes.
        let eight = [Value::Integer(1); 8];
        let mut shorter = [Value::Nil; 8];
        shorter[0] = Value::Integer(1);
        for count in 1..=8 {
            assert_eq!(call(&eight), Value::Nil);
            assert_eq!(call(&shorter[..count]), Value::T, "{count} arguments");
        }
    }

    #[test]
    fn native_call_trampoline_returns_values_and_lisp_errors_through_rust() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    add_one_fixnum as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::Integer(41)],
                )
                .expect("ordinary native return"),
            Value::Integer(42)
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                raise_wrong_type as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("integerp"), Value::T],
            )
            .expect_err("native helper error should return through the call boundary");
        assert_eq!(error.condition_type(), "wrong-type-argument");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("wrong-type-argument lost its Lisp condition data");
        };
        assert_eq!(
            data.to_vec().expect("proper condition data"),
            vec![
                Value::symbol("wrong-type-argument"),
                Value::symbol("integerp"),
                Value::T,
            ]
        );
    }

    #[test]
    fn native_shell_transfer_preserves_heap_and_keeps_call_frames_local() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut first = NativeRuntime::default();
        let mut second = NativeRuntime::default();
        let value = Value::list([Value::Integer(7)]);
        let word = first.heap.encode(&value).expect("encode shared cons");
        let payload = std::ptr::from_ref(&*first);
        let relocation = first.current_thread_relocation();
        let mut invocation = NativeInvocation::new(add_one_fixnum as *const c_void);
        let frame = first.new_call_frame(invocation.jump_buffer(), &interpreter);
        first.begin_call(&frame);
        let first_frame = std::ptr::from_ref(&frame);
        let first_thread = first.thread.as_ptr();
        let second_thread = second.thread.as_ptr();
        assert_ne!(first_thread, second_thread);

        let heap = first.heap_pointer();
        second.shared = first.shared.take();
        assert!(first.shared.is_none());
        // The owner's move is no move of the allocation: the place the
        // active call publishes is the second shell's now.
        assert!(std::ptr::eq(heap, second.heap_pointer()));
        assert!(std::ptr::eq(heap, &raw const second.heap));
        assert_eq!(
            first.call_frames().count(),
            1,
            "the original native frame stays local"
        );
        assert!(second.call.is_null());
        assert_eq!(std::ptr::from_ref(&*second), payload);
        assert_eq!(second.current_thread_relocation(), relocation);
        assert_eq!(
            second
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    add_one_fixnum as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::Integer(41)],
                )
                .expect("call using the same heap from a distinct native shell"),
            Value::Integer(42),
        );
        assert_eq!(*second.thread_pointer, second_thread);
        assert!(second.call.is_null());
        assert_eq!(second.heap.encode(&value).expect("same object"), word);
        let decoded = second
            .heap
            .decode(word)
            .expect("original word is still live");
        assert!(crate::lisp::primitives::values_eq_in_env(
            &interpreter,
            &decoded,
            &value,
            &environment,
        ));

        first.shared = second.shared.take();
        first.activate_thread();
        assert_eq!(first.current_thread_relocation(), relocation);
        assert_eq!(*first.thread_pointer, first_thread);
        assert_eq!(first.call, first_frame);
        assert_eq!(
            first.current_call().map(|call| call.escape_buffer),
            Some(invocation.jump_buffer())
        );
        first
            .finish_call(&mut interpreter, &frame)
            .expect("finish original frame");
        assert_eq!(first.heap.native_call_depth, 0);
        assert!(first.call.is_null());
    }

    #[test]
    fn native_keymap_arguments_are_lists_and_direct_mutation_updates_rust_lookup_state() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let keymap = crate::lisp::primitives::make_runtime_keymap(&mut interpreter, Value::Nil);
        let definition = Value::symbol("describe-chinese-environment-map");
        let tail = Value::list([Value::cons(Value::symbol("Chinese"), definition)]);

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    replace_cons_cdr as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[keymap, tail],
                )
                .expect("native keymap mutation"),
            Value::T
        );

        assert!(matches!(keymap.kind(), Kind::Cons(_)));
        // Both internal readers and Lisp lookup see the actual native store.
        let bindings = crate::lisp::primitives::keymap_direct_bindings(&interpreter, &keymap)
            .expect("direct reader sees the native store");
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].1, definition);
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "lookup-key",
                &[keymap, Value::vector([Value::symbol("Chinese")])],
                &mut environment,
            )
            .expect("ordinary keymap lookup after native mutation"),
            definition
        );
        // Reading a keymap must preserve its spine and binding pair identity.
        assert!(keymap.cdr().expect("actual tail").eq_value(tail));
        let entry = tail.car().expect("actual binding");
        assert_eq!(entry.car().expect("event"), Value::symbol("Chinese"));
        assert_eq!(entry.cdr().expect("definition"), definition);
        assert!(tail.cdr().expect("one binding").is_nil());
    }

    #[test]
    fn native_vector_arguments_use_gnu_vectorlike_tag_not_internal_cons_storage() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let vector = Value::vector([Value::Integer(1), Value::Integer(2)]);

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    vectorlike_tag_p as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[vector],
                )
                .expect("native vector tag"),
            Value::T
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    vectorlike_tag_p as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::list([Value::Integer(1), Value::Integer(2)])],
                )
                .expect("native cons tag"),
            Value::Nil
        );
    }

    #[test]
    fn native_assq_preserves_uninterned_lexical_binding_identity() {
        // eval.c:Flet/FletX retain VAR itself in the lexical binding cons.
        // The closure filter in unchanged cconv.el then uses fns.c:Fassq:
        // neither boundary may recreate an uninterned symbol from its name.
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let first = SymbolName::make_symbol(Value::string("temporary"));
        let second = SymbolName::make_symbol(Value::string("temporary"));
        let symbols_before = crate::lisp::types::census_live_uninterned_symbols();
        // Flet's environment: the closure's slot two is this alist itself.
        let public = *crate::lisp::types::EnvFrame::bindings(
            [(first, Value::Integer(7)), (second, Value::Integer(8))],
            &Value::Nil,
        )
        .environment();
        let sibling = public;
        assert_eq!(
            crate::lisp::types::census_live_uninterned_symbols(),
            symbols_before
        );

        for (symbol, expected, position) in [(first, 7, 1), (second, 8, 0)] {
            let entry = public.to_vec().expect("lexical alist")[position];
            let Kind::Symbol(key) = entry.car().expect("binding symbol").kind() else {
                panic!("lexical binding lost its symbol");
            };
            assert_eq!(key.identity_ptr(), symbol.identity_ptr());
            for alist in [&public, &sibling] {
                let result = runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_assq as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::Symbol(symbol), *alist],
                    )
                    .expect("native assq on captured binding");
                let (Kind::Cons(result), Kind::Cons(expected_entry)) =
                    (result.kind(), entry.kind())
                else {
                    panic!("native assq lost the captured binding");
                };
                assert!(SharedCons::ptr_eq(&result, &expected_entry));
                assert_eq!(result.cdr.get(), Value::Integer(expected));
            }
            // Adversarial control: a different `make-symbol' of the same
            // visible name is a different object, and native assq must not
            // find it by comparing visible names.
            let other = SymbolName::make_symbol(Value::string("temporary"));
            assert_ne!(symbol.identity_ptr(), other.identity_ptr());
            assert_eq!(other.lisp_name(), symbol.lisp_name());
            let wrong_alist =
                Value::list([Value::cons(Value::Symbol(other), Value::Integer(expected))]);
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_assq as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::Symbol(symbol), wrong_alist],
                    )
                    .expect("native assq rejects a different symbol object"),
                Value::Nil,
            );
        }
    }

    #[test]
    fn native_assq_uses_the_fns_c_cons_walk() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let match_entry = Value::cons(Value::symbol("match"), Value::Integer(7));
        let alist = Value::list([
            Value::Integer(1),
            Value::cons(Value::symbol("other"), Value::Integer(3)),
            match_entry,
        ]);

        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_assq as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("match"), alist],
            )
            .expect("native assq");
        let (Kind::Cons(result), Kind::Cons(expected)) = (result.kind(), match_entry.kind()) else {
            panic!("assq did not return the matching alist cell");
        };
        assert!(SharedCons::ptr_eq(&result, &expected));
    }

    #[test]
    fn direct_word_subrs_use_the_gnu_c_fast_and_error_paths() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let pair = Value::cons(Value::Integer(7), Value::Integer(8));
        let shared_string = Value::string("same");
        let other_string = Value::string("same");

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_consp as *const c_void,
                    NativeCallingConvention::Fixed,
                    std::slice::from_ref(&pair),
                )
                .expect("consp on a cons"),
            Value::T
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_car as *const c_void,
                    NativeCallingConvention::Fixed,
                    std::slice::from_ref(&pair),
                )
                .expect("car on a cons"),
            Value::Integer(7)
        );
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                direct_native_car as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::Integer(7)],
            )
            .expect_err("car of an integer signals");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                Value::Integer(7),
            ])
        );

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[shared_string, shared_string],
                )
                .expect("eq on one string object"),
            Value::T
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[other_string, Value::string("same")],
                )
                .expect("eq on distinct strings"),
            Value::Nil
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eql as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::float(f64::NAN), Value::float(f64::NAN)],
                )
                .expect("eql on equal NaN representations"),
            Value::T
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eql as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::float(0.0), Value::float(-0.0)],
                )
                .expect("eql distinguishes float sign bits"),
            Value::Nil
        );

        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::T);
        let positioned = Value::positioned_symbol(Value::symbol("positioned"), Value::Integer(7));
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("positioned"), positioned],
                )
                .expect("eq strips a symbol position while enabled"),
            Value::T
        );
    }

    #[test]
    fn native_arithmetic_follows_data_c_fixnum_and_fallback_paths() {
        // data.c:Fplus/Fminus/arith_driver: all arities, immediate results,
        // promotion, existing bignums and floats use the installed MANY ABI.
        // The separate native-binary-arithmetic GNU fixture checks 108 actual
        // native results and condition values, plus marker coercion and GC.
        let cases = [
            ("+", vec![], Value::Integer(0)),
            ("-", vec![], Value::Integer(0)),
            ("+", vec![Value::Integer(17)], Value::Integer(17)),
            ("-", vec![Value::Integer(17)], Value::Integer(-17)),
            (
                "+",
                vec![
                    Value::Integer(MOST_NEGATIVE_FIXNUM),
                    Value::Integer(MOST_POSITIVE_FIXNUM),
                ],
                Value::Integer(-1),
            ),
            (
                "+",
                vec![Value::Integer(MOST_POSITIVE_FIXNUM), Value::Integer(1)],
                Value::Integer(2_305_843_009_213_693_952),
            ),
            (
                "-",
                vec![Value::Integer(MOST_NEGATIVE_FIXNUM), Value::Integer(1)],
                Value::Integer(-2_305_843_009_213_693_953),
            ),
            (
                "+",
                vec![
                    Value::Integer(2_305_843_009_213_693_952),
                    Value::Integer(MOST_NEGATIVE_FIXNUM),
                ],
                Value::Integer(0),
            ),
            (
                "+",
                vec![Value::Integer(31), Value::Integer(-7), Value::Integer(13)],
                Value::Integer(37),
            ),
            (
                "-",
                vec![Value::Integer(31), Value::Integer(-7), Value::Integer(13)],
                Value::Integer(25),
            ),
            (
                "+",
                vec![Value::float(1.25), Value::Integer(2)],
                Value::float(3.25),
            ),
            (
                "-",
                vec![Value::float(3.5), Value::float(1.25)],
                Value::float(2.25),
            ),
        ];
        let mut roots = crate::lisp::alloc::RootedVec::new();
        for (_, arguments, expected) in &cases {
            for argument in arguments {
                roots.push(*argument);
            }
            roots.push(*expected);
        }
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        for (name, arguments, expected) in cases {
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("arithmetic belongs to the native ABI");
            let actual = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    native_subr_address(index).cast_const(),
                    NativeCallingConvention::Many,
                    &arguments,
                )
                .expect("native arithmetic result");
            assert_eq!(actual, expected, "{name} {arguments:?}");
            assert_eq!(
                actual.word() & 3 == TAG_FIXNUM_LOW,
                expected.word() & 3 == TAG_FIXNUM_LOW
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
            assert!(runtime.call.is_null());
        }
        let invalid = Value::symbol("native-arithmetic-error");
        for name in ["+", "-"] {
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("arithmetic belongs to the native ABI");
            for arguments in [[invalid, Value::Integer(1)], [Value::Integer(1), invalid]] {
                let error = runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        native_subr_address(index).cast_const(),
                        NativeCallingConvention::Many,
                        &arguments,
                    )
                    .expect_err("invalid operands retain the general signaling path");
                assert_eq!(
                    crate::lisp::eval::error_condition_value(&error),
                    Value::list([
                        Value::symbol("wrong-type-argument"),
                        Value::symbol("number-or-marker-p"),
                        invalid,
                    ]),
                );
                assert_eq!(interpreter.backtrace_frames_len(), 0);
                assert_eq!(interpreter.lisp_eval_depth, 0);
                assert!(runtime.call.is_null());
            }
        }
    }

    #[test]
    fn native_numeric_comparisons_follow_data_c_fixnum_path() {
        let cases = [
            ("<", Value::Integer(1), Value::Integer(2), Value::T),
            ("<=", Value::Integer(2), Value::Integer(2), Value::T),
            ("=", Value::Integer(2), Value::Integer(3), Value::Nil),
            (">", Value::Integer(3), Value::Integer(2), Value::T),
            (">=", Value::Integer(2), Value::Integer(3), Value::Nil),
        ];
        for (name, left, right, expected) in cases {
            let mut interpreter = Interpreter::new();
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("numeric comparison belongs to the native ABI");
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        native_subr_address(index).cast_const(),
                        NativeCallingConvention::Many,
                        &[left, right],
                    )
                    .expect("compare two fixnums"),
                expected,
                "{name}"
            );
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let less = super::super::abi::native_subrs()
            .iter()
            .position(|subroutine| subroutine.name == "<")
            .expect("less-than belongs to the native ABI");
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    native_subr_address(less).cast_const(),
                    NativeCallingConvention::Many,
                    &[Value::float(1.0), Value::float(2.0)],
                )
                .expect("non-fixnums use data.c's general number path"),
            Value::T
        );
    }

    #[test]
    fn native_variable_subrs_answer_as_data_c_does() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut call = |function: *const c_void, arguments: &[Value]| {
            runtime.invoke(
                &mut interpreter,
                &mut environment,
                function,
                NativeCallingConvention::Fixed,
                arguments,
            )
        };
        let plain = Value::symbol("native-variable-plain");
        let void = Value::symbol("native-variable-void");
        let value = Value::list([Value::Integer(1), Value::symbol("two")]);
        // Fset_default of a void variable binds it, and the store teaches
        // the symbol its plain cell, which the predicates then read.
        for _ in 0..2 {
            assert_eq!(
                call(call_set_default as *const c_void, &[plain, value]).expect("set-default"),
                value
            );
            assert_eq!(
                call(call_default_value as *const c_void, &[plain]).expect("default-value"),
                value
            );
            for predicate in [
                call_boundp as *const c_void,
                call_default_boundp as *const c_void,
            ] {
                assert_eq!(call(predicate, &[plain]).expect("bound"), Value::T);
            }
            assert_eq!(
                call(call_local_variable_p as *const c_void, &[plain]).expect("local"),
                Value::Nil
            );
        }
        for predicate in [
            call_boundp as *const c_void,
            call_default_boundp as *const c_void,
        ] {
            assert_eq!(call(predicate, &[void]).expect("void"), Value::Nil);
        }
        let error = call(call_default_value as *const c_void, &[void])
            .expect_err("Fdefault_value signals for a void variable");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("default-value returned the wrong error: {error:?}");
        };
        assert_eq!(*data, Value::list([Value::symbol("void-variable"), void]));
        let error = call(call_set_default as *const c_void, &[Value::Nil, value])
            .expect_err("nil is a constant");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("set-default returned the wrong error: {error:?}");
        };
        assert_eq!(
            *data,
            Value::list([Value::symbol("setting-constant"), Value::Nil])
        );
        let error =
            call(call_boundp as *const c_void, &[Value::Integer(1)]).expect_err("CHECK_SYMBOL");
        let LispErrorKind::WrongTypeArgument(predicate, original) = error.kind() else {
            panic!("boundp returned the wrong error: {error:?}");
        };
        assert_eq!(
            (predicate.as_str(), *original),
            ("symbolp", Value::Integer(1))
        );
        // A buffer-local binding: the default stays the cell's, the current
        // buffer's binding is local.
        let buffer = interpreter.current_buffer_id();
        interpreter.set_buffer_local_value(buffer, "native-variable-plain", Value::symbol("here"));
        let mut call = |function: *const c_void, arguments: &[Value]| {
            runtime.invoke(
                &mut interpreter,
                &mut environment,
                function,
                NativeCallingConvention::Fixed,
                arguments,
            )
        };
        assert_eq!(
            call(call_local_variable_p as *const c_void, &[plain]).expect("local"),
            Value::T
        );
        assert_eq!(
            call(call_default_value as *const c_void, &[plain]).expect("default"),
            value
        );
        assert_eq!(
            call(call_boundp as *const c_void, &[plain]).expect("bound"),
            Value::T
        );
        let replacement = Value::symbol("replacement");
        assert_eq!(
            call(call_set_default as *const c_void, &[plain, replacement]).expect("set-default"),
            replacement
        );
        assert_eq!(
            call(call_default_value as *const c_void, &[plain]).expect("default"),
            replacement
        );
        assert_eq!(
            interpreter.buffer_local_binding(buffer, "native-variable-plain"),
            Some(Some(Value::symbol("here")))
        );
        // A variable bound only in the current buffer: Fboundp reads the
        // buffer's binding, Fdefault_boundp and Fdefault_value the void
        // default (GNU 30.2: t, nil, t and (void-variable SYMBOL)).
        let local_only = Value::symbol("native-variable-local-only");
        interpreter.set_buffer_local_value(buffer, "native-variable-local-only", Value::Integer(5));
        let mut call = |function: *const c_void, arguments: &[Value]| {
            runtime.invoke(
                &mut interpreter,
                &mut environment,
                function,
                NativeCallingConvention::Fixed,
                arguments,
            )
        };
        assert_eq!(
            call(call_boundp as *const c_void, &[local_only]).expect("bound here"),
            Value::T
        );
        assert_eq!(
            call(call_default_boundp as *const c_void, &[local_only]).expect("void default"),
            Value::Nil
        );
        assert_eq!(
            call(call_local_variable_p as *const c_void, &[local_only]).expect("local"),
            Value::T
        );
        let error = call(call_default_value as *const c_void, &[local_only])
            .expect_err("Fdefault_value signals for a void default");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("default-value returned the wrong error: {error:?}");
        };
        assert_eq!(
            *data,
            Value::list([Value::symbol("void-variable"), local_only])
        );
    }

    #[test]
    fn native_member_follows_the_fns_c_walks() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut member = |element: Value, list: Value| {
            runtime.invoke(
                &mut interpreter,
                &mut environment,
                call_member as *const c_void,
                NativeCallingConvention::Fixed,
                &[element, list],
            )
        };
        let pair = |car: Value, cdr: Value| Value::cons(car, cdr);
        let string = |text: &str| Value::string(text);
        // An eq-comparable ELT is Fmemq's walk; any other is Fequal's, a
        // cons of two atoms by its car and cdr.
        let symbols = Value::list([Value::symbol("a"), Value::symbol("b")]);
        let found = member(Value::symbol("b"), symbols).expect("member of a symbol");
        assert_eq!(found, Value::list([Value::symbol("b")]));
        let numbers = Value::list([Value::float(1.0), Value::Integer(1)]);
        assert_eq!(
            member(Value::Integer(1), numbers).expect("member of a fixnum"),
            Value::list([Value::Integer(1)])
        );
        let strings = Value::list([string("a"), string("b")]);
        assert_eq!(
            member(string("b"), strings).expect("member of a string"),
            Value::list([string("b")])
        );
        let pairs = Value::list([
            pair(Value::symbol("x"), Value::Integer(2)),
            pair(Value::float(1.0), Value::symbol("y")),
            pair(Value::symbol("x"), Value::Integer(1)),
            Value::symbol("z"),
        ]);
        assert_eq!(
            member(pair(Value::symbol("x"), Value::Integer(1)), pairs).expect("member of a pair"),
            Value::list([
                pair(Value::symbol("x"), Value::Integer(1)),
                Value::symbol("z")
            ])
        );
        let improper = pair(Value::symbol("a"), Value::symbol("b"));
        let error = member(pair(Value::symbol("q"), Value::Integer(1)), improper)
            .expect_err("FOR_EACH_TAIL rejects an improper list");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("member returned the wrong error: {error:?}");
        };
        assert_eq!(
            *data,
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                improper
            ])
        );
    }

    #[test]
    fn native_memq_uses_the_fns_c_cons_walk() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let matching_tail = Value::list([Value::symbol("match"), Value::Integer(9)]);
        let list = Value::cons(Value::Integer(1), matching_tail);

        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_memq as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("match"), list],
            )
            .expect("native memq");
        let (Kind::Cons(result), Kind::Cons(expected)) = (result.kind(), matching_tail.kind())
        else {
            panic!("memq did not return the matching list tail");
        };
        assert!(SharedCons::ptr_eq(&result, &expected));

        let improper = Value::cons(Value::Integer(1), Value::symbol("not-a-list"));
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_memq as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("not-a-list"), improper],
            )
            .expect_err("GNU memq rejects an improper list without testing its final atom");
        let LispErrorKind::SignalValue(data) = error.kind() else {
            panic!("memq returned the wrong error: {error:?}");
        };
        assert_eq!(
            *data,
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                improper,
            ])
        );
    }

    #[test]
    fn native_list_is_the_alloc_c_reverse_cons_loop() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_list3 as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::Integer(1), Value::symbol("two"), Value::Integer(3)],
                )
                .expect("native list"),
            Value::list([Value::Integer(1), Value::symbol("two"), Value::Integer(3)])
        );
    }

    #[test]
    fn symbol_constant_native_booleans_keep_their_actual_cells() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let property = Value::symbol("native-boolean-identity");
        for (old, name) in [(Value::Nil, "nil"), (Value::T, "t")] {
            crate::lisp::primitives::call(
                &mut interpreter,
                "put",
                &[old, property, Value::Integer(79)],
                &mut environment,
            )
            .expect("property belongs to the original boolean");
            crate::lisp::primitives::call(&mut interpreter, "unintern", &[old], &mut environment)
                .expect("remove actual boolean from the obarray");
            let new = crate::lisp::primitives::call(
                &mut interpreter,
                "intern",
                &[Value::string(name)],
                &mut environment,
            )
            .expect("same-spelled replacement");
            assert!(!old.eq_value(new));
            crate::lisp::primitives::call(
                &mut interpreter,
                "set",
                &[new, Value::Integer(31)],
                &mut environment,
            )
            .expect("the replacement has an ordinary value cell");
            crate::lisp::primitives::call(
                &mut interpreter,
                "put",
                &[new, property, Value::Integer(53)],
                &mut environment,
            )
            .expect("the replacement has its own plist");
            for entry in [
                call_symbol_value as *const c_void,
                call_symbol_value_by_subr as *const c_void,
            ] {
                for (symbol, expected) in [(old, old), (new, Value::Integer(31))] {
                    assert_eq!(
                        runtime
                            .invoke(
                                &mut interpreter,
                                &mut environment,
                                entry,
                                NativeCallingConvention::Fixed,
                                &[symbol],
                            )
                            .expect("native symbol-value reads the actual object"),
                        expected
                    );
                }
            }
            for (symbol, expected) in [(old, 79), (new, 53)] {
                assert_eq!(
                    runtime
                        .invoke(
                            &mut interpreter,
                            &mut environment,
                            direct_native_get as *const c_void,
                            NativeCallingConvention::Fixed,
                            &[symbol, property],
                        )
                        .expect("native get reads the actual object's plist"),
                    Value::Integer(expected)
                );
            }
        }
    }

    #[test]
    fn native_symbol_value_errors_preserve_the_original_symbol() {
        // data.c:Fsymbol_value passes the original SYMBOL to xsignal1,
        // not the final alias target or a reconstructed bare symbol.
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        interpreter
            .set_variable_alias_symbol(
                &crate::lisp::types::SymbolName::intern_str("value-error-alias"),
                &crate::lisp::types::SymbolName::intern_str("value-error-target"),
            )
            .expect("alias to a void variable");
        interpreter
            .set_variable_alias_symbol(
                &crate::lisp::types::SymbolName::intern_str("value-error-target"),
                &crate::lisp::types::SymbolName::intern_str("value-error-final"),
            )
            .expect("extend the alias chain after its first link was installed");
        interpreter.set_global_binding_key(symbol_key!("symbols-with-pos-enabled"), Value::T);
        let uninterned = crate::lisp::primitives::call(
            &mut interpreter,
            "make-symbol",
            &[Value::string("value-error-uninterned")],
            &mut environment,
        )
        .expect("make an uninterned symbol");
        let positioned = crate::lisp::primitives::call(
            &mut interpreter,
            "position-symbol",
            &[Value::symbol("value-error-alias"), Value::Integer(42)],
            &mut environment,
        )
        .expect("position an alias to an unbound symbol");
        for original in [
            Value::symbol("value-error-plain"),
            Value::symbol("value-error-alias"),
            uninterned,
            positioned,
        ] {
            for target in [
                None,
                Some(call_symbol_value as *const c_void),
                Some(call_symbol_value_by_subr as *const c_void),
            ] {
                let error = if let Some(target) = target {
                    runtime.invoke(
                        &mut interpreter,
                        &mut environment,
                        target,
                        NativeCallingConvention::Fixed,
                        std::slice::from_ref(&original),
                    )
                } else {
                    crate::lisp::primitives::call(
                        &mut interpreter,
                        "symbol-value",
                        std::slice::from_ref(&original),
                        &mut environment,
                    )
                }
                .expect_err("symbol-value of a void variable");
                let condition = crate::lisp::eval::error_condition_value(&error)
                    .to_vec()
                    .expect("condition is a proper list");
                assert_eq!(condition.len(), 2);
                assert_eq!(condition[0], Value::symbol("void-variable"));
                match (condition[1].kind(), original.kind()) {
                    (Kind::Symbol(actual), Kind::Symbol(expected)) => assert_eq!(
                        actual.identity_ptr(),
                        expected.identity_ptr(),
                        "target={target:?}: report the exact original symbol, not its alias target"
                    ),
                    (Kind::SymbolWithPos(actual), Kind::SymbolWithPos(expected)) => assert!(
                        actual.ptr_eq(&expected),
                        "target={target:?}: retain the original positioned-symbol object"
                    ),
                    _ => panic!("condition lost the original symbol: {condition:?}"),
                }
                assert!(
                    error
                        .to_string()
                        .starts_with("Symbol's value as variable is void: ")
                );
            }
        }
    }

    #[test]
    fn native_symbol_value_checks_symbol_before_reading_the_cell() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let positioned = crate::lisp::primitives::call(
            &mut interpreter,
            "position-symbol",
            &[Value::symbol("value-error-unbound"), Value::Integer(42)],
            &mut environment,
        )
        .expect("position an unbound symbol");
        interpreter.set_global_binding_key(symbol_key!("symbols-with-pos-enabled"), Value::Nil);
        for invalid in [Value::Integer(7), positioned] {
            for target in [
                None,
                Some(call_symbol_value as *const c_void),
                Some(call_symbol_value_by_subr as *const c_void),
            ] {
                let error = if let Some(target) = target {
                    runtime.invoke(
                        &mut interpreter,
                        &mut environment,
                        target,
                        NativeCallingConvention::Fixed,
                        std::slice::from_ref(&invalid),
                    )
                } else {
                    crate::lisp::primitives::call(
                        &mut interpreter,
                        "symbol-value",
                        std::slice::from_ref(&invalid),
                        &mut environment,
                    )
                }
                .expect_err("CHECK_SYMBOL runs before reading the void value cell");
                assert_eq!(
                    crate::lisp::eval::error_condition_value(&error),
                    Value::list([
                        Value::symbol("wrong-type-argument"),
                        Value::symbol("symbolp"),
                        invalid,
                    ])
                );
            }
        }
    }

    #[test]
    fn native_symbol_value_and_type_of_follow_data_c() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let global = Value::list([Value::Integer(7), Value::symbol("payload")]);
        interpreter.set_global_binding("native-hot-global", global);
        Interpreter::push_bindings(
            &mut environment,
            vec![("native-hot-global".into(), Value::Integer(99))],
        );

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("native symbol-value"),
            global,
            "symbol-value reads the global value cell, not a lexical binding"
        );

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("cached native symbol-value"),
            global,
            "a cached native word retains the plain global value"
        );
        let replacement = Value::list([Value::Integer(8), Value::symbol("replacement")]);
        interpreter.set_global_binding("native-hot-global", replacement);
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("native symbol-value after set"),
            replacement,
            "changing the value cell invalidates its cached native word"
        );
        // The collector is inactive between native calls.  Give it a real
        // call/stack boundary and prove it swept an unreachable allocation;
        // simply calling begin_garbage_collection here was a no-op.
        let collections_before = crate::lisp::types::gcs_done();
        runtime.heap.begin_call();
        let stack_marker = 0;
        runtime
            .heap
            .set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let unreachable = make_hidden_cons(&mut runtime.heap);
        assert!(hidden_cons_is_live(&runtime.heap, unreachable));
        crate::lisp::alloc::clobber_stack();
        runtime.heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(!hidden_cons_is_live(&runtime.heap, unreachable));
        assert_ne!(
            crate::lisp::types::gcs_done(),
            collections_before,
            "collection must run the shared marker"
        );
        runtime
            .heap
            .finish_call()
            .expect("finish the collection boundary");
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("native symbol-value after collection"),
            replacement,
            "native GC cannot leave a cached word naming reclaimed storage"
        );
        interpreter.set_global_binding("native-hot-target", Value::Integer(91));
        interpreter
            .set_variable_alias_symbol(
                &crate::lisp::types::SymbolName::intern_str("native-hot-global"),
                &crate::lisp::types::SymbolName::intern_str("native-hot-target"),
            )
            .expect("install variable alias");
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("native symbol-value after aliasing"),
            Value::Integer(91),
            "redirecting a symbol invalidates its plain-value cache"
        );
        assert!(interpreter.remove_variable_alias("native-hot-global"));
        let buffer_id = interpreter.current_buffer_id();
        interpreter.set_buffer_local_value(buffer_id, "native-hot-global", Value::symbol("local"));
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_symbol_value as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-hot-global")],
                )
                .expect("native symbol-value after localization"),
            Value::symbol("local"),
            "localizing a symbol invalidates its plain-value cache"
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_symbol_value as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("native-hot-unbound")],
            )
            .expect_err("symbol-value of an unbound symbol signals");
        assert_eq!(error.condition_type(), "void-variable");

        for (value, expected) in [
            (Value::Nil, Value::symbol("symbol")),
            (Value::symbol("sample"), Value::symbol("symbol")),
            (Value::Integer(7), Value::symbol("integer")),
            (Value::float(1.5), Value::symbol("float")),
            (Value::string("sample"), Value::symbol("string")),
            (
                Value::list([Value::Integer(1), Value::Integer(2)]),
                Value::symbol("cons"),
            ),
            (
                Value::vector([Value::Integer(1), Value::Integer(2)]),
                Value::symbol("vector"),
            ),
        ] {
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_type_of as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[value],
                    )
                    .expect("native type-of"),
                expected
            );
        }
    }

    #[test]
    fn native_type_of_leaves_old_struct_policy_to_elisp_advice() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let tag = "cl-struct-type-boundary-probe";
        interpreter.set_global_binding_key(cached_symbol!("cl-old-struct-compat-mode"), Value::T);
        interpreter.put_symbol_property("type-boundary-probe", "cl--class", Value::T);
        interpreter.set_function_binding(tag, Some(Value::symbol(":quick-object-witness-check")));
        let vector = Value::vector(vec![Value::symbol(tag)]);
        // Setting a mode variable does not install its Lisp advice. Even
        // when advised, the original C subr still answers from the type tag.
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "type-of",
                std::slice::from_ref(&vector),
                &mut environment,
            )
            .expect("ordinary original type-of subr"),
            Value::symbol("vector")
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_type_of as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[vector],
                )
                .expect("native original type-of subr"),
            Value::symbol("vector")
        );
    }

    #[test]
    fn native_cl_type_of_uses_object_tags_not_fixnum_variable_cells() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let record = interpreter.create_record("type-boundary-probe", vec![Value::Nil]);
        // Internal negative control, not a claim that Lisp may set these
        // constants. Fcl_type_of must not read their Lisp value cells at all.
        interpreter.set_global_binding_key(cached_symbol!("most-positive-fixnum"), Value::Nil);
        interpreter.set_global_binding_key(cached_symbol!("most-negative-fixnum"), Value::Nil);
        for (value, expected) in [
            (Value::Nil, "null"),
            (Value::T, "boolean"),
            (Value::symbol("type-boundary-probe"), "symbol"),
            (Value::vector(vec![Value::Integer(1)]), "vector"),
            (record, "type-boundary-probe"),
            (Value::Integer(MOST_NEGATIVE_FIXNUM), "fixnum"),
            (Value::Integer(MOST_POSITIVE_FIXNUM), "fixnum"),
            (Value::Integer(MOST_NEGATIVE_FIXNUM - 1), "bignum"),
            (Value::Integer(MOST_POSITIVE_FIXNUM + 1), "bignum"),
            // An allocated bignum's subtype is not determined by its value.
            (
                Value::BigInteger(num_bigint::BigInt::from(1).into()),
                "bignum",
            ),
        ] {
            let expected = Value::symbol(expected);
            assert_eq!(
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "cl-type-of",
                    std::slice::from_ref(&value),
                    &mut environment,
                )
                .expect("ordinary cl-type-of subr"),
                expected
            );
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_cl_type_of_by_subr as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[value],
                    )
                    .expect("native cl-type-of subr"),
                expected
            );
        }
    }

    fn check_native_eq_position_flag_binding(initial: Value, bound: Value) {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let flag = Value::symbol("symbols-with-pos-enabled");
        let bare = Value::symbol("eq-position-probe");
        let positioned = crate::lisp::primitives::call(
            &mut interpreter,
            "position-symbol",
            &[bare, Value::Integer(19)],
            &mut environment,
        )
        .expect("allocate a positioned symbol through the ordinary primitive");
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", initial);
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                eq_across_position_flag_binding as *const c_void,
                NativeCallingConvention::Fixed,
                &[flag, bound, bare, positioned],
            )
            .expect("bind and restore the flag inside one native call");
        assert_eq!(result, Value::list([initial, bound, initial]));
        assert_eq!(
            interpreter
                .symbol_value_cell("symbols-with-pos-enabled")
                .expect("restored flag remains bound"),
            initial
        );
    }

    #[test]
    fn native_eq_observes_position_flag_enabled_inside_native_call() {
        check_native_eq_position_flag_binding(Value::Nil, Value::T);
    }

    #[test]
    fn native_eq_observes_position_flag_disabled_inside_native_call() {
        check_native_eq_position_flag_binding(Value::T, Value::Nil);
    }

    #[test]
    fn native_eq_observes_position_flag_set_inside_native_call() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let flag = Value::symbol("symbols-with-pos-enabled");
        let bare = Value::symbol("eq-position-probe");
        let positioned = crate::lisp::primitives::call(
            &mut interpreter,
            "position-symbol",
            &[bare, Value::Integer(19)],
            &mut environment,
        )
        .expect("allocate the positioned symbol for the Fset control");
        for (initial, next) in [(Value::Nil, Value::T), (Value::T, Value::Nil)] {
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", initial);
            let result = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    set_position_flag_then_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[flag, next, bare, positioned],
                )
                .expect("Fset changes the live C flag without another native invocation");
            assert_eq!(result, next);
            assert_eq!(
                interpreter
                    .symbol_value_cell("symbols-with-pos-enabled")
                    .expect("the native Fset leaves the flag bound"),
                next
            );
        }
    }

    #[test]
    fn native_and_ordinary_position_flag_readers_ignore_lexical_and_detached_cells() {
        for (initial, opposite) in [(Value::Nil, Value::T), (Value::T, Value::Nil)] {
            let mut interpreter = Interpreter::new();
            // An explicit lexical alist is not GNU's C slot. Real dynamic
            // bindings are exercised by the specbind controls above.
            let mut environment =
                crate::lisp::types::Env::from_vec(vec![crate::lisp::types::EnvFrame::bindings(
                    [("symbols-with-pos-enabled".into(), opposite)],
                    &Value::Nil,
                )]);
            let mut runtime = NativeRuntime::default();
            let bare = Value::symbol("eq-position-probe");
            let positioned = crate::lisp::primitives::call(
                &mut interpreter,
                "position-symbol",
                &[bare, Value::Integer(19)],
                &mut environment,
            )
            .expect("allocate the positioned symbol for the detachment control");
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", initial);
            for detached in [false, true] {
                if detached {
                    crate::lisp::primitives::call(
                        &mut interpreter,
                        "makunbound",
                        &[Value::symbol("symbols-with-pos-enabled")],
                        &mut environment,
                    )
                    .expect("detach the symbol without changing its C boolean");
                    interpreter.set_symbol_value_cell("symbols-with-pos-enabled", opposite);
                    assert_eq!(
                        interpreter
                            .symbol_value_cell("symbols-with-pos-enabled")
                            .expect("the detached symbol now has a plain value"),
                        opposite
                    );
                }
                for name in ["eq", "eql"] {
                    assert_eq!(
                        crate::lisp::primitives::call(
                            &mut interpreter,
                            name,
                            &[bare, positioned],
                            &mut environment,
                        )
                        .expect("ordinary equality reads the live C flag"),
                        initial,
                        "{name} reads the C slot, detached={detached}",
                    );
                }
                for function in [
                    direct_native_eq as *const c_void,
                    direct_native_eql as *const c_void,
                    call_eq_by_subr as *const c_void,
                ] {
                    assert_eq!(
                        runtime
                            .invoke(
                                &mut interpreter,
                                &mut environment,
                                function,
                                NativeCallingConvention::Fixed,
                                &[bare, positioned],
                            )
                            .expect("native equality reads the live C flag"),
                        initial,
                        "native predicate reads the C slot, detached={detached}",
                    );
                }
            }
        }
    }

    #[test]
    fn native_eq_does_not_materialize_unrelated_cons_fields() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter.set_symbol_value_cell("symbols-with-pos-enabled", Value::T);
        let record = interpreter.create_record("eq-word-probe", vec![Value::Integer(7)]);
        for object in [Value::vector(Vec::new()), record] {
            for reverse in [Value::Nil, Value::T] {
                let mut runtime = NativeRuntime::default();
                assert_eq!(
                    runtime
                        .invoke(
                            &mut interpreter,
                            &mut environment,
                            eq_native_cons_and_object as *const c_void,
                            NativeCallingConvention::Fixed,
                            &[object, reverse],
                        )
                        .expect("GNU EQ compares distinct object identities"),
                    Value::Nil
                );
                assert_eq!(runtime.heap.native_call_depth, 0);
            }
        }
    }

    #[test]
    fn native_and_ordinary_eq_preserve_allocated_bignum_identity() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let number: num_bigint::BigInt = num_bigint::BigInt::from(MOST_POSITIVE_FIXNUM) + 1;
        let left = Value::BigInteger(number.clone().into());
        let right = Value::BigInteger(number.into());
        for positions_enabled in [Value::T, Value::Nil] {
            interpreter.set_symbol_value_cell("symbols-with-pos-enabled", positions_enabled);
            let arguments = [left, right];
            let ordinary =
                crate::lisp::primitives::call(&mut interpreter, "eq", &arguments, &mut environment)
                    .expect("ordinary eq on distinct bignums");
            let native = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    direct_native_eq as *const c_void,
                    NativeCallingConvention::Fixed,
                    &arguments,
                )
                .expect("native eq on distinct bignums");
            assert_eq!((ordinary, native), (Value::Nil, Value::Nil));
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        direct_native_eq as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[left, left],
                    )
                    .expect("copies retain the same bignum object"),
                Value::T
            );
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        direct_native_eql as *const c_void,
                        NativeCallingConvention::Fixed,
                        &arguments,
                    )
                    .expect("fns.c:Feql still compares bignum numeric values"),
                Value::T
            );
        }
    }

    #[test]
    fn native_eq_unwraps_only_positioned_symbols_and_preserves_identity() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let uninterned = crate::lisp::primitives::call(
            &mut interpreter,
            "make-symbol",
            &[Value::string("eq-position-probe")],
            &mut environment,
        )
        .expect("allocate an uninterned symbol");
        for bare in [
            Value::Nil,
            Value::T,
            Value::symbol("integer"),
            Value::symbol("eq-position-probe"),
            uninterned,
        ] {
            let positions = [0, 19].map(|position| {
                crate::lisp::primitives::call(
                    &mut interpreter,
                    "position-symbol",
                    &[bare, Value::Integer(position)],
                    &mut environment,
                )
                .expect("data.c:Fposition_symbol")
            });
            let mut runtime = NativeRuntime::default();
            for enabled in [Value::T, Value::Nil] {
                interpreter.set_symbol_value_cell("symbols-with-pos-enabled", enabled);
                for (left, right, expected) in [
                    (positions[0], bare, enabled),
                    (bare, positions[0], enabled),
                    (positions[0], positions[1], enabled),
                    (positions[0], positions[0], Value::T),
                    (positions[0], Value::vector(Vec::new()), Value::Nil),
                    (positions[0], Value::symbol("different"), Value::Nil),
                ] {
                    for function in [
                        direct_native_eq as *const c_void,
                        call_eq_by_subr as *const c_void,
                    ] {
                        assert_eq!(
                            runtime
                                .invoke(
                                    &mut interpreter,
                                    &mut environment,
                                    function,
                                    NativeCallingConvention::Fixed,
                                    &[left, right],
                                )
                                .expect("native EQ follows lisp.h positioned-symbol identity"),
                            expected,
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn native_funcall_dispatches_builtin_on_the_word_abi() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    cons_then_funcall_car as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("car"), Value::Integer(37)],
                )
                .expect("funcall of a builtin subr"),
            Value::Integer(37)
        );
        assert_eq!(runtime.heap.native_call_depth, 0);
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
    }

    #[test]
    fn native_funcall_honors_gnu_debug_on_exit_frame_flag() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let previous_debugger = interpreter
            .symbol_value_cell("debugger")
            .expect("the debugger variable has a default value");
        interpreter
            .set_global_binding_key(symbol_key!("debugger"), Value::BuiltinFunc("list".into()));

        // (funcall 'backtrace-debug 0 t) marks its own frame, the native
        // Ffuncall's, which enters the debugger with (exit t) on its way
        // out: (list 'exit t), apply1's spread, is the call's value.
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_two as *const c_void,
                NativeCallingConvention::Fixed,
                &[
                    Value::symbol("backtrace-debug"),
                    Value::Integer(0),
                    Value::T,
                ],
            )
            .expect("backtrace-debug marks the active native Ffuncall frame");

        interpreter.set_global_binding_key(symbol_key!("debugger"), previous_debugger);
        assert_eq!(result, Value::list([Value::symbol("exit"), Value::T]));
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
    }

    #[test]
    fn native_funcall_dispatches_bytecode_like_eval_c() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        // GNU byte code for one mandatory argument: dup, add1, return.
        let function = Value::allocated_closure(&[
            Value::Integer(257),
            Value::StringObject(crate::lisp::types::StringObjectRef::from_unibyte(vec![
                0o211, 0o124, 0o207,
            ])),
            Value::vector([]),
            Value::Integer(3),
        ]);
        assert!(matches!(
            direct_funcall_target(&interpreter, &environment, &function),
            Some(DirectFuncallTarget::ByteCode { .. })
        ));

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_funcall_one as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[function, Value::Integer(41)],
                )
                .expect("funcall of a byte-code closure"),
            Value::Integer(42)
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);

        // alloc.c:Fmake_byte_code rejects the former Unicode fixture:
        // those three characters occupy five bytes, not three opcodes.
        assert_eq!(
            crate::lisp::bytecode::ByteCodeObject::from_slots(&[
                Value::Integer(257),
                Value::String(crate::lisp::types::SharedText::from_host_str(
                    "\u{89}\u{54}\u{87}"
                )),
                Value::vector([]),
                Value::Integer(3),
            ])
            .expect_err("GNU rejects Unicode text as byte-code storage"),
            crate::lisp::bytecode::ByteCodeError::NonUnibyteCode { char_index: 0 }
        );
    }

    #[test]
    fn native_funcall_of_byte_code_pops_its_frame_on_every_exit() {
        // eval.c:Ffuncall of a byte-code closure from native code:
        // funcall_lambda's arity test signals with the frame recorded,
        // and the frame and the depth leave with the call however it
        // ends.  GNU byte code for one mandatory argument: dup, add1,
        // return.
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let function = Value::allocated_closure(&[
            Value::Integer(257),
            Value::StringObject(crate::lisp::types::StringObjectRef::from_unibyte(vec![
                0o211, 0o124, 0o207,
            ])),
            Value::vector([]),
            Value::Integer(3),
        ]);
        let arity = Value::cons(Value::Integer(1), Value::Integer(1));
        for (callee, arguments, count) in [
            (call_funcall_zero as *const c_void, vec![function], 0),
            (
                call_funcall_two as *const c_void,
                vec![function, Value::Integer(1), Value::Integer(2)],
                2,
            ),
        ] {
            let error = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    callee,
                    NativeCallingConvention::Fixed,
                    &arguments,
                )
                .expect_err("funcall_lambda counts a byte-code function's arguments");
            assert_eq!(
                crate::lisp::eval::error_condition_value(&error),
                Value::list([
                    Value::symbol("wrong-number-of-arguments"),
                    arity,
                    Value::Integer(count),
                ])
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
        }
        for _ in 0..2 {
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_funcall_one as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[function, Value::Integer(9)],
                    )
                    .expect("funcall of a byte-code closure"),
                Value::Integer(10)
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
        }
    }

    #[test]
    fn native_funcall_falls_back_for_alias_lambda_and_invalid_function() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        interpreter.set_function_binding("native-funcall-alias", Some(Value::symbol("identity")));
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_funcall_one as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("native-funcall-alias"), Value::Integer(41)],
                )
                .expect("native funcall follows a symbol alias"),
            Value::Integer(41)
        );

        let lambda = Value::lambda(
            vec![SymbolName::from("value")],
            vec![Value::symbol("value")],
            Value::Nil,
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_funcall_one as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[lambda, Value::Integer(42)],
                )
                .expect("native funcall falls back to an interpreted lambda"),
            Value::Integer(42)
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_one as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::Integer(7), Value::Nil],
            )
            .expect_err("native funcall preserves invalid-function fallback");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([Value::symbol("invalid-function"), Value::Integer(7)])
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
    }

    #[test]
    fn native_apply_spreads_the_final_list_into_funcall_words() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_apply_two as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[
                        Value::symbol("+"),
                        Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3)]),
                    ],
                )
                .expect("native apply with an explicit function"),
            Value::Integer(6)
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_apply_one as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::list([
                        Value::symbol("list"),
                        Value::symbol("alpha"),
                        Value::symbol("beta"),
                    ])],
                )
                .expect("native apply whose only argument is the call list"),
            Value::list([Value::symbol("alpha"), Value::symbol("beta")])
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_apply_two as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("list"), Value::Nil],
                )
                .expect("native apply with an empty spread"),
            Value::Nil
        );
    }

    #[test]
    fn native_gc_retains_pending_unwind_cleanup_and_reclaims_it_after_execution() {
        #[inline(never)]
        fn record_cleanup(runtime: &mut NativeRuntime, interpreter: &mut Interpreter) -> usize {
            let name = Value::symbol("native-cleanup-collection-count");
            let cleanup = Value::lambda(
                Vec::new(),
                vec![Value::list([
                    Value::symbol("setq"),
                    name,
                    Value::list([Value::symbol("1+"), name]),
                ])],
                Value::Nil,
            );
            runtime.record_unwind(
                interpreter,
                UnwindAction::Cleanup {
                    function: true,
                    value: cleanup,
                },
            );
            cleanup.word() ^ HIDE
        }

        #[inline(never)]
        fn cleanup_is_live(hidden: usize) -> bool {
            let address = (hidden ^ HIDE) & !TAG_MASK;
            matches!(
                unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Closure
            )
        }

        #[inline(never)]
        fn execute_cleanup(interpreter: &mut Interpreter, environment: &mut Env) {
            NativeRuntime::unwind_one(interpreter, environment)
                .expect("pending cleanup executes after collection");
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter.define_special_variable("native-cleanup-collection-count", Value::Integer(0));
        let mut runtime = NativeRuntime::default();
        let hidden = record_cleanup(&mut runtime, &mut interpreter);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            runtime.begin_garbage_collection(&mut interpreter, &environment);
            assert!(
                cleanup_is_live(hidden),
                "a pending native cleanup was freed"
            );
        }
        execute_cleanup(&mut interpreter, &mut environment);
        assert_eq!(
            interpreter.symbol_value("native-cleanup-collection-count"),
            Some(Value::Integer(1))
        );
        assert_eq!(interpreter.specpdl_index(), 0);
        crate::lisp::alloc::clobber_stack();
        runtime.begin_garbage_collection(&mut interpreter, &environment);
        assert!(
            !cleanup_is_live(hidden),
            "an executed cleanup remained rooted"
        );
    }

    #[test]
    fn native_unwind_cleanup_publishes_captured_cons_mutation_before_resuming() {
        extern "C" fn resume_after_cleanup(cell: NativeWord, cleanup: NativeWord) -> NativeWord {
            runtime_unwind_protect(cleanup);
            runtime_unbind_n((1 << FIXNUM_BITS) + TAG_FIXNUM_LOW);
            // Generated callers read the captured variable directly, without
            // entering a primitive that could repair stale native fields.
            unsafe { native_car(cell) }
        }

        for function in [false, true] {
            let mut interpreter = Interpreter::new();
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let cell = Value::list([Value::Integer(123)]);
            let body = vec![Value::list([
                Value::symbol("setcar"),
                Value::list([Value::symbol("quote"), cell]),
                Value::Nil,
            ])];
            let cleanup = if function {
                Value::lambda(Vec::new(), body, Value::Nil)
            } else {
                Value::list(body)
            };
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        resume_after_cleanup as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[cell, cleanup],
                    )
                    .expect("cleanup returns to generated code"),
                Value::Nil
            );
        }
    }

    #[test]
    fn native_many_empty_and_negative_list_counts_accept_null_storage() {
        extern "C" fn call_empty_list(count: NativeWord) -> NativeWord {
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == "list")
                .expect("list belongs to the native ABI");
            let count = decode_fixnum(count).expect("test count is a fixnum") as isize;
            // alloc.c:Flist never reads args for any non-positive count.
            unsafe { invoke_subr_many(index, count, std::ptr::null()) }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        for count in [0, -1, -7] {
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        call_empty_list as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[Value::Integer(count)],
                    )
                    .expect("an empty native list does not read null storage"),
                Value::Nil,
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
            assert!(runtime.call.is_null());
        }
    }

    #[test]
    fn native_funcall_builtin_error_unwinds_its_call_frame() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_one as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("car"), Value::Integer(37)],
            )
            .expect_err("car of an integer must signal");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                Value::Integer(37),
            ]),
            "the direct subr call preserves GNU's condition data"
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
        assert!(runtime.call.is_null());
    }

    #[test]
    fn native_funcall_wrong_arity_reports_the_resolved_subr() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_zero as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("car")],
            )
            .expect_err("car without arguments must signal");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-number-of-arguments"),
                Value::BuiltinFunc("car".into()),
                Value::Integer(0),
            ]),
            "funcall_subr reports the resolved subr object, not its input symbol"
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
        assert!(runtime.call.is_null());
    }

    #[test]
    fn native_funcall_builtin_preserves_arithmetic_error() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_two as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("/"), Value::Integer(1), Value::Integer(0)],
            )
            .expect_err("division by zero must signal");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([Value::symbol("arith-error")]),
            "the direct subr call preserves GNU's arithmetic condition"
        );
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(interpreter.lisp_eval_depth, 0);
        assert!(runtime.call.is_null());
    }

    #[test]
    fn native_funcall_log_accepts_an_omitted_or_nil_base() {
        // Ffuncall pads a fixed subr's optional arguments with Qnil. The
        // actual native entry must reach Flog's natural-log branch for both
        // forms, not require callers or pretty-printers to avoid that ABI.
        for (arguments, expected) in [
            (vec![Value::Integer(80)], 80_f64.ln()),
            (vec![Value::Integer(80), Value::Nil], 80_f64.ln()),
            (vec![Value::Integer(8), Value::Integer(2)], 3.0),
            (vec![Value::Integer(100), Value::Integer(10)], 2.0),
        ] {
            let mut interpreter = Interpreter::new();
            let mut arguments = arguments;
            arguments.insert(0, Value::symbol("log"));
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let target = if arguments.len() == 2 {
                call_funcall_one as *const c_void
            } else {
                call_funcall_two as *const c_void
            };
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        target,
                        NativeCallingConvention::Fixed,
                        &arguments,
                    )
                    .expect("native logarithm"),
                Value::float(expected),
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
            assert!(runtime.call.is_null());
        }
    }

    #[test]
    fn native_funcall_atan_accepts_an_omitted_or_nil_x() {
        // The native fixed-arity entry pads an omitted X with Qnil.
        // Solar reaches this ABI through its compiled angle functions.
        for (arguments, expected) in [
            (vec![Value::Integer(-1)], (-1_f64).atan()),
            (vec![Value::Integer(-1), Value::Nil], (-1_f64).atan()),
            (
                vec![Value::Integer(-1), Value::Integer(-1)],
                (-1_f64).atan2(-1.0),
            ),
            (vec![Value::Integer(1), Value::Integer(0)], 1_f64.atan2(0.0)),
        ] {
            let mut interpreter = Interpreter::new();
            let mut arguments = arguments;
            arguments.insert(0, Value::symbol("atan"));
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let target = if arguments.len() == 2 {
                call_funcall_one as *const c_void
            } else {
                call_funcall_two as *const c_void
            };
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        target,
                        NativeCallingConvention::Fixed,
                        &arguments,
                    )
                    .expect("native arctangent"),
                Value::float(expected),
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
            assert!(runtime.call.is_null());
        }
    }

    #[test]
    fn native_funcall_fixed_optional_nil_matches_the_c_abi() {
        for arguments in [
            vec![Value::float(f64::NAN)],
            vec![Value::float(f64::NAN), Value::Nil],
        ] {
            let mut interpreter = Interpreter::new();
            let mut arguments = arguments;
            arguments.insert(0, Value::symbol("truncate"));
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let target = if arguments.len() == 2 {
                call_funcall_one as *const c_void
            } else {
                call_funcall_two as *const c_void
            };

            let error = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    target,
                    NativeCallingConvention::Fixed,
                    &arguments,
                )
                .expect_err("truncating NaN must signal overflow-error");
            assert_eq!(
                crate::lisp::eval::error_condition_value(&error),
                Value::list([Value::symbol("overflow-error")])
            );
            assert_eq!(interpreter.backtrace_frames_len(), 0);
            assert_eq!(interpreter.lisp_eval_depth, 0);
            assert!(runtime.call.is_null());
        }
    }

    #[test]
    fn native_funcall_finite_max_above_eight_matches_gnu_many_dispatch() {
        // An internal arity descriptor, never installed as a Lisp function
        // or invoked. Preserve the GNU finite-nadic branch control even
        // when the configured primitive table has no max_args > 8 entry.
        static SUBR: super::super::abi::NativeSubr = super::super::abi::NativeSubr::new(
            super::super::abi::SubrDefinition::new(
                c"finite-nadic-arity-control",
                0,
                super::super::abi::NativeMaxArgs::Fixed(9),
                std::ptr::null(),
                0,
            ),
            None,
        );
        let target = DirectFuncallTarget::Builtin(crate::lisp::types::BuiltinRef::from_subr(&SUBR));

        // GNU's funcall_subr uses aMANY for max_args > 8.  Fapply therefore
        // must not pad a finite-nadic call to the declared value, and the
        // direct dispatcher must not retain it as an upper-bound check.
        assert_eq!(target.apply_padded_argument_count(2), 2);
        assert_eq!(target.apply_padded_argument_count(10), 10);
        let (convention, maximum) =
            builtin_call_signature(super::super::abi::NativeMaxArgs::Fixed(9));
        assert!(matches!(convention, NativeCallingConvention::Many));
        assert_eq!(maximum, None);
    }

    #[test]
    fn native_funcall_many_and_unevalled_follow_funcall_subr() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_funcall_two as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("list"), Value::Integer(1), Value::Integer(2)],
                )
                .expect("many-arity subr receives the complete argument vector"),
            Value::list([Value::Integer(1), Value::Integer(2)])
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_funcall_zero as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::symbol("if")],
            )
            .expect_err("unevalled subr is not callable through funcall");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("invalid-function"),
                Value::BuiltinFunc("if".into()),
            ])
        );
    }

    #[test]
    fn rust_primitive_observes_direct_native_cons_write_reached_through_a_record() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let left_list = Value::list([Value::Integer(1), Value::Integer(2)]);
        let mutated_cell = left_list.cdr().expect("second list cell");
        let right_list = Value::list([Value::Integer(1), Value::Integer(3)]);
        let left_record = interpreter.create_record("sample", vec![left_list]);
        let right_record = interpreter.create_record("sample", vec![right_list]);

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    mutate_cons_then_compare_records as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[mutated_cell, Value::Integer(3), left_record, right_record,],
                )
                .expect("primitive call after a direct native write"),
            Value::T
        );
        assert_eq!(
            left_list.to_vec().expect("mutated proper list"),
            vec![Value::Integer(1), Value::Integer(3)]
        );
    }

    #[test]
    fn cached_native_list_tail_is_visible_after_return() {
        let value = Value::list([Value::Integer(1), Value::Integer(2)]);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("first crossing");
        heap.finish_call().expect("first return");
        heap.begin_call();
        assert_eq!(heap.encode(&value).expect("cached crossing"), word);
        assert_eq!(word, value.word(), "crossing is the unchanged object word");
        let head = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            let tail = (*head).cdr().wrapping_sub(TAG_CONS) as *mut NativeCons;
            (*tail).set_car(((3_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("second return");
        assert_eq!(
            value.to_vec().expect("list"),
            vec![Value::Integer(1), Value::Integer(3)]
        );
    }

    #[test]
    fn native_constant_write_survives_heap_move_and_teardown() {
        for read_before_drop in [false, true] {
            let value = Value::cons(Value::Integer(1), Value::Nil);
            let text = Value::String(crate::lisp::types::SharedText::from_host_str(
                "native replacement",
            ));
            {
                let mut heap = NativeHeap::new();
                heap.begin_call();
                let word = heap.encode(&value).expect("relocation constant");
                heap.finish_call().expect("finish loading");
                let mut moved_heap = heap;
                moved_heap.begin_call();
                let text_word = moved_heap.encode(&text).expect("string handle");
                let child = moved_heap.cons(text_word, 0);
                unsafe {
                    let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
                    (*native).set_cdr(child);
                }
                moved_heap
                    .finish_call()
                    .expect("return without explicit cons argument");
                if read_before_drop {
                    assert_eq!(value.cdr().expect("tail").car().expect("child"), text);
                }
            }
            assert_eq!(
                value
                    .cdr()
                    .expect("tail")
                    .car()
                    .expect("child after teardown"),
                text
            );
        }
    }

    #[test]
    fn native_cons_can_change_heaps_only_after_its_owner_detaches() {
        // Historical selector retained: the same allocation now belongs to
        // the shared collector and needs no per-native-heap owner at all.
        let value = Value::cons(Value::Integer(1), Value::Nil);
        let mut second = NativeHeap::new();
        let word = {
            let mut first = NativeHeap::new();
            let word = first.encode(&value).expect("first owner");
            assert_eq!(second.encode(&value).expect("shared live heap"), word);
            unsafe {
                let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
                (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
            }
            word
        };
        let next_word = second
            .encode(&value)
            .expect("detached value can cross again");
        assert_eq!(next_word, word, "the cons still has one canonical body");
        assert_eq!(value.car().expect("preserved value"), Value::Integer(9));
    }

    #[test]
    fn native_cache_guards_do_not_refresh_unrelated_conses() {
        let value = Value::list([Value::Integer(1)]);
        let unrelated = Value::list([Value::Integer(2)]);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        heap.encode(&value).expect("watched value");
        let word = heap.encode(&unrelated).expect("unrelated constant");
        heap.finish_call().expect("initial return");
        let snapshot = crate::lisp::types::tests::ConsMutationSnapshot::list_spine(&value);
        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        assert!(snapshot.is_current());
        let Kind::Cons(cell) = unrelated.kind() else {
            unreachable!()
        };
        assert_eq!(
            cell.car.get().word(),
            unsafe { (*native).car() },
            "an unrelated native write is already the actual field"
        );
        assert_eq!(
            unrelated.car().expect("lazy unrelated read"),
            Value::Integer(9)
        );
    }

    #[test]
    fn native_tail_write_invalidates_cached_source_arguments() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let form = Value::list([Value::symbol("+"), Value::Integer(1), Value::Integer(2)]);
        assert_eq!(
            interpreter
                .eval(&form, &mut environment)
                .expect("cache form"),
            Value::Integer(3)
        );
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&form).expect("first crossing");
        heap.finish_call().expect("first return");
        assert_eq!(
            interpreter
                .eval(&form, &mut environment)
                .expect("cache native-exposed form"),
            Value::Integer(3)
        );
        heap.begin_call();
        heap.encode(&form).expect("cached crossing");
        unsafe {
            let head = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
            let argument = (*head).cdr().wrapping_sub(TAG_CONS) as *mut NativeCons;
            (*argument).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("second return");
        assert_eq!(
            interpreter
                .eval(&form, &mut environment)
                .expect("evaluate changed form"),
            Value::Integer(11)
        );
    }

    #[test]
    fn native_write_is_visible_to_file_name_handler_lookup() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let handlers = Value::list([Value::cons(Value::string("x"), Value::symbol("first"))]);
        interpreter.set_global_binding_key(symbol_key!("file-name-handler-alist"), handlers);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&handlers).expect("encode handlers");
        let replacement = heap
            .encode(&Value::symbol("second"))
            .expect("encode replacement");
        heap.finish_call().expect("finish initial crossing");
        let query = |interpreter: &mut Interpreter, environment: &mut Env| {
            crate::lisp::primitives::call(
                interpreter,
                "find-file-name-handler",
                &[Value::string("x"), Value::symbol("file-exists-p")],
                environment,
            )
            .expect("find handler")
        };
        assert_eq!(
            query(&mut interpreter, &mut environment),
            Value::symbol("first")
        );
        heap.begin_call();
        heap.encode(&handlers).expect("cached crossing");
        unsafe {
            let head = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
            let entry = (*head).car().wrapping_sub(TAG_CONS) as *mut NativeCons;
            (*entry).set_cdr(replacement);
        }
        heap.finish_call().expect("native return");
        assert_eq!(
            query(&mut interpreter, &mut environment),
            Value::symbol("second")
        );

        // The operations property also governs the cached selection, even
        // when neither the handler alist nor the symbol definition changes.
        let operations = Value::list([Value::symbol("file-exists-p")]);
        crate::lisp::primitives::call(
            &mut interpreter,
            "put",
            &[
                Value::symbol("second"),
                Value::symbol("operations"),
                operations,
            ],
            &mut environment,
        )
        .expect("restrict handler operations");
        heap.begin_call();
        let operations_word = heap.encode(&operations).expect("encode operations");
        let other_operation = heap
            .encode(&Value::symbol("delete-file"))
            .expect("encode another operation");
        heap.finish_call().expect("initial operations crossing");
        assert_eq!(
            query(&mut interpreter, &mut environment),
            Value::symbol("second")
        );
        heap.begin_call();
        unsafe {
            let native = operations_word.wrapping_sub(TAG_CONS) as *mut NativeCons;
            (*native).set_car(other_operation);
        }
        heap.finish_call().expect("native operations write");
        assert_eq!(query(&mut interpreter, &mut environment), Value::Nil);
    }

    #[test]
    fn dump_writer_observes_native_constant_writes_after_return() {
        use crate::lisp::primitives::pdumper::{
            RootSource, context::DumpContext, image::RootSlot, load::load_image, write_image,
        };
        let interpreter = Interpreter::new();
        let value = Value::cons(Value::Integer(1), Value::Nil);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("load constant");
        heap.finish_call().expect("finish loading");
        heap.begin_call();
        unsafe {
            let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
            (*native).set_cdr(word);
        }
        heap.finish_call().expect("return without a cons argument");

        let mut context = DumpContext::new(true, interpreter.main_thread());
        write_image(
            &mut context,
            &interpreter,
            RootSource::Explicit(vec![(RootSlot::LoadsInProgress, value)]),
        )
        .unwrap_or_else(|_| panic!("dump native-written graph"));
        let mut target = crate::lisp::eval::Interpreter::for_image();
        let loaded = load_image(context.buffer(), &mut target).expect("load graph");
        let root = &loaded
            .roots
            .iter()
            .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
            .expect("loaded root")
            .1;
        assert_eq!(root.car().expect("loaded car"), Value::Integer(9));
        assert!(crate::lisp::primitives::values_eql(
            root,
            &root.cdr().expect("loaded cycle")
        ));
    }

    #[test]
    fn direct_native_cons_mutation_updates_the_interpreter_value() {
        let value = Value::cons(Value::Integer(1), Value::Integer(2));
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("encode cons");
        assert_eq!(word & TAG_MASK, TAG_CONS);
        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("synchronize direct mutation");
        assert_eq!(value.car().expect("car"), Value::Integer(9));
        assert_eq!(value.cdr().expect("cdr"), Value::Integer(2));
    }

    #[test]
    fn intermediate_decode_does_not_hide_later_native_mutation() {
        let value = Value::cons(Value::Integer(1), Value::Integer(2));
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("encode cons");
        assert_eq!(heap.decode(word).expect("intermediate decode"), value);
        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_cdr(((7_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("synchronize later mutation");
        assert_eq!(value.car().expect("car"), Value::Integer(1));
        assert_eq!(value.cdr().expect("cdr"), Value::Integer(7));
    }

    #[test]
    fn nested_native_return_publishes_writes_and_keeps_tracking() {
        let value = Value::cons(Value::Integer(1), Value::Integer(2));
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("encode cons");
        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        assert_eq!(value.car().expect("car"), Value::Integer(9));

        unsafe {
            (*native).set_cdr(((7_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("publish the later outer write");
        assert_eq!(value.car().expect("car"), Value::Integer(9));
        assert_eq!(value.cdr().expect("cdr"), Value::Integer(7));
    }

    #[test]
    fn nested_calls_share_one_cons_tracking_entry() {
        let value = Value::cons(Value::Integer(1), Value::Integer(2));
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("encode outer argument");
        assert_eq!(word, value.word());

        heap.begin_call();
        assert_eq!(heap.encode(&value).expect("encode inner argument"), word);
        assert_eq!(word, value.word());

        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        assert_eq!(value.car().expect("car"), Value::Integer(9));
        assert_eq!(word, value.word());

        heap.finish_call().expect("finish inner call");
        assert_eq!(heap.native_call_depth, 1);
        assert_eq!(word, value.word());
        unsafe {
            (*native).set_cdr(((7_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("finish outer call");
        assert_eq!(value.cdr().expect("cdr"), Value::Integer(7));
        assert_eq!(heap.native_call_depth, 0);
        assert_eq!(
            heap.decode(word).expect("after nested calls").word(),
            value.word()
        );
    }

    #[test]
    fn native_encoding_deep_shared_and_cyclic_conses_uses_bounded_stack() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                for through_car in [false, true] {
                    let leaf = Value::cons(Value::Integer(37), Value::Nil);
                    let mut root = leaf;
                    for _ in 0..100_000 {
                        root = if through_car {
                            Value::cons(root, Value::Nil)
                        } else {
                            Value::cons(Value::Nil, root)
                        };
                    }
                    let mut heap = NativeHeap::new();
                    let shared = Value::cons(root, root);
                    let before = crate::lisp::alloc::live_conses();
                    let word = heap.encode(&shared).expect("deep shared graph");
                    let native = word.wrapping_sub(TAG_CONS) as *const NativeCons;
                    let mut next = unsafe { (*native).car() };
                    assert_eq!(next, unsafe { (*native).cdr() });
                    for _ in 0..100_000 {
                        assert_eq!(next & TAG_MASK, TAG_CONS);
                        let native = next.wrapping_sub(TAG_CONS) as *const NativeCons;
                        next = unsafe {
                            if through_car {
                                assert_eq!((*native).cdr(), 0);
                                (*native).car()
                            } else {
                                assert_eq!((*native).car(), 0);
                                (*native).cdr()
                            }
                        };
                    }
                    assert_eq!(next, heap.encode(&leaf).expect("same leaf address"));
                    assert_eq!(
                        crate::lisp::alloc::live_conses(),
                        before,
                        "encoding allocates no cons graph"
                    );
                    assert_eq!(heap.encode(&shared).expect("encode again"), word);
                }

                let cycle = Value::cons(Value::Integer(37), Value::Nil);
                let Kind::Cons(cell) = cycle.kind() else {
                    unreachable!();
                };
                cell.cdr.set(cycle);
                let mut heap = NativeHeap::new();
                let word = heap.encode(&cycle).expect("cyclic graph");
                let native = word.wrapping_sub(TAG_CONS) as *const NativeCons;
                assert_eq!(unsafe { (*native).cdr() }, word);
                assert_eq!(
                    heap.decode(word).expect("cycle identity").word(),
                    cycle.word()
                );
                cell.cdr.set(Value::Nil);
            })
            .expect("small-stack worker")
            .join()
            .expect("native graph encoding completes");
    }

    #[test]
    fn native_decoding_deep_shared_and_cyclic_conses_uses_bounded_stack() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                for through_car in [false, true] {
                    let text = Value::string("retained native leaf");
                    let value = {
                        let mut heap = NativeHeap::new();
                        let text_word = heap.encode(&text).expect("leaf handle");
                        let leaf = heap.cons(text_word, 0);
                        let mut root = leaf;
                        for _ in 0..100_000 {
                            root = if through_car {
                                heap.cons(root, 0)
                            } else {
                                heap.cons(0, root)
                            };
                        }
                        let shared = heap.cons(root, root);
                        unsafe {
                            (*(leaf.wrapping_sub(TAG_CONS) as *mut NativeCons)).set_cdr(shared);
                        }
                        let value = heap.decode(shared).expect("decode deep cyclic graph");
                        assert_eq!(
                            value.car().expect("shared car").word(),
                            value.cdr().expect("shared cdr").word()
                        );
                        value
                    };
                    let mut next = value.car().expect("root survives heap teardown");
                    for _ in 0..100_000 {
                        next = if through_car {
                            assert!(next.cdr().expect("empty cdr").is_nil());
                            next.car().expect("nested car")
                        } else {
                            assert!(next.car().expect("empty car").is_nil());
                            next.cdr().expect("nested cdr")
                        };
                    }
                    assert_eq!(next.car().expect("leaf after teardown"), text);
                    assert_eq!(
                        next.cdr().expect("cycle after teardown").word(),
                        value.word()
                    );
                    next.set_cdr(Value::Nil).expect("release cycle");
                }
            })
            .expect("small-stack worker")
            .join()
            .expect("native graph decoding completes");
    }

    #[test]
    fn native_reconciliation_of_deep_interpreter_mutations_uses_bounded_stack() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let value = Value::list((0..100_000).map(Value::Integer));
                let mut heap = NativeHeap::new();
                let word = heap.encode(&value).expect("initial deep list");
                let mut next = value;
                for index in 0..100_000 {
                    next.set_car(Value::Integer(-index))
                        .expect("mutate each interpreter cell");
                    next = next.cdr().expect("next cell");
                }
                assert_eq!(heap.encode(&value).expect("publish changed list"), word);
                let mut next = word;
                for index in 0..100_000_i64 {
                    let native = next.wrapping_sub(TAG_CONS) as *const NativeCons;
                    assert_eq!(
                        unsafe { (*native).car() },
                        ((-index << FIXNUM_BITS) as NativeWord) | TAG_FIXNUM_LOW
                    );
                    next = unsafe { (*native).cdr() };
                }
                assert_eq!(next, 0);
            })
            .expect("small-stack worker")
            .join()
            .expect("native graph reconciliation completes");
    }

    #[test]
    fn native_cons_uses_one_two_word_body() {
        let tail = Value::list([Value::Integer(2), Value::Integer(3)]);
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let tail_word = heap.encode(&tail).expect("encode tail");
        let head_word = heap.encode(&Value::Integer(1)).expect("encode head fixnum");
        let list_word = heap.cons(head_word, tail_word);
        let list = heap.decode(list_word).expect("decode native cons");
        let Kind::Cons(cell) = list.kind() else {
            panic!("native cons decoded as a non-cons value");
        };
        assert_ne!(ConsCell::identity(&cell), 0);
        assert_eq!(
            heap.encode(&list).expect("re-encode materialized cons"),
            list_word
        );
        heap.finish_call().expect("synchronize native cons");
        assert_eq!(
            list,
            Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3),])
        );
    }

    #[test]
    fn native_created_cons_keeps_direct_writes_across_calls() {
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let ten = heap
            .encode(&Value::Integer(10))
            .expect("encode initial fixnum");
        let word = heap.cons(ten, 0);
        let value = heap.decode(word).expect("materialize native cons");
        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        unsafe {
            (*native).set_car(((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord);
        }
        heap.finish_call().expect("publish direct native write");
        assert_eq!(
            value.car().expect("car after first call"),
            Value::Integer(9)
        );

        heap.begin_call();
        assert_eq!(
            heap.encode(&value).expect("re-encode native-created cons"),
            word
        );
        assert_eq!(
            unsafe { (*native).car() },
            ((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord
        );
        heap.finish_call().expect("finish second call");
    }

    #[test]
    fn native_gc_matches_gnu_threshold_boundary_and_half_live_adjustment() {
        let mut gc = NativeGcState::default();

        // lisp.h:maybe_gc tests for a negative counter, not <= 0.  The first
        // reconsideration also installs alloc.c's default threshold.
        gc.tally_consing(NATIVE_GC_DEFAULT_THRESHOLD as usize);
        assert!(!gc.collection_due(NATIVE_GC_DEFAULT_THRESHOLD, Some(0.1)));
        gc.tally_consing(1);
        assert!(gc.collection_due(NATIVE_GC_DEFAULT_THRESHOLD, Some(0.1)));

        // With 10 MB live after the last collection, GNU allows 10% plus its
        // deliberate half-of-new-allocation live-data estimate.  1,052,631
        // allocated bytes are therefore still permitted; the next byte is
        // the first one that leaves the recalculated allowance negative.
        gc.collection_finished(10_000_000, NATIVE_GC_DEFAULT_THRESHOLD, Some(0.1));
        gc.tally_consing(1_052_631);
        assert!(!gc.collection_due(NATIVE_GC_DEFAULT_THRESHOLD, Some(0.1)));
        gc.tally_consing(1);
        assert!(gc.collection_due(NATIVE_GC_DEFAULT_THRESHOLD, Some(0.1)));
    }

    #[test]
    fn native_automatic_gc_runs_statistics_and_hooks_under_gnu_inhibition() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let setup = crate::lisp::reader::Reader::new(
            "(setq native-auto-hook-count 0 native-auto-hook-gcs nil \
             native-auto-hook-nested 'not-run gcs-done 0 gc-elapsed nil \
             post-gc-hook (list '(lambda () \
               (setq native-auto-hook-count (1+ native-auto-hook-count) \
                     native-auto-hook-gcs gcs-done \
                     native-auto-hook-nested (garbage-collect)))))",
        )
        .read()
        .expect("hook setup parses")
        .expect("hook setup is one form");
        interpreter
            .eval(&setup, &mut environment)
            .expect("install hook");
        let mut runtime = NativeRuntime::default();
        runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                eval_form_triggers_maybe_gc as *const c_void,
                NativeCallingConvention::Fixed,
                &[],
            )
            .expect("automatic collection finishes through native entry");
        assert_eq!(runtime.heap.gc.collections, 2);
        assert_eq!(
            interpreter.symbol_value_key(cached_symbol!("gcs-done")),
            Some(Value::Integer(1))
        );
        assert_eq!(
            interpreter.symbol_value("native-auto-hook-count"),
            Some(Value::Integer(1))
        );
        assert_eq!(
            interpreter.symbol_value("native-auto-hook-gcs"),
            Some(Value::Integer(1))
        );
        assert_eq!(
            interpreter.symbol_value("native-auto-hook-nested"),
            Some(Value::Nil)
        );
        assert_eq!(
            interpreter.symbol_value_key(cached_symbol!("gc-elapsed")),
            Some(Value::Nil)
        );
        assert!(!interpreter.garbage_collection_is_inhibited());
    }

    #[test]
    fn eval_sub_runs_maybe_gc_before_form_dispatch() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(runtime.heap.gc.collections, 0);
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    eval_form_triggers_maybe_gc as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[],
                )
                .expect("eval form with due native GC"),
            Value::Nil
        );
        // One setup reset and one collection at the GNU eval_sub boundary.
        assert_eq!(runtime.heap.gc.collections, 2);
    }

    #[test]
    fn garbage_collect_maybe_matches_gnu_factor_boundary() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();

        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    garbage_collect_maybe_uses_gnu_factor as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[],
                )
                .expect("garbage-collect-maybe probe completes"),
            Value::T
        );
        assert_eq!(runtime.heap.gc.collections, 2);
    }

    #[test]
    fn native_gc_matches_gnu_percentage_type_and_saturation_rules() {
        let gc = NativeGcState {
            live_bytes: 10_000_000,
            ..NativeGcState::default()
        };

        assert_eq!(
            gc.consing_threshold(-1, None, 0),
            NATIVE_GC_MINIMUM_THRESHOLD
        );
        assert_eq!(
            gc.consing_threshold(NATIVE_GC_DEFAULT_THRESHOLD, Some(f64::NAN), 0),
            NATIVE_GC_DEFAULT_THRESHOLD
        );
        assert_eq!(
            gc.consing_threshold(NATIVE_GC_DEFAULT_THRESHOLD, Some(f64::INFINITY), 0),
            NATIVE_GC_HIGH_THRESHOLD
        );
        assert_eq!(
            gc.consing_threshold(i64::MAX, None, 0),
            NATIVE_GC_HIGH_THRESHOLD
        );
    }

    #[test]
    fn native_gc_marks_current_cons_fields_car_first() {
        // A collection traces a cons's current fields, the car a native
        // store wrote and the cdr, and no object it does not reach: the
        // cons, its fields and an unrelated cons given the same car are a
        // weak table's keys, made in a frame of its own that is cleared
        // before the collection (the cons the value of a global).  The
        // order the marker takes the fields in is its own and is not seen
        // here.
        #[inline(never)]
        fn build(
            interpreter: &mut Interpreter,
            heap: &mut NativeHeap,
            generated: bool,
        ) -> crate::lisp::types::HashTableRef {
            let car = Value::vector([Value::Integer(1)]);
            let cdr = Value::vector([Value::Integer(2)]);
            let root = if generated {
                heap.cons(0, cdr.word())
            } else {
                Value::cons(Value::Nil, cdr).word()
            };
            let value = heap.decode(root).expect("actual cons");
            let unrelated = Value::cons(Value::Nil, Value::Nil);
            unsafe {
                (*(root.wrapping_sub(TAG_CONS) as *const NativeCons)).set_car(car.word());
                (*(unrelated.word().wrapping_sub(TAG_CONS) as *const NativeCons))
                    .set_car(car.word());
            }
            interpreter.set_global_binding("native-car-first-root", value);
            crate::test_support::weak_witness_table(
                interpreter,
                "native-car-first-witnesses",
                &[
                    (value, Value::symbol("cons")),
                    (car, Value::symbol("car")),
                    (cdr, Value::symbol("cdr")),
                    (unrelated, Value::symbol("unrelated")),
                ],
            )
        }
        let mut interpreter = Interpreter::new();
        for generated in [true, false] {
            let mut heap = NativeHeap::new();
            let table = build(&mut interpreter, &mut heap, generated);
            crate::lisp::alloc::clobber_stack();
            let reached = crate::test_support::weak_tags_after_collection(
                &mut interpreter,
                &Env::new(),
                table,
            );
            assert_eq!(
                reached,
                [
                    Value::symbol("cons"),
                    Value::symbol("car"),
                    Value::symbol("cdr")
                ]
            );
            assert!(
                !reached.contains(&Value::symbol("unrelated")),
                "only reached objects are marked"
            );
            interpreter.set_global_binding("native-car-first-root", Value::Nil);
        }
    }

    #[test]
    fn native_symbols_and_immediates_share_the_interpreter_word_across_heaps() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        // lisp.h:EQ compares the one word naming the object. Crossing a
        // native boundary or creating another runtime cannot change it.
        let mut second = NativeHeap::new();
        let (value, word) = {
            let mut first = NativeHeap::new();
            for integer in [
                MOST_NEGATIVE_FIXNUM,
                -73,
                -1,
                0,
                1,
                73,
                MOST_POSITIVE_FIXNUM,
            ] {
                let value = Value::Integer(integer);
                let word = first.encode(&value).expect("canonical fixnum");
                assert_eq!(word, value.word());
                assert_eq!(word & 3, TAG_FIXNUM_LOW);
                assert_eq!(second.encode(&value).expect("another runtime"), word);
                assert_eq!(first.decode(word).expect("fixnum round trip"), value);
            }
            for value in [
                Value::Nil,
                Value::T,
                Value::Unbound,
                Value::symbol("symbol"),
                Value::symbol("integer"),
                Value::symbol("string"),
                Value::symbol("cons"),
                Value::symbol("float"),
                Value::symbol("canonical-symbol-identity-73"),
                Value::symbol(":canonical-keyword"),
            ] {
                let word = first.encode(&value).expect("first native runtime");
                assert_eq!(word, value.word());
                assert_eq!(word & TAG_MASK, TAG_SYMBOL);
                assert_eq!(second.encode(&value).expect("second runtime"), word);
                assert_eq!(first.decode(word).expect("checked read").word(), word);
                assert_eq!(
                    unsafe { second.decode_live(word) }
                        .expect("live read")
                        .word(),
                    word
                );
            }
            assert_eq!(Value::symbol("nil").word(), Value::Nil.word());
            assert_eq!(Value::symbol("t").word(), Value::T.word());
            assert_eq!(
                [Value::Nil.word(), Value::T.word(), Value::Unbound.word()],
                [0, 48, 96]
            );
            for text in ["nil", "t", "integer", "another-uninterned-name"] {
                let a = Value::Symbol(SymbolName::make_symbol(Value::string(text)));
                let b = Value::Symbol(SymbolName::make_symbol(Value::string(text)));
                let word = first.encode(&a).expect("uninterned symbol");
                assert_eq!(word, a.word());
                assert_eq!(second.encode(&a).expect("same symbol"), word);
                assert_ne!(first.encode(&b).expect("different symbol"), word);
                assert_ne!(
                    first.encode(&Value::symbol(text)).expect("interned symbol"),
                    word
                );
                assert!(first.decode(word + std::mem::size_of::<usize>()).is_err());
            }
            assert!(first.decode(8).is_err());
            let value = Value::symbol("symbol-survives-native-owner-drop");
            let word = first.encode(&value).expect("symbol word");
            (value, word)
        };
        assert_eq!(
            second.decode(word).expect("same live object").word(),
            value.word()
        );
    }

    #[test]
    fn native_gc_traces_canonical_symbols_and_reclaims_unreachable_symbols() {
        #[inline(never)]
        fn make_graph(heap: &mut NativeHeap) -> (NativeWord, usize, usize) {
            let live = Value::Symbol(SymbolName::make_symbol(Value::string(
                "canonical-live-symbol",
            )));
            let dead = Value::Symbol(SymbolName::make_symbol(Value::string(
                "canonical-dead-symbol",
            )));
            let word = heap.encode(&live).expect("native symbol word");
            // The native cons is the sole graph edge to the live symbol.
            (heap.cons(word, 0), word ^ HIDE, dead.word() ^ HIDE)
        }
        #[inline(never)]
        fn check_live(heap: &mut NativeHeap, root: NativeWord, hidden: usize) {
            let value = heap.decode(root).expect("root cons survives");
            let symbol = value.car().expect("native car survives");
            assert_eq!(symbol.word() ^ HIDE, hidden);
            let Kind::Symbol(name) = symbol.kind() else {
                panic!("symbol car");
            };
            assert_eq!(
                name.lisp_name().as_string().expect("name string"),
                "canonical-live-symbol"
            );
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let bridge_control = interpreter.selected_frame_value();
        interpreter.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let (root, live, dead) = make_graph(&mut heap);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );
        check_live(&mut heap, root, live);
        assert!(
            heap.decode(dead ^ HIDE).is_err(),
            "the unrooted symbol must be swept"
        );
    }

    #[test]
    fn canonical_nil_and_t_keep_their_obarray_owned_names_through_gc() {
        #[inline(never)]
        fn builtin_names() -> [(usize, usize); 2] {
            ["nil", "t"].map(|text| {
                let name = SymbolName::from(text);
                (name.identity_ptr() ^ HIDE, name.lisp_name().word() ^ HIDE)
            })
        }
        #[inline(never)]
        fn check_names(hidden: [(usize, usize); 2]) {
            for (index, (text, (cell, name_word))) in
                ["nil", "t"].into_iter().zip(hidden).enumerate()
            {
                let address = cell ^ HIDE;
                // globals.h's lispsym entries 0 and 1, which no block holds.
                assert_eq!(
                    address,
                    crate::lisp::alloc::lispsym_base()
                        + index * crate::lisp::alloc::SYMBOL_CELL_BYTES
                );
                assert!(unsafe { crate::lisp::alloc::mem_find(address) }.is_none());
                let name = SymbolName::from(text);
                assert_eq!(name.identity_ptr(), address);
                assert_eq!(name.lisp_name().word() ^ HIDE, name_word);
                assert_eq!(name.lisp_name().as_string().expect("live name"), text);
                assert_eq!(name.name_text(), text);
            }
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let hidden = builtin_names();
        for _ in 0..2 {
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_names(hidden);
        }
    }

    #[test]
    fn native_gc_traces_vector_contents_before_sweeping_cons_storage() {
        #[inline(never)]
        fn make_vector(heap: &mut NativeHeap) -> (NativeWord, usize) {
            let child = heap.cons((7 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let vector = Value::vector([heap.decode(child).expect("native cons")]);
            (vector.word(), child ^ HIDE)
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        // Only the vector carries a live child reference across collection.
        // A raw child word in this frame would itself be a conservative root.
        let (root, child) = make_vector(&mut heap);
        let unreachable = make_hidden_cons(&mut heap);

        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );

        assert!(
            hidden_cons_is_live(&heap, child),
            "alloc.c:process_mark_stack follows vector contents before sweeping conses"
        );
        assert!(
            !hidden_cons_is_live(&heap, unreachable),
            "the control cons must actually be swept"
        );
        let vector = heap.decode(root).expect("root vector survives collection");
        let Kind::Vector(vector) = vector.kind() else {
            panic!("native root must remain a vector");
        };
        assert_eq!(
            heap.encode(&vector.get(0).expect("first vector slot"))
                .expect("read surviving vector element"),
            child ^ HIDE,
            "GC must preserve the element's native Lisp_Object identity"
        );
    }

    #[test]
    fn native_gc_ordinary_subr_route_preserves_vector_element_identity() {
        extern "C" fn collect_and_return(vector: NativeWord) -> NativeWord {
            let index = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == "garbage-collect")
                .expect("garbage-collect is a GNU C subr");
            invoke_subr(index, &[]);
            vector
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let child = runtime.heap.cons((7 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
        let vector = Value::vector([runtime.heap.decode(child).expect("native child")]);
        interpreter.set_global_binding("gc-cache-witness", Value::Integer(7));
        let collections_before = runtime.heap.gc.collections;

        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                collect_and_return as *const c_void,
                NativeCallingConvention::Fixed,
                &[vector],
            )
            .expect("ordinary garbage-collect called through the native ABI");

        assert!(
            runtime
                .heap
                .native_cons_is_live(child.wrapping_sub(TAG_CONS) as *const NativeCons)
        );
        let Kind::Vector(vector) = result.kind() else {
            panic!("returned vector");
        };
        assert_eq!(
            runtime
                .heap
                .encode(&vector.get(0).expect("first vector slot"))
                .expect("surviving child"),
            child
        );
        assert!(
            runtime.heap.gc.collections > collections_before,
            "the ordinary garbage-collect subr must actually collect"
        );
    }

    #[test]
    fn native_gc_traces_unencoded_vectors_and_native_cycles() {
        #[inline(never)]
        fn make_cycle(heap: &mut NativeHeap) -> (NativeWord, usize) {
            let child = heap.cons(TAG_FIXNUM_LOW, 0);
            let inner = Value::vector([heap.decode(child).expect("native child")]);
            let root = Value::vector([inner]).word();
            let native = (child & !TAG_MASK) as *const NativeCons;
            unsafe { (*native).set_cdr(root) };
            (root, child ^ HIDE)
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (root, child) = make_cycle(&mut heap);
        let unreachable = make_hidden_cons(&mut heap);

        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );

        assert!(hidden_cons_is_live(&heap, child));
        let native = ((child ^ HIDE) & !TAG_MASK) as *const NativeCons;
        assert_eq!(
            unsafe { (*native).cdr() },
            root,
            "the cycle keeps its original word"
        );
        assert!(!hidden_cons_is_live(&heap, unreachable));
        assert_eq!(
            heap.decode(child ^ HIDE)
                .expect("one surviving cons")
                .word(),
            child ^ HIDE
        );
        // Break the test graph through the same shared word before dropping
        // its owners; this does not weaken the preceding cycle assertions.
        unsafe { (*native).set_cdr(0) };
        heap.finish_call().expect("publish cycle cleanup");
    }

    // The collector reads the stacks conservatively: a cell's address or
    // tagged word in a live Rust local keeps the cell (a C local's
    // object), so the tests below that expect a cell gone build it in a
    // frame of their own, keep only a hidden copy of its word, and clear
    // the stack under the test (`clobber_stack') before the collection.
    const HIDE: usize = 0x5555_5555_5555_5555;

    #[inline(never)]
    fn hidden_cons_is_live(heap: &NativeHeap, hidden: usize) -> bool {
        heap.native_cons_is_live(((hidden ^ HIDE) & !TAG_MASK) as *const NativeCons)
    }

    #[inline(never)]
    fn make_hidden_cons(heap: &mut NativeHeap) -> usize {
        heap.cons(TAG_FIXNUM_LOW, 0) ^ HIDE
    }

    #[test]
    fn killed_buffer_releases_editing_roots_before_its_object_is_reclaimed() {
        #[inline(never)]
        fn make_buffer(interpreter: &mut Interpreter) -> (u64, [usize; 4]) {
            let (id, _) = interpreter.create_buffer("retained-dead-buffer");
            let buffer = interpreter.buffer_object(id).expect("created buffer");
            // Each alone in its block, so that its address answers for it
            // until the next cons is allocated after a sweep.
            let property =
                crate::lisp::alloc::cons_alone_in_new_block(Value::Integer(37), Value::Nil);
            let undo = crate::lisp::alloc::cons_alone_in_new_block(Value::Integer(81), Value::Nil);
            let style =
                crate::lisp::alloc::cons_alone_in_new_block(Value::Integer(283), Value::Nil);
            {
                let mut state = buffer.borrow_mut();
                *state = crate::buffer::Buffer::from_text(
                    "retained-dead-buffer",
                    &"large buffer payload\n".repeat(8192),
                );
                state.set_file_name(Value::string("/tmp/retained-dead-buffer.el"));
                state.put_text_property(1, 2, "retained-property".into(), property);
                state.set_undo_list(undo);
                state.text_conversion_style = style;
            }
            let value = Value::Buffer(buffer);
            interpreter.set_global_binding("retained-dead-buffer", value);
            (
                id,
                [value.word(), property.word(), undo.word(), style.word()].map(|word| word ^ HIDE),
            )
        }

        #[inline(never)]
        fn check_roots(hidden: [usize; 4], buffer_live: bool, editing_live: bool) {
            let address = (hidden[0] ^ HIDE) & !TAG_MASK;
            let allocated = matches!(
                unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Buffer
            );
            assert_eq!(allocated, buffer_live, "buffer object lifetime");
            for word in &hidden[1..] {
                let address = (word ^ HIDE) & !TAG_MASK;
                assert_eq!(
                    crate::lisp::alloc::cons_allocated_at(address),
                    editing_live,
                    "editing payload survives while live and is reclaimed after kill"
                );
            }
        }

        #[inline(never)]
        fn kill_and_check_storage(interpreter: &mut Interpreter, id: u64) {
            let buffer = interpreter.buffer_object(id).expect("live buffer");
            interpreter.kill_buffer_id(id).expect("kill the buffer");
            let state = buffer.borrow();
            assert!(state.full_buffer_string().is_empty());
            assert!(state.undo_list().is_nil());
            assert!(state.intervals().is_none());
            assert!(state.text_conversion_style.is_nil());
            assert!(!state.text_conversion_style_is_local);
            assert_eq!(
                state.file_name_text().as_deref(),
                Some("/tmp/retained-dead-buffer.el")
            );
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let (id, hidden) = make_buffer(&mut interpreter);
        let stack_marker = 0;
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_roots(hidden, true, true);
        }
        kill_and_check_storage(&mut interpreter, id);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        check_roots(hidden, true, false);
        interpreter.set_global_binding("retained-dead-buffer", Value::Nil);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        check_roots(hidden, false, false);
    }

    #[test]
    fn native_gc_retains_buffer_fields_in_reachable_cons_views() {
        #[inline(never)]
        fn make_cons(heap: &mut NativeHeap, interpreter: &mut Interpreter) -> [usize; 4] {
            let native_reference = Value::buffer(52, "cons-field-buffer");
            // Two references to one object, as GNU Fcurrent_buffer returns.
            let typed_reference = native_reference;
            heap.encode(&native_reference).expect("initial buffer word");
            let cons = crate::lisp::alloc::cons_alone_in_new_block(typed_reference, Value::Nil);
            let word = heap.encode(&cons).expect("cons containing the same buffer");
            interpreter.set_global_binding("retained-buffer-cons", cons);
            [
                cons.word(),
                native_reference.word(),
                typed_reference.word(),
                word,
            ]
            .map(|word| word ^ HIDE)
        }

        #[inline(never)]
        fn check_payloads(hidden: [usize; 4], reachable: bool) {
            let cons_address = (hidden[0] ^ HIDE) & !TAG_MASK;
            assert_eq!(
                crate::lisp::alloc::cons_allocated_at(cons_address),
                reachable,
                "the rooted cons survives and is reclaimed after removing its root"
            );
            for hidden_word in &hidden[1..3] {
                let address = (hidden_word ^ HIDE) & !TAG_MASK;
                let allocated = matches!(
                    unsafe { crate::lisp::alloc::mem_find(address) },
                    Some(crate::lisp::alloc::Found::Vectorlike(header))
                        if header as usize == address
                            && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                                == crate::lisp::alloc::VectorTag::Buffer
                );
                assert_eq!(
                    allocated, reachable,
                    "a reached buffer field must remain allocated"
                );
            }
        }

        #[inline(never)]
        fn check_view(heap: &mut NativeHeap, hidden: [usize; 4]) {
            let cons = heap.decode(hidden[3] ^ HIDE).expect("retained cons view");
            let Kind::Buffer(buffer) = cons.car().expect("cons car").kind() else {
                panic!("the cons must still contain its buffer");
            };
            assert_eq!(buffer.id, 52);
            assert_eq!(buffer.borrow().name_text(), "cons-field-buffer");
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let hidden = make_cons(&mut heap, &mut interpreter);
        let stack_marker = 0;
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_payloads(hidden, true);
            check_view(&mut heap, hidden);
        }
        interpreter.set_global_binding("retained-buffer-cons", Value::Nil);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        check_payloads(hidden, false);
        assert!(heap.decode(hidden[3] ^ HIDE).is_err());
    }

    #[test]
    fn native_gc_uninterned_symbols_are_weak_across_collectors() {
        #[inline(never)]
        fn make_values(heap: &mut NativeHeap, interpreter: &mut Interpreter) -> [usize; 4] {
            let live = Value::Symbol(SymbolName::make_symbol(Value::string(
                "retained-native-symbol",
            )));
            let dead = Value::Symbol(SymbolName::make_symbol(Value::string(
                "unreachable-native-symbol",
            )));
            let live_word = heap.encode(&live).expect("live symbol word");
            let dead_word = heap.encode(&dead).expect("unreachable symbol word");
            interpreter.set_global_binding("foreign-collection-live-symbol", live);
            // The cells' addresses (a symbol's word is its offset from
            // lispsym) and the native words.
            let cell = |value: &Value| value.symbol_cell().expect("a symbol").identity_ptr();
            [cell(&live), cell(&dead), live_word, dead_word].map(|word| word ^ HIDE)
        }

        #[inline(never)]
        fn check_payloads(hidden: [usize; 4], keep_live: bool) {
            for (word, expected) in hidden[..2].iter().zip([keep_live, false]) {
                let address = (word ^ HIDE) & !TAG_MASK;
                let allocated = matches!(
                    unsafe { crate::lisp::alloc::mem_find(address) },
                    Some(crate::lisp::alloc::Found::Symbol(cell)) if cell as usize == address
                );
                assert_eq!(allocated, expected, "uninterned symbol payload liveness");
            }
        }

        #[inline(never)]
        fn check_words(heap: &mut NativeHeap, hidden: [usize; 4], keep_live: bool) {
            if keep_live {
                let value = heap.decode(hidden[2] ^ HIDE).expect("reachable symbol");
                assert_eq!(
                    value.symbol_cell().expect("a symbol").identity_ptr(),
                    hidden[0] ^ HIDE
                );
                let Kind::Symbol(symbol) = value.kind() else {
                    panic!("retained symbol");
                };
                assert_eq!(symbol.name_text(), "retained-native-symbol");
            } else {
                assert!(heap.decode(hidden[2] ^ HIDE).is_err());
            }
            assert!(heap.decode(hidden[3] ^ HIDE).is_err());
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        let hidden = make_values(&mut first, &mut interpreter);
        let stack_marker = 0;
        for keep_live in [true, false] {
            if !keep_live {
                interpreter.set_global_binding("foreign-collection-live-symbol", Value::Nil);
            }
            crate::lisp::alloc::clobber_stack();
            second.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_payloads(hidden, keep_live);
            crate::lisp::alloc::clobber_stack();
            first.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_payloads(hidden, keep_live);
            check_words(&mut first, hidden, keep_live);
        }
    }

    #[test]
    fn native_gc_traces_interpreter_roots_and_current_native_fields() {
        #[inline(never)]
        fn build(heap: &mut NativeHeap, interpreter: &mut Interpreter) -> ([usize; 3], usize) {
            // The old child alone in its block: its address answers for
            // it until a cons is allocated after the sweep.
            crate::lisp::alloc::abandon_cons_frontier();
            let old_child = heap.cons(TAG_FIXNUM_LOW, 0);
            crate::lisp::alloc::abandon_cons_frontier();
            let new_child = heap.cons((9 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let parent = heap.cons(old_child, 0);
            let old_owner = match heap.decode(old_child).expect("old child").kind() {
                Kind::Cons(cell) => cell.as_ptr() as usize ^ HIDE,
                _ => panic!("old cons"),
            };
            interpreter.set_global_binding("native-gc-root", heap.decode(parent).expect("parent"));
            unsafe { (*(parent.wrapping_sub(TAG_CONS) as *const NativeCons)).set_car(new_child) };
            (
                [old_child ^ HIDE, new_child ^ HIDE, parent ^ HIDE],
                old_owner,
            )
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let ([old_child, new_child, parent], old_address) = build(&mut heap, &mut interpreter);
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );

        let native = |word: usize| (word ^ HIDE).wrapping_sub(TAG_CONS) as *const NativeCons;
        assert!(heap.native_cons_is_live(native(parent)));
        assert!(heap.native_cons_is_live(native(new_child)));
        assert!(!heap.native_cons_is_live(native(old_child)));
        assert!(
            heap.decode(old_child ^ HIDE).is_err(),
            "the replaced child is no longer allocated"
        );
        assert!(
            !crate::lisp::alloc::cons_allocated_at(old_address ^ HIDE),
            "the replaced child must leave the typed census too"
        );
    }

    #[test]
    fn native_caught_signal_releases_the_signaling_arguments() {
        #[inline(never)]
        fn signaling_frame(interpreter: &mut Interpreter, table: &Value) {
            let key = Value::list([Value::Integer(73)]);
            crate::lisp::primitives::call(
                interpreter,
                "puthash",
                &[key, Value::T, *table],
                &mut Env::new(),
            )
            .expect("install weak key");
            interpreter.push_backtrace_frame(Value::symbol("signaling-callee"), &[key]);
        }
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let table = crate::lisp::json::make_hash_table(&mut interpreter, "eq", Vec::new());
        let Kind::HashTable(id) = table.kind() else {
            panic!("hash table record");
        };
        id.set_weakness(1);
        interpreter.set_global_binding("native-caught-signal-table", table);
        let frame = runtime.new_call_frame(std::ptr::null_mut(), &interpreter);
        runtime.begin_call(&frame);
        let condition = runtime
            .heap
            .encode(&Value::symbol("error"))
            .expect("condition word");
        let handler = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            runtime_push_handler(condition, 1)
        });
        assert!(!handler.is_null());
        signaling_frame(&mut interpreter, &table);
        let collect =
            |interpreter: &mut Interpreter, environment: &Env, runtime: &mut NativeRuntime| {
                crate::lisp::alloc::clobber_stack();
                runtime.begin_garbage_collection(interpreter, environment);
                id.count()
            };
        assert_eq!(
            collect(&mut interpreter, &environment, &mut runtime),
            1,
            "the live argument is rooted"
        );
        // Made after the collection: its data, in the error's own storage,
        // is no collection's root (as a signal's data is the signaling C
        // frame's until it is thrown).
        let error = wrong_type_argument("stringp", Value::Nil);
        // SAFETY: the runtime is this test's, no reference to it live.
        let jump = unsafe {
            NativeRuntime::prepare_nonlocal_exit(
                &mut runtime,
                &mut interpreter,
                &mut environment,
                error,
            )
        };
        assert_eq!(jump, unsafe {
            handler.cast::<u8>().add(HANDLER_JMP_OFFSET).cast()
        });
        assert_eq!(interpreter.backtrace_frames_len(), 0);
        assert_eq!(
            collect(&mut interpreter, &environment, &mut runtime),
            0,
            "a caught signal no longer owns its arguments"
        );
        runtime.thread.set_handler(std::ptr::null_mut());
        runtime
            .finish_call(&mut interpreter, &frame)
            .expect("finish the native activation");
    }

    #[test]
    fn native_call_depths_are_recorded_at_the_calls_first_pushes() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let condition = runtime
            .heap
            .encode(&Value::symbol("error"))
            .expect("condition word");
        let outer = runtime.new_call_frame(std::ptr::null_mut(), &interpreter);
        runtime.begin_call(&outer);
        let popped = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            runtime_push_handler(condition, 1)
        });
        assert!(!popped.is_null());
        // Generated code pops a handler by storing its successor, and
        // nothing else holds it.
        runtime.thread.set_handler(std::ptr::null_mut());
        assert!(runtime.call_handler_base().is_null());

        let inner = runtime.new_call_frame(std::ptr::null_mut(), &interpreter);
        runtime.link_call_frame(&inner);
        assert!(
            runtime.call_handler_base().is_null(),
            "a call that pushed nothing has the list's own head"
        );
        let handler = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            runtime_push_handler(condition, 1)
        });
        assert_eq!(handler, popped, "the push reuses the popped record");
        assert!(
            runtime.call_handler_base().is_null() && runtime.thread.handler() == handler,
            "the head below the call's first handler"
        );
        // SAFETY: the runtime is this test's, no reference to it live.
        let caught = unsafe {
            NativeRuntime::prepare_nonlocal_exit(
                &mut runtime,
                &mut interpreter,
                &mut environment,
                wrong_type_argument("stringp", Value::Nil),
            )
        };
        assert_eq!(caught, unsafe {
            handler.cast::<u8>().add(HANDLER_JMP_OFFSET).cast()
        });
        runtime.thread.set_handler(std::ptr::null_mut());
        // With its handler popped, a signal leaves the call.
        // SAFETY: the runtime is this test's, no reference to it live.
        let escape = unsafe {
            NativeRuntime::prepare_nonlocal_exit(
                &mut runtime,
                &mut interpreter,
                &mut environment,
                wrong_type_argument("integerp", Value::Nil),
            )
        };
        assert_eq!(escape, inner.escape_buffer);
        assert!(runtime.thread.handler().is_null());
        let error = runtime
            .finish_frame(&mut interpreter, &inner, false)
            .expect_err("the escaped call's signal");
        assert_eq!(error.condition_type(), "wrong-type-argument");
        assert!(std::ptr::eq(runtime.call, &outer));
        runtime
            .finish_call(&mut interpreter, &outer)
            .expect("the outer call is balanced at its recorded depth");
        assert!(runtime.call.is_null());
    }

    #[test]
    fn native_gc_finishes_weak_table_marking_before_sweeping() {
        #[inline(never)]
        fn build(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
        ) -> ([usize; 2], Value, crate::lisp::types::HashTableRef) {
            let key_word = heap.cons((7 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let value_word = heap.cons((8 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let key = heap.decode(key_word).expect("weak table key");
            let value = heap.decode(value_word).expect("weak table value");
            let table = crate::lisp::json::make_hash_table(interpreter, "equal", Vec::new());
            let Kind::HashTable(id) = table.kind() else {
                panic!("hash table record");
            };
            id.set_weakness(1);
            assert!(matches!(
                interpreter.equal_hash_put(id, key, value, environment),
                Ok(true)
            ));
            interpreter.set_global_binding("native-gc-weak-table", table);
            (
                [key_word ^ HIDE, value_word ^ HIDE],
                Value::vector([key]),
                id,
            )
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let ([key_word, value_word], vector, id) = build(&mut heap, &mut interpreter, &environment);
        let root = heap.encode(&vector).expect("key's strong owner");
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );
        // Keep the survival probes' unhidden pointers in their own frame,
        // just like the reclamation probes below. An inlined check left
        // the value's address in ARM x22 across the next collection, where
        // the conservative register spill correctly kept that cell alive.
        assert!(hidden_cons_is_live(&heap, key_word));
        assert!(hidden_cons_is_live(&heap, value_word));
        assert_eq!(id.count(), 1);

        let Kind::Vector(vector) = vector.kind() else {
            panic!("key's vector owner");
        };
        vector.set(0, Value::Nil);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );
        assert!(!hidden_cons_is_live(&heap, key_word));
        assert!(!hidden_cons_is_live(&heap, value_word));
        assert_eq!(id.count(), 0);
    }

    #[test]
    fn native_gc_weak_tables_reach_a_fixed_point_before_sweeping() {
        // alloc.c:mark_and_sweep_weak_table_contents must revisit the
        // earlier table after the later table discovers a live key.
        #[inline(never)]
        fn build(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
        ) -> ([usize; 3], Value, Vec<crate::lisp::types::HashTableRef>) {
            let x_word = heap.cons((1 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let y_word = heap.cons((2 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let z_word = heap.cons((3 << FIXNUM_BITS) + TAG_FIXNUM_LOW, 0);
            let x = heap.decode(x_word).expect("x");
            let y = heap.decode(y_word).expect("y");
            let z = heap.decode(z_word).expect("z");
            let mut tables = Vec::new();
            for (name, key, value) in [("weak-first", x, y), ("weak-second", z, x)] {
                let table = crate::lisp::json::make_hash_table(interpreter, "eq", Vec::new());
                let Kind::HashTable(id) = table.kind() else {
                    panic!("hash table record");
                };
                id.set_weakness(1);
                assert!(matches!(
                    interpreter.equal_hash_put(id, key, value, environment),
                    Ok(true)
                ));
                interpreter.set_global_binding(name, Value::HashTable(id));
                tables.push(id);
            }
            (
                [x_word ^ HIDE, y_word ^ HIDE, z_word ^ HIDE],
                Value::vector([z]),
                tables,
            )
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (words, root_value, tables) = build(&mut heap, &mut interpreter, &environment);
        let root = heap.encode(&root_value).expect("strong z root");
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );

        for word in words {
            assert!(
                heap.native_cons_is_live((word ^ HIDE).wrapping_sub(TAG_CONS) as *const NativeCons)
            );
        }
        for id in &tables {
            assert_eq!(id.count(), 1);
        }
        let Kind::Vector(vector) = root_value.kind() else {
            panic!("strong root vector");
        };
        vector.set(0, Value::Nil);
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );

        for word in words {
            assert!(!hidden_cons_is_live(&heap, word));
        }
        for id in tables {
            assert!((id.count() == 0));
        }
    }

    #[test]
    fn native_gc_marks_reachable_generated_conses_and_frees_the_rest() {
        #[inline(never)]
        fn garbage(heap: &mut NativeHeap) -> Vec<usize> {
            // In blocks of their own: no other cons shares them before the
            // sweep, so an address answers for its cons until a cons is
            // allocated after it.
            crate::lisp::alloc::abandon_cons_frontier();
            let garbage = (0..5_000)
                .map(|index| {
                    let word = heap.cons((index << FIXNUM_BITS) | TAG_FIXNUM_LOW, 0);
                    assert!(crate::lisp::alloc::cons_allocated_at(word & !TAG_MASK));
                    word ^ HIDE
                })
                .collect();
            crate::lisp::alloc::abandon_cons_frontier();
            garbage
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let garbage = garbage(&mut heap);
        let tail = heap.cons(TAG_FIXNUM_LOW, 0);
        let head = heap.cons((2 << FIXNUM_BITS) + TAG_FIXNUM_LOW, tail);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[head],
            &mut interpreter,
            &environment,
        );
        assert!(heap.native_cons_is_live(head.wrapping_sub(TAG_CONS) as *const NativeCons));
        assert!(heap.native_cons_is_live(tail.wrapping_sub(TAG_CONS) as *const NativeCons));
        for hidden in garbage {
            assert!(
                !crate::lisp::alloc::cons_allocated_at((hidden ^ HIDE) & !TAG_MASK),
                "each of the 5,000 unreachable allocations must be reclaimed"
            );
        }
        let before = crate::lisp::alloc::live_conses();
        let fresh = heap.cons(TAG_FIXNUM_LOW, 0);
        assert_eq!(crate::lisp::alloc::live_conses(), before + 1);
        assert!(heap.native_cons_is_live((fresh & !TAG_MASK) as *const NativeCons));
    }

    #[test]
    fn native_gc_owns_primitive_returned_rust_cons_until_it_is_unreachable() {
        #[inline(never)]
        fn encode_fresh(heap: &mut NativeHeap) -> usize {
            let value = Value::cons(Value::Integer(7), Value::Nil);
            heap.encode(&value).expect("encode Rust-created cons") ^ HIDE
        }
        // The first collection names the word as a root; that slice and
        // the decoded value live in this frame, not the test's.
        #[inline(never)]
        fn collect_with_root(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: usize,
        ) -> Value {
            heap.collect(stack_marker, &[hidden ^ HIDE], interpreter, environment);
            heap.decode(hidden ^ HIDE)
                .expect("native root keeps the Rust cons alive")
                .car()
                .expect("cons car")
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let hidden = encode_fresh(&mut heap);
        for index in 0..5_000 {
            let value = (index << FIXNUM_BITS) + TAG_FIXNUM_LOW;
            std::hint::black_box(heap.cons(value, 0));
        }
        crate::lisp::alloc::clobber_stack();
        assert_eq!(
            collect_with_root(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                hidden
            ),
            Value::Integer(7)
        );

        for index in 0..5_000 {
            let value = (index << FIXNUM_BITS) + TAG_FIXNUM_LOW;
            std::hint::black_box(heap.cons(value, 0));
        }
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(!hidden_cons_is_live(&heap, hidden));
    }

    #[test]
    fn native_gc_detaches_externally_owned_rust_cons_graphs_without_losing_writes() {
        // The list is reachable from Lisp alone (a global): the mark keeps
        // the cells and their typed views, and a write generated code
        // made through the words reaches Lisp.  Unbound, the cells go
        // with the next sweep and the views with them.
        #[inline(never)]
        fn build(heap: &mut NativeHeap, interpreter: &mut Interpreter) -> [usize; 2] {
            let value = Value::list([Value::Integer(7), Value::Integer(8)]);
            interpreter.set_global_binding("native-gc-detach-witness", value);
            let word = heap.encode(&value).expect("encode externally owned list");
            let tail_word = unsafe { (*(word.wrapping_sub(TAG_CONS) as *const NativeCons)).cdr() };
            unsafe {
                (*(tail_word.wrapping_sub(TAG_CONS) as *mut NativeCons))
                    .set_car((9 << FIXNUM_BITS) + TAG_FIXNUM_LOW);
            }
            [word ^ HIDE, tail_word ^ HIDE]
        }
        #[inline(never)]
        fn witness(interpreter: &Interpreter) -> Vec<Value> {
            interpreter
                .symbol_value("native-gc-detach-witness")
                .expect("the list is reachable from Lisp")
                .to_vec()
                .expect("the list remains valid")
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let [word, tail_word] = build(&mut heap, &mut interpreter);
        for index in 0..5_000 {
            let value = (index << FIXNUM_BITS) + TAG_FIXNUM_LOW;
            std::hint::black_box(heap.cons(value, 0));
        }
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );

        // The cells' addresses are computed in a frame of their own: a
        // copy left in the test's frame would be a root.
        #[inline(never)]
        fn views(heap: &NativeHeap, hidden: [usize; 2]) -> [bool; 2] {
            hidden.map(|word| hidden_cons_is_live(heap, word))
        }
        assert_eq!(
            views(&heap, [word, tail_word]),
            [true, true],
            "a reachable cell keeps its view"
        );
        assert_eq!(
            witness(&interpreter),
            [Value::Integer(7), Value::Integer(9)],
            "the write through the words reaches Lisp"
        );

        interpreter.set_global_binding("native-gc-detach-witness", Value::Nil);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert_eq!(
            views(&heap, [word, tail_word]),
            [false, false],
            "an unreached cell's view goes with it"
        );
    }

    #[test]
    fn native_gc_sweeps_unreachable_reference_counted_handles() {
        // The string and its word live in a frame of their own (a
        // string's address in a local of a scanned frame keeps it).
        #[inline(never)]
        fn encode_temporary(heap: &mut NativeHeap, interpreter: &mut Interpreter) -> [usize; 4] {
            let value = Value::string("temporary native string");
            let string = heap.encode(&value).expect("encode native string word");
            let integer = heap
                .encode(&Value::Integer(i64::MAX))
                .expect("encode native bignum word");
            // Keep string, bignum and marker reclamation coverage, and use
            // an actual dead frame to check canonical frame reclamation as well.
            let marker = heap
                .encode(&interpreter.make_marker())
                .expect("encode canonical marker");
            let frame = Value::Frame(interpreter.install_dead_frame());
            let frame = heap.encode(&frame).expect("encode canonical dead frame");
            [string ^ HIDE, integer ^ HIDE, marker ^ HIDE, frame ^ HIDE]
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let hidden = encode_temporary(&mut heap, &mut interpreter);
        for index in 0..5_000 {
            let value = (index << FIXNUM_BITS) + TAG_FIXNUM_LOW;
            std::hint::black_box(heap.cons(value, 0));
        }
        crate::lisp::alloc::clobber_stack();

        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );

        for hidden in hidden {
            assert!(heap.decode(hidden ^ HIDE).is_err());
        }
    }

    #[test]
    fn native_floats_share_the_interpreter_word_and_gnu_payload() {
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        for bits in [
            1.5_f64.to_bits(),
            0.0_f64.to_bits(),
            (-0.0_f64).to_bits(),
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            0x7ff8_0000_0000_0042,
            0xfff8_0000_0000_1234,
        ] {
            let value = Value::float(f64::from_bits(bits));
            let word = first.encode(&value).expect("encode shared float word");
            assert_eq!(word, value.word());
            assert_eq!(
                second.encode(&value).expect("same object in another heap"),
                word
            );
            assert_eq!(
                first.decode(word).expect("checked float access").word(),
                word
            );
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("rooted float access")
                    .word(),
                word
            );
            // lisp.h:XFLOAT_DATA subtracts the tag and reads the double.
            let payload = unsafe { *(word.wrapping_sub(TAG_FLOAT) as *const f64) };
            assert_eq!(payload.to_bits(), bits);
            let distinct = Value::float(f64::from_bits(bits));
            assert_ne!(first.encode(&distinct).expect("distinct float"), word);
            // With an eight-byte payload, the next word can be another
            // allocated float. A symbol tag on this float address is still
            // invalid at the checked native boundary.
            assert!(first.decode(word - TAG_FLOAT).is_err());
        }
        assert!(first.decode(TAG_FLOAT).is_err());
    }

    #[test]
    fn native_gc_traces_canonical_floats_and_reclaims_unreachable_floats() {
        #[inline(never)]
        fn make_graph(heap: &mut NativeHeap) -> (NativeWord, usize, usize) {
            let live = Value::float(-123.5);
            let dead = Value::float(987.25);
            let word = heap.encode(&live).expect("native float word");
            // The native cons's typed fields have not been materialized.
            // Its car is the sole graph edge to the live float.
            (heap.cons(word, 0), word ^ HIDE, dead.word() ^ HIDE)
        }
        #[inline(never)]
        fn check_live(heap: &mut NativeHeap, root: NativeWord, hidden: usize) {
            let value = heap.decode(root).expect("root cons survives");
            let float = value.car().expect("native car survives");
            assert_eq!(float.word() ^ HIDE, hidden);
            assert_eq!(float.as_float().expect("car is a float"), -123.5);
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        // Exercise typed float tracing beside a rooted frame object.
        let bridge_control = interpreter.selected_frame_value();
        interpreter.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let (root, live, dead) = make_graph(&mut heap);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[root],
            &mut interpreter,
            &environment,
        );
        check_live(&mut heap, root, live);
        assert!(
            heap.decode(dead ^ HIDE).is_err(),
            "the unrooted float must be swept"
        );
    }

    #[test]
    fn native_gc_keeps_float_arrays_across_blocks_and_collection_epochs() {
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let count = crate::lisp::alloc::FLOATS_PER_BLOCK * 3 + 17;
        let value = Value::vector((0..count).map(|index| Value::float(index as f64 - 123.25)));
        let root = heap.encode(&value).expect("native vector root");

        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[root],
                &mut interpreter,
                &environment,
            );
            let Kind::Vector(vector) = heap.decode(root).expect("vector survives").kind() else {
                panic!("native root remains a vector")
            };
            assert_eq!(vector.len(), count);
            for (index, value) in vector.slots().enumerate() {
                assert_eq!(value.as_float().expect("live float"), index as f64 - 123.25);
            }
        }
    }

    #[test]
    fn native_overlays_share_plist_and_interval_fields_with_bytecode() {
        extern "C" fn write_overlay(vector: NativeWord, plist: NativeWord) -> NativeWord {
            // Configured GNU layout: header/plist/buffer/interval at 0/8/16/24;
            // the interval's advancement bits follow its data word at byte 72.
            unsafe {
                let overlay = ((vector & !TAG_MASK) as *const NativeWord).add(1).read();
                let fields = (overlay & !TAG_MASK) as *mut NativeWord;
                fields.add(1).write(plist);
                let interval = fields.add(3).read() as *mut u8;
                let flags = interval.add(72);
                flags.write(flags.read() | 4);
                overlay
            }
        }
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter
            .insert_current_buffer("abcde")
            .expect("within BUF_BYTES_MAX");
        let overlay = crate::overlay::OverlayRef::new(false, false);
        overlay.move_to(interpreter.buffer, 2, 5);
        let value = Value::Overlay(overlay);
        let aliases = Value::vector([value, value]);
        let plist = Value::list([Value::symbol("native-overlay-property"), aliases]);
        let mut runtime = NativeRuntime::default();
        let mut second = NativeHeap::new();
        assert_eq!(
            runtime.heap.encode(&value).expect("encode overlay"),
            value.word()
        );
        assert_eq!(second.encode(&value).expect("second heap"), value.word());
        assert_eq!(
            second.decode(value.word()).expect("checked word").word(),
            value.word()
        );
        assert_eq!(
            unsafe { second.decode_live(value.word()) }
                .expect("live word")
                .word(),
            value.word()
        );
        assert!(
            second
                .decode((value.word() & !TAG_MASK) | TAG_STRING)
                .is_err()
        );
        assert_eq!(value.word() & TAG_MASK, TAG_VECTORLIKE);
        unsafe {
            let fields = (value.word() & !TAG_MASK) as *const NativeWord;
            assert_eq!(fields.read(), (1 << 62) | (4 << 24) | (2 << 12) | 1);
            assert_eq!(fields.add(2).read(), interpreter.buffer.identity());
            let node = fields.add(3).read() as *const NativeWord;
            assert_eq!(node.add(3).read(), 2);
            assert_eq!(node.add(4).read(), 5);
            assert_eq!(node.add(8).read(), value.word());
        }
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                write_overlay as *const c_void,
                NativeCallingConvention::Fixed,
                &[aliases, plist],
            )
            .expect("native overlay write");
        assert_eq!(result.word(), value.word());
        assert_eq!(overlay.plist().word(), plist.word());
        assert!(overlay.front_advance());
        assert_eq!(
            overlay
                .get_prop(&Value::symbol("native-overlay-property"))
                .expect("written property")
                .word(),
            aliases.word()
        );
        let code = crate::lisp::primitives::make_shared_string_value_with_multibyte(
            "\u{c0}\u{87}".to_owned(),
            None,
            false,
        );
        let function = crate::lisp::primitives::call(
            &mut interpreter,
            "make-byte-code",
            &[
                Value::Integer(0),
                code,
                Value::vector([value]),
                Value::Integer(1),
            ],
            &mut environment,
        )
        .expect("overlay-returning bytecode");
        assert_eq!(
            interpreter
                .call_function_value(function, None, &[], &mut environment)
                .expect("bytecode overlay word")
                .word(),
            value.word()
        );
        interpreter.buffer.borrow_mut().goto_char(2);
        interpreter
            .insert_current_buffer("λ")
            .expect("within BUF_BYTES_MAX");
        assert_eq!(overlay.bounds(), (3, 6));
    }

    #[test]
    fn native_overlay_roots_retain_plists_without_retaining_buffers_or_dead_cycles() {
        #[inline(never)]
        fn allocate() -> [usize; 5] {
            let buffer = crate::lisp::types::BufferRef::new(
                991,
                crate::buffer::Buffer::from_text("unregistered-overlay-owner", "abc"),
            );
            let live = crate::overlay::OverlayRef::new(false, true);
            live.move_to(buffer, 1, 3);
            live.put_prop(Value::symbol("self"), Value::Overlay(live));
            let dead = crate::overlay::OverlayRef::new(true, false);
            dead.put_prop(Value::symbol("self"), Value::Overlay(dead));
            [
                Value::Overlay(live),
                live.plist(),
                Value::Buffer(buffer),
                Value::Overlay(dead),
                dead.plist(),
            ]
            .map(|value| value.word() ^ HIDE)
        }
        #[inline(never)]
        fn retain(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack: *const NativeWord,
            hidden: [usize; 5],
        ) {
            heap.collect(stack, &[hidden[0] ^ HIDE], interpreter, environment);
            let value = heap.decode(hidden[0] ^ HIDE).expect("native overlay root");
            let Kind::Overlay(overlay) = value.kind() else {
                panic!("overlay")
            };
            assert!(
                overlay.is_dead(),
                "a rooted overlay does not mark its weak buffer"
            );
            assert_eq!(overlay.plist().word(), hidden[1] ^ HIDE);
            assert_eq!(
                overlay
                    .get_prop(&Value::symbol("self"))
                    .expect("live cycle")
                    .word(),
                value.word()
            );
            for word in &hidden[2..] {
                assert!(
                    heap.decode(word ^ HIDE).is_err(),
                    "unreachable buffer or cycle"
                );
            }
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let stack = 0;
        // The allocator is shared with preceding tests. Establish the byte
        // baseline after reclaiming their garbage, then require this test's
        // rooted node and eventual reclamation to change it by exactly 80.
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack),
            &[],
            &mut interpreter,
            &environment,
        );
        let before = crate::lisp::alloc::vectors::live_overlay_node_bytes();
        let hidden = allocate();
        crate::lisp::alloc::clobber_stack();
        retain(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack),
            hidden,
        );
        assert_eq!(
            crate::lisp::alloc::vectors::live_overlay_node_bytes(),
            before + 80
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack),
            &[],
            &mut interpreter,
            &environment,
        );
        for word in hidden {
            assert!(
                heap.decode(word ^ HIDE).is_err(),
                "last native root removed"
            );
        }
        assert_eq!(
            crate::lisp::alloc::vectors::live_overlay_node_bytes(),
            before
        );
    }

    #[test]
    fn native_markers_share_fields_with_buffer_marks_and_bytecode() {
        extern "C" fn move_mark(vector: NativeWord) -> NativeWord {
            // GNU's vector slot holds the actual PVEC_MARKER word. The C
            // layout probe records charpos at byte 32 and bytepos at byte 40.
            unsafe {
                let marker = ((vector & !TAG_MASK) as *const NativeWord).add(1).read();
                let fields = (marker & !TAG_MASK) as *mut NativeWord;
                fields.add(4).write(3);
                fields.add(5).write(4);
                let flags = fields.cast::<u8>().add(16);
                flags.write(flags.read() | 2);
                marker
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter
            .insert_current_buffer("aébc")
            .expect("within BUF_BYTES_MAX");
        let value = interpreter.buffer_mark_marker_value();
        let Kind::Marker(marker) = value.kind() else {
            panic!("mark marker");
        };
        interpreter
            .set_marker(marker, Some(1), Some(interpreter.current_buffer_id()))
            .expect("attach the buffer mark");
        let vector = Value::vector([value, value]);
        let mut runtime = NativeRuntime::default();
        let mut second = NativeHeap::new();
        assert_eq!(
            runtime
                .heap
                .encode(&value)
                .expect("encode canonical marker"),
            value.word()
        );
        assert_eq!(
            second
                .encode(&value)
                .expect("encode marker in another heap"),
            value.word()
        );
        assert_eq!(
            second
                .decode(value.word())
                .expect("decode the marker word")
                .word(),
            value.word()
        );
        assert_eq!(value.word() & TAG_MASK, TAG_VECTORLIKE);
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                move_mark as *const c_void,
                NativeCallingConvention::Fixed,
                &[vector],
            )
            .expect("mutate marker fields through native code");
        assert_eq!(result.word(), value.word());
        assert_eq!(marker.position(), Some(3));
        assert_eq!(marker.byte_position(), Some(4));
        assert_eq!(interpreter.buffer.borrow().mark(), Some(3));
        assert!(marker.insertion_type());

        // A Bconstant/Breturn program returns the very word native code wrote.
        let code = crate::lisp::primitives::make_shared_string_value_with_multibyte(
            "\u{c0}\u{87}".to_owned(),
            None,
            false,
        );
        let function = crate::lisp::primitives::call(
            &mut interpreter,
            "make-byte-code",
            &[
                Value::Integer(0),
                code,
                Value::vector([value]),
                Value::Integer(1),
            ],
            &mut environment,
        )
        .expect("construct marker-returning bytecode");
        let returned = interpreter
            .call_function_value(function, None, &[], &mut environment)
            .expect("execute marker-returning bytecode");
        assert_eq!(returned.word(), value.word());
        interpreter.buffer.borrow_mut().goto_char(3);
        interpreter
            .insert_current_buffer("λ")
            .expect("within BUF_BYTES_MAX");
        assert_eq!(marker.position(), Some(4));
        assert_eq!(marker.byte_position(), Some(6));
        assert_eq!(interpreter.buffer.borrow().mark(), Some(4));
    }

    #[test]
    fn canonical_markers_are_reclaimed_after_their_last_root_is_removed() {
        #[inline(never)]
        fn allocate(interpreter: &mut Interpreter) -> [usize; 2] {
            let retained = interpreter
                .copy_marker_value(&Value::Integer(1), false)
                .expect("allocate the retained marker");
            let unrooted = interpreter
                .copy_marker_value(&Value::Integer(1), true)
                .expect("allocate the unrooted marker");
            interpreter.set_global_binding("marker-reclamation-owner", Value::vector([retained]));
            [retained.word() ^ HIDE, unrooted.word() ^ HIDE]
        }

        #[inline(never)]
        fn check(hidden: usize, live: bool) {
            let address = (hidden ^ HIDE) & !TAG_MASK;
            assert_eq!(
                matches!(unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Marker),
                live
            );
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let stack_marker = 0;
        let hidden = allocate(&mut interpreter);
        for live in [true, false] {
            if !live {
                interpreter.set_global_binding("marker-reclamation-owner", Value::Nil);
            }
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check(hidden[0], live);
            check(hidden[1], false);
        }
    }

    #[test]
    fn native_remaining_object_kinds_use_their_ordinary_words_across_heaps() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        let mut mismatches = Vec::new();
        // Ordinary primitives create the objects. Check all remaining kinds
        // in one run, so an early bridge failure cannot conceal the others.
        for (primitive, arguments, expected_type) in [
            ("current-buffer", Vec::new(), "buffer"),
            ("make-marker", Vec::new(), "marker"),
            (
                "make-overlay",
                vec![Value::Integer(1), Value::Integer(1)],
                "overlay",
            ),
            ("make-char-table", vec![Value::Nil], "char-table"),
            ("selected-frame", Vec::new(), "frame"),
            ("frame-terminal", Vec::new(), "terminal"),
        ] {
            let value = crate::lisp::primitives::call(
                &mut interpreter,
                primitive,
                &arguments,
                &mut environment,
            )
            .expect("ordinary object constructor");
            interpreter.set_global_binding(&format!("word-identity-{expected_type}"), value);
            let actual_type = crate::lisp::primitives::call(
                &mut interpreter,
                "type-of",
                &[value],
                &mut environment,
            )
            .expect("ordinary type-of");
            assert_eq!(actual_type, Value::symbol(expected_type));
            let first_word = first.encode(&value).expect("first native heap");
            let second_word = second.encode(&value).expect("second native heap");
            if first_word != value.word() || second_word != value.word() {
                mismatches.push((expected_type, value.word(), first_word, second_word));
            }
        }
        assert!(
            mismatches.is_empty(),
            "ordinary, first-native and second-native words must identify the same objects: {mismatches:#x?}"
        );
    }

    #[test]
    fn native_hash_descriptors_call_captured_functions_and_restore_mutability() {
        use crate::lisp::alloc::vectors::hash_tables::{HashTableTest, LispHashTable};

        extern "C" fn call_hash(table: NativeWord, key: NativeWord) -> NativeWord {
            unsafe {
                let base = (table & !TAG_MASK) as *mut u8;
                let descriptor = base.add(32).cast::<*const HashTableTest>().read();
                Value::Integer(i64::from(((*descriptor).hash)(
                    key,
                    base.cast::<LispHashTable>(),
                )))
                .word()
            }
        }
        extern "C" fn call_compare(
            table: NativeWord,
            left: NativeWord,
            right: NativeWord,
        ) -> NativeWord {
            unsafe {
                let base = (table & !TAG_MASK) as *mut u8;
                let descriptor = base.add(32).cast::<*const HashTableTest>().read();
                ((*descriptor).compare.expect("custom comparator"))(left, right, base.cast())
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let name = Value::symbol("native-descriptor-test");
        crate::lisp::primitives::call(
            &mut interpreter,
            "define-hash-table-test",
            &[name, Value::symbol("equal"), Value::symbol("identity")],
            &mut environment,
        )
        .expect("define a custom test");
        let table = crate::lisp::primitives::make_hash_table_value(
            &mut interpreter,
            name,
            8,
            Value::Nil,
            Value::Nil,
            &environment,
        )
        .expect("custom table");
        let key = Value::Integer(-39);
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                call_hash as *const c_void,
                NativeCallingConvention::Fixed,
                &[table, key],
            )
            .expect("descriptor hash callback");
        assert_eq!(
            result,
            Value::Integer(i64::from(crate::lisp::primitives::reduce_hash_code(
                (key.word() >> 2) as u64
            )))
        );
        for (other, expected) in [("same", Value::T), ("different", Value::Nil)] {
            let result = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_compare as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[table, Value::string("same"), Value::string(other)],
                )
                .expect("descriptor comparison callback");
            assert_eq!(result, expected);
        }

        // Redefining the test affects subsequent tables only. The old
        // descriptor must still call its captured hash function.
        crate::lisp::primitives::call(
            &mut interpreter,
            "define-hash-table-test",
            &[name, Value::symbol("equal"), Value::symbol("error")],
            &mut environment,
        )
        .expect("redefine the test");
        let failing = crate::lisp::primitives::make_hash_table_value(
            &mut interpreter,
            name,
            8,
            Value::Nil,
            Value::Nil,
            &environment,
        )
        .expect("new descriptor");
        assert!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_hash as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[failing, Value::string("native hash callback error")],
                )
                .is_err()
        );
        let Kind::HashTable(failing_table) = failing.kind() else {
            unreachable!()
        };
        assert!(
            failing_table.is_mutable(),
            "unwinding restores table mutability"
        );
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_hash as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[table, Value::Integer(27)],
                )
                .expect("old descriptor still works after error"),
            Value::Integer(27)
        );
    }

    #[test]
    fn native_hash_tables_expose_the_authoritative_gnu_entry_array() {
        // lisp.h:Lisp_Hash_Table, verified with the configured GNU C
        // compiler: 72-byte payload; key_and_value at24, count at48 and
        // table_size at56. fns.c uses PVEC_HASH_TABLE (14), with no inline
        // Lisp slots. HASH_VALUE reads the actual out-of-line array.
        extern "C" fn replace_first_value(table: NativeWord, value: NativeWord) -> NativeWord {
            // The checked header and dimensions below precede this call.
            // There is no live Rust borrow of the array during the store.
            unsafe {
                let base = (table & !TAG_MASK) as *mut u8;
                let entries = base.add(24).cast::<*mut NativeWord>().read();
                entries.add(1).write(value);
            }
            table
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let first_key = Value::symbol("native-hash-first-key");
        let second_key = Value::Integer(-39);
        let table = crate::lisp::json::make_hash_table_with_capacity(
            &mut interpreter,
            "eq",
            vec![
                (first_key, Value::Integer(17)),
                (second_key, Value::Integer(29)),
            ],
            8,
        );
        let mut runtime = NativeRuntime::default();
        let word = runtime.heap.encode(&table).expect("ordinary table word");
        assert_eq!(word, table.word());
        assert_eq!(
            runtime
                .decode_relocation(word)
                .expect("checked native hash relocation"),
            table
        );
        let base = (word & !TAG_MASK) as *const u8;
        // Every vectorlike allocation has this header. Refuse the wrong
        // type before interpreting any subsequent byte as a GNU hash field.
        let header = unsafe { base.cast::<NativeWord>().read() };
        assert_eq!((header >> 24) & 0x3f, 14, "GNU PVEC_HASH_TABLE");
        assert_eq!(header & 0xfff, 0, "no inline Lisp slots");
        assert_eq!((header >> 12) & 0xfff, 8, "eight non-Lisp payload words");
        let (count, capacity, entries) = unsafe {
            (
                base.add(48).cast::<i32>().read(),
                base.add(56).cast::<i32>().read(),
                base.add(24).cast::<*const NativeWord>().read(),
            )
        };
        assert_eq!(count, 2);
        assert_eq!(capacity, 8);
        assert!(!entries.is_null());
        assert_eq!(unsafe { entries.read() }, first_key.word());
        assert_eq!(unsafe { entries.add(1).read() }, Value::Integer(17).word());
        assert_eq!(unsafe { entries.add(2).read() }, second_key.word());

        let replacement = Value::vector([table, Value::string("native-hash-payload")]);
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                replace_first_value as *const c_void,
                NativeCallingConvention::Fixed,
                &[table, replacement],
            )
            .expect("native hash value slot write");
        assert_eq!(result, table);
        let observed = crate::lisp::primitives::call(
            &mut interpreter,
            "gethash",
            &[first_key, table],
            &mut environment,
        )
        .expect("ordinary gethash observes the native store");
        assert_eq!(observed.word(), replacement.word());
        assert_eq!(crate::lisp::alloc::conservative_value(word), Some(table));
    }

    #[test]
    fn native_terminals_share_words_and_the_authoritative_parameter_slot() {
        extern "C" fn replace_parameters(
            terminal: NativeWord,
            parameters: NativeWord,
        ) -> NativeWord {
            // termhooks.h: param_alist is the first Lisp word after the header.
            unsafe {
                ((terminal & !TAG_MASK) as *mut NativeWord)
                    .add(1)
                    .write(parameters);
            }
            terminal
        }

        let mut interpreter = Interpreter::new();
        let other = Interpreter::new();
        let mut environment = Env::new();
        let terminal = crate::lisp::primitives::call(
            &mut interpreter,
            "frame-terminal",
            &[],
            &mut environment,
        )
        .expect("ordinary frame terminal");
        let Kind::Terminal(object) = terminal.kind() else {
            panic!("terminal object");
        };
        let other_terminal = Value::Terminal(other.terminals[0]);
        assert_eq!(object.id, other.terminals[0].id);
        assert_ne!(
            terminal, other_terminal,
            "ids cannot substitute for object identity"
        );

        let mut runtime = NativeRuntime::default();
        let mut second = NativeHeap::new();
        assert_eq!(
            runtime.heap.encode(&terminal).expect("first native owner"),
            terminal.word()
        );
        assert_eq!(
            second.encode(&terminal).expect("second native owner"),
            terminal.word()
        );
        assert_eq!(
            second
                .decode(terminal.word())
                .expect("ordinary terminal word"),
            terminal
        );
        let key = Value::symbol("shared-terminal-parameter");
        let payload = Value::vector([Value::Integer(73), terminal]);
        let parameters = Value::list([Value::cons(key, payload)]);
        let result = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                replace_parameters as *const c_void,
                NativeCallingConvention::Fixed,
                &[terminal, parameters],
            )
            .expect("native terminal parameter slot write");
        assert_eq!(result.word(), terminal.word());
        assert_eq!(object.param_alist.get().word(), parameters.word());
        let observed = crate::lisp::primitives::call(
            &mut interpreter,
            "terminal-parameter",
            &[terminal, key],
            &mut environment,
        )
        .expect("ordinary reader observes native slot write");
        assert_eq!(observed.word(), payload.word());
        assert_eq!(
            crate::lisp::alloc::conservative_value(terminal.word()),
            Some(terminal)
        );
    }

    #[test]
    fn deleted_terminal_parameters_survive_until_the_object_is_unreachable() {
        #[inline(never)]
        fn make_terminal(interpreter: &mut Interpreter) -> [usize; 3] {
            let object = crate::lisp::types::TerminalRef::new(
                interpreter.alloc_terminal_id(),
                crate::lisp::eval::terminal::TerminalState::initial(),
            );
            interpreter.terminals.insert(0, object);
            let payload =
                crate::lisp::alloc::cons_alone_in_new_block(Value::Integer(97), Value::Nil);
            let control =
                crate::lisp::alloc::cons_alone_in_new_block(Value::Integer(113), Value::Nil);
            object.set_parameter(Value::symbol("retained-terminal-value"), payload);
            [
                Value::Terminal(object).word(),
                payload.word(),
                control.word(),
            ]
            .map(|word| word ^ HIDE)
        }

        #[inline(never)]
        fn delete_and_root(interpreter: &mut Interpreter, heap: &mut NativeHeap, hidden: usize) {
            let terminal = heap.decode(hidden ^ HIDE).expect("live terminal");
            interpreter.set_global_binding("retained-dead-terminal", terminal);
            crate::lisp::primitives::call(
                interpreter,
                "delete-terminal",
                &[terminal, Value::T],
                &mut Env::new(),
            )
            .expect("delete terminal through its ordinary primitive");
            let Kind::Terminal(object) = terminal.kind() else {
                panic!("terminal object");
            };
            assert!(!object.borrow().live);
            assert!(
                !interpreter
                    .terminals
                    .iter()
                    .any(|live| live.ptr_eq(&object))
            );
        }

        #[inline(never)]
        fn check_objects(hidden: [usize; 3], retained: bool) {
            let address = (hidden[0] ^ HIDE) & !TAG_MASK;
            assert_eq!(
                matches!(
                    unsafe { crate::lisp::alloc::mem_find(address) },
                    Some(crate::lisp::alloc::Found::Vectorlike(header))
                        if header as usize == address
                            && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                                == crate::lisp::alloc::VectorTag::Terminal
                ),
                retained,
                "terminal object lifetime"
            );
            for (word, expected) in hidden[1..].iter().zip([retained, false]) {
                assert_eq!(
                    crate::lisp::alloc::cons_allocated_at((word ^ HIDE) & !TAG_MASK),
                    expected,
                    "parameter survives with its terminal; unrooted control is reclaimed"
                );
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let stack_marker = 0;
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        let baseline_vectors = interpreter.live_object_census().vectors;
        let hidden = make_terminal(&mut interpreter);
        for phase in 0..3 {
            if phase == 1 {
                delete_and_root(&mut interpreter, &mut heap, hidden[0]);
            } else if phase == 2 {
                interpreter.set_global_binding("retained-dead-terminal", Value::Nil);
            }
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut interpreter,
                &environment,
            );
            check_objects(hidden, phase != 2);
            assert_eq!(
                interpreter.live_object_census().vectors,
                baseline_vectors + usize::from(phase != 2),
                "a deleted but rooted terminal remains in the allocator census"
            );
        }
    }

    #[test]
    fn terminal_allocations_report_their_actual_vector_footprint() {
        let mut interpreter = Interpreter::new();
        let before = crate::lisp::types::census_live_vectors();
        let terminal = interpreter.install_dead_terminal();
        let after = crate::lisp::types::census_live_vectors();
        let bytes = (std::mem::size_of::<crate::lisp::alloc::vectors::VectorHeader>()
            + std::mem::size_of::<crate::lisp::types::TerminalValue>())
        .next_multiple_of(std::mem::size_of::<Value>());
        assert_eq!(after.count, before.count + 1);
        assert_eq!(
            after.slots,
            before.slots + bytes / std::mem::size_of::<Value>()
        );
        assert!(!terminal.borrow().live);
    }

    #[test]
    fn ordinary_buffer_references_use_one_object_word() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut current = || {
            crate::lisp::primitives::call(&mut interpreter, "current-buffer", &[], &mut environment)
                .expect("current-buffer returns its live object")
        };
        let first = current();
        let second = current();
        assert!(matches!(first.kind(), Kind::Buffer(_)));
        assert!(matches!(second.kind(), Kind::Buffer(_)));
        assert_eq!(
            first.word(),
            second.word(),
            "buffer.c:Fcurrent_buffer returns the same buffer object"
        );
    }

    #[test]
    fn native_builtins_use_their_own_words_and_subr_fields() {
        extern "C" fn invoke_unary_subr(subr: NativeWord, argument: NativeWord) -> NativeWord {
            // lisp.h:Lisp_Subr.function immediately follows its header.
            // The caller checks the subr's fixed unary arity before entering.
            unsafe {
                let target = ((subr - TAG_VECTORLIKE) as *const NativeWord).add(1).read();
                let function = std::mem::transmute::<
                    NativeWord,
                    unsafe extern "C" fn(NativeWord) -> NativeWord,
                >(target);
                function(argument)
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut other = NativeHeap::new();
        for (name, argument, expected) in [("identity", 41, 41), ("1+", -8, -7)] {
            let value = Value::BuiltinFunc(name.into());
            let word = runtime.heap.encode(&value).expect("builtin word");
            assert_eq!(word, value.word(), "no separate native builtin handle");
            assert_eq!(word & TAG_MASK, TAG_VECTORLIKE);
            let object = (word - TAG_VECTORLIKE) as *const u8;
            // GNU's static subrs have PVEC_SUBR (18) and no size/restsize.
            assert_eq!(
                unsafe { object.cast::<NativeWord>().read() },
                (1 << 62) | (18 << 24)
            );
            assert_eq!(unsafe { object.add(16).cast::<i16>().read() }, 1);
            assert_eq!(unsafe { object.add(18).cast::<i16>().read() }, 1);
            let c_name = unsafe { object.add(24).cast::<*const std::ffi::c_char>().read() };
            assert_eq!(
                unsafe { std::ffi::CStr::from_ptr(c_name) }.to_bytes(),
                name.as_bytes()
            );
            assert_eq!(Value::BuiltinFunc(name.to_owned().into()).word(), word);
            assert_eq!(
                other.decode(word).expect("independent native heap").word(),
                word
            );
            assert!(other.decode(word + size_of::<Value>()).is_err());
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        invoke_unary_subr as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[value, Value::Integer(argument)],
                    )
                    .expect("call the function stored on the actual subr"),
                Value::Integer(expected)
            );
        }
    }

    #[test]
    fn native_gc_keeps_static_builtins_with_remaining_bridge_handles() {
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let marker = interpreter.make_marker();
        interpreter.set_global_binding("subr-gc-marker", marker);
        let marker_word = heap.encode(&marker).expect("canonical marker");
        assert_eq!(marker_word, marker.word());

        let builtin = Value::BuiltinFunc("identity".into());
        interpreter.set_global_binding("subr-gc-saved-function", builtin);
        let word = heap.encode(&builtin).expect("canonical subr word");
        let stack_marker = 0;
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[word],
            &mut interpreter,
            &environment,
        );
        assert_eq!(heap.decode(word).expect("static subr survives"), builtin);
        assert_eq!(
            heap.decode(marker_word).expect("rooted marker survives"),
            marker
        );
    }

    #[test]
    fn native_finalizers_use_their_own_words_and_callback_slot() {
        extern "C" fn callback(finalizer: NativeWord) -> NativeWord {
            // lisp.h:Lisp_Finalizer.function is the word after its header.
            unsafe {
                ((finalizer - TAG_VECTORLIKE) as *const NativeWord)
                    .add(1)
                    .read()
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let mut other = NativeHeap::new();
        for function in [Value::symbol("ignore"), Value::symbol("list")] {
            let value = interpreter.make_finalizer(function);
            let word = runtime.heap.encode(&value).expect("finalizer word");
            assert_eq!(word, value.word(), "no separate native finalizer handle");
            assert_eq!(word & TAG_MASK, TAG_VECTORLIKE);
            let header = unsafe { ((word - TAG_VECTORLIKE) as *const NativeWord).read() };
            assert_eq!(header, (1 << 62) | (5 << 24) | (2 << 12) | 1);
            assert_eq!(
                other.decode(word).expect("independent native heap").word(),
                word
            );
            assert_eq!(
                runtime
                    .invoke(
                        &mut interpreter,
                        &mut environment,
                        callback as *const c_void,
                        NativeCallingConvention::Fixed,
                        &[value],
                    )
                    .expect("read the actual callback slot")
                    .word(),
                function.word()
            );
            assert!(other.decode(word + std::mem::size_of::<Value>()).is_err());
        }
    }

    #[test]
    fn finalizer_allocations_report_their_four_vector_words() {
        let mut interpreter = Interpreter::new();
        let function = Value::symbol("ignore");
        let before = crate::lisp::types::census_live_vectors();
        let value = interpreter.make_finalizer(function);
        let after = crate::lisp::types::census_live_vectors();
        assert_eq!(after.count, before.count + 1);
        assert_eq!(after.slots, before.slots + 4);
        assert!(matches!(value.kind(), Kind::Finalizer(_)));
    }

    #[test]
    fn native_finalizer_words_reach_the_lisp_marker_without_bridge_handles() {
        let mut interpreter = Interpreter::new();
        let finalizer = interpreter.make_finalizer(Value::symbol("ignore"));
        // Test the shared native-root handoff directly: conservative stack
        // scanning cannot conceal a missing PVEC_FINALIZER case.
        assert_eq!(
            crate::lisp::alloc::conservative_value(finalizer.word()),
            Some(finalizer)
        );
    }

    #[test]
    fn native_gc_finalizers_trace_callbacks_across_collectors_and_reclaim() {
        #[inline(never)]
        fn make_graph(owner: &mut Interpreter) -> [usize; 3] {
            let counter = Value::symbol("recorded-finalizer-runs");
            let body = Value::list([
                Value::symbol("setq"),
                counter,
                Value::list([Value::symbol("1+"), counter]),
            ]);
            let function = Value::lambda(Vec::new(), vec![body], Value::Nil);
            let object = owner.make_finalizer(function);
            let unreachable = Value::vector([Value::Integer(83)]);
            owner.set_global_binding("kept-finalizer", object);
            [object.word(), function.word(), unreachable.word()].map(|word| word ^ HIDE)
        }

        #[inline(never)]
        fn check_payloads(heap: &mut NativeHeap, hidden: [usize; 3], live: bool) {
            for &word in &hidden[..2] {
                assert_eq!(heap.decode(word ^ HIDE).is_ok(), live);
            }
            assert!(
                heap.decode(hidden[2] ^ HIDE).is_err(),
                "unreachable control"
            );
            if live {
                let Kind::Finalizer(object) = heap
                    .decode(hidden[0] ^ HIDE)
                    .expect("live finalizer allocation")
                    .kind()
                else {
                    panic!("canonical finalizer")
                };
                assert_eq!(object.function().word(), hidden[1] ^ HIDE);
            }
        }

        #[inline(never)]
        fn run_callbacks(owner: &mut Interpreter) {
            owner
                .run_doomed_finalizers(&mut Env::new())
                .expect("callback");
            assert_eq!(
                owner.global_binding_value("recorded-finalizer-runs"),
                Some(Value::Integer(1))
            );
        }

        let mut owner = Interpreter::new();
        let mut collector = Interpreter::new();
        let mut heap = NativeHeap::new();
        let bridge_control = owner.selected_frame_value();
        owner.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let environment = Env::new();
        owner.set_global_binding("recorded-finalizer-runs", Value::Integer(0));
        let hidden = make_graph(&mut owner);
        let stack_marker = 0;

        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut collector,
            &environment,
        );
        check_payloads(&mut heap, hidden, true);
        assert!(!owner.doomed_finalizers_pending());
        assert_eq!(
            owner.global_binding_value("recorded-finalizer-runs"),
            Some(Value::Integer(0))
        );

        owner.set_global_binding("kept-finalizer", Value::Nil);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut collector,
            &environment,
        );
        assert!(
            owner.doomed_finalizers_pending(),
            "the foreign collector queues the owning state's callback"
        );
        check_payloads(&mut heap, hidden, true);
        run_callbacks(&mut owner);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut collector,
            &environment,
        );
        check_payloads(&mut heap, hidden, false);
        run_callbacks(&mut owner);
        assert_eq!(
            heap.decode(bridge_control.word())
                .expect("rooted frame survives"),
            bridge_control
        );
    }

    #[test]
    fn image_clones_copy_finalizer_callback_cycles_without_sharing_list_state() {
        let mut source = Interpreter::new();
        let value = source.make_finalizer(Value::Nil);
        let Kind::Finalizer(object) = value.kind() else {
            unreachable!()
        };
        let vector = Value::vector([value]);
        object.set_function(Value::lambda(Vec::new(), vec![vector], Value::Nil));
        source.set_global_binding("finalizer-copy-root", vector);

        let cloned = source.deep_clone_image();
        let copied_vector = cloned
            .global_binding_value("finalizer-copy-root")
            .expect("copied global root");
        let Kind::Vector(slots) = copied_vector.kind() else {
            panic!("copied vector")
        };
        let Kind::Finalizer(copied) = slots.get(0).expect("copied finalizer slot").kind() else {
            panic!("copied finalizer")
        };
        assert_ne!(copied, object);
        assert_eq!(source.finalizer_objects(), vec![object]);
        assert_eq!(cloned.finalizer_objects(), vec![copied]);
        let Kind::Closure(function) = copied.function().kind() else {
            panic!("copied callback")
        };
        assert_eq!(
            function.body().car().expect("copied callback body").word(),
            copied_vector.word()
        );
        copied.set_function(Value::Nil);
        assert!(
            !object.function().is_nil(),
            "the template callback is independent"
        );
        drop(cloned);
        assert_eq!(source.finalizer_objects(), vec![object]);
    }

    #[test]
    fn native_reads_cons_fields_reached_through_canonical_vector_slots() {
        extern "C" fn read_car(vector: NativeWord) -> NativeWord {
            // lisp.h: AREF reads the slot after the vector header; XCAR
            // reads the first word of the reached cons. Neither operation
            // crosses a primitive wrapper or prepares a second cons view.
            unsafe {
                let slot = ((vector - TAG_VECTORLIKE) as *const NativeWord).add(1);
                let cons = (*slot - TAG_CONS) as *const NativeCons;
                (*cons).car()
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        for leaf in [
            Value::Integer(37),
            Value::symbol("cons-reached-through-vector"),
            Value::list([Value::Integer(19), Value::Integer(73)]),
        ] {
            let cons = Value::cons(leaf, Value::Integer(31));
            let vector = Value::vector([cons]);
            let result = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    read_car as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[vector],
                )
                .expect("native field read through a canonical vector slot");
            assert_eq!(result.word(), leaf.word());
        }
    }

    #[test]
    fn native_char_tables_share_words_and_expose_gnu_inline_fields() {
        use crate::lisp::types::CharTableRef;

        unsafe extern "C" fn replace_ascii(table: NativeWord, value: NativeWord) -> NativeWord {
            // GNU Lisp_Char_Table: header, default, parent, purpose, ASCII,
            // 64 contents, extras. Lisp_Sub_Char_Table: header, i32 depth/min,
            // then Lisp words. No interpreter lookup or synchronization.
            unsafe {
                let root = (table - TAG_VECTORLIKE) as *mut NativeWord;
                let leaf = (*root.add(4) - TAG_VECTORLIKE) as *mut NativeWord;
                *leaf.add(2 + 65) = value;
                *root.add(1 + 68) = value;
                *root.add(1) = value;
                table
            }
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let table = CharTableRef::new(Value::symbol("native-char-table"), Value::Nil, 2);
        table.set(65, Value::Integer(19));
        let Kind::SubCharTable(leaf) = table.slot(3).kind() else {
            panic!("ASCII leaf")
        };
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        for value in [Value::CharTable(table), Value::SubCharTable(leaf)] {
            let word = first.encode(&value).expect("canonical char-table word");
            assert_eq!(word, value.word());
            assert_eq!(second.encode(&value).expect("another heap"), word);
            assert_eq!(first.decode(word).expect("checked char-table").word(), word);
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("rooted char-table")
                    .word(),
                word
            );
            assert!(first.decode(word - TAG_VECTORLIKE + TAG_FLOAT).is_err());
            assert!(first.decode(word + std::mem::size_of::<Value>()).is_err());
        }
        let root = (Value::CharTable(table).word() - TAG_VECTORLIKE) as *const NativeWord;
        let sub = (Value::SubCharTable(leaf).word() - TAG_VECTORLIKE) as *const NativeWord;
        unsafe {
            assert_eq!(*root & 0xfff, 70);
            assert_eq!((*root >> 24) & 0x3f, 32);
            assert_eq!(*root.add(3), table.purpose().word());
            assert_eq!((*sub >> 24) & 0x3f, 33);
            assert_eq!(*sub.add(1).cast::<i32>(), 3);
            assert_eq!(*sub.add(1).cast::<i32>().add(1), 0);
        }
        let replacement = Value::vector([Value::Integer(73)]);
        let mut runtime = NativeRuntime::default();
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                replace_ascii as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::CharTable(table), replacement],
            )
            .expect("native field stores");
        assert_eq!(returned.word(), Value::CharTable(table).word());
        assert_eq!(table.get(65).word(), replacement.word());
        assert_eq!(table.get(900).word(), replacement.word());
        assert_eq!(
            table.extra(0).expect("first extra slot").word(),
            replacement.word()
        );
    }

    #[test]
    fn native_char_table_stores_invalidate_warm_regexp_syntax_caches() {
        use crate::lisp::types::CharTableRef;

        // What comp.c emits for `(aset table ?a value)': a call of the `aset'
        // subr through the native subr table. GNU's native compiler inlines
        // only car/cdr/setcar/setcdr and a few predicates and arithmetic
        // operations, so native code reaches a char table's slots only
        // through such calls; the descriptor mutation below covers the
        // inlined `setcar'.
        unsafe extern "C" fn replace_ascii(table: NativeWord, value: NativeWord) -> NativeWord {
            let aset = super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == "aset")
                .expect("aset belongs to the configured GNU ABI");
            invoke_subr(aset, &[table, Value::Integer(97).word(), value]);
            table
        }

        fn matches_word(interpreter: &mut Interpreter, environment: &mut Env) -> Value {
            crate::lisp::primitives::call(
                interpreter,
                "string-match",
                &[Value::string("\\`\\w\\'"), Value::string("a")],
                environment,
            )
            .expect("match with the current syntax table")
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        interpreter.set_global_binding_key(symbol_key!("case-fold-search"), Value::Nil);
        let punctuation = Value::cons(Value::Integer(1), Value::Nil);
        let word = Value::cons(Value::Integer(2), Value::Nil);
        let table = CharTableRef::new(Value::symbol("syntax-table"), punctuation, 0);
        table.set(97, punctuation);
        interpreter.set_current_syntax_table(table);
        for _ in 0..2 {
            assert_eq!(matches_word(&mut interpreter, &mut environment), Value::Nil);
        }

        let mut runtime = NativeRuntime::default();
        for (descriptor, expected) in [
            (word, Value::Integer(0)),
            (punctuation, Value::Nil),
            (word, Value::Integer(0)),
        ] {
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    replace_ascii as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::CharTable(table), descriptor],
                )
                .expect("native syntax field store");
            // The first query must invalidate the old rendering; the second
            // exercises its newly warmed cache without a Rust table setter.
            for _ in 0..2 {
                assert_eq!(matches_word(&mut interpreter, &mut environment), expected);
            }
        }
        // A descriptor's identity can stay unchanged while its class changes.
        word.set_car(Value::Integer(1))
            .expect("mutate shared descriptor");
        assert_eq!(matches_word(&mut interpreter, &mut environment), Value::Nil);
    }

    #[test]
    fn native_symbol_tests_and_function_cell_reads_answer_as_their_subrs() {
        // What comp.c emits for `symbolp', `symbol-function' and `fboundp':
        // calls through the native subr table.  A symbol cell's word and a
        // word that is not vectorlike are answered before the general
        // entry; nil, a symbol with position and the rest take it.
        fn subr(name: &str) -> usize {
            super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("the subr belongs to the configured GNU ABI")
        }
        unsafe extern "C" fn probe(
            defined: NativeWord,
            void: NativeWord,
            cons: NativeWord,
        ) -> NativeWord {
            let (symbolp, function, fboundp) =
                (subr("symbolp"), subr("symbol-function"), subr("fboundp"));
            let results = [
                invoke_subr(symbolp, &[defined]),
                invoke_subr(symbolp, &[cons]),
                invoke_subr(symbolp, &[Value::Integer(3).word()]),
                invoke_subr(symbolp, &[0]),
                invoke_subr(function, &[defined]),
                invoke_subr(function, &[void]),
                invoke_subr(fboundp, &[defined]),
                invoke_subr(fboundp, &[void]),
                invoke_subr(fboundp, &[0]),
            ];
            invoke_subr(subr("list"), &results)
        }
        // The same calls through the table's entries, which generated code
        // calls (the subrs' own direct targets).
        unsafe extern "C" fn table_probe(
            defined: NativeWord,
            void: NativeWord,
            cons: NativeWord,
        ) -> NativeWord {
            let entry = |name: &str| -> extern "C" fn(NativeWord) -> NativeWord {
                // SAFETY: each of these subrs takes one fixed argument.
                unsafe { std::mem::transmute(native_subr_address(subr(name))) }
            };
            let (symbolp, function, fboundp) =
                (entry("symbolp"), entry("symbol-function"), entry("fboundp"));
            let results = [
                symbolp(defined),
                symbolp(cons),
                symbolp(Value::Integer(3).word()),
                symbolp(0),
                function(defined),
                function(void),
                fboundp(defined),
                fboundp(void),
                fboundp(0),
            ];
            invoke_subr(subr("list"), &results)
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let defined = Value::symbol("emaxx-native-probe-defined");
        let void = Value::symbol("emaxx-native-probe-void");
        crate::lisp::primitives::call(
            &mut interpreter,
            "fset",
            &[defined, Value::symbol("car")],
            &mut environment,
        )
        .expect("fset the probe");
        let cons = Value::cons(Value::Integer(1), Value::Nil);
        let mut runtime = NativeRuntime::default();
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[defined, void, cons],
            )
            .expect("native symbol tests");
        let words: Vec<NativeWord> = returned
            .to_vec()
            .expect("a proper list")
            .iter()
            .map(|value| value.word())
            .collect();
        let (t, nil) = (Value::T.word(), Value::Nil.word());
        let car = Value::symbol("car").word();
        assert_eq!(words, [t, nil, nil, t, car, nil, t, nil, nil]);

        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                table_probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[defined, void, cons],
            )
            .expect("native symbol tests through the table");
        let words: Vec<NativeWord> = returned
            .to_vec()
            .expect("a proper list")
            .iter()
            .map(|value| value.word())
            .collect();
        assert_eq!(words, [t, nil, nil, t, car, nil, t, nil, nil]);
        // A wrong type takes the subr's own entry, which signals.
        unsafe extern "C" fn fboundp_of(value: NativeWord) -> NativeWord {
            let fboundp: extern "C" fn(NativeWord) -> NativeWord =
                // SAFETY: `fboundp' takes one fixed argument.
                unsafe { std::mem::transmute(native_subr_address(subr("fboundp"))) };
            fboundp(value)
        }
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                fboundp_of as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::Integer(3)],
            )
            .expect_err("fboundp of an integer signals");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("symbolp"),
                Value::Integer(3),
            ])
        );
    }

    #[test]
    fn native_aref_aset_type_of_and_autoload_do_load_answer_as_their_subrs() {
        // What generated code calls for `aref', `aset', `type-of' and
        // `autoload-do-load': the table's entries.  A vector's or a
        // record's slot is read and stored in place, a record's type
        // is its class's name, and FUNDEF that is no autoload form is
        // returned; the rest take each subr's own entry.
        fn entry(name: &str) -> *mut c_void {
            native_subr_address(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == name)
                    .expect("the subr belongs to the configured GNU ABI"),
            )
        }
        unsafe extern "C" fn probe(
            vector: NativeWord,
            record: NativeWord,
            classed: NativeWord,
            string: NativeWord,
        ) -> NativeWord {
            // SAFETY: each entry's own fixed arity.
            let aref: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("aref")) };
            let aset: extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("aset")) };
            let type_of: extern "C" fn(NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("type-of")) };
            let do_load: extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("autoload-do-load")) };
            let fixnum = |n: i64| Value::Integer(n).word();
            let autoload = Value::list([Value::symbol("autoload"), Value::string("no-such-file")]);
            let results = [
                aref(vector, fixnum(1)),
                aset(vector, fixnum(1), fixnum(9)),
                aref(vector, fixnum(1)),
                aref(record, fixnum(0)),
                aset(record, fixnum(2), fixnum(7)),
                aref(record, fixnum(2)),
                aref(string, fixnum(1)),
                type_of(record),
                type_of(classed),
                type_of(vector),
                do_load(fixnum(3), 0, 0),
                do_load(vector, 0, 0),
                // An autoload of a function asked for a macro is returned
                // unloaded by the subr's own entry.
                do_load(
                    autoload.word(),
                    Value::symbol("probe").word(),
                    Value::symbol("macro").word(),
                ),
            ];
            invoke_subr(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == "list")
                    .expect("list"),
                &results,
            )
        }
        unsafe extern "C" fn out_of_range(vector: NativeWord) -> NativeWord {
            // SAFETY: `aref' takes two fixed arguments.
            let aref: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("aref")) };
            aref(vector, Value::Integer(5).word())
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let vector = Value::vector([Value::Integer(1), Value::Integer(2), Value::Integer(3)]);
        let call = |interpreter: &mut Interpreter, environment: &mut Env, name, args: &[Value]| {
            crate::lisp::primitives::call(interpreter, name, args, environment).expect(name)
        };
        let record = call(
            &mut interpreter,
            &mut environment,
            "record",
            &[
                Value::symbol("probe-type"),
                Value::Integer(1),
                Value::Integer(2),
            ],
        );
        let class = call(
            &mut interpreter,
            &mut environment,
            "record",
            &[Value::symbol("probe-class"), Value::symbol("probe-name")],
        );
        let classed = call(&mut interpreter, &mut environment, "record", &[class]);
        let string = Value::string("abc");
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[vector, record, classed, string],
            )
            .expect("native array and type probes");
        let items = returned.to_vec().expect("a proper list");
        assert_eq!(
            items[..7],
            [
                Value::Integer(2),
                Value::Integer(9),
                Value::Integer(9),
                Value::symbol("probe-type"),
                Value::Integer(7),
                Value::Integer(7),
                Value::Integer(i64::from(b'b')),
            ]
        );
        assert_eq!(
            items[7..10],
            [
                Value::symbol("probe-type"),
                Value::symbol("probe-name"),
                Value::symbol("vector"),
            ]
        );
        assert_eq!(items[10], Value::Integer(3));
        assert_eq!(items[11], vector);
        assert_eq!(
            items[12].to_vec().expect("the autoload form").first(),
            Some(&Value::symbol("autoload"))
        );

        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                out_of_range as *const c_void,
                NativeCallingConvention::Fixed,
                &[vector],
            )
            .expect_err("aref past the end signals");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("args-out-of-range"),
                vector,
                Value::Integer(5)
            ])
        );
    }

    #[test]
    fn native_char_table_reads_and_functionp_answer_as_their_subrs() {
        // What generated code calls for `aref' of a char-table,
        // `char-table-extra-slot' and `functionp': the table's entries.
        // CHAR_TABLE_REF falls to the default and the parent for an ASCII
        // and another character alike; FUNCTIONP follows the symbol's
        // function cell.  A bad character or slot takes each subr's own
        // entry, which signals.
        fn entry(name: &str) -> *mut c_void {
            native_subr_address(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == name)
                    .expect("the subr belongs to the configured GNU ABI"),
            )
        }
        unsafe extern "C" fn probe(table: NativeWord) -> NativeWord {
            // SAFETY: each entry's own fixed arity.
            let aref: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("aref")) };
            let extra_slot: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("char-table-extra-slot")) };
            let functionp: extern "C" fn(NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("functionp")) };
            let fixnum = |n: i64| Value::Integer(n).word();
            let lambda = Value::list([Value::symbol("lambda"), Value::Nil]);
            let results = [
                aref(table, fixnum(i64::from(b'a'))),
                aref(table, fixnum(0x3b1)),
                aref(table, fixnum(i64::from(b'b'))),
                aref(table, fixnum(0x4e00)),
                extra_slot(table, fixnum(1)),
                extra_slot(table, fixnum(0)),
                functionp(Value::symbol("car").word()),
                functionp(lambda.word()),
                functionp(Value::symbol("when").word()),
                functionp(fixnum(3)),
            ];
            invoke_subr(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == "list")
                    .expect("list"),
                &results,
            )
        }
        unsafe extern "C" fn bad_slot(table: NativeWord) -> NativeWord {
            // SAFETY: `char-table-extra-slot' takes two fixed arguments.
            let extra_slot: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("char-table-extra-slot")) };
            extra_slot(table, Value::Integer(2).word())
        }
        unsafe extern "C" fn bad_character(table: NativeWord) -> NativeWord {
            // SAFETY: `aref' takes two fixed arguments.
            let aref: extern "C" fn(NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("aref")) };
            aref(table, Value::Integer(-1).word())
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let call = |interpreter: &mut Interpreter, environment: &mut Env, name, args: &[Value]| {
            crate::lisp::primitives::call(interpreter, name, args, environment).expect(name)
        };
        let purpose = Value::symbol("probe-char-table");
        call(
            &mut interpreter,
            &mut environment,
            "put",
            &[
                purpose,
                Value::symbol("char-table-extra-slots"),
                Value::Integer(2),
            ],
        );
        let table = call(
            &mut interpreter,
            &mut environment,
            "make-char-table",
            &[purpose, Value::Nil],
        );
        let parent = call(
            &mut interpreter,
            &mut environment,
            "make-char-table",
            &[purpose, Value::symbol("inherited")],
        );
        call(
            &mut interpreter,
            &mut environment,
            "set-char-table-parent",
            &[table, parent],
        );
        for (character, value) in [(i64::from(b'a'), "ascii"), (0x3b1, "alpha")] {
            call(
                &mut interpreter,
                &mut environment,
                "aset",
                &[table, Value::Integer(character), Value::symbol(value)],
            );
        }
        call(
            &mut interpreter,
            &mut environment,
            "set-char-table-extra-slot",
            &[table, Value::Integer(1), Value::symbol("extra")],
        );
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[table],
            )
            .expect("native char-table and functionp probes");
        assert_eq!(
            returned.to_vec().expect("a proper list"),
            [
                Value::symbol("ascii"),
                Value::symbol("alpha"),
                Value::symbol("inherited"),
                Value::symbol("inherited"),
                Value::symbol("extra"),
                Value::Nil,
                Value::T,
                Value::T,
                Value::Nil,
                Value::Nil,
            ]
        );

        let bad: [(unsafe extern "C" fn(NativeWord) -> NativeWord, Value); 2] = [
            (
                bad_slot,
                Value::list([Value::symbol("args-out-of-range"), table, Value::Integer(2)]),
            ),
            (
                bad_character,
                Value::list([
                    Value::symbol("wrong-type-argument"),
                    Value::symbol("characterp"),
                    Value::Integer(-1),
                ]),
            ),
        ];
        for (probe, expected) in bad {
            let error = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    probe as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[table],
                )
                .expect_err("the subr's own entry signals");
            assert_eq!(crate::lisp::eval::error_condition_value(&error), expected);
        }
    }

    #[test]
    fn native_gethash_and_puthash_use_the_subrs_own_lookup() {
        fn entry(name: &str) -> *mut c_void {
            native_subr_address(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == name)
                    .expect("the subr belongs to the configured GNU ABI"),
            )
        }
        unsafe extern "C" fn probe(table: NativeWord, key: NativeWord) -> NativeWord {
            // SAFETY: both subrs take three fixed arguments.
            let gethash: extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("gethash")) };
            let puthash: extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("puthash")) };
            let default = Value::symbol("missing").word();
            let results = [
                gethash(key, table, default),
                puthash(key, Value::Integer(5).word(), table),
                gethash(key, table, default),
                gethash(key, table, 0),
            ];
            invoke_subr(
                super::super::abi::native_subrs()
                    .iter()
                    .position(|subroutine| subroutine.name == "list")
                    .expect("list"),
                &results,
            )
        }
        unsafe extern "C" fn not_a_table(value: NativeWord) -> NativeWord {
            // SAFETY: `gethash' takes three fixed arguments.
            let gethash: extern "C" fn(NativeWord, NativeWord, NativeWord) -> NativeWord =
                unsafe { std::mem::transmute(entry("gethash")) };
            gethash(value, value, 0)
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let table = crate::lisp::primitives::call(
            &mut interpreter,
            "make-hash-table",
            &[Value::symbol(":test"), Value::symbol("equal")],
            &mut environment,
        )
        .expect("make-hash-table");
        // An `equal' key that is not the stored word.
        let key = Value::string("key");
        crate::lisp::primitives::call(
            &mut interpreter,
            "puthash",
            &[Value::string("other"), Value::Integer(1), table],
            &mut environment,
        )
        .expect("puthash");
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[table, key],
            )
            .expect("native hash table probes");
        assert_eq!(
            returned.to_vec().expect("a proper list"),
            vec![
                Value::symbol("missing"),
                Value::Integer(5),
                Value::Integer(5),
                Value::Integer(5),
            ]
        );
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "gethash",
                &[Value::string("key"), table],
                &mut environment,
            )
            .expect("gethash"),
            Value::Integer(5)
        );
        let error = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                not_a_table as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::Integer(3)],
            )
            .expect_err("gethash of a fixnum table signals");
        assert_eq!(
            crate::lisp::eval::error_condition_value(&error),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("hash-table-p"),
                Value::Integer(3),
            ])
        );
    }

    #[test]
    fn native_string_length_and_fixnum_extrema_answer_as_their_subrs() {
        // `length' of a string reads its character count in place, and
        // `min' and `max' of two fixnums return the winning argument;
        // a float takes the general entry.
        fn subr(name: &str) -> usize {
            super::super::abi::native_subrs()
                .iter()
                .position(|subroutine| subroutine.name == name)
                .expect("the subr belongs to the configured GNU ABI")
        }
        unsafe extern "C" fn probe(ascii: NativeWord, multibyte: NativeWord) -> NativeWord {
            let fixnum = |value: i64| Value::Integer(value).word();
            // The link-table entries native code calls, at the MANY ABI.
            let entry =
                |name: &str| -> unsafe extern "C" fn(isize, *const NativeWord) -> NativeWord {
                    // SAFETY: `min' and `max' are MANY subrs.
                    unsafe { std::mem::transmute(native_subr_address(subr(name))) }
                };
            let (min, max) = (entry("min"), entry("max"));
            let call = |entry: unsafe extern "C" fn(isize, *const NativeWord) -> NativeWord,
                        arguments: [NativeWord; 2]| unsafe {
                entry(2, arguments.as_ptr())
            };
            let results = [
                direct_native_length(ascii),
                direct_native_length(multibyte),
                call(min, [fixnum(3), fixnum(2)]),
                call(max, [fixnum(3), fixnum(2)]),
                call(max, [fixnum(-1), fixnum(-4)]),
                call(min, [fixnum(2), Value::float(2.5).word()]),
            ];
            invoke_subr(subr("list"), &results)
        }

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let returned = runtime
            .invoke(
                &mut interpreter,
                &mut environment,
                probe as *const c_void,
                NativeCallingConvention::Fixed,
                &[Value::string("undo"), Value::string("ünd…")],
            )
            .expect("native length and extrema");
        assert_eq!(
            returned.to_vec().expect("a proper list"),
            [4, 4, 2, 3, -1, 2].map(Value::Integer)
        );
    }

    #[test]
    fn native_char_table_gc_traces_inline_slots_and_reclaims_detached_graphs() {
        use crate::lisp::types::CharTableRef;

        #[inline(never)]
        fn make_graph() -> [usize; 7] {
            let table = CharTableRef::new(Value::Nil, Value::Nil, 1);
            let parent = CharTableRef::new(Value::Nil, Value::Nil, 0);
            let child = Value::vector([Value::CharTable(table)]);
            table.set_parent(Some(parent));
            table.set_extra(0, child);
            parent.set(700, child);
            let sub = parent.slot(4);
            let dead = CharTableRef::new(Value::Nil, Value::Nil, 1);
            let dead_child = Value::vector([Value::CharTable(dead)]);
            dead.set_extra(0, dead_child);
            let overwritten = Value::vector([Value::Integer(23)]);
            table.set(65, overwritten);
            table.set(65, Value::Nil);
            [
                Value::CharTable(table),
                Value::CharTable(parent),
                child,
                sub,
                Value::CharTable(dead),
                dead_child,
                overwritten,
            ]
            .map(|v| v.word() ^ HIDE)
        }

        #[inline(never)]
        fn collect_live(
            heap: &mut NativeHeap,
            interp: &mut Interpreter,
            env: &Env,
            stack: *const NativeWord,
            hidden: [usize; 7],
        ) {
            heap.collect(stack, &[hidden[0] ^ HIDE], interp, env);
            for word in &hidden[..4] {
                assert!(heap.decode(word ^ HIDE).is_ok(), "reachable field");
            }
            for word in &hidden[4..] {
                assert!(heap.decode(word ^ HIDE).is_err(), "unreachable field");
            }
            let Kind::CharTable(table) = heap
                .decode(hidden[0] ^ HIDE)
                .expect("root table survived")
                .kind()
            else {
                panic!("table")
            };
            assert_eq!(table.get(700).word(), hidden[2] ^ HIDE);
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let hidden = make_graph();
        crate::lisp::alloc::clobber_stack();
        collect_live(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
            hidden,
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        for word in &hidden[..4] {
            assert!(
                heap.decode(word ^ HIDE).is_err(),
                "formerly reachable graph"
            );
        }
    }

    #[test]
    fn interpreted_closure_allocation_charges_its_gnu_lisp_words() {
        // The byte total is the runtime's, as the census is
        // (`alloc::live_conses'), but its reader is the allocator's own,
        // so the test takes the runtime before its first read.
        crate::lisp::runtime::ensure_held();
        let measured: Vec<_> = (3..=6)
            .map(|len| {
                let before = lisp_allocated_bytes();
                let closure = crate::lisp::alloc::ClosureRef::allocate(&vec![Value::Nil; len]);
                let charged = lisp_allocated_bytes() - before;
                assert_eq!(closure.public_len(), len);
                (len, charged)
            })
            .collect();
        println!("closure allocation charge (slots, bytes): {measured:?}");
        for (len, charged) in measured {
            assert_eq!(charged as usize, (len + 1) * std::mem::size_of::<Value>());
        }
    }

    #[test]
    fn native_vectors_and_interpreted_closures_share_words_across_heaps() {
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        let cycle = Value::vector([Value::Nil]);
        let Kind::Vector(vector) = cycle.kind() else {
            unreachable!("constructed vector")
        };
        vector.set(0, cycle);
        for value in [
            Value::vector([]),
            Value::vector([Value::Integer(19), Value::float(73.5)]),
            cycle,
            Value::lambda(Vec::new(), vec![Value::Integer(73)], Value::Nil),
        ] {
            let word = first.encode(&value).expect("canonical vectorlike word");
            assert_eq!(word, value.word());
            assert_eq!(word & TAG_MASK, TAG_VECTORLIKE);
            assert_eq!(second.encode(&value).expect("another native heap"), word);
            assert_eq!(first.decode(word).expect("checked read").word(), word);
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("rooted direct read")
                    .word(),
                word
            );
            assert!(first.decode(word - TAG_VECTORLIKE + TAG_FLOAT).is_err());
            assert!(first.decode(word + std::mem::size_of::<Value>()).is_err());
        }
    }

    #[test]
    fn native_gc_traces_direct_vector_closure_cycles_and_reclaims_them() {
        #[inline(never)]
        fn make_graph(heap: &mut NativeHeap) -> [usize; 5] {
            let value = Value::vector([Value::Nil, Value::Nil]);
            let closure = Value::lambda(Vec::new(), vec![value], Value::Nil);
            let Kind::Vector(vector) = value.kind() else {
                unreachable!("constructed vector")
            };
            vector.set(0, closure);
            vector.set(1, value);
            let dead_vector = Value::vector([Value::Integer(19)]);
            let dead_closure = Value::lambda(Vec::new(), vec![Value::Integer(73)], Value::Nil);
            let root_word = heap.encode(&value).expect("direct vector");
            [
                heap.cons(root_word, 0) ^ HIDE,
                value.word() ^ HIDE,
                closure.word() ^ HIDE,
                dead_vector.word() ^ HIDE,
                dead_closure.word() ^ HIDE,
            ]
        }

        #[inline(never)]
        fn collect_live_graph(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: [usize; 5],
        ) {
            heap.collect(stack_marker, &[hidden[0] ^ HIDE], interpreter, environment);
            let value = heap.decode(hidden[1] ^ HIDE).expect("vector survives");
            let closure = heap.decode(hidden[2] ^ HIDE).expect("closure survives");
            let Kind::Vector(vector) = value.kind() else {
                panic!("retained vector")
            };
            assert!(vector.get(0).expect("closure slot").eq_value(closure));
            assert!(vector.get(1).expect("cycle slot").eq_value(value));
            let Kind::Closure(function) = closure.kind() else {
                panic!("retained interpreted closure")
            };
            assert!(
                function
                    .body()
                    .car()
                    .expect("shared body form")
                    .eq_value(value)
            );
            assert!(heap.decode(hidden[3] ^ HIDE).is_err());
            assert!(heap.decode(hidden[4] ^ HIDE).is_err());
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let bridge_control = interpreter.selected_frame_value();
        interpreter.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let hidden = make_graph(&mut heap);
        crate::lisp::alloc::clobber_stack();
        collect_live_graph(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
            hidden,
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(heap.decode(hidden[1] ^ HIDE).is_err(), "dead vector cycle");
        assert!(heap.decode(hidden[2] ^ HIDE).is_err(), "dead closure cycle");
    }

    #[test]
    fn live_native_handle_decode_follows_the_gnu_tagged_pointer_path() {
        let mut heap = NativeHeap::new();
        let mut independent = NativeHeap::new();
        let interpreter = Interpreter::new();
        for value in [
            Value::BuiltinFunc("identity".into()),
            interpreter.selected_frame_value(),
        ] {
            let word = heap.encode(&value).expect("canonical native word");
            assert_eq!(word, value.word());
            assert_eq!(
                unsafe { independent.decode_live(word) }
                    .expect("live native word decodes directly"),
                value
            );
            assert_eq!(
                independent.decode(word).expect("checked canonical word"),
                value
            );
            assert!(
                independent
                    .decode(word - TAG_VECTORLIKE + TAG_STRING)
                    .is_err()
            );
        }
        assert!(independent.decode(TAG_VECTORLIKE).is_err());
    }

    #[test]
    fn native_strings_share_object_words_for_both_storage_forms() {
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        for value in [
            Value::string(""),
            Value::string("plain λ\0text"),
            Value::string("internal-name"),
            crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "mutable λ\0text".into(),
                None,
                true,
            ),
            crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "byte text".into(),
                None,
                false,
            ),
        ] {
            let word = first.encode(&value).expect("canonical string word");
            assert!(value.is_string());
            assert_eq!(word & TAG_MASK, TAG_STRING);
            assert_eq!(word, value.word());
            let Kind::StringObject(string) = value.kind() else {
                panic!("string header")
            };
            let contents = string.borrow();
            // Native XSTRING, SCHARS, SBYTES and SDATA address these exact
            // four header words, without a vector tag or RefCell prefix.
            let header = (word & !TAG_MASK) as *const usize;
            // SAFETY: VALUE roots the allocation, and the shared borrow
            // excludes writes while the native-layout fields are examined.
            unsafe {
                assert_eq!(header.read(), contents.len());
                assert_eq!(
                    header.add(1).cast::<isize>().read(),
                    if contents.is_multibyte() {
                        contents.storage_bytes() as isize
                    } else {
                        -1
                    }
                );
                let data = header.add(3).cast::<*const u8>().read();
                assert_eq!(data, contents.bytes().as_ptr());
                assert_eq!(*data.add(contents.storage_bytes()), 0);
            }
            drop(contents);
            assert_eq!(
                second.encode(&value).expect("same string in another heap"),
                word
            );
            assert_eq!(first.decode(word).expect("checked string").word(), word);
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("rooted string")
                    .word(),
                word
            );
            assert!(first.decode(word - TAG_STRING + TAG_FLOAT).is_err());
        }
    }

    #[test]
    fn native_gc_traces_string_properties_and_reclaims_string_cycles() {
        #[inline(never)]
        fn make_graph(heap: &mut NativeHeap) -> [usize; 5] {
            let plain = Value::string("string-property-child");
            let object = crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "root".into(),
                Some(crate::intervals::Intervals::with_plist(
                    0,
                    4,
                    Value::list([Value::symbol("child"), plain]),
                )),
                true,
            );
            let Kind::StringObject(state) = object.kind() else {
                panic!("property-bearing string")
            };
            let plist = state
                .borrow()
                .props
                .intervals()
                .expect("intervals")
                .plist(0);
            plist
                .cdr()
                .expect("child value")
                .set_cdr(Value::list([Value::symbol("cycle"), object]))
                .expect("mutable plist");
            let dead_plain = Value::string("unreachable-plain-string");
            let dead_object = crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "unreachable-mutable-string".into(),
                None,
                true,
            );
            let word = heap.encode(&object).expect("native string word");
            [
                heap.cons(word, 0) ^ HIDE,
                plain.word() ^ HIDE,
                object.word() ^ HIDE,
                dead_plain.word() ^ HIDE,
                dead_object.word() ^ HIDE,
            ]
        }

        #[inline(never)]
        fn collect_live_graph(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: [usize; 5],
        ) {
            heap.collect(stack_marker, &[hidden[0] ^ HIDE], interpreter, environment);
            let plain = heap
                .decode(hidden[1] ^ HIDE)
                .expect("property child survives");
            let object = heap
                .decode(hidden[2] ^ HIDE)
                .expect("string cycle survives");
            assert_eq!(
                plain.as_string().expect("plain text"),
                "string-property-child"
            );
            let Kind::StringObject(state) = object.kind() else {
                panic!("retained property-bearing string")
            };
            let state = state.borrow();
            let plist = state.props.intervals().expect("intervals").plist(0);
            assert!(crate::intervals::plist_get(plist, Value::symbol("child")).eq_value(plain));
            assert!(crate::intervals::plist_get(plist, Value::symbol("cycle")).eq_value(object));
            assert!(heap.decode(hidden[3] ^ HIDE).is_err());
            assert!(heap.decode(hidden[4] ^ HIDE).is_err());
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let bridge_control = interpreter.selected_frame_value();
        interpreter.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let hidden = make_graph(&mut heap);
        crate::lisp::alloc::clobber_stack();
        collect_live_graph(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
            hidden,
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(
            heap.decode(hidden[1] ^ HIDE).is_err(),
            "dead property child"
        );
        assert!(heap.decode(hidden[2] ^ HIDE).is_err(), "dead string cycle");
    }

    #[test]
    fn borrowed_string_properties_survive_off_stack_guards_and_are_reclaimed_after_release() {
        type Guard = Box<dyn std::ops::Deref<Target = crate::lisp::types::SharedStringState>>;

        #[inline(never)]
        fn make_guard() -> (Guard, [usize; 3]) {
            let child = Value::cons(Value::Integer(73), Value::Nil);
            let string = crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "borrowed".into(),
                Some(crate::intervals::Intervals::with_plist(
                    0,
                    8,
                    Value::list([Value::symbol("child"), child]),
                )),
                false,
            );
            let Kind::StringObject(object) = string.kind() else {
                panic!("property-bearing string")
            };
            // Keep the public borrow alive in a Rust allocation, whose payload
            // the conservative stack walker does not scan. The stable owner
            // is reclaimed after the guard below; no Lisp pointer escapes raw.
            let owner = Box::leak(Box::new(object));
            let owner_address = std::ptr::from_ref(owner) as usize;
            let guard: Guard = Box::new(owner.borrow());
            (
                guard,
                [
                    string.word() ^ HIDE,
                    child.word() ^ HIDE,
                    owner_address ^ HIDE,
                ],
            )
        }

        #[inline(never)]
        fn verify_and_release(heap: &mut NativeHeap, guard: Guard, hidden: [usize; 3]) {
            let string = heap
                .decode(hidden[0] ^ HIDE)
                .expect("borrowed header survives");
            let child = heap
                .decode(hidden[1] ^ HIDE)
                .expect("a string borrow also retains its property values");
            assert_eq!(child.car().expect("property cons"), Value::Integer(73));
            assert_eq!(
                crate::intervals::plist_get(
                    guard.props.intervals().expect("intervals").plist(0),
                    Value::symbol("child")
                )
                .word(),
                child.word()
            );
            assert_eq!(string.as_string().expect("borrowed text"), "borrowed");
            drop(guard);
            // SAFETY: make_guard leaked this one Box to provide a stable
            // borrow owner. Its sole guard is now dropped, and the copyable
            // handle owns no GC allocation or other Rust resources.
            unsafe {
                drop(Box::from_raw(
                    (hidden[2] ^ HIDE) as *mut crate::lisp::types::StringObjectRef,
                ));
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (guard, hidden) = make_guard();
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        verify_and_release(&mut heap, std::hint::black_box(guard), hidden);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(heap.decode(hidden[0] ^ HIDE).is_err(), "released string");
        assert!(
            heap.decode(hidden[1] ^ HIDE).is_err(),
            "released property child"
        );
    }

    #[test]
    fn off_stack_string_borrows_enter_the_weak_table_fixed_point() {
        type Guard = Box<dyn std::ops::Deref<Target = crate::lisp::types::SharedStringState>>;

        #[inline(never)]
        fn build(interpreter: &mut Interpreter, environment: &Env) -> (Guard, [usize; 5]) {
            let child = Value::cons(Value::Integer(73), Value::Nil);
            let string = crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "borrowed".into(),
                Some(crate::intervals::Intervals::with_plist(
                    0,
                    8,
                    Value::list([Value::symbol("child"), child]),
                )),
                false,
            );
            let values = [
                Value::cons(Value::Integer(81), Value::Nil),
                Value::cons(Value::Integer(82), Value::Nil),
            ];
            let table = crate::lisp::json::make_hash_table(interpreter, "eq", Vec::new());
            let Kind::HashTable(table_ref) = table.kind() else {
                panic!("weak table")
            };
            table_ref.set_weakness(1);
            assert!(matches!(
                interpreter.equal_hash_put(table_ref, string, values[0], environment),
                Ok(true)
            ));
            assert!(matches!(
                interpreter.equal_hash_put(table_ref, child, values[1], environment),
                Ok(true)
            ));
            interpreter.set_global_binding("borrowed-string-weak-keys", table);
            let Kind::StringObject(object) = string.kind() else {
                panic!("property-bearing string")
            };
            let owner = Box::leak(Box::new(object));
            let owner_address = std::ptr::from_ref(owner) as usize;
            let guard: Guard = Box::new(owner.borrow());
            (
                guard,
                [
                    string.word() ^ HIDE,
                    child.word() ^ HIDE,
                    values[0].word() ^ HIDE,
                    values[1].word() ^ HIDE,
                    owner_address ^ HIDE,
                ],
            )
        }

        #[inline(never)]
        fn check_and_release(heap: &mut NativeHeap, guard: Guard, hidden: [usize; 5]) {
            for word in &hidden[..4] {
                heap.decode(word ^ HIDE).expect("borrowed weak-key graph");
            }
            assert_eq!(
                crate::intervals::plist_get(
                    guard.props.intervals().expect("intervals").plist(0),
                    Value::symbol("child")
                )
                .word(),
                hidden[1] ^ HIDE
            );
            drop(guard);
            // SAFETY: build leaked this owner; its only guard is now gone.
            unsafe {
                drop(Box::from_raw(
                    (hidden[4] ^ HIDE) as *mut crate::lisp::types::StringObjectRef,
                ));
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (guard, hidden) = build(&mut interpreter, &environment);
        let Kind::HashTable(table) = interpreter
            .global_binding_value("borrowed-string-weak-keys")
            .expect("rooted table")
            .kind()
        else {
            panic!("weak table")
        };
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert_eq!(
            table.count(),
            2,
            "both borrowed keys participate in marking"
        );
        check_and_release(&mut heap, std::hint::black_box(guard), hidden);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert_eq!(
            table.count(),
            0,
            "weak entries disappear after borrow release"
        );
        for word in &hidden[..4] {
            assert!(heap.decode(word ^ HIDE).is_err(), "released weak-key graph");
        }
    }

    #[test]
    fn exclusive_string_borrows_reject_gc_before_marking_or_sweeping() {
        type Guard = Box<dyn std::ops::DerefMut<Target = crate::lisp::types::SharedStringState>>;

        #[inline(never)]
        fn build() -> (Guard, [usize; 4]) {
            let child = Value::cons(Value::Integer(73), Value::Nil);
            let unrelated = Value::cons(Value::Integer(99), Value::Nil);
            let string = crate::lisp::primitives::make_shared_string_value_with_multibyte(
                "exclusive".into(),
                Some(crate::intervals::Intervals::with_plist(
                    0,
                    9,
                    Value::list([Value::symbol("child"), child]),
                )),
                false,
            );
            let Kind::StringObject(object) = string.kind() else {
                panic!("property-bearing string")
            };
            let owner = Box::leak(Box::new(object));
            let owner_address = std::ptr::from_ref(owner) as usize;
            let guard: Guard = Box::new(owner.borrow_mut());
            (
                guard,
                [
                    string.word() ^ HIDE,
                    child.word() ^ HIDE,
                    unrelated.word() ^ HIDE,
                    owner_address ^ HIDE,
                ],
            )
        }

        #[inline(never)]
        fn check_and_release(heap: &mut NativeHeap, guard: Guard, hidden: [usize; 4]) {
            for word in &hidden[..3] {
                heap.decode(word ^ HIDE)
                    .expect("rejected collection preserves every allocation");
            }
            assert_eq!(
                crate::intervals::plist_get(
                    guard.props.intervals().expect("intervals").plist(0),
                    Value::symbol("child")
                )
                .word(),
                hidden[1] ^ HIDE
            );
            guard
                .props
                .intervals()
                .expect("intervals")
                .plist(0)
                .cdr()
                .expect("child value")
                .set_car(Value::Integer(74))
                .expect("mutable plist");
            drop(guard);
            // SAFETY: build leaked this owner; its only guard is now gone.
            unsafe {
                drop(Box::from_raw(
                    (hidden[3] ^ HIDE) as *mut crate::lisp::types::StringObjectRef,
                ));
            }
        }

        fn rejected_collection(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
        ) {
            let collections = crate::lisp::types::gcs_done();
            let rejected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                heap.collect(stack_marker, &[], interpreter, environment);
            }));
            let error = rejected.expect_err("exclusive borrow must prohibit collection");
            assert_eq!(
                error.downcast_ref::<&str>(),
                Some(&"cannot collect while a string is mutably borrowed")
            );
            assert_eq!(
                crate::lisp::types::gcs_done(),
                collections,
                "no collection was done"
            );
            assert!(
                crate::lisp::alloc::every_mark_bit_clear(),
                "rejected before the collection begins: nothing is marked"
            );
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (guard, hidden) = build();
        crate::lisp::alloc::clobber_stack();
        rejected_collection(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
        );
        check_and_release(&mut heap, std::hint::black_box(guard), hidden);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        for word in &hidden[..3] {
            assert!(
                heap.decode(word ^ HIDE).is_err(),
                "released exclusive-borrow graph"
            );
        }
        for multibyte in [false, true] {
            let object =
                crate::lisp::types::StringObjectRef::from_storage(Vec::new(), 0, multibyte)
                    .expect("empty string");
            let guard = object.borrow_mut();
            rejected_collection(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
            );
            drop(guard);
        }
    }

    #[test]
    fn string_sdata_allocation_failure_keeps_header_and_block_census() {
        use crate::lisp::types::StringObjectRef;
        let _interpreter = Interpreter::new();
        for code in [97, 128, 0x20_0000] {
            let headers = crate::lisp::alloc::live_string_object_census();
            let blocks = crate::lisp::alloc::string_data_census();
            let error = StringObjectRef::repeated_character(code, 1usize << 58, false)
                .expect_err("an impossible address-space request must be recoverable");
            assert_eq!(error.to_string(), "Memory exhausted");
            assert_eq!(crate::lisp::alloc::live_string_object_census(), headers);
            assert_eq!(crate::lisp::alloc::string_data_census(), blocks);
            let small = StringObjectRef::repeated_character(code, 3, false)
                .expect("allocation still works after the error");
            assert_eq!(small.borrow().len(), 3);
            assert_eq!(small.borrow().character_at(2), Some(i64::from(code)));
        }
    }

    #[test]
    fn string_allocation_failure_uses_bound_signal_and_native_exit() {
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let payload = Value::list([Value::symbol("error"), Value::string("allocation-probe-47")]);
        interpreter.set_symbol_value_key(cached_symbol!("memory-signal-data"), payload);
        interpreter.set_symbol_value_key(cached_symbol!("memory-full"), Value::Nil);
        for code in [97, 128, 0x20_0000] {
            let args = [Value::Integer(1_i64 << 58), Value::Integer(code)];
            let error = crate::lisp::primitives::call(
                &mut interpreter,
                "make-string",
                &args,
                &mut environment,
            )
            .expect_err("ordinary primitive allocation failure");
            assert!(crate::lisp::eval::error_condition_value(&error).eq_value(payload));
            let error = runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    call_funcall_two as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[Value::symbol("make-string"), args[0], args[1]],
                )
                .expect_err("native nonlocal exit carries the same Lisp condition");
            assert!(crate::lisp::eval::error_condition_value(&error).eq_value(payload));
            assert_eq!(
                interpreter.symbol_value_key(cached_symbol!("memory-full")),
                Some(Value::Nil)
            );
        }
    }

    #[test]
    fn string_size_bound_is_gnu_fixnum_maximum() {
        use crate::lisp::types::StringObjectRef;
        let _interpreter = Interpreter::new();
        for code in [128, 0x20_0000] {
            let error =
                StringObjectRef::repeated_character(code, MOST_POSITIVE_FIXNUM as usize, false)
                    .expect_err(
                        "GNU rejects a byte count beyond its fixnum bound before allocating",
                    );
            assert_eq!(error.to_string(), "Maximum string size exceeded");
        }
    }

    #[test]
    fn string_sblocks_compact_unborrowed_data_and_hold_borrowed_blocks() {
        use crate::lisp::types::StringObjectRef;
        #[inline(never)]
        fn make_strings() -> (Vec<Value>, Vec<Vec<u8>>) {
            let mut roots = Vec::new();
            let mut expected = Vec::new();
            // alloc.c:compact_small_strings need not move data already at
            // its destination. Guarantee a retired entry before the borrowed
            // string, independent of the arena's state after previous tests.
            // Two adjacent 37-byte entries are 48 bytes apart; crossing an
            // sblock adds its header, so this also proves a shared block.
            let mut preceding = StringObjectRef::repeated_character(u32::from(b'p'), 37, true)
                .expect("valid predecessor");
            let mut pinned = None;
            for _ in 0..2 {
                let next = StringObjectRef::repeated_character(u32::from(b'q'), 37, true)
                    .expect("valid guarded string");
                let before = preceding.borrow().bytes().as_ptr() as usize;
                let after = next.borrow().bytes().as_ptr() as usize;
                if after.checked_sub(before) == Some(48) {
                    // Five-byte character storage outgrows the old 48-byte
                    // entry. Retiring it guarantees an actual compaction hole
                    // even if the old string header is conservatively marked.
                    preceding
                        .borrow_mut()
                        .store_character(0, 0x20_0000)
                        .expect("expand the predecessor's data");
                    assert_ne!(preceding.borrow().bytes().as_ptr() as usize, before);
                    pinned = Some(next);
                    break;
                }
                preceding = next;
            }
            let pinned = pinned.expect("two consecutive entries share one small block");
            roots.push(Value::StringObject(pinned));
            expected.push(vec![b'q'; 37]);
            for index in 0..768 {
                let length = if index % 41 == 0 { 1025 } else { 37 };
                let code = (index % 26 + usize::from(b'a')) as u32;
                let object = StringObjectRef::repeated_character(code, length, false)
                    .expect("valid string pool input");
                if index % 47 == 31 {
                    roots.push(Value::StringObject(object));
                    expected.push(vec![code as u8; length]);
                }
            }
            for length in [1, 7, 8, 15, 16, 511, 1023, 1024, 1025, 8193] {
                roots.push(Value::StringObject(
                    StringObjectRef::repeated_character(u32::from(b'z'), length, false)
                        .expect("valid size-boundary input"),
                ));
                expected.push(vec![b'z'; length]);
            }
            (roots, expected)
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (roots, expected) = make_strings();
        let native_roots: Vec<_> = roots.iter().map(|value| value.word()).collect();
        let before = crate::lisp::alloc::string_data_census();
        let pointers: Vec<_> = roots
            .iter()
            .map(|value| {
                let Kind::StringObject(object) = value.kind() else {
                    panic!("string");
                };
                object.borrow().bytes().as_ptr() as usize
            })
            .collect();
        let Kind::StringObject(pinned) = roots[0].kind() else {
            panic!("string");
        };
        let guard = pinned.borrow();
        let held_bytes = guard.bytes();
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &native_roots,
            &mut interpreter,
            &environment,
        );
        assert_eq!(held_bytes.as_ptr() as usize, pointers[0]);
        assert_eq!(held_bytes, expected[0]);
        let mut relocated = 0;
        for ((&value, contents), &previous) in roots.iter().zip(&expected).zip(&pointers) {
            let Kind::StringObject(object) = value.kind() else {
                panic!("string");
            };
            assert_eq!(
                heap.decode(value.word())
                    .expect("rooted string remains allocated")
                    .word(),
                value.word()
            );
            let state = object.borrow();
            assert_eq!(state.bytes(), contents);
            let data = state.bytes().as_ptr();
            assert_eq!(data as usize % 8, 0);
            // SAFETY: live sdata owns its aligned back-pointer and NUL;
            // neither access extends beyond this string's allocation.
            unsafe {
                assert_eq!(data.sub(8).cast::<usize>().read(), object.identity());
                assert_eq!(data.add(contents.len()).read(), 0);
            }
            relocated += usize::from(data as usize != previous);
        }
        assert!(relocated > 0, "unborrowed live storage was compacted");
        let after = crate::lisp::alloc::string_data_census();
        assert!(
            after.0 < before.0 && after.1 < before.1,
            "actual data blocks and requested bytes are released"
        );
        drop(guard);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &native_roots,
            &mut interpreter,
            &environment,
        );
        assert_ne!(
            pinned.borrow().bytes().as_ptr() as usize,
            pointers[0],
            "the released borrow no longer pins its sparse block"
        );
        assert_eq!(pinned.borrow().bytes(), expected[0]);
    }

    #[test]
    fn string_sdata_resize_reuses_alignment_slop_and_preserves_contents() {
        use crate::lisp::types::StringObjectRef;
        let _interpreter = Interpreter::new();
        let object = StringObjectRef::repeated_character(u32::from(b'a'), 6, true)
            .expect("valid multibyte resize input");
        let original = object.borrow().bytes().as_ptr() as usize;
        {
            let mut state = object.borrow_mut();
            assert!(state.store_character(2, 0x80).expect("two-byte character"));
            assert_eq!(state.bytes(), b"aa\xc2\x80aaa");
            assert_eq!(state.bytes().as_ptr() as usize, original);
            assert_eq!(state.len(), 6);
            assert!(
                state
                    .store_character(2, 0x20_0000)
                    .expect("five-byte character")
            );
            assert_ne!(state.bytes().as_ptr() as usize, original);
            assert_eq!(state.len(), 6);
            assert_eq!(state.character_at(2), Some(0x20_0000));
            assert_eq!(&state.bytes()[..2], b"aa");
            assert_eq!(&state.bytes()[7..], b"aaa");
            // SAFETY: the allocation includes its initialized trailing NUL.
            unsafe {
                assert_eq!(state.bytes().as_ptr().add(state.storage_bytes()).read(), 0);
            }
            assert!(
                state
                    .store_character(2, u32::from(b'a'))
                    .expect("ASCII replacement")
            );
            assert_eq!(state.bytes(), b"aaaaaa");
        }
    }

    #[test]
    fn pure_string_headers_survive_unrooted_gc_outside_the_ordinary_census() {
        #[inline(never)]
        fn make_pure_strings() -> [usize; 3] {
            use crate::lisp::types::StringObjectRef;
            let before = crate::lisp::alloc::live_string_object_census();
            let hidden = [
                (Vec::new(), false),
                (Vec::new(), true),
                (b"pure bytes".to_vec(), false),
            ]
            .map(|(bytes, multibyte)| {
                let characters = bytes.len();
                Value::StringObject(
                    StringObjectRef::from_storage_kind(
                        &bytes,
                        characters,
                        multibyte,
                        crate::lisp::alloc::StringAllocation::Pure,
                    )
                    .expect("pure string storage"),
                )
                .word()
                    ^ HIDE
            });
            assert_eq!(crate::lisp::alloc::live_string_object_census(), before);
            hidden
        }
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let hidden = make_pure_strings();
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        for (index, word) in hidden.into_iter().enumerate() {
            let restored = heap
                .decode(word ^ HIDE)
                .expect("pure header survives without a root");
            let Kind::StringObject(state) = restored.kind() else {
                panic!("pure string")
            };
            assert!(state.is_pure());
            assert_eq!(state.borrow().len(), if index == 2 { 10 } else { 0 });
            assert_eq!(state.borrow().is_multibyte(), index == 1);
            // survives_gc_p's `|| PURE_P': a pure string is never marked
            // and always survives.
            assert!(state.mark_bit().is_marked());
        }
    }

    #[test]
    fn live_symbol_access_follows_xsymbol_without_reverse_lookup() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let mut heap = NativeHeap::new();
        let symbol = SymbolName::from("direct-symbol-cell-access");
        let value = Value::Symbol(symbol);
        let word = heap.encode(&value).expect("canonical symbol word");
        assert_eq!(word, value.word());
        assert_eq!(heap.decode(word).expect("checked symbol read").word(), word);
        assert_eq!(
            unsafe { heap.bare_symbol_value_state(word) },
            Some(symbol),
            "XSYMBOL follows the tagged address without the diagnostic map"
        );
    }

    #[test]
    fn native_handle_cache_keys_use_gnu_object_identity_words() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let mut heap = NativeHeap::new();
        let symbol = Value::symbol("identity");
        let builtin = Value::BuiltinFunc("identity".into());
        let symbol_word = heap.encode(&symbol).expect("encode symbol identity");
        let builtin_word = heap.encode(&builtin).expect("encode builtin identity");
        assert_ne!(symbol_word, builtin_word);
        assert_eq!(heap.encode(&symbol).expect("same symbol"), symbol_word);
        assert_eq!(heap.encode(&builtin).expect("same subr"), builtin_word);
        assert_eq!(symbol_word, symbol.word());
        assert_eq!(builtin_word, builtin.word());

        // Distinct frames have distinct object words even when their owners
        // assigned the same display label. Repeated encoding preserves EQ.
        let first_owner = Interpreter::new();
        let second_owner = Interpreter::new();
        let other_frame = first_owner.selected_frame_value();
        let frame = second_owner.selected_frame_value();
        let other_frame_word = heap.encode(&other_frame).expect("encode other frame");
        let frame_word = heap.encode(&frame).expect("encode frame");
        assert_ne!(other_frame_word, frame_word);
        assert_eq!(other_frame_word, other_frame.word());
        assert_eq!(frame_word, frame.word());
        assert_eq!(
            heap.encode(&other_frame).expect("same other frame"),
            other_frame_word
        );
        assert_eq!(heap.encode(&frame).expect("same frame"), frame_word);
        let overlay = Value::Overlay(crate::overlay::OverlayRef::new(false, true));
        let word = heap.encode(&overlay).expect("encode canonical overlay");
        assert_eq!(word, overlay.word());
        assert_eq!(heap.encode(&overlay).expect("same overlay"), word);
        assert_eq!(heap.decode(word).expect("decode overlay").word(), word);
    }

    #[test]
    fn native_frame_words_are_authoritative_objects_across_owners() {
        let mut first_interpreter = Interpreter::new();
        let second_interpreter = Interpreter::new();
        let frame = first_interpreter.selected_frame_value();
        let other_frame = second_interpreter.selected_frame_value();
        assert_eq!(
            first_interpreter.selected_frame().borrow().id,
            second_interpreter.selected_frame().borrow().id,
            "exercise overlapping interpreter-local identifiers"
        );
        assert_ne!(frame.word(), other_frame.word(), "distinct frame objects");
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        for value in [frame, other_frame] {
            let word = first.encode(&value).expect("encode frame object");
            assert_eq!(word, value.word(), "one Lisp word in all execution modes");
            assert_eq!(
                second.encode(&value).expect("same frame in another heap"),
                word
            );
            assert_eq!(first.decode(word).expect("checked frame word").word(), word);
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("live frame word")
                    .word(),
                word
            );
            assert!(first.decode(word - TAG_VECTORLIKE + TAG_STRING).is_err());
            // lisp.h:PVEC_FRAME is 10; frame.h begins with header and name.
            let header = unsafe { *((word - TAG_VECTORLIKE) as *const usize) };
            assert_eq!((header >> 24) & 63, 10);
        }
        let name = Value::string("canonical-frame-after-rename");
        crate::lisp::primitives::call(
            &mut first_interpreter,
            "modify-frame-parameters",
            &[
                frame,
                Value::list([Value::cons(Value::symbol("name"), name)]),
            ],
            &mut Env::new(),
        )
        .expect("change frame name through the ordinary primitive");
        let native_name = unsafe { *((frame.word() - TAG_VECTORLIKE) as *const usize).add(1) };
        assert_eq!(
            native_name,
            name.word(),
            "C and Lisp read the same name slot"
        );
    }

    #[test]
    fn native_frame_name_store_is_visible_to_both_parameter_readers() {
        extern "C" fn rename(frame: NativeWord, name: NativeWord) -> NativeWord {
            // frame.h's first Lisp field follows the vectorlike header.
            unsafe {
                ((frame - TAG_VECTORLIKE) as *mut NativeWord)
                    .add(1)
                    .write(name)
            };
            frame
        }
        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let frame = interpreter.selected_frame_value();
        crate::lisp::primitives::call(
            &mut interpreter,
            "modify-frame-parameters",
            &[
                frame,
                Value::list([Value::cons(
                    Value::symbol("name"),
                    Value::string("first-name"),
                )]),
            ],
            &mut environment,
        )
        .expect("ordinary rename stores the parameter");
        let name = Value::string("name-written-through-native-frame");
        let mut runtime = NativeRuntime::default();
        assert_eq!(
            runtime
                .invoke(
                    &mut interpreter,
                    &mut environment,
                    rename as *const c_void,
                    NativeCallingConvention::Fixed,
                    &[frame, name],
                )
                .expect("native frame store"),
            frame
        );
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "frame-parameter",
                &[frame, Value::symbol("name")],
                &mut environment,
            )
            .expect("direct name reader")
            .word(),
            name.word()
        );
        let parameters = crate::lisp::primitives::call(
            &mut interpreter,
            "frame-parameters",
            &[frame],
            &mut environment,
        )
        .expect("parameter alist reader");
        let pair = parameters
            .to_vec()
            .expect("alist")
            .into_iter()
            .find(|entry| entry.car().expect("pair").is_key(symbol_key!("name")))
            .expect("name parameter");
        assert_eq!(pair.cdr().expect("parameter value").word(), name.word());
    }

    #[test]
    fn escaped_frame_graph_survives_its_owner_and_is_then_reclaimed() {
        #[inline(never)]
        fn setup(holder: &mut Interpreter, through_terminal: bool) -> [usize; 8] {
            let _scope = crate::lisp::types::symbols::EditorSymbolScope::enter();
            let mut owner = Interpreter::new();
            let frame = owner.selected_frame();
            let focus = owner.install_dead_frame();
            let name = Value::string("escaped-frame-name");
            let payload = Value::vector([Value::Frame(frame), Value::Frame(focus)]);
            let face = owner
                .make_lisp_face_on(Value::symbol("escaped-frame-face"), Some(frame), false)
                .expect("frame-local face");
            frame.name.set(name);
            frame.borrow_mut().focus_frame_id = Some(focus);
            focus.borrow_mut().focus_frame_id = Some(frame);
            let alist = focus.borrow().param_alist;
            focus.borrow_mut().param_alist =
                Value::cons(Value::cons(Value::symbol("escaped-data"), payload), alist);
            let state = frame.borrow();
            let root = state.root_window.expect("initial root").value();
            let mini = state.minibuffer_window.expect("initial minibuffer").value();
            let terminal = Value::Terminal(state.terminal.expect("initial terminal"));
            drop(state);
            // Batch selection must not install an immortal frontend root.
            owner.note_selected_frame(frame);
            // Transfer the root into the holder's obarray before the nested
            // editor and its construction scope are retired.
            holder.select_symbol_owner();
            holder.set_global_binding(
                "escaped-frame-root",
                if through_terminal {
                    terminal
                } else {
                    Value::Frame(frame)
                },
            );
            [
                Value::Frame(frame),
                Value::Frame(focus),
                name,
                payload,
                root,
                mini,
                terminal,
                face,
            ]
            .map(|value| value.word() ^ HIDE)
        }
        // Decode the hidden words only in frames of their own, as `check'
        // does: unhidden words left in this test's callee-saved registers
        // would be spilled and scanned as roots by the next collection,
        // where the next iteration may have reused the same cells.
        #[inline(never)]
        fn reclaimed(heap: &mut NativeHeap, hidden: [usize; 8]) -> bool {
            hidden.iter().all(|word| heap.decode(word ^ HIDE).is_err())
        }
        #[inline(never)]
        fn check(heap: &mut NativeHeap, holder: &mut Interpreter, hidden: [usize; 8]) {
            for word in hidden {
                assert!(heap.decode(word ^ HIDE).is_ok(), "reachable frame field");
            }
            let frame = heap.decode(hidden[0] ^ HIDE).expect("frame");
            let Kind::Frame(object) = frame.kind() else {
                panic!("frame object")
            };
            assert!(object.is_live());
            let faces = object.borrow().face_hash_table.expect("frame face table");
            let Kind::HashTable(faces) = faces.kind() else {
                panic!("frame face table")
            };
            assert_eq!(
                faces
                    .entries()
                    .find(|(_, face, _)| {
                        face.symbol_cell()
                            .is_some_and(|face| face.name_bytes_eq(b"escaped-frame-face"))
                    })
                    .map(|(_, _, lface)| lface)
                    .expect("frame owns its face after its interpreter exits")
                    .word()
                    ^ HIDE,
                hidden[7]
            );
            assert_eq!(object.name.get().word() ^ HIDE, hidden[2]);
            let root = crate::lisp::primitives::call(
                holder,
                "frame-root-window",
                &[frame],
                &mut Env::new(),
            )
            .expect("foreign frame's actual window");
            assert_eq!(root.word() ^ HIDE, hidden[4]);
            assert_ne!(
                root,
                holder.root_window_value(),
                "overlapping local IDs do not select another owner's window"
            );
            let focus = object.borrow().focus_frame_id.expect("focus edge");
            assert_eq!(Value::Frame(focus).word() ^ HIDE, hidden[1]);
            assert_eq!(focus.borrow().focus_frame_id, Some(object));
            assert_eq!(
                focus
                    .borrow()
                    .param_alist
                    .cons_values()
                    .and_then(|(entry, _)| entry.cons_values())
                    .expect("stored parameter")
                    .1
                    .word()
                    ^ HIDE,
                hidden[3]
            );
        }
        let mut holder = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        let stack_marker = 0;
        for through_terminal in [false, true] {
            let hidden = setup(&mut holder, through_terminal);
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut holder,
                &environment,
            );
            check(&mut heap, &mut holder, hidden);
            holder.set_global_binding("escaped-frame-root", Value::Nil);
            crate::lisp::alloc::clobber_stack();
            heap.collect(
                std::ptr::from_ref(&stack_marker),
                &[],
                &mut holder,
                &environment,
            );
            assert!(
                reclaimed(&mut heap, hidden),
                "unreachable frame graph must be reclaimed"
            );
        }
    }

    #[test]
    fn image_clones_copy_frame_window_terminal_and_parameter_cycles() {
        let source = Interpreter::new();
        let frame = source.selected_frame();
        let payload = Value::vector([Value::Frame(frame)]);
        frame.borrow_mut().focus_frame_id = Some(frame);
        let alist = frame.borrow().param_alist;
        frame.borrow_mut().param_alist = Value::cons(
            Value::cons(Value::symbol("frame-copy-parameter"), payload),
            alist,
        );
        frame.borrow_mut().face_hash_table = Some(payload);
        let cloned = source.deep_clone_image();
        let copied = cloned.selected_frame();
        assert_ne!(copied, frame);
        assert_eq!(cloned.old_selected_frame, Some(copied));
        assert_eq!(cloned.frame_states, vec![copied]);
        let state = copied.borrow();
        assert_eq!(state.focus_frame_id, Some(copied));
        let root = state.root_window.expect("copied root window");
        assert_ne!(
            root.value(),
            frame.borrow().root_window.expect("source root").value()
        );
        assert_eq!(root.frame(), Some(copied));
        // The copy's root window is the one the copy's frames walk to,
        // and none of the source's.
        assert!(crate::lisp::primitives::foreach_frame_window(&cloned).contains(&root));
        assert!(!crate::lisp::primitives::foreach_frame_window(&source).contains(&root));
        assert_eq!(
            state
                .selected_window
                .map(crate::lisp::primitives::WindowRef::value),
            Some(root.value())
        );
        let terminal = state.terminal.expect("copied terminal");
        assert_ne!(
            Some(Value::Terminal(terminal)),
            frame.borrow().terminal.map(Value::Terminal)
        );
        assert_eq!(terminal.borrow().top_frame, Some(copied));
        let copied_payload = state
            .param_alist
            .to_vec()
            .expect("copied alist")
            .into_iter()
            .find_map(|entry| {
                let (key, value) = entry.cons_values()?;
                key.symbol_cell()
                    .is_some_and(|key| key.name_bytes_eq(b"frame-copy-parameter"))
                    .then_some(value)
            })
            .expect("copied parameter");
        assert_ne!(copied_payload.word(), payload.word());
        assert_eq!(state.face_hash_table, Some(copied_payload));
        let Kind::Vector(slots) = copied_payload.kind() else {
            panic!("copied payload")
        };
        assert_eq!(slots.get(0), Some(Value::Frame(copied)));
        copied.name.set(Value::string("renamed-copy"));
        assert_ne!(copied.name.get(), frame.name.get());
    }

    #[test]
    fn terminal_deletion_retires_frames_after_the_device_is_closed() {
        let mut interpreter = Interpreter::new();
        let initial = interpreter.selected_frame();
        let terminal = crate::lisp::types::TerminalRef::new(
            interpreter.alloc_terminal_id(),
            crate::lisp::eval::terminal::TerminalState::initial(),
        );
        interpreter.terminals.insert(0, terminal);
        let first = interpreter
            .new_terminal_frame(terminal)
            .expect("make a terminal frame");
        let second = interpreter
            .new_terminal_frame(terminal)
            .expect("make a terminal frame");
        let window = first.borrow().root_window.expect("frame window");
        // terminal.c:delete_terminal closes the device before calling
        // delete_frame. FRAME_LIVE_P tests the frame's terminal pointer,
        // so that intermediate state must not hide its remaining frames.
        crate::lisp::primitives::call(
            &mut interpreter,
            "delete-terminal",
            &[Value::Terminal(terminal), Value::symbol("noelisp")],
            &mut Env::new(),
        )
        .expect("delete secondary terminal");
        assert_eq!(interpreter.frame_states, vec![initial]);
        assert!(!first.is_live());
        assert!(!second.is_live());
        assert!(first.borrow().terminal.is_none());
        assert!(second.borrow().terminal.is_none());
        assert_eq!(
            crate::lisp::primitives::call(
                &mut interpreter,
                "window-live-p",
                &[window.value()],
                &mut Env::new(),
            )
            .expect("deleted frame's window"),
            Value::Nil
        );
        assert!(terminal.borrow().top_frame.is_none());
    }

    #[test]
    fn allocated_frame_census_counts_its_actual_rounded_payload() {
        let mut interpreter = Interpreter::new();
        let before = crate::lisp::alloc::vectors::live_vector_census();
        let frame = interpreter.install_dead_frame();
        let after = crate::lisp::alloc::vectors::live_vector_census();
        let words = (std::mem::size_of::<crate::lisp::types::FrameValue>()
            + std::mem::size_of::<usize>())
        .div_ceil(std::mem::size_of::<Value>());
        assert_eq!(after, (before.0 + 1, before.1 + words));
        assert!(!frame.is_live());
        assert!(
            !interpreter.frame_states.contains(&frame),
            "dead frames are not live-list roots"
        );
    }

    #[test]
    fn native_buffer_words_preserve_lisp_buffer_identity() {
        let mut heap = NativeHeap::new();
        let mut interpreter = Interpreter::new();
        let other = Interpreter::new();
        let first_reference = Value::Buffer(interpreter.buffer);
        let different_buffer = Value::Buffer(other.buffer);
        assert_eq!(
            interpreter.buffer.id, other.buffer.id,
            "overlapping id spaces"
        );

        let first_word = heap
            .encode(&first_reference)
            .expect("encode first buffer reference");
        crate::lisp::primitives::call(
            &mut interpreter,
            "rename-buffer",
            &[Value::string("buffer-after-rename")],
            &mut Env::new(),
        )
        .expect("ordinary rename-buffer");
        let same_buffer = Value::Buffer(interpreter.buffer);
        assert_eq!(first_word, first_reference.word());
        assert_eq!(
            heap.encode(&same_buffer)
                .expect("encode another reference to the same buffer"),
            first_word,
            "one GNU Lisp_Buffer object must retain one Lisp_Object word"
        );
        assert_ne!(
            heap.encode(&different_buffer)
                .expect("encode a different buffer"),
            first_word,
            "different GNU Lisp_Buffer objects must retain different words"
        );
    }

    #[test]
    fn native_record_bignum_and_reader_words_preserve_identity_across_owners() {
        let mut first_interpreter = Interpreter::new();
        let mut second_interpreter = Interpreter::new();
        let first_record = first_interpreter.create_record("shared-record", vec![Value::Nil]);
        let second_record = second_interpreter.create_record("shared-record", vec![Value::Nil]);
        // Generic records have address identity and no owner/id prefix.
        let (Kind::LispRecord(first), Kind::LispRecord(second)) =
            (first_record.kind(), second_record.kind())
        else {
            panic!("inline records")
        };
        assert!(!first.ptr_eq(&second));
        assert_ne!(first_record.word(), second_record.word());
        // Each editor's initial obarray, a PVEC_OBARRAY of its own: two
        // objects, two words, whatever either is to its editor.
        let first_host = first_interpreter.standard_obarray_value();
        let second_host = second_interpreter.standard_obarray_value();
        let (Kind::Obarray(first_initial), Kind::Obarray(second_initial)) =
            (first_host.kind(), second_host.kind())
        else {
            panic!("initial obarrays")
        };
        assert!(first_initial.is_initial() && second_initial.is_initial());
        assert!(!first_initial.ptr_eq(&second_initial));
        assert_ne!(first_host.word(), second_host.word());
        // And objects of the kinds that were host records before them.
        let mutex = crate::lisp::primitives::call(
            &mut first_interpreter,
            "make-mutex",
            &[],
            &mut crate::lisp::types::Env::new(),
        )
        .expect("a mutex");
        assert!(matches!(mutex.kind(), Kind::Mutex(_)));
        let thread = first_interpreter.main_thread().value();
        let integer = Value::Integer(i64::MAX);
        let another_integer = Value::Integer(i64::MAX);
        assert_ne!(integer.word(), another_integer.word());
        let form = Value::vector([first_record, integer]);
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        for value in [
            first_record,
            second_record,
            first_host,
            second_host,
            mutex,
            thread,
            integer,
            another_integer,
            form,
        ] {
            let word = first.encode(&value).expect("canonical vectorlike word");
            assert_eq!(word, value.word());
            assert_eq!(second.encode(&value).expect("same object word"), word);
            assert_eq!(first.decode(word).expect("checked object").word(), word);
            assert_eq!(
                unsafe { second.decode_live(word) }
                    .expect("live object")
                    .word(),
                word,
            );
            assert!(first.decode(word - TAG_VECTORLIKE + TAG_STRING).is_err());
        }
    }

    #[test]
    fn native_gc_traces_and_reclaims_record_reader_and_bignum_graphs() {
        #[inline(never)]
        fn make_graph(interpreter: &mut Interpreter) -> [usize; 6] {
            let integer = Value::Integer(i64::MAX);
            let record = interpreter.create_record("native-record-cycle", vec![Value::Nil]);
            // A vector of the record and the bignum, which the record's
            // field holds in turn: a cycle through both kinds.
            let reader = Value::vector([record, integer]);
            let Kind::LispRecord(id) = record.kind() else {
                panic!("record")
            };
            assert!(id.set(1, reader));
            let dead_integer = Value::Integer(i64::MIN);
            let dead_record = interpreter.create_record("native-dead-record", vec![dead_integer]);
            let dead_reader = Value::vector([dead_record]);
            [
                reader,
                record,
                integer,
                dead_reader,
                dead_record,
                dead_integer,
            ]
            .map(|value| value.word() ^ HIDE)
        }

        #[inline(never)]
        fn collect_live_graph(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: [usize; 6],
        ) {
            heap.collect(stack_marker, &[hidden[0] ^ HIDE], interpreter, environment);
            let reader = heap.decode(hidden[0] ^ HIDE).expect("native reader root");
            let record = heap.decode(hidden[1] ^ HIDE).expect("record child");
            let integer = heap.decode(hidden[2] ^ HIDE).expect("bignum child");
            let Kind::Vector(form) = reader.kind() else {
                panic!("retained vector")
            };
            let slots = form.slots().collect::<Vec<_>>();
            assert_eq!(slots[0].word(), record.word());
            assert_eq!(slots[1].word(), integer.word());
            let Kind::LispRecord(id) = record.kind() else {
                panic!("retained record")
            };
            assert_eq!(id.get(1).expect("data field").word(), reader.word());
            // alloc.c:allocate_vectorlike reuses swept vector addresses.
            // Check reclamation before allocating a comparison bignum at
            // what may be one of those addresses.
            for (index, word) in hidden[3..].iter().enumerate() {
                assert!(
                    heap.decode(word ^ HIDE).is_err(),
                    "unreachable object {index}"
                );
            }
            assert_eq!(integer, Value::Integer(i64::MAX));
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let bridge_control = interpreter.selected_frame_value();
        interpreter.set_global_binding("native-layout-bridge-control", bridge_control);
        assert_eq!(
            heap.encode(&bridge_control)
                .expect("canonical frame control"),
            bridge_control.word()
        );
        let hidden = make_graph(&mut interpreter);
        crate::lisp::alloc::clobber_stack();
        collect_live_graph(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
            hidden,
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        for word in &hidden[..3] {
            assert!(
                heap.decode(word ^ HIDE).is_err(),
                "formerly reachable object"
            );
        }
    }

    #[test]
    fn rooted_owning_and_drain_iterators_keep_only_remaining_elements_alive() {
        use crate::lisp::alloc::{RootedIntoIter, RootedVec};

        #[inline(never)]
        fn make_values() -> (RootedVec<Value>, [usize; 7]) {
            let roots =
                RootedVec::from_iterator((0..7).map(|index| Value::float(index as f64 + 0.5)));
            let hidden = std::array::from_fn(|index| roots[index].word() ^ HIDE);
            (roots, hidden)
        }

        #[inline(never)]
        fn consume_ends(iter: &mut RootedIntoIter<Value>) {
            std::hint::black_box(iter.next().expect("first remaining element"));
            std::hint::black_box(iter.next_back().expect("last remaining element"));
        }

        #[inline(never)]
        fn collect_and_check(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: [usize; 7],
            live: [bool; 7],
        ) {
            heap.collect(stack_marker, &[], interpreter, environment);
            for (index, (word, live)) in hidden.into_iter().zip(live).enumerate() {
                let decoded = heap.decode(word ^ HIDE);
                if live {
                    let Kind::Float(number) = decoded.expect("remaining element").kind() else {
                        panic!("retained float")
                    };
                    assert_eq!(number.to_bits(), (index as f64 + 0.5).to_bits());
                } else {
                    assert!(decoded.is_err(), "consumed element {index} was retained");
                }
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        for drain in [false, true] {
            let (mut roots, hidden) = make_values();
            let mut iter = if drain {
                roots.drain(1..6)
            } else {
                std::mem::replace(&mut roots, RootedVec::new()).into_iter()
            };
            crate::lisp::alloc::clobber_stack();
            collect_and_check(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                hidden,
                [true; 7],
            );
            consume_ends(&mut iter);
            let mut live = [true; 7];
            live[usize::from(drain)] = false;
            live[6 - usize::from(drain)] = false;
            crate::lisp::alloc::clobber_stack();
            collect_and_check(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                hidden,
                live,
            );
            drop(iter);
            roots.clear();
            crate::lisp::alloc::clobber_stack();
            collect_and_check(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                hidden,
                [false; 7],
            );
        }
    }

    #[test]
    fn native_gc_discards_cons_views_swept_by_another_heap() {
        #[inline(never)]
        fn make_cons(heap: &mut NativeHeap) -> usize {
            crate::lisp::alloc::abandon_cons_frontier();
            let word = heap.cons((42 << FIXNUM_BITS) | TAG_FIXNUM_LOW, 0);
            crate::lisp::alloc::abandon_cons_frontier();
            heap.decode(word).expect("attach a typed cons view");
            word ^ HIDE
        }

        #[inline(never)]
        fn check_reclaimed(hidden: usize) {
            assert!(!crate::lisp::alloc::cons_allocated_at(
                (hidden ^ HIDE) - TAG_CONS
            ));
        }

        #[inline(never)]
        fn collect_stale_stack_word(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            hidden: usize,
        ) {
            // An integer left in a machine frame is not proof that the
            // address is still allocated. The conservative scan must reject
            // a view invalidated by another runtime's collection.
            let words = [0, hidden ^ HIDE];
            heap.set_stack_bottom(unsafe { words.as_ptr().add(words.len()) });
            heap.collect(words.as_ptr(), &[], interpreter, environment);
            std::hint::black_box(words);
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut first = NativeHeap::new();
        let mut second = NativeHeap::new();
        let hidden = make_cons(&mut first);
        crate::lisp::alloc::clobber_stack();
        let stack_marker = 0;
        second.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        check_reclaimed(hidden);
        assert!(!hidden_cons_is_live(&first, hidden));
        crate::lisp::alloc::clobber_stack();
        collect_stale_stack_word(&mut first, &mut interpreter, &environment, hidden);
        assert!(!hidden_cons_is_live(&first, hidden));
        check_reclaimed(hidden);
    }

    #[test]
    fn native_relocation_roots_survive_collection_between_generated_calls() {
        #[inline(never)]
        fn make_roots(runtime: &mut NativeRuntime) -> (Box<[NativeWord; 1]>, [usize; 4]) {
            let child = Value::Float(6.25.into());
            let live = Value::vector(vec![child]);
            let dead_child = Value::Float(7.5.into());
            let dead = Value::vector(vec![dead_child]);
            let words = [live, child, dead, dead_child]
                .map(|value| runtime.heap.encode(&value).expect("canonical native word"));
            let roots = Box::new([words[0]]);
            runtime.push_ephemeral_root_range(roots.as_ptr(), roots.len());
            (roots, words.map(|word| word ^ HIDE))
        }

        #[inline(never)]
        fn collect_and_check(
            runtime: &mut NativeRuntime,
            interpreter: &mut Interpreter,
            environment: &Env,
            hidden: [usize; 4],
            keep_root: bool,
        ) {
            let stack_marker = 0;
            assert!(runtime.heap.native_stack_bottom.is_null());
            runtime.collect_native_heap_now(
                std::ptr::from_ref(&stack_marker),
                interpreter,
                environment,
            );
            for (index, hidden_word) in hidden.into_iter().enumerate() {
                let value = runtime.heap.decode(hidden_word ^ HIDE);
                assert_eq!(
                    value.is_ok(),
                    keep_root && index < 2,
                    "relocation object {index}: root present = {keep_root}"
                );
                if let Ok(value) = value {
                    let address = value.word() & !TAG_MASK;
                    // A bridge decoding successfully is insufficient: its
                    // actual Lisp payload must still be allocated too.
                    let found = unsafe { crate::lisp::alloc::mem_find(address) };
                    match index {
                        0 => assert!(matches!(
                            found,
                            Some(crate::lisp::alloc::Found::Vectorlike(header))
                                if header as usize == address
                                    && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                                        == crate::lisp::alloc::VectorTag::Normal
                        )),
                        1 => assert!(matches!(
                            found,
                            Some(crate::lisp::alloc::Found::Float(cell)) if cell as usize == address
                        )),
                        _ => unreachable!("the unrelated objects must have been reclaimed"),
                    }
                }
            }
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let (mut roots, hidden) = make_roots(&mut runtime);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            collect_and_check(&mut runtime, &mut interpreter, &environment, hidden, true);
        }
        roots[0] = 0;
        crate::lisp::alloc::clobber_stack();
        collect_and_check(&mut runtime, &mut interpreter, &environment, hidden, false);
    }

    #[test]
    fn native_gc_retains_the_exact_buffer_reference_owned_by_a_live_bridge() {
        #[inline(never)]
        fn make_aliases(
            heap: &mut NativeHeap,
        ) -> (crate::lisp::alloc::RootedVec<Value>, [usize; 3]) {
            let first = Value::buffer(42, "buffer-alias-before");
            // Copy the object word; equal ids do not manufacture aliases.
            let second = first;
            let word = heap.encode(&first).expect("first buffer reference");
            assert_eq!(heap.encode(&second).expect("equivalent reference"), word);
            (
                crate::lisp::alloc::RootedVec::from_vec(vec![second]),
                [word ^ HIDE, first.word() ^ HIDE, second.word() ^ HIDE],
            )
        }

        #[inline(never)]
        fn collect_and_check(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden: [usize; 3],
        ) {
            heap.collect(stack_marker, &[], interpreter, environment);
            let retained = heap
                .decode(hidden[0] ^ HIDE)
                .expect("retained buffer bridge");
            assert_eq!(retained.word(), hidden[1] ^ HIDE);
            let address = retained.word() & !TAG_MASK;
            assert!(matches!(
                unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Buffer
            ));
            let Kind::Buffer(buffer) = retained.kind() else {
                panic!("the bridge must retain an allocated buffer reference")
            };
            assert_eq!(buffer.borrow().name_text(), "buffer-alias-before");
        }

        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        let (roots, hidden) = make_aliases(&mut heap);
        for _ in 0..3 {
            crate::lisp::alloc::clobber_stack();
            collect_and_check(
                &mut heap,
                &mut interpreter,
                &environment,
                std::ptr::from_ref(&stack_marker),
                hidden,
            );
        }
        drop(roots);
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert!(heap.decode(hidden[0] ^ HIDE).is_err());
        for hidden_value in &hidden[1..] {
            let address = (hidden_value ^ HIDE) & !TAG_MASK;
            assert!(!matches!(
                unsafe { crate::lisp::alloc::mem_find(address) },
                Some(crate::lisp::alloc::Found::Vectorlike(header))
                    if header as usize == address
                        && unsafe { crate::lisp::alloc::vectors::header_tag(header) }
                            == crate::lisp::alloc::VectorTag::Buffer
            ));
        }
    }

    #[test]
    fn native_gc_publishes_native_only_handles_to_lisp_reachability() {
        let mut interpreter = Interpreter::new();
        let environment = Env::new();
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let stack_marker = 0;
        heap.set_stack_bottom(std::ptr::from_ref(&stack_marker));
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        let initial_vectors = interpreter.live_object_census().vectors;
        // The records are made out of this frame and named by their
        // hidden identities: the stack is scanned conservatively, and a
        // `Value::Record' left in a live frame would keep its cell.
        const HIDE: usize = 0x5555_5555_5555_5555;

        #[inline(never)]
        fn make_records(
            interpreter: &mut Interpreter,
            heap: &mut NativeHeap,
        ) -> (usize, usize, usize) {
            let record = interpreter.create_record("native-gc-record", vec![Value::Integer(7)]);
            let other = interpreter.create_record("native-gc-record", vec![Value::Integer(8)]);
            let word = heap
                .encode(&record)
                .expect("encode record reachable only through native storage");
            let (Kind::LispRecord(record), Kind::LispRecord(other)) = (record.kind(), other.kind())
            else {
                unreachable!("records")
            };
            (
                word ^ HIDE,
                record.identity() ^ HIDE,
                Value::LispRecord(other).word() ^ HIDE,
            )
        }
        // A canonical native word is itself a conservative Lisp root.
        // Keep it only in this separate live-collection frame; the caller
        // retains encoded identities while proving eventual reclamation.
        #[inline(never)]
        fn collect_live_record(
            heap: &mut NativeHeap,
            interpreter: &mut Interpreter,
            environment: &Env,
            stack_marker: *const NativeWord,
            hidden_word: usize,
            hidden_identity: usize,
        ) {
            let word = hidden_word ^ HIDE;
            heap.collect(stack_marker, &[word], interpreter, environment);
            let Kind::LispRecord(decoded) = heap
                .decode(word)
                .expect("published native root remains live")
                .kind()
            else {
                panic!("the native root decodes to the record");
            };
            assert_eq!(decoded.identity() ^ HIDE, hidden_identity);
        }
        #[inline(never)]
        fn check_reclaimed(heap: &mut NativeHeap, hidden_word: usize) {
            assert!(heap.decode(hidden_word ^ HIDE).is_err());
        }
        let (hidden_word, hidden_identity, hidden_other) =
            make_records(&mut interpreter, &mut heap);
        crate::lisp::alloc::clobber_stack();
        collect_live_record(
            &mut heap,
            &mut interpreter,
            &environment,
            std::ptr::from_ref(&stack_marker),
            hidden_word,
            hidden_identity,
        );

        assert!(
            heap.decode(hidden_other ^ HIDE).is_err(),
            "the unreachable inline record is swept without a registry"
        );
        assert_eq!(
            interpreter.live_object_census().vectors,
            initial_vectors + 1
        );
        crate::lisp::alloc::clobber_stack();
        heap.collect(
            std::ptr::from_ref(&stack_marker),
            &[],
            &mut interpreter,
            &environment,
        );
        assert_eq!(interpreter.live_object_census().vectors, initial_vectors);
        check_reclaimed(&mut heap, hidden_word);
    }

    #[test]
    fn indirect_interpreter_cons_mutation_updates_the_native_mirror() {
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let one = heap
            .encode(&Value::Integer(1))
            .expect("encode initial value");
        let word = heap.cons(one, 0);
        let value = heap.decode(word).expect("materialize native cons");

        value
            .set_car(Value::Integer(9))
            .expect("mutate indirectly retained cons");

        let native = word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        assert_eq!(
            unsafe { (*native).car() },
            ((9_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord
        );
        heap.finish_call().expect("finish synchronized call");
        assert_eq!(value.car().expect("car"), Value::Integer(9));
    }

    #[test]
    fn queued_interpreter_mutation_is_published_on_the_next_native_call() {
        let value = Value::list([Value::Integer(1), Value::Integer(2)]);
        let tail = value.cdr().expect("list tail");
        let mut heap = NativeHeap::new();
        heap.begin_call();
        let word = heap.encode(&value).expect("encode list");
        let tail_word = unsafe { (*(word.wrapping_sub(TAG_CONS) as *mut NativeCons)).cdr() };
        heap.finish_call().expect("finish first call");

        tail.set_car(Value::Integer(7)).expect("mutate list tail");
        heap.begin_call();

        let native_tail = tail_word.wrapping_sub(TAG_CONS) as *mut NativeCons;
        assert_eq!(
            unsafe { (*native_tail).car() },
            ((7_i64 << FIXNUM_BITS) + TAG_FIXNUM_LOW as i64) as NativeWord
        );
        heap.finish_call().expect("finish second call");
    }

    #[test]
    fn native_hot_path_probe() {
        type Many = unsafe extern "C" fn(isize, *const NativeWord) -> NativeWord;
        type FixedTwo = extern "C" fn(NativeWord, NativeWord) -> NativeWord;
        // The relocation order is target-specific.  Resolve the GNU C
        // primitive in the selected ABI table before using its call shape.
        let subr_index = |name| {
            super::super::abi::native_subrs()
                .iter()
                .position(|subr| subr.name == name)
                .expect("the native ABI contains the exercised GNU primitive")
        };
        let less: Many = unsafe {
            std::mem::transmute(super::super::generated_native_subrs::native_subr_address(
                subr_index("<"),
            ))
        };
        let cons: FixedTwo = unsafe {
            std::mem::transmute(super::super::generated_native_subrs::native_subr_address(
                subr_index("cons"),
            ))
        };

        let started = std::time::Instant::now();
        let mut result = 0;
        for index in 0..998_001_i64 {
            let args = [
                ((index & 1023) << FIXNUM_BITS) as NativeWord + TAG_FIXNUM_LOW,
                (((index + 1) & 1023) << FIXNUM_BITS) as NativeWord + TAG_FIXNUM_LOW,
            ];
            let comparison = unsafe { less(2, std::hint::black_box(args.as_ptr())) };
            assert_eq!(comparison != 0, (index & 1023) != 1023);
            result ^= comparison;
        }
        crate::errprintln!(
            "comparison {:?} result={}",
            started.elapsed(),
            std::hint::black_box(result)
        );

        let mut interpreter = Interpreter::new();
        let mut environment = Env::new();
        let mut runtime = NativeRuntime::default();
        let started = std::time::Instant::now();
        let tail = with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
            let mut tail = 0;
            for index in 0..250_000_i64 {
                let car = (index << FIXNUM_BITS) as NativeWord + TAG_FIXNUM_LOW;
                tail = cons(car, tail);
            }
            tail
        });
        crate::errprintln!(
            "cons {:?} result={}",
            started.elapsed(),
            std::hint::black_box(tail)
        );
        let list = runtime
            .heap
            .decode(tail)
            .expect("decode allocated cons chain");
        let values = list.to_vec().expect("native conses form a proper list");
        assert_eq!(values.len(), 250_000);
        assert_eq!(values.first(), Some(&Value::Integer(249_999)));
        assert_eq!(values.last(), Some(&Value::Integer(0)));
    }

    /// SAFE_FREE of a helper's vector whose specpdl entry is not the
    /// innermost stops the process (`NativeWords::release_specpdl'), where
    /// GNU's safe_free asserts in a checking build: once with another entry
    /// above the vector's own, as an unbalanced callee would leave one, and
    /// once with no entry recording the vector.  Each runs in a child
    /// process, this test again with the variable naming the part, and the
    /// balanced take and release is the control: its child returns.
    #[test]
    fn safe_free_of_a_vector_not_innermost_stops_the_process() {
        use std::os::unix::process::ExitStatusExt;

        const CHILD: &str = "EMAXX_TEST_SAFE_FREE_PART";
        const STOP: &str = "emaxx: SAFE_FREE of a vector that is not the innermost specpdl entry";
        if let Ok(part) = std::env::var(CHILD) {
            let mut interpreter = Interpreter::new();
            let mut environment = Env::new();
            let mut runtime = NativeRuntime::default();
            let frame = runtime.new_call_frame(std::ptr::null_mut(), &interpreter);
            runtime.begin_call(&frame);
            with_active_call(&mut interpreter, &mut environment, &mut runtime, || {
                with_active(|active| {
                    // One word more than the helper's own array holds: the
                    // vector is the specpdl's (SAFE_ALLOCA_LISP's xmalloc).
                    let mut inline = [0; 2];
                    let words = NativeWords::take(active, &mut inline, 3);
                    assert!(words.in_specpdl);
                    // SAFETY: the active call's interpreter, used for one
                    // statement, as the helpers use it.
                    let interpreter = unsafe { &mut *active.interpreter.get() };
                    let innermost = interpreter.specpdl_index() - 1;
                    assert_eq!(
                        interpreter.array_entry_depth(words.address.cast::<Value>().cast_const()),
                        Some(innermost)
                    );
                    match part.as_str() {
                        "above" => interpreter.record_unwind_current_buffer(),
                        "popped" => assert!(interpreter.pop_specpdl_entry().is_some()),
                        "balanced" => {}
                        other => panic!("no part {other}"),
                    }
                    words.release(active);
                    assert_eq!(part, "balanced", "SAFE_FREE returned");
                    // SAFETY: as above.
                    assert_eq!(
                        unsafe { &*active.interpreter.get() }.specpdl_index(),
                        innermost
                    );
                });
            });
            runtime
                .finish_call(&mut interpreter, &frame)
                .expect("finish the native activation");
            return;
        }
        let run = |part: &str| {
            std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    concat!(
                        module_path!(),
                        "::safe_free_of_a_vector_not_innermost_stops_the_process"
                    )
                    .strip_prefix("emaxx::")
                    .expect("the crate's module path"),
                    "--exact",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(CHILD, part)
                .output()
                .expect("run the part in a child process")
        };
        for part in ["above", "popped"] {
            let child = run(part);
            let stderr = String::from_utf8_lossy(&child.stderr);
            assert_eq!(
                child.status.signal(),
                Some(libc::SIGABRT),
                "{part}: {:?}\n{stderr}",
                child.status
            );
            assert!(stderr.contains(STOP), "{part}: {stderr}");
        }
        let control = run("balanced");
        let stderr = String::from_utf8_lossy(&control.stderr);
        assert!(control.status.success(), "{:?}\n{stderr}", control.status);
        assert!(!stderr.contains(STOP), "{stderr}");
    }

    /// A native call of INTERPRETER around BODY, a test's function in the
    /// place of generated code, made as the SAFE_FREE test above makes one.
    fn in_native_call(
        interpreter: &mut Interpreter,
        environment: &mut Env,
        runtime: &mut NativeRuntime,
        body: impl FnOnce(),
    ) {
        let frame = runtime.new_call_frame(std::ptr::null_mut(), interpreter);
        runtime.begin_call(&frame);
        with_active_call(interpreter, environment, runtime, body);
        runtime
            .finish_call(interpreter, &frame)
            .expect("finish the native activation");
    }

    /// `garbage-collect' in the active call's interpreter.
    fn collect_in_active_call() {
        with_active(|active| {
            // SAFETY: the active call's pointers, each reference made for
            // the call, as the helpers make theirs.
            let interpreter = unsafe { &mut *active.interpreter.get() };
            interpreter.select_symbol_owner();
            crate::lisp::primitives::call(interpreter, "garbage-collect", &[], unsafe {
                &mut *active.environment.get()
            })
            .expect("collect in the active call");
        });
    }

    /// A collection views every other interpreter's state, which is sound
    /// while none of them runs.  On another OS thread none can, this one
    /// holding the runtime, even in the middle of its Lisp (roots.rs's
    /// test of an interpreter that waits there); what checked builds stop
    /// is another interpreter's evaluation under way on this thread, which
    /// only Rust code a native call ran can start.  Here the first
    /// interpreter's native call, its lisp_eval_depth 0, makes the second
    /// collect from Rust ("interpreted") and from a native call of the
    /// second's ("native"), each in a child process that stops at the
    /// assertion.  The controls return: the second collects in its own
    /// native call ("own") and after the first's call has returned
    /// ("after").
    #[test]
    fn a_collection_under_another_interpreters_native_call_stops_the_process() {
        const CHILD: &str = "EMAXX_TEST_FOREIGN_COLLECTION_PART";
        const STOP: &str = "a collection views another interpreter's state only while no other \
                            interpreter's evaluation is under way on its OS thread";
        if let Ok(part) = std::env::var(CHILD) {
            let mut first = Interpreter::new();
            let mut first_environment = Env::new();
            let mut first_runtime = NativeRuntime::default();
            let mut second = Interpreter::new();
            let mut second_environment = Env::new();
            let mut second_runtime = NativeRuntime::default();
            assert_eq!(first.lisp_eval_depth, 0);
            match part.as_str() {
                "interpreted" => in_native_call(
                    &mut first,
                    &mut first_environment,
                    &mut first_runtime,
                    || {
                        second.select_symbol_owner();
                        crate::lisp::primitives::call(
                            &mut second,
                            "garbage-collect",
                            &[],
                            &mut second_environment,
                        )
                        .expect("collect in the second interpreter");
                    },
                ),
                "native" => in_native_call(
                    &mut first,
                    &mut first_environment,
                    &mut first_runtime,
                    || {
                        in_native_call(
                            &mut second,
                            &mut second_environment,
                            &mut second_runtime,
                            collect_in_active_call,
                        );
                    },
                ),
                "own" => in_native_call(
                    &mut second,
                    &mut second_environment,
                    &mut second_runtime,
                    collect_in_active_call,
                ),
                "after" => {
                    in_native_call(
                        &mut first,
                        &mut first_environment,
                        &mut first_runtime,
                        || {},
                    );
                    second.select_symbol_owner();
                    crate::lisp::primitives::call(
                        &mut second,
                        "garbage-collect",
                        &[],
                        &mut second_environment,
                    )
                    .expect("collect in the second interpreter");
                }
                other => panic!("no part {other}"),
            }
            assert!(
                matches!(part.as_str(), "own" | "after") || !cfg!(debug_assertions),
                "{part}: the collection returned"
            );
            return;
        }
        let run = |part: &str| {
            std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    concat!(
                        module_path!(),
                        "::a_collection_under_another_interpreters_native_call_stops_the_process"
                    )
                    .strip_prefix("emaxx::")
                    .expect("the crate's module path"),
                    "--exact",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(CHILD, part)
                .output()
                .expect("run the part in a child process")
        };
        // The assertion is a checked build's; without it each part returns.
        for part in ["interpreted", "native"] {
            let child = run(part);
            let stderr = String::from_utf8_lossy(&child.stderr);
            assert_eq!(
                child.status.success(),
                !cfg!(debug_assertions),
                "{part}: {:?}\n{stderr}",
                child.status
            );
            assert_eq!(
                stderr.contains(STOP),
                cfg!(debug_assertions),
                "{part}: {stderr}"
            );
        }
        for part in ["own", "after"] {
            let control = run(part);
            let stderr = String::from_utf8_lossy(&control.stderr);
            assert!(
                control.status.success(),
                "{part}: {:?}\n{stderr}",
                control.status
            );
            assert!(!stderr.contains(STOP), "{part}: {stderr}");
        }
    }
}

#[cfg(test)]
mod record_layout_tests;
